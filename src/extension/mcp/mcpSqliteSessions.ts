import type { ConnectionConfig } from "../../shared/connectionConfig";
import { sqliteFileIdentity } from "../dbDrivers/sqliteFileIdentity";
import type { SQLitePrivateReads } from "../dbDrivers/sqliteWorkerClient";
import {
  readSQLiteJournalMode,
  type SQLiteWorkerConfig,
} from "../dbDrivers/sqliteWorkerProtocol";
import {
  CONNECTION_TIMEOUT_SECONDS_DEFAULT,
  type DriverTimeoutSettingsProvider,
  type DriverTimeoutSettingsSnapshot,
} from "../dbDrivers/timeout";
import type { IDBDriver } from "../dbDrivers/types";
import { lazy } from "../lazyModules";
import type { McpLimits } from "./mcpLimits";

export interface McpDriverLease {
  driver: IDBDriver;
  timeLimitMs?: number;
  isCurrent(): boolean;
  release(): void;
}

type McpSqliteDriver = IDBDriver & { isProcessRunning?(): boolean };

export interface McpSqliteSessionsOptions {
  limits: Pick<
    McpLimits,
    "operationTimeoutMs" | "sqliteSessionIdleMs" | "sqliteRollbackJournalMs"
  >;
  createDriver?: (
    config: SQLiteWorkerConfig,
    settings: DriverTimeoutSettingsProvider,
    privateReads?: SQLitePrivateReads,
  ) => McpSqliteDriver;
}

export class McpSqliteSessionEndedError extends Error {
  constructor() {
    super("[RapiDB] The SQLite session of MCP has ended.");
    this.name = "McpSqliteSessionEndedError";
  }
}

interface Session {
  driver: McpSqliteDriver;
  sessionKey: string;
  filePath: string;
  file?: string;
  opened: Promise<void>;
  ready: boolean;
  leases: number;
  drainWaiters?: Array<() => void>;
  idleTimer?: ReturnType<typeof setTimeout>;
  timeLimitMs?: number;
  closed?: boolean;
}

export function isAnonymousSQLiteDatabase(
  connection: Pick<ConnectionConfig, "type" | "filePath">,
): boolean {
  const filePath = (connection.filePath ?? "").trim();
  return (
    connection.type === "sqlite" && (filePath === "" || filePath === ":memory:")
  );
}

function timeoutSettings(operationMs: number): DriverTimeoutSettingsSnapshot {
  return {
    connectionTimeoutSeconds: CONNECTION_TIMEOUT_SECONDS_DEFAULT,
    dbOperationTimeoutSeconds: Math.ceil(operationMs / 1000),
    connectionTimeoutMs: CONNECTION_TIMEOUT_SECONDS_DEFAULT * 1000,
    dbOperationTimeoutMs: operationMs,
  };
}

export class McpSqliteSessions {
  private readonly sessions = new Map<string, Session>();
  private readonly ending = new Map<
    Session,
    { connectionId: string; done: Promise<void> }
  >();
  private readonly held = new Map<string | undefined, number>();
  private readonly heldFiles = new Map<string, number>();
  private readonly writes = new Map<string, Promise<void>>();
  private readonly settings: DriverTimeoutSettingsSnapshot;
  private readonly rollbackJournalSettings: DriverTimeoutSettingsSnapshot;
  private readonly rollbackJournalMs: number;
  private readonly createDriver: NonNullable<
    McpSqliteSessionsOptions["createDriver"]
  >;
  private readonly idleMs: number;

  constructor(options: McpSqliteSessionsOptions) {
    const { limits } = options;
    this.rollbackJournalMs = Math.min(
      limits.sqliteRollbackJournalMs,
      limits.operationTimeoutMs,
    );
    this.settings = timeoutSettings(limits.operationTimeoutMs);
    this.rollbackJournalSettings = timeoutSettings(this.rollbackJournalMs);
    this.idleMs = limits.sqliteSessionIdleMs;
    this.createDriver =
      options.createDriver ??
      ((config, settings, privateReads) =>
        new lazy.sqlite.SQLiteDriver(config, settings, privateReads));
  }

  get size(): number {
    return this.sessions.size;
  }

  isOpen(connectionId: string, sessionKey: string): boolean {
    const session = this.sessions.get(connectionId);
    return (
      session !== undefined &&
      session.sessionKey === sessionKey &&
      (!session.ready || session.driver.isConnected())
    );
  }

  async acquire(
    connection: ConnectionConfig,
    sessionKey: string,
  ): Promise<McpDriverLease> {
    const file = sqliteFileIdentity(connection.filePath ?? "");
    if (this.isFileHeld(connection.id, file)) {
      throw new McpSqliteSessionEndedError();
    }
    const write = this.writes.get(this.writeKey(connection.id, file));
    if (write) {
      await write;
      return this.acquire(connection, sessionKey);
    }
    let session = this.sessions.get(connection.id);
    if (
      session &&
      (session.sessionKey !== sessionKey ||
        session.file !== file ||
        (session.ready &&
          (!session.driver.isConnected() ||
            // A cancelled read ended the process: with nobody waiting, open the
            // file anew, as its journal mode may change meanwhile.
            (session.leases === 0 &&
              session.driver.isProcessRunning?.() === false))))
    ) {
      void this.end(connection.id, session);
      session = undefined;
    }
    session ??= this.open(connection, sessionKey, file);
    return this.lease(connection.id, session);
  }

  async prepareWrite(
    connectionId: string,
    file: string | undefined,
    done: Promise<void>,
    signal: AbortSignal,
  ): Promise<void> {
    const key = this.writeKey(connectionId, file);
    for (
      let previous = this.writes.get(key);
      previous;
      previous = this.writes.get(key)
    ) {
      await previous;
    }
    signal.throwIfAborted();
    if (this.isFileHeld(connectionId, file))
      throw new McpSqliteSessionEndedError();
    this.writes.set(key, done);
    void done.then(() => this.writes.delete(key));

    const matches = (id: string, session: Session) =>
      id === connectionId || (file !== undefined && session.file === file);
    const active = [...this.sessions].filter(([id, session]) =>
      matches(id, session),
    );
    await Promise.all(
      active.map(([, session]) =>
        session.leases === 0
          ? undefined
          : new Promise<void>((resolve) => {
              session.drainWaiters ??= [];
              session.drainWaiters.push(resolve);
            }),
      ),
    );
    signal.throwIfAborted();
    await Promise.all([
      ...active.map(([id, session]) => this.end(id, session)),
      ...[...this.ending]
        .filter(([session, entry]) => matches(entry.connectionId, session))
        .map(([, entry]) => entry.done),
    ]);
  }

  private writeKey(connectionId: string, file: string | undefined): string {
    return file === undefined ? `connection:${connectionId}` : `file:${file}`;
  }

  isFileHeld(connectionId: string, file: string | undefined): boolean {
    return (
      this.isHeld(connectionId) ||
      (file !== undefined && this.heldFiles.has(file))
    );
  }

  async close(connectionId: string): Promise<void> {
    const session = this.sessions.get(connectionId);
    if (session) void this.end(connectionId, session);
    await Promise.all(
      [...this.ending.values()]
        .filter((entry) => entry.connectionId === connectionId)
        .map((entry) => entry.done),
    );
  }

  async closeAll(): Promise<void> {
    for (const [id, session] of [...this.sessions]) void this.end(id, session);
    await Promise.all([...this.ending.values()].map((entry) => entry.done));
  }

  async closeUnless(
    keep: (connectionId: string, sessionKey: string) => boolean,
  ): Promise<void> {
    await Promise.all(
      [...this.sessions].map(([id, session]) =>
        keep(id, session.sessionKey) ? undefined : this.close(id),
      ),
    );
  }

  async closeUntil(
    connectionId: string | undefined,
    reopen: Promise<unknown>,
  ): Promise<void> {
    this.held.set(connectionId, (this.held.get(connectionId) ?? 0) + 1);
    const letGo = () => {
      const count = (this.held.get(connectionId) ?? 1) - 1;
      if (count > 0) this.held.set(connectionId, count);
      else this.held.delete(connectionId);
    };
    void reopen.then(letGo, letGo);
    await (connectionId === undefined
      ? this.closeAll()
      : this.close(connectionId));
  }

  async closeFileUntil(
    connectionId: string,
    connection: ConnectionConfig | undefined,
    reopen: Promise<unknown>,
    outgoingFile?: string,
  ): Promise<void> {
    const files = new Set<string>();
    if (outgoingFile) files.add(outgoingFile);
    if (
      connection?.type === "sqlite" &&
      !isAnonymousSQLiteDatabase(connection)
    ) {
      const file = sqliteFileIdentity(connection.filePath ?? "");
      if (file) files.add(file);
    }
    for (const [session, entry] of this.ending) {
      if (entry.connectionId === connectionId && session.file) {
        files.add(session.file);
      }
    }
    const current = this.sessions.get(connectionId);
    if (current?.file) files.add(current.file);

    for (const file of files) {
      this.heldFiles.set(file, (this.heldFiles.get(file) ?? 0) + 1);
    }
    const letGo = () => {
      for (const file of files) {
        const count = (this.heldFiles.get(file) ?? 1) - 1;
        if (count > 0) this.heldFiles.set(file, count);
        else this.heldFiles.delete(file);
      }
    };
    void reopen.then(letGo, letGo);
    const ids = new Set([connectionId]);
    for (const [id, session] of this.sessions) {
      if (session.file && files.has(session.file)) ids.add(id);
    }
    for (const [session, entry] of this.ending) {
      if (session.file && files.has(session.file)) ids.add(entry.connectionId);
    }
    await Promise.all([...ids].map((id) => this.closeUntil(id, reopen)));
  }

  private isHeld(connectionId: string): boolean {
    return this.held.has(connectionId) || this.held.has(undefined);
  }

  private open(
    connection: ConnectionConfig,
    sessionKey: string,
    file: string | undefined,
  ): Session {
    const limit: { ms?: number } = { ms: this.rollbackJournalMs };
    const driver = this.createDriver(
      { ...connection, readOnly: true, expectedFileIdentity: file },
      () =>
        limit.ms === undefined ? this.settings : this.rollbackJournalSettings,
      { requireWal: () => limit.ms === undefined },
    );
    const session: Session = {
      driver,
      sessionKey,
      filePath: connection.filePath ?? "",
      file,
      ready: false,
      leases: 0,
      timeLimitMs: limit.ms,
      opened: driver.connect().then(async () => {
        if ((await readSQLiteJournalMode(driver)) === "wal") {
          limit.ms = undefined;
          session.timeLimitMs = undefined;
        }
        session.ready = true;
      }),
    };
    session.opened.catch(() => undefined);
    this.sessions.set(connection.id, session);
    return session;
  }

  private async lease(
    connectionId: string,
    session: Session,
  ): Promise<McpDriverLease> {
    session.leases += 1;
    clearTimeout(session.idleTimer);
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      session.leases -= 1;
      if (session.leases === 0) {
        for (const drained of session.drainWaiters?.splice(0) ?? []) drained();
      }
      if (session.leases === 0 && this.sessions.get(connectionId) === session) {
        session.idleTimer = setTimeout(() => {
          void this.end(connectionId, session);
        }, this.idleMs);
        session.idleTimer.unref?.();
      }
    };
    const isCurrent = () =>
      this.sessions.get(connectionId) === session &&
      session.driver.isConnected() &&
      sqliteFileIdentity(session.filePath) === session.file;
    try {
      await session.opened;
      if (!isCurrent()) throw new McpSqliteSessionEndedError();
    } catch (error) {
      release();
      const closed = session.closed === true;
      await this.end(connectionId, session, true);
      throw closed ? new McpSqliteSessionEndedError() : error;
    }
    return {
      driver: session.driver,
      ...(session.timeLimitMs === undefined
        ? {}
        : { timeLimitMs: session.timeLimitMs }),
      isCurrent,
      release,
    };
  }

  private end(
    connectionId: string,
    session: Session,
    openFailed = false,
  ): Promise<void> {
    if (!openFailed) session.closed = true;
    if (this.sessions.get(connectionId) === session) {
      this.sessions.delete(connectionId);
    }
    clearTimeout(session.idleTimer);
    let entry = this.ending.get(session);
    if (!entry) {
      const done = session.driver
        .disconnect()
        .catch(() => undefined)
        .then(() => {
          this.ending.delete(session);
        });
      entry = { connectionId, done };
      this.ending.set(session, entry);
    }
    return entry.done;
  }
}
