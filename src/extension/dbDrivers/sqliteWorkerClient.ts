import { type ChildProcess, fork } from "node:child_process";
import { join } from "node:path";
import type { OperationCancellationContext } from "../../shared/safetyContracts";
import { ensureSQLiteRuntimeInstalled } from "../utils/sqliteInstaller";
import { ConnectionLossSignal } from "./connectionLossSignal";
import {
  markQueryNoEffect,
  markQueryNotSent,
  OpenTransactionRolledBackError,
} from "./queryOutcomeMarks";
import {
  resolveBetterSqlite3LoadTargets,
  sqliteDevelopmentRuntimeAllowed,
} from "./sqliteRuntime";
import {
  type SQLiteWorkerConfig,
  type SQLiteWorkerRequest,
  type SQLiteWorkerResponse,
  sqliteConnectionNow,
  sqliteWorkerRequestExpired,
} from "./sqliteWorkerProtocol";
import { DriverTimeoutError } from "./timeout";
import { TransactionVerificationError } from "./transactionVerification";
import type { ConnectionLossListener, DriverSubscription } from "./types";

function markQueryNoEffectIf(error: Error, reason: string | undefined) {
  return reason === undefined ? error : markQueryNoEffect(error, reason);
}

/**
 * For a read-only handle on a file that nobody else uses: an aborted read ends
 * the process, and the requests still queued run in a new one.
 */
export interface SQLitePrivateReads {
  /** Whether a new process may only be used if the file is in WAL mode. */
  requireWal(): boolean;
}

type ConnectParameters = Pick<
  SQLiteWorkerRequest,
  "config" | "runtimeTargets" | "managedRuntimePackage" | "requireWal"
>;

interface Pending {
  request: SQLiteWorkerRequest;
  token?: number;
  timeoutMs: number;
  deadlineLimited: boolean;
  resolve(value: unknown): void;
  reject(error: Error): void;
  cancelTimer?: () => void;
  removeAbort?: () => void;
  detachOnAbort: boolean;
  /** A SELECT RapiDB built itself: it cannot have written anything. */
  generatedSelect: boolean;
  cleaned: boolean;
  settled: boolean;
}

const LOST_SESSION =
  " SQLite execution process was stopped and the connection is closed. Uncommitted transactions are rolled back. ATTACH, temporary tables and session state are lost; in-memory databases are lost. Use Connect to reconnect explicitly before continuing (:memory: starts a new empty database).";
const EARLIER_WRITES =
  " Completed statements may have persisted; refresh file data before retrying.";
const DETACHED_READ_TIMEOUT =
  "A cancelled background SQLite read exceeded its timeout, so the SQLite worker was stopped and the connection is closed. Use Connect to reconnect explicitly before continuing.";
const DETACHED_READ_CANCELLED =
  "A cancelled background SQLite read was still running, so the SQLite worker was stopped to honor an explicit cancel and the connection is closed. Use Connect to reconnect explicitly before continuing.";
const UNKNOWN_OUTCOME =
  " The active SQLite request outcome is unknown (OUTCOME_UNKNOWN); if it contained a write, it may have partially or fully persisted. Refresh and verify before retrying.";

export type SQLiteWorkerNotExecutedReason =
  | "expired"
  | "worker-stopped"
  | "cancelled"
  | "disconnected";

export class SQLiteWorkerNotExecutedError extends Error {
  readonly code = "NOT_EXECUTED";
  readonly executionState = "not-executed";

  constructor(
    readonly method: SQLiteWorkerRequest["method"],
    readonly reason: Exclude<SQLiteWorkerNotExecutedReason, "expired">,
    detail?: string,
  ) {
    const explanation = {
      "worker-stopped": "the SQLite worker stopped before it was sent",
      cancelled: "it was cancelled while waiting in the queue",
      disconnected: "the connection was disconnected before it was sent",
    }[reason];
    super(
      `[RapiDB] SQLite operation ${method} was NOT_EXECUTED (not executed): ${explanation}.${detail ? ` ${detail}` : ""}`,
    );
    this.name = "SQLiteWorkerNotExecutedError";
    markQueryNotSent(this);
  }
}

function connectionCancelled(): Error {
  return new Error("[RapiDB] SQLite connection attempt cancelled");
}

function connectionTimedOut(timeoutMs: number): DriverTimeoutError {
  return new DriverTimeoutError("connection", "connect", timeoutMs);
}

function watchConnectionDeadline(
  deadline: number,
  expire: () => void,
): (() => void) | undefined {
  if (!Number.isFinite(deadline)) return undefined;
  let timer: ReturnType<typeof setTimeout>;
  const schedule = () => {
    const delay = Math.ceil(deadline - sqliteConnectionNow());
    timer = setTimeout(
      () => {
        if (sqliteConnectionNow() >= deadline) expire();
        else schedule();
      },
      Math.min(2 ** 31 - 1, Math.max(0, delay)),
    );
  };
  schedule();
  return () => clearTimeout(timer);
}

async function waitForRuntime<T>(
  start: () => Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  if (signal.aborted) throw connectionCancelled();
  let abort: () => void = () => {};
  try {
    return await new Promise<T>((resolve, reject) => {
      abort = () => reject(connectionCancelled());
      signal.addEventListener("abort", abort, { once: true });
      start().then(resolve, reject);
    });
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

export class SQLiteWorkerClient {
  private child?: ChildProcess;
  private active?: Pending;
  private queue: Pending[] = [];
  private nextId = 0;
  private stopping: Promise<void> = Promise.resolve();
  connected = false;
  private readonly unexpectedStop = new ConnectionLossSignal();
  private memoryLost = false;
  private epoch = 0;
  private opening?: AbortController;
  private reopen?: { parameters: ConnectParameters; timeoutMs: number };

  constructor(private readonly privateReads?: SQLitePrivateReads) {}

  get running(): boolean {
    return this.child !== undefined;
  }

  get sessionLost(): boolean {
    return this.memoryLost;
  }

  async open(config: SQLiteWorkerConfig, timeoutMs: number): Promise<void> {
    const epoch = ++this.epoch;
    this.opening?.abort();
    const opening = new AbortController();
    this.opening = opening;
    const checkAttempt = () => {
      if (epoch !== this.epoch || opening.signal.aborted)
        throw connectionCancelled();
    };
    try {
      await this.close(false);
      checkAttempt();
      if (
        this.memoryLost &&
        (!config.filePath || config.filePath === ":memory:")
      ) {
        throw new Error(
          "[RapiDB] SQLite in-memory database was lost when execution was stopped. Create a new connection explicitly to start a new empty database.",
        );
      }
      const managedPackage = await waitForRuntime(
        () => ensureSQLiteRuntimeInstalled(),
        opening.signal,
      );
      checkAttempt();
      const deadline =
        timeoutMs > 0 ? sqliteConnectionNow() + timeoutMs : Infinity;
      await this.connectWorker(
        config,
        timeoutMs,
        deadline,
        resolveBetterSqlite3LoadTargets(managedPackage),
        managedPackage,
      );
      checkAttempt();
      if (!this.child) throw connectionCancelled();
      if (sqliteConnectionNow() >= deadline) {
        const error = connectionTimedOut(timeoutMs);
        await this.stop(error);
        throw error;
      }
      this.connected = true;
      this.memoryLost = false;
    } catch (error) {
      checkAttempt();
      throw error;
    } finally {
      if (this.opening === opening) this.opening = undefined;
    }
  }

  private connectWorker(
    config: SQLiteWorkerConfig,
    timeoutMs: number,
    deadline: number,
    targets: readonly string[],
    managedPackage: string | null,
  ): Promise<unknown> {
    const runtimeTargets = targets.map((target) => {
      if (target === managedPackage || !sqliteDevelopmentRuntimeAllowed())
        return target;
      try {
        return require.resolve(target);
      } catch {
        return target;
      }
    });
    const parameters: ConnectParameters = {
      config,
      runtimeTargets,
      managedRuntimePackage: managedPackage ?? undefined,
    };
    this.reopen = { parameters, timeoutMs };
    return this.enqueue(
      "connect",
      [],
      timeoutMs,
      undefined,
      undefined,
      parameters,
      deadline,
    );
  }

  call<T>(
    method: SQLiteWorkerRequest["method"],
    args: unknown[],
    timeoutMs: number,
    token?: number,
    signal?: AbortSignal,
    deadline?: number,
    detachOnAbort = false,
    generatedSelect = false,
  ): Promise<T> {
    if (!this.connected) {
      const error = new SQLiteWorkerNotExecutedError(method, "disconnected");
      error.message +=
        " The SQLite connection is closed. Use Connect to reconnect explicitly before continuing.";
      return Promise.reject(error);
    }
    return this.enqueue(
      method,
      args,
      timeoutMs,
      token,
      signal,
      undefined,
      deadline,
      detachOnAbort,
      generatedSelect,
    ) as Promise<T>;
  }

  private enqueue(
    method: SQLiteWorkerRequest["method"],
    args: unknown[],
    timeoutMs: number,
    token?: number,
    signal?: AbortSignal,
    connection?: ConnectParameters,
    deadline?: number,
    detachOnAbort = false,
    generatedSelect = false,
  ): Promise<unknown> {
    if (signal?.aborted)
      return Promise.reject(
        new SQLiteWorkerNotExecutedError(method, "cancelled"),
      );
    const connecting = method === "connect";
    const now = connecting ? sqliteConnectionNow : Date.now;
    const enqueuedAt = now();
    const timeoutDeadline = timeoutMs > 0 ? enqueuedAt + timeoutMs : Infinity;
    const expires = connecting
      ? (deadline ?? Infinity)
      : Math.min(deadline ?? Infinity, timeoutDeadline);
    return new Promise((resolve, reject) => {
      const pending: Pending = {
        request: {
          id: ++this.nextId,
          method,
          args,
          deadline: expires,
          ...connection,
        },
        token,
        timeoutMs:
          connecting || !Number.isFinite(expires)
            ? timeoutMs
            : Math.max(0, expires - enqueuedAt),
        deadlineLimited:
          !connecting && deadline !== undefined && deadline < timeoutDeadline,
        resolve,
        reject,
        detachOnAbort,
        generatedSelect,
        cleaned: false,
        settled: false,
      };
      if (connecting) {
        pending.cancelTimer = watchConnectionDeadline(expires, () =>
          this.expire(pending),
        );
      } else {
        const timer = setTimeout(
          () => this.expire(pending),
          Number.isFinite(expires)
            ? Math.max(0, expires - Date.now())
            : 2 ** 31 - 1,
        );
        pending.cancelTimer = () => clearTimeout(timer);
      }
      if (signal) {
        const abort = () => {
          if (this.active === pending && pending.detachOnAbort) {
            if (this.privateReads) this.endPrivateRead(pending);
            else this.detach(pending);
            return;
          }
          this.cancelPending(
            pending,
            new Error("[RapiDB] SQLite operation cancelled"),
          );
        };
        signal.addEventListener("abort", abort, { once: true });
        pending.removeAbort = () => signal.removeEventListener("abort", abort);
      }
      if (connecting) this.queue.unshift(pending);
      else this.queue.push(pending);
      this.dispatch();
    });
  }

  private expire(pending: Pending): void {
    const method = pending.request.method;
    const error = new DriverTimeoutError(
      method === "connect" ? "connection" : "dbOperation",
      method,
      pending.timeoutMs,
    );
    const label =
      method === "connect" ? "Database connection" : "Database operation";
    if (this.active === pending) {
      error.message = pending.deadlineLimited
        ? `${label} timed out at its deadline while running ${method}.`
        : `${label} timed out after ${Math.max(1, Math.round(pending.timeoutMs / 1000))} second(s) while running ${method}.`;
      void this.stop(
        error,
        "worker-stopped",
        pending.settled ? DETACHED_READ_TIMEOUT : undefined,
      );
    } else {
      error.message = `${label} expired in the SQLite worker queue before running ${method}. The request was NOT_EXECUTED (not executed).`;
      Object.assign(error, {
        code: "NOT_EXECUTED",
        executionState: "not-executed",
        reason: "expired" satisfies SQLiteWorkerNotExecutedReason,
      });
      markQueryNotSent(error);
      this.queue = this.queue.filter((entry) => entry !== pending);
      this.finish(pending, error);
    }
  }

  private dispatch(): void {
    if (this.active || !this.queue.length) return;
    if (
      this.connected &&
      !this.child &&
      this.queue[0].request.method !== "connect"
    ) {
      this.startReplacement();
      return;
    }
    const pending = this.queue.shift();
    if (!pending) return;
    if (sqliteWorkerRequestExpired(pending.request)) {
      this.expire(pending);
      this.dispatch();
      return;
    }
    this.active = pending;
    if (pending.request.method === "connect") {
      try {
        this.start(pending);
      } catch (error) {
        if (this.active === pending)
          void this.stop(
            error instanceof Error ? error : new Error(String(error)),
          );
      }
    } else {
      this.send(pending);
    }
  }

  private start(pending: Pending): void {
    const workerPath =
      sqliteDevelopmentRuntimeAllowed() &&
      process.env.NODE_ENV === "test" &&
      process.env.RAPIDB_SQLITE_WORKER_PATH
        ? process.env.RAPIDB_SQLITE_WORKER_PATH
        : join(__dirname, "sqliteWorker.js");
    const child = fork(workerPath, [], {
      execPath: process.execPath,
      execArgv: [],
      env: { ...process.env, ELECTRON_RUN_AS_NODE: "1" },
      serialization: "advanced",
      stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    this.child = child;
    child.on("message", (response: SQLiteWorkerResponse) => {
      if (this.child !== child || this.active?.request.id !== response.id)
        return;
      const current = this.active;
      if (
        current.request.method === "connect" &&
        sqliteWorkerRequestExpired(current.request)
      ) {
        this.expire(current);
        return;
      }
      if (response.error?.name === "SQLiteRollbackFailure") {
        void this.stop(new Error(response.error.message));
        return;
      }
      if (response.error && current.request.method === "connect") {
        void this.stop(
          Object.assign(new Error(response.error.message), {
            name: response.error.name,
            code: response.error.engineCode,
          }),
        );
        return;
      }
      this.active = undefined;
      this.finish(
        current,
        response.error
          ? response.error.verificationFailure
            ? Object.assign(
                new TransactionVerificationError(
                  response.error.verificationFailure,
                ),
                {
                  rollbackConfirmed: response.error.rollbackConfirmed === true,
                },
              )
            : response.error.openTransactionRollback
              ? new OpenTransactionRolledBackError(
                  response.error.message,
                  response.error.openTransactionRollback,
                )
              : (markQueryNoEffectIf(
                  Object.assign(new Error(response.error.message), {
                    name: response.error.name,
                    ...(response.error.executionState
                      ? { executionState: response.error.executionState }
                      : {}),
                    ...(response.error.executionState === "not-executed"
                      ? { code: "NOT_EXECUTED" }
                      : {}),
                    ...(response.error.engineReported === true
                      ? {
                          sqliteEngineReported: true,
                          sqliteEngineCode: response.error.engineCode,
                        }
                      : {}),
                  }),
                  response.error.noEffectReason,
                ) as Error)
          : undefined,
        response.value,
      );
      this.dispatch();
    });
    child.on("error", (error) => {
      if (this.child === child) this.stopUnexpectedly(error);
    });
    child.on("exit", (code, signal) => {
      if (this.child === child)
        this.stopUnexpectedly(
          new Error(
            `[RapiDB] SQLite execution process exited (${signal ?? code}).`,
          ),
        );
    });
    this.send(pending);
  }

  private send(pending: Pending): void {
    if (
      pending.request.method === "connect" &&
      sqliteWorkerRequestExpired(pending.request)
    ) {
      this.expire(pending);
      return;
    }
    try {
      this.child?.send(pending.request, (error) => {
        if (error && this.active === pending) void this.stop(error);
      });
    } catch (error) {
      void this.stop(error instanceof Error ? error : new Error(String(error)));
    }
  }

  private finish(pending: Pending, error?: Error, value?: unknown): void {
    this.cleanup(pending);
    if (pending.settled) return;
    pending.settled = true;
    if (error) pending.reject(error);
    else pending.resolve(value);
  }

  private detach(pending: Pending): void {
    if (pending.settled) return;
    pending.settled = true;
    pending.removeAbort?.();
    pending.reject(
      new DOMException("[RapiDB] SQLite operation cancelled", "AbortError"),
    );
  }

  private endPrivateRead(pending: Pending): void {
    const child = this.child;
    this.child = undefined;
    this.active = undefined;
    this.stopping = Promise.all([this.stopping, this.kill(child)]).then(
      () => undefined,
    );
    this.finish(
      pending,
      new DOMException("[RapiDB] SQLite operation cancelled", "AbortError"),
    );
    this.dispatch();
  }

  private startReplacement(): void {
    if (!this.reopen) return;
    const { parameters, timeoutMs } = this.reopen;
    // A failure closes the connection and rejects the queue through stop().
    this.enqueue(
      "connect",
      [],
      timeoutMs,
      undefined,
      undefined,
      { ...parameters, requireWal: this.privateReads?.requireWal() === true },
      timeoutMs > 0 ? sqliteConnectionNow() + timeoutMs : Infinity,
    ).catch(() => undefined);
  }

  private kill(child: ChildProcess | undefined): Promise<void> {
    return child?.pid && child.exitCode === null && child.signalCode === null
      ? new Promise<void>((resolve) => {
          child.once("exit", () => resolve());
          child.kill("SIGKILL");
        })
      : Promise.resolve();
  }

  private cleanup(pending: Pending): void {
    if (pending.cleaned) return;
    pending.cleaned = true;
    pending.cancelTimer?.();
    pending.removeAbort?.();
  }

  private cancelPending(pending: Pending, error: Error): void {
    if (this.active === pending) {
      void this.stop(error, "cancelled");
    } else if (this.queue.includes(pending)) {
      this.queue = this.queue.filter((entry) => entry !== pending);
      this.finish(
        pending,
        new SQLiteWorkerNotExecutedError(pending.request.method, "cancelled"),
      );
    }
  }

  async cancel(context?: OperationCancellationContext): Promise<void> {
    const matches = (pending: Pending) =>
      context?.requestToken !== undefined
        ? pending.token === context.requestToken
        : !context?.operationName ||
          pending.request.method === context.operationName;
    const pending = [this.active, ...this.queue].find(
      (entry) => entry && !entry.settled && matches(entry),
    );
    const error = new Error(
      `[RapiDB] SQLite operation cancelled (${context?.reason ?? "manual"}).`,
    );
    if (
      context?.requestToken === undefined &&
      (!context?.operationName || context.operationName === "connect")
    )
      this.opening?.abort();
    if (pending && this.active?.settled && this.active !== pending) {
      this.queue = this.queue.filter((entry) => entry !== pending);
      this.finish(
        pending,
        new SQLiteWorkerNotExecutedError(
          pending.request.method,
          "cancelled",
          DETACHED_READ_CANCELLED,
        ),
      );
      void this.stop(error, "worker-stopped", DETACHED_READ_CANCELLED);
    } else if (pending) {
      this.cancelPending(pending, error);
    }
    await this.stopping;
  }

  onDidStopUnexpectedly(listener: ConnectionLossListener): DriverSubscription {
    return this.unexpectedStop.subscribe(listener);
  }

  private stopUnexpectedly(error: Error): void {
    const wasConnected = this.connected;
    void this.stop(error);
    if (!wasConnected) return;
    this.unexpectedStop.report(error);
  }

  private stop(
    error: Error,
    queuedReason: Exclude<
      SQLiteWorkerNotExecutedReason,
      "expired"
    > = "worker-stopped",
    queuedDetail?: string,
  ): Promise<void> {
    const child = this.child;
    const active = this.active;
    const queued = this.queue;
    if (
      child &&
      this.connected &&
      (this.active || error.message.includes("process exited"))
    )
      this.memoryLost = true;
    if (active && active.request.method !== "connect") {
      if (!active.generatedSelect && !error.message.includes("OUTCOME_UNKNOWN"))
        error.message += UNKNOWN_OUTCOME;
      if (!error.message.includes("connection is closed"))
        error.message +=
          LOST_SESSION + (active.generatedSelect ? "" : EARLIER_WRITES);
      if (!active.generatedSelect)
        Object.assign(error, {
          code: "OUTCOME_UNKNOWN",
          executionState: "unknown",
        });
    } else if (
      child &&
      active?.request.method === "connect" &&
      error.message.includes("timed out") &&
      !error.message.includes("connection is closed")
    ) {
      error.message += LOST_SESSION + EARLIER_WRITES;
    } else if (
      !active &&
      child &&
      this.connected &&
      error.message.includes("process exited") &&
      !error.message.includes("connection is closed")
    ) {
      error.message += LOST_SESSION + EARLIER_WRITES;
    }
    this.child = undefined;
    this.connected = false;
    this.active = undefined;
    this.queue = [];
    for (const entry of [active, ...queued]) if (entry) this.cleanup(entry);
    const exit = this.kill(child);
    this.stopping = Promise.all([this.stopping, exit]).then(() => {
      if (active) this.finish(active, error);
      for (const entry of queued) {
        this.finish(
          entry,
          new SQLiteWorkerNotExecutedError(
            entry.request.method,
            queuedReason,
            queuedDetail,
          ),
        );
      }
    });
    return this.stopping;
  }

  async close(invalidateAttempt = true): Promise<void> {
    if (invalidateAttempt) {
      this.epoch++;
      this.opening?.abort();
    }
    if (
      this.child &&
      this.connected &&
      !this.active &&
      this.queue.length === 0
    ) {
      try {
        await this.call("disconnect", [], 1000);
      } catch {}
    }
    await this.stop(new Error("[RapiDB] SQLite disconnected."), "disconnected");
  }
}
