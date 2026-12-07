import { copyFileSync, existsSync, readdirSync, statSync } from "node:fs";
import { rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import type { IDBDriver } from "../../src/extension/dbDrivers/types";
import type {
  McpToolOutcome,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import { createProjectTempDir } from "../runtime/tempDirectories";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

// Never ends: the reviewer's reproduction of a statement an agent can write.
const RUNAWAY =
  "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";
const slow = (steps: number, from = "c") =>
  `WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ${steps}) SELECT count(*) FROM ${from}`;

function data(outcome: McpToolOutcome): Record<string, unknown> {
  return JSON.parse(outcome.text) as Record<string, unknown>;
}

function settle<T>(work: Promise<T>): Promise<string> {
  return work.then(
    (value) => `ok ${JSON.stringify((value as { rows?: unknown }).rows)}`,
    (error: Error) => `FAILED ${error.message}`,
  );
}

describe("MCP's own SQLite process", () => {
  let directory: string;
  let store: FakeConnectionManagerStore;
  let manager: ConnectionManager;
  let user: IDBDriver;
  const services: McpToolService[] = [];
  // Every SQLite process MCP started for itself in a test.
  const mcpDrivers: IDBDriver[] = [];
  const connection: ConnectionConfig = {
    id: "sqlite-file",
    name: "Notes",
    type: "sqlite",
    mcpAccess: "readOnly",
  };

  async function createTools(
    limits: Record<string, number> = {},
  ): Promise<McpToolService> {
    const { McpToolService: Tools } = await import(
      "../../src/extension/mcp/mcpTools"
    );
    const { MCP_LIMITS } = await import("../../src/extension/mcp/mcpLimits");
    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    const tools = new Tools({
      connectionManager: manager,
      limits: { ...MCP_LIMITS, ...limits },
      createSqliteDriver: (config, settings) => {
        const driver = new SQLiteDriver(config, settings);
        mcpDrivers.push(driver);
        return driver;
      },
    });
    services.push(tools);
    return tools;
  }

  const liveMcpProcesses = () =>
    mcpDrivers.filter((driver) => driver.isConnected()).length;

  const databaseFiles = () =>
    readdirSync(directory)
      .filter((file) => file.startsWith("notes.db"))
      .sort();

  // What a copy, upload or commit of "the database file" contains.
  async function rowsInFileAlone(): Promise<unknown> {
    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    const copyPath = join(directory, "copy-of-notes.sqlite");
    copyFileSync(connection.filePath as string, copyPath);
    const copy = new SQLiteDriver({
      id: "copy",
      name: "copy",
      type: "sqlite",
      filePath: copyPath,
      readOnly: true,
    });
    await copy.connect();
    try {
      return (await copy.query("SELECT count(*) FROM notes")).rows[0]?.__col_0;
    } finally {
      await copy.disconnect();
      await rm(copyPath, { force: true });
    }
  }

  async function open(
    journalMode: "delete" | "wal" = "delete",
    userOperationTimeoutSeconds = 1,
  ) {
    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    const seed = new SQLiteDriver(connection);
    await seed.connect();
    await seed.query(`PRAGMA journal_mode = ${journalMode}`);
    await seed.query(
      "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'kept');",
    );
    await seed.disconnect();

    const { ConnectionManager: Manager } = await import(
      "../../src/extension/connectionManager"
    );
    store = new FakeConnectionManagerStore();
    store.setConnections([connection]);
    // By default the shortest operation timeout the user's session can have.
    store.setTimeoutSettings({
      dbOperationTimeoutSeconds: userOperationTimeoutSeconds,
    });
    manager = new Manager(createExtensionContextStub() as never, store);
  }

  async function connectUser(): Promise<IDBDriver> {
    await manager.connectTo(connection.id, "explicit");
    const driver = manager.getDriver(connection.id);
    if (!driver) throw new Error("expected the user's SQLite session");
    user = driver;
    return driver;
  }

  beforeEach(async () => {
    directory = await createProjectTempDir("extension-host", "mcp-sqlite-own-");
    connection.filePath = join(directory, "notes.db");
  });

  afterEach(async () => {
    await Promise.all(services.splice(0).map((tools) => tools.dispose()));
    await Promise.all(
      mcpDrivers.splice(0).map((driver) => driver.disconnect().catch(() => {})),
    );
    await manager?.dispose();
    await rm(directory, { recursive: true, force: true });
  });

  it("leaves the user's session, queued work and temp tables intact when a query never ends", async () => {
    await open();
    await connectUser();
    await user.query("CREATE TEMP TABLE user_scratch (v TEXT)");
    await user.query("INSERT INTO user_scratch VALUES ('work in progress')");
    const tools = await createTools({ operationTimeoutMs: 400 });
    // Start MCP's process first, so the time limit is spent on the query.
    expect(
      (await tools.listDatabases({ connectionId: connection.id })).isError,
    ).toBe(false);
    const disconnects: string[] = [];
    manager.onDidDisconnect((id) => disconnects.push(id));

    const startedAt = Date.now();
    const runaway = tools.runQuery({
      connectionId: connection.id,
      query: RUNAWAY,
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    // What the user does in the UI while the agent's statement is running.
    const userRead = settle(user.query("SELECT v FROM user_scratch"));
    const userWrite = settle(
      user.query("INSERT INTO notes VALUES (2, 'user write')"),
    );

    expect(await userRead).toBe('ok [{"__col_0":"work in progress"}]');
    expect(await userWrite).toContain("ok");
    // Neither waited for the agent's statement.
    expect(Date.now() - startedAt).toBeLessThan(350);
    expect(data(await runaway).error).toContain("exceeded the MCP time limit");

    // Past the point where the user's own operation timeout (1 s) used to
    // end the shared process.
    await new Promise((resolve) => setTimeout(resolve, 1_300));
    expect(manager.getDriver(connection.id)).toBe(user);
    expect(user.isConnected()).toBe(true);
    expect(
      manager.getAutomaticReconnectBlockReason(connection.id),
    ).toBeUndefined();
    expect(disconnects).toEqual([]);
    expect((await user.query("SELECT v FROM user_scratch")).rows).toEqual([
      { __col_0: "work in progress" },
    ]);
    expect((await user.query("SELECT count(*) FROM notes")).rows).toEqual([
      { __col_0: 2 },
    ]);

    // MCP's process went with its statement; the next call has a new one.
    const next = await tools.runQuery({
      connectionId: connection.id,
      query: "SELECT count(*) FROM notes",
    });
    expect(data(next).rows).toEqual([[2]]);
    expect(tools.sqliteSessionCount).toBe(1);
  });

  it("does the same for a slow table read, and keeps serving the schema tools", async () => {
    await open();
    await connectUser();
    await user.query(
      `CREATE VIEW slow_view AS ${slow(40_000_000)}; CREATE TEMP TABLE user_scratch (v TEXT);`,
    );
    const tools = await createTools({ operationTimeoutMs: 400 });
    await tools.listDatabases({ connectionId: connection.id });

    const page = await tools.readTable({
      connectionId: connection.id,
      database: "main",
      schema: "main",
      table: "slow_view",
    });

    expect(data(page).error).toContain("exceeded the MCP time limit");
    await new Promise((resolve) => setTimeout(resolve, 1_200));
    expect(user.isConnected()).toBe(true);
    expect(manager.getDriver(connection.id)).toBe(user);
    expect(
      (await user.query("SELECT count(*) FROM user_scratch")).rows,
    ).toEqual([{ __col_0: 0 }]);
    const objects = await tools.listObjects({
      connectionId: connection.id,
      database: "main",
      schema: "main",
    });
    expect(objects.isError).toBe(false);
  });

  it("cannot write, whatever reaches it", async () => {
    await open();
    const { McpSqliteSessions } = await import(
      "../../src/extension/mcp/mcpSqliteSessions"
    );
    const { MCP_LIMITS } = await import("../../src/extension/mcp/mcpLimits");
    const sessions = new McpSqliteSessions({ limits: MCP_LIMITS });
    try {
      // The handle itself, without the pre-flight in front of it.
      const lease = await sessions.acquire(connection, "key");
      for (const sql of [
        "INSERT INTO notes VALUES (9, 'agent')",
        "UPDATE notes SET body = 'agent' RETURNING id",
        "DELETE FROM notes",
        "DROP TABLE notes",
        "CREATE TABLE created (id)",
        "PRAGMA user_version = 7",
      ]) {
        await expect(lease.driver.query(sql), sql).rejects.toThrow(/readonly/i);
      }
      expect((await lease.driver.query("SELECT body FROM notes")).rows).toEqual(
        [{ __col_0: "kept" }],
      );
      lease.release();
    } finally {
      await sessions.closeAll();
    }
  });

  it("reports SQLite's own errors and nothing about the file", async () => {
    await open();
    const tools = await createTools();

    const missing = await tools.runQuery({
      connectionId: connection.id,
      query: "SELECT * FROM no_such_table",
    });
    const syntax = await tools.runQuery({
      connectionId: connection.id,
      query: "SELECT FROM WHERE",
    });
    const path = await tools.runQuery({
      connectionId: connection.id,
      query: "PRAGMA database_list",
    });

    // A script that stopped part-way keeps the first statement's result and
    // names the one that failed, without SQLite's text.
    const script = await tools.runQuery({
      connectionId: connection.id,
      query: "SELECT 1 AS one; SELECT * FROM password_letmein_missing_table",
    });

    expect(data(missing)).toEqual({ error: "no such table: no_such_table" });
    expect(String(data(syntax).error)).toContain("syntax error");
    expect(path.isError).toBe(true);
    expect(script.isError).toBe(true);
    expect(data(script)).toMatchObject({
      columns: ["one"],
      rows: [[1]],
      error:
        "The script stopped part-way: statement 2 of 2 failed; the 1 result set(s) shown came before the error. The error of a statement inside a script is not returned; run that statement alone to see it.",
    });
    expect(script.text).not.toMatch(/letmein|no such/);
    for (const outcome of [missing, syntax, path, script]) {
      expect(outcome.text).not.toContain(directory);
      expect(outcome.text).not.toContain("notes.db");
    }
  });

  it("reports that the file could not be opened without naming it", async () => {
    await open();
    await rm(connection.filePath as string);
    const tools = await createTools();

    // Calls that arrive together wait for one attempt and get one answer.
    const outcomes = await Promise.all(
      Array.from({ length: 3 }, () =>
        tools.listDatabases({ connectionId: connection.id }),
      ),
    );

    expect(outcomes.map(data)).toEqual(
      Array.from({ length: 3 }, () => ({
        error:
          'Connection "Notes" could not be opened. Check that the configured SQLite database file exists and that RapiDB can read it.',
      })),
    );
    expect(mcpDrivers).toHaveLength(1);
    expect(tools.sqliteSessionCount).toBe(0);
    // A read-only handle does not create the file either.
    expect(existsSync(connection.filePath as string)).toBe(false);
  });

  it("distinguishes an invalid database file from a missing one", async () => {
    await open();
    await writeFile(connection.filePath as string, "not a SQLite database");
    const tools = await createTools();

    const outcome = await tools.listDatabases({ connectionId: connection.id });

    expect(outcome.isError).toBe(true);
    expect(data(outcome)).toEqual({
      error:
        'Connection "Notes" could not be opened. The configured file is not a valid SQLite database.',
    });
  });

  it.each([
    "delete",
    "wal",
  ] as const)("reads a %s-mode database while the user has uncommitted changes", async (journalMode) => {
    await open(journalMode);
    const tools = await createTools();
    const count = async () =>
      data(
        await tools.runQuery({
          connectionId: connection.id,
          query: "SELECT count(*) FROM notes",
        }),
      ).rows;

    // Nobody else has the file open: also true for a WAL database that was
    // closed cleanly and has no -wal or -shm file left.
    expect(await count()).toEqual([[1]]);

    await connectUser();
    const startedAt = Date.now();
    const transaction = user.query(
      `BEGIN; INSERT INTO notes VALUES (2, 'uncommitted'); ${slow(3_000_000)}; COMMIT;`,
    );
    await new Promise((resolve) => setTimeout(resolve, 60));

    // The last committed state, without waiting for the transaction.
    expect(await count()).toEqual([[1]]);
    expect(Date.now() - startedAt).toBeLessThan(250);

    expect((await transaction).error).toBeUndefined();
    expect(await count()).toEqual([[2]]);
    expect((await user.query("PRAGMA journal_mode")).rows).toEqual([
      { __col_0: journalMode },
    ]);
  });

  it("does not hold up the user's writes to a WAL database during a long read", async () => {
    await open("wal");
    await connectUser();
    const tools = await createTools();
    await tools.listDatabases({ connectionId: connection.id });

    const read = tools.runQuery({
      connectionId: connection.id,
      query: slow(6_000_000, "c, notes"),
    });
    await new Promise((resolve) => setTimeout(resolve, 60));
    const startedAt = Date.now();
    const written = await user.query(
      "INSERT INTO notes VALUES (3, 'meanwhile')",
    );

    expect(written.affectedRows).toBe(1);
    expect(Date.now() - startedAt).toBeLessThan(150);
    expect((await read).isError).toBe(false);
  });

  it("makes the user's write wait for a long read in rollback-journal mode, and nothing worse", async () => {
    await open("delete");
    await connectUser();
    const tools = await createTools();
    await tools.listDatabases({ connectionId: connection.id });

    const read = tools.runQuery({
      connectionId: connection.id,
      query: slow(6_000_000, "c, notes"),
    });
    await new Promise((resolve) => setTimeout(resolve, 60));
    const written = await user.query("INSERT INTO notes VALUES (3, 'after')");

    // SQLite's file lock: the write went through once the read was done.
    expect(written.affectedRows).toBe(1);
    expect((await read).isError).toBe(false);
    expect(user.isConnected()).toBe(true);
  });

  it("ends its process when told to, with nothing left running", async () => {
    await open();
    const tools = await createTools();
    const running = tools.runQuery({
      connectionId: connection.id,
      query: RUNAWAY,
    });
    await new Promise((resolve) => setTimeout(resolve, 150));
    expect(tools.sqliteSessionCount).toBe(1);

    await tools.dispose();

    expect(tools.sqliteSessionCount).toBe(0);
    expect((await running).isError).toBe(true);
    // The file is free again: nothing holds a handle on it.
    await rm(connection.filePath as string);
    expect(existsSync(connection.filePath as string)).toBe(false);
  });

  describe("a WAL database the user also has open", () => {
    // SQLite folds the write-ahead log into the database file when the last
    // handle closes, if that handle can write. MCP's cannot, so it has to
    // be gone before the user's is closed, on every way that happens.
    const closings: Array<[string, () => Promise<unknown>]> = [
      ["disconnects", () => manager.disconnectFrom(connection.id)],
      ["disconnects all connections", () => manager.disconnectAll()],
      ["connects again", () => manager.connectTo(connection.id, "explicit")],
      ["deletes the connection", () => manager.removeConnection(connection.id)],
      [
        "changes the file path in settings.json",
        async () => {
          store.setConnections([
            { ...connection, filePath: join(directory, "elsewhere.db") },
          ]);
          store.fireConfigurationChange("rapidb.connections", "rapidb");
          await vi.waitFor(() => expect(user.isConnected()).toBe(false));
        },
      ],
      ["closes the window", () => manager.dispose()],
    ];

    it.each(
      closings,
    )("leaves every committed row in the one file when the user %s", async (label, close) => {
      await open("wal");
      await connectUser();
      const tools = await createTools();
      // The user works in RapiDB; an agent reads through MCP now and then.
      await tools.listDatabases({ connectionId: connection.id });
      await user.query(
        "INSERT INTO notes VALUES (2, 'committed by the user'), (3, 'also committed')",
      );
      expect(
        data(
          await tools.runQuery({
            connectionId: connection.id,
            query: "SELECT count(*) FROM notes",
          }),
        ).rows,
      ).toEqual([[3]]);
      expect(liveMcpProcesses()).toBe(1);

      await close();
      // Whatever a reconnect opened is closed like any other session.
      if (label === "connects again") {
        await manager.disconnectFrom(connection.id);
      }

      expect(liveMcpProcesses()).toBe(0);
      expect(databaseFiles()).toEqual(["notes.db"]);
      expect(await rowsInFileAlone()).toBe(3);
    });

    it("does so as well when a statement of MCP is running at that moment", async () => {
      await open("wal");
      await connectUser();
      const tools = await createTools();
      await tools.listDatabases({ connectionId: connection.id });
      await user.query("INSERT INTO notes VALUES (2, 'committed')");
      const running = tools.runQuery({
        connectionId: connection.id,
        query: RUNAWAY,
      });
      await new Promise((resolve) => setTimeout(resolve, 150));
      const startedAt = Date.now();

      await manager.disconnectFrom(connection.id);

      // MCP's process was ended, not waited for.
      expect(Date.now() - startedAt).toBeLessThan(1_500);
      // The agent's call is told that a retry will do.
      expect(data(await running)).toEqual({
        error:
          "The connection changed while the request was running. Retry the request.",
      });
      expect(databaseFiles()).toEqual(["notes.db"]);
      expect(await rowsInFileAlone()).toBe(2);
    });

    it("does not let a call open the file again while the user's handle is closing", async () => {
      await open("wal");
      await connectUser();
      const tools = await createTools();
      await tools.listDatabases({ connectionId: connection.id });
      await user.query("INSERT INTO notes VALUES (2, 'committed')");

      const disconnecting = manager.disconnectFrom(connection.id);
      // Calls that arrive at every stage of the disconnect.
      const during: Promise<McpToolOutcome>[] = [];
      for (let tick = 0; tick < 20; tick += 1) {
        during.push(tools.listDatabases({ connectionId: connection.id }));
        await Promise.resolve();
      }
      await disconnecting;
      await Promise.all(during);

      // Each was refused, or ran before MCP's process was ended; none
      // started a process that outlived the user's handle.
      await Promise.all(services.map((service) => service.closeSessions()));
      expect(databaseFiles()).toEqual(["notes.db"]);
      expect(await rowsInFileAlone()).toBe(2);
    });

    it("lets the user's disconnect go ahead when MCP's process cannot be ended in time", async () => {
      await open("wal");
      await connectUser();
      const { McpToolService: Tools } = await import(
        "../../src/extension/mcp/mcpTools"
      );
      const stuck = {
        connect: async () => undefined,
        isConnected: () => true,
        query: async () => ({ columns: ["m"], rows: [{ __col_0: "wal" }] }),
        listDatabases: async () => [{ name: "main", schemas: [] }],
        // Never finishes, and would fail if it did.
        disconnect: () =>
          new Promise<void>((_resolve, reject) =>
            setTimeout(() => reject(new Error("cannot stop")), 60_000).unref(),
          ),
      };
      const tools = new Tools({
        connectionManager: manager,
        createSqliteDriver: () => stuck as never,
      });
      await tools.listDatabases({ connectionId: connection.id });
      const startedAt = Date.now();

      await manager.disconnectFrom(connection.id);

      // Bounded by the manager's cleanup budget, and the user is disconnected.
      expect(Date.now() - startedAt).toBeLessThan(3_000);
      expect(user.isConnected()).toBe(false);
      expect(manager.isConnected(connection.id)).toBe(false);
    });
  });

  it("leaves an empty write-ahead log behind when only MCP had a WAL database open", async () => {
    await open("wal");
    expect(databaseFiles()).toEqual(["notes.db"]);
    const tools = await createTools();

    await tools.listDatabases({ connectionId: connection.id });
    // A read-only handle on a WAL database needs these two files.
    expect(databaseFiles()).toEqual([
      "notes.db",
      "notes.db-shm",
      "notes.db-wal",
    ]);
    await tools.closeSessions();

    // It cannot remove them either; nothing is in them, and the database
    // file alone is complete.
    expect(databaseFiles()).toEqual([
      "notes.db",
      "notes.db-shm",
      "notes.db-wal",
    ]);
    expect(statSync(join(directory, "notes.db-wal")).size).toBe(0);
    expect(await rowsInFileAlone()).toBe(1);
  });

  it("tells a call to retry when another call's time limit ended their process", async () => {
    await open("wal");
    const tools = await createTools({ operationTimeoutMs: 600 });
    await tools.listDatabases({ connectionId: connection.id });

    const runaway = tools.runQuery({
      connectionId: connection.id,
      query: RUNAWAY,
    });
    await new Promise((resolve) => setTimeout(resolve, 300));
    // Waits behind the first statement, with time of its own left when the
    // process is ended.
    const behind = tools.runQuery({
      connectionId: connection.id,
      query: "SELECT count(*) FROM notes",
    });

    expect(data(await runaway).error).toContain("exceeded the MCP time limit");
    expect(data(await behind)).toEqual({
      error:
        "The connection changed while the request was running. Retry the request.",
    });
    // And the retry works.
    expect(
      data(
        await tools.runQuery({
          connectionId: connection.id,
          query: "SELECT count(*) FROM notes",
        }),
      ).rows,
    ).toEqual([[1]]);
  });

  it("ends its process on Disconnect for a connection the user never opened", async () => {
    await open();
    const tools = await createTools();
    await tools.listDatabases({ connectionId: connection.id });
    expect(liveMcpProcesses()).toBe(1);

    await manager.disconnectFrom(connection.id);

    expect(tools.sqliteSessionCount).toBe(0);
    expect(liveMcpProcesses()).toBe(0);
    // And opens one again when it is asked to.
    expect(
      (await tools.listDatabases({ connectionId: connection.id })).isError,
    ).toBe(false);
  });

  it("starts one process, and leaves none, when calls arrive together after its process died", async () => {
    await open();
    const tools = await createTools();
    await tools.listDatabases({ connectionId: connection.id });
    // The process dies from outside, as after a crash.
    const worker = (
      mcpDrivers[0] as unknown as {
        worker: { child?: { kill(signal: string): void } };
      }
    ).worker;
    worker.child?.kill("SIGKILL");
    await vi.waitFor(() => expect(mcpDrivers[0].isConnected()).toBe(false));

    const outcomes = await Promise.all(
      Array.from({ length: 6 }, () =>
        tools.listDatabases({ connectionId: connection.id }),
      ),
    );

    expect(outcomes.map((outcome) => data(outcome))).toEqual(
      Array.from({ length: 6 }, () => ({
        databases: ["main"],
        totalCount: 1,
        offset: 0,
        hasMore: false,
        truncated: false,
      })),
    );
    expect(mcpDrivers).toHaveLength(2);
    expect(liveMcpProcesses()).toBe(1);
    expect(tools.sqliteSessionCount).toBe(1);

    await tools.dispose();
    expect(liveMcpProcesses()).toBe(0);
  });

  it("does not make the user's write fail during a long read of a rollback-journal database", async () => {
    // The user's handle waits 5 seconds for a lock. Their own operation
    // timeout is left at a value that plays no part here.
    await open("delete", 60);
    await connectUser();
    const tools = await createTools();
    await tools.listDatabases({ connectionId: connection.id });

    const startedAt = Date.now();
    // Would run for about ten seconds, holding its read lock throughout.
    const read = tools.runQuery({
      connectionId: connection.id,
      query: slow(110_000_000, "c, notes"),
    });
    await new Promise((resolve) => setTimeout(resolve, 300));
    const written = await user
      .query("INSERT INTO notes VALUES (3, 'while the agent reads')")
      .then(
        (result) => `ok ${result.affectedRows}`,
        (error: Error) => `FAILED ${error.message}`,
      );
    const writeDoneAfter = Date.now() - startedAt;

    expect(written).toBe("ok 1");
    // It waited for MCP's statement, which was ended at its shorter limit.
    expect(writeDoneAfter).toBeLessThan(4_500);
    expect(data(await read)).toEqual({
      error:
        "The operation exceeded the MCP time limit of 3 seconds for SQLite databases that are not in WAL mode and was cancelled. Narrow the request.",
    });
    expect(user.isConnected()).toBe(true);
    expect((await user.query("SELECT count(*) FROM notes")).rows).toEqual([
      { __col_0: 2 },
    ]);
  }, 20_000);

  it("gives a WAL database the full time limit", async () => {
    await open("wal");
    const tools = await createTools({ sqliteRollbackJournalMs: 150 });

    const outcome = await tools.runQuery({
      connectionId: connection.id,
      query: slow(4_000_000),
    });

    // Longer than the limit that applies outside WAL mode.
    expect(outcome.isError).toBe(false);
    expect(Number(data(outcome).executionTimeMs)).toBeGreaterThan(150);
  });
});
