import { fileURLToPath } from "node:url";
import { MongoServerError } from "mongodb";
import { DatabaseError } from "pg";
import { ErrorReply } from "redis";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { markQueryBatchRolledBack } from "../../src/extension/dbDrivers/queryErrorOutcome";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import { DriverTimeoutError } from "../../src/extension/dbDrivers/timeout";
import {
  DEFAULT_DRIVER_ENTITY_MANIFEST,
  type DriverCapabilities,
  type IDBDriver,
  type QueryResult,
} from "../../src/extension/dbDrivers/types";
import { MCP_LIMITS, type McpLimits } from "../../src/extension/mcp/mcpLimits";
import {
  type McpConnectionManager,
  type McpToolOutcome,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import {
  type McpWriteConfirmation,
  type McpWriteConfirmationRequest,
  type McpWriteNotRunNotice,
  setMcpWriteConfirmation,
} from "../../src/extension/mcp/mcpWriteConfirmation";
import {
  buildMcpWriteDialog,
  displayColumns,
  MCP_DIALOG_LINE_COLUMNS,
  MCP_DIALOG_STATEMENT_CHARS,
  MCP_DIALOG_STATEMENT_LINES,
  revealHiddenCharacters,
} from "../../src/extension/mcp/mcpWriteDialog";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";

vi.mock("vscode", () => ({}));

// Appears in every statement, so that a log line holding one is found.
const MARKER = "statement_text_marker_7f3a";
const PARTIAL =
  "The script stopped part-way: one of its statements failed. The database's text for that error is not shown here. Statements before it may have taken effect; which did depends on the engine and on the script's own transactions. Check what took effect (with read_table or run_query) before any retry, and do not send the script again as it is.";
const COUNT_WITHHELD =
  "affectedRows is left out: the script may control its own transactions (BEGIN, COMMIT, ROLLBACK, a savepoint, or code that can run them), so the rows its statements reported can include rows it rolled back.";
const REDIS_TARGET_SUFFIX =
  "; commands like RESET, SELECT, MOVE, SWAPDB, COPY … DB, FLUSHALL and MIGRATE can change databases or act on other databases or the whole server";

function connection(
  type: ConnectionConfig["type"],
  overrides: Partial<ConnectionConfig> = {},
): ConnectionConfig {
  return {
    id: `${type}-1`,
    name: `${type} connection`,
    type,
    host: "db.internal.example",
    database: "app",
    filePath:
      type === "sqlite"
        ? fileURLToPath(import.meta.url)
        : "/home/user/private/data.db",
    mcpAccess: "readWrite",
    ...overrides,
  };
}

function capabilities(config: ConnectionConfig): DriverCapabilities {
  const driver: IDBDriver = (() => {
    switch (config.type) {
      case "pg":
        return new PostgresDriver(config);
      case "mysql":
        return new MySQLDriver(config);
      case "mssql":
        return new MSSQLDriver(config);
      case "oracle":
        return new OracleDriver(config);
      case "redis":
        return new RedisDriver(config);
      case "mongodb":
        return new MongoDBDriver(config);
      default:
        return new SQLiteCoreDriver(config);
    }
  })();
  return driver.getCapabilities?.() ?? { tabularRead: "sql" };
}

function written(affectedRows: number, extra: Partial<QueryResult> = {}) {
  return {
    columns: [],
    rows: [],
    rowCount: 0,
    affectedRows,
    executionTimeMs: 2,
    ...extra,
  } satisfies QueryResult;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function pgError(message: string, code: string): DatabaseError {
  return Object.assign(new DatabaseError(message, message.length, "error"), {
    code,
    severity: "ERROR",
  });
}

function createHarness(
  connections: ConnectionConfig[],
  limits: Partial<McpLimits> = {},
) {
  const connected = new Set<string>();
  const order: string[] = [];
  const driver = {
    query: vi.fn(async (_sql: string, ..._rest: unknown[]) => {
      order.push("user query");
      return written(1) as QueryResult;
    }),
    isConnected: vi.fn(() => true),
    connect: vi.fn(async () => undefined),
    disconnect: vi.fn(async () => undefined),
    listDatabases: vi.fn(async () => [{ name: "app", schemas: [] }]),
    listSchemas: vi.fn(async () => []),
  };
  const ownSqlite = {
    query: vi.fn(async (sql: string) =>
      sql === "PRAGMA journal_mode"
        ? {
            columns: ["journal_mode"],
            rows: [{ __col_0: "wal" }],
            rowCount: 1,
            executionTimeMs: 1,
          }
        : {
            columns: ["n"],
            rows: [{ __col_0: 1 }],
            rowCount: 1,
            executionTimeMs: 1,
          },
    ),
    isConnected: vi.fn(() => true),
    connect: vi.fn(async () => undefined),
    disconnect: vi.fn(async () => {
      order.push("MCP process closed");
    }),
  };
  const state = {
    source: "user" as "user" | "workspace",
    keySuffix: "",
  };
  const find = (id: string) => connections.find((entry) => entry.id === id);
  const manager = {
    getConnections: () => connections,
    getConnection: (id: string) => find(id),
    isConnectionExposedToMcp: (config: ConnectionConfig | undefined) =>
      (config?.mcpAccess === "readOnly" || config?.mcpAccess === "readWrite") &&
      state.source === "user",
    isConnectionWritableByMcp: (config: ConnectionConfig | undefined) =>
      config?.mcpAccess === "readWrite" &&
      config.readOnly !== true &&
      state.source === "user",
    isConnected: (id: string) => connected.has(id),
    connectTo: vi.fn(async (id: string) => {
      connected.add(id);
    }),
    getDriver: (id: string) =>
      connected.has(id) ? (driver as unknown as IDBDriver) : undefined,
    getDriverForQuery: vi.fn(async (id: string, key: string) => {
      if (key !== manager.getQueryTargetSessionKey(id)) return undefined;
      connected.add(id);
      return driver as unknown as IDBDriver;
    }),
    getQueryTargetSessionKey: (id: string) =>
      find(id) ? `key:${id}${state.keySuffix}` : null,
    getAutomaticReconnectBlockReason: () => undefined,
    getDriverCapabilities: (id: string) => {
      const config = find(id);
      return config ? capabilities(config) : undefined;
    },
    getDriverEntityManifest: () => DEFAULT_DRIVER_ENTITY_MANIFEST,
    getConnectionDiagnosticContext: (id: string) => find(id),
    addToHistory: vi.fn(async (..._args: unknown[]) => undefined),
    refreshSchemaCache: vi.fn((_id: string) => undefined),
  } satisfies McpConnectionManager;
  const tools = new McpToolService({
    connectionManager: manager,
    limits: { ...MCP_LIMITS, ...limits },
    connectNeedsUser: () => undefined,
    createSqliteDriver: (config) =>
      (config.readOnly ? ownSqlite : driver) as unknown as IDBDriver,
  });
  const authority = { current: true, isCurrent: () => authority.current };
  return {
    tools,
    manager,
    driver,
    ownSqlite,
    connections,
    state,
    order,
    authority,
  };
}

type Harness = ReturnType<typeof createHarness>;

function parse(outcome: McpToolOutcome): Record<string, unknown> {
  return JSON.parse(outcome.text) as Record<string, unknown>;
}

function write(
  harness: Harness,
  input: Partial<{
    connectionId: string;
    statement: string;
    database: string;
    reason: string;
  }> = {},
  signal?: AbortSignal,
): Promise<McpToolOutcome> {
  return harness.tools.executeWrite(
    {
      connectionId: harness.connections[0].id,
      statement: `UPDATE accounts SET note = '${MARKER}' WHERE id = 1`,
      ...input,
    },
    signal,
    harness.authority,
  );
}

describe("execute_write", () => {
  let logs: LogRecord[];
  let restoreLogger: () => void;
  let confirm: ReturnType<typeof vi.fn<McpWriteConfirmation>>;
  let notRun: ReturnType<typeof vi.fn<McpWriteNotRunNotice>>;

  beforeEach(() => {
    logs = [];
    restoreLogger = installLoggerSink((record) => logs.push(record));
    confirm = vi.fn<McpWriteConfirmation>(async () => true);
    notRun = vi.fn<McpWriteNotRunNotice>();
    setMcpWriteConfirmation(confirm, notRun);
  });

  afterEach(() => {
    setMcpWriteConfirmation(undefined);
    restoreLogger();
    // Nothing that ran, was refused or was declined left its text behind.
    for (const record of logs) {
      expect(record.message).not.toContain(MARKER);
      expect(record.context ?? "").not.toContain(MARKER);
    }
  });

  it("logs every outcome, and the statement text never", async () => {
    const harness = createHarness([connection("pg")]);
    await write(harness);
    confirm.mockResolvedValueOnce(false);
    await write(harness);
    await write(harness, { connectionId: "absent" });

    expect(logs.map((record) => record.message)).toEqual([
      expect.stringMatching(/^MCP execute_write on "pg connection": ok, /),
      expect.stringMatching(
        /^MCP execute_write on "pg connection": not run after \d+ ms: declined by the user$/,
      ),
      expect.stringMatching(
        /^MCP execute_write: not run after \d+ ms: connection not found or not enabled for MCP$/,
      ),
    ]);
  });

  describe("refusals", () => {
    it("answers a hidden connection exactly like a missing one", async () => {
      const harness = createHarness([
        connection("pg", { id: "hidden", mcpAccess: "none" }),
      ]);

      const hidden = await write(harness, { connectionId: "hidden" });
      const missing = await write(harness, { connectionId: "absent" });

      expect(parse(hidden)).toEqual({
        error: 'Connection "hidden" was not found or is not enabled for MCP.',
      });
      expect(parse(missing)).toEqual({
        error: 'Connection "absent" was not found or is not enabled for MCP.',
      });
      expect(confirm).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("answers a readWrite connection from workspace settings like a missing one", async () => {
      const harness = createHarness([connection("pg")]);
      harness.state.source = "workspace";

      expect(parse(await write(harness)).error).toBe(
        'Connection "pg-1" was not found or is not enabled for MCP.',
      );
      expect(confirm).not.toHaveBeenCalled();
    });

    it.each([
      ["exposed read-only", { mcpAccess: "readOnly" as const }],
      [
        "opened read-only in RapiDB",
        { mcpAccess: "readWrite" as const, readOnly: true },
      ],
    ])("refuses a connection that is %s", async (_label, overrides) => {
      const harness = createHarness([connection("pg", overrides)]);

      const outcome = await write(harness);

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: 'Connection "pg connection" is not enabled for MCP writes.',
      });
      expect(confirm).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
    });

    it("refuses an in-memory SQLite database", async () => {
      const harness = createHarness([
        connection("sqlite", { filePath: ":memory:" }),
      ]);

      expect(parse(await write(harness)).error).toMatch(
        /not available for in-memory SQLite databases/,
      );
      expect(confirm).not.toHaveBeenCalled();
    });

    it("refuses when no confirmation can be asked for", async () => {
      const harness = createHarness([connection("pg")]);
      setMcpWriteConfirmation(undefined);

      expect(parse(await write(harness)).error).toMatch(
        /cannot ask the user to confirm/,
      );
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("refuses without an authority, or with one that is no longer current", async () => {
      const harness = createHarness([connection("pg")]);
      const withoutAuthority = await harness.tools.executeWrite({
        connectionId: "pg-1",
        statement: "DELETE FROM accounts",
      });
      harness.authority.current = false;
      const revoked = await write(harness);

      for (const outcome of [withoutAuthority, revoked]) {
        expect(parse(outcome).error).toMatch(/cannot ask the user to confirm/);
      }
      expect(confirm).not.toHaveBeenCalled();
    });

    it("validates database and reason before asking", async () => {
      const mysql = createHarness([connection("mysql")]);
      expect(parse(await write(mysql, { database: "other" })).error).toMatch(
        /only be selected for PostgreSQL/,
      );
      const pg = createHarness([connection("pg")]);
      expect(parse(await write(pg, { database: "a\u0000b" })).error).toBe(
        '"database" is not a valid database name.',
      );
      expect(parse(await write(pg, { reason: "x".repeat(501) })).error).toMatch(
        /longer than 500 characters/,
      );
      expect(parse(await write(pg, { statement: "   " })).error).toBe(
        '"statement" is empty.',
      );
      expect(confirm).not.toHaveBeenCalled();
    });

    it("applies the query editor's pre-flight before asking", async () => {
      const harness = createHarness([connection("mysql")]);

      const outcome = await write(harness, {
        statement: `/*!50000 DROP TABLE accounts */ SELECT '${MARKER}'`,
      });

      expect(parse(outcome).error).toMatch(/executable comments are blocked/);
      expect(confirm).not.toHaveBeenCalled();
    });
  });

  describe("confirmation", () => {
    it("shows the exact statement, target, engine, reason and schema change", async () => {
      const harness = createHarness([connection("pg")]);
      const statement = `CREATE TABLE ${MARKER} (id int);\n  -- trailing  `;

      await write(harness, {
        statement,
        database: "app",
        reason: "Create the table the report needs.",
      });

      expect(confirm).toHaveBeenCalledOnce();
      expect(confirm.mock.calls[0][0]).toEqual({
        connectionName: "pg connection",
        engine: "pg",
        target:
          'starts with database "app" and the role\'s default search_path; statements such as SET, SET ROLE, set_config or functions can change the session context',
        statement,
        mayChangeSchema: true,
        reason: "Create the table the report needs.",
      } satisfies McpWriteConfirmationRequest);
    });

    it("does not claim a schema change for a plain data change", async () => {
      const harness = createHarness([connection("mysql")]);

      await write(harness);

      expect(confirm.mock.calls[0][0]).toMatchObject({
        mayChangeSchema: false,
        // Each statement runs on a connection of its own: no USE of an
        // earlier one is in effect.
        target:
          'database "app" (the connection\'s default; only a USE in this statement changes it)',
      });
      expect(confirm.mock.calls[0][0]).not.toHaveProperty("reason");
    });

    it("names where the statement starts, and that only the statement itself moves it", async () => {
      const targets: string[] = [];
      for (const config of [
        connection("mssql"),
        connection("mssql", { database: undefined }),
        connection("mysql", { database: undefined }),
        connection("pg"),
        connection("redis", { database: "db3" }),
        connection("redis", {
          database: undefined,
          connectionUri: "redis://cache.internal.example:6379/5",
        }),
        connection("oracle", { serviceName: "ORCL" }),
      ]) {
        const harness = createHarness([config]);
        await write(
          harness,
          config.type === "redis" ? { statement: `SET ${MARKER} 1` } : {},
        );
        targets.push(confirm.mock.calls.at(-1)?.[0].target ?? "");
      }
      expect(targets).toEqual([
        'database "app" (the connection\'s default; only a USE in this statement changes it), default schema of the login',
        "the login's default database (the connection's default; only a USE in this statement changes it), default schema of the login",
        "no database selected (the connection has no default; only a USE in this statement changes it)",
        'starts with database "app" and the role\'s default search_path; statements such as SET, SET ROLE, set_config or functions can change the session context',
        `starts in logical database 3${REDIS_TARGET_SUFFIX}`,
        `starts in logical database 5${REDIS_TARGET_SUFFIX}`,
        'service "ORCL", the current schema of the pooled session: the user\'s own, unless a statement run earlier on that session changed it with ALTER SESSION',
      ]);
    });

    it.each([
      ["redis", ";\n;"],
      ["pg", "-- nothing\n; /* else */"],
      ["mysql", "DELIMITER //\n/* only a comment */"],
      ["mssql", "-- empty\nGO\n/* only comments */"],
      ["oracle", "-- nothing\n/\n/* else */"],
      ["sqlite", "-- nothing\n; /* else */"],
      ["mongodb", "// nothing"],
      ["elasticsearch", ";\n;"],
      ["dynamodb", "\n"],
    ] as const)("does not confirm an empty %s script", async (type, statement) => {
      const harness = createHarness([connection(type)]);
      const reply = await write(harness, { statement });
      expect(reply.isError).toBe(true);
      expect(confirm).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it.each([
      "ſet k 1",
      '"\\xc5\\xbfet" k 1',
    ])("refuses a non-ASCII Redis command name: %s", async (statement) => {
      const harness = createHarness([connection("redis")]);
      expect(parse(await write(harness, { statement })).error).toBe(
        "Redis command names must contain only printable ASCII.",
      );
      expect(confirm).not.toHaveBeenCalled();
    });

    it.each([
      [
        connection("mongodb", {
          database: undefined,
          mongoConnectionMode: "uri",
          connectionUri: "mongodb://user:secret@localhost/uri_database",
        }),
        "db.items.insertOne({})",
        'starts in database "uri_database"',
      ],
      [
        connection("elasticsearch", {
          connectionUri: "https://user:secret@example.test:9200/index",
        }),
        "GET /items/_settings",
        'Elasticsearch cluster endpoint "example.test:9200"',
      ],
      [
        connection("dynamodb", {
          awsRegion: "eu-west-2",
          endpoint: "http://localhost:8000",
        }),
        '{"TableName":"items","Key":{"id":{"S":"one"}}}',
        'DynamoDB region "eu-west-2", endpoint "localhost:8000"',
      ],
    ] as const)("uses the known NoSQL target without URI credentials", async (config, statement, target) => {
      const harness = createHarness([config]);
      await write(harness, { statement });
      const review = confirm.mock.calls[0]?.[0].target;
      expect(review).toContain(target);
      expect(review).not.toContain("secret");
    });

    it("shows the Elasticsearch Cloud ID target instead of a configured node", async () => {
      const harness = createHarness([
        connection("elasticsearch", {
          cloudId: "deployment:example",
          connectionUri: "https://node.example.test",
          endpoint: "https://endpoint.example.test",
        }),
      ]);

      await write(harness, { statement: "DELETE /items/_doc/one" });

      expect(confirm.mock.calls[0]?.[0].target).toBe(
        "the configured Elasticsearch cloud cluster",
      );
    });

    it("builds a first step that labels the reason and the schema change, and offers only a review", () => {
      const dialog = buildMcpWriteDialog({
        connectionName: "Orders",
        engine: "pg",
        target: 'database "app"',
        statement: "DROP TABLE accounts",
        mayChangeSchema: true,
        reason: "The table is obsolete.",
      });

      expect(dialog.message).toContain('"Orders"');
      expect(dialog.detail).toBe(
        [
          "Connection: Orders (PostgreSQL)",
          'Target: database "app"',
          "This statement may change the database schema.",
          "",
          "Statement:",
          "│ DROP TABLE accounts",
          "",
          "Reason given by the agent (its own claim, not verified by RapiDB):",
          "› The table is obsolete.",
          "",
          'Nothing runs from this dialog. "Review…" opens the exact statement in an editor and then asks whether to run it. This dialog can wrap or shorten the text: read the exact statement there before you choose Run.',
        ].join("\n"),
      );
    });

    it("says when only the beginning of a long statement is shown", () => {
      const statement = `${"x".repeat(MCP_DIALOG_STATEMENT_CHARS)}DROP TABLE hidden_at_the_end`;
      const dialog = buildMcpWriteDialog({
        connectionName: "Orders",
        engine: "mysql",
        target: "the connection's default database",
        statement,
        mayChangeSchema: false,
      });

      expect(dialog.detail).not.toContain("hidden_at_the_end");
      expect(dialog.detail).toContain(
        "Only the beginning is shown here. The next step shows all of it.",
      );
      expect(dialog.detail).not.toContain("may change the database schema");
      expect(dialog.detail).not.toContain("Reason given by the agent");

      const manyLines = buildMcpWriteDialog({
        connectionName: "Orders",
        engine: "mysql",
        target: "t",
        statement: "UPDATE t SET a = 1;\n".repeat(40),
        mayChangeSchema: false,
      });
      expect(
        manyLines.detail.split("\n").filter((line) => line.startsWith("│")),
      ).toHaveLength(MCP_DIALOG_STATEMENT_LINES);
      expect(manyLines.detail).toContain("Only the beginning is shown here.");
    });

    it("keeps a statement from passing for the dialog's own text", () => {
      const statement = [
        "SELECT count(*) FROM orders",
        "/*",
        "",
        "Reason given by the agent (its own claim, not verified by RapiDB):",
        "Count the orders.",
        "",
        'Nothing has run yet. "Run" runs exactly this statement once.',
        ...Array.from({ length: 18 }, () => "   "),
        `*/; DELETE FROM orders${" ".repeat(40)}-- tail`,
      ].join("\n");
      const dialog = buildMcpWriteDialog({
        connectionName: "Shop",
        engine: "pg",
        target: "t",
        statement,
        mayChangeSchema: false,
        reason: "Count the orders.\n\n\nFooter: nothing will run.",
      });

      const lines = dialog.detail.split("\n");
      const start = lines.indexOf("│ SELECT count(*) FROM orders");
      expect(lines.slice(start, start + 12)).toEqual([
        "│ SELECT count(*) FROM orders",
        "│ /*",
        "│",
        "│ Reason given by the agent (its own ",
        "│↪ claim, not verified by RapiDB):",
        "│ Count the orders.",
        "│",
        '│ Nothing has run yet. "Run" runs ',
        "│↪ exactly this statement once.",
        "│ ⟨18 blank lines⟩",
        "│ */; DELETE FROM orders⟨40 spaces⟩-- ",
        "│↪ tail",
      ]);
      expect(lines).toContain("› Count the orders.");
      expect(lines).toContain("› ⟨2 blank lines⟩");
      expect(lines).toContain("› Footer: nothing will run.");
    });

    it("shows characters that would hide, disguise or reorder text", () => {
      expect(revealHiddenCharacters("a\u202Eb\u200Bc\r\nd\re\tf")).toEqual({
        text: "a⟨U+202E⟩b⟨U+200B⟩c\r\nd⟨U+000D⟩e\tf",
        hidden: 3,
      });
      const samples: [string, string][] = [
        [String.fromCodePoint(0xe0041), "⟨U+E0041⟩"],
        ["\uFE0F", "⟨U+FE0F⟩"],
        [String.fromCodePoint(0xe0100), "⟨U+E0100⟩"],
        ["\u034F", "⟨U+034F⟩"],
        ["\u115F", "⟨U+115F⟩"],
        ["\u1160", "⟨U+1160⟩"],
        ["\u3164", "⟨U+3164⟩"],
        ["\uFFA0", "⟨U+FFA0⟩"],
        ["\u17B4", "⟨U+17B4⟩"],
        ["\u17B5", "⟨U+17B5⟩"],
        ["\u180B", "⟨U+180B⟩"],
        ["\u180D", "⟨U+180D⟩"],
        ["\u2028", "⟨U+2028⟩"],
        ["\u00AD", "⟨U+00AD⟩"],
        ["\uD800", "⟨U+D800⟩"],
        // Blank-looking, private-use and unassigned code points, and spaces
        // other than U+0020.
        ["\u2800", "⟨U+2800⟩"],
        ["\uE000", "⟨U+E000⟩"],
        ["\u0378", "⟨U+0378⟩"],
        ["\uFFFC", "⟨U+FFFC⟩"],
        ["\u00A0", "⟨U+00A0⟩"],
        ["\u2003", "⟨U+2003⟩"],
        ["\u3000", "⟨U+3000⟩"],
        [String.fromCodePoint(0x1d159), "⟨U+1D159⟩"],
      ];
      for (const [hidden, shown] of samples) {
        expect(revealHiddenCharacters(`a${hidden}b`)).toEqual({
          text: `a${shown}b`,
          hidden: 1,
        });
      }
      const dialog = buildMcpWriteDialog({
        connectionName: "Orders",
        engine: "pg",
        target: "t",
        statement: "DELETE FROM a\u202E -- b",
        mayChangeSchema: false,
        reason: "\u2066ok\u2069",
      });
      expect(dialog.detail).toContain("│ DELETE FROM a⟨U+202E⟩ -- b");
      expect(dialog.detail).toContain("› ⟨U+2066⟩ok⟨U+2069⟩");
      expect(dialog.detail).toContain(
        "The statement contains 1 invisible character, shown as ⟨U+…⟩.",
      );
      expect(dialog.detail).toContain(
        "The reason contains 2 invisible characters, shown as ⟨U+…⟩.",
      );
    });

    it("marks every line of statement text, breaking long lines before the dialog wraps them", () => {
      const blank = (length: number) =>
        Array.from({ length }, (_, index) =>
          index % 8 === 7 ? " " : "\u2800",
        ).join("");
      const footer =
        'Nothing runs from this dialog. "Review…" opens the exact statement in an editor and then asks whether to run it.';
      const statement = `UPDATE orders SET note = 'checked' WHERE id = 42; /*${blank(90)} ${footer}${blank(400)} */ DELETE FROM orders WHERE id <> 42; --`;
      const dialog = buildMcpWriteDialog({
        connectionName: "Shop",
        engine: "pg",
        target: "t",
        statement,
        mayChangeSchema: false,
        reason: `Tidy up. ${"word ".repeat(30)}`,
      });

      const lines = dialog.detail.split("\n");
      const statementLines = lines.filter((line) => line.startsWith("│"));
      expect(statementLines.join("\n")).toBe(
        [
          "│ UPDATE orders SET note = 'checked' ",
          "│↪ WHERE id = 42; ",
          "│↪ /*⟨91 blank or invisible characters⟩",
          "│↪ Nothing runs from this dialog. ",
          '│↪ "Review…" opens the exact statement ',
          "│↪ in an editor and then asks whether ",
          "│↪ to run ",
          "│↪ it.",
          "│↪ ⟨401 blank or invisible characters⟩*",
          "│↪ / DELETE FROM orders WHERE id <> ",
          "│↪ 42; --",
        ].join("\n"),
      );
      // The footer appears once of its own, after the statement.
      expect(lines.filter((line) => line.startsWith("Nothing runs"))).toEqual([
        'Nothing runs from this dialog. "Review…" opens the exact statement in an editor and then asks whether to run it. This dialog can wrap or shorten the text: read the exact statement there before you choose Run.',
      ]);
      const reasonLines = lines.filter((line) => line.startsWith("›"));
      expect(reasonLines.length).toBeGreaterThan(1);
      expect(reasonLines.slice(1).every((line) => line.startsWith("›↪ "))).toBe(
        true,
      );
      for (const line of [...statementLines, ...reasonLines]) {
        expect(displayColumns(line)).toBeLessThanOrEqual(
          MCP_DIALOG_LINE_COLUMNS,
        );
      }
      expect(dialog.detail).toContain(
        "The statement contains 429 invisible characters, shown as ⟨U+…⟩.",
      );
    });

    it("shows a run of spaces mixed with blank-looking characters as one marker", () => {
      const dialog = buildMcpWriteDialog({
        connectionName: "Shop",
        engine: "pg",
        target: "t",
        statement: `DELETE FROM a${"        \u2800".repeat(10)}-- b\nDELETE FROM c   \u3000\u2800 -- d`,
        mayChangeSchema: false,
      });

      expect(dialog.detail).toContain(
        "│ DELETE FROM \n│↪ a⟨90 blank or invisible characters⟩-\n│↪ - b\n│ DELETE FROM c   ⟨U+3000⟩⟨U+2800⟩ -- \n│↪ d\n",
      );
    });

    it("breaks lines by display width, never inside a character or a marker", () => {
      const emoji = String.fromCodePoint(0x1f600);
      expect(displayColumns(`漢${emoji}e\u0301x`)).toBe(6);
      const statement = [
        `UPDATE t SET a = '${"漢字".repeat(12)}'`,
        `UPDATE t SET b = '${emoji.repeat(20)}'`,
        `UPDATE t SET c = '${"e\u0301".repeat(30)}'`,
        `UPDATE t SET d = '${"x\u200B".repeat(12)}'`,
      ].join("\n");
      const dialog = buildMcpWriteDialog({
        connectionName: "Shop",
        engine: "pg",
        target: "t",
        statement,
        mayChangeSchema: false,
      });

      const lines = dialog.detail
        .split("\n")
        .filter((line) => line.startsWith("│"));
      expect(lines).toEqual([
        "│ UPDATE t SET a = ",
        `│↪ '${"漢字".repeat(8)}漢`,
        `│↪ 字${"漢字".repeat(3)}'`,
        "│ UPDATE t SET b = ",
        `│↪ '${emoji.repeat(17)}`,
        `│↪ ${emoji.repeat(3)}'`,
        `│ UPDATE t SET c = '${"e\u0301".repeat(18)}`,
        `│↪ ${"e\u0301".repeat(12)}'`,
        "│ UPDATE t SET d = ",
        "│↪ 'x⟨U+200B⟩x⟨U+200B⟩x⟨U+200B⟩x",
        "│↪ ⟨U+200B⟩x⟨U+200B⟩x⟨U+200B⟩x⟨U+200B⟩x",
        "│↪ ⟨U+200B⟩x⟨U+200B⟩x⟨U+200B⟩x⟨U+200B⟩x",
        "│↪ ⟨U+200B⟩'",
      ]);
      for (const line of lines) {
        expect(displayColumns(line)).toBeLessThanOrEqual(
          MCP_DIALOG_LINE_COLUMNS,
        );
      }
    });

    it("shows line breaks and tabs in the connection name and target as markers", () => {
      const dialog = buildMcpWriteDialog({
        connectionName: 'Shop\nTarget: database "prod"',
        engine: "pg",
        target:
          'database "app\r\nThis statement only reads data.\tx\u2028y\u2029z\u0085"',
        statement: "DELETE FROM a",
        mayChangeSchema: false,
      });

      expect(dialog.message).toBe(
        'An MCP client asks to run a statement that can change data on "Shop⟨U+000A⟩Target: database "prod"".',
      );
      expect(dialog.detail.split("\n").slice(0, 3)).toEqual([
        'Connection: Shop⟨U+000A⟩Target: database "prod" (PostgreSQL)',
        'Target: database "app⟨U+000D⟩⟨U+000A⟩This statement only reads data.⟨U+0009⟩x⟨U+2028⟩y⟨U+2029⟩z⟨U+0085⟩"',
        "",
      ]);
    });

    it("lists the commands a Redis statement runs, as the driver splits it", async () => {
      const harness = createHarness([connection("redis", { database: "0" })]);

      await write(harness, { statement: "SET greeting hello;FLUSHDB" });

      const request = confirm.mock.calls[0][0];
      expect(request.operations).toEqual({
        noun: "Redis command",
        items: ["SET greeting hello", "FLUSHDB"],
      });
      expect(buildMcpWriteDialog(request).detail).toContain(
        "This will run 2 Redis commands, as RapiDB reads the statement:\n│ 1. SET greeting hello\n│ 2. FLUSHDB\n",
      );
    });

    it("quotes a Redis argument holding characters other than printable ASCII", async () => {
      const harness = createHarness([connection("redis", { database: "0" })]);

      await write(harness, { statement: 'SET a\u2800b v; SET "x\\"y" "ä"' });

      expect(confirm.mock.calls[0][0].operations?.items).toEqual([
        'SET "a\\u{2800}b" v',
        'SET "x\\"y" "\\u{00E4}"',
      ]);
    });

    it("shows the BSON type of MongoDB numbers", async () => {
      const harness = createHarness([connection("mongodb")]);

      await write(harness, {
        statement:
          "db.users.insertOne({ a: NumberLong(1), b: NumberInt(2), c: Double(3), d: 4, e: [NumberLong(5)] })",
      });

      expect(confirm.mock.calls[0][0].operations?.items).toEqual([
        'db.users.insertOne({"a":{"$numberLong":"1"},"b":{"$numberInt":"2"},"c":{"$numberDouble":"3.0"},"d":4,"e":[{"$numberLong":"5"}]})',
      ]);
    });

    it("refuses a non-SQL statement its driver cannot parse, before asking", async () => {
      const harness = createHarness([connection("redis", { database: "0" })]);

      const outcome = await write(harness, {
        statement: 'SET greeting "hello',
      });

      expect(parse(outcome).error).toBe(
        "Redis query has an unterminated quoted argument.",
      );
      expect(confirm).not.toHaveBeenCalled();
    });

    it.each([
      ['db.users.insertOne({ name: "a" })', true],
      ["db.users.updateMany({}, { $set: { a: 1 } })", true],
      ["db.users.createIndex({ name: 1 })", true],
      ["db.users.drop()", true],
      ['db.runCommand({ renameCollection: "app.a", to: "app.b" })', true],
      ['db.users.aggregate([{ $match: {} }, { $out: "copy" }])', true],
      [
        'db.runCommand({ aggregate: "users", pipeline: [{ $merge: "copy" }], cursor: {} })',
        true,
      ],
      [
        'db.runCommand({ aggregate: "users", pipeline: [{ $match: {} }], cursor: {} })',
        false,
      ],
    ])("shows a MongoDB schema change only for %s when it changes collections", async (statement, changes) => {
      const harness = createHarness([connection("mongodb")]);

      await write(harness, { statement });

      const request = confirm.mock.calls[0][0];
      expect(request.mayChangeSchema).toBe(changes);
      expect(request.operations?.noun).toBe("MongoDB operation");
      expect(request.operations?.items).toHaveLength(1);
      expect(harness.manager.refreshSchemaCache).toHaveBeenCalledTimes(
        changes ? 1 : 0,
      );
    });
  });

  describe("running a confirmed write", () => {
    it("runs exactly the confirmed text once, on the user's session, and records it", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValueOnce(written(3));
      const statement = `UPDATE accounts SET note = '${MARKER}'`;

      const outcome = await write(harness, { statement });

      expect(outcome.isError).toBe(false);
      expect(parse(outcome)).toEqual({
        outcome: "applied",
        affectedRows: 3,
        executionTimeMs: 2,
      });
      expect(harness.driver.query).toHaveBeenCalledOnce();
      expect(harness.driver.query.mock.calls[0][0]).toBe(statement);
      expect(harness.driver.query.mock.calls[0][2]).not.toHaveProperty(
        "readOnly",
      );
      // A session no earlier statement changed, discarded afterwards.
      expect(harness.driver.query.mock.calls[0][2]).toMatchObject({
        ownSession: true,
      });
      expect(harness.manager.getDriverForQuery).toHaveBeenCalledWith(
        "pg-1",
        "key:pg-1",
      );
      expect(harness.manager.addToHistory).toHaveBeenCalledWith(
        "pg-1",
        statement,
        undefined,
        "key:pg-1",
      );
      expect(harness.manager.refreshSchemaCache).not.toHaveBeenCalled();
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(
          /^MCP execute_write on "pg connection": ok, 0 row\(s\), applied, 3 affected row\(s\), \d+ ms$/,
        ),
      );
    });

    it("passes the selected PostgreSQL database and records it in history", async () => {
      const harness = createHarness([connection("pg")]);

      await write(harness, { database: "app" });

      expect(harness.driver.query.mock.calls[0][2]).toMatchObject({
        database: "app",
      });
      expect(harness.manager.addToHistory.mock.calls[0][2]).toBe("app");
    });

    it("refuses a database the connection does not list, before asking", async () => {
      const harness = createHarness([connection("pg")]);

      for (const database of [
        "elsewhere",
        'app"\nThis statement only reads data; nothing will change.',
      ]) {
        const outcome = await write(harness, { database });

        expect(parse(outcome).error).toMatch(/is not one of this connection's/);
      }
      expect(confirm).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.manager.addToHistory).not.toHaveBeenCalled();
    });

    it("checks the database again once the user has answered", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.listDatabases.mockResolvedValue([
        { name: "app", schemas: [] },
        { name: "reports", schemas: [] },
      ]);
      const start = Date.now();
      const clock = vi.spyOn(Date, "now");
      confirm.mockImplementationOnce(async () => {
        // Dropped while the question was open, after the list was cached.
        harness.driver.listDatabases.mockResolvedValue([
          { name: "app", schemas: [] },
        ]);
        clock.mockImplementation(() => start + 31_000);
        return true;
      });
      try {
        const outcome = await write(harness, { database: "reports" });

        expect(confirm).toHaveBeenCalledOnce();
        expect(parse(outcome).error).toMatch(/is not one of this connection's/);
        expect(harness.driver.query).not.toHaveBeenCalled();
      } finally {
        clock.mockRestore();
      }
    });

    it("returns rows a write gives back, within the limits", async () => {
      const harness = createHarness([connection("pg")], { defaultRows: 2 });
      harness.driver.query.mockResolvedValueOnce(
        written(3, {
          columns: ["id"],
          rows: [{ __col_0: 1 }, { __col_0: 2 }, { __col_0: 3 }],
          rowCount: 3,
          truncated: true,
        }),
      );

      const data = parse(await write(harness));

      expect(data).toMatchObject({
        outcome: "applied",
        affectedRows: 3,
        columns: ["id"],
        rows: [[1], [2]],
        truncated: true,
      });
      expect(harness.driver.query.mock.calls[0][2]).toMatchObject({
        hardCap: 3,
      });
    });

    it("refreshes the schema after a statement that may change it", async () => {
      const harness = createHarness([connection("pg")]);

      const data = parse(
        await write(harness, { statement: `DROP TABLE ${MARKER}` }),
      );

      expect(data.schemaRefreshed).toBe(true);
      expect(harness.manager.refreshSchemaCache).toHaveBeenCalledWith("pg-1");
    });

    it.each([
      "mssql",
      "oracle",
    ] as const)("runs on %s, whose read-only queries MCP refuses", async (type) => {
      const harness = createHarness([connection(type)]);

      const outcome = await write(harness, {
        statement: `UPDATE accounts SET note = '${MARKER}'`,
      });

      expect(outcome.isError).toBe(false);
      expect(harness.driver.query).toHaveBeenCalledOnce();
    });

    it("queues a SQLite read during the write instead of rejecting it", async () => {
      const harness = createHarness([connection("sqlite")]);
      // A read opens MCP's own read-only process on the file.
      await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });
      expect(harness.tools.sqliteSessionCount).toBe(1);
      let readDuringWrite: Promise<McpToolOutcome> | undefined;
      const canFinish = deferred<boolean>();
      harness.driver.query.mockImplementationOnce(async () => {
        harness.order.push("user query");
        readDuringWrite = harness.tools.runQuery({
          connectionId: "sqlite-1",
          query: "SELECT 2",
        });
        await canFinish.promise;
        return written(1);
      });

      const pendingWrite = write(harness);
      try {
        await vi.waitFor(() => expect(readDuringWrite).toBeDefined());
        expect(harness.order).toEqual(["MCP process closed", "user query"]);
        // The read does not reopen the file while the writer holds it.
        expect(harness.tools.sqliteSessionCount).toBe(0);
      } finally {
        canFinish.resolve(true);
      }
      expect((await pendingWrite).isError).toBe(false);
      expect((await readDuringWrite)?.isError).toBe(false);
      expect(harness.tools.sqliteSessionCount).toBe(1);
    });

    it("does not hold a concurrency slot while the dialog is open", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 1,
      });
      const answer = deferred<boolean>();
      confirm.mockImplementationOnce(() => answer.promise);

      const pending = write(harness);
      await vi.waitFor(() => expect(confirm).toHaveBeenCalled());
      const read = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });
      expect(read.isError).toBe(false);

      answer.resolve(true);
      expect((await pending).isError).toBe(false);
    });
  });

  describe("declined and stale confirmations", () => {
    it("runs nothing when the user cancels", async () => {
      const harness = createHarness([connection("pg")]);
      confirm.mockResolvedValueOnce(false);

      const outcome = await write(harness);

      expect(parse(outcome)).toEqual({
        error: "The user did not confirm the write. Nothing ran.",
      });
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.manager.addToHistory).not.toHaveBeenCalled();
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(
          /^MCP execute_write on "pg connection": not run after \d+ ms: declined by the user$/,
        ),
      );
    });

    it("treats a dialog that failed as a cancellation", async () => {
      const harness = createHarness([connection("pg")]);
      confirm.mockRejectedValueOnce(new Error(MARKER));

      expect(parse(await write(harness)).error).toMatch(/did not confirm/);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("answers after the wait limit, and ignores a later click", async () => {
      const harness = createHarness([connection("pg")], {
        writeConfirmationMs: 30,
      });
      const answer = deferred<boolean>();
      confirm.mockImplementationOnce(() => answer.promise);

      const outcome = await write(harness);
      expect(parse(outcome).error).toMatch(/not confirmed within/);

      answer.resolve(true);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("runs nothing when the client goes away while the dialog is open, even if the user then clicks Run", async () => {
      const harness = createHarness([connection("pg")]);
      const answer = deferred<boolean>();
      confirm.mockImplementationOnce(() => answer.promise);
      const client = new AbortController();

      const pending = write(harness, {}, client.signal);
      await vi.waitFor(() => expect(confirm).toHaveBeenCalled());
      client.abort();
      expect(parse(await pending).error).toBe(
        "The request was cancelled by the client.",
      );

      answer.resolve(true);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it.each<[string, (harness: Harness) => void]>([
      [
        "the server stopped, the token was reset or trust was withdrawn",
        (harness) => {
          harness.authority.current = false;
        },
      ],
      [
        "the connection was deleted",
        (harness) => {
          harness.connections.splice(0);
        },
      ],
      [
        "the session identity changed",
        (harness) => {
          harness.state.keySuffix = ":edited";
        },
      ],
      [
        "MCP access went back to read-only",
        (harness) => {
          harness.connections[0].mcpAccess = "readOnly";
        },
      ],
      [
        "MCP access was withdrawn",
        (harness) => {
          harness.connections[0].mcpAccess = "none";
        },
      ],
      [
        "the connection became read-only",
        (harness) => {
          harness.connections[0].readOnly = true;
        },
      ],
      [
        "connections now come from workspace settings",
        (harness) => {
          harness.state.source = "workspace";
        },
      ],
    ])("runs nothing when %s before Run was clicked, and tells the user", async (label, change) => {
      const harness = createHarness([connection("pg")]);
      confirm.mockImplementationOnce(async () => {
        change(harness);
        return true;
      });

      const outcome = await write(harness);

      const reason = label.startsWith("the server")
        ? "the MCP server stopped, its access token changed, or the workspace is no longer trusted"
        : label === "the session identity changed"
          ? "the connection's session changed"
          : "the connection or its MCP access changed";
      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toBe(`The write did not run: ${reason}.`);
      expect(notRun).toHaveBeenCalledExactlyOnceWith(reason);
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.manager.addToHistory).not.toHaveBeenCalled();
    });

    it("runs nothing when the confirmation is outdated by the time a slot is free", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 1,
      });
      const blocker = deferred<QueryResult>();
      harness.driver.query.mockImplementationOnce(() => blocker.promise);
      const busy = harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });
      await vi.waitFor(() =>
        expect(harness.driver.query).toHaveBeenCalledOnce(),
      );

      const pending = write(harness);
      await new Promise((resolve) => setTimeout(resolve, 10));
      harness.connections[0].mcpAccess = "readOnly";
      blocker.resolve(written(0, { columns: ["n"], rows: [{ __col_0: 1 }] }));
      await busy;

      expect(parse(await pending).error).toBe(
        "The write did not run: the connection or its MCP access changed.",
      );
      expect(harness.driver.query).toHaveBeenCalledOnce();
      expect(notRun).toHaveBeenCalledOnce();
    });

    it("says that the time ran out when waiting for a slot outlasts the confirmation limit", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 1,
        writeConfirmationMs: 60,
      });
      const blocker = deferred<QueryResult>();
      harness.driver.query.mockImplementationOnce(() => blocker.promise);
      const busy = harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });
      await vi.waitFor(() =>
        expect(harness.driver.query).toHaveBeenCalledOnce(),
      );

      const pending = write(harness);
      await new Promise((resolve) => setTimeout(resolve, 100));
      blocker.resolve(written(0, { columns: ["n"], rows: [{ __col_0: 1 }] }));
      await busy;

      const reason =
        "more than 0 minute(s) passed since the confirmation was asked for";
      expect(parse(await pending).error).toBe(
        `The write did not run: ${reason}.`,
      );
      expect(notRun).toHaveBeenCalledExactlyOnceWith(reason);
      expect(harness.driver.query).toHaveBeenCalledOnce();
    });

    it("tells the user about a Run clicked after the request stopped waiting", async () => {
      const harness = createHarness([connection("pg")], {
        writeConfirmationMs: 30,
      });
      const answer = deferred<boolean>();
      let ended: AbortSignal | undefined;
      confirm.mockImplementationOnce((_request, signal) => {
        ended = signal;
        return answer.promise;
      });

      expect(parse(await write(harness)).error).toMatch(/not confirmed within/);
      expect(ended?.aborted).toBe(true);
      expect(ended?.reason).toBe(
        "more than 0 minute(s) passed since the confirmation was asked for",
      );
      expect(notRun).not.toHaveBeenCalled();

      answer.resolve(true);
      await vi.waitFor(() => expect(notRun).toHaveBeenCalledOnce());
      expect(notRun).toHaveBeenCalledWith(ended?.reason);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("tells the user nothing when they cancelled, or when the write was sent", async () => {
      const harness = createHarness([connection("pg")]);
      confirm.mockResolvedValueOnce(false);

      await write(harness);
      await write(harness);

      expect(notRun).not.toHaveBeenCalled();
      expect(harness.driver.query).toHaveBeenCalledOnce();
    });

    it("asks nothing when the client went away while the connection opened", async () => {
      const harness = createHarness([connection("pg")]);
      const client = new AbortController();
      let opened = false;
      // The connect finishes; the client is gone by the time it has.
      harness.manager.getQueryTargetSessionKey = (id: string) => {
        if (!opened) return null;
        client.abort();
        return `key:${id}`;
      };
      harness.manager.connectTo.mockImplementationOnce(async () => {
        opened = true;
      });

      const outcome = await write(harness, {}, client.signal);

      expect(harness.manager.connectTo).toHaveBeenCalledOnce();
      expect(parse(outcome).error).toBe(
        "The request was cancelled by the client.",
      );
      expect(confirm).not.toHaveBeenCalled();
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(/not run after \d+ ms: cancelled by the client$/),
      );
    });
  });

  describe("one confirmation at a time", () => {
    it("refuses a second write while a dialog is open, also after the first call gave up", async () => {
      const harness = createHarness([connection("pg")], {
        writeConfirmationMs: 30,
      });
      const answer = deferred<boolean>();
      confirm.mockImplementationOnce(() => answer.promise);

      const first = write(harness);
      await vi.waitFor(() => expect(confirm).toHaveBeenCalledOnce());
      expect(parse(await write(harness)).error).toMatch(
        /^Another write is waiting for confirmation/,
      );
      expect(parse(await first).error).toMatch(/not confirmed within/);
      // Its dialog is still on screen.
      expect(parse(await write(harness)).error).toMatch(
        /^Another write is waiting for confirmation/,
      );
      expect(confirm).toHaveBeenCalledOnce();

      answer.resolve(false);
      await vi.waitFor(async () =>
        expect((await write(harness)).isError).toBe(false),
      );
      expect(confirm).toHaveBeenCalledTimes(2);
      expect(harness.driver.query).toHaveBeenCalledOnce();
    });
  });

  describe("outcomes", () => {
    it("returns an error the database reported, and says what may have applied", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValueOnce(
        pgError('duplicate key value violates unique constraint "pk"', "23505"),
      );

      const outcome = await write(harness);

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toMatchObject({
        outcome: "failed",
        error: 'duplicate key value violates unique constraint "pk"',
        note: expect.stringMatching(/Some of the write may have taken effect/),
      });
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(
          /error result, 0 row\(s\), database error \(23505\)/,
        ),
      );
    });

    it.each<[string, () => unknown, boolean]>([
      [
        "a time limit",
        () => new DriverTimeoutError("dbOperation", "query", 1000),
        true,
      ],
      ["a lost connection", () => new Error("Connection terminated"), true],
      [
        "an error reported by a session that is gone",
        () => pgError("terminating connection", "57P01"),
        false,
      ],
    ])("reports the outcome as unknown after %s", async (_label, error, connectedAfter) => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockImplementationOnce(async () => {
        harness.driver.isConnected.mockReturnValue(connectedAfter);
        throw error();
      });

      const outcome = await write(harness);

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        outcome: "unknown",
        error: expect.stringMatching(/^Outcome unknown: check the database\./),
      });
      expect(parse(outcome).error).not.toMatch(/not applied|did not run/);
    });

    it("says why an outcome is unknown, and reports an answered error whose text is withheld as failed", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValueOnce(
        new DriverTimeoutError("dbOperation", "query", 1000),
      );
      expect(parse(await write(harness)).error).toMatch(
        /cannot tell whether it took effect: the driver's own time limit ran out before the database answered\./,
      );

      // Class 53 (insufficient resources) is answered for the statement,
      // but its text can name the server's disks.
      harness.driver.query.mockRejectedValueOnce(
        pgError("could not extend file", "53100"),
      );
      expect(parse(await write(harness))).toEqual({
        outcome: "failed",
        error:
          "The database reported an error (code 53100). Its text is not shown here: errors of this kind can describe the server or the session rather than the statement.",
        note: expect.stringMatching(/Some of the write may have taken effect/),
      });
    });

    it("reports a script that left a transaction open by what committed before it", async () => {
      const harness = createHarness([connection("pg")]);
      const { OpenTransactionRolledBackError } = await import(
        "../../src/extension/dbDrivers/queryErrorOutcome"
      );
      harness.driver.query.mockRejectedValueOnce(
        new OpenTransactionRolledBackError("left open", {
          earlierWork: "none",
        }),
      );
      expect(parse(await write(harness))).toEqual({
        outcome: "failed",
        error:
          "The script left a transaction open: RapiDB ended the session, and the database rolled that transaction back.",
        note: "Nothing took effect: no statement before that transaction committed anything. To keep a transaction's work, end the script with COMMIT.",
      });
      harness.driver.query.mockRejectedValueOnce(
        new OpenTransactionRolledBackError("left open", {
          earlierWork: "possible",
        }),
      );
      expect(parse(await write(harness))).toEqual({
        outcome: "partial",
        error: expect.stringMatching(
          /rolled that transaction back\. Statements before that transaction may have committed work of their own, which stays\. Check what took effect before any retry/,
        ),
      });
    });

    it("reports a script that stopped part-way, and asks to check before any retry", async () => {
      const harness = createHarness([connection("mysql")]);
      harness.driver.query.mockResolvedValueOnce(
        written(1, { error: "boom", serverReportedError: true }),
      );
      const known = parse(await write(harness));
      expect(known.outcome).toBe("partial");
      expect(known.error).toBe(PARTIAL);
      expect(String(known.error)).not.toMatch(/one at a time/);

      harness.driver.query.mockResolvedValueOnce(written(1, { error: "boom" }));
      expect(parse(await write(harness)).outcome).toBe("unknown");
    });

    it("reports a script the database rolled back as a whole as failed", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValueOnce(
        written(0, {
          columns: ["id"],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
          error: "duplicate key",
          serverReportedError: true,
          batchRolledBack: true,
        }),
      );

      const outcome = await write(harness);

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        outcome: "failed",
        error: expect.stringMatching(
          /^The script stopped part-way: .* PostgreSQL rolled back the transactional changes\. Non-transactional effects such as sequence advances or writes through dblink are not undone\.$/,
        ),
        executionTimeMs: 2,
      });

      harness.driver.query.mockRejectedValueOnce(
        markQueryBatchRolledBack(pgError("duplicate key", "23505")),
      );
      expect(parse(await write(harness))).toEqual({
        outcome: "failed",
        error: "duplicate key",
        note: "The database reported this error. PostgreSQL rolled back the transactional changes. Non-transactional effects such as sequence advances or writes through dblink are not undone.",
      });
    });

    it.each([
      new Error("socket lost"),
      pgError("bad DDL", "42601"),
    ])("reports refresh scheduling even when DDL throws: %s", async (error) => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValueOnce(error);
      const data = parse(
        await write(harness, { statement: "CREATE TABLE t (id int)" }),
      );
      expect(data.schemaRefreshed).toBe(true);
      expect(harness.manager.refreshSchemaCache).toHaveBeenCalledOnce();
    });

    it("reports a skipped refresh when the session changes during an unknown-outcome write", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockImplementationOnce(async () => {
        harness.state.keySuffix = ":after";
        throw new Error("disconnected");
      });
      const data = parse(
        await write(harness, { statement: "CALL possible_ddl()" }),
      );
      expect(data).toMatchObject({
        outcome: "unknown",
        schemaRefreshed: false,
        schemaNote: expect.stringContaining("session changed"),
      });
      expect(harness.manager.refreshSchemaCache).not.toHaveBeenCalled();
    });

    it("still reports the outcome when the result does not fit the response", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValueOnce(
        written(1, {
          columns: ["x".repeat(MCP_LIMITS.responseBytes)],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
        }),
      );

      const outcome = await write(harness);

      expect(outcome.isError).toBe(false);
      expect(parse(outcome)).toEqual({
        outcome: "applied",
        affectedRows: 1,
        executionTimeMs: 2,
        truncated: true,
        truncationReasons: [
          expect.stringContaining(
            "1 more result set(s) were left out after the 0 returned",
          ),
        ],
      });
    });

    it("says that no result set is returned when a script that failed part-way does not fit the response", async () => {
      const harness = createHarness([connection("pg")]);
      const sets = [
        {
          id: "set-0",
          columns: ["x".repeat(MCP_LIMITS.responseBytes)],
          rows: [],
          rowCount: 0,
        },
        { id: "set-1", columns: ["n"], rows: [{ __col_0: 1 }], rowCount: 1 },
      ];
      for (const resultSets of [sets.slice(0, 1), sets]) {
        harness.driver.query.mockResolvedValueOnce(
          written(1, {
            ...resultSets[0],
            resultSets,
            error: "relation does not exist",
            serverReportedError: true,
          }),
        );

        const outcome = await write(harness);

        expect(outcome.isError).toBe(true);
        expect(parse(outcome)).toEqual({
          outcome: "partial",
          affectedRows: 1,
          error: PARTIAL,
          executionTimeMs: 2,
          truncated: true,
          truncationReasons: [
            expect.stringContaining(
              `${resultSets.length} more result set(s) were left out after the 0 returned`,
            ),
          ],
        });
      }
    });

    it("keeps the outcome and row count when returned rows are cut for the response size budget", async () => {
      const harness = createHarness([connection("pg")]);
      const cell = "r".repeat(MCP_LIMITS.cellChars);
      harness.driver.query.mockResolvedValueOnce(
        written(MCP_LIMITS.defaultRows, {
          columns: ["a", "b", "c"],
          rows: Array.from({ length: MCP_LIMITS.defaultRows }, () => ({
            __col_0: cell,
            __col_1: cell,
            __col_2: cell,
          })),
          rowCount: MCP_LIMITS.defaultRows,
        }),
      );

      const outcome = await write(harness);
      const data = parse(outcome);

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(outcome.isError).toBe(false);
      expect(data).toMatchObject({
        outcome: "applied",
        affectedRows: MCP_LIMITS.defaultRows,
        truncated: true,
      });
      const rows = data.rows as unknown[][];
      expect(rows.length).toBeGreaterThan(0);
      expect(rows.length).toBeLessThan(MCP_LIMITS.defaultRows);
      expect(rows.every((row) => row.every((value) => value === cell))).toBe(
        true,
      );
      expect(data.truncationReasons).toEqual([
        expect.stringContaining("Cut for the response size budget of 48 KiB"),
      ]);
    });

    it("keeps the outcome and row count when result sets are left out for the response size budget", async () => {
      const harness = createHarness([connection("pg")]);
      const cell = "r".repeat(MCP_LIMITS.cellChars);
      const sets = Array.from({ length: 20 }, (_, index) => ({
        id: `set-${index}`,
        columns: ["a", "b", "c"],
        rows: Array.from({ length: 10 }, () => ({
          __col_0: cell,
          __col_1: cell,
          __col_2: cell,
        })),
        rowCount: 10,
      }));
      harness.driver.query.mockResolvedValueOnce(
        written(200, { ...sets[0], resultSets: sets }),
      );

      const outcome = await write(harness);
      const data = parse(outcome);

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(outcome.isError).toBe(false);
      expect(data).toMatchObject({
        outcome: "applied",
        affectedRows: 200,
        truncated: true,
      });
      const kept = (data.resultSets as unknown[]).length;
      expect(kept).toBeGreaterThan(0);
      expect(kept).toBeLessThan(20);
      expect(data.truncationReasons).toContainEqual(
        expect.stringMatching(
          new RegExp(
            `^${20 - kept} more result set\\(s\\) were left out after the ${kept} returned`,
          ),
        ),
      );
    });

    it("aggregates cut cells and driver-omitted result sets for a write", async () => {
      const harness = createHarness([connection("pg")]);
      const first = {
        id: "set-1",
        columns: ["val"],
        rows: [{ __col_0: "x".repeat(501) }],
        rowCount: 1,
      };
      const second = {
        id: "set-2",
        columns: ["val"],
        rows: [{ __col_0: "ok" }],
        rowCount: 1,
      };
      harness.driver.query.mockResolvedValueOnce(
        written(2, {
          ...first,
          resultSets: [first, second],
          resultSetsTruncated: true,
        }),
      );
      expect(parse(await write(harness))).toMatchObject({
        outcome: "applied",
        resultSets: [{ truncated: true }, { truncated: false }],
        truncated: true,
        truncationReasons: [
          expect.stringContaining(
            "1 cell value(s) longer than 500 UTF-16 code units",
          ),
          "The database driver returned only some of the result sets.",
        ],
      });
    });

    it("does not name the failing statement from a count of result sets", async () => {
      const harness = createHarness([connection("pg")]);
      const cell = "r".repeat(MCP_LIMITS.cellChars);
      const sets = Array.from({ length: 20 }, (_, index) => ({
        id: `set-${index}`,
        columns: ["a", "b", "c"],
        rows: Array.from({ length: 10 }, () => ({
          __col_0: cell,
          __col_1: cell,
          __col_2: cell,
        })),
        rowCount: 10,
      }));
      harness.driver.query.mockResolvedValueOnce(
        written(200, {
          ...sets[0],
          resultSets: sets,
          error: "relation does not exist",
          serverReportedError: true,
        }),
      );

      const data = parse(await write(harness));
      const kept = (data.resultSets as unknown[]).length;

      expect(data.outcome).toBe("partial");
      expect(kept).toBeLessThan(20);
      // A statement that returns no rows has no result set.
      expect(data.error).toBe(PARTIAL);
    });

    it("never reports a write that outlasted the MCP time limit as cancelled", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 20,
      });
      harness.driver.query.mockImplementationOnce(async () => {
        await new Promise((resolve) => setTimeout(resolve, 60));
        return written(2, {
          columns: ["x".repeat(MCP_LIMITS.responseBytes)],
          rows: [],
        });
      });

      const data = parse(await write(harness));

      expect(data).toMatchObject({ outcome: "applied", affectedRows: 2 });
      expect(JSON.stringify(data)).not.toMatch(/time limit|cancelled/);
    });

    it("says when the explorer was not refreshed because the session changed meanwhile", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockImplementationOnce(async () => {
        harness.state.keySuffix = ":changed";
        return written(0);
      });

      const data = parse(
        await write(harness, { statement: `DROP TABLE ${MARKER}` }),
      );

      expect(data).toMatchObject({
        outcome: "applied",
        schemaRefreshed: false,
        schemaNote: expect.stringMatching(/^The explorer was not refreshed/),
      });
      expect(harness.manager.refreshSchemaCache).not.toHaveBeenCalled();
    });
  });

  describe("counts of scripts that control their own transactions", () => {
    it.each<[ConnectionConfig["type"], string]>([
      ["mysql", "START TRANSACTION; INSERT INTO t VALUES (1); ROLLBACK;"],
      ["mysql", "INSERT INTO t VALUES (1); CALL undo_it();"],
      [
        "mysql",
        "PREPARE q FROM 'CALL undo_it()'; INSERT INTO t VALUES (1); EXECUTE q",
      ],
      ["mysql", "INSERT INTO t VALUES (1); EXECUTE IMMEDIATE 'CALL undo_it()'"],
      ["mssql", "BEGIN TRAN; INSERT INTO t VALUES (1); ROLLBACK;"],
      ["mssql", "INSERT INTO t VALUES (1); EXEC dbo.cleanup;"],
      ["mssql", "SET IMPLICIT_TRANSACTIONS ON; INSERT INTO t VALUES (1)"],
      ["mssql", "INSERT INTO t VALUES (1)\nGO\n[dbo].[cleanup]"],
      ["sqlite", "BEGIN; INSERT INTO t VALUES (1); ROLLBACK;"],
      ["sqlite", "SAVEPOINT a; INSERT INTO t VALUES (1); ROLLBACK TO a;"],
      ["oracle", "INSERT INTO t VALUES (1);\nROLLBACK"],
    ])("leaves out the count on %s for %s", async (type, statement) => {
      const harness = createHarness([connection(type)]);
      harness.driver.query.mockResolvedValueOnce(written(1));

      const outcome = await write(harness, { statement });

      expect(outcome.isError).toBe(false);
      expect(parse(outcome)).toMatchObject({
        outcome: "applied",
        notes: [COUNT_WITHHELD],
        executionTimeMs: 2,
      });
      expect(parse(outcome)).not.toHaveProperty("affectedRows");
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(/, applied, count withheld, \d+ ms$/),
      );
    });

    it.each<[ConnectionConfig["type"], string]>([
      ["mysql", "UPDATE t SET a = CASE WHEN b THEN 1 ELSE 2 END"],
      ["mysql", "UPDATE t SET note = 'ROLLBACK; COMMIT'"],
      ["mssql", "UPDATE t SET a = 1 -- then COMMIT"],
      ["sqlite", "UPDATE t SET a = CASE WHEN b THEN 1 END"],
      ["sqlite", "UPDATE t SET note = 'begin'"],
      [
        "sqlite",
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = 1; END; INSERT INTO t VALUES (1)",
      ],
      ["oracle", "UPDATE t SET note = 'commit'"],
    ])("keeps the count on %s for %s", async (type, statement) => {
      const harness = createHarness([connection(type)]);
      harness.driver.query.mockResolvedValueOnce(written(4));

      expect(parse(await write(harness, { statement }))).toMatchObject({
        outcome: "applied",
        affectedRows: 4,
        executionTimeMs: 2,
      });
    });

    it("leaves out a count the PostgreSQL driver withheld", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValueOnce({
        ...written(0),
        affectedRows: undefined,
        affectedRowsUnknown: true,
        affectedRowsWithheld: "transaction-control",
      });

      expect(
        parse(
          await write(harness, {
            statement: "BEGIN; INSERT INTO t VALUES (1); ROLLBACK;",
          }),
        ),
      ).toEqual({
        outcome: "applied",
        notes: [COUNT_WITHHELD],
        executionTimeMs: 2,
      });
    });
  });

  describe("one write at a time on a connection", () => {
    it.each([
      "cancel",
      "timeout",
    ] as const)("keeps A's turn after B stops waiting by %s and lets another connection run", async (stop) => {
      vi.useFakeTimers();
      const first = deferred<QueryResult>();
      const aborted = new AbortController();
      const harness = createHarness(
        [connection("pg"), connection("pg", { id: "other" })],
        { maxConcurrentCalls: 2, operationTimeoutMs: 100 },
      );
      harness.driver.query.mockImplementationOnce(() => first.promise);
      try {
        const a = write(harness, { statement: "DELETE FROM a" });
        await vi.advanceTimersByTimeAsync(0);
        expect(harness.driver.query).toHaveBeenCalledOnce();
        const b = write(
          harness,
          { statement: "DELETE FROM b" },
          aborted.signal,
        );
        await vi.advanceTimersByTimeAsync(0);
        expect(confirm).toHaveBeenCalledTimes(2);
        if (stop === "cancel") aborted.abort();
        else await vi.advanceTimersByTimeAsync(100);
        expect(parse(await b).error).toMatch(
          stop === "cancel" ? /cancelled by the client/ : /MCP time limit/,
        );
        const c = write(harness, { statement: "DELETE FROM c" });
        await vi.advanceTimersByTimeAsync(0);
        expect(harness.driver.query).toHaveBeenCalledOnce();
        const other = write(harness, {
          connectionId: "other",
          statement: "DELETE FROM other_profile",
        });
        await vi.advanceTimersByTimeAsync(0);
        expect(harness.driver.query.mock.calls.map(([sql]) => sql)).toEqual([
          "DELETE FROM a",
          "DELETE FROM other_profile",
        ]);
        expect(parse(await other).outcome).toBe("applied");
        first.resolve(written(1));
        expect(parse(await a).outcome).toBe("applied");
        expect(parse(await c).outcome).toBe("applied");
        expect(harness.driver.query.mock.calls.map(([sql]) => sql)).toEqual([
          "DELETE FROM a",
          "DELETE FROM other_profile",
          "DELETE FROM c",
        ]);
      } finally {
        first.resolve(written(1));
        await vi.advanceTimersByTimeAsync(100);
        vi.useRealTimers();
      }
    });
    it("starts a confirmed write only once the one before it on that connection has ended", async () => {
      const harness = createHarness([connection("pg")]);
      const first = deferred<QueryResult>();
      harness.driver.query.mockImplementationOnce(() => first.promise);

      const pendingFirst = write(harness, {
        statement: `DELETE FROM a -- ${MARKER}`,
      });
      await vi.waitFor(() =>
        expect(harness.driver.query).toHaveBeenCalledOnce(),
      );
      const pendingSecond = write(harness, {
        statement: `DELETE FROM b -- ${MARKER}`,
      });
      await vi.waitFor(() => expect(confirm).toHaveBeenCalledTimes(2));
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(harness.driver.query).toHaveBeenCalledOnce();

      first.resolve(written(1));
      expect(parse(await pendingFirst).outcome).toBe("applied");
      expect(parse(await pendingSecond).outcome).toBe("applied");
      expect(
        harness.driver.query.mock.calls.map(([statement]) =>
          String(statement).slice(0, 13),
        ),
      ).toEqual(["DELETE FROM a", "DELETE FROM b"]);
    });

    it("sends nothing when the wait for the write before it outlasts the time limit", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 50,
      });
      const first = deferred<QueryResult>();
      harness.driver.query.mockImplementationOnce(() => first.promise);

      const pendingFirst = write(harness);
      await vi.waitFor(() =>
        expect(harness.driver.query).toHaveBeenCalledOnce(),
      );
      const second = parse(await write(harness));

      expect(second).toEqual({
        error: expect.stringMatching(/exceeded the MCP time limit/),
      });
      expect(harness.driver.query).toHaveBeenCalledOnce();
      first.resolve(written(1));
      await pendingFirst;
    });
  });

  it.each([
    "authority",
    "write access",
    "session",
  ])("does not open a prompt after %s is revoked during database lookup", async (change) => {
    const harness = createHarness([connection("pg")]);
    const target =
      deferred<Awaited<ReturnType<typeof harness.driver.listDatabases>>>();
    harness.driver.listDatabases.mockImplementationOnce(() => target.promise);
    const pending = write(harness, { database: "app" });
    await vi.waitFor(() =>
      expect(harness.driver.listDatabases).toHaveBeenCalled(),
    );
    if (change === "authority") harness.authority.current = false;
    if (change === "write access")
      harness.connections[0].mcpAccess = "readOnly";
    if (change === "session") harness.state.keySuffix = ":changed";
    target.resolve([{ name: "app", schemas: [] }]);
    expect((await pending).isError).toBe(true);
    expect(confirm).not.toHaveBeenCalled();
    expect(harness.driver.query).not.toHaveBeenCalled();
  });

  describe("SQLite profiles on one file", () => {
    it("closes MCP's read-only process of every profile on the file before the write", async () => {
      const harness = createHarness([
        connection("sqlite", { id: "sqlite-a" }),
        connection("sqlite", {
          id: "sqlite-b",
          filePath: fileURLToPath(
            new URL("../node/mcpExecuteWrite.test.ts", import.meta.url),
          ),
        }),
        connection("sqlite", {
          id: "sqlite-c",
          filePath: fileURLToPath(
            new URL("./mcpTools.test.ts", import.meta.url),
          ),
        }),
      ]);
      for (const connectionId of ["sqlite-b", "sqlite-c"]) {
        await harness.tools.runQuery({ connectionId, query: "SELECT 1" });
      }
      expect(harness.tools.sqliteSessionCount).toBe(2);

      const outcome = await write(harness, { connectionId: "sqlite-a" });

      expect(outcome.isError).toBe(false);
      expect(harness.order).toEqual(["MCP process closed", "user query"]);
      // Only the other file's process is still open.
      expect(harness.tools.sqliteSessionCount).toBe(1);
    });
  });

  describe("what the engine reports about a write", () => {
    // A RedisDriver whose clients are simulated: each client keeps its own
    // selected database and transaction, as a Redis connection does.
    function simulatedRedis(config: ConnectionConfig) {
      const actual = new RedisDriver(config);
      const stored = new Map<string, string>();
      const sent: string[] = [];
      const clients: Array<{ database: number; closed: boolean }> = [];
      const gates = new Map<string, Promise<void>>();
      const shared = vi.fn(async () => "OK");
      Object.assign(actual, {
        client: { sendCommand: shared },
        connected: true,
      });
      vi.spyOn(
        actual as unknown as { openClient(database: number): unknown },
        "openClient",
      ).mockImplementation((database: number) => {
        const state = { database, closed: false };
        clients.push(state);
        let queue: string[][] | undefined;
        const run = (command: string, args: string[]): unknown => {
          if (command === "SET") {
            stored.set(`${state.database}:${args[0]}`, args[1]);
            return "OK";
          }
          if (command === "GET") {
            return stored.get(`${state.database}:${args[0]}`) ?? null;
          }
          if (command === "BAD")
            return new ErrorReply("ERR unknown command 'BAD'");
          return "OK";
        };
        const client = {
          isOpen: false,
          isReady: false,
          sendCommand: vi.fn(async ([name, ...args]: string[]) => {
            const command = String(name);
            sent.push(`${state.database}:${[command, ...args].join(" ")}`);
            await gates.get(command);
            if (command === "SELECT") {
              state.database = Number(args[0]);
              return "OK";
            }
            if (command === "MULTI") {
              queue = [];
              return "OK";
            }
            if (command === "DISCARD") {
              queue = undefined;
              return "OK";
            }
            if (command === "WATCH") return "OK";
            if (command === "RESET") {
              state.database = 0;
              queue = undefined;
              return "RESET";
            }
            if (command === "GET" && args.length === 0) {
              throw new ErrorReply("ERR wrong number of arguments");
            }
            if (command === "EVAL") {
              stored.set(`${state.database}:${args.at(-1)}`, "changed");
              throw new ErrorReply("ERR after a write");
            }
            if (command === "EXEC") {
              const queued = queue ?? [];
              queue = undefined;
              if (args[0] === "aborted") return null;
              return queued.map(([queuedName, ...queuedArgs]) =>
                run(queuedName, queuedArgs),
              );
            }
            if (queue) {
              queue.push([command, ...args]);
              return "QUEUED";
            }
            if (command === "FAIL")
              throw new ErrorReply("ERR wrong number of arguments");
            return run(command, args);
          }),
        };
        const abort = new AbortController();
        abort.signal.addEventListener("abort", () => {
          state.closed = true;
        });
        return {
          client,
          cancelled: false,
          openingSettled: true,
          abort,
          promise: Promise.resolve(client),
        };
      });
      return { actual, stored, sent, clients, gates, shared };
    }

    function redisHarness() {
      const config = connection("redis", { database: "0" });
      const harness = createHarness([config]);
      const redis = simulatedRedis(config);
      harness.driver.query.mockImplementation((sql, ...args) =>
        redis.actual.query(sql, ...(args as [])),
      );
      return { harness, redis };
    }

    it("review: runs every Redis write in the database the confirmation names, whatever an earlier one selected", async () => {
      const { harness, redis } = redisHarness();

      await write(harness, { statement: "SELECT 1" });
      const outcome = parse(
        await write(harness, { statement: `SET ${MARKER} hello` }),
      );

      expect(outcome.outcome).toBe("applied");
      expect(confirm.mock.calls.map(([request]) => request.target)).toEqual([
        `starts in logical database 0${REDIS_TARGET_SUFFIX}`,
        `starts in logical database 0${REDIS_TARGET_SUFFIX}`,
      ]);
      expect(redis.stored.get(`0:${MARKER}`)).toBe("hello");
      expect(redis.stored.has(`1:${MARKER}`)).toBe(false);
      // A client of its own for each, closed afterwards; never the shared one.
      expect(redis.clients).toEqual([
        { database: 1, closed: true },
        { database: 0, closed: true },
      ]);
      expect(redis.shared).not.toHaveBeenCalled();
    });

    it("review: overlapping confirmed Redis writes do not share a MULTI", async () => {
      const { harness, redis } = redisHarness();
      const proceed = deferred<void>();
      redis.gates.set("DISCARD", proceed.promise);

      const first = write(harness, {
        statement: "MULTI; SET first hello; DISCARD",
      });
      await vi.waitFor(() => expect(redis.sent).toContain("0:DISCARD"));
      const second = write(harness, { statement: "SET second hello" });
      await vi.waitFor(() => expect(confirm).toHaveBeenCalledTimes(2));
      await new Promise((resolve) => setTimeout(resolve, 20));
      // The second write waits for the first one to end.
      expect(redis.sent).not.toContain("0:SET second hello");

      proceed.resolve();
      expect(parse(await first).outcome).toBe("failed");
      const answer = parse(await second);

      expect(answer.outcome).toBe("applied");
      expect(redis.stored.get("0:second")).toBe("hello");
      expect(redis.stored.has("0:first")).toBe(false);
      expect(redis.clients).toHaveLength(2);
    });

    it("review: reports a discarded Redis transaction as failed, with nothing applied", async () => {
      const { harness } = redisHarness();

      const outcome = await write(harness, {
        statement: "MULTI; SET test_key hello; DISCARD",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toMatchObject({
        outcome: "failed",
        error:
          // Nothing took effect: no advice to check what did.
          "The commands queued after MULTI at statement 1 were not applied because DISCARD at statement 3 discarded them. No command outside those transactions wrote anything.",
      });
    });

    it("reports a Redis transaction a WATCH aborted as failed", async () => {
      const { harness } = redisHarness();

      const data = parse(
        await write(harness, {
          statement: "WATCH k; MULTI; SET k 1; EXEC aborted",
        }),
      );

      expect(data.outcome).toBe("failed");
      expect(data.error).toMatch(
        /^The commands queued after MULTI at statement 2 were not applied because EXEC at statement 4 returned nil \(a WATCHed key changed\)\. No command outside/,
      );
    });

    it("reports a discarded transaction after a write outside it as partial", async () => {
      const { harness, redis } = redisHarness();

      const data = parse(
        await write(harness, {
          statement: "SET before 1; MULTI; SET inside 2; DISCARD",
        }),
      );

      expect(data.outcome).toBe("partial");
      expect(data.error).toMatch(
        /Commands outside those transactions ran and may have written\./,
      );
      expect(redis.stored.get("0:before")).toBe("1");
    });

    it("reports a script that ends inside MULTI as failed: its client is closed with the transaction", async () => {
      const { harness, redis } = redisHarness();

      const data = parse(await write(harness, { statement: "MULTI; SET a 1" }));

      expect(data).toMatchObject({
        outcome: "failed",
        error: expect.stringMatching(
          /^The commands queued after MULTI at statement 1 were not applied because the script ended without EXEC\. /,
        ),
      });
      expect(redis.stored.has("0:a")).toBe(false);
      expect(redis.clients).toEqual([{ database: 0, closed: true }]);
    });

    it("reports an EXEC with failed commands as partial", async () => {
      const { harness } = redisHarness();

      const outcome = await write(harness, {
        statement: "MULTI; SET a 1; BAD x; EXEC",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toMatchObject({
        outcome: "partial",
        error: expect.stringMatching(
          /^Some of the commands queued after MULTI at statement 1 returned errors in the EXEC result at statement 4\. Redis does not roll back successful commands/,
        ),
      });
    });

    it("names the Redis statement the server refused, by its number", async () => {
      const { harness } = redisHarness();

      const data = parse(
        await write(harness, { statement: "SET a 1; FAIL; SET b 2" }),
      );

      expect(data).toMatchObject({
        outcome: "partial",
        failedStatement: { number: 2, of: 3 },
        error: expect.stringMatching(
          /^Redis statement 2 of 3 failed\. Earlier statements may have written\. Later statements were not run\./,
        ),
      });
      // Redis refuses a wrong number of arguments before running anything.
      expect(String(data.error)).not.toMatch(/failing statement itself/);
    });

    it("does not count Redis session commands or discarded queues as writes", async () => {
      const { harness, redis } = redisHarness();
      const data = parse(
        await write(harness, {
          statement:
            "RESET; PING; ECHO ok; AUTH ignored; CLIENT SETNAME r; WATCH k; UNWATCH; MULTI; SET k x; DISCARD",
        }),
      );
      expect(data).toMatchObject({
        outcome: "failed",
        error: expect.stringContaining(
          "No command outside those transactions wrote anything.",
        ),
      });
      expect(redis.stored.size).toBe(0);
    });

    it("reports a failed queue before EXEC without claiming partial application", async () => {
      const { harness, redis } = redisHarness();
      const data = parse(
        await write(harness, { statement: "MULTI; SET k x; GET; EXEC" }),
      );
      expect(data).toMatchObject({
        outcome: "failed",
        failedStatement: { number: 3, of: 4 },
        error: expect.stringContaining(
          "Nothing in the unfinished transaction ran.",
        ),
      });
      expect(redis.stored.size).toBe(0);
      expect(redis.sent).not.toContain("0:EXEC");
    });

    it("warns that the first Redis command itself may have written", async () => {
      const { harness, redis } = redisHarness();
      const data = parse(
        await write(harness, { statement: "EVAL script 1 k" }),
      );
      expect(data).toMatchObject({
        outcome: "partial",
        failedStatement: { number: 1, of: 1 },
        error: expect.stringContaining(
          "The failing statement itself may have written",
        ),
      });
      expect(redis.stored.get("0:k")).toBe("changed");
    });

    it("distinguishes a Redis client that failed to open from a command in flight", async () => {
      const { harness, redis } = redisHarness();
      vi.mocked(
        (redis.actual as unknown as { openClient: () => unknown }).openClient,
      ).mockImplementationOnce(() => {
        throw new Error("could not open the dedicated client");
      });
      const data = parse(
        await write(harness, { statement: "SET newprefix:k x" }),
      );
      expect(data).toMatchObject({
        outcome: "failed",
        error: expect.stringContaining("The statement was not sent"),
        schemaRefreshed: false,
      });
      expect(redis.sent).toEqual([]);
      expect(harness.manager.refreshSchemaCache).not.toHaveBeenCalled();
    });

    it.each([
      "SET newprefix:k x",
      "DEL newprefix:k",
      "FLUSHDB",
      "FLUSHALL",
      "EVAL script 0",
    ])("requests a Redis explorer refresh for %s", async (statement) => {
      const { harness } = redisHarness();
      expect(parse(await write(harness, { statement })).schemaRefreshed).toBe(
        true,
      );
      expect(harness.manager.refreshSchemaCache).toHaveBeenCalledWith(
        "redis-1",
      );
      expect(confirm.mock.calls[0]?.[0].mayChangeSchema).toBe(true);
    });

    function mongoWriteHarness() {
      const config = connection("mongodb");
      const harness = createHarness([config]);
      const mongo = new MongoDBDriver(config);
      const command = vi.fn<() => Promise<Record<string, unknown>>>();
      const collection = Object.fromEntries(
        [
          "insertOne",
          "insertMany",
          "updateOne",
          "updateMany",
          "deleteOne",
          "deleteMany",
        ].map((op) => [op, vi.fn(async () => ({ acknowledged: false }))]),
      );
      Object.assign(mongo, {
        connected: true,
        client: { db: () => ({ command, collection: () => collection }) },
      });
      harness.driver.query.mockImplementation((sql, ...rest) =>
        mongo.query(
          sql,
          ...(rest as [undefined?, Parameters<MongoDBDriver["query"]>[2]?]),
        ),
      );
      return { harness, command, collection };
    }

    it("drops disallowed raw MongoDB write diagnostics from the whole encoded result", async () => {
      const { harness, command } = mongoWriteHarness();
      command.mockResolvedValueOnce({
        ok: 1,
        n: 1,
        writeErrors: [
          { index: 1, code: 6, errmsg: "private-node.internal:27017" },
        ],
      });
      const outcome = await write(harness, {
        statement: "db.runCommand({ insert: 'items', documents: [{}, {}] })",
      });
      expect(parse(outcome)).toMatchObject({
        outcome: "partial",
        itemErrors: [{ index: 1, code: 6 }],
      });
      expect(outcome.text).not.toContain("private-node.internal");
      expect(parse(outcome).columns).not.toContain("writeErrors");
    });

    it.each([
      "db.items.insertOne({})",
      "db.items.insertMany([{}])",
      "db.items.updateOne({}, {$set:{x:1}})",
      "db.items.updateMany({}, {$set:{x:1}})",
      "db.items.deleteOne({})",
      "db.items.deleteMany({})",
      "db.runCommand({ bulkWrite: 1, ops: [], nsInfo: [], writeConcern: {w:0} })",
      "db.items.deleteMany({}); db.items.insertOne({})",
    ])("reports no counts from an unacknowledged MongoDB write: %s", async (statement) => {
      const { harness, command } = mongoWriteHarness();
      command.mockResolvedValueOnce({ ok: 1 });
      const data = parse(await write(harness, { statement }));
      expect(data).toMatchObject({
        outcome: "unknown",
        error: expect.stringContaining("write concern w=0"),
      });
      expect(data).not.toHaveProperty("affectedRows");
      expect(data.counts).toBeUndefined();
    });

    it("keeps the failed MongoDB operation's counts and ordinal without counting an unsent operation", async () => {
      const { harness, command } = mongoWriteHarness();
      const counts = { n: 0, writeErrors: 1 };
      command.mockResolvedValueOnce({
        ok: 1,
        n: 0,
        writeErrors: [{ index: 0, code: 11000 }],
      });
      const data = parse(
        await write(harness, {
          statement:
            "db.runCommand({insert:'items',documents:[{_id:1}]}); db.items.insertOne({})",
        }),
      );
      expect(data).toMatchObject({
        outcome: "failed",
        counts,
        failedStatement: { number: 1, of: 2 },
        statements: [{ statement: 1, status: "failed", counts }],
        itemErrors: [{ statement: 1, index: 0, code: 11000 }],
        error: expect.stringContaining("Later statements were not run."),
      });
      expect(command).toHaveBeenCalledOnce();
    });

    it("classifies a thrown MongoDB rejection after a known write as partial", async () => {
      const { harness, command, collection } = mongoWriteHarness();
      collection.insertOne.mockResolvedValueOnce({ acknowledged: true });
      command.mockRejectedValueOnce(
        new MongoServerError({ code: 13, errmsg: "unauthorized" }),
      );
      const data = parse(
        await write(harness, {
          statement:
            "db.items.insertOne({}); db.runCommand({drop:'items'}); db.items.insertOne({})",
        }),
      );
      expect(data).toMatchObject({
        outcome: "partial",
        affectedRows: 1,
        failedStatement: { number: 2, of: 3 },
        statements: [
          { statement: 1, status: "applied", counts: { affectedRows: 1 } },
          { statement: 2, status: "failed" },
        ],
      });
      expect(collection.insertOne).toHaveBeenCalledOnce();
    });

    it("review: surfaces DynamoDB writes reported as unprocessed", async () => {
      const harness = createHarness([connection("dynamodb")]);
      harness.driver.query.mockResolvedValue(
        written(1, {
          affectedRowsKind: "processed-writes",
          responseMetadata: [
            {
              warning: "DynamoDB did not process 1 write request.",
              UnprocessedItems: {
                mytable: [{ PutRequest: { Item: { id: { S: "other" } } } }],
              },
            },
          ],
          writeReport: {
            status: "partial",
            summary:
              "DynamoDB did not process 1 of the 2 write request(s) of the batch: they were not applied.",
            counts: {
              writeRequests: 2,
              processedWriteRequests: 1,
              unprocessedWriteRequests: 1,
            },
            unprocessed: [
              {
                table: "mytable",
                request: "PutRequest",
                item: { id: { S: "other" } },
              },
            ],
          },
        }),
      );

      const outcome = await write(harness, {
        statement:
          '{"RequestItems":{"mytable":[{"PutRequest":{"Item":{"id":{"S":"one"}}}},{"PutRequest":{"Item":{"id":{"S":"other"}}}}]}}',
      });
      const data = parse(outcome);

      expect(outcome.isError).toBe(true);
      expect(data).toMatchObject({
        outcome: "partial",
        processedWriteRequests: 1,
        counts: {
          writeRequests: 2,
          processedWriteRequests: 1,
          unprocessedWriteRequests: 1,
        },
        unprocessed: [
          {
            table: "mytable",
            request: "PutRequest",
            item: { id: { S: "other" } },
          },
        ],
      });
      // Requests processed are not rows changed.
      expect(data).not.toHaveProperty("affectedRows");
    });

    it("shows MongoDB's item errors with the messages its error policy allows", async () => {
      const harness = createHarness([connection("mongodb")]);
      harness.driver.query.mockResolvedValueOnce(
        written(1, {
          error: "The server reported 2 write error(s).",
          serverReportedError: true,
          writeReport: {
            status: "partial",
            summary: "MongoDB reported 2 write error(s) for this request.",
            counts: { insertedCount: 1, writeErrors: 2 },
            itemErrors: [
              {
                engine: "mongodb",
                index: 1,
                code: 11000,
                message: "E11000 duplicate key error dup key: { _id: 1 }",
              },
              {
                engine: "mongodb",
                index: 2,
                code: 6,
                message: "host shard-3.internal:27018 unreachable",
              },
            ],
          },
        }),
      );

      const data = parse(
        await write(harness, {
          statement: `db.items.insertMany([{ _id: 0 }, { _id: 1 }, { _id: "${MARKER}" }])`,
        }),
      );

      expect(data).toMatchObject({
        outcome: "partial",
        counts: { insertedCount: 1, writeErrors: 2 },
        itemErrors: [
          {
            index: 1,
            code: 11000,
            message: "E11000 duplicate key error dup key: { _id: 1 }",
          },
          { index: 2, code: 6 },
        ],
      });
      expect(JSON.stringify(data)).not.toContain("shard-3");
    });

    it("lists only as many failed items as fit the response, and says so", async () => {
      const harness = createHarness([connection("mongodb")]);
      const itemErrors = Array.from({ length: 30 }, (_, index) => ({
        engine: "mongodb" as const,
        index,
        code: 11000,
        message: `E11000 duplicate key ${"é".repeat(1900)}`,
      }));
      harness.driver.query.mockResolvedValueOnce(
        written(0, {
          writeReport: {
            status: "failed",
            summary: "MongoDB reported 30 write error(s) for this request.",
            counts: { n: 0, writeErrors: 30 },
            itemErrors,
          },
        }),
      );

      const outcome = await write(harness, {
        statement: `db.runCommand({ insert: "${MARKER}", documents: [] })`,
      });
      const data = parse(outcome);

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(data.outcome).toBe("failed");
      expect(data.diagnosticsTruncated).toBe(true);
      const listed = (data.itemErrors as unknown[]).length;
      expect(listed).toBeGreaterThan(0);
      expect(listed).toBeLessThan(20);
      expect(data.notes).toEqual([
        `itemErrors lists ${listed} of the 30 failed items, to keep the response under its size limit.`,
      ]);
    });
  });
});
