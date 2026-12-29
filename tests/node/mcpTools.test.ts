import { MongoServerError } from "mongodb";
import { DatabaseError } from "pg";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { getMetadataContext } from "../../src/extension/dbDrivers/metadataCancellation";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { markQueryNotSent } from "../../src/extension/dbDrivers/queryErrorOutcome";
import {
  RedisDriver,
  tokenizeRedisCommand,
  withRedisStatementReplies,
} from "../../src/extension/dbDrivers/redis";
import {
  isRequestRefusal,
  markRequestRefusal,
} from "../../src/extension/dbDrivers/requestRefusal";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import { DriverTimeoutError } from "../../src/extension/dbDrivers/timeout";
import {
  type ColumnMeta,
  type ColumnTypeMeta,
  DEFAULT_DRIVER_ENTITY_MANIFEST,
  type DriverCapabilities,
  type FilterExpression,
  type IDBDriver,
  type QueryExecutionOptions,
  type QueryResult,
  type SqlDriver,
} from "../../src/extension/dbDrivers/types";
import { MCP_GENERIC_ERROR_MESSAGE } from "../../src/extension/mcp/mcpErrors";
import { MCP_LIMITS, type McpLimits } from "../../src/extension/mcp/mcpLimits";
import { ENVELOPE_RESERVE_BYTES } from "../../src/extension/mcp/mcpResultShaping";
import {
  type McpConnectionManager,
  type McpToolOutcome,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import {
  buildWhere,
  validateFilterExpressions,
} from "../../src/extension/table/filterSql";
import {
  ConnectionLossError,
  DisconnectInProgressError,
} from "../../src/extension/utils/connectionLoss";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { MockEventEmitter } from "../support/mockVscode";

vi.mock("vscode", () => ({}));

const PASSWORD = "s3cr3t-Passw0rd-value";

function connection(
  type: ConnectionConfig["type"],
  overrides: Partial<ConnectionConfig> = {},
): ConnectionConfig {
  return {
    id: `${type}-1`,
    name: `${type} connection`,
    type,
    host: "db.internal.example",
    port: 5432,
    username: "app_user",
    password: PASSWORD,
    database: "app",
    filePath: "/home/user/private/data.db",
    connectionUri: `mongodb://app_user:${PASSWORD}@db.internal.example/app`,
    awsRegion: "eu-west-1",
    mcpAccess: "readOnly",
    ...overrides,
  };
}

function realCapabilities(config: ConnectionConfig): DriverCapabilities {
  const driver: IDBDriver = (() => {
    switch (config.type) {
      case "pg":
        return new PostgresDriver(config);
      case "mysql":
        return new MySQLDriver(config);
      case "sqlite":
        return new SQLiteCoreDriver(config);
      case "mssql":
        return new MSSQLDriver(config);
      case "oracle":
        return new OracleDriver(config);
      case "mongodb":
        return new MongoDBDriver(config);
      case "redis":
        return new RedisDriver(config);
      case "elasticsearch":
        return new ElasticsearchDriver(config);
      case "dynamodb":
        return new DynamoDBDriver(config);
    }
  })();
  const capabilities = driver.getCapabilities?.();
  if (!capabilities) throw new Error(`no capabilities for ${config.type}`);
  return capabilities;
}

function queryResult(
  columns: string[],
  rows: unknown[][],
  extra: Partial<QueryResult> = {},
): QueryResult {
  return {
    columns,
    rows: rows.map((row) =>
      Object.fromEntries(row.map((value, index) => [`__col_${index}`, value])),
    ),
    rowCount: rows.length,
    executionTimeMs: 1,
    ...extra,
  };
}

interface Harness {
  tools: McpToolService;
  manager: McpConnectionManager & {
    addToHistory: ReturnType<typeof vi.fn>;
    disconnectFrom: ReturnType<typeof vi.fn>;
    connectTo: ReturnType<typeof vi.fn>;
    getDriverForQuery: ReturnType<typeof vi.fn>;
  };
  driver: {
    query: ReturnType<typeof vi.fn>;
    cancelCurrentOperation: ReturnType<typeof vi.fn>;
    recycleConnectionAfterTimeout: ReturnType<typeof vi.fn>;
    disconnect: ReturnType<typeof vi.fn>;
    connect: ReturnType<typeof vi.fn>;
    isConnected: ReturnType<typeof vi.fn>;
    listDatabases: ReturnType<typeof vi.fn>;
    listSchemas: ReturnType<typeof vi.fn>;
    listObjects: ReturnType<typeof vi.fn>;
    describeColumns: ReturnType<typeof vi.fn>;
    getIndexes: ReturnType<typeof vi.fn>;
    getForeignKeys: ReturnType<typeof vi.fn>;
    getConstraints: ReturnType<typeof vi.fn>;
    getCreateTableDDL: ReturnType<typeof vi.fn>;
  };
  reader: {
    getColumns: ReturnType<typeof vi.fn>;
    getPage: ReturnType<typeof vi.fn>;
  };
  connections: ConnectionConfig[];
  connected: Set<string>;
  sqliteOpened: ConnectionConfig[];
  source: { value: "user" | "workspace" };
  journalMode: { value: string };
  sqliteTimeouts: Array<() => { dbOperationTimeoutMs: number }>;
  events: {
    connections: MockEventEmitter<void>;
    session: MockEventEmitter<string>;
  };
  releaseHandles(
    connectionId: string | undefined,
    closed?: Promise<void>,
  ): Promise<void>;
}

function createHarness(
  connections: ConnectionConfig[],
  limits: Partial<McpLimits> = {},
  connectNeedsUser?: (connection: ConnectionConfig) => string | undefined,
): Harness {
  const connected = new Set<string>();
  const driver: Harness["driver"] = {
    query: vi.fn(async () => queryResult(["n"], [[1]])),
    cancelCurrentOperation: vi.fn(),
    recycleConnectionAfterTimeout: vi.fn(),
    disconnect: vi.fn(async () => undefined),
    connect: vi.fn(async () => undefined),
    isConnected: vi.fn(() => true),
    listDatabases: vi.fn(async () => [{ name: "app", schemas: [] }]),
    listSchemas: vi.fn(async (database: string) =>
      [
        "public",
        ...new Set(
          connections.flatMap(({ type }) => {
            switch (type) {
              case "mongodb":
              case "dynamodb":
              case "redis":
                return [database];
              case "sqlite":
                return ["main"];
              case "elasticsearch":
                return ["indices"];
              default:
                return [];
            }
          }),
        ),
      ].map((name) => ({ name })),
    ),
    listObjects: vi.fn(async () => [
      { schema: "public", name: "users", type: "table" },
    ]),
    describeColumns: vi.fn(async () => []),
    getIndexes: vi.fn(async () => []),
    getForeignKeys: vi.fn(async () => []),
    getConstraints: vi.fn(async () => []),
    getCreateTableDDL: vi.fn(async () => "CREATE TABLE users (id int);"),
  };
  const find = (id: string) => connections.find((entry) => entry.id === id);
  const source: Harness["source"] = { value: "user" };
  const sqliteOpened: ConnectionConfig[] = [];
  const journalMode: Harness["journalMode"] = { value: "wal" };
  const sqliteTimeouts: Harness["sqliteTimeouts"] = [];
  const events: Harness["events"] = {
    connections: new MockEventEmitter<void>(),
    session: new MockEventEmitter<string>(),
  };
  const participants: Array<
    (id: string | undefined, closed: Promise<void>) => Promise<void>
  > = [];
  const manager: Harness["manager"] = createFakeConnectionManager({
    getConnections: () => connections,
    isConnectionExposedToMcp: (config?: Pick<ConnectionConfig, "mcpAccess">) =>
      config?.mcpAccess === "readOnly" && source.value === "user",
    onDidChangeConnections: events.connections.event,
    onDidChangeConnectionSession: events.session.event,
    registerConnectionReleaseParticipant: (
      participant: (typeof participants)[number],
    ) => {
      participants.push(participant);
      return { dispose: () => participants.splice(0) };
    },
    getConnection: (id: string) => find(id),
    isConnected: (id: string) => connected.has(id),
    connectTo: vi.fn(async (id: string) => {
      connected.add(id);
    }),
    getDriver: (id: string) =>
      connected.has(id) ? (driver as unknown as IDBDriver) : undefined,
    getDriverForQuery: vi.fn(async (id: string, key: string) => {
      if (key !== `key:${id}`) return undefined;
      connected.add(id);
      return driver as unknown as IDBDriver;
    }),
    getQueryTargetSessionKey: (id: string) => (find(id) ? `key:${id}` : null),
    getAutomaticReconnectBlockReason: () => undefined,
    getDriverCapabilities: (id: string) => {
      const config = find(id);
      return config ? realCapabilities(config) : undefined;
    },
    getDriverEntityManifest: () => DEFAULT_DRIVER_ENTITY_MANIFEST,
    getConnectionDiagnosticContext: (id: string) => find(id),
    addToHistory: vi.fn(async () => undefined),
    refreshSchemaCache: vi.fn(),
    disconnectFrom: vi.fn(),
    getConnectionLoss: () => undefined,
    checkConnection: vi.fn(async () => undefined),
  });
  const reader: Harness["reader"] = {
    getColumns: vi.fn(async () => []),
    getPage: vi.fn(async () => ({ columns: [], rows: [], totalCount: 0 })),
  };
  const tools = new McpToolService({
    connectionManager: manager,
    limits: { ...MCP_LIMITS, ...limits },
    createTableReader: () => reader as never,
    createSqliteDriver: (config, settings) => {
      sqliteOpened.push(config);
      sqliteTimeouts.push(settings);
      return {
        ...driver,
        query: (sql: string, ...rest: unknown[]) =>
          sql === "PRAGMA journal_mode"
            ? Promise.resolve(
                queryResult(["journal_mode"], [[journalMode.value]]),
              )
            : (driver.query as (...args: unknown[]) => unknown)(sql, ...rest),
      } as unknown as IDBDriver;
    },
    ...(connectNeedsUser ? { connectNeedsUser } : {}),
  });
  return {
    tools,
    manager,
    driver,
    reader,
    connections,
    connected,
    sqliteOpened,
    source,
    journalMode,
    sqliteTimeouts,
    events,
    releaseHandles: async (id, closed = Promise.resolve()) => {
      await Promise.all(
        participants.map((participant) => participant(id, closed)),
      );
    },
  };
}

function pgError(
  message: string,
  code: string,
  severity = "ERROR",
): DatabaseError {
  return Object.assign(new DatabaseError(message, message.length, "error"), {
    code,
    severity,
  });
}

function column(name: string, filterOperators: string[]) {
  return {
    name,
    type: "text",
    nativeType: "text",
    category: "text",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    filterOperators,
    valueSemantics: "text",
  };
}

function parse(outcome: McpToolOutcome): Record<string, unknown> {
  return JSON.parse(outcome.text) as Record<string, unknown>;
}

function lastQueryCall(harness: Harness): {
  sql: string;
  options: QueryExecutionOptions;
} {
  const call = harness.driver.query.mock.calls.at(-1);
  if (!call) throw new Error("driver.query was not called");
  return { sql: call[0] as string, options: call[2] as QueryExecutionOptions };
}

describe("McpToolService", () => {
  let logs: LogRecord[];
  let restoreLogger: () => void;

  beforeEach(() => {
    logs = [];
    restoreLogger = installLoggerSink((record) => logs.push(record));
  });

  afterEach(() => {
    restoreLogger();
  });

  describe("list_connections", () => {
    it("reports only the number left out, with no catalog advice", async () => {
      const harness = createHarness(
        [connection("pg"), connection("redis", { name: "x".repeat(6000) })],
        { responseBytes: 5 * 1024 },
      );
      expect(parse(await harness.tools.listConnections())).toMatchObject({
        truncated: true,
        truncationReasons: [
          "1 connection was left out to keep the response under the size budget of 5 KiB. This list has no paging.",
        ],
      });
    });
    it("returns only opted-in connections and only their public fields", async () => {
      const harness = createHarness([
        connection("pg", { folder: "Production" }),
        connection("mysql", { id: "hidden-absent", mcpAccess: undefined }),
        connection("mysql", { id: "hidden-none", mcpAccess: "none" }),
        connection("mysql", {
          id: "hidden-unknown",
          mcpAccess: "readWriteAll" as never,
        }),
      ]);
      harness.connected.add("pg-1");

      const outcome = await harness.tools.listConnections();

      expect(outcome.isError).toBe(false);
      expect(parse(outcome)).toEqual({
        connections: [
          {
            id: "pg-1",
            name: "pg connection",
            type: "pg",
            folder: "Production",
            connected: true,
            runQuery: true,
            writes: false,
          },
        ],
        truncated: false,
      });
      for (const secretAdjacent of [
        PASSWORD,
        "db.internal.example",
        "app_user",
        "/home/user/private",
        "mongodb://",
        "eu-west-1",
        "hidden-",
      ]) {
        expect(outcome.text).not.toContain(secretAdjacent);
      }
    });
  });

  describe("list paging", () => {
    const schemaTarget = {
      connectionId: "pg-1",
      database: "app",
      schema: "public",
    };
    const tableNames = (count: number) =>
      Array.from(
        { length: count },
        (_, index) => `t${String(index).padStart(4, "0")}`,
      );
    const objectBytes = JSON.stringify({ name: "t0000", type: "table" }).length;
    const fitting = (objects: number) =>
      ENVELOPE_RESERVE_BYTES + objects * (objectBytes + 1);

    function withObjects(
      names: string[],
      limits: Partial<McpLimits> = {},
      type: ConnectionConfig["type"] = "pg",
    ) {
      const harness = createHarness([connection(type)], limits);
      harness.driver.listObjects.mockResolvedValue(
        names.map((name) => ({ schema: "public", name, type: "table" })),
      );
      return harness;
    }

    async function listObjects(
      harness: Harness,
      input: Partial<Parameters<McpToolService["listObjects"]>[0]> = {},
    ) {
      const outcome = await harness.tools.listObjects({
        ...schemaTarget,
        ...input,
      });
      expect(outcome.isError, outcome.text).toBe(false);
      return parse(outcome);
    }

    const namesOf = (data: Record<string, unknown>) =>
      (data.objects as Array<{ name: string }>).map(({ name }) => name);

    it("returns every object at once, without nextOffset, when they fill the budget exactly", async () => {
      const harness = withObjects(tableNames(10), {
        responseBytes: fitting(10),
      });

      const data = await listObjects(harness);

      expect(namesOf(data)).toEqual(tableNames(10));
      expect(data).toMatchObject({
        totalCount: 10,
        offset: 0,
        hasMore: false,
        truncated: false,
      });
      expect(data).not.toHaveProperty("nextOffset");
      expect(data).not.toHaveProperty("truncationReasons");
    });

    it("continues a list cut by the budget at the first object left out, so a walk returns each once", async () => {
      const all = tableNames(25);
      const harness = withObjects(all, { responseBytes: fitting(10) });

      const first = await listObjects(harness);
      expect(namesOf(first)).toEqual(all.slice(0, 10));
      expect(first).toMatchObject({
        totalCount: 25,
        offset: 0,
        hasMore: true,
        nextOffset: 10,
        truncated: true,
        truncationReasons: [
          `15 more objects were left out to keep the response under the size budget of ${fitting(10)} bytes. They were not skipped: continue with offset 10 (nextOffset) and the same nameContains and type.`,
        ],
      });

      const walked: string[] = [];
      const offsets: unknown[] = [];
      let offset: number | undefined = 0;
      while (offset !== undefined && offsets.length < 10) {
        const page = await listObjects(harness, { offset });
        offsets.push(page.offset);
        walked.push(...namesOf(page));
        offset = page.nextOffset as number | undefined;
      }
      expect(offsets).toEqual([0, 10, 20]);
      expect(walked).toEqual(all);
    });

    it("filters by name before paging, and counts only the matches", async () => {
      const names = [
        ...tableNames(30),
        "orders_2023",
        "ORDERS_2024",
        "customer_orders",
      ];
      const harness = withObjects(names, {
        responseBytes: ENVELOPE_RESERVE_BYTES + 85,
      });

      const first = await listObjects(harness, { nameContains: "orders" });
      const second = await listObjects(harness, {
        nameContains: "orders",
        offset: first.nextOffset as number,
      });
      const none = await listObjects(harness, { nameContains: "invoices" });

      expect(namesOf(first)).toEqual(["ORDERS_2024", "customer_orders"]);
      expect(first).toMatchObject({
        totalCount: 3,
        hasMore: true,
        nextOffset: 2,
      });
      expect(namesOf(second)).toEqual(["orders_2023"]);
      expect(second).toMatchObject({ totalCount: 3, hasMore: false });
      expect(none).toMatchObject({
        objects: [],
        totalCount: 0,
        offset: 0,
        hasMore: false,
        truncated: false,
      });
    });

    it.each([
      "listDatabases",
      "listSchemas",
    ] as const)("%s refuses a nameContains over the limit in UTF-16 code units before opening the connection", async (tool) => {
      const harness = createHarness([connection("pg")]);
      const target = { connectionId: "pg-1", database: "app" };

      const refused = await harness.tools[tool]({
        ...target,
        nameContains: "😀".repeat(129),
      });

      expect(refused.isError).toBe(true);
      expect(parse(refused)).toEqual({
        error:
          '"nameContains" has to be a text of 1 to 256 UTF-16 code units (an emoji is two).',
      });
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.connected.size).toBe(0);

      const atLimit = await harness.tools[tool]({
        ...target,
        nameContains: "😀".repeat(128),
      });
      expect(atLimit.isError, atLimit.text).toBe(false);
    });

    it("keeps one type, and refuses a type the connection does not list before reading", async () => {
      const harness = createHarness([connection("mongodb")]);
      harness.manager.getDriverEntityManifest = () => ({
        ...DEFAULT_DRIVER_ENTITY_MANIFEST,
        dbObjectKinds: ["table", "view"],
      });
      harness.driver.listObjects.mockResolvedValue([
        { schema: "app", name: "people", type: "table" },
        { schema: "app", name: "adults", type: "view" },
        { schema: "app", name: "kids", type: "view" },
      ]);
      const target = { ...schemaTarget, connectionId: "mongodb-1" };

      const views = parse(
        await harness.tools.listObjects({ ...target, type: "view" }),
      );
      expect(views).toMatchObject({
        objects: [
          { name: "adults", type: "view" },
          { name: "kids", type: "view" },
        ],
        totalCount: 2,
      });

      harness.driver.listObjects.mockClear();
      const refused = await harness.tools.listObjects({
        ...target,
        type: "sequence",
      });
      expect(refused.isError).toBe(true);
      expect(parse(refused)).toEqual({
        error:
          '"type" "sequence" is not an object type of this connection. Its types are ["table","view"].',
      });
      expect(harness.driver.listObjects).not.toHaveBeenCalled();
    });

    it("pages databases and schemas the same way, in the driver's order except on MongoDB", async () => {
      const pg = createHarness([connection("pg")]);
      pg.driver.listDatabases.mockResolvedValue(
        ["zeta", "alpha", "app_archive"].map((name) => ({
          name,
          schemas: [],
        })),
      );
      pg.driver.listSchemas.mockResolvedValue(
        ["tenant_b", "public", "tenant_a"].map((name) => ({ name })),
      );
      const mongo = createHarness([connection("mongodb")], {
        responseBytes: ENVELOPE_RESERVE_BYTES + 16,
      });
      mongo.driver.listDatabases.mockResolvedValue(
        ["zeta", "alpha"].map((name) => ({ name, schemas: [] })),
      );

      const databases = parse(
        await pg.tools.listDatabases({ connectionId: "pg-1" }),
      );
      const appDatabases = parse(
        await pg.tools.listDatabases({
          connectionId: "pg-1",
          nameContains: "APP",
          offset: 1,
        }),
      );
      const tenants = parse(
        await pg.tools.listSchemas({
          connectionId: "pg-1",
          database: "app",
          nameContains: "tenant",
        }),
      );
      const mongoFirst = parse(
        await mongo.tools.listDatabases({ connectionId: "mongodb-1" }),
      );

      expect(databases).toEqual({
        databases: ["app", "zeta", "alpha", "app_archive"],
        totalCount: 4,
        offset: 0,
        hasMore: false,
        truncated: false,
      });
      expect(appDatabases).toMatchObject({
        databases: ["app_archive"],
        totalCount: 2,
        offset: 1,
        hasMore: false,
      });
      expect(tenants).toEqual({
        database: "app",
        schemas: ["tenant_b", "tenant_a"],
        totalCount: 2,
        offset: 0,
        hasMore: false,
        truncated: false,
      });
      expect(mongoFirst).toMatchObject({
        databases: ["alpha", "app"],
        totalCount: 3,
        hasMore: true,
        nextOffset: 2,
        truncationReasons: [
          "1 more databases were left out to keep the response under the size budget of 4112 bytes. They were not skipped: continue with offset 2 (nextOffset) and the same nameContains.",
        ],
      });
    });
  });

  describe("opt-in gating", () => {
    const hidden = connection("pg", { id: "pg-hidden", mcpAccess: "none" });
    const target = { database: "app", schema: "public", table: "users" };
    const calls: Array<
      [string, (tools: McpToolService, id: string) => Promise<McpToolOutcome>]
    > = [
      [
        "list_databases",
        (tools, id) => tools.listDatabases({ connectionId: id }),
      ],
      [
        "read_table",
        (tools, id) => tools.readTable({ connectionId: id, ...target }),
      ],
      [
        "run_query",
        (tools, id) => tools.runQuery({ connectionId: id, query: "SELECT 1" }),
      ],
    ];

    it.each(
      calls,
    )("%s answers a connection that did not opt in like one that does not exist", async (_name, invoke) => {
      const harness = createHarness([hidden]);

      const forHidden = await invoke(harness.tools, "pg-hidden");
      const forMissing = await invoke(harness.tools, "pg-absent");

      expect(forHidden.isError).toBe(true);
      expect(forMissing.isError).toBe(true);
      expect(parse(forHidden)).toEqual({
        error:
          'Connection "pg-hidden" was not found or is not enabled for MCP.',
      });
      expect(forMissing.text).toBe(
        forHidden.text.replace("pg-hidden", "pg-absent"),
      );
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.reader.getPage).not.toHaveBeenCalled();
      expect(JSON.stringify(logs)).not.toContain("pg connection");
    });

    it.each([
      "result",
      "database error",
    ] as const)("withholds a %s when the opt-in is withdrawn while a call is running", async (reply) => {
      const exposed = connection("pg");
      const harness = createHarness([exposed]);
      const marker = "connection-derived text that must not leave";
      harness.driver.query.mockImplementation(async () => {
        exposed.mcpAccess = "none";
        if (reply === "database error") {
          throw Object.assign(
            new DatabaseError(marker, marker.length, "error"),
            {
              code: "42P01",
              severity: "ERROR",
            },
          );
        }
        return queryResult(["secret"], [[marker]]);
      });

      const outcome = await harness.tools.runQuery({
        connectionId: exposed.id,
        query: "SELECT secret FROM vault",
      });

      expect(outcome.isError).toBe(true);
      expect(outcome.text).not.toContain(marker);
      expect(JSON.stringify(logs)).not.toContain(marker);
      expect(parse(outcome).error).toContain("not enabled for MCP");
    });

    it("returns nothing when the session is replaced while a call is running", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.listDatabases.mockImplementation(async () => {
        harness.connected.delete("pg-1");
        return [{ name: "must-not-leave", schemas: [] }];
      });

      const outcome = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });

      expect(outcome.isError).toBe(true);
      expect(outcome.text).not.toContain("must-not-leave");
    });
  });

  it("bounds pending tools separately from the database slots during a burst", async () => {
    const harness = createHarness([connection("pg")], {
      maxConcurrentCalls: 1,
      maxPendingCalls: 4,
      operationTimeoutMs: 1000,
    });
    let complete!: (result: QueryResult) => void;
    harness.driver.query.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          complete = resolve;
        }),
    );
    const read = () =>
      harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });
    const admitted = Array.from({ length: 4 }, read);
    await vi.waitFor(() => expect(harness.driver.query).toHaveBeenCalledOnce());
    try {
      const burst = await Promise.all(Array.from({ length: 25 }, read));
      expect(
        burst.every(
          (reply) =>
            reply.isError &&
            parse(reply).error ===
              "Too many MCP calls. The server allows up to 1 at a time for database work and 4 total (running or queued). Wait for your running calls to finish, then retry with fewer parallel calls.",
        ),
      ).toBe(true);
      expect(harness.driver.query).toHaveBeenCalledOnce();
    } finally {
      complete(queryResult(["n"], [[1]]));
      await Promise.all(admitted);
    }
    expect(harness.driver.query).toHaveBeenCalledTimes(4);
    expect((await read()).isError).toBe(false);
  });

  describe("forced read-only run_query", () => {
    it.each([
      "PFCOUNT visitors",
    ])("explains the PFCOUNT side effect before running %j", async (query) => {
      const harness = createHarness([connection("redis")]);

      const outcome = await harness.tools.runQuery({
        connectionId: "redis-1",
        query,
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toBe(
        "Redis PFCOUNT is refused in read-only queries because it can update cached cardinality inside the HyperLogLog key. Nothing ran.",
      );
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    const engines: Array<{
      type: ConnectionConfig["type"];
      read: string;
      writes: string[];
    }> = [
      {
        type: "pg",
        read: "SELECT id FROM users",
        writes: [
          "DELETE FROM users",
          "WITH gone AS (DELETE FROM users RETURNING id) SELECT id FROM gone",
        ],
      },
      {
        type: "sqlite",
        read: "SELECT id FROM users",
        writes: ["PRAGMA query_only = OFF"],
      },
      {
        type: "mssql",
        read: "SELECT 1",
        writes: ["SELECT 1 INTO new_table"],
      },
      {
        type: "mongodb",
        read: "db.users.find({})",
        writes: ["db.users.deleteMany({})"],
      },
      {
        type: "redis",
        read: "GET user:1",
        writes: ["GET user:1\nDEL user:1"],
      },
      {
        type: "elasticsearch",
        read: "GET /_cat/indices",
        writes: ["DELETE /users"],
      },
    ];

    it.each(
      engines,
    )("$type: a connection that is not read-only still runs reads with readOnly: true", async ({
      type,
      read,
    }) => {
      const harness = createHarness([connection(type, { readOnly: false })]);

      const outcome = await harness.tools.runQuery({
        connectionId: `${type}-1`,
        query: read,
      });

      expect(parse(outcome)).not.toHaveProperty("error");
      expect(outcome.isError).toBe(false);
      expect(harness.driver.query).toHaveBeenCalledOnce();
      const { options } = lastQueryCall(harness);
      expect(options.readOnly).toBe(true);
      expect(options.signal).toBeInstanceOf(AbortSignal);
      expect(options.requestToken).toBeUndefined();
      expect(options.deadline).toBeGreaterThan(Date.now());
      expect(options.deadline).toBeLessThanOrEqual(
        Date.now() + MCP_LIMITS.operationTimeoutMs,
      );
    });

    it.each(
      engines.flatMap(({ type, writes }) =>
        writes.map((query) => ({ type, query })),
      ),
    )("$type refuses $query", async ({ type, query }) => {
      const harness = createHarness([connection(type, { readOnly: false })]);

      const outcome = await harness.tools.runQuery({
        connectionId: `${type}-1`,
        query,
      });

      expect(outcome.isError).toBe(true);
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.sqliteOpened).toEqual([]);
    });

    it.each([
      "mssql",
    ] as const)("%s keeps run_query available even when the app connection is read-only", async (type) => {
      for (const readOnly of [false, true]) {
        const harness = createHarness([connection(type, { readOnly })]);

        const outcome = await harness.tools.runQuery({
          connectionId: `${type}-1`,
          query: "SELECT 1",
        });

        expect(outcome.isError).toBe(false);
        expect(lastQueryCall(harness).options.readOnly).toBe(true);
      }
    });

    it("does not call a parenthesised SELECT a write without saying how to send it", async () => {
      const harness = createHarness([connection("mysql")]);
      harness.manager.isConnectionWritableByMcp = vi.fn(() => true);
      const refusal = async (query: string) =>
        (await harness.tools.runQuery({ connectionId: "mysql-1", query })).text;
      const hint =
        "If this statement only reads, start it with SELECT or WITH.";
      const read = await refusal("(SELECT 1 a) UNION ALL (SELECT 2)");
      expect(read).toContain("use execute_write for writes");
      expect(read).toContain(hint);
      expect(await refusal("DELETE FROM t")).not.toContain(hint);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("decides again after connecting and refuses when the engine changed", async () => {
      const config = connection("pg");
      const harness = createHarness([config]);
      harness.manager.getDriverForQuery.mockImplementation(async () => {
        harness.connected.add(config.id);
        config.type = "mssql";
        return harness.driver as unknown as IDBDriver;
      });

      const outcome = await harness.tools.runQuery({
        connectionId: config.id,
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it("selects a database only for PostgreSQL", async () => {
      const pg = createHarness([connection("pg")]);
      pg.driver.listDatabases.mockResolvedValue([
        { name: "app", schemas: [] },
        { name: "analytics", schemas: [] },
      ]);
      await pg.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
        database: "analytics",
      });
      expect(lastQueryCall(pg).options.database).toBe("analytics");

      const mysql = createHarness([connection("mysql")]);
      const outcome = await mysql.tools.runQuery({
        connectionId: "mysql-1",
        query: "SELECT 1",
        database: "analytics",
      });
      expect(outcome.isError).toBe(true);
      expect(mysql.driver.query).not.toHaveBeenCalled();
    });
  });

  describe("connections that need the user to open them", () => {
    const target = { database: "app", schema: "main", table: "users" };
    const calls: Array<
      [string, (tools: McpToolService, id: string) => Promise<McpToolOutcome>]
    > = [
      [
        "read_table",
        (tools, id) => tools.readTable({ connectionId: id, ...target }),
      ],
      [
        "run_query",
        (tools, id) => tools.runQuery({ connectionId: id, query: "SELECT 1" }),
      ],
    ];
    const needsUser = vi.fn((config: ConnectionConfig) =>
      config.type === "sqlite" ? "a dialog would be shown" : undefined,
    );

    beforeEach(() => {
      needsUser.mockClear();
    });

    it.each(
      calls,
    )("%s does not open a connection that would raise a prompt", async (_name, invoke) => {
      const harness = createHarness([connection("sqlite")], {}, needsUser);

      const outcome = await invoke(harness.tools, "sqlite-1");

      expect(parse(outcome)).toEqual({
        error:
          'Connection "sqlite connection" has to be opened in RapiDB once by hand before MCP can use it: a dialog would be shown.',
      });
      expect(outcome.isError).toBe(true);
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.sqliteOpened).toEqual([]);
      expect(harness.driver.connect).not.toHaveBeenCalled();
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("uses an in-memory session the user already opened without asking", async () => {
      const harness = createHarness(
        [connection("sqlite", { filePath: ":memory:" })],
        {},
        needsUser,
      );
      harness.connected.add("sqlite-1");

      const outcome = await harness.tools.listDatabases({
        connectionId: "sqlite-1",
      });

      expect(outcome.isError).toBe(false);
      expect(needsUser).not.toHaveBeenCalled();
    });

    it("still opens connections that need no prompt", async () => {
      const harness = createHarness([connection("pg")], {}, needsUser);

      const outcome = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });

      expect(outcome.isError).toBe(false);
      expect(needsUser).toHaveBeenCalledOnce();
      expect(harness.manager.getDriverForQuery).toHaveBeenCalledOnce();
    });
  });

  describe("in-memory SQLite", () => {
    it.each([
      ":memory:",
    ])("refuses run_query for the file path %j without connecting", async (filePath) => {
      const harness = createHarness([connection("sqlite", { filePath })]);

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toBe(
        "run_query is not available for in-memory SQLite databases: a statement that runs too long can only be stopped by ending the SQLite process, which would destroy the database. Use the read_table tool to read table data on this connection.",
      );
      expect(harness.driver.query).not.toHaveBeenCalled();
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
    });

    it("refuses run_query on an in-memory session that is already open", async () => {
      const harness = createHarness([
        connection("sqlite", { filePath: ":memory:" }),
      ]);
      harness.connected.add("sqlite-1");

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });
  });

  describe("limits", () => {
    it("caps SQL engines at the default and the maximum row limit plus a probe row", async () => {
      const harness = createHarness([connection("pg")]);

      await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT id FROM users",
      });
      expect(lastQueryCall(harness).options.hardCap).toBe(
        MCP_LIMITS.defaultRows + 1,
      );

      await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT id FROM users",
        maxRows: 1_000_000,
      });
      expect(lastQueryCall(harness).options.hardCap).toBe(
        MCP_LIMITS.maxRows + 1,
      );
      expect(lastQueryCall(harness).sql).toBe("SELECT id FROM users");
    });

    it("cuts what an engine without a per-query cap returns down to the row limit", async () => {
      const harness = createHarness([connection("mongodb")]);
      harness.driver.query.mockResolvedValue(
        queryResult(
          ["_id"],
          Array.from({ length: 50 }, (_, index) => [index]),
        ),
      );

      const data = parse(
        await harness.tools.runQuery({
          connectionId: "mongodb-1",
          query: "db.users.find({})",
          maxRows: 7,
        }),
      );

      expect(lastQueryCall(harness).sql).toBe("db.users.find({})");
      expect(data.rows).toHaveLength(7);
      expect(data.truncated).toBe(true);
    });

    it("says when rows were cut at the row limit", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValue(
        queryResult(
          ["id"],
          Array.from({ length: 6 }, (_, index) => [index]),
        ),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT id FROM users",
        maxRows: 5,
      });
      const data = parse(outcome);

      expect(data.rows).toEqual([[0], [1], [2], [3], [4]]);
      expect(data.rowCount).toBe(5);
      expect(data.truncated).toBe(true);
      expect(data.truncationReasons).toEqual([
        expect.stringContaining("row limit of 5"),
      ]);
    });

    it.each([
      "mssql",
    ] as const)("gives %s a way to continue in run_query when rows were cut at the row limit", async (type) => {
      const harness = createHarness([connection(type)]);
      harness.driver.query.mockResolvedValue(
        queryResult(["id"], [[1], [2], [3]]),
      );

      const data = parse(
        await harness.tools.runQuery({
          connectionId: `${type}-1`,
          query: "SELECT id FROM users",
          maxRows: 2,
        }),
      );

      expect(data.truncated).toBe(true);
      const reasons = (data.truncationReasons as string[]).join(" ");
      expect(reasons).toContain("row limit of 2");
      expect(reasons).not.toContain("run_query is not available");
      expect(reasons).toContain(
        "Narrow the WHERE, or continue after the 2 row(s) returned with OFFSET 2 ROWS FETCH NEXT <n> ROWS ONLY after a stable, unique ORDER BY.",
      );
    });

    it.each([
      ["mssql", "SQL Server", "SELECT 1; SELECT 2", 2],
    ] as const)("tells %s callers to send several SELECTs one per call: %s", async (type, engine, query, count) => {
      for (const writes of [true, false]) {
        const harness = createHarness([connection(type)]);
        harness.manager.isConnectionWritableByMcp = vi.fn(() => writes);

        const outcome = await harness.tools.runQuery({
          connectionId: `${type}-1`,
          query,
        });

        expect(outcome.isError).toBe(true);
        expect(parse(outcome).error).toBe(
          `[RapiDB] run_query runs one SELECT per call on ${engine}, and this text holds ${count}: send each SELECT in a call of its own. Nothing ran.`,
        );
        expect(harness.driver.query).not.toHaveBeenCalled();
      }
    });

    describe("Redis replies as rows", () => {
      function redisReplies(
        statements: Array<[command: string, reply: unknown]>,
      ): QueryResult {
        return withRedisStatementReplies(
          queryResult(
            [statements.length === 1 ? "result" : "results"],
            [["(the Query Editor's one JSON cell)"]],
          ),
          statements.map(([command, reply]) => ({
            command: tokenizeRedisCommand(command),
            reply,
          })),
        );
      }

      async function runRedis(
        statements: Array<[command: string, reply: unknown]>,
        input: { maxRows?: number } = {},
        limits: Partial<McpLimits> = {},
      ) {
        const harness = createHarness([connection("redis")], limits);
        harness.driver.query.mockResolvedValue(redisReplies(statements));
        const outcome = await harness.tools.runQuery({
          connectionId: "redis-1",
          query: statements.map(([command]) => command).join("\n"),
          ...input,
        });
        expect(outcome.isError, outcome.text).toBe(false);
        return parse(outcome);
      }

      const longKey = `w2r:long-${"x".repeat(1204)}`;
      const scanPage: [string, unknown] = [
        "SCAN 1197 MATCH w2r:* COUNT 1",
        ["66733", [longKey, "w2r:b", "w2r:c", "w2r:d"]],
      ];

      it("returns each SCAN key as a row, whole, and the next cursor apart", async () => {
        const data = await runRedis([scanPage]);

        expect(data.columns).toEqual(["key"]);
        expect(data.rows).toEqual([[longKey], ["w2r:b"], ["w2r:c"], ["w2r:d"]]);
        expect(data.rowCount).toBe(4);
        expect(data.truncated).toBe(false);
        expect(data.responseMetadata).toEqual([{ cursor: "66733" }]);
        expect(data.notes).toEqual([
          "Continue with the same SCAN and cursor 66733 (responseMetadata cursor) in place of the one sent; cursor 0 means the scan is complete.",
        ]);
      });

      it("says a SCAN is complete at cursor 0", async () => {
        const data = await runRedis([["SCAN 5 COUNT 10", ["0", ["a"]]]]);
        expect(data.rows).toEqual([["a"]]);
        expect(data.responseMetadata).toEqual([{ cursor: "0" }]);
        expect(data.notes).toEqual([
          "Cursor 0 (responseMetadata cursor): the SCAN is complete.",
        ]);
      });

      it("withholds the cursor when maxRows leaves out keys of the page", async () => {
        const data = await runRedis([scanPage], { maxRows: 2 });

        expect(data.rows).toEqual([[longKey], ["w2r:b"]]);
        expect(data.truncated).toBe(true);
        expect(data).not.toHaveProperty("responseMetadata");
        expect(data.notes).toEqual([
          "Not every element of this SCAN page is returned (maxRows or the response size budget), so its cursor is withheld: following it would skip the ones left out. Repeat the same SCAN with the same input cursor and a smaller COUNT, or a higher maxRows.",
        ]);
        expect(JSON.stringify(data)).not.toContain("66733");
      });

      it("returns other array replies one row per element, and keeps scalar replies in one cell", async () => {
        const long = "q".repeat(MCP_LIMITS.cellChars + 10);
        const list = await runRedis([
          ["LRANGE l 0 -1", ["draft", long, "RedisBinary(0x00ff)"]],
        ]);
        expect(list.columns).toEqual(["value"]);
        expect(list.rows).toEqual([
          ["draft"],
          [expect.stringMatching(/…\[truncated: 510 UTF-16 code units/)],
          ["RedisBinary(0x00ff)"],
        ]);
        expect(list).not.toHaveProperty("responseMetadata");

        expect(
          await runRedis([["LRANGE l 0 -1", ["a", "b", "c"]]], { maxRows: 2 }),
        ).toMatchObject({
          rows: [["a"], ["b"]],
          truncated: true,
          truncationReasons: [expect.stringContaining("row limit of 2")],
        });
        expect(
          await runRedis([
            ["XRANGE s - +", [["1-0", ["f", "v"]]]],
            ["HGETALL h", { first: "Ada" }],
            ["GET k", "v"],
            ["GET missing", null],
            ["LRANGE none 0 -1", []],
          ]),
        ).toMatchObject({
          resultSets: [
            { columns: ["value"], rows: [['["1-0",["f","v"]]']] },
            { columns: ["field", "value"], rows: [["first", "Ada"]] },
            { columns: ["result"], rows: [["v"]] },
            { columns: ["result"], rows: [[null]] },
            { columns: ["value"], rows: [], rowCount: 0 },
          ],
        });
      });
    });

    it("cuts long cell values with an explicit marker", async () => {
      const harness = createHarness([connection("pg")]);
      const long = "é".repeat(MCP_LIMITS.cellChars + 500);
      harness.driver.query.mockResolvedValue(
        queryResult(["body", "n"], [[long, 1]]),
      );

      const data = parse(
        await harness.tools.runQuery({
          connectionId: "pg-1",
          query: "SELECT body, n FROM docs",
        }),
      );
      const cell = (data.rows as unknown[][])[0][0] as string;

      expect(cell.startsWith("é".repeat(MCP_LIMITS.cellChars))).toBe(true);
      expect(cell).toMatch(
        new RegExp(
          `…\\[truncated: ${long.length} UTF-16 code units in total\\]$`,
        ),
      );
      expect(data.truncated).toBe(true);
      expect(data.truncationReasons).toEqual([
        expect.stringContaining("1 cell value(s)"),
      ]);
    });

    it("keeps the whole response under the byte cap and says rows were dropped", async () => {
      const harness = createHarness([connection("pg")]);
      const cell = "€".repeat(MCP_LIMITS.cellChars);
      harness.driver.query.mockResolvedValue(
        queryResult(
          ["a", "b", "c"],
          Array.from({ length: 500 }, () => [cell, cell, cell]),
        ),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT a, b, c FROM docs",
        maxRows: 500,
      });
      const data = parse(outcome);

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      const rows = data.rows as unknown[][];
      expect(rows.length).toBeGreaterThan(0);
      expect(rows.length).toBeLessThan(500);
      expect(data.rowCount).toBe(rows.length);
      expect(data.truncated).toBe(true);
      expect(data.truncationReasons).toEqual([
        expect.stringContaining(
          `${rows.length} whole row(s) returned, ${500 - rows.length} more left out`,
        ),
      ]);
    });

    it("bounds a table page and does not count rows unless asked", async () => {
      const harness = createHarness([connection("mssql")]);
      harness.reader.getColumns.mockResolvedValue([
        column("id", ["eq", "between"]),
        column("name", ["eq", "is_not_null"]),
      ]);
      harness.reader.getPage.mockResolvedValue({
        columns: [
          { name: "id", type: "int", nativeType: "int" },
          { name: "name", type: "nvarchar", nativeType: "nvarchar(50)" },
        ],
        rows: [
          { id: 1, name: "Ada" },
          { id: 2, name: "Brook" },
        ],
        totalCount: 0,
      });

      const outcome = await harness.tools.readTable({
        connectionId: "mssql-1",
        database: "app",
        schema: "dbo",
        table: "users",
        pageSize: 50_000,
        filters: [
          { column: "id", operator: "between", value: ["1", "9"] },
          { column: "name", operator: "is_not_null" },
        ],
      });
      const data = parse(outcome);

      expect(outcome.isError).toBe(false);
      const args = harness.reader.getPage.mock.calls[0];
      expect(args.slice(0, 8)).toEqual([
        "mssql-1",
        "app",
        "dbo",
        "users",
        1,
        MCP_LIMITS.maxRows,
        [
          { column: "id", operator: "between", value: ["1", "9"] },
          { column: "name", operator: "is_not_null" },
        ],
        null,
      ]);
      expect(args[8]).toEqual({
        skipCount: true,
        signal: expect.any(AbortSignal),
        assertExportSession: expect.any(Function),
      });
      expect(data.columns).toEqual([
        { name: "id", type: "int" },
        { name: "name", type: "nvarchar(50)" },
      ]);
      expect(data.rows).toEqual([
        [1, "Ada"],
        [2, "Brook"],
      ]);
      expect(data).not.toHaveProperty("totalCount");
      expect(data.hasMore).toBe(false);
      expect(data.truncated).toBe(false);
    });

    it("rejects a malformed filter before reading", async () => {
      const harness = createHarness([connection("pg")]);

      const outcome = await harness.tools.readTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
        filters: [{ column: "id", operator: "between", value: "1" }],
      });

      expect(outcome.isError).toBe(true);
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("names the column type and the operators it allows when a filter is refused", async () => {
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([
        {
          ...column("id", [
            "eq",
            "neq",
            "gt",
            "gte",
            "lt",
            "lte",
            "between",
            "in",
            "is_null",
            "is_not_null",
          ]),
          type: "integer",
          nativeType: "integer",
          category: "integer",
        },
        column("name", ["like"]),
      ]);
      const target = {
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      };

      const onInteger = await harness.tools.readTable({
        ...target,
        filters: [{ column: "id", operator: "like", value: "1" }],
      });
      const onText = await harness.tools.readTable({
        ...target,
        filters: [{ column: "name", operator: "eq", value: "Ada" }],
      });

      expect(onInteger.isError).toBe(true);
      expect(parse(onInteger)).toEqual({
        error:
          "[RapiDB Filter] Column id (integer) does not support like. Allowed operators: eq, neq, gt, gte, lt, lte, between, in, is_null, is_not_null.",
      });
      expect(onText.isError).toBe(true);
      expect(parse(onText)).toEqual({
        error:
          "[RapiDB Filter] Column name (text) does not support eq. Allowed operators: like. like matches the value as literal text anywhere in the column (no wildcards); eq and in match whole values where the column allows them.",
      });
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("surfaces a truncated object list", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.listObjects.mockResolvedValue(
        Object.assign([{ schema: "public", name: "users", type: "table" }], {
          truncated: true,
        }),
      );

      const data = parse(
        await harness.tools.listObjects({
          connectionId: "pg-1",
          database: "app",
          schema: "public",
        }),
      );

      expect(data.objects).toEqual([{ name: "users", type: "table" }]);
      expect(data.truncated).toBe(true);
      expect(data.hasMore).toBe(false);
      expect(data.truncationReasons).toEqual([
        "The database driver returned only part of this schema's object list, at a limit of its own: totalCount, nameContains, type and offset cover only the objects it returned.",
      ]);
    });

    it("stops waiting at the time limit without cancelling anything on the connection", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 30,
      });
      let received: AbortSignal | undefined;
      harness.driver.query.mockImplementation(
        (_sql: string, _params: unknown, options: QueryExecutionOptions) => {
          received = options.signal;
          return new Promise<QueryResult>(() => {});
        },
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT pg_sleep(600)",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toContain("time limit");
      expect(received?.aborted).toBe(true);
      expect(harness.driver.cancelCurrentOperation).not.toHaveBeenCalled();
      expect(
        harness.driver.recycleConnectionAfterTimeout,
      ).not.toHaveBeenCalled();
      expect(harness.driver.disconnect).not.toHaveBeenCalled();
      expect(harness.manager.disconnectFrom).not.toHaveBeenCalled();
    });

    it("aborts only its own operation when the client cancels", async () => {
      const harness = createHarness([connection("pg")]);
      const client = new AbortController();
      let received: AbortSignal | undefined;
      harness.driver.query.mockImplementation(
        (_sql: string, _params: unknown, options: QueryExecutionOptions) => {
          received = options.signal;
          queueMicrotask(() => client.abort());
          return new Promise<QueryResult>(() => {});
        },
      );

      const outcome = await harness.tools.runQuery(
        { connectionId: "pg-1", query: "SELECT 1" },
        client.signal,
      );

      expect(parse(outcome)).toEqual({
        error: "The request was cancelled by the client.",
      });
      expect(received?.aborted).toBe(true);
      expect(harness.driver.cancelCurrentOperation).not.toHaveBeenCalled();
      expect(harness.driver.disconnect).not.toHaveBeenCalled();
      expect(harness.manager.disconnectFrom).not.toHaveBeenCalled();
    });

    it("runs at most the configured number of calls at once", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 2,
      });
      let running = 0;
      let peak = 0;
      harness.driver.listDatabases.mockImplementation(async () => {
        running += 1;
        peak = Math.max(peak, running);
        await new Promise((resolve) => setTimeout(resolve, 5));
        running -= 1;
        return [{ name: "app", schemas: [] }];
      });

      const outcomes = await Promise.all(
        Array.from({ length: 6 }, () =>
          harness.tools.listDatabases({ connectionId: "pg-1" }),
        ),
      );

      expect(outcomes.every((outcome) => !outcome.isError)).toBe(true);
      expect(peak).toBe(2);
    });
  });

  describe("errors and logging", () => {
    it("returns an error the database reported, as the database wrote it", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(
        pgError('relation "missing" does not exist', "42P01"),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT * FROM missing",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: 'relation "missing" does not exist',
      });
      expect(logs.map((record) => record.message)).toEqual([
        expect.stringMatching(
          /^MCP run_query on "pg connection": failed after \d+ ms: database error \(42P01\)$/,
        ),
      ]);
    });

    it("does not tell a client which of its guesses is the password", async () => {
      const guesses = ["letmein", PASSWORD, "hunter2", "app_user"];
      const echoed = `relation "${guesses.join(" | ")}" does not exist`;
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(pgError(echoed, "42P01"));

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: `SELECT * FROM "${guesses.join(" | ")}"`,
      });

      expect(parse(outcome)).toEqual({ error: echoed });
      expect(outcome.text).not.toContain("[REDACTED]");
    });

    it("returns its own refusals as written, whatever the password is", async () => {
      const refusals = await Promise.all(
        ["p", "R", "SQL", " ", PASSWORD].map(async (password) => {
          const harness = createHarness([connection("pg", { password })]);
          return parse(
            await harness.tools.runQuery({
              connectionId: "pg-1",
              query: "DELETE FROM users",
            }),
          ).error;
        }),
      );

      expect(new Set(refusals)).toEqual(
        new Set([
          "[RapiDB] Read-only SQL connections allow only read-only queries.",
        ]),
      );
    });

    it.each([
      [
        "a refused connection",
        Object.assign(new Error("connect ECONNREFUSED 10.20.30.40:5432"), {
          code: "ECONNREFUSED",
          address: "10.20.30.40",
          port: 5432,
        }),
        "The database server refused the connection.",
      ],
    ])("says %s cannot reach the database without its details", async (_label, failure, summary) => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(failure);

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: `Connection "pg connection" cannot reach its database. ${summary} Ask the user to check network access to the database before retrying.`,
      });
      for (const detail of ["10.20.30.40", "db.internal", "5432"]) {
        expect(outcome.text).not.toContain(detail);
      }
      expect(logs).toHaveLength(1);
      expect(logs[0].message).toContain("connection lost: ");
    });

    it("logs a lost connection during a read once, without a mutation outcome", async () => {
      const harness = createHarness([connection("pg")]);
      const summary = "The database server refused the connection.";
      harness.driver.query.mockRejectedValue(
        new ConnectionLossError(summary, "connect ECONNREFUSED", {
          note: "Mutation outcome may be unknown. Refresh and verify the data before retrying.",
        }),
      );

      await harness.tools.runQuery({ connectionId: "pg-1", query: "SELECT 1" });

      expect(logs.at(-1)?.message).toMatch(
        /connection lost: The database server refused the connection\. Details: connect ECONNREFUSED$/,
      );
    });

    it.each([
      [
        "a failed password check",
        pgError(
          'password authentication failed for user "app_user"',
          "28P01",
          "FATAL",
        ),
      ],
      ["something that is not an error", "db.internal.example is down"],
    ])("describes %s generically and keeps the detail in the log", async (_label, failure) => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(failure);

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error:
          "The request could not be completed because of a connection, driver or internal error. The details are in the RapiDB log (Output › RapiDB in VS Code) on the machine that runs RapiDB.",
      });
      for (const detail of ["10.20.30.40", "db.internal", "app_user", "5432"]) {
        expect(outcome.text).not.toContain(detail);
      }
      expect(logs).toHaveLength(1);
      expect(logs[0].message).toContain("driver or connection error: ");
    });

    it.each([
      [
        "mysql",
        Object.assign(new Error("connect ECONNREFUSED 10.20.30.40:3306"), {
          code: "ECONNREFUSED",
          errno: -61,
          fatal: true,
        }),
        "The database server refused the connection.",
      ],
    ] as const)("says a %s network failure before the query was sent cannot reach the database", async (type, failure, summary) => {
      const harness = createHarness([connection(type)]);
      harness.driver.query.mockRejectedValue(markQueryNotSent(failure));

      const outcome = await harness.tools.runQuery({
        connectionId: `${type}-1`,
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: `Connection "${type} connection" cannot reach its database. ${summary} Ask the user to check network access to the database before retrying.`,
      });
      expect(outcome.text).not.toContain("db.internal");
      expect(outcome.text).not.toContain("10.20.30.40");
      expect(logs.at(-1)?.message).toContain("connection lost: ");
    });

    it("describes a login failure before the query was sent generically", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(
        markQueryNotSent(
          pgError(
            'password authentication failed for user "app_user"',
            "28P01",
            "FATAL",
          ),
        ),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({ error: MCP_GENERIC_ERROR_MESSAGE });
      expect(logs.at(-1)?.message).toContain("driver or connection error: ");
    });

    it("applies the same rule to schema tools and table reads", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.listSchemas.mockRejectedValue(
        new Error("connect ECONNREFUSED 10.20.30.40:5432"),
      );
      harness.driver.listObjects.mockRejectedValue(
        pgError('permission denied for schema "audit"', "42501"),
      );
      harness.reader.getPage.mockRejectedValue(
        new Error("read EHOSTUNREACH db.internal.example"),
      );

      const schemas = await harness.tools.listSchemas({
        connectionId: "pg-1",
        database: "app",
      });
      const objects = await harness.tools.listObjects({
        connectionId: "pg-1",
        database: "app",
        schema: "audit",
      });
      const page = await harness.tools.readTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      });

      expect(schemas.text).not.toContain("10.20.30.40");
      expect(parse(schemas).error).toContain("cannot reach its database");
      expect(parse(objects)).toEqual({
        error: 'permission denied for schema "audit"',
      });
      expect(page.text).not.toContain("db.internal");
      expect(parse(page).error).toContain("cannot reach its database");
    });

    it("answers a script that failed part-way with a fixed text, not the driver's", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValue(
        queryResult(["one"], [[1]], {
          error:
            'relation "letmein | [REDACTED] | qwerty" does not exist PostgreSQL rolled back the transactional changes. Non-transactional effects such as sequence advances or writes through dblink are not undone.',
          serverReportedError: true,
          warnings: ["RapiDB note about the run"],
        }),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: `SELECT 1 AS one; SELECT * FROM "letmein | ${PASSWORD} | qwerty"`,
      });

      expect(parse(outcome)).toMatchObject({
        columns: ["one"],
        rows: [[1]],
        error:
          "The script stopped part-way: one of its statements failed; the 1 result set(s) shown came before the error (the last of them is incomplete if its own statement is the one that failed). The error of a statement inside a script is not returned; run the statements one at a time to see it.",
        notes: ["RapiDB note about the run"],
      });
      expect(outcome.isError).toBe(true);
      for (const echoed of ["[REDACTED]", "letmein", "qwerty", "relation"]) {
        expect(outcome.text).not.toContain(echoed);
      }
      expect(logs.map((record) => record.message)).toContain(
        'MCP run_query on "pg connection" stopped part-way: database error in a later statement',
      );
      expect(JSON.stringify(logs)).not.toContain("letmein");
    });

    it("bounds error text by the response limit and logs none of it", async () => {
      const harness = createHarness([connection("pg")], {
        responseBytes: 6 * 1024,
      });
      harness.driver.query.mockRejectedValue(
        pgError(
          `syntax error at or near "${"A".repeat(50_000)}" in: SELECT ssn FROM people WHERE note = 'literal-from-query'`,
          "42601",
        ),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        6 * 1024,
      );
      expect(String(parse(outcome).error)).toMatch(
        /^syntax error at or near "A+…\[truncated: \d+ UTF-16 code units in total\]$/,
      );
      expect(JSON.stringify(logs).length).toBeLessThan(400);
      expect(JSON.stringify(logs)).not.toContain("literal-from-query");
      expect(JSON.stringify(logs)).toContain("database error (42601)");
    });

    it.each([
      [
        new DriverTimeoutError("connection", "connect", 15_000),
        "The connection attempt timed out after 15 seconds.",
      ],
    ])("reports a connection timeout before running a query (%s)", async (error, reason) => {
      const harness = createHarness([connection("pg")]);
      harness.manager.getDriverForQuery.mockRejectedValue(error);

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: `Connection "pg connection" could not be opened. ${reason} Check network access and whether a VPN is required.`,
      });
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it.each([
      ["ECONNREFUSED", "The endpoint refused the connection"],
    ])("explains connection errors with code %s", async (code, reason) => {
      const harness = createHarness([connection("pg")]);
      harness.manager.getDriverForQuery.mockRejectedValue(
        Object.assign(
          new Error(`connect ${code} 10.1.2.3:5432 (db.internal.example)`),
          { code },
        ),
      );

      const outcome = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: `Connection "pg connection" could not be opened. ${reason} (${code}). Check network access and whether a VPN is required.`,
      });
    });

    const privateDiagnostic = `db.internal.example:5432 app_user ${PASSWORD} /home/user/private/data.db`;

    it.each([
      [
        "pg",
        pgError(privateDiagnostic, "28P01", "FATAL"),
        "The server rejected authentication. Check the connection credentials.",
      ],
      [
        "mongodb",
        new Error(privateDiagnostic, {
          cause: new MongoServerError({ errmsg: privateDiagnostic, code: 18 }),
        }),
        "The server rejected authentication. Check the credentials and authentication database (authSource).",
      ],
    ] as const)("explains %s open failures without exposing details", async (type, error, reason) => {
      const config = connection(type);
      const harness = createHarness([config]);
      harness.manager.getDriverForQuery.mockRejectedValue(error);
      harness.driver.connect.mockRejectedValue(error);

      const outcome = await harness.tools.listDatabases({
        connectionId: config.id,
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error: `Connection "${config.name}" could not be opened. ${reason}`,
      });
    });

    it("keeps an unrecognized connection error private", async () => {
      const harness = createHarness([connection("pg")]);
      harness.manager.getDriverForQuery.mockRejectedValue(
        new Error(
          `connect ECONNREFUSED 10.1.2.3:5432 (db.internal.example) /home/user/private/data.db`,
        ),
      );

      const outcome = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });

      expect(parse(outcome)).toEqual({
        error:
          'Connection "pg connection" could not be opened. Connect it in RapiDB to see the reason.',
      });
      expect(outcome.text).not.toContain("10.1.2.3");
      expect(outcome.text).not.toContain("db.internal.example");
      expect(outcome.text).not.toContain("/home/user");
    });

    it("names the operation time limit of the settings when it is the shorter one", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(
        new DriverTimeoutError("dbOperation", "query", 20_000),
      );
      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });
      expect(parse(outcome).error).toBe(
        "The operation ran into RapiDB's own time limit of 20 seconds (setting rapidb.dbOperationTimeoutSeconds) before the database answered.",
      );
    });

    it("asks for a retry while the previous session is still closing", async () => {
      const harness = createHarness([connection("pg")]);
      harness.manager.getDriverForQuery.mockRejectedValue(
        new DisconnectInProgressError("pg-1"),
      );
      expect(
        parse(await harness.tools.listDatabases({ connectionId: "pg-1" })),
      ).toEqual({
        error:
          'Connection "pg connection" could not be opened. RapiDB is still closing its previous session. Retry in a few seconds.',
      });
    });

    it("logs the tool, connection, duration, row count and outcome but never the data", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValue(
        queryResult(["email"], [["ada@example.com"], ["brook@example.com"]]),
      );

      await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT email FROM users WHERE token = 'query-literal'",
      });

      expect(logs).toHaveLength(1);
      expect(logs[0].level).toBe("info");
      expect(logs[0].message).toMatch(
        /^MCP run_query on "pg connection": ok, 2 row\(s\), \d+ ms$/,
      );
      expect(JSON.stringify(logs)).not.toContain("example.com");
      expect(JSON.stringify(logs)).not.toContain("query-literal");
    });

    it("never writes MCP queries to the query history", async () => {
      const harness = createHarness([connection("pg")]);

      await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(harness.driver.query).toHaveBeenCalledOnce();
      expect(harness.manager.addToHistory).not.toHaveBeenCalled();
    });

    describe("RapiDB's own refusals", () => {
      const base = { id: "refusals", name: "Refusals", database: "db" };
      const pg = new PostgresDriver({ ...base, type: "pg" });
      const enrich = (driver: IDBDriver, nativeType: string): ColumnTypeMeta =>
        (
          driver as unknown as {
            enrichColumn(column: ColumnMeta): ColumnTypeMeta;
          }
        ).enrichColumn({
          name: "value",
          type: nativeType,
          nullable: true,
          isPrimaryKey: false,
          isForeignKey: false,
        });
      const filterOn = (
        driver: SqlDriver,
        nativeType: string,
        filter: { operator: string; value?: string | [string, string] },
      ) =>
        buildWhere(
          driver,
          [{ column: "value", ...filter } as FilterExpression],
          [enrich(driver, nativeType)],
        );
      const textColumn = enrich(pg, "text");
      const validate = (filter: unknown, listAllowedOperators = false) =>
        validateFilterExpressions(
          [filter] as FilterExpression[],
          [
            textColumn,
            { ...enrich(pg, "integer"), name: "number" },
            { ...textColumn, name: "blob", filterable: false },
          ],
          { listAllowedOperators },
        );
      const thrown = async (work: () => unknown): Promise<Error> => {
        try {
          await work();
        } catch (error) {
          if (error instanceof Error) return error;
          throw new Error(`Threw a non-error: ${String(error)}`);
        }
        throw new Error("Did not throw.");
      };
      const dynamo = (items: Record<string, unknown>[] = []) => {
        const driver = new DynamoDBDriver({
          ...base,
          type: "dynamodb",
          awsRegion: "us-east-1",
        });
        let page = 0;
        const send = vi.fn(
          async (command: {
            constructor: { name: string };
            input?: { Limit?: number; Select?: string };
          }) =>
            command.constructor.name === "DescribeTableCommand"
              ? {
                  Table: {
                    KeySchema: [{ AttributeName: "id", KeyType: "HASH" }],
                    AttributeDefinitions: [
                      { AttributeName: "id", AttributeType: "S" },
                    ],
                  },
                }
              : command.input?.Select === "COUNT"
                ? { Count: 1 }
                : items.length > 0
                  ? { Items: items }
                  : {
                      Items: Array.from(
                        { length: command.input?.Limit ?? 100 },
                        (_, index) => ({
                          id: { S: `id-${index}` },
                          n: { N: String(index) },
                          t: { S: "x" },
                          b: { BOOL: true },
                        }),
                      ),
                      LastEvaluatedKey: { id: { S: `page-${++page}` } },
                    },
        );
        Object.assign(driver, { connected: true, client: { send } });
        return (
          filters: FilterExpression[],
          sort: { column: string; direction: "asc" | "desc" } | null = null,
        ) =>
          driver.readTablePage({
            database: "us-east-1",
            schema: "us-east-1",
            table: "items",
            page: 1,
            pageSize: 25,
            filters,
            sort,
            skipCount: true,
          });
      };
      const sample = [
        { id: { S: "a" }, n: { N: "1" }, t: { S: "x" }, b: { BOOL: true } },
      ];

      const sites: Array<[string, () => unknown, RegExp]> = [
        [
          "filterSql: an unknown column",
          () => validate({ column: "nope", operator: "eq", value: "1" }),
          /^\[RapiDB Filter\] Unknown filter column nope\.$/,
        ],
        [
          "BaseDBDriver: a value the column's type cannot take",
          () => filterOn(pg, "integer", { operator: "eq", value: "abc" }),
          /^\[RapiDB Filter\] Column value cannot compare "abc" with eq: it expects a number, such as 42 or -1\.5\.$/,
        ],
        [
          "DynamoDB: a number that is not one",
          () => dynamo(sample)([{ column: "n", operator: "eq", value: "abc" }]),
          /^Invalid DynamoDB table filter: column "n" requires a numeric value; received "abc"\.$/,
        ],
      ];

      it.each(
        sites,
      )("shows %s through read_table as RapiDB wrote it", async (_site, produce, text) => {
        const refusal = await thrown(produce);
        expect(refusal.message).toMatch(text);
        expect(isRequestRefusal(refusal)).toBe(true);
        const harness = createHarness([connection("pg")]);
        harness.reader.getPage.mockRejectedValue(refusal);

        const outcome = await harness.tools.readTable({
          connectionId: "pg-1",
          database: "app",
          schema: "public",
          table: "users",
        });

        expect(outcome.isError).toBe(true);
        expect(parse(outcome)).toEqual({ error: refusal.message });
        expect(logs.at(-1)?.message).toMatch(
          /^MCP read_table on "pg connection": failed after \d+ ms: refused by RapiDB: /,
        );
      });

      it("shows and logs the variant without stored data when a refusal has one", async () => {
        const refusal = markRequestRefusal(
          new Error("Redis key 'customer:4711' could not be loaded safely."),
          "A value in this keyspace cannot be loaded for filtering or sorting by value; filter by key, type or TTL, or narrow the table.",
        );
        const harness = createHarness([connection("pg")]);
        harness.reader.getPage.mockRejectedValue(refusal);

        const outcome = await harness.tools.readTable({
          connectionId: "pg-1",
          database: "app",
          schema: "public",
          table: "users",
        });

        expect(outcome.isError).toBe(true);
        expect(parse(outcome)).toEqual({
          error:
            "A value in this keyspace cannot be loaded for filtering or sorting by value; filter by key, type or TTL, or narrow the table.",
        });
        expect(logs.at(-1)?.message).toContain("refused by RapiDB: A value");
        expect(JSON.stringify(logs)).not.toContain("customer:4711");
      });

      const lostConnection = (summary: string) =>
        `Connection "pg connection" cannot reach its database. ${summary} Ask the user to check network access to the database before retrying.`;

      it.each([
        [
          "a driver error that names the host and the password",
          new Error(
            `connect ECONNREFUSED 10.20.30.40:5432 (user app_user, password ${PASSWORD})`,
          ),
          lostConnection("The database server refused the connection."),
        ],
      ])("still hides %s", async (_label, failure, message) => {
        const harness = createHarness([connection("pg")]);
        harness.reader.getPage.mockRejectedValue(failure);

        const outcome = await harness.tools.readTable({
          connectionId: "pg-1",
          database: "app",
          schema: "public",
          table: "users",
        });

        expect(parse(outcome)).toEqual({ error: message });
        for (const detail of ["10.20.30.40", "db.internal", PASSWORD]) {
          expect(outcome.text).not.toContain(detail);
        }
      });

      it("keeps a long refusal within the error budget, and the password out of the log", async () => {
        const harness = createHarness([connection("pg")]);
        const value = `${PASSWORD}${"x".repeat(3000)}`;
        const refusal = await thrown(() =>
          dynamo(sample)([{ column: "n", operator: "eq", value }]),
        );
        harness.reader.getPage.mockRejectedValue(refusal);

        const outcome = await harness.tools.readTable({
          connectionId: "pg-1",
          database: "app",
          schema: "public",
          table: "users",
        });

        const marker = `…[truncated: ${refusal.message.length} UTF-16 code units in total]`;
        expect(parse(outcome).error).toBe(
          `${refusal.message.slice(0, 2000 - marker.length)}${marker}`,
        );
        expect(refusal.message).toMatch(
          /^Invalid DynamoDB table filter: column "n" requires a numeric value; received "s3cr3t-Passw0rd-valuexxx/,
        );
        expect(JSON.stringify(logs)).not.toContain(PASSWORD);
      });
    });
  });

  describe("where a connection is stored", () => {
    it("hides every connection that comes from workspace settings", async () => {
      const harness = createHarness([connection("pg")]);
      harness.source.value = "workspace";

      const listed = await harness.tools.listConnections();
      const addressed = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(parse(listed).connections).toEqual([]);
      expect(parse(addressed)).toEqual({
        error: 'Connection "pg-1" was not found or is not enabled for MCP.',
      });
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
    });
  });

  describe("server files and file paths", () => {
    it.each([
      ["pg", "SELECT pg_read_file('/etc/passwd')"],
      ["mysql", "SELECT LOAD_FILE('/etc/passwd')"],
      ["sqlite", "PRAGMA database_list"],
    ] as const)("%s refuses %s", async (type, query) => {
      const harness = createHarness([connection(type)]);

      const outcome = await harness.tools.runQuery({
        connectionId: `${type}-1`,
        query,
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toContain(
        "reads or writes files of the database server host or reveals where the database is stored",
      );
      expect(harness.driver.query).not.toHaveBeenCalled();
    });

    it.each([
      ["pg", "SELECT name FROM users WHERE note = 'pg_read_file(x)'"],
    ] as const)("%s still runs %s", async (type, query) => {
      const harness = createHarness([connection(type)]);

      const outcome = await harness.tools.runQuery({
        connectionId: `${type}-1`,
        query,
      });

      expect(outcome.isError).toBe(false);
      expect(harness.driver.query).toHaveBeenCalledOnce();
    });

    it.each([
      "SELECT * FROM dblink('dbname=app', 'delete from users') AS t(a int)",
      "SELECT pg_file_write('/tmp/x', 'data', false)",
    ])("PostgreSQL refuses SQL passed as text in %s", async (query) => {
      const harness = createHarness([connection("pg")]);

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query,
      });

      expect(outcome.isError).toBe(true);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });
  });

  describe("database names", () => {
    const calls: Array<
      [string, (tools: McpToolService) => Promise<McpToolOutcome>]
    > = [
      [
        "read_table",
        (tools) =>
          tools.readTable({
            connectionId: "pg-1",
            database: "evil",
            schema: "public",
            table: "users",
          }),
      ],
      [
        "run_query",
        (tools) =>
          tools.runQuery({
            connectionId: "pg-1",
            query: "SELECT 1",
            database: "evil",
          }),
      ],
    ];

    it.each(
      calls,
    )("%s refuses a database the connection does not list", async (_name, invoke) => {
      const harness = createHarness([connection("pg")]);

      const outcome = await invoke(harness.tools);

      expect(parse(outcome)).toEqual({
        error:
          'Database "evil" is not one of this connection\'s databases. Use list_databases to see them.',
      });
      for (const method of [
        harness.driver.listSchemas,
        harness.driver.listObjects,
        harness.driver.describeColumns,
        harness.driver.query,
        harness.reader.getPage,
        harness.reader.getColumns,
      ]) {
        expect(method).not.toHaveBeenCalled();
      }
    });

    it("accepts the configured default database even when the server does not list it", async () => {
      const harness = createHarness([
        connection("pg", { database: "reports" }),
      ]);

      const listed = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });
      const schemas = await harness.tools.listSchemas({
        connectionId: "pg-1",
        database: "reports",
      });

      expect(parse(listed).databases).toEqual(["reports", "app"]);
      expect(schemas.isError).toBe(false);
    });
  });

  describe("engines without free-form queries", () => {
    it.each([
      "mssql",
    ] as const)("%s still offers the schema tools and table pages", async (type) => {
      const harness = createHarness([
        connection(type, { serviceName: "app", readOnly: false }),
      ]);
      harness.reader.getPage.mockResolvedValue({
        columns: [{ name: "id", type: "int", nativeType: "int" }],
        rows: [{ id: 7 }],
        totalCount: 1,
      });
      const target = {
        connectionId: `${type}-1`,
        database: "app",
        schema: "dbo",
      };

      const databases = await harness.tools.listDatabases({
        connectionId: `${type}-1`,
      });
      const schemas = await harness.tools.listSchemas({
        connectionId: `${type}-1`,
        database: "app",
      });
      const objects = await harness.tools.listObjects(target);
      const described = await harness.tools.describeTable({
        ...target,
        table: "users",
        includeDdl: true,
      });
      const page = await harness.tools.readTable({ ...target, table: "users" });

      for (const outcome of [databases, schemas, objects, described, page]) {
        expect(parse(outcome)).not.toHaveProperty("error");
        expect(outcome.isError).toBe(false);
      }
      expect(parse(databases).databases).toEqual(["app"]);
      expect(parse(objects).objects).toEqual([
        { name: "users", type: "table" },
      ]);
      expect(parse(described).ddl).toBe("CREATE TABLE users (id int);");
      expect(parse(page).rows).toEqual([[7]]);
      expect(harness.driver.query).not.toHaveBeenCalled();
    });
  });

  describe("lost connections", () => {
    const UNREACHABLE =
      "The database server is unreachable: the network path to it is unavailable.";
    const lostMessage = (summary: string) =>
      `Connection "pg connection" cannot reach its database. ${summary} Ask the user to check network access to the database before retrying.`;
    const networkGone = () =>
      Object.assign(new Error("read EADDRNOTAVAIL"), {
        code: "EADDRNOTAVAIL",
      });

    it("says the database cannot be reached when a query loses the network", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(networkGone());

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({ error: lostMessage(UNREACHABLE) });
    });

    it("reports a connection lost during a call that ran into the time limit", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 40,
      });
      harness.driver.query.mockImplementation(() => {
        harness.manager.getConnectionLoss = () => ({
          at: Date.now(),
          summary: UNREACHABLE,
          detail: "read EADDRNOTAVAIL",
        });
        return new Promise(() => {});
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(parse(outcome)).toEqual({ error: lostMessage(UNREACHABLE) });
    });

    it("does not name a connection whose MCP access ended during the call", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 40,
      });
      harness.driver.query.mockImplementation(() => {
        harness.source.value = "workspace";
        harness.manager.getConnectionLoss = () => ({
          at: Date.now(),
          summary: UNREACHABLE,
          detail: "read EADDRNOTAVAIL",
        });
        return new Promise(() => {});
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.text).not.toContain("pg connection");
      expect(parse(outcome).error).toContain("exceeded the MCP time limit");
      expect(harness.manager.checkConnection).not.toHaveBeenCalled();
    });

    it.each([
      "EADDRNOTAVAIL",
    ])("explains a connection that cannot be opened with code %s", async (code) => {
      const harness = createHarness([connection("pg")]);
      harness.manager.getDriverForQuery.mockRejectedValue(
        Object.assign(new Error(`connect ${code} 10.1.2.3:5432`), { code }),
      );

      const outcome = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });

      expect(parse(outcome)).toEqual({
        error: `Connection "pg connection" could not be opened. The endpoint is unreachable (${code}). Check network access and whether a VPN is required.`,
      });
    });
  });

  describe("drivers that ignore cancellation", () => {
    it("keeps the slot of a call until its work has really ended", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 2,
        operationTimeoutMs: 60,
      });
      const finish: Array<() => void> = [];
      let started = 0;
      harness.driver.query.mockImplementation(
        () =>
          new Promise<QueryResult>((resolve) => {
            started += 1;
            finish.push(() => resolve(queryResult(["n"], [[1]])));
          }),
      );
      const run = () =>
        harness.tools.runQuery({ connectionId: "pg-1", query: "SELECT 1" });

      const first = await Promise.all([run(), run(), run(), run()]);

      expect(first.map((outcome) => parse(outcome).error)).toEqual(
        Array.from({ length: 4 }, () =>
          expect.stringContaining("exceeded the MCP time limit"),
        ),
      );
      expect(started).toBe(2);

      const whileStuck = await Promise.all([run(), run(), run()]);
      expect(started).toBe(2);
      expect(whileStuck.every((outcome) => outcome.isError)).toBe(true);

      for (const done of finish.splice(0)) done();
      await new Promise((resolve) => setTimeout(resolve, 0));
      harness.driver.query.mockImplementation(async () =>
        queryResult(["n"], [[1]]),
      );
      const afterwards = await run();
      expect(afterwards.isError).toBe(false);
    });

    it("stops waiting when the client cancels, without touching the connection", async () => {
      const harness = createHarness([connection("pg")]);
      const client = new AbortController();
      harness.driver.listSchemas.mockImplementation(() => {
        queueMicrotask(() => client.abort());
        return new Promise(() => {});
      });

      const outcome = await harness.tools.listSchemas(
        { connectionId: "pg-1", database: "app" },
        client.signal,
      );

      expect(parse(outcome)).toEqual({
        error: "The request was cancelled by the client.",
      });
      expect(harness.driver.cancelCurrentOperation).not.toHaveBeenCalled();
      expect(harness.driver.disconnect).not.toHaveBeenCalled();
      expect(harness.manager.disconnectFrom).not.toHaveBeenCalled();
    });
  });

  describe("metadata cancellation", () => {
    it.each([
      [
        "describe_table",
        "describeColumns",
        (tools: McpToolService, signal: AbortSignal) =>
          tools.describeTable(
            {
              connectionId: "pg-1",
              database: "app",
              schema: "public",
              table: "users",
            },
            signal,
          ),
      ],
    ] as const)("%s hands its signal and deadline to the driver", async (_name, method, invoke) => {
      const harness = createHarness([connection("pg")]);
      const client = new AbortController();
      let seen: ReturnType<typeof getMetadataContext>;
      harness.driver[method].mockImplementation(async () => {
        seen = getMetadataContext();
        client.abort();
        return new Promise(() => {});
      });
      const before = Date.now();

      const outcome = await invoke(harness.tools, client.signal);

      expect(outcome.isError).toBe(true);
      expect(seen?.signal.aborted).toBe(true);
      expect(seen?.deadline).toBeGreaterThan(before);
      expect(seen?.deadline).toBeLessThanOrEqual(
        Date.now() + MCP_LIMITS.operationTimeoutMs,
      );
    });

    it("cancels the driver's catalog work at the time limit", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 40,
      });
      let seen: ReturnType<typeof getMetadataContext>;
      harness.driver.listDatabases.mockImplementation(async () => {
        seen = getMetadataContext();
        return new Promise(() => {});
      });

      const outcome = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });

      expect(parse(outcome).error).toContain("time limit");
      expect(seen?.signal.aborted).toBe(true);
    });
  });

  describe("read_table columns", () => {
    const target = {
      connectionId: "pg-1",
      database: "app",
      schema: "public",
      table: "users",
    };

    function withUsers() {
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([
        column("id", ["eq"]),
        column("name", ["eq", "like"]),
        column("notes", ["like"]),
      ]);
      harness.reader.getPage.mockResolvedValue({
        columns: [
          { name: "id", type: "integer", nativeType: "int4" },
          { name: "name", type: "text", nativeType: "text" },
          { name: "notes", type: "text", nativeType: "text" },
        ],
        rows: [
          { id: 1, name: "Ada", notes: "first" },
          { id: 2, name: "Brook", notes: null },
        ],
        totalCount: 2,
      });
      return harness;
    }

    it("returns only the named columns, in the given order, and filters and sorts on others", async () => {
      const harness = withUsers();

      const data = parse(
        await harness.tools.readTable({
          ...target,
          columns: ["notes", "id"],
          filters: [{ column: "name", operator: "like", value: "a" }],
          sort: { column: "name", direction: "desc" },
        }),
      );

      expect(data.columns).toEqual([
        { name: "notes", type: "text" },
        { name: "id", type: "int4" },
      ]);
      expect(data.rows).toEqual([
        ["first", 1],
        [null, 2],
      ]);
      const args = harness.reader.getPage.mock.calls[0];
      expect(args[6]).toEqual([
        { column: "name", operator: "like", value: "a" },
      ]);
      expect(args[7]).toEqual({ column: "name", direction: "desc" });
    });

    it("returns the value of a SQL Server sql_variant, not its snapshot", async () => {
      const harness = createHarness([connection("mssql")]);
      const variant = {
        name: "v",
        type: "sql_variant",
        nativeType: "sql_variant",
      };
      harness.reader.getColumns.mockResolvedValue([variant]);
      harness.reader.getPage.mockResolvedValue({
        columns: [variant],
        rows: [
          { v: { __rapidbSqlVariant: 1, displayValue: "1.50" } },
          { v: null },
        ],
        totalCount: 2,
      });
      const data = parse(
        await harness.tools.readTable({
          ...target,
          connectionId: "mssql-1",
          schema: "dbo",
        }),
      );
      expect(data.rows).toEqual([["1.50"], [null]]);
    });

    it("refuses an unknown name before reading, listing the table's columns", async () => {
      const harness = withUsers();

      const outcome = await harness.tools.readTable({
        ...target,
        columns: ["id", "email"],
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toBe(
        '"columns" names no such column: ["email"]. The table\'s columns are ["id","name","notes"].',
      );
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });
  });

  describe("read_table valueOffset", () => {
    const target = {
      connectionId: "pg-1",
      database: "app",
      schema: "public",
      table: "docs",
    };
    const body = Array.from({ length: 1234 }, (_, index) =>
      String.fromCharCode(97 + (index % 26)),
    ).join("");

    function withDocs(rows: Array<Record<string, unknown>>) {
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([
        column("id", ["eq"]),
        column("body", ["like"]),
        column("payload", ["like"]),
      ]);
      harness.reader.getPage.mockImplementation(
        async (
          _id: string,
          _database: string,
          _schema: string,
          _table: string,
          page: number,
          pageSize: number,
        ) => ({
          columns: ["id", "body", "payload"].map((name) => ({
            name,
            type: "text",
            nativeType: name === "id" ? "int4" : "text",
          })),
          rows: rows.slice((page - 1) * pageSize, page * pageSize),
          totalCount: rows.length,
        }),
      );
      return harness;
    }

    it("reads a whole value in parts by following end, with columns and a key filter", async () => {
      const harness = withDocs([{ id: 1, body, payload: null }]);
      let whole = "";
      const starts: number[] = [];
      let valueOffset = 0;
      for (let calls = 0; calls < 10; calls += 1) {
        const data = parse(
          await harness.tools.readTable({
            ...target,
            columns: ["body"],
            filters: [{ column: "id", operator: "eq", value: "1" }],
            valueOffset,
          }),
        );
        expect(data).toMatchObject({
          valueOffset,
          columns: [{ name: "body", type: "text" }],
          rowCount: 1,
          truncated: false,
          hasMore: false,
        });
        expect(data).not.toHaveProperty("truncationReasons");
        const [[part]] = data.rows as Array<
          [{ part: string; start: number; end: number; ended: boolean }]
        >;
        starts.push(part.start);
        whole += part.part;
        if (part.ended) break;
        valueOffset = part.end;
      }
      expect(whole).toBe(body);
      expect(starts).toEqual([0, 500, 1000]);
    });

    it("refuses a valueOffset that is not a whole number from 0 before reading", async () => {
      const harness = withDocs([{ id: 1, body, payload: null }]);
      const error =
        '"valueOffset" has to be a whole number from 0 to 9007199254740991.';

      for (const valueOffset of [-1, 1.5, 2 ** 53, Number.NaN]) {
        const outcome = await harness.tools.readTable({
          ...target,
          valueOffset,
        });
        expect(outcome.isError, String(valueOffset)).toBe(true);
        expect(parse(outcome).error).toBe(error);
      }
      expect(harness.reader.getPage).not.toHaveBeenCalled();

      const farPast = parse(
        await harness.tools.readTable({
          ...target,
          columns: ["body"],
          valueOffset: Number.MAX_SAFE_INTEGER,
        }),
      );
      expect(farPast.rows).toEqual([
        [{ part: "", start: 1234, end: 1234, totalLength: 1234, ended: true }],
      ]);
      const atEnd = parse(
        await harness.tools.readTable({
          ...target,
          columns: ["body"],
          valueOffset: 1234,
        }),
      );
      expect(atEnd.rows).toEqual(farPast.rows);
    });
  });

  describe("read_table on Redis values", () => {
    const target = {
      connectionId: "redis-1",
      database: "app",
      schema: "app",
      table: "__rapidb:all-keys",
    };
    const binary = redisStringValueOf(Buffer.from([0, 1, 0xfe, 0xff]));
    const binaryList = {
      __rapidbRedisBinaryCollection: 1,
      displayValue: '["RedisBinary(0x00ff)","text"]',
    };
    const tooLarge = {
      __rapidbRedisOversized: 1,
      displayValue: "RedisValueTooLarge(list, 1001 entries)",
    };

    function redisStringValueOf(bytes: Buffer) {
      const binaryHex = bytes.toString("hex");
      return {
        __rapidbRedisBinary: 1,
        displayValue: `RedisBinary(0x${binaryHex})`,
        binaryHex,
      };
    }

    function withKeys(
      rows: Array<Record<string, unknown>>,
      type: ConnectionConfig["type"] = "redis",
    ) {
      const harness = createHarness([
        connection(type, type === "redis" ? {} : { id: "redis-1" }),
      ]);
      harness.reader.getColumns.mockResolvedValue([
        column("key", ["eq"]),
        column("value", ["eq"]),
      ]);
      harness.reader.getPage.mockResolvedValue({
        columns: ["key", "value"].map((name) => ({
          name,
          type: "text",
          nativeType: name === "key" ? "string" : "mixed(string, list)",
        })),
        rows,
        totalCount: rows.length,
      });
      return harness;
    }

    it("returns binary values as the RedisBinary(0x…) text, with and without valueOffset", async () => {
      const rows = [
        { key: "bin", value: binary },
        { key: "list", value: binaryList },
        { key: "big", value: tooLarge },
      ];
      const plain = parse(await withKeys(rows).tools.readTable(target));
      expect(plain.rows).toEqual([
        ["bin", "RedisBinary(0x0001feff)"],
        ["list", '["RedisBinary(0x00ff)","text"]'],
        ["big", "RedisValueTooLarge(list, 1001 entries)"],
      ]);

      const parted = parse(
        await withKeys(rows).tools.readTable({
          ...target,
          columns: ["value"],
          valueOffset: 14 + 2 * 2,
        }),
      );
      expect((parted.rows as unknown[][])[0]).toEqual([
        { part: "feff)", start: 18, end: 23, totalLength: 23, ended: true },
      ]);

      const marker = parse(
        await withKeys([{ key: "big", value: tooLarge }]).tools.readTable({
          ...target,
          columns: ["value"],
          valueOffset: 500,
        }),
      );
      expect(marker.rows).toEqual([["RedisValueTooLarge(list, 1001 entries)"]]);
      expect(marker.notes).toEqual([
        expect.stringContaining("valueOffset does not apply to it"),
      ]);

      const other = parse(
        await withKeys(rows, "mongodb").tools.readTable(target),
      );
      expect((other.rows as unknown[][])[0]).toEqual(["bin", binary]);
    });
  });

  describe("response size budget", () => {
    const target = {
      connectionId: "pg-1",
      database: "app",
      schema: "public",
      table: "events",
    };
    const filler = "w".repeat(MCP_LIMITS.cellChars);

    function withWideTable(count: number) {
      const harness = createHarness([connection("pg")]);
      harness.driver.listObjects.mockResolvedValue([
        { schema: target.schema, name: target.table, type: "table" },
      ]);
      const table = Array.from({ length: count }, (_, index) => ({
        id: index + 1,
        a: filler,
        b: filler,
        c: filler,
      }));
      harness.reader.getPage.mockImplementation(
        async (
          _id: string,
          _database: string,
          _schema: string,
          _table: string,
          page: number,
          pageSize: number,
        ) => ({
          columns: ["id", "a", "b", "c"].map((name) => ({
            name,
            type: "text",
            nativeType: "text",
          })),
          rows: table.slice((page - 1) * pageSize, page * pageSize),
          totalCount: table.length,
        }),
      );
      return harness;
    }

    const ids = (data: Record<string, unknown>) =>
      (data.rows as unknown[][]).map((row) => row[0] as number);

    it("returns whole rows only, says the page was cut for size, and how to continue", async () => {
      const harness = withWideTable(200);

      const outcome = await harness.tools.readTable({
        ...target,
        page: 2,
        pageSize: 50,
        includeTotalCount: true,
      });
      const data = parse(outcome);
      const returned = data.rowCount as number;

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(returned).toBeGreaterThan(0);
      expect(returned).toBeLessThan(50);
      expect(ids(data)).toEqual(
        Array.from({ length: returned }, (_, index) => 51 + index),
      );
      for (const row of data.rows as unknown[][]) {
        expect(row).toEqual([row[0], filler, filler, filler]);
      }
      expect(data).toMatchObject({
        page: 2,
        offset: 50,
        hasMore: true,
        nextOffset: 50 + returned,
        truncated: true,
        totalCount: 200,
      });
      expect(data.truncationReasons).toEqual([
        `Cut for the response size budget of 48 KiB: ${returned} whole row(s) returned, ${50 - returned} more left out. The rest were not skipped: continue with offset ${50 + returned} (nextOffset), the same pageSize, filters and sort, not with page 3, which starts after them; this is exact only while the data is unchanged and the effective order is unique. To get whole pages, select fewer columns with "columns" or use a pageSize of at most ${returned}.`,
      ]);
    });

    it("returns every row exactly once when the agent follows nextOffset", async () => {
      const harness = withWideTable(137);
      const seen: number[] = [];
      let request: { page?: number; offset?: number } = { page: 1 };
      for (let calls = 0; calls < 20; calls += 1) {
        const data = parse(
          await harness.tools.readTable({
            ...target,
            ...request,
            pageSize: 40,
          }),
        );
        seen.push(...ids(data));
        if (data.hasMore !== true) break;
        request = { offset: data.nextOffset as number };
      }

      expect(seen).toEqual(
        Array.from({ length: 137 }, (_, index) => index + 1),
      );
      const pages = harness.reader.getPage.mock.calls.map((call) => call[4]);
      expect(pages.length).toBeGreaterThan(4);
    });

    it("warns that pages can repeat or skip rows when the order is not unique", async () => {
      const read = async (uniqueOrder: boolean, count: number) => {
        const harness = createHarness([connection("pg")]);
        harness.reader.getPage.mockResolvedValue({
          columns: [{ name: "grp", type: "integer", nativeType: "int4" }],
          rows: Array.from({ length: count }, (_, index) => ({
            grp: index % 2,
          })),
          totalCount: 0,
          uniqueOrder,
        });
        return parse(await harness.tools.readTable({ ...target, pageSize: 4 }));
      };

      const notUniqueMore = await read(false, 4);
      const notUniqueLast = await read(false, 3);
      const uniqueMore = await read(true, 4);

      expect(notUniqueMore.hasMore).toBe(true);
      expect(notUniqueMore.notes).toEqual([
        "RapiDB cannot confirm this order is unique. Following nextOffset or page numbers can repeat or skip rows unless the data is unchanged and the effective order is unique.",
      ]);
      expect(notUniqueLast.hasMore).toBe(false);
      expect(notUniqueLast).not.toHaveProperty("notes");
      expect(uniqueMore.hasMore).toBe(true);
      expect(uniqueMore).not.toHaveProperty("notes");
    });

    it("refuses a row that does not fit on its own, without a nextOffset to loop on", async () => {
      const harness = createHarness([connection("pg")]);
      const names = Array.from({ length: 120 }, (_, index) => `c${index}`);
      harness.reader.getPage.mockResolvedValue({
        columns: names.map((name) => ({
          name,
          type: "text",
          nativeType: "text",
        })),
        rows: [Object.fromEntries(names.map((name) => [name, filler]))],
        totalCount: 1,
      });

      const outcome = await harness.tools.readTable({
        ...target,
        page: 8,
        pageSize: 1,
      });
      const data = parse(outcome);

      expect(outcome.isError).toBe(true);
      expect(data).toEqual({
        error:
          'The row at offset 7 does not fit the response size budget of 48 KiB on its own. Select fewer columns with "columns", or read its long values in parts with valueOffset.',
      });
    });

    it("cuts run_query rows whole and says how to continue", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValue(
        queryResult(
          ["id", "a", "b", "c"],
          Array.from({ length: 50 }, (_, index) => [
            index,
            filler,
            filler,
            filler,
          ]),
        ),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT id, a, b, c FROM events",
      });
      const data = parse(outcome);
      const rows = data.rows as unknown[][];

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(rows.length).toBeGreaterThan(0);
      expect(rows.length).toBeLessThan(50);
      rows.forEach((row, index) => {
        expect(row).toEqual([index, filler, filler, filler]);
      });
      expect(data.truncated).toBe(true);
      expect(data.truncationReasons).toEqual([
        `Cut for the response size budget of 48 KiB: ${rows.length} whole row(s) returned, ${50 - rows.length} more left out. Select only the columns you need. Narrow the WHERE, or continue after the ${rows.length} row(s) returned with LIMIT and OFFSET and a stable, unique ORDER BY.`,
      ]);
    });

    it("returns run_query result sets until the budget runs out, and says how many were left out", async () => {
      const harness = createHarness([connection("pg")]);
      const set = (index: number) => ({
        id: `set-${index}`,
        columns: ["g", "a", "b"],
        rows: Array.from({ length: 10 }, (_, row) => ({
          __col_0: index * 100 + row,
          __col_1: "x".repeat(400),
          __col_2: "y".repeat(400),
        })),
        rowCount: 10,
      });
      const sets = Array.from({ length: 20 }, (_, index) => set(index));
      harness.driver.query.mockResolvedValue(
        queryResult(sets[0].columns, [], { ...sets[0], resultSets: sets }),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1; SELECT 2",
        maxRows: 1000,
      });
      const data = parse(outcome);
      const kept = data.resultSets as Record<string, unknown>[];

      expect(outcome.isError).toBe(false);
      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(kept.length).toBeGreaterThan(1);
      expect(kept.length).toBeLessThan(20);
      expect(kept.slice(0, -1).every((entry) => entry.rowCount === 10)).toBe(
        true,
      );
      expect(data.truncated).toBe(true);
      expect(data.truncationReasons).toContain(
        `${20 - kept.length} more result set(s) were left out after the ${kept.length} returned, to keep the response under the size budget of 48 KiB. For reads, request fewer columns or narrow the query. Do not replay writes to retrieve their output.`,
      );
    });
  });

  describe("page numbers", () => {
    const pageTarget = {
      connectionId: "pg-1",
      database: "app",
      schema: "public",
      table: "users",
    };

    it("reads the page asked for, at its exact row offset", async () => {
      const harness = createHarness([connection("pg")]);

      const outcome = await harness.tools.readTable({
        ...pageTarget,
        page: 10000000000000,
        pageSize: 1,
      });

      expect(outcome.isError).toBe(false);
      const [, , , , page, pageSize] = harness.reader.getPage.mock.calls[0];
      expect([page, pageSize]).toEqual([10000000000000, 1]);
      expect(parse(outcome)).toMatchObject({
        page: 10000000000000,
        offset: 9999999999999,
      });
    });
  });

  describe("SQLite file databases", () => {
    it("reads through a process of its own, opened read-only", async () => {
      const harness = createHarness([
        connection("sqlite", { readOnly: false }),
      ]);
      harness.connected.add("sqlite-1");

      const query = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });
      const page = await harness.tools.readTable({
        connectionId: "sqlite-1",
        database: "app",
        schema: "main",
        table: "users",
      });
      const schemas = await harness.tools.listSchemas({
        connectionId: "sqlite-1",
        database: "app",
      });

      for (const outcome of [query, page, schemas]) {
        expect(outcome.isError).toBe(false);
      }
      expect(harness.sqliteOpened).toEqual([
        expect.objectContaining({
          id: "sqlite-1",
          filePath: "/home/user/private/data.db",
          readOnly: true,
        }),
      ]);
      expect(harness.driver.connect).toHaveBeenCalledOnce();
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.manager.connectTo).not.toHaveBeenCalled();
      expect(harness.tools.sqliteSessionCount).toBe(1);
    });

    it.each([
      [
        "the connection is hidden from MCP",
        (harness: Harness) => {
          harness.connections[0].mcpAccess = "none";
          harness.events.connections.fire();
        },
      ],
    ])("closes its process when %s", async (_label, change) => {
      const harness = createHarness([connection("sqlite")]);
      await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });
      expect(harness.tools.sqliteSessionCount).toBe(1);

      change(harness);

      await vi.waitFor(() => {
        expect(harness.driver.disconnect).toHaveBeenCalledOnce();
      });
      expect(harness.tools.sqliteSessionCount).toBe(0);
    });

    it("does not return what a process read after its session was closed", async () => {
      const harness = createHarness([connection("sqlite")]);
      harness.driver.query.mockImplementation(async () => {
        harness.events.session.fire("sqlite-1");
        await new Promise((resolve) => setTimeout(resolve, 5));
        return queryResult(["secret"], [["must not leave"]]);
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT secret FROM vault",
      });

      expect(outcome.isError).toBe(true);
      expect(outcome.text).not.toContain("must not leave");
    });

    it("reports a file that cannot be opened without naming it", async () => {
      const harness = createHarness([connection("sqlite")]);
      harness.driver.connect.mockRejectedValue(
        new Error(
          '[RapiDB] SQLite failed to open "/home/user/private/data.db" in read-only mode.',
        ),
      );

      const outcome = await harness.tools.listDatabases({
        connectionId: "sqlite-1",
      });

      expect(parse(outcome)).toEqual({
        error:
          'Connection "sqlite connection" could not be opened. Check that the configured SQLite database file exists and that RapiDB can read it.',
      });
      expect(outcome.text).not.toContain("/home/user");
      expect(harness.tools.sqliteSessionCount).toBe(0);
    });
  });

  describe("shutdown", () => {
    it("reports when its calls have ended, or gives up waiting", async () => {
      const harness = createHarness([connection("pg")]);
      const client = new AbortController();
      harness.driver.query.mockImplementation(() => new Promise(() => {}));
      await harness.tools.whenIdle(1_000);

      const call = harness.tools.runQuery(
        { connectionId: "pg-1", query: "SELECT 1" },
        client.signal,
      );
      let idle = false;
      const waiting = harness.tools.whenIdle(5_000).then(() => {
        idle = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 10));
      expect(idle).toBe(false);

      client.abort();
      await call;
      await waiting;
      expect(idle).toBe(true);

      const stuck = harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });
      const startedAt = Date.now();
      await harness.tools.whenIdle(30);
      expect(Date.now() - startedAt).toBeLessThan(500);
      void stuck;
    });
  });

  describe("describe_table", () => {
    it("uses one exact lookup to distinguish a routine from a missing table", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.describeColumns.mockResolvedValue([]);
      harness.driver.listObjects.mockResolvedValue([
        { schema: "public", name: "users", type: "function" },
      ]);
      const result = await harness.tools.describeTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      });
      expect(result.text).toContain("is a function, not a table or view");
      expect(harness.driver.listObjects).toHaveBeenCalledExactlyOnceWith(
        "app",
        "public",
        { exactName: "users" },
      );
    });
    it("says why a table without columns cannot be read", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.describeColumns.mockResolvedValue([]);
      harness.driver.listObjects.mockResolvedValue([
        { schema: "public", name: "users", type: "table" },
      ]);
      Object.assign(harness.driver, {
        getUnreadableTableReason: async () => 'Open "PARENT" to see them.',
      });
      const result = await harness.tools.describeTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      });
      expect(result.isError).toBe(true);
      expect(result.text).toContain('Open \\"PARENT\\" to see them.');
    });
    it("returns structure sections and reports a failing section without failing the call", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.describeColumns.mockResolvedValue([
        {
          name: "id",
          type: "integer",
          nativeType: "integer",
          nullable: false,
          isPrimaryKey: true,
          isForeignKey: false,
        },
        {
          name: "owner_id",
          type: "integer",
          nativeType: "integer",
          nullable: true,
          isPrimaryKey: false,
          isForeignKey: true,
          defaultValue: "0",
        },
      ]);
      harness.driver.getIndexes.mockResolvedValue([
        { name: "users_pkey", columns: ["id"], unique: true, primary: true },
      ]);
      harness.driver.getConstraints.mockRejectedValue(
        new Error(`read ECONNRESET db.internal.example (password=${PASSWORD})`),
      );
      harness.driver.getForeignKeys.mockRejectedValue(
        pgError("permission denied for table pg_constraint", "42501"),
      );

      const outcome = await harness.tools.describeTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      });
      const data = parse(outcome);

      expect(outcome.isError).toBe(false);
      expect(data.columns).toEqual([
        { name: "id", type: "integer", nullable: false, primaryKey: true },
        {
          name: "owner_id",
          type: "integer",
          nullable: true,
          foreignKey: true,
          defaultValue: "0",
        },
      ]);
      expect(data.indexes).toEqual([
        { name: "users_pkey", columns: ["id"], unique: true, primary: true },
      ]);
      expect(data).not.toHaveProperty("ddl");
      expect(harness.driver.getCreateTableDDL).not.toHaveBeenCalled();
      expect(data.errors).toEqual([
        "constraints: could not be read",
        "foreignKeys: permission denied for table pg_constraint",
      ]);
      expect(outcome.text).not.toContain(PASSWORD);
      expect(outcome.text).not.toContain("db.internal");
    });
  });

  describe("Elasticsearch row tokens", () => {
    const target = {
      connectionId: "elasticsearch-1",
      database: "app",
      schema: "indices",
      table: "people",
    };
    const identityColumn = {
      ...column("_identity", []),
      nullable: false,
      isPrimaryKey: true,
      filterable: false,
      isReadOnly: true,
    };
    const columns = [
      { ...column("_id", ["eq"]), nullable: false, isPrimaryKey: true },
      identityColumn,
      { ...column("_source", ["like"]), type: "json", nativeType: "json" },
    ];
    const token = `${"p".repeat(120)}.${"s".repeat(43)}`;

    function withIndex() {
      const harness = createHarness([connection("elasticsearch")]);
      harness.reader.getColumns.mockResolvedValue(columns);
      harness.reader.getPage.mockResolvedValue({
        columns,
        rows: [1, 2].map((n) => ({
          _id: `doc-${n}`,
          _identity: token,
          _source: `{"n":${n}}`,
        })),
        totalCount: 2,
      });
      return harness;
    }

    it("leaves _identity out of the rows and columns read_table returns", async () => {
      const harness = withIndex();

      const all = parse(await harness.tools.readTable(target));
      const filtered = parse(
        await harness.tools.readTable({
          ...target,
          filters: [{ column: "_id", operator: "eq", value: "doc-1" }],
        }),
      );

      for (const data of [all, filtered]) {
        expect(data.columns).toEqual([
          { name: "_id", type: "text" },
          { name: "_source", type: "json" },
        ]);
        expect(data.rows).toEqual([
          ["doc-1", '{"n":1}'],
          ["doc-2", '{"n":2}'],
        ]);
        expect(JSON.stringify(data)).not.toContain(token);
      }
    });
  });

  describe("DynamoDB counts", () => {
    const target = {
      database: "app",
      schema: "app",
      table: "orders",
    };

    function withCount(type: ConnectionConfig["type"], cached = false) {
      const harness = createHarness([connection(type)]);
      harness.reader.getColumns.mockResolvedValue([column("pk", ["eq"])]);
      const items = Array.from({ length: 25 }, (_, index) => ({
        pk: index + 1,
      }));
      harness.reader.getPage.mockImplementation(
        async (
          _id: string,
          _database: string,
          _schema: string,
          _table: string,
          page: number,
          pageSize: number,
          _filters: unknown,
          _sort: unknown,
          { skipCount }: { skipCount: boolean },
        ) => {
          const start = (page - 1) * pageSize;
          return {
            columns: [{ name: "pk", type: "integer", nativeType: "N" }],
            rows: items.slice(start, start + pageSize),
            totalCount: skipCount ? 0 : 10,
            ...(cached && !skipCount ? { totalCountFromCache: true } : {}),
          };
        },
      );
      return harness;
    }

    it("does not end a walk at a count the driver may have kept, and says so", async () => {
      const data = parse(
        await withCount("dynamodb", true).tools.readTable({
          ...target,
          connectionId: "dynamodb-1",
          offset: 10,
          pageSize: 10,
          includeTotalCount: true,
        }),
      );

      expect(data).toMatchObject({
        rowCount: 10,
        totalCount: 10,
        hasMore: true,
        nextOffset: 20,
      });
      expect(data.notes).toEqual([
        "On DynamoDB, totalCount is a count RapiDB kept from an earlier read with the same table, filters and sort. It may miss changes made outside RapiDB. hasMore does not use it and is true for every full page.",
      ]);
    });
  });

  it.each([
    "mongodb",
  ] as const)("does not disclose fields or types from discarded rows of an unaligned %s page", async (type) => {
    const harness = createHarness([connection(type)]);
    harness.reader.getColumns.mockResolvedValue([column("id", ["eq"])]);
    harness.reader.getPage
      .mockResolvedValueOnce({
        columns: [
          column("id", ["eq"]),
          column("firstPrivate", []),
          column("added", []),
        ],
        rows: [
          { id: "a", firstPrivate: 1, added: 1 },
          { id: "b", added: "hello" },
        ],
        rowValueTypes: [
          { added: { category: "integer", nativeType: "int" } },
          { added: { category: "text", nativeType: "string" } },
        ],
        totalCount: 4,
      })
      .mockResolvedValueOnce({
        columns: [column("id", ["eq"]), column("lastPrivate", [])],
        rows: [{ id: "c" }, { id: "d", lastPrivate: 2 }],
        totalCount: 0,
      });
    const reply = await harness.tools.readTable({
      connectionId: `${type}-1`,
      database: "app",
      schema: "app",
      table: "orders",
      pageSize: 2,
      offset: 1,
    });
    expect(reply.isError).toBe(false);
    expect(parse(reply)).toMatchObject({
      columns: [{ name: "id" }, { name: "added", type: "string" }],
      rows: [
        ["b", "hello"],
        ["c", null],
      ],
    });
    expect(reply.text).not.toMatch(/firstPrivate|lastPrivate/);
  });

  it("withholds the DynamoDB cursor when maxRows clips the native page", async () => {
    const harness = createHarness([connection("dynamodb")]);
    const lastEvaluatedKey = { pk: { S: "b" } };
    harness.driver.query.mockResolvedValue({
      ...queryResult(["pk"], [["a"], ["b"]]),
      responseMetadata: [{ LastEvaluatedKey: lastEvaluatedKey, Count: 2 }],
    });
    const input = {
      connectionId: "dynamodb-1",
      query: '{"TableName":"orders","Limit":2}',
    };

    const clipped = parse(
      await harness.tools.runQuery({ ...input, maxRows: 1 }),
    );
    expect(clipped).toMatchObject({
      rows: [["a"]],
      responseMetadata: [{ request: 1, count: 2 }],
      notes: [expect.stringContaining("reissue the same native page")],
    });
    expect(clipped.responseMetadata).toEqual([{ request: 1, count: 2 }]);
    expect(JSON.stringify(clipped)).not.toContain("as ExclusiveStartKey");
    expect(clipped.notes).toEqual([
      expect.stringContaining(
        "smaller Limit (at most maxRows) or a narrower projection",
      ),
    ]);

    const whole = parse(await harness.tools.runQuery({ ...input, maxRows: 2 }));
    expect(whole).toMatchObject({
      rows: [["a"], ["b"]],
      responseMetadata: [{ request: 1, lastEvaluatedKey, count: 2 }],
      notes: [expect.stringContaining("as ExclusiveStartKey")],
    });
  });

  it("passes on an Elasticsearch point in time so that a client can page with it", async () => {
    const harness = createHarness([connection("elasticsearch")]);
    harness.driver.query.mockResolvedValue({
      ...queryResult(["_id"], [["a"]]),
      responseMetadata: [{ request: 1, hits: { total: 1 }, pit_id: "pit-1" }],
    });
    const reply = parse(
      await harness.tools.runQuery({
        connectionId: "elasticsearch-1",
        query: 'POST /_search\n{"pit":{"id":"pit-0"}}',
      }),
    );
    expect(reply.responseMetadata).toEqual([
      expect.objectContaining({ request: 1, pitId: "pit-1" }),
    ]);
  });

  it("returns Elasticsearch sort values as the array search_after takes back", async () => {
    const harness = createHarness([connection("elasticsearch")]);
    const sortMeta = { category: null, nativeType: "search_after" };
    harness.driver.query.mockResolvedValue({
      ...queryResult(
        ["_id", "_seq_no", "_source", "sort", "doc"],
        [
          ["a", 7, '{"v":1}', '["9007199254740993",1.5,"x",null]', "[1]"],
          ["b", "9007199254740993", "{}", '[-0.0,"y"]', "[2]"],
        ],
      ),
      columnMeta: [
        { category: null },
        { category: null },
        { category: null },
        sortMeta,
        { category: null },
      ],
    });
    const reply = parse(
      await harness.tools.runQuery({
        connectionId: "elasticsearch-1",
        query: 'POST /_search\n{"sort":["v"],"seq_no_primary_term":true}',
      }),
    );
    expect(reply.rows).toEqual([
      ["a", 7, '{"v":1}', ["9007199254740993", 1.5, "x", null], "[1]"],
      ["b", "9007199254740993", "{}", '[-0.0,"y"]', "[2]"],
    ]);
  });
});
