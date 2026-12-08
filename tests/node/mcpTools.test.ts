import { DynamoDBServiceException } from "@aws-sdk/client-dynamodb";
import { errors as elasticErrors } from "@elastic/elasticsearch";
import { Int32, MongoOperationTimeoutError, MongoServerError } from "mongodb";
import { DatabaseError } from "pg";
import { ErrorReply } from "redis";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionLoss } from "../../src/extension/connectionManager";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { getMetadataContext } from "../../src/extension/dbDrivers/metadataCancellation";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import {
  isQueryNotSent,
  markQueryNotSent,
} from "../../src/extension/dbDrivers/queryErrorOutcome";
import { withReportedQueryError } from "../../src/extension/dbDrivers/queryOutcomeMarks";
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
} from "../../src/extension/dbDrivers/types";
import {
  describeDatabaseReportedError,
  MCP_GENERIC_ERROR_MESSAGE,
} from "../../src/extension/mcp/mcpErrors";
import {
  MCP_LIMITS,
  type McpLimits,
  maxReadOffset,
} from "../../src/extension/mcp/mcpLimits";
import { ENVELOPE_RESERVE_BYTES } from "../../src/extension/mcp/mcpResultShaping";
import {
  type McpConnectionManager,
  type McpFilterInput,
  type McpListInput,
  type McpReadTableInput,
  type McpToolOutcome,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import {
  buildWhere,
  validateFilterExpressions,
} from "../../src/extension/table/filterSql";
import { TableReadService } from "../../src/extension/table/tableReadService";
import { ConnectionLossError } from "../../src/extension/utils/connectionLoss";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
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
  const manager: Harness["manager"] = {
    getConnections: () => connections,
    isConnectionExposedToMcp: (config) =>
      config?.mcpAccess === "readOnly" && source.value === "user",
    onDidChangeConnections: events.connections.event,
    onDidChangeConnectionSession: events.session.event,
    registerConnectionReleaseParticipant: (participant) => {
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
  };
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

function mysqlError(
  message: string,
  errno: number,
  sqlState: string,
  code: string,
  fatal = false,
): Error {
  return Object.assign(new Error(message), {
    errno,
    sqlState,
    code,
    ...(fatal ? { fatal } : {}),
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

    it("starts a page cut by the budget at the offset asked for and continues right after its last object", async () => {
      const all = tableNames(25);
      const harness = withObjects(all, { responseBytes: fitting(10) });

      const page = await listObjects(harness, { offset: 3 });

      expect(namesOf(page)).toEqual(all.slice(3, 13));
      expect(page).toMatchObject({ offset: 3, hasMore: true, nextOffset: 13 });
      expect((page.truncationReasons as string[])[0]).toContain(
        "12 more objects were left out",
      );
    });

    it("answers the last page and an offset past the end without nextOffset", async () => {
      const all = tableNames(25);
      const harness = withObjects(all, { responseBytes: fitting(10) });

      const last = await listObjects(harness, { offset: 20 });
      const past = await listObjects(harness, { offset: 25 });
      const farPast = await listObjects(harness, { offset: 1000 });

      expect(namesOf(last)).toEqual(all.slice(20));
      expect(last).toMatchObject({
        totalCount: 25,
        hasMore: false,
        truncated: false,
      });
      expect(last).not.toHaveProperty("nextOffset");
      for (const data of [past, farPast]) {
        expect(data.objects).toEqual([]);
        expect(data).toMatchObject({
          totalCount: 25,
          hasMore: false,
          truncated: false,
        });
        expect(data).not.toHaveProperty("nextOffset");
      }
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

    it("ignores case outside ASCII too, and matches %, _ and * as literal characters", async () => {
      const harness = withObjects([
        "Заказы_2024",
        "Straße",
        "ÄRGER",
        "οδός",
        "a%b",
        "a_b",
        "axb",
        "star*",
      ]);
      const find = async (nameContains: string) =>
        namesOf(await listObjects(harness, { nameContains }));

      expect(await find("заказы")).toEqual(["Заказы_2024"]);
      expect(await find("STRASSE")).toEqual(["Straße"]);
      expect(await find("ärger")).toEqual(["ÄRGER"]);
      expect(await find("ΟΔΌΣ")).toEqual(["οδός"]);
      expect(await find("%")).toEqual(["a%b"]);
      expect(await find("a_b")).toEqual(["a_b"]);
      expect(await find("*")).toEqual(["star*"]);
    });

    it("folds case one code point at a time, without folding accents", async () => {
      const harness = withObjects([
        "ΟΔΟΣ_old",
        "οδός",
        "İZMIR_orders",
        "ä_x",
        "plain_a",
      ]);
      const find = async (nameContains: string) =>
        namesOf(await listObjects(harness, { nameContains }));

      expect(await find("Σ")).toEqual(["ΟΔΟΣ_old", "οδός"]);
      expect(await find("ς")).toEqual(["ΟΔΟΣ_old", "οδός"]);
      expect(await find("izmir")).toEqual(["İZMIR_orders"]);
      expect(await find("İzmir")).toEqual(["İZMIR_orders"]);
      expect(await find("a")).toEqual(["plain_a"]);
      expect(await find("ä")).toEqual(["ä_x"]);
    });

    it("lists the Redis keyspace tables first, in the driver's order, before any prefix", async () => {
      const harness = createHarness([connection("redis")]);
      harness.driver.listObjects.mockResolvedValue(
        [
          "Users",
          "__rapidb:empty-prefix",
          "orders",
          "__rapidb:unprefixed-keys",
          "ACME",
          "__rapidb:all-keys",
        ].map((name) => ({ schema: "", name, type: "table" })),
      );
      const pg = withObjects(["Users", "__rapidb:all-keys"]);

      expect(
        namesOf(await listObjects(harness, { connectionId: "redis-1" })),
      ).toEqual([
        "__rapidb:all-keys",
        "__rapidb:unprefixed-keys",
        "__rapidb:empty-prefix",
        "ACME",
        "Users",
        "orders",
      ]);
      expect(namesOf(await listObjects(pg))).toEqual([
        "Users",
        "__rapidb:all-keys",
      ]);
    });

    it("sorts by type, then name, whatever order the driver returned", async () => {
      const objects = [
        { schema: "public", name: "b", type: "view" },
        { schema: "public", name: "a", type: "function" },
        { schema: "public", name: "c", type: "table" },
        { schema: "public", name: "a", type: "procedure" },
        { schema: "public", name: "a", type: "table" },
        { schema: "public", name: "B", type: "table" },
      ];
      const harness = createHarness([connection("pg")]);
      harness.driver.listObjects.mockResolvedValueOnce(objects);
      harness.driver.listObjects.mockResolvedValueOnce([...objects].reverse());

      const first = await listObjects(harness);
      const second = await listObjects(harness);

      const expected = [
        { name: "B", type: "table" },
        { name: "a", type: "table" },
        { name: "c", type: "table" },
        { name: "b", type: "view" },
        { name: "a", type: "function" },
        { name: "a", type: "procedure" },
      ];
      expect(first.objects).toEqual(expected);
      expect(second.objects).toEqual(expected);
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

    it("refuses an empty or long nameContains and a bad offset before connecting", async () => {
      const harness = createHarness([connection("pg")]);
      const refusal = async (input: McpListInput) => {
        const outcomes = [
          await harness.tools.listDatabases({ connectionId: "pg-1", ...input }),
          await harness.tools.listSchemas({
            connectionId: "pg-1",
            database: "app",
            ...input,
          }),
          await harness.tools.listObjects({ ...schemaTarget, ...input }),
        ];
        const errors = outcomes.map((outcome) => {
          expect(outcome.isError).toBe(true);
          return parse(outcome).error;
        });
        expect(new Set(errors).size).toBe(1);
        return errors[0];
      };
      const nameError =
        '"nameContains" has to be a text of 1 to 256 UTF-16 code units (an emoji is two).';
      const offsetError =
        '"offset" has to be a whole number from 0 to 9007199254740991.';

      expect(await refusal({ nameContains: "" })).toBe(nameError);
      expect(await refusal({ nameContains: "x".repeat(257) })).toBe(nameError);
      expect(await refusal({ offset: -1 })).toBe(offsetError);
      expect(await refusal({ offset: 1.5 })).toBe(offsetError);
      expect(await refusal({ offset: 2 ** 53 })).toBe(offsetError);
      expect(harness.manager.getDriverForQuery).not.toHaveBeenCalled();
      expect(harness.manager.connectTo).not.toHaveBeenCalled();

      const longest = await harness.tools.listObjects({
        ...schemaTarget,
        nameContains: "x".repeat(256),
      });
      expect(longest.isError).toBe(false);
    });

    it("refuses an entry that does not fit on its own and says how to step past it", async () => {
      const harness = withObjects(
        ["a_small", `b_${"x".repeat(200)}`, "c_after"],
        {
          responseBytes: ENVELOPE_RESERVE_BYTES + 100,
        },
      );

      const first = await listObjects(harness);
      const stuck = await harness.tools.listObjects({
        ...schemaTarget,
        offset: 1,
      });
      const next = await listObjects(harness, { offset: 2 });

      expect(namesOf(first)).toEqual(["a_small"]);
      expect(first.nextOffset).toBe(1);
      expect(stuck.isError).toBe(true);
      expect(parse(stuck)).toEqual({
        error:
          "The entry at offset 1 does not fit the response size budget of 4196 bytes on its own. Continue with offset 2 and the same nameContains and type to skip it.",
      });
      expect(namesOf(next)).toEqual(["c_after"]);
    });

    it("says on every page that Redis listed the prefixes of only its first scanned keys", async () => {
      const harness = createHarness([connection("redis")], {
        responseBytes: ENVELOPE_RESERVE_BYTES + 75,
      });
      harness.driver.listObjects.mockResolvedValue(
        Object.assign(
          ["user", "users_archive", "session"].map((name) => ({
            schema: "",
            name,
            type: "table",
          })),
          { truncated: true },
        ),
      );
      const reason =
        "The Redis driver lists the key prefixes of only the first 5,000 keys it scans, and this database has more keys: prefixes of the others can be missing, and totalCount, nameContains, type and offset cover only the objects it returned. If the Redis ACL allows it, find other keys with run_query and SCAN <cursor> MATCH <pattern> COUNT <n>.";

      const first = await listObjects(harness, { connectionId: "redis-1" });
      const last = await listObjects(harness, {
        connectionId: "redis-1",
        offset: 2,
      });
      const filtered = await listObjects(harness, {
        connectionId: "redis-1",
        nameContains: "USER",
      });

      expect(first.truncationReasons).toEqual([
        reason,
        expect.stringContaining("continue with offset 2"),
      ]);
      expect(last).toMatchObject({
        hasMore: false,
        truncated: true,
        truncationReasons: [reason],
      });
      expect(namesOf(filtered)).toEqual(["user", "users_archive"]);
      expect(filtered.truncationReasons).toEqual([reason]);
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
        "list_schemas",
        (tools, id) => tools.listSchemas({ connectionId: id, database: "app" }),
      ],
      [
        "list_objects",
        (tools, id) =>
          tools.listObjects({
            connectionId: id,
            database: "app",
            schema: "public",
          }),
      ],
      [
        "describe_table",
        (tools, id) => tools.describeTable({ connectionId: id, ...target }),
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
      "GET greeting\npfcount visitors",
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
          "SELECT 1; DROP TABLE users",
          "SELECT nextval('users_id_seq')",
        ],
      },
      {
        type: "mysql",
        read: "SELECT id FROM users",
        writes: [
          "UPDATE users SET name = 'x'",
          "SELECT 1 /*!50000 , SLEEP(1) */",
          "SELECT id FROM users INTO OUTFILE '/tmp/users'",
        ],
      },
      {
        type: "sqlite",
        read: "SELECT id FROM users",
        writes: [
          "DROP TABLE users",
          "PRAGMA query_only = OFF",
          "ATTACH DATABASE 'other.db' AS other",
        ],
      },
      {
        type: "mssql",
        read: "SELECT 1",
        writes: ["SELECT 1; SELECT 2", "SELECT 1 INTO new_table"],
      },
      {
        type: "oracle",
        read: "SELECT 1 FROM dual",
        writes: [
          "SELECT 1 FROM dual; SELECT 2 FROM dual",
          "SELECT * FROM users FOR UPDATE",
        ],
      },
      {
        type: "mongodb",
        read: "db.users.find({})",
        writes: ["db.users.deleteMany({})", "db.users.insertOne({ a: 1 })"],
      },
      {
        type: "redis",
        read: "GET user:1",
        writes: ["SET user:1 x", "FLUSHALL", "GET user:1\nDEL user:1"],
      },
      {
        type: "elasticsearch",
        read: "GET /_cat/indices",
        writes: ["DELETE /users", 'PUT /users/_doc/1\n{"a":1}'],
      },
      {
        type: "dynamodb",
        read: '{"TableName":"users"}',
        writes: ['{"TableName":"users","Item":{"id":{"S":"1"}}}'],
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
      "oracle",
    ] as const)("%s keeps run_query available even when the app connection is read-only", async (type) => {
      for (const readOnly of [false, true]) {
        const harness = createHarness([connection(type, { readOnly })]);

        const outcome = await harness.tools.runQuery({
          connectionId: `${type}-1`,
          query: type === "oracle" ? "SELECT 1 FROM dual" : "SELECT 1",
        });

        expect(outcome.isError).toBe(false);
        expect(lastQueryCall(harness).options.readOnly).toBe(true);
      }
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
        "list_databases",
        (tools, id) => tools.listDatabases({ connectionId: id }),
      ],
      [
        "list_schemas",
        (tools, id) => tools.listSchemas({ connectionId: id, database: "app" }),
      ],
      [
        "list_objects",
        (tools, id) =>
          tools.listObjects({
            connectionId: id,
            database: "app",
            schema: "main",
          }),
      ],
      [
        "describe_table",
        (tools, id) => tools.describeTable({ connectionId: id, ...target }),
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

    it("does not ask again while its own SQLite process is open", async () => {
      let reason: string | undefined;
      const policy = vi.fn(() => reason);
      const harness = createHarness([connection("sqlite")], {}, policy);
      await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });
      expect(policy).toHaveBeenCalledOnce();
      reason = "a dialog would be shown";

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(false);
      expect(policy).toHaveBeenCalledOnce();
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

    it("does not consult the policy for a connection MCP cannot see", async () => {
      const harness = createHarness(
        [connection("sqlite", { mcpAccess: "none" })],
        {},
        needsUser,
      );

      await harness.tools.listDatabases({ connectionId: "sqlite-1" });

      expect(needsUser).not.toHaveBeenCalled();
    });
  });

  describe("in-memory SQLite", () => {
    it.each([
      ":memory:",
      " :memory: ",
      "",
      undefined,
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

    it("keeps schema tools and read_table available", async () => {
      const harness = createHarness([
        connection("sqlite", { filePath: ":memory:" }),
      ]);
      const target = {
        connectionId: "sqlite-1",
        database: "app",
        schema: "main",
      };

      for (const outcome of [
        await harness.tools.listDatabases({ connectionId: "sqlite-1" }),
        await harness.tools.listSchemas({
          connectionId: "sqlite-1",
          database: "app",
        }),
        await harness.tools.listObjects(target),
        await harness.tools.describeTable({ ...target, table: "users" }),
        await harness.tools.readTable({ ...target, table: "users" }),
      ]) {
        expect(parse(outcome)).not.toHaveProperty("error");
        expect(outcome.isError).toBe(false);
      }
      expect(harness.reader.getPage).toHaveBeenCalledOnce();
    });

    it("still runs queries on a SQLite file, including one named like the marker", async () => {
      for (const filePath of [
        "/home/user/private/data.db",
        "/tmp/:memory:",
        "memory",
      ]) {
        const harness = createHarness([connection("sqlite", { filePath })]);

        const outcome = await harness.tools.runQuery({
          connectionId: "sqlite-1",
          query: "SELECT 1",
        });

        expect(outcome.isError, filePath).toBe(false);
        expect(harness.driver.query).toHaveBeenCalledOnce();
      }
    });

    it("does not apply to other engines that happen to carry the path", async () => {
      const harness = createHarness([
        connection("pg", { filePath: ":memory:" }),
      ]);

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(outcome.isError).toBe(false);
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

    it.each([
      ["pg", "SELECT x FROM t"],
      ["mysql", "SELECT x FROM t"],
      ["sqlite", "SELECT x FROM t"],
      ["mssql", "SELECT x FROM t"],
      ["oracle", "SELECT x FROM t"],
      ["mongodb", "db.t.find({})"],
      ["elasticsearch", "GET /t/_search"],
    ] as const)("%s: run_query keeps the sign of a -0 cell, also inside a JSON value", async (type, query) => {
      const harness = createHarness([connection(type)]);
      harness.driver.query.mockResolvedValue(
        queryResult(["x", "doc"], [[-0, { v: -0 }]]),
      );
      const outcome = await harness.tools.runQuery({
        connectionId: `${type}-1`,
        query,
      });
      expect(outcome.isError, outcome.text).toBe(false);
      const rows = parse(outcome).rows as unknown[][];
      expect(Object.is(rows[0][0], -0)).toBe(true);
      expect(rows[0][1]).toBe('{"v":-0.0}');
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
      "oracle",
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
      ["mssql", "SQL Server", "SELECT 1\nGO\nSELECT ';' AS s;\nSELECT 3;", 3],
      ["oracle", "Oracle", "SELECT 1 FROM dual; SELECT 2 FROM dual", 2],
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

    it("keeps the write pointer for a SQL Server or Oracle script that does not only select", async () => {
      const harness = createHarness([connection("mssql")]);
      harness.manager.isConnectionWritableByMcp = vi.fn(() => true);

      const outcome = await harness.tools.runQuery({
        connectionId: "mssql-1",
        query: "SELECT 1; DELETE FROM t",
      });

      expect(parse(outcome).error).toContain("use execute_write for writes");
    });

    it("asks the MongoDB driver for as many rows as the call's limit, and no other driver", async () => {
      const mongo = createHarness([connection("mongodb")]);
      const run = (maxRows?: number) =>
        mongo.tools.runQuery({
          connectionId: "mongodb-1",
          query: "db.users.find({})",
          ...(maxRows === undefined ? {} : { maxRows }),
        });

      await run(1000);
      expect(lastQueryCall(mongo).options.sampleRows).toBe(1000);
      await run();
      expect(lastQueryCall(mongo).options.sampleRows).toBe(
        MCP_LIMITS.defaultRows,
      );
      await run(5000);
      expect(lastQueryCall(mongo).options.sampleRows).toBe(MCP_LIMITS.maxRows);

      for (const [type, query] of [
        ["pg", "SELECT 1"],
        ["redis", "GET key"],
        ["sqlite", "SELECT 1"],
      ] as const) {
        const other = createHarness([connection(type)]);
        await other.tools.runQuery({ connectionId: `${type}-1`, query });
        expect(lastQueryCall(other).options).not.toHaveProperty("sampleRows");
      }
    });

    it("names the driver's own limit, not the row limit, when the row limit was not reached", async () => {
      const mongo = createHarness([connection("mongodb")]);
      mongo.driver.query.mockResolvedValue(
        queryResult(
          ["_id"],
          Array.from({ length: 100 }, (_, index) => [index]),
          { truncated: true },
        ),
      );
      const run = (maxRows?: number) =>
        mongo.tools
          .runQuery({
            connectionId: "mongodb-1",
            query: "db.users.find({})",
            ...(maxRows === undefined ? {} : { maxRows }),
          })
          .then(parse);

      const wide = await run(1000);
      expect(wide.rowCount).toBe(100);
      expect(wide.truncated).toBe(true);
      expect(wide.truncationReasons).toEqual([
        "The database driver returned only part of the result, at a limit of its own.",
      ]);
      expect((await run()).truncationReasons).toEqual([
        expect.stringContaining(`row limit of ${MCP_LIMITS.defaultRows}`),
      ]);
      expect((await run(40)).truncationReasons).toEqual([
        expect.stringContaining("row limit of 40"),
      ]);

      const small = createHarness([connection("redis")]);
      small.driver.query.mockResolvedValue(
        queryResult(["value"], [["a"], ["b"]], { truncated: false }),
      );
      const whole = parse(
        await small.tools.runQuery({
          connectionId: "redis-1",
          query: "LRANGE list 0 -1",
        }),
      );
      expect(whole.truncated).toBe(false);
      expect(whole).not.toHaveProperty("truncationReasons");

      const redis = createHarness([connection("redis")]);
      redis.driver.query.mockResolvedValue(
        queryResult(["value"], [["a"], ["b"]], { truncated: true }),
      );
      expect(
        parse(
          await redis.tools.runQuery({
            connectionId: "redis-1",
            query: "LRANGE list 0 -1",
          }),
        ).truncationReasons,
      ).toEqual([
        "The database driver returned only part of the result, at a limit of its own.",
      ]);
      redis.driver.query.mockResolvedValue(
        queryResult(["value"], [["a"]], {
          truncated: true,
          truncatedBySize: true,
        }),
      );
      expect(
        parse(
          await redis.tools.runQuery({
            connectionId: "redis-1",
            query: "LRANGE list 0 -1",
          }),
        ).truncationReasons,
      ).toEqual(["The database driver cut the result at its own size limit."]);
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

      it("withholds the cursor when the response size budget leaves out keys", async () => {
        const keys = Array.from(
          { length: 40 },
          (_, index) => `k${index}:${"y".repeat(400)}`,
        );
        const data = await runRedis(
          [["SCAN 0 COUNT 1000", ["42", keys]]],
          { maxRows: 1000 },
          { responseBytes: 4096 + 6000 },
        );

        expect((data.rows as unknown[]).length).toBeGreaterThan(0);
        expect((data.rows as unknown[]).length).toBeLessThan(40);
        expect(data).not.toHaveProperty("responseMetadata");
        expect(String(data.notes)).toContain("its cursor is withheld");
        expect(JSON.stringify(data)).not.toContain('"42"');
      });

      it("cuts a key name only when the whole page would not fit otherwise, says which rows, and keeps the cursor", async () => {
        const huge = `big:${"z".repeat(8000)}`;
        const data = await runRedis(
          [["SCAN 7 MATCH * COUNT 10", ["9", ["a", huge, "b"]]]],
          {},
          { responseBytes: 4096 + 6000 },
        );

        const rows = data.rows as string[][];
        expect(rows).toHaveLength(3);
        expect(rows[0]).toEqual(["a"]);
        expect(rows[1][0]).toMatch(
          /^big:z+…\[truncated: 8004 UTF-16 code units in total\]$/,
        );
        expect(rows[2]).toEqual(["b"]);
        expect(data.responseMetadata).toEqual([{ cursor: "9" }]);
        expect(data.notes).toEqual([
          "Continue with the same SCAN and cursor 9 (responseMetadata cursor) in place of the one sent; cursor 0 means the scan is complete.",
          'The name in row 2 (counting from 1) was cut to fit this response. To read it whole, use read_table with table set to a narrower prefix (the start shown up to one of its ":", or __rapidb:all-keys), columns ["key"], a like filter on key with a part of the start shown, and valueOffset. A narrower MATCH pattern returns fewer names at a time, but a name too long for one cell stays cut there.',
        ]);
      });

      it("points past COUNT when Redis returned a compact collection whole", async () => {
        const fields = Array.from({ length: 6 }, (_, index) => [
          `f${index}`,
          "v",
        ]).flat();
        const compact = await runRedis([["HSCAN h 0 COUNT 2", ["0", fields]]], {
          maxRows: 2,
        });
        expect(compact).not.toHaveProperty("responseMetadata");
        expect(compact.notes).toEqual([
          expect.stringMatching(
            /^Not every element of this HSCAN page is returned .* Redis returned the whole collection in this page \(6 elements for COUNT 2\): it ignores COUNT for small hashes, sets and sorted sets, so a smaller COUNT does not help\. Split the elements with narrower MATCH patterns that together cover them all \(such as HSCAN <key> 0 MATCH a\*\), or use a higher maxRows\.$/,
          ),
        ]);

        const last = await runRedis([["HSCAN h 7 COUNT 2", ["0", fields]]], {
          maxRows: 2,
        });
        expect(last.notes).toEqual([
          expect.stringContaining("a smaller COUNT, or a higher maxRows."),
        ]);
      });

      it("returns SSCAN, HSCAN and ZSCAN elements in columns of their own", async () => {
        expect(
          await runRedis([
            ["SSCAN s 0", ["0", ["alpha", "RedisBinary(0xff00)"]]],
          ]),
        ).toMatchObject({
          columns: ["member"],
          rows: [["alpha"], ["RedisBinary(0xff00)"]],
          responseMetadata: [{ cursor: "0" }],
        });
        expect(
          await runRedis([
            ["HSCAN h 3 COUNT 2", ["12", ["first", "Ada", "last", "Byron"]]],
          ]),
        ).toMatchObject({
          columns: ["field", "value"],
          rows: [
            ["first", "Ada"],
            ["last", "Byron"],
          ],
          responseMetadata: [{ cursor: "12" }],
        });
        expect(
          await runRedis([["HSCAN h 0 NOVALUES", ["0", ["first", "last"]]]]),
        ).toMatchObject({ columns: ["field"], rows: [["first"], ["last"]] });
        expect(
          await runRedis([
            ["ZSCAN z 0", ["0", ["one", "1", "half", "0.5", "top", "inf"]]],
          ]),
        ).toMatchObject({
          columns: ["member", "score"],
          rows: [
            ["one", 1],
            ["half", 0.5],
            ["top", "+inf"],
          ],
        });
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

      it("gives each statement of a script its own set, and a SCAN's cursor by statement", async () => {
        const data = await runRedis([
          ["GET a", "1"],
          ["SCAN 0 COUNT 5", ["17", ["k1", "k2"]]],
        ]);

        expect(data.resultSets).toEqual([
          { columns: ["result"], rows: [["1"]], rowCount: 1, truncated: false },
          {
            columns: ["key"],
            rows: [["k1"], ["k2"]],
            rowCount: 2,
            truncated: false,
          },
        ]);
        expect(data.responseMetadata).toEqual([{ statement: 2, cursor: "17" }]);
        expect(data.notes).toEqual([
          "Each statement of the script has a result set of its own, in order.",
          "Statement 2: continue with the same SCAN and cursor 17 (responseMetadata cursor) in place of the one sent; cursor 0 means the scan is complete.",
        ]);
      });

      it("keeps the notes of 500 SCANs within the response limit, with their rows", async () => {
        const statements = Array.from(
          { length: 500 },
          (_, n): [string, unknown] => [
            `SCAN ${n} COUNT 1`,
            [String(100_000 + n), [`k${n}`]],
          ],
        );
        const harness = createHarness([connection("redis")]);
        harness.driver.query.mockResolvedValue(redisReplies(statements));
        const outcome = await harness.tools.runQuery({
          connectionId: "redis-1",
          query: statements.map(([command]) => command).join("\n"),
        });
        expect(outcome.isError, outcome.text.slice(0, 300)).toBe(false);
        expect(Buffer.byteLength(outcome.text)).toBeLessThanOrEqual(
          MCP_LIMITS.responseBytes,
        );
        const data = parse(outcome);
        const sets = data.resultSets as Array<{ rows: unknown[][] }>;
        expect(sets.length).toBeGreaterThan(0);
        expect(sets[0].rows).toEqual([["k0"]]);
        const notes = data.notes as string[];
        expect(notes[1]).toBe(
          "Statement 1: continue with the same SCAN and cursor 100000 (responseMetadata cursor) in place of the one sent; cursor 0 means the scan is complete.",
        );
        expect(notes.at(-1)).toMatch(
          /^\d+ more notes were left out to keep the response under the size limit of 48 KiB\.$/,
        );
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

    it("advises valueOffset on read_table on every engine, and the engine's own way in queries where there is one", async () => {
      const engines = [
        connection("pg"),
        connection("mysql"),
        connection("sqlite"),
        connection("sqlite", { filePath: ":memory:" }),
        connection("mssql"),
        connection("oracle"),
        connection("mongodb"),
        connection("redis"),
        connection("elasticsearch"),
        connection("dynamodb"),
      ];
      const long = "b".repeat(MCP_LIMITS.cellChars + 1);
      const readTableAdvice = async (config: ConnectionConfig) => {
        const harness = createHarness([config]);
        harness.reader.getPage.mockResolvedValue({
          columns: [{ name: "body", type: "text", nativeType: "text" }],
          rows: [{ body: long }],
          totalCount: 1,
        });
        const data = parse(
          await harness.tools.readTable({
            connectionId: config.id,
            database: "app",
            schema: "public",
            table: "users",
          }),
        );
        return (data.truncationReasons as string[]).join(" ");
      };
      const reads: Partial<Record<ConnectionConfig["type"], string>> = {
        pg: "SELECT body FROM users",
        mysql: "SELECT body FROM users",
        sqlite: "SELECT body FROM users",
        mongodb: "db.users.find({})",
        redis: "GET user:1",
        elasticsearch: "GET /users/_search",
        dynamodb: '{"TableName": "users", "Key": {"id": {"S": "1"}}}',
      };
      const queryAdvice = async (config: ConnectionConfig) => {
        const harness = createHarness([config]);
        harness.driver.query.mockResolvedValue(queryResult(["body"], [[long]]));
        const data = parse(
          await harness.tools.runQuery({
            connectionId: config.id,
            query: reads[config.type] ?? "",
          }),
        );
        return ((data.truncationReasons as string[] | undefined) ?? []).join(
          " ",
        );
      };
      const viaReadTable =
        'Read the rest of a value with the same request and valueOffset 500, then valueOffset set to the "end" of each part until "ended" is true; best with that one column in "columns" and a filter that matches one row.';
      const storedValue =
        "Read a value stored in a table in parts with read_table and valueOffset";

      for (const config of engines) {
        const label = `${config.type} ${config.filePath}`;
        const tableText = await readTableAdvice(config);
        expect(tableText, label).toContain(viaReadTable);
        expect(tableText, label).not.toContain("cannot read the rest");
        expect(tableText, label).not.toContain("run_query");
        if (reads[config.type] && config.filePath !== ":memory:") {
          expect(await queryAdvice(config), label).toContain(storedValue);
        }
      }
      for (const type of ["pg", "mysql", "sqlite"] as const) {
        expect(await queryAdvice(connection(type))).toContain(
          `${storedValue}, or select it in parts with SUBSTRING.`,
        );
      }
      expect(await queryAdvice(connection("mongodb"))).toContain(
        `${storedValue}, or a string field with $substrCP in an aggregate $project, for example db.<collection>.aggregate([{ "$project": { "part": { "$substrCP": ["$<field>", 0, 500] } } }]). $substrCP counts code points, but the cut counts UTF-16 units, in which an emoji or another character outside the Basic Multilingual Plane counts as two: in text with such characters, offset 500 lies past the cut. A part of at most 250 code points is never cut. An object or array is not a string: project the fields inside it.`,
      );
      expect(await queryAdvice(connection("redis"))).toContain(
        `${storedValue} (table __rapidb:all-keys, eq on key) when read_table returns it: a string up to 4 MiB, a hash, set, sorted set or list of up to 1,000 entries and 256 KiB (paged reads also need MEMORY USAGE at most 1 MiB; quicklists instead use a 384 KiB pre-check and a bounded script with EVAL_RO, or EVAL if EVAL_RO is unavailable or denied). For any other value, and always for a stream or a module value, read_table returns a RedisValueTooLarge or RedisValueUnavailable marker. Where the Redis ACL permits, try the bounded reads below; module values have no generic windowed read. A RedisValueNotLoaded marker means that page's read budget ran out: retry that row alone (eq on its key) or with a smaller pageSize. A string key with GETRANGE <key> <start> <end>: the offsets count bytes and the end is included, so on ASCII text the next part is GETRANGE <key> 500 999; a range that splits a character of several bytes comes back as binary (RedisBinary(0x…)). A list with LRANGE <key> <start> <stop>, a hash, set or sorted set with HSCAN, SSCAN or ZSCAN and COUNT, a stream with XRANGE <key> <start> <end> COUNT <n>.`,
      );
      for (const config of [
        connection("elasticsearch"),
        connection("dynamodb"),
      ]) {
        const text = await queryAdvice(config);
        expect(text).toContain(
          `${storedValue}; a value the statement computes cannot be read past the cut through MCP.`,
        );
        expect(text).not.toContain("SUBSTRING");
      }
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
      expect(args.slice(0, 9)).toEqual([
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
        true,
      ]);
      expect(args[9]).toBeInstanceOf(AbortSignal);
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

    it("names the RapiDB category, not the native type, when a filter is refused", async () => {
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([
        {
          ...column("code", ["eq", "neq"]),
          type: "int4",
          nativeType: "int4",
          category: "integer",
        },
      ]);

      const outcome = await harness.tools.readTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
        filters: [{ column: "code", operator: "like", value: "1" }],
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toEqual({
        error:
          "[RapiDB Filter] Column code (integer) does not support like. Allowed operators: eq, neq.",
      });
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("says what like and eq match only when a filter is refused for its operator, within the error text limit", async () => {
      const hint =
        " like matches the value as literal text anywhere in the column (no wildcards); eq and in match whole values where the column allows them.";
      const longName = "c".repeat(3000);
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([
        column("name", ["like"]),
        column(longName, ["like"]),
        { ...column("blob", []), filterable: false },
      ]);
      const target = {
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      };
      const refusal = async (filter: McpFilterInput) => {
        const outcome = await harness.tools.readTable({
          ...target,
          filters: [filter],
        });
        expect(outcome.isError).toBe(true);
        return String(parse(outcome).error);
      };

      const long = await refusal({
        column: longName,
        operator: "eq",
        value: "x",
      });
      expect(long.length).toBeLessThanOrEqual(2000);
      expect(long.endsWith(hint)).toBe(true);
      expect(long.startsWith("[RapiDB Filter] Column ccc")).toBe(true);

      for (const filter of [
        { column: "name", operator: "like", value: "" },
        { column: "blob", operator: "eq", value: "x" },
        { column: "missing", operator: "like", value: "x" },
      ] as const) {
        expect(await refusal(filter), filter.column).not.toContain(hint);
      }
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("says that like matches literal text only on text columns, not on DynamoDB lists and sets or PostgreSQL ranges", async () => {
      const hint =
        " like matches the value as literal text anywhere in the column (no wildcards); eq and in match whole values where the column allows them.";
      const note =
        "A like filter value contains % or *: like matches %, _ and * as literal characters, not wildcards, and already matches anywhere in the text. For an exact match use eq where the column offers it. For a prefix, use run_query with LIKE 'x%'.";
      const columns = {
        dynamodb: [
          column("name", ["like", "eq", "in"]),
          {
            ...column("tags", ["like", "ilike", "is_null", "is_not_null"]),
            type: "list",
            nativeType: "list",
            category: "array",
          },
          {
            ...column("labels", ["like", "ilike", "is_null", "is_not_null"]),
            type: "string set",
            nativeType: "string set",
            category: "array",
          },
        ],
        pg: [
          column("name", ["like", "eq", "in"]),
          {
            ...column("span", ["like", "is_null", "is_not_null"]),
            type: "int4range",
            nativeType: "int4range",
            category: "other",
            rangeSubtype: "integer",
          },
        ],
      } as const;
      const read = async (
        type: keyof typeof columns,
        filter: McpFilterInput,
      ) => {
        const harness = createHarness([connection(type)]);
        harness.reader.getColumns.mockResolvedValue([...columns[type]]);
        harness.reader.getPage.mockResolvedValue({
          columns: [{ name: "name", type: "text", nativeType: "text" }],
          rows: [{ name: "Ada" }],
          totalCount: 0,
        });
        return harness.tools.readTable({
          connectionId: `${type}-1`,
          database: "app",
          schema: "public",
          table: "users",
          filters: [filter],
        });
      };
      const refusal = async (
        type: keyof typeof columns,
        filter: McpFilterInput,
      ) => {
        const outcome = await read(type, filter);
        expect(outcome.isError).toBe(true);
        return String(parse(outcome).error);
      };
      const notes = async (
        type: keyof typeof columns,
        filter: McpFilterInput,
      ) => {
        const outcome = await read(type, filter);
        expect(outcome.isError).toBe(false);
        return parse(outcome).notes;
      };

      for (const type of ["dynamodb", "pg"] as const) {
        expect(
          await refusal(type, { column: "name", operator: "gt", value: "a" }),
        ).toMatch(
          /^\[RapiDB Filter\] Column name \(text\) does not support gt\./,
        );
        expect(
          await refusal(type, { column: "name", operator: "gt", value: "a" }),
        ).toContain(hint);
        expect(
          await notes(type, { column: "name", operator: "like", value: "a%b" }),
        ).toEqual([
          type === "pg"
            ? note
            : note.replace(
                "For a prefix, use run_query with LIKE 'x%'.",
                "The table filters do not offer a prefix comparison.",
              ),
        ]);
      }
      for (const [type, name] of [
        ["dynamodb", "tags"],
        ["dynamodb", "labels"],
        ["pg", "span"],
      ] as const) {
        const refused = await refusal(type, {
          column: name,
          operator: "eq",
          value: "ab",
        });
        expect(refused, name).toMatch(
          new RegExp(
            `^\\[RapiDB Filter\\] Column ${name} .*does not support eq\\.`,
          ),
        );
        expect(refused, name).not.toContain("literal text");
        expect(
          await notes(type, { column: name, operator: "like", value: "a%b" }),
          name,
        ).toBeUndefined();
      }
    });

    it("notes that % and * in a like value were matched as text, and leaves the filter as it was", async () => {
      const note =
        "A like filter value contains % or *: like matches %, _ and * as literal characters, not wildcards, and already matches anywhere in the text. For an exact match use eq where the column offers it. For a prefix, use run_query with LIKE 'x%'.";
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([
        column("name", ["like", "eq", "in"]),
        column("code", ["like", "eq"]),
      ]);
      harness.reader.getPage.mockResolvedValue({
        columns: [{ name: "name", type: "text", nativeType: "text" }],
        rows: [{ name: "Ada" }],
        totalCount: 0,
      });
      const read = async (filters: McpFilterInput[]) => {
        harness.reader.getPage.mockClear();
        const outcome = await harness.tools.readTable({
          connectionId: "pg-1",
          database: "app",
          schema: "public",
          table: "users",
          filters,
        });
        expect(outcome.isError).toBe(false);
        expect(harness.reader.getPage.mock.calls[0]?.[6]).toEqual(filters);
        return parse(outcome).notes;
      };

      for (const value of ["%100%", "user:*", "a_b%", "user_*"]) {
        expect(
          await read([{ column: "name", operator: "like", value }]),
          value,
        ).toEqual([note]);
      }
      expect(
        await read([
          { column: "name", operator: "like", value: "%a" },
          { column: "code", operator: "like", value: "b*" },
        ]),
      ).toEqual([note]);
      for (const filters of [
        [{ column: "name", operator: "like", value: "100" }],
        [{ column: "name", operator: "like", value: "user_id" }],
        [{ column: "name", operator: "like", value: "a_b" }],
        [{ column: "name", operator: "eq", value: "%100%" }],
        [{ column: "name", operator: "in", value: "a_b, c*" }],
      ] as const) {
        expect(
          await read([...filters]),
          JSON.stringify(filters),
        ).toBeUndefined();
      }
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
      [
        "a failed lookup",
        new Error("getaddrinfo ENOTFOUND db.internal.example"),
        "The database server's hostname could not be resolved.",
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

    it.each([
      [
        "a host-based authentication failure",
        pgError(
          'no pg_hba.conf entry for host "10.20.30.40", user "app_user", database "app", no encryption',
          "28000",
          "FATAL",
        ),
      ],
      [
        "a failed password check",
        pgError(
          'password authentication failed for user "app_user"',
          "28P01",
          "FATAL",
        ),
      ],
      [
        "a connection limit",
        pgError('too many connections for role "app_user"', "53300", "FATAL"),
      ],
      [
        "a cancelled statement",
        pgError("canceling statement due to user request", "57014"),
      ],
      [
        "a MySQL login failure",
        mysqlError(
          "Access denied for user 'app_user'@'10.20.30.40' (using password: YES)",
          1045,
          "28000",
          "ER_ACCESS_DENIED_ERROR",
        ),
      ],
      [
        "an internal error",
        new TypeError("Cannot read properties of undefined"),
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
          "The request could not be completed because of a connection, driver or internal error. The details are in the extension host log on the machine that runs RapiDB.",
      });
      for (const detail of ["10.20.30.40", "db.internal", "app_user", "5432"]) {
        expect(outcome.text).not.toContain(detail);
      }
      expect(logs).toHaveLength(1);
      expect(logs[0].message).toContain("driver or connection error: ");
    });

    it.each([
      [
        "mssql",
        Object.assign(
          new Error("Failed to connect to db.internal.example:1433 in 15000ms"),
          { name: "ConnectionError", code: "ETIMEOUT" },
        ),
        "The database server did not respond: the network connection timed out.",
      ],
      [
        "mssql",
        Object.assign(new Error("Connection lost - socket hang up"), {
          name: "ConnectionError",
          code: "ESOCKET",
        }),
        "The connection to the database server was lost.",
      ],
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

    it("returns database errors of other engines and holds back their login failures", async () => {
      const harness = createHarness([connection("mysql")]);
      harness.driver.query.mockRejectedValue(
        mysqlError(
          "Table 'app.missing' doesn't exist",
          1146,
          "42S02",
          "ER_NO_SUCH_TABLE",
        ),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "mysql-1",
        query: "SELECT * FROM missing",
      });

      expect(parse(outcome)).toEqual({
        error: "Table 'app.missing' doesn't exist",
      });
      expect(logs[0].message).toContain("database error (ER_NO_SUCH_TABLE)");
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

    it("gives the same text when the driver does not vouch for the error, and logs the detail", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockResolvedValue(
        queryResult(["n"], [[1]], {
          error: "socket hang up while talking to db.internal.example",
        }),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1; SELECT 2",
      });

      expect(parse(outcome).error).toContain("The script stopped part-way");
      expect(outcome.text).not.toContain("db.internal");
      expect(logs.map((record) => record.message)).toContain(
        'MCP run_query on "pg connection" stopped part-way: socket hang up while talking to db.internal.example',
      );
    });

    it("names the statement the driver says failed, and answers any failure as an error", async () => {
      const harness = createHarness([connection("mysql")]);
      const failedAfterColumns = (
        error: Error,
        failedStatement: { number: number; of: number },
        rows: unknown[][] = [],
      ) =>
        withReportedQueryError(
          queryResult(["n"], rows, {
            error: error.message,
            serverReportedError: true,
            failedStatement,
            resultSets: [
              {
                id: "result-1",
                columns: ["n"],
                rows: queryResult(["n"], rows).rows,
                rowCount: rows.length,
                truncated: false,
                partial: failedStatement.of === 1,
              },
            ],
          }),
          error,
        );
      const run = async (query: string, result: QueryResult) => {
        harness.driver.query.mockResolvedValueOnce(result);
        return harness.tools.runQuery({ connectionId: "mysql-1", query });
      };

      const recursion = await run(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<1002) SELECT n FROM seq",
        failedAfterColumns(
          mysqlError(
            "Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value.",
            3636,
            "HY000",
            "ER_CTE_MAX_RECURSION_DEPTH",
          ),
          { number: 1, of: 1 },
        ),
      );
      expect(recursion.isError).toBe(true);
      expect(parse(recursion)).toMatchObject({
        columns: ["n"],
        rows: [],
        error:
          "The query failed while it returned its results: what is shown was read before the error and is incomplete. The database reported: Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value.",
      });

      const hidden = await run(
        "SELECT n FROM t",
        failedAfterColumns(
          mysqlError(
            "Proxy at db.internal.example lost its backend",
            1105,
            "HY000",
            "ER_UNKNOWN_ERROR",
          ),
          { number: 1, of: 1 },
          [["0"]],
        ),
      );
      expect(hidden.isError).toBe(true);
      expect(parse(hidden)).toMatchObject({
        rows: [["0"]],
        error:
          "The query failed while it returned its results: what is shown was read before the error and is incomplete. The database's text for that error is not shown here.",
      });
      expect(hidden.text).not.toContain("db.internal");

      const script = await run(
        "SELECT 1; SELECT * FROM missing_zz",
        failedAfterColumns(
          mysqlError(
            "Table 'app.missing_zz' doesn't exist",
            1146,
            "42S02",
            "ER_NO_SUCH_TABLE",
          ),
          { number: 2, of: 2 },
          [["1"]],
        ),
      );
      expect(script.isError).toBe(true);
      expect(parse(script)).toMatchObject({
        rows: [["1"]],
        error:
          "The script stopped part-way: statement 2 of 2 failed; the 1 result set(s) shown came before the error. The error of a statement inside a script is not returned; run that statement alone to see it.",
      });
      expect(script.text).not.toContain("missing_zz");

      const longError = "数据库错误".repeat(2800);
      expect(Buffer.byteLength(longError)).toBeGreaterThan(40 * 1024);
      harness.driver.query.mockResolvedValueOnce(
        failedAfterColumns(
          mysqlError(longError, 3636, "HY000", "ER_CTE_MAX_RECURSION_DEPTH"),
          { number: 1, of: 1 },
          Array.from({ length: 200 }, (_, index) => [
            `${index}:${"x".repeat(490)}`,
          ]),
        ),
      );
      const long = await harness.tools.runQuery({
        connectionId: "mysql-1",
        query: "SELECT n FROM wide",
        maxRows: 200,
      });
      expect(long.isError).toBe(true);
      expect(Buffer.byteLength(long.text ?? "")).toBeLessThanOrEqual(48 * 1024);
      const answered = parse(long);
      expect(answered.error).toContain("The database reported: 数据库错误");
      expect((answered.rows as unknown[]).length).toBeGreaterThan(0);
      expect(answered.truncated).toBe(true);
    });

    it("says that a MongoDB operation ran into its own time limit, without the server's text", async () => {
      const message =
        "The operation ran into the time limit set for it in the request (maxTimeMS) before it finished.";
      const harness = createHarness([connection("mongodb")]);
      const run = () =>
        harness.tools.runQuery({
          connectionId: "mongodb-1",
          query: "db.users.find({}, {}, { maxTimeMS: 5 })",
        });

      for (const failure of [
        new MongoServerError({
          errmsg:
            "Executor error during find command :: caused by :: operation exceeded time limit on shard-02.internal.example",
          code: new Int32(50),
          codeName: "MaxTimeMSExpired",
        }),
        new MongoServerError({
          errmsg: "operation exceeded time limit",
          code: 50,
          codeName: "MaxTimeMSExpired",
        }),
        new MongoOperationTimeoutError("Timed out during socket read (5ms)"),
        new Error("find failed", {
          cause: new MongoOperationTimeoutError("Timed out"),
        }),
      ]) {
        harness.driver.query.mockRejectedValue(failure);
        const outcome = await run();
        expect(outcome.isError).toBe(true);
        expect(parse(outcome)).toEqual({ error: message });
        expect(outcome.text).not.toContain("shard-02");
      }
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(
          /failed after \d+ ms: time limit set in the request$/,
        ),
      );

      harness.driver.query.mockRejectedValue(
        new MongoServerError({
          errmsg: "operation was interrupted",
          code: new Int32(11601),
          codeName: "Interrupted",
        }),
      );
      expect(parse(await run()).error).toContain("could not be completed");
    });

    it("answers a SQLite script that failed with the fixed text, and a single statement with SQLite's own", async () => {
      const sqliteError = (message: string) =>
        Object.assign(new Error(message), { name: "SqliteError" });
      const harness = createHarness([connection("sqlite")]);
      const run = (query: string) =>
        harness.tools.runQuery({ connectionId: "sqlite-1", query });
      const fixed = {
        error:
          "The script stopped part-way: one of its statements failed. Neither the error nor the results before it are returned for this script; run the statements one at a time to see them.",
      };

      harness.driver.query.mockRejectedValue(
        sqliteError("no such table: password_letmein_missing_table"),
      );
      const missingTable = await run(
        "SELECT 1 AS one; SELECT * FROM password_letmein_missing_table",
      );
      harness.driver.query.mockRejectedValue(
        sqliteError("no such column: no_col_zz"),
      );
      const missingColumn = await run(
        "SELECT 1 AS one; SELECT no_col_zz FROM fixture_rows;",
      );

      for (const outcome of [missingTable, missingColumn]) {
        expect(outcome.isError).toBe(true);
        expect(parse(outcome)).toEqual(fixed);
        expect(outcome.text).not.toMatch(/letmein|no_col_zz|no such/);
      }
      expect(logs.map((record) => record.message)).toContainEqual(
        expect.stringMatching(
          /^MCP run_query on "sqlite connection": failed after \d+ ms: script stopped part-way: database error \(no code\)$/,
        ),
      );
      expect(JSON.stringify(logs)).not.toContain("letmein");

      harness.driver.query.mockRejectedValue(
        sqliteError("no such table: missing"),
      );
      expect(parse(await run("SELECT * FROM missing;  -- done"))).toEqual({
        error: "no such table: missing",
      });
    });

    it("keeps the usual answers for a SQLite script that fails for another reason, and for other engines", async () => {
      const harness = createHarness([connection("sqlite")]);
      harness.driver.query.mockRejectedValue(
        new Error("[RapiDB] SQLite worker stopped. /home/user/private/data.db"),
      );
      const lost = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1; SELECT 2",
      });
      expect(parse(lost).error).toContain("could not be completed");

      const pg = createHarness([connection("pg")]);
      pg.driver.query.mockRejectedValue(
        pgError('relation "missing" does not exist', "42P01"),
      );
      expect(
        parse(
          await pg.tools.runQuery({
            connectionId: "pg-1",
            query: "SELECT * FROM missing; SELECT 1",
          }),
        ),
      ).toEqual({ error: 'relation "missing" does not exist' });
    });

    it("keeps the replies before a Redis statement that failed part-way, never the failed reply", async () => {
      const harness = createHarness([connection("redis")]);
      const failed = () =>
        queryResult(["results"], [[["1", "(error) MOVED 866 10.0.0.7:6381"]]], {
          error:
            "Redis statement 2 of 2 failed: MOVED 866 10.0.0.7:6381. Statement 1 was sent and its reply is shown; statement 2 was rejected.",
          serverReportedError: true,
          failedStatement: { number: 2, of: 2 },
        });
      harness.driver.query.mockResolvedValueOnce(
        withRedisStatementReplies(failed(), [
          { command: tokenizeRedisCommand("GET a"), reply: "1" },
        ]),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "redis-1",
        query: "GET a\nGET b",
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome)).toMatchObject({
        columns: ["result"],
        rows: [["1"]],
        error:
          "The script stopped part-way: statement 2 of 2 failed; the 1 result set(s) shown came before the error. The error of a statement inside a script is not returned; run that statement alone to see it.",
      });

      harness.driver.query.mockResolvedValueOnce(failed());
      const bare = await harness.tools.runQuery({
        connectionId: "redis-1",
        query: "GET a\nGET b",
      });
      expect(parse(bare)).toEqual({
        error:
          "The script stopped part-way: statement 2 of 2 failed. The error of a statement inside a script is not returned; run that statement alone to see it.",
        executionTimeMs: expect.any(Number),
      });
      for (const detail of ["MOVED", "10.0.0.7", "6381"]) {
        expect(outcome.text).not.toContain(detail);
        expect(bare.text).not.toContain(detail);
      }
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

    it("bounds the detail of a driver error in the log", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockRejectedValue(
        new Error(`driver failure ${"B".repeat(50_000)} password=${PASSWORD}`),
      );

      await harness.tools.runQuery({ connectionId: "pg-1", query: "SELECT 1" });

      expect(JSON.stringify(logs).length).toBeLessThan(3000);
      expect(JSON.stringify(logs)).not.toContain(PASSWORD);
    });

    it.each([
      [
        new DriverTimeoutError("connection", "connect", 15_000),
        "The connection attempt timed out after 15 seconds.",
      ],
      [
        new Error("Connection terminated due to connection timeout"),
        "The connection attempt timed out.",
      ],
      [
        new Error("Could not connect", {
          cause: Object.assign(new Error("connect ETIMEDOUT 10.1.2.3:5432"), {
            code: "ETIMEDOUT",
          }),
        }),
        "The connection attempt timed out (ETIMEDOUT).",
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
      ["ETIMEOUT", "The connection attempt timed out"],
      ["ECONNREFUSED", "The endpoint refused the connection"],
      ["ENOTFOUND", "DNS could not resolve the hostname"],
      ["EAI_AGAIN", "DNS could not resolve the hostname"],
      ["EHOSTUNREACH", "The endpoint is unreachable"],
      ["ENETUNREACH", "The endpoint is unreachable"],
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
        "mysql",
        mysqlError(privateDiagnostic, 1049, "42000", "ER_BAD_DB_ERROR"),
        "The configured database does not exist. Check its name in RapiDB.",
      ],
      [
        "mssql",
        Object.assign(new Error(privateDiagnostic), { code: "ELOGIN" }),
        "The server rejected the login. Check the credentials and access to the configured database.",
      ],
      [
        "oracle",
        Object.assign(new Error(privateDiagnostic), { code: "NJS-518" }),
        "The Oracle listener does not recognize the service name or SID. Check the Oracle connection settings.",
      ],
      [
        "mongodb",
        new Error(privateDiagnostic, {
          cause: new MongoServerError({ errmsg: privateDiagnostic, code: 18 }),
        }),
        "The server rejected authentication. Check the credentials and authentication database (authSource).",
      ],
      [
        "redis",
        new ErrorReply(`WRONGPASS ${privateDiagnostic}`),
        "The server rejected authentication. Check the connection credentials.",
      ],
      [
        "elasticsearch",
        new elasticErrors.ResponseError({
          statusCode: 401,
          body: privateDiagnostic,
          headers: {},
          warnings: null,
          meta: { attempts: 0, request: { params: { method: "HEAD" } } },
        } as never),
        "The endpoint rejected authentication (HTTP 401). Check the credentials or API key.",
      ],
      [
        "dynamodb",
        new DynamoDBServiceException({
          name: "AccessDeniedException",
          message: privateDiagnostic,
          $fault: "client",
          $metadata: { httpStatusCode: 400 },
        }),
        "AWS denied access. Check the IAM permissions for the connection.",
      ],
      [
        "sqlite",
        Object.assign(new Error(privateDiagnostic), { code: "SQLITE_NOTADB" }),
        "The configured file is not a valid SQLite database.",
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
      const mysql = new MySQLDriver({ ...base, type: "mysql" });
      const mssql = new MSSQLDriver({ ...base, type: "mssql" });
      const oracle = new OracleDriver({ ...base, type: "oracle" });
      const sqlite = new SQLiteCoreDriver({ ...base, type: "sqlite" });
      const mongo = new MongoDBDriver({ ...base, type: "mongodb" });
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
        driver: IDBDriver,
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
          "filterSql: filters that are not a list",
          () => validateFilterExpressions("x" as never, [textColumn]),
          /^\[RapiDB Filter\] Filters must be an array\.$/,
        ],
        [
          "filterSql: a filter that is not an object",
          () => validate(null),
          /^\[RapiDB Filter\] Invalid filter expression\.$/,
        ],
        [
          "filterSql: an unknown column",
          () => validate({ column: "nope", operator: "eq", value: "1" }),
          /^\[RapiDB Filter\] Unknown filter column nope\.$/,
        ],
        [
          "filterSql: a value for is_null",
          () => validate({ column: "value", operator: "is_null", value: "x" }),
          /^\[RapiDB Filter\] Column value does not accept a value for is_null filters\.$/,
        ],
        [
          "filterSql: a column that is not filterable",
          () => validate({ column: "blob", operator: "like", value: "x" }),
          /^\[RapiDB Filter\] Column blob is not filterable\.$/,
        ],
        [
          "filterSql: an operator the column does not take",
          () => validate({ column: "value", operator: "gt", value: "x" }),
          /^\[RapiDB Filter\] Column value does not support gt filters\.$/,
        ],
        [
          "filterSql: an operator the column does not take, with the allowed ones",
          () => validate({ column: "value", operator: "gt", value: "x" }, true),
          /^\[RapiDB Filter\] Column value \(text\) does not support gt\. Allowed operators: /,
        ],
        [
          "filterSql: a missing value",
          () => validate({ column: "value", operator: "eq" }),
          /^\[RapiDB Filter\] Column value requires a value for eq filters\.$/,
        ],
        [
          "filterSql: a between value that is not two strings",
          () => validate({ column: "number", operator: "between", value: "1" }),
          /^\[RapiDB Filter\] Column number expects two string values for between filters\.$/,
        ],
        [
          "filterSql: a value that is not a string",
          () => validate({ column: "value", operator: "eq", value: 5 }),
          /^\[RapiDB Filter\] Column value expects a string value for eq filters\.$/,
        ],
        [
          "filterSql: an empty value",
          () => validate({ column: "value", operator: "like", value: "  " }),
          /^\[RapiDB Filter\] Column value expects a filter value\.$/,
        ],
        [
          "filterSql: a filter the driver cannot build",
          () =>
            buildWhere(
              {
                normalizeFilterValue: (
                  _column: unknown,
                  _operator: unknown,
                  value: unknown,
                ) => value,
                buildFilterCondition: () => null,
              } as unknown as IDBDriver,
              [{ column: "value", operator: "like", value: "x" }],
              [textColumn],
            ),
          /^\[RapiDB Filter\] Column value could not build like filter\.$/,
        ],
        [
          "TableReadService: filters that are not a list",
          () =>
            new TableReadService({} as never).getPage(
              "c",
              "d",
              "s",
              "t",
              1,
              10,
              "x" as never,
            ),
          /^\[RapiDB Filter\] Filters must be an array\.$/,
        ],
        [
          "BaseDBDriver: a value the column's type cannot take",
          () => filterOn(pg, "integer", { operator: "eq", value: "abc" }),
          /^\[RapiDB Filter\] Column value cannot compare "abc" with eq: it expects a number, such as 42 or -1\.5\.$/,
        ],
        [
          "exactNumericFilter: a number the column cannot hold",
          () =>
            filterOn(mysql, "decimal(5,2)", { operator: "eq", value: "1e70" }),
          /^\[RapiDB Filter\] Column value expects a number representable as DECIMAL\(65, scale <= 30\)\.$/,
        ],
        [
          "PostgreSQL: an operator its type has no comparison for",
          () => pg.buildFilterCondition(enrich(pg, "jsonb"), "gt", "1", 1),
          /^\[RapiDB Filter\] Column value does not support gt filters for json values\.$/,
        ],
        [
          "MySQL: a boolean that is not 0 or 1",
          () => mysql.normalizeFilterValue(enrich(mysql, "boolean"), "eq", "2"),
          /^\[RapiDB Filter\] Column value expects boolean filter values as 0, 1, true or false\.$/,
        ],
        [
          "MySQL: a boolean list with other values",
          () =>
            mysql.normalizeFilterValue(enrich(mysql, "boolean"), "in", "0,2"),
          /^\[RapiDB Filter\] Column value expects boolean filter values as 0, 1, true or false\.$/,
        ],
        [
          "MySQL: a boolean range with other values",
          () =>
            mysql.normalizeFilterValue(enrich(mysql, "boolean"), "between", [
              "0",
              "2",
            ]),
          /^\[RapiDB Filter\] Column value expects boolean filter values as 0, 1, true or false\.$/,
        ],
        [
          "MySQL: a value BIT cannot take",
          () => filterOn(mysql, "bit(4)", { operator: "eq", value: "99" }),
          /^\[RapiDB Filter\] Column value expects an unsigned BIT\(4\) value between 0 and 15\.$/,
        ],
        [
          "MySQL: a BIT list without values",
          () =>
            mysql.buildFilterCondition(enrich(mysql, "bit(4)"), "in", " , ", 1),
          /^\[RapiDB Filter\] Column value expects an unsigned BIT\(4\) value between 0 and 15\.$/,
        ],
        [
          "MySQL: an operator its type has no comparison for",
          () => mysql.buildFilterCondition(enrich(mysql, "json"), "eq", "1", 1),
          /^\[RapiDB Filter\] Column value does not support eq filters for json values\.$/,
        ],
        [
          "SQL Server: a Contains value over 4000 units",
          () =>
            filterOn(mssql, "nvarchar(max)", {
              operator: "like",
              value: "x".repeat(4001),
            }),
          /^\[RapiDB Filter\] SQL Server Contains supports at most 4000 UTF-16 code units\./,
        ],
        [
          "SQL Server: a between with an empty end",
          () =>
            mssql.buildFilterCondition(
              enrich(mssql, "int"),
              "between",
              ["", "1"],
              1,
            ),
          /^\[RapiDB Filter\] Column value expects two nonempty string values for between filters\.$/,
        ],
        [
          "Oracle: a temporal value it cannot read",
          () =>
            filterOn(oracle, "DATE", { operator: "eq", value: "2024-02-30" }),
          /^\[RapiDB Filter\] Column value expects a valid Oracle temporal value, a date and time as YYYY-MM-DD HH:MM:SS\[\.fff\], optionally with Z or an offset such as \+02:00 \(a date alone means midnight\); "2024-02-30" is not one\.$/,
        ],
        [
          "Oracle: a value that is not a rowid",
          () => filterOn(oracle, "ROWID", { operator: "eq", value: "x" }),
          /^\[RapiDB Filter\] Column value expects an Oracle rowid, such as AAAR3sAAEAAAACXAAA; "x" is not one\.$/,
        ],
        [
          "Oracle: a value that is not an interval",
          () =>
            filterOn(oracle, "INTERVAL DAY(2) TO SECOND(6)", {
              operator: "eq",
              value: "abc",
            }),
          /^\[RapiDB Filter\] Column value expects a valid Oracle interval value\.$/,
        ],
        [
          "SQLite: a time it cannot read",
          () => filterOn(sqlite, "TIME", { operator: "gt", value: "25:99" }),
          /^\[RapiDB Filter\] Column value expects a valid time value\.$/,
        ],
        [
          "DynamoDB: a number that is not one",
          () => dynamo(sample)([{ column: "n", operator: "eq", value: "abc" }]),
          /^Invalid DynamoDB table filter: column "n" requires a numeric value; received "abc"\.$/,
        ],
        [
          "DynamoDB: more than 100 values for in",
          () =>
            dynamo(sample)([
              {
                column: "t",
                operator: "in",
                value: Array.from({ length: 101 }, (_, i) => i).join(","),
              },
            ]),
          /^Invalid DynamoDB table filter: column "t" lists 101 values for in; DynamoDB accepts at most 100\.$/,
        ],
        [
          "DynamoDB: a boolean that is not one",
          () => dynamo(sample)([{ column: "b", operator: "eq", value: "yes" }]),
          /^Invalid DynamoDB table filter: column "b" requires true, false, 1, or 0; received "yes"\.$/,
        ],
        [
          "DynamoDB: a sort that needs more items than it reads, after reading them",
          () => dynamo()([], { column: "t", direction: "asc" }),
          /^Sorting DynamoDB data with the current request was refused: it would read more than 5000 candidate items into RapiDB\. Narrow the filters or sort by the key-compatible order instead\.$/,
        ],
        [
          "MongoDB: a date it cannot read",
          () =>
            mongo.normalizeFilterValue(
              { ...textColumn, nativeType: "date", category: "date" },
              "eq",
              "not a date",
            ),
          /^Invalid MongoDB date filter value "not a date"\. Use YYYY-MM-DD/,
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

      it("says on DynamoDB that the total count is what the filter budget refused, and that the read works without it", async () => {
        const refusal = markRequestRefusal(
          new Error(
            "Filtering DynamoDB data with the current request was refused: it would read more than 5000 candidate items into RapiDB. Narrow the filters or sort by the key-compatible order instead.",
          ),
        );
        const harness = createHarness([connection("dynamodb")]);
        harness.reader.getColumns.mockResolvedValue([
          column("labels", ["like"]),
        ]);
        harness.reader.getPage.mockRejectedValue(refusal);
        const read = (includeTotalCount?: boolean) =>
          harness.tools.readTable({
            connectionId: "dynamodb-1",
            database: "app",
            schema: "app",
            table: "events",
            filters: [{ column: "labels", operator: "like", value: "x" }],
            ...(includeTotalCount ? { includeTotalCount } : {}),
          });

        expect(parse(await read(true))).toEqual({
          error:
            "includeTotalCount was refused on DynamoDB: these filters are applied in RapiDB, so the total count would read more than 5000 candidate items. The same read without includeTotalCount works and pages through the matches (follow nextOffset); or narrow the filters to a key condition.",
        });
        expect(parse(await read())).toEqual({ error: refusal.message });
      });

      it("notes on SQLite that a value which is not a number was compared as stored text", async () => {
        const harness = createHarness([connection("sqlite")]);
        harness.reader.getColumns.mockResolvedValue([
          {
            ...column("id", ["eq", "neq", "in", "gt"]),
            category: "integer",
            type: "INTEGER",
            nativeType: "INTEGER",
          },
        ]);
        harness.reader.getPage.mockResolvedValue({
          columns: [{ name: "id", type: "INTEGER", nativeType: "INTEGER" }],
          rows: [],
          totalCount: 0,
        });
        const outcome = await harness.tools.readTable({
          connectionId: "sqlite-1",
          database: "app",
          schema: "main",
          table: "t",
          filters: [{ column: "id", operator: "in", value: "1, abc" }],
        });
        expect(outcome.isError, outcome.text).toBe(false);
        expect(parse(outcome).notes).toEqual([
          'Column id is INTEGER, but SQLite stores any type in a column that is not STRICT: ["abc"] was compared as stored text, not as a number, so only rows holding exactly that text match.',
        ]);
      });

      it("notes on SQLite exactly the temporal operands the driver compares as stored text", async () => {
        const harness = createHarness([connection("sqlite")]);
        harness.reader.getColumns.mockResolvedValue([
          {
            ...column("d", ["eq", "neq", "in", "gt"]),
            category: "date",
            type: "DATE",
            nativeType: "DATE",
          },
          {
            ...column("dt", ["eq", "neq", "in", "gt"]),
            category: "datetime",
            type: "DATETIME",
            nativeType: "DATETIME",
          },
        ]);
        harness.reader.getPage.mockResolvedValue({
          columns: [{ name: "d", type: "DATE", nativeType: "DATE" }],
          rows: [],
          totalCount: 0,
        });
        const outcome = await harness.tools.readTable({
          connectionId: "sqlite-1",
          database: "app",
          schema: "main",
          table: "t",
          filters: [
            {
              column: "d",
              operator: "in",
              value: "word, 2024-01-02, 2024-1-5",
            },
            { column: "dt", operator: "eq", value: "2024-01-02 10:00" },
            { column: "dt", operator: "neq", value: "2024-01-02" },
          ],
        });
        expect(outcome.isError, outcome.text).toBe(false);
        expect(parse(outcome).notes).toEqual([
          'Column d is DATE, but SQLite stores any type in a column that is not STRICT: ["word","2024-1-5"] were compared as stored text, not as a date, so only rows holding exactly that text match.',
          'Column dt is DATETIME, but SQLite stores any type in a column that is not STRICT: ["2024-01-02"] was compared as stored text, not as a date, so every row that does not hold exactly that text matches (a NULL never does).',
        ]);
      });

      it("does not take a refusal for a sign that nothing was sent", async () => {
        const refusal = await thrown(() =>
          dynamo()([], { column: "t", direction: "asc" }),
        );
        expect(isRequestRefusal(refusal)).toBe(true);
        expect(isQueryNotSent(refusal)).toBe(false);
        expect(describeDatabaseReportedError(refusal)).toBeUndefined();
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
        [
          "an error worded like a refusal that carries a driver's text",
          new Error(
            `[RapiDB Filter] Column value failed: getaddrinfo ENOTFOUND db.internal.example password=${PASSWORD}`,
          ),
          MCP_GENERIC_ERROR_MESSAGE,
        ],
        [
          "a refusal wrapped in a driver error",
          new Error("read EHOSTUNREACH db.internal.example", {
            cause: markRequestRefusal(
              new Error("[RapiDB Filter] Column value expects a number."),
            ),
          }),
          lostConnection(
            "The database server is unreachable: the network path to it is unavailable.",
          ),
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
      ["pg", "SELECT pg_read_binary_file('/etc/passwd')"],
      ["pg", "SELECT * FROM pg_ls_dir('/')"],
      ["pg", "SELECT (pg_stat_file('postgresql.conf')).size"],
      ["pg", "SELECT pg_file_read('postgresql.conf', 0, 100)"],
      ["pg", "SELECT pg_catalog.\"pg_read_file\"('/etc/passwd')"],
      ["mysql", "SELECT LOAD_FILE('/etc/passwd')"],
      ["mysql", "SELECT `load_file`('/etc/passwd')"],
      ["sqlite", "PRAGMA database_list"],
      ["sqlite", "PRAGMA main.database_list"],
      ["sqlite", "SELECT file FROM pragma_database_list"],
      ["sqlite", 'SELECT file FROM "pragma_database_list"'],
      ["sqlite", "SELECT * FROM main.pragma_database_list()"],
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
      ["pg", "SELECT pg_read_file FROM audit_columns"],
      ["mysql", "SELECT USER(), @@hostname, @@datadir"],
      ["sqlite", "PRAGMA table_info(users)"],
      ["sqlite", "SELECT 'pragma_database_list' AS label"],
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
      "SELECT query_to_xml('select pg_terminate_backend(pid) from pg_stat_activity', true, false, '')",
      "SELECT query_to_xml($q$select pg_reload_conf()$q$, true, false, '')",
      "SELECT * FROM ts_stat('select pg_cancel_backend(pid)::text::tsvector from pg_stat_activity')",
      "SELECT ts_rewrite('a'::tsquery, 'select pg_advisory_lock(1), null')",
      "SELECT * FROM crosstab('select pg_notify(''c'', ''x''), 1, 1') AS ct(a text, b int)",
      "SELECT * FROM dblink('dbname=app', 'delete from users') AS t(a int)",
      "SELECT * FROM _pgr_dijkstra('select pg_terminate_backend(1)::bigint as id, 1 as source, 2 as target, 1 as cost', ARRAY[1]::bigint[], ARRAY[2]::bigint[], true, false, true, 0)",
      "SELECT * FROM _trsp('select * from edges', 'select 1', ARRAY[1], ARRAY[2], true)",
      'SELECT * FROM public."_v4trsp"($q$select * from edges$q$, $q$select 1$q$, $q$select 2$q$, true)',
      "SELECT * FROM pgr_dijkstra('select pg_terminate_backend(1)::bigint as id, 1 as source, 2 as target, 1 as cost', 1, 2)",
      'SELECT * FROM public."pgr_astar"($q$select * from edges$q$, 1, 2)',
      "SELECT pg_file_write('/tmp/x', 'data', false)",
      "SELECT pg_file_unlink('pg_hba.conf')",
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
        "list_schemas",
        (tools) =>
          tools.listSchemas({ connectionId: "pg-1", database: "evil" }),
      ],
      [
        "list_objects",
        (tools) =>
          tools.listObjects({
            connectionId: "pg-1",
            database: "evil",
            schema: "public",
          }),
      ],
      [
        "describe_table",
        (tools) =>
          tools.describeTable({
            connectionId: "pg-1",
            database: "evil",
            schema: "public",
            table: "users",
          }),
      ],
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

    it("asks the server again for a name it has not seen, and not for one it has", async () => {
      const harness = createHarness([connection("pg")]);
      await harness.tools.listSchemas({
        connectionId: "pg-1",
        database: "app",
      });
      await harness.tools.listSchemas({
        connectionId: "pg-1",
        database: "app",
      });
      expect(harness.driver.listDatabases).toHaveBeenCalledOnce();

      harness.driver.listDatabases.mockResolvedValue([
        { name: "app", schemas: [] },
        { name: "created_later", schemas: [] },
      ]);
      const outcome = await harness.tools.listSchemas({
        connectionId: "pg-1",
        database: "created_later",
      });

      expect(outcome.isError).toBe(false);
      expect(harness.driver.listDatabases).toHaveBeenCalledTimes(2);
    });
  });

  describe("engines without free-form queries", () => {
    it.each([
      "mssql",
      "oracle",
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

    it("says the database cannot be reached when a table read was stopped by a failed connection check", async () => {
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue([column("id", ["eq"])]);
      harness.reader.getPage.mockRejectedValue(
        new ConnectionLossError(
          "The database server is not responding: a new connection could not be opened within 5 seconds.",
        ),
      );

      const outcome = await harness.tools.readTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      });

      expect(parse(outcome)).toEqual({
        error: lostMessage(
          "The database server is not responding: a new connection could not be opened within 5 seconds.",
        ),
      });
    });

    it("prefers the lost connection over the session-changed message once RapiDB has disconnected", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.query.mockImplementation(async () => {
        harness.connected.delete("pg-1");
        throw networkGone();
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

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

    it("checks the connection when the time limit runs out with no loss recorded yet", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 40,
      });
      harness.driver.query.mockImplementation(() => new Promise(() => {}));
      harness.manager.checkConnection = vi.fn(async () => {
        const loss = {
          at: Date.now(),
          summary: UNREACHABLE,
          detail: "connect EADDRNOTAVAIL 10.0.0.5:5432",
        };
        harness.manager.getConnectionLoss = () => loss;
        return loss;
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(harness.manager.checkConnection).toHaveBeenCalledWith("pg-1");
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

    it("blames the network for a closed session only when a connection check fails", async () => {
      const harness = createHarness([connection("pg")]);
      const reset = () =>
        Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" });
      harness.driver.query.mockRejectedValue(reset());

      const healthy = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(harness.manager.checkConnection).toHaveBeenCalledWith("pg-1");
      expect(parse(healthy)).toEqual({ error: MCP_GENERIC_ERROR_MESSAGE });

      harness.manager.checkConnection = vi.fn(async () => {
        const loss = {
          at: Date.now(),
          summary: UNREACHABLE,
          detail: "connect EADDRNOTAVAIL 10.0.0.5:5432",
        };
        harness.manager.getConnectionLoss = () => loss;
        return loss;
      });
      const gone = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(parse(gone)).toEqual({ error: lostMessage(UNREACHABLE) });
    });

    it("does not name a connection whose MCP access ended while its connection was checked", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 40,
      });
      harness.driver.query.mockImplementation(() => new Promise(() => {}));
      harness.manager.checkConnection = vi.fn(async () => {
        harness.source.value = "workspace";
        const loss = {
          at: Date.now(),
          summary: UNREACHABLE,
          detail: "connect EADDRNOTAVAIL 10.0.0.5:5432",
        };
        harness.manager.getConnectionLoss = () => loss;
        return loss;
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(harness.manager.checkConnection).toHaveBeenCalled();
      expect(outcome.text).not.toContain("pg connection");
      expect(parse(outcome).error).toContain("exceeded the MCP time limit");
    });

    it("waits for a connection check that uses its whole time limit", async () => {
      vi.useFakeTimers();
      try {
        const harness = createHarness([connection("pg")]);
        harness.driver.query.mockRejectedValue(
          Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" }),
        );
        harness.manager.checkConnection = vi.fn(
          () =>
            new Promise<ConnectionLoss>((resolve) => {
              setTimeout(() => {
                const loss = {
                  at: Date.now(),
                  summary: UNREACHABLE,
                  detail: "connect EADDRNOTAVAIL 10.0.0.5:5432",
                };
                harness.manager.getConnectionLoss = () => loss;
                resolve(loss);
              }, 10_500);
            }),
        );

        const pending = harness.tools.runQuery({
          connectionId: "pg-1",
          query: "SELECT 1",
        });
        await vi.advanceTimersByTimeAsync(11_000);

        expect(parse(await pending)).toEqual({
          error: lostMessage(UNREACHABLE),
        });
      } finally {
        vi.useRealTimers();
      }
    });

    it("does not check the connection for a call the client cancelled", async () => {
      const harness = createHarness([connection("pg")]);
      const controller = new AbortController();
      harness.driver.query.mockImplementation(async () => {
        controller.abort();
        throw Object.assign(new Error("read ECONNRESET"), {
          code: "ECONNRESET",
        });
      });

      await harness.tools.runQuery(
        { connectionId: "pg-1", query: "SELECT 1" },
        controller.signal,
      );

      expect(harness.manager.checkConnection).not.toHaveBeenCalled();
    });

    it("keeps the time limit message when the connection was lost before the call", async () => {
      const harness = createHarness([connection("pg")], {
        operationTimeoutMs: 40,
      });
      harness.manager.getConnectionLoss = () => ({
        at: Date.now() - 60_000,
        summary: UNREACHABLE,
        detail: "read EADDRNOTAVAIL",
      });
      harness.driver.query.mockImplementation(() => new Promise(() => {}));

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1",
      });

      expect(parse(outcome).error).toContain("exceeded the MCP time limit");
    });

    it.each([
      "EADDRNOTAVAIL",
      "ENETDOWN",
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

    it("answers list_connections while every slot is held by stuck work", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 1,
        operationTimeoutMs: 40,
      });
      harness.driver.query.mockImplementation(() => new Promise(() => {}));
      await harness.tools.runQuery({ connectionId: "pg-1", query: "SELECT 1" });
      const blocked = await harness.tools.listDatabases({
        connectionId: "pg-1",
      });
      expect(parse(blocked).error).toContain("time limit");

      const listed = await harness.tools.listConnections();

      expect(listed.isError).toBe(false);
      expect(parse(listed).connections).toEqual([
        expect.objectContaining({ id: "pg-1" }),
      ]);
    });

    it("bounds the wait for a free slot by the time limit", async () => {
      const harness = createHarness([connection("pg")], {
        maxConcurrentCalls: 1,
        operationTimeoutMs: 80,
      });
      harness.driver.listDatabases.mockImplementation(
        () => new Promise(() => {}),
      );
      const startedAt = Date.now();

      const outcomes = await Promise.all([
        harness.tools.listDatabases({ connectionId: "pg-1" }),
        harness.tools.listDatabases({ connectionId: "pg-1" }),
      ]);

      expect(Date.now() - startedAt).toBeLessThan(400);
      expect(outcomes.map((outcome) => parse(outcome).error)).toEqual([
        expect.stringContaining("time limit"),
        expect.stringContaining("time limit"),
      ]);
      expect(harness.driver.listDatabases).toHaveBeenCalledOnce();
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
        "list_schemas",
        "listSchemas",
        (tools: McpToolService, signal: AbortSignal) =>
          tools.listSchemas({ connectionId: "pg-1", database: "app" }, signal),
      ],
      [
        "list_objects",
        "listObjects",
        (tools: McpToolService, signal: AbortSignal) =>
          tools.listObjects(
            { connectionId: "pg-1", database: "app", schema: "public" },
            signal,
          ),
      ],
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

    it("passes the reader the columns it filters and sorts on, to sample values only for those", async () => {
      const harness = withUsers();

      await harness.tools.readTable({ ...target, columns: ["id"] });
      await harness.tools.readTable({
        ...target,
        filters: [
          { column: "name", operator: "like", value: "a" },
          { column: "id", operator: "eq", value: "1" },
        ],
        sort: { column: "notes" },
      });

      expect(harness.reader.getColumns.mock.calls).toEqual([
        ["pg-1", "app", "public", "users", []],
        ["pg-1", "app", "public", "users", ["name", "id", "notes"]],
      ]);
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

    it("bounds the list of column names in the refusal", async () => {
      const harness = createHarness([connection("pg")]);
      harness.reader.getColumns.mockResolvedValue(
        Array.from({ length: 400 }, (_, index) =>
          column(`a_rather_long_column_name_${index}`, ["eq"]),
        ),
      );

      const outcome = await harness.tools.readTable({
        ...target,
        columns: ["missing"],
      });
      const message = String(parse(outcome).error);

      expect(outcome.isError).toBe(true);
      expect(message).toMatch(
        /…\[truncated: \d+ UTF-16 code units in total\]\.$/,
      );
      expect(message.length).toBeLessThan(
        MCP_LIMITS.columnNamesChars * 2 + 200,
      );
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("refuses a name given twice and an empty list without reading anything", async () => {
      const harness = withUsers();

      const twice = await harness.tools.readTable({
        ...target,
        columns: ["id", "name", "id"],
      });
      const empty = await harness.tools.readTable({ ...target, columns: [] });

      expect(twice.isError).toBe(true);
      expect(parse(twice).error).toBe('"columns" names "id" more than once.');
      expect(empty.isError).toBe(true);
      expect(parse(empty).error).toMatch(/^"columns" is empty/);
      expect(harness.reader.getColumns).not.toHaveBeenCalled();
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("checks the names against the page when the table lists no columns", async () => {
      const harness = withUsers();
      harness.reader.getColumns.mockResolvedValue([]);

      const known = parse(
        await harness.tools.readTable({ ...target, columns: ["name"] }),
      );
      const unknown = await harness.tools.readTable({
        ...target,
        columns: ["email"],
      });

      expect(known.rows).toEqual([["Ada"], ["Brook"]]);
      expect(unknown.isError).toBe(true);
      expect(parse(unknown).error).toMatch(/no such column: \["email"\]/);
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

    it("cuts every text value of every row to a part and leaves other values as they are", async () => {
      const harness = withDocs([
        { id: 1, body, payload: { tags: ["a", "b"], n: 1 } },
        { id: 2, body: "short", payload: Buffer.from("hi") },
        { id: 3, body: null, payload: true },
      ]);

      const data = parse(
        await harness.tools.readTable({ ...target, valueOffset: 3 }),
      );

      expect(data.rows).toEqual([
        [
          1,
          {
            part: body.slice(3, 503),
            start: 3,
            end: 503,
            totalLength: 1234,
            ended: false,
          },
          {
            part: 'ags":["a","b"],"n":1}',
            start: 3,
            end: 24,
            totalLength: 24,
            ended: true,
          },
        ],
        [
          2,
          { part: "rt", start: 3, end: 5, totalLength: 5, ended: true },
          { part: "869", start: 3, end: 6, totalLength: 6, ended: true },
        ],
        [3, null, true],
      ]);
      expect(data.truncated).toBe(false);
      expect(data).not.toHaveProperty("notes");
    });

    it("says when a part starts before valueOffset so as not to split a character", async () => {
      const text = `${"a".repeat(499)}😀${"b".repeat(600)}`;
      const harness = withDocs([{ id: 1, body: text, payload: "plain" }]);
      const read = (valueOffset: number) =>
        harness.tools
          .readTable({ ...target, columns: ["body"], valueOffset })
          .then(parse);

      const first = await read(0);
      const [[firstPart]] = first.rows as Array<[{ end: number }]>;
      expect(firstPart.end).toBe(499);
      expect(first).not.toHaveProperty("notes");

      const inside = await read(500);
      expect(inside.rows).toEqual([
        [
          {
            part: text.slice(499, 999),
            start: 499,
            end: 999,
            totalLength: text.length,
            ended: false,
          },
        ],
      ]);
      expect(inside.notes).toEqual([
        'valueOffset 500 falls inside a character of two UTF-16 units in some value(s): their part starts one unit earlier, at its "start", so that the character is not split.',
      ]);
    });

    it("keeps the row paging and the byte budget, and says to repeat valueOffset", async () => {
      const rows = Array.from({ length: 60 }, (_, index) => ({
        id: index + 1,
        body: "€".repeat(MCP_LIMITS.cellChars + 50),
        payload: "€".repeat(MCP_LIMITS.cellChars + 50),
      }));
      const harness = withDocs(rows);

      const outcome = await harness.tools.readTable({
        ...target,
        offset: 5,
        pageSize: 50,
        valueOffset: 50,
      });
      const data = parse(outcome);
      const returned = data.rowCount as number;

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(returned).toBeGreaterThan(0);
      expect(returned).toBeLessThan(50);
      const firstRow = (data.rows as unknown[][])[0];
      expect(firstRow[0]).toBe(6);
      expect(firstRow[1]).toEqual({
        part: "€".repeat(MCP_LIMITS.cellChars),
        start: 50,
        end: 550,
        totalLength: 550,
        ended: true,
      });
      expect(data).toMatchObject({
        offset: 5,
        valueOffset: 50,
        hasMore: true,
        nextOffset: 5 + returned,
        truncated: true,
      });
      expect(data.truncationReasons).toEqual([
        expect.stringContaining(
          `continue with offset ${5 + returned} (nextOffset), the same pageSize, filters, sort and valueOffset;`,
        ),
      ]);
    });

    it("refuses a row that does not fit even as parts", async () => {
      const harness = createHarness([connection("pg")], {
        responseBytes: ENVELOPE_RESERVE_BYTES + 400,
      });
      harness.reader.getPage.mockResolvedValue({
        columns: ["a", "b", "c"].map((name) => ({
          name,
          type: "text",
          nativeType: "text",
        })),
        rows: [{ a: "x".repeat(600), b: "y".repeat(600), c: "z".repeat(600) }],
        totalCount: 1,
      });

      const outcome = await harness.tools.readTable({
        ...target,
        valueOffset: 0,
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toBe(
        'The row at offset 0 does not fit the response size budget of 4496 bytes on its own, even with each value cut to a part. Select fewer columns with "columns".',
      );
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

    it("leaves the answer as it was without valueOffset", async () => {
      const harness = withDocs([{ id: 1, body, payload: { a: 1 } }]);

      const data = parse(await harness.tools.readTable(target));

      expect(data).not.toHaveProperty("valueOffset");
      expect(data.rows).toEqual([
        [
          1,
          `${body.slice(0, 500)}…[truncated: 1234 UTF-16 code units in total]`,
          { a: 1 },
        ],
      ]);
      expect(data.truncated).toBe(true);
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
    const notLoaded = {
      __rapidbRedisOversized: 1,
      displayValue: "RedisValueNotLoaded(string, 4194288 bytes)",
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

    it("returns the driver's reversible labels, so that literal label text differs from the bytes it names", async () => {
      const literal = "RedisBinary(0x66ff)";
      const literalLabel = `RedisBinary(0x${Buffer.from(literal).toString("hex")})`;
      const rows = [
        { key: "bin", value: redisStringValueOf(Buffer.from([0x66, 0xff])) },
        { key: "text", value: literal },
        {
          key: "list",
          value: {
            __rapidbRedisBinaryCollection: 1,
            displayValue: JSON.stringify([literal, literal]),
          },
        },
      ];
      const labelled = new Map<object, string>([
        [rows[1], literalLabel],
        [rows[2], JSON.stringify([literal, literalLabel])],
      ]);
      const harness = withKeys(rows);
      Object.setPrototypeOf(harness.driver, RedisDriver.prototype);
      Object.assign(harness.driver, {
        tableRowLabelledValue: (row: object) => labelled.get(row),
      });

      const data = parse(await harness.tools.readTable(target));

      expect(data.rows).toEqual([
        ["bin", literal],
        ["text", literalLabel],
        ["list", JSON.stringify([literal, literalLabel])],
      ]);
    });

    it("says when a returned row has a value the page's read budget left unread", async () => {
      const note =
        "Some values are RedisValueNotLoaded(…) markers: this page's read budget ran out before they were read. Read such a row alone (eq on its key) or with a smaller pageSize.";
      const loaded = parse(
        await withKeys([
          { key: "a", value: "x" },
          { key: "b", value: tooLarge },
        ]).tools.readTable(target),
      );
      expect(loaded).not.toHaveProperty("notes");

      const unread = parse(
        await withKeys([
          { key: "a", value: "x" },
          { key: "b", value: notLoaded },
        ]).tools.readTable({ ...target, valueOffset: 0 }),
      );
      expect(unread.notes).toEqual([note]);

      const budgeted = withKeys([
        { key: "a", value: "x".repeat(300) },
        { key: "b".repeat(450), value: notLoaded },
      ]);
      const small = createHarness([connection("redis")], {
        responseBytes: 4096 + 800,
      });
      small.reader.getPage.mockImplementation(budgeted.reader.getPage);
      const cut = parse(await small.tools.readTable(target));
      expect(cut).toMatchObject({ rowCount: 1, hasMore: true, nextOffset: 1 });
      expect(cut).not.toHaveProperty("notes");
      const past = parse(
        await withKeys([
          { key: "a", value: "x" },
          { key: "b", value: notLoaded },
        ]).tools.readTable({ ...target, pageSize: 1, offset: 0 }),
      );
      expect(past).not.toHaveProperty("notes");
    });

    it("validates value filters against the values stored at each call, not an earlier one", async () => {
      const harness = createHarness([connection("redis")]);
      const tools = new McpToolService({
        connectionManager: harness.manager,
        limits: MCP_LIMITS,
      });
      const valueColumn = (category: string, filterOperators: string[]) => ({
        ...column("value", filterOperators),
        category,
      });
      harness.driver.describeColumns
        .mockResolvedValueOnce([
          column("key", ["like"]),
          valueColumn("integer", ["eq", "gt"]),
        ])
        .mockResolvedValueOnce([
          column("key", ["like"]),
          valueColumn("text", ["like"]),
        ]);
      Object.assign(harness.driver, {
        readTablePage: vi.fn(async () => ({
          columns: [column("key", ["like"]), column("value", ["like"])],
          rows: [{ key: "counter", value: "7" }],
          totalCount: 1,
        })),
      });
      const read = () =>
        tools.readTable({
          ...target,
          filters: [{ column: "value", operator: "gt", value: "5" }],
        });

      expect(parse(await read()).rows).toEqual([["counter", "7"]]);
      const refused = await read();

      expect(refused.isError).toBe(true);
      expect(parse(refused).error).toBe(
        "[RapiDB Filter] Column value (text) does not support gt. Allowed operators: like. like matches the value as literal text anywhere in the column (no wildcards); eq and in match whole values where the column allows them.",
      );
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

    it("reads an offset inside a page from that page and the next, and counts only once", async () => {
      const harness = withWideTable(100);

      const data = parse(
        await harness.tools.readTable({
          ...target,
          offset: 25,
          pageSize: 10,
          columns: ["id"],
          includeTotalCount: true,
        }),
      );

      expect(ids(data)).toEqual([26, 27, 28, 29, 30, 31, 32, 33, 34, 35]);
      expect(data).toMatchObject({ offset: 25, hasMore: true, nextOffset: 35 });
      expect(data).not.toHaveProperty("page");
      expect(data.truncated).toBe(false);
      const calls = harness.reader.getPage.mock.calls;
      expect(calls.map((call) => [call[4], call[5], call[8]])).toEqual([
        [3, 10, false],
        [4, 10, true],
      ]);
    });

    it("ends without a second read where the offset's page is the last", async () => {
      const harness = withWideTable(28);

      const data = parse(
        await harness.tools.readTable({
          ...target,
          offset: 25,
          pageSize: 10,
          columns: ["id"],
        }),
      );

      expect(ids(data)).toEqual([26, 27, 28]);
      expect(data.hasMore).toBe(false);
      expect(data).not.toHaveProperty("nextOffset");
      expect(harness.reader.getPage).toHaveBeenCalledTimes(1);
    });

    it("ends where the second read of an offset inside a page comes back short", async () => {
      const harness = withWideTable(33);

      const data = parse(
        await harness.tools.readTable({
          ...target,
          offset: 25,
          pageSize: 10,
          columns: ["id"],
        }),
      );

      expect(ids(data)).toEqual([26, 27, 28, 29, 30, 31, 32, 33]);
      expect(data.hasMore).toBe(false);
      expect(data).not.toHaveProperty("nextOffset");
      expect(harness.reader.getPage).toHaveBeenCalledTimes(2);
    });

    function withFailingCount(count: number) {
      const harness = createHarness([connection("pg")]);
      const table = Array.from({ length: count }, (_, index) => ({
        id: index + 1,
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
          skipCount: boolean,
        ) => {
          const start = (page - 1) * pageSize;
          const rows = table.slice(start, start + pageSize);
          return {
            columns: [{ name: "id", type: "integer", nativeType: "int4" }],
            rows,
            totalCount: skipCount
              ? 0
              : start + rows.length + (table.length > start + pageSize ? 1 : 0),
            ...(skipCount ? {} : { totalCountIsLowerBound: true }),
          };
        },
      );
      return harness;
    }

    it("does not trust a lower-bound count for hasMore or totalCount", async () => {
      const more = parse(
        await withFailingCount(40).tools.readTable({
          ...target,
          offset: 25,
          pageSize: 10,
          includeTotalCount: true,
        }),
      );
      const last = parse(
        await withFailingCount(33).tools.readTable({
          ...target,
          offset: 25,
          pageSize: 10,
          includeTotalCount: true,
        }),
      );

      expect(ids(more)).toEqual([26, 27, 28, 29, 30, 31, 32, 33, 34, 35]);
      expect(more).toMatchObject({ hasMore: true, nextOffset: 35 });
      expect(more).not.toHaveProperty("totalCount");
      expect(more.notes).toEqual([
        "The row count could not be read, so totalCount is left out and hasMore is true for every full page.",
      ]);
      expect(ids(last)).toEqual([26, 27, 28, 29, 30, 31, 32, 33]);
      expect(last.hasMore).toBe(false);
      expect(last).not.toHaveProperty("totalCount");
    });

    it("tells from the row read past a page whether more follow when the count fails", async () => {
      const read = async (count: number) =>
        parse(
          await withFailingCount(count).tools.readTable({
            ...target,
            offset: 30,
            pageSize: 10,
            includeTotalCount: true,
          }),
        );

      const last = await read(40);
      const more = await read(41);

      expect(ids(last)).toEqual([31, 32, 33, 34, 35, 36, 37, 38, 39, 40]);
      expect(last.hasMore).toBe(false);
      expect(last).not.toHaveProperty("nextOffset");
      expect(last).not.toHaveProperty("totalCount");
      expect(last.notes).toEqual([
        "The row count could not be read, so totalCount is left out.",
      ]);
      expect(ids(more)).toEqual([31, 32, 33, 34, 35, 36, 37, 38, 39, 40]);
      expect(more).toMatchObject({ hasMore: true, nextOffset: 40 });
      expect(more).not.toHaveProperty("totalCount");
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

    it("charges the columns and one separator per row to the budget", async () => {
      const columns = [{ name: "id", type: "int4" }];
      const rowBytes = JSON.stringify([1]).length + 1;
      const responseBytes =
        ENVELOPE_RESERVE_BYTES +
        Buffer.byteLength(JSON.stringify(columns)) +
        3 * rowBytes;
      const harness = createHarness([connection("pg")], { responseBytes });
      harness.reader.getPage.mockResolvedValue({
        columns: [{ name: "id", type: "integer", nativeType: "int4" }],
        rows: Array.from({ length: 9 }, (_, index) => ({ id: index + 1 })),
        totalCount: 9,
      });

      const outcome = await harness.tools.readTable({ ...target, pageSize: 9 });
      const data = parse(outcome);

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        responseBytes,
      );
      expect(data.columns).toEqual(columns);
      expect(data.rows).toEqual([[1], [2], [3]]);
      expect(data).toMatchObject({ hasMore: true, nextOffset: 3 });
    });

    it("does not refuse a MongoDB field the column sample missed, and returns a missing one as null", async () => {
      const harness = createHarness([connection("mongodb")]);
      harness.reader.getColumns.mockResolvedValue([
        { ...column("_id", ["eq"]), nativeType: "int" },
        { ...column("n", ["eq"]), nativeType: "int" },
      ]);
      harness.reader.getPage.mockResolvedValue({
        columns: [
          { name: "_id", type: "int", nativeType: "int" },
          { name: "n", type: "int", nativeType: "int" },
          { name: "rare", type: "string", nativeType: "string" },
        ],
        rows: [
          { _id: 1, n: 1 },
          { _id: 2, n: 2, rare: "here" },
        ],
        totalCount: 2,
      });
      const mongoTarget = { ...target, connectionId: "mongodb-1" };

      const rare = await harness.tools.readTable({
        ...mongoTarget,
        columns: ["_id", "rare"],
      });
      const missing = await harness.tools.readTable({
        ...mongoTarget,
        columns: ["_id", "nope"],
      });

      expect(rare.isError).toBe(false);
      expect(parse(rare).rows).toEqual([
        [1, null],
        [2, "here"],
      ]);
      expect(parse(rare)).not.toHaveProperty("notes");
      expect(missing.isError).toBe(false);
      expect(parse(missing)).toMatchObject({
        columns: [
          { name: "_id", type: "int" },
          { name: "nope", type: null },
        ],
        rows: [
          [1, null],
          [2, null],
        ],
        notes: [
          'No row read here, and none in the sample the column list comes from, has the field(s) ["nope"]: they are returned as null. Check the spelling if no page has them.',
        ],
      });
    });

    it("lists the columns a sort can use, and says on sampled engines that the list is a sample", async () => {
      const refusal = async (
        type: ConnectionConfig["type"],
        names: string[],
        input: Partial<McpReadTableInput>,
      ) => {
        const harness = createHarness([connection(type)]);
        harness.reader.getColumns.mockResolvedValue(
          names.map((name) => column(name, ["eq"])),
        );
        const outcome = await harness.tools.readTable({
          ...target,
          connectionId: `${type}-1`,
          ...input,
        });
        expect(outcome.isError).toBe(true);
        expect(harness.reader.getPage).not.toHaveBeenCalled();
        return parse(outcome).error;
      };

      expect(
        await refusal("elasticsearch", ["_id", "_identity", "_source"], {
          sort: { column: "title" },
        }),
      ).toBe(
        'Cannot sort by "title": the table has no such column. The table\'s columns are ["_id","_source"].',
      );
      expect(
        await refusal("mongodb", ["_id", "n"], { sort: { column: "rare" } }),
      ).toBe(
        'Cannot sort by "rare": the table has no such column. The table\'s columns are ["_id","n"]. On MongoDB the column list comes from a sample of the stored documents: sort and filters take only names from it, as describe_table shows them.',
      );
      expect(
        await refusal("dynamodb", ["pk", "n"], {
          filters: [{ column: "rare", operator: "eq", value: "1" }],
        }),
      ).toBe(
        "[RapiDB Filter] Unknown filter column rare. On DynamoDB the column list comes from a sample of the stored items: sort and filters take only names from it, as describe_table shows them.",
      );
      expect(
        await refusal("mongodb", ["_id", "n"], {
          filters: [{ column: "n", operator: "like", value: "1" }],
        }),
      ).not.toContain("sample");
      expect(
        await refusal("pg", ["id"], {
          filters: [{ column: "rare", operator: "eq", value: "1" }],
        }),
      ).toBe("[RapiDB Filter] Unknown filter column rare.");
    });

    it("adds the sample hint only to the refusal of an unknown filter column", async () => {
      const refusal = async (filters: McpReadTableInput["filters"]) => {
        const harness = createHarness([connection("mongodb")]);
        harness.reader.getColumns.mockResolvedValue([
          column("_id", ["eq"]),
          column("n", ["eq"]),
        ]);
        const outcome = await harness.tools.readTable({
          ...target,
          connectionId: "mongodb-1",
          filters,
        });
        expect(outcome.isError).toBe(true);
        return parse(outcome).error as string;
      };
      const badOperator = {
        column: "n",
        operator: "like",
        value: "1",
      } as const;
      const unknown = { column: "rare", operator: "eq", value: "1" } as const;

      const operatorFirst = await refusal([badOperator, unknown]);
      expect(operatorFirst).toMatch(/^\[RapiDB Filter\] .*\bn\b/);
      expect(operatorFirst).not.toContain("rare");
      expect(operatorFirst).not.toContain("sample");
      expect(await refusal([unknown, badOperator])).toBe(
        "[RapiDB Filter] Unknown filter column rare. On MongoDB the column list comes from a sample of the stored documents: sort and filters take only names from it, as describe_table shows them.",
      );
    });

    it("checks every filter, not only the first: a refused second one is named, with the sample hint for an unknown column", async () => {
      const refusal = async (
        type: ConnectionConfig["type"],
        second: NonNullable<McpReadTableInput["filters"]>[number],
      ) => {
        const harness = createHarness([connection(type)]);
        harness.reader.getColumns.mockResolvedValue([
          column("pk", ["eq"]),
          column("n", ["eq"]),
        ]);
        const outcome = await harness.tools.readTable({
          ...target,
          connectionId: `${type}-1`,
          filters: [{ column: "pk", operator: "eq", value: "1" }, second],
        });
        expect(outcome.isError).toBe(true);
        expect(harness.reader.getPage).not.toHaveBeenCalled();
        return parse(outcome).error;
      };
      const badOperator = {
        column: "n",
        operator: "like",
        value: "1",
      } as const;
      const unknown = { column: "rare", operator: "eq", value: "1" } as const;

      for (const type of ["mongodb", "dynamodb"] as const) {
        expect(await refusal(type, badOperator)).toBe(
          "[RapiDB Filter] Column n (text) does not support like. Allowed operators: eq.",
        );
      }
      expect(await refusal("mongodb", unknown)).toBe(
        "[RapiDB Filter] Unknown filter column rare. On MongoDB the column list comes from a sample of the stored documents: sort and filters take only names from it, as describe_table shows them.",
      );
      expect(await refusal("dynamodb", unknown)).toBe(
        "[RapiDB Filter] Unknown filter column rare. On DynamoDB the column list comes from a sample of the stored items: sort and filters take only names from it, as describe_table shows them.",
      );
    });

    it("refuses a sort when column discovery is empty", async () => {
      const harness = createHarness([connection("mongodb")]);
      harness.driver.listObjects.mockResolvedValue([
        { schema: target.schema, name: target.table, type: "table" },
      ]);
      harness.reader.getColumns.mockResolvedValue([]);
      const outcome = await harness.tools.readTable({
        ...target,
        connectionId: "mongodb-1",
        sort: { column: "missing" },
      });
      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toContain('Cannot sort by "missing"');
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("keeps the column list and the sample hint of a refusal whole when the name asked for is long", async () => {
      const hint =
        "On MongoDB the column list comes from a sample of the stored documents: sort and filters take only names from it, as describe_table shows them.";
      const names = Array.from(
        { length: 60 },
        (_, index) =>
          `field_with_a_rather_long_name_${String(index).padStart(4, "0")}`,
      );
      const refusal = async (input: Partial<McpReadTableInput>) => {
        const harness = createHarness([connection("mongodb")]);
        harness.reader.getColumns.mockResolvedValue(
          names.map((name) => column(name, ["eq"])),
        );
        const outcome = await harness.tools.readTable({
          ...target,
          connectionId: "mongodb-1",
          ...input,
        });
        expect(outcome.isError).toBe(true);
        return parse(outcome).error as string;
      };
      const long = "z".repeat(1800);

      const sort = await refusal({ sort: { column: long } });
      expect(sort.length).toBeLessThanOrEqual(2000);
      expect(sort).toMatch(
        /^Cannot sort by "z{200}…\[truncated: 1800 UTF-16 code units in total\]": the table has no such column\. The table's columns are \["field_with_a_rather_long_name_0000",/,
      );
      expect(sort).toContain("[truncated: ");
      expect(sort.endsWith(`]. ${hint}`)).toBe(true);

      const filter = await refusal({
        filters: [{ column: "z".repeat(3000), operator: "eq", value: "1" }],
      });
      expect(filter.length).toBeLessThanOrEqual(2000);
      expect(filter).toMatch(
        /^\[RapiDB Filter\] Unknown filter column z+…\[truncated: 3039 UTF-16 code units in total\]/,
      );
      expect(filter.endsWith(` ${hint}`)).toBe(true);
    });

    it("keeps the table's columns in a columns refusal that names many long unknown ones", async () => {
      const harness = createHarness([connection("pg")]);
      const known = Array.from(
        { length: 60 },
        (_, index) =>
          `known_column_with_a_long_name_${String(index).padStart(4, "0")}`,
      );
      harness.reader.getColumns.mockResolvedValue(
        known.map((name) => column(name, ["eq"])),
      );

      const outcome = await harness.tools.readTable({
        ...target,
        columns: Array.from(
          { length: 60 },
          (_, index) =>
            `asked_for_column_with_a_long_name_${String(index).padStart(4, "0")}`,
        ),
      });
      const error = parse(outcome).error as string;

      expect(outcome.isError).toBe(true);
      expect(error.length).toBeLessThanOrEqual(2000);
      expect(error).toMatch(
        /^"columns" names no such column: \["asked_for_column_with_a_long_name_0000",.*…\[truncated: \d+ UTF-16 code units in total\]\. The table's columns are \["known_column_with_a_long_name_0000",.*…\[truncated: \d+ UTF-16 code units in total\]\.$/,
      );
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

    it("refuses page and offset together", async () => {
      const harness = withWideTable(10);

      const outcome = await harness.tools.readTable({
        ...target,
        page: 2,
        offset: 10,
      });

      expect(outcome.isError).toBe(true);
      expect(parse(outcome).error).toBe(
        'Pass either "page" or "offset", not both.',
      );
      expect(harness.reader.getPage).not.toHaveBeenCalled();
    });

    it("cuts a cell at the cell limit with its marker", async () => {
      const harness = createHarness([connection("pg")]);
      const long = "n".repeat(MCP_LIMITS.cellChars + 1);
      harness.reader.getPage.mockResolvedValue({
        columns: [{ name: "body", type: "text", nativeType: "text" }],
        rows: [{ body: long }, { body: filler }],
        totalCount: 2,
      });

      const data = parse(await harness.tools.readTable(target));

      expect(data.rows).toEqual([
        [
          `${"n".repeat(MCP_LIMITS.cellChars)}…[truncated: ${MCP_LIMITS.cellChars + 1} UTF-16 code units in total]`,
        ],
        [filler],
      ]);
      expect(data.truncationReasons).toEqual([
        expect.stringContaining(
          "1 cell value(s) longer than 500 UTF-16 code units",
        ),
      ]);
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

    it.each([
      true,
      false,
    ])("distinguishes a wide result with no space for rows from oversized metadata (metadata fits: %s)", async (fits) => {
      const harness = createHarness([connection("pg")]);
      const columns = Array.from(
        { length: 700 },
        (_, index) =>
          `${"x".repeat(fits ? 62 : 80)}${String(index).padStart(3, "0")}`,
      );
      harness.driver.query.mockResolvedValue(
        queryResult(
          columns,
          Array.from({ length: 5 }, () => columns.map(() => "small")),
        ),
      );
      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT * FROM events",
      });
      expect(outcome.isError).toBe(!fits);
      expect(Buffer.byteLength(outcome.text)).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      const data = parse(outcome);
      if (fits) {
        expect(data).toMatchObject({
          columns,
          rows: [],
          rowCount: 0,
          truncated: true,
        });
        expect(data.truncationReasons).toEqual([
          expect.stringContaining("5 more left out"),
        ]);
      } else {
        expect(data.error).toContain("even without rows");
      }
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

    it.each([
      [60, false],
      [900, true],
    ])("returns %i small result sets as far as they fit (left out: %s)", async (count, leftOut) => {
      const harness = createHarness([connection("mysql")]);
      const sets = Array.from({ length: count }, (_, index) => ({
        id: `set-${index}`,
        columns: ["n"],
        rows: [{ __col_0: `value number ${index} of the script` }],
        rowCount: 1,
      }));
      harness.driver.query.mockResolvedValue(
        queryResult(sets[0].columns, [], { ...sets[0], resultSets: sets }),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "mysql-1",
        query: "SELECT 1; SELECT 2",
        maxRows: 1000,
      });
      const data = parse(outcome);
      const kept = data.resultSets as Record<string, unknown>[];
      const bytes = Buffer.byteLength(outcome.text, "utf8");

      expect(outcome.isError).toBe(false);
      expect(bytes).toBeLessThanOrEqual(MCP_LIMITS.responseBytes);
      if (!leftOut) {
        expect(kept).toHaveLength(count);
        expect(data.truncated).toBe(false);
        return;
      }
      expect(kept.length).toBeLessThan(count);
      expect(data.truncationReasons).toContain(
        `${count - kept.length} more result set(s) were left out after the ${kept.length} returned, to keep the response under the size budget of 48 KiB. For reads, request fewer columns or narrow the query. Do not replay writes to retrieve their output.`,
      );
      expect(bytes).toBeGreaterThan(
        MCP_LIMITS.responseBytes - ENVELOPE_RESERVE_BYTES - 2 * 1024,
      );
    });

    it("counts the result sets left out when a script that failed part-way names the one that failed", async () => {
      const harness = createHarness([connection("pg")]);
      const sets = Array.from({ length: 20 }, (_, index) => ({
        id: `set-${index}`,
        columns: ["g", "a"],
        rows: Array.from({ length: 10 }, (_, row) => ({
          __col_0: index * 100 + row,
          __col_1: "x".repeat(400),
        })),
        rowCount: 10,
      }));
      harness.driver.query.mockResolvedValue(
        queryResult(sets[0].columns, [], {
          ...sets[0],
          resultSets: sets,
          error: "relation does not exist",
          serverReportedError: true,
        }),
      );

      const data = parse(
        await harness.tools.runQuery({
          connectionId: "pg-1",
          query: "SELECT 1; SELECT 2",
          maxRows: 1000,
        }),
      );
      const kept = (data.resultSets as unknown[]).length;

      expect(kept).toBeLessThan(20);
      expect(data.error).toBe(
        `The script stopped part-way: one of its statements failed; the script's 20 result set(s) (${kept} returned here) came before the error (the last of them is incomplete if its own statement is the one that failed). The error of a statement inside a script is not returned; run the statements one at a time to see it.`,
      );
    });

    it("charges the columns and reasons of each result set, not only its rows", async () => {
      const harness = createHarness([connection("pg")]);
      const columns = Array.from(
        { length: 40 },
        (_, index) => `a_long_result_column_name_number_${index}`,
      );
      const sets = Array.from({ length: 30 }, (_, index) => ({
        id: `set-${index}`,
        columns,
        rows: [
          Object.fromEntries(columns.map((_, index) => [`__col_${index}`, 1])),
        ],
        rowCount: 1,
      }));
      harness.driver.query.mockResolvedValue(
        queryResult(columns, [], { ...sets[0], resultSets: sets }),
      );

      const outcome = await harness.tools.runQuery({
        connectionId: "pg-1",
        query: "SELECT 1; SELECT 2",
      });
      const data = parse(outcome);
      const kept = data.resultSets as Record<string, unknown>[];

      expect(outcome.isError).toBe(false);
      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(kept.length).toBeGreaterThan(1);
      expect(kept.length).toBeLessThan(30);
      expect(kept.every((entry) => entry.rowCount === 1)).toBe(true);
      expect(data.truncationReasons).toEqual([
        expect.stringMatching(
          new RegExp(
            `^${30 - kept.length} more result set\\(s\\) were left out after the ${kept.length} returned`,
          ),
        ),
      ]);
    });

    it("cuts a DDL that does not fit next to the columns, and says so", async () => {
      const harness = createHarness([connection("pg")]);
      harness.driver.describeColumns.mockResolvedValue(
        Array.from({ length: 300 }, (_, index) => ({
          name: `column_${index}`,
          type: "text",
          nativeType: "character varying(255)",
          nullable: true,
          isPrimaryKey: false,
          isForeignKey: false,
        })),
      );
      const ddl = `CREATE TABLE events (${"x".repeat(32_000)});`;
      expect(ddl.length).toBeLessThan(MCP_LIMITS.ddlChars);
      harness.driver.getCreateTableDDL.mockResolvedValue(ddl);

      const outcome = await harness.tools.describeTable({
        ...target,
        includeDdl: true,
      });
      const data = parse(outcome);

      expect(Buffer.byteLength(outcome.text, "utf8")).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      expect(data.columns).toHaveLength(300);
      expect(String(data.ddl)).toMatch(
        new RegExp(
          `…\\[truncated: ${ddl.length} UTF-16 code units in total\\]$`,
        ),
      );
      expect(ddl.startsWith(String(data.ddl).split("…[truncated")[0])).toBe(
        true,
      );
      expect(data.truncationReasons).toEqual([
        "The DDL was cut to keep the response under the size budget of 48 KiB.",
      ]);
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

    it("refuses a page that starts past the largest row offset instead of reading another one", async () => {
      const harness = createHarness([connection("pg")]);
      const max = maxReadOffset(MCP_LIMITS);

      for (const [page, pageSize, lastPage] of [
        [Number.MAX_SAFE_INTEGER, MCP_LIMITS.maxRows, 9007199254739],
        [max + 2, 1, max + 1],
        [2 ** 53, 1, max + 1],
        [1.5, 1, max + 1],
        [0, 1, max + 1],
      ]) {
        const outcome = await harness.tools.readTable({
          ...pageTarget,
          page,
          pageSize,
        });
        expect(outcome.isError, String(page)).toBe(true);
        expect(parse(outcome).error, String(page)).toBe(
          `"page" has to be a whole number from 1 to ${lastPage} with pageSize ${pageSize}: the row offset a page starts at, (page - 1) × pageSize, can be at most ${max}. Pass a smaller page, or offset.`,
        );
      }
      expect(harness.reader.getPage).not.toHaveBeenCalled();

      const last = await harness.tools.readTable({
        ...pageTarget,
        page: max + 1,
        pageSize: 1,
      });
      expect(last.isError).toBe(false);
      expect(parse(last).offset).toBe(max);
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

    it("starts a new process after the last one was stopped", async () => {
      const harness = createHarness([connection("sqlite")]);
      const run = () =>
        harness.tools.runQuery({ connectionId: "sqlite-1", query: "SELECT 1" });
      await run();
      harness.driver.isConnected.mockReturnValue(false);
      harness.driver.connect.mockImplementation(async () => {
        harness.driver.isConnected.mockReturnValue(true);
      });

      const outcome = await run();

      expect(outcome.isError).toBe(false);
      expect(harness.sqliteOpened).toHaveLength(2);
      expect(harness.driver.disconnect).toHaveBeenCalledOnce();
    });

    it.each([
      [
        "the connection is hidden from MCP",
        (harness: Harness) => {
          harness.connections[0].mcpAccess = "none";
          harness.events.connections.fire();
        },
      ],
      [
        "the connections move to workspace settings",
        (harness: Harness) => {
          harness.source.value = "workspace";
          harness.events.connections.fire();
        },
      ],
      [
        "the connection is removed",
        (harness: Harness) => {
          harness.connections.splice(0);
          harness.events.connections.fire();
        },
      ],
      [
        "the session identity of the connection changes",
        (harness: Harness) => harness.events.session.fire("sqlite-1"),
      ],
      [
        "the user's own handle on the file is about to be closed",
        (harness: Harness) => void harness.releaseHandles("sqlite-1"),
      ],
      [
        "every connection is about to be disconnected",
        (harness: Harness) => void harness.releaseHandles(undefined),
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

    it("is closed before the user's handle, and stays closed until that one is", async () => {
      const harness = createHarness([connection("sqlite")]);
      const run = () =>
        harness.tools.runQuery({ connectionId: "sqlite-1", query: "SELECT 1" });
      await run();
      let userHandleClosed!: () => void;
      const closed = new Promise<void>((resolve) => {
        userHandleClosed = resolve;
      });

      await harness.releaseHandles("sqlite-1", closed);

      expect(harness.driver.disconnect).toHaveBeenCalledOnce();
      expect(harness.tools.sqliteSessionCount).toBe(0);
      expect(parse(await run())).toEqual({
        error:
          "The connection changed while the request was running. Retry the request.",
      });
      expect(harness.sqliteOpened).toHaveLength(1);

      userHandleClosed();
      await closed;
      expect((await run()).isError).toBe(false);
      expect(harness.sqliteOpened).toHaveLength(2);
    });

    it("holds every connection back while all of them are disconnected", async () => {
      const harness = createHarness([connection("sqlite")]);
      let done!: () => void;
      const closed = new Promise<void>((resolve) => {
        done = resolve;
      });

      await harness.releaseHandles(undefined, closed);
      const during = await harness.tools.listDatabases({
        connectionId: "sqlite-1",
      });
      done();
      await closed;
      const after = await harness.tools.listDatabases({
        connectionId: "sqlite-1",
      });

      expect(during.isError).toBe(true);
      expect(after.isError).toBe(false);
      expect(harness.sqliteOpened).toHaveLength(1);
    });

    it("starts one process for calls that arrive together after the last one died", async () => {
      const harness = createHarness([connection("sqlite")]);
      const run = () =>
        harness.tools.listDatabases({ connectionId: "sqlite-1" });
      await run();
      harness.driver.isConnected.mockReturnValue(false);
      harness.driver.disconnect.mockImplementation(
        () => new Promise((resolve) => setTimeout(resolve, 20)),
      );
      harness.driver.connect.mockImplementation(async () => {
        await new Promise((resolve) => setTimeout(resolve, 5));
        harness.driver.isConnected.mockReturnValue(true);
      });

      const outcomes = await Promise.all([run(), run(), run(), run()]);

      expect(outcomes.map((outcome) => outcome.isError)).toEqual([
        false,
        false,
        false,
        false,
      ]);
      expect(harness.sqliteOpened).toHaveLength(2);
      expect(harness.tools.sqliteSessionCount).toBe(1);

      await harness.tools.dispose();
      expect(harness.driver.disconnect).toHaveBeenCalledTimes(2);
      expect(harness.tools.sqliteSessionCount).toBe(0);
    });

    it("gives a database that is not in WAL mode a shorter time limit", async () => {
      const harness = createHarness([connection("sqlite")], {
        sqliteRollbackJournalMs: 60,
      });
      harness.journalMode.value = "delete";
      harness.driver.query.mockImplementation(() => new Promise(() => {}));
      const startedAt = Date.now();

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      expect(parse(outcome)).toEqual({
        error:
          "The operation exceeded the MCP time limit of 0 seconds for SQLite databases that are not in WAL mode and was cancelled. Narrow the request.",
      });
      expect(Date.now() - startedAt).toBeLessThan(1_000);
      const { options } = lastQueryCall(harness);
      expect(options.deadline).toBeLessThanOrEqual(startedAt + 1_000);
    });

    it.each([
      ["wal", MCP_LIMITS.operationTimeoutMs],
      ["WAL", MCP_LIMITS.operationTimeoutMs],
      ["delete", MCP_LIMITS.sqliteRollbackJournalMs],
      ["truncate", MCP_LIMITS.sqliteRollbackJournalMs],
      ["", MCP_LIMITS.sqliteRollbackJournalMs],
    ])("journal mode %j: statements get %i ms, in the process as well", async (mode, limitMs) => {
      const harness = createHarness([connection("sqlite")]);
      harness.journalMode.value = mode;
      const before = Date.now();

      await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      const { options } = lastQueryCall(harness);
      expect(options.deadline).toBeGreaterThan(before + limitMs - 1_000);
      expect(options.deadline).toBeLessThanOrEqual(Date.now() + limitMs);
      expect(harness.sqliteTimeouts.at(-1)?.().dbOperationTimeoutMs).toBe(
        limitMs,
      );
    });

    it("tells a call to retry when its process was ended under it", async () => {
      const retry = {
        error:
          "The connection changed while the request was running. Retry the request.",
      };
      const lost = new Error(
        "[RapiDB] SQLite disconnected. /home/user/private/data.db",
      );
      const disconnected = createHarness([connection("sqlite")]);
      disconnected.driver.query.mockImplementation(async () => {
        await disconnected.releaseHandles("sqlite-1");
        throw lost;
      });
      const killed = createHarness([connection("sqlite")]);
      killed.driver.query.mockImplementation(async () => {
        killed.driver.isConnected.mockReturnValue(false);
        throw lost;
      });
      const alive = createHarness([connection("sqlite")]);
      alive.driver.query.mockRejectedValue(lost);
      const run = (harness: Harness) =>
        harness.tools.runQuery({ connectionId: "sqlite-1", query: "SELECT 1" });

      expect(parse(await run(disconnected))).toEqual(retry);
      expect(parse(await run(killed))).toEqual(retry);
      expect(parse(await run(alive)).error).toContain("could not be completed");
      expect(JSON.stringify(logs)).toContain("session ended");
    });

    it("reports the time limit when its own process says a statement ran out of time", async () => {
      const expired = Object.assign(
        new DriverTimeoutError("dbOperation", "query", 3000),
        {
          message:
            "Database operation expired in the SQLite worker queue before running query. The request was NOT_EXECUTED (not executed).",
          code: "NOT_EXECUTED",
        },
      );
      const harness = createHarness([connection("sqlite")]);
      harness.journalMode.value = "delete";
      harness.driver.query.mockRejectedValue(expired);

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      expect(parse(outcome)).toEqual({
        error:
          "The operation exceeded the MCP time limit of 3 seconds for SQLite databases that are not in WAL mode and was cancelled. Narrow the request.",
      });

      const shared = createHarness([connection("pg")]);
      shared.driver.query.mockRejectedValue(
        new DriverTimeoutError("dbOperation", "query", 1000),
      );
      expect(
        parse(
          await shared.tools.runQuery({
            connectionId: "pg-1",
            query: "SELECT 1",
          }),
        ).error,
      ).toContain("could not be completed");
    });

    it("withholds the database's error when the process is no longer current", async () => {
      const harness = createHarness([connection("sqlite")]);
      harness.driver.query.mockImplementation(async () => {
        harness.driver.isConnected.mockReturnValue(false);
        throw Object.assign(new Error("no such table: missing"), {
          name: "SqliteError",
        });
      });

      const outcome = await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT * FROM missing",
      });

      expect(parse(outcome).error).toContain("connection changed");
      expect(outcome.text).not.toContain("no such table: missing");
    });

    it("gives every call that waited for a failed open the same answer", async () => {
      const harness = createHarness([connection("sqlite")]);
      harness.driver.connect.mockImplementation(async () => {
        await new Promise((resolve) => setTimeout(resolve, 10));
        throw new Error(
          '[RapiDB] SQLite failed to open "/home/user/private/data.db" in read-only mode.',
        );
      });
      const run = () =>
        harness.tools.listDatabases({ connectionId: "sqlite-1" });

      const outcomes = await Promise.all([run(), run(), run()]);

      expect(outcomes.map(parse)).toEqual(
        Array.from({ length: 3 }, () => ({
          error:
            'Connection "sqlite connection" could not be opened. Check that the configured SQLite database file exists and that RapiDB can read it.',
        })),
      );
      expect(harness.sqliteOpened).toHaveLength(1);
      expect(harness.tools.sqliteSessionCount).toBe(0);
    });

    it("tells every call to retry when an open is ended on purpose", async () => {
      const harness = createHarness([connection("sqlite")]);
      let fail!: (error: Error) => void;
      harness.driver.connect.mockImplementation(
        () =>
          new Promise<void>((_resolve, reject) => {
            fail = reject;
          }),
      );
      harness.driver.disconnect.mockImplementation(async () => {
        fail(new Error("[RapiDB] SQLite disconnected."));
      });
      const run = () =>
        harness.tools.listDatabases({ connectionId: "sqlite-1" });
      const waiting = [run(), run()];
      await vi.waitFor(() =>
        expect(harness.driver.connect).toHaveBeenCalledOnce(),
      );

      await harness.releaseHandles("sqlite-1");

      expect((await Promise.all(waiting)).map(parse)).toEqual(
        Array.from({ length: 2 }, () => ({
          error:
            "The connection changed while the request was running. Retry the request.",
        })),
      );
    });

    it("keeps its process through changes that do not concern it", async () => {
      const harness = createHarness([
        connection("sqlite"),
        connection("pg", { id: "pg-other" }),
      ]);
      await harness.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });

      harness.connections[0].name = "Renamed";
      harness.events.connections.fire();
      harness.events.session.fire("pg-other");
      await harness.releaseHandles("pg-other");
      await new Promise((resolve) => setTimeout(resolve, 10));

      expect(harness.driver.disconnect).not.toHaveBeenCalled();
      expect(harness.tools.sqliteSessionCount).toBe(1);
    });

    it("closes its process when it has been idle, and when asked to", async () => {
      const idle = createHarness([connection("sqlite")], {
        sqliteSessionIdleMs: 20,
      });
      await idle.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });
      await vi.waitFor(() => {
        expect(idle.driver.disconnect).toHaveBeenCalledOnce();
      });
      expect(idle.tools.sqliteSessionCount).toBe(0);

      const stopped = createHarness([connection("sqlite")]);
      await stopped.tools.runQuery({
        connectionId: "sqlite-1",
        query: "SELECT 1",
      });
      await stopped.tools.dispose();
      expect(stopped.driver.disconnect).toHaveBeenCalledOnce();
      expect(stopped.tools.sqliteSessionCount).toBe(0);
      stopped.events.session.fire("sqlite-1");
      expect(stopped.driver.disconnect).toHaveBeenCalledOnce();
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
    it("budgets section failures before fitting columns", async () => {
      const harness = createHarness([connection("pg")], {
        responseBytes: 8 * 1024,
      });
      harness.driver.describeColumns.mockResolvedValue(
        Array.from({ length: 100 }, (_, i) => ({
          ...column(`column-${i}`, ["eq"]),
          defaultValue: "x".repeat(80),
        })),
      );
      for (const section of [
        harness.driver.getIndexes,
        harness.driver.getConstraints,
        harness.driver.getForeignKeys,
      ]) {
        section.mockRejectedValue(
          pgError(`bad section ${"\u0000".repeat(3000)}`, "42501"),
        );
      }
      const outcome = await harness.tools.describeTable({
        connectionId: "pg-1",
        database: "app",
        schema: "public",
        table: "users",
      });
      expect(outcome.isError).toBe(false);
      expect(parse(outcome)).toMatchObject({
        truncated: true,
        truncationReasons: expect.arrayContaining([
          expect.stringContaining("3 more section errors"),
        ]),
      });
      expect(Buffer.byteLength(outcome.text)).toBeLessThanOrEqual(8 * 1024);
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

    it("leaves _identity out of the columns of the next page read for an offset inside a page", async () => {
      const harness = withIndex();
      harness.reader.getPage.mockImplementation(
        async (_c, _d, _s, _t, page: number) => {
          const ids = page === 1 ? [1, 2] : [3, 4];
          return {
            columns,
            rows: ids.map((n) => ({
              _id: `doc-${n}`,
              _identity: token,
              _source: `{"n":${n}}`,
            })),
            totalCount: 4,
          };
        },
      );

      const data = parse(
        await harness.tools.readTable({ ...target, offset: 1, pageSize: 2 }),
      );

      expect(harness.reader.getPage).toHaveBeenCalledTimes(2);
      expect(data.columns).toEqual([
        { name: "_id", type: "text" },
        { name: "_source", type: "json" },
      ]);
      expect(data.rows).toEqual([
        ["doc-2", '{"n":2}'],
        ["doc-3", '{"n":3}'],
      ]);
      expect(JSON.stringify(data)).not.toContain(token);
    });

    it("refuses _identity in columns, sort and filters as a name that is not a column", async () => {
      const refusal = async (input: Partial<McpReadTableInput>) => {
        const harness = withIndex();
        const outcome = await harness.tools.readTable({ ...target, ...input });
        expect(outcome.isError).toBe(true);
        expect(harness.reader.getPage).not.toHaveBeenCalled();
        return parse(outcome).error;
      };

      expect(await refusal({ columns: ["_id", "_identity"] })).toBe(
        '"columns" names no such column: ["_identity"]. The table\'s columns are ["_id","_source"].',
      );
      expect(await refusal({ sort: { column: "_identity" } })).toBe(
        'Cannot sort by "_identity": the table has no such column. The table\'s columns are ["_id","_source"].',
      );
      expect(
        await refusal({
          filters: [{ column: "_identity", operator: "eq", value: token }],
        }),
      ).toBe("[RapiDB Filter] Unknown filter column _identity.");
    });

    it("leaves _identity out of describe_table, its key index included", async () => {
      const harness = createHarness([connection("elasticsearch")]);
      harness.driver.describeColumns.mockResolvedValue(columns);
      harness.driver.getIndexes.mockResolvedValue([
        {
          name: "people_id_idx",
          columns: ["_id", "_identity"],
          unique: true,
          primary: true,
        },
      ]);

      const data = parse(await harness.tools.describeTable(target));

      expect(
        (data.columns as Array<{ name: string }>).map(({ name }) => name),
      ).toEqual(["_id", "_source"]);
      expect(data.indexes).toEqual([
        {
          name: "people_id_idx",
          columns: ["_id"],
          unique: true,
          primary: true,
        },
      ]);
    });

    it("keeps a column named _identity on other engines", async () => {
      const harness = createHarness([connection("pg")]);
      harness.reader.getPage.mockResolvedValue({
        columns: [{ name: "_identity", type: "text", nativeType: "text" }],
        rows: [{ _identity: "kept" }],
        totalCount: 1,
      });

      const data = parse(
        await harness.tools.readTable({ ...target, connectionId: "pg-1" }),
      );

      expect(data.rows).toEqual([["kept"]]);
    });
  });

  it("returns only own schemaless fields and checks their presence in rows", async () => {
    const harness = createHarness([connection("mongodb")]);
    harness.reader.getColumns.mockResolvedValue([column("_id", ["eq"])]);
    harness.reader.getPage.mockResolvedValue({
      columns: [],
      rows: [
        { _id: "a", present: 3 },
        { _id: "b", constructor: "own" },
      ],
      totalCount: 2,
    });
    const result = parse(
      await harness.tools.readTable({
        connectionId: "mongodb-1",
        database: "app",
        schema: "app",
        table: "data",
        columns: ["constructor", "toString", "present"],
      }),
    );
    expect(result.rows).toEqual([
      [null, null, 3],
      ["own", null, null],
    ]);
    expect(result.notes).toEqual([
      expect.stringContaining('field(s) ["toString"]'),
    ]);
  });

  it("explains that in does not take an array even if it has two entries", async () => {
    const harness = createHarness([connection("pg")]);
    const outcome = await harness.tools.readTable({
      connectionId: "pg-1",
      database: "app",
      schema: "public",
      table: "users",
      filters: [{ column: "id", operator: "in", value: ["1", "2"] }],
    });
    expect(parse(outcome)).toEqual({
      error:
        'Filter on "id": "in" needs "value" to be one comma-separated string.',
    });
    expect(harness.reader.getPage).not.toHaveBeenCalled();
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
          skipCount: boolean,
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

    it("ends a DynamoDB walk at a page that is not full", async () => {
      const data = parse(
        await withCount("dynamodb", true).tools.readTable({
          ...target,
          connectionId: "dynamodb-1",
          offset: 20,
          pageSize: 10,
          includeTotalCount: true,
        }),
      );

      expect(data).toMatchObject({ rowCount: 5, hasMore: false });
      expect(data).not.toHaveProperty("nextOffset");
    });

    it("stops instead of emitting a non-advancing cursor for an empty page with a positive count", async () => {
      const harness = withCount("dynamodb");
      harness.reader.getPage.mockResolvedValue({
        columns: [],
        rows: [],
        totalCount: 1,
      });
      const data = parse(
        await harness.tools.readTable({
          ...target,
          connectionId: "dynamodb-1",
          includeTotalCount: true,
        }),
      );
      expect(data).toMatchObject({
        totalCount: 1,
        rowCount: 0,
        hasMore: false,
      });
      expect(data).not.toHaveProperty("nextOffset");
      expect(data.notes).toEqual([
        expect.stringContaining("count and page disagree"),
      ]);
    });

    it("uses fresh counts on both SQL and DynamoDB", async () => {
      for (const type of ["pg", "dynamodb"] as const) {
        const data = parse(
          await withCount(type).tools.readTable({
            ...target,
            connectionId: `${type}-1`,
            pageSize: 10,
            includeTotalCount: true,
          }),
        );
        expect(data).toMatchObject({
          totalCount: 10,
          rowCount: 10,
          hasMore: false,
        });
        expect(data).not.toHaveProperty("notes");
      }
    });
  });

  it.each([
    "mongodb",
    "dynamodb",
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

  it("returns the readable Redis rows and columns and names the non-UTF-8 keys left out", async () => {
    const harness = createHarness([connection("redis")]);
    const target = {
      connectionId: "redis-1",
      database: "app",
      schema: "app",
      table: "f7",
    };
    const keyColumn = {
      name: "key",
      type: "string",
      nativeType: "string",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      primaryKeyOrdinal: 1,
      filterable: true,
      filterOperators: ["eq"],
    };
    harness.driver.describeColumns.mockResolvedValue(
      Object.assign([keyColumn], { omittedBinaryKeys: true }),
    );
    harness.reader.getPage.mockResolvedValue({
      columns: [keyColumn],
      rows: [{ key: "f7:ok" }],
      totalCount: 1,
      omittedBinaryKeys: true,
    });
    const binaryNote = expect.stringMatching(
      /^One or more keys of this table have names that are not valid UTF-8 and were left out\. .*run_query with SCAN 0 MATCH <pattern> COUNT <n>.*RedisBinary\(0x…\).*GET "prefix:\\xff"/,
    );

    const described = parse(await harness.tools.describeTable(target));
    expect(described.columns).toEqual([
      expect.objectContaining({ name: "key" }),
    ]);
    expect(described.notes).toEqual([binaryNote]);

    const page = parse(
      await harness.tools.readTable({ ...target, includeTotalCount: true }),
    );
    expect(page.rows).toEqual([["f7:ok"]]);
    expect(page.totalCount).toBe(1);
    expect(page.notes).toEqual([binaryNote]);
  });

  it("withholds only the DynamoDB cursors of requests whose rows were cut", async () => {
    const harness = createHarness([connection("dynamodb")]);
    const firstKey = { pk: { S: "first" } };
    const secondKey = { pk: { S: "second" } };
    const countKey = { pk: { S: "count" } };
    harness.driver.query.mockResolvedValue({
      ...queryResult(["sk"], [["1"], ["2"], ["3"]]),
      responseMetadata: [
        { request: 1, LastEvaluatedKey: firstKey, Count: 1, ScannedCount: 1 },
        { request: 2, LastEvaluatedKey: secondKey, Count: 2, ScannedCount: 2 },
        {
          request: 3,
          Select: "COUNT",
          LastEvaluatedKey: countKey,
          Count: 2,
          ScannedCount: 2,
        },
      ],
    });
    const reply = parse(
      await harness.tools.runQuery({
        connectionId: "dynamodb-1",
        query: '{"TableName":"orders","Limit":2}',
        maxRows: 2,
      }),
    );
    expect(reply.rows).toEqual([["1"], ["2"]]);
    expect(reply.responseMetadata).toEqual([
      { request: 1, lastEvaluatedKey: firstKey, count: 1, scannedCount: 1 },
      { request: 2, count: 2, scannedCount: 2 },
      {
        request: 3,
        select: "COUNT",
        lastEvaluatedKey: countKey,
        count: 2,
        scannedCount: 2,
      },
    ]);
    expect(reply.notes).toEqual([
      expect.stringContaining("as ExclusiveStartKey"),
      expect.stringMatching(
        /^The DynamoDB continuation key of request 2 was withheld because this response omitted rows of it; .*smaller Limit/,
      ),
    ]);
  });

  it("withholds the DynamoDB cursor when the response byte budget clips rows", async () => {
    const harness = createHarness([connection("dynamodb")], {
      responseBytes: 6400,
      cellChars: 5000,
    });
    harness.driver.query.mockResolvedValue({
      ...queryResult(
        ["pk", "payload"],
        [
          ["a", "small"],
          ["b", "x".repeat(4000)],
        ],
      ),
      responseMetadata: [{ LastEvaluatedKey: { pk: { S: "b" } }, Count: 2 }],
    });

    const clipped = parse(
      await harness.tools.runQuery({
        connectionId: "dynamodb-1",
        query: '{"TableName":"orders","Limit":2}',
        maxRows: 2,
      }),
    );
    expect(clipped).toMatchObject({
      rows: [["a", "small"]],
      responseMetadata: [{ request: 1, count: 2 }],
      notes: [expect.stringContaining("reissue the same native page")],
    });
    expect(clipped.responseMetadata).toEqual([{ request: 1, count: 2 }]);
  });

  it("calls a DynamoDB count partial per request, and never a page of rows", async () => {
    const harness = createHarness([connection("dynamodb")]);
    const lastEvaluatedKey = { pk: { S: "next" } };
    harness.driver.query.mockResolvedValue({
      ...queryResult(["sk"], [["1"], ["2"]]),
      responseMetadata: [
        { request: 1, LastEvaluatedKey: lastEvaluatedKey, Count: 0 },
        {
          request: 2,
          Select: "COUNT",
          LastEvaluatedKey: lastEvaluatedKey,
          Count: 1,
          ScannedCount: 1,
        },
      ],
    });
    const reply = parse(
      await harness.tools.runQuery({
        connectionId: "dynamodb-1",
        query: '{"TableName":"orders"}',
      }),
    );
    expect(reply.truncated).toBe(true);
    expect(reply.truncationReasons).toEqual([
      expect.stringMatching(/^Request 2 counted one native page only/),
    ]);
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

  it("marks an Elasticsearch search that stopped early as partial, and an untracked total as unknown", async () => {
    const harness = createHarness([connection("elasticsearch")]);
    harness.driver.query.mockResolvedValue({
      ...queryResult(["_id"], [["a"]]),
      responseMetadata: [
        {
          request: 1,
          hits: { total: { value: 1, relation: "eq" } },
          terminated_early: true,
        },
      ],
    });
    const early = parse(
      await harness.tools.runQuery({
        connectionId: "elasticsearch-1",
        query: 'POST /docs/_search\n{"terminate_after":1}',
      }),
    );
    expect(early.truncated).toBe(true);
    expect(early.truncationReasons).toEqual([
      "Request 1 stopped early (terminate_after): Elasticsearch returned only the hits it collected before stopping, and its hit total counts only those, not every match. Send the search without terminate_after for all of them.",
    ]);
    expect(early.responseMetadata).toEqual([
      {
        request: 1,
        hits: { total: { value: 1, relation: "eq" } },
        terminatedEarly: true,
      },
    ]);

    harness.driver.query.mockResolvedValue({
      ...queryResult(["total"], [[null]]),
      responseMetadata: [{ request: 1, hits: { total: null } }],
    });
    const untracked = parse(
      await harness.tools.runQuery({
        connectionId: "elasticsearch-1",
        query: 'POST /docs/_search\n{"size":0,"track_total_hits":false}',
      }),
    );
    expect(untracked.notes).toEqual([
      'No document is returned: the hit total is unknown (in responseMetadata). A search with "size": 0 and no aggregations returns only that total.',
      'Request 1 did not count its hits ("track_total_hits": false): its hit total is unknown (null), not a count.',
    ]);
  });

  it("does not let a count-only Elasticsearch search in a script take a row from a later search", async () => {
    const esDriver = new ElasticsearchDriver(connection("elasticsearch"));
    const search = vi
      .fn()
      .mockResolvedValueOnce({
        timed_out: false,
        _shards: { failed: 0 },
        hits: { total: { value: 7, relation: "eq" }, hits: [] },
      })
      .mockResolvedValueOnce({
        timed_out: false,
        _shards: { failed: 0 },
        hits: {
          total: { value: 7, relation: "eq" },
          hits: [{ _id: "a", _index: "docs", _source: { v: 1 } }],
        },
      });
    Object.assign(esDriver as unknown as Record<string, unknown>, {
      client: { search },
      connected: true,
    });
    const scriptText =
      'POST /docs/_search\n{"size":0}\nPOST /docs/_search\n{"size":1}';
    const scriptResult = await esDriver.query(scriptText, undefined, {
      readOnly: true,
    });
    expect(search).toHaveBeenCalledTimes(2);

    const harness = createHarness([connection("elasticsearch")]);
    harness.driver.query.mockResolvedValue(scriptResult);
    const reply = parse(
      await harness.tools.runQuery({
        connectionId: "elasticsearch-1",
        query: scriptText,
        maxRows: 1,
      }),
    );
    const sets = reply.resultSets as Array<{
      columns: string[];
      rows: unknown[];
      truncated?: boolean;
    }>;
    expect(sets).toHaveLength(2);
    expect(sets[0]).toMatchObject({ columns: [], rows: [] });
    expect(sets[1].rows).toHaveLength(1);
    expect(sets[1].truncated).not.toBe(true);
    expect(reply.responseMetadata).toEqual([
      expect.objectContaining({ request: 1 }),
      expect.objectContaining({ request: 2 }),
    ]);
  });

  describe("notes and reasons about many requests", () => {
    const rows = Array.from({ length: 40 }, (_, n) => [`doc-${n}`]);
    const run = async (
      engine: "elasticsearch" | "dynamodb",
      metadata: Record<string, unknown>[],
    ) => {
      const harness = createHarness([connection(engine)]);
      harness.driver.query.mockResolvedValue({
        ...queryResult(["_id"], rows),
        responseMetadata: metadata,
      });
      const outcome = await harness.tools.runQuery({
        connectionId: `${engine}-1`,
        query:
          engine === "elasticsearch"
            ? "POST /docs/_search\n{}"
            : '{"TableName":"t"}',
      });
      expect(outcome.isError, outcome.text.slice(0, 300)).toBe(false);
      expect(Buffer.byteLength(outcome.text)).toBeLessThanOrEqual(
        MCP_LIMITS.responseBytes,
      );
      return parse(outcome);
    };

    it("states one note and one reason for 500 Elasticsearch requests, and keeps the rows", async () => {
      const reply = await run(
        "elasticsearch",
        Array.from({ length: 500 }, (_, n) => ({
          request: n + 1,
          hits: { total: null },
          terminated_early: true,
        })),
      );
      expect(reply.rows).toEqual(rows);
      expect(reply.notes).toContain(
        'Requests 1–500 did not count their hits ("track_total_hits": false): their hit totals are unknown (null), not counts.',
      );
      expect(reply.truncationReasons).toContain(
        "Requests 1–500 stopped early (terminate_after): Elasticsearch returned only the hits they collected before stopping, and their hit totals count only those, not every match. Send the searches without terminate_after for all of them.",
      );
    });

    it("names scattered requests compactly, up to a bound", async () => {
      const reply = await run(
        "elasticsearch",
        Array.from({ length: 500 }, (_, n) => ({
          request: n + 1,
          hits: { total: n % 2 === 0 ? null : 1 },
        })),
      );
      expect(reply.rows).toEqual(rows);
      expect(reply.notes).toContain(
        'Requests 1, 3, 5, 7, 9, 11, 13, 15, 17, 19 and 240 more did not count their hits ("track_total_hits": false): their hit totals are unknown (null), not counts.',
      );
    });

    it("states one reason for 500 DynamoDB counts of one page", async () => {
      const reply = await run(
        "dynamodb",
        Array.from({ length: 500 }, (_, n) => ({
          request: n + 1,
          Select: "COUNT",
          Count: n,
          ScannedCount: n + 1,
          LastEvaluatedKey: { pk: { S: `k${n}` } },
        })),
      );
      expect(
        (reply.truncationReasons as string[]).filter((reason) =>
          reason.includes("counted one native page only"),
        ),
      ).toEqual([
        expect.stringMatching(
          /^Requests 1–500 counted one native page only: their counts \(count and scannedCount in responseMetadata\) are not totals\. DynamoDB stopped/,
        ),
      ]);
    });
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

  it("leaves a sort column of other engines as text", async () => {
    const harness = createHarness([connection("mongodb")]);
    harness.driver.query.mockResolvedValue({
      ...queryResult(["sort"], [["[1]"]]),
      columnMeta: [{ category: null, nativeType: "search_after" }],
    });
    const reply = parse(
      await harness.tools.runQuery({
        connectionId: "mongodb-1",
        query: "db.items.find({})",
      }),
    );
    expect(reply.rows).toEqual([["[1]"]]);
  });

  it("keeps native DynamoDB metadata before rows and says when a record cannot fit", async () => {
    const harness = createHarness([connection("dynamodb")], {
      responseBytes: 5200,
    });
    const lastEvaluatedKey = { pk: { S: "next" } };
    const unprocessedKeys = { orders: { Keys: [{ pk: { N: "7" } }] } };
    harness.driver.query.mockResolvedValue({
      ...queryResult(["n"], []),
      responseMetadata: [
        {
          request: 1,
          Select: "COUNT",
          LastEvaluatedKey: lastEvaluatedKey,
          Count: 0,
          ScannedCount: 1,
        },
        { request: 2, UnprocessedKeys: unprocessedKeys },
        { request: 3, LastEvaluatedKey: { pk: { S: "w".repeat(3000) } } },
      ],
    });
    const reply = await harness.tools.runQuery({
      connectionId: "dynamodb-1",
      query: '{"TableName":"orders"}',
    });
    expect(reply.isError).toBe(false);
    expect(parse(reply)).toMatchObject({
      rowCount: 0,
      truncated: true,
      responseMetadata: [
        {
          request: 1,
          select: "COUNT",
          lastEvaluatedKey,
          count: 0,
          scannedCount: 1,
        },
        { request: 2, unprocessedKeys },
      ],
      truncationReasons: [
        expect.stringContaining("metadata did not fit"),
        expect.stringContaining(
          "Request 1 counted one native page only: count 0 (scannedCount 1) is not the total.",
        ),
      ],
    });
  });
});
