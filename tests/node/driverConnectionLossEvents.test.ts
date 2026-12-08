import { EventEmitter } from "node:events";
import { Query as PgQuery } from "pg";
import { afterEach, describe, expect, it, vi } from "vitest";

const timeoutSettingsProvider = () => ({
  connectionTimeoutSeconds: 7,
  dbOperationTimeoutSeconds: 42,
  connectionTimeoutMs: 7000,
  dbOperationTimeoutMs: 42000,
});

function networkError(code: string, message: string): Error {
  return Object.assign(new Error(message), { code });
}

afterEach(() => {
  vi.resetModules();
  vi.doUnmock("pg");
  vi.doUnmock("mssql");
  vi.doUnmock("mysql2/promise");
  vi.doUnmock("redis");
  vi.doUnmock("mongodb");
});

describe("driver connection loss events", () => {
  it("reports a PostgreSQL pool error as a lost connection", async () => {
    const pools: EventEmitter[] = [];
    class MockPool extends EventEmitter {
      readonly connect = vi.fn(async () => ({
        query: vi.fn(async () => ({ rows: [{ name: "app" }] })),
        release: vi.fn(),
      }));
      readonly end = vi.fn(async () => undefined);
      constructor() {
        super();
        pools.push(this);
      }
    }
    vi.doMock("pg", () => ({
      Query: PgQuery,
      Pool: MockPool,
      types: {
        setTypeParser: vi.fn(),
        getTypeParser: () => (value: string) => value,
      },
    }));
    const { PostgresDriver } = await import(
      "../../src/extension/dbDrivers/postgres"
    );
    const driver = new PostgresDriver(
      {
        id: "pg-1",
        name: "Postgres",
        type: "pg",
        host: "127.0.0.1",
        port: 5432,
        database: "app",
        username: "user",
        password: "secret",
      },
      timeoutSettingsProvider,
    );
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    await driver.connect();
    const failure = networkError("ECONNRESET", "read ECONNRESET");

    pools[0]?.emit(
      "error",
      Object.assign(
        new Error("terminating connection due to idle-session timeout"),
        {
          code: "57P05",
          severity: "FATAL",
        },
      ),
    );
    expect(lost).not.toHaveBeenCalled();

    const backendKilled = Object.assign(
      new Error("terminating connection due to administrator command"),
      { code: "57P01", severity: "FATAL" },
    );
    pools[0]?.emit("error", backendKilled);
    expect(lost).toHaveBeenLastCalledWith(backendKilled);

    pools[0]?.emit("error", failure);

    expect(lost).toHaveBeenCalledTimes(2);
    expect(lost).toHaveBeenLastCalledWith(failure);
    expect(driver.isConnected()).toBe(false);
  });

  it.each([
    ["a network failure", networkError("ESOCKET", "Connection lost"), 1],
    [
      "an unrelated pool error",
      Object.assign(new Error("Login failed"), { code: "ELOGIN" }),
      0,
    ],
  ])("reports an MSSQL pool error only for %s", async (_label, failure, calls) => {
    const pools: EventEmitter[] = [];
    class MockConnectionPool extends EventEmitter {
      readonly connect = vi.fn(async () => this);
      readonly close = vi.fn(async () => undefined);
      readonly connected = true;
      constructor() {
        super();
        pools.push(this);
      }
    }
    vi.doMock("mssql", () => ({ ConnectionPool: MockConnectionPool }));
    const { MSSQLDriver } = await import("../../src/extension/dbDrivers/mssql");
    const driver = new MSSQLDriver(
      {
        id: "mssql-1",
        name: "MSSQL",
        type: "mssql",
        host: "127.0.0.1",
        port: 1433,
        database: "app",
        username: "sa",
        password: "secret",
      },
      timeoutSettingsProvider,
    );
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    await driver.connect();

    pools[0]?.emit("error", failure);

    expect(lost).toHaveBeenCalledTimes(calls);
  });

  it("reports a fatal MySQL connection error as a lost connection", async () => {
    const pool = Object.assign(new EventEmitter(), {
      getConnection: vi.fn(async () => ({ release: vi.fn() })),
      end: vi.fn(async () => undefined),
      query: vi.fn(async () => [[{ Database: "app" }], []]),
    });
    vi.doMock("mysql2/promise", () => ({ createPool: vi.fn(() => pool) }));
    const { MySQLDriver } = await import("../../src/extension/dbDrivers/mysql");
    const driver = new MySQLDriver(
      {
        id: "mysql-1",
        name: "MySQL",
        type: "mysql",
        host: "127.0.0.1",
        port: 3306,
        database: "app",
        username: "user",
        password: "secret",
      },
      timeoutSettingsProvider,
    );
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    await driver.connect();
    const connection = Object.assign(new EventEmitter(), {
      query: vi.fn(),
    });
    pool.emit("connection", connection);
    const failure = Object.assign(
      new Error("Connection lost: The server closed the connection."),
      { code: "PROTOCOL_CONNECTION_LOST", fatal: true },
    );

    connection.emit("error", failure);

    expect(lost).toHaveBeenCalledExactlyOnceWith(failure);
  });

  it("hands a Redis network error on so RapiDB can check the connection, but not a reply or a closed client's error", async () => {
    const clients: EventEmitter[] = [];
    vi.doMock("redis", () => ({
      createClient: vi.fn(() => {
        const client = Object.assign(new EventEmitter(), {
          isReady: true,
          connect: vi.fn(async () => undefined),
          select: vi.fn(async () => undefined),
          quit: vi.fn(async () => undefined),
          destroy: vi.fn(),
        });
        clients.push(client);
        return client;
      }),
    }));
    const { RedisDriver } = await import("../../src/extension/dbDrivers/redis");
    const config = {
      id: "redis-1",
      name: "Redis",
      type: "redis" as const,
      connectionUri: "redis://127.0.0.1:6379/0",
    };
    const live = new RedisDriver(config);
    const lost = vi.fn();
    live.onDidLoseConnection(lost);
    await live.connect();
    const failure = networkError("ECONNRESET", "read ECONNRESET");

    clients[0]?.emit("error", new Error("WRONGTYPE Operation against a key"));
    clients[0]?.emit("error", failure);
    clients[0]?.emit("end");

    expect(lost).toHaveBeenCalledExactlyOnceWith(failure);

    const closed = new RedisDriver(config);
    const notLost = vi.fn();
    closed.onDidLoseConnection(notLost);
    await closed.connect();
    await closed.disconnect();
    clients[1]?.emit("error", failure);
    clients[1]?.emit("end");

    expect(notLost).not.toHaveBeenCalled();
  });

  it("stops reporting to a listener once its subscription is disposed", async () => {
    const pools: EventEmitter[] = [];
    class MockConnectionPool extends EventEmitter {
      readonly connect = vi.fn(async () => this);
      readonly close = vi.fn(async () => undefined);
      readonly connected = true;
      constructor() {
        super();
        pools.push(this);
      }
    }
    vi.doMock("mssql", () => ({ ConnectionPool: MockConnectionPool }));
    const { MSSQLDriver } = await import("../../src/extension/dbDrivers/mssql");
    const driver = new MSSQLDriver(
      {
        id: "mssql-1",
        name: "MSSQL",
        type: "mssql",
        host: "127.0.0.1",
        port: 1433,
        database: "app",
        username: "sa",
        password: "secret",
      },
      timeoutSettingsProvider,
    );
    const lost = vi.fn();
    driver.onDidLoseConnection(lost).dispose();
    await driver.connect();

    pools[0]?.emit("error", networkError("ESOCKET", "Connection lost"));

    expect(lost).not.toHaveBeenCalled();
  });

  it("reports a MongoDB topology whose every server became unreachable", async () => {
    const clients: EventEmitter[] = [];
    vi.doMock("mongodb", async (importOriginal) => {
      const actual = await importOriginal<typeof import("mongodb")>();
      class MockMongoClient extends EventEmitter {
        constructor() {
          super();
          clients.push(this);
        }
        connect = vi.fn(async () => this);
        close = vi.fn(async () => undefined);
        db = vi.fn(() => ({
          listCollections: vi.fn(() => ({
            hasNext: vi.fn(async () => false),
            close: vi.fn(async () => undefined),
          })),
        }));
      }
      return { ...actual, MongoClient: MockMongoClient };
    });
    const { MongoDBDriver } = await import(
      "../../src/extension/dbDrivers/mongodb"
    );
    const driver = new MongoDBDriver({
      id: "mongo-1",
      name: "Mongo",
      type: "mongodb",
      host: "127.0.0.1",
      port: 27017,
      database: "app",
    });
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    await driver.connect();
    const failure = Object.assign(
      new Error("connection 3 to 10.0.0.5:27017 closed"),
      {
        name: "MongoNetworkError",
      },
    );
    const topology = (servers: Array<{ type: string; error?: Error }>) => ({
      newDescription: {
        servers: new Map(servers.map((server, index) => [`s${index}`, server])),
      },
    });

    clients[0]?.emit(
      "topologyDescriptionChanged",
      topology([{ type: "Unknown", error: failure }, { type: "RSSecondary" }]),
    );
    expect(lost).not.toHaveBeenCalled();

    clients[0]?.emit(
      "topologyDescriptionChanged",
      topology([
        { type: "Unknown", error: failure },
        { type: "Unknown", error: failure },
      ]),
    );
    expect(lost).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        name: "ConnectionLossError",
        summary: "The connection to the database server was lost.",
        detail: "connection 3 to 10.0.0.5:27017 closed",
        cause: failure,
        confirmed: false,
      }),
    );

    const refused = Object.assign(
      new Error("connect ECONNREFUSED 10.0.0.5:27017"),
      { name: "MongoNetworkError", cause: { code: "ECONNREFUSED" } },
    );
    lost.mockClear();
    clients[0]?.emit(
      "topologyDescriptionChanged",
      topology([
        { type: "Unknown", error: failure },
        { type: "Unknown", error: refused },
      ]),
    );
    expect(lost).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        summary: "The database server refused the connection.",
        detail: "connect ECONNREFUSED 10.0.0.5:27017",
        cause: refused,
        confirmed: true,
      }),
    );
  });
});
