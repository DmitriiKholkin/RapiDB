import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  isMutationNotExecutedError,
  mutationNotSent,
} from "../../src/extension/dbDrivers/mutationExecutionState";
import type { DriverTimeoutSettingsProvider } from "../../src/extension/dbDrivers/timeout";
import type {
  IDBDriver,
  QueryExecutionOptions,
} from "../../src/extension/dbDrivers/types";
import { DEFAULT_DRIVER_ENTITY_MANIFEST } from "../../src/extension/dbDrivers/types";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";
import { MockEventEmitter } from "../support/mockVscode";

const REFUSED = "The database server refused the connection.";
const UNREACHABLE =
  "The database server is unreachable: the network path to it is unavailable.";
const NOT_RESPONDING =
  "The database server is not responding: a new connection could not be opened within 10 seconds.";

const OUTCOME_UNKNOWN =
  "Mutation outcome may be unknown. Refresh and verify the data before retrying.";

type Connect = () => Promise<void>;
type Query = () => Promise<unknown>;

const connectBehaviors: Connect[] = [];
let queryBehavior: Query = async () => ({
  columns: [],
  rows: [],
  rowCount: 0,
  executionTimeMs: 0,
});
let transactionBehavior: () => Promise<void> = async () => undefined;
const drivers: FakeDriver[] = [];

function networkError(code: string, message: string): Error {
  return Object.assign(new Error(message), { code });
}

function backendKilled(): Error {
  return Object.assign(
    new Error("terminating connection due to administrator command"),
    { code: "57P01", severity: "FATAL" },
  );
}

function never<T>(): Promise<T> {
  return new Promise<T>(() => undefined);
}

class FakeDriver {
  connected = false;
  disconnectCalls = 0;
  readonly lossListeners = new Set<(error: unknown) => void>();
  private readonly connectBehavior: Connect | undefined;

  constructor(
    readonly config: { id: string },
    readonly timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
  ) {
    this.connectBehavior = connectBehaviors.shift();
    drivers.push(this);
  }

  async connect(): Promise<void> {
    await this.connectBehavior?.();
    this.connected = true;
  }

  async disconnect(): Promise<void> {
    this.disconnectCalls += 1;
    this.connected = false;
  }

  isConnected(): boolean {
    return this.connected;
  }

  onDidLoseConnection(listener: (error: unknown) => void) {
    this.lossListeners.add(listener);
    return { dispose: () => this.lossListeners.delete(listener) };
  }

  reportLoss(error: unknown): void {
    for (const listener of [...this.lossListeners]) listener(error);
  }

  getCapabilities() {
    return { tabularRead: "sql" };
  }

  getEntityManifest() {
    return DEFAULT_DRIVER_ENTITY_MANIFEST;
  }

  async listDatabases() {
    return [{ name: "app", schemas: [] }];
  }

  query(): Promise<unknown> {
    return queryBehavior();
  }

  runTransaction(): Promise<void> {
    return transactionBehavior();
  }
}

function driverFactory() {
  return {
    DynamoDBDriver: FakeDriver,
    ElasticsearchDriver: FakeDriver,
    MSSQLDriver: FakeDriver,
    MongoDBDriver: FakeDriver,
    MySQLDriver: FakeDriver,
    OracleDriver: FakeDriver,
    PostgresDriver: FakeDriver,
    RedisDriver: FakeDriver,
    SQLiteDriver: FakeDriver,
  };
}

vi.mock("vscode", () => ({
  EventEmitter: MockEventEmitter,
  ProgressLocation: { Window: 10 },
  window: {},
}));
vi.mock("../../src/extension/dbDrivers/dynamodb", driverFactory);
vi.mock("../../src/extension/dbDrivers/elasticsearch", driverFactory);
vi.mock("../../src/extension/dbDrivers/mssql", driverFactory);
vi.mock("../../src/extension/dbDrivers/mongodb", driverFactory);
vi.mock("../../src/extension/dbDrivers/mysql", driverFactory);
vi.mock("../../src/extension/dbDrivers/oracle", driverFactory);
vi.mock("../../src/extension/dbDrivers/postgres", driverFactory);
vi.mock("../../src/extension/dbDrivers/redis", driverFactory);
vi.mock("../../src/extension/dbDrivers/sqlite", driverFactory);

beforeEach(() => {
  connectBehaviors.length = 0;
  drivers.length = 0;
  queryBehavior = async () => ({
    columns: [],
    rows: [],
    rowCount: 0,
    executionTimeMs: 0,
  });
  transactionBehavior = async () => undefined;
  vi.resetModules();
});

afterEach(() => {
  vi.useRealTimers();
});

async function connectedManager() {
  const { ConnectionManager } = await import(
    "../../src/extension/connectionManager"
  );
  const store = new FakeConnectionManagerStore();
  store.setConnections([
    {
      id: "conn-1",
      name: "Primary",
      type: "pg",
      host: "db.internal",
      database: "app",
      username: "postgres",
    },
  ]);
  const manager = new ConnectionManager(
    createExtensionContextStub() as never,
    store,
  );
  const disconnected = vi.fn();
  manager.onDidDisconnect(disconnected);
  await manager.connectTo("conn-1");
  const driver = manager.getDriver("conn-1") as IDBDriver;
  return { manager, driver, disconnected, session: drivers[0] };
}

describe("connection loss detection", () => {
  it("disconnects a connection whose operation failed because the network is gone", async () => {
    const { manager, driver, disconnected, session } = await connectedManager();
    const failure = networkError("EADDRNOTAVAIL", "read EADDRNOTAVAIL");
    queryBehavior = async () => {
      throw failure;
    };

    await expect(driver.query("SELECT 1")).rejects.toBe(failure);

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(manager.isConnected("conn-1")).toBe(false);
    expect(session.disconnectCalls).toBe(1);
    expect(manager.getConnectionLoss("conn-1")).toMatchObject({
      summary: UNREACHABLE,
      detail: "read EADDRNOTAVAIL",
    });
  });

  it("disconnects once when several operations fail together", async () => {
    const { driver, disconnected, session } = await connectedManager();
    queryBehavior = async () => {
      throw networkError("ECONNRESET", "read ECONNRESET");
    };
    connectBehaviors.push(async () => {
      throw networkError("ECONNREFUSED", "connect ECONNREFUSED 10.0.0.5:5432");
    });

    await Promise.allSettled([
      driver.query("SELECT 1"),
      driver.query("SELECT 2"),
      driver.query("SELECT 3"),
    ]);
    session.reportLoss(networkError("ECONNRESET", "read ECONNRESET"));

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(disconnected).toHaveBeenCalledOnce();
    expect(session.disconnectCalls).toBe(1);
  });

  it("keeps the connection after an ordinary error while the driver reports itself disconnected", async () => {
    const { manager, driver, disconnected, session } = await connectedManager();
    queryBehavior = async () => {
      throw Object.assign(new Error('syntax error at or near "SELEC"'), {
        code: "42601",
      });
    };
    const isConnected = vi.spyOn(session, "isConnected").mockReturnValue(false);

    await expect(driver.query("SELEC 1")).rejects.toThrow("syntax error");
    await new Promise((resolve) => setTimeout(resolve, 20));
    isConnected.mockRestore();

    expect(disconnected).not.toHaveBeenCalled();
    expect(manager.isConnected("conn-1")).toBe(true);
  });

  it("keeps the connection when a suspected loss turns out to be one session, and shows the error as it is", async () => {
    const { manager, driver, disconnected, session } = await connectedManager();
    queryBehavior = async () => {
      throw backendKilled();
    };

    await expect(driver.query("SELECT 1")).rejects.toThrow(
      /^terminating connection due to administrator command$/,
    );
    session.reportLoss(backendKilled());
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(drivers).toHaveLength(3);
    expect(disconnected).not.toHaveBeenCalled();
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(manager.getConnectionLoss("conn-1")).toBeUndefined();
  });

  it("disconnects after a suspected loss when the server no longer accepts connections", async () => {
    const { manager, driver, disconnected } = await connectedManager();
    queryBehavior = async () => {
      throw backendKilled();
    };
    connectBehaviors.push(async () => {
      throw networkError("ECONNREFUSED", "connect ECONNREFUSED 10.0.0.5:5432");
    });

    await expect(driver.query("SELECT 1")).rejects.toThrow(
      `${REFUSED} Details: terminating connection due to administrator command`,
    );

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(manager.getConnectionLoss("conn-1")).toMatchObject({
      summary: REFUSED,
      detail: "terminating connection due to administrator command",
    });
  });

  it("keeps a write that was not executed marked as such when the check explains the loss", async () => {
    const { driver } = await connectedManager();
    transactionBehavior = async () => {
      throw mutationNotSent(backendKilled());
    };
    connectBehaviors.push(async () => {
      throw networkError("ECONNREFUSED", "connect ECONNREFUSED 10.0.0.5:5432");
    });

    const write = driver.runTransaction([], undefined, undefined);

    await expect(write).rejects.toSatisfy(isMutationNotExecutedError);
    await expect(write).rejects.toThrow(REFUSED);
  });

  it("disconnects after a suspected loss reported while idle only when the check fails", async () => {
    const { manager, disconnected, session } = await connectedManager();
    connectBehaviors.push(async () => {
      throw networkError("ECONNREFUSED", "connect ECONNREFUSED 10.0.0.5:5432");
    });

    session.reportLoss(backendKilled());
    session.reportLoss(backendKilled());

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(drivers).toHaveLength(2);
    expect(manager.getConnectionLoss("conn-1")).toMatchObject({
      summary: REFUSED,
    });
  });

  it("checks the connection on request and records what it finds", async () => {
    const { manager, disconnected } = await connectedManager();
    connectBehaviors.push(async () => {
      throw networkError(
        "EADDRNOTAVAIL",
        "connect EADDRNOTAVAIL 10.0.0.5:5432",
      );
    });

    await expect(manager.checkConnection("conn-1")).resolves.toMatchObject({
      summary: UNREACHABLE,
    });
    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
  });

  it("watches each chunk of a table export and tableExists like other reads", async () => {
    const { watchConnectionLoss } = await import(
      "../../src/extension/dbDrivers/connectionLossWatch"
    );
    vi.useFakeTimers();
    const unreachable = new (
      await import("../../src/extension/utils/connectionLoss")
    ).ConnectionLossError(UNREACHABLE, "connect EADDRNOTAVAIL 10.0.0.5:5432");
    const lost = vi.fn();
    const watched = watchConnectionLoss(
      {
        async *exportTableChunks() {
          yield { rows: [1] };
          await never();
        },
        async *readTablePageChunks() {
          yield { rows: [1] };
          throw networkError("EHOSTUNREACH", "read EHOSTUNREACH");
        },
        tableExists: () => never<boolean>(),
      },
      {
        onLost: lost,
        checkReachable: async () => unreachable,
        checkEveryMs: 10_000,
      },
    );

    const exported = watched.exportTableChunks()[Symbol.asyncIterator]();
    await expect(exported.next()).resolves.toEqual({
      done: false,
      value: { rows: [1] },
    });
    const hung = exported.next().catch((error: unknown) => error);
    const exists = watched.tableExists().catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(await hung).toBe(unreachable);
    expect(await exists).toBe(unreachable);

    const chunks: unknown[] = [];
    await expect(
      (async () => {
        for await (const chunk of watched.readTablePageChunks()) {
          chunks.push(chunk);
        }
      })(),
    ).rejects.toThrow("read EHOSTUNREACH");
    expect(chunks).toEqual([{ rows: [1] }]);
    expect(lost).toHaveBeenCalledTimes(3);
  });

  it("still rejects the operation when the loss handler throws", async () => {
    const { watchConnectionLoss } = await import(
      "../../src/extension/dbDrivers/connectionLossWatch"
    );
    const failure = networkError("ECONNRESET", "read ECONNRESET");
    const watched = watchConnectionLoss(
      {
        query: async () => {
          throw failure;
        },
      },
      {
        onLost: () => {
          throw new Error("handler failed");
        },
        checkReachable: async () => undefined,
        checkEveryMs: 10_000,
      },
    );

    await expect(watched.query()).rejects.toBe(failure);
  });

  it("stops listening to a driver once its session is disconnected", async () => {
    const { manager, session } = await connectedManager();

    await manager.disconnectFrom("conn-1");

    expect(session.lossListeners.size).toBe(0);
  });

  it("keeps the connection after an ordinary database error", async () => {
    const { manager, driver, disconnected } = await connectedManager();
    queryBehavior = async () => {
      throw Object.assign(new Error('relation "x" does not exist'), {
        code: "42P01",
      });
    };

    await expect(driver.query("SELECT * FROM x")).rejects.toThrow(
      'relation "x" does not exist',
    );
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(disconnected).not.toHaveBeenCalled();
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(manager.getConnectionLoss("conn-1")).toBeUndefined();
  });

  it("disconnects when a driver reports a closed session and the server no longer accepts connections", async () => {
    const { manager, disconnected, session } = await connectedManager();
    connectBehaviors.push(async () => {
      throw networkError("ECONNREFUSED", "connect ECONNREFUSED 10.0.0.5:5432");
    });

    session.reportLoss(new Error("Connection terminated unexpectedly"));

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(manager.isConnected("conn-1")).toBe(false);
    expect(manager.getConnectionLoss("conn-1")).toMatchObject({
      summary: REFUSED,
      detail: "Connection terminated unexpectedly",
    });
  });

  it.each([
    [
      "an idle pooled session the server closed",
      "PROTOCOL_CONNECTION_LOST",
      "Connection lost: The server closed the connection.",
    ],
    ["a session reset by a proxy", "ECONNRESET", "read ECONNRESET"],
  ])("keeps the connection after %s while the server still accepts connections", async (_label, code, message) => {
    const { manager, driver, disconnected, session } = await connectedManager();
    queryBehavior = async () => {
      throw networkError(code, message);
    };

    session.reportLoss(networkError(code, message));
    await expect(driver.query("SELECT 1")).rejects.toThrow(message);
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(drivers.length).toBeGreaterThan(1);
    expect(disconnected).not.toHaveBeenCalled();
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(manager.getConnectionLoss("conn-1")).toBeUndefined();
  });

  it("disconnects when the check reaches a PostgreSQL server that is shutting down", async () => {
    const { manager, disconnected, session } = await connectedManager();
    connectBehaviors.push(async () => {
      throw Object.assign(new Error("the database system is shutting down"), {
        code: "57P03",
        severity: "FATAL",
      });
    });

    session.reportLoss(backendKilled());

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(manager.getConnectionLoss("conn-1")).toMatchObject({
      summary: REFUSED,
      detail: "terminating connection due to administrator command",
    });
  });

  it("disconnects at once when the network path to the server is gone", async () => {
    const { disconnected, session } = await connectedManager();

    session.reportLoss(networkError("EADDRNOTAVAIL", "read EADDRNOTAVAIL"));

    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(drivers).toHaveLength(1);
  });

  it("ignores a drop reported by a driver that is no longer the live session", async () => {
    const { manager, disconnected, session } = await connectedManager();
    await manager.disconnectFrom("conn-1");
    await manager.connectTo("conn-1");
    disconnected.mockClear();

    session.reportLoss(new Error("Connection terminated unexpectedly"));
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(disconnected).not.toHaveBeenCalled();
    expect(manager.isConnected("conn-1")).toBe(true);
  });

  it("closes a connection check that is still opening when RapiDB shuts down", async () => {
    const { manager, session } = await connectedManager();
    connectBehaviors.push(() => never());

    session.reportLoss(networkError("ECONNRESET", "read ECONNRESET"));
    await vi.waitFor(() => expect(drivers).toHaveLength(2));
    const probe = drivers[1];
    expect(probe?.disconnectCalls).toBe(0);

    await manager.dispose();

    expect(probe?.disconnectCalls).toBe(1);
  });

  it("forgets an earlier loss after a successful reconnect", async () => {
    const { manager, session } = await connectedManager();
    session.reportLoss(networkError("ENETUNREACH", "read ENETUNREACH"));
    await vi.waitFor(() => expect(manager.isConnected("conn-1")).toBe(false));

    await manager.connectTo("conn-1");

    expect(manager.getConnectionLoss("conn-1")).toBeUndefined();
  });

  it("stops waiting for a hung query when a connection check cannot reach the server", async () => {
    const { manager, driver, disconnected } = await connectedManager();
    vi.useFakeTimers();
    queryBehavior = never;
    connectBehaviors.push(async () => {
      throw networkError(
        "EADDRNOTAVAIL",
        "connect EADDRNOTAVAIL 10.0.0.5:5432",
      );
    });
    const outcome = driver.query("SELECT pg_sleep(600)").then(
      () => "resolved",
      (error: Error) => error.message,
    );

    await vi.advanceTimersByTimeAsync(10_000);

    expect(await outcome).toBe(
      `${UNREACHABLE} Details: connect EADDRNOTAVAIL 10.0.0.5:5432 ${OUTCOME_UNKNOWN}`,
    );
    await vi.waitFor(() =>
      expect(disconnected).toHaveBeenCalledExactlyOnceWith("conn-1"),
    );
    expect(manager.isConnected("conn-1")).toBe(false);
    expect(drivers[1]?.disconnectCalls).toBeGreaterThan(0);
  });

  it("treats a connection check that gets no answer as an unreachable server", async () => {
    const { manager, driver } = await connectedManager();
    vi.useFakeTimers();
    queryBehavior = never;
    connectBehaviors.push(never);
    const outcome = driver.query("SELECT 1").then(
      () => "resolved",
      (error: Error) => error.message,
    );

    await vi.advanceTimersByTimeAsync(20_000);

    expect(await outcome).toBe(`${NOT_RESPONDING} ${OUTCOME_UNKNOWN}`);
    await vi.waitFor(() => expect(manager.isConnected("conn-1")).toBe(false));
  });

  it("mentions a mutation only for SQL the user wrote, not for a generated table read", async () => {
    const { driver } = await connectedManager();
    // connectedManager() resets the modules, and with them this symbol.
    const { TABLE_PROJECTION } = await import(
      "../../src/extension/dbDrivers/types"
    );
    vi.useFakeTimers();
    queryBehavior = never;
    connectBehaviors.push(never);
    const run = (options?: QueryExecutionOptions) =>
      driver
        .query("SELECT 1", undefined, options)
        .catch((error: Error) => error.message);
    const outcomes = Promise.all([
      run({ [TABLE_PROJECTION]: "page" }),
      run({ [TABLE_PROJECTION]: "number" }),
      run({ readOnly: true }),
    ]);

    await vi.advanceTimersByTimeAsync(20_000);

    expect(await outcomes).toEqual([
      NOT_RESPONDING,
      NOT_RESPONDING,
      `${NOT_RESPONDING} ${OUTCOME_UNKNOWN}`,
    ]);
  });

  it("does not stop a table write while it waits, even when the connection check fails", async () => {
    const { driver } = await connectedManager();
    vi.useFakeTimers();
    let finish!: () => void;
    transactionBehavior = () =>
      new Promise((resolve) => {
        finish = resolve;
      });
    connectBehaviors.push(async () => {
      throw networkError(
        "EADDRNOTAVAIL",
        "connect EADDRNOTAVAIL 10.0.0.5:5432",
      );
    });
    let settled = false;
    const pending = driver
      .runTransaction([], undefined, undefined)
      .finally(() => {
        settled = true;
      });

    await vi.advanceTimersByTimeAsync(30_000);
    expect(settled).toBe(false);
    expect(drivers).toHaveLength(1);

    finish();
    await expect(pending).resolves.toBeUndefined();
  });

  it("shares checks across staggered queries and stops both on a later outage", async () => {
    const { driver } = await connectedManager();
    vi.useFakeTimers();
    queryBehavior = never;
    const run = () =>
      driver.query("SELECT 1").catch((error: Error) => error.message);
    const first = run();
    await vi.advanceTimersByTimeAsync(5_000);
    const second = run();
    await vi.advanceTimersByTimeAsync(24_999);
    expect(drivers.slice(1)).toHaveLength(2);
    connectBehaviors.push(never);
    await vi.advanceTimersByTimeAsync(10_001);
    const message = `${NOT_RESPONDING} ${OUTCOME_UNKNOWN}`;
    expect(await Promise.all([first, second])).toEqual([message, message]);
    expect(drivers.slice(1)).toHaveLength(3);
  });

  it("keeps checking on a fixed cadence after a passing check", async () => {
    const { manager, driver } = await connectedManager();
    vi.useFakeTimers();
    queryBehavior = never;
    connectBehaviors.push(
      () => new Promise<void>((resolve) => setTimeout(resolve, 4_000)),
      never,
    );
    const outcome = driver.query("SELECT 1").then(
      () => "resolved",
      (error: Error) => error.message,
    );

    await vi.advanceTimersByTimeAsync(30_000);

    expect(await outcome).toBe(`${NOT_RESPONDING} ${OUTCOME_UNKNOWN}`);
    await vi.waitFor(() => expect(manager.isConnected("conn-1")).toBe(false));
  });

  it("keeps waiting for a slow query while the server still accepts connections", async () => {
    const { manager, driver, disconnected } = await connectedManager();
    vi.useFakeTimers();
    let finish!: (value: unknown) => void;
    queryBehavior = () =>
      new Promise((resolve) => {
        finish = resolve;
      });
    const pending = driver.query("SELECT pg_sleep(30)");

    await vi.advanceTimersByTimeAsync(25_000);
    finish({ columns: [], rows: [], rowCount: 0, executionTimeMs: 25_000 });

    await expect(pending).resolves.toMatchObject({ executionTimeMs: 25_000 });
    expect(disconnected).not.toHaveBeenCalled();
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(drivers.slice(1).length).toBeGreaterThan(0);
    for (const probe of drivers.slice(1)) {
      expect(probe.disconnectCalls).toBeGreaterThan(0);
    }
  });
});
