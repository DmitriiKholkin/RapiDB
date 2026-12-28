import { afterEach, describe, expect, it, vi } from "vitest";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import {
  createDriverTimeoutSettingsSnapshot,
  createTimeoutAwareDriver,
} from "../../src/extension/dbDrivers/timeout";

const harness = vi.hoisted(() => ({ createPool: vi.fn() }));
vi.mock("oracledb", () => ({ default: { createPool: harness.createPool } }));

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

function createPool() {
  const connection = {
    callTimeout: 0,
    ping: vi.fn(async (): Promise<void> => undefined),
    execute: vi.fn(),
    rollback: vi.fn(async (): Promise<void> => undefined),
    close: vi.fn(async (): Promise<void> => undefined),
  };
  const pool = {
    connectionsOpen: 1,
    connectionsInUse: 0,
    getConnection: vi.fn(async () => connection),
    close: vi.fn(async (): Promise<void> => undefined),
  };
  harness.createPool.mockResolvedValueOnce(pool);
  return { pool, connection };
}

function createDriver() {
  return new OracleDriver({ id: "oracle", name: "Oracle", type: "oracle" });
}

async function flushMicrotasks() {
  for (let i = 0; i < 30; i++) await Promise.resolve();
}

afterEach(() => {
  harness.createPool.mockReset();
  vi.useRealTimers();
});

it("preserves an Oracle trigger error after rollback so its write remains unknown", async () => {
  const { connection } = createPool();
  const driver = createDriver();
  const error = Object.assign(
    new Error(
      "ORA-20001: trigger refused insert\nORA-06512: at \"APP.AUDIT_TRIGGER\", line 7\nORA-04088: error during execution of trigger 'APP.AUDIT_TRIGGER'",
    ),
    { errorNum: 20_001, code: "ORA-20001" },
  );
  const insert = "INSERT INTO users (id) VALUES (1)";
  connection.execute.mockImplementation(async (sql: string) => {
    if (sql === insert) throw error;
    return {};
  });
  await driver.connect();
  try {
    await expect(driver.runTransaction([{ sql: insert }])).rejects.toBe(error);
    expect(connection.rollback).toHaveBeenCalledOnce();
  } finally {
    await driver.disconnect();
  }
});

it.each([
  ["no trigger", async () => ({ rows: [] }), true],
  [
    "an unreadable trigger list",
    async () => {
      throw new Error("ORA-00942: table or view does not exist");
    },
    false,
  ],
] as const)("reports a rejected Oracle UPDATE on a table with %s as not executed only when no trigger can have written", async (_label, readTriggers, notExecuted) => {
  const { connection } = createPool();
  const { close } = connection;
  const driver = createDriver();
  const update = "UPDATE APP.T SET V = 500";
  connection.execute.mockImplementation(async (sql: string) => {
    if (sql === update) {
      throw Object.assign(
        new Error("ORA-02290: check constraint (APP.T_CK) violated"),
        { errorNum: 2290, code: "ORA-02290" },
      );
    }
    if (sql.includes("all_triggers")) return readTriggers();
    return {};
  });
  await driver.connect();
  try {
    const error = await driver
      .runTransaction([{ sql: update }], undefined, {
        mutationTargets: [
          { database: "", schema: "APP", table: "T", event: "UPDATE" },
        ],
      })
      .catch((reason: unknown) => reason);
    expect(isMutationNotExecutedError(error)).toBe(notExecuted);
    expect(String(error)).toContain("ORA-02290");
    expect(connection.rollback).toHaveBeenCalledOnce();
    // A failed trigger read must not return its session to the pool.
    expect(close).toHaveBeenCalledWith(
      ...(notExecuted ? [] : [{ drop: true }]),
    );
  } finally {
    await driver.disconnect();
  }
});

it.each([
  ["Y", 0],
  ["N", 1],
  [null, 1],
])("learns with the session setup that the table to write is temporary: %s", async (temporary, written) => {
  const { connection } = createPool();
  const driver = createDriver();
  const insert = "INSERT INTO APP.T VALUES (1)";
  const sent: string[] = [];
  connection.execute.mockImplementation(async (sql: string) => {
    sent.push(sql);
    return sql.includes(":temporary") ? { outBinds: { temporary } } : {};
  });
  await driver.connect();
  sent.length = 0;
  try {
    const error = await driver
      .runTransaction([{ sql: insert }], undefined, {
        mutationTargets: [
          { database: "", schema: "APP", table: "T", event: "INSERT" },
        ],
      })
      .catch((reason: unknown) => reason);
    expect(sent.filter((sql) => sql === insert)).toHaveLength(written);
    expect(sent).toHaveLength(1 + written);
    expect(isMutationNotExecutedError(error)).toBe(!written);
    if (!written) expect(String(error)).toContain("temporary table");
  } finally {
    await driver.disconnect();
  }
});

it("keeps a delete conflict found before any DML as not executed on a table with a trigger", async () => {
  const { connection } = createPool();
  const driver = createDriver();
  connection.execute.mockImplementation(async (sql: string) => {
    if (sql.includes("FOR UPDATE")) return { rows: [] };
    if (sql.includes("all_triggers")) return { rows: [[1]] };
    return {};
  });
  await driver.connect();
  try {
    const error = await driver
      .runTransaction(
        [
          {
            sql: "DELETE FROM APP.T WHERE ID = 1",
            guardedDelete: true,
            oracleDeleteRowLock: {
              sql: "SELECT 1 FROM APP.T WHERE ID = 1 FOR UPDATE",
              params: [],
            },
          },
        ],
        undefined,
        {
          mutationTargets: [
            { database: "", schema: "APP", table: "T", event: "DELETE" },
          ],
        },
      )
      .catch((reason: unknown) => reason);
    expect(isMutationNotExecutedError(error)).toBe(true);
    expect(
      connection.execute.mock.calls.some(([sql]) =>
        String(sql).startsWith("DELETE"),
      ),
    ).toBe(false);
  } finally {
    await driver.disconnect();
  }
});

it("keeps a guarded delete that matched no row as not executed when only row triggers exist", async () => {
  const { connection } = createPool();
  const driver = createDriver();
  const triggerQueries: string[] = [];
  connection.execute.mockImplementation(async (sql: string) => {
    if (sql.startsWith("DELETE")) return { rowsAffected: 0 };
    if (sql.includes("all_triggers")) {
      triggerQueries.push(sql);
      // The table has only a BEFORE EACH ROW trigger.
      return { rows: sql.includes("EACH ROW") ? [] : [[1]] };
    }
    return {};
  });
  await driver.connect();
  try {
    const error = await driver
      .runTransaction(
        [{ sql: "DELETE FROM APP.T WHERE ID = 1", guardedDelete: true }],
        undefined,
        {
          mutationTargets: [
            { database: "", schema: "APP", table: "T", event: "DELETE" },
          ],
        },
      )
      .catch((reason: unknown) => reason);
    expect(isMutationNotExecutedError(error)).toBe(true);
    expect(triggerQueries).toHaveLength(1);
  } finally {
    await driver.disconnect();
  }
});

it("reads the triggers of a table once for several rows inserted into it", async () => {
  const { connection } = createPool();
  const driver = createDriver();
  const triggerQueries: string[] = [];
  connection.execute.mockImplementation(async (sql: string) => {
    if (sql.startsWith("INSERT")) {
      throw Object.assign(new Error("ORA-00001: unique constraint violated"), {
        errorNum: 1,
        code: "ORA-00001",
      });
    }
    if (sql.includes("all_triggers")) {
      triggerQueries.push(sql);
      return { rows: [] };
    }
    return {};
  });
  await driver.connect();
  try {
    const target = {
      database: "",
      schema: "APP",
      table: "T",
      event: "INSERT",
    } as const;
    const error = await driver
      .runTransaction([{ sql: "INSERT INTO APP.T VALUES (1)" }], undefined, {
        mutationTargets: [target, { ...target }, { ...target }],
      })
      .catch((reason: unknown) => reason);
    expect(isMutationNotExecutedError(error)).toBe(true);
    expect(triggerQueries).toHaveLength(1);
  } finally {
    await driver.disconnect();
  }
});

describe("Oracle pending connection lifecycle", () => {
  it("disconnect before pool creation prevents a late connect", async () => {
    const driver = createDriver();
    const pending = driver.connect();
    const rejected = expect(pending).rejects.toThrow(/cancelled/i);
    await driver.disconnect();
    await rejected;
    expect(harness.createPool).not.toHaveBeenCalled();
    expect(driver.isConnected()).toBe(false);
  });

  it("can cancel a published attempt once without cancelling its replacement", async () => {
    const old = createPool();
    const driver = createDriver();
    const attempt = driver.connect();
    await attempt;
    await driver.cancelConnectionAttempt(attempt);
    expect(driver.isConnected()).toBe(false);
    const current = createPool();
    await driver.connect();
    await driver.cancelConnectionAttempt(attempt);
    expect(driver.isConnected()).toBe(true);
    expect(old.pool.close).toHaveBeenCalledExactlyOnceWith(0);
    expect(current.pool.close).not.toHaveBeenCalled();
    await driver.disconnect();
  });

  it("deduplicates concurrent pool creation and probes", async () => {
    const { pool } = createPool();
    const driver = createDriver();
    const first = driver.connect();
    const second = driver.connect();
    await flushMicrotasks();
    expect(harness.createPool).toHaveBeenCalledOnce();
    expect(second).toBe(first);
    await first;
    await driver.disconnect();
    expect(pool.close).toHaveBeenCalledExactlyOnceWith(0);
  });

  it.each([
    "createPool",
    "getConnection",
    "ping",
    "release",
  ] as const)("disconnect fences pending %s and late cleanup cannot close a new pool", async (stage) => {
    const old = createPool();
    const creation = deferred<typeof old.pool>();
    const acquisition = deferred<typeof old.connection>();
    const probe = deferred<void>();
    const release = deferred<void>();
    if (stage === "createPool") {
      harness.createPool.mockReset().mockReturnValueOnce(creation.promise);
    } else if (stage === "getConnection") {
      old.pool.getConnection.mockReturnValue(acquisition.promise);
    } else if (stage === "ping") {
      old.connection.ping.mockReturnValue(probe.promise);
    } else {
      old.connection.close.mockReturnValue(release.promise);
    }
    const driver = createDriver();
    const pending = driver.connect();
    const rejected = expect(pending).rejects.toThrow(/cancelled/i);
    await flushMicrotasks();
    await driver.disconnect();
    if (stage !== "createPool") expect(old.pool.close).toHaveBeenCalledOnce();
    const current = createPool();
    await driver.connect();
    creation.resolve(old.pool);
    acquisition.resolve(old.connection);
    probe.resolve(undefined);
    release.resolve(undefined);
    await rejected;
    await driver.cancelConnectionAttempt(pending);
    expect(driver.isConnected()).toBe(true);
    expect(current.pool.close).not.toHaveBeenCalled();
    expect(old.pool.close).toHaveBeenCalledExactlyOnceWith(0);
    expect(old.connection.close).toHaveBeenCalledTimes(
      stage === "createPool" ? 0 : 1,
    );
    if (stage === "getConnection")
      expect(old.connection.ping).not.toHaveBeenCalled();
    await driver.disconnect();
    expect(current.pool.close).toHaveBeenCalledOnce();
  });

  it.each([
    "getConnection",
    "ping",
  ] as const)("timeout closes the pool while %s never settles, and late failure preserves reconnect", async (stage) => {
    vi.useFakeTimers();
    const old = createPool();
    const stalled = deferred<never>();
    if (stage === "getConnection")
      old.pool.getConnection.mockReturnValue(stalled.promise);
    else old.connection.ping.mockReturnValue(stalled.promise);
    const driver = createDriver();
    const wrapped = createTimeoutAwareDriver(driver, () =>
      createDriverTimeoutSettingsSnapshot({ connectionTimeoutSeconds: 1 }),
    );
    const rejected = expect(wrapped.connect()).rejects.toThrow("timed out");
    await vi.advanceTimersByTimeAsync(1000);
    await rejected;
    expect(old.pool.close).toHaveBeenCalledExactlyOnceWith(0);
    const current = createPool();
    await wrapped.connect();
    stalled.reject(new Error("cancelled socket"));
    await flushMicrotasks();
    expect(driver.isConnected()).toBe(true);
    expect(current.pool.close).not.toHaveBeenCalled();
    expect(old.pool.close).toHaveBeenCalledOnce();
    await driver.disconnect();
  });

  it("wrapper eventually cleans a successful late pool creation without reconnect", async () => {
    vi.useFakeTimers();
    const { pool } = createPool();
    const creation = deferred<typeof pool>();
    harness.createPool.mockReset().mockReturnValueOnce(creation.promise);
    const driver = createDriver();
    const wrapped = createTimeoutAwareDriver(driver, () =>
      createDriverTimeoutSettingsSnapshot({ connectionTimeoutSeconds: 1 }),
    );
    const rejected = expect(wrapped.connect()).rejects.toThrow("timed out");
    await vi.advanceTimersByTimeAsync(1000);
    await rejected;
    creation.resolve(pool);
    await flushMicrotasks();
    expect(driver.isConnected()).toBe(false);
    expect(pool.close).toHaveBeenCalledExactlyOnceWith(0);
  });

  it("disconnect detaches a published pool before awaiting its close", async () => {
    const old = createPool();
    const driver = createDriver();
    await driver.connect();
    const closing = deferred<void>();
    old.pool.close.mockReturnValueOnce(closing.promise);
    const disconnect = driver.disconnect();
    const current = createPool();
    await driver.connect();
    closing.resolve(undefined);
    await disconnect;
    expect(driver.isConnected()).toBe(true);
    expect(old.pool.close).toHaveBeenCalledOnce();
    expect(current.pool.close).not.toHaveBeenCalled();
    await driver.disconnect();
  });

  // A statement that ends only when `answer` (the server's reply to a break)
  // or the closing of its socket settles it, as in node-oracledb Thin.
  async function runStatement(answersBreak: boolean) {
    const { pool, connection } = createPool();
    const statement = deferred<never>();
    const settle = (message: string) => statement.reject(new Error(message));
    const transport = {
      connected: true,
      forceDisconnect: vi.fn((reason: Error) => {
        transport.connected = false;
        // As the "close" event of a socket: later than the call itself.
        setTimeout(() =>
          settle(`NJS-500: connection was broken: ${reason.message}`),
        );
      }),
    };
    Object.assign(connection, {
      _impl: { nscon: transport },
      break: vi.fn(async () => {
        if (answersBreak) settle("ORA-01013: user requested cancel");
      }),
    });
    connection.execute.mockImplementation((sql: string) =>
      sql.includes("SLOW") ? statement.promise : Promise.resolve({}),
    );
    const driver = createDriver();
    await driver.connect();
    return { driver, pool, connection, transport };
  }

  it.each([
    ["query", "ORA-01013"],
    ["edit", "ORA-01013"],
  ])("disconnect settles a running %s with the server's answer, then closes the pool", async (kind, message) => {
    const { driver, pool, connection, transport } = await runStatement(true);
    const running =
      kind === "query"
        ? driver.query("UPDATE T SET SLOW = 1; UPDATE T SET LATER = 1")
        : driver.runTransaction([
            { sql: "UPDATE T SET SLOW = 1" },
            { sql: "UPDATE T SET LATER = 1" },
          ]);
    const rejected = expect(running).rejects.toThrow(message);
    await flushMicrotasks();
    await driver.disconnect();
    await rejected;
    expect(transport.forceDisconnect).not.toHaveBeenCalled();
    expect(connection.rollback).toHaveBeenCalledBefore(pool.close);
    expect(connection.close.mock.invocationCallOrder.at(-1)).toBeLessThan(
      pool.close.mock.invocationCallOrder[0],
    );
    expect(String(connection.execute.mock.calls)).not.toContain("LATER");
  });

  it("disconnect stays bounded and settles everything when the network is silent", async () => {
    vi.useFakeTimers();
    const { driver, pool, transport } = await runStatement(false);
    pool.close.mockReturnValue(new Promise(() => {}));
    // The user disconnected; the network did not "terminate unexpectedly".
    const running = expect(driver.query("SELECT SLOW FROM T")).rejects.toThrow(
      /^\[RapiDB\] The Oracle connection was closed by a disconnect/,
    );
    await flushMicrotasks();
    pool.getConnection.mockReturnValue(new Promise(() => {}));
    const waiting = expect(driver.query("SELECT 1 FROM T")).rejects.toThrow(
      "closed",
    );
    await flushMicrotasks();
    const disconnecting = driver.disconnect();
    await waiting;
    expect(transport.forceDisconnect).not.toHaveBeenCalled();
    const settled = vi.fn();
    void disconnecting.then(settled);
    vi.advanceTimersByTime(700);
    await flushMicrotasks();
    expect(transport.forceDisconnect).toHaveBeenCalledOnce();
    // Closed any earlier, the pool would take the socket's wake-up away.
    expect(pool.close).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    await running;
    expect(pool.close).toHaveBeenCalledOnce();
    // The connection manager waits 1.5 s for a disconnect.
    await vi.advanceTimersByTimeAsync(400);
    expect(settled).toHaveBeenCalledOnce();
    await disconnecting;
    expect(vi.getTimerCount()).toBe(0);
  });
});
