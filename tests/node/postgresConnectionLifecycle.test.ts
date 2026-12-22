import { EventEmitter } from "node:events";
import { Client, DatabaseError } from "pg";
import { afterEach, describe, expect, it, vi } from "vitest";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { createTimeoutAwareDriver } from "../../src/extension/dbDrivers/timeout";

const harness = vi.hoisted(() => ({
  pools: [] as Array<{
    on: ReturnType<typeof vi.fn>;
    connect: ReturnType<typeof vi.fn>;
    end: ReturnType<typeof vi.fn>;
  }>,
}));

vi.mock("pg", async (importOriginal) => {
  const actual = await importOriginal<typeof import("pg")>();
  class MockPool {
    constructor() {
      const pool = harness.pools.shift();
      if (!pool) throw new Error("Unexpected PostgreSQL pool creation");
      return pool as never;
    }
  }
  return { ...actual, Pool: MockPool };
});

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

function createPool(name = "main") {
  const client = {
    query: vi.fn(async () => ({ rows: [{ name }] })),
    release: vi.fn(),
  };
  const pool = {
    on: vi.fn(),
    connect: vi.fn(async () => client),
    end: vi.fn(async (): Promise<void> => undefined),
  };
  harness.pools.push(pool);
  return { pool, client };
}

const drivers: PostgresDriver[] = [];
function createDriver(
  timeouts?: ConstructorParameters<typeof PostgresDriver>[1],
) {
  const driver = new PostgresDriver(
    {
      id: "lifecycle",
      name: "PG",
      type: "pg",
      database: "main",
    },
    timeouts,
  );
  drivers.push(driver);
  return driver;
}

async function flushMicrotasks() {
  for (let i = 0; i < 20; i++) await Promise.resolve();
}

afterEach(async () => {
  await Promise.all(
    drivers
      .splice(0)
      .map((driver) => driver.disconnect().catch(() => undefined)),
  );
  harness.pools.length = 0;
  vi.useRealTimers();
});

describe("B01 PostgreSQL pending connection lifecycle", () => {
  it.each([
    "connect",
    "probe",
  ] as const)("deduplicates parallel connect calls while %s is pending", async (stage) => {
    const { pool, client } = createPool();
    const acquisition = deferred<typeof client>();
    const probe = deferred<{ rows: Array<{ name: string }> }>();
    if (stage === "connect") pool.connect.mockReturnValue(acquisition.promise);
    else client.query.mockReturnValue(probe.promise);
    const driver = createDriver();
    const first = driver.connect();
    const second = driver.connect();
    expect(second).toBe(first);
    await flushMicrotasks();
    expect(pool.connect).toHaveBeenCalledOnce();
    expect(driver.isConnected()).toBe(false);
    acquisition.resolve(client);
    probe.resolve({ rows: [{ name: "main" }] });
    await Promise.all([first, second]);
    expect(driver.isConnected()).toBe(true);
    await driver.disconnect();
    expect(pool.end).toHaveBeenCalledOnce();
    expect(client.release).toHaveBeenCalledExactlyOnceWith();
  });

  it("disconnect invalidates a connect before pool creation", async () => {
    const { pool } = createPool();
    const driver = createDriver();
    const pending = driver.connect();
    const rejected = expect(pending).rejects.toThrow(
      "connection attempt cancelled",
    );
    await driver.disconnect();
    await rejected;
    expect(pool.connect).not.toHaveBeenCalled();
    expect(pool.end).not.toHaveBeenCalled();
    expect(driver.isConnected()).toBe(false);
  });

  it.each([
    "connect",
    "probe",
  ] as const)("disconnect closes a pending %s pool and fences its late success", async (stage) => {
    const { pool, client } = createPool();
    const acquisition = deferred<typeof client>();
    const probe = deferred<{ rows: Array<{ name: string }> }>();
    if (stage === "connect") pool.connect.mockReturnValue(acquisition.promise);
    else client.query.mockReturnValue(probe.promise);
    const driver = createDriver();
    const pending = driver.connect();
    const rejected = expect(pending).rejects.toThrow(
      "connection attempt cancelled",
    );
    await flushMicrotasks();
    expect(pool.connect).toHaveBeenCalledOnce();
    expect(client.query).toHaveBeenCalledTimes(stage === "probe" ? 1 : 0);
    await driver.disconnect();
    expect(pool.end).toHaveBeenCalledOnce();
    acquisition.resolve(client);
    probe.resolve({ rows: [{ name: "stale_database" }] });
    await rejected;
    expect(driver.isConnected()).toBe(false);
    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);
    expect(pool.end).toHaveBeenCalledOnce();
    if (stage === "connect") expect(client.query).not.toHaveBeenCalled();
    await expect(
      driver.describeTable("stale_database", "public", "items"),
    ).rejects.toThrow("not open");
  });

  it("initiates pending pool cleanup even when end waits for the probe client to be released", async () => {
    const { pool, client } = createPool();
    const probe = deferred<{ rows: Array<{ name: string }> }>();
    const ended = deferred<void>();
    client.query.mockReturnValue(probe.promise);
    pool.end.mockReturnValue(ended.promise);
    client.release.mockImplementation(() => ended.resolve(undefined));
    const driver = createDriver();
    const pending = driver.connect();
    const rejected = expect(pending).rejects.toThrow(
      "connection attempt cancelled",
    );
    await flushMicrotasks();
    const disconnect = driver.disconnect();
    await flushMicrotasks();
    expect(pool.end).toHaveBeenCalledOnce();
    expect(driver.isConnected()).toBe(false);
    probe.resolve({ rows: [{ name: "late" }] });
    await Promise.all([disconnect, rejected]);
    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);
    expect(pool.end).toHaveBeenCalledOnce();
  });

  it("cancels and discards an active query client before closing the pool", async () => {
    const { pool, client } = createPool();
    const pendingQuery = deferred<never>();
    const driver = createDriver();
    await driver.connect();
    client.query.mockReturnValue(pendingQuery.promise);
    const query = driver.query("SELECT pg_sleep(60)");
    const rejected = expect(query).rejects.toThrow();
    await flushMicrotasks();

    await driver.disconnect();

    expect(client.release).toHaveBeenCalledWith(true);
    expect(pool.end).toHaveBeenCalledOnce();
    pendingQuery.reject(new Error("socket closed"));
    await rejected;
  });

  it("stops waiting for a pending pool checkout when cancelling a query and discards a late client", async () => {
    const { pool, client } = createPool();
    const driver = createDriver();
    await driver.connect();
    const lateClient = {
      query: vi.fn(async () => ({ rows: [{ name: "late" }] })),
      release: vi.fn(),
    };
    const acquisition = deferred<typeof lateClient>();
    pool.connect.mockReturnValueOnce(acquisition.promise);
    const query = driver.query("SELECT 1", undefined, { requestToken: 84 });
    const rejected = expect(query).rejects.toThrow(/cancelled/i);
    await vi.waitFor(() => expect(pool.connect).toHaveBeenCalledTimes(2));

    await driver.cancelCurrentOperation({
      reason: "manual",
      operationName: "query",
      requestToken: 84,
    });
    await rejected;
    expect(client.query).toHaveBeenCalledTimes(1);
    expect(lateClient.query).not.toHaveBeenCalled();
    expect(lateClient.release).not.toHaveBeenCalled();

    acquisition.resolve(lateClient);
    await flushMicrotasks();
    expect(lateClient.release).toHaveBeenCalledExactlyOnceWith(true);
  });

  it("discards an active transaction client on disconnect without trying to roll back a dead socket", async () => {
    const { pool, client } = createPool();
    const driver = createDriver();
    await driver.connect();
    const pendingStatement = deferred<never>();
    client.query
      .mockReset()
      .mockResolvedValueOnce({ rows: [] })
      .mockReturnValueOnce(pendingStatement.promise);
    const transaction = driver.runTransaction([
      { sql: "SELECT pg_sleep(60)", params: [] },
    ] as never);
    const rejected = expect(transaction).rejects.toThrow();
    await flushMicrotasks();

    await driver.disconnect();

    expect(client.release).toHaveBeenCalledWith(true);
    expect(pool.end).toHaveBeenCalledOnce();
    pendingStatement.reject(new Error("socket closed"));
    await rejected;
    expect(client.query).not.toHaveBeenCalledWith("ROLLBACK");
  });

  it.each(
    ["disconnect", "cancel"].flatMap((action) =>
      ["begin", "mutation", "identity", "verification"].map((stage) => ({
        action,
        stage,
      })),
    ),
  )("$action fences late successful $stage without a transaction context", async ({
    action,
    stage,
  }) => {
    const { client } = createPool();
    const driver = createDriver();
    await driver.connect();
    client.release.mockClear();
    const result = { rows: [{ __col_0: 9 }], rowCount: 1 };
    const pendingStatement = deferred<typeof result>();
    const pauseSql = {
      begin: "BEGIN",
      mutation: "UPDATE edits SET amount = 9",
      identity: "SELECT identity",
      verification: "SELECT amount",
    }[stage];
    client.query
      .mockReset()
      .mockImplementation(((sql: string) =>
        sql === pauseSql
          ? pendingStatement.promise
          : Promise.resolve(result)) as never);
    const transaction = driver.runTransaction(
      [
        {
          sql: "UPDATE edits SET amount = 9",
          captureIdentity: { sql: "SELECT identity" },
        },
        { sql: "UPDATE another SET amount = 9" },
      ],
      undefined,
      {
        verifications: [
          {
            rowIndex: 0,
            sql: "SELECT amount",
            params: [],
            values: [],
          },
          { rowIndex: 1, sql: "SELECT another", params: [], values: [] },
        ],
      },
    );
    const rejected = expect(transaction).rejects.toThrow(/cancelled/i);
    await flushMicrotasks();
    expect(client.query).toHaveBeenCalledWith(
      pauseSql,
      ...(stage === "begin" ? [] : [[]]),
    );
    if (action === "disconnect") await driver.disconnect();
    else
      await driver.cancelCurrentOperation({
        reason: "manual",
        operationName: "runTransaction",
      });
    const sqlCountAtCancellation = client.query.mock.calls.length;
    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);
    pendingStatement.resolve(result);
    await rejected;
    expect(client.query).toHaveBeenCalledTimes(sqlCountAtCancellation);
    expect(client.query).not.toHaveBeenCalledWith("COMMIT");
    expect(client.query).not.toHaveBeenCalledWith("ROLLBACK");
    expect(client.release).toHaveBeenCalledExactlyOnceWith(true);
  });

  it.each(
    ["query", "transaction"].flatMap((kind) =>
      [
        "late success",
        "late failure",
        "resolve then cancel",
        "cancel then resolve",
      ].map((settlement) => ({ kind, settlement })),
    ),
  )("$kind checkout handles $settlement with exactly one discard and no SQL", async ({
    kind,
    settlement,
  }) => {
    const { pool } = createPool();
    const driver = createDriver();
    await driver.connect();
    const lateClient = { query: vi.fn(), release: vi.fn() };
    const acquisition = deferred<typeof lateClient>();
    pool.connect.mockReturnValueOnce(acquisition.promise);
    const controller = new AbortController();
    const pending =
      kind === "query"
        ? driver.query("SELECT 1", undefined, { requestToken: 85 })
        : driver.runTransaction([{ sql: "UPDATE edits SET amount = 9" }], {
            signal: controller.signal,
            deadline: Date.now() + 10000,
          });
    const rejected = expect(pending).rejects.toThrow(/cancelled/i);
    await flushMicrotasks();
    expect(pool.connect).toHaveBeenCalledTimes(2);
    if (settlement === "resolve then cancel") acquisition.resolve(lateClient);
    const cancel = () =>
      kind === "query"
        ? driver.cancelCurrentOperation({
            reason: "manual",
            operationName: "query",
            requestToken: 85,
          })
        : controller.abort(new Error("transaction cancelled"));
    const cancellation = cancel();
    if (settlement === "cancel then resolve") acquisition.resolve(lateClient);
    await cancellation;
    await rejected;
    if (settlement.startsWith("late")) {
      expect(lateClient.release).not.toHaveBeenCalled();
      if (settlement === "late failure")
        acquisition.reject(new Error("checkout failed"));
      else acquisition.resolve(lateClient);
    }
    await flushMicrotasks();
    expect(lateClient.query).not.toHaveBeenCalled();
    if (settlement === "late failure")
      expect(lateClient.release).not.toHaveBeenCalled();
    else expect(lateClient.release).toHaveBeenCalledExactlyOnceWith(true);
  });

  it.each([
    ["committed", undefined],
    ["rolled back", new Error("rejected by a CHECK")],
  ])("clears what a trigger left in the session after a %s edit, without delaying or failing it", async (_outcome, failure) => {
    const { pool, client } = createPool();
    const driver = createDriver();
    await driver.connect();
    client.release.mockClear();
    const reset = deferred<never>();
    client.query.mockReset().mockImplementation((async (sql: string) => {
      if (sql === "DISCARD ALL") return reset.promise;
      if (failure && String(sql).startsWith("UPDATE")) throw failure;
      return { rows: [], rowCount: 1 };
    }) as never);
    const edit = driver.runTransaction([{ sql: "UPDATE edits SET a = 1" }]);
    if (failure) await expect(edit).rejects.toThrow("rejected by a CHECK");
    else await edit;
    expect(client.query).toHaveBeenLastCalledWith("DISCARD ALL");
    expect(client.release).not.toHaveBeenCalled();

    // The refresh after an edit takes the cleared session, not a new one.
    pool.connect.mockClear();
    const next = driver.query("SELECT 1");
    await flushMicrotasks();
    expect(pool.connect).not.toHaveBeenCalled();
    reset.reject(new Error("socket closed"));
    await next;
    expect(client.release.mock.calls[0]).toEqual([true]);
    expect(pool.connect).toHaveBeenCalledOnce();
  });

  it("sends the session reset behind COMMIT, and reports only what COMMIT answered", async () => {
    const { client } = createPool();
    const driver = createDriver();
    await driver.connect();
    client.release.mockClear();
    const written: string[] = [];
    const connection = {
      parsedStatements: {},
      stream: {},
      parse: ({ text }: { text: string }) => written.push(text),
      bind: vi.fn(),
      describe: vi.fn(),
      execute: vi.fn(),
      sync: () => written.push("Sync"),
    };
    const commit = deferred<{ rows: never[] }>();
    let reset: { callback(error: Error | null): void } | undefined;
    Object.assign(client, {
      connection,
      readyForQuery: true,
      getTransactionStatus: () => "I",
    });
    client.query.mockReset().mockImplementation(((
      query: string | NonNullable<typeof reset>,
    ) => {
      if (typeof query !== "string") reset = query;
      return query === "COMMIT"
        ? commit.promise
        : Promise.resolve({ rows: [], rowCount: 1 });
    }) as never);
    const settled = vi.fn();
    const edit = driver.runTransaction([{ sql: "UPDATE edits SET a = 1" }]);
    edit.then(settled, settled);
    await flushMicrotasks();
    expect(written).toEqual([
      "DISCARD ALL",
      "SET extra_float_digits = 3",
      "Sync",
    ]);
    expect(settled).not.toHaveBeenCalled();
    commit.resolve({ rows: [] });
    await edit;
    // Whatever became of the reset, the edit's outcome is already reported.
    expect(client.release).not.toHaveBeenCalled();
    reset?.callback(new Error("socket closed"));
    await flushMicrotasks();
    expect(client.release.mock.calls).toEqual([[true]]);
  });

  // The real pg client over a fake wire: which answer goes to which statement
  // is decided by its queue.
  async function editOverWire() {
    const { pool } = createPool();
    const driver = createDriver(() => ({
      connectionTimeoutSeconds: 1,
      dbOperationTimeoutSeconds: 1,
      connectionTimeoutMs: 1_000,
      dbOperationTimeoutMs: 1_000,
    }));
    await driver.connect();
    const sent: string[] = [];
    const wire = Object.assign(new EventEmitter(), {
      _connecting: true,
      parsedStatements: {},
      stream: { destroy: () => wire.emit("end") },
      connect: () => undefined,
      startup: () => undefined,
      query: (text: string) => sent.push(text),
      parse: ({ text }: { text: string }) => sent.push(text),
      bind: () => undefined,
      describe: () => undefined,
      execute: () => undefined,
      sync: () => undefined,
      end: () => wire.emit("end"),
    });
    const answer = (text: string, status: string) => {
      wire.emit("commandComplete", { text });
      wire.emit("readyForQuery", { status });
    };
    vi.useFakeTimers();
    const session = new Client({
      connection: wire,
      query_timeout: 1_000,
    } as never);
    const connecting = session.connect();
    wire.emit("readyForQuery", { status: "I" });
    await connecting;
    const release = vi.fn((destroy?: boolean) => {
      if (destroy) void session.end();
    });
    pool.connect.mockResolvedValueOnce(
      Object.assign(session, { release }) as never,
    );
    const query = vi.spyOn(session, "query");
    const edit = driver.runTransaction([{ sql: "UPDATE edits SET a = 1" }]);
    const outcome = edit.then(
      () => "committed",
      (error: unknown) => error,
    );
    await flushMicrotasks();
    answer("BEGIN", "T");
    await flushMicrotasks();
    answer("UPDATE 1", "T");
    await flushMicrotasks();
    expect(sent.slice(-3)).toEqual([
      "COMMIT",
      "DISCARD ALL",
      "SET extra_float_digits = 3",
    ]);
    return { answer, outcome, query, release, wire };
  }

  it.each([
    ["refused", "I", [undefined]],
    ["cancelled before it ran", "E", [true]],
    ["answered with ROLLBACK", "I", [undefined]],
  ])("reports an edit as not executed when COMMIT is %s, without a second statement", async (how, status, released) => {
    const { answer, outcome, query, release, wire } = await editOverWire();
    const refused = Object.assign(new DatabaseError("refused", 0, "error"), {
      code: "23503",
    });
    if (how === "answered with ROLLBACK") answer("ROLLBACK", status);
    else {
      wire.emit("errorMessage", refused);
      await flushMicrotasks();
      wire.emit("readyForQuery", { status });
    }
    if (status === "E") {
      wire.emit("errorMessage", refused);
      wire.emit("readyForQuery", { status });
    } else {
      wire.emit("commandComplete", { text: "DISCARD ALL" });
      answer("SET", "I");
    }
    expect(await outcome).toMatchObject({ executionState: "not-executed" });
    await flushMicrotasks();
    expect(release.mock.calls.map(([destroy]) => destroy)).toEqual(released);
    expect(query).not.toHaveBeenCalledWith("ROLLBACK");
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each([
    ["COMMIT", false, "Query read timeout"],
    ["the end of a refused COMMIT", true, "refused"],
  ])("leaves the outcome unknown and gives up the session when %s does not come in time", async (_what, refused, message) => {
    const { outcome, query, release, wire } = await editOverWire();
    if (refused)
      wire.emit(
        "errorMessage",
        Object.assign(new DatabaseError("refused", 0, "error"), {
          code: "23503",
        }),
      );
    await vi.advanceTimersByTimeAsync(1_000);
    const error = await outcome;
    expect(error).toMatchObject({ message: expect.stringContaining(message) });
    // Neither a class nor a mark that callers read as "no changes".
    expect(error).not.toBeInstanceOf(DatabaseError);
    expect(error).not.toHaveProperty("executionState");
    // The reset is on the wire: a statement queued now would get its answer.
    expect(query).not.toHaveBeenCalledWith("ROLLBACK");
    expect(release).toHaveBeenCalledExactlyOnceWith(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("reads tables and clears sessions one statement at a time on a pg it does not know", async () => {
    vi.resetModules();
    vi.doMock("pg/package.json", () => ({ default: { version: "8.99.0" } }));
    try {
      const { PostgresDriver: Driver } = await import(
        "../../src/extension/dbDrivers/postgres"
      );
      const { GENERATED_TABLE_READ, TABLE_SOURCE } = await import(
        "../../src/extension/dbDrivers/types"
      );
      const { client } = createPool();
      const driver = new Driver({
        id: "unknown-pg",
        name: "PG",
        type: "pg",
        database: "main",
      });
      drivers.push(driver);
      await driver.connect();
      Object.assign(client, {
        connection: { parse: vi.fn() },
        readyForQuery: true,
        getTransactionStatus: () => "I",
      });
      const sent = () =>
        (client.query.mock.calls as unknown[][]).map(([query]) =>
          typeof query === "string" ? query : (query as { text: string }).text,
        );
      client.query.mockReset().mockImplementation((async () => ({
        fields: [{ name: "id" }],
        rows: [[7]],
        rowCount: 1,
      })) as never);
      const read = await driver.query("SELECT id FROM t", [], {
        [GENERATED_TABLE_READ]: true,
        [TABLE_SOURCE]: { schema: "s", table: "t" },
      });
      expect(read.rows).toEqual([{ __col_0: 7 }]);
      const reset = ["DISCARD ALL", "SET extra_float_digits = 3"];
      expect(sent()).toEqual(["SELECT id FROM t", ...reset]);
      client.query.mockClear();
      await driver.runTransaction([{ sql: "UPDATE t SET a = 1" }]);
      await flushMicrotasks();
      expect(sent()).toEqual([
        "BEGIN",
        "UPDATE t SET a = 1",
        "COMMIT",
        ...reset,
      ]);
      // Results the user limits have no safe fallback.
      await expect(
        driver.query("SELECT 1", [], { hardCap: 10 }),
      ).rejects.toThrow(/incompatible pg 8\.99\.0.*Install that version/);
    } finally {
      vi.doUnmock("pg/package.json");
      vi.resetModules();
    }
  });

  it("reports a COMMIT the server confirmed as done even when a disconnect came first", async () => {
    const { client } = createPool();
    const driver = createDriver();
    await driver.connect();
    const commit = deferred<{ rows: never[] }>();
    client.query
      .mockReset()
      .mockImplementation(((sql: string) =>
        sql === "COMMIT"
          ? commit.promise
          : Promise.resolve({ rows: [], rowCount: 1 })) as never);
    const edit = driver.runTransaction([{ sql: "UPDATE edits SET a = 1" }]);
    await flushMicrotasks();
    expect(client.query).toHaveBeenLastCalledWith("COMMIT");
    const disconnecting = driver.disconnect();
    commit.resolve({ rows: [] });
    await expect(edit).resolves.toBeUndefined();
    await disconnecting;
  });

  it("settles a DDL read and disconnect while the network does not answer a new session", async () => {
    vi.useFakeTimers();
    createPool();
    const { pool: catalog } = createPool();
    catalog.connect.mockReturnValue(new Promise(() => {}));
    catalog.end.mockReturnValue(new Promise(() => {}));
    const driver = createDriver();
    await driver.connect();
    const reading = expect(
      driver.getCreateTableDDL("main", "public", "t"),
    ).rejects.toThrow("cancelled during pool checkout");
    await flushMicrotasks();
    const disconnecting = driver.disconnect();
    await reading;
    // The connection manager waits 1.5 s for a disconnect.
    await vi.advanceTimersByTimeAsync(1_000);
    await disconnecting;
    expect(vi.getTimerCount()).toBe(0);
  });

  it("handles cancellation during a synchronously throwing pool checkout without an unhandled rejection", async () => {
    const { pool } = createPool();
    const driver = createDriver();
    await driver.connect();
    pool.connect.mockImplementationOnce(() => {
      void driver.cancelCurrentOperation({
        reason: "manual",
        operationName: "query",
        requestToken: 86,
      });
      throw new Error("synchronous checkout failure");
    });
    await expect(
      driver.query("SELECT 1", undefined, { requestToken: 86 }),
    ).rejects.toThrow(/checkout/);
    await new Promise<void>((resolve) => setImmediate(resolve));
  });

  it.each([
    "success",
    "failure",
  ] as const)("late %s from a stale probe cannot reset or close a newer connection", async (settlement) => {
    const old = createPool("old");
    const probe = deferred<{ rows: Array<{ name: string }> }>();
    old.client.query.mockReturnValue(probe.promise);
    const driver = createDriver();
    const stale = driver.connect();
    const rejected = expect(stale).rejects.toThrow(
      settlement === "success"
        ? "connection attempt cancelled"
        : "old probe failed",
    );
    await flushMicrotasks();
    await driver.disconnect();
    const fresh = createPool("new");
    await driver.connect();
    if (settlement === "success") probe.resolve({ rows: [{ name: "old" }] });
    else probe.reject(new Error("old probe failed"));
    await rejected;
    expect(driver.isConnected()).toBe(true);
    expect(fresh.pool.end).not.toHaveBeenCalled();
    old.pool.on.mock.calls[0][1](new Error("old idle socket error"));
    expect(driver.isConnected()).toBe(true);
    await driver.disconnect();
    expect([
      old.pool.end.mock.calls.length,
      fresh.pool.end.mock.calls.length,
    ]).toEqual([1, 1]);
  });

  it.each([
    ["an idle-session expiry", { code: "57P05" }, true, false],
    ["a proxy closing an idle socket", { code: "ECONNRESET" }, true, true],
    ["an unreachable network", { code: "EHOSTUNREACH" }, false, true],
  ])("closes the pool after %s on an idle client only if confirmed", async (_case, fields, keeps, reports) => {
    const { pool } = createPool();
    const driver = createDriver();
    await driver.connect();
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    pool.on.mock.calls[0][1](Object.assign(new Error("idle socket"), fields));
    expect([driver.isConnected(), lost.mock.calls.length]).toEqual([
      keeps,
      reports ? 1 : 0,
    ]);
    await driver.disconnect();
    expect(pool.end).toHaveBeenCalledOnce();
  });

  it("disconnect invalidates a reconnect waiting for old-pool cleanup, before a new pool is created", async () => {
    const old = createPool();
    const driver = createDriver();
    await driver.connect();
    const ended = deferred<void>();
    old.pool.end.mockReturnValue(ended.promise);
    const reconnect = driver.connect();
    const rejected = expect(reconnect).rejects.toThrow(
      "connection attempt cancelled",
    );
    await flushMicrotasks();
    await driver.disconnect();
    ended.resolve(undefined);
    await rejected;
    expect(driver.isConnected()).toBe(false);
    expect(old.pool.end).toHaveBeenCalledOnce();
  });

  it.each([
    "connect",
    "probe",
  ] as const)("timeout cleanup closes pending %s and late-disconnect leaves a newer connection intact", async (stage) => {
    vi.useFakeTimers();
    const old = createPool("old");
    const acquisition = deferred<typeof old.client>();
    const probe = deferred<{ rows: Array<{ name: string }> }>();
    if (stage === "connect")
      old.pool.connect.mockReturnValue(acquisition.promise);
    else old.client.query.mockReturnValue(probe.promise);
    const driver = createDriver();
    const cancelAttempt = vi.spyOn(driver, "cancelConnectionAttempt");
    const disconnect = vi.spyOn(driver, "disconnect");
    const wrapped = createTimeoutAwareDriver(driver, () => ({
      connectionTimeoutSeconds: 1,
      dbOperationTimeoutSeconds: 1,
      connectionTimeoutMs: 10,
      dbOperationTimeoutMs: 1000,
    }));
    const pending = wrapped.connect();
    const rejected = expect(pending).rejects.toThrow("timed out");
    await vi.advanceTimersByTimeAsync(11);
    await rejected;
    expect(old.pool.end).toHaveBeenCalledOnce();
    expect(driver.isConnected()).toBe(false);
    const fresh = createPool("new");
    await wrapped.connect();
    acquisition.resolve(old.client);
    probe.resolve({ rows: [{ name: "old" }] });
    await flushMicrotasks();
    expect(driver.isConnected()).toBe(true);
    expect(fresh.pool.end).not.toHaveBeenCalled();
    expect(old.pool.end).toHaveBeenCalledOnce();
    expect(old.client.release).toHaveBeenCalledExactlyOnceWith(true);
    expect(cancelAttempt).toHaveBeenCalledTimes(2);
    expect(cancelAttempt.mock.calls[1][0]).toBe(cancelAttempt.mock.calls[0][0]);
    expect(disconnect).toHaveBeenCalledOnce();
    await wrapped.disconnect();
    expect(fresh.pool.end).toHaveBeenCalledOnce();
  });

  it("connect failure cleanup preserves the error and parallel callers share the rejection", async () => {
    const { pool } = createPool();
    const acquisition = deferred<never>();
    pool.connect.mockReturnValue(acquisition.promise);
    pool.end.mockRejectedValue(new Error("cleanup failed"));
    const driver = createDriver();
    const first = driver.connect();
    const second = driver.connect();
    const rejected = Promise.all([
      expect(first).rejects.toThrow("connect failed"),
      expect(second).rejects.toThrow("connect failed"),
    ]);
    await flushMicrotasks();
    acquisition.reject(new Error("connect failed"));
    await rejected;
    expect(pool.connect).toHaveBeenCalledOnce();
    expect(pool.end).toHaveBeenCalledOnce();
    expect(driver.isConnected()).toBe(false);
    const fresh = createPool();
    await driver.connect();
    await driver.disconnect();
    expect(fresh.pool.end).toHaveBeenCalledOnce();
  });
});
