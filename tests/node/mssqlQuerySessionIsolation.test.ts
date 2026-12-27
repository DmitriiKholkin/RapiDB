import mssql from "mssql";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MssqlQuerySession } from "../../src/extension/dbDrivers/mssqlQuerySession";
import { isServerReportedQueryError } from "../../src/extension/dbDrivers/queryErrorOutcome";
import { GENERATED_TABLE_READ } from "../../src/extension/dbDrivers/types";
import { mssqlCompletionTokenHarness } from "../helpers/mssqlCompletionTokenHarness";
import {
  MockMssqlRequest,
  mockMssqlSessionPool,
} from "../helpers/mssqlQuerySessionHarness";

afterEach(() => vi.useRealTimers());

function harness(requests = [new MockMssqlRequest()]) {
  const pool = mockMssqlSessionPool(requests);
  const driver = new MSSQLDriver({
    id: "isolation",
    name: "isolation",
    type: "mssql",
  });
  (driver as unknown as { pool: unknown }).pool = pool;
  return { pool, driver, requests, connection: pool.connections[0] };
}
const tick = () => new Promise<void>((resolve) => setImmediate(resolve));

describe("MSSQL query session isolation", () => {
  const pinnedDatabase = "  Source]Δ  ";
  const profileDatabase = "profile_default";

  it("uses the pool probe only on the verified lease and resets user SQL", async () => {
    const requests = Array.from({ length: 5 }, () => new MockMssqlRequest());
    const use = requests[2];
    const { driver, connection } = harness(requests);
    let current = profileDatabase;
    const probe = vi.fn((request: import("tedious").Request) => {
      request.emit("row", [{ value: current }]);
      request.callback(null, 1, []);
    });
    Object.assign(connection, { execSql: probe });
    const validate = () =>
      MssqlQuerySession.validate(connection as unknown as mssql.Connection);
    const generated = {
      database: profileDatabase,
      [GENERATED_TABLE_READ]: true,
    } as const;
    expect(await validate()).toBe(true);
    await driver.query("SELECT 1", [], generated);
    expect(connection.reset).not.toHaveBeenCalled();
    // The table may have been a view whose function set the session context.
    expect(await validate()).toBe(true);
    expect(connection.reset).toHaveBeenCalledOnce();
    await driver.query("SET DATEFIRST 2", [], {
      database: profileDatabase,
      requestToken: 1,
    });
    expect(connection.reset).toHaveBeenCalledTimes(2);
    // Another database on the lease: USE runs, so the lease is reset.
    current = "other";
    use.execute.mockResolvedValue({
      recordsets: [[{ databaseName: profileDatabase }]],
      recordset: [{ databaseName: profileDatabase }],
      rowsAffected: [1],
      output: {},
    });
    expect(await validate()).toBe(true);
    await driver.query("SELECT 1", [], generated);
    expect(use.batch).toHaveBeenCalledWith(
      `USE [${profileDatabase}]; SELECT DB_NAME() AS databaseName;`,
    );
    expect(connection.reset).toHaveBeenCalledTimes(3);
    // A capped read may have set ROWCOUNT on the lease.
    current = profileDatabase;
    expect(await validate()).toBe(true);
    await driver.query("SELECT 1", [], {
      ...generated,
      hardCap: 1,
      allowShortRead: true,
    });
    expect(connection.reset).toHaveBeenCalledTimes(4);
  });

  it("pages in one round trip for the checkout, including the reset", async () => {
    const { driver, connection } = harness([
      new MockMssqlRequest(),
      new MockMssqlRequest(),
    ]);
    const answer = (request: import("tedious").Request) => {
      request.emit("row", [{ value: profileDatabase }]);
      request.callback(null, 1, []);
    };
    const probe = vi.fn(answer);
    const reset = vi.fn(answer);
    const native = Object.assign(connection, {
      execSql: probe,
      execSqlBatch: reset,
      getInitialSql: () => "set textsize 1",
      resetConnectionOnNextRequest: false,
    });
    for (const resets of [0, 1]) {
      expect(
        await MssqlQuerySession.validate(
          connection as unknown as mssql.Connection,
        ),
      ).toBe(true);
      await driver.query("SELECT 1", [], {
        database: profileDatabase,
        [GENERATED_TABLE_READ]: true,
      });
      expect(probe).toHaveBeenCalledOnce();
      expect(reset).toHaveBeenCalledTimes(resets);
    }
    expect(native.resetConnectionOnNextRequest).toBe(true);
    expect(connection.reset).not.toHaveBeenCalled();
  });

  it.each([
    ["resets", undefined, true],
    ["refuses", new Error("reset failed"), false],
  ])("%s the session of a table edit before anyone else gets it", async (_verb, resetError, usable) => {
    const { driver, connection } = harness([]);
    const probe = vi.fn((request: import("tedious").Request) => {
      request.callback(null, 1, []);
    });
    Object.assign(connection, { execSql: probe });
    let finishReset!: () => void;
    connection.reset.mockImplementation((callback) => {
      finishReset = () => callback(resetError);
    });
    vi.spyOn(mssql.Transaction.prototype, "begin").mockImplementation(
      async function (this: mssql.Transaction) {
        Object.assign(this, { _acquiredConnection: connection });
      } as never,
    );
    vi.spyOn(mssql.Transaction.prototype, "commit").mockResolvedValue(
      undefined as never,
    );
    await driver.runTransaction([]);
    // The edit is reported without waiting for the reset.
    expect(connection.reset).toHaveBeenCalledOnce();
    const next = MssqlQuerySession.validate(
      connection as unknown as mssql.Connection,
    );
    await tick();
    expect(probe).not.toHaveBeenCalled();
    finishReset();
    expect(await next).toBe(usable);
    expect(probe).toHaveBeenCalledTimes(usable ? 1 : 0);
    expect(connection.reset).toHaveBeenCalledOnce();
    vi.restoreAllMocks();
  });

  it.each([
    ["still running", true, 0],
    ["over", false, 1],
  ])("takes the database name from an edit's reset only if that is %s at the checkout", async (_state, running, probes) => {
    const { driver, connection } = harness([]);
    const batches: import("tedious").Request[] = [];
    const probe = vi.fn((request: import("tedious").Request) => {
      request.emit("row", [{ value: profileDatabase }]);
      request.callback(null, 1, []);
    });
    const native = Object.assign(connection, {
      execSql: probe,
      execSqlBatch: (request: import("tedious").Request) => {
        batches.push(request);
      },
      getInitialSql: () => "set textsize 1",
      resetConnectionOnNextRequest: false,
    });
    const begin = vi
      .spyOn(mssql.Transaction.prototype, "begin")
      .mockImplementation(async function (this: mssql.Transaction) {
        Object.assign(this, { _acquiredConnection: connection });
      } as never);
    const commit = vi
      .spyOn(mssql.Transaction.prototype, "commit")
      .mockResolvedValue(undefined as never);
    await driver.runTransaction([]);
    begin.mockRestore();
    commit.mockRestore();
    expect(native.resetConnectionOnNextRequest).toBe(true);
    expect(batches[0].sqlTextOrProcedure).toBe(
      "set textsize 1\nSELECT DB_NAME();",
    );
    const answer = () => {
      batches[0].emit("row", [{ value: profileDatabase }]);
      batches[0].callback(null, 1, []);
    };
    if (!running) answer();
    await tick();
    const next = MssqlQuerySession.validate(
      connection as unknown as mssql.Connection,
    );
    if (running) answer();
    expect(await next).toBe(true);
    // An old answer does not prove that the session is still alive.
    expect(probe).toHaveBeenCalledTimes(probes);
    expect(batches).toHaveLength(1);
    expect(connection.reset).not.toHaveBeenCalled();
  });

  it("verifies the exact pinned database on the GO lease and resets before an ordinary query", async () => {
    const [setup, first, second, ordinary] = Array.from(
      { length: 4 },
      () => new MockMssqlRequest(),
    );
    const { driver, pool, connection } = harness([
      setup,
      first,
      second,
      ordinary,
    ]);
    let currentDatabase = profileDatabase;
    setup.execute.mockImplementation(async (_sql, physical) => {
      expect(physical).toBe(connection);
      expect(currentDatabase).toBe(profileDatabase);
      currentDatabase = pinnedDatabase;
      const recordset = [{ databaseName: currentDatabase }];
      return {
        recordsets: [recordset],
        recordset,
        rowsAffected: [1],
        output: {},
      };
    });
    connection.reset.mockImplementation((callback) => {
      currentDatabase = profileDatabase;
      callback();
    });
    for (const request of [first, second, ordinary]) {
      request.execute.mockImplementation(async (_sql, physical) => {
        expect(physical).toBe(connection);
        request.emit("recordset", [{ name: "current_database" }]);
        request.emit("row", [currentDatabase]);
        return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
      });
    }

    const result = await driver.query("SELECT DB_NAME()\nGO 2", undefined, {
      database: pinnedDatabase,
    });
    expect(setup.batch).toHaveBeenCalledExactlyOnceWith(
      "USE [  Source]]Δ  ]; SELECT DB_NAME() AS databaseName;",
    );
    expect(setup.query).not.toHaveBeenCalled();
    expect(result.resultSets?.map((set) => set.rows)).toEqual([
      [{ __col_0: pinnedDatabase }],
      [{ __col_0: pinnedDatabase }],
    ]);
    expect(pool.acquire).toHaveBeenCalledOnce();
    expect(connection.reset).toHaveBeenCalledBefore(pool.release);
    await expect(driver.query("SELECT DB_NAME()")).resolves.toMatchObject({
      rows: [{ __col_0: profileDatabase }],
    });
  });

  it.each([
    "unavailable",
    "different case",
    "no result",
  ] as const)("never sends user SQL when the pinned database is %s", async (outcome) => {
    const setup = new MockMssqlRequest();
    const user = new MockMssqlRequest();
    const { driver, pool, connection } = harness([setup, user]);
    if (outcome === "unavailable") {
      setup.execute.mockRejectedValue(new Error("Database unavailable"));
    } else {
      const recordset =
        outcome === "no result"
          ? []
          : [{ databaseName: pinnedDatabase.toLowerCase() }];
      setup.execute.mockResolvedValue({
        recordsets: [recordset],
        recordset,
        rowsAffected: [],
        output: {},
      });
    }
    await expect(
      driver.query("SELECT 1", undefined, { database: pinnedDatabase }),
    ).rejects.toThrow(
      outcome === "unavailable" ? "Database unavailable" : "not executed",
    );
    expect(user.execute).not.toHaveBeenCalled();
    expect(pool.request).toHaveBeenCalledOnce();
    expect(connection.reset).toHaveBeenCalledBefore(pool.release);
  });

  it("applies the query deadline to target setup and discards the cancelled lease", async () => {
    vi.useFakeTimers();
    const setup = new MockMssqlRequest();
    const user = new MockMssqlRequest();
    const { driver, pool, connection } = harness([setup, user]);
    setup.execute.mockImplementation(() => new Promise(() => {}));
    const pending = driver.query("SELECT 1", undefined, {
      database: pinnedDatabase,
      deadline: Date.now() + 125,
    });
    const rejected = expect(pending).rejects.toThrow("deadline exceeded");
    await vi.advanceTimersByTimeAsync(20);
    expect(setup.execute).toHaveBeenCalledOnce();
    expect(setup.overrides).toMatchObject({ requestTimeout: 125 });
    await vi.advanceTimersByTimeAsync(125);
    await rejected;
    expect(setup.cancel).toHaveBeenCalledOnce();
    expect(user.execute).not.toHaveBeenCalled();
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
  });

  it.each<{
    verifiedId: number;
    columnCount: number;
    unverified: number | null;
    allowed: boolean;
    flags?: { is_memory_optimized?: boolean; is_external?: boolean };
  }>([
    { verifiedId: 42, columnCount: 2, unverified: 0, allowed: true },
    {
      verifiedId: 42,
      columnCount: 2,
      unverified: 0,
      allowed: true,
      flags: { is_memory_optimized: false },
    },
    {
      verifiedId: 42,
      columnCount: 2,
      unverified: 0,
      allowed: true,
      flags: { is_memory_optimized: false, is_external: false },
    },
    {
      verifiedId: 42,
      columnCount: 2,
      unverified: 0,
      allowed: false,
      flags: { is_memory_optimized: true },
    },
    {
      verifiedId: 42,
      columnCount: 2,
      unverified: 0,
      allowed: false,
      flags: { is_external: true },
    },
    { verifiedId: 42, columnCount: 2, unverified: 1, allowed: false },
    { verifiedId: 42, columnCount: 0, unverified: null, allowed: false },
    { verifiedId: 99, columnCount: 2, unverified: 0, allowed: false },
  ])("only dispatches read-only SQL on the verified session: %j", async ({
    verifiedId,
    columnCount,
    unverified,
    allowed,
    flags,
  }) => {
    const [begin, lookup, lock, shape, user, rollback] = Array.from(
      { length: 6 },
      () => new MockMssqlRequest(),
    );
    const { driver, pool, connection } = harness([
      begin,
      lookup,
      lock,
      shape,
      user,
      rollback,
    ]);
    begin.batch.mockImplementationOnce(async () => {
      connection.inTransaction = true;
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    const table = {
      objectId: 42,
      databaseName: "app",
      schemaName: "schema",
      tableName: "a]b",
      columnCount: 2,
      unverified: 0,
    };
    lookup.execute.mockResolvedValue({
      recordsets: [[table]],
      recordset: [table],
      rowsAffected: [],
      output: {},
    });
    shape.execute.mockImplementation(async (_sql, physical) => {
      expect(physical).toBe(connection);
      expect(physical.inTransaction).toBe(true);
      const recordset = [
        { ...table, ...flags, objectId: verifiedId, columnCount, unverified },
      ];
      return {
        recordsets: [recordset],
        recordset,
        rowsAffected: [],
        output: {},
      };
    });
    rollback.batch.mockImplementationOnce(async () => {
      connection.inTransaction = false;
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    const read = "SELECT id FROM [a]]b]";
    if (allowed) {
      await driver.query(read, undefined, { readOnly: true });
      expect(user.execute).toHaveBeenCalledExactlyOnceWith(
        "SELECT id FROM [app].[schema].[a]]b]",
        connection,
      );
      expect(user.execute).toHaveBeenCalledBefore(rollback.batch);
      expect(rollback.batch).toHaveBeenCalledWith("ROLLBACK TRANSACTION;");
    } else {
      await expect(
        driver.query(read, undefined, { readOnly: true }),
      ).rejects.toThrow("column types can be verified");
      expect(user.execute).not.toHaveBeenCalled();
    }
    expect(lookup.parameters.source).toBe("[a]]b]");
    expect(shape.parameters.source).toBe("[app].[schema].[a]]b]");
    expect(begin.batch).toHaveBeenCalledBefore(lookup.query);
    expect(lock.batch).toHaveBeenCalledWith(
      expect.stringContaining("WITH (TABLOCK, HOLDLOCK)"),
    );
    expect(lock.batch).toHaveBeenCalledBefore(shape.query);
    expect(shape.query).toHaveBeenCalledExactlyOnceWith(
      expect.stringContaining("system_type_id = 240"),
    );
    for (const request of [lookup, shape]) {
      const catalogSql = request.query.mock.calls[0]?.[0];
      expect(catalogSql).toContain("SELECT t.*");
      expect(catalogSql).not.toMatch(/\bis_(?:external|memory_optimized)\b/);
    }
    expect(pool.acquire).toHaveBeenCalledOnce();
    expect(connection.reset).toHaveBeenCalledBefore(pool.release);
  });

  it("preserves prior all-omitted metadata when a later GO batch fails", async () => {
    const requests = Array.from({ length: 3 }, () => new MockMssqlRequest());
    const { driver, pool } = harness(requests);
    requests[0].execute.mockImplementation(async () => {
      requests[0].emit(
        "recordset",
        Array.from({ length: 4097 }, (_, n) => ({
          name: `c${n}`,
          type: mssql.Int,
        })),
      );
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    requests[1].execute.mockRejectedValue(new Error("late GO failure"));
    const result = await driver.query(
      "SELECT omitted\nGO\nTHROW\nGO\nSELECT not_run",
    );
    expect(result.columns).toEqual([]);
    expect(result.resultSets).toBeUndefined();
    expect(result.resultSetsTruncated).toBe(true);
    expect(result.error).toBe(
      "late GO failure Batch 2 of 3 failed; later GO batches were not run.",
    );
    expect(requests[2].execute).not.toHaveBeenCalled();
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it("names the failed GO batch when it fails before returning anything", async () => {
    const requests = Array.from({ length: 2 }, () => new MockMssqlRequest());
    const { driver } = harness(requests);
    requests[0].execute.mockRejectedValue(
      Object.assign(new Error("qa boom"), {
        name: "RequestError",
        code: "EREQUEST",
        number: 50000,
        class: 16,
        lineNumber: 1,
      }),
    );

    const error = await driver
      .query("THROW 50000, 'qa boom', 1;\nGO\nSELECT 2")
      .then(
        () => undefined,
        (caught: unknown) => caught,
      );

    expect((error as Error).message).toBe(
      "qa boom (SQL Server line 1) Batch 1 of 2 failed; later GO batches were not run.",
    );
    expect(isServerReportedQueryError(error)).toBe(true);
    expect(requests[1].execute).not.toHaveBeenCalled();
  });

  it("shares the column budget across GO batches", async () => {
    const requests = Array.from({ length: 3 }, () => new MockMssqlRequest());
    const { driver } = harness(requests);
    requests.forEach((request, n) => {
      request.execute.mockImplementation(async () => {
        const width = n < 2 ? 2048 : 1;
        request.emit(
          "recordset",
          Array.from({ length: width }, (_, i) => ({
            name: `c${i}`,
            type: mssql.Int,
          })),
        );
        request.emit("row", Array(width).fill(n));
        return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
      });
    });
    const result = await driver.query(
      "SELECT first\nGO\nSELECT second\nGO\nSELECT omitted",
    );
    expect(result.resultSets).toHaveLength(2);
    expect(
      result.resultSets?.reduce((n, set) => n + set.columns.length, 0),
    ).toBe(4096);
    expect(result.resultSetsTruncated).toBe(true);
    expect(requests[2].execute).toHaveBeenCalledOnce();
  });

  it("reports a late error even if every result set was omitted", async () => {
    const { driver, requests } = harness();
    requests[0].execute.mockImplementation(async () => {
      requests[0].emit(
        "recordset",
        Array.from({ length: 4097 }, (_, n) => ({
          name: `c${n}`,
          type: mssql.Int,
        })),
      );
      throw new Error("error after omitted results");
    });
    const result = await driver.query("SELECT omitted; THROW");
    expect(result.columns).toEqual([]);
    expect(result.resultSets).toBeUndefined();
    expect(result.resultSetsTruncated).toBe(true);
    expect(result.error).toBe("error after omitted results");
  });

  it("still honors cancellation after the metadata budget is exhausted", async () => {
    const { driver, requests, pool } = harness();
    requests[0].execute.mockImplementation(() => {
      for (let n = 0; n < 101; n++) {
        requests[0].emit("recordset", [{ name: "v", type: mssql.Int }]);
        requests[0].emit("row", [n]);
      }
      return new Promise(() => {});
    });
    const controller = new AbortController();
    const pending = driver.query("SELECT many; WAITFOR", undefined, {
      signal: controller.signal,
      hardCap: 1,
    });
    const rejected = expect(pending).rejects.toThrow("abort");
    await tick();
    controller.abort();
    await rejected;
    expect(requests[0].cancel).toHaveBeenCalledOnce();
    expect(pool.release).toHaveBeenCalledOnce();
    expect(pool.close).not.toHaveBeenCalled();
  });

  it("bounds retained metadata independently of rows and drains later statements", async () => {
    const { driver, requests, pool } = harness();
    const request = requests[0];
    let completedStatements = 0;
    const tokens = mssqlCompletionTokenHarness(pool.connections[0], request);
    request.execute.mockImplementation(async () => {
      for (let n = 0; n < 1000; n++) {
        request.emit("recordset", [{ name: `v${n}`, type: mssql.Int }]);
        request.emit("row", [n]);
        await tokens.complete(0xc1, 1);
        completedStatements++;
      }
      await tokens.complete(0xc5, 1000);
      return {
        recordsets: [],
        recordset: [],
        rowsAffected: [1000],
        output: {},
      };
    });
    const result = await driver.query(
      "SELECT many results; UPDATE later SET x=1",
      undefined,
      {
        hardCap: 1,
      },
    );
    expect(completedStatements).toBe(1000);
    expect(result.resultSets).toHaveLength(100);
    expect(result.resultSets?.reduce((n, set) => n + set.rows.length, 0)).toBe(
      1,
    );
    expect(result.resultSets?.at(-1)?.columns).toEqual(["v99"]);
    expect(result.resultSetsTruncated).toBe(true);
    expect(result.rowCount).toBe(100);
    expect(result.affectedRows).toBe(1000);
    expect(request.cancel).not.toHaveBeenCalled();
    expect(request.eventNames()).toEqual([]);
    expect(Object.hasOwn(tokens.native, "emit")).toBe(false);
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it("shares set and row budgets across every GO repeat and keeps executing", async () => {
    const requests = Array.from({ length: 120 }, () => new MockMssqlRequest());
    const { driver, pool } = harness(requests);
    requests.forEach((request, n) => {
      request.execute.mockImplementation(async () => {
        request.emit("recordset", [{ name: "v", type: mssql.Int }]);
        request.emit("row", [n]);
        return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
      });
    });
    const result = await driver.query("SELECT 1\nGO 120", undefined, {
      hardCap: 2,
    });
    expect(
      requests.every((request) => request.execute.mock.calls.length === 1),
    ).toBe(true);
    expect(result.resultSets).toHaveLength(100);
    expect(result.resultSets?.reduce((n, set) => n + set.rows.length, 0)).toBe(
      2,
    );
    expect(result.resultSetsTruncated).toBe(true);
    expect(pool.acquire).toHaveBeenCalledOnce();
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it("limits aggregate columns and does not attach omitted rows to a previous set", async () => {
    const { driver, requests } = harness();
    const request = requests[0];
    request.execute.mockImplementation(async () => {
      for (let set = 0; set < 5; set++) {
        request.emit(
          "recordset",
          Array.from({ length: 1024 }, (_, n) => ({
            name: `c${n}`,
            type: mssql.Int,
          })),
        );
        request.emit("row", Array(1024).fill(set));
      }
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    const result = await driver.query("SELECT wide sets", undefined, {
      hardCap: 10,
    });
    expect(result.resultSets).toHaveLength(4);
    expect(
      result.resultSets?.reduce((n, set) => n + set.columns.length, 0),
    ).toBe(4096);
    expect(result.resultSets?.every((set) => set.rowCount === 1)).toBe(true);
    expect(result.resultSets?.at(-1)?.rows[0].__col_0).toBe(3);
    expect(result.resultSetsTruncated).toBe(true);
  });

  it("retains a later small set after omitting an oversized first set and preserves its error", async () => {
    const { driver, requests } = harness();
    const request = requests[0];
    request.execute.mockImplementation(async () => {
      request.emit(
        "recordset",
        Array.from({ length: 4097 }, (_, n) => ({
          name: `c${n}`,
          type: mssql.Int,
        })),
      );
      request.emit("row", Array(4097).fill(0));
      request.emit("recordset", [{ name: "small", type: mssql.Int }]);
      request.emit("row", [7]);
      request.emit("rowsaffected", 1);
      request.emit("error", new Error("late failure"));
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    const result = await driver.query(
      "SELECT oversized; SELECT small; THROW",
      undefined,
      {
        hardCap: 1,
      },
    );
    expect(result.resultSets).toHaveLength(1);
    expect(result.rows).toEqual([{ __col_0: 7 }]);
    expect(result.resultSetsTruncated).toBe(true);
    expect(result.error).toBe("late failure");
  });

  // Completions as SQL Server sends them: 0xb9 SET, 0xc1 SELECT, 0xc5 UPDATE.
  it.each<[string, [number, number?][], number | undefined]>([
    ["SET NOCOUNT ON; UPDATE", [[0xb9], [0xc5]], undefined],
    ["UPDATE; SET NOCOUNT ON; UPDATE", [[0xc5, 2], [0xb9], [0xc5]], undefined],
    ["UPDATE of no rows", [[0xc5, 0]], 0],
    ["SET NOCOUNT ON; SELECT", [[0xb9], [0xc1]], 0],
  ])("reports the affected rows of %s only when the server counted them", async (sql, completions, affectedRows) => {
    const { driver, requests, pool } = harness();
    const tokens = mssqlCompletionTokenHarness(
      pool.connections[0],
      requests[0],
    );
    requests[0].execute.mockImplementation(async () => {
      for (const completion of completions)
        await tokens.complete(...completion);
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });

    const result = await driver.query(sql);

    expect(result.affectedRows).toBe(affectedRows);
    expect(result.affectedRowsUnknown).toBe(
      affectedRows === undefined ? true : undefined,
    );
  });

  it("maps SQL Server numeric result metadata and leaves character data untyped", async () => {
    const { driver, requests } = harness();
    requests[0].execute.mockImplementation(async () => {
      requests[0].emit("recordset", [
        {
          index: 0,
          name: "integer_value",
          type: mssql.BigInt,
          nullable: false,
          identity: false,
          readOnly: false,
        },
        {
          index: 1,
          name: "decimal_value",
          type: mssql.Decimal(10, 2),
          nullable: false,
          identity: false,
          readOnly: false,
        },
        {
          index: 2,
          name: "numeric_text",
          type: mssql.VarChar(20),
          nullable: false,
          identity: false,
          readOnly: false,
        },
      ]);
      requests[0].emit("row", ["9007199254740993", "10.25", "10"]);
      return { recordsets: [], recordset: [], rowsAffected: [0], output: {} };
    });

    const result = await driver.query("SELECT typed numeric values");

    expect(result.columnMeta).toEqual([
      { category: "integer" },
      { category: "decimal" },
      { category: null },
    ]);
  });

  it.each([
    undefined,
    1,
  ])("fences a queued borrower until failed query reset finishes (cap=%s)", async (hardCap) => {
    const { pool, driver, requests, connection } = harness();
    let completeReset!: () => void;
    connection.reset.mockImplementation((callback) => {
      completeReset = () => {
        connection.inTransaction = false;
        callback();
      };
    });
    requests[0].execute.mockImplementation(async (_sql, physical) => {
      physical.inTransaction = true;
      throw new Error("SQL error 266");
    });
    const failed = expect(
      driver.query("BEGIN TRAN; UPDATE t SET v=?", [41], { hardCap }),
    ).rejects.toThrow("SQL error 266");
    while (!connection.reset.mock.calls.length) await tick();
    let observed: boolean | undefined;
    pool.acquire({}, (_error, next) => {
      observed = next.inTransaction;
      pool.release(next);
    });
    expect(observed).toBeUndefined();
    expect(pool.release).not.toHaveBeenCalled();
    completeReset();
    await failed;
    expect(observed).toBe(false);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(connection.reset).toHaveBeenCalledOnce();
  });

  it("discards BEFORE a queued borrower on reset failure, preserving original error", async () => {
    const { pool, driver, requests, connection } = harness();
    let finish!: () => void;
    connection.reset.mockImplementation((callback) => {
      finish = () => callback(new Error("reset failed"));
    });
    requests[0].execute.mockRejectedValue(new Error("original failure"));
    const failure = driver.query("broken");
    const rejected = expect(failure).rejects.toMatchObject({
      errors: [
        expect.objectContaining({ message: "original failure" }),
        expect.objectContaining({ message: "reset failed" }),
      ],
    });
    while (!connection.reset.mock.calls.length) await tick();
    let nextConnection: unknown;
    pool.acquire({}, (_error, next) => {
      nextConnection = next;
      pool.release(next);
    });
    finish();
    await rejected;
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(nextConnection).not.toBe(connection);
  });

  it("bounds a hung reset and releases only a discarded connection", async () => {
    vi.useFakeTimers();
    const { pool, connection } = harness();
    let lateReset!: (error?: unknown) => void;
    connection.reset.mockImplementation((callback) => {
      lateReset = callback;
    });
    const session = new MssqlQuerySession(
      pool as unknown as mssql.ConnectionPool,
    );
    const completed = expect(session.run(async () => 1)).resolves.toBe(1);
    let nextConnection: unknown;
    pool.acquire({}, (_error, next) => {
      nextConnection = next;
      pool.release(next);
    });
    expect(nextConnection).toBeUndefined();
    await vi.advanceTimersByTimeAsync(1001);
    await completed;
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(nextConnection).not.toBe(connection);
    expect(pool.release).toHaveBeenCalledTimes(2);
    lateReset();
    await Promise.resolve();
    expect(connection.hasError).toBe(true);
    expect(pool.release).toHaveBeenCalledTimes(2);
  });

  it("rejects unfinished successful SQL and resets before release", async () => {
    const { driver, requests, connection, pool } = harness();
    requests[0].execute.mockImplementation(async () => {
      connection.inTransaction = true;
      return { recordsets: [], recordset: [], rowsAffected: [1], output: {} };
    });
    await expect(driver.query("BEGIN TRAN; UPDATE t SET v=1")).rejects.toThrow(
      "open transaction",
    );
    expect(connection.inTransaction).toBe(false);
    expect(connection.reset).toHaveBeenCalledBefore(pool.release);
  });

  it.each([
    "completed",
    "partial",
    "GO",
    "omitted",
  ] as const)("preserves a %s error result after resetting an open transaction", async (shape) => {
    const requests = Array.from({ length: 3 }, () => new MockMssqlRequest());
    const { driver, connection, pool } = harness(requests);
    const failure = Object.assign(new Error("forced query failure"), {
      lineNumber: 3,
    });
    let completeReset!: () => void;
    connection.reset.mockImplementation((callback) => {
      completeReset = () => {
        connection.inTransaction = false;
        callback();
      };
    });
    requests[0].execute.mockImplementation(async () => {
      connection.inTransaction = true;
      requests[0].emit(
        "recordset",
        shape === "omitted"
          ? Array.from({ length: 4097 }, (_, index) => ({
              name: `c${index}`,
              type: mssql.Int,
            }))
          : [{ name: "v", type: mssql.Int }],
      );
      requests[0].emit("row", [1]);
      if (shape !== "partial") requests[0].emit("rowsaffected", 1);
      if (shape === "GO")
        return { recordsets: [], recordset: [], rowsAffected: [1], output: {} };
      requests[0].emit("error", failure);
      throw failure;
    });
    requests[1].execute.mockRejectedValue(failure);
    const pending = driver
      .query(
        shape === "GO"
          ? "BEGIN TRAN; SELECT 1 AS v\nGO\nRAISERROR('forced query failure',16,1)\nGO\nSELECT not_run"
          : "BEGIN TRAN; SELECT 1 AS v; RAISERROR('forced query failure',16,1)",
      )
      .then(
        (result) => ({ result }),
        (error: unknown) => ({ error }),
      );
    while (!connection.reset.mock.calls.length) await tick();
    let observedTransaction: boolean | undefined;
    pool.acquire({}, (_error, next) => {
      observedTransaction = next.inTransaction;
      pool.release(next);
    });
    expect(observedTransaction).toBeUndefined();
    expect(pool.release).not.toHaveBeenCalled();
    completeReset();
    const outcome = await pending;
    expect(outcome).toMatchObject({
      result: {
        error: `forced query failure (SQL Server line 3)${
          shape === "GO"
            ? " Batch 2 of 3 failed; later GO batches were not run."
            : ""
        }`,
        rows: shape === "omitted" ? [] : [{ __col_0: 1 }],
      },
    });
    if ("result" in outcome) {
      if (shape === "omitted") {
        expect(outcome.result.resultSetsTruncated).toBe(true);
      } else {
        expect(outcome.result.resultSets?.[0].partial === true).toBe(
          shape === "partial",
        );
      }
    }
    expect(requests[2].execute).not.toHaveBeenCalled();
    expect(connection.reset).toHaveBeenCalledOnce();
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(observedTransaction).toBe(false);
    expect(pool.release).toHaveBeenCalledTimes(2);
    expect(connection.reset).toHaveBeenCalledBefore(pool.release);
  });

  it("preserves SQL diagnostics when an error result's session reset fails", async () => {
    const { driver, requests, connection, pool } = harness();
    requests[0].execute.mockImplementation(async () => {
      connection.inTransaction = true;
      requests[0].emit("recordset", [{ name: "v", type: mssql.Int }]);
      requests[0].emit("row", [1]);
      throw new Error("original SQL failure");
    });
    connection.reset.mockImplementation((callback) =>
      callback(new Error("reset failed")),
    );
    let failure: unknown;
    try {
      await driver.query("BEGIN TRAN; SELECT 1; RAISERROR");
    } catch (error) {
      failure = error;
    }
    expect(failure).toMatchObject({
      message: expect.stringContaining("original SQL failure"),
      cause: {
        errors: [
          expect.objectContaining({ message: "original SQL failure" }),
          expect.objectContaining({ message: "reset failed" }),
        ],
      },
    });
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it.each([
    "abort",
    "epoch",
  ] as const)("rejects an error result invalidated by %s during session reset", async (invalidation) => {
    const { driver, requests, connection, pool } = harness();
    const controller = new AbortController();
    let completeReset!: () => void;
    connection.reset.mockImplementation((callback) => {
      completeReset = () => {
        connection.inTransaction = false;
        callback();
      };
    });
    requests[0].execute.mockImplementation(async () => {
      connection.inTransaction = true;
      requests[0].emit("recordset", [{ name: "v", type: mssql.Int }]);
      requests[0].emit("row", [1]);
      throw new Error("original SQL failure");
    });
    const pending = driver.query("BEGIN TRAN; SELECT 1; RAISERROR", undefined, {
      signal: controller.signal,
    });
    const rejected = expect(pending).rejects.toThrow(/abort|cancelled/i);
    while (!connection.reset.mock.calls.length) await tick();
    if (invalidation === "abort") controller.abort();
    else Reflect.set(driver, "connectionEpoch", 1);
    completeReset();
    await rejected;
    expect(pool.release).toHaveBeenCalledOnce();
    expect(connection.inTransaction).toBe(false);
  });

  it("pins GO/repeats to one lease and uses batch for parameterless SQL", async () => {
    const requests = Array.from({ length: 4 }, () => new MockMssqlRequest());
    const { driver, pool, connection } = harness(requests);
    requests[0].execute.mockImplementation(async () => {
      connection.inTransaction = true;
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    requests[3].execute.mockImplementation(async () => {
      connection.inTransaction = false;
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    await driver.query("BEGIN TRAN\nGO\nUPDATE t SET v=1\nGO 2\nCOMMIT");
    expect(pool.acquire).toHaveBeenCalledOnce();
    expect(pool.release).toHaveBeenCalledOnce();
    expect(requests.map((request) => request.batch.mock.calls[0][0])).toEqual([
      "BEGIN TRAN",
      "UPDATE t SET v=1",
      "UPDATE t SET v=1",
      "COMMIT",
    ]);
    expect(
      requests.every((request) => request.query.mock.calls.length === 0),
    ).toBe(true);
  });

  it("retains earlier GO results and stops later batches after an error", async () => {
    const requests = Array.from({ length: 3 }, () => new MockMssqlRequest());
    const { driver } = harness(requests);
    requests[0].execute.mockImplementation(async () => {
      requests[0].emit("recordset", [
        { index: 0, name: "first_result", type: undefined },
      ]);
      requests[0].emit("row", [1]);
      return { recordsets: [], recordset: [], rowsAffected: [1], output: {} };
    });
    requests[1].execute.mockRejectedValue(
      Object.assign(new Error("Divide by zero error encountered."), {
        lineNumber: 1,
      }),
    );

    const result = await driver.query(
      "SELECT 1 AS first_result\nGO\nSELECT 1 / 0\nGO 2\nUPDATE t SET v=3",
    );

    expect(result.error).toBe(
      "Divide by zero error encountered. (SQL Server line 1) Batch 2 of 4 (GO repeats counted) failed; later GO batches were not run.",
    );
    expect(result.resultSets).toMatchObject([
      {
        id: "result-1",
        columns: ["first_result"],
        rows: [{ __col_0: 1 }],
        rowCount: 1,
      },
    ]);
    expect(requests[0].batch).toHaveBeenCalledOnce();
    expect(requests[1].batch).toHaveBeenCalledOnce();
    expect(requests[2].batch).not.toHaveBeenCalled();
  });

  it.each([
    { counts: [2, 3], affectedRows: undefined },
    { counts: [2, 0], affectedRows: undefined },
    { counts: [0], affectedRows: 0 },
    { counts: [], affectedRows: 0 },
  ])("normalizes buffered metadata without inventing a DML total from $counts", async ({
    counts,
    affectedRows,
  }) => {
    const { driver, requests, pool } = harness();
    const columns = [{ index: 0, name: "", type: undefined }];
    requests[0].execute.mockResolvedValue({
      recordsets: [],
      recordset: Object.assign([[9]], { columns }),
      rowsAffected: counts,
      output: {},
    });
    expect(await driver.query("SELECT 9")).toMatchObject({
      columns: [" "],
      rows: [{ __col_0: 9 }],
      rowCount: 1,
      affectedRows,
    });
    expect(requests[0].cancel).not.toHaveBeenCalled();
    expect(requests[0].eventNames()).toEqual([]);
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it("retains every SQL Server result set from a successful batch", async () => {
    const { driver, requests } = harness();
    const request = requests[0];
    requests[0].execute.mockImplementation(async () => {
      request.emit("recordset", [
        { index: 0, name: "first_result", type: undefined },
      ]);
      request.emit("row", [1]);
      request.emit("recordset", [
        { index: 0, name: "second_result", type: undefined },
      ]);
      request.emit("row", [2]);
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });

    const result = await driver.query(
      "SELECT 1 AS first_result; SELECT 2 AS second_result;",
    );

    expect(request.stream).toBe(true);
    expect(result).toMatchObject({
      columns: ["first_result"],
      rows: [{ __col_0: 1 }],
      rowCount: 2,
      resultSets: [
        {
          columns: ["first_result"],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
        },
        {
          columns: ["second_result"],
          rows: [{ __col_0: 2 }],
          rowCount: 1,
        },
      ],
    });
  });

  it("preserves completed sets, marks the failing set partial, and reports its line", async () => {
    const { driver, requests } = harness();
    const request = requests[0];
    const failure = Object.assign(
      new Error("Divide by zero error encountered."),
      {
        lineNumber: 2,
      },
    );
    requests[0].execute.mockImplementation(async () => {
      request.emit("recordset", [
        { index: 0, name: "first_result", type: undefined },
      ]);
      request.emit("row", [1]);
      request.emit("rowsaffected", 1);
      request.emit("recordset", [
        { index: 0, name: "second_result", type: undefined },
      ]);
      request.emit("row", [2]);
      request.emit("error", failure);
      request.emit("rowsaffected", 0);
      request.emit("recordset", [
        { index: 0, name: "third_result", type: undefined },
      ]);
      request.emit("row", [3]);
      request.emit("rowsaffected", 1);
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });

    const result = await driver.query(
      "SELECT 1 AS first_result;\nSELECT 1 / 0 AS second_result;",
    );

    expect(result.error).toBe(
      "Divide by zero error encountered. (SQL Server line 2)",
    );
    expect(result.resultSets).toMatchObject([
      {
        id: "result-1",
        columns: ["first_result"],
        rows: [{ __col_0: 1 }],
        rowCount: 1,
      },
      {
        id: "result-2",
        columns: ["second_result"],
        rows: [{ __col_0: 2 }],
        rowCount: 1,
        partial: true,
      },
      {
        id: "result-3",
        columns: ["third_result"],
        rows: [{ __col_0: 3 }],
        rowCount: 1,
      },
    ]);
    expect(result.resultSets?.[0]).not.toHaveProperty("partial");
  });

  it("applies the hard cap across result sets while retaining each set's metadata", async () => {
    const { driver, requests } = harness();
    const request = requests[0];
    requests[0].execute.mockImplementation(async () => {
      request.emit("recordset", [
        { index: 0, name: "first_result", type: undefined },
      ]);
      request.emit("row", [1]);
      request.emit("row", [2]);
      request.emit("recordset", [
        { index: 0, name: "second_result", type: undefined },
      ]);
      request.emit("row", [3]);
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });

    const result = await driver.query("SELECT 1; SELECT 2;", undefined, {
      hardCap: 2,
    });

    expect(result.resultSets).toMatchObject([
      { rows: [{ __col_0: 1 }, { __col_0: 2 }], rowCount: 2 },
      { rows: [], rowCount: 1, truncated: true },
    ]);
  });

  it("keeps typed parameters on query rather than batch", async () => {
    const { driver, requests } = harness();
    await driver.query("SELECT ?", ["x'; --"]);
    expect(requests[0].query).toHaveBeenCalledWith("SELECT @p1");
    expect(requests[0].batch).not.toHaveBeenCalled();
    expect(requests[0].input.mock.calls[0][2]).toBe("x'; --");
  });

  it("cancellation while queued returns promptly and fences the late arriving lease", async () => {
    const { pool, driver, connection } = harness();
    pool.acquire({}, () => {});
    const pending = driver.query("SELECT 1", undefined, { requestToken: 81 });
    const rejected = expect(pending).rejects.toThrow("cancelled");
    await driver.cancelCurrentOperation({
      operationName: "query",
      reason: "manual",
      requestToken: 81,
    });
    await rejected;
    expect(connection.close).not.toHaveBeenCalled();
    pool.release(connection);
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledOnce();
    expect(pool.release).toHaveBeenCalledTimes(2);
    expect(pool.request).not.toHaveBeenCalled();
  });

  it("cancellation is sticky between GO repeats and stale tokens cannot cancel a retry", async () => {
    const requests = [new MockMssqlRequest(), new MockMssqlRequest()];
    const { driver, connection } = harness(requests);
    requests[0].execute.mockImplementation(async () => {
      await driver.cancelCurrentOperation({
        operationName: "query",
        reason: "manual",
        requestToken: 3,
      });
      return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
    });
    await expect(
      driver.query("SELECT 1\nGO 5", undefined, { requestToken: 3 }),
    ).rejects.toThrow("cancelled");
    expect(connection.hasError).toBe(true);
    await driver.cancelCurrentOperation({
      operationName: "query",
      reason: "manual",
      requestToken: 3,
    });
    await driver.query("SELECT 2", undefined, { requestToken: 4 });
    expect(requests[1].batch).toHaveBeenCalledOnce();
    expect(requests[1].cancel).not.toHaveBeenCalled();
  });

  it("aborts a hung streaming request without shutting down other pool sessions", async () => {
    const { driver, pool, requests, connection } = harness();
    requests[0].execute.mockImplementation(() => new Promise(() => {}));
    const controller = new AbortController();
    const pending = driver.query("WAITFOR", undefined, {
      signal: controller.signal,
      hardCap: 1,
    });
    const rejected = expect(pending).rejects.toThrow("abort");
    await tick();
    controller.abort();
    await rejected;
    expect(requests[0].cancel).toHaveBeenCalledOnce();
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(pool.close).not.toHaveBeenCalled();
    expect(() =>
      requests[0].emit("error", new Error("late native error")),
    ).not.toThrow();
  });

  it("honors an already expired deadline without borrowing and ignores a deadline during cleanup", async () => {
    const { driver, pool } = harness();
    await expect(
      driver.query("SELECT 1", undefined, { deadline: Date.now() - 1 }),
    ).rejects.toThrow("deadline");
    expect(pool.acquire).not.toHaveBeenCalled();
    vi.useFakeTimers();
    const session = new MssqlQuerySession(
      pool as unknown as mssql.ConnectionPool,
      { deadline: Date.now() + 20 },
    );
    pool.connections[0].reset.mockImplementation((callback) => {
      setTimeout(() => callback(), 50);
    });
    const completed = expect(session.run(async () => 1)).resolves.toBe(1);
    await vi.advanceTimersByTimeAsync(51);
    await completed;
    expect(pool.release).toHaveBeenCalledOnce();
    expect(pool.connections[0].close).not.toHaveBeenCalled();
  });

  it("rejects a pre-aborted empty script without acquiring a session", async () => {
    const { driver, pool } = harness();
    const controller = new AbortController();
    controller.abort();
    await expect(
      driver.query("", undefined, { signal: controller.signal }),
    ).rejects.toThrow();
    expect(pool.acquire).not.toHaveBeenCalled();
  });

  it("fences a contaminated session at acquisition without executing user SQL", async () => {
    const { driver, pool, connection } = harness();
    connection.inTransaction = true;
    await expect(driver.query("COMMIT TRAN")).rejects.toThrow(
      "acquired a session with an open transaction",
    );
    expect(pool.request).not.toHaveBeenCalled();
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it("preserves the native timeout diagnostic after successful cleanup", async () => {
    const { driver, pool, requests, connection } = harness();
    const failure = Object.assign(new Error("request timed out"), {
      code: "ETIMEOUT",
    });
    requests[0].execute.mockRejectedValue(failure);
    await expect(driver.query("WAITFOR")).rejects.toBe(failure);
    expect(connection.reset).toHaveBeenCalledBefore(pool.release);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
  });

  it("discards before release even when reset and close both throw", async () => {
    const { driver, pool, connection } = harness();
    connection.reset.mockImplementation(() => {
      throw new Error("reset threw");
    });
    connection.close.mockImplementation(() => {
      throw new Error("close threw");
    });
    await expect(driver.query("SELECT 1")).resolves.toMatchObject({
      rowCount: 0,
    });
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
    expect(pool.release).toHaveBeenCalledOnce();
  });

  it("discards a session when reset falsely reports success with transaction still open", async () => {
    const { driver, requests, pool, connection } = harness();
    requests[0].execute.mockImplementation(async () => {
      connection.inTransaction = true;
      throw new Error("operation failed");
    });
    connection.reset.mockImplementation((callback) => callback());
    await expect(driver.query("BEGIN TRAN")).rejects.toMatchObject({
      errors: [
        expect.objectContaining({ message: "operation failed" }),
        expect.objectContaining({
          message:
            "MSSQL query session reset did not restore a healthy session.",
        }),
      ],
    });
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledBefore(pool.release);
  });

  it("disconnect aborts only owned operations and a late lease cannot resurrect the old session", async () => {
    const { driver, pool, connection } = harness();
    pool.acquire({}, () => {});
    const pending = driver.query("SELECT 1", undefined, { requestToken: 92 });
    const rejected = expect(pending).rejects.toThrow("cancelled");
    await driver.disconnect();
    await rejected;
    expect(driver.isConnected()).toBe(false);
    expect(pool.request).not.toHaveBeenCalled();
    pool.release(connection);
    expect(connection.hasError).toBe(true);
    expect(connection.close).toHaveBeenCalledOnce();
    expect(pool.release).toHaveBeenCalledTimes(2);
  });

  it("ignores cancellation during cleanup of a successful query without cancelling the reset request", async () => {
    const { driver, requests, connection, pool } = harness();
    let completeReset!: () => void;
    connection.reset.mockImplementation((callback) => {
      completeReset = () => callback();
    });
    const pending = driver.query("SELECT 1", undefined, { requestToken: 12 });
    const completed = expect(pending).resolves.toMatchObject({ rowCount: 0 });
    while (!connection.reset.mock.calls.length) await tick();
    await driver.cancelCurrentOperation({
      operationName: "query",
      requestToken: 12,
      reason: "manual",
    });
    expect(requests[0].cancel).not.toHaveBeenCalled();
    expect(pool.release).not.toHaveBeenCalled();
    completeReset();
    await completed;
    expect(pool.release).toHaveBeenCalledOnce();
    expect(connection.close).not.toHaveBeenCalled();
  });

  it("shares a decreasing deadline across GO and never dispatches the expired next batch", async () => {
    const requests = Array.from({ length: 3 }, () => new MockMssqlRequest());
    const { driver, connection } = harness(requests);
    let now = Date.now();
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    for (const request of requests) {
      request.execute.mockImplementation(async () => {
        now += 600;
        return { recordsets: [], recordset: [], rowsAffected: [], output: {} };
      });
    }
    try {
      await expect(
        driver.query("SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3", undefined, {
          deadline: now + 1000,
        }),
      ).rejects.toThrow("deadline");
      expect(requests[0].overrides).toEqual({ requestTimeout: 1000 });
      expect(requests[1].overrides).toEqual({ requestTimeout: 400 });
      expect(requests[2].batch).not.toHaveBeenCalled();
      expect(connection.reset).toHaveBeenCalledOnce();
    } finally {
      clock.mockRestore();
    }
  });
});
