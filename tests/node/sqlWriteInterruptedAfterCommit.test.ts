import { describe, expect, it } from "vitest";
import {
  isServerReportedQueryError,
  queryNoEffectReason,
  reportedQueryErrorOf,
} from "../../src/extension/dbDrivers/queryErrorOutcome";
import type { QueryResult } from "../../src/extension/dbDrivers/types";
import {
  mssqlInterruptedHarness,
  mysqlInterruptedHarness,
  mysqlQueryInterrupted,
  mysqlSessionKilled,
  oracleEndOfFile,
  oracleInterruptedHarness,
  PRIVATE_HOST,
  postgresCancelled,
  postgresInterruptedHarness,
  postgresTerminated,
  WRITE_OPTIONS,
} from "../helpers/sqlInterruptedWriteHarness";

// A write script that loses its session (a broken connection, a cancelled
// request, a session the server ended) after the engine confirmed that
// earlier work committed: that work stays, so the write is "partial", and
// what the interrupted statement did is not known. Without a confirmed
// commit the outcome stays unknown (the driver throws).

function expectInterruptedPartial(
  result: QueryResult,
  interrupted?: { number: number; of: number },
) {
  expect(result.writeReport?.status).toBe("partial");
  // What the interrupted statement changed is not known: no total.
  expect(result.affectedRows).toBeUndefined();
  expect(result.affectedRowsUnknown).toBe(true);
  // The database did not answer the interrupted statement.
  expect(result.serverReportedError).toBeUndefined();
  expect(reportedQueryErrorOf(result)).toBeUndefined();
  expect(result.writeReport?.summary).toMatch(/stays/);
  expect(JSON.stringify(result.writeReport)).not.toContain(PRIVATE_HOST);
  if (interrupted) {
    expect(result.failedStatement).toEqual(interrupted);
    expect(result.writeReport?.statements).toEqual([
      { statement: interrupted.number, status: "unknown" },
    ]);
  }
}

describe("Oracle write interrupted after a confirmed commit", () => {
  const script = "INSERT INTO t VALUES (1);\nCOMMIT;\nUPDATE t SET v = 2";

  it.each([
    ["a broken connection (NJS-500)", undefined],
    ["end-of-file on the channel (ORA-03113)", oracleEndOfFile],
  ])("reports partial after %s", async (_, error) => {
    const { driver } = oracleInterruptedHarness({ failing: /^UPDATE/, error });
    const result = await driver.query(script, undefined, WRITE_OPTIONS);
    expectInterruptedPartial(result, { number: 3, of: 3 });
    expect(result.writeReport?.summary).toMatch(/Statement 2 \(COMMIT\)/);
  });

  it("reports partial when RapiDB's closing commit loses the connection", async () => {
    const { driver } = oracleInterruptedHarness({
      commitError: oracleEndOfFile,
    });
    const result = await driver.query(
      "INSERT INTO t VALUES (1);\nCOMMIT;\nINSERT INTO t VALUES (2)",
      undefined,
      WRITE_OPTIONS,
    );
    expectInterruptedPartial(result);
    expect(result.failedStatement).toBeUndefined();
    expect(result.writeReport?.summary).toMatch(/closing COMMIT/);
  });

  it.each([
    false,
    true,
  ])("reports a lost closing COMMIT reply in the editor (earlier commit: %s)", async (commit) => {
    const { driver } = oracleInterruptedHarness({
      commitError: oracleEndOfFile,
    });
    const result = await driver.query(
      `INSERT INTO t VALUES (1);\n${commit ? "COMMIT;\n" : ""}INSERT INTO t VALUES (2)`,
    );
    expect(result).toMatchObject({
      error: expect.stringContaining("ORA-03113"),
      closingCommitFailed: true,
      writeReport: { status: commit ? "partial" : "unknown" },
    });
    expect(result.failedStatement).toBeUndefined();
    expect(result.serverReportedError).toBeUndefined();
    expect(result.writeReport?.summary).toContain(
      "The outcome of that COMMIT is unknown.",
    );
    if (commit)
      expect(result.writeReport?.summary).toContain("those changes stay");
  });

  it("reports partial when the interrupted statement is cancelled", async () => {
    const { driver, waitForHang } = oracleInterruptedHarness({
      hang: /^UPDATE/,
    });
    const pending = driver.query(script, undefined, {
      ...WRITE_OPTIONS,
      requestToken: 5,
    });
    await waitForHang();
    await driver.cancelCurrentOperation({
      reason: "manual",
      operationName: "query",
      requestToken: 5,
    });
    expectInterruptedPartial(await pending, { number: 3, of: 3 });
  });

  it("reports partial when the caller's AbortSignal stops the interrupted statement", async () => {
    const { driver, waitForHang } = oracleInterruptedHarness({
      hang: /^UPDATE/,
    });
    const controller = new AbortController();
    const pending = driver.query(script, undefined, {
      ...WRITE_OPTIONS,
      signal: controller.signal,
    });
    await waitForHang();
    controller.abort(new DOMException("client went away", "AbortError"));
    expectInterruptedPartial(await pending, { number: 3, of: 3 });
  });

  it("still throws the abort reason when nothing was committed before it", async () => {
    const { driver, waitForHang } = oracleInterruptedHarness({
      hang: /^UPDATE/,
    });
    const controller = new AbortController();
    const reason = new DOMException("client went away", "AbortError");
    const pending = driver.query(
      "INSERT INTO t VALUES (1);\nUPDATE t SET v = 2",
      undefined,
      { ...WRITE_OPTIONS, signal: controller.signal },
    );
    await waitForHang();
    controller.abort(reason);
    await expect(pending).rejects.toBe(reason);
  });

  it("still throws when nothing was committed before the connection broke", async () => {
    const { driver } = oracleInterruptedHarness({ failing: /^UPDATE/ });
    await expect(
      driver.query(
        "INSERT INTO t VALUES (1);\nUPDATE t SET v = 2",
        undefined,
        WRITE_OPTIONS,
      ),
    ).rejects.toThrow(/NJS-500/);
  });
});

describe("MySQL write interrupted after a confirmed commit", () => {
  const script = "INSERT INTO t (id) VALUES (1); DO SLEEP(30)";

  it.each([
    ["a lost connection", undefined],
    ["an interrupted query (KILL QUERY)", mysqlQueryInterrupted],
    ["a killed session (ER_SESSION_WAS_KILLED)", mysqlSessionKilled],
  ])("reports partial after an autocommitted INSERT and %s", async (_, error) => {
    const { driver } = mysqlInterruptedHarness({
      failing: "DO SLEEP(30)",
      error,
    });
    const result = await driver.query(script, undefined, WRITE_OPTIONS);
    expectInterruptedPartial(result, { number: 2, of: 2 });
    // Settled by the lost connection itself, not by the driver's timeout.
    expect(result.error).toMatch(/Connection lost|interrupted|killed/);
  });

  it("does not take a killed session's error as the database's answer", async () => {
    const { driver } = mysqlInterruptedHarness({
      failing: "INSERT INTO t (id) VALUES (1)",
      error: mysqlSessionKilled,
    });
    const error = await driver
      .query("INSERT INTO t (id) VALUES (1)", undefined, WRITE_OPTIONS)
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );
    expect(error).toBeInstanceOf(Error);
    // Not "failed": what the killed statement did is not known.
    expect(isServerReportedQueryError(error)).toBe(false);
    expect(queryNoEffectReason(error)).toBeUndefined();
  });

  it("reports partial when the interrupted statement is cancelled", async () => {
    const { driver, waitForHang } = mysqlInterruptedHarness({
      hang: "DO SLEEP(30)",
    });
    const pending = driver.query(script, undefined, {
      ...WRITE_OPTIONS,
      requestToken: 9,
    });
    await waitForHang();
    await driver.cancelCurrentOperation({
      reason: "manual",
      operationName: "query",
      requestToken: 9,
    });
    expectInterruptedPartial(await pending, { number: 2, of: 2 });
  });

  it("reports partial when the caller's AbortSignal stops the interrupted statement", async () => {
    const { driver, waitForHang } = mysqlInterruptedHarness({
      hang: "DO SLEEP(30)",
    });
    const controller = new AbortController();
    const pending = driver.query(script, undefined, {
      ...WRITE_OPTIONS,
      signal: controller.signal,
    });
    await waitForHang();
    controller.abort(new DOMException("client went away", "AbortError"));
    expectInterruptedPartial(await pending, { number: 2, of: 2 });
  });

  it("still throws when the work was only in an open transaction", async () => {
    const { driver } = mysqlInterruptedHarness({
      failing: "DO SLEEP(30)",
      inTransaction: /^INSERT/,
    });
    await expect(
      driver.query(
        "START TRANSACTION; INSERT INTO t (id) VALUES (1); DO SLEEP(30)",
        undefined,
        WRITE_OPTIONS,
      ),
    ).rejects.toThrow(/Connection lost/);
  });
});

describe("SQL Server write interrupted after a confirmed commit", () => {
  const script =
    "INSERT INTO t VALUES (1)\nGO\nWAITFOR DELAY '00:00:30'\nGO\nINSERT INTO t VALUES (2)";

  it("reports partial when a later GO batch loses the connection", async () => {
    const { driver, next } = mssqlInterruptedHarness();
    const result = await driver.query(script, undefined, WRITE_OPTIONS);
    expectInterruptedPartial(result);
    expect(result.writeReport?.summary).toContain(
      "stopped after 1 of 3 batches completed, without an answer for batch 2",
    );
    expect(next.batch).not.toHaveBeenCalled();
  });

  // SQL Server's KILL: severity 21, after the batch's first result set.
  it("reports partial when the session is killed after the batch returned rows", async () => {
    const { driver } = mssqlInterruptedHarness({ killedAfterRows: true });
    const result = await driver.query(script, undefined, WRITE_OPTIONS);
    expectInterruptedPartial(result);
    expect(result.resultSets?.[0]?.rows).toEqual([{ __col_0: 1 }]);
  });

  it("reports partial for an INSERT the interrupted batch completed", async () => {
    const { driver } = mssqlInterruptedHarness({ count: 0, inBatchCount: 1 });
    const result = await driver.query(script, undefined, WRITE_OPTIONS);
    expectInterruptedPartial(result);
  });

  it("reports partial when the interrupted batch is cancelled", async () => {
    const { driver, waitForHang } = mssqlInterruptedHarness({ hang: true });
    const pending = driver.query(script, undefined, {
      ...WRITE_OPTIONS,
      requestToken: 3,
    });
    await waitForHang();
    await driver.cancelCurrentOperation({
      reason: "manual",
      operationName: "query",
      requestToken: 3,
    });
    expectInterruptedPartial(await pending);
  });

  it("still throws when no batch changed rows before the connection broke", async () => {
    const { driver } = mssqlInterruptedHarness({ count: 0 });
    await expect(
      driver.query(script, undefined, WRITE_OPTIONS),
    ).rejects.toThrow();
  });
});

describe("PostgreSQL write interrupted after a confirmed commit", () => {
  const script = "BEGIN; INSERT INTO t VALUES (1); COMMIT; SELECT pg_sleep(30)";
  const committed = ["BEGIN", "INSERT 0 1", "COMMIT"];

  it.each([
    ["a lost connection", undefined, false],
    ["a session the server terminated (57P01)", postgresTerminated, false],
    ["a cancelled statement (57014)", postgresCancelled, true],
  ])("reports partial after a COMMIT and %s", async (_, error, ready) => {
    const { driver, client } = postgresInterruptedHarness(
      committed,
      error,
      ready,
    );
    const result = await driver.query(script, undefined, WRITE_OPTIONS);
    expectInterruptedPartial(result, { number: 4, of: 4 });
    // The session is discarded, not reused after the interruption.
    expect(client.release).toHaveBeenCalledWith(true);
  });

  it("still throws when nothing was committed before the connection broke", async () => {
    const { driver } = postgresInterruptedHarness(["INSERT 0 1"]);
    await expect(
      driver.query(
        "INSERT INTO t VALUES (1); SELECT pg_sleep(30)",
        undefined,
        WRITE_OPTIONS,
      ),
    ).rejects.toThrow(/Connection terminated/);
  });
});
