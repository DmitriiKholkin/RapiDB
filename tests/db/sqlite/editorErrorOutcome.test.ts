import { afterEach, describe, expect, it } from "vitest";
import { isServerReportedQueryError } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import { SQLiteDriver } from "../../../src/extension/dbDrivers/sqlite";

// The Query Editor shows "Previous query outcome is unknown" for an error the
// database did not report. A statement SQLite refuses to prepare reaches the
// editor from the SQLite process under another name than SqliteError: it must
// still count as SQLite's own answer, whose outcome is known.
describe("SQLite errors the Query Editor gets", () => {
  const drivers: SQLiteDriver[] = [];
  afterEach(async () => {
    await Promise.all(drivers.splice(0).map((driver) => driver.disconnect()));
  });

  it.each([
    ["an incomplete statement after a SELECT", "SELECT 1 AS a, 2 AS b; SELECT"],
    ["an incomplete statement alone", "SELECT"],
    ["a syntax error after a SELECT", "SELECT 1; SELEC 2"],
    [
      "a missing table with interrupt in its name",
      "SELECT * FROM interrupt_log",
    ],
  ])("counts %s as reported by SQLite", async (_, sql) => {
    const driver = new SQLiteDriver({
      id: "editor-error-outcome",
      name: "Editor error outcome",
      type: "sqlite",
      filePath: ":memory:",
    } as never);
    drivers.push(driver);
    await driver.connect();
    const outcome = await driver.query(sql).catch((error: unknown) => error);
    if (outcome instanceof Error) {
      expect(isServerReportedQueryError(outcome)).toBe(true);
    } else {
      expect(outcome).toMatchObject({
        error: expect.any(String),
        serverReportedError: true,
      });
    }
  });

  it("keeps the earlier rows when a script fails on a table named interrupt_log", async () => {
    const driver = new SQLiteDriver({
      id: "editor-interrupt-log",
      name: "Editor interrupt log",
      type: "sqlite",
      filePath: ":memory:",
    } as never);
    drivers.push(driver);
    await driver.connect();
    const result = await driver.query(
      "SELECT 'earlier' AS value; SELECT * FROM interrupt_log",
      undefined,
      { hardCap: 100, retainRolledBackResults: true },
    );
    expect(result).toMatchObject({
      error: expect.stringContaining("no such table: interrupt_log"),
      serverReportedError: true,
      batchRolledBack: true,
      failedStatement: { number: 2, of: 2 },
      resultSets: [{ rows: [{ __col_0: "earlier" }] }],
    });
  });

  it("keeps earlier rows and reports autocommit when a PRAGMA-first script fails", async () => {
    const driver = new SQLiteDriver({
      id: "editor-autocommit",
      name: "Autocommit",
      type: "sqlite",
      filePath: ":memory:",
    } as never);
    drivers.push(driver);
    await driver.connect();
    await driver.query("CREATE TABLE entries(id INTEGER PRIMARY KEY)");
    const result = await driver.query(
      "PRAGMA foreign_keys = ON; INSERT INTO entries VALUES (1); SELECT id FROM entries; INSERT INTO entries VALUES (1)",
      undefined,
      { hardCap: 100, retainRolledBackResults: true },
    );
    expect(result).toMatchObject({
      failedStatement: { number: 4, of: 4 },
      serverReportedError: true,
      resultSets: [{ rows: [{ __col_0: 1 }] }],
      writeReport: {
        summary: expect.stringMatching(/earlier work.*committed/i),
      },
    });
    expect((await driver.query("SELECT id FROM entries")).rows).toEqual([
      { __col_0: 1 },
    ]);
  });

  // SQLite runs a script of plain statements in one savepoint and rolls it
  // back whole on an error: the box must say that statement 1's write is
  // gone too, or the user may assume it committed.
  it("says a failed script was rolled back whole", async () => {
    const driver = new SQLiteDriver({
      id: "editor-script-rollback",
      name: "Editor script rollback",
      type: "sqlite",
      filePath: ":memory:",
    } as never);
    drivers.push(driver);
    await driver.connect();
    await driver.query(
      "CREATE TABLE hk_log(msg TEXT); CREATE TABLE hk_t(id INTEGER PRIMARY KEY); INSERT INTO hk_t VALUES (1)",
    );
    const result = await driver.query(
      "INSERT INTO hk_log VALUES ('one'); SELECT 'earlier' AS value; INSERT INTO hk_t VALUES (1); SELECT 'never'",
      undefined,
      { hardCap: 100, retainRolledBackResults: true },
    );
    expect(result.error).toMatch(/UNIQUE constraint failed: hk_t\.id/);
    expect(result.error).toMatch(
      /SQLite rolled back the whole script: none of its statements were kept\./,
    );
    expect(result).toMatchObject({
      batchRolledBack: true,
      serverReportedError: true,
      failedStatement: { number: 3, of: 4 },
      resultSets: [{ rows: [{ __col_0: "earlier" }] }],
    });
    expect(result.affectedRows).toBeUndefined();
    const rows = await driver.query("SELECT count(*) AS n FROM hk_log");
    expect(rows.rows[0]).toMatchObject({ __col_0: 0 });
    await driver.query("DROP TABLE hk_log; DROP TABLE hk_t");
  });

  it("keeps results when deferred foreign keys fail at the closing RELEASE", async () => {
    const driver = new SQLiteDriver({
      id: "editor-release-rollback",
      name: "Editor release rollback",
      type: "sqlite",
      filePath: ":memory:",
    } as never);
    drivers.push(driver);
    await driver.connect();
    await driver.query(`
      CREATE TABLE hk_parent(id INTEGER PRIMARY KEY);
      CREATE TABLE hk_child(parent_id INTEGER REFERENCES hk_parent(id) DEFERRABLE INITIALLY DEFERRED);
    `);
    try {
      const result = await driver.query(
        "INSERT INTO hk_child VALUES (1); SELECT parent_id FROM hk_child;",
        undefined,
        { hardCap: 100, retainRolledBackResults: true },
      );
      expect(result).toMatchObject({
        error: expect.stringMatching(
          /FOREIGN KEY constraint failed.*SQLite rolled back the whole script/,
        ),
        closingReleaseFailed: true,
        batchRolledBack: true,
        serverReportedError: true,
        resultSets: [{ rows: [{ __col_0: 1 }] }],
      });
      expect(result.failedStatement).toBeUndefined();
      expect(result.affectedRows).toBeUndefined();
      expect((await driver.query("SELECT * FROM hk_child")).rows).toEqual([]);
    } finally {
      await driver.query("DROP TABLE hk_child; DROP TABLE hk_parent");
    }
  });
});
