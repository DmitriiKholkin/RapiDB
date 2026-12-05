import { describe, expect, it } from "vitest";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// MySQL sends each statement of a script as a request of its own, so a
// result that carries an error names the statement that failed: a single
// statement that fails after its columns came is that statement, not the
// one after it.
describe("mysql failed statement position", () => {
  it("names the statement that failed after returning results", async () => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    await driver.connect();
    try {
      const recursion =
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<1002) SELECT n FROM seq";
      const missing = `SELECT 1 AS one; SELECT * FROM failed_statement_missing_${process.pid}`;
      for (const options of [
        { readOnly: true, hardCap: 50 },
        { readOnly: true },
      ]) {
        const label = JSON.stringify(options);
        if (options.hardCap !== undefined) {
          const single = await driver.query(recursion, undefined, options);
          expect(single.error, label).toMatch(/Recursive query aborted/);
          expect(single.failedStatement, label).toEqual({ number: 1, of: 1 });
        }
        const script = await driver.query(missing, undefined, options);
        expect(script.error, label).toMatch(/doesn't exist/);
        expect(script.failedStatement, label).toEqual({ number: 2, of: 2 });
      }
    } finally {
      await driver.disconnect();
    }
  });

  // The Query Editor's path: earlier statements wrote (no result sets) and
  // then one failed. Their work stays in autocommit mode, so the result must
  // say which statement failed instead of reporting the error alone.
  it("names the failed statement after earlier writes", async () => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    const table = `hk_failed_statement_writes_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(`CREATE TABLE ${table} (id INT PRIMARY KEY)`);
      // The editor passes hardCap (bounded results); other callers do not.
      for (const [id, options] of [
        [1, { hardCap: 50 }],
        [2, {}],
      ] as const) {
        const label = JSON.stringify(options);
        const result = await driver.query(
          `INSERT INTO ${table} VALUES (${id}); INSERT INTO ${table} VALUES (${id})`,
          undefined,
          options,
        );
        expect(result.error, label).toMatch(/Duplicate entry/);
        expect(result.serverReportedError, label).toBe(true);
        expect(result.failedStatement, label).toEqual({ number: 2, of: 2 });
        expect(result.affectedRows, label).toBe(1);
      }
      const rows = await driver.query(`SELECT id FROM ${table}`);
      expect(rows.rowCount).toBe(2);
    } finally {
      await driver.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      await driver.disconnect();
    }
  });

  it.each([
    { hardCap: 50 },
    {},
  ])("names a failing first statement (%j)", async (options) => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    await driver.connect();
    try {
      const result = await driver.query(
        `SELECT * FROM hk_missing_${process.pid}; SELECT 1`,
        undefined,
        options,
      );
      expect(result.error).toMatch(/doesn't exist/);
      expect(result.serverReportedError).toBe(true);
      expect(result.failedStatement).toEqual({ number: 1, of: 2 });
      expect(result.resultSets).toBeUndefined();
      expect(result.writeReport?.summary).toBe(
        "Later statements were not sent.",
      );
    } finally {
      await driver.disconnect();
    }
  });

  it("reports a script's own rollback before a failing write and does not imply reads wrote", async () => {
    const driver = createDriver("mysql", await resolveConnectionSeed("mysql"));
    const table = `hk_rollback_write_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id INT PRIMARY KEY) ENGINE=InnoDB`,
      );
      await driver.query(`INSERT INTO ${table} VALUES (1)`);
      const refused = await driver.query(
        `BEGIN; INSERT INTO ${table} VALUES (2); ROLLBACK; INSERT INTO ${table} VALUES (1)`,
        undefined,
        { hardCap: 100 },
      );
      expect(refused.error).toContain(
        "The script's ROLLBACK undid its earlier changes.",
      );
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual([
        { __col_0: 1 },
      ]);
      const readAfterRollback = await driver.query(
        `BEGIN; INSERT INTO ${table} VALUES (2); ROLLBACK; SELECT 1; INSERT INTO ${table} VALUES (1)`,
        undefined,
        { hardCap: 100 },
      );
      expect(readAfterRollback.failedStatement).toEqual({ number: 5, of: 5 });
      expect(readAfterRollback.error).toContain("Duplicate entry");
      expect(readAfterRollback.error).toContain(
        "The script's ROLLBACK undid its earlier changes.",
      );
      expect(readAfterRollback.writeReport?.summary).toContain(
        "rollback covers only the statements before it",
      );
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual([
        { __col_0: 1 },
      ]);
      const reads = await driver.query(
        `SELECT 1; SELECT 2; SELECT * FROM ${table}_missing`,
        undefined,
        { hardCap: 100 },
      );
      expect(reads.writeReport?.summary).toBe(
        "Earlier SELECT statements completed.",
      );
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}`)
        .finally(() => driver.disconnect());
    }
  });

  it.each([
    [{ hardCap: 50 }, "InnoDB", "rollback", []],
    [{}, "InnoDB", "rollback", []],
    [{ hardCap: 50 }, "InnoDB", "commit", [1]],
    [{ hardCap: 50 }, "InnoDB", "ddl", [1]],
    [{ hardCap: 50 }, "MyISAM", "rollback", [1]],
    [{}, "MyISAM", "rollback", [1]],
  ] as const)("reports a confirmed script rollback (%j, %s, %s)", async (options, engine, ending, kept) => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    const table = `hk_script_rollback_${process.pid}`;
    const ddl = `hk_script_ddl_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id INT PRIMARY KEY) ENGINE=${engine}`,
      );
      const beforeRollback =
        ending === "commit"
          ? "COMMIT; "
          : ending === "ddl"
            ? `CREATE TABLE ${ddl} (id INT); `
            : "";
      const result = await driver.query(
        `BEGIN; INSERT INTO ${table} VALUES (1); ${beforeRollback}ROLLBACK; SELECT * FROM hk_missing_${process.pid};`,
        undefined,
        options,
      );
      expect(result.error).toMatch(/doesn't exist/);
      expect(result.batchRolledBack === true).toBe(kept.length === 0);
      if (kept.length === 0) {
        expect(result.error).toContain(
          "The script's ROLLBACK undid its earlier changes.",
        );
      }
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual(
        kept.map((id) => ({ __col_0: id })),
      );
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}, ${ddl}`)
        .finally(() => driver.disconnect());
    }
  });

  it.each([
    [{ hardCap: 50 }, "InnoDB", false, []],
    [{}, "InnoDB", false, []],
    [{ hardCap: 50 }, "InnoDB", true, [1]],
    [{ hardCap: 50 }, "MyISAM", false, [2]],
  ] as const)("marks a whole rollback only if no work stayed (%j, %s, earlier commit: %s)", async (options, engine, earlierCommit, kept) => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    const table = `hk_editor_rollback_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id INT PRIMARY KEY) ENGINE=${engine}`,
      );
      const before = earlierCommit ? `INSERT INTO ${table} VALUES (1); ` : "";
      const result = await driver.query(
        `${before}BEGIN; INSERT INTO ${table} VALUES (2); SELECT id FROM ${table}; INSERT INTO ${table} VALUES (2);`,
        undefined,
        options,
      );
      expect(result.error).toMatch(
        /Duplicate entry.*Unfinished MySQL transaction was rolled back/,
      );
      expect(result.error).toContain(
        "Earlier commits and changes to nontransactional tables (such as MyISAM) are not undone.",
      );
      expect(result.batchRolledBack === true).toBe(kept.length === 0);
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual(
        kept.map((id) => ({ __col_0: id })),
      );
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}`)
        .finally(() => driver.disconnect());
    }
  });
});
