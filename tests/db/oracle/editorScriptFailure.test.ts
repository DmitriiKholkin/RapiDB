import { describe, expect, it } from "vitest";
import { MutationNotExecutedError } from "../../../src/extension/dbDrivers/mutationExecutionState";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// The Query Editor's runs (no own session, so none of MCP's write tracking):
// a script that fails after earlier statements must say which one failed and
// what became of the earlier ones, which RapiDB rolls back unless something
// in the script committed them.
describe("oracle editor script that fails after earlier statements", () => {
  it("classifies refused Oracle table transactions as not executed", async () => {
    const driver = createDriver(
      "oracle",
      await resolveConnectionSeed("oracle"),
    );
    const table = `HK_REFUSAL_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(`CREATE TABLE ${table} (id NUMBER PRIMARY KEY)`);
      await driver.query(`INSERT INTO ${table} VALUES (1)`);
      for (const [sql, code] of [
        [`INSERT INTO ${table} VALUES (1)`, "ORA-00001"],
        [
          `UPDATE ${table} SET id = TO_NUMBER('not numeric') WHERE id = 1`,
          "ORA-01722",
        ],
      ]) {
        const failure = driver.runTransaction([{ sql }]);
        await expect(failure).rejects.toBeInstanceOf(MutationNotExecutedError);
        await expect(failure).rejects.toThrow(code);
      }
    } finally {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.disconnect();
    }
  });

  it("keeps the table mutation outcome unknown when a failing trigger committed independently", async () => {
    const driver = createDriver(
      "oracle",
      await resolveConnectionSeed("oracle"),
    );
    const table = `HK_TRIGGER_TARGET_${process.pid}`;
    const audit = `HK_TRIGGER_AUDIT_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(`CREATE TABLE ${table} (id NUMBER PRIMARY KEY)`);
      await driver.query(`CREATE TABLE ${audit} (id NUMBER PRIMARY KEY)`);
      await driver.query(`
        CREATE TRIGGER ${table}_BI BEFORE INSERT ON ${table} FOR EACH ROW
        DECLARE
          PRAGMA AUTONOMOUS_TRANSACTION;
        BEGIN
          INSERT INTO ${audit} VALUES (:new.id);
          COMMIT;
          RAISE_APPLICATION_ERROR(-20001, 'trigger refused insert');
        END;
      `);
      const failure = driver.runTransaction([
        { sql: `INSERT INTO ${table} VALUES (1)` },
      ]);
      await expect(failure).rejects.toThrow(/ORA-04088/);
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual([]);
      expect((await driver.query(`SELECT id FROM ${audit}`)).rows).toEqual([
        { __col_0: "1" },
      ]);
      await expect(failure).rejects.not.toBeInstanceOf(
        MutationNotExecutedError,
      );
    } finally {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.query(`DROP TABLE ${audit} PURGE`).catch(() => undefined);
      await driver.disconnect();
    }
  });

  it.each([
    { options: {}, commit: false },
    { options: { hardCap: 100 }, commit: false },
    { options: {}, commit: true },
    { options: { hardCap: 100 }, commit: true },
  ])("reports earlier work (commit: $commit, options: $options)", async ({
    options,
    commit,
  }) => {
    const config = await resolveConnectionSeed("oracle");
    const driver = createDriver("oracle", config);
    const table = `HK_EDITOR_FAIL_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.query(`CREATE TABLE ${table} (id NUMBER PRIMARY KEY)`);

      const result = await driver.query(
        `INSERT INTO ${table} VALUES (1);\n${commit ? "COMMIT;\n" : ""}SELECT * FROM hk_editor_missing_${process.pid};`,
        undefined,
        options,
      );
      expect(result.error).toMatch(/ORA-00942/);
      expect(result.serverReportedError).toBe(true);
      const failed = commit ? 3 : 2;
      expect(result.failedStatement).toEqual({ number: failed, of: failed });
      const kept = await driver.query(`SELECT COUNT(*) AS n FROM ${table}`);
      expect(kept.rows).toEqual([{ __col_0: commit ? 1 : 0 }]);
      expect(result.writeReport?.status).toBe(commit ? "partial" : "failed");
      expect(result.writeReport?.summary).toMatch(
        commit
          ? /COMMIT in the script committed earlier changes/
          : /rolled back the uncommitted work.*does not undo autonomous transactions or sequence increments/,
      );

      // A failing first statement is still the plain error.
      await expect(
        driver.query(
          `SELECT * FROM hk_editor_missing_${process.pid}`,
          undefined,
          options,
        ),
      ).rejects.toThrow(/ORA-00942/);
    } finally {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.disconnect();
    }
  });

  it("reports that successful DDL committed earlier changes", async () => {
    const config = await resolveConnectionSeed("oracle");
    const driver = createDriver("oracle", config);
    const table = `HK_EDITOR_DML_${process.pid}`;
    const created = `HK_EDITOR_DDL_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(`CREATE TABLE ${table} (id NUMBER PRIMARY KEY)`);
      const result = await driver.query(
        `
        INSERT INTO ${table} VALUES (1);
        CREATE TABLE ${created} (id NUMBER PRIMARY KEY);
        SELECT * FROM hk_editor_missing_${process.pid};
      `,
        undefined,
        { hardCap: 100 },
      );
      expect(result.error).toMatch(/ORA-00942/);
      expect(result.failedStatement).toEqual({ number: 3, of: 3 });
      expect(result.writeReport).toMatchObject({
        status: "partial",
        summary: expect.stringMatching(
          /DDL statement in the script committed earlier changes/,
        ),
      });
      expect(
        (await driver.query(`SELECT COUNT(*) FROM ${table}`)).rows,
      ).toEqual([{ __col_0: 1 }]);
    } finally {
      await driver.query(`DROP TABLE ${created} PURGE`).catch(() => undefined);
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.disconnect();
    }
  });

  it("names a failed first statement of a script without reporting earlier work", async () => {
    const config = await resolveConnectionSeed("oracle");
    const driver = createDriver("oracle", config);
    await driver.connect();
    try {
      const result = await driver.query(
        `SELECT * FROM hk_editor_missing_${process.pid}; SELECT 1 FROM dual;`,
        undefined,
        { hardCap: 100, retainScriptFailure: true },
      );
      expect(result.error).toMatch(/ORA-00942/);
      expect(result.serverReportedError).toBe(true);
      expect(result.failedStatement).toEqual({ number: 1, of: 2 });
      expect(result.writeReport?.summary).toBe(
        "Later statements were not sent.",
      );
    } finally {
      await driver.disconnect();
    }
  });

  it("reports that Oracle rolled back when the editor's closing commit fails", async () => {
    const config = await resolveConnectionSeed("oracle");
    const driver = createDriver("oracle", config);
    const table = `HK_EDITOR_DEFER_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id NUMBER PRIMARY KEY, v NUMBER CHECK (v > 0) DEFERRABLE INITIALLY DEFERRED)`,
      );
      const result = await driver.query(
        `INSERT INTO ${table} VALUES (1, 0)`,
        undefined,
        { hardCap: 100 },
      );
      expect(result.error).toMatch(/ORA-02091/);
      expect(result.failedStatement).toBeUndefined();
      expect(result).toHaveProperty("closingCommitFailed", true);
      expect(result.writeReport).toMatchObject({
        status: "failed",
        summary:
          "Oracle rolled back the transaction. A rollback does not undo autonomous transactions or sequence increments.",
      });
      const none = await driver.query(`SELECT COUNT(*) AS n FROM ${table}`);
      expect(none.rows).toEqual([{ __col_0: 0 }]);
    } finally {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.disconnect();
    }
  });
});
