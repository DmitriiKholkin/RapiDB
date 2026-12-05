import { describe, expect, it } from "vitest";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// The Query Editor's runs (no own session, so no write tracking): a batch
// whose statement fails after an earlier one changed rows must say so, as
// that change can stay; the error alone reads as if nothing happened.
describe("mssql editor batch that fails after earlier writes", () => {
  it("warns about an autocommitted TRUNCATE before a later error", async () => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_editor_truncate_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id int); INSERT INTO ${table} VALUES (1);`,
      );
      const result = await driver
        .query(`TRUNCATE TABLE ${table}; SELECT 1/0;`, undefined, {
          hardCap: 100,
        })
        .catch((error: unknown) => error);
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual([]);
      expect(result).toMatchObject({
        error: expect.stringMatching(/divide by zero/i),
        writeReport: {
          summary: expect.stringMatching(/may already be committed/),
        },
      });
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}`)
        .finally(() => driver.disconnect());
    }
  });

  it.each([
    "ON",
    "OFF",
  ] as const)("warns about autocommitted TRUNCATE outside the rollback with XACT_ABORT %s", async (setting) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_editor_tx_truncate_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id int PRIMARY KEY); INSERT INTO ${table} VALUES (1);`,
      );
      const result = await driver.query(
        `SET XACT_ABORT ${setting}; TRUNCATE TABLE ${table}; BEGIN TRAN;
        INSERT INTO ${table} VALUES (2); INSERT INTO ${table} VALUES (2);`,
        undefined,
        { hardCap: 100 },
      );
      expect(result.error).toMatch(/PRIMARY KEY/);
      expect(result.writeReport?.summary).toContain(
        "Changes outside a rolled-back transaction may already be committed.",
      );
      expect(result.writeReport?.summary).toMatch(
        setting === "ON"
          ? /rolled back.*at the error/i
          : /rolled back.*reset the session/i,
      );
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual([]);
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}`)
        .finally(() => driver.disconnect());
    }
  });

  it.each([
    ["without result sets", "INSERT INTO {t} VALUES ('P1');", /PRIMARY KEY/],
    ["with a result set", "SELECT 1 AS n;\nSELECT 1/0;", /divide by zero/i],
  ] as const)("says data changes may be committed %s", async (label, rest, error) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_editor_earlier_work_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `IF OBJECT_ID('${table}') IS NOT NULL DROP TABLE ${table}; CREATE TABLE ${table} (code varchar(10) PRIMARY KEY); INSERT INTO ${table} VALUES ('P1');`,
      );
      const result = await driver.query(
        `INSERT INTO ${table} VALUES ('P9');\n${rest.replace("{t}", table)}`,
        undefined,
        { hardCap: 100 },
      );
      expect(result.error).toMatch(error);
      expect(result.serverReportedError).toBe(true);
      if (label === "with a result set") {
        expect(result.resultSets?.[0]?.rows).toEqual([{ __col_0: 1 }]);
      }
      expect(result.writeReport?.summary).toBe(
        "Data-changing statements completed; any changes they made may already be committed.",
      );
      const rows = await driver.query(
        `SELECT code FROM ${table} ORDER BY code`,
      );
      expect(rows.rows).toEqual([{ __col_0: "P1" }, { __col_0: "P9" }]);

      // A failing first statement is still the plain error.
      await expect(
        driver.query(`INSERT INTO ${table} VALUES ('P1');`, undefined, {
          hardCap: 100,
        }),
      ).rejects.toThrow(/PRIMARY KEY/);
    } finally {
      await driver
        .query(`IF OBJECT_ID('${table}') IS NOT NULL DROP TABLE ${table}`)
        .catch(() => {});
      await driver.disconnect();
    }
  });

  it.each([
    "ON",
    "OFF",
  ] as const)("reports rollback of the editor transaction with XACT_ABORT %s", async (setting) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_editor_rollback_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id int PRIMARY KEY); INSERT INTO ${table} VALUES (1);`,
      );
      await expect(
        driver.query(
          `SET XACT_ABORT ${setting}; BEGIN TRAN; INSERT INTO ${table} VALUES (1);`,
          undefined,
          { hardCap: 100 },
        ),
      ).rejects.toThrow(/PRIMARY KEY/);
      const result = await driver.query(
        `SET XACT_ABORT ${setting}; BEGIN TRAN; SET NOCOUNT ON; INSERT INTO ${table} VALUES (2); INSERT INTO ${table} VALUES (1);`,
        undefined,
        { hardCap: 100 },
      );
      expect(result.error).toMatch(/PRIMARY KEY/);
      expect(result.writeReport?.summary).toMatch(
        setting === "ON"
          ? /rolled back.*at the error/i
          : /rolled back.*reset the session/i,
      );
      expect(result.writeReport?.summary).not.toMatch(
        /may already be committed/,
      );
      expect((await driver.query(`SELECT id FROM ${table}`)).rows).toEqual([
        { __col_0: 1 },
      ]);
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}`)
        .finally(() => driver.disconnect());
    }
  });

  it.each([
    { ending: "ROLLBACK", kept: false },
    { ending: "COMMIT", kept: true },
  ])("only warns about editor changes that can survive $ending", async ({
    ending,
    kept,
  }) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_editor_tx_end_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id int PRIMARY KEY); INSERT INTO ${table} VALUES (1);`,
      );
      const script = `BEGIN TRAN; INSERT INTO ${table} VALUES (2); ${ending};
        GO
        ${kept ? `SET XACT_ABORT OFF; BEGIN TRAN; INSERT INTO ${table} VALUES (3);` : ""}
        INSERT INTO ${table} VALUES (1);`;
      const result = await driver.query(script, undefined, { hardCap: 100 });
      expect(result.error).toMatch(/PRIMARY KEY/);
      if (kept)
        expect(result.writeReport?.summary).toMatch(
          /rolled back.*reset the session/i,
        );
      expect(
        result.writeReport?.summary?.includes("may already be committed") ??
          false,
      ).toBe(kept);
      expect(
        (await driver.query(`SELECT id FROM ${table} ORDER BY id`)).rows,
      ).toEqual(kept ? [{ __col_0: 1 }, { __col_0: 2 }] : [{ __col_0: 1 }]);
    } finally {
      await driver
        .query(`DROP TABLE IF EXISTS ${table}`)
        .finally(() => driver.disconnect());
    }
  });
});
