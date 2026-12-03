import { randomUUID } from "node:crypto";
import type { Pool } from "mysql2/promise";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MySQLDriver } from "../../../src/extension/dbDrivers/mysql";
import { queryNoEffectReason } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import type { QueryResult } from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";

// How an MCP write classifies the statements of a failing MySQL script
// whose text the session's settings bear on: backslashes in string literals
// (NO_BACKSLASH_ESCAPES), localized OK packets (lc_messages), and SET
// statements that read global settings. Mocked counterparts:
// tests/node/mysqlScriptOutcomeClassification.test.ts.
describe("MySQL script outcome classification (live)", () => {
  const table = `qa_oc_${randomUUID().replaceAll("-", "").slice(0, 16)}`;
  const drivers: MySQLDriver[] = [];
  let external: MySQLDriver;

  /** A driver whose sessions all run `init` first. */
  const sessionDriver = async (init: string) => {
    const driver = new MySQLDriver(await resolveConnectionSeed("mysql"));
    await driver.connect();
    const pool = (driver as unknown as { pool: Pool }).pool;
    pool.on("connection", (connection) => {
      connection.query(init);
    });
    const connection = await pool.getConnection();
    await connection.query(init);
    connection.release();
    drivers.push(driver);
    return driver;
  };
  const outcome = async (
    driver: MySQLDriver,
    text: string,
  ): Promise<{ result?: QueryResult; error?: unknown }> => {
    try {
      return {
        result: await driver.query(text.replaceAll("<t>", table), undefined, {
          ownSession: true,
          hardCap: 101,
        }),
      };
    } catch (error) {
      return { error };
    }
  };
  const rows = async () =>
    (await external.query(`SELECT id, p FROM ${table} ORDER BY id`)).rows.map(
      (row) => Object.values(row).map(String),
    );
  const reset = async () => {
    await external.query(`DELETE FROM ${table}`);
    await external.query(`INSERT INTO ${table} (id, p) VALUES (1, 'one')`);
  };

  beforeAll(async () => {
    external = new MySQLDriver(await resolveConnectionSeed("mysql"));
    await external.connect();
    const created = await external.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, p VARCHAR(100)) ENGINE=InnoDB`,
    );
    expect(created.error).toBeUndefined();
  });

  afterAll(async () => {
    try {
      await external.query(`DROP TABLE IF EXISTS ${table}`);
      await external.query(`DROP TABLE IF EXISTS ${table}_c`);
    } finally {
      await Promise.all(
        [external, ...drivers].map((driver) => driver.disconnect()),
      );
    }
  });

  const ESCAPE_MODE = "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'";
  const LITERAL_MODE =
    "SET SESSION sql_mode = 'STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES'";

  // The first literal reads the same way in both modes (a Windows path);
  // the second only in its own mode, so the script is split on that mode.
  it.each([
    ["the default mode", ESCAPE_MODE, String.raw`'C:\temp\x'`],
    ["the default mode", ESCAPE_MODE, String.raw`'it\'s'`],
    ["NO_BACKSLASH_ESCAPES", LITERAL_MODE, String.raw`'C:\temp\x'`],
    ["NO_BACKSLASH_ESCAPES", LITERAL_MODE, String.raw`'C:\'`],
  ])("reports failed for a duplicate-key INSERT under %s (%s) with %s", async (_, init, literal) => {
    const driver = await sessionDriver(init);
    await reset();
    const { result, error } = await outcome(
      driver,
      `INSERT INTO <t> (id, p) VALUES (1, ${literal})`,
    );
    expect(await rows()).toEqual([["1", "one"]]);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it.each([
    ["the default mode", ESCAPE_MODE, String.raw`'C:\temp\x'`],
    ["NO_BACKSLASH_ESCAPES", LITERAL_MODE, String.raw`'C:\'`],
  ])("reports failed for a CREATE TABLE IF NOT EXISTS that did nothing under %s (%s), with a backslash default %s", async (_, init, literal) => {
    const driver = await sessionDriver(init);
    await reset();
    const { result, error } = await outcome(
      driver,
      `CREATE TABLE IF NOT EXISTS <t> (id INT, p VARCHAR(100) DEFAULT ${literal}); INSERT INTO <t> (id) VALUES (1);`,
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it.each([
    ["the default mode", ESCAPE_MODE, String.raw`'C:\temp\x'`],
    ["NO_BACKSLASH_ESCAPES", LITERAL_MODE, String.raw`'C:\'`],
  ])("reports partial when an INSERT with a backslash literal committed under %s (%s): %s", async (_, init, literal) => {
    const driver = await sessionDriver(init);
    await reset();
    const { result, error } = await outcome(
      driver,
      `INSERT INTO <t> (id, p) VALUES (2, ${literal}); INSERT INTO <t> (id) VALUES (1);`,
    );
    expect((await rows()).map(([id]) => id)).toEqual(["1", "2"]);
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reports failed after a SET that reads a global setting into a user variable", async () => {
    const driver = await sessionDriver(ESCAPE_MODE);
    await reset();
    const { result, error } = await outcome(
      driver,
      "SET @saved = @@GLOBAL.sql_mode, @limit = @@GLOBAL.max_connections; SELECT * FROM <t>_missing;",
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/doesn't exist/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  // lc_messages localizes the OK packet's "Rows matched: 1  Changed: 0".
  describe("with lc_messages = fr_FR", () => {
    const FRENCH = "SET SESSION lc_messages = 'fr_FR'";

    it("sends a localized UPDATE OK packet (precondition)", async () => {
      const driver = await sessionDriver(FRENCH);
      await reset();
      const pool = (driver as unknown as { pool: Pool }).pool;
      const connection = await pool.getConnection();
      try {
        await connection.query(FRENCH);
        const [header] = await connection.query(
          `UPDATE ${table} SET p = p WHERE id = 1`,
        );
        expect(String(Reflect.get(Object(header), "info"))).toMatch(
          /Enregistrements correspondants/,
        );
      } finally {
        connection.release();
      }
    });

    it("does not report partial after an UPDATE that matched a row without changing it", async () => {
      const driver = await sessionDriver(FRENCH);
      await reset();
      const { result, error } = await outcome(
        driver,
        "UPDATE <t> SET p = p WHERE id = 1; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await rows()).toEqual([["1", "one"]]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    it("still reports partial after a localized multi-row INSERT", async () => {
      const driver = await sessionDriver(FRENCH);
      await reset();
      const { result } = await outcome(
        driver,
        "INSERT INTO <t> (id) VALUES (2), (3); INSERT INTO <t> (id) VALUES (1);",
      );
      expect((await rows()).map(([id]) => id)).toEqual(["1", "2", "3"]);
      expect(result?.writeReport?.status).toBe("partial");
      expect(result?.affectedRows).toBe(2);
    });
  });
});
