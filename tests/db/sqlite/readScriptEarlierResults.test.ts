import { afterEach, describe, expect, it } from "vitest";
import { SQLiteCoreDriver } from "../../../src/extension/dbDrivers/sqliteCore";
import type { SQLiteDatabase } from "../../../src/extension/dbDrivers/sqliteRuntime";

// A read (run_query, a read-only connection) keeps the result sets of the
// statements before the one that failed, and names that statement.
describe("SQLite read script that fails part-way", () => {
  const driver = new SQLiteCoreDriver({
    id: "read-script-earlier-results",
    name: "Read script earlier results",
    type: "sqlite",
    filePath: ":memory:",
  });

  afterEach(async () => {
    await driver.disconnect();
  });

  async function connect() {
    await driver.connect();
    const { db } = driver as unknown as { db: SQLiteDatabase | null };
    if (!db) throw new Error("Expected an open SQLite test database");
    db.exec(
      "CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1), (2);",
    );
    return db;
  }

  it("returns the earlier result sets and the failed statement's number", async () => {
    const db = await connect();
    const result = await driver.query(
      "SELECT 1 AS one; SELECT id FROM items ORDER BY id; SELECT * FROM missing_table; SELECT 2 AS two",
      undefined,
      { readOnly: true },
    );

    expect(
      result.resultSets?.map(({ columns, rows }) => ({ columns, rows })),
    ).toEqual([
      { columns: ["one"], rows: [{ __col_0: 1 }] },
      { columns: ["id"], rows: [{ __col_0: 1 }, { __col_0: 2 }] },
    ]);
    expect(result).toMatchObject({
      error: expect.stringContaining("no such table: missing_table"),
      serverReportedError: true,
      failedStatement: { number: 3, of: 4 },
    });
    // A read reports no write outcome.
    expect(result.writeReport).toBeUndefined();
    expect(db.inTransaction).toBe(false);
  });

  it("names the first statement when it fails", async () => {
    await connect();
    const result = await driver.query(
      "SELECT no_col_zz FROM items; SELECT 1 AS one",
      undefined,
      { readOnly: true },
    );
    expect(result.resultSets).toBeUndefined();
    expect(result).toMatchObject({
      error: expect.stringContaining("no such column: no_col_zz"),
      failedStatement: { number: 1, of: 2 },
    });
  });

  it("still throws for a script that is not a read", async () => {
    await connect();
    await expect(
      driver.query("SELECT 1 AS one; SELECT * FROM missing_table"),
    ).rejects.toThrow(/no such table: missing_table/);
  });
});
