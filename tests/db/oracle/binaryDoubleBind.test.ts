import { describe, expect, it } from "vitest";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// BINARY_DOUBLE holds values far outside NUMBER's range (about 1e126). A
// grid edit binds them as the column's type, not as NUMBER (NJS-115).
describe("oracle BINARY_DOUBLE edits inside and outside NUMBER's range", () => {
  it.each([
    ["1e300", "-2.5e-300", 1e300, -2.5e-300],
    ["1.5", "3e38", 1.5, 3e38],
  ])("stores %s and %s", async (firstText, secondText, first, second) => {
    const config = await resolveConnectionSeed("oracle");
    const driver = createDriver("oracle", config);
    const table = `HK_BINARY_DOUBLE_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.query(
        `CREATE TABLE ${table} (id NUMBER PRIMARY KEY, d1 BINARY_DOUBLE, d2 BINARY_DOUBLE)`,
      );
      await driver.query(`INSERT INTO ${table} VALUES (1, 0, 0)`);
      const schema = String(config.username ?? "").toUpperCase();
      const columns = await driver.describeColumns("", schema, table);
      const column = (name: string) => {
        const found = columns.find((entry) => entry.name === name);
        if (!found) throw new Error(`missing column ${name}`);
        return found;
      };
      await driver.runTransaction([
        {
          sql: `UPDATE ${table} SET d1 = :1, d2 = :2 WHERE id = 1`,
          params: [
            driver.coerceInputValue(firstText, column("D1")),
            driver.coerceInputValue(secondText, column("D2")),
          ],
          expectedAffectedRows: 1,
        },
      ]);
      const stored = await driver.query(
        `SELECT TO_CHAR(d1) AS d1, TO_CHAR(d2) AS d2 FROM ${table}`,
      );
      const [row] = stored.rows as Array<Record<string, unknown>>;
      expect(Number(row.__col_0)).toBe(first);
      expect(Number(row.__col_1)).toBe(second);

      // A NUMBER column cannot hold such a value: Oracle says so.
      if (first > 1e126) {
        await expect(
          driver.runTransaction([
            {
              sql: `UPDATE ${table} SET id = :1 WHERE id = 1`,
              params: [first],
            },
          ]),
        ).rejects.toThrow(/ORA-/);
      }
    } finally {
      await driver.query(`DROP TABLE ${table} PURGE`).catch(() => undefined);
      await driver.disconnect();
    }
  });
});
