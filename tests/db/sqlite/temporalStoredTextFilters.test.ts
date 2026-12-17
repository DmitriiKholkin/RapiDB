import { afterEach, describe, expect, it } from "vitest";
import { SQLiteDriver } from "../../../src/extension/dbDrivers/sqlite";
import { SQLiteCoreDriver } from "../../../src/extension/dbDrivers/sqliteCore";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import type {
  FilterExpression,
  FilterOperator,
} from "../../../src/shared/tableTypes";
import { createFakeConnectionManager } from "../../support/fakeConnectionManager";

const drivers: SQLiteCoreDriver[] = [];
afterEach(async () => {
  await Promise.all(drivers.splice(0).map((driver) => driver.disconnect()));
});

describe.each([
  "native",
  "worker",
] as const)("%s SQLite temporal columns holding text", (mode) => {
  it("compares an operand that is not a date, time or datetime with the stored text", async () => {
    const config = {
      id: `temporal-text-${mode}`,
      name: "SQLite temporal text",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver =
      mode === "native"
        ? new SQLiteCoreDriver(config)
        : new SQLiteDriver(config);
    drivers.push(driver);
    await driver.connect();
    await driver.query(
      "CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, dt DATETIME, tm TIME)",
    );
    await driver.query(
      "INSERT INTO t VALUES (1, 'word', 'word', 'word'), (2, '2024-01-02', '2024-01-02 10:00:00', '10:00:00'), (3, NULL, NULL, NULL)",
    );
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => config,
        getDriver: () => driver,
      }),
    );
    const ids = async (
      column: string,
      operator: FilterOperator,
      value: string,
    ) =>
      (
        await service.getPage(
          config.id,
          "",
          "main",
          "t",
          1,
          20,
          [{ column, operator, value } as FilterExpression],
          { column: "id", direction: "asc" },
        )
      ).rows.map((row) => row.id);

    for (const [column, temporal] of [
      ["d", "2024-01-02"],
      ["dt", "2024-01-02 10:00:00"],
      ["tm", "10:00:00"],
    ] as const) {
      expect(await ids(column, "eq", "word"), column).toEqual([1]);
      expect(await ids(column, "neq", "word"), column).toEqual([2]);
      expect(await ids(column, "in", "word"), column).toEqual([1]);
      expect(await ids(column, "in", `word, ${temporal}`), column).toEqual([
        1, 2,
      ]);
      expect(await ids(column, "in", "other, missing"), column).toEqual([]);
      expect(await ids(column, "eq", temporal), column).toEqual([2]);
      expect(await ids(column, "in", temporal), column).toEqual([2]);
    }
    await expect(ids("d", "in", "word, 2024-13-45")).rejects.toThrow(
      /Column d cannot compare "2024-13-45" with in/,
    );
    await expect(ids("dt", "in", "word, 2026-13-01 12:34:56")).rejects.toThrow(
      /Column dt expects a valid datetime value/,
    );
    await expect(ids("tm", "in", "word, 25:00:00")).rejects.toThrow(
      /Column tm expects a valid time value/,
    );
  });
});
