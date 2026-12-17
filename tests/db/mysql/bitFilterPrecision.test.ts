import { describe, expect, it } from "vitest";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import type { FilterExpression } from "../../../src/shared/tableTypes";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createFakeConnectionManager } from "../../support/fakeConnectionManager";
import { createDriver } from "../../support/liveDbHarness";

describe("mysql BIT(64) and BIGINT UNSIGNED filter precision", () => {
  it("compares values beyond 2^53 exactly on every operator", async () => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    const table = `bit_filter_precision_${process.pid}`;
    const qualified = driver.qualifiedTableName(
      config.database ?? "",
      "",
      table,
    );
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${qualified} (id int PRIMARY KEY, bits64 BIT(64), ubig BIGINT UNSIGNED)`,
      );
      for (const [id, value] of [
        [1, "9007199254740992"],
        [2, "9007199254740993"],
        [3, "9007199254740994"],
        [4, "18446744073709551615"],
        [5, "5"],
      ]) {
        await driver.query(
          `INSERT INTO ${qualified} VALUES (${id}, ${value}, ${value})`,
        );
      }
      const service = new TableReadService(
        createFakeConnectionManager({
          getDriver: () => driver,
          getConnection: () => config,
        }),
      );
      const check = async (filter: FilterExpression, expected: number[]) => {
        const page = await service.getPage(
          config.id,
          config.database ?? "",
          "",
          table,
          1,
          100,
          [filter],
          { column: "id", direction: "asc" },
        );
        expect(
          page.rows.map((row) => Number(row.id)),
          JSON.stringify(filter),
        ).toEqual(expected);
        expect(page.totalCount, JSON.stringify(filter)).toBe(expected.length);
      };
      for (const column of ["bits64", "ubig"]) {
        await check({ column, operator: "eq", value: "9007199254740992" }, [1]);
        await check({ column, operator: "eq", value: "9007199254740993" }, [2]);
        await check(
          { column, operator: "neq", value: "9007199254740993" },
          [1, 3, 4, 5],
        );
        await check(
          { column, operator: "gt", value: "9007199254740992" },
          [2, 3, 4],
        );
        await check(
          { column, operator: "gte", value: "9007199254740993" },
          [2, 3, 4],
        );
        await check(
          { column, operator: "lt", value: "9007199254740993" },
          [1, 5],
        );
        await check(
          { column, operator: "lte", value: "9007199254740993" },
          [1, 2, 5],
        );
        await check(
          { column, operator: "in", value: "9007199254740992, 5" },
          [1, 5],
        );
        await check(
          {
            column,
            operator: "between",
            value: ["9007199254740993", "9007199254740993"],
          },
          [2],
        );
        await check(
          { column, operator: "eq", value: "18446744073709551615" },
          [4],
        );
        await check({ column, operator: "eq", value: "5" }, [5]);
      }
    } finally {
      try {
        await driver.query(`DROP TABLE ${qualified}`);
      } finally {
        await driver.disconnect();
      }
    }
  });
});
