import { describe, expect, it } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import type {
  FilterExpression,
  FilterOperator,
} from "../../src/shared/tableTypes";

const floatColumn: ColumnTypeMeta = {
  name: "col_real",
  type: "real",
  nativeType: "real",
  category: "float",
  nullable: true,
  isPrimaryKey: false,
  isForeignKey: false,
  filterable: true,
  filterOperators: [
    "eq",
    "neq",
    "gt",
    "gte",
    "lt",
    "lte",
    "between",
    "in",
    "is_null",
    "is_not_null",
  ],
  valueSemantics: "plain",
};

describe("float filter tolerance", () => {
  const floatFilterValue = "2.71828";
  const floatFilterNumber = Number.parseFloat(floatFilterValue);

  it("uses tolerant equality for PostgreSQL float filters", () => {
    const driver = new PostgresDriver({
      id: "float-filter-pg",
      name: "Float Filter PG",
      type: "pg",
      host: "127.0.0.1",
      port: 5432,
      database: "postgres",
      username: "postgres",
      password: "postgres",
    } as ConnectionConfig);

    const condition = driver.buildFilterCondition(
      floatColumn,
      "eq",
      floatFilterValue,
      1,
    );

    expect(condition?.sql).toContain(
      'ABS(("col_real")::double precision - $1::double precision)',
    );
    expect(condition?.sql).toContain(
      "GREATEST($2::double precision, ABS($3::double precision) * $4::double precision)",
    );
    expect(condition?.params).toEqual([
      floatFilterNumber,
      1e-7,
      floatFilterNumber,
      1e-7,
    ]);
  });

  it("compares MSSQL real filters after rounding the operand to real", () => {
    const driver = new MSSQLDriver({
      id: "float-filter-mssql",
      name: "Float Filter MSSQL",
      type: "mssql",
      host: "127.0.0.1",
      port: 1433,
      database: "master",
      username: "sa",
      password: "secret",
    } as ConnectionConfig);

    const condition = driver.buildFilterCondition(
      floatColumn,
      "eq",
      floatFilterValue,
      1,
    );

    expect(condition).toEqual({
      sql: "[col_real] = CAST(? AS real)",
      params: [floatFilterNumber],
    });
    expect(
      driver.buildFilterCondition(floatColumn, "neq", floatFilterValue, 1),
    ).toEqual({
      sql: "[col_real] <> CAST(? AS real)",
      params: [floatFilterNumber],
    });
  });

  it("uses tolerant equality for SQLite REAL filters", () => {
    const driver = new SQLiteDriver({
      id: "float-filter-sqlite",
      name: "Float Filter SQLite",
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);

    const condition = driver.buildFilterCondition(
      floatColumn,
      "eq",
      floatFilterValue,
      1,
    );

    expect(condition?.sql).toContain('ABS(CAST("col_real" AS REAL) - ?)');
    expect(condition?.sql).toContain("MAX(?, ABS(?) * ?)");
    expect(condition?.params).toEqual([
      floatFilterNumber,
      1e-7,
      floatFilterNumber,
      1e-7,
    ]);
  });

  it("matches SQLite REAL eq and neq only against values stored as numbers", async () => {
    const config = {
      id: "float-filter-sqlite-stored-types",
      name: "Float Filter SQLite stored types",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver = new SQLiteCoreDriver(config);
    await driver.connect();
    try {
      await driver.query("CREATE TABLE t (id INTEGER PRIMARY KEY, r REAL)");
      await driver.query(
        "INSERT INTO t VALUES (1, 0), (2, 'abc'), (3, '1.5abc'), (4, x'3130'), (5, 1.5), (6, 10), (7, NULL), (8, 0.1 + 0.2)",
      );
      const service = new TableReadService({
        getConnection: () => config,
        getDriver: () => driver,
      } as never);
      const ids = async (operator: FilterOperator, value: string) =>
        (
          await service.getPage(
            config.id,
            "",
            "main",
            "t",
            1,
            20,
            [{ column: "r", operator, value } as FilterExpression],
            { column: "id", direction: "asc" },
          )
        ).rows.map((row) => row.id);

      expect(await ids("eq", "0")).toEqual([1]);
      expect(await ids("eq", "1.5")).toEqual([5]);
      expect(await ids("eq", "10")).toEqual([6]);
      expect(await ids("eq", "0.3")).toEqual([8]);
      expect(await ids("neq", "0")).toEqual([2, 3, 4, 5, 6, 8]);
    } finally {
      await driver.disconnect();
    }
  });

  it("uses direct equality for SQLite REAL Infinity filters", () => {
    const driver = new SQLiteDriver({
      id: "float-filter-sqlite-infinity",
      name: "Float Filter SQLite Infinity",
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);

    const condition = driver.buildFilterCondition(
      floatColumn,
      "eq",
      "Infinity",
      1,
    );

    expect(condition).toEqual({
      sql: '"col_real" = ?',
      params: [Number.POSITIVE_INFINITY],
    });
  });
});
