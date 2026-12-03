import { describe, expect, it } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import type {
  ColumnTypeMeta,
  FilterExpression,
  FilterOperator,
} from "../../src/extension/dbDrivers/types";
import { buildWhere } from "../../src/extension/table/filterSql";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const postgresDriver = new PostgresDriver({
  id: "numeric-filter-normalization-pg",
  name: "Numeric Filter Normalization PG",
  type: "pg",
  host: "127.0.0.1",
  port: 5432,
  database: "postgres",
  username: "postgres",
  password: "postgres",
} as ConnectionConfig);

const mssqlDriver = new MSSQLDriver({
  id: "numeric-filter-normalization-mssql",
  name: "Numeric Filter Normalization MSSQL",
  type: "mssql",
  host: "127.0.0.1",
  port: 1433,
  database: "master",
  username: "sa",
  password: "secret",
} as ConnectionConfig);

const moneyColumn: ColumnTypeMeta = {
  name: "col_money",
  type: "money",
  nativeType: "money",
  category: "decimal",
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

const sqliteDriver = new SQLiteDriver({
  id: "numeric-filter-normalization-sqlite",
  name: "Numeric Filter Normalization SQLite",
  type: "sqlite",
  filePath: ":memory:",
});
const mariaDbDriver = new MySQLDriver({
  id: "numeric-filter-normalization-mariadb",
  name: "Numeric Filter Normalization MariaDB",
  type: "mysql",
  host: "127.0.0.1",
  port: 3306,
  database: "test",
  username: "test",
  password: "test",
} as ConnectionConfig);
const sqliteDecimalColumn: ColumnTypeMeta = {
  ...moneyColumn,
  name: "amount",
  type: "decimal(20,0)",
  nativeType: "DECIMAL(20,0)",
};

describe("SQLite decimal filter bindings", () => {
  it.each([
    "9007199254740993",
    "-9007199254740993",
    "9223372036854775807",
    "-9223372036854775808",
    "42",
    "+42",
    ".125",
    "99999999999.12345678",
    "1.25e+2",
    "1E-3",
  ])("binds %s as numeric text without JS rounding", (value) => {
    for (const [operator, sqlOp] of [
      ["eq", "="],
      ["neq", "!="],
      ["gt", ">"],
      ["gte", ">="],
      ["lt", "<"],
      ["lte", "<="],
    ] as const) {
      expect(
        sqliteDriver.buildFilterCondition(
          sqliteDecimalColumn,
          operator,
          value,
          1,
        ),
      ).toEqual({ sql: `"amount" ${sqlOp} ?`, params: [value] });
    }
  });

  it("preserves exact strings in IN and BETWEEN and normalizes formatted values", () => {
    expect(
      sqliteDriver.buildFilterCondition(
        sqliteDecimalColumn,
        "in",
        "9007199254740993, -9007199254740993",
        1,
      ),
    ).toEqual({
      sql: '"amount" IN (?, ?)',
      params: ["9007199254740993", "-9007199254740993"],
    });
    expect(
      sqliteDriver.buildFilterCondition(
        sqliteDecimalColumn,
        "between",
        ["9007199254740993", "9007199254740994"],
        1,
      ),
    ).toEqual({
      sql: '"amount" BETWEEN ? AND ?',
      params: ["9007199254740993", "9007199254740994"],
    });
    expect(
      sqliteDriver.buildFilterCondition(
        sqliteDecimalColumn,
        "eq",
        "$1,234.56",
        1,
      ),
    ).toEqual({ sql: '"amount" = ?', params: ["1234.56"] });
  });

  it.each([
    ["100,200", ["100", "200"]],
    ["42,123", ["42", "123"]],
    ["100, 200", ["100", "200"]],
  ])("treats every comma as an IN-list delimiter in %s", (input, expected) => {
    const numericColumn: ColumnTypeMeta = {
      ...sqliteDecimalColumn,
      name: "integer_col",
      type: "INTEGER",
      nativeType: "INTEGER",
      category: "integer",
    };
    const normalized = sqliteDriver.normalizeFilterValue(
      numericColumn,
      "in",
      input,
    );

    expect(normalized).toBe(expected.join(", "));
    expect(
      sqliteDriver.buildFilterCondition(numericColumn, "in", input, 1),
    ).toEqual({
      sql: '"integer_col" IN (?, ?)',
      params: expected,
    });
  });

  it("builds compact numeric IN lists as separate MariaDB values", () => {
    const numericColumn: ColumnTypeMeta = {
      ...sqliteDecimalColumn,
      name: "int_col",
      type: "INT",
      nativeType: "INT",
      category: "integer",
    };

    expect(
      mariaDbDriver.buildFilterCondition(numericColumn, "in", "100,200", 1),
    ).toEqual({
      sql: "`int_col` IN (?, ?)",
      params: ["100", "200"],
    });
  });

  it("keeps driver numeric IN-list parsing aligned", () => {
    const numericColumn: ColumnTypeMeta = {
      ...sqliteDecimalColumn,
      category: "integer",
    };
    const normalized = sqliteDriver.normalizeFilterValue(
      numericColumn,
      "in",
      "42,123",
    );

    expect(normalized).toBe("42, 123");
    expect(
      sqliteDriver.buildFilterCondition(numericColumn, "in", normalized, 1),
    ).toEqual({
      sql: '"amount" IN (?, ?)',
      params: ["42", "123"],
    });
  });

  it.each([
    "NaN",
    "Infinity",
    "-Infinity",
    "1e999",
    "0x10",
    "1.",
    "abc123",
    "1 2",
    "1\t2\n3",
    "1e+ 2",
    "1 OR 1=1",
    "1); DROP TABLE items; --",
  ])("binds decimal text %j that is not a number as stored text, and refuses it in ranges", (value) => {
    // NUMERIC affinity keeps such text as text (final QA finding 9).
    for (const [operator, sqlOp] of [
      ["eq", "="],
      ["neq", "!="],
    ] as const) {
      expect(
        sqliteDriver.normalizeFilterValue(sqliteDecimalColumn, operator, value),
      ).toBe(value.trim());
      expect(
        sqliteDriver.buildFilterCondition(
          sqliteDecimalColumn,
          operator,
          value,
          1,
        ),
      ).toEqual({ sql: `"amount" ${sqlOp} ?`, params: [value.trim()] });
    }
    expect(
      sqliteDriver.buildFilterCondition(
        sqliteDecimalColumn,
        "in",
        `1, ${value}`,
        1,
      ),
    ).toEqual({ sql: '"amount" IN (?, ?)', params: ["1", value.trim()] });
    const inputs: [FilterOperator, string | [string, string]][] = [
      ["gt", value],
      ["between", ["1", value]],
    ];
    for (const [operator, input] of inputs) {
      expect(() =>
        sqliteDriver.normalizeFilterValue(sqliteDecimalColumn, operator, input),
      ).toThrow(/RapiDB Filter/);
      expect(() =>
        sqliteDriver.buildFilterCondition(
          sqliteDecimalColumn,
          operator,
          input,
          1,
        ),
      ).toThrow(/RapiDB Filter/);
    }
  });

  it("still refuses an empty decimal operand", () => {
    for (const [operator, input] of [
      ["eq", ""],
      ["neq", " "],
      ["gt", ""],
      ["between", ["1", ""]],
    ] as [FilterOperator, string | [string, string]][]) {
      expect(() =>
        sqliteDriver.normalizeFilterValue(sqliteDecimalColumn, operator, input),
      ).toThrow(/RapiDB Filter/);
    }
  });
});

describe("whitespace in SQLite mixed-storage numeric filters", () => {
  it.each([
    "integer",
    "float",
  ] as const)("keeps malformed numeric text literal in %s equality and IN fallbacks", (category) => {
    const column = { ...sqliteDecimalColumn, category };
    expect(
      buildWhere(
        sqliteDriver,
        [{ column: column.name, operator: "eq", value: "1 2" }],
        [column],
      ).params,
    ).toEqual(["1 2"]);
    expect(
      buildWhere(
        sqliteDriver,
        [{ column: column.name, operator: "in", value: "1\u202f234, 1\t2\n3" }],
        [column],
      ).params,
    ).toEqual(["1234", "1\t2\n3"]);
  });
});

describe("numeric filter normalization", () => {
  it("preserves a precise bigint in PostgreSQL filter parameters", () => {
    const column = {
      ...moneyColumn,
      category: "integer" as const,
      nativeType: "bigint",
      type: "bigint",
    };
    expect(
      postgresDriver.buildFilterCondition(
        column,
        "eq",
        "9223372036854775807",
        1,
      ),
    ).toEqual({
      sql: '"col_money" = $1',
      params: [9223372036854775807n],
    });
  });

  it.each([
    "abc123",
    "10xyz",
    "mis500",
    "Infinity",
    "1e999",
    "1 2",
    "1\t2\n3",
    "1 e2",
  ])("rejects invalid numeric filter input %s", (value) => {
    for (const driver of [postgresDriver, mssqlDriver]) {
      expect(() =>
        driver.normalizeFilterValue(moneyColumn, "eq", value),
      ).toThrow();
      expect(() =>
        driver.normalizeFilterValue(moneyColumn, "in", `1, ${value}`),
      ).toThrow();
      expect(() =>
        driver.normalizeFilterValue(moneyColumn, "between", ["1", value]),
      ).toThrow();
    }
  });

  it("normalizes formatted money value for numeric equality filters", () => {
    const normalized = postgresDriver.normalizeFilterValue(
      moneyColumn,
      "eq",
      "$1,234.56",
    );

    expect(normalized).toBe("1234.56");
  });

  it("normalizes values with any currency symbols on both sides", () => {
    const euroPrefix = postgresDriver.normalizeFilterValue(
      moneyColumn,
      "eq",
      "€1,234.56",
    );
    const rubleSuffix = postgresDriver.normalizeFilterValue(
      moneyColumn,
      "eq",
      "1,234.56 ₽",
    );

    expect(euroPrefix).toBe("1234.56");
    expect(rubleSuffix).toBe("1234.56");
  });

  it("normalizes values wrapped with ISO currency codes and apostrophe grouping", () => {
    const normalized = postgresDriver.normalizeFilterValue(
      moneyColumn,
      "eq",
      "CHF 1'234.56",
    );

    expect(normalized).toBe("1234.56");
  });

  it("normalizes formatted money values for numeric IN filters", () => {
    const normalized = postgresDriver.normalizeFilterValue(
      moneyColumn,
      "in",
      "€1234.56, 2345.67 ₽, CHF 3456.78",
    );

    expect(normalized).toBe("1234.56, 2345.67, 3456.78");
  });

  it("preserves exact numeric bindings with space grouping and a currency affix", () => {
    expect(
      buildWhere(
        postgresDriver,
        [
          {
            column: moneyColumn.name,
            operator: "eq",
            value: "$\u00a09\u202f007\u202f199\u202f254\u202f740\u202f993.125",
          },
        ],
        [moneyColumn],
      ),
    ).toEqual({
      clause: 'WHERE "col_money" = $1',
      params: ["9007199254740993.125"],
    });
  });

  it("keeps rejecting invalid grouped numeric input", () => {
    expect(() =>
      postgresDriver.normalizeFilterValue(moneyColumn, "in", "$1,234.56, nope"),
    ).toThrow(
      '[RapiDB Filter] Column col_money cannot compare "nope" with in: it expects comma-separated numbers.',
    );
  });

  it("preserves precision for large decimal values in PostgreSQL filter SQL", () => {
    const condition = postgresDriver.buildFilterCondition(
      moneyColumn,
      "eq",
      "99999999999.12345678",
      1,
    );

    expect(condition).toEqual({
      sql: '"col_money" = $1',
      params: ["99999999999.12345678"],
    });
  });

  it("preserves precision for large decimal values in MSSQL filter SQL", () => {
    const condition = mssqlDriver.buildFilterCondition(
      moneyColumn,
      "eq",
      "9999999999.123455",
      1,
    );

    expect(condition).toEqual({
      sql: "[col_money] = CAST(? AS decimal(16,6))",
      params: ["9999999999.123455"],
    });
  });

  it("preserves precision for numeric(28,10) values in MSSQL filter SQL", () => {
    const numericColumn: ColumnTypeMeta = {
      name: "col_numeric",
      type: "numeric(28,10)",
      nativeType: "numeric(28,10)",
      category: "decimal",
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

    const condition = mssqlDriver.buildFilterCondition(
      numericColumn,
      "eq",
      "9999999999.123455",
      1,
    );

    expect(condition).toEqual({
      sql: "[col_numeric] = CAST(? AS decimal(16,6))",
      params: ["9999999999.123455"],
    });
  });
});

describe("SQL Server numeric filters", () => {
  it.each([
    { label: "an omitted range", value: undefined },
    { label: "a scalar", value: "1" },
    { label: "a missing upper bound", value: ["1"] },
    { label: "a sparse range", value: Array<string>(2) },
    { label: "a blank bound", value: ["1", " "] },
    { label: "an extra bound", value: ["1", "2", "3"] },
  ])("rejects $label for BETWEEN in both builders", ({ value }) => {
    const filter = {
      column: moneyColumn.name,
      operator: "between",
      value,
    } as FilterExpression;
    expect(() => buildWhere(mssqlDriver, [filter], [moneyColumn])).toThrow(
      "[RapiDB Filter] Column col_money",
    );
    expect(() =>
      mssqlDriver.buildFilterCondition(
        moneyColumn,
        "between",
        value as string | [string, string] | undefined,
        1,
      ),
    ).toThrow(
      "[RapiDB Filter] Column col_money expects two nonempty string values for between filters.",
    );
  });

  it("preserves exact decimal bounds with independent cast precision", () => {
    expect(
      buildWhere(
        mssqlDriver,
        [
          {
            column: moneyColumn.name,
            operator: "between",
            value: ["9007199254740993.125", "9007199254740994.5"],
          },
        ],
        [moneyColumn],
      ),
    ).toEqual({
      clause:
        "WHERE [col_money] BETWEEN CAST(? AS decimal(19,3)) AND CAST(? AS decimal(17,1))",
      params: ["9007199254740993.125", "9007199254740994.5"],
    });
  });

  it("preserves bigint and fractional integer bound typing", () => {
    const bigintColumn: ColumnTypeMeta = {
      ...moneyColumn,
      name: "quantity",
      type: "bigint",
      nativeType: "bigint",
      category: "integer",
    };
    expect(
      mssqlDriver.buildFilterCondition(
        bigintColumn,
        "between",
        ["9007199254740993", "9007199254740994.5"],
        1,
      ),
    ).toEqual({
      sql: "[quantity] BETWEEN ? AND CAST(? AS decimal(38,1))",
      params: [9007199254740993n, "9007199254740994.5"],
    });
  });

  it("preserves independent casts in exact numeric IN filters", () => {
    expect(
      mssqlDriver.buildFilterCondition(moneyColumn, "in", "1.25, 20", 1),
    ).toEqual({
      sql: "[col_money] IN (CAST(? AS decimal(3,2)), CAST(? AS decimal(2,0)))",
      params: ["1.25", "20"],
    });
  });
});
