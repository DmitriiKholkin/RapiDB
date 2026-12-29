import oracledb from "oracledb";
import { describe, expect, it } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  TypeCategory,
  ValueSemantics,
} from "../../src/extension/dbDrivers/types";
import { resolveFilterOperators } from "../../src/extension/dbDrivers/types";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { formatScalarValueForDisplay } from "../../src/webview/utils/valueFormatting";

type DriverUnderTest = {
  name: string;
  make: () => {
    mapTypeCategory: (nativeType: string) => TypeCategory;
    coerceInputValue: (value: unknown, column: ColumnTypeMeta) => unknown;
    formatOutputValue: (value: unknown, column: ColumnTypeMeta) => unknown;
    checkPersistedEdit: (
      column: ColumnTypeMeta,
      expectedValue: unknown,
      options?: { persistedValue: unknown },
    ) => { ok: boolean; shouldVerify: boolean; message?: string } | null;
  };
  cases: Array<readonly [nativeType: string, expectedCategory: TypeCategory]>;
};

type DriverProbe = ReturnType<DriverUnderTest["make"]> & {
  enrichColumn: (column: ColumnMeta) => ColumnTypeMeta;
};

function buildColumn(
  driver: DriverProbe,
  nativeType: string,
  category: TypeCategory,
): ColumnTypeMeta {
  const column = driver.enrichColumn({
    name: "probe_col",
    type: nativeType,
    nullable: true,
    defaultValue: undefined,
    isPrimaryKey: false,
    primaryKeyOrdinal: undefined,
    isForeignKey: false,
  });
  expect(column.category).toBe(category);
  return column;
}

type FilterabilityExpectation = {
  nativeType: string;
  expectedFilterable: boolean;
  expectedOperators?: readonly string[];
};

const edgeFilterabilityExpectations: Record<
  DriverUnderTest["name"],
  FilterabilityExpectation[]
> = {
  postgres: [
    {
      nativeType: "point",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "integer[]",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
    {
      nativeType: "interval",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "text",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "inet",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
  ],
  mysql: [
    {
      nativeType: "geometry",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "enum('A','B')",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
  ],
  mssql: [
    {
      nativeType: "xml",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
    {
      nativeType: "image",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "ntext",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
  ],
  oracle: [
    {
      nativeType: "INTERVAL DAY TO SECOND",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "like", "is_null", "is_not_null"],
    },
    {
      nativeType: "BLOB",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "VARCHAR2(20)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
  ],
  sqlite: [
    {
      nativeType: "TEXT",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
  ],
};

describe("resolveFilterOperators", () => {
  it("includes null operators only for nullable columns", () => {
    expect(
      resolveFilterOperators("text", { filterable: true, nullable: true }),
    ).toEqual(["like", "eq", "neq", "in", "is_null", "is_not_null"]);
    expect(
      resolveFilterOperators("text", { filterable: true, nullable: false }),
    ).toEqual(["like", "eq", "neq", "in"]);
    expect(
      resolveFilterOperators("json", { filterable: true, nullable: false }),
    ).toEqual(["like"]);
  });

  it("returns null-only operators for nullable non-filterable columns", () => {
    expect(
      resolveFilterOperators("spatial", { filterable: false, nullable: true }),
    ).toEqual(["is_null", "is_not_null"]);
    expect(
      resolveFilterOperators("spatial", {
        filterable: false,
        nullable: false,
      }),
    ).toEqual([]);
  });

  it("exposes exact operators for nullable binary columns", () => {
    expect(
      resolveFilterOperators("binary", { filterable: true, nullable: true }),
    ).toEqual(["eq", "neq", "is_null", "is_not_null"]);
  });
});

function sampleValueFor(
  category: TypeCategory,
  semantics: ValueSemantics,
  nativeType: string,
): string {
  if (semantics === "bit") {
    return "1";
  }

  const lowered = nativeType.toLowerCase();
  switch (category) {
    case "boolean":
      return "true";
    case "integer":
      return "123";
    case "decimal":
      return "1234.56";
    case "float":
      return "12.34";
    case "date":
      return "2026-04-23";
    case "time":
      return "12:34:56";
    case "datetime":
      return "2026-04-23T12:34:56Z";
    case "binary":
      return "0x0a";
    case "json":
      return '{"a":1}';
    case "uuid":
      return "123e4567-e89b-12d3-a456-426614174000";
    case "array":
      return "[1,2,3]";
    case "interval":
      return "P1DT2H";
    case "spatial":
      if (lowered.includes("circle")) {
        return "<(1,2),3>";
      }
      return "POINT(1 2)";
    case "enum":
      return "A";
    case "text":
    case "other":
      return "sample";
  }

  return "sample";
}

function persistedSampleFor(
  driverName: DriverUnderTest["name"],
  nativeType: string,
  category: TypeCategory,
  semantics: ValueSemantics,
): unknown {
  const lowered = nativeType.toLowerCase();

  if (semantics === "bit") {
    return lowered.includes("bit") ? 5 : 1;
  }

  switch (category) {
    case "boolean":
      return driverName === "postgres" ? true : 1;
    case "integer":
      return lowered.includes("bigint") ? 123n : 123;
    case "decimal":
      return driverName === "oracle" ? 1234.56 : "1234.56";
    case "float":
      return 12.34;
    case "date":
      if (driverName === "mssql" || driverName === "oracle") {
        return new Date(Date.UTC(2026, 3, 23, 0, 0, 0, 0));
      }
      return "2026-04-23";
    case "time":
      if (driverName === "mssql") {
        return new Date(Date.UTC(1970, 0, 1, 12, 34, 56, 120));
      }
      return "12:34:56";
    case "datetime":
      if (driverName === "mssql" || driverName === "oracle") {
        return new Date(Date.UTC(2026, 3, 23, 12, 34, 56, 123));
      }
      if (driverName === "postgres") {
        return "2026-04-23 12:34:56.123+00";
      }
      if (driverName === "sqlite") {
        return "2026-04-23 12:34:56.123";
      }
      return "2026-04-23 12:34:56.123";
    case "binary":
      return Buffer.from([0x0a, 0x0b, 0x0c]);
    case "json":
      return { a: 1, nested: { ok: true } };
    case "uuid":
      return "123e4567-e89b-12d3-a456-426614174000";
    case "array":
      if (driverName === "postgres" && lowered === "array")
        return ["1", "2", "3"];
      return [1, 2, 3];
    case "interval":
      if (driverName === "oracle") {
        return "+01 02:03:04.000000";
      }
      return "P1DT2H3M4S";
    case "spatial":
      if (driverName === "postgres" && lowered === "point") {
        return { x: 1, y: 2 };
      }
      return "POINT(1 2)";
    case "enum":
      return "A";
    case "text":
      if (lowered === "xml" || lowered === "xmltype") {
        return "<root><value>1</value></root>";
      }
      return "sample";
    case "other":
      return lowered.includes("bit") ? "101" : "sample";
  }
}

function toEditString(value: unknown): string {
  return value == null ? "" : formatScalarValueForDisplay(value);
}

function buildFilterColumn(
  nativeType: string,
  category: TypeCategory,
): ColumnTypeMeta {
  return {
    name: "probe_col",
    type: nativeType,
    nativeType,
    category,
    nullable: true,
    defaultValue: undefined,
    isPrimaryKey: false,
    primaryKeyOrdinal: undefined,
    isForeignKey: false,
    filterable: true,
    filterOperators: resolveFilterOperators(category, {
      filterable: true,
      nullable: true,
    }),
    valueSemantics: "plain",
  };
}

const baseConfig = {
  id: "driver-type-coverage",
  name: "Driver Type Coverage",
  host: "127.0.0.1",
  port: 0,
  database: "db",
  username: "user",
  password: "pass",
};

const drivers: DriverUnderTest[] = [
  {
    name: "postgres",
    make: () =>
      new PostgresDriver({ ...baseConfig, type: "pg" } as ConnectionConfig),
    cases: [
      ["boolean", "boolean"],
      ["bigint", "integer"],
      ["double precision", "float"],
      ["numeric", "decimal"],
      ["timestamp with time zone", "datetime"],
      ["bytea", "binary"],
      ["jsonb", "json"],
      ["uuid", "uuid"],
      ["point", "spatial"],
      ["circle", "spatial"],
      ["interval", "interval"],
      ["array", "array"],
      ["bit", "other"],
      ["xml", "text"],
    ],
  },
  {
    name: "mysql",
    make: () =>
      new MySQLDriver({ ...baseConfig, type: "mysql" } as ConnectionConfig),
    cases: [
      ["tinyint(1)", "integer"],
      ["bit", "integer"],
      ["double", "float"],
      ["decimal", "decimal"],
      ["datetime", "datetime"],
      ["blob", "binary"],
      ["json", "json"],
      ["geometry", "spatial"],
      ["enum('A','B')", "enum"],
      ["text", "text"],
    ],
  },
  {
    name: "mssql",
    make: () =>
      new MSSQLDriver({ ...baseConfig, type: "mssql" } as ConnectionConfig),
    cases: [
      ["bit", "integer"],
      ["bigint", "integer"],
      ["real", "float"],
      ["money", "decimal"],
      ["time", "time"],
      ["datetimeoffset", "datetime"],
      ["rowversion", "binary"],
      ["uniqueidentifier", "uuid"],
      ["geography", "spatial"],
      ["sql_variant", "other"],
      ["nvarchar(100)", "text"],
    ],
  },
  {
    name: "oracle",
    make: () =>
      new OracleDriver({
        ...baseConfig,
        type: "oracle",
        serviceName: "FREEPDB1",
      } as ConnectionConfig),
    cases: [
      ["NUMBER", "decimal"],
      ["NUMBER(10,0)", "integer"],
      ["BINARY_DOUBLE", "float"],
      ["DATE", "datetime"],
      ["INTERVAL DAY TO SECOND", "interval"],
      ["BLOB", "binary"],
      ["XMLTYPE", "text"],
      ["SDO_GEOMETRY", "spatial"],
      ["VARCHAR2(50)", "text"],
    ],
  },
  {
    name: "sqlite",
    make: () =>
      new SQLiteDriver({
        ...baseConfig,
        type: "sqlite",
        filePath: ":memory:",
      } as ConnectionConfig),
    cases: [
      ["", "text"],
      ["JSON", "json"],
      ["BIGINT", "integer"],
      ["REAL", "float"],
      ["BOOLEAN", "boolean"],
      ["BLOB", "binary"],
      ["DATETIME", "datetime"],
      ["UNKNOWN_TYPE", "other"],
    ],
  },
];

describe("driver native type coverage", () => {
  for (const driverCase of drivers) {
    describe(`${driverCase.name} native types`, () => {
      const driver = driverCase.make() as DriverProbe;
      const edgeCases = edgeFilterabilityExpectations[driverCase.name] ?? [];

      for (const [nativeType, expectedCategory] of driverCase.cases) {
        it(`handles "${nativeType}"`, () => {
          const category = driver.mapTypeCategory(nativeType) as TypeCategory;
          expect(category).toBe(expectedCategory);

          const column = buildColumn(driver, nativeType, category);
          expect(typeof column.filterable).toBe("boolean");

          const sampleInput = sampleValueFor(
            category,
            column.valueSemantics,
            nativeType,
          );

          const coerced = driver.coerceInputValue(sampleInput, column);
          const formatted = driver.formatOutputValue(coerced, column);

          const persistedSample = persistedSampleFor(
            driverCase.name,
            nativeType,
            category,
            column.valueSemantics,
          );
          const displayValue = driver.formatOutputValue(
            persistedSample,
            column,
          );
          const editString = toEditString(displayValue);
          const reverseCoerced = driver.coerceInputValue(editString, column);
          const displayAfterReverse = driver.formatOutputValue(
            reverseCoerced,
            column,
          );

          expect(toEditString(displayAfterReverse)).toBe(editString);

          expect(() =>
            driver.checkPersistedEdit(column, coerced, {
              persistedValue: formatted,
            }),
          ).not.toThrow();

          const check = driver.checkPersistedEdit(column, coerced, {
            persistedValue: formatted,
          });
          if (check) {
            expect(typeof check.ok).toBe("boolean");
            expect(typeof check.shouldVerify).toBe("boolean");
          }
        });
      }

      for (const edgeCase of edgeCases) {
        it(`filterability policy for "${edgeCase.nativeType}"`, () => {
          const category = driver.mapTypeCategory(
            edgeCase.nativeType,
          ) as TypeCategory;
          const column = buildColumn(driver, edgeCase.nativeType, category);

          expect(column.filterable).toBe(edgeCase.expectedFilterable);

          if (edgeCase.expectedOperators) {
            expect(column.filterOperators).toEqual(edgeCase.expectedOperators);
          }
        });
      }
    });
  }
});

describe("filter SQL compatibility for complex null-only types", () => {
  it("returns null for MySQL spatial like filters", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("geometry", "spatial"),
        filterable: false,
        filterOperators: ["is_null", "is_not_null"],
      },
      "like",
      "POINT(1 2)",
      1,
    );

    expect(result).toBeNull();
  });

  it("builds PostgreSQL binary eq filters from displayed hex input", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      buildFilterColumn("bytea", "binary"),
      "eq",
      driver.normalizeFilterValue(
        buildFilterColumn("bytea", "binary"),
        "eq",
        "0xdeadbeef",
      ),
      1,
    );

    expect(result).toEqual({
      sql: '"probe_col" = $1',
      params: [Buffer.from("deadbeef", "hex")],
    });
  });

  it("builds SQLite binary neq filters from displayed blob text", () => {
    const driver = new SQLiteDriver({
      ...baseConfig,
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);
    const column = buildFilterColumn("BLOB", "binary");
    const result = driver.buildFilterCondition(
      column,
      "neq",
      driver.normalizeFilterValue(column, "neq", "0x0a0b"),
      1,
    );

    expect(result).toEqual({
      sql: '"probe_col" NOT IN (?, ?)',
      params: [Buffer.from([0x0a, 0x0b]), "0x0a0b"],
    });
  });

  it("casts MSSQL image filters to varbinary for exact comparison", () => {
    const driver = new MSSQLDriver({
      ...baseConfig,
      type: "mssql",
    } as ConnectionConfig);
    const column = buildFilterColumn("image", "binary");
    const result = driver.buildFilterCondition(
      column,
      "eq",
      driver.normalizeFilterValue(column, "eq", "0xdeadbeef"),
      1,
    );

    expect(result).toEqual({
      sql: "CONVERT(VARBINARY(MAX), [probe_col]) = CONVERT(VARBINARY(MAX), ?)",
      params: [Buffer.from("deadbeef", "hex")],
    });
  });

  it("uses DBMS_LOB.COMPARE for Oracle BLOB eq filters", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const column = buildFilterColumn("BLOB", "binary");
    const result = driver.buildFilterCondition(
      column,
      "eq",
      driver.normalizeFilterValue(column, "eq", "0xdeadbeef"),
      1,
    );

    expect(result).toEqual({
      sql: 'NVL(DBMS_LOB.COMPARE("probe_col", TO_BLOB(:1)), 1) = 0',
      params: [Buffer.from("deadbeef", "hex")],
    });
  });

  it("builds PostgreSQL array like filters against the displayed JSON text", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("integer[]", "array"),
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
      },
      "like",
      "1",
      1,
    );

    expect(result).toEqual({
      sql: `(CASE WHEN left("probe_col"::text, 1) = '[' THEN "probe_col"::text ELSE to_json("probe_col")::text END) ILIKE $1 ESCAPE '!'`,
      params: ["%1%"],
    });
  });

  it("builds PostgreSQL spatial eq filters against displayed text", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("point", "spatial"),
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
      },
      "eq",
      "(1, 2)",
      1,
    );

    expect(result).toEqual({
      sql: "REPLACE(CAST(\"probe_col\" AS TEXT), ',', ', ') = $1",
      params: ["(1, 2)"],
    });
  });

  it("builds MySQL spatial eq filters against displayed text", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("geometry", "spatial"),
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
      },
      "eq",
      "POINT(1 2)",
      1,
    );

    expect(result).toEqual({
      sql: "ST_Equals(`probe_col`, ST_GeomFromText(?, ST_SRID(`probe_col`))) = 1",
      params: ["POINT(1 2)"],
    });
  });

  it("builds Oracle INTERVAL eq filters as native interval comparisons", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("INTERVAL DAY TO SECOND", "interval"),
        filterable: true,
        filterOperators: ["eq", "neq", "like", "is_null", "is_not_null"],
      },
      "eq",
      "1 02:03:04.500",
      1,
    );

    expect(result).toEqual({
      sql: '"probe_col" = TO_DSINTERVAL(:1)',
      params: ["1 02:03:04.500"],
    });
  });

  it("builds Oracle CLOB neq filters against exact displayed text", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("CLOB", "text"),
        filterable: true,
        filterOperators: ["eq", "neq", "like", "is_null", "is_not_null"],
      },
      "neq",
      '<root><child id="1">Value</child></root>',
      1,
    );

    expect(result).toEqual({
      sql: '("probe_col" IS NOT NULL AND NVL(DBMS_LOB.COMPARE("probe_col", TO_CLOB(:1)), 1) != 0)',
      params: ['<root><child id="1">Value</child></root>'],
    });
  });

  it("builds PostgreSQL interval eq and neq filters from ISO-like text", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);

    const column = {
      ...buildFilterColumn("interval", "interval"),
      filterable: true,
      filterOperators: [
        "eq",
        "neq",
        "like",
        "is_null",
        "is_not_null",
      ] as ColumnTypeMeta["filterOperators"],
    };

    const eqResult = driver.buildFilterCondition(
      column,
      "eq",
      "P1Y2M3DT4H5M6S",
      1,
    );
    const neqResult = driver.buildFilterCondition(
      column,
      "neq",
      "P1Y2M3DT4H5M6S",
      1,
    );

    expect(eqResult).toEqual({
      sql: '"probe_col" = $1::interval',
      params: ["P1Y2M3DT4H5M6S"],
    });
    expect(neqResult).toEqual({
      sql: '"probe_col" <> $1::interval',
      params: ["P1Y2M3DT4H5M6S"],
    });
  });

  it("passes unsafe SQLite integer literals as string params", () => {
    const driver = new SQLiteDriver({
      ...baseConfig,
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);
    const value = "-9223372036854776000";
    const result = driver.buildFilterCondition(
      buildFilterColumn("INTEGER", "integer"),
      "eq",
      value,
      1,
    );

    expect(result).toEqual({
      sql: '"probe_col" = ?',
      params: [value],
    });
    expect(typeof result?.params[0]).toBe("string");
  });

  it("builds MSSQL array like filters against JSON text", () => {
    const driver = new MSSQLDriver({
      ...baseConfig,
      type: "mssql",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("nvarchar(max)", "array"),
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
      },
      "like",
      '"alpha"',
      1,
    );

    expect(result).toEqual({
      sql: "CHARINDEX(CAST(? AS NVARCHAR(MAX)), CAST([probe_col] AS NVARCHAR(MAX))) > 0",
      params: ['"alpha"'],
    });
  });

  it("passes bigint unsigned MAX value as string param to preserve precision", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig);
    const BIGINT_U_MAX = "18446744073709551615";
    const result = driver.buildFilterCondition(
      buildFilterColumn("bigint unsigned", "integer"),
      "eq",
      BIGINT_U_MAX,
      1,
    );

    expect(result?.sql).toBe("`probe_col` = ?");
    expect(result?.params).toEqual([BIGINT_U_MAX]);
    expect(typeof result?.params[0]).toBe("string");
  });

  it.each([
    ["BINARY_FLOAT", "1234567.891", ":1", Math.fround(1234567.891)],
    ["BINARY_DOUBLE", "1234567.891", ":1", 1234567.891],
    [
      "FLOAT(63)",
      "9007199254740993",
      "CAST(:1 AS FLOAT(63))",
      "9007199254740993",
    ],
    ["FLOAT", "1e200", ":1", 1e200],
  ])("compares Oracle %s exactly with %s as the column stores it", (nativeType, value, operand, stored) => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const column = buildFilterColumn(nativeType, "float");
    const param =
      typeof stored === "string"
        ? stored
        : { type: oracledb.DB_TYPE_BINARY_DOUBLE, val: stored };

    for (const [operator, sql] of [
      ["eq", "="],
      ["neq", "!="],
      ["gte", ">="],
    ] as const)
      expect(driver.buildFilterCondition(column, operator, value, 1)).toEqual({
        sql: `"probe_col" ${sql} ${operand}`,
        params: [param],
      });
    expect(
      driver.buildFilterCondition(column, "between", [value, value], 1),
    ).toEqual({
      sql: `"probe_col" BETWEEN ${operand} AND ${operand.replace(":1", ":2")}`,
      params: [param, param],
    });
  });

  it("finds an Oracle negative zero, which is shown as 0", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      buildFilterColumn("BINARY_DOUBLE", "float"),
      "eq",
      "-0",
      1,
    );

    expect(result?.sql).toContain("+ 0d) = :1");
    expect(result?.params).toEqual([
      { type: oracledb.DB_TYPE_BINARY_DOUBLE, val: 0 },
    ]);
  });
});

describe("MySQL query result formatting parity", () => {
  it("decodes geometry buffers to WKT strings for query results", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig) as unknown as {
      _parseQueryResult: (
        rawRows: unknown,
        fields: unknown[],
        executionTimeMs: number,
      ) => {
        columns: string[];
        rows: Record<string, unknown>[];
        rowCount: number;
        executionTimeMs: number;
      };
    };

    const geometry = Buffer.alloc(4 + 1 + 4 + 8 + 8);
    geometry.writeUInt32LE(4326, 0);
    geometry.writeUInt8(1, 4);
    geometry.writeUInt32LE(1, 5);
    geometry.writeDoubleLE(1.25, 9);
    geometry.writeDoubleLE(2.5, 17);

    const parsed = driver._parseQueryResult(
      [[geometry]],
      [
        {
          name: "geom",
          type: 255,
          columnType: 255,
          length: 0,
          columnLength: 0,
        },
      ],
      3,
    );

    expect(parsed.columns).toEqual(["geom"]);
    expect(parsed.rows).toEqual([{ __col_0: "SRID=4326;POINT(1.25 2.5)" }]);
  });

  it("trims trailing zeros from MySQL datetime display output", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig);

    const column = {
      ...buildFilterColumn("timestamp", "datetime"),
      valueSemantics: "plain" as const,
      nullable: true,
      defaultValue: undefined,
      isPrimaryKey: false,
      primaryKeyOrdinal: undefined,
      isForeignKey: false,
    };

    expect(driver.formatOutputValue("2026-04-23 12:34:56.120000", column)).toBe(
      "2026-04-23 12:34:56.12",
    );
    expect(driver.formatOutputValue("2026-04-23 12:34:56.000000", column)).toBe(
      "2026-04-23 12:34:56",
    );
  });
});
