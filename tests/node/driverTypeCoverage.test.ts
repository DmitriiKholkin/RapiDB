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

// The driver's own enrichColumn, so the coverage follows what it builds.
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
      nativeType: "character varying(20)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "character(5)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "name",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "inet",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
    {
      nativeType: "macaddr",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
    {
      nativeType: "tsvector",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
    {
      nativeType: "xml",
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
    {
      nativeType: "varchar(100)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "char(4)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "text",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "longtext",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
  ],
  mssql: [
    {
      nativeType: "geometry",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "geography",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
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
      nativeType: "varchar(50)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "nvarchar(max)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "nchar(3)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "text",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
    {
      nativeType: "ntext",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
    },
  ],
  oracle: [
    {
      nativeType: "SDO_GEOMETRY",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "is_null", "is_not_null"],
    },
    {
      nativeType: "INTERVAL DAY TO SECOND",
      expectedFilterable: true,
      expectedOperators: ["eq", "neq", "like", "is_null", "is_not_null"],
    },
    {
      nativeType: "XMLTYPE",
      expectedFilterable: true,
      expectedOperators: ["like", "is_null", "is_not_null"],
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
    {
      nativeType: "CHAR(5)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "NVARCHAR2(10)",
      expectedFilterable: true,
      expectedOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    },
    {
      nativeType: "NCHAR(3)",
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
    {
      nativeType: "VARCHAR(10)",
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

  it("exposes exact operators for nullable spatial columns when filterable", () => {
    expect(
      resolveFilterOperators("spatial", { filterable: true, nullable: true }),
    ).toEqual(["eq", "neq", "is_null", "is_not_null"]);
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
      ["bool", "boolean"],
      ["smallint", "integer"],
      ["integer", "integer"],
      ["bigint", "integer"],
      ["serial", "integer"],
      ["bigserial", "integer"],
      ["smallserial", "integer"],
      ["oid", "integer"],
      ["xid", "integer"],
      ["cid", "integer"],
      ["real", "float"],
      ["double precision", "float"],
      ["float4", "float"],
      ["float8", "float"],
      ["numeric", "decimal"],
      ["decimal", "decimal"],
      ["money", "decimal"],
      ["date", "date"],
      ["time", "time"],
      ["timetz", "time"],
      ["time with time zone", "time"],
      ["time without time zone", "time"],
      ["timestamp", "datetime"],
      ["timestamp with time zone", "datetime"],
      ["bytea", "binary"],
      ["json", "json"],
      ["jsonb", "json"],
      ["uuid", "uuid"],
      ["point", "spatial"],
      ["line", "spatial"],
      ["lseg", "spatial"],
      ["box", "spatial"],
      ["path", "spatial"],
      ["polygon", "spatial"],
      ["circle", "spatial"],
      ["interval", "interval"],
      ["integer[]", "array"],
      ["_int4", "array"],
      ["array", "array"],
      ["bit", "other"],
      ["varbit", "other"],
      ["inet", "text"],
      ["cidr", "text"],
      ["macaddr", "text"],
      ["macaddr8", "text"],
      ["tsvector", "text"],
      ["tsquery", "text"],
      ["text", "text"],
      ["varchar", "text"],
      ["character varying", "text"],
      ["character", "text"],
      ["name", "text"],
      ["xml", "text"],
    ],
  },
  {
    name: "mysql",
    make: () =>
      new MySQLDriver({ ...baseConfig, type: "mysql" } as ConnectionConfig),
    cases: [
      ["bool", "boolean"],
      ["boolean", "boolean"],
      ["tinyint(1)", "integer"],
      ["tinyint", "integer"],
      ["smallint", "integer"],
      ["mediumint", "integer"],
      ["int", "integer"],
      ["integer", "integer"],
      ["bigint", "integer"],
      ["bit", "integer"],
      ["year", "integer"],
      ["float", "float"],
      ["double", "float"],
      ["real", "float"],
      ["decimal", "decimal"],
      ["numeric", "decimal"],
      ["date", "date"],
      ["time", "time"],
      ["datetime", "datetime"],
      ["timestamp", "datetime"],
      ["binary", "binary"],
      ["varbinary", "binary"],
      ["tinyblob", "binary"],
      ["blob", "binary"],
      ["mediumblob", "binary"],
      ["longblob", "binary"],
      ["json", "json"],
      ["point", "spatial"],
      ["linestring", "spatial"],
      ["polygon", "spatial"],
      ["multipoint", "spatial"],
      ["multilinestring", "spatial"],
      ["multipolygon", "spatial"],
      ["geometrycollection", "spatial"],
      ["geometry", "spatial"],
      ["enum('A','B')", "enum"],
      ["set('A','B')", "enum"],
      ["char(10)", "text"],
      ["varchar(10)", "text"],
      ["tinytext", "text"],
      ["text", "text"],
      ["mediumtext", "text"],
      ["longtext", "text"],
    ],
  },
  {
    name: "mssql",
    make: () =>
      new MSSQLDriver({ ...baseConfig, type: "mssql" } as ConnectionConfig),
    cases: [
      ["bit", "integer"],
      ["tinyint", "integer"],
      ["smallint", "integer"],
      ["int", "integer"],
      ["bigint", "integer"],
      ["real", "float"],
      ["float", "float"],
      ["decimal(10,2)", "decimal"],
      ["numeric(10,2)", "decimal"],
      ["money", "decimal"],
      ["smallmoney", "decimal"],
      ["date", "date"],
      ["time", "time"],
      ["datetime", "datetime"],
      ["datetime2", "datetime"],
      ["datetimeoffset", "datetime"],
      ["smalldatetime", "datetime"],
      ["timestamp", "binary"],
      ["rowversion", "binary"],
      ["binary", "binary"],
      ["varbinary", "binary"],
      ["image", "binary"],
      ["uniqueidentifier", "uuid"],
      ["text", "text"],
      ["ntext", "text"],
      ["xml", "text"],
      ["geography", "spatial"],
      ["geometry", "spatial"],
      ["hierarchyid", "other"],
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
      ["NUMBER(10,2)", "decimal"],
      ["INTEGER", "integer"],
      ["SMALLINT", "integer"],
      ["PLS_INTEGER", "integer"],
      ["BINARY_INTEGER", "integer"],
      ["FLOAT", "float"],
      ["BINARY_FLOAT", "float"],
      ["BINARY_DOUBLE", "float"],
      ["DATE", "datetime"],
      ["TIMESTAMP", "datetime"],
      ["TIMESTAMP WITH TIME ZONE", "datetime"],
      ["INTERVAL DAY TO SECOND", "interval"],
      ["BLOB", "binary"],
      ["RAW(16)", "binary"],
      ["LONG RAW", "binary"],
      ["CLOB", "text"],
      ["NCLOB", "text"],
      ["LONG", "text"],
      ["XMLTYPE", "text"],
      ["SDO_GEOMETRY", "spatial"],
      ["ROWID", "text"],
      ["UROWID", "text"],
      ["VARCHAR2(50)", "text"],
      ["NVARCHAR2(50)", "text"],
      ["CHAR(10)", "text"],
      ["NCHAR(10)", "text"],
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
      ["TEXT", "text"],
      ["JSON", "json"],
      ["UUID", "uuid"],
      ["INTEGER", "integer"],
      ["INT", "integer"],
      ["BIGINT", "integer"],
      ["SMALLINT", "integer"],
      ["TINYINT", "integer"],
      ["MEDIUMINT", "integer"],
      ["REAL", "float"],
      ["DOUBLE", "float"],
      ["FLOAT", "float"],
      ["NUMERIC", "decimal"],
      ["DECIMAL", "decimal"],
      ["BOOLEAN", "boolean"],
      ["BOOL", "boolean"],
      ["BLOB", "binary"],
      ["DATE", "date"],
      ["TIME", "time"],
      ["DATETIME", "datetime"],
      ["TIMESTAMP", "datetime"],
      ["VARCHAR(50)", "text"],
      ["CLOB", "text"],
      ["DOUBLE PRECISION", "float"],
      ["FLOAT4", "float"],
      ["INT8", "integer"],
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

  it("returns null for MSSQL spatial like filters", () => {
    const driver = new MSSQLDriver({
      ...baseConfig,
      type: "mssql",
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

  it("returns null for Oracle interval like filters", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("INTERVAL DAY TO SECOND", "interval"),
        filterable: false,
        filterOperators: ["is_null", "is_not_null"],
      },
      "like",
      "1 02:03:04",
      1,
    );

    expect(result).toBeNull();
  });

  it("returns null for Oracle RAW like filters", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("RAW(16)", "binary"),
        filterable: false,
        filterOperators: ["is_null", "is_not_null"],
      },
      "like",
      "0x0a0b",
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
      sql: '"probe_col" != ?',
      params: [Buffer.from([0x0a, 0x0b])],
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

  it("compares an Oracle BLOB filter value too long for RAW as a BLOB bind", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const column = buildFilterColumn("BLOB", "binary");
    const value = `0x${"ab".repeat(3000)}`;
    const result = driver.buildFilterCondition(
      column,
      "neq",
      driver.normalizeFilterValue(column, "neq", value),
      1,
    );

    // SQL TO_BLOB takes RAW: a BLOB bind is not passed through it.
    expect(result?.sql).toBe(
      '("probe_col" IS NOT NULL AND NVL(DBMS_LOB.COMPARE("probe_col", NVL(:1, EMPTY_BLOB())), 1) != 0)',
    );
    expect(result?.params).toEqual([
      { type: oracledb.DB_TYPE_BLOB, val: Buffer.alloc(3000, 0xab) },
    ]);
  });

  it("matches an empty Oracle BLOB by its length: an empty bind is NULL", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const filter = (nativeType: string, operator: "eq" | "neq") => {
      const column = buildFilterColumn(nativeType, "binary");
      return driver.buildFilterCondition(
        column,
        operator,
        driver.normalizeFilterValue(column, operator, "0x"),
        1,
      );
    };

    expect(filter("BLOB", "eq")).toEqual({
      sql: 'DBMS_LOB.GETLENGTH("probe_col") = 0',
      params: [],
    });
    expect(filter("BLOB", "neq")).toEqual({
      sql: 'DBMS_LOB.GETLENGTH("probe_col") > 0',
      params: [],
    });
    // Oracle stores an empty RAW as NULL.
    expect(filter("RAW(10)", "eq")).toEqual({ sql: "1 = 0", params: [] });
    expect(filter("RAW(10)", "neq")).toEqual({
      sql: '"probe_col" IS NOT NULL',
      params: [],
    });
  });

  it("returns null for Oracle spatial like filters", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("SDO_GEOMETRY", "spatial"),
        filterable: false,
        filterOperators: ["is_null", "is_not_null"],
      },
      "like",
      "POINT(1 2)",
      1,
    );

    expect(result).toBeNull();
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
      sql: `to_jsonb("probe_col")::text ILIKE $1 ESCAPE '!'`,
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

  it("builds PostgreSQL circle spatial eq filters from canonical text", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("circle", "spatial"),
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
      },
      "eq",
      "<(0,0),5>",
      1,
    );

    expect(result).toEqual({
      sql: 'CAST("probe_col" AS TEXT) = $1',
      params: ["<(0,0),5>"],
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

  it("builds MSSQL spatial neq filters against displayed text", () => {
    const driver = new MSSQLDriver({
      ...baseConfig,
      type: "mssql",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("geometry", "spatial"),
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
      },
      "neq",
      "POINT (1 2)",
      1,
    );

    expect(result).toEqual({
      sql: "[probe_col].ToString() <> ?",
      params: ["POINT (1 2)"],
    });
  });

  it("builds Oracle spatial eq filters against displayed text", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("SDO_GEOMETRY", "spatial"),
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
      },
      "eq",
      "POINT (1 2)",
      1,
    );

    expect(result).toEqual({
      sql: 'NVL(DBMS_LOB.COMPARE(SDO_UTIL.TO_WKTGEOMETRY("probe_col"), TO_CLOB(:1)), 1) = 0',
      params: ["POINT (1 2)"],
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

  it("builds PostgreSQL interval eq filters with interval casting", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);

    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("interval", "interval"),
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
      },
      "eq",
      "2",
      1,
    );

    expect(result).toEqual({
      sql: '"probe_col" = $1::interval',
      params: ["2"],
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

  it("builds MySQL array like filters against JSON text", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("json", "array"),
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
      },
      "like",
      '"alpha"',
      1,
    );

    expect(result).toEqual({
      sql: "CAST(`probe_col` AS CHAR) LIKE CAST(UNHEX(?) AS CHAR) ESCAPE '!'",
      params: [Buffer.from('%"alpha"%').toString("hex")],
    });
  });

  it("builds SQLite array like filters against JSON text", () => {
    const driver = new SQLiteDriver({
      ...baseConfig,
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("JSON", "array"),
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
      },
      "like",
      '"alpha"',
      1,
    );

    expect(result).toEqual({
      sql: `"probe_col" LIKE ? ESCAPE '!'`,
      params: ['%"alpha"%'],
    });
  });

  it("allows SQLite integer equality filters against non-numeric text", () => {
    const driver = new SQLiteDriver({
      ...baseConfig,
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);
    const column = buildFilterColumn("INTEGER", "integer");
    const normalized = driver.normalizeFilterValue(
      column,
      "eq",
      "not_a_number",
    );
    const result = driver.buildFilterCondition(
      column,
      "eq",
      typeof normalized === "string" ? normalized : undefined,
      1,
    );

    expect(normalized).toBe("not_a_number");
    expect(result).toEqual({
      sql: '"probe_col" = ?',
      params: ["not_a_number"],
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

  it("builds Oracle array like filters against JSON text", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("JSON", "array"),
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
      },
      "like",
      '"alpha"',
      1,
    );

    expect(result).toEqual({
      sql: `DBMS_LOB.INSTR(UPPER(JSON_SERIALIZE("probe_col" RETURNING CLOB)), UPPER(:1)) > 0`,
      params: ['"alpha"'],
    });
  });

  it("returns null for Postgres point like filters", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("point", "spatial"),
        filterable: false,
        filterOperators: ["is_null", "is_not_null"],
      },
      "like",
      "(1.5, 2.5)",
      1,
    );

    expect(result).toBeNull();
  });

  it("returns null for Postgres polygon like filters", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      {
        ...buildFilterColumn("polygon", "spatial"),
        filterable: false,
        filterOperators: ["is_null", "is_not_null"],
      },
      "like",
      "((0, 0), (1, 0), (1, 1))",
      1,
    );

    expect(result).toBeNull();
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

  it("passes safe integer bigint value as number param", () => {
    const driver = new MySQLDriver({
      ...baseConfig,
      type: "mysql",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      buildFilterColumn("bigint unsigned", "integer"),
      "eq",
      "42",
      1,
    );

    expect(result?.params).toEqual([42]);
    expect(typeof result?.params[0]).toBe("number");
  });

  it("uses tolerant comparison for Oracle BINARY_FLOAT eq filters", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);
    const result = driver.buildFilterCondition(
      buildFilterColumn("BINARY_FLOAT", "float"),
      "eq",
      "3.141593",
      1,
    );

    expect(result?.sql).toContain("ABS(TO_BINARY_DOUBLE");
    expect(result?.sql).toContain("GREATEST(:2");
    expect(result?.sql).toContain("TO_BINARY_DOUBLE(:3)");
    expect(result?.params).toHaveLength(4);
    expect(result?.params[0]).toBe(Number.parseFloat("3.141593"));
    expect(typeof result?.params[1]).toBe("number");
    expect(result?.params[2]).toBe(Number.parseFloat("3.141593"));
    expect(typeof result?.params[3]).toBe("number");
  });

  it("formats Oracle BINARY_DOUBLE values with readable precision", () => {
    const driver = new OracleDriver({
      ...baseConfig,
      type: "oracle",
      serviceName: "FREEPDB1",
    } as ConnectionConfig);

    const formatted = driver.formatOutputValue(
      Number.parseFloat("3.141592653589793"),
      {
        ...buildFilterColumn("BINARY_DOUBLE", "float"),
        valueSemantics: "plain",
        nullable: true,
        defaultValue: undefined,
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
        isForeignKey: false,
      },
    );

    expect(formatted).toBe("3.141592653589793");
  });

  it("formats PostgreSQL circle values in canonical text form", () => {
    const driver = new PostgresDriver({
      ...baseConfig,
      type: "pg",
    } as ConnectionConfig);

    const formatted = driver.formatOutputValue(
      { x: 0, y: 0, radius: 5 },
      {
        ...buildFilterColumn("circle", "spatial"),
        valueSemantics: "plain",
        nullable: true,
        defaultValue: undefined,
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
        isForeignKey: false,
      },
    );

    expect(formatted).toBe("<(0,0),5>");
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

  it("normalizes GeoJSON LineString and Polygon query values to native WKT", () => {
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

    const parsed = driver._parseQueryResult(
      [
        [
          {
            type: "LineString",
            coordinates: [
              [0, 0],
              [5, 5],
            ],
          },
          {
            type: "Polygon",
            coordinates: [
              [
                [0, 0],
                [0, 1],
                [1, 1],
                [0, 0],
              ],
            ],
          },
        ],
      ],
      [
        {
          name: "line_geom",
          type: 255,
          columnType: 255,
          length: 0,
          columnLength: 0,
        },
        {
          name: "polygon_geom",
          type: 255,
          columnType: 255,
          length: 0,
          columnLength: 0,
        },
      ],
      3,
    );

    expect(parsed.columns).toEqual(["line_geom", "polygon_geom"]);
    expect(parsed.rows).toEqual([
      {
        __col_0: "LINESTRING(0 0, 5 5)",
        __col_1: "POLYGON((0 0, 0 1, 1 1, 0 0))",
      },
    ]);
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
