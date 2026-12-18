import { Decimal128, ObjectId } from "mongodb";
import oracledb from "oracledb";
import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { applyFilters } from "../../src/extension/dbDrivers/nosqlUtils";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  FilterExpression,
  IDBDriver,
  SqlDriver,
} from "../../src/extension/dbDrivers/types";
import { resolveFilterOperators } from "../../src/extension/dbDrivers/types";
import {
  buildWhere,
  validateFilterExpressions,
} from "../../src/extension/table/filterSql";
import {
  coerceFilterExpressions,
  defaultFilterOperator,
  serializeFilterDrafts,
} from "../../src/shared/tableTypes";

const config = { id: "text-eq", name: "Text eq", database: "db" };
const EXACT = ["like", "eq", "neq", "in", "is_null", "is_not_null"];
const LIKE_ONLY = ["like", "is_null", "is_not_null"];
const TRICKY = [
  "100",
  " 100 ",
  "%",
  "_",
  "*",
  "a'b",
  "a\\b",
  "x%_*'\\ ",
  "Привет 雪😀",
];

function enrich(driver: IDBDriver, nativeType: string): ColumnTypeMeta {
  return (
    driver as unknown as { enrichColumn(column: ColumnMeta): ColumnTypeMeta }
  ).enrichColumn({
    name: "value",
    type: nativeType,
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
  });
}

function where(
  driver: SqlDriver,
  column: ColumnTypeMeta,
  operator: "eq" | "neq" | "in",
  value: string,
) {
  return buildWhere(
    driver,
    [{ column: column.name, operator, value }],
    [column],
  );
}

describe("text exact filters: shared operator lists and value handling", () => {
  it("offers eq, neq and in on text but not on json", () => {
    expect(
      resolveFilterOperators("text", { filterable: true, nullable: true }),
    ).toEqual(EXACT);
    expect(
      resolveFilterOperators("json", { filterable: true, nullable: true }),
    ).toEqual(LIKE_ONLY);
    expect(defaultFilterOperator({ category: "text" })).toBe("like");
  });

  it("keeps a text eq/neq value as entered and trims like, in and other types", () => {
    const text = {
      name: "t",
      category: "text" as const,
      filterable: true,
      filterOperators: resolveFilterOperators("text", {
        filterable: true,
        nullable: true,
      }),
    };
    const integer = {
      name: "n",
      category: "integer" as const,
      filterable: true,
      filterOperators: resolveFilterOperators("integer", {
        filterable: true,
        nullable: true,
      }),
    };
    for (const operator of ["eq", "neq"] as const) {
      expect(
        serializeFilterDrafts([text, integer], {
          t: { operator, value: " 100 " },
          n: { operator, value: " 7 " },
        }),
      ).toEqual([
        { column: "t", operator, value: " 100 " },
        { column: "n", operator, value: "7" },
      ]);
    }
    expect(
      serializeFilterDrafts([text], { t: { operator: "like", value: " x " } }),
    ).toEqual([{ column: "t", operator: "like", value: "x" }]);
    expect(
      serializeFilterDrafts([text], { t: { operator: "in", value: " a, b " } }),
    ).toEqual([{ column: "t", operator: "in", value: "a, b" }]);
    expect(
      serializeFilterDrafts([text], { t: { operator: "eq", value: "   " } }),
    ).toEqual([]);
    expect(
      coerceFilterExpressions([
        { column: "t", operator: "eq", value: " 100 " },
        { column: "t", operator: "like", value: " 100 " },
        { column: "t", operator: "eq", value: "  " },
      ]),
    ).toEqual([
      { column: "t", operator: "eq", value: " 100 " },
      { column: "t", operator: "like", value: "100" },
    ]);
  });
});

describe("text exact filters: SQL generation", () => {
  const pg = new PostgresDriver({ ...config, type: "pg" });
  const sqlite = new SQLiteCoreDriver({
    ...config,
    type: "sqlite",
    filePath: ":memory:",
  });

  it.each([
    "text",
    "character varying(20)",
    "character(5)",
  ])("PostgreSQL %s compares the bare column with the value as entered", (nativeType) => {
    const column = enrich(pg, nativeType);
    expect(column.filterOperators).toEqual(EXACT);
    for (const value of TRICKY) {
      expect(where(pg, column, "eq", value)).toEqual({
        clause: 'WHERE "value" = $1',
        params: [value],
      });
      expect(where(pg, column, "neq", value)).toEqual({
        clause: 'WHERE "value" <> $1',
        params: [value],
      });
    }
    expect(where(pg, column, "in", " 100 , %,, _ ,a'b ")).toEqual({
      clause: 'WHERE "value" IN ($1, $2, $3, $4)',
      params: ["100", "%", "_", "a'b"],
    });
  });

  it("SQLite TEXT compares the bare column with the value as entered", () => {
    const column = enrich(sqlite, "TEXT");
    expect(column.filterOperators).toEqual(EXACT);
    for (const value of TRICKY) {
      expect(where(sqlite, column, "eq", value)).toEqual({
        clause: 'WHERE "value" = ?',
        params: [value],
      });
      expect(where(sqlite, column, "neq", value).clause).toBe(
        'WHERE "value" <> ?',
      );
    }
    expect(where(sqlite, column, "in", "100, 2100").params).toEqual([
      "100",
      "2100",
    ]);
  });

  it("MySQL converts the value to the column's charset and collation, not the column", () => {
    const mysql = new MySQLDriver({ ...config, type: "mysql" });
    const column = {
      ...enrich(mysql, "varchar(20)"),
      characterSet: "utf8mb4",
      collation: "utf8mb4_0900_ai_ci",
    };
    const operand =
      "CONVERT(CONVERT(UNHEX(?) USING utf8mb4) USING utf8mb4) COLLATE utf8mb4_0900_ai_ci";
    for (const value of TRICKY) {
      const hex = Buffer.from(value, "utf8").toString("hex");
      expect(where(mysql, column, "eq", value)).toEqual({
        clause: `WHERE \`value\` = ${operand}`,
        params: [hex],
      });
      expect(where(mysql, column, "neq", value)).toEqual({
        clause: `WHERE (\`value\` IS NOT NULL AND NOT (\`value\` = ${operand}))`,
        params: [hex],
      });
    }
    expect(where(mysql, column, "in", "100, 2100")).toEqual({
      clause: `WHERE (\`value\` = ${operand} OR \`value\` = ${operand})`,
      params: ["313030", "32313030"],
    });
    const latin1 = {
      ...column,
      characterSet: "latin1",
      collation: "latin1_swedish_ci",
    };
    const latin1Eq = where(mysql, latin1, "eq", "Привет");
    expect(latin1Eq.clause).toContain(
      "`value` = CONVERT(CONVERT(UNHEX(?) USING utf8mb4) USING latin1) COLLATE latin1_swedish_ci AND CAST(CONVERT(CONVERT(CONVERT(UNHEX(?) USING utf8mb4) USING latin1) USING utf8mb4) AS BINARY) = UNHEX(?)",
    );
    expect(latin1Eq.params).toHaveLength(3);
    expect(
      where(mysql, { ...column, collation: undefined }, "eq", "x").clause,
    ).toBe("WHERE CAST(`value` AS CHAR) = CAST(UNHEX(?) AS CHAR)");
  });

  it("SQL Server casts ASCII values for varchar columns and keeps nvarchar otherwise", () => {
    const mssql = new MSSQLDriver({ ...config, type: "mssql" });
    const varchar = enrich(mssql, "varchar(50)");
    const nvarchar = enrich(mssql, "nvarchar(50)");
    expect(varchar.filterOperators).toEqual(EXACT);
    for (const value of TRICKY.filter((entry) => /^\p{ASCII}*$/u.test(entry))) {
      expect(where(mssql, varchar, "eq", value)).toEqual({
        clause: "WHERE [value] = CAST(? AS VARCHAR(8000))",
        params: [value],
      });
      expect(where(mssql, nvarchar, "neq", value)).toEqual({
        clause: "WHERE [value] <> ?",
        params: [value],
      });
    }
    expect(where(mssql, varchar, "eq", "Привет 雪😀")).toEqual({
      clause: "WHERE [value] = ?",
      params: ["Привет 雪😀"],
    });
    expect(where(mssql, varchar, "in", "100, Привет")).toEqual({
      clause: "WHERE [value] IN (CAST(? AS VARCHAR(8000)), ?)",
      params: ["100", "Привет"],
    });
  });

  it("Oracle binds CHAR and NCHAR values as fixed-width for blank-padded comparison", () => {
    const oracle = new OracleDriver({ ...config, type: "oracle" });
    for (const nativeType of ["VARCHAR2(20)", "VARCHAR2(20 BYTE)"]) {
      for (const value of TRICKY) {
        expect(where(oracle, enrich(oracle, nativeType), "eq", value)).toEqual({
          clause: 'WHERE "value" = :1',
          params: [value],
        });
      }
    }
    expect(where(oracle, enrich(oracle, "CHAR(6 BYTE)"), "neq", "100")).toEqual(
      {
        clause: 'WHERE "value" <> :1',
        params: [{ type: oracledb.DB_TYPE_CHAR, val: "100" }],
      },
    );
    expect(where(oracle, enrich(oracle, "NCHAR(5)"), "eq", "1")).toEqual({
      clause: 'WHERE "value" = :1',
      params: [{ type: oracledb.DB_TYPE_NCHAR, val: "1" }],
    });
    expect(where(oracle, enrich(oracle, "NVARCHAR2(5)"), "in", "a, b")).toEqual(
      {
        clause: 'WHERE "value" IN (:1, :2)',
        params: [
          { type: oracledb.DB_TYPE_NVARCHAR, val: "a" },
          { type: oracledb.DB_TYPE_NVARCHAR, val: "b" },
        ],
      },
    );
  });
});

describe("text exact filters: types without a whole-value =", () => {
  it.each([
    [new PostgresDriver({ ...config, type: "pg" }), "xml"],
    [new PostgresDriver({ ...config, type: "pg" }), "inet"],
    [new PostgresDriver({ ...config, type: "pg" }), "tsvector"],
    [new MSSQLDriver({ ...config, type: "mssql" }), "ntext"],
    [new MSSQLDriver({ ...config, type: "mssql" }), "text"],
    [new MSSQLDriver({ ...config, type: "mssql" }), "xml"],
    [new OracleDriver({ ...config, type: "oracle" }), "XMLTYPE"],
  ] as const)("%#: %s offers only like and refuses eq through the refusal path", (driver, nativeType) => {
    const column = enrich(driver, nativeType);
    expect(column.category).toBe("text");
    expect(column.filterOperators).toEqual(LIKE_ONLY);
    for (const operator of ["eq", "neq", "in"] as const) {
      expect(() =>
        validateFilterExpressions(
          [{ column: "value", operator, value: "100" }],
          [column],
          { listAllowedOperators: true },
        ),
      ).toThrow(
        `[RapiDB Filter] Column value (text) does not support ${operator}. Allowed operators: like, is_null, is_not_null.`,
      );
    }
  });

  it("keeps Oracle CLOB whole-value eq/neq without in", () => {
    const oracle = new OracleDriver({ ...config, type: "oracle" });
    const clob = enrich(oracle, "CLOB");
    expect(clob.filterOperators).toEqual([
      "eq",
      "neq",
      "is_null",
      "is_not_null",
    ]);
    expect(where(oracle, clob, "eq", " 100 ").clause).toBe(
      'WHERE NVL(DBMS_LOB.COMPARE("value", TO_CLOB(:1)), 1) = 0',
    );
    expect(() =>
      validateFilterExpressions(
        [{ column: "value", operator: "in", value: "100" }],
        [clob],
      ),
    ).toThrow("does not support in filters");
  });
});

describe("text exact filters: NoSQL", () => {
  const keyColumn = {
    name: "key",
    category: "text" as const,
  };

  it("compares whole keys in the extension's filter (Redis, Elasticsearch _id)", () => {
    const rows = ["100", "1000", "2100", " 100", "100 "].map((key) => ({
      key,
    }));
    const keys = (filter: FilterExpression) =>
      applyFilters(rows, [filter], [keyColumn]).map((row) => row.key);
    expect(keys({ column: "key", operator: "eq", value: "100" })).toEqual([
      "100",
    ]);
    expect(keys({ column: "key", operator: "eq", value: " 100" })).toEqual([
      " 100",
    ]);
    expect(keys({ column: "key", operator: "neq", value: "100" })).toEqual([
      "1000",
      "2100",
      " 100",
      "100 ",
    ]);
    expect(
      keys({ column: "key", operator: "in", value: "100, 2100, 99" }),
    ).toEqual(["100", "2100"]);
    expect(keys({ column: "key", operator: "eq", value: "1%" })).toEqual([]);
  });

  function mongoWithSample(documents: Record<string, unknown>[]) {
    const driver = new MongoDBDriver({
      ...config,
      type: "mongodb",
      host: "localhost",
    });
    Object.assign(driver, {
      readSchemaDocuments: vi.fn().mockResolvedValue(documents),
      isView: async () => false,
    });
    const internal = driver as unknown as {
      describeSchemaColumns(
        database: string,
        table: string,
        limit: number,
      ): Promise<ColumnTypeMeta[]>;
      normalizeInlineFilters(
        filters: FilterExpression[],
        columns: ColumnTypeMeta[],
      ): FilterExpression[];
      buildMongoFilterCriteria(
        filters: FilterExpression[],
        columns: ColumnTypeMeta[],
      ): Record<string, unknown>;
    };
    return async (filters: FilterExpression[]) => {
      const columns = await internal.describeSchemaColumns("db", "t", 100);
      return {
        columns,
        criteria: internal.buildMongoFilterCriteria(
          internal.normalizeInlineFilters(filters, columns),
          columns,
        ),
      };
    };
  }

  it("MongoDB string fields compare strings exactly, numeric-looking values included", async () => {
    const build = mongoWithSample([
      { _id: "a", ClientId: "100" },
      { _id: "b", ClientId: "1000" },
    ]);
    const { columns, criteria } = await build([
      { column: "ClientId", operator: "eq", value: "100" },
    ]);
    expect(columns.find((c) => c.name === "ClientId")?.filterOperators).toEqual(
      EXACT,
    );
    expect(criteria).toEqual({ ClientId: "100" });
    for (const value of TRICKY) {
      expect(
        (await build([{ column: "ClientId", operator: "eq", value }])).criteria,
      ).toEqual({ ClientId: value });
    }
    expect(
      (await build([{ column: "ClientId", operator: "neq", value: "1%" }]))
        .criteria,
    ).toEqual({ $and: [{ ClientId: { $ne: "1%" } }] });
    expect(
      (
        await build([
          { column: "ClientId", operator: "in", value: '100, 2100, "a"' },
        ])
      ).criteria,
    ).toEqual({ ClientId: { $in: ["100", "2100", '"a"'] } });
  });

  it("MongoDB keeps the number rule for string/number fields and withholds exact text from mixed BSON text types", async () => {
    const mixed = mongoWithSample([
      { _id: "a", v: "abc" },
      { _id: "b", v: 5 },
    ]);
    expect(
      (await mixed([{ column: "v", operator: "eq", value: "100" }])).criteria,
    ).toEqual({ v: Decimal128.fromString("100") });
    expect(
      (await mixed([{ column: "v", operator: "eq", value: '"100"' }])).criteria,
    ).toEqual({ v: "100" });
    const objectIds = mongoWithSample([
      { _id: "a", ref: new ObjectId("64a1b2c3d4e5f67890abcdef") },
      { _id: "b", ref: "64a1b2c3d4e5f67890abcdef" },
    ]);
    const { columns } = await objectIds([]);
    expect(columns.find((c) => c.name === "ref")?.filterOperators).toEqual(
      LIKE_ONLY,
    );
  });

  it("DynamoDB sends text eq, neq and in as filter expressions with the value as entered", async () => {
    const driver = new DynamoDBDriver({
      ...config,
      type: "dynamodb",
      awsRegion: "us-east-1",
    });
    const send = vi.fn(
      async (command: {
        constructor: { name: string };
        input?: Record<string, unknown>;
      }) =>
        command.constructor.name === "DescribeTableCommand"
          ? {
              Table: {
                KeySchema: [{ AttributeName: "id", KeyType: "HASH" }],
                AttributeDefinitions: [
                  { AttributeName: "id", AttributeType: "S" },
                ],
              },
            }
          : {
              Items: [
                { id: { S: "a" }, ClientId: { S: "100" } },
                { id: { S: "b" }, ClientId: { S: "1000" } },
              ],
            },
    );
    Object.assign(driver, { connected: true, client: { send } });
    const scanInputs = async (filter: FilterExpression) => {
      send.mockClear();
      await driver.readTablePage({
        database: "us-east-1",
        schema: "us-east-1",
        table: "clients",
        page: 1,
        pageSize: 25,
        filters: [filter],
        sort: null,
        skipCount: true,
      });
      return send.mock.calls
        .map(([command]) => command)
        .filter((command) => command.constructor.name === "ScanCommand")
        .map((command) => command.input)
        .filter((input) => input?.FilterExpression !== undefined);
    };
    expect(
      await scanInputs({ column: "ClientId", operator: "eq", value: " 100 " }),
    ).toEqual([
      expect.objectContaining({
        FilterExpression: "#n0 = :v0",
        ExpressionAttributeValues: { ":v0": { S: " 100 " } },
      }),
    ]);
    expect(
      await scanInputs({ column: "ClientId", operator: "neq", value: "100" }),
    ).toEqual([expect.objectContaining({ FilterExpression: "#n0 <> :v0" })]);
    expect(
      await scanInputs({ column: "ClientId", operator: "in", value: "100,%" }),
    ).toEqual([
      expect.objectContaining({
        FilterExpression: "#n0 IN (:v0, :v1)",
        ExpressionAttributeValues: { ":v0": { S: "100" }, ":v1": { S: "%" } },
      }),
    ]);
  });
});
