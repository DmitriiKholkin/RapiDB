import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  FilterExpression,
  IDBDriver,
} from "../../src/extension/dbDrivers/types";
import { resolveFilterOperators } from "../../src/extension/dbDrivers/types";
import {
  buildWhere,
  validateFilterExpressions,
} from "../../src/extension/table/filterSql";
import {
  buildFilterExpressionFromDraft,
  coerceFilterExpressions,
} from "../../src/shared/tableTypes";

const config = {
  id: "exact-followups",
  name: "Exact follow-ups",
  database: "db",
};
const EXACT = ["like", "eq", "neq", "in", "is_null", "is_not_null"];
const UUID = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";

function enrich(
  driver: IDBDriver,
  nativeType: string,
  extra: Partial<ColumnMeta> = {},
): ColumnTypeMeta {
  return (
    driver as unknown as { enrichColumn(column: ColumnMeta): ColumnTypeMeta }
  ).enrichColumn({
    name: "value",
    type: nativeType,
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    ...extra,
  });
}

function where(
  driver: IDBDriver,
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

describe("uuid and enum exact filters", () => {
  it("offers eq and neq beside like and in", () => {
    for (const category of ["uuid", "enum"] as const) {
      expect(
        resolveFilterOperators(category, { filterable: true, nullable: true }),
      ).toEqual(EXACT);
    }
  });

  it("PostgreSQL compares uuid on the bare column with a parameter of its type", () => {
    const pg = new PostgresDriver({ ...config, type: "pg" });
    const uuid = enrich(pg, "uuid");
    expect(uuid.filterOperators).toEqual(EXACT);
    expect(where(pg, uuid, "eq", ` ${UUID} `)).toEqual({
      clause: 'WHERE "value" = $1',
      params: [UUID],
    });
    expect(where(pg, uuid, "neq", UUID)).toEqual({
      clause: 'WHERE "value" <> $1',
      params: [UUID],
    });
    expect(where(pg, uuid, "in", `${UUID}, ${UUID}`).clause).toBe(
      'WHERE "value" IN ($1, $2)',
    );
  });

  it("PostgreSQL treats a catalog enum as enum and keeps its write cast", () => {
    const pg = new PostgresDriver({ ...config, type: "pg" });
    const mood = enrich(pg, "mood", { postgresEnum: true });
    expect(mood.category).toBe("enum");
    expect(mood.filterOperators).toEqual(EXACT);
    expect(
      enrich(pg, "mood", { postgresEnum: true, nullable: false })
        .filterOperators,
    ).toEqual(["like", "eq", "neq", "in"]);
    // A label is compared as entered, spaces included, like text.
    expect(where(pg, mood, "eq", " happy ")).toEqual({
      clause: 'WHERE "value" = $1',
      params: [" happy "],
    });
    expect(where(pg, mood, "in", " happy , sad,, ")).toEqual({
      clause: 'WHERE "value" IN ($1, $2)',
      params: ["happy", "sad"],
    });
    expect(where(pg, mood, "neq", "sad").clause).toBe('WHERE "value" <> $1');
    expect(pg.buildInsertValueExpr(mood, 3)).toBe("$3::mood");
    // Without the catalog flag a named type stays "other", like only.
    expect(enrich(pg, "mood").filterOperators).toEqual([
      "like",
      "is_null",
      "is_not_null",
    ]);
  });

  it("PostgreSQL reports an unknown enum label as a filter error", () => {
    const pg = new PostgresDriver({ ...config, type: "pg" });
    expect(
      pg
        .getCapabilities()
        .isTableFilterError?.('invalid input value for enum mood: "x"'),
    ).toBe(true);
  });

  it("SQL Server compares uniqueidentifier on the bare column", () => {
    const mssql = new MSSQLDriver({ ...config, type: "mssql" });
    const uuid = enrich(mssql, "uniqueidentifier");
    expect(uuid.filterOperators).toEqual(EXACT);
    expect(where(mssql, uuid, "eq", UUID)).toEqual({
      clause: "WHERE [value] = ?",
      params: [UUID],
    });
    expect(where(mssql, uuid, "neq", UUID).clause).toBe("WHERE [value] <> ?");
    expect(where(mssql, uuid, "eq", ` {${UUID.toUpperCase()}} `)).toEqual({
      clause: "WHERE [value] = ?",
      params: [`{${UUID.toUpperCase()}}`],
    });
    expect(where(mssql, uuid, "in", `${UUID},, {${UUID}}`)).toEqual({
      clause: "WHERE [value] IN (?, ?)",
      params: [UUID, `{${UUID}}`],
    });
  });

  it.each([
    ["eq", `${UUID}x`],
    ["neq", `${UUID}x`],
    ["in", `${UUID}, ${UUID}x`],
    ["eq", `{${UUID}`],
    ["eq", `${UUID}}`],
    ["eq", UUID.replace(/-/g, "")],
    ["eq", "not-a-uuid"],
  ] as const)("SQL Server refuses a uniqueidentifier %s %s whole, before it runs", (operator, value) => {
    const mssql = new MSSQLDriver({ ...config, type: "mssql" });
    const uuid = enrich(mssql, "uniqueidentifier");
    let error: unknown;
    try {
      where(mssql, uuid, operator, value);
    } catch (caught) {
      error = caught;
    }
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toMatch(
      /^Error: \[RapiDB Filter\] Column value expects a uniqueidentifier/,
    );
  });

  it("MySQL compares ENUM and SET on the bare column like its in list", () => {
    const mysql = new MySQLDriver({ ...config, type: "mysql" });
    const hex = (text: string) => Buffer.from(text, "utf8").toString("hex");
    for (const nativeType of ["enum('a','b')", "set('a','b')"]) {
      const column = enrich(mysql, nativeType);
      expect(column.filterOperators).toEqual(EXACT);
      // As entered, like text: MySQL keeps a leading space in a member.
      expect(where(mysql, column, "eq", " a ")).toEqual({
        clause: "WHERE `value` = CAST(UNHEX(?) AS CHAR)",
        params: [hex(" a ")],
      });
      expect(where(mysql, column, "neq", "a")).toEqual({
        clause:
          "WHERE (`value` IS NOT NULL AND NOT (`value` = CAST(UNHEX(?) AS CHAR)))",
        params: [hex("a")],
      });
      // Empty entries are dropped, as for text.
      expect(where(mysql, column, "in", "a, , b,")).toEqual({
        clause:
          "WHERE (`value` = CAST(UNHEX(?) AS CHAR) OR `value` = CAST(UNHEX(?) AS CHAR))",
        params: [hex("a"), hex("b")],
      });
      // In the column's character set, with the round-trip check of text:
      // a value latin1 cannot hold matches nothing instead of failing.
      const latin1 = {
        ...column,
        characterSet: "latin1",
        collation: "latin1_swedish_ci",
      };
      expect(where(mysql, latin1, "eq", "ж")).toEqual({
        clause:
          "WHERE (`value` = CONVERT(CONVERT(UNHEX(?) USING utf8mb4) USING latin1) COLLATE latin1_swedish_ci AND CAST(CONVERT(CONVERT(CONVERT(UNHEX(?) USING utf8mb4) USING latin1) USING utf8mb4) AS BINARY) = UNHEX(?))",
        params: [hex("ж"), hex("ж"), hex("ж")],
      });
    }
  });

  it("SQLite compares UUID columns whole instead of as a substring", () => {
    const sqlite = new SQLiteCoreDriver({
      ...config,
      type: "sqlite",
      filePath: ":memory:",
    });
    const uuid = enrich(sqlite, "UUID");
    expect(uuid.filterOperators).toEqual(EXACT);
    expect(where(sqlite, uuid, "eq", UUID)).toEqual({
      clause: 'WHERE "value" = ?',
      params: [UUID],
    });
    expect(where(sqlite, uuid, "neq", UUID).clause).toBe('WHERE "value" <> ?');
  });
});

describe("PostgreSQL citext", () => {
  const pg = new PostgresDriver({ ...config, type: "pg" });

  it.each([
    ["citext", "public"],
    ['"Ext Schema".citext', "Ext Schema"],
    // A domain over citext, which the catalog follows to its base type.
    ["ci_name", "public"],
  ])("%s from the catalog is text with citext's own operators", (nativeType, schema) => {
    const column = enrich(pg, nativeType, { postgresCitextSchema: schema });
    const op = `OPERATOR(${pg.quoteIdentifier(schema)}.`;
    expect(column.category).toBe("text");
    expect(column.filterOperators).toEqual(EXACT);
    expect(where(pg, column, "eq", "Abc ")).toEqual({
      clause: `WHERE "value" ${op}=) $1`,
      params: ["Abc "],
    });
    expect(where(pg, column, "neq", "Abc").clause).toBe(
      `WHERE "value" ${op}<>) $1`,
    );
    expect(where(pg, column, "in", "a,, B")).toEqual({
      clause: `WHERE ("value" ${op}=) $1 OR "value" ${op}=) $2)`,
      params: ["a", "B"],
    });
  });

  it("is not recognised by its name alone", () => {
    expect(enrich(pg, "citext").category).toBe("other");
    expect(enrich(pg, "public.citext").category).toBe("other");
    expect(enrich(pg, "citext[]").category).toBe("array");
    expect(enrich(pg, '"CITEXT"').category).toBe("other");
    expect(enrich(pg, "mycitext").category).toBe("other");
  });

  it("quotes the extension's schema in the operator", () => {
    const column = enrich(pg, 'x."citext"', {
      postgresCitextSchema: 'we"ird',
    });
    expect(where(pg, column, "eq", "a").clause).toBe(
      'WHERE "value" OPERATOR("we""ird".=) $1',
    );
  });
});

describe("PostgreSQL name and NUL", () => {
  const pg = new PostgresDriver({ ...config, type: "pg" });
  const name = enrich(pg, "name");
  const long = "a".repeat(63);

  it("guards the name cast in PostgreSQL's encoding and keeps the column bare", () => {
    const guarded = (param: number) =>
      `(CASE WHEN pg_catalog.octet_length($${param}::pg_catalog.text) <= pg_catalog.current_setting('max_identifier_length')::integer THEN $${param}::pg_catalog.text::pg_catalog.name END)`;
    for (const value of [long, `${long}x`, "é".repeat(40)]) {
      expect(where(pg, name, "eq", value)).toEqual({
        clause: `WHERE "value" = ${guarded(1)}`,
        params: [value],
      });
    }
    expect(where(pg, name, "neq", `${long}x`)).toEqual({
      clause: `WHERE ("value" IS NOT NULL AND ("value" <> ${guarded(1)}) IS NOT FALSE)`,
      params: [`${long}x`],
    });
    const fitInLatin1 = "é".repeat(40);
    expect(where(pg, name, "in", `${fitInLatin1}, b`)).toEqual({
      clause: `WHERE "value" IN (${guarded(1)}, ${guarded(2)})`,
      params: [fitInLatin1, "b"],
    });
  });

  it("defers name membership length to the server, even above 63 bytes", () => {
    const utf8Name = enrich(pg, "name", { characterSet: "UTF8" });
    const longer = `${long}x`;
    const multibyte = `${"a".repeat(64)}😀`;
    const result = pg.buildFilterCondition(
      utf8Name,
      "in",
      `ok, ${longer}, ${multibyte}`,
      3,
    );
    expect(result?.params).toEqual(["ok", longer, multibyte]);
    expect(result?.sql.match(/\$\d+/g)).toEqual([
      "$3",
      "$3",
      "$4",
      "$4",
      "$5",
      "$5",
    ]);
    expect(result?.sql.match(/max_identifier_length/g)).toHaveLength(3);
  });

  it("does not bind unrepresentable name values on LATIN1", () => {
    const latin1Name = enrich(pg, "name", { characterSet: "LATIN1" });
    const impossible = "a😀";
    const result = pg.buildFilterCondition(
      latin1Name,
      "in",
      `ok, ${impossible}, é`,
      3,
    );
    expect(result?.params).toEqual(["ok", "é"]);
    expect(result?.sql.match(/\$\d+/g)).toEqual(["$3", "$3", "$4", "$4"]);
    expect(
      where(pg, latin1Name, "in", `ok, ${"a".repeat(64)}😀`).params,
    ).toEqual(["ok"]);
    for (const operator of ["eq", "in"] as const) {
      expect(where(pg, latin1Name, operator, impossible)).toEqual({
        clause: "WHERE 1 = 0",
        params: [],
      });
    }
    expect(where(pg, latin1Name, "neq", impossible)).toEqual({
      clause: 'WHERE "value" IS NOT NULL',
      params: [],
    });
    for (const characterSet of ["UTF8", "LATIN2"]) {
      const otherName = enrich(pg, "name", { characterSet });
      expect(where(pg, otherName, "in", `ok, ${impossible}`).params).toEqual([
        "ok",
        impossible,
      ]);
    }
  });

  it.each([
    ["text", "eq", "a\u0000b"],
    ["text", "in", "a, b\u0000"],
    ["text", "like", "\u0000"],
    ["uuid", "eq", "x\u0000"],
  ] as const)("refuses a NUL character in a %s %s value", (type, operator, value) => {
    const column = enrich(pg, type);
    let error: unknown;
    try {
      buildWhere(pg, [{ column: column.name, operator, value }], [column]);
    } catch (caught) {
      error = caught;
    }
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toMatch(/NUL character/);
  });
});

it("uses a domain's base enum for key equality but its domain for writes", () => {
  const pg = new PostgresDriver({ ...config, type: "pg" });
  const key = enrich(pg, 'private."MoodDomain"', {
    isPrimaryKey: true,
    postgresDomainEnumBase: 'private."Mood"',
  });
  expect(pg.buildPrimaryKeyComparison(key, "sad", 3)).toEqual({
    sql: '"value"::private."Mood" = $3::private."Mood"',
    params: ["sad"],
  });
  expect(pg.buildSetExpr(key, 1)).toBe('"value" = $1::private."MoodDomain"');
});

describe("Oracle object types and empty values", () => {
  const oracle = new OracleDriver({ ...config, type: "oracle" });

  it.each([
    "CHAR_LABEL",
    "INTERVAL_T",
    "VARCHAR_BOX",
  ])("gives an object type named %s the operators of an object type", (nativeType) => {
    const column = enrich(oracle, nativeType, {
      objectTypeOwner: "APP",
      objectTypeName: nativeType,
    });
    expect(column.category).toBe("json");
    expect(column.filterable).toBe(true);
    expect(column.filterOperators).toEqual(["like", "is_null", "is_not_null"]);
    expect(() => where(oracle, column, "eq", "x")).toThrow(
      /does not support eq/,
    );
  });

  it("matches an empty value as Oracle stores it: as NULL, or an empty LOB", () => {
    const text = enrich(oracle, "VARCHAR2(10)");
    expect(where(oracle, text, "eq", "")).toEqual({
      clause: "WHERE 1 = 0",
      params: [],
    });
    expect(where(oracle, text, "neq", "")).toEqual({
      clause: 'WHERE "value" IS NOT NULL',
      params: [],
    });
    expect(where(oracle, text, "eq", "  ").clause).toBe('WHERE "value" = :1');
    const clob = enrich(oracle, "CLOB");
    expect(where(oracle, clob, "eq", "")).toEqual({
      clause: 'WHERE DBMS_LOB.GETLENGTH("value") = 0',
      params: [],
    });
    expect(where(oracle, clob, "neq", "")).toEqual({
      clause: 'WHERE DBMS_LOB.GETLENGTH("value") > 0',
      params: [],
    });
  });

  it("leaves NULL out of a CLOB and NCLOB not-equal", () => {
    for (const nativeType of ["CLOB", "NCLOB"]) {
      expect(where(oracle, enrich(oracle, nativeType), "neq", "x").clause).toBe(
        `WHERE ("value" IS NOT NULL AND NVL(DBMS_LOB.COMPARE("value", ${nativeType === "CLOB" ? "TO_CLOB" : "TO_NCLOB"}(:1)), 1) != 0)`,
      );
    }
  });
});

describe("SQLite columns without a declared type", () => {
  const sqlite = new SQLiteCoreDriver({
    ...config,
    type: "sqlite",
    filePath: ":memory:",
  });
  const untyped: ColumnTypeMeta = {
    ...enrich(sqlite, "text"),
    sqliteUntyped: true,
  };

  it("match a number-like value as text and as a number", () => {
    expect(where(sqlite, untyped, "eq", "100")).toEqual({
      clause: 'WHERE "value" IN (?, ?)',
      params: ["100", 100],
    });
    expect(where(sqlite, untyped, "neq", "1.5")).toEqual({
      clause: 'WHERE "value" NOT IN (?, ?)',
      params: ["1.5", 1.5],
    });
    expect(
      where(sqlite, untyped, "in", "7, x, 9007199254740993, -1e2"),
    ).toEqual({
      clause: 'WHERE "value" IN (?, ?, ?, ?, ?, ?, ?)',
      params: [
        "7",
        7,
        "x",
        "9007199254740993",
        9007199254740993n,
        "-1e2",
        -100,
      ],
    });
  });

  it("add the number only when it holds the entered value exactly", () => {
    // Integral beyond 2^53: the exact integer, not the double beside it.
    for (const value of [
      "9007199254740993.0",
      "9007199254740993e0",
      "90071992547409930e-1",
    ]) {
      expect(where(sqlite, untyped, "eq", value)).toEqual({
        clause: 'WHERE "value" IN (?, ?)',
        params: [value, 9007199254740993n],
      });
    }
    expect(where(sqlite, untyped, "neq", "9007199254740993.0")).toEqual({
      clause: 'WHERE "value" NOT IN (?, ?)',
      params: ["9007199254740993.0", 9007199254740993n],
    });
    // No double holds these, and the next one would match another number.
    for (const value of [
      "9007199254740992.5",
      "0.30000000000000001",
      "99999999999999999999",
    ]) {
      expect(where(sqlite, untyped, "eq", value)).toEqual({
        clause: 'WHERE "value" = ?',
        params: [value],
      });
    }
    expect(where(sqlite, untyped, "in", "9007199254740992.5, 0.5")).toEqual({
      clause: 'WHERE "value" IN (?, ?, ?)',
      params: ["9007199254740992.5", "0.5", 0.5],
    });
    expect(where(sqlite, untyped, "eq", "-0.0").params).toEqual(["-0.0", -0]);
    expect(where(sqlite, untyped, "eq", "9223372036854775808").params).toEqual([
      "9223372036854775808",
      2 ** 63,
    ]);
    expect(where(sqlite, untyped, "eq", "9223372036854776000").params).toEqual([
      "9223372036854776000",
    ]);
  });

  it("keep text-only comparison for other values and for typed columns", () => {
    for (const value of ["abc", " 100", "100 ", "0x10", "1e999"]) {
      expect(where(sqlite, untyped, "eq", value)).toEqual({
        clause: 'WHERE "value" = ?',
        params: [value],
      });
    }
    expect(where(sqlite, untyped, "neq", "abc").clause).toBe(
      'WHERE "value" <> ?',
    );
    expect(where(sqlite, enrich(sqlite, "TEXT"), "eq", "100")).toEqual({
      clause: 'WHERE "value" = ?',
      params: ["100"],
    });
  });
});

describe("Oracle", () => {
  const oracle = new OracleDriver({ ...config, type: "oracle" });

  it.each([
    ["BLOB", "0x01"],
    ["SDO_GEOMETRY", "POINT (1 1)"],
  ] as const)("requires a non-NULL %s for Not equal", (type, value) => {
    const predicate = where(oracle, enrich(oracle, type), "neq", value);
    expect(predicate.clause).toMatch(/"value" IS NOT NULL AND .*!= 0\)/);
    expect(predicate.params).toHaveLength(1);
  });

  it.each([
    "ROWID",
    "UROWID(4000)",
  ])("%s validates rowids before the query runs", (nativeType) => {
    const column = enrich(oracle, nativeType);
    expect(column.filterOperators).toEqual(EXACT);
    expect(where(oracle, column, "eq", " AAAR3sAAEAAAACXAAA ")).toEqual({
      clause: 'WHERE "value" = :1',
      params: ["AAAR3sAAEAAAACXAAA"],
    });
    expect(where(oracle, column, "eq", "00000001.0000.0001").params).toEqual([
      "00000001.0000.0001",
    ]);
    expect(
      where(oracle, column, "in", "AAAR3sAAEAAAACXAAA, AAAR3sAAEAAAACXAAB"),
    ).toEqual({
      clause: 'WHERE "value" IN (:1, :2)',
      params: ["AAAR3sAAEAAAACXAAA", "AAAR3sAAEAAAACXAAB"],
    });
    for (const [operator, value] of [
      ["eq", "not-a-rowid"],
      ["neq", "AAAR3sAAEAAAACXAA"],
      ["in", "AAAR3sAAEAAAACXAAA, x"],
      ["eq", "AAAR3sAAEAAAACXAAA,AAAR3sAAEAAAACXAAB"],
    ] as const) {
      expect(() => where(oracle, column, operator, value)).toThrow(
        /^\[RapiDB Filter\] Column value expects (an Oracle rowid|Oracle rowids separated by commas), such as AAAR3sAAEAAAACXAAA;/,
      );
    }
  });

  it("lets MCP show the rowid refusal, which is RapiDB's own", () => {
    let refusal: unknown;
    try {
      where(oracle, enrich(oracle, "ROWID"), "eq", "x");
    } catch (error) {
      refusal = error;
    }
    expect(isRequestRefusal(refusal)).toBe(true);
    expect((refusal as Error).message).toMatch(
      /^\[RapiDB Filter\] Column value expects an Oracle rowid/,
    );
  });

  it("takes a logical rowid only for UROWID", () => {
    const logical = "*BAMAAJMCVk8CwQL+";
    expect(
      where(oracle, enrich(oracle, "UROWID(4000)"), "eq", logical).params,
    ).toEqual([logical]);
    expect(() => where(oracle, enrich(oracle, "ROWID"), "eq", logical)).toThrow(
      "expects an Oracle rowid",
    );
  });

  it("reports ORA-01410 as a filter error", () => {
    expect(
      oracle.getCapabilities().isTableFilterError?.("ORA-01410: invalid ROWID"),
    ).toBe(true);
  });

  it("reads type names without their length semantics", () => {
    // VARRAY elements are matched against plain type names.
    const varray = enrich(oracle, "VARCHAR2(20 BYTE)", {
      collectionKind: "varray",
      collectionElementType: "VARCHAR2(20 BYTE)",
    });
    expect(varray.filterOperators).toEqual(["like", "is_null", "is_not_null"]);
    expect(
      where(oracle, enrich(oracle, "CHAR(6 CHAR)"), "eq", "a").params,
    ).toEqual([expect.objectContaining({ val: "a" })]);
    expect(
      (
        where(oracle, enrich(oracle, "VARCHAR2(6 CHAR)"), "eq", "a")
          .params as unknown[]
      )[0],
    ).toBe("a");
  });
});

describe("empty entries of an in list", () => {
  const sqlite = new SQLiteCoreDriver({
    ...config,
    type: "sqlite",
    filePath: ":memory:",
  });
  const hex = (text: string) => Buffer.from(text, "utf8").toString("hex");

  it.each([
    [
      "MySQL",
      new MySQLDriver({ ...config, type: "mysql" }),
      "varchar(10)",
      "WHERE (CAST(`value` AS CHAR) = CAST(UNHEX(?) AS CHAR) OR CAST(`value` AS CHAR) = CAST(UNHEX(?) AS CHAR))",
      [hex("a"), hex("b")],
    ],
    [
      "SQL Server",
      new MSSQLDriver({ ...config, type: "mssql" }),
      "nvarchar(10)",
      "WHERE [value] IN (?, ?)",
      ["a", "b"],
    ],
    [
      "Oracle",
      new OracleDriver({ ...config, type: "oracle" }),
      "VARCHAR2(10)",
      'WHERE "value" IN (:1, :2)',
      ["a", "b"],
    ],
    ["SQLite", sqlite, "TEXT", 'WHERE "value" IN (?, ?)', ["a", "b"]],
  ] as const)("%s drops them", (_engine, driver, nativeType, clause, params) => {
    expect(where(driver, enrich(driver, nativeType), "in", "a,,b,")).toEqual({
      clause,
      params,
    });
  });

  it("SQLite drops them on a column without a declared type", () => {
    const untyped = { ...enrich(sqlite, "text"), sqliteUntyped: true as const };
    expect(where(sqlite, untyped, "in", "a,, 1,")).toEqual({
      clause: 'WHERE "value" IN (?, ?, ?)',
      params: ["a", "1", 1],
    });
  });

  it("refuses a list of nothing but empty entries before any IN ()", () => {
    const column = enrich(sqlite, "TEXT");
    for (const value of [" , ", ",", " ,, "]) {
      let error: unknown;
      try {
        validateFilterExpressions(
          [{ column: column.name, operator: "in", value }],
          [column],
        );
      } catch (caught) {
        error = caught;
      }
      expect(isRequestRefusal(error)).toBe(true);
      expect(String(error)).toMatch(/expects a filter value/);
      expect(() => where(sqlite, column, "in", value)).toThrow(
        /expects a filter value/,
      );
    }
  });
});

describe("an empty or all-space exact value", () => {
  const pg = new PostgresDriver({ ...config, type: "pg" });
  const text = enrich(pg, "text");
  const mood = enrich(pg, "mood", { postgresEnum: true });
  const refusal = (filter: FilterExpression, column: ColumnTypeMeta) => {
    try {
      validateFilterExpressions([filter], [column]);
    } catch (error) {
      return error;
    }
    return undefined;
  };

  it.each([
    "",
    "   ",
  ])("selects stored text and enum labels %j with eq and neq", (value) => {
    for (const column of [text, mood]) {
      expect(where(pg, column, "eq", value)).toEqual({
        clause: 'WHERE "value" = $1',
        params: [value],
      });
      expect(where(pg, column, "neq", value)).toEqual({
        clause: 'WHERE "value" <> $1',
        params: [value],
      });
    }
  });

  it("is still refused for other operators and categories", () => {
    for (const [filter, column] of [
      [{ column: "value", operator: "like", value: " " }, text],
      [{ column: "value", operator: "in", value: " " }, mood],
      [{ column: "value", operator: "eq", value: " " }, enrich(pg, "integer")],
      [{ column: "value", operator: "eq", value: "" }, enrich(pg, "uuid")],
      [{ column: "value", operator: "eq", value: " " }, enrich(pg, "date")],
    ] as const) {
      const error = refusal(filter as FilterExpression, column);
      expect(isRequestRefusal(error), JSON.stringify(filter)).toBe(true);
      expect(String(error)).toMatch(/expects a filter value/);
    }
  });

  it("is no filter when the Table Viewer sends an empty box", () => {
    for (const value of ["", "   "]) {
      for (const operator of ["eq", "neq"] as const) {
        expect(
          buildFilterExpressionFromDraft(
            { ...text, filterable: true },
            { operator, value },
          ),
        ).toBeNull();
        expect(
          coerceFilterExpressions([{ column: "value", operator, value }]),
        ).toEqual([]);
      }
    }
  });
});

describe("DynamoDB in lists", () => {
  function dynamo() {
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
                { id: { S: "a" }, n: { N: "1" }, t: { S: "x" } },
                { id: { S: "b" }, n: { N: "2" }, t: { S: "y" } },
              ],
            },
    );
    Object.assign(driver, { connected: true, client: { send } });
    const read = (filter: FilterExpression) =>
      driver.readTablePage({
        database: "us-east-1",
        schema: "us-east-1",
        table: "items",
        page: 1,
        pageSize: 25,
        filters: [filter],
        sort: null,
        skipCount: true,
      });
    return { send, read };
  }
  const list = (count: number) =>
    Array.from({ length: count }, (_, index) => String(index)).join(", ");

  it.each([
    "n",
    "t",
    "id",
  ])("refuses more than 100 values on %s before reading", async (column) => {
    const { send, read } = dynamo();
    await expect(
      read({ column, operator: "in", value: list(101) }),
    ).rejects.toThrow(
      `Invalid DynamoDB table filter: column "${column}" lists 101 values for in; DynamoDB accepts at most 100.`,
    );
    expect(
      send.mock.calls.some(
        ([command]) => command.input?.FilterExpression !== undefined,
      ),
    ).toBe(false);
  });

  it("lets MCP show the refusal, which is RapiDB's own", async () => {
    const { read } = dynamo();
    const refusal = await read({
      column: "t",
      operator: "in",
      value: list(101),
    }).catch((error: unknown) => error);
    expect(isRequestRefusal(refusal)).toBe(true);
    expect((refusal as Error).message).toContain(
      "DynamoDB accepts at most 100.",
    );
  });

  it("sends 100 values as one IN", async () => {
    const { send, read } = dynamo();
    await read({ column: "t", operator: "in", value: list(100) });
    const scan = send.mock.calls
      .map(([command]) => command)
      .find((command) => command.input?.FilterExpression !== undefined);
    expect(String(scan?.input?.FilterExpression)).toMatch(
      /^#n0 IN \(:v0(, :v\d+){99}\)$/,
    );
  });
});
