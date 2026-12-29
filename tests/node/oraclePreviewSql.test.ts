import { describe, expect, it } from "vitest";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { buildInsertRowOperation } from "../../src/extension/table/insertSql";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const baseConfig = {
  id: "oracle-preview-sql",
  name: "Oracle Preview SQL",
  type: "oracle",
  host: "127.0.0.1",
  port: 1521,
  database: "db",
  serviceName: "FREEPDB1",
  username: "user",
  password: "pass",
} as const satisfies Partial<ConnectionConfig>;

function buildColumn(
  name: string,
  nativeType: string,
  category: ColumnTypeMeta["category"],
): ColumnTypeMeta {
  return {
    name,
    type: nativeType,
    nativeType,
    category,
    nullable: true,
    defaultValue: undefined,
    isPrimaryKey: false,
    primaryKeyOrdinal: undefined,
    isForeignKey: false,
    filterable: true,
    filterOperators: ["is_null", "is_not_null"],
    valueSemantics: "plain",
  };
}

describe("Oracle preview SQL literals", () => {
  it("protects quoted identifiers, strings and comments in column-aware previews", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const protectedSql = `SELECT "x:1", "x"":2", "trailing\\", ':1 '' :2' /* :1 */ -- :2\n`;
    expect(
      driver.materializePreviewColumnSql(
        `${protectedSql}:2, :1, :2, :3`,
        [new Date(Date.UTC(2024, 5, 15, 12, 30)), Buffer.from([0, 255]), null],
        [
          buildColumn("x:1", "DATE", "date"),
          buildColumn("x:2", "RAW(2)", "binary"),
        ],
      ),
    ).toBe(
      `${protectedSql}HEXTORAW('00ff'), TO_DATE('2024-06-15 12:30:00', 'YYYY-MM-DD HH24:MI:SS'), HEXTORAW('00ff'), NULL`,
    );
  });

  it.each([
    "q'[it's :1]'",
    "Q'{it's :1}'",
    "q'(it's :1)'",
    "q'<it's :1>'",
    "q'!it's :1!'",
    "nq'[it's :1]'",
  ])("protects Oracle alternative-quoted literal %s", (literal) => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    expect(
      driver.materializePreviewColumnSql(
        `SELECT ${literal}, :1 FROM dual`,
        [7],
        [buildColumn("x:1", "NUMBER", "integer")],
      ),
    ).toBe(`SELECT ${literal}, 7 FROM dual`);
  });

  it("keeps indexed marker boundaries, repeats and multi-digit indices", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const params = ["9007199254740993.1234567890", ...Array(8).fill(null), 10];
    expect(
      driver.materializePreviewColumnSql(
        "SELECT x:1, :1suffix, ::1, :10, :1, :10, :2, :0, :11 FROM dual",
        params,
        [buildColumn("amount", "NUMBER(30,10)", "decimal")],
      ),
    ).toBe(
      "SELECT x:1, :1suffix, ::1, 10, '9007199254740993.1234567890', 10, NULL, :0, :11 FROM dual",
    );
  });

  it("materializes JS Date values as ANSI TIMESTAMP literals", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const preview = driver.materializePreviewSql(
      'INSERT INTO "T" ("d", "ts") VALUES (:1, :2)',
      [
        new Date(Date.UTC(2024, 5, 15, 12, 30, 0, 0)),
        new Date(Date.UTC(2024, 5, 15, 12, 30, 0, 123)),
      ],
    );

    expect(preview).toContain("TIMESTAMP '2024-06-15 12:30:00'");
    expect(preview).toContain("TIMESTAMP '2024-06-15 12:30:00.123'");
  });

  it("materializes INSERT preview SQL with Oracle temporal type-safe literals", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const columns: ColumnTypeMeta[] = [
      {
        name: "COL_DATE",
        type: "DATE",
        nativeType: "DATE",
        category: "date",
        nullable: true,
        defaultValue: undefined,
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
        isForeignKey: false,
        filterable: true,
        filterOperators: ["eq", "like", "is_null", "is_not_null"],
        valueSemantics: "plain",
      },
      {
        name: "COL_TS",
        type: "TIMESTAMP",
        nativeType: "TIMESTAMP",
        category: "datetime",
        nullable: true,
        defaultValue: undefined,
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
        isForeignKey: false,
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
        valueSemantics: "plain",
      },
      {
        name: "COL_TS_TZ",
        type: "TIMESTAMP WITH TIME ZONE",
        nativeType: "TIMESTAMP WITH TIME ZONE",
        category: "datetime",
        nullable: true,
        defaultValue: undefined,
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
        isForeignKey: false,
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
        valueSemantics: "plain",
      },
    ];

    const preview = driver.materializePreviewInsertSql(
      'INSERT INTO "T" ("COL_DATE", "COL_TS", "COL_TS_TZ") VALUES (:1, :2, :3)',
      [
        new Date(2024, 5, 15, 12, 30, 0, 0),
        new Date(2024, 5, 15, 12, 30, 0, 123),
        new Date(Date.UTC(2024, 5, 15, 11, 30, 0, 123)),
      ],
      columns,
    );

    expect(preview).toContain("TO_DATE('");
    expect(preview).toContain("TO_TIMESTAMP('");
    expect(preview).toContain("TO_TIMESTAMP_TZ('");
    expect(preview).toContain("+00:00");
  });

  it.each([
    [
      "TIMESTAMP WITH TIME ZONE",
      "2030-01-01 00:00:00 -08:00",
      "2030-01-01 00:00:00.0 -08:00",
    ],
    [
      "TIMESTAMP(6) WITH LOCAL TIME ZONE",
      "2030-01-01T00:00:00-05",
      "2030-01-01 00:00:00.0 -05:00",
    ],
    [
      "TIMESTAMP WITH TIME ZONE",
      "2030-01-01 00:00:00.5 -08:00",
      "2030-01-01 00:00:00.5 -08:00",
    ],
  ])("binds %s %s with fractional seconds so Oracle keeps a negative offset", (nativeType, input, bound) => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("TS", nativeType, "datetime");
    const operation = buildInsertRowOperation(
      driver,
      "db",
      "APP",
      "T",
      { TS: input },
      [column],
    );

    expect(operation.params).toEqual([bound]);
    expect(
      driver.materializePreviewInsertSql(operation.sql, operation.params, [
        column,
      ]),
    ).toBe(
      `INSERT INTO "APP"."T" ("TS") VALUES (TO_TIMESTAMP_TZ('${bound}', 'SYYYY-MM-DD HH24:MI:SS.FF TZH:TZM'))`,
    );
  });

  it("preserves full exact numeric literals in insert previews", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const operation = buildInsertRowOperation(
      driver,
      "db",
      "APP",
      "T",
      { amount: "9999999999.1234567890" },
      [
        {
          name: "amount",
          type: "NUMBER(28,10)",
          nativeType: "NUMBER(28,10)",
          category: "decimal",
          nullable: true,
          defaultValue: undefined,
          isPrimaryKey: false,
          primaryKeyOrdinal: undefined,
          isForeignKey: false,
          filterable: true,
          filterOperators: ["is_null", "is_not_null"],
          valueSemantics: "plain",
        },
      ],
    );

    expect(operation.params).toEqual(["9999999999.1234567890"]);
    expect(
      driver.materializePreviewInsertSql(operation.sql, operation.params, [
        {
          name: "amount",
          type: "NUMBER(28,10)",
          nativeType: "NUMBER(28,10)",
          category: "decimal",
          nullable: true,
          defaultValue: undefined,
          isPrimaryKey: false,
          primaryKeyOrdinal: undefined,
          isForeignKey: false,
          filterable: true,
          filterOperators: ["is_null", "is_not_null"],
          valueSemantics: "plain",
        },
      ]),
    ).toBe(
      'INSERT INTO "APP"."T" ("amount") VALUES (\'9999999999.1234567890\')',
    );
  });

  it("materializes Oracle-specific literals for binary, LOB, and XML columns", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const longClob = `Very long CLOB: ${"x".repeat(1200)}`;
    const preview = driver.materializePreviewInsertSql(
      'INSERT INTO "T" ("COL_BLOB", "COL_RAW", "COL_CLOB", "COL_NCLOB", "COL_XMLTYPE") VALUES (:1, :2, :3, :4, :5)',
      [
        Buffer.from("deadbeefcafe0102030405060708090a", "hex"),
        Buffer.from("48656c6c6f", "hex"),
        longClob,
        "Unicode NCLOB: Привет мир 你好 😀",
        '<root><child id="1">Text</child></root>',
      ],
      [
        buildColumn("COL_BLOB", "BLOB", "binary"),
        buildColumn("COL_RAW", "RAW(16)", "binary"),
        buildColumn("COL_CLOB", "CLOB", "text"),
        buildColumn("COL_NCLOB", "NCLOB", "text"),
        buildColumn("COL_XMLTYPE", "XMLTYPE", "text"),
      ],
    );

    expect(preview).toContain("HEXTORAW('deadbeefcafe0102030405060708090a')");
    expect(preview).toContain("HEXTORAW('48656c6c6f')");
    expect(preview).not.toContain("X '");
    expect(preview).not.toContain("X'");
    expect(preview).toContain("TO_CLOB('Very long CLOB: ");
    expect(preview).toContain(" || TO_CLOB('");
    expect(preview).toContain("TO_NCLOB(N'Unicode NCLOB: Привет мир 你好 😀')");
    expect(preview).toContain(
      `XMLTYPE(TO_CLOB('<root><child id="1">Text</child></root>'))`,
    );
  });

  it("normalizes Oracle XMLTYPE whitespace for display and editing", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("COL_XMLTYPE", "XMLTYPE", "text");

    const formatted = driver.formatOutputValue(
      '<root>    <child id="1">Text</child>   </root>',
      column,
    );

    expect(formatted).toBe('<root><child id="1">Text</child></root>');
    expect(String(formatted)).toBe('<root><child id="1">Text</child></root>');
  });

  it("normalizes Oracle XMLTYPE filters to the compact XML form", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("COL_XMLTYPE", "XMLTYPE", "text");

    expect(
      driver.normalizeFilterValue(
        column,
        "like",
        '<root>    <child id="1">Text</child>   </root>',
      ),
    ).toBe('<root><child id="1">Text</child></root>');

    const condition = driver.buildFilterCondition(
      column,
      "like",
      '<root><child id="1">Text</child></root>',
      1,
    );

    expect(condition).toBeTruthy();
    expect(condition).toMatchObject({
      sql: `UPPER(REGEXP_REPLACE(XMLSERIALIZE(CONTENT "COL_XMLTYPE" AS CLOB), '>\\s+<', '><')) LIKE UPPER(:1) ESCAPE '!'`,
      params: ['%<root><child id="1">Text</child></root>%'],
    });
  });

  it("preserves full binary_float display precision", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("COL_BF", "BINARY_FLOAT", "float");

    expect(driver.formatOutputValue(3.140000104904175, column)).toBe(
      "3.140000104904175",
    );
  });

  it("preserves microseconds when formatting TIMESTAMP(6) text values", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("COL_TS6", "TIMESTAMP(6)", "datetime");

    expect(driver.formatOutputValue("2026-05-29 10:11:12.123456", column)).toBe(
      "2026-05-29 10:11:12.123456",
    );
  });

  it("preserves the wall-clock time portion of Oracle DATE", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("COL_DATE", "DATE", "date");

    expect(
      driver.formatOutputValue(new Date(2016, 9, 23, 12, 34, 56), column),
    ).toBe("2016-10-23 12:34:56");
    expect(driver.formatOutputValue("2016-10-23 00:00:00", column)).toBe(
      "2016-10-23 00:00:00",
    );
  });

  it("treats semantically equivalent XMLTYPE persisted values as matches", () => {
    const driver = new OracleDriver(baseConfig as ConnectionConfig);
    const column = buildColumn("COL_XMLTYPE", "XMLTYPE", "text");

    const check = driver.checkPersistedEdit(
      column,
      '<root><child id="1">Value</child></root>',
      {
        persistedValue: '<root>\n <child id="1">Value</child>\n</root>\n',
      },
    );

    expect(check).toEqual({
      ok: true,
      shouldVerify: true,
    });
  });
});
