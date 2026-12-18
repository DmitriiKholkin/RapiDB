import { describe, expect, it } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";

const column = (nativeType: string): ColumnTypeMeta => ({
  name: "value",
  type: nativeType,
  nativeType,
  category: "float",
  nullable: true,
  isPrimaryKey: false,
  isForeignKey: false,
  filterable: true,
  filterOperators: [],
  valueSemantics: "plain",
});

const postgres = new PostgresDriver({
  id: "double-round-trip-pg",
  name: "double-round-trip-pg",
  type: "pg",
});
const sqlServer = new MSSQLDriver({
  id: "double-round-trip-mssql",
  name: "double-round-trip-mssql",
  type: "mssql",
});
const sqlite = new SQLiteCoreDriver({
  id: "double-round-trip-sqlite",
  name: "double-round-trip-sqlite",
  type: "sqlite",
});

const oracle = new OracleDriver({
  id: "double-round-trip-oracle",
  name: "double-round-trip-oracle",
  type: "oracle",
});

const cases = [
  { driver: postgres, nativeType: "double precision" },
  { driver: sqlite, nativeType: "REAL" },
  { driver: sqlServer, nativeType: "float" },
  { driver: oracle, nativeType: "BINARY_DOUBLE" },
];

describe("double precision round-trip validation", () => {
  it.each(cases)("accepts 16-17 digit values that round-trip in $nativeType", ({
    driver,
    nativeType,
  }) => {
    const meta = column(nativeType);
    for (const value of [
      "0.30000000000000004",
      "12.345678901234567",
      "0.1",
      "1e-7",
    ]) {
      expect(driver.checkPersistedEdit(meta, value)?.ok).toBe(true);
    }
  });

  it.each(cases)("rejects values beyond double precision in $nativeType", ({
    driver,
    nativeType,
  }) => {
    const check = driver.checkPersistedEdit(
      column(nativeType),
      "0.123456789012345678",
    );
    expect(check?.ok).toBe(false);
    expect(check?.message).toContain("would round to 0.12345678901234568");
    expect(
      driver.checkPersistedEdit(column(nativeType), "9007199254740993")
        ?.message,
    ).toContain("would round to 9007199254740992.");
  });

  it.each(
    cases,
  )("verifies readback of 17 digit values exactly in $nativeType", ({
    driver,
    nativeType,
  }) => {
    const meta = column(nativeType);
    expect(
      driver.checkPersistedEdit(meta, "0.30000000000000004", {
        persistedValue: 0.30000000000000004,
      })?.ok,
    ).toBe(true);
    expect(
      driver.checkPersistedEdit(meta, "0.1", {
        persistedValue: "0.10000000000000001",
      })?.ok,
    ).toBe(true);
    expect(
      driver.checkPersistedEdit(meta, "0.30000000000000004", {
        persistedValue: 0.3,
      })?.ok,
    ).toBe(false);
  });

  it.each([
    { driver: postgres, nativeType: "real" },
    { driver: postgres, nativeType: "float4" },
    { driver: sqlServer, nativeType: "float(24)" },
    { driver: oracle, nativeType: "BINARY_FLOAT" },
  ])("keeps single precision limits for $nativeType", ({
    driver,
    nativeType,
  }) => {
    const meta = column(nativeType);
    expect(driver.checkPersistedEdit(meta, "1.5")?.ok).toBe(true);
    expect(driver.checkPersistedEdit(meta, "16777217")?.ok).toBe(false);
  });

  it.each([
    "BINARY_DOUBLE",
    "BINARY_FLOAT",
  ])("accepts NaN and ±Infinity typed into Oracle %s", (nativeType) => {
    const meta = column(nativeType);
    for (const [text, number] of [
      ["NaN", Number.NaN],
      ["Infinity", Number.POSITIVE_INFINITY],
      [" -Infinity ", Number.NEGATIVE_INFINITY],
    ] as const) {
      expect(oracle.coerceInputValue(text, meta)).toBe(number);
      expect(oracle.checkPersistedEdit(meta, text)?.ok).toBe(true);
      expect(
        oracle.checkPersistedEdit(meta, number, { persistedValue: number })?.ok,
      ).toBe(true);
    }
    expect(
      oracle.checkPersistedEdit(meta, Number.NaN, {
        persistedValue: Number.POSITIVE_INFINITY,
      })?.ok,
    ).toBe(false);
    expect(
      oracle.materializePreviewSql("UPDATE t SET v = :1", [Number.NaN]),
    ).toBe("UPDATE t SET v = BINARY_DOUBLE_NAN");
    // Oracle FLOAT(p) is a decimal NUMBER: no NaN there.
    expect(() => oracle.coerceInputValue("NaN", column("FLOAT(53)"))).toThrow(
      'Column "value" expects a numeric value.',
    );
  });

  it("previews a SQLite REAL infinity as a literal SQLite reads as infinity", () => {
    const meta = column("REAL");
    const value = sqlite.coerceInputValue("-Infinity", meta);
    const original = sqlite.coerceOriginalValue(" Infinity", meta);
    expect(
      sqlite.materializePreviewSql(
        'UPDATE t SET "x" = ? WHERE "x" = ? COLLATE BINARY',
        [value, original],
      ),
    ).toBe('UPDATE t SET "x" = -9e999 WHERE "x" = 9e999 COLLATE BINARY');
  });

  it("binds sql_variant float values as binary numbers", () => {
    const variant: ColumnTypeMeta = {
      ...column("sql_variant"),
      category: "other",
    };
    const snapshot = (
      baseType: string,
      precision: number | null,
      collation: string | null = null,
    ) => ({
      __rapidbSqlVariant: 1,
      displayValue: "1",
      baseType,
      precision,
      scale: null,
      maxLength: baseType === "nvarchar" ? 200 : null,
      collation,
      binaryHex: "00",
    });

    expect(
      sqlServer.buildMutationValueExpr(
        variant,
        "0.30000000000000004",
        "update",
        snapshot("float", 53),
      ),
    ).toEqual({
      sql: "CAST(? AS float(53))",
      params: [0.30000000000000004],
    });
    expect(
      sqlServer.buildMutationValueExpr(
        variant,
        " 1.5 ",
        "update",
        snapshot("real", null),
      ),
    ).toEqual({ sql: "CAST(? AS real)", params: [1.5] });
    expect(
      sqlServer.buildMutationValueExpr(
        variant,
        "0.1",
        "update",
        snapshot("nvarchar", null, "Latin1_General_CI_AS"),
      )?.params,
    ).toEqual(["0.1"]);
  });

  it("only binds plain decimal sql_variant float text as numbers", () => {
    const variant: ColumnTypeMeta = {
      ...column("sql_variant"),
      category: "other",
    };
    const snapshot = {
      __rapidbSqlVariant: 1,
      displayValue: "1",
      baseType: "float",
      precision: 53,
      scale: null,
      maxLength: null,
      collation: null,
      binaryHex: "00",
    };

    for (const value of ["0x10", "0b101", "0o17", "1_000"]) {
      expect(() =>
        sqlServer.buildMutationValueExpr(variant, value, "update", snapshot),
      ).toThrow('Column "value" expects a numeric value.');
    }
    expect(
      sqlServer.buildMutationValueExpr(variant, " 1.5 ", "update", snapshot)
        ?.params,
    ).toEqual([1.5]);
    expect(
      sqlServer.buildMutationValueExpr(variant, "1e3", "update", snapshot)
        ?.params,
    ).toEqual([1000]);
  });

  it.each([
    "float",
    "real",
  ])("does not canonicalize non-decimal text as a number in %s", (nativeType) => {
    const meta = column(nativeType);
    for (const value of ["0x10", "0b101", "0o17", "1_000"]) {
      expect(sqlServer.checkPersistedEdit(meta, value)?.ok).toBe(false);
    }
    expect(
      sqlServer.checkPersistedEdit(meta, "0x10", { persistedValue: 16 })?.ok,
    ).toBe(false);
    expect(sqlServer.checkPersistedEdit(meta, " 1.5 ")?.ok).toBe(true);
    expect(sqlServer.checkPersistedEdit(meta, "1e3")?.ok).toBe(true);
    expect(
      sqlServer.checkPersistedEdit(meta, "1e3", { persistedValue: 1000 })?.ok,
    ).toBe(true);
  });
});
