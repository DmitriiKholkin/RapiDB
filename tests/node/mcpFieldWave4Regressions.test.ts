import { DatabaseError } from "pg";
import { describe, expect, it } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import {
  assertFilterBetweenOrder,
  isTemporalFilterText,
} from "../../src/extension/dbDrivers/filterOperands";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { assertMongoshSupportedSyntax } from "../../src/extension/dbDrivers/mongoshSyntax";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import {
  applyOracleEmptyLobFlags,
  OracleDriver,
} from "../../src/extension/dbDrivers/oracle";
import {
  PostgresDriver,
  wasPostgresFailureRolledBack,
} from "../../src/extension/dbDrivers/postgres";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import {
  type ColumnTypeMeta,
  type FilterExpression,
  resolveFilterOperators,
} from "../../src/extension/dbDrivers/types";
import {
  callsSqlRoutine,
  describeUnclassifiableSql,
} from "../../src/extension/utils/readOnlyGuards";
import type { TypeCategory } from "../../src/shared/tableTypes";

// Round M: findings of the fourth MCP field test, at the level of the
// drivers and the shared helpers. The MCP answers are covered by the live
// matrices (tests/db/shared/mcpFieldWave4.ts, tests/node/mcpLiveNoSql.test.ts).

function column(
  name: string,
  nativeType: string,
  category: TypeCategory,
  extra: Partial<ColumnTypeMeta> = {},
): ColumnTypeMeta {
  return {
    name,
    type: nativeType,
    nativeType,
    category,
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    valueSemantics: "plain",
    filterOperators: resolveFilterOperators(category, {
      filterable: true,
      nullable: true,
    }),
    ...extra,
  };
}

function refusal(run: () => unknown): string {
  try {
    run();
  } catch (error) {
    expect(isRequestRefusal(error)).toBe(true);
    return (error as Error).message;
  }
  throw new Error("expected a refusal");
}

const config = (type: string): never =>
  ({ id: `${type}-1`, name: type, type }) as never;

describe("Oracle: an empty LOB is not null (finding 1)", () => {
  it("restores the empty value the driver delivers as null, and keeps a real null", () => {
    const projection = {
      visibleColumns: 3,
      emptyLobFlags: new Map([
        [1, { flagIndex: 3, binary: false }],
        [2, { flagIndex: 4, binary: true }],
      ]),
    };
    // An empty CLOB and an empty BLOB: the indicator says not null.
    expect(applyOracleEmptyLobFlags([1, null, null, 1, 1], projection)).toEqual(
      [1, "", Buffer.alloc(0)],
    );
    // A real NULL has no indicator.
    expect(
      applyOracleEmptyLobFlags([2, null, null, null, null], projection),
    ).toEqual([2, null, null]);
    // A LOB with content is left alone.
    expect(
      applyOracleEmptyLobFlags(
        [3, "text", Buffer.from("ab"), null, null],
        projection,
      ),
    ).toEqual([3, "text", Buffer.from("ab")]);
  });
});

describe("typed filter operands are refused before sending (findings 2 and 6)", () => {
  const postgres = new PostgresDriver(config("pg"));
  const mysql = new MySQLDriver(config("mysql"));
  const mssql = new MSSQLDriver(config("mssql"));
  const oracle = new OracleDriver(config("oracle"));
  const sqlite = new SQLiteDriver({
    id: "sqlite-1",
    name: "sqlite",
    type: "sqlite",
    filePath: ":memory:",
  } as never);

  it("names the column, operator, value and expected form for dates and date-times", () => {
    for (const driver of [postgres, mysql, mssql]) {
      expect(
        refusal(() =>
          driver.normalizeFilterValue(
            column("order_date", "date", "date"),
            "eq",
            "not a date",
          ),
        ),
      ).toBe(
        '[RapiDB Filter] Column order_date cannot compare "not a date" with eq: it expects a date as YYYY-MM-DD.',
      );
    }
    expect(
      refusal(() =>
        mssql.normalizeFilterValue(
          column("placed_at", "datetimeoffset(7)", "datetime"),
          "gt",
          "25/01/2025",
        ),
      ),
    ).toBe(
      '[RapiDB Filter] Column placed_at cannot compare "25/01/2025" with gt: it expects a date and time as YYYY-MM-DD HH:MM:SS[.fff], optionally with Z or an offset such as +02:00 (a date alone means midnight).',
    );
    expect(
      refusal(() =>
        mysql.normalizeFilterValue(
          column("d", "date", "date"),
          "in",
          "2025-01-01, nope",
        ),
      ),
    ).toContain('cannot compare "nope" with in');
    // Valid forms pass unchanged.
    for (const value of [
      "2025-01-25",
      "2025-01-25 10:00",
      "2025-01-25T10:00:00.123Z",
      "2025-01-25 10:00:00 +02:00",
    ]) {
      expect(
        mssql.normalizeFilterValue(
          column("placed_at", "datetimeoffset(7)", "datetime"),
          "gte",
          value,
        ),
      ).toBe(value);
    }
  });

  it("keeps PostgreSQL's own temporal inputs and SQLite's stored-text comparison", () => {
    for (const value of ["infinity", "-infinity", "now", "today"]) {
      expect(
        postgres.normalizeFilterValue(
          column("at", "timestamp with time zone", "datetime"),
          "lt",
          value,
        ),
      ).toBe(value);
    }
    expect(
      postgres.normalizeFilterValue(
        column("at", "timestamp with time zone", "datetime"),
        "eq",
        "2025-01-25 10:00:00 Europe/Berlin",
      ),
    ).toBe("2025-01-25 10:00:00 Europe/Berlin");
    expect(
      refusal(() =>
        postgres.normalizeFilterValue(
          column("at", "timestamp with time zone", "datetime"),
          "gt",
          "25/01/2025",
        ),
      ),
    ).toContain('cannot compare "25/01/2025" with gt');
    // SQLite columns that are not STRICT keep any type: eq compares text.
    expect(
      sqlite.normalizeFilterValue(
        column("d", "DATE", "date"),
        "eq",
        "not a date",
      ),
    ).toBe("not a date");
  });

  it("refuses a between with the lower bound above the upper one, for numbers and dates", () => {
    expect(
      refusal(() =>
        mssql.normalizeFilterValue(column("id", "int", "integer"), "between", [
          "12",
          "10",
        ]),
      ),
    ).toBe(
      '[RapiDB Filter] Column id between needs the lower bound first: "12" is greater than "10", so it would match nothing. Pass ["10", "12"].',
    );
    expect(
      refusal(() =>
        mssql.normalizeFilterValue(column("d", "date", "date"), "between", [
          "2025-02-01",
          "2025-01-01",
        ]),
      ),
    ).toContain('"2025-02-01" is greater than "2025-01-01"');
    expect(
      refusal(() =>
        sqlite.normalizeFilterValue(
          column("id", "INTEGER", "integer"),
          "between",
          ["12", "10"],
        ),
      ),
    ).toContain("between needs the lower bound first");
    expect(
      refusal(() =>
        oracle.normalizeFilterValue(
          column("AT", "TIMESTAMP(6) WITH TIME ZONE", "datetime"),
          "between",
          ["2025-02-01", "2025-01-01"],
        ),
      ),
    ).toContain('"2025-02-01" is greater than "2025-01-01"');
    // Equal bounds and bounds in different time zones are not refused.
    expect(
      mssql.normalizeFilterValue(column("id", "int", "integer"), "between", [
        "10",
        "10",
      ]),
    ).toEqual(["10", "10"]);
    expect(() =>
      assertFilterBetweenOrder({ name: "at", category: "datetime" }, [
        "2025-01-01 12:00:00+05:00",
        "2025-01-01 09:00:00Z",
      ]),
    ).not.toThrow();
    expect(() =>
      assertFilterBetweenOrder({ name: "at", category: "datetime" }, [
        "2025-01-01 12:00:00+00:00",
        "2025-01-01 09:00:00+00:00",
      ]),
    ).toThrow(/lower bound first/);
  });

  it("reads the temporal forms every SQL engine reads", () => {
    for (const value of [
      "2025-01-25",
      "2025-1-5",
      "2025-01-25T10:00",
      "2025-01-25 10:00:00,5",
      "2025-01-25 10:00:00Z",
      "2025-01-25 10:00:00-0300",
    ]) {
      expect(isTemporalFilterText(value), value).toBe(true);
    }
    for (const value of ["25/01/2025", "2025-02-30", "2025-01-25 24:00", ""]) {
      expect(isTemporalFilterText(value), value).toBe(false);
    }
  });

  it("limits SQL Server bit to eq and neq", () => {
    const bit = (
      mssql as unknown as {
        enrichColumn(meta: Record<string, unknown>): ColumnTypeMeta;
      }
    ).enrichColumn({
      name: "active",
      type: "bit",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
    });
    expect(bit.filterOperators).toEqual([
      "eq",
      "neq",
      "is_null",
      "is_not_null",
    ]);
  });

  it("refuses text that is not hex for an Oracle BLOB, before ORA-06553", () => {
    expect(
      refusal(() =>
        oracle.normalizeFilterValue(
          column("BYTES_SAMPLE", "BLOB", "binary"),
          "eq",
          "0xZZ",
        ),
      ),
    ).toBe(
      '[RapiDB Filter] Column BYTES_SAMPLE cannot compare "0xZZ" with eq: it expects bytes as 0x followed by hexadecimal digits, two per byte (such as 0x48656c6c6f).',
    );
    expect(() =>
      oracle.normalizeFilterValue(
        column("BYTES_SAMPLE", "BLOB", "binary"),
        "eq",
        "0x48656C",
      ),
    ).not.toThrow();
  });

  it("refuses a Redis ttl that is not whole seconds, and a reversed range", async () => {
    const redis = new RedisDriver(config("redis"));
    const read = (filters: FilterExpression[]) =>
      redis.describeFilterColumns("db0", "db0", "user", filters, false);
    await expect(
      read([{ column: "ttl", operator: "gt", value: "abc" }]),
    ).rejects.toThrow(
      '[RapiDB Filter] Column ttl cannot compare "abc" with gt: it expects a whole number of seconds, such as 3600.',
    );
    await expect(
      read([{ column: "ttl", operator: "between", value: ["9", "1"] }]),
    ).rejects.toThrow(/ttl between needs the lower bound first/);
    await expect(
      read([{ column: "ttl", operator: "in", value: "1, x" }]),
    ).rejects.toThrow(/cannot compare "x" with in/);
  });

  it("refuses a DynamoDB number between with reversed bounds before DynamoDB answers it", () => {
    const dynamo = new DynamoDBDriver(config("dynamodb"));
    const check = (filters: FilterExpression[]) =>
      (
        dynamo as unknown as {
          validateNumericTableFilters(
            filters: readonly FilterExpression[],
            columns: readonly ColumnTypeMeta[],
          ): void;
        }
      ).validateNumericTableFilters(filters, [
        column("eventNo", "number", "integer"),
      ]);
    expect(
      refusal(() =>
        check([
          { column: "eventNo", operator: "between", value: ["110", "100"] },
        ]),
      ),
    ).toContain('"110" is greater than "100"');
    expect(() =>
      check([
        { column: "eventNo", operator: "between", value: ["100", "110"] },
      ]),
    ).not.toThrow();
  });

  it("refuses a MongoDB operand of another type on a number or ObjectId field, and says how to quote a string", () => {
    const mongo = new MongoDBDriver(config("mongodb"));
    const criteria = (filter: FilterExpression, meta: ColumnTypeMeta) =>
      (
        mongo as unknown as {
          buildMongoFilterCriteria(
            filters: FilterExpression[],
            columns: ColumnTypeMeta[],
          ): Record<string, unknown>;
        }
      ).buildMongoFilterCriteria([filter], [meta]);
    const customerNo = column("customerNo", "int", "integer");
    expect(
      refusal(() =>
        criteria(
          { column: "customerNo", operator: "eq", value: "abc" },
          customerNo,
        ),
      ),
    ).toBe(
      '[RapiDB Filter] Column customerNo cannot compare "abc" with eq: it expects a number, such as 42 or -1.5. To compare with a string stored in this field, quote it: "\\"abc\\"".',
    );
    expect(
      refusal(() =>
        criteria(
          { column: "_id", operator: "eq", value: "zzz" },
          column("_id", "objectId", "text"),
        ),
      ),
    ).toContain("it expects an ObjectId as 24 hexadecimal digits");
    expect(
      refusal(() =>
        criteria(
          { column: "customerNo", operator: "between", value: ["12", "10"] },
          customerNo,
        ),
      ),
    ).toContain("between needs the lower bound first");
    // A quoted string, and a number, are still compared.
    expect(
      criteria(
        { column: "customerNo", operator: "eq", value: '"abc"' },
        customerNo,
      ),
    ).toBeDefined();
    expect(
      criteria(
        { column: "customerNo", operator: "gt", value: "10" },
        customerNo,
      ),
    ).toBeDefined();
    // A field that mixes numbers and strings keeps its rule.
    expect(
      criteria(
        { column: "customerNo", operator: "eq", value: "abc" },
        column("customerNo", "int", "integer", { mongoMixedNumericText: true }),
      ),
    ).toBeDefined();
  });
});

describe("DynamoDB TableName and Key alone (finding 3)", () => {
  const body = '{"TableName":"People","Key":{"id":{"S":"123"}}}';

  it("is a GetItem where text is read and a DeleteItem where it is written", () => {
    expect(DynamoDBDriver.describeQueryRequests(body).operation).toBe(
      "GetItem",
    );
    expect(
      DynamoDBDriver.describeQueryRequests(body, { writeIntent: true })
        .operation,
    ).toBe("DeleteItem");
    // Any GetItem member makes it a GetItem everywhere.
    expect(
      DynamoDBDriver.describeQueryRequests(
        '{"TableName":"People","Key":{"id":{"S":"1"}},"ProjectionExpression":"id"}',
        { writeIntent: true },
      ).operation,
    ).toBe("GetItem");
  });

  it("says the rule when a request type cannot be told", () => {
    expect(() => DynamoDBDriver.describeQueryRequests('{"Nothing":1}')).toThrow(
      /A body of only TableName and Key, such as \{"TableName":"T","Key":\{"PK":\{"S":"a"\}\}\}, is a GetItem in run_query and the Query Editor and a DeleteItem in execute_write/,
    );
  });
});

describe("execute_write's read refusal and run_query's wording (findings 4 and 5)", () => {
  it("treats common built-in date, time and session functions as reads", () => {
    for (const [text, dialect] of [
      ["SELECT SYSDATETIMEOFFSET()", "transactsql"],
      ["SELECT GETDATE() AS d, NEWID() AS g", "transactsql"],
      ["SELECT CONVERT(varchar(10), GETDATE(), 23)", "transactsql"],
      ["SELECT DB_NAME(), SUSER_SNAME()", "transactsql"],
      ["SELECT SYS_CONTEXT('USERENV','CURRENT_SCHEMA') FROM dual", "sql"],
      ["SELECT now()", "postgresql"],
      ["SELECT NOW(), UUID()", "mysql"],
    ] as const) {
      expect(callsSqlRoutine(text, dialect), text).toBe(false);
    }
    // A user function or a qualified call can still write.
    expect(callsSqlRoutine("SELECT dbo.f()", "transactsql")).toBe(true);
    expect(callsSqlRoutine("SELECT bump_counter()", "postgresql")).toBe(true);
  });

  it("does not take the column list of a CTE for a routine call", () => {
    for (const dialect of ["sqlite", "postgresql", "mysql"] as const) {
      for (const text of [
        "WITH qa3_read(value) AS (SELECT 1) SELECT value FROM qa3_read",
        "with recursive n(i) as (select 1 union all select i + 1 from n where i < 3) select i from n",
        "WITH a(x, y) AS (SELECT 1, 2), b(z) AS (SELECT x FROM a) SELECT z FROM b",
        "SELECT * FROM (WITH a(x) AS (SELECT 1) SELECT x FROM a) t",
      ]) {
        expect(callsSqlRoutine(text, dialect), `${dialect}: ${text}`).toBe(
          false,
        );
      }
    }
    expect(
      callsSqlRoutine(
        "WITH m(x) AS MATERIALIZED (SELECT 1), n(y) AS NOT MATERIALIZED (SELECT 2) SELECT x, y FROM m, n",
        "postgresql",
      ),
    ).toBe(false);
    // Calls inside or after the CTEs still count.
    for (const [text, dialect] of [
      ["WITH a(x) AS (SELECT bump()) SELECT x FROM a", "postgresql"],
      ["WITH a(x) AS (SELECT 1) SELECT bump(x) FROM a", "postgresql"],
      [
        "WITH a(x) AS (SELECT 1), b(y) AS (SELECT s.f(x) FROM a) SELECT y FROM b",
        "mysql",
      ],
      ["WITH a AS (SELECT 1) SELECT * FROM a, f(1) AS (x int)", "postgresql"],
      ["SELECT * FROM t, f(1) AS (x int)", "postgresql"],
      ["WITH a(f(x)) AS (SELECT 1) SELECT 1", "sqlite"],
      ["WITH a(x) AS (SELECT 1) SELECT 1 FROM a WHERE g(x)", "sqlite"],
    ] as const) {
      expect(callsSqlRoutine(text, dialect), `${dialect}: ${text}`).toBe(true);
    }
  });

  it("says why SQL text could not be classified, and nothing for SQL that was", () => {
    expect(describeUnclassifiableSql("SELEKT 1", "postgresql")).toBe(
      'it starts with "SELEKT", which is not a SQL statement keyword',
    );
    expect(describeUnclassifiableSql("SELECT 'abc", "mysql")).toContain(
      "unterminated string",
    );
    expect(describeUnclassifiableSql("-- only a comment", "sqlite")).toBe(
      "it holds no statement, only spaces or comments",
    );
    expect(
      describeUnclassifiableSql("SELECT 1; FOO 2", "postgresql"),
    ).toContain("statement 2 starts with");
    for (const text of [
      "DELETE FROM t",
      "SELECT 1",
      "WITH x AS (SELECT 1) SELECT * FROM x",
      "(SELECT 1)",
    ]) {
      expect(describeUnclassifiableSql(text, "postgresql"), text).toBe(
        undefined,
      );
    }
  });
});

describe("answered errors that settle the outcome (finding 12)", () => {
  it("reads PostgreSQL statements the same whether a backslash escapes or not", () => {
    const error = new DatabaseError(
      "value too long for type character varying(120)",
      0,
      "error",
    );
    error.code = "22001";
    expect(
      wasPostgresFailureRolledBack(
        "INSERT INTO t (a, b) VALUES ('two\nlines' || E'\\t', '\\x00ff10')",
        error,
        false,
      ),
    ).toBe(true);
  });
});

describe("MongoDB refusal texts (finding 17)", () => {
  it("names a variable declaration instead of TypeScript's FirstStatement", () => {
    expect(() =>
      assertMongoshSupportedSyntax(
        "const s = db.getMongo().startSession(); s.startTransaction();",
      ),
    ).toThrow(
      /a variable declaration \(const, let or var\) is not supported; send one db operation per statement/,
    );
    let message = "";
    try {
      assertMongoshSupportedSyntax("if (x) { db.a.find({}) }");
    } catch (error) {
      message = (error as Error).message;
    }
    expect(message).toContain("an if statement is not supported");
    expect(message).not.toMatch(/FirstStatement|IfStatement/);
  });
});
