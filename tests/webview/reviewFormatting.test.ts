import { describe, expect, it } from "vitest";
import {
  formatStatementForReview,
  sameSqlReviewTokens,
  sqlReviewTokens,
} from "../../src/webview/utils/reviewFormatting";

const review = (statement: string, sqlDialect: never | string) =>
  formatStatementForReview(statement, {
    sqlDialect: sqlDialect as never,
    language: "sql",
  });

describe("formatting a statement for review", () => {
  // A server setting (MySQL NO_BACKSLASH_ESCAPES, PostgreSQL
  // standard_conforming_strings) decides where such a literal ends, so a
  // layout could resize whitespace the server reads as data.
  it.each([
    ["mysql", "UPDATE t SET p = 'C:\\', note = 'x  y' WHERE id = 1"],
    ["mysql", "UPDATE t SET p = _utf8mb4'a\\'b' WHERE id = 1"],
    ["mysql", 'UPDATE t SET p = "a\\"b" WHERE id = 1'],
    ["postgresql", "UPDATE t SET p = 'C:\\', note = 'x  y' WHERE id = 1"],
  ])("keeps the original %s layout when a literal holds a backslash", (dialect, statement) => {
    expect(review(statement, dialect)).toBeUndefined();
  });

  it("still lays out a PostgreSQL E'…' string, whose backslashes do not depend on a setting", () => {
    expect(
      review("update t set p = E'a\\\\b' where id = 1", "postgresql"),
    ).toBe("update t\nset\n  p = E'a\\\\b'\nwhere\n  id = 1");
  });

  it("reads SQL Server block comments as nested, as SQL Server does", () => {
    // SQL Server: one comment up to the second "*/", then the UPDATE.
    const statement =
      "/* a /* b */ ' */ UPDATE t SET note = '  x  ' WHERE id = 1 --'";
    expect(sqlReviewTokens(statement, "transactsql")?.[0]).toBe(
      "/* a /* b */ ' */",
    );
    const formatted = review(statement, "transactsql");
    if (formatted !== undefined) expect(formatted).toContain("'  x  '");
  });

  it("lays out ordinary SQL without changing its words or case", () => {
    expect(
      review("update docs set note = 'x' where id = 9001", "postgresql"),
    ).toBe("update docs\nset\n  note = 'x'\nwhere\n  id = 9001");
  });

  it("keeps the original when the formatter would change an Oracle q-quote", () => {
    const statement =
      "BEGIN INSERT INTO QA5_T (TAG) VALUES (q'[first\n' select  ' second]'); END;";
    const formatted = review(statement, "plsql");
    // Either a faithful layout or none: never a different literal.
    if (formatted !== undefined) {
      expect(formatted).toContain("q'[first\n' select  ' second]'");
    }
    expect(sqlReviewTokens(statement, "plsql")).toContain(
      "q'[first\n' select  ' second]'",
    );
  });

  it.each([
    ["postgresql", "SELECT E'a\\'  b' AS x"],
    ["postgresql", "DO $body$ BEGIN   RAISE NOTICE 'a;  b'; END $body$"],
    ["postgresql", "SELECT 'a'\n'b'"],
    // A backslash in a MySQL literal keeps the original (see above).
    ["mysql", "INSERT INTO t VALUES ('it''s  -- not a comment')"],
    ["transactsql", "INSERT INTO [my  table] VALUES (N'two  spaces')"],
    ["sqlite", "INSERT INTO `a  b` VALUES ('x  y')"],
    // sql-formatter splits PostgreSQL's record operators into "* =" and "* <>".
    ["postgresql", "SELECT ROW(1)::t *= ROW(1)::t, ROW(1)::t *<> ROW(2)::t"],
  ])("never changes literals and quoted names (%s)", (dialect, statement) => {
    const formatted = review(statement, dialect);
    const original = sqlReviewTokens(statement, dialect as never);
    expect(original).not.toBeNull();
    if (formatted !== undefined) {
      expect(sqlReviewTokens(formatted, dialect as never)).toEqual(original);
    }
  });

  it("treats words, operators and comments as tokens that must survive", () => {
    expect(sqlReviewTokens("a <> b -- c ; d\n/* e */ f", "postgresql")).toEqual(
      ["a", "<>", "b", "-- c ; d", "/* e */", "f"],
    );
    expect(sqlReviewTokens("a < > b", "postgresql")).toEqual([
      "a",
      "<",
      ">",
      "b",
    ]);
    expect(sqlReviewTokens("SELECT 'open", "postgresql")).toBeNull();
    expect(
      sqlReviewTokens("/* /* */ still a comment */ x", "postgresql"),
    ).toEqual(["/* /* */ still a comment */", "x"]);
  });

  it("keeps scripts whose line separators decide how they run", () => {
    expect(
      review("insert into t values (1)\nGO\nselect 1", "transactsql"),
    ).toBeUndefined();
    // A repeat count and comments keep the line a separator.
    expect(
      review("UPDATE t SET x=1;\nGO 2 /* note */\nPRINT 'two';", "transactsql"),
    ).toBeUndefined();
    expect(
      review("BEGIN NULL; END;\n/\nINSERT INTO t VALUES (1)", "plsql"),
    ).toBeUndefined();
    expect(
      review("DELIMITER //\nCREATE PROCEDURE p() BEGIN END//", "mysql"),
    ).toBeUndefined();
  });

  it("keeps scripts the layout would turn into separator lines", () => {
    // sql-formatter puts a column named go, or delimiter, on its own line.
    expect(review("SELECT a, go FROM t", "transactsql")).toBeUndefined();
    expect(review("SELECT a, delimiter FROM t", "mysql")).toBeUndefined();
  });

  it("keeps the original when an unquoted backslash appears", () => {
    expect(review("SELECT 1 \\gset", "postgresql")).toBeUndefined();
    expect(sqlReviewTokens("SELECT \\N", "mysql")).toBeNull();
  });

  it("does not format engines without a SQL dialect, and pretty-prints JSON", () => {
    expect(
      formatStatementForReview("SET a 1", { language: "plaintext" }),
    ).toBeUndefined();
    expect(
      formatStatementForReview(
        '{ "TableName": "t", "Item": { "n": { "N": "1" } } }',
        { language: "json" },
      ),
    ).toBe(
      '{\n  "TableName": "t",\n  "Item": {\n    "n": {\n      "N": "1"\n    }\n  }\n}',
    );
  });
});

// The same rule for JSON request bodies (DynamoDB): only existing whitespace
// between two tokens may change.
describe("whitespace between JSON tokens in a review layout", () => {
  const json = (statement: string) =>
    formatStatementForReview(statement, { language: "json" });

  it("shows compact JSON as sent", () => {
    expect(json('{"TableName":"T","Key":{"id":{"S":"x"}}}')).toBeUndefined();
    expect(json('[1,{"a":[]},"b"]')).toBeUndefined();
  });

  it("adds no whitespace where there was none, and keeps all there was", () => {
    expect(json('{"TableName": "T", "Key":{"id":{"S":"x"}}}')).toBe(
      '{"TableName": "T",\n  "Key":{"id":{"S":"x"}}}',
    );
    expect(json('{ "a" :1 }')).toBe('{\n  "a" :1\n}');
  });

  it("keeps every token of the original, in order", () => {
    const original = '{ "N": 1.50e+3, "S": "a\\u0022b", "L": [ true , null ] }';
    const formatted = json(original);
    expect(formatted).toBeDefined();
    expect(formatted?.replace(/\s+/g, "")).toBe(original.replace(/\s+/g, ""));
  });
});

const SQL_DIALECTS = [
  "postgresql",
  "mysql",
  "sqlite",
  "transactsql",
  "plsql",
] as const;

// Whether two tokens touch can change what they mean: MySQL reads
// "COUNT (*)" differently from "COUNT(*)" unless IGNORE_SPACE is set, and
// "- -1", "> =" or "x .y" are not "--1", ">=" or "x.y". A layout may change
// how much whitespace separates two tokens, never whether any does.
describe("whitespace between tokens in a review layout", () => {
  it.each(
    SQL_DIALECTS,
  )("shows COUNT (*) and COUNT(*) as written (%s)", (dialect) => {
    expect(
      review(
        "UPDATE t SET n = (SELECT COUNT (*) FROM u) WHERE m = (SELECT COUNT(*) FROM u)",
        dialect,
      ),
    ).toBe(
      // "(SELECT" and "u)" touch in the original, so they touch here too.
      "UPDATE t\nSET\n  n = (SELECT\n      COUNT (*)\n    FROM\n      u)\nWHERE\n  m = (SELECT\n      COUNT(*)\n    FROM\n      u)",
    );
  });

  it.each(
    SQL_DIALECTS,
  )("adds no whitespace where there was none (%s)", (dialect) => {
    expect(review("INSERT INTO t (a,b) VALUES (1,2)", dialect)).toBe(
      "INSERT INTO\n  t (a,b)\nVALUES\n  (1,2)",
    );
    expect(review("DELETE FROM t WHERE a=1 AND b>=2", dialect)).toBe(
      "DELETE FROM t\nWHERE\n  a=1\n  AND b>=2",
    );
  });

  it("keeps separated operators and names separated", () => {
    expect(review("SELECT a - -1, b > = 2, x.y FROM t", "postgresql")).toBe(
      "SELECT\n  a - -1,\n  b > = 2,\n  x.y\nFROM\n  t",
    );
    // sql-formatter writes "x .y" as "x.y": show the original instead.
    expect(review("SELECT x .y FROM t", "postgresql")).toBeUndefined();
    // Without a space after "--" MySQL reads 1--1 as 1 - -1, not a comment.
    const mysql = review("SELECT 1--1 FROM t", "mysql");
    if (mysql !== undefined) expect(mysql).toContain("1--1 FROM t");
  });

  it("rejects any layout that adds or removes the whitespace between two tokens", () => {
    const same = (original: string, formatted: string) =>
      sameSqlReviewTokens(original, formatted, "mysql");
    expect(same("SELECT COUNT (*)", "SELECT COUNT(*)")).toBe(false);
    expect(same("SELECT COUNT(*)", "SELECT COUNT (*)")).toBe(false);
    expect(same("WHERE a=1", "WHERE a = 1")).toBe(false);
    expect(same("SELECT x .y", "SELECT x.y")).toBe(false);
    expect(same("SELECT a - -1", "SELECT a --1")).toBe(false);
    expect(same("SELECT 1 -- c\nFROM t", "SELECT 1 -- c FROM t")).toBe(false);
    expect(same("SELECT  a = 1", "SELECT\n  a =\n\t1")).toBe(true);
    expect(same("SELECT COUNT (*)", "SELECT\n  COUNT\n  (*)")).toBe(true);
  });
});
