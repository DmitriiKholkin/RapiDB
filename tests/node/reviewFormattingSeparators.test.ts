import { describe, expect, it } from "vitest";
import { parseMssqlBatches } from "../../src/extension/dbDrivers/mssql";
import { splitOracleStatements } from "../../src/extension/dbDrivers/oracle";
import { splitMySQLScript } from "../../src/extension/utils/mysqlScriptSplit";
import { formatStatementForReview } from "../../src/webview/utils/reviewFormatting";

// The review layout must split into the same batches, with the same repeat
// counts, as the text Run Once sends.
const review = (statement: string, sqlDialect: string) =>
  formatStatementForReview(statement, {
    sqlDialect: sqlDialect as never,
    language: "sql",
  });

const splits: Record<string, (sql: string) => unknown[]> = {
  transactsql: (sql) =>
    parseMssqlBatches(sql).map((batch) => batch.repeatCount),
  plsql: (sql) => splitOracleStatements(sql).map(() => 1),
  mysql: (sql) => splitMySQLScript(sql).map(() => 1),
};

describe("batch separators in a review layout", () => {
  it.each([
    "UPDATE t SET x=1;\nGO 2 /* note */\nPRINT 'two';",
    "UPDATE t SET x=1;\nGO /* note */\nPRINT 'two';",
    "UPDATE t SET x=1;\nGO 2 /* a */ /* b */ -- c\nPRINT 'two';",
    "UPDATE t SET x=1;\nGO 3\r\nPRINT 'two';",
    "UPDATE t SET x=1;\n  go\t2\t-- note\nPRINT 'two';",
  ])("keeps a SQL Server script with a GO line as sent: %j", (statement) => {
    expect(parseMssqlBatches(statement).length).toBe(2);
    expect(review(statement, "transactsql")).toBeUndefined();
  });

  it.each([
    ["plsql", "BEGIN NULL; END;\n/\r\nINSERT INTO t VALUES (1)"],
    ["plsql", "BEGIN NULL; END;\n  /  \nINSERT INTO t VALUES (1)"],
    ["mysql", "DELIMITER // -- note\nCREATE PROCEDURE p() BEGIN END//"],
    ["mysql", "SELECT 1;\n\tdelimiter $$\nSELECT 2$$"],
  ])("keeps a %s script with a separator line as sent: %j", (dialect, statement) => {
    expect(review(statement, dialect)).toBeUndefined();
  });

  it.each([
    ["transactsql", "UPDATE t SET x = 1 WHERE id = 2; SELECT a, b FROM t"],
    ["transactsql", "SELECT 1 /* GO 2 */; UPDATE t SET go = 1"],
    ["transactsql", "SELECT 10 / 2 AS go; PRINT 'GO 2'"],
    ["plsql", "UPDATE t SET x = 10 / 2 WHERE id = 1; SELECT a FROM t"],
    ["plsql", "BEGIN UPDATE t SET x = 1 / 2; END;"],
    ["mysql", "UPDATE t SET x = 1 WHERE id = 2; SELECT delimiter FROM t"],
    ["mysql", "SELECT 1; SELECT `delimiter` FROM t"],
  ])("a %s layout splits like the original: %j", (dialect, statement) => {
    const formatted = review(statement, dialect);
    if (formatted !== undefined) {
      expect(splits[dialect](formatted)).toEqual(splits[dialect](statement));
    }
  });
});
