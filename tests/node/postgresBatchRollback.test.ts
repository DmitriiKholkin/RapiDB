import { DatabaseError } from "pg";
import { describe, expect, it } from "vitest";
import { wasPostgresBatchRolledBack } from "../../src/extension/dbDrivers/postgres";
import { isServerReportedQueryError } from "../../src/extension/dbDrivers/queryErrorOutcome";

const serverError = Object.assign(
  new DatabaseError("duplicate key", 13, "error"),
  { code: "23505", severity: "ERROR" },
);

describe("wasPostgresBatchRolledBack", () => {
  it.each([
    "INSERT INTO t VALUES (1)",
    "INSERT INTO t VALUES (1) RETURNING id; INSERT INTO t VALUES (1)",
    "UPDATE t SET v = 1; DELETE FROM t; MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE",
    "WITH d AS (DELETE FROM t RETURNING id) SELECT * FROM d; VALUES (1); TABLE t",
    "CREATE TABLE t2 (id int); CREATE UNIQUE INDEX t2_i ON t2 (id); ALTER TABLE t2 ADD c int",
    "DROP TABLE t2; COMMENT ON TABLE t IS 'x'; GRANT SELECT ON t TO r; REVOKE SELECT ON t FROM r",
    "SET search_path = app; RESET search_path; TRUNCATE t",
    "INSERT INTO t (system, database) VALUES (1, 2); SELECT 1",
    'CREATE TABLE t2 (system int, concurrently int); CREATE INDEX idx ON t2 (concurrently); ALTER TABLE t2 ADD COLUMN "database" int',
    "ALTER TABLE t2 ADD COLUMN system int",
    "INSERT INTO t VALUES (1); BEGIN; INSERT INTO t VALUES (1)",
    "START TRANSACTION; INSERT INTO t VALUES (1)",
  ])("claims a rollback for %s", (sql) => {
    expect(wasPostgresBatchRolledBack(sql, serverError)).toBe(true);
  });

  it.each([
    "CALL proc()",
    "DO $$ BEGIN INSERT INTO t VALUES (1); COMMIT; END $$",
    "CREATE UNIQUE INDEX CONCURRENTLY t_i ON t (k)",
    "DROP INDEX CONCURRENTLY t_i",
    "ALTER TABLE p DETACH PARTITION c CONCURRENTLY",
    'ALTER TABLE IF EXISTS "a"."p" DETACH PARTITION "a"."c" CONCURRENTLY',
    "CREATE DATABASE d",
    "DROP DATABASE d",
    "ALTER DATABASE d SET TABLESPACE s",
    "CREATE TABLESPACE s LOCATION '/x'",
    "ALTER SYSTEM SET work_mem = '1MB'",
    "CREATE SUBSCRIPTION s CONNECTION 'x' PUBLICATION p",
    "INSERT INTO t VALUES (1); COMMIT; INSERT INTO t VALUES (1)",
    "INSERT INTO t VALUES (1); END; INSERT INTO t VALUES (1)",
    "BEGIN; INSERT INTO t VALUES (1); COMMIT; INSERT INTO t VALUES (1)",
    "BEGIN; CALL proc()",
    "BEGIN; INSERT INTO t VALUES (1); ABORT; INSERT INTO t VALUES (1)",
    "SAVEPOINT s; INSERT INTO t VALUES (1)",
    "PREPARE TRANSACTION 'x'",
    "INSERT INTO t VALUES (1); ROLLBACK; INSERT INTO t VALUES (1)",
    "VACUUM t",
    "CLUSTER t",
    "REINDEX TABLE t",
    "CHECKPOINT",
    "COPY t FROM STDIN",
    "LOCK TABLE t",
    "LISTEN c",
    "NOTIFY c",
    "REFRESH MATERIALIZED VIEW m",
    "SELECT 1; CALL proc()",
    "SELECT 1; DO $$ BEGIN COMMIT; END $$",
    "SELECT 1",
    "SELECT 'unterminated",
  ])("does not claim a rollback for %s", (sql) => {
    expect(wasPostgresBatchRolledBack(sql, serverError)).toBe(false);
  });

  it("does not claim a rollback for an error the server did not report", () => {
    expect(
      wasPostgresBatchRolledBack(
        "INSERT INTO t VALUES (1)",
        new Error("Query read timeout"),
      ),
    ).toBe(false);
  });

  it.each([
    ["57P01", "FATAL", "terminating connection due to administrator command"],
    [
      "57P02",
      "FATAL",
      "terminating connection due to crash of another server process",
    ],
    ["08006", "FATAL", "connection failure"],
    ["08P01", "FATAL", "protocol violation"],
    ["57014", "ERROR", "canceling statement due to statement timeout"],
  ])("does not claim a rollback after %s, which leaves the outcome open", (code, severity, message) => {
    const error = Object.assign(new DatabaseError(message, 13, "error"), {
      code,
      severity,
    });
    expect(
      wasPostgresBatchRolledBack(
        "INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)",
        error,
      ),
    ).toBe(false);
  });

  it.each([
    ["58P01", "ERROR", true],
    ["58P02", "ERROR", true],
    ["58P01", "PANIC", false],
    ["58030", "ERROR", false],
  ])("treats %s with severity %s as an answered statement: %s", (code, severity, known) => {
    const error = Object.assign(
      new DatabaseError('could not open file "/missing.csv"', 34, "error"),
      { code, severity },
    );
    expect(isServerReportedQueryError(error)).toBe(known);
  });
});
