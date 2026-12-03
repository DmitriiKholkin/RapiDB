import { describe, expect, it } from "vitest";
import { postgresScriptStatements } from "../../src/extension/dbDrivers/postgres";
import { BoundedPostgresQuery } from "../../src/extension/dbDrivers/postgresBoundedQuery";

type WireQuery = BoundedPostgresQuery & {
  handleRowDescription(message: unknown): void;
  handleDataRow(message: { fields: string[] }): void;
  handleCommandComplete(message: { text: string }, connection: object): void;
};

const field = {
  name: "value",
  tableID: 0,
  columnID: 0,
  dataTypeID: 23,
  dataTypeSize: 4,
  dataTypeModifier: -1,
  format: "text",
};

type Step = string | { readonly rows: readonly string[] };

function run(
  steps: ReadonlyArray<Step>,
): Pick<BoundedPostgresQuery, "committedWork" | "transactionSettled"> {
  return runScript(undefined, steps);
}

// As the driver runs it: with the statements read from the script's text.
function runScript(
  sql: string | undefined,
  steps: ReadonlyArray<Step>,
): BoundedPostgresQuery {
  const query = new BoundedPostgresQuery(
    sql ?? "",
    [],
    10,
    () => {},
  ) as WireQuery;
  if (sql !== undefined) query.scriptStatements = postgresScriptStatements(sql);
  for (const step of steps) {
    if (typeof step === "string") {
      query.handleCommandComplete({ text: step }, {});
    } else {
      query.handleRowDescription({ fields: [field] });
      for (const value of step.rows) query.handleDataRow({ fields: [value] });
    }
  }
  return query;
}

describe("BoundedPostgresQuery committed work", () => {
  // CREATE TABLE … AS, SELECT … INTO and CREATE MATERIALIZED VIEW report
  // a SELECT tag but return no rows.
  it.each([
    ["CREATE TABLE AS", ["BEGIN", "SELECT 1", "COMMIT"]],
    ["CREATE TABLE AS without rows", ["BEGIN", "SELECT 0", "COMMIT"]],
    [
      "REFRESH MATERIALIZED VIEW",
      ["BEGIN", "REFRESH MATERIALIZED VIEW", "COMMIT"],
    ],
    ["SECURITY LABEL", ["BEGIN", "SECURITY LABEL", "COMMIT"]],
    ["IMPORT FOREIGN SCHEMA", ["BEGIN", "IMPORT FOREIGN SCHEMA", "COMMIT"]],
    ["REASSIGN OWNED", ["BEGIN", "REASSIGN OWNED", "COMMIT"]],
    ["INSERT", ["BEGIN", "INSERT 0 1", "COMMIT"]],
    ["CREATE TABLE", ["BEGIN", "CREATE TABLE", "COMMIT"]],
  ])("counts %s committed by COMMIT", (_name, tags) => {
    expect(run(tags)).toMatchObject({
      committedWork: true,
      transactionSettled: true,
    });
  });

  it.each([
    [
      "a SELECT that returned rows",
      ["BEGIN", { rows: ["1"] }, "SELECT 1", "COMMIT"],
    ],
    [
      "a SELECT that returned no rows",
      ["BEGIN", { rows: [] }, "SELECT 0", "COMMIT"],
    ],
    ["an INSERT of no rows", ["BEGIN", "INSERT 0 0", "COMMIT"]],
    ["work rolled back", ["BEGIN", "SELECT 1", "ROLLBACK", "BEGIN", "COMMIT"]],
  ] as const)("does not count %s", (_name, steps) => {
    expect(run(steps).committedWork).toBe(false);
  });

  it.each([
    ["DO", "BEGIN; DO $$BEGIN NULL; END$$; COMMIT", ["BEGIN", "DO", "COMMIT"]],
    ["CALL", "BEGIN; CALL p(); COMMIT", ["BEGIN", "CALL", "COMMIT"]],
    [
      "a data-modifying WITH under a SELECT",
      "BEGIN; WITH x AS (DELETE FROM t RETURNING id) SELECT id FROM x; COMMIT",
      ["BEGIN", { rows: ["1"] }, "SELECT 1", "COMMIT"],
    ],
    [
      "EXPLAIN ANALYZE of an UPDATE",
      "BEGIN; EXPLAIN (ANALYZE) UPDATE t SET id = id; COMMIT",
      ["BEGIN", { rows: ["plan"] }, "EXPLAIN", "COMMIT"],
    ],
  ] as const)("counts work of %s as possible, not confirmed", (_name, sql, steps) => {
    const query = runScript(sql, steps);
    expect(query.committedWork).toBe(false);
    expect(query.committedWorkUnclear).toBe(true);
  });

  it.each([
    [
      "a plain SELECT before a later data-modifying WITH",
      "BEGIN; SELECT id FROM t; COMMIT; WITH x AS (INSERT INTO t VALUES (1) RETURNING id) SELECT id FROM x",
      ["BEGIN", { rows: ["1"] }, "SELECT 1", "COMMIT"],
    ],
    [
      "EXPLAIN without ANALYZE",
      "BEGIN; EXPLAIN INSERT INTO t VALUES (1); COMMIT",
      ["BEGIN", { rows: ["plan"] }, "EXPLAIN", "COMMIT"],
    ],
    [
      "a WITH that only reads",
      "BEGIN; WITH x AS (SELECT 1) SELECT * FROM x; COMMIT",
      ["BEGIN", { rows: ["1"] }, "SELECT 1", "COMMIT"],
    ],
  ] as const)("does not count %s as possible work", (_name, sql, steps) => {
    const query = runScript(sql, steps);
    expect(query.committedWork).toBe(false);
    expect(query.committedWorkUnclear).toBe(false);
  });

  it("counts every SELECT as possible work where the statements cannot be matched", () => {
    const query = runScript(
      "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; BEGIN; SELECT 1; COMMIT; WITH x AS (DELETE FROM t RETURNING id) SELECT id FROM x",
      ["CREATE FUNCTION", "BEGIN", { rows: ["1"] }, "SELECT 1", "COMMIT"],
    );
    expect(query.committedWorkUnclear).toBe(true);
  });

  it("marks the statements that commit work of their own as they run", () => {
    expect(
      postgresScriptStatements(
        "call p(); DO $$BEGIN NULL; END$$; SELECT 'call'; \"call\"; CREATE UNIQUE INDEX CONCURRENTLY i ON t (a); REINDEX (CONCURRENTLY) TABLE t; REINDEX INDEX CONCURRENTLY i; DROP INDEX CONCURRENTLY IF EXISTS i; ALTER TABLE p DETACH PARTITION c CONCURRENTLY; REFRESH MATERIALIZED VIEW CONCURRENTLY v; CREATE INDEX i ON t (a)",
      ).statements?.map((statement) => statement.commitsInside),
    ).toEqual([
      "call-or-do",
      "call-or-do",
      undefined,
      undefined,
      "create-index",
      "reindex",
      "reindex",
      "drop-index",
      "detach-partition",
      undefined,
      undefined,
    ]);
    expect(postgresScriptStatements("SELECT 1").commitsInside).toBe(false);
    // Unsplittable: any statement can be one.
    expect(
      postgresScriptStatements(
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; CALL p()",
      ),
    ).toEqual({
      hiddenWrite: false,
      commitsInside: true,
      conditionalDdl: false,
      noticeSettingsFixed: false,
    });
  });

  // They process tables one transaction at a time.
  it("marks VACUUM, ANALYZE, CLUSTER and REINDEX as maintenance", () => {
    expect(
      postgresScriptStatements(
        "VACUUM; vacuum (analyze) a, b; ANALYZE a; ANALYSE; CLUSTER; REINDEX SCHEMA s; REINDEX TABLE t; SELECT 'vacuum'",
      ).statements?.map((statement) => statement.commitsInside),
    ).toEqual([
      "maintenance",
      "maintenance",
      "maintenance",
      "maintenance",
      "maintenance",
      "maintenance",
      "maintenance",
      undefined,
    ]);
  });

  it("does not carry a result set over to a later statement without one", () => {
    expect(
      run(["BEGIN", { rows: ["1"] }, "SELECT 1", "SELECT 1", "COMMIT"])
        .committedWork,
    ).toBe(true);
  });
});
