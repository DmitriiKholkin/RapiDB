import { DatabaseError } from "pg";
import { describe, expect, it, vi } from "vitest";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import type { BoundedPostgresQuery } from "../../src/extension/dbDrivers/postgresBoundedQuery";
import { reportedQueryErrorOf } from "../../src/extension/dbDrivers/queryErrorOutcome";

// A COMMIT that fails with the database's own error (a deferred constraint
// violated: Oracle ORA-02091, PostgreSQL 23xxx at COMMIT) rolls back the
// transaction it was to commit. Work an earlier COMMIT of the script
// committed stays: the write is "partial". Without one it is "failed".
// Live counterparts: tests/db/{oracle,postgres}/deferredCommitFailure.test.ts.

const WRITE = { ownSession: true, hardCap: 101 } as const;

const oracleDeferred = () =>
  Object.assign(
    new Error(
      "ORA-02091: transaction rolled back\nORA-02291: integrity constraint (QA.FK_CHILD) violated - parent key not found",
    ),
    { code: "ORA-02091", errorNum: 2091 },
  );

/** Oracle: the `failingCommit`-th COMMIT statement (from 1) fails, or
 * RapiDB's closing commit does with `closingCommitFails`. */
function oracleHarness(
  options: { failingCommit?: number; closingCommitFails?: boolean } = {},
) {
  let commits = 0;
  const connection = {
    execute: vi.fn(async (sql: string) => {
      if (sql.startsWith("ALTER SESSION SET NLS_")) return {};
      if (/^\s*COMMIT/i.test(sql) && ++commits === options.failingCommit) {
        throw oracleDeferred();
      }
      if (/^\s*INSERT/i.test(sql)) return { rowsAffected: 1 };
      return {};
    }),
    commit: vi.fn(async () => {
      if (options.closingCommitFails) throw oracleDeferred();
    }),
    rollback: vi.fn(async () => {}),
    close: vi.fn(async (_options?: unknown) => {}),
    break: vi.fn(async () => {}),
  };
  const driver = new OracleDriver({
    id: "oracle-deferred",
    name: "oracle-deferred",
    type: "oracle",
  });
  Reflect.set(driver, "pool", { getConnection: vi.fn(async () => connection) });
  return { driver, connection };
}

describe("Oracle COMMIT that fails with a deferred constraint", () => {
  it("reports partial when RapiDB's closing commit fails after a script COMMIT", async () => {
    const { driver } = oracleHarness({ closingCommitFails: true });
    const result = await driver.query(
      "INSERT INTO t VALUES (1);\nCOMMIT;\nINSERT INTO t VALUES (2)",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(/RapiDB's closing COMMIT/);
    expect(result.writeReport?.summary).toMatch(/Statement 2 \(COMMIT\)/);
    expect(result.writeReport?.summary).toMatch(
      /work after (it|statement 2) was rolled back/i,
    );
    expect(result.serverReportedError).toBe(true);
    expect(String(reportedQueryErrorOf(result))).toMatch(/ORA-02091/);
    // Every statement completed; no statement of the script failed.
    expect(result.failedStatement).toBeUndefined();
    expect(result.affectedRows).toBeUndefined();
  });

  it("reports partial when a later COMMIT of the script fails", async () => {
    const { driver } = oracleHarness({ failingCommit: 2 });
    const result = await driver.query(
      "INSERT INTO t VALUES (1);\nCOMMIT;\nINSERT INTO t VALUES (2);\nCOMMIT",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.failedStatement).toEqual({ number: 4, of: 4 });
    expect(result.writeReport?.summary).toMatch(
      /statement 4 \(COMMIT\) failed/,
    );
    expect(result.writeReport?.summary).toMatch(/Statement 2 \(COMMIT\)/);
    expect(result.writeReport?.summary).toMatch(
      /work after (it|statement 2) was rolled back/i,
    );
    expect(result.serverReportedError).toBe(true);
    expect(result.affectedRows).toBeUndefined();
  });

  // Nothing committed before: Oracle rolled the transaction back at COMMIT.
  it("still reports failed when RapiDB's closing commit fails with nothing committed before", async () => {
    const { driver } = oracleHarness({ closingCommitFails: true });
    const result = await driver.query(
      "INSERT INTO t VALUES (2);\nINSERT INTO t VALUES (3)",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).toMatch(/RapiDB's closing COMMIT/);
    expect(result.failedStatement).toBeUndefined();
    expect(result.serverReportedError).toBe(true);
  });

  it("still reports failed when the only COMMIT of the script fails", async () => {
    const { driver } = oracleHarness({ failingCommit: 1 });
    const result = await driver.query(
      "INSERT INTO t VALUES (2);\nCOMMIT",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("failed");
    expect(result.failedStatement).toEqual({ number: 2, of: 2 });
  });

  // A block may have committed work of its own.
  it("reports unknown, not failed, when a PL/SQL block ran before the failed closing commit", async () => {
    const { driver } = oracleHarness({ closingCommitFails: true });
    const result = await driver.query(
      "BEGIN NULL; END;\n/\nINSERT INTO t VALUES (2)",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("unknown");
  });
});

type WireQuery = BoundedPostgresQuery & {
  handleCommandComplete(message: { text: string }, connection: object): void;
  handleError(error: Error, connection: object): void;
  handleReadyForQuery(connection: object): void;
};

const pgDeferred = () =>
  Object.assign(
    new DatabaseError(
      'insert or update on table "child" violates foreign key constraint "fk_child"',
      0,
      "error",
    ),
    { code: "23503", severity: "ERROR" },
  );

/** PostgreSQL: the server reports `tags`, then the deferred error, then
 * ReadyForQuery, as it does for a failed COMMIT. */
function postgresHarness(tags: readonly string[]) {
  const client = {
    query: vi.fn((query: WireQuery | string) => {
      if (typeof query === "string") return Promise.resolve({ rows: [] });
      queueMicrotask(() => {
        for (const tag of tags) query.handleCommandComplete({ text: tag }, {});
        query.handleError(pgDeferred(), {});
        query.handleReadyForQuery({});
      });
      return query;
    }),
    release: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
    getTransactionStatus: () => "I",
  };
  const driver = new PostgresDriver({
    id: "pg-deferred",
    name: "PG",
    type: "pg",
    host: "localhost",
  });
  Reflect.set(driver, "pool", {
    connect: vi.fn(async () => client),
    totalCount: 0,
    idleCount: 1,
    waitingCount: 0,
  });
  return driver;
}

describe("PostgreSQL COMMIT that fails with a deferred constraint", () => {
  it("reports partial when a later COMMIT of the script fails", async () => {
    const driver = postgresHarness([
      "BEGIN",
      "INSERT 0 1",
      "COMMIT",
      "BEGIN",
      "INSERT 0 1",
    ]);
    const result = await driver.query(
      "BEGIN; INSERT INTO c VALUES (1); COMMIT; BEGIN; INSERT INTO c VALUES (2); COMMIT",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.failedStatement).toEqual({ number: 6, of: 6 });
    expect(result.writeReport?.summary).toMatch(/COMMIT/);
    expect(result.writeReport?.summary).toMatch(/rolled back/);
    expect(result.serverReportedError).toBe(true);
    expect(result.batchRolledBack).toBeUndefined();
  });

  // Statements after a COMMIT in one query string run in a transaction of
  // their own, which PostgreSQL commits at the end of the string: before
  // the last statement's CommandComplete, so the error is that statement's.
  it("reports partial when the end of the query string fails to commit", async () => {
    const driver = postgresHarness(["BEGIN", "INSERT 0 1", "COMMIT"]);
    const result = await driver.query(
      "BEGIN; INSERT INTO c VALUES (1); COMMIT; INSERT INTO c VALUES (2)",
      undefined,
      WRITE,
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.failedStatement).toEqual({ number: 4, of: 4 });
    expect(result.writeReport?.summary).toMatch(
      /The work after the last COMMIT was rolled back/,
    );
    expect(result.serverReportedError).toBe(true);
  });

  it("still reports failed when the only COMMIT fails", async () => {
    const driver = postgresHarness(["BEGIN", "INSERT 0 1"]);
    const outcome = await driver
      .query("BEGIN; INSERT INTO c VALUES (2); COMMIT", undefined, WRITE)
      .then(
        (result) => ({ result, error: undefined }),
        (error: unknown) => ({ result: undefined, error }),
      );
    if (outcome.result) {
      expect(outcome.result.writeReport?.status).toBe("failed");
    } else {
      expect(String(outcome.error)).toMatch(/foreign key/);
    }
  });
});
