import { DatabaseError } from "pg";
import { describe, expect, it, vi } from "vitest";
import {
  PostgresDriver,
  postgresScriptStatements,
} from "../../src/extension/dbDrivers/postgres";
import { BoundedPostgresQuery } from "../../src/extension/dbDrivers/postgresBoundedQuery";

// The test server runs with max_prepared_transactions = 0, which refuses
// PREPARE TRANSACTION: these drive the command tags PostgreSQL reports.
type WireQuery = BoundedPostgresQuery & {
  handleCommandComplete(message: { text: string }, connection: object): void;
  handleReadyForQuery(connection: object): void;
  handleError(error: Error, connection: object): void;
};

function runScript(sql: string, tags: readonly string[]): BoundedPostgresQuery {
  const query = new BoundedPostgresQuery(sql, [], 10, () => {}) as WireQuery;
  query.scriptStatements = postgresScriptStatements(sql);
  for (const tag of tags) query.handleCommandComplete({ text: tag }, {});
  return query;
}

const serverError = () =>
  Object.assign(new DatabaseError("division by zero", 16, "error"), {
    code: "22012",
    severity: "ERROR",
  });

function driverFailingAfter(tags: readonly string[]) {
  const client = {
    query: vi.fn((query: WireQuery | string) => {
      if (typeof query === "string") return Promise.resolve({ rows: [] });
      queueMicrotask(() => {
        for (const tag of tags) query.handleCommandComplete({ text: tag }, {});
        query.handleError(serverError(), {});
        query.handleReadyForQuery({});
      });
      return query;
    }),
    release: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
  };
  const driver = new PostgresDriver({
    id: "pg-prepared",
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

describe("PostgreSQL prepared transactions in a script", () => {
  it("reads the transaction each statement names", () => {
    expect(
      postgresScriptStatements(
        "PREPARE TRANSACTION 'it''s'; COMMIT PREPARED 'a'; ROLLBACK PREPARED E'b'; prepare transaction 'c'",
      ).statements?.map((statement) => statement.prepared),
    ).toEqual([
      { action: "prepare", gid: "it's" },
      { action: "commit", gid: "a" },
      { action: "rollback" },
      { action: "prepare", gid: "c" },
    ]);
  });

  it("keeps a prepared transaction with its work, neither committed nor undone", () => {
    const query = runScript(
      "BEGIN; INSERT INTO t VALUES (1); PREPARE TRANSACTION 'x'; SELECT 1/0",
      ["BEGIN", "INSERT 0 1", "PREPARE TRANSACTION"],
    );
    expect(query.committedWork).toBe(false);
    expect([...query.preparedTransactions]).toEqual([
      ["x", { work: true, unclear: false }],
    ]);
  });

  it("counts the work COMMIT PREPARED committed of a transaction the script prepared", () => {
    const query = runScript(
      "BEGIN; INSERT INTO t VALUES (1); PREPARE TRANSACTION 'x'; COMMIT PREPARED 'x'; SELECT 1/0",
      ["BEGIN", "INSERT 0 1", "PREPARE TRANSACTION", "COMMIT PREPARED"],
    );
    expect(query.committedWork).toBe(true);
    expect(query.preparedTransactions.size).toBe(0);
  });

  it("settles a prepared transaction ROLLBACK PREPARED undid", () => {
    const query = runScript(
      "BEGIN; INSERT INTO t VALUES (1); PREPARE TRANSACTION 'x'; ROLLBACK PREPARED 'x'; SELECT 1/0",
      ["BEGIN", "INSERT 0 1", "PREPARE TRANSACTION", "ROLLBACK PREPARED"],
    );
    expect(query.committedWork).toBe(false);
    expect(query.committedWorkUnclear).toBe(false);
    expect(query.preparedTransactions.size).toBe(0);
  });

  it("counts COMMIT PREPARED of a transaction prepared elsewhere as possible work", () => {
    const query = runScript("COMMIT PREPARED 'other'; SELECT 1/0", [
      "COMMIT PREPARED",
    ]);
    expect(query.committedWork).toBe(false);
    expect(query.committedWorkUnclear).toBe(true);
  });

  it("does not settle a prepared transaction with a COMMIT PREPARED of another", () => {
    const query = runScript(
      "BEGIN; INSERT INTO t VALUES (1); PREPARE TRANSACTION 'x'; COMMIT PREPARED 'y'",
      ["BEGIN", "INSERT 0 1", "PREPARE TRANSACTION", "COMMIT PREPARED"],
    );
    expect(query.committedWork).toBe(false);
    expect(query.committedWorkUnclear).toBe(true);
    expect([...query.preparedTransactions.keys()]).toEqual(["x"]);
  });

  it("reports unknown, naming the transaction left prepared, when a later statement fails", async () => {
    const driver = driverFailingAfter([
      "BEGIN",
      "INSERT 0 1",
      "PREPARE TRANSACTION",
    ]);
    const result = await driver.query(
      "BEGIN; INSERT INTO t VALUES (1); PREPARE TRANSACTION 'x'; SELECT 1/0",
      undefined,
      { ownSession: true, hardCap: 10 },
    );
    expect(result.error).toMatch(/division by zero/);
    expect(result.writeReport?.status).toBe("unknown");
    expect(result.writeReport?.summary).toMatch(
      /prepared transaction 'x'.*COMMIT PREPARED or ROLLBACK PREPARED/,
    );
    expect(result.writeReport?.summary).not.toMatch(/rolled back\. PostgreSQL/);
  });

  it("reports partial with the note when work was also committed", async () => {
    const driver = driverFailingAfter([
      "INSERT 0 1",
      "COMMIT",
      "BEGIN",
      "INSERT 0 1",
      "PREPARE TRANSACTION",
    ]);
    const result = await driver.query(
      "INSERT INTO t VALUES (1); COMMIT; BEGIN; INSERT INTO t VALUES (2); PREPARE TRANSACTION 'x'; SELECT 1/0",
      undefined,
      { ownSession: true, hardCap: 10 },
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(/prepared transaction 'x'/);
    expect(result.writeReport?.summary).not.toMatch(
      /work after the last COMMIT was rolled back/,
    );
  });

  it("reports partial when COMMIT PREPARED committed the script's prepared work", async () => {
    const driver = driverFailingAfter([
      "BEGIN",
      "INSERT 0 1",
      "PREPARE TRANSACTION",
      "COMMIT PREPARED",
    ]);
    const result = await driver.query(
      "BEGIN; INSERT INTO t VALUES (1); PREPARE TRANSACTION 'x'; COMMIT PREPARED 'x'; SELECT 1/0",
      undefined,
      { ownSession: true, hardCap: 10 },
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).not.toMatch(/left prepared/);
  });
});

describe("PostgreSQL DDL with IF [NOT] EXISTS", () => {
  it("tells single from multi-target conditional DDL", () => {
    expect(
      postgresScriptStatements(
        "CREATE TABLE IF NOT EXISTS t (a int, b int); DROP TABLE IF EXISTS a, b; ALTER TABLE IF EXISTS t ADD COLUMN IF NOT EXISTS c int; CREATE TABLE t (\"if\" int); DROP INDEX IF EXISTS i; SELECT 'if exists'",
      ).statements?.map((statement) => statement.conditional),
    ).toEqual(["single", "multi", "multi", undefined, "single", undefined]);
  });

  it.each([
    ["a skip NOTICE", [true], false, false],
    ["no NOTICE", [false], true, false],
  ] as const)("reads a single conditional statement with %s", (_name, skips, work, unclear) => {
    const query = new BoundedPostgresQuery("", [], 10, () => {}) as WireQuery;
    query.scriptStatements = postgresScriptStatements(
      "BEGIN; CREATE TABLE IF NOT EXISTS t (a int); COMMIT",
    );
    query.noticesShowSkips = true;
    query.handleCommandComplete({ text: "BEGIN" }, {});
    if (skips[0])
      query.handleNotice({
        severity: "NOTICE",
        message: 'relation "t" already exists, skipping',
      });
    query.handleCommandComplete({ text: "CREATE TABLE" }, {});
    query.handleCommandComplete({ text: "COMMIT" }, {});
    expect(query.committedWork).toBe(work);
    expect(query.committedWorkUnclear).toBe(unclear);
  });

  it.each([
    [
      "raised by code the statement ran",
      {
        message: 'relation "t" already exists, skipping',
        where: "PL/pgSQL function et() line 1 at RAISE",
      },
    ],
    ["not a skip notice", { message: "cache refreshed, skipping" }],
  ])("does not read a NOTICE %s as the statement's skip", (_name, notice) => {
    const query = new BoundedPostgresQuery("", [], 10, () => {}) as WireQuery;
    query.scriptStatements = postgresScriptStatements(
      "BEGIN; CREATE TABLE IF NOT EXISTS t (a int); COMMIT",
    );
    query.noticesShowSkips = true;
    query.handleCommandComplete({ text: "BEGIN" }, {});
    query.handleNotice({ severity: "NOTICE", ...notice });
    query.handleCommandComplete({ text: "CREATE TABLE" }, {});
    query.handleCommandComplete({ text: "COMMIT" }, {});
    expect(query.committedWork).toBe(true);
  });

  it("counts conditional DDL as possible work where notices are not read", () => {
    const query = new BoundedPostgresQuery("", [], 10, () => {}) as WireQuery;
    query.scriptStatements = postgresScriptStatements(
      "BEGIN; DROP TABLE IF EXISTS t; COMMIT",
    );
    for (const tag of ["BEGIN", "DROP TABLE", "COMMIT"])
      query.handleCommandComplete({ text: tag }, {});
    expect(query.committedWork).toBe(false);
    expect(query.committedWorkUnclear).toBe(true);
  });

  it("does not read notices where the script can change them", () => {
    expect(
      postgresScriptStatements(
        "SET client_min_messages = warning; DROP TABLE IF EXISTS t",
      ).noticeSettingsFixed,
    ).toBe(false);
    expect(
      postgresScriptStatements("RESET ALL; DROP TABLE IF EXISTS t")
        .noticeSettingsFixed,
    ).toBe(false);
    expect(
      postgresScriptStatements("DROP TABLE IF EXISTS t").noticeSettingsFixed,
    ).toBe(true);
  });
});
