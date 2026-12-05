import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { PostgresDriver } from "../../../src/extension/dbDrivers/postgres";
import { openTransactionRollbackOf } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import type { QueryResult } from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";

// What an MCP write reports PostgreSQL committed when a script fails, checked
// against what the table holds afterwards. A returned result with an error is
// reported as "partial"; a thrown database error as "failed".
describe("PostgreSQL write outcome after a failing script (live)", () => {
  let driver: PostgresDriver;
  let external: PostgresDriver;
  const table = `qa_wr_${randomUUID().replaceAll("-", "").slice(0, 16)}`;

  const sql = async (text: string) => {
    const result = await external.query(text.replaceAll("<t>", table));
    expect(result.error).toBeUndefined();
    return result;
  };
  const write = (text: string) =>
    driver.query(text.replaceAll("<t>", table), undefined, {
      ownSession: true,
      hardCap: 101,
    });
  const outcome = async (
    text: string,
  ): Promise<{ result?: QueryResult; error?: unknown }> => {
    try {
      return { result: await write(text) };
    } catch (error) {
      return { error };
    }
  };
  const ids = async () =>
    (await sql("SELECT id FROM <t> WHERE id > 1 ORDER BY id")).rows.map((row) =>
      Number(Object.values(row)[0]),
    );
  async function reset() {
    await sql("DELETE FROM <t>");
    await sql("INSERT INTO <t> (id) VALUES (1)");
  }

  beforeAll(async () => {
    const config = await resolveConnectionSeed("postgres");
    driver = new PostgresDriver(config);
    external = new PostgresDriver(config);
    await driver.connect();
    await external.connect();
    await sql("CREATE TABLE <t> (id integer PRIMARY KEY)");
    // A procedure that commits its insert and then raises, and one that
    // raises at once.
    await sql(
      "CREATE PROCEDURE <t>_commit_raise(v integer) LANGUAGE plpgsql AS $$BEGIN INSERT INTO <t> (id) VALUES (v); COMMIT; RAISE EXCEPTION 'boom after commit'; END$$",
    );
    await sql(
      "CREATE PROCEDURE <t>_raise() LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'boom at once'; END$$",
    );
  });

  afterAll(async () => {
    try {
      await sql("DROP PROCEDURE <t>_commit_raise(integer)");
      await sql("DROP PROCEDURE <t>_raise()");
      await sql("DROP TABLE <t>");
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  it.each([
    ["INSERT INTO <t> VALUES (1); SELECT 2", 1, 2, [], "implicit batch"],
    [
      "INSERT INTO <t> VALUES (2); INSERT INTO <t> VALUES (1)",
      2,
      2,
      [],
      "implicit batch",
    ],
    [
      "BEGIN; INSERT INTO <t> VALUES (2); INSERT INTO <t> VALUES (1); COMMIT",
      3,
      4,
      [],
      "open transaction",
    ],
    [
      "BEGIN; INSERT INTO <t> VALUES (2); COMMIT; SELECT 1; INSERT INTO <t> VALUES (1)",
      5,
      5,
      [2],
      "committed earlier work",
    ],
  ] as const)("reports editor failure in %s", async (text, number, of, kept, note) => {
    await reset();
    const result = await driver.query(
      text.replaceAll("<t>", table),
      undefined,
      {
        hardCap: 101,
        retainScriptFailure: true,
      },
    );
    expect(result).toMatchObject({
      failedStatement: { number, of },
      serverReportedError: true,
    });
    expect(`${result.error} ${result.writeReport?.summary ?? ""}`).toContain(
      note,
    );
    expect(await ids()).toEqual(kept);
  });

  it("keeps work done before a savepoint that a ROLLBACK TO left and COMMIT committed", async () => {
    await reset();
    const { result } = await outcome(
      "BEGIN; INSERT INTO <t> (id) VALUES (102); SAVEPOINT W2O_S; INSERT INTO <t> (id) VALUES (103); ROLLBACK TO SAVEPOINT W2O_S; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([102]);
    expect(result?.error).toMatch(/duplicate key/);
    expect(result?.serverReportedError).toBe(true);
    expect(result?.writeReport?.status).toBe("partial");
  });

  // A script that returned rows before its error comes back as a result: its
  // report, not the result sets, says what took effect.
  it("reports failed when rows came back from work the error rolled back after a COMMIT", async () => {
    await reset();
    const { result } = await outcome(
      "COMMIT; INSERT INTO <t> (id) VALUES (70); SELECT id FROM <t>; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result?.resultSets).toHaveLength(1);
    expect(result?.batchRolledBack).not.toBe(true);
    expect(result?.writeReport?.status).toBe("failed");
  });

  it("reports partial when rows came back after work a COMMIT committed", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (71); COMMIT; SELECT 1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([71]);
    expect(result?.writeReport?.status).toBe("partial");
  });

  it("goes back to the savepoint ROLLBACK TO names, not the latest", async () => {
    await reset();
    const { result } = await outcome(
      'BEGIN; SAVEPOINT a; INSERT INTO <t> (id) VALUES (40); SAVEPOINT "B"; INSERT INTO <t> (id) VALUES (41); ROLLBACK TRANSACTION TO "B"; COMMIT; INSERT INTO <t> (id) VALUES (1);',
    );
    expect(await ids()).toEqual([40]);
    expect(result?.error).toMatch(/duplicate key/);
  });

  it("reports nothing committed when ROLLBACK TO undid all the transaction's work", async () => {
    await reset();
    const { result, error } = await outcome(
      'BEGIN; SAVEPOINT "A"; INSERT INTO <t> (id) VALUES (30); SAVEPOINT b; INSERT INTO <t> (id) VALUES (31); RELEASE SAVEPOINT b; ROLLBACK TO "A"; COMMIT; INSERT INTO <t> (id) VALUES (1);',
    );
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/duplicate key/);
  });

  it("reports nothing committed after a full ROLLBACK", async () => {
    await reset();
    const { result, error } = await outcome(
      "BEGIN; INSERT INTO <t> (id) VALUES (20); SAVEPOINT s; ROLLBACK; BEGIN; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/duplicate key/);
  });

  it("reports an unknown outcome when it cannot follow the savepoint a ROLLBACK went back to", async () => {
    await reset();
    // PostgreSQL cuts names to 63 bytes; RapiDB does not follow that.
    const long = `s${"x".repeat(70)}`;
    const { result } = await outcome(
      `BEGIN; INSERT INTO <t> (id) VALUES (60); SAVEPOINT ${long}; INSERT INTO <t> (id) VALUES (61); ROLLBACK TO ${long}; COMMIT; INSERT INTO <t> (id) VALUES (1);`,
    );
    expect(await ids()).toEqual([60]);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  // A data-modifying WITH under a SELECT, EXPLAIN ANALYZE and DO report tags
  // without a row count: what they wrote and a later COMMIT kept is unknown.
  it.each([
    [
      "a data-modifying WITH under a SELECT",
      "WITH ins AS (INSERT INTO <t> (id) VALUES (110) RETURNING id) SELECT id FROM ins;",
      [110],
    ],
    [
      "EXPLAIN ANALYZE of an INSERT",
      "EXPLAIN (ANALYZE, COSTS OFF) INSERT INTO <t> (id) VALUES (111);",
      [111],
    ],
    [
      "a DO block",
      "DO $$BEGIN INSERT INTO <t> (id) VALUES (112); END$$;",
      [112],
    ],
  ])("reports an unknown outcome when a COMMIT followed %s", async (_name, statement, kept) => {
    await reset();
    const { result, error } = await outcome(
      `BEGIN; ${statement} COMMIT; INSERT INTO <t> (id) VALUES (1);`,
    );
    expect(error).toBeUndefined();
    expect(await ids()).toEqual(kept);
    expect(result?.error).toMatch(/duplicate key/);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("still reports failed when only a plain SELECT came before the COMMIT", async () => {
    await reset();
    const { result } = await outcome(
      "BEGIN; SELECT id FROM <t>; COMMIT; WITH ins AS (INSERT INTO <t> (id) VALUES (113) RETURNING id) SELECT id FROM ins; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result?.writeReport?.status).toBe("failed");
  });

  // A CALL or DO sent on its own can COMMIT inside: RapiDB cannot see
  // whether it did before its error.
  it.each([
    ["a CALL", "CALL <t>_commit_raise(120)", [120]],
    [
      "a DO block",
      "DO $$BEGIN INSERT INTO <t> (id) VALUES (121); COMMIT; RAISE EXCEPTION 'boom after commit'; END$$",
      [121],
    ],
    ["a CALL that raises at once", "CALL <t>_raise()", []],
  ])("reports an unknown outcome when %s alone fails", async (_name, statement, kept) => {
    await reset();
    const { result, error } = await outcome(statement);
    expect(error).toBeUndefined();
    expect(await ids()).toEqual(kept);
    expect(result?.error).toMatch(/boom/);
    expect(result?.serverReportedError).toBe(true);
    expect(result?.failedStatement).toEqual({ number: 1, of: 1 });
    expect(result?.writeReport?.status).toBe("unknown");
    expect(result?.writeReport?.summary).toMatch(/may have committed/);
  });

  // In a script of several statements PostgreSQL runs each statement in a
  // transaction block, where a procedure or DO block cannot COMMIT.
  it.each([
    ["inside the script's BEGIN", "BEGIN; CALL <t>_commit_raise(122);"],
    ["after another statement", "SELECT 1; CALL <t>_commit_raise(123);"],
    ["raising at once inside BEGIN", "BEGIN; CALL <t>_raise();"],
  ])("reports failed for a CALL %s", async (_name, script) => {
    await reset();
    const { result, error } = await outcome(script);
    expect(await ids()).toEqual([]);
    if (result) expect(result.writeReport?.status).toBe("failed");
    else expect(String(error)).toMatch(/boom|invalid transaction termination/);
  });

  it("reports partial for a CALL that fails after a COMMIT of earlier work", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (124); COMMIT; CALL <t>_commit_raise(125);",
    );
    expect(await ids()).toEqual([124]);
    expect(result?.writeReport?.status).toBe("partial");
  });

  // CONCURRENTLY statements commit in steps, so a lone one that fails can
  // leave a step done; an error raised before it started (SQLSTATE class 42,
  // such as an unknown column) leaves nothing.
  const indexValid = async (name: string) =>
    (
      await sql(
        `SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('${name}')`,
      )
    ).rows.map((row) => Object.values(row)[0]);

  it("reports unknown when a lone CREATE UNIQUE INDEX CONCURRENTLY fails on duplicates, leaving an invalid index", async () => {
    await reset();
    await sql("INSERT INTO <t> (id) VALUES (102), (104)");
    const index = `${table}_cic_dup`;
    try {
      const { result, error } = await outcome(
        `CREATE UNIQUE INDEX CONCURRENTLY ${index} ON <t> ((id % 2))`,
      );
      expect(error).toBeUndefined();
      expect(result?.error).toMatch(/could not create unique index/);
      expect(result?.failedStatement).toEqual({ number: 1, of: 1 });
      expect(result?.writeReport?.status).toBe("unknown");
      expect(result?.writeReport?.summary).toMatch(
        /CREATE INDEX CONCURRENTLY.*invalid index.*pg_index\.indisvalid/,
      );
      expect(await indexValid(index)).toEqual([false]);
    } finally {
      await sql(`DROP INDEX IF EXISTS ${index}`);
    }
  });

  it.each([
    [
      "CREATE INDEX CONCURRENTLY on a missing column",
      `CREATE INDEX CONCURRENTLY ${table}_cic_missing ON <t> (missing_zz)`,
      /column "missing_zz" does not exist/,
    ],
    [
      "DROP INDEX CONCURRENTLY of a missing index",
      `DROP INDEX CONCURRENTLY ${table}_missing_zz`,
      /does not exist/,
    ],
    [
      "REINDEX INDEX CONCURRENTLY of a missing index",
      `REINDEX INDEX CONCURRENTLY ${table}_missing_zz`,
      /does not exist/,
    ],
  ])("keeps failed for a lone %s, refused before it started", async (_name, statement, message) => {
    await reset();
    const { result, error } = await outcome(statement);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(message);
    expect(await indexValid(`${table}_cic_missing`)).toEqual([]);
  });

  it("keeps failed for a CREATE INDEX CONCURRENTLY refused inside a script", async () => {
    await reset();
    const { result } = await outcome(
      `SELECT 1; CREATE INDEX CONCURRENTLY ${table}_cic_script ON <t> (id);`,
    );
    expect(result?.error).toMatch(/cannot run inside a transaction block/);
    expect(result?.writeReport?.status).toBe("failed");
    expect(await indexValid(`${table}_cic_script`)).toEqual([]);
  });

  // DDL with IF [NOT] EXISTS reports its tag also when it found nothing to
  // do; the NOTICE "…, skipping" tells that it did nothing.
  const relationExists = async (name: string) =>
    (
      await sql(`SELECT to_regclass('${name}') IS NOT NULL AS present`)
    ).rows.map((row) => Object.values(row)[0])[0];

  it.each([
    [
      "a CREATE TABLE IF NOT EXISTS that found the table",
      "CREATE TABLE IF NOT EXISTS <t> (id integer PRIMARY KEY);",
    ],
    [
      "a CREATE TABLE IF NOT EXISTS … AS that found the table",
      "CREATE TABLE IF NOT EXISTS <t> AS SELECT 1 AS id;",
    ],
    [
      "a DROP TABLE IF EXISTS of a missing table",
      "DROP TABLE IF EXISTS <t>_nope;",
    ],
    [
      "an ALTER TABLE IF EXISTS of a missing table",
      "ALTER TABLE IF EXISTS <t>_nope ADD COLUMN x integer;",
    ],
    [
      "an ADD COLUMN IF NOT EXISTS of an existing column",
      "ALTER TABLE <t> ADD COLUMN IF NOT EXISTS id integer;",
    ],
  ])("reports failed after %s and a COMMIT", async (_name, statement) => {
    await reset();
    const { result, error } = await outcome(
      `BEGIN; ${statement} COMMIT; INSERT INTO <t> (id) VALUES (1);`,
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/duplicate key/);
  });

  it("reports partial after a CREATE TABLE IF NOT EXISTS that created the table", async () => {
    await reset();
    try {
      const { result } = await outcome(
        "BEGIN; CREATE TABLE IF NOT EXISTS <t>_new (id integer); COMMIT; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await relationExists(`${table}_new`)).toBe(true);
      expect(result?.writeReport?.status).toBe("partial");
    } finally {
      await sql("DROP TABLE IF EXISTS <t>_new");
    }
  });

  it("reports partial after a CREATE TABLE IF NOT EXISTS … AS that created the table", async () => {
    await reset();
    try {
      const { result } = await outcome(
        "BEGIN; CREATE TABLE IF NOT EXISTS <t>_ctas AS SELECT 1 AS id; COMMIT; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await relationExists(`${table}_ctas`)).toBe(true);
      expect(result?.writeReport?.status).toBe("partial");
    } finally {
      await sql("DROP TABLE IF EXISTS <t>_ctas");
    }
  });

  // A notice of code the statement ran (here an event trigger) is not the
  // statement's own: only PostgreSQL's notice for the statement says it
  // skipped.
  it("reports partial after a CREATE TABLE IF NOT EXISTS whose event trigger raised a '…, skipping' notice", async () => {
    await reset();
    await sql(
      `CREATE FUNCTION <t>_et() RETURNS event_trigger LANGUAGE plpgsql AS $$BEGIN IF EXISTS (SELECT 1 FROM pg_event_trigger_ddl_commands() WHERE object_identity LIKE '%<t>_evt') THEN RAISE NOTICE 'relation "<t>_evt" already exists, skipping'; END IF; END$$`,
    );
    await sql(
      "CREATE EVENT TRIGGER <t>_et ON ddl_command_end WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION <t>_et()",
    );
    try {
      const { result } = await outcome(
        "BEGIN; CREATE TABLE IF NOT EXISTS <t>_evt (id integer); COMMIT; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await relationExists(`${table}_evt`)).toBe(true);
      expect(result?.writeReport?.status).toBe("partial");
    } finally {
      await sql("DROP EVENT TRIGGER IF EXISTS <t>_et");
      await sql("DROP FUNCTION IF EXISTS <t>_et()");
      await sql("DROP TABLE IF EXISTS <t>_evt");
    }
  });

  // A REINDEX of one index runs in the transaction; a COMMIT keeps it.
  it("reports partial after a REINDEX INDEX that a COMMIT committed", async () => {
    await reset();
    const node = async () =>
      (
        await sql(`SELECT pg_relation_filenode('${table}_pkey') AS node`)
      ).rows.map((row) => String(Object.values(row)[0]))[0];
    const before = await node();
    const { result } = await outcome(
      "BEGIN; REINDEX INDEX <t>_pkey; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await node()).not.toBe(before);
    expect(result?.error).toMatch(/duplicate key/);
    expect(result?.writeReport?.status).toBe("partial");
  });

  it("reports failed after a REINDEX INDEX the script's failure rolled back", async () => {
    await reset();
    const node = async () =>
      (
        await sql(`SELECT pg_relation_filenode('${table}_pkey') AS node`)
      ).rows.map((row) => String(Object.values(row)[0]))[0];
    const before = await node();
    const { result, error } = await outcome(
      "REINDEX INDEX <t>_pkey; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await node()).toBe(before);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/duplicate key/);
  });

  it("reports unknown after a DROP TABLE IF EXISTS of several tables that skipped one", async () => {
    await reset();
    await sql("CREATE TABLE <t>_gone (id integer)");
    try {
      const { result } = await outcome(
        "BEGIN; DROP TABLE IF EXISTS <t>_nope, <t>_gone; COMMIT; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await relationExists(`${table}_gone`)).toBe(false);
      expect(result?.writeReport?.status).toBe("unknown");
    } finally {
      await sql("DROP TABLE IF EXISTS <t>_gone");
    }
  });

  it("reports unknown after conditional DDL when the script hides notices", async () => {
    await reset();
    const { result } = await outcome(
      "SET client_min_messages = warning; BEGIN; CREATE TABLE IF NOT EXISTS <t> (id integer); COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(result?.writeReport?.status).toBe("unknown");
    expect(result?.writeReport?.summary).toMatch(/IF \[NOT\] EXISTS/);
  });

  // VACUUM, ANALYZE, CLUSTER and REINDEX sent on their own process tables
  // one transaction at a time: what they finished before an error stays.
  describe("maintenance statements that fail part-way", () => {
    const schema = `${table}_m`;
    beforeAll(async () => {
      await sql(
        `CREATE SCHEMA ${schema}; CREATE TABLE ${schema}.a (id integer); CREATE INDEX ON ${schema}.a (id); INSERT INTO ${schema}.a VALUES (1); CREATE TABLE ${schema}.b (id integer); INSERT INTO ${schema}.b VALUES (1); CREATE FUNCTION ${schema}.f(integer) RETURNS integer IMMUTABLE LANGUAGE plpgsql AS $$BEGIN RETURN $1; END$$; CREATE INDEX ON ${schema}.b (${schema}.f(id)); CREATE OR REPLACE FUNCTION ${schema}.f(integer) RETURNS integer IMMUTABLE LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'boom in b'; END$$`,
      );
    });
    afterAll(async () => {
      await sql(`DROP SCHEMA ${schema} CASCADE`);
    });

    it.each([
      [
        "VACUUM (ANALYZE) of two tables",
        `VACUUM (ANALYZE) ${schema}.a, ${schema}.b`,
      ],
      ["ANALYZE of two tables", `ANALYZE ${schema}.a, ${schema}.b`],
      ["REINDEX SCHEMA", `REINDEX SCHEMA ${schema}`],
    ])("reports unknown for a lone %s", async (_name, statement) => {
      const { result, error } = await outcome(statement);
      expect(error).toBeUndefined();
      expect(result?.error).toMatch(/boom in b/);
      expect(result?.writeReport?.status).toBe("unknown");
      expect(result?.writeReport?.summary).toMatch(/own transaction/);
    });

    it("keeps failed for a lone VACUUM refused before it started", async () => {
      const { result, error } = await outcome(
        `VACUUM ${schema}.a, ${schema}.missing_zz`,
      );
      expect(result).toBeUndefined();
      expect(String(error)).toMatch(/does not exist/);
    });
  });

  it("says earlier work stays when a later transaction is left open", async () => {
    await reset();
    const { error } = await outcome(
      "BEGIN; INSERT INTO <t> (id) VALUES (50); SAVEPOINT s; INSERT INTO <t> (id) VALUES (51); ROLLBACK TO s; COMMIT; BEGIN; INSERT INTO <t> (id) VALUES (52);",
    );
    expect(await ids()).toEqual([50]);
    expect(openTransactionRollbackOf(error)?.earlierWork).toBe("some");
  });
});
