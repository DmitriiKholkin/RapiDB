import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  openTransactionRollbackOf,
  queryNoEffectReason,
  reportedQueryErrorOf,
} from "../../../src/extension/dbDrivers/queryErrorOutcome";
import type {
  IDBDriver,
  QueryResult,
} from "../../../src/extension/dbDrivers/types";
import {
  resolveAdminConnectionSeed,
  resolveConnectionSeed,
} from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// What an MCP write reports MySQL committed when a script fails, checked
// against what the table holds afterwards. A result with a "partial" report
// says committed work stays; a thrown database error is reported as "failed".
describe("MySQL write outcome after a failing script (live)", () => {
  let driver: IDBDriver;
  let external: IDBDriver;
  // Account management needs an account allowed to manage accounts.
  let admin: IDBDriver;
  const table = `qa_wr_${randomUUID().replaceAll("-", "").slice(0, 16)}`;
  let database = "";
  let user = "";
  const account = `'${table}'@'%'`;

  const sql = async (text: string) => {
    const result = await external.query(text.replaceAll("<t>", table));
    expect(result.error).toBeUndefined();
    return result;
  };
  const outcome = async (
    text: string,
    through: () => IDBDriver = () => driver,
  ): Promise<{ result?: QueryResult; error?: unknown }> => {
    try {
      return {
        result: await through().query(
          text.replaceAll("<t>", table).replaceAll("<u>", account),
          undefined,
          {
            ownSession: true,
            hardCap: 101,
          },
        ),
      };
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
    const config = await resolveConnectionSeed("mysql");
    database = config.database ?? "";
    user = config.username ?? "";
    driver = createDriver("mysql", config);
    external = createDriver("mysql", config);
    const adminConfig = await resolveAdminConnectionSeed("mysql");
    if (!adminConfig) throw new Error("No MySQL admin connection.");
    admin = createDriver("mysql", adminConfig);
    await driver.connect();
    await external.connect();
    await admin.connect();
    await sql("CREATE TABLE <t> (id INT PRIMARY KEY) ENGINE=InnoDB");
    await sql("CREATE PROCEDURE <t>_p() INSERT INTO <t> (id) VALUES (850)");
    expect(
      (await admin.query(`CREATE USER ${account} IDENTIFIED BY 'Qa_wr_1x'`))
        .error,
    ).toBeUndefined();
  });

  afterAll(async () => {
    try {
      await admin.query(`DROP USER IF EXISTS ${account}`);
      await sql("DROP PROCEDURE IF EXISTS <t>_p");
      await sql("DROP TABLE <t>");
    } finally {
      await Promise.all([
        driver.disconnect(),
        external.disconnect(),
        admin.disconnect(),
      ]);
    }
  });

  const grants = async () =>
    (await admin.query(`SHOW GRANTS FOR ${account}`)).rows
      .map((row) => String(Object.values(row)[0]))
      .join("\n");

  it.each([
    [
      "GRANT",
      "GRANT SELECT ON <t> TO <u>",
      (text: string) => expect(text).toMatch(/GRANT SELECT ON/),
    ],
    [
      "REVOKE",
      "REVOKE SELECT ON <t> FROM <u>",
      (text: string) => expect(text).not.toMatch(/GRANT SELECT ON/),
    ],
    ["SET PASSWORD", "SET PASSWORD FOR <u> = 'Qa_wr_2y'", () => undefined],
  ])("reports partial when a %s succeeded before a failing statement", async (_, statement, check) => {
    await reset();
    const { result, error } = await outcome(
      `${statement}; INSERT INTO <t> (id) VALUES (1);`,
      () => admin,
    );
    check(await grants());
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 2, of: 2 });
  });

  it("counts the transaction an account statement commits implicitly", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (810); GRANT INSERT ON <t> TO <u>; INSERT INTO <t> (id) VALUES (1);",
      () => admin,
    );
    expect(await ids()).toEqual([810]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("counts the transaction an ANALYZE TABLE commits implicitly", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (820); ANALYZE TABLE <t>; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([820]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("counts the transaction LOCK TABLES commits implicitly", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (830); LOCK TABLES <t> WRITE; UNLOCK TABLES; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([830]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("does not report failed when a LOCK TABLES that may commit the open transaction fails", async () => {
    await reset();
    const { result, error } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (840); LOCK TABLES <t>_missing WRITE; INSERT INTO <t> (id) VALUES (841);",
    );
    // MySQL 8.0 commits before it opens the tables; RapiDB does not rely
    // on that order for statements other than DDL.
    expect(await ids()).toEqual([840]);
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("does not report failed when a CALL changed rows before a failing statement", async () => {
    await reset();
    const { result, error } = await outcome(
      "CALL <t>_p(); INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([850]);
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBeUndefined();
  });

  // MySQL's RELEASE SAVEPOINT also drops the savepoints set after the named
  // one (8.0: ROLLBACK TO the later one fails with ER_SP_DOES_NOT_EXIST).
  it.each([
    "START TRANSACTION; SAVEPOINT a; INSERT INTO <t> (id) VALUES (860); SAVEPOINT b; RELEASE SAVEPOINT a; ROLLBACK TO b; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    "START TRANSACTION; INSERT INTO <t> (id) VALUES (863); SAVEPOINT a; SAVEPOINT b; INSERT INTO <t> (id) VALUES (864); RELEASE SAVEPOINT a; ROLLBACK TO b; COMMIT; INSERT INTO <t> (id) VALUES (1);",
  ])("reports nothing committed when RELEASE SAVEPOINT dropped a later savepoint: %s", async (script) => {
    await reset();
    const { result, error } = await outcome(script);
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/SAVEPOINT b does not exist/);
  });

  it("keeps work before a savepoint left after releasing a later one", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (865); SAVEPOINT a; INSERT INTO <t> (id) VALUES (866); SAVEPOINT b; RELEASE SAVEPOINT b; ROLLBACK TO a; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([865]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reports nothing committed after releasing a later savepoint and rolling back to an earlier one", async () => {
    await reset();
    const { result, error } = await outcome(
      "START TRANSACTION; SAVEPOINT a; INSERT INTO <t> (id) VALUES (861); SAVEPOINT b; INSERT INTO <t> (id) VALUES (862); RELEASE SAVEPOINT b; ROLLBACK TO a; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
  });

  it("does not say a failing DDL committed an empty transaction's work", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (870); START TRANSACTION; DROP TABLE <t>_missing; INSERT INTO <t> (id) VALUES (871);",
    );
    expect(await ids()).toEqual([870]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.writeReport?.summary).not.toMatch(
      /committed the open transaction/,
    );
  });

  // MySQL notes (1050, 1051) that IF [NOT] EXISTS found nothing to do.
  it.each([
    ["CREATE TABLE IF NOT EXISTS", "CREATE TABLE IF NOT EXISTS <t> (id INT)"],
    ["DROP TABLE IF EXISTS", "DROP TABLE IF EXISTS <t>_missing"],
  ])("reports failed when a %s that did nothing preceded the failing statement", async (_, ddl) => {
    await reset();
    const { result, error } = await outcome(
      `${ddl}; INSERT INTO <t> (id) VALUES (1);`,
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it("counts the transaction a CREATE TABLE IF NOT EXISTS that did nothing committed implicitly", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (875); CREATE TABLE IF NOT EXISTS <t> (id INT); INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([875]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reports partial when a CREATE TABLE IF NOT EXISTS created its table", async () => {
    await reset();
    try {
      const { result } = await outcome(
        "CREATE TABLE IF NOT EXISTS <t>_new (id INT); INSERT INTO <t> (id) VALUES (1);",
      );
      expect(result?.writeReport?.status).toBe("partial");
    } finally {
      await sql("DROP TABLE IF EXISTS <t>_new");
    }
  });

  it("reports partial when a DROP TABLE IF EXISTS dropped one of its tables", async () => {
    await reset();
    await sql("CREATE TABLE <t>_old (id INT)");
    try {
      const { result } = await outcome(
        "DROP TABLE IF EXISTS <t>_missing, <t>_old; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(result?.writeReport?.status).toBe("partial");
    } finally {
      await sql("DROP TABLE IF EXISTS <t>_old");
    }
  });

  // MySQL 8 has no IF [NOT] EXISTS on ALTER TABLE clauses (MariaDB's are
  // covered with mocked replies in mysqlConditionalDdlOutcome.test.ts); its
  // ALTER USER IF EXISTS notes (3162) an account it does not find.
  it.each([
    ["one missing account", "ALTER USER IF EXISTS '<t>_nx'@'%' ACCOUNT LOCK"],
    [
      "two missing accounts",
      "ALTER USER IF EXISTS '<t>_nx'@'%', '<t>_ny'@'%' ACCOUNT LOCK",
    ],
  ])("reports failed when an ALTER USER IF EXISTS of %s preceded the failing statement", async (_, ddl) => {
    await reset();
    const { result, error } = await outcome(
      `${ddl}; INSERT INTO <t> (id) VALUES (1);`,
      () => admin,
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it("reports partial when an ALTER USER IF EXISTS found its account", async () => {
    await reset();
    const { result, error } = await outcome(
      "ALTER USER IF EXISTS <u> ACCOUNT UNLOCK; INSERT INTO <t> (id) VALUES (1);",
      () => admin,
    );
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
  });

  it("counts the transaction an ALTER USER IF EXISTS that did nothing committed implicitly", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (876); ALTER USER IF EXISTS '<t>_nx'@'%' ACCOUNT LOCK; INSERT INTO <t> (id) VALUES (1);",
      () => admin,
    );
    expect(await ids()).toEqual([876]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reports partial when an ALTER TABLE without IF [NOT] EXISTS changed the table", async () => {
    await reset();
    try {
      const { result, error } = await outcome(
        "ALTER TABLE <t> ADD COLUMN qa_extra INT, ALGORITHM = INSTANT; INSERT INTO <t> (id) VALUES (1);",
      );
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("partial");
    } finally {
      // Not checked: the column is not there if the ALTER failed.
      await external.query(`ALTER TABLE ${table} DROP COLUMN qa_extra`);
    }
  });

  // With sql_notes = 0 MySQL neither stores nor counts the note.
  it("does not report failed when notes were off for a CREATE TABLE IF NOT EXISTS", async () => {
    await reset();
    const { result, error } = await outcome(
      "SET sql_notes = 0; CREATE TABLE IF NOT EXISTS <t> (id INT); INSERT INTO <t> (id) VALUES (1);",
    );
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("counts the work a START TRANSACTION commits implicitly", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (102); START TRANSACTION; INSERT INTO <t> (id) VALUES (103); INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([102]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("counts the work SET autocommit = 1 commits", async () => {
    await reset();
    const { result } = await outcome(
      "SET autocommit = 0; INSERT INTO <t> (id) VALUES (302); SET autocommit = 1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([302]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("counts the work DDL commits implicitly with autocommit off", async () => {
    await reset();
    const { result } = await outcome(
      `SET autocommit = 0; INSERT INTO <t> (id) VALUES (402); CREATE TABLE <t>_x (id INT); DROP TABLE <t>_x; INSERT INTO <t> (id) VALUES (1);`,
    );
    expect(await ids()).toEqual([402]);
    expect(result?.writeReport?.status).toBe("partial");
  });

  it("keeps work done before a savepoint that ROLLBACK TO left and COMMIT committed", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (502); SAVEPOINT W2O_S; INSERT INTO <t> (id) VALUES (503); ROLLBACK TO SAVEPOINT w2o_s; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([502]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reports nothing committed when ROLLBACK TO undid all the transaction's work", async () => {
    await reset();
    const { result, error } = await outcome(
      "START TRANSACTION; SAVEPOINT `a`; INSERT INTO <t> (id) VALUES (602); SAVEPOINT b; INSERT INTO <t> (id) VALUES (603); ROLLBACK WORK TO a; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
  });

  it("keeps the database error of a partial write that leaves a later transaction open", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (150); START TRANSACTION; INSERT INTO <t> (id) VALUES (151); INSERT INTO <t> (id) VALUES (150);",
    );
    expect(await ids()).toEqual([150]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result && reportedQueryErrorOf(result)).toBeDefined();
    expect(String(reportedQueryErrorOf(result ?? {}))).toMatch(
      /Duplicate entry/,
    );
  });

  it.each([
    ["an existing table", "CREATE TABLE <t> (id INT)"],
    ["a missing table", "DROP TABLE <t>_missing"],
    ["a duplicate column", "ALTER TABLE <t> ADD COLUMN id INT"],
    ["a missing table to alter", "ALTER TABLE <t>_missing ADD COLUMN x INT"],
  ])("counts the work a DDL statement failing on %s committed before it ran", async (_, ddl) => {
    await reset();
    const { result } = await outcome(
      `START TRANSACTION; INSERT INTO <t> (id) VALUES (140); ${ddl}; INSERT INTO <t> (id) VALUES (141);`,
    );
    expect(await ids()).toEqual([140]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.writeReport?.summary).toMatch(
      /committed the open transaction before it ran statement 3/,
    );
    expect(result?.failedStatement).toEqual({ number: 3, of: 4 });
  });

  it("reports nothing committed when a DDL statement in a transaction does not parse", async () => {
    await reset();
    const { result, error } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (144); CREATE TABLE <t>_y (id INT,); INSERT INTO <t> (id) VALUES (145);",
    );
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it("reports nothing committed when a SELECT ends a transaction left open", async () => {
    await reset();
    const { error } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (170); SELECT id FROM <t> WHERE id = 170;",
    );
    expect(await ids()).toEqual([]);
    expect(openTransactionRollbackOf(error)?.earlierWork).toBe("none");
  });

  // A script that returned rows before its error comes back as a result: its
  // report, not the result sets, says what took effect.
  it("reports failed when only a SELECT ran before the failing statement", async () => {
    await reset();
    const { result } = await outcome(
      "SELECT 1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result?.resultSets).toHaveLength(1);
    expect(result?.writeReport?.status).toBe("failed");
    expect(result?.failedStatement).toEqual({ number: 2, of: 2 });
    expect(result?.writeReport?.summary).toMatch(/Nothing took effect/);
  });

  it("reports failed when a SELECT ran in a transaction the error left uncommitted", async () => {
    await reset();
    const { result } = await outcome(
      "START TRANSACTION; INSERT INTO <t> (id) VALUES (891); SELECT id FROM <t>; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result?.writeReport?.status).toBe("failed");
    expect(result?.affectedRows).toBeUndefined();
  });

  it("reports unknown when the rollback of a failed script left non-transactional changes", async () => {
    await reset();
    await sql("CREATE TABLE <t>_m (id INT PRIMARY KEY) ENGINE=MyISAM");
    try {
      const { result } = await outcome(
        "START TRANSACTION; INSERT INTO <t>_m (id) VALUES (892); SELECT 1; INSERT INTO <t> (id) VALUES (1);",
      );
      const kept = await sql("SELECT id FROM <t>_m");
      expect(kept.rows).toHaveLength(1);
      expect(result?.writeReport?.status).toBe("unknown");
    } finally {
      await sql("DROP TABLE <t>_m");
    }
  });

  describe("with a non-transactional table on the server", () => {
    beforeAll(async () => {
      await sql("CREATE TABLE <t>_n (id INT PRIMARY KEY) ENGINE=MyISAM");
    });
    afterAll(async () => {
      await sql("DROP TABLE <t>_n");
    });
    const kept = async () =>
      (await sql("SELECT id FROM <t>_n ORDER BY id")).rows.map((row) =>
        Number(Object.values(row)[0]),
      );

    it("reports unknown when a multi-row INSERT into it fails part-way", async () => {
      await sql("DELETE FROM <t>_n");
      const { result, error } = await outcome(
        "INSERT INTO <t>_n (id) VALUES (900), (901), (900)",
      );
      // MyISAM keeps the rows written before the duplicate.
      expect(await kept()).toEqual([900, 901]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
      expect(result?.failedStatement).toEqual({ number: 1, of: 1 });
    });

    it("reports unknown when a transaction wrote it before a failing statement", async () => {
      await sql("DELETE FROM <t>_n");
      await reset();
      const { result, error } = await outcome(
        "START TRANSACTION; INSERT INTO <t>_n (id) VALUES (902); INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await kept()).toEqual([902]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    // Only the tables a statement names decide: one elsewhere in the
    // schema does not make an InnoDB statement's outcome unknown.
    it("reports failed for a duplicate key in an InnoDB table beside it", async () => {
      await reset();
      const { result, error } = await outcome(
        "INSERT INTO <t> (id) VALUES (903), (1)",
      );
      expect(await ids()).toEqual([]);
      expect(result).toBeUndefined();
      expect(queryNoEffectReason(error)).toMatch(/rolled the statement back/);
    });

    it("reports unknown when the name is qualified and another database is current", async () => {
      await sql("DELETE FROM <t>_n");
      const { result, error } = await outcome(
        `USE information_schema; INSERT INTO \`${database}\`.\`<t>_n\` (id) VALUES (911), (911);`,
      );
      expect(await kept()).toEqual([911]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    it("reports unknown when a trigger of an InnoDB table writes to it", async () => {
      await sql("DELETE FROM <t>_n");
      await sql("CREATE TABLE <t>_g (id INT PRIMARY KEY) ENGINE=InnoDB");
      // Binary logging: creating a trigger takes SUPER.
      expect(
        (
          await admin.query(
            "CREATE TRIGGER <t>_gt AFTER INSERT ON <t>_g FOR EACH ROW INSERT INTO <t>_n (id) VALUES (NEW.id)".replaceAll(
              "<t>",
              table,
            ),
          )
        ).error,
      ).toBeUndefined();
      try {
        const { result, error } = await outcome(
          "INSERT INTO <t>_g (id) VALUES (912), (912)",
        );
        // The statement was rolled back; what its trigger wrote was not.
        expect(await kept()).toEqual([912]);
        expect(error).toBeUndefined();
        expect(result?.writeReport?.status).toBe("unknown");
      } finally {
        await sql("DROP TABLE <t>_g");
      }
    });

    it("reports unknown for a failing statement on a view", async () => {
      await reset();
      await sql("CREATE VIEW <t>_v AS SELECT id FROM <t>");
      try {
        const { result, error } = await outcome(
          "INSERT INTO <t>_v (id) VALUES (913), (1)",
        );
        expect(await ids()).toEqual([]);
        expect(error).toBeUndefined();
        expect(result?.writeReport?.status).toBe("unknown");
      } finally {
        await sql("DROP VIEW <t>_v");
      }
    });

    it("reports failed when a transaction wrote only InnoDB tables before a failing statement", async () => {
      await reset();
      const { result, error } = await outcome(
        "START TRANSACTION; INSERT INTO <t> (id) VALUES (914); INSERT INTO <t> (id) VALUES (1);",
      );
      expect(await ids()).toEqual([]);
      expect(result).toBeUndefined();
      expect(queryNoEffectReason(error)).toBeDefined();
    });

    it("reports unknown when the script made a TEMPORARY table", async () => {
      await reset();
      const { result, error } = await outcome(
        "CREATE TEMPORARY TABLE <t>_tmp (id INT PRIMARY KEY) ENGINE=MyISAM; INSERT INTO <t>_tmp (id) VALUES (915), (915);",
      );
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    it("still reports failed for a failing statement that did not parse", async () => {
      await reset();
      const { result, error } = await outcome(
        "INSERT INTO <t> (id) VALUES (904),",
      );
      expect(result).toBeUndefined();
      expect(queryNoEffectReason(error)).toBeDefined();
    });

    // MySQL warns (1196) that the ROLLBACK did not undo the MyISAM row.
    it.each([
      [
        "ROLLBACK",
        "START TRANSACTION; INSERT INTO <t>_n (id) VALUES (930); ROLLBACK; INSERT INTO <t> (id) VALUES (1);",
      ],
      [
        "ROLLBACK TO SAVEPOINT",
        "START TRANSACTION; SAVEPOINT a; INSERT INTO <t>_n (id) VALUES (930); ROLLBACK TO SAVEPOINT a; INSERT INTO <t> (id) VALUES (1);",
      ],
      [
        "ROLLBACK TO SAVEPOINT and COMMIT",
        "START TRANSACTION; SAVEPOINT a; INSERT INTO <t>_n (id) VALUES (930); ROLLBACK TO SAVEPOINT a; COMMIT; INSERT INTO <t> (id) VALUES (1);",
      ],
    ])("reports partial when a script's %s left a non-transactional change", async (_, script) => {
      await sql("DELETE FROM <t>_n");
      await reset();
      const { result, error } = await outcome(script);
      expect(await kept()).toEqual([930]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("partial");
      expect(result?.writeReport?.summary).toMatch(/did not undo/);
    });

    // max_error_count = 0 stores no warning text, though the ROLLBACK still
    // counts its warning (1196): an empty SHOW WARNINGS proves nothing.
    it("reports unknown when the warnings of a script's ROLLBACK were not stored", async () => {
      await sql("DELETE FROM <t>_n");
      await reset();
      const { result, error } = await outcome(
        "SET max_error_count = 0; START TRANSACTION; INSERT INTO <t>_n (id) VALUES (931); ROLLBACK; INSERT INTO <t> (id) VALUES (1);",
        // Setting max_error_count takes SESSION_VARIABLES_ADMIN.
        () => admin,
      );
      expect(await kept()).toEqual([931]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    describe("in a script that changes the database with USE", () => {
      const other = `${table}_b`;
      beforeAll(async () => {
        for (const statement of [
          `CREATE DATABASE \`${other}\``,
          `GRANT ALL ON \`${other}\`.* TO '${user}'@'%'`,
          `CREATE TABLE \`${other}\`.\`${table}_i\` (id INT PRIMARY KEY) ENGINE=InnoDB`,
        ]) {
          expect((await admin.query(statement)).error).toBeUndefined();
        }
      });
      afterAll(async () => {
        await admin.query(`REVOKE ALL ON \`${other}\`.* FROM '${user}'@'%'`);
        await admin.query(`DROP DATABASE IF EXISTS \`${other}\``);
      });

      // <t>_n is named before the USE: it is looked up in the database
      // the script started in, not in the one current at the error.
      it("reports unknown when a table of the starting database kept a change", async () => {
        await sql("DELETE FROM <t>_n");
        const { result, error } = await outcome(
          "START TRANSACTION; INSERT INTO <t>_n (id) VALUES (950); USE <t>_b; INSERT INTO <t>_i (id) VALUES (1), (1);",
        );
        expect(await kept()).toEqual([950]);
        expect(error).toBeUndefined();
        expect(result?.writeReport?.status).toBe("unknown");
      });

      it("still reports failed when every table in both databases is transactional", async () => {
        await reset();
        const { result, error } = await outcome(
          "START TRANSACTION; INSERT INTO <t> (id) VALUES (951); USE <t>_b; INSERT INTO <t>_i (id) VALUES (1), (1);",
        );
        expect(await ids()).toEqual([]);
        expect(result).toBeUndefined();
        expect(queryNoEffectReason(error)).toBeDefined();
      });
    });

    it.each([
      [
        "UPDATE",
        "WITH c AS (SELECT 1 AS x) UPDATE <t>_n SET id = IF(id = 942, 1040, id + 100) ORDER BY id",
        [942, 1040, 1041],
      ],
      [
        "DELETE",
        // The subquery returns two rows (an error) only for the last row;
        // without ORDER BY, MySQL deletes each row as it scans.
        "WITH c AS (SELECT 1 AS x) DELETE FROM <t>_n WHERE (SELECT 1 UNION ALL SELECT 2 FROM DUAL WHERE <t>_n.id = 942) = 1",
        [942],
      ],
    ])("reports unknown when a WITH ... %s on it fails part-way", async (_, statement, expected) => {
      // MyISAM scans rows in file order: TRUNCATE frees no slots to reuse.
      await sql("TRUNCATE TABLE <t>_n");
      await sql("INSERT INTO <t>_n (id) VALUES (940), (941), (942)");
      const { result, error } = await outcome(statement);
      expect(await kept()).toEqual(expected);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    describe("seen by an account without the TRIGGER privilege", () => {
      const restricted = `'${table}_r'@'%'`;
      // A role, not active by default, that grants TRIGGER on the database.
      const role = `'${table}_role'`;
      let limited: IDBDriver;
      const limitedDriver = async () =>
        createDriver("mysql", {
          ...(await resolveConnectionSeed("mysql")),
          username: `${table}_r`,
          password: "Qa_wr_3z",
        });
      beforeAll(async () => {
        await sql("CREATE TABLE <t>_h (id INT PRIMARY KEY) ENGINE=InnoDB");
        for (const statement of [
          `CREATE USER ${restricted} IDENTIFIED BY 'Qa_wr_3z'`,
          `GRANT SELECT, INSERT, UPDATE, DELETE ON \`${database}\`.* TO ${restricted}`,
          `CREATE ROLE ${role}`,
          `GRANT TRIGGER ON \`${database}\`.* TO ${role}`,
          `GRANT ${role} TO ${restricted}`,
          `CREATE TRIGGER \`${database}\`.${table}_ht AFTER INSERT ON \`${database}\`.${table}_h FOR EACH ROW INSERT INTO \`${database}\`.${table}_n (id) VALUES (NEW.id)`,
        ]) {
          expect((await admin.query(statement)).error).toBeUndefined();
        }
        limited = await limitedDriver();
        await limited.connect();
      });
      afterAll(async () => {
        try {
          await limited?.disconnect();
        } finally {
          await admin.query(`DROP USER IF EXISTS ${restricted}`);
          await admin.query(`DROP ROLE IF EXISTS ${role}`);
          await sql("DROP TABLE <t>_h");
        }
      });

      // Each script runs in a session of its own: the grants a role gave an
      // earlier one say nothing of the next.
      it("does not reuse the trigger access an earlier script had through a role", async () => {
        const fresh = await limitedDriver();
        await fresh.connect();
        try {
          await reset();
          const first = await outcome(
            `SET ROLE ${role}; INSERT INTO <t> (id) VALUES (1);`,
            () => fresh,
          );
          expect(queryNoEffectReason(first.error)).toBeDefined();
          await sql("DELETE FROM <t>_n");
          await sql("DELETE FROM <t>_h");
          const { result, error } = await outcome(
            "INSERT INTO <t>_h (id) VALUES (962), (962)",
            () => fresh,
          );
          expect(await kept()).toEqual([962]);
          expect(error).toBeUndefined();
          expect(result?.writeReport?.status).toBe("unknown");
          expect(result?.writeReport?.summary).toMatch(/cannot see/);
        } finally {
          await fresh.disconnect();
        }
      });

      it("reports unknown when a trigger it cannot see wrote before the error", async () => {
        await sql("DELETE FROM <t>_n");
        await sql("DELETE FROM <t>_h");
        const { result, error } = await outcome(
          "INSERT INTO <t>_h (id) VALUES (960), (960)",
          () => limited,
        );
        // The statement was rolled back; what its trigger wrote was not.
        expect(await kept()).toEqual([960]);
        expect(error).toBeUndefined();
        expect(result?.writeReport?.status).toBe("unknown");
        expect(result?.writeReport?.summary).toMatch(/cannot see/);
      });

      it("still reports failed when only a refused statement ran", async () => {
        const { result, error } = await outcome(
          "INSERT INTO <t>_missing (id) VALUES (961)",
          () => limited,
        );
        expect(result).toBeUndefined();
        expect(queryNoEffectReason(error)).toBeDefined();
      });
    });
  });

  it("does not report failed when a CALL wrote and then its dynamic SQL did not parse", async () => {
    await reset();
    await sql(
      "CREATE PROCEDURE <t>_d() BEGIN INSERT INTO <t> (id) VALUES (970); SET @rapidb_qa = 'SELEC 1'; PREPARE rapidb_qa FROM @rapidb_qa; END",
    );
    try {
      const { result, error } = await outcome("CALL <t>_d();");
      expect(await ids()).toEqual([970]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    } finally {
      await sql("DROP PROCEDURE <t>_d");
    }
  });

  // A TEMPORARY table, and what was written to it, ends with the MCP write's
  // session: work on it is not work that stays.
  describe("with TEMPORARY tables the script made", () => {
    it("reports failed when only temporary staging ran before the error", async () => {
      await reset();
      const { result, error } = await outcome(
        [
          "CREATE TEMPORARY TABLE <t>_s (id INT PRIMARY KEY)",
          "INSERT INTO <t>_s (id) SELECT id + 940 FROM <t>",
          "REPLACE INTO <t>_s (id) VALUES (942)",
          "UPDATE <t>_s SET id = id + 1 WHERE id = 942",
          "WITH c AS (SELECT 943 AS id) DELETE FROM <t>_s WHERE id IN (SELECT id FROM c)",
          "CREATE TEMPORARY TABLE IF NOT EXISTS <t>_s2 SELECT id FROM <t>",
          "INSERT INTO <t>_s2 (id) VALUES (944)",
          "DROP TEMPORARY TABLE <t>_s2",
          "SELECT * FROM <t>_missing;",
        ].join("; "),
      );
      expect(await ids()).toEqual([]);
      expect(result).toBeUndefined();
      expect(queryNoEffectReason(error)).toBeDefined();
    });

    it("reports failed when a temporary table shadows the durable one", async () => {
      await reset();
      const { result, error } = await outcome(
        "CREATE TEMPORARY TABLE <t> (id INT PRIMARY KEY); INSERT INTO <t> (id) VALUES (945); SELECT * FROM <t>_missing;",
      );
      expect(await ids()).toEqual([]);
      expect(result).toBeUndefined();
      expect(queryNoEffectReason(error)).toBeDefined();
    });

    it.each([
      [
        "a durable INSERT beside temporary staging",
        "CREATE TEMPORARY TABLE <t>_s (id INT PRIMARY KEY); INSERT INTO <t>_s (id) VALUES (946); INSERT INTO <t> (id) SELECT id FROM <t>_s; SELECT * FROM <t>_missing;",
        [946],
      ],
      [
        "a durable INSERT before the temporary table shadowed its name",
        "INSERT INTO <t> (id) VALUES (947); CREATE TEMPORARY TABLE <t> (id INT PRIMARY KEY); INSERT INTO <t> (id) VALUES (948); SELECT * FROM <t>_missing;",
        [947],
      ],
      [
        "a multi-table UPDATE of the durable table",
        "CREATE TEMPORARY TABLE <t>_s (id INT PRIMARY KEY); INSERT INTO <t>_s (id) VALUES (1); UPDATE <t>_s JOIN <t> USING (id) SET <t>.id = 949; SELECT * FROM <t>_missing;",
        [949],
      ],
      [
        "a durable INSERT after DROP TABLE removed the temporary table",
        "CREATE TEMPORARY TABLE <t> (id INT PRIMARY KEY); DROP TABLE <t>; INSERT INTO <t> (id) VALUES (950); SELECT * FROM <t>_missing;",
        [950],
      ],
    ])("reports partial for %s", async (_, script, kept) => {
      await reset();
      const { result, error } = await outcome(script);
      expect(await ids()).toEqual(kept);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("partial");
    });
  });

  it("reports failed when a DML statement fails and every table is transactional", async () => {
    await reset();
    const { result, error } = await outcome(
      "INSERT INTO <t> (id) VALUES (905), (1)",
    );
    expect(await ids()).toEqual([]);
    expect(result).toBeUndefined();
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it("does not report failed when a CALL fails after its procedure wrote in autocommit", async () => {
    await reset();
    await sql(
      "CREATE PROCEDURE <t>_q() BEGIN INSERT INTO <t> (id) VALUES (906); SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'qa stop'; END",
    );
    try {
      const { result, error } = await outcome("CALL <t>_q();");
      expect(await ids()).toEqual([906]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    } finally {
      await sql("DROP PROCEDURE <t>_q");
    }
  });

  it("does not report failed when a CALL fails after its procedure committed", async () => {
    await reset();
    await sql(
      "CREATE PROCEDURE <t>_c() BEGIN START TRANSACTION; INSERT INTO <t> (id) VALUES (910); COMMIT; SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'qa stop'; END",
    );
    try {
      const { result, error } = await outcome("CALL <t>_c();");
      expect(await ids()).toEqual([910]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
      expect(result?.failedStatement).toEqual({ number: 1, of: 1 });
      expect(result?.writeReport?.summary).toMatch(
        /may have committed work of their own before its error/,
      );
      expect(result && reportedQueryErrorOf(result)).toBeDefined();
    } finally {
      await sql("DROP PROCEDURE <t>_c");
    }
  });

  // MySQL reports nothing of the statements a procedure runs: one that
  // raised at once looks the same as one that committed first.
  it("reports unknown when a CALL fails at once", async () => {
    await reset();
    await sql(
      "CREATE PROCEDURE <t>_r() SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'qa stop'",
    );
    try {
      const { result, error } = await outcome("CALL <t>_r();");
      expect(await ids()).toEqual([]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    } finally {
      await sql("DROP PROCEDURE <t>_r");
    }
  });

  // A procedure can end, or roll back, the caller's transaction: the reply
  // to the CALL shows only whether one is still open, not how it ended.
  describe("when a CALL ends or changes the open transaction", () => {
    const procedures = [
      "CREATE PROCEDURE <t>_rb() ROLLBACK",
      "CREATE PROCEDURE <t>_cm() COMMIT",
      "CREATE PROCEDURE <t>_rs() BEGIN ROLLBACK; START TRANSACTION; END",
      "CREATE PROCEDURE <t>_sp() ROLLBACK TO SAVEPOINT qa_s",
    ];
    beforeAll(async () => {
      for (const text of procedures) await sql(text);
    });
    afterAll(async () => {
      for (const name of ["rb", "cm", "rs", "sp"]) {
        await sql(`DROP PROCEDURE IF EXISTS <t>_${name}`);
      }
    });

    it.each([
      [
        "rolled it back",
        "START TRANSACTION; INSERT INTO <t> (id) VALUES (980); CALL <t>_rb(); SELECT * FROM <t>_missing;",
        [],
      ],
      [
        "committed it",
        "START TRANSACTION; INSERT INTO <t> (id) VALUES (981); CALL <t>_cm(); SELECT * FROM <t>_missing;",
        [981],
      ],
      [
        "rolled it back and left a new one open",
        "START TRANSACTION; INSERT INTO <t> (id) VALUES (982); CALL <t>_rs(); COMMIT; SELECT * FROM <t>_missing;",
        [],
      ],
      [
        "rolled it back to a savepoint",
        "START TRANSACTION; SAVEPOINT qa_s; INSERT INTO <t> (id) VALUES (983); CALL <t>_sp(); COMMIT; SELECT * FROM <t>_missing;",
        [],
      ],
    ])("reports unknown, not partial, when the procedure %s", async (_, script, kept) => {
      await reset();
      const { result, error } = await outcome(script);
      expect(await ids()).toEqual(kept);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
      expect(result?.affectedRowsUnknown).toBe(true);
    });

    it("still reports partial for a commit confirmed before the CALL", async () => {
      await reset();
      const { result, error } = await outcome(
        "START TRANSACTION; INSERT INTO <t> (id) VALUES (984); COMMIT; START TRANSACTION; INSERT INTO <t> (id) VALUES (985); CALL <t>_rb(); SELECT * FROM <t>_missing;",
      );
      expect(await ids()).toEqual([984]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("partial");
    });
  });

  it("reports failed when a CALL does not parse", async () => {
    await reset();
    const { result, error } = await outcome("CALL <t>_q(;");
    expect(result).toBeUndefined();
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  // mysql2 connects with CLIENT_FOUND_ROWS: affectedRows counts the rows an
  // UPDATE matched, also those it left as they were.
  it("does not report partial when an earlier UPDATE matched a row but changed nothing", async () => {
    await reset();
    const { result } = await outcome(
      "UPDATE <t> SET id = 1 WHERE id = 1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result?.writeReport?.status).not.toBe("partial");
    // Its UPDATE triggers still ran, so what they did is not known.
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("reports partial when an earlier UPDATE changed a row", async () => {
    await reset();
    await sql("INSERT INTO <t> (id) VALUES (907)");
    const { result } = await outcome(
      "UPDATE <t> SET id = 908 WHERE id = 907; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([908]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("does not report partial when an earlier upsert left its row as it was", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (1) ON DUPLICATE KEY UPDATE id = 1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("reports partial when an earlier multi-row upsert inserted a row", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (1), (909) ON DUPLICATE KEY UPDATE id = id; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([909]);
    expect(result?.writeReport?.status).toBe("partial");
  });

  // Errors RapiDB takes as raised after the implicit commit of DDL.
  it.each([
    ["a missing column to rename", "ALTER TABLE <t> RENAME COLUMN nope TO x"],
    [
      "a duplicate index name",
      "ALTER TABLE <t> ADD INDEX i1 (id), ADD INDEX i1 (id)",
    ],
    ["a missing column to drop", "ALTER TABLE <t> DROP COLUMN nope"],
    ["a duplicate column", "CREATE TABLE <t>_z (a INT, a INT)"],
  ])("counts the work committed before a DDL statement failing on %s", async (_, ddl) => {
    await reset();
    const { result } = await outcome(
      `START TRANSACTION; INSERT INTO <t> (id) VALUES (146); ${ddl}; INSERT INTO <t> (id) VALUES (147);`,
    );
    expect(await ids()).toEqual([146]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.writeReport?.summary).toMatch(
      /committed the open transaction before it ran statement 3/,
    );
  });

  it.each([
    ["an existing database", "CREATE DATABASE rapidb_mysql_db"],
    ["a missing database", "DROP DATABASE <t>_nodb"],
  ])("counts the work committed before a database statement failing on %s", async (_, ddl) => {
    await reset();
    const { result } = await outcome(
      `START TRANSACTION; INSERT INTO <t> (id) VALUES (148); ${ddl}; INSERT INTO <t> (id) VALUES (149);`,
      () => admin,
    );
    expect(await ids()).toEqual([148]);
    expect(result?.writeReport?.status).toBe("partial");
  });

  it("reports partial when autocommitted work and a SELECT ran before the failing statement", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (890); SELECT 1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([890]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reports the DML count when a later SELECT returns rows", async () => {
    await reset();
    const { result } = await outcome(
      "INSERT INTO <t> (id) VALUES (278); SELECT id FROM <t> WHERE id = 278;",
    );
    expect(await ids()).toEqual([278]);
    expect(result?.error).toBeUndefined();
    expect(result?.rows).toHaveLength(1);
    expect(result?.affectedRows).toBe(1);
  });

  it("says earlier work stays when a later transaction is left open", async () => {
    await reset();
    const { error } = await outcome(
      "SET autocommit = 0; INSERT INTO <t> (id) VALUES (702); START TRANSACTION; INSERT INTO <t> (id) VALUES (703);",
    );
    expect(await ids()).toEqual([702]);
    expect(openTransactionRollbackOf(error)?.earlierWork).toBe("some");
  });
});
