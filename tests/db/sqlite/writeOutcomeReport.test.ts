import { afterEach, describe, expect, it } from "vitest";
import { SQLiteCoreDriver } from "../../../src/extension/dbDrivers/sqliteCore";
import type { SQLiteDatabase } from "../../../src/extension/dbDrivers/sqliteRuntime";

// What an MCP write reports SQLite committed when a script fails, checked
// against what the table holds afterwards.
describe("SQLite write outcome after a failing script", () => {
  const driver = new SQLiteCoreDriver({
    id: "write-outcome-report",
    name: "Write outcome report",
    type: "sqlite",
    filePath: ":memory:",
  });

  afterEach(async () => {
    await driver.disconnect();
  });

  async function connect() {
    await driver.connect();
    const { db } = driver as unknown as { db: SQLiteDatabase | null };
    if (!db) throw new Error("Expected an open SQLite test database");
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)");
    db.exec("INSERT INTO t VALUES (10, 'committed')");
    return db;
  }
  const ids = (db: SQLiteDatabase) =>
    (db.all("SELECT id FROM t ORDER BY id") as { id: number }[]).map(
      (row) => row.id,
    );
  const write = (text: string) =>
    driver.query(text, undefined, { ownSession: true, hardCap: 101 });

  it("keeps work done before a savepoint that ROLLBACK TO and RELEASE left and COMMIT committed", async () => {
    const db = await connect();
    const result = await write(
      "BEGIN; INSERT INTO t VALUES (50, 'stays'); SAVEPOINT s; INSERT INTO t VALUES (51, 'undone'); ROLLBACK TO s; RELEASE s; COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([10, 50]);
    expect(result).toMatchObject({
      failedStatement: { number: 8, of: 8 },
      writeReport: { status: "partial", counts: { completedStatements: 7 } },
    });
  });

  // An insert through a view runs an INSTEAD OF trigger: changes() counts 0
  // for the view, but total_changes() counts the trigger's insert.
  it("keeps work an INSTEAD OF trigger did through a view, committed before the error", async () => {
    const db = await connect();
    db.exec(
      "CREATE VIEW tv AS SELECT id, val FROM t; CREATE TRIGGER tv_insert INSTEAD OF INSERT ON tv BEGIN INSERT INTO t VALUES (NEW.id, NEW.val); END;",
    );
    const result = await write(
      "BEGIN; INSERT INTO tv VALUES (55, 'via view'); COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([10, 55]);
    expect(result).toMatchObject({
      failedStatement: { number: 4, of: 4 },
      writeReport: { status: "partial", counts: { completedStatements: 3 } },
    });
  });

  // PRAGMA keeps RapiDB from wrapping the script in a savepoint, so each
  // statement commits on its own.
  it("keeps work an INSTEAD OF trigger did through a view outside a transaction", async () => {
    const db = await connect();
    db.exec(
      "CREATE VIEW tv AS SELECT id, val FROM t; CREATE TRIGGER tv_insert INSTEAD OF INSERT ON tv BEGIN INSERT INTO t VALUES (NEW.id, NEW.val); END;",
    );
    const result = await write(
      "PRAGMA user_version; INSERT INTO tv VALUES (56, 'via view'); INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([10, 56]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it("reports nothing committed when ROLLBACK undid an INSTEAD OF trigger's work", async () => {
    const db = await connect();
    db.exec(
      "CREATE VIEW tv AS SELECT id, val FROM t; CREATE TRIGGER tv_insert INSTEAD OF INSERT ON tv BEGIN INSERT INTO t VALUES (NEW.id, NEW.val); END;",
    );
    await expect(
      write(
        "BEGIN; INSERT INTO tv VALUES (57, 'undone'); ROLLBACK; INSERT INTO t VALUES (10, 'duplicate');",
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
  });

  it("keeps work a RELEASE of the transaction's outermost savepoint committed", async () => {
    const db = await connect();
    const result = await write(
      "SAVEPOINT a; INSERT INTO t VALUES (60, 'stays'); SAVEPOINT b; INSERT INTO t VALUES (61, 'undone'); ROLLBACK TO b; RELEASE a; INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([10, 60]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it("reports nothing committed when ROLLBACK TO undid all the transaction's work", async () => {
    const db = await connect();
    await expect(
      write(
        "BEGIN; SAVEPOINT a; INSERT INTO t VALUES (70, 'undone'); ROLLBACK TO a; RELEASE a; COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
  });

  // SQLite's RELEASE also releases every savepoint set after the named one,
  // so a later ROLLBACK TO a repeated name reaches the earlier savepoint.
  it("follows a RELEASE that also released later savepoints", async () => {
    const db = await connect();
    await expect(
      write(
        "BEGIN; SAVEPOINT b; INSERT INTO t VALUES (90, 'undone'); SAVEPOINT a; SAVEPOINT b; INSERT INTO t VALUES (91, 'undone'); RELEASE a; ROLLBACK TO b; COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
  });

  // SQLite folds only ASCII letters in savepoint names: "Ä" and "ä" are two
  // savepoints, so ROLLBACK TO "Ä" undoes the insert made after it.
  it("tells savepoint names apart that differ in non-ASCII case", async () => {
    const db = await connect();
    await expect(
      write(
        'BEGIN; SAVEPOINT "Ä"; INSERT INTO t VALUES (96, \'undone\'); SAVEPOINT "ä"; ROLLBACK TO "Ä"; COMMIT; INSERT INTO t VALUES (10, \'duplicate\');',
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
  });

  it("matches savepoint names in ASCII case and any quoting", async () => {
    const db = await connect();
    await expect(
      write(
        "BEGIN; SAVEPOINT 'MixedÄ'; INSERT INTO t VALUES (97, 'undone'); SAVEPOINT [other]; ROLLBACK TRANSACTION TO SAVEPOINT \"mixedÄ\"; COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
    const result = await write(
      "BEGIN; INSERT INTO t VALUES (98, 'stays'); SAVEPOINT `S\"q`; INSERT INTO t VALUES (99, 'undone'); ROLLBACK TO \"s\"\"Q\"; COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([10, 98]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it("follows a ROLLBACK and a ROLLBACK TO behind a comment", async () => {
    const db = await connect();
    await expect(
      write(
        "BEGIN; INSERT INTO t VALUES (100, 'undone'); /* undo */ ROLLBACK; INSERT INTO t VALUES (10, 'duplicate');",
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    await expect(
      write(
        "BEGIN; SAVEPOINT a; INSERT INTO t VALUES (101, 'undone'); -- undo\nROLLBACK TO a; COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
  });

  // A leading PRAGMA keeps the script out of the savepoint RapiDB runs
  // other scripts in, so each statement commits on its own.
  it("does not count a CREATE TABLE IF NOT EXISTS that found the table as work", async () => {
    const db = await connect();
    await expect(
      write(
        "PRAGMA user_version; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, val TEXT); INSERT INTO missing_zz VALUES (1);",
      ),
    ).rejects.toThrow(/no such table: missing_zz/);
    expect(ids(db)).toEqual([10]);
  });

  it("counts a CREATE TABLE IF NOT EXISTS that created the table as committed work", async () => {
    const db = await connect();
    const result = await write(
      "PRAGMA user_version; CREATE TABLE IF NOT EXISTS created_zz (x); INSERT INTO missing_zz VALUES (1);",
    );
    expect(
      db.all("SELECT name FROM sqlite_master WHERE name = 'created_zz'"),
    ).toHaveLength(1);
    expect(result.writeReport?.status).toBe("partial");
  });

  it("counts a DROP TABLE IF EXISTS in a committed transaction only when it dropped one", async () => {
    const db = await connect();
    db.exec("CREATE TABLE dropped_zz (x)");
    const result = await write(
      "BEGIN; DROP TABLE IF EXISTS nothing_zz; DROP TABLE IF EXISTS dropped_zz; COMMIT; INSERT INTO missing_zz VALUES (1);",
    );
    expect(
      db.all("SELECT name FROM sqlite_master WHERE name = 'dropped_zz'"),
    ).toHaveLength(0);
    expect(result.writeReport?.status).toBe("partial");
    await expect(
      write(
        "BEGIN; DROP TABLE IF EXISTS nothing_zz; COMMIT; INSERT INTO missing_zz VALUES (1);",
      ),
    ).rejects.toThrow(/no such table: missing_zz/);
  });

  // TEMP objects live only in the session, which the MCP write worker
  // discards: changes to them are not durable work.
  it.each([
    "PRAGMA user_version; CREATE TEMP TABLE stage (id); INSERT INTO stage VALUES (5); INSERT INTO t VALUES (10, 'duplicate');",
    "PRAGMA user_version; CREATE TEMPORARY TABLE stage (id); INSERT INTO temp.stage VALUES (5); UPDATE \"TEMP\".stage SET id = 6; DELETE FROM stage; CREATE TEMP VIEW sv AS SELECT 1; DROP TABLE stage; INSERT INTO t VALUES (10, 'duplicate');",
    "BEGIN; CREATE TEMP TABLE stage (id); INSERT INTO stage VALUES (5); COMMIT; INSERT INTO t VALUES (10, 'duplicate');",
    "PRAGMA user_version; CREATE TEMP TABLE stage (id); WITH v(x) AS (SELECT 5) INSERT INTO stage SELECT x FROM v; INSERT OR FAIL INTO stage VALUES (6); INSERT INTO t VALUES (10, 'duplicate');",
    "PRAGMA user_version; CREATE TEMP TABLE stage (id UNIQUE); INSERT OR FAIL INTO stage VALUES (1), (1);",
  ])("reports nothing committed when only TEMP objects changed: %s", async (script) => {
    const db = await connect();
    await expect(write(script)).rejects.toThrow(/UNIQUE constraint failed/);
    expect(ids(db)).toEqual([10]);
  });

  it("counts work a TEMP trigger did on a durable table as committed", async () => {
    const db = await connect();
    const result = await write(
      "PRAGMA user_version; CREATE TEMP TABLE stage (id); CREATE TEMP TRIGGER stage_copy AFTER INSERT ON stage BEGIN INSERT INTO main.t VALUES (NEW.id, 'copied'); END; INSERT INTO stage VALUES (5); INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([5, 10]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it("counts an insert into a durable table a TEMP table of another name does not shadow", async () => {
    const db = await connect();
    const result = await write(
      "PRAGMA user_version; CREATE TEMP TABLE stage (id); INSERT INTO t VALUES (6, 'stays'); INSERT INTO t VALUES (10, 'duplicate');",
    );
    expect(ids(db)).toEqual([6, 10]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it.each([
    ["PRAGMA user_version = 42;", "user_version", 42],
    ["BEGIN; PRAGMA application_id = 7; COMMIT;", "application_id", 7],
    ["PRAGMA main.user_version(5);", "user_version", 5],
    // Every spelling of the name SQLite's tokenizer accepts.
    ["PRAGMA 'user_version'=13;", "user_version", 13],
    ['PRAGMA "user_version" = 14;', "user_version", 14],
    ["PRAGMA [user_version]=15;", "user_version", 15],
    ["PRAGMA `user_version`=16;", "user_version", 16],
    ["PRAGMA 'main'.'user_version' = 17;", "user_version", 17],
    ['PRAGMA "main" . [user_version](18);', "user_version", 18],
    [
      "PRAGMA /* c */ main /* c */ . -- x\n user_version /* c */ = 19;",
      "user_version",
      19,
    ],
    ["PRAGMA 'USER_Version' = 20;", "user_version", 20],
    ["/* lead */ PRAGMA 'application_id' = 21;", "application_id", 21],
  ])("reports an unknown outcome after a persistent %s", async (pragma, name, value) => {
    const db = await connect();
    const result = await write(`${pragma} INSERT INTO missing_zz VALUES (1);`);
    expect(db.get(`PRAGMA ${name}`)).toEqual({ [name]: value });
    expect(result.error).toMatch(/no such table: missing_zz/);
    expect(result.writeReport?.status).toBe("unknown");
  });

  it("keeps the unknown report and rolls back a transaction the failing statement left open", async () => {
    const db = await connect();
    const result = await write(
      "PRAGMA user_version = 3; BEGIN; INSERT INTO t VALUES (95, 'undone'); INSERT INTO missing_zz VALUES (1);",
    );
    expect(result.writeReport?.status).toBe("unknown");
    expect(db.inTransaction).toBe(false);
    expect(ids(db)).toEqual([10]);
  });

  // REINDEX rebuilds indexes without changing what they hold: with none to
  // rebuild it did nothing, and otherwise its reply does not say.
  it("does not count a REINDEX without a persistent index as work", async () => {
    await connect();
    await expect(write("REINDEX; SELECT * FROM missing_zz;")).rejects.toThrow(
      /no such table: missing_zz/,
    );
  });

  it("reports an unknown outcome after a REINDEX that had indexes to rebuild", async () => {
    const db = await connect();
    db.exec("CREATE INDEX t_val ON t (val)");
    const result = await write("REINDEX; SELECT * FROM missing_zz;");
    expect(result.writeReport?.status).toBe("unknown");
    // A ROLLBACK undoes it.
    await expect(
      write("BEGIN; REINDEX t; ROLLBACK; SELECT * FROM missing_zz;"),
    ).rejects.toThrow(/no such table: missing_zz/);
    // A COMMIT keeps whatever it did.
    const committed = await write(
      "BEGIN; REINDEX t; COMMIT; SELECT * FROM missing_zz;",
    );
    expect(committed.writeReport?.status).toBe("unknown");
    // ROLLBACK TO undoes only what came after the savepoint.
    const kept = await write(
      "BEGIN; REINDEX t; SAVEPOINT s; ROLLBACK TO s; COMMIT; SELECT * FROM missing_zz;",
    );
    expect(kept.writeReport?.status).toBe("unknown");
  });

  // ANALYZE creates sqlite_stat1 the first time, a schema change; after that
  // it rewrites the statistics, which may come out the same.
  it("counts an ANALYZE that created sqlite_stat1 as work, and a later one as possible work", async () => {
    const db = await connect();
    db.exec("CREATE INDEX t_val ON t (val)");
    const first = await write("ANALYZE; SELECT * FROM missing_zz;");
    expect(
      db.all("SELECT name FROM sqlite_master WHERE name = 'sqlite_stat1'"),
    ).toHaveLength(1);
    expect(first.writeReport?.status).toBe("partial");
    const again = await write("ANALYZE; SELECT * FROM missing_zz;");
    expect(again.writeReport?.status).toBe("unknown");
  });

  it("counts a VACUUM, which rewrites the database and its schema version, as work", async () => {
    await connect();
    const result = await write("VACUUM; SELECT * FROM missing_zz;");
    expect(result.writeReport?.status).toBe("partial");
  });

  it("reports 0 affected rows when every statement changed no row", async () => {
    const db = await connect();
    const result = await write(
      "INSERT OR IGNORE INTO t VALUES (10, 'ignored'); UPDATE t SET val = 'x' WHERE id = 9999;",
    );
    expect(ids(db)).toEqual([10]);
    expect(result.error).toBeUndefined();
    expect(result.affectedRows).toBe(0);
  });

  it("reports the DML count when a later SELECT returns rows", async () => {
    const db = await connect();
    const result = await write(
      "INSERT INTO t VALUES (80, 'new'); SELECT id FROM t WHERE id = 80;",
    );
    expect(ids(db)).toEqual([10, 80]);
    expect(result.error).toBeUndefined();
    expect(result.rows).toHaveLength(1);
    expect(result.affectedRows).toBe(1);
  });
});
