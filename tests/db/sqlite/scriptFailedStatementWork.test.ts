import { afterEach, describe, expect, it } from "vitest";
import { SQLiteCoreDriver } from "../../../src/extension/dbDrivers/sqliteCore";
import type { SQLiteDatabase } from "../../../src/extension/dbDrivers/sqliteRuntime";

// A script with a statement RapiDB does not run in a savepoint (PRAGMA) runs
// each statement on its own. INSERT OR FAIL keeps the rows it inserted
// before the conflict, so the failing statement itself committed work.
describe("SQLite script whose failing statement committed rows of its own", () => {
  const driver = new SQLiteCoreDriver({
    id: "script-failed-statement-work",
    name: "Script failed statement work",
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
    db.exec("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    return db;
  }

  it("reports a partial outcome when INSERT OR FAIL kept rows before the conflict", async () => {
    const db = await connect();
    const result = await driver.query(
      "PRAGMA user_version; INSERT OR FAIL INTO items VALUES (44),(44),(45);",
      undefined,
      { ownSession: true },
    );
    expect(db.all("SELECT id FROM items")).toEqual([{ id: 44 }]);
    expect(result).toMatchObject({
      error: expect.stringContaining("UNIQUE constraint failed"),
      serverReportedError: true,
      failedStatement: { number: 2, of: 2 },
      writeReport: { status: "partial", counts: { completedStatements: 1 } },
    });
    expect(result.writeReport?.summary).toMatch(/statement 2.*kept/i);
  });

  it("still throws the error when the failing statement changed nothing", async () => {
    const db = await connect();
    db.exec("INSERT INTO items VALUES (1)");
    await expect(
      driver.query(
        "PRAGMA user_version; INSERT OR FAIL INTO items VALUES (1),(2);",
        undefined,
        { ownSession: true },
      ),
    ).rejects.toThrow(/UNIQUE constraint failed/);
    expect(db.all("SELECT id FROM items")).toEqual([{ id: 1 }]);
  });

  // RAISE(ABORT) undoes the statement's own changes, also those its
  // triggers made, although total_changes() counted them.
  it("does not claim kept changes when a trigger aborted the failing statement", async () => {
    const db = await connect();
    db.exec(
      "CREATE TABLE audit (id INTEGER); CREATE TRIGGER items_abort AFTER INSERT ON items BEGIN INSERT INTO audit VALUES (NEW.id); SELECT RAISE(ABORT, 'refused'); END;",
    );
    const outcome = await driver
      .query("PRAGMA user_version; INSERT INTO items VALUES (46);", undefined, {
        ownSession: true,
      })
      .then(
        (result) => ({ result, error: undefined }),
        (error: unknown) => ({ result: undefined, error }),
      );
    expect(db.all("SELECT id FROM items")).toEqual([]);
    expect(db.all("SELECT id FROM audit")).toEqual([]);
    // RAISE(FAIL) would have kept the rows; the error does not say which.
    expect(outcome.result?.writeReport?.status).toBe("unknown");
    expect(outcome.result?.writeReport?.summary).not.toMatch(/kept/i);
    expect(outcome.result?.error).toMatch(/refused/);
  });

  it("does not claim kept changes when INSERT OR FAIL fails on a trigger's RAISE(ABORT)", async () => {
    const db = await connect();
    db.exec(
      "CREATE TABLE audit (id INTEGER); CREATE TRIGGER items_abort AFTER INSERT ON items WHEN NEW.id = 48 BEGIN INSERT INTO audit VALUES (NEW.id); SELECT RAISE(ABORT, 'refused'); END;",
    );
    const result = await driver
      .query(
        "PRAGMA user_version; INSERT OR FAIL INTO items VALUES (47),(48);",
        undefined,
        { ownSession: true },
      )
      .catch(() => undefined);
    expect(db.all("SELECT id FROM items")).toEqual([]);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  // An UPSERT's DO UPDATE always resolves conflicts with ABORT, which undoes
  // the whole INSERT OR FAIL, the rows it inserted and their triggers' work.
  it("does not claim kept changes when an UPSERT's DO UPDATE failed", async () => {
    const db = await connect();
    db.exec(
      "ALTER TABLE items ADD COLUMN code TEXT; CREATE UNIQUE INDEX items_code ON items(code); CREATE TABLE audit (id INTEGER); CREATE TRIGGER items_audit AFTER INSERT ON items BEGIN INSERT INTO audit VALUES (NEW.id); END; INSERT INTO items VALUES (1, 'a');",
    );
    db.exec("DELETE FROM audit");
    const outcome = await driver
      .query(
        "PRAGMA user_version; INSERT OR FAIL INTO items VALUES (2, 'b'), (1, 'x') ON CONFLICT(id) DO UPDATE SET code = 'b';",
        undefined,
        { ownSession: true },
      )
      .then(
        (result) => ({ result, error: undefined }),
        (error: unknown) => ({ result: undefined, error }),
      );
    expect(db.all("SELECT id, code FROM items")).toEqual([
      { id: 1, code: "a" },
    ]);
    expect(db.all("SELECT id FROM audit")).toEqual([]);
    expect(outcome.result?.writeReport?.status).toBe("unknown");
    expect(outcome.result?.writeReport?.summary).not.toMatch(/kept the/i);
  });

  it("does not claim kept changes for an UPSERT without triggers", async () => {
    const db = await connect();
    db.exec(
      "ALTER TABLE items ADD COLUMN code TEXT; CREATE UNIQUE INDEX items_code ON items(code); INSERT INTO items VALUES (1, 'a');",
    );
    const outcome = await driver
      .query(
        "PRAGMA user_version; INSERT OR FAIL INTO items VALUES (2, 'b'), (1, 'x') ON CONFLICT(id) DO UPDATE SET code = 'b';",
        undefined,
        { ownSession: true },
      )
      .then(
        (result) => ({ result, error: undefined }),
        (error: unknown) => ({ result: undefined, error }),
      );
    expect(db.all("SELECT id, code FROM items")).toEqual([
      { id: 1, code: "a" },
    ]);
    // The DO UPDATE itself hit the UNIQUE index: the error is thrown, or
    // returned with an unknown outcome, never a claim of kept changes.
    expect(
      outcome.error instanceof Error
        ? outcome.error.message
        : outcome.result?.error,
    ).toMatch(/UNIQUE constraint failed: items\.code/);
    expect(outcome.result?.writeReport?.status ?? "unknown").toBe("unknown");
    expect(outcome.result?.writeReport?.summary ?? "").not.toMatch(/kept the/i);
  });

  // ON UPDATE CASCADE reaches the child's trigger, whose UPSERT aborts the
  // whole statement, the parent's update and the cascade's included.
  it("does not claim kept changes when an UPDATE OR FAIL cascades to a child with triggers", async () => {
    const db = await connect();
    db.exec(`
      PRAGMA foreign_keys = ON;
      CREATE TABLE parent (id INTEGER PRIMARY KEY);
      CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON UPDATE CASCADE);
      CREATE TABLE audit (id INTEGER PRIMARY KEY, code TEXT UNIQUE);
      CREATE TABLE seen (id INTEGER);
      INSERT INTO parent VALUES (1);
      INSERT INTO child VALUES (1, 1);
      INSERT INTO audit VALUES (1, 'a'), (2, 'dup');
      CREATE TRIGGER child_audit AFTER UPDATE ON child BEGIN
        INSERT INTO seen VALUES (NEW.parent_id);
        INSERT INTO audit VALUES (1, 'b') ON CONFLICT(id) DO UPDATE SET code = 'dup';
      END;
    `);
    const outcome = await driver
      .query(
        "PRAGMA user_version; UPDATE OR FAIL parent SET id = 10 WHERE id = 1;",
        undefined,
        { ownSession: true },
      )
      .then(
        (result) => ({ result, error: undefined }),
        (error: unknown) => ({ result: undefined, error }),
      );
    expect(db.all("SELECT id FROM parent")).toEqual([{ id: 1 }]);
    expect(db.all("SELECT parent_id FROM child")).toEqual([{ parent_id: 1 }]);
    expect(db.all("SELECT id FROM seen")).toEqual([]);
    expect(outcome.result?.error).toMatch(/UNIQUE constraint failed/);
    expect(outcome.result?.writeReport?.status).toBe("unknown");
    expect(outcome.result?.writeReport?.summary).not.toMatch(/kept the/i);
  });

  // An UPDATE fires only ON UPDATE actions.
  it("still reports kept rows for UPDATE OR FAIL whose referencing keys take no update action", async () => {
    const db = await connect();
    db.exec(`
      PRAGMA foreign_keys = ON;
      CREATE TABLE child (id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES items(id) ON DELETE CASCADE);
      CREATE TABLE child2 (id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES items(id) ON UPDATE RESTRICT);
      CREATE TABLE other (id INTEGER);
      CREATE TRIGGER other_t AFTER INSERT ON other BEGIN SELECT 1; END;
      ALTER TABLE items ADD COLUMN code TEXT;
      CREATE UNIQUE INDEX items_code ON items(code);
      INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');
    `);
    const result = await driver.query(
      "PRAGMA user_version; UPDATE OR FAIL items SET code = 'z' WHERE id IN (1, 2);",
      undefined,
      { ownSession: true },
    );
    expect(db.all("SELECT code FROM items ORDER BY id")).toEqual([
      { code: "z" },
      { code: "b" },
      { code: "c" },
    ]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it("does not claim kept changes for UPDATE OR FAIL of a table ON UPDATE SET NULL children reference", async () => {
    const db = await connect();
    db.exec(`
      PRAGMA foreign_keys = ON;
      CREATE TABLE child (id INTEGER PRIMARY KEY, item_id INTEGER REFERENCES items(id) ON UPDATE SET NULL);
      ALTER TABLE items ADD COLUMN code TEXT;
      CREATE UNIQUE INDEX items_code ON items(code);
      INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c');
    `);
    const result = await driver.query(
      "PRAGMA user_version; UPDATE OR FAIL items SET code = 'z' WHERE id IN (1, 2);",
      undefined,
      { ownSession: true },
    );
    expect(result.writeReport?.status).toBe("unknown");
  });

  // A trigger's own UPSERT can abort the whole statement under OR FAIL.
  it("does not claim kept changes for INSERT OR FAIL on a table with triggers", async () => {
    const db = await connect();
    db.exec(
      "CREATE TABLE audit (id INTEGER PRIMARY KEY, code TEXT UNIQUE); INSERT INTO audit VALUES (2, 'x'), (9, 'dup'); CREATE TRIGGER items_audit AFTER INSERT ON items BEGIN INSERT INTO audit VALUES (NEW.id, 'n' || NEW.id) ON CONFLICT(id) DO UPDATE SET code = 'dup'; END;",
    );
    const result = await driver
      .query(
        "PRAGMA user_version; INSERT OR FAIL INTO main.items VALUES (1), (2);",
        undefined,
        { ownSession: true },
      )
      .catch(() => undefined);
    expect(db.all("SELECT id FROM items")).toEqual([]);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("still reports kept rows for a quoted, schema-qualified table without triggers", async () => {
    const db = await connect();
    db.exec(
      "CREATE TABLE other (id INTEGER); CREATE TRIGGER other_t AFTER INSERT ON other BEGIN SELECT 1; END;",
    );
    const result = await driver.query(
      'PRAGMA user_version; INSERT OR FAIL INTO "main"."items" VALUES (44),(44);',
      undefined,
      { ownSession: true },
    );
    expect(db.all("SELECT id FROM items")).toEqual([{ id: 44 }]);
    expect(result.writeReport?.status).toBe("partial");
  });
});
