import fs, { renameSync } from "node:fs";
import {
  access,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isMutationNotExecutedError } from "../../../src/extension/dbDrivers/mutationExecutionState";
import { isQueryNotSent } from "../../../src/extension/dbDrivers/queryOutcomeMarks";
import { SQLiteDriver } from "../../../src/extension/dbDrivers/sqlite";
import { SQLiteCoreDriver } from "../../../src/extension/dbDrivers/sqliteCore";
import {
  openFiles,
  sqliteFileAtPath,
  sqliteFileIdentity,
} from "../../../src/extension/dbDrivers/sqliteFileIdentity";
import {
  createDriverTimeoutSettingsSnapshot,
  createTimeoutAwareDriver,
} from "../../../src/extension/dbDrivers/timeout";
import type { QueryExecutionOptions } from "../../../src/extension/dbDrivers/types";
import { resetSQLiteInstallerForTests } from "../../../src/extension/utils/sqliteInstaller";
import type { ConnectionConfig } from "../../../src/shared/connectionConfig";
import { createProjectTempDir } from "../../runtime/tempDirectories";

interface SqliteHandle {
  exec(sql: string): unknown;
  pragma(source: string, options?: object): unknown;
  prepare(sql: string): { get(): unknown };
  close(): void;
}
const Database = createRequire(import.meta.url)("better-sqlite3") as {
  new (path: string, options?: { readonly?: boolean }): SqliteHandle;
  prototype: SqliteHandle;
};

const CPU_SUM =
  "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<100000000) SELECT sum(x) FROM n";
const drivers: SQLiteDriver[] = [];
async function createDriver(
  filePath?: string,
  readOnly = false,
  operationTimeoutSeconds = 1,
) {
  const directory = await createProjectTempDir("sqlite-worker-execution");
  const config: ConnectionConfig = {
    id: "worker",
    name: "Worker",
    type: "sqlite",
    filePath: filePath ?? join(directory, "db.sqlite"),
    readOnly,
  };
  const driverSettings = () =>
    createDriverTimeoutSettingsSnapshot({
      connectionTimeoutSeconds: 1,
      dbOperationTimeoutSeconds: operationTimeoutSeconds,
    });
  const driver = createTimeoutAwareDriver(
    new SQLiteDriver(config, driverSettings),
    driverSettings,
  );
  drivers.push(driver);
  return driver;
}
async function value(driver: SQLiteDriver, sql: string) {
  return (await driver.query(sql)).rows[0]?.__col_0;
}
function workerPid(driver: SQLiteDriver): number | undefined {
  return (driver as unknown as { worker: { child?: { pid?: number } } }).worker
    .child?.pid;
}
function expectExited(pid: number | undefined) {
  if (pid === undefined) throw new Error("Expected a worker PID");
  expect(() => process.kill(pid, 0)).toThrow();
}
async function waitForSpawn(driver: SQLiteDriver) {
  for (let attempt = 0; attempt < 100 && !workerPid(driver); attempt++) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  return workerPid(driver);
}
function cancelQuery(driver: SQLiteDriver, requestToken: number) {
  return driver.cancelCurrentOperation({
    reason: "manual",
    operationName: "query",
    requestToken,
  });
}

afterEach(async () => {
  await Promise.all(drivers.splice(0).map((driver) => driver.disconnect()));
  resetSQLiteInstallerForTests();
});

describe("SQLite off-host execution", () => {
  it("rolls back DML when verification read-back is interrupted by abort", async () => {
    const driver = await createDriver();
    await driver.connect();
    await driver.query(
      "CREATE TABLE verification (id INTEGER PRIMARY KEY, amount INTEGER); INSERT INTO verification VALUES (1, 0)",
    );
    const columns = await driver.describeColumns("", "main", "verification");
    const amount = columns.find((column) => column.name === "amount");
    if (!amount) throw new Error("Expected amount column");
    const controller = new AbortController();
    const pending = driver.runTransaction(
      [
        {
          sql: "UPDATE verification SET amount = 9 WHERE id = 1",
          expectedAffectedRows: 1,
        },
      ],
      { signal: controller.signal, deadline: Date.now() + 10000 },
      {
        verifications: [
          {
            rowIndex: 0,
            sql: CPU_SUM,
            params: [],
            values: [{ column: amount, expectedValue: 9 }],
          },
        ],
      },
    );
    const rejected = expect(pending).rejects.toThrow(/cancelled.*rolled back/);
    await new Promise((resolve) => setTimeout(resolve, 100));
    controller.abort();
    await rejected;
    expect(driver.isConnected()).toBe(false);
    await driver.connect();
    expect(await value(driver, "SELECT amount FROM verification")).toBe(0);
  });

  it("applies hardCap and an earlier explicit deadline through the real worker", async () => {
    const directory = await createProjectTempDir("sqlite-query-deadline");
    const longSettings = () =>
      createDriverTimeoutSettingsSnapshot({
        connectionTimeoutSeconds: 1,
        dbOperationTimeoutSeconds: 10,
      });
    const driver = new SQLiteDriver(
      {
        id: "query-deadline",
        name: "Query deadline",
        type: "sqlite",
        filePath: join(directory, "db.sqlite"),
      },
      longSettings,
    );
    drivers.push(driver);
    await driver.connect();
    const result = await driver.query(
      "SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3",
      [],
      { hardCap: 2, deadline: Date.now() + 5_000 },
    );
    expect(result.rows.map((row) => row.__col_0)).toEqual([1, 2]);
    expect(result.truncated).toBe(true);
    const pid = workerPid(driver);
    const start = Date.now();
    const error = await driver
      .query(CPU_SUM, [], {
        hardCap: 1,
        deadline: start + 200,
      })
      .then(
        () => {
          throw new Error("Expected query to time out");
        },
        (failure: unknown) => failure,
      );
    expect(error).toMatchObject({
      name: "DriverTimeoutError",
      timeoutMs: expect.any(Number),
      code: "OUTCOME_UNKNOWN",
      executionState: "unknown",
      message: expect.stringMatching(
        /timed out at its deadline.*connection is closed/,
      ),
    });
    expect((error as { timeoutMs: number }).timeoutMs).toBeGreaterThan(0);
    expect((error as { timeoutMs: number }).timeoutMs).toBeLessThanOrEqual(200);
    expect(Date.now() - start).toBeLessThan(3_000);
    expectExited(pid);
  });

  it("targets queued/active query tokens without cancelling unrelated or newer work", async () => {
    const driver = await createDriver();
    await driver.connect();
    const pid = workerPid(driver);
    const active = expect(
      driver.query(CPU_SUM, [], { requestToken: 21 }),
    ).rejects.toThrow(/cancelled.*session state are lost/);
    const queued = expect(
      driver.query("SELECT 2", [], { requestToken: 22 }),
    ).rejects.toThrow(/cancelled/);
    await cancelQuery(driver, 22);
    await queued;
    expect(driver.isConnected()).toBe(true);
    await cancelQuery(driver, 123);
    expect(driver.isConnected()).toBe(true);
    await cancelQuery(driver, 21);
    await active;
    expectExited(pid);
    await driver.connect();
    const newer = driver.query("SELECT 3", [], { requestToken: 23 });
    await cancelQuery(driver, 21);
    expect((await newer).rows[0].__col_0).toBe(3);
  });

  it("serializes concurrent metadata, DDL and transactions on the same ATTACH/session/memory handle", async () => {
    const driver = await createDriver(":memory:");
    await driver.connect();
    await driver.query("ATTACH ':memory:' AS attached");
    const operations = [
      driver.query(
        "CREATE TABLE attached.data (value INTEGER); INSERT INTO attached.data VALUES(1)",
      ),
      driver.runTransaction([
        {
          sql: "UPDATE attached.data SET value=value+1",
          expectedAffectedRows: 1,
        },
      ]),
      driver.describeColumns("attached", "attached", "data"),
      driver.getCreateTableDDL("attached", "attached", "data"),
      driver.query(
        "CREATE TEMP TABLE temporary (value BLOB); INSERT INTO temporary VALUES(x'0102')",
      ),
      driver.query("SELECT value FROM attached.data"),
    ];
    const results = await Promise.all(operations);
    expect(results[2]).toEqual([
      expect.objectContaining({ name: "value", category: "integer" }),
    ]);
    expect(results[3]).toContain("CREATE TABLE data");
    const selected = results[5] as Awaited<ReturnType<SQLiteDriver["query"]>>;
    expect(selected.rows[0].__col_0).toBe(2);
    expect((await driver.listDatabases()).map((entry) => entry.name)).toContain(
      "attached",
    );
    expect(
      Buffer.isBuffer(await value(driver, "SELECT value FROM temporary")),
    ).toBe(true);
    await expect(
      driver.query("BEGIN; UPDATE attached.data SET value=8"),
    ).rejects.toThrow(/unfinished SQLite transaction.*rolled back/i);
    expect(await value(driver, "SELECT value FROM attached.data")).toBe(2);
    const explicit = await driver.query(
      "BEGIN; UPDATE attached.data SET value=8; SELECT value FROM attached.data; ROLLBACK",
    );
    expect(explicit.rows[0].__col_0).toBe(8);
    expect(await value(driver, "SELECT value FROM attached.data")).toBe(2);
  });

  it("reports lost memory and never silently recreates it for mutations or reconnect", async () => {
    const driver = await createDriver(":memory:");
    await driver.connect();
    await driver.query("CREATE TABLE data (value INTEGER)");
    const query = expect(
      driver.query(CPU_SUM, [], { requestToken: 31 }),
    ).rejects.toThrow(/in-memory databases are lost/);
    await cancelQuery(driver, 31);
    await query;
    await expect(
      driver.runTransaction([{ sql: "INSERT INTO data VALUES(1)" }]),
    ).rejects.toMatchObject({
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      message: expect.stringMatching(/connection is closed/),
    });
    await expect(driver.connect()).rejects.toThrow(
      /Create a new connection explicitly/,
    );
  });

  it("reports a damaged page by its own error and keeps the session", async () => {
    const directory = await createProjectTempDir("sqlite-damaged");
    const path = join(directory, "db.sqlite");
    const driver = await createDriver(path);
    await driver.connect();
    await driver.query(
      "CREATE TABLE good (id INTEGER PRIMARY KEY); INSERT INTO good VALUES (1); CREATE TABLE bad (id INTEGER PRIMARY KEY, v TEXT); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO bad SELECT i, hex(zeroblob(50)) FROM n",
    );
    await driver.disconnect();
    const bytes = await readFile(path);
    await writeFile(path, bytes.fill(0xee, 8 * 4096, 9 * 4096));
    await driver.connect();
    await expect(driver.query("SELECT count(*) FROM bad")).rejects.toThrow(
      "database disk image is malformed",
    );
    await expect(
      driver.query("INSERT INTO good VALUES (2); DELETE FROM bad"),
    ).rejects.toThrow("database disk image is malformed");
    expect((await driver.query("SELECT id FROM good")).rows).toEqual([
      { __col_0: 1 },
    ]);
  });

  it("cleans up worker startup/open errors and can reconnect after correcting them", async () => {
    const driver = await createDriver();
    const workerPath = process.env.RAPIDB_SQLITE_WORKER_PATH;
    if (!workerPath) throw new Error("Missing test worker bundle");
    vi.stubEnv("RAPIDB_SQLITE_WORKER_PATH", join(workerPath, "missing.js"));
    const rejected = expect(driver.connect()).rejects.toThrow(/process exited/);
    const pid = await waitForSpawn(driver);
    await rejected;
    expectExited(pid);
    expect(driver.isConnected()).toBe(false);
    vi.stubEnv("RAPIDB_SQLITE_WORKER_PATH", workerPath);
    await driver.connect();
    expect(await value(driver, "SELECT 1")).toBe(1);

    const directory = await createProjectTempDir("sqlite-open-error");
    const bad = await createDriver(join(directory, "missing.sqlite"), true);
    await expect(bad.connect()).rejects.toThrow(/failed to open.*read-only/);
    expect(bad.isConnected()).toBe(false);
    expect(workerPid(bad)).toBeUndefined();
  });
});

// Windows refuses to replace or delete an open database file.
describe.skipIf(process.platform === "win32")(
  "SQLite file replaced while it is open",
  () => {
    /** An open database with one row, and another file with a different row. */
    async function openWithBackup(journalMode: "WAL" | "DELETE") {
      const directory = await createProjectTempDir("sqlite-replaced-file");
      const path = join(directory, "db.sqlite");
      const backup = join(directory, "backup.sqlite");
      const driver = await createDriver(path, false, 10);
      await driver.connect();
      await driver.query(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'backup')",
      );
      await driver.query(`VACUUM INTO '${backup}'`);
      await driver.query(`PRAGMA journal_mode = ${journalMode}`);
      await driver.query("UPDATE t SET v = 'current'");
      return { driver, directory, path, backup };
    }
    const update = {
      sql: "UPDATE t SET v = 'edited' WHERE id = 1",
      expectedAffectedRows: 1,
    };

    it.each([
      "WAL",
      "DELETE",
    ] as const)("sends nothing to the old file in %s mode until the connection is opened again", async (journalMode) => {
      const { driver, path, backup } = await openWithBackup(journalMode);
      await rename(backup, path);
      await rm(`${path}-wal`, { force: true });
      await rm(`${path}-shm`, { force: true });

      const edit = await driver.runTransaction([update]).catch((e) => e);
      expect(isMutationNotExecutedError(edit)).toBe(true);
      for (const operation of [
        () => driver.query("SELECT v FROM t"),
        () => driver.query(update.sql),
        () => driver.describeColumns("", "main", "t"),
      ]) {
        const error = await operation().catch((e: unknown) => e);
        expect(isQueryNotSent(error)).toBe(true);
        expect(String(error)).toContain("Another file is now at the path");
      }
      await driver.query(`VACUUM INTO '${path}.old'`);

      await driver.disconnect();
      await driver.connect();
      expect(await value(driver, "SELECT v FROM t")).toBe("backup");
      await driver.runTransaction([update]);
      expect(await value(driver, "SELECT v FROM t")).toBe("edited");
    });

    it("lets the data of a deleted or moved file be read and saved, but not changed", async () => {
      const { driver, directory, path } = await openWithBackup("WAL");
      await rename(path, `${path}.moved`);
      await expect(driver.query(update.sql)).rejects.toThrow(
        /deleted or moved.*Put the file back/,
      );
      const edit = await driver.runTransaction([update]).catch((e) => e);
      expect(isMutationNotExecutedError(edit)).toBe(true);
      expect(await value(driver, "SELECT v FROM t")).toBe("current");
      const rescue = join(directory, "rescue.sqlite");
      await driver.query(`VACUUM INTO '${rescue}'`);
      const copy = await createDriver(rescue, true, 10);
      await copy.connect();
      expect(await value(copy, "SELECT v FROM t")).toBe("current");

      await rename(`${path}.moved`, path);
      await driver.runTransaction([update]);
      expect(await value(driver, "SELECT v FROM t")).toBe("edited");
    });

    it("does not report success for a write that ended on the old file", async () => {
      const { driver, path, backup } = await openWithBackup("DELETE");
      const write = driver
        .query(
          "INSERT INTO t WITH RECURSIVE n(x) AS (VALUES(2) UNION ALL SELECT x+1 FROM n WHERE x<400000) SELECT x, 'new' FROM n",
        )
        .catch((error: unknown) => error);
      await vi.waitFor(() => access(`${path}-journal`), { interval: 1 });
      await rename(backup, path);
      const error = await write;
      expect(error).toMatchObject({
        name: "SQLiteFileLeftError",
        executionState: "unknown",
        message: expect.stringContaining("went to the old file"),
      });
      expect(isQueryNotSent(error)).toBe(false);
    });

    it("refuses only the attached database whose file was replaced", async () => {
      const { driver, directory, backup } = await openWithBackup("WAL");
      const attached = join(directory, "attached.sqlite");
      await driver.query(`VACUUM INTO '${attached}'`);
      await driver.query(`ATTACH '${attached}' AS extra`);
      const sqliteAttachmentTarget =
        await driver.getSQLiteAttachmentTarget("extra");
      const edit = { ...update, sql: "UPDATE extra.t SET v = 'edited'" };
      const scope = { sqliteAttachmentTarget };
      await driver.runTransaction([edit], undefined, scope);

      await rename(backup, attached);
      const error = await driver
        .runTransaction([edit], undefined, scope)
        .catch((e: unknown) => e);
      expect(isMutationNotExecutedError(error)).toBe(true);
      expect(String(error)).toContain("ATTACH the current file");
      expect(await value(driver, "SELECT v FROM t")).toBe("current");
      await driver.query("DETACH extra");
    });

    /** Runs a step in the middle of opening, where SQLite can wait for a lock. */
    function whileOpening(...steps: (() => void)[]) {
      const pragma = Database.prototype.pragma;
      return vi
        .spyOn(Database.prototype, "pragma")
        .mockImplementation(function (this: SqliteHandle, ...args) {
          if (args[0] === "schema_version") steps.shift()?.();
          return pragma.apply(this, args);
        });
    }
    function createFile(path: string, value: string) {
      const db = new Database(path);
      db.exec(`CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('${value}')`);
      db.close();
      return path;
    }

    it("opens the current file when it was replaced while opening", async () => {
      const directory = await createProjectTempDir("sqlite-replaced-opening");
      const path = createFile(join(directory, "db.sqlite"), "old");
      const next = createFile(join(directory, "next.sqlite"), "reviewed");
      const replace = () => renameSync(next, path);
      const reviewed = new SQLiteCoreDriver({
        filePath: path,
        expectedFileIdentity: sqliteFileIdentity(path),
      } as never);
      const driver = new SQLiteCoreDriver({ filePath: path } as never);
      const opening = whileOpening(replace, replace);
      try {
        // An MCP write goes only to the file its user confirmed.
        await expect(reviewed.connect()).rejects.toThrow(/file changed before/);
        createFile(next, "new");
        await driver.connect();
        expect((await driver.query("SELECT v FROM t")).rows).toEqual([
          { __col_0: "new" },
        ]);
        expect(driver.fileChange()).toBeUndefined();
      } finally {
        opening.mockRestore();
        await driver.disconnect();
      }
    });

    it.each([
      ["deleted", (path: string) => renameSync(path, `${path}.moved`)],
      [
        "replaced again and again",
        (path: string) => {
          const { size } = fs.statSync(path);
          renameSync(path, `${path}.${size}`);
          createFile(path, "x".repeat(size));
        },
      ],
    ])("does not connect to a file that is %s while opening", async (_label, change) => {
      const directory = await createProjectTempDir("sqlite-changed-opening");
      const path = createFile(join(directory, "db.sqlite"), "old");
      const driver = new SQLiteCoreDriver({ filePath: path } as never);
      const step = () => change(path);
      const opening = whileOpening(step, step, step);
      try {
        await expect(driver.connect()).rejects.toThrow(
          /(deleted|replaced, deleted) or moved while it was being opened/,
        );
        expect(driver.isConnected()).toBe(false);
      } finally {
        opening.mockRestore();
      }
    });

    it("follows the last of several replacements that look alike", async () => {
      const directory = await createProjectTempDir("sqlite-alike-opening");
      const [path, second, third] = ["1st", "2nd", "3rd"].map((value) => {
        const file = createFile(join(directory, `${value}.sqlite`), value);
        fs.utimesSync(file, 1_700_000_000, 1_700_000_000);
        return file;
      });
      const driver = new SQLiteCoreDriver({ filePath: path } as never);
      const opening = whileOpening(
        () => renameSync(second, path),
        () => renameSync(third, path),
      );
      try {
        await driver.connect();
        expect((await driver.query("SELECT v FROM t")).rows).toEqual([
          { __col_0: "3rd" },
        ]);
        await rename(path, second);
        expect(driver.fileChange()).toBe("missing");
      } finally {
        opening.mockRestore();
        await driver.disconnect();
      }
    });

    it("does not connect to a file that only passed by, nor to an empty one in the place of a file that left", async () => {
      const directory = await createProjectTempDir("sqlite-passing-file");
      const path = join(directory, "db.sqlite");
      const passing = createFile(join(directory, "passing.sqlite"), "old");
      const driver = new SQLiteCoreDriver({ filePath: path } as never);
      const appear = vi.fn().mockImplementationOnce(() => {
        renameSync(passing, path);
      });
      const opening = whileOpening(() => renameSync(path, passing));
      try {
        await expect(driver.connect(appear)).rejects.toThrow(
          /deleted or moved while it was being opened/,
        );
      } finally {
        opening.mockRestore();
      }

      await rename(passing, path);
      const { existsSync } = fs;
      // better-sqlite3 looks at the folder right before SQLite opens the file.
      const folderCheck = vi
        .spyOn(fs, "existsSync")
        .mockImplementation((at) => {
          if (at === directory && existsSync(path)) renameSync(path, passing);
          return existsSync(at);
        });
      try {
        await expect(driver.connect()).rejects.toThrow(/An empty file is now/);
        expect(driver.isConnected()).toBe(false);
      } finally {
        folderCheck.mockRestore();
      }
    });

    it("opens a file whose number the file system changes all the time", async () => {
      const directory = await createProjectTempDir("sqlite-no-identity");
      const path = createFile(join(directory, "db.sqlite"), "old");
      const { statSync } = fs;
      let ino = 1n;
      const stat = vi
        .spyOn(fs, "statSync")
        .mockImplementation((...args: unknown[]) =>
          Object.assign(Reflect.apply(statSync, fs, args), { ino: ino++ }),
        );
      syncBuiltinESMExports();
      try {
        for (const filePath of [path, join(directory, "new.sqlite")]) {
          const driver = new SQLiteCoreDriver({ filePath } as never);
          await driver.connect();
          driver.assertFileInPlace("write");
          await driver.disconnect();
        }
        expect(ino).toBeGreaterThan(4n);
      } finally {
        stat.mockRestore();
        syncBuiltinESMExports();
      }
    });

    it("opens and follows a new, an empty and a linked file", async () => {
      const directory = await createProjectTempDir("sqlite-first-open");
      const empty = join(directory, "empty.sqlite");
      await writeFile(empty, "");
      const link = join(directory, "link.sqlite");
      await symlink(createFile(join(directory, "db.sqlite"), "old"), link);
      for (const filePath of [join(directory, "new.sqlite"), empty, link]) {
        const driver = new SQLiteCoreDriver({ filePath } as never);
        await driver.connect();
        expect(driver.fileChange()).toBeUndefined();
        await rename(filePath, `${filePath}.moved`);
        expect(driver.fileChange()).toBe("missing");
        await driver.disconnect();
      }
    });

    it.each([
      ["before", "WAL", /^(BEGIN|SAVEPOINT)/, "not-executed", /Nothing was/],
      ["during", "DELETE", /^(COMMIT|RELEASE)/, "unknown", /to the old file/],
    ])("does not report an attached edit as saved when its file was replaced %s the commit", async (_label, journalMode, at, executionState, message) => {
      const directory = await createProjectTempDir("sqlite-attached-edit");
      const next = join(directory, "next.sqlite");
      const run = Database.prototype.exec;
      let attached = "";
      const exec = vi
        .spyOn(Database.prototype, "exec")
        .mockImplementation(function (this: SqliteHandle, sql) {
          const result = run.call(this, sql);
          if (at.test(sql) && fs.existsSync(next)) renameSync(next, attached);
          return result;
        });
      const sql = "UPDATE extra.t SET v = 'edited'";
      const driver = new SQLiteCoreDriver({ filePath: ":memory:" } as never);
      await driver.connect();
      try {
        for (const [index, write] of [
          (scope: QueryExecutionOptions) =>
            driver.runTransaction(
              [{ sql, expectedAffectedRows: 1 }],
              undefined,
              scope,
            ),
          // Add Row without a value to verify.
          (scope: QueryExecutionOptions) => driver.query(sql, [], scope),
        ].entries()) {
          attached = createFile(join(directory, `${index}.sqlite`), "old");
          await driver.query(`ATTACH '${attached}' AS extra`);
          await driver.query(`PRAGMA extra.journal_mode = ${journalMode}`);
          const sqliteAttachmentTarget =
            await driver.getSQLiteAttachmentTarget("extra");
          createFile(next, "new");
          const error = await write({ sqliteAttachmentTarget }).catch(
            (e: unknown) => e,
          );
          expect(error).toMatchObject({ executionState });
          expect(String(error)).toMatch(message);
          expect(String(error)).toContain("ATTACH the current file");
          await driver.query("DETACH extra");
          const current = new Database(attached, { readonly: true });
          expect(current.prepare("SELECT v FROM t").get()).toEqual({
            v: "new",
          });
          current.close();
        }
      } finally {
        exec.mockRestore();
        await driver.disconnect();
      }
    });

    it("edits an attached database only if its file is the one SQLite opened", async () => {
      const directory = await createProjectTempDir("sqlite-attach-replaced");
      const path = join(directory, "a.sqlite");
      const next = join(directory, "next.sqlite");
      const driver = new SQLiteCoreDriver({ filePath: ":memory:" } as never);
      await driver.connect();
      const edit = async () =>
        driver.runTransaction(
          [{ sql: "UPDATE extra.t SET v = 'edit'", expectedAffectedRows: 1 }],
          undefined,
          {
            sqliteAttachmentTarget:
              await driver.getSQLiteAttachmentTarget("extra"),
          },
        );
      const value = async () =>
        (await driver.query("SELECT v FROM extra.t")).rows[0]?.__col_0;
      const prepare = Database.prototype.prepare;
      // ATTACH has opened the old file by the time the list is read.
      const list = vi
        .spyOn(Database.prototype, "prepare")
        .mockImplementation(function (this: SqliteHandle, sql) {
          const old = sqliteFileAtPath(path) ?? "";
          if (sql === "PRAGMA database_list" && openFiles().has(old))
            if (fs.existsSync(next)) renameSync(next, path);
          return prepare.call(this, sql);
        });
      try {
        for (const attach of [
          `ATTACH '${path}' AS extra`,
          `CREATE TEMP TABLE x(a); ATTACH '' AS other; ATTACH '${directory}' || '/a.sqlite' AS extra; SELECT 1`,
        ]) {
          createFile(path, "old");
          createFile(next, "new");
          await driver.query(attach);
          expect(fs.existsSync(next)).toBe(false);
          expect(await value()).toBe("old");
          const error = await edit().catch((e: unknown) => e);
          expect(isMutationNotExecutedError(error)).toBe(true);
          expect(String(error)).toMatch(/DETACH .* ATTACH it again/);

          await driver.query(`DETACH extra; ATTACH '${path}' AS extra`);
          expect(await value()).toBe("new");
          await edit();
          expect(await value()).toBe("edit");
          await driver.query("DETACH extra");
          await rm(path);
        }
      } finally {
        list.mockRestore();
        await driver.disconnect();
      }
    });

    it("edits new files and files attached again under any name", async () => {
      const directory = await createProjectTempDir("sqlite-attach-again");
      const path = createFile(join(directory, "a.sqlite"), "old");
      const link = join(directory, "link.sqlite");
      await symlink(path, link);
      const driver = new SQLiteCoreDriver({ filePath: path } as never);
      await driver.connect();
      try {
        // A connection in WAL mode keeps the handle of a detached copy.
        await driver.query("PRAGMA journal_mode = WAL");
        for (const file of [path, path, link, join(directory, "new.sqlite")]) {
          await driver.query(`ATTACH '${file}' AS extra`);
          await driver.query("CREATE TABLE IF NOT EXISTS extra.t (v TEXT)");
          const sqliteAttachmentTarget =
            await driver.getSQLiteAttachmentTarget("extra");
          await driver.runTransaction(
            [{ sql: "INSERT INTO extra.t VALUES ('added')" }],
            undefined,
            { sqliteAttachmentTarget },
          );
          await driver.query("DETACH extra");
        }
      } finally {
        await driver.disconnect();
      }
    });

    it("keeps working through a symlink, a checkpoint and VACUUM", async () => {
      const { driver, directory, path } = await openWithBackup("WAL");
      await driver.disconnect();
      const link = join(directory, "link.sqlite");
      await symlink(path, link);
      const linked = await createDriver(link, false, 10);
      await linked.connect();
      await linked.runTransaction([update]);
      await linked.query("PRAGMA wal_checkpoint(TRUNCATE)");
      await linked.query("VACUUM");
      await linked.query("PRAGMA journal_mode = DELETE");
      await linked.query("VACUUM");
      expect(await value(linked, "SELECT v FROM t")).toBe("edited");
    });
  },
);
