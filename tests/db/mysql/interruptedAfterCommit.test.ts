import { randomUUID } from "node:crypto";
import mysql from "mysql2/promise";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  isServerReportedQueryError,
  queryNoEffectReason,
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

// A write script whose session an administrator ends (KILL) while a later
// statement runs, after an INSERT MySQL committed in autocommit mode: the
// INSERT stays, so the write is "partial"; the killed statement is unknown.
describe("MySQL write that loses its session after a commit (live)", () => {
  let driver: IDBDriver;
  let admin: IDBDriver;
  const table = `qa_ia_${randomUUID().replaceAll("-", "").slice(0, 16)}`;

  beforeAll(async () => {
    driver = createDriver("mysql", await resolveConnectionSeed("mysql"));
    const adminConfig = await resolveAdminConnectionSeed("mysql");
    if (!adminConfig) throw new Error("No MySQL admin connection.");
    admin = createDriver("mysql", adminConfig);
    await driver.connect();
    await admin.connect();
    expect(
      (await driver.query(`CREATE TABLE ${table} (id INT PRIMARY KEY)`)).error,
    ).toBeUndefined();
  });

  afterAll(async () => {
    try {
      await driver.query(`DROP TABLE IF EXISTS ${table}`);
    } finally {
      await Promise.all([driver.disconnect(), admin.disconnect()]);
    }
  });

  it("reports partial when KILL ends the session after an autocommitted INSERT", async () => {
    const pending: Promise<{ result?: QueryResult; error?: unknown }> = driver
      .query(
        `INSERT INTO ${table} (id) VALUES (980); SELECT SLEEP(30) AS ${table}; INSERT INTO ${table} (id) VALUES (981)`,
        undefined,
        { ownSession: true, hardCap: 101 },
      )
      .then(
        (result) => ({ result }),
        (error: unknown) => ({ error }),
      );
    // The session, once it runs the SLEEP (each statement is sent alone).
    let session: unknown;
    for (let attempt = 0; attempt < 200 && session === undefined; attempt++) {
      const found = await admin.query(
        `SELECT id FROM information_schema.processlist WHERE info LIKE 'SELECT SLEEP(30) AS ${table}%' AND id <> CONNECTION_ID()`,
      );
      session = found.rows[0] ? Object.values(found.rows[0])[0] : undefined;
      if (session === undefined) {
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
    }
    expect(session).toBeDefined();
    expect(
      (await admin.query(`KILL ${Number(session)}`)).error,
    ).toBeUndefined();

    const { result, error } = await pending;
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 2, of: 3 });
    expect(result?.writeReport?.statements).toEqual([
      { statement: 2, status: "unknown" },
    ]);
    expect(result?.affectedRowsUnknown).toBe(true);
    expect(result?.serverReportedError).toBeUndefined();
    expect(JSON.stringify(result?.writeReport)).not.toMatch(
      /127\.0\.0\.1|localhost|3306/,
    );
    const kept = await driver.query(`SELECT id FROM ${table} ORDER BY id`);
    expect(kept.rows.map((row) => Number(Object.values(row)[0]))).toEqual([
      980,
    ]);
  });

  // A write statement that waits, until it is killed, for a user lock
  // another session holds; it inserts its row only once it gets the lock.
  const slowInsert = (id: number) =>
    `INSERT INTO ${table} (id) SELECT ${id} FROM DUAL WHERE GET_LOCK('${table}', 30) = 1`;

  // Runs the script and kills the slow statement's session with `kill`
  // ("KILL QUERY" or "KILL CONNECTION") while it waits.
  async function runAndKill(
    script: string,
    kill: string,
  ): Promise<{ result?: QueryResult; error?: unknown; ids: number[] }> {
    await driver.query(`DELETE FROM ${table}`);
    const config = await resolveConnectionSeed("mysql");
    const holder = await mysql.createConnection({
      host: config.host,
      port: config.port,
      user: config.username,
      password: config.password,
      database: config.database,
    });
    try {
      await holder.query(`SELECT GET_LOCK('${table}', 0)`);
      const pending: Promise<{ result?: QueryResult; error?: unknown }> = driver
        .query(script, undefined, { ownSession: true, hardCap: 101 })
        .then(
          (result) => ({ result }),
          (error: unknown) => ({ error }),
        );
      let session: unknown;
      for (let attempt = 0; attempt < 200 && session === undefined; attempt++) {
        const found = await admin.query(
          `SELECT id FROM information_schema.processlist WHERE info LIKE 'INSERT INTO ${table} %' AND state = 'User lock' AND id <> CONNECTION_ID()`,
        );
        session = found.rows[0] ? Object.values(found.rows[0])[0] : undefined;
        if (session === undefined) {
          await new Promise((resolve) => setTimeout(resolve, 50));
        }
      }
      expect(session).toBeDefined();
      expect(
        (await admin.query(`${kill} ${Number(session)}`)).error,
      ).toBeUndefined();
      const outcome = await pending;
      const kept = await driver.query(`SELECT id FROM ${table} ORDER BY id`);
      return {
        ...outcome,
        ids: kept.rows.map((row) => Number(Object.values(row)[0])),
      };
    } finally {
      await holder.end();
    }
  }

  // mysql2 delivers KILL QUERY as an error packet on a live session
  // (ER_QUERY_INTERRUPTED, 1317), and KILL CONNECTION as a lost connection
  // (PROTOCOL_CONNECTION_LOST, fatal). Neither is the statement's answer.
  it.each([
    ["KILL QUERY", /interrupted/],
    ["KILL CONNECTION", /Connection lost/],
  ])("reports partial when %s stops a write statement after an autocommitted INSERT", async (kill, message) => {
    const { result, error, ids } = await runAndKill(
      `INSERT INTO ${table} (id) VALUES (983); ${slowInsert(984)}; INSERT INTO ${table} (id) VALUES (985)`,
      kill,
    );
    expect(error).toBeUndefined();
    expect(ids).toEqual([983]);
    expect(result?.error).toMatch(message);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 2, of: 3 });
    expect(result?.writeReport?.statements).toEqual([
      { statement: 2, status: "unknown" },
    ]);
    expect(result?.serverReportedError).toBeUndefined();
  });

  it.each([
    "KILL QUERY",
    "KILL CONNECTION",
  ])("does not report failed when %s stops a write statement with nothing committed", async (kill) => {
    const { result, error, ids } = await runAndKill(
      `START TRANSACTION; INSERT INTO ${table} (id) VALUES (986); ${slowInsert(987)}; COMMIT`,
      kill,
    );
    expect(ids).toEqual([]);
    // Thrown without a claim of no effect: MCP reports it as unknown.
    expect(result).toBeUndefined();
    expect(isServerReportedQueryError(error)).toBe(false);
    expect(queryNoEffectReason(error)).toBeUndefined();
  });
});
