import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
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
// GO batch runs, after an INSERT SQL Server committed in autocommit mode:
// the INSERT stays, so the write is "partial"; the killed batch is unknown.
describe("SQL Server write that loses its session after a commit (live)", () => {
  let driver: IDBDriver;
  let admin: IDBDriver;
  const marker = `qa_ia_${randomUUID().replaceAll("-", "").slice(0, 16)}`;
  const table = `dbo.${marker}`;

  beforeAll(async () => {
    driver = createDriver("mssql", await resolveConnectionSeed("mssql"));
    const adminConfig = await resolveAdminConnectionSeed("mssql");
    if (!adminConfig) throw new Error("No SQL Server admin connection.");
    admin = createDriver("mssql", adminConfig);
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
        `INSERT INTO ${table} (id) VALUES (980)\nGO\nSELECT '${marker}' AS m; WAITFOR DELAY '00:00:30'\nGO\nINSERT INTO ${table} (id) VALUES (981)`,
        undefined,
        { ownSession: true, hardCap: 101 },
      )
      .then(
        (result) => ({ result }),
        (error: unknown) => ({ error }),
      );
    let session: unknown;
    for (let attempt = 0; attempt < 200 && session === undefined; attempt++) {
      const found = await admin.query(
        `SELECT r.session_id FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE t.text LIKE '%${marker}%' AND r.wait_type = 'WAITFOR' AND r.session_id <> @@SPID`,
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
    expect(result?.writeReport?.summary).toContain(
      "stopped after 1 of 3 batches completed, without an answer for batch 2",
    );
    expect(result?.affectedRowsUnknown).toBe(true);
    expect(result?.serverReportedError).toBeUndefined();
    expect(JSON.stringify(result?.writeReport)).not.toMatch(
      /localhost|127\.0\.0\.1|1433/,
    );
    const kept = await admin.query(
      `SELECT id FROM ${(await resolveConnectionSeed("mssql")).database}.${table} ORDER BY id`,
    );
    expect(kept.rows.map((row) => Number(Object.values(row)[0]))).toEqual([
      980,
    ]);
  });
});
