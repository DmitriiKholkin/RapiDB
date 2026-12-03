import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { PostgresDriver } from "../../../src/extension/dbDrivers/postgres";
import type { QueryResult } from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";

// A write script whose session is terminated (pg_terminate_backend, by the
// same role) while a later statement runs, after a COMMIT PostgreSQL
// confirmed: the committed work stays, so the write is "partial"; the
// terminated statement is unknown.
describe("PostgreSQL write that loses its session after a commit (live)", () => {
  let driver: PostgresDriver;
  let external: PostgresDriver;
  const table = `qa_ia_${randomUUID().replaceAll("-", "").slice(0, 16)}`;

  beforeAll(async () => {
    const config = await resolveConnectionSeed("postgres");
    driver = new PostgresDriver(config);
    external = new PostgresDriver(config);
    await driver.connect();
    await external.connect();
    expect(
      (await external.query(`CREATE TABLE ${table} (id integer PRIMARY KEY)`))
        .error,
    ).toBeUndefined();
  });

  afterAll(async () => {
    try {
      await external.query(`DROP TABLE IF EXISTS ${table}`);
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  it("reports partial when the server terminates the session after a COMMIT", async () => {
    const pending: Promise<{ result?: QueryResult; error?: unknown }> = driver
      .query(
        `BEGIN; INSERT INTO ${table} (id) VALUES (980); COMMIT; SELECT pg_sleep(30) AS ${table}; INSERT INTO ${table} (id) VALUES (981)`,
        undefined,
        { ownSession: true, hardCap: 101 },
      )
      .then(
        (result) => ({ result }),
        (error: unknown) => ({ error }),
      );
    // Only once the session sleeps: the COMMIT before it has completed.
    let terminated = false;
    for (let attempt = 0; attempt < 200 && !terminated; attempt++) {
      const found = await external.query(
        `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%pg_sleep(30) AS ${table}%' AND wait_event = 'PgSleep' AND pid <> pg_backend_pid()`,
      );
      terminated = found.rows.length > 0;
      if (!terminated) await new Promise((resolve) => setTimeout(resolve, 50));
    }
    expect(terminated).toBe(true);

    const { result, error } = await pending;
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 4, of: 5 });
    expect(result?.writeReport?.statements).toEqual([
      { statement: 4, status: "unknown" },
    ]);
    expect(result?.affectedRowsUnknown).toBe(true);
    expect(result?.serverReportedError).toBeUndefined();
    expect(JSON.stringify(result?.writeReport)).not.toMatch(
      /127\.0\.0\.1|localhost|5432/,
    );
    const kept = await external.query(`SELECT id FROM ${table} ORDER BY id`);
    expect(kept.rows.map((row) => Number(Object.values(row)[0]))).toEqual([
      980,
    ]);
  });
});
