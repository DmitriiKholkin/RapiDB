import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { PostgresDriver } from "../../../src/extension/dbDrivers/postgres";
import type { QueryResult } from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";

// A COMMIT that PostgreSQL refuses for a DEFERRABLE INITIALLY DEFERRED
// constraint rolls back the transaction it was to commit; work an earlier
// COMMIT of the script committed stays, so the write is "partial".
describe("PostgreSQL COMMIT failing on a deferred constraint (live)", () => {
  let driver: PostgresDriver;
  let external: PostgresDriver;
  const table = `qa_dc_${randomUUID().replaceAll("-", "").slice(0, 16)}`;

  const sql = async (text: string) => {
    const result = await external.query(text.replaceAll("<t>", table));
    expect(result.error).toBeUndefined();
    return result;
  };
  const outcome = async (
    text: string,
  ): Promise<{ result?: QueryResult; error?: unknown }> => {
    try {
      return {
        result: await driver.query(text.replaceAll("<t>", table), undefined, {
          ownSession: true,
          hardCap: 101,
        }),
      };
    } catch (error) {
      return { error };
    }
  };
  const ids = async () =>
    (await sql("SELECT id FROM <t> ORDER BY id")).rows.map((row) =>
      Number(Object.values(row)[0]),
    );

  beforeAll(async () => {
    const config = await resolveConnectionSeed("postgres");
    driver = new PostgresDriver(config);
    external = new PostgresDriver(config);
    await driver.connect();
    await external.connect();
    await sql(
      "CREATE TABLE <t> (id integer PRIMARY KEY, v integer, CONSTRAINT <t>_v UNIQUE (v) DEFERRABLE INITIALLY DEFERRED)",
    );
  });

  afterAll(async () => {
    try {
      await sql("DROP TABLE <t>");
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  beforeEach(async () => {
    await sql("DELETE FROM <t>");
  });

  it("reports partial when a later COMMIT of the script fails", async () => {
    const { result, error } = await outcome(
      "BEGIN; INSERT INTO <t> VALUES (980, 1); COMMIT; BEGIN; INSERT INTO <t> VALUES (981, 1); COMMIT",
    );
    expect(error).toBeUndefined();
    expect(await ids()).toEqual([980]);
    expect(result?.error).toMatch(/duplicate key/);
    expect(result?.serverReportedError).toBe(true);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 6, of: 6 });
    expect(result?.writeReport?.summary).toContain(
      "A COMMIT of the script committed earlier work, which stays. The work after the last COMMIT was rolled back.",
    );
  });

  // PostgreSQL commits the string's last transaction before it reports the
  // last statement complete: the error is that statement's.
  it("reports partial when the commit at the end of the query string fails", async () => {
    const { result, error } = await outcome(
      "BEGIN; INSERT INTO <t> VALUES (982, 2); COMMIT; INSERT INTO <t> VALUES (983, 2)",
    );
    expect(error).toBeUndefined();
    expect(await ids()).toEqual([982]);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 4, of: 4 });
    expect(result?.writeReport?.summary).toContain(
      "The work after the last COMMIT was rolled back.",
    );
  });

  it("reports nothing committed when the only COMMIT fails", async () => {
    await sql("INSERT INTO <t> VALUES (1, 3)");
    const { result, error } = await outcome(
      "BEGIN; INSERT INTO <t> VALUES (984, 3); COMMIT",
    );
    expect(await ids()).toEqual([1]);
    expect(result?.writeReport?.status ?? "thrown").not.toBe("partial");
    if (result === undefined) expect(String(error)).toMatch(/duplicate key/);
  });
});
