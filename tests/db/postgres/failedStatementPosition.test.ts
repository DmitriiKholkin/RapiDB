import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { PostgresDriver } from "../../../src/extension/dbDrivers/postgres";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";

// Which statement of a script failed, where it streamed rows before its
// error: the driver counts the statements PostgreSQL completed.
describe("PostgreSQL failed statement position (live)", () => {
  let driver: PostgresDriver;

  beforeAll(async () => {
    driver = new PostgresDriver(await resolveConnectionSeed("postgres"));
    await driver.connect();
  });

  afterAll(async () => {
    await driver.disconnect();
  });

  const run = (text: string) =>
    driver.query(text, undefined, { ownSession: true, hardCap: 101 });

  it("names the only statement when it fails after returning rows", async () => {
    const result = await run("SELECT 1/(n-3) AS v FROM generate_series(1,5) n");
    expect(result.error).toMatch(/division by zero/);
    expect(result.resultSets?.[0]?.partial).toBe(true);
    expect(result.failedStatement).toEqual({ number: 1, of: 1 });
  });

  it("names the statement of a script that failed while returning rows", async () => {
    const result = await run(
      "SELECT 1 AS one; SELECT 1/(n-3) AS v FROM generate_series(1,5) n; SELECT 2 AS two",
    );
    expect(result.error).toMatch(/division by zero/);
    expect(result.resultSets).toHaveLength(2);
    expect(result.failedStatement).toEqual({ number: 2, of: 3 });
  });

  it("names the statement after the result sets when that one failed", async () => {
    const result = await run(
      "SELECT 1 AS one; SELECT * FROM rapidb_missing_table_zz; SELECT 2 AS two",
    );
    expect(result.error).toMatch(/does not exist/);
    expect(result.failedStatement).toEqual({ number: 2, of: 3 });
  });

  it("names no statement where RapiDB cannot count the script's statements", async () => {
    // A SQL-standard function body holds semicolons of its own.
    const result = await run(
      "SELECT 1 AS one; CREATE FUNCTION pg_temp.rapidb_atomic_zz() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; SELECT 2; END; SELECT 1/(n-3) AS v FROM generate_series(1,5) n",
    );
    expect(result.error).toMatch(/division by zero/);
    expect(result.failedStatement).toBeUndefined();
  });
});
