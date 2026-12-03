import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import type { IDBDriver } from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// A COMMIT that Oracle refuses for a deferred constraint (ORA-02091) rolls
// back the transaction it was to commit; work an earlier COMMIT of the
// script committed stays, so the write is "partial".
describe("Oracle COMMIT failing on a deferred constraint (live)", () => {
  let driver: IDBDriver;
  let external: IDBDriver;
  let qualified: string;

  const sql = async (text: string) => {
    const result = await external.query(text.replaceAll("<t>", qualified));
    expect(result.error).toBeUndefined();
    return result;
  };
  const write = (text: string) =>
    driver.query(text.replaceAll("<t>", qualified), undefined, {
      ownSession: true,
      hardCap: 101,
    });
  const ids = async () =>
    (await sql("SELECT ID FROM <t> ORDER BY ID")).rows.map((row) =>
      Number(Object.values(row)[0]),
    );

  beforeAll(async () => {
    const config = await resolveConnectionSeed("oracle");
    driver = createDriver("oracle", config);
    external = createDriver("oracle", config);
    await driver.connect();
    await external.connect();
    const table =
      `QA_DC_${randomUUID().replaceAll("-", "").slice(0, 16)}`.toUpperCase();
    qualified = driver.qualifiedTableName(
      config.database ?? "",
      config.username?.toUpperCase() ?? "",
      table,
    );
    await sql(
      `CREATE TABLE <t> (ID NUMBER(5) PRIMARY KEY, V NUMBER(5), CONSTRAINT ${table}_CK CHECK (V > 0) DEFERRABLE INITIALLY DEFERRED)`,
    );
  });

  afterAll(async () => {
    try {
      await sql("DROP TABLE <t> PURGE");
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  beforeEach(async () => {
    await sql("DELETE FROM <t>");
  });

  it("reports partial when a later COMMIT of the script fails", async () => {
    const result = await write(
      "INSERT INTO <t> (ID, V) VALUES (980, 1);\nCOMMIT;\nINSERT INTO <t> (ID, V) VALUES (981, -1);\nCOMMIT",
    );
    expect(await ids()).toEqual([980]);
    expect(result.error).toMatch(/ORA-02091/);
    expect(result.serverReportedError).toBe(true);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.failedStatement).toEqual({ number: 4, of: 4 });
    expect(result.writeReport?.summary).toContain(
      "statement 4 (COMMIT) failed. Statement 2 (COMMIT) was the last to commit: the work committed up to it stays. The failed COMMIT committed nothing: the work after statement 2 was rolled back.",
    );
  });

  it("reports partial when RapiDB's closing commit fails after a COMMIT of the script", async () => {
    const result = await write(
      "INSERT INTO <t> (ID, V) VALUES (982, 1);\nCOMMIT;\nINSERT INTO <t> (ID, V) VALUES (983, -1)",
    );
    expect(await ids()).toEqual([982]);
    expect(result.error).toMatch(/ORA-02091/);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.failedStatement).toBeUndefined();
    expect(result.writeReport?.summary).toContain(
      "Oracle completed all 3 statements, but RapiDB's closing COMMIT failed. Statement 2 (COMMIT) was the last to commit",
    );
    expect(result.writeReport?.summary).toContain(
      "the work after statement 2 was rolled back",
    );
  });

  it("reports failed when nothing was committed before the failed commit", async () => {
    const result = await write(
      "INSERT INTO <t> (ID, V) VALUES (984, 1);\nINSERT INTO <t> (ID, V) VALUES (985, -1)",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).toContain(
      "RapiDB's closing COMMIT failed. Oracle rolled back the transaction.",
    );
  });
});
