import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type {
  IDBDriver,
  QueryResult,
} from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// A write script cancelled while a later statement runs, after a COMMIT
// Oracle confirmed: the committed work stays, so the write is "partial";
// the cancelled statement is unknown. (The test account cannot end another
// session, ALTER SYSTEM KILL SESSION: a lost connection is covered with
// mocked replies in tests/node/sqlWriteInterruptedAfterCommit.test.ts.)
describe("Oracle write cancelled after a commit (live)", () => {
  let driver: IDBDriver;
  let external: IDBDriver;
  let qualified: string;

  beforeAll(async () => {
    const config = await resolveConnectionSeed("oracle");
    driver = createDriver("oracle", config);
    external = createDriver("oracle", config);
    await driver.connect();
    await external.connect();
    const table =
      `QA_IA_${randomUUID().replaceAll("-", "").slice(0, 16)}`.toUpperCase();
    qualified = driver.qualifiedTableName(
      config.database ?? "",
      config.username?.toUpperCase() ?? "",
      table,
    );
    expect(
      (
        await external.query(
          `CREATE TABLE ${qualified} (ID NUMBER(5) PRIMARY KEY)`,
        )
      ).error,
    ).toBeUndefined();
  });

  afterAll(async () => {
    try {
      await external.query(`DROP TABLE ${qualified} PURGE`);
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  it("reports partial when the statement after a COMMIT is cancelled", async () => {
    const requestToken = 91_001;
    const pending: Promise<{ result?: QueryResult; error?: unknown }> = driver
      .query(
        `INSERT INTO ${qualified} (ID) VALUES (980);\nCOMMIT;\nBEGIN DBMS_SESSION.SLEEP(5); END;`,
        undefined,
        { ownSession: true, hardCap: 101, requestToken },
      )
      .then(
        (result) => ({ result }),
        (error: unknown) => ({ error }),
      );
    // The committed row is visible to another session once COMMIT ran.
    let committed = false;
    for (let attempt = 0; attempt < 200 && !committed; attempt++) {
      const found = await external.query(
        `SELECT ID FROM ${qualified} WHERE ID = 980`,
      );
      committed = found.rows.length > 0;
      if (!committed) await new Promise((resolve) => setTimeout(resolve, 50));
    }
    expect(committed).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 500));
    await driver.cancelCurrentOperation?.({
      reason: "manual",
      operationName: "query",
      requestToken,
    });

    const { result, error } = await pending;
    expect(error).toBeUndefined();
    // Oracle answers the break once the sleep returns: ORA-01013.
    expect(result?.error).toMatch(/ORA-01013/);
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.failedStatement).toEqual({ number: 3, of: 3 });
    expect(result?.writeReport?.statements).toEqual([
      { statement: 3, status: "unknown" },
    ]);
    expect(result?.writeReport?.summary).toMatch(/Statement 2 \(COMMIT\)/);
    expect(result?.affectedRowsUnknown).toBe(true);
    expect(result?.serverReportedError).toBeUndefined();
    expect(JSON.stringify(result?.writeReport)).not.toMatch(
      /127\.0\.0\.1|localhost|1521/,
    );
    const kept = await external.query(
      `SELECT ID FROM ${qualified} ORDER BY ID`,
    );
    expect(kept.rows.map((row) => Number(Object.values(row)[0]))).toEqual([
      980,
    ]);
  });
});
