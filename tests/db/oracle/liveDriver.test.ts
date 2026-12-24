import oracledb from "oracledb";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../../src/extension/connectionManager";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import {
  PAGINATION_ROWS,
  resolveFixtureNamespace,
} from "../../fixtures/canonicalDataset";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import {
  createDriver,
  fixtureTableName,
  steadyLiveTimeouts,
} from "../../support/liveDbHarness";
import { registerLiveDriverConformanceTests } from "../shared/driverConformance";
import { registerTableServiceIntegrationTests } from "../shared/tableServiceIntegration";

registerLiveDriverConformanceTests("oracle");
registerTableServiceIntegrationTests("oracle");

it("oracle reuses clean table reads after rollback but drops a user read", async () => {
  const config = { ...(await resolveConnectionSeed("oracle")), readOnly: true };
  // A timed-out dictionary check rightly drops the session.
  const driver = createDriver("oracle", config, steadyLiveTimeouts);
  const reader = new TableReadService(
    {
      getConnection: () => config,
      getDriver: () => driver,
      getConnectionDiagnosticContext: () => config,
    } as unknown as ConnectionManager,
    { readOnly: true },
  );
  const ns = resolveFixtureNamespace("oracle");
  const page = (n: number) =>
    reader.getPage(
      config.id,
      ns.physicalDatabaseName ?? "",
      ns.physicalSchemaName,
      fixtureTableName("oracle", "paginationRows"),
      n,
      2,
      [],
      null,
      { skipCount: n > 1 },
    );
  const sessions: string[] = [];
  // Observe the actual physical session after the driver's rollback. An
  // extra driver.query() here would itself drop the read-only session.
  const prototype = (
    oracledb as unknown as { Connection: { prototype: oracledb.Connection } }
  ).Connection.prototype;
  const rollback = prototype.rollback;
  const spy = vi
    .spyOn(prototype, "rollback")
    .mockImplementation(async function (this: oracledb.Connection) {
      await Reflect.apply(rollback, this, []);
      const id = await this.execute<[string]>(
        "SELECT SYS_CONTEXT('USERENV','SESSIONID') FROM SYS.DUAL",
      );
      sessions.push(id.rows?.[0][0] ?? "");
    });
  try {
    await driver.connect();
    expect((await page(1)).totalCount).toBe(PAGINATION_ROWS.length);
    expect((await page(2)).rows).toHaveLength(2);
    expect(sessions[0]).toBeTruthy();
    expect(sessions).toEqual(Array(3).fill(sessions[0]));
    await expect(
      driver.query("ALTER SESSION SET NLS_DATE_FORMAT='YYYY'", [], {
        readOnly: true,
      }),
    ).rejects.toThrow(/Read-only/);
    await driver.query("SELECT 1 FROM SYS.DUAL", [], { readOnly: true });
    await page(2);
    expect(sessions).toHaveLength(5);
    expect(sessions[3]).toBe(sessions[0]);
    expect(sessions[4]).not.toBe(sessions[0]);
  } finally {
    spy.mockRestore();
    await driver.disconnect();
  }
});

// LAST_DDL_TIME has whole seconds, so a new table proves nothing until it is
// older than that. Both tables are created first: they age together, and in a
// full run during the tests above.
let other: ReturnType<typeof createDriver>;
const swapSuffix = (readOnly: boolean) =>
  `${process.pid}_${readOnly ? "R" : "W"}`;
const run = async (...statements: string[]) => {
  for (const sql of statements) await other.query(sql);
};
beforeAll(async () => {
  other = createDriver(
    "oracle",
    await resolveConnectionSeed("oracle"),
    steadyLiveTimeouts,
  );
  await other.connect();
  for (const suffix of [swapSuffix(false), swapSuffix(true)])
    await run(
      `CREATE TABLE RAPIDB_SWAP_T_${suffix} (ID NUMBER)`,
      `INSERT INTO RAPIDB_SWAP_T_${suffix} VALUES (1)`,
      `CREATE FUNCTION RAPIDB_SWAP_F_${suffix} RETURN NUMBER IS BEGIN DBMS_APPLICATION_INFO.SET_CLIENT_INFO('leaked'); RETURN 42; END;`,
    );
});
afterAll(async () => {
  for (const suffix of [swapSuffix(false), swapSuffix(true)])
    for (const drop of [
      `VIEW RAPIDB_SWAP_T_${suffix}`,
      `TABLE RAPIDB_SWAP_T_${suffix} PURGE`,
      `TABLE RAPIDB_SWAP_A_${suffix} PURGE`,
      `FUNCTION RAPIDB_SWAP_F_${suffix}`,
    ])
      await other.query(`DROP ${drop}`).catch(() => undefined);
  await other.disconnect();
});

it.each([
  { readOnly: false },
  { readOnly: true },
])("oracle reuses clean table reads only when no view stood in for the table: %o", async ({
  readOnly,
}) => {
  const config = { ...(await resolveConnectionSeed("oracle")), readOnly };
  const driver = createDriver("oracle", config, steadyLiveTimeouts);
  const reader = new TableReadService(
    {
      getConnection: () => config,
      getDriver: () => driver,
      getConnectionDiagnosticContext: () => config,
    } as unknown as ConnectionManager,
    { readOnly },
  );
  const ns = resolveFixtureNamespace("oracle");
  const suffix = swapSuffix(readOnly);
  const table = `RAPIDB_SWAP_T_${suffix}`;
  const away = `RAPIDB_SWAP_A_${suffix}`;
  const fn = `RAPIDB_SWAP_F_${suffix}`;
  const page = () =>
    reader.getPage(
      config.id,
      ns.physicalDatabaseName ?? "",
      ns.physicalSchemaName,
      table,
      1,
      2,
      [],
      null,
      { skipCount: true },
    );
  const prototype = (
    oracledb as unknown as { Connection: { prototype: oracledb.Connection } }
  ).Connection.prototype;
  const execute = prototype.execute as (...args: unknown[]) => unknown;
  let swap: "off" | "armed" | "view" | "back" = "off";
  const readers: unknown[] = [];
  const spy = vi.spyOn(prototype, "execute").mockImplementation(async function (
    this: oracledb.Connection,
    ...args: unknown[]
  ) {
    const sql = String(args[0]);
    if (sql.trimStart().startsWith("SELECT") && sql.includes(`."${table}"`)) {
      readers.push((this as unknown as { _impl: unknown })._impl);
      if (swap === "armed") {
        swap = "view";
        await run(
          `RENAME ${table} TO ${away}`,
          `CREATE VIEW ${table} AS SELECT ${fn}() AS ID FROM ${away}`,
        );
      }
    } else if (swap === "view" && /SYS\.(ALL|USER)_TABLES/.test(sql)) {
      // The table is back before anyone looks at the dictionary again.
      swap = "back";
      await run(`DROP VIEW ${table}`, `RENAME ${away} TO ${table}`);
    }
    return Reflect.apply(execute, this, args);
  } as typeof prototype.execute);
  try {
    await driver.connect();
    await vi.waitFor(
      async () => {
        readers.length = 0;
        await page();
        await page();
        expect(new Set(readers).size).toBe(1);
      },
      { interval: 250, timeout: 10_000 },
    );
    swap = "armed";
    expect(String((await page()).rows[0].ID)).toBe("42");
    const next = await driver.query(
      "SELECT SYS_CONTEXT('USERENV','CLIENT_INFO') FROM SYS.DUAL",
      [],
      { readOnly },
    );
    expect(next.rows).toEqual([{ __col_0: null }]);
    expect(swap).toBe("back");
  } finally {
    spy.mockRestore();
    await driver.disconnect();
  }
}, 30_000);

it("oracle runs every statement of a script, also a repeated RENAME", async () => {
  const config = await resolveConnectionSeed("oracle");
  const driver = createDriver("oracle", config, steadyLiveTimeouts);
  const [a, b] = ["A", "B"].map((name) => `QA_RENAME_${process.pid}_${name}`);
  await driver.connect();
  try {
    await driver.query(`CREATE TABLE ${a} (ID NUMBER)`);
    await driver.query(
      `RENAME ${a} TO ${b}; RENAME ${b} TO ${a}; RENAME ${a} TO ${b}`,
    );
    await driver.query(`DROP TABLE ${b} PURGE`);
  } finally {
    await driver.query(`DROP TABLE ${a} PURGE`).catch(() => undefined);
    await driver.disconnect();
  }
});
