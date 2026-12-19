import oracledb from "oracledb";
import { expect, it, vi } from "vitest";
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
