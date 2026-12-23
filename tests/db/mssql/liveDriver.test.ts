import { expect, it } from "vitest";
import { generatedTableReadOptions } from "../../../src/extension/dbDrivers/types";
import { resolveFixtureNamespace } from "../../fixtures/canonicalDataset";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver, steadyLiveTimeouts } from "../../support/liveDbHarness";
import { registerLiveDriverConformanceTests } from "../shared/driverConformance";
import { registerTableServiceIntegrationTests } from "../shared/tableServiceIntegration";

registerLiveDriverConformanceTests("mssql");
registerTableServiceIntegrationTests("mssql");

it("mssql reuses clean table reads without the session context set by a view", async () => {
  const config = await resolveConnectionSeed("mssql");
  const driver = createDriver("mssql", config, steadyLiveTimeouts);
  const ns = resolveFixtureNamespace("mssql");
  const database = ns.physicalDatabaseName ?? config.database ?? "";
  const schema = ns.physicalSchemaName;
  const table = `[${schema}].[rapidb_swap_t_${process.pid}]`;
  const fn = `[${schema}].[rapidb_swap_f_${process.pid}]`;
  const run = async (sql: string, options = {}) =>
    (await driver.query(sql, [], { database, ...options })).rows;
  await driver.connect();
  try {
    await run(`CREATE TABLE ${table} (id int)`);
    const read = generatedTableReadOptions(
      await driver.describeColumns(
        database,
        schema,
        `rapidb_swap_t_${process.pid}`,
      ),
    );
    await run(`DROP TABLE ${table}`);
    await run(
      `CREATE FUNCTION ${fn}() RETURNS int AS BEGIN EXEC sp_set_session_context N'rapidb', N'leaked'; RETURN 42; END`,
    );
    await run(`CREATE VIEW ${table} AS SELECT ${fn}() AS id`);
    expect(await run(`SELECT id FROM ${table}`, read)).toEqual([
      { __col_0: 42 },
    ]);
    expect(await run("SELECT SESSION_CONTEXT(N'rapidb')")).toEqual([
      { __col_0: null },
    ]);
  } finally {
    await run(`DROP VIEW IF EXISTS ${table}`).catch(() => undefined);
    await run(`DROP TABLE IF EXISTS ${table}`).catch(() => undefined);
    await run(`DROP FUNCTION IF EXISTS ${fn}`).catch(() => undefined);
    await driver.disconnect();
  }
});
