import { describe, expect, it, vi } from "vitest";
import { MutationNotExecutedError } from "../../../src/extension/dbDrivers/mutationExecutionState";
import { isServerReportedQueryError } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import { setMcpWriteConfirmation } from "../../../src/extension/mcp/mcpWriteConfirmation";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";
import { type McpStack, startMcpStack } from "../shared/mcpStack";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../../support/mockVscode");
  return createMockVscodeModule().module;
});

// Table writes run with XACT_ABORT ON: a failing statement makes SQL Server
// roll the transaction back itself. That rollback is definitive, so the
// write did not happen; it is no failed rollback with an unknown outcome.
describe("mssql transaction the server rolled back at a statement error", () => {
  it.each([
    ["a duplicate key", "INSERT INTO {t} (id, v) VALUES (?, ?)", [1, 5]],
    ["an overflow", "UPDATE {t} SET v = ? WHERE id = ?", [300, 1]],
  ])("reports %s as not executed", async (_label, sql, params) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_server_rollback_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `IF OBJECT_ID('${table}') IS NOT NULL DROP TABLE ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, v tinyint NOT NULL); INSERT INTO ${table} VALUES (1, 0);`,
      );
      const failure = driver.runTransaction([
        { sql: `INSERT INTO ${table} (id, v) VALUES (?, ?)`, params: [2, 7] },
        { sql: sql.replace("{t}", table), params },
      ]);
      await expect(failure).rejects.toBeInstanceOf(MutationNotExecutedError);
      await expect(failure).rejects.not.toThrow(
        /rollback (failed|error)|outcome/i,
      );

      const rows = await driver.query(
        `SELECT id, v FROM ${table} ORDER BY id; SELECT @@TRANCOUNT AS n;`,
      );
      expect(rows.resultSets?.[0]?.rows).toEqual([{ __col_0: 1, __col_1: 0 }]);
      expect(rows.resultSets?.[1]?.rows).toEqual([{ __col_0: 0 }]);

      // The session is usable for the next write.
      await driver.runTransaction([
        { sql: `UPDATE ${table} SET v = ? WHERE id = ?`, params: [9, 1] },
      ]);
      const after = await driver.query(`SELECT v FROM ${table}`);
      expect(after.rows).toEqual([{ __col_0: 9 }]);
    } finally {
      await driver
        .query(`IF OBJECT_ID('${table}') IS NOT NULL DROP TABLE ${table}`)
        .catch(() => {});
      await driver.disconnect();
    }
  });

  it.each([
    "editor",
    "MCP",
  ])("keeps error 3609 unknown for %s when a trigger writes after rollback", async (caller) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_trigger_error_${process.pid}`;
    const log = `dbo.HK_trigger_error_log_${process.pid}`;
    let stack: McpStack | undefined;
    await driver.connect();
    try {
      await driver.query(
        `CREATE TABLE ${table} (id int PRIMARY KEY); CREATE TABLE ${log} (n int);`,
      );
      await driver.query(`
        CREATE TRIGGER ${table}_ins ON ${table} AFTER INSERT AS BEGIN
          SET NOCOUNT ON;
          RAISERROR('Trigger raised an error before rollback', 16, 1);
          ROLLBACK;
          INSERT INTO ${log} VALUES (1);
        END
      `);
      const statement = `INSERT INTO ${table} (id) VALUES (1)`;
      if (caller === "editor") {
        const result = await driver
          .query(statement, undefined, { hardCap: 100 })
          .catch((error: unknown) => error);
        expect(
          result instanceof Error
            ? result.message
            : (result as { error: string }).error,
        ).toMatch(
          /transaction ended in the trigger|Trigger raised an error before rollback/i,
        );
        expect(
          result instanceof Error
            ? isServerReportedQueryError(result)
            : (result as { serverReportedError?: true }).serverReportedError ===
                true,
        ).toBe(false);
      } else {
        const exposed = {
          ...config,
          id: "mssql-trigger-outcome",
          mcpAccess: "readWrite" as const,
        };
        stack = await startMcpStack([exposed]);
        setMcpWriteConfirmation(async () => true);
        const reply = await stack.call("execute_write", {
          connectionId: exposed.id,
          statement,
        });
        expect(reply.isError).toBe(true);
        expect(reply.data.outcome).toBe("unknown");
        expect(reply.data).not.toHaveProperty("databaseError");
      }
      expect((await driver.query(`SELECT n FROM ${log}`)).rows).toEqual([
        { __col_0: 1 },
      ]);
    } finally {
      setMcpWriteConfirmation(undefined);
      await stack?.dispose();
      await driver
        .query(`DROP TABLE IF EXISTS ${table}; DROP TABLE IF EXISTS ${log};`)
        .finally(() => driver.disconnect());
    }
  });

  // The trigger's writes after ROLLBACK commit on their own.
  it.each([
    "",
    "RAISERROR('Trigger raised an error before rollback', 16, 1);",
  ])("keeps the outcome open when a trigger rolled back and wrote on (%s)", async (beforeRollback) => {
    const config = await resolveConnectionSeed("mssql");
    const driver = createDriver("mssql", config);
    const table = `dbo.HK_trigger_rollback_${process.pid}`;
    const log = `dbo.HK_trigger_rollback_log_${process.pid}`;
    await driver.connect();
    try {
      await driver.query(
        `IF OBJECT_ID('${table}') IS NOT NULL DROP TABLE ${table}; IF OBJECT_ID('${log}') IS NOT NULL DROP TABLE ${log}; CREATE TABLE ${table} (id int PRIMARY KEY); CREATE TABLE ${log} (n int);`,
      );
      await driver.query(
        `CREATE TRIGGER ${table}_ins ON ${table} AFTER INSERT AS BEGIN ${beforeRollback} ROLLBACK; INSERT INTO ${log} VALUES (1); END`,
      );
      const failure = driver.runTransaction([
        { sql: `INSERT INTO ${table} (id) VALUES (?)`, params: [1] },
      ]);
      const error: unknown = await failure.catch((reason: unknown) => reason);
      const written = await driver.query(`SELECT COUNT(*) FROM ${log}`);
      expect(written.rows).toEqual([{ __col_0: 1 }]);
      expect(error).toBeInstanceOf(Error);
      expect(error).not.toBeInstanceOf(MutationNotExecutedError);
      expect(error).toHaveProperty(
        "message",
        "A trigger ended the transaction.",
      );
    } finally {
      await driver
        .query(
          `IF OBJECT_ID('${table}') IS NOT NULL DROP TABLE ${table}; IF OBJECT_ID('${log}') IS NOT NULL DROP TABLE ${log};`,
        )
        .catch(() => {});
      await driver.disconnect();
    }
  });
});
