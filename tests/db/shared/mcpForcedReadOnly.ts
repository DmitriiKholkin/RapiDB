import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  createTimeoutAwareDriver,
  getDefaultDriverTimeoutSettings,
} from "../../../src/extension/dbDrivers/timeout";
import {
  DEFAULT_DRIVER_ENTITY_MANIFEST,
  type IDBDriver,
} from "../../../src/extension/dbDrivers/types";
import { MCP_LIMITS } from "../../../src/extension/mcp/mcpLimits";
import {
  type McpConnectionManager,
  type McpToolOutcome,
  McpToolService,
} from "../../../src/extension/mcp/mcpTools";
import type { ConnectionConfig } from "../../../src/shared/connectionConfig";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

type Engine = "postgres" | "mysql";

function data(outcome: McpToolOutcome): Record<string, unknown> {
  return JSON.parse(outcome.text) as Record<string, unknown>;
}

/**
 * The forced read-only path of MCP against a live server: what the
 * pre-flight refuses, what the engine itself refuses once a statement is
 * past it, and what comes back as error text.
 */
export function registerMcpForcedReadOnly(engine: Engine) {
  const table = `mcp_ro_${process.pid}_${Date.now().toString(36)}`;
  const writes = {
    postgres: [
      `INSERT INTO ${table} VALUES (9, 'agent')`,
      `UPDATE ${table} SET note = 'agent'`,
      `DELETE FROM ${table}`,
      `DROP TABLE ${table}`,
      `CREATE TABLE ${table}_copy AS SELECT * FROM ${table}`,
      `WITH gone AS (DELETE FROM ${table} RETURNING id) SELECT id FROM gone`,
      `SELECT * INTO ${table}_copy FROM ${table}`,
      `SELECT id FROM ${table} FOR UPDATE`,
      `SELECT 1; DELETE FROM ${table}`,
      `SELECT 1; COMMIT; DELETE FROM ${table}`,
      "SELECT pg_advisory_lock(424242)",
      "SELECT pg_notify('mcp', 'x')",
      "SELECT set_config('application_name', 'agent', false)",
      `COPY ${table} TO PROGRAM 'cat'`,
    ],
    mysql: [
      `INSERT INTO ${table} VALUES (9, 'agent')`,
      `UPDATE ${table} SET note = 'agent'`,
      `DELETE FROM ${table}`,
      `DROP TABLE ${table}`,
      `CREATE TABLE ${table}_copy AS SELECT * FROM ${table}`,
      `SELECT id FROM ${table} FOR UPDATE`,
      `SELECT 1; DELETE FROM ${table}`,
      `SELECT * FROM ${table} INTO OUTFILE '/tmp/${table}'`,
      "SELECT GET_LOCK('mcp', 0)",
      "SELECT @mcp := 1",
      `SELECT 1 /*!50000 ; DELETE FROM ${table} */`,
    ],
  }[engine];
  // Statements the server would run inside a read-only transaction, which is
  // why they have to be stopped before they are sent.
  const refusedBeforeSending = {
    postgres: [
      "SELECT query_to_xml('select pg_advisory_xact_lock(424242)', true, false, '')",
      "SELECT query_to_xml($q$select pg_notify('mcp', 'x')$q$, true, false, '')",
      "SELECT * FROM ts_stat('select to_tsvector(''a'')')",
      // Two arguments, with a comma inside ARRAY[…] that is no third one.
      "SELECT ts_rewrite('a'::tsquery, 'select ''a''::tsquery, ''b''::tsquery' || ARRAY[1,2]::text)",
      "SELECT * FROM pg_ls_waldir()",
      // pgRouting runs its first argument as SQL; refused whether or not
      // the extension is installed.
      "SELECT * FROM pgr_dijkstra('select pg_advisory_xact_lock(424242)::bigint as id, 1 as source, 2 as target, 1 as cost', 1, 2)",
      // adminpack.
      "SELECT pg_file_write('mcp_probe.txt', 'x', false)",
      "SELECT pg_file_unlink('mcp_probe.txt')",
      "SELECT pg_read_file('postgresql.conf', 0, 10)",
      "SELECT * FROM pg_ls_dir('.')",
    ],
    mysql: ["SELECT LOAD_FILE('/etc/hostname')"],
  }[engine];
  const sleep = { postgres: "SELECT pg_sleep(20)", mysql: "SELECT SLEEP(20)" }[
    engine
  ];
  const readOnlyRefusal = {
    postgres: /read-only transaction/i,
    mysql: /READ ONLY transaction/i,
  }[engine];

  describe(`MCP forced read-only on ${engine} (live)`, () => {
    let config: ConnectionConfig;
    let driver: IDBDriver;
    let tools: McpToolService;
    let sent: string[];
    let database: string;
    let schema: string;

    const count = async () =>
      Number(
        (await driver.query(`SELECT count(*) FROM ${table}`)).rows[0]?.__col_0,
      );
    const run = (query: string, service = tools) =>
      service.runQuery({ connectionId: config.id, query });

    function createTools(limits: Partial<typeof MCP_LIMITS> = {}) {
      const manager = {
        getConnections: () => [config],
        getConnection: () => config,
        isConnectionExposedToMcp: () => true,
        isConnected: () => driver.isConnected(),
        connectTo: async () => undefined,
        getDriver: () => driver,
        getDriverForQuery: async () => driver,
        getQueryTargetSessionKey: () => "live",
        getAutomaticReconnectBlockReason: () => undefined,
        getDriverCapabilities: () => driver.getCapabilities?.(),
        getDriverEntityManifest: () =>
          driver.getEntityManifest?.() ?? DEFAULT_DRIVER_ENTITY_MANIFEST,
        getConnectionDiagnosticContext: () => config,
      } as unknown as McpConnectionManager;
      return new McpToolService({
        connectionManager: manager,
        limits: { ...MCP_LIMITS, ...limits },
      });
    }

    beforeAll(async () => {
      // A regular connection: nothing but MCP's own rules makes it read-only.
      config = {
        ...(await resolveConnectionSeed(engine)),
        readOnly: false,
        mcpAccess: "readOnly",
      };
      // Records what reaches the driver as a forced read-only query. Replaced
      // on the driver itself, before it is wrapped: the wrapper keeps the
      // function it first saw.
      sent = [];
      const raw = createDriver(engine, config);
      const query = raw.query.bind(raw);
      raw.query = (sql, params, options) => {
        if (options?.readOnly) sent.push(sql);
        return query(sql, params, options);
      };
      // As the connection manager hands drivers out: behind the timeouts.
      driver = createTimeoutAwareDriver(raw, getDefaultDriverTimeoutSettings);
      await driver.connect();
      await driver.query(
        `CREATE TABLE ${table} (id integer PRIMARY KEY, note varchar(40))`,
      );
      await driver.query(
        `INSERT INTO ${table} VALUES (1, 'kept'), (2, 'also kept')`,
      );
      tools = createTools();
      database = config.database ?? "";
      const schemas = data(
        await tools.listSchemas({ connectionId: config.id, database }),
      ).schemas as string[];
      schema = schemas.includes("public") ? "public" : (schemas[0] ?? "");
    });

    afterAll(async () => {
      await tools?.dispose();
      await driver?.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      await driver?.query(`DROP TABLE IF EXISTS ${table}_copy`).catch(() => {});
      await driver?.disconnect();
    });

    it("reads through run_query, read_table and the schema tools", async () => {
      const query = await run(`SELECT id, note FROM ${table} ORDER BY id`);
      expect(data(query)).toMatchObject({
        columns: ["id", "note"],
        rows: [
          [1, "kept"],
          [2, "also kept"],
        ],
        truncated: false,
      });
      // The statement went out with the driver's read-only transaction.
      expect(sent).toContain(`SELECT id, note FROM ${table} ORDER BY id`);

      const databases = data(
        await tools.listDatabases({ connectionId: config.id }),
      ).databases as string[];
      expect(databases).toContain(database);
      const objects = data(
        await tools.listObjects({ connectionId: config.id, database, schema }),
      ).objects as Array<{ name: string }>;
      expect(objects.map((object) => object.name)).toContain(table);
      const described = data(
        await tools.describeTable({
          connectionId: config.id,
          database,
          schema,
          table,
        }),
      );
      expect(described.columns).toEqual([
        expect.objectContaining({ name: "id", primaryKey: true }),
        expect.objectContaining({ name: "note" }),
      ]);
      const page = data(
        await tools.readTable({
          connectionId: config.id,
          database,
          schema,
          table,
          sort: { column: "id", direction: "desc" },
          filters: [{ column: "id", operator: "gte", value: "2" }],
        }),
      );
      expect(page.rows).toEqual([[2, "also kept"]]);
    });

    it.each(writes)("refuses %s before it is sent", async (query) => {
      const before = sent.length;

      const outcome = await run(query);

      expect(outcome.isError).toBe(true);
      expect(sent).toHaveLength(before);
      expect(await count()).toBe(2);
    });

    it.each(
      refusedBeforeSending,
    )("refuses %s although the server would run it", async (query) => {
      const before = sent.length;

      const outcome = await run(query);

      expect(outcome.isError).toBe(true);
      expect(sent).toHaveLength(before);
    });

    if (engine === "postgres") {
      it("needs the pre-flight for SQL passed as text: a read-only transaction runs it", async () => {
        // Sent past the pre-flight on purpose, with the same options MCP
        // uses. The lock is transaction-scoped and released by the rollback.
        const result = await driver.query(
          "SELECT query_to_xml('select pg_advisory_xact_lock(424242)', true, false, '')",
          undefined,
          { readOnly: true },
        );

        expect(result.error).toBeUndefined();
        expect(result.rows).toHaveLength(1);
      });
    }

    it("has the engine refuse a write that gets past the pre-flight", async () => {
      // What the driver does with readOnly: true, without MCP in front.
      for (const query of [
        `INSERT INTO ${table} VALUES (9, 'agent')`,
        `DELETE FROM ${table}`,
      ]) {
        const outcome = await driver
          .query(query, undefined, { readOnly: true })
          .then(
            (result) => result.error ?? "ran",
            (error: Error) => error.message,
          );
        expect(outcome, query).toMatch(readOnlyRefusal);
      }
      expect(await count()).toBe(2);
    });

    it("returns the server's own error text, unchanged", async () => {
      const missing = `${table}_missing`;
      const outcome = await run(`SELECT * FROM ${missing}`);

      expect(outcome.isError).toBe(true);
      expect(String(data(outcome).error)).toMatch(
        engine === "postgres"
          ? new RegExp(`^relation "${missing}" does not exist$`)
          : new RegExp(`^Table '[^']*\\.${missing}' doesn't exist$`),
      );
    });

    it("echoes a guessed password like any other text", async () => {
      const password = config.password ?? "";
      const guesses = ["letmein", password, "qwerty"].filter(Boolean);
      const quote = engine === "postgres" ? '"' : "`";
      const name = guesses.join("_").replace(/[^\w]/g, "_").slice(0, 60);

      const outcome = await run(`SELECT * FROM ${quote}${name}${quote}`);

      // Nothing was cut out of what the server echoed back.
      expect(String(data(outcome).error)).toContain(name);
      expect(outcome.text).not.toContain("[REDACTED]");
    });

    it("answers a script that fails part-way with a fixed text, not a redacted echo", async () => {
      const password = config.password ?? "";
      const guesses = ["letmein", password, "qwerty"].filter(Boolean);
      const quote = engine === "postgres" ? '"' : "`";
      const name = guesses.join("_").replace(/[^\w]/g, "_").slice(0, 60);

      // The first statement returns a row, so the driver hands the failure
      // of the second back as a string that went through its redaction.
      const outcome = await run(
        `SELECT 1 AS one; SELECT * FROM ${quote}${name}${quote}`,
      );

      const reply = data(outcome);
      // The driver returns BIGINT as a string (supportBigNumbers and
      // bigNumberStrings, src/extension/dbDrivers/mysql.ts), so SELECT 1 is "1".
      expect(reply.rows).toEqual([[engine === "postgres" ? 1 : "1"]]);
      expect(String(reply.error)).toMatch(
        /^The script stopped part-way: statement 2 of 2 failed; the 1 result set\(s\) shown came before the error\./,
      );
      // Nothing of the echo comes back, replaced or not: a client cannot
      // learn from it which of its guesses is the password.
      expect(outcome.text).not.toContain("[REDACTED]");
      expect(outcome.text).not.toContain("letmein");
      expect(outcome.text).not.toContain("qwerty");
    });

    it("stops a statement at the time limit and leaves the connection to others", async () => {
      const impatient = createTools({ operationTimeoutMs: 1_000 });
      const startedAt = Date.now();
      // Work of the UI on the same connection, started alongside.
      const beside = driver.query(`SELECT count(*) FROM ${table}`);

      const outcome = await run(sleep, impatient);

      expect(String(data(outcome).error)).toContain(
        "exceeded the MCP time limit",
      );
      expect(Date.now() - startedAt).toBeLessThan(5_000);
      expect((await beside).rows).toHaveLength(1);
      expect(driver.isConnected()).toBe(true);
      expect(await count()).toBe(2);
      await impatient.dispose();
    });

    it("refuses a database name the connection does not list", async () => {
      const outcome = await tools.listSchemas({
        connectionId: config.id,
        database: `${table}_no_such_database`,
      });

      expect(String(data(outcome).error)).toContain(
        "is not one of this connection's databases",
      );
    });
  });
}
