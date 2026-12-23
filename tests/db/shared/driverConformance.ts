import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createTimeoutAwareDriver } from "../../../src/extension/dbDrivers/timeout";
import type { ColumnTypeMeta } from "../../../src/extension/dbDrivers/types";
import { generatedTableReadOptions } from "../../../src/extension/dbDrivers/types";
import type { DbEngineId } from "../../contracts/testingContracts";
import { resolveFixtureNamespace } from "../../fixtures/canonicalDataset";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import {
  createDriver,
  createLiveDriverHarness,
  disposeLiveDriverHarness,
  fixtureRoutineName,
  fixtureSupportSummary,
  fixtureTableName,
  type LiveDriverHarnessOptions,
  rowsFromQuery,
  shortLiveTimeouts,
  steadyLiveTimeouts,
  truthyBoolean,
} from "../../support/liveDbHarness";

class MockEventEmitter<T> {
  private listeners: Array<(value: T) => unknown> = [];

  readonly event = (listener: (value: T) => unknown) => {
    this.listeners.push(listener);
    return {
      dispose: () => {
        this.listeners = this.listeners.filter(
          (candidate) => candidate !== listener,
        );
      },
    };
  };

  fire(value: T): void {
    for (const listener of this.listeners) {
      listener(value);
    }
  }

  dispose(): void {
    this.listeners = [];
  }
}

vi.mock("vscode", () => ({
  EventEmitter: MockEventEmitter,
}));

function findColumn(columns: ColumnTypeMeta[], name: string): ColumnTypeMeta {
  const column = columns.find(
    (candidate) => candidate.name.toLowerCase() === name.toLowerCase(),
  );

  if (!column) {
    throw new Error(`Column ${name} not found.`);
  }

  return column;
}

function getCaseInsensitive(
  row: Record<string, unknown>,
  key: string,
): unknown {
  const match = Object.keys(row).find(
    (candidate) => candidate.toLowerCase() === key.toLowerCase(),
  );
  return match ? row[match] : undefined;
}

function sqlString(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function sqlTimestamp(engineId: DbEngineId, iso: string): string {
  const timestamp = iso.replace("T", " ").replace(/Z$/, "");
  switch (engineId) {
    case "postgres":
      return `TIMESTAMPTZ ${sqlString(iso)}`;
    case "mysql":
    case "sqlite":
      return sqlString(timestamp);
    case "mssql":
      return `CAST(${sqlString(timestamp)} AS DATETIME2(3))`;
    case "oracle":
      return `TO_TIMESTAMP(${sqlString(timestamp)}, 'YYYY-MM-DD HH24:MI:SS.FF3')`;
  }
}

function createProbeTableSql(
  engineId: DbEngineId,
  qualifiedName: string,
): string {
  switch (engineId) {
    case "postgres":
    case "sqlite":
    case "mysql":
      return `CREATE TABLE ${qualifiedName} (id INTEGER NOT NULL PRIMARY KEY, note VARCHAR(64) NOT NULL)`;
    case "mssql":
      return `CREATE TABLE ${qualifiedName} (id INT NOT NULL PRIMARY KEY, note NVARCHAR(64) NOT NULL)`;
    case "oracle":
      return `CREATE TABLE ${qualifiedName} (ID NUMBER(10) NOT NULL PRIMARY KEY, NOTE VARCHAR2(64 CHAR) NOT NULL)`;
  }
}

function probeColumnName(
  engineId: DbEngineId,
  logicalName: "id" | "note" | "amount",
): string {
  return engineId === "oracle" ? logicalName.toUpperCase() : logicalName;
}

function createMonetaryProbeTableSql(
  engineId: DbEngineId,
  qualifiedName: string,
): string {
  switch (engineId) {
    case "postgres":
      return `CREATE TABLE ${qualifiedName} (id INTEGER NOT NULL PRIMARY KEY, amount MONEY NOT NULL)`;
    case "mssql":
      return `CREATE TABLE ${qualifiedName} (id INT NOT NULL PRIMARY KEY, amount MONEY NOT NULL)`;
    case "oracle":
      return `CREATE TABLE ${qualifiedName} (ID NUMBER(10) NOT NULL PRIMARY KEY, AMOUNT NUMBER(19,4) NOT NULL)`;
    case "mysql":
      return `CREATE TABLE ${qualifiedName} (id INT NOT NULL PRIMARY KEY, amount DECIMAL(19,4) NOT NULL)`;
    case "sqlite":
      return `CREATE TABLE ${qualifiedName} (id INTEGER NOT NULL PRIMARY KEY, amount DECIMAL(19,4) NOT NULL)`;
  }
}

function sqlNumericLiteral(value: unknown): string {
  if (typeof value === "number" && Number.isFinite(value)) {
    return String(value);
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "string") {
    return sqlString(value);
  }
  throw new Error(`Unsupported numeric literal value: ${String(value)}`);
}

function parseMonetaryLike(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === "bigint") {
    return Number(value);
  }
  if (typeof value !== "string") {
    return null;
  }

  const trimmed = value.trim();
  const normalizedSign =
    trimmed.startsWith("(") && trimmed.endsWith(")")
      ? `-${trimmed.slice(1, -1)}`
      : trimmed;
  const normalizedDigits = normalizedSign
    .replace(/[^0-9,.-]/g, "")
    .replace(/,/g, "");
  if (
    normalizedDigits === "" ||
    normalizedDigits === "-" ||
    normalizedDigits === "."
  ) {
    return null;
  }

  const parsed = Number(normalizedDigits);
  return Number.isFinite(parsed) ? parsed : null;
}

export function registerLiveDriverConformanceTests(
  engineId: DbEngineId,
  options: LiveDriverHarnessOptions = {},
): void {
  const transport = options.transport ?? "direct";
  if (transport === "direct") {
    it(`${engineId} samples a pure scan and drains the same scan in a script`, async () => {
      const config = await resolveConnectionSeed(engineId);
      const driver = createDriver(engineId, config, steadyLiveTimeouts);
      const range =
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 9) SELECT n FROM seq";
      const scan = {
        postgres: "SELECT * FROM pg_catalog.generate_series(1, 9)",
        mysql: `${range} LIMIT 9`,
        sqlite: range,
        oracle: "SELECT LEVEL FROM SYS.DUAL CONNECT BY LEVEL <= 9",
        mssql: "SELECT TOP (9) object_id FROM sys.all_objects",
      }[engineId];
      const options = { hardCap: 2, allowShortRead: true };
      await driver.connect();
      try {
        const result = await driver.query(scan, [], options);
        expect(result).toMatchObject({ rowCount: 2, truncated: true });
        expect(result.rows).toHaveLength(2);
        const extra = engineId === "oracle" ? " FROM SYS.DUAL" : "";
        const script = await driver.query(
          `${scan}; SELECT 123 AS sentinel${extra}`,
          [],
          options,
        );
        expect(script.resultSets?.map((s) => s.rowCount)).toEqual([9, 1]);
        const exact = await driver.query(scan, [], { ...options, hardCap: 9 });
        expect(exact.rows).toHaveLength(9);
        expect(exact.truncated).not.toBe(true);
        if (engineId !== "sqlite") {
          const table =
            engineId === "mysql" || engineId === "oracle"
              ? "fixture_rows"
              : "rapidb_test.fixture_rows";
          // SQL Server and Oracle sample tables only on read-only connections.
          const readOnly = engineId === "mssql" || engineId === "oracle";
          const sampled = await driver.query(`SELECT * FROM ${table}`, [], {
            ...options,
            hardCap: 1,
            readOnly,
          });
          // MySQL has sent both fixture rows by the time the control
          // connection checks the process list. EOF keeps the exact count.
          expect(sampled).toMatchObject({
            rowCount: engineId === "mysql" ? 2 : 1,
            truncated: true,
          });
          expect(sampled.rows).toHaveLength(1);
          if (engineId === "postgres") {
            // A view is read to the end: its rows count past the cap.
            const view = await driver.query(
              "SELECT * FROM pg_catalog.pg_tables",
              [],
              { ...options, hardCap: 1 },
            );
            expect(view.truncated).toBe(true);
            expect(view.rowCount).toBeGreaterThan(2);
          }
          expect(
            (await driver.query(`SELECT * FROM ${table}`)).rows.length,
          ).toBeGreaterThan(1);
        }
      } finally {
        await driver.disconnect();
      }
    });
  }

  if (
    transport === "direct" &&
    (engineId === "mssql" || engineId === "oracle")
  ) {
    it(`${engineId} reuses clean table reads without inheriting editor session settings`, async () => {
      const config = await resolveConnectionSeed(engineId);
      const driver = createDriver(engineId, config, steadyLiveTimeouts);
      const ns = resolveFixtureNamespace(engineId);
      const database = ns.physicalDatabaseName ?? config.database;
      if (!database) throw new Error("Expected a fixture database");
      const oracle = engineId === "oracle";
      const probe = oracle
        ? "SELECT TO_CHAR(DATE '2020-01-02'), DATE '2020-01-02', TIMESTAMP '2020-01-02 13:14:15.123456', 123.56 FROM SYS.DUAL"
        : "SELECT DB_NAME(), @@DATEFIRST, OBJECT_ID('tempdb..#qa_rapidb')";
      await driver.connect();
      try {
        const columns = await driver.describeColumns(
          database,
          ns.physicalSchemaName,
          fixtureTableName(engineId, "fixtureRows"),
        );
        const options = { database, ...generatedTableReadOptions(columns) };
        const before = await driver.query(probe, [], options);
        expect(before.rows).toHaveLength(1);
        const dirty = await driver.query(
          oracle
            ? "ALTER SESSION SET NLS_DATE_FORMAT='YYYY'; SELECT TO_CHAR(DATE '2020-01-02') FROM SYS.DUAL"
            : "USE tempdb; SET DATEFIRST 4; CREATE TABLE #qa_rapidb(i int); SELECT DB_NAME()",
          [],
          { database },
        );
        expect(dirty.rows).toEqual([{ __col_0: oracle ? "2020" : "tempdb" }]);
        expect((await driver.query(probe, [], options)).rows).toEqual(
          before.rows,
        );
      } finally {
        await driver.disconnect();
      }
    });
  }

  if (
    transport === "direct" &&
    (engineId === "postgres" || engineId === "mssql")
  ) {
    it(`${engineId} keeps invalid and disabled unique indexes out of ERD keys`, async () => {
      const config = await resolveConnectionSeed(engineId);
      const driver = createDriver(engineId, config, steadyLiveTimeouts);
      const ns = resolveFixtureNamespace(engineId);
      const database = ns.physicalDatabaseName ?? config.database;
      if (!database) throw new Error("Expected a fixture database");
      const schema = ns.physicalSchemaName;
      const table = `qa_erd_keys_${process.pid}`;
      const cleanup = `DROP TABLE IF EXISTS ${schema}.${table}`;
      await driver.connect();
      try {
        const setup = await driver.query(
          engineId === "postgres"
            ? `CREATE TABLE ${schema}.${table} (pid int, code int, UNIQUE (code, pid)) PARTITION BY RANGE (pid);
               CREATE TABLE ${schema}.${table}_1 PARTITION OF ${schema}.${table} DEFAULT;
               CREATE UNIQUE INDEX ${table}_off ON ONLY ${schema}.${table} (pid)`
            : `CREATE TABLE ${schema}.${table} (pid int, code int, UNIQUE (code, pid));
               CREATE UNIQUE INDEX ${table}_off ON ${schema}.${table} (pid);
               ALTER INDEX ${table}_off ON ${schema}.${table} DISABLE`,
          [],
          { database },
        );
        expect(setup.error).toBeUndefined();
        const relations = await driver.getErdRelations?.(database, schema, [
          table,
        ]);
        expect(relations?.get(table)?.uniqueColumnSets).toEqual([
          ["code", "pid"],
        ]);
        const indexes = await driver.getIndexes(database, schema, table);
        expect(
          indexes
            .filter((index) => index.unenforced)
            .map((index) => index.name),
        ).toEqual([`${table}_off`]);
        expect(indexes).toHaveLength(2);
      } finally {
        await driver
          .query(cleanup, [], { database })
          .finally(() => driver.disconnect());
      }
    });
  }

  if (
    transport === "direct" &&
    (engineId === "postgres" || engineId === "mysql")
  ) {
    it(`${engineId} reuses clean table reads but isolates user sessions and discards cancelled reads`, async () => {
      const config = await resolveConnectionSeed(engineId);
      const driver = createTimeoutAwareDriver(
        createDriver(engineId, config, shortLiveTimeouts),
        shortLiveTimeouts,
      );
      const pg = engineId === "postgres";
      const ns = resolveFixtureNamespace(engineId);
      const database = ns.physicalDatabaseName ?? config.database;
      if (!database) throw new Error("Expected a fixture database");
      const pid = pg ? "pg_backend_pid()" : "CONNECTION_ID()";
      const variable = pg
        ? "NULLIF(current_setting('rapidb.test_marker', true), '')"
        : "@test_marker";
      await driver.connect();
      try {
        const columns = await driver.describeColumns(
          database,
          ns.physicalSchemaName,
          fixtureTableName(engineId, "fixtureRows"),
        );
        const internal = { database, ...generatedTableReadOptions(columns) };
        const probe = async (options: { database: string }) => {
          const result = await driver.query(
            `SELECT ${pid}, ${variable}`,
            [],
            options,
          );
          expect(result.rows[0].__col_1).toBeNull();
          return Number(result.rows[0].__col_0);
        };
        const dirty = () =>
          driver.query(
            pg
              ? "SET rapidb.test_marker = 'dirty'"
              : "SET @test_marker = 'dirty'",
            [],
            { database },
          );
        await dirty();
        await probe({ database });
        await dirty();
        let id = await probe(internal);
        expect(await probe(internal)).toBe(id);
        const observer = createDriver(engineId, config, shortLiveTimeouts);
        await observer.connect();
        try {
          const active = async () =>
            (
              await observer.query(
                pg
                  ? `SELECT 1 FROM pg_stat_activity WHERE pid = ${id} AND state = 'active'`
                  : `SELECT 1 FROM information_schema.processlist WHERE ID = ${id} AND COMMAND = 'Query'`,
              )
            ).rows.length;
          for (const reason of ["cancel", "timeout"]) {
            const abort = new AbortController();
            const running = driver.query(
              pg ? "SELECT pg_sleep(4)" : "SELECT SLEEP(4)",
              [],
              {
                ...internal,
                signal: abort.signal,
                ...(reason === "timeout" ? { deadline: Date.now() + 160 } : {}),
              },
            );
            const rejected = expect(running).rejects.toThrow(
              reason === "timeout" ? /timed out/ : undefined,
            );
            await vi.waitFor(async () => expect(await active()).toBe(1), {
              interval: 5,
              timeout: 250,
            });
            if (reason === "cancel") abort.abort();
            await rejected;
            await vi.waitFor(async () => expect(await active()).toBe(0), {
              interval: 5,
              timeout: 350,
            });
            const next = await probe(internal);
            expect(next).not.toBe(id);
            id = next;
          }
        } finally {
          await observer.disconnect();
        }
      } finally {
        await driver.disconnect();
      }
    });
  }
  describe(`${engineId} live driver conformance${transport === "ssh" ? " over SSH" : ""}`, () => {
    let harness: Awaited<ReturnType<typeof createLiveDriverHarness>>;

    beforeAll(async () => {
      harness = await createLiveDriverHarness(engineId, options);
    });

    afterAll(async () => {
      await disposeLiveDriverHarness(harness);
    });

    if (["postgres", "mssql", "sqlite", "mysql"].includes(engineId)) {
      it("collects original SQL with a driver-owned row budget and exact result counts", async () => {
        expect(harness.driver.getCapabilities?.().boundedQueryResults).toBe(
          true,
        );
        const source =
          "WITH src(n) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) SELECT n AS same, n + 10 AS same FROM src ORDER BY n";
        const result = await harness.driver.query(source, undefined, {
          hardCap: 2,
        });
        expect(result).toMatchObject({
          columns: ["same", "same"],
          rowCount: 4,
        });
        expect(
          engineId === "sqlite" ? result : result.resultSets?.[0],
        ).toMatchObject({
          rowCount: 4,
          truncated: true,
        });
        expect(
          result.rows.map((row) => [Number(row.__col_0), Number(row.__col_1)]),
        ).toEqual([
          [1, 11],
          [2, 12],
        ]);
        const empty = await harness.driver.query(
          "SELECT 1 AS empty_result WHERE 1=0",
          undefined,
          { hardCap: 2 },
        );
        expect(empty).toMatchObject({
          columns: ["empty_result"],
          rows: [],
          rowCount: 0,
        });
        expect(
          engineId === "sqlite" ? empty : empty.resultSets?.[0],
        ).toMatchObject({
          rowCount: 0,
          truncated: false,
        });
        const parameterized = await harness.driver.query(
          engineId === "postgres"
            ? "SELECT $1::int AS bound_value"
            : "SELECT ? AS bound_value",
          [7],
          { hardCap: 2 },
        );
        expect(parameterized).toMatchObject({
          columns: ["bound_value"],
          rowCount: 1,
        });
        expect(
          engineId === "sqlite" ? parameterized : parameterized.resultSets?.[0],
        ).toMatchObject({
          rowCount: 1,
          truncated: false,
        });
        expect(Number(parameterized.rows[0].__col_0)).toBe(7);
      });
    }

    if (["postgres", "mssql", "sqlite"].includes(engineId)) {
      it("finishes native mutations and RETURNING/OUTPUT after the retained row budget fills", async () => {
        const table = harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          `rapidb_stream_probe_${Date.now()}`,
        );
        await harness.driver.query(`CREATE TABLE ${table} (id INTEGER)`);
        try {
          const statements =
            engineId === "mssql"
              ? [
                  `INSERT INTO ${table} (id) OUTPUT inserted.id VALUES (1), (2), (3), (4), (5)`,
                  `UPDATE ${table} SET id = id + 100 OUTPUT inserted.id`,
                  `DELETE FROM ${table} OUTPUT deleted.id`,
                ]
              : [
                  `INSERT INTO ${table} (id) VALUES (1), (2), (3), (4), (5) RETURNING id`,
                  `UPDATE ${table} SET id = id + 100 RETURNING id`,
                  `DELETE FROM ${table} RETURNING id`,
                ];
          for (let index = 0; index < statements.length; index++) {
            const result = await harness.driver.query(
              statements[index],
              undefined,
              { hardCap: 2 },
            );
            expect(result.rows).toHaveLength(2);
            expect(result).toMatchObject({
              rowCount: 5,
              affectedRows: 5,
            });
            expect(
              engineId === "sqlite" ? result : result.resultSets?.[0],
            ).toMatchObject({
              rowCount: 5,
              truncated: true,
            });
            const state = await harness.driver.query(
              `SELECT COUNT(*) AS count_value, SUM(id) AS sum_value FROM ${table}`,
            );
            expect(Number(state.rows[0].__col_0)).toBe(index === 2 ? 0 : 5);
            if (index === 1) expect(Number(state.rows[0].__col_1)).toBe(515);
          }
        } finally {
          await harness.driver.query(`DROP TABLE ${table}`);
        }
      });
    }

    if (engineId === "postgres") {
      it("drains every PostgreSQL result set with a shared row budget and the first set primary", async () => {
        const source = Array.from(
          { length: 25 },
          (_, i) => `SELECT ${i} AS batch_number, generate_series(1, 500) AS n`,
        ).join("; ");
        const result = await harness.driver.query(source, undefined, {
          hardCap: 3,
        });
        expect(result).toMatchObject({ rowCount: 12500, truncated: true });
        expect(result.rows).toEqual([
          { __col_0: 0, __col_1: 1 },
          { __col_0: 0, __col_1: 2 },
          { __col_0: 0, __col_1: 3 },
        ]);
        expect(result.resultSets).toHaveLength(25);
        expect(result.resultSets?.[24]).toMatchObject({
          rows: [],
          rowCount: 500,
          truncated: true,
        });
        expect(
          result.resultSets?.reduce((count, set) => count + set.rows.length, 0),
        ).toBe(3);
        for (const sql of [
          "SHOW ALL",
          "EXPLAIN SELECT * FROM generate_series(1, 20) AS n WHERE n > 0 ORDER BY n",
        ]) {
          const full = await harness.driver.query(sql);
          const bounded = await harness.driver.query(sql, undefined, {
            hardCap: 2,
          });
          expect(full.rows.length).toBeGreaterThan(2);
          expect(bounded).toMatchObject({
            rowCount: full.rows.length,
            truncated: true,
          });
          expect(bounded.rows).toEqual(full.rows.slice(0, 2));
        }
      });
    }

    if (engineId === "postgres" || engineId === "mssql") {
      it("retains rowsets and reports late native errors after a full budget, then recovers the pool", async () => {
        const source =
          engineId === "postgres"
            ? "SELECT generate_series(1, 20); DO $$ BEGIN RAISE EXCEPTION 'budget late failure'; END $$;"
            : "WITH c(n) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) SELECT n FROM c; THROW 50000, 'budget late failure', 1;";
        const result = await harness.driver.query(source, undefined, {
          hardCap: 2,
        });
        expect(result.error).toContain("budget late failure");
        expect(result.rows).toHaveLength(2);
        expect(result.resultSets?.[0]).toMatchObject({
          rowCount: engineId === "postgres" ? 20 : 4,
          truncated: true,
        });
        const next = await harness.driver.query(
          "SELECT 7 AS recovered",
          undefined,
          { hardCap: 2 },
        );
        expect(Number(next.rows[0].__col_0)).toBe(7);
        expect(next.resultSets?.[0].truncated).toBe(false);
      });
    }

    if (engineId === "mssql") {
      it("bounds native trigger results and drains STATISTICS PROFILE result sets", async () => {
        const tableName = `rapidb_trigger_budget_${Date.now()}`;
        const table = harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          tableName,
        );
        const trigger = `${harness.driver.quoteIdentifier(harness.schemaName)}.${harness.driver.quoteIdentifier(`${tableName}_trg`)}`;
        await harness.driver.query(`CREATE TABLE ${table} (id INTEGER)`);
        try {
          await harness.driver.query(
            `CREATE TRIGGER ${trigger} ON ${table} AFTER INSERT AS BEGIN SET NOCOUNT ON; SELECT inserted.id FROM inserted CROSS JOIN (VALUES (1), (2), (3), (4)) AS n(value); END`,
          );
          const result = await harness.driver.query(
            `INSERT INTO ${table} VALUES (1), (2), (3), (4), (5)`,
            undefined,
            { hardCap: 2 },
          );
          expect(result).toMatchObject({ rowCount: 20 });
          expect(result.resultSets?.[0]).toMatchObject({
            rowCount: 20,
            truncated: true,
          });
          expect(result.rows).toHaveLength(2);
          expect(
            Number(
              (await harness.driver.query(`SELECT COUNT(*) FROM ${table}`))
                .rows[0].__col_0,
            ),
          ).toBe(5);
          const profile = await harness.driver.query(
            `SET STATISTICS PROFILE ON; SELECT id FROM ${table} ORDER BY id; SET STATISTICS PROFILE OFF;`,
            undefined,
            { hardCap: 2 },
          );
          expect(profile).toMatchObject({
            columns: ["id"],
          });
          expect(profile.resultSets).toHaveLength(2);
          expect(profile.resultSets?.[0]).toMatchObject({
            rowCount: 5,
            truncated: true,
          });
          expect(profile.resultSets?.[1].rowCount).toBeGreaterThan(0);
          expect(profile.resultSets?.[1]).toMatchObject({
            rows: [],
            truncated: true,
          });
          expect(profile.rowCount).toBe(
            profile.resultSets?.reduce((count, set) => count + set.rowCount, 0),
          );
          expect(profile.rows).toHaveLength(2);
          const json = await harness.driver.query(
            `SELECT id FROM ${table} ORDER BY id FOR JSON PATH`,
            undefined,
            { hardCap: 1 },
          );
          expect(json).toMatchObject({ rowCount: 1 });
          expect(json.resultSets?.[0]).toMatchObject({
            rowCount: 1,
            truncated: false,
          });
          expect(JSON.parse(String(json.rows[0].__col_0))).toHaveLength(5);
          const xml = await harness.driver.query(
            `SELECT id AS [@id] FROM ${table} ORDER BY id FOR XML PATH('item')`,
            undefined,
            { hardCap: 1 },
          );
          expect(xml).toMatchObject({ rowCount: 1 });
          expect(xml.resultSets?.[0]).toMatchObject({
            rowCount: 1,
            truncated: false,
          });
          expect(String(xml.rows[0].__col_0).match(/<item /g)).toHaveLength(5);
        } finally {
          await harness.driver.query(`DROP TABLE ${table}`);
        }
      });
    }

    if (engineId === "sqlite") {
      it("keeps a lone CR inside a line comment and returns no rows for a PRAGMA assignment", async () => {
        const native = await harness.driver.query(
          "SELECT ? AS n -- comment\r UNION ALL SELECT 2",
          [1],
        );
        expect(native.rows).toHaveLength(1);
        await expect(
          harness.driver.query("PRAGMA user_version = 41"),
        ).resolves.toMatchObject({ columns: [], rows: [] });
        await harness.driver.query("PRAGMA user_version = 0");
      });
    }

    if (engineId === "postgres" || engineId === "oracle") {
      it("marks only GENERATED ALWAYS identity columns read-only", async () => {
        const created: string[] = [];
        try {
          for (const generation of ["ALWAYS", "BY DEFAULT"] as const) {
            const name = `rapidb_identity_${generation === "ALWAYS" ? "always" : "default"}_${Date.now()}`;
            const table = harness.driver.qualifiedTableName(
              harness.databaseName,
              harness.schemaName,
              name,
            );
            const idType = engineId === "oracle" ? "NUMBER" : "integer";
            await harness.driver.query(
              `CREATE TABLE ${table} (id ${idType} GENERATED ${generation} AS IDENTITY PRIMARY KEY, note varchar(20))`,
            );
            created.push(table);
            const columns = await harness.driver.describeColumns(
              harness.databaseName,
              harness.schemaName,
              name,
            );
            expect(findColumn(columns, "id").isReadOnly ?? false).toBe(
              generation === "ALWAYS",
            );
            expect(findColumn(columns, "note").isReadOnly ?? false).toBe(false);
          }
        } finally {
          for (const table of created) {
            await harness.driver.query(`DROP TABLE ${table}`);
          }
        }
      });
    }

    it("connects, disconnects, and lists the seeded fixture namespace", async () => {
      expect(harness.driver.isConnected()).toBe(true);

      await harness.driver.disconnect();
      expect(harness.driver.isConnected()).toBe(false);

      await harness.driver.connect();
      expect(harness.driver.isConnected()).toBe(true);

      const databases = await harness.driver.listDatabases();
      expect(databases.length).toBeGreaterThan(0);
      expect(
        databases.some(
          (database) =>
            database.name.toLowerCase() === harness.databaseName.toLowerCase(),
        ),
      ).toBe(true);

      const schemas = await harness.driver.listSchemas(harness.databaseName);
      expect(schemas.length).toBeGreaterThan(0);
      expect(
        schemas.some(
          (schema) =>
            schema.name.toLowerCase() === harness.schemaName.toLowerCase(),
        ),
      ).toBe(true);

      const objects = await harness.driver.listObjects(
        harness.databaseName,
        harness.schemaName,
      );
      expect(
        objects.some(
          (object) =>
            object.name.toLowerCase() ===
              fixtureTableName(engineId, "fixtureRows").toLowerCase() &&
            object.type === "table",
        ),
      ).toBe(true);
    });

    it("describes columns, indexes, foreign keys, ddl, and routine definitions", async () => {
      const fixtureRows = fixtureTableName(engineId, "fixtureRows");
      const parentRecords = fixtureTableName(engineId, "parentRecords");
      const childRecords = fixtureTableName(engineId, "childRecords");

      const describedTable = await harness.driver.describeTable(
        harness.databaseName,
        harness.schemaName,
        fixtureRows,
      );
      const describedColumns = await harness.driver.describeColumns(
        harness.databaseName,
        harness.schemaName,
        fixtureRows,
      );
      const indexes = await harness.driver.getIndexes(
        harness.databaseName,
        harness.schemaName,
        parentRecords,
      );
      const foreignKeys = await harness.driver.getForeignKeys(
        harness.databaseName,
        harness.schemaName,
        childRecords,
      );
      expect(describedTable.map((column) => column.name.toLowerCase())).toEqual(
        expect.arrayContaining(["id", "display_name", "amount"]),
      );
      expect(findColumn(describedColumns, "id").isPrimaryKey).toBe(true);
      expect(findColumn(describedColumns, "notes").nullable).toBe(true);
      expect(
        indexes.some(
          (index) =>
            index.unique &&
            index.columns.some(
              (columnName) => columnName.toLowerCase() === "code",
            ),
        ),
      ).toBe(true);
      expect(
        foreignKeys.some(
          (foreignKey) =>
            foreignKey.column.toLowerCase() === "parent_id" &&
            foreignKey.referencedTable.toLowerCase() ===
              fixtureTableName(engineId, "parentRecords").toLowerCase(),
        ),
      ).toBe(true);
      const childDdl = await harness.driver.getCreateTableDDL(
        harness.databaseName,
        harness.schemaName,
        childRecords,
      );
      expect(childDdl.toLowerCase()).toContain(childRecords.toLowerCase());
      expect(childDdl).toMatch(/FOREIGN\s+KEY/i);
      expect(childDdl.toLowerCase()).toContain(
        fixtureTableName(engineId, "parentRecords").toLowerCase(),
      );

      const support = fixtureSupportSummary(engineId);
      if (support.routines) {
        const definition = await harness.driver.getRoutineDefinition(
          harness.databaseName,
          harness.schemaName,
          fixtureRoutineName(engineId, "totalAmount"),
          "function",
        );

        expect(definition.length).toBeGreaterThan(0);
        expect(definition.toLowerCase()).toMatch(/fixture|sum|create/);
      }
    });

    it("executes select, ddl, dml, multi-statement scripts, and transactions", async () => {
      const fixtureRowsColumns = await harness.driver.describeColumns(
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "fixtureRows"),
      );
      const fixtureRowsIdColumn = findColumn(fixtureRowsColumns, "id");
      const transactionProbeColumns = await harness.driver.describeColumns(
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "transactionProbe"),
      );
      const transactionProbeIdColumn = findColumn(
        transactionProbeColumns,
        "id",
      );
      const transactionProbeAccountNameColumn = findColumn(
        transactionProbeColumns,
        "account_name",
      );
      const transactionProbeBalanceColumn = findColumn(
        transactionProbeColumns,
        "balance",
      );
      const transactionProbeUpdatedAtColumn = findColumn(
        transactionProbeColumns,
        "updated_at",
      );
      const fixtureRowsTable = harness.driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "fixtureRows"),
      );
      const transactionProbeTable = harness.driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "transactionProbe"),
      );
      const selected = await harness.driver.query(
        `SELECT * FROM ${fixtureRowsTable} ORDER BY ${harness.driver.quoteIdentifier(fixtureRowsIdColumn.name)}`,
      );

      expect(selected.rowCount).toBe(2);
      expect(selected.columns.length).toBeGreaterThanOrEqual(6);

      const probeTableName = `rapidb_driver_probe_${engineId}_${Date.now()}`;
      const qualifiedProbeTable = harness.driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        probeTableName,
      );
      const probeIdColumn = probeColumnName(engineId, "id");
      const probeNoteColumn = probeColumnName(engineId, "note");
      await harness.driver.query(
        createProbeTableSql(engineId, qualifiedProbeTable),
      );
      await harness.driver.query(
        `INSERT INTO ${qualifiedProbeTable} (${harness.driver.quoteIdentifier(probeIdColumn)}, ${harness.driver.quoteIdentifier(probeNoteColumn)}) VALUES (1, ${sqlString("probe row")})`,
      );
      const probeSelect = await harness.driver.query(
        `SELECT ${harness.driver.quoteIdentifier(probeNoteColumn)} AS probe_note FROM ${qualifiedProbeTable}`,
      );
      expect(
        getCaseInsensitive(rowsFromQuery(probeSelect)[0] ?? {}, "probe_note"),
      ).toBe("probe row");
      await harness.driver.query(`DROP TABLE ${qualifiedProbeTable}`);

      const scriptId = 950_000 + Math.floor(Math.random() * 10_000);
      const scriptResult = await harness.driver.query(
        `INSERT INTO ${transactionProbeTable} (${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)}, ${harness.driver.quoteIdentifier(transactionProbeAccountNameColumn.name)}, ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)}, ${harness.driver.quoteIdentifier(transactionProbeUpdatedAtColumn.name)}) VALUES (${scriptId}, ${sqlString("Script Probe")}, 10.00, ${sqlTimestamp(engineId, "2026-04-21T10:00:00.000Z")});\nUPDATE ${transactionProbeTable} SET ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} = ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} + 5.25 WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)} = ${scriptId};\nSELECT ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} AS probe_balance FROM ${transactionProbeTable} WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)} = ${scriptId}`,
        undefined,
        engineId === "mysql" ? { hardCap: 100 } : undefined,
      );
      expect(
        Number(
          getCaseInsensitive(
            rowsFromQuery(scriptResult)[0] ?? {},
            "probe_balance",
          ),
        ),
      ).toBeCloseTo(15.25, 2);

      const transactionId = scriptId + 1;
      await harness.driver.query(
        `INSERT INTO ${transactionProbeTable} (${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)}, ${harness.driver.quoteIdentifier(transactionProbeAccountNameColumn.name)}, ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)}, ${harness.driver.quoteIdentifier(transactionProbeUpdatedAtColumn.name)}) VALUES (${transactionId}, ${sqlString("Tx Probe")}, 20.00, ${sqlTimestamp(engineId, "2026-04-21T10:00:01.000Z")})`,
      );
      await harness.driver.runTransaction([
        {
          sql: `UPDATE ${transactionProbeTable} SET ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} = ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} + 1 WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)} = ${transactionId}`,
          checkAffectedRows: true,
        },
        {
          sql: `UPDATE ${transactionProbeTable} SET ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} = ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} + 2 WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)} = ${transactionId}`,
          checkAffectedRows: true,
        },
      ]);
      const transactionCheck = await harness.driver.query(
        `SELECT ${harness.driver.quoteIdentifier(transactionProbeBalanceColumn.name)} AS probe_balance FROM ${transactionProbeTable} WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)} = ${transactionId}`,
      );
      expect(
        Number(
          getCaseInsensitive(
            rowsFromQuery(transactionCheck)[0] ?? {},
            "probe_balance",
          ),
        ),
      ).toBeCloseTo(23, 2);

      await harness.driver.query(
        `DELETE FROM ${transactionProbeTable} WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn.name)} IN (${scriptId}, ${transactionId})`,
      );
    });

    it("supports qualified names, pagination SQL, input coercion, and persisted edit checks", async () => {
      const paginationTable = fixtureTableName(engineId, "paginationRows");
      const paginationQualifiedName = harness.driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        paginationTable,
      );
      expect(paginationQualifiedName.length).toBeGreaterThan(0);

      const pagination = harness.driver.buildPagination(12, 5, 1);
      const paginationColumns = await harness.driver.describeColumns(
        harness.databaseName,
        harness.schemaName,
        paginationTable,
      );
      const paginationIdColumn = findColumn(paginationColumns, "id");
      const paginationResult = await harness.driver.query(
        `SELECT ${harness.driver.quoteIdentifier(paginationIdColumn.name)} AS row_id FROM ${paginationQualifiedName} ORDER BY ${harness.driver.quoteIdentifier(paginationIdColumn.name)} ${pagination.sql}`,
        pagination.params,
      );
      expect(
        Number(
          getCaseInsensitive(
            rowsFromQuery(paginationResult)[0] ?? {},
            "row_id",
          ),
        ),
      ).toBe(13);

      const fixtureColumns = await harness.driver.describeColumns(
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "fixtureRows"),
      );
      const boolColumn = findColumn(fixtureColumns, "is_active");
      expect(
        truthyBoolean(harness.driver.coerceInputValue("true", boolColumn)),
      ).toBe(true);

      const numericColumns = await harness.driver.describeColumns(
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "exactNumericSamples"),
      );
      const exactAmountColumn = findColumn(numericColumns, "exact_amount");
      const ratioColumn = findColumn(numericColumns, "ratio");
      const persistedCheck = harness.driver.checkPersistedEdit(
        exactAmountColumn,
        "123.450000",
        { persistedValue: "123.450000" },
      );
      expect(persistedCheck?.ok ?? true).toBe(true);

      if (engineId !== "sqlite") {
        const exactNumericResult = await harness.driver.query(
          `SELECT ${harness.driver.quoteIdentifier(exactAmountColumn.name)}, ${harness.driver.quoteIdentifier(ratioColumn.name)} FROM ${harness.driver.qualifiedTableName(harness.databaseName, harness.schemaName, fixtureTableName(engineId, "exactNumericSamples"))} ORDER BY ${harness.driver.quoteIdentifier(findColumn(numericColumns, "id").name)}`,
        );
        const exactNumericRows = rowsFromQuery(exactNumericResult);
        expect(
          String(getCaseInsensitive(exactNumericRows[0] ?? {}, "exact_amount")),
        ).toBe("123456789012.123456");
        expect(
          String(getCaseInsensitive(exactNumericRows[0] ?? {}, "ratio")),
        ).toBe("1.2500");
        expect(
          String(getCaseInsensitive(exactNumericRows[1] ?? {}, "exact_amount")),
        ).toBe("-45.600100");
        expect(
          String(getCaseInsensitive(exactNumericRows[2] ?? {}, "ratio")),
        ).toBe("0.3333");
      }

      const moneyProbeTable = `rapidb_money_probe_${engineId}_${Date.now()}`;
      const qualifiedMoneyProbeTable = harness.driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        moneyProbeTable,
      );
      const moneyIdColumn = probeColumnName(engineId, "id");
      const moneyAmountColumn = probeColumnName(engineId, "amount");
      const moneyProbeDescribeName =
        engineId === "oracle" ? moneyProbeTable.toUpperCase() : moneyProbeTable;
      await harness.driver.query(
        createMonetaryProbeTableSql(engineId, qualifiedMoneyProbeTable),
      );

      try {
        await harness.driver.query(
          `INSERT INTO ${qualifiedMoneyProbeTable} (${harness.driver.quoteIdentifier(moneyIdColumn)}, ${harness.driver.quoteIdentifier(moneyAmountColumn)}) VALUES (1, 10.25)`,
        );

        const moneyColumns = await harness.driver.describeColumns(
          harness.databaseName,
          harness.schemaName,
          moneyProbeDescribeName,
        );
        const amountColumn =
          moneyColumns.find(
            (candidate) => candidate.name.toLowerCase() === "amount",
          ) ??
          (engineId === "oracle"
            ? {
                ...exactAmountColumn,
                name: moneyAmountColumn,
                nativeType: "NUMBER(19,4)",
                category: "decimal" as const,
              }
            : findColumn(moneyColumns, "amount"));

        expect(amountColumn.category).toBe("decimal");

        const coercedMoneyInput = harness.driver.coerceInputValue(
          "1234.56",
          amountColumn,
        );

        await harness.driver.query(
          `UPDATE ${qualifiedMoneyProbeTable} SET ${harness.driver.quoteIdentifier(moneyAmountColumn)} = ${sqlNumericLiteral(coercedMoneyInput)} WHERE ${harness.driver.quoteIdentifier(moneyIdColumn)} = 1`,
        );

        const moneySelect = await harness.driver.query(
          `SELECT ${harness.driver.quoteIdentifier(moneyAmountColumn)} AS probe_amount FROM ${qualifiedMoneyProbeTable} WHERE ${harness.driver.quoteIdentifier(moneyIdColumn)} = 1`,
        );
        const rawMoneyValue = getCaseInsensitive(
          rowsFromQuery(moneySelect)[0] ?? {},
          "probe_amount",
        );
        const formattedMoneyValue = harness.driver.formatOutputValue(
          rawMoneyValue,
          amountColumn,
        );

        const numericMoneyValue = parseMonetaryLike(formattedMoneyValue);
        expect(numericMoneyValue).not.toBeNull();
        expect(numericMoneyValue).toBeCloseTo(1234.56, 2);
      } finally {
        await harness.driver.query(`DROP TABLE ${qualifiedMoneyProbeTable}`);
      }
    });
  });
}
