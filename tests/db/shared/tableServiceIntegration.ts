import * as mssql from "mssql";
import oracledb from "oracledb";
import {
  afterAll,
  beforeAll,
  describe,
  expect,
  it,
  onTestFinished,
} from "vitest";
import type { ConnectionManager } from "../../../src/extension/connectionManager";
import { isRequestRefusal } from "../../../src/extension/dbDrivers/requestRefusal";
import type { IDBDriver } from "../../../src/extension/dbDrivers/types";
import {
  buildWhere,
  validateFilterExpressions,
} from "../../../src/extension/table/filterSql";
import {
  executeAtomicSqlApplyPlan,
  executePreparedApplyPlan,
  prepareApplyChangesPlan,
} from "../../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../../src/extension/table/tableMutationService";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import type { DbEngineId } from "../../contracts/testingContracts";
import { createFakeConnectionManager } from "../../support/fakeConnectionManager";
import {
  createDriver,
  createLiveDriverHarness,
  disposeLiveDriverHarness,
  fixtureTableName,
  rowsFromQuery,
  steadyLiveTimeouts,
} from "../../support/liveDbHarness";
import {
  applyChangesTransactional,
  deleteTableRows,
  insertTableRow,
} from "../../support/tableMutations";
import { NATIVE_TARGETS } from "./mcpNativeSql";

/**
 * Methods set on the result replace the driver's own. All other state stays
 * shared: with Object.create() a write would leave the driver a second copy.
 */
function overridableDriver(driver: IDBDriver): IDBDriver {
  const overrides: Partial<IDBDriver> = {};
  return new Proxy(driver, {
    get: (target, property, receiver) =>
      Object.hasOwn(overrides, property)
        ? Reflect.get(overrides, property)
        : Reflect.get(target, property, receiver),
    set: (target, property, value) =>
      Reflect.set(
        typeof value === "function" ? overrides : target,
        property,
        value,
      ),
  });
}

function caseInsensitiveValue(
  row: Record<string, unknown> | undefined,
  key: string,
): unknown {
  if (!row) {
    return undefined;
  }

  const match = Object.keys(row).find(
    (candidate) => candidate.toLowerCase() === key.toLowerCase(),
  );
  return match ? row[match] : undefined;
}

function findColumnName(
  columns: Array<{ name: string }>,
  logicalName: string,
): string {
  const column = columns.find(
    (candidate) => candidate.name.toLowerCase() === logicalName.toLowerCase(),
  );

  if (!column) {
    throw new Error(`Expected column ${logicalName}.`);
  }

  return column.name;
}

function toPhysicalRecord(
  columns: Array<{ name: string }>,
  values: Record<string, unknown>,
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(values).map(([logicalName, value]) => [
      findColumnName(columns, logicalName),
      value,
    ]),
  );
}

function createManagerLike(
  connectionId: string,
  driver: IDBDriver | undefined,
  connection = { id: connectionId },
): ConnectionManager {
  return createFakeConnectionManager({
    getConnection: (id: string) =>
      id === connectionId ? connection : undefined,
    getDriver: (id: string) => (id === connectionId ? driver : undefined),
  });
}

export function registerTableServiceIntegrationTests(
  engineId: DbEngineId,
): void {
  describe(`${engineId} table services`, () => {
    let harness: Awaited<ReturnType<typeof createLiveDriverHarness>>;
    let readService: TableReadService;
    let mutationService: TableMutationService;
    let connectionManager: ConnectionManager;
    const connectionId = `live-${engineId}`;

    beforeAll(async () => {
      harness = await createLiveDriverHarness(engineId);
      connectionManager = createManagerLike(
        connectionId,
        harness.driver,
        harness.connection,
      );
      readService = new TableReadService(connectionManager);
      mutationService = new TableMutationService(
        connectionManager,
        readService,
      );
    });

    afterAll(async () => {
      await disposeLiveDriverHarness(harness);
    });

    it.each([
      "prepared",
      "atomic-mixed",
    ] as const)("%s rolls back a single-row UPDATE when an external schema change makes its cached key non-unique", async (path) => {
      const table = `RAPIDB_CARD_${Date.now().toString(36).toUpperCase()}`;
      const { driver } = harness;
      const database = harness.databaseName;
      const schema = harness.schemaName;
      const target = driver.qualifiedTableName(database, schema, table);
      const id = driver.quoteIdentifier("id");
      const value = driver.quoteIdentifier("value");
      await driver.query(
        `CREATE TABLE ${target} (${id} INT NOT NULL PRIMARY KEY, ${value} VARCHAR(30))`,
      );
      try {
        const columns = await readService.getColumns(
          connectionId,
          database,
          schema,
          table,
        );
        const prepared = prepareApplyChangesPlan(
          connectionManager,
          connectionId,
          database,
          schema,
          table,
          [{ primaryKeys: { id: 1 }, changes: { value: "changed" } }],
          columns,
        );
        if (!prepared.executable) throw new Error("Expected UPDATE plan");
        await driver.query(`DROP TABLE ${target}`);
        await driver.query(
          `CREATE TABLE ${target} (${id} INT NOT NULL, ${value} VARCHAR(30))`,
        );
        await driver.query(`INSERT INTO ${target} VALUES (1, 'first')`);
        await driver.query(`INSERT INTO ${target} VALUES (1, 'second')`);
        const result =
          path === "prepared"
            ? await executePreparedApplyPlan(connectionManager, prepared.plan)
            : await executeAtomicSqlApplyPlan(
                connectionManager,
                prepared.plan,
                [
                  await mutationService.prepareInsertRow(
                    connectionId,
                    database,
                    schema,
                    table,
                    { id: 3, value: "third" },
                  ),
                ],
              );
        expect(result.success).toBe(false);
        expect(result.error).toMatch(/affected 2 row\(s\); expected 1/);
        const stored = await driver.query(
          `SELECT ${value} FROM ${target} ORDER BY ${value}`,
          undefined,
          { database },
        );
        expect(stored.rows.map((row) => row.__col_0)).toEqual([
          "first",
          "second",
        ]);
      } finally {
        await driver.query(`DROP TABLE ${target}`);
      }
    });

    it.runIf(engineId === "oracle")(
      "reports a rejected UPDATE as not executed only while no trigger on the table could have committed work",
      async () => {
        const { driver } = harness;
        const database = harness.databaseName;
        const schema = harness.schemaName;
        const suffix = Date.now().toString(36).toUpperCase();
        const table = `RAPIDB_ORATRG_${suffix}`;
        const log = `RAPIDB_ORATRG_LOG_${suffix}`;
        const trigger = `RAPIDB_ORATRG_TRG_${suffix}`;
        const target = driver.qualifiedTableName(database, schema, table);
        const logTarget = driver.qualifiedTableName(database, schema, log);
        const q = (name: string) => driver.quoteIdentifier(name);
        const cleanup: string[] = [];
        try {
          await driver.query(
            `CREATE TABLE ${target} (${q("id")} INT PRIMARY KEY, ${q("v")} INT CHECK (${q("v")} < 100))`,
          );
          cleanup.unshift(`DROP TABLE ${target}`);
          await driver.query(`CREATE TABLE ${logTarget} (${q("msg")} INT)`);
          cleanup.unshift(`DROP TABLE ${logTarget}`);
          await driver.query(`INSERT INTO ${target} VALUES (1, 1)`);
          const columns = await readService.getColumns(
            connectionId,
            database,
            schema,
            table,
          );
          const apply = (id: number) =>
            applyChangesTransactional(
              connectionManager,
              connectionId,
              database,
              schema,
              table,
              [{ primaryKeys: { id }, changes: { v: 500 } }],
              columns,
            );

          const rejected = await apply(1);
          expect(rejected.outcomeUnknown).toBe(false);
          expect(rejected.error).toMatch(
            /^Transaction was not executed; no changes were made\. ORA-02290/,
          );
          const missing = await apply(2);
          expect(missing.outcomeUnknown).toBe(false);
          expect(missing.error).toMatch(
            /^Transaction was not executed; no changes were made\. Row not found/,
          );

          await driver.query(
            `CREATE TRIGGER ${q(schema)}.${q(trigger)} BEFORE UPDATE ON ${target} FOR EACH ROW
DECLARE PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  INSERT INTO ${logTarget} VALUES (:NEW.${q("v")});
  COMMIT;
END;`,
          );
          const triggered = await apply(1);
          expect(triggered.outcomeUnknown).toBe(true);
          expect(triggered.error).toMatch(
            /^Transaction failed; its outcome may be unknown\..*ORA-02290.*trigger.*autonomous transaction/s,
          );
          const logged = await driver.query(
            `SELECT COUNT(*) FROM ${logTarget}`,
          );
          expect(Number(logged.rows[0]?.__col_0)).toBe(1);
          const stored = await driver.query(`SELECT ${q("v")} FROM ${target}`);
          expect(Number(stored.rows[0]?.__col_0)).toBe(1);
          // A row trigger does not fire when the UPDATE matches no row.
          const missingWithRowTrigger = await apply(2);
          expect(missingWithRowTrigger.outcomeUnknown).toBe(false);
          expect(missingWithRowTrigger.error).toMatch(
            /^Transaction was not executed; no changes were made\. Row not found/,
          );
          await driver.query(
            `CREATE TRIGGER ${q(schema)}.${q(`${trigger}_S`)} BEFORE UPDATE ON ${target}
BEGIN
  NULL;
END;`,
          );
          const missingWithStatementTrigger = await apply(2);
          expect(missingWithStatementTrigger.outcomeUnknown).toBe(true);
          expect(missingWithStatementTrigger.error).toMatch(
            /Row not found.*trigger/s,
          );

          // A trigger that rewrites the value fails verification after the
          // autonomous log trigger already committed its row.
          await driver.query(
            `CREATE TRIGGER ${q(schema)}.${q(`${trigger}_N`)} BEFORE UPDATE ON ${target} FOR EACH ROW
BEGIN
  :NEW.${q("v")} := :NEW.${q("v")} + 1;
END;`,
          );
          const rewritten = await applyChangesTransactional(
            connectionManager,
            connectionId,
            database,
            schema,
            table,
            [{ primaryKeys: { id: 1 }, changes: { v: 5 } }],
            columns,
          );
          expect(rewritten.outcomeUnknown).toBe(true);
          expect(rewritten.error).toMatch(
            /verification failed.*trigger.*autonomous transaction/s,
          );
          const loggedAgain = await driver.query(
            `SELECT COUNT(*) FROM ${logTarget}`,
          );
          expect(Number(loggedAgain.rows[0]?.__col_0)).toBe(2);
        } finally {
          for (const statement of cleanup) {
            await driver.query(statement).catch(() => undefined);
          }
        }
      },
    );

    it("preserves prototype-named columns in pages and multi-chunk exports", async () => {
      const table = `RAPIDB_PROTO_${Date.now().toString(36).toUpperCase()}`;
      const target = harness.driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        table,
      );
      const quote = (name: string) => harness.driver.quoteIdentifier(name);
      await harness.driver.query(
        `CREATE TABLE ${target} (${quote("id")} INT PRIMARY KEY, ${quote("__proto__")} VARCHAR(30), ${quote("constructor")} VARCHAR(30), ${quote("__rapidb_col_0")} INT)`,
      );
      try {
        for (const [id, value] of [
          [1, "first"],
          [2, "second"],
          [3, null],
        ] as const) {
          await harness.driver.query(
            `INSERT INTO ${target} (${quote("id")}, ${quote("__proto__")}, ${quote("constructor")}, ${quote("__rapidb_col_0")}) VALUES (${id}, ${value === null ? "NULL" : `'${value}'`}, 'ctor', ${4 - id})`,
          );
        }
        const page = await readService.getPage(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          table,
          1,
          10,
          [],
        );
        const expected = [
          {
            id: 1,
            ["__proto__"]: "first",
            constructor: "ctor",
            __rapidb_col_0: 3,
          },
          {
            id: 2,
            ["__proto__"]: "second",
            constructor: "ctor",
            __rapidb_col_0: 2,
          },
          {
            id: 3,
            ["__proto__"]: null,
            constructor: "ctor",
            __rapidb_col_0: 1,
          },
        ];
        expect(page.rows).toEqual(expected);
        for (const row of page.rows) {
          expect(Object.hasOwn(row, "__proto__")).toBe(true);
          expect(Object.getPrototypeOf(row)).toBe(Object.prototype);
        }
        const rows: Record<string, unknown>[] = [];
        for await (const chunk of readService.exportAll(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          table,
          2,
        )) {
          rows.push(...chunk.rows);
        }
        expect(JSON.stringify(rows)).toBe(JSON.stringify(expected));
        const sorted = await readService.getPage(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          table,
          1,
          10,
          [],
          { column: "__rapidb_col_0", direction: "asc" },
        );
        expect(sorted.rows.map((row) => row.id)).toEqual([3, 2, 1]);
      } finally {
        await harness.driver.query(`DROP TABLE ${target}`);
      }
    });

    it("reads filtered and sorted pages and falls back cleanly when count queries fail", async () => {
      const columns = await readService.getColumns(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "paginationRows"),
      );
      const pageGroupColumn = columns.find(
        (column) => column.name.toLowerCase() === "page_group",
      );
      const titleColumn = columns.find(
        (column) => column.name.toLowerCase() === "title",
      );

      if (!pageGroupColumn || !titleColumn) {
        throw new Error("Expected pagination fixture columns.");
      }

      const page = await readService.getPage(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "paginationRows"),
        1,
        5,
        [{ column: pageGroupColumn.name, operator: "eq", value: "2" }],
        { column: titleColumn.name, direction: "desc" },
      );

      expect(page.totalCount).toBe(12);
      expect(page.rows).toHaveLength(5);
      expect(
        String(caseInsensitiveValue(page.rows[0], titleColumn.name)),
      ).toContain("24");

      const countFailingDriver = overridableDriver(harness.driver);
      countFailingDriver.query = async (sql, params) => {
        if (/count\(\*\)/i.test(sql)) {
          throw new Error("Count failed");
        }

        return harness.driver.query(sql, params);
      };

      const fallbackService = new TableReadService(
        createManagerLike(connectionId, countFailingDriver),
      );
      const fallbackPage = await fallbackService.getPage(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "paginationRows"),
        1,
        5,
        [],
      );

      expect(fallbackPage.totalCount).toBe(6);
      expect(fallbackPage.rows).toHaveLength(5);
    });

    if (engineId === "oracle" || engineId === "mssql") {
      it("ignores blank temporal list entries and handles backend filter limits", async () => {
        const { driver } = harness;
        const oracle = engineId === "oracle";
        const table = `RAPIDB_FILTER_${Date.now().toString(36).toUpperCase()}`;
        const scope = [
          connectionId,
          harness.databaseName,
          harness.schemaName,
          table,
        ] as const;
        const target = driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          table,
        );
        const nativeName = (name: string) =>
          oracle ? name.toUpperCase() : name;
        const queryPage = (
          filters: Parameters<TableReadService["getPage"]>[6],
        ) => readService.getPage(...scope, 1, 20, filters);
        const filter = (name: string, value: string) => ({
          column: nativeName(name),
          operator: "in" as const,
          value,
        });
        const refusal = (message: RegExp) => (error: unknown) =>
          isRequestRefusal(error) && message.test(error.message);
        await driver.query(
          `CREATE TABLE ${target} (id INT PRIMARY KEY, d ${oracle ? "TIMESTAMP" : "datetime"}, label ${oracle ? "VARCHAR2(20)" : "varchar(20)"})`,
        );
        try {
          const dates = oracle
            ? [
                "TIMESTAMP '2024-01-01 00:00:00'",
                "TIMESTAMP '1900-01-01 00:00:00'",
              ]
            : ["'2024-01-01T00:00:00'", "'1900-01-01T00:00:00'"];
          await driver.query(
            `INSERT INTO ${target} VALUES (1, ${dates[0]}, 'x')`,
          );
          await driver.query(
            `INSERT INTO ${target} VALUES (2, ${dates[1]}, 'y')`,
          );
          await driver.query(`INSERT INTO ${target} VALUES (3, NULL, NULL)`);
          expect(
            (await queryPage([filter("d", "2024-01-01 00:00:00,, ")])).rows.map(
              (row) => Number(caseInsensitiveValue(row, "id")),
            ),
          ).toEqual([1]);
          await expect(queryPage([filter("d", ", ,")])).rejects.toSatisfy(
            refusal(/expects a filter value/),
          );
          const list = (size: number) =>
            Array<string>(size).fill("x").join(",");
          const supported = oracle ? 1000 : 2096;
          expect(
            (await queryPage([filter("label", list(supported))])).rows,
          ).toHaveLength(1);
          if (oracle) {
            const bigList = filter("label", `${list(1000)},y`);
            expect((await queryPage([bigList])).rows).toHaveLength(2);
            expect(
              (
                await queryPage([bigList, filter("d", "1900-01-01 00:00:00")])
              ).rows.map((row) => Number(caseInsensitiveValue(row, "id"))),
            ).toEqual([2]);
          } else {
            await expect(
              queryPage([filter("label", list(2101))]),
            ).rejects.toSatisfy(refusal(/SQL Server.*2,100/));
            await expect(
              queryPage([
                filter("label", list(1049)),
                filter("label", list(1048)),
              ]),
            ).rejects.toSatisfy(refusal(/2,100/));
          }
        } finally {
          await driver.query(`DROP TABLE ${target}`);
        }
      });
    }

    if (engineId === "oracle") {
      it("excludes NULL for BLOB and spatial not equal, and lists LONG's null operators", async () => {
        const { driver } = harness;
        const table = `RAPIDB_LOB_${Date.now().toString(36).toUpperCase()}`;
        const target = driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          table,
        );
        const scope = [
          connectionId,
          harness.databaseName,
          harness.schemaName,
          table,
        ] as const;
        await driver.query(
          `CREATE TABLE ${target} (id INT PRIMARY KEY, bytes BLOB, geom MDSYS.SDO_GEOMETRY, legacy LONG)`,
        );
        try {
          for (const [id, byte, point] of [
            [1, "01", 1],
            [2, "02", 2],
          ] as const) {
            await driver.query(
              `INSERT INTO ${target} (id, bytes, geom) VALUES (${id}, TO_BLOB(HEXTORAW('${byte}')), MDSYS.SDO_GEOMETRY(2001, NULL, MDSYS.SDO_POINT_TYPE(${point}, ${point}, NULL), NULL, NULL))`,
            );
          }
          await driver.query(`INSERT INTO ${target} (id) VALUES (3)`);
          const wkt = (
            await driver.query(
              `SELECT SDO_UTIL.TO_WKTGEOMETRY(geom) FROM ${target} WHERE id = 1`,
            )
          ).rows[0].__col_0;
          expect(wkt).toEqual(expect.stringMatching(/POINT/i));
          for (const [column, value] of [
            ["BYTES", "0x01"],
            ["GEOM", String(wkt)],
          ]) {
            const filter = async (operator: "eq" | "neq") =>
              (
                await readService.getPage(...scope, 1, 20, [
                  { column, operator, value },
                ])
              ).rows.map((row) => Number(caseInsensitiveValue(row, "id")));
            expect(await filter("eq"), column).toEqual([1]);
            expect(await filter("neq"), column).toEqual([2]);
          }
          const columns = await readService.getColumns(...scope);
          expect(() =>
            validateFilterExpressions(
              [{ column: "LEGACY", operator: "eq", value: "x" }],
              columns,
              { listAllowedOperators: true },
            ),
          ).toThrow(/Allowed operators: is_null, is_not_null/);
        } finally {
          await driver.query(`DROP TABLE ${target}`);
        }
      });
    }

    it("filters text columns by exact value, not by substring", async () => {
      const { driver } = harness;
      const table = `RAPIDB_TEXTEQ_${Date.now().toString(36).toUpperCase()}`;
      const target = driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        table,
      );
      const q = (name: string) => driver.quoteIdentifier(name);
      const national =
        engineId === "mssql"
          ? "NVARCHAR(30)"
          : engineId === "oracle"
            ? "NVARCHAR2(30)"
            : "VARCHAR(30)";
      const n = engineId === "mssql" || engineId === "oracle" ? "N" : "";
      await driver.query(
        `CREATE TABLE ${target} (${q("id")} INT NOT NULL PRIMARY KEY, ${q("v")} VARCHAR(30), ${q("w")} ${national}, ${q("c")} CHAR(6))`,
      );
      try {
        const seed: Array<[number, string | null, string | null, string]> = [
          [1, "100", "Привет", "100"],
          [2, "1000", "привет", "1000"],
          [3, "2100", "Прив", "2100"],
          [4, " 100", null, " 100"],
          [5, "a%_*'b", "x", "x"],
          [6, null, "y", "y"],
        ];
        const literal = (value: string | null, prefix = "") =>
          value === null ? "NULL" : `${prefix}'${value.replace(/'/g, "''")}'`;
        for (const [id, v, w, c] of seed) {
          await driver.query(
            `INSERT INTO ${target} (${q("id")}, ${q("v")}, ${q("w")}, ${q("c")}) VALUES (${id}, ${literal(v)}, ${literal(w, n)}, ${literal(c)})`,
          );
        }
        const columns = await readService.getColumns(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          table,
        );
        for (const name of ["v", "w", "c"]) {
          expect(
            columns.find((column) => column.name.toLowerCase() === name)
              ?.filterOperators,
            name,
          ).toEqual(["like", "eq", "neq", "in", "is_null", "is_not_null"]);
        }
        const ids = async (
          column: string,
          operator: "eq" | "neq" | "in" | "like",
          value: string,
        ) => {
          const page = await readService.getPage(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
            1,
            50,
            [{ column, operator, value }],
            { column: "id", direction: "asc" },
          );
          return page.rows.map((row) =>
            Number(caseInsensitiveValue(row, "id")),
          );
        };
        expect(await ids("v", "eq", "100")).toEqual([1]);
        expect(await ids("v", "like", "100")).toEqual([1, 2, 3, 4]);
        expect(await ids("v", "eq", " 100")).toEqual([4]);
        expect(await ids("v", "neq", "100")).toEqual([2, 3, 4, 5]);
        expect(await ids("v", "in", "100, 2100, 99")).toEqual([1, 3]);
        expect(await ids("v", "eq", "a%_*'b")).toEqual([5]);
        expect(await ids("v", "eq", "a%")).toEqual([]);
        expect(await ids("v", "eq", "1_0")).toEqual([]);
        expect(await ids("v", "in", "%, _, *")).toEqual([]);
        expect(await ids("c", "eq", "100")).toEqual([1]);
        expect(await ids("c", "eq", " 100")).toEqual([4]);
        expect(await ids("c", "in", "100, 2100")).toEqual([1, 3]);
        const ignoresCase = engineId === "mysql" || engineId === "mssql";
        expect(await ids("w", "eq", "Привет")).toEqual(
          ignoresCase ? [1, 2] : [1],
        );
        expect(await ids("w", "neq", "Привет")).toEqual(
          ignoresCase ? [3, 5, 6] : [2, 3, 5, 6],
        );
        expect(await ids("v", "eq", "100 ")).toEqual(
          engineId === "mssql" ? [1] : [],
        );
        await driver.query(
          `INSERT INTO ${target} (${q("id")}, ${q("v")}, ${q("w")}, ${q("c")}) VALUES (7, '', ${n}'z', 'z')`,
        );
        expect(await ids("v", "in", "100,,2100,")).toEqual([1, 3]);
        expect(await ids("v", "in", ",100, ,")).toEqual([1]);
        expect(await ids("v", "eq", "")).toEqual(
          engineId === "oracle" ? [] : [7],
        );
        expect(await ids("v", "neq", "")).toEqual([1, 2, 3, 4, 5]);
      } finally {
        await driver.query(`DROP TABLE ${target}`);
      }
    });

    it.runIf(["postgres", "mysql", "sqlite"].includes(engineId))(
      "keeps exact text filters on the bare column so its index can be used",
      async () => {
        const { driver } = harness;
        const table = `rapidb_textix_${Date.now().toString(36)}`;
        const target = driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          table,
        );
        const q = (name: string) => driver.quoteIdentifier(name);
        await driver.query(
          `CREATE TABLE ${target} (${q("id")} INT NOT NULL PRIMARY KEY, ${q("v")} VARCHAR(30))`,
        );
        try {
          await driver.query(
            `CREATE INDEX ${q(`${table}_v`)} ON ${engineId === "sqlite" ? q(table) : target} (${q("v")})`,
          );
          if (engineId === "postgres") {
            await driver.query(
              `INSERT INTO ${target} SELECT g, 'r' || g FROM generate_series(1, 5000) g`,
            );
            await driver.query(`ANALYZE ${target}`);
          } else if (engineId === "mysql") {
            await driver.query(
              `INSERT INTO ${target} WITH RECURSIVE s(g) AS (SELECT 1 UNION ALL SELECT g + 1 FROM s WHERE g < 900) SELECT g, CONCAT('r', g) FROM s`,
            );
            await driver.query(`ANALYZE TABLE ${target}`);
          }
          const columns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
          );
          for (const filter of [
            { column: "v", operator: "eq", value: "r100" },
            { column: "v", operator: "in", value: "r100, r200" },
          ] as const) {
            const { clause, params } = buildWhere(driver, [filter], columns);
            const plan = await driver.query(
              `${engineId === "sqlite" ? "EXPLAIN QUERY PLAN" : "EXPLAIN"} SELECT * FROM ${target} ${clause}`,
              params,
            );
            if (engineId === "mysql") {
              const [row] = rowsFromQuery(plan);
              expect(row?.key, filter.operator).toBe(`${table}_v`);
              expect(["ref", "range", "const"], filter.operator).toContain(
                row?.type,
              );
            } else {
              expect(JSON.stringify(plan.rows), filter.operator).toContain(
                `${table}_v`,
              );
            }
          }
        } finally {
          await driver.query(`DROP TABLE ${target}`);
        }
      },
    );

    it.runIf(engineId === "mssql" || engineId === "oracle")(
      "has the plan of an exact text filter seek the column's index",
      async () => {
        const { driver } = harness;
        const table = `rapidb_textplan_${Date.now().toString(36)}`;
        const index = `${table}_ix`;
        const target = driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          table,
        );
        const q = (name: string) => driver.quoteIdentifier(name);
        const cleanup: string[] = [];
        const filters = [
          { column: "v", operator: "eq", value: "needle-12345" },
          { column: "v", operator: "in", value: "needle-12345,needle-12346" },
        ] as const;
        try {
          await driver.query(
            `CREATE TABLE ${target} (${q("id")} INT PRIMARY KEY, ${q("v")} ${engineId === "oracle" ? "VARCHAR2(100)" : "VARCHAR(100) COLLATE SQL_Latin1_General_CP1_CI_AS"} NOT NULL)`,
          );
          cleanup.unshift(`DROP TABLE ${target}`);
          if (engineId === "mssql") {
            await driver.query(
              `WITH g AS (SELECT TOP(16384) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) n FROM sys.all_objects a CROSS JOIN sys.all_objects b) INSERT INTO ${target} SELECT n, CONCAT('needle-', n) FROM g`,
            );
            await driver.query(
              `CREATE INDEX ${q(index)} ON ${target} (${q("v")})`,
            );
          } else {
            await driver.query(
              `INSERT INTO ${target} SELECT LEVEL, 'needle-' || LEVEL FROM DUAL CONNECT BY LEVEL <= 16384`,
            );
            await driver.query(
              `CREATE INDEX ${q(harness.schemaName)}.${q(index)} ON ${target} (${q("v")})`,
            );
            await driver.query(
              `BEGIN DBMS_STATS.GATHER_TABLE_STATS('${harness.schemaName}', '"${table}"', cascade => TRUE); END;`,
            );
          }
          const columns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
          );
          if (engineId === "mssql") {
            const native = NATIVE_TARGETS.mssql;
            const client = await new mssql.ConnectionPool({
              server: native.host,
              port: native.port,
              user: native.user,
              password: native.password,
              database: native.database,
              options: { encrypt: true, trustServerCertificate: true },
            }).connect();
            try {
              for (const filter of filters) {
                const { clause, params } = buildWhere(
                  driver,
                  [filter],
                  columns,
                );
                const request = client.request();
                params.forEach((param, i) => {
                  request.input(`p${i}`, mssql.NVarChar, param);
                });
                let i = 0;
                const result = await request.query(
                  `SET STATISTICS XML ON; SELECT * FROM ${target} ${clause.replace(/\?/g, () => `@p${i++}`)}; SET STATISTICS XML OFF;`,
                );
                const plan = (result.recordsets as unknown as unknown[][])
                  .flat()
                  .flatMap((row) => Object.values(row as object))
                  .filter(
                    (value): value is string =>
                      typeof value === "string" &&
                      value.includes("<ShowPlanXML"),
                  )
                  .join("\n");
                expect(result.recordset, filter.operator).toHaveLength(
                  params.length,
                );
                expect(plan, filter.operator).toMatch(
                  new RegExp(
                    `PhysicalOp="Index Seek"[^]*?Index="\\[${index}\\]"`,
                  ),
                );
              }
            } finally {
              await client.close();
            }
          } else {
            const native = NATIVE_TARGETS.oracle;
            const client = await oracledb.getConnection({
              user: native.user,
              password: native.password,
              connectString: native.connectString,
            });
            try {
              for (const filter of filters) {
                const { clause, params } = buildWhere(
                  driver,
                  [filter],
                  columns,
                );
                const result = await client.execute(
                  `SELECT * FROM ${target} ${clause}`,
                  params as string[],
                );
                expect(result.rows, filter.operator).toHaveLength(
                  params.length,
                );
                const statementId = `${table}_${filter.operator}`;
                await client.execute(
                  `EXPLAIN PLAN SET STATEMENT_ID = '${statementId}' INTO PLAN_TABLE FOR SELECT * FROM ${target} ${clause}`,
                  params as string[],
                );
                const plan = await client.execute<[string, string, string]>(
                  `SELECT operation, options, object_name FROM PLAN_TABLE WHERE statement_id = :1`,
                  [statementId],
                );
                expect(
                  (plan.rows ?? []).some(
                    ([operation, options, object]) =>
                      operation === "INDEX" &&
                      /(?:RANGE|UNIQUE) SCAN/.test(options) &&
                      object === index,
                  ),
                  JSON.stringify(plan.rows),
                ).toBe(true);
              }
            } finally {
              await client.close();
            }
          }
        } finally {
          for (const statement of cleanup) {
            await driver.query(statement);
          }
        }
      },
    );

    it("filters uuid, enum, citext, rowid and untyped columns by exact value", async (context) => {
      const { driver } = harness;
      const table = `RAPIDB_TYPEEQ_${Date.now().toString(36).toUpperCase()}`;
      const target = driver.qualifiedTableName(
        harness.databaseName,
        harness.schemaName,
        table,
      );
      const q = (name: string) => driver.quoteIdentifier(name);
      const u1 = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
      const u2 = "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12";
      const cleanup: string[] = [];
      const cleanupFailures: unknown[] = [];
      const create = async (statement: string, drop: string) => {
        await driver.query(statement);
        cleanup.unshift(drop);
      };
      const ids = async (
        column: string,
        operator: "eq" | "neq" | "in",
        value: string,
      ) =>
        (
          await readService.getPage(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
            1,
            50,
            [{ column, operator, value }],
            { column: engineId === "oracle" ? "ID" : "id", direction: "asc" },
          )
        ).rows.map((row) => Number(caseInsensitiveValue(row, "id")));
      const operatorsOf = async (name: string) =>
        (
          await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
          )
        ).find((column) => column.name.toLowerCase() === name)?.filterOperators;
      const exact = ["like", "eq", "neq", "in", "is_null", "is_not_null"];
      const isFilterError = (error: unknown) =>
        Boolean(
          driver
            .getCapabilities?.()
            ?.isTableFilterError?.(
              error instanceof Error ? error.message : String(error),
            ),
        );
      try {
        if (engineId === "postgres") {
          const enumType = `${q(harness.schemaName)}.${q(`${table}_mood`)}`;
          const citextDomain = `${q(harness.schemaName)}.${q(`${table}_ci`)}`;
          const citextSchema = `${table.toLowerCase()}_ext`;
          const installed = await driver.query(
            "SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'citext'",
          );
          if (installed.rows.length > 0) {
            context.skip(
              "citext is already installed; this test moves its own extension between schemas",
            );
            return;
          }
          await create(
            `CREATE SCHEMA ${q(citextSchema)}`,
            `DROP SCHEMA ${q(citextSchema)}`,
          );
          await create(
            `CREATE EXTENSION citext SCHEMA ${q(citextSchema)}`,
            "DROP EXTENSION citext",
          );
          await create(
            `CREATE DOMAIN ${citextDomain} AS ${q(citextSchema)}.citext`,
            `DROP DOMAIN ${citextDomain}`,
          );
          await create(
            `CREATE TYPE ${enumType} AS ENUM ('happy', 'sad', 'Happy')`,
            `DROP TYPE ${enumType}`,
          );
          await create(
            `CREATE TABLE ${target} (${q("id")} INT PRIMARY KEY, ${q("u")} UUID, ${q("m")} ${enumType}, ${q("ci")} ${q(citextSchema)}.citext, ${q("cd")} ${citextDomain})`,
            `DROP TABLE ${target}`,
          );
          const described = await harness.driver.describeColumns(
            harness.databaseName,
            harness.schemaName,
            table,
          );
          const ci = described.find((column) => column.name === "ci");
          expect(ci?.nativeType).toBe(`${citextSchema}.citext`);
          expect(ci?.postgresCitextSchema).toBe(citextSchema);
          expect(ci?.filterOperators).toEqual(exact);
          const cd = described.find((column) => column.name === "cd");
          expect(cd).toMatchObject({
            category: "text",
            postgresCitextSchema: citextSchema,
            filterOperators: exact,
          });
          await driver.query(
            `INSERT INTO ${target} (${q("id")}, ${q("ci")}, ${q("cd")}) VALUES (100, 'Abc', 'Abc'), (101, 'x', 'x')`,
          );
          for (const column of ["ci", "cd"]) {
            expect(await ids(column, "eq", "ABC"), column).toEqual([100]);
            expect(await ids(column, "neq", "aBC"), column).toEqual([101]);
            expect(await ids(column, "in", "ABC,, X"), column).toEqual([
              100, 101,
            ]);
          }
          await driver.query(`DELETE FROM ${target}`);
          await driver.query("ALTER EXTENSION citext SET SCHEMA public");
          readService.clearForConnection(connectionId);
          await driver.query(
            `INSERT INTO ${target} (${q("id")}, ${q("u")}, ${q("m")}, ${q("ci")}) VALUES (1, '${u1}', 'happy', 'Abc'), (2, '${u2}', 'sad', 'abc '), (3, NULL, 'Happy', 'x'), (4, '${u1.toUpperCase()}', NULL, NULL)`,
          );
          for (const name of ["u", "m", "ci"]) {
            expect(await operatorsOf(name), name).toEqual(exact);
          }
          expect(await ids("u", "eq", u1)).toEqual([1, 4]);
          expect(await ids("u", "eq", ` {${u2}} `)).toEqual([2]);
          expect(await ids("u", "neq", u1)).toEqual([2]);
          expect(await ids("u", "in", `${u2}, ${u1}`)).toEqual([1, 2, 4]);
          await expect(ids("u", "eq", "not-a-uuid")).rejects.toSatisfy(
            (error: unknown) =>
              isFilterError(error) &&
              /invalid input syntax for type uuid/.test(String(error)),
          );
          expect(await ids("m", "eq", "happy")).toEqual([1]);
          expect(await ids("m", "neq", "happy")).toEqual([2, 3]);
          expect(await ids("m", "in", "Happy, sad")).toEqual([2, 3]);
          await expect(ids("m", "eq", "angry")).rejects.toSatisfy(
            (error: unknown) =>
              isFilterError(error) &&
              /invalid input value for enum/.test(String(error)),
          );
          expect(await ids("ci", "eq", "ABC")).toEqual([1]);
          expect(await ids("ci", "eq", "ABC ")).toEqual([2]);
          expect(await ids("ci", "neq", "abc")).toEqual([2, 3]);
          expect(await ids("ci", "in", "ABC, X")).toEqual([1, 3]);
          await driver.query(
            `INSERT INTO ${target} (${q("id")}, ${q("u")}, ${q("m")}, ${q("ci")}) SELECT g, pg_catalog.md5(g::text)::uuid, 'sad', 'r' || g FROM generate_series(10, 5000) g`,
          );
          for (const name of ["u", "m", "ci"]) {
            await driver.query(
              `CREATE INDEX ${q(`${table}_${name}`)} ON ${target} (${q(name)})`,
            );
          }
          await driver.query(`ANALYZE ${target}`);
          const columns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
          );
          for (const filter of [
            { column: "u", operator: "eq", value: u1 },
            { column: "m", operator: "eq", value: "happy" },
            { column: "ci", operator: "eq", value: "ABC" },
          ] as const) {
            const { clause, params } = buildWhere(driver, [filter], columns);
            const plan = await driver.query(
              `EXPLAIN SELECT * FROM ${target} ${clause}`,
              params,
            );
            expect(JSON.stringify(plan.rows), filter.column).toContain(
              `${table}_${filter.column}`,
            );
          }
        } else if (engineId === "mssql") {
          await create(
            `CREATE TABLE ${target} (${q("id")} INT NOT NULL PRIMARY KEY, ${q("u")} UNIQUEIDENTIFIER)`,
            `DROP TABLE ${target}`,
          );
          await driver.query(
            `INSERT INTO ${target} VALUES (1, '${u1}'), (2, '${u2}'), (3, NULL)`,
          );
          expect(await operatorsOf("u")).toEqual(exact);
          expect(await ids("u", "eq", u1.toUpperCase())).toEqual([1]);
          expect(await ids("u", "eq", ` {${u2}} `)).toEqual([2]);
          expect(await ids("u", "neq", u1)).toEqual([2]);
          expect(await ids("u", "in", `${u1}, ${u2}`)).toEqual([1, 2]);
          for (const operator of ["eq", "neq", "in"] as const) {
            for (const value of ["not-a-uuid", `${u1}x`, `{${u1}`]) {
              await expect(ids("u", operator, value)).rejects.toThrow(
                /^\[RapiDB Filter\] Column u expects a uniqueidentifier/,
              );
            }
          }
          expect(await ids("u", "in", `${u1},, ${u2},`)).toEqual([1, 2]);
        } else if (engineId === "mysql") {
          await create(
            `CREATE TABLE ${target} (${q("id")} INT NOT NULL PRIMARY KEY, ${q("e")} ENUM('ab', 'cd', 'x y', ' ab') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci, ${q("s")} SET('a', 'b', ' a'), ${q("l")} ENUM('a', 'é') CHARACTER SET latin1)`,
            `DROP TABLE ${target}`,
          );
          await driver.query(
            `INSERT INTO ${target} VALUES (1, 'ab', 'a', 'a'), (2, 'cd', 'a,b', 'é'), (3, 'x y', '', NULL), (4, NULL, NULL, NULL), (5, ' ab', ' a', 'a')`,
          );
          expect(await operatorsOf("e")).toEqual(exact);
          expect(await operatorsOf("s")).toEqual(exact);
          expect(await ids("e", "eq", "ab")).toEqual([1]);
          expect(await ids("e", "eq", "AB ")).toEqual([1]);
          expect(await ids("e", "eq", " AB ")).toEqual([5]);
          expect(await ids("e", "eq", "x y")).toEqual([3]);
          expect(await ids("e", "neq", "ab")).toEqual([2, 3, 5]);
          expect(await ids("e", "in", "cd, x y")).toEqual([2, 3]);
          expect(await ids("e", "eq", "zz")).toEqual([]);
          expect(await ids("s", "eq", "a,b")).toEqual([2]);
          expect(await ids("s", "eq", " a")).toEqual([5]);
          expect(await ids("s", "neq", "a")).toEqual([2, 3, 5]);
          expect(await ids("s", "in", "a, , b")).toEqual([1]);
          expect(await ids("l", "eq", "é")).toEqual([2]);
          expect(await ids("l", "eq", "ж")).toEqual([]);
          expect(await ids("l", "in", "ж, a")).toEqual([1, 5]);
          expect(await ids("l", "neq", "ж")).toEqual([1, 2, 5]);
        } else if (engineId === "oracle") {
          await create(
            `CREATE TABLE ${target} (${q("ID")} NUMBER PRIMARY KEY, ${q("RID")} ROWID, ${q("UR")} UROWID)`,
            `DROP TABLE ${target}`,
          );
          await driver.query(
            `INSERT INTO ${target} (${q("ID")}) SELECT LEVEL FROM DUAL CONNECT BY LEVEL <= 3`,
          );
          await driver.query(
            `UPDATE ${target} SET ${q("RID")} = ROWID, ${q("UR")} = ROWID WHERE ${q("ID")} < 3`,
          );
          const rowids = rowsFromQuery(
            await driver.query(
              `SELECT ROWIDTOCHAR(${q("RID")}) AS R FROM ${target} WHERE ${q("ID")} < 3 ORDER BY ${q("ID")}`,
            ),
          ).map((row) => String(caseInsensitiveValue(row, "R")));
          expect(rowids).toHaveLength(2);
          for (const name of ["rid", "ur"]) {
            expect(await operatorsOf(name), name).toEqual(exact);
          }
          for (const column of ["RID", "UR"]) {
            expect(await ids(column, "eq", ` ${rowids[0]} `)).toEqual([1]);
            expect(await ids(column, "neq", rowids[0])).toEqual([2]);
            expect(await ids(column, "in", rowids.join(", "))).toEqual([1, 2]);
            for (const operator of ["eq", "neq", "in"] as const) {
              await expect(
                ids(column, operator, "not-a-rowid"),
              ).rejects.toThrow(/^\[RapiDB Filter\] Column \S+ expects/);
            }
            expect(await ids(column, "eq", "00000001.0000.0001")).toEqual([]);
          }
          await expect(ids("RID", "eq", "/".repeat(18))).rejects.toSatisfy(
            (error: unknown) =>
              isFilterError(error) && /ORA-01410/.test(String(error)),
          );
          const label = `${table}_CHAR_LABEL`;
          const lobs = `${table}_L`;
          const lobTarget = driver.qualifiedTableName(
            harness.databaseName,
            harness.schemaName,
            lobs,
          );
          await create(
            `CREATE TYPE ${q(label)} AS OBJECT (V VARCHAR2(10))`,
            `DROP TYPE ${q(label)}`,
          );
          await create(
            `CREATE TABLE ${lobTarget} (${q("ID")} NUMBER PRIMARY KEY, ${q("C")} CLOB, ${q("N")} NCLOB, ${q("V")} VARCHAR2(10), ${q("O")} ${q(label)})`,
            `DROP TABLE ${lobTarget}`,
          );
          await driver.query(
            `INSERT ALL INTO ${lobTarget} VALUES (1, TO_CLOB('x'), TO_NCLOB('x'), 'x', ${q(label)}('x')) INTO ${lobTarget} VALUES (2, EMPTY_CLOB(), EMPTY_CLOB(), NULL, NULL) INTO ${lobTarget} VALUES (3, NULL, NULL, NULL, NULL) INTO ${lobTarget} VALUES (4, TO_CLOB('y'), TO_NCLOB('y'), '  ', NULL) SELECT 1 FROM DUAL`,
          );
          const lobIds = async (
            column: string,
            operator: "eq" | "neq" | "in",
            value: string,
          ) =>
            (
              await readService.getPage(
                connectionId,
                harness.databaseName,
                harness.schemaName,
                lobs,
                1,
                50,
                [{ column, operator, value }],
                { column: "ID", direction: "asc" },
              )
            ).rows.map((row) => Number(caseInsensitiveValue(row, "id")));
          for (const column of ["C", "N"]) {
            expect(await lobIds(column, "neq", "x"), column).toEqual([2, 4]);
            expect(await lobIds(column, "eq", ""), column).toEqual([2]);
            expect(await lobIds(column, "neq", ""), column).toEqual([1, 4]);
          }
          expect(await lobIds("V", "eq", "")).toEqual([]);
          expect(await lobIds("V", "neq", "")).toEqual([1, 4]);
          expect(await lobIds("V", "eq", "  ")).toEqual([4]);
          const object = (
            await readService.getColumns(
              connectionId,
              harness.databaseName,
              harness.schemaName,
              lobs,
            )
          ).find((column) => column.name === "O");
          expect(object).toMatchObject({
            category: "json",
            filterOperators: ["like", "is_null", "is_not_null"],
          });
          await expect(lobIds("O", "eq", "x")).rejects.toThrow(
            /does not support eq/,
          );
        } else {
          await create(
            `CREATE TABLE ${target} (${q("id")} INTEGER PRIMARY KEY, ${q("un")}, ${q("tx")} TEXT, ${q("u")} UUID)`,
            `DROP TABLE ${target}`,
          );
          await driver.query(
            `INSERT INTO ${target} VALUES (1, 5, 5, '${u1}'), (2, '5', '5', '${u2}'), (3, 5.0, 5.0, NULL), (4, 'x', 'x', NULL), (5, NULL, NULL, NULL), (6, 9007199254740993, 9007199254740993, NULL)`,
          );
          expect(await operatorsOf("un")).toEqual(exact);
          expect(await operatorsOf("u")).toEqual(exact);
          expect(await ids("un", "eq", "5")).toEqual([1, 2, 3]);
          expect(await ids("un", "eq", "5.0")).toEqual([1, 3]);
          expect(await ids("un", "eq", " 5")).toEqual([]);
          expect(await ids("un", "neq", "5")).toEqual([4, 6]);
          expect(await ids("un", "in", "x, 5")).toEqual([1, 2, 3, 4]);
          expect(await ids("un", "eq", "9007199254740993")).toEqual([6]);
          expect(await ids("un", "eq", "9007199254740993.0")).toEqual([6]);
          expect(await ids("un", "eq", "9007199254740992.5")).toEqual([]);
          expect(await ids("tx", "eq", "5")).toEqual([1, 2]);
          expect(await ids("tx", "eq", "5.0")).toEqual([3]);
          expect(await ids("u", "eq", u1)).toEqual([1]);
          expect(await ids("u", "neq", u1)).toEqual([2]);
          expect(await ids("u", "eq", u1.slice(0, 8))).toEqual([]);
          await driver.query(
            `CREATE INDEX ${q(`${table}_un`)} ON ${q(table)} (${q("un")})`,
          );
          const columns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            table,
          );
          const { clause, params } = buildWhere(
            driver,
            [{ column: "un", operator: "eq", value: "5" }],
            columns,
          );
          const plan = await driver.query(
            `EXPLAIN QUERY PLAN SELECT * FROM ${target} ${clause}`,
            params,
          );
          expect(JSON.stringify(plan.rows)).toContain(`${table}_un`);
        }
        if (engineId === "sqlite") {
          await driver.query(
            `INSERT INTO ${target} (${q("id")}, ${q("un")}, ${q("tx")}) VALUES (7, '', '')`,
          );
          expect(await ids("un", "in", "x,,5,")).toEqual([1, 2, 3, 4]);
          expect(await ids("tx", "in", "x,,5,")).toEqual([1, 2, 4]);
          expect(await ids("tx", "eq", "")).toEqual([7]);
        }
      } finally {
        for (const statement of cleanup) {
          try {
            await driver.query(statement);
          } catch (error) {
            cleanupFailures.push(error);
          }
        }
      }
      if (cleanupFailures.length > 0) {
        throw new AggregateError(cleanupFailures, "Cleanup failed");
      }
    });

    it.runIf(engineId !== "sqlite")(
      "preserves exact numeric strings in table pages",
      async () => {
        const columns = await readService.getColumns(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          fixtureTableName(engineId, "exactNumericSamples"),
        );
        const idColumn = findColumnName(columns, "id");

        const page = await readService.getPage(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          fixtureTableName(engineId, "exactNumericSamples"),
          1,
          10,
          [],
          { column: idColumn, direction: "asc" },
        );

        expect(page.rows).toHaveLength(3);
        expect(String(caseInsensitiveValue(page.rows[0], "exact_amount"))).toBe(
          "123456789012.123456",
        );
        expect(String(caseInsensitiveValue(page.rows[0], "ratio"))).toBe(
          "1.2500",
        );
        expect(String(caseInsensitiveValue(page.rows[1], "exact_amount"))).toBe(
          "-45.600100",
        );
        expect(String(caseInsensitiveValue(page.rows[2], "ratio"))).toBe(
          "0.3333",
        );
      },
    );

    it("exports rows in deterministic chunks", async () => {
      const chunkSizes: number[] = [];
      let totalRows = 0;

      for await (const chunk of readService.exportAll(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "exportRows"),
        50,
      )) {
        chunkSizes.push(chunk.rows.length);
        totalRows += chunk.rows.length;
        // The Table Viewer export refuses a row field that is not a column.
        const columnNames = new Set(chunk.columns.map(({ name }) => name));
        for (const row of chunk.rows) {
          expect(
            Object.keys(row).filter((key) => !columnNames.has(key)),
          ).toEqual([]);
        }
      }

      expect(chunkSizes).toEqual([50, 50, 28]);
      expect(totalRows).toBe(128);
    });

    it("inserts, updates, and deletes rows with preview SQL", async () => {
      const probeId = 960_000 + Math.floor(Math.random() * 10_000);
      const tableName = fixtureTableName(engineId, "transactionProbe");
      const transactionProbeColumns = await readService.getColumns(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
      );
      const transactionProbeIdColumn = findColumnName(
        transactionProbeColumns,
        "id",
      );
      const transactionProbeAccountNameColumn = findColumnName(
        transactionProbeColumns,
        "account_name",
      );

      const plan = await mutationService.prepareInsertRow(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        toPhysicalRecord(transactionProbeColumns, {
          id: probeId,
          account_name: "Mutation Probe",
          balance: "55.50",
          updated_at: "2026-04-21T12:00:00.000Z",
        }),
      );

      expect(plan.previewStatements).toHaveLength(1);
      expect(plan.previewStatements[0]).toContain(
        engineId === "sqlite" ? "INSERT OR ABORT INTO" : "INSERT INTO",
      );

      await mutationService.executePreparedInsertPlan(plan);
      expect(
        await applyChangesTransactional(
          connectionManager,
          connectionId,
          harness.databaseName,
          harness.schemaName,
          tableName,
          [
            {
              primaryKeys: { [transactionProbeIdColumn]: probeId },
              changes: {
                [transactionProbeAccountNameColumn]: "Mutation Probe Updated",
              },
            },
          ],
          transactionProbeColumns,
        ),
      ).toMatchObject({ success: true });

      let rowResult = await harness.driver.query(
        `SELECT * FROM ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          tableName,
        )} WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn)} = ${probeId}`,
      );
      const row = rowsFromQuery(rowResult)[0];
      expect(String(caseInsensitiveValue(row, "account_name"))).toContain(
        "Updated",
      );

      await deleteTableRows(
        mutationService,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        [{ [transactionProbeIdColumn]: probeId }],
      );

      rowResult = await harness.driver.query(
        `SELECT * FROM ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          tableName,
        )} WHERE ${harness.driver.quoteIdentifier(transactionProbeIdColumn)} = ${probeId}`,
      );
      expect(rowsFromQuery(rowResult)).toHaveLength(0);

      const compositeLinkColumns = await readService.getColumns(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "compositeLinks"),
      );
      const compositeTenantIdColumn = findColumnName(
        compositeLinkColumns,
        "tenant_id",
      );
      const compositeExternalIdColumn = findColumnName(
        compositeLinkColumns,
        "external_id",
      );
      const compositeDescriptionColumn = findColumnName(
        compositeLinkColumns,
        "description",
      );
      const compositeCreatedAtColumn = findColumnName(
        compositeLinkColumns,
        "created_at",
      );

      await harness.driver.query(
        `INSERT INTO ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          fixtureTableName(engineId, "compositeLinks"),
        )} (${harness.driver.quoteIdentifier(compositeTenantIdColumn)}, ${harness.driver.quoteIdentifier(compositeExternalIdColumn)}, ${harness.driver.quoteIdentifier(compositeDescriptionColumn)}, ${harness.driver.quoteIdentifier(compositeCreatedAtColumn)}) VALUES (99, 999, 'Composite Probe', ${engineId === "oracle" ? "TO_TIMESTAMP('2026-04-21 12:00:00.000', 'YYYY-MM-DD HH24:MI:SS.FF3')" : engineId === "mssql" ? "CAST('2026-04-21 12:00:00.000' AS DATETIME2(3))" : engineId === "postgres" ? "TIMESTAMPTZ '2026-04-21T12:00:00.000Z'" : "'2026-04-21 12:00:00.000'"})`,
      );
      await deleteTableRows(
        mutationService,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        fixtureTableName(engineId, "compositeLinks"),
        [
          {
            [compositeTenantIdColumn]: 99,
            [compositeExternalIdColumn]: 999,
          },
        ],
      );

      const compositeResult = await harness.driver.query(
        `SELECT * FROM ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          fixtureTableName(engineId, "compositeLinks"),
        )} WHERE ${harness.driver.quoteIdentifier(compositeTenantIdColumn)} = 99 AND ${harness.driver.quoteIdentifier(compositeExternalIdColumn)} = 999`,
      );
      expect(rowsFromQuery(compositeResult)).toHaveLength(0);
    });

    it("rejects unverifiable inserts and fails when delete cannot be verified", async () => {
      const probeId = 970_000 + Math.floor(Math.random() * 10_000);
      const tableName = fixtureTableName(engineId, "transactionProbe");
      const columns = await readService.getColumns(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
      );
      const idColumn = findColumnName(columns, "id");

      const unverifiableDriver = overridableDriver(harness.driver);
      unverifiableDriver.query = async (sql, params) => {
        if (/^\s*insert\b/i.test(sql) || /^\s*delete\b/i.test(sql)) {
          return {
            columns: [],
            rows: [],
            rowCount: 1,
            executionTimeMs: 0,
            affectedRows: 1,
          };
        }

        return harness.driver.query(sql, params);
      };
      unverifiableDriver.runTransaction = async (
        operations,
        context,
        scope,
      ) => {
        if (
          operations.every((operation) => /^\s*delete\b/i.test(operation.sql))
        ) {
          return;
        }
        await harness.driver.runTransaction(operations, context, {
          ...scope,
          verifications: scope?.verifications?.map((verification) => ({
            ...verification,
            sql: `SELECT * FROM ${harness.driver.qualifiedTableName(harness.databaseName, harness.schemaName, tableName)} WHERE 1 = 0`,
            params: [],
          })),
        });
      };

      const strictMutationService = new TableMutationService(
        createManagerLike(connectionId, unverifiableDriver, harness.connection),
        readService,
      );

      const plan = await strictMutationService.prepareInsertRow(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        toPhysicalRecord(columns, {
          id: probeId,
          account_name: "Verification Probe",
          balance: "12.34",
          updated_at: "2026-04-21T12:00:00.000Z",
        }),
      );

      await expect(
        strictMutationService.executePreparedInsertPlan(plan),
      ).rejects.toThrow(/INSERT verification failed/i);

      await insertTableRow(
        mutationService,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        toPhysicalRecord(columns, {
          id: probeId,
          account_name: "Verification Probe",
          balance: "12.34",
          updated_at: "2026-04-21T12:00:00.000Z",
        }),
      );

      await expect(
        deleteTableRows(
          strictMutationService,
          connectionId,
          harness.databaseName,
          harness.schemaName,
          tableName,
          [{ [idColumn]: probeId }],
        ),
      ).rejects.toThrow(/delete verification failed/i);

      await deleteTableRows(
        mutationService,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        [{ [idColumn]: probeId }],
      );
    });

    it("prepares previews, rolls back failed transactions, reports skipped rows, and rolls back verification failures", async () => {
      const tableName = fixtureTableName(engineId, "transactionProbe");
      const columns = await readService.getColumns(
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
      );
      const idColumn = columns.find((column) => column.isPrimaryKey);
      const accountNameColumn = columns.find(
        (column) => column.name.toLowerCase() === "account_name",
      );
      const balanceColumn = columns.find(
        (column) => column.name.toLowerCase() === "balance",
      );
      const updatedAtColumn = columns.find(
        (column) => column.name.toLowerCase() === "updated_at",
      );

      if (
        !idColumn ||
        !accountNameColumn ||
        !balanceColumn ||
        !updatedAtColumn
      ) {
        throw new Error("Expected transaction probe columns.");
      }

      const previewPlan = prepareApplyChangesPlan(
        connectionManager,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        [
          {
            primaryKeys: { [idColumn.name]: 1 },
            changes: { [accountNameColumn.name]: "Preview Only" },
          },
        ],
        columns,
      );

      expect(previewPlan.executable).toBe(true);
      if (!previewPlan.executable) {
        throw new Error("Expected executable preview plan.");
      }
      expect(previewPlan.plan.previewStatements[0]).toContain("UPDATE");

      const skippedPlan = prepareApplyChangesPlan(
        connectionManager,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        [
          {
            primaryKeys: { [idColumn.name]: 1 },
            changes: {},
          },
        ],
        columns,
      );

      expect(skippedPlan.executable).toBe(false);
      if (skippedPlan.executable) {
        throw new Error("Expected skipped-only plan.");
      }
      expect(skippedPlan.result.rowOutcomes?.[0]?.status).toBe("skipped");

      const rollbackResult = await applyChangesTransactional(
        connectionManager,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        [
          {
            primaryKeys: { [idColumn.name]: 1 },
            changes: { [accountNameColumn.name]: "Should Roll Back" },
          },
          {
            primaryKeys: { [idColumn.name]: 999999 },
            changes: { [accountNameColumn.name]: "Missing" },
          },
        ],
        columns,
      );

      expect(rollbackResult.success).toBe(false);
      const rollbackCheck = await harness.driver.query(
        `SELECT ${harness.driver.quoteIdentifier(accountNameColumn.name)} AS account_name FROM ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          tableName,
        )} WHERE ${harness.driver.quoteIdentifier(idColumn.name)} = 1`,
      );
      expect(
        String(
          caseInsensitiveValue(rowsFromQuery(rollbackCheck)[0], "account_name"),
        ),
      ).not.toContain("Should Roll Back");

      const warningId = 970_000 + Math.floor(Math.random() * 10_000);
      await harness.driver.query(
        `INSERT INTO ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          tableName,
        )} (${harness.driver.quoteIdentifier(idColumn.name)}, ${harness.driver.quoteIdentifier(accountNameColumn.name)}, ${harness.driver.quoteIdentifier(balanceColumn.name)}, ${harness.driver.quoteIdentifier(updatedAtColumn.name)}) VALUES (${warningId}, 'Verification Probe', 10.00, ${engineId === "oracle" ? "TO_TIMESTAMP('2026-04-21 13:00:00.000', 'YYYY-MM-DD HH24:MI:SS.FF3')" : engineId === "mssql" ? "CAST('2026-04-21 13:00:00.000' AS DATETIME2(3))" : engineId === "postgres" ? "TIMESTAMPTZ '2026-04-21T13:00:00.000Z'" : "'2026-04-21 13:00:00.000'"})`,
      );

      const mismatchManager = createManagerLike(connectionId, harness.driver);
      const mismatchPlan = prepareApplyChangesPlan(
        mismatchManager,
        connectionId,
        harness.databaseName,
        harness.schemaName,
        tableName,
        [
          {
            primaryKeys: { [idColumn.name]: warningId },
            changes: { [balanceColumn.name]: "20.00" },
          },
        ],
        columns,
      );
      if (!mismatchPlan.executable) throw new Error("Expected an apply plan");
      const mismatchParams = mismatchPlan.plan.operations[0].params;
      if (!mismatchParams) throw new Error("Expected bound UPDATE values");
      mismatchParams[0] = "21.00";
      const warningResult = await executePreparedApplyPlan(
        mismatchManager,
        mismatchPlan.plan,
      );
      expect(warningResult.success).toBe(false);
      expect(warningResult.warning).toBeUndefined();
      expect(warningResult.rowOutcomes?.[0]?.status).toBe(
        "verification_failed",
      );
      const verificationRollback = await harness.driver.query(
        `SELECT ${harness.driver.quoteIdentifier(balanceColumn.name)} AS balance FROM ${harness.driver.qualifiedTableName(harness.databaseName, harness.schemaName, tableName)} WHERE ${harness.driver.quoteIdentifier(idColumn.name)} = ${warningId}`,
      );
      expect(
        Number(
          caseInsensitiveValue(
            rowsFromQuery(verificationRollback)[0],
            "balance",
          ),
        ),
      ).toBe(10);

      await harness.driver.query(
        `DELETE FROM ${harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          tableName,
        )} WHERE ${harness.driver.quoteIdentifier(idColumn.name)} = ${warningId}`,
      );
    });

    it("throws a disconnected-state error when no live driver is available", async () => {
      const disconnectedService = new TableReadService(
        createManagerLike(connectionId, undefined),
      );

      await expect(
        disconnectedService.getPage(
          connectionId,
          harness.databaseName,
          harness.schemaName,
          fixtureTableName(engineId, "fixtureRows"),
          1,
          5,
          [],
        ),
      ).rejects.toThrow(/Not connected/);
    });

    it.runIf(engineId === "mssql")(
      "captures and verifies a string primary key with a nondefault collation",
      async () => {
        const probeTableName = `collation_identity_probe_${Date.now()}_${Math.floor(Math.random() * 10_000)}`;
        const qualifiedProbeTableName = harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          probeTableName,
        );
        const collation = "Latin1_General_100_CS_AS";

        await harness.driver.query(
          `CREATE TABLE ${qualifiedProbeTableName} ([id] VARCHAR(64) COLLATE ${collation} NOT NULL PRIMARY KEY, [verification_value] VARCHAR(64) NOT NULL)`,
        );

        try {
          const columns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
          );
          const idColumn = findColumnName(columns, "id");
          const verificationColumn = findColumnName(
            columns,
            "verification_value",
          );
          const plan = await mutationService.prepareInsertRow(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
            {
              [idColumn]: "CaseSensitive-Å",
              [verificationColumn]: "verified",
            },
          );

          expect(plan.operation.sql).toContain(`COLLATE ${collation}`);
          expect(plan.operation.sql).not.toContain(`COLLATE [${collation}]`);
          await mutationService.executePreparedInsertPlan(plan);
        } finally {
          await harness.driver.query(`DROP TABLE ${qualifiedProbeTableName}`);
        }
      },
    );

    async function openSession() {
      const driver = createDriver(
        engineId,
        harness.connection,
        steadyLiveTimeouts,
      );
      onTestFinished(() => driver.disconnect());
      await driver.connect();
      const manager = createManagerLike(
        connectionId,
        driver,
        harness.connection,
      );
      return { driver, manager, reader: new TableReadService(manager) };
    }

    it.runIf(engineId === "postgres")(
      "exports every row of a view without a key when the sort column has ties",
      async () => {
        const { driver, reader } = await openSession();
        const view = `qa_export_view_${Date.now()}`;
        const target = driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          view,
        );
        await driver.query(
          `CREATE VIEW ${target} AS SELECT i AS id, i % 3 AS grp FROM generate_series(1, 2100) AS i`,
        );
        try {
          const ids: unknown[] = [];
          for await (const chunk of reader.exportAll(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            view,
            500,
            { column: "grp", direction: "asc" },
          )) {
            ids.push(...chunk.rows.map((row) => row.id));
          }
          expect(ids).toHaveLength(2100);
          expect(new Set(ids).size).toBe(2100);
        } finally {
          await driver.query(`DROP VIEW ${target}`);
        }
      },
    );

    it.runIf(engineId === "postgres")(
      "reads a sorted page of a view without a key without sorting whole rows",
      async () => {
        const { driver: admin } = await openSession();
        const suffix = `${Date.now()}_${process.pid}`;
        const name = (base: string) =>
          admin.qualifiedTableName(
            harness.databaseName,
            harness.schemaName,
            `${base}_${suffix}`,
          );
        const [table, view] = [name("qa_wide"), name("qa_wide_view")];
        const role = `qa_view_reader_${suffix}`;
        const schema = admin.quoteIdentifier(harness.schemaName);
        await admin.query(
          `CREATE TABLE ${table} (id int, grp int, payload text);
           INSERT INTO ${table} SELECT i, i / 1000, repeat('a', 4096) FROM generate_series(1, 2100) AS i;
           CREATE INDEX ON ${table} (grp);
           CREATE VIEW ${view} AS SELECT * FROM ${table};
           CREATE ROLE ${role} LOGIN PASSWORD 'qa_view_reader';
           ALTER ROLE ${role} SET work_mem = '64kB';
           ALTER ROLE ${role} SET temp_file_limit = 0;
           GRANT USAGE ON SCHEMA ${schema} TO ${role};
           GRANT SELECT ON ${view} TO ${role}`,
        );
        // The role cannot write temp files, so a sort over whole row values fails.
        const driver = createDriver(
          "postgres",
          {
            ...harness.connection,
            id: role,
            username: role,
            password: "qa_view_reader",
          },
          steadyLiveTimeouts,
        );
        try {
          await driver.connect();
          const page = await new TableReadService(
            createManagerLike(role, driver),
          ).getPage(
            role,
            harness.databaseName,
            harness.schemaName,
            `qa_wide_view_${suffix}`,
            1,
            100,
            [],
            { column: "grp", direction: "asc" },
          );
          expect(page.rows).toHaveLength(100);
          expect(page.rows.every((row) => row.grp === 0)).toBe(true);
        } finally {
          try {
            await driver.disconnect();
          } finally {
            await admin.query(
              `DROP VIEW ${view}; DROP TABLE ${table}; REVOKE USAGE ON SCHEMA ${schema} FROM ${role}; DROP ROLE ${role}`,
            );
          }
        }
      },
    );

    it.runIf(engineId === "mysql" || engineId === "mssql")(
      "rejects a prepared UPDATE when a case-insensitive text key now names a reinserted row",
      async () => {
        const table = `qa_ci_key_${Date.now()}_${Math.floor(Math.random() * 10_000)}`;
        const { driver, manager, reader } = await openSession();
        const database = harness.databaseName;
        const schema = harness.schemaName;
        const target = driver.qualifiedTableName(database, schema, table);
        const collation =
          engineId === "mysql" ? "utf8mb4_0900_ai_ci" : "Latin1_General_CI_AS";
        const id = driver.quoteIdentifier("id");
        const owner = driver.quoteIdentifier("owner");
        const label = driver.quoteIdentifier("label");
        await driver.query(
          `CREATE TABLE ${target} (${id} VARCHAR(10) COLLATE ${collation} NOT NULL PRIMARY KEY, ${owner} INT NOT NULL, ${label} VARCHAR(20) NOT NULL)`,
        );
        try {
          await driver.query(`INSERT INTO ${target} VALUES ('A', 1, 'Draft')`);
          const readPage = () =>
            reader.getPage(connectionId, database, schema, table, 1, 10, []);
          const page = await readPage();
          const prepare = (row: Record<string, unknown>) => {
            const prepared = prepareApplyChangesPlan(
              manager,
              connectionId,
              database,
              schema,
              table,
              [
                {
                  primaryKeys: { id: row.id },
                  changes: { label: "submitted" },
                  originalValues: { label: row.label },
                },
              ],
              page.columns,
            );
            if (!prepared.executable) throw new Error("Expected UPDATE plan");
            return prepared.plan;
          };
          const stale = prepare(page.rows[0]);
          await driver.query(`DELETE FROM ${target}`);
          await driver.query(`INSERT INTO ${target} VALUES ('a', 2, 'Draft')`);
          const stored = async () =>
            rowsFromQuery(
              await driver.query(
                `SELECT ${id} AS id, ${owner} AS owner, ${label} AS label FROM ${target}`,
              ),
            );

          expect(await executePreparedApplyPlan(manager, stale)).toMatchObject({
            success: false,
          });
          expect(await stored()).toEqual([
            { id: "a", owner: 2, label: "Draft" },
          ]);

          const current = await readPage();
          expect(
            await executePreparedApplyPlan(manager, prepare(current.rows[0])),
          ).toMatchObject({ success: true });
          expect(await stored()).toEqual([
            { id: "a", owner: 2, label: "submitted" },
          ]);
        } finally {
          await driver.query(`DROP TABLE ${target}`);
        }
      },
    );

    it.runIf(engineId === "mssql")(
      "previews an UPDATE of a Cyrillic varchar key exactly as it executes in a code page 1252 database",
      async () => {
        const table = `qa_cyrillic_key_${Date.now()}_${Math.floor(Math.random() * 10_000)}`;
        const { driver, manager, reader } = await openSession();
        const database = harness.databaseName;
        const schema = harness.schemaName;
        const target = driver.qualifiedTableName(database, schema, table);
        const cyrillic = "VARCHAR(20) COLLATE Cyrillic_General_CI_AS NOT NULL";
        await driver.query(
          `CREATE TABLE ${target} ([id] ${cyrillic} PRIMARY KEY, [label] ${cyrillic})`,
        );
        try {
          const [{ codePage }] = rowsFromQuery(
            await driver.query(
              `SELECT COLLATIONPROPERTY(CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation')), 'CodePage') AS codePage`,
            ),
          );
          expect(codePage).toBe(1252);
          const reset = () =>
            driver.query(
              `DELETE FROM ${target}; INSERT INTO ${target} VALUES (N'Ж', N'Черновик')`,
            );
          await reset();
          const page = await reader.getPage(
            connectionId,
            database,
            schema,
            table,
            1,
            10,
            [],
          );
          const prepared = prepareApplyChangesPlan(
            manager,
            connectionId,
            database,
            schema,
            table,
            [
              {
                primaryKeys: { id: page.rows[0].id },
                changes: { label: "Готово" },
                originalValues: { label: page.rows[0].label },
              },
            ],
            page.columns,
          );
          if (!prepared.executable) throw new Error("Expected UPDATE plan");
          const stored = async () =>
            rowsFromQuery(
              await driver.query(`SELECT [id], [label] FROM ${target}`),
            );

          await driver.query(prepared.plan.previewStatements[0]);
          expect(await stored()).toEqual([{ id: "Ж", label: "Готово" }]);

          await reset();
          expect(
            await executePreparedApplyPlan(manager, prepared.plan),
          ).toMatchObject({ success: true });
          expect(await stored()).toEqual([{ id: "Ж", label: "Готово" }]);
        } finally {
          await driver.query(`DROP TABLE ${target}`);
        }
      },
    );

    it.runIf(engineId === "mssql")(
      "filters exact numeric and temporal MSSQL values through table service",
      async () => {
        const probeTableName = `filter_probe_${Date.now()}_${Math.floor(Math.random() * 10_000)}`;
        const qualifiedProbeTableName = harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          probeTableName,
        );

        await harness.driver.query(
          `CREATE TABLE ${qualifiedProbeTableName} ([id] INT NOT NULL PRIMARY KEY, [exact_amount] DECIMAL(16,6) NOT NULL, [event_time] TIME(7) NOT NULL, [event_at] DATETIME2(7) NOT NULL, [event_offset] DATETIMEOFFSET(7) NOT NULL)`,
        );

        try {
          await harness.driver.query(
            `INSERT INTO ${qualifiedProbeTableName} ([id], [exact_amount], [event_time], [event_at], [event_offset]) VALUES (1, CAST('9999999999.123455' AS DECIMAL(16,6)), CAST('14:30:00.1234567' AS TIME(7)), CAST('2024-06-15 14:30:00.1234567' AS DATETIME2(7)), CAST('2024-06-15 11:30:00.1234567 +00:00' AS DATETIMEOFFSET(7)))`,
          );

          const columns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
          );
          const exactAmountColumn = findColumnName(columns, "exact_amount");
          const eventTimeColumn = findColumnName(columns, "event_time");
          const eventAtColumn = findColumnName(columns, "event_at");
          const eventOffsetColumn = findColumnName(columns, "event_offset");

          const exactNumericPage = await readService.getPage(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
            1,
            10,
            [
              {
                column: exactAmountColumn,
                operator: "eq",
                value: "9999999999.123455",
              },
            ],
          );
          const timePage = await readService.getPage(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
            1,
            10,
            [
              {
                column: eventTimeColumn,
                operator: "eq",
                value: "14:30:00.123",
              },
            ],
          );
          const datetime2Page = await readService.getPage(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
            1,
            10,
            [
              {
                column: eventAtColumn,
                operator: "eq",
                value: "2024-06-15 14:30:00.123",
              },
            ],
          );
          const datetimeOffsetPage = await readService.getPage(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            probeTableName,
            1,
            10,
            [
              {
                column: eventOffsetColumn,
                operator: "eq",
                value: "2024-06-15 11:30:00.123 +00:00",
              },
            ],
          );

          expect(exactNumericPage.rows).toHaveLength(1);
          expect(timePage.rows).toHaveLength(1);
          expect(datetime2Page.rows).toHaveLength(1);
          expect(datetimeOffsetPage.rows).toHaveLength(1);
        } finally {
          await harness.driver.query(`DROP TABLE ${qualifiedProbeTableName}`);
        }
      },
    );

    it.runIf(engineId === "postgres")(
      "executes generated preview SQL for array and bytea literals",
      async () => {
        const previewTableName = `preview_literal_probe_${Date.now()}_${Math.floor(Math.random() * 10_000)}`;
        const qualifiedPreviewTableName = harness.driver.qualifiedTableName(
          harness.databaseName,
          harness.schemaName,
          previewTableName,
        );

        await harness.driver.query(
          `CREATE TABLE ${qualifiedPreviewTableName} ("id" INTEGER PRIMARY KEY, "tags" TEXT[], "payload" BYTEA)`,
        );

        try {
          await harness.driver.query(
            `INSERT INTO ${qualifiedPreviewTableName} ("id", "tags", "payload") VALUES (1, ARRAY['seed'], '\\x01'::bytea)`,
          );

          const previewColumns = await readService.getColumns(
            connectionId,
            harness.databaseName,
            harness.schemaName,
            previewTableName,
          );
          const idColumn = findColumnName(previewColumns, "id");
          const tagsColumn = findColumnName(previewColumns, "tags");
          const payloadColumn = findColumnName(previewColumns, "payload");

          const previewPlan = prepareApplyChangesPlan(
            connectionManager,
            connectionId,
            harness.databaseName,
            harness.schemaName,
            previewTableName,
            [
              {
                primaryKeys: { [idColumn]: 1 },
                changes: {
                  [tagsColumn]: ["alpha", "beta's", null],
                  [payloadColumn]: Buffer.from([0x00, 0xff, 0x10]),
                },
              },
            ],
            previewColumns,
          );

          expect(previewPlan.executable).toBe(true);
          if (!previewPlan.executable) {
            throw new Error("Expected executable preview plan.");
          }

          expect(previewPlan.plan.previewStatements).toHaveLength(1);
          const [previewStatement] = previewPlan.plan.previewStatements;
          expect(previewStatement).toContain("ARRAY[");
          expect(previewStatement).toContain("::bytea");

          await harness.driver.query(previewStatement);

          const verification = await harness.driver.query(
            `SELECT "tags"[1] AS tag1, "tags"[2] AS tag2, "tags"[3] IS NULL AS tag3_is_null, encode("payload", 'hex') AS payload_hex FROM ${qualifiedPreviewTableName} WHERE "id" = 1`,
          );
          const row = rowsFromQuery(verification)[0];
          expect(caseInsensitiveValue(row, "tag1")).toBe("alpha");
          expect(caseInsensitiveValue(row, "tag2")).toBe("beta's");
          expect(caseInsensitiveValue(row, "tag3_is_null")).toBe(true);
          expect(caseInsensitiveValue(row, "payload_hex")).toBe("00ff10");
        } finally {
          await harness.driver.query(
            `DROP TABLE IF EXISTS ${qualifiedPreviewTableName}`,
          );
        }
      },
    );
  });
}
