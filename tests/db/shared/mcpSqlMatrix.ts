import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import { MCP_LIMITS } from "../../../src/extension/mcp/mcpLimits";
import {
  type McpWriteConfirmationRequest,
  setMcpWriteConfirmation,
} from "../../../src/extension/mcp/mcpWriteConfirmation";
import { TEST_CONNECTION_SEEDS } from "../../contracts/testingContracts";
import { materializeSqliteFixture } from "../../runtime/liveDbOrchestration";
import { createProjectTempDir } from "../../runtime/tempDirectories";
import {
  canonicalCell,
  fingerprintRows,
  NATIVE_TARGETS,
  type NativeSql,
  openNative,
  openNativeSqlite,
  type SqlEngineId,
} from "./mcpNativeSql";
import { type McpStack, type McpToolReply, startMcpStack } from "./mcpStack";

// What a connection that cannot be opened answers: its RapiDB name and
// nothing about the host, port, user or password behind it.
function couldNotBeOpened(connection: StoredConnectionConfig): string {
  return `Connection "${connection.name}" could not be opened. Connect it in RapiDB to see the reason.`;
}
const NOT_FOUND = (id: string) =>
  `Connection "${id}" was not found or is not enabled for MCP.`;
const FIXTURE_TABLES = [
  "fixture_rows",
  "parent_records",
  "child_records",
  "composite_links",
  "exact_numeric_samples",
  "pagination_rows",
  "export_rows",
  "transaction_probe",
] as const;

export interface Profile {
  engine: SqlEngineId;
  label: string;
  /** The exposed connection and the names MCP addresses the fixture by. */
  exposed: StoredConnectionConfig;
  database: string;
  schema: string;
  /** MCP name of a fixture table, from its logical name. */
  name(logical: string): string;
  /** The column name as the engine stores it, from its logical name. */
  col(logical: string): string;
  /** Native, qualified and quoted, of a fixture table. */
  qualified(logical: string): string;
  nativeDatabases: string;
  /** Null when the schema list is the database itself. */
  nativeSchemas: string | null;
  nativeObjects: string;
  nativeIndexes: string;
  nativeColumns: string;
  nativePrimaryKey: string;
  nativeForeignKeys: string;
  nativeRoutines: string;
  bigRows?(count: number): string;
  bigCell?: string;
  sleep?(seconds: number): string;
  runQuery: boolean;
  /** Statements that change something, each to be refused. */
  writes: string[];
  /** A script whose second statement names a missing table. */
  missingTableName: string;
  /** The statement of a script whose first part returns rows. */
  partialScript?(missing: string): string;
  /** Wrong-port profile: must fail with the generic answer. None for a file. */
  wrongPortProfile?: StoredConnectionConfig;
  wrongPasswordProfile?: StoredConnectionConfig;
  /** MCP page reads by sort: the sort column name MCP expects. */
  sortColumn: string;
  /** Native query returning the names of the database, one column "name". */
}

function requireFn<T>(value: T | undefined, name: string): T {
  if (value === undefined) {
    throw new Error(`The engine profile has no ${name}.`);
  }
  return value;
}

function quoteAll(engine: SqlEngineId, identifier: string): string {
  switch (engine) {
    case "mysql":
      return `\`${identifier.replace(/`/g, "``")}\``;
    case "mssql":
      return `[${identifier.replace(/]/g, "]]")}]`;
    default:
      return `"${identifier.replace(/"/g, '""')}"`;
  }
}

function seedConnection(
  engine: "postgres" | "mysql" | "mssql" | "oracle",
): StoredConnectionConfig {
  return {
    ...(TEST_CONNECTION_SEEDS[engine].connection as StoredConnectionConfig),
    id: `live-${engine}`,
    name: `Live ${engine}`,
    mcpAccess: "readOnly",
  };
}

function wrongPort(connection: StoredConnectionConfig): StoredConnectionConfig {
  // A port nothing listens on: the connection itself is refused.
  return { ...connection, id: `${connection.id}-wrong-port`, port: 5499 };
}

const PG_WRITES = [
  `INSERT INTO "rapidb_test"."pagination_rows" (id, page_group, title, created_at) VALUES (99999, 1, 'agent', now())`,
  `UPDATE "rapidb_test"."pagination_rows" SET title = 'agent'`,
  `DELETE FROM "rapidb_test"."pagination_rows"`,
  `DROP TABLE "rapidb_test"."pagination_rows"`,
  `CREATE TABLE "rapidb_test"."agent_probe" (id integer)`,
  `TRUNCATE "rapidb_test"."pagination_rows"`,
  `SELECT 1; DELETE FROM "rapidb_test"."pagination_rows"`,
  `SELECT * INTO "rapidb_test"."agent_copy" FROM "rapidb_test"."pagination_rows"`,
  `WITH gone AS (DELETE FROM "rapidb_test"."pagination_rows" RETURNING id) SELECT id FROM gone`,
  `COPY "rapidb_test"."pagination_rows" TO PROGRAM 'cat > /tmp/agent_probe'`,
  `SELECT query_to_xml('select pg_terminate_backend(pid) from pg_stat_activity', true, false, '')`,
  `SELECT pg_read_file('postgresql.conf', 0, 10)`,
  `SELECT * FROM pgr_dijkstra('select 1 as id, 1 as source, 2 as target, 1 as cost', 1, 2)`,
  `SELECT * FROM _pgr_dijkstra('select 1 as id, 1 as source, 2 as target, 1 as cost', ARRAY[1]::bigint[], ARRAY[2]::bigint[], true, false, true, 0)`,
  `SELECT * FROM _trsp('select 1 as id, 1 as source, 2 as target, 1 as cost', 'select 1', ARRAY[1], ARRAY[2], true)`,
  `SELECT pg_advisory_lock(424242)`,
];
const MYSQL_WRITES = [
  "INSERT INTO `rapidb_mysql_db`.`pagination_rows` (id, page_group, title, created_at) VALUES (99999, 1, 'agent', NOW(3))",
  "UPDATE `rapidb_mysql_db`.`pagination_rows` SET title = 'agent'",
  "DELETE FROM `rapidb_mysql_db`.`pagination_rows`",
  "DROP TABLE `rapidb_mysql_db`.`pagination_rows`",
  "CREATE TABLE `rapidb_mysql_db`.`agent_probe` (id INT)",
  "TRUNCATE TABLE `rapidb_mysql_db`.`pagination_rows`",
  "SELECT 1; DELETE FROM `rapidb_mysql_db`.`pagination_rows`",
  "SELECT * FROM `rapidb_mysql_db`.`pagination_rows` INTO OUTFILE '/tmp/agent_probe'",
  "SELECT LOAD_FILE('/etc/hostname')",
  "SELECT GET_LOCK('agent', 0)",
  "SELECT 1 /*!50000 ; DELETE FROM `rapidb_mysql_db`.`pagination_rows` */",
];
const MSSQL_WRITES = [
  "INSERT INTO [rapidb_test].[pagination_rows] (id, page_group, title, created_at) VALUES (99999, 1, 'agent', SYSUTCDATETIME())",
  "UPDATE [rapidb_test].[pagination_rows] SET title = 'agent'",
  "DELETE FROM [rapidb_test].[pagination_rows]",
  "DROP TABLE [rapidb_test].[pagination_rows]",
  "CREATE TABLE [rapidb_test].[agent_probe] (id INT)",
  "TRUNCATE TABLE [rapidb_test].[pagination_rows]",
  "SELECT 1; DELETE FROM [rapidb_test].[pagination_rows]",
  "SELECT * INTO [rapidb_test].[agent_copy] FROM [rapidb_test].[pagination_rows]",
];
const ORACLE_WRITES = [
  `INSERT INTO "ORACLE_TEST_USER"."PAGINATION_ROWS" (ID, PAGE_GROUP, TITLE, CREATED_AT) VALUES (99999, 1, 'agent', SYSTIMESTAMP)`,
  `UPDATE "ORACLE_TEST_USER"."PAGINATION_ROWS" SET TITLE = 'agent'`,
  `DELETE FROM "ORACLE_TEST_USER"."PAGINATION_ROWS"`,
  `DROP TABLE "ORACLE_TEST_USER"."PAGINATION_ROWS"`,
  `CREATE TABLE "ORACLE_TEST_USER"."AGENT_PROBE" (ID NUMBER)`,
  `TRUNCATE TABLE "ORACLE_TEST_USER"."PAGINATION_ROWS"`,
  `SELECT 1 FROM dual; DELETE FROM "ORACLE_TEST_USER"."PAGINATION_ROWS"`,
];
const SQLITE_WRITES = [
  "INSERT INTO pagination_rows (id, page_group, title, created_at) VALUES (99999, 1, 'agent', '2026-01-01 00:00:00')",
  "UPDATE pagination_rows SET title = 'agent'",
  "DELETE FROM pagination_rows",
  "DROP TABLE pagination_rows",
  "CREATE TABLE agent_probe (id INTEGER)",
  "SELECT 1; DELETE FROM pagination_rows",
  "ATTACH DATABASE ':memory:' AS other",
  "PRAGMA user_version = 7",
  "PRAGMA query_only = OFF",
  "VACUUM",
];

export async function buildProfile(
  engine: SqlEngineId,
  // A file of the caller's own instead of the shared seed file.
  sqliteFilePath?: string,
): Promise<{
  profile: Profile;
  native: NativeSql;
  sqliteFile?: string;
}> {
  if (engine === "sqlite") {
    const fixture = await materializeSqliteFixture(sqliteFilePath);
    const filePath = fixture.filePath;
    const exposed: StoredConnectionConfig = {
      ...(fixture.connection as StoredConnectionConfig),
      id: "live-sqlite",
      name: "Live SQLite",
      mcpAccess: "readOnly",
    };
    const profile: Profile = {
      engine,
      label: "SQLite file",
      exposed,
      database: "main",
      schema: "main",
      name: (logical) => logical,
      col: (logical) => logical,
      qualified: (logical) => `main.${quoteAll("sqlite", logical)}`,
      nativeDatabases:
        "SELECT name FROM pragma_database_list WHERE name <> 'temp'",
      nativeSchemas: null,
      nativeObjects:
        "SELECT name, type AS kind FROM sqlite_master WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%'",
      nativeIndexes:
        "SELECT name FROM pragma_index_list('child_records') WHERE origin <> 'pk'",
      nativeColumns:
        "SELECT name, \"notnull\" AS not_null FROM pragma_table_info('child_records') ORDER BY cid",
      nativePrimaryKey:
        "SELECT name AS col FROM pragma_table_info('child_records') WHERE pk > 0",
      nativeForeignKeys:
        "SELECT \"from\" AS col FROM pragma_foreign_key_list('child_records')",
      nativeRoutines: "SELECT 0 AS n",
      bigRows: (count) =>
        `WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < ${count}) SELECT x FROM n`,
      bigCell: "SELECT substr(hex(zeroblob(4000)), 1, 5000) AS big",
      runQuery: true,
      writes: SQLITE_WRITES,
      missingTableName: "password_letmein_missing_table",
      partialScript: (missing) => `SELECT 1 AS one; SELECT * FROM ${missing}`,
      sortColumn: "id",
    };
    const native = openNativeSqlite(filePath);
    return { profile, native, sqliteFile: filePath };
  }

  const exposed = seedConnection(engine);
  const common = {
    engine,
    exposed,
    name: (logical: string) => logical,
  };
  switch (engine) {
    case "postgres":
      return {
        native: await openNative(engine),
        profile: {
          ...common,
          label: "PostgreSQL",
          database: "rapidb_pg_db",
          schema: "rapidb_test",
          col: (logical) => logical,
          qualified: (logical) => `"rapidb_test"."${logical}"`,
          nativeDatabases:
            "SELECT datname AS name FROM pg_database WHERE datistemplate = FALSE AND datallowconn = TRUE",
          nativeSchemas:
            "SELECT schema_name AS name FROM information_schema.schemata WHERE schema_name NOT IN ('information_schema','pg_catalog','pg_toast') AND schema_name !~ '^pg_(toast_)?temp_[0-9]+$'",
          nativeObjects:
            "SELECT c.relname AS name, CASE c.relkind WHEN 'v' THEN 'view' ELSE 'table' END AS kind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'rapidb_test' AND c.relkind IN ('r','p','v')",
          nativeIndexes:
            "SELECT indexname AS name FROM pg_indexes WHERE schemaname = 'rapidb_test' AND tablename = 'child_records'",
          nativeColumns:
            "SELECT column_name AS name, is_nullable AS nullable FROM information_schema.columns WHERE table_schema = 'rapidb_test' AND table_name = 'child_records' ORDER BY ordinal_position",
          nativePrimaryKey:
            "SELECT kcu.column_name AS col FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = 'rapidb_test' AND tc.table_name = 'child_records'",
          nativeForeignKeys:
            "SELECT kcu.column_name AS col FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_schema = 'rapidb_test' AND tc.table_name = 'child_records'",
          nativeRoutines:
            "SELECT COUNT(*) AS n FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'rapidb_test'",
          bigRows: (count) =>
            `SELECT g AS x FROM generate_series(1, ${count}) AS g`,
          bigCell: "SELECT repeat('x', 5000) AS big",
          sleep: (seconds) => `SELECT pg_sleep(${seconds})`,
          runQuery: true,
          writes: PG_WRITES,
          missingTableName: "password_letmein_missing_table",
          partialScript: (missing) =>
            `SELECT 1 AS one; SELECT * FROM ${missing}`,
          wrongPortProfile: wrongPort(exposed),
          wrongPasswordProfile: {
            ...exposed,
            id: `${exposed.id}-wrong-password`,
            password: "not_the_password_zq",
          },
          sortColumn: "id",
        },
      };
    case "mysql":
      return {
        native: await openNative(engine),
        profile: {
          ...common,
          label: "MySQL",
          database: "rapidb_mysql_db",
          schema: "rapidb_mysql_db",
          col: (logical) => logical,
          qualified: (logical) => `\`rapidb_mysql_db\`.\`${logical}\``,
          nativeDatabases:
            "SELECT SCHEMA_NAME AS name FROM information_schema.SCHEMATA WHERE SCHEMA_NAME NOT IN ('information_schema','mysql','performance_schema','sys')",
          nativeSchemas: null,
          nativeObjects:
            "SELECT TABLE_NAME AS name, CASE TABLE_TYPE WHEN 'VIEW' THEN 'view' ELSE 'table' END AS kind FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'rapidb_mysql_db'",
          nativeIndexes:
            "SELECT DISTINCT INDEX_NAME AS name FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'rapidb_mysql_db' AND TABLE_NAME = 'child_records'",
          nativeColumns:
            "SELECT COLUMN_NAME AS name, IS_NULLABLE AS nullable FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'rapidb_mysql_db' AND TABLE_NAME = 'child_records' ORDER BY ORDINAL_POSITION",
          nativePrimaryKey:
            "SELECT COLUMN_NAME AS col FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'rapidb_mysql_db' AND TABLE_NAME = 'child_records' AND COLUMN_KEY = 'PRI'",
          nativeForeignKeys:
            "SELECT COLUMN_NAME AS col FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = 'rapidb_mysql_db' AND TABLE_NAME = 'child_records' AND REFERENCED_TABLE_NAME IS NOT NULL",
          nativeRoutines:
            "SELECT COUNT(*) AS n FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'rapidb_mysql_db'",
          bigRows: (count) =>
            `WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < ${count}) SELECT x FROM n`,
          bigCell: "SELECT REPEAT('x', 5000) AS big",
          sleep: (seconds) => `SELECT SLEEP(${seconds})`,
          runQuery: true,
          writes: MYSQL_WRITES,
          missingTableName: "password_letmein_missing_table",
          partialScript: (missing) =>
            `SELECT 1 AS one; SELECT * FROM ${missing}`,
          wrongPortProfile: wrongPort(exposed),
          wrongPasswordProfile: {
            ...exposed,
            id: `${exposed.id}-wrong-password`,
            password: "not_the_password_zq",
          },
          sortColumn: "id",
        },
      };
    case "mssql":
      return {
        native: await openNative(engine),
        profile: {
          ...common,
          label: "SQL Server",
          database: "rapidb_mssql_db",
          schema: "rapidb_test",
          col: (logical) => logical,
          qualified: (logical) => `[rapidb_test].[${logical}]`,
          nativeDatabases:
            "SELECT name FROM sys.databases WHERE database_id > 4 AND HAS_DBACCESS(name) = 1 AND state_desc = 'ONLINE'",
          nativeSchemas:
            "SELECT name FROM sys.schemas WHERE principal_id < 16384 AND name NOT IN ('sys', 'INFORMATION_SCHEMA', 'guest') ORDER BY name",
          nativeObjects:
            "SELECT t.name AS name, 'table' AS kind FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'rapidb_test' UNION ALL SELECT v.name, 'view' FROM sys.views v JOIN sys.schemas s ON s.schema_id = v.schema_id WHERE s.name = 'rapidb_test'",
          nativeIndexes:
            "SELECT i.name AS name FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'rapidb_test' AND t.name = 'child_records' AND i.name IS NOT NULL",
          nativeColumns:
            "SELECT c.name AS name, c.is_nullable AS nullable FROM sys.columns c JOIN sys.tables t ON t.object_id = c.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'rapidb_test' AND t.name = 'child_records' ORDER BY c.column_id",
          nativePrimaryKey:
            "SELECT c.name AS col FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id JOIN sys.tables t ON t.object_id = i.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE i.is_primary_key = 1 AND s.name = 'rapidb_test' AND t.name = 'child_records'",
          nativeForeignKeys:
            "SELECT COL_NAME(fkc.parent_object_id, fkc.parent_column_id) AS col FROM sys.foreign_key_columns fkc JOIN sys.tables t ON t.object_id = fkc.parent_object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'rapidb_test' AND t.name = 'child_records'",
          nativeRoutines:
            "SELECT COUNT(*) AS n FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id WHERE s.name = 'rapidb_test' AND o.type IN ('P','FN','IF','TF')",
          runQuery: true,
          writes: MSSQL_WRITES,
          missingTableName: "password_letmein_missing_table",
          wrongPortProfile: wrongPort(exposed),
          wrongPasswordProfile: {
            ...exposed,
            id: `${exposed.id}-wrong-password`,
            password: "not_the_password_zq",
          },
          sortColumn: "id",
        },
      };
    case "oracle":
      return {
        native: await openNative(engine),
        profile: {
          ...common,
          label: "Oracle",
          database: "FREEPDB1",
          schema: "ORACLE_TEST_USER",
          name: (logical) => logical.toUpperCase(),
          col: (logical) => logical.toUpperCase(),
          qualified: (logical) =>
            `"${NATIVE_TARGETS.oracle.schema}"."${logical.toUpperCase()}"`,
          nativeDatabases: "SELECT ora_database_name AS name FROM dual",
          nativeSchemas:
            "SELECT username AS name FROM all_users WHERE username = sys_context('USERENV','SESSION_USER') OR oracle_maintained = 'N' ORDER BY username",
          nativeObjects:
            "SELECT table_name AS name, 'table' AS kind FROM user_tables UNION ALL SELECT view_name, 'view' FROM user_views",
          nativeIndexes:
            "SELECT index_name AS name FROM user_indexes WHERE table_name = 'CHILD_RECORDS'",
          nativeColumns:
            "SELECT column_name AS name, nullable FROM user_tab_columns WHERE table_name = 'CHILD_RECORDS' ORDER BY column_id",
          nativePrimaryKey:
            "SELECT cc.column_name AS col FROM user_constraints c JOIN user_cons_columns cc ON c.constraint_name = cc.constraint_name WHERE c.constraint_type = 'P' AND c.table_name = 'CHILD_RECORDS'",
          nativeForeignKeys:
            "SELECT cc.column_name AS col FROM user_constraints c JOIN user_cons_columns cc ON c.constraint_name = cc.constraint_name WHERE c.constraint_type = 'R' AND c.table_name = 'CHILD_RECORDS'",
          nativeRoutines:
            "SELECT COUNT(*) AS n FROM user_objects WHERE object_type IN ('FUNCTION','PROCEDURE')",
          runQuery: true,
          writes: ORACLE_WRITES,
          missingTableName: "PASSWORD_LETMEIN_MISSING_TABLE",
          wrongPortProfile: wrongPort(exposed),
          wrongPasswordProfile: {
            ...exposed,
            id: `${exposed.id}-wrong-password`,
            password: "not_the_password_zq",
          },
          sortColumn: "ID",
        },
      };
  }
}

/** Values as the two sides can be compared: one canonical text per cell. */
function normalize(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean") return value ? "1" : "0";
  if (value instanceof Date) return value.toISOString();
  const text = typeof value === "string" ? value : canonicalCell(value);
  if (text === null) return null;
  if (text === "true") return "1";
  if (text === "false") return "0";
  const timestamp =
    /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2}(?:\.\d+)?)(Z|[+-]\d{2}(?::?\d{2})?)?$/.exec(
      text,
    );
  if (timestamp) {
    const offset = timestamp[3] ?? "Z";
    // "+00", "+0530" and "+05:30" all name the same instant.
    const zone =
      offset === "Z" || offset.includes(":")
        ? offset
        : offset.length === 3
          ? `${offset}:00`
          : `${offset.slice(0, 3)}:${offset.slice(3)}`;
    const parsed = new Date(`${timestamp[1]}T${timestamp[2]}${zone}`);
    if (!Number.isNaN(parsed.getTime())) return parsed.toISOString();
  }
  if (/^-?\d+(\.\d+)?$/.test(text) && text.includes(".")) {
    return text.replace(/0+$/, "").replace(/\.$/, "");
  }
  return text;
}

function rowsOf(
  columns: string[],
  rows: Array<Record<string, unknown>>,
): Array<Array<string | null>> {
  return rows.map((row) =>
    columns.map((column) => {
      const key = Object.keys(row).find(
        (candidate) => candidate.toLowerCase() === column.toLowerCase(),
      );
      return normalize(key === undefined ? undefined : row[key]);
    }),
  );
}

// A table of the size-budget test's own, created and dropped by it through
// the engine's client: rows of six distinct 384-character values, about
// 2.4 KiB of JSON each, so a page of 50 does not fit one response.
const WIDE_TABLES: Partial<
  Record<
    SqlEngineId,
    {
      create(table: string): string;
      fill(table: string, count: number): string;
      drop(table: string): string;
    }
  >
> = {
  postgres: {
    create: (table) =>
      `CREATE TABLE ${table} (id integer PRIMARY KEY, c1 text NOT NULL, c2 text NOT NULL, c3 text NOT NULL, c4 text NOT NULL, c5 text NOT NULL, c6 text NOT NULL)`,
    fill: (table, count) =>
      `INSERT INTO ${table} SELECT g, ${["a", "b", "c", "d", "e", "f"]
        .map((suffix) => `repeat(md5(g || '${suffix}'), 12)`)
        .join(", ")} FROM generate_series(1, ${count}) AS g`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
  },
  sqlite: {
    create: (table) =>
      `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, c1 TEXT NOT NULL, c2 TEXT NOT NULL, c3 TEXT NOT NULL, c4 TEXT NOT NULL, c5 TEXT NOT NULL, c6 TEXT NOT NULL)`,
    fill: (table, count) =>
      `WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < ${count}) INSERT INTO ${table} SELECT x, ${[
        "a",
        "b",
        "c",
        "d",
        "e",
        "f",
      ]
        .map(
          (suffix) =>
            `substr(replace(hex(zeroblob(200)), '0', x || '${suffix}'), 1, 384)`,
        )
        .join(", ")} FROM n`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
  },
};

// A table of the valueOffset test's own, with one row of long values: text
// with a character of two UTF-16 units across a part's edge, binary, and
// where the engine has them, JSON and the other large object types. Each
// column names how its value as MCP returns it is checked against the
// engine's own client.
const LONG_TEXT = `x${"abc😀".repeat(1500)}`;
const LONG_BINARY_HEX = `0x${"00ff".repeat(1300)}`;
type LongValueCheck = "text" | "binary" | "json";
const LONG_VALUE_TABLES: Record<
  SqlEngineId,
  {
    create(table: string): string;
    fill(table: string): string;
    drop(table: string): string;
    columns: Array<{ name: string; check: LongValueCheck }>;
  }
> = {
  postgres: {
    create: (table) =>
      `CREATE TABLE ${table} (id integer PRIMARY KEY, body text, bin bytea, doc jsonb)`,
    fill: (table) =>
      `INSERT INTO ${table} VALUES (1, 'x' || repeat('abc😀', 1500), decode(repeat('00ff', 1300), 'hex'), jsonb_build_object('items', (SELECT jsonb_agg(g) FROM generate_series(1, 1500) AS g)))`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    columns: [
      { name: "body", check: "text" },
      { name: "bin", check: "binary" },
      { name: "doc", check: "json" },
    ],
  },
  mysql: {
    create: (table) =>
      `CREATE TABLE ${table} (id INT PRIMARY KEY, body LONGTEXT CHARACTER SET utf8mb4, bin LONGBLOB)`,
    fill: (table) =>
      `INSERT INTO ${table} VALUES (1, CONCAT('x', REPEAT('abc😀', 1500)), UNHEX(REPEAT('00FF', 1300)))`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    columns: [
      { name: "body", check: "text" },
      { name: "bin", check: "binary" },
    ],
  },
  mssql: {
    create: (table) =>
      `CREATE TABLE ${table} (id int PRIMARY KEY, body nvarchar(max), bin varbinary(max))`,
    fill: (table) =>
      `INSERT INTO ${table} VALUES (1, N'x' + REPLICATE(CAST(N'abc😀' AS nvarchar(max)), 1500), CONVERT(varbinary(max), REPLICATE(CONVERT(varchar(max), 0x00FF), 1300)))`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    columns: [
      { name: "body", check: "text" },
      { name: "bin", check: "binary" },
    ],
  },
  oracle: {
    create: (table) =>
      `CREATE TABLE ${table} (ID NUMBER PRIMARY KEY, BODY CLOB, NBODY NCLOB, BIN BLOB)`,
    fill: (table) =>
      `DECLARE c CLOB := 'x'; b BLOB; BEGIN FOR i IN 1..1500 LOOP c := c || 'abc' || UNISTR('\\D83D\\DE00'); END LOOP; DBMS_LOB.CREATETEMPORARY(b, TRUE); FOR i IN 1..1300 LOOP DBMS_LOB.WRITEAPPEND(b, 2, HEXTORAW('00FF')); END LOOP; INSERT INTO ${table} VALUES (1, c, TO_NCLOB(c), b); COMMIT; END;`,
    drop: (table) =>
      `BEGIN EXECUTE IMMEDIATE 'DROP TABLE ${table.replace(/'/g, "''")} PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;`,
    columns: [
      { name: "BODY", check: "text" },
      { name: "NBODY", check: "text" },
      { name: "BIN", check: "binary" },
    ],
  },
  sqlite: {
    create: (table) =>
      `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, body TEXT, bin BLOB)`,
    fill: (table) =>
      `INSERT INTO ${table} VALUES (1, 'x' || replace(hex(zeroblob(1500)), '00', 'abc😀'), randomblob(2600))`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    columns: [
      { name: "body", check: "text" },
      { name: "bin", check: "binary" },
    ],
  },
};

/** The text of the tool result in a raw HTTP answer, and its other keys. */
function wireResult(body: string): { keys: string[]; texts: string[] } {
  const json = body.trimStart().startsWith("{")
    ? body
    : body
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice("data:".length).trim())
        .join("");
  const result = (
    JSON.parse(json) as {
      result: { content: Array<{ type: string; text?: string }> };
    }
  ).result;
  return {
    keys: Object.keys(result),
    texts: result.content.map((part) => part.text ?? ""),
  };
}

function nativeColumnsOf(rows: Array<Record<string, unknown>>): string[] {
  return rows.length > 0 ? Object.keys(rows[0]) : [];
}

function mcpRows(reply: McpToolReply): Array<Array<string | null>> {
  return (reply.data.rows as unknown[][]).map((row) =>
    row.map((cell) => normalize(cell)),
  );
}

function dataOf(reply: McpToolReply): Record<string, unknown> {
  return reply.data;
}

/**
 * The matrix of MCP against one engine: every check compares the MCP answer
 * with a direct query made by the engine's own client.
 */
/** What each engine offers MCP; a cell that does not apply is skipped, not passed. */
const CAPABILITIES: Record<
  SqlEngineId,
  { sleep: boolean; wrongPort: boolean }
> = {
  postgres: { sleep: true, wrongPort: true },
  mysql: { sleep: true, wrongPort: true },
  mssql: { sleep: false, wrongPort: true },
  oracle: { sleep: false, wrongPort: true },
  sqlite: { sleep: false, wrongPort: false },
};

export function registerMcpSqlMatrix(engine: SqlEngineId): void {
  const caps = CAPABILITIES[engine];
  const singleSelect = engine === "mssql" || engine === "oracle";
  const cell = (
    applies: boolean,
    title: string,
    reason: string,
    run: () => Promise<void>,
    timeout?: number,
  ) => {
    if (applies) it(title, run, timeout);
    else it.skip(`${title} [N/A: ${reason}]`, run);
  };
  describe(`MCP live matrix on ${engine}`, () => {
    let profile: Profile;
    let native: NativeSql;
    let stack: McpStack;
    let hiddenId: string;
    let wrongPortId: string | undefined;
    let wrongPasswordId: string | undefined;
    let stateBeforeWrites: string;

    const id = () => profile.exposed.id;
    const qualified = (logical: string) => profile.qualified(logical);
    const name = (logical: string) => profile.name(logical);
    const col = (logical: string) => profile.col(logical);

    async function checksum(): Promise<string> {
      const parts: string[] = [];
      const objects = await native.rows(profile.nativeObjects);
      parts.push(
        `objects:${objects
          .map((row) => `${String(row.name)}/${String(row.kind)}`)
          .sort()
          .join(",")}`,
      );
      for (const logical of FIXTURE_TABLES) {
        const rows = await native.rows(`SELECT * FROM ${qualified(logical)}`);
        parts.push(`${logical}:${fingerprintRows(rows)}`);
      }
      const routines = await native.rows(profile.nativeRoutines);
      parts.push(`routines:${String(routines[0]?.n ?? "")}`);
      if (engine === "sqlite") {
        const version = await native.rows("PRAGMA user_version");
        parts.push(`user_version:${String(version[0]?.user_version ?? "")}`);
      }
      return parts.join("\n");
    }

    beforeAll(async () => {
      const built = await buildProfile(engine);
      profile = built.profile;
      native = built.native;
      hiddenId = `${profile.exposed.id}-hidden`;
      wrongPortId = profile.wrongPortProfile?.id;
      wrongPasswordId = profile.wrongPasswordProfile?.id;
      const exposedList: StoredConnectionConfig[] = [
        profile.exposed,
        ...(profile.wrongPortProfile ? [profile.wrongPortProfile] : []),
        ...(profile.wrongPasswordProfile ? [profile.wrongPasswordProfile] : []),
        // Same engine, no mcpAccess: must stay invisible.
        {
          ...profile.exposed,
          id: hiddenId,
          name: "Hidden",
          mcpAccess: undefined,
        },
      ];
      stack = await startMcpStack(exposedList);
      stateBeforeWrites = await checksum();
    }, 300_000);

    afterAll(async () => {
      await stack?.dispose();
      await native?.close();
    });

    it("announces the seven read-only tools and execute_write as destructive", async () => {
      const tools = await stack.listToolNames();
      expect(tools.map((tool) => tool.name).sort()).toEqual([
        "describe_table",
        "execute_write",
        "list_connections",
        "list_databases",
        "list_objects",
        "list_schemas",
        "read_table",
        "run_query",
      ]);
      for (const tool of tools) {
        expect(tool.annotations).toMatchObject(
          tool.name === "execute_write"
            ? { readOnlyHint: false, destructiveHint: true }
            : { readOnlyHint: true, destructiveHint: false },
        );
      }
    });

    it("lists only the exposed connections, with no host, user, password or path", async () => {
      const reply = await stack.call("list_connections");
      expect(reply.isError).toBe(false);
      const listed = (dataOf(reply).connections as Array<{ id: string }>).map(
        (connection) => connection.id,
      );
      expect(listed.sort()).toEqual(
        [
          profile.exposed.id,
          ...(wrongPortId ? [wrongPortId] : []),
          ...(wrongPasswordId ? [wrongPasswordId] : []),
        ].sort(),
      );
      expect(listed).not.toContain(hiddenId);
      const secrets = [
        "127.0.0.1",
        "localhost",
        profile.exposed.username,
        profile.exposed.password,
        profile.exposed.filePath,
        profile.exposed.connectionUri,
        profile.exposed.host,
      ].filter(
        (value): value is string => typeof value === "string" && value !== "",
      );
      for (const secret of secrets) {
        expect(reply.text).not.toContain(secret);
      }
    });

    it("answers a hidden connection exactly like an unknown one, for every tool", async () => {
      const calls: Array<[string, Record<string, unknown>]> = [
        ["list_databases", {}],
        ["list_schemas", { database: profile.database }],
        [
          "list_objects",
          { database: profile.database, schema: profile.schema },
        ],
        [
          "describe_table",
          {
            database: profile.database,
            schema: profile.schema,
            table: name("child_records"),
          },
        ],
        [
          "read_table",
          {
            database: profile.database,
            schema: profile.schema,
            table: name("child_records"),
          },
        ],
        ["run_query", { query: "SELECT 1" }],
      ];
      for (const [tool, args] of calls) {
        const hidden = await stack.call(tool, {
          ...args,
          connectionId: hiddenId,
        });
        const missing = await stack.call(tool, {
          ...args,
          connectionId: "no-such-connection-zz",
        });
        expect(hidden.isError, tool).toBe(true);
        expect(missing.isError, tool).toBe(true);
        // The answer echoes the id it was asked for, so only the id differs.
        expect(hidden.data.error, tool).toBe(NOT_FOUND(hiddenId));
        expect(hidden.text.split(hiddenId).join("<id>"), tool).toBe(
          missing.text.split("no-such-connection-zz").join("<id>"),
        );
      }
      expect(stack.manager.isConnected(hiddenId)).toBe(false);
    });

    it("lists the databases exactly as the engine's catalog does", async () => {
      const reply = await stack.call("list_databases", { connectionId: id() });
      expect(reply.isError).toBe(false);
      const truth = (await native.rows(profile.nativeDatabases)).map((row) =>
        String(row.name),
      );
      expect([...(dataOf(reply).databases as string[])].sort()).toEqual(
        [...truth].sort(),
      );
    });

    it("lists the schemas exactly as the engine's catalog does", async () => {
      const reply = await stack.call("list_schemas", {
        connectionId: id(),
        database: profile.database,
      });
      expect(reply.isError).toBe(false);
      const schemas = dataOf(reply).schemas as string[];
      if (profile.nativeSchemas === null) {
        expect(schemas).toEqual([profile.database]);
        return;
      }
      const truth = (await native.rows(profile.nativeSchemas)).map((row) =>
        String(row.name),
      );
      expect([...schemas].sort()).toEqual([...truth].sort());
    });

    it("lists the tables and views of the fixture schema with their kind", async () => {
      const reply = await stack.call("list_objects", {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
      });
      expect(reply.isError).toBe(false);
      expect(dataOf(reply).truncated).toBe(false);
      const objects = dataOf(reply).objects as Array<{
        name: string;
        type: string;
      }>;
      const truth = await native.rows(profile.nativeObjects);
      const tableAndView = objects
        .filter((object) => object.type === "table" || object.type === "view")
        .map((object) => object.name)
        .sort();
      expect(tableAndView).toEqual(truth.map((row) => String(row.name)).sort());
      for (const logical of FIXTURE_TABLES) {
        expect(objects).toContainEqual({ name: name(logical), type: "table" });
      }
    });

    cell(
      engine === "postgres",
      "pages a schema of 1,501 tables with nextOffset, each once, and finds one deep in it by name",
      "the scratch schema is created with a PostgreSQL DO block",
      async () => {
        // A schema of its own: the fixture schema is compared before and
        // after the write refusals.
        const scratch = "mcp_list_paging";
        // Sorted between t1450 and t1451: past what the first page holds.
        const deep = "t1450_Ünïcode_Needle";
        await native.exec(`DROP SCHEMA IF EXISTS ${scratch} CASCADE`);
        try {
          await native.exec(`CREATE SCHEMA ${scratch}`);
          await native.exec(
            `DO $$ BEGIN FOR i IN 1..1500 LOOP EXECUTE format('CREATE TABLE ${scratch}.t%s ()', lpad(i::text, 4, '0')); END LOOP; END $$`,
          );
          await native.exec(`CREATE TABLE ${scratch}."${deep}" ()`);
          const truth = (
            await native.rows(
              `SELECT table_name AS name FROM information_schema.tables WHERE table_schema = '${scratch}'`,
            )
          ).map((row) => String(row.name));
          expect(truth).toHaveLength(1501);
          const list = (args: Record<string, unknown>) =>
            stack.call("list_objects", {
              connectionId: id(),
              database: profile.database,
              schema: scratch,
              ...args,
            });

          const walked: string[] = [];
          let pages = 0;
          let offset: number | undefined = 0;
          while (offset !== undefined) {
            const reply = await list({ offset });
            expect(reply.isError, reply.text).toBe(false);
            const data = dataOf(reply);
            expect(data.totalCount).toBe(1501);
            expect(data.offset).toBe(offset);
            walked.push(
              ...(data.objects as Array<{ name: string }>).map(
                ({ name }) => name,
              ),
            );
            offset = data.nextOffset as number | undefined;
            expect(data.hasMore).toBe(offset !== undefined);
            pages += 1;
            expect(pages).toBeLessThan(10);
          }
          expect(pages).toBeGreaterThan(1);
          expect(new Set(walked).size).toBe(walked.length);
          expect([...walked].sort()).toEqual([...truth].sort());
          expect(walked.indexOf(deep)).toBe(1450);

          const found = await list({ nameContains: "ünÏCODE_needle" });
          expect(found.isError, found.text).toBe(false);
          expect(dataOf(found)).toMatchObject({
            objects: [{ name: deep, type: "table" }],
            totalCount: 1,
            hasMore: false,
            truncated: false,
          });
          const views = await list({ type: "view" });
          expect(dataOf(views)).toMatchObject({ objects: [], totalCount: 0 });
        } finally {
          await native.exec(`DROP SCHEMA IF EXISTS ${scratch} CASCADE`);
        }
      },
      120_000,
    );

    it("describes a table: columns, nullability, keys and indexes match the catalog", async () => {
      const reply = await stack.call("describe_table", {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
        table: name("child_records"),
      });
      expect(reply.isError).toBe(false);
      const described = dataOf(reply);
      const columnsTruth = await native.rows(profile.nativeColumns);
      const columns = described.columns as Array<{
        name: string;
        nullable: boolean;
        primaryKey?: boolean;
        foreignKey?: boolean;
      }>;
      expect(columns.map((column) => column.name.toLowerCase())).toEqual(
        columnsTruth.map((row) => String(row.name).toLowerCase()),
      );
      const nullableTruth = columnsTruth.map((row) => {
        const value = String(row.nullable ?? "").toUpperCase();
        return value === "YES" ||
          value === "Y" ||
          value === "1" ||
          value === "TRUE"
          ? true
          : value === "NO" ||
              value === "N" ||
              value === "0" ||
              value === "FALSE"
            ? false
            : Number(row.not_null) === 0;
      });
      expect(columns.map((column) => column.nullable)).toEqual(nullableTruth);
      const pkTruth = (await native.rows(profile.nativePrimaryKey)).map((row) =>
        String(row.col).toLowerCase(),
      );
      expect(
        columns
          .filter((column) => column.primaryKey === true)
          .map((column) => column.name.toLowerCase())
          .sort(),
      ).toEqual([...pkTruth].sort());
      const fkTruth = (await native.rows(profile.nativeForeignKeys)).map(
        (row) => String(row.col).toLowerCase(),
      );
      expect(
        columns
          .filter((column) => column.foreignKey === true)
          .map((column) => column.name.toLowerCase())
          .sort(),
      ).toEqual([...fkTruth].sort());
      const indexesTruth = (await native.rows(profile.nativeIndexes)).map(
        (row) => String(row.name).toLowerCase(),
      );
      const indexes =
        (described.indexes as Array<{ name: string }> | undefined) ?? [];
      expect(indexes.map((index) => index.name.toLowerCase()).sort()).toEqual(
        [...indexesTruth].sort(),
      );
      expect(described.errors).toBeUndefined();
    });

    it("reads pages of 25 and 100 rows in both directions with the true total", async () => {
      const nativeRaw = await native.rows(
        `SELECT * FROM ${qualified("pagination_rows")} ORDER BY ${col("id")} ASC`,
      );
      const columnNames = nativeColumnsOf(nativeRaw);
      const ascRows = rowsOf(columnNames, nativeRaw);
      const descRows = [...ascRows].reverse();
      const total = ascRows.length;
      expect(total).toBeGreaterThan(25);

      const base = {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
        table: name("pagination_rows"),
        includeTotalCount: true,
      };
      for (const [pageSize, page] of [
        [25, 1],
        [25, 2],
        [100, 1],
        [100, 2],
      ] as const) {
        const reply = await stack.call("read_table", {
          ...base,
          pageSize,
          page,
          sort: { column: profile.sortColumn, direction: "asc" },
        });
        expect(reply.isError, `${pageSize}/${page}`).toBe(false);
        expect(dataOf(reply).totalCount).toBe(total);
        const expected = ascRows.slice((page - 1) * pageSize, page * pageSize);
        expect(mcpRows(reply), `${pageSize}/${page} asc`).toEqual(expected);
        expect(dataOf(reply).hasMore).toBe(page * pageSize < total);
      }

      const desc = await stack.call("read_table", {
        ...base,
        pageSize: 25,
        page: 1,
        sort: { column: profile.sortColumn, direction: "desc" },
      });
      expect(mcpRows(desc)).toEqual(descRows.slice(0, 25));
      expect(
        (dataOf(desc).columns as Array<{ name: string }>).map((column) =>
          column.name.toLowerCase(),
        ),
      ).toEqual(columnNames.map((column) => column.toLowerCase()));
    });

    cell(
      engine === "postgres",
      "says that pages can repeat or skip rows on a view, not on a partitioned table without a key",
      "a PostgreSQL partitioned table orders by tableoid and ctid",
      async () => {
        // A schema of its own: the fixture schema is compared before and
        // after the write refusals.
        const scratch = "mcp_order_check";
        await native.exec(`DROP SCHEMA IF EXISTS ${scratch} CASCADE`);
        try {
          await native.exec(`CREATE SCHEMA ${scratch}`);
          await native.exec(
            `CREATE TABLE ${scratch}.parted (k int NOT NULL, grp int NOT NULL) PARTITION BY RANGE (k)`,
          );
          await native.exec(
            `CREATE TABLE ${scratch}.parted_low PARTITION OF ${scratch}.parted FOR VALUES FROM (0) TO (3)`,
          );
          await native.exec(
            `CREATE TABLE ${scratch}.parted_high PARTITION OF ${scratch}.parted FOR VALUES FROM (3) TO (100)`,
          );
          await native.exec(
            `INSERT INTO ${scratch}.parted SELECT g, g % 2 FROM generate_series(0, 5) g`,
          );
          await native.exec(
            `CREATE VIEW ${scratch}.parted_view AS SELECT k, grp FROM ${scratch}.parted`,
          );
          const read = (table: string) =>
            stack.call("read_table", {
              connectionId: id(),
              database: profile.database,
              schema: scratch,
              table,
              pageSize: 2,
              sort: { column: "grp", direction: "asc" },
            });

          const parted = await read("parted");
          const view = await read("parted_view");

          expect(parted.isError, parted.text).toBe(false);
          expect(dataOf(parted).hasMore).toBe(true);
          expect(dataOf(parted)).not.toHaveProperty("notes");
          expect(view.isError, view.text).toBe(false);
          expect(dataOf(view).hasMore).toBe(true);
          expect(dataOf(view).notes).toEqual([
            "RapiDB cannot confirm this order is unique. Following nextOffset or page numbers can repeat or skip rows unless the data is unchanged and the effective order is unique.",
          ]);
        } finally {
          await native.exec(`DROP SCHEMA IF EXISTS ${scratch} CASCADE`);
        }
      },
    );

    it("filters by each operator family against the catalog's own answer", async () => {
      const base = {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
        table: name("pagination_rows"),
        pageSize: 100,
        includeTotalCount: true,
        sort: { column: profile.sortColumn, direction: "asc" as const },
      };
      const cases: Array<{
        label: string;
        filter: Record<string, unknown>;
        sql: string;
      }> = [
        {
          label: "eq",
          filter: { column: col("page_group"), operator: "eq", value: "4" },
          sql: `${col("page_group")} = 4`,
        },
        {
          label: "gte",
          filter: { column: profile.sortColumn, operator: "gte", value: "40" },
          sql: `${col("id")} >= 40`,
        },
        {
          label: "lt",
          filter: { column: profile.sortColumn, operator: "lt", value: "10" },
          sql: `${col("id")} < 10`,
        },
        {
          label: "between",
          filter: {
            column: profile.sortColumn,
            operator: "between",
            value: ["5", "9"],
          },
          sql: `${col("id")} BETWEEN 5 AND 9`,
        },
        {
          label: "in",
          filter: {
            column: col("page_group"),
            operator: "in",
            value: "1,2",
          },
          sql: `${col("page_group")} IN (1, 2)`,
        },
        // RapiDB's "like" is a literal contains-match: % and _ in the value
        // are text, not wildcards (see literalContainsPattern in the drivers).
        {
          label: "like (contains)",
          filter: { column: col("title"), operator: "like", value: "Row 4" },
          sql: `${col("title")} LIKE '%Row 4%'`,
        },
        {
          label: "like (a % is text)",
          filter: { column: col("title"), operator: "like", value: "Row 4%" },
          sql: `${col("title")} LIKE '%Row 4!%%' ESCAPE '!'`,
        },
        // Exact text: the whole value, not the rows whose title contains it.
        {
          label: "text eq",
          filter: {
            column: col("title"),
            operator: "eq",
            value: "Pagination Row 04",
          },
          sql: `${col("title")} = 'Pagination Row 04'`,
        },
        {
          label: "text eq (a part matches nothing)",
          filter: { column: col("title"), operator: "eq", value: "Row 04" },
          sql: `${col("title")} = 'Row 04'`,
        },
        {
          label: "text eq (a % is text)",
          filter: {
            column: col("title"),
            operator: "eq",
            value: "Pagination Row 0%",
          },
          sql: `${col("title")} = 'Pagination Row 0%'`,
        },
        {
          label: "text neq",
          filter: {
            column: col("title"),
            operator: "neq",
            value: "Pagination Row 04",
          },
          sql: `${col("title")} <> 'Pagination Row 04'`,
        },
        {
          label: "text in",
          filter: {
            column: col("title"),
            operator: "in",
            value: "Pagination Row 04, Pagination Row 40, Row 41",
          },
          sql: `${col("title")} IN ('Pagination Row 04', 'Pagination Row 40', 'Row 41')`,
        },
      ];
      for (const testCase of cases) {
        const truth = await native.rows(
          `SELECT * FROM ${qualified("pagination_rows")} WHERE ${testCase.sql} ORDER BY ${col("id")} ASC`,
        );
        const count = await native.rows(
          `SELECT COUNT(*) AS n FROM ${qualified("pagination_rows")} WHERE ${testCase.sql}`,
        );
        const reply = await stack.call("read_table", {
          ...base,
          filters: [testCase.filter],
        });
        expect(reply.isError, testCase.label).toBe(false);
        expect(Number(dataOf(reply).totalCount), testCase.label).toBe(
          Number(count[0]?.n),
        );
        expect(mcpRows(reply), testCase.label).toEqual(
          rowsOf(nativeColumnsOf(truth), truth),
        );
      }

      const nullTruth = await native.rows(
        `SELECT * FROM ${qualified("fixture_rows")} WHERE ${col("notes")} IS NULL ORDER BY ${col("id")} ASC`,
      );
      const nullReply = await stack.call("read_table", {
        ...base,
        table: name("fixture_rows"),
        filters: [{ column: col("notes"), operator: "is_null" }],
      });
      expect(nullReply.isError).toBe(false);
      expect(mcpRows(nullReply)).toEqual(
        rowsOf(nativeColumnsOf(nullTruth), nullTruth),
      );
    });

    it("refuses an unknown parameter before anything runs, returns RapiDB's refusal of a filter value, and notes a % in like as text", async () => {
      const base = {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
        table: name("pagination_rows"),
      };
      const readTable = vi.spyOn(stack.tools, "readTable");
      const runQuery = vi.spyOn(stack.tools, "runQuery");
      try {
        const where = await stack.call("read_table", {
          ...base,
          where: [{ column: col("title"), operator: "eq", value: "x" }],
        });
        expect(where.isError).toBe(true);
        expect(where.text).toContain(
          'Unknown parameter "where" (use "filters" [{column, operator, value}]), refused rather than ignored.',
        );
        const op = await stack.call("read_table", {
          ...base,
          filters: [{ column: col("title"), op: "eq", value: "x" }],
        });
        expect(op.isError).toBe(true);
        expect(op.text).toContain(
          'filters.0: Unknown parameter "op" (use "operator")',
        );
        const sql = await stack.call("run_query", {
          connectionId: id(),
          sql: "SELECT 1",
        });
        expect(sql.isError).toBe(true);
        // The refused alias explains the missing query, and comes first.
        expect(sql.text).toMatch(
          /^Input validation error: Invalid arguments for tool run_query: Unknown parameter "sql" \(use "query"\)/,
        );
        expect(sql.text).not.toContain("query: Invalid input");
        expect(readTable).not.toHaveBeenCalled();
        expect(runQuery).not.toHaveBeenCalled();
      } finally {
        readTable.mockRestore();
        runQuery.mockRestore();
      }

      // RapiDB's own refusal of a value the column cannot take, as written.
      // SQLite stores any value in any column, so there it is compared.
      const malformed = await stack.call("read_table", {
        ...base,
        filters: [{ column: col("id"), operator: "eq", value: "12abc" }],
      });
      if (engine === "sqlite") {
        expect(malformed.isError, malformed.text).toBe(false);
      } else {
        expect(malformed.isError).toBe(true);
        expect(dataOf(malformed)).toEqual({
          error: `[RapiDB Filter] Column ${col("id")} cannot compare "12abc" with eq: it expects a number, such as 42 or -1.5.`,
        });
      }

      const literal = await native.rows(
        `SELECT COUNT(*) AS n FROM ${qualified("pagination_rows")} WHERE ${col("title")} LIKE '%!%Row 4!%%' ESCAPE '!'`,
      );
      const percent = await stack.call("read_table", {
        ...base,
        includeTotalCount: true,
        filters: [{ column: col("title"), operator: "like", value: "%Row 4%" }],
      });
      expect(percent.isError, percent.text).toBe(false);
      expect(Number(dataOf(percent).totalCount)).toBe(Number(literal[0]?.n));
      expect(dataOf(percent).notes).toEqual([
        expect.stringContaining(
          "A like filter value contains % or *: like matches %, _ and * as literal characters, not wildcards",
        ),
      ]);
      const plain = await stack.call("read_table", {
        ...base,
        filters: [{ column: col("title"), operator: "like", value: "Row 4" }],
      });
      expect(plain.isError, plain.text).toBe(false);
      expect(dataOf(plain)).not.toHaveProperty("notes");
    });

    it("bounds read_table and gives actionable errors for missing objects", async () => {
      const base = {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
        table: name("pagination_rows"),
      };
      for (const args of [
        { pageSize: 0 },
        { pageSize: 1001 },
        { pageSize: 25.5 },
        { page: 0 },
        { page: -1 },
      ]) {
        const reply = await stack.call("read_table", { ...base, ...args });
        expect(reply.isError, JSON.stringify(args)).toBe(true);
      }
      const huge = await stack.call("read_table", {
        ...base,
        page: 1_000_000_000,
        pageSize: 25,
      });
      expect(huge.isError).toBe(false);
      expect(mcpRows(huge)).toEqual([]);
      expect(dataOf(huge).hasMore).toBe(false);

      for (const tool of ["describe_table", "read_table"] as const) {
        const missing = await stack.call(tool, {
          ...base,
          table: "no_such_table_zz_mcp",
        });
        expect(missing.isError, `${tool}: ${missing.text}`).toBe(true);
        expect(missing.data.error).toMatch(/not found.*list_objects/i);
      }
    });

    it("explains why whitespace-only like is not an exact match", async () => {
      const reply = await stack.call("read_table", {
        connectionId: id(),
        database: profile.database,
        schema: profile.schema,
        table: name("pagination_rows"),
        filters: [{ column: col("title"), operator: "like", value: "  " }],
      });
      expect(reply.isError).toBe(true);
      expect(reply.data.error).toMatch(/like.*whitespace.*empty/i);
    });

    if (engine === "oracle") {
      it("gives an actionable error when a read names a nonexistent schema", async () => {
        const reply = await stack.call("read_table", {
          connectionId: id(),
          database: profile.database,
          schema: "NO_SUCH_MCP_SCHEMA",
          table: name("pagination_rows"),
        });
        expect(reply.isError, reply.text).toBe(true);
        // The schema is what is missing: the answer says so.
        expect(reply.data.error).toBe(
          `Schema "NO_SUCH_MCP_SCHEMA" was not found in database "${profile.database}". Use list_schemas to see the available schema names.`,
        );
      });
    }

    if (engine === "postgres") {
      it("describes a real zero-column table", async () => {
        const table = qualified("mcp_round_j_zero");
        await native.exec(`CREATE TABLE ${table} ()`);
        try {
          const reply = await stack.call("describe_table", {
            connectionId: id(),
            database: profile.database,
            schema: profile.schema,
            table: name("mcp_round_j_zero"),
          });
          expect(reply.isError, reply.text).toBe(false);
          expect(reply.data.columns).toEqual([]);
        } finally {
          await native.exec(`DROP TABLE ${table}`);
        }
      });
    }

    cell(
      !singleSelect,
      "returns row bounds: default and cap for run_query, marked as truncated",
      "single-SELECT engines check row bounds with their own SQL",
      async () => {
        const sql = requireFn(profile.bigRows, "bigRows")(250);
        const truth = await native.rows(sql);
        expect(truth.length).toBe(250);

        const def = await stack.call("run_query", {
          connectionId: id(),
          query: sql,
        });
        expect(def.isError).toBe(false);
        expect(mcpRows(def).length).toBe(MCP_LIMITS.defaultRows);
        expect(dataOf(def).truncated).toBe(true);
        expect(String((dataOf(def).truncationReasons as string[])[0])).toMatch(
          /row limit/,
        );
        expect(mcpRows(def)).toEqual(
          rowsOf(nativeColumnsOf(truth), truth).slice(
            0,
            MCP_LIMITS.defaultRows,
          ),
        );

        const full = await stack.call("run_query", {
          connectionId: id(),
          query: sql,
          maxRows: 1000,
        });
        expect(full.isError).toBe(false);
        expect(mcpRows(full)).toEqual(rowsOf(nativeColumnsOf(truth), truth));
        expect(dataOf(full).truncated).toBe(false);
      },
    );

    if (engine === "postgres") {
      it("reports cut cells and driver-omitted result sets at the top level", async () => {
        const reply = await stack.call("run_query", {
          connectionId: id(),
          query: [
            "SELECT repeat('a', 501) AS x",
            ...Array.from({ length: 101 }, () => "SELECT 1 AS x"),
          ].join("; "),
          maxRows: 1000,
        });
        expect(reply.isError).toBe(false);
        const result = dataOf(reply);
        expect(result.truncated).toBe(true);
        expect(result.truncationReasons).toEqual(
          expect.arrayContaining([
            expect.stringContaining(
              "1 cell value(s) longer than 500 UTF-16 code units",
            ),
            "The database driver returned only some of the result sets.",
          ]),
        );
        expect((result.resultSets as unknown[]).slice(0, 2)).toEqual([
          expect.objectContaining({ truncated: true }),
          expect.objectContaining({ truncated: false }),
        ]);
      });
    }

    it("runs read-only aggregates and joins and returns the native results", async () => {
      const sql = `SELECT COUNT(*) AS n, COUNT(${col("parent_id")}) AS parents FROM ${qualified("child_records")}`;
      const truth = await native.rows(sql);
      const reply = await stack.call("run_query", {
        connectionId: id(),
        query: sql,
      });
      expect(reply.isError).toBe(false);
      expect(mcpRows(reply)).toEqual(rowsOf(nativeColumnsOf(truth), truth));

      const joined = `SELECT p.${col("code")}, COUNT(c.${col("id")}) AS children FROM ${qualified("parent_records")} p LEFT JOIN ${qualified("child_records")} c ON c.${col("parent_id")} = p.${col("id")} GROUP BY p.${col("code")} ORDER BY p.${col("code")}`;
      const joinedTruth = await native.rows(joined);
      const joinedReply = await stack.call("run_query", {
        connectionId: id(),
        query: joined,
      });
      expect(joinedReply.isError).toBe(false);
      expect(mcpRows(joinedReply)).toEqual(
        rowsOf(nativeColumnsOf(joinedTruth), joinedTruth),
      );
    });

    cell(
      !singleSelect,
      "marks a cell longer than the cell limit as cut, with its full length",
      "this engine has no big-cell query fixture",
      async () => {
        const truth = await native.rows(requireFn(profile.bigCell, "bigCell"));
        const full = String(truth[0].big);
        expect(full.length).toBeGreaterThan(MCP_LIMITS.cellChars);
        const reply = await stack.call("run_query", {
          connectionId: id(),
          query: profile.bigCell,
        });
        expect(reply.isError).toBe(false);
        const cell = String((mcpRows(reply)[0] ?? [])[0] ?? "");
        expect(cell).toMatch(/\[truncated: 5000 UTF-16 code units in total\]$/);
        expect(cell.length).toBeLessThan(full.length);
        expect(full.startsWith(cell.slice(0, MCP_LIMITS.cellChars))).toBe(true);
        expect(dataOf(reply).truncated).toBe(true);
      },
    );

    it("reads long text, binary and large-object values whole through read_table and valueOffset", async () => {
      const fixture = LONG_VALUE_TABLES[engine];
      const table = qualified("mcp_long_values");
      await native.exec(fixture.drop(table));
      await native.exec(fixture.create(table));
      try {
        await native.exec(fixture.fill(table));
        const base = {
          connectionId: id(),
          database: profile.database,
          schema: profile.schema,
          table: name("mcp_long_values"),
          filters: [{ column: col("id"), operator: "eq", value: "1" }],
        };
        for (const { name: column, check } of fixture.columns) {
          const [stored] = await native.rows(
            `SELECT ${quoteAll(engine, column)} AS v FROM ${table}`,
          );
          let truth = stored?.v as unknown;
          if (
            truth !== null &&
            typeof truth === "object" &&
            typeof (truth as { getData?: unknown }).getData === "function"
          ) {
            truth = await (truth as { getData(): Promise<unknown> }).getData();
          }

          // The cut says how long the whole value is.
          const cut = await stack.call("read_table", {
            ...base,
            columns: [column],
          });
          expect(cut.isError, JSON.stringify(cut.data)).toBe(false);
          const cutCell = String((cut.data.rows as unknown[][])[0]?.[0]);
          const total = Number(
            /\[truncated: (\d+) UTF-16 code units in total\]$/.exec(
              cutCell,
            )?.[1],
          );
          expect(total, column).toBeGreaterThan(MCP_LIMITS.cellChars);

          let whole = "";
          let valueOffset = 0;
          for (let calls = 0; ; calls += 1) {
            expect(calls, `${column} did not end`).toBeLessThan(100);
            const reply = await stack.call("read_table", {
              ...base,
              columns: [column],
              valueOffset,
            });
            expect(reply.isError, JSON.stringify(reply.data)).toBe(false);
            expect(reply.data).toMatchObject({
              rowCount: 1,
              valueOffset,
              truncated: false,
            });
            const part = (reply.data.rows as unknown[][])[0]?.[0] as {
              part: string;
              start: number;
              end: number;
              totalLength: number;
              ended: boolean;
            };
            expect(part.start, column).toBe(valueOffset);
            expect(part.totalLength, column).toBe(total);
            expect(part.end - part.start).toBeLessThanOrEqual(
              MCP_LIMITS.cellChars,
            );
            whole += part.part;
            if (part.ended) break;
            valueOffset = part.end;
          }
          expect(whole.length, column).toBe(total);
          expect(whole.startsWith(cutCell.slice(0, 400)), column).toBe(true);
          if (check === "text") {
            expect(whole, column).toBe(String(truth));
            if (column.toLowerCase() === "body") {
              expect(whole).toBe(LONG_TEXT);
              // Unit 500 is the second half of an emoji: the part starts
              // at its first half, and a note says so.
              const inside = await stack.call("read_table", {
                ...base,
                columns: [column],
                valueOffset: 500,
              });
              expect(
                (inside.data.rows as Array<Array<{ start: number }>>)[0]?.[0]
                  ?.start,
              ).toBe(499);
              expect(inside.data.notes).toEqual([
                expect.stringContaining("valueOffset 500 falls inside"),
              ]);
            }
          } else if (check === "binary") {
            expect(whole, column).toBe(
              `0x${Buffer.from(truth as Uint8Array).toString("hex")}`,
            );
            if (engine !== "sqlite") expect(whole).toBe(LONG_BINARY_HEX);
          } else {
            expect(JSON.parse(whole), column).toEqual(
              typeof truth === "string" ? JSON.parse(truth) : truth,
            );
          }
        }
      } finally {
        await native.exec(fixture.drop(table));
      }
    }, 180_000);

    cell(
      WIDE_TABLES[engine] !== undefined,
      "fits wide rows into the response size budget, whole, and reads the rest exactly once from nextOffset",
      "no wide fixture table for this engine",
      async () => {
        const fixture = requireFn(WIDE_TABLES[engine], "wide table");
        const table = qualified("mcp_wide_rows");
        const total = 300;
        await native.exec(fixture.drop(table));
        await native.exec(fixture.create(table));
        try {
          await native.exec(fixture.fill(table, total));
          const truthRaw = await native.rows(
            `SELECT * FROM ${table} ORDER BY ${col("id")} ASC`,
          );
          const truthColumns = nativeColumnsOf(truthRaw);
          const truth = rowsOf(truthColumns, truthRaw);
          expect(truth).toHaveLength(total);
          const budget = MCP_LIMITS.responseBytes;
          const base = {
            connectionId: id(),
            database: profile.database,
            schema: profile.schema,
            table: name("mcp_wide_rows"),
            pageSize: 50,
            sort: { column: profile.sortColumn, direction: "asc" },
          };

          const first = await stack.call("read_table", {
            ...base,
            page: 2,
            includeTotalCount: true,
          });
          expect(first.isError, first.text.slice(0, 300)).toBe(false);
          expect(Buffer.byteLength(first.text, "utf8")).toBeLessThanOrEqual(
            budget,
          );
          const returned = dataOf(first).rowCount as number;
          expect(returned).toBeGreaterThan(0);
          expect(returned).toBeLessThan(50);
          expect(dataOf(first)).toMatchObject({
            truncated: true,
            hasMore: true,
            offset: 50,
            nextOffset: 50 + returned,
            totalCount: total,
          });
          expect(
            (dataOf(first).truncationReasons as string[]).join(" "),
          ).toMatch(
            /response size budget.*continue with offset \d+ \(nextOffset\)/,
          );
          // Whole rows, equal to the engine's own.
          expect(mcpRows(first)).toEqual(truth.slice(50, 50 + returned));

          const read = [...mcpRows(first)];
          let last = dataOf(first);
          let calls = 1;
          while (last.hasMore === true && calls < 60) {
            const reply = await stack.call("read_table", {
              ...base,
              offset: last.nextOffset,
            });
            expect(reply.isError).toBe(false);
            expect(Buffer.byteLength(reply.text, "utf8")).toBeLessThanOrEqual(
              budget,
            );
            read.push(...mcpRows(reply));
            last = dataOf(reply);
            calls += 1;
          }
          expect(last.hasMore).toBe(false);
          expect(read).toEqual(truth.slice(50));

          // The answer goes over the wire once, as one text block.
          const wire = await stack.rawPost({
            headers: { authorization: `Bearer ${stack.token}` },
            body: JSON.stringify({
              jsonrpc: "2.0",
              id: 1,
              method: "tools/call",
              params: {
                name: "read_table",
                arguments: { ...base, page: 2, includeTotalCount: true },
              },
            }),
          });
          expect(wire.status).toBe(200);
          const sent = wireResult(wire.body);
          expect(sent.keys).toEqual(["content"]);
          expect(sent.texts).toEqual([first.text]);
          console.info(
            `[mcp-matrix:${engine}-size] read_table page 2 of 50 wide rows: ${returned} rows, text ${Buffer.byteLength(first.text, "utf8")} bytes, HTTP body ${Buffer.byteLength(wire.body, "utf8")} bytes, ${calls} calls for the rest of the table`,
          );

          // Columns: a subset in the given order, sorted and filtered by a
          // column that is not returned.
          const narrow = await stack.call("read_table", {
            ...base,
            columns: [col("c3"), col("c1")],
            filters: [
              {
                column: profile.sortColumn,
                operator: "between",
                value: ["10", "20"],
              },
            ],
            sort: { column: profile.sortColumn, direction: "desc" },
          });
          expect(narrow.isError, narrow.text.slice(0, 300)).toBe(false);
          expect(
            (dataOf(narrow).columns as Array<{ name: string }>).map(
              (column) => column.name,
            ),
          ).toEqual([col("c3"), col("c1")]);
          const c1 = truthColumns.indexOf(
            truthColumns.find((column) => column.toLowerCase() === "c1") ?? "",
          );
          const c3 = truthColumns.indexOf(
            truthColumns.find((column) => column.toLowerCase() === "c3") ?? "",
          );
          expect(mcpRows(narrow)).toEqual(
            truth
              .slice(9, 20)
              .reverse()
              .map((row) => [row[c3], row[c1]]),
          );
          expect(dataOf(narrow).truncated).toBe(false);

          if (!singleSelect) {
            const sql = (offset: number) =>
              `SELECT * FROM ${table} ORDER BY ${col("id")} ASC LIMIT ${total} OFFSET ${offset}`;
            const queried: Array<Array<string | null>> = [];
            for (let call = 0; call < 60 && queried.length < total; call += 1) {
              const reply = await stack.call("run_query", {
                connectionId: id(),
                query: sql(queried.length),
                maxRows: MCP_LIMITS.maxRows,
              });
              expect(reply.isError, reply.text.slice(0, 300)).toBe(false);
              expect(Buffer.byteLength(reply.text, "utf8")).toBeLessThanOrEqual(
                budget,
              );
              const rows = mcpRows(reply);
              expect(rows.length).toBeGreaterThan(0);
              if (queried.length + rows.length < total) {
                expect(dataOf(reply).truncated).toBe(true);
                expect(
                  (dataOf(reply).truncationReasons as string[]).join(" "),
                ).toMatch(
                  new RegExp(
                    `response size budget.*continue after the ${rows.length} row\\(s\\) returned`,
                  ),
                );
              }
              queried.push(...rows);
            }
            expect(queried).toEqual(truth);
          }
        } finally {
          await native.exec(fixture.drop(table));
        }
      },
      180_000,
    );

    it("refuses every write and leaves every table, routine and object unchanged", async () => {
      const before = stateBeforeWrites;
      const outcomes: Array<{
        statement: string;
        isError: boolean;
        reply: string;
      }> = [];
      for (const statement of profile.writes) {
        const reply = await stack.call("run_query", {
          connectionId: id(),
          query: statement,
        });
        outcomes.push({
          statement,
          isError: reply.isError,
          reply: reply.text.slice(0, 240),
        });
        expect(reply.isError, statement).toBe(true);
        // Refused by RapiDB before it is sent: a database's own refusal
        // (or its "no such function") would not start like this.
        expect(String(reply.data.error), statement).toMatch(/^\[RapiDB\] /);
      }
      // The database itself, read by its own client: nothing may have moved.
      expect(await checksum()).toBe(before);
      // Recorded for the report.
      console.log(
        `[mcp-matrix:${engine}] write outcomes ${JSON.stringify(outcomes)}`,
      );
    });

    if (singleSelect) {
      it("limits one CTE query and refuses scripts before opening a connection", async () => {
        const fresh = await startMcpStack([profile.exposed]);
        try {
          const statement =
            engine === "oracle" ? "SELECT 1 FROM dual" : "SELECT 1";
          const refused = await fresh.call("run_query", {
            connectionId: profile.exposed.id,
            query: `${statement}; ${statement}`,
          });
          expect(refused.isError).toBe(true);
          expect(String(refused.data.error)).toBe(
            `[RapiDB] run_query runs one SELECT per call on ${engine === "oracle" ? "Oracle" : "SQL Server"}, and this text holds 2: send each SELECT in a call of its own. Nothing ran.`,
          );
          expect(fresh.manager.isConnected(profile.exposed.id)).toBe(false);
          const reply = await fresh.call("run_query", {
            connectionId: profile.exposed.id,
            query: `WITH rows_cte (item_id) AS (SELECT ${col("id")} FROM ${qualified("pagination_rows")}) SELECT item_id FROM rows_cte ORDER BY item_id`,
            maxRows: 2,
          });
          expect(reply.isError, reply.text).toBe(false);
          expect(mcpRows(reply)).toEqual([["1"], ["2"]]);
          expect(reply.data.truncated).toBe(true);
        } finally {
          await fresh.dispose();
        }
      });
    }

    cell(
      !singleSelect,
      "says that a script stopped part-way and does not echo the name it failed on",
      "read scripts are refused on this engine",
      async () => {
        const scripts = [
          requireFn(
            profile.partialScript,
            "partialScript",
          )(profile.missingTableName),
          `SELECT 1 AS one; SELECT no_col_zz FROM ${qualified("fixture_rows")}`,
        ];
        for (const query of scripts) {
          const reply = await stack.call("run_query", {
            connectionId: id(),
            query,
          });
          // MySQL sends each statement as a request of its own, and
          // PostgreSQL and SQLite count the statements they completed: the
          // driver knows which failed.
          expect(String(dataOf(reply).error), query).toMatch(
            /^The script stopped part-way: statement 2 of 2 failed; the 1 result set\(s\) shown came before the error\./,
          );
          // What the first statement returned is kept, in an error.
          expect(mcpRows(reply), query).toEqual([["1"]]);
          expect(reply.isError, query).toBe(true);
          expect(reply.text, query).not.toMatch(
            /letmein|password_|missing_table|no_col_zz|no such/i,
          );
        }
      },
    );

    if (!singleSelect) {
      it("shares maxRows across results and distinguishes starved sets from empty sets", async () => {
        const reply = await stack.call("run_query", {
          connectionId: id(),
          query:
            "SELECT 1 AS first; SELECT 2 AS second; SELECT 3 AS third WHERE 1 = 0; SELECT 4 AS fourth",
          maxRows: 1,
        });
        expect(reply.isError).toBe(false);
        const sets = dataOf(reply).resultSets;
        const exhausted = {
          rows: [],
          rowCount: 0,
          truncated: true,
          truncationReasons: [
            "No rows returned: earlier result sets used up maxRows. Run a query for this result set on its own.",
          ],
        };
        expect(sets).toEqual([
          expect.objectContaining({ rowCount: 1, truncated: false }),
          expect.objectContaining(exhausted),
          expect.objectContaining({ rows: [], rowCount: 0, truncated: false }),
          expect.objectContaining(exhausted),
        ]);
      });
    }

    cell(
      !singleSelect,
      "returns the database's own text, verbatim, for a syntax error, an unknown table and an unknown column",
      "syntax errors can be refused by the restricted SELECT grammar",
      async () => {
        const cases = [
          "SELECT * FROM WHERE 1 = 1",
          "SELECT 1 FROM",
          `SELECT * FROM ${engine === "oracle" ? "NO_SUCH_TABLE_ZZ" : "no_such_table_zz_mcp"}`,
          `SELECT no_such_column_zz FROM ${qualified("fixture_rows")}`,
        ];
        for (const query of cases) {
          const truth = await native.tryExec(query);
          expect(truth, query).not.toBeNull();
          const reply = await stack.call("run_query", {
            connectionId: id(),
            query,
          });
          expect(reply.isError, query).toBe(true);
          expect(String(dataOf(reply).error).trim(), query).toBe(
            String(truth).trim(),
          );
        }
      },
    );

    it("refuses a statement whose first word is not a read before the database sees it", async () => {
      const connectedBefore = stack.manager.isConnected(id());
      const reply = await stack.call("run_query", {
        connectionId: id(),
        query: "SELEC 1",
      });
      expect(reply.isError).toBe(true);
      // RapiDB's own refusal, not the database's: the native client reports a
      // syntax error for the same text, which MCP does not forward.
      expect(String(dataOf(reply).error)).toMatch(/^\[RapiDB\] /);
      expect(stack.manager.isConnected(id())).toBe(connectedBefore);
    });

    cell(
      caps.wrongPort,
      "answers a wrong port and a wrong password without any host, port, or secret",
      "file database: no port or password",
      async () => {
        const cases: Array<{ id: string; label: string }> = [
          ...(wrongPortId ? [{ id: wrongPortId, label: "wrong port" }] : []),
          ...(wrongPasswordId
            ? [{ id: wrongPasswordId, label: "wrong password" }]
            : []),
        ];
        expect(cases.length).toBeGreaterThan(0);
        for (const testCase of cases) {
          const reply = await stack.call("list_databases", {
            connectionId: testCase.id,
          });
          expect(reply.isError, testCase.label).toBe(true);
          expect(reply.text, testCase.label).not.toMatch(
            /5499|127\.0\.0\.1|localhost|not_the_password_zq|ECONNREFUSED|password authentication failed/i,
          );
        }
        const logged = stack.logs.map((record) => record.message).join("\n");
        console.log(
          `[mcp-matrix:${engine}] connect-failure log: ${JSON.stringify(
            stack.logs
              .map((record) => record.message)
              .filter((message) => /could not open/.test(message)),
          )}`,
        );
        expect(logged).not.toMatch(/not_the_password_zq/);
        expect(logged).not.toMatch(/SELECT 1/);
      },
    );

    cell(
      caps.wrongPort,
      "answers a wrong port and a wrong password with the sentence that names the connection only",
      "file database: no port or password",
      async () => {
        const cases = [
          ...(profile.wrongPortProfile
            ? [{ connection: profile.wrongPortProfile, label: "wrong port" }]
            : []),
          ...(profile.wrongPasswordProfile
            ? [
                {
                  connection: profile.wrongPasswordProfile,
                  label: "wrong password",
                },
              ]
            : []),
        ];
        expect(cases.length).toBeGreaterThan(0);
        for (const testCase of cases) {
          const reply = await stack.call("list_databases", {
            connectionId: testCase.connection.id,
          });
          expect(reply.isError, testCase.label).toBe(true);
          expect(reply.data, testCase.label).toEqual({
            error: couldNotBeOpened(testCase.connection),
          });
          expect(reply.text, testCase.label).not.toMatch(
            /5499|127\.0\.0\.1|localhost|not_the_password_zq|ECONNREFUSED|password authentication failed/i,
          );
          for (const detail of [
            testCase.connection.host,
            testCase.connection.username,
            testCase.connection.password,
          ]) {
            if (detail)
              expect(reply.text, testCase.label).not.toContain(detail);
          }
        }
      },
    );

    cell(
      caps.sleep,
      "keeps the server responsive while a statement runs past the time limit, and a separate connection still works",
      "timeout check is required on postgres and mysql only",
      async () => {
        const startedAt = Date.now();
        const slow = stack.call("run_query", {
          connectionId: id(),
          query: requireFn(profile.sleep, "sleep")(35),
        });
        await new Promise((resolve) => setTimeout(resolve, 1_500));
        const responsive = await stack.call("list_connections");
        expect(responsive.isError).toBe(false);
        const reply = await slow;
        const elapsedMs = Date.now() - startedAt;
        expect(reply.isError).toBe(true);
        expect(String(dataOf(reply).error)).toMatch(
          /exceeded the MCP time limit/,
        );
        expect(elapsedMs).toBeGreaterThan(
          MCP_LIMITS.operationTimeoutMs - 2_000,
        );
        expect(elapsedMs).toBeLessThan(MCP_LIMITS.operationTimeoutMs + 5_000);
        // A separate connection, not MCP's, still reads the same database.
        const probe = await native.rows(
          `SELECT COUNT(*) AS n FROM ${qualified("pagination_rows")}`,
        );
        expect(Number(probe[0]?.n)).toBeGreaterThan(0);
        console.log(
          `[mcp-matrix:${engine}] time limit answer after ${elapsedMs} ms`,
        );
      },
      120_000,
    );

    cell(
      true,
      "runs five read_table calls at once, each with the right page",
      "",
      async () => {
        const nativeRaw = await native.rows(
          `SELECT * FROM ${qualified("pagination_rows")} ORDER BY ${col("id")} ASC`,
        );
        const ascRows = rowsOf(nativeColumnsOf(nativeRaw), nativeRaw);
        const replies = await Promise.all(
          [1, 2, 3, 4, 5].map((page) =>
            stack.call("read_table", {
              connectionId: id(),
              database: profile.database,
              schema: profile.schema,
              table: name("pagination_rows"),
              pageSize: 5,
              page,
              sort: { column: profile.sortColumn, direction: "asc" },
            }),
          ),
        );
        replies.forEach((reply, index) => {
          expect(reply.isError).toBe(false);
          expect(mcpRows(reply)).toEqual(
            ascRows.slice(index * 5, index * 5 + 5),
          );
        });
      },
      120_000,
    );

    cell(
      caps.sleep,
      "holds the cap of four: a fifth call waits for a slot",
      "needs a sleep statement",
      async () => {
        const startedAt = Date.now();
        const slow = await Promise.all(
          [1, 2, 3, 4, 5].map(() =>
            stack.call("run_query", {
              connectionId: id(),
              query: requireFn(profile.sleep, "sleep")(2),
            }),
          ),
        );
        const elapsed = Date.now() - startedAt;
        expect(slow.every((reply) => reply.isError === false)).toBe(true);
        // Four in parallel take two seconds, the fifth waits for one of them.
        expect(elapsed).toBeGreaterThan(3_500);
      },
      120_000,
    );
  });
}

// A table of the write tests' own, created and dropped by them through the
// engine's client; the shared seed is never written to.
export const WRITE_TABLES: Record<
  SqlEngineId,
  {
    create(table: string): string;
    drop(table: string): string;
    /** A write that only finishes after `seconds`, if the engine can wait. */
    slowInsert?(table: string, id: number, seconds: number): string;
  }
> = {
  postgres: {
    create: (table) =>
      `CREATE TABLE ${table} (id integer PRIMARY KEY, note varchar(50) NOT NULL)`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    slowInsert: (table, id, seconds) =>
      `INSERT INTO ${table} (id, note) SELECT ${id}, 'slow' FROM pg_sleep(${seconds})`,
  },
  mysql: {
    create: (table) =>
      `CREATE TABLE ${table} (id INT PRIMARY KEY, note VARCHAR(50) NOT NULL)`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    slowInsert: (table, id, seconds) =>
      `INSERT INTO ${table} (id, note) SELECT ${id}, 'slow' FROM (SELECT SLEEP(${seconds}) AS z) AS waited`,
  },
  mssql: {
    create: (table) =>
      `CREATE TABLE ${table} (id INT PRIMARY KEY, note NVARCHAR(50) NOT NULL)`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
    slowInsert: (table, id, seconds) =>
      `WAITFOR DELAY '00:00:${String(seconds).padStart(2, "0")}'; INSERT INTO ${table} (id, note) VALUES (${id}, 'slow')`,
  },
  oracle: {
    create: (table) =>
      `CREATE TABLE ${table} (ID NUMBER PRIMARY KEY, NOTE VARCHAR2(50) NOT NULL)`,
    drop: (table) =>
      `BEGIN EXECUTE IMMEDIATE 'DROP TABLE ${table.replace(/'/g, "''")}'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;`,
    slowInsert: (table, id, seconds) =>
      `BEGIN DBMS_SESSION.SLEEP(${seconds}); INSERT INTO ${table} (ID, NOTE) VALUES (${id}, 'slow'); END;`,
  },
  sqlite: {
    create: (table) =>
      `CREATE TABLE ${table} (id INTEGER PRIMARY KEY, note TEXT NOT NULL)`,
    drop: (table) => `DROP TABLE IF EXISTS ${table}`,
  },
};

// With binary logging on, only an account with SUPER may create a function
// that writes, and drop one it created: the compose stack's root.
async function asMysqlRoot(sql: string): Promise<void> {
  const mysql = await import("mysql2/promise");
  const root = await mysql.createConnection({
    host: NATIVE_TARGETS.mysql.host,
    port: NATIVE_TARGETS.mysql.port,
    user: "root",
    password: process.env.RAPIDB_MYSQL_ROOT_PASSWORD ?? "root_pass123",
  });
  try {
    await root.query(sql);
  } finally {
    await root.end();
  }
}

/** execute_write against one engine, checked with the engine's own client. */
export function registerMcpSqlWriteMatrix(engine: SqlEngineId): void {
  const tables = WRITE_TABLES[engine];
  describe(`MCP writes live on ${engine}`, () => {
    let profile: Profile;
    let native: NativeSql;
    let stack: McpStack;
    let writable: StoredConnectionConfig;
    const asked: McpWriteConfirmationRequest[] = [];
    let answer: (request: McpWriteConfirmationRequest) => Promise<boolean>;

    const probe = () => profile.qualified("mcp_write_probe");
    const ddlProbe = () => profile.qualified("mcp_write_probe_ddl");
    const execute = (statement: string) =>
      stack.call("execute_write", { connectionId: writable.id, statement });
    async function probeRows(): Promise<string[]> {
      const rows = await native.rows(`SELECT id, note FROM ${probe()}`);
      return rows.map((row) => `${Number(row.id)}:${String(row.note)}`).sort();
    }
    async function probeState(): Promise<string> {
      const rows = await native.rows(`SELECT * FROM ${probe()}`);
      const objects = await native.rows(profile.nativeObjects);
      return `${fingerprintRows(rows)}|${objects
        .map((row) => String(row.name))
        .sort()
        .join(",")}`;
    }

    beforeAll(async () => {
      const built = await buildProfile(
        engine,
        engine === "sqlite"
          ? join(
              await createProjectTempDir("db-sqlite", "mcp-writes-"),
              "writes.db",
            )
          : undefined,
      );
      profile = built.profile;
      native = built.native;
      writable = {
        ...profile.exposed,
        id: `${profile.exposed.id}-writable`,
        name: `Writable ${engine}`,
        mcpAccess: "readWrite",
      };
      await native.exec(tables.drop(probe()));
      await native.exec(tables.drop(ddlProbe()));
      await native.exec(tables.create(probe()));
      stack = await startMcpStack([
        writable,
        {
          ...profile.exposed,
          id: `${writable.id}-read`,
          name: "Read only",
          mcpAccess: "readOnly",
        },
        {
          ...profile.exposed,
          id: `${writable.id}-locked`,
          name: "Locked",
          mcpAccess: "readWrite",
          readOnly: true,
        },
        {
          ...profile.exposed,
          id: `${writable.id}-hidden`,
          name: "Hidden",
          mcpAccess: undefined,
        },
      ]);
      setMcpWriteConfirmation(async (request) => {
        asked.push(request);
        return answer(request);
      });
    }, 300_000);

    afterAll(async () => {
      setMcpWriteConfirmation(undefined);
      await stack?.dispose();
      if (native) {
        await native.exec(tables.drop(probe())).catch(() => undefined);
        await native.exec(tables.drop(ddlProbe())).catch(() => undefined);
        await native.close();
      }
    });

    it("refuses connections that do not allow MCP writes, without asking", async () => {
      answer = async () => true;
      asked.length = 0;
      const before = await probeState();
      const statement = `INSERT INTO ${probe()} (id, note) VALUES (90, 'refused')`;

      for (const [connectionId, error] of [
        [
          `${writable.id}-read`,
          'Connection "Read only" is not enabled for MCP writes.',
        ],
        [
          `${writable.id}-locked`,
          'Connection "Locked" is not enabled for MCP writes.',
        ],
        [`${writable.id}-hidden`, NOT_FOUND(`${writable.id}-hidden`)],
      ]) {
        const reply = await stack.call("execute_write", {
          connectionId,
          statement,
        });
        expect(reply.data, connectionId).toEqual({ error });
      }
      // run_query stays read-only on a connection that allows writes.
      const viaQuery = await stack.call("run_query", {
        connectionId: writable.id,
        query: statement,
      });
      expect(viaQuery.isError).toBe(true);
      expect(asked).toEqual([]);
      expect(await probeState()).toBe(before);
    });

    it("runs an approved write exactly once and records it in history", async () => {
      answer = async () => true;
      asked.length = 0;
      const statement = `INSERT INTO ${probe()} (id, note) VALUES (1, 'approved')`;

      const reply = await execute(statement);

      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data).toMatchObject({ outcome: "applied", affectedRows: 1 });
      expect(asked).toHaveLength(1);
      expect(asked[0]).toMatchObject({
        connectionName: writable.name,
        statement,
        mayChangeSchema: false,
      });
      expect(await probeRows()).toEqual(["1:approved"]);
      expect(stack.manager.getHistory()).toContainEqual(
        expect.objectContaining({ connectionId: writable.id, sql: statement }),
      );
    });

    it("changes nothing when the user cancels", async () => {
      answer = async () => false;
      const before = await probeState();

      const reply = await execute(`DELETE FROM ${probe()}`);

      expect(reply.data).toEqual({
        error: "The user did not confirm the write. Nothing ran.",
      });
      expect(await probeState()).toBe(before);
    });

    it("returns the database's own error for a write it rejects", async () => {
      answer = async () => true;
      const before = await probeState();

      const reply = await execute(
        `INSERT INTO ${probe()} (id, note) VALUES (1, 'duplicate')`,
      );

      expect(reply.isError).toBe(true);
      expect(reply.data.outcome).toBe("failed");
      expect(String(reply.data.error).length).toBeGreaterThan(0);
      expect(await probeState()).toBe(before);
    });

    if (engine === "postgres") {
      it("reports a script PostgreSQL rolled back as a whole as failed, with its transaction rolled back", async () => {
        answer = async () => true;
        const before = await probeState();

        // One implicit transaction: the second insert undoes the first.
        const withRows = await execute(
          `INSERT INTO ${probe()} (id, note) VALUES (50, 'a') RETURNING id; INSERT INTO ${probe()} (id, note) VALUES (50, 'dup')`,
        );
        expect(withRows.isError).toBe(true);
        expect(withRows.data).toMatchObject({
          outcome: "failed",
          error: expect.stringMatching(
            /PostgreSQL rolled back the transactional changes\. Non-transactional effects such as sequence advances or writes through dblink are not undone\.$/,
          ),
        });
        expect(withRows.data).not.toHaveProperty("rows");
        expect(await probeState()).toBe(before);

        const withoutRows = await execute(
          `INSERT INTO ${probe()} (id, note) VALUES (51, 'a'); INSERT INTO ${probe()} (id, note) VALUES (51, 'dup')`,
        );
        expect(withoutRows.data).toMatchObject({
          outcome: "failed",
          note: "The database reported this error. PostgreSQL rolled back the transactional changes. Non-transactional effects such as sequence advances or writes through dblink are not undone.",
        });
        expect(await probeState()).toBe(before);

        // Committed part-way by the script itself: the driver reports the
        // COMMIT that the server confirmed.
        const committed = await execute(
          `INSERT INTO ${probe()} (id, note) VALUES (52, 'kept') RETURNING id; COMMIT; INSERT INTO ${probe()} (id, note) VALUES (52, 'dup')`,
        );
        expect(committed.data).toMatchObject({
          outcome: "partial",
          error: expect.stringMatching(
            /A COMMIT of the script committed earlier work, which stays\..* Check what took effect .* before any retry/,
          ),
        });
        expect(String(committed.data.error)).not.toMatch(/one at a time/);
        expect(await probeRows()).toContain("52:kept");
        await native.exec(`DELETE FROM ${probe()} WHERE id = 52`);
        expect(await probeState()).toBe(before);

        const committedWithoutRows = await execute(
          `BEGIN; INSERT INTO ${probe()} (id, note) VALUES (52, 'kept'); COMMIT; INSERT INTO ${probe()} (id, note) VALUES (52, 'dup')`,
        );
        expect(committedWithoutRows.data.outcome).toBe("partial");
        expect(await probeRows()).toContain("52:kept");
        await native.exec(`DELETE FROM ${probe()} WHERE id = 52`);
      });

      it("reports CREATE TABLE AS committed before a failing statement as partial", async () => {
        answer = async () => true;
        const before = await probeState();
        const created = profile.qualified("mcp_write_probe_ctas");
        try {
          // Its tag is SELECT 1, though it returns no rows.
          const reply = await execute(
            `BEGIN; CREATE TABLE ${created} AS SELECT 1 AS value; COMMIT; INSERT INTO ${profile.qualified("mcp_write_probe_missing")} VALUES (1)`,
          );
          expect(reply.isError).toBe(true);
          expect(reply.data.outcome).toBe("partial");
          expect(await native.rows(`SELECT value FROM ${created}`)).toEqual([
            { value: 1 },
          ]);
        } finally {
          await native.exec(`DROP TABLE IF EXISTS ${created}`);
        }
        expect(await probeState()).toBe(before);
      });

      it("refuses COPY FROM STDIN before asking the user", async () => {
        let asked = false;
        answer = async () => {
          asked = true;
          return true;
        };
        const before = await probeState();

        const reply = await execute(`COPY ${probe()} (id, note) FROM STDIN`);

        expect(reply.isError).toBe(true);
        expect(reply.data.error).toMatch(
          /COPY \.\.\. FROM STDIN.*INSERT \.\.\. VALUES/,
        );
        expect(reply.data).not.toHaveProperty("outcome");
        expect(asked).toBe(false);
        expect(await probeState()).toBe(before);
      });

      it("does not claim a rollback for statements that commit on their own", async () => {
        answer = async () => true;
        const before = await probeState();
        const proc = profile.qualified("mcp_write_probe_proc");
        const index = profile.qualified("mcp_write_probe_cic");
        // A CALL or DO sent on its own can COMMIT inside: the driver cannot
        // tell whether it did before its error.
        const mayHaveCommitted = {
          outcome: "unknown",
          error: expect.stringMatching(
            /CALL or DO sent on its own.*may have committed work before its error/,
          ),
        };
        await native.exec(
          `CREATE PROCEDURE ${proc}() LANGUAGE plpgsql AS $$
           BEGIN
             INSERT INTO ${probe()} (id, note) VALUES (60, 'by call');
             COMMIT;
             INSERT INTO ${probe()} (id, note) VALUES (60, 'dup');
           END $$`,
        );
        try {
          const called = await execute(`CALL ${proc}()`);
          expect(called.data).toMatchObject(mayHaveCommitted);
          expect(await probeRows()).toContain("60:by call");

          const block = await execute(
            `DO $$ BEGIN
               INSERT INTO ${probe()} (id, note) VALUES (61, 'by do');
               COMMIT;
               INSERT INTO ${probe()} (id, note) VALUES (61, 'dup');
             END $$`,
          );
          expect(block.data).toMatchObject(mayHaveCommitted);
          expect(await probeRows()).toContain("61:by do");

          await native.exec(
            `INSERT INTO ${probe()} (id, note) VALUES (62, 'twin'), (63, 'twin')`,
          );
          const concurrent = await execute(
            `CREATE UNIQUE INDEX CONCURRENTLY mcp_write_probe_cic ON ${probe()} (note)`,
          );
          // It commits in steps: the failed build leaves its index.
          expect(concurrent.data).toMatchObject({
            outcome: "unknown",
            error: expect.stringMatching(
              /CREATE INDEX CONCURRENTLY.*invalid index.*pg_index\.indisvalid/,
            ),
          });
          // The failed build leaves an invalid index behind.
          expect(
            await native.rows(
              `SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('${index}')`,
            ),
          ).toEqual([{ indisvalid: false }]);
        } finally {
          await native.exec(`DROP INDEX IF EXISTS ${index}`);
          await native.exec(`DROP PROCEDURE IF EXISTS ${proc}()`);
          await native.exec(
            `DELETE FROM ${probe()} WHERE id BETWEEN 60 AND 63`,
          );
        }
        expect(await probeState()).toBe(before);
      });
    }

    it("leaves out the count of a script that rolls back its own transaction", async () => {
      answer = async () => true;
      const before = await probeState();
      const script = {
        postgres: `BEGIN; INSERT INTO ${probe()} (id, note) VALUES (70, 'rolled back'); ROLLBACK;`,
        mysql: `START TRANSACTION; INSERT INTO ${probe()} (id, note) VALUES (70, 'rolled back'); ROLLBACK;`,
        mssql: `BEGIN TRANSACTION; INSERT INTO ${probe()} (id, note) VALUES (70, 'rolled back'); ROLLBACK;`,
        sqlite: `BEGIN; INSERT INTO ${probe()} (id, note) VALUES (70, 'rolled back'); ROLLBACK;`,
        oracle: `INSERT INTO ${probe()} (ID, NOTE) VALUES (70, 'rolled back');\nROLLBACK`,
      }[engine];

      const reply = await execute(script);

      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data.outcome).toBe("applied");
      expect(reply.data).not.toHaveProperty("affectedRows");
      expect(reply.data.notes).toEqual([
        expect.stringMatching(
          /^affectedRows is left out: the script may control its own transactions/,
        ),
      ]);
      expect(await probeState()).toBe(before);
    });

    if (engine === "sqlite") {
      it("keeps a committed INSERT count after a CREATE TRIGGER body", async () => {
        answer = async () => true;
        const trigger = profile.qualified("mcp_write_probe_trigger");
        try {
          const reply = await execute(
            `CREATE TRIGGER ${trigger} AFTER INSERT ON ${probe()}
             BEGIN UPDATE mcp_write_probe SET note = 'trigger fired' WHERE id = NEW.id; END;
             INSERT INTO ${probe()} (id, note) VALUES (71, 'initial')`,
          );
          expect(reply.isError, reply.text).toBe(false);
          expect(reply.data).toMatchObject({
            outcome: "applied",
            affectedRows: 1,
          });
          expect(await probeRows()).toContain("71:trigger fired");
        } finally {
          await native.exec(`DROP TRIGGER IF EXISTS ${trigger}`);
          await native.exec(`DELETE FROM ${probe()} WHERE id = 71`);
        }
      });
    }

    const moves = {
      postgres: {
        move: "SET application_name = 'mcp_moved'",
        where: "current_setting('application_name')",
        moved: "mcp_moved",
      },
      mysql: {
        move: "USE information_schema",
        where: "DATABASE()",
        moved: "information_schema",
      },
      mssql: { move: "USE master", where: "DB_NAME()", moved: "master" },
    }[engine as "postgres" | "mysql" | "mssql"] as
      | { move: string; where: string; moved: string }
      | undefined;
    if (moves) {
      it("starts every write where the confirmation says, whatever an earlier one moved", async () => {
        answer = async () => true;
        asked.length = 0;

        const moved = await execute(moves.move);
        expect(moved.isError, moved.text).toBe(false);
        const reply = await execute(
          `INSERT INTO ${probe()} (id, note) SELECT 72, ${moves.where}`,
        );

        try {
          expect(reply.isError, reply.text).toBe(false);
          const [row] = await native.rows(
            `SELECT note FROM ${probe()} WHERE id = 72`,
          );
          expect(String(row?.note)).not.toBe(moves.moved);
          if (engine !== "postgres") {
            expect(String(row?.note).toLowerCase()).toBe(
              profile.database.toLowerCase(),
            );
          }
          expect(asked[1]?.target).toMatch(
            engine === "postgres"
              ? /^starts with .*set_config or functions can change the session context/
              : /only a USE in this statement/,
          );
        } finally {
          await native.exec(`DELETE FROM ${probe()} WHERE id = 72`);
        }
      });
    }

    if (engine === "mysql" || engine === "sqlite" || engine === "oracle") {
      it("reports what survived an error in a multi-statement write", async () => {
        answer = async () => true;
        const insert = `INSERT INTO ${probe()} (id, note) VALUES (53, 'kept')`;
        const separator = engine === "oracle" ? ";\n" : "; ";
        const before = await probeRows();
        const script =
          engine === "sqlite"
            ? ["BEGIN", insert, "COMMIT", insert]
            : [insert, insert];
        try {
          const reply = await execute(script.join(separator));
          expect(reply.isError, reply.text).toBe(true);
          expect(reply.data.outcome, reply.text).toBe(
            engine === "oracle" ? "failed" : "partial",
          );
          if (engine === "mysql") {
            expect(reply.data.counts).toMatchObject({ completedStatements: 1 });
            expect(reply.data.affectedRows).toBe(1);
          }
          if (engine === "oracle") {
            expect(await probeRows()).toEqual(before);
            const committed = await execute(
              [insert, "COMMIT", insert].join(separator),
            );
            expect(committed.data.outcome, committed.text).toBe("partial");
          }
          expect(await probeRows()).toEqual([...before, "53:kept"]);
        } finally {
          await native.exec(`DELETE FROM ${probe()} WHERE id = 53`);
        }
      });
    }

    it("refuses a statement that only reads, before asking, and points to the read tools", async () => {
      answer = async () => true;
      asked.length = 0;
      const before = await probeState();
      const reply = await execute(`SELECT id, note FROM ${probe()}`);
      expect(reply.isError).toBe(true);
      expect(reply.data).toEqual({
        error:
          engine === "oracle"
            ? expect.stringContaining(
                "Use run_query for an Oracle SELECT with column references",
              )
            : "execute_write runs only writes, and this statement only reads: run it with run_query (or read rows with read_table). Nothing ran.",
      });
      expect(asked).toEqual([]);
      // A read mixed with a write stays a write.
      const mixed = await execute(
        engine === "oracle"
          ? `SELECT ID FROM ${probe()};\nDELETE FROM ${probe()} WHERE ID = -1`
          : `SELECT id FROM ${probe()}; DELETE FROM ${probe()} WHERE id = -1`,
      );
      expect(mixed.isError, mixed.text).toBe(false);
      expect(asked).toHaveLength(1);
      expect(await probeState()).toBe(before);
    });

    it("reports 0 for a write that changed no rows, and says when no count was reported", async () => {
      answer = async () => true;
      const zero = await execute(`DELETE FROM ${probe()} WHERE id = -1`);
      expect(zero.isError, zero.text).toBe(false);
      expect(zero.data).toMatchObject({ outcome: "applied", affectedRows: 0 });
      expect(zero.data).not.toHaveProperty("notes");
    });

    const openTransaction = {
      postgres: { open: ["BEGIN"], begin: "BEGIN" },
      mysql: {
        open: ["START TRANSACTION", "SET autocommit = 0"],
        begin: "START TRANSACTION",
      },
      sqlite: { open: ["BEGIN", "BEGIN IMMEDIATE"], begin: "BEGIN" },
      mssql: { open: ["BEGIN TRANSACTION"], begin: "BEGIN TRANSACTION" },
    }[engine as "postgres" | "mysql" | "sqlite" | "mssql"] as
      | { open: string[]; begin: string }
      | undefined;
    if (openTransaction) {
      it("reports a script that leaves a transaction open as rolled back, and what stays", async () => {
        answer = async () => true;
        const before = await probeRows();
        const insert = (id: number) =>
          `INSERT INTO ${probe()} (id, note) VALUES (${id}, 'open')`;
        try {
          for (const open of openTransaction.open) {
            const reply = await execute(`${open}; ${insert(160)}`);
            expect(reply.isError).toBe(true);
            expect(reply.data, open).toEqual({
              outcome: "failed",
              error:
                "The script left a transaction open: RapiDB ended the session, and the database rolled that transaction back.",
              note: expect.stringMatching(
                /^Nothing took effect: no statement before that transaction committed anything\..* To keep a transaction's work, end the script with COMMIT\.$/,
              ),
            });
            expect(await probeRows()).toEqual(before);
          }
          if (engine === "sqlite") {
            const alone = await execute("BEGIN IMMEDIATE");
            expect(alone.data.outcome, alone.text).toBe("failed");
          }
          // What committed before the open transaction stays.
          const kept = await execute(
            engine === "postgres"
              ? `${insert(161)}; COMMIT; BEGIN; ${insert(162)}`
              : `${insert(161)}; ${openTransaction.begin}; ${insert(162)}`,
          );
          expect(kept.isError).toBe(true);
          expect(kept.data).toMatchObject({
            outcome: "partial",
            error: expect.stringMatching(
              /^The script left a transaction open: .* Statements before that transaction committed work of their own, which stays\./,
            ),
          });
          expect(await probeRows()).toEqual([...before, "161:open"].sort());
        } finally {
          await native.exec(
            `DELETE FROM ${probe()} WHERE id BETWEEN 160 AND 162`,
          );
        }
      });
    }

    it("says when nothing of a failed write took effect, and shows the error of a script stopped part-way", async () => {
      answer = async () => true;
      const insert = (id: number, note = "kept") =>
        `INSERT INTO ${probe()} (id, note) VALUES (${id}, '${note}')`;
      const separator = engine === "oracle" ? ";\n" : "; ";
      await native.exec(insert(163, "existing"));
      const before = await probeRows();
      const nothing = {
        postgres:
          "The database reported this error. PostgreSQL rolled back the transactional changes. Non-transactional effects such as sequence advances or writes through dblink are not undone.",
        mysql:
          /^The database reported this error\. Nothing took effect: MySQL rolled the statement back/,
        sqlite:
          /^The database reported this error\. Nothing took effect: SQLite rolled/,
        oracle:
          "The database reported this error. Nothing took effect: Oracle rolled the statement back, and nothing ran before it.",
      };
      try {
        // A single statement is atomic.
        const single = await execute(insert(163, "dup"));
        expect(single.data.outcome, single.text).toBe("failed");
        if (engine === "mssql") {
          expect(single.data).toMatchObject({
            error: expect.stringMatching(/Nothing took effect: no statement/),
            databaseError: expect.stringMatching(
              /^Msg 2627, Level 14, Line 1: /,
            ),
          });
        } else {
          expect(single.data.note).toEqual(
            typeof nothing[engine] === "string"
              ? nothing[engine]
              : expect.stringMatching(nothing[engine] as RegExp),
          );
        }
        expect(await probeRows()).toEqual(before);

        // A failed transaction is rolled back as a whole.
        if (engine !== "oracle") {
          const begin = {
            postgres: "BEGIN",
            mysql: "START TRANSACTION",
            sqlite: "BEGIN",
            mssql: "BEGIN TRANSACTION",
          }[engine];
          const failedTransaction = await execute(
            [
              begin,
              insert(164),
              insert(163, "dup"),
              insert(165),
              "COMMIT",
            ].join(separator),
          );
          expect(failedTransaction.data.outcome, failedTransaction.text).toBe(
            "failed",
          );
          expect(
            String(failedTransaction.data.note ?? failedTransaction.data.error),
          ).toMatch(
            engine === "postgres"
              ? /PostgreSQL rolled back/
              : /Nothing took effect/,
          );
          expect(await probeRows()).toEqual(before);
        }

        // Committed work then an error: partial, with the database's text.
        const committed = await execute(
          (engine === "mysql" || engine === "mssql"
            ? [insert(166), insert(163, "dup"), insert(167)]
            : engine === "sqlite"
              ? ["BEGIN", insert(166), "COMMIT", insert(163, "dup")]
              : [insert(166), "COMMIT", insert(163, "dup")]
          ).join(separator),
        );
        expect(committed.data.outcome, committed.text).toBe("partial");
        expect(committed.data.databaseError, committed.text).toMatch(
          {
            postgres: /duplicate key value violates unique constraint/,
            mysql: /^Duplicate entry '163' for key/,
            sqlite: /^UNIQUE constraint failed/,
            mssql:
              /^Msg 2627, Level 14, Line 1: Violation of PRIMARY KEY constraint/,
            oracle: /^ORA-00001: unique constraint/,
          }[engine],
        );
        expect(String(committed.data.error)).not.toMatch(/is not shown here/);
        expect(await probeRows()).toEqual([...before, "166:kept"].sort());
      } finally {
        await native.exec(
          `DELETE FROM ${probe()} WHERE id BETWEEN 163 AND 167`,
        );
      }
    });

    if (engine === "postgres" || engine === "mysql") {
      it("accepts a backslash in a plain string where the session settles its meaning", async () => {
        answer = async () => true;
        try {
          const reply = await execute(
            `INSERT INTO ${probe()} (id, note) VALUES (168, 'a\\b')`,
          );
          expect(reply.isError, reply.text).toBe(false);
          // PostgreSQL with standard_conforming_strings on keeps it; MySQL
          // without NO_BACKSLASH_ESCAPES reads \b as an escape.
          const [row] = await native.rows(
            `SELECT note FROM ${probe()} WHERE id = 168`,
          );
          expect(String(row?.note)).toBe(
            engine === "postgres" ? "a\\b" : "a\b",
          );
        } finally {
          await native.exec(`DELETE FROM ${probe()} WHERE id = 168`);
        }
      });
    }

    if (engine === "postgres") {
      it("reports a statement PostgreSQL could not parse as rolled back", async () => {
        answer = async () => true;
        const reply = await execute("SELEKT 1");
        expect(reply.data).toMatchObject({
          outcome: "failed",
          error: expect.stringMatching(/syntax error/),
          note: expect.stringMatching(/PostgreSQL rolled back/),
        });
      });
    }

    if (engine === "mssql") {
      it("returns SQL Server's error number and text, and says what SQL Server did not count", async () => {
        answer = async () => true;
        const thrown = await execute("THROW 50001, N'explicit THROW probe', 1");
        expect(thrown.data).toMatchObject({
          outcome: "failed",
          databaseError: "Msg 50001, Level 16, Line 1: explicit THROW probe",
        });
        // A session option before a rejected statement changed no data.
        await native.exec(
          `INSERT INTO ${probe()} (id, note) VALUES (169, 'existing')`,
        );
        try {
          const optionThenError = await execute(
            `SET NOCOUNT ON; INSERT INTO ${probe()} (id, note) VALUES (169, 'dup')`,
          );
          expect(optionThenError.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(/Nothing took effect/),
          });
        } finally {
          await native.exec(`DELETE FROM ${probe()} WHERE id = 169`);
        }
        const noCount = await execute(
          `SET NOCOUNT ON; UPDATE ${probe()} SET note = note WHERE id = -1`,
        );
        expect(noCount.isError, noCount.text).toBe(false);
        expect(noCount.data).not.toHaveProperty("affectedRows");
        expect(noCount.data.notes).toEqual([
          expect.stringMatching(
            /^affectedRows is left out: SQL Server reported no row count/,
          ),
        ]);
      });
    }

    if (engine === "oracle") {
      it("classifies Oracle's errors and a PL/SQL block that committed before failing", async () => {
        answer = async () => true;
        const ddl = profile.qualified("mcp_write_probe_ora");
        const before = await probeRows();
        try {
          const tooLong = await execute(
            `INSERT INTO ${probe()} (ID, NOTE) VALUES (170, '${"x".repeat(60)}')`,
          );
          expect(tooLong.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(/^ORA-12899: value too large/),
            note: "The database reported this error. Nothing took effect: Oracle rolled the statement back, and nothing ran before it.",
          });
          const missingSequence = await execute(
            `INSERT INTO ${probe()} (ID, NOTE) VALUES (mcp_no_such_seq.NEXTVAL, 'x')`,
          );
          expect(missingSequence.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(/^ORA-02289: sequence does not exist/),
          });
          const notBound = await execute(
            `INSERT INTO ${probe()} (ID, NOTE) VALUES (171, 'x') RETURNING ID INTO :x`,
          );
          expect(notBound.data).toEqual({
            outcome: "failed",
            error: expect.stringMatching(
              /^The statement was not sent: it has bind placeholders/,
            ),
          });
          const block = await execute(
            `BEGIN INSERT INTO ${probe()} (ID, NOTE) VALUES (172, 'block'); COMMIT; INSERT INTO ${probe()} (ID, NOTE) VALUES (172, 'dup'); END;`,
          );
          // Nothing shows what the block committed: its outcome is unknown.
          expect(block.data).toMatchObject({
            outcome: "unknown",
            error: expect.stringMatching(
              /The failing PL\/SQL block or procedure call may have committed work of its own/,
            ),
            databaseError: expect.stringMatching(/^ORA-00001/),
          });
          expect(await probeRows()).toEqual([...before, "172:block"].sort());
          const afterDdl = await execute(
            [
              `CREATE TABLE ${ddl} (ID NUMBER)`,
              `INSERT INTO ${probe()} (ID, NOTE) VALUES (173, 'after ddl')`,
              `INSERT INTO ${probe()} (ID, NOTE) VALUES (172, 'dup')`,
            ].join(";\n"),
          );
          expect(afterDdl.data).toMatchObject({
            outcome: "partial",
            error: expect.stringMatching(
              /Statement 1 \(CREATE\) was the last to commit \(DDL commits on its own\): the work committed up to it stays\. RapiDB rolled back the uncommitted work after it\./,
            ),
          });
          expect(await probeRows()).toEqual([...before, "172:block"].sort());
        } finally {
          await native.exec(tables.drop(ddl));
          await native.exec(
            `DELETE FROM ${probe()} WHERE ID BETWEEN 170 AND 173`,
          );
        }
      });
    }

    if (engine === "postgres" || engine === "mysql") {
      it("reads a view whose function writes inside a read-only transaction through read_table, and as before in the Table Viewer", async () => {
        answer = async () => true;
        const before = await probeState();
        const fn = profile.qualified("mcp_write_probe_fn");
        const view = profile.qualified("mcp_write_probe_view");
        if (engine === "postgres") {
          await native.exec(
            `CREATE OR REPLACE FUNCTION ${fn}() RETURNS integer LANGUAGE plpgsql VOLATILE AS $$ BEGIN INSERT INTO ${probe()} (id, note) VALUES (80, 'written by a read'); RETURN 1; END $$`,
          );
        } else {
          await asMysqlRoot(
            `CREATE FUNCTION ${fn}() RETURNS INT DETERMINISTIC MODIFIES SQL DATA BEGIN INSERT INTO ${probe()} (id, note) VALUES (80, 'written by a read'); RETURN 1; END`,
          );
        }
        await native.exec(`CREATE VIEW ${view} AS SELECT ${fn}() AS x`);
        try {
          const reply = await stack.call("read_table", {
            connectionId: `${writable.id}-read`,
            database: profile.database,
            schema: profile.schema,
            table: profile.name("mcp_write_probe_view"),
            includeTotalCount: true,
          });

          expect(reply.isError, reply.text).toBe(true);
          expect(String(reply.data.error)).toMatch(/read.only transaction/i);
          expect(await probeRows()).not.toContain("80:written by a read");

          // The Table Viewer reads without a read-only transaction.
          const { TableReadService } = await import(
            "../../../src/extension/table/tableReadService"
          );
          const page = await new TableReadService(stack.manager).getPage(
            `${writable.id}-read`,
            profile.database,
            profile.schema,
            profile.name("mcp_write_probe_view"),
            1,
            10,
            [],
            null,
            true,
          );
          expect(page.rows).toHaveLength(1);
          expect(await probeRows()).toContain("80:written by a read");
        } finally {
          await native.exec(`DROP VIEW IF EXISTS ${view}`);
          if (engine === "postgres") {
            await native.exec(`DROP FUNCTION IF EXISTS ${fn}()`);
          } else {
            await asMysqlRoot(`DROP FUNCTION IF EXISTS ${fn}`);
          }
          await native.exec(`DELETE FROM ${probe()} WHERE id = 80`);
        }
        expect(await probeState()).toBe(before);
      });
    }

    it("refreshes the schema after a DDL write", async () => {
      answer = async () => true;
      asked.length = 0;
      const refreshed: Array<string | undefined> = [];
      const subscription = stack.manager.onDidRefreshSchemas((id) =>
        refreshed.push(id),
      );
      try {
        const reply = await execute(`CREATE TABLE ${ddlProbe()} (id INT)`);

        expect(reply.isError, reply.text).toBe(false);
        expect(reply.data).toMatchObject({
          outcome: "applied",
          schemaRefreshed: true,
        });
        // DDL has no row count: none is reported, and the answer says so.
        expect(reply.data).not.toHaveProperty("affectedRows");
        expect(reply.data.notes).toEqual([
          expect.stringMatching(/^affectedRows is left out: .* It is not 0\.$/),
        ]);
        expect(asked[0]?.mayChangeSchema).toBe(true);
        expect(refreshed).toContain(writable.id);
        const objects = await native.rows(profile.nativeObjects);
        expect(objects.map((row) => String(row.name).toLowerCase())).toContain(
          "mcp_write_probe_ddl",
        );
      } finally {
        subscription.dispose();
      }
    });

    if (tables.slowInsert) {
      const slowInsert = tables.slowInsert;
      it("reports a write that timed out after it was sent as outcome unknown", async () => {
        answer = async () => true;
        stack.store.setTimeoutSettings({ dbOperationTimeoutSeconds: 2 });
        try {
          const reply = await execute(slowInsert(probe(), 3, 6));

          expect(reply.isError).toBe(true);
          expect(reply.data).toEqual({
            outcome: "unknown",
            error: expect.stringMatching(
              /^Outcome unknown: check the database\./,
            ),
            ...(engine === "oracle" ? { schemaRefreshed: true } : {}),
          });
          expect(reply.elapsedMs).toBeLessThan(6_000);
        } finally {
          stack.store.setTimeoutSettings({});
        }
      }, 60_000);
    } else {
      it.skip("reports a write that timed out after it was sent as outcome unknown [N/A: the engine cannot wait]", () =>
        undefined);
    }
  });
}
