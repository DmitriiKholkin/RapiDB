import { createHash } from "node:crypto";
import { createRequire } from "node:module";

// better-sqlite3 has no type declarations in this repo; it is loaded the way the
// extension loads it, and typed here for what the checks use.
interface SqliteStatement {
  all(): unknown[];
}
interface SqliteHandle {
  prepare(sql: string): SqliteStatement;
  exec(sql: string): void;
  close(): void;
}
const SqliteDatabase = createRequire(import.meta.url)("better-sqlite3") as new (
  filePath: string,
) => SqliteHandle;

import * as mssql from "mssql";
import * as mysql from "mysql2/promise";
import oracledb from "oracledb";
import { Client as PgClient } from "pg";

/**
 * Direct access to the databases through each engine's own client, with no
 * RapiDB code in between. The MCP answers are compared against these.
 */
export type SqlEngineId = "postgres" | "mysql" | "mssql" | "oracle" | "sqlite";

export interface NativeSql {
  engine: SqlEngineId;
  /** Rows as plain objects, keys lower-cased. */
  rows(sql: string): Promise<Array<Record<string, unknown>>>;
  /** Runs one statement; resolves to the error message, or null on success. */
  tryExec(sql: string): Promise<string | null>;
  /** Runs one statement and commits it; throws on failure. */
  exec(sql: string): Promise<void>;
  close(): Promise<void>;
}

export const NATIVE_TARGETS = {
  postgres: {
    host: "127.0.0.1",
    port: 5432,
    user: "db_admin",
    password: "pg_pass123",
    database: "rapidb_pg_db",
    schema: "rapidb_test",
  },
  mysql: {
    host: "127.0.0.1",
    port: 3306,
    user: "mysql_user",
    password: "mysql_pass123",
    database: "rapidb_mysql_db",
  },
  mssql: {
    host: "127.0.0.1",
    port: 1433,
    user: "rapidb_test_user",
    password: "mssql_pass123",
    database: "rapidb_mssql_db",
    schema: "rapidb_test",
  },
  oracle: {
    user: "oracle_test_user",
    password: "oracle_pass123",
    connectString: "127.0.0.1:1521/FREEPDB1",
    schema: "ORACLE_TEST_USER",
  },
} as const;

function lowerKeys(row: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(row).map(([key, value]) => [key.toLowerCase(), value]),
  );
}

export async function openNative(engine: SqlEngineId): Promise<NativeSql> {
  switch (engine) {
    case "postgres": {
      const target = NATIVE_TARGETS.postgres;
      const client = new PgClient({
        host: target.host,
        port: target.port,
        user: target.user,
        password: target.password,
        database: target.database,
      });
      await client.connect();
      return {
        engine,
        async rows(sql) {
          const result = await client.query(sql);
          return result.rows.map((row) => lowerKeys(row));
        },
        async tryExec(sql) {
          try {
            await client.query(sql);
            return null;
          } catch (error) {
            return (error as Error).message;
          }
        },
        async exec(sql) {
          await client.query(sql);
        },
        async close() {
          await client.end().catch(() => undefined);
        },
      };
    }
    case "mysql": {
      const target = NATIVE_TARGETS.mysql;
      const connection = await mysql.createConnection({
        host: target.host,
        port: target.port,
        user: target.user,
        password: target.password,
        database: target.database,
        supportBigNumbers: true,
        bigNumberStrings: true,
      });
      return {
        engine,
        async rows(sql) {
          const [rows] = await connection.query(sql);
          return (rows as Array<Record<string, unknown>>).map((row) =>
            lowerKeys(row),
          );
        },
        async tryExec(sql) {
          try {
            await connection.query(sql);
            return null;
          } catch (error) {
            return (error as Error).message;
          }
        },
        async exec(sql) {
          await connection.query(sql);
        },
        async close() {
          await connection.end().catch(() => undefined);
        },
      };
    }
    case "mssql": {
      const target = NATIVE_TARGETS.mssql;
      const pool = await new mssql.ConnectionPool({
        server: target.host,
        port: target.port,
        user: target.user,
        password: target.password,
        database: target.database,
        options: { encrypt: true, trustServerCertificate: true },
      }).connect();
      return {
        engine,
        async rows(sql) {
          const result = await pool.request().query(sql);
          return result.recordset.map((row) =>
            lowerKeys(row as Record<string, unknown>),
          );
        },
        async tryExec(sql) {
          try {
            await pool.request().query(sql);
            return null;
          } catch (error) {
            return (error as Error).message;
          }
        },
        async exec(sql) {
          await pool.request().query(sql);
        },
        async close() {
          await pool.close().catch(() => undefined);
        },
      };
    }
    case "oracle": {
      const target = NATIVE_TARGETS.oracle;
      oracledb.fetchAsString = [oracledb.CLOB];
      const connection = await oracledb.getConnection({
        user: target.user,
        password: target.password,
        connectString: target.connectString,
      });
      return {
        engine,
        async rows(sql) {
          const result = await connection.execute<Record<string, unknown>>(
            sql,
            {},
            { outFormat: oracledb.OUT_FORMAT_OBJECT },
          );
          return (result.rows ?? []).map((row) => lowerKeys(row));
        },
        async tryExec(sql) {
          try {
            await connection.execute(sql, {}, { autoCommit: false });
            await connection.rollback();
            return null;
          } catch (error) {
            await connection.rollback().catch(() => undefined);
            return (error as Error).message;
          }
        },
        async exec(sql) {
          await connection.execute(sql, {}, { autoCommit: true });
        },
        async close() {
          await connection.close().catch(() => undefined);
        },
      };
    }
    case "sqlite": {
      throw new Error(
        "SQLite is opened by openNativeSqlite with the file path.",
      );
    }
  }
}

export function openNativeSqlite(filePath: string): NativeSql {
  const db = new SqliteDatabase(filePath);
  return {
    engine: "sqlite",
    async rows(sql) {
      return db.prepare(sql).all() as Array<Record<string, unknown>>;
    },
    async tryExec(sql) {
      try {
        db.exec(sql);
        return null;
      } catch (error) {
        return (error as Error).message;
      }
    },
    async exec(sql) {
      db.exec(sql);
    },
    async close() {
      db.close();
    },
  };
}

/** Canonical text of one cell, the same for every engine's value types. */
export function canonicalCell(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean") return value ? "1" : "0";
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return `0x${value.toString("hex")}`;
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

/** Hash of every row of a table, independent of row order and of MCP. */
export function fingerprintRows(rows: Array<Record<string, unknown>>): string {
  const lines = rows
    .map((row) =>
      JSON.stringify(
        Object.keys(row)
          .sort()
          .map((key) => [key, canonicalCell(row[key])]),
      ),
    )
    .sort();
  return createHash("sha256")
    .update(`${rows.length}\n${lines.join("\n")}`)
    .digest("hex");
}

export function sqlQuote(engine: SqlEngineId, identifier: string): string {
  switch (engine) {
    case "mysql":
      return `\`${identifier.replace(/`/g, "``")}\``;
    case "mssql":
      return `[${identifier.replace(/]/g, "]]")}]`;
    default:
      return `"${identifier.replace(/"/g, '""')}"`;
  }
}

/** The fixture table as the native client names it. */
export function nativeTableName(engine: SqlEngineId, logical: string): string {
  switch (engine) {
    case "postgres":
      return `${sqlQuote(engine, "rapidb_test")}.${sqlQuote(engine, logical)}`;
    case "mysql":
      return `${sqlQuote(engine, "rapidb_mysql_db")}.${sqlQuote(engine, logical)}`;
    case "mssql":
      return `${sqlQuote(engine, "rapidb_test")}.${sqlQuote(engine, logical)}`;
    case "oracle":
      return logical.toUpperCase();
    case "sqlite":
      return `main.${sqlQuote(engine, logical)}`;
  }
}

export const FIXTURE_LOGICAL_TABLES = [
  "fixture_rows",
  "parent_records",
  "child_records",
  "composite_links",
  "exact_numeric_samples",
  "pagination_rows",
  "export_rows",
  "transaction_probe",
] as const;
