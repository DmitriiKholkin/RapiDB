import type { ConnectionType } from "../../shared/connectionTypes";
import type { QueryEditorSqlDialect } from "../../shared/webviewContracts";
import type { ConnectionManager } from "../connectionManager";
import { splitRedisStatements, tokenizeRedisCommand } from "../dbDrivers/redis";
import {
  decideReadOnlyQueryExecution,
  findServerFileAccess,
  findUncheckedSqlTextCall,
  mayChangeDatabaseSchema,
} from "./readOnlyGuards";
import { applyHardCapToSqlQuery } from "./sqlHardCap";
import { hasExecutableMysqlComment } from "./sqlStatementScan";

export const MSSQL_READ_ONLY_ENFORCEMENT_MESSAGE =
  "[RapiDB] Read-only MSSQL queries require database-enforced read permissions; client-side SQL classification is not sufficient.";
export const MYSQL_EXECUTABLE_COMMENT_MESSAGE =
  "[RapiDB] MySQL/MariaDB executable comments are blocked because the server executes their contents. Remove the `/*!...*/` or `/*M!...*/` wrapper and run the intended statement explicitly.";

type QueryPreflightConnectionManager = {
  getConnection?: ConnectionManager["getConnection"];
  getDriverCapabilities?: ConnectionManager["getDriverCapabilities"];
  getDriver?: ConnectionManager["getDriver"];
};

export interface QueryPreflightOptions {
  /** Apply the read-only rules even when the connection is not read-only. */
  forceReadOnly?: boolean;
  /**
   * Also refuse SQL that reads or writes files of the database server host
   * or returns the path of the open SQLite file.
   */
  refuseServerFileAccess?: boolean;
  /**
   * Also refuse PostgreSQL extension functions that run SQL passed to them
   * as text and that read-only mode itself allows (pgRouting).
   */
  refuseUncheckedSqlText?: boolean;
  /** Refuse Redis KEYS in MCP; the query editor keeps its own command list. */
  refuseRedisKeys?: boolean;
}

// The engines whose free-form queries can run at all under read-only rules.
const SERVER_FILE_ACCESS_DIALECTS: Readonly<
  Partial<Record<ConnectionType, QueryEditorSqlDialect>>
> = {
  pg: "postgresql",
  mysql: "mysql",
  sqlite: "sqlite",
};

const SCHEMA_DIALECT_BY_CONNECTION_TYPE: Readonly<
  Record<ConnectionType, QueryEditorSqlDialect>
> = {
  pg: "postgresql",
  mysql: "mysql",
  sqlite: "sqlite",
  mssql: "transactsql",
  oracle: "plsql",
  mongodb: "sql",
  redis: "sql",
  elasticsearch: "sql",
  dynamodb: "sql",
};

/** Whether running the query may change what the schema explorer shows. */
export function mayQueryChangeSchema(
  connectionManager: QueryPreflightConnectionManager,
  connectionId: string,
  queryText: string,
): boolean {
  const capabilities = connectionManager.getDriverCapabilities?.(connectionId);
  const type = connectionManager.getConnection?.(connectionId)?.type;
  return (
    capabilities?.schemaMutationGuard?.(queryText) ??
    mayChangeDatabaseSchema(
      queryText,
      capabilities?.editorPresentation?.sqlDialect ??
        (type ? SCHEMA_DIALECT_BY_CONNECTION_TYPE[type] : "sql"),
    )
  );
}

function serverFileAccessMessage(access: string): string {
  return `[RapiDB] Queries that use ${access} are not available here: it reads or writes files of the database server host or reveals where the database is stored.`;
}

function uncheckedSqlTextMessage(call: string): string {
  return `[RapiDB] Queries that use ${call} are not available here: it runs SQL passed to it as text, which cannot be checked.`;
}

export interface BoundedQuery {
  queryText: string;
  hardCapProbeLimit: number;
  driverBounded: boolean;
}

export function isQueryExecutionReadOnly(
  connectionManager: QueryPreflightConnectionManager,
  connectionId: string,
  options: QueryPreflightOptions = {},
): boolean {
  return (
    options.forceReadOnly === true ||
    connectionManager.getConnection?.(connectionId)?.readOnly === true
  );
}

/**
 * The guards every free-form query passes before it reaches a driver, and
 * again once the driver is connected. Returns the reason it must not run.
 */
export function getQueryExecutionBlockReason(
  connectionManager: QueryPreflightConnectionManager,
  connectionId: string,
  queryText: string,
  options: QueryPreflightOptions = {},
): string | undefined {
  const connection = connectionManager.getConnection?.(connectionId);
  if (connection?.type === "mysql" && hasExecutableMysqlComment(queryText)) {
    return MYSQL_EXECUTABLE_COMMENT_MESSAGE;
  }
  const readOnlyDecision = decideReadOnlyQueryExecution(
    connectionManager,
    connectionId,
    queryText,
    options,
  );
  if (!readOnlyDecision.allowed) {
    return readOnlyDecision.reason;
  }
  if (options.refuseRedisKeys && connection?.type === "redis") {
    try {
      for (const statement of splitRedisStatements(queryText)) {
        const command = tokenizeRedisCommand(statement)[0];
        if (typeof command === "string" && command.toUpperCase() === "KEYS") {
          return "Redis KEYS is refused in run_query because it can block the server. Use SCAN <cursor> MATCH <pattern> COUNT <n> instead, if the Redis ACL allows it.";
        }
      }
    } catch {
      return "The Redis query could not be parsed.";
    }
  }
  if (
    connection?.type === "mssql" &&
    isQueryExecutionReadOnly(connectionManager, connectionId, options)
  ) {
    return MSSQL_READ_ONLY_ENFORCEMENT_MESSAGE;
  }
  const fileAccessDialect =
    options.refuseServerFileAccess === true && connection
      ? SERVER_FILE_ACCESS_DIALECTS[connection.type]
      : undefined;
  if (fileAccessDialect) {
    const access = findServerFileAccess(queryText, fileAccessDialect);
    if (access) return serverFileAccessMessage(access);
  }
  if (options.refuseUncheckedSqlText === true && connection?.type === "pg") {
    const call = findUncheckedSqlTextCall(queryText, "postgresql");
    if (call) return uncheckedSqlTextMessage(call);
  }
  return undefined;
}

/**
 * Bounds a query to `rowLimit` rows plus one probe row that detects
 * truncation: by rewriting the SQL, or by a cap the driver enforces itself.
 */
export function boundQueryToRowLimit(
  connectionManager: QueryPreflightConnectionManager,
  connectionId: string,
  queryText: string,
  rowLimit: number,
): BoundedQuery | { error: string } {
  const hardCapProbeLimit = rowLimit + 1;
  const driverBounded =
    connectionManager.getDriverCapabilities?.(connectionId)
      ?.boundedQueryResults === true;
  const rewrite = driverBounded
    ? { queryText }
    : applyHardCapToSqlQuery(
        queryText,
        connectionManager.getConnection?.(connectionId)?.type,
        hardCapProbeLimit,
      );
  if ("error" in rewrite && rewrite.error) {
    return { error: rewrite.error };
  }
  return { queryText: rewrite.queryText, hardCapProbeLimit, driverBounded };
}

export type QueryPreflightResult =
  | ({ ok: true } & BoundedQuery)
  | { ok: false; error: string };

export function preflightQuery(
  connectionManager: QueryPreflightConnectionManager,
  connectionId: string,
  queryText: string,
  rowLimit: number,
  options: QueryPreflightOptions = {},
): QueryPreflightResult {
  const blockReason = getQueryExecutionBlockReason(
    connectionManager,
    connectionId,
    queryText,
    options,
  );
  if (blockReason) {
    return { ok: false, error: blockReason };
  }
  const bounded = boundQueryToRowLimit(
    connectionManager,
    connectionId,
    queryText,
    rowLimit,
  );
  if ("error" in bounded) {
    return { ok: false, error: bounded.error };
  }
  return { ok: true, ...bounded };
}
