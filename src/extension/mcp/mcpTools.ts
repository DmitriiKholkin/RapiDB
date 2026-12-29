import { basename } from "node:path";
import {
  type ConnectionConfig,
  isConnectionTlsEnabled,
  resolveConnectionTlsMode,
} from "../../shared/connectionConfig";
import { DB_OBJECT_KINDS, type DbObjectKind } from "../../shared/dbObjectKinds";
import { resolveMongoDatabaseName } from "../../shared/mongoDatabase";
import { normalizeNumericToken } from "../../shared/numericNormalization";
import { isPostgresQueryDatabase } from "../../shared/postgresQueryDatabase";
import { getConfiguredRedisDatabaseName } from "../../shared/redisDatabase";
import {
  isRedisBinaryCollectionValueSnapshot,
  isRedisBinaryValueSnapshot,
  isRedisNotLoadedValueSnapshot,
  isRedisOversizedValueSnapshot,
} from "../../shared/redisValueSnapshot";
import { REDIS_READ_BUDGET } from "../../shared/safetyContracts";
import type {
  ColumnTypeMeta,
  FilterExpression,
  FilterOperator,
  QueryColumnMeta,
} from "../../shared/tableTypes";
import type { QueryEditorSqlDialect } from "../../shared/webviewContracts";
import type { ConnectionManager } from "../connectionManager";
import { runWithMetadataCancellation } from "../dbDrivers/metadataCancellation";
import { isMutationNotExecutedError } from "../dbDrivers/mutationExecutionState";
import {
  isQueryBatchRolledBack,
  isQueryNotSent,
  type OpenTransactionRollback,
  openTransactionRollbackOf,
  queryNoEffectReason,
  reportedQueryErrorOf,
} from "../dbDrivers/queryErrorOutcome";
import type { RedisStatementReply } from "../dbDrivers/redis";
import {
  REDIS_ALL_KEYS_TABLE,
  REDIS_EMPTY_PREFIX_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
} from "../dbDrivers/redisKeyspace";
import {
  isRequestRefusal,
  requestRefusalMessage,
} from "../dbDrivers/requestRefusal";
import { splitSqlFilterList } from "../dbDrivers/sqlFilterPrelude";
import { isSqliteStoredTextTemporalOperand } from "../dbDrivers/sqliteCore";
import { sqliteFileIdentity } from "../dbDrivers/sqliteFileIdentity";
import { DriverTimeoutError } from "../dbDrivers/timeout";
import {
  type ColumnTypeMetaList,
  colKey,
  type DriverTableSectionKind,
  type IDBDriver,
  type QueryResult,
  type QueryWriteReport,
  statementResultSetsOf,
} from "../dbDrivers/types";
import { lazy } from "../lazyModules";
import { loadConnectionRootCatalog } from "../schema/schemaLoaders";
import { validateFilterExpressions } from "../table/filterSql";
import { TableReadService } from "../table/tableReadService";
import {
  CONNECTION_CHECK_TIMEOUT_SECONDS,
  ConnectionLossError,
  classifyConnectionLoss,
  connectionLossSummary,
} from "../utils/connectionLoss";
import { redactDiagnosticText } from "../utils/diagnosticRedaction";
import { normalizeUnknownError } from "../utils/errorHandling";
import { mssqlSnapshotDisplay } from "../utils/exportValueFormat";
import { logger } from "../utils/logger";
import { splitMySQLScript } from "../utils/mysqlScriptSplit";
import { oracleReadHasReferences } from "../utils/oracleReadBinding";
import { mayQueryChangeSchema, preflightQuery } from "../utils/queryPreflight";
import {
  type FormattedQueryResultSet,
  formatQueryResult,
} from "../utils/queryResultFormatting";
import {
  callsSqlRoutine,
  describeUnclassifiableSql,
  mayControlTransactions,
  mayRunSchemaChangingCode,
  UNRECOGNIZED_READ_HINT,
} from "../utils/readOnlyGuards";
import { singleReadOnlySelect } from "../utils/singleReadOnlySelect";
import { sqliteRuntimeInstallNeedsConsent } from "../utils/sqliteInstaller";
import { splitSQLiteScript } from "../utils/sqliteScriptSplit";
import {
  SESSION_BACKSLASH_MESSAGE,
  scanSqlForCap,
} from "../utils/sqlStatementScan";
import {
  boundErrorText,
  describeConnectionFailure,
  describeDatabaseReportedError,
  describeHiddenDatabaseError,
  describeWriteItemError,
  isDatabaseTimeLimit,
  MCP_ERROR_TEXT_CHARS,
  MCP_GENERIC_ERROR_MESSAGE,
  McpToolError,
  WRITE_CONFIRMATION_BUSY,
} from "./mcpErrors";
import { MCP_LIMITS, type McpLimits, maxReadOffset } from "./mcpLimits";
import {
  describeNumberList,
  encodeResponse,
  fitItems,
  fitNotes,
  formatBytes,
  McpByteBudget,
  McpMarkerCell,
  McpResponseTooLargeError,
  type ShapedRows,
  shapeRows,
  truncateText,
} from "./mcpResultShaping";
import {
  isAnonymousSQLiteDatabase,
  type McpDriverLease,
  McpSqliteSessionEndedError,
  McpSqliteSessions,
  type McpSqliteSessionsOptions,
} from "./mcpSqliteSessions";
import {
  getMcpWriteConfirmation,
  getMcpWriteNotRunNotice,
} from "./mcpWriteConfirmation";
import {
  loneSurrogateRefusal,
  type McpParsedWrite,
  parseNonSqlWrite,
} from "./mcpWriteOperations";

export { McpToolError } from "./mcpErrors";

export type McpConnectionManager = Pick<
  ConnectionManager,
  | "getConnections"
  | "getConnection"
  | "isConnectionExposedToMcp"
  | "isConnected"
  | "connectTo"
  | "getDriver"
  | "getDriverForQuery"
  | "getQueryTargetSessionKey"
  | "getAutomaticReconnectBlockReason"
  | "getDriverCapabilities"
  | "getDriverEntityManifest"
  | "getConnectionDiagnosticContext"
  | "addToHistory"
  | "refreshSchemaCache"
  | "getConnectionLoss"
  | "checkConnection"
  | "isConnectionWritableByMcp"
  | "getConnectionSessionGeneration"
  | "getDriverTimeoutSettings"
  | "onDidChangeConnections"
  | "onDidChangeConnectionSession"
  | "registerConnectionReleaseParticipant"
>;

type McpTableReader = Pick<TableReadService, "getColumns" | "getPage">;

export interface McpToolServiceOptions {
  connectionManager: McpConnectionManager;
  limits?: McpLimits;
  createTableReader?: (
    driver: IDBDriver,
    connection: ConnectionConfig,
  ) => McpTableReader;
  connectNeedsUser?: (connection: ConnectionConfig) => string | undefined;
  createSqliteDriver?: McpSqliteSessionsOptions["createDriver"];
}

export interface McpToolOutcome {
  isError: boolean;
  text: string;
}

export interface McpFilterInput {
  column: string;
  operator: FilterOperator;
  value?: string | string[];
}

export interface McpTableTarget {
  connectionId: string;
  database: string;
  schema: string;
  table: string;
}

export interface McpListInput {
  nameContains?: string;
  offset?: number;
}

export interface McpListObjectsInput extends McpListInput {
  connectionId: string;
  database: string;
  schema: string;
  type?: DbObjectKind;
}

export interface McpReadTableInput extends McpTableTarget {
  page?: number;
  offset?: number;
  pageSize?: number;
  columns?: string[];
  sort?: { column: string; direction?: "asc" | "desc" };
  filters?: McpFilterInput[];
  includeTotalCount?: boolean;
  valueOffset?: number;
}

export interface McpRunQueryInput {
  connectionId: string;
  query: string;
  database?: string;
  maxRows?: number;
}

export interface McpExecuteWriteInput {
  connectionId: string;
  statement: string;
  database?: string;
  reason?: string;
}

export interface McpWriteAuthority {
  isCurrent(): boolean;
}

interface McpFailureContext {
  error: unknown;
  timeoutMessage: string | undefined;
  cancelled: boolean;
  connectionId: string | undefined;
  sessionEnded: boolean;
  startedAt: number;
}

interface LostConnectionLookup {
  since: number;
  cancelled: boolean;
  driverDidNotAnswer: boolean;
}

interface McpCall {
  signal: AbortSignal;
  cancelledByClient(): boolean;
  deadline: number;
  acquireSlot(): Promise<void>;
  session?: McpSession;
  wait<T>(operation: Promise<T>): Promise<T>;
  metadata<T>(run: () => Promise<T>): Promise<T>;
  limit(ms: number, message: string): void;
  leases: McpDriverLease[];
  writeSent?: boolean;
}

interface McpSession {
  connection: ConnectionConfig;
  driver: IDBDriver;
  isCurrent(): boolean;
  shared: boolean;
}

interface ShapedResultSets {
  resultSets: ShapedResultSet[];
  returnedRows: number;
  payload: Record<string, unknown> & {
    responseMetadata?: Record<string, unknown>[];
    truncated?: boolean;
    truncationReasons?: string[];
  };
}

interface ShapedResultSet {
  columns: string[];
  rows: unknown[][];
  rowCount: number;
  truncated: boolean;
  truncationReasons?: string[];
}

interface McpWriteProgress {
  sent?: boolean;
  reason?: string;
}

interface McpConfirmedWrite {
  input: McpExecuteWriteInput;
  connection: ConnectionConfig;
  sessionKey: string;
  file?: string;
  changesSchema: boolean;
  progress: McpWriteProgress;
  assertValid(): void;
  sessionChangedError(): McpToolError;
}

interface McpCallResult {
  payload: Record<string, unknown>;
  text?: string;
  rows?: number;
  isError?: boolean;
  logNote?: string;
}

const SESSION_CHANGED_MESSAGE =
  "The connection changed while the request was running. Retry the request.";
const READ_TABLE_HINT =
  " Use the read_table tool to read table data on this connection.";
const IN_MEMORY_SQLITE_MESSAGE =
  "run_query is not available for in-memory SQLite databases: a statement that runs too long can only be stopped by ending the SQLite process, which would destroy the database.";
const SECTION_UNAVAILABLE = "could not be read";
const DATABASE_TIME_LIMIT_MESSAGE =
  "The operation ran into the time limit set for it in the request (maxTimeMS) before it finished.";
const DRIVER_LIMIT_REASON =
  "The database driver returned only part of the result, at a limit of its own.";
const KNOWN_DATABASES_TTL_MS = 30_000;
const SAMPLED_COLUMN_ENGINES: ReadonlySet<ConnectionConfig["type"]> = new Set([
  "mongodb",
  "dynamodb",
]);
const NON_UNIQUE_ORDER_NOTE =
  "RapiDB cannot confirm this order is unique. Following nextOffset or page numbers can repeat or skip rows unless the data is unchanged and the effective order is unique.";
const REDIS_MARKER_OFFSET_NOTE =
  "A RedisValueTooLarge, RedisValueNotLoaded or RedisValueUnavailable marker is returned whole: it stands for a value read_table did not read, so valueOffset does not apply to it. Read such a value with run_query (GETRANGE, LRANGE, HSCAN, SSCAN, ZSCAN or XRANGE), or retry a RedisValueNotLoaded row alone.";
const REDIS_NOT_LOADED_NOTE =
  "Some values are RedisValueNotLoaded(…) markers: this page's read budget ran out before they were read. Read such a row alone (eq on its key) or with a smaller pageSize.";
const OPERATOR_REFUSAL_HINT =
  " like matches the value as literal text anywhere in the column (no wildcards); eq and in match whole values where the column allows them.";
const LIKE_WILDCARD_LOOKALIKES = /[%*]/;
const LIKE_LITERAL_NOTE =
  "A like filter value contains % or *: like matches %, _ and * as literal characters, not wildcards, and already matches anywhere in the text. For an exact match use eq where the column offers it.";
const likeMatchesLiteralText = (column: { category?: string } | undefined) =>
  column?.category === "text";
function sqliteStoredTextFilterNotes(
  filters: readonly FilterExpression[],
  columns: readonly ColumnTypeMeta[],
): string[] {
  const notes: string[] = [];
  for (const filter of filters) {
    if (
      !("value" in filter) ||
      typeof filter.value !== "string" ||
      !["eq", "neq", "in"].includes(filter.operator)
    ) {
      continue;
    }
    const column = columns.find(({ name }) => name === filter.column);
    if (!column || column.valueSemantics === "boolean") continue;
    const numeric =
      column.category === "integer" ||
      column.category === "float" ||
      column.category === "decimal";
    const temporal =
      column.category === "date" ||
      column.category === "datetime" ||
      column.category === "time";
    if (!numeric && !temporal) continue;
    const parts =
      filter.operator === "in"
        ? splitSqlFilterList(filter.value)
        : [filter.value.trim()];
    const asText = parts.filter((part) =>
      numeric
        ? normalizeNumericToken(part) === null
        : isSqliteStoredTextTemporalOperand(
            column.category as "date" | "time" | "datetime",
            part,
          ),
    );
    if (asText.length === 0) continue;
    const matches =
      filter.operator === "neq"
        ? "so every row that does not hold exactly that text matches (a NULL never does)"
        : "so only rows holding exactly that text match";
    notes.push(
      `Column ${column.name} is ${column.nativeType || column.category}, but SQLite stores any type in a column that is not STRICT: ${truncateText(JSON.stringify(asText), ECHO_CHARS)} ${asText.length === 1 ? "was" : "were"} compared as stored text, not as ${numeric ? "a number" : "a date"}, ${matches}.`,
    );
  }
  return notes;
}
function oracleNumberKind(
  nativeType: string | undefined,
): "number" | "binary" | undefined {
  const type = nativeType?.trim().toUpperCase() ?? "";
  if (/^BINARY_(?:FLOAT|DOUBLE)$/.test(type)) return "binary";
  if (/^(?:NUMBER|INTEGER|INT|SMALLINT)(?:\s*\(.*\))?$/.test(type)) {
    return "number";
  }
  return undefined;
}
function oracleNumberCell(cell: unknown, kind: "number" | "binary"): unknown {
  if (typeof cell !== "string") return cell;
  const text = cell.trim();
  if (kind === "binary") {
    const value = Number(text);
    return text !== "" && Number.isFinite(value) && String(value) === text
      ? value
      : cell;
  }
  if (!/^-?\d+$/.test(text)) return cell;
  const value = Number(text);
  return Number.isSafeInteger(value) && String(value) === text ? value : cell;
}
function describeHitTotal(
  metadata: readonly Record<string, unknown>[] | undefined,
): string {
  const total = (metadata ?? [])
    .map((entry) => (entry.hits as { total?: unknown } | undefined)?.total)
    .find((value) => value !== undefined);
  if (typeof total === "number") return String(total);
  if (total !== null && typeof total === "object") {
    const { value, relation } = total as {
      value?: unknown;
      relation?: unknown;
    };
    if (typeof value === "number") {
      return relation === "gte" ? `at least ${value}` : String(value);
    }
  }
  return "unknown";
}
function redisScanCursors(
  replies: readonly RedisStatementReply[],
): Record<string, unknown>[] {
  return replies.flatMap(({ scan }, index) =>
    scan
      ? [
          {
            ...(replies.length > 1 ? { statement: index + 1 } : {}),
            cursor: scan.cursor,
          },
        ]
      : [],
  );
}
function describeCutRedisNames(command: string, rows: number[]): string {
  const one = rows.length === 1;
  const listed =
    rows.length > 10
      ? `${rows.slice(0, 10).join(", ")} and ${rows.length - 10} more`
      : one
        ? String(rows[0])
        : `${rows.slice(0, -1).join(", ")} and ${rows.at(-1)}`;
  const cut = `The name${one ? "" : "s"} in row${one ? "" : "s"} ${listed} (counting from 1) ${one ? "was" : "were"} cut to fit this response.`;
  const narrower = `A narrower MATCH pattern returns fewer names at a time, but a name too long for one cell stays cut there.`;
  return command === "SCAN"
    ? `${cut} To read ${one ? "it" : "them"} whole, use read_table with table set to a narrower prefix (the start shown up to one of its ":", or __rapidb:all-keys), columns ["key"], a like filter on key with a part of the start shown, and valueOffset. ${narrower}`
    : `${cut} To read ${one ? "it" : "them"} whole, read the key's value with read_table (eq on key) and valueOffset. ${narrower}`;
}
function settleRedisScanCursors(
  shaped: ShapedResultSets,
  sources: readonly Pick<FormattedQueryResultSet, "rows">[],
  replies: readonly RedisStatementReply[],
): string[] {
  const notes: string[] = [];
  const withheld = new Set<number>();
  for (const [index, { scan, set }] of replies.entries()) {
    if (!scan) continue;
    const statement = index + 1;
    const note = (sentence: string) =>
      notes.push(
        replies.length > 1
          ? `Statement ${statement}: ${sentence[0].toLowerCase()}${sentence.slice(1)}`
          : sentence,
      );
    const returned = shaped.resultSets[index];
    if (returned?.rowCount !== set.rows.length) {
      withheld.add(statement);
      const withheldNote = `Not every element of this ${scan.command} page is returned (maxRows or the response size budget), so its cursor is withheld: following it would skip the ones left out.`;
      const { countIgnored } = scan;
      note(
        countIgnored
          ? `${withheldNote} Redis returned the whole collection in this page (${countIgnored.elements} elements for COUNT ${countIgnored.count}): it ignores COUNT for small hashes, sets and sorted sets, so a smaller COUNT does not help. Split the elements with narrower MATCH patterns that together cover them all (such as ${scan.command} <key> 0 MATCH a*), or use a higher maxRows.`
          : `${withheldNote} Repeat the same ${scan.command} with the same input cursor and a smaller COUNT, or a higher maxRows.`,
      );
      continue;
    }
    if (
      shaped.payload.responseMetadata?.some(
        (entry) => (entry.statement ?? 1) === statement,
      )
    ) {
      note(
        scan.cursor === "0"
          ? `Cursor 0 (responseMetadata cursor): the ${scan.command} is complete.`
          : `Continue with the same ${scan.command} and cursor ${scan.cursor} (responseMetadata cursor) in place of the one sent; cursor 0 means the scan is complete.`,
      );
    }
    const cut = returned.rows.flatMap((row, rowIndex) =>
      scan.nameColumns.some((column) => {
        const original = sources[index]?.rows[rowIndex]?.[colKey(column)];
        return typeof original === "string" && row[column] !== original;
      })
        ? [rowIndex + 1]
        : [],
    );
    if (cut.length > 0) note(describeCutRedisNames(scan.command, cut));
  }
  const metadata = shaped.payload.responseMetadata?.filter(
    (entry) => !withheld.has(Number(entry.statement ?? 1)),
  );
  if (metadata?.length) shaped.payload.responseMetadata = metadata;
  else delete shaped.payload.responseMetadata;
  return notes;
}
function mongoTypedCell(stored: unknown, shown: unknown): unknown {
  try {
    return lazy.mongodbTypedJson.toMongoTypedJson(stored);
  } catch {
    return shown;
  }
}

function withMongoTypedCells(
  formatted: ReturnType<typeof formatQueryResult>,
): ReturnType<typeof formatQueryResult> {
  const { exportRows } = formatted;
  if (!exportRows) return formatted;
  return {
    ...formatted,
    rows: formatted.rows.map((row, index) => {
      const stored = exportRows[index];
      if (!stored) return row;
      const typed = { ...row };
      for (const key of Object.keys(stored)) {
        typed[key] = mongoTypedCell(stored[key], row[key]);
      }
      return typed;
    }),
  };
}

function splitStatementRows(
  formatted: ReturnType<typeof formatQueryResult>,
  statementRows: readonly number[],
  statementTruncated?: readonly boolean[],
): Pick<
  FormattedQueryResultSet,
  "columns" | "rows" | "truncated" | "truncatedBySize"
>[] {
  const missing = new Set(
    (formatted.missingCells ?? []).map(
      ({ rowIndex, columnIndex }) => `${rowIndex}:${columnIndex}`,
    ),
  );
  let start = 0;
  return statementRows.map((count, statement) => {
    const end = Math.min(start + count, formatted.rows.length);
    const indexes = Array.from(
      { length: Math.max(0, end - start) },
      (_, offset) => start + offset,
    );
    const kept = formatted.columns.flatMap((_, columnIndex) =>
      indexes.some((rowIndex) => !missing.has(`${rowIndex}:${columnIndex}`))
        ? [columnIndex]
        : [],
    );
    const set = {
      columns: kept.map((columnIndex) => formatted.columns[columnIndex]),
      rows: indexes.map((rowIndex) =>
        Object.fromEntries(
          kept.map((columnIndex, position) => [
            colKey(position),
            formatted.rows[rowIndex]?.[colKey(columnIndex)],
          ]),
        ),
      ),
      truncated:
        start + count > end ||
        (statementTruncated !== undefined
          ? statementTruncated[statement] === true
          : formatted.truncated &&
            statement === statementRows.length - 1 &&
            end >= formatted.rows.length),
    };
    start += count;
    return set;
  });
}
const DYNAMODB_READ_OPERATIONS: ReadonlySet<string> = new Set([
  "GetItem",
  "BatchGetItem",
  "Query",
  "Scan",
  "TransactGetItems",
]);
const DYNAMODB_KEPT_COUNT_NOTE =
  "On DynamoDB, totalCount is a count RapiDB kept from an earlier read with the same table, filters and sort. It may miss changes made outside RapiDB. hasMore does not use it and is true for every full page.";
const DRIVER_SETS_LIMIT_REASON =
  "The database driver returned only some of the result sets.";
const WRITE_RESULT_READ_ADVICE =
  "Do not replay the write to retrieve its output; read the stored rows separately with read_table.";
const WRITES_NOT_ENABLED = (name: string) =>
  `Connection "${name}" is not enabled for MCP writes.`;
const WRITES_UNAVAILABLE =
  "MCP writes are not available right now: RapiDB cannot ask the user to confirm them.";
const WRITE_DIALOG_BUSY =
  "Another write is waiting for confirmation in RapiDB. Nothing ran; try again once it has been answered.";
const WRITE_IN_MEMORY_SQLITE =
  "execute_write is not available for in-memory SQLite databases: a statement that runs too long can only be stopped by ending the SQLite process, which would destroy the database.";
const AMBIGUOUS_STATEMENT_CHARACTER =
  /\r(?!\n)|[\0\v\f\u0085\u2028\u2029]|\p{Cs}/u;
const WRITE_AMBIGUOUS_CHARACTER = (code: number) =>
  code >= 0xd800 && code <= 0xdfff
    ? loneSurrogateRefusal(code, false)
    : code === 0
      ? `"statement" contains U+0000 (NUL). Databases and drivers read it differently, so RapiDB could not show the statement as it would run. Nothing ran: remove it. Many text types cannot hold NUL at all (PostgreSQL text, for one); store such data in a binary type such as bytea or BLOB, written as a hex or escape literal.`
      : `"statement" contains U+${code.toString(16).toUpperCase().padStart(4, "0")}, a line break other than LF or CRLF. Databases read it differently, so RapiDB could not show the statement as it would run. Nothing ran: use LF or CRLF line breaks, and an escape or a function such as CHR() for that character inside a value.`;
const WRITE_DECLINED = "The user did not confirm the write. Nothing ran.";
const CLIENT_CANCELLED = {
  message: "The request was cancelled by the client.",
  logMessage: "cancelled by the client",
};
const WRITE_CLIENT_CANCELLED = "the MCP client cancelled the request";
const WRITE_AUTHORITY_CHANGED =
  "the MCP server stopped, its access token changed, or the workspace is no longer trusted";
const WRITE_CONNECTION_CHANGED = "the connection or its MCP access changed";
const WRITE_SESSION_CHANGED = "the connection's session changed";
const CONNECTION_CHECK_WAIT_MS = (CONNECTION_CHECK_TIMEOUT_SECONDS + 2) * 1000;
const CHECK_NETWORK_ACCESS =
  "Ask the user to check network access to the database before retrying.";
const WRITE_NOT_SENT =
  "The statement was not sent: RapiDB could not prepare the execution session or request.";
const WRITE_FAILED_NOTE =
  "The database reported this error. Some of the write may have taken effect: statements before the failing one, or work the failing statement committed on its own, as a procedure or block can.";
const writeRolledBackNote = () =>
  `The database reported this error. ${lazy.postgres.POSTGRES_ROLLBACK_NOTE}`;
const SQLITE_ROLLED_BACK =
  "SQLite rolled the statement back, with the statements before it in the same script.";
const writeNothingTookEffect = (reason: string) =>
  `The database reported this error. Nothing took effect: ${reason}`;
const WRITE_RESULT_LEFT_OUT =
  "The result sets were left out: they do not fit the MCP response limit.";
const WRITE_COUNT_WITHHELD =
  "affectedRows is left out: the script may control its own transactions (BEGIN, COMMIT, ROLLBACK, a savepoint, or code that can run them), so the rows its statements reported can include rows it rolled back.";
const WRITE_DATABASE_ERROR_CHARS = 1000;
const WRITE_LEFT_OPEN =
  "The script left a transaction open: RapiDB ended the session, and the database rolled that transaction back.";

const RUN_QUERY_PREFLIGHT = {
  forceReadOnly: true,
  refuseServerFileAccess: true,
  refuseUncheckedSqlText: true,
  refuseRedisKeys: true,
} as const;

function requestsNamed(entries: readonly Record<string, unknown>[]): string {
  const numbers = entries.map((entry) => Number(entry.request));
  return `Request${numbers.length === 1 ? "" : "s"} ${describeNumberList(numbers)}`;
}

function withSortValuesAsJson<
  T extends {
    columns: readonly string[];
    columnMeta?: readonly QueryColumnMeta[];
    rows: Record<string, unknown>[];
  },
>(source: T): T {
  const indexes = source.columns.flatMap((_, index) =>
    source.columnMeta?.[index]?.nativeType ===
    lazy.elasticsearch.ELASTICSEARCH_SORT_VALUES_TYPE
      ? [index]
      : [],
  );
  if (indexes.length === 0) return source;
  const parse = (cell: unknown): unknown => {
    if (typeof cell !== "string") return cell;
    try {
      const parsed: unknown = JSON.parse(cell);
      return Array.isArray(parsed) && JSON.stringify(parsed) === cell
        ? parsed
        : cell;
    } catch {
      return cell;
    }
  };
  return {
    ...source,
    rows: source.rows.map((row) => {
      const next = { ...row };
      for (const index of indexes)
        next[colKey(index)] = parse(row[colKey(index)]);
      return next;
    }),
  };
}

function describeRunQueryRefusal(reason: string): string {
  const hint = reason.endsWith(UNRECOGNIZED_READ_HINT)
    ? UNRECOGNIZED_READ_HINT
    : "";
  const match =
    /^\[RapiDB\] Read-only (.+?) connections allow only (.+?)\.?$/s.exec(
      reason.slice(0, reason.length - hint.length),
    );
  if (!match) return reason;
  return `[RapiDB] run_query accepts only reads; use execute_write for writes. It allows only ${match[2]}${match[1] === "SQL" ? "" : ` on ${match[1]}`}.${hint}`;
}

function separateSelectCount(
  query: string,
  type: ConnectionConfig["type"],
): number | undefined {
  if (type !== "mssql" && type !== "oracle") return undefined;
  try {
    const batches =
      type === "mssql"
        ? lazy.mssql.parseMssqlBatches(query).map(({ sql }) => sql)
        : [query];
    const parts = batches
      .flatMap((batch) => {
        const ends = scanSqlForCap(batch, type)
          .filter(
            (token) =>
              token.kind === "symbol" &&
              token.text === ";" &&
              token.depth === 0,
          )
          .map((token) => token.start);
        return [...ends, batch.length].map((end, index) =>
          batch.slice(index === 0 ? 0 : ends[index - 1] + 1, end),
        );
      })
      .filter((part) => part.trim() !== "");
    return parts.length > 1 &&
      parts.every((part) => "sql" in singleReadOnlySelect(part, type))
      ? parts.length
      : undefined;
  } catch {
    return undefined;
  }
}

const WRITE_CHECK_BEFORE_RETRY =
  "Check what took effect (with read_table or run_query) before any retry, and do not send the script again as it is.";

interface WriteOutcomeUnknown {
  sending: "certain" | "possible";
  cause: string;
  unreachableSummary: string | undefined;
}

function writeOutcomeUnknownMessage({
  sending,
  cause,
  unreachableSummary,
}: WriteOutcomeUnknown): string {
  const sent = sending === "certain" ? "was sent" : "may have been sent";
  const network =
    unreachableSummary === undefined
      ? ""
      : ` ${unreachableSummary} ${CHECK_NETWORK_ACCESS}`;
  return `Outcome unknown: check the database. The statement ${sent}, but RapiDB cannot tell whether it took effect: ${cause}.${network} Do not simply run it again.`;
}

function writeOutcomeUnknown(
  error: unknown,
  driver: Pick<IDBDriver, "isConnected">,
  unreachableSummary: string | undefined,
): string {
  const cause =
    error instanceof DriverTimeoutError
      ? "the driver's own time limit ran out before the database answered"
      : unreachableSummary !== undefined ||
          (error !== undefined && driver.isConnected() === false)
        ? "the connection was lost"
        : error instanceof Error && error.name === "SQLiteFileLeftError"
          ? "the SQLite file was replaced, deleted or moved meanwhile, so any change went to the old file and not to the one now at its path"
          : error === undefined
            ? "RapiDB could not read the driver's answer"
            : "the driver ended with an error the database did not report for the statement itself (for example a lost connection, a cancellation, or a failed cleanup of the session)";
  return writeOutcomeUnknownMessage({
    sending: "possible",
    cause,
    unreachableSummary,
  });
}

function describeOpenTransactionRollback({
  earlierWork,
  remark,
}: OpenTransactionRollback): Record<string, unknown> {
  const extra = remark ? ` ${remark}` : "";
  if (earlierWork === "none") {
    return {
      outcome: "failed",
      error: WRITE_LEFT_OPEN,
      note: `Nothing took effect: no statement before that transaction committed anything.${extra} To keep a transaction's work, end the script with COMMIT.`,
    };
  }
  return {
    outcome: earlierWork === "some" ? "partial" : "unknown",
    error: `${WRITE_LEFT_OPEN} ${
      earlierWork === "some"
        ? "Statements before that transaction committed work of their own, which stays."
        : "Statements before that transaction may have committed work of their own, which then stays."
    }${extra} Check what took effect before any retry, and do not send the script again as it is.`,
  };
}

function describeReportedResultError(result: QueryResult): string | undefined {
  const native = reportedQueryErrorOf(result);
  if (native === undefined) return undefined;
  const reported = describeDatabaseReportedError(
    native,
    result.writeReport !== undefined,
  );
  if (!reported) return undefined;
  const candidate = native as {
    name?: unknown;
    number?: unknown;
    class?: unknown;
    lineNumber?: unknown;
  };
  return candidate.name === "RequestError" &&
    typeof candidate.number === "number"
    ? `Msg ${candidate.number}, Level ${String(candidate.class)}${
        typeof candidate.lineNumber === "number"
          ? `, Line ${candidate.lineNumber}`
          : ""
      }: ${reported.message}`
    : reported.message;
}

function writeCountNotReported(engine: ConnectionConfig["type"]): string {
  switch (engine) {
    case "redis":
      return "No affectedRows: Redis replies to each command with a value of its own (in rows), not a row count.";
    case "mssql":
      return "affectedRows is left out: SQL Server reported no row count (none under SET NOCOUNT ON, for EXEC or sp_executesql, or for DDL). It is not 0.";
    case "oracle":
      return "affectedRows is left out: Oracle reported no row count (none for PL/SQL blocks, procedure calls or DDL). It is not 0.";
    case "mongodb":
      return "affectedRows is left out: MongoDB reported no document count for at least one operation (findAndModify and other raw commands that return none, or a collection or index change), so a total would leave out what it changed. It is not 0.";
    case "dynamodb":
      return 'affectedRows is left out: at least one DynamoDB reply does not say whether it changed an item. "ReturnValues": "ALL_OLD" can confirm the effect of a PutItem or DeleteItem, or that an UpdateItem created an item.';
    default:
      return "affectedRows is left out: the database reported no row count for this write (none for DDL, procedure calls or blocks, or for a statement that returns rows). It is not 0.";
  }
}
const WRITE_SCHEMA_NOT_REFRESHED =
  "The explorer was not refreshed: the connection's session changed while the write ran. Refresh it in RapiDB if the schema changed.";
const WRITE_REPORT_ITEMS = 20;

function writeStoppedMessage(
  failed: QueryResult["failedStatement"],
  errorShown = false,
): string {
  return `The script stopped part-way: ${
    failed
      ? `statement ${failed.number} of ${failed.of} failed`
      : "one of its statements failed"
  }.${
    errorShown
      ? " Its error is in databaseError."
      : " The database's text for that error is not shown here."
  }`;
}

function writeNotConfirmedInTime(ms: number): string {
  return `The write was not confirmed within ${Math.round(ms / 60_000)} minute(s). Nothing ran, and a late confirmation is ignored.`;
}

function writeTooLate(ms: number): string {
  return `more than ${Math.round(ms / 60_000)} minute(s) passed since the confirmation was asked for`;
}

function writeNotRun(reason: string): string {
  return `The write did not run: ${reason}.`;
}

function describeWriteTarget(
  connection: ConnectionConfig,
  database: string | undefined,
): string {
  const onlyThis = (command: string) =>
    `only ${command} in this statement changes it`;
  const configured = connection.database?.trim();
  const endpointHost = (endpoint: string | undefined) => {
    try {
      return endpoint ? new URL(endpoint).host : undefined;
    } catch {
      return undefined;
    }
  };
  switch (connection.type) {
    case "sqlite":
      return `the SQLite file "${basename(connection.filePath ?? "")}"`;
    case "pg":
      return `starts with ${database || configured ? `database "${database ?? configured}"` : "the connection's default database"} and the role's default search_path; statements such as SET, SET ROLE, set_config or functions can change the session context`;
    case "mysql":
      return configured
        ? `database "${configured}" (the connection's default; ${onlyThis("a USE")})`
        : `no database selected (the connection has no default; ${onlyThis("a USE")})`;
    case "mssql":
      return `${
        configured ? `database "${configured}"` : "the login's default database"
      } (the connection's default; ${onlyThis("a USE")}), default schema of the login`;
    case "oracle":
      return `${
        connection.serviceName ? `service "${connection.serviceName}", ` : ""
      }the user's own schema, unless a logon trigger changes it; statements such as ALTER SESSION or procedures can change the session context`;
    case "redis": {
      const index = getConfiguredRedisDatabaseName(connection).replace(
        /^db/,
        "",
      );
      return `starts in ${index ? `logical database ${index}` : "the connection's default logical database"}; commands like RESET, SELECT, MOVE, SWAPDB, COPY … DB, FLUSHALL and MIGRATE can change databases or act on other databases or the whole server`;
    }
    case "mongodb":
      return `starts in database "${resolveMongoDatabaseName(connection)}"; an operation can explicitly target another database`;
    case "elasticsearch": {
      if (connection.cloudId)
        return "the configured Elasticsearch cloud cluster";
      const endpoint =
        endpointHost(connection.connectionUri ?? connection.endpoint) ??
        `${isConnectionTlsEnabled(resolveConnectionTlsMode(connection)) ? "https" : "http"}://${connection.host || "localhost"}:${connection.port ?? 9200}`;
      return `Elasticsearch cluster endpoint "${endpoint}"`;
    }
    case "dynamodb": {
      const endpoint = endpointHost(
        connection.endpoint ?? connection.awsEndpoint,
      );
      return `DynamoDB region "${connection.awsRegion || "us-east-1"}"${endpoint ? `, endpoint "${endpoint}"` : ""}`;
    }
  }
}

function hasExecutableSql(
  engine: ConnectionConfig["type"],
  statement: string,
): boolean {
  switch (engine) {
    case "sqlite":
      return splitSQLiteScript(statement).length > 0;
    case "mysql":
    case "mssql":
    case "oracle":
    case "pg": {
      const parts =
        engine === "mysql"
          ? splitMySQLScript(statement)
          : engine === "mssql"
            ? lazy.mssql.parseMssqlBatches(statement).map(({ sql }) => sql)
            : engine === "oracle"
              ? lazy.oracle.splitOracleStatements(statement.trim())
              : [statement];
      return parts.some((part) => {
        let tokens: ReturnType<typeof scanSqlForCap>;
        try {
          tokens = scanSqlForCap(part, engine);
        } catch (error) {
          if (
            !(error instanceof Error) ||
            error.message !== SESSION_BACKSLASH_MESSAGE
          ) {
            throw error;
          }
          try {
            tokens = scanSqlForCap(part, engine, { backslashes: "literal" });
          } catch {
            tokens = scanSqlForCap(part, engine, { backslashes: "escape" });
          }
        }
        return tokens.some(
          (token) => token.kind !== "symbol" || token.text !== ";",
        );
      });
    }
    default:
      return true;
  }
}

const READ_ONLY_TRANSACTION_ENGINES: ReadonlySet<ConnectionConfig["type"]> =
  new Set(["pg", "mysql"]);

const SYNTHETIC_SCHEMA_ENGINES: ReadonlySet<ConnectionConfig["type"]> = new Set(
  ["mongodb", "redis", "elasticsearch", "dynamodb", "sqlite", "mysql"],
);

const SQL_DIALECTS: Partial<
  Record<ConnectionConfig["type"], QueryEditorSqlDialect>
> = {
  mysql: "mysql",
  mssql: "transactsql",
  oracle: "plsql",
  sqlite: "sqlite",
};

const PURE_READ_SQL_DIALECTS: typeof SQL_DIALECTS = {
  pg: "postgresql",
  ...SQL_DIALECTS,
};

function longValueAdvice(
  connection: ConnectionConfig,
  cellChars: number,
  tool: "read_table" | "query",
): string {
  if (tool === "read_table") {
    return `Read the rest of a value with the same request and valueOffset ${cellChars}, then valueOffset set to the "end" of each part until "ended" is true; best with that one column in "columns" and a filter that matches one row.`;
  }
  const readTable =
    "Read a value stored in a table in parts with read_table and valueOffset";
  if (
    connection.type === "pg" ||
    connection.type === "mysql" ||
    (connection.type === "sqlite" && !isAnonymousSQLiteDatabase(connection))
  ) {
    return `${readTable}, or select it in parts with SUBSTRING.`;
  }
  if (connection.type === "mongodb") {
    return `${readTable}, or a string field with $substrCP in an aggregate $project, for example db.<collection>.aggregate([{ "$project": { "part": { "$substrCP": ["$<field>", 0, ${cellChars}] } } }]). $substrCP counts code points, but the cut counts UTF-16 units, in which an emoji or another character outside the Basic Multilingual Plane counts as two: in text with such characters, offset ${cellChars} lies past the cut. A part of at most ${Math.floor(cellChars / 2)} code points is never cut. An object or array is not a string: project the fields inside it.`;
  }
  if (connection.type === "redis") {
    return `${readTable} (table __rapidb:all-keys, eq on key) when read_table returns it: a string up to ${REDIS_READ_BUDGET.maxValueBytes / (1024 * 1024)} MiB, a hash, set, sorted set or list of up to ${REDIS_READ_BUDGET.maxValueEntries.toLocaleString("en-US")} entries and ${formatBytes(lazy.redis.REDIS_PAGED_COLLECTION_BYTES)} (paged reads also need MEMORY USAGE at most ${lazy.redis.REDIS_PAGED_PREFLIGHT_BYTES / (1024 * 1024)} MiB; quicklists instead use a ${formatBytes(lazy.redis.REDIS_QUICKLIST_PREFLIGHT_BYTES)} pre-check and a bounded script with EVAL_RO, or EVAL if EVAL_RO is unavailable or denied). For any other value, and always for a stream or a module value, read_table returns a RedisValueTooLarge or RedisValueUnavailable marker. Where the Redis ACL permits, try the bounded reads below; module values have no generic windowed read. A RedisValueNotLoaded marker means that page's read budget ran out: retry that row alone (eq on its key) or with a smaller pageSize. A string key with GETRANGE <key> <start> <end>: the offsets count bytes and the end is included, so on ASCII text the next part is GETRANGE <key> ${cellChars} ${2 * cellChars - 1}; a range that splits a character of several bytes comes back as binary (RedisBinary(0x…)). A list with LRANGE <key> <start> <stop>, a hash, set or sorted set with HSCAN, SSCAN or ZSCAN and COUNT, a stream with XRANGE <key> <start> <end> COUNT <n>.`;
  }
  return `${readTable}; a value the statement computes cannot be read past the cut through MCP.`;
}

function redisBinaryAsText(value: unknown): unknown {
  if (isRedisOversizedValueSnapshot(value)) {
    return new McpMarkerCell(value.displayValue);
  }
  return isRedisBinaryValueSnapshot(value) ||
    isRedisBinaryCollectionValueSnapshot(value)
    ? value.displayValue
    : value;
}

function movedPartStartNote(valueOffset: number): string {
  return `valueOffset ${valueOffset} falls inside a character of two UTF-16 units in some value(s): their part starts one unit earlier, at its "start", so that the character is not split.`;
}

const ECHO_CHARS = 200;
function errorWithHint(
  message: string,
  hint: string,
  maxChars: number,
): string {
  if (hint.length >= maxChars) return boundErrorText(message, maxChars);
  return `${boundErrorText(message, maxChars - hint.length)}${hint}`;
}

function ownCell(row: Record<string, unknown>, name: string): unknown {
  return Object.hasOwn(row, name) ? row[name] : null;
}

const REDIS_BINARY_KEYS_NOTE =
  'One or more keys of this table have names that are not valid UTF-8 and were left out. The rows, totalCount and columns here cover only the other keys. To find them, use run_query with SCAN 0 MATCH <pattern> COUNT <n> (following the cursor), where they come back as RedisBinary(0x…); then read one with a command that names its bytes as \\xHH escapes in double quotes, such as GET "prefix:\\xff" or HSCAN "prefix:\\xff" 0.';

const DYNAMODB_RETRY_PAGE =
  "reissue the same native page with a smaller Limit (at most maxRows) or a narrower projection before advancing";

function withheldDynamoDbKeys(
  metadata: readonly Record<string, unknown>[],
  returnedRows: number,
): Set<Record<string, unknown>> {
  const withheld = new Set<Record<string, unknown>>();
  let rowsThrough = 0;
  for (const entry of metadata) {
    if (entry.select !== "COUNT") {
      rowsThrough +=
        typeof entry.count === "number"
          ? entry.count
          : Number.POSITIVE_INFINITY;
      if (entry.lastEvaluatedKey !== undefined && rowsThrough > returnedRows) {
        withheld.add(entry);
      }
    }
  }
  return withheld;
}

function queryPagingAdvice(
  connection: ConnectionConfig,
  returnedRows: number,
): string {
  const sql = `Narrow the WHERE, or continue after the ${returnedRows} row(s) returned with LIMIT and OFFSET and a stable, unique ORDER BY.`;
  switch (connection.type) {
    case "pg":
    case "mysql":
      return sql;
    case "mssql":
    case "oracle":
      return `Narrow the WHERE, or continue after the ${returnedRows} row(s) returned with OFFSET ${returnedRows} ROWS FETCH NEXT <n> ROWS ONLY after a stable, unique ORDER BY.`;
    case "sqlite":
      if (!isAnonymousSQLiteDatabase(connection)) {
        return sql;
      }
      break;
    case "redis":
      return "Use smaller ranges or a SCAN cursor with MATCH and COUNT, if permitted by the Redis ACL.";
    case "mongodb":
      return "Narrow the filter or page with a stable, unique sort and skip/limit.";
    case "elasticsearch":
      return "Narrow the search or use the engine's search pagination.";
    case "dynamodb":
      return `Narrow the key condition or ${DYNAMODB_RETRY_PAGE}.`;
  }
  return "Use read_table with a narrower filter or a smaller page for stored rows; run_query is not available on this connection.";
}

const MCP_HIDDEN_COLUMNS: Partial<
  Record<ConnectionConfig["type"], ReadonlySet<string>>
> = { elasticsearch: new Set(["_identity"]) };

function withoutHiddenColumns<T extends { name: string }>(
  connection: ConnectionConfig,
  columns: readonly T[],
): T[] {
  const hidden = MCP_HIDDEN_COLUMNS[connection.type];
  return hidden
    ? columns.filter(({ name }) => !hidden.has(name))
    : [...columns];
}

function errorKind(error: unknown): string {
  return error instanceof Error ? error.name || "Error" : typeof error;
}

function connectNeedsUser(connection: ConnectionConfig): string | undefined {
  return connection.type === "sqlite" && sqliteRuntimeInstallNeedsConsent()
    ? "the SQLite runtime is not installed yet, and downloading it needs your confirmation"
    : undefined;
}

function connectionNotAvailable(connectionId: string): McpToolError {
  return new McpToolError(
    `Connection "${connectionId}" was not found or is not enabled for MCP.`,
    "connection not found or not enabled for MCP",
  );
}

function needsUserToOpen(
  connection: ConnectionConfig,
  reason: string,
): McpToolError {
  return new McpToolError(
    `Connection "${connection.name}" has to be opened in RapiDB once by hand before MCP can use it: ${reason}.`,
  );
}

function clampInteger(
  value: number | undefined,
  fallback: number,
  min: number,
  max: number,
): number {
  return typeof value === "number" && Number.isFinite(value)
    ? Math.min(max, Math.max(min, Math.trunc(value)))
    : fallback;
}

function formatSeconds(ms: number): string {
  return `${Math.round(ms / 1000)} seconds`;
}

function partialFailureMessage(
  resultSets: number,
  returnedResultSets = resultSets,
  failed?: QueryResult["failedStatement"],
  shownError?: string,
): string {
  if (failed?.of === 1) {
    return `The query failed while it returned its results: what is shown was read before the error and is incomplete. ${
      shownError !== undefined
        ? `The database reported: ${shownError}`
        : "The database's text for that error is not shown here."
    }`;
  }
  const before =
    returnedResultSets < resultSets
      ? `the script's ${resultSets} result set(s) (${returnedResultSets} returned here)`
      : `the ${resultSets} result set(s) shown`;
  if (failed) {
    return `The script stopped part-way: statement ${failed.number} of ${failed.of} failed${
      resultSets > 0 ? `; ${before} came before the error` : ""
    }. The error of a statement inside a script is not returned; run that statement alone to see it.`;
  }
  return resultSets > 0
    ? `The script stopped part-way: one of its statements failed; ${before} came before the error (the last of them is incomplete if its own statement is the one that failed). The error of a statement inside a script is not returned; run the statements one at a time to see it.`
    : "The script stopped part-way: one of its statements failed. Neither the error nor the results before it are returned for this script; run the statements one at a time to see them.";
}

function abortError(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException("Operation aborted", "AbortError");
}

function raceAbort<T>(operation: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    operation.catch(() => undefined);
    return Promise.reject(abortError(signal));
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(abortError(signal));
    signal.addEventListener("abort", onAbort, { once: true });
    operation.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

class McpCallLimiter {
  private active = 0;
  private readonly waiters: Array<() => void> = [];

  constructor(private readonly limit: number) {}

  async acquire(signal: AbortSignal): Promise<() => void> {
    if (signal.aborted) throw abortError(signal);
    if (this.active >= this.limit) {
      await new Promise<void>((resolve, reject) => {
        const onAbort = () => {
          const index = this.waiters.indexOf(admit);
          if (index >= 0) this.waiters.splice(index, 1);
          reject(abortError(signal));
        };
        const admit = () => {
          signal.removeEventListener("abort", onAbort);
          resolve();
        };
        signal.addEventListener("abort", onAbort, { once: true });
        this.waiters.push(admit);
      });
    } else {
      this.active += 1;
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = this.waiters.shift();
      if (next) next();
      else this.active -= 1;
    };
  }
}

function toFilterExpression(input: McpFilterInput): FilterExpression {
  const { column, operator, value } = input;
  if (operator === "is_null" || operator === "is_not_null") {
    if (value !== undefined) {
      throw new McpToolError(
        `Filter on "${truncateText(column, ECHO_CHARS)}": "${operator}" takes no "value"; omit it.`,
      );
    }
    return { column, operator };
  }
  if (operator === "between") {
    if (
      !Array.isArray(value) ||
      value.length !== 2 ||
      value.some((bound) => typeof bound !== "string")
    ) {
      throw new McpToolError(
        `Filter on "${column}": "between" needs "value" to be an array of two strings.`,
      );
    }
    return { column, operator, value: [value[0], value[1]] };
  }
  if (typeof value !== "string") {
    throw new McpToolError(
      `Filter on "${column}": "${operator}" needs "value" to be ${operator === "in" ? "one comma-separated string" : "a string"}.`,
    );
  }
  if ((operator === "like" || operator === "ilike") && !value.trim()) {
    throw new McpToolError(
      `Filter on "${truncateText(column, ECHO_CHARS)}": "${operator}" treats whitespace-only text as empty and requires a non-empty value. Use "eq" for an exact match where supported.`,
      "empty contains filter value",
    );
  }
  return { column, operator, value };
}

function columnTypeName(column: ColumnTypeMeta): string {
  return column.sqliteUntyped && !/^any$/i.test(column.nativeType.trim())
    ? "unknown"
    : column.nativeType || column.type;
}
function describeColumn(column: ColumnTypeMeta): Record<string, unknown> {
  return {
    name: column.name,
    type: columnTypeName(column),
    nullable: column.nullable && !column.sqliteRowidAlias,
    ...(column.isPrimaryKey ? { primaryKey: true } : {}),
    ...(column.isForeignKey ? { foreignKey: true } : {}),
    ...(column.defaultValue !== undefined && column.defaultValue !== null
      ? { defaultValue: column.defaultValue }
      : {}),
    ...(column.isComputed || column.generatedKind ? { generated: true } : {}),
  };
}

interface McpListPaging {
  offset: number;
  needle?: string;
}

function foldName(name: string): string {
  return Array.from(name, (char) => char.toUpperCase().toLowerCase())
    .join("")
    .replaceAll("i\u0307", "i");
}

function parseListPaging(
  input: McpListInput,
  limits: Pick<McpLimits, "nameFilterChars">,
): McpListPaging {
  const { nameContains, offset } = input;
  if (
    nameContains !== undefined &&
    (typeof nameContains !== "string" ||
      nameContains.length === 0 ||
      nameContains.length > limits.nameFilterChars)
  ) {
    throw new McpToolError(
      `"nameContains" has to be a text of 1 to ${limits.nameFilterChars} UTF-16 code units (an emoji is two).`,
    );
  }
  if (offset !== undefined && !(Number.isSafeInteger(offset) && offset >= 0)) {
    throw new McpToolError(
      `"offset" has to be a whole number from 0 to ${Number.MAX_SAFE_INTEGER}.`,
    );
  }
  return {
    offset: offset ?? 0,
    ...(nameContains !== undefined ? { needle: foldName(nameContains) } : {}),
  };
}

function truncationOf(reasons: string[]) {
  return {
    truncated: reasons.length > 0,
    ...(reasons.length > 0 ? { truncationReasons: reasons } : {}),
  };
}

function compareNames(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

const OBJECT_KIND_ORDER = new Map<string, number>(
  DB_OBJECT_KINDS.map((kind, index) => [kind, index]),
);

function compareObjects(
  left: { name: string; type: string },
  right: { name: string; type: string },
): number {
  const kind = (type: string) =>
    OBJECT_KIND_ORDER.get(type) ?? DB_OBJECT_KINDS.length;
  return (
    kind(left.type) - kind(right.type) || compareNames(left.name, right.name)
  );
}

const REDIS_KEYSPACE_TABLES = [
  REDIS_ALL_KEYS_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
  REDIS_EMPTY_PREFIX_TABLE,
];

function compareRedisObjects(
  left: { name: string; type: string },
  right: { name: string; type: string },
): number {
  const rank = (name: string) => {
    const index = REDIS_KEYSPACE_TABLES.indexOf(name);
    return index < 0 ? REDIS_KEYSPACE_TABLES.length : index;
  };
  return rank(left.name) - rank(right.name) || compareObjects(left, right);
}

const UNORDERED_DATABASE_ENGINES: ReadonlySet<ConnectionConfig["type"]> =
  new Set(["mongodb"]);

export class McpToolService {
  private readonly connectionManager: McpConnectionManager;
  private readonly limits: McpLimits;
  private readonly limiter: McpCallLimiter;
  private readonly sqliteSessions: McpSqliteSessions;
  private readonly createSqliteDriver: McpSqliteSessionsOptions["createDriver"];
  private readonly sqliteWrites = new Map<
    string,
    { driver: IDBDriver; file?: string; revoked?: boolean }
  >();
  private readonly createTableReader: NonNullable<
    McpToolServiceOptions["createTableReader"]
  >;
  private readonly connectNeedsUser: (
    connection: ConnectionConfig,
  ) => string | undefined;
  private readonly subscriptions: Array<{ dispose(): unknown }> = [];
  private readonly knownDatabases = new WeakMap<
    IDBDriver,
    { names: Set<string>; expiresAt: number }
  >();
  private runningCalls = 0;
  private idleWaiters: Array<() => void> = [];
  private writeConfirmationOpen = false;
  private readonly writesInProgress = new Map<string, Promise<void>>();

  constructor(options: McpToolServiceOptions) {
    const manager = options.connectionManager;
    this.connectionManager = manager;
    this.limits = options.limits ?? MCP_LIMITS;
    this.limiter = new McpCallLimiter(this.limits.maxConcurrentCalls);
    this.connectNeedsUser = options.connectNeedsUser ?? connectNeedsUser;
    this.createSqliteDriver = options.createSqliteDriver;
    this.sqliteSessions = new McpSqliteSessions({
      limits: this.limits,
      ...(options.createSqliteDriver
        ? { createDriver: options.createSqliteDriver }
        : {}),
    });
    this.createTableReader =
      options.createTableReader ??
      ((driver, connection) =>
        new TableReadService(
          {
            getDriver: (id: string) =>
              id === connection.id ? driver : undefined,
            getConnection: (id: string) =>
              id === connection.id ? connection : undefined,
            getConnectionDiagnosticContext: (id: string) =>
              manager.getConnectionDiagnosticContext(id) ?? connection,
          } as unknown as ConnectionManager,
          {
            readOnly: READ_ONLY_TRANSACTION_ENGINES.has(connection.type),
            countFailureLog: "code",
          },
        ));
    this.subscriptions.push(
      manager.onDidChangeConnections(() => {
        void this.closeStaleSqliteSessions();
      }),
      manager.onDidChangeConnectionSession((id) => {
        void this.sqliteSessions.close(id);
      }),
      manager.registerConnectionReleaseParticipant((id, closed, outgoingFile) =>
        this.releaseSqliteHandles(id, closed, outgoingFile),
      ),
    );
  }

  get sqliteSessionCount(): number {
    return this.sqliteSessions.size;
  }

  private async releaseSqliteHandles(
    id: string | undefined,
    closed: Promise<void>,
    outgoingFile?: string,
  ) {
    const connection =
      id === undefined ? undefined : this.connectionManager.getConnection(id);
    const file =
      connection?.type === "sqlite" && !isAnonymousSQLiteDatabase(connection)
        ? sqliteFileIdentity(connection.filePath ?? "")
        : undefined;
    const writers = [...this.sqliteWrites].flatMap(([writerId, write]) => {
      if (
        id !== undefined &&
        writerId !== id &&
        (write.file === undefined ||
          (write.file !== file && write.file !== outgoingFile))
      ) {
        return [];
      }
      write.revoked = true;
      return [write.driver];
    });
    try {
      await (id === undefined
        ? this.sqliteSessions.closeUntil(undefined, closed)
        : this.sqliteSessions.closeFileUntil(
            id,
            connection,
            closed,
            outgoingFile,
          ));
    } finally {
      await Promise.all(writers.map((driver) => driver.disconnect()));
    }
  }

  closeSessions(): Promise<void> {
    return this.sqliteSessions.closeAll();
  }

  whenIdle(timeoutMs: number): Promise<void> {
    if (this.runningCalls === 0) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.idleWaiters = this.idleWaiters.filter((entry) => entry !== done);
        resolve();
      };
      const timer = setTimeout(done, timeoutMs);
      this.idleWaiters.push(done);
    });
  }

  async dispose(): Promise<void> {
    for (const subscription of this.subscriptions.splice(0)) {
      subscription.dispose();
    }
    await this.closeSessions();
  }

  listConnections(signal?: AbortSignal): Promise<McpToolOutcome> {
    return this.run(
      "list_connections",
      undefined,
      signal,
      async () => {
        const budget = new McpByteBudget(this.limits);
        const fitted = fitItems(
          this.connectionManager
            .getConnections()
            .filter((connection) =>
              this.connectionManager.isConnectionExposedToMcp(connection),
            )
            .map((connection) => ({
              id: connection.id,
              name: connection.name,
              type: connection.type,
              ...(connection.folder ? { folder: connection.folder } : {}),
              connected: this.connectionManager.isConnected(connection.id),
              runQuery: !isAnonymousSQLiteDatabase(connection),
              writes:
                this.connectionManager.isConnectionWritableByMcp(connection) &&
                !isAnonymousSQLiteDatabase(connection),
            })),
          budget,
        );
        return {
          payload: {
            connections: fitted.items,
            ...truncationOf(
              this.listTruncationReasons(fitted.dropped, "connections"),
            ),
          },
          rows: fitted.items.length,
        };
      },
      { usesDatabase: false },
    );
  }

  listDatabases(
    input: { connectionId: string } & McpListInput,
    signal?: AbortSignal,
  ): Promise<McpToolOutcome> {
    return this.run(
      "list_databases",
      input.connectionId,
      signal,
      async (call) => {
        const paging = parseListPaging(input, this.limits);
        const session = await this.acquire(input.connectionId, call);
        const catalog = await this.loadKnownDatabases(session, call);
        const names = [...catalog.names];
        this.assertCurrent(session);
        if (UNORDERED_DATABASE_ENGINES.has(session.connection.type)) {
          names.sort(compareNames);
        }
        return this.pageList(names, (name) => name, paging, {
          label: "databases",
          filters: "nameContains",
          driverReasons: catalog.truncated
            ? [
                session.connection.type === "redis"
                  ? "Redis database discovery is incomplete: INFO keyspace failed. Only the configured database is known."
                  : "MongoDB database discovery is incomplete: listDatabases failed. Only the configured database is known.",
              ]
            : [],
        });
      },
    );
  }

  listSchemas(
    input: { connectionId: string; database: string } & McpListInput,
    signal?: AbortSignal,
  ): Promise<McpToolOutcome> {
    return this.run(
      "list_schemas",
      input.connectionId,
      signal,
      async (call) => {
        const paging = parseListPaging(input, this.limits);
        const session = await this.acquire(input.connectionId, call);
        await this.assertKnownDatabase(session, input.database, call);
        const names = await this.schemaNames(session, input.database, call);
        this.assertCurrent(session);
        return this.pageList(names, (name) => name, paging, {
          label: "schemas",
          filters: "nameContains",
          scope: { database: input.database },
        });
      },
    );
  }

  listObjects(
    input: McpListObjectsInput,
    signal?: AbortSignal,
  ): Promise<McpToolOutcome> {
    return this.run(
      "list_objects",
      input.connectionId,
      signal,
      async (call) => {
        const paging = parseListPaging(input, this.limits);
        const session = await this.acquire(input.connectionId, call);
        await this.assertKnownDatabase(session, input.database, call);
        await this.assertTableSchema(session, input, call);
        const supportedKinds = new Set<string>(
          this.connectionManager.getDriverEntityManifest(input.connectionId)
            .dbObjectKinds,
        );
        const includeAliases = session.connection.type === "elasticsearch";
        if (includeAliases) supportedKinds.add("view");
        if (input.type !== undefined && !supportedKinds.has(input.type)) {
          throw new McpToolError(
            `"type" ${JSON.stringify(truncateText(String(input.type), ECHO_CHARS))} is not an object type of this connection. Its types are ${JSON.stringify([...supportedKinds])}.`,
          );
        }
        const objects = await call.metadata(() =>
          includeAliases
            ? session.driver.listObjects(input.database, input.schema, {
                includeAliases,
              })
            : session.driver.listObjects(input.database, input.schema),
        );
        this.assertCurrent(session);
        if (objects.length === 0) {
          await this.assertRealSchemaListed(session, input, call);
        }
        const listed = objects
          .filter((object) =>
            input.type === undefined
              ? supportedKinds.has(object.type)
              : object.type === input.type,
          )
          .map((object) => ({ name: object.name, type: object.type }))
          .sort(
            session.connection.type === "redis"
              ? compareRedisObjects
              : compareObjects,
          );
        return this.pageList(listed, (object) => object.name, paging, {
          label: "objects",
          filters: "nameContains and type",
          scope: { database: input.database, schema: input.schema },
          driverReasons: [
            ...(objects.truncated === true
              ? [this.driverObjectLimitReason(session.connection)]
              : []),
            ...(objects.omittedBinaryKeys
              ? [
                  "Redis discovery skipped non-UTF-8 keys; their prefixes may be missing from this list.",
                ]
              : []),
          ],
        });
      },
    );
  }

  private driverObjectLimitReason(connection: ConnectionConfig): string {
    const scope =
      "totalCount, nameContains, type and offset cover only the objects it returned";
    return connection.type === "redis"
      ? `The Redis driver lists the key prefixes of only the first ${REDIS_READ_BUDGET.maxScanKeys.toLocaleString("en-US")} keys it scans, and this database has more keys: prefixes of the others can be missing, and ${scope}. If the Redis ACL allows it, find other keys with run_query and SCAN <cursor> MATCH <pattern> COUNT <n>.`
      : `The database driver returned only part of this schema's object list, at a limit of its own: ${scope}.`;
  }

  private pageList<T>(
    entries: readonly T[],
    nameOf: (entry: T) => string,
    paging: McpListPaging,
    list: {
      label: string;
      filters: string;
      scope?: Record<string, unknown>;
      driverReasons?: string[];
    },
  ): McpCallResult {
    const { label, filters, scope = {}, driverReasons = [] } = list;
    const { needle, offset } = paging;
    const matching =
      needle === undefined
        ? entries
        : entries.filter((entry) => foldName(nameOf(entry)).includes(needle));
    const fitted = fitItems(
      matching.slice(offset),
      new McpByteBudget(this.limits),
    );
    if (fitted.items.length === 0 && fitted.dropped > 0) {
      throw new McpToolError(
        `The entry at offset ${offset} does not fit the response size budget of ${formatBytes(this.limits.responseBytes)} on its own. Continue with offset ${offset + 1} and the same ${filters} to skip it.`,
      );
    }
    const nextOffset = offset + fitted.items.length;
    const hasMore = nextOffset < matching.length;
    const reasons = [
      ...driverReasons,
      ...(fitted.dropped > 0
        ? [
            `${fitted.dropped} more ${label} were left out to keep the response under the size budget of ${formatBytes(this.limits.responseBytes)}. They were not skipped: continue with offset ${nextOffset} (nextOffset) and the same ${filters}.`,
          ]
        : []),
    ];
    return {
      payload: {
        ...scope,
        [label]: fitted.items,
        totalCount: matching.length,
        offset,
        hasMore,
        ...(hasMore ? { nextOffset } : {}),
        ...truncationOf(reasons),
      },
      rows: fitted.items.length,
    };
  }

  describeTable(
    input: McpTableTarget & { includeDdl?: boolean },
    signal?: AbortSignal,
  ): Promise<McpToolOutcome> {
    return this.run(
      "describe_table",
      input.connectionId,
      signal,
      async (call) => {
        const { connectionId, database, schema, table } = input;
        const session = await this.acquire(connectionId, call);
        await this.assertKnownDatabase(session, database, call);
        await this.assertTableSchema(session, input, call);
        const { driver } = session;
        if (driver.tableExists)
          await this.assertTableExists(session, input, call);
        const columns = await this.withTableLookupOnError(
          session,
          input,
          call,
          () =>
            call.metadata(() =>
              driver.describeColumns(database, schema, table),
            ),
        );
        if (columns.length === 0) {
          await this.assertTableExists(session, input, call);
          const reason = await call.metadata(
            async () =>
              await driver.getUnreadableTableReason?.(database, schema, table),
          );
          if (reason) throw new McpToolError(reason);
        }
        const manifest =
          this.connectionManager.getDriverEntityManifest(connectionId);
        const applicable = (section: DriverTableSectionKind) =>
          manifest.tableSections[section] !== "not_applicable";
        const failures = new Map<string, string>();
        const readSection = async <T>(
          label: string,
          enabled: boolean,
          read: () => Promise<T>,
        ): Promise<T | undefined> => {
          if (!enabled) return undefined;
          try {
            return await call.metadata(read);
          } catch (error) {
            if (call.signal.aborted) throw error;
            const reported = describeDatabaseReportedError(error);
            if (!reported) {
              logger.warn(
                `MCP describe_table could not read ${label} on "${session.connection.name}": ${this.logDetail(error, this.secretContext(session))}`,
              );
            }
            failures.set(
              label,
              `${label}: ${reported?.message ?? SECTION_UNAVAILABLE}`,
            );
            return undefined;
          }
        };
        const indexRead = readSection("indexes", applicable("indexes"), () =>
          driver.getIndexes(database, schema, table),
        );
        const foreignKeyRead = readSection(
          "foreignKeys",
          applicable("constraints"),
          () => driver.getForeignKeys(database, schema, table),
        );
        const [indexes, constraints, foreignKeys, ddl, triggers] =
          await Promise.all([
            indexRead,
            readSection("constraints", applicable("constraints"), () =>
              driver.getConstraints(database, schema, table, {
                columns,
                indexes: indexRead,
                foreignKeys: foreignKeyRead,
              }),
            ),
            foreignKeyRead,
            readSection(
              "ddl",
              input.includeDdl === true && session.connection.type !== "redis",
              () => driver.getCreateTableDDL(database, schema, table),
            ),
            readSection(
              "triggers",
              applicable("triggers") &&
                typeof driver.getTriggers === "function",
              () => driver.getTriggers(database, schema, table),
            ),
          ]);
        this.assertCurrent(session);

        const notes = (columns as ColumnTypeMetaList).omittedBinaryKeys
          ? [REDIS_BINARY_KEYS_NOTE]
          : [];
        const budget = new McpByteBudget(this.limits, {
          database,
          schema,
          table,
          ...(notes.length > 0 ? { notes } : {}),
        });
        const reasons: string[] = [];
        const keepWithinBudget = <T>(
          items: readonly T[] | undefined,
          label: string,
        ) => {
          if (!items) return undefined;
          const fitted = fitItems(items, budget);
          reasons.push(...this.listTruncationReasons(fitted.dropped, label));
          return fitted.items;
        };
        const sectionErrors = [
          "indexes",
          "constraints",
          "foreignKeys",
          "ddl",
          "triggers",
        ].flatMap((label) => failures.get(label) ?? []);
        const shapedErrors = keepWithinBudget(
          sectionErrors.map((error) => boundErrorText(error)),
          "section errors",
        );
        if (
          shapedErrors?.some((error, index) => error !== sectionErrors[index])
        ) {
          reasons.push(
            "One or more section errors were cut to the error text limit.",
          );
        }
        const visible = (names: string[]) =>
          withoutHiddenColumns(
            session.connection,
            names.map((name) => ({ name })),
          ).map(({ name }) => name);
        const shapedColumns = keepWithinBudget(
          withoutHiddenColumns(session.connection, columns).map(describeColumn),
          "columns",
        );
        const shapedIndexes = keepWithinBudget(
          indexes?.map((index) => ({
            name: index.name,
            columns: visible(index.columns),
            unique: index.unique,
            primary: index.primary,
            ...(index.kind ? { kind: index.kind } : {}),
            ...(index.partial ? { partial: true } : {}),
            ...(index.predicate ? { predicate: index.predicate } : {}),
            ...(index.options ? { options: index.options } : {}),
          })),
          "indexes",
        );
        const shapedForeignKeys = keepWithinBudget(
          foreignKeys?.map(({ generatedName, ...foreignKey }) =>
            generatedName
              ? { ...foreignKey, constraintName: null }
              : foreignKey,
          ),
          "foreign keys",
        );
        const shapedTriggers = keepWithinBudget(
          triggers?.map((trigger) => ({
            name: trigger.name,
            timing: trigger.timing,
            events: trigger.events,
            ...(trigger.enabled === false ? { enabled: false } : {}),
          })),
          "triggers",
        );
        const shapedConstraints = keepWithinBudget(
          constraints?.map((constraint) => ({
            name: constraint.generatedName ? null : constraint.name,
            kind: constraint.kind,
            columns: visible(constraint.columns),
            ...(constraint.referencedTable
              ? {
                  referencedSchema: constraint.referencedSchema,
                  referencedTable: constraint.referencedTable,
                  referencedColumns: constraint.referencedColumns,
                }
              : {}),
            ...(constraint.checkExpression
              ? { checkExpression: constraint.checkExpression }
              : {}),
          })),
          "constraints",
        );
        let shapedDdl: string | undefined;
        if (typeof ddl === "string") {
          shapedDdl = budget.takeText(ddl, this.limits.ddlChars);
          if (shapedDdl === undefined) {
            reasons.push(
              `The DDL was left out to keep the response under the size budget of ${formatBytes(this.limits.responseBytes)}.`,
            );
          } else if (shapedDdl !== ddl) {
            reasons.push(
              shapedDdl === truncateText(ddl, this.limits.ddlChars)
                ? `The DDL was cut to ${this.limits.ddlChars} characters.`
                : `The DDL was cut to keep the response under the size budget of ${formatBytes(this.limits.responseBytes)}.`,
            );
          }
        }
        return {
          payload: {
            database,
            schema,
            table,
            columns: shapedColumns,
            ...(shapedIndexes ? { indexes: shapedIndexes } : {}),
            ...(shapedForeignKeys ? { foreignKeys: shapedForeignKeys } : {}),
            ...(shapedConstraints ? { constraints: shapedConstraints } : {}),
            ...(shapedTriggers?.length ? { triggers: shapedTriggers } : {}),
            ...(shapedDdl !== undefined ? { ddl: shapedDdl } : {}),
            ...(shapedErrors?.length ? { errors: shapedErrors } : {}),
            ...truncationOf(reasons),
            ...(notes.length > 0 ? { notes } : {}),
          },
          rows: shapedColumns?.length ?? 0,
        };
      },
    );
  }

  readTable(
    input: McpReadTableInput,
    signal?: AbortSignal,
  ): Promise<McpToolOutcome> {
    return this.run("read_table", input.connectionId, signal, async (call) => {
      const { connectionId, database, schema, table } = input;
      const pageSize = clampInteger(
        input.pageSize,
        this.limits.defaultRows,
        1,
        this.limits.maxRows,
      );
      if (input.page !== undefined && input.offset !== undefined) {
        throw new McpToolError('Pass either "page" or "offset", not both.');
      }
      const page = input.page ?? 1;
      const maxOffset = BigInt(maxReadOffset(this.limits));
      if (
        !Number.isSafeInteger(page) ||
        page < 1 ||
        BigInt(page - 1) * BigInt(pageSize) > maxOffset
      ) {
        throw new McpToolError(
          `"page" has to be a whole number from 1 to ${maxOffset / BigInt(pageSize) + 1n} with pageSize ${pageSize}: the row offset a page starts at, (page - 1) × pageSize, can be at most ${maxOffset}. Pass a smaller page, or offset.`,
        );
      }
      if (
        input.offset !== undefined &&
        !(
          Number.isSafeInteger(input.offset) &&
          input.offset >= 0 &&
          input.offset <= maxReadOffset(this.limits)
        )
      ) {
        throw new McpToolError(
          `"offset" has to be a whole number from 0 to ${maxReadOffset(this.limits)}.`,
        );
      }
      const offset = input.offset ?? (page - 1) * pageSize;
      const { valueOffset } = input;
      if (
        valueOffset !== undefined &&
        !(Number.isSafeInteger(valueOffset) && valueOffset >= 0)
      ) {
        throw new McpToolError(
          `"valueOffset" has to be a whole number from 0 to ${Number.MAX_SAFE_INTEGER}.`,
        );
      }
      const selected = input.columns;
      if (selected !== undefined) {
        if (selected.length === 0) {
          throw new McpToolError(
            '"columns" is empty: name at least one column, or leave it out to read all of them.',
          );
        }
        const seen = new Set<string>();
        for (const name of selected) {
          if (seen.has(name)) {
            throw new McpToolError(`"columns" names "${name}" more than once.`);
          }
          seen.add(name);
        }
      }
      const filters = (input.filters ?? []).map(toFilterExpression);
      const session = await this.acquire(connectionId, call);
      await this.assertKnownDatabase(session, database, call);
      await this.assertTableSchema(session, input, call);
      const assertSession = () => this.assertCurrent(session);
      const reader = this.createTableReader(session.driver, session.connection);
      const sampledColumns = SAMPLED_COLUMN_ENGINES.has(
        session.connection.type,
      );
      const sampledColumnsHint = sampledColumns
        ? ` On ${session.connection.type === "mongodb" ? "MongoDB" : "DynamoDB"} the column list comes from a sample of the stored ${session.connection.type === "mongodb" ? "documents" : "items"}: sort and filters take only names from it, as describe_table shows them.`
        : "";
      let tableColumns: ColumnTypeMeta[] = [];
      if (sampledColumns || input.sort || filters.length > 0 || selected) {
        tableColumns = withoutHiddenColumns(
          session.connection,
          await this.withTableLookupOnError(session, input, call, () =>
            call.wait(
              reader.getColumns(
                connectionId,
                database,
                schema,
                table,
                [
                  ...filters.map((filter) => filter.column),
                  ...(input.sort ? [input.sort.column] : []),
                ],
                ...(session.connection.type === "redis"
                  ? ([filters] as const)
                  : []),
              ),
            ),
          ),
        );
        if (tableColumns.length === 0)
          await this.assertTableExists(session, input, call);
        assertSession();
        const sortColumn = input.sort?.column;
        if (
          sortColumn !== undefined &&
          !tableColumns.some((column) => column.name === sortColumn)
        ) {
          throw new McpToolError(
            `Cannot sort by "${truncateText(sortColumn, ECHO_CHARS)}": the table has no such column. The table's columns are ${this.columnNameList(tableColumns.map(({ name }) => name))}.${sampledColumnsHint}`,
          );
        }
        const sortMeta = tableColumns.find(({ name }) => name === sortColumn);
        if (
          session.connection.type === "elasticsearch" &&
          sortMeta !== undefined &&
          (sortMeta.name === "_source" ||
            sortMeta.category === "json" ||
            sortMeta.category === "array")
        ) {
          throw new McpToolError(
            `Cannot sort by "${truncateText(sortMeta.name, ECHO_CHARS)}": it holds ${sortMeta.name === "_source" ? "whole documents" : "JSON objects or arrays"}, which have no order. Sort by _id or by a field column.`,
          );
        }
        if (selected && !sampledColumns) {
          this.assertColumnsExist(selected, tableColumns);
        }
        for (const filter of filters) {
          try {
            validateFilterExpressions([filter], tableColumns, {
              listAllowedOperators: true,
            });
          } catch (error) {
            const column = tableColumns.find(
              ({ name }) => name === filter.column,
            );
            const operatorRefused =
              column?.filterable === true &&
              !column.filterOperators.includes(filter.operator);
            const message = error instanceof Error ? error.message : "";
            throw new McpToolError(
              message,
              message,
              column === undefined
                ? sampledColumnsHint
                : operatorRefused &&
                    filter.operator !== "like" &&
                    column.filterOperators.includes("like") &&
                    likeMatchesLiteralText(column)
                  ? OPERATOR_REFUSAL_HINT
                  : "",
            );
          }
        }
      }
      const readPage = (pageNumber: number, skipCount: boolean) =>
        this.withTableLookupOnError(session, input, call, () =>
          call.wait(
            reader.getPage(
              connectionId,
              database,
              schema,
              table,
              pageNumber,
              pageSize,
              filters,
              input.sort
                ? {
                    column: input.sort.column,
                    direction: input.sort.direction ?? "asc",
                  }
                : null,
              {
                skipCount,
                signal: call.signal,
                assertExportSession: assertSession,
              },
            ),
          ),
        );
      const skip = offset % pageSize;
      const firstPage = Math.floor(offset / pageSize) + 1;
      const result = await readPage(
        firstPage,
        input.includeTotalCount !== true,
      ).catch((error: unknown) => {
        if (
          session.connection.type === "dynamodb" &&
          input.includeTotalCount === true &&
          isRequestRefusal(error) &&
          /^Filtering DynamoDB data with the current request was refused/.test(
            requestRefusalMessage(error) ?? "",
          )
        ) {
          throw new McpToolError(
            "includeTotalCount was refused on DynamoDB: these filters are applied in RapiDB, so the total count would read more than 5000 candidate items. The same read without includeTotalCount works and pages through the matches (follow nextOffset); or narrow the filters to a key condition.",
          );
        }
        throw error;
      });
      assertSession();
      let available = result.rows.slice(skip, pageSize);
      const firstTypes = result.rowValueTypes ?? result.mongoValueTypes;
      let availableTypes = available.map(
        (_, index) => firstTypes?.[skip + index],
      );
      let pageColumns = sampledColumns
        ? []
        : withoutHiddenColumns(session.connection, result.columns);
      if (skip > 0 && result.rows.length >= pageSize) {
        const next = await readPage(firstPage + 1, true);
        assertSession();
        const extra = next.rows.slice(0, skip);
        const nextTypes = next.rowValueTypes ?? next.mongoValueTypes;
        available = [...available, ...extra];
        availableTypes = [
          ...availableTypes,
          ...extra.map((_, index) => nextTypes?.[index]),
        ];
        if (!sampledColumns) {
          const known = new Set(pageColumns.map(({ name }) => name));
          pageColumns = [
            ...pageColumns,
            ...withoutHiddenColumns(session.connection, next.columns).filter(
              ({ name }) => !known.has(name),
            ),
          ];
        }
      }
      if (selected && tableColumns.length === 0 && !sampledColumns) {
        this.assertColumnsExist(selected, pageColumns);
      }

      const typeOf = new Map<string, string>();
      for (const column of [...tableColumns, ...pageColumns]) {
        typeOf.set(column.name, columnTypeName(column));
      }
      const sampledNames = new Set(tableColumns.map(({ name }) => name));
      if (sampledColumns) {
        for (const [index, row] of available.entries()) {
          for (const name of Object.keys(row)) {
            const type = availableTypes[index]?.[name]?.nativeType;
            if (type !== undefined && !typeOf.has(name)) typeOf.set(name, type);
          }
        }
      }
      const names =
        selected ??
        (sampledColumns
          ? [...new Set([...sampledNames, ...available.flatMap(Object.keys)])]
          : pageColumns.map(({ name }) => name));
      const columns = names.map((name) => ({
        name,
        type: typeOf.get(name) ?? null,
      }));
      const countKnown =
        input.includeTotalCount === true &&
        result.totalCountIsLowerBound !== true;
      const lowerBoundExact =
        input.includeTotalCount === true &&
        result.totalCountIsLowerBound === true &&
        skip === 0 &&
        !sampledColumns;
      const countMayBeKept = countKnown && result.totalCountFromCache === true;
      const inconsistentCount =
        countKnown && available.length === 0 && offset < result.totalCount;
      const absent = sampledColumns
        ? (selected ?? []).filter(
            (name) =>
              !typeOf.has(name) &&
              !available.some((row) => Object.hasOwn(row, name)),
          )
        : [];
      const notes = [
        ...(result.omittedBinaryKeys === true ? [REDIS_BINARY_KEYS_NOTE] : []),
        ...(session.connection.type === "sqlite"
          ? sqliteStoredTextFilterNotes(filters, tableColumns)
          : []),
        ...(absent.length > 0
          ? [
              `No row read here, and none in the sample the column list comes from, has the field(s) ${truncateText(JSON.stringify(absent), this.limits.columnNamesChars)}: they are returned as null. Check the spelling if no page has them.`,
            ]
          : []),
        ...(input.includeTotalCount === true && !countKnown
          ? [
              lowerBoundExact
                ? "The row count could not be read, so totalCount is left out."
                : "The row count could not be read, so totalCount is left out and hasMore is true for every full page.",
            ]
          : []),
        ...(countMayBeKept ? [DYNAMODB_KEPT_COUNT_NOTE] : []),
        ...(inconsistentCount
          ? [
              "The count and page disagree: the page is empty. The data may have changed; retry from the start. No nextOffset was returned.",
            ]
          : []),
        ...(filters.some(
          (filter) =>
            filter.operator === "like" &&
            typeof filter.value === "string" &&
            LIKE_WILDCARD_LOOKALIKES.test(filter.value) &&
            likeMatchesLiteralText(
              tableColumns.find(({ name }) => name === filter.column),
            ),
        )
          ? [
              LIKE_LITERAL_NOTE +
                (session.connection.type === "pg" ||
                session.connection.type === "mysql" ||
                (session.connection.type === "sqlite" &&
                  !isAnonymousSQLiteDatabase(session.connection))
                  ? " For a prefix, use run_query with LIKE 'x%'."
                  : " The table filters do not offer a prefix comparison."),
            ]
          : []),
      ];
      const budget = new McpByteBudget(this.limits, columns);
      for (const note of notes) budget.take(note);
      if (result.uniqueOrder === false) budget.take(NON_UNIQUE_ORDER_NOTE);
      const movedStartNote =
        valueOffset !== undefined && valueOffset > 0
          ? movedPartStartNote(valueOffset)
          : undefined;
      if (movedStartNote !== undefined) budget.take(movedStartNote);
      const isRedis = session.connection.type === "redis";
      const oracleNumbers =
        session.connection.type === "oracle"
          ? names.map((name) => oracleNumberKind(typeOf.get(name)))
          : undefined;
      const mongoDriver =
        session.connection.type === "mongodb" &&
        session.driver instanceof lazy.mongodb.MongoDBDriver
          ? session.driver
          : undefined;
      const redisDriver =
        isRedis && session.driver instanceof lazy.redis.RedisDriver
          ? session.driver
          : undefined;
      const rawCells = available.map((row) => {
        const stored = mongoDriver?.tableRowDocument(row);
        const labelled = redisDriver?.tableRowLabelledValue(row);
        return names.map((name) =>
          labelled !== undefined && name === "value"
            ? labelled
            : stored && Object.hasOwn(stored, name)
              ? mongoTypedCell(stored[name], ownCell(row, name))
              : ownCell(row, name),
        );
      });
      const cells = rawCells.map((row) =>
        row.map((cell, index) => {
          if (oracleNumbers?.[index] !== undefined) {
            return oracleNumberCell(cell, oracleNumbers[index]);
          }
          if (session.connection.type === "mssql")
            return mssqlSnapshotDisplay(cell, typeOf.get(names[index])) ?? cell;
          return isRedis ? redisBinaryAsText(cell) : cell;
        }),
      );
      const notLoaded = (count: number) =>
        isRedis &&
        rawCells
          .slice(0, count)
          .some((row) => row.some(isRedisNotLoadedValueSnapshot));
      const markerWithOffset =
        isRedis &&
        valueOffset !== undefined &&
        valueOffset > 0 &&
        rawCells.some((row) => row.some(isRedisOversizedValueSnapshot));
      if (markerWithOffset) {
        notes.push(REDIS_MARKER_OFFSET_NOTE);
        budget.take(REDIS_MARKER_OFFSET_NOTE);
      }
      if (notLoaded(rawCells.length)) budget.take(REDIS_NOT_LOADED_NOTE);
      const shaped = shapeRows(cells, this.limits, budget, valueOffset);
      const returned = shaped.rows.length;
      const shownNames = sampledColumns
        ? new Set([
            ...sampledNames,
            ...available.slice(0, returned).flatMap(Object.keys),
          ])
        : undefined;
      const columnIndexes = columns.flatMap(({ name }, index) =>
        !shownNames || selected || shownNames.has(name) ? [index] : [],
      );
      if (notLoaded(returned)) {
        notes.push(REDIS_NOT_LOADED_NOTE);
      }
      if (returned === 0 && shaped.droppedRows > 0) {
        throw new McpToolError(
          valueOffset === undefined
            ? `The row at offset ${offset} does not fit the response size budget of ${formatBytes(this.limits.responseBytes)} on its own. Select fewer columns with "columns", or read its long values in parts with valueOffset.`
            : `The row at offset ${offset} does not fit the response size budget of ${formatBytes(this.limits.responseBytes)} on its own, even with each value cut to a part. Select fewer columns with "columns".`,
        );
      }
      if (movedStartNote !== undefined && (shaped.movedPartStarts ?? 0) > 0) {
        notes.push(movedStartNote);
      }
      const hasMore =
        returned > 0 &&
        (shaped.droppedRows > 0 ||
          ((countKnown && !countMayBeKept) || lowerBoundExact
            ? offset + returned < result.totalCount
            : available.length === pageSize));
      if (hasMore && result.uniqueOrder === false) {
        notes.push(NON_UNIQUE_ORDER_NOTE);
      }
      const nextOffset = offset + returned;
      const reasons = this.rowTruncationReasons(
        shaped,
        `The rest were not skipped: continue with offset ${nextOffset} (nextOffset), the same pageSize, filters${
          valueOffset !== undefined ? ", sort and valueOffset" : " and sort"
        }${
          input.offset === undefined
            ? `, not with page ${page + 1}, which starts after them`
            : ""
        }; this is exact only while the data is unchanged and the effective order is unique. To get whole pages, select fewer columns with "columns" or use a pageSize of at most ${returned}.`,
        session.connection,
        "read_table",
      );
      return {
        payload: {
          database,
          schema,
          table,
          ...(input.offset === undefined ? { page } : {}),
          offset,
          pageSize,
          ...(valueOffset !== undefined ? { valueOffset } : {}),
          columns: columnIndexes.map((index) => {
            const column = columns[index];
            return shownNames && !shownNames.has(column.name)
              ? { ...column, type: null }
              : column;
          }),
          rows: shaped.rows.map((row) =>
            columnIndexes.map((index) => row[index]),
          ),
          rowCount: returned,
          ...(countKnown ? { totalCount: result.totalCount } : {}),
          hasMore,
          ...(hasMore ? { nextOffset } : {}),
          ...truncationOf(reasons),
          ...(notes.length > 0 ? { notes } : {}),
        },
        rows: returned,
      };
    });
  }

  private assertColumnsExist(
    selected: readonly string[],
    columns: readonly Pick<ColumnTypeMeta, "name">[],
  ): void {
    if (columns.length === 0) return;
    const known = new Set(columns.map(({ name }) => name));
    const unknown = selected.filter((name) => !known.has(name));
    if (unknown.length === 0) return;
    throw new McpToolError(
      `"columns" names no such column: ${this.columnNameList(unknown, this.limits.columnNamesChars / 2)}. The table's columns are ${this.columnNameList([...known])}.`,
    );
  }

  private columnNameList(
    names: readonly string[],
    maxChars = this.limits.columnNamesChars,
  ): string {
    return truncateText(JSON.stringify(names), Math.floor(maxChars));
  }

  runQuery(
    input: McpRunQueryInput,
    signal?: AbortSignal,
  ): Promise<McpToolOutcome> {
    return this.run("run_query", input.connectionId, signal, async (call) => {
      const { connectionId, query } = input;
      const connection = this.requireConnection(connectionId);
      const connectionType = connection.type;
      const rowLimit = clampInteger(
        input.maxRows,
        this.limits.defaultRows,
        1,
        this.limits.maxRows,
      );
      if (input.database !== undefined) {
        if (connectionType !== "pg") {
          throw new McpToolError(
            '"database" can only be selected for PostgreSQL connections. Qualify object names in the query instead.',
          );
        }
        if (!isPostgresQueryDatabase(input.database)) {
          throw new McpToolError('"database" is not a valid database name.');
        }
      }
      this.preflight(connection, query, rowLimit);
      const session = await this.acquire(connectionId, call);
      const current = this.requireConnection(connectionId);
      if (current.type !== connectionType) {
        throw new McpToolError(SESSION_CHANGED_MESSAGE);
      }
      if (input.database !== undefined) {
        await this.assertKnownDatabase(session, input.database, call);
      }
      const prepared = this.preflight(current, query, rowLimit);
      this.assertCurrent(session);

      const result = await call
        .wait(
          session.driver.query(query, undefined, {
            readOnly: true,
            signal: call.signal,
            deadline: call.deadline,
            ...(prepared.driverBounded
              ? { hardCap: prepared.hardCapProbeLimit, allowShortRead: true }
              : {}),
            ...(input.database !== undefined
              ? { database: input.database }
              : {}),
            ...(current.type === "mongodb" ? { sampleRows: rowLimit } : {}),
          }),
        )
        .catch((error: unknown) => {
          const reported =
            current.type === "sqlite" && splitSQLiteScript(query).length > 1
              ? describeDatabaseReportedError(error)
              : undefined;
          if (!reported) throw error;
          throw new McpToolError(
            partialFailureMessage(0),
            `script stopped part-way: database error (${reported.code})`,
          );
        });
      this.assertCurrent(session);

      const readResult = formatQueryResult(result, rowLimit);
      const formatted =
        current.type === "mongodb"
          ? withMongoTypedCells(readResult)
          : readResult;
      const failedPartWay = formatted.error !== undefined;
      const noHits =
        current.type === "elasticsearch" &&
        !formatted.resultSets?.length &&
        formatted.columns.length === 1 &&
        formatted.columns[0] === "total" &&
        (result.responseMetadata ?? []).some(
          (metadata) => metadata.hits !== undefined,
        );
      const redisReplies =
        current.type === "redis"
          ? lazy.redis.redisStatementRepliesOf(result)
          : undefined;
      const countedRequests = new Set(
        (result.responseMetadata ?? []).flatMap((metadata) =>
          metadata.hits !== undefined && typeof metadata.request === "number"
            ? [`statement-${metadata.request}`]
            : [],
        ),
      );
      const statementSets =
        current.type === "elasticsearch"
          ? statementResultSetsOf(result)?.map((set) =>
              set.columns.length === 1 &&
              set.columns[0] === "total" &&
              countedRequests.has(set.id)
                ? { ...set, columns: [], columnMeta: [], rows: [], rowCount: 0 }
                : set,
            )
          : redisReplies?.map(({ set }) => set);
      const sources =
        failedPartWay && current.type === "redis" && redisReplies === undefined
          ? []
          : noHits
            ? [{ ...formatted, columns: [], rows: [], truncated: false }]
            : statementSets !== undefined
              ? (formatQueryResult(
                  {
                    columns: [],
                    rows: [],
                    rowCount: 0,
                    executionTimeMs: 0,
                    resultSets: statementSets,
                  },
                  rowLimit,
                ).resultSets ?? [])
              : formatted.resultSets?.length
                ? formatted.resultSets
                : (result.statementRows?.length ?? 0) > 1
                  ? splitStatementRows(
                      formatted,
                      result.statementRows ?? [],
                      result.statementTruncated,
                    )
                  : [formatted];
      const nativeMetadata =
        current.type === "dynamodb" || current.type === "elasticsearch"
          ? (result.responseMetadata ?? []).flatMap((metadata, index) => {
              const {
                LastEvaluatedKey,
                Count,
                ScannedCount,
                UnprocessedKeys,
                hits,
                Select,
                pit_id,
                terminated_early,
              } = metadata;
              const entry = {
                request: metadata.request ?? index + 1,
                ...(Select !== undefined ? { select: Select } : {}),
                ...(pit_id !== undefined ? { pitId: pit_id } : {}),
                ...(LastEvaluatedKey !== undefined
                  ? { lastEvaluatedKey: LastEvaluatedKey }
                  : {}),
                ...(Count !== undefined ? { count: Count } : {}),
                ...(ScannedCount !== undefined
                  ? { scannedCount: ScannedCount }
                  : {}),
                ...(UnprocessedKeys !== undefined
                  ? { unprocessedKeys: UnprocessedKeys }
                  : {}),
                ...(hits !== undefined ? { hits } : {}),
                ...(terminated_early === true ? { terminatedEarly: true } : {}),
              };
              return Object.keys(entry).length === 1 ? [] : [entry];
            })
          : undefined;
      const failed = result.failedStatement;
      const shownError =
        formatted.error !== undefined && failed?.of === 1
          ? describeDatabaseReportedError(reportedQueryErrorOf(result))
          : undefined;
      const shownErrorText = shownError && boundErrorText(shownError.message);
      const shapedSets = this.shapeResultSets(
        redisReplies
          ? sources.map((source, index) => ({
              ...source,
              wholeColumns: redisReplies[index]?.scan?.nameColumns,
            }))
          : current.type === "elasticsearch"
            ? sources.map(withSortValuesAsJson)
            : sources,
        rowLimit,
        current,
        {
          driverOmittedSets: formatted.resultSetsTruncated,
          nativeMetadata:
            nativeMetadata ?? (redisReplies && redisScanCursors(redisReplies)),
          ...(current.type === "dynamodb"
            ? { nativePageRows: result.rows.length }
            : {}),
          ...(formatted.error !== undefined
            ? {
                reserve: [
                  partialFailureMessage(
                    sources.length,
                    0,
                    failed,
                    shownErrorText,
                  ),
                ],
              }
            : {}),
        },
      );
      const redisScanNotes = redisReplies
        ? settleRedisScanCursors(shapedSets, sources, redisReplies)
        : [];
      const { resultSets, returnedRows } = shapedSets;
      const partialCounts =
        current.type === "dynamodb"
          ? (nativeMetadata ?? []).filter(
              (entry) =>
                entry.select === "COUNT" &&
                entry.lastEvaluatedKey !== undefined &&
                entry.count !== undefined,
            )
          : [];
      const stoppedEarly =
        current.type === "elasticsearch"
          ? (nativeMetadata ?? []).filter(
              (entry) => entry.terminatedEarly === true,
            )
          : [];
      if (stoppedEarly.length > 0) {
        const one = stoppedEarly.length === 1;
        shapedSets.payload.truncated = true;
        shapedSets.payload.truncationReasons = [
          ...(shapedSets.payload.truncationReasons ?? []),
          `${requestsNamed(stoppedEarly)} stopped early (terminate_after): Elasticsearch returned only the hits ${one ? "it" : "they"} collected before stopping, and ${one ? "its hit total counts" : "their hit totals count"} only those, not every match. Send the ${one ? "search" : "searches"} without terminate_after for all of them.`,
        ];
      }
      const untrackedTotals =
        current.type === "elasticsearch"
          ? (nativeMetadata ?? []).filter(
              (entry) =>
                (entry.hits as { total?: unknown } | undefined)?.total === null,
            )
          : [];
      if (partialCounts.length > 0) {
        const [entry] = partialCounts;
        shapedSets.payload.truncated = true;
        shapedSets.payload.truncationReasons = [
          ...(shapedSets.payload.truncationReasons ?? []),
          partialCounts.length === 1
            ? `Request ${String(entry.request)} counted one native page only: count ${String(entry.count)} (scannedCount ${String(entry.scannedCount ?? "?")}) is not the total. DynamoDB stopped at its 1 MB page limit or the request's Limit and returned lastEvaluatedKey. For the full count, send the same request with ExclusiveStartKey set to that lastEvaluatedKey and add up the counts until no lastEvaluatedKey comes back.`
            : `${requestsNamed(partialCounts)} counted one native page only: their counts (count and scannedCount in responseMetadata) are not totals. DynamoDB stopped at its 1 MB page limit or the request's Limit and returned lastEvaluatedKey. For a full count, send the same request with ExclusiveStartKey set to its lastEvaluatedKey and add up the counts until no lastEvaluatedKey comes back.`,
        ];
      }
      const withheldKeys =
        current.type === "dynamodb" && returnedRows < result.rows.length
          ? [...withheldDynamoDbKeys(nativeMetadata ?? [], returnedRows)]
          : [];
      let error: string | undefined;
      if (formatted.error !== undefined) {
        error = partialFailureMessage(
          sources.length,
          resultSets.length,
          failed,
          shownErrorText,
        );
        logger.warn(
          `MCP run_query on "${current.name}" stopped part-way: ${
            formatted.serverReportedError === true
              ? "database error in a later statement"
              : this.logDetail(formatted.error, this.secretContext(session))
          }`,
        );
      }
      const missingCollections =
        current.type === "mongodb"
          ? await this.missingMongoCollections(session, query, call)
          : [];
      const notes = [
        ...(formatted.warnings ?? []).map((warning) => boundErrorText(warning)),
        ...(missingCollections.length > 0
          ? [
              `${missingCollections.length === 1 ? "Collection" : "Collections"} ${truncateText(missingCollections.map((name) => JSON.stringify(name)).join(", "), ECHO_CHARS)} ${missingCollections.length === 1 ? "does" : "do"} not exist in database "${truncateText(resolveMongoDatabaseName(current), ECHO_CHARS)}". MongoDB answers a read of a missing collection with no documents (and countDocuments with 0), as the shell does. Check the name with list_objects.`,
            ]
          : []),
        ...(noHits
          ? [
              `No document is returned: the hit total is ${describeHitTotal(result.responseMetadata)} (in responseMetadata). A search with "size": 0 and no aggregations returns only that total.`,
            ]
          : []),
        ...((redisReplies?.length ?? 0) > 1
          ? [
              "Each statement of the script has a result set of its own, in order.",
            ]
          : []),
        ...redisScanNotes,
        ...(untrackedTotals.length === 0
          ? []
          : untrackedTotals.length === 1
            ? [
                `${requestsNamed(untrackedTotals)} did not count its hits ("track_total_hits": false): its hit total is unknown (null), not a count.`,
              ]
            : [
                `${requestsNamed(untrackedTotals)} did not count their hits ("track_total_hits": false): their hit totals are unknown (null), not counts.`,
              ]),
        ...(statementSets !== undefined && current.type === "elasticsearch"
          ? [
              "Each request of the script has its own result set(s), in order. A search returns its hits; one with aggregations or suggestions has a summary set (total, aggregations) before them, and one without hits, aggregations or suggestions has an empty set. Hit totals are in responseMetadata, by request.",
            ]
          : []),
        ...(result.statementRows !== undefined &&
        result.statementRows.length > 1 &&
        !formatted.resultSets?.length
          ? [
              "Each statement of the script has a result set of its own, in order, with only the fields of its own documents.",
            ]
          : []),
        ...(shapedSets.payload.responseMetadata?.some(
          (entry) => entry.lastEvaluatedKey !== undefined,
        )
          ? [
              "To continue a DynamoDB native page, pass its lastEvaluatedKey (LastEvaluatedKey) as ExclusiveStartKey.",
            ]
          : []),
        ...(withheldKeys.length === 0
          ? []
          : (nativeMetadata?.length ?? 0) > 1
            ? [
                `The DynamoDB continuation key of request${withheldKeys.length === 1 ? "" : "s"} ${describeNumberList(withheldKeys.map((entry) => Number(entry.request)))} was withheld because this response omitted rows of ${withheldKeys.length === 1 ? "it" : "them"}; ${DYNAMODB_RETRY_PAGE}.`,
              ]
            : [
                `The DynamoDB continuation key was withheld because this response omitted rows; ${DYNAMODB_RETRY_PAGE}.`,
              ]),
      ];
      const payload = {
        ...shapedSets.payload,
        ...(error !== undefined ? { error } : {}),
        executionTimeMs: formatted.executionTimeMs,
      };
      const fittedNotes = fitNotes(payload, notes, this.limits);
      return {
        payload: {
          ...shapedSets.payload,
          ...(error !== undefined ? { error } : {}),
          ...(fittedNotes.length > 0 ? { notes: fittedNotes } : {}),
          executionTimeMs: formatted.executionTimeMs,
        },
        rows: returnedRows,
        isError: error !== undefined,
      };
    });
  }

  async executeWrite(
    input: McpExecuteWriteInput,
    signal: AbortSignal = new AbortController().signal,
    authority?: McpWriteAuthority,
  ): Promise<McpToolOutcome> {
    const startedAt = Date.now();
    const { connectionId, statement, database, reason } = input;
    const manager = this.connectionManager;
    let label = "execute_write";
    let holdsDialog = false;
    const ended = new AbortController();
    const progress: McpWriteProgress = {};
    let asked = false;
    let userChoseRun = false;
    const notice = getMcpWriteNotRunNotice();
    const notRun = (
      message: string,
      logMessage: string,
      details?: { code: string; statementSent: false },
    ): McpToolOutcome => {
      logger.warn(
        `MCP ${label}: not run after ${Date.now() - startedAt} ms: ${logMessage}`,
      );
      return { isError: true, text: this.encodeError(message, "", details) };
    };
    try {
      const connection = this.requireConnection(connectionId);
      label = `execute_write on "${connection.name}"`;
      if (!manager.isConnectionWritableByMcp(connection)) {
        let readPointer: string | undefined;
        try {
          readPointer =
            statement.trim() === "" || isAnonymousSQLiteDatabase(connection)
              ? undefined
              : this.pureReadRefusal(connection, statement);
        } catch {
          readPointer = undefined;
        }
        return notRun(
          readPointer
            ? `${WRITES_NOT_ENABLED(connection.name)} ${readPointer.replace(/^execute_write runs only writes, and this statement only reads/, "This statement only reads")}`
            : WRITES_NOT_ENABLED(connection.name),
          "connection not enabled for MCP writes",
        );
      }
      if (isAnonymousSQLiteDatabase(connection)) {
        return notRun(WRITE_IN_MEMORY_SQLITE, "in-memory SQLite database");
      }
      const confirm = getMcpWriteConfirmation();
      if (!confirm || authority?.isCurrent() !== true) {
        return notRun(WRITES_UNAVAILABLE, "no confirmation available");
      }
      if (statement.trim() === "") {
        return notRun('"statement" is empty.', "empty statement");
      }
      const ambiguous = AMBIGUOUS_STATEMENT_CHARACTER.exec(statement);
      if (ambiguous) {
        return notRun(
          WRITE_AMBIGUOUS_CHARACTER(ambiguous[0].codePointAt(0) ?? 0),
          "statement has a NUL, an unusual line break or a lone surrogate",
        );
      }
      if (
        reason !== undefined &&
        reason.length > this.limits.writeReasonChars
      ) {
        return notRun(
          `"reason" is longer than ${this.limits.writeReasonChars} UTF-16 code units (an emoji is two).`,
          "reason too long",
        );
      }
      if (database !== undefined) {
        if (connection.type !== "pg") {
          return notRun(
            '"database" can only be selected for PostgreSQL connections. Qualify object names in the statement instead.',
            "database selected on a connection that is not PostgreSQL",
          );
        }
        if (!isPostgresQueryDatabase(database)) {
          return notRun(
            '"database" is not a valid database name.',
            "invalid database name",
          );
        }
      }
      const blocked = this.writePreflight(connectionId, statement);
      if (blocked) return notRun(blocked, "refused by the pre-flight");
      let parsed: McpParsedWrite | undefined;
      try {
        parsed = parseNonSqlWrite(connection.type, statement);
        if (
          parsed
            ? parsed.operations.items.length === 0
            : !hasExecutableSql(connection.type, statement)
        ) {
          return notRun(
            '"statement" contains no executable statements.',
            "empty parsed statement",
          );
        }
      } catch (error) {
        return notRun(
          boundErrorText(normalizeUnknownError(error).message),
          "refused by the driver's parser",
        );
      }
      const onlyReads = this.pureReadRefusal(connection, statement);
      if (onlyReads) return notRun(onlyReads, "only reads");
      this.assertCanOpen(connection);
      if (this.writeConfirmationOpen) {
        return notRun(WRITE_DIALOG_BUSY, "another write is waiting", {
          code: WRITE_CONFIRMATION_BUSY,
          statementSent: false,
        });
      }
      if (signal.aborted) {
        return notRun(CLIENT_CANCELLED.message, CLIENT_CANCELLED.logMessage);
      }
      this.writeConfirmationOpen = true;
      holdsDialog = true;

      const sessionKey = await this.writeSessionKey(connection, signal);
      const generation = manager.getConnectionSessionGeneration(connectionId);
      const file =
        connection.type === "sqlite"
          ? sqliteFileIdentity(connection.filePath ?? "")
          : undefined;
      if (connection.type === "sqlite" && file === undefined) {
        return notRun(SESSION_CHANGED_MESSAGE, "SQLite file not found");
      }
      if (signal.aborted) {
        return notRun(CLIENT_CANCELLED.message, CLIENT_CANCELLED.logMessage);
      }
      if (database !== undefined) {
        const checked = await this.run(
          "execute_write",
          connectionId,
          signal,
          async (call) => {
            const session = await this.acquire(connectionId, call);
            await this.assertKnownDatabase(session, database, call);
            return { payload: {}, logNote: "database checked before asking" };
          },
          { label },
        );
        if (checked.isError) return checked;
      }
      const changesSchema =
        parsed?.mayChangeSchema ??
        (mayQueryChangeSchema(manager, connectionId, statement) ||
          mayRunSchemaChangingCode(
            statement,
            PURE_READ_SQL_DIALECTS[connection.type] ?? "sql",
          ));
      const confirmation = {
        connectionName: connection.name,
        engine: connection.type,
        target: describeWriteTarget(connection, database),
        statement,
        ...(parsed ? { operations: parsed.operations } : {}),
        mayChangeSchema: changesSchema,
        ...(reason !== undefined && reason.trim() !== "" ? { reason } : {}),
      };
      const targetStaleReason = (): string | undefined => {
        if (signal.aborted) return WRITE_CLIENT_CANCELLED;
        if (!authority.isCurrent()) return WRITE_AUTHORITY_CHANGED;
        const current = manager.getConnection(connectionId);
        if (
          !current ||
          current.type !== connection.type ||
          !this.isExposed(current) ||
          !manager.isConnectionWritableByMcp(current)
        ) {
          return WRITE_CONNECTION_CHANGED;
        }
        return manager.getQueryTargetSessionKey(connectionId) === sessionKey &&
          manager.getConnectionSessionGeneration(connectionId) === generation &&
          (file === undefined ||
            sqliteFileIdentity(connection.filePath ?? "") === file)
          ? undefined
          : WRITE_SESSION_CHANGED;
      };
      const beforePrompt = targetStaleReason();
      if (beforePrompt !== undefined) {
        return notRun(
          writeNotRun(beforePrompt),
          `stale target: ${beforePrompt}`,
        );
      }
      const dialogStartedAt = Date.now();
      asked = true;
      const answered = (async () => confirm(confirmation, ended.signal))().then(
        (choice) => choice === true,
        (error: unknown) => {
          logger.warn(
            `MCP ${label}: the confirmation dialog failed: ${errorKind(error)}`,
          );
          return false;
        },
      );
      holdsDialog = false;
      void answered.finally(() => {
        this.writeConfirmationOpen = false;
      });
      void answered.then((run) => {
        userChoseRun = run;
        if (run && ended.signal.aborted) notice?.(String(ended.signal.reason));
      });
      const outcome = await this.awaitConfirmation(answered, signal);
      if (outcome === "timeout") {
        progress.reason = writeTooLate(this.limits.writeConfirmationMs);
        const message = writeNotConfirmedInTime(
          this.limits.writeConfirmationMs,
        );
        return notRun(message, "not confirmed in time");
      }
      if (outcome === "aborted") {
        progress.reason = WRITE_CLIENT_CANCELLED;
        return notRun(
          CLIENT_CANCELLED.message,
          "cancelled by the client while the confirmation was open",
        );
      }
      if (outcome === "declined") {
        return notRun(WRITE_DECLINED, "declined by the user");
      }

      const staleReason = (): string | undefined => {
        if (signal.aborted) return WRITE_CLIENT_CANCELLED;
        if (Date.now() - dialogStartedAt > this.limits.writeConfirmationMs) {
          return writeTooLate(this.limits.writeConfirmationMs);
        }
        return targetStaleReason();
      };
      const stale = staleReason();
      if (stale !== undefined) {
        progress.reason = stale;
        return notRun(writeNotRun(stale), `stale confirmation: ${stale}`);
      }
      const staleError = (reason: string) => {
        progress.reason = reason;
        return new McpToolError(
          writeNotRun(reason),
          `stale confirmation: ${reason}`,
        );
      };
      const write: McpConfirmedWrite = {
        input,
        connection,
        sessionKey,
        file,
        changesSchema,
        progress,
        assertValid() {
          const reason = staleReason();
          if (reason !== undefined) throw staleError(reason);
        },
        sessionChangedError: () => staleError(WRITE_SESSION_CHANGED),
      };
      return await this.run(
        "execute_write",
        connectionId,
        signal,
        (call) => this.runConfirmedWrite(write, call),
        {
          label,
          usesDatabase: false,
          onFailure: (message) => {
            progress.reason ??= message;
          },
        },
      );
    } catch (error) {
      const failure = await this.describeFailure({
        error,
        timeoutMessage: undefined,
        cancelled: signal.aborted,
        connectionId,
        sessionEnded: false,
        startedAt,
      });
      progress.reason ??= failure.message;
      return notRun(failure.message, failure.logMessage);
    } finally {
      if (holdsDialog) this.writeConfirmationOpen = false;
      if (asked && !progress.sent) {
        const why = progress.reason ?? "the request ended";
        if (userChoseRun) notice?.(why);
        ended.abort(why);
      }
    }
  }

  private async sendWrite(
    write: McpConfirmedWrite,
    driver: IDBDriver,
    call: McpCall,
  ): Promise<McpCallResult> {
    write.progress.sent = true;
    call.writeSent = true;
    const { connection, sessionKey, changesSchema } = write;
    const { connectionId, statement, database } = write.input;
    const manager = this.connectionManager;
    const rowLimit = this.limits.defaultRows;
    void manager
      .addToHistory(connectionId, statement, database, sessionKey)
      .catch((error: unknown) => {
        logger.error("Failed to save query history", error);
      });
    let schemaRefreshed = false;
    let execution:
      | { result: QueryResult }
      | { error: unknown; notSent: boolean };
    const sentAt = Date.now();
    try {
      execution = {
        result: await driver.query(statement, undefined, {
          ...(database !== undefined ? { database } : {}),
          ...(manager.getDriverCapabilities(connectionId)?.boundedQueryResults
            ? { hardCap: rowLimit + 1 }
            : {}),
          ownSession: true,
          ...(connection.type === "mongodb"
            ? { omitRawWriteDiagnostics: true }
            : {}),
          ...(connection.type === "dynamodb"
            ? { nativeWriteIntent: true }
            : {}),
        }),
      };
    } catch (error) {
      execution =
        error instanceof DriverTimeoutError && error.writeReport
          ? {
              result: {
                columns: [],
                rows: [],
                rowCount: 0,
                executionTimeMs: Date.now() - sentAt,
                error: error.message,
                writeReport: error.writeReport,
              },
            }
          : { error, notSent: isQueryNotSent(error) };
    }
    const notSent = "notSent" in execution && execution.notSent;
    let schemaNote: string | undefined;
    if (changesSchema && !notSent) {
      try {
        if (
          manager.getQueryTargetSessionKey(connectionId) === sessionKey &&
          (connection.type === "sqlite" ||
            manager.getDriver(connectionId) === driver)
        ) {
          manager.refreshSchemaCache(connectionId);
          schemaRefreshed = true;
        } else {
          schemaNote = WRITE_SCHEMA_NOT_REFRESHED;
        }
      } catch (error) {
        schemaNote =
          "RapiDB could not request an explorer refresh. Refresh it manually if the schema changed.";
        logger.warn(
          `MCP execute_write: explorer refresh failed (${errorKind(error)})`,
        );
      }
    }
    const schema = changesSchema
      ? { schemaRefreshed, ...(schemaNote ? { schemaNote } : {}) }
      : {};
    const failed = (
      payload: Record<string, unknown>,
      logNote: string,
    ): McpCallResult =>
      this.encodeWriteResult({
        payload: { ...payload, ...schema },
        isError: true,
        logNote,
      });
    const unknown = async (
      cause: string,
      error?: unknown,
    ): Promise<McpCallResult> =>
      failed(
        {
          error: writeOutcomeUnknown(
            error,
            driver,
            await this.lostConnectionSummary(error, connectionId, {
              since: sentAt,
              cancelled: call.cancelledByClient(),
              driverDidNotAnswer: false,
            }),
          ),
          outcome: "unknown",
        },
        `outcome unknown (${cause})`,
      );
    if ("error" in execution) {
      const { error } = execution;
      if (notSent) {
        const lost = connectionLossSummary(error);
        return failed(
          {
            error: isRequestRefusal(error)
              ? `The statement was not sent: ${requestRefusalMessage(error)}`
              : lost
                ? `The statement was not sent: ${lost} ${CHECK_NETWORK_ACCESS}`
                : WRITE_NOT_SENT,
            outcome: "failed",
          },
          `not sent (${errorKind(error)})`,
        );
      }
      const leftOpen = openTransactionRollbackOf(error);
      if (leftOpen) {
        return failed(
          describeOpenTransactionRollback(leftOpen),
          `transaction left open, rolled back (earlier work: ${leftOpen.earlierWork})`,
        );
      }
      const failedNote = (noEffect: string | undefined) =>
        isQueryBatchRolledBack(error)
          ? writeRolledBackNote()
          : noEffect !== undefined
            ? writeNothingTookEffect(noEffect)
            : WRITE_FAILED_NOTE;
      const reported = describeDatabaseReportedError(error);
      if (reported && driver.isConnected() !== false) {
        const noEffect =
          queryNoEffectReason(error) ??
          (connection.type === "sqlite" && isMutationNotExecutedError(error)
            ? SQLITE_ROLLED_BACK
            : undefined);
        return failed(
          {
            error: reported.message,
            outcome: "failed",
            note: failedNote(noEffect),
          },
          `database error (${reported.code})${noEffect !== undefined ? ", nothing took effect" : ""}`,
        );
      }
      const hidden = describeHiddenDatabaseError(error);
      if (hidden && driver.isConnected() !== false) {
        return failed(
          {
            error: `The database reported an error (code ${hidden.code}). Its text is not shown here: errors of this kind can describe the server or the session rather than the statement.`,
            outcome: "failed",
            note: failedNote(queryNoEffectReason(error)),
          },
          `database error, text withheld (${hidden.code})`,
        );
      }
      if (
        connection.type === "oracle" &&
        lazy.oracle.isOracleCompilationFailure(error)
      ) {
        return failed(
          {
            error: `Outcome unknown: check the database. Oracle saved the object with compilation errors (ORA-24344): the CREATE ran and, as DDL, committed, so the invalid object stays, with any work the script did before it. ${WRITE_CHECK_BEFORE_RETRY}`,
            outcome: "unknown",
            databaseError: boundErrorText(
              error instanceof Error ? error.message : String(error),
              WRITE_DATABASE_ERROR_CHARS,
            ),
          },
          "outcome unknown (Oracle object saved with compilation errors)",
        );
      }
      return unknown(errorKind(error), error);
    }
    const { result } = execution;
    try {
      if (
        result.error !== undefined &&
        !result.writeReport &&
        (result.serverReportedError !== true || driver.isConnected() === false)
      ) {
        return unknown("script stopped part-way");
      }
      const databaseError =
        result.error === undefined
          ? undefined
          : (describeReportedResultError(result) ??
            (connection.type === "sqlite" && result.serverReportedError === true
              ? result.error
              : undefined));
      const shownDatabaseError =
        databaseError === undefined
          ? {}
          : {
              databaseError: boundErrorText(
                databaseError,
                WRITE_DATABASE_ERROR_CHARS,
              ),
            };
      if (result.error !== undefined && result.batchRolledBack === true) {
        return this.encodeWriteResult({
          payload: {
            outcome: "failed",
            error: `${writeStoppedMessage(result.failedStatement, databaseError !== undefined)} ${lazy.postgres.POSTGRES_ROLLBACK_NOTE}`,
            ...shownDatabaseError,
            ...schema,
            executionTimeMs: result.executionTimeMs,
          },
          isError: true,
          logNote: "stopped part-way, rolled back",
        });
      }
      const report = result.writeReport;
      const formatted = formatQueryResult(result, rowLimit);
      const sources =
        formatted.error !== undefined && connection.type === "redis"
          ? []
          : formatted.resultSets?.length
            ? formatted.resultSets
            : formatted.columns.length > 0
              ? [formatted]
              : [];
      const budget = new McpByteBudget(this.limits);
      const reportPayload: ReturnType<McpToolService["shapeWriteReport"]> =
        report ? this.shapeWriteReport(report, budget) : { fields: {} };
      const notes = [
        ...(report
          ? []
          : (formatted.warnings ?? []).map((warning) =>
              boundErrorText(warning),
            )),
        ...(reportPayload.notes ?? []),
      ];
      const dialect = SQL_DIALECTS[connection.type];
      const countWithheld =
        result.affectedRowsWithheld === "transaction-control" ||
        (typeof result.affectedRows === "number" &&
          dialect !== undefined &&
          mayControlTransactions(statement, dialect));
      if (countWithheld) notes.unshift(WRITE_COUNT_WITHHELD);
      const count =
        typeof result.affectedRows === "number" &&
        result.affectedRowsUnknown !== true &&
        !countWithheld
          ? result.affectedRows
          : undefined;
      if (
        count === undefined &&
        !countWithheld &&
        formatted.error === undefined &&
        report === undefined
      ) {
        notes.push(writeCountNotReported(connection.type));
      }
      for (const note of notes) budget.take(note);
      const failedPartWay = formatted.error !== undefined;
      const outcome = report?.status ?? (failedPartWay ? "unknown" : "applied");
      const checkFirst = WRITE_CHECK_BEFORE_RETRY;
      const errorHint =
        report && report.status !== "failed" ? ` ${checkFirst}` : "";
      const error = report
        ? report.summary
        : failedPartWay
          ? `${writeStoppedMessage(result.failedStatement, databaseError !== undefined)} Statements before it may have taken effect; which did depends on the engine and on the script's own transactions. ${checkFirst}`
          : undefined;
      const shapedSets = this.shapeResultSets(sources, rowLimit, connection, {
        driverOmittedSets: formatted.resultSetsTruncated,
        writeBudget: budget,
        reserve: [
          ...(error !== undefined
            ? [
                errorWithHint(error, errorHint, MCP_ERROR_TEXT_CHARS),
                ...Object.values(shownDatabaseError),
              ]
            : []),
          ...(schemaNote !== undefined ? [schemaNote] : []),
        ],
      });
      const counted =
        count === undefined
          ? {}
          : result.affectedRowsKind === "processed-writes"
            ? { processedWriteRequests: count }
            : { affectedRows: count };
      return this.encodeWriteResult(
        {
          payload: {
            outcome,
            ...counted,
            ...reportPayload.fields,
            ...(result.failedStatement
              ? { failedStatement: result.failedStatement }
              : {}),
            ...shapedSets.payload,
            ...(error !== undefined ? { error } : {}),
            ...(error !== undefined ? shownDatabaseError : {}),
            ...(notes.length > 0 ? { notes } : {}),
            ...schema,
            executionTimeMs: formatted.executionTimeMs,
          },
          rows: shapedSets.returnedRows,
          isError: error !== undefined,
          logNote: `${
            report
              ? `${report.status} (reported by the engine)`
              : failedPartWay
                ? "stopped part-way"
                : "applied"
          }${count !== undefined ? `, ${count} affected row(s)` : ""}${
            countWithheld ? ", count withheld" : ""
          }`,
        },
        errorHint,
      );
    } catch (error) {
      return unknown(`result not readable: ${errorKind(error)}`);
    }
  }

  private shapeWriteReport(
    report: QueryWriteReport,
    budget: McpByteBudget,
  ): { fields: Record<string, unknown>; notes?: string[] } {
    const fields: Record<string, unknown> = {};
    const notes: string[] = [];
    if (report.counts) {
      fields.counts = report.counts;
      budget.take(report.counts);
    }
    const list = (
      key: string,
      items: readonly unknown[] | undefined,
      total: number,
      label: string,
    ) => {
      if (total === 0) return;
      const fitted = fitItems(
        items?.slice(0, WRITE_REPORT_ITEMS) ?? [],
        budget,
      );
      if (fitted.items.length > 0) fields[key] = fitted.items;
      if (fitted.items.length < total) {
        fields.diagnosticsTruncated = true;
        notes.push(
          `${key} lists ${fitted.items.length} of the ${total} ${label}${items?.length ? ", to keep the response under its size limit." : "; details were not available."}`,
        );
      }
    };
    list(
      "itemErrors",
      report.itemErrors?.map(describeWriteItemError),
      report.counts?.writeErrors ??
        report.counts?.failedActions ??
        report.itemErrors?.length ??
        0,
      "failed items",
    );
    list(
      "unprocessed",
      report.unprocessed,
      report.counts?.unprocessedWriteRequests ??
        report.unprocessed?.length ??
        0,
      "unprocessed requests",
    );
    list(
      "statements",
      report.statements,
      report.statements?.length ?? 0,
      "statement reports",
    );
    if (report.diagnosticsTruncated) {
      fields.diagnosticsTruncated = true;
      notes.push("Some write diagnostics were omitted.");
    }
    return { fields, ...(notes.length > 0 ? { notes } : {}) };
  }

  private encodeWriteResult(
    result: McpCallResult,
    errorHint = "",
  ): McpCallResult {
    const error = result.payload?.error;
    if (typeof error === "string") {
      result = {
        ...result,
        payload: {
          ...result.payload,
          error: errorWithHint(error, errorHint, MCP_ERROR_TEXT_CHARS),
        },
      };
    }
    try {
      return { ...result, text: encodeResponse(result.payload, this.limits) };
    } catch {
      const payload = { ...result.payload };
      const kept = Object.fromEntries(
        [
          "outcome",
          "affectedRows",
          "processedWriteRequests",
          "counts",
          "failedStatement",
          "diagnosticsTruncated",
          "error",
          "databaseError",
          "note",
          "schemaRefreshed",
          "schemaNote",
          "executionTimeMs",
        ].flatMap((key) =>
          payload[key] === undefined ? [] : [[key, payload[key]]],
        ),
      );
      const fallback = {
        ...kept,
        ...(payload.itemErrors || payload.unprocessed || payload.statements
          ? { diagnosticsTruncated: true }
          : {}),
        notes: [WRITE_RESULT_LEFT_OUT],
        truncated: true,
        truncationReasons: [
          WRITE_RESULT_LEFT_OUT,
          ...((result.payload?.truncationReasons as string[] | undefined) ??
            []),
        ],
      };
      let text: string;
      try {
        text = encodeResponse(fallback, this.limits);
      } catch {
        text = JSON.stringify({
          outcome: payload.outcome,
          truncated: true,
          truncationReasons: [WRITE_RESULT_LEFT_OUT],
        });
      }
      return {
        ...result,
        payload: fallback,
        text,
        rows: 0,
        logNote: `${result.logNote ?? "sent"}, result left out`,
      };
    }
  }

  private pureReadRefusal(
    connection: ConnectionConfig,
    statement: string,
  ): string | undefined {
    const dialect = PURE_READ_SQL_DIALECTS[connection.type];
    if (
      dialect &&
      dialect !== "transactsql" &&
      dialect !== "plsql" &&
      callsSqlRoutine(statement, dialect)
    ) {
      return undefined;
    }
    if (
      connection.type === "dynamodb" &&
      !DYNAMODB_READ_OPERATIONS.has(
        lazy.dynamodb.DynamoDBDriver.describeQueryRequests(statement, {
          writeIntent: true,
        }).operation,
      )
    ) {
      return undefined;
    }
    if (
      dialect === undefined &&
      !this.connectionManager.getDriverCapabilities(connection.id)
        ?.readOnlyQueryGuard
    ) {
      return undefined;
    }
    const readOnly = preflightQuery(
      this.connectionManager,
      connection.id,
      statement,
      this.limits.defaultRows,
      { ...RUN_QUERY_PREFLIGHT, refuseRedisKeys: false },
    );
    if (!readOnly.ok) return undefined;
    if (connection.type === "oracle") {
      const read = singleReadOnlySelect(statement, "oracle");
      if (
        "sql" in read &&
        read.oracle &&
        oracleReadHasReferences(read.oracle.query)
      ) {
        return "Use run_query for an Oracle SELECT with column references; it checks the referenced columns before execution. To run a routine that may write, use an explicit call. Nothing ran.";
      }
    }
    const preflight = preflightQuery(
      this.connectionManager,
      connection.id,
      statement,
      this.limits.defaultRows,
      RUN_QUERY_PREFLIGHT,
    );
    return preflight.ok
      ? "execute_write runs only writes, and this statement only reads: run it with run_query (or read rows with read_table). Nothing ran."
      : `execute_write runs only writes, and this statement only reads. ${preflight.error} Run that with run_query. Nothing ran.`;
  }

  private writePreflight(
    connectionId: string,
    statement: string,
  ): string | undefined {
    const preflight = preflightQuery(
      this.connectionManager,
      connectionId,
      statement,
      this.limits.defaultRows,
      { refuseSqliteFilePath: true },
    );
    return preflight.ok ? undefined : preflight.error;
  }

  private async writeSessionKey(
    connection: ConnectionConfig,
    signal: AbortSignal,
  ): Promise<string> {
    const manager = this.connectionManager;
    const known = manager.getQueryTargetSessionKey(connection.id);
    if (known) return known;
    if (!manager.isConnected(connection.id)) {
      try {
        await raceAbort(
          manager.connectTo(connection.id, "automatic"),
          AbortSignal.any([
            signal,
            AbortSignal.timeout(this.limits.operationTimeoutMs),
          ]),
        );
      } catch (error) {
        if (signal.aborted) throw error;
        throw this.connectFailure(connection, error);
      }
    }
    const key = manager.getQueryTargetSessionKey(connection.id);
    if (!key) throw new McpToolError(SESSION_CHANGED_MESSAGE);
    return key;
  }

  private assertCanOpen(connection: ConnectionConfig): void {
    const manager = this.connectionManager;
    const reconnectBlock = manager.getAutomaticReconnectBlockReason(
      connection.id,
    );
    if (reconnectBlock) throw new McpToolError(reconnectBlock);
    if (!manager.isConnected(connection.id)) {
      const reason = this.connectNeedsUser(connection);
      if (reason) throw needsUserToOpen(connection, reason);
    }
  }

  private awaitConfirmation(
    answered: Promise<boolean>,
    signal: AbortSignal,
  ): Promise<"confirmed" | "declined" | "timeout" | "aborted"> {
    return new Promise((resolve) => {
      const timer = setTimeout(
        () => settle("timeout"),
        this.limits.writeConfirmationMs,
      );
      const onAbort = () => settle("aborted");
      const settle = (
        outcome: "confirmed" | "declined" | "timeout" | "aborted",
      ) => {
        clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
        resolve(outcome);
      };
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) onAbort();
      void answered.then((run) => settle(run ? "confirmed" : "declined"));
    });
  }

  private async runConfirmedWrite(
    write: McpConfirmedWrite,
    call: McpCall,
  ): Promise<McpCallResult> {
    const { connectionId } = write.input;
    write.assertValid();
    this.assertCanOpen(write.connection);
    const previous = this.writesInProgress.get(connectionId);
    let endTurn = () => {};
    const ownTurn = new Promise<void>((resolve) => {
      endTurn = resolve;
    });
    const queued = (previous ?? Promise.resolve()).then(() => ownTurn);
    this.writesInProgress.set(connectionId, queued);
    void queued.then(() => {
      if (this.writesInProgress.get(connectionId) === queued) {
        this.writesInProgress.delete(connectionId);
      }
    });
    try {
      if (previous) await raceAbort(previous, call.signal);
      await call.acquireSlot();
      write.assertValid();
      this.assertCanOpen(write.connection);
      return await this.runWriteInTurn(write, call);
    } finally {
      endTurn();
    }
  }

  private async runWriteInTurn(
    write: McpConfirmedWrite,
    call: McpCall,
  ): Promise<McpCallResult> {
    const { connection } = write;
    const { connectionId, statement, database } = write.input;
    const manager = this.connectionManager;
    if (connection.type === "sqlite") {
      if (this.sqliteSessions.isFileHeld(connectionId, write.file)) {
        throw write.sessionChangedError();
      }
      const config = {
        ...connection,
        expectedFileIdentity: write.file,
      };
      const settings = () => manager.getDriverTimeoutSettings();
      const driver =
        this.createSqliteDriver?.(config, settings) ??
        new lazy.sqlite.SQLiteDriver(config, settings);
      const own: { driver: IDBDriver; file?: string; revoked?: boolean } = {
        driver,
        file: write.file,
      };
      this.sqliteWrites.set(connectionId, own);
      let releaseReaders!: () => void;
      const done = new Promise<void>((resolve) => {
        releaseReaders = resolve;
      });
      try {
        try {
          await raceAbort(
            this.sqliteSessions.prepareWrite(
              connectionId,
              write.file,
              done,
              call.signal,
            ),
            call.signal,
          );
        } catch (error) {
          if (error instanceof McpSqliteSessionEndedError)
            throw write.sessionChangedError();
          throw error;
        }
        const assertSqliteSession = () => {
          call.signal.throwIfAborted();
          write.assertValid();
          if (own.revoked) throw write.sessionChangedError();
        };
        assertSqliteSession();
        await call.wait(driver.connect());
        assertSqliteSession();
        const blocked = this.writePreflight(connectionId, statement);
        if (blocked) {
          throw new McpToolError(blocked, "refused by the pre-flight");
        }
        return await this.sendWrite(write, driver, call);
      } finally {
        try {
          await driver.disconnect();
        } finally {
          this.sqliteWrites.delete(connectionId);
          releaseReaders();
        }
      }
    }
    let driver: IDBDriver | undefined;
    try {
      driver = await call.wait(
        manager.getDriverForQuery(connectionId, write.sessionKey),
      );
    } catch (error) {
      if (call.signal.aborted) throw error;
      throw this.connectFailure(connection, error);
    }
    if (!driver) throw write.sessionChangedError();
    const acquired = driver;
    const session: McpSession = {
      connection,
      driver: acquired,
      shared: true,
      isCurrent: () => manager.getDriver(connectionId) === acquired,
    };
    call.session = session;
    if (database !== undefined) {
      await this.assertKnownDatabase(session, database, call);
    }
    const blocked = this.writePreflight(connectionId, statement);
    if (blocked) {
      throw new McpToolError(blocked, "refused by the pre-flight");
    }
    call.signal.throwIfAborted();
    write.assertValid();
    if (!session.isCurrent()) throw write.sessionChangedError();
    return await this.sendWrite(write, acquired, call);
  }

  private shapeResultSets(
    sources: readonly (Pick<
      FormattedQueryResultSet,
      "columns" | "rows" | "truncated" | "truncatedBySize"
    > & {
      wholeColumns?: readonly number[];
    })[],
    rowLimit: number,
    connection: ConnectionConfig,
    options: {
      driverOmittedSets?: boolean;
      writeBudget?: McpByteBudget;
      nativeMetadata?: readonly Record<string, unknown>[];
      nativePageRows?: number;
      reserve?: readonly unknown[];
    } = {},
  ): ShapedResultSets {
    const { driverOmittedSets, writeBudget } = options;
    const budget = writeBudget ?? new McpByteBudget(this.limits);
    if (options.reserve?.length) budget.take(...options.reserve);
    let responseMetadata: Record<string, unknown>[] = [];
    let omittedMetadata = false;
    const recovery = (rowCount: number) =>
      writeBudget
        ? WRITE_RESULT_READ_ADVICE
        : queryPagingAdvice(connection, rowCount);
    const droppedReason = (dropped: number, kept: number) =>
      `${dropped} more result set(s) were left out after the ${kept} returned, to keep the response under the size budget of ${formatBytes(this.limits.responseBytes)}. For reads, request fewer columns or narrow the query. Do not replay writes to retrieve their output.`;
    if (sources.length > 1) {
      budget.take(droppedReason(sources.length, sources.length));
    }
    let returnedRows = 0;
    const rowLimitReached =
      sources.reduce((count, source) => count + source.rows.length, 0) >=
      rowLimit;
    let retainedRows = 0;
    const resultSets: ShapedResultSet[] = [];
    for (const source of sources) {
      const maxRowsUsedUp =
        !writeBudget &&
        retainedRows >= rowLimit &&
        source.rows.length === 0 &&
        source.truncated;
      retainedRows += source.rows.length;
      const reasonsFor = (shaped: ShapedRows) => [
        ...(source.truncated && rowLimitReached
          ? [
              maxRowsUsedUp
                ? "No rows returned: earlier result sets used up maxRows. Run a query for this result set on its own."
                : `More rows matched than the row limit of ${rowLimit}. ${recovery(shaped.rows.length)}`,
            ]
          : []),
        ...(source.truncated && !rowLimitReached && !source.truncatedBySize
          ? [DRIVER_LIMIT_REASON]
          : []),
        ...(source.truncatedBySize
          ? ["The database driver cut the result at its own size limit."]
          : []),
        ...this.rowTruncationReasons(
          shaped,
          writeBudget
            ? WRITE_RESULT_READ_ADVICE
            : `Select only the columns you need. ${recovery(shaped.rows.length)}`,
          connection,
          writeBudget ? "write" : "query",
        ),
      ];
      const describe = (
        shaped: ShapedRows,
        rows: unknown[][],
      ): ShapedResultSet => {
        const reasons = reasonsFor(shaped);
        return {
          columns: source.columns,
          rows,
          rowCount: shaped.rows.length,
          ...truncationOf(reasons),
        };
      };
      const count = source.rows.length;
      const longest: ShapedRows = {
        rows: new Array(count),
        droppedRows: count,
        truncatedCells: count * source.columns.length,
      };
      const envelope = describe(longest, []);
      const charge = (set: ShapedResultSet) => [
        set,
        ...(sources.length > 1 && set.truncationReasons
          ? [set.truncationReasons]
          : []),
      ];
      const fits = (set: ShapedResultSet) => budget.take(...charge(set));
      const canFitRows = fits(envelope);
      if (!canFitRows) {
        if (resultSets.length > 0 || writeBudget) break;
        const empty = describe(
          { rows: [], droppedRows: count, truncatedCells: 0 },
          [],
        );
        if (!fits(empty)) {
          omittedMetadata = (options.nativeMetadata?.length ?? 0) > 0;
          resultSets.push(empty);
          break;
        }
        resultSets.push(empty);
      }
      if (resultSets.length === 0 || !canFitRows) {
        for (const entry of options.nativeMetadata ?? []) {
          if (budget.take(entry)) responseMetadata.push(entry);
          else omittedMetadata = true;
        }
      }
      if (!canFitRows) break;
      const cells = source.rows.map((row) =>
        source.columns.map((_, index) => row[colKey(index)]),
      );
      const { wholeColumns = [] } = source;
      const whole =
        wholeColumns.length > 0
          ? cells.map((row) =>
              row.map((cell, index) =>
                typeof cell === "string" && wholeColumns.includes(index)
                  ? new McpMarkerCell(cell)
                  : cell,
              ),
            )
          : undefined;
      const shaped = shapeRows(
        whole && shapeRows(whole, this.limits, budget.fork()).droppedRows === 0
          ? whole
          : cells,
        this.limits,
        budget,
      );
      returnedRows += shaped.rows.length;
      resultSets.push(describe(shaped, shaped.rows));
      budget.refund(charge(envelope), charge(describe(shaped, [])));
      if (shaped.droppedRows > 0) break;
    }
    const droppedSets = sources.length - resultSets.length;
    if (
      options.nativePageRows !== undefined &&
      returnedRows < options.nativePageRows
    ) {
      const withheld = withheldDynamoDbKeys(
        options.nativeMetadata ?? [],
        returnedRows,
      );
      responseMetadata = responseMetadata.flatMap((metadata) => {
        if (!withheld.has(metadata)) return [metadata];
        const { lastEvaluatedKey: _withheld, ...entry } = metadata;
        return Object.keys(entry).length > 1 ? [entry] : [];
      });
    }
    const single = droppedSets === 0 && resultSets.length === 1;
    const reasons = [
      ...new Set([
        ...resultSets.flatMap((set) => set.truncationReasons ?? []),
        ...(driverOmittedSets ? [DRIVER_SETS_LIMIT_REASON] : []),
        ...(omittedMetadata
          ? [
              "Some native response metadata did not fit. Narrow the query or send one native request at a time.",
            ]
          : []),
        ...(droppedSets > 0
          ? [droppedReason(droppedSets, resultSets.length)]
          : []),
      ]),
    ];
    return {
      resultSets,
      returnedRows,
      payload: {
        ...(single
          ? resultSets[0]
          : resultSets.length > 0
            ? { resultSets, truncated: false }
            : {}),
        ...(responseMetadata.length > 0 ? { responseMetadata } : {}),
        ...(reasons.length > 0
          ? { truncated: true, truncationReasons: reasons }
          : {}),
      },
    };
  }

  private preflight(
    connection: ConnectionConfig,
    query: string,
    rowLimit: number,
  ) {
    if (isAnonymousSQLiteDatabase(connection)) {
      throw new McpToolError(IN_MEMORY_SQLITE_MESSAGE + READ_TABLE_HINT);
    }
    if (query.trim() === "") {
      throw new McpToolError(
        '"query" is empty: it holds no statement. Nothing ran.',
        "empty query",
      );
    }
    const preflight = preflightQuery(
      this.connectionManager,
      connection.id,
      query,
      rowLimit,
      RUN_QUERY_PREFLIGHT,
    );
    if (!preflight.ok) {
      const dialect = PURE_READ_SQL_DIALECTS[connection.type];
      const unreadable =
        dialect !== undefined
          ? describeUnclassifiableSql(query, dialect)
          : undefined;
      if (unreadable !== undefined) {
        throw new McpToolError(
          `[RapiDB] run_query could not classify this text as a read: ${unreadable}. Check the syntax; nothing ran.`,
          "query refused by the read-only pre-flight",
        );
      }
      const selects = separateSelectCount(query, connection.type);
      if (selects !== undefined) {
        throw new McpToolError(
          `[RapiDB] run_query runs one SELECT per call on ${connection.type === "oracle" ? "Oracle" : "SQL Server"}, and this text holds ${selects}: send each SELECT in a call of its own. Nothing ran.`,
          "query refused by the read-only pre-flight",
        );
      }
      const refusal = this.connectionManager.isConnectionWritableByMcp(
        connection,
      )
        ? describeRunQueryRefusal(preflight.error)
        : preflight.error;
      const redisCommand =
        connection.type === "redis" &&
        /^\[RapiDB\] /.test(refusal) &&
        !/[\n;]/.test(query.trim())
          ? /^\s*(\S+)/.exec(query)?.[1]
          : undefined;
      throw new McpToolError(
        redisCommand !== undefined && !/^KEYS$/i.test(redisCommand)
          ? `${refusal} ${JSON.stringify(truncateText(redisCommand, ECHO_CHARS))} is not a Redis read command RapiDB knows: a write, or a command name it does not know.`
          : refusal,
        "query refused by the read-only pre-flight",
      );
    }
    return preflight;
  }

  private isExposed(connection: ConnectionConfig | undefined): boolean {
    return (
      connection !== undefined &&
      this.connectionManager.isConnectionExposedToMcp(connection)
    );
  }

  private requireConnection(connectionId: string): ConnectionConfig {
    const connection = this.connectionManager
      .getConnections()
      .find((candidate) => candidate.id === connectionId);
    if (!connection || !this.isExposed(connection)) {
      throw connectionNotAvailable(connectionId);
    }
    return connection;
  }

  private assertCurrent(session: McpSession): void {
    this.requireConnection(session.connection.id);
    if (!session.isCurrent()) {
      throw new McpToolError(SESSION_CHANGED_MESSAGE);
    }
  }

  private acquire(connectionId: string, call: McpCall): Promise<McpSession> {
    const connection = this.requireConnection(connectionId);
    return connection.type === "sqlite" &&
      !isAnonymousSQLiteDatabase(connection)
      ? this.acquireSqliteSession(connection, call)
      : this.acquireSharedSession(connection, call);
  }

  private async acquireSqliteSession(
    connection: ConnectionConfig,
    call: McpCall,
  ): Promise<McpSession> {
    const manager = this.connectionManager;
    const sessionKey = manager.getQueryTargetSessionKey(connection.id);
    if (!sessionKey) throw new McpToolError(SESSION_CHANGED_MESSAGE);
    if (!this.sqliteSessions.isOpen(connection.id, sessionKey)) {
      const reason = this.connectNeedsUser(connection);
      if (reason) throw needsUserToOpen(connection, reason);
    }
    const pending = this.sqliteSessions.acquire(connection, sessionKey);
    let lease: McpDriverLease;
    try {
      lease = await call.wait(pending);
    } catch (error) {
      pending.then(
        (late) => late.release(),
        () => undefined,
      );
      if (call.signal.aborted) throw error;
      if (error instanceof McpSqliteSessionEndedError) {
        throw new McpToolError(SESSION_CHANGED_MESSAGE);
      }
      throw this.connectFailure(connection, error);
    }
    call.leases.push(lease);
    if (lease.timeLimitMs !== undefined) {
      call.limit(
        lease.timeLimitMs,
        `The operation exceeded the MCP time limit of ${formatSeconds(lease.timeLimitMs)} for SQLite databases that are not in WAL mode and was cancelled. Narrow the request.`,
      );
    }
    const session: McpSession = {
      connection,
      driver: lease.driver,
      shared: false,
      isCurrent: () =>
        lease.isCurrent() &&
        manager.getQueryTargetSessionKey(connection.id) === sessionKey,
    };
    call.session = session;
    this.assertCurrent(session);
    return session;
  }

  private async acquireSharedSession(
    connection: ConnectionConfig,
    call: McpCall,
  ): Promise<McpSession> {
    const connectionId = connection.id;
    const manager = this.connectionManager;
    this.assertCanOpen(connection);
    let driver: IDBDriver | undefined;
    let sessionKey = manager.getQueryTargetSessionKey(connectionId);
    try {
      if (!sessionKey) {
        if (!manager.isConnected(connectionId)) {
          await call.wait(manager.connectTo(connectionId, "automatic"));
        }
        sessionKey = manager.getQueryTargetSessionKey(connectionId);
      }
      driver = sessionKey
        ? await call.wait(manager.getDriverForQuery(connectionId, sessionKey))
        : undefined;
    } catch (error) {
      if (call.signal.aborted) throw error;
      throw this.connectFailure(connection, error);
    }
    if (!driver) throw new McpToolError(SESSION_CHANGED_MESSAGE);
    const acquired = driver;
    const session: McpSession = {
      connection,
      driver: acquired,
      shared: true,
      isCurrent: () =>
        manager.getDriver(connectionId) === acquired &&
        manager.getQueryTargetSessionKey(connectionId) === sessionKey,
    };
    call.session = session;
    this.assertCurrent(session);
    return session;
  }

  private connectFailure(
    connection: ConnectionConfig,
    error: unknown,
  ): McpToolError {
    logger.warn(
      `MCP could not open connection "${connection.name}": ${this.logDetail(
        error,
        this.connectionManager.getConnectionDiagnosticContext(connection.id) ??
          connection,
      )}`,
    );
    const reason = describeConnectionFailure(connection.type, error);
    return new McpToolError(
      `Connection "${connection.name}" could not be opened. ${reason ?? "Connect it in RapiDB to see the reason."}`,
    );
  }

  private async loadKnownDatabases(
    session: McpSession,
    call: McpCall,
  ): Promise<{ names: Set<string>; truncated: boolean }> {
    const catalog = await call.metadata(() =>
      loadConnectionRootCatalog(session.driver, session.connection),
    );
    const names = new Set(
      catalog.catalogSnapshot.databases.map((database) => database.name),
    );
    this.knownDatabases.set(session.driver, {
      names,
      expiresAt: Date.now() + KNOWN_DATABASES_TTL_MS,
    });
    return { names, truncated: catalog.databasesTruncated === true };
  }

  private async assertKnownDatabase(
    session: McpSession,
    database: string,
    call: McpCall,
  ): Promise<void> {
    const cached = this.knownDatabases.get(session.driver);
    if (cached && cached.expiresAt > Date.now() && cached.names.has(database)) {
      return;
    }
    if (!(await this.loadKnownDatabases(session, call)).names.has(database)) {
      throw new McpToolError(
        `Database "${database}" is not one of this connection's databases. Use list_databases to see them.`,
        "unknown database name",
      );
    }
  }

  private async schemaNames(
    { driver }: McpSession,
    database: string,
    call: McpCall,
  ): Promise<string[]> {
    const schemas = await call.metadata(() => driver.listSchemas(database));
    return schemas.length === 0 &&
      driver.getCapabilities?.().schemaNamespaces === "none"
      ? [database]
      : schemas.map(({ name }) => name);
  }

  private async assertTableSchema(
    session: McpSession,
    { database, schema }: Pick<McpTableTarget, "database" | "schema">,
    call: McpCall,
  ): Promise<void> {
    if (!SYNTHETIC_SCHEMA_ENGINES.has(session.connection.type)) return;
    const names = await this.schemaNames(session, database, call);
    this.assertCurrent(session);
    if (!names.includes(schema)) {
      throw new McpToolError(
        `Schema "${truncateText(schema, ECHO_CHARS)}" is not listed for this database. Use list_schemas to see the available schema names.`,
        "unknown schema name",
      );
    }
  }

  private async missingMongoCollections(
    session: McpSession,
    queryText: string,
    call: McpCall,
  ): Promise<string[]> {
    const database = resolveMongoDatabaseName(session.connection);
    let names: string[];
    try {
      names = [
        ...new Set(
          lazy.mongodb
            .parseMongoQueryOperations(queryText)
            .flatMap((operation) =>
              operation.collName !== undefined &&
              (operation.dbName === undefined || operation.dbName === database)
                ? [operation.collName]
                : [],
            ),
        ),
      ];
    } catch {
      return [];
    }
    if (names.length === 0) return [];
    try {
      const objects = await call.metadata(() =>
        session.driver.listObjects(database, database),
      );
      this.assertCurrent(session);
      if (objects.truncated === true) return [];
      const known = new Set(objects.map(({ name }) => name));
      return names.filter((name) => !known.has(name));
    } catch (error) {
      if (error instanceof McpToolError) throw error;
      return [];
    }
  }

  private async assertRealSchemaListed(
    session: McpSession,
    { database, schema }: Pick<McpTableTarget, "database" | "schema">,
    call: McpCall,
  ): Promise<void> {
    if (SYNTHETIC_SCHEMA_ENGINES.has(session.connection.type)) return;
    let names: string[];
    try {
      names = await this.schemaNames(session, database, call);
    } catch {
      return;
    }
    this.assertCurrent(session);
    if (names.length === 0 || names.includes(schema)) return;
    const folded = names.filter(
      (name) => name.toLowerCase() === schema.toLowerCase(),
    );
    throw new McpToolError(
      `Schema "${truncateText(schema, ECHO_CHARS)}" was not found in database "${truncateText(database, ECHO_CHARS)}".${
        folded.length === 1
          ? ` Schema names are case-sensitive here: did you mean "${truncateText(folded[0], ECHO_CHARS)}"?`
          : ""
      } Use list_schemas to see the available schema names.`,
      "unknown schema name",
    );
  }

  private async assertTableExists(
    session: McpSession,
    { database, schema, table }: McpTableTarget,
    call: McpCall,
  ): Promise<void> {
    if (session.connection.type === "redis") return;
    const { driver } = session;
    let listed: import("../dbDrivers/types").TableInfoList | undefined;
    const lookup = () =>
      driver.listObjects(database, schema, { exactName: table });
    const exists = await call.metadata(async () => {
      if (driver.tableExists)
        return driver.tableExists(database, schema, table);
      const objects = await lookup();
      listed = objects;
      return (
        objects.truncated === true ||
        objects.some(
          ({ name, type }) =>
            name === table &&
            (type === "table" ||
              type === "view" ||
              type === "materializedView"),
        )
      );
    });
    this.assertCurrent(session);
    if (!exists) {
      await this.assertRealSchemaListed(session, { database, schema }, call);
      const objects =
        listed ?? (await call.metadata(lookup).catch(() => undefined));
      const other = objects?.find(
        ({ name, type }) =>
          name === table &&
          type !== "table" &&
          type !== "view" &&
          type !== "materializedView",
      )?.type;
      this.assertCurrent(session);
      if (other !== undefined) {
        throw new McpToolError(
          `"${truncateText(table, ECHO_CHARS)}" in database "${truncateText(database, ECHO_CHARS)}", schema "${truncateText(schema, ECHO_CHARS)}" is a ${other}, not a table or view: describe_table and read_table take tables and views (list_objects with "type" lists them).`,
          "target is not a table or view",
        );
      }
      throw new McpToolError(
        `Object "${truncateText(table, ECHO_CHARS)}" was not found in database "${truncateText(database, ECHO_CHARS)}", schema "${truncateText(schema, ECHO_CHARS)}". Use list_objects to see available tables and views.`,
        "table target not found",
      );
    }
  }

  private async withTableLookupOnError<T>(
    session: McpSession,
    input: McpTableTarget,
    call: McpCall,
    work: () => Promise<T>,
  ): Promise<T> {
    try {
      return await work();
    } catch (error) {
      if (
        !call.signal.aborted &&
        session.isCurrent() &&
        !isRequestRefusal(error)
      ) {
        try {
          await this.assertTableExists(session, input, call);
        } catch (catalogError) {
          if (catalogError instanceof McpToolError) throw catalogError;
        }
      }
      throw error;
    }
  }

  private async closeStaleSqliteSessions(): Promise<void> {
    const manager = this.connectionManager;
    await this.sqliteSessions.closeUnless(
      (connectionId, sessionKey) =>
        this.isExposed(
          manager
            .getConnections()
            .find((candidate) => candidate.id === connectionId),
        ) && manager.getQueryTargetSessionKey(connectionId) === sessionKey,
    );
  }

  private secretContext(session: McpSession): unknown {
    return (
      this.connectionManager.getConnectionDiagnosticContext(
        session.connection.id,
        session.shared ? session.driver : undefined,
      ) ?? session.connection
    );
  }

  private rowTruncationReasons(
    shaped: ShapedRows,
    advice: string,
    connection: ConnectionConfig,
    tool: "read_table" | "query" | "write",
  ): string[] {
    return [
      ...(shaped.droppedRows > 0
        ? [
            `Cut for the response size budget of ${formatBytes(this.limits.responseBytes)}: ${shaped.rows.length} whole row(s) returned, ${shaped.droppedRows} more left out. ${advice}`,
          ]
        : []),
      ...(shaped.truncatedCells > 0
        ? [
            `${shaped.truncatedCells} cell value(s) longer than ${this.limits.cellChars} UTF-16 code units (most characters are one, an emoji two) were cut and end with a "…[truncated: N UTF-16 code units in total]" marker. ${tool === "write" ? WRITE_RESULT_READ_ADVICE : longValueAdvice(connection, this.limits.cellChars, tool)}`,
          ]
        : []),
    ];
  }

  private listTruncationReasons(dropped: number, label: string): string[] {
    if (dropped > 0 && label === "connections") {
      return [
        `${dropped} ${dropped === 1 ? "connection was" : "connections were"} left out to keep the response under the size budget of ${formatBytes(this.limits.responseBytes)}. This list has no paging.`,
      ];
    }
    return dropped > 0
      ? [
          `${dropped} more ${label} were left out to keep the response under the size budget of ${formatBytes(this.limits.responseBytes)}. This list has no paging.${label === "section errors" ? "" : " Where run_query is available, query the engine's catalog with a filter for the rest."}`,
        ]
      : [];
  }

  private async run(
    tool: string,
    connectionId: string | undefined,
    clientSignal: AbortSignal | undefined,
    operation: (call: McpCall) => Promise<McpCallResult>,
    options: {
      usesDatabase?: boolean;
      label?: string;
      onFailure?: (message: string) => void;
    } = {},
  ): Promise<McpToolOutcome> {
    if (this.runningCalls >= this.limits.maxPendingCalls) {
      const message = `Too many MCP calls. The server allows up to ${this.limits.maxConcurrentCalls} at a time for database work and ${this.limits.maxPendingCalls} total (running or queued). Wait for your running calls to finish, then retry with fewer parallel calls.`;
      options.onFailure?.(message);
      return { isError: true, text: this.encodeError(message) };
    }
    const startedAt = Date.now();
    const timeout = new AbortController();
    const signal = clientSignal
      ? AbortSignal.any([clientSignal, timeout.signal])
      : timeout.signal;
    let timeoutMessage = `The operation exceeded the MCP time limit of ${formatSeconds(this.limits.operationTimeoutMs)} and was cancelled. Narrow the request.`;
    const expire = () => timeout.abort(new McpToolError(timeoutMessage));
    let timer = setTimeout(expire, this.limits.operationTimeoutMs);
    const started: Promise<unknown>[] = [];
    let release: (() => void) | undefined;
    const call: McpCall = {
      signal,
      cancelledByClient: () => clientSignal?.aborted === true,
      deadline: startedAt + this.limits.operationTimeoutMs,
      acquireSlot: async () => {
        release = await this.limiter.acquire(signal);
      },
      leases: [],
      limit: (ms, message) => {
        const deadline = Date.now() + ms;
        if (deadline >= call.deadline) return;
        call.deadline = deadline;
        timeoutMessage = message;
        clearTimeout(timer);
        timer = setTimeout(expire, ms);
      },
      wait: (work) => {
        started.push(
          work.then(
            () => undefined,
            () => undefined,
          ),
        );
        return raceAbort(work, signal);
      },
      metadata: (work) =>
        call.wait(runWithMetadataCancellation(signal, call.deadline, work)),
    };
    let label = options.label ?? tool;
    this.runningCalls += 1;
    try {
      if (connectionId !== undefined && options.label === undefined) {
        label = `${tool} on "${this.requireConnection(connectionId).name}"`;
      }
      if (options.usesDatabase !== false) {
        await call.acquireSlot();
      }
      const result = await operation(call);
      const text = result.text ?? encodeResponse(result.payload, this.limits);
      const clientGone =
        call.writeSent && clientSignal?.aborted === true
          ? ", the client cancelled or disconnected after the write was sent: it ran to completion and the client may not receive this outcome"
          : "";
      logger.info(
        `MCP ${label}: ${result.isError ? "error result" : "ok"}, ${result.rows ?? 0} row(s)${result.logNote ? `, ${result.logNote}` : ""}${clientGone}, ${Date.now() - startedAt} ms`,
      );
      return { isError: result.isError === true, text };
    } catch (error) {
      if (call.writeSent) {
        logger.warn(
          `MCP ${label}: failed after ${Date.now() - startedAt} ms, after the write was sent: ${errorKind(error)}`,
        );
        const lost = await this.lostConnectionSummary(error, connectionId, {
          since: startedAt,
          cancelled: call.cancelledByClient(),
          driverDidNotAnswer: true,
        });
        return {
          isError: true,
          text: encodeResponse(
            {
              error: writeOutcomeUnknownMessage({
                sending: "certain",
                cause:
                  lost === undefined
                    ? "the call ended before the driver answered"
                    : "the connection was lost",
                unreachableSummary: lost,
              }),
              outcome: "unknown",
            },
            this.limits,
          ),
        };
      }
      const failure = await this.describeFailure({
        error,
        timeoutMessage:
          timeout.signal.aborted ||
          Date.now() >= call.deadline ||
          (call.leases.length > 0 && error instanceof DriverTimeoutError)
            ? timeoutMessage
            : undefined,
        cancelled: call.cancelledByClient(),
        connectionId,
        sessionEnded:
          call.session?.isCurrent() === false ||
          call.leases.some((lease) => !lease.isCurrent()),
        startedAt,
      });
      logger.warn(
        `MCP ${label}: failed after ${Date.now() - startedAt} ms: ${failure.logMessage}`,
      );
      options.onFailure?.(failure.message);
      return {
        isError: true,
        text: this.encodeError(failure.message, failure.hint),
      };
    } finally {
      clearTimeout(timer);
      const leases = call.leases;
      const free = release;
      void Promise.all(started).then(() => {
        for (const lease of leases) lease.release();
        free?.();
      });
      this.runningCalls -= 1;
      if (this.runningCalls === 0) {
        for (const done of this.idleWaiters.splice(0)) done();
      }
    }
  }

  private async describeFailure({
    error,
    timeoutMessage,
    cancelled,
    connectionId,
    sessionEnded,
    startedAt,
  }: McpFailureContext): Promise<{
    message: string;
    logMessage: string;
    hint?: string;
  }> {
    if (timeoutMessage !== undefined) {
      const lost = await this.lostConnectionSummary(error, connectionId, {
        since: startedAt,
        cancelled,
        driverDidNotAnswer: true,
      });
      return connectionId === undefined || lost === undefined
        ? { message: timeoutMessage, logMessage: "time limit" }
        : this.describeLostConnection(error, connectionId, lost);
    }
    if (cancelled) return CLIENT_CANCELLED;
    // The user's own operation limit can be shorter than MCP's.
    const operationLimitMs =
      error instanceof DriverTimeoutError && error.timeoutKind === "dbOperation"
        ? error.timeoutMs
        : undefined;
    const lost = await this.lostConnectionSummary(error, connectionId, {
      since: startedAt,
      cancelled,
      driverDidNotAnswer: operationLimitMs !== undefined,
    });
    if (connectionId !== undefined && !this.isConnectionExposed(connectionId)) {
      const unavailable = connectionNotAvailable(connectionId);
      return {
        message: unavailable.message,
        logMessage: unavailable.logMessage,
      };
    }
    if (connectionId !== undefined && lost !== undefined) {
      return this.describeLostConnection(error, connectionId, lost);
    }
    if (sessionEnded) {
      return { message: SESSION_CHANGED_MESSAGE, logMessage: "session ended" };
    }
    if (error instanceof McpToolError) {
      return {
        message: error.message,
        hint: error.hint,
        logMessage: boundErrorText(error.logMessage),
      };
    }
    if (error instanceof McpResponseTooLargeError) {
      return { message: error.message, logMessage: "response too large" };
    }
    const secretContext =
      connectionId === undefined
        ? undefined
        : (this.connectionManager.getConnectionDiagnosticContext(
            connectionId,
          ) ?? this.connectionManager.getConnection(connectionId));
    if (isRequestRefusal(error)) {
      const message = requestRefusalMessage(error);
      return {
        message,
        logMessage: `refused by RapiDB: ${this.logDetail(new Error(message), secretContext)}`,
      };
    }
    const reported = describeDatabaseReportedError(error);
    if (reported) {
      return {
        message: reported.message,
        logMessage: `database error (${reported.code})`,
      };
    }
    if (isDatabaseTimeLimit(error)) {
      return {
        message: DATABASE_TIME_LIMIT_MESSAGE,
        logMessage: "time limit set in the request",
      };
    }
    if (operationLimitMs !== undefined) {
      const seconds = Math.max(1, Math.round(operationLimitMs / 1000));
      return {
        message: `The operation ran into RapiDB's own time limit of ${seconds} ${seconds === 1 ? "second" : "seconds"} (setting rapidb.dbOperationTimeoutSeconds) before the database answered.`,
        logMessage: "operation time limit",
      };
    }
    const detail = this.logDetail(error, secretContext);
    return {
      message: MCP_GENERIC_ERROR_MESSAGE,
      logMessage: `driver or connection error: ${detail}`,
    };
  }

  private recentConnectionLoss(
    connectionId: string,
    since: number,
  ): string | undefined {
    const recorded = this.connectionManager.getConnectionLoss(connectionId);
    return recorded && recorded.at >= since ? recorded.summary : undefined;
  }

  private isConnectionExposed(connectionId: string): boolean {
    return this.isExposed(this.connectionManager.getConnection(connectionId));
  }

  private async lostConnectionSummary(
    error: unknown,
    connectionId: string | undefined,
    { since, cancelled, driverDidNotAnswer }: LostConnectionLookup,
  ): Promise<string | undefined> {
    if (connectionId === undefined || !this.isConnectionExposed(connectionId)) {
      return undefined;
    }
    const loss = classifyConnectionLoss(error);
    const known =
      loss?.confirmed || (loss?.explained && isQueryNotSent(error))
        ? loss.summary
        : this.recentConnectionLoss(connectionId, since);
    if (known !== undefined) return known;
    if (cancelled || (loss === undefined && !driverDidNotAnswer)) {
      return undefined;
    }
    await this.awaitConnectionCheck(connectionId);
    return this.isConnectionExposed(connectionId)
      ? this.recentConnectionLoss(connectionId, since)
      : undefined;
  }

  private async awaitConnectionCheck(connectionId: string): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const gaveUp = new Promise<undefined>((resolve) => {
      timer = setTimeout(() => resolve(undefined), CONNECTION_CHECK_WAIT_MS);
      timer.unref?.();
    });
    try {
      await Promise.race([
        this.connectionManager
          .checkConnection(connectionId)
          .catch(() => undefined),
        gaveUp,
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  private describeLostConnection(
    error: unknown,
    connectionId: string,
    summary: string,
  ): { message: string; logMessage: string } {
    const name =
      this.connectionManager.getConnection(connectionId)?.name ?? connectionId;
    // A ConnectionLossError's message repeats the summary and may carry a
    // mutation note that a read does not need; execute_write reports its
    // outcome on its own.
    const detail =
      error instanceof ConnectionLossError
        ? error.detail === undefined
          ? undefined
          : new Error(`Details: ${error.detail}`)
        : error;
    const logDetail =
      detail === undefined
        ? ""
        : ` ${this.logDetail(
            detail,
            this.connectionManager.getConnectionDiagnosticContext(
              connectionId,
            ) ?? this.connectionManager.getConnection(connectionId),
          )}`;
    return {
      message: `Connection "${name}" cannot reach its database. ${summary} ${CHECK_NETWORK_ACCESS}`,
      logMessage: `connection lost: ${summary}${logDetail}`,
    };
  }

  private logDetail(error: unknown, secretContext: unknown): string {
    return boundErrorText(
      redactDiagnosticText(
        normalizeUnknownError(error, secretContext).message,
        secretContext,
      ),
    );
  }

  private encodeError(
    message: string,
    hint = "",
    details?: Record<string, unknown>,
  ): string {
    for (
      let chars = MCP_ERROR_TEXT_CHARS;
      chars > 0;
      chars = Math.floor(chars / 2)
    ) {
      try {
        return encodeResponse(
          { ...details, error: errorWithHint(message, hint, chars) },
          this.limits,
        );
      } catch {}
    }
    return JSON.stringify({ error: "" });
  }
}
