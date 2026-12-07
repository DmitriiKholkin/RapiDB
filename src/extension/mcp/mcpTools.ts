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
import { DynamoDBDriver } from "../dbDrivers/dynamodb";
import { ELASTICSEARCH_SORT_VALUES_TYPE } from "../dbDrivers/elasticsearch";
import { runWithMetadataCancellation } from "../dbDrivers/metadataCancellation";
import { MongoDBDriver, parseMongoQueryOperations } from "../dbDrivers/mongodb";
import { toMongoTypedJson } from "../dbDrivers/mongodbTypedJson";
import { parseMssqlBatches } from "../dbDrivers/mssql";
import { isMutationNotExecutedError } from "../dbDrivers/mutationExecutionState";
import { splitOracleStatements } from "../dbDrivers/oracle";
import { POSTGRES_ROLLBACK_NOTE } from "../dbDrivers/postgres";
import {
  isQueryBatchRolledBack,
  isQueryNotSent,
  type OpenTransactionRollback,
  openTransactionRollbackOf,
  queryNoEffectReason,
  reportedQueryErrorOf,
} from "../dbDrivers/queryErrorOutcome";
import {
  REDIS_PAGED_COLLECTION_BYTES,
  REDIS_PAGED_PREFLIGHT_BYTES,
  REDIS_QUICKLIST_PREFLIGHT_BYTES,
  RedisDriver,
  type RedisStatementReply,
  redisStatementRepliesOf,
} from "../dbDrivers/redis";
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
import { SQLiteDriver } from "../dbDrivers/sqlite";
import { isSqliteStoredTextTemporalOperand } from "../dbDrivers/sqliteCore";
import { sqliteFileIdentity } from "../dbDrivers/sqliteFileIdentity";
import {
  DriverTimeoutError,
  getDefaultDriverTimeoutSettings,
} from "../dbDrivers/timeout";
import {
  type ColumnTypeMetaList,
  colKey,
  type DriverTableSectionKind,
  type IDBDriver,
  type QueryResult,
  type QueryWriteReport,
  statementResultSetsOf,
} from "../dbDrivers/types";
import { loadConnectionRootCatalog } from "../schema/schemaLoaders";
import { validateFilterExpressions } from "../table/filterSql";
import { TableReadService } from "../table/tableReadService";
import { redactDiagnosticText } from "../utils/diagnosticRedaction";
import { normalizeUnknownError } from "../utils/errorHandling";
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
> &
  Partial<
    Pick<
      ConnectionManager,
      | "isConnectionWritableByMcp"
      | "getConnectionSessionGeneration"
      | "getDriverTimeoutSettings"
      | "onDidChangeConnections"
      | "onDidChangeConnectionSession"
      | "registerConnectionReleaseParticipant"
    >
  >;

type McpTableReader = Pick<TableReadService, "getColumns" | "getPage">;

export interface McpToolServiceOptions {
  connectionManager: McpConnectionManager;
  limits?: McpLimits;
  /** A reader of table pages that reads through exactly this driver. */
  createTableReader?: (
    driver: IDBDriver,
    connection: ConnectionConfig,
  ) => McpTableReader;
  /**
   * Why opening this connection now would need the user at the screen, if
   * it would. Such a connection is never opened on behalf of an MCP call.
   */
  connectNeedsUser?: (connection: ConnectionConfig) => string | undefined;
  createSqliteDriver?: McpSqliteSessionsOptions["createDriver"];
}

export interface McpToolOutcome {
  isError: boolean;
  /** JSON text, already bounded by the response byte limit. */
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
  /** Keeps only the names that contain this text, ignoring case. */
  nameContains?: string;
  /** Entries to skip before the first one returned. */
  offset?: number;
}

export interface McpListObjectsInput extends McpListInput {
  connectionId: string;
  database: string;
  schema: string;
  /** Keeps only the objects of this type. */
  type?: DbObjectKind;
}

export interface McpReadTableInput extends McpTableTarget {
  page?: number;
  /** Rows to skip before the first one returned; instead of `page`. */
  offset?: number;
  pageSize?: number;
  /** The columns to return, in this order; all of them when left out. */
  columns?: string[];
  sort?: { column: string; direction?: "asc" | "desc" };
  filters?: McpFilterInput[];
  includeTotalCount?: boolean;
  /**
   * UTF-16 code units of each text value to skip: every such value is then
   * returned as the part that starts there. Unrelated to the row `offset`.
   */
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
  /** The agent's own explanation, shown to the user as unverified. */
  reason?: string;
}

/** What a write request may still rely on right before the write runs. */
export interface McpWriteAuthority {
  /**
   * False once the server stopped, the token the request presented was
   * replaced, or the workspace is no longer trusted.
   */
  isCurrent(): boolean;
}

interface McpCall {
  signal: AbortSignal;
  deadline: number;
  acquireSlot(): Promise<void>;
  session?: McpSession;
  /**
   * Stops waiting when the call is aborted. The work itself is counted
   * against the concurrency cap until it has really ended.
   */
  wait<T>(operation: Promise<T>): Promise<T>;
  /** A metadata operation that is cancelled together with the call. */
  metadata<T>(run: () => Promise<T>): Promise<T>;
  /** Gives the rest of the call no more than `ms`, and says why if it ends. */
  limit(ms: number, message: string): void;
  leases: McpDriverLease[];
  /** Set once a write was handed to the driver. */
  writeSent?: boolean;
}

/** The driver one call works with, and the connection it belongs to. */
interface McpSession {
  connection: ConnectionConfig;
  driver: IDBDriver;
  /** False once the driver stopped being the one to use for the connection. */
  isCurrent(): boolean;
  /** The session the user also works in, as opposed to MCP's own. */
  shared: boolean;
}

interface ShapedResultSets {
  resultSets: ShapedResultSet[];
  returnedRows: number;
  /** The result sets as they go into the answer. */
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

/** How far an execute_write call got, and why it stopped if it did. */
interface McpWriteProgress {
  sent?: boolean;
  /** For the user, when the write did not run. */
  reason?: string;
}

interface McpCallResult {
  payload: Record<string, unknown>;
  /** The payload, already encoded. */
  text?: string;
  rows?: number;
  isError?: boolean;
  /** Added to the log line; never statement text or data. */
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
// Their column list is inferred from a sample of the stored items: a field
// can exist in items the sample did not include.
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
// Added to RapiDB's refusal of a filter's operator.
const OPERATOR_REFUSAL_HINT =
  " like matches the value as literal text anywhere in the column (no wildcards); eq and in match whole values where the column allows them.";
// Characters agents take for wildcards, which like matches as text. Not _,
// which plain values such as user_id are full of.
const LIKE_WILDCARD_LOOKALIKES = /[%*]/;
const LIKE_LITERAL_NOTE =
  "A like filter value contains % or *: like matches %, _ and * as literal characters, not wildcards, and already matches anywhere in the text. For an exact match use eq where the column offers it.";
// The hint and note above hold for text columns only: elsewhere like can
// match a whole element (DynamoDB lists and sets) or test whether a range
// contains the value (PostgreSQL ranges).
const likeMatchesLiteralText = (column: { category?: string } | undefined) =>
  column?.category === "text";
/**
 * SQLite keeps the type of each stored value, so eq, neq and in compare a
 * value that is not a number (or date) with what is stored, as text. Say so:
 * an empty answer then means no row holds that text, not a refused value.
 */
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
/**
 * Oracle numbers as JSON numbers where that loses nothing: a whole NUMBER in
 * the safe integer range, and every finite BINARY_FLOAT or BINARY_DOUBLE (the
 * driver gives its shortest exact text). Fractional NUMBER values stay exact
 * decimal text.
 */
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
// The cursor each SCAN, SSCAN, HSCAN or ZSCAN of a Redis script returned.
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
  // A narrower MATCH returns fewer names, but not a longer cell.
  const narrower = `A narrower MATCH pattern returns fewer names at a time, but a name too long for one cell stays cut there.`;
  return command === "SCAN"
    ? `${cut} To read ${one ? "it" : "them"} whole, use read_table with table set to a narrower prefix (the start shown up to one of its ":", or __rapidb:all-keys), columns ["key"], a like filter on key with a part of the start shown, and valueOffset. ${narrower}`
    : `${cut} To read ${one ? "it" : "them"} whole, read the key's value with read_table (eq on key) and valueOffset. ${narrower}`;
}
/**
 * Keeps a Redis SCAN's cursor only where every element of its page is
 * returned: following it past an element left out would skip that element.
 * Returns the notes that say how to go on.
 */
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
/**
 * A stored MongoDB value as MCP returns it: typed Extended JSON (see
 * toMongoTypedJson), where the grid's display text reads an Int64, a
 * Decimal128 and a string of the same digits alike. A value it cannot
 * convert keeps its display form.
 */
function mongoTypedCell(stored: unknown, shown: unknown): unknown {
  try {
    return toMongoTypedJson(stored);
  } catch {
    return shown;
  }
}

/** The cells of a MongoDB query result, typed from the stored values. */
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

/**
 * One result set per statement of a script whose rows the driver merged
 * (MongoDB), each with only the columns its own rows have: rows of different
 * collections never share a header.
 */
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
      // Rows past the limit, or a statement whose rows all fell past it. A
      // cut the driver made is put on the statement it names, or, from a
      // driver that does not say, on the last statement.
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
// Engines disagree on whether these end a line, and so on what a "--" comment
// hides; NUL ends the text for some drivers. The review could not show such a
// statement as the database reads it, so it is refused before anyone is asked.
// A lone UTF-16 surrogate (\p{Cs} under the u flag) is no character: sent as
// UTF-8 it arrives as U+FFFD, while SQL Server's UTF-16 keeps it.
const AMBIGUOUS_STATEMENT_CHARACTER =
  /\r(?!\n)|[\0\v\f\u0085\u2028\u2029]|\p{Cs}/u;
const WRITE_AMBIGUOUS_CHARACTER = (code: number) =>
  code >= 0xd800 && code <= 0xdfff
    ? loneSurrogateRefusal(code, false)
    : code === 0
      ? `"statement" contains U+0000 (NUL). Databases and drivers read it differently, so RapiDB could not show the statement as it would run. Nothing ran: remove it. Many text types cannot hold NUL at all (PostgreSQL text, for one); store such data in a binary type such as bytea or BLOB, written as a hex or escape literal.`
      : `"statement" contains U+${code.toString(16).toUpperCase().padStart(4, "0")}, a line break other than LF or CRLF. Databases read it differently, so RapiDB could not show the statement as it would run. Nothing ran: use LF or CRLF line breaks, and an escape or a function such as CHR() for that character inside a value.`;
const WRITE_DECLINED = "The user did not confirm the write. Nothing ran.";
const WRITE_CLIENT_CANCELLED = "the MCP client cancelled the request";
const WRITE_AUTHORITY_CHANGED =
  "the MCP server stopped, its access token changed, or the workspace is no longer trusted";
const WRITE_CONNECTION_CHANGED = "the connection or its MCP access changed";
const WRITE_SESSION_CHANGED = "the connection's session changed";
const WRITE_NOT_SENT =
  "The statement was not sent: RapiDB could not prepare the execution session or request.";
const WRITE_TEXT_WOULD_CHANGE =
  "The write did not run: RapiDB would have had to change the statement text before sending it.";
const WRITE_FAILED_NOTE =
  "The database reported this error. Some of the write may have taken effect: statements before the failing one, or work the failing statement committed on its own, as a procedure or block can.";
const WRITE_ROLLED_BACK_NOTE = `The database reported this error. ${POSTGRES_ROLLBACK_NOTE}`;
const SQLITE_ROLLED_BACK =
  "SQLite rolled the statement back, with the statements before it in the same script.";
const writeNothingTookEffect = (reason: string) =>
  `The database reported this error. Nothing took effect: ${reason}`;
const WRITE_RESULT_LEFT_OUT =
  "The result sets were left out: they do not fit the MCP response limit.";
const WRITE_COUNT_WITHHELD =
  "affectedRows is left out: the script may control its own transactions (BEGIN, COMMIT, ROLLBACK, a savepoint, or code that can run them), so the rows its statements reported can include rows it rolled back.";
// UTF-16 code units of a database's error text added to a write's answer.
const WRITE_DATABASE_ERROR_CHARS = 1000;
const WRITE_LEFT_OPEN =
  "The script left a transaction open: RapiDB ended the session, and the database rolled that transaction back.";

// The rules run_query applies to a query, on every connection.
const RUN_QUERY_PREFLIGHT = {
  forceReadOnly: true,
  refuseServerFileAccess: true,
  refuseUncheckedSqlText: true,
  refuseRedisKeys: true,
} as const;

// The dialect used to describe unreadable text and to tell pure SQL reads apart.
const PURE_READ_SQL_DIALECTS: Partial<
  Record<ConnectionConfig["type"], QueryEditorSqlDialect>
> = {
  pg: "postgresql",
  mysql: "mysql",
  sqlite: "sqlite",
  mssql: "transactsql",
  oracle: "plsql",
};

// "Request 3" or "Requests 1–3, 7": the native requests a note is about.
function requestsNamed(entries: readonly Record<string, unknown>[]): string {
  const numbers = entries.map((entry) => Number(entry.request));
  return `Request${numbers.length === 1 ? "" : "s"} ${describeNumberList(numbers)}`;
}

// An Elasticsearch hit's sort values, which the driver gives as JSON text,
// come back as the array search_after takes as it is. Only text that gives
// back the same text is parsed: the driver keeps a value a number cannot hold
// as an exact string.
function withSortValuesAsJson<
  T extends {
    columns: readonly string[];
    columnMeta?: readonly QueryColumnMeta[];
    rows: Record<string, unknown>[];
  },
>(source: T): T {
  const indexes = source.columns.flatMap((_, index) =>
    source.columnMeta?.[index]?.nativeType === ELASTICSEARCH_SORT_VALUES_TYPE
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

// The read-only guards word their refusals for read-only connections. On a
// connection that is not read-only, run_query refuses for itself.
function describeRunQueryRefusal(reason: string): string {
  const match =
    /^\[RapiDB\] Read-only (.+?) connections allow only (.+?)\.?$/s.exec(
      reason,
    );
  if (!match) return reason;
  return `[RapiDB] run_query accepts only reads; use execute_write for writes. It allows only ${match[2]}${match[1] === "SQL" ? "" : ` on ${match[1]}`}.`;
}

// SQL Server and Oracle reads go through one SELECT at a time: text of
// several SELECTs only, each one run_query takes, is refused as such rather
// than as a write. Their number, or undefined for any other text.
function separateSelectCount(
  query: string,
  type: ConnectionConfig["type"],
): number | undefined {
  if (type !== "mssql" && type !== "oracle") return undefined;
  try {
    const batches =
      type === "mssql"
        ? parseMssqlBatches(query).map(({ sql }) => sql)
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

// Why the outcome of a write that was sent is open, as far as it is known.
function writeOutcomeUnknown(
  error: unknown,
  driver: Pick<IDBDriver, "isConnected">,
): string {
  const cause =
    error instanceof DriverTimeoutError
      ? "the driver's own time limit ran out before the database answered"
      : error !== undefined && driver.isConnected() === false
        ? "the connection was lost"
        : error === undefined
          ? "RapiDB could not read the driver's answer"
          : "the driver ended with an error the database did not report for the statement itself (for example a lost connection, a cancellation, or a failed cleanup of the session)";
  return `Outcome unknown: check the database. The statement may have been sent, but RapiDB cannot tell whether it took effect: ${cause}. Do not simply run it again.`;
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
  // "partial" needs committed work; work that only may have been committed
  // leaves the outcome unknown.
  return {
    outcome: earlierWork === "some" ? "partial" : "unknown",
    error: `${WRITE_LEFT_OPEN} ${
      earlierWork === "some"
        ? "Statements before that transaction committed work of their own, which stays."
        : "Statements before that transaction may have committed work of their own, which then stays."
    }${extra} Check what took effect before any retry, and do not send the script again as it is.`,
  };
}

// The text of a script's failing statement that a write's answer may show.
function describeReportedResultError(result: QueryResult): string | undefined {
  const native = reportedQueryErrorOf(result);
  if (native === undefined) return undefined;
  const reported = describeDatabaseReportedError(native);
  if (!reported) return undefined;
  const candidate = native as {
    name?: unknown;
    number?: unknown;
    class?: unknown;
    lineNumber?: unknown;
  };
  // SQL Server: its own message header, as its tools print it.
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
// Item errors and unprocessed requests listed in an answer at most, as far
// as the response budget allows.
const WRITE_REPORT_ITEMS = 20;

// A write script that failed part-way. The failing statement is named only
// where the driver sends each statement as one request: counting result
// sets would name the wrong one after a statement that returns none.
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

// Where a confirmed statement starts. Each runs on a session that no
// earlier statement can have changed (see sendWrite), so only the statement
// itself can move it elsewhere.
function describeWriteTarget(
  connection: ConnectionConfig,
  database: string | undefined,
): string {
  const onlyThis = (command: string) =>
    `only ${command} in this statement changes it`;
  const configured = connection.database?.trim();
  const endpointHost = (endpoint: string | undefined) => {
    try {
      // Never show URI credentials or query parameters.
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
      }the current schema of the pooled session: the user's own, unless a statement run earlier on that session changed it with ALTER SESSION`;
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
            ? parseMssqlBatches(statement).map(({ sql }) => sql)
            : engine === "oracle"
              ? splitOracleStatements(statement.trim())
              : [statement];
      return parts.some((part) => {
        let tokens: ReturnType<typeof scanSqlForCap>;
        try {
          tokens = scanSqlForCap(part, engine);
        } catch (error) {
          // PostgreSQL and MySQL drivers read such strings as the session
          // does (standard_conforming_strings, NO_BACKSLASH_ESCAPES), or do
          // not send them; a string is something to execute either way.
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

// Engines whose driver reads in a transaction the server keeps read-only.
const READ_ONLY_TRANSACTION_ENGINES: ReadonlySet<ConnectionConfig["type"]> =
  new Set(["pg", "mysql"]);

const SYNTHETIC_SCHEMA_ENGINES: ReadonlySet<ConnectionConfig["type"]> = new Set(
  ["mongodb", "redis", "elasticsearch", "dynamodb", "sqlite", "mysql"],
);

const SQL_DIALECTS: Partial<
  Record<ConnectionConfig["type"], Parameters<typeof mayControlTransactions>[1]>
> = {
  mysql: "mysql",
  mssql: "transactsql",
  oracle: "plsql",
  sqlite: "sqlite",
};

// read_table reads any value it returns in parts with valueOffset. A query
// result is not a table: there only a value the query reads from a table
// can be read that way, and the engine's own functions add parts of
// values the query computes.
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
    return `${readTable} (table __rapidb:all-keys, eq on key) when read_table returns it: a string up to ${REDIS_READ_BUDGET.maxValueBytes / (1024 * 1024)} MiB, a hash, set, sorted set or list of up to ${REDIS_READ_BUDGET.maxValueEntries.toLocaleString("en-US")} entries and ${formatBytes(REDIS_PAGED_COLLECTION_BYTES)} (paged reads also need MEMORY USAGE at most ${REDIS_PAGED_PREFLIGHT_BYTES / (1024 * 1024)} MiB; quicklists instead use a ${formatBytes(REDIS_QUICKLIST_PREFLIGHT_BYTES)} pre-check and a bounded script with EVAL_RO, or EVAL if EVAL_RO is unavailable or denied). For any other value, and always for a stream or a module value, read_table returns a RedisValueTooLarge or RedisValueUnavailable marker. Where the Redis ACL permits, try the bounded reads below; module values have no generic windowed read. A RedisValueNotLoaded marker means that page's read budget ran out: retry that row alone (eq on its key) or with a smaller pageSize. A string key with GETRANGE <key> <start> <end>: the offsets count bytes and the end is included, so on ASCII text the next part is GETRANGE <key> ${cellChars} ${2 * cellChars - 1}; a range that splits a character of several bytes comes back as binary (RedisBinary(0x…)). A list with LRANGE <key> <start> <stop>, a hash, set or sorted set with HSCAN, SSCAN or ZSCAN and COUNT, a stream with XRANGE <key> <start> <end> COUNT <n>.`;
  }
  return `${readTable}; a value the statement computes cannot be read past the cut through MCP.`;
}

// The Redis driver hands binary values to the grid as objects that also
// carry the hex for edits. MCP returns the text the grid shows,
// RedisBinary(0x…), as run_query does.
function redisBinaryAsText(value: unknown): unknown {
  // RedisValueTooLarge(…) and its kin stand for a value that was not read:
  // returned whole, never as if it were the stored text.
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

// The client's request echoed in an error is cut first, so that what RapiDB
// adds after it is never cut away.
const ECHO_CHARS = 200;
/** `message` cut so that the whole of `hint` still fits after it. */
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

/**
 * The DynamoDB metadata entries (as shaped for MCP) whose lastEvaluatedKey
 * would skip rows this response left out. Rows come in request order, and a
 * row request's count is the number of its rows; a COUNT returns none. An
 * entry without a count makes every key after it unsafe.
 */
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

// Columns a driver reads for its own use only, which nothing an MCP client
// can do takes: Elasticsearch's signed row token is what the Table Viewer
// hands back to edit or delete a document, while execute_write sends
// requests by _id.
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

// Every prompt a connect can raise has to be listed here: an MCP call must
// never put a consent dialog in front of the user.
function connectNeedsUser(connection: ConnectionConfig): string | undefined {
  return connection.type === "sqlite" && sqliteRuntimeInstallNeedsConsent()
    ? "the SQLite runtime is not installed yet, and downloading it needs your confirmation"
    : undefined;
}

function connectionNotAvailable(connectionId: string): McpToolError {
  // One answer for a missing connection and for one that did not opt in, so
  // that a client cannot probe which connections exist.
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

// A script that fails part-way comes back from the driver as the results so
// far plus one error string. That string has been through the driver's
// value redaction, which replaces connection secrets, and its error object
// is gone, so MCP can neither return it unaltered nor classify it. The
// client gets a fixed text instead and can run the statements one by one.
// Where the driver sends each statement as one request it names the one that
// failed; a single statement is that statement, and its error is shown as
// for any failed query (see describeDatabaseReportedError).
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

// Stops waiting when the call is aborted. Work that cannot be cancelled keeps
// running; nothing the caller does not own is cancelled on its behalf.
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
      // A waiter inherits the slot, so `active` stays unchanged.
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

// SQLite: a column without a declared type (a view's computed column such as
// COUNT(*), or a table column declared without one) can hold any type.
function columnTypeName(column: ColumnTypeMeta): string {
  return column.sqliteUntyped && !/^any$/i.test(column.nativeType.trim())
    ? "unknown"
    : column.nativeType || column.type;
}
function describeColumn(column: ColumnTypeMeta): Record<string, unknown> {
  return {
    name: column.name,
    type: columnTypeName(column),
    // A SQLite rowid alias can accept NULL on INSERT but never stores it.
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
  /** nameContains, folded by foldName. */
  needle?: string;
}

// Case is ignored beyond ASCII too, one code point at a time, so that no
// letter folds differently for the letters around it: "STRASSE" finds
// "Straße", a lone "Σ" finds a word-final "ς", and "izmir" finds "İZMIR"
// (whose "İ" lowers to "i" and a combining dot). Accents are not ignored.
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

function compareNames(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

const OBJECT_KIND_ORDER = new Map<string, number>(
  DB_OBJECT_KINDS.map((kind, index) => [kind, index]),
);

// By type, then name in UTF-16 code units: the same order on every call,
// which an offset needs. Some drivers return objects in no guaranteed order,
// or order a function and a procedure of the same name either way.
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

// The tables Redis lists for its whole keyspace come first, in the driver's
// order, before the key prefixes: in code units, "Users" would sort before
// "__rapidb:all-keys".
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

// Engines whose databases come in no guaranteed order; the others keep the
// driver's order, which can put the connection's own database first.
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
  // One write confirmation per window at a time, until its dialog closed.
  private writeConfirmationOpen = false;
  // The last confirmed write of each connection: the next one starts only
  // once it has ended, so that two never overlap on one connection.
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
    // A reader per call, on a manager that knows one driver only: it reads
    // through the session the call verified, its column cache never
    // outlives a schema change, and nothing of an open Table Viewer is
    // touched. Where the engine has a read-only transaction, pages and
    // counts are read in one, so that a view or function cannot write; a
    // SQLite file is read through MCP's own read-only handle anyway.
    this.createTableReader =
      options.createTableReader ??
      ((driver, connection) =>
        new TableReadService(
          {
            getDriver: (id: string) =>
              id === connection.id ? driver : undefined,
            getConnection: (id: string) =>
              id === connection.id ? connection : undefined,
            // For what the reader writes to the local log about a failed
            // count.
            getConnectionDiagnosticContext: (id: string) =>
              manager.getConnectionDiagnosticContext(id) ?? connection,
          } as unknown as ConnectionManager,
          {
            readOnly: READ_ONLY_TRANSACTION_ENGINES.has(connection.type),
            countFailureLog: "code",
          },
        ));
    for (const subscription of [
      manager.onDidChangeConnections?.(() => {
        void this.closeStaleSqliteSessions();
      }),
      manager.onDidChangeConnectionSession?.((id) => {
        void this.sqliteSessions.close(id);
      }),
      // Before the user's own handle on a file is closed, MCP's is: the
      // handle that can write has to be the last one (see the manager). It
      // also makes "Disconnect" release the file, opened by the user or not.
      manager.registerConnectionReleaseParticipant?.(
        (id, closed, outgoingFile) =>
          this.releaseSqliteHandles(id, closed, outgoingFile),
      ),
    ]) {
      if (subscription) this.subscriptions.push(subscription);
    }
  }

  /** The number of SQLite processes MCP currently keeps for itself. */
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

  /** Ends MCP's own SQLite processes; the next call opens what it needs. */
  closeSessions(): Promise<void> {
    return this.sqliteSessions.closeAll();
  }

  /** Resolves when no call is running any more, or after `timeoutMs`. */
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
        // Copied field by field: nothing else from a connection profile, such
        // as a host, user, URI or file path, may reach an MCP client.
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
              // What the other tools will take on it; execute_write still
              // checks for itself.
              runQuery: !isAnonymousSQLiteDatabase(connection),
              writes:
                this.connectionManager.isConnectionWritableByMcp?.(
                  connection,
                ) === true && !isAnonymousSQLiteDatabase(connection),
            })),
          budget,
        );
        return {
          payload: {
            connections: fitted.items,
            ...this.listTruncation(fitted.dropped, "connections"),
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
        // An empty list can mean a schema that does not exist.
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

  // Paging and nameContains only reach what the driver returned.
  private driverObjectLimitReason(connection: ConnectionConfig): string {
    const scope =
      "totalCount, nameContains, type and offset cover only the objects it returned";
    return connection.type === "redis"
      ? `The Redis driver lists the key prefixes of only the first ${REDIS_READ_BUDGET.maxScanKeys.toLocaleString("en-US")} keys it scans, and this database has more keys: prefixes of the others can be missing, and ${scope}. If the Redis ACL allows it, find other keys with run_query and SCAN <cursor> MATCH <pattern> COUNT <n>.`
      : `The database driver returned only part of this schema's object list, at a limit of its own: ${scope}.`;
  }

  /**
   * The entries from the offset on that fit the response, with what it takes
   * to continue right after the last one returned.
   */
  private pageList<T>(
    entries: readonly T[],
    nameOf: (entry: T) => string,
    paging: McpListPaging,
    list: {
      label: string;
      /** The arguments a request that continues has to repeat. */
      filters: string;
      /** Fields that come before the entries. */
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
      // An answer without entries that points at the same offset would only
      // be asked for again.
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
        truncated: reasons.length > 0,
        ...(reasons.length > 0 ? { truncationReasons: reasons } : {}),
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
        if (columns.length === 0)
          await this.assertTableExists(session, input, call);
        const manifest =
          this.connectionManager.getDriverEntityManifest(connectionId);
        const applicable = (section: DriverTableSectionKind) =>
          manifest.tableSections[section] !== "not_applicable";
        const sectionErrors: string[] = [];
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
            sectionErrors.push(
              `${label}: ${reported?.message ?? SECTION_UNAVAILABLE}`,
            );
            return undefined;
          }
        };
        const [indexes, constraints, foreignKeys, ddl, triggers] =
          await Promise.all([
            readSection("indexes", applicable("indexes"), () =>
              driver.getIndexes(database, schema, table),
            ),
            readSection("constraints", applicable("constraints"), () =>
              driver.getConstraints(database, schema, table),
            ),
            readSection("foreignKeys", applicable("constraints"), () =>
              driver.getForeignKeys(database, schema, table),
            ),
            readSection(
              "ddl",
              input.includeDdl === true && session.connection.type !== "redis",
              () => driver.getCreateTableDDL(database, schema, table),
            ),
            // A trigger can refuse or change a write: list them.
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
        // A name the database does not store is not shown as one.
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
            truncated: reasons.length > 0,
            ...(reasons.length > 0 ? { truncationReasons: reasons } : {}),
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
      // The row offset of the page has to stay an exact integer: a page past
      // it is refused rather than read as another one.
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
        // Elasticsearch documents (_source) and other JSON objects have no
        // order: the page would come back in _id order without saying so.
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
        // One at a time, to know which filter the refusal is about.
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
            // RapiDB's own answer about the filter, in its own words.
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
              skipCount,
              call.signal,
              assertSession,
            ),
          ),
        );
      // The reader reads whole pages: an offset inside a page is read as the
      // rest of that page and the start of the next one.
      const skip = offset % pageSize;
      const firstPage = Math.floor(offset / pageSize) + 1;
      const result = await readPage(
        firstPage,
        input.includeTotalCount !== true,
      ).catch((error: unknown) => {
        // Without a sort of its own, a filtered DynamoDB page reads only as
        // many candidates as it needs; the total count needs all of them.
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
      // Without a column list up front, the names are checked against the
      // columns of the page.
      if (selected && tableColumns.length === 0 && !sampledColumns) {
        this.assertColumnsExist(selected, pageColumns);
      }

      const typeOf = new Map<string, string>();
      for (const column of [...tableColumns, ...pageColumns]) {
        typeOf.set(column.name, columnTypeName(column));
      }
      const sampledNames = new Set(tableColumns.map(({ name }) => name));
      if (sampledColumns) {
        // Page-wide metadata may describe filtered or skipped documents.
        // Add only attributes of the rows the caller actually reads.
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
      // A count that failed only gives a lower bound.
      const countKnown =
        input.includeTotalCount === true &&
        result.totalCountIsLowerBound !== true;
      // The reader then reads one row past its page and counts it, so the
      // bound tells whether more follow when the page is its own.
      const lowerBoundExact =
        input.includeTotalCount === true &&
        result.totalCountIsLowerBound === true &&
        skip === 0 &&
        !sampledColumns;
      // The DynamoDB driver can answer with a count it kept from an earlier
      // read of the same request, which writes made elsewhere since then do
      // not change: hasMore does not rely on it there.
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
      // Charged before the rows, and kept only when there is more to read.
      if (result.uniqueOrder === false) budget.take(NON_UNIQUE_ORDER_NOTE);
      // Charged before the rows too, and kept only when a part moved.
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
        session.driver instanceof MongoDBDriver ? session.driver : undefined;
      const redisDriver =
        session.driver instanceof RedisDriver ? session.driver : undefined;
      const rawCells = available.map((row) => {
        const stored = mongoDriver?.tableRowDocument(row);
        // run_query's reversible labels, where the grid's text has literal
        // text that looks like the label of bytes.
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
          return isRedis ? redisBinaryAsText(cell) : cell;
        }),
      );
      // Charged before the rows too, and kept only for a returned row.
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
        // An answer without rows that points at the same offset would only
        // be asked for again.
        throw new McpToolError(
          valueOffset === undefined
            ? `The row at offset ${offset} does not fit the response size budget of ${formatBytes(this.limits.responseBytes)} on its own. Select fewer columns with "columns", or read its long values in parts with valueOffset.`
            : `The row at offset ${offset} does not fit the response size budget of ${formatBytes(this.limits.responseBytes)} on its own, even with each value cut to a part. Select fewer columns with "columns".`,
        );
      }
      if (movedStartNote !== undefined && (shaped.movedPartStarts ?? 0) > 0) {
        notes.push(movedStartNote);
      }
      // Without an exact count, a full page cannot tell whether it was the
      // last.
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
          truncated: reasons.length > 0,
          ...(reasons.length > 0 ? { truncationReasons: reasons } : {}),
          ...(notes.length > 0 ? { notes } : {}),
        },
        rows: returned,
      };
    });
  }

  // Names as describe_table returns them, compared exactly.
  private assertColumnsExist(
    selected: readonly string[],
    columns: readonly Pick<ColumnTypeMeta, "name">[],
  ): void {
    if (columns.length === 0) return;
    const known = new Set(columns.map(({ name }) => name));
    const unknown = selected.filter((name) => !known.has(name));
    if (unknown.length === 0) return;
    throw new McpToolError(
      // The names asked for get half the room of the table's own.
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
      // Refuse before connecting, then decide again against the live driver:
      // only the second answer is used to build what is sent.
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
          session.driver.query(prepared.queryText, undefined, {
            readOnly: true,
            signal: call.signal,
            deadline: call.deadline,
            ...(prepared.driverBounded
              ? { hardCap: prepared.hardCapProbeLimit }
              : {}),
            ...(input.database !== undefined
              ? { database: input.database }
              : {}),
            // Without it a MongoDB find or aggregate that has no limit()
            // returns the driver's default sample of 100 documents.
            ...(current.type === "mongodb" ? { sampleRows: rowLimit } : {}),
          }),
        )
        .catch((error: unknown) => {
          // A SQLite read returns the result sets before the statement that
          // failed; a script that throws all the same (one that is not a
          // read) is still a script that stopped part-way, so the engine's
          // text is not returned either (see partialFailureMessage).
          const reported =
            current.type === "sqlite" &&
            splitSQLiteScript(prepared.queryText).length > 1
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
      // An Elasticsearch search without hits, aggregations or suggestions:
      // the Query Editor shows its total as a row; the total is already in
      // responseMetadata, and no document matched.
      const noHits =
        current.type === "elasticsearch" &&
        !formatted.resultSets?.length &&
        formatted.columns.length === 1 &&
        formatted.columns[0] === "total" &&
        (result.responseMetadata ?? []).some(
          (metadata) => metadata.hits !== undefined,
        );
      // The Redis driver puts the reply of the failed command, error text
      // included, into the result itself: only the replies of the commands
      // before it, attached as statement replies, are kept.
      // An Elasticsearch script: the Query Editor shows its results as one
      // JSON cell; MCP returns each request's results as sets of their own,
      // under the shared row limit.
      // A Redis reply: the Query Editor shows it as one JSON cell; MCP
      // returns one row per element of an array reply, a set per statement.
      const redisReplies =
        current.type === "redis" ? redisStatementRepliesOf(result) : undefined;
      // In a script too, such a search (its only set, a total, with the
      // request's hit total in responseMetadata) returns no row: its set is
      // empty, and takes none of the shared row limit.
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
                // Pass a point in time on so that a client can page with it.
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
      // The database's own text for a failure, bounded; the message around
      // it names how many sets were returned, so its longest form (none of
      // them returned) is charged before the rows.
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
      // A count DynamoDB returns with a lastEvaluatedKey covers one native
      // page (1 MB or the request's Limit), not the table or the index.
      // Judged per request: a script can mix counts with row reads.
      const partialCounts =
        current.type === "dynamodb"
          ? (nativeMetadata ?? []).filter(
              (entry) =>
                entry.select === "COUNT" &&
                entry.lastEvaluatedKey !== undefined &&
                entry.count !== undefined,
            )
          : [];
      // terminate_after: the hits and their total cover part of the matches.
      const stoppedEarly =
        current.type === "elasticsearch"
          ? (nativeMetadata ?? []).filter(
              (entry) => entry.terminatedEarly === true,
            )
          : [];
      // One reason or note for all the requests it is about: notes about
      // each of hundreds of requests would not fit next to the rows.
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
        // A database's own error echoes the query, so the log only says
        // that there was one; any other detail is logged as usual.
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
          ? await this.missingMongoCollections(
              session,
              prepared.queryText,
              call,
            )
          : [];
      const notes = [
        // RapiDB's own remarks about the run, as written.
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
        // The results before a failure are kept, but the call failed.
        isError: error !== undefined,
      };
    });
  }

  /**
   * Runs one statement that may write, after the user confirmed its exact
   * text. Nothing reaches the database before that, and nothing does when
   * anything the confirmation relied on changed meanwhile.
   */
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
    // Once the user was asked: why the write did not run, for the user.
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
      if (manager.isConnectionWritableByMcp?.(connection) !== true) {
        // A read sent here is pointed to the read tools as well.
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
      this.assertCanOpenForWrite(connection);
      if (this.writeConfirmationOpen) {
        return notRun(WRITE_DIALOG_BUSY, "another write is waiting", {
          code: WRITE_CONFIRMATION_BUSY,
          statementSent: false,
        });
      }
      if (signal.aborted) {
        return notRun(
          "The request was cancelled by the client.",
          "cancelled by the client",
        );
      }
      this.writeConfirmationOpen = true;
      holdsDialog = true;

      const sessionKey = await this.writeSessionKey(connection, signal);
      const generation = manager.getConnectionSessionGeneration?.(connectionId);
      const file =
        connection.type === "sqlite"
          ? sqliteFileIdentity(connection.filePath ?? "")
          : undefined;
      if (connection.type === "sqlite" && file === undefined) {
        return notRun(SESSION_CHANGED_MESSAGE, "SQLite file not found");
      }
      // The connect may have taken a while.
      if (signal.aborted) {
        return notRun(
          "The request was cancelled by the client.",
          "cancelled by the client",
        );
      }
      if (database !== undefined) {
        // Only a name the connection lists is shown to the user; it is
        // checked again once the user has answered.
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
            connection.type === "pg"
              ? "postgresql"
              : (SQL_DIALECTS[connection.type] ?? "sql"),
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
          manager.isConnectionWritableByMcp?.(current) !== true
        ) {
          return WRITE_CONNECTION_CHANGED;
        }
        return manager.getQueryTargetSessionKey(connectionId) === sessionKey &&
          manager.getConnectionSessionGeneration?.(connectionId) ===
            generation &&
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
      // The flag stays until the dialog itself closes: a modal dialog cannot
      // be withdrawn, and a second one would queue up behind it.
      holdsDialog = false;
      void answered.finally(() => {
        this.writeConfirmationOpen = false;
      });
      // A Run chosen after the request stopped waiting is told it did not run.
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
          "The request was cancelled by the client.",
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
      return await this.run(
        "execute_write",
        connectionId,
        signal,
        (call) =>
          this.runConfirmedWrite(
            input,
            connection,
            { sessionKey, file, changesSchema, staleReason, progress },
            call,
          ),
        {
          label,
          usesDatabase: false,
          onFailure: (message) => {
            progress.reason ??= message;
          },
        },
      );
    } catch (error) {
      const failure = this.describeFailure(
        error,
        undefined,
        signal.aborted,
        connectionId,
        false,
      );
      progress.reason ??= failure.message;
      return notRun(failure.message, failure.logMessage);
    } finally {
      if (holdsDialog) this.writeConfirmationOpen = false;
      if (asked && !progress.sent) {
        const why = progress.reason ?? "the request ended";
        if (userChoseRun) notice?.(why);
        // Closes what is still open of the dialog.
        ended.abort(why);
      }
    }
  }

  // From here on the statement may have reached the database: nothing is
  // thrown, so that no failure can be reported as one that ran into a limit
  // before anything was sent.
  //
  // Deliberately not given the call's signal, and not raced against it: a
  // write the user approved runs to completion even when the client cancels
  // or disconnects, or the MCP time limit passes (stopping it part-way would
  // leave a script half done). The driver's and database's own time limits
  // still apply. Its outcome is then only logged (see run).
  private async sendWrite(
    input: McpExecuteWriteInput,
    connection: ConnectionConfig,
    sessionKey: string,
    changesSchema: boolean,
    driver: IDBDriver,
  ): Promise<McpCallResult> {
    const { connectionId, statement, database } = input;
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
    try {
      execution = {
        result: await driver.query(statement, undefined, {
          ...(database !== undefined ? { database } : {}),
          ...(manager.getDriverCapabilities(connectionId)?.boundedQueryResults
            ? { hardCap: rowLimit + 1 }
            : {}),
          // Nothing an earlier statement left in a session reaches this one,
          // and nothing this one leaves (a Redis SELECT or MULTI, a
          // PostgreSQL SET) reaches the next.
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
      execution = { error, notSent: isQueryNotSent(error) };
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
    // Whether a refresh was requested, not whether the reload completed.
    const schema = changesSchema
      ? { schemaRefreshed, ...(schemaNote ? { schemaNote } : {}) }
      : {};
    const unknown = (cause: string, error?: unknown): McpCallResult =>
      this.encodeWriteResult({
        payload: {
          error: writeOutcomeUnknown(error, driver),
          outcome: "unknown",
          ...schema,
        },
        isError: true,
        logNote: `outcome unknown (${cause})`,
      });
    if ("error" in execution) {
      const { error } = execution;
      if (notSent) {
        return this.encodeWriteResult({
          payload: {
            error: isRequestRefusal(error)
              ? `The statement was not sent: ${requestRefusalMessage(error)}`
              : WRITE_NOT_SENT,
            outcome: "failed",
            ...schema,
          },
          isError: true,
          logNote: `not sent (${errorKind(error)})`,
        });
      }
      const leftOpen = openTransactionRollbackOf(error);
      if (leftOpen) {
        const answer = describeOpenTransactionRollback(leftOpen);
        return this.encodeWriteResult({
          payload: { ...answer, ...schema },
          isError: true,
          logNote: `transaction left open, rolled back (earlier work: ${leftOpen.earlierWork})`,
        });
      }
      const reported = describeDatabaseReportedError(error);
      if (reported && driver.isConnected() !== false) {
        const noEffect =
          queryNoEffectReason(error) ??
          // SQLite runs a script without transaction control of its own
          // in a savepoint, and rolls back to it on any error.
          (connection.type === "sqlite" && isMutationNotExecutedError(error)
            ? SQLITE_ROLLED_BACK
            : undefined);
        return this.encodeWriteResult({
          payload: {
            error: reported.message,
            outcome: "failed",
            note: isQueryBatchRolledBack(error)
              ? WRITE_ROLLED_BACK_NOTE
              : noEffect !== undefined
                ? writeNothingTookEffect(noEffect)
                : WRITE_FAILED_NOTE,
            ...schema,
          },
          isError: true,
          logNote: `database error (${reported.code})${noEffect !== undefined ? ", nothing took effect" : ""}`,
        });
      }
      const hidden = describeHiddenDatabaseError(error);
      if (hidden && driver.isConnected() !== false) {
        const noEffect = queryNoEffectReason(error);
        return this.encodeWriteResult({
          payload: {
            error: `The database reported an error (code ${hidden.code}). Its text is not shown here: errors of this kind can describe the server or the session rather than the statement.`,
            outcome: "failed",
            note: isQueryBatchRolledBack(error)
              ? WRITE_ROLLED_BACK_NOTE
              : noEffect !== undefined
                ? writeNothingTookEffect(noEffect)
                : WRITE_FAILED_NOTE,
            ...schema,
          },
          isError: true,
          logNote: `database error, text withheld (${hidden.code})`,
        });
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
      // The database's own text for the statement that failed, where it may
      // be shown (see describeDatabaseReportedError). SQLite's process only
      // reports a script's error when SQLite itself raised it.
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
        // What the script did before the error was rolled back with it.
        return this.encodeWriteResult({
          payload: {
            outcome: "failed",
            error: `${writeStoppedMessage(result.failedStatement, databaseError !== undefined)} ${POSTGRES_ROLLBACK_NOTE}`,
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
      // As in run_query: a failed Redis reply carries its error text.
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
      // The driver's remarks about the run, as written; a report already
      // says what they say about its transactions.
      const notes = [
        ...(report
          ? []
          : (formatted.warnings ?? []).map((warning) =>
              boundErrorText(warning),
            )),
        ...(reportPayload.notes ?? []),
      ];
      // A script that controls its own transactions can count rows its own
      // ROLLBACK undid: the count is left out, never reported as applied.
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
      // A count the database did not report is not 0: say so.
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
      // Without the driver's report nothing shows that work committed: a
      // script that stopped part-way has an outcome RapiDB cannot tell.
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
        // The texts beside the rows, at the size they are returned.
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
      // For DynamoDB batches and transactions, the count is processed
      // requests. Single-item requests count confirmed changes only.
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
      // The statement ran; only its answer could not be described.
      return unknown(`result not readable: ${errorKind(error)}`);
    }
  }

  // What the engine reported about the write beyond its outcome, within the
  // response budget: its counts, and as many failed items and unprocessed
  // requests as fit.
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

  // Encoded here, so that a result too large to return still reports the
  // outcome of a write that was sent.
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

  // A statement that only reads goes to run_query or read_table: the user is
  // not asked to confirm a "write" that writes nothing. A statement counts as
  // a read only where run_query's own pre-flight accepts it, and, for SQL,
  // where it calls no routine other than common built-ins (a function can
  // write); scripts that mix reads and writes stay writes.
  private pureReadRefusal(
    connection: ConnectionConfig,
    statement: string,
  ): string | undefined {
    const dialect = PURE_READ_SQL_DIALECTS[connection.type];
    // The SQL Server and Oracle SELECT grammar itself only accepts common
    // built-ins. A separate call heuristic would mistake CTE column lists
    // for function calls.
    if (
      dialect &&
      dialect !== "transactsql" &&
      dialect !== "plsql" &&
      callsSqlRoutine(statement, dialect)
    ) {
      return undefined;
    }
    // What execute_write sends: a bare TableName + Key is a DeleteItem here.
    if (
      connection.type === "dynamodb" &&
      !DYNAMODB_READ_OPERATIONS.has(
        DynamoDBDriver.describeQueryRequests(statement, { writeIntent: true })
          .operation,
      )
    ) {
      return undefined;
    }
    // Before a connection, a driver's own guard is known from its type.
    if (
      dialect === undefined &&
      !this.connectionManager.getDriverCapabilities(connection.id)
        ?.readOnlyQueryGuard
    ) {
      return undefined;
    }
    // A read run_query refuses all the same (Redis KEYS) is still a read.
    const readOnly = preflightQuery(
      this.connectionManager,
      connection.id,
      statement,
      this.limits.defaultRows,
      { ...RUN_QUERY_PREFLIGHT, refuseRedisKeys: false },
    );
    if (!readOnly.ok) return undefined;
    // Don't tell the user this only reads before Oracle's column check:
    // the same syntax can mean an argumentless routine. Keep it off the
    // write path; callers intending a routine can write its call explicitly.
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
    );
    if (!preflight.ok) return preflight.error;
    if (preflight.queryText !== statement) return WRITE_TEXT_WOULD_CHANGE;
    return undefined;
  }

  // The identity of the session the confirmation is for. Only a target that
  // has not been observed yet (DynamoDB) has to be connected to have one.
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

  // The user's session is opened for the write if it is not open: never
  // where that would need the user, or where RapiDB keeps it closed.
  private assertCanOpenForWrite(connection: ConnectionConfig): void {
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
    input: McpExecuteWriteInput,
    connection: ConnectionConfig,
    write: {
      sessionKey: string;
      file?: string;
      changesSchema: boolean;
      staleReason: () => string | undefined;
      progress: McpWriteProgress;
    },
    call: McpCall,
  ): Promise<McpCallResult> {
    const { connectionId } = input;
    const { progress } = write;
    const stale = (reason: string) => {
      progress.reason = reason;
      return new McpToolError(
        writeNotRun(reason),
        `stale confirmation: ${reason}`,
      );
    };
    const assertValid = () => {
      const reason = write.staleReason();
      if (reason !== undefined) throw stale(reason);
    };
    assertValid();
    this.assertCanOpenForWrite(connection);
    // Confirmed writes on one connection run one after the other. A write
    // that stops waiting (time limit, cancellation) sends nothing, and the
    // next one still waits for the one before it.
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
      assertValid();
      this.assertCanOpenForWrite(connection);
      return await this.runWriteInTurn(input, connection, write, call, stale);
    } finally {
      endTurn();
    }
  }

  private async runWriteInTurn(
    input: McpExecuteWriteInput,
    connection: ConnectionConfig,
    write: {
      sessionKey: string;
      file?: string;
      changesSchema: boolean;
      staleReason: () => string | undefined;
      progress: McpWriteProgress;
    },
    call: McpCall,
    stale: (reason: string) => McpToolError,
  ): Promise<McpCallResult> {
    const { connectionId, statement, database } = input;
    const { sessionKey, progress } = write;
    const manager = this.connectionManager;
    const assertValid = () => {
      const reason = write.staleReason();
      if (reason !== undefined) throw stale(reason);
    };
    if (connection.type === "sqlite") {
      if (this.sqliteSessions.isFileHeld(connectionId, write.file)) {
        throw stale(WRITE_SESSION_CHANGED);
      }
      const config = {
        ...connection,
        expectedFileIdentity: write.file,
      };
      const settings = () =>
        manager.getDriverTimeoutSettings?.() ??
        getDefaultDriverTimeoutSettings();
      const driver =
        this.createSqliteDriver?.(config, settings) ??
        new SQLiteDriver(config, settings);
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
            throw stale(WRITE_SESSION_CHANGED);
          throw error;
        }
        call.signal.throwIfAborted();
        assertValid();
        if (own.revoked) throw stale(WRITE_SESSION_CHANGED);
        // A fresh worker has no editor TEMP objects, attachments or PRAGMAs.
        // Check the reviewed file again after the worker has opened it.
        await call.wait(driver.connect());
        call.signal.throwIfAborted();
        assertValid();
        if (own.revoked) throw stale(WRITE_SESSION_CHANGED);
        const blocked = this.writePreflight(connectionId, statement);
        if (blocked) {
          throw new McpToolError(blocked, "refused by the pre-flight");
        }
        progress.sent = true;
        call.writeSent = true;
        return await this.sendWrite(
          input,
          connection,
          sessionKey,
          write.changesSchema,
          driver,
        );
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
      // The connection the query editor uses; the statement gets a session
      // of its own there (see sendWrite).
      driver = await call.wait(
        manager.getDriverForQuery(connectionId, sessionKey),
      );
    } catch (error) {
      if (call.signal.aborted) throw error;
      throw this.connectFailure(connection, error);
    }
    if (!driver) throw stale(WRITE_SESSION_CHANGED);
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
    // Decided again against the live driver, as the editor does.
    const blocked = this.writePreflight(connectionId, statement);
    if (blocked) {
      throw new McpToolError(blocked, "refused by the pre-flight");
    }
    call.signal.throwIfAborted();
    assertValid();
    if (!session.isCurrent()) throw stale(WRITE_SESSION_CHANGED);
    progress.sent = true;
    call.writeSent = true;
    return await this.sendWrite(
      input,
      connection,
      sessionKey,
      write.changesSchema,
      acquired,
    );
  }

  private shapeResultSets(
    sources: readonly (Pick<
      FormattedQueryResultSet,
      "columns" | "rows" | "truncated" | "truncatedBySize"
    > & {
      /** Columns of names returned whole when all of the set's rows fit so. */
      wholeColumns?: readonly number[];
    })[],
    rowLimit: number,
    connection: ConnectionConfig,
    options: {
      driverOmittedSets?: boolean;
      writeBudget?: McpByteBudget;
      nativeMetadata?: readonly Record<string, unknown>[];
      nativePageRows?: number;
      /**
       * Texts the response adds after the rows (an error, its database
       * text): charged at their actual size first, since a long one can
       * exceed what the envelope reserve leaves for it.
       */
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
    // The reason for sets left out, in its longest form, is kept free.
    if (sources.length > 1) {
      budget.take(droppedReason(sources.length, sources.length));
    }
    let returnedRows = 0;
    // A result can be cut short before the row limit is reached, at a
    // limit of the driver's own; the reason given names the one it was.
    const rowLimitReached =
      sources.reduce((count, source) => count + source.rows.length, 0) >=
      rowLimit;
    // Count the formatter's retained rows, not the rows that fit in the
    // response. The byte budget does not give an exhausted maxRows back.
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
          truncated: reasons.length > 0,
          ...(reasons.length > 0 ? { truncationReasons: reasons } : {}),
        };
      };
      // The set without its rows, with every reason it can get and the
      // largest counts they can name: its rows are charged on top.
      const count = source.rows.length;
      const longest: ShapedRows = {
        rows: new Array(count),
        droppedRows: count,
        truncatedCells: count * source.columns.length,
      };
      // The first set is never left out: one whose envelope does not fit
      // is too large to return at all.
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
          // The final encoder checks the actual empty response (which can
          // still fit inside the budget's conservative outer reserve).
          omittedMetadata = (options.nativeMetadata?.length ?? 0) > 0;
          resultSets.push(empty);
          break;
        }
        resultSets.push(empty);
      }
      // Keep the first result's envelope, then fill the remaining budget with
      // whole native metadata records before spending any of it on rows.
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
      // A name cut is no use, and one left out is worse: names are whole
      // only when no row is left out for it.
      const shaped = shapeRows(
        whole && shapeRows(whole, this.limits, budget.fork()).droppedRows === 0
          ? whole
          : cells,
        this.limits,
        budget,
      );
      returnedRows += shaped.rows.length;
      resultSets.push(describe(shaped, shaped.rows));
      // The sets after it get what its own reasons leave of the envelope.
      budget.refund(charge(envelope), charge(describe(shaped, [])));
      // Once rows were left out, the sets after them would be cut too.
      if (shaped.droppedRows > 0) break;
    }
    const droppedSets = sources.length - resultSets.length;
    // DynamoDB's cursor points past the native page, not the rows we kept.
    // The driver flattens the requests' rows into one set, in order: each
    // row request's count says how many of them are its own. A COUNT
    // returns no rows, so its key never depends on the rows kept.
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
      // Text the guard could not read at all is not a write: say why.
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
      const refusal =
        this.connectionManager.isConnectionWritableByMcp?.(connection) === true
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
        // A refusal can quote the query, for example a parser's complaint.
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

  // The opt-in can be withdrawn and the session replaced while a call waits.
  // Checked before anything is returned, so neither leaks a result.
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

  // A SQLite file is read through MCP's own read-only process, so that
  // nothing an MCP call does can end the process the user works in.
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
      // An open that outlives the call must not keep its lease.
      pending.then(
        (late) => late.release(),
        () => undefined,
      );
      if (call.signal.aborted) throw error;
      // Closed under the call, or kept closed while the user's own handle
      // on the file is being closed.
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
    const reconnectBlock =
      manager.getAutomaticReconnectBlockReason(connectionId);
    if (reconnectBlock) throw new McpToolError(reconnectBlock);
    if (!manager.isConnected(connectionId)) {
      const reason = this.connectNeedsUser(connection);
      if (reason) throw needsUserToOpen(connection, reason);
    }
    let driver: IDBDriver | undefined;
    let sessionKey = manager.getQueryTargetSessionKey(connectionId);
    try {
      if (!sessionKey) {
        // A destination that has not been observed yet has no key to verify.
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

  // The driver's full diagnostic stays in the local log.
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

  // A driver may open and keep a pool per database name it is given, so a
  // name is only passed on when the connection itself lists it.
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
    // Engines without schema namespaces address objects by database name.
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
    // SQL engines with real namespaces resolve those names themselves.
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

  // The collections a MongoDB script reads in the connection's database that
  // do not exist there. Best effort: an error or a cut list reports none.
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
          parseMongoQueryOperations(queryText).flatMap((operation) =>
            // getSiblingDB() naming the connection's own database counts too.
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

  // Engines with real schemas answer a schema that does not exist with no
  // objects: asked only then, so a found object costs no extra round trip.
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
      // If the catalog could not be read, keep the original answer.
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
    // A Redis prefix is an address, not a catalog object: it can be empty
    // or missing from bounded discovery and still be a valid read target.
    if (session.connection.type === "redis") return;
    const { driver } = session;
    const exists = await call.metadata(async () => {
      if (driver.tableExists)
        return driver.tableExists(database, schema, table);
      const objects = await driver.listObjects(database, schema);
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
      // list_objects also lists routines and other objects by name.
      const other = await call
        .metadata(() => driver.listObjects(database, schema))
        .then(
          (objects) =>
            objects.find(
              ({ name, type }) =>
                name === table &&
                type !== "table" &&
                type !== "view" &&
                type !== "materializedView",
            )?.type,
          () => undefined,
        );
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
          // If the catalog could not be read, keep the original error.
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

  /** For the local log only: text sent to a client is never value-redacted. */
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

  private listTruncation(
    dropped: number,
    label: string,
  ): Record<string, unknown> {
    const reasons = this.listTruncationReasons(dropped, label);
    return {
      truncated: reasons.length > 0,
      ...(reasons.length > 0 ? { truncationReasons: reasons } : {}),
    };
  }

  private async run(
    tool: string,
    connectionId: string | undefined,
    clientSignal: AbortSignal | undefined,
    operation: (call: McpCall) => Promise<McpCallResult>,
    options: {
      // A call that touches no database takes no slot: it must still answer
      // while every slot is held by work a driver cannot cancel.
      usesDatabase?: boolean;
      /** Used instead of looking the connection up again. */
      label?: string;
      /** Told what the client is told when the call fails. */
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
    // Running from here on, so that waiting for a free slot is bounded too.
    let timer = setTimeout(expire, this.limits.operationTimeoutMs);
    const started: Promise<unknown>[] = [];
    let release: (() => void) | undefined;
    const call: McpCall = {
      signal,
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
        // Resolved before anything else: a connection that is not exposed
        // must not show in the log under its name either.
        label = `${tool} on "${this.requireConnection(connectionId).name}"`;
      }
      if (options.usesDatabase !== false) {
        await call.acquireSlot();
      }
      const result = await operation(call);
      const text = result.text ?? encodeResponse(result.payload, this.limits);
      // A sent write is not stopped when its client goes (see sendWrite):
      // this line is then the only record of its outcome.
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
        // Sent: the outcome is `unknown`, never a time limit or cancellation.
        // A driver or database time limit can still stop the statement.
        logger.warn(
          `MCP ${label}: failed after ${Date.now() - startedAt} ms, after the write was sent: ${errorKind(error)}`,
        );
        return {
          isError: true,
          text: encodeResponse(
            {
              error:
                "Outcome unknown: check the database. The statement was sent, but RapiDB cannot tell whether it took effect: the call ended before the driver answered. Do not simply run it again.",
              outcome: "unknown",
            },
            this.limits,
          ),
        };
      }
      const failure = this.describeFailure(
        error,
        // A driver can report its own expired deadline a moment before the
        // timer here fires; it is the same time limit. MCP's own SQLite
        // process has no other: its timeout error is this one even when
        // its timer ran a millisecond ahead of the clock read here.
        timeout.signal.aborted ||
          Date.now() >= call.deadline ||
          (call.leases.length > 0 && error instanceof DriverTimeoutError)
          ? timeoutMessage
          : undefined,
        clientSignal?.aborted === true,
        connectionId,
        call.session?.isCurrent() === false ||
          call.leases.some((lease) => !lease.isCurrent()),
      );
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
      // The slot and the sessions stay taken until everything the call
      // started has ended, whether or not the driver honoured the abort:
      // otherwise abandoned work would pile up on what the UI also uses.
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

  // What the client is told, and what the local log records. The two differ:
  // a database's own error is for the client and echoes its query, so the
  // log keeps the code only; a driver or transport error is the reverse.
  private describeFailure(
    error: unknown,
    timeoutMessage: string | undefined,
    cancelled: boolean,
    connectionId: string | undefined,
    sessionEnded: boolean,
  ): { message: string; logMessage: string; hint?: string } {
    if (timeoutMessage !== undefined) {
      return { message: timeoutMessage, logMessage: "time limit" };
    }
    if (cancelled) {
      return {
        message: "The request was cancelled by the client.",
        logMessage: "cancelled by the client",
      };
    }
    if (
      connectionId !== undefined &&
      !this.isExposed(this.connectionManager.getConnection(connectionId))
    ) {
      const unavailable = connectionNotAvailable(connectionId);
      return {
        message: unavailable.message,
        logMessage: unavailable.logMessage,
      };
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
    // Written by RapiDB from the request and the table's columns only, such
    // as a filter value a column cannot take: what the client has to change.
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
    const detail = this.logDetail(error, secretContext);
    return {
      message: MCP_GENERIC_ERROR_MESSAGE,
      logMessage: `driver or connection error: ${detail}`,
    };
  }

  // For the local log only, where the existing redaction applies. Bounded,
  // because such an error can still repeat what a client sent.
  private logDetail(error: unknown, secretContext: unknown): string {
    return boundErrorText(
      redactDiagnosticText(
        normalizeUnknownError(error, secretContext).message,
        secretContext,
      ),
    );
  }

  // Error text obeys the same size limit as a result.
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
      } catch {
        // Retry from the original text so its marker reports the right length.
      }
    }
    return JSON.stringify({ error: "" });
  }
}
