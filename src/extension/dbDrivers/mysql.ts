import type { Connection as NativeMysqlConnection, Query } from "mysql2";
import type {
  ConnectionOptions,
  FieldPacket,
  Pool,
  PoolConnection,
  PoolOptions,
  QueryOptions,
  ResultSetHeader,
  RowDataPacket,
} from "mysql2/promise";
import * as mysql from "mysql2/promise";
import type { DdlOnlyDbObjectKind } from "../../shared/dbObjectKinds";
import { isMySQLTimestampPrimaryKeyValue } from "../../shared/mysqlTimestampRowIdentity";
import type { OperationCancellationContext } from "../../shared/safetyContracts";
import type { QueryResultSet } from "../../shared/webviewContracts";
import type { ConnectionConfig } from "../connectionManager";
import { getSshTcpForwardTransport } from "../driverRuntimeConfig";
import { resolveConnectionTlsSettings } from "../services/connectionTls";
import { SqlTlsSocket } from "../services/sqlTlsSocket";
import { buildWhere } from "../table/filterSql";
import { normalizeUnknownError } from "../utils/errorHandling";
import { logger } from "../utils/logger";
import { splitMySQLScript } from "../utils/mysqlScriptSplit";
import {
  hasExecutableMysqlComment,
  isMysqlDashCommentStart,
  MYSQL_EXECUTABLE_COMMENT_MESSAGE,
  MYSQL_EXECUTABLE_COMMENT_SCAN_MESSAGE,
  type SqlCapToken,
  scanSqlForCap,
  unwrapMysqlVersionComments,
} from "../utils/sqlStatementScan";
import {
  BaseDBDriver,
  formatDatetimeForDisplay,
  isComparisonFilterOperator,
  isTemporalCategory,
} from "./BaseDBDriver";
import { queryCollectionLimit, sampledResult } from "./boundedQueryRows";
import { closeDriverResource, createTimeoutRecycler } from "./driverCleanup";
import { type ErdRelationRow, groupErdRelations } from "./erdRelations";
import { exactNumericFilterLiteral } from "./exactNumericFilter";
import {
  hasNumericFilterOperands,
  singlePrecisionFilterNumber,
} from "./filterOperands";
import {
  interruptedAfterCommitFields,
  interruptedAfterCommitReport,
  isInterruptedAfterCommit,
  markInterruptedAfterCommit,
} from "./interruptedWriteReport";
import { literalContainsPattern } from "./literalContains";
import {
  getMetadataContext,
  runWithMetadataCancellation,
  withMetadataResource,
} from "./metadataCancellation";
import {
  MutationNotExecutedError,
  mutationNotSent,
} from "./mutationExecutionState";
import {
  createMysqlStreamingQuery,
  discardMysqlResultHistory,
} from "./mysqlBoundedQuery";
import {
  MYSQL_TABLE_FINGERPRINT,
  MYSQL_TABLE_FINGERPRINT_SQL,
  mysqlColumnHashSql,
  mysqlTableFingerprint,
  sumMysqlColumnHashes,
} from "./mysqlColumnFingerprint";
import { formatMysqlQuery, formatMysqlStringLiteral } from "./mysqlQueryFormat";
import {
  mariaDbGrantedRoles,
  mysqlGrantsShowTriggerAccess,
  parseMysqlCurrentRoles,
  UnverifiedTriggerVisibilityError,
} from "./mysqlTriggerVisibility";
import {
  canonicalizeExactNumeric,
  numberToDecimalString,
  numberWithoutTrailingZeros,
} from "./numericUtils";
import {
  isServerReportedQueryError,
  markQueryNoEffect,
  markQueryNotSent,
  OpenTransactionRolledBackError,
  reportedQueryErrorOf,
  withReportedQueryError,
} from "./queryErrorOutcome";
import { markRequestRefusal } from "./requestRefusal";
import {
  buildSqlDeleteSnapshot,
  readSqlDeleteObservations,
} from "./sqlDeleteSnapshot";
import { splitSqlFilterList } from "./sqlFilterPrelude";
import {
  DriverTimeoutError,
  type DriverTimeoutSettingsProvider,
  throwIfTransactionCancelled,
} from "./timeout";
import {
  TransactionIdentityStore,
  TransactionVerificationError,
  verifyTransaction,
} from "./transactionVerification";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  DatabaseInfo,
  DriverEntityManifest,
  DriverTablePageRequest,
  DriverTablePageResult,
  FilterConditionResult,
  FilterOperator,
  MutationSqlExpression,
  PersistedEditCheckOptions,
  PersistedEditCheckResult,
  QueryColumnMeta,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableInfo,
  TableMutationTarget,
  TransactionContext,
  TransactionOperation,
  TransactionOptions,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  assertTransactionAffectedRows,
  DATETIME_SQL_RE,
  GENERATED_TABLE_READ,
  generatedTableReadOptions,
  groupCatalogRows,
  ISO_DATETIME_RE,
  REUSABLE_TABLE_COLUMN,
} from "./types";

const MYSQL_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table", "view", "function", "procedure"],
  tableSections: {
    columns: "supported",
    constraints: "supported",
    indexes: "supported",
    triggers: "supported",
  },
  tableSectionOverridesByObjectKind: {
    view: {
      constraints: "not_applicable",
      indexes: "not_applicable",
      triggers: "not_applicable",
    },
  },
};

const MYSQL_MAX_RETAINED_RESULT_SETS = 100;
const MYSQL_MAX_RETAINED_RESULT_COLUMNS = 4096;
const MYSQL_JSON_FIELD_TYPE = 245;

type MysqlQueryExecutionOptions = QueryExecutionOptions & {
  // An internal table read retains the columns it selected, which may exceed the limit for user SQL.
  retainedResultColumns?: number;
};

function mysqlQueryColumnMeta(field: FieldPacket): QueryColumnMeta {
  const nativeType = field.type ?? field.columnType;
  const typeName = field.typeName?.trim().toLowerCase();
  const extendedTypeName = field.extendedTypeName?.trim().toLowerCase();
  const extendedFormat = field.extendedFormat?.trim().toLowerCase();
  const numericTypeNames = [typeName, extendedTypeName, extendedFormat];

  if (
    nativeType === 0 ||
    nativeType === 246 ||
    numericTypeNames.some((name) =>
      name ? ["decimal", "newdecimal", "numeric"].includes(name) : false,
    )
  ) {
    return { category: "decimal" };
  }
  if (
    [1, 2, 3, 8, 9, 13, 16].includes(nativeType ?? -1) ||
    numericTypeNames.some((name) =>
      name
        ? [
            "tiny",
            "tinyint",
            "short",
            "smallint",
            "long",
            "int",
            "integer",
            "mediumint",
            "longlong",
            "bigint",
            "int24",
            "year",
            "bit",
          ].includes(name)
        : false,
    )
  ) {
    return { category: "integer" };
  }
  if (
    [4, 5].includes(nativeType ?? -1) ||
    numericTypeNames.some((name) =>
      name ? ["float", "double", "real"].includes(name) : false,
    )
  ) {
    return { category: "float" };
  }
  if (
    [7, 12].includes(nativeType ?? -1) ||
    numericTypeNames.some((name) =>
      name ? ["datetime", "timestamp"].includes(name) : false,
    )
  ) {
    return { category: "datetime" };
  }

  return {
    category:
      nativeType === MYSQL_JSON_FIELD_TYPE ||
      typeName === "json" ||
      extendedTypeName === "json" ||
      extendedFormat === "json"
        ? "json"
        : null,
  };
}

interface MysqlCapturedResultSet {
  fields: FieldPacket[];
  rows: unknown[][];
  rowCount: number;
  truncated: boolean;
  protocolResultIndex: number;
  partial?: boolean;
  completed: boolean;
}

/** Fingerprints that differ: the table no longer has the columns used. */
type MysqlTableChange = { expected: string; actual: string };

type MysqlTablePageRead =
  | { page: DriverTablePageResult; changed?: MysqlTableChange }
  | { page?: undefined; changed: MysqlTableChange };

function isQueryResult(value: unknown): value is QueryResult {
  if (typeof value !== "object" || value === null) return false;
  const result = value as Partial<QueryResult>;
  return (
    Array.isArray(result.columns) &&
    Array.isArray(result.rows) &&
    typeof result.rowCount === "number" &&
    typeof result.executionTimeMs === "number"
  );
}

function isMysqlServerQueryError(error: unknown): error is Error {
  if (!(error instanceof Error)) return false;
  const mysqlError = error as Error & {
    code?: unknown;
    errno?: unknown;
    sqlState?: unknown;
    fatal?: unknown;
  };
  return (
    mysqlError.fatal !== true &&
    (typeof mysqlError.sqlState === "string" ||
      (typeof mysqlError.code === "string" &&
        mysqlError.code.startsWith("ER_") &&
        typeof mysqlError.errno === "number"))
  );
}

function mayMysqlServerHaveRolledBackTransaction(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const native = error as {
    code?: unknown;
    errno?: unknown;
    sqlState?: unknown;
  };
  return (
    native.code === "ER_LOCK_DEADLOCK" ||
    native.errno === 1213 ||
    native.code === "ER_LOCK_WAIT_TIMEOUT" ||
    native.errno === 1205 ||
    native.sqlState === "40001"
  );
}

function mysqlErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function mysqlEngineRollbackRisk(
  target: string,
  row: { ENGINE?: unknown; TRANSACTIONS?: unknown } | undefined,
): string | null {
  const engine =
    typeof row?.ENGINE === "string" ? row.ENGINE.trim().toUpperCase() : "";
  const transactions =
    typeof row?.TRANSACTIONS === "string"
      ? row.TRANSACTIONS.trim().toUpperCase()
      : "";
  if (engine && transactions === "YES") return null;
  const reason =
    engine && transactions === "NO"
      ? `Table ${target} uses the non-transactional MySQL engine ${engine}.`
      : `Cannot confirm rollback support for table ${target}${engine ? ` (engine ${engine})` : ""}: storage engine transaction metadata is unavailable or inconclusive.`;
  return `${reason} Multi-statement table mutations and mutations requiring verification are blocked to avoid partial writes. Use a transactional engine such as InnoDB and ensure its engine metadata is visible.`;
}

function hasJsonValidColumnCheck(
  checkClauses: readonly string[],
  columnName: string,
): boolean {
  const escapeRegex = (value: string) =>
    value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const quotedColumn = `\`${escapeRegex(columnName.replace(/`/g, "``"))}\``;
  const columnReference = /^[a-z_][a-z\d_$]*$/i.test(columnName)
    ? `(?:${quotedColumn}|${escapeRegex(columnName)})`
    : quotedColumn;
  const canonicalCheck = new RegExp(
    `^json_valid\\s*\\(\\s*${columnReference}\\s*\\)$`,
    "i",
  );
  return checkClauses.some((clause) => {
    let expression = clause.trim();
    while (expression.startsWith("(") && expression.endsWith(")")) {
      expression = expression.slice(1, -1).trim();
    }
    return canonicalCheck.test(expression);
  });
}

function isUnavailableCheckMetadataError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const mysqlError = error as Error & { code?: unknown; errno?: unknown };
  return (
    mysqlError.code === "ER_UNKNOWN_TABLE" ||
    mysqlError.code === "ER_NO_SUCH_TABLE" ||
    mysqlError.code === "ER_BAD_FIELD_ERROR" ||
    mysqlError.errno === 1054 ||
    mysqlError.errno === 1109 ||
    mysqlError.errno === 1146
  );
}

type MysqlSslOptions = Exclude<PoolOptions["ssl"], string | undefined>;

export { splitMySQLScript };

const MYSQL_EXECUTABLE_COMMENT_START = /\/\*M?!\d*/y;
const MYSQL_WORD = /[\w$\u0080-\uffff]+/y;
const MYSQL_SET_STATEMENT_PREDECESSORS = new Set([
  "",
  ";",
  "begin",
  "atomic",
  "then",
  "else",
  "do",
  "loop",
  "repeat",
  "for",
]);
const MYSQL_VARIABLE_SCOPES = new Set([
  "global",
  "session",
  "local",
  "persist",
  "persist_only",
]);

function mysqlCodeTokens(
  sql: string,
  backslashEscapes: boolean,
  versionedCommentsRun: boolean,
): string[] {
  const tokens: string[] = [];
  let i = 0;
  const skipQuoted = (q: string) => {
    let text = "";
    i++;
    while (i < sql.length) {
      const c = sql[i];
      if (backslashEscapes && c === "\\" && q !== "`") {
        text += sql.slice(i, i + 2);
        i += 2;
      } else if (c === q && sql[i + 1] === q) {
        text += q;
        i += 2;
      } else if (c === q) {
        i++;
        break;
      } else {
        text += c;
        i++;
      }
    }
    return text;
  };
  while (i < sql.length) {
    const c = sql[i];
    MYSQL_WORD.lastIndex = i;
    if (/\s/.test(c)) {
      i++;
    } else if (isMysqlDashCommentStart(sql, i) || c === "#") {
      while (i < sql.length && sql[i] !== "\n") i++;
    } else if (sql.startsWith("/*", i)) {
      MYSQL_EXECUTABLE_COMMENT_START.lastIndex = i;
      const start = MYSQL_EXECUTABLE_COMMENT_START.exec(sql)?.[0];
      if (start === "/*!" || (start && versionedCommentsRun)) {
        i += start.length;
      } else {
        const end = sql.indexOf("*/", i + 2);
        i = end < 0 ? sql.length : end + 2;
      }
    } else if (sql.startsWith("*/", i)) {
      i += 2;
    } else if (sql.startsWith("@@", i)) {
      tokens.push("@@");
      i += 2;
    } else if (c === "@") {
      i++;
      if (sql[i] === "'" || sql[i] === '"' || sql[i] === "`") {
        skipQuoted(sql[i]);
      } else {
        while (i < sql.length && /[\w$.\u0080-\uffff]/.test(sql[i])) i++;
      }
      tokens.push("@");
    } else if (c === "'") {
      skipQuoted(c);
      tokens.push("'");
    } else if (c === '"' || c === "`") {
      tokens.push(skipQuoted(c).toLowerCase());
    } else if (MYSQL_WORD.test(sql)) {
      tokens.push(sql.slice(i, MYSQL_WORD.lastIndex).toLowerCase());
      i = MYSQL_WORD.lastIndex;
    } else if (sql.startsWith(":=", i)) {
      tokens.push(":=");
      i += 2;
    } else {
      tokens.push(c);
      i++;
    }
  }
  return tokens;
}

function setsSqlMode(tokens: string[]): boolean {
  if (tokens[0] === "create" || tokens[0] === "alter") return false;
  const isAssignment = (token: string | undefined) =>
    token === "=" || token === ":=";
  for (let i = 0; i < tokens.length; i++) {
    if (
      tokens[i] !== "set" ||
      !MYSQL_SET_STATEMENT_PREDECESSORS.has(tokens[i - 1] ?? "")
    ) {
      continue;
    }
    i++;
    const setStatement =
      tokens[i] === "statement" && !isAssignment(tokens[i + 1]);
    if (setStatement) i++;
    while (i < tokens.length) {
      let target = i;
      if (MYSQL_VARIABLE_SCOPES.has(tokens[target])) target++;
      if (tokens[target] === "@@") {
        target++;
        if (
          MYSQL_VARIABLE_SCOPES.has(tokens[target]) &&
          tokens[target + 1] === "."
        ) {
          target += 2;
        }
      }
      if (tokens[target] === "sql_mode" && isAssignment(tokens[target + 1])) {
        return true;
      }
      let depth = 0;
      for (; i < tokens.length; i++) {
        const token = tokens[i];
        if (token === "(") depth++;
        else if (token === ")") depth--;
        else if (
          depth === 0 &&
          (token === "," || token === ";" || (setStatement && token === "for"))
        ) {
          break;
        }
      }
      if (tokens[i] !== ",") break;
      i++;
    }
  }
  return false;
}

function mayChangeSessionSqlMode(
  statement: string,
  backslashEscapes: boolean,
): boolean {
  return [true, false].some((versionedCommentsRun) =>
    setsSqlMode(
      mysqlCodeTokens(statement, backslashEscapes, versionedCommentsRun),
    ),
  );
}

function splitMySQLQueryScript(
  sql: string,
): string[] | ((backslashEscapes: boolean) => string[]) {
  if (!sql.includes("\\")) return splitMySQLScript(sql);
  const [escaped, literal] = [true, false].map((backslashEscapes) => {
    try {
      return splitMySQLScript(sql, { backslashEscapes });
    } catch (error) {
      return error instanceof Error ? error : new Error(String(error));
    }
  });
  if (escaped instanceof Error && literal instanceof Error) throw escaped;
  if (
    Array.isArray(escaped) &&
    Array.isArray(literal) &&
    escaped.length === literal.length &&
    escaped.every((statement, index) => statement === literal[index])
  ) {
    return escaped;
  }
  const changesSqlMode = (
    statements: string[] | Error,
    backslashEscapes: boolean,
  ) =>
    Array.isArray(statements) &&
    statements.some((statement) =>
      mayChangeSessionSqlMode(statement, backslashEscapes),
    );
  if (changesSqlMode(escaped, true) || changesSqlMode(literal, false)) {
    throw new Error(
      "The script changes sql_mode and has backslashes in quoted strings. What they mean depends on NO_BACKSLASH_ESCAPES in sql_mode, so RapiDB cannot tell where the statements end, and it did not send the script. Write these strings without backslashes: '' for a quote and CHAR(92 USING utf8mb4) for a backslash, for example CONCAT('C:', CHAR(92 USING utf8mb4), 'temp').",
    );
  }
  return (backslashEscapes) => {
    const statements = backslashEscapes ? escaped : literal;
    if (statements instanceof Error) throw statements;
    return statements;
  };
}

// hasExecutableMysqlComment keeps the driver exactly as strict as the pre-flight.
// The per-statement scan under both backslash modes is independent of the pre-flight and catches what it misses.
function refuseExecutableMysqlComment(
  sql: string,
  statementsFor: (backslashEscapes: boolean) => string[],
): void {
  const found =
    hasExecutableMysqlComment(sql) ||
    [true, false].some((backslashEscapes) => {
      let statements: string[];
      try {
        statements = statementsFor(backslashEscapes);
      } catch {
        return false;
      }
      return statements.some((statement) => {
        try {
          scanSqlForCap(statement, "mysql", {
            backslashes: backslashEscapes ? "escape" : "literal",
          });
          return false;
        } catch (error) {
          return (
            error instanceof Error &&
            error.message === MYSQL_EXECUTABLE_COMMENT_SCAN_MESSAGE
          );
        }
      });
    });
  if (found) {
    throw markQueryNotSent(new Error(MYSQL_EXECUTABLE_COMMENT_MESSAGE));
  }
}

// Literal recursive ranges and their Cartesian products have no external
// sources. Do not generalize this to arbitrary WITH (or even arbitrary LIMIT).
function sampleMysqlRange(sql: string, probe: number): string | undefined {
  if (sql.length > 4096) return;
  const text = sql.trim().replace(/\s+/g, " ");
  const range =
    /^WITH RECURSIVE (\w+) *\((\w+)\) AS \(SELECT \d+ UNION ALL SELECT (\w+) *\+ *\d+ FROM (\w+) WHERE (\w+) *<=? *\d+\) SELECT (?:\*|(?:\w+\.)?\w+) FROM (.+) LIMIT (\d+)$/i.exec(
      text,
    );
  if (
    !range ||
    range[1] !== range[4] ||
    range[2] !== range[3] ||
    range[2] !== range[5] ||
    !Number.isSafeInteger(Number(range[7])) ||
    Number(range[7]) <= probe
  )
    return;
  for (const term of range[6].split(/ CROSS JOIN /i)) {
    if (/^(\w+)(?: \w+)?$/.exec(term)?.[1] !== range[1]) return;
  }
  return sql.replace(/\d+(?=\s*$)/, String(probe));
}

function emptyMysqlQueryResult(hardCap: number | undefined): QueryResult {
  return {
    columns: [],
    rows: [],
    rowCount: 0,
    executionTimeMs: 0,
    ...(hardCap !== undefined ? { truncated: false } : {}),
  };
}

const MYSQL_SPATIAL_TYPES = new Set([
  "point",
  "linestring",
  "polygon",
  "multipoint",
  "multilinestring",
  "multipolygon",
  "geomcollection",
  "geometrycollection",
  "geometry",
]);
const MYSQL_WKT_VALUE_RE =
  /^(?:srid=\d+;)?\s*(?:point|linestring|polygon|multipoint|multilinestring|multipolygon|geometrycollection)\s*\(/i;
function mysqlTypeName(nativeType: string): string {
  const match = /^[a-z]+/i.exec(nativeType.trim());
  return match?.[0]?.toLowerCase() ?? nativeType.toLowerCase().trim();
}
function mysqlGeneratedKind(
  extra: string | null | undefined,
): ColumnMeta["generatedKind"] {
  if (!extra) {
    return undefined;
  }
  if (/\bstored generated\b/i.test(extra)) {
    return "stored";
  }
  if (/\bvirtual generated\b/i.test(extra)) {
    return "virtual";
  }
  return undefined;
}
function parseMysqlExtraMetadata(extra: string | null | undefined): {
  onUpdateExpression: string | undefined;
  generatedKind: ColumnMeta["generatedKind"];
  identityGeneration: ColumnMeta["identityGeneration"];
} {
  const normalizedExtra = extra?.trim() ?? "";
  const onUpdateExpression = /\bon update\s+(.+)$/i
    .exec(normalizedExtra)?.[1]
    ?.trim();
  return {
    onUpdateExpression,
    generatedKind: mysqlGeneratedKind(normalizedExtra),
    identityGeneration: /\bauto_increment\b/i.test(normalizedExtra)
      ? "auto_increment"
      : undefined,
  };
}
function isValidMysqlDateParts(
  year: number,
  month: number,
  day: number,
): boolean {
  if (month < 1 || month > 12 || day < 1 || day > 31) {
    return false;
  }
  const parsed = new Date(0);
  parsed.setUTCFullYear(year, month - 1, day);
  return (
    parsed.getUTCFullYear() === year &&
    parsed.getUTCMonth() + 1 === month &&
    parsed.getUTCDate() === day
  );
}
function parseMysqlDateParts(value: string): {
  year: number;
  month: number;
  day: number;
} | null {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value.trim());
  if (!match) {
    return null;
  }
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (!isValidMysqlDateParts(year, month, day)) {
    return null;
  }
  return { year, month, day };
}
type ParsedMysqlDatetimeInput = {
  year: number;
  month: number;
  day: number;
  hours: number;
  minutes: number;
  seconds: number;
  fractionMicros: number;
  fractionDigits: number;
  timezoneOffsetMinutes: number | null;
};
function parseMysqlTimezoneOffset(token: string): number {
  if (token === "Z" || token === "z") {
    return 0;
  }
  const sign = token.startsWith("-") ? -1 : 1;
  const hours = Number(token.slice(1, 3));
  const minutes = Number(token.slice(4, 6));
  return sign * (hours * 60 + minutes);
}
function parseMysqlDatetimeParts(
  value: string,
): ParsedMysqlDatetimeInput | null {
  const normalized = value.trim().replace(/ ([+-]\d{2}:\d{2})$/, "$1");
  const match =
    /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})?$/i.exec(
      normalized,
    );
  if (!match) {
    return null;
  }
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hours = Number(match[4]);
  const minutes = Number(match[5]);
  const seconds = Number(match[6]);
  const rawFraction = match[7] ?? "";
  const timezoneToken = match[8] ?? null;
  if (!isValidMysqlDateParts(year, month, day)) {
    return null;
  }
  if (hours > 23 || minutes > 59 || seconds > 59) {
    return null;
  }
  return {
    year,
    month,
    day,
    hours,
    minutes,
    seconds,
    fractionMicros: rawFraction
      ? Number(rawFraction.slice(0, 6).padEnd(6, "0"))
      : 0,
    fractionDigits: Math.min(rawFraction.length, 6),
    timezoneOffsetMinutes: timezoneToken
      ? parseMysqlTimezoneOffset(timezoneToken)
      : null,
  };
}
function formatMysqlDateParts(parts: {
  year: number;
  month: number;
  day: number;
}): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${String(parts.year).padStart(4, "0")}-${pad(parts.month)}-${pad(parts.day)}`;
}
function formatMysqlFraction(
  fractionMicros: number,
  fractionDigits: number,
): string {
  if (fractionDigits === 0) {
    return "";
  }
  const fraction = String(fractionMicros)
    .padStart(6, "0")
    .slice(0, fractionDigits)
    .replace(/0+$/, "");
  return fraction.length > 0 ? `.${fraction}` : "";
}
function formatMysqlDatetimeParts(parts: ParsedMysqlDatetimeInput): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return (
    `${formatMysqlDateParts(parts)} ` +
    `${pad(parts.hours)}:${pad(parts.minutes)}:${pad(parts.seconds)}` +
    formatMysqlFraction(parts.fractionMicros, parts.fractionDigits)
  );
}
function formatMysqlDatetimeUtc(
  parts: ParsedMysqlDatetimeInput,
): string | null {
  if (parts.timezoneOffsetMinutes === null) {
    return formatMysqlDatetimeParts(parts);
  }
  const local = new Date(0);
  local.setUTCFullYear(parts.year, parts.month - 1, parts.day);
  local.setUTCHours(
    parts.hours,
    parts.minutes,
    parts.seconds,
    Math.floor(parts.fractionMicros / 1000),
  );
  const totalMicros =
    BigInt(local.getTime()) * 1000n +
    BigInt(parts.fractionMicros % 1000) -
    BigInt(parts.timezoneOffsetMinutes) * 60n * 1000000n;
  let epochMillis = totalMicros / 1000n;
  let extraMicros = totalMicros % 1000n;
  if (extraMicros < 0n) {
    epochMillis -= 1n;
    extraMicros += 1000n;
  }
  const value = new Date(Number(epochMillis));
  if (Number.isNaN(value.getTime()) || value.getUTCFullYear() < 0) {
    return null;
  }
  const utcFractionMicros =
    value.getUTCMilliseconds() * 1000 + Number(extraMicros);
  const pad = (n: number) => String(n).padStart(2, "0");
  return (
    `${String(value.getUTCFullYear()).padStart(4, "0")}-${pad(value.getUTCMonth() + 1)}-${pad(value.getUTCDate())} ` +
    `${pad(value.getUTCHours())}:${pad(value.getUTCMinutes())}:${pad(value.getUTCSeconds())}` +
    formatMysqlFraction(utcFractionMicros, parts.fractionDigits)
  );
}
function looksLikeMysqlDateInput(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}(?:[ T].*)?$/.test(value.trim());
}
function looksLikeMysqlDatetimeInput(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}[ T]/.test(value.trim());
}
/** A typed time may leave out the seconds. */
function withMysqlSeconds(value: string): string {
  return value
    .trim()
    .replace(/^(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2})(?=Z?$|[+-])/, "$1:00");
}
function normalizeMysqlDateInput(value: string): string | null {
  const trimmed = withMysqlSeconds(value);
  const dateOnly = parseMysqlDateParts(trimmed);
  if (dateOnly) {
    return formatMysqlDateParts(dateOnly);
  }
  if (!ISO_DATETIME_RE.test(trimmed) && !DATETIME_SQL_RE.test(trimmed)) {
    return null;
  }
  const parsed = parseMysqlDatetimeParts(trimmed);
  if (!parsed) {
    return null;
  }
  if (parsed.timezoneOffsetMinutes === null) {
    return formatMysqlDateParts(parsed);
  }
  return formatMysqlDatetimeUtc(parsed)?.slice(0, 10) ?? null;
}
function normalizeMysqlDatetimeInput(value: string): string | null {
  const trimmed = withMysqlSeconds(value);
  if (!ISO_DATETIME_RE.test(trimmed) && !DATETIME_SQL_RE.test(trimmed)) {
    return null;
  }
  const parsed = parseMysqlDatetimeParts(trimmed);
  if (!parsed) {
    return null;
  }
  if (parsed.timezoneOffsetMinutes === null) {
    return formatMysqlDatetimeParts(parsed);
  }
  return formatMysqlDatetimeUtc(parsed);
}
const MYSQL_ZERO_DATE_RE =
  /^(\d{4})-(?:(00)-\d{2}|(\d{2})-00)(?:[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?)?$/;
/**
 * Compares with a date whose month or day is zero, as text: a strict sql_mode
 * refuses such a date as a value in an UPDATE or DELETE. Null for other dates.
 */
function mysqlZeroDateComparison(
  name: string,
  nativeType: string,
  value: unknown,
): (MutationSqlExpression & { before: string }) | null {
  const type = mysqlTypeName(nativeType);
  if (!["date", "datetime", "timestamp"].includes(type)) return null;
  const match =
    typeof value === "string" ? MYSQL_ZERO_DATE_RE.exec(value) : null;
  if (!match) return null;
  const [text, year, , month = "01", time = "00:00:00", fraction = ""] = match;
  const date = text.slice(0, 10);
  const digits = Number(/\((\d)\)/.exec(nativeType)?.[1] ?? 0);
  const shown =
    type === "date"
      ? date
      : `${date} ${time}${digits > 0 ? `.${fraction.padEnd(digits, "0")}` : ""}`;
  return {
    sql: `CAST(${name} AS CHAR) = ?`,
    params: [shown],
    before: `${year}-${month}-01`,
  };
}
function hasMysqlTimezoneOffset(value: string): boolean {
  return parseMysqlDatetimeParts(value)?.timezoneOffsetMinutes != null;
}
function mysqlUtcTimestampValue(value: unknown): string | null {
  if (typeof value !== "string" || !value.endsWith("+00:00")) return null;
  return normalizeMysqlDatetimeInput(value);
}
function mysqlTimestampEpoch(value: string): string | null {
  const parts = parseMysqlDatetimeParts(value);
  if (!parts || parts.timezoneOffsetMinutes === null) return null;
  const local = new Date(0);
  local.setUTCFullYear(parts.year, parts.month - 1, parts.day);
  local.setUTCHours(parts.hours, parts.minutes, parts.seconds, 0);
  const seconds =
    BigInt(local.getTime() / 1000) - BigInt(parts.timezoneOffsetMinutes) * 60n;
  if (seconds < 1n) return null;
  return `${seconds}${formatMysqlFraction(parts.fractionMicros, parts.fractionDigits)}`;
}
function mysqlTimestampEpochParam(
  prefix: string,
  columnName: string,
  value: string,
): string {
  const epoch = mysqlTimestampEpoch(value);
  if (epoch === null) {
    throw new Error(
      `${prefix} Column ${columnName} expects a TIMESTAMP value after 1970-01-01 00:00:00 UTC.`,
    );
  }
  return epoch;
}
function invalidMysqlTemporalInputError(
  columnName: string,
  typeName: string,
): Error {
  return new Error(
    `[RapiDB] Column ${columnName} expects a valid ${typeName.toUpperCase()} value.`,
  );
}
function decodeMysqlBitBuffer(
  buffer: Buffer,
  declaredBits: number,
): number | bigint {
  if (buffer.length === 0) {
    return 0;
  }
  let result = 0n;
  for (const byte of buffer.values()) {
    result = (result << 8n) | BigInt(byte);
  }
  return declaredBits > 48 ? result : Number(result);
}
function parseMysqlBitWidth(nativeType: string): number | null {
  const match = /bit\s*\(\s*(\d+)\s*\)/i.exec(nativeType);
  if (!match) {
    return null;
  }
  const width = Number.parseInt(match[1], 10);
  return Number.isInteger(width) && width > 0 ? width : null;
}
function toMysqlIntegerFilterParam(val: string): number | string {
  if (/^[+-]?\d+$/.test(val)) {
    const big = BigInt(val);
    const safe = BigInt(Number.MAX_SAFE_INTEGER);
    if (big > safe || big < -safe) {
      return val;
    }
  }
  return Number(val);
}
/**
 * MySQL stores the declared spelling of an ENUM or SET member, which it finds
 * by the column's collation, and SET members once each in the declared order.
 */
function canonicalizeMysqlMembers(
  value: unknown,
  column: ColumnTypeMeta,
): { canonical: string | null } | null {
  if (value === null) return { canonical: null };
  if (value === undefined || typeof value === "object") return null;
  const shown = String(value);
  const text = /_ci$/i.test(column.collation ?? "")
    ? shown.toLowerCase()
    : shown;
  return {
    canonical:
      mysqlTypeName(column.nativeType) === "set"
        ? [...new Set(text.split(","))].sort().join(",")
        : text,
  };
}
function nextSingle(value: number, step: 1 | -1): number {
  const single = new Float32Array([value]);
  new Int32Array(single.buffer)[0] += step;
  return single[0];
}
/**
 * The first and last stored FLOAT that a filter value stands for. MySQL shows a
 * FLOAT rounded to six digits (ties to even), so 16777200 stands for every
 * value shown as 16777200 and a longer number for the one FLOAT nearest to it.
 */
export function mysqlFloatFilterRange(
  nativeType: string,
  value: number,
): [number, number] {
  if (mysqlTypeName(nativeType) !== "float") return [value, value];
  const stored = singlePrecisionFilterNumber(value);
  const shown = Math.abs(value);
  const showsFixedDecimals = /\(\s*\d+\s*,/.test(nativeType);
  if (
    showsFixedDecimals ||
    shown === 0 ||
    Number(shown.toPrecision(6)) !== shown
  ) {
    return [stored, stored];
  }
  const [mantissa, exponent] = shown.toExponential(5).split("e");
  const digits = Number(mantissa.replace(".", ""));
  const unit = Number(exponent) - 5;
  const lowTie = Number(
    digits === 100_000
      ? `9999995e${unit - 2}`
      : `${digits * 10 - 5}e${unit - 1}`,
  );
  const highTie = Number(`${digits * 10 + 5}e${unit - 1}`);
  const tieRoundsHere = digits % 2 === 0;
  let low = Math.fround(lowTie);
  if (low < lowTie || (low === lowTie && !tieRoundsHere)) {
    low = nextSingle(low, 1);
  }
  let high = Math.fround(highTie);
  if (high > highTie || (high === highTie && !tieRoundsHere)) {
    high = nextSingle(high, -1);
  }
  if (low > high) return [stored, stored];
  low = Math.min(low, Math.abs(stored));
  high = Math.max(high, Math.abs(stored));
  return value < 0 ? [-high, -low] : [low, high];
}
function buildMysqlFloatFilter(
  nativeType: string,
  col: string,
  operator: FilterOperator,
  val: string | [string, string],
): FilterConditionResult | null {
  const range = (raw: string) => mysqlFloatFilterRange(nativeType, Number(raw));
  if (Array.isArray(val)) {
    if (operator !== "between") return null;
    return {
      sql: `${col} BETWEEN ? AND ?`,
      params: [range(val[0])[0], range(val[1])[1]],
    };
  }
  if (operator === "in") {
    const ranges = splitSqlFilterList(val).map(range);
    if (ranges.every(([low, high]) => low === high)) {
      return {
        sql: `${col} IN (${ranges.map(() => "?").join(", ")})`,
        params: ranges.map(([low]) => low),
      };
    }
    return {
      sql: `(${ranges.map(() => `${col} BETWEEN ? AND ?`).join(" OR ")})`,
      params: ranges.flat(),
    };
  }
  const [low, high] = range(val);
  switch (operator) {
    case "eq":
    case "neq": {
      const not = operator === "neq";
      return low === high
        ? { sql: `${col} ${not ? "!=" : "="} ?`, params: [low] }
        : {
            sql: `${col} ${not ? "NOT " : ""}BETWEEN ? AND ?`,
            params: [low, high],
          };
    }
    case "gt":
      return { sql: `${col} > ?`, params: [high] };
    case "gte":
      return { sql: `${col} >= ?`, params: [low] };
    case "lt":
      return { sql: `${col} < ?`, params: [low] };
    case "lte":
      return { sql: `${col} <= ?`, params: [high] };
    default:
      return null;
  }
}
function mysqlFilterCollation(
  characterSet: string,
  collation: string,
): { characterSet: string; collation: string } | null {
  if (!/^[a-z0-9_]+$/i.test(characterSet) || !/^[a-z0-9_]+$/i.test(collation)) {
    return null;
  }
  return { characterSet, collation };
}
function mysqlBitMaxValue(nativeType: string): bigint | null {
  const width = parseMysqlBitWidth(nativeType);
  return width === null ? null : (1n << BigInt(width)) - 1n;
}
function mysqlBitValidationMessage(
  columnName: string,
  nativeType: string,
): string {
  const width = parseMysqlBitWidth(nativeType);
  if (width === null) {
    return `Column ${columnName} expects a non-negative integer bit value.`;
  }
  return `Column ${columnName} expects an unsigned BIT(${width}) value between 0 and ${mysqlBitMaxValue(nativeType)?.toString() ?? "0"}.`;
}
function parseMysqlBitValue(
  value: unknown,
  nativeType: string,
): {
  canonical: string;
  parameter: number | string;
} | null {
  let bigintValue: bigint;
  if (typeof value === "number") {
    if (!Number.isInteger(value) || value < 0) {
      return null;
    }
    bigintValue = BigInt(value);
  } else if (typeof value === "bigint") {
    if (value < 0n) {
      return null;
    }
    bigintValue = value;
  } else if (typeof value === "string") {
    const normalized = value.trim();
    if (!/^\d+$/.test(normalized)) {
      return null;
    }
    bigintValue = BigInt(normalized);
  } else {
    return null;
  }
  const maxValue = mysqlBitMaxValue(nativeType);
  if (maxValue !== null && bigintValue > maxValue) {
    return null;
  }
  const canonical = bigintValue.toString();
  const safeNumber = BigInt(Number.MAX_SAFE_INTEGER);
  return {
    canonical,
    parameter: bigintValue <= safeNumber ? Number(canonical) : canonical,
  };
}
function isMysqlSpatialPointLike(
  value: unknown,
): value is { x: unknown; y: unknown } {
  return (
    value !== null &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    "x" in value &&
    "y" in value
  );
}
function formatMysqlSpatialCoordinate(value: unknown): string | null {
  if (typeof value === "number") {
    return Number.isFinite(value) ? String(value) : null;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (/^[+-]?(?:\d+(?:\.\d*)?|\d*\.\d+)(?:[eE][+-]?\d+)?$/.test(trimmed)) {
      return trimmed;
    }
  }
  return null;
}
function mysqlPointCoordinatesText(value: unknown): string | null {
  if (!isMysqlSpatialPointLike(value)) {
    return null;
  }
  const x = formatMysqlSpatialCoordinate(value.x);
  const y = formatMysqlSpatialCoordinate(value.y);
  if (x === null || y === null) {
    return null;
  }
  return `${x} ${y}`;
}
function mysqlLineStringCoordinatesText(value: unknown): string | null {
  if (!Array.isArray(value) || value.length === 0) {
    return null;
  }
  const points = value.map((entry) => mysqlPointCoordinatesText(entry));
  if (points.some((entry) => entry === null)) {
    return null;
  }
  return points.join(", ");
}
function mysqlPolygonCoordinatesText(value: unknown): string | null {
  if (!Array.isArray(value) || value.length === 0) {
    return null;
  }
  const rings = value.map((entry) => mysqlLineStringCoordinatesText(entry));
  if (rings.some((entry) => entry === null)) {
    return null;
  }
  return rings.map((ring) => `(${ring})`).join(", ");
}
function inferMysqlSpatialWkt(value: unknown): string | null {
  const point = mysqlPointCoordinatesText(value);
  if (point !== null) {
    return `POINT(${point})`;
  }
  const lineString = mysqlLineStringCoordinatesText(value);
  if (lineString !== null) {
    return `LINESTRING(${lineString})`;
  }
  const polygon = mysqlPolygonCoordinatesText(value);
  if (polygon !== null) {
    return `POLYGON(${polygon})`;
  }
  if (Array.isArray(value) && value.length > 0) {
    const polygons = value.map((entry) => mysqlPolygonCoordinatesText(entry));
    if (polygons.every((entry) => entry !== null)) {
      return `MULTIPOLYGON(${polygons.map((polygonText) => `(${polygonText})`).join(", ")})`;
    }
    const geometries = value.map((entry) => inferMysqlSpatialWkt(entry));
    if (geometries.every((entry) => entry !== null)) {
      return `GEOMETRYCOLLECTION(${geometries.join(", ")})`;
    }
  }
  return null;
}
function buildMysqlSpatialWkt(
  value: unknown,
  nativeType: string,
): string | null {
  const baseType = mysqlTypeName(nativeType);
  switch (baseType) {
    case "point": {
      const coordinates = mysqlPointCoordinatesText(value);
      return coordinates === null ? null : `POINT(${coordinates})`;
    }
    case "linestring": {
      const coordinates = mysqlLineStringCoordinatesText(value);
      return coordinates === null ? null : `LINESTRING(${coordinates})`;
    }
    case "polygon": {
      const coordinates = mysqlPolygonCoordinatesText(value);
      return coordinates === null ? null : `POLYGON(${coordinates})`;
    }
    case "multipoint": {
      const coordinates = mysqlLineStringCoordinatesText(value);
      if (coordinates === null) {
        return null;
      }
      return `MULTIPOINT(${coordinates
        .split(", ")
        .map((point) => `(${point})`)
        .join(", ")})`;
    }
    case "multilinestring": {
      if (!Array.isArray(value) || value.length === 0) {
        return null;
      }
      const lineStrings = value.map((entry) =>
        mysqlLineStringCoordinatesText(entry),
      );
      if (lineStrings.some((entry) => entry === null)) {
        return null;
      }
      return `MULTILINESTRING(${lineStrings.map((lineString) => `(${lineString})`).join(", ")})`;
    }
    case "multipolygon": {
      if (!Array.isArray(value) || value.length === 0) {
        return null;
      }
      const polygons = value.map((entry) => mysqlPolygonCoordinatesText(entry));
      if (polygons.some((entry) => entry === null)) {
        return null;
      }
      return `MULTIPOLYGON(${polygons.map((polygonText) => `(${polygonText})`).join(", ")})`;
    }
    case "geometrycollection": {
      if (!Array.isArray(value) || value.length === 0) {
        return null;
      }
      const geometries = value.map((entry) => inferMysqlSpatialWkt(entry));
      if (geometries.some((entry) => entry === null)) {
        return null;
      }
      return `GEOMETRYCOLLECTION(${geometries.join(", ")})`;
    }
    case "geometry":
      return inferMysqlSpatialWkt(value);
    default:
      return null;
  }
}
function normalizeMysqlSpatialInput(
  value: unknown,
  nativeType: string,
): string | null {
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed === "") {
      return null;
    }
    if (MYSQL_WKT_VALUE_RE.test(trimmed)) {
      return trimmed;
    }
  }
  return buildMysqlSpatialWkt(value, nativeType);
}
function parseMysqlSpatialSridPrefix(value: string): {
  wkt: string;
  srid: number | null;
} {
  const trimmed = value.trim();
  const sridMatch = /^srid=(\d+);(.*)$/i.exec(trimmed);
  if (!sridMatch) {
    return { wkt: trimmed, srid: null };
  }
  const srid = Number(sridMatch[1]);
  if (!Number.isInteger(srid) || srid < 0 || srid > 0xffffffff) {
    throw new TypeError(
      "MySQL spatial SRID must be an unsigned 32-bit integer.",
    );
  }
  return {
    srid,
    wkt: sridMatch[2].trim(),
  };
}

type MysqlGeometryParseResult = {
  geometryType: number;
  body: string;
  wkt: string;
  nextOffset: number;
};

function readMysqlGeometryUInt32(
  view: DataView,
  offset: number,
  littleEndian: boolean,
): number {
  if (offset + 4 > view.byteLength) {
    throw new Error("Invalid WKB: unexpected end of data while reading uint32");
  }
  return view.getUint32(offset, littleEndian);
}

function readMysqlGeometryDouble(
  view: DataView,
  offset: number,
  littleEndian: boolean,
): number {
  if (offset + 8 > view.byteLength) {
    throw new Error(
      "Invalid WKB: unexpected end of data while reading float64",
    );
  }
  return view.getFloat64(offset, littleEndian);
}

function parseMysqlWkbGeometry(
  view: DataView,
  offset: number,
): MysqlGeometryParseResult {
  if (offset + 5 > view.byteLength) {
    throw new Error("Invalid WKB: missing byte order or geometry type");
  }

  const byteOrder = view.getUint8(offset);
  const littleEndian = byteOrder === 1;
  if (!littleEndian && byteOrder !== 0) {
    throw new Error(`Invalid WKB: unsupported byte order ${byteOrder}`);
  }

  let cursor = offset + 1;
  const rawType = readMysqlGeometryUInt32(view, cursor, littleEndian);
  cursor += 4;
  const geometryType = rawType % 1000;

  if (geometryType === 1) {
    const x = readMysqlGeometryDouble(view, cursor, littleEndian);
    cursor += 8;
    const y = readMysqlGeometryDouble(view, cursor, littleEndian);
    cursor += 8;
    const body = `${numberWithoutTrailingZeros(x)} ${numberWithoutTrailingZeros(y)}`;
    return {
      geometryType,
      body,
      wkt: `POINT(${body})`,
      nextOffset: cursor,
    };
  }

  if (geometryType === 2) {
    const pointCount = readMysqlGeometryUInt32(view, cursor, littleEndian);
    cursor += 4;
    const points: string[] = [];
    for (let index = 0; index < pointCount; index += 1) {
      const x = readMysqlGeometryDouble(view, cursor, littleEndian);
      cursor += 8;
      const y = readMysqlGeometryDouble(view, cursor, littleEndian);
      cursor += 8;
      points.push(
        `${numberWithoutTrailingZeros(x)} ${numberWithoutTrailingZeros(y)}`,
      );
    }
    const body = points.join(", ");
    return {
      geometryType,
      body,
      wkt: `LINESTRING(${body})`,
      nextOffset: cursor,
    };
  }

  if (geometryType === 3) {
    const ringCount = readMysqlGeometryUInt32(view, cursor, littleEndian);
    cursor += 4;
    const rings: string[] = [];
    for (let ringIndex = 0; ringIndex < ringCount; ringIndex += 1) {
      const pointCount = readMysqlGeometryUInt32(view, cursor, littleEndian);
      cursor += 4;
      const points: string[] = [];
      for (let pointIndex = 0; pointIndex < pointCount; pointIndex += 1) {
        const x = readMysqlGeometryDouble(view, cursor, littleEndian);
        cursor += 8;
        const y = readMysqlGeometryDouble(view, cursor, littleEndian);
        cursor += 8;
        points.push(
          `${numberWithoutTrailingZeros(x)} ${numberWithoutTrailingZeros(y)}`,
        );
      }
      rings.push(`(${points.join(", ")})`);
    }
    const body = rings.join(", ");
    return {
      geometryType,
      body,
      wkt: `POLYGON(${body})`,
      nextOffset: cursor,
    };
  }

  if (geometryType >= 4 && geometryType <= 7) {
    const geometryCount = readMysqlGeometryUInt32(view, cursor, littleEndian);
    cursor += 4;
    const children: MysqlGeometryParseResult[] = [];
    for (let index = 0; index < geometryCount; index += 1) {
      const parsedChild = parseMysqlWkbGeometry(view, cursor);
      cursor = parsedChild.nextOffset;
      children.push(parsedChild);
    }

    let wkt: string;
    if (geometryType === 4) {
      if (children.some((child) => child.geometryType !== 1)) {
        throw new Error(
          "Invalid WKB: MULTIPOINT contains a non-POINT geometry",
        );
      }
      wkt = `MULTIPOINT(${children
        .map((child) => `(${child.body})`)
        .join(", ")})`;
    } else if (geometryType === 5) {
      if (children.some((child) => child.geometryType !== 2)) {
        throw new Error(
          "Invalid WKB: MULTILINESTRING contains a non-LINESTRING geometry",
        );
      }
      wkt = `MULTILINESTRING(${children
        .map((child) => `(${child.body})`)
        .join(", ")})`;
    } else if (geometryType === 6) {
      if (children.some((child) => child.geometryType !== 3)) {
        throw new Error(
          "Invalid WKB: MULTIPOLYGON contains a non-POLYGON geometry",
        );
      }
      wkt = `MULTIPOLYGON(${children
        .map((child) => `(${child.body})`)
        .join(", ")})`;
    } else {
      wkt = `GEOMETRYCOLLECTION(${children.map((child) => child.wkt).join(", ")})`;
    }

    return {
      geometryType,
      body: "",
      wkt,
      nextOffset: cursor,
    };
  }

  throw new Error(`Unsupported WKB geometry type ${geometryType}`);
}

function decodeMysqlGeometryBuffer(value: Buffer): string | null {
  if (value.length < 9) {
    return null;
  }

  try {
    const srid = value.readUInt32LE(0);
    const view = new DataView(value.buffer, value.byteOffset, value.byteLength);
    const parsed = parseMysqlWkbGeometry(view, 4);
    if (parsed.nextOffset !== view.byteLength) {
      return null;
    }
    return srid > 0 ? `SRID=${srid};${parsed.wkt}` : parsed.wkt;
  } catch {
    return null;
  }
}

function mysqlGeoJsonCoordinateText(value: unknown): string | null {
  if (!Array.isArray(value) || value.length < 2) {
    return null;
  }
  const x = formatMysqlSpatialCoordinate(value[0]);
  const y = formatMysqlSpatialCoordinate(value[1]);
  if (x === null || y === null) {
    return null;
  }
  return `${x} ${y}`;
}

function mysqlGeoJsonLineStringText(value: unknown): string | null {
  if (!Array.isArray(value) || value.length === 0) {
    return null;
  }
  const points = value.map((entry) => mysqlGeoJsonCoordinateText(entry));
  if (points.some((entry) => entry === null)) {
    return null;
  }
  return points.join(", ");
}

function mysqlGeoJsonPolygonText(value: unknown): string | null {
  if (!Array.isArray(value) || value.length === 0) {
    return null;
  }
  const rings = value.map((ring) => mysqlGeoJsonLineStringText(ring));
  if (rings.some((entry) => entry === null)) {
    return null;
  }
  return rings.map((ring) => `(${ring})`).join(", ");
}

function buildMysqlSpatialWktFromGeoJson(value: unknown): string | null {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }

  const record = value as Record<string, unknown>;
  const type = typeof record.type === "string" ? record.type.toLowerCase() : "";

  switch (type) {
    case "point": {
      const coords = mysqlGeoJsonCoordinateText(record.coordinates);
      return coords === null ? null : `POINT(${coords})`;
    }
    case "linestring": {
      const line = mysqlGeoJsonLineStringText(record.coordinates);
      return line === null ? null : `LINESTRING(${line})`;
    }
    case "polygon": {
      const polygon = mysqlGeoJsonPolygonText(record.coordinates);
      return polygon === null ? null : `POLYGON(${polygon})`;
    }
    case "multipoint": {
      const points = mysqlGeoJsonLineStringText(record.coordinates);
      if (points === null) {
        return null;
      }
      return `MULTIPOINT(${points
        .split(", ")
        .map((point) => `(${point})`)
        .join(", ")})`;
    }
    case "multilinestring": {
      if (
        !Array.isArray(record.coordinates) ||
        record.coordinates.length === 0
      ) {
        return null;
      }
      const lines = record.coordinates.map((entry) =>
        mysqlGeoJsonLineStringText(entry),
      );
      if (lines.some((entry) => entry === null)) {
        return null;
      }
      return `MULTILINESTRING(${lines.map((line) => `(${line})`).join(", ")})`;
    }
    case "multipolygon": {
      if (
        !Array.isArray(record.coordinates) ||
        record.coordinates.length === 0
      ) {
        return null;
      }
      const polygons = record.coordinates.map((entry) =>
        mysqlGeoJsonPolygonText(entry),
      );
      if (polygons.some((entry) => entry === null)) {
        return null;
      }
      return `MULTIPOLYGON(${polygons.map((polygon) => `(${polygon})`).join(", ")})`;
    }
    case "geometrycollection": {
      if (!Array.isArray(record.geometries) || record.geometries.length === 0) {
        return null;
      }
      const geometries = record.geometries.map((entry) =>
        buildMysqlSpatialWktFromGeoJson(entry),
      );
      if (geometries.some((entry) => entry === null)) {
        return null;
      }
      return `GEOMETRYCOLLECTION(${geometries.join(", ")})`;
    }
    default:
      return null;
  }
}

function normalizeMysqlQuerySpatialValue(value: unknown): string | null {
  if (Buffer.isBuffer(value)) {
    return decodeMysqlGeometryBuffer(value);
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) {
      return null;
    }
    if (MYSQL_WKT_VALUE_RE.test(trimmed)) {
      return trimmed;
    }
    if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
      try {
        const parsed = JSON.parse(trimmed);
        return (
          buildMysqlSpatialWktFromGeoJson(parsed) ??
          inferMysqlSpatialWkt(parsed)
        );
      } catch {
        return null;
      }
    }
    return null;
  }
  if (value !== null && typeof value === "object") {
    return (
      buildMysqlSpatialWktFromGeoJson(value) ?? inferMysqlSpatialWkt(value)
    );
  }
  return null;
}

function canonicalizeMysqlBitPersistedEditValue(
  value: unknown,
  nativeType?: string,
): {
  canonical: string;
} | null {
  if (value === null) {
    return { canonical: "__rapidb_null__" };
  }
  if (Buffer.isBuffer(value)) {
    const type = nativeType ?? "bit";
    const bitValue = decodeMysqlBitBuffer(
      value,
      parseMysqlBitWidth(type) ?? value.length * 8,
    );
    const parsed = parseMysqlBitValue(bitValue, type);
    if (!parsed) {
      return null;
    }
    return { canonical: parsed.canonical };
  }
  const parsed = parseMysqlBitValue(value, nativeType ?? "bit");
  if (!parsed) {
    return null;
  }
  return { canonical: parsed.canonical };
}
type MysqlObjectRow = RowDataPacket & Record<string, unknown>;
type MysqlArrayRow = unknown[];
type MysqlSelectRows = MysqlArrayRow[];
type MysqlResultPayload = MysqlSelectRows | ResultSetHeader;
type MysqlQueryRows = MysqlResultPayload | MysqlResultPayload[];
type MysqlQueryFields =
  | FieldPacket[]
  | (FieldPacket[] | undefined)[]
  | undefined;
const MYSQL_POOL_CONNECTION_LIMIT = 5;
const MYSQL_POOL_IDLE_TIMEOUT_MS = 120_000;
const MYSQL_KEEPALIVE_DELAY_MS = 30_000;
// A connection idle for longer than this is pinged before use. Steady paging
// stays below it and pays nothing; a shorter silence can still hide a dead one.
const MYSQL_PING_AFTER_IDLE_MS = 5000;
const MYSQL_PING_TIMEOUT_MS = 3000;
const MYSQL_KILL_QUERY_TIMEOUT_MS = 5000;
// Connect and check from a separate connection while the read is paused (the
// server only waits on a blocked write). Long enough for a remote TLS login.
const MYSQL_SAMPLE_CHECK_TIMEOUT_MS = 2000;
const MYSQL_SESSION_PROBE_TIMEOUT_MS = 2000;
const MYSQL_SESSION_INIT_SQL = "SET SESSION autocommit = 1";
const MYSQL_NO_BACKSLASH_ESCAPES_STATUS = 0x0200;
const MYSQL_UTC_TIMESTAMP_OPERAND =
  "CONVERT_TZ(?, '+00:00', @@session.time_zone)";
const MYSQL_TIMESTAMP_EPOCH_OPERAND = "CAST(? AS DECIMAL(20,6))";
const MYSQL_TIMESTAMP_PREFILTER_SECONDS = 86400n;
const MYSQL_FROM_UNIXTIME_SAFE_MAX = 2147483647n;
function mysqlUtcTimestampWriteValues(
  operation: import("./types").TransactionOperation,
): string[] {
  if (!operation.sql.includes(MYSQL_UTC_TIMESTAMP_OPERAND)) return [];
  const params = operation.params ?? [];
  const bound = formatMysqlQuery(operation.sql, params);
  const [before, after] = MYSQL_UTC_TIMESTAMP_OPERAND.split("?");
  return params.filter(
    (value): value is string =>
      typeof value === "string" &&
      bound.includes(`${before}${formatMysqlStringLiteral(value)}${after}`),
  );
}
interface MysqlKillTarget {
  threadId: number;
  identitySql: string;
  identity: string;
}

interface MysqlScanProbe {
  sql: string;
  schema: string;
  table: string;
  columns: number;
  active: () => boolean;
}

// A view can expose the original table's column metadata. Match the source
// in the SQL as well, then verify that exact name while the statement is
// still executing (and therefore holds its metadata lock).
function mysqlScanProbe(
  sql: string,
  database: string | undefined,
  fields: FieldPacket[],
  active: () => boolean,
): MysqlScanProbe | undefined {
  const match =
    /^select\s+\*\s+from\s+(?:([a-z_]\w{0,63})\.)?([a-z_]\w{0,63})$/i.exec(sql);
  if (!match) return;
  const schema = match[1] ?? database;
  const table = match[2];
  if (
    !schema ||
    !fields.every(
      (field) =>
        (field.schema ?? field.db) === schema &&
        field.table === table &&
        field.orgTable === table &&
        field.orgName &&
        field.orgName === field.name,
    )
  )
    return;
  return { sql, schema, table, columns: fields.length, active };
}

const MYSQL_SCAN_CHECK = `
  FROM information_schema.tables t
  JOIN information_schema.processlist p ON p.id = ?
  WHERE p.command = 'Query' AND BINARY p.info = BINARY ?
    AND BINARY t.table_schema = BINARY ? AND BINARY t.table_name = BINARY ?
    AND t.table_type = 'BASE TABLE' AND t.engine = 'InnoDB'
    AND (SELECT COUNT(*) FROM information_schema.columns c
         WHERE c.table_schema = t.table_schema AND c.table_name = t.table_name
           AND BINARY c.table_schema = BINARY t.table_schema
           AND BINARY c.table_name = BINARY t.table_name
         HAVING MAX(COALESCE(c.generation_expression, '') <> ''
                    OR c.extra LIKE '%VIRTUAL GENERATED%'
                    OR c.extra LIKE '%STORED GENERATED%') = 0) = ?`;
// Not "%GENERATED%": MySQL 8 marks DEFAULT CURRENT_TIMESTAMP and other
// expression defaults DEFAULT_GENERATED, which a read never evaluates.
const MYSQL_SAMPLE_STOP_UNCONFIRMED =
  "[RapiDB] MySQL did not confirm that the read stopped at the row limit, so the connection was discarded. Run the query again.";

function mysqlServerIdentitySql(connection: object): string {
  const handshake = Reflect.get(connection, "_handshakePacket");
  const version =
    handshake && typeof handshake === "object"
      ? Reflect.get(handshake, "serverVersion")
      : undefined;
  return typeof version === "string" && !/mariadb/i.test(version)
    ? "SELECT CONNECTION_ID() AS connection_id, @@autocommit AS autocommit, CONCAT_WS(':', @@server_uuid, @@hostname, @@port) AS server_identity"
    : "SELECT CONNECTION_ID() AS connection_id, @@autocommit AS autocommit, CONCAT_WS(':', @@server_id, @@hostname, @@port) AS server_identity";
}
function isMariaDbConnection(connection: unknown): boolean {
  const handshake =
    connection && typeof connection === "object"
      ? Reflect.get(connection, "_handshakePacket")
      : undefined;
  const version =
    handshake && typeof handshake === "object"
      ? Reflect.get(handshake, "serverVersion")
      : undefined;
  return typeof version === "string" && /mariadb/i.test(version);
}
function mysqlHandshakeStatus(connection: object): unknown {
  const handshake = Reflect.get(connection, "_handshakePacket");
  return handshake && typeof handshake === "object"
    ? Reflect.get(handshake, "statusFlags")
    : undefined;
}
function readMysqlServerIdentity(
  rows: unknown,
): { connectionId: number; identity: string } | null {
  const row = Array.isArray(rows) ? rows[0] : undefined;
  if (!row || typeof row !== "object") return null;
  const connectionId = Number(Reflect.get(row, "connection_id"));
  const identity = Reflect.get(row, "server_identity");
  return Number.isSafeInteger(connectionId) &&
    connectionId > 0 &&
    typeof identity === "string" &&
    identity !== ""
    ? { connectionId, identity }
    : null;
}
interface MysqlIdleConnection {
  lastActiveTime: number;
  ping(callback: (error?: Error | null) => void): void;
  destroy(): void;
  stream?: { destroy(): void };
}
interface MysqlQueryOperation {
  cancelled: boolean;
  reject?: (error: Error) => void;
  requestToken?: number;
  connection?: PoolConnection;
  earlierWork?: "none" | "some" | "possible";
}

const MYSQL_NON_COMMITTING_HEADS = /^(SET|USE|ROLLBACK|START|BEGIN)$/;

type MysqlBackslashes = "literal" | "escape" | undefined;

function mysqlUnwrapSetStatement(
  tokens: SqlCapToken[],
): { tokens: SqlCapToken[]; variables: Set<string> } | undefined {
  const word = (index: number) =>
    tokens[index]?.kind === "word" ? tokens[index].text.toUpperCase() : "";
  if (
    word(0) !== "SET" ||
    word(1) !== "STATEMENT" ||
    /^[:=]$/.test(tokens[2]?.text ?? "")
  ) {
    return { tokens, variables: new Set() };
  }
  const variables = new Set<string>();
  let target = true;
  for (let index = 2; index < tokens.length; index++) {
    const token = tokens[index];
    if (token.depth !== 0) continue;
    if (word(index) === "FOR") {
      const inner = mysqlUnwrapSetStatement(tokens.slice(index + 1));
      if (!inner || inner.tokens.length === 0) return undefined;
      for (const name of inner.variables) variables.add(name);
      return { tokens: inner.tokens, variables };
    }
    if (token.text === ",") target = true;
    else if (token.text === "=" || token.text === ":") target = false;
    else if (target && token.kind === "word") {
      variables.add(token.text.toLowerCase());
    }
  }
  return undefined;
}

function mysqlTokens(
  sql: string,
  backslashes: MysqlBackslashes,
): SqlCapToken[] | undefined {
  try {
    return mysqlUnwrapSetStatement(scanSqlForCap(sql, "mysql", { backslashes }))
      ?.tokens;
  } catch {
    return undefined;
  }
}

function mysqlStatementVariables(
  sql: string,
  backslashes: MysqlBackslashes,
): Set<string> | undefined {
  try {
    return mysqlUnwrapSetStatement(scanSqlForCap(sql, "mysql", { backslashes }))
      ?.variables;
  } catch {
    return undefined;
  }
}

function mysqlSavepointOf(
  sql: string,
  backslashes: MysqlBackslashes,
): string | null | undefined {
  const tokens = mysqlTokens(sql, backslashes)?.filter(
    (token) => token.kind === "word" || token.kind === "quoted",
  );
  if (!tokens) return undefined;
  const words = tokens.map((token) =>
    token.kind === "word" ? token.text.toLowerCase() : "",
  );
  let index = 1;
  if (words[0] === "rollback") {
    if (words[index] === "work") index++;
    if (words[index] !== "to") {
      return words
        .slice(index)
        .every((word) => ["and", "no", "chain", "release"].includes(word))
        ? null
        : undefined;
    }
    index++;
  }
  if (words[index] === "savepoint" && tokens.length === index + 2) index++;
  const token = tokens[index];
  if (!token || tokens.length !== index + 1) return undefined;
  return (
    token.kind === "word"
      ? token.text
      : token.text
          .slice(1, -1)
          .replaceAll(token.text[0].repeat(2), token.text[0])
  ).toLowerCase();
}
const MYSQL_REFUSED_BEFORE_RUNNING_ERRNOS = new Set([
  1044, 1046, 1049, 1050, 1054, 1060, 1061, 1064, 1091, 1142, 1143, 1146, 1305,
]);
const MYSQL_DDL_RUN_ERRNOS = new Set([
  1007, 1008, 1050, 1051, 1054, 1060, 1061, 1091, 1146,
]);
const MYSQL_PARSE_ERRNOS = new Set([1064, 1149]);
function mysqlLeadingWords(
  sql: string,
  backslashes: MysqlBackslashes,
  count = 5,
): string[] | undefined {
  return mysqlTokens(sql, backslashes)
    ?.filter((token) => token.kind === "word")
    .slice(0, count)
    .map((token) => token.text.toUpperCase());
}
function mysqlOtherImplicitCommit(words: string[]): boolean {
  const [first = "", second = ""] = words;
  switch (first) {
    case "BEGIN":
    case "ANALYZE":
    case "CACHE":
    case "CHECK":
    case "FLUSH":
    case "OPTIMIZE":
    case "REPAIR":
    case "INSTALL":
    case "UNINSTALL":
    case "IMPORT":
    case "CHANGE":
      return true;
    case "START":
      return /^(TRANSACTION|REPLICA|SLAVE)$/.test(second);
    case "STOP":
      return /^(REPLICA|SLAVE)$/.test(second);
    case "LOCK":
    case "UNLOCK":
      return /^(TABLE|TABLES)$/.test(second);
    case "LOAD":
      return second === "INDEX";
    case "RESET":
      return second !== "PERSIST";
    case "SET":
      return second === "PASSWORD";
    default:
      return false;
  }
}
function mysqlFailedStatementCommitted(
  sql: string,
  errno: unknown,
  backslashes: MysqlBackslashes,
): "yes" | "no" | "unknown" {
  const words = mysqlLeadingWords(sql, backslashes);
  if (!words) return "unknown";
  const ddl =
    /^(CREATE|ALTER|DROP|RENAME|TRUNCATE|GRANT|REVOKE)$/.test(words[0] ?? "") &&
    !words.includes("TEMPORARY");
  if (!ddl && !mysqlOtherImplicitCommit(words)) return "no";
  if (MYSQL_PARSE_ERRNOS.has(errno as number)) return "no";
  return ddl && MYSQL_DDL_RUN_ERRNOS.has(errno as number) ? "yes" : "unknown";
}
function mysqlRowWriteVerb(
  sql: string,
  backslashes: MysqlBackslashes,
): string | null | undefined {
  const tokens = mysqlTokens(sql, backslashes);
  if (!tokens) return undefined;
  const word = (index: number) =>
    tokens[index]?.kind === "word" ? tokens[index].text.toUpperCase() : "";
  const first = word(0);
  if (/^(INSERT|UPDATE|DELETE|REPLACE)$/.test(first)) return first;
  if (first === "LOAD") return word(1) !== "INDEX" ? first : null;
  if (first !== "WITH") return null;
  let depth = 0;
  for (const [index, token] of tokens.entries()) {
    if (token.text === "(") depth++;
    else if (token.text === ")") depth--;
    else if (depth === 0 && index > 0) {
      const next = word(index);
      if (/^(SELECT|TABLE|VALUES)$/.test(next)) return null;
      if (/^(UPDATE|DELETE)$/.test(next)) return next;
    }
  }
  return undefined;
}
const MYSQL_SELF_CONTAINED_ENGINES =
  /^(INNODB|MYISAM|MEMORY|HEAP|ARIA|BLACKHOLE)$/;
function mysqlTemporaryOnlyWrite(
  sql: string,
  backslashes: MysqlBackslashes,
  temporary: Set<string>,
): boolean {
  const all = mysqlTokens(sql, backslashes);
  if (!all) {
    temporary.clear();
    return false;
  }
  const tokens = all.filter((token) => token.depth === 0 && token.text !== ";");
  const word = (index: number) =>
    tokens[index]?.kind === "word" ? tokens[index].text.toUpperCase() : "";
  const nameAt = (index: number): [string, number] | undefined => {
    const part = (at: number) => {
      const token = tokens[at];
      if (token?.kind === "word") return token.text;
      if (token?.kind === "quoted" && token.text.startsWith("`")) {
        return token.text.slice(1, -1).replaceAll("``", "`");
      }
      return undefined;
    };
    const first = part(index);
    if (first === undefined) return undefined;
    if (tokens[index + 1]?.text !== ".") return [first, index + 1];
    const second = part(index + 2);
    return second === undefined ? undefined : [`${first}.${second}`, index + 3];
  };
  const skip = (index: number, words: RegExp) => {
    while (words.test(word(index))) index++;
    return index;
  };
  let at = 0;
  if (word(0) === "WITH") {
    at = tokens.findIndex(
      (_, index) => index > 0 && /^(UPDATE|DELETE)$/.test(word(index)),
    );
    if (at < 0) return false;
  }
  const head = word(at);
  if (head === "CREATE") {
    at = skip(at + 1, /^(OR|REPLACE)$/);
    if (word(at) !== "TEMPORARY") return false;
    if (word(at + 1) !== "TABLE") return true;
    const name = nameAt(skip(at + 2, /^(IF|NOT|EXISTS)$/));
    const engine = tokens.findIndex((_, index) => word(index) === "ENGINE");
    const engineName =
      tokens[engine + 1]?.text === "=" ? engine + 2 : engine + 1;
    if (
      name &&
      !tokens.some((_, index) => /^(UNION|CONNECTION)$/.test(word(index))) &&
      (engine < 0 ||
        MYSQL_SELF_CONTAINED_ENGINES.test(
          tokens[engineName]?.text.replace(/[`'"]/g, "").toUpperCase() ?? "",
        ))
    ) {
      temporary.add(name[0]);
    }
    return true;
  }
  if (head === "DROP" && word(at + 1) === "TEMPORARY") {
    let index = skip(at + 3, /^(IF|EXISTS)$/);
    for (let name = nameAt(index); name; name = nameAt(index)) {
      temporary.delete(name[0]);
      if (tokens[name[1]]?.text !== ",") break;
      index = name[1] + 1;
    }
    return true;
  }
  let target: [string, number] | undefined;
  if (head === "INSERT" || head === "REPLACE") {
    target = nameAt(
      skip(at + 1, /^(LOW_PRIORITY|DELAYED|HIGH_PRIORITY|IGNORE|INTO)$/),
    );
  } else if (head === "LOAD" && /^(DATA|XML)$/.test(word(at + 1))) {
    const into = tokens.findIndex(
      (_, index) => word(index) === "INTO" && word(index + 1) === "TABLE",
    );
    if (into >= 0) target = nameAt(into + 2);
  } else if (head === "UPDATE" || head === "DELETE") {
    let index = skip(at + 1, /^(LOW_PRIORITY|QUICK|IGNORE)$/);
    if (head === "DELETE" && word(index++) !== "FROM") return false;
    target = nameAt(index);
    const ends = head === "UPDATE" ? /^SET$/ : /^(WHERE|ORDER|LIMIT)$/;
    if (target) {
      index = target[1];
      if (word(index) === "AS") index++;
      if (!ends.test(word(index)) && nameAt(index)?.[1] === index + 1) index++;
      if (
        !ends.test(word(index)) &&
        !(head === "DELETE" && tokens[index] === undefined)
      ) {
        target = undefined;
      }
    }
  } else {
    if (
      /^(ALTER|RENAME|DROP|USE)$/.test(head) ||
      mysqlStatementChanges(sql, backslashes) === "unknown"
    ) {
      temporary.clear();
    }
    return false;
  }
  return target !== undefined && temporary.has(target[0]);
}
function mysqlRowWrite(
  sql: string,
  backslashes: MysqlBackslashes,
): boolean | undefined {
  const verb = mysqlRowWriteVerb(sql, backslashes);
  return verb === undefined ? undefined : verb !== null;
}
function mysqlSetsGlobalScope(tokens: SqlCapToken[]): boolean {
  const scope = (index: number) =>
    tokens[index]?.kind === "word" &&
    /^(GLOBAL|PERSIST|PERSIST_ONLY)$/i.test(tokens[index].text);
  for (let at = 1; at < tokens.length; at++) {
    if (
      scope(at) ||
      (tokens[at].text === "@" &&
        tokens[at + 1]?.text === "@" &&
        tokens[at + 1]?.start === tokens[at].end &&
        scope(at + 2) &&
        tokens[at + 3]?.text === ".")
    ) {
      return true;
    }
    while (
      at < tokens.length &&
      !(tokens[at].text === "," && tokens[at].depth === 0)
    ) {
      at++;
    }
  }
  return false;
}
function mysqlStatementChanges(
  sql: string,
  backslashes: MysqlBackslashes,
): "rows" | "yes" | "unknown" | "no" {
  const tokens = mysqlTokens(sql, backslashes);
  if (!tokens) return "unknown";
  const words = tokens
    .filter((token) => token.kind === "word")
    .slice(0, 5)
    .map((token) => token.text.toUpperCase());
  const [first = "", second = ""] = words;
  if (/^(INSERT|UPDATE|DELETE|REPLACE|WITH|LOAD)$/.test(first)) {
    const rowWrite = mysqlRowWrite(sql, backslashes);
    return rowWrite === false ? "no" : "rows";
  }
  if (/^(CREATE|DROP)$/.test(first) && second === "TEMPORARY") return "no";
  if (
    /^(CREATE|ALTER|DROP|RENAME|TRUNCATE|GRANT|REVOKE|INSTALL|UNINSTALL|IMPORT|PURGE|CLONE|BINLOG|CHANGE)$/.test(
      first,
    ) ||
    (first === "RESET" && second !== "QUERY")
  ) {
    return "yes";
  }
  if (first === "SET") {
    return second === "PASSWORD" ||
      (second === "DEFAULT" && words[2] === "ROLE") ||
      mysqlSetsGlobalScope(tokens)
      ? "yes"
      : "no";
  }
  if (/^(CALL|EXECUTE|XA|REPAIR)$/.test(first)) return "unknown";
  return /^(SELECT|TABLE|VALUES|SHOW|DESCRIBE|DESC|EXPLAIN|HELP|DO|USE|START|BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|LOCK|UNLOCK|HANDLER|PREPARE|DEALLOCATE|ANALYZE|CHECK|CHECKSUM|OPTIMIZE|CACHE|FLUSH|KILL|STOP|SHUTDOWN|RESTART|GET|SIGNAL|RESIGNAL)$/.test(
    first,
  )
    ? "no"
    : "unknown";
}

function mysqlEditorWorkOnlyInOpenTransaction(
  statements: string[],
  lastIndex: number,
  backslashes: MysqlBackslashes,
): boolean {
  if (lastIndex < 1) return false;
  const [first, second] = mysqlLeadingWords(statements[0], backslashes) ?? [];
  const beginsTransaction =
    (first === "BEGIN" && (second === undefined || second === "WORK")) ||
    (first === "START" && second === "TRANSACTION");
  if (!beginsTransaction) return false;
  return statements.slice(1, lastIndex + 1).every((sql) => {
    const verb = mysqlRowWriteVerb(sql, backslashes);
    if (verb && /^(INSERT|UPDATE|DELETE|REPLACE)$/.test(verb)) return true;
    const tokens = mysqlTokens(sql, backslashes);
    return (
      tokens?.[0]?.text.toUpperCase() === "SELECT" &&
      !tokens.some(
        (token) => token.kind === "word" && token.text.toUpperCase() === "INTO",
      )
    );
  });
}

function mysqlConfirmedScriptRollback(
  sql: string,
  backslashes: MysqlBackslashes,
  serverStatus: number | undefined,
  warnings: number | undefined,
): boolean {
  return (
    warnings === 0 &&
    serverStatus !== undefined &&
    (serverStatus & 1) === 0 &&
    mysqlLeadingWords(sql, backslashes)?.[0] === "ROLLBACK" &&
    mysqlSavepointOf(sql, backslashes) === null
  );
}

function mysqlIsPlainRead(sql: string, backslashes: MysqlBackslashes): boolean {
  const tokens = mysqlTokens(sql, backslashes);
  return (
    tokens?.[0]?.text.toUpperCase() === "SELECT" &&
    !tokens.some(
      (token) => token.text === "(" || token.text.toUpperCase() === "INTO",
    )
  );
}

function mysqlEditorScriptFailure(
  result: QueryResult,
  error: unknown,
  operation: MysqlQueryOperation | undefined,
  statements: string[],
  failedIndex: number,
  backslashes: MysqlBackslashes,
  confirmedRollbackIndex: number | undefined,
): QueryResult {
  if (
    failedIndex === 0 &&
    statements.length > 1 &&
    result.serverReportedError
  ) {
    result.writeReport = {
      status: "unknown",
      summary: "Later statements were not sent.",
    };
  } else if (
    mysqlEditorWorkOnlyInOpenTransaction(statements, failedIndex, backslashes)
  ) {
    if (operation) operation.earlierWork = "none";
  } else if (
    confirmedRollbackIndex !== undefined &&
    result.serverReportedError &&
    mysqlEditorWorkOnlyInOpenTransaction(
      statements,
      confirmedRollbackIndex - 1,
      backslashes,
    ) &&
    statements
      .slice(confirmedRollbackIndex + 1, failedIndex)
      .every((sql) => mysqlIsPlainRead(sql, backslashes))
  ) {
    const rollbackNote = "The script's ROLLBACK undid its earlier changes.";
    result.error = `${result.error} ${rollbackNote}`;
    result.affectedRows = undefined;
    if (
      confirmedRollbackIndex === failedIndex - 1 &&
      MYSQL_REFUSED_BEFORE_RUNNING_ERRNOS.has(
        Reflect.get(Object(error), "errno"),
      ) &&
      mysqlIsPlainRead(statements[failedIndex], backslashes)
    ) {
      result.batchRolledBack = true;
    } else {
      result.writeReport = {
        status: "unknown",
        summary:
          confirmedRollbackIndex === failedIndex - 1
            ? "The rollback does not cover the failed statement."
            : "The rollback covers only the statements before it.",
      };
    }
  } else if (
    failedIndex > 0 &&
    statements
      .slice(0, failedIndex)
      .every((sql) => mysqlIsPlainRead(sql, backslashes))
  ) {
    result.writeReport = {
      status: "unknown",
      summary: "Earlier SELECT statements completed.",
    };
  }
  return withReportedQueryError(result, error);
}
function mysqlHeaderChanges(
  header: ResultSetHeader,
  kind: "update" | "upsert" | "other",
): "yes" | "possible" | "no" {
  const rows = header.affectedRows ?? 0;
  if (rows <= 0) return "no";
  if (kind === "other") return "yes";
  const info = typeof header.info === "string" ? header.info : "";
  if (kind === "update") {
    const matched = /Rows matched:\s*\d+\s+Changed:\s*(\d+)/.exec(info);
    return matched && Number(matched[1]) > 0 ? "yes" : "possible";
  }
  const records = /Records:\s*(\d+)\s+Duplicates:\s*(\d+)/.exec(info);
  if (records) {
    const [total, duplicates] = [Number(records[1]), Number(records[2])];
    return total > duplicates || rows > total ? "yes" : "possible";
  }
  return rows > 1 && info === "" ? "yes" : "possible";
}
const MYSQL_NO_OP_DDL_NOTES = new Set([
  1007, 1008, 1050, 1051, 1061, 1091, 1304, 1305, 1359, 1360, 1537, 1539, 3162,
  3163, 1973, 1974, 1975, 1976, 4091, 4092,
]);
const MARIADB_NO_OP_ALTER_TABLE_NOTES = new Set([
  1054, 1060, 1061, 1091, 1176, 1507, 1517, 1826,
]);
const MYSQL_NO_OP_ALTER_USER_NOTES = new Set([3162, 1396]);
const MARIADB_NO_OP_ALTER_SEQUENCE_NOTES = new Set([4091]);
const MARIADB_NO_OP_RENAME_TABLE_NOTES = new Set([1146]);
type MysqlConditionalNotes = { count: number; codes: ReadonlySet<number> };
function mysqlTopLevelItems(tokens: SqlCapToken[]): number {
  let depth = 0;
  let items = 1;
  for (const token of tokens) {
    if (token.text === "(") depth++;
    else if (token.text === ")") depth--;
    else if (token.text === "," && depth === 0) items++;
  }
  return items;
}
function mariaDbAlterClauseNotes(clause: SqlCapToken[]): number | undefined {
  const word = (index: number) =>
    clause[index]?.kind === "word" ? clause[index].text.toUpperCase() : "";
  const verb = word(0);
  if ((verb === "ALGORITHM" || verb === "LOCK") && clause.length <= 3) {
    return 0;
  }
  if (!/^(ADD|DROP|CHANGE|MODIFY|ALTER|RENAME)$/.test(verb)) return undefined;
  const open = clause.findIndex((token) => token.text === "(");
  const head = open < 0 ? clause : clause.slice(0, open);
  const at = head.findIndex(
    (token, index) =>
      token.kind === "word" &&
      token.text.toUpperCase() === "IF" &&
      (verb === "ADD"
        ? word(index + 1) === "NOT" && word(index + 2) === "EXISTS"
        : word(index + 1) === "EXISTS"),
  );
  if (at < 0) return undefined;
  if (open === at + 3 && (at === 1 || (at === 2 && word(1) === "COLUMN"))) {
    let depth = 0;
    const columns = clause.slice(open + 1).filter((token) => {
      if (token.text === "(") depth++;
      else if (token.text === ")") depth--;
      return depth === 0;
    });
    return mysqlTopLevelItems(columns);
  }
  return 1;
}
function mariaDbConditionalAlterTableNotes(
  tokens: SqlCapToken[],
  at: number,
): number | undefined {
  const word = (index: number) =>
    tokens[index]?.kind === "word" ? tokens[index].text.toUpperCase() : "";
  if (word(at) === "IF" && word(at + 1) === "EXISTS") at += 2;
  if (tokens[at]?.kind !== "word" && tokens[at]?.kind !== "quoted") {
    return undefined;
  }
  at++;
  if (tokens[at]?.text === ".") at += 2;
  if (word(at) === "NOWAIT") at++;
  else if (word(at) === "WAIT") at += 2;
  const clauses: SqlCapToken[][] = [[]];
  let depth = 0;
  for (const [index, token] of tokens.entries()) {
    if (index < at) continue;
    if (token.text === "(") depth++;
    else if (token.text === ")") depth--;
    else if (depth === 0) {
      const next = tokens[index + 1];
      if (
        token.kind === "word" &&
        token.text.toUpperCase() === "PARTITION" &&
        next?.kind === "word" &&
        next.text.toUpperCase() === "BY"
      ) {
        return undefined;
      }
      if (token.text === ",") {
        clauses.push([]);
        continue;
      }
    }
    clauses[clauses.length - 1].push(token);
  }
  let notes = 0;
  let conditional = false;
  let partitionList = false;
  for (const clause of clauses) {
    if (
      partitionList &&
      clause.length === 1 &&
      (clause[0].kind === "quoted" ||
        (clause[0].kind === "word" && clause[0].text.toUpperCase() !== "FORCE"))
    ) {
      notes++;
      continue;
    }
    const clauseNotes = mariaDbAlterClauseNotes(clause);
    if (clauseNotes === undefined) return undefined;
    notes += clauseNotes;
    conditional ||= clauseNotes > 0;
    partitionList =
      clause[0]?.text.toUpperCase() === "DROP" &&
      clause[1]?.text.toUpperCase() === "PARTITION";
  }
  return conditional ? notes : undefined;
}
function mysqlConditionalDdlNotes(
  sql: string,
  backslashes: MysqlBackslashes,
): MysqlConditionalNotes | undefined {
  const tokens = mysqlTokens(sql, backslashes);
  if (!tokens) return undefined;
  const words = tokens
    .filter((token) => token.kind === "word")
    .slice(0, 8)
    .map((token) => token.text.toUpperCase());
  const [first, second] = words;
  if (first === "ALTER") {
    let at = 1;
    const word = (index: number) =>
      tokens[index]?.kind === "word" ? tokens[index].text.toUpperCase() : "";
    while (word(at) === "ONLINE" || word(at) === "IGNORE") at++;
    const kind = word(at);
    if (kind === "TABLE") {
      const count = mariaDbConditionalAlterTableNotes(tokens, at + 1);
      return count === undefined
        ? undefined
        : { count, codes: MARIADB_NO_OP_ALTER_TABLE_NOTES };
    }
    if (word(at + 1) !== "IF" || word(at + 2) !== "EXISTS") return undefined;
    if (kind === "USER") {
      return {
        count: mysqlTopLevelItems(tokens),
        codes: MYSQL_NO_OP_ALTER_USER_NOTES,
      };
    }
    return kind === "SEQUENCE"
      ? { count: 1, codes: MARIADB_NO_OP_ALTER_SEQUENCE_NOTES }
      : undefined;
  }
  if (first === "RENAME") {
    return (second === "TABLE" || second === "TABLES") &&
      words[2] === "IF" &&
      words[3] === "EXISTS"
      ? {
          count: mysqlTopLevelItems(tokens),
          codes: MARIADB_NO_OP_RENAME_TABLE_NOTES,
        }
      : undefined;
  }
  if (first !== "CREATE" && first !== "DROP") return undefined;
  const at = words.indexOf("IF");
  const exists =
    at > 0 &&
    (first === "DROP"
      ? words[at + 1] === "EXISTS"
      : words[at + 1] === "NOT" && words[at + 2] === "EXISTS");
  if (!exists) return undefined;
  return {
    count:
      first === "CREATE" && second !== "USER" && second !== "ROLE"
        ? 1
        : mysqlTopLevelItems(tokens),
    codes: MYSQL_NO_OP_DDL_NOTES,
  };
}
const MYSQL_MAX_CHECKED_NAMES = 1000;
function mysqlReferencedNames(
  statements: string[],
  backslashes: "literal" | "escape",
): { names: Set<string>; databases: Set<string> } | undefined {
  const names = new Set<string>();
  const databases = new Set<string>();
  for (const sql of statements) {
    let tokens: ReturnType<typeof scanSqlForCap>;
    try {
      tokens = scanSqlForCap(sql, "mysql", { backslashes });
    } catch {
      return undefined;
    }
    for (const [index, token] of tokens.entries()) {
      let name: string;
      if (token.kind === "quoted") {
        const quote = token.text[0];
        name = token.text.slice(1, -1).replaceAll(quote + quote, quote);
      } else if (token.kind === "word") {
        let start = token.start;
        for (let before = index - 1; before >= 0; before--) {
          const previous = tokens[before];
          if (
            previous.kind !== "symbol" ||
            previous.end !== start ||
            !/^[0-9$]$/.test(previous.text)
          )
            break;
          start = previous.start;
        }
        name = sql.slice(start, token.end);
      } else {
        continue;
      }
      const lower = name.toLowerCase();
      if (lower === "temporary") return undefined;
      names.add(lower);
      if (
        tokens[index + 1]?.text === "." ||
        (index === 1 && tokens[0].text.toUpperCase() === "USE")
      ) {
        databases.add(lower);
      }
    }
  }
  return names.size > MYSQL_MAX_CHECKED_NAMES
    ? undefined
    : { names, databases };
}
const MYSQL_NON_TRANSACTIONAL_OBJECT_SQL = `(SELECT t.TABLE_SCHEMA, t.TABLE_NAME,
  (t.TABLE_TYPE NOT IN ('BASE TABLE', 'SYSTEM VERSIONED')
    OR e.TRANSACTIONS IS NULL OR e.TRANSACTIONS <> 'YES'
    OR EXISTS (SELECT 1 FROM information_schema.TRIGGERS g
      WHERE g.EVENT_OBJECT_SCHEMA = t.TABLE_SCHEMA
        AND g.EVENT_OBJECT_TABLE = t.TABLE_NAME)) AS risky
FROM information_schema.TABLES t
LEFT JOIN information_schema.ENGINES e ON e.ENGINE = t.ENGINE
WHERE LOWER(t.TABLE_SCHEMA) IN (?) AND LOWER(t.TABLE_NAME) IN (?)
  AND t.TABLE_TYPE <> 'SYSTEM VIEW')
UNION ALL
(SELECT r.ROUTINE_SCHEMA, r.ROUTINE_NAME, 1 FROM information_schema.ROUTINES r
WHERE r.ROUTINE_TYPE = 'FUNCTION'
  AND LOWER(r.ROUTINE_SCHEMA) IN (?) AND LOWER(r.ROUTINE_NAME) IN (?))
ORDER BY risky DESC
LIMIT ${MYSQL_MAX_CHECKED_NAMES + 1}`;
const MYSQL_DIAGNOSTIC_BUDGET_MS = 5_000;
const MYSQL_PROCEDURE_EFFECT_UNKNOWN = (statement: number) =>
  `Statement ${statement} runs other statements (such as CALL or EXECUTE), which may have committed work of their own before its error.`;
const MYSQL_NON_TRANSACTIONAL_EFFECT_UNKNOWN = (statement: number) =>
  `A table it names, or one the transaction rolled back with the session wrote, may keep changes a rollback does not undo: it is in an engine without transactions (such as MyISAM or MEMORY), or it is a view, a TEMPORARY table, a table with a trigger or a stored function that can write elsewhere, or RapiDB could not tell. Whether statement ${statement}, or that transaction, left changes is not known.`;
const MYSQL_UNSEEN_TRIGGERS_EFFECT_UNKNOWN = (
  statement: number,
  tables: string[],
) =>
  `RapiDB cannot see the triggers of ${tables.join(", ")}: MySQL lists a table's triggers only to an account with the TRIGGER privilege on it, and this account's grants do not show one. A trigger can write to tables a rollback does not undo, so whether statement ${statement}, or that transaction, left changes is not known.`;
const MYSQL_ROLLBACK_KEPT_CHANGES =
  " MySQL warned that a ROLLBACK in the script did not undo every change (non-transactional tables, such as MyISAM, keep theirs).";
const MYSQL_ROW_COMMIT_HEADS = /^(ANALYZE|CHECK|OPTIMIZE|REPAIR|CACHE|LOAD)$/;
const MYSQL_ROW_HEADS =
  /^(SELECT|WITH|TABLE|VALUES|SHOW|DESCRIBE|DESC|EXPLAIN|HELP|CHECKSUM)$/;
const MYSQL_ROLLED_BACK_DML =
  "MySQL rolled the statement back, and nothing before it in this script committed: every table the script names up to it uses an engine with transactions (such as InnoDB) and has no trigger RapiDB can see.";
const MYSQL_REFUSED_BEFORE_RUNNING =
  "MySQL refused the statement before running it, and nothing before it in this script committed.";
const MYSQL_ATOMIC_DDL =
  "MySQL DDL statements are atomic, so the failing one changed nothing, and nothing before it in this script committed.";
function isMysqlSelectRows(rawRows: unknown): rawRows is MysqlSelectRows {
  return (
    Array.isArray(rawRows) &&
    (rawRows.length === 0 || Array.isArray(rawRows[0]))
  );
}

function isMysqlFieldPacket(value: unknown): value is FieldPacket {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    ("name" in value || "columnType" in value)
  );
}

function isMysqlResultFieldGroups(
  fields: MysqlQueryFields,
): fields is (FieldPacket[] | undefined)[] {
  return (
    Array.isArray(fields) &&
    fields.length > 1 &&
    fields.every(
      (fieldGroup) => fieldGroup === undefined || Array.isArray(fieldGroup),
    )
  );
}

function isMysqlResultSetHeader(value: unknown): value is ResultSetHeader {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "affectedRows" in value
  );
}

function splitMysqlQueryResults(
  rawRows: MysqlQueryRows,
  fields: MysqlQueryFields,
): Array<{ rows: MysqlResultPayload; fields?: FieldPacket[] }> {
  if (isMysqlResultFieldGroups(fields)) {
    return (Array.isArray(rawRows) ? rawRows : [rawRows]).map(
      (resultRows, index) => ({
        rows: resultRows as MysqlResultPayload,
        ...(Array.isArray(fields[index]) ? { fields: fields[index] } : {}),
      }),
    );
  }
  return [
    {
      rows: rawRows as MysqlResultPayload,
      ...(Array.isArray(fields) &&
      (fields.length === 0 || isMysqlFieldPacket(fields[0]))
        ? { fields }
        : {}),
    },
  ];
}
export class MySQLDriver extends BaseDBDriver {
  readonly usesLockedTableMutationChecks = true;

  protected override getQueryEditorSqlDialect() {
    return "mysql" as const;
  }

  private pool: Pool | null = null;
  private readonly poolConnections = new Map<
    Pool,
    Set<NativeMysqlConnection>
  >();
  private readonly config: ConnectionConfig;
  private readonly recycleAfterTimeout = createTimeoutRecycler(this);
  private readonly activeTransactionConnections = new Set<PoolConnection>();
  private readonly activeQueryConnections = new Set<PoolConnection>();
  private readonly activeQueryOperations = new Set<MysqlQueryOperation>();
  private readonly discardedMetadataConnections = new WeakSet<object>();
  private activeQueryConnectionSlots = 0;
  private connectionEpoch = 0;
  private connectionAbortController?: AbortController;
  private killQueryConnectionOptions?: ConnectionOptions;
  private readonly killTargets = new WeakMap<object, MysqlKillTarget>();
  private readonly sessionReady = new WeakMap<object, Promise<void>>();
  private readonly autocommitSessions = new WeakSet<object>();
  // Pooled sessions a generated table read left as is. Its FOUND_ROWS() and
  // SHOW WARNINGS survive even COM_RESET_CONNECTION, and field packets cannot
  // tell a table from a view that replaced it, so user SQL never runs on one.
  private readonly tableReadSessions = new WeakSet<object>();
  private readonly previewBackslashEscapes = new WeakMap<object, boolean>();
  // For previews while the pool has no open connection.
  private lastPreviewBackslashEscapes = true;
  private forceSessionAutocommit = false;
  private readonly tableIndexCache = new Map<
    string,
    import("./types").IndexMeta[]
  >();
  private statisticsExpressionSupported: boolean | undefined;
  constructor(
    config: ConnectionConfig,
    timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
  ) {
    super(timeoutSettingsProvider);
    this.config = config;
  }

  private createQueryOptions(
    sql: string,
    params?: QueryOptions["values"],
  ): QueryOptions {
    return {
      sql,
      values: params,
      timeout: this.getDbOperationTimeoutMs(),
    };
  }

  async connect(): Promise<void> {
    const epoch = ++this.connectionEpoch;
    this.connectionAbortController?.abort();
    const abortController = new AbortController();
    this.connectionAbortController = abortController;
    if (this.pool !== null) {
      const previousPool = this.pool;
      this.pool = null;
      try {
        await this.closePool(previousPool);
      } catch {}
    }
    let pool: Pool | undefined;
    try {
      this.assertConnectionEpoch(epoch);
      const tlsSettings = await resolveConnectionTlsSettings(
        this.config,
        abortController.signal,
      );
      this.assertConnectionEpoch(epoch);
      const forwardedTransport = getSshTcpForwardTransport(this.config);
      const ssl: MysqlSslOptions | undefined = tlsSettings
        ? {
            rejectUnauthorized: tlsSettings.rejectUnauthorized,
            verifyIdentity: !tlsSettings.skipHostnameVerification,
            ca: tlsSettings.ca,
            cert: tlsSettings.cert,
            key: tlsSettings.key,
            passphrase: tlsSettings.passphrase,
          }
        : undefined;

      const endpointHost = forwardedTransport?.localHost ?? this.config.host;
      const endpointPort = forwardedTransport?.localPort ?? this.config.port;
      const tlsIdentity = tlsSettings?.servername?.replace(/^\[|\]$/g, "");
      this.assertConnectionEpoch(epoch);
      const connectionOptions: ConnectionOptions = {
        host: tlsIdentity ?? endpointHost,
        port: endpointPort,
        stream: tlsIdentity
          ? () => {
              const socket = new SqlTlsSocket(
                endpointHost || "localhost",
                endpointPort ?? 3306,
                tlsIdentity,
              );
              // mysql2 sets keepalive only on sockets it creates itself.
              socket.once("connect", () =>
                socket.setKeepAlive(true, MYSQL_KEEPALIVE_DELAY_MS),
              );
              return socket.connect(endpointPort ?? 3306);
            }
          : undefined,
        database: this.config.database,
        user: this.config.username,
        password: this.config.password,
        connectTimeout: this.getConnectionTimeoutMs(),
        // Without a delay the first probe goes out after two hours.
        keepAliveInitialDelay: MYSQL_KEEPALIVE_DELAY_MS,
        dateStrings: true,
        jsonStrings: true,
        decimalNumbers: false,
        bigNumberStrings: true,
        supportBigNumbers: true,
        queryFormat: formatMysqlQuery,
        ssl,
      };
      pool = mysql.createPool({
        ...connectionOptions,
        waitForConnections: true,
        connectionLimit: MYSQL_POOL_CONNECTION_LIMIT,
        // mysql2 closes idle connections only while maxIdle is below the
        // limit; idleTimeout then applies to every one of them.
        maxIdle: MYSQL_POOL_CONNECTION_LIMIT - 1,
        idleTimeout: MYSQL_POOL_IDLE_TIMEOUT_MS,
      });
      const connections = new Set<NativeMysqlConnection>();
      this.poolConnections.set(pool, connections);
      const poolOfTheseConnections = pool;
      pool.on?.("connection", (connection) => {
        const native = connection as unknown as NativeMysqlConnection;
        // mysql2 emits no "end" for a destroyed stream, nor for any TLS one.
        for (const old of connections) {
          const stream: { destroyed?: boolean } | undefined = Reflect.get(
            old,
            "stream",
          );
          if (stream?.destroyed) connections.delete(old);
        }
        connections.add(native);
        const forget = () => connections.delete(native);
        native.once("end", forget);
        native.once("error", (error: unknown) => {
          forget();
          // The pool only half-closes a socket, so a dead network can still
          // fail it later. That says nothing about the current connections.
          const closedByUs = Reflect.get(native, "_closing") === true;
          if (this.pool === poolOfTheseConnections && !closedByUs) {
            this.connectionLoss.reportIfLost(error);
          }
        });
        const status = mysqlHandshakeStatus(native);
        if (
          typeof status === "number" &&
          Number.isInteger(status) &&
          status >= 0 &&
          status <= 0xffff
        ) {
          this.setPreviewBackslashEscapes(
            native,
            (status & MYSQL_NO_BACKSLASH_ESCAPES_STATUS) === 0,
          );
        }
        const setAutocommit =
          this.forceSessionAutocommit ||
          typeof status !== "number" ||
          (status & 2) === 0;
        if (setAutocommit) {
          native.query(MYSQL_SESSION_INIT_SQL, (error: Error | null) => {
            if (error) this.failSessionInitialization(native, error);
          });
        }
        const identitySql = mysqlServerIdentitySql(native);
        this.sessionReady.set(
          native,
          new Promise<void>((resolve) => {
            const probeSql = `${identitySql}, @@SESSION.sql_mode AS sql_mode`;
            native.query(probeSql, (error: Error | null, rows: unknown) => {
              const row = Array.isArray(rows) ? rows[0] : undefined;
              const mode =
                !error && row && typeof row === "object"
                  ? Reflect.get(row, "sql_mode")
                  : undefined;
              if (typeof mode === "string") {
                this.setPreviewBackslashEscapes(
                  native,
                  !/(?:^|,)\s*NO_BACKSLASH_ESCAPES\s*(?:,|$)/i.test(mode),
                );
              }
              if (
                !error &&
                !setAutocommit &&
                row &&
                typeof row === "object" &&
                Number(Reflect.get(row, "autocommit")) === 0
              ) {
                this.forceSessionAutocommit = true;
              }
              const identity = error ? null : readMysqlServerIdentity(rows);
              if (
                !error &&
                row &&
                typeof row === "object" &&
                Number(Reflect.get(row, "autocommit")) === 1
              ) {
                this.autocommitSessions.add(native);
              }
              if (identity && identity.connectionId === native.threadId) {
                this.killTargets.set(native, {
                  threadId: identity.connectionId,
                  identitySql,
                  identity: identity.identity,
                });
              }
              resolve();
            });
          }),
        );
      });
      const forcedBeforeProbe = this.forceSessionAutocommit;
      const conn = await pool.getConnection();
      const probe = Reflect.get(conn, "connection");
      const ready =
        probe && typeof probe === "object"
          ? this.sessionReady.get(probe)
          : undefined;
      let probeAnswered = true;
      if (ready) {
        const connectionTimeoutMs = this.getConnectionTimeoutMs();
        let timer: ReturnType<typeof setTimeout> | undefined;
        probeAnswered = await Promise.race([
          ready.then(() => true),
          new Promise<boolean>((resolve) => {
            timer = setTimeout(
              () => resolve(false),
              Math.min(
                MYSQL_SESSION_PROBE_TIMEOUT_MS,
                connectionTimeoutMs > 0
                  ? connectionTimeoutMs
                  : MYSQL_SESSION_PROBE_TIMEOUT_MS,
              ),
            );
          }),
        ]);
        clearTimeout(timer);
      }
      if (
        !probeAnswered ||
        (this.forceSessionAutocommit && !forcedBeforeProbe)
      ) {
        conn.destroy();
      } else {
        conn.release();
      }
      this.assertConnectionEpoch(epoch);
      this.pool = pool;
      this.killQueryConnectionOptions = connectionOptions;
      pool = undefined;
    } catch (error) {
      if (pool) await this.closePool(pool).catch(() => undefined);
      throw error;
    } finally {
      if (this.connectionAbortController === abortController) {
        this.connectionAbortController = undefined;
      }
    }
  }

  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw new DOMException(
        "MySQL connection attempt cancelled",
        "AbortError",
      );
    }
  }
  async disconnect(): Promise<void> {
    this.connectionEpoch += 1;
    this.connectionAbortController?.abort();
    this.connectionAbortController = undefined;
    this.killQueryConnectionOptions = undefined;
    this.tableIndexCache.clear();
    const pool = this.pool;
    this.pool = null;
    if (pool) await this.closePool(pool);
  }

  private failSessionInitialization(
    native: NativeMysqlConnection,
    error: Error,
  ): void {
    const sessionError = new Error(
      `MySQL session initialization (${MYSQL_SESSION_INIT_SQL}) failed: ${normalizeUnknownError(error, this.config).message}`,
    );
    logger.error("MySQL session initialization failed", error);
    const fail = Reflect.get(native, "_handleFatalError");
    try {
      if (typeof fail === "function") fail.call(native, sessionError);
    } finally {
      native.destroy();
    }
  }

  private async closePool(pool: Pool): Promise<void> {
    const connections = this.poolConnections.get(pool);
    this.poolConnections.delete(pool);
    // Including those still logging in, which the "connection" event has not
    // announced yet: nothing else ends a login that gets no answer.
    const opened = (
      pool.pool as unknown as
        | {
            _allConnections?: {
              length: number;
              get?(index: number): NativeMysqlConnection;
            };
          }
        | undefined
    )?._allConnections;
    for (let index = 0; index < (opened?.length ?? 0); index++) {
      const connection = opened?.get?.(index);
      if (connection) connections?.add(connection);
    }
    const discard = () => {
      for (const connection of connections ?? []) {
        connections?.delete(connection);
        try {
          try {
            connection.destroy();
          } finally {
            const stream = (
              connection as unknown as {
                stream?: { destroy(error?: Error): void };
              }
            ).stream;
            stream?.destroy(
              new Error("MySQL connection closed during pool shutdown."),
            );
          }
        } catch (error) {
          logger.error("MySQL transport cleanup failed", error);
        }
      }
    };
    try {
      await closeDriverResource(() => pool.end(), discard);
    } finally {
      discard();
      connections?.clear();
    }
  }

  /**
   * `paused`: nothing reads this connection any more, so the server's side of
   * the socket never closes and mysql2 never reports its end.
   */
  private interruptAndDestroyConnection(
    connection: PoolConnection,
    paused = false,
  ): void {
    const native = Reflect.get(connection, "connection");
    const destroy = () => {
      connection.destroy();
      if (!paused) return;
      const paired = native as unknown as NativeMysqlConnection & {
        stream?: { destroy(): void };
      };
      paired.stream?.destroy();
      for (const opened of this.poolConnections.values()) opened.delete(paired);
    };
    const target =
      native && typeof native === "object"
        ? this.killTargets.get(native)
        : undefined;
    const kill =
      target && target.threadId === connection.threadId
        ? this.killServerQuery(target)
        : undefined;
    if (!kill) {
      destroy();
      return;
    }
    void kill.finally(destroy);
  }

  // A check that fails or runs past its deadline sends no KILL. Once KILL is
  // sent, the read stays paused until the server answers: resuming earlier
  // could let a late KILL interrupt the connection's next statement (MySQL and
  // MariaDB drop a KILL QUERY only if it lands while the thread is idle).
  private async stopSampledScan(
    target: MysqlKillTarget,
    probe: MysqlScanProbe,
    options: NonNullable<MySQLDriver["killQueryConnectionOptions"]>,
  ): Promise<"killed" | "declined" | "unknown"> {
    let killer: Awaited<ReturnType<typeof mysql.createConnection>> | undefined;
    let late = false;
    const dispose = () => {
      const connection = killer;
      killer = undefined;
      connection?.destroy();
    };
    const checked = (async () => {
      killer = await mysql.createConnection({
        ...options,
        connectTimeout: MYSQL_SAMPLE_CHECK_TIMEOUT_MS,
      });
      if (late || !probe.active()) return false;
      const [rows] = await killer.query({
        sql: target.identitySql + MYSQL_SCAN_CHECK,
        values: [
          target.threadId,
          probe.sql,
          probe.schema,
          probe.table,
          probe.columns,
        ],
        timeout: MYSQL_SAMPLE_CHECK_TIMEOUT_MS,
      });
      return (
        !late &&
        probe.active() &&
        Array.isArray(rows) &&
        rows.length === 1 &&
        readMysqlServerIdentity(rows)?.identity === target.identity
      );
    })().catch(() => false);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const verified = await Promise.race([
        checked,
        new Promise<false>((resolve) => {
          timer = setTimeout(
            () => resolve(false),
            MYSQL_SAMPLE_CHECK_TIMEOUT_MS,
          );
        }),
      ]);
      late = true;
      if (!verified || !killer) return "declined";
      try {
        await killer.query({
          sql: `KILL QUERY ${target.threadId}`,
          timeout: MYSQL_KILL_QUERY_TIMEOUT_MS,
        });
        return "killed";
      } catch (error) {
        // An error reply means the server did not run the KILL.
        return isMysqlServerQueryError(error) ? "declined" : "unknown";
      }
    } finally {
      late = true;
      clearTimeout(timer);
      dispose();
      void checked.finally(dispose);
    }
  }

  private killServerQuery(target: MysqlKillTarget): Promise<void> | undefined {
    const options = this.killQueryConnectionOptions;
    const { threadId } = target;
    if (!options || !Number.isSafeInteger(threadId) || threadId <= 0) {
      return undefined;
    }
    let abandoned = false;
    let killer: Awaited<ReturnType<typeof mysql.createConnection>> | undefined;
    const dispose = () => {
      const connection = killer;
      killer = undefined;
      connection?.destroy();
    };
    const attempt = (async () => {
      const connection = await mysql.createConnection({
        ...options,
        connectTimeout: MYSQL_KILL_QUERY_TIMEOUT_MS,
      });
      killer = connection;
      if (abandoned) return;
      const [rows] = await connection.query({
        sql: target.identitySql,
        timeout: MYSQL_KILL_QUERY_TIMEOUT_MS,
      });
      if (abandoned) return;
      if (readMysqlServerIdentity(rows)?.identity !== target.identity) {
        throw new Error(
          "the cancellation connection reached a different server",
        );
      }
      await connection.query({
        sql: `KILL QUERY ${threadId}`,
        timeout: MYSQL_KILL_QUERY_TIMEOUT_MS,
      });
    })();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(
        () => reject(new Error("MySQL KILL QUERY timed out.")),
        MYSQL_KILL_QUERY_TIMEOUT_MS,
      );
    });
    return Promise.race([attempt, deadline])
      .catch((error: unknown) => {
        logger.warn(
          `MySQL KILL QUERY ${threadId} failed: ${normalizeUnknownError(error, this.config).message}`,
        );
      })
      .finally(() => {
        abandoned = true;
        clearTimeout(timer);
        dispose();
        void attempt.then(dispose, dispose);
      });
  }

  private cancelQueryOperation(operation: MysqlQueryOperation): void {
    operation.cancelled = true;
    if (operation.reject) {
      operation.reject(new Error("SQL query cancelled."));
    } else if (
      operation.connection &&
      this.activeQueryConnections.delete(operation.connection)
    ) {
      this.interruptAndDestroyConnection(operation.connection);
    }
  }

  async cancelCurrentOperation(
    context?: OperationCancellationContext,
  ): Promise<void> {
    if (context?.operationName === "query") {
      if (context.requestToken === undefined) {
        return;
      }
      for (const operation of this.activeQueryOperations) {
        if (operation.requestToken !== context.requestToken) {
          continue;
        }
        this.cancelQueryOperation(operation);
      }
      return;
    }

    if (context?.operationName === "runTransaction" || context === undefined) {
      const hadTransactionConnection =
        this.activeTransactionConnections.size > 0;
      for (const connection of [...this.activeTransactionConnections]) {
        this.activeTransactionConnections.delete(connection);
        this.interruptAndDestroyConnection(connection);
      }
      if (context === undefined && !hadTransactionConnection) {
        await this.recycleConnectionAfterTimeout();
      }
    }
  }

  protected override getQuestionMarkPlaceholderOptions() {
    return {
      dialect: "mysql",
      hashLineComments: true,
      dashCommentRequiresWhitespace: true,
    } as const;
  }

  private setPreviewBackslashEscapes(native: object, escapes: boolean): void {
    this.previewBackslashEscapes.set(native, escapes);
    this.lastPreviewBackslashEscapes = escapes;
  }

  override materializePreviewSql(
    sql: string,
    params?: readonly unknown[],
  ): string {
    if (!params?.length || !sql.includes("\\")) {
      return super.materializePreviewSql(sql, params);
    }
    const modes = new Set<boolean>();
    if (this.pool) {
      for (const native of this.poolConnections.get(this.pool) ?? []) {
        if (Reflect.get(native, "_pool") === null) continue;
        modes.add(this.previewBackslashEscapes.get(native) ?? true);
      }
    }
    if (modes.size === 0) modes.add(this.lastPreviewBackslashEscapes);
    const options = this.getQuestionMarkPlaceholderOptions();
    const preview = this.materializePreviewSqlWithOptions(sql, params, {
      ...options,
      backslashEscapes: modes.has(true),
    });
    if (
      modes.size > 1 &&
      preview !==
        this.materializePreviewSqlWithOptions(sql, params, {
          ...options,
          backslashEscapes: false,
        })
    ) {
      throw new Error(
        "[RapiDB] Preview parameter mismatch: MySQL sessions disagree on backslash escaping.",
      );
    }
    return preview;
  }

  async recycleConnectionAfterTimeout(_context?: {
    timeoutKind?: "connection" | "dbOperation";
    operationName?: string;
  }): Promise<void> {
    await this.recycleAfterTimeout();
  }

  isConnected(): boolean {
    return this.pool !== null;
  }

  getEntityManifest(): DriverEntityManifest {
    return MYSQL_ENTITY_MANIFEST;
  }
  private requirePool(): Pool {
    if (!this.pool) {
      throw new Error("[RapiDB] MySQL connection is not established.");
    }
    return this.pool;
  }
  /**
   * Every pooled connection that gets reused comes from here. One that died
   * silently while idle would hang its first statement until the operation
   * limit, so after a pause it has to answer a ping first. If it does not, any
   * other connection unused since then is discarded, so one limit is the most
   * a checkout waits.
   */
  private async checkout(
    pool: Pool,
    signal?: AbortSignal,
    accept: (native: object) => boolean = () => true,
    take: () => Promise<PoolConnection> = () => pool.getConnection(),
  ): Promise<PoolConnection> {
    const startedAt = Date.now();
    // Any other connection is new: never idle, however long its login took and
    // even if the clock was set back since.
    const known = new Set<unknown>(this.poolConnections.get(pool));
    let maxIdleMs = MYSQL_PING_AFTER_IDLE_MS;
    while (true) {
      signal?.throwIfAborted();
      const connection = await take();
      const native = connection.connection as unknown as MysqlIdleConnection;
      if (!signal?.aborted && accept(native)) {
        if (
          !known.has(native) ||
          !(startedAt - native.lastActiveTime > maxIdleMs)
        )
          return connection;
        if (maxIdleMs > 0 && (await this.answersPing(native, signal)))
          return connection;
        maxIdleMs = 0;
      }
      connection.destroy();
      // mysql2 only ends its half; a dead network never closes the other one.
      native.stream?.destroy();
    }
  }

  /** Destroys the connection if it does not answer. */
  private answersPing(
    native: MysqlIdleConnection,
    signal?: AbortSignal,
  ): Promise<boolean> {
    return new Promise((resolve) => {
      const finish = (answered: boolean) => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", giveUp);
        // Before mysql2 emits the socket error: a dead idle connection is not
        // a lost database. The new connection will show whether it is.
        if (!answered) native.destroy();
        resolve(answered);
      };
      const giveUp = () => finish(false);
      const timer = setTimeout(giveUp, MYSQL_PING_TIMEOUT_MS);
      signal?.addEventListener("abort", giveUp, { once: true });
      native.ping((error) => finish(!error));
    });
  }

  private destroyMetadataConnection(
    connection: PoolConnection | NativeMysqlConnection,
  ): void {
    const native = ("connection" in connection
      ? connection.connection
      : connection) as unknown as {
      stream?: { destroy(error?: Error): void };
    };
    const resource = native ?? connection;
    if (this.discardedMetadataConnections.has(resource)) return;
    this.discardedMetadataConnections.add(resource);
    try {
      connection.destroy();
    } finally {
      native?.stream?.destroy(new Error("MySQL metadata operation cancelled."));
    }
  }

  private async acquireMetadataConnection(
    pool: Pool,
    signal: AbortSignal,
  ): Promise<PoolConnection> {
    const core = pool.pool as unknown as {
      _freeConnections: { length: number };
      _allConnections: {
        length: number;
        get?(index: number): NativeMysqlConnection;
      };
      _connectionQueue: { length: number };
      config: { connectionLimit: number };
    };
    if (
      !core?._freeConnections ||
      !core._allConnections ||
      !core._connectionQueue
    )
      throw new Error("MySQL metadata checkout capacity is unavailable.");
    while (true) {
      signal.throwIfAborted();
      if (pool !== this.pool)
        throw new Error("MySQL metadata connection closed.");
      if (
        core._connectionQueue.length === 0 &&
        (core._freeConnections.length > 0 ||
          core.config.connectionLimit === 0 ||
          core._allConnections.length < core.config.connectionLimit)
      ) {
        let onAbort: () => void = () => undefined;
        try {
          return await new Promise<PoolConnection>((resolve, reject) => {
            let cancelled = false;
            let openingConnection: NativeMysqlConnection | undefined;
            onAbort = () => {
              cancelled = true;
              try {
                if (openingConnection)
                  this.destroyMetadataConnection(openingConnection);
              } catch (error) {
                logger.error(
                  "MySQL metadata handshake cancellation failed",
                  error,
                );
              } finally {
                reject(signal.reason);
              }
            };
            signal.addEventListener("abort", onAbort, { once: true });
            const beforeCheckout = core._allConnections.length;
            const checkout = pool.getConnection();
            if (core._allConnections.length > beforeCheckout)
              openingConnection = core._allConnections.get?.(beforeCheckout);
            if (signal.aborted) onAbort();
            void checkout.then((connection) => {
              openingConnection = undefined;
              if (!cancelled && pool === this.pool) resolve(connection);
              else {
                try {
                  this.destroyMetadataConnection(connection);
                } catch (error) {
                  logger.error(
                    "MySQL cancelled metadata checkout cleanup failed",
                    error,
                  );
                }
                reject(new Error("MySQL metadata checkout cancelled."));
              }
            }, reject);
          });
        } finally {
          signal.removeEventListener("abort", onAbort);
        }
      }
      await new Promise<void>((resolve, reject) => {
        const finish = () => {
          clearTimeout(timer);
          signal.removeEventListener("abort", abort);
        };
        const abort = () => {
          finish();
          reject(signal.reason);
        };
        const timer = setTimeout(() => {
          finish();
          resolve();
        }, 25);
        signal.addEventListener("abort", abort, { once: true });
      });
    }
  }

  private async queryObjectRows<TRow extends RowDataPacket = RowDataPacket>(
    sql: string,
    params?: QueryOptions["values"],
  ): Promise<TRow[]> {
    const metadata = getMetadataContext();
    if (metadata) {
      const pool = this.requirePool();
      const connection = await this.checkout(
        pool,
        metadata.signal,
        undefined,
        () => this.acquireMetadataConnection(pool, metadata.signal),
      );
      let destroyed = false;
      const destroy = () => {
        if (destroyed) return;
        destroyed = true;
        this.destroyMetadataConnection(connection);
      };
      try {
        metadata.signal.throwIfAborted();
        const [rows] = await withMetadataResource(destroy, () =>
          connection.query<TRow[]>(this.createQueryOptions(sql, params)),
        );
        return rows;
      } finally {
        if (metadata.signal.aborted) destroy();
        else if (!destroyed) connection.release();
      }
    }
    const pool = this.requirePool();
    const { _freeConnections: free } = (pool.pool ?? {}) as unknown as {
      _freeConnections?: { length: number };
    };
    // pool.query then takes the connection released last: the checked one.
    if (free?.length) (await this.checkout(pool)).release();
    const [rows] = await pool.query<TRow[]>(
      this.createQueryOptions(sql, params),
    );
    return rows;
  }
  private async queryArrayRows(
    queryable: Pool | PoolConnection,
    options: QueryOptions,
  ): Promise<[MysqlQueryRows, MysqlQueryFields]> {
    for (const operation of this.activeQueryOperations) {
      if (operation.connection === queryable && operation.cancelled) {
        throw new Error("SQL query cancelled.");
      }
    }
    const [rows, fields] = await queryable.query({
      ...options,
      timeout: this.getDbOperationTimeoutMs(),
      rowsAsArray: true,
      typeCast: (field, next) =>
        field.type === "GEOMETRY" ? field.buffer() : next(),
    });
    return [rows as MysqlQueryRows, fields as MysqlQueryFields];
  }
  async listDatabases(): Promise<DatabaseInfo[]> {
    const rows = await this.queryObjectRows<MysqlObjectRow>(
      `SELECT SCHEMA_NAME
       FROM information_schema.SCHEMATA
       WHERE SCHEMA_NAME NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
       ORDER BY SCHEMA_NAME`,
    );
    return rows.map((r) => ({
      name: String(Object.values(r)[0] ?? ""),
      schemas: [],
    }));
  }
  async listSchemas(_database: string): Promise<SchemaInfo[]> {
    return [{ name: _database }];
  }
  async listObjects(
    database: string,
    _schema: string,
    { exactName }: { exactName?: string } = {},
  ): Promise<TableInfo[]> {
    const params = exactName === undefined ? [database] : [database, exactName];
    const tableRows = await this.queryObjectRows<
      RowDataPacket & {
        name: string;
        type: string;
      }
    >(
      `SELECT TABLE_NAME AS name, TABLE_TYPE AS type
       FROM information_schema.TABLES
       WHERE TABLE_SCHEMA = ? ${exactName === undefined ? "" : "AND TABLE_NAME=?"} ORDER BY TABLE_NAME`,
      params,
    );
    const objects: TableInfo[] = tableRows.map((r) => ({
      schema: database,
      name: r.name as string,
      type: (r.type === "VIEW" ? "view" : "table") as TableInfo["type"],
    }));
    try {
      const fnRows = await this.queryObjectRows<
        RowDataPacket & {
          name: string;
          type: string;
        }
      >(
        `SELECT ROUTINE_NAME AS name, ROUTINE_TYPE AS type
         FROM information_schema.ROUTINES
         WHERE ROUTINE_SCHEMA = ? ${exactName === undefined ? "" : "AND ROUTINE_NAME=?"} ORDER BY ROUTINE_NAME`,
        params,
      );
      for (const r of fnRows) {
        objects.push({
          schema: database,
          name: r.name as string,
          type: (r.type === "FUNCTION"
            ? "function"
            : "procedure") as TableInfo["type"],
        });
      }
    } catch {}
    return objects;
  }
  async describeTable(
    database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    return (await this.readCatalogColumns(database, table)).get(table) ?? [];
  }
  async describeTables(
    database: string,
    _schema: string,
    tables: readonly string[],
  ) {
    return this.readCatalogColumns(database, tables);
  }
  /** Enforced CHECK clauses by table; a batch is keyed by catalog name. */
  private async readCheckClauses(
    database: string,
    table: string | readonly string[],
  ): Promise<Map<string, string[]>> {
    const single = typeof table === "string" ? table : undefined;
    const result = new Map<string, string[]>();
    let rows: Array<
      RowDataPacket & {
        CHECK_CLAUSE: string | null;
        ENFORCED?: string | null;
        TABLE_NAME: string;
      }
    > = [];
    try {
      rows = await this.queryObjectRows(
        single !== undefined
          ? `SELECT cc.CHECK_CLAUSE, tc.*
           FROM information_schema.TABLE_CONSTRAINTS tc
           NATURAL JOIN information_schema.CHECK_CONSTRAINTS cc
           WHERE tc.TABLE_SCHEMA = ?
             AND tc.TABLE_NAME = ?
             AND tc.CONSTRAINT_TYPE = 'CHECK'`
          : // Joining the two views directly is quadratic in MySQL 8 (3.4 s for
            // 1000 tables). LIMIT keeps both derived tables materialized (16 ms).
            `SELECT cc.CHECK_CLAUSE, tc.*
           FROM (SELECT * FROM information_schema.TABLE_CONSTRAINTS
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN (?) AND CONSTRAINT_TYPE = 'CHECK'
                 LIMIT 18446744073709551615) tc
           NATURAL JOIN (SELECT * FROM information_schema.CHECK_CONSTRAINTS
                 WHERE CONSTRAINT_SCHEMA = ?
                 LIMIT 18446744073709551615) cc`,
        single !== undefined ? [database, table] : [database, table, database],
      );
    } catch (error) {
      if (!isUnavailableCheckMetadataError(error)) throw error;
    }
    for (const row of rows) {
      if (row.ENFORCED !== undefined && row.ENFORCED !== "YES") continue;
      if (typeof row.CHECK_CLAUSE !== "string") continue;
      const key = single ?? row.TABLE_NAME;
      const clauses = result.get(key);
      if (clauses) clauses.push(row.CHECK_CLAUSE);
      else result.set(key, [row.CHECK_CLAUSE]);
    }
    return result;
  }
  private async readCatalogColumns(
    database: string,
    table: string | readonly string[],
  ) {
    const single = typeof table === "string" ? table : undefined;
    const filter = single === undefined ? "IN (?)" : "= ?";
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        TABLE_NAME: string;
        COLUMN_NAME: string;
        TABLE_TYPE: string | null;
        COLUMN_TYPE: string;
        CHARACTER_SET_NAME: string | null;
        COLLATION_NAME: string | null;
        IS_NULLABLE: string;
        COLUMN_DEFAULT: unknown;
        GENERATION_EXPRESSION: string | null;
        EXTRA: string | null;
        IS_PRIMARY_KEY: number | string;
        PRIMARY_KEY_ORDINAL: number | string | null;
        IS_FOREIGN_KEY: number | string;
        COLUMN_HASH: number | string;
      }
    >(
      `SELECT c.TABLE_NAME, c.COLUMN_NAME,
              t.TABLE_TYPE,
              c.COLUMN_TYPE,
              c.CHARACTER_SET_NAME,
              c.COLLATION_NAME,
              c.IS_NULLABLE,
              c.COLUMN_DEFAULT,
              c.GENERATION_EXPRESSION,
              c.EXTRA,
              CASE WHEN pk.COLUMN_NAME IS NULL THEN 0 ELSE 1 END AS IS_PRIMARY_KEY,
              pk.ORDINAL_POSITION AS PRIMARY_KEY_ORDINAL,
              CASE WHEN fk.COLUMN_NAME IS NULL THEN 0 ELSE 1 END AS IS_FOREIGN_KEY,
              ${mysqlColumnHashSql("c")} AS COLUMN_HASH
       FROM information_schema.COLUMNS c
       LEFT JOIN information_schema.TABLES t
         ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
        AND BINARY t.TABLE_SCHEMA = BINARY c.TABLE_SCHEMA AND BINARY t.TABLE_NAME = BINARY c.TABLE_NAME
       LEFT JOIN (
         SELECT kcu.TABLE_NAME,kcu.COLUMN_NAME, kcu.ORDINAL_POSITION
         FROM information_schema.KEY_COLUMN_USAGE kcu
         JOIN information_schema.TABLE_CONSTRAINTS tc
           ON tc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
          AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
          AND tc.TABLE_NAME = kcu.TABLE_NAME
          AND tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
         WHERE kcu.TABLE_SCHEMA = ?
           AND kcu.TABLE_NAME ${filter}
           AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
       ) pk ON pk.COLUMN_NAME = c.COLUMN_NAME AND pk.TABLE_NAME=c.TABLE_NAME
       LEFT JOIN (
         SELECT DISTINCT kcu.TABLE_NAME,kcu.COLUMN_NAME
         FROM information_schema.KEY_COLUMN_USAGE kcu
         JOIN information_schema.TABLE_CONSTRAINTS tc
           ON tc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
          AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
          AND tc.TABLE_NAME = kcu.TABLE_NAME
          AND tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
         WHERE kcu.TABLE_SCHEMA = ?
           AND kcu.TABLE_NAME ${filter}
           AND tc.CONSTRAINT_TYPE = 'FOREIGN KEY'
           AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
       ) fk ON fk.COLUMN_NAME = c.COLUMN_NAME AND fk.TABLE_NAME=c.TABLE_NAME
       WHERE c.TABLE_SCHEMA = ?
         AND c.TABLE_NAME ${filter}
       ORDER BY c.ORDINAL_POSITION`,
      [database, table, database, table, database, table],
    );
    const groups = groupCatalogRows(rows, single);
    // CHECK clauses matter only for the JSON alias of text columns.
    const textTables = [...groups]
      .filter(([, group]) =>
        group.some((row) => this.mapTypeCategory(row.COLUMN_TYPE) === "text"),
      )
      .map(([name]) => name);
    const checks =
      textTables.length === 0
        ? new Map<string, string[]>()
        : await this.readCheckClauses(database, single ?? textTables);
    const result = new Map<string, ColumnMeta[]>();
    for (const [name, group] of groups) {
      const checkClauses = checks.get(name) ?? [];
      const fingerprint = sumMysqlColumnHashes(
        group.map((row) => row.COLUMN_HASH),
      );
      result.set(
        name,
        group.map((r) => {
          const generationExpression =
            typeof r.GENERATION_EXPRESSION === "string" &&
            r.GENERATION_EXPRESSION.trim().length > 0
              ? r.GENERATION_EXPRESSION.trim()
              : undefined;
          const extraMetadata = parseMysqlExtraMetadata(
            r.EXTRA as string | null | undefined,
          );
          const isComputed =
            generationExpression !== undefined ||
            extraMetadata.generatedKind !== undefined;
          const defaultValue =
            !isComputed && r.COLUMN_DEFAULT != null
              ? String(r.COLUMN_DEFAULT)
              : undefined;
          const isJsonAlias =
            this.mapTypeCategory(r.COLUMN_TYPE) === "text" &&
            hasJsonValidColumnCheck(checkClauses, r.COLUMN_NAME);
          return {
            [REUSABLE_TABLE_COLUMN]: r.TABLE_TYPE === "BASE TABLE",
            ...(fingerprint === undefined
              ? {}
              : { [MYSQL_TABLE_FINGERPRINT]: fingerprint }),
            name: r.COLUMN_NAME as string,
            type: r.COLUMN_TYPE as string,
            ...(isJsonAlias ? { exportCategory: "json" as const } : {}),
            characterSet:
              typeof r.CHARACTER_SET_NAME === "string"
                ? r.CHARACTER_SET_NAME
                : undefined,
            collation:
              typeof r.COLLATION_NAME === "string"
                ? r.COLLATION_NAME
                : undefined,
            nullable: r.IS_NULLABLE === "YES",
            defaultValue,
            identityGeneration: extraMetadata.identityGeneration,
            onUpdateExpression: extraMetadata.onUpdateExpression,
            isComputed,
            computedExpression: generationExpression,
            generatedKind: extraMetadata.generatedKind,
            isPersisted:
              extraMetadata.generatedKind === undefined
                ? undefined
                : extraMetadata.generatedKind === "stored",
            isPrimaryKey: Number(r.IS_PRIMARY_KEY) === 1,
            ...(Number(r.IS_PRIMARY_KEY) === 1 &&
            mysqlTypeName(r.COLUMN_TYPE) === "timestamp"
              ? { mysqlTimestampPrimaryKey: true }
              : {}),
            primaryKeyOrdinal:
              r.PRIMARY_KEY_ORDINAL == null
                ? undefined
                : Number(r.PRIMARY_KEY_ORDINAL),
            isForeignKey: Number(r.IS_FOREIGN_KEY) === 1,
          };
        }),
      );
    }
    return result;
  }
  async query(
    sql: string,
    params?: unknown[],
    operationContext?: MysqlQueryExecutionOptions,
  ): Promise<QueryResult> {
    const start = Date.now();
    const hardCap = queryCollectionLimit(operationContext?.hardCap);
    if (params && params.length > 0) {
      refuseExecutableMysqlComment(sql, () => [sql]);
      return this.withTrackedQueryConnection(
        (connection) =>
          this.executeQueryStatements(
            connection,
            [sql],
            params,
            hardCap,
            operationContext,
            start,
          ),
        operationContext,
      );
    }
    let split: ReturnType<typeof splitMySQLQueryScript>;
    try {
      split = splitMySQLQueryScript(sql);
    } catch (error) {
      throw markQueryNotSent(error);
    }
    refuseExecutableMysqlComment(
      sql,
      Array.isArray(split) ? () => split : split,
    );
    if (Array.isArray(split) && split.length === 0) {
      return emptyMysqlQueryResult(hardCap);
    }
    return this.withTrackedQueryConnection(async (connection) => {
      let statements: string[];
      let backslashes: MysqlBackslashes;
      if (Array.isArray(split)) {
        statements = split;
      } else {
        try {
          const modes = await this.readSessionSqlModes(connection);
          if (!modes) {
            throw new Error(
              "Cannot determine the session SQL mode needed to split a script containing backslashes; script was not submitted.",
            );
          }
          backslashes = modes.includes("NO_BACKSLASH_ESCAPES")
            ? "literal"
            : "escape";
          statements = split(backslashes === "escape");
        } catch (error) {
          throw markQueryNotSent(error);
        }
        if (statements.length === 0) return emptyMysqlQueryResult(hardCap);
      }
      return this.executeQueryStatements(
        connection,
        statements,
        undefined,
        hardCap,
        operationContext,
        start,
        backslashes,
      );
    }, operationContext);
  }

  private executeQueryStatements(
    connection: PoolConnection,
    statements: string[],
    params: unknown[] | undefined,
    hardCap: number | undefined,
    operationContext: MysqlQueryExecutionOptions | undefined,
    start: number,
    backslashes?: MysqlBackslashes,
  ): Promise<QueryResult> {
    if (hardCap !== undefined) {
      try {
        createMysqlStreamingQuery(
          connection.connection as unknown as NativeMysqlConnection,
          { sql: "", rowsAsArray: true },
        );
      } catch (error) {
        throw markQueryNotSent(error);
      }
      const candidate =
        operationContext?.allowShortRead &&
        !operationContext.ownSession &&
        !operationContext[GENERATED_TABLE_READ] &&
        statements.length === 1 &&
        !params?.length &&
        !/\P{ASCII}/u.test(statements[0])
          ? statements[0]
          : undefined;
      return this.withReadOnlyTransaction(
        connection,
        operationContext,
        async () => {
          await this.assertUnambiguousQueryTimestampWrites(
            connection,
            statements,
            params,
          );
          const sample = candidate && sampleMysqlRange(candidate, hardCap + 1);
          const result = await this.executeBoundedScript(
            connection,
            sample ? [sample] : statements,
            params,
            hardCap,
            start,
            operationContext?.ownSession === true,
            backslashes,
            !!candidate && !sample,
          );
          return sample ? sampledResult(result) : result;
        },
      );
    }
    if (params && params.length > 0) {
      return this.withReadOnlyTransaction(
        connection,
        operationContext,
        async () => {
          await this.assertUnambiguousQueryTimestampWrites(
            connection,
            statements,
            params,
          );
          const [rawRows, fields] = await this.queryArrayRows(connection, {
            sql: statements[0],
            values: params as QueryOptions["values"],
          });
          return this._parseQueryResponse(
            rawRows,
            fields,
            Date.now() - start,
            operationContext?.retainedResultColumns,
          );
        },
      );
    }
    if (statements.length === 1) {
      return this.withReadOnlyTransaction(
        connection,
        operationContext,
        async () => {
          const [rawRows, fields] = await this.queryArrayRows(connection, {
            sql: statements[0],
          });
          return this._parseQueryResponse(
            rawRows,
            fields,
            Date.now() - start,
            operationContext?.retainedResultColumns,
          );
        },
      );
    }
    throw new Error(
      "[RapiDB] A MySQL script of several statements requires a query hardCap.",
    );
  }

  private async readSessionSqlModes(
    conn: PoolConnection,
  ): Promise<string[] | undefined> {
    const [modes] = await conn.query<RowDataPacket[]>(
      this.createQueryOptions("SELECT @@SESSION.sql_mode AS __rapidb_sql_mode"),
    );
    const mode: unknown = modes[0]?.__rapidb_sql_mode;
    return modes.length === 1 && typeof mode === "string"
      ? mode.split(",").map((part) => part.trim().toUpperCase())
      : undefined;
  }

  private diagnosticDeadline(): number {
    return (
      Date.now() +
      Math.min(MYSQL_DIAGNOSTIC_BUDGET_MS, this.getDbOperationTimeoutMs())
    );
  }

  private diagnosticRows(
    connection: PoolConnection,
    deadline: number,
    sql: string,
    values?: unknown[],
  ): Promise<unknown[]> {
    const operation = [...this.activeQueryOperations].find(
      (entry) => entry.connection === connection,
    );
    if (operation?.cancelled) {
      return Promise.reject(new Error("SQL query cancelled."));
    }
    const remaining = Math.ceil(deadline - Date.now());
    if (remaining <= 0) {
      return Promise.reject(
        new DriverTimeoutError(
          "dbOperation",
          "query",
          MYSQL_DIAGNOSTIC_BUDGET_MS,
        ),
      );
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    return new Promise<unknown[]>((resolve, reject) => {
      if (operation) operation.reject = reject;
      timer = setTimeout(
        () =>
          reject(
            new DriverTimeoutError(
              "dbOperation",
              "query",
              MYSQL_DIAGNOSTIC_BUDGET_MS,
            ),
          ),
        remaining,
      );
      connection
        .query({
          ...this.createQueryOptions(sql, values as QueryOptions["values"]),
          timeout: remaining,
          rowsAsArray: true,
        })
        .then(([rows]) => resolve(Array.isArray(rows) ? rows : []), reject);
    })
      .catch((error: unknown) => {
        if (
          !isMysqlServerQueryError(error) &&
          this.activeQueryConnections.delete(connection)
        ) {
          this.interruptAndDestroyConnection(connection);
        }
        throw error;
      })
      .finally(() => {
        clearTimeout(timer);
        if (operation) operation.reject = undefined;
      });
  }

  private async mysqlStatementFailsToParse(
    connection: PoolConnection,
    sql: string,
  ): Promise<boolean> {
    const deadline = this.diagnosticDeadline();
    const read = (text: string) =>
      this.diagnosticRows(connection, deadline, text);
    if (!sql.trim()) return false;
    try {
      await read(
        `SET @rapidb_parse_check = CONVERT(0x${Buffer.from(sql, "utf8").toString("hex")} USING utf8mb4)`,
      );
    } catch {
      return false;
    }
    try {
      await read("PREPARE rapidb_parse_check FROM @rapidb_parse_check");
    } catch (error) {
      return MYSQL_PARSE_ERRNOS.has(Reflect.get(Object(error), "errno"));
    }
    await read("DEALLOCATE PREPARE rapidb_parse_check").catch(() => undefined);
    return false;
  }

  private async readStatementWarnings(
    connection: PoolConnection,
    count: number,
  ): Promise<
    | { warnings: { level: string; code: number }[]; complete: boolean }
    | undefined
  > {
    const deadline = this.diagnosticDeadline();
    try {
      const rows = await this.diagnosticRows(
        connection,
        deadline,
        "SHOW WARNINGS",
      );
      const warnings = rows.map((row) => {
        const [level, code]: unknown[] = Array.isArray(row) ? row : [];
        return { level: String(level), code: Number(code) };
      });
      return { warnings, complete: warnings.length >= count };
    } catch {
      return undefined;
    }
  }

  private async conditionalDdlChanged(
    connection: PoolConnection,
    sql: string,
    backslashes: MysqlBackslashes,
    rows: number,
    count: number,
    notesOn: () => Promise<boolean | undefined>,
  ): Promise<"yes" | "no" | "possible" | undefined> {
    const expected = mysqlConditionalDdlNotes(sql, backslashes);
    if (expected === undefined) return undefined;
    if (rows > 0) return "yes";
    if (count === 0) {
      const ownNotes = mysqlStatementVariables(sql, backslashes)?.has(
        "sql_notes",
      );
      return ownNotes === false && (await notesOn()) === true
        ? "yes"
        : "possible";
    }
    const read = await this.readStatementWarnings(connection, count);
    if (!read?.complete) return "possible";
    return read.warnings.length === expected.count &&
      read.warnings.every(
        ({ level, code }) =>
          level.toLowerCase() === "note" && expected.codes.has(code),
      )
      ? "no"
      : "yes";
  }

  private async rollbackKeptChanges(
    connection: PoolConnection,
    count: number,
  ): Promise<"yes" | "no" | "unknown"> {
    const read = await this.readStatementWarnings(connection, count);
    if (!read) return "unknown";
    if (read.warnings.some(({ code }) => code === 1196)) return "yes";
    return read.complete ? "no" : "unknown";
  }

  private async readAccountGrants(
    read: (sql: string) => Promise<unknown[]>,
    mariaDb: boolean,
  ): Promise<unknown[]> {
    let roles: string[] | undefined = [];
    try {
      const [row] = await read("SELECT CURRENT_ROLE()");
      roles = parseMysqlCurrentRoles(
        Array.isArray(row) ? row[0] : undefined,
        mariaDb,
      );
    } catch (error) {
      if (!isMysqlServerQueryError(error)) throw error;
    }
    if (!mariaDb) {
      if (roles && roles.length > 0) {
        try {
          return await read(
            `SHOW GRANTS FOR CURRENT_USER() USING ${roles.join(", ")}`,
          );
        } catch (error) {
          if (!isMysqlServerQueryError(error)) throw error;
        }
      }
      return read("SHOW GRANTS FOR CURRENT_USER()");
    }
    const rows: unknown[] = [...(await read("SHOW GRANTS FOR CURRENT_USER()"))];
    const pending = [...(roles ?? [])];
    const seen = new Set<string>();
    while (pending.length > 0 && seen.size < 16) {
      const role = pending.shift() as string;
      if (seen.has(role)) continue;
      seen.add(role);
      const roleRows = await read(`SHOW GRANTS FOR ${role}`);
      rows.push(...roleRows);
      pending.push(...mariaDbGrantedRoles(roleRows));
    }
    return rows;
  }

  private async mayHoldNonTransactionalTables(
    connection: PoolConnection,
    script: string[],
    checked: string[],
    databasesOfChecked?: (string | null | undefined)[],
  ): Promise<boolean | { unseenTriggers: string[] }> {
    if (databasesOfChecked?.includes(undefined)) return true;
    const deadline = this.diagnosticDeadline();
    const read = (sql: string, values?: unknown[]) =>
      this.diagnosticRows(connection, deadline, sql, values);
    try {
      const [session] = await read("SELECT @@SESSION.sql_mode, DATABASE()");
      const [mode, database]: unknown[] = Array.isArray(session) ? session : [];
      if (typeof mode !== "string") return true;
      const backslashes = mode
        .split(",")
        .some((part) => part.trim().toUpperCase() === "NO_BACKSLASH_ESCAPES")
        ? "literal"
        : "escape";
      if (!mysqlReferencedNames(script, backslashes)) return true;
      const referenced = mysqlReferencedNames(checked, backslashes);
      if (!referenced) return true;
      const searched = new Set(referenced.databases);
      if (typeof database === "string") searched.add(database.toLowerCase());
      for (const name of databasesOfChecked ?? []) {
        if (typeof name === "string") searched.add(name);
      }
      const databases = [...searched];
      const names = [...referenced.names];
      if (databases.length === 0 || names.length === 0) return false;
      const rows = await read(MYSQL_NON_TRANSACTIONAL_OBJECT_SQL, [
        databases,
        names,
        databases,
        names,
      ]);
      if (rows.length > MYSQL_MAX_CHECKED_NAMES) return true;
      const tables: { database: string; table: string }[] = [];
      for (const row of rows) {
        const [schema, table, risky]: unknown[] = Array.isArray(row) ? row : [];
        if (Number(risky) !== 0) return true;
        if (typeof schema !== "string" || typeof table !== "string") {
          return true;
        }
        tables.push({ database: schema, table });
      }
      if (tables.length === 0) return false;
      const grants = await this.readAccountGrants(
        (sql) => read(sql),
        isMariaDbConnection(connection.connection),
      );
      const unseen = tables
        .filter(
          ({ database, table }) =>
            !mysqlGrantsShowTriggerAccess(grants, database, table),
        )
        .map(({ database, table }) =>
          this.qualifiedTableName(database, "", table),
        );
      return unseen.length > 0 ? { unseenTriggers: unseen } : false;
    } catch {
      return true;
    }
  }

  private async executeBoundedScript(
    connection: PoolConnection,
    statements: string[],
    params: unknown[] | undefined,
    limit: number,
    start: number,
    reportWriteProgress: boolean,
    resolvedBackslashes?: MysqlBackslashes,
    checkScan = false,
  ): Promise<QueryResult> {
    const capturedResultSets: MysqlCapturedResultSet[] = [];
    let retainedRowCount = 0;
    let retainedColumnCount = 0;
    let seenResultSetCount = 0;
    let resultSetsTruncated = false;
    let affectedRows = 0;
    let committedRows = 0;
    let committedWork = false;
    let committedUnclear = false;
    let failedNoEffect: string | undefined;
    let failedEffectUnknown: string | undefined;
    let failingDdlCommit: "yes" | "unknown" | undefined;
    let rollbackKept: "yes" | "unknown" | undefined;
    type TransactionWork = { work: boolean; rows: number; unclear: boolean };
    let transaction: TransactionWork = { work: false, rows: 0, unclear: false };
    let savepoints: (TransactionWork & { name: string })[] = [];
    let savepointSeen = false;
    const endTransaction = () => {
      transaction = { work: false, rows: 0, unclear: false };
      savepoints = [];
      savepointSeen = false;
    };
    let completedStatements = 0;
    let confirmedRollbackIndex: number | undefined;
    let countedDml = false;
    let mayHaveCommitted = false;
    let wasInTransaction = false;
    const temporaryTables = new Set<string>();
    const operation = [...this.activeQueryOperations].find(
      (entry) => entry.connection === connection,
    );
    if (operation && reportWriteProgress) operation.earlierWork = "none";
    let backslashes = resolvedBackslashes;
    if (
      backslashes === undefined &&
      reportWriteProgress &&
      statements.some((sql) => sql.includes("\\")) &&
      !statements.some(
        (sql) =>
          mayChangeSessionSqlMode(sql, true) ||
          mayChangeSessionSqlMode(sql, false),
      )
    ) {
      try {
        const [row] = await this.diagnosticRows(
          connection,
          this.diagnosticDeadline(),
          "SELECT @@SESSION.sql_mode",
        );
        const mode: unknown = Array.isArray(row) ? row[0] : undefined;
        if (typeof mode === "string") {
          backslashes = mode
            .split(",")
            .some(
              (part) => part.trim().toUpperCase() === "NO_BACKSLASH_ESCAPES",
            )
            ? "literal"
            : "escape";
        }
      } catch {
        backslashes = undefined;
      }
    }
    const headOf = (sql: string): string | undefined =>
      mysqlTokens(sql, backslashes)?.[0]?.text.toUpperCase();
    let currentDatabase: string | null | undefined;
    const statementDatabases: (string | null | undefined)[] = [];
    const tracksDatabase =
      reportWriteProgress && statements.some((sql) => headOf(sql) === "USE");
    if (tracksDatabase) {
      try {
        const [row] = await this.diagnosticRows(
          connection,
          this.diagnosticDeadline(),
          "SELECT DATABASE()",
        );
        const name: unknown = Array.isArray(row) ? row[0] : undefined;
        currentDatabase =
          typeof name === "string"
            ? name.toLowerCase()
            : name === null
              ? null
              : undefined;
      } catch {
        currentDatabase = undefined;
      }
    }
    let notesOn: Promise<boolean | undefined> | undefined;
    const readNotesOn = () => {
      notesOn ??= this.diagnosticRows(
        connection,
        this.diagnosticDeadline(),
        "SELECT @@SESSION.sql_notes",
      ).then(
        ([row]) => (Array.isArray(row) ? Number(row[0]) === 1 : undefined),
        () => undefined,
      );
      return notesOn;
    };

    const createResult = (error?: unknown): QueryResult => {
      const interrupted =
        error !== undefined &&
        reportWriteProgress &&
        committedWork &&
        !isServerReportedQueryError(error);
      const resultSets: QueryResultSet[] = capturedResultSets.map(
        (captured, index) => {
          const parsed = this._parseQueryResult(
            captured.rows,
            captured.fields,
            0,
          );
          return {
            id: `result-${index + 1}`,
            columns: parsed.columns,
            columnMeta: parsed.columnMeta,
            rows: parsed.rows,
            rowCount: captured.rowCount,
            truncated: captured.truncated,
            ...(captured.partial ? { partial: true } : {}),
          };
        },
      );
      const firstResultSet = resultSets[0];
      const result: QueryResult = {
        columns: firstResultSet?.columns ?? [],
        columnMeta: firstResultSet?.columnMeta ?? [],
        rows: firstResultSet?.rows ?? [],
        rowCount:
          resultSets.length > 0
            ? resultSets.reduce(
                (total, resultSet) => total + resultSet.rowCount,
                0,
              )
            : error !== undefined && committedWork
              ? committedRows
              : affectedRows,
        executionTimeMs: Date.now() - start,
        ...(resultSets.length > 0 ? { resultSets } : {}),
        ...(resultSets.some((resultSet) => resultSet.truncated)
          ? { truncated: true }
          : { truncated: false }),
        ...((resultSets.length === 0 || reportWriteProgress) &&
        (affectedRows > 0 || countedDml)
          ? { affectedRows }
          : {}),
        ...(resultSetsTruncated ? { resultSetsTruncated: true } : {}),
        ...(error !== undefined
          ? {
              error: normalizeUnknownError(error, this.config).message,
              ...(isServerReportedQueryError(error)
                ? { serverReportedError: true }
                : {}),
              failedStatement: {
                number: completedStatements + 1,
                of: statements.length,
              },
              ...(interrupted
                ? interruptedAfterCommitFields(
                    interruptedAfterCommitReport({
                      engine: "MySQL/MariaDB",
                      unit: "statement",
                      completed: completedStatements,
                      total: statements.length,
                      committed: `Statements before it committed work (in autocommit mode, or by ending a transaction), and that work stays.${committedUnclear ? " Some of what they did may also have been committed: RapiDB could not follow all of it." : ""}`,
                      ...(rollbackKept === "yes"
                        ? { remark: MYSQL_ROLLBACK_KEPT_CHANGES.trim() }
                        : {}),
                    }),
                    {
                      number: completedStatements + 1,
                      of: statements.length,
                    },
                  )
                : committedWork
                  ? {
                      ...(committedUnclear
                        ? { affectedRows: undefined, affectedRowsUnknown: true }
                        : { affectedRows: committedRows }),
                      writeReport: {
                        status: "partial" as const,
                        summary: `MySQL/MariaDB stopped after ${completedStatements} of ${statements.length} statements completed. Earlier work was committed.${
                          failingDdlCommit === "yes"
                            ? ` MySQL committed the open transaction before it ran statement ${completedStatements + 1}, a statement that commits implicitly, so that transaction's work stays.`
                            : failingDdlCommit === "unknown"
                              ? ` Statement ${completedStatements + 1}, a statement that commits implicitly, may have committed the open transaction before its error.`
                              : ""
                        }${rollbackKept === "yes" ? MYSQL_ROLLBACK_KEPT_CHANGES : ""}`,
                        counts: { completedStatements },
                      },
                    }
                  : committedUnclear
                    ? {
                        affectedRows: undefined,
                        affectedRowsUnknown: true,
                        writeReport: {
                          status: "unknown" as const,
                          summary: `MySQL/MariaDB stopped after ${completedStatements} of ${statements.length} statements completed. ${
                            failingDdlCommit === "unknown"
                              ? `MySQL commits an open transaction before it runs statement ${completedStatements + 1} (DDL, account management and some other statements commit implicitly), and its error does not show whether it came before or after that commit, so the transaction's work may have been committed.`
                              : "Earlier statements may have committed changes RapiDB could not follow: a statement whose changes it cannot see (such as CALL or EXECUTE), an UPDATE or upsert that matched rows without changing them (its triggers ran all the same), or a commit after a ROLLBACK to a savepoint it could not follow."
                          }${rollbackKept === "unknown" ? " MySQL raised warnings RapiDB could not read on a ROLLBACK in the script, which may have left changes to non-transactional tables (such as MyISAM) in place." : ""}`,
                          counts: { completedStatements },
                        },
                      }
                    : reportWriteProgress && failedEffectUnknown !== undefined
                      ? {
                          affectedRows: undefined,
                          affectedRowsUnknown: true,
                          writeReport: {
                            status: "unknown" as const,
                            summary: `MySQL/MariaDB stopped after ${completedStatements} of ${statements.length} statements completed. Nothing before statement ${completedStatements + 1} committed. ${failedEffectUnknown}`,
                            counts: { completedStatements },
                          },
                        }
                      : reportWriteProgress && isServerReportedQueryError(error)
                        ? {
                            affectedRows: undefined,
                            writeReport: {
                              status: "failed" as const,
                              summary: `MySQL/MariaDB stopped after ${completedStatements} of ${statements.length} statements completed. Nothing before statement ${completedStatements + 1} committed, and a transaction it left open is rolled back with the session. ${
                                failedNoEffect !== undefined
                                  ? `Nothing took effect: ${failedNoEffect}`
                                  : "The failing statement itself may have kept changes of its own (in a non-transactional table, or work a procedure committed)."
                              }`,
                              counts: { completedStatements },
                            },
                          }
                        : {}),
            }
          : {}),
      };
      return interrupted ? markInterruptedAfterCommit(result) : result;
    };

    for (const sql of statements) {
      if (operation?.cancelled) {
        const cancelled = new Error("SQL query cancelled.");
        if (reportWriteProgress && committedWork)
          return createResult(cancelled);
        throw cancelled;
      }
      if (tracksDatabase) statementDatabases.push(currentDatabase);
      let activeResultSet: MysqlCapturedResultSet | undefined;
      let finalStatus: number | undefined;
      let statementRows = 0;
      let statementWarnings = 0;
      let finalWarningStatus: number | undefined;
      let statementChanged = "no" as "yes" | "possible" | "no";
      const verb = mysqlRowWriteVerb(sql, backslashes);
      const rowsKind =
        verb === "INSERT" &&
        (
          mysqlLeadingWords(sql, backslashes, Number.POSITIVE_INFINITY) ?? []
        ).includes("DUPLICATE")
          ? "upsert"
          : verb === "UPDATE" || verb === undefined
            ? "update"
            : "other";
      try {
        await new Promise<void>((resolve, reject) => {
          const native =
            connection.connection as unknown as NativeMysqlConnection;
          const command = createMysqlStreamingQuery(native, {
            sql,
            values: params as QueryOptions["values"],
            rowsAsArray: true,
          });
          let settled = false;
          let killedScan = false;
          let paused = false;
          const timeoutMs = this.getDbOperationTimeoutMs();
          const timer = setTimeout(
            () =>
              fail(new DriverTimeoutError("dbOperation", "query", timeoutMs)),
            timeoutMs,
          );
          const session = native as unknown as {
            on?(event: "error", listener: (error: Error) => void): unknown;
            off?(event: "error", listener: (error: Error) => void): unknown;
          };
          const cleanup = () => {
            clearTimeout(timer);
            command.off("fields", onFields);
            command.off("result", onResult);
            command.off("end", onEnd);
            command.off("error", fail);
            command.on("error", () => undefined);
            session.off?.("error", fail);
            if (operation) operation.reject = undefined;
          };
          const fail = (error: Error) => {
            if (settled) return;
            // mysql2 emits error then end. Only our acknowledged KILL's
            // interruption is success, never cancellation or another error.
            if (
              killedScan &&
              activeResultSet &&
              !operation?.cancelled &&
              isMysqlServerQueryError(error) &&
              Reflect.get(error, "errno") === 1317 &&
              Reflect.get(error, "sqlState") === "70100"
            ) {
              activeResultSet.rowCount = activeResultSet.rows.length;
              onEnd();
              return;
            }
            settled = true;
            cleanup();
            if (isMysqlServerQueryError(error)) {
              if (activeResultSet && !activeResultSet.completed) {
                const resultIndex = Reflect.get(command, "_resultIndex");
                if (
                  typeof resultIndex === "number" &&
                  resultIndex > activeResultSet.protocolResultIndex
                ) {
                  activeResultSet.completed = true;
                } else {
                  activeResultSet.partial = true;
                }
              }
            } else {
              this.activeQueryConnections.delete(connection);
              if (Reflect.get(error, "fatal") === true && !paused)
                connection.destroy();
              else this.interruptAndDestroyConnection(connection, paused);
            }
            reject(error);
          };
          if (operation) operation.reject = fail;
          const onFields = (nextFields: FieldPacket[] | undefined) => {
            if (settled) return;
            if (activeResultSet) activeResultSet.completed = true;
            activeResultSet = undefined;
            discardMysqlResultHistory(command, nextFields);
            if (!nextFields?.length) return;
            seenResultSetCount++;
            if (
              seenResultSetCount > MYSQL_MAX_RETAINED_RESULT_SETS ||
              retainedColumnCount + nextFields.length >
                MYSQL_MAX_RETAINED_RESULT_COLUMNS
            ) {
              resultSetsTruncated = true;
              return;
            }
            activeResultSet = {
              fields: nextFields,
              rows: [],
              rowCount: 0,
              truncated: false,
              protocolResultIndex:
                typeof Reflect.get(command, "_resultIndex") === "number"
                  ? Reflect.get(command, "_resultIndex")
                  : 0,
              completed: false,
            };
            capturedResultSets.push(activeResultSet);
            retainedColumnCount += nextFields.length;
          };
          const checkOverflow = (fields: FieldPacket[]) => {
            if (
              !checkScan ||
              seenResultSetCount !== 1 ||
              !this.autocommitSessions.has(native)
            )
              return;
            const target = this.killTargets.get(native);
            const killOptions = this.killQueryConnectionOptions;
            if (
              !killOptions ||
              !target ||
              target.threadId !== connection.threadId ||
              !Number.isSafeInteger(target.threadId) ||
              target.threadId <= 0
            )
              return;
            const probe = mysqlScanProbe(
              sql,
              this.config.database,
              fields,
              () =>
                !settled &&
                !operation?.cancelled &&
                this.activeQueryConnections.has(connection),
            );
            if (!probe) return;
            paused = true;
            native.pause();
            // Resume to drain the packets in flight to EOF or ERR before the
            // usual ROLLBACK/DO 0. A declined check resumes the full read; a
            // KILL without an answer never resumes (see stopSampledScan).
            void this.stopSampledScan(target, probe, killOptions).then(
              (outcome) => {
                if (settled) return;
                if (outcome === "unknown") {
                  fail(new Error(MYSQL_SAMPLE_STOP_UNCONFIRMED));
                  return;
                }
                killedScan = outcome === "killed";
                paused = false;
                native.resume();
              },
            );
          };
          const onResult = (row: unknown[] | ResultSetHeader) => {
            if (settled) return;
            if (Array.isArray(row)) {
              if (!activeResultSet) return;
              activeResultSet.rowCount++;
              if (retainedRowCount < limit) {
                activeResultSet.rows.push(row);
                retainedRowCount++;
              } else if (!activeResultSet.truncated) {
                activeResultSet.truncated = true;
                checkOverflow(activeResultSet.fields);
              }
            } else {
              affectedRows += row.affectedRows ?? 0;
              statementRows += row.affectedRows ?? 0;
              statementWarnings += Number(row.warningStatus) || 0;
              finalWarningStatus = row.warningStatus;
              const changed = mysqlHeaderChanges(row, rowsKind);
              if (changed === "yes" || statementChanged === "no") {
                statementChanged = changed;
              }
              finalStatus = row.serverStatus;
            }
          };
          const onEnd = () => {
            if (settled) return;
            settled = true;
            if (activeResultSet) activeResultSet.completed = true;
            cleanup();
            resolve();
          };
          command.on("fields", onFields);
          command.on("result", onResult);
          command.on("error", fail);
          command.on("end", onEnd);
          session.on?.("error", fail);
          try {
            const submit = native.query as unknown as (command: Query) => Query;
            submit.call(native, command);
          } catch (error) {
            fail(error instanceof Error ? error : new Error(String(error)));
          }
        });
      } catch (error) {
        if (
          reportWriteProgress &&
          wasInTransaction &&
          (transaction.work || transaction.unclear) &&
          isMysqlServerQueryError(error)
        ) {
          const committed = mysqlFailedStatementCommitted(
            sql,
            Reflect.get(Object(error), "errno"),
            backslashes,
          );
          if (committed === "yes") {
            if (transaction.work) failingDdlCommit = "yes";
            committedWork ||= transaction.work;
            committedUnclear ||= transaction.unclear;
            committedRows += transaction.rows;
            endTransaction();
          } else if (committed === "unknown") {
            failingDdlCommit = "unknown";
            committedUnclear = true;
          }
        }
        if (
          reportWriteProgress &&
          !committedWork &&
          !committedUnclear &&
          isServerReportedQueryError(error)
        ) {
          const errno = Reflect.get(Object(error), "errno");
          const changes = mysqlStatementChanges(sql, backslashes);
          const dml = changes === "rows";
          if (mayHaveCommitted) {
            failedNoEffect = undefined;
          } else if (MYSQL_REFUSED_BEFORE_RUNNING_ERRNOS.has(errno)) {
            failedNoEffect = MYSQL_REFUSED_BEFORE_RUNNING;
          } else if (dml) {
            failedNoEffect = MYSQL_ROLLED_BACK_DML;
          } else if (
            /^(CREATE|ALTER|DROP|RENAME|TRUNCATE)$/.test(headOf(sql) ?? "") &&
            !isMariaDbConnection(connection.connection)
          ) {
            failedNoEffect = MYSQL_ATOMIC_DDL;
          }
          if (
            changes === "unknown" &&
            (!MYSQL_PARSE_ERRNOS.has(errno) ||
              !(await this.mysqlStatementFailsToParse(connection, sql)))
          ) {
            failedEffectUnknown = MYSQL_PROCEDURE_EFFECT_UNKNOWN(
              completedStatements + 1,
            );
          } else if (
            (dml &&
              !MYSQL_REFUSED_BEFORE_RUNNING_ERRNOS.has(errno) &&
              !MYSQL_PARSE_ERRNOS.has(errno)) ||
            transaction.work ||
            transaction.unclear
          ) {
            const held =
              transaction.unclear ||
              (await this.mayHoldNonTransactionalTables(
                connection,
                statements.slice(0, completedStatements + 1),
                transaction.work
                  ? statements.slice(0, completedStatements + 1)
                  : [sql],
                tracksDatabase
                  ? transaction.work
                    ? statementDatabases
                    : statementDatabases.slice(-1)
                  : undefined,
              ));
            if (held === true) {
              failedEffectUnknown = MYSQL_NON_TRANSACTIONAL_EFFECT_UNKNOWN(
                completedStatements + 1,
              );
            } else if (held !== false) {
              failedEffectUnknown = MYSQL_UNSEEN_TRIGGERS_EFFECT_UNKNOWN(
                completedStatements + 1,
                held.unseenTriggers,
              );
            }
          }
          if (failedEffectUnknown !== undefined) failedNoEffect = undefined;
        }
        if (
          reportWriteProgress &&
          committedWork &&
          !isServerReportedQueryError(error)
        ) {
          return createResult(error);
        }
        if (
          isMysqlServerQueryError(error) &&
          (committedWork ||
            committedUnclear ||
            failedEffectUnknown !== undefined ||
            capturedResultSets.length > 0 ||
            resultSetsTruncated ||
            (!reportWriteProgress && statements.length > 1))
        ) {
          return reportWriteProgress
            ? withReportedQueryError(createResult(error), error)
            : mysqlEditorScriptFailure(
                createResult(error),
                error,
                operation,
                statements,
                completedStatements,
                backslashes,
                confirmedRollbackIndex,
              );
        }
        if (failedNoEffect !== undefined) {
          markQueryNoEffect(error, failedNoEffect);
        }
        throw error;
      }
      completedStatements++;
      if (
        !reportWriteProgress &&
        mysqlConfirmedScriptRollback(
          sql,
          backslashes,
          finalStatus,
          finalWarningStatus,
        )
      ) {
        confirmedRollbackIndex = completedStatements - 1;
      }
      const statementHead = headOf(sql);
      if (tracksDatabase && statementHead === "USE") {
        const target = mysqlReferencedNames(
          [sql],
          backslashes ?? "escape",
        )?.databases;
        currentDatabase = target?.size === 1 ? [...target][0] : undefined;
      }
      if (
        finalStatus !== undefined &&
        mysqlRowWrite(sql, backslashes) === true
      ) {
        countedDml = true;
      }
      if (reportWriteProgress) {
        const head = statementHead ?? "";
        const changes = mysqlStatementChanges(sql, backslashes);
        if (head === "SET" || changes === "unknown") notesOn = undefined;
        const temporaryOnly = mysqlTemporaryOnlyWrite(
          sql,
          backslashes,
          temporaryTables,
        );
        const ddlChanged =
          changes === "yes" && finalStatus !== undefined
            ? await this.conditionalDdlChanged(
                connection,
                sql,
                backslashes,
                statementRows,
                statementWarnings,
                readNotesOn,
              )
            : undefined;
        const nowInTransaction: boolean | undefined =
          finalStatus !== undefined
            ? (finalStatus & 0x0001) !== 0
            : wasInTransaction && MYSQL_ROW_HEADS.test(head)
              ? true
              : MYSQL_ROW_COMMIT_HEADS.test(head) &&
                  mysqlOtherImplicitCommit(
                    mysqlLeadingWords(sql, backslashes) ?? [],
                  )
                ? false
                : undefined;
        if (
          head !== "ROLLBACK" &&
          !temporaryOnly &&
          (ddlChanged !== "no" || wasInTransaction)
        ) {
          mayHaveCommitted ||=
            nowInTransaction === undefined
              ? !/^(SET|USE)$/.test(head) && !MYSQL_ROW_HEADS.test(head)
              : (!nowInTransaction &&
                  (wasInTransaction ||
                    !MYSQL_NON_COMMITTING_HEADS.test(head))) ||
                (/^(START|BEGIN)$/.test(head) && wasInTransaction);
        }
        if (nowInTransaction !== undefined) {
          const savepoint = /^(SAVEPOINT|RELEASE|ROLLBACK)$/.test(head)
            ? mysqlSavepointOf(sql, backslashes)
            : undefined;
          let index = savepoints.length - 1;
          while (index >= 0 && savepoints[index].name !== savepoint) index--;
          if (head === "ROLLBACK") {
            if (statementWarnings > 0) {
              const kept = await this.rollbackKeptChanges(
                connection,
                statementWarnings,
              );
              if (kept !== "no") {
                if (rollbackKept !== "yes") rollbackKept = kept;
                committedWork ||= kept === "yes";
                committedUnclear = true;
                mayHaveCommitted = true;
              }
            }
            if (savepoint === null || !savepointSeen) {
              endTransaction();
            } else if (index >= 0) {
              const { name: _, ...before } = savepoints[index];
              transaction = before;
              savepoints.length = index + 1;
            } else {
              transaction = {
                work: false,
                rows: 0,
                unclear: transaction.unclear || transaction.work,
              };
            }
          } else {
            const opaque = changes === "unknown" && head !== "REPAIR";
            if (opaque && wasInTransaction) {
              const possible = (work: TransactionWork): TransactionWork => ({
                work: false,
                rows: work.rows,
                unclear: work.unclear || work.work,
              });
              if (nowInTransaction) {
                transaction = possible(transaction);
                savepoints = savepoints.map((entry) => ({
                  ...possible(entry),
                  name: entry.name,
                }));
              } else {
                committedUnclear ||= transaction.work || transaction.unclear;
                endTransaction();
              }
            }
            if (
              !opaque &&
              wasInTransaction &&
              (!nowInTransaction || /^(START|BEGIN|COMMIT)$/.test(head))
            ) {
              committedWork ||= transaction.work;
              committedUnclear ||= transaction.unclear;
              committedRows += transaction.rows;
              endTransaction();
            }
            const writes =
              !temporaryOnly &&
              (changes === "yes"
                ? ddlChanged === undefined || ddlChanged === "yes"
                : changes === "rows"
                  ? statementChanged === "yes"
                  : changes !== "no" && statementRows > 0);
            const unclear =
              !temporaryOnly &&
              (changes === "unknown" ||
                ddlChanged === "possible" ||
                (changes === "rows" && statementChanged === "possible"));
            if ((writes || unclear) && nowInTransaction) {
              transaction.work ||= writes;
              transaction.unclear ||= unclear;
              transaction.rows += statementRows;
            } else if (writes || unclear) {
              committedWork ||= writes;
              committedUnclear ||= unclear;
              committedRows += statementRows;
            }
            if (head === "SAVEPOINT") {
              savepointSeen = true;
              if (index >= 0) savepoints.splice(index, 1);
              if (typeof savepoint === "string")
                savepoints.push({ ...transaction, name: savepoint });
            } else if (head === "RELEASE" && index >= 0) {
              savepoints.length = index;
            }
          }
        }
        if (
          nowInTransaction === undefined &&
          (changes !== "no" ||
            (wasInTransaction && (transaction.work || transaction.unclear)))
        ) {
          committedUnclear = true;
        }
        wasInTransaction = nowInTransaction ?? true;
      }
      if (operation && reportWriteProgress) {
        operation.earlierWork = committedWork
          ? "some"
          : mayHaveCommitted || committedUnclear
            ? "possible"
            : "none";
      }
    }
    return createResult();
  }

  private async withReadOnlyTransaction<T>(
    connection: PoolConnection,
    operationContext: { readOnly?: boolean } | undefined,
    operation: () => Promise<T>,
  ): Promise<T> {
    if (!operationContext?.readOnly) {
      return operation();
    }
    await connection.query("START TRANSACTION READ ONLY");
    let result: T | undefined;
    let operationError: unknown;
    let operationFailed = false;
    try {
      result = await operation();
    } catch (error) {
      // A discarded connection answers nothing more (a paused one never does),
      // and the server rolls its transaction back.
      if (!this.activeQueryConnections.has(connection)) throw error;
      operationFailed = true;
      operationError = error;
    }
    try {
      await connection.query("ROLLBACK");
    } catch (rollbackError) {
      this.activeQueryConnections.delete(connection);
      connection.destroy();
      const rollbackMessage = normalizeUnknownError(
        rollbackError,
        this.config,
      ).message;
      const cleanupDiagnostic = `Read-only transaction rollback failed: ${rollbackMessage}; the connection was discarded.`;
      if (operationFailed) {
        const operationMessage = normalizeUnknownError(
          operationError,
          this.config,
        ).message;
        throw new AggregateError(
          [operationError, rollbackError],
          `${operationMessage}; ${cleanupDiagnostic}`,
        );
      }
      if (isQueryResult(result)) {
        return {
          ...result,
          error: result.error
            ? `${result.error}; ${cleanupDiagnostic}`
            : `Query returned results, but ${cleanupDiagnostic}`,
        } as T;
      }
      throw new AggregateError([rollbackError], cleanupDiagnostic);
    }
    if (operationFailed) throw operationError;
    return result as T;
  }

  private async withTrackedQueryConnection<T>(
    operation: (connection: PoolConnection) => Promise<T>,
    operationContext?: MysqlQueryExecutionOptions,
  ): Promise<T> {
    const queryOperation: MysqlQueryOperation = {
      cancelled: false,
      requestToken: operationContext?.requestToken,
    };
    this.activeQueryOperations.add(queryOperation);
    let connection: PoolConnection | undefined;
    let slotAcquired = false;
    let reusable = false;
    let interrupted = false;
    let rollbackLeftChanges = false;
    let batchRolledBack = false;
    const signal = operationContext?.signal;
    const onAbort = () => this.cancelQueryOperation(queryOperation);
    signal?.addEventListener("abort", onAbort, { once: true });
    try {
      if (signal?.aborted) onAbort();
      await this.waitForQueryConnectionSlot(queryOperation);
      this.activeQueryConnectionSlots += 1;
      slotAcquired = true;
      const generatedRead =
        operationContext?.[GENERATED_TABLE_READ] === true &&
        !operationContext.ownSession;
      const stop = new AbortController();
      queryOperation.reject = () =>
        stop.abort(new Error("SQL query cancelled before execution."));
      try {
        connection = await this.checkout(
          this.requirePool(),
          stop.signal,
          (native) => generatedRead || !this.tableReadSessions.delete(native),
        );
      } catch (error) {
        throw markQueryNotSent(error);
      } finally {
        queryOperation.reject = undefined;
      }
      queryOperation.connection = connection;
      if (queryOperation.cancelled) {
        connection.destroy();
        throw markQueryNotSent(
          new Error("SQL query cancelled before execution."),
        );
      }
      this.activeQueryConnections.add(connection);
      const result = await operation(connection);
      if (queryOperation.cancelled && !isInterruptedAfterCommit(result))
        throw new Error("SQL query cancelled.");
      if (!this.activeQueryConnections.has(connection)) return result;
      if (
        generatedRead &&
        this.autocommitSessions.has(connection.connection) &&
        isQueryResult(result) &&
        result.error === undefined
      ) {
        reusable = true;
        this.tableReadSessions.add(connection.connection);
        return result;
      }
      const activeConnection = connection;
      const cleanupQuery = (sql: string): Promise<ResultSetHeader> => {
        let timer: ReturnType<typeof setTimeout>;
        return new Promise<ResultSetHeader>((resolve, reject) => {
          const timeoutMs = this.getDbOperationTimeoutMs();
          timer = setTimeout(
            () =>
              reject(new DriverTimeoutError("dbOperation", "query", timeoutMs)),
            timeoutMs,
          );
          queryOperation.reject = reject;
          activeConnection
            .query<ResultSetHeader>(this.createQueryOptions(sql))
            .then(([header]) => resolve(header), reject);
        }).finally(() => {
          clearTimeout(timer);
          queryOperation.reject = undefined;
        });
      };
      try {
        const status = await cleanupQuery("DO 0");
        if (
          !status ||
          Array.isArray(status) ||
          !Number.isInteger(status.serverStatus) ||
          status.serverStatus < 0 ||
          status.serverStatus > 0xffff
        ) {
          throw new Error(
            "Cannot verify MySQL transaction state; connection was discarded.",
          );
        }
        if ((status.serverStatus & 1) !== 0) {
          const rolledBack = await cleanupQuery("ROLLBACK");
          const message =
            "Unfinished MySQL transaction was rolled back. Execute BEGIN and COMMIT/ROLLBACK in the same script. Earlier commits and changes to nontransactional tables (such as MyISAM) are not undone.";
          const warnings = Number(
            (rolledBack as { warningStatus?: unknown } | undefined)
              ?.warningStatus ?? Number.NaN,
          );
          if (
            queryOperation.earlierWork !== undefined &&
            isQueryResult(result) &&
            !result.error &&
            warnings === 0
          ) {
            throw new OpenTransactionRolledBackError(message, {
              earlierWork: queryOperation.earlierWork,
            });
          }
          rollbackLeftChanges = warnings !== 0;
          batchRolledBack =
            warnings === 0 &&
            queryOperation.earlierWork === "none" &&
            isQueryResult(result) &&
            result.writeReport === undefined &&
            result.serverReportedError === true;
          throw new Error(message);
        }
      } catch (cleanupError) {
        if (
          queryOperation.cancelled ||
          !isQueryResult(result) ||
          !result.error
        ) {
          throw cleanupError;
        }
        return withReportedQueryError(
          {
            ...result,
            ...(batchRolledBack ? { batchRolledBack: true } : {}),
            error: `${result.error}; Query cleanup: ${
              normalizeUnknownError(cleanupError, this.config).message
            }`,
            ...(rollbackLeftChanges && result.writeReport?.status === "failed"
              ? {
                  writeReport: {
                    ...result.writeReport,
                    status: "unknown" as const,
                    summary: `${result.writeReport.summary} MySQL warned that the rollback of the open transaction did not undo every change (non-transactional tables, such as MyISAM, keep theirs).`,
                  },
                }
              : {}),
          },
          reportedQueryErrorOf(result),
        ) as T;
      }
      if (queryOperation.cancelled) throw new Error("SQL query cancelled.");
      return result;
    } catch (error) {
      interrupted =
        queryOperation.cancelled ||
        error instanceof DriverTimeoutError ||
        Reflect.get(Object(error), "code") === "PROTOCOL_SEQUENCE_TIMEOUT";
      throw error;
    } finally {
      signal?.removeEventListener("abort", onAbort);
      this.activeQueryOperations.delete(queryOperation);
      if (connection && this.activeQueryConnections.delete(connection)) {
        if (interrupted) this.interruptAndDestroyConnection(connection);
        else if (reusable) connection.release();
        else connection.destroy();
      }
      if (slotAcquired) {
        this.activeQueryConnectionSlots -= 1;
      }
    }
  }

  private async waitForQueryConnectionSlot(
    operation: MysqlQueryOperation,
  ): Promise<void> {
    while (
      this.activeQueryConnectionSlots >= MYSQL_POOL_CONNECTION_LIMIT ||
      this.activeTransactionConnections.size >= MYSQL_POOL_CONNECTION_LIMIT
    ) {
      if (operation.cancelled) {
        throw markQueryNotSent(
          new Error("SQL query cancelled before execution."),
        );
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 25));
    }
    if (operation.cancelled) {
      throw markQueryNotSent(
        new Error("SQL query cancelled before execution."),
      );
    }
  }
  clearTableReadCache(): void {
    this.tableIndexCache.clear();
  }

  private async getCachedTableIndexes(
    request: DriverTablePageRequest,
    signal: AbortSignal,
  ): Promise<import("./types").IndexMeta[]> {
    const key = JSON.stringify([request.database, request.table]);
    const cached = this.tableIndexCache.get(key);
    if (cached) return cached;
    try {
      const indexes = await runWithMetadataCancellation(
        signal,
        request.deadline ?? Number.POSITIVE_INFINITY,
        () => this.getIndexes(request.database, request.schema, request.table),
      );
      this.tableIndexCache.set(key, indexes);
      return indexes;
    } catch (error) {
      signal.throwIfAborted();
      logger.warn(
        `MySQL index lookup for table ordering failed: ${normalizeUnknownError(error, this.config).message}`,
      );
      return [];
    }
  }

  async readTablePage(
    request: DriverTablePageRequest,
  ): Promise<DriverTablePageResult> {
    const controller = new AbortController();
    const onAbort = () => controller.abort(request.signal?.reason);
    request.signal?.addEventListener("abort", onAbort, { once: true });
    if (request.signal?.aborted) onAbort();
    const remainingMs =
      request.deadline === undefined
        ? Number.POSITIVE_INFINITY
        : Math.max(0, request.deadline - Date.now());
    const timer = Number.isFinite(remainingMs)
      ? setTimeout(
          () =>
            controller.abort(
              new DriverTimeoutError(
                "dbOperation",
                "readTablePage",
                remainingMs,
              ),
            ),
          remainingMs,
        )
      : undefined;
    try {
      return await this.readTablePageWithSignal(request, controller.signal);
    } catch (error) {
      if (controller.signal.aborted) throw controller.signal.reason;
      throw error;
    } finally {
      clearTimeout(timer);
      request.signal?.removeEventListener("abort", onAbort);
    }
  }

  /**
   * The request may bring columns described earlier. Every page also returns
   * the fingerprint of the table it was read from, so a page that another
   * program's DDL made wrong is noticed without another round trip.
   */
  private async readTablePageWithSignal(
    request: DriverTablePageRequest,
    signal: AbortSignal,
  ): Promise<DriverTablePageResult> {
    let first: MysqlTablePageRead | undefined;
    let failure: unknown;
    try {
      first = await this.readTablePageOnce(request, signal);
      if (first.page && !first.changed) return first.page;
    } catch (error) {
      // Perhaps a column is gone; anything else fails again as it did.
      if (!request.filterColumns || !isMysqlServerQueryError(error))
        throw error;
      failure = error;
    }
    this.tableIndexCache.delete(
      JSON.stringify([request.database, request.table]),
    );
    const columns = await runWithMetadataCancellation(
      signal,
      request.deadline ?? Number.POSITIVE_INFINITY,
      () =>
        this.describeColumns(request.database, request.schema, request.table),
    );
    const fingerprint = mysqlTableFingerprint(columns);
    if (
      failure &&
      columns.length > 0 &&
      fingerprint === mysqlTableFingerprint(request.filterColumns)
    )
      throw failure;
    const second = await this.readTablePageOnce(
      { ...request, filterColumns: columns },
      signal,
      true,
    );
    // A server that computes the two differently gives the same pair twice.
    if (
      !second.page ||
      (second.changed &&
        (second.changed.expected !== first?.changed?.expected ||
          second.changed.actual !== first.changed.actual))
    )
      throw new Error(
        "The columns of this table changed while the page was read. Refresh the table and retry.",
      );
    return second.page;
  }

  private async readTableFingerprint(
    request: DriverTablePageRequest,
    columns: readonly ColumnTypeMeta[],
    signal: AbortSignal,
  ): Promise<unknown> {
    const result = await this.query(
      `SELECT ${MYSQL_TABLE_FINGERPRINT_SQL} AS fingerprint`,
      [request.database, request.table],
      {
        ...generatedTableReadOptions(columns),
        signal,
        ...(request.readOnly ? { readOnly: true } : {}),
      },
    );
    return result.rows[0]?.__col_0;
  }

  private async readTablePageOnce(
    request: DriverTablePageRequest,
    signal: AbortSignal,
    repeated = false,
  ): Promise<MysqlTablePageRead> {
    const startTime = performance.now();
    signal.throwIfAborted();
    const columns =
      (request.filterColumns as ColumnTypeMeta[] | undefined) ??
      (await runWithMetadataCancellation(
        signal,
        request.deadline ?? Number.POSITIVE_INFINITY,
        () =>
          this.describeColumns(request.database, request.schema, request.table),
      ));
    if (columns.length === 0) {
      const tableName = this.qualifiedTableName(
        request.database,
        request.schema,
        request.table,
      );
      throw new Error(
        `Table ${tableName} no longer exists or has no visible columns. Refresh the database explorer and reopen the table.`,
      );
    }
    const { clause: whereClause, params: whereParams } = buildWhere(
      this,
      request.filters,
      columns,
    );
    const qualifiedTableName = this.qualifiedTableName(
      request.database,
      request.schema,
      request.table,
    );
    const identityColumns = request.omitRowIdentity
      ? []
      : columns.flatMap((column) => {
          const expression = this.buildTablePrimaryKeyExpr(column);
          return expression ? [{ column, expression }] : [];
        });
    const deleteSnapshot = request.observeSqlDelete
      ? buildSqlDeleteSnapshot("mysql", this, columns)
      : undefined;
    const selectExpressions = [
      ...columns.map((column) => {
        const quoted = this.quoteIdentifier(column.name);
        return column.category === "spatial"
          ? `CASE WHEN ST_SRID(${quoted}) = 0 THEN ST_AsText(${quoted}) ELSE CONCAT('SRID=', ST_SRID(${quoted}), ';', ST_AsText(${quoted})) END`
          : quoted;
      }),
      ...identityColumns.map(({ expression }) => expression),
    ];
    const offset = (request.page - 1) * request.pageSize;
    const sortExpression = request.sort
      ? `${qualifiedTableName}.${this.quoteIdentifier(request.sort.column)}`
      : "";
    const sortValue = columns.some(
      (column) =>
        column.name === request.sort?.column && column.category === "spatial",
    )
      ? `ST_AsText(${sortExpression})`
      : sortExpression;
    let rowTieBreakers: string[] = [];
    let uniqueOrder = columns.some((column) => column.isPrimaryKey);
    if (!uniqueOrder) {
      const columnsByName = new Map(
        columns.map((column) => [column.name, column]),
      );
      const uniqueKey = (
        await this.getCachedTableIndexes(request, signal)
      ).find(
        (index) =>
          index.unique &&
          index.columns.length > 0 &&
          index.columns.every(
            (name) => columnsByName.get(name)?.nullable === false,
          ),
      );
      uniqueOrder = uniqueKey !== undefined;
      rowTieBreakers = (
        uniqueKey
          ? uniqueKey.columns
          : columns
              .filter(
                (column) =>
                  column.category !== "spatial" &&
                  column.category !== "json" &&
                  !/^(?:tiny|medium|long)?(?:text|blob)\b/i.test(
                    column.nativeType.trim(),
                  ),
              )
              .map((column) => column.name)
      )
        .filter((name) => name !== request.sort?.column)
        .map(
          (name) => `${qualifiedTableName}.${this.quoteIdentifier(name)} ASC`,
        );
    }
    const orderByClause = request.sort
      ? `ORDER BY ${[
          `${sortValue} ${request.sort.direction === "desc" ? "DESC" : "ASC"}`,
          ...columns
            .filter(
              (column) =>
                column.isPrimaryKey && column.name !== request.sort?.column,
            )
            .sort(
              (left, right) =>
                (left.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER) -
                (right.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER),
            )
            .map(
              (column) =>
                `${qualifiedTableName}.${this.quoteIdentifier(column.name)} ASC`,
            ),
          ...rowTieBreakers,
        ].join(", ")}`
      : this.buildOrderByDefault(columns, qualifiedTableName) ||
        (rowTieBreakers.length > 0
          ? `ORDER BY ${rowTieBreakers.join(", ")}`
          : "");

    const expected = mysqlTableFingerprint(columns);
    const fingerprintColumns =
      expected === undefined ? [] : [MYSQL_TABLE_FINGERPRINT_SQL];
    const fingerprintParams =
      expected === undefined ? [] : [request.database, request.table];
    const differs = (value: unknown) =>
      expected !== undefined && typeof value === "string" && value !== expected
        ? { expected, actual: value }
        : undefined;

    let totalCount = 0;
    let countFailed = false;
    let countError: string | undefined;
    let countChecked = false;
    let countChange: MysqlTableChange | undefined;
    if (!request.skipCount) {
      try {
        const countResult = await this.query(
          `SELECT ${["COUNT(*) AS cnt", ...fingerprintColumns].join(", ")} FROM ${qualifiedTableName} ${whereClause}`,
          [...fingerprintParams, ...whereParams],
          {
            ...generatedTableReadOptions(columns),
            signal,
            ...(request.readOnly ? { readOnly: true } : {}),
          },
        );
        if (countResult.error !== undefined) countError = countResult.error;
        const countRow = countResult.rows[0] as
          | Record<string, unknown>
          | undefined;
        totalCount = Number(
          countRow?.__col_0 ??
            countRow?.cnt ??
            countRow?.CNT ??
            countRow?.count ??
            0,
        );
        countChecked = typeof countRow?.__col_1 === "string";
        countChange = differs(countRow?.__col_1);
      } catch {
        countFailed = true;
      }
      if (countError !== undefined) throw new Error(countError);
      // The page would be read again anyway.
      if (countChange && !repeated) return { changed: countChange };
    }

    signal.throwIfAborted();
    const fetchPageSize = countFailed ? request.pageSize + 1 : request.pageSize;
    const pagination = this.buildPagination(
      offset,
      fetchPageSize,
      whereParams.length + 1,
    );
    const read = (extra: readonly string[] = []) =>
      this.query(
        `SELECT ${[...selectExpressions, ...extra, ...fingerprintColumns]
          .map(
            (expression, index) =>
              `${expression} AS ${this.quoteIdentifier(`__rapidb_col_${index}`)}`,
          )
          .join(
            ", ",
          )} FROM ${qualifiedTableName} ${whereClause} ${orderByClause} ${pagination.sql}`,
        [...fingerprintParams, ...whereParams, ...pagination.params],
        {
          signal,
          ...(request.readOnly ? { readOnly: true } : {}),
          retainedResultColumns:
            selectExpressions.length + extra.length + fingerprintColumns.length,
          ...generatedTableReadOptions(columns),
        },
      );
    const dataResult = await read(deleteSnapshot?.expressions).catch(
      (error: unknown) => {
        if (!deleteSnapshot) throw error;
        signal.throwIfAborted();
        return read();
      },
    );
    if (dataResult.error !== undefined) throw new Error(dataResult.error);
    if (dataResult.resultSetsTruncated) {
      throw new Error(
        "[RapiDB] The MySQL table page result was dropped by the result size limit.",
      );
    }

    // A filter built for a column's old type can match nothing: an empty page
    // has no row to tell, so ask for the fingerprint alone.
    const changed =
      dataResult.rows.length > 0
        ? differs(dataResult.rows[0][`__col_${dataResult.columns.length - 1}`])
        : expected === undefined || countChecked
          ? countChange
          : differs(await this.readTableFingerprint(request, columns, signal));

    const fetchedRows = dataResult.rows.map((row) =>
      Object.fromEntries(
        columns.map((column, index) => [
          column.name,
          this.formatOutputValue(row[`__col_${index}`], column),
        ]),
      ),
    );

    const hasMoreRows = countFailed && fetchedRows.length > request.pageSize;
    const rows = hasMoreRows
      ? fetchedRows.slice(0, request.pageSize)
      : fetchedRows;
    if (countFailed) {
      totalCount = offset + rows.length + (hasMoreRows ? 1 : 0);
    }

    const page: DriverTablePageResult = {
      columns,
      rows,
      ...(deleteSnapshot
        ? {
            sqlDeleteObservations: readSqlDeleteObservations(
              deleteSnapshot,
              dataResult.rows.slice(0, rows.length),
              selectExpressions.length,
            ),
          }
        : {}),
      ...(identityColumns.length > 0
        ? {
            mysqlTimestampRowIdentities: dataResult.rows
              .slice(0, rows.length)
              .map((row) =>
                Object.fromEntries(
                  identityColumns.map(({ column }, index) => {
                    const key = {
                      $rapidbMySqlTimestampKey:
                        row[`__col_${columns.length + index}`],
                    };
                    return [
                      column.name,
                      isMySQLTimestampPrimaryKeyValue(key) ? key : null,
                    ];
                  }),
                ),
              ),
          }
        : {}),
      totalCount,
      ...(countFailed ? { totalCountIsLowerBound: true } : {}),
      uniqueOrder,
      executionTimeMs: Math.round(performance.now() - startTime),
    };
    return { page, ...(changed ? { changed } : {}) };
  }
  private _parseQueryResult(
    rawRows: MysqlResultPayload,
    fields: FieldPacket[],
    executionTimeMs: number,
  ): QueryResult {
    if (isMysqlSelectRows(rawRows)) {
      const columns = fields.map((field) => field.name);
      const columnMeta = fields.map(mysqlQueryColumnMeta);
      const boolCols = new Set<number>();
      const floatCols = new Set<number>();
      const geometryCols = new Set<number>();
      const bitIntCols = new Map<number, number>();
      fields.forEach((field, i) => {
        const fieldType = field.type ?? field.columnType;
        const fieldLength = field.length ?? field.columnLength ?? 0;
        if (fieldType === 1 && fieldLength === 1) {
          boolCols.add(i);
        } else if (fieldType === 16) {
          bitIntCols.set(i, fieldLength);
        } else if (fieldType === 255) {
          geometryCols.add(i);
        }
        if (fieldType === 4) {
          floatCols.add(i);
        }
      });
      const rows = rawRows.map((row) =>
        Object.fromEntries(
          row.map((val, i) => {
            let v = val;
            if (boolCols.has(i) && typeof v === "boolean") {
              v = v ? 1 : 0;
            }
            if (bitIntCols.has(i) && v !== null && v !== undefined) {
              if (Buffer.isBuffer(v)) {
                v = decodeMysqlBitBuffer(v, bitIntCols.get(i) ?? 0);
              }
            }
            if (geometryCols.has(i) && Buffer.isBuffer(v)) {
              const decoded = normalizeMysqlQuerySpatialValue(v);
              if (decoded !== null) {
                v = decoded;
              }
            }
            if (geometryCols.has(i) && !Buffer.isBuffer(v)) {
              const decoded = normalizeMysqlQuerySpatialValue(v);
              if (decoded !== null) {
                v = decoded;
              }
            }
            if (floatCols.has(i) && typeof v === "number") {
              v = Number.isFinite(v) ? v : null;
            }
            return [`__col_${i}`, v];
          }),
        ),
      );
      return {
        columns,
        columnMeta,
        rows,
        rowCount: rows.length,
        executionTimeMs,
      };
    }
    const affectedRows = rawRows.affectedRows;
    return {
      columns: [],
      rows: [],
      rowCount: affectedRows ?? 0,
      executionTimeMs,
      affectedRows,
    };
  }

  private _parseQueryResponse(
    rawRows: MysqlQueryRows,
    fields: MysqlQueryFields,
    executionTimeMs: number,
    retainedResultColumns = 0,
  ): QueryResult {
    const columnLimit = Math.max(
      MYSQL_MAX_RETAINED_RESULT_COLUMNS,
      retainedResultColumns,
    );
    const resultGroups = splitMysqlQueryResults(rawRows, fields);
    if (
      resultGroups.length === 1 &&
      (resultGroups[0].fields?.length ?? 0) <= columnLimit
    ) {
      const result = resultGroups[0];
      return this._parseQueryResult(
        result.rows,
        result.fields ?? [],
        executionTimeMs,
      );
    }

    const resultSets: QueryResultSet[] = [];
    let retainedColumnCount = 0;
    let totalAffected = 0;
    let resultSetsTruncated = false;
    for (const group of resultGroups) {
      if (isMysqlResultSetHeader(group.rows)) {
        totalAffected += group.rows.affectedRows ?? 0;
        continue;
      }
      if (
        resultSets.length >= MYSQL_MAX_RETAINED_RESULT_SETS ||
        retainedColumnCount + (group.fields?.length ?? 0) > columnLimit
      ) {
        resultSetsTruncated = true;
        continue;
      }
      const parsed = this._parseQueryResult(group.rows, group.fields ?? [], 0);
      if (parsed.columns.length === 0) {
        totalAffected += parsed.affectedRows ?? parsed.rowCount ?? 0;
      } else {
        resultSets.push({
          id: `result-${resultSets.length + 1}`,
          columns: parsed.columns,
          columnMeta: parsed.columnMeta,
          rows: parsed.rows,
          rowCount: parsed.rowCount,
          truncated: false,
        });
        retainedColumnCount += parsed.columns.length;
      }
    }

    const firstResultSet = resultSets[0];
    return {
      columns: firstResultSet?.columns ?? [],
      columnMeta: firstResultSet?.columnMeta ?? [],
      rows: firstResultSet?.rows ?? [],
      rowCount:
        resultSets.length > 0
          ? resultSets.reduce(
              (total, resultSet) => total + resultSet.rowCount,
              0,
            )
          : totalAffected,
      executionTimeMs,
      ...(resultSets.length > 0 ? { resultSets } : {}),
      ...(resultSetsTruncated ? { resultSetsTruncated: true } : {}),
      ...(resultSets.length === 0 && totalAffected > 0
        ? { affectedRows: totalAffected }
        : {}),
    };
  }
  private async queryIndexStatistics(
    database: string,
    table: string,
  ): Promise<
    (RowDataPacket & {
      INDEX_NAME: string;
      COLUMN_NAME: string | null;
      NON_UNIQUE: number | string;
      SUB_PART?: number | string | null;
      INDEX_TYPE?: string | null;
      COLLATION?: string | null;
      EXPRESSION?: string | null;
    })[]
  > {
    const select = (withExpression: boolean) =>
      this.queryObjectRows<
        RowDataPacket & {
          INDEX_NAME: string;
          COLUMN_NAME: string | null;
          NON_UNIQUE: number | string;
        }
      >(
        `SELECT INDEX_NAME, COLUMN_NAME, NON_UNIQUE, SUB_PART, INDEX_TYPE, COLLATION${withExpression ? ", EXPRESSION" : ""}
         FROM information_schema.STATISTICS
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
         ORDER BY INDEX_NAME, SEQ_IN_INDEX`,
        [database, table],
      );
    if (this.statisticsExpressionSupported === false) return select(false);
    try {
      const rows = await select(true);
      this.statisticsExpressionSupported = true;
      return rows;
    } catch (error) {
      const mysqlError = error as { code?: unknown; errno?: unknown };
      if (
        this.statisticsExpressionSupported ||
        (mysqlError?.code !== "ER_BAD_FIELD_ERROR" &&
          mysqlError?.errno !== 1054)
      ) {
        throw error;
      }
      this.statisticsExpressionSupported = false;
      return select(false);
    }
  }
  async getErdRelations(
    database: string,
    _schema: string,
    tables: readonly string[],
  ) {
    // REFERENCED_TABLE_NAME is populated only for FKs. Avoid a quadratic
    // TABLE_CONSTRAINTS join and preserve the catalog's FK traversal order.
    // COLUMN_NAME is NULL for a functional key part.
    const filter = `TABLE_SCHEMA=? AND TABLE_NAME IN (${tables.map(() => "?").join(",")})`;
    const binds = [database, ...tables];
    return groupErdRelations(
      await this.queryObjectRows<RowDataPacket & ErdRelationRow>(
        `SELECT TABLE_NAME AS tbl,'T' AS kind,NULL AS key_name,NULL AS col,
              NULL AS ref_schema,NULL AS ref_table,NULL AS ref_col
       FROM information_schema.TABLES WHERE ${filter}
       UNION ALL
       SELECT TABLE_NAME,'I',INDEX_NAME,COLUMN_NAME,NULL,NULL,NULL
       FROM information_schema.STATISTICS WHERE ${filter} AND NON_UNIQUE=0
       UNION ALL
       SELECT TABLE_NAME,'F',CONSTRAINT_NAME,COLUMN_NAME,REFERENCED_TABLE_SCHEMA,REFERENCED_TABLE_NAME,REFERENCED_COLUMN_NAME
       FROM information_schema.KEY_COLUMN_USAGE WHERE ${filter} AND REFERENCED_TABLE_NAME IS NOT NULL`,
        [...binds, ...binds, ...binds],
      ),
    );
  }
  async getIndexes(
    database: string,
    _schema: string,
    table: string,
  ): Promise<import("./types").IndexMeta[]> {
    const rows = await this.queryIndexStatistics(database, table);
    const map = new Map<string, import("./types").IndexMeta>();
    for (const r of rows) {
      const name = r.INDEX_NAME as string;
      if (!map.has(name)) {
        map.set(name, {
          name,
          columns: [],
          unique: Number(r.NON_UNIQUE) === 0,
          primary: name === "PRIMARY",
        });
      }
      const column = r.COLUMN_NAME ?? r.EXPRESSION?.trim();
      const index = map.get(name);
      if (index && column) {
        index.columns.push(column);
      }
    }
    return [...map.values()];
  }
  override async getIndexDDL(
    database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    const rows = (await this.queryIndexStatistics(database, table)).filter(
      (row) => row.INDEX_NAME === indexName,
    );
    const [first] = rows;
    if (!first) {
      throw new Error(`Index "${indexName}" not found`);
    }
    const indexType = String(first.INDEX_TYPE ?? "").toUpperCase();
    const fullTextOrSpatial =
      indexType === "FULLTEXT" || indexType === "SPATIAL";
    const keyParts = rows.map((row) => {
      const expression = row.EXPRESSION?.trim();
      const subPart =
        row.SUB_PART == null || fullTextOrSpatial ? 0 : Number(row.SUB_PART);
      const keyPart = row.COLUMN_NAME
        ? `${this.quoteIdentifier(row.COLUMN_NAME)}${subPart > 0 ? `(${subPart})` : ""}`
        : expression
          ? `(${expression})`
          : undefined;
      if (!keyPart) {
        throw new Error(`Index "${indexName}" has an unsupported key part`);
      }
      return row.COLLATION === "D" ? `${keyPart} DESC` : keyPart;
    });
    const qualifiedTableName = this.qualifiedTableName(database, schema, table);
    if (indexName === "PRIMARY") {
      return `ALTER TABLE ${qualifiedTableName} ADD PRIMARY KEY (${keyParts.join(", ")});`;
    }
    const kind = fullTextOrSpatial
      ? `${indexType} `
      : Number(first.NON_UNIQUE) === 0
        ? "UNIQUE "
        : "";
    const using = indexType === "HASH" ? " USING HASH" : "";
    return `CREATE ${kind}INDEX ${this.quoteIdentifier(indexName)}${using} ON ${qualifiedTableName} (${keyParts.join(", ")});`;
  }
  override async getConstraintDDL(
    database: string,
    schema: string,
    table: string,
    constraintName: string,
    constraintKind?: import("./types").TableConstraintMeta["kind"],
  ): Promise<string> {
    const constraint = (
      await this.getConstraints(database, schema, table)
    ).find(
      (entry) =>
        entry.name === constraintName &&
        (!constraintKind || entry.kind === constraintKind),
    );
    if (constraint?.kind === "primary_key" || constraint?.kind === "unique") {
      return this.getIndexDDL(database, schema, table, constraint.name);
    }
    return super.getConstraintDDL(
      database,
      schema,
      table,
      constraintName,
      constraintKind,
    );
  }
  async getForeignKeys(
    database: string,
    _schema: string,
    table: string,
  ): Promise<import("./types").ForeignKeyMeta[]> {
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        CONSTRAINT_NAME: string;
        COLUMN_NAME: string;
        REFERENCED_TABLE_SCHEMA: string;
        REFERENCED_TABLE_NAME: string;
        REFERENCED_COLUMN_NAME: string;
      }
    >(
      `SELECT kcu.CONSTRAINT_NAME, kcu.COLUMN_NAME,
              kcu.REFERENCED_TABLE_SCHEMA, kcu.REFERENCED_TABLE_NAME, kcu.REFERENCED_COLUMN_NAME
       FROM information_schema.KEY_COLUMN_USAGE kcu
       JOIN information_schema.TABLE_CONSTRAINTS tc
         ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
         AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
         AND tc.TABLE_NAME = kcu.TABLE_NAME
       WHERE kcu.TABLE_SCHEMA = ? AND kcu.TABLE_NAME = ?
         AND tc.CONSTRAINT_TYPE = 'FOREIGN KEY'
         AND kcu.REFERENCED_TABLE_NAME IS NOT NULL`,
      [database, table],
    );
    return rows.map((r) => ({
      constraintName: r.CONSTRAINT_NAME,
      column: r.COLUMN_NAME,
      referencedSchema: r.REFERENCED_TABLE_SCHEMA,
      referencedTable: r.REFERENCED_TABLE_NAME,
      referencedColumn: r.REFERENCED_COLUMN_NAME,
    }));
  }
  async getConstraints(
    database: string,
    _schema: string,
    table: string,
  ): Promise<import("./types").TableConstraintMeta[]> {
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        CONSTRAINT_NAME: string;
        CONSTRAINT_TYPE: string;
        COLUMN_NAME: string | null;
        REFERENCED_TABLE_SCHEMA: string | null;
        REFERENCED_TABLE_NAME: string | null;
        REFERENCED_COLUMN_NAME: string | null;
      }
    >(
      `SELECT tc.CONSTRAINT_NAME,
              tc.CONSTRAINT_TYPE,
              kcu.COLUMN_NAME,
              kcu.REFERENCED_TABLE_SCHEMA,
              kcu.REFERENCED_TABLE_NAME,
              kcu.REFERENCED_COLUMN_NAME
       FROM information_schema.TABLE_CONSTRAINTS tc
       LEFT JOIN information_schema.KEY_COLUMN_USAGE kcu
         ON kcu.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA
        AND kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA
        AND kcu.TABLE_NAME = tc.TABLE_NAME
        AND kcu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
        AND tc.CONSTRAINT_TYPE <> 'CHECK'
        AND (kcu.REFERENCED_TABLE_NAME IS NOT NULL) = (tc.CONSTRAINT_TYPE = 'FOREIGN KEY')
       WHERE tc.TABLE_SCHEMA = ?
         AND tc.TABLE_NAME = ?
         AND tc.CONSTRAINT_TYPE IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY', 'CHECK')
       ORDER BY tc.CONSTRAINT_NAME, tc.CONSTRAINT_TYPE, kcu.ORDINAL_POSITION`,
      [database, table],
    );
    const checkClauses = new Map<string, string>();
    if (rows.some((row) => row.CONSTRAINT_TYPE === "CHECK")) {
      try {
        const checkRows = (
          await this.queryObjectRows<
            RowDataPacket & {
              CONSTRAINT_NAME: string;
              CHECK_CLAUSE: string | null;
              TABLE_NAME?: string | null;
            }
          >(
            `SELECT cc.*
             FROM information_schema.CHECK_CONSTRAINTS cc
             WHERE cc.CONSTRAINT_SCHEMA = ?
               AND cc.CONSTRAINT_NAME IN (
                 SELECT tc.CONSTRAINT_NAME
                 FROM information_schema.TABLE_CONSTRAINTS tc
                 WHERE tc.TABLE_SCHEMA = ?
                   AND tc.TABLE_NAME = ?
                   AND tc.CONSTRAINT_TYPE = 'CHECK'
               )`,
            [database, database, table],
          )
        ).filter((row) => row.TABLE_NAME == null || row.TABLE_NAME === table);
        for (const row of checkRows) {
          if (
            typeof row.CHECK_CLAUSE === "string" &&
            checkRows.filter(
              (other) => other.CONSTRAINT_NAME === row.CONSTRAINT_NAME,
            ).length === 1
          ) {
            checkClauses.set(row.CONSTRAINT_NAME, row.CHECK_CLAUSE);
          }
        }
      } catch (error) {
        if (!isUnavailableCheckMetadataError(error)) throw error;
      }
    }
    const map = new Map<string, import("./types").TableConstraintMeta>();
    for (const row of rows) {
      const name = row.CONSTRAINT_NAME;
      const key = `${row.CONSTRAINT_TYPE}\0${name}`;
      const existing = map.get(key);
      if (existing) {
        if (row.COLUMN_NAME) {
          existing.columns.push(row.COLUMN_NAME);
        }
        if (row.REFERENCED_COLUMN_NAME) {
          existing.referencedColumns = [
            ...(existing.referencedColumns ?? []),
            row.REFERENCED_COLUMN_NAME,
          ];
        }
        continue;
      }

      map.set(key, {
        name,
        kind:
          row.CONSTRAINT_TYPE === "PRIMARY KEY"
            ? "primary_key"
            : row.CONSTRAINT_TYPE === "UNIQUE"
              ? "unique"
              : row.CONSTRAINT_TYPE === "FOREIGN KEY"
                ? "foreign_key"
                : "check",
        columns: row.COLUMN_NAME ? [row.COLUMN_NAME] : [],
        referencedSchema: row.REFERENCED_TABLE_SCHEMA ?? undefined,
        referencedTable: row.REFERENCED_TABLE_NAME ?? undefined,
        referencedColumns: row.REFERENCED_COLUMN_NAME
          ? [row.REFERENCED_COLUMN_NAME]
          : undefined,
        checkExpression:
          row.CONSTRAINT_TYPE === "CHECK" ? checkClauses.get(name) : undefined,
        source: "catalog",
      });
    }
    return [...map.values()];
  }
  async getTriggers(
    database: string,
    _schema: string,
    table: string,
  ): Promise<import("./types").TriggerMeta[] | null> {
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        TRIGGER_NAME: string;
        ACTION_TIMING: string;
        EVENT_MANIPULATION: string;
        ACTION_STATEMENT: string | null;
      }
    >(
      `SELECT TRIGGER_NAME, ACTION_TIMING, EVENT_MANIPULATION, ACTION_STATEMENT
       FROM information_schema.TRIGGERS
       WHERE EVENT_OBJECT_SCHEMA = ?
         AND EVENT_OBJECT_TABLE = ?
       ORDER BY TRIGGER_NAME`,
      [database, table],
    );
    return rows.map((row) => ({
      name: row.TRIGGER_NAME,
      timing:
        row.ACTION_TIMING === "BEFORE"
          ? "before"
          : row.ACTION_TIMING === "AFTER"
            ? "after"
            : "unknown",
      events: [
        row.EVENT_MANIPULATION === "INSERT"
          ? "insert"
          : row.EVENT_MANIPULATION === "UPDATE"
            ? "update"
            : row.EVENT_MANIPULATION === "DELETE"
              ? "delete"
              : "unknown",
      ],
      orientation: "row",
      enabled: true,
      definition: row.ACTION_STATEMENT ?? undefined,
    }));
  }
  override async getTriggerDDL(
    database: string,
    _schema: string,
    table: string,
    triggerName: string,
  ): Promise<string> {
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        TRIGGER_NAME: string;
        ACTION_TIMING: string;
        EVENT_MANIPULATION: string;
        ACTION_ORIENTATION: string;
        ACTION_STATEMENT: string | null;
      }
    >(
      `SELECT TRIGGER_NAME, ACTION_TIMING, EVENT_MANIPULATION, ACTION_ORIENTATION, ACTION_STATEMENT
       FROM information_schema.TRIGGERS
       WHERE EVENT_OBJECT_SCHEMA = ?
         AND EVENT_OBJECT_TABLE = ?
         AND TRIGGER_NAME = ?
       LIMIT 1`,
      [database, table, triggerName],
    );
    const trigger = rows[0];
    if (!trigger) {
      throw new Error(`Trigger "${triggerName}" not found`);
    }

    const orientation =
      trigger.ACTION_ORIENTATION === "ROW" ? "FOR EACH ROW" : "";
    const body =
      trigger.ACTION_STATEMENT?.trim() ||
      "BEGIN\n  -- trigger body is not available\nEND";
    const ddl = [
      `CREATE TRIGGER ${this.quoteIdentifier(trigger.TRIGGER_NAME)}`,
      `${trigger.ACTION_TIMING.toUpperCase()} ${trigger.EVENT_MANIPULATION.toUpperCase()}`,
      `ON ${this.qualifiedTableName(database, "", table)}`,
      orientation,
      body,
    ]
      .filter((part) => part)
      .join("\n")
      .replace(/\n{3,}/g, "\n\n");
    return ddl.endsWith(";") ? ddl : `${ddl};`;
  }
  async getCreateTableDDL(
    database: string,
    _schema: string,
    table: string,
  ): Promise<string> {
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        "Create Table"?: string;
        "Create View"?: string;
      }
    >(
      `SHOW CREATE TABLE \`${database.replace(/`/g, "``")}\`.\`${table.replace(/`/g, "``")}\``,
    );
    const firstRow = rows[0];
    const tableDdl = firstRow?.["Create Table"];
    return tableDdl === undefined
      ? (firstRow?.["Create View"] ?? "")
      : unwrapMysqlVersionComments(tableDdl, this.lastPreviewBackslashEscapes);
  }
  async getRoutineDefinition(
    database: string,
    _schema: string,
    name: string,
    kind: "function" | "procedure",
    _routineIdentity?: string,
  ): Promise<string> {
    const type = kind === "function" ? "FUNCTION" : "PROCEDURE";
    const db = database.replace(/`/g, "``");
    const nm = name.replace(/`/g, "``");
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        "Create Function"?: string;
        "Create Procedure"?: string;
      }
    >(`SHOW CREATE ${type} \`${db}\`.\`${nm}\``);
    const row = rows[0];
    const key = type === "FUNCTION" ? "Create Function" : "Create Procedure";
    return row?.[key] ?? `-- Definition not available for ${name}`;
  }
  async getObjectDefinition(
    _database: string,
    _schema: string,
    _name: string,
    _kind: DdlOnlyDbObjectKind,
  ): Promise<string | null> {
    return null;
  }
  async runTransaction(
    operations: TransactionOperation[],
    context?: TransactionContext,
    scope?: TransactionOptions,
  ): Promise<void> {
    const guarded = scope?.lockedTableMutation;
    let pool: Pool;
    let conn: PoolConnection;
    try {
      throwIfTransactionCancelled(context);
      pool = this.requirePool();
      conn = guarded
        ? await this.checkoutFreshMutationConnection(pool, context)
        : await this.checkout(pool, context?.signal);
    } catch (error) {
      throw mutationNotSent(error);
    }
    this.activeTransactionConnections.add(conn);
    this.openReplacement(pool);
    let discardTransactionConnection = false;
    let writeAttempted = false;
    let commitAttempted = false;
    const cancel = () => {
      if (this.activeTransactionConnections.delete(conn)) {
        this.interruptAndDestroyConnection(conn);
      }
    };
    context?.signal.addEventListener("abort", cancel, { once: true });
    try {
      throwIfTransactionCancelled(context);
      if (
        operations.some(
          (op) =>
            op.captureIdentity?.mysqlKeyGuard ||
            op.captureIdentity?.mysqlInsertId?.zero,
        )
      ) {
        await conn.query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
        throwIfTransactionCancelled(context);
      }
      await conn.beginTransaction();
      throwIfTransactionCancelled(context);
      if (guarded) {
        await this.assertLockedTableMutationSupport(
          conn,
          guarded.targets,
          context,
          guarded.acceptUnverifiedTriggerVisibility,
        );
      }
      await this.assertUnambiguousTimestampWrites(conn, operations, context);
      const identities = new TransactionIdentityStore();
      const generatedZeros = new Set<number>();
      for (const [index, op] of operations.entries()) {
        throwIfTransactionCancelled(context);
        const capture = op.captureIdentity?.mysqlInsertId;
        let literalZero = false;
        if (capture?.zero) {
          const modes = await this.readSessionSqlModes(conn);
          throwIfTransactionCancelled(context);
          if (!modes)
            throw new Error(
              "INSERT verification cannot determine the transaction session SQL mode; the transaction was not committed.",
            );
          literalZero = modes.includes("NO_AUTO_VALUE_ON_ZERO");
          if (!literalZero) generatedZeros.add(index);
        }
        const guard =
          literalZero && capture?.zero
            ? { sql: capture.zero.guardSql, params: [0] }
            : op.captureIdentity?.mysqlKeyGuard;
        if (guard) {
          const [existing] = await conn.query<RowDataPacket[]>(
            this.createQueryOptions(
              guard.sql,
              guard.params as QueryOptions["values"],
            ),
          );
          throwIfTransactionCancelled(context);
          if (existing.length) {
            throw new Error(
              op.captureIdentity?.mysqlKeyGuard?.mutation === "update"
                ? "UPDATE verification cannot identify the edited row at an already existing primary key; the transaction was not committed."
                : "Duplicate primary key: a row with that key already exists. The insert was not sent; the transaction was not committed.",
            );
          }
        }
        if (!writeAttempted && guarded) {
          if (!this.activeTransactionConnections.has(conn)) {
            throw new Error("MySQL transaction was cancelled before writing.");
          }
          if (pool !== this.pool)
            throw new Error(
              "MySQL connection changed during mutation preflight.",
            );
          guarded.assertWritable();
          throwIfTransactionCancelled(context);
        }
        writeAttempted = true;
        const [rows] = await conn.query<ResultSetHeader>(
          this.createQueryOptions(op.sql, op.params as QueryOptions["values"]),
        );
        throwIfTransactionCancelled(context);
        assertTransactionAffectedRows(op, rows.affectedRows);
        let returnedKeys: Record<string, unknown>[] = [];
        if (capture) {
          const id: unknown = rows.insertId;
          const reliable =
            (typeof id === "number" &&
              Number.isSafeInteger(id) &&
              (id !== 0 || literalZero)) ||
            (typeof id === "string" &&
              /^-?\d+$/.test(id) &&
              (BigInt(id) !== 0n || literalZero));
          if (reliable) {
            const [actualKeys] = await conn.query<RowDataPacket[]>(
              this.createQueryOptions(capture.sql, [id]),
            );
            throwIfTransactionCancelled(context);
            returnedKeys = actualKeys;
          }
        }
        await identities.capture(
          index,
          op,
          returnedKeys,
          async (sql, params) => {
            const [identityRows] = await conn.query<RowDataPacket[]>(
              this.createQueryOptions(sql, params as QueryOptions["values"]),
            );
            return identityRows;
          },
        );
      }
      await verifyTransaction(
        this,
        identities.resolve(scope?.verifications)?.map((verification) => {
          const identity = verification.identity;
          if (!identity || !generatedZeros.has(identity.operationIndex))
            return verification;
          const zero =
            operations[identity.operationIndex].captureIdentity?.mysqlInsertId
              ?.zero;
          if (!zero) return verification;
          return {
            ...verification,
            values: verification.values.map((value) =>
              value.column.name === zero.columnName
                ? {
                    ...value,
                    expectedValue:
                      verification.params[
                        identity.parameterIndexes[zero.keyIndex]
                      ],
                  }
                : value,
            ),
          };
        }),
        async (verification) => {
          const [rows] = await conn.query<RowDataPacket[]>(
            this.createQueryOptions(
              verification.sql,
              verification.params as QueryOptions["values"],
            ),
          );
          return rows;
        },
        context,
      );
      throwIfTransactionCancelled(context);
      commitAttempted = true;
      await conn.commit();
    } catch (error) {
      const notWritten = !writeAttempted;
      if (notWritten) {
        if (!this.activeTransactionConnections.has(conn)) {
          throw mutationNotSent(error);
        }
        if (
          Reflect.get(Object(error), "code") === "PROTOCOL_SEQUENCE_TIMEOUT"
        ) {
          cancel();
          throw mutationNotSent(error);
        }
      }
      let rollbackResult: ResultSetHeader;
      try {
        [rollbackResult] = await conn.query<ResultSetHeader>(
          this.createQueryOptions("ROLLBACK"),
        );
      } catch (rollbackError) {
        discardTransactionConnection = true;
        const failure = new AggregateError(
          [error, rollbackError],
          notWritten
            ? `MySQL preflight failed and rollback could not be confirmed; the connection was discarded. ${mysqlErrorMessage(error)}`
            : "MySQL transaction and rollback failed; the connection was discarded.",
        );
        throw notWritten ? mutationNotSent(failure) : failure;
      }
      if (rollbackResult?.warningStatus !== 0) {
        discardTransactionConnection = true;
        const detail = mysqlErrorMessage(error);
        const failure = new AggregateError(
          [error],
          `MySQL transaction failed; a complete rollback could not be confirmed${
            typeof rollbackResult?.warningStatus === "number"
              ? ` (ROLLBACK reported ${rollbackResult.warningStatus} warning(s))`
              : " (ROLLBACK warning metadata was unavailable)"
          }. ${notWritten ? "" : "Some changes may persist; "}The connection was discarded. ${detail}`,
        );
        throw notWritten ? mutationNotSent(failure) : failure;
      }
      if (!commitAttempted && error instanceof TransactionVerificationError) {
        error.rollbackConfirmed = true;
      }
      if (
        !commitAttempted &&
        (notWritten || !mayMysqlServerHaveRolledBackTransaction(error)) &&
        !(error instanceof TransactionVerificationError)
      ) {
        throw mutationNotSent(error);
      }
      throw error;
    } finally {
      context?.signal.removeEventListener("abort", cancel);
      if (this.activeTransactionConnections.delete(conn)) {
        // A trigger can change session variables, also in a rolled back
        // edit, and MySQL has no complete session reset.
        if (writeAttempted || discardTransactionConnection) conn.destroy();
        else conn.release();
      }
    }
  }
  /**
   * The table is read again right after an edit, whose own session is dropped:
   * log in for that read while the edit runs. One attempt, nobody waits.
   */
  private openReplacement(pool: Pool): void {
    void this.checkout(pool).then(
      (connection) => connection.release(),
      () => undefined,
    );
  }
  private async checkoutFreshMutationConnection(
    pool: Pool,
    context?: TransactionContext,
  ): Promise<PoolConnection> {
    const tracked: ReadonlySet<unknown> | undefined =
      this.poolConnections.get(pool);
    const previous = new Set(tracked);
    while (true) {
      throwIfTransactionCancelled(context);
      const conn = await pool.getConnection();
      const native = Reflect.get(conn, "connection");
      if (context?.signal.aborted || pool !== this.pool) {
        conn.destroy();
        throwIfTransactionCancelled(context);
        throw new Error("MySQL connection changed during mutation checkout.");
      }
      if (tracked && !tracked.has(native)) {
        conn.destroy();
        throw new Error(
          "Cannot confirm the identity of the MySQL write session.",
        );
      }
      if (!previous.has(native)) return conn;
      conn.destroy();
    }
  }
  private async assertLockedTableMutationSupport(
    conn: PoolConnection,
    targets: readonly TableMutationTarget[],
    context?: TransactionContext,
    acceptUnverifiedTriggerVisibility?: readonly string[],
  ): Promise<void> {
    const byName = new Map<
      string,
      {
        database: string;
        table: string;
        events: Set<TableMutationTarget["event"]>;
      }
    >();
    for (const { database, table, event } of targets) {
      if (!database || !table) {
        throw new Error(
          "MySQL rollback checks require fully qualified table names.",
        );
      }
      const name = this.qualifiedTableName(database, "", table);
      const target = byName.get(name) ?? { database, table, events: new Set() };
      target.events.add(event);
      byName.set(name, target);
    }
    if (!byName.size)
      throw new Error("No MySQL mutation targets were supplied.");
    const ordered = [...byName.entries()].sort(([left], [right]) =>
      left < right ? -1 : left > right ? 1 : 0,
    );
    const read = async (
      sql: string,
      values?: QueryOptions["values"],
      rowsAsArray = false,
    ): Promise<RowDataPacket[]> => {
      throwIfTransactionCancelled(context);
      const options = this.createQueryOptions(sql, values);
      if (context && Number.isFinite(context.deadline)) {
        options.timeout = Math.min(
          options.timeout || Infinity,
          Math.max(1, Math.ceil(context.deadline - Date.now())),
        );
      }
      const [rows] = await conn.query<RowDataPacket[]>({
        ...options,
        rowsAsArray,
      });
      throwIfTransactionCancelled(context);
      if (!Array.isArray(rows))
        throw new Error("MySQL metadata was unavailable.");
      return rows;
    };
    for (const [name] of ordered) {
      await read(`SELECT CONNECTION_ID() FROM ${name} LIMIT 0`);
    }
    for (const [name, { database, table }] of ordered) {
      const [definition] = await read(`SHOW CREATE TABLE ${name}`);
      const ddl: unknown = definition?.["Create Table"];
      if (typeof ddl !== "string" || !ddl.startsWith("CREATE TABLE ")) {
        throw new Error(
          `Cannot confirm that ${name} is a permanent MySQL base table.`,
        );
      }
      const rows = await read(
        `SELECT t.ENGINE, e.TRANSACTIONS
         FROM information_schema.TABLES t
         LEFT JOIN information_schema.ENGINES e ON e.ENGINE = t.ENGINE
         WHERE t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ?
           AND CAST(t.TABLE_SCHEMA AS BINARY) = CAST(? AS BINARY)
           AND CAST(t.TABLE_NAME AS BINARY) = CAST(? AS BINARY)
           AND t.TABLE_TYPE = 'BASE TABLE'`,
        [database, table, database, table],
      );
      const row = rows.length === 1 ? rows[0] : undefined;
      const risk = mysqlEngineRollbackRisk(name, {
        ENGINE: row?.ENGINE,
        TRANSACTIONS: row?.TRANSACTIONS,
      });
      if (risk) throw new Error(risk);
    }
    const mariaDb = isMariaDbConnection(Reflect.get(conn, "connection"));
    const readGrants = () =>
      this.readAccountGrants((sql) => read(sql, undefined, true), mariaDb);
    const accepted = new Set(acceptUnverifiedTriggerVisibility ?? []);
    const assertTriggerAccess = (grants: unknown) => {
      const unverified = ordered
        .filter(
          ([, { database, table }]) =>
            !mysqlGrantsShowTriggerAccess(grants, database, table),
        )
        .map(([name]) => name);
      if (unverified.some((name) => !accepted.has(name))) {
        throw new UnverifiedTriggerVisibilityError(unverified);
      }
    };
    assertTriggerAccess(await readGrants());
    for (const [name, { database, table, events }] of ordered) {
      const rows = await read(
        `SELECT EVENT_MANIPULATION FROM information_schema.TRIGGERS
         WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ?
           AND CAST(EVENT_OBJECT_SCHEMA AS BINARY) = CAST(? AS BINARY)
           AND CAST(EVENT_OBJECT_TABLE AS BINARY) = CAST(? AS BINARY)`,
        [database, table, database, table],
      );
      for (const row of rows) {
        const metadata: unknown = row.EVENT_MANIPULATION;
        if (typeof metadata !== "string") {
          throw new Error(`Cannot confirm trigger event metadata for ${name}.`);
        }
        for (const event of metadata.split(",").map((value) => value.trim())) {
          if (event !== "INSERT" && event !== "UPDATE" && event !== "DELETE") {
            throw new Error(
              `Cannot confirm trigger event metadata for ${name}.`,
            );
          }
          if (events.has(event)) {
            throw new Error(
              `Cannot verify rollback safety for ${name}: ${event === "DELETE" ? "a" : "an"} ${event} trigger may have non-transactional side effects.`,
            );
          }
        }
      }
      const [warnings] = await read("SHOW COUNT(*) WARNINGS", undefined, true);
      const warningCount: unknown = warnings?.[0];
      if (warningCount !== 0 && warningCount !== "0") {
        throw new Error(
          `Cannot confirm trigger metadata for ${name}: MySQL reported warnings or warning metadata was unavailable.`,
        );
      }
    }
    assertTriggerAccess(await readGrants());
  }
  private async assertUnambiguousTimestampWrites(
    conn: PoolConnection,
    operations: import("./types").TransactionOperation[],
    context?: import("./types").TransactionContext,
  ): Promise<void> {
    const values = [
      ...new Set(operations.flatMap(mysqlUtcTimestampWriteValues)),
    ];
    if (values.length === 0) return;
    const [rows] = await conn.query<RowDataPacket[]>(
      this.createQueryOptions(
        `SELECT @@session.time_zone AS __rapidb_time_zone, ${values
          .map(
            (_, index) =>
              `UNIX_TIMESTAMP(${MYSQL_UTC_TIMESTAMP_OPERAND}) AS __rapidb_epoch_${index}`,
          )
          .join(", ")}`,
        values,
      ),
    );
    throwIfTransactionCancelled(context);
    const row = rows[0];
    const timeZone = String(row?.__rapidb_time_zone ?? "unknown");
    for (const [index, value] of values.entries()) {
      const expected = mysqlTimestampEpoch(`${value}+00:00`);
      const actual = canonicalizeExactNumeric(
        row?.[`__rapidb_epoch_${index}`],
        null,
      )?.canonical;
      if (expected !== null && actual === expected) continue;
      throw new Error(
        expected !== null &&
          actual !== undefined &&
          actual !== "0" &&
          !actual.startsWith("-")
          ? `[RapiDB] TIMESTAMP value ${value} UTC falls into a repeated local hour of the session time zone ${timeZone} (for example when daylight saving time ends), so MySQL cannot store that exact instant. Nothing was written.`
          : `[RapiDB] TIMESTAMP value ${value} UTC is outside the range MySQL can store in the session time zone ${timeZone}. Nothing was written.`,
      );
    }
  }
  private async assertUnambiguousQueryTimestampWrites(
    conn: PoolConnection,
    statements: string[],
    params: unknown[] | undefined,
  ): Promise<void> {
    try {
      await this.assertUnambiguousTimestampWrites(
        conn,
        statements.map((sql) => ({ sql, params })),
      );
    } catch (error) {
      throw markQueryNotSent(
        new MutationNotExecutedError(
          error instanceof Error ? error.message : String(error),
          error,
        ),
      );
    }
  }
  override async getMutationAtomicityRisk(
    database: string,
    _schema: string,
    table: string,
  ): Promise<string | null> {
    const rows = await this.queryObjectRows<
      RowDataPacket & {
        ENGINE: string | null;
        TRANSACTIONS: string | null;
      }
    >(
      `SELECT t.ENGINE, e.TRANSACTIONS
       FROM information_schema.TABLES t
       LEFT JOIN information_schema.ENGINES e ON e.ENGINE = t.ENGINE
       WHERE t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ?
       LIMIT 1`,
      [database, table],
    );
    return mysqlEngineRollbackRisk(
      this.qualifiedTableName(database, "", table),
      rows[0],
    );
  }
  /**
   * MySQL lists a table's triggers only to an account with the TRIGGER
   * privilege on it, so an empty list counts only when the grants show it.
   */
  override async getFailedWriteEffectRisk(
    database: string,
    schema: string,
    table: string,
  ): Promise<string | null> {
    const risk = await this.getMutationAtomicityRisk(database, schema, table);
    if (risk) return risk;
    const target = this.qualifiedTableName(database, "", table);
    const connection = await this.checkout(this.requirePool());
    try {
      const read = async (sql: string, values?: unknown[]) => {
        const [rows] = await connection.query({
          ...this.createQueryOptions(sql, values),
          rowsAsArray: true,
        });
        if (!Array.isArray(rows)) {
          throw new Error("MySQL metadata was unavailable.");
        }
        return rows as unknown[];
      };
      const grants = await this.readAccountGrants(
        (sql) => read(sql),
        isMariaDbConnection(Reflect.get(connection, "connection")),
      );
      if (!mysqlGrantsShowTriggerAccess(grants, database, table)) {
        return `RapiDB cannot see the triggers of ${target}: this account's grants do not show the TRIGGER privilege.`;
      }
      const triggers = await read(
        `SELECT 1 FROM information_schema.TRIGGERS
         WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ?
         LIMIT 1`,
        [database, table],
      );
      return triggers.length > 0
        ? `Table ${target} has a trigger, which can write to tables a failed statement does not roll back.`
        : null;
    } finally {
      connection.release();
    }
  }
  mapTypeCategory(nativeType: string): TypeCategory {
    const ct = nativeType.toLowerCase();
    const base = mysqlTypeName(nativeType);
    if (base === "bool" || base === "boolean") return "boolean";
    if (
      ["tinyint", "smallint", "mediumint", "int", "integer", "bigint"].includes(
        base,
      )
    )
      return "integer";
    if (base === "bit") return "integer";
    if (base === "year") return "integer";
    if (base === "float" || base === "double" || base === "real")
      return "float";
    if (base === "decimal" || base === "numeric") return "decimal";
    if (base === "date") return "date";
    if (base === "time") return "time";
    if (base === "datetime" || base === "timestamp") return "datetime";
    if (
      [
        "binary",
        "varbinary",
        "tinyblob",
        "blob",
        "mediumblob",
        "longblob",
      ].includes(base)
    )
      return "binary";
    if (base === "json") return "json";
    if (MYSQL_SPATIAL_TYPES.has(base)) return "spatial";
    if (ct.startsWith("enum") || ct.startsWith("set")) return "enum";
    if (
      [
        "char",
        "varchar",
        "tinytext",
        "text",
        "mediumtext",
        "longtext",
      ].includes(base)
    )
      return "text";
    return "other";
  }
  protected override formatPreviewSqlLiteral(value: unknown): string {
    if (typeof value === "string" && /[\\\p{Cc}]/u.test(value)) {
      return formatMysqlStringLiteral(value);
    }
    return super.formatPreviewSqlLiteral(value);
  }
  protected getValueSemantics(
    nativeType: string,
    _category: TypeCategory,
  ): ValueSemantics {
    const base = mysqlTypeName(nativeType);
    if (base === "bool" || base === "boolean") return "boolean";
    if (base === "bit") return "bit";
    return "plain";
  }
  isDatetimeWithTime(nativeType: string): boolean {
    const base = mysqlTypeName(nativeType);
    return base === "datetime" || base === "timestamp";
  }
  protected override isFilterable(
    nativeType: string,
    category: TypeCategory,
  ): boolean {
    if (category === "spatial") {
      return true;
    }
    return super.isFilterable(nativeType, category);
  }
  override quoteIdentifier(name: string): string {
    return `\`${name.replace(/`/g, "``")}\``;
  }
  override qualifiedTableName(
    database: string,
    _schema: string,
    table: string,
  ): string {
    return database
      ? `${this.quoteIdentifier(database)}.${this.quoteIdentifier(table)}`
      : this.quoteIdentifier(table);
  }
  protected override qualifiedReferencedTableName(
    _database: string,
    schema: string | undefined,
    table: string,
  ): string {
    return this.qualifiedTableName(schema ?? "", "", table);
  }
  override buildInsertDefaultValuesSql(
    qualifiedTableName: string,
    _columns?: readonly ColumnTypeMeta[],
  ): string {
    return `INSERT INTO ${qualifiedTableName} () VALUES ()`;
  }
  override buildInsertValueExpr(
    column: ColumnTypeMeta,
    _paramIndex: number,
  ): string {
    if (this.hasBitSemantics(column)) {
      return "CAST(? AS UNSIGNED)";
    }
    if (column.category === "spatial") {
      return "ST_GeomFromText(?)";
    }
    if (column.category === "decimal") {
      const { precision, scale } = this.parseExactNumericConstraint(
        column.nativeType,
      );
      const p = precision ?? 10;
      const s = scale ?? 0;
      if (p >= 1 && p <= 65 && s >= 0 && s <= 38 && s <= p) {
        return `CAST(? AS DECIMAL(${p},${s}))`;
      }
    }
    return "?";
  }
  override buildSetExpr(column: ColumnTypeMeta, paramIndex: number): string {
    if (column.category === "decimal") {
      return `${this.quoteIdentifier(column.name)} = ?`;
    }
    return super.buildSetExpr(column, paramIndex);
  }
  private isTimestampKey(column: ColumnTypeMeta): boolean {
    return (
      column.isPrimaryKey && mysqlTypeName(column.nativeType) === "timestamp"
    );
  }
  buildTablePrimaryKeyExpr(column: ColumnTypeMeta): string | null {
    if (!this.isTimestampKey(column)) return null;
    return `CAST(UNIX_TIMESTAMP(${this.quoteIdentifier(column.name)}) AS DECIMAL(20,6))`;
  }
  coercePrimaryKeyValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (!this.isTimestampKey(column)) {
      return mysqlZeroDateComparison("", column.nativeType, value)
        ? value
        : this.coerceInputValue(value, column);
    }
    if (isMySQLTimestampPrimaryKeyValue(value)) return value;
    throw this.missingTimestampKeyError(column);
  }
  buildPrimaryKeyComparison(
    column: ColumnTypeMeta,
    value: unknown,
  ): MutationSqlExpression | null {
    const name = this.quoteIdentifier(column.name);
    if (!this.isTimestampKey(column)) {
      const zeroDate = mysqlZeroDateComparison(name, column.nativeType, value);
      return (
        zeroDate && {
          // The first bound lets the key's index find the row.
          sql: `${name} < ? AND ${zeroDate.sql}`,
          params: [zeroDate.before, ...zeroDate.params],
        }
      );
    }
    if (value === null) return this.timestampEpochPredicate(name, null);
    if (!isMySQLTimestampPrimaryKeyValue(value)) {
      throw this.missingTimestampKeyError(column);
    }
    return this.withTimestampKeyPrefilter(
      name,
      this.timestampEpochPredicate(name, value.$rapidbMySqlTimestampKey),
      value.$rapidbMySqlTimestampKey,
      MYSQL_TIMESTAMP_PREFILTER_SECONDS * 2n,
    );
  }
  readonly buildPrimaryKeyIdentityGuard = this.buildExactTextKeyGuard;
  private missingTimestampKeyError(column: ColumnTypeMeta): Error {
    return new Error(
      `Refresh the table before changing rows: MySQL TIMESTAMP primary key "${column.name}" requires an exact stored identity.`,
    );
  }
  private timestampEpochPredicate(
    name: string,
    epoch: string | null,
  ): MutationSqlExpression {
    return {
      sql: `UNIX_TIMESTAMP(${name}) = ${MYSQL_TIMESTAMP_EPOCH_OPERAND}`,
      params: [epoch],
    };
  }
  buildWrittenPrimaryKeyComparison(
    column: ColumnTypeMeta,
    value: unknown,
  ): MutationSqlExpression | null {
    if (!this.isTimestampKey(column)) return null;
    const input = this.coerceInputValue(value, column);
    const explicitInstant = this.buildOriginalValueComparisonWithParams(
      column,
      input,
    );
    if (explicitInstant) return explicitInstant;
    const precision =
      /^timestamp\(([0-6])\)$/i.exec(column.nativeType.trim())?.[1] ?? "0";
    const name = this.quoteIdentifier(column.name);
    const exact = {
      sql: `UNIX_TIMESTAMP(${name}) = NULLIF(UNIX_TIMESTAMP(CAST(? AS DATETIME(${precision}))), 0)`,
      params: [input],
    };
    const approximateEpoch =
      typeof input === "string" ? mysqlTimestampEpoch(`${input}+00:00`) : null;
    return this.withTimestampKeyPrefilter(
      name,
      exact,
      approximateEpoch,
      MYSQL_TIMESTAMP_PREFILTER_SECONDS * 2n,
    );
  }
  buildMutationValueExpr(
    column: ColumnTypeMeta,
    value: unknown,
    operation: "insert" | "update",
  ): { sql: string; params: unknown[] } | null {
    if (column.category === "decimal") return { sql: "?", params: [value] };
    if (mysqlTypeName(column.nativeType) === "timestamp") {
      const utcValue = mysqlUtcTimestampValue(value);
      return utcValue === null
        ? null
        : { sql: MYSQL_UTC_TIMESTAMP_OPERAND, params: [utcValue] };
    }
    if (column.category !== "spatial") return null;
    if (value === null) return { sql: "NULL", params: [] };
    if (typeof value !== "string") {
      throw new TypeError(`Column "${column.name}" expects spatial WKT text.`);
    }
    const { wkt, srid } = parseMysqlSpatialSridPrefix(value);
    if (srid !== null) {
      return { sql: "ST_GeomFromText(?, ?)", params: [wkt, srid] };
    }
    return {
      sql:
        operation === "update"
          ? `ST_GeomFromText(?, COALESCE(ST_SRID(${this.quoteIdentifier(column.name)}), 0))`
          : "ST_GeomFromText(?)",
      params: [wkt],
    };
  }
  buildOriginalValueComparisonWithParams(
    column: ColumnTypeMeta,
    value: unknown,
  ): { sql: string; params: unknown[] } | null {
    const zeroDate = mysqlZeroDateComparison(
      this.quoteIdentifier(column.name),
      column.nativeType,
      value,
    );
    if (zeroDate) return { sql: zeroDate.sql, params: zeroDate.params };
    if (
      mysqlTypeName(column.nativeType) === "timestamp" &&
      typeof value === "string" &&
      hasMysqlTimezoneOffset(value) &&
      normalizeMysqlDatetimeInput(value) !== null
    ) {
      const epoch = mysqlTimestampEpochParam("[RapiDB]", column.name, value);
      const name = this.quoteIdentifier(column.name);
      return this.withTimestampKeyPrefilter(
        name,
        this.timestampEpochPredicate(name, epoch),
        epoch,
        MYSQL_TIMESTAMP_PREFILTER_SECONDS,
      );
    }
    if (column.category !== "spatial") return null;
    if (typeof value !== "string") {
      throw new TypeError(
        `Refresh spatial column "${column.name}" before editing.`,
      );
    }
    const { wkt, srid } = parseMysqlSpatialSridPrefix(value);
    const name = this.quoteIdentifier(column.name);
    return {
      sql: `ST_SRID(${name}) = ? AND ST_AsBinary(${name}) = ST_AsBinary(ST_GeomFromText(?, ?))`,
      params: [srid ?? 0, wkt, srid ?? 0],
    };
  }
  private withTimestampKeyPrefilter(
    name: string,
    exact: MutationSqlExpression,
    approximateEpoch: string | null,
    radius: bigint,
  ): MutationSqlExpression {
    if (approximateEpoch === null) return exact;
    const seconds = BigInt(approximateEpoch.split(".")[0]);
    if (
      seconds <= radius ||
      seconds + radius + 1n >= MYSQL_FROM_UNIXTIME_SAFE_MAX
    ) {
      return exact;
    }
    return {
      sql: `${name} BETWEEN FROM_UNIXTIME(?) AND FROM_UNIXTIME(?) AND ${exact.sql}`,
      params: [
        Number(seconds - radius),
        Number(seconds + radius + 1n),
        ...exact.params,
      ],
    };
  }
  override buildOriginalValueComparison(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    const name = this.quoteIdentifier(column.name);
    if (column.category === "json") return `${name} = CAST(? AS JSON)`;
    if (column.category === "spatial")
      return `ST_AsBinary(${name}) = ST_AsBinary(ST_GeomFromText(?))`;
    if (column.category === "text") {
      const characterSet = column.characterSet?.trim();
      return characterSet && /^[a-z0-9_]+$/i.test(characterSet)
        ? `CAST(${name} AS BINARY) = CAST(CONVERT(? USING ${characterSet}) AS BINARY)`
        : `CAST(${name} AS BINARY) = CAST(? AS BINARY)`;
    }
    if (
      column.category === "float" &&
      mysqlTypeName(column.nativeType) === "float"
    ) {
      return `${name} = CAST(? AS FLOAT)`;
    }
    return super.buildOriginalValueComparison(column, paramIndex);
  }
  coerceOriginalValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (
      typeof value === "string" &&
      ["date", "datetime", "timestamp"].includes(
        mysqlTypeName(column.nativeType),
      )
    ) {
      return value;
    }
    return this.coerceInputValue(value, column);
  }
  override coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined || value === "") return value;
    if (column.category === "json" && typeof value === "object") {
      return JSON.stringify(value);
    }
    if (typeof value !== "string") return value;
    if (this.hasBooleanSemantics(column)) {
      const normalized = this.parseBooleanInput(value);
      if (normalized !== null) {
        return normalized ? 1 : 0;
      }
    }
    if (this.hasBitSemantics(column)) {
      const parsed = parseMysqlBitValue(value, column.nativeType);
      if (!parsed) {
        throw new Error(
          `[RapiDB] ${mysqlBitValidationMessage(column.name, column.nativeType)}`,
        );
      }
      return parsed.parameter;
    }
    if (column.category === "spatial") {
      const normalized = normalizeMysqlSpatialInput(value, column.nativeType);
      if (normalized === null) {
        throw new Error(`[RapiDB] Column ${column.name} expects WKT text.`);
      }
      return normalized;
    }
    if (column.category === "binary")
      return super.coerceInputValue(value, column);
    const typeName = mysqlTypeName(column.nativeType);
    if (typeName === "date") {
      const normalized = normalizeMysqlDateInput(value);
      if (normalized !== null) {
        return normalized;
      }
      if (looksLikeMysqlDateInput(value)) {
        throw invalidMysqlTemporalInputError(column.name, typeName);
      }
      return value;
    }
    if (typeName === "datetime" || typeName === "timestamp") {
      const normalized = normalizeMysqlDatetimeInput(value);
      if (normalized !== null) {
        return typeName === "timestamp" && hasMysqlTimezoneOffset(value)
          ? `${normalized}+00:00`
          : normalized;
      }
      if (looksLikeMysqlDatetimeInput(value)) {
        throw invalidMysqlTemporalInputError(column.name, typeName);
      }
      return value;
    }
    return value;
  }
  override formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined) return value;
    if (Buffer.isBuffer(value)) return super.formatOutputValue(value, column);
    if (this.hasBooleanSemantics(column)) {
      if (typeof value === "boolean") {
        return value ? 1 : 0;
      }
      if (typeof value === "string") {
        const normalized = this.parseBooleanInput(value);
        if (normalized !== null) {
          return normalized ? 1 : 0;
        }
      }
      if (typeof value === "number") {
        return value;
      }
    }
    if (column.category === "spatial") {
      if (typeof value === "string") {
        const normalized = normalizeMysqlSpatialInput(value, column.nativeType);
        if (normalized !== null) {
          return normalized;
        }
      }
      const formattedSpatial = buildMysqlSpatialWkt(value, column.nativeType);
      if (formattedSpatial !== null) {
        return formattedSpatial;
      }
      return String(value);
    }
    if (typeof value === "bigint") return value.toString();
    if (this.isDatetimeWithTime(column.nativeType)) {
      if (typeof value === "string") {
        const normalized = normalizeMysqlDatetimeInput(value);
        if (normalized !== null) return normalized;
      }
      const formatted = formatDatetimeForDisplay(value);
      if (formatted !== null) return formatted;
    }
    return value;
  }
  override normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): string | [string, string] | undefined {
    if (!this.hasBooleanSemantics(column)) {
      if (/^tinyint\(1\)/i.test(column.nativeType.trim())) {
        const named = (part: string) =>
          /^\s*true\s*$/i.test(part)
            ? "1"
            : /^\s*false\s*$/i.test(part)
              ? "0"
              : part;
        value = Array.isArray(value)
          ? [named(value[0]), named(value[1])]
          : typeof value === "string"
            ? operator === "in"
              ? splitSqlFilterList(value).map(named).join(", ")
              : named(value)
            : value;
      }
      return super.normalizeFilterValue(column, operator, value);
    }
    if (operator === "is_null" || operator === "is_not_null") {
      return undefined;
    }
    if (value === undefined) {
      return undefined;
    }
    const bit = (part: string): string => {
      const normalized = part.trim().toLowerCase();
      const mapped =
        normalized === "true" ? "1" : normalized === "false" ? "0" : normalized;
      if (mapped !== "0" && mapped !== "1") {
        throw markRequestRefusal(
          new Error(
            `[RapiDB Filter] Column ${column.name} expects boolean filter values as 0, 1, true or false.`,
          ),
        );
      }
      return mapped;
    };
    if (operator === "between" && Array.isArray(value)) {
      return [bit(value[0]), bit(value[1])];
    }
    if (typeof value !== "string") {
      return value;
    }
    if (operator === "in") {
      const parts = splitSqlFilterList(value.trim());
      if (parts.length === 0) bit("");
      return parts.map(bit).join(", ");
    }
    return bit(value);
  }
  override checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    if (column.category === "json") {
      return this.checkJsonPersistedEdit(column, expectedValue, options, true);
    }
    if (isTemporalCategory(column.category)) {
      return { ok: true, shouldVerify: false };
    }
    if (this.hasBitSemantics(column)) {
      return this.checkNormalizedPersistedEdit(
        column,
        expectedValue,
        options,
        (value) =>
          canonicalizeMysqlBitPersistedEditValue(value, column.nativeType),
        mysqlBitValidationMessage(column.name, column.nativeType),
      );
    }
    if (column.category === "integer") {
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        { precision: null, scale: 0 },
        options,
      );
    }
    const baseType = mysqlTypeName(column.nativeType);
    if (column.category === "decimal") {
      if (!["decimal", "numeric", "dec", "fixed"].includes(baseType)) {
        return null;
      }
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        this.parseExactNumericConstraint(column.nativeType),
        options,
      );
    }
    if (
      column.category === "float" &&
      this.isApproximateNumericType(column.nativeType)
    ) {
      const significantDigits =
        baseType === "float" ? 7 : baseType === "double" ? 17 : 15;
      if (baseType === "double" && options === undefined) {
        const requested = canonicalizeExactNumeric(expectedValue, null);
        if (requested) {
          const parsed = Number(expectedValue);
          if (Number.isFinite(parsed)) {
            const roundTrip = canonicalizeExactNumeric(
              numberToDecimalString(parsed),
              null,
            );
            if (roundTrip && requested.canonical !== roundTrip.canonical) {
              return {
                ok: false,
                shouldVerify: false,
                message:
                  `Column "${column.name}" exceeds the reliable precision of DOUBLE ` +
                  `and would round to ${roundTrip.canonical}.`,
              };
            }
            return { ok: true, shouldVerify: true };
          }
        }
      }
      return this.checkApproximateNumericPersistedEdit(
        column,
        expectedValue,
        significantDigits,
        options,
      );
    }
    if (this.hasBooleanSemantics(column)) {
      return this.checkBooleanPersistedEdit(column, expectedValue, options);
    }
    if (column.category === "binary") {
      return this.checkBinaryPersistedEdit(column, expectedValue, options);
    }
    if (baseType === "enum" || baseType === "set") {
      return this.checkNormalizedPersistedEdit(
        column,
        expectedValue,
        options,
        (value) => canonicalizeMysqlMembers(value, column),
        `Column "${column.name}" expects a text value.`,
      );
    }
    if (column.category === "enum" || column.category === "text") {
      if (baseType === "char") {
        return this.checkFixedWidthCharPersistedEdit(
          column,
          expectedValue,
          options,
        );
      }
      return this.checkTextPersistedEdit(column, expectedValue, options);
    }
    return null;
  }
  override buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    paramIndex: number,
  ): FilterConditionResult | null {
    if (
      column.filterable &&
      this.hasBitSemantics(column) &&
      operator === "in" &&
      typeof value === "string" &&
      splitSqlFilterList(value).length === 0
    ) {
      throw markRequestRefusal(
        new Error(
          `[RapiDB Filter] ${mysqlBitValidationMessage(column.name, column.nativeType)}`,
        ),
      );
    }
    return super.buildFilterCondition(column, operator, value, paramIndex);
  }
  protected override buildPreparedFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    col: string,
    val: string | [string, string],
    _paramIndex: number,
  ): FilterConditionResult | null {
    if (column.category === "array") {
      if (operator !== "like" && operator !== "ilike") {
        return null;
      }
      const arrayValue = typeof val === "string" ? val : val[0];
      return this.buildContainsFilter(col, literalContainsPattern(arrayValue));
    }
    if (
      column.category === "binary" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const sqlOp = operator === "neq" ? "!=" : "=";
      return {
        sql: `${col} ${sqlOp} ?`,
        params: [this.coerceInputValue(val, column)],
      };
    }
    if (
      this.hasBooleanSemantics(column) &&
      (operator === "eq" || operator === "neq")
    ) {
      const strVal = (typeof val === "string" ? val : val[0]).toLowerCase();
      if (strVal === "1" || strVal === "0") {
        const boolVal = strVal === "1" ? 1 : 0;
        const op = operator === "neq" ? "!=" : "=";
        return { sql: `${col} ${op} ?`, params: [boolVal] };
      }
      return null;
    }
    if (column.category === "spatial" && typeof val === "string") {
      if (operator !== "eq" && operator !== "neq") {
        return null;
      }
      const normalizedSpatial = normalizeMysqlSpatialInput(
        val,
        column.nativeType,
      );
      const searchValue = (normalizedSpatial ?? val).trim();
      if (!searchValue) {
        return null;
      }
      const parsedSpatial = parseMysqlSpatialSridPrefix(searchValue);
      if (parsedSpatial.srid !== null && Number.isFinite(parsedSpatial.srid)) {
        return {
          sql: `ST_Equals(${col}, ST_GeomFromText(?, ?)) ${operator === "neq" ? "= 0" : "= 1"}`,
          params: [parsedSpatial.wkt, parsedSpatial.srid],
        };
      }
      return {
        sql: `ST_Equals(${col}, ST_GeomFromText(?, ST_SRID(${col}))) ${operator === "neq" ? "= 0" : "= 1"}`,
        params: [searchValue],
      };
    }
    if (this.hasBitSemantics(column)) {
      const filter = this.buildOperandFilter(col, operator, val, (raw) => {
        const parsed = parseMysqlBitValue(raw, column.nativeType);
        if (!parsed) {
          throw markRequestRefusal(
            new Error(
              `[RapiDB Filter] ${mysqlBitValidationMessage(column.name, column.nativeType)}`,
            ),
          );
        }
        return { sql: "CAST(? AS UNSIGNED)", value: parsed.canonical };
      });
      if (filter) return filter;
    }
    if (column.category === "date") {
      const filter = this.buildOperandFilter(col, operator, val, (raw) => ({
        sql: "?",
        value: normalizeMysqlDateInput(raw) ?? raw,
      }));
      if (filter) return filter;
    }
    if (column.category === "time") {
      const filter = this.buildOperandFilter(col, operator, val, (raw) => ({
        sql: "CAST(? AS TIME(6))",
        value: raw,
      }));
      if (filter) return filter;
    }
    if (column.category === "datetime") {
      const epochCol = `UNIX_TIMESTAMP(${col})`;
      const operand = (raw: string) => {
        const normalized = normalizeMysqlDatetimeInput(raw);
        if (
          normalized === null ||
          mysqlTypeName(column.nativeType) !== "timestamp" ||
          !hasMysqlTimezoneOffset(raw)
        ) {
          return { target: col, sql: "?", value: normalized ?? raw };
        }
        const epoch = mysqlTimestampEpoch(raw);
        return {
          target: epochCol,
          sql: MYSQL_TIMESTAMP_EPOCH_OPERAND,
          value: epoch ?? "1",
          beforeFirstTimestamp: epoch === null,
        };
      };
      const compare = (
        part: ReturnType<typeof operand>,
        sqlOp: string,
      ): { sql: string; params: unknown[] } => {
        if (!part.beforeFirstTimestamp) {
          return {
            sql: `${part.target} ${sqlOp} ${part.sql}`,
            params: [part.value],
          };
        }
        if (sqlOp === ">" || sqlOp === ">=") {
          return { sql: `${part.target} >= ${part.sql}`, params: ["1"] };
        }
        if (sqlOp === "!=") return { sql: `${col} IS NOT NULL`, params: [] };
        return { sql: "1 = 0", params: [] };
      };
      if (operator === "between" && Array.isArray(val)) {
        const [low, high] = val.map(operand);
        if (low.beforeFirstTimestamp || high.beforeFirstTimestamp) {
          const bounds = [compare(low, ">="), compare(high, "<=")];
          return {
            sql: `(${bounds.map((bound) => bound.sql).join(" AND ")})`,
            params: bounds.flatMap((bound) => bound.params),
          };
        }
        return {
          sql:
            low.target === high.target
              ? `${low.target} BETWEEN ${low.sql} AND ${high.sql}`
              : `(${low.target} >= ${low.sql} AND ${high.target} <= ${high.sql})`,
          params: [low.value, high.value],
        };
      }
      if (typeof val === "string" && operator === "in") {
        const allOperands = splitSqlFilterList(val).map(operand);
        const operands = allOperands.filter(
          (part) => !part.beforeFirstTimestamp,
        );
        if (operands.length === 0 && allOperands.length > 0) {
          return { sql: "1 = 0", params: [] };
        }
        const groups = [col, epochCol]
          .map((target) => operands.filter((part) => part.target === target))
          .filter((group) => group.length > 0);
        if (groups.length < 2) {
          return {
            sql: `${groups[0]?.[0]?.target ?? col} IN (${operands.map((part) => part.sql).join(", ")})`,
            params: operands.map((part) => part.value),
          };
        }
        return {
          sql: `(${groups.map((group) => `${group[0].target} IN (${group.map((part) => part.sql).join(", ")})`).join(" OR ")})`,
          params: groups.flat().map((part) => part.value),
        };
      }
      if (typeof val === "string" && isComparisonFilterOperator(operator)) {
        const sqlOp = operator === "neq" ? "!=" : this.sqlOperator(operator);
        return compare(operand(val), sqlOp);
      }
    }
    if (
      this.isApproximateNumericType(column.nativeType) &&
      hasNumericFilterOperands(operator, val)
    ) {
      const filter = buildMysqlFloatFilter(
        column.nativeType,
        col,
        operator,
        val,
      );
      if (filter) return filter;
    }
    if (
      this.isNumericCategory(column.category) &&
      typeof val === "string" &&
      !Number.isNaN(Number(val)) &&
      val !== ""
    ) {
      const sqlOp = this.sqlOperator(operator);
      if (
        column.category === "decimal" ||
        (column.category === "integer" && !/^[+-]?\d+$/.test(val))
      ) {
        const operand = this.exactNumericFilterOperand(column, val);
        return {
          sql: `${col} ${sqlOp} ${operand.sql}`,
          params: [operand.value],
        };
      }
      const param =
        column.category === "integer"
          ? toMysqlIntegerFilterParam(val)
          : Number(val);
      return { sql: `${col} ${sqlOp} ?`, params: [param] };
    }
    if (operator === "between" && Array.isArray(val)) {
      if (column.category === "integer" || column.category === "decimal") {
        const operands = val.map((part) =>
          this.exactNumericFilterOperand(column, part),
        );
        return {
          sql: `${col} BETWEEN ${operands[0].sql} AND ${operands[1].sql}`,
          params: operands.map((part) => part.value),
        };
      }
      return { sql: `${col} BETWEEN ? AND ?`, params: [val[0], val[1]] };
    }
    if (
      (column.category === "text" || column.category === "enum") &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      return this.buildTextEqualityFilter(col, column, operator, val);
    }
    if (operator === "in" && typeof val === "string") {
      const parts = splitSqlFilterList(val);
      if (column.category === "integer" || column.category === "decimal") {
        const operands = parts.map((part) =>
          this.exactNumericFilterOperand(column, part),
        );
        return {
          sql: `${col} IN (${operands.map((part) => part.sql).join(", ")})`,
          params: operands.map((part) => part.value),
        };
      }
      return {
        sql: `${col} IN (${parts.map(() => "?").join(", ")})`,
        params: parts,
      };
    }
    if (operator !== "like" && operator !== "ilike") {
      throw markRequestRefusal(
        new Error(
          `[RapiDB Filter] Column ${column.name} does not support ${operator} filters for ${column.category} values.`,
        ),
      );
    }
    const v = typeof val === "string" ? val : val[0];
    if (!isTemporalCategory(column.category)) {
      return this.buildContainsFilter(
        col,
        literalContainsPattern(v),
        column.category === "text" || column.category === "enum",
        column,
      );
    }
    let finalVal = v;
    if (ISO_DATETIME_RE.test(v)) {
      finalVal = v
        .replace(/(\.\d*?[1-9])0+(?=[Z+-]|$)/, "$1")
        .replace(/\.0+(?=[Z+-]|$)/, "")
        .replace("T", "%")
        .replace("Z", "%")
        .replace(/[+-]\d{2}:\d{2}$/, "%");
    }
    const mysqlVal = DATETIME_SQL_RE.test(finalVal)
      ? `${finalVal}%`
      : ISO_DATETIME_RE.test(v)
        ? `%${finalVal}%`
        : literalContainsPattern(finalVal);
    return this.buildContainsFilter(col, mysqlVal);
  }
  private exactNumericFilterOperand(
    column: ColumnTypeMeta,
    value: string,
  ): { sql: string; value: string } {
    if (column.category === "integer" && /^[+-]?\d+$/.test(value)) {
      return { sql: "?", value };
    }
    const columnScale =
      column.category === "decimal"
        ? (this.parseExactNumericConstraint(column.nativeType).scale ?? 0)
        : 0;
    const literal = exactNumericFilterLiteral(
      value,
      column.name,
      65,
      Math.min(38, Math.max(30, columnScale)),
    );
    return {
      sql: `CAST(? AS DECIMAL(65,${literal.scale}))`,
      value: literal.value,
    };
  }
  private buildContainsFilter(
    col: string,
    pattern: string,
    preserveColumnCollation = false,
    column?: ColumnTypeMeta,
  ): FilterConditionResult {
    const leftExpression =
      column?.category === "spatial"
        ? `ST_AsText(${col})`
        : preserveColumnCollation
          ? col
          : `CAST(${col} AS CHAR)`;
    return this.buildTextComparison(
      leftExpression,
      "LIKE",
      pattern,
      preserveColumnCollation ? column : undefined,
      " ESCAPE '!'",
    );
  }
  private buildTextComparison(
    leftExpression: string,
    sqlOperator: "LIKE" | "=",
    value: string,
    column?: ColumnTypeMeta,
    suffix = "",
  ): FilterConditionResult {
    const collation =
      column?.characterSet && column.collation
        ? mysqlFilterCollation(column.characterSet, column.collation)
        : null;
    const convertedValue = collation
      ? `CONVERT(CONVERT(UNHEX(?) USING utf8mb4) USING ${collation.characterSet})`
      : null;
    const rightExpression = collation
      ? `${convertedValue} COLLATE ${collation.collation}`
      : "CAST(UNHEX(?) AS CHAR)";
    const predicate = `${leftExpression} ${sqlOperator} ${rightExpression}${suffix}`;
    const encodedValue = Buffer.from(value, "utf8").toString("hex");
    if (collation && collation.characterSet !== "utf8mb4") {
      return {
        sql: `(${predicate} AND CAST(CONVERT(${convertedValue} USING utf8mb4) AS BINARY) = UNHEX(?))`,
        params: [encodedValue, encodedValue, encodedValue],
      };
    }
    return {
      sql: predicate,
      params: [encodedValue],
    };
  }
  private buildTextEqualityFilter(
    col: string,
    column: ColumnTypeMeta,
    operator: "eq" | "neq" | "in",
    value: string,
  ): FilterConditionResult {
    const hasCollation = Boolean(
      column.characterSet &&
        column.collation &&
        mysqlFilterCollation(column.characterSet, column.collation),
    );
    const left =
      hasCollation || column.category === "enum" ? col : `CAST(${col} AS CHAR)`;
    const values = operator === "in" ? splitSqlFilterList(value) : [value];
    const matches = values.map((entry) =>
      this.buildTextComparison(left, "=", entry, column),
    );
    const sql =
      matches.length === 1
        ? matches[0].sql
        : `(${matches.map((match) => match.sql).join(" OR ")})`;
    return {
      sql: operator === "neq" ? `(${col} IS NOT NULL AND NOT (${sql}))` : sql,
      params: matches.flatMap((match) => match.params),
    };
  }
  private isApproximateNumericType(nativeType: string): boolean {
    const base = mysqlTypeName(nativeType);
    return base === "float" || base === "real" || base === "double";
  }
}
