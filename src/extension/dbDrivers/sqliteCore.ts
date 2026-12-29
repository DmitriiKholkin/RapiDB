import { randomUUID } from "node:crypto";
import type { DdlOnlyDbObjectKind } from "../../shared/dbObjectKinds";
import { normalizeNumericToken } from "../../shared/numericNormalization";
import { isSQLitePrimaryKeyValue } from "../../shared/sqliteRowIdentity";
import type { MongoValueTypeHint } from "../../shared/tableTypes";
import { splitSQLiteScript } from "../utils/sqliteScriptSplit";
import {
  type SqlCapToken,
  scanSqlForCap,
  sqliteNameOf,
} from "../utils/sqlStatementScan";
import {
  BaseDBDriver,
  isComparisonFilterOperator,
  isTemporalCategory,
  looksLikeDateInput,
  parseHexToBuffer,
} from "./BaseDBDriver";
import { queryCollectionLimit } from "./boundedQueryRows";
import { type ErdRelationRow, groupErdRelations } from "./erdRelations";
import { literalContainsPattern } from "./literalContains";
import { MutationNotExecutedError } from "./mutationExecutionState";
import {
  markQueryNoEffect,
  markQueryNotSent,
  OpenTransactionRolledBackError,
  reportedQueryErrorOf,
  withReportedQueryError,
} from "./queryOutcomeMarks";
import { markRequestRefusal } from "./requestRefusal";
import { splitSqlFilterList } from "./sqlFilterPrelude";
import {
  SQLITE_ATTACHMENT_CHANGED,
  SQLITE_ATTACHMENT_FILE_LEFT,
  SQLITE_ATTACHMENT_FILE_LEFT_AFTER_COMMIT,
  SQLITE_ATTACHMENT_FILE_LEFT_BEFORE_COMMIT,
  SQLITE_ATTACHMENT_FILE_UNVERIFIED,
  type SQLiteAttachmentTarget,
  sqliteTableSchema,
} from "./sqliteAttachmentTarget";
import {
  type OpenFiles,
  openFiles,
  SQLiteFileLeftError,
  sqliteFileChange,
  sqliteFileSnapshot,
  sqliteOpenedFile,
} from "./sqliteFileIdentity";
import { isSqliteInterrupt } from "./sqliteQueryError";
import { openSQLiteDatabase, type SQLiteDatabase } from "./sqliteRuntime";
import type { SQLiteWorkerConfig } from "./sqliteWorkerProtocol";
import {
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
  DriverQueryResultSet,
  FilterConditionResult,
  FilterOperator,
  GeneratedKind,
  MutationSqlExpression,
  PersistedEditCheckOptions,
  PersistedEditCheckResult,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableInfo,
  TransactionVerification,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  assertTransactionAffectedRows,
  colKey,
  composeFilterOperators,
  TABLE_PROJECTION,
} from "./types";

export { splitSQLiteScript };

const SQLITE_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table", "view"],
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
    },
  },
};

type SqlStatementKind = "select" | "dml";

function mapSqliteQueryRows({
  columns,
  columnMeta,
  rows,
  exactIntegerRows,
  storage,
}: ReturnType<SQLiteDatabase["allRaw"]>): Pick<
  QueryResult,
  | "columns"
  | "columnMeta"
  | "rows"
  | "jsonExportCellOverrides"
  | "sqliteStorage"
> {
  return {
    columns,
    columnMeta,
    ...(storage ? { sqliteStorage: storage } : {}),
    rows: rows.map((row) =>
      Object.fromEntries(row.map((value, index) => [colKey(index), value])),
    ),
    ...(exactIntegerRows
      ? {
          jsonExportCellOverrides: exactIntegerRows.map((row) =>
            row
              ? Object.fromEntries(
                  row.map(([index, value]) => [colKey(index), value]),
                )
              : undefined,
          ),
        }
      : {}),
  };
}

interface SQLiteTableXInfoRow {
  name: string;
  type: string;
  notnull: number;
  dflt_value: string | null;
  pk: number;
  hidden: number;
  strictAny?: boolean;
}
interface SQLiteTableListRow {
  type: string;
  wr: number;
  strict: number;
}
interface SQLiteGeneratedColumnDetail {
  expression?: string;
  generatedKind?: GeneratedKind;
}
interface SQLiteDatabaseListRow {
  seq: number;
  name: string;
  file: string | null;
}
interface SQLiteTableMetadata {
  schema: string;
  rows: SQLiteTableXInfoRow[];
  foreignKeyColumns: Set<string>;
  autoIncrementColumns: Set<string>;
  generatedColumns: Map<string, SQLiteGeneratedColumnDetail>;
}
const SQLITE_SELECT_STARTERS = new Set([
  "SELECT",
  "PRAGMA",
  "EXPLAIN",
  "VALUES",
]);
const SQLITE_MAX_RETAINED_RESULT_SETS = 100;
const SQLITE_MAX_RETAINED_RESULT_COLUMNS = 4096;
const SQLITE_DML_STARTERS = new Set(["INSERT", "UPDATE", "DELETE", "REPLACE"]);
const SQLITE_TIME_LITERAL_RE =
  /^(\d{2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?(?:\s*(Z|[+-](\d{2}):(\d{2})))?$/i;
const SQLITE_DATETIME_LITERAL_RE =
  /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?: ?(?:Z|[+-]\d{2}:\d{2}))?$/i;
const SQLITE_INT64_MIN = -(1n << 63n);
const SQLITE_INT64_MAX = (1n << 63n) - 1n;
const SQLITE_JS_SAFE_INTEGER_MIN = BigInt(Number.MIN_SAFE_INTEGER);
const SQLITE_JS_SAFE_INTEGER_MAX = BigInt(Number.MAX_SAFE_INTEGER);

function exactSqliteIntegerFilterToken(value: string): string {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (!match || !(match[2] || match[3])) return value;
  const digits = `${match[2]}${match[3] ?? ""}`.replace(/^0+/, "");
  if (!digits) return "0";
  const exponent = Number(match[4] ?? "0");
  const shift = exponent - (match[3]?.length ?? 0);
  if (!Number.isSafeInteger(shift)) return value;
  let integer: string;
  if (shift >= 0) {
    if (digits.length + shift > 19) return value;
    integer = digits + "0".repeat(shift);
  } else {
    const cut = digits.length + shift;
    if (cut <= 0 || /[1-9]/.test(digits.slice(cut))) return value;
    integer = digits.slice(0, cut);
    if (integer.length > 19) return value;
  }
  const signed = `${match[1] === "-" ? "-" : ""}${integer}`;
  const number = BigInt(signed);
  return number >= SQLITE_INT64_MIN && number <= SQLITE_INT64_MAX
    ? number.toString()
    : value;
}

function canonicalSqliteDecimal(value: string): string | null {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (!match || !(match[2] || match[3])) return null;
  const fraction = match[3] ?? "";
  const digits = `${match[2]}${fraction}`.replace(/^0+/, "");
  const significant = digits.replace(/0+$/, "");
  if (!significant) return "0";
  const exponent =
    BigInt(match[4] ?? "0") -
    BigInt(fraction.length) +
    BigInt(digits.length - significant.length);
  return `${match[1] === "-" ? "-" : ""}${significant}e${exponent}`;
}

function exactSqliteRealDecimal(number: number): string {
  if (Number.isInteger(number)) return BigInt(number).toString();
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, Math.abs(number));
  const bits = view.getBigUint64(0);
  const exponent = Number(bits >> 52n);
  const mantissa = (bits & ((1n << 52n) - 1n)) + (exponent ? 1n << 52n : 0n);
  const scale = 1075 - (exponent || 1);
  return `${number < 0 ? "-" : ""}${mantissa * 5n ** BigInt(scale)}e-${scale}`;
}

function sqliteNumericFilterBind(value: string): number | bigint | null {
  if (!/^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/.test(value)) return null;
  const integerToken = exactSqliteIntegerFilterToken(value);
  if (/^-?\d+$/.test(integerToken)) {
    const integer = BigInt(integerToken);
    if (
      integer > SQLITE_JS_SAFE_INTEGER_MAX ||
      integer < SQLITE_JS_SAFE_INTEGER_MIN
    ) {
      if (integer <= SQLITE_INT64_MAX && integer >= SQLITE_INT64_MIN) {
        return integer;
      }
    }
  }
  const number = Number(value);
  return Number.isFinite(number) &&
    canonicalSqliteDecimal(value) ===
      canonicalSqliteDecimal(exactSqliteRealDecimal(number))
    ? number
    : null;
}

/** A number typed the way the grid shows it, for a column with no affinity, else null. */
function sqliteUntypedNumberInput(value: string): number | bigint | null {
  if (/^-?(?:0|[1-9]\d*)$/.test(value)) {
    const integer = BigInt(value);
    if (
      value === "-0" ||
      integer > SQLITE_INT64_MAX ||
      integer < SQLITE_INT64_MIN
    )
      return null;
    // A JS number binds as REAL; only a BigInt binds as INTEGER.
    return integer;
  }
  const number = Number(value);
  return Number.isFinite(number) && String(number) === value ? number : null;
}

/** ±Infinity as the grid shows a stored REAL infinity, else null. */
function sqliteRealInfinityInput(value: unknown): number | null {
  if (value === Number.POSITIVE_INFINITY || value === Number.NEGATIVE_INFINITY)
    return value;
  if (typeof value !== "string") return null;
  const match = /^\s*([+-]?)Infinity\s*$/.exec(value);
  if (!match) return null;
  return match[1] === "-" ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
}

function normalizeSqliteIntegerTrailingDot(value: string): string {
  return value.replace(/^(\s*[+-]?\d+)\.(?=([eE][+-]?\d+)?\s*$)/, "$1");
}
/** Yields each index of `sql` from `start` that is outside quotes and comments. */
function* sqliteCodeIndexes(sql: string, start: number): Generator<number> {
  let quote: "'" | '"' | "`" | "]" | null = null;
  let lineComment = false;
  let blockComment = false;
  for (let index = start; index < sql.length; index += 1) {
    const char = sql[index];
    const next = sql[index + 1];
    if (lineComment) {
      if (char === "\n" || char === "\r") lineComment = false;
      continue;
    }
    if (blockComment) {
      if (char === "*" && next === "/") {
        blockComment = false;
        index += 1;
      }
      continue;
    }
    if (quote) {
      if (char === quote && next === quote) index += 1;
      else if (char === quote) quote = null;
      continue;
    }
    if (char === "-" && next === "-") {
      lineComment = true;
      index += 1;
      continue;
    }
    if (char === "/" && next === "*") {
      blockComment = true;
      index += 1;
      continue;
    }
    if (char === "'" || char === '"' || char === "`") {
      quote = char;
      continue;
    }
    if (char === "[") {
      quote = "]";
      continue;
    }
    yield index;
  }
}
function findClosingSqliteParen(sql: string, openIndex: number): number {
  let depth = 0;
  for (const index of sqliteCodeIndexes(sql, openIndex)) {
    if (sql[index] === "(") depth += 1;
    else if (sql[index] === ")" && --depth === 0) return index;
  }
  return -1;
}

function extractSqliteCheckConstraints(
  sql: string,
): Array<{ name?: string; expression: string }> {
  const checks: Array<{ name?: string; expression: string }> = [];
  let lastCloseIndex = -1;
  for (const index of sqliteCodeIndexes(sql, 0)) {
    if (
      index <= lastCloseIndex ||
      sql.slice(index, index + 5).toUpperCase() !== "CHECK" ||
      /[\w$]/.test(sql[index - 1] ?? "") ||
      /[\w$]/.test(sql[index + 5] ?? "")
    ) {
      continue;
    }
    const openIndex = sql.indexOf("(", index + 5);
    if (openIndex < 0 || sql.slice(index + 5, openIndex).trim() !== "")
      continue;
    const closeIndex = findClosingSqliteParen(sql, openIndex);
    if (closeIndex < 0) continue;

    const prefix = sql.slice(0, index);
    const nameMatch =
      /\bCONSTRAINT\s+("(?:[^"]|"")+"|`(?:[^`]|``)+`|\[(?:[^\]]|\]\])+\]|[^\s(),]+)\s*$/i.exec(
        prefix,
      );
    const rawName = nameMatch?.[1];
    const name = rawName
      ? (rawName[0] === '"' || rawName[0] === "`" || rawName[0] === "["
          ? rawName.slice(1, -1)
          : rawName
        )
          .replace(/""/g, '"')
          .replace(/``/g, "`")
          .replace(/\]\]/g, "]")
      : undefined;
    checks.push({
      ...(name ? { name } : {}),
      expression: sql.slice(openIndex + 1, closeIndex).trim(),
    });
    lastCloseIndex = closeIndex;
  }
  return checks;
}

function sqliteDeclaredTypeBase(typeName: string): string {
  return typeName.toUpperCase().trim().split("(")[0].trim();
}
/**
 * Types that hold bytes in other databases. SQLite gives them NUMERIC affinity,
 * and such a column can also hold text and numbers, so only input written as
 * 0x… becomes bytes. GUID and UNIQUEIDENTIFIER are left out: they often hold
 * text.
 */
const SQLITE_BYTE_TYPES = new Set([
  "BINARY",
  "BINARY VARYING",
  "BYTEA",
  "BYTES",
  "GEOGRAPHY",
  "GEOMETRY",
  "IMAGE",
  "LONG RAW",
  "RAW",
  "VARBINARY",
]);
function isSqliteByteType(typeName: string): boolean {
  return SQLITE_BYTE_TYPES.has(sqliteDeclaredTypeBase(typeName));
}
const SQLITE_HEX_INPUT = /^(?:0x|\\x)[0-9a-f]*$/i;
function parseSqliteHexInput(value: string): Uint8Array | null {
  return SQLITE_HEX_INPUT.test(value) && value.length % 2 === 0
    ? parseHexToBuffer(value)
    : null;
}
type SqliteStorage = "integer" | "real" | "text" | "blob";
const SQLITE_STORAGE: Record<string, SqliteStorage | undefined> = {
  i: "integer",
  r: "real",
  t: "text",
  b: "blob",
};
/** The storage type a shown value has unless the page says otherwise. */
function sqliteExpectedStorage(
  column: ColumnTypeMeta,
  shown: unknown,
): SqliteStorage {
  const float = column.category === "float" && !column.sqliteUntyped;
  if (typeof shown === "boolean") return "integer";
  if (typeof shown === "number") {
    return !float && Number.isSafeInteger(shown) ? "integer" : "real";
  }
  if (typeof shown !== "string") return "text";
  if (column.category === "binary" || isSqliteByteType(column.nativeType)) {
    return /^0x(?:[0-9a-f]{2})*$/.test(shown) ? "blob" : "text";
  }
  if (float) return /^-?Infinity$/.test(shown) ? "real" : "text";
  return (column.category === "integer" || column.category === "decimal") &&
    /^-?\d{16,19}$/.test(shown)
    ? "integer"
    : "text";
}
function classifySql(sql: string): SqlStatementKind {
  const start = skipSqlTrivia(sql, 0);
  const leadingKeyword = readSqlKeyword(sql, start);
  if (!leadingKeyword) return "dml";
  if (leadingKeyword.keyword === "WITH") {
    const mainKeyword = sqliteWithMainKeyword(sql, leadingKeyword.next);
    return mainKeyword && SQLITE_SELECT_STARTERS.has(mainKeyword)
      ? "select"
      : "dml";
  }
  return SQLITE_SELECT_STARTERS.has(leadingKeyword.keyword) ? "select" : "dml";
}
function isSQLiteDmlStatement(sql: string): boolean {
  const leadingKeyword = readSqlKeyword(sql, 0);
  const keyword =
    leadingKeyword?.keyword === "WITH"
      ? sqliteWithMainKeyword(sql, leadingKeyword.next)
      : leadingKeyword?.keyword;
  return keyword !== undefined && SQLITE_DML_STARTERS.has(keyword);
}
function sqliteFailedStatementKept(
  sql: string,
  error: unknown,
  reachesOtherWork: (table: string, update: boolean) => boolean,
): "yes" | "unknown" {
  let tokens: SqlCapToken[];
  try {
    tokens = scanSqlForCap(sql, "sqlite");
  } catch {
    return "unknown";
  }
  const words = tokens.map((token) =>
    token.kind === "word" ? token.text.toUpperCase() : "",
  );
  const code = Reflect.get(Object(error), "code");
  if (
    !/^(INSERT|UPDATE)$/.test(words[0] ?? "") ||
    words[1] !== "OR" ||
    words[2] !== "FAIL" ||
    (words[0] === "INSERT" && words[3] !== "INTO") ||
    typeof code !== "string" ||
    !/^SQLITE_CONSTRAINT_(UNIQUE|PRIMARYKEY|NOTNULL|CHECK|ROWID)$/.test(code) ||
    words.some(
      (word, index) => word === "ON" && words[index + 1] === "CONFLICT",
    )
  ) {
    return "unknown";
  }
  let index = words[0] === "INSERT" ? 4 : 3;
  if (tokens[index + 1]?.text === ".") {
    if (sqliteNameOf(tokens[index]) === undefined) return "unknown";
    index += 2;
  }
  const table = sqliteNameOf(tokens[index]);
  if (table === undefined) return "unknown";
  try {
    return reachesOtherWork(table, words[0] === "UPDATE") ? "unknown" : "yes";
  } catch {
    return "unknown";
  }
}

function sqliteDmlTarget(
  sql: string,
): { schema?: string; table: string } | undefined {
  let tokens: SqlCapToken[];
  try {
    tokens = scanSqlForCap(sql, "sqlite");
  } catch {
    return undefined;
  }
  const word = (index: number) => {
    const token = tokens[index];
    return token?.kind === "word" ? token.text.toUpperCase() : "";
  };
  const isHead = (index: number) =>
    /^(INSERT|REPLACE|UPDATE|DELETE)$/.test(word(index));
  let index = 0;
  if (word(0) === "WITH") {
    index = tokens.findIndex(
      (token, at) => at > 0 && token.depth === 0 && isHead(at),
    );
  }
  if (index < 0 || !isHead(index)) return undefined;
  const head = word(index++);
  if ((head === "INSERT" || head === "UPDATE") && word(index) === "OR")
    index += 2;
  if (head === "INSERT" || head === "REPLACE") {
    if (word(index++) !== "INTO") return undefined;
  } else if (head === "DELETE" && word(index++) !== "FROM") {
    return undefined;
  }
  const first = sqliteNameOf(tokens[index]);
  if (first === undefined) return undefined;
  if (tokens[index + 1]?.text !== ".") return { table: first };
  const table = sqliteNameOf(tokens[index + 2]);
  return table === undefined ? undefined : { schema: first, table };
}

function sqliteFoldCase(name: string): string {
  return name.replace(/[A-Z]/g, (char) => char.toLowerCase());
}

const SQLITE_PERSISTENT_PRAGMAS = new Set([
  "application_id",
  "user_version",
  "schema_version",
  "journal_mode",
  "page_size",
  "auto_vacuum",
  "encoding",
]);

function isSqlitePersistentPragma(sql: string): boolean {
  let tokens: SqlCapToken[];
  try {
    tokens = scanSqlForCap(sql, "sqlite");
  } catch {
    return readSqlKeyword(sql, 0)?.keyword === "PRAGMA";
  }
  if (tokens[0]?.kind !== "word" || sqliteFoldCase(tokens[0].text) !== "pragma")
    return false;
  const index = tokens[2]?.text === "." ? 3 : 1;
  const name = sqliteFoldCase(sqliteNameOf(tokens[index]) ?? "");
  if (name === "optimize") return true;
  const next = tokens[index + 1]?.text;
  return SQLITE_PERSISTENT_PRAGMAS.has(name) && (next === "=" || next === "(");
}

function sqliteSavepointOf(sql: string): string | null | undefined {
  let tokens: SqlCapToken[];
  try {
    tokens = scanSqlForCap(sql, "sqlite").filter(
      (token) => token.kind !== "symbol",
    );
  } catch {
    return undefined;
  }
  const words = tokens.map((token) =>
    token.kind === "word" ? sqliteFoldCase(token.text) : "",
  );
  let index = 1;
  if (words[0] === "rollback") {
    if (words[index] === "transaction") index++;
    if (index === tokens.length) return null;
    if (words[index] !== "to") return undefined;
    index++;
  }
  if (
    words[0] !== "savepoint" &&
    words[index] === "savepoint" &&
    tokens.length === index + 2
  ) {
    index++;
  }
  if (tokens.length !== index + 1) return undefined;
  const name = sqliteNameOf(tokens[index]);
  return name === undefined ? undefined : sqliteFoldCase(name);
}
function skipSqlTrivia(sql: string, start: number): number {
  let index = start;
  while (index < sql.length) {
    if (/\s/.test(sql[index])) {
      index++;
      continue;
    }
    if (sql[index] === "-" && sql[index + 1] === "-") {
      index += 2;
      while (index < sql.length && sql[index] !== "\n") {
        index++;
      }
      continue;
    }
    if (sql[index] === "/" && sql[index + 1] === "*") {
      index += 2;
      while (index < sql.length) {
        if (sql[index] === "*" && sql[index + 1] === "/") {
          index += 2;
          break;
        }
        index++;
      }
      continue;
    }
    break;
  }
  return index;
}
function readSqlKeyword(
  sql: string,
  start: number,
): {
  keyword: string;
  next: number;
} | null {
  const index = skipSqlTrivia(sql, start);
  const match = /^[A-Za-z_][A-Za-z0-9_]*/.exec(sql.slice(index));
  if (!match) return null;
  return {
    keyword: match[0].toUpperCase(),
    next: index + match[0].length,
  };
}
function nextSqlKeyword(
  sql: string,
  start: number,
): {
  keyword: string;
  next: number;
} | null {
  let index = start;
  while (index < sql.length) {
    index = skipSqlTrivia(sql, index);
    if (index >= sql.length) return null;
    const current = sql[index];
    if (isSqlQuoteOpener(current)) {
      index = skipQuotedSql(sql, index);
      continue;
    }
    const keyword = readSqlKeyword(sql, index);
    if (keyword) return keyword;
    index++;
  }
  return null;
}
function isSqlQuoteOpener(char: string | undefined): boolean {
  return char === '"' || char === "'" || char === "`" || char === "[";
}
function skipQuotedSql(sql: string, start: number): number {
  const opener = sql[start];
  const closer = opener === "[" ? "]" : opener;
  let index = start + 1;
  while (index < sql.length) {
    const current = sql[index];
    if (current === closer) {
      if (closer !== "]" && sql[index + 1] === closer) {
        index += 2;
        continue;
      }
      return index + 1;
    }
    index++;
  }
  return sql.length;
}
function skipBalancedParens(sql: string, start: number): number {
  if (sql[start] !== "(") return start;
  let depth = 0;
  let index = start;
  while (index < sql.length) {
    const current = sql[index];
    if (isSqlQuoteOpener(current)) {
      index = skipQuotedSql(sql, index);
      continue;
    }
    if (current === "-" && sql[index + 1] === "-") {
      index = skipSqlTrivia(sql, index);
      continue;
    }
    if (current === "/" && sql[index + 1] === "*") {
      index = skipSqlTrivia(sql, index);
      continue;
    }
    if (current === "(") {
      depth++;
    } else if (current === ")") {
      depth--;
      if (depth === 0) {
        return index + 1;
      }
    }
    index++;
  }
  return sql.length;
}
function skipSqlIdentifier(sql: string, start: number): number {
  const index = skipSqlTrivia(sql, start);
  const current = sql[index];
  if (isSqlQuoteOpener(current)) {
    return skipQuotedSql(sql, index);
  }
  const match = /^[A-Za-z_][A-Za-z0-9_]*/.exec(sql.slice(index));
  return match ? index + match[0].length : index;
}
function parseSqliteTriggerHeader(
  sql: string,
): Pick<import("./types").TriggerMeta, "timing" | "events"> {
  const unknown = () => ({
    timing: "unknown" as const,
    events: ["unknown" as const],
  });
  let token = readSqlKeyword(sql, 0);
  if (token?.keyword !== "CREATE") return unknown();
  token = readSqlKeyword(sql, token.next);
  if (token?.keyword === "TEMP" || token?.keyword === "TEMPORARY")
    token = readSqlKeyword(sql, token.next);
  if (token?.keyword !== "TRIGGER") return unknown();
  let index = token.next;
  const ifToken = readSqlKeyword(sql, index);
  const notToken = ifToken && readSqlKeyword(sql, ifToken.next);
  const existsToken = notToken && readSqlKeyword(sql, notToken.next);
  if (
    ifToken?.keyword === "IF" &&
    notToken?.keyword === "NOT" &&
    existsToken?.keyword === "EXISTS"
  )
    index = existsToken.next;
  const skipName = (start: number) => {
    const nameStart = skipSqlTrivia(sql, start);
    if (/["'`[]/.test(sql[nameStart] ?? "")) {
      return skipQuotedSql(sql, nameStart);
    }
    const match = /^[A-Za-z_\u0080-\uffff][A-Za-z0-9_$\u0080-\uffff]*/.exec(
      sql.slice(nameStart),
    );
    return nameStart + (match?.[0].length ?? 0);
  };
  index = skipName(index);
  const dot = skipSqlTrivia(sql, index);
  if (sql[dot] === ".") index = skipName(dot + 1);
  let timing: import("./types").TriggerMeta["timing"] = "before";
  token = readSqlKeyword(sql, index);
  if (token?.keyword === "BEFORE" || token?.keyword === "AFTER") {
    timing = token.keyword === "BEFORE" ? "before" : "after";
    token = readSqlKeyword(sql, token.next);
  } else if (token?.keyword === "INSTEAD") {
    token = readSqlKeyword(sql, token.next);
    if (token?.keyword !== "OF") return unknown();
    timing = "instead_of";
    token = readSqlKeyword(sql, token.next);
  }
  const event = token?.keyword.toLowerCase();
  if (event !== "delete" && event !== "insert" && event !== "update")
    return unknown();
  return { timing, events: [event] };
}
function sqliteColumnDefinitionName(definition: string): string | null {
  const trimmed = definition.trim();
  if (!trimmed) {
    return null;
  }
  if (/^(?:constraint|primary|unique|check|foreign)\b/i.test(trimmed)) {
    return null;
  }
  const first = trimmed[0];
  if (first === '"' || first === "`" || first === "[") {
    const closer = first === "[" ? "]" : first;
    let value = "";
    let index = 1;
    while (index < trimmed.length) {
      const current = trimmed[index];
      const next = trimmed[index + 1];
      if (current === closer) {
        if (closer !== "]" && next === closer) {
          value += closer;
          index += 2;
          continue;
        }
        return value;
      }
      value += current;
      index++;
    }
    return null;
  }
  const match = /^[A-Za-z_\u0080-\uffff][A-Za-z0-9_$\u0080-\uffff]*/.exec(
    trimmed,
  );
  return match?.[0] ?? null;
}
function sqliteAsciiLower(value: string): string {
  return value.replace(/[A-Z]/g, (char) => char.toLowerCase());
}

function isSqliteRowidTable(table?: SQLiteTableListRow): boolean {
  return table?.type === "table" && table.wr === 0;
}

function sqliteRowidPrimaryKey(
  keys: readonly SQLiteTableXInfoRow[],
  readIndexes: () => Array<{ origin: string }>,
): SQLiteTableXInfoRow | undefined {
  if (keys.length !== 1 || sqliteAsciiLower(keys[0].type) !== "integer") {
    return undefined;
  }
  return readIndexes().some(({ origin }) => origin === "pk")
    ? undefined
    : keys[0];
}
function stripSqliteComments(sql: string): string {
  let stripped = "";
  let index = 0;
  while (index < sql.length) {
    const current = sql[index];
    if (isSqlQuoteOpener(current)) {
      const end = skipQuotedSql(sql, index);
      stripped += sql.slice(index, end);
      index = end;
      continue;
    }
    if (
      (current === "-" && sql[index + 1] === "-") ||
      (current === "/" && sql[index + 1] === "*")
    ) {
      index = skipSqlTrivia(sql, index);
      stripped += " ";
      continue;
    }
    stripped += current;
    index++;
  }
  return stripped;
}
function sqliteSplitCreateDefinitions(rawCreateSql: string): string[] {
  const createSql = stripSqliteComments(rawCreateSql);
  let openParenIndex = -1;
  for (let index = 0; index < createSql.length; ) {
    const current = createSql[index];
    if (isSqlQuoteOpener(current)) {
      index = skipQuotedSql(createSql, index);
      continue;
    }
    if (current === "(") {
      openParenIndex = index;
      break;
    }
    index++;
  }
  if (openParenIndex < 0) {
    return [];
  }
  const closeParenIndex = skipBalancedParens(createSql, openParenIndex) - 1;
  if (closeParenIndex <= openParenIndex) {
    return [];
  }
  const body = createSql.slice(openParenIndex + 1, closeParenIndex);
  const definitions: string[] = [];
  let depth = 0;
  let start = 0;
  let index = 0;
  while (index < body.length) {
    const current = body[index];
    if (isSqlQuoteOpener(current)) {
      index = skipQuotedSql(body, index);
      continue;
    }
    if (current === "(") {
      depth++;
      index++;
      continue;
    }
    if (current === ")") {
      depth = Math.max(0, depth - 1);
      index++;
      continue;
    }
    if (current === "," && depth === 0) {
      const definition = body.slice(start, index).trim();
      if (definition) {
        definitions.push(definition);
      }
      start = index + 1;
    }
    index++;
  }
  const tail = body.slice(start).trim();
  if (tail) {
    definitions.push(tail);
  }
  return definitions;
}
function sqlitePartialIndexPredicate(rawCreateSql: string): string | undefined {
  const createSql = stripSqliteComments(rawCreateSql);
  let index = 0;
  while (index < createSql.length && createSql[index] !== "(") {
    const current = createSql[index];
    if (isSqlQuoteOpener(current)) {
      index = skipQuotedSql(createSql, index);
      continue;
    }
    index++;
  }
  if (index >= createSql.length) return undefined;
  const rest = createSql.slice(skipBalancedParens(createSql, index));
  const match = /^\s*WHERE\s+([\s\S]+?)\s*;?\s*$/i.exec(rest);
  return match?.[1];
}
function sqliteGeneratedKindFromHidden(
  hidden: number,
): GeneratedKind | undefined {
  if (hidden === 2) {
    return "virtual";
  }
  if (hidden === 3) {
    return "stored";
  }
  return undefined;
}
function parseSqliteGeneratedColumns(
  createSql: string,
): Map<string, SQLiteGeneratedColumnDetail> {
  const details = new Map<string, SQLiteGeneratedColumnDetail>();
  for (const definition of sqliteSplitCreateDefinitions(createSql)) {
    const columnName = sqliteColumnDefinitionName(definition);
    if (!columnName) {
      continue;
    }
    const asMatch = /\bAS\s*\(/i.exec(definition);
    if (!asMatch) {
      continue;
    }
    const openParenIndex = definition.indexOf("(", asMatch.index);
    if (openParenIndex < 0) {
      continue;
    }
    const closeParenIndex = skipBalancedParens(definition, openParenIndex) - 1;
    if (closeParenIndex <= openParenIndex) {
      continue;
    }
    const expression = definition
      .slice(openParenIndex + 1, closeParenIndex)
      .trim();
    const suffix = definition.slice(closeParenIndex + 1);
    details.set(sqliteAsciiLower(columnName), {
      expression: expression || undefined,
      generatedKind: /\bSTORED\b/i.test(suffix)
        ? "stored"
        : /\bVIRTUAL\b/i.test(suffix)
          ? "virtual"
          : undefined,
    });
  }
  return details;
}
function sqliteWithMainKeyword(sql: string, start: number): string | undefined {
  let index = skipSqlTrivia(sql, start);
  const maybeRecursive = readSqlKeyword(sql, index);
  if (maybeRecursive?.keyword === "RECURSIVE") {
    index = maybeRecursive.next;
  }
  while (index < sql.length) {
    index = skipSqlIdentifier(sql, index);
    if (index >= sql.length) return undefined;
    index = skipSqlTrivia(sql, index);
    if (sql[index] === "(") {
      index = skipBalancedParens(sql, index);
      index = skipSqlTrivia(sql, index);
    }
    const asKeyword = readSqlKeyword(sql, index);
    if (asKeyword?.keyword !== "AS") return undefined;
    index = skipSqlTrivia(sql, asKeyword.next);
    const materializedKeyword = readSqlKeyword(sql, index);
    if (materializedKeyword?.keyword === "NOT") {
      const nextKeyword = readSqlKeyword(sql, materializedKeyword.next);
      if (nextKeyword?.keyword === "MATERIALIZED") {
        index = skipSqlTrivia(sql, nextKeyword.next);
      }
    } else if (materializedKeyword?.keyword === "MATERIALIZED") {
      index = skipSqlTrivia(sql, materializedKeyword.next);
    }
    if (sql[index] !== "(") return undefined;
    index = skipBalancedParens(sql, index);
    index = skipSqlTrivia(sql, index);
    if (sql[index] === ",") {
      index++;
      continue;
    }
    break;
  }
  return readSqlKeyword(sql, index)?.keyword;
}
function canSQLiteStatementReturnRows(sql: string): boolean {
  let keyword = nextSqlKeyword(sql, 0);
  while (keyword) {
    if (keyword.keyword === "RETURNING") {
      return true;
    }
    keyword = nextSqlKeyword(sql, keyword.next);
  }
  return false;
}
function normalizeSqliteTimeLiteral(value: string): string | null {
  const trimmed = value.trim();
  const match = SQLITE_TIME_LITERAL_RE.exec(trimmed);
  if (!match) return null;
  const hours = Number(match[1]);
  const minutes = Number(match[2]);
  const seconds = Number(match[3] ?? "00");
  if (
    hours > 24 ||
    minutes > 59 ||
    seconds > 59 ||
    Number(match[5] ?? 0) > 14 ||
    Number(match[6] ?? 0) > 59
  )
    return null;
  return match[3] ? trimmed : `${trimmed.slice(0, 5)}:00${trimmed.slice(5)}`;
}
function sqliteTimeKeyExpression(column: string): string {
  return `COALESCE(RAPIDB_TIME_KEY(${column}), RAPIDB_TIME_KEY(TIME(${column})))`;
}
function normalizeSqliteDatetimeLiteral(value: string): string | null {
  const trimmed = value.trim().replace(/ ([+-]\d{2}:\d{2})$/, "$1");
  if (!SQLITE_DATETIME_LITERAL_RE.test(trimmed)) return null;
  const normalized = trimmed.replace("T", " ");
  const match =
    /^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?(?: ?(?:Z|[+-](\d{2}):(\d{2})))?$/i.exec(
      normalized,
    );
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (month < 1 || month > 12 || day < 1) return null;
  const leapYear = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const daysInMonth = [
    31,
    leapYear ? 29 : 28,
    31,
    30,
    31,
    30,
    31,
    31,
    30,
    31,
    30,
    31,
  ];
  if (day > daysInMonth[month - 1]) return null;
  const hours = Number(match[4]);
  const minutes = Number(match[5]);
  const seconds = Number(match[6] ?? "00");
  if (hours > 24 || minutes > 59 || seconds > 59) return null;
  const offsetHours = Number(match[7] ?? "00");
  const offsetMinutes = Number(match[8] ?? "00");
  if (offsetHours > 14 || offsetMinutes > 59) return null;
  return normalized;
}
function sqliteDatetimeKeyExpression(column: string): string {
  return `COALESCE(RAPIDB_DATETIME_KEY(${column}), RAPIDB_DATETIME_KEY(DATETIME(${column})))`;
}
const SQLITE_TEMPORAL_FILTERS = {
  time: {
    normalizeLiteral: normalizeSqliteTimeLiteral,
    columnKey: sqliteTimeKeyExpression,
    operandKey: "RAPIDB_TIME_KEY(?)",
  },
  datetime: {
    normalizeLiteral: normalizeSqliteDatetimeLiteral,
    columnKey: sqliteDatetimeKeyExpression,
    operandKey: "RAPIDB_DATETIME_KEY(?)",
  },
};
export function isSqliteStoredTextTemporalOperand(
  category: "date" | "time" | "datetime",
  value: string,
): boolean {
  if (category === "date") return !looksLikeDateInput(value);
  return SQLITE_TEMPORAL_FILTERS[category].normalizeLiteral(value) === null;
}
function splitSqliteDecimalOperands(
  operator: FilterOperator,
  value: string,
): { numeric: string[]; text: string[] } {
  const parts = operator === "in" ? splitSqlFilterList(value) : [value.trim()];
  const text = parts.filter(
    (part) => part !== "" && normalizeNumericToken(part) === null,
  );
  return {
    numeric: parts.filter((part) => !text.includes(part)),
    text,
  };
}
function isSqliteTextInTemporalList(
  category: "date" | "time" | "datetime",
  value: string,
): boolean {
  return category === "time"
    ? !/^\d{1,2}:\d{2}/.test(value.trim())
    : !looksLikeDateInput(value);
}
function sqliteTemporalInCondition(
  category: "date" | "time" | "datetime",
  column: string,
  columnKey: string,
  operandKey: string,
  parts: readonly string[],
  bind: (part: string) => unknown[],
): FilterConditionResult {
  const text = parts.filter((part) =>
    isSqliteTextInTemporalList(category, part),
  );
  const temporal = parts.filter(
    (part) => !isSqliteTextInTemporalList(category, part),
  );
  const clauses: string[] = [];
  const params: unknown[] = [];
  if (temporal.length > 0) {
    clauses.push(
      `${columnKey} IN (${temporal.map(() => operandKey).join(", ")})`,
    );
    params.push(...temporal.flatMap(bind));
  }
  if (text.length > 0) {
    clauses.push(`${column} IN (${text.map(() => "?").join(", ")})`);
    params.push(...text);
  }
  return {
    sql: clauses.length === 1 ? clauses[0] : `(${clauses.join(" OR ")})`,
    params,
  };
}
function sqliteDateKeyExpression(value: string): string {
  return `COALESCE(RAPIDB_DATE_KEY(${value}), RAPIDB_DATE_KEY(DATETIME(${value})))`;
}
function parseSqliteBlobDisplayValue(val: string): Uint8Array | null {
  try {
    const parsed: unknown = JSON.parse(val.trim());
    if (Array.isArray(parsed)) {
      if (
        parsed.length > 0 &&
        parsed.every(
          (v) =>
            typeof v === "number" && Number.isInteger(v) && v >= 0 && v <= 255,
        )
      ) {
        return new Uint8Array(parsed as number[]);
      }
      return null;
    }
    if (parsed !== null && typeof parsed === "object") {
      const entries = Object.entries(parsed as Record<string, unknown>);
      if (
        entries.length > 0 &&
        entries.every(
          ([k, v]) =>
            /^\d+$/.test(k) &&
            typeof v === "number" &&
            Number.isInteger(v) &&
            v >= 0 &&
            v <= 255,
        )
      ) {
        const maxIdx = Math.max(...entries.map(([k]) => Number(k)));
        const bytes = new Uint8Array(maxIdx + 1);
        for (const [k, v] of entries) {
          bytes[Number(k)] = v as number;
        }
        return bytes;
      }
    }
    return null;
  } catch {
    return null;
  }
}
function invalidSqliteTemporalFilterError(
  columnName: string,
  typeName: "time" | "datetime",
): Error {
  return markRequestRefusal(
    new Error(
      `[RapiDB Filter] Column ${columnName} expects a valid ${typeName} value.`,
    ),
  );
}
function quoteSqliteIdentifier(identifier: string): string {
  return `"${identifier.replace(/"/g, '""')}"`;
}

const SQLITE_OPEN_ATTEMPTS = 3;

/** The path of the main database file; empty for a database in memory. */
function sqliteMainFile(db: SQLiteDatabase): string {
  const list = db.all("PRAGMA database_list") as SQLiteDatabaseListRow[];
  return list.find(({ name }) => name === "main")?.file ?? "";
}

class SQLiteRollbackFailure extends AggregateError {
  constructor(operationError: unknown, rollbackError: unknown) {
    super(
      [operationError, rollbackError],
      `${operationError instanceof Error ? operationError.message : String(operationError)}. SQLite operation and rollback both failed; the connection session is unsafe.`,
    );
    this.name = "SQLiteRollbackFailure";
  }
}

export class SQLiteCoreDriver extends BaseDBDriver {
  protected override getQueryEditorSqlDialect() {
    return "sqlite" as const;
  }

  protected override getQuestionMarkPlaceholderOptions() {
    return { backslashEscapes: false };
  }

  /** A REAL infinity is bound as a JS number; SQLite reads 9e999 as Inf. */
  protected override formatPreviewSqlLiteral(value: unknown): string {
    if (value === Number.POSITIVE_INFINITY) return "9e999";
    if (value === Number.NEGATIVE_INFINITY) return "-9e999";
    return super.formatPreviewSqlLiteral(value);
  }

  private db: SQLiteDatabase | null = null;
  private readonly attachmentGenerations = new Map<
    string,
    {
      generation: string;
      file: string | null;
      /** `false`: SQLite has another file open than the one at the path. */
      openedFile?: string | false;
    }
  >();
  private openedFile?: { path: string; file: string };
  private readonly config: SQLiteWorkerConfig;
  constructor(
    config: SQLiteWorkerConfig,
    timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
    private readonly runtimeTargets?: readonly string[],
    private readonly managedRuntimePackage?: string,
  ) {
    super(timeoutSettingsProvider);
    this.config = config;
  }
  async connect(beforeOpen?: () => void): Promise<void> {
    if (!this.config.filePath) {
      throw new Error("[RapiDB] SQLite requires a filePath");
    }
    if (this.db !== null) {
      try {
        this.db.close();
      } catch {}
      this.db = null;
    }
    this.attachmentGenerations.clear();
    this.openedFile = undefined;
    this.db = await this.openCurrentFile(this.config.filePath, beforeOpen);
  }
  /**
   * Opening can wait for a lock, and the file can be replaced meanwhile. The
   * handle is then on the old file but shares the -wal and -shm names with the
   * new one, so it must not be used: the current file is opened instead.
   */
  private async openCurrentFile(
    filePath: string,
    beforeOpen?: () => void,
  ): Promise<SQLiteDatabase> {
    for (let attempt = 1; ; attempt++) {
      const before = sqliteFileSnapshot(filePath);
      const filesBefore = openFiles();
      const db = await openSQLiteDatabase(
        {
          filePath,
          readOnly: this.config.readOnly,
          expectedFileIdentity: this.config.expectedFileIdentity,
          // Never puts an empty database in the place of one that just left.
          fileMustExist: attempt > 1 || Boolean(before),
        },
        this.runtimeTargets,
        this.managedRuntimePackage,
        beforeOpen,
      );
      const after = sqliteFileSnapshot(filePath);
      if (before && before.file === after?.file) {
        this.openedFile = { path: filePath, file: after.file };
        return db;
      }
      if (before && before.size > 0n && after?.size === 0n) {
        db.close();
        throw new Error(
          "[RapiDB] The SQLite file was deleted, moved or replaced by an empty one while it was being opened. An empty file is now at its path. Put your file back before you connect again.",
        );
      }
      // SQLite resolves the path itself, for example without outer spaces.
      const path = after ? filePath : sqliteMainFile(db);
      const file = path ? sqliteOpenedFile(path, filesBefore) : undefined;
      if (file !== false) {
        if (path && file) this.openedFile = { path, file };
        return db;
      }
      db.close();
      if (attempt === SQLITE_OPEN_ATTEMPTS)
        throw new Error(
          "[RapiDB] The SQLite file was replaced, deleted or moved while it was being opened. Nothing was changed. Connect again to open the current file.",
        );
    }
  }
  fileChange(): ReturnType<typeof sqliteFileChange> {
    return (
      this.openedFile &&
      sqliteFileChange(this.openedFile.path, this.openedFile.file)
    );
  }
  /**
   * Refuses to work on a file that, for example, a backup has replaced. The
   * open connection can hold the last copy of the old data, so it can still be
   * saved, and read as long as no other file is at the path.
   */
  assertFileInPlace(use: "read" | "copy" | "write"): void {
    if (use === "copy") return;
    const change = this.fileChange();
    if (!change || (change === "missing" && use === "read")) return;
    const error = new MutationNotExecutedError(
      change === "replaced"
        ? "[RapiDB] Another file is now at the path of this SQLite database, and this connection still has the old one open. Nothing was sent. Disconnect and connect again to open the current file. If you need the old data, save it first with VACUUM INTO '/full/path/new-file.db'."
        : "[RapiDB] The file of this SQLite database was deleted or moved while it was open. Nothing was sent. Put the file back, or save the data with VACUUM INTO '/full/path/new-file.db' before you disconnect: the data of a deleted file is then gone.",
    );
    markQueryNotSent(error);
    throw error;
  }
  private requireDb(): SQLiteDatabase {
    if (!this.db?.isOpen) {
      throw new Error("[RapiDB] SQLite connection is not open");
    }
    return this.db;
  }
  private listAttachedDatabases(): SQLiteDatabaseListRow[] {
    return this.requireDb().all(
      "PRAGMA database_list",
    ) as SQLiteDatabaseListRow[];
  }
  private trackAttachmentChanges<T>(sql: string, execute: () => T): T {
    let start = skipSqlTrivia(sql, 0);
    while (sql[start] === ";") start = skipSqlTrivia(sql, start + 1);
    const keyword = readSqlKeyword(sql, start)?.keyword;
    if (
      keyword !== "ATTACH" &&
      keyword !== "DETACH" &&
      keyword !== "PRAGMA" &&
      keyword !== "EXPLAIN"
    )
      return execute();
    const filesBefore = keyword === "ATTACH" ? openFiles() : undefined;
    try {
      return execute();
    } finally {
      this.syncAttachmentGenerations(filesBefore);
    }
  }
  /**
   * ATTACH can wait for a lock, and the file can be replaced meanwhile. Only
   * the files open before it show which one SQLite opened.
   */
  private syncAttachmentGenerations(filesBefore?: OpenFiles): void {
    const current = new Set<string>();
    for (const { name, file } of this.listAttachedDatabases()) {
      const key = sqliteAsciiLower(name);
      if (key === "main") continue;
      current.add(key);
      const existing = this.attachmentGenerations.get(key);
      if (!existing || existing.file !== file) {
        this.attachmentGenerations.set(key, {
          file,
          generation: randomUUID(),
          openedFile: file
            ? sqliteOpenedFile(file, filesBefore ?? openFiles())
            : undefined,
        });
      }
    }
    for (const key of this.attachmentGenerations.keys()) {
      if (!current.has(key)) this.attachmentGenerations.delete(key);
    }
  }
  async getSQLiteAttachmentTarget(
    schema: string,
  ): Promise<SQLiteAttachmentTarget> {
    this.syncAttachmentGenerations();
    const key = sqliteAsciiLower(schema);
    const attachment = this.attachmentGenerations.get(key);
    if (!attachment)
      throw new MutationNotExecutedError(SQLITE_ATTACHMENT_CHANGED);
    return { schema: key, generation: attachment.generation };
  }
  private assertSQLiteAttachmentTarget(
    target: SQLiteAttachmentTarget | undefined,
    use: "read" | "write",
  ): void {
    if (!target) return;
    this.syncAttachmentGenerations();
    const attachment = this.attachmentGenerations.get(target.schema);
    if (attachment?.generation !== target.generation) {
      throw new MutationNotExecutedError(SQLITE_ATTACHMENT_CHANGED);
    }
    if (use === "write" && attachment.openedFile === false)
      throw new MutationNotExecutedError(SQLITE_ATTACHMENT_FILE_UNVERIFIED);
    if (this.attachmentFileLeft(target))
      throw new MutationNotExecutedError(SQLITE_ATTACHMENT_FILE_LEFT);
  }
  private attachmentFileLeft(target?: SQLiteAttachmentTarget): boolean {
    const attachment = target && this.attachmentGenerations.get(target.schema);
    return (
      !!attachment?.file &&
      !!attachment.openedFile &&
      sqliteFileChange(attachment.file, attachment.openedFile) !== undefined
    );
  }
  /**
   * Commits a write to an attached database only while its file is in place: a
   * write can wait for a lock, and the file can be replaced meanwhile.
   */
  private commitAttachmentWrite(
    target: SQLiteAttachmentTarget | undefined,
    commit: () => void,
  ): void {
    if (this.attachmentFileLeft(target))
      throw new Error(SQLITE_ATTACHMENT_FILE_LEFT_BEFORE_COMMIT);
    commit();
    if (this.attachmentFileLeft(target))
      throw new SQLiteFileLeftError(SQLITE_ATTACHMENT_FILE_LEFT_AFTER_COMMIT);
  }
  private resolveSqliteSchema(database: string, schema: string): string {
    const available = new Map(
      this.listAttachedDatabases()
        .map((entry) => entry.name)
        .filter(
          (name): name is string => typeof name === "string" && name.length > 0,
        )
        .map((name) => [sqliteAsciiLower(name), name]),
    );
    available.set("temp", available.get("temp") ?? "temp");
    const lookup = (name: string) =>
      available.get(sqliteAsciiLower(name)) ??
      available.get(sqliteAsciiLower(name.trim()));
    if (schema) {
      const resolved = lookup(schema);
      if (resolved) return resolved;
      if (schema.trim()) {
        throw new Error(
          `[RapiDB] SQLite schema "${schema}" is not attached to this connection`,
        );
      }
    }
    return (database?.trim() && lookup(database)) || "main";
  }
  private readTableMetadata(
    database: string,
    schema: string,
    table: string,
  ): SQLiteTableMetadata {
    const db = this.requireDb();
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const safeName = table.replace(/"/g, '""');
    let rows = (
      db.all(
        `PRAGMA ${quoteSqliteIdentifier(sqliteSchema)}.table_xinfo("${safeName}")`,
      ) as unknown as SQLiteTableXInfoRow[]
    ).filter((row) => row.hidden !== 1);
    const tableInfo = (database: string, tableName: string) =>
      db.get(
        `PRAGMA ${quoteSqliteIdentifier(database)}.table_list(${quoteSqliteIdentifier(tableName)})`,
      ) as SQLiteTableListRow | undefined;
    const info = tableInfo(sqliteSchema, table);
    if (info?.type === "view") {
      try {
        const origins = db.columnOrigins(
          `SELECT * FROM ${quoteSqliteIdentifier(sqliteSchema)}.${quoteSqliteIdentifier(table)}`,
        );
        if (origins.length === rows.length) {
          rows = rows.map((row, index) => {
            const { type, database, table, column } = origins[index];
            if (!database || !table || !column) return row;
            const strictAny =
              type?.trim().toUpperCase() === "ANY" &&
              tableInfo(database, table)?.strict === 1;
            return { ...row, type: type ?? "", strictAny };
          });
        }
      } catch {}
    } else if (info?.strict === 1) {
      rows = rows.map((row) => ({
        ...row,
        strictAny: row.type.trim().toUpperCase() === "ANY",
      }));
    }
    const fkRows = db.all(
      `PRAGMA ${quoteSqliteIdentifier(sqliteSchema)}.foreign_key_list("${safeName}")`,
    ) as {
      from: string;
    }[];
    const autoIncrementColumns = new Set<string>();
    let createSql = "";
    try {
      const master = db.all(
        `SELECT sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type='table' AND name=?`,
        [table],
      ) as {
        sql: string;
      }[];
      createSql = master[0]?.sql ?? "";
      for (const definition of sqliteSplitCreateDefinitions(createSql)) {
        const columnName = sqliteColumnDefinitionName(definition);
        if (!columnName) continue;
        const nameEnd = /^["`[]/.test(definition)
          ? skipQuotedSql(definition, 0)
          : columnName.length;
        if (
          /^\s*INTEGER\b[^,)]*\bPRIMARY\s+KEY\b[^,)]*\bAUTOINCREMENT\b/i.test(
            definition.slice(nameEnd),
          )
        )
          autoIncrementColumns.add(sqliteAsciiLower(columnName));
      }
    } catch {}
    const generatedColumns = parseSqliteGeneratedColumns(createSql);
    for (const row of rows) {
      const generatedKind = sqliteGeneratedKindFromHidden(row.hidden);
      if (!generatedKind) {
        continue;
      }
      const key = sqliteAsciiLower(row.name);
      const detail = generatedColumns.get(key) ?? {};
      generatedColumns.set(key, {
        ...detail,
        generatedKind: detail.generatedKind ?? generatedKind,
      });
    }
    return {
      schema: sqliteSchema,
      rows,
      foreignKeyColumns: new Set(
        fkRows.map((row) => sqliteAsciiLower(row.from)),
      ),
      autoIncrementColumns,
      generatedColumns,
    };
  }
  private toColumnMeta(
    row: SQLiteTableXInfoRow,
    metadata: SQLiteTableMetadata,
  ): ColumnMeta {
    const generatedDetail = metadata.generatedColumns.get(
      sqliteAsciiLower(row.name),
    );
    const isComputed = generatedDetail !== undefined;
    const defaultValue = !isComputed
      ? (row.dflt_value ?? undefined)
      : undefined;
    return {
      name: row.name,
      type: row.type.toLowerCase() || "text",
      nullable: row.notnull === 0,
      defaultValue,
      identityGeneration: metadata.autoIncrementColumns.has(
        sqliteAsciiLower(row.name),
      )
        ? "auto_increment"
        : undefined,
      isComputed,
      computedExpression: generatedDetail?.expression,
      generatedKind: generatedDetail?.generatedKind,
      isPersisted:
        generatedDetail?.generatedKind === undefined
          ? undefined
          : generatedDetail.generatedKind === "stored",
      isPrimaryKey: row.pk > 0,
      primaryKeyOrdinal: row.pk > 0 ? row.pk : undefined,
      isForeignKey: metadata.foreignKeyColumns.has(sqliteAsciiLower(row.name)),
    };
  }
  async disconnect(): Promise<void> {
    this.db?.close();
    this.db = null;
    this.attachmentGenerations.clear();
  }
  isConnected(): boolean {
    return this.db?.isOpen ?? false;
  }

  getEntityManifest(): DriverEntityManifest {
    return SQLITE_ENTITY_MANIFEST;
  }

  async listDatabases(): Promise<DatabaseInfo[]> {
    return this.listAttachedDatabases().map((database) => ({
      name: database.name,
      schemas: [],
    }));
  }
  async listSchemas(database: string): Promise<SchemaInfo[]> {
    return [{ name: this.resolveSqliteSchema(database, "") }];
  }
  async listObjects(
    database: string,
    schema: string,
    { exactName }: { exactName?: string } = {},
  ): Promise<TableInfo[]> {
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const rows = this.requireDb().all(
      `SELECT name, type
       FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master
       WHERE type IN ('table','view')
         AND name NOT LIKE 'sqlite!_%' ESCAPE '!'
         ${exactName === undefined ? "" : "AND name=?"}
       ORDER BY type DESC, name`,
      exactName === undefined ? [] : [exactName],
    ) as {
      name: string;
      type: string;
    }[];
    return rows.map((r) => ({
      schema: sqliteSchema,
      name: r.name,
      type: r.type as TableInfo["type"],
    }));
  }
  async describeTable(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    const metadata = this.readTableMetadata(database, schema, table);
    return metadata.rows.map((row) => this.toColumnMeta(row, metadata));
  }
  async describeTables(
    database: string,
    schema: string,
    tables: readonly string[],
  ) {
    // Keep PRAGMA semantics local to the worker and pay for IPC once.
    const result = new Map<string, ColumnMeta[]>();
    for (const table of tables) {
      try {
        result.set(table, await this.describeTable(database, schema, table));
      } catch {
        // A broken view is left out: the caller retries it alone and reports
        // its error, instead of describing the whole batch one by one.
      }
    }
    return result;
  }
  override async describeColumns(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    const metadata = this.readTableMetadata(database, schema, table);
    const pragma = (name: string) =>
      this.requireDb().all(
        `PRAGMA ${quoteSqliteIdentifier(metadata.schema)}.${name}(${quoteSqliteIdentifier(table)})`,
      );
    const candidate = sqliteRowidPrimaryKey(
      metadata.rows.filter(({ pk }) => pk > 0),
      () => pragma("index_list") as Array<{ origin: string }>,
    );
    const rowidAlias =
      candidate &&
      isSqliteRowidTable((pragma("table_list") as SQLiteTableListRow[])[0])
        ? candidate
        : undefined;
    return metadata.rows.map((row) => {
      const meta = this.toColumnMeta(row, metadata);
      const enriched = row.strictAny
        ? {
            ...this.enrichColumn({ ...meta, type: "text" }),
            nativeType: meta.type,
          }
        : this.enrichColumn(meta);
      const column: ColumnTypeMeta =
        row.strictAny || row.type.trim() === ""
          ? { ...enriched, sqliteUntyped: true }
          : enriched;
      return row === rowidAlias
        ? { ...column, sqliteRowidAlias: true }
        : column;
    });
  }
  async describeSQLiteAttachmentColumns(
    target: SQLiteAttachmentTarget,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    this.assertSQLiteAttachmentTarget(target, "read");
    return this.describeColumns(target.schema, target.schema, table);
  }
  readonly rowIdentityOrderIsUnique = true;
  async getTableRowIdentityOrderExpressions(
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): Promise<string[]> {
    const master = `${this.quoteIdentifier(sqliteTableSchema(database, schema))}.sqlite_master`;
    const result = await this.query(
      `SELECT type FROM ${master} WHERE type IN ('table','view') AND name = ?`,
      [table],
    );
    if (result.rows[0]?.__col_0 !== "table") {
      return [];
    }
    const columnNames = new Set(
      columns.map((column) => column.name.toLowerCase()),
    );
    const alias = ["rowid", "_rowid_", "oid"].find(
      (candidate) => !columnNames.has(candidate),
    );
    return alias ? [alias] : [];
  }
  override qualifiedTableName(
    database: string,
    schema: string,
    table: string,
  ): string {
    return super.qualifiedTableName(
      database,
      sqliteTableSchema(database, schema),
      table,
    );
  }
  async query(
    sql: string,
    params?: unknown[],
    operationContext?: QueryExecutionOptions & { deadline?: number },
  ): Promise<QueryResult> {
    const db = this.requireDb();
    const deadlineExceeded = () =>
      operationContext?.deadline !== undefined &&
      Date.now() >= operationContext.deadline;
    if (deadlineExceeded()) {
      throw new MutationNotExecutedError(
        "SQLite query deadline exceeded before execution. The query was NOT_EXECUTED (not executed).",
      );
    }
    const statements = splitSQLiteScript(sql);
    const writes = statements.some(isSQLiteDmlStatement);
    this.assertSQLiteAttachmentTarget(
      operationContext?.sqliteAttachmentTarget,
      writes ? "write" : "read",
    );
    const transactional =
      statements.length > 0 &&
      statements.every((statement) =>
        /^(?:SELECT|WITH|INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP|EXPLAIN|VALUES)\b/i.test(
          statement,
        ),
      );
    const nested = db.inTransaction;
    if (transactional) db.exec("SAVEPOINT rapidb_query_deadline");
    this.scriptEarlierWork = "none";
    const reportSavepointRollback =
      transactional && operationContext?.retainRolledBackResults === true;
    let failedScript: QueryResult | undefined;
    try {
      const result = await this.executeQuery(
        sql,
        statements,
        params,
        operationContext,
        reportSavepointRollback,
      );
      if (result.writeReport) {
        if (db.inTransaction) db.exec("ROLLBACK");
        return result;
      }
      if (
        !transactional &&
        operationContext?.retainRolledBackResults === true &&
        result.error !== undefined
      ) {
        if (db.inTransaction) {
          db.exec("ROLLBACK");
          result.error = `${result.error} SQLite rolled back the open transaction.`;
          if (this.scriptEarlierWork === "none") result.batchRolledBack = true;
        }
        return result;
      }
      if (transactional) {
        if (deadlineExceeded()) {
          throw new Error("SQLite query deadline exceeded before completion.");
        }
        if (reportSavepointRollback && result.error !== undefined) {
          failedScript = result;
          throw reportedQueryErrorOf(result) ?? new Error(result.error);
        }
        try {
          this.commitAttachmentWrite(
            writes ? operationContext?.sqliteAttachmentTarget : undefined,
            () => db.exec("RELEASE SAVEPOINT rapidb_query_deadline"),
          );
        } catch (error) {
          if (
            reportSavepointRollback &&
            error instanceof Error &&
            error.name === "SqliteError" &&
            !isSqliteInterrupt(error)
          ) {
            failedScript = withReportedQueryError<QueryResult>(
              {
                ...result,
                error: error.message,
                serverReportedError: true,
                closingReleaseFailed: true,
                affectedRows: undefined,
                rowCount:
                  result.resultSets?.length || result.columns.length
                    ? result.rowCount
                    : 0,
              },
              error,
            );
          }
          throw error;
        }
      }
      if (db.inTransaction) {
        throw new OpenTransactionRolledBackError(
          "Unfinished SQLite transaction was rolled back. Execute BEGIN/SAVEPOINT and COMMIT/ROLLBACK/RELEASE in the same script. Earlier commits are not undone.",
          { earlierWork: this.scriptEarlierWork },
        );
      }
      return result;
    } catch (error) {
      if (db.inTransaction) {
        try {
          if (transactional) {
            try {
              db.exec("ROLLBACK TO SAVEPOINT rapidb_query_deadline");
              db.exec("RELEASE SAVEPOINT rapidb_query_deadline");
            } catch (releaseError) {
              // After it met a damaged page SQLite refuses to commit, and so
              // to release, but it still rolls back.
              if (nested) throw releaseError;
              db.exec("ROLLBACK");
            }
          } else {
            db.exec("ROLLBACK");
          }
        } catch (rollbackError) {
          throw new SQLiteRollbackFailure(error, rollbackError);
        }
        if (transactional && !failedScript) {
          if (error instanceof TransactionVerificationError) throw error;
          const message =
            error instanceof Error ? error.message : String(error);
          throw new MutationNotExecutedError(message, error);
        }
        if (
          !transactional &&
          this.scriptEarlierWork === "none" &&
          error instanceof Error &&
          error.name === "SqliteError" &&
          !isSqliteInterrupt(error)
        ) {
          markQueryNoEffect(
            error,
            "SQLite rolled back the script's open transaction, and nothing before it in the script committed.",
          );
        }
      }
      if (failedScript) {
        failedScript.batchRolledBack = true;
        failedScript.error = `${failedScript.error} SQLite rolled back the whole script: none of its statements were kept.`;
        return failedScript;
      }
      throw error;
    }
  }
  private scriptEarlierWork: "none" | "some" | "possible" = "none";
  private async executeQuery(
    sql: string,
    stmts: string[],
    params: unknown[] | undefined,
    operationContext: QueryExecutionOptions | undefined,
    reportSavepointRollback: boolean,
  ): Promise<QueryResult> {
    const hardCap = queryCollectionLimit(operationContext?.hardCap);
    const start = Date.now();
    const storage =
      operationContext?.sqliteStorage === true ||
      operationContext?.[TABLE_PROJECTION] === "page";
    if (params && params.length > 0) {
      return this._executeSingle(
        sql,
        params,
        start,
        hardCap,
        undefined,
        storage,
      );
    }
    if (stmts.length === 0) {
      return { columns: [], rows: [], rowCount: 0, executionTimeMs: 0 };
    }
    if (stmts.length === 1) {
      return this._executeSingle(
        stmts[0],
        [],
        start,
        hardCap,
        operationContext?.allowShortRead,
        storage,
      );
    }
    return this._executeScript(
      stmts,
      start,
      hardCap,
      operationContext?.ownSession ||
        (operationContext?.retainRolledBackResults === true &&
          !reportSavepointRollback),
      operationContext?.readOnly === true,
      operationContext?.retainRolledBackResults === true,
    );
  }
  private _executeSingle(
    sql: string,
    params: unknown[],
    start: number,
    hardCap?: number,
    allowShortRead?: boolean,
    storage?: boolean,
  ): QueryResult {
    return this.trackAttachmentChanges(sql, () =>
      this.executeSingleStatement(
        sql,
        params,
        start,
        hardCap,
        allowShortRead,
        storage,
      ),
    );
  }
  private executeSingleStatement(
    sql: string,
    params: unknown[],
    start: number,
    hardCap?: number,
    allowShortRead?: boolean,
    storage?: boolean,
  ): QueryResult {
    const kind = classifySql(sql);
    const isDml = isSQLiteDmlStatement(sql);
    const db = this.requireDb();
    if (hardCap !== undefined) {
      const result = db.queryBounded(sql, params, hardCap, allowShortRead);
      const changes =
        result.changes === undefined ? undefined : isDml ? result.changes : 0;
      const affectedRows = !isDml
        ? undefined
        : (changes ??
          (canSQLiteStatementReturnRows(sql)
            ? Number(
                (db.get("SELECT changes() AS affected") as { affected: number })
                  .affected,
              )
            : undefined));
      return {
        ...mapSqliteQueryRows(result),
        rowCount: changes ?? result.rowCount,
        ...(affectedRows !== undefined ? { affectedRows } : {}),
        truncated: result.truncated,
        executionTimeMs: Date.now() - start,
      };
    }
    if (kind === "select") {
      try {
        const result = db.allRaw(sql, params, storage);
        return {
          ...mapSqliteQueryRows(result),
          rowCount: result.rows.length,
          executionTimeMs: Date.now() - start,
        };
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error);
        if (!/does not return data/i.test(msg)) {
          throw error;
        }
      }
    }
    if (canSQLiteStatementReturnRows(sql)) {
      const result = db.allRaw(sql, params);
      return {
        ...mapSqliteQueryRows(result),
        rowCount: result.rows.length,
        executionTimeMs: Date.now() - start,
      };
    }
    const info = db.run(sql, params);
    const changes = isDml ? info.changes : 0;
    return {
      columns: [],
      rows: [],
      rowCount: changes,
      executionTimeMs: Date.now() - start,
      affectedRows: changes,
    };
  }
  private _executeScript(
    stmts: string[],
    start: number,
    hardCap?: number,
    reportWriteProgress?: boolean,
    readOnly?: boolean,
    retainScriptFailure?: boolean,
  ): QueryResult {
    const resultSets: DriverQueryResultSet[] = [];
    let retainedRows = 0;
    let retainedColumns = 0;
    let resultSetsTruncated = false;
    let totalAffected = 0;
    let completedStatements = 0;
    let pendingWork = false;
    let committedWork = false;
    let possibleWork = false;
    let pendingPossibleWork = false;
    let savepoints: {
      name: string;
      pendingWork: boolean;
      pendingPossibleWork: boolean;
    }[] = [];
    let dmlCounted = false;
    let dmlUncounted = false;
    let mayHaveCommitted = false;
    let wasInTransaction = this.requireDb().inTransaction;
    let scriptFailure: Error | undefined;
    let failureKeptChanges: "yes" | "unknown" | undefined;
    const db = this.requireDb();
    const totalChanges = () =>
      Number(
        (db.get("SELECT total_changes() AS changes") as { changes: number })
          .changes,
      );
    const schemaVersions = (): string | undefined => {
      try {
        return JSON.stringify(
          (db.all("PRAGMA database_list") as { name: string }[])
            .filter(({ name }) => name !== "temp")
            .map(({ name }) =>
              db.get(`PRAGMA ${quoteSqliteIdentifier(name)}.schema_version`),
            ),
        );
      } catch {
        return undefined;
      }
    };
    const hasPersistentIndex = () => {
      try {
        return (db.all("PRAGMA database_list") as { name: string }[]).some(
          ({ name }) =>
            name !== "temp" &&
            db.get(
              `SELECT 1 FROM ${quoteSqliteIdentifier(name)}.sqlite_master WHERE type = 'index' LIMIT 1`,
            ) !== undefined,
        );
      } catch {
        return true;
      }
    };
    const hasTriggers = (table: string) =>
      (db.all("PRAGMA database_list") as { name: string }[]).some(
        ({ name }) =>
          db.get(
            `SELECT 1 FROM ${quoteSqliteIdentifier(name)}.sqlite_master WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE LIMIT 1`,
            [table],
          ) !== undefined,
      );
    const reachesOtherWork = (table: string, update: boolean) =>
      hasTriggers(table) ||
      (update &&
        Number(
          (db.get("PRAGMA foreign_keys") as { foreign_keys: number })
            .foreign_keys,
        ) !== 0 &&
        (db.all("PRAGMA database_list") as { name: string }[]).some(
          ({ name }) =>
            db.get(
              `SELECT 1 FROM ${quoteSqliteIdentifier(name)}.sqlite_master AS m, pragma_foreign_key_list(m.name, ?) AS f WHERE m.type = 'table' AND f."table" = ? COLLATE NOCASE AND f.on_update NOT IN ('NO ACTION', 'RESTRICT') LIMIT 1`,
              [name, table],
            ) !== undefined,
        ));
    const writesOnlyTemp = (sql: string) => {
      const target = sqliteDmlTarget(sql);
      if (!target) return false;
      if (
        target.schema !== undefined &&
        sqliteFoldCase(target.schema) !== "temp"
      )
        return false;
      try {
        return (
          db.get(
            "SELECT 1 FROM temp.sqlite_master WHERE type IN ('table', 'view') AND name = ? COLLATE NOCASE LIMIT 1",
            [target.table],
          ) !== undefined &&
          db.get(
            "SELECT 1 FROM temp.sqlite_master WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE LIMIT 1",
            [target.table],
          ) === undefined
        );
      } catch {
        return false;
      }
    };
    for (const stmt of stmts) {
      const remainingHardCap =
        hardCap === undefined ? undefined : Math.max(1, hardCap - retainedRows);
      const totalBefore = reportWriteProgress ? totalChanges() : undefined;
      const changesBefore = db.inTransaction ? undefined : totalBefore;
      const onlyTemp = reportWriteProgress === true && writesOnlyTemp(stmt);
      const ddl =
        reportWriteProgress && /^\s*(CREATE|ALTER|DROP)\b/i.test(stmt);
      const maintenance = reportWriteProgress
        ? /^\s*(ANALYZE|REINDEX|VACUUM)\b/i.exec(stmt)?.[1].toUpperCase()
        : undefined;
      const schemaBefore = ddl || maintenance ? schemaVersions() : undefined;
      let r: QueryResult;
      try {
        r = this._executeSingle(stmt, [], start, remainingHardCap);
      } catch (error) {
        failureKeptChanges =
          changesBefore !== undefined &&
          !onlyTemp &&
          !db.inTransaction &&
          totalChanges() > changesBefore
            ? sqliteFailedStatementKept(stmt, error, reachesOtherWork)
            : undefined;
        if (
          !(
            committedWork ||
            possibleWork ||
            failureKeptChanges ||
            readOnly ||
            retainScriptFailure
          ) ||
          !(error instanceof Error) ||
          error.name !== "SqliteError" ||
          isSqliteInterrupt(error)
        )
          throw error;
        scriptFailure = error;
        break;
      }
      completedStatements++;
      {
        const head = /^\s*([a-z]+)/i.exec(stmt)?.[1].toUpperCase() ?? "";
        const nowInTransaction = db.inTransaction;
        if (
          head !== "ROLLBACK" &&
          !nowInTransaction &&
          (wasInTransaction || !/^(SELECT|BEGIN|EXPLAIN|VALUES)$/.test(head))
        ) {
          mayHaveCommitted = true;
        }
        wasInTransaction = nowInTransaction;
      }
      if (reportWriteProgress) {
        const head = /^\s*([a-z]+)/i.exec(stmt)?.[1].toUpperCase();
        const savepoint = /^(SAVEPOINT|RELEASE|ROLLBACK)$/.test(head ?? "")
          ? sqliteSavepointOf(stmt)
          : undefined;
        let index = savepoints.length - 1;
        while (index >= 0 && savepoints[index].name !== savepoint) index--;
        if (head === "ROLLBACK") {
          if (savepoint === null) {
            pendingWork = false;
            pendingPossibleWork = false;
            savepoints = [];
          } else if (index >= 0) {
            pendingWork = savepoints[index].pendingWork;
            pendingPossibleWork = savepoints[index].pendingPossibleWork;
            savepoints.length = index + 1;
          }
        }
        const schemaAfter = ddl || maintenance ? schemaVersions() : undefined;
        const schemaRead =
          schemaBefore !== undefined && schemaAfter !== undefined;
        if (ddl && !schemaRead) possibleWork = true;
        if (
          maintenance &&
          !(schemaRead && schemaBefore !== schemaAfter) &&
          (maintenance !== "REINDEX" || hasPersistentIndex())
        )
          pendingPossibleWork = true;
        pendingWork ||=
          (!onlyTemp &&
            ((r.affectedRows ?? 0) > 0 ||
              (totalBefore !== undefined && totalChanges() > totalBefore))) ||
          (schemaRead && schemaBefore !== schemaAfter);
        if (isSqlitePersistentPragma(stmt)) possibleWork = true;
        if (head === "SAVEPOINT" && typeof savepoint === "string") {
          savepoints.push({
            name: savepoint,
            pendingWork,
            pendingPossibleWork,
          });
        } else if (head === "RELEASE" && index >= 0) {
          savepoints.length = index;
        }
        if (!db.inTransaction) {
          committedWork ||= pendingWork;
          possibleWork ||= pendingPossibleWork;
          pendingWork = false;
          pendingPossibleWork = false;
          savepoints = [];
        }
      }
      if (isSQLiteDmlStatement(stmt)) {
        if (r.affectedRows === undefined) dmlUncounted = true;
        else dmlCounted = true;
      }
      this.scriptEarlierWork = committedWork
        ? "some"
        : mayHaveCommitted || possibleWork
          ? "possible"
          : "none";
      totalAffected += r.affectedRows ?? 0;
      if (r.columns.length === 0) continue;
      if (
        resultSets.length >= SQLITE_MAX_RETAINED_RESULT_SETS ||
        retainedColumns + r.columns.length > SQLITE_MAX_RETAINED_RESULT_COLUMNS
      ) {
        resultSetsTruncated = true;
        continue;
      }

      const remainingRows =
        hardCap === undefined
          ? r.rows.length
          : Math.max(0, hardCap - retainedRows);
      const rows = r.rows.slice(0, remainingRows);
      const truncated = r.truncated === true || rows.length < r.rows.length;
      resultSets.push({
        id: `result-${resultSets.length + 1}`,
        columns: r.columns,
        columnMeta: r.columnMeta ?? [],
        rows,
        ...(r.jsonExportCellOverrides
          ? {
              jsonExportCellOverrides: r.jsonExportCellOverrides.slice(
                0,
                rows.length,
              ),
            }
          : {}),
        rowCount: r.rowCount,
        truncated,
      });
      retainedRows += rows.length;
      retainedColumns += r.columns.length;
    }

    const firstResultSet = resultSets[0];
    return withReportedQueryError(
      {
        columns: firstResultSet?.columns ?? [],
        columnMeta: firstResultSet?.columnMeta ?? [],
        rows: firstResultSet?.rows ?? [],
        ...(firstResultSet?.jsonExportCellOverrides
          ? { jsonExportCellOverrides: firstResultSet.jsonExportCellOverrides }
          : {}),
        rowCount:
          resultSets.length > 0
            ? resultSets.reduce(
                (total, resultSet) => total + resultSet.rowCount,
                0,
              )
            : totalAffected,
        executionTimeMs: Date.now() - start,
        ...(resultSets.length > 0 ? { resultSets } : {}),
        ...(resultSets.some((resultSet) => resultSet.truncated)
          ? { truncated: true }
          : {}),
        ...(resultSetsTruncated ? { resultSetsTruncated: true } : {}),
        ...((resultSets.length === 0 || reportWriteProgress) &&
        (totalAffected > 0 || (dmlCounted && !dmlUncounted))
          ? { affectedRows: totalAffected }
          : {}),
        ...(scriptFailure
          ? {
              error: scriptFailure.message,
              serverReportedError: true,
              affectedRows: undefined,
              failedStatement: {
                number: completedStatements + 1,
                of: stmts.length,
              },
            }
          : {}),
        ...(scriptFailure &&
        (committedWork || possibleWork || failureKeptChanges)
          ? {
              writeReport: {
                status:
                  committedWork || failureKeptChanges === "yes"
                    ? ("partial" as const)
                    : ("unknown" as const),
                summary: `SQLite stopped after ${completedStatements} of ${stmts.length} statements completed.${committedWork ? " Earlier work was committed." : ""}${
                  possibleWork
                    ? " An earlier statement may have changed the database in a way RapiDB cannot confirm: a PRAGMA that sets a persistent value (user_version, application_id, journal_mode and the like), DDL whose schema change could not be read, or a REINDEX or ANALYZE, which can rewrite indexes or statistics as they were."
                    : ""
                }${
                  failureKeptChanges === "yes"
                    ? ` Statement ${completedStatements + 1} kept the changes it made before the error (as INSERT OR FAIL does), outside a transaction.`
                    : failureKeptChanges === "unknown"
                      ? ` Statement ${completedStatements + 1} made changes before its error, outside a transaction. SQLite keeps them where the conflict resolution is FAIL (an ON CONFLICT FAIL constraint, RAISE(FAIL)) and undoes them where it is ABORT (the default, and always for an UPSERT's DO UPDATE) or ROLLBACK; the error does not show which applied.`
                      : ""
                }`,
                counts: { completedStatements },
              },
            }
          : {}),
      },
      scriptFailure,
    );
  }
  async getErdRelations(
    database: string,
    schema: string,
    tables: readonly string[],
  ) {
    const owner = this.resolveSqliteSchema(database, schema);
    // describeTable loses declared-vs-implicit TEXT and the rowid alias.
    // Read those from the same schema-qualified PRAGMAs in one worker call.
    const rows = this.requireDb().all(
      `WITH targets AS (
         SELECT name,type,wr,schema AS owner FROM pragma_table_list
         WHERE schema=? AND name IN (SELECT value FROM json_each(?))
       )
       SELECT t.name AS tbl,'C' AS kind,NULL AS key_name,c.name AS col,
              NULL AS ref_schema,NULL AS ref_table,NULL AS ref_col,c.cid AS pos,
              c.type AS declared,c."notnull" AS required,c.pk AS pk,
              t.type='table' AND t.wr=0 AND NOT EXISTS
                (SELECT 1 FROM pragma_index_list(t.name,t.owner) WHERE origin='pk') AS can_alias
       FROM targets t JOIN pragma_table_xinfo(t.name,t.owner) c WHERE c.hidden<>1
       UNION ALL
       SELECT t.name,'I',i.name,k.name,NULL,NULL,NULL,k.seqno,NULL,NULL,NULL,NULL
       FROM targets t JOIN pragma_index_list(t.name,t.owner) i JOIN pragma_index_xinfo(i.name,t.owner) k
       WHERE (i."unique"=1 OR i.origin='pk') AND i.partial=0 AND k.key=1
         AND NOT EXISTS (SELECT 1 FROM pragma_index_xinfo(i.name,t.owner) x
                         WHERE x.key=1 AND (x.cid<0 OR x.name IS NULL))
       UNION ALL
       SELECT t.name,'F','fk_'||t.name||'_'||f.id,f."from",t.owner,f."table",
              COALESCE(f."to",(SELECT name FROM pragma_table_info(f."table",t.owner)
                WHERE pk>0 AND pk=f.seq+1),''),f.id*65536+f.seq,NULL,NULL,NULL,NULL
       FROM targets t JOIN pragma_foreign_key_list(t.name,t.owner) f
       -- getForeignKeys order: by id, not by name (fk_t_10 < fk_t_2).
       ORDER BY tbl,kind,pos,key_name`,
      [owner, JSON.stringify(tables)],
    ) as (ErdRelationRow & {
      declared: string;
      required: number;
      pk: number;
      can_alias: number;
    })[];
    const result = groupErdRelations(rows);
    const fkNames = new Map<string, Set<string>>();
    for (const [table, entry] of result) {
      fkNames.set(
        table,
        new Set(entry.foreignKeys.map((f) => sqliteAsciiLower(f.column))),
      );
    }
    for (const row of rows) {
      if (row.kind !== "C") continue;
      const entry = result.get(row.tbl);
      if (!entry) continue;
      entry.columns ??= [];
      entry.columns.push({
        name: row.col,
        nativeType: row.declared.toLowerCase() || "text",
        sqliteUntyped: row.declared.trim() === "" ? true : undefined,
        nullable: row.required === 0,
        isPrimaryKey: row.pk > 0,
        sqliteRowidAlias:
          row.can_alias === 1 &&
          row.pk > 0 &&
          sqliteAsciiLower(row.declared) === "integer"
            ? true
            : undefined,
        isForeignKey:
          fkNames.get(row.tbl)?.has(sqliteAsciiLower(row.col)) ?? false,
      });
    }
    return result;
  }
  async getIndexes(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").IndexMeta[]> {
    const safeTable = table.replace(/"/g, '""');
    const db = this.requireDb();
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const idxList = db.all(
      `PRAGMA ${quoteSqliteIdentifier(sqliteSchema)}.index_list("${safeTable}")`,
    ) as {
      name: string;
      unique: number;
      origin: string;
      partial?: number;
    }[];
    const result: import("./types").IndexMeta[] = [];
    let indexSqlByName: Map<string, string | null> | undefined;
    for (const idx of idxList) {
      const safeName = idx.name.replace(/"/g, '""');
      const keys = (
        db.all(
          `PRAGMA ${quoteSqliteIdentifier(sqliteSchema)}.index_xinfo("${safeName}")`,
        ) as {
          seqno: number;
          cid: number;
          name: string | null;
          key: number;
        }[]
      ).filter((column) => column.key === 1);
      const hasExpression = keys.some(
        (column) => column.cid < 0 || column.name === null,
      );
      let expressionTerms: string[] = [];
      if (hasExpression || idx.partial === 1) {
        indexSqlByName ??= new Map(
          (
            db.all(
              `SELECT name, sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type='index' AND tbl_name = ? COLLATE NOCASE`,
              [table],
            ) as { name: string; sql: string | null }[]
          ).map((row) => [row.name, row.sql]),
        );
        const terms = hasExpression
          ? sqliteSplitCreateDefinitions(indexSqlByName.get(idx.name) ?? "")
          : [];
        if (hasExpression && terms.length === keys.length) {
          expressionTerms = terms;
        }
      }
      result.push({
        name: idx.name,
        columns: keys.map((column, position) =>
          column.cid >= 0 && column.name !== null
            ? column.name
            : expressionTerms[position] || "<expression>",
        ),
        unique: idx.unique === 1,
        primary: idx.origin === "pk",
        ...(idx.partial === 1 ? { partial: true } : {}),
        ...(idx.partial === 1 && indexSqlByName
          ? (() => {
              const predicate = sqlitePartialIndexPredicate(
                indexSqlByName.get(idx.name) ?? "",
              );
              return predicate ? { predicate } : {};
            })()
          : {}),
        ...(hasExpression ? { expression: true } : {}),
      });
    }
    return result;
  }
  async getForeignKeys(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").ForeignKeyMeta[]> {
    const safeTable = table.replace(/"/g, '""');
    const db = this.requireDb();
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const rows = db.all(
      `PRAGMA ${quoteSqliteIdentifier(sqliteSchema)}.foreign_key_list("${safeTable}")`,
    ) as {
      from: string;
      table: string;
      to: string | null;
      id: number;
      seq: number;
    }[];
    const primaryKeys = new Map<string, string[]>();
    const primaryKeyColumns = (referencedTable: string): string[] => {
      let columns = primaryKeys.get(referencedTable);
      if (!columns) {
        columns = (
          db.all(
            `PRAGMA ${quoteSqliteIdentifier(sqliteSchema)}.table_info("${referencedTable.replace(/"/g, '""')}")`,
          ) as { name: string; pk: number }[]
        )
          .filter((column) => column.pk > 0)
          .sort((left, right) => left.pk - right.pk)
          .map((column) => column.name);
        primaryKeys.set(referencedTable, columns);
      }
      return columns;
    };
    return rows.map((r) => ({
      constraintName: `fk_${table}_${r.id}`,
      generatedName: true,
      column: r.from,
      referencedSchema: sqliteSchema,
      referencedTable: r.table,
      referencedColumn: r.to ?? primaryKeyColumns(r.table)[r.seq] ?? "",
    }));
  }
  async getConstraints(
    database: string,
    schema: string,
    table: string,
    inputs?: import("./types").ConstraintInputs,
  ): Promise<import("./types").TableConstraintMeta[]> {
    const constraints = (
      await super.getConstraints(database, schema, table, inputs)
    ).map((constraint) =>
      constraint.name.startsWith("sqlite_autoindex_")
        ? { ...constraint, generatedName: true }
        : constraint,
    );
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const row = this.requireDb().get(
      `SELECT sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type='table' AND name=?`,
      [table],
    ) as { sql: string | null } | null;
    const createSql = row?.sql ?? "";
    let unnamedIndex = 1;
    for (const check of extractSqliteCheckConstraints(createSql)) {
      constraints.push({
        name: check.name ?? `check_${table}_${unnamedIndex++}`,
        kind: "check",
        columns: [],
        checkExpression: check.expression,
        source: "catalog",
        ...(check.name === undefined || check.name === null
          ? { generatedName: true }
          : {}),
      });
    }
    return constraints;
  }
  async getTriggers(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").TriggerMeta[] | null> {
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const rows = this.requireDb().all(
      `SELECT name, sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type='trigger' AND tbl_name = ? COLLATE NOCASE ORDER BY name`,
      [table],
    ) as { name: string; sql: string | null }[];
    return rows.map((row) => ({
      name: row.name,
      ...parseSqliteTriggerHeader(row.sql ?? ""),
      orientation: "row",
      enabled: true,
      definition: row.sql ?? undefined,
    }));
  }
  override async getConstraintDDL(
    database: string,
    schema: string,
    table: string,
    constraintName: string,
  ): Promise<string> {
    const constraint = (
      await this.getConstraints(database, schema, table)
    ).find((entry) => entry.name === constraintName);
    if (!constraint) {
      throw new Error(`Constraint "${constraintName}" not found`);
    }

    const tableDdl = await this.getCreateTableDDL(database, schema, table);
    return `-- SQLite stores table constraints inside CREATE TABLE statements.\n-- Constraint: ${constraint.name}\n${tableDdl}`;
  }
  override async getIndexDDL(
    database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const row = this.requireDb().get(
      `SELECT sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type='index' AND name = ?`,
      [indexName],
    ) as { sql: string | null } | null;
    if (row?.sql) {
      return row.sql.endsWith(";") ? row.sql : `${row.sql};`;
    }

    const index = (await this.getIndexes(database, schema, table)).find(
      (entry) => entry.name === indexName,
    );
    if (!index) {
      throw new Error(`Index "${indexName}" not found`);
    }

    if (index.primary) {
      const tableDdl = await this.getCreateTableDDL(database, schema, table);
      return `-- SQLite stores PRIMARY KEY indexes inside CREATE TABLE statements.\n-- Index: ${index.name}\n${tableDdl}`;
    }

    return super.getIndexDDL(database, schema, table, indexName);
  }
  override async getTriggerDDL(
    database: string,
    schema: string,
    table: string,
    triggerName: string,
  ): Promise<string> {
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const row = this.requireDb().get(
      `SELECT sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type='trigger' AND tbl_name = ? COLLATE NOCASE AND name = ?`,
      [table, triggerName],
    ) as { sql: string | null } | null;
    const sql = row?.sql?.trim();
    if (!sql) {
      throw new Error(`Trigger "${triggerName}" not found`);
    }
    return sql.endsWith(";") ? sql : `${sql};`;
  }
  async getCreateTableDDL(
    database: string,
    schema: string,
    table: string,
  ): Promise<string> {
    const sqliteSchema = this.resolveSqliteSchema(database, schema);
    const row = this.requireDb().get(
      `SELECT sql FROM ${quoteSqliteIdentifier(sqliteSchema)}.sqlite_master WHERE type IN ('table','view') AND name = ?`,
      [table],
    ) as {
      sql: string;
    } | null;
    return row?.sql ?? `-- DDL not available for "${table}"`;
  }
  async getObjectDefinition(
    _database: string,
    _schema: string,
    _name: string,
    _kind: DdlOnlyDbObjectKind,
  ): Promise<string | null> {
    return null;
  }
  async getRoutineDefinition(
    _database: string,
    _schema: string,
    name: string,
    kind: "function" | "procedure",
    _routineIdentity?: string,
  ): Promise<string> {
    return `-- SQLite does not support stored ${kind}s.\n-- Object: ${name}`;
  }
  async runTransaction(
    operations: import("./types").TransactionOperation[],
    context?: import("./types").TransactionContext,
    scope?: import("./types").TransactionOptions,
  ): Promise<void> {
    let db: SQLiteDatabase;
    try {
      throwIfTransactionCancelled(context);
      db = this.requireDb();
      this.assertSQLiteAttachmentTarget(scope?.sqliteAttachmentTarget, "write");
      db.exec("BEGIN TRANSACTION");
    } catch (error) {
      throw new MutationNotExecutedError(
        `SQLite transaction did not start: ${error instanceof Error ? error.message : String(error)}`,
        error,
      );
    }
    let onlyTransactionSafeStatements = true;
    let commitAttempted = false;
    const runStatement = <T>(sql: string, execute: () => T): T => {
      if (onlyTransactionSafeStatements) {
        const statements = splitSQLiteScript(sql);
        onlyTransactionSafeStatements =
          statements.length === 1 &&
          /^(?:SELECT|WITH|VALUES|INSERT|UPDATE|DELETE|REPLACE)\b/i.test(
            statements[0],
          );
      }
      return execute();
    };
    const readStatement = (sql: string, params: unknown[], limit = 2) =>
      runStatement(sql, () =>
        this._executeSingle(sql, params, Date.now(), limit),
      );
    try {
      const identities = new TransactionIdentityStore();
      const nullableKeyUpdates = new Map<
        number,
        { alias: string; verification: TransactionVerification }
      >();
      for (const verification of scope?.verifications ?? []) {
        const target = verification.sqliteNullableKeyUpdate;
        if (!target) continue;
        const operationIndex = verification.identity?.operationIndex;
        if (
          operationIndex === undefined ||
          !operations[operationIndex]?.captureIdentity
        ) {
          throw new Error(
            "SQLite NULL key verification requires a captured rowid.",
          );
        }
        const alias = this.resolveNullableKeyUpdateRowid(db, target);
        nullableKeyUpdates.set(operationIndex, { alias, verification });
      }
      const totalChanges = () =>
        BigInt(
          (
            db.get("SELECT CAST(total_changes() AS TEXT) AS count") as {
              count: string;
            }
          ).count,
        );
      let lastChanges: bigint | undefined;
      let guardedUpdate: TransactionVerification | undefined;
      for (const [index, op] of operations.entries()) {
        throwIfTransactionCancelled(context);
        const nullableKeyUpdate = nullableKeyUpdates.get(index);
        if (nullableKeyUpdate) {
          guardedUpdate = nullableKeyUpdate.verification;
          lastChanges ??= totalChanges();
        }
        const sql = nullableKeyUpdate
          ? `${op.sql} RETURNING CAST(${this.quoteIdentifier(nullableKeyUpdate.alias)} AS TEXT)`
          : op.sql;
        const returning =
          op.captureIdentity && !op.captureIdentity.sql
            ? readStatement(sql, op.params ?? [])
            : undefined;
        const affected = returning
          ? (returning.affectedRows ?? returning.rowCount)
          : runStatement(op.sql, () =>
              this.trackAttachmentChanges(
                op.sql,
                () => db.run(op.sql, op.params ?? []).changes,
              ),
            );
        assertTransactionAffectedRows(op, affected);
        if (guardedUpdate && lastChanges !== undefined) {
          const currentChanges = totalChanges();
          if (currentChanges - lastChanges !== BigInt(affected)) {
            throw new TransactionVerificationError({
              rowIndex: guardedUpdate.rowIndex,
              columns: guardedUpdate.sqliteNullableKeyUpdate?.columns ?? [],
              message:
                "A trigger or cascading action made additional changes, so the row with a NULL primary key cannot be verified safely.",
            });
          }
          lastChanges = currentChanges;
        }
        await identities.capture(
          index,
          op,
          returning?.rows ?? [],
          async (sql, params) => readStatement(sql, params).rows,
        );
      }
      await verifyTransaction(
        this,
        identities.resolve(scope?.verifications),
        async (verification) => {
          const alias = nullableKeyUpdates.get(
            verification.identity?.operationIndex ?? -1,
          )?.alias;
          const read = this.buildVerificationRead(verification, alias);
          return readStatement(
            read.sql,
            read.params,
            (verification.batch?.length ?? 1) + 1,
          ).rows;
        },
        context,
      );
      throwIfTransactionCancelled(context);
      this.commitAttachmentWrite(scope?.sqliteAttachmentTarget, () => {
        commitAttempted = true;
        db.exec("COMMIT");
      });
    } catch (error) {
      let inTransaction: boolean;
      try {
        if (!db.isOpen) throw new Error("SQLite connection is not open");
        inTransaction = db.inTransaction;
        if (inTransaction) db.exec("ROLLBACK");
      } catch (rollbackError) {
        throw new SQLiteRollbackFailure(error, rollbackError);
      }
      if (!onlyTransactionSafeStatements || (!inTransaction && commitAttempted))
        throw error;
      if (error instanceof TransactionVerificationError) {
        error.rollbackConfirmed = true;
        throw error;
      }
      throw new MutationNotExecutedError(
        error instanceof Error ? error.message : String(error),
        error,
      );
    }
  }
  private resolveNullableKeyUpdateRowid(
    db: SQLiteDatabase,
    {
      schema,
      table,
      columns,
    }: NonNullable<TransactionVerification["sqliteNullableKeyUpdate"]>,
  ): string {
    const pragma = (name: string) =>
      db.all(
        `PRAGMA ${this.quoteIdentifier(schema)}.${name}(${this.quoteIdentifier(table)})`,
      );
    const [target] = pragma("table_list") as SQLiteTableListRow[];
    const columnList = columns
      .map((name) => this.quoteIdentifier(name))
      .join(", ");
    if (target?.wr === 1) {
      throw new Error(
        `SQLite primary key ${columnList} cannot be set to NULL in a WITHOUT ROWID table.`,
      );
    }
    if (!isSqliteRowidTable(target)) {
      throw new Error(
        `Setting SQLite primary key ${columnList} to NULL requires an ordinary rowid table.`,
      );
    }
    const tableColumns = pragma("table_xinfo") as SQLiteTableXInfoRow[];
    const keys = tableColumns.filter(({ pk }) => pk > 0);
    const rowidPrimaryKey = sqliteRowidPrimaryKey(
      keys,
      () => pragma("index_list") as Array<{ origin: string }>,
    );
    if (
      rowidPrimaryKey ||
      !columns.every((name) =>
        keys.some((key) => key.name === name && key.notnull === 0),
      )
    ) {
      throw new Error(
        `SQLite primary key ${columnList} cannot be set to NULL.`,
      );
    }
    const columnNames = new Set(
      tableColumns.map(({ name }) => sqliteAsciiLower(name)),
    );
    const alias = ["rowid", "_rowid_", "oid"].find(
      (name) => !columnNames.has(name),
    );
    if (!alias) {
      throw new Error(
        `Setting SQLite primary key ${columnList} to NULL cannot be verified safely: all rowid aliases are shadowed by table columns.`,
      );
    }
    return alias;
  }
  private buildVerificationRead(
    verification: TransactionVerification,
    rowidAlias?: string,
  ): {
    sql: string;
    params: unknown[];
  } {
    if (verification.sqliteNullableKeyUpdate) {
      const rowid = verification.params[0];
      if (
        !rowidAlias ||
        typeof rowid !== "string" ||
        !/^(?:0|-?[1-9]\d{0,18})$/.test(rowid)
      ) {
        throw new Error("SQLite could not capture the updated rowid.");
      }
      const nullKeys = verification.sqliteNullableKeyUpdate.columns.map(
        (name) => `${this.quoteIdentifier(name)} IS NULL`,
      );
      return {
        sql: `${verification.sql} WHERE ${this.quoteIdentifier(rowidAlias)} = ? AND ${nullKeys.join(" AND ")}`,
        params: [BigInt(rowid)],
      };
    }
    const columns = verification.sqlitePrimaryKeyColumns;
    if (!columns) return verification;
    if (!columns.length || columns.length !== verification.params.length) {
      throw new Error("SQLite verification has an incomplete primary key.");
    }
    const params: unknown[] = [];
    const predicates = columns.map((name, index) => {
      const token = verification.params[index];
      if (token === null) return `${this.quoteIdentifier(name)} IS NULL`;
      const key = { $rapidbSqliteKey: token };
      if (!isSQLitePrimaryKeyValue(key)) {
        throw new Error("SQLite could not read back the row's primary key.");
      }
      const predicate = this.buildPrimaryKeyComparison({ name }, key);
      params.push(...predicate.params);
      return predicate.sql;
    });
    return {
      sql: `${verification.sql} WHERE ${predicates.join(" AND ")}`,
      params,
    };
  }
  buildTableMutationVerb(verb: "INSERT" | "UPDATE"): string {
    return `${verb} OR ABORT`;
  }
  override buildInsertDefaultValuesSql(qualifiedTableName: string): string {
    return `${this.buildTableMutationVerb("INSERT")} INTO ${qualifiedTableName} DEFAULT VALUES`;
  }
  mapTypeCategory(nativeType: string): TypeCategory {
    const ct = nativeType.toUpperCase().trim();
    const base = sqliteDeclaredTypeBase(nativeType);
    if (base === "" || base === "TEXT") return "text";
    if (base === "JSON") return "json";
    if (base === "UUID") return "uuid";
    if (
      base === "INTEGER" ||
      base === "INT" ||
      base === "BIGINT" ||
      base === "SMALLINT" ||
      base === "TINYINT" ||
      base === "MEDIUMINT"
    )
      return "integer";
    if (base === "REAL" || base === "DOUBLE" || base === "FLOAT")
      return "float";
    if (base === "NUMERIC" || base === "DECIMAL") return "decimal";
    if (base === "BOOLEAN" || base === "BOOL") return "boolean";
    if (base === "BLOB") return "binary";
    if (base === "DATE") return "date";
    if (base === "TIME") return "time";
    if (base === "DATETIME" || base === "TIMESTAMP") return "datetime";
    if (ct.includes("INT")) return "integer";
    if (ct.includes("CHAR") || ct.includes("TEXT") || ct.includes("CLOB"))
      return "text";
    if (ct.includes("REAL") || ct.includes("FLOA") || ct.includes("DOUB"))
      return "float";
    if (ct.includes("BLOB")) return "binary";
    return "other";
  }
  protected getValueSemantics(
    nativeType: string,
    _category: TypeCategory,
  ): ValueSemantics {
    const base = sqliteDeclaredTypeBase(nativeType);
    return base === "BOOLEAN" || base === "BOOL" ? "boolean" : "plain";
  }
  isDatetimeWithTime(nativeType: string): boolean {
    const base = sqliteDeclaredTypeBase(nativeType);
    return base === "DATETIME" || base === "TIMESTAMP";
  }
  protected override enrichColumn(column: ColumnMeta): ColumnTypeMeta {
    const enriched = super.enrichColumn(column);
    return enriched.category === "other" && isSqliteByteType(column.type)
      ? {
          ...enriched,
          filterOperators: composeFilterOperators(
            ["like", "eq", "neq"],
            column.nullable,
          ),
        }
      : enriched;
  }
  /** Whether input written as 0x… is bytes in this cell. */
  private takesHexInput(column: ColumnTypeMeta): boolean {
    return (
      column.category === "binary" ||
      column.sqliteStoredAs === "blob" ||
      isSqliteByteType(column.nativeType)
    );
  }
  override coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (typeof value === "string") {
      const bytes = this.takesHexInput(column)
        ? parseSqliteHexInput(value)
        : null;
      if (bytes) return bytes;
      // Text stays text: a BLOB column can hold JSON such as [1,2,3].
      if (column.category === "binary" && column.sqliteStoredAs === "text")
        return value;
    }
    if (
      typeof value === "boolean" &&
      (this.hasBooleanSemantics(column) ||
        column.category === "boolean" ||
        ["BOOLEAN", "BOOL"].includes(sqliteDeclaredTypeBase(column.nativeType)))
    ) {
      return value ? 1 : 0;
    }
    if (typeof value === "string" && this.hasBooleanSemantics(column)) {
      const normalized = this.parseBooleanInput(value);
      if (normalized !== null) {
        return normalized ? 1 : 0;
      }
    }
    if (typeof value === "string" && column.category === "binary") {
      const parsedBlob = parseSqliteBlobDisplayValue(value);
      if (parsedBlob !== null) {
        return parsedBlob;
      }
    }
    // No affinity converts the text in an untyped or STRICT ANY column.
    if (typeof value === "string" && column.sqliteUntyped) {
      const number = sqliteUntypedNumberInput(value);
      if (number !== null) return number;
    }
    // REAL affinity keeps the text "Infinity" as text; a bound number stores ±Inf.
    if (column.category === "float" && !column.sqliteUntyped) {
      const infinity = sqliteRealInfinityInput(value);
      if (infinity !== null) return infinity;
    }
    return super.coerceInputValue(value, column);
  }
  tableRowValueTypes(
    columns: readonly ColumnTypeMeta[],
    rows: readonly Record<string, unknown>[],
    result: QueryResult,
  ): Array<Record<string, MongoValueTypeHint>> | undefined {
    const { sqliteStorage } = result;
    if (!sqliteStorage) return undefined;
    const indexed = columns.map((column) => ({
      column,
      index: result.columns.indexOf(column.name),
    }));
    return rows.map((row, rowIndex) => {
      const hints: Array<[string, MongoValueTypeHint]> = [];
      for (const { column, index } of indexed) {
        const nativeType = SQLITE_STORAGE[sqliteStorage[rowIndex]?.[index]];
        if (!nativeType) continue;
        // The cell editor must not treat text in a BLOB column as bytes.
        const textInBlob =
          nativeType === "text" && column.category === "binary";
        if (
          !textInBlob &&
          nativeType === sqliteExpectedStorage(column, row[column.name])
        )
          continue;
        const category =
          nativeType === "blob"
            ? "binary"
            : textInBlob
              ? "text"
              : column.category;
        hints.push([column.name, { category, nativeType }]);
      }
      return Object.fromEntries(hints);
    });
  }
  storedValueColumn(
    column: ColumnTypeMeta,
    { nativeType }: MongoValueTypeHint,
  ): ColumnTypeMeta {
    return {
      ...column,
      sqliteStoredAs:
        Object.values(SQLITE_STORAGE).find((type) => type === nativeType) ??
        "shown",
    };
  }
  /** The grid already sends a stored number as a number; text stays text. */
  coerceOriginalValue(value: unknown, column: ColumnTypeMeta): unknown {
    // Compared as it is stored, not as new input for the column.
    if (column.sqliteStoredAs) return value;
    return this.coerceInputValue(
      value,
      column.sqliteUntyped ? { ...column, sqliteUntyped: undefined } : column,
    );
  }
  buildTablePrimaryKeyExpr(column: ColumnTypeMeta): string {
    const key = this.quoteIdentifier(column.name);
    return `(CASE typeof(${key}) WHEN 'text' THEN 't:' || hex(CAST(${key} AS BLOB)) WHEN 'blob' THEN 'b:' || hex(${key}) WHEN 'integer' THEN 'i:' || CAST(${key} AS TEXT) WHEN 'real' THEN 'r:' || RAPIDB_REAL_KEY(${key}) END)`;
  }
  coercePrimaryKeyValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (isSQLitePrimaryKeyValue(value)) return value;
    if (typeof value === "boolean" && this.hasBooleanSemantics(column)) {
      return value ? 1 : 0;
    }
    if (
      typeof value === "string" ||
      value instanceof Uint8Array ||
      (typeof value === "bigint" &&
        value >= SQLITE_INT64_MIN &&
        value <= SQLITE_INT64_MAX) ||
      (typeof value === "number" &&
        Number.isFinite(value) &&
        (!Number.isInteger(value) || Number.isSafeInteger(value)))
    ) {
      return value;
    }
    throw new Error(
      `Invalid SQLite primary key for ${column.name}. Refresh the table and retry.`,
    );
  }
  buildPrimaryKeyComparison(
    column: Pick<ColumnTypeMeta, "name">,
    value: unknown,
  ) {
    const key = this.quoteIdentifier(column.name);
    if (isSQLitePrimaryKeyValue(value)) {
      const token = value.$rapidbSqliteKey;
      const body = token.slice(2);
      switch (token.slice(0, 2)) {
        case "t:": {
          const bytes = Buffer.from(body, "hex");
          return {
            sql: `(${key} = CAST(? AS TEXT) AND typeof(${key}) = 'text' AND CAST(${key} AS BLOB) = ?)`,
            params: [bytes, bytes],
          };
        }
        case "b:":
          return {
            sql: `(${key} = ? AND typeof(${key}) = 'blob')`,
            params: [Buffer.from(body, "hex")],
          };
        case "i:": {
          const integer = BigInt(body);
          if (integer < SQLITE_INT64_MIN || integer > SQLITE_INT64_MAX)
            throw new Error(
              `Invalid SQLite integer primary key for ${column.name}.`,
            );
          return {
            sql: `(${key} = ? AND typeof(${key}) = 'integer')`,
            params: [integer],
          };
        }
        case "r:": {
          const real = Number(body);
          if (!Number.isFinite(real)) {
            return {
              sql: `(${key} = ${real < 0 ? "-" : ""}1e999 AND typeof(${key}) = 'real')`,
              params: [],
            };
          }
          return {
            sql: `(${key} = ? AND typeof(${key}) = 'real')`,
            params: [real],
          };
        }
      }
    }
    if (typeof value === "string") {
      return {
        sql: `(${key} = ? COLLATE BINARY AND typeof(${key}) = 'text')`,
        params: [value],
      };
    }
    if (value instanceof Uint8Array) {
      return {
        sql: `(${key} = ? AND typeof(${key}) = 'blob')`,
        params: [Buffer.from(value)],
      };
    }
    return {
      sql: `(${key} = ? AND typeof(${key}) IN ('integer', 'real'))`,
      params: [value],
    };
  }
  /** Matches the value only while it has the storage type the page read. */
  buildOriginalValueComparisonWithParams(
    column: ColumnTypeMeta,
    value: unknown,
  ): MutationSqlExpression | null {
    if (!column.sqliteStoredAs) return null;
    const storage =
      column.sqliteStoredAs === "shown"
        ? sqliteExpectedStorage(column, value)
        : column.sqliteStoredAs;
    const name = this.quoteIdentifier(column.name);
    const typed = (sql: string, params: unknown[]) => ({
      sql: `(${sql} AND typeof(${name}) = '${storage}')`,
      params,
    });
    if (storage === "integer") {
      return typed(`${name} = ?`, [BigInt(value as string | number | boolean)]);
    }
    if (storage === "real") return typed(`${name} = ?`, [Number(value)]);
    if (storage === "blob") {
      return typed(`${name} = ?`, [parseHexToBuffer(String(value))]);
    }
    // A BOOLEAN column shows the text 1 and 0 as true and false.
    const text =
      typeof value === "boolean" ? (value ? "1" : "0") : String(value);
    // A NOCASE or RTRIM column collation would accept a changed value.
    const equal = `${name} = ? COLLATE BINARY`;
    return text.includes("\uFFFD")
      ? typed(
          `CASE WHEN ${equal} THEN 1 ELSE RAPIDB_UNREADABLE_TEXT(${name}, ?, ?) END`,
          [text, text, column.name],
        )
      : typed(equal, [text]);
  }
  override buildOriginalValueComparison(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    // A NOCASE or RTRIM column collation would accept a concurrently changed value.
    return `${super.buildOriginalValueComparison(column, paramIndex)} COLLATE BINARY`;
  }
  override formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (this.hasBooleanSemantics(column)) {
      if (value === 1 || value === "1") return true;
      if (value === 0 || value === "0") return false;
    }
    // Text in a BLOB column is not bytes, even if it looks like hex.
    if (typeof value === "string" && column.category === "binary") return value;
    return super.formatOutputValue(value, column);
  }
  formatTableDataValue(
    value: unknown,
    column: ColumnTypeMeta,
    _projectionValues: Record<string, unknown>,
    _columnIndex: number,
    _columns: readonly ColumnTypeMeta[] = [],
  ): unknown {
    if (
      this.isDatetimeWithTime(column.nativeType) &&
      typeof value === "string"
    ) {
      return value;
    }
    return this.formatOutputValue(value, column);
  }
  override checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    if (
      typeof expectedValue === "string" &&
      SQLITE_HEX_INPUT.test(expectedValue) &&
      this.takesHexInput(column)
    ) {
      return this.checkBinaryPersistedEdit(
        column,
        expectedValue,
        // Text that reads like the same bytes is not the bytes.
        typeof options?.persistedValue === "string"
          ? { ...options, persistedValue: null }
          : options,
      );
    }
    if (column.category === "binary" && column.sqliteStoredAs === "text") {
      return this.checkTextPersistedEdit(column, expectedValue, options);
    }
    if (column.category === "integer") {
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        { precision: null, scale: null },
        options,
      );
    }
    if (column.category === "decimal") {
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        { precision: null, scale: null },
        options,
      );
    }
    if (column.category === "float") {
      if (sqliteRealInfinityInput(expectedValue) !== null) {
        return this.checkNormalizedPersistedEdit(
          column,
          expectedValue,
          options,
          (value) => {
            const infinity = sqliteRealInfinityInput(value);
            return infinity === null ? null : { canonical: String(infinity) };
          },
        );
      }
      // REAL is an 8-byte double: 17 digits accept every value that
      // round-trips through a double, such as 0.30000000000000004.
      return this.checkApproximateNumericPersistedEdit(
        column,
        expectedValue,
        17,
        options,
      );
    }
    if (column.category === "boolean") {
      return this.checkBooleanPersistedEdit(column, expectedValue, options);
    }
    if (column.category === "binary") {
      const normalized =
        typeof expectedValue === "string"
          ? (parseSqliteBlobDisplayValue(expectedValue) ?? expectedValue)
          : expectedValue;
      return this.checkBinaryPersistedEdit(column, normalized, options);
    }
    if (column.category === "json") {
      return this.checkJsonPersistedEdit(column, expectedValue, options);
    }
    if (column.category === "uuid") {
      return this.checkUuidPersistedEdit(column, expectedValue, options);
    }
    if (isTemporalCategory(column.category)) {
      return { ok: true, shouldVerify: false };
    }
    if (column.category === "text") {
      return this.checkTextPersistedEdit(column, expectedValue, options);
    }
    return null;
  }
  protected override acceptsTemporalFilterKeyword(
    _column: ColumnTypeMeta,
    value: string,
    operator: FilterOperator,
  ): boolean {
    return (
      (operator === "eq" || operator === "neq") &&
      isSqliteStoredTextTemporalOperand("date", value)
    );
  }
  protected override assertTemporalFilterText(): void {}
  override normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): string | [string, string] | undefined {
    const { category } = column;
    if (
      isTemporalCategory(category) &&
      operator === "in" &&
      typeof value === "string"
    ) {
      const parts = splitSqlFilterList(value);
      const text = parts.filter((part) =>
        isSqliteTextInTemporalList(category, part),
      );
      if (text.length > 0) {
        const temporal = parts.filter(
          (part) => !isSqliteTextInTemporalList(category, part),
        );
        const normalized =
          temporal.length === 0
            ? undefined
            : this.normalizeFilterValue(column, operator, temporal.join(", "));
        return [
          ...(typeof normalized === "string" ? [normalized] : []),
          ...text,
        ].join(", ");
      }
    }
    if (
      column.category === "integer" &&
      !this.hasBooleanSemantics(column) &&
      ["eq", "neq", "gt", "gte", "lt", "lte", "between", "in"].includes(
        operator,
      )
    ) {
      if (Array.isArray(value)) {
        value = value.map(normalizeSqliteIntegerTrailingDot) as [
          string,
          string,
        ];
      } else if (typeof value === "string") {
        value =
          operator === "in"
            ? splitSqlFilterList(value)
                .map(normalizeSqliteIntegerTrailingDot)
                .join(",")
            : normalizeSqliteIntegerTrailingDot(value);
      }
    }
    if (
      column.category === "decimal" &&
      typeof value === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      const { numeric, text } = splitSqliteDecimalOperands(operator, value);
      if (text.length > 0) {
        const normalized =
          numeric.length === 0
            ? undefined
            : super.normalizeFilterValue(column, operator, numeric.join(", "));
        return [
          ...(typeof normalized === "string" ? [normalized] : []),
          ...text,
        ].join(", ");
      }
    }
    if (
      this.isNumericCategory(column.category) &&
      column.category !== "decimal" &&
      typeof value === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      try {
        return super.normalizeFilterValue(column, operator, value);
      } catch (error) {
        const trimmed = value.trim();
        if (trimmed === "") {
          throw error;
        }
        if (operator === "in") {
          const parts = splitSqlFilterList(trimmed);
          if (parts.length === 0) {
            throw error;
          }
          return parts
            .map((part) =>
              this.hasBooleanSemantics(column)
                ? part
                : (normalizeNumericToken(part) ?? part),
            )
            .join(", ");
        }
        return trimmed;
      }
    }
    const normalized = super.normalizeFilterValue(column, operator, value);
    if (normalized === undefined) {
      return normalized;
    }
    if (category === "time" || category === "datetime") {
      const { normalizeLiteral } = SQLITE_TEMPORAL_FILTERS[category];
      if (operator === "between" && Array.isArray(normalized)) {
        const startLiteral = normalizeLiteral(normalized[0]);
        const endLiteral = normalizeLiteral(normalized[1]);
        if (!startLiteral || !endLiteral) {
          throw invalidSqliteTemporalFilterError(column.name, category);
        }
        return [startLiteral, endLiteral];
      }
      if (operator === "in" && typeof normalized === "string") {
        const parts = splitSqlFilterList(normalized);
        if (parts.length === 0) {
          throw invalidSqliteTemporalFilterError(column.name, category);
        }
        const literals = parts.map((part) => {
          const literal = normalizeLiteral(part);
          if (!literal) {
            throw invalidSqliteTemporalFilterError(column.name, category);
          }
          return literal;
        });
        return literals.join(", ");
      }
      if (
        isComparisonFilterOperator(operator) &&
        typeof normalized === "string"
      ) {
        const literal = normalizeLiteral(normalized);
        if (literal) {
          return literal;
        }
        if (operator !== "eq" && operator !== "neq") {
          throw invalidSqliteTemporalFilterError(column.name, category);
        }
        return normalized;
      }
    }
    return normalized;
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
      return {
        sql: `${col} LIKE ? ESCAPE '!'`,
        params: [literalContainsPattern(arrayValue)],
      };
    }
    const byteType = isSqliteByteType(column.nativeType);
    if (
      (column.category === "binary" || byteType) &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const bound = this.coerceInputValue(val, column);
      // Text that reads like these bytes is shown the same way.
      return bound === val
        ? { sql: `${col} ${operator === "neq" ? "!=" : "="} ?`, params: [val] }
        : {
            sql: `${col} ${operator === "neq" ? "NOT IN" : "IN"} (?, ?)`,
            params: [bound, val],
          };
    }
    if (
      byteType &&
      typeof val === "string" &&
      (operator === "like" || operator === "ilike") &&
      /^0x[0-9a-f]*$/i.test(val)
    ) {
      const pattern = literalContainsPattern(val);
      return {
        sql: `(${col} LIKE ? ESCAPE '!' OR (typeof(${col}) = 'blob' AND '0x' || hex(${col}) LIKE ? ESCAPE '!'))`,
        params: [pattern, pattern],
      };
    }
    if (
      column.category === "decimal" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      const { numeric, text } = splitSqliteDecimalOperands(operator, val);
      if (text.length > 0) {
        const values = [
          ...(numeric.length > 0
            ? splitSqlFilterList(
                String(
                  super.normalizeFilterValue(column, "in", numeric.join(", ")),
                ),
              )
            : []),
          ...text,
        ];
        return operator === "in"
          ? {
              sql: `${col} IN (${values.map(() => "?").join(", ")})`,
              params: values,
            }
          : { sql: `${col} ${this.sqlOperator(operator)} ?`, params: values };
      }
    }
    if (
      column.category === "decimal" &&
      ["eq", "neq", "gt", "gte", "lt", "lte", "between", "in"].includes(
        operator,
      )
    ) {
      const normalized = super.normalizeFilterValue(column, operator, val);
      const filter =
        normalized === undefined
          ? null
          : this.buildOperandFilter(col, operator, normalized);
      if (filter) return filter;
    }
    if (
      this.hasBooleanSemantics(column) &&
      (operator === "eq" || operator === "neq")
    ) {
      const strVal = (typeof val === "string" ? val : val[0]).toLowerCase();
      if (strVal === "true" || strVal === "false") {
        // The column can also hold the text true, which the grid shows alike.
        return {
          sql: `${col} COLLATE NOCASE ${operator === "neq" ? "NOT IN" : "IN"} (?, ?)`,
          params: [strVal === "true" ? 1 : 0, strVal],
        };
      }
    }
    if (column.category === "integer" && !this.hasBooleanSemantics(column)) {
      if (operator === "between" && Array.isArray(val)) {
        return {
          sql: `${col} BETWEEN ? AND ?`,
          params: val.map(exactSqliteIntegerFilterToken),
        };
      }
      if (operator === "in" && typeof val === "string") {
        const parts = splitSqlFilterList(val).map(
          exactSqliteIntegerFilterToken,
        );
        return {
          sql: `${col} IN (${parts.map(() => "?").join(", ")})`,
          params: parts,
        };
      }
      if (typeof val === "string" && isComparisonFilterOperator(operator)) {
        return {
          sql: `${col} ${this.sqlOperator(operator)} ?`,
          params: [exactSqliteIntegerFilterToken(val)],
        };
      }
    }
    if (
      this.isNumericCategory(column.category) &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq") &&
      Number.isNaN(Number(val))
    ) {
      const sqlOp = operator === "neq" ? "!=" : this.sqlOperator(operator);
      return { sql: `${col} ${sqlOp} ?`, params: [val] };
    }
    if (
      this.isNumericCategory(column.category) &&
      typeof val === "string" &&
      !Number.isNaN(Number(val)) &&
      val !== ""
    ) {
      if (
        column.category === "float" &&
        (operator === "eq" || operator === "neq")
      ) {
        const numericValue = Number(val);
        if (!Number.isFinite(numericValue)) {
          const sqlOp = operator === "neq" ? "!=" : this.sqlOperator(operator);
          return { sql: `${col} ${sqlOp} ?`, params: [numericValue] };
        }
        // Text and blobs a column that is not STRICT keeps never equal a number
        // under SQLite's =. The cast finds a stored integer beyond 2^53 by the
        // double shown for it.
        return {
          sql:
            operator === "neq"
              ? `(typeof(${col}) IN ('text', 'blob') OR CAST(${col} AS REAL) != ?)`
              : `(typeof(${col}) IN ('integer', 'real') AND CAST(${col} AS REAL) = ?)`,
          params: [numericValue],
        };
      }
      const sqlOp = this.sqlOperator(operator);
      if (column.category === "integer" && /^[+-]?\d+$/.test(val)) {
        const big = BigInt(val);
        if (
          big > SQLITE_JS_SAFE_INTEGER_MAX ||
          big < SQLITE_JS_SAFE_INTEGER_MIN ||
          big > SQLITE_INT64_MAX ||
          big < SQLITE_INT64_MIN
        ) {
          return { sql: `${col} ${sqlOp} ?`, params: [val] };
        }
      }
      return { sql: `${col} ${sqlOp} ?`, params: [Number(val)] };
    }
    if (column.category === "date") {
      const literal = sqliteDateKeyExpression("?");
      if (operator === "between" && Array.isArray(val)) {
        return {
          sql: `${sqliteDateKeyExpression(col)} BETWEEN ${literal} AND ${literal}`,
          params: [val[0], val[0], val[1], val[1]],
        };
      }
      if (typeof val === "string" && operator === "in") {
        return sqliteTemporalInCondition(
          "date",
          col,
          sqliteDateKeyExpression(col),
          literal,
          splitSqlFilterList(val),
          (part) => [part, part],
        );
      }
      if (
        typeof val === "string" &&
        (operator === "eq" || operator === "neq") &&
        isSqliteStoredTextTemporalOperand("date", val)
      ) {
        return {
          sql: `${col} ${operator === "neq" ? "<>" : "="} ?`,
          params: [val],
        };
      }
      if (typeof val === "string" && isComparisonFilterOperator(operator)) {
        const sqlOp = operator === "neq" ? "!=" : this.sqlOperator(operator);
        return {
          sql: `${sqliteDateKeyExpression(col)} ${sqlOp} ${literal}`,
          params: [val, val],
        };
      }
    }
    if (column.category === "time" || column.category === "datetime") {
      const category = column.category;
      const temporal = SQLITE_TEMPORAL_FILTERS[category];
      const columnKey = temporal.columnKey(col);
      const { normalizeLiteral, operandKey } = temporal;
      if (operator === "between" && Array.isArray(val)) {
        const startLiteral = normalizeLiteral(val[0]);
        const endLiteral = normalizeLiteral(val[1]);
        if (!startLiteral || !endLiteral) {
          throw invalidSqliteTemporalFilterError(column.name, category);
        }
        return {
          sql: `${columnKey} BETWEEN ${operandKey} AND ${operandKey}`,
          params: [startLiteral, endLiteral],
        };
      }
      if (operator === "in" && typeof val === "string") {
        const parts = splitSqlFilterList(val);
        if (category === "time" && parts.length === 0) {
          throw invalidSqliteTemporalFilterError(column.name, category);
        }
        return sqliteTemporalInCondition(
          category,
          col,
          columnKey,
          operandKey,
          parts,
          (part) => {
            const literal = normalizeLiteral(part);
            if (!literal) {
              throw invalidSqliteTemporalFilterError(column.name, category);
            }
            return [literal];
          },
        );
      }
      if (isComparisonFilterOperator(operator) && typeof val === "string") {
        const literal = normalizeLiteral(val);
        if (literal) {
          const sqlOp = operator === "neq" ? "!=" : this.sqlOperator(operator);
          return {
            sql: `${columnKey} ${sqlOp} ${operandKey}`,
            params: [literal],
          };
        }
        if (operator === "eq" || operator === "neq") {
          return {
            sql: `${col} ${operator === "neq" ? "<>" : "="} ?`,
            params: [val],
          };
        }
        throw invalidSqliteTemporalFilterError(column.name, category);
      }
    }
    if (
      column.category === "text" &&
      column.sqliteUntyped &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      const params = (
        operator === "in" ? splitSqlFilterList(val) : [val]
      ).flatMap((entry) => {
        const numeric = sqliteNumericFilterBind(entry);
        return numeric === null ? [entry] : [entry, numeric];
      });
      if (operator !== "in" && params.length === 1) {
        return {
          sql: `${col} ${operator === "neq" ? "<>" : "="} ?`,
          params,
        };
      }
      return {
        sql: `${col} ${operator === "neq" ? "NOT IN" : "IN"} (${params.map(() => "?").join(", ")})`,
        params,
      };
    }
    if (operator === "between" || operator === "in") {
      const filter = this.buildOperandFilter(col, operator, val);
      if (filter) return filter;
    }
    const v = typeof val === "string" ? val : val[0];
    if (operator === "like" || operator === "ilike") {
      return {
        sql: `${col} LIKE ? ESCAPE '!'`,
        params: [literalContainsPattern(v)],
      };
    }
    if (
      (column.category === "text" || column.category === "uuid") &&
      (operator === "eq" || operator === "neq")
    ) {
      return {
        sql: `${col} ${operator === "neq" ? "<>" : "="} ?`,
        params: [v],
      };
    }
    return { sql: `${col} LIKE ?`, params: [`%${v}%`] };
  }
}
