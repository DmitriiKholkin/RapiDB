import { isIP } from "node:net";
import type { ClientConfig, PoolClient } from "pg";
import { Connection, DatabaseError, Pool, types as pgTypes } from "pg";
import type { DdlOnlyDbObjectKind } from "../../shared/dbObjectKinds";
import { isPostgresArrayPrimaryKeyValue } from "../../shared/postgresArrayRowIdentity";
import { isPostgresIntervalPrimaryKeyValue } from "../../shared/postgresIntervalRowIdentity";
import type { OperationCancellationContext } from "../../shared/safetyContracts";
import type { QueryResultSet } from "../../shared/webviewContracts";
import type { ConnectionConfig } from "../connectionManager";
import { getSshTcpForwardTransport } from "../driverRuntimeConfig";
import {
  type ResolvedConnectionTlsSettings,
  resolveConnectionTlsSettings,
} from "../services/connectionTls";
import { resolvePostgresPort } from "../services/postgresPort";
import { SqlTlsSocket } from "../services/sqlTlsSocket";
import { serializeArrayPreservingRawTokens } from "../utils/arraySerialization";
import { normalizeUnknownError } from "../utils/errorHandling";
import {
  canonicalizeJsonNumericValues,
  canonicalizeJsonPreservingRawNumbers,
  parseJsonPreservingRawNumbers,
  serializeCanonicalJson,
} from "../utils/jsonCanonical";
import { logger } from "../utils/logger";
import { jsonArrayLiteralToPgArrayLiteral } from "../utils/postgresArrayLiteral";
import {
  hasPostgresArrayBounds,
  parsePostgresArrayLiteral,
  parsePostgresBooleanArrayElement,
} from "../utils/postgresArrayParser";
import { isEmptyPostgresIntervalObject } from "../utils/queryResultFormatting";
import {
  hasSessionDependentBackslash,
  SESSION_BACKSLASH_MESSAGE,
  type SqlCapToken,
  scanSqlForCap,
} from "../utils/sqlStatementScan";
import {
  BaseDBDriver,
  canonicalizeApproximateNumericPersistedEditValue,
  canonicalizeExactNumericText,
  formatDatetimeForDisplay,
  isoToLocalDateStr,
  normalizeSqlDatetimeOffsetSpacing,
} from "./BaseDBDriver";
import { queryCollectionLimit } from "./boundedQueryRows";
import {
  interruptedAfterCommitFields,
  interruptedAfterCommitReport,
} from "./interruptedWriteReport";
import { literalContainsPattern } from "./literalContains";
import {
  getMetadataContext,
  withMetadataResource,
} from "./metadataCancellation";
import {
  isMutationNotExecutedError,
  MutationNotExecutedError,
} from "./mutationExecutionState";
import {
  addPostgresAffectedRows,
  BoundedPostgresQuery,
  isPostgresTransactionControlCommand,
  type PostgresPreparedStatement,
  type PostgresSavepointStatement,
  type PostgresScriptStatement,
} from "./postgresBoundedQuery";
import {
  isPostgresStatementRejection,
  PostgresStatementRejectedAndRolledBackError,
} from "./postgresStatementRejection";
import {
  isServerReportedQueryError,
  markQueryBatchRolledBack,
  markQueryNotSent,
  OpenTransactionRolledBackError,
  withReportedQueryError,
} from "./queryErrorOutcome";
import { markRequestRefusal } from "./requestRefusal";
import { splitSqlFilterList } from "./sqlFilterPrelude";
import {
  type IndexedPlaceholderOptions,
  indexedPlaceholderOffsets,
  replaceIndexedPlaceholders,
} from "./sqlPlaceholders";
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
  FilterConditionResult,
  FilterOperator,
  ForeignKeyMeta,
  IndexMeta,
  MutationSqlExpression,
  PaginationResult,
  PersistedEditCheckOptions,
  PersistedEditCheckResult,
  QueryColumnMeta,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableInfo,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  assertTransactionAffectedRows,
  DATETIME_SQL_RE,
  ISO_DATETIME_RE,
  resolveFilterOperators,
} from "./types";

const POSTGRES_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: [
    "table",
    "view",
    "materializedView",
    "function",
    "procedure",
    "sequence",
    "type",
  ],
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
    materializedView: {
      constraints: "not_applicable",
      triggers: "not_applicable",
    },
  },
};
const POSTGRES_POOL_MAX = 5;
const POSTGRES_BACKEND_CANCEL_TIMEOUT_MS = 2000;
const POSTGRES_SESSION_FLOAT_DIGITS_SQL = "SET extra_float_digits = 3";
const POSTGRES_SESSION_RESET_UNSUPPORTED_CODES = new Set([
  "0A000",
  "42601",
  "42704",
]);
const PG_GENERATED_KIND_EXPRESSION = "NULLIF(to_jsonb(a)->>'attgenerated', '')";
const PG_TABLE_SCOPE_UNKNOWN =
  "Could not determine PostgreSQL table inheritance scope. Refresh the table metadata before retrying.";

interface PostgresPoolWaitOperation {
  cancelled: boolean;
  wakePoolWait?: () => void;
  cancelPoolCheckout?: () => void;
}

interface PostgresQueryOperation extends PostgresPoolWaitOperation {
  requestToken?: number;
  client?: PoolClient;
}

const PG_OID_DATE = 1082;
const PG_OID_MONEY = 790;
const PG_OID_INT8 = 20;
const PG_OID_INT2 = 21;
const PG_OID_INT4 = 23;
const PG_OID_OID = 26;
const PG_OID_FLOAT4 = 700;
const PG_OID_FLOAT8 = 701;
const PG_OID_NUMERIC = 1700;
const PG_OID_TIMESTAMP = 1114;
const PG_OID_TIMESTAMPTZ = 1184;
const PG_OID_JSON = 114;
const PG_OID_JSONB = 3802;
const PG_OID_POINT = 600;
const PG_OID_CIRCLE = 718;
const PG_OID_INTERVAL = 1186;
const PG_ARRAY_NATIVE_TYPES = new Map<number, string>([
  [199, "json[]"],
  [651, "cidr[]"],
  [791, "money[]"],
  [1000, "boolean[]"],
  [1001, "bytea[]"],
  [1002, '"char"[]'],
  [1003, "name[]"],
  [1005, "smallint[]"],
  [1007, "integer[]"],
  [1008, "regproc[]"],
  [1009, "text[]"],
  [1014, "character[]"],
  [1015, "character varying[]"],
  [1016, "bigint[]"],
  [1017, "point[]"],
  [1021, "real[]"],
  [1022, "double precision[]"],
  [1028, "oid[]"],
  [1040, "macaddr[]"],
  [1041, "inet[]"],
  [1115, "timestamp without time zone[]"],
  [1182, "date[]"],
  [1183, "time without time zone[]"],
  [1185, "timestamp with time zone[]"],
  [1187, "interval[]"],
  [1231, "numeric[]"],
  [1270, "time with time zone[]"],
  [2951, "uuid[]"],
  [3807, "jsonb[]"],
  [3907, "numrange[]"],
]);
const PG_ARRAY_OIDS = [
  199, 1000, 1001, 1002, 1003, 1005, 1007, 1008, 1009, 1015, 1016, 1017, 1021,
  1022, 1028, 1115, 1182, 1185, 1187, 1231, 3807,
];

// Statements that run inside the script's implicit transaction and cannot
// commit anything on their own: when one of them fails, PostgreSQL rolls
// the whole script back. CALL and DO can commit, as can the statements
// that end a transaction; VACUUM, CLUSTER, REINDEX, CHECKPOINT and the
// commands below that "cannot run inside a transaction block" commit their
// own work. BEGIN turns the script's transaction into one that only an
// ending statement commits; RapiDB rolls back what a query leaves open.
const POSTGRES_IN_TRANSACTION_KEYWORDS = new Set([
  "begin",
  "start",
  "select",
  "insert",
  "update",
  "delete",
  "merge",
  "with",
  "values",
  "table",
  "create",
  "alter",
  "drop",
  "comment",
  "grant",
  "revoke",
  "truncate",
  "set",
  "reset",
]);
const POSTGRES_SELF_COMMITTING_DDL_TARGETS = new Set([
  "database",
  "subscription",
  "system",
  "tablespace",
]);
const POSTGRES_DDL_KEYWORDS = new Set(["alter", "create", "drop"]);
const POSTGRES_READ_STATEMENT_KEYWORDS = new Set([
  "explain",
  "select",
  "show",
  "table",
  "values",
]);

function postgresStatementWords(sql: string): string[][] | undefined {
  return postgresStatementTokens(sql)?.map(statementWordsOf);
}

// The top-level words, quoted identifiers and dots of each statement.
function postgresStatementTokens(sql: string): SqlCapToken[][] | undefined {
  const scan = (options?: { backslashes: "literal" | "escape" }) => {
    try {
      return statementTokensOf(scanSqlForCap(sql, "pg", options));
    } catch {
      return undefined;
    }
  };
  const tokens = scan();
  if (tokens) return tokens;
  // A backslash in a plain string: the statements are known when both ways
  // the session can read it split them the same.
  const literal = scan({ backslashes: "literal" });
  const escaped = scan({ backslashes: "escape" });
  return literal &&
    escaped &&
    JSON.stringify(literal.map(statementWordsOf)) ===
      JSON.stringify(escaped.map(statementWordsOf))
    ? literal
    : undefined;
}

function statementTokensOf(tokens: SqlCapToken[]): SqlCapToken[][] {
  const statements: SqlCapToken[][] = [];
  let current: SqlCapToken[] | undefined;
  for (const token of tokens) {
    if (token.kind === "symbol" && token.text === ";" && token.depth === 0) {
      current = undefined;
    } else if (
      token.depth === 0 &&
      (token.kind === "word" || token.kind === "quoted" || token.text === ".")
    ) {
      if (!current) {
        current = [];
        statements.push(current);
      }
      current.push(token);
    }
  }
  return statements;
}

function statementWordsOf(tokens: SqlCapToken[]): string[] {
  return tokens.map((token) =>
    token.kind === "quoted" ? "<identifier>" : token.text.toLowerCase(),
  );
}

// A savepoint name as PostgreSQL compares it: unquoted, folded to lower case
// (ASCII only, as in UTF-8 databases); longer names are cut to 63 bytes,
// which RapiDB does not follow.
function postgresSavepointName(tokens: SqlCapToken[]): string | undefined {
  const [token] = tokens;
  if (tokens.length !== 1) return undefined;
  const name =
    token.kind === "word"
      ? token.text.replace(/[A-Z]+/g, (letters) => letters.toLowerCase())
      : token.kind === "quoted" && token.text.startsWith('"')
        ? token.text.slice(1, -1).replaceAll('""', '"')
        : undefined;
  return name !== undefined && name !== "" && Buffer.byteLength(name) <= 63
    ? name
    : undefined;
}

/**
 * The script's SAVEPOINT, RELEASE and ROLLBACK statements, in order, for
 * telling what a ROLLBACK undid. Undefined when the text cannot be split.
 */
export function postgresSavepointStatements(
  sql: string,
): PostgresSavepointStatement[] | undefined {
  return postgresStatementTokens(sql)?.flatMap(
    (tokens): PostgresSavepointStatement[] => {
      const words = statementWordsOf(tokens);
      const named = (
        tag: PostgresSavepointStatement["tag"],
        from: number,
      ): PostgresSavepointStatement => {
        const start =
          words[from] === "savepoint" && tokens.length === from + 2
            ? from + 1
            : from;
        const savepoint = postgresSavepointName(tokens.slice(start));
        return savepoint === undefined
          ? { tag, unreadable: true }
          : { tag, savepoint };
      };
      if (words[0] === "savepoint") return [named("SAVEPOINT", 1)];
      if (words[0] === "release") return [named("RELEASE", 1)];
      if (words[0] !== "rollback" && words[0] !== "abort") return [];
      if (words[1] === "prepared") return [];
      const rest = words[1] === "work" || words[1] === "transaction" ? 2 : 1;
      if (words[rest] === "to") return [named("ROLLBACK", rest + 1)];
      const chain = words.slice(rest).join(" ");
      return chain === "" || chain === "and chain" || chain === "and no chain"
        ? [{ tag: "ROLLBACK" }]
        : [{ tag: "ROLLBACK", unreadable: true }];
    },
  );
}

// Statements of these kinds write. Under a top-level WITH, or explained by
// EXPLAIN ANALYZE (which runs the statement), the tag is SELECT or EXPLAIN.
const POSTGRES_HIDDEN_WRITE_WORDS = new Set([
  "insert",
  "update",
  "delete",
  "merge",
  "create",
  "execute",
  "refresh",
]);

function isPostgresHiddenWrite(tokens: SqlCapToken[]): boolean {
  const words = tokens
    .filter((token) => token.kind === "word")
    .map((token) => token.text.toLowerCase());
  const writes = words.some((word) => POSTGRES_HIDDEN_WRITE_WORDS.has(word));
  if (words[0] === "with") return writes;
  return (
    words[0] === "explain" &&
    writes &&
    (words.includes("analyze") || words.includes("analyse"))
  );
}

/**
 * DDL with IF [NOT] EXISTS, which reports its tag also when it found nothing
 * to do: "single" where one such clause decides about the whole statement
 * (PostgreSQL then says so in a NOTICE "…, skipping"), "multi" where it can
 * skip part and do the rest (several clauses or a list: DROP TABLE IF EXISTS
 * a, b).
 */
function postgresConditionalDdl(
  tokens: SqlCapToken[],
): "single" | "multi" | undefined {
  const top = tokens.filter((token) => token.depth === 0);
  const words = top.map((token) =>
    token.kind === "word" ? token.text.toLowerCase() : "",
  );
  if (!/^(create|drop|alter)$/.test(words[0] ?? "")) return undefined;
  const clauses = words.filter(
    (word, index) =>
      word === "if" &&
      (words[index + 1] === "exists" ||
        (words[index + 1] === "not" && words[index + 2] === "exists")),
  ).length;
  if (clauses === 0) return undefined;
  return clauses === 1 && !top.some((token) => token.text === ",")
    ? "single"
    : "multi";
}

/**
 * The transaction a PREPARE TRANSACTION, COMMIT PREPARED or ROLLBACK
 * PREPARED statement names: its identifier, or undefined where RapiDB cannot
 * read it.
 */
function postgresPreparedTransaction(
  tokens: SqlCapToken[],
): PostgresPreparedStatement | undefined {
  const words = tokens.map((token) =>
    token.kind === "word" ? token.text.toLowerCase() : "",
  );
  const action =
    words[0] === "prepare" && words[1] === "transaction"
      ? "prepare"
      : (words[0] === "commit" || words[0] === "rollback") &&
          words[1] === "prepared"
        ? words[0]
        : undefined;
  if (!action) return undefined;
  const text = tokens[2]?.text;
  // A plain '…' string; E'…' and $…$ ones are not read.
  const gid =
    tokens.length === 3 && tokens[2].kind === "literal" && /^'.*'$/s.test(text)
      ? text.slice(1, -1).replaceAll("''", "'")
      : undefined;
  return gid === undefined ? { action } : { action, gid };
}

/**
 * The statements PostgreSQL runs for the script, in order: the nth
 * CommandComplete completes the nth of them. `hiddenWrite`: the statement
 * can write under a SELECT or EXPLAIN tag (a data-modifying WITH, EXPLAIN
 * ANALYZE of a write). A SELECT that calls a function that writes is not
 * recognized. `statements` is undefined where RapiDB cannot split the text
 * as the server does (a BEGIN ATOMIC body holds semicolons of its own); the
 * script-wide `hiddenWrite` is then true unless the text was read.
 * `commitsInside`: the statement commits work of its own as it runs (see
 * PostgresCommitsInside); script-wide, whether any statement can.
 * `conditional`: DDL with IF [NOT] EXISTS (see postgresConditionalDdl);
 * script-wide `conditionalDdl`, whether any statement can be one.
 * `noticeSettingsFixed`: no statement can change which NOTICEs the
 * session receives or their language (client_min_messages, lc_messages).
 */
export function postgresScriptStatements(sql: string): {
  statements?: PostgresScriptStatement[];
  hiddenWrite: boolean;
  commitsInside: boolean;
  conditionalDdl: boolean;
  noticeSettingsFixed: boolean;
} {
  const split = (options?: { backslashes: "literal" | "escape" }) => {
    let tokens: SqlCapToken[];
    try {
      tokens = scanSqlForCap(sql, "pg", options);
    } catch {
      return undefined;
    }
    const statements: SqlCapToken[][] = [[]];
    for (const token of tokens) {
      if (token.kind === "symbol" && token.text === ";" && token.depth === 0)
        statements.push([]);
      else statements[statements.length - 1].push(token);
    }
    return statements.filter((statement) => statement.length > 0);
  };
  const words = (statements: SqlCapToken[][]) =>
    JSON.stringify(
      statements.map((statement) =>
        statement
          .filter((token) => token.kind !== "literal")
          .map((token) => token.text.toLowerCase()),
      ),
    );
  let statements = split();
  if (!statements) {
    // As in postgresStatementTokens: known where both readings agree.
    const literal = split({ backslashes: "literal" });
    const escaped = split({ backslashes: "escape" });
    statements =
      literal && escaped && words(literal) === words(escaped)
        ? literal
        : undefined;
  }
  if (!statements)
    return {
      hiddenWrite: true,
      commitsInside: true,
      conditionalDdl: true,
      noticeSettingsFixed: false,
    };
  const hiddenWrite = statements.some(isPostgresHiddenWrite);
  const conditionalDdl = statements.some(
    (statement) => postgresConditionalDdl(statement) !== undefined,
  );
  // SET, set_config() or a function's body naming either setting, RESET
  // ALL and DISCARD ALL, and code of a DO block or a procedure.
  const noticeSettingsFixed =
    !/client_min_messages|lc_messages|set_config/i.test(sql) &&
    !statements.some((statement) =>
      /^(reset|discard|do|call)$/i.test(
        statement[0]?.kind === "word" ? statement[0].text : "",
      ),
    );
  const commitsInside = statements.some(
    (statement) => postgresCommitsInside(statement) !== undefined,
  );
  const atomicBody = statements.some((statement) =>
    statement.some(
      (token, index) =>
        token.kind === "word" &&
        token.text.toLowerCase() === "begin" &&
        statement[index + 1]?.kind === "word" &&
        statement[index + 1].text.toLowerCase() === "atomic",
    ),
  );
  return atomicBody
    ? { hiddenWrite, commitsInside, conditionalDdl, noticeSettingsFixed }
    : {
        statements: statements.map((statement) => {
          const kind = postgresCommitsInside(statement);
          const conditional = postgresConditionalDdl(statement);
          const prepared = postgresPreparedTransaction(statement);
          return {
            hiddenWrite: isPostgresHiddenWrite(statement),
            ...(kind ? { commitsInside: kind } : {}),
            ...(conditional ? { conditional } : {}),
            ...(prepared ? { prepared } : {}),
          };
        }),
        hiddenWrite,
        commitsInside,
        conditionalDdl,
        noticeSettingsFixed,
      };
}

/**
 * Statements that commit work of their own as they run, sent on their own:
 * a CALL or DO, whose procedure or block can COMMIT, the CONCURRENTLY
 * statements, which commit in steps and leave the steps done when they fail,
 * and VACUUM, ANALYZE, CLUSTER and REINDEX ("maintenance"), which process
 * tables (also a partitioned table's partitions, a table's TOAST table) one
 * transaction at a time (live-checked: VACUUM (ANALYZE) a, b and REINDEX
 * SCHEMA left a done when b failed).
 */
export type PostgresCommitsInside =
  | "call-or-do"
  | "maintenance"
  | "create-index"
  | "reindex"
  | "drop-index"
  | "detach-partition";

function postgresCommitsInside(
  tokens: SqlCapToken[],
): PostgresCommitsInside | undefined {
  const words = tokens
    .filter((token) => token.kind === "word")
    .map((token) => token.text.toLowerCase());
  if (tokens[0]?.kind !== "word") return undefined;
  if (words[0] === "call" || words[0] === "do") return "call-or-do";
  // CONCURRENTLY anywhere: REINDEX also takes it among its (options).
  // REFRESH MATERIALIZED VIEW CONCURRENTLY runs in one transaction.
  if (!words.includes("concurrently"))
    return /^(vacuum|analyze|analyse|cluster|reindex)$/.test(words[0] ?? "")
      ? "maintenance"
      : undefined;
  if (words[0] === "reindex") return "reindex";
  if (words[0] === "create" && words.includes("index")) return "create-index";
  if (words[0] === "drop" && words[1] === "index") return "drop-index";
  if (words[0] === "alter" && words.includes("detach"))
    return "detach-partition";
  return undefined;
}

/**
 * What the failing statement can have left done before its error, when it
 * was sent on its own: a CALL or DO runs outside a transaction block, and
 * its procedure or block can COMMIT; a CONCURRENTLY statement commits in
 * steps. In a script of several statements PostgreSQL runs each in a
 * transaction block, where a procedure cannot COMMIT (live-checked:
 * "invalid transaction termination") and a CONCURRENTLY statement is refused,
 * and so in a read-only transaction RapiDB opened. A CONCURRENTLY statement
 * that failed with SQLSTATE class 42 (a syntax error, an unknown object, a
 * missing privilege) was refused before its first step. A CALL or DO is not
 * exempt: its code raises such errors as it runs, after a COMMIT too.
 * "unread": the script could not be split, and holds such a statement.
 */
function postgresFailureMayHaveCommitted(
  script: ReturnType<typeof postgresScriptStatements>,
  completedStatements: number,
  error: unknown,
): PostgresCommitsInside | "unread" | undefined {
  if (!script.statements) return script.commitsInside ? "unread" : undefined;
  const kind =
    script.statements.length === 1 && completedStatements === 0
      ? script.statements[0].commitsInside
      : undefined;
  if (
    kind !== undefined &&
    kind !== "call-or-do" &&
    error instanceof DatabaseError &&
    error.code?.startsWith("42")
  )
    return undefined;
  return kind;
}

function isPostgresInTransactionStatement([
  keyword,
  ...words
]: string[]): boolean {
  if (!POSTGRES_IN_TRANSACTION_KEYWORDS.has(keyword)) return false;
  if (!POSTGRES_DDL_KEYWORDS.has(keyword)) return true;
  const targetIndex = keyword === "create" && words[0] === "unique" ? 1 : 0;
  const target = words[targetIndex];
  if (keyword === "alter" && target === "table") {
    // ALTER TABLE [IF EXISTS] [ONLY] <table> DETACH PARTITION
    // <partition> CONCURRENTLY. Qualified names occupy multiple tokens.
    let index = words[1] === "if" && words[2] === "exists" ? 3 : 1;
    if (words[index] === "only") index++;
    index++;
    while (words[index] === ".") index += 2;
    if (words[index] === "detach" && words[index + 1] === "partition") {
      index += 3;
      while (words[index] === ".") index += 2;
      if (words[index] === "concurrently") return false;
    }
  }
  return (
    !POSTGRES_SELF_COMMITTING_DDL_TARGETS.has(target) &&
    !(target === "index" && words[targetIndex + 1] === "concurrently")
  );
}

export const POSTGRES_ROLLBACK_NOTE =
  "PostgreSQL rolled back the transactional changes. Non-transactional effects such as sequence advances or writes through dblink are not undone.";

export function wasPostgresBatchRolledBack(
  sql: string,
  error: unknown,
): boolean {
  // A fatal or connection error ends the session without the server saying
  // what became of the batch.
  if (!(error instanceof DatabaseError) || !isServerReportedQueryError(error))
    return false;
  const statements = postgresStatementWords(sql);
  if (!statements?.length) return false;
  if (
    statements.length === 1 &&
    POSTGRES_READ_STATEMENT_KEYWORDS.has(statements[0][0])
  )
    return false;
  return statements.every(isPostgresInTransactionStatement);
}

// Statements that, sent on their own, commit work of their own or run
// outside a transaction: a failure of one of them can follow work it kept.
const POSTGRES_SELF_COMMITTING_KEYWORDS = new Set([
  "call",
  "do",
  "vacuum",
  "cluster",
  "reindex",
  "checkpoint",
  "copy",
  "commit",
  "end",
  "prepare",
  "rollback",
]);

/**
 * Whether PostgreSQL rolled back everything a failed query did, when no
 * statement of it settled a transaction (`transactionSettled`): a query of
 * several statements runs in one transaction until a COMMIT, and so does a
 * single statement that is not one of those that commit on their own.
 */
export function wasPostgresFailureRolledBack(
  sql: string,
  error: unknown,
  transactionSettled: boolean,
): boolean {
  if (wasPostgresBatchRolledBack(sql, error)) return true;
  if (
    transactionSettled ||
    !(error instanceof DatabaseError) ||
    !isServerReportedQueryError(error)
  )
    return false;
  const statements = postgresStatementWords(sql);
  if (!statements?.length) return false;
  if (statements.length > 1) return true;
  // A keyword PostgreSQL does not know fails the parse: nothing ran.
  const [statement] = statements;
  return (
    !POSTGRES_SELF_COMMITTING_KEYWORDS.has(statement[0]) &&
    (!POSTGRES_IN_TRANSACTION_KEYWORDS.has(statement[0]) ||
      isPostgresInTransactionStatement(statement))
  );
}

// What a failing statement that commits as it runs can have left done.
const POSTGRES_MAY_HAVE_COMMITTED: Record<
  PostgresCommitsInside | "unread",
  string
> = {
  "call-or-do":
    "The failing statement is a CALL or DO sent on its own: its procedure or block runs outside a transaction block and may have committed work before its error, which RapiDB cannot tell.",
  maintenance:
    "The failing statement is a VACUUM, ANALYZE, CLUSTER or REINDEX sent on its own, which processes tables (and partitions) each in its own transaction: any tables it finished before the error stay processed.",
  "create-index":
    "The failing statement is a CREATE INDEX CONCURRENTLY, which commits in steps: it may have left an invalid index behind. Check pg_index.indisvalid for the index and drop it before a retry.",
  reindex:
    "The failing statement is a REINDEX ... CONCURRENTLY, which commits in steps: it may have left invalid copies of the indexes behind (names ending in _ccnew or _ccold). Check pg_index.indisvalid and drop them before a retry.",
  "drop-index":
    "The failing statement is a DROP INDEX CONCURRENTLY, which commits in steps: the index may be left in place, marked invalid. Check pg_index.indisvalid and run the DROP INDEX again.",
  "detach-partition":
    "The failing statement is an ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY, which commits in steps: the partition may be left pending detach. Complete it with ALTER TABLE ... DETACH PARTITION ... FINALIZE before a retry.",
  unread:
    "RapiDB could not split the script into statements as PostgreSQL does, and it holds a CALL, DO, CONCURRENTLY or maintenance (VACUUM, ANALYZE, CLUSTER, REINDEX) statement, which commits work of its own as it runs: the failing statement may have been one, and committed work before its error.",
};

/**
 * Whether the session receives NOTICEs (client_min_messages at NOTICE or
 * below) in English (lc_messages C, POSIX or en…), as reading a skipped
 * IF [NOT] EXISTS from its NOTICE needs. False where it cannot be read.
 */
async function postgresNoticesShowSkips(client: PoolClient): Promise<boolean> {
  try {
    const { rows } = await client.query<{
      level?: unknown;
      language?: unknown;
    }>(
      "SELECT current_setting('client_min_messages') AS level, current_setting('lc_messages') AS language",
    );
    const [row] = rows;
    return (
      /^(debug[1-5]?|log|notice)$/i.test(String(row?.level)) &&
      /^(c|posix|en)([_.@].*)?$/i.test(String(row?.language))
    );
  } catch {
    return false;
  }
}

/**
 * What a script's failure leaves of the transactions it prepared: they
 * outlive the session until a COMMIT PREPARED or ROLLBACK PREPARED.
 */
function postgresPreparedTransactionsNote(
  prepared: ReadonlyMap<string | undefined, unknown>,
): string | undefined {
  if (prepared.size === 0) return undefined;
  const names = [...prepared.keys()].map((gid) =>
    gid === undefined
      ? "one RapiDB could not read"
      : `'${gid.replaceAll("'", "''")}'`,
  );
  return `PREPARE TRANSACTION left prepared transaction ${names.join(", ")} (see pg_prepared_xacts): it is neither committed nor rolled back, holds its locks, and stays until COMMIT PREPARED or ROLLBACK PREPARED settles it.`;
}

export const POSTGRES_COPY_FROM_STDIN_MESSAGE =
  "RapiDB cannot run COPY ... FROM STDIN: it does not supply a COPY input stream, so the rows could not be sent. Use INSERT ... VALUES instead.";

/** Whether a statement of the script is a COPY that reads rows from the client. */
export function hasPostgresCopyFromStdin(sql: string): boolean {
  return (
    postgresStatementWords(sql)?.some((words) => {
      if (words[0] !== "copy") return false;
      // Column lists and a query are in parentheses, which these words skip.
      const from = words.findIndex((word) => word === "from" || word === "to");
      return words[from] === "from" && words[from + 1] === "stdin";
    }) ?? false
  );
}

type PostgresTransportOptions = Pick<
  ClientConfig,
  "host" | "stream" | "ssl"
> & { port: number };

type PostgresCancelConnection = Connection & {
  connect(port: number | string, host?: string): void;
  cancel(processID: number, secretKey: number): void;
};

function sendPostgresCancelRequest(
  transport: PostgresTransportOptions,
  target: { processID: number; secretKey: number },
): Promise<void> {
  return new Promise<void>((resolve) => {
    let connection: PostgresCancelConnection | undefined;
    let settled = false;
    const finish = (error?: unknown) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (error !== undefined) {
        logger.warn(
          `PostgreSQL backend cancel failed: ${normalizeUnknownError(error).message}`,
        );
      }
      connection?.stream.destroy();
      resolve();
    };
    const timer = setTimeout(
      () => finish(new Error("cancel request timed out")),
      POSTGRES_BACKEND_CANCEL_TIMEOUT_MS,
    );
    try {
      const cancelConnection = new Connection({
        stream: transport.stream,
        ssl: transport.ssl,
      }) as PostgresCancelConnection;
      connection = cancelConnection;
      cancelConnection.on("error", finish);
      cancelConnection.on("end", () => finish());
      cancelConnection.once("connect", () => {
        cancelConnection.cancel(target.processID, target.secretKey);
        cancelConnection.stream.end();
      });
      const host = transport.host || "localhost";
      const port = transport.port;
      if (host.startsWith("/")) {
        cancelConnection.connect(`${host}/.s.PGSQL.${port}`);
      } else {
        cancelConnection.connect(port, host);
      }
    } catch (error) {
      finish(error);
    }
  });
}

function postgresQueryColumnMeta(dataTypeID?: number): QueryColumnMeta {
  if (dataTypeID === undefined) {
    return { category: null };
  }
  if (
    dataTypeID === PG_OID_INT2 ||
    dataTypeID === PG_OID_INT4 ||
    dataTypeID === PG_OID_INT8 ||
    dataTypeID === PG_OID_OID
  ) {
    return { category: "integer" };
  }
  if (dataTypeID === PG_OID_NUMERIC) {
    return { category: "decimal" };
  }
  if (dataTypeID === PG_OID_MONEY) {
    return { category: "decimal" };
  }
  if (dataTypeID === PG_OID_FLOAT4 || dataTypeID === PG_OID_FLOAT8) {
    return { category: "float" };
  }
  if (dataTypeID === PG_OID_TIMESTAMP || dataTypeID === PG_OID_TIMESTAMPTZ) {
    return { category: "datetime" };
  }
  if (dataTypeID === PG_OID_JSON || dataTypeID === PG_OID_JSONB) {
    return { category: "json" };
  }
  if (dataTypeID === PG_OID_POINT || dataTypeID === PG_OID_CIRCLE) {
    return { category: "spatial" };
  }
  if (dataTypeID === PG_OID_INTERVAL) {
    return { category: "interval" };
  }
  const arrayNativeType = PG_ARRAY_NATIVE_TYPES.get(dataTypeID);
  if (arrayNativeType !== undefined) {
    return { category: "array", nativeType: arrayNativeType };
  }
  return { category: null };
}
pgTypes.setTypeParser(PG_OID_DATE, (val: string) => val);
pgTypes.setTypeParser(PG_OID_MONEY, (val: string) => val);
pgTypes.setTypeParser(PG_OID_NUMERIC, (val: string) => val);
pgTypes.setTypeParser(PG_OID_TIMESTAMP, (val: string) => val);
pgTypes.setTypeParser(PG_OID_TIMESTAMPTZ, (val: string) => val);
pgTypes.setTypeParser(PG_OID_JSON, (val: string) => val);
pgTypes.setTypeParser(PG_OID_JSONB, (val: string) => val);
const parseLegacyInterval = pgTypes.getTypeParser(PG_OID_INTERVAL, "text");
// The stock parser silently accepts partial matches. Only use it for text it
// understands completely; return ISO, postgres_verbose and SQL-standard
// spellings as supplied by the server rather than displaying a wrong value.
const POSTGRES_LEGACY_INTERVAL_TEXT =
  /^(?=[+\-\d])(?:[+-]?\d+ years? ?)?(?:[+-]?\d+ mons? ?)?(?:[+-]?\d+ days? ?)?(?:[+-]?\d+:\d{2}:\d{2}(?:\.\d{1,6})?)?$/;
pgTypes.setTypeParser(PG_OID_INTERVAL, (value: string) =>
  POSTGRES_LEGACY_INTERVAL_TEXT.test(value)
    ? parseLegacyInterval(value)
    : value,
);
// PostgreSQL writes the "[lower:upper]=" prefix only when a lower bound is not
// 1. A JavaScript array cannot carry it, so such a value keeps the server's
// own text; '[0:2]={10,20,30}' and '{10,20,30}' must not read the same.
// Every built-in array type RapiDB knows goes through this check, also those
// left to pg-types' own parsers (uuid[], inet[], money[], …): default-bound
// values go to that type's parser, bounded ones keep the text. Array types
// without a parser (enum and other user-defined arrays) arrive as text.
for (const oid of PG_ARRAY_NATIVE_TYPES.keys()) {
  const parseDefaultBounds: (value: string) => unknown = PG_ARRAY_OIDS.includes(
    oid,
  )
    ? (value) =>
        parsePostgresArrayLiteral(
          value,
          oid === 1000 ? parsePostgresBooleanArrayElement : undefined,
        )
    : pgTypes.getTypeParser(oid, "text");
  pgTypes.setTypeParser(oid, (value: string) => {
    if (hasPostgresArrayBounds(value.trimStart())) {
      parsePostgresArrayLiteral(value);
      return value;
    }
    return parseDefaultBounds(value);
  });
}

const PG_GEOMETRIC_TYPES = new Set([
  "point",
  "line",
  "lseg",
  "box",
  "path",
  "polygon",
  "circle",
]);
// A name value longer than this many bytes is truncated on conversion.

function pgIdentityGenerationKind(
  identityKind: string | null | undefined,
): ColumnMeta["identityGeneration"] {
  if (identityKind === "a") {
    return "always";
  }
  if (identityKind === "d") {
    return "by_default";
  }
  return undefined;
}

function normalizeJsonFilterValue(value: string): string | null {
  const trimmed = value.trim();
  if (trimmed === "") {
    return null;
  }
  return trimmed;
}

function isPointValue(value: object): value is {
  x: unknown;
  y: unknown;
} {
  return "x" in value && "y" in value && Object.keys(value).length === 2;
}
function isCircleValue(value: object): value is {
  x: unknown;
  y: unknown;
  radius: unknown;
} {
  return (
    "x" in value &&
    "y" in value &&
    "radius" in value &&
    Object.keys(value).length === 3
  );
}
function hasFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}
function trimPostgresIntervalNumber(value: number): string {
  if (Number.isInteger(value)) {
    return String(value);
  }
  return value
    .toString()
    .replace(/(\.\d*?[1-9])0+$/, "$1")
    .replace(/\.0+$/, "");
}
function formatPostgresIntervalLikeValue(value: object): string | null {
  const record = value as Record<string, unknown>;
  const knownKeys = new Set([
    "years",
    "months",
    "days",
    "hours",
    "minutes",
    "seconds",
    "milliseconds",
    "microseconds",
  ]);
  const keys = Object.keys(record);
  if (keys.length === 0) {
    return isEmptyPostgresIntervalObject(value) ? "P0D" : null;
  }
  if (
    keys.some((key) => !knownKeys.has(key)) ||
    keys.some((key) => !hasFiniteNumber(record[key]))
  ) {
    return null;
  }

  const years = hasFiniteNumber(record.years) ? record.years : 0;
  const months = hasFiniteNumber(record.months) ? record.months : 0;
  const days = hasFiniteNumber(record.days) ? record.days : 0;
  const hours = hasFiniteNumber(record.hours) ? record.hours : 0;
  const minutes = hasFiniteNumber(record.minutes) ? record.minutes : 0;
  const seconds = hasFiniteNumber(record.seconds) ? record.seconds : 0;
  const milliseconds = hasFiniteNumber(record.milliseconds)
    ? record.milliseconds
    : 0;
  const microseconds = hasFiniteNumber(record.microseconds)
    ? record.microseconds
    : 0;

  const normalizedSeconds =
    seconds + milliseconds / 1000 + microseconds / 1_000_000;
  let iso = "P";
  if (years !== 0) iso += `${trimPostgresIntervalNumber(years)}Y`;
  if (months !== 0) iso += `${trimPostgresIntervalNumber(months)}M`;
  if (days !== 0) iso += `${trimPostgresIntervalNumber(days)}D`;
  if (hours !== 0 || minutes !== 0 || normalizedSeconds !== 0) {
    iso += "T";
    if (hours !== 0) iso += `${trimPostgresIntervalNumber(hours)}H`;
    if (minutes !== 0) iso += `${trimPostgresIntervalNumber(minutes)}M`;
    if (normalizedSeconds !== 0) {
      iso += `${trimPostgresIntervalNumber(normalizedSeconds)}S`;
    }
  }

  return iso === "P" ? "P0D" : iso;
}
function isPgTrue(value: unknown): boolean {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return value === 1;
  return (
    typeof value === "string" &&
    ["true", "t", "1"].includes(value.toLowerCase())
  );
}
function toOptionalNumber(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  if (typeof value !== "string") {
    return undefined;
  }
  const normalized = value.trim();
  if (normalized === "") {
    return undefined;
  }
  const parsed = Number(normalized);
  return Number.isFinite(parsed) ? parsed : undefined;
}
function pgIdentityKind(value: unknown): "" | "a" | "d" {
  return value === "a" || value === "d" ? value : "";
}
function pgIdentityClause(value: unknown): string {
  const identityKind = pgIdentityKind(value);
  if (identityKind === "a") {
    return " GENERATED ALWAYS AS IDENTITY";
  }
  if (identityKind === "d") {
    return " GENERATED BY DEFAULT AS IDENTITY";
  }
  return "";
}
function escapePostgresPreviewString(value: string): string {
  return value.replace(/'/g, "''");
}
function normalizeTemporalSearchValue(value: string): string {
  const trimmed = value.trim();
  const normalizedSql = normalizeSqlDatetimeOffsetSpacing(
    trimmed.replace("T", " "),
  );
  if (ISO_DATETIME_RE.test(trimmed) || DATETIME_SQL_RE.test(normalizedSql)) {
    return literalContainsPattern(
      normalizedSql
        .replace(/(\.\d*?[1-9])0+(?=[Zz+-]|$)/, "$1")
        .replace(/\.0+(?=[Zz+-]|$)/, "")
        .replace(/[zZ]$/, "")
        .replace(/[+-]\d{2}(?::?\d{2})?$/, ""),
    ).replace(" ", "%");
  }
  return literalContainsPattern(trimmed);
}
function normalizePostgresTemporalValue(value: string): string {
  const trimmed = value.trim().replace(/^(["'])(.*)\1$/s, "$2");
  const normalizedSql = normalizeSqlDatetimeOffsetSpacing(
    trimmed.replace("T", " "),
  );
  if (ISO_DATETIME_RE.test(trimmed) || DATETIME_SQL_RE.test(normalizedSql)) {
    return normalizedSql
      .replace(/(\.\d*?[1-9])0+(?=[Zz+-]|$)/, "$1")
      .replace(/\.0+(?=[Zz+-]|$)/, "");
  }
  return trimmed;
}
function postgresTemporalCastType(
  column: Pick<ColumnTypeMeta, "category" | "nativeType">,
): "date" | "time" | "timetz" | "timestamp" | "timestamptz" {
  const nativeType = column.nativeType.toLowerCase();
  if (column.category === "date") {
    return "date";
  }
  if (column.category === "time") {
    return nativeType.includes("with time zone") || nativeType === "timetz"
      ? "timetz"
      : "time";
  }
  return nativeType.includes("with time zone") ? "timestamptz" : "timestamp";
}
function approximateNumericFilterTolerance(rawValue: string): number {
  const fraction = /\.(\d+)/.exec(rawValue)?.[1].length ?? 0;
  const precision = Math.min(Math.max(fraction + 2, 6), 12);
  return 10 ** -precision;
}

function parsePostgresRoutineIdentity(value: string | undefined): {
  oid: string;
} | null {
  if (!value) {
    return null;
  }

  const match = /^oid:(\d+)$/.exec(value.trim());
  if (!match) {
    return null;
  }

  return { oid: match[1] };
}

function safeJsonStringify(value: unknown): string {
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}

function postgresArrayElementType(nativeType: string): string | undefined {
  const type = nativeType.trim().toLowerCase();
  let elementType: string;
  if (type.endsWith("[]")) {
    elementType = type.replace(/(?:\[\])+$/, "");
  } else if (type.startsWith("_")) {
    elementType = type.slice(1);
  } else {
    return undefined;
  }
  return elementType
    .replace(/^pg_catalog\./, "")
    .replace(/\(\s*\d+(?:\s*,\s*-?\d+)?\s*\)$/, "")
    .trim();
}

function postgresArrayElementKind(
  nativeType: string,
):
  | "numeric"
  | "boolean"
  | "json"
  | "jsonb"
  | "temporal"
  | "geometric"
  | "other" {
  const elementType = postgresArrayElementType(nativeType);
  if (elementType === undefined) return "other";
  if (["boolean", "bool"].includes(elementType)) return "boolean";
  if (elementType === "json") return "json";
  if (elementType === "jsonb") return "jsonb";
  if (
    /^(?:date|time|timetz|timestamp|timestamptz|interval)(?![a-z0-9_])/.test(
      elementType,
    )
  )
    return "temporal";
  if (PG_GEOMETRIC_TYPES.has(elementType)) return "geometric";
  if (
    [
      "smallint",
      "integer",
      "bigint",
      "int2",
      "int4",
      "int8",
      "numeric",
      "decimal",
      "real",
      "double precision",
      "float4",
      "float8",
      "oid",
      "xid",
      "cid",
    ].includes(elementType)
  )
    return "numeric";
  return "other";
}

// The element delimiter of a PostgreSQL array column: pg_type.typdelim from
// the catalog, else box's ";" (the only built-in that is not ",").
function postgresArrayDelimiter(
  column: Pick<ColumnTypeMeta, "nativeType" | "postgresArrayDelimiter">,
): string {
  return (
    column.postgresArrayDelimiter ??
    (postgresArrayElementType(column.nativeType) === "box" ? ";" : ",")
  );
}

function normalizePostgresArrayTextForDisplay(
  value: string,
  nativeType: string,
  delimiter: string,
): string {
  const trimmed = value.trim();
  if (trimmed === "" || postgresArrayElementType(nativeType) === "box") {
    return value;
  }
  if (hasPostgresArrayBounds(trimmed)) {
    // Non-default bounds: the server's text is the only exact form.
    parsePostgresArrayLiteral(trimmed, undefined, delimiter);
    return trimmed;
  }
  if (trimmed.startsWith("{")) {
    const parsed = parsePostgresArrayLiteral(
      trimmed,
      postgresArrayElementKind(nativeType) === "boolean"
        ? parsePostgresBooleanArrayElement
        : undefined,
      delimiter,
    );
    if (Array.isArray(parsed)) {
      return serializeArrayPreservingRawTokens(
        parsed,
        postgresArrayElementKind(nativeType) === "numeric",
      );
    }
    return value;
  }
  if (trimmed.startsWith("[")) {
    const parsed = parseJsonPreservingRawNumbers(trimmed);
    if (parsed !== undefined && Array.isArray(parsed)) {
      return serializeCanonicalJson(parsed);
    }
    return value;
  }
  return value;
}

function postgresArrayElementCanonicalizer(
  nativeType: string,
): ((token: string) => string) | null {
  const elementType = postgresArrayElementType(nativeType);
  if (elementType === undefined) return null;
  if (elementType === "json") {
    return (token) => canonicalizeJsonPreservingRawNumbers(token) ?? token;
  }
  if (elementType === "jsonb") {
    return (token) => canonicalizeJsonNumericValues(token) ?? token;
  }
  if (["real", "float4", "double precision", "float8"].includes(elementType)) {
    const significantDigits = ["real", "float4"].includes(elementType) ? 7 : 17;
    return (token) =>
      canonicalizePostgresFloatSpecial(token)?.canonical ??
      canonicalizeApproximateNumericPersistedEditValue(token, significantDigits)
        ?.canonical ??
      token;
  }
  if (postgresArrayElementKind(nativeType) === "numeric") {
    return (token) =>
      canonicalizeExactNumericText(token) ??
      canonicalizePostgresFloatSpecial(token)?.canonical ??
      token;
  }
  if (elementType === "uuid") {
    return (token) => {
      const normalized = normalizePostgresUuidInput(token);
      return typeof normalized === "string" ? normalized.toLowerCase() : token;
    };
  }
  if (["char", "bpchar", "character"].includes(elementType)) {
    return (token) => token.replace(/ +$/, "");
  }
  return null;
}

function postgresArrayComparisonType(
  column: Pick<ColumnTypeMeta, "nativeType" | "baseType">,
): string | null {
  if (column.baseType !== undefined) return column.baseType;
  return postgresArrayElementType(column.nativeType)?.includes(".")
    ? null
    : column.nativeType;
}

function canonicalizePostgresArrayElements(
  value: unknown,
  canonicalizeElement: (token: string) => string,
  delimiter: string,
): unknown {
  if (typeof value !== "string" || !value.trim().startsWith("[")) {
    return value;
  }
  try {
    return serializeArrayPreservingRawTokens(
      parsePostgresArrayLiteral(
        jsonArrayLiteralToPgArrayLiteral(value, delimiter),
        canonicalizeElement,
        delimiter,
      ),
      false,
    );
  } catch {
    return value;
  }
}

function isBoundedPostgresArrayText(value: unknown): value is string {
  return typeof value === "string" && hasPostgresArrayBounds(value.trim());
}

// The lower bounds (none where all are 1, PostgreSQL's default, which its
// output leaves out) and the elements, whose shape gives the upper bounds:
// '[0:1]={1,2}' and '{1,2}' compare as different values, '[1:2]={1,2}' and
// '{1,2}', or '[+0:+1]=…' and '[0:1]=…', as the same.
function canonicalizePostgresArrayWithBounds(
  value: unknown,
  parseElement: (token: string) => unknown,
  delimiter: string,
): { canonical: string } | null {
  try {
    let lowerBounds: number[] = [];
    let literal: string;
    if (isBoundedPostgresArrayText(value)) {
      const trimmed = value.trim();
      const equals = trimmed.indexOf("=");
      const prefix = trimmed.slice(0, equals).trimEnd();
      // Checks the bounds against the shape and PostgreSQL's limits.
      parsePostgresArrayLiteral(trimmed, undefined, delimiter);
      lowerBounds = Array.from(prefix.matchAll(/\[([+-]?\d+):/g), (match) =>
        Number(match[1]),
      );
      if (lowerBounds.every((bound) => bound === 1)) lowerBounds = [];
      literal = trimmed.slice(equals + 1);
    } else if (Array.isArray(value)) {
      literal = jsonArrayLiteralToPgArrayLiteral(
        JSON.stringify(value),
        delimiter,
      );
    } else if (typeof value === "string") {
      literal = jsonArrayLiteralToPgArrayLiteral(value, delimiter);
    } else {
      return null;
    }
    const elements = parsePostgresArrayLiteral(
      literal,
      parseElement,
      delimiter,
    );
    return {
      canonical: `${JSON.stringify(lowerBounds)}=${JSON.stringify(elements)}`,
    };
  } catch {
    return null;
  }
}

function normalizePostgresBooleanInput(value: unknown): unknown {
  if (value === 1) return true;
  if (value === 0) return false;
  if (typeof value !== "string") return value;
  const token = value.trim().toLowerCase();
  if (token === "") return value;
  const truthy = ["true", "yes", "on", "1"].some((word) =>
    word.startsWith(token),
  );
  const falsy = ["false", "no", "off", "0"].some((word) =>
    word.startsWith(token),
  );
  return truthy !== falsy ? truthy : value;
}

function normalizePostgresBooleanArrayInput(value: unknown): unknown {
  if (Array.isArray(value))
    return value.map(normalizePostgresBooleanArrayInput);
  if (value === null) return null;
  const normalized = normalizePostgresBooleanInput(value);
  if (typeof normalized === "boolean") return normalized;
  throw new Error("Invalid PostgreSQL boolean array input element");
}

function normalizePostgresUuidInput(value: unknown): unknown {
  if (typeof value !== "string") return value;
  const token = value.trim().replace(/^\{(.*)\}$/, "$1");
  if (!/^[0-9a-f]{4}(?:-?[0-9a-f]{4}){7}$/i.test(token)) return value;
  const hex = token.replace(/-/g, "").toLowerCase();
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function canonicalizePostgresFloatSpecial(
  value: unknown,
): { canonical: string } | null {
  if (typeof value === "number" && !Number.isFinite(value)) {
    return { canonical: String(value) };
  }
  if (typeof value !== "string") return null;
  const token = value.trim().toLowerCase();
  if (/^[+-]?nan(?:\([a-z0-9_]*\))?$/.test(token)) {
    return { canonical: "NaN" };
  }
  if (/^[+-]?inf(?:inity)?$/.test(token)) {
    return { canonical: token.startsWith("-") ? "-Infinity" : "Infinity" };
  }
  return null;
}

export class PostgresDriver extends BaseDBDriver {
  protected override getQueryEditorSqlDialect() {
    return "postgresql" as const;
  }

  private pool: Pool | null = null;
  private readonly databasePools = new Map<string, Pool>();
  // Bind scope to the catalog metadata snapshot, not the name alone or the webview.
  private readonly tableDataReferences = new WeakMap<
    readonly ColumnTypeMeta[],
    { database: string; schema: string; table: string; sql: string }
  >();
  private readonly pendingPools = new Set<Pool>();
  private readonly catalogSessions = new Map<
    Pool,
    { client?: PoolClient; cancelled: boolean }
  >();
  private readonly poolClosures = new WeakMap<Pool, Promise<void>>();
  private connectionEpoch = 0;
  private connectionAttempt: Promise<void> | null = null;
  private connectionAbortController?: AbortController;
  private publishedConnectionAttempt: Promise<void> | null = null;
  private readonly config: ConnectionConfig;
  private transport?: PostgresTransportOptions;
  private _connected = false;
  private connectedDatabaseName = "";
  private timeoutRecoveryInFlight: Promise<void> | null = null;
  private readonly activeTransactionClients = new Set<PoolClient>();
  private readonly intervalKeyPreviews = new WeakMap<
    Buffer,
    { sql: string; preview: string }
  >();
  private readonly activeQueryClients = new Set<PoolClient>();
  private readonly activeQueryOperations = new Set<PostgresQueryOperation>();
  private sessionResetUnsupported = false;
  private requirePool(database?: string): Pool {
    if (!this.pool) {
      throw new Error("[RapiDB] PostgreSQL connection is not open");
    }
    if (
      !database ||
      database === this.connectedDatabaseName ||
      database === this.config.database
    ) {
      return this.metadataPool(this.pool);
    }
    let pool = this.databasePools.get(database);
    if (!pool) {
      pool = this.createPool(database);
      pool.on("error", (error) => {
        logger.error(`PostgreSQL pool error (${database})`, error);
      });
      this.databasePools.set(database, pool);
    }
    return this.metadataPool(pool);
  }
  private metadataPool(pool: Pool): Pool {
    const metadata = getMetadataContext();
    if (!metadata) return pool;
    return new Proxy(pool, {
      get: (target, property) => {
        if (property === "query")
          return async (...args: unknown[]) => {
            const operation: PostgresPoolWaitOperation = { cancelled: false };
            let client: PoolClient | undefined;
            const cancel = () => {
              operation.wakePoolWait?.();
              operation.cancelPoolCheckout?.();
              const owned = client;
              client = undefined;
              if (owned) return this.discardAfterCancel([owned]);
            };
            return withMetadataResource(cancel, async () => {
              try {
                client = await this.acquirePoolClient(operation, pool, () =>
                  metadata.signal.throwIfAborted(),
                );
                metadata.signal.throwIfAborted();
                return await Reflect.apply(client.query, client, args);
              } finally {
                const owned = client;
                client = undefined;
                owned?.release(metadata.signal.aborted);
              }
            });
          };
        const value = Reflect.get(target, property, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
  }
  private connectionTransport(
    tlsSettings: ResolvedConnectionTlsSettings | undefined,
  ): PostgresTransportOptions {
    const forwardedTransport = getSshTcpForwardTransport(this.config);
    const endpointHost = forwardedTransport?.localHost ?? this.config.host;
    const endpointPort =
      forwardedTransport?.localPort ?? resolvePostgresPort(this.config.port);
    const tlsIdentity = tlsSettings?.servername?.replace(/^\[|\]$/g, "");
    return {
      host: tlsIdentity ?? endpointHost,
      port: endpointPort,
      stream: tlsIdentity
        ? () =>
            new SqlTlsSocket(
              endpointHost || "localhost",
              endpointPort,
              tlsIdentity,
            )
        : undefined,
      ssl: tlsSettings
        ? {
            rejectUnauthorized: tlsSettings.rejectUnauthorized,
            servername:
              tlsIdentity && isIP(tlsIdentity)
                ? undefined
                : tlsSettings.servername,
            ca: tlsSettings.ca,
            cert: tlsSettings.cert,
            key: tlsSettings.key,
            passphrase: tlsSettings.passphrase,
            checkServerIdentity: tlsSettings.checkServerIdentity,
          }
        : this.config.tls?.mode === "disabled"
          ? false
          : undefined,
    };
  }
  private createPool(
    database: string,
    max = 5,
    applicationName?: string,
  ): Pool {
    if (!this.transport) {
      throw new Error("[RapiDB] PostgreSQL connection transport is not set");
    }
    const dbOperationTimeoutMs = this.getDbOperationTimeoutMs();
    return new Pool({
      ...this.transport,
      database,
      user: this.config.username,
      password: this.config.password,
      max,
      ...(applicationName ? { application_name: applicationName } : {}),
      keepAlive: true,
      keepAliveInitialDelayMillis: 60000,
      connectionTimeoutMillis: this.getConnectionTimeoutMs(),
      query_timeout: dbOperationTimeoutMs,
      statement_timeout: dbOperationTimeoutMs,
      idleTimeoutMillis: 30000,
      onConnect: async (client) => {
        await client
          .query(POSTGRES_SESSION_FLOAT_DIGITS_SQL)
          .catch(() => undefined);
      },
    });
  }
  private async withDatabasePool<T>(
    database: string,
    run: (pool: Pool) => Promise<T>,
  ): Promise<T> {
    return run(this.requirePool(database));
  }

  private async withCatalogClient<T>(
    database: string,
    run: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    this.requirePool();
    const epoch = this.connectionEpoch;
    const pool = this.createPool(
      database || this.connectedDatabaseName || this.config.database || "",
      1,
      "RapiDB catalog DDL",
    );
    const session: { client?: PoolClient; cancelled: boolean } = {
      cancelled: false,
    };
    this.catalogSessions.set(pool, session);
    const metadata = getMetadataContext();
    const cancelCatalog = () => {
      session.cancelled = true;
      const owned = session.client;
      session.client = undefined;
      void (owned ? this.discardAfterCancel([owned]) : Promise.resolve())
        .then(() => this.closePool(pool))
        .catch(() => undefined);
    };
    metadata?.cleanups.add(cancelCatalog);
    pool.on("error", (error) =>
      logger.error("PostgreSQL catalog pool error", error),
    );
    let failed = false;
    try {
      const client = await pool.connect();
      if (session.cancelled || epoch !== this.connectionEpoch) {
        client.release(true);
        throw new Error("[RapiDB] PostgreSQL catalog session cancelled");
      }
      session.client = client;
      const result = await withMetadataResource(
        () => {
          const owned = session.client;
          session.client = undefined;
          if (owned) return this.discardAfterCancel([owned]);
        },
        () => run(client),
      );
      this.assertConnectionEpoch(epoch);
      return result;
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      const client = session.client;
      session.client = undefined;
      try {
        client?.release(true);
        const closing = this.closePool(pool);
        if (failed)
          await closing.catch((error) =>
            logger.error("PostgreSQL catalog cleanup error", error),
          );
        else await closing;
      } finally {
        metadata?.cleanups.delete(cancelCatalog);
        this.catalogSessions.delete(pool);
      }
    }
  }
  constructor(
    config: ConnectionConfig,
    timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
  ) {
    super(timeoutSettingsProvider);
    this.config = config;
  }
  connect(): Promise<void> {
    if (this.connectionAttempt) return this.connectionAttempt;
    const epoch = ++this.connectionEpoch;
    this.sessionResetUnsupported = false;
    const abortController = new AbortController();
    this.connectionAbortController = abortController;
    this._connected = false;
    this.connectedDatabaseName = "";
    this.publishedConnectionAttempt = null;
    const cleanup = this.closeOwnedPools().catch(() => undefined);
    const attempt: Promise<void> = cleanup
      .then(() => this.openConnection(epoch, attempt, abortController.signal))
      .finally(() => {
        if (this.connectionAttempt === attempt) this.connectionAttempt = null;
        if (this.connectionAbortController === abortController) {
          this.connectionAbortController = undefined;
        }
      });
    this.connectionAttempt = attempt;
    return attempt;
  }

  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw new DOMException(
        "[RapiDB] PostgreSQL connection attempt cancelled",
        "AbortError",
      );
    }
  }

  private async openConnection(
    epoch: number,
    attempt: Promise<void>,
    signal: AbortSignal,
  ): Promise<void> {
    this.assertConnectionEpoch(epoch);
    const tlsSettings = await resolveConnectionTlsSettings(this.config, signal);
    this.assertConnectionEpoch(epoch);
    this.transport = this.connectionTransport(tlsSettings);
    const pool = this.createPool(this.config.database ?? "");
    this.pendingPools.add(pool);
    pool.on("error", (err) => {
      logger.error("PostgreSQL pool error", err);
      if (epoch === this.connectionEpoch && this.pool === pool) {
        this._connected = false;
      }
    });
    try {
      let databaseName: string;
      const client = await pool.connect();
      try {
        this.assertConnectionEpoch(epoch);
        const databaseRes = await client.query<{ name: string }>(
          `SELECT current_database() AS name`,
        );
        this.assertConnectionEpoch(epoch);
        databaseName = databaseRes.rows[0]?.name ?? this.config.database ?? "";
      } finally {
        if (epoch !== this.connectionEpoch) client.release(true);
        else client.release();
      }
      this.assertConnectionEpoch(epoch);
      this.pendingPools.delete(pool);
      this.pool = pool;
      this.connectedDatabaseName = databaseName;
      this.publishedConnectionAttempt = attempt;
      this._connected = true;
    } catch (error) {
      this.pendingPools.delete(pool);
      await this.closePool(pool).catch(() => undefined);
      throw error;
    }
  }

  async cancelConnectionAttempt(attempt: Promise<unknown>): Promise<void> {
    if (
      attempt === this.connectionAttempt ||
      attempt === this.publishedConnectionAttempt
    ) {
      await this.disconnect();
    }
  }

  async disconnect(): Promise<void> {
    const cancelTransport = this.cancelTransport();
    const discarded: PoolClient[] = [];
    ++this.connectionEpoch;
    this.connectionAbortController?.abort();
    this.connectionAbortController = undefined;
    this.connectionAttempt = null;
    this.publishedConnectionAttempt = null;
    this._connected = false;
    this.connectedDatabaseName = "";
    this.transport = undefined;
    for (const operation of this.activeQueryOperations) {
      operation.cancelled = true;
      operation.wakePoolWait?.();
      operation.cancelPoolCheckout?.();
      const client = operation.client;
      operation.client = undefined;
      if (client && this.activeQueryClients.delete(client)) {
        discarded.push(client);
      }
    }
    discarded.push(...this.activeQueryClients);
    this.activeQueryClients.clear();
    for (const client of this.activeTransactionClients) {
      this.activeTransactionClients.delete(client);
      discarded.push(client);
    }
    const discarding = this.discardAfterCancel(discarded, cancelTransport);
    try {
      await this.closeOwnedPools();
    } finally {
      await discarding;
    }
  }

  private cancelTransport(): PostgresTransportOptions | undefined {
    return this.pool ? this.transport : undefined;
  }

  private discardAfterCancel(
    clients: PoolClient[],
    transport = this.cancelTransport(),
  ): Promise<void> {
    const release = () => {
      for (const client of clients) client.release(true);
    };
    const targets = clients.flatMap((client) => {
      const { processID, secretKey } = client as {
        processID?: unknown;
        secretKey?: unknown;
      };
      return typeof processID === "number" && typeof secretKey === "number"
        ? [{ processID, secretKey }]
        : [];
    });
    if (!transport || targets.length === 0) {
      release();
      return Promise.resolve();
    }
    return Promise.all(
      targets.map((target) => sendPostgresCancelRequest(transport, target)),
    ).then(release);
  }

  private closePool(pool: Pool): Promise<void> {
    let closing = this.poolClosures.get(pool);
    if (!closing) {
      closing = Promise.resolve().then(() => pool.end());
      this.poolClosures.set(pool, closing);
    }
    return closing;
  }

  private async closeOwnedPools(): Promise<void> {
    const pools = new Set([
      ...this.databasePools.values(),
      ...this.pendingPools,
      ...this.catalogSessions.keys(),
    ]);
    for (const session of this.catalogSessions.values()) {
      session.cancelled = true;
      const client = session.client;
      session.client = undefined;
      client?.release(true);
    }
    this.catalogSessions.clear();
    if (this.pool) pools.add(this.pool);
    this.pool = null;
    this.databasePools.clear();
    this.pendingPools.clear();
    const results = await Promise.allSettled(
      [...pools].map((pool) => this.closePool(pool)),
    );
    const failure = results.find((result) => result.status === "rejected");
    if (failure?.status === "rejected") throw failure.reason;
  }

  async cancelCurrentOperation(
    context?: OperationCancellationContext,
  ): Promise<void> {
    if (context?.operationName === "query") {
      if (context.requestToken === undefined) {
        return;
      }
      const discarded: PoolClient[] = [];
      for (const operation of this.activeQueryOperations) {
        if (operation.requestToken !== context.requestToken) {
          continue;
        }
        operation.cancelled = true;
        operation.wakePoolWait?.();
        operation.cancelPoolCheckout?.();
        if (operation.client) {
          const client = operation.client;
          operation.client = undefined;
          if (this.activeQueryClients.delete(client)) discarded.push(client);
        }
      }
      await this.discardAfterCancel(discarded);
      return;
    }

    if (context?.operationName === "runTransaction" || context === undefined) {
      const hadTransactionClient = this.activeTransactionClients.size > 0;
      const discarded = [...this.activeTransactionClients];
      this.activeTransactionClients.clear();
      await this.discardAfterCancel(discarded);
      if (context === undefined && !hadTransactionClient) {
        await this.recycleConnectionAfterTimeout();
      }
    }
  }

  async recycleConnectionAfterTimeout(_context?: {
    timeoutKind?: "connection" | "dbOperation";
    operationName?: string;
  }): Promise<void> {
    if (this.timeoutRecoveryInFlight) {
      await this.timeoutRecoveryInFlight;
      return;
    }

    const recover = async () => {
      const wasConnected = this.isConnected();
      await this.disconnect().catch(() => undefined);
      if (wasConnected) {
        await this.connect().catch(() => undefined);
      }
    };

    this.timeoutRecoveryInFlight = recover().finally(() => {
      this.timeoutRecoveryInFlight = null;
    });

    await this.timeoutRecoveryInFlight;
  }

  isConnected(): boolean {
    return this.pool !== null && this._connected;
  }

  getEntityManifest(): DriverEntityManifest {
    return POSTGRES_ENTITY_MANIFEST;
  }
  async listDatabases(): Promise<DatabaseInfo[]> {
    try {
      const res = await this.requirePool().query<{ name: string }>(
        `SELECT datname AS name
         FROM pg_database
         WHERE datistemplate = FALSE
           AND datallowconn = TRUE
         ORDER BY CASE WHEN datname = current_database() THEN 0 ELSE 1 END,
                  datname`,
      );
      if (res.rows.length > 0) {
        return res.rows.map((row) => ({ name: row.name, schemas: [] }));
      }
    } catch {}

    const fallbackName =
      this.connectedDatabaseName || this.config.database || "postgres";
    return [{ name: fallbackName, schemas: [] }];
  }
  async listSchemas(database: string): Promise<SchemaInfo[]> {
    const res = await this.withDatabasePool(database, (pool) =>
      pool.query<{
        schema_name: string;
      }>(`SELECT schema_name FROM information_schema.schemata
       WHERE schema_name NOT IN ('information_schema','pg_catalog','pg_toast')
         AND schema_name !~ '^pg_(toast_)?temp_[0-9]+$'
       ORDER BY schema_name`),
    );
    return res.rows.map((r) => ({ name: r.schema_name }));
  }
  async listObjects(database: string, schema: string): Promise<TableInfo[]> {
    return this.withDatabasePool(database, async (pool) => {
      const objects: TableInfo[] = [];
      const tableRes = await pool.query(
        `SELECT table_name AS name, table_type AS type
         FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name`,
        [schema],
      );
      for (const r of tableRes.rows) {
        objects.push({
          schema,
          name: r.name as string,
          type: (r.type === "VIEW" ? "view" : "table") as TableInfo["type"],
        });
      }
      try {
        const materializedViewRes = await pool.query(
          `SELECT matviewname AS name
           FROM pg_matviews
           WHERE schemaname = $1
           ORDER BY matviewname`,
          [schema],
        );
        for (const r of materializedViewRes.rows) {
          objects.push({
            schema,
            name: r.name as string,
            type: "materializedView",
          });
        }
      } catch {}
      try {
        const routineRes = await pool.query(
          `SELECT p.proname AS name,
                  p.oid::text AS routine_id,
                  CASE p.prokind WHEN 'p' THEN 'procedure' ELSE 'function' END AS type
           FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
           WHERE n.nspname = $1 AND p.prokind IN ('f','p','w') ORDER BY p.proname`,
          [schema],
        );
        for (const r of routineRes.rows) {
          objects.push({
            schema,
            name: r.name as string,
            type: r.type as TableInfo["type"],
            routineIdentity:
              typeof r.routine_id === "string"
                ? `oid:${r.routine_id}`
                : undefined,
          });
        }
      } catch {
        for (const aggregateFilter of [
          `AND NOT EXISTS (
                 SELECT 1
                 FROM pg_aggregate a
                 JOIN pg_proc p ON p.oid = a.aggfnoid
                 WHERE r.specific_name = p.proname || '_' || p.oid
               )`,
          "",
        ]) {
          try {
            const routineRes = await pool.query(
              `SELECT r.routine_name AS name, r.routine_type AS type
               FROM information_schema.routines r
               WHERE r.routine_schema = $1
               ${aggregateFilter}
               ORDER BY r.routine_name`,
              [schema],
            );
            for (const r of routineRes.rows) {
              objects.push({
                schema,
                name: r.name as string,
                type: (r.type === "PROCEDURE"
                  ? "procedure"
                  : "function") as TableInfo["type"],
              });
            }
            break;
          } catch {}
        }
      }
      try {
        const sequenceRes = await pool.query(
          `SELECT sequence_name AS name
           FROM information_schema.sequences
           WHERE sequence_schema = $1
           ORDER BY sequence_name`,
          [schema],
        );
        for (const r of sequenceRes.rows) {
          objects.push({
            schema,
            name: r.name as string,
            type: "sequence",
          });
        }
      } catch {}
      try {
        const typeRes = await pool.query(
          `SELECT t.typname AS name
           FROM pg_type t
           JOIN pg_namespace n ON n.oid = t.typnamespace
           LEFT JOIN pg_class c ON c.oid = t.typrelid
           WHERE n.nspname = $1
             AND (
               t.typtype IN ('e', 'd', 'r', 'm')
               OR (t.typtype = 'c' AND c.relkind = 'c')
             )
           ORDER BY t.typname`,
          [schema],
        );
        for (const r of typeRes.rows) {
          objects.push({
            schema,
            name: r.name as string,
            type: "type",
          });
        }
      } catch {}
      return objects;
    });
  }
  async describeTable(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    return (await this.describeTableRelation(database, schema, table)).columns;
  }

  override async describeColumns(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    const relation = await this.describeTableRelation(database, schema, table);
    const columns = relation.columns.map((column) => this.enrichColumn(column));
    const name = this.qualifiedTableName(database, schema, table);
    let sql: string | undefined;
    switch (relation.kind) {
      case "r":
      case "f":
        // A classical PK only covers the named table. Even a table that has
        // no children now must not start scanning children after a DDL change.
        if (relation.isPartition === false) sql = `ONLY ${name}`;
        else if (relation.isPartition === true) sql = name;
        break;
      // 'p' includes subpartitioned tables. PostgreSQL disallows mixing
      // declarative partitions and classical INHERITS in one hierarchy.
      case "p":
      case "v":
      case "m":
        sql = name;
        break;
    }
    if (sql !== undefined) {
      this.tableDataReferences.set(columns, { database, schema, table, sql });
    }
    return columns;
  }

  getTableDataReference(
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): string {
    const reference = this.tableDataReferences.get(columns);
    if (
      reference?.database !== database ||
      reference.schema !== schema ||
      reference.table !== table
    ) {
      throw new Error(PG_TABLE_SCOPE_UNKNOWN);
    }
    return reference.sql;
  }

  private async describeTableRelation(
    database: string,
    schema: string,
    table: string,
  ) {
    type DescribeTableRow = {
      relation_kind: string;
      is_partition: boolean;
      column_name: string | null;
      data_type: string;
      server_encoding?: string | null;
      is_array_type: boolean | null;
      is_enum?: boolean | null;
      citext_schema?: string | null;
      domain_enum_base?: string | null;
      array_delimiter?: string | null;
      interval_key_kind?: "scalar" | "array" | null;
      array_base_type: string | null;
      array_base_is_array?: boolean | number | string | null;
      range_subtype: string | null;
      is_nullable: boolean | number | string;
      column_default: string | null;
      generated_kind: string | null;
      identity_kind: string | null;
      is_pk: boolean | number | string;
      pk_ordinal: number | string | null;
      is_fk: boolean | number | string;
    };
    const res = await this.requirePool(database).query<DescribeTableRow>(
      `SELECT
         c.relkind                                AS relation_kind,
         c.relispartition                         AS is_partition,
         a.attname                                AS column_name,
         CASE
           WHEN array_type.typcategory = 'A'
             AND element_ns.oid <> 'pg_catalog'::pg_catalog.regnamespace
             AND pg_catalog.pg_type_is_visible(element_type.oid)
           THEN pg_catalog.format('%I.%s[]', element_ns.nspname,
                  pg_catalog.format_type(element_type.oid, a.atttypmod))
           ELSE pg_catalog.format_type(a.atttypid, a.atttypmod)
          END                                      AS data_type,
          pg_catalog.current_setting('server_encoding') AS server_encoding,
         array_type.typcategory = 'A'             AS is_array_type,
         array_type.typtype = 'e'                 AS is_enum,
         CASE
           WHEN array_type.typcategory = 'A'
           THEN element_type.typdelim::text
         END                                      AS array_delimiter,
         column_base.citext_schema                AS citext_schema,
         CASE
           WHEN array_type.typtype = 'd' AND column_base.base_is_enum
           THEN column_base.base_type
         END                                      AS domain_enum_base,
          interval_base.key_kind                   AS interval_key_kind,
         array_base.base_type                     AS array_base_type,
         array_base.base_is_array                 AS array_base_is_array,
         CASE
           WHEN range_subtype_type.oid IS NOT NULL
           THEN pg_catalog.format('%I.%I', range_subtype_ns.nspname, range_subtype_type.typname)
         END                                      AS range_subtype,
         NOT a.attnotnull                         AS is_nullable,
         pg_get_expr(d.adbin, d.adrelid)         AS column_default,
          ${PG_GENERATED_KIND_EXPRESSION}           AS generated_kind,
         NULLIF(a.attidentity, '')                AS identity_kind,
         pk.pk_ordinal IS NOT NULL                AS is_pk,
         pk.pk_ordinal                            AS pk_ordinal,
         EXISTS (
           SELECT 1 FROM pg_catalog.pg_constraint con
           WHERE con.conrelid = a.attrelid
             AND con.contype = 'f'
             AND a.attnum = ANY(con.conkey)
         ) AS is_fk
       FROM pg_catalog.pg_class c
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
       LEFT JOIN pg_catalog.pg_attribute a
         ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
       LEFT JOIN pg_catalog.pg_type array_type ON array_type.oid = a.atttypid
       LEFT JOIN pg_catalog.pg_type element_type ON element_type.oid = array_type.typelem
       LEFT JOIN pg_catalog.pg_namespace element_ns ON element_ns.oid = element_type.typnamespace
       LEFT JOIN LATERAL (
         WITH RECURSIVE element_chain(type_oid, type_mod, depth) AS (
           SELECT element_type.oid, a.atttypmod, 0
           WHERE array_type.typcategory = 'A'
             AND element_ns.oid <> 'pg_catalog'::pg_catalog.regnamespace
           UNION ALL
           SELECT chain_type.typbasetype, chain_type.typtypmod, element_chain.depth + 1
           FROM element_chain
           JOIN pg_catalog.pg_type chain_type ON chain_type.oid = element_chain.type_oid
           WHERE chain_type.typtype = 'd' AND element_chain.depth < 32
         )
         SELECT CASE
                  WHEN base_ns.oid <> 'pg_catalog'::pg_catalog.regnamespace
                    AND pg_catalog.pg_type_is_visible(base_type.oid)
                  THEN pg_catalog.format('%I.%s[]', base_ns.nspname,
                         pg_catalog.format_type(base_type.oid, element_chain.type_mod))
                  ELSE pg_catalog.format_type(base_type.oid, element_chain.type_mod) || '[]'
                END AS base_type,
                base_type.typcategory = 'A' AS base_is_array
         FROM element_chain
         JOIN pg_catalog.pg_type base_type ON base_type.oid = element_chain.type_oid
         JOIN pg_catalog.pg_namespace base_ns ON base_ns.oid = base_type.typnamespace
         WHERE base_type.typtype <> 'd'
         LIMIT 1
       ) array_base ON TRUE
       LEFT JOIN pg_catalog.pg_range range_meta
         ON range_meta.rngtypid = a.atttypid
         OR (pg_catalog.to_jsonb(range_meta)->>'rngmultitypid') = a.atttypid::text
       LEFT JOIN pg_catalog.pg_type range_subtype_type ON range_subtype_type.oid = range_meta.rngsubtype
       LEFT JOIN pg_catalog.pg_namespace range_subtype_ns ON range_subtype_ns.oid = range_subtype_type.typnamespace
        LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        LEFT JOIN LATERAL (
          SELECT pk_key.ordinality::int AS pk_ordinal
          FROM pg_catalog.pg_constraint con
            CROSS JOIN LATERAL pg_catalog.unnest(con.conkey) WITH ORDINALITY AS pk_key(attnum, ordinality)
           WHERE con.conrelid = a.attrelid
             AND con.contype = 'p'
             AND pk_key.attnum = a.attnum
         LIMIT 1
        ) pk ON TRUE
        LEFT JOIN LATERAL (
          WITH RECURSIVE key_type(oid, is_array) AS (
            SELECT a.atttypid, false WHERE pk.pk_ordinal IS NOT NULL
            UNION ALL
            SELECT CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.typelem END,
                   k.is_array OR t.typtype <> 'd'
            FROM key_type k
            JOIN pg_catalog.pg_type t ON t.oid = k.oid
            LEFT JOIN pg_catalog.pg_type e ON e.oid = t.typelem
            WHERE t.typtype = 'd' OR (NOT k.is_array AND e.typarray = t.oid)
          )
          SELECT CASE WHEN is_array THEN 'array' ELSE 'scalar' END AS key_kind
          FROM key_type WHERE oid = 'pg_catalog.interval'::pg_catalog.regtype
        ) interval_base ON TRUE
        LEFT JOIN LATERAL (
          WITH RECURSIVE base_chain(type_oid, depth) AS (
            SELECT a.atttypid, 0
            UNION ALL
            SELECT chain_type.typbasetype, base_chain.depth + 1
            FROM base_chain
            JOIN pg_catalog.pg_type chain_type ON chain_type.oid = base_chain.type_oid
            WHERE chain_type.typtype = 'd' AND base_chain.depth < 32
          )
          SELECT base_type.typtype = 'e' AS base_is_enum,
                 pg_catalog.format('%I.%I', base_ns.nspname, base_type.typname) AS base_type,
                 CASE
                   WHEN base_type.typname = 'citext' AND EXISTS (
                     SELECT 1
                     FROM pg_catalog.pg_depend dep
                     JOIN pg_catalog.pg_extension ext
                       ON ext.oid = dep.refobjid AND ext.extname = 'citext'
                     WHERE dep.classid = 'pg_catalog.pg_type'::pg_catalog.regclass
                       AND dep.objid = base_type.oid
                       AND dep.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass
                       AND dep.deptype = 'e'
                   )
                   THEN base_ns.nspname
                 END AS citext_schema
          FROM base_chain
          JOIN pg_catalog.pg_type base_type ON base_type.oid = base_chain.type_oid
          JOIN pg_catalog.pg_namespace base_ns ON base_ns.oid = base_type.typnamespace
          WHERE base_type.typtype <> 'd'
          LIMIT 1
        ) column_base ON TRUE
         WHERE n.nspname = $1
          AND c.relname = $2
       ORDER BY a.attnum`,
      [schema, table],
    );
    const columns: ColumnMeta[] = [];
    for (const r of res.rows) {
      // The outer join also describes the relation when it has no columns.
      if (r.column_name === null) continue;
      const rawDefault = r.column_default as string | null | undefined;
      const generatedKind = r.generated_kind as string | null | undefined;
      const identityGeneration = pgIdentityGenerationKind(
        r.identity_kind as string | null | undefined,
      );
      const mappedGeneratedKind =
        generatedKind === "s"
          ? "stored"
          : generatedKind === "v"
            ? "virtual"
            : undefined;
      const isComputed = mappedGeneratedKind !== undefined;
      const computedExpression =
        isComputed && typeof rawDefault === "string" ? rawDefault : undefined;
      const defaultValue = !isComputed ? (rawDefault ?? undefined) : undefined;
      columns.push({
        name: r.column_name,
        type: r.data_type as string,
        ...(r.data_type === "name" && r.server_encoding
          ? { characterSet: r.server_encoding }
          : {}),
        // Domain-over-array elements arrive as nested array literals, so they
        // keep the generic comparison against the column's own type.
        baseType: isPgTrue(r.array_base_is_array)
          ? r.data_type
          : typeof r.array_base_type === "string" &&
              r.array_base_type.trim() !== ""
            ? r.array_base_type
            : undefined,
        rangeSubtype:
          typeof r.range_subtype === "string" && r.range_subtype.trim() !== ""
            ? r.range_subtype
            : undefined,
        ...(isPgTrue(r.is_enum) ? { postgresEnum: true } : {}),
        ...(typeof r.array_delimiter === "string" &&
        r.array_delimiter.length === 1 &&
        r.array_delimiter !== ","
          ? { postgresArrayDelimiter: r.array_delimiter }
          : {}),
        ...(typeof r.citext_schema === "string"
          ? { postgresCitextSchema: r.citext_schema }
          : {}),
        ...(typeof r.domain_enum_base === "string"
          ? { postgresDomainEnumBase: r.domain_enum_base }
          : {}),
        nullable: isPgTrue(r.is_nullable),
        defaultValue,
        identityGeneration,
        isComputed,
        computedExpression,
        generatedKind: mappedGeneratedKind,
        isPersisted:
          mappedGeneratedKind === undefined
            ? undefined
            : mappedGeneratedKind === "stored",
        isPrimaryKey: isPgTrue(r.is_pk),
        ...(isPgTrue(r.is_pk) &&
        isPgTrue(r.is_array_type) &&
        r.interval_key_kind !== "array"
          ? { postgresArrayPrimaryKey: true }
          : {}),
        ...(isPgTrue(r.is_pk) && r.interval_key_kind
          ? { postgresIntervalPrimaryKey: r.interval_key_kind }
          : {}),
        primaryKeyOrdinal: toOptionalNumber(r.pk_ordinal),
        isForeignKey: isPgTrue(r.is_fk),
      });
    }
    return {
      columns,
      kind: res.rows[0]?.relation_kind,
      isPartition: res.rows[0]?.is_partition,
    };
  }
  async query(
    sql: string,
    params?: unknown[],
    operationContext?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    const hardCap = queryCollectionLimit(operationContext?.hardCap);
    type PgArrayField = {
      name: string;
      dataTypeID?: number;
    };
    type PgArrayQueryResult = {
      fields?: PgArrayField[];
      rows?: unknown[][];
      rowCount?: number | null;
      command?: string;
      truncated?: boolean;
      truncatedBySize?: boolean;
      partial?: boolean;
    };
    const start = Date.now();
    const signal = operationContext?.signal;
    signal?.throwIfAborted();
    const operation: PostgresQueryOperation = {
      cancelled: false,
      requestToken: operationContext?.requestToken,
    };
    const onAbort = () => {
      operation.cancelled = true;
      operation.wakePoolWait?.();
      operation.cancelPoolCheckout?.();
      const active = operation.client;
      operation.client = undefined;
      if (active && this.activeQueryClients.delete(active)) {
        void this.discardAfterCancel([active]);
      }
    };
    this.activeQueryOperations.add(operation);
    signal?.addEventListener("abort", onAbort, { once: true });
    let client: PoolClient | undefined;
    let output: QueryResult | undefined;
    let queryError: unknown;
    let partialQueryError: unknown;
    // Set where the script lost its session after work a COMMIT committed.
    let interruptedAfterCommit = false;
    let batchRolledBack = false;
    let queryFailed = false;
    let rollbackError: unknown;
    let rollbackFailed = false;
    let unfinishedTransaction = false;
    let dispatched = false;
    // Whether a statement settled a transaction, for what an error or an
    // open transaction at the end leaves (see wasPostgresFailureRolledBack).
    let settledQuery: Pick<
      BoundedPostgresQuery,
      "transactionSettled" | "committedWork"
    > = { transactionSettled: hardCap === undefined, committedWork: false };
    try {
      if (hasPostgresCopyFromStdin(sql)) {
        throw markRequestRefusal(new Error(POSTGRES_COPY_FROM_STDIN_MESSAGE));
      }
      const pool = this.requirePool(operationContext?.database);
      client = await this.acquirePoolClient(operation, pool, () => {
        if (operation.cancelled) {
          throw new Error("PostgreSQL query cancelled before execution.");
        }
      });
      operation.client = client;
      if (operation.cancelled) {
        operation.client = undefined;
        client.release(true);
        throw new Error("PostgreSQL query cancelled before execution.");
      }
      this.activeQueryClients.add(client);
      if (operationContext?.readOnly) {
        await client.query("BEGIN READ ONLY");
      }
      if (
        operationContext?.ownSession &&
        hasSessionDependentBackslash(sql, "pg")
      ) {
        // A backslash in a plain '…' string is a plain character only with
        // standard_conforming_strings on, as this session must confirm.
        const setting = await client.query<{
          standard_conforming_strings?: unknown;
        }>("SHOW standard_conforming_strings");
        if (setting.rows[0]?.standard_conforming_strings !== "on") {
          throw markRequestRefusal(
            new Error(
              `standard_conforming_strings is not on in this session. ${SESSION_BACKSLASH_MESSAGE}`,
            ),
          );
        }
      }
      const queryClient = client;
      let boundedQuery: BoundedPostgresQuery | undefined;
      const scriptStatements = postgresScriptStatements(sql);
      let res: PgArrayQueryResult | PgArrayQueryResult[];
      if (hardCap === undefined) {
        dispatched = true;
        res = await client.query({
          text: sql,
          values: params ?? [],
          rowMode: "array",
        });
      } else {
        // What a DDL statement with IF [NOT] EXISTS did: its NOTICE says
        // where it skipped its work, where the session receives it.
        const noticesShowSkips =
          operationContext?.ownSession === true &&
          !operationContext.readOnly &&
          scriptStatements.conditionalDdl &&
          scriptStatements.noticeSettingsFixed &&
          (await postgresNoticesShowSkips(queryClient));
        if (operation.cancelled) {
          throw new Error("PostgreSQL query cancelled before execution.");
        }
        let onNotice:
          | ((notice: {
              severity?: string;
              message?: string;
              where?: string;
            }) => void)
          | undefined;
        try {
          res = await new Promise<PgArrayQueryResult>((resolve, reject) => {
            const query = new BoundedPostgresQuery(
              sql,
              params ?? [],
              hardCap,
              (error, result) => {
                if (error) {
                  reject(error);
                  return;
                }
                resolve({
                  ...result,
                  rows: query.retained.rows,
                  rowCount: result?.rowCount ?? query.retained.rowCount,
                });
              },
            );
            query.savepointStatements = postgresSavepointStatements(sql);
            query.scriptStatements = scriptStatements;
            if (noticesShowSkips) {
              query.noticesShowSkips = true;
              onNotice = (notice) => query.handleNotice(notice);
              queryClient.on("notice", onNotice);
            }
            boundedQuery = query;
            settledQuery = query;
            dispatched = true;
            queryClient.query(query);
          });
        } catch (error) {
          // The statement got no answer of the server's (a lost connection,
          // a session it ended, a timeout or a cancellation) after a COMMIT
          // it confirmed: that work stays, whatever became of the rest.
          interruptedAfterCommit =
            boundedQuery?.committedWork === true &&
            operationContext?.ownSession === true &&
            !operationContext.readOnly &&
            !isServerReportedQueryError(error);
          // The local read deadline and the server's cancellation can race.
          // Neither is a successful read, even if earlier rows were buffered.
          // The failure path discards the session rather than queuing cleanup
          // SQL on a client that might still be draining.
          if (
            !boundedQuery ||
            (!interruptedAfterCommit &&
              (operation.cancelled ||
                !(
                  boundedQuery.hasRecoverableResult ||
                  (operationContext?.retainScriptFailure === true &&
                    (scriptStatements.statements?.length ?? 0) > 1 &&
                    isServerReportedQueryError(error)) ||
                  (operationContext?.ownSession &&
                    (boundedQuery.committedWork ||
                      boundedQuery.committedWorkUnclear ||
                      boundedQuery.preparedTransactions.size > 0 ||
                      (!operationContext.readOnly &&
                        postgresFailureMayHaveCommitted(
                          scriptStatements,
                          boundedQuery.completedStatements,
                          error,
                        ) !== undefined)) &&
                    isServerReportedQueryError(error))
                ) ||
                (error instanceof DatabaseError
                  ? error.code === "57014"
                  : error instanceof Error &&
                    error.message === "Query read timeout")))
          )
            throw error;
          if (interruptedAfterCommit) {
            // Discarded, not rolled back: the session may be gone, or still
            // draining the interrupted statement. Ending it rolls back
            // what was not committed.
            if (this.activeQueryClients.delete(queryClient)) {
              operation.client = undefined;
              queryClient.release(true);
            }
          }
          boundedQuery.markIncompleteResultPartial();
          if (
            !interruptedAfterCommit &&
            wasPostgresBatchRolledBack(sql, error)
          ) {
            boundedQuery.markAllResultSetsPartial();
            batchRolledBack = true;
          }
          partialQueryError = error;
          res = boundedQuery.currentResult;
        } finally {
          if (onNotice) queryClient.off("notice", onNotice);
        }
      }
      const executionTimeMs = Date.now() - start;
      const result = (
        Array.isArray(res) ? res[res.length - 1] : res
      ) as PgArrayQueryResult;
      const resultCandidates: PgArrayQueryResult[] = boundedQuery
        ? boundedQuery.resultSets.map((resultSet) => ({
            fields: resultSet.fields,
            rows: resultSet.rows,
            rowCount: resultSet.rowCount,
            truncated: resultSet.truncated,
            truncatedBySize: resultSet.truncatedBySize,
            partial: resultSet.partial,
          }))
        : Array.isArray(res)
          ? res
          : [res];
      const resultSets: QueryResultSet[] = resultCandidates
        .filter((candidate) => (candidate.fields?.length ?? 0) > 0)
        .map((candidate, index) => {
          const fields = candidate.fields ?? [];
          const columns = fields.map((field) => field.name);
          const columnMeta: QueryColumnMeta[] = fields.map((field) =>
            postgresQueryColumnMeta(field.dataTypeID),
          );
          const rawRows = candidate.rows ?? [];
          return {
            id: `result-${index + 1}`,
            columns,
            columnMeta,
            rows: rawRows.map((row) =>
              Object.fromEntries(
                row.map((val, i) => {
                  const normalized =
                    val !== null &&
                    typeof val === "object" &&
                    !(val instanceof Date) &&
                    isPointValue(val)
                      ? `(${String(val.x)}, ${String(val.y)})`
                      : val;
                  return [`__col_${i}`, normalized];
                }),
              ),
            ),
            rowCount: candidate.rowCount ?? rawRows.length,
            truncated: candidate.truncated === true,
            ...(candidate.truncatedBySize ? { truncatedBySize: true } : {}),
            ...(candidate.partial ? { partial: true } : {}),
          };
        });
      const preparedNote = boundedQuery
        ? postgresPreparedTransactionsNote(boundedQuery.preparedTransactions)
        : undefined;
      // What the failing statement may have committed of its own.
      const failureMayHaveCommitted =
        boundedQuery !== undefined &&
        partialQueryError !== undefined &&
        isServerReportedQueryError(partialQueryError) &&
        !operationContext?.readOnly
          ? postgresFailureMayHaveCommitted(
              scriptStatements,
              boundedQuery.completedStatements,
              partialQueryError,
            )
          : undefined;
      const primaryResultSet = resultSets[0];
      const hideOmittedFallback = boundedQuery?.resultSetsTruncated === true;
      const fallbackFields =
        primaryResultSet || hideOmittedFallback ? [] : (result.fields ?? []);
      const columns =
        primaryResultSet?.columns ?? fallbackFields.map((field) => field.name);
      const columnMeta =
        primaryResultSet?.columnMeta ??
        fallbackFields.map((field) =>
          postgresQueryColumnMeta(field.dataTypeID),
        );
      const fallbackRows =
        primaryResultSet || hideOmittedFallback ? [] : (result.rows ?? []);
      const rows =
        primaryResultSet?.rows ??
        fallbackRows.map((row) =>
          Object.fromEntries(row.map((value, i) => [`__col_${i}`, value])),
        );
      const countedRows =
        partialQueryError !== undefined
          ? undefined
          : boundedQuery
            ? boundedQuery.affectedRows
            : (Array.isArray(res) ? res : [res]).reduce<number | undefined>(
                addPostgresAffectedRows,
                undefined,
              );
      // A count the script's own ROLLBACK may have undone is not reported.
      const affectedRowsWithheld =
        countedRows !== undefined &&
        (boundedQuery
          ? boundedQuery.transactionControl
          : (Array.isArray(res) ? res : [res]).some((candidate) =>
              isPostgresTransactionControlCommand(candidate.command),
            ) ||
            (postgresStatementWords(sql)?.some(
              ([command, next]) =>
                command === "prepare" && next === "transaction",
            ) ??
              true));
      const affectedRows = affectedRowsWithheld ? undefined : countedRows;
      const rowCount =
        resultSets.length > 0
          ? resultSets.reduce(
              (total, resultSet) => total + resultSet.rowCount,
              0,
            )
          : (affectedRows ?? result.rowCount ?? fallbackRows.length);
      const queryResult = {
        columns,
        ...(columnMeta.length > 0 ? { columnMeta } : {}),
        rows,
        rowCount,
        executionTimeMs,
        ...(resultSets.length > 0
          ? {
              resultSets,
              ...(boundedQuery ? { rowCountKind: "returned" as const } : {}),
              ...(resultSets.some((resultSet) => resultSet.truncated)
                ? { truncated: true }
                : {}),
            }
          : boundedQuery
            ? { truncated: boundedQuery.retained.truncated }
            : {}),
        ...(boundedQuery?.resultSetsTruncated
          ? { resultSetsTruncated: true }
          : {}),
        ...(hardCap !== undefined && affectedRows !== undefined
          ? { affectedRows }
          : {}),
        ...(hardCap !== undefined && affectedRowsWithheld
          ? {
              affectedRowsUnknown: true,
              affectedRowsWithheld: "transaction-control" as const,
            }
          : {}),
        ...(partialQueryError !== undefined
          ? {
              error: `${normalizeUnknownError(partialQueryError, this.config).message}${batchRolledBack ? ` ${operationContext?.retainScriptFailure ? "PostgreSQL rolled back the implicit batch. " : ""}${POSTGRES_ROLLBACK_NOTE}` : ""}`,
              ...(isServerReportedQueryError(partialQueryError)
                ? { serverReportedError: true }
                : {}),
              ...(batchRolledBack ? { batchRolledBack: true } : {}),
              // The server reports an error for the statement after the
              // last it completed (where RapiDB knows the statements).
              ...(boundedQuery &&
              (interruptedAfterCommit ||
                isServerReportedQueryError(partialQueryError)) &&
              !(
                boundedQuery.completedStatements === 0 &&
                partialQueryError instanceof DatabaseError &&
                partialQueryError.code === "42601"
              ) &&
              scriptStatements.statements &&
              boundedQuery.completedStatements <
                scriptStatements.statements.length
                ? {
                    failedStatement: {
                      number: boundedQuery.completedStatements + 1,
                      of: scriptStatements.statements.length,
                    },
                  }
                : {}),
              // What took effect, by the COMMITs the server reported: work
              // after the last of them was rolled back with the error, but
              // for transactions the script left prepared.
              ...(interruptedAfterCommit && boundedQuery
                ? interruptedAfterCommitFields(
                    interruptedAfterCommitReport({
                      engine: "PostgreSQL",
                      unit: "statement",
                      completed: boundedQuery.completedStatements,
                      ...(scriptStatements.statements
                        ? { total: scriptStatements.statements.length }
                        : {}),
                      committed:
                        "A COMMIT of the script committed earlier work, which stays.",
                      ...(preparedNote ? { remark: preparedNote } : {}),
                    }),
                  )
                : (operationContext?.ownSession ||
                      operationContext?.retainScriptFailure) &&
                    !batchRolledBack &&
                    boundedQuery
                  ? boundedQuery.committedWork
                    ? {
                        writeReport: {
                          status: "partial" as const,
                          summary: `PostgreSQL reported an error. A COMMIT of the script committed earlier work, which stays.${
                            failureMayHaveCommitted
                              ? ` ${POSTGRES_MAY_HAVE_COMMITTED[failureMayHaveCommitted]}`
                              : isServerReportedQueryError(partialQueryError) &&
                                  !preparedNote
                                ? " The work after the last COMMIT was rolled back."
                                : ""
                          }${preparedNote ? ` ${preparedNote}` : ""}`,
                        },
                      }
                    : failureMayHaveCommitted
                      ? {
                          writeReport: {
                            status: "unknown" as const,
                            summary: `PostgreSQL reported an error. ${POSTGRES_MAY_HAVE_COMMITTED[failureMayHaveCommitted]}${preparedNote ? ` ${preparedNote}` : ""}`,
                          },
                        }
                      : boundedQuery.committedWorkUnclear
                        ? {
                            writeReport: {
                              status: "unknown" as const,
                              summary: `PostgreSQL reported an error. A COMMIT of the script may have committed work RapiDB cannot confirm: of a DO or CALL, a data-modifying WITH under a SELECT or an EXPLAIN ANALYZE, which report no row count, of DDL with IF [NOT] EXISTS, which reports its tag also where it found nothing to do, of a COMMIT PREPARED of a transaction the script did not prepare, or before a ROLLBACK whose savepoint RapiDB could not follow.${preparedNote ? ` ${preparedNote}` : ""}`,
                            },
                          }
                        : preparedNote
                          ? {
                              writeReport: {
                                status: "unknown" as const,
                                summary: `PostgreSQL reported an error. No COMMIT of the script committed work before it, and the work of the open transaction was rolled back. ${preparedNote}`,
                              },
                            }
                          : isServerReportedQueryError(partialQueryError)
                            ? {
                                writeReport: {
                                  status: "failed" as const,
                                  summary: `PostgreSQL reported an error. No COMMIT of the script committed work before it, and the work of the open transaction was rolled back. ${POSTGRES_ROLLBACK_NOTE}`,
                                },
                              }
                            : {}
                  : {}),
            }
          : {}),
      };
      // No error of the server's stands behind an interrupted statement.
      output = interruptedAfterCommit
        ? queryResult
        : withReportedQueryError(queryResult, partialQueryError);
    } catch (error) {
      queryFailed = true;
      queryError = error;
      if (
        client &&
        wasPostgresFailureRolledBack(
          sql,
          error,
          settledQuery.transactionSettled,
        )
      ) {
        markQueryBatchRolledBack(error);
      }
      if (client && this.activeQueryClients.delete(client))
        client.release(true);
    } finally {
      try {
        if (client && this.activeQueryClients.has(client)) {
          const status = (
            client as PoolClient & {
              getTransactionStatus?: () => string | null;
            }
          ).getTransactionStatus?.();
          unfinishedTransaction =
            partialQueryError === undefined &&
            !operationContext?.readOnly &&
            (status === "T" || status === "E");
          try {
            if (
              partialQueryError !== undefined ||
              operationContext?.readOnly ||
              status !== "I"
            ) {
              await client.query("ROLLBACK");
            }
          } catch (error) {
            rollbackFailed = true;
            rollbackError = error;
            operation.client = undefined;
            if (this.activeQueryClients.delete(client)) client.release(true);
          }
        }
        if (
          client &&
          (operationContext?.requestToken !== undefined ||
            operationContext?.ownSession === true) &&
          this.activeQueryClients.has(client)
        ) {
          let sessionReset = false;
          if (!this.sessionResetUnsupported) {
            try {
              await client.query("DISCARD ALL");
              await client.query(POSTGRES_SESSION_FLOAT_DIGITS_SQL);
              sessionReset = true;
            } catch (error) {
              this.sessionResetUnsupported =
                error instanceof DatabaseError &&
                POSTGRES_SESSION_RESET_UNSUPPORTED_CODES.has(error.code ?? "");
              logger.warn(
                `PostgreSQL session reset failed; the connection was discarded: ${normalizeUnknownError(error).message}`,
              );
            }
          }
          if (!sessionReset) {
            operation.client = undefined;
            if (this.activeQueryClients.delete(client)) client.release(true);
          }
        }
        if (client && this.activeQueryClients.delete(client)) {
          operation.client = undefined;
          client.release();
        }
      } finally {
        signal?.removeEventListener("abort", onAbort);
        operation.client = undefined;
        this.activeQueryOperations.delete(operation);
      }
    }
    if (rollbackFailed) {
      throw new AggregateError(
        queryFailed ? [queryError, rollbackError] : [rollbackError],
        "PostgreSQL query rollback failed; the connection was discarded.",
      );
    }
    if (queryFailed)
      throw dispatched ? queryError : markQueryNotSent(queryError);
    if (unfinishedTransaction) {
      // The ROLLBACK above succeeded. Statements before the open
      // transaction share it unless one settled a transaction first.
      throw new OpenTransactionRolledBackError(
        "PostgreSQL query left an unfinished transaction; it was rolled back. Execute BEGIN and COMMIT in the same query script.",
        {
          earlierWork: settledQuery.committedWork
            ? "some"
            : settledQuery.transactionSettled
              ? "possible"
              : "none",
          remark: "Non-transactional effects such as sequence advances stay.",
        },
      );
    }
    return output as QueryResult;
  }
  override getCapabilities() {
    return { ...super.getCapabilities(), boundedQueryResults: true };
  }

  private async acquirePoolClient(
    operation: PostgresPoolWaitOperation,
    pool: Pool,
    assertActive: () => void,
  ): Promise<PoolClient> {
    while (true) {
      assertActive();
      if (
        pool !== this.pool &&
        ![...this.databasePools.values()].includes(pool)
      ) {
        throw new Error("[RapiDB] PostgreSQL connection is not open");
      }
      if (
        (pool.waitingCount ?? 0) === 0 &&
        ((pool.idleCount ?? 0) > 0 ||
          (pool.totalCount ?? 0) < POSTGRES_POOL_MAX)
      ) {
        const client = await this.awaitPoolCheckout(operation, pool);
        try {
          assertActive();
          if (
            pool !== this.pool &&
            ![...this.databasePools.values()].includes(pool)
          ) {
            throw new Error("[RapiDB] PostgreSQL connection is not open");
          }
        } catch (error) {
          client.release(true);
          throw error;
        }
        return client;
      }
      await new Promise<void>((resolve) => {
        let timer: ReturnType<typeof setTimeout>;
        const wake = () => {
          clearTimeout(timer);
          if (operation.wakePoolWait === wake) {
            operation.wakePoolWait = undefined;
          }
          resolve();
        };
        timer = setTimeout(wake, 25);
        operation.wakePoolWait = wake;
      });
    }
  }

  private async awaitPoolCheckout(
    operation: PostgresPoolWaitOperation,
    pool: Pool,
  ): Promise<PoolClient> {
    let cancelCheckout: (() => void) | undefined;
    try {
      return await new Promise<PoolClient>((resolve, reject) => {
        let cancelled = false;
        cancelCheckout = () => {
          cancelled = true;
          reject(
            new Error("PostgreSQL operation cancelled during pool checkout."),
          );
        };
        operation.cancelPoolCheckout = cancelCheckout;
        void Promise.resolve(pool.connect()).then((client) => {
          if (!cancelled) {
            resolve(client);
            return;
          }
          try {
            client.release(true);
          } catch (error) {
            logger.error("PostgreSQL cancelled checkout cleanup error", error);
          }
        }, reject);
      });
    } finally {
      if (operation.cancelPoolCheckout === cancelCheckout) {
        operation.cancelPoolCheckout = undefined;
      }
    }
  }
  readonly rowIdentityOrderIsUnique = true;
  async getTableRowIdentityOrderExpressions(
    database: string,
    schema: string,
    table: string,
  ): Promise<string[]> {
    const res = await this.requirePool(database).query<{ relkind: string }>(
      `SELECT c.relkind
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1
         AND c.relname = $2
       LIMIT 1`,
      [schema, table],
    );
    return ["r", "p", "m"].includes(res.rows[0]?.relkind ?? "")
      ? ["tableoid", "ctid"]
      : [];
  }
  async getIndexes(
    database: string,
    schema: string,
    table: string,
  ): Promise<IndexMeta[]> {
    type IndexRow = {
      name: string;
      unique: boolean | number | string;
      primary: boolean | number | string;
      partial: boolean | number | string;
      column: string;
    };
    const res = await this.requirePool(database).query<IndexRow>(
      `SELECT i.relname AS name,
              ix.indisunique AS unique,
              ix.indisprimary AS primary,
              ix.indpred IS NOT NULL AS partial,
              COALESCE(
                a.attname,
                pg_get_indexdef(i.oid, idx.key_ordinal::int, true)
              ) AS column
       FROM pg_class c
       JOIN pg_index ix ON ix.indrelid = c.oid
       JOIN pg_class i  ON i.oid = ix.indexrelid
       JOIN LATERAL unnest(string_to_array(ix.indkey::text, ' ')::int[]) WITH ORDINALITY AS idx(attnum, key_ordinal)
         ON TRUE
       LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = idx.attnum AND idx.attnum > 0
       JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1 AND c.relname = $2
         AND idx.key_ordinal <= COALESCE((to_jsonb(ix)->>'indnkeyatts')::int, ix.indnatts)
       ORDER BY i.relname, idx.key_ordinal`,
      [schema, table],
    );
    const map = new Map<string, IndexMeta>();
    for (const r of res.rows) {
      if (!r.column) {
        continue;
      }
      if (!map.has(r.name)) {
        map.set(r.name, {
          name: r.name,
          columns: [],
          unique: isPgTrue(r.unique),
          primary: isPgTrue(r.primary),
          ...(isPgTrue(r.partial) ? { partial: true } : {}),
        });
      }
      const index = map.get(r.name);
      if (index) {
        index.columns.push(r.column);
      }
    }
    return [...map.values()];
  }
  async getForeignKeys(
    database: string,
    schema: string,
    table: string,
  ): Promise<ForeignKeyMeta[]> {
    type ForeignKeyRow = {
      constraint_name: string;
      column_name: string;
      ref_schema: string;
      ref_table: string;
      ref_column: string;
    };
    const res = await this.requirePool(database).query<ForeignKeyRow>(
      `SELECT con.conname        AS constraint_name,
              src.attname        AS column_name,
              ref_ns.nspname     AS ref_schema,
              ref_tbl.relname    AS ref_table,
              ref.attname        AS ref_column
       FROM pg_constraint con
       JOIN pg_class tbl ON tbl.oid = con.conrelid
       JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
       JOIN pg_class ref_tbl ON ref_tbl.oid = con.confrelid
       JOIN pg_namespace ref_ns ON ref_ns.oid = ref_tbl.relnamespace
       JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS fk_cols(local_attnum, ref_attnum, ordinality)
         ON TRUE
       JOIN pg_attribute src ON src.attrelid = con.conrelid AND src.attnum = fk_cols.local_attnum
       JOIN pg_attribute ref ON ref.attrelid = con.confrelid AND ref.attnum = fk_cols.ref_attnum
       WHERE con.contype = 'f'
         AND ns.nspname = $1
         AND tbl.relname = $2
       ORDER BY con.conname, fk_cols.ordinality`,
      [schema, table],
    );
    return res.rows.map((r) => ({
      constraintName: r.constraint_name,
      column: r.column_name,
      referencedSchema: r.ref_schema,
      referencedTable: r.ref_table,
      referencedColumn: r.ref_column,
    }));
  }
  async getConstraints(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").TableConstraintMeta[]> {
    const constraints = await super.getConstraints(database, schema, table);
    const res = await this.requirePool(database).query<{
      constraint_name: string;
      check_expression: string;
      column_names: string[] | null;
    }>(
      `SELECT con.conname AS constraint_name,
              pg_get_constraintdef(con.oid, true) AS check_expression,
              ARRAY(
                SELECT att.attname::text
                FROM pg_attribute att
                WHERE att.attrelid = con.conrelid
                  AND att.attnum = ANY (con.conkey)
                ORDER BY att.attnum
              ) AS column_names
       FROM pg_constraint con
       JOIN pg_class tbl ON tbl.oid = con.conrelid
       JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
       WHERE con.contype = 'c'
         AND ns.nspname = $1
         AND tbl.relname = $2
       ORDER BY con.conname`,
      [schema, table],
    );
    constraints.push(
      ...res.rows.map((row) => ({
        name: row.constraint_name,
        kind: "check" as const,
        columns: Array.isArray(row.column_names) ? row.column_names : [],
        checkExpression: row.check_expression,
        source: "catalog" as const,
      })),
    );
    return constraints;
  }
  async getTriggers(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").TriggerMeta[] | null> {
    const res = await this.requirePool(database).query<{
      trigger_name: string;
      trigger_type: number | string;
      enabled_state: string;
      definition: string;
    }>(
      `SELECT t.tgname AS trigger_name,
              t.tgtype AS trigger_type,
              t.tgenabled AS enabled_state,
              pg_get_triggerdef(t.oid, true) AS definition
       FROM pg_trigger t
       JOIN pg_class c ON c.oid = t.tgrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1
         AND c.relname = $2
         AND NOT t.tgisinternal
       ORDER BY t.tgname`,
      [schema, table],
    );
    return res.rows.map((row) => {
      const triggerType = Number(row.trigger_type);
      const events: import("./types").TriggerMeta["events"] = [];
      if ((triggerType & 4) === 4) {
        events.push("insert");
      }
      if ((triggerType & 8) === 8) {
        events.push("delete");
      }
      if ((triggerType & 16) === 16) {
        events.push("update");
      }
      if ((triggerType & 32) === 32) {
        events.push("truncate");
      }
      if (events.length === 0) {
        events.push("unknown");
      }

      return {
        name: row.trigger_name,
        timing:
          (triggerType & 64) === 64
            ? "instead_of"
            : (triggerType & 2) === 2
              ? "before"
              : "after",
        events,
        orientation: (triggerType & 1) === 1 ? "row" : "statement",
        enabled: row.enabled_state !== "D",
        definition: row.definition,
      };
    });
  }
  override async getConstraintDDL(
    database: string,
    schema: string,
    table: string,
    constraintName: string,
  ): Promise<string> {
    const res = await this.requirePool(database).query<{ ddl: string }>(
      `SELECT 'ALTER TABLE ' || quote_ident(ns.nspname) || '.' || quote_ident(tbl.relname) ||
              ' ADD CONSTRAINT ' || quote_ident(con.conname) || ' ' ||
              pg_get_constraintdef(con.oid, true) || ';' AS ddl
       FROM pg_constraint con
       JOIN pg_class tbl ON tbl.oid = con.conrelid
       JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
       WHERE ns.nspname = $1
         AND tbl.relname = $2
         AND con.conname = $3
       LIMIT 1`,
      [schema, table, constraintName],
    );
    const ddl =
      res.rows[0]?.ddl ??
      (
        await this.requirePool(database).query<{ ddl: string }>(
          `SELECT pg_get_indexdef(idx.oid, 0, true) || ';' AS ddl
           FROM pg_class tbl
           JOIN pg_index pg_idx ON pg_idx.indrelid = tbl.oid
           JOIN pg_class idx ON idx.oid = pg_idx.indexrelid
           JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
           WHERE ns.nspname = $1
             AND tbl.relname = $2
             AND idx.relname = $3
             AND pg_idx.indisunique
           LIMIT 1`,
          [schema, table, constraintName],
        )
      ).rows[0]?.ddl;
    if (!ddl) {
      throw new Error(`Constraint "${constraintName}" not found`);
    }
    return ddl;
  }
  override async getIndexDDL(
    database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    const res = await this.requirePool(database).query<{ ddl: string }>(
      `SELECT pg_get_indexdef(idx.oid, 0, true) || ';' AS ddl
       FROM pg_class tbl
       JOIN pg_index pg_idx ON pg_idx.indrelid = tbl.oid
       JOIN pg_class idx ON idx.oid = pg_idx.indexrelid
       JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
       WHERE ns.nspname = $1
         AND tbl.relname = $2
         AND idx.relname = $3
       LIMIT 1`,
      [schema, table, indexName],
    );
    const ddl = res.rows[0]?.ddl;
    if (!ddl) {
      throw new Error(`Index "${indexName}" not found`);
    }
    return ddl;
  }
  override async getTriggerDDL(
    database: string,
    schema: string,
    table: string,
    triggerName: string,
  ): Promise<string> {
    const res = await this.requirePool(database).query<{ ddl: string }>(
      `SELECT pg_get_triggerdef(trg.oid, true) || ';' AS ddl
       FROM pg_trigger trg
       JOIN pg_class tbl ON tbl.oid = trg.tgrelid
       JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
       WHERE ns.nspname = $1
         AND tbl.relname = $2
         AND trg.tgname = $3
         AND NOT trg.tgisinternal
       LIMIT 1`,
      [schema, table, triggerName],
    );
    const ddl = res.rows[0]?.ddl;
    if (!ddl) {
      throw new Error(`Trigger "${triggerName}" not found`);
    }
    return ddl;
  }
  async getCreateTableDDL(
    database: string,
    schema: string,
    table: string,
  ): Promise<string> {
    return this.withCatalogClient(database, (client) =>
      this.readCreateTableDDL(client, schema, table),
    );
  }

  // CREATE OR REPLACE VIEW replaces the view's reloptions, so they must be
  // emitted explicitly or security_barrier/security_invoker/check_option are lost.
  private buildViewDDL(
    qualifiedName: string,
    reloptions: string[] | null,
    viewdef: string,
  ): string {
    const withOptions: string[] = [];
    let checkOption: string | undefined;
    for (const option of Array.isArray(reloptions) ? reloptions : []) {
      const eq = option.indexOf("=");
      if (eq <= 0) {
        continue;
      }
      const name = option.slice(0, eq);
      const value = option.slice(eq + 1);
      if (!/^[a-z_][a-z0-9_]*$/.test(name)) {
        continue;
      }
      const normalized = value.toLowerCase();
      if (
        name === "check_option" &&
        (normalized === "local" || normalized === "cascaded")
      ) {
        checkOption = normalized.toUpperCase();
        continue;
      }
      withOptions.push(`${name}='${value.replace(/'/g, "''")}'`);
    }
    const withClause = withOptions.length
      ? `\n  WITH (${withOptions.join(", ")})`
      : "";
    let body = viewdef;
    if (checkOption) {
      body = `${viewdef.trimEnd().replace(/;$/, "")}\n  WITH ${checkOption} CHECK OPTION;`;
    }
    return `CREATE OR REPLACE VIEW ${qualifiedName}${withClause} AS\n${body}`;
  }

  private async readCreateTableDDL(
    client: PoolClient,
    schema: string,
    table: string,
  ): Promise<string> {
    type DdlColumnRow = {
      column_name: string;
      data_type: string;
      is_nullable: boolean | number | string;
      column_default: string | null;
      generated_kind: string | null;
      identity_kind: string | null;
      collation_schema?: string | null;
      collation_name?: string | null;
    };
    const kindRes = await client.query<{
      relkind: string;
    }>(
      `SELECT c.relkind
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1
         AND c.relname = $2
         AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
       LIMIT 1`,
      [schema, table],
    );
    const relkind = kindRes.rows[0]?.relkind;
    if (relkind === undefined) {
      throw new Error(`Table "${schema}"."${table}" not found`);
    }
    if (relkind === "v") {
      const res = await client.query<{
        qualified_name: string;
        reloptions: string[] | null;
        viewdef: string | null;
      }>(
        `SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname) AS qualified_name,
                c.reloptions,
                pg_get_viewdef(c.oid, true) AS viewdef
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'v'
         LIMIT 1`,
        [schema, table],
      );
      const row = res.rows[0];
      if (!row || row.viewdef === null) {
        return `-- View definition not available for "${schema}"."${table}"`;
      }
      return this.buildViewDDL(row.qualified_name, row.reloptions, row.viewdef);
    }
    if (relkind === "m") {
      const res = await client.query<{
        def: string;
      }>(
        `SELECT 'CREATE MATERIALIZED VIEW ' || quote_ident(n.nspname) || '.' || quote_ident(c.relname) || ' AS\n' ||
                regexp_replace(pg_get_viewdef(c.oid, true), ';[[:space:]]*$', '') || ';' AS def
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'm'
         LIMIT 1`,
        [schema, table],
      );
      return (
        res.rows[0]?.def ??
        `-- Materialized view definition not available for "${schema}"."${table}"`
      );
    }
    if (relkind === "f") {
      return `-- ${this.qualifiedTableName("", schema, table).replace(/[\r\n]/g, " ")} is a foreign table.\n-- Reconstructing CREATE FOREIGN TABLE (server, FDW and column options) is not supported.`;
    }
    try {
      await client.query("BEGIN READ ONLY");
      await client.query("SET LOCAL search_path TO pg_catalog");
      const colRes = await client.query<DdlColumnRow>(
        `SELECT
         a.attname                                AS column_name,
         format_type(a.atttypid, a.atttypmod)    AS data_type,
         NOT a.attnotnull                         AS is_nullable,
         pg_get_expr(d.adbin, d.adrelid)         AS column_default,
          ${PG_GENERATED_KIND_EXPRESSION}           AS generated_kind,
         NULLIF(a.attidentity, '')                AS identity_kind,
         coll_ns.nspname                          AS collation_schema,
         coll.collname                            AS collation_name
       FROM pg_attribute a
       JOIN pg_class     c ON c.oid = a.attrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_type      t ON t.oid = a.atttypid
        LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
       LEFT JOIN pg_collation coll
         ON coll.oid = a.attcollation
        AND a.attcollation <> t.typcollation
       LEFT JOIN pg_namespace coll_ns ON coll_ns.oid = coll.collnamespace
       WHERE n.nspname = $1
         AND c.relname = $2
         AND a.attnum > 0
         AND NOT a.attisdropped
       ORDER BY a.attnum`,
        [schema, table],
      );
      const constraintRes = await client.query<{
        constraint_name: string;
        definition: string;
      }>(
        `SELECT con.conname AS constraint_name,
              pg_get_constraintdef(con.oid, false) AS definition
        FROM pg_constraint con
        JOIN pg_class     c ON c.oid = con.conrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
          AND con.contype IN ('p', 'c', 'u', 'f', 'x')
        ORDER BY CASE con.contype WHEN 'p' THEN 0 WHEN 'c' THEN 1
                   WHEN 'u' THEN 2 WHEN 'f' THEN 3 ELSE 4 END,
                 con.conname COLLATE "C", con.oid`,
        [schema, table],
      );
      const cols = colRes.rows.map((r) => {
        const columnName = r.column_name as string;
        const isComputed = r.generated_kind === "s" || r.generated_kind === "v";
        const nullable = isPgTrue(r.is_nullable);
        const notNull = !nullable ? " NOT NULL" : "";
        const identityClause = pgIdentityClause(r.identity_kind);
        const dataType =
          r.collation_schema && r.collation_name
            ? `${r.data_type} COLLATE ${this.quoteIdentifier(r.collation_schema)}.${this.quoteIdentifier(r.collation_name)}`
            : r.data_type;
        if (isComputed && r.column_default) {
          const generatedStorage =
            r.generated_kind === "v" ? "VIRTUAL" : "STORED";
          return `  ${this.quoteIdentifier(columnName)} ${dataType} GENERATED ALWAYS AS (${r.column_default}) ${generatedStorage}${notNull}`;
        }
        const defClause =
          !identityClause && r.column_default
            ? ` DEFAULT ${r.column_default}`
            : "";
        return `  ${this.quoteIdentifier(columnName)} ${dataType}${identityClause}${notNull}${defClause}`;
      });
      for (const constraint of constraintRes.rows) {
        cols.push(
          `  CONSTRAINT ${this.quoteIdentifier(constraint.constraint_name)} ${constraint.definition}`,
        );
      }
      return `-- Reconstructed PostgreSQL table DDL (columns and catalog table constraints).\n-- Not a pg_dump schema backup: dependencies must already exist.\n-- Sequences, standalone indexes, triggers, security, storage and partition/inheritance definitions are not included.\nCREATE TABLE ${this.qualifiedTableName("", schema, table)} (\n${cols.join(",\n")}\n);`;
    } finally {
      try {
        await client.query("ROLLBACK");
      } catch {}
    }
  }
  async getObjectDefinition(
    database: string,
    schema: string,
    name: string,
    kind: DdlOnlyDbObjectKind,
  ): Promise<string | null> {
    if (kind === "sequence") {
      return this.getSequenceDefinition(database, schema, name);
    }
    return this.getTypeDefinition(database, schema, name);
  }
  async getRoutineDefinition(
    database: string,
    schema: string,
    name: string,
    _kind: "function" | "procedure",
    routineIdentity?: string,
  ): Promise<string> {
    const parsedIdentity = parsePostgresRoutineIdentity(routineIdentity);
    if (parsedIdentity) {
      const byOidRes = await this.requirePool(database).query<{
        def: string;
      }>(
        `SELECT pg_get_functiondef(p.oid) AS def
         FROM pg_proc p
         WHERE p.oid = $1::oid
         LIMIT 1`,
        [parsedIdentity.oid],
      );
      const byOidDefinition = byOidRes.rows[0]?.def;
      if (byOidDefinition) {
        return byOidDefinition;
      }
    }

    const res = await this.requirePool(database).query<{
      def: string;
    }>(
      `SELECT pg_get_functiondef(p.oid) AS def
       FROM pg_proc p
       JOIN pg_namespace n ON n.oid = p.pronamespace
       WHERE n.nspname = $1 AND p.proname = $2
         AND NOT EXISTS (SELECT 1 FROM pg_aggregate a WHERE a.aggfnoid = p.oid)
       LIMIT 1`,
      [schema, name],
    );
    return res.rows[0]?.def ?? `-- Definition not available for ${name}`;
  }

  private async getSequenceDefinition(
    database: string,
    schema: string,
    name: string,
  ): Promise<string | null> {
    const res = await this.requirePool(database).query<{
      data_type: string;
      start_value: string | number;
      min_value: string | number;
      max_value: string | number;
      increment_by: string | number;
      cycle: boolean;
      cache_size: string | number;
    }>(
      `SELECT data_type,
              start_value,
              min_value,
              max_value,
              increment_by,
              cycle,
              cache_size
       FROM pg_sequences
       WHERE schemaname = $1 AND sequencename = $2
       LIMIT 1`,
      [schema, name],
    );
    const row = res.rows[0];
    if (!row) {
      return null;
    }

    const clauses = [
      `CREATE SEQUENCE ${this.qualifiedTableName("", schema, name)}`,
      row.data_type && row.data_type !== "bigint"
        ? `AS ${row.data_type}`
        : undefined,
      `INCREMENT BY ${row.increment_by}`,
      `MINVALUE ${row.min_value}`,
      `MAXVALUE ${row.max_value}`,
      `START WITH ${row.start_value}`,
      `CACHE ${row.cache_size}`,
      row.cycle ? "CYCLE" : "NO CYCLE",
    ].filter((value): value is string => Boolean(value));

    return `${clauses.join(" ")};`;
  }

  private async getTypeDefinition(
    database: string,
    schema: string,
    name: string,
  ): Promise<string | null> {
    const metaRes = await this.requirePool(database).query<{
      type_oid: string;
      typtype: string;
      typnotnull: boolean;
      typdefault: string | null;
      base_type: string | null;
    }>(
      `SELECT t.oid::text AS type_oid,
              t.typtype,
              t.typnotnull,
              t.typdefault,
              format_type(t.typbasetype, t.typtypmod) AS base_type
       FROM pg_type t
       JOIN pg_namespace n ON n.oid = t.typnamespace
       LEFT JOIN pg_class c ON c.oid = t.typrelid
       WHERE n.nspname = $1
         AND t.typname = $2
         AND (
           t.typtype IN ('e', 'd', 'r', 'm')
           OR (t.typtype = 'c' AND c.relkind = 'c')
         )
       LIMIT 1`,
      [schema, name],
    );
    const meta = metaRes.rows[0];
    if (!meta) {
      return null;
    }

    const qualifiedName = this.qualifiedTableName("", schema, name);
    if (meta.typtype === "e") {
      const labelsRes = await this.requirePool(database).query<{
        enumlabel: string;
      }>(
        `SELECT e.enumlabel
         FROM pg_enum e
         JOIN pg_type t ON t.oid = e.enumtypid
         JOIN pg_namespace n ON n.oid = t.typnamespace
         WHERE n.nspname = $1 AND t.typname = $2
         ORDER BY e.enumsortorder`,
        [schema, name],
      );
      const labels = labelsRes.rows.map(
        (row) => `'${row.enumlabel.replace(/'/g, "''")}'`,
      );
      return `CREATE TYPE ${qualifiedName} AS ENUM (${labels.join(", ")});`;
    }

    if (meta.typtype === "d") {
      const constraintsRes = await this.requirePool(database).query<{
        constraint_name: string;
        definition: string;
        is_validated: boolean;
      }>(
        `SELECT con.conname AS constraint_name,
                pg_get_constraintdef(con.oid, false) AS definition,
                con.convalidated AS is_validated
         FROM pg_constraint con
         WHERE con.contypid = $1::oid
           AND con.contype = 'c'
         ORDER BY con.conname COLLATE "C", con.oid`,
        [meta.type_oid],
      );
      const createDomain = [
        `CREATE DOMAIN ${qualifiedName} AS ${meta.base_type ?? "text"}`,
        meta.typdefault ? `DEFAULT ${meta.typdefault}` : undefined,
        meta.typnotnull ? "NOT NULL" : undefined,
      ].filter((value): value is string => Boolean(value));
      const statements = [
        `${createDomain.join(" ")};`,
        ...constraintsRes.rows.map((constraint) => {
          const definition = constraint.definition.replace(
            /\s+NOT VALID\s*$/i,
            "",
          );
          const notValid = constraint.is_validated ? "" : " NOT VALID";
          return `ALTER DOMAIN ${qualifiedName} ADD CONSTRAINT ${this.quoteIdentifier(constraint.constraint_name)} ${definition}${notValid};`;
        }),
      ];
      return statements.join("\n");
    }

    if (meta.typtype === "r" || meta.typtype === "m") {
      const rangeRes = await this.requirePool(database).query<{
        range_schema: string;
        range_name: string;
        multirange_name: string | null;
        subtype: string;
        subtype_opclass: string | null;
        collation: string | null;
        canonical: string | null;
        subtype_diff: string | null;
      }>(
        `SELECT range_ns.nspname AS range_schema,
                range_type.typname AS range_name,
                multirange_type.typname AS multirange_name,
                format_type(r.rngsubtype, NULL) AS subtype,
                CASE WHEN r.rngsubopc <> 0
                     THEN format('%I.%I', opclass_ns.nspname, opc.opcname)
                END AS subtype_opclass,
                CASE WHEN r.rngcollation <> 0
                     THEN format('%I.%I', coll_ns.nspname, coll.collname)
                END AS collation,
                CASE WHEN r.rngcanonical <> 0
                     THEN format('%I.%I', canonical_ns.nspname, canonical_proc.proname)
                END AS canonical,
                CASE WHEN r.rngsubdiff <> 0
                     THEN format('%I.%I', subtype_diff_ns.nspname, subtype_diff_proc.proname)
                END AS subtype_diff
         FROM pg_range r
         JOIN pg_type range_type ON range_type.oid = r.rngtypid
         JOIN pg_namespace range_ns ON range_ns.oid = range_type.typnamespace
         LEFT JOIN pg_type multirange_type ON multirange_type.oid = r.rngmultitypid
         LEFT JOIN pg_opclass opc ON opc.oid = r.rngsubopc
         LEFT JOIN pg_namespace opclass_ns ON opclass_ns.oid = opc.opcnamespace
         LEFT JOIN pg_collation coll ON coll.oid = r.rngcollation
         LEFT JOIN pg_namespace coll_ns ON coll_ns.oid = coll.collnamespace
         LEFT JOIN pg_proc canonical_proc ON canonical_proc.oid = r.rngcanonical
         LEFT JOIN pg_namespace canonical_ns ON canonical_ns.oid = canonical_proc.pronamespace
         LEFT JOIN pg_proc subtype_diff_proc ON subtype_diff_proc.oid = r.rngsubdiff
         LEFT JOIN pg_namespace subtype_diff_ns ON subtype_diff_ns.oid = subtype_diff_proc.pronamespace
         WHERE r.${meta.typtype === "m" ? "rngmultitypid" : "rngtypid"} = $1::oid
         LIMIT 1`,
        [meta.type_oid],
      );
      const range = rangeRes.rows[0];
      if (!range) {
        return null;
      }

      const rangeName = this.qualifiedTableName(
        "",
        range.range_schema,
        range.range_name,
      );
      const clauses = [
        `SUBTYPE = ${range.subtype}`,
        range.multirange_name
          ? `MULTIRANGE_TYPE_NAME = ${this.quoteIdentifier(range.multirange_name)}`
          : undefined,
        range.subtype_opclass
          ? `SUBTYPE_OPCLASS = ${range.subtype_opclass}`
          : undefined,
        range.collation ? `COLLATION = ${range.collation}` : undefined,
        range.canonical ? `CANONICAL = ${range.canonical}` : undefined,
        range.subtype_diff ? `SUBTYPE_DIFF = ${range.subtype_diff}` : undefined,
      ].filter((value): value is string => Boolean(value));
      const generatedForMultirange =
        meta.typtype === "m"
          ? `-- ${qualifiedName} is the multirange companion generated for ${rangeName}.\n`
          : "";
      return `${generatedForMultirange}CREATE TYPE ${rangeName} AS RANGE (\n${clauses
        .map((clause) => `  ${clause}`)
        .join(",\n")}\n);`;
    }

    const attributesRes = await this.requirePool(database).query<{
      column_name: string;
      data_type: string;
    }>(
      `SELECT a.attname AS column_name,
              format_type(a.atttypid, a.atttypmod) AS data_type
       FROM pg_type t
       JOIN pg_namespace n ON n.oid = t.typnamespace
       JOIN pg_class c ON c.oid = t.typrelid
       JOIN pg_attribute a ON a.attrelid = c.oid
       WHERE n.nspname = $1
         AND t.typname = $2
         AND c.relkind = 'c'
         AND a.attnum > 0
         AND NOT a.attisdropped
       ORDER BY a.attnum`,
      [schema, name],
    );
    const attributes = attributesRes.rows.map(
      (row) => `  ${this.quoteIdentifier(row.column_name)} ${row.data_type}`,
    );
    return `CREATE TYPE ${qualifiedName} AS (\n${attributes.join(",\n")}\n);`;
  }
  async runTransaction(
    operations: import("./types").TransactionOperation[],
    context?: import("./types").TransactionContext,
    scope?: import("./types").TransactionOptions,
  ): Promise<void> {
    throwIfTransactionCancelled(context);
    const waitOperation: PostgresPoolWaitOperation = { cancelled: false };
    let client: PoolClient | undefined;
    let transactionStarted = false;
    let commitAttempted = false;
    let rollbackConfirmed = false;
    let discardTransactionClient = false;
    const cancel = () => {
      waitOperation.cancelled = true;
      waitOperation.wakePoolWait?.();
      waitOperation.cancelPoolCheckout?.();
      if (client && this.activeTransactionClients.delete(client)) {
        void this.discardAfterCancel([client]);
      }
    };
    context?.signal.addEventListener("abort", cancel, { once: true });
    try {
      throwIfTransactionCancelled(context);
      const acquired = await this.acquirePoolClient(
        waitOperation,
        this.requirePool(scope?.database),
        () => {
          if (waitOperation.cancelled) {
            throw new Error(
              "PostgreSQL transaction cancelled before execution.",
            );
          }
          throwIfTransactionCancelled(context);
        },
      );
      if (waitOperation.cancelled) {
        acquired.release(true);
        throwIfTransactionCancelled(context);
        throw new Error("PostgreSQL transaction cancelled before execution.");
      }
      client = acquired;
      this.activeTransactionClients.add(client);
      const transactionClient = client;
      const assertActive = () => {
        throwIfTransactionCancelled(context);
        if (
          waitOperation.cancelled ||
          !this.activeTransactionClients.has(transactionClient)
        ) {
          throw new Error("PostgreSQL transaction cancelled before execution.");
        }
      };
      const queryTransaction = async (sql: string, params?: unknown[]) => {
        assertActive();
        const result =
          params === undefined
            ? await transactionClient.query(sql)
            : await transactionClient.query(sql, params);
        assertActive();
        return result;
      };
      transactionStarted = true;
      await queryTransaction("BEGIN");
      const identities = new TransactionIdentityStore();
      for (const [index, op] of operations.entries()) {
        const res = await queryTransaction(op.sql, op.params ?? []);
        assertTransactionAffectedRows(op, res.rowCount ?? 0);
        await identities.capture(
          index,
          op,
          res.rows,
          async (sql, params) => (await queryTransaction(sql, params)).rows,
        );
      }
      await verifyTransaction(
        this,
        identities.resolve(scope?.verifications),
        async (verification) => {
          const result = await queryTransaction(
            verification.sql,
            verification.params,
          );
          return result.rows.map((row) =>
            Object.fromEntries(
              verification.values.map((_, index) => {
                const value = row[`__col_${index}`];
                return [
                  `__col_${index}`,
                  value !== null &&
                  typeof value === "object" &&
                  !(value instanceof Date) &&
                  isPointValue(value)
                    ? `(${String(value.x)}, ${String(value.y)})`
                    : value,
                ];
              }),
            ),
          );
        },
        context,
      );
      commitAttempted = true;
      await queryTransaction("COMMIT");
    } catch (error) {
      if (
        client &&
        transactionStarted &&
        this.activeTransactionClients.has(client)
      ) {
        try {
          await client.query("ROLLBACK");
          rollbackConfirmed = true;
        } catch (rollbackError) {
          discardTransactionClient = true;
          throw new AggregateError(
            [error, rollbackError],
            "PostgreSQL transaction and rollback failed; the connection was discarded.",
          );
        }
      }
      if (rollbackConfirmed && isPostgresStatementRejection(error)) {
        throw new PostgresStatementRejectedAndRolledBackError(error);
      }
      if (rollbackConfirmed && error instanceof TransactionVerificationError) {
        error.rollbackConfirmed = true;
      } else if (
        rollbackConfirmed &&
        !commitAttempted &&
        !(error instanceof DatabaseError) &&
        !isMutationNotExecutedError(error)
      ) {
        throw new MutationNotExecutedError(
          error instanceof Error ? error.message : String(error),
          error,
        );
      }
      throw error;
    } finally {
      context?.signal.removeEventListener("abort", cancel);
      if (client && this.activeTransactionClients.delete(client)) {
        if (discardTransactionClient) client.release(true);
        else client.release();
      }
    }
  }
  mapTypeCategory(nativeType: string): TypeCategory {
    const ct = nativeType.toLowerCase().split("(")[0].trim();
    if (
      nativeType.toLowerCase().endsWith("[]") ||
      nativeType.toLowerCase().startsWith("_") ||
      ct === "array"
    )
      return "array";
    if (ct === "boolean" || ct === "bool") return "boolean";
    if (
      ct === "smallint" ||
      ct === "integer" ||
      ct === "bigint" ||
      ct === "serial" ||
      ct === "bigserial" ||
      ct === "smallserial" ||
      ct === "oid" ||
      ct === "xid" ||
      ct === "cid"
    )
      return "integer";
    if (
      ct === "real" ||
      ct === "double precision" ||
      ct === "float4" ||
      ct === "float8"
    )
      return "float";
    if (ct === "numeric" || ct === "decimal" || ct === "money")
      return "decimal";
    if (ct === "date") return "date";
    if (
      ct === "time" ||
      ct === "timetz" ||
      ct === "time with time zone" ||
      ct === "time without time zone"
    )
      return "time";
    if (ct.startsWith("timestamp")) return "datetime";
    if (ct === "bytea") return "binary";
    if (ct === "json" || ct === "jsonb") return "json";
    if (ct === "uuid") return "uuid";
    if (PG_GEOMETRIC_TYPES.has(ct)) return "spatial";
    if (ct === "interval" || nativeType.toLowerCase().startsWith("interval"))
      return "interval";
    if (ct === "bit" || ct === "varbit") return "other";
    if (ct === "inet" || ct === "cidr" || ct === "macaddr" || ct === "macaddr8")
      return "text";
    if (ct === "tsvector" || ct === "tsquery") return "text";
    if (
      ct === "text" ||
      ct === "char" ||
      ct === "bpchar" ||
      ct === "varchar" ||
      ct.startsWith("character") ||
      ct === "name" ||
      ct === "xml"
    )
      return "text";
    return "other";
  }
  protected override enrichColumn(column: ColumnMeta): ColumnTypeMeta {
    const enriched = super.enrichColumn(column);
    // Only the catalog tells an enum, or the citext extension's type (also
    // under a domain or in a schema off search_path), from other named types.
    const category = column.postgresEnum
      ? "enum"
      : column.postgresCitextSchema !== undefined
        ? "text"
        : undefined;
    if (!category) return enriched;
    return {
      ...enriched,
      category,
      filterOperators: resolveFilterOperators(category, {
        filterable: enriched.filterable,
        nullable: enriched.nullable,
      }),
    };
  }
  protected getValueSemantics(
    nativeType: string,
    _category: TypeCategory,
  ): ValueSemantics {
    const ct = nativeType.toLowerCase().split("(")[0].trim();
    if (ct === "boolean" || ct === "bool") return "boolean";
    if (ct === "bit" || ct === "varbit" || ct === "bit varying") {
      return "bit";
    }
    return "plain";
  }
  protected override isFilterable(
    nativeType: string,
    category: TypeCategory,
  ): boolean {
    if (category === "interval" || category === "spatial") {
      return true;
    }
    return super.isFilterable(nativeType, category);
  }
  protected override supportsExactTextFilter(nativeType: string): boolean {
    // inet, macaddr, tsvector, tsquery and xml are text here but not strings.
    const ct = nativeType.toLowerCase().split("(")[0].trim();
    return (
      ["text", "varchar", "char", "bpchar", "name"].includes(ct) ||
      ct.startsWith("character")
    );
  }
  isDatetimeWithTime(nativeType: string): boolean {
    const ct = nativeType.toLowerCase();
    return (
      ct.startsWith("timestamp") ||
      ct === "timetz" ||
      ct === "time with time zone" ||
      ct === "time"
    );
  }
  override buildPagination(
    offset: number,
    limit: number,
    paramIndex: number,
  ): PaginationResult {
    return {
      sql: `LIMIT $${paramIndex} OFFSET $${paramIndex + 1}`,
      params: [limit, offset],
    };
  }
  override buildInsertValueExpr(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    const parameter = `$${paramIndex}`;
    if (column.category === "other" || column.category === "enum") {
      return `${parameter}::${column.nativeType}`;
    }
    return parameter;
  }
  override buildSetExpr(column: ColumnTypeMeta, paramIndex: number): string {
    return `${this.quoteIdentifier(column.name)} = ${this.buildInsertValueExpr(column, paramIndex)}`;
  }
  buildTablePrimaryKeyExpr(column: ColumnTypeMeta): string | null {
    if (column.postgresIntervalPrimaryKey) {
      return this.postgresIntervalKeyBytes(column);
    }
    return column.postgresArrayPrimaryKey
      ? `${this.quoteIdentifier(column.name)}::pg_catalog.text`
      : null;
  }
  private postgresIntervalKeyBytes(
    column: ColumnTypeMeta,
    expression = this.quoteIdentifier(column.name),
  ): string {
    return column.postgresIntervalPrimaryKey === "array"
      ? `pg_catalog.array_send(${expression})`
      : `pg_catalog.interval_send(${expression})`;
  }
  coercePrimaryKeyValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (column.postgresIntervalPrimaryKey) {
      if (
        !isPostgresIntervalPrimaryKeyValue(
          value,
          column.postgresIntervalPrimaryKey,
        )
      ) {
        throw new Error(
          `PostgreSQL interval primary key "${column.name}" is missing its exact row identity. Refresh the table and retry.`,
        );
      }
      return Buffer.from(value.$rapidbPgIntervalKey, "hex");
    }
    if (!column.postgresArrayPrimaryKey) {
      return this.coerceInputValue(value, column);
    }
    if (!isPostgresArrayPrimaryKeyValue(value)) {
      throw new Error(
        `PostgreSQL array primary key "${column.name}" is missing its exact row identity. Refresh the table and retry.`,
      );
    }
    // The parameter is inferred (or cast) to the column's native type. Do not
    // parse this literal into a JS array: that would reset its lower bounds.
    return value.$rapidbPgArrayKey;
  }
  buildPrimaryKeyComparison(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null {
    if (column.postgresDomainEnumBase) {
      return {
        sql: this.buildOriginalValueComparison(column, paramIndex),
        params: [value],
      };
    }
    if (column.postgresIntervalPrimaryKey) {
      const name = this.quoteIdentifier(column.name);
      // pg binds Buffer as a binary parameter, so the server receives the
      // stored interval/array directly, without parsing IntervalStyle text.
      // Native equality uses the PK index; check the exact bytes too because
      // PostgreSQL can consider distinct interval representations equal.
      // Infer the parameter type from equality before using it with array_send,
      // including for arrays of domains and domains over arrays.
      const bind = `$${paramIndex}`;
      const bytes = this.postgresIntervalKeyBytes(column);
      const sql = `(${name} = ${bind} AND ${bytes} = ${this.postgresIntervalKeyBytes(column, bind)})`;
      if (Buffer.isBuffer(value)) {
        this.intervalKeyPreviews.set(value, {
          sql,
          // A copyable SQL preview cannot express pg's typed binary bind.
          // Show the equivalent exact byte comparison instead.
          preview: `(${bytes} = pg_catalog.decode(${bind}, 'hex'))`,
        });
      }
      return { sql, params: [value] };
    }
    const stored = this.buildTablePrimaryKeyExpr(column);
    if (!stored) return null;
    const name = this.quoteIdentifier(column.name);
    const literal = `$${paramIndex}::pg_catalog.text`;
    // Keep native indexed equality, but reject a changed interpretation of
    // the literal (e.g. a different array_nulls setting on this connection).
    return {
      sql: `(${name} = (${literal})::${column.nativeType} AND ${stored} COLLATE pg_catalog."C" = ${literal})`,
      params: [value],
    };
  }
  override buildOriginalValueComparison(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    const name = this.quoteIdentifier(column.name);
    const type = column.nativeType.toLowerCase();
    if (type === "json" || type === "xml") {
      return `${name}::text = $${paramIndex}::text`;
    }
    if (
      column.category === "spatial" ||
      type === "json[]" ||
      type === "xml[]"
    ) {
      return `${name}::text = ($${paramIndex}::${column.nativeType})::text`;
    }
    if (column.postgresDomainEnumBase) {
      // No = resolves for a domain over an enum; its base enum's does.
      const base = column.postgresDomainEnumBase;
      return `${name}::${base} = $${paramIndex}::${base}`;
    }
    return super.buildOriginalValueComparison(column, paramIndex);
  }
  protected override getQuestionMarkPlaceholderOptions(): IndexedPlaceholderOptions {
    return { dialect: "pg" };
  }
  private materializeIntervalKeyPreviews(
    sql: string,
    params: readonly unknown[] | undefined,
  ): { sql: string; params: readonly unknown[] | undefined } {
    const previewParams = params?.map((param) => {
      if (!Buffer.isBuffer(param)) return param;
      const key = this.intervalKeyPreviews.get(param);
      if (!key || !sql.includes(key.sql)) return param;
      sql = sql.replace(key.sql, () => key.preview);
      return param.toString("hex");
    });
    return { sql, params: previewParams };
  }
  override materializePreviewSql(
    sql: string,
    params?: readonly unknown[],
  ): string {
    const preview = this.materializeIntervalKeyPreviews(sql, params);
    return super.materializePreviewSql(preview.sql, preview.params);
  }
  materializePreviewColumnSql(
    sql: string,
    params: readonly unknown[] | undefined,
    columns: readonly (ColumnTypeMeta | undefined)[],
  ): string {
    if (!params || params.length === 0 || columns.length === 0) {
      return this.materializePreviewSql(sql, params);
    }
    const preview = this.materializeIntervalKeyPreviews(sql, params);
    const previewParams = preview.params ?? params;
    const offsets = indexedPlaceholderOffsets(preview.sql, "$", {
      dialect: "pg",
    });
    return replaceIndexedPlaceholders(
      preview.sql,
      offsets,
      ({ index, text }) => {
        if (index < 0 || index >= previewParams.length) {
          return text;
        }
        return this.formatColumnAwarePreviewLiteral(
          previewParams[index],
          columns[index],
        );
      },
    );
  }
  materializePreviewInsertSql(
    sql: string,
    params: readonly unknown[] | undefined,
    columns: readonly ColumnTypeMeta[],
  ): string {
    return this.materializePreviewColumnSql(sql, params, columns);
  }
  private formatColumnAwarePreviewLiteral(
    value: unknown,
    column: ColumnTypeMeta | undefined,
  ): string {
    if (column?.category === "array" && Array.isArray(value)) {
      return this.formatTypedPostgresArrayLiteral(value, column.nativeType);
    }
    return this.formatPreviewSqlLiteral(value);
  }
  private formatTypedPostgresArrayLiteral(
    value: readonly unknown[],
    nativeType: string,
  ): string {
    const arrayLiteral =
      value.length === 0
        ? "ARRAY[]"
        : this.formatPostgresArrayLiteralValue(value);
    return `CAST(${arrayLiteral} AS ${nativeType})`;
  }
  private formatPostgresArrayLiteralValue(value: unknown): string {
    if (value === null || value === undefined) {
      return "NULL";
    }
    if (Array.isArray(value)) {
      return `ARRAY[${value.map((entry) => this.formatPostgresArrayLiteralValue(entry)).join(", ")}]`;
    }
    return this.formatPreviewSqlLiteral(value);
  }
  protected override formatPreviewSqlLiteral(value: unknown): string {
    if (value === null || value === undefined) {
      return "NULL";
    }
    if (Array.isArray(value)) {
      if (value.length === 0) {
        return "'{}'";
      }
      return this.formatPostgresArrayLiteralValue(value);
    }
    if (Buffer.isBuffer(value)) {
      return `'\\x${value.toString("hex")}'::bytea`;
    }
    if (value instanceof ArrayBuffer) {
      return `'\\x${Buffer.from(new Uint8Array(value)).toString("hex")}'::bytea`;
    }
    if (ArrayBuffer.isView(value)) {
      return `'\\x${Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("hex")}'::bytea`;
    }
    if (typeof value === "string") {
      return `'${escapePostgresPreviewString(value)}'`;
    }
    return super.formatPreviewSqlLiteral(value);
  }
  override coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined || value === "") return value;
    if (typeof value !== "string") return value;
    if (this.hasBooleanSemantics(column)) {
      const normalized = this.parseBooleanInput(value);
      if (normalized !== null) {
        return normalized;
      }
    }
    if (column.category === "array") {
      return jsonArrayLiteralToPgArrayLiteral(
        value,
        postgresArrayDelimiter(column),
      );
    }
    if (column.category === "json") {
      return value;
    }
    if (column.category === "interval" && value.startsWith("{")) {
      try {
        const obj = JSON.parse(value) as Record<string, number>;
        let iso = "P";
        if (obj.years) iso += `${obj.years}Y`;
        if (obj.months) iso += `${obj.months}M`;
        if (obj.days) iso += `${obj.days}D`;
        const hasTime = obj.hours || obj.minutes || obj.seconds;
        if (hasTime) {
          iso += "T";
          if (obj.hours) iso += `${obj.hours}H`;
          if (obj.minutes) iso += `${obj.minutes}M`;
          if (obj.seconds) iso += `${obj.seconds}S`;
        }
        if (iso === "P") iso = "P0D";
        return iso;
      } catch {}
      return value;
    }
    if (column.category === "binary") {
      return super.coerceInputValue(value, column);
    }
    if (ISO_DATETIME_RE.test(value) && column.category === "date") {
      return isoToLocalDateStr(value) ?? value;
    }
    return value;
  }
  override formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined) return value;
    if (Buffer.isBuffer(value)) return super.formatOutputValue(value, column);
    if (typeof value === "bigint") return value.toString();
    if (typeof value === "number" && !Number.isFinite(value)) {
      return String(value);
    }
    if (typeof value === "string") {
      if (column.category === "json") {
        return value;
      }
      if (column.category === "array") {
        return normalizePostgresArrayTextForDisplay(
          value,
          column.nativeType,
          postgresArrayDelimiter(column),
        );
      }
    }
    if (
      value !== null &&
      typeof value === "object" &&
      !(value instanceof Date)
    ) {
      if (column.category === "array" && Array.isArray(value)) {
        return serializeArrayPreservingRawTokens(
          value,
          postgresArrayElementKind(column.nativeType) === "numeric",
        );
      }
      const formattedInterval = formatPostgresIntervalLikeValue(value);
      if (formattedInterval !== null) {
        return formattedInterval;
      }
      if (isCircleValue(value)) {
        return `<(${String(value.x)},${String(value.y)}),${String(value.radius)}>`;
      }
      if (isPointValue(value)) {
        return `(${String(value.x)}, ${String(value.y)})`;
      }
      return safeJsonStringify(value);
    }
    if (this.isDatetimeWithTime(column.nativeType)) {
      const formatted = formatDatetimeForDisplay(value);
      if (formatted !== null) return formatted;
    }
    return value;
  }
  override checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    const baseType = column.nativeType.toLowerCase().split("(")[0].trim();
    if (column.category === "integer") {
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        { precision: null, scale: 0 },
        options,
      );
    }
    if (column.category === "decimal") {
      if (baseType === "money") {
        return null;
      }
      if (!["numeric", "decimal"].includes(baseType)) {
        return null;
      }
      const constraint = this.parseExactNumericConstraint(column.nativeType);
      if (constraint.precision !== null && constraint.scale === null) {
        constraint.scale = 0;
      }
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        constraint,
        options,
      );
    }
    if (column.category === "float") {
      if (canonicalizePostgresFloatSpecial(expectedValue)) {
        return this.checkNormalizedPersistedEdit(
          column,
          expectedValue,
          options,
          canonicalizePostgresFloatSpecial,
        );
      }
      const significantDigits =
        baseType === "real" || baseType === "float4" ? 7 : 17;
      return this.checkApproximateNumericPersistedEdit(
        column,
        expectedValue,
        significantDigits,
        options,
      );
    }
    if (column.category === "boolean") {
      return this.checkBooleanPersistedEdit(
        column,
        normalizePostgresBooleanInput(expectedValue),
        options,
      );
    }
    if (column.category === "binary") {
      return this.checkBinaryPersistedEdit(column, expectedValue, options);
    }
    if (column.category === "json") {
      return this.checkJsonPersistedEdit(
        column,
        expectedValue,
        options,
        baseType === "jsonb",
      );
    }
    if (column.category === "uuid") {
      return this.checkUuidPersistedEdit(
        column,
        normalizePostgresUuidInput(expectedValue),
        options,
      );
    }
    if (column.category === "array") {
      const comparisonType = postgresArrayComparisonType(column);
      if (comparisonType === null) {
        return {
          ok: true,
          shouldVerify: false,
        };
      }
      const arrayColumn =
        comparisonType === column.nativeType
          ? column
          : { ...column, nativeType: comparisonType };
      const elementKind = postgresArrayElementKind(comparisonType);
      if (elementKind === "temporal" || elementKind === "geometric") {
        return {
          ok: true,
          shouldVerify: false,
        };
      }
      const canonicalizeElement =
        postgresArrayElementCanonicalizer(comparisonType);
      const delimiter = postgresArrayDelimiter(column);
      if (
        isBoundedPostgresArrayText(expectedValue) ||
        isBoundedPostgresArrayText(options?.persistedValue)
      ) {
        // Bounds are part of the value: compare them as well as the elements.
        const parseElement: (token: string) => unknown =
          elementKind === "boolean"
            ? normalizePostgresBooleanArrayInput
            : (canonicalizeElement ?? ((token) => token));
        return this.checkNormalizedPersistedEdit(
          column,
          expectedValue,
          options,
          (value) =>
            canonicalizePostgresArrayWithBounds(value, parseElement, delimiter),
          `Column "${column.name}" expects a PostgreSQL array value.`,
        );
      }
      let normalizedExpected = expectedValue;
      if (elementKind === "boolean") {
        try {
          if (Array.isArray(expectedValue)) {
            normalizedExpected =
              normalizePostgresBooleanArrayInput(expectedValue);
          } else if (
            typeof expectedValue === "string" &&
            /^[[{]/.test(expectedValue.trim())
          ) {
            normalizedExpected = parsePostgresArrayLiteral(
              jsonArrayLiteralToPgArrayLiteral(expectedValue),
              normalizePostgresBooleanArrayInput,
            );
          }
        } catch {
          return {
            ok: false,
            shouldVerify: false,
            message: `Column "${column.name}" expects a valid PostgreSQL boolean array.`,
          };
        }
      } else if (typeof expectedValue === "string") {
        normalizedExpected = this.formatOutputValue(expectedValue, arrayColumn);
      }
      normalizedExpected = this.formatOutputValue(
        normalizedExpected,
        arrayColumn,
      );
      let persistedValue = options
        ? this.formatOutputValue(options.persistedValue, arrayColumn)
        : undefined;
      if (canonicalizeElement) {
        normalizedExpected = canonicalizePostgresArrayElements(
          normalizedExpected,
          canonicalizeElement,
          delimiter,
        );
        persistedValue = canonicalizePostgresArrayElements(
          persistedValue,
          canonicalizeElement,
          delimiter,
        );
      }
      const normalizedOptions = options
        ? { ...options, persistedValue }
        : options;
      return this.checkJsonArrayPersistedEdit(
        arrayColumn,
        normalizedExpected,
        normalizedOptions,
      );
    }
    if (
      column.category === "date" ||
      column.category === "time" ||
      column.category === "datetime"
    ) {
      return {
        ok: true,
        shouldVerify: false,
      };
    }
    if (column.category === "text") {
      if (["char", "bpchar", "character"].includes(baseType)) {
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
  // PostgreSQL also reads its special values, named time zones, BC dates
  // and many time forms; it answers anything else with its own error.
  protected override acceptsTemporalFilterKeyword(
    column: ColumnTypeMeta,
    value: string,
  ): boolean {
    const text = value.trim();
    if (/^(?:[+-]?infinity|epoch|now|today|tomorrow|yesterday)$/i.test(text)) {
      return true;
    }
    if (column.category === "time") return true;
    return (
      column.category === "datetime" &&
      /^\d{4,}-\d{1,2}-\d{1,2}(?:[ T][\d:.]+)?(?:\s*[+-]\d{1,2}(?::?\d{2}){0,2}|\s+[A-Za-z][\w+\-/]*)?(?:\s+BC)?$/i.test(
        text,
      )
    );
  }
  override buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    paramIndex: number,
  ): FilterConditionResult | null {
    const preamble = this.createFilterConditionPreamble(
      column,
      operator,
      value,
    );
    if (!preamble) return null;
    if (preamble.kind === "resolved") return preamble.condition;
    const col = preamble.columnSql;
    const val = preamble.value;
    if (
      (typeof val === "string" ? [val] : val).some((part) =>
        part.includes("\u0000"),
      )
    ) {
      throw markRequestRefusal(
        new Error(
          `[RapiDB Filter] Column ${column.name} cannot be compared with a value that contains a NUL character: PostgreSQL text cannot hold one.`,
        ),
      );
    }
    if (
      column.rangeSubtype &&
      (operator === "like" || operator === "ilike") &&
      typeof val === "string"
    ) {
      const subtypeValue = val.trim();
      if (!subtypeValue) {
        return null;
      }
      return {
        sql: `${col} @> $${paramIndex}::${column.rangeSubtype}`,
        params: [subtypeValue],
      };
    }
    if (column.category === "array") {
      if (operator !== "like" && operator !== "ilike") {
        return null;
      }
      const arrayValue = typeof val === "string" ? val : val[0];
      return {
        sql: `to_jsonb(${col})::text ILIKE $${paramIndex} ESCAPE '!'`,
        params: [literalContainsPattern(arrayValue)],
      };
    }
    if (
      column.category === "binary" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const sqlOp = operator === "neq" ? "<>" : "=";
      return {
        sql: `${col} ${sqlOp} $${paramIndex}`,
        params: [this.coerceInputValue(val, column)],
      };
    }
    if (
      this.hasBooleanSemantics(column) &&
      (operator === "eq" || operator === "neq")
    ) {
      const strVal = (typeof val === "string" ? val : val[0]).toLowerCase();
      if (strVal === "true" || strVal === "false") {
        const boolVal = strVal === "true";
        const op = operator === "neq" ? "!=" : "=";
        return { sql: `${col} ${op} $${paramIndex}`, params: [boolVal] };
      }
    }
    if (column.category === "spatial" && typeof val === "string") {
      if (operator !== "eq" && operator !== "neq") {
        return null;
      }
      const spatialType = column.nativeType.toLowerCase().split("(")[0].trim();
      const searchValue = val.trim();
      if (!searchValue) {
        return null;
      }
      const spatialExpr =
        spatialType === "point"
          ? `REPLACE(CAST(${col} AS TEXT), ',', ', ')`
          : `CAST(${col} AS TEXT)`;
      const normalizedSearchValue =
        spatialType === "point"
          ? searchValue.replace(/\s*,\s*/g, ", ")
          : searchValue;
      return {
        sql: `${spatialExpr} ${operator === "neq" ? "<>" : "="} $${paramIndex}`,
        params: [normalizedSearchValue],
      };
    }
    if (column.category === "json" && typeof val === "string") {
      const normalizedJson = normalizeJsonFilterValue(val);
      if (normalizedJson !== null) {
        const jsonCast =
          column.nativeType.toLowerCase() === "jsonb" ? "jsonb" : "json";
        if (operator === "eq") {
          return {
            sql: `(${col})::${jsonCast} = $${paramIndex}::${jsonCast}`,
            params: [normalizedJson],
          };
        }
        if (operator === "neq") {
          return {
            sql: `(${col})::${jsonCast} <> $${paramIndex}::${jsonCast}`,
            params: [normalizedJson],
          };
        }
      }
      if (operator === "like" || operator === "ilike") {
        const searchValue = val.trim();
        if (!searchValue) {
          return null;
        }
        return {
          sql: `CAST(${col} AS TEXT) ILIKE $${paramIndex} ESCAPE '!'`,
          params: [literalContainsPattern(searchValue)],
        };
      }
    }
    if (column.category === "date" && typeof val === "string") {
      if (operator === "like" || operator === "ilike") {
        const normalized = this.normalizeFilterValue(column, "eq", val);
        const searchValue =
          typeof normalized === "string" && normalized.trim() !== ""
            ? normalized.trim()
            : val;
        return {
          sql: `CAST(${col} AS TEXT) ILIKE $${paramIndex} ESCAPE '!'`,
          params: [literalContainsPattern(searchValue)],
        };
      }
      if (operator === "between" && Array.isArray(val)) {
        return {
          sql: `${col} BETWEEN $${paramIndex}::date AND $${paramIndex + 1}::date`,
          params: [val[0], val[1]],
        };
      }
      if (operator === "in") {
        const parts = splitSqlFilterList(val);
        const placeholders = parts
          .map((_, index) => `$${paramIndex + index}::date`)
          .join(", ");
        return { sql: `${col} IN (${placeholders})`, params: parts };
      }
      const sqlOp = this.sqlOperator(operator);
      return {
        sql: `${col} ${sqlOp} $${paramIndex}::date`,
        params: [val],
      };
    }
    if (column.category === "datetime" || column.category === "time") {
      if (operator === "like" || operator === "ilike") {
        const v = typeof val === "string" ? val : val[0];
        const searchValue = normalizeTemporalSearchValue(v);
        return {
          sql: `CAST(${col} AS TEXT) ILIKE $${paramIndex} ESCAPE '!'`,
          params: [searchValue],
        };
      }
      const castType = postgresTemporalCastType(column);
      if (operator === "between" && Array.isArray(val)) {
        const startValue = normalizePostgresTemporalValue(val[0]);
        const endValue = normalizePostgresTemporalValue(val[1]);
        return {
          sql: `${col} BETWEEN $${paramIndex}::${castType} AND $${paramIndex + 1}::${castType}`,
          params: [startValue, endValue],
        };
      }
      if (operator === "in" && typeof val === "string") {
        const parts = splitSqlFilterList(val)
          .map((part) => normalizePostgresTemporalValue(part))
          .filter(Boolean);
        const placeholders = parts
          .map((_, index) => `$${paramIndex + index}::${castType}`)
          .join(", ");
        return { sql: `${col} IN (${placeholders})`, params: parts };
      }
      if (typeof val === "string") {
        const sqlOp = operator === "neq" ? "<>" : this.sqlOperator(operator);
        return {
          sql: `${col} ${sqlOp} $${paramIndex}::${castType}`,
          params: [normalizePostgresTemporalValue(val)],
        };
      }
    }
    if (column.category === "interval") {
      if (typeof val !== "string") {
        return null;
      }
      if (operator === "eq" || operator === "neq") {
        const intervalValue = val.trim();
        if (!intervalValue) {
          return null;
        }
        return {
          sql: `${col} ${operator === "neq" ? "<>" : "="} $${paramIndex}::interval`,
          params: [intervalValue],
        };
      }
      return null;
    }
    if (
      this.isNumericCategory(column.category) &&
      operator !== "in" &&
      typeof val === "string" &&
      !Number.isNaN(Number(val)) &&
      val !== ""
    ) {
      const ct = column.nativeType.toLowerCase().split("(")[0].trim();
      const sqlOp = this.sqlOperator(operator);
      if (column.category === "decimal") {
        return { sql: `${col} ${sqlOp} $${paramIndex}`, params: [val] };
      }
      if (
        column.category === "float" &&
        (operator === "eq" || operator === "neq")
      ) {
        const numericValue = Number(val);
        const tolerance = approximateNumericFilterTolerance(val);
        const deltaExpr = `ABS((${col})::double precision - $${paramIndex}::double precision)`;
        const toleranceExpr =
          `GREATEST($${paramIndex + 1}::double precision, ` +
          `ABS($${paramIndex + 2}::double precision) * $${paramIndex + 3}::double precision)`;
        return {
          sql:
            operator === "neq"
              ? `${deltaExpr} >= ${toleranceExpr}`
              : `${deltaExpr} < ${toleranceExpr}`,
          params: [numericValue, tolerance, numericValue, tolerance],
        };
      }
      if (ct === "bigint" && /^[+-]?\d+$/.test(val)) {
        return { sql: `${col} ${sqlOp} $${paramIndex}`, params: [BigInt(val)] };
      }
      if (column.category === "integer" && !/^[+-]?\d+$/.test(val)) {
        return {
          sql: `${col} ${sqlOp} $${paramIndex}::numeric`,
          params: [val],
        };
      }
      return { sql: `${col} ${sqlOp} $${paramIndex}`, params: [Number(val)] };
    }
    if (operator === "between" && Array.isArray(val)) {
      return {
        sql: `${col} BETWEEN $${paramIndex}${column.category === "integer" && !/^[+-]?\d+$/.test(val[0]) ? "::numeric" : ""} AND $${paramIndex + 1}${column.category === "integer" && !/^[+-]?\d+$/.test(val[1]) ? "::numeric" : ""}`,
        params: [val[0], val[1]],
      };
    }
    const isName =
      column.nativeType.toLowerCase().split("(")[0].trim() === "name";
    const citextSchema = column.postgresCitextSchema;
    if (
      column.category === "text" &&
      (isName || citextSchema !== undefined) &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      const entries = operator === "in" ? splitSqlFilterList(val) : [val];
      if (isName) {
        // Skip values PostgreSQL cannot convert to LATIN1 at bind time.
        // Leave the identifier length limit to the server.
        const matchingEntries = entries.filter(
          (entry) =>
            column.characterSet !== "LATIN1" ||
            !/[\u0100-\u{10ffff}]/u.test(entry),
        );
        if (matchingEntries.length === 0) {
          return {
            sql: operator === "neq" ? `${col} IS NOT NULL` : "1 = 0",
            params: [],
          };
        }

        // Check the text's length in the database encoding before casting it
        // to name, which silently truncates. Keep the indexed column bare.
        const names = matchingEntries.map((_, index) => {
          const text = `$${paramIndex + index}::pg_catalog.text`;
          return `(CASE WHEN pg_catalog.octet_length(${text}) <= pg_catalog.current_setting('max_identifier_length')::integer THEN ${text}::pg_catalog.name END)`;
        });
        return {
          sql:
            operator === "neq"
              ? `(${col} IS NOT NULL AND (${col} <> ${names[0]}) IS NOT FALSE)`
              : operator === "eq"
                ? `${col} = ${names[0]}`
                : `${col} IN (${names.join(", ")})`,
          params: matchingEntries,
        };
      }
      const values = entries;
      // citext's own = ignores case even when its schema is off search_path.
      const operatorSchema =
        citextSchema === undefined
          ? undefined
          : this.quoteIdentifier(citextSchema);
      const eq = operatorSchema ? `OPERATOR(${operatorSchema}.=)` : "=";
      if (operator === "neq") {
        return {
          sql: `${col} ${operatorSchema ? `OPERATOR(${operatorSchema}.<>)` : "<>"} $${paramIndex}`,
          params: values,
        };
      }
      const placeholders = values.map((_, index) => `$${paramIndex + index}`);
      return {
        sql:
          placeholders.length === 1
            ? `${col} ${eq} ${placeholders[0]}`
            : operatorSchema
              ? `(${placeholders.map((placeholder) => `${col} ${eq} ${placeholder}`).join(" OR ")})`
              : `${col} IN (${placeholders.join(", ")})`,
        params: values,
      };
    }
    if (operator === "in" && typeof val === "string") {
      const parts = splitSqlFilterList(val);
      const placeholders = parts
        .map(
          (part, i) =>
            `$${paramIndex + i}${column.category === "integer" && !/^[+-]?\d+$/.test(part) ? "::numeric" : ""}`,
        )
        .join(", ");
      return { sql: `${col} IN (${placeholders})`, params: parts };
    }
    if (
      (column.category === "text" ||
        column.category === "uuid" ||
        column.category === "enum") &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      // The parameter takes the column's type, as in the IN list above.
      return {
        sql: `${col} ${operator === "neq" ? "<>" : "="} $${paramIndex}`,
        params: [val],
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
    return {
      sql: `CAST(${col} AS TEXT) ILIKE $${paramIndex} ESCAPE '!'`,
      params: [literalContainsPattern(v)],
    };
  }
}
