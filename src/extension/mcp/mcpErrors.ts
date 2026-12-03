import { DynamoDBServiceException } from "@aws-sdk/client-dynamodb";
import { errors } from "@elastic/elasticsearch";
import { MongoOperationTimeoutError, MongoServerError } from "mongodb";
import { DatabaseError } from "pg";
import { ErrorReply } from "redis";
import {
  findServerReportedQueryError,
  isQueryNotSent,
  mongoErrorCode,
} from "../dbDrivers/queryErrorOutcome";
import {
  isRequestRefusal,
  requestRefusalMessage,
} from "../dbDrivers/requestRefusal";
import type { QueryWriteItemError } from "../dbDrivers/types";
import { truncateText } from "./mcpResultShaping";

/** UTF-16 code units of error text returned to a client. */
export const MCP_ERROR_TEXT_CHARS = 2000;

export const WRITE_CONFIRMATION_BUSY = "WRITE_CONFIRMATION_BUSY";

/** An error whose message is written for the MCP client. */
export class McpToolError extends Error {
  /** What the local log says instead, when the message echoes the request. */
  readonly logMessage: string;

  constructor(
    message: string,
    logMessage = message,
    readonly hint = "",
  ) {
    super(message);
    this.name = "McpToolError";
    this.logMessage = logMessage;
  }
}

export const MCP_GENERIC_ERROR_MESSAGE =
  "The request could not be completed because of a connection, driver or internal error. The details are in the extension host log on the machine that runs RapiDB.";

export interface McpDatabaseError {
  /** The database's own message; bound it when constructing a response. */
  message: string;
  /** Its class or code: all that the local log records about it. */
  code: string;
}

// Which of the errors a database reports are about the request itself: its
// syntax, the objects and values it names, the permissions it lacks. Only
// those are shown. Errors about the session, the server or other servers
// (logins, connection limits, shutdowns, unreachable shards, cluster
// redirects, linked servers) name hosts, ports, users and nodes, and an
// engine can add new ones at any time, so the lists below say what is
// shown, by the classes each engine itself assigns, and not what is hidden.

// SQLSTATE classes of PostgreSQL. Left out, among others: 08 connection,
// 28 authorization, 3D catalog name, 53 resources, 57 operator
// intervention, 58 system, F0 configuration, HV foreign data, XX internal.
const POSTGRES_REQUEST_CLASSES = new Set([
  "0A", // feature not supported
  "20", // case not found
  "21", // cardinality violation
  "22", // data exception
  "23", // integrity constraint violation
  "24", // invalid cursor state
  "25", // invalid transaction state, e.g. a write in a read-only transaction
  "26", // invalid SQL statement name
  "2B", // dependent privilege descriptors still exist
  "2D", // invalid transaction termination
  "2F", // SQL routine exception
  "34", // invalid cursor name
  "38", // external routine exception
  "39", // external routine invocation exception
  "3B", // savepoint exception
  "3F", // invalid schema name
  "40", // transaction rollback: serialization failure, deadlock
  "42", // syntax error or access rule violation
  "44", // WITH CHECK OPTION violation
  "54", // program limit exceeded
  "55", // object not in prerequisite state
  "P0", // raised by PL/pgSQL code
]);
// The server translates this text, so the check only catches English; the
// classes above already leave out what a session ends with.
const POSTGRES_SESSION_SEVERITIES = new Set(["FATAL", "PANIC"]);

// SQLSTATE classes of MySQL and MariaDB. HY is the catch-all class most
// request errors without a standard state fall into, so errors of any class
// that describe the session or another server are listed as well.
const MYSQL_REQUEST_CLASSES = new Set([
  "0A",
  "21",
  "22",
  "23",
  "25",
  "3D", // no database selected
  "40",
  "42",
  "44",
  "45", // raised by stored code with SIGNAL
  "HY",
]);
const MYSQL_SESSION_ERRNOS = new Set([
  1040, // ER_CON_COUNT_ERROR
  1042, // ER_BAD_HOST_ERROR
  1043, // ER_HANDSHAKE_ERROR
  1045, // ER_ACCESS_DENIED_ERROR
  1105, // ER_UNKNOWN_ERROR: the catch-all that proxies fill with their own text
  1129, // ER_HOST_IS_BLOCKED
  1130, // ER_HOST_NOT_PRIVILEGED
  1203, // ER_TOO_MANY_USER_CONNECTIONS
  1218, // ER_CONNECT_TO_MASTER
  1226, // ER_USER_LIMIT_REACHED
  1429, // ER_CONNECT_TO_FOREIGN_DATA_SOURCE
  1430, // ER_QUERY_ON_FOREIGN_DATA_SOURCE
  1431, // ER_FOREIGN_DATA_SOURCE_DOESNT_EXIST
  1432, // ER_FOREIGN_DATA_STRING_INVALID_CANT_CREATE
  1433, // ER_FOREIGN_DATA_STRING_INVALID
  1477, // ER_FOREIGN_SERVER_DOESNT_EXIST
  1698, // ER_ACCESS_DENIED_NO_PASSWORD_ERROR
  1820, // ER_MUST_CHANGE_PASSWORD
  1862, // ER_MUST_CHANGE_PASSWORD_LOGIN
  3032, // ER_SERVER_OFFLINE_MODE
  3118, // ER_ACCOUNT_HAS_BEEN_LOCKED
  3159, // ER_SECURE_TRANSPORT_REQUIRED
  3169, // ER_SESSION_WAS_KILLED
  4031, // ER_CLIENT_INTERACTION_TIMEOUT
]);

// SQL Server: severities 11 to 16 are errors the user can correct. Among
// them, these numbers are about logins, the server or other servers.
const MSSQL_REQUEST_SEVERITIES = { min: 11, max: 16 };
const MSSQL_SESSION_NUMBERS = new Set([
  233, // no process on the other end of the pipe
  4060, // cannot open database requested by the login
  4064, // cannot open user default database
  10053,
  10054,
  10060,
  10061, // transport-level errors
  10928,
  10929, // resource limits of the service
  15404, // could not obtain information about a Windows account
]);
const MSSQL_SESSION_NUMBER_RANGES: ReadonlyArray<readonly [number, number]> = [
  [7200, 7499], // remote and linked servers, OLE DB providers
  [8500, 8599], // distributed transactions: MSDTC messages name a server
  [17000, 17999], // server start-up and connection handling
  [18000, 18999], // logins
  [40000, 49999], // Azure SQL Database: gateway, firewall, service state
];

// Oracle error numbers, by the ranges request errors are found in.
const ORACLE_REQUEST_NUMBER_RANGES: ReadonlyArray<readonly [number, number]> = [
  [900, 999], // SQL parsing and name resolution
  [1400, 1499], // values and subqueries
  [1700, 1899], // conversions, expressions, date formats
  [2200, 2299], // constraints (CHECK, foreign keys) and sequences
  [2400, 2499], // DDL on constraints and keys (ORA-02449 and the like)
  [6500, 6599], // PL/SQL
  [20000, 20999], // raised by application code
];
const ORACLE_REQUEST_NUMBERS = new Set([
  1, // unique constraint violated
  54, // resource busy and acquire with NOWAIT specified
  60, // deadlock detected
  1031, // insufficient privileges
  1039, // insufficient privileges on underlying objects of the view
  1555, // snapshot too old
  2091, // transaction rolled back: a deferred constraint failed at COMMIT
  3050, // invalid identifier: a reserved word
  4043, // object does not exist
  4063, // object has errors
  4091, // table is mutating, trigger may not see it
  8002, // sequence CURRVAL is not yet defined in this session
  8004, // sequence exceeds MAXVALUE or MINVALUE
  12899, // value too large for column
]);

// MongoDB: the named codes a request can be answered with, and the codes
// without a name ("Location12345"), which the server uses for assertions
// of the query and aggregation code. Everything about hosts, shards,
// replica set state, authentication and Atlas has a name and is not here.
const MONGO_REQUEST_CODES = new Set([
  2, // BadValue
  9, // FailedToParse
  13, // Unauthorized
  14, // TypeMismatch
  15, // Overflow
  16, // InvalidLength
  20, // IllegalOperation
  26, // NamespaceNotFound
  27, // IndexNotFound
  28, // PathNotViable
  40, // ConflictingUpdateOperators
  43, // CursorNotFound
  48, // NamespaceExists
  59, // CommandNotFound
  66, // ImmutableField
  67, // CannotCreateIndex
  68, // IndexAlreadyExists
  72, // InvalidOptions
  73, // InvalidNamespace
  85, // IndexOptionsConflict
  86, // IndexKeySpecsConflict
  96, // OperationFailed
  115, // CommandNotSupported
  121, // DocumentValidationFailure
  139, // JSInterpreterFailure
  146, // ExceededMemoryLimit
  166, // CommandNotSupportedOnView
  167, // OptionNotSupportedOnView
  168, // InvalidPipelineOperator
  197, // InvalidIndexSpecificationOption
  241, // ConversionFailure
  263, // OperationNotSupportedInTransaction
  291, // NoQueryExecutionPlans
  292, // QueryExceededMemoryLimitNoDiskUseAllowed
  10334, // BSONObjectTooLarge
  11000, // DuplicateKey
]);
const MONGO_UNNAMED_CODE = /^Location\d+$/;

// Left out, among others: MOVED, ASK, CLUSTERDOWN, NOAUTH, WRONGPASS,
// LOADING, MASTERDOWN, NOREPLICAS, MISCONF.
const REDIS_REQUEST_REPLY =
  /^(?:ERR|WRONGTYPE|NOPERM|NOSCRIPT|CROSSSLOT|EXECABORT|NOGROUP|BUSYGROUP|BUSYKEY|BUSY|TRYAGAIN|READONLY|OOM)\b/;

// 401 and 407 are about who is asking; 408, 429 and 5xx about the cluster.
const ELASTICSEARCH_REQUEST_STATUSES = new Set([400, 403, 404, 405, 409, 422]);

// AccessDenied and the credential errors carry the caller's ARN.
const DYNAMODB_REQUEST_ERRORS = new Set([
  "ValidationException",
  "ResourceNotFoundException",
  "ResourceInUseException",
  "ConditionalCheckFailedException",
  "TransactionCanceledException",
  "IdempotentParameterMismatchException",
  "ItemCollectionSizeLimitExceededException",
  "DuplicateItemException",
  "SerializationException",
]);

function inRanges(
  value: number,
  ranges: ReadonlyArray<readonly [number, number]>,
): boolean {
  return ranges.some(([min, max]) => value >= min && value <= max);
}

function errorCode(error: object): string | undefined {
  const candidate = error as Record<string, unknown>;
  if (error instanceof MongoServerError) {
    const code = mongoErrorCode(error);
    return code === undefined ? undefined : String(code);
  }
  if (error instanceof errors.ResponseError) {
    return `HTTP ${error.statusCode}`;
  }
  if (error instanceof DynamoDBServiceException) return error.name;
  if (error instanceof ErrorReply) {
    return /^[A-Z]+/.exec(error.message)?.[0] ?? "ERR";
  }
  if (
    candidate.name === "RequestError" &&
    typeof candidate.number === "number"
  ) {
    return String(candidate.number);
  }
  for (const key of ["code", "errorNum", "number", "errno"]) {
    const value = candidate[key];
    if (typeof value === "string" && /^[\w.-]{1,40}$/.test(value)) return value;
    if (typeof value === "number") return String(value);
  }
  return undefined;
}

function describesRequest(error: object): boolean {
  const candidate = error as Record<string, unknown>;
  // RapiDB's own answer about a request it did not send. A connection that
  // could not be opened, or was lost before the request went out, leaves it
  // unsent as well, but its text is the driver's (hosts, ports, logins): an
  // unsent error is judged by its own class like any other.
  if (isQueryNotSent(error) && isRequestRefusal(error)) return true;
  if (error instanceof DatabaseError) {
    const code = typeof error.code === "string" ? error.code.toUpperCase() : "";
    return (
      POSTGRES_REQUEST_CLASSES.has(code.slice(0, 2)) &&
      !POSTGRES_SESSION_SEVERITIES.has(String(error.severity).toUpperCase())
    );
  }
  if (error instanceof MongoServerError) {
    const code = mongoErrorCode(error);
    return (
      code !== undefined &&
      (MONGO_REQUEST_CODES.has(code) ||
        (typeof error.codeName === "string" &&
          MONGO_UNNAMED_CODE.test(error.codeName)))
    );
  }
  if (error instanceof ErrorReply) {
    return REDIS_REQUEST_REPLY.test(error.message);
  }
  if (error instanceof errors.ResponseError) {
    // The same statuses come from proxies and gateways in front of the
    // cluster, with pages of their own: only an error document counts.
    const document = (error.body as { error?: { type?: unknown } } | undefined)
      ?.error;
    return (
      ELASTICSEARCH_REQUEST_STATUSES.has(error.statusCode ?? 0) &&
      typeof document?.type === "string"
    );
  }
  if (error instanceof DynamoDBServiceException) {
    return DYNAMODB_REQUEST_ERRORS.has(error.name);
  }
  if (candidate.name === "RequestError" && "number" in candidate) {
    const { number, class: severity } = candidate;
    return (
      typeof number === "number" &&
      typeof severity === "number" &&
      severity >= MSSQL_REQUEST_SEVERITIES.min &&
      severity <= MSSQL_REQUEST_SEVERITIES.max &&
      !MSSQL_SESSION_NUMBERS.has(number) &&
      !inRanges(number, MSSQL_SESSION_NUMBER_RANGES)
    );
  }
  if ("errno" in candidate && "sqlState" in candidate) {
    return (
      typeof candidate.errno === "number" &&
      typeof candidate.sqlState === "string" &&
      MYSQL_REQUEST_CLASSES.has(candidate.sqlState.slice(0, 2).toUpperCase()) &&
      !MYSQL_SESSION_ERRNOS.has(candidate.errno)
    );
  }
  if ("errorNum" in candidate) {
    return (
      typeof candidate.errorNum === "number" &&
      (ORACLE_REQUEST_NUMBERS.has(candidate.errorNum) ||
        inRanges(candidate.errorNum, ORACLE_REQUEST_NUMBER_RANGES))
    );
  }
  // What is left is SQLite, whose errors are about the statement.
  return (
    candidate.name === "SqliteError" || candidate.sqliteEngineReported === true
  );
}

// The SQLite process says so itself when the engine raised an error that
// reached this side wrapped, with its own name and cause left behind.
function sqliteEngineError(error: unknown): object | undefined {
  return error instanceof Error &&
    (error as { sqliteEngineReported?: unknown }).sqliteEngineReported === true
    ? error
    : undefined;
}

/**
 * The text of an error that may be shown to an MCP client: only one the
 * database itself reported for the request on a live session. Everything
 * else (transport, connect, timeout, driver, internal) answers `undefined`
 * and is described to the client generically.
 *
 * The text is returned as the database wrote it. Replacing connection
 * secrets in it would tell a client which of its guesses was one.
 */
export function describeDatabaseReportedError(
  error: unknown,
): McpDatabaseError | undefined {
  const reported =
    findServerReportedQueryError(error) ?? sqliteEngineError(error);
  if (!reported || !describesRequest(reported)) return undefined;
  const message = (reported as { message?: unknown }).message;
  if (typeof message !== "string" || message.trim() === "") return undefined;
  return {
    message:
      reported instanceof MongoServerError
        ? withoutMongoCommandEcho(message)
        : isRequestRefusal(reported)
          ? requestRefusalMessage(reported)
          : message,
    code: errorCode(reported) ?? "no code",
  };
}

/**
 * MongoDB echoes the whole command it refused, with the driver's session id
 * and time budget ("… to execute command { insert: …, lsid: …, $db: … }"):
 * only the command name says anything about the request.
 */
export function withoutMongoCommandEcho(message: string): string {
  return message.replace(
    /\b(to execute command)\s*\{\s*([A-Za-z$_][\w$]*)\s*:[\s\S]*$/,
    "$1 $2",
  );
}

/**
 * The code of an error the database reported for the request whose text
 * describeDatabaseReportedError does not show: the outcome is known, its
 * text may describe the server rather than the statement.
 */
export function describeHiddenDatabaseError(
  error: unknown,
): { code: string } | undefined {
  const reported =
    findServerReportedQueryError(error) ?? sqliteEngineError(error);
  if (!reported || describesRequest(reported)) return undefined;
  return { code: errorCode(reported) ?? "no code" };
}

/**
 * One failed item of a write as an MCP client may see it: its position and
 * code always, the engine's message only where the code is one of the
 * request errors shown above (on Elasticsearch, with an error type).
 */
export function describeWriteItemError(
  item: QueryWriteItemError,
): Record<string, unknown> {
  const shown =
    typeof item.message === "string" &&
    item.message.trim() !== "" &&
    item.code !== undefined &&
    (item.engine === "mongodb"
      ? MONGO_REQUEST_CODES.has(item.code) ||
        (item.codeName !== undefined && MONGO_UNNAMED_CODE.test(item.codeName))
      : ELASTICSEARCH_REQUEST_STATUSES.has(item.code) &&
        item.codeName !== undefined);
  return {
    ...(item.statement !== undefined ? { statement: item.statement } : {}),
    ...(item.index !== undefined ? { index: item.index } : {}),
    ...(item.code !== undefined ? { code: item.code } : {}),
    ...(item.codeName !== undefined ? { codeName: item.codeName } : {}),
    ...(shown && item.message !== undefined
      ? { message: boundErrorText(item.message) }
      : {}),
  };
}

/**
 * Whether a MongoDB operation ran into a time limit of its own: the
 * maxTimeMS of the request, which the server reports as MaxTimeMSExpired and
 * which the driver, when the call has a deadline, enforces itself. The
 * outcome is open, so no text of the error is shown, but the client can be
 * told what happened.
 */
export function isDatabaseTimeLimit(error: unknown): boolean {
  for (
    let current = error, depth = 0;
    current instanceof Error && depth < 8;
    current = current.cause, depth += 1
  ) {
    if (
      current instanceof MongoOperationTimeoutError ||
      (current instanceof MongoServerError && mongoErrorCode(current) === 50)
    ) {
      return true;
    }
  }
  return false;
}

export function boundErrorText(
  text: string,
  maxChars = MCP_ERROR_TEXT_CHARS,
): string {
  if (text.length <= maxChars) return text;
  const marker = `…[truncated: ${text.length} UTF-16 code units in total]`;
  return maxChars >= marker.length
    ? truncateText(text, maxChars - marker.length)
    : "";
}
