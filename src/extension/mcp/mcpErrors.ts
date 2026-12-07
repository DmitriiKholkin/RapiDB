import { DynamoDBServiceException } from "@aws-sdk/client-dynamodb";
import { errors } from "@elastic/elasticsearch";
import {
  MongoNetworkTimeoutError,
  MongoOperationTimeoutError,
  MongoParseError,
  MongoServerError,
  MongoServerSelectionError,
} from "mongodb";
import { DatabaseError } from "pg";
import { ConnectionTimeoutError, ErrorReply } from "redis";
import type { ConnectionType } from "../../shared/connectionTypes";
import {
  findServerReportedQueryError,
  isQueryNotSent,
  mongoErrorCode,
} from "../dbDrivers/queryErrorOutcome";
import {
  isRequestRefusal,
  requestRefusalMessage,
} from "../dbDrivers/requestRefusal";
import { DriverTimeoutError } from "../dbDrivers/timeout";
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

const NETWORK_GUIDANCE = "Check network access and whether a VPN is required.";
const CONNECTION_TIMED_OUT = "The connection attempt timed out.";
const AUTHENTICATION_REJECTED =
  "The server rejected authentication. Check the connection credentials.";
const DATABASE_MISSING =
  "The configured database does not exist. Check its name in RapiDB.";
const ACCESS_DENIED =
  "The server denied access to the configured database. Check the account's permissions.";
const SERVER_BUSY =
  "The server is not accepting new connections. Check its availability and connection limits.";
const VERIFY_TLS =
  "TLS certificate verification failed. Check the CA certificates and server name in RapiDB.";
const CHECK_NETWORK = `The driver could not establish a network connection. ${NETWORK_GUIDANCE}`;
const ORACLE_SERVICE_UNKNOWN =
  "The Oracle listener does not recognize the service name or SID. Check the Oracle connection settings.";
const AWS_CREDENTIALS_REJECTED =
  "AWS rejected the credentials. Check the AWS access keys, session token or profile.";
const AWS_ACCESS_DENIED =
  "AWS denied access. Check the IAM permissions for the connection.";
const CHECK_SQLITE_FILE =
  "Check that the configured SQLite database file exists and that RapiDB can read it.";
const CHECK_ELASTICSEARCH_ENDPOINT =
  "The endpoint did not respond as an Elasticsearch cluster. Check the URL in RapiDB.";

const CONNECTION_ERRORS: Record<ConnectionType, Record<string, string>> = {
  pg: {
    "28000":
      "The server rejected authorization. Check the credentials and PostgreSQL host-based authentication rules.",
    "28P01": AUTHENTICATION_REJECTED,
    "3D000": DATABASE_MISSING,
    "42501": ACCESS_DENIED,
    "53300": SERVER_BUSY,
    "57P03": SERVER_BUSY,
  },
  mysql: {
    ER_ACCESS_DENIED_ERROR: AUTHENTICATION_REJECTED,
    ER_DBACCESS_DENIED_ERROR: ACCESS_DENIED,
    ER_BAD_DB_ERROR: DATABASE_MISSING,
    ER_CON_COUNT_ERROR: SERVER_BUSY,
    ER_SECURE_TRANSPORT_REQUIRED:
      "The server requires a secure connection. Check the TLS settings in RapiDB.",
  },
  mssql: {
    ELOGIN:
      "The server rejected the login. Check the credentials and access to the configured database.",
    EINSTLOOKUP: `SQL Server instance lookup failed. Check the instance name. ${NETWORK_GUIDANCE}`,
  },
  oracle: {
    "ORA-01017": AUTHENTICATION_REJECTED,
    "ORA-28000": "The Oracle account is locked.",
    "ORA-28001": "The Oracle account password has expired.",
    "ORA-12170": `${CONNECTION_TIMED_OUT} ${NETWORK_GUIDANCE}`,
    "ORA-12514": ORACLE_SERVICE_UNKNOWN,
    "ORA-12505": ORACLE_SERVICE_UNKNOWN,
    "NJS-503": CHECK_NETWORK,
    "NJS-504":
      "The Oracle connection through the proxy failed. Check the proxy settings and network access.",
    "NJS-505":
      "Oracle could not start a TLS connection. Check the TLS settings and wallet credentials.",
    "NJS-506": "The Oracle TLS handshake failed. Check the TLS settings.",
    "NJS-507": VERIFY_TLS,
    "NJS-508": VERIFY_TLS,
    "NJS-518": ORACLE_SERVICE_UNKNOWN,
    "NJS-519": ORACLE_SERVICE_UNKNOWN,
    "NJS-510": `${CONNECTION_TIMED_OUT} ${NETWORK_GUIDANCE}`,
    "ORA-12541": `No Oracle listener answered. Check the host and port in RapiDB. ${NETWORK_GUIDANCE}`,
    "NJS-511": `No Oracle listener answered. Check the host and port in RapiDB. ${NETWORK_GUIDANCE}`,
  },
  mongodb: {
    "13": ACCESS_DENIED,
    "18": "The server rejected authentication. Check the credentials and authentication database (authSource).",
  },
  redis: {
    NOAUTH: AUTHENTICATION_REJECTED,
    WRONGPASS: AUTHENTICATION_REJECTED,
    NOPERM: "Redis denied access. Check the user's Redis ACL permissions.",
    LOADING: "Redis is still loading its data. Retry when it is ready.",
  },
  elasticsearch: {
    "HTTP 401":
      "The endpoint rejected authentication (HTTP 401). Check the credentials or API key.",
    "HTTP 403":
      "The endpoint denied access (HTTP 403). Check the account or API key permissions.",
    "HTTP 429":
      "The endpoint is rate limiting connections (HTTP 429). Retry later.",
    "HTTP 502":
      "The Elasticsearch gateway could not reach the service (HTTP 502). Check the endpoint or proxy.",
    "HTTP 503":
      "Elasticsearch is unavailable (HTTP 503). Check the service and retry.",
    "HTTP 504":
      "The Elasticsearch gateway timed out (HTTP 504). Check the endpoint or proxy.",
  },
  dynamodb: {
    CredentialsProviderError:
      "AWS credentials could not be loaded. Check the credential source or AWS profile.",
    ExpiredToken: AWS_CREDENTIALS_REJECTED,
    ExpiredTokenException: AWS_CREDENTIALS_REJECTED,
    InvalidClientTokenId: AWS_CREDENTIALS_REJECTED,
    InvalidSignatureException: AWS_CREDENTIALS_REJECTED,
    UnrecognizedClientException: AWS_CREDENTIALS_REJECTED,
    SignatureDoesNotMatch: AWS_CREDENTIALS_REJECTED,
    AccessDenied: AWS_ACCESS_DENIED,
    AccessDeniedException: AWS_ACCESS_DENIED,
  },
  sqlite: {
    SQLITE_CANTOPEN: CHECK_SQLITE_FILE,
    SQLITE_NOTADB: "The configured file is not a valid SQLite database.",
    SQLITE_CORRUPT: "SQLite reported that the database file is corrupt.",
    SQLITE_BUSY:
      "The SQLite database is busy. Retry when the other operation finishes.",
    SQLITE_LOCKED:
      "The SQLite database is locked. Retry when the other operation finishes.",
  },
};

// Elasticsearch's HTTP transport and Oracle Net can discard the original
// socket error. Only use its code if it matches the fixed cases below.
const SOCKET_CODE = /^(?:connect|getaddrinfo) ([A-Z_]+)\b/m;

/** Classify an open failure without returning the driver's diagnostic text. */
export function describeConnectionFailure(
  type: ConnectionType,
  error: unknown,
): string | undefined {
  const guidance = type === "sqlite" ? "" : ` ${NETWORK_GUIDANCE}`;
  let fallback: string | undefined;
  for (
    let current = error, depth = 0;
    current instanceof Error && depth < 8;
    current =
      current.cause ??
      (type === "mssql" ? Reflect.get(current, "originalError") : undefined),
      depth += 1
  ) {
    if (
      current instanceof DriverTimeoutError &&
      current.timeoutKind === "connection"
    ) {
      const seconds = Math.max(1, Math.round(current.timeoutMs / 1000));
      return `The connection attempt timed out after ${seconds} ${seconds === 1 ? "second" : "seconds"}.${guidance}`;
    }
    // pg-pool wraps its connection timeout without assigning an error code.
    if (
      (type === "pg" &&
        current.message ===
          "Connection terminated due to connection timeout") ||
      current instanceof MongoNetworkTimeoutError ||
      current instanceof ConnectionTimeoutError ||
      current instanceof errors.TimeoutError ||
      (type === "dynamodb" && current.name === "TimeoutError")
    ) {
      return `${CONNECTION_TIMED_OUT}${guidance}`;
    }

    const code = errorCode(current);
    const networkCode =
      (type === "oracle" && code === "NJS-503") ||
      (code === undefined && current instanceof errors.ConnectionError)
        ? (SOCKET_CODE.exec(current.message)?.[1] ?? code)
        : code;
    switch (networkCode) {
      case "ETIMEDOUT":
      case "ETIMEOUT":
      case "UND_ERR_CONNECT_TIMEOUT":
        return `The connection attempt timed out (${networkCode}).${guidance}`;
      case "ECONNREFUSED":
        return `The endpoint refused the connection (${networkCode}).${guidance}`;
      case "ENOTFOUND":
      case "EAI_AGAIN":
        return `DNS could not resolve the hostname (${networkCode}).${guidance}`;
      case "EHOSTUNREACH":
      case "ENETUNREACH":
        return `The endpoint is unreachable (${networkCode}).${guidance}`;
      case "ECONNRESET":
        return `The endpoint closed the connection during setup (${networkCode}).${guidance}`;
      case "CERT_HAS_EXPIRED":
        return "The TLS certificate has expired. Check the server certificate.";
      case "DEPTH_ZERO_SELF_SIGNED_CERT":
      case "SELF_SIGNED_CERT_IN_CHAIN":
      case "UNABLE_TO_VERIFY_LEAF_SIGNATURE":
      case "UNABLE_TO_GET_ISSUER_CERT_LOCALLY":
      case "ERR_TLS_CERT_ALTNAME_INVALID":
        return VERIFY_TLS;
    }

    const errorsByCode = CONNECTION_ERRORS[type];
    const key = type === "dynamodb" ? current.name : (code ?? current.name);
    if (Object.hasOwn(errorsByCode, key)) return errorsByCode[key];

    if (type === "mongodb" && current instanceof MongoParseError) {
      return "The MongoDB connection URI or options are invalid. Check the connection settings in RapiDB.";
    }
    if (
      type === "elasticsearch" &&
      (current instanceof errors.ProductNotSupportedError ||
        current.message ===
          "Elasticsearch ping failed: the endpoint did not respond as an Elasticsearch cluster.")
    ) {
      return CHECK_ELASTICSEARCH_ENDPOINT;
    }
    if (type === "sqlite" && current.name === "SQLiteRuntimeLoadError") {
      return "The SQLite runtime could not be loaded. Open this connection in RapiDB to check the runtime installation.";
    }

    // A wrapper can report a broad symptom; prefer a specific cause underneath.
    if (current instanceof MongoServerSelectionError) {
      fallback ??= `MongoDB could not find a reachable server matching the connection settings. ${NETWORK_GUIDANCE}`;
    } else if (
      current instanceof errors.ConnectionError ||
      current instanceof errors.NoLivingConnectionsError ||
      (type === "mssql" && code === "ESOCKET")
    ) {
      fallback ??= CHECK_NETWORK;
    }
  }
  return fallback ?? (type === "sqlite" ? CHECK_SQLITE_FILE : undefined);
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
