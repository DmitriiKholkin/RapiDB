import type { ConnectionType } from "../../shared/connectionTypes";
import {
  clients,
  isDynamoDBError,
  isInstance,
} from "../dbDrivers/clientModules";
import {
  findServerReportedQueryError,
  isMssqlTriggerEndedTransaction,
  isQueryNotSent,
  mongoErrorCode,
} from "../dbDrivers/queryErrorOutcome";
import {
  isRequestRefusal,
  requestRefusalMessage,
} from "../dbDrivers/requestRefusal";
import { DriverTimeoutError } from "../dbDrivers/timeout";
import type { QueryWriteItemError } from "../dbDrivers/types";
import {
  DisconnectInProgressError,
  type NetworkFailureKind,
  networkFailureKind,
} from "../utils/connectionLoss";
import { truncateText } from "./mcpResultShaping";

export const MCP_ERROR_TEXT_CHARS = 2000;

export const WRITE_CONFIRMATION_BUSY = "WRITE_CONFIRMATION_BUSY";

export class McpToolError extends Error {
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
  "The request could not be completed because of a connection, driver or internal error. The details are in the RapiDB log (Output › RapiDB in VS Code) on the machine that runs RapiDB.";

export interface McpDatabaseError {
  message: string;
  code: string;
}

const sqlStateClasses = (list: string) => new Set(list.split(" "));
const POSTGRES_REQUEST_CLASSES = sqlStateClasses(
  "0A 20 21 22 23 24 25 26 2B 2D 2F 34 38 39 3B 3F 40 42 44 54 55 P0",
);
const POSTGRES_SESSION_SEVERITIES = new Set(["FATAL", "PANIC"]);

const MYSQL_REQUEST_CLASSES = sqlStateClasses(
  "0A 21 22 23 25 3D 40 42 44 45 HY",
);
const MYSQL_SESSION_ERRNOS = new Set([
  1040, 1042, 1043, 1045, 1105, 1129, 1130, 1203, 1218, 1226, 1429, 1430, 1431,
  1432, 1433, 1477, 1698, 1820, 1862, 3032, 3118, 3159, 3169, 4031,
]);

const MSSQL_REQUEST_SEVERITIES = { min: 11, max: 16 };
const MSSQL_SESSION_NUMBERS = new Set([
  233, 4060, 4064, 10053, 10054, 10060, 10061, 10928, 10929, 15404,
]);
const MSSQL_SESSION_NUMBER_RANGES: ReadonlyArray<readonly [number, number]> = [
  [7200, 7499],
  [8500, 8599],
  [17000, 17999],
  [18000, 18999],
  [40000, 49999],
];

const ORACLE_REQUEST_NUMBER_RANGES: ReadonlyArray<readonly [number, number]> = [
  [900, 999],
  [1400, 1499],
  [1700, 1899],
  [2200, 2299],
  [2400, 2499],
  [6500, 6599],
  [20000, 20999],
];
const ORACLE_REQUEST_NUMBERS = new Set([
  1, 54, 60, 1031, 1039, 1555, 2091, 3050, 4043, 4063, 4091, 8002, 8004, 12899,
]);

const MONGO_REQUEST_CODES = new Set([
  2, 9, 13, 14, 15, 16, 20, 26, 27, 28, 40, 43, 48, 59, 66, 67, 68, 72, 73, 85,
  86, 96, 115, 121, 139, 146, 166, 167, 168, 197, 241, 263, 291, 292, 10334,
  11000,
]);
const MONGO_UNNAMED_CODE = /^Location\d+$/;

const REDIS_REQUEST_REPLY =
  /^(?:ERR|WRONGTYPE|NOPERM|NOSCRIPT|CROSSSLOT|EXECABORT|NOGROUP|BUSYGROUP|BUSYKEY|BUSY|TRYAGAIN|READONLY|OOM)\b/;

const ELASTICSEARCH_REQUEST_STATUSES = new Set([400, 403, 404, 405, 409, 422]);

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
  if (isInstance(error, clients.mongo?.MongoServerError)) {
    const code = mongoErrorCode(error);
    return code === undefined ? undefined : String(code);
  }
  if (isInstance(error, clients.elastic?.errors.ResponseError)) {
    return `HTTP ${error.statusCode}`;
  }
  if (isDynamoDBError(error)) return error.name;
  if (isInstance(error, clients.redisClient?.ErrorReply)) {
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

const SOCKET_CODE = /^(?:connect|getaddrinfo) ([A-Z_]+)\b/m;

const CONNECT_FAILURE_TEXTS: Record<NetworkFailureKind, string> = {
  timedOut: "The connection attempt timed out",
  refused: "The endpoint refused the connection",
  dns: "DNS could not resolve the hostname",
  unreachable: "The endpoint is unreachable",
  closed: "The endpoint closed the connection during setup",
};

export function describeConnectionFailure(
  type: ConnectionType,
  error: unknown,
): string | undefined {
  if (error instanceof DisconnectInProgressError)
    return "RapiDB is still closing its previous session. Retry in a few seconds.";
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
    if (
      (type === "pg" &&
        current.message ===
          "Connection terminated due to connection timeout") ||
      isInstance(current, clients.mongo?.MongoNetworkTimeoutError) ||
      (clients.redisClient &&
        current instanceof clients.redisClient.ConnectionTimeoutError) ||
      isInstance(current, clients.elastic?.errors.TimeoutError) ||
      (type === "dynamodb" && current.name === "TimeoutError")
    ) {
      return `${CONNECTION_TIMED_OUT}${guidance}`;
    }

    const code = errorCode(current);
    const networkCode =
      (type === "oracle" && code === "NJS-503") ||
      (code === undefined &&
        isInstance(current, clients.elastic?.errors.ConnectionError))
        ? (SOCKET_CODE.exec(current.message)?.[1] ?? code)
        : code;
    const networkFailure =
      networkCode === "ETIMEOUT" ? "timedOut" : networkFailureKind(networkCode);
    if (networkFailure) {
      return `${CONNECT_FAILURE_TEXTS[networkFailure]} (${networkCode}).${guidance}`;
    }
    switch (networkCode) {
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

    if (
      type === "mongodb" &&
      isInstance(current, clients.mongo?.MongoParseError)
    ) {
      return "The MongoDB connection URI or options are invalid. Check the connection settings in RapiDB.";
    }
    if (
      type === "elasticsearch" &&
      (isInstance(current, clients.elastic?.errors.ProductNotSupportedError) ||
        current.message ===
          "Elasticsearch ping failed: the endpoint did not respond as an Elasticsearch cluster.")
    ) {
      return CHECK_ELASTICSEARCH_ENDPOINT;
    }
    if (type === "sqlite" && current.name === "SQLiteRuntimeLoadError") {
      return "The SQLite runtime could not be loaded. Open this connection in RapiDB to check the runtime installation.";
    }

    if (isInstance(current, clients.mongo?.MongoServerSelectionError)) {
      fallback ??= `MongoDB could not find a reachable server matching the connection settings. ${NETWORK_GUIDANCE}`;
    } else if (
      isInstance(current, clients.elastic?.errors.ConnectionError) ||
      isInstance(current, clients.elastic?.errors.NoLivingConnectionsError) ||
      (type === "mssql" && code === "ESOCKET")
    ) {
      fallback ??= CHECK_NETWORK;
    }
  }
  return fallback ?? (type === "sqlite" ? CHECK_SQLITE_FILE : undefined);
}

function describesRequest(error: object): boolean {
  const candidate = error as Record<string, unknown>;
  if (isQueryNotSent(error) && isRequestRefusal(error)) return true;
  if (isInstance(error, clients.pg?.DatabaseError)) {
    const code = typeof error.code === "string" ? error.code.toUpperCase() : "";
    return (
      POSTGRES_REQUEST_CLASSES.has(code.slice(0, 2)) &&
      !POSTGRES_SESSION_SEVERITIES.has(String(error.severity).toUpperCase())
    );
  }
  if (isInstance(error, clients.mongo?.MongoServerError)) {
    const code = mongoErrorCode(error);
    return (
      code !== undefined &&
      (MONGO_REQUEST_CODES.has(code) ||
        (typeof error.codeName === "string" &&
          MONGO_UNNAMED_CODE.test(error.codeName)))
    );
  }
  if (isInstance(error, clients.redisClient?.ErrorReply)) {
    return REDIS_REQUEST_REPLY.test(error.message);
  }
  if (isInstance(error, clients.elastic?.errors.ResponseError)) {
    const document = (error.body as { error?: { type?: unknown } } | undefined)
      ?.error;
    return (
      ELASTICSEARCH_REQUEST_STATUSES.has(error.statusCode ?? 0) &&
      typeof document?.type === "string"
    );
  }
  if (isDynamoDBError(error)) {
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
  return (
    candidate.name === "SqliteError" || candidate.sqliteEngineReported === true
  );
}

function sqliteEngineError(error: unknown): object | undefined {
  return error instanceof Error &&
    (error as { sqliteEngineReported?: unknown }).sqliteEngineReported === true
    ? error
    : undefined;
}

export function describeDatabaseReportedError(
  error: unknown,
  outcomeReported = false,
): McpDatabaseError | undefined {
  const reported =
    findServerReportedQueryError(error) ??
    sqliteEngineError(error) ??
    (outcomeReported && isMssqlTriggerEndedTransaction(error)
      ? (error as object)
      : undefined);
  if (!reported || !describesRequest(reported)) return undefined;
  const message = (reported as { message?: unknown }).message;
  if (typeof message !== "string" || message.trim() === "") return undefined;
  return {
    message: isInstance(reported, clients.mongo?.MongoServerError)
      ? withoutMongoCommandEcho(message)
      : isRequestRefusal(reported)
        ? requestRefusalMessage(reported)
        : message,
    code: errorCode(reported) ?? "no code",
  };
}

export function withoutMongoCommandEcho(message: string): string {
  return message.replace(
    /\b(to execute command)\s*\{\s*([A-Za-z$_][\w$]*)\s*:[\s\S]*$/,
    "$1 $2",
  );
}

export function describeHiddenDatabaseError(
  error: unknown,
): { code: string } | undefined {
  const reported =
    findServerReportedQueryError(error) ?? sqliteEngineError(error);
  if (!reported || describesRequest(reported)) return undefined;
  return { code: errorCode(reported) ?? "no code" };
}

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

export function isDatabaseTimeLimit(error: unknown): boolean {
  for (
    let current = error, depth = 0;
    current instanceof Error && depth < 8;
    current = current.cause, depth += 1
  ) {
    if (
      isInstance(current, clients.mongo?.MongoOperationTimeoutError) ||
      (isInstance(current, clients.mongo?.MongoServerError) &&
        mongoErrorCode(current) === 50)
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
