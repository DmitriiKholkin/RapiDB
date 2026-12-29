import type { DynamoDBServiceException } from "@aws-sdk/client-dynamodb";
import type { errors } from "@elastic/elasticsearch";
import type { MongoServerError } from "mongodb";
import type { DatabaseError } from "pg";
import { clients, isDynamoDBError, isInstance } from "./clientModules";

import { isQueryNotSent, withReportedQueryError } from "./queryOutcomeMarks";
import { isSqliteInterrupt } from "./sqliteQueryError";
import type { QueryResult } from "./types";

export function firstScriptRequestFailure(
  error: unknown,
  total: number,
  startedAt: number,
  serverReportedError: boolean,
  unit: "statements" | "requests",
): QueryResult {
  return withReportedQueryError(
    {
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: Date.now() - startedAt,
      error: error instanceof Error ? error.message : String(error),
      ...(serverReportedError ? { serverReportedError: true } : {}),
      failedStatement: { number: 1, of: total },
      writeReport: {
        status: serverReportedError ? "failed" : "unknown",
        summary: `The remaining ${unit} were not sent.`,
      },
    } satisfies QueryResult,
    error,
  );
}

function pgOutcomeKnown(error: DatabaseError): boolean {
  const code = typeof error.code === "string" ? error.code.toUpperCase() : "";
  if (!/^[0-9A-Z]{5}$/.test(code)) return false;
  // A missing or existing file, or a name too long for one, fails the statement
  // alone. The same code as PANIC can come from writing the log at COMMIT, and
  // 58000 and 58030 are failures of the server's own system.
  if (["58P01", "58P02", "58P03"].includes(code)) {
    return error.severity === "ERROR";
  }
  return !(
    code.startsWith("08") ||
    code.startsWith("57") ||
    code.startsWith("58") ||
    code === "40003" ||
    code === "25P03" ||
    code === "XX001" ||
    code === "XX002"
  );
}

interface MssqlLikeError {
  name?: unknown;
  code?: unknown;
  number?: unknown;
  class?: unknown;
}

export const MSSQL_TRIGGER_ENDED_TRANSACTION = 3609;

export function isMssqlTriggerEndedTransaction(error: unknown): boolean {
  const candidate = Object(error) as MssqlLikeError;
  return (
    candidate.name === "RequestError" &&
    candidate.code === "EREQUEST" &&
    candidate.number === MSSQL_TRIGGER_ENDED_TRANSACTION
  );
}

function mssqlOutcomeKnown(error: MssqlLikeError): boolean {
  return (
    error.name === "RequestError" &&
    error.code === "EREQUEST" &&
    typeof error.number === "number" &&
    error.number > 0 &&
    error.number !== 3980 &&
    error.number !== MSSQL_TRIGGER_ENDED_TRANSACTION &&
    !(typeof error.class === "number" && error.class >= 20)
  );
}

interface MysqlLikeError {
  code?: unknown;
  errno?: unknown;
  sqlState?: unknown;
  fatal?: unknown;
}

const MYSQL_UNKNOWN_OUTCOME_ERRNOS = new Set([
  1317, 1053, 3024, 3169, 1927, 1969,
]);

function mysqlOutcomeKnown(error: MysqlLikeError): boolean {
  return (
    error.fatal !== true &&
    typeof error.errno === "number" &&
    error.errno >= 1000 &&
    (error.errno < 2000 || error.errno >= 3000) &&
    !MYSQL_UNKNOWN_OUTCOME_ERRNOS.has(error.errno) &&
    (typeof error.sqlState === "string" ||
      (typeof error.code === "string" && error.code.startsWith("ER_")))
  );
}

const ORACLE_UNKNOWN_OUTCOME = new Set([
  1013, 1089, 3113, 3114, 3135, 28, 2396, 4068,
]);

function oracleOutcomeKnown(error: {
  errorNum?: unknown;
  code?: unknown;
}): boolean {
  return (
    typeof error.errorNum === "number" &&
    typeof error.code === "string" &&
    error.code.startsWith("ORA-") &&
    error.errorNum > 0 &&
    !(
      error.errorNum >= 12_000 &&
      error.errorNum < 13_000 &&
      error.errorNum !== 12_899
    ) &&
    !ORACLE_UNKNOWN_OUTCOME.has(error.errorNum)
  );
}

export function mongoErrorCode(error: MongoServerError): number | undefined {
  const code: unknown = error.code;
  if (isInstance(code, clients.mongo?.Int32)) return code.value;
  return typeof code === "number" ? code : undefined;
}

function mongoOutcomeKnown(error: MongoServerError): boolean {
  if (isInstance(error, clients.mongo?.MongoWriteConcernError)) return false;
  if (
    error.hasErrorLabel?.("RetryableWriteError") ||
    error.hasErrorLabel?.("TransientTransactionError") ||
    error.hasErrorLabel?.("UnknownTransactionCommitResult")
  ) {
    return false;
  }
  const code = mongoErrorCode(error) ?? -1;
  return ![11600, 11601, 11602, 50, 262, 91, 189, 10107, 13435].includes(code);
}

const ELASTICSEARCH_PARTIAL_ENDPOINT =
  /(?:^|\/)_(?:bulk|update_by_query|delete_by_query|reindex)(?:[/?]|$)/;

function elasticsearchOutcomeKnown(error: errors.ResponseError): boolean {
  const status = error.statusCode;
  const meta = error.meta?.meta as
    | {
        attempts?: unknown;
        aborted?: unknown;
        request?: { params?: { path?: unknown } };
      }
    | undefined;
  const path = meta?.request?.params?.path;
  return (
    typeof status === "number" &&
    status >= 400 &&
    status < 500 &&
    ![408, 425, 429, 499].includes(status) &&
    (meta?.attempts === undefined || meta.attempts === 0) &&
    meta?.aborted !== true &&
    typeof path === "string" &&
    !ELASTICSEARCH_PARTIAL_ENDPOINT.test(path)
  );
}

const DYNAMODB_UNKNOWN_OUTCOME = new Set([
  "ProvisionedThroughputExceededException",
  "RequestLimitExceeded",
  "ThrottlingException",
  "TransactionConflictException",
  "TransactionInProgressException",
  "ReplicatedWriteConflictException",
  "LimitExceededException",
]);
const DYNAMODB_KNOWN_CANCELLATION_REASONS = new Set([
  "None",
  "ConditionalCheckFailed",
  "ItemCollectionSizeLimitExceeded",
  "ValidationError",
]);

function dynamoOutcomeKnown(error: DynamoDBServiceException): boolean {
  const metadata = error.$metadata as
    | { httpStatusCode?: unknown; attempts?: unknown }
    | undefined;
  const status = metadata?.httpStatusCode;
  if (
    error.$fault !== "client" ||
    typeof status !== "number" ||
    status < 400 ||
    status >= 500 ||
    [408, 429].includes(status) ||
    (metadata?.attempts !== undefined && metadata.attempts !== 1) ||
    DYNAMODB_UNKNOWN_OUTCOME.has(error.name)
  ) {
    return false;
  }
  if (error.name !== "TransactionCanceledException") return true;
  const reasons = (error as { CancellationReasons?: unknown })
    .CancellationReasons;
  return (
    Array.isArray(reasons) &&
    reasons.length > 0 &&
    reasons.every(
      (reason) =>
        typeof reason?.Code === "string" &&
        DYNAMODB_KNOWN_CANCELLATION_REASONS.has(reason.Code),
    )
  );
}

export {
  isQueryNotSent,
  markQueryNoEffect,
  markQueryNotSent,
  type OpenTransactionRollback,
  OpenTransactionRolledBackError,
  openTransactionRollbackOf,
  queryNoEffectReason,
  reportedQueryErrorOf,
  withReportedQueryError,
} from "./queryOutcomeMarks";

const BATCH_ROLLED_BACK = Symbol("rapidb.queryBatchRolledBack");

export function markQueryBatchRolledBack(error: unknown): unknown {
  if (error && typeof error === "object") {
    Object.defineProperty(error, BATCH_ROLLED_BACK, { value: true });
  }
  return error;
}

export function isQueryBatchRolledBack(error: unknown): boolean {
  return (
    !!error &&
    typeof error === "object" &&
    (error as { [BATCH_ROLLED_BACK]?: unknown })[BATCH_ROLLED_BACK] === true
  );
}

function knownOutcome(error: unknown): boolean | undefined {
  if (!error || typeof error !== "object") return undefined;
  const candidate = error as Record<string, unknown>;
  if (candidate.executionState === "unknown") return false;
  if (isQueryNotSent(error)) return true;
  if (error instanceof AggregateError) return false;
  if (isInstance(error, clients.elastic?.errors.ResponseError)) {
    return elasticsearchOutcomeKnown(error);
  }
  if (isInstance(error, clients.elastic?.errors.ElasticsearchClientError))
    return false;
  if (isDynamoDBError(error)) {
    return dynamoOutcomeKnown(error);
  }
  if (isInstance(error, clients.pg?.DatabaseError))
    return pgOutcomeKnown(error);
  if (isInstance(error, clients.mongo?.MongoServerError))
    return mongoOutcomeKnown(error);
  if (isInstance(error, clients.redisClient?.ErrorReply)) return true;
  if (candidate.name === "RequestError" && "number" in candidate) {
    return mssqlOutcomeKnown(candidate);
  }
  if ("errno" in candidate && "sqlState" in candidate) {
    return mysqlOutcomeKnown(candidate);
  }
  if ("errorNum" in candidate) return oracleOutcomeKnown(candidate);
  if (
    (candidate.name === "SqliteError" ||
      (error instanceof Error && candidate.sqliteEngineReported === true)) &&
    typeof candidate.message === "string"
  ) {
    return !isSqliteInterrupt(error);
  }
  return undefined;
}

export function findServerReportedQueryError(
  error: unknown,
): object | undefined {
  const seen = new Set<unknown>();
  let current: unknown = error;
  while (current && typeof current === "object" && !seen.has(current)) {
    seen.add(current);
    const known = knownOutcome(current);
    if (known !== undefined) return known ? current : undefined;
    current = (current as { cause?: unknown }).cause;
  }
  return undefined;
}

export function isServerReportedQueryError(error: unknown): boolean {
  return findServerReportedQueryError(error) !== undefined;
}
