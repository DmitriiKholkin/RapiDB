import { splitSQLiteScript } from "../utils/sqliteScriptSplit";
import { MutationNotExecutedError } from "./mutationExecutionState";
import {
  isQueryNotSent,
  openTransactionRollbackOf,
  queryNoEffectReason,
} from "./queryOutcomeMarks";
import { SQLiteCoreDriver } from "./sqliteCore";
import { SQLiteFileLeftError } from "./sqliteFileIdentity";
import {
  readSQLiteJournalMode,
  SQLITE_WORKER_METHODS,
  type SQLiteWorkerRequest,
  type SQLiteWorkerResponse,
  sqliteWorkerRequestExpired,
} from "./sqliteWorkerProtocol";
import { TransactionVerificationError } from "./transactionVerification";

function sqliteCause(error: unknown): (Error & { code?: string }) | undefined {
  for (
    let current = error, depth = 0;
    current instanceof Error && depth < 8;
    current = current.cause, depth += 1
  ) {
    if (current.name === "SqliteError") return current;
  }
  return undefined;
}

const READS = /^(?:SELECT|VALUES|EXPLAIN)\b/i;
const SAVES_COPY = /^VACUUM\b.*\bINTO\b/is;

/** What a request does to the open file; "copy" writes only another file. */
function fileUse({
  method,
  args,
}: SQLiteWorkerRequest): "read" | "copy" | "write" {
  if (method === "runTransaction") return "write";
  if (method !== "query") return "read";
  const statements = splitSQLiteScript(String(args[0]));
  if (statements.every((statement) => READS.test(statement))) return "read";
  return statements.every((statement) => SAVES_COPY.test(statement))
    ? "copy"
    : "write";
}

let driver: SQLiteCoreDriver | undefined;
let queue = Promise.resolve();
process.on("message", (request: SQLiteWorkerRequest) => {
  queue = queue
    .then(async () => {
      const response: SQLiteWorkerResponse = { id: request.id };
      try {
        const checkDeadline = () => {
          if (sqliteWorkerRequestExpired(request))
            throw new MutationNotExecutedError(
              "SQLite operation deadline exceeded before it started. The request was NOT_EXECUTED (not executed).",
            );
        };
        checkDeadline();
        if (request.method === "connect") {
          if (!request.config || !request.runtimeTargets)
            throw new Error("Invalid SQLite worker startup");
          driver = new SQLiteCoreDriver(
            request.config,
            undefined,
            request.runtimeTargets,
            request.managedRuntimePackage,
          );
          await driver.connect(checkDeadline);
          if (
            request.requireWal &&
            (await readSQLiteJournalMode(driver)) !== "wal"
          )
            throw new Error(
              "[RapiDB] The SQLite database is no longer in WAL mode.",
            );
        } else if (request.method === "disconnect") {
          await driver?.disconnect();
        } else {
          if (!driver || !SQLITE_WORKER_METHODS.includes(request.method))
            throw new Error("Invalid SQLite worker operation");
          const use = fileUse(request);
          driver.assertFileInPlace(use);
          if (request.method === "runTransaction") {
            request.args[1] = {
              signal: new AbortController().signal,
              deadline: request.deadline,
            };
          } else if (request.method === "query") {
            request.args[2] = {
              ...(request.args[2] as object),
              deadline: request.deadline,
            };
          }
          response.value = await Reflect.apply(
            driver[request.method],
            driver,
            request.args,
          );
          // A read of the old file is only stale: the next operation says so.
          if (use === "write" && driver.fileChange())
            throw new SQLiteFileLeftError();
        }
      } catch (error) {
        const engineError = sqliteCause(error);
        const executionState =
          error && typeof error === "object"
            ? (error as { executionState?: unknown }).executionState
            : undefined;
        response.error = {
          message: error instanceof Error ? error.message : String(error),
          name: error instanceof Error ? error.name : "Error",
          ...(error instanceof TransactionVerificationError
            ? {
                verificationFailure: error.verificationFailure,
                rollbackConfirmed: error.rollbackConfirmed,
              }
            : {}),
          ...(executionState === "not-executed" || executionState === "unknown"
            ? {
                executionState,
              }
            : {}),
          ...(engineError
            ? { engineReported: true, engineCode: engineError.code }
            : {}),
          ...(openTransactionRollbackOf(error)
            ? { openTransactionRollback: openTransactionRollbackOf(error) }
            : {}),
          ...(isQueryNotSent(error) ? { notSent: true } : {}),
          ...(queryNoEffectReason(error) !== undefined
            ? { noEffectReason: queryNoEffectReason(error) }
            : {}),
        };
      }
      if (process.connected) process.send?.(response);
    })
    .catch(() => process.exit(1));
});
process.on("disconnect", () => process.exit(0));
