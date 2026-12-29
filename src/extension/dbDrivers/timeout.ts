import type { OperationCancellationContext } from "../../shared/safetyContracts";
import { runWithMetadataCancellation } from "./metadataCancellation";
import {
  type DriverMutationResult,
  type DriverOperationContext,
  type DriverTablePageRequest,
  type QueryExecutionOptions,
  type QueryWriteReport,
  TABLE_PROJECTION,
  type TransactionContext,
} from "./types";

export const CONNECTION_TIMEOUT_SECONDS_DEFAULT = 15;
export const DB_OPERATION_TIMEOUT_SECONDS_DEFAULT = 180;

export const MUTATION_OUTCOME_UNKNOWN =
  "Mutation outcome may be unknown. Refresh and verify the data before retrying.";

const MAY_WRITE_METHODS = new Set([
  "query",
  "updateRows",
  "insertRow",
  "deleteRows",
  "runTransaction",
]);

/** A SELECT RapiDB built itself (page, count, export chunk, delete check).
 * Only for the wording of errors: it proves nothing about the session. */
export function isGeneratedTableSelect(options: unknown): boolean {
  return (
    typeof options === "object" &&
    options !== null &&
    (options as QueryExecutionOptions)[TABLE_PROJECTION] !== undefined
  );
}

const MIN_TIMEOUT_SECONDS = 1;
const MAX_TIMEOUT_SECONDS = 86400;

export interface DriverTimeoutSettingsSnapshot {
  connectionTimeoutSeconds: number;
  dbOperationTimeoutSeconds: number;
  connectionTimeoutMs: number;
  dbOperationTimeoutMs: number;
}

export type DriverTimeoutSettingsProvider = () => DriverTimeoutSettingsSnapshot;

export type DriverTimeoutKind = "connection" | "dbOperation";

export class DriverTimeoutError extends Error {
  readonly timeoutKind: DriverTimeoutKind;
  readonly operationName: string;
  readonly timeoutMs: number;
  deleteResult?: DriverMutationResult;
  writeReport?: QueryWriteReport;

  constructor(
    timeoutKind: DriverTimeoutKind,
    operationName: string,
    timeoutMs: number,
    mayWrite = MAY_WRITE_METHODS.has(operationName),
  ) {
    const timeoutSeconds = Math.max(1, Math.round(timeoutMs / 1000));
    const operationLabel =
      timeoutKind === "connection"
        ? "Database connection"
        : "Database operation";
    super(
      `${operationLabel} timed out after ${timeoutSeconds} second(s) while running ${operationName}.${mayWrite ? ` ${MUTATION_OUTCOME_UNKNOWN}` : ""}`,
    );
    this.name = "DriverTimeoutError";
    this.timeoutKind = timeoutKind;
    this.operationName = operationName;
    this.timeoutMs = timeoutMs;
  }
}

interface TimeoutAwareDriverHooks {
  disconnect?(): void | Promise<void>;
  cancelConnectionAttempt?(attempt: Promise<unknown>): void | Promise<void>;
  cancelCurrentOperation?(
    context: OperationCancellationContext,
  ): void | Promise<void>;
}

const TIMEOUT_CLEANUP_BUDGET_MS = 1_000;
let nextInternalQueryRequestToken = 0;

export function throwIfQueryCancelled(context?: QueryExecutionOptions): void {
  context?.signal?.throwIfAborted();
  if (context?.deadline !== undefined && Date.now() >= context.deadline) {
    throw new Error(
      `Query deadline exceeded.${isGeneratedTableSelect(context) ? "" : ` ${MUTATION_OUTCOME_UNKNOWN}`}`,
    );
  }
}

export function isQueryAbort(error: unknown, signal?: AbortSignal): boolean {
  return (
    (signal?.aborted === true && error === signal.reason) ||
    (error instanceof Error &&
      (error.name === "AbortError" || error.name === "RequestAbortedError"))
  );
}

export function getQueryRemainingTimeoutMs(
  context?: QueryExecutionOptions,
): number | undefined {
  throwIfQueryCancelled(context);
  return context?.deadline !== undefined && Number.isFinite(context.deadline)
    ? Math.max(1, Math.ceil(context.deadline - Date.now()))
    : undefined;
}

export function throwIfTransactionCancelled(
  context?: TransactionContext,
): void {
  context?.signal.throwIfAborted();
  if (context && Date.now() >= context.deadline) {
    throw new Error(
      "Transaction deadline exceeded. Refresh and verify the data before retrying.",
    );
  }
}

function runBoundedCleanup(cleanup: () => void | Promise<void>): void {
  void Promise.race([
    Promise.resolve().then(cleanup),
    new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, TIMEOUT_CLEANUP_BUDGET_MS);
      timer.unref?.();
    }),
  ]).catch(() => undefined);
}

const CONNECT_METHODS = new Set(["connect"]);
const DB_OPERATION_METHODS = new Set([
  "listDatabases",
  "listSchemas",
  "listObjects",
  "describeTable",
  "describeTables",
  "getErdRelations",
  "describeColumns",
  "describeColumnsWithoutSamples",
  "describeFilterColumns",
  "getUnreadableTableReason",
  "getIndexes",
  "getForeignKeys",
  "getConstraints",
  "getTriggers",
  "getConstraintDDL",
  "getIndexDDL",
  "getTriggerDDL",
  "getCreateTableDDL",
  "getObjectDefinition",
  "getRoutineDefinition",
  "query",
  "readTablePage",
  "updateRows",
  "insertRow",
  "deleteRows",
  "runTransaction",
  "getMutationAtomicityRisk",
  "getFailedWriteEffectRisk",
  "getTableRowIdentityOrderExpressions",
]);
const CANCELLABLE_MUTATION_METHODS = new Set([
  "updateRows",
  "insertRow",
  "deleteRows",
  "runTransaction",
]);
const NON_METADATA_METHODS = new Set([
  "query",
  "readTablePage",
  ...CANCELLABLE_MUTATION_METHODS,
]);

function normalizeTimeoutSeconds(
  value: number | undefined,
  fallback: number,
): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return fallback;
  }

  return Math.max(
    MIN_TIMEOUT_SECONDS,
    Math.min(MAX_TIMEOUT_SECONDS, Math.round(value)),
  );
}

export function createDriverTimeoutSettingsSnapshot(input?: {
  connectionTimeoutSeconds?: number;
  dbOperationTimeoutSeconds?: number;
}): DriverTimeoutSettingsSnapshot {
  const connectionTimeoutSeconds = normalizeTimeoutSeconds(
    input?.connectionTimeoutSeconds,
    CONNECTION_TIMEOUT_SECONDS_DEFAULT,
  );
  const dbOperationTimeoutSeconds = normalizeTimeoutSeconds(
    input?.dbOperationTimeoutSeconds,
    DB_OPERATION_TIMEOUT_SECONDS_DEFAULT,
  );

  return {
    connectionTimeoutSeconds,
    dbOperationTimeoutSeconds,
    connectionTimeoutMs: connectionTimeoutSeconds * 1000,
    dbOperationTimeoutMs: dbOperationTimeoutSeconds * 1000,
  };
}

export function getDefaultDriverTimeoutSettings(): DriverTimeoutSettingsSnapshot {
  return createDriverTimeoutSettingsSnapshot();
}

export function isDbOperationMethod(property: string): boolean {
  return DB_OPERATION_METHODS.has(property);
}

export function isCancellableMutationMethod(property: string): boolean {
  return CANCELLABLE_MUTATION_METHODS.has(property);
}

function resolveTimeoutKind(property: string): DriverTimeoutKind | null {
  if (CONNECT_METHODS.has(property)) {
    return "connection";
  }

  if (DB_OPERATION_METHODS.has(property)) {
    return "dbOperation";
  }

  return null;
}

function timeoutMsForKind(
  provider: DriverTimeoutSettingsProvider,
  timeoutKind: DriverTimeoutKind,
): number {
  const settings = provider();
  return timeoutKind === "connection"
    ? settings.connectionTimeoutMs
    : settings.dbOperationTimeoutMs;
}

function earlierSuppliedDeadline(
  supplied: number | undefined,
  configuredDeadline: number,
): number | undefined {
  return typeof supplied === "number" &&
    !Number.isNaN(supplied) &&
    supplied < configuredDeadline
    ? supplied
    : undefined;
}

async function withDriverTimeout<T>(
  promiseFactory: () => Promise<T>,
  options: {
    timeoutKind: DriverTimeoutKind;
    operationName: string;
    timeoutSettingsProvider: DriverTimeoutSettingsProvider;
    deadline?: number;
    mayWrite?: boolean;
    expireLateSettlement?: boolean;
    onDeadline?: (error: DriverTimeoutError) => void;
    decorateTimeoutError?: (error: DriverTimeoutError) => void;
    onTimeout?: () => void | Promise<void>;
    onLateSettlementAfterTimeout?: () => void | Promise<void>;
  },
): Promise<T> {
  const timeoutMs =
    options.deadline !== undefined && Number.isFinite(options.deadline)
      ? Math.max(0, options.deadline - Date.now())
      : timeoutMsForKind(options.timeoutSettingsProvider, options.timeoutKind);

  const makeTimeoutError = () => {
    const error = new DriverTimeoutError(
      options.timeoutKind,
      options.operationName,
      timeoutMs,
      options.mayWrite,
    );
    options.decorateTimeoutError?.(error);
    return error;
  };
  if (options.deadline !== undefined && Date.now() >= options.deadline) {
    const error = makeTimeoutError();
    options.onDeadline?.(error);
    throw error;
  }

  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    return promiseFactory();
  }

  const expireLateSettlement = () =>
    options.expireLateSettlement !== false &&
    options.deadline !== undefined &&
    Date.now() >= options.deadline;

  return await new Promise<T>((resolve, reject) => {
    let settled = false;
    let timedOut = false;
    const expire = () => {
      if (settled) {
        return;
      }

      settled = true;
      timedOut = true;
      clearTimeout(timer);
      const error = makeTimeoutError();
      options.onDeadline?.(error);
      reject(error);
      if (options.onTimeout) {
        runBoundedCleanup(options.onTimeout);
      }
    };
    const timer = setTimeout(expire, timeoutMs);

    let pendingPromise: Promise<T>;
    try {
      pendingPromise = promiseFactory();
    } catch (error) {
      settled = true;
      clearTimeout(timer);
      reject(error);
      return;
    }

    void pendingPromise.then(
      (value) => {
        if (expireLateSettlement()) {
          expire();
        }
        if (settled) {
          if (timedOut) {
            void Promise.resolve(
              options.onLateSettlementAfterTimeout?.(),
            ).catch(() => undefined);
          }
          return;
        }

        settled = true;
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        if (expireLateSettlement()) {
          expire();
        }
        if (settled) {
          if (timedOut) {
            void Promise.resolve(
              options.onLateSettlementAfterTimeout?.(),
            ).catch(() => undefined);
          }
          return;
        }

        settled = true;
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

export function createTimeoutAwareDriver<T extends object>(
  driver: T,
  timeoutSettingsProvider: DriverTimeoutSettingsProvider,
): T {
  if (Reflect.get(driver, "driverTimeoutsManagedInternally") === true)
    return driver;
  const wrappedMethods = new Map<string, unknown>();

  return new Proxy(driver, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver);
      if (typeof property !== "string" || typeof value !== "function") {
        return value;
      }

      const timeoutKind = resolveTimeoutKind(property);
      if (!timeoutKind) {
        return value.bind(target);
      }

      const cached = wrappedMethods.get(property);
      if (cached) {
        return cached;
      }

      const wrapped = (...args: unknown[]) => {
        let pendingOperation: Promise<unknown> | undefined;
        let deleteProgress: DriverMutationResult | undefined;
        let interruptedWrite: (() => QueryWriteReport | undefined) | undefined;
        let operationDeadline: number | undefined;
        const isMetadata =
          timeoutKind === "dbOperation" && !NON_METADATA_METHODS.has(property);
        const metadataTimeoutMs = isMetadata
          ? timeoutSettingsProvider().dbOperationTimeoutMs
          : undefined;
        const metadataDeadline =
          metadataTimeoutMs !== undefined
            ? Number.isFinite(metadataTimeoutMs) && metadataTimeoutMs > 0
              ? Date.now() + metadataTimeoutMs
              : Infinity
            : undefined;
        const operationAbort =
          isMetadata ||
          CANCELLABLE_MUTATION_METHODS.has(property) ||
          property === "readTablePage" ||
          property === "query"
            ? new AbortController()
            : undefined;
        if (operationAbort && property === "query") {
          const supplied = args[2] as QueryExecutionOptions | undefined;
          const timeoutMs = timeoutSettingsProvider().dbOperationTimeoutMs;
          args[2] = {
            ...supplied,
            requestToken:
              supplied?.requestToken ?? --nextInternalQueryRequestToken,
            signal: supplied?.signal
              ? AbortSignal.any([supplied.signal, operationAbort.signal])
              : operationAbort.signal,
            deadline: Math.min(
              supplied?.deadline ?? Infinity,
              Number.isFinite(timeoutMs) && timeoutMs > 0
                ? Date.now() + timeoutMs
                : Infinity,
            ),
            onInterruptedWrite: (report) => {
              interruptedWrite = report;
              supplied?.onInterruptedWrite?.(report);
            },
          } satisfies QueryExecutionOptions;
        } else if (operationAbort && property === "readTablePage") {
          const request = args[0] as DriverTablePageRequest;
          const configuredDeadline =
            Date.now() + timeoutSettingsProvider().dbOperationTimeoutMs;
          args[0] = {
            ...request,
            signal: request.signal
              ? AbortSignal.any([request.signal, operationAbort.signal])
              : operationAbort.signal,
            deadline: Math.min(
              request.deadline ?? Infinity,
              configuredDeadline,
            ),
          } satisfies DriverTablePageRequest;
          operationDeadline = earlierSuppliedDeadline(
            request.deadline,
            configuredDeadline,
          );
        } else if (operationAbort && !isMetadata) {
          const timeoutMs = timeoutSettingsProvider().dbOperationTimeoutMs;
          const supplied = args[1] as DriverOperationContext | undefined;
          const configuredDeadline =
            timeoutMs > 0 ? Date.now() + timeoutMs : Infinity;
          operationDeadline = earlierSuppliedDeadline(
            supplied?.deadline,
            configuredDeadline,
          );
          args[1] = {
            ...supplied,
            signal: supplied
              ? AbortSignal.any([supplied.signal, operationAbort.signal])
              : operationAbort.signal,
            deadline: Math.min(
              supplied?.deadline ?? Infinity,
              configuredDeadline,
            ),
            ...(property === "deleteRows"
              ? {
                  onDeleteProgress: (result: DriverMutationResult) => {
                    deleteProgress = result;
                    supplied?.onDeleteProgress?.(result);
                  },
                }
              : {}),
          } satisfies DriverOperationContext;
        }
        return withDriverTimeout(
          () => {
            const invoke = () =>
              Reflect.apply(value, target, args) as Promise<unknown>;
            pendingOperation =
              isMetadata && operationAbort && metadataDeadline !== undefined
                ? runWithMetadataCancellation(
                    operationAbort.signal,
                    metadataDeadline,
                    invoke,
                  )
                : invoke();
            return pendingOperation;
          },
          {
            timeoutKind,
            operationName: property,
            mayWrite:
              property === "query" && isGeneratedTableSelect(args[2])
                ? false
                : undefined,
            timeoutSettingsProvider,
            deadline:
              property === "query"
                ? (args[2] as QueryExecutionOptions).deadline
                : (operationDeadline ?? metadataDeadline),
            expireLateSettlement: !CANCELLABLE_MUTATION_METHODS.has(property),
            decorateTimeoutError: (error) => {
              if (property === "deleteRows")
                error.deleteResult = deleteProgress;
              if (property === "query") {
                const report = interruptedWrite?.();
                if (report) error.writeReport = report;
              }
            },
            onDeadline: (error) => operationAbort?.abort(error),
            onTimeout: () => {
              const timeoutHooks = target as TimeoutAwareDriverHooks;
              const operationContext =
                property === "query" &&
                typeof args[2] === "object" &&
                args[2] !== null
                  ? (args[2] as { requestToken?: number })
                  : undefined;
              const timeoutContext: OperationCancellationContext = {
                reason: "timeout",
                timeoutKind,
                operationName: property,
                requestToken: operationContext?.requestToken,
              };

              if (
                property === "query" &&
                typeof timeoutHooks.cancelCurrentOperation === "function"
              ) {
                return timeoutHooks.cancelCurrentOperation(timeoutContext);
              }
              if (property === "connect") {
                if (
                  pendingOperation &&
                  typeof timeoutHooks.cancelConnectionAttempt === "function"
                ) {
                  return timeoutHooks.cancelConnectionAttempt(pendingOperation);
                }
                return timeoutHooks.disconnect?.();
              }
            },
            onLateSettlementAfterTimeout: () => {
              const timeoutHooks = target as TimeoutAwareDriverHooks;
              if (property === "connect") {
                if (
                  pendingOperation &&
                  typeof timeoutHooks.cancelConnectionAttempt === "function"
                ) {
                  return timeoutHooks.cancelConnectionAttempt(pendingOperation);
                }
                return timeoutHooks.disconnect?.();
              }
            },
          },
        );
      };

      wrappedMethods.set(property, wrapped);
      return wrapped;
    },
  });
}
