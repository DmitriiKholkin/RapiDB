const NOT_SENT = Symbol("rapidb.queryNotSent");

export function markQueryNotSent(error: unknown): unknown {
  if (error && typeof error === "object") {
    Object.defineProperty(error, NOT_SENT, { value: true });
  }
  return error;
}

export function isQueryNotSent(error: unknown): boolean {
  return (
    !!error &&
    typeof error === "object" &&
    (error as { [NOT_SENT]?: unknown })[NOT_SENT] === true
  );
}

const NO_EFFECT = Symbol("rapidb.queryNoEffect");

export function markQueryNoEffect(error: unknown, reason: string): unknown {
  if (error && typeof error === "object" && !queryNoEffectReason(error)) {
    Object.defineProperty(error, NO_EFFECT, { value: reason });
  }
  return error;
}

export function queryNoEffectReason(error: unknown): string | undefined {
  if (!error || typeof error !== "object") return undefined;
  const reason = (error as { [NO_EFFECT]?: unknown })[NO_EFFECT];
  return typeof reason === "string" ? reason : undefined;
}

export interface OpenTransactionRollback {
  earlierWork: "none" | "some" | "possible";
  remark?: string;
}

export class OpenTransactionRolledBackError extends Error {
  readonly openTransactionRollback: OpenTransactionRollback;

  constructor(message: string, rollback: OpenTransactionRollback) {
    super(message);
    this.name = "OpenTransactionRolledBackError";
    this.openTransactionRollback = rollback;
  }
}

export function openTransactionRollbackOf(
  error: unknown,
): OpenTransactionRollback | undefined {
  if (!error || typeof error !== "object") return undefined;
  const state = (error as { openTransactionRollback?: unknown })
    .openTransactionRollback;
  if (!state || typeof state !== "object") return undefined;
  const { earlierWork, remark } = state as Record<string, unknown>;
  return earlierWork === "none" ||
    earlierWork === "some" ||
    earlierWork === "possible"
    ? {
        earlierWork,
        ...(typeof remark === "string" ? { remark } : {}),
      }
    : undefined;
}

const REPORTED_ERROR = Symbol("rapidb.queryResultReportedError");

export function withReportedQueryError<T extends object>(
  result: T,
  error: unknown,
): T {
  if (error !== undefined) {
    Object.defineProperty(result, REPORTED_ERROR, {
      value: error,
      configurable: true,
    });
  }
  return result;
}

export function reportedQueryErrorOf(result: object): unknown {
  return (result as { [REPORTED_ERROR]?: unknown })[REPORTED_ERROR];
}
