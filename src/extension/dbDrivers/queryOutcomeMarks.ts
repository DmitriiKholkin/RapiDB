// Marks on query errors and results that say what became of a write, kept
// free of driver imports: the SQLite process bundles it.

const NOT_SENT = Symbol("rapidb.queryNotSent");

/** Marks a query error raised before the request was sent to the database. */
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

/**
 * Marks an error the database reported for a request of which, by the
 * engine's own rules, nothing took effect: the failing statement is atomic
 * and nothing before it ran or wrote. `reason` says which rule, for the
 * caller ("MySQL rolled the statement back").
 */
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

/**
 * What became of a write session that a script left inside a transaction:
 * the driver ended it with a rollback it saw succeed. `earlierWork` is what
 * statements before that transaction may have committed: "none" when none
 * can have, "some" when one did, "possible" when RapiDB cannot tell.
 */
export interface OpenTransactionRollback {
  earlierWork: "none" | "some" | "possible";
  /** Engine-specific remark, for example about non-transactional effects. */
  remark?: string;
}

/** The error a driver throws for a script that left a transaction open. */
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

/**
 * Keeps the native error behind a result's `error` with the result, for
 * callers that decide which of its text may be shown (MCP). Hidden: nothing
 * serialized for a webview or a process boundary carries it, and a copy of
 * the result does not either, so attach it to the result that is returned.
 */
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
