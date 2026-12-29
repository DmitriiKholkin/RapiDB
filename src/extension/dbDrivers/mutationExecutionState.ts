import { unopenedConnectionReason } from "../utils/connectionLoss";

export function isMutationNotExecutedError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const state = error as { code?: unknown; executionState?: unknown };
  return (
    state.code === "NOT_EXECUTED" || state.executionState === "not-executed"
  );
}

function reasonOf(error: unknown): string {
  if (!(error instanceof Error)) return String(error);
  if (error.message.trim()) return error.message;
  // Node reports a host with several addresses, all refused, without a text.
  return error instanceof AggregateError && error.errors.length > 0
    ? error.errors.map(reasonOf).join("; ")
    : error.name;
}

/** For a write that failed before a statement that can write was sent. */
export function mutationNotSent(error: unknown): Error {
  return error instanceof Error && isMutationNotExecutedError(error)
    ? error
    : new MutationNotExecutedError(reasonOf(error), error);
}

export class MutationNotExecutedError extends Error {
  readonly executionState = "not-executed" as const;

  constructor(message: string, cause?: unknown) {
    super(message, { cause });
    this.name = "MutationNotExecutedError";
  }
}

/** The rows on screen are not the stored ones any more: resolved by Refresh, which keeps the draft. */
export class MutationConflictError extends MutationNotExecutedError {}

/** For the part of a write before its first write request: a failure there wrote nothing. */
export async function prepareWrite<T>(
  notSent: string,
  prepare: () => T | Promise<T>,
): Promise<T> {
  try {
    return await prepare();
  } catch (error) {
    if (isMutationNotExecutedError(error)) throw error;
    throw new MutationNotExecutedError(
      `${notSent} ${unopenedConnectionReason(error) ?? (error instanceof Error ? error.message : String(error))}`,
      error,
    );
  }
}

/** For the first write request of an operation; later ones follow a write that may have applied. */
export function writeNeverSent(
  notSent: string,
  error: unknown,
): MutationNotExecutedError | undefined {
  const reason = unopenedConnectionReason(error);
  return reason === undefined
    ? undefined
    : new MutationNotExecutedError(
        `${notSent} The connection could not be opened: ${reason}`,
        error,
      );
}
