export function isMutationNotExecutedError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const state = error as { code?: unknown; executionState?: unknown };
  return (
    state.code === "NOT_EXECUTED" || state.executionState === "not-executed"
  );
}

export class MutationNotExecutedError extends Error {
  readonly executionState = "not-executed" as const;

  constructor(message: string, cause?: unknown) {
    super(message, { cause });
    this.name = "MutationNotExecutedError";
  }
}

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
      `${notSent} ${error instanceof Error ? error.message : String(error)}`,
      error,
    );
  }
}
