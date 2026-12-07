const REQUEST_REFUSAL = Symbol("rapidb.requestRefusal");

export function markRequestRefusal<T extends Error>(
  error: T,
  clientMessage?: string,
): T {
  Object.defineProperty(error, REQUEST_REFUSAL, {
    value: clientMessage ?? true,
  });
  return error;
}

export function isRequestRefusal(error: unknown): error is Error {
  if (!(error instanceof Error)) return false;
  const mark = (error as { [REQUEST_REFUSAL]?: unknown })[REQUEST_REFUSAL];
  return mark === true || typeof mark === "string";
}

export function requestRefusalMessage(error: Error): string {
  const mark = (error as { [REQUEST_REFUSAL]?: unknown })[REQUEST_REFUSAL];
  return typeof mark === "string" ? mark : error.message;
}
