const REQUEST_REFUSAL = Symbol("rapidb.requestRefusal");

/**
 * Marks an error for a request RapiDB will not run as asked, such as a filter
 * value a column cannot take. Only RapiDB's own words, the request and the
 * table's column metadata may go into its message, never a driver's or a
 * database's error text: MCP shows the message to the client as it is. The
 * mark says nothing about whether a query was sent.
 */
export function markRequestRefusal<T extends Error>(
  error: T,
  /** What MCP shows instead of the message, when that names stored data. */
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

/** The refusal's text for an MCP client. */
export function requestRefusalMessage(error: Error): string {
  const mark = (error as { [REQUEST_REFUSAL]?: unknown })[REQUEST_REFUSAL];
  return typeof mark === "string" ? mark : error.message;
}
