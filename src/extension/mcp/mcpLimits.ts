export interface McpLimits {
  defaultRows: number;
  maxRows: number;
  responseBytes: number;
  cellChars: number;
  ddlChars: number;
  columnNamesChars: number;
  operationTimeoutMs: number;
  maxConcurrentCalls: number;
  maxPendingCalls: number;
  requestBodyBytes: number;
  sqliteSessionIdleMs: number;
  sqliteRollbackJournalMs: number;
  shutdownGraceMs: number;
  writeConfirmationMs: number;
  writeReasonChars: number;
  nameFilterChars: number;
}

export function maxReadOffset(limits: Pick<McpLimits, "maxRows">): number {
  return Number.MAX_SAFE_INTEGER - 2 * limits.maxRows;
}

export const MCP_LIMITS: Readonly<McpLimits> = Object.freeze({
  defaultRows: 50,
  maxRows: 1000,
  responseBytes: 48 * 1024,
  cellChars: 500,
  ddlChars: 32 * 1024,
  columnNamesChars: 1000,
  operationTimeoutMs: 30_000,
  maxConcurrentCalls: 4,
  maxPendingCalls: 32,
  requestBodyBytes: 1024 * 1024,
  sqliteSessionIdleMs: 120_000,
  sqliteRollbackJournalMs: 3_000,
  shutdownGraceMs: 2_000,
  writeConfirmationMs: 5 * 60_000,
  writeReasonChars: 500,
  nameFilterChars: 256,
});
