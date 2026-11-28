// Sized for a model context window rather than a result grid: the query
// editor's 10,000-row ceiling would not fit in one.
export interface McpLimits {
  defaultRows: number;
  maxRows: number;
  /**
   * UTF-8 bytes of the whole JSON text returned for one tool call. Clients
   * cap what they pass on to the model: Claude Code at about 25,000 tokens.
   * Result JSON is dense (one answer of 80,458 characters was over that
   * cap), so this assumes about 2 bytes per token at worst.
   */
  responseBytes: number;
  /** UTF-16 code units kept from one cell before it is cut. */
  cellChars: number;
  /** UTF-16 code units kept from a DDL statement before it is cut. */
  ddlChars: number;
  /** UTF-16 code units of the column names listed with a refused name. */
  columnNamesChars: number;
  operationTimeoutMs: number;
  /** Tool calls that may use database connections at the same time. */
  maxConcurrentCalls: number;
  /** Running and waiting tools, independently of database slots. */
  maxPendingCalls: number;
  requestBodyBytes: number;
  /** How long MCP's own SQLite process is kept after its last call. */
  sqliteSessionIdleMs: number;
  /**
   * The time limit of a call on a SQLite file that is not in WAL mode. A
   * read there makes a write of the user wait, and that write gives up after
   * the 5 seconds better-sqlite3 waits for a lock: this has to stay below.
   */
  sqliteRollbackJournalMs: number;
  /** How long a stopping server waits for running calls to end. */
  shutdownGraceMs: number;
  /** How long an MCP write waits for the user to confirm it. */
  writeConfirmationMs: number;
  /** UTF-16 code units of the agent's reason shown with an MCP write. */
  writeReasonChars: number;
  /** UTF-16 code units of the text a list tool's nameContains takes. */
  nameFilterChars: number;
}

/**
 * The largest row offset read_table takes: the pages read for it end at an
 * exact integer.
 */
export function maxReadOffset(limits: Pick<McpLimits, "maxRows">): number {
  return Number.MAX_SAFE_INTEGER - 2 * limits.maxRows;
}

export const MCP_LIMITS: Readonly<McpLimits> = Object.freeze({
  // About 900 bytes per row in what the response leaves for rows.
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
