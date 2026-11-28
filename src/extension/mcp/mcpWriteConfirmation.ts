import type { ConnectionType } from "../../shared/connectionTypes";

/** The operations a non-SQL statement runs, as its driver parses it. */
export interface McpWriteOperations {
  /** Singular, for example "Redis command". */
  noun: string;
  items: string[];
}

/** Everything the user is shown before an MCP write may run. */
export interface McpWriteConfirmationRequest {
  connectionName: string;
  engine: ConnectionType;
  /** Where the statement runs, in words. */
  target: string;
  /** The exact text that runs if the user agrees. */
  statement: string;
  operations?: McpWriteOperations;
  mayChangeSchema: boolean;
  /** The agent's own explanation; nothing about it is verified. */
  reason?: string;
}

/**
 * Resolves true only when the user explicitly chose to run the statement.
 * `ended` is aborted, with the reason in words, once the request no longer
 * waits for the answer.
 */
export type McpWriteConfirmation = (
  request: McpWriteConfirmationRequest,
  ended?: AbortSignal,
) => Promise<boolean>;

/** Tells the user that a write they were asked about did not run, and why. */
export type McpWriteNotRunNotice = (reason: string) => void;

let confirmMcpWrite: McpWriteConfirmation | undefined;
let noticeMcpWriteNotRun: McpWriteNotRunNotice | undefined;

/** Registered by the extension host; absent means every write is refused. */
export function setMcpWriteConfirmation(
  confirm: McpWriteConfirmation | undefined,
  notRun?: McpWriteNotRunNotice,
): void {
  confirmMcpWrite = confirm;
  noticeMcpWriteNotRun = confirm ? notRun : undefined;
}

export function getMcpWriteConfirmation(): McpWriteConfirmation | undefined {
  return confirmMcpWrite;
}

export function getMcpWriteNotRunNotice(): McpWriteNotRunNotice | undefined {
  return noticeMcpWriteNotRun;
}
