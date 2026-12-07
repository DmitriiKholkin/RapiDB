import type { ConnectionType } from "../../shared/connectionTypes";

export interface McpWriteOperations {
  noun: string;
  items: string[];
}

export interface McpWriteConfirmationRequest {
  connectionName: string;
  engine: ConnectionType;
  target: string;
  statement: string;
  operations?: McpWriteOperations;
  mayChangeSchema: boolean;
  reason?: string;
}

export type McpWriteConfirmation = (
  request: McpWriteConfirmationRequest,
  ended?: AbortSignal,
) => Promise<boolean>;

export type McpWriteNotRunNotice = (reason: string) => void;

let confirmMcpWrite: McpWriteConfirmation | undefined;
let noticeMcpWriteNotRun: McpWriteNotRunNotice | undefined;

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
