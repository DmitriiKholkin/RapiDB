import type { QueryEditorSqlDialect } from "./query";

export interface McpWriteReviewContent {
  connectionName: string;
  engine: string;
  target: string;
  language: "sql" | "javascript" | "json" | "plaintext";
  sqlDialect?: QueryEditorSqlDialect;
  statement: string;
  hiddenStatementCharacters: number;
  crlfLineBreaks?: boolean;
  mayChangeSchema: boolean;
  reason?: string;
  hiddenReasonCharacters?: number;
  operations?: { noun: string; items: string[] };
}
