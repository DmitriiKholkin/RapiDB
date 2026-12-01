import type { QueryEditorSqlDialect } from "./query";

export interface McpWriteReviewContent {
  connectionName: string;
  engine: string;
  target: string;
  language: "sql" | "javascript" | "json" | "plaintext";
  /** SQL dialect used to format the statement for reading only. */
  sqlDialect?: QueryEditorSqlDialect;
  statement: string;
  hiddenStatementCharacters: number;
  mayChangeSchema: boolean;
  reason?: string;
  hiddenReasonCharacters?: number;
  operations?: { noun: string; items: string[] };
}
