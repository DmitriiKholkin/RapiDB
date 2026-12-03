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
  /**
   * Set when every line break is CRLF: the editor shows CRLF and LF alike,
   * but inside a value they are stored differently.
   */
  crlfLineBreaks?: boolean;
  mayChangeSchema: boolean;
  reason?: string;
  hiddenReasonCharacters?: number;
  operations?: { noun: string; items: string[] };
}
