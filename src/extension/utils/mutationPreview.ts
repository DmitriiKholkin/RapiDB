import { formatSqlWithinBudget } from "../../shared/sqlFormatBudget";
import type { QueryEditorPresentation } from "../../shared/webviewContracts";
import { logger } from "./logger";

const FORMATTER_OPTIONS = {
  tabWidth: 2,
  keywordCase: "upper",
  linesBetweenQueries: 2,
} as const;

function usesSqlPreviewFormatting(
  editorPresentation: QueryEditorPresentation | undefined,
): boolean {
  if (editorPresentation?.editorLanguage === "javascript") return false;
  if (editorPresentation?.editorLanguage === "plaintext") return false;
  if (editorPresentation?.allowFormatting === false) return false;
  return true;
}

function ensureStatementTerminator(sql: string): string {
  const trimmed = sql.trim();
  return trimmed.endsWith(";") ? trimmed : `${trimmed};`;
}

function nonEmptyTrimmed(statements: readonly string[]): string[] {
  return statements.map((s) => s.trim()).filter((s) => s.length > 0);
}

function loadFormatter(): typeof import("sql-formatter") | undefined {
  try {
    return require("sql-formatter");
  } catch (error) {
    // A broken install. The raw statement is what will run, so showing it is
    // safe; failing here would block every table write.
    logger.error("Failed to load the SQL formatter", error);
    return undefined;
  }
}

function formatSqlSafely(
  statement: string,
  language: NonNullable<QueryEditorPresentation["sqlDialect"]> | "sql",
  formatter: typeof import("sql-formatter") | undefined,
): string {
  try {
    if (formatter)
      return formatSqlWithinBudget(formatter, statement, {
        language,
        ...FORMATTER_OPTIONS,
      }).trim();
  } catch {
    // The formatter cannot parse every dialect, and refuses a very big text.
  }
  return statement.trim();
}

export function formatMutationPreviewSql(
  statements: readonly string[],
  editorPresentation: QueryEditorPresentation | undefined,
): string {
  if (!usesSqlPreviewFormatting(editorPresentation)) {
    return nonEmptyTrimmed(statements).join("\n\n");
  }

  const language = editorPresentation?.sqlDialect ?? "sql";
  const formatter = loadFormatter();
  return nonEmptyTrimmed(statements)
    .map(ensureStatementTerminator)
    .map((s) => formatSqlSafely(s, language, formatter))
    .join("\n\n");
}
