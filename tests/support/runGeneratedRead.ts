import type { DatabaseSync } from "node:sqlite";

/** Runs a generated PostgreSQL-dialect SELECT on SQLite, so that a test can
 * assert what the statement returns instead of its text. */
export function runGeneratedRead(
  database: DatabaseSync,
  sql: string,
  params: readonly unknown[],
): Record<string, unknown>[] {
  return database
    .prepare(sql.replaceAll("FROM ONLY ", "FROM "))
    .all(
      Object.fromEntries(
        params.map((value, index) => [`$${index + 1}`, value as string]),
      ),
    );
}
