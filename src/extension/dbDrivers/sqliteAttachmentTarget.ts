export const SQLITE_ATTACHMENT_CHANGED =
  "The SQLite attachment target changed or was detached. Close and reopen the Table Viewer to work with the current attachment. Pending edits were not transferred.";

export interface SQLiteAttachmentTarget {
  schema: string;
  generation: string;
}

export function sqliteTableSchema(database: string, schema: string): string {
  return schema || database || "main";
}

export function sqliteAttachmentSchema(
  database: string,
  schema: string,
): string | undefined {
  const target = sqliteTableSchema(database, schema);
  return target.toLowerCase() === "main" ? undefined : target;
}
