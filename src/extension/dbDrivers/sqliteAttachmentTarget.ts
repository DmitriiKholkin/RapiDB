export const SQLITE_ATTACHMENT_CHANGED =
  "The SQLite attachment target changed or was detached. Close and reopen the Table Viewer to work with the current attachment. Pending edits were not transferred.";
export const SQLITE_ATTACHMENT_FILE_LEFT =
  "The file of this attached SQLite database was replaced, deleted or moved while it was attached. Nothing was sent. DETACH the database, ATTACH the current file, then close and reopen the Table Viewer.";
export const SQLITE_ATTACHMENT_FILE_LEFT_BEFORE_COMMIT =
  "The file of this attached SQLite database was replaced, deleted or moved during this edit, so the edit was rolled back. Nothing was changed. DETACH the database, ATTACH the current file, then close and reopen the Table Viewer.";
export const SQLITE_ATTACHMENT_FILE_LEFT_AFTER_COMMIT =
  "The file of this attached SQLite database was replaced, deleted or moved while this ran. Any change went to the old file, not to the one now at this path. DETACH the database, ATTACH the current file, then close and reopen the Table Viewer.";
export const SQLITE_ATTACHMENT_FILE_UNVERIFIED =
  "The file of this attached SQLite database was replaced, deleted or moved while it was being attached, so this connection has another file open than the one now at its path. Nothing was sent. DETACH the database and ATTACH it again, then close and reopen the Table Viewer.";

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
