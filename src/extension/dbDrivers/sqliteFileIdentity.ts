import { realpathSync, statSync } from "node:fs";

export function sqliteFileIdentity(path: string): string | undefined {
  try {
    const { dev, ino } = statSync(path, { bigint: true });
    if (ino !== 0n) return `stat:${dev}:${ino}`;
    return `path:${realpathSync.native(path)}`;
  } catch {
    return undefined;
  }
}

/**
 * The file an open database's path names now: null for none, undefined if it
 * cannot be told (in memory, another error, no inodes). Windows refuses to
 * replace or delete an open database, so nothing is compared there.
 */
export function sqliteFileSnapshot(
  path: string | null | undefined,
): { file: string; state: string } | null | undefined {
  if (!path || path === ":memory:" || process.platform === "win32")
    return undefined;
  try {
    const { dev, ino, size, mtimeNs } = statSync(path, { bigint: true });
    return ino === 0n
      ? undefined
      : { file: `${dev}:${ino}`, state: `${dev}:${size}:${mtimeNs}` };
  } catch (error) {
    const { code } = error as NodeJS.ErrnoException;
    return code === "ENOENT" || code === "ENOTDIR" ? null : undefined;
  }
}

export function sqliteFileAtPath(
  path: string | null | undefined,
): string | null | undefined {
  const snapshot = sqliteFileSnapshot(path);
  return snapshot === null ? null : snapshot?.file;
}

/**
 * Whether the path of an open database names another file now, or none. SQLite
 * compares the inode in the same way before a write, but not in WAL mode: there
 * a write to the replaced file succeeds and is lost.
 */
export function sqliteFileChange(
  path: string,
  openedFile: string,
): "replaced" | "missing" | undefined {
  const current = sqliteFileAtPath(path);
  if (current === undefined || current === openedFile) return undefined;
  return current === null ? "missing" : "replaced";
}

/** An operation finished on a file that its path no longer names. */
export class SQLiteFileLeftError extends Error {
  readonly executionState = "unknown" as const;

  constructor(
    message = "The SQLite file was replaced, deleted or moved while this ran. Any change went to the old file, not to the one now at this path. Disconnect and connect again to see the current file.",
  ) {
    super(`[RapiDB] ${message}`);
    this.name = "SQLiteFileLeftError";
  }
}
