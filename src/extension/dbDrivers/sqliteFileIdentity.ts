import { fstatSync, readdirSync, realpathSync, statSync } from "node:fs";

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
): { file: string; size: bigint } | null | undefined {
  if (!path || path === ":memory:" || process.platform === "win32")
    return undefined;
  try {
    const { dev, ino, size } = statSync(path, { bigint: true });
    return ino === 0n ? undefined : { file: `${dev}:${ino}`, size };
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

export type OpenFiles = ReadonlyMap<string, number>;

/** How often this process has each file open, SQLite's own handles included. */
export function openFiles(): OpenFiles {
  const files = new Map<string, number>();
  if (process.platform === "win32") return files;
  let descriptors: number[];
  try {
    descriptors = readdirSync("/dev/fd").map(Number);
  } catch {
    descriptors = Array.from({ length: 1024 }, (_, descriptor) => descriptor);
  }
  for (const descriptor of descriptors) {
    try {
      const { dev, ino } = fstatSync(descriptor, { bigint: true });
      const file = `${dev}:${ino}`;
      files.set(file, (files.get(file) ?? 0) + 1);
    } catch {}
  }
  return files;
}

/**
 * The file that SQLite just opened under this path, proved by its own handle:
 * the path alone can name another file by now. `false` if the path names a file
 * that SQLite did not open, or none; undefined if files cannot be told apart.
 */
export function sqliteOpenedFile(
  path: string,
  before: OpenFiles,
): string | false | undefined {
  const current = sqliteFileAtPath(path);
  if (current === undefined) return undefined;
  const after = openFiles();
  const opened = new Set(
    [...after.keys()].filter(
      (file) => (after.get(file) ?? 0) > (before.get(file) ?? 0),
    ),
  );
  if (current !== null) {
    if (opened.has(current)) return current;
    // SQLite keeps the handle of a detached file while another one of the same
    // file holds locks, and takes it again: then it opens nothing.
    for (const suffix of ["-wal", "-shm", "-journal"])
      opened.delete(sqliteFileAtPath(`${path}${suffix}`) ?? "");
    if (before.has(current) && opened.size === 0) return current;
  }
  // A file system without lasting identities gives another one each time.
  const numbers = [1, 2, 3].map(() => sqliteFileAtPath(path));
  return new Set(numbers).size === numbers.length ? undefined : false;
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
