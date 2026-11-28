import { realpathSync, statSync } from "node:fs";

/** Use the file, not the spelling of its path (aliases and hard links). */
export function sqliteFileIdentity(path: string): string | undefined {
  try {
    const { dev, ino } = statSync(path, { bigint: true });
    if (ino !== 0n) return `stat:${dev}:${ino}`;
    // Prefer the filesystem's canonical spelling to guessing from the OS
    // that the volume is case-insensitive.
    return `path:${realpathSync.native(path)}`;
  } catch {
    return undefined;
  }
}
