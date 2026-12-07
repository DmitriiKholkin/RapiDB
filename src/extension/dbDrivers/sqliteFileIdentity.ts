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
