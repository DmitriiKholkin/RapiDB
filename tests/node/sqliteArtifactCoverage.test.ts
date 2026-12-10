import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  SQLITE_ARTIFACTS,
  sqlitePackagePlan,
} from "../../src/extension/utils/sqliteArtifactPins";
import { SQLITE_NATIVE_TARGETS } from "../../src/extension/utils/sqliteNativeTarget";

const localPackage = dirname(require.resolve("better-sqlite3/package.json"));

const elfScriptUrl = new URL(
  "../../scripts/sqlite-elf-requirements.mjs",
  import.meta.url,
).href;

describe("SQLite artifact manifest coverage", () => {
  it("pins glibc/libstdc++ minimums that match the glibc prebuilds' ELF symbol versions", async () => {
    const { readElfRequirements } = await import(elfScriptUrl);
    for (const target of SQLITE_NATIVE_TARGETS) {
      const pin = SQLITE_ARTIFACTS.prebuilds[target];
      if (!target.startsWith("linux")) {
        expect(pin.minGlibc).toBeUndefined();
        continue;
      }
      const elf = readElfRequirements(
        readFileSync(join(localPackage, pin.path)),
      );
      if (target.startsWith("linuxmusl-")) {
        expect(elf.minGlibc).toBeNull();
        expect(pin.minGlibc).toBeUndefined();
        expect(pin.minGlibcxx).toBeUndefined();
      } else {
        expect([target, pin.minGlibc, pin.minGlibcxx]).toEqual([
          target,
          elf.minGlibc,
          elf.minGlibcxx,
        ]);
        expect(sqlitePackagePlan(target).libraryRequirements).toEqual({
          minGlibc: elf.minGlibc,
          minGlibcxx: elf.minGlibcxx,
        });
      }
    }
  });
});
