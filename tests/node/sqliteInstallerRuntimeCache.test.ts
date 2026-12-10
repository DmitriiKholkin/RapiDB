import { randomUUID } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { hostname } from "node:os";
import { basename, dirname, join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { SQLITE_ARTIFACTS } from "../../src/extension/utils/sqliteArtifactPins";
import {
  configureSQLiteInstaller,
  ensureSQLiteRuntimeInstalled,
  probeInstalledBetterSqlite3Runtime,
  removeObsoleteSQLiteRuntimes,
  resetSQLiteInstallerForTests,
  setSQLiteHostForTests,
} from "../../src/extension/utils/sqliteInstaller";
import { createProjectTempDir } from "../runtime/tempDirectories";
import {
  FIXTURE_TARGET,
  hostProbe,
  mockRegistry,
  pinFixturePackage,
  restoreSQLiteArtifacts,
} from "./sqliteRuntimeFixtures";

vi.mock("node:fs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs")>();
  return { ...actual, renameSync: vi.fn(actual.renameSync) };
});

afterEach(() => {
  vi.mocked(renameSync).mockReset();
  vi.restoreAllMocks();
  resetSQLiteInstallerForTests();
  restoreSQLiteArtifacts();
});

const DAY_MS = 24 * 60 * 60 * 1000;
const POLICY = "pins-v6-0123456789abcdef";
const VERSION = SQLITE_ARTIFACTS.betterSqlite3Version;

async function fixture() {
  const root = await createProjectTempDir("sqlite-runtime-cache");
  const logs: string[] = [];
  configureSQLiteInstaller({
    storageRoot: join(root, "storage"),
    allowInstall: () => true,
    log: (line) => logs.push(line),
  });
  setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
  const probe = probeInstalledBetterSqlite3Runtime();
  const currentRoot = dirname(dirname(probe.installedPackagePath as string));
  const cacheRoot = dirname(dirname(currentRoot));
  return { root, logs, currentRoot, cacheRoot };
}

function reconfigure(
  root: string,
  allowInstall?: () => boolean | Promise<boolean>,
) {
  configureSQLiteInstaller({
    storageRoot: join(root, "storage"),
    allowInstall,
  });
  setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
}

function runtime(
  path: string,
  idleDays: number | null,
  manifest: object = { betterSqlite3Version: "0.0.0" },
) {
  mkdirSync(path, { recursive: true });
  writeFileSync(join(path, "runtime.json"), JSON.stringify(manifest));
  if (idleDays !== null) {
    const marker = join(path, ".rapidb-last-used");
    writeFileSync(marker, "");
    const time = new Date(Date.now() - idleDays * DAY_MS);
    utimesSync(marker, time, time);
  }
  return path;
}

function markerAge(path: string) {
  return Date.now() - statSync(join(path, ".rapidb-last-used")).mtimeMs;
}

function obsoleteName(index: number, policy = POLICY) {
  return `${["linuxmusl-x64", "linux-arm64", "darwin-x64", "win32-x64", "win32-arm64", "darwin-arm64", "linuxmusl-arm64", "linux-x64"][index % 8]}-${policy.slice(0, -2)}${String(index).padStart(2, "0")}`;
}

async function installCurrent(root: string, idleDays = 90) {
  const pkg = pinFixturePackage();
  const urls = mockRegistry(() => ({ data: pkg.data }));
  const packagePath = await ensureSQLiteRuntimeInstalled();
  expect(urls).toHaveLength(1);
  vi.restoreAllMocks();
  resetSQLiteInstallerForTests();
  reconfigure(root);
  const runtimeRoot = dirname(dirname(packagePath as string));
  setMarkerAge(runtimeRoot, idleDays);
  return packagePath as string;
}

function setMarkerAge(runtimeRoot: string, days: number) {
  const time = new Date(Date.now() - days * DAY_MS);
  utimesSync(join(runtimeRoot, ".rapidb-last-used"), time, time);
}

function liveLock(runtimeRoot: string, token: string) {
  const owner = {
    pid: process.pid,
    hostname: hostname(),
    createdAt: Date.now(),
    token,
  };
  mkdirSync(`${runtimeRoot}.lock`, { recursive: true });
  writeFileSync(
    join(`${runtimeRoot}.lock`, "owner.json"),
    JSON.stringify(owner),
  );
  return owner;
}

describe("SQLite obsolete runtime cleanup", () => {
  it("removes only long-unused, unlocked runtimes created by the installer", async () => {
    const f = await fixture();
    const version = join(f.cacheRoot, VERSION);
    const current = runtime(f.currentRoot, 90);
    const old = runtime(join(version, obsoleteName(1)), 31);
    const oldOtherVersion = runtime(
      join(f.cacheRoot, "13.0.0", obsoleteName(2)),
      400,
    );
    const trash = join(
      version,
      `${obsoleteName(3)}.obsolete-1-${randomUUID()}`,
    );
    mkdirSync(join(trash, "node_modules"), { recursive: true });
    const lockedTrash = join(
      version,
      `${obsoleteName(9)}.obsolete-1-${randomUUID()}`,
    );
    mkdirSync(join(lockedTrash, "node_modules"), { recursive: true });
    liveLock(join(version, obsoleteName(9)), "removing-window");
    const recent = runtime(join(version, obsoleteName(4)), 5);
    const unmarked = runtime(join(version, obsoleteName(5)), null);
    const incomplete = join(version, obsoleteName(6));
    mkdirSync(incomplete);
    writeFileSync(join(incomplete, ".rapidb-last-used"), "");
    const past = new Date(Date.now() - 60 * DAY_MS);
    utimesSync(join(incomplete, ".rapidb-last-used"), past, past);
    const locked = runtime(join(version, obsoleteName(7)), 60);
    const owner = liveLock(locked, "other-window");
    const installing = runtime(join(version, obsoleteName(10)), 60);
    mkdirSync(`${installing}.tmp-${process.pid}-${Date.now()}`);
    const unrelated = runtime(join(version, "my-notes"), 60);
    const outside = runtime(join(f.root, "outside", obsoleteName(8)), 60);
    const linked = join(version, obsoleteName(8));
    symlinkSync(outside, linked, "dir");
    const linkedVersion = join(f.cacheRoot, "12.8.0");
    symlinkSync(dirname(outside), linkedVersion, "dir");

    const removed = await removeObsoleteSQLiteRuntimes();

    expect(removed.sort()).toEqual([old, oldOtherVersion, trash].sort());
    for (const path of [old, oldOtherVersion, trash]) {
      expect(existsSync(path)).toBe(false);
    }
    expect(existsSync(`${old}.lock`)).toBe(false);
    for (const path of [
      current,
      recent,
      unmarked,
      incomplete,
      locked,
      installing,
      unrelated,
      outside,
      linked,
      join(linkedVersion, obsoleteName(8)),
      lockedTrash,
    ]) {
      expect(existsSync(path)).toBe(true);
    }
    expect(existsSync(join(unmarked, ".rapidb-last-used"))).toBe(false);
    expect(
      JSON.parse(readFileSync(join(`${locked}.lock`, "owner.json"), "utf8")),
    ).toEqual(owner);
    expect(f.logs.join("\n")).toContain(`Removing SQLite runtime ${old}`);
  });

  it("restores a runtime whose use was recorded right before it was moved", async () => {
    const f = await fixture();
    const version = join(f.cacheRoot, VERSION);
    const old = runtime(join(version, obsoleteName(1)), 40);
    const actual = (await vi.importActual<typeof import("node:fs")>("node:fs"))
      .renameSync;
    vi.mocked(renameSync).mockImplementation((from, to) => {
      if (String(to).includes(".obsolete-")) {
        const now = new Date();
        utimesSync(join(String(from), ".rapidb-last-used"), now, now);
      }
      actual(from, to);
    });

    expect(await removeObsoleteSQLiteRuntimes()).toEqual([]);
    expect(existsSync(join(old, "runtime.json"))).toBe(true);
    expect(markerAge(old)).toBeLessThan(60_000);
    expect(readdirSync(version).sort()).toEqual([basename(old)]);
    expect(f.logs.join("\n")).toContain(`Kept SQLite runtime ${old}`);
  });
});

describe("SQLite runtime use recording", () => {
  it("records use of an unmarked runtime under the lock without asking to install", async () => {
    const f = await fixture();
    const packagePath = await installCurrent(f.root);
    rmSync(join(f.currentRoot, ".rapidb-last-used"));
    const allowInstall = vi.fn(() => false);
    reconfigure(f.root, allowInstall);
    liveLock(f.currentRoot, "cleanup-window");

    const ensured = ensureSQLiteRuntimeInstalled();
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(existsSync(join(f.currentRoot, ".rapidb-last-used"))).toBe(false);
    rmSync(`${f.currentRoot}.lock`, { recursive: true, force: true });

    await expect(ensured).resolves.toBe(packagePath);
    expect(markerAge(f.currentRoot)).toBeLessThan(60_000);
    expect(allowInstall).not.toHaveBeenCalled();
    expect(existsSync(`${f.currentRoot}.lock`)).toBe(false);
  });
});
