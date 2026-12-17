import { spawn } from "node:child_process";
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { hostname } from "node:os";
import { basename, dirname, join } from "node:path";
import { gzipSync } from "node:zlib";
import { afterEach, describe, expect, it, vi } from "vitest";
import { formatSQLiteRuntimeLoadErrorMessage } from "../../src/extension/dbDrivers/sqliteRuntime";
import {
  extractSQLitePackage,
  SQLITE_ARCHIVE_LIMITS,
} from "../../src/extension/utils/sqliteArchive";
import {
  SQLITE_ARTIFACTS,
  type SQLiteInstallFile,
  sqlitePackagePlan,
} from "../../src/extension/utils/sqliteArtifactPins";
import {
  configureSQLiteInstaller,
  ensureSQLiteRuntimeInstalled,
  probeInstalledBetterSqlite3Runtime,
  resetSQLiteInstallerForTests,
  type SQLiteInstallProgress,
  SQLiteRuntimeInstallCancelledError,
  SQLiteRuntimeInUseError,
  SQLiteRuntimeUnreadableError,
  setSQLiteHostForTests,
} from "../../src/extension/utils/sqliteInstaller";
import {
  resolveSQLiteNativeTarget,
  SQLITE_NATIVE_TARGETS,
  type SQLiteHostProbe,
  SQLiteUnsupportedTargetError,
} from "../../src/extension/utils/sqliteNativeTarget";
import { createProjectTempDir } from "../runtime/tempDirectories";
import {
  FIXTURE_TARGET,
  gzipTar,
  hostProbe,
  https,
  mockRegistry,
  pinFixturePackage,
  restoreSQLiteArtifacts,
  sha256Hex,
  sha512Integrity,
  TARBALL_URL,
  type TarEntry,
  tar,
  unexpectedDownload,
} from "./sqliteRuntimeFixtures";

vi.mock("node:fs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs")>();
  return {
    ...actual,
    renameSync: vi.fn(actual.renameSync),
    readFileSync: vi.fn(actual.readFileSync),
  };
});

afterEach(() => {
  vi.mocked(renameSync).mockReset();
  vi.mocked(readFileSync).mockReset();
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  resetSQLiteInstallerForTests();
  restoreSQLiteArtifacts();
});

describe("SQLite native target selection", () => {
  it.each([
    ["darwin", "arm64", "darwin-arm64"],
    ["win32", "x64", "win32-x64"],
  ])("maps %s-%s to %s without probing libc", (platform, arch, expected) => {
    const readProcessMaps = vi.fn(() => "");
    expect(
      resolveSQLiteNativeTarget({
        platform: platform as NodeJS.Platform,
        arch,
        readProcessMaps,
      }),
    ).toBe(expected);
    expect(readProcessMaps).not.toHaveBeenCalled();
  });

  it.each([
    "linux-x64",
    "linuxmusl-arm64",
  ])("selects %s when the loaded C library and the process report agree", (target) => {
    expect(resolveSQLiteNativeTarget(hostProbe(target))).toBe(target);
  });

  it.each([
    [
      "glibc loader, report unavailable",
      "/lib/aarch64-linux-gnu/ld-linux-aarch64.so.1",
      undefined,
      "linux-x64",
    ],
    [
      "musl loader, report unavailable",
      "/lib/ld-musl-aarch64.so.1",
      undefined,
      "linuxmusl-x64",
    ],
    [
      "both loaders mapped",
      "/lib/ld-musl-x86_64.so.1\n/lib/x86_64-linux-gnu/libc.so.6",
      undefined,
      null,
    ],
  ])("detects libc for %s", (_name, maps, report, expected) => {
    const resolve = () =>
      resolveSQLiteNativeTarget({
        platform: "linux",
        arch: "x64",
        readProcessMaps: () => {
          if (maps === null) throw new Error("ENOENT");
          return maps;
        },
        glibcVersionRuntime: () => report,
      });
    if (expected === null) {
      expect(resolve).toThrow(/could not reliably determine/);
    } else {
      expect(resolve()).toBe(expected);
    }
  });

  it("fails closed instead of guessing an ambiguous Linux C library", () => {
    expect(() =>
      resolveSQLiteNativeTarget({
        platform: "linux",
        arch: "x64",
        readProcessMaps: () => {
          throw new Error("EACCES");
        },
        glibcVersionRuntime: () => null,
      }),
    ).toThrow(
      /could not reliably determine whether this process uses glibc or musl/,
    );
  });

  it.each([
    ["linux", "ia32"],
    ["freebsd", "x64"],
  ])("rejects unsupported %s-%s with a clear error", (platform, arch) => {
    let error: unknown;
    try {
      resolveSQLiteNativeTarget({
        platform: platform as NodeJS.Platform,
        arch,
        readProcessMaps: () => "/lib/x86_64-linux-gnu/libc.so.6",
        glibcVersionRuntime: () => "2.39",
      });
    } catch (caught) {
      error = caught;
    }
    expect(error).toBeInstanceOf(SQLiteUnsupportedTargetError);
    expect((error as Error).message).toContain(`${platform}-${arch}`);
    expect((error as Error).message).toContain("No binary was downloaded");
  });

  it.skipIf(!["darwin", "linux", "win32"].includes(process.platform))(
    "resolves the current test host to a pinned target",
    () => {
      expect(SQLITE_NATIVE_TARGETS).toContain(resolveSQLiteNativeTarget());
    },
  );
});

async function extractionFixture(entries: TarEntry[], pinnedFiles?: string[]) {
  const root = await createProjectTempDir("sqlite-archive");
  const archivePath = join(root, "package.tgz");
  const data = gzipTar(entries);
  writeFileSync(archivePath, data);
  const contents = new Map<string, Buffer>();
  for (const entry of entries) {
    if ((entry.type ?? "0") === "0" && entry.name.startsWith("package/"))
      contents.set(entry.name.slice(8), Buffer.from(entry.data ?? ""));
  }
  const files: SQLiteInstallFile[] = (
    pinnedFiles ?? ["package.json", "lib/index.js", "prebuilds/linux-x64.node"]
  ).map((path) => {
    const data = contents.get(path) ?? Buffer.from("missing");
    return {
      archivePath: path,
      installPath: path.startsWith("prebuilds/")
        ? "build/Release/better_sqlite3.node"
        : path,
      sha256: sha256Hex(data),
      size: data.length,
    };
  });
  return {
    root,
    archivePath,
    data,
    files,
    destination: join(root, "extract"),
    extract: (
      overrides: Partial<Parameters<typeof extractSQLitePackage>[0]> = {},
    ) =>
      extractSQLitePackage({
        archivePath,
        destination: join(root, "extract"),
        integrity: sha512Integrity(data),
        files,
        ...overrides,
      }),
  };
}

const PACKAGE_ENTRIES: TarEntry[] = [
  { name: "package/package.json", data: '{"name":"better-sqlite3"}' },
  { name: "package/lib/index.js", data: "module.exports = 1;" },
  { name: "package/prebuilds/linux-x64.node", data: "linux addon" },
];

describe("SQLite package archive extraction", () => {
  it("checks the pinned digest before decompressing and writes nothing on mismatch", async () => {
    const f = await extractionFixture(PACKAGE_ENTRIES);
    await expect(
      f.extract({ integrity: sha512Integrity(Buffer.from("other")) }),
    ).rejects.toThrow("integrity mismatch");
    await expect(f.extract({ integrity: "" })).rejects.toThrow(
      "Trusted static integrity is required",
    );
    expect(existsSync(f.destination)).toBe(false);
  });

  it("extracts only reviewed files and installs the selected prebuild as the managed binary", async () => {
    const f = await extractionFixture([
      ...PACKAGE_ENTRIES,
      { name: "package/prebuilds/linuxmusl-x64.node", data: "musl addon" },
      { name: "package/src/better_sqlite3.cpp", data: "source" },
      { name: "package/deps/download.sh", data: "#!/bin/sh\nexit 1" },
      { name: "package/binding.gyp", data: "{}" },
    ]);
    await f.extract();
    const listing = (dir: string, prefix = ""): string[] =>
      readdirSync(dir, { withFileTypes: true }).flatMap((entry) =>
        entry.isDirectory()
          ? listing(join(dir, entry.name), `${prefix}${entry.name}/`)
          : [`${prefix}${entry.name}`],
      );
    expect(listing(f.destination).sort()).toEqual(
      [
        "build/Release/better_sqlite3.node",
        "lib/index.js",
        "package.json",
      ].sort(),
    );
    expect(
      readFileSync(
        join(f.destination, "build/Release/better_sqlite3.node"),
        "utf8",
      ),
    ).toBe("linux addon");
    if (process.platform !== "win32")
      expect(statSync(join(f.destination, "lib/index.js")).mode & 0o077).toBe(
        0,
      );
  });

  it("rejects a reviewed file whose SHA-256 differs even if the archive digest was re-pinned", async () => {
    const f = await extractionFixture(PACKAGE_ENTRIES);
    f.files[2] = { ...f.files[2], sha256: sha256Hex("expected addon") };
    await expect(f.extract()).rejects.toThrow(
      "prebuilds/linux-x64.node does not match its reviewed SHA-256 pin",
    );
    f.files[2] = { ...f.files[2], sha256: sha256Hex("linux addon"), size: 999 };
    await expect(f.extract()).rejects.toThrow("reviewed SHA-256 pin");
    expect(existsSync(f.destination)).toBe(false);
  });

  it.each([
    "package/../../escape",
    "/package/lib/index.js",
    "package/con.js",
  ])("rejects unsafe path %j even when it would be skipped", async (name) => {
    const f = await extractionFixture([
      ...PACKAGE_ENTRIES,
      { name, data: "x" },
    ]);
    await expect(f.extract()).rejects.toThrow("Unsafe SQLite archive path");
    expect(existsSync(f.destination)).toBe(false);
  });

  it.each([
    ["symlink", "2", "../../outside"],
    ["hard link", "1", "package/lib/index.js"],
  ])("rejects a %s entry", async (_name, type, linkname) => {
    const f = await extractionFixture([
      ...PACKAGE_ENTRIES,
      { name: "package/lib/linked.js", type, linkname },
    ]);
    await expect(f.extract()).rejects.toThrow(
      /Unsupported SQLite archive entry type|links are not allowed/,
    );
    expect(existsSync(f.destination)).toBe(false);
  });

  it.each([
    ["a root-level file", [{ name: "evil.js", data: "x" }]],
    [
      "a duplicate reviewed path",
      [{ name: "package/lib/index.js", data: "module.exports = 2;" }],
    ],
  ])("rejects %s", async (_name, extra) => {
    const f = await extractionFixture([...PACKAGE_ENTRIES, ...extra]);
    await expect(f.extract()).rejects.toThrow(
      /must contain only package\/|Duplicate or conflicting|Conflicting/,
    );
    expect(existsSync(f.destination)).toBe(false);
  });

  it("rejects truncated payloads before writing", async () => {
    const f = await extractionFixture(PACKAGE_ENTRIES);
    const truncated = gzipSync(
      tar([...PACKAGE_ENTRIES, { name: "package/x", data: "abc", size: 4096 }]),
    );
    writeFileSync(f.archivePath, truncated);
    await expect(
      f.extract({ integrity: sha512Integrity(truncated) }),
    ).rejects.toThrow();
    expect(existsSync(f.destination)).toBe(false);
  });

  it.each([
    ["compressed size", { compressedBytes: 64 }, "compressed size limit"],
    ["file size", { fileBytes: 8 }, "file size limit"],
  ])("enforces the %s limit", async (_name, limit, message) => {
    const f = await extractionFixture(PACKAGE_ENTRIES);
    await expect(
      f.extract({ limits: { ...SQLITE_ARCHIVE_LIMITS, ...limit } }),
    ).rejects.toThrow(message);
    expect(existsSync(f.destination)).toBe(false);
  });

  it("does not follow a preexisting symlink inside the destination", async () => {
    const f = await extractionFixture(PACKAGE_ENTRIES);
    const outside = join(f.root, "outside");
    mkdirSync(outside);
    mkdirSync(f.destination);
    symlinkSync(outside, join(f.destination, "lib"), "junction");
    await expect(f.extract()).rejects.toThrow(
      "Unsafe SQLite extraction directory",
    );
    expect(readdirSync(outside)).toEqual([]);
  });
});

async function runtimeFixture({
  allowInstall = () => true,
  target = FIXTURE_TARGET,
}: {
  allowInstall?: () => boolean | Promise<boolean>;
  target?: string;
} = {}) {
  const root = await createProjectTempDir("sqlite-install-security");
  const logs: string[] = [];
  configureSQLiteInstaller({
    storageRoot: join(root, "storage"),
    allowInstall,
    log: (line) => logs.push(line),
  });
  setSQLiteHostForTests({ probe: hostProbe(target) });
  return { root, logs };
}

const INSTALLED_FIXTURE_TREE = [
  ".rapidb-last-used",
  "node_modules/",
  "node_modules/better-sqlite3/",
  "node_modules/better-sqlite3/LICENSE",
  "node_modules/better-sqlite3/build/",
  "node_modules/better-sqlite3/build/Release/",
  "node_modules/better-sqlite3/build/Release/better_sqlite3.node",
  "node_modules/better-sqlite3/lib/",
  "node_modules/better-sqlite3/lib/index.js",
  "node_modules/better-sqlite3/package.json",
  "runtime.json",
];

function runtimeTree(root: string, prefix = ""): string[] {
  return readdirSync(join(root, prefix))
    .sort()
    .flatMap((name) => {
      const path = `${prefix}${name}`;
      return lstatSync(join(root, path)).isDirectory()
        ? [`${path}/`, ...runtimeTree(root, `${path}/`)]
        : [path];
    });
}

function installedPaths() {
  const probe = probeInstalledBetterSqlite3Runtime();
  const packagePath = probe.installedPackagePath as string;
  return {
    packagePath,
    binaryPath: probe.installedBinaryPath as string,
    runtimeRoot: dirname(dirname(packagePath)),
  };
}

describe("SQLite runtime installer", () => {
  it.each([
    false,
    true,
  ])("downloads the pinned npm tarball once, only after authorization (%s)", async (authorized) => {
    const allowInstall = vi.fn(() => authorized);
    const f = await runtimeFixture({ allowInstall });
    const pkg = pinFixturePackage();
    const urls = mockRegistry(() => ({ data: pkg.data }));
    const paths = installedPaths();
    expect(paths.runtimeRoot).toMatch(
      new RegExp(
        `sqlite-runtime[\\\\/]better-sqlite3[\\\\/]${SQLITE_ARTIFACTS.betterSqlite3Version.replaceAll(".", "\\.")}[\\\\/]${FIXTURE_TARGET}-pins-v6-[0-9a-f]{16}$`,
      ),
    );
    if (authorized) {
      const installed = await ensureSQLiteRuntimeInstalled();
      expect(installed).toBe(paths.packagePath);
      expect(readFileSync(paths.binaryPath, "utf8")).toBe("fixture addon");
      expect(urls).toEqual([TARBALL_URL]);
      expect(
        JSON.parse(
          readFileSync(join(paths.runtimeRoot, "runtime.json"), "utf8"),
        ),
      ).toMatchObject({
        schemaVersion: 3,
        betterSqlite3Version: SQLITE_ARTIFACTS.betterSqlite3Version,
        target: FIXTURE_TARGET,
        nodeApiVersion: SQLITE_ARTIFACTS.nodeApiVersion,
      });
      expect(readdirSync(dirname(paths.runtimeRoot))).toEqual([
        `${FIXTURE_TARGET}-${paths.runtimeRoot.split(`${FIXTURE_TARGET}-`).pop()}`,
      ]);
      await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(installed);
      expect(urls).toHaveLength(1);
      expect(f.logs.join("\n")).toContain(
        `Downloading better-sqlite3 ${SQLITE_ARTIFACTS.betterSqlite3Version}`,
      );
    } else {
      await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
        "SQLite runtime installation was not authorized",
      );
      expect(urls).toEqual([]);
      expect(existsSync(paths.runtimeRoot)).toBe(false);
    }
    expect(allowInstall).toHaveBeenCalledOnce();
  });

  it("reuses an installed runtime in a new window without network or a prompt", async () => {
    const f = await runtimeFixture();
    const pkg = pinFixturePackage();
    mockRegistry(() => ({ data: pkg.data }));
    const installed = await ensureSQLiteRuntimeInstalled();
    vi.restoreAllMocks();

    resetSQLiteInstallerForTests();
    const allowInstall = vi.fn(() => true);
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall,
    });
    setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
    const urls = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(installed);
    expect(urls).toEqual([]);
    expect(allowInstall).not.toHaveBeenCalled();
  });

  it("ignores npm registry, mirror and proxy environment variables", async () => {
    await runtimeFixture();
    const pkg = pinFixturePackage();
    for (const name of [
      "npm_config_registry",
      "NPM_CONFIG_REGISTRY",
      "npm_config_better_sqlite3_binary_host",
      "npm_config_proxy",
      "npm_config_https_proxy",
      "npm_config_noproxy",
      "HTTPS_PROXY",
      "https_proxy",
      "HTTP_PROXY",
    ])
      vi.stubEnv(name, "https://evil.invalid:8080/");
    vi.stubEnv("npm_config_strict_ssl", "false");
    vi.stubEnv("NODE_TLS_REJECT_UNAUTHORIZED", "1");
    const urls = mockRegistry(() => ({ data: pkg.data }));
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBeTruthy();
    expect(urls).toEqual([TARBALL_URL]);
    const calls = vi.mocked(https.get).mock.calls as unknown[][];
    expect(calls).toHaveLength(1);
    expect(calls[0]).toHaveLength(2);
    expect(calls[0][0]).toBe(TARBALL_URL);
    expect(typeof calls[0][1]).toBe("function");
  });

  it("explains that installation is disabled in an untrusted workspace and how to allow it", async () => {
    const allowInstall = vi.fn(() => true);
    const f = await runtimeFixture({ allowInstall });
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall,
      isTrusted: () => false,
    });
    const urls = mockRegistry(unexpectedDownload);
    const error = await ensureSQLiteRuntimeInstalled().catch((e) => e);
    expect(error).toBeInstanceOf(Error);
    expect(error.message).toMatch(/not trusted \(Restricted Mode\)/);
    expect(error.message).toContain("Manage Workspace Trust");
    expect(error.message).not.toContain("was not authorized");
    expect(allowInstall).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
  });

  it.each([
    ["freebsd-x64", { platform: "freebsd" as NodeJS.Platform, arch: "x64" }],
  ])("refuses %s before asking or downloading", async (_name, probe) => {
    const allowInstall = vi.fn(() => true);
    await runtimeFixture({ allowInstall });
    setSQLiteHostForTests({ probe });
    const urls = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      /SQLite is not available on .*No binary was downloaded/,
    );
    expect(allowInstall).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
    expect(probeInstalledBetterSqlite3Runtime()).toMatchObject({
      target: expect.stringContaining("unsupported"),
      installedPackagePath: null,
    });
  });

  it.each([
    "9",
  ])("refuses a host with Node-API %j before asking or downloading", async (napi) => {
    const allowInstall = vi.fn(() => true);
    await runtimeFixture({ allowInstall });
    setSQLiteHostForTests({
      probe: hostProbe(FIXTURE_TARGET),
      nodeApiVersion: napi,
    });
    const urls = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      `SQLite requires Node-API ${SQLITE_ARTIFACTS.nodeApiVersion}`,
    );
    expect(allowInstall).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
  });

  it.each([
    [
      "a non-registry tarball URL",
      () => {
        SQLITE_ARTIFACTS.tarball.url =
          "https://evil.invalid/better-sqlite3.tgz";
      },
    ],
    [
      "a weak tarball digest",
      () => {
        SQLITE_ARTIFACTS.tarball.integrity = `sha1-${Buffer.alloc(20).toString("base64")}`;
      },
    ],
  ])("refuses a manifest with %s without downloading", async (_name, mutate) => {
    await runtimeFixture();
    mutate();
    const urls = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      /manifest|refusing to install/,
    );
    expect(urls).toEqual([]);
  });

  it("rejects same-size tarball substitution before extraction or publication", async () => {
    await runtimeFixture();
    const pkg = pinFixturePackage();
    const altered = Buffer.from(pkg.data);
    altered[altered.length - 1] ^= 1;
    const urls = mockRegistry(() => ({ data: altered }));
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      "integrity mismatch",
    );
    expect(urls).toHaveLength(1);
    expect(existsSync(installedPaths().runtimeRoot)).toBe(false);
    expect(readdirSync(dirname(installedPaths().runtimeRoot))).toEqual([]);
  });

  it.each([
    [
      "an oversized Content-Length",
      (data: Buffer) => ({
        data,
        headers: { "content-length": String(data.length + 1) },
      }),
      "size limit",
    ],
    ["an HTTP error", () => ({ status: 404 }), "HTTP 404"],
  ])("rejects %s", async (_name, reply, message) => {
    await runtimeFixture();
    const pkg = pinFixturePackage();
    mockRegistry(() => reply(pkg.data));
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(message);
    expect(existsSync(installedPaths().runtimeRoot)).toBe(false);
  });

  it.each([
    "https://evil.invalid/better-sqlite3.tgz",
    "http://registry.npmjs.org/better-sqlite3/-/better-sqlite3.tgz",
  ])("refuses a redirect to %s", async (location) => {
    await runtimeFixture();
    const pkg = pinFixturePackage();
    const urls = mockRegistry((url) =>
      url === TARBALL_URL ? { status: 302, location } : { data: pkg.data },
    );
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      "Refusing untrusted SQLite download host",
    );
    expect(urls).toEqual([TARBALL_URL]);
  });

  it.each([
    "https://registry.npmjs.org/better-sqlite3/-/redirected.tgz",
  ])("follows a redirect that stays on the npm registry over HTTPS (%s)", async (mirror) => {
    await runtimeFixture();
    const pkg = pinFixturePackage();
    const urls = mockRegistry((url) =>
      url === TARBALL_URL
        ? { status: 307, location: mirror }
        : { data: pkg.data },
    );
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBeTruthy();
    expect(urls).toEqual([TARBALL_URL, new URL(mirror).toString()]);
  });

  it.each([
    [
      "a modified binary",
      (paths: ReturnType<typeof installedPaths>) =>
        writeFileSync(paths.binaryPath, "fixture addoN"),
    ],
    [
      "a runtime directory replaced by a symlink",
      (paths: ReturnType<typeof installedPaths>) => {
        const moved = `${paths.runtimeRoot}-moved`;
        renameSync(paths.runtimeRoot, moved);
        symlinkSync(moved, paths.runtimeRoot, "junction");
      },
    ],
  ])("never loads a cache with %s and reinstalls it only after authorization", async (_name, tamper) => {
    const allowInstall = vi.fn(() => true);
    const f = await runtimeFixture({ allowInstall });
    const pkg = pinFixturePackage();
    mockRegistry(() => ({ data: pkg.data }));
    const installed = await ensureSQLiteRuntimeInstalled();
    vi.restoreAllMocks();
    const paths = installedPaths();
    tamper(paths);

    resetSQLiteInstallerForTests();
    const deny = vi.fn(() => false);
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall: deny,
    });
    setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
    const denied = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      "not authorized",
    );
    expect(deny).toHaveBeenCalledOnce();
    expect(denied).toEqual([]);
    vi.restoreAllMocks();

    resetSQLiteInstallerForTests();
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall,
    });
    setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
    const urls = mockRegistry(() => ({ data: pkg.data }));
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(installed);
    expect(urls).toEqual([TARBALL_URL]);
    expect(readFileSync(paths.binaryPath, "utf8")).toBe("fixture addon");
    expect(lstatSync(paths.runtimeRoot).isDirectory()).toBe(true);
    expect(runtimeTree(paths.runtimeRoot)).toEqual(INSTALLED_FIXTURE_TREE);
    expect(
      readdirSync(dirname(paths.runtimeRoot)).filter((entry) =>
        entry.includes(".obsolete-"),
      ),
    ).toEqual([]);
  });
});

async function exitedPid(): Promise<number> {
  const child = spawn(process.execPath, ["-e", ""], { stdio: "ignore" });
  await new Promise((resolvePromise) => child.once("exit", resolvePromise));
  return child.pid as number;
}

function sleep(milliseconds: number) {
  return new Promise((resolvePromise) =>
    setTimeout(resolvePromise, milliseconds),
  );
}

async function lockFixture() {
  const f = await runtimeFixture();
  const { runtimeRoot } = installedPaths();
  const lockRoot = `${runtimeRoot}.lock`;
  const pkg = pinFixturePackage({ binary: "fresh" });
  return { ...f, runtimeRoot, lockRoot, data: pkg.data };
}

function writeLock(
  lockRoot: string,
  owner: { pid: number; hostname: string; createdAt: number; token: string },
) {
  mkdirSync(lockRoot, { recursive: true });
  writeFileSync(join(lockRoot, "owner.json"), JSON.stringify(owner));
}

async function actualRenameSync() {
  return (await vi.importActual<typeof import("node:fs")>("node:fs"))
    .renameSync;
}

describe("SQLite runtime installation lock recovery", () => {
  it("reclaims a lock left by a process that no longer exists", async () => {
    const f = await lockFixture();
    writeLock(f.lockRoot, {
      pid: await exitedPid(),
      hostname: hostname(),
      createdAt: Date.now(),
      token: "crashed",
    });
    const urls = mockRegistry(() => ({ data: f.data }));
    const started = Date.now();
    const installed = await ensureSQLiteRuntimeInstalled();
    expect(Date.now() - started).toBeLessThan(5_000);
    expect(urls).toHaveLength(1);
    expect(
      readFileSync(
        join(installed as string, "build/Release/better_sqlite3.node"),
        "utf8",
      ),
    ).toBe("fresh");
    expect(existsSync(f.lockRoot)).toBe(false);
  });

  it("asks for installation consent once for concurrent first-time connects", async () => {
    const f = await lockFixture();
    let approve: (value: boolean) => void = () => {};
    const allowInstall = vi.fn(
      () =>
        new Promise<boolean>((resolvePromise) => {
          approve = resolvePromise;
        }),
    );
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall,
    });
    const urls = mockRegistry(() => ({ data: f.data }));
    const first = ensureSQLiteRuntimeInstalled();
    const second = ensureSQLiteRuntimeInstalled();
    await sleep(50);
    approve(true);
    const [firstPath, secondPath] = await Promise.all([first, second]);
    expect(allowInstall).toHaveBeenCalledTimes(1);
    expect(urls).toHaveLength(1);
    expect(secondPath).toBe(firstPath);
  });

  it("publishes atomically: a failed download leaves neither a runtime nor a staging directory", async () => {
    const f = await lockFixture();
    mockRegistry(() => ({ status: 503 }));
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow("HTTP 503");
    expect(readdirSync(dirname(f.runtimeRoot))).toEqual([]);
  });
});

function glibcHost(
  target: string,
  glibc: string | null | undefined,
  libstdcxx?: string,
): SQLiteHostProbe {
  const base = hostProbe(target);
  return {
    ...base,
    readProcessMaps: () =>
      `7f00-7f01 r-xp 0 0:0 0 /usr/lib/x86_64-linux-gnu/libc.so.6\n${
        libstdcxx
          ? `7f02-7f03 r-xp 0 0:0 0 /usr/lib/x86_64-linux-gnu/libstdc++.so.${libstdcxx}\n`
          : ""
      }`,
    glibcVersionRuntime: () => glibc,
  };
}

describe("SQLite Linux C/C++ runtime requirements", () => {
  it.each([
    ["linux-x64", "2.31"],
  ] as const)("refuses %s with glibc %s before asking or downloading", async (target, glibc) => {
    const allowInstall = vi.fn(() => true);
    const f = await runtimeFixture({ allowInstall, target });
    setSQLiteHostForTests({ probe: glibcHost(target, glibc) });
    const urls = mockRegistry(unexpectedDownload);
    const error = await ensureSQLiteRuntimeInstalled().catch((e) => e);
    expect(error).toBeInstanceOf(SQLiteUnsupportedTargetError);
    expect(error.message).toContain(
      `SQLite runtime requires glibc 2.34 or newer (found ${glibc})`,
    );
    expect(error.message).toContain("Ubuntu 20.04");
    expect(error.message).toContain("GLIBCXX_3.4.29");
    expect(error.message).toContain("No binary was downloaded");
    expect(allowInstall).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
    expect(existsSync(join(f.root, "storage", "sqlite-runtime"))).toBe(false);
  });

  it.each(["2.34"])("installs on glibc %s", async (glibc) => {
    const allowInstall = vi.fn(() => true);
    await runtimeFixture({ allowInstall });
    setSQLiteHostForTests({
      probe: glibcHost(FIXTURE_TARGET, glibc, "6.0.30"),
    });
    const pkg = pinFixturePackage();
    const urls = mockRegistry(() => ({ data: pkg.data }));
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(
      installedPaths().packagePath,
    );
    expect(urls).toEqual([TARBALL_URL]);
  });

  it.each([
    ["a word", "unknown"],
  ])("fails closed on a glibc host with %s", async (_name, glibc) => {
    const allowInstall = vi.fn(() => true);
    await runtimeFixture({ allowInstall });
    setSQLiteHostForTests({ probe: glibcHost(FIXTURE_TARGET, glibc) });
    const urls = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      /requires glibc 2\.34 or newer, but RapiDB could not determine the glibc version.*No binary was downloaded/,
    );
    expect(allowInstall).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
  });

  it("refuses a process that already loaded an older libstdc++", async () => {
    const allowInstall = vi.fn(() => true);
    await runtimeFixture({ allowInstall });
    setSQLiteHostForTests({
      probe: glibcHost(FIXTURE_TARGET, "2.35", "6.0.28"),
    });
    const urls = mockRegistry(unexpectedDownload);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      "SQLite runtime requires libstdc++ with GLIBCXX_3.4.29 or newer (found GLIBCXX_3.4.28)",
    );
    expect(allowInstall).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
  });

  it("does not apply glibc requirements to musl, macOS or Windows", async () => {
    for (const target of ["linuxmusl-x64", "darwin-arm64", "win32-x64"]) {
      expect(sqlitePackagePlan(target as never).libraryRequirements).toEqual(
        {},
      );
    }
    expect(sqlitePackagePlan("linux-arm64").libraryRequirements).toEqual({
      minGlibc: "2.34",
      minGlibcxx: "3.4.29",
    });
  });

  it.each([
    "Error: /lib/x86_64-linux-gnu/libc.so.6: version `GLIBC_2.34' not found (required by /x/better_sqlite3.node)",
  ])("explains the glibc/libstdc++ requirement when loading fails with %j", (message) => {
    const formatted = formatSQLiteRuntimeLoadErrorMessage(
      new Error(message),
      [],
      null,
    );
    expect(formatted).toContain("requires glibc 2.34 or newer");
    expect(formatted).toContain("GLIBCXX_3.4.29");
    expect(formatted).toContain("Debian 10 and 11");
    expect(formatted).toContain(message);
  });
});

describe("SQLite runtime replacement", () => {
  async function installed() {
    const allowInstall = vi.fn(() => true);
    const f = await runtimeFixture({ allowInstall });
    const pkg = pinFixturePackage();
    mockRegistry(() => ({ data: pkg.data }));
    const packagePath = await ensureSQLiteRuntimeInstalled();
    vi.restoreAllMocks();
    resetSQLiteInstallerForTests();
    const prompt = vi.fn(() => true);
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall: prompt,
      log: (line) => f.logs.push(line),
    });
    setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
    return { ...f, pkg, packagePath, prompt, paths: installedPaths() };
  }

  it.each([
    "EBUSY",
  ])("treats %s while reading the runtime as temporary: no prompt, no replacement", async (code) => {
    const f = await installed();
    const actual = (await vi.importActual<typeof import("node:fs")>("node:fs"))
      .readFileSync;
    vi.mocked(readFileSync).mockImplementation(((
      path: Parameters<typeof actual>[0],
      ...rest: unknown[]
    ) => {
      if (String(path) === f.paths.binaryPath)
        throw Object.assign(new Error(`${code}: busy`), { code });
      return (actual as (...args: unknown[]) => unknown)(path, ...rest);
    }) as typeof readFileSync);
    const urls = mockRegistry(unexpectedDownload);

    const error = await ensureSQLiteRuntimeInstalled().catch((e) => e);
    expect(error).toBeInstanceOf(SQLiteRuntimeUnreadableError);
    expect(error.message).toContain(`could not be read right now (${code})`);
    expect(f.prompt).not.toHaveBeenCalled();
    expect(urls).toEqual([]);
    expect(runtimeTree(f.paths.runtimeRoot)).toEqual(INSTALLED_FIXTURE_TREE);
    expect(readdirSync(dirname(f.paths.runtimeRoot))).toEqual([
      basename(f.paths.runtimeRoot),
    ]);

    vi.mocked(readFileSync).mockReset();
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(f.packagePath);
    expect(urls).toEqual([]);
  });

  it("keeps a damaged runtime intact and explains why when it cannot be moved aside", async () => {
    const f = await installed();
    writeFileSync(f.paths.binaryPath, "tampered");
    const actual = await actualRenameSync();
    vi.mocked(renameSync).mockImplementation((from, to) => {
      if (String(to).includes(".obsolete-"))
        throw Object.assign(new Error("in use"), { code: "EPERM" });
      actual(from, to);
    });
    const urls = mockRegistry(unexpectedDownload);

    const error = await ensureSQLiteRuntimeInstalled().catch((e) => e);
    expect(error).toBeInstanceOf(SQLiteRuntimeInUseError);
    expect(error.message).toContain(
      "Close SQLite connections in other VS Code windows",
    );
    expect(f.prompt).toHaveBeenCalledOnce();
    expect(urls).toEqual([]);
    expect(runtimeTree(f.paths.runtimeRoot)).toEqual(INSTALLED_FIXTURE_TREE);
    expect(readFileSync(f.paths.binaryPath, "utf8")).toBe("tampered");
    expect(readdirSync(dirname(f.paths.runtimeRoot))).toEqual([
      basename(f.paths.runtimeRoot),
    ]);
  });

  it("moves a damaged runtime aside atomically before replacing it", async () => {
    const f = await installed();
    writeFileSync(f.paths.binaryPath, "tampered");
    const urls = mockRegistry(() => ({ data: f.pkg.data }));
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(f.packagePath);
    expect(urls).toEqual([TARBALL_URL]);
    expect(
      vi
        .mocked(renameSync)
        .mock.calls.some(
          ([from, to]) =>
            from === f.paths.runtimeRoot &&
            new RegExp(
              `^${basename(f.paths.runtimeRoot)}\\.obsolete-${process.pid}-[0-9a-f-]{36}$`,
            ).test(basename(String(to))),
        ),
    ).toBe(true);
    expect(readFileSync(f.paths.binaryPath, "utf8")).toBe("fixture addon");
    expect(f.logs.join("\n")).toContain("it failed verification");
  });
});

describe("SQLite runtime download progress and cancellation", () => {
  function progressController() {
    const reports: [number, number][] = [];
    let controller = new AbortController();
    const calls = { count: 0 };
    const withInstallProgress = <T>(
      task: (progress: SQLiteInstallProgress) => Promise<T>,
    ): Promise<T> => {
      calls.count += 1;
      controller = new AbortController();
      return task({
        signal: controller.signal,
        report: (received, total) => reports.push([received, total]),
      });
    };
    return {
      reports,
      calls,
      withInstallProgress,
      cancel: () => controller.abort(),
    };
  }

  it("reports progress by bytes for an installation", async () => {
    const f = await runtimeFixture();
    const progress = progressController();
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      withInstallProgress: progress.withInstallProgress,
    });
    const pkg = pinFixturePackage();
    mockRegistry(() => ({ data: pkg.data }));
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBeTruthy();
    expect(progress.calls.count).toBe(1);
    expect(progress.reports.at(-1)).toEqual([pkg.data.length, pkg.data.length]);
  });

  it("aborts the download on explicit cancellation, cleans up and allows a retry", async () => {
    const f = await runtimeFixture();
    const progress = progressController();
    configureSQLiteInstaller({
      storageRoot: join(f.root, "storage"),
      allowInstall: () => true,
      withInstallProgress: progress.withInstallProgress,
    });
    const pkg = pinFixturePackage();
    mockRegistry(() => ({ data: pkg.data }), 200);
    const { runtimeRoot } = installedPaths();

    const first = ensureSQLiteRuntimeInstalled();
    const second = ensureSQLiteRuntimeInstalled();
    await sleep(50);
    expect(existsSync(`${runtimeRoot}.lock`)).toBe(true);
    progress.cancel();
    await expect(first).rejects.toBeInstanceOf(
      SQLiteRuntimeInstallCancelledError,
    );
    await expect(second).rejects.toThrow("download was cancelled");
    await sleep(250);
    expect(readdirSync(dirname(runtimeRoot))).toEqual([]);

    vi.restoreAllMocks();
    const urls = mockRegistry(() => ({ data: pkg.data }));
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(
      installedPaths().packagePath,
    );
    expect(urls).toEqual([TARBALL_URL]);
    expect(progress.calls.count).toBe(2);
  });
});
