import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import {
  type SQLitePrivateReads,
  SQLiteWorkerClient,
} from "../../src/extension/dbDrivers/sqliteWorkerClient";
import {
  createDriverTimeoutSettingsSnapshot,
  createTimeoutAwareDriver,
} from "../../src/extension/dbDrivers/timeout";
import { TABLE_PROJECTION } from "../../src/extension/dbDrivers/types";
import {
  configureSQLiteInstaller,
  probeInstalledBetterSqlite3Runtime,
  resetSQLiteInstallerForTests,
} from "../../src/extension/utils/sqliteInstaller";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { createProjectTempDir } from "../runtime/tempDirectories";

const installerOverride = vi.hoisted(() => ({
  install: undefined as Promise<string | null> | undefined,
}));

vi.mock("../../src/extension/utils/sqliteInstaller", async (importOriginal) => {
  const actual =
    await importOriginal<
      typeof import("../../src/extension/utils/sqliteInstaller")
    >();
  return {
    ...actual,
    ensureSQLiteRuntimeInstalled: () =>
      installerOverride.install ?? actual.ensureSQLiteRuntimeInstalled(),
  };
});

const clients = new Set<SQLiteWorkerClient>();

afterEach(async () => {
  await Promise.all(Array.from(clients, (client) => client.close()));
  clients.clear();
  installerOverride.install = undefined;
  resetSQLiteInstallerForTests();
  vi.unstubAllEnvs();
});

async function startClient(privateReads?: SQLitePrivateReads): Promise<{
  client: SQLiteWorkerClient;
  config: ConnectionConfig;
  logPath: string;
}> {
  const directory = await createProjectTempDir("sqlite-worker-client");
  const workerPath = join(directory, "fakeSqliteWorker.cjs");
  const logPath = join(directory, "requests.jsonl");
  await writeFile(
    workerPath,
    `const fs = require("node:fs");
const logPath = process.env.RAPIDB_SQLITE_WORKER_TEST_LOG;
process.on("message", (request) => {
  const sql = request.args && request.args[0];
  fs.appendFileSync(logPath, JSON.stringify({ pid: process.pid, method: request.method, sql, runtimeTargets: request.runtimeTargets }) + "\\n");
  if (request.method === "connect") {
    if (request.requireWal) {
      process.send({ id: request.id, error: { name: "Error", message: "no longer in WAL mode" } });
      return;
    }
    process.send({ id: request.id, value: "connected" });
    return;
  }
  if (sql === "HOLD" || (typeof sql === "string" && sql.startsWith("INSERT"))) return;
  if (sql === "ROLLBACK_FAILURE") {
    process.send({ id: request.id, error: { name: "SQLiteRollbackFailure", message: "SQLite operation and rollback both failed" } });
    return;
  }
  if (sql === "DELAY") {
    setTimeout(() => process.send({ id: request.id, value: sql }), 180);
    return;
  }
  if (sql === "EXPIRED_IN_WORKER") {
    process.send({ id: request.id, error: { name: "MutationNotExecutedError", message: "SQLite operation deadline exceeded before it started.", executionState: "not-executed" } });
    return;
  }
  if (sql === "CRASH") process.exit(23);
  process.send({ id: request.id, value: sql ?? "ok" });
});
process.on("disconnect", () => process.exit(0));
`,
    "utf8",
  );
  vi.stubEnv("RAPIDB_SQLITE_WORKER_PATH", workerPath);
  vi.stubEnv("RAPIDB_SQLITE_WORKER_TEST_LOG", logPath);

  const config: ConnectionConfig = {
    id: "sqlite-worker-client-test",
    name: "SQLite worker client test",
    type: "sqlite",
    filePath: join(directory, "db.sqlite"),
  };
  const client = new SQLiteWorkerClient(privateReads);
  clients.add(client);
  await client.open(config, 2_000);
  return { client, config, logPath };
}

async function requests(logPath: string) {
  const content = await readFile(logPath, "utf8").catch(() => "");
  return content
    .split("\n")
    .filter(Boolean)
    .map(
      (line) =>
        JSON.parse(line) as {
          pid: number;
          method: string;
          sql?: string;
          runtimeTargets?: string[];
        },
    );
}

function rejection<T>(promise: Promise<T>): Promise<Error> {
  return promise.then(
    () => {
      throw new Error("Expected SQLite worker request to reject");
    },
    (error: unknown) => error as Error,
  );
}

function diagnostic(error: Error) {
  return error as Error & {
    code?: string;
    executionState?: string;
    reason?: string;
    method?: string;
  };
}

describe("SQLite worker request queue failures", () => {
  it("forwards the installer-selected target before the development fallback", async () => {
    const directory = await createProjectTempDir("sqlite-worker-managed-path");
    const managedPackagePath = join(directory, "better-sqlite3");
    installerOverride.install = Promise.resolve(managedPackagePath);

    const { logPath } = await startClient();
    expect((await requests(logPath))[0]?.runtimeTargets).toEqual([
      managedPackagePath,
      require.resolve("better-sqlite3"),
    ]);
  });

  it("surfaces install denial for an unverified cache before spawning a worker", async () => {
    const directory = await createProjectTempDir(
      "sqlite-worker-install-denied",
    );
    configureSQLiteInstaller({
      storageRoot: join(directory, ".global-storage"),
      allowInstall: () => false,
    });
    const { installedPackagePath, installedBinaryPath } =
      probeInstalledBetterSqlite3Runtime();
    if (!installedPackagePath || !installedBinaryPath) {
      throw new Error("Could not resolve managed SQLite fixture paths");
    }
    await mkdir(dirname(installedBinaryPath), { recursive: true });
    await writeFile(join(installedPackagePath, "package.json"), "{}");
    await writeFile(installedBinaryPath, "");
    const missingWorker = join(directory, "missingSqliteWorker.cjs");
    vi.stubEnv("RAPIDB_SQLITE_WORKER_PATH", missingWorker);

    const client = new SQLiteWorkerClient();
    clients.add(client);
    const config: ConnectionConfig = {
      id: "sqlite-worker-install-denied",
      name: "SQLite worker install denied",
      type: "sqlite",
      filePath: join(directory, "db.sqlite"),
    };

    const error = await rejection(client.open(config, 2_000));
    expect(error.message).toContain(
      "SQLite runtime installation was not authorized",
    );
    expect(client.connected).toBe(false);
  });

  it("does not count the runtime installation prompt against the connect timeout", async () => {
    const directory = await createProjectTempDir("sqlite-worker-install-slow");
    configureSQLiteInstaller({
      storageRoot: join(directory, ".global-storage"),
      allowInstall: () =>
        new Promise<boolean>((resolve) =>
          setTimeout(() => resolve(false), 300),
        ),
    });

    const client = new SQLiteWorkerClient();
    clients.add(client);
    const config: ConnectionConfig = {
      id: "sqlite-worker-install-slow",
      name: "SQLite worker install slow",
      type: "sqlite",
      filePath: join(directory, "db.sqlite"),
    };

    const error = await rejection(client.open(config, 50));
    expect(error.name).not.toBe("DriverTimeoutError");
    expect(error.message).toContain(
      "SQLite runtime installation was not authorized",
    );
    expect(error.message).not.toContain("connection is closed");
    expect(client.connected).toBe(false);
  });

  it("settles a connect waiting on runtime installation when disconnected, without spawning a worker later", async () => {
    const directory = await createProjectTempDir(
      "sqlite-worker-install-disconnect",
    );
    const workerPath = join(directory, "fakeSqliteWorker.cjs");
    const logPath = join(directory, "requests.jsonl");
    await writeFile(
      workerPath,
      `require("node:fs").appendFileSync(process.env.RAPIDB_SQLITE_WORKER_TEST_LOG, "spawned\\n");
process.on("message", (request) => process.send({ id: request.id, value: "connected" }));
process.on("disconnect", () => process.exit(0));
`,
      "utf8",
    );
    vi.stubEnv("RAPIDB_SQLITE_WORKER_PATH", workerPath);
    vi.stubEnv("RAPIDB_SQLITE_WORKER_TEST_LOG", logPath);
    let finishInstall!: (path: string | null) => void;
    installerOverride.install = new Promise((resolve) => {
      finishInstall = resolve;
    });

    const client = new SQLiteWorkerClient();
    clients.add(client);
    const opening = rejection(
      client.open(
        {
          id: "sqlite-worker-install-disconnect",
          name: "SQLite worker install disconnect",
          type: "sqlite",
          filePath: join(directory, "db.sqlite"),
        },
        2_000,
      ),
    );
    await new Promise((resolve) => setTimeout(resolve, 20));
    await client.close();

    const error = await Promise.race([
      opening,
      new Promise<never>((_, reject) =>
        setTimeout(
          () => reject(new Error("open() still pending after close()")),
          500,
        ),
      ),
    ]);
    expect(error.message).toContain("SQLite connection attempt cancelled");
    expect(client.connected).toBe(false);

    finishInstall(null);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(await readFile(logPath, "utf8").catch(() => "")).toBe("");
    expect(client.connected).toBe(false);
  });

  it("marks a call before opening a connection as NOT_EXECUTED", async () => {
    const client = new SQLiteWorkerClient();
    clients.add(client);
    const error = await rejection(client.call("runTransaction", [[]], 2_000));
    expect(diagnostic(error)).toMatchObject({
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      method: "runTransaction",
      reason: "disconnected",
    });
    expect(error.message).toContain("Use Connect to reconnect explicitly");
  });

  it("does not send mutations after an explicit disconnect", async () => {
    const { client, logPath } = await startClient();
    await client.close();
    const error = await rejection(client.call("runTransaction", [[]], 2_000));
    expect(diagnostic(error)).toMatchObject({
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      reason: "disconnected",
    });
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
      "disconnect",
    ]);
  });

  it("stops the worker after rollback failure instead of reusing an unsafe session", async () => {
    const { client, logPath } = await startClient();
    const active = rejection(client.call("query", ["ROLLBACK_FAILURE"], 2_000));
    const queued = rejection(
      client.call("query", ["UPDATE sample SET value = 2"], 2_000),
    );

    const [activeError, queuedError] = await Promise.all([active, queued]);

    expect(activeError.message).toContain("rollback both failed");
    expect(diagnostic(activeError)).toMatchObject({
      code: "OUTCOME_UNKNOWN",
      executionState: "unknown",
    });
    expect(activeError.message).toContain("connection is closed");
    expect(diagnostic(queuedError)).toMatchObject({
      code: "NOT_EXECUTED",
      reason: "worker-stopped",
      method: "query",
    });
    expect(client.connected).toBe(false);
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
      "query",
    ]);
  });

  it("rejects queued mutations as NOT_EXECUTED when an active request times out, then reconnects in a new worker", async () => {
    const { client, config, logPath } = await startClient();
    const active = rejection(
      client.call("query", ["INSERT INTO sample VALUES (1)"], 200),
    );
    const queued = rejection(
      client.call("query", ["INSERT INTO sample VALUES (2)"], 2_000),
    );

    const activeError = await active;
    const queuedError = await queued;
    expect(activeError.name).toBe("DriverTimeoutError");
    expect(diagnostic(activeError)).toMatchObject({
      code: "OUTCOME_UNKNOWN",
      executionState: "unknown",
    });
    expect(activeError.message).toContain("OUTCOME_UNKNOWN");
    expect(activeError.message).toContain(
      "may have partially or fully persisted",
    );
    expect(activeError.message).toContain("connection is closed");
    expect(diagnostic(queuedError)).toMatchObject({
      name: "SQLiteWorkerNotExecutedError",
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      reason: "worker-stopped",
      method: "query",
    });

    const beforeReconnect = await requests(logPath);
    expect(beforeReconnect.map(({ method }) => method)).toEqual([
      "connect",
      "query",
    ]);
    expect(client.connected).toBe(false);

    const unsentError = await rejection(
      client.call("runTransaction", [[]], 2_000),
    );
    expect(diagnostic(unsentError)).toMatchObject({
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      method: "runTransaction",
    });
    expect(unsentError.message).not.toMatch(/OUTCOME_UNKNOWN|timed out/);
    expect(await requests(logPath)).toEqual(beforeReconnect);

    await client.open(config, 2_000);
    expect(client.sessionLost).toBe(false);
    await expect(client.call("query", ["SELECT 1"], 2_000)).resolves.toBe(
      "SELECT 1",
    );
    const afterReconnect = await requests(logPath);
    expect(afterReconnect.map(({ method }) => method)).toEqual([
      "connect",
      "query",
      "connect",
      "query",
    ]);
    expect(afterReconnect[0]?.pid).not.toBe(afterReconnect[2]?.pid);
  });

  it("expires a queued request at its own earlier deadline without poisoning the active worker", async () => {
    const { client, logPath } = await startClient();
    const active = client.call("query", ["DELAY"], 2_000);
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    let queued: Promise<Error>;
    try {
      queued = rejection(
        client.call(
          "query",
          ["INSERT INTO sample VALUES (2)"],
          2_000,
          undefined,
          undefined,
          now + 35,
        ),
      );
    } finally {
      clock.mockRestore();
    }

    const queueError = diagnostic(await queued);
    expect(queueError).toMatchObject({
      name: "DriverTimeoutError",
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      reason: "expired",
      timeoutMs: 35,
    });
    expect(queueError.message).toContain("expired in the SQLite worker queue");
    await expect(active).resolves.toBe("DELAY");
    expect(client.connected).toBe(true);
    expect((await requests(logPath)).map(({ sql }) => sql)).toEqual([
      undefined,
      "DELAY",
    ]);
  });

  it.each([
    { deadlineMs: 80, timeoutMs: 2_000, message: /timed out at its deadline/ },
    {
      deadlineMs: 2_000,
      timeoutMs: 80,
      message: /timed out after 1 second\(s\)/,
    },
  ])("reports the effective timeout source for active work", async ({
    deadlineMs,
    timeoutMs,
    message,
  }) => {
    const { client } = await startClient();
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    let pending: Promise<Error>;
    try {
      pending = rejection(
        client.call(
          "query",
          ["HOLD"],
          timeoutMs,
          undefined,
          undefined,
          now + deadlineMs,
        ),
      );
    } finally {
      clock.mockRestore();
    }
    const error = await pending;
    expect(error).toMatchObject({
      name: "DriverTimeoutError",
      timeoutMs: Math.min(deadlineMs, timeoutMs),
      code: "OUTCOME_UNKNOWN",
      executionState: "unknown",
      message: expect.stringMatching(message),
    });
    expect(client.connected).toBe(false);
  });

  it.each([
    ["a SELECT of the table reader", { [TABLE_PROJECTION]: "page" }, undefined],
    ["user SQL", {}, "OUTCOME_UNKNOWN"],
  ] as const)("says whether %s may have written when it reaches its time limit", async (_label, marker, code) => {
    const { config } = await startClient();
    const settings = createDriverTimeoutSettingsSnapshot;
    const driver = createTimeoutAwareDriver(
      new SQLiteDriver(config, settings),
      settings,
    );
    await driver.connect();
    try {
      const error = await rejection(
        driver.query("HOLD", [], { ...marker, deadline: Date.now() + 60 }),
      );
      expect(error.message).toMatch(/timed out.*connection is closed/);
      expect(diagnostic(error).code).toBe(code);
      expect(diagnostic(error).executionState).toBe(code && "unknown");
      expect(
        /outcome is unknown|contained a write|may have persisted/.test(
          error.message,
        ),
      ).toBe(code !== undefined);
    } finally {
      await driver.disconnect();
    }
  });

  it("retains the original effective budget after time spent in the queue", async () => {
    const { client, logPath } = await startClient();
    const active = client.call("query", ["DELAY"], 2_000);
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    let queued: Promise<Error>;
    try {
      queued = rejection(
        client.call("query", ["HOLD"], 2_000, undefined, undefined, now + 500),
      );
    } finally {
      clock.mockRestore();
    }
    await expect(active).resolves.toBe("DELAY");
    const error = await queued;
    expect(error).toMatchObject({
      name: "DriverTimeoutError",
      timeoutMs: 500,
      code: "OUTCOME_UNKNOWN",
      executionState: "unknown",
    });
    expect((await requests(logPath)).map(({ sql }) => sql)).toEqual([
      undefined,
      "DELAY",
      "HOLD",
    ]);
  });

  it("reports a zero budget for an already expired deadline without dispatch", async () => {
    const { client, logPath } = await startClient();
    const error = await rejection(
      client.call(
        "query",
        ["HOLD"],
        2_000,
        undefined,
        undefined,
        Date.now() - 10,
      ),
    );
    expect(error).toMatchObject({
      name: "DriverTimeoutError",
      timeoutMs: 0,
      code: "NOT_EXECUTED",
      executionState: "not-executed",
      reason: "expired",
    });
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
    ]);
    expect(client.connected).toBe(true);
  });

  it("keeps a worker-side not-executed rejection as NOT_EXECUTED", async () => {
    const { client } = await startClient();
    const error = await rejection(
      client.call("query", ["EXPIRED_IN_WORKER"], 2_000),
    );
    expect(diagnostic(error)).toMatchObject({
      name: "MutationNotExecutedError",
      code: "NOT_EXECUTED",
      executionState: "not-executed",
    });
    expect(isMutationNotExecutedError(error)).toBe(true);
    expect(client.connected).toBe(true);
  });

  it("reports an unexpected worker exit once, and not a requested close", async () => {
    const { client: crashing } = await startClient();
    const crashed = vi.fn();
    crashing.onDidStopUnexpectedly(crashed);

    await rejection(crashing.call("query", ["CRASH"], 2_000));

    expect(crashed).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        message: expect.stringContaining("process exited"),
      }),
    );

    const { client: closing } = await startClient();
    const closed = vi.fn();
    closing.onDidStopUnexpectedly(closed);
    await closing.close();
    expect(closed).not.toHaveBeenCalled();
  });

  it("keeps an active unknown outcome separate from queued requests when the worker crashes", async () => {
    const { client, logPath } = await startClient();
    const active = rejection(client.call("query", ["CRASH"], 2_000));
    const queued = rejection(
      client.call("query", ["UPDATE sample SET value = 2"], 2_000),
    );

    const [activeError, queuedError] = await Promise.all([active, queued]);
    expect(activeError.message).toContain("process exited");
    expect(diagnostic(activeError).code).toBe("OUTCOME_UNKNOWN");
    expect(diagnostic(queuedError)).toMatchObject({
      code: "NOT_EXECUTED",
      reason: "worker-stopped",
    });
    const unsentError = await rejection(
      client.call("runTransaction", [[]], 2_000),
    );
    expect(diagnostic(unsentError)).toMatchObject({
      code: "NOT_EXECUTED",
      executionState: "not-executed",
    });
    expect(unsentError.message).not.toMatch(/OUTCOME_UNKNOWN|process exited/);
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
      "query",
    ]);
  });

  it("marks queued work NOT_EXECUTED when cancelling the active operation", async () => {
    const { client, logPath } = await startClient();
    const active = rejection(client.call("query", ["HOLD"], 5_000));
    const queued = rejection(
      client.call("query", ["DELETE FROM sample"], 5_000),
    );

    await vi.waitFor(async () =>
      expect((await requests(logPath)).map(({ method }) => method)).toContain(
        "query",
      ),
    );
    await client.cancel({ reason: "manual", operationName: "query" });
    const [activeError, queuedError] = await Promise.all([active, queued]);
    expect(diagnostic(activeError).code).toBe("OUTCOME_UNKNOWN");
    expect(diagnostic(queuedError)).toMatchObject({
      code: "NOT_EXECUTED",
      reason: "cancelled",
    });
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
      "query",
    ]);
  });

  it("rejects queued work as NOT_EXECUTED when disconnect stops an active worker", async () => {
    const { client, logPath } = await startClient();
    const active = rejection(client.call("query", ["HOLD"], 5_000));
    const queued = rejection(
      client.call("query", ["INSERT INTO sample VALUES (3)"], 5_000),
    );

    await vi.waitFor(async () =>
      expect((await requests(logPath)).map(({ method }) => method)).toContain(
        "query",
      ),
    );
    await client.close();
    const [activeError, queuedError] = await Promise.all([active, queued]);
    expect(activeError.message).toContain("SQLite disconnected");
    expect(diagnostic(activeError).code).toBe("OUTCOME_UNKNOWN");
    expect(diagnostic(queuedError)).toMatchObject({
      code: "NOT_EXECUTED",
      reason: "disconnected",
    });
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
      "query",
    ]);
  });
});

describe("SQLite worker of a private read-only handle", () => {
  function read(client: SQLiteWorkerClient, sql: string) {
    const controller = new AbortController();
    const result = client.call(
      "query",
      [sql],
      5_000,
      undefined,
      controller.signal,
      undefined,
      true,
    );
    return { result, abort: () => controller.abort() };
  }

  async function sent(logPath: string, sql: string, times = 1) {
    return vi.waitFor(async () => {
      const found = (await requests(logPath)).filter(
        (entry) => entry.sql === sql,
      );
      expect(found).toHaveLength(times);
      return found[times - 1].pid;
    });
  }

  function expectGone(pid: number) {
    return vi.waitFor(() => expect(() => process.kill(pid, 0)).toThrow());
  }

  it("ends the process of an aborted read and runs the queued reads in a new one", async () => {
    const { client, logPath } = await startClient({ requireWal: () => false });
    const active = read(client, "HOLD");
    const second = read(client, "HOLD");
    const dropped = read(client, "SELECT dropped");
    const kept = read(client, "SELECT kept");
    const errors = [active, second, dropped].map(({ result }) =>
      rejection(result),
    );
    const firstPid = await sent(logPath, "HOLD");

    dropped.abort();
    active.abort();
    active.abort();
    const secondPid = await sent(logPath, "HOLD", 2);
    second.abort();

    await expect(kept.result).resolves.toBe("SELECT kept");
    expect(client.connected).toBe(true);
    expect((await errors[0]).name).toBe("AbortError");
    expect((await errors[1]).name).toBe("AbortError");
    expect(diagnostic(await errors[2])).toMatchObject({
      code: "NOT_EXECUTED",
      reason: "cancelled",
    });
    const log = await requests(logPath);
    expect(log.filter(({ method }) => method === "connect")).toHaveLength(3);
    expect(log.map(({ sql }) => sql)).not.toContain("SELECT dropped");
    const lastPid = await sent(logPath, "SELECT kept");
    expect(new Set([firstPid, secondPid, lastPid]).size).toBe(3);
    await client.close();
    for (const pid of [firstPid, secondPid, lastPid]) await expectGone(pid);
  });

  it("starts no process until one is needed, and none when it is closed first", async () => {
    const { client, logPath } = await startClient({ requireWal: () => false });
    const active = read(client, "HOLD");
    const error = rejection(active.result);
    const pid = await sent(logPath, "HOLD");
    active.abort();
    await error;

    expect(client.running).toBe(false);
    await client.close();

    await expectGone(pid);
    expect((await requests(logPath)).map(({ method }) => method)).toEqual([
      "connect",
      "query",
    ]);
  });

  it.each([
    [
      "the file left WAL mode",
      (): boolean => true,
      async () => undefined,
      "worker-stopped",
    ] as const,
    [
      "the connection is closed meanwhile",
      (): boolean => false,
      (client: SQLiteWorkerClient) => client.close(),
      "disconnected",
    ] as const,
  ])("does not run a queued read when %s", async (_label, requireWal, act, reason) => {
    const { client, logPath } = await startClient({ requireWal });
    const active = read(client, "HOLD");
    const queued = read(client, "SELECT queued");
    const errors = [active, queued].map(({ result }) => rejection(result));
    await sent(logPath, "HOLD");

    active.abort();
    await act(client);

    await errors[0];
    expect(diagnostic(await errors[1])).toMatchObject({
      code: "NOT_EXECUTED",
      reason,
    });
    expect(client.connected).toBe(false);
    expect(client.running).toBe(false);
    expect((await requests(logPath)).map(({ sql }) => sql)).not.toContain(
      "SELECT queued",
    );
  });

  it("keeps the process of the user's own session when a read is aborted", async () => {
    const { client, logPath } = await startClient();
    const active = read(client, "DELAY");
    const queued = read(client, "SELECT queued");
    const error = rejection(active.result);
    await sent(logPath, "DELAY");

    active.abort();

    await error;
    await expect(queued.result).resolves.toBe("SELECT queued");
    expect(new Set((await requests(logPath)).map(({ pid }) => pid)).size).toBe(
      1,
    );
  });
});
