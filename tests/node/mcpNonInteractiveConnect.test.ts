import { existsSync, renameSync } from "node:fs";
import { dirname, join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  DEFAULT_DRIVER_ENTITY_MANIFEST,
  type IDBDriver,
} from "../../src/extension/dbDrivers/types";
import {
  type McpConnectionManager,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import {
  configureSQLiteInstaller,
  ensureSQLiteRuntimeInstalled,
  resetSQLiteInstallerForTests,
  setSQLiteHostForTests,
  sqliteRuntimeInstallNeedsConsent,
} from "../../src/extension/utils/sqliteInstaller";
import { createProjectTempDir } from "../runtime/tempDirectories";
import {
  FIXTURE_TARGET,
  hostProbe,
  mockRegistry,
  pinFixturePackage,
  restoreSQLiteArtifacts,
} from "./sqliteRuntimeFixtures";

vi.mock("vscode", () => ({}));

afterEach(() => {
  vi.restoreAllMocks();
  resetSQLiteInstallerForTests();
  restoreSQLiteArtifacts();
});

// The installer exactly as the extension configures it, with the consent
// dialog replaced by a spy that would decline.
async function configureInstaller() {
  const root = await createProjectTempDir("mcp-non-interactive");
  const storageRoot = join(root, "storage");
  const allowInstall = vi.fn(() => false);
  const withInstallProgress = vi.fn();
  const configure = () => {
    configureSQLiteInstaller({
      storageRoot,
      allowInstall,
      isTrusted: () => true,
      withInstallProgress,
    });
    setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
  };
  configure();
  return { storageRoot, allowInstall, withInstallProgress, configure };
}

async function installRuntime(installer: {
  storageRoot: string;
  configure(): void;
}): Promise<string> {
  configureSQLiteInstaller({
    storageRoot: installer.storageRoot,
    allowInstall: () => true,
  });
  setSQLiteHostForTests({ probe: hostProbe(FIXTURE_TARGET) });
  const pkg = pinFixturePackage();
  mockRegistry(() => ({ data: pkg.data }));
  const packagePath = await ensureSQLiteRuntimeInstalled();
  vi.restoreAllMocks();
  resetSQLiteInstallerForTests();
  installer.configure();
  return packagePath as string;
}

function createTools(connections: ConnectionConfig[]) {
  const connected = new Set<string>();
  const driver = {
    listDatabases: vi.fn(async () => [{ name: "main", schemas: [] }]),
    connect: vi.fn(async () => undefined),
    isConnected: () => true,
    disconnect: vi.fn(async () => undefined),
  };
  // Stands in for the SQLite process MCP would start for itself.
  const createSqliteDriver = vi.fn(() => driver as unknown as IDBDriver);
  const find = (id: string) => connections.find((entry) => entry.id === id);
  const manager = {
    getConnections: () => connections,
    isConnectionExposedToMcp: (config: ConnectionConfig | undefined) =>
      config?.mcpAccess === "readOnly",
    getConnection: find,
    isConnected: (id: string) => connected.has(id),
    connectTo: vi.fn(async (id: string) => {
      connected.add(id);
    }),
    getDriver: (id: string) =>
      connected.has(id) ? (driver as unknown as IDBDriver) : undefined,
    getDriverForQuery: vi.fn(async (id: string) => {
      connected.add(id);
      return driver as unknown as IDBDriver;
    }),
    getQueryTargetSessionKey: (id: string) => `key:${id}`,
    getAutomaticReconnectBlockReason: () => undefined,
    getDriverCapabilities: () => undefined,
    getDriverEntityManifest: () => DEFAULT_DRIVER_ENTITY_MANIFEST,
    getConnectionDiagnosticContext: find,
  };
  return {
    tools: new McpToolService({
      connectionManager: manager as unknown as McpConnectionManager,
      createSqliteDriver,
    }),
    manager,
    connected,
    createSqliteDriver,
  };
}

const sqlite: ConnectionConfig = {
  id: "sqlite-1",
  name: "Local file",
  type: "sqlite",
  filePath: "/data/app.db",
  mcpAccess: "readOnly",
};
const postgres: ConnectionConfig = {
  id: "pg-1",
  name: "Orders",
  type: "pg",
  host: "localhost",
  mcpAccess: "readOnly",
};

describe("SQLite runtime consent probe", () => {
  it("reports no prompt when the installer is not configured", () => {
    expect(sqliteRuntimeInstallNeedsConsent()).toBe(false);
  });

  it("reports a pending prompt without asking, installing or creating anything", async () => {
    const installer = await configureInstaller();

    expect(sqliteRuntimeInstallNeedsConsent()).toBe(true);
    expect(sqliteRuntimeInstallNeedsConsent()).toBe(true);

    expect(installer.allowInstall).not.toHaveBeenCalled();
    expect(installer.withInstallProgress).not.toHaveBeenCalled();
    expect(existsSync(installer.storageRoot)).toBe(false);
  });

  it("agrees with the installer about when the consent dialog is raised", async () => {
    const installer = await configureInstaller();

    expect(sqliteRuntimeInstallNeedsConsent()).toBe(true);
    await expect(ensureSQLiteRuntimeInstalled()).rejects.toThrow(
      /not authorized/,
    );
    expect(installer.allowInstall).toHaveBeenCalledTimes(1);

    const packagePath = await installRuntime(installer);
    installer.allowInstall.mockClear();

    expect(sqliteRuntimeInstallNeedsConsent()).toBe(false);
    await expect(ensureSQLiteRuntimeInstalled()).resolves.toBe(packagePath);
    expect(installer.allowInstall).not.toHaveBeenCalled();

    const runtimeRoot = dirname(dirname(packagePath));
    renameSync(runtimeRoot, `${runtimeRoot}.moved`);
    expect(sqliteRuntimeInstallNeedsConsent()).toBe(true);
  });

  it("reports no prompt on a host the runtime cannot run on", async () => {
    await configureInstaller();
    setSQLiteHostForTests({ probe: null, nodeApiVersion: "1" });

    // Connecting fails with an explanation there; nothing is offered.
    expect(sqliteRuntimeInstallNeedsConsent()).toBe(false);
  });
});

describe("MCP calls and the SQLite runtime consent dialog", () => {
  it("refuses to open a SQLite connection while the runtime download needs consent", async () => {
    const installer = await configureInstaller();
    const { tools, manager, createSqliteDriver } = createTools([sqlite]);

    const outcome = await tools.listDatabases({ connectionId: sqlite.id });

    expect(outcome.isError).toBe(true);
    expect(JSON.parse(outcome.text)).toEqual({
      error:
        'Connection "Local file" has to be opened in RapiDB once by hand before MCP can use it: the SQLite runtime is not installed yet, and downloading it needs your confirmation.',
    });
    expect(manager.connectTo).not.toHaveBeenCalled();
    expect(manager.getDriverForQuery).not.toHaveBeenCalled();
    expect(createSqliteDriver).not.toHaveBeenCalled();
    expect(installer.allowInstall).not.toHaveBeenCalled();
    expect(installer.withInstallProgress).not.toHaveBeenCalled();
  });

  it("opens the connection once the runtime is installed", async () => {
    const installer = await configureInstaller();
    await installRuntime(installer);
    const { tools, createSqliteDriver } = createTools([sqlite]);

    const outcome = await tools.listDatabases({ connectionId: sqlite.id });

    expect(outcome.isError).toBe(false);
    expect(createSqliteDriver).toHaveBeenCalledOnce();
    expect(installer.allowInstall).not.toHaveBeenCalled();
    await tools.dispose();
  });

  it("refuses an in-memory SQLite connection the same way, unless the user opened it", async () => {
    await configureInstaller();
    const memory = { ...sqlite, filePath: ":memory:" };
    const { tools, manager, connected } = createTools([memory]);

    const closed = await tools.listDatabases({ connectionId: memory.id });
    expect(closed.isError).toBe(true);
    expect(JSON.parse(closed.text).error).toContain("once by hand");
    expect(manager.getDriverForQuery).not.toHaveBeenCalled();

    connected.add(memory.id);
    const opened = await tools.listDatabases({ connectionId: memory.id });
    expect(opened.isError).toBe(false);
  });

  it("does not hold back engines that never ask", async () => {
    const installer = await configureInstaller();
    const { tools, manager } = createTools([postgres]);

    const outcome = await tools.listDatabases({ connectionId: postgres.id });

    expect(outcome.isError).toBe(false);
    expect(manager.getDriverForQuery).toHaveBeenCalledOnce();
    expect(installer.allowInstall).not.toHaveBeenCalled();
  });
});
