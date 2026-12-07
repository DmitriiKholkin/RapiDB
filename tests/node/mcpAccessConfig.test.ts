import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  connectionSessionKey,
  connectionSessionSettings,
  VSCodeConnectionManagerStore,
} from "../../src/extension/connectionManagerStore";
import { RAPIDB_COMMANDS } from "../../src/shared/commandIds";
import {
  connectionRequestsMcpAccess,
  connectionRequestsMcpWrites,
} from "../../src/shared/connectionConfig";
import { validateConnectionConfig } from "../../src/shared/connectionValidation";
import {
  parseConnectionFormExistingState,
  parseConnectionFormSubmission,
} from "../../src/shared/webviewContracts";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

const getConfiguration = vi.hoisted(() => vi.fn());

vi.mock("vscode", async () => ({
  EventEmitter: (await import("../support/mockVscode")).MockEventEmitter,
  ProgressLocation: { Window: 10 },
  window: {},
  env: {},
  workspace: { getConfiguration, onDidChangeConfiguration: vi.fn() },
  ConfigurationTarget: { Global: 1, Workspace: 2 },
}));

const base: ConnectionConfig = {
  id: "pg-1",
  name: "Orders",
  type: "pg",
  host: "db.internal.example",
  port: 5432,
  database: "orders",
  username: "app",
};

async function createManager() {
  const { ConnectionManager } = await import(
    "../../src/extension/connectionManager"
  );
  const store = new FakeConnectionManagerStore();
  const manager = new ConnectionManager(
    createExtensionContextStub() as never,
    store,
  );
  await manager.saveConnection(base);
  const sessionChanges: string[] = [];
  const disconnects: string[] = [];
  manager.onDidChangeConnectionSession((id) => sessionChanges.push(id));
  manager.onDidDisconnect((id) => disconnects.push(id));
  return { manager, store, sessionChanges, disconnects };
}

describe("mcpAccess connection field", () => {
  it.each([
    ["folder", { defaultValue: [], workspaceFolderValue: [] }, [base]],
    ["policy", { defaultValue: [], policyValue: [] }, []],
    // VS Code can fold policy into the inspected default value.
    ["effective override", { defaultValue: [] }, []],
  ] as const)("does not trust a user list shadowed by a %s", (_label, scopes, effective) => {
    getConfiguration.mockReturnValue({
      get: () => effective,
      inspect: () => ({ globalValue: [base], ...scopes }),
    });
    const store = new VSCodeConnectionManagerStore(
      createExtensionContextStub() as never,
    );
    expect(store.getConnectionsSource()).not.toBe("user");
  });

  it("keeps an unknown-source profile available to the editor without trusting its MCP opt-in", async () => {
    const profile = { ...base, mcpAccess: "readOnly" };
    const context = createExtensionContextStub();
    getConfiguration.mockReturnValue({
      get: () => [profile],
      inspect: () => undefined,
    });
    const store = new VSCodeConnectionManagerStore(context as never);
    expect(store.getConnections()).toEqual([profile]);
    expect(store.getConnectionsSource()).toBe("unknown");
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const manager = new ConnectionManager(context as never, store);
    try {
      expect(manager.getConnection(profile.id)?.mcpAccess).toBe("readOnly");
      expect(
        manager.isConnectionExposedToMcp(manager.getConnection(profile.id)),
      ).toBe(false);
    } finally {
      await manager.dispose();
    }
  });
  it("asks for exposure only with the exact opt-in values", () => {
    expect(connectionRequestsMcpAccess({ mcpAccess: "readOnly" })).toBe(true);
    expect(connectionRequestsMcpAccess({ mcpAccess: "readWrite" })).toBe(true);
    expect(connectionRequestsMcpAccess({ mcpAccess: "none" })).toBe(false);
    expect(connectionRequestsMcpAccess({})).toBe(false);
    expect(connectionRequestsMcpAccess(undefined)).toBe(false);
    for (const value of [
      "readWriteAll",
      "READONLY",
      "readonly",
      "readwrite",
      "READWRITE",
      true,
      1,
      "",
    ]) {
      expect(connectionRequestsMcpAccess({ mcpAccess: value as never })).toBe(
        false,
      );
    }
  });

  it("asks for writes only with readWrite on a connection that is not read-only", () => {
    expect(connectionRequestsMcpWrites({ mcpAccess: "readWrite" })).toBe(true);
    expect(
      connectionRequestsMcpWrites({ mcpAccess: "readWrite", readOnly: false }),
    ).toBe(true);
    expect(
      connectionRequestsMcpWrites({ mcpAccess: "readWrite", readOnly: true }),
    ).toBe(false);
    for (const value of ["readOnly", "none", "readWriteAll", "readwrite"]) {
      expect(connectionRequestsMcpWrites({ mcpAccess: value as never })).toBe(
        false,
      );
    }
    expect(connectionRequestsMcpWrites(undefined)).toBe(false);
  });

  it("allows MCP writes only for user-settings connections that ask for them", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([
      { ...base, mcpAccess: "readWrite" },
      { ...base, id: "pg-2", name: "Reader", mcpAccess: "readOnly" },
      {
        ...base,
        id: "pg-3",
        name: "Locked",
        mcpAccess: "readWrite",
        readOnly: true,
      },
    ]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    const writable = (id: string) =>
      manager.isConnectionWritableByMcp(manager.getConnection(id));

    expect(writable("pg-1")).toBe(true);
    expect(writable("pg-2")).toBe(false);
    expect(writable("pg-3")).toBe(false);
    // A read-only connection that asks for writes is still readable.
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-3")),
    ).toBe(true);
    expect(manager.isConnectionWritableByMcp(undefined)).toBe(false);

    store.setConnectionsSource("workspace");
    store.fireConfigurationChange("rapidb.connections");
    expect(writable("pg-1")).toBe(false);
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-1")),
    ).toBe(false);
    await manager.dispose();
  });

  it("is honoured only for connections stored in user settings", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const optedIn = { ...base, mcpAccess: "readOnly" as const };
    store.setConnections([optedIn, { ...base, id: "pg-2", name: "Plain" }]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    expect(manager.getConnectionsSource()).toBe("user");
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-1")),
    ).toBe(true);
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-2")),
    ).toBe(false);
    expect(manager.isConnectionExposedToMcp(undefined)).toBe(false);

    // The same list, now delivered by a workspace.
    store.setConnectionsSource("workspace");
    store.fireConfigurationChange("rapidb.connections");

    expect(manager.getConnectionsSource()).toBe("workspace");
    expect(manager.getConnection("pg-1")?.mcpAccess).toBe("readOnly");
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-1")),
    ).toBe(false);

    store.setConnectionsSource("user");
    store.fireConfigurationChange("rapidb.connections");
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-1")),
    ).toBe(true);
    await manager.dispose();
  });

  it("is not honoured when the settings change while the list is read", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([{ ...base, mcpAccess: "readOnly" }]);
    const readConnections = store.getConnections.bind(store);
    // A workspace value appears between the two reads the manager makes.
    vi.spyOn(store, "getConnections").mockImplementation(() => {
      const connections = readConnections();
      store.setConnectionsSource("workspace");
      return connections;
    });
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    expect(manager.getConnectionsSource()).toBe("unknown");
    expect(
      manager.isConnectionExposedToMcp(manager.getConnection("pg-1")),
    ).toBe(false);
    await manager.dispose();
  });

  it("is not part of the session identity", () => {
    const off = connectionSessionSettings(base);
    expect(
      connectionSessionSettings({ ...base, mcpAccess: "readOnly" }),
    ).toEqual(off);
    expect(connectionSessionSettings({ ...base, mcpAccess: "none" })).toEqual(
      off,
    );
    expect(
      connectionSessionSettings({ ...base, mcpAccess: "readWrite" }),
    ).toEqual(off);
    expect(off).not.toHaveProperty("mcpAccess");
    const key = connectionSessionKey(base, "nonce");
    expect(typeof key).toBe("string");
    expect(
      connectionSessionKey({ ...base, mcpAccess: "readOnly" }, "nonce"),
    ).toBe(key);
    expect(
      connectionSessionKey({ ...base, mcpAccess: "readWrite" }, "nonce"),
    ).toBe(key);
    // Sanity check: a real session setting still changes the key.
    expect(
      connectionSessionKey(
        { ...base, host: "other.internal.example" },
        "nonce",
      ),
    ).not.toBe(key);
  });

  it("does not change the session when it is toggled in the form", async () => {
    const { manager, store, sessionChanges, disconnects } =
      await createManager();
    const key = manager.getQueryTargetSessionKey(base.id);
    const generation = manager.getConnectionSessionGeneration(base.id);

    await manager.saveConnection({ ...base, mcpAccess: "readOnly" });
    expect(store.getConnections()[0].mcpAccess).toBe("readOnly");
    expect(manager.getConnection(base.id)?.mcpAccess).toBe("readOnly");
    await manager.saveConnection({ ...base, mcpAccess: "readWrite" });
    expect(store.getConnections()[0].mcpAccess).toBe("readWrite");
    await manager.saveConnection({ ...base, mcpAccess: "none" });
    expect(store.getConnections()[0].mcpAccess).toBe("none");

    expect(sessionChanges).toEqual([]);
    expect(disconnects).toEqual([]);
    expect(manager.getConnectionSessionGeneration(base.id)).toBe(generation);
    expect(manager.getQueryTargetSessionKey(base.id)).toBe(key);
    await manager.dispose();
  });

  it("does not change the session when settings.json is edited by hand", async () => {
    const { manager, store, sessionChanges } = await createManager();
    manager.getConnections();
    const generation = manager.getConnectionSessionGeneration(base.id);

    store.setConnections([
      { ...store.getConnections()[0], mcpAccess: "readOnly" },
    ]);
    store.fireConfigurationChange("rapidb.connections");

    expect(manager.getConnection(base.id)?.mcpAccess).toBe("readOnly");
    expect(sessionChanges).toEqual([]);
    expect(manager.getConnectionSessionGeneration(base.id)).toBe(generation);
    await manager.dispose();
  });

  it("never keeps the user from connecting, whatever its value", () => {
    for (const mcpAccess of [
      undefined,
      "none",
      "readOnly",
      "readWrite",
      "readWriteAll",
      "READONLY",
      true,
      42,
      {},
    ]) {
      const result = validateConnectionConfig({
        ...base,
        mcpAccess: mcpAccess as never,
      });
      expect(result, String(mcpAccess)).toEqual({
        valid: true,
        missingRequired: [],
        missingAnyOf: [],
        issues: [],
      });
    }
  });

  it("keeps a hand-written unknown value hidden without breaking the profile", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([{ ...base, mcpAccess: "readWriteAll" as never }]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    const [loaded] = manager.getConnections();
    expect(loaded.id).toBe(base.id);
    expect(connectionRequestsMcpAccess(loaded)).toBe(false);
    expect(manager.isConnectionExposedToMcp(loaded)).toBe(false);
    // Saving the profile again, as Edit Connection does, is not refused.
    await expect(
      manager.saveConnection({ ...loaded, name: "Renamed" }),
    ).resolves.toMatchObject({ name: "Renamed" });
    await manager.dispose();
  });

  it("crosses the connection form boundary, dropping unknown values", () => {
    expect(
      parseConnectionFormSubmission({ ...base, mcpAccess: "readOnly" })
        ?.mcpAccess,
    ).toBe("readOnly");
    expect(
      parseConnectionFormSubmission({ ...base, mcpAccess: "none" })?.mcpAccess,
    ).toBe("none");
    expect(parseConnectionFormSubmission(base)?.mcpAccess).toBeUndefined();
    expect(
      parseConnectionFormSubmission({ ...base, mcpAccess: "readWrite" })
        ?.mcpAccess,
    ).toBe("readWrite");
    expect(
      parseConnectionFormSubmission({ ...base, mcpAccess: "readWriteAll" })
        ?.mcpAccess,
    ).toBeUndefined();
    expect(
      parseConnectionFormExistingState({ ...base, mcpAccess: "readOnly" })
        ?.mcpAccess,
    ).toBe("readOnly");
  });

  it("is described in the extension manifest", async () => {
    const manifest = JSON.parse(
      readFileSync(new URL("../../package.json", import.meta.url), "utf8"),
    ) as {
      contributes: {
        commands: Array<{ command: string; title: string }>;
        menus: { commandPalette: Array<{ command: string; when?: string }> };
        mcpServerDefinitionProviders: Array<{ id: string; label: string }>;
        languages: Array<{ id: string }>;
        configurationDefaults: Record<string, Record<string, unknown>>;
        configuration: {
          properties: Record<
            string,
            {
              type?: string;
              default?: unknown;
              scope?: string;
              items?: { properties: Record<string, { enum?: string[] }> };
            }
          >;
        };
      };
    };
    const properties = manifest.contributes.configuration.properties;

    expect(
      properties["rapidb.connections"].items?.properties.mcpAccess.enum,
    ).toEqual(["none", "readOnly", "readWrite"]);
    expect(properties["rapidb.mcp.enabled"]).toMatchObject({
      type: "boolean",
      default: false,
      // Application scope: a workspace cannot switch the server on.
      scope: "application",
      description: expect.stringContaining(
        "read the full statement in its review tab and choose Run Once",
      ),
    });
    expect(properties["rapidb.mcp.port"]).toMatchObject({
      type: "number",
      default: 0,
      scope: "application",
      description: expect.stringContaining(
        "It does not fall back to another port.",
      ),
    });
    expect(
      Object.keys(properties).filter((key) => key.startsWith("rapidb.mcp.")),
    ).toEqual(["rapidb.mcp.enabled", "rapidb.mcp.port"]);
    expect(manifest.contributes.commands).toContainEqual(
      expect.objectContaining({
        command: RAPIDB_COMMANDS.copyMcpConfig,
        title: "Copy MCP Config",
      }),
    );
    expect(manifest.contributes.commands).toContainEqual(
      expect.objectContaining({
        command: RAPIDB_COMMANDS.resetMcpToken,
        title: "Reset MCP Token",
        category: "RapiDB",
      }),
    );
    expect(manifest.contributes.commands).toContainEqual(
      expect.objectContaining({
        command: RAPIDB_COMMANDS.showMcpActions,
        title: "MCP Server Actions",
        category: "RapiDB",
      }),
    );
    // Offered in the palette only while there is a server to act on.
    expect(manifest.contributes.menus.commandPalette).toContainEqual({
      command: RAPIDB_COMMANDS.showMcpActions,
      when: "config.rapidb.mcp.enabled",
    });
    const { MCP_DEFINITION_PROVIDER_ID } = await import(
      "../../src/extension/mcp/mcpService"
    );
    expect(manifest.contributes.mcpServerDefinitionProviders).toEqual([
      { id: MCP_DEFINITION_PROVIDER_ID, label: "RapiDB" },
    ]);
  });
});

describe("connection form initial state", () => {
  it("carries whether MCP access can take effect", async () => {
    const { parseConnectionFormInitialState } = await import(
      "../../src/shared/webviewContracts/connection"
    );

    expect(
      parseConnectionFormInitialState({
        existing: null,
        mcpAccessUnavailable: true,
      }),
    ).toEqual({
      view: "connection",
      existing: null,
      mcpAccessUnavailable: true,
    });
    expect(
      parseConnectionFormInitialState({
        existing: base,
        mcpAccessUnavailable: true,
      })?.mcpAccessUnavailable,
    ).toBe(true);
    // Only the exact flag switches the toggle off.
    for (const value of [undefined, false, "true", 1]) {
      expect(
        parseConnectionFormInitialState({
          existing: null,
          mcpAccessUnavailable: value,
        }),
      ).toEqual({ view: "connection", existing: null });
    }
  });
});
