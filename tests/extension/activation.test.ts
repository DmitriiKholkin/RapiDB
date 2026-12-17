import { readFileSync } from "node:fs";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  REDIS_ALL_KEYS_TABLE,
  REDIS_EMPTY_PREFIX_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
} from "../../src/extension/dbDrivers/redisKeyspace";
import { createProjectTempDir } from "../runtime/tempDirectories";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { createExtensionContextStub } from "../support/fakeConnectionManagerStore";
import { createMockVscodeModule } from "../support/mockVscode";

const expectedCommands = [
  "rapidb.addConnection",
  "rapidb.editConnection",
  "rapidb.deleteConnection",
  "rapidb.renameConnectionFolder",
  "rapidb.deleteConnectionFolder",
  "rapidb.connect",
  "rapidb.disconnect",
  "rapidb.newQuery",
  "rapidb.openTableData",
  "rapidb.showDDL",
  "rapidb.copyNodeName",
  "rapidb.openErd",
  "rapidb.openRoutine",
  "rapidb.openHistoryEntry",
  "rapidb.openBookmarkEntry",
  "rapidb.deleteBookmark",
  "rapidb.clearBookmarks",
  "rapidb.clearHistory",
  "rapidb.refreshAll",
  "rapidb.refresh",
  "rapidb.showConnectedOnly",
  "rapidb.showAllConnections",
  "rapidb.disconnectAll",
  "rapidb.copyMcpConfig",
  "rapidb.resetMcpToken",
  "rapidb.showMcpActions",
];

describe("extension activation", () => {
  let vscodeState: ReturnType<typeof createMockVscodeModule>["state"];
  let connectionManagerInstance: Record<string, unknown>;
  let connectionProviderInstances: Array<{
    refresh: ReturnType<typeof vi.fn>;
    markExplorerNodeExpanded: ReturnType<typeof vi.fn>;
    markExplorerNodeCollapsed: ReturnType<typeof vi.fn>;
    disposable: { dispose(): void };
  }>;
  let connectionFormShow: ReturnType<typeof vi.fn>;
  let connectWithProgress: ReturnType<typeof vi.fn>;
  let queryPanelCreateOrShow: ReturnType<typeof vi.fn>;
  let queryPanelDisposeAll: ReturnType<typeof vi.fn>;
  let queryPanelRegisterSerializer: ReturnType<typeof vi.fn>;
  let tablePanelCreateOrShow: ReturnType<typeof vi.fn>;
  let tablePanelDisposeAll: ReturnType<typeof vi.fn>;
  let tablePanelRegisterSerializer: ReturnType<typeof vi.fn>;
  let erdPanelCreateOrShow: ReturnType<typeof vi.fn>;
  let erdPanelDisposeAll: ReturnType<typeof vi.fn>;
  let erdPanelRegisterSerializer: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    vi.resetModules();
    connectionProviderInstances = [];
    connectionFormShow = vi.fn();
    connectWithProgress = vi.fn();
    queryPanelCreateOrShow = vi.fn();
    queryPanelDisposeAll = vi.fn();
    queryPanelRegisterSerializer = vi.fn(() => ({ dispose: vi.fn() }));
    tablePanelCreateOrShow = vi.fn();
    tablePanelDisposeAll = vi.fn();
    tablePanelRegisterSerializer = vi.fn(() => ({ dispose: vi.fn() }));
    erdPanelCreateOrShow = vi.fn();
    erdPanelDisposeAll = vi.fn();
    erdPanelRegisterSerializer = vi.fn(() => ({ dispose: vi.fn() }));

    const vscodeMock = createMockVscodeModule();
    vscodeState = vscodeMock.state;
    vscodeState.getConfiguration.mockReturnValue({
      get: vi.fn((_section: string, fallback?: unknown) => fallback),
      inspect: vi.fn(),
      update: vi.fn(),
    });
    vi.doMock("vscode", () => vscodeMock.module);

    connectionManagerInstance = createFakeConnectionManager<
      Record<string, unknown>
    >({
      getConnectedCount: vi.fn(() => 2),
      getConnections: vi.fn(() => []),
      moveConnectionsToFolder: vi.fn().mockResolvedValue(0),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      markSchemaScopeExpanded: vi.fn(),
      markSchemaScopeCollapsed: vi.fn(),
      ensureSchemaScopeLoading: vi.fn(),
      refreshSchemaCache: vi.fn(),
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Primary",
        type: "pg",
      })),
      renameFolder: vi.fn().mockResolvedValue(0),
      removeFolder: vi.fn().mockResolvedValue(0),
      getQueryEditorPresentation: vi.fn((connectionId: string) => {
        const getConnection =
          connectionManagerInstance.getConnection as unknown as (
            id: string,
          ) => { type?: string } | undefined;
        const connection = getConnection(connectionId);
        switch (connection?.type) {
          case "mongodb":
            return {
              formatOnOpen: false,
              editorLanguage: "javascript",
            };
          case "elasticsearch":
          case "redis":
            return {
              formatOnOpen: false,
              editorLanguage: "plaintext",
            };
          default:
            return {
              formatOnOpen: true,
            };
        }
      }),
      getDriverEntityManifest: vi.fn(() => undefined),
      getDriverCapabilities: vi.fn(() => undefined),
      getSkipTableMutationPreview: vi.fn(() => false),
      disconnectFrom: vi.fn(),
      disconnectAll: vi.fn().mockResolvedValue(undefined),
      dispose: vi.fn().mockResolvedValue(undefined),
      clearBookmarks: vi.fn(),
      clearHistory: vi.fn(),
      getDriver: vi.fn(),
      getConnectedDriverSessionKey: vi.fn(() => "source-session"),
      initializeConnectionCredentialRevision: vi.fn(() => undefined),
    });

    function ConnectionManagerMock() {
      return connectionManagerInstance;
    }

    vi.doMock("../../src/extension/connectionManager", () => ({
      ConnectionManager: ConnectionManagerMock,
    }));

    function ConnectionProviderMock() {
      const instance = {
        refresh: vi.fn(),
        refreshConnectionTree: vi.fn(),
        markExplorerNodeExpanded: vi.fn(),
        markExplorerNodeCollapsed: vi.fn(),
        markConnectionRootExpanded: vi.fn(),
        collapseAllConnectionRoots: vi.fn(),
        disposable: { dispose: vi.fn() },
      };
      connectionProviderInstances.push(instance);
      return instance;
    }

    function HistoryProviderMock() {
      return { disposable: { dispose: vi.fn() } };
    }

    function BookmarksProviderMock() {
      return { disposable: { dispose: vi.fn() } };
    }

    vi.doMock("../../src/extension/providers/connectionProvider", () => ({
      ConnectionProvider: ConnectionProviderMock,
    }));
    vi.doMock("../../src/extension/providers/historyProvider", () => ({
      HistoryProvider: HistoryProviderMock,
    }));
    vi.doMock("../../src/extension/providers/bookmarksProvider", () => ({
      BookmarksProvider: BookmarksProviderMock,
    }));
    vi.doMock("../../src/extension/panels/connectionFormPanel", () => ({
      ConnectionFormPanel: {
        show: connectionFormShow,
      },
    }));
    vi.doMock("../../src/extension/panels/queryPanel", () => ({
      QueryPanel: {
        createOrShow: queryPanelCreateOrShow,
        disposeAll: queryPanelDisposeAll,
        registerSerializer: queryPanelRegisterSerializer,
      },
    }));
    vi.doMock("../../src/extension/panels/tablePanel", () => ({
      TablePanel: {
        createOrShow: tablePanelCreateOrShow,
        disposeAll: tablePanelDisposeAll,
        registerSerializer: tablePanelRegisterSerializer,
      },
    }));
    vi.doMock("../../src/extension/panels/erdPanel", () => ({
      ErdPanel: {
        createOrShow: erdPanelCreateOrShow,
        disposeAll: erdPanelDisposeAll,
        registerSerializer: erdPanelRegisterSerializer,
      },
    }));
    vi.doMock(
      "../../src/extension/connectionManagerPrompts",
      async (importOriginal) => {
        const actual =
          await importOriginal<
            typeof import("../../src/extension/connectionManagerPrompts")
          >();
        return {
          ...actual,
          confirmBookmarkRemoval: vi.fn(),
          confirmConnectionRemoval: vi.fn(),
          pickConnectionWithPrompt: vi.fn(),
        };
      },
    );
    vi.doMock("../../src/extension/utils/connectOrchestration", () => ({
      connectWithProgress,
    }));
  });

  afterEach(async () => {
    const extension = await import("../../src/extension/extension");
    await extension.deactivate();
  });

  it("registers commands and tree views exactly once on activation", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    extension.activate(context as never);
    extension.activate(context as never);

    expect(vscodeState.createTreeView).toHaveBeenCalledTimes(3);
    expect(vscodeState.registerCommand).toHaveBeenCalledTimes(
      expectedCommands.length,
    );
    expect(
      vscodeState.registerCommand.mock.calls.map(([command]) => command),
    ).toEqual(expectedCommands);
    expect(connectionProviderInstances).toHaveLength(1);
    expect(queryPanelRegisterSerializer).toHaveBeenCalledOnce();
    expect(tablePanelRegisterSerializer).toHaveBeenCalledOnce();
    expect(erdPanelRegisterSerializer).toHaveBeenCalledOnce();
    expect(vscodeState.createTreeView).toHaveBeenCalledWith(
      "rapidb-explorer",
      expect.objectContaining({
        treeDataProvider: connectionProviderInstances[0],
        dragAndDropController: connectionProviderInstances[0],
        showCollapseAll: true,
      }),
    );
  });

  it("adds the MCP status bar item, and removes it on deactivation", async () => {
    const extension = await import("../../src/extension/extension");

    extension.activate({ subscriptions: [] } as never);

    expect(vscodeState.statusBarItems.map((item) => item.id)).toEqual([
      "rapidb.mcpStatus",
    ]);
    expect(vscodeState.statusBarItems[0].visible).toBe(false);
    await extension.deactivate();
    expect(vscodeState.statusBarItems[0].disposed).toBe(true);
  });

  it("writes the extension log to a RapiDB output channel until deactivation", async () => {
    const extension = await import("../../src/extension/extension");
    const { logger } = await import("../../src/extension/utils/logger");
    const consoleInfo = vi.spyOn(console, "info").mockImplementation(() => {});

    extension.activate({ subscriptions: [] } as never);
    logger.info("MCP run_query on pg: 12 ms, 1 row, ok");
    logger.error("Query failed", new Error("boom"));

    const [channel] = vscodeState.outputChannels;
    expect(channel).toMatchObject({ name: "RapiDB", options: { log: true } });
    expect(channel.lines).toContainEqual([
      "info",
      "MCP run_query on pg: 12 ms, 1 row, ok",
    ]);
    expect(channel.lines).toContainEqual([
      "error",
      expect.stringMatching(/^Query failed: Error: boom/),
    ]);
    expect(consoleInfo).not.toHaveBeenCalled();

    await extension.deactivate();
    expect(channel.disposed).toBe(true);
    expect(channel.lines).toContainEqual(["info", "Extension deactivated"]);
    logger.info("after deactivation");
    expect(channel.lines).not.toContainEqual(["info", "after deactivation"]);
  });

  it("registers the MCP write confirmation, and withdraws it on deactivation", async () => {
    const extension = await import("../../src/extension/extension");
    const { getMcpWriteConfirmation } = await import(
      "../../src/extension/mcp/mcpWriteConfirmation"
    );
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    extension.activate(context as never);

    expect(getMcpWriteConfirmation()).toBeTypeOf("function");
    expect(
      vscodeState.registerTextDocumentContentProvider,
    ).not.toHaveBeenCalled();
    await extension.deactivate();
    expect(getMcpWriteConfirmation()).toBeUndefined();
  });

  it("registers commands without waiting for the feedback notification to close", async () => {
    const extension = await import("../../src/extension/extension");
    const { LAST_SEEN_VERSION_STATE_KEY } = await import(
      "../../src/extension/feedbackPrompt"
    );
    const stub = createExtensionContextStub();
    await stub.globalState.update(LAST_SEEN_VERSION_STATE_KEY, "0.1.17");
    const context = {
      ...stub,
      extension: { packageJSON: { version: "0.2.0" } },
      globalStorageUri: {
        fsPath: await createProjectTempDir(
          "extension-host",
          "feedback-activation-",
        ),
      },
      globalState: { ...stub.globalState, setKeysForSync: vi.fn() },
    };
    vscodeState.showInformationMessage.mockReturnValue(new Promise(() => {}));

    extension.activate(context as never);
    expect(vscodeState.registerCommand).toHaveBeenCalledTimes(
      expectedCommands.length,
    );
    await vi.waitFor(() =>
      expect(vscodeState.showInformationMessage).toHaveBeenCalledOnce(),
    );
  });

  async function updatedContext(from: string, to: string) {
    const prompt = await import("../../src/extension/feedbackPrompt");
    const stub = createExtensionContextStub();
    await stub.globalState.update(prompt.LAST_SEEN_VERSION_STATE_KEY, from);
    const context = {
      ...stub,
      extension: { packageJSON: { version: to } },
      globalStorageUri: {
        fsPath: await createProjectTempDir("extension-host", "whats-new-"),
      },
      globalState: { ...stub.globalState, setKeysForSync: vi.fn() },
    };
    return { prompt, context };
  }

  it.each([
    { from: "0.1.19", to: "0.1.20", news: true },
    { from: "0.1.18", to: "0.2.0", news: true },
    { from: "0.1.20", to: "0.1.21", news: false },
  ])("announces the MCP server once instead of the review prompt, only when updating from a version without it: $from → $to", async ({
    from,
    to,
    news,
  }) => {
    const { prompt, context } = await updatedContext(from, to);
    vscodeState.showInformationMessage.mockResolvedValue("Open MCP Settings");

    await prompt.maybeShowFeedbackPrompt(context as never);

    expect(vscodeState.showInformationMessage).toHaveBeenCalledOnce();
    const [message, ...buttons] =
      vscodeState.showInformationMessage.mock.calls[0];
    if (!news) {
      expect(message).toContain("Enjoying RapiDB?");
      expect(buttons).toEqual([
        "Leave a Review",
        "Report a Bug",
        "Don't Show Again",
      ]);
      return;
    }
    expect(message).toContain(`Updated to v${to}`);
    expect(message).toContain("MCP server");
    expect(message).toContain("off until you turn it on");
    expect(buttons).toEqual(["Open MCP Settings", "Learn More"]);
    expect(vscodeState.executeCommand).toHaveBeenCalledWith(
      "workbench.action.openSettings",
      "rapidb.mcp",
    );

    await context.globalState.update(prompt.LAST_SEEN_VERSION_STATE_KEY, from);
    await prompt.maybeShowFeedbackPrompt(context as never);
    expect(vscodeState.showInformationMessage).toHaveBeenCalledOnce();
  });

  it("does not announce the MCP server to users who turned update prompts off", async () => {
    const { prompt, context } = await updatedContext("0.1.19", "0.1.20");
    await context.globalState.update(
      prompt.FEEDBACK_PROMPT_DISABLED_STATE_KEY,
      true,
    );

    await prompt.maybeShowFeedbackPrompt(context as never);

    expect(vscodeState.showInformationMessage).not.toHaveBeenCalled();
  });

  it.each([
    { globalValue: "openVsx", removed: true },
    { globalValue: null, removed: true },
    { workspaceValue: "openVsx", removed: false },
    { removed: false },
  ])("cleans up only an obsolete user review store setting: %j", async ({
    removed,
    ...values
  }) => {
    const extension = await import("../../src/extension/extension");
    const update = vi.fn();
    vscodeState.getConfiguration.mockReturnValue({
      get: vi.fn((_section: string, fallback?: unknown) => fallback),
      inspect: vi.fn((key: string) =>
        key === "feedbackPrompt.reviewStore" ? values : undefined,
      ),
      update,
    });

    extension.activate({ subscriptions: [] } as never);

    if (removed) {
      expect(update).toHaveBeenCalledExactlyOnceWith(
        "feedbackPrompt.reviewStore",
        undefined,
        1,
      );
    } else {
      expect(update).not.toHaveBeenCalled();
    }
  });

  it("logs feedback persistence errors without breaking activation", async () => {
    const extension = await import("../../src/extension/extension");
    const context = {
      ...createExtensionContextStub(),
      extension: { packageJSON: { version: "0.2.0" } },
      globalState: {
        get: (_key: string, fallback: unknown) => fallback,
        setKeysForSync: vi.fn(),
        update: vi.fn().mockRejectedValue(new Error("storage unavailable")),
      },
    };
    expect(() => extension.activate(context as never)).not.toThrow();
    expect(vscodeState.registerCommand).toHaveBeenCalledTimes(
      expectedCommands.length,
    );
    await vi.waitFor(() =>
      expect(vscodeState.outputChannels[0].lines).toContainEqual([
        "warn",
        expect.stringContaining(
          "Feedback prompt failed: Error: storage unavailable",
        ),
      ]),
    );
  });

  it("declares restoration activation events for the real serializers registered during activation", async () => {
    vi.doUnmock("../../src/extension/panels/queryPanel");
    vi.doUnmock("../../src/extension/panels/tablePanel");
    vi.doUnmock("../../src/extension/panels/erdPanel");
    const extension = await import("../../src/extension/extension");
    const context = createExtensionContextStub();
    const manifest = JSON.parse(
      readFileSync(new URL("../../package.json", import.meta.url), "utf8"),
    ) as { activationEvents: string[] };

    extension.activate(context as never);
    extension.activate(context as never);

    const registrations = vscodeState.registerWebviewPanelSerializer.mock.calls;
    expect(registrations.map(([viewType]) => viewType).sort()).toEqual([
      "rapidb.erdPanel",
      "rapidb.queryPanel",
      "rapidb.tablePanel",
    ]);
    for (const [viewType, serializer] of registrations) {
      expect(manifest.activationEvents).toContain(`onWebviewPanel:${viewType}`);
      expect(serializer.deserializeWebviewPanel).toBeTypeOf("function");
    }
    expect(manifest.activationEvents).toContain("onStartupFinished");
  });

  it("copies Redis display names without exposing routing IDs or renaming columns", async () => {
    const extension = await import("../../src/extension/extension");
    extension.activate(createExtensionContextStub() as never);
    vi.mocked(
      connectionManagerInstance.getConnection as (
        ...args: unknown[]
      ) => unknown,
    ).mockReturnValue({ id: "conn-1", type: "redis" });
    const command = vscodeState.registerCommand.mock.calls.find(
      ([id]) => id === "rapidb.copyNodeName",
    )?.[1];
    if (!command) throw new Error("Expected copyNodeName command");
    for (const [objectName, expected] of [
      [REDIS_ALL_KEYS_TABLE, "All keys"],
      [REDIS_UNPREFIXED_KEYS_TABLE, "Unprefixed keys"],
      [REDIS_EMPTY_PREFIX_TABLE, ":*"],
      ["default:", "default:*"],
      ["users", "users:*"],
    ]) {
      await command({ kind: "table", connectionId: "conn-1", objectName });
      expect(vscodeState.writeClipboard).toHaveBeenLastCalledWith(expected);
    }
    await command({
      kind: "table_detail_column",
      connectionId: "conn-1",
      objectName: "key",
    });
    expect(vscodeState.writeClipboard).toHaveBeenLastCalledWith("key");
    await command({
      kind: "table_section_columns",
      connectionId: "conn-1",
      objectName: REDIS_ALL_KEYS_TABLE,
    });
    expect(vscodeState.writeClipboard).toHaveBeenLastCalledWith("All keys");
    vi.mocked(
      connectionManagerInstance.getConnection as (
        ...args: unknown[]
      ) => unknown,
    ).mockReturnValue({ id: "conn-1", type: "pg" });
    await command({
      kind: "table",
      connectionId: "conn-1",
      objectName: REDIS_ALL_KEYS_TABLE,
    });
    expect(vscodeState.writeClipboard).toHaveBeenLastCalledWith(
      REDIS_ALL_KEYS_TABLE,
    );
  });

  it("activates without eagerly loading better-sqlite3", async () => {
    let betterSqlite3LoadAttempts = 0;
    vi.doUnmock("../../src/extension/connectionManager");
    vi.doMock("better-sqlite3", () => {
      betterSqlite3LoadAttempts += 1;
      throw new Error("better-sqlite3 should not load during activation");
    });

    const extension = await import("../../src/extension/extension");
    const context = createExtensionContextStub();

    expect(() => extension.activate(context as never)).not.toThrow();
    expect(betterSqlite3LoadAttempts).toBe(0);
    expect(vscodeState.createTreeView).toHaveBeenCalledTimes(3);
    expect(vscodeState.registerCommand).toHaveBeenCalledTimes(
      expectedCommands.length,
    );
  });

  it.each([
    [1, false],
    [2, true],
    [3, true],
    [undefined, false],
  ])("allows the node_modules SQLite fallback only in development/test extension mode (%s)", async (extensionMode, allowed) => {
    const flag = Symbol.for("rapidb.sqlite.allowDevelopmentRuntime");
    const globals = globalThis as Record<symbol, unknown>;
    const previous = globals[flag];
    globals[flag] = false;
    try {
      const extension = await import("../../src/extension/extension");
      extension.activate({
        ...createExtensionContextStub(),
        extensionMode,
      } as never);
      expect(globals[flag] === true).toBe(allowed);
      await extension.deactivate();
    } finally {
      globals[flag] = previous;
    }
  });

  it("tracks explorer expand and collapse events with durable schema scopes", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    extension.activate(context as never);

    const explorerView = vscodeState.treeViews.find(
      (treeView) => treeView.id === "rapidb-explorer",
    );
    if (!explorerView) {
      throw new Error("Explorer tree view was not created.");
    }

    explorerView.fireDidExpandElement({
      kind: "connectionNode_connected",
      connectionId: "conn-1",
    });
    explorerView.fireDidExpandElement({
      kind: "database",
      connectionId: "conn-1",
      database: "app_db",
    });
    explorerView.fireDidExpandElement({
      kind: "schema",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });
    explorerView.fireDidExpandElement({
      kind: "table",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "users",
    });

    expect(
      connectionManagerInstance.markSchemaScopeExpanded,
    ).toHaveBeenCalledTimes(3);
    expect(
      connectionManagerInstance.markSchemaScopeExpanded,
    ).toHaveBeenNthCalledWith(1, "conn-1", { kind: "connectionRoot" });
    expect(
      connectionManagerInstance.markSchemaScopeExpanded,
    ).toHaveBeenNthCalledWith(2, "conn-1", {
      kind: "database",
      database: "app_db",
    });
    expect(
      connectionManagerInstance.markSchemaScopeExpanded,
    ).toHaveBeenNthCalledWith(3, "conn-1", {
      kind: "schema",
      database: "app_db",
      schema: "public",
    });
    expect(
      connectionManagerInstance.ensureSchemaScopeLoading,
    ).toHaveBeenCalledTimes(3);
    expect(
      connectionManagerInstance.ensureSchemaScopeLoading,
    ).toHaveBeenNthCalledWith(1, "conn-1", { kind: "connectionRoot" });
    expect(
      connectionManagerInstance.ensureSchemaScopeLoading,
    ).toHaveBeenNthCalledWith(2, "conn-1", {
      kind: "database",
      database: "app_db",
    });
    expect(
      connectionManagerInstance.ensureSchemaScopeLoading,
    ).toHaveBeenNthCalledWith(3, "conn-1", {
      kind: "schema",
      database: "app_db",
      schema: "public",
    });
    expect(
      connectionProviderInstances[0].markExplorerNodeExpanded,
    ).toHaveBeenCalledTimes(4);

    explorerView.fireDidCollapseElement({
      kind: "database",
      connectionId: "conn-1",
      database: "app_db",
    });
    explorerView.fireDidCollapseElement({
      kind: "connectionNode_connected",
      connectionId: "conn-1",
    });
    explorerView.fireDidCollapseElement({
      kind: "table",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "users",
    });

    expect(
      connectionManagerInstance.markSchemaScopeCollapsed,
    ).toHaveBeenCalledTimes(2);
    expect(
      connectionManagerInstance.markSchemaScopeCollapsed,
    ).toHaveBeenNthCalledWith(1, "conn-1", {
      kind: "database",
      database: "app_db",
    });
    expect(
      connectionManagerInstance.markSchemaScopeCollapsed,
    ).toHaveBeenNthCalledWith(2, "conn-1", { kind: "connectionRoot" });
  });

  it("invokes the add-connection command and refreshes the explorer when a connection is saved", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    connectionFormShow.mockResolvedValue({
      id: "conn-1",
      name: "Analytics",
      type: "pg",
    });

    extension.activate(context as never);

    const addCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.addConnection",
    )?.[1] as (() => Promise<void>) | undefined;

    if (!addCommand) {
      throw new Error("Add connection command was not registered.");
    }

    await addCommand();

    expect(connectionFormShow).toHaveBeenCalledTimes(1);
    expect(connectionProviderInstances[0]?.refresh).toHaveBeenCalledTimes(1);
    expect(vscodeState.showInformationMessage).toHaveBeenCalledWith(
      '[RapiDB] Connection "Analytics" saved.',
    );
  });

  it("opens saved history and bookmark entries with preserved query panel options", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    extension.activate(context as never);

    const openHistoryCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.openHistoryEntry",
    )?.[1] as
      | ((entry: {
          connectionId?: string;
          sql?: string;
          postgresDatabase?: string;
          targetSessionKey?: string;
        }) => void)
      | undefined;
    const openBookmarkCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.openBookmarkEntry",
    )?.[1] as
      | ((entry: {
          connectionId?: string;
          sql?: string;
          postgresDatabase?: string;
          targetSessionKey?: string;
        }) => void)
      | undefined;

    if (!openHistoryCommand || !openBookmarkCommand) {
      throw new Error("Saved query commands were not registered.");
    }

    openHistoryCommand({ connectionId: "conn-1", sql: "select 1" });
    openHistoryCommand({ connectionId: "", sql: "select ignored" });
    openBookmarkCommand({ connectionId: "conn-1", sql: "select 2" });
    const scoped = {
      connectionId: "conn-1",
      sql: "select current_database()",
      postgresDatabase: '  Case:"δοκιμή"  ',
      targetSessionKey: "a".repeat(64),
    };
    openHistoryCommand(scoped);
    openBookmarkCommand(scoped);
    openHistoryCommand({ ...scoped, postgresDatabase: "" });

    expect(queryPanelCreateOrShow).toHaveBeenCalledTimes(4);
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      1,
      context,
      connectionManagerInstance,
      "conn-1",
      "select 1",
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      { connectionId: "conn-1", sessionKey: null },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      2,
      context,
      connectionManagerInstance,
      "conn-1",
      "select 2",
      true,
      false,
      true,
      undefined,
      undefined,
      { connectionId: "conn-1", sessionKey: null },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      3,
      context,
      connectionManagerInstance,
      "conn-1",
      scoped.sql,
      undefined,
      undefined,
      undefined,
      undefined,
      scoped.postgresDatabase,
      { connectionId: "conn-1", sessionKey: scoped.targetSessionKey },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      4,
      context,
      connectionManagerInstance,
      "conn-1",
      scoped.sql,
      true,
      false,
      true,
      undefined,
      scoped.postgresDatabase,
      { connectionId: "conn-1", sessionKey: scoped.targetSessionKey },
    );
    expect(vscodeState.showErrorMessage).toHaveBeenCalledWith(
      expect.stringContaining("PostgreSQL database is invalid"),
    );
  });

  it("renames a folder node and refreshes the explorer", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    vscodeState.showInputBox.mockResolvedValue("Platform Team");
    (
      connectionManagerInstance.renameFolder as ReturnType<typeof vi.fn>
    ).mockResolvedValue(2);

    extension.activate(context as never);

    const renameFolderCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.renameConnectionFolder",
    )?.[1] as
      | ((node: { kind?: string; objectName?: string }) => Promise<void>)
      | undefined;

    if (!renameFolderCommand) {
      throw new Error("Rename folder command was not registered.");
    }

    await renameFolderCommand({ kind: "folder", objectName: "Team" });

    expect(vscodeState.showInputBox).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Rename Connection Folder",
        value: "Team",
      }),
    );
    expect(connectionManagerInstance.renameFolder).toHaveBeenCalledWith(
      "Team",
      "Platform Team",
    );
    expect(connectionProviderInstances[0]?.refresh).toHaveBeenCalledTimes(1);
    expect(vscodeState.showInformationMessage).toHaveBeenCalledWith(
      '[RapiDB] Folder "Team" renamed to "Platform Team".',
    );
  });

  it("deletes a folder node and moves its connections to the root level", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    (
      connectionManagerInstance.getConnections as ReturnType<typeof vi.fn>
    ).mockReturnValue([
      { id: "conn-1", name: "Primary", type: "pg", folder: "Team" },
      { id: "conn-2", name: "Analytics", type: "sqlite", folder: "Team" },
    ]);
    vscodeState.showWarningMessage.mockResolvedValue("Delete Folder");
    (
      connectionManagerInstance.removeFolder as ReturnType<typeof vi.fn>
    ).mockResolvedValue(2);

    extension.activate(context as never);

    const deleteFolderCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.deleteConnectionFolder",
    )?.[1] as
      | ((node: { kind?: string; objectName?: string }) => Promise<void>)
      | undefined;

    if (!deleteFolderCommand) {
      throw new Error("Delete folder command was not registered.");
    }

    await deleteFolderCommand({ kind: "folder", objectName: "Team" });

    expect(vscodeState.showWarningMessage).toHaveBeenCalledWith(
      '[RapiDB] Delete folder "Team"? 2 connections will be moved to the root level.',
      { modal: true },
      "Delete Folder",
    );
    expect(connectionManagerInstance.removeFolder).toHaveBeenCalledWith("Team");
    expect(connectionProviderInstances[0]?.refresh).toHaveBeenCalledTimes(1);
    expect(vscodeState.showInformationMessage).toHaveBeenCalledWith(
      '[RapiDB] Folder "Team" deleted. Connections moved to the root level.',
    );
  });

  it("confirms saved entry clearing before mutating state and preserves success messages", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    vscodeState.showWarningMessage
      .mockResolvedValueOnce(undefined)
      .mockResolvedValueOnce("Clear")
      .mockResolvedValueOnce("Clear");

    extension.activate(context as never);

    const clearBookmarksCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.clearBookmarks",
    )?.[1] as (() => Promise<void>) | undefined;
    const clearHistoryCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.clearHistory",
    )?.[1] as (() => Promise<void>) | undefined;

    if (!clearBookmarksCommand || !clearHistoryCommand) {
      throw new Error("Clear saved entry commands were not registered.");
    }

    await clearBookmarksCommand();
    await clearBookmarksCommand();
    await clearHistoryCommand();

    expect(connectionManagerInstance.clearBookmarks).toHaveBeenCalledTimes(1);
    expect(connectionManagerInstance.clearHistory).toHaveBeenCalledTimes(1);
    expect(vscodeState.showWarningMessage).toHaveBeenNthCalledWith(
      1,
      "[RapiDB] Clear all bookmarks?",
      { modal: true },
      "Clear",
    );
    expect(vscodeState.showWarningMessage).toHaveBeenNthCalledWith(
      2,
      "[RapiDB] Clear all bookmarks?",
      { modal: true },
      "Clear",
    );
    expect(vscodeState.showWarningMessage).toHaveBeenNthCalledWith(
      3,
      "[RapiDB] Clear all query history?",
      { modal: true },
      "Clear",
    );
    expect(vscodeState.showInformationMessage).toHaveBeenNthCalledWith(
      1,
      "[RapiDB] All bookmarks cleared.",
    );
    expect(vscodeState.showInformationMessage).toHaveBeenNthCalledWith(
      2,
      "[RapiDB] Query history cleared.",
    );
  });

  it.each([
    { database: "app_db", schema: "public" },
    { database: "sales", schema: "sales" },
    { database: " sales ", schema: " sales " },
    { database: "   ", schema: "   " },
  ])("opens ERD with exact selected node scope: %j", async (scope) => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    (
      connectionManagerInstance.isConnected as ReturnType<typeof vi.fn>
    ).mockReturnValue(true);

    extension.activate(context as never);

    const openErdCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.openErd",
    )?.[1] as
      | ((node: {
          connectionId?: string;
          database?: string;
          schema?: string;
        }) => Promise<void>)
      | undefined;

    if (!openErdCommand) {
      throw new Error("Open ERD command was not registered.");
    }

    await openErdCommand({
      connectionId: "conn-1",
      ...scope,
    });

    expect(erdPanelCreateOrShow).toHaveBeenCalledWith(
      context,
      connectionManagerInstance,
      {
        connectionId: "conn-1",
        ...scope,
      },
    );
  });

  it("opens materialized views as read-only data panels", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    extension.activate(context as never);

    const openTableDataCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.openTableData",
    )?.[1] as ((node: Record<string, unknown>) => void) | undefined;

    if (!openTableDataCommand) {
      throw new Error("Open Data command was not registered.");
    }

    openTableDataCommand({
      kind: "materializedView",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "daily_users",
    });

    expect(tablePanelCreateOrShow).toHaveBeenCalledWith(
      context,
      connectionManagerInstance,
      "conn-1",
      "app_db",
      "public",
      "daily_users",
      true,
      "materializedView",
    );
  });

  it("opens views as read-only data panels", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };

    extension.activate(context as never);

    const openTableDataCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.openTableData",
    )?.[1] as ((node: Record<string, unknown>) => void) | undefined;

    if (!openTableDataCommand) {
      throw new Error("Open Data command was not registered.");
    }

    openTableDataCommand({
      kind: "view",
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      objectName: "active_users",
    });

    expect(tablePanelCreateOrShow).toHaveBeenCalledWith(
      context,
      connectionManagerInstance,
      "conn-1",
      "app_db",
      "app_db",
      "active_users",
      true,
      "view",
    );
  });

  it("opens materialized view, function, procedure, sequence, and type definitions in the SQL editor", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getCreateTableDDL: vi
        .fn()
        .mockResolvedValue(
          'CREATE MATERIALIZED VIEW "public"."daily_users" AS SELECT 1;',
        ),
      getRoutineDefinition: vi
        .fn()
        .mockImplementation(
          async (
            _database: string,
            _schema: string,
            name: string,
            kind: string,
          ) => `CREATE ${kind.toUpperCase()} "public"."${name}" AS SELECT 1;`,
        ),
      getObjectDefinition: vi
        .fn()
        .mockImplementation(
          async (
            _database: string,
            _schema: string,
            name: string,
            kind: string,
          ) =>
            kind === "sequence"
              ? `CREATE SEQUENCE "public"."${name}" START WITH 1;`
              : `CREATE TYPE "public"."${name}" AS ENUM ('active');`,
        ),
    };

    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "materializedView",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "daily_users",
    });
    await showDdlCommand({
      kind: "function",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "users_total",
      detailKey: "oid:12345",
    });
    await showDdlCommand({
      kind: "procedure",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "refresh_users",
    });
    await showDdlCommand({
      kind: "sequence",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "users_id_seq",
    });
    await showDdlCommand({
      kind: "type",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "user_status",
    });

    expect(driver.getCreateTableDDL).toHaveBeenCalledWith(
      "app_db",
      "public",
      "daily_users",
    );
    expect(driver.getRoutineDefinition).toHaveBeenNthCalledWith(
      1,
      "app_db",
      "public",
      "users_total",
      "function",
      "oid:12345",
    );
    expect(driver.getRoutineDefinition).toHaveBeenNthCalledWith(
      2,
      "app_db",
      "public",
      "refresh_users",
      "procedure",
      undefined,
    );
    expect(driver.getObjectDefinition).toHaveBeenNthCalledWith(
      1,
      "app_db",
      "public",
      "users_id_seq",
      "sequence",
    );
    expect(driver.getObjectDefinition).toHaveBeenNthCalledWith(
      2,
      "app_db",
      "public",
      "user_status",
      "type",
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      1,
      context,
      connectionManagerInstance,
      "conn-1",
      'CREATE MATERIALIZED VIEW "public"."daily_users" AS SELECT 1;',
      true,
      true,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      2,
      context,
      connectionManagerInstance,
      "conn-1",
      'CREATE FUNCTION "public"."users_total" AS SELECT 1;',
      false,
      undefined,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      3,
      context,
      connectionManagerInstance,
      "conn-1",
      'CREATE PROCEDURE "public"."refresh_users" AS SELECT 1;',
      false,
      undefined,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      4,
      context,
      connectionManagerInstance,
      "conn-1",
      'CREATE SEQUENCE "public"."users_id_seq" START WITH 1;',
      true,
      true,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      5,
      context,
      connectionManagerInstance,
      "conn-1",
      'CREATE TYPE "public"."user_status" AS ENUM (\'active\');',
      true,
      true,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
  });

  it("warns when DDL for a new schema object kind is unavailable", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getObjectDefinition: vi.fn().mockResolvedValue(null),
    };

    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "sequence",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      objectName: "users_id_seq",
    });

    expect(driver.getObjectDefinition).toHaveBeenCalledWith(
      "app_db",
      "public",
      "users_id_seq",
      "sequence",
    );
    expect(queryPanelCreateOrShow).not.toHaveBeenCalled();
    expect(vscodeState.showWarningMessage).toHaveBeenCalledWith(
      '[RapiDB] DDL is currently unavailable for sequence "users_id_seq". Check object permissions (for example, DBMS_METADATA access on Oracle) and retry.',
    );
  });

  it("opens detail-node DDL in the SQL editor", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getConstraintDDL: vi
        .fn()
        .mockResolvedValue(
          "ALTER TABLE users ADD CONSTRAINT pk_users PRIMARY KEY (id);",
        ),
      getIndexDDL: vi
        .fn()
        .mockResolvedValue("CREATE INDEX users_uid_idx ON users (uid);"),
      getTriggerDDL: vi
        .fn()
        .mockResolvedValue(
          "CREATE TRIGGER users_audit AFTER INSERT ON users BEGIN SELECT 1; END;",
        ),
    };

    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "table_detail_constraint",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      parentTable: "users",
      objectName: "pk_users",
    });
    await showDdlCommand({
      kind: "table_detail_index",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      parentTable: "users",
      objectName: "users_uid_idx",
    });
    await showDdlCommand({
      kind: "table_detail_trigger",
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      parentTable: "users",
      objectName: "users_audit",
    });

    expect(driver.getConstraintDDL).toHaveBeenCalledWith(
      "app_db",
      "public",
      "users",
      "pk_users",
    );
    expect(driver.getIndexDDL).toHaveBeenCalledWith(
      "app_db",
      "public",
      "users",
      "users_uid_idx",
    );
    expect(driver.getTriggerDDL).toHaveBeenCalledWith(
      "app_db",
      "public",
      "users",
      "users_audit",
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      1,
      context,
      connectionManagerInstance,
      "conn-1",
      "ALTER TABLE users ADD CONSTRAINT pk_users PRIMARY KEY (id);",
      true,
      true,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      2,
      context,
      connectionManagerInstance,
      "conn-1",
      "CREATE INDEX users_uid_idx ON users (uid);",
      true,
      true,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      3,
      context,
      connectionManagerInstance,
      "conn-1",
      "CREATE TRIGGER users_audit AFTER INSERT ON users BEGIN SELECT 1; END;",
      true,
      true,
      false,
      undefined,
      "app_db",
      { connectionId: "conn-1", sessionKey: "source-session" },
    );
  });

  it("opens NoSQL DDL with non-SQL presentation hints", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const mongoDriver = {
      getCreateTableDDL: vi
        .fn()
        .mockResolvedValue(
          'db.getSiblingDB("rapidb").createView("active_users", "users", []);',
        ),
      getIndexDDL: vi
        .fn()
        .mockResolvedValue(
          'db.getSiblingDB("rapidb").getCollection("users").createIndex({ "email": 1 }, { "name": "users_by_email" });',
        ),
    };
    const elasticsearchDriver = {
      getCreateTableDDL: vi
        .fn()
        .mockResolvedValue(
          'PUT /users\n{\n  "settings": {\n    "number_of_shards": "1"\n  }\n}',
        ),
    };

    (
      connectionManagerInstance.getConnection as ReturnType<typeof vi.fn>
    ).mockImplementation((id: string) => {
      if (id === "conn-mongo") {
        return { id, name: "Mongo", type: "mongodb" };
      }
      if (id === "conn-es") {
        return { id, name: "Elastic", type: "elasticsearch" };
      }

      return { id, name: "Primary", type: "pg" };
    });
    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockImplementation((id: string) => {
      if (id === "conn-mongo") {
        return mongoDriver;
      }
      if (id === "conn-es") {
        return elasticsearchDriver;
      }

      return undefined;
    });

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "view",
      connectionId: "conn-mongo",
      database: "rapidb",
      schema: "rapidb",
      objectName: "active_users",
    });
    await showDdlCommand({
      kind: "table_detail_index",
      connectionId: "conn-mongo",
      database: "rapidb",
      schema: "rapidb",
      parentTable: "users",
      objectName: "users_by_email",
    });
    await showDdlCommand({
      kind: "table",
      connectionId: "conn-es",
      database: "default",
      schema: "indices",
      objectName: "users",
    });

    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      1,
      context,
      connectionManagerInstance,
      "conn-mongo",
      'db.getSiblingDB("rapidb").createView("active_users", "users", []);',
      true,
      false,
      false,
      "javascript",
      undefined,
      { connectionId: "conn-mongo", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      2,
      context,
      connectionManagerInstance,
      "conn-mongo",
      'db.getSiblingDB("rapidb").getCollection("users").createIndex({ "email": 1 }, { "name": "users_by_email" });',
      true,
      false,
      false,
      "javascript",
      undefined,
      { connectionId: "conn-mongo", sessionKey: "source-session" },
    );
    expect(queryPanelCreateOrShow).toHaveBeenNthCalledWith(
      3,
      context,
      connectionManagerInstance,
      "conn-es",
      expect.stringContaining("PUT /users"),
      true,
      false,
      false,
      "plaintext",
      undefined,
      { connectionId: "conn-es", sessionKey: "source-session" },
    );
  });

  it("guards Show DDL for DynamoDB detail index nodes", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getIndexDDL: vi.fn(),
    };

    (
      connectionManagerInstance.getConnection as ReturnType<typeof vi.fn>
    ).mockReturnValue({ id: "conn-1", name: "Dynamo", type: "dynamodb" });
    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "table_detail_index",
      connectionId: "conn-1",
      database: "us-east-1",
      schema: "us-east-1",
      parentTable: "Users",
      objectName: "UsersByEmail",
    });

    expect(driver.getIndexDDL).not.toHaveBeenCalled();
    expect(queryPanelCreateOrShow).not.toHaveBeenCalled();
    expect(vscodeState.showWarningMessage).toHaveBeenCalledWith(
      "[RapiDB] DDL is available only for table, view, materialized view, function, procedure, sequence, type, constraint, index, and trigger nodes.",
    );
  });

  it("guards Show DDL for DynamoDB table nodes", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getCreateTableDDL: vi.fn(),
    };

    (
      connectionManagerInstance.getConnection as ReturnType<typeof vi.fn>
    ).mockReturnValue({ id: "conn-1", name: "Dynamo", type: "dynamodb" });
    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "table",
      connectionId: "conn-1",
      database: "us-east-1",
      schema: "us-east-1",
      objectName: "Orders",
    });

    expect(driver.getCreateTableDDL).not.toHaveBeenCalled();
    expect(queryPanelCreateOrShow).not.toHaveBeenCalled();
    expect(vscodeState.showWarningMessage).toHaveBeenCalledWith(
      "[RapiDB] DDL is available only for table, view, materialized view, function, procedure, sequence, type, constraint, index, and trigger nodes.",
    );
  });

  it("guards Show DDL for Elasticsearch index detail nodes via connection-type override", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getIndexDDL: vi.fn(),
    };

    (
      connectionManagerInstance.getConnection as ReturnType<typeof vi.fn>
    ).mockReturnValue({
      id: "conn-1",
      name: "Search",
      type: "elasticsearch",
    });
    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "table_detail_index",
      connectionId: "conn-1",
      database: "default",
      schema: "indices",
      parentTable: "users",
      objectName: "users_id_idx",
    });

    expect(driver.getIndexDDL).not.toHaveBeenCalled();
    expect(queryPanelCreateOrShow).not.toHaveBeenCalled();
    expect(vscodeState.showWarningMessage).toHaveBeenCalledWith(
      "[RapiDB] DDL is available only for table, view, materialized view, function, procedure, sequence, type, constraint, index, and trigger nodes.",
    );
  });

  it("guards Show DDL for unsupported NoSQL table nodes", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    const driver = {
      getCreateTableDDL: vi.fn(),
    };

    (
      connectionManagerInstance.getConnection as ReturnType<typeof vi.fn>
    ).mockReturnValue({ id: "conn-1", name: "Cache", type: "redis" });
    (
      connectionManagerInstance.getDriver as ReturnType<typeof vi.fn>
    ).mockReturnValue(driver);

    extension.activate(context as never);

    const showDdlCommand = vscodeState.registerCommand.mock.calls.find(
      ([command]) => command === "rapidb.showDDL",
    )?.[1] as ((node: Record<string, unknown>) => Promise<void>) | undefined;

    if (!showDdlCommand) {
      throw new Error("Show DDL command was not registered.");
    }

    await showDdlCommand({
      kind: "table",
      connectionId: "conn-1",
      database: "0",
      schema: "0",
      objectName: "session:*",
    });

    expect(driver.getCreateTableDDL).not.toHaveBeenCalled();
    expect(queryPanelCreateOrShow).not.toHaveBeenCalled();
    expect(vscodeState.showWarningMessage).toHaveBeenCalledWith(
      "[RapiDB] DDL is available only for table, view, materialized view, function, procedure, sequence, type, constraint, index, and trigger nodes.",
    );
  });

  it("deactivates panels and disposes the connection manager", async () => {
    const extension = await import("../../src/extension/extension");
    const context = { subscriptions: [] as Array<{ dispose(): void }> };
    let finishDispose: (() => void) | undefined;
    (
      connectionManagerInstance.dispose as ReturnType<typeof vi.fn>
    ).mockReturnValue(
      new Promise<void>((resolve) => {
        finishDispose = resolve;
      }),
    );

    extension.activate(context as never);
    const deactivatePromise = extension.deactivate();

    await Promise.resolve();
    let settled = false;
    void deactivatePromise.then(() => {
      settled = true;
    });
    await Promise.resolve();

    expect(settled).toBe(false);
    finishDispose?.();
    await deactivatePromise;

    expect(queryPanelDisposeAll).toHaveBeenCalledTimes(1);
    expect(tablePanelDisposeAll).toHaveBeenCalledTimes(1);
    expect(erdPanelDisposeAll).toHaveBeenCalledTimes(1);
    expect(connectionManagerInstance.dispose).toHaveBeenCalledTimes(1);
  });
});
