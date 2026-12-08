import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { TablePanel } from "../../src/extension/panels/tablePanel";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";
import { parseTablePanelMessage } from "../../src/shared/webviewContracts";
import { mockPostgresTableScope } from "../support/mockPostgresTableScope";
import type { FakeWebviewPanelHandle } from "../workflow/bridge/fakeWebviewPanel";

type ConfigListener = (event: {
  affectsConfiguration(section: string): boolean;
}) => void;

const state = vi.hoisted(() => ({
  panel: null as FakeWebviewPanelHandle | null,
  showWarningMessage: vi.fn(),
  configListeners: new Set<ConfigListener>(),
  serializer: undefined as
    | {
        deserializeWebviewPanel(panel: unknown, saved: unknown): Promise<void>;
      }
    | undefined,
  shellStates: [] as Array<Record<string, unknown>>,
}));

vi.mock("vscode", async () => {
  const { createFakeWebviewPanel } = await import(
    "../workflow/bridge/fakeWebviewPanel"
  );
  return {
    ...(await import("../support/mockVscode")).mockVscodeUriModule,
    ViewColumn: { One: 1 },
    window: {
      createWebviewPanel: () => {
        state.panel = createFakeWebviewPanel({
          viewType: "table",
          title: "Table",
        });
        return state.panel.panel;
      },
      registerWebviewPanelSerializer: (
        _viewType: string,
        serializer: typeof state.serializer,
      ) => {
        state.serializer = serializer;
        return { dispose() {} };
      },
      showWarningMessage: state.showWarningMessage,
      showErrorMessage: vi.fn(),
    },
    workspace: {
      onDidChangeConfiguration: (listener: ConfigListener) => {
        state.configListeners.add(listener);
        return { dispose: () => state.configListeners.delete(listener) };
      },
    },
    env: { clipboard: { writeText: vi.fn() } },
  };
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  WEBVIEW_SCROLLBAR_STYLES: "",
  createWebviewShell: (options: { initialState: Record<string, unknown> }) => {
    state.shellStates.push(options.initialState);
    return "<html></html>";
  },
}));

const columns: ColumnTypeMeta[] = [
  {
    name: "id",
    nativeType: "integer",
    type: "integer",
    category: "integer",
    isPrimaryKey: true,
    nullable: false,
    isForeignKey: false,
    filterable: true,
    filterOperators: [],
    valueSemantics: "plain",
  },
];

interface TestConfig {
  id: string;
  name: string;
  type: string;
  host?: string;
  database?: string;
  readOnly?: boolean;
  color?: string;
  mongoConnectionMode?: string;
  connectionUri?: string;
}

const staging: TestConfig = {
  id: "pg-session",
  name: "PG",
  type: "pg",
  host: "staging.internal",
  database: "app",
};

beforeEach(() => {
  state.showWarningMessage.mockClear();
  state.shellStates = [];
});

afterEach(() => {
  TablePanel.disposeAll();
  state.configListeners.clear();
  vi.restoreAllMocks();
});

function createManager(initial: TestConfig) {
  let current: TestConfig | undefined = { ...initial };
  let connected = true;
  let connecting = false;
  let connectFailure: Error | undefined;
  let generation = 0;
  let nonce: string | undefined;
  const listeners = {
    connect: new Set<() => void>(),
    connections: new Set<() => void>(),
    schemas: new Set<(id: string | undefined) => void>(),
    disconnect: new Set<(id: string) => void>(),
    invalidate: new Set<(id: string) => void>(),
    session: new Set<(id: string) => void>(),
  };
  const driver = new PostgresDriver(initial as never);
  mockPostgresTableScope(driver);
  const describeColumns = vi
    .spyOn(driver, "describeColumns")
    .mockResolvedValue(columns);
  const subscribe =
    <T>(set: Set<T>) =>
    (listener: T) => {
      set.add(listener);
      return { dispose: () => set.delete(listener) };
    };
  const manager = {
    getDriver: () => (connected ? driver : undefined),
    getConnection: () => current,
    getDefaultPageSize: () => 25,
    getSkipTableMutationPreview: () => false,
    getQueryEditorPresentation: () => undefined,
    isConnected: () => connected,
    connectTo: async () => {
      if (connectFailure) {
        connecting = true;
        for (const listener of listeners.invalidate) listener(initial.id);
        await Promise.resolve();
        connecting = false;
        for (const listener of listeners.connections) listener();
        throw connectFailure;
      }
      connected = true;
      for (const listener of listeners.connect) listener();
    },
    isConnecting: () => connecting,
    onDidChangeConnections: subscribe(listeners.connections),
    onDidConnect: subscribe(listeners.connect),
    getConnectionLoss: vi.fn(
      (): { at: number; summary: string; detail?: string } | undefined =>
        undefined,
    ),
    onDidDisconnect: subscribe(listeners.disconnect),
    onDidInvalidateConnectionMetadata: subscribe(listeners.invalidate),
    onDidRefreshSchemas: subscribe(listeners.schemas),
    getConnectionSessionGeneration: () => generation,
    getConnectionSessionNonce: () => nonce,
    onDidChangeConnectionSession: subscribe(listeners.session),
  };
  return {
    manager,
    describeColumns,
    setConnection: (next: TestConfig | undefined) => {
      current = next && { ...next };
    },
    setSessionNonce: (next: string | undefined) => {
      nonce = next;
    },
    changeSession: (nextNonce = `nonce-${generation + 1}`) => {
      generation += 1;
      nonce = nextNonce;
      for (const listener of [...listeners.session]) listener(initial.id);
    },
    configChanged: () => {
      for (const listener of [...state.configListeners]) {
        listener({
          affectsConfiguration: (section) => section === "rapidb.connections",
        });
      }
    },
    failConnectsWith: (error: Error | undefined) => {
      connectFailure = error;
    },
    startExternalConnect: () => {
      connecting = true;
      for (const listener of listeners.invalidate) listener(initial.id);
    },
    failExternalConnect: () => {
      connecting = false;
      for (const listener of listeners.connections) listener();
    },
    refreshSchemas: () => {
      for (const listener of [...listeners.schemas]) listener(initial.id);
    },
    dropWithoutEvent: () => {
      connected = false;
    },
    disconnect: () => {
      connected = false;
      for (const listener of listeners.invalidate) listener(initial.id);
      for (const listener of listeners.disconnect) listener(initial.id);
    },
    reconnect: () => {
      connected = true;
      for (const listener of listeners.invalidate) listener(initial.id);
      for (const listener of listeners.connect) listener();
    },
  };
}

async function openDirtyPanel(config = staging, dirty = true) {
  const connection = createManager(config);
  TablePanel.createOrShow(
    {} as never,
    connection.manager as never,
    config.id,
    "app",
    "public",
    "items",
  );
  const panel = state.panel;
  if (!panel) throw new Error("Missing panel");
  const onDispose = vi.fn();
  panel.onDidDispose(onDispose);
  await panel.dispatchMessage({ type: "ready" });
  await vi.waitFor(() =>
    expect(panel.hostMessages().at(-1)?.type).toBe("tableInit"),
  );
  if (dirty) {
    await panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: true },
    });
  }
  const initialState = state.shellStates.at(-1);
  if (!initialState) throw new Error("Missing initial state");
  return { ...connection, panel, onDispose, initialState };
}

function tableInits(panel: FakeWebviewPanelHandle) {
  return panel.hostMessages().filter((message) => message.type === "tableInit");
}

function invalidations(panel: FakeWebviewPanelHandle) {
  return panel
    .hostMessages()
    .filter((message) => message.type === "tableConnectionInvalidated")
    .map((message) => message.payload as { message: string; action?: string });
}

function lastInvalidation(panel: FakeWebviewPanelHandle) {
  return invalidations(panel).at(-1);
}

const DISCONNECTED = {
  message: 'Connection "PG" is disconnected.',
  action: "reconnect",
};
const RECONNECTED = {
  message:
    'Connection "PG" is connected again. Refresh to load the current data.',
  action: "refresh",
};
const SETTINGS_CHANGED =
  'The settings of connection "PG" changed. This tab still shows data read with the previous settings. Reload opens the table with the current settings.';
const SETTINGS_CHANGED_WITH_DRAFT =
  'The settings of connection "PG" changed. This tab still shows data read with the previous settings, and its unsaved changes cannot be applied with the new ones. Reload opens the table with the current settings and discards the unsaved changes.';
const REMOVED = {
  message:
    'Connection "PG" was removed. This tab shows the last data read from it.',
};

function lastWarning(): string {
  return String(state.showWarningMessage.mock.calls.at(-1)?.[0] ?? "");
}

describe("PNL-2 unsaved table drafts stay bound to their connection session", () => {
  it("keeps a clean panel open on a manual disconnect and offers to reconnect", async () => {
    const s = await openDirtyPanel(staging, false);
    s.disconnect();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.showWarningMessage).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toEqual(DISCONNECTED);
  });

  it.each([
    true,
    false,
  ])("shows the reconnect banner instead of a raw error when a read finds the driver already gone (refreshMetadata=%s)", async (refreshMetadata) => {
    const s = await openDirtyPanel();
    s.dropWithoutEvent();
    await s.panel.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 7, page: 1, refreshMetadata },
    });
    await vi.waitFor(() =>
      expect(lastInvalidation(s.panel)).toEqual(DISCONNECTED),
    );
    await new Promise((resolve) => setTimeout(resolve, 10));
    const errors = s.panel
      .hostMessages()
      .filter(
        (message) =>
          message.type === "tableError" || message.type === "tableReadError",
      )
      .map((message) => JSON.stringify(message.payload));
    expect(errors.filter((text) => text.includes("Not connected"))).toEqual([]);
    expect(s.onDispose).not.toHaveBeenCalled();
  });

  it("puts the failure of its own reconnect into the banner and keeps offering Reconnect", async () => {
    const s = await openDirtyPanel();
    s.disconnect();
    s.failConnectsWith(
      new Error(
        "The database server refused the connection. Details: connect ECONNREFUSED",
      ),
    );
    const before = s.panel.hostMessages().length;
    await s.panel.dispatchMessage({ type: "ready" });
    await vi.waitFor(() =>
      expect(lastInvalidation(s.panel)).toEqual({
        message:
          "The database server refused the connection. Details: connect ECONNREFUSED",
        action: "reconnect",
      }),
    );
    expect(
      s.panel
        .hostMessages()
        .slice(before)
        .filter((message) => message.type === "tableError"),
    ).toEqual([]);
    expect(invalidations(s.panel)).toContainEqual({
      message: 'Connecting to "PG"…',
    });
  });

  it("states each caveat once when its own reconnect ends without a connection", async () => {
    const s = await openDirtyPanel();
    await s.panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: true, hasDeleteRecovery: true },
    });
    s.disconnect();
    Object.assign(s.manager, { connectTo: async () => {} });

    await s.panel.dispatchMessage({ type: "ready" });

    await vi.waitFor(() =>
      expect(lastInvalidation(s.panel)).toEqual({
        message:
          'Connection "PG" is disconnected. A delete is in progress or awaiting verification; check the data after reconnecting.',
        action: "reconnect",
      }),
    );
  });

  it("shows a recorded loss once when its own reconnect ends without a connection", async () => {
    const s = await openDirtyPanel(staging, false);
    s.manager.getConnectionLoss.mockReturnValue({
      at: Date.now(),
      summary: "The connection to the database server was lost.",
      detail: "Connection lost - read ECONNRESET",
    });
    s.disconnect();
    Object.assign(s.manager, { connectTo: async () => {} });

    await s.panel.dispatchMessage({ type: "ready" });

    await vi.waitFor(() =>
      expect(lastInvalidation(s.panel)).toEqual({
        message:
          "The connection to the database server was lost. Details: Connection lost - read ECONNRESET",
        action: "reconnect",
      }),
    );
    expect(
      invalidations(s.panel).filter((notice) =>
        notice.message.includes("Details: The connection"),
      ),
    ).toEqual([]);
  });

  it("replaces the connecting banner when a connect started elsewhere fails", async () => {
    const s = await openDirtyPanel(staging, false);
    s.disconnect();
    s.startExternalConnect();
    expect(lastInvalidation(s.panel)).toEqual({
      message: 'Connecting to "PG"…',
    });
    s.failExternalConnect();
    await vi.waitFor(() =>
      expect(lastInvalidation(s.panel)).toEqual(DISCONNECTED),
    );
  });

  it("tells a tab whose first load was cut off by a disconnect why it is empty", async () => {
    const connection = createManager(staging);
    let finishColumns!: (value: ColumnTypeMeta[]) => void;
    connection.describeColumns.mockImplementationOnce(
      () =>
        new Promise<ColumnTypeMeta[]>((resolve) => {
          finishColumns = resolve;
        }),
    );
    TablePanel.createOrShow(
      {} as never,
      connection.manager as never,
      staging.id,
      "app",
      "public",
      "items",
    );
    const panel = state.panel;
    if (!panel) throw new Error("Missing panel");
    const ready = panel.dispatchMessage({ type: "ready" });
    await vi.waitFor(() =>
      expect(connection.describeColumns).toHaveBeenCalledOnce(),
    );

    connection.disconnect();
    finishColumns(columns);
    await ready;
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(panel.hostMessages()).toEqual([
      {
        type: "tableError",
        payload: { error: 'Connection "PG" is disconnected.' },
      },
    ]);
  });

  it("explains a lost connection and offers to reconnect", async () => {
    const s = await openDirtyPanel(staging, false);
    s.manager.getConnectionLoss.mockReturnValue({
      at: Date.now(),
      summary: "The database server refused the connection.",
      detail: "connect ECONNREFUSED",
    });
    s.disconnect();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toEqual({
      message:
        "The database server refused the connection. Details: connect ECONNREFUSED",
      action: "reconnect",
    });
  });

  it("keeps a dirty panel open without a notification and re-reads only when asked after a reconnect", async () => {
    const s = await openDirtyPanel();
    s.disconnect();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.showWarningMessage).not.toHaveBeenCalled();
    const initsBefore = tableInits(s.panel).length;

    s.reconnect();
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(tableInits(s.panel)).toHaveLength(initsBefore);
    expect(lastInvalidation(s.panel)).toEqual(RECONNECTED);

    await s.panel.dispatchMessage({ type: "ready" });
    await vi.waitFor(() =>
      expect(tableInits(s.panel).at(-1)?.payload).toMatchObject({
        intent: "connectionRefresh",
      }),
    );
    expect(s.onDispose).not.toHaveBeenCalled();
  });

  it("waits for Refresh after a reconnect even when schemas refresh elsewhere", async () => {
    const s = await openDirtyPanel(staging, false);
    s.disconnect();
    s.reconnect();
    const inits = tableInits(s.panel).length;
    const reads = s.describeColumns.mock.calls.length;

    s.refreshSchemas();
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(s.describeColumns.mock.calls.length).toBe(reads);
    expect(tableInits(s.panel)).toHaveLength(inits);
    expect(lastInvalidation(s.panel)).toEqual(RECONNECTED);

    await s.panel.dispatchMessage({ type: "ready" });
    await vi.waitFor(() =>
      expect(tableInits(s.panel).at(-1)?.payload).toMatchObject({
        intent: "connectionRefresh",
      }),
    );
  });

  it("ignores cosmetic profile edits", async () => {
    const s = await openDirtyPanel();
    s.setConnection({ ...staging, name: "Renamed", color: "red" });
    s.configChanged();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.showWarningMessage).not.toHaveBeenCalled();
    expect(invalidations(s.panel)).toEqual([]);
  });

  it.each([
    ["host", { host: "prod.internal" }],
    ["database", { database: "prod" }],
    ["type", { type: "mysql" }],
  ])("holds a dirty panel when the profile %s changes: it stays open and reads nothing until Reload", async (_field, change) => {
    const s = await openDirtyPanel();
    s.setConnection({ ...staging, ...change });
    s.configChanged();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.showWarningMessage).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED_WITH_DRAFT,
      action: "reload",
    });
    const initsBefore = tableInits(s.panel).length;

    s.disconnect();
    await s.panel.dispatchMessage({ type: "ready" });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(tableInits(s.panel)).toHaveLength(initsBefore);
    expect(lastInvalidation(s.panel)).toMatchObject({ action: "reload" });
  });

  it.each([
    ["changed", { ...staging, host: "prod.internal" }],
    ["removed", undefined],
  ] as const)("reads nothing from the database for a held panel when schemas refresh (%s)", async (_case, next) => {
    const s = await openDirtyPanel();
    s.setConnection(next);
    s.configChanged();
    const reads = s.describeColumns.mock.calls.length;
    const messages = s.panel.hostMessages().length;

    s.refreshSchemas();
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(s.describeColumns.mock.calls.length).toBe(reads);
    expect(
      s.panel
        .hostMessages()
        .slice(messages)
        .filter((message) => message.type !== "tableConnectionInvalidated"),
    ).toEqual([]);
  });

  it("updates the held banner when edits are made after it appeared, so Reload never discards them silently", async () => {
    const s = await openDirtyPanel(staging, false);
    s.setConnection({ ...staging, host: "prod.internal" });
    s.configChanged();
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED,
      action: "reload",
    });

    await s.panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: true },
    });
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED_WITH_DRAFT,
      action: "reload",
    });

    await s.panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: false },
    });
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED,
      action: "reload",
    });
  });

  it("says a clean held panel has no changes to discard", async () => {
    const s = await openDirtyPanel(staging, false);
    s.setConnection({ ...staging, host: "prod.internal" });
    s.configChanged();
    s.changeSession();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.showWarningMessage).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED,
      action: "reload",
    });
  });

  it("holds the panel when the session already changed at disconnect", async () => {
    const s = await openDirtyPanel();
    s.setConnection({ ...staging, database: "prod" });
    s.disconnect();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toMatchObject({ action: "reload" });
  });

  it("does not re-attach drafts to a different database after disconnect then edit", async () => {
    const s = await openDirtyPanel();
    s.disconnect();
    const initsBefore = tableInits(s.panel).length;

    s.setConnection({ ...staging, host: "prod.internal" });
    s.reconnect();
    await s.panel.dispatchMessage({ type: "ready" });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(tableInits(s.panel)).toHaveLength(initsBefore);
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED_WITH_DRAFT,
      action: "reload",
    });
  });

  it("refuses to apply a draft after the settings changed", async () => {
    const s = await openDirtyPanel();
    s.setConnection({ ...staging, host: "prod.internal" });
    s.configChanged();
    await s.panel.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-held",
        updates: [{ primaryKeys: { id: 1 }, changes: { id: 2 } }],
      },
    });
    await vi.waitFor(() =>
      expect(
        s.panel
          .hostMessages()
          .find((message) => message.type === "applyResult"),
      ).toBeDefined(),
    );
    expect(
      s.panel.hostMessages().find((message) => message.type === "applyResult")
        ?.payload,
    ).toMatchObject({ operationId: "op-held", success: false });
  });

  it("Reload replaces a held panel with a fresh one bound to the current settings", async () => {
    const s = await openDirtyPanel();
    const oldPanel = s.panel;
    s.setConnection({ ...staging, host: "prod.internal" });
    s.configChanged();

    await oldPanel.dispatchMessage({ type: "reloadTable" });

    expect(s.onDispose).toHaveBeenCalledOnce();
    const fresh = state.panel;
    expect(fresh).not.toBe(oldPanel);
    expect(state.shellStates.at(-1)?.connectionSessionKey).not.toBe(
      s.initialState.connectionSessionKey,
    );
    await fresh?.dispatchMessage({ type: "ready" });
    await vi.waitFor(() =>
      expect(fresh && tableInits(fresh).at(-1)?.payload).toMatchObject({
        intent: "initialize",
      }),
    );
    expect(state.showWarningMessage).not.toHaveBeenCalled();
  });

  it("ignores Reload while the panel is not held", async () => {
    const s = await openDirtyPanel();
    const panel = s.panel;
    await panel.dispatchMessage({ type: "reloadTable" });
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.panel).toBe(panel);
  });

  it("keeps a panel open when its connection is removed", async () => {
    const s = await openDirtyPanel();
    s.disconnect();
    s.setConnection(undefined);
    s.configChanged();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(state.showWarningMessage).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toEqual(REMOVED);

    const initsBefore = tableInits(s.panel).length;
    await s.panel.dispatchMessage({ type: "ready" });
    expect(tableInits(s.panel)).toHaveLength(initsBefore);
    expect(lastInvalidation(s.panel)).toEqual(REMOVED);
  });

  it("keeps the removed banner's delete warning in step with the tab", async () => {
    const s = await openDirtyPanel();
    s.setConnection(undefined);
    s.configChanged();
    expect(lastInvalidation(s.panel)?.message).not.toContain("verify it there");

    await s.panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: true, hasDeleteRecovery: true },
    });
    expect(lastInvalidation(s.panel)?.message).toContain("verify it there");

    await s.panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: true, hasDeleteRecovery: false },
    });
    expect(lastInvalidation(s.panel)?.message).not.toContain("verify it there");
  });

  it("names a connection removed while it was still connected", async () => {
    const s = await openDirtyPanel(staging, false);
    s.setConnection(undefined);
    s.configChanged();
    expect(lastInvalidation(s.panel)).toEqual(REMOVED);
  });

  it("offers Reload when a removed connection comes back", async () => {
    const s = await openDirtyPanel(staging, false);
    s.setConnection(undefined);
    s.configChanged();
    s.setConnection({ ...staging, host: "new.internal" });
    s.configChanged();
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED,
      action: "reload",
    });
  });

  it("holds a dirty panel when only the credentials change the session", async () => {
    const s = await openDirtyPanel();
    s.changeSession();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toEqual({
      message: SETTINGS_CHANGED_WITH_DRAFT,
      action: "reload",
    });
  });

  it("does not re-attach drafts after a credential change while disconnected", async () => {
    const s = await openDirtyPanel();
    s.disconnect();
    s.changeSession();
    s.reconnect();
    await s.panel.dispatchMessage({ type: "ready" });
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(lastInvalidation(s.panel)).toMatchObject({ action: "reload" });
  });

  it("does not re-attach drafts after another window changed the session", async () => {
    const s = await openDirtyPanel();
    s.disconnect();
    const initsBefore = tableInits(s.panel).length;
    s.setSessionNonce("changed-in-another-window");
    s.reconnect();
    await s.panel.dispatchMessage({ type: "ready" });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(tableInits(s.panel)).toHaveLength(initsBefore);
    expect(lastInvalidation(s.panel)).toMatchObject({ action: "reload" });
  });

  it("holds a dirty panel without throwing when the URI credentials become ambiguous", async () => {
    const mongo = {
      ...staging,
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: "mongodb://user:secret@db/app",
    };
    const s = await openDirtyPanel(mongo);
    s.setConnection({ ...mongo, connectionUri: "mongodb://user:pa/ss@db/app" });
    expect(() => s.configChanged()).not.toThrow();
    expect(s.onDispose).not.toHaveBeenCalled();
    expect(() => s.disconnect()).not.toThrow();
  });

  describe("window reload", () => {
    async function restore(
      saved: Record<string, unknown>,
      current: TestConfig | undefined,
      withDraft = true,
      nonce?: string,
      credentialsVerified = true,
    ) {
      const connection = createManager(staging);
      if (!credentialsVerified) {
        Object.assign(connection.manager, {
          initializeConnectionCredentialRevision: () => Promise.resolve(false),
        });
      }
      connection.setConnection(current);
      connection.setSessionNonce(nonce);
      TablePanel.registerSerializer({} as never, connection.manager as never);
      const { createFakeWebviewPanel } = await import(
        "../workflow/bridge/fakeWebviewPanel"
      );
      const restored = createFakeWebviewPanel({
        viewType: "table",
        title: "Table",
      });
      const onDispose = vi.fn();
      restored.onDidDispose(onDispose);
      await state.serializer?.deserializeWebviewPanel(restored.panel, {
        initialState: saved,
        ...(withDraft
          ? {
              tableDraft: {
                tableKey: JSON.stringify([
                  staging.id,
                  "app",
                  "public",
                  "items",
                ]),
                restoreState: { entries: [] },
                newRows: [{ id: { value: 7 } }],
              },
            }
          : {}),
      });
      return { onDispose, panel: restored, connection };
    }

    it("drops a restored draft when only the credentials changed the session", async () => {
      const opened = await openDirtyPanel();
      const saved = opened.initialState;
      TablePanel.disposeAll();
      state.showWarningMessage.mockClear();

      state.panel = null;
      const changed = await restore(saved, staging, true, "prod-keys");
      expect(changed.onDispose).toHaveBeenCalledOnce();
      expect(state.panel).not.toBeNull();
      expect(lastWarning()).toContain(
        "was reopened without its unsaved changes",
      );
      expect(lastWarning()).toContain("connection settings changed");
      expect(JSON.stringify(saved)).not.toContain("prod-keys");
    });

    it("says why a restored draft was dropped when the credentials cannot be verified", async () => {
      const opened = await openDirtyPanel();
      const saved = opened.initialState;
      TablePanel.disposeAll();
      state.showWarningMessage.mockClear();

      state.panel = null;
      const unverified = await restore(saved, staging, true, undefined, false);
      expect(unverified.onDispose).toHaveBeenCalledOnce();
      expect(state.panel).not.toBeNull();
      expect(lastWarning()).toBe(
        '[RapiDB] A restored table panel for "items" was reopened without its unsaved changes because the saved credentials of its connection could not be verified. The changes were discarded so they cannot be applied to a different database.',
      );
    });

    it("treats a restored draft as unsaved before the webview reports it", async () => {
      const opened = await openDirtyPanel();
      const saved = opened.initialState;
      TablePanel.disposeAll();
      state.showWarningMessage.mockClear();

      const restored = await restore(saved, staging);
      expect(restored.onDispose).not.toHaveBeenCalled();
      state.panel = null;
      restored.connection.setConnection({ ...staging, host: "prod.internal" });
      restored.connection.configChanged();
      expect(restored.onDispose).toHaveBeenCalledOnce();
      expect(state.panel).not.toBeNull();
      expect(lastWarning()).toContain(
        "was reopened without its unsaved changes",
      );
    });

    it("keeps a restored clean panel open across a disconnected profile edit and adopts the new session", async () => {
      const opened = await openDirtyPanel();
      const saved = opened.initialState;
      TablePanel.disposeAll();
      state.showWarningMessage.mockClear();

      const clean = await restore(saved, staging, false);
      clean.connection.setConnection({ ...staging, host: "fixed.internal" });
      clean.connection.configChanged();
      expect(clean.onDispose).not.toHaveBeenCalled();
      expect(state.showWarningMessage).not.toHaveBeenCalled();

      await clean.panel.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(tableInits(clean.panel).at(-1)?.payload).toMatchObject({
          connectionSessionKey: expect.any(String),
        }),
      );
      const adoptedKey = (
        tableInits(clean.panel).at(-1)?.payload as {
          connectionSessionKey: string;
        }
      ).connectionSessionKey;
      expect(adoptedKey).not.toBe(saved.connectionSessionKey);
      expect(clean.onDispose).not.toHaveBeenCalled();

      await clean.panel.dispatchMessage({
        type: "unsavedChangesState",
        payload: { hasUnsavedChanges: true },
      });
      clean.connection.configChanged();
      expect(clean.onDispose).not.toHaveBeenCalled();
    });

    it("does not throw on ambiguous URI credentials during restore", async () => {
      const ambiguous = {
        ...staging,
        type: "mongodb",
        mongoConnectionMode: "uri",
        connectionUri: "mongodb://user:pa/ss@db/app",
      };
      const saved = {
        connectionId: staging.id,
        database: "app",
        schema: "public",
        table: "items",
        connectionSessionKey: "saved",
      };
      const withDraft = await restore(saved, ambiguous);
      expect(withDraft.onDispose).toHaveBeenCalledOnce();
      const clean = await restore(saved, ambiguous, false);
      expect(clean.onDispose).not.toHaveBeenCalled();
    });

    it("drops a restored draft whose connection settings changed", async () => {
      const opened = await openDirtyPanel();
      const saved = opened.initialState;
      expect(typeof saved.connectionSessionKey).toBe("string");
      TablePanel.disposeAll();
      state.showWarningMessage.mockClear();

      state.panel = null;
      const changed = await restore(saved, { ...staging, database: "prod" });
      expect(changed.onDispose).toHaveBeenCalledOnce();
      expect(state.panel).not.toBeNull();
      expect(lastWarning()).toContain(
        "was reopened without its unsaved changes",
      );

      state.showWarningMessage.mockClear();
      const unchanged = await restore(saved, { ...staging, name: "Renamed" });
      expect(unchanged.onDispose).not.toHaveBeenCalled();
      expect(state.showWarningMessage).not.toHaveBeenCalled();
    });

    it("loads a restored panel whose removed connection comes back", async () => {
      const opened = await openDirtyPanel(staging, false);
      const saved = opened.initialState;
      TablePanel.disposeAll();

      const removed = await restore(saved, undefined, false);
      await removed.panel.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(removed.panel.hostMessages().at(-1)?.type).toBe("tableError"),
      );

      removed.connection.setConnection(staging);
      removed.connection.configChanged();

      await vi.waitFor(() =>
        expect(tableInits(removed.panel).at(-1)?.payload).toMatchObject({
          intent: "initialize",
        }),
      );
      expect(removed.onDispose).not.toHaveBeenCalled();
    });

    it("keeps a restored panel open whose connection was removed and says so", async () => {
      const opened = await openDirtyPanel();
      const saved = opened.initialState;
      TablePanel.disposeAll();

      const clean = await restore(saved, { ...staging, host: "other" }, false);
      expect(clean.onDispose).not.toHaveBeenCalled();

      state.showWarningMessage.mockClear();
      const removed = await restore(saved, undefined);
      expect(removed.onDispose).not.toHaveBeenCalled();
      expect(state.showWarningMessage).not.toHaveBeenCalled();
      await removed.panel.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(removed.panel.hostMessages().at(-1)).toEqual({
          type: "tableError",
          payload: {
            error:
              "The connection this table belongs to no longer exists. Its unsaved changes cannot be applied.",
            retryable: false,
          },
        }),
      );
    });
  });
});

describe("PNL-2 unsavedChangesState message parsing", () => {
  it.each([
    [{ type: "unsavedChangesState" }],
    [{ type: "unsavedChangesState", payload: null }],
    [{ type: "unsavedChangesState", payload: {} }],
    [{ type: "unsavedChangesState", payload: { hasUnsavedChanges: "true" } }],
    [{ type: "unsavedChangesState", payload: { hasUnsavedChanges: 1 } }],
  ])("rejects malformed message %j", (message) => {
    expect(parseTablePanelMessage(message)).toBeNull();
  });

  it("accepts a boolean flag and ignores malformed updates in the panel", async () => {
    expect(
      parseTablePanelMessage({
        type: "unsavedChangesState",
        payload: { hasUnsavedChanges: false, extra: 1 },
      }),
    ).toEqual({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: false },
    });

    const s = await openDirtyPanel();
    await s.panel.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: "false" },
    });
    s.disconnect();
    expect(s.onDispose).not.toHaveBeenCalled();
  });
});
