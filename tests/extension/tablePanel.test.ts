import { BSON, BSONRegExp, Long } from "mongodb";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { REDIS_ALL_KEYS_TABLE } from "../../src/extension/dbDrivers/redisKeyspace";
import type { IDBDriver } from "../../src/extension/dbDrivers/types";
import { QueryPanelController } from "../../src/extension/panels/queryPanelController";
import { TablePanel } from "../../src/extension/panels/tablePanel";
import { TableReadService } from "../../src/extension/table/tableReadService";
import type { ChunkedExportData } from "../../src/extension/utils/exportService";
import { serializeJsonExportRecord } from "../../src/extension/utils/exportValueFormat";
import type { TableMutationPreviewPayload } from "../../src/shared/webviewContracts";
import {
  elasticsearchKeys,
  elasticsearchSourceMetadata,
} from "../support/elasticsearchIdentity";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

type MockColumn = { name: string; isPrimaryKey: boolean };

const getColumnsMock = vi.hoisted(() =>
  vi.fn(async (): Promise<MockColumn[]> => []),
);
const getPageMock = vi.hoisted(() =>
  vi.fn(async () => ({ rows: [], totalCount: 0, columns: [] })),
);
const getPageChunksCallMock = vi.hoisted(() => vi.fn());
const clearForConnectionMock = vi.hoisted(() => vi.fn<(id: string) => void>());
const prepareDeleteRowsPlanMock = vi.hoisted(() =>
  vi.fn<
    (
      connectionId: string,
      database: string,
      schema: string,
      table: string,
      primaryKeysList: Array<Record<string, unknown>>,
    ) => Promise<unknown | null>
  >(async () => null),
);
const prepareInsertRowMock = vi.hoisted(() =>
  vi.fn<() => Promise<unknown | null>>(async () => null),
);
const prepareApplyChangesPlanMock = vi.hoisted(() => vi.fn());
const confirmMutationPreviewMock = vi.hoisted(() =>
  vi.fn<
    (previewToken: string, operationId?: string) => Promise<unknown | null>
  >(async () => null),
);
const pendingPreviewControllerState = vi.hoisted(
  () => new Map<string, string>(),
);
const realPreviewControllerMode = vi.hoisted(() => ({ enabled: false }));
const executePreparedDeletePlanMock = vi.hoisted(() =>
  vi.fn<
    (
      plan: import("../../src/extension/tableDataService").PreparedDeletePlan,
    ) => Promise<void>
  >(),
);
const createApplyChangesPreviewMock = vi.hoisted(() => vi.fn());
const createInsertPreviewMock = vi.hoisted(() => vi.fn());
const createDeleteRowsPreviewMock = vi.hoisted(() => vi.fn());
const createWebviewShellMock = vi.hoisted(() => vi.fn(() => "<html></html>"));
const exportTableDataMock = vi.hoisted(() =>
  vi.fn<
    (options: {
      loadChunks: (signal: AbortSignal) => AsyncIterable<ChunkedExportData>;
    }) => Promise<void>
  >(),
);
const exportAllMock = vi.hoisted(() =>
  vi.fn<(...args: unknown[]) => AsyncIterable<ChunkedExportData>>(),
);

const vscodeMock = vi.hoisted(() => {
  const serializers = new Map<string, unknown>();
  const configurationListeners = new Set<
    (event: { affectsConfiguration: (section: string) => boolean }) => void
  >();
  const createWebviewPanel = vi.fn(() => {
    const disposeListeners = new Set<() => void>();
    const messageListeners = new Set<
      (message: unknown) => void | Promise<void>
    >();
    const panel = {
      title: "",
      webview: {
        html: "",
        postMessage: vi.fn(async (_message: unknown) => true),
        onDidReceiveMessage(
          listener: (message: unknown) => void | Promise<void>,
        ) {
          messageListeners.add(listener);
          return {
            dispose: () => {
              messageListeners.delete(listener);
            },
          };
        },
        async dispatchMessage(message: unknown) {
          for (const listener of messageListeners) {
            await listener(message);
          }
        },
      },
      onDidDispose(listener: () => void) {
        disposeListeners.add(listener);
        return {
          dispose: () => {
            disposeListeners.delete(listener);
          },
        };
      },
      dispose() {
        for (const listener of disposeListeners) {
          listener();
        }
      },
      reveal: vi.fn(),
    };
    return panel;
  });
  const registerWebviewPanelSerializer = vi.fn(
    (viewType: string, serializer: unknown) => {
      serializers.set(viewType, serializer);
      return { dispose: vi.fn() };
    },
  );

  return {
    createWebviewPanel,
    registerWebviewPanelSerializer,
    serializers,
    dispatchConfigurationChange(section: string) {
      const event = {
        affectsConfiguration: (candidate: string) => candidate === section,
      };
      for (const listener of configurationListeners) {
        listener(event);
      }
    },
    module: {
      ViewColumn: { One: 1 },
      window: {
        createWebviewPanel,
        registerWebviewPanelSerializer,
        showWarningMessage: vi.fn(),
        showErrorMessage: vi.fn(),
      },
      workspace: {
        onDidChangeConfiguration: vi.fn((listener) => {
          configurationListeners.add(listener);
          return {
            dispose: () => {
              configurationListeners.delete(listener);
            },
          };
        }),
      },
    },
  };
});

vi.mock("vscode", async () => {
  const { MockEventEmitter } = await import("../support/mockVscode");
  return {
    ...(await import("../support/mockVscode")).mockVscodeUriModule,
    ...vscodeMock.module,
    EventEmitter: MockEventEmitter,
  };
});

vi.mock("../../src/extension/utils/exportService", () => ({
  exportTableDataAsCsv: exportTableDataMock,
  exportTableDataAsJson: exportTableDataMock,
  exportQueryResultsAsCsv: vi.fn(),
  exportQueryResultsAsJson: vi.fn(),
}));

vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {
    htmlStyles: "height: 100%; overflow: hidden;",
    bodyStyles: "height: 100%; overflow: hidden;",
    rootStyles: "height: 100vh;",
  },
  FULLSCREEN_WEBVIEW_SHELL_LAYOUT: {
    htmlStyles: "height: 100%; overflow: hidden;",
    bodyStyles: "height: 100%; overflow: hidden;",
    rootStyles: "height: 100vh; overflow: hidden;",
  },
  WEBVIEW_SCROLLBAR_STYLES: "",
  MONACO_SCROLLBAR_STYLES: "",
  createWebviewShell: createWebviewShellMock,
}));

vi.mock("../../src/extension/tableDataService", () => ({
  TableDataService: class {
    getColumns = getColumnsMock;
    getPage = getPageMock;
    async *getPageChunks(...args: unknown[]) {
      getPageChunksCallMock(...args);
      const result = await (
        getPageMock as unknown as (
          ...pageArgs: unknown[]
        ) => ReturnType<typeof getPageMock>
      )(...args.slice(0, 8), true, args[8]);
      (args[9] as (() => void) | undefined)?.();
      yield { columns: result.columns, rows: result.rows };
    }
    exportAll = exportAllMock;
    prepareInsertRow = prepareInsertRowMock;
    prepareDeleteRowsPlan = prepareDeleteRowsPlanMock;
    executePreparedDeletePlan = executePreparedDeletePlanMock;
    clearForConnection = clearForConnectionMock;
  },
  prepareApplyChangesPlan: prepareApplyChangesPlanMock,
}));

vi.mock(
  "../../src/extension/panels/tableMutationPreviewController",
  async (importOriginal) => {
    const actual =
      await importOriginal<
        typeof import("../../src/extension/panels/tableMutationPreviewController")
      >();
    class MockTableMutationPreviewController {
      clear = vi.fn(() => pendingPreviewControllerState.clear());
      confirm = vi.fn((previewToken: string, operationId?: string) => {
        const pendingOperationId =
          pendingPreviewControllerState.get(previewToken);
        if (
          pendingOperationId === undefined ||
          (operationId && pendingOperationId !== operationId)
        ) {
          return Promise.resolve(null);
        }
        pendingPreviewControllerState.delete(previewToken);
        return confirmMutationPreviewMock(previewToken, operationId);
      });
      cancel = vi.fn((previewToken: string, operationId?: string) => {
        const pendingOperationId =
          pendingPreviewControllerState.get(previewToken);
        if (
          pendingOperationId !== undefined &&
          (!operationId || pendingOperationId === operationId)
        ) {
          pendingPreviewControllerState.delete(previewToken);
        }
      });
      createApplyChangesPreview = (...args: unknown[]) =>
        this.rememberPreview(createApplyChangesPreviewMock(...args));
      createInsertPreview = (...args: unknown[]) =>
        this.rememberPreview(createInsertPreviewMock(...args));
      createDeleteRowsPreview = (...args: unknown[]) =>
        this.rememberPreview(createDeleteRowsPreviewMock(...args));

      private rememberPreview<T>(preview: T): T {
        if (preview !== null && typeof preview === "object") {
          const payload = preview as {
            previewToken?: unknown;
            operationId?: unknown;
          };
          if (
            typeof payload.previewToken === "string" &&
            typeof payload.operationId === "string"
          ) {
            pendingPreviewControllerState.set(
              payload.previewToken,
              payload.operationId,
            );
          }
        }
        return preview;
      }
    }
    return {
      TableMutationPreviewController: vi.fn(function (
        options: ConstructorParameters<
          typeof actual.TableMutationPreviewController
        >[0],
      ) {
        return realPreviewControllerMode.enabled
          ? new actual.TableMutationPreviewController(options)
          : new MockTableMutationPreviewController();
      }),
    };
  },
);

function createdPanel() {
  return vscodeMock.createWebviewPanel.mock.results[0]?.value;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function lastMutationPreview(
  panel: ReturnType<typeof vscodeMock.createWebviewPanel>,
  operationId: string,
): TableMutationPreviewPayload {
  const message = panel.webview.postMessage.mock.calls
    .map(
      ([value]) =>
        value as { type: string; payload: TableMutationPreviewPayload },
    )
    .filter(
      (value) =>
        value.type === "tableMutationPreview" &&
        value.payload.operationId === operationId,
    )
    .at(-1);
  if (!message) throw new Error(`Expected preview for ${operationId}`);
  return message.payload;
}

function deletePreviewPlan(): import("../../src/extension/tableDataService").PreparedDeletePlan {
  return {
    connectionId: "conn-1",
    database: "db1",
    schema: "public",
    table: "restored_items",
    executionMode: "transaction",
    operations: [
      { sql: "DELETE FROM restored_items WHERE id = $1", params: [1] },
    ],
    previewStatements: ["DELETE FROM restored_items WHERE id = 1"],
    rowIdentities: [{ id: 1 }],
    verificationCriteriaList: [{ id: 1 }],
  };
}

describe("TablePanel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vscodeMock.module.window.showWarningMessage
      .mockReset()
      .mockResolvedValue("Export Anyway");
    TablePanel.disposeAll();
    vscodeMock.serializers.clear();
    pendingPreviewControllerState.clear();
    realPreviewControllerMode.enabled = false;
    executePreparedDeletePlanMock.mockReset();
    getColumnsMock.mockReset();
    getColumnsMock.mockResolvedValue([]);
    clearForConnectionMock.mockReset();
    getPageMock.mockReset();
    getPageMock.mockResolvedValue({ rows: [], totalCount: 0, columns: [] });
    exportAllMock.mockReset();
    prepareInsertRowMock.mockReset();
    prepareInsertRowMock.mockResolvedValue(null);
    prepareApplyChangesPlanMock.mockReset();
    confirmMutationPreviewMock.mockReset();
    confirmMutationPreviewMock.mockResolvedValue(null);
    createApplyChangesPreviewMock.mockReset();
    createInsertPreviewMock.mockReset();
    prepareDeleteRowsPlanMock.mockReset();
    prepareDeleteRowsPlanMock.mockResolvedValue(null);
    createApplyChangesPreviewMock.mockReturnValue({
      operationId: "op-1",
      previewToken: "apply-preview-token",
      kind: "applyChanges",
      title: "Apply changes to users",
      sql: "UPDATE users SET name = 'Ada' WHERE id = 1;",
      statementCount: 1,
    });
    createInsertPreviewMock.mockReturnValue({
      operationId: "op-1",
      previewToken: "insert-preview-token",
      kind: "insertRow",
      title: "Insert row into users",
      sql: "INSERT INTO users (id) VALUES (1);",
      statementCount: 1,
    });
    createDeleteRowsPreviewMock.mockReset();
    createDeleteRowsPreviewMock.mockReturnValue({
      operationId: "op-1",
      previewToken: "preview-token",
      kind: "deleteRows",
      title: "Apply changes to users",
      sql: "DELETE FROM users WHERE id = 1;",
      statementCount: 1,
    });
    createWebviewShellMock.mockClear();
  });

  async function openSchemaRefreshPath() {
    let refreshListener: ((connectionId?: string) => void) | undefined;
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main", type: "pg" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(
        (listener: (connectionId?: string) => void) => {
          refreshListener = listener;
          return { dispose: vi.fn() };
        },
      ),
      refreshSchemaCache: vi.fn((connectionId: string) =>
        refreshListener?.(connectionId),
      ),
      getDefaultPageSize: vi.fn(() => 25),
      getQueryRowLimit: vi.fn(() => 100),
      isConnected: vi.fn(() => true),
      getDriver: vi.fn(() => ({
        query: vi.fn(async () => ({ columns: [], rows: [], rowCount: 0 })),
      })),
      addToHistory: vi.fn(async () => undefined),
      getSkipTableMutationPreview: vi.fn(() => false),
    };
    getColumnsMock.mockResolvedValue([
      { name: "id", isPrimaryKey: true },
      { name: "name", isPrimaryKey: false },
    ]);
    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );
    const panel = createdPanel();
    if (!panel) throw new Error("Expected table panel");
    await panel.webview.dispatchMessage({ type: "ready" });
    const controller = new QueryPanelController(connectionManager as never, {
      getActiveConnectionId: () => "conn-1",
      getInitialConnectionId: () => "conn-1",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });
    const refresh = async (
      columns: MockColumn[] = [
        { name: "id", isPrimaryKey: true },
        { name: "renamed", isPrimaryKey: false },
      ],
    ) => {
      getColumnsMock.mockResolvedValue(columns);
      await controller.handleMessage({
        type: "executeQuery",
        payload: {
          queryText: "ALTER TABLE users RENAME COLUMN name TO renamed",
        },
      });
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({
            intent: "metadataRefresh",
            columns,
          }),
        }),
      );
    };
    return { panel, refresh, connectionManager };
  }

  it("restores serialized table panels from their persisted initial state", async () => {
    const { connectionManager } = await openSchemaRefreshPath();
    TablePanel.registerSerializer(
      { extensionUri: {} } as never,
      connectionManager as never,
    );
    const serializer = vscodeMock.serializers.get("rapidb.tablePanel") as {
      deserializeWebviewPanel(panel: unknown, state: unknown): Promise<void>;
    };
    const panel = vscodeMock.createWebviewPanel();

    await serializer.deserializeWebviewPanel(panel, {
      initialState: {
        view: "table",
        connectionId: "conn-2",
        database: "db2",
        schema: "public",
        table: "restored_items",
        isView: false,
        objectKind: "table",
      },
    });

    expect(panel.webview.html).toBe("<html></html>");
    expect(panel.title).toContain("restored_items");
    TablePanel.disposeAll();
  });

  it.each([
    "aux",
    "temp",
    "main",
  ])("does not restore a SQLite %s draft unless it belongs to main", async (schema) => {
    const { connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "SQLite",
      type: "sqlite",
    });
    TablePanel.registerSerializer(
      { extensionUri: {} } as never,
      connectionManager as never,
    );
    const serializer = vscodeMock.serializers.get("rapidb.tablePanel") as {
      deserializeWebviewPanel(panel: unknown, state: unknown): Promise<void>;
    };
    const panel = vscodeMock.createWebviewPanel();
    const onDispose = vi.fn();
    panel.onDidDispose(onDispose);
    await serializer.deserializeWebviewPanel(panel, {
      initialState: {
        view: "table",
        connectionId: "conn-2",
        database: schema,
        schema,
        table: "restored_items",
      },
      tableDraft: { newRows: [{ label: { value: "old draft" } }] },
    });
    if (schema === "main") {
      expect(onDispose).not.toHaveBeenCalled();
      expect(panel.webview.html).toBe("<html></html>");
    } else {
      expect(onDispose).toHaveBeenCalledOnce();
      expect(vscodeMock.module.window.showWarningMessage).toHaveBeenCalledWith(
        expect.stringContaining("attachment identity cannot be verified"),
      );
    }
  });

  function lazyRestoreRegistryFixture() {
    const refreshListeners = new Set<(id?: string) => void>();
    const invalidationListeners = new Set<(id: string) => void>();
    const disconnectListeners = new Set<(id: string) => void>();
    const context = { extensionUri: {} };
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main", type: "pg" })),
      getDefaultPageSize: vi.fn(() => 25),
      isConnected: vi.fn(() => true),
      getDriver: vi.fn(() => ({})),
      onDidRefreshSchemas: (listener: (id?: string) => void) => {
        refreshListeners.add(listener);
        return { dispose: () => refreshListeners.delete(listener) };
      },
      onDidInvalidateConnectionMetadata: (listener: (id: string) => void) => {
        invalidationListeners.add(listener);
        return { dispose: () => invalidationListeners.delete(listener) };
      },
      getConnectionLoss: vi.fn<
        () => { at: number; summary: string; detail?: string } | undefined
      >(() => undefined),
      onDidDisconnect: (listener: (id: string) => void) => {
        disconnectListeners.add(listener);
        return { dispose: () => disconnectListeners.delete(listener) };
      },
    };
    const initialState = {
      view: "table",
      connectionId: "conn-1",
      database: "db1",
      schema: "public",
      table: "users",
      isView: false,
      objectKind: "table",
    };
    TablePanel.registerSerializer(context as never, connectionManager as never);
    const serializer = vscodeMock.serializers.get("rapidb.tablePanel") as {
      deserializeWebviewPanel(panel: unknown, state: unknown): Promise<void>;
    };
    const open = () => {
      TablePanel.createOrShow(
        context as never,
        connectionManager as never,
        "conn-1",
        "db1",
        "public",
        "users",
      );
    };
    const restore = async (name: string) => {
      const state = {
        initialState: { ...initialState },
        tableDraft: {
          tableKey: JSON.stringify(["conn-1", "db1", "public", "users"]),
          restoreState: { entries: [] },
          newRows: [{ name: { value: name } }],
        },
        tableReadEpoch: 17,
      };
      const snapshot = structuredClone(state);
      const panel = vscodeMock.createWebviewPanel();
      const onDispose = vi.fn();
      panel.onDidDispose(onDispose);
      await serializer.deserializeWebviewPanel(panel, state);
      return { panel, state, snapshot, onDispose };
    };
    return {
      open,
      restore,
      refresh: () => {
        for (const listener of refreshListeners) listener("conn-1");
      },
      invalidate: () => {
        for (const listener of invalidationListeners) listener("conn-1");
      },
      disconnect: () => {
        for (const listener of disconnectListeners) listener("conn-1");
      },
      refreshListeners,
      invalidationListeners,
      disconnectListeners,
      connectionManager,
    };
  }

  it("preserves distinct late-restored drafts without replacing Explorer's reuse owner", async () => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const fresh = createdPanel();
    const onFreshDispose = vi.fn();
    fresh.onDidDispose(onFreshDispose);
    await fresh.webview.dispatchMessage({ type: "ready" });
    const first = await fixture.restore("saved draft A");
    const second = await fixture.restore("saved draft B");

    expect(getColumnsMock).toHaveBeenCalledOnce();
    for (const restored of [first, second]) {
      expect(restored.panel.webview.html).toBe("<html></html>");
      expect(restored.panel.title).toContain("public.users");
      expect(restored.panel.webview.postMessage).not.toHaveBeenCalled();
      expect(restored.onDispose).not.toHaveBeenCalled();
      expect(restored.state).toEqual(restored.snapshot);
      await restored.panel.webview.dispatchMessage({ type: "ready" });
      expect(
        restored.panel.webview.postMessage,
      ).toHaveBeenCalledExactlyOnceWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "initialize" }),
      });
    }
    fixture.open();
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(3);
    expect(fresh.reveal).toHaveBeenCalledExactlyOnceWith(1);
    expect(first.panel.reveal).not.toHaveBeenCalled();
    expect(second.panel.reveal).not.toHaveBeenCalled();
    expect(onFreshDispose).not.toHaveBeenCalled();

    fixture.refresh();
    await vi.waitFor(() => {
      for (const panel of [fresh, first.panel, second.panel]) {
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({ intent: "metadataRefresh" }),
        });
      }
    });
    fixture.invalidate();
    for (const panel of [fresh, first.panel, second.panel]) {
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableConnectionInvalidated",
        payload: {
          message:
            'Connection "Main" is connected again. Refresh to load the current data.',
          action: "refresh",
        },
      });
    }
    expect(first.state).toEqual(first.snapshot);
    expect(second.state).toEqual(second.snapshot);
    expect(first.state.tableDraft).not.toEqual(second.state.tableDraft);

    fresh.dispose();
    fixture.open();
    expect(first.panel.reveal).toHaveBeenCalledExactlyOnceWith(1);
    expect(second.panel.reveal).not.toHaveBeenCalled();
    first.panel.dispose();
    fixture.open();
    expect(second.panel.reveal).toHaveBeenCalledExactlyOnceWith(1);
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(3);
    TablePanel.disposeAll();
    expect(second.onDispose).toHaveBeenCalledOnce();
  });

  it.each([
    "fresh",
    "restored",
  ] as const)("reuses the surviving same-table panel when closing %s first", async (closeFirst) => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const fresh = createdPanel();
    const restored = await fixture.restore("late draft");
    const closing = closeFirst === "fresh" ? fresh : restored.panel;
    const surviving = closeFirst === "fresh" ? restored.panel : fresh;
    const onSurvivorDispose = vi.fn();
    surviving.onDidDispose(onSurvivorDispose);
    closing.dispose();
    fixture.open();
    fixture.open();
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(2);
    expect(surviving.reveal).toHaveBeenCalledTimes(2);
    expect(closing.reveal).not.toHaveBeenCalled();
    expect(onSurvivorDispose).not.toHaveBeenCalled();

    surviving.dispose();
    fixture.open();
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(3);
    TablePanel.disposeAll();
    expect(onSurvivorDispose).toHaveBeenCalledOnce();
    expect(fixture.refreshListeners.size).toBe(0);
    expect(fixture.invalidationListeners.size).toBe(0);
    expect(fixture.disconnectListeners.size).toBe(0);
  });

  it.each([
    "create-first",
    "restore-first",
  ] as const)("disposeAll closes every same-table instance after %s registration", async (order) => {
    const fixture = lazyRestoreRegistryFixture();
    let first: ReturnType<typeof vscodeMock.createWebviewPanel>;
    if (order === "create-first") {
      fixture.open();
      first = createdPanel();
    } else {
      first = (await fixture.restore("first saved draft")).panel;
    }
    const onFirstDispose = vi.fn();
    first.onDidDispose(onFirstDispose);
    const second = await fixture.restore("second saved draft");
    const third = await fixture.restore("third saved draft");
    fixture.open();
    expect(first.reveal).toHaveBeenCalledExactlyOnceWith(1);
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(3);
    TablePanel.disposeAll();
    TablePanel.disposeAll();
    expect(onFirstDispose).toHaveBeenCalledOnce();
    expect(second.onDispose).toHaveBeenCalledOnce();
    expect(third.onDispose).toHaveBeenCalledOnce();
    expect(fixture.refreshListeners.size).toBe(0);
    expect(fixture.invalidationListeners.size).toBe(0);
    expect(fixture.disconnectListeners.size).toBe(0);
    fixture.open();
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(4);
    TablePanel.disposeAll();
  });

  it("keeps a clean panel open without a notification after a lost connection and after a manual disconnect", async () => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const panel = createdPanel();
    const onDispose = vi.fn();
    panel.onDidDispose(onDispose);
    const warnings = vscodeMock.module.window.showWarningMessage as ReturnType<
      typeof vi.fn
    >;
    warnings.mockClear();

    fixture.connectionManager.getConnectionLoss.mockReturnValue({
      at: Date.now(),
      summary: "The database server refused the connection.",
    });
    fixture.disconnect();

    expect(onDispose).not.toHaveBeenCalled();
    expect(warnings).not.toHaveBeenCalled();

    fixture.connectionManager.getConnectionLoss.mockReturnValue(undefined);
    fixture.disconnect();

    expect(onDispose).not.toHaveBeenCalled();
    expect(warnings).not.toHaveBeenCalled();
    TablePanel.disposeAll();
  });

  it("disconnect closes indexed and late-restored same-table panels", async () => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const fresh = createdPanel();
    const onFreshDispose = vi.fn();
    fresh.onDidDispose(onFreshDispose);
    const restored = await fixture.restore("saved draft");
    fixture.disconnect();
    TablePanel.disposeAll();
    expect(onFreshDispose).toHaveBeenCalledOnce();
    expect(restored.onDispose).toHaveBeenCalledOnce();
    fixture.open();
    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(3);
    TablePanel.disposeAll();
  });

  async function restoreDisconnectedPanel() {
    const connected = new Set<string>();
    const connectListeners = new Set<() => void>();
    const disconnectListeners = new Set<(id: string) => void>();
    let reconnectBlock: string | undefined;
    let readOnly = true;
    const columns = [{ name: "id", isPrimaryKey: true }];
    const driver = { describeColumns: vi.fn(async () => columns) };
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Restored", type: "pg", readOnly })),
      getDefaultPageSize: vi.fn(() => 25),
      isConnected: vi.fn((id: string) => connected.has(id)),
      getDriver: vi.fn((id: string) =>
        connected.has(id) ? driver : undefined,
      ),
      getAutomaticReconnectBlockReason: vi.fn(() => reconnectBlock),
      connectTo: vi.fn(async (id: string, intent: string = "automatic") => {
        if (intent === "automatic" && reconnectBlock) {
          throw new Error(reconnectBlock);
        }
        if (intent === "explicit" && id === "conn-1")
          reconnectBlock = undefined;
        connected.add(id);
        for (const listener of connectListeners) listener();
      }),
      onDidConnect: vi.fn((listener: () => void) => {
        connectListeners.add(listener);
        return { dispose: vi.fn(() => connectListeners.delete(listener)) };
      }),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn((listener: (id: string) => void) => {
        disconnectListeners.add(listener);
        return { dispose: vi.fn(() => disconnectListeners.delete(listener)) };
      }),
    };
    const reads = new TableReadService(connectionManager as never);
    clearForConnectionMock.mockImplementation((id) =>
      reads.clearForConnection(id),
    );
    getColumnsMock.mockImplementation(async () => {
      await reads.getColumns("conn-1", "db1", "public", "restored_items");
      return columns;
    });
    TablePanel.registerSerializer(
      { extensionUri: {} } as never,
      connectionManager as never,
    );
    const serializer = vscodeMock.serializers.get("rapidb.tablePanel") as {
      deserializeWebviewPanel(panel: unknown, state: unknown): Promise<void>;
    };
    const panel = vscodeMock.createWebviewPanel();
    await serializer.deserializeWebviewPanel(panel, {
      initialState: {
        connectionId: "conn-1",
        database: "db1",
        schema: "public",
        table: "restored_items",
      },
    });
    return {
      panel,
      connectionManager,
      driver,
      columns,
      connected,
      connectListeners,
      setReconnectBlock: (reason: string) => {
        reconnectBlock = reason;
      },
      setReadOnly: (value: boolean) => {
        readOnly = value;
      },
      disconnect: () => {
        connected.delete("conn-1");
        for (const listener of disconnectListeners) listener("conn-1");
      },
    };
  }

  it("connects a restored disconnected panel on actual ready before reading metadata", async () => {
    const { panel, connectionManager, driver, columns } =
      await restoreDisconnectedPanel();
    expect(connectionManager.connectTo).not.toHaveBeenCalled();
    expect(getColumnsMock).not.toHaveBeenCalled();

    await panel.webview.dispatchMessage({ type: "ready" });

    expect(connectionManager.connectTo).toHaveBeenCalledExactlyOnceWith(
      "conn-1",
      "automatic",
    );
    expect(driver.describeColumns).toHaveBeenCalledExactlyOnceWith(
      "db1",
      "public",
      "restored_items",
    );
    expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith({
      type: "tableInit",
      payload: {
        intent: "initialize",
        columns,
        primaryKeyColumns: ["id"],
        isView: false,
        connectionReadOnly: true,
        connectionSessionKey: expect.any(String),
      },
    });
    await connectionManager.connectTo("conn-2", "explicit");
    expect(getColumnsMock).toHaveBeenCalledOnce();
  });

  it("preserves the automatic reconnect block and retries initialization after explicit Connect", async () => {
    const { panel, connectionManager, setReconnectBlock, setReadOnly } =
      await restoreDisconnectedPanel();
    const reason = "Automatic reconnect blocked. Use Connect explicitly.";
    setReconnectBlock(reason);
    await panel.webview.dispatchMessage({ type: "ready" });
    expect(connectionManager.connectTo).not.toHaveBeenCalled();
    expect(getColumnsMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableError",
      payload: { error: reason },
    });

    await connectionManager.connectTo("conn-2", "explicit");
    expect(getColumnsMock).not.toHaveBeenCalled();
    setReadOnly(false);
    await connectionManager.connectTo("conn-1", "explicit");
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({
          intent: "initialize",
          connectionReadOnly: false,
        }),
      }),
    );
    expect(getColumnsMock).toHaveBeenCalledOnce();
    expect(connectionManager.connectTo.mock.calls).toEqual([
      ["conn-2", "explicit"],
      ["conn-1", "explicit"],
    ]);
  });

  it("retries a restored panel after its automatic connection attempt failed", async () => {
    const { panel, connectionManager } = await restoreDisconnectedPanel();
    connectionManager.connectTo.mockRejectedValueOnce(
      new Error("Connection refused"),
    );
    await panel.webview.dispatchMessage({ type: "ready" });
    expect(getColumnsMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableError",
      payload: { error: "Connection refused" },
    });
    await connectionManager.connectTo("conn-1", "explicit");
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "initialize" }),
      }),
    );
    expect(getColumnsMock).toHaveBeenCalledOnce();
  });

  it("does not initialize a restored panel on Connect until its webview sends ready", async () => {
    const { panel, connectionManager } = await restoreDisconnectedPanel();
    await connectionManager.connectTo("conn-1", "explicit");
    expect(getColumnsMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).not.toHaveBeenCalled();
    await panel.webview.dispatchMessage({ type: "ready" });
    expect(getColumnsMock).toHaveBeenCalledOnce();
    expect(connectionManager.connectTo).toHaveBeenCalledOnce();
  });

  it("does not reload an initialized table when a later Connect event fires", async () => {
    const { panel, connectionManager } = await restoreDisconnectedPanel();
    await panel.webview.dispatchMessage({ type: "ready" });
    await connectionManager.connectTo("conn-1", "explicit");
    expect(getColumnsMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).toHaveBeenCalledOnce();
  });

  it("deduplicates ready and Connect initialization while connecting", async () => {
    const { panel, connectionManager, connected, connectListeners } =
      await restoreDisconnectedPanel();
    const pending = deferred<void>();
    connectionManager.connectTo.mockImplementationOnce(() => pending.promise);
    const first = panel.webview.dispatchMessage({ type: "ready" });
    const second = panel.webview.dispatchMessage({ type: "ready" });
    expect(connectionManager.connectTo).toHaveBeenCalledOnce();
    connected.add("conn-1");
    for (const listener of connectListeners) listener();
    pending.resolve();
    await Promise.all([first, second]);
    expect(getColumnsMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).toHaveBeenCalledOnce();
  });

  it("does not lose Connect while the initial error is still being delivered", async () => {
    const { panel, connectionManager, setReconnectBlock } =
      await restoreDisconnectedPanel();
    setReconnectBlock("Use explicit Connect");
    const delivery = deferred<boolean>();
    panel.webview.postMessage.mockImplementationOnce(() => delivery.promise);
    const ready = panel.webview.dispatchMessage({ type: "ready" });
    await connectionManager.connectTo("conn-1", "explicit");
    expect(getColumnsMock).not.toHaveBeenCalled();
    delivery.resolve(true);
    await ready;
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "initialize" }),
      }),
    );
    expect(getColumnsMock).toHaveBeenCalledOnce();
  });

  it("rejects a cancelled connect that resolves without establishing a driver", async () => {
    const { panel, connectionManager } = await restoreDisconnectedPanel();
    connectionManager.connectTo.mockResolvedValueOnce();
    await panel.webview.dispatchMessage({ type: "ready" });
    expect(getColumnsMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith({
      type: "tableError",
      payload: { error: 'Connection "Restored" is disconnected.' },
    });
  });

  it("keeps a panel open after a manual disconnect during its first connect and loads it on the next connect", async () => {
    const { panel, connectionManager, disconnect } =
      await restoreDisconnectedPanel();
    const onDispose = vi.fn();
    panel.onDidDispose(onDispose);
    const pending = deferred<void>();
    connectionManager.connectTo.mockImplementationOnce(() => pending.promise);
    const ready = panel.webview.dispatchMessage({ type: "ready" });
    disconnect();
    pending.resolve();
    await ready;
    expect(onDispose).not.toHaveBeenCalled();
    expect(getColumnsMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith({
      type: "tableError",
      payload: { error: 'Connection "Restored" is disconnected.' },
    });
    await connectionManager.connectTo("conn-1", "explicit");
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "initialize" }),
      }),
    );
  });

  it("does not publish late initialization metadata after dispose", async () => {
    const { panel, connectionManager } = await restoreDisconnectedPanel();
    const pending = deferred<MockColumn[]>();
    getColumnsMock.mockImplementationOnce(() => pending.promise);
    const ready = panel.webview.dispatchMessage({ type: "ready" });
    await vi.waitFor(() => expect(getColumnsMock).toHaveBeenCalledOnce());
    panel.dispose();
    pending.resolve([{ name: "late_id", isPrimaryKey: true }]);
    await ready;
    await connectionManager.connectTo("conn-1", "explicit");
    expect(getColumnsMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).not.toHaveBeenCalled();
  });

  async function restoreWithRealConnectionManager({
    realPreviews = false,
    host = "localhost",
  } = {}) {
    realPreviewControllerMode.enabled = realPreviews;
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Restored",
        type: "pg",
        host,
        database: "db1",
        username: "postgres",
        readOnly: !realPreviews,
      },
    ]);
    const context = { ...createExtensionContextStub(), extensionUri: {} };
    const manager = new ConnectionManager(context as never, store);
    let disconnectDelay: Promise<void> | undefined;
    let connectDelay: Promise<void> | undefined;
    let columns = [{ name: "id", isPrimaryKey: true }];
    let serverHost = host;
    const driverFactory = vi.fn(() => {
      let connected = false;
      const driverColumns = columns;
      const query = vi.fn(
        async (
          _sql: string,
          _params?: unknown[],
          _options?: { database?: string },
        ) => ({ columns: [], rows: [], rowCount: 1 }),
      );
      return {
        targetHost: serverHost,
        connect: vi.fn(async () => {
          await connectDelay;
          connected = true;
        }),
        disconnect: vi.fn(async () => {
          connected = false;
          await disconnectDelay;
        }),
        isConnected: vi.fn(() => connected),
        onDidLoseConnection: vi.fn((_listener: (error: unknown) => void) => ({
          dispose: vi.fn(),
        })),
        describeColumns: vi.fn(async () => driverColumns),
        query,
        qualifiedTableName: vi.fn(() => "restored_items"),
        quoteIdentifier: vi.fn((name: string) => `"${name}"`),
        buildInsertValueExpr: vi.fn(
          (_column: unknown, index: number) => `$${index}`,
        ),
        runTransaction: vi.fn(
          async (operations: Array<{ sql: string; params?: unknown[] }>) => {
            for (const operation of operations)
              await query(operation.sql, operation.params);
          },
        ),
      };
    });
    vi.spyOn(
      manager as unknown as { createDriver(): IDBDriver },
      "createDriver",
    ).mockImplementation(() => driverFactory() as unknown as IDBDriver);
    await manager.connectTo("conn-1", "explicit");
    const driver = driverFactory.mock.results[0].value;
    const reads = new TableReadService(manager);
    if (realPreviews) {
      const { TableMutationService } = await import(
        "../../src/extension/table/tableMutationService"
      );
      const mutations = new TableMutationService(manager, reads);
      executePreparedDeletePlanMock.mockImplementation((plan) =>
        mutations.executePreparedDeletePlan(plan),
      );
    }
    clearForConnectionMock.mockImplementation((id) =>
      reads.clearForConnection(id),
    );
    getColumnsMock.mockImplementation(async () => {
      const described = await reads.getColumns(
        "conn-1",
        "db1",
        "public",
        "restored_items",
      );
      return described.map((column) => ({
        name: column.name,
        isPrimaryKey: column.isPrimaryKey === true,
      }));
    });
    TablePanel.registerSerializer(context as never, manager);
    const serializer = vscodeMock.serializers.get("rapidb.tablePanel") as {
      deserializeWebviewPanel(panel: unknown, state: unknown): Promise<void>;
    };
    const panel = vscodeMock.createWebviewPanel();
    await serializer.deserializeWebviewPanel(panel, {
      initialState: {
        connectionId: "conn-1",
        database: "db1",
        schema: "public",
        table: "restored_items",
      },
    });
    const onDispose = vi.fn();
    panel.onDidDispose(onDispose);
    return {
      manager,
      panel,
      driver,
      driverFactory,
      onDispose,
      setNextColumns: (next: MockColumn[]) => {
        columns = next;
      },
      setServerHost: (next: string) => {
        serverHost = next;
      },
      setDisconnectDelay: (delay?: Promise<void>) => {
        disconnectDelay = delay;
      },
      setConnectDelay: (delay?: Promise<void>) => {
        connectDelay = delay;
      },
    };
  }

  it("does not let restored ready reconnect over a manual Disconnect already in progress", async () => {
    const {
      manager,
      panel,
      driver,
      driverFactory,
      onDispose,
      setDisconnectDelay,
    } = await restoreWithRealConnectionManager();
    const cleanup = deferred<void>();
    setDisconnectDelay(cleanup.promise);
    const onConnect = vi.fn();
    const onDisconnect = vi.fn();
    manager.onDidConnect(onConnect);
    manager.onDidDisconnect(onDisconnect);
    const disconnect = manager.disconnectFrom("conn-1");
    try {
      await vi.waitFor(() => expect(driver.disconnect).toHaveBeenCalledOnce());
      expect(manager.isConnected("conn-1")).toBe(false);
      expect(onDisconnect).not.toHaveBeenCalled();
      expect(onDispose).not.toHaveBeenCalled();
      await panel.webview.dispatchMessage({ type: "ready" });
      expect(driverFactory).toHaveBeenCalledOnce();
      expect(getColumnsMock).not.toHaveBeenCalled();
      expect(manager.isConnecting("conn-1")).toBe(false);
      expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith({
        type: "tableError",
        payload: { error: expect.stringContaining("Disconnect in progress") },
      });
      cleanup.resolve();
      await disconnect;
      expect(onDispose).not.toHaveBeenCalled();
      expect(onDisconnect).toHaveBeenCalledExactlyOnceWith("conn-1");
      expect(onConnect).not.toHaveBeenCalled();
      expect(manager.getDriver("conn-1")).toBeUndefined();
      expect(driverFactory).toHaveBeenCalledOnce();
    } finally {
      cleanup.resolve();
      setDisconnectDelay();
      await disconnect;
      await manager.dispose();
    }
  });

  it("keeps the restored panel alive when automatic Connect replaces a retained disconnected driver", async () => {
    const {
      manager,
      panel,
      driver,
      driverFactory,
      onDispose,
      setDisconnectDelay,
    } = await restoreWithRealConnectionManager();
    await driver.disconnect();
    expect(manager.isConnected("conn-1")).toBe(false);
    expect(manager.getDriver("conn-1")).toBe(driver);
    const cleanup = deferred<void>();
    setDisconnectDelay(cleanup.promise);
    const onDisconnect = vi.fn();
    manager.onDidDisconnect(onDisconnect);
    const ready = panel.webview.dispatchMessage({ type: "ready" });
    try {
      await vi.waitFor(() =>
        expect(driver.disconnect).toHaveBeenCalledTimes(2),
      );
      expect(onDispose).not.toHaveBeenCalled();
      cleanup.resolve();
      await ready;
      expect(manager.isConnected("conn-1")).toBe(true);
      expect(driverFactory).toHaveBeenCalledTimes(2);
      expect(onDisconnect).not.toHaveBeenCalled();
      expect(onDispose).not.toHaveBeenCalled();
      expect(getColumnsMock).toHaveBeenCalledOnce();
      expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith({
        type: "tableInit",
        payload: expect.objectContaining({
          intent: "initialize",
          connectionReadOnly: true,
        }),
      });
      setDisconnectDelay();
      await manager.disconnectFrom("conn-1");
      expect(onDisconnect).toHaveBeenCalledExactlyOnceWith("conn-1");
      expect(onDispose).not.toHaveBeenCalled();
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableConnectionInvalidated",
        payload: {
          message: 'Connection "Restored" is disconnected.',
          action: "reconnect",
        },
      });
    } finally {
      cleanup.resolve();
      setDisconnectDelay();
      await ready;
      await manager.dispose();
    }
  });

  it("keeps the restored panel open without loading it for manual Disconnect during stale-driver replacement", async () => {
    const {
      manager,
      panel,
      driver,
      driverFactory,
      onDispose,
      setDisconnectDelay,
    } = await restoreWithRealConnectionManager();
    await driver.disconnect();
    const cleanup = deferred<void>();
    setDisconnectDelay(cleanup.promise);
    const onDisconnect = vi.fn();
    const onConnect = vi.fn();
    manager.onDidDisconnect(onDisconnect);
    manager.onDidConnect(onConnect);
    const ready = panel.webview.dispatchMessage({ type: "ready" });
    let disconnect: Promise<void> | undefined;
    try {
      await vi.waitFor(() =>
        expect(driver.disconnect).toHaveBeenCalledTimes(2),
      );
      disconnect = manager.disconnectFrom("conn-1");
      cleanup.resolve();
      await Promise.all([ready, disconnect]);
      expect(onDisconnect).toHaveBeenCalledExactlyOnceWith("conn-1");
      expect(onDispose).not.toHaveBeenCalled();
      expect(onConnect).not.toHaveBeenCalled();
      expect(manager.getDriver("conn-1")).toBeUndefined();
      expect(driverFactory).toHaveBeenCalledOnce();
      expect(getColumnsMock).not.toHaveBeenCalled();
      expect(panel.webview.postMessage).not.toHaveBeenCalledWith({
        type: "tableInit",
        payload: expect.anything(),
      });
    } finally {
      cleanup.resolve();
      setDisconnectDelay();
      await Promise.all([ready, disconnect]);
      await manager.dispose();
    }
  });

  it("tells an open table that the connection was lost and how to get it back", async () => {
    const { manager, panel, driver } = await restoreWithRealConnectionManager();
    await panel.webview.dispatchMessage({ type: "ready" });
    try {
      const reportLoss = driver.onDidLoseConnection.mock.calls[0]?.[0];
      reportLoss?.(
        Object.assign(new Error("read EADDRNOTAVAIL"), {
          code: "EADDRNOTAVAIL",
        }),
      );

      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableConnectionInvalidated",
          payload: {
            message:
              "The database server is unreachable: the network path to it is unavailable. Details: read EADDRNOTAVAIL",
            action: "reconnect",
          },
        }),
      );
      expect(manager.isConnected("conn-1")).toBe(false);
    } finally {
      await manager.dispose();
    }
  });

  it.each([
    "cached",
    "in-flight refresh",
  ] as const)("reloads an initialized TablePanel's %s metadata after retained-driver replacement", async (mode) => {
    const { manager, panel, driver, onDispose, setNextColumns } =
      await restoreWithRealConnectionManager();
    const oldRefresh = deferred<MockColumn[]>();
    let oldMetadataRequest: Promise<MockColumn[]> | undefined;
    const newColumns = [{ name: "new_id", isPrimaryKey: true }];
    await panel.webview.dispatchMessage({ type: "ready" });
    try {
      if (mode === "in-flight refresh") {
        driver.describeColumns.mockImplementationOnce(() => oldRefresh.promise);
        manager.refreshSchemaCache("conn-1");
        await vi.waitFor(() =>
          expect(driver.describeColumns).toHaveBeenCalledTimes(2),
        );
        oldMetadataRequest = getColumnsMock.mock.results.at(-1)?.value;
      }
      await driver.disconnect();
      setNextColumns(newColumns);
      await manager.connectTo("conn-1");
      await panel.webview.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({
            intent: "connectionRefresh",
            columns: newColumns,
          }),
        }),
      );
      expect(onDispose).not.toHaveBeenCalled();
      oldRefresh.resolve([{ name: "obsolete_id", isPrimaryKey: true }]);
      await oldMetadataRequest;
      await Promise.resolve();
      expect(panel.webview.postMessage).toHaveBeenCalledTimes(4);
      expect(panel.webview.postMessage).toHaveBeenNthCalledWith(2, {
        type: "tableConnectionInvalidated",
        payload: { message: 'Connecting to "Restored"…' },
      });
      expect(panel.webview.postMessage).toHaveBeenNthCalledWith(3, {
        type: "tableConnectionInvalidated",
        payload: {
          message:
            'Connection "Restored" is connected again. Refresh to load the current data.',
          action: "refresh",
        },
      });
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({
          intent: "connectionRefresh",
          columns: newColumns,
        }),
      });
    } finally {
      oldRefresh.resolve([]);
      await manager.dispose();
    }
  });

  it.each([
    "success",
    "error",
  ] as const)("initializes the new session before a lost initialization settles with %s", async (outcome) => {
    const { manager, panel, driver, setNextColumns } =
      await restoreWithRealConnectionManager();
    const lostMetadata = deferred<MockColumn[]>();
    const laterMetadata = deferred<MockColumn[]>();
    driver.describeColumns.mockImplementationOnce(() => lostMetadata.promise);
    const oldReady = panel.webview.dispatchMessage({ type: "ready" });
    const currentColumns = [{ name: "current_id", isPrimaryKey: true }];
    try {
      await vi.waitFor(() =>
        expect(driver.describeColumns).toHaveBeenCalledOnce(),
      );
      await driver.disconnect();
      setNextColumns(currentColumns);
      await manager.connectTo("conn-1");
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith({
          type: "tableInit",
          payload: expect.objectContaining({
            intent: "initialize",
            columns: currentColumns,
          }),
        }),
      );
      expect(getColumnsMock).toHaveBeenCalledTimes(2);

      getColumnsMock.mockImplementationOnce(() => laterMetadata.promise);
      const currentReady = panel.webview.dispatchMessage({ type: "ready" });
      await vi.waitFor(() => expect(getColumnsMock).toHaveBeenCalledTimes(3));
      if (outcome === "success")
        lostMetadata.resolve([{ name: "lost_id", isPrimaryKey: true }]);
      else lostMetadata.reject(new Error("Lost session error"));
      await oldReady;
      const duplicateReady = panel.webview.dispatchMessage({ type: "ready" });
      expect(getColumnsMock).toHaveBeenCalledTimes(3);
      expect(panel.webview.postMessage).toHaveBeenCalledOnce();
      laterMetadata.resolve(currentColumns);
      await Promise.all([currentReady, duplicateReady]);
      expect(panel.webview.postMessage).toHaveBeenCalledTimes(2);
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ columns: currentColumns }),
      });
    } finally {
      lostMetadata.resolve([]);
      laterMetadata.resolve(currentColumns);
      await oldReady;
      await manager.dispose();
    }
  });

  it.each([
    "data",
    "error",
  ] as const)("suppresses old-session page %s after a same-columns reconnect and publishes the current read", async (outcome) => {
    const { manager, panel, driver } = await restoreWithRealConnectionManager();
    await panel.webview.dispatchMessage({ type: "ready" });
    const oldPage = deferred<{
      rows: never[];
      totalCount: number;
      columns: never[];
    }>();
    getPageMock.mockImplementationOnce(() => oldPage.promise);
    const fetching = panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 11, page: 1 },
    });
    try {
      await vi.waitFor(() => expect(getPageMock).toHaveBeenCalledOnce());
      await driver.disconnect();
      await manager.connectTo("conn-1");
      await panel.webview.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({
            intent: "connectionRefresh",
            columns: [{ name: "id", isPrimaryKey: true }],
          }),
        }),
      );
      getPageMock.mockResolvedValueOnce({
        rows: [{ id: 2 }] as never,
        totalCount: 1,
        columns: [],
      });
      await panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId: 12, page: 1 },
      });
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableData",
        payload: expect.objectContaining({ fetchId: 12, rows: [{ id: 2 }] }),
      });
      const postCount = panel.webview.postMessage.mock.calls.length;
      if (outcome === "data")
        oldPage.resolve({
          rows: [{ id: 91 }] as never,
          totalCount: 1,
          columns: [],
        });
      else oldPage.reject(new Error("Old connection read failed"));
      await fetching;
      expect(panel.webview.postMessage).toHaveBeenCalledTimes(postCount);
      expect(getPageMock).toHaveBeenCalledTimes(2);
    } finally {
      oldPage.resolve({ rows: [], totalCount: 0, columns: [] });
      await fetching;
      await manager.dispose();
    }
  });

  it("does not let old page cleanup delete the new session's same-key pending read", async () => {
    const { manager, panel, driver } = await restoreWithRealConnectionManager();
    await panel.webview.dispatchMessage({ type: "ready" });
    const oldPage = deferred<Awaited<ReturnType<typeof getPageMock>>>();
    const newPage = deferred<Awaited<ReturnType<typeof getPageMock>>>();
    getPageMock.mockImplementationOnce(() => oldPage.promise);
    const oldRead = panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 11, page: 1 },
    });
    try {
      await vi.waitFor(() => expect(getPageMock).toHaveBeenCalledOnce());
      await driver.disconnect();
      await manager.connectTo("conn-1");
      await panel.webview.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({ intent: "connectionRefresh" }),
        }),
      );
      getPageMock.mockImplementationOnce(() => newPage.promise);
      const newRead = panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId: 12, page: 1 },
      });
      await vi.waitFor(() => expect(getPageMock).toHaveBeenCalledTimes(2));
      oldPage.resolve({ rows: [], totalCount: 91, columns: [] });
      await oldRead;
      const duplicateRead = panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId: 13, page: 1 },
      });
      await Promise.resolve();
      expect(getPageMock).toHaveBeenCalledTimes(2);
      newPage.resolve({ rows: [], totalCount: 2, columns: [] });
      await Promise.all([newRead, duplicateRead]);
      expect(getPageMock).toHaveBeenCalledTimes(2);
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableData",
        payload: expect.objectContaining({ fetchId: 13, totalCount: 2 }),
      });
    } finally {
      oldPage.resolve({ rows: [], totalCount: 0, columns: [] });
      newPage.resolve({ rows: [], totalCount: 0, columns: [] });
      await oldRead;
      await manager.dispose();
    }
  });

  it("routes query schema changes into explicit metadata refresh and rejects an old preview with its operation ID", async () => {
    const { panel, refresh, connectionManager } = await openSchemaRefreshPath();
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: {
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
        skippedRows: [],
        previewStatements: ["UPDATE users"],
      },
    });
    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-1",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
      },
    });
    await refresh();
    expect(connectionManager.refreshSchemaCache).toHaveBeenCalledWith("conn-1");
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "apply-preview-token" },
    });
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "applyResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: expect.stringContaining(
          "previous mutation preview cannot be applied",
        ),
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
  });

  it.each([
    "resolves false",
    "rejects",
  ] as const)("retries the correlated delete evidence when result delivery %s", async (delivery) => {
    const { panel } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users WHERE id=1"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });

    const execution = deferred<unknown>();
    confirmMutationPreviewMock.mockImplementationOnce(() => execution.promise);
    if (delivery === "resolves false") {
      panel.webview.postMessage.mockResolvedValueOnce(false);
    } else {
      panel.webview.postMessage.mockRejectedValueOnce(
        new Error("Delivery failed"),
      );
    }
    const confirming = panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    await vi.waitFor(() =>
      expect(confirmMutationPreviewMock).toHaveBeenCalledOnce(),
    );

    const result = {
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: true,
        affectedRows: 1,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: { id: 1 },
            status: "deleted",
            success: true,
          },
        ],
        changesPossible: true,
        outcomeUnknown: false,
      },
    };
    execution.resolve(result);
    await confirming;

    expect(panel.webview.postMessage).toHaveBeenCalledTimes(4);
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(3, result);
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(4, result);
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    expect(confirmMutationPreviewMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(5);
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(5, {
      type: "deleteResult",
      payload: expect.objectContaining({
        operationId: "op-1",
        success: false,
        changesPossible: true,
        outcomeUnknown: true,
        error: expect.stringContaining("already confirmed and executed"),
      }),
    });
    expect(vscodeMock.module.window.showWarningMessage).not.toHaveBeenCalled();
  });

  it("ignores a repeated confirm while the preview is executing", async () => {
    const { panel } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users WHERE id=1"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });
    const execution = deferred<unknown>();
    confirmMutationPreviewMock.mockImplementationOnce(() => execution.promise);
    const confirming = panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    await vi.waitFor(() =>
      expect(confirmMutationPreviewMock).toHaveBeenCalledOnce(),
    );
    const postCount = panel.webview.postMessage.mock.calls.length;

    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(postCount);

    const result = {
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: true,
        affectedRows: 1,
        rowOutcomes: [],
        changesPossible: true,
        outcomeUnknown: false,
      },
    };
    execution.resolve(result);
    await confirming;

    expect(confirmMutationPreviewMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(postCount + 1);
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith(result);
  });

  it("rejects an expired preview token as not executed", async () => {
    const { panel } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users WHERE id=1"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });

    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "expired-token" },
    });

    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: expect.stringContaining("expired and was not executed"),
        changesPossible: false,
        outcomeUnknown: false,
        affectedRows: 0,
        rowOutcomes: [],
      },
    });
  });

  it("preserves apply prevalidation diagnostics on false-to-true delivery without executing writes", async () => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    const error = 'Column "name" cannot persist the requested value exactly.';
    connectionManager.getDriver.mockReturnValueOnce({
      checkPersistedEdit: vi.fn(() => ({ ok: false, message: error })),
    } as never);
    const postCount = panel.webview.postMessage.mock.calls.length;
    panel.webview.postMessage.mockResolvedValueOnce(false);

    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-validation",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Invalid" } }],
        insertValues: [{ name: "Invalid insert" }],
      },
    });

    const result = {
      type: "applyResult",
      payload: {
        operationId: "op-validation",
        success: false,
        error: `${error} ${error}`,
        failedRows: [0],
        insertApplied: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            success: false,
            status: "prevalidation_failed",
            columns: ["name"],
            message: error,
          },
        ],
        insertRowOutcomes: [
          {
            rowIndex: 0,
            success: false,
            status: "prevalidation_failed",
            columns: ["name"],
            message: error,
          },
        ],
      },
    };
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(postCount + 2);
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCount + 1,
      result,
    );
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCount + 2,
      result,
    );
    expect(prepareApplyChangesPlanMock).not.toHaveBeenCalled();
    expect(prepareInsertRowMock).not.toHaveBeenCalled();
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    expect(vscodeMock.module.window.showWarningMessage).not.toHaveBeenCalled();
  });

  it.each([
    {
      name: "committed staged INSERT success",
      type: "applyResult",
      payload: {
        success: true,
        insertApplied: true,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [],
        insertRowOutcomes: [{ rowIndex: 0, success: true, status: "applied" }],
      },
    },
    {
      name: "committed staged INSERT with rejected UPDATE",
      type: "applyResult",
      payload: {
        success: false,
        error: "Update rejected",
        insertApplied: true,
        changesPossible: true,
        outcomeUnknown: false,
        failedRows: [0],
        rowOutcomes: [
          {
            rowIndex: 0,
            success: false,
            status: "not_applied",
            message: "Update rejected",
          },
        ],
        insertRowOutcomes: [{ rowIndex: 0, success: true, status: "applied" }],
      },
    },
    {
      name: "partial UPDATE with known row outcomes",
      type: "applyResult",
      payload: {
        success: false,
        error: "Second update rejected",
        insertApplied: false,
        changesPossible: true,
        outcomeUnknown: false,
        failedRows: [1],
        rowOutcomes: [
          { rowIndex: 0, success: true, status: "applied" },
          {
            rowIndex: 1,
            success: false,
            status: "not_applied",
            message: "Second update rejected",
          },
        ],
      },
    },
    {
      name: "backend unknown UPDATE (not a delivery error)",
      type: "applyResult",
      payload: {
        success: false,
        error: "Backend acknowledgement lost",
        insertApplied: false,
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [{ rowIndex: 0, success: false, status: "unknown" }],
      },
    },
    {
      name: "committed standalone INSERT",
      type: "insertResult",
      payload: { success: true },
    },
    {
      name: "standalone INSERT validation diagnostics",
      type: "insertResult",
      payload: {
        success: false,
        error: "Invalid name",
        status: "prevalidation_failed",
        columns: ["name"],
      },
    },
    {
      name: "backend unknown DELETE with confirmed row evidence",
      type: "deleteResult",
      payload: {
        success: false,
        error: "Backend delete acknowledgement lost",
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: { id: 1 },
            success: true,
            status: "deleted",
          },
          {
            rowIndex: 1,
            primaryKeys: { id: 2 },
            success: false,
            status: "unknown",
          },
        ],
      },
    },
  ])("preserves $name on false-to-true result delivery", async ({
    type,
    payload,
  }) => {
    const { panel } = await openSchemaRefreshPath();
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: {
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
        skippedRows: [],
        previewStatements: ["UPDATE users"],
      },
    });
    prepareInsertRowMock.mockResolvedValue({
      previewStatements: ["INSERT INTO users DEFAULT VALUES"],
    });
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users"],
    });
    const request =
      type === "applyResult"
        ? {
            type: "applyChanges",
            payload: {
              operationId: "op-1",
              updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
              insertValues: [{}],
            },
          }
        : type === "insertResult"
          ? {
              type: "insertRow",
              payload: { operationId: "op-1", values: {} },
            }
          : {
              type: "deleteRows",
              payload: {
                operationId: "op-1",
                primaryKeysList: [{ id: 1 }, { id: 2 }],
              },
            };
    await panel.webview.dispatchMessage(request);
    const result = { type, payload: { operationId: "op-1", ...payload } };
    confirmMutationPreviewMock.mockResolvedValueOnce(result);
    const delivered: unknown[] = [];
    panel.webview.postMessage.mockImplementationOnce(async () => false);
    panel.webview.postMessage.mockImplementationOnce(
      async (message: unknown) => {
        delivered.push(message);
        return true;
      },
    );
    const postCount = panel.webview.postMessage.mock.calls.length;
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: {
        operationId: "op-1",
        previewToken:
          type === "applyResult"
            ? "apply-preview-token"
            : type === "insertResult"
              ? "insert-preview-token"
              : "preview-token",
      },
    });
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(postCount + 2);
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCount + 1,
      result,
    );
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCount + 2,
      result,
    );
    expect(delivered).toEqual([result]);
    expect((delivered[0] as typeof result).payload).toBe(result.payload);
    expect(confirmMutationPreviewMock).toHaveBeenCalledOnce();
    expect(vscodeMock.module.window.showWarningMessage).not.toHaveBeenCalled();
  });

  it.each([
    "resolves false",
    "rejects",
  ] as const)("cancels an undelivered mutation preview when postMessage %s", async (delivery) => {
    const { panel } = await openSchemaRefreshPath();
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: {
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
        skippedRows: [],
        previewStatements: ["UPDATE users SET name = 'Edit' WHERE id = 1"],
      },
    });
    const postCountBeforeMutation = panel.webview.postMessage.mock.calls.length;
    if (delivery === "resolves false") {
      panel.webview.postMessage.mockImplementationOnce(async () => false);
    } else {
      panel.webview.postMessage.mockRejectedValueOnce(
        new Error("webview delivery failed"),
      );
    }

    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-1",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
      },
    });

    expect(panel.webview.postMessage).toHaveBeenCalledTimes(
      postCountBeforeMutation + 2,
    );
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCountBeforeMutation + 1,
      {
        type: "tableMutationPreview",
        payload: expect.objectContaining({
          operationId: "op-1",
          previewToken: "apply-preview-token",
        }),
      },
    );
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCountBeforeMutation + 2,
      {
        type: "applyResult",
        payload: {
          operationId: "op-1",
          success: false,
          error: expect.stringContaining("preview could not be delivered"),
        },
      },
    );
    expect(pendingPreviewControllerState.has("apply-preview-token")).toBe(
      false,
    );

    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: {
        operationId: "op-1",
        previewToken: "apply-preview-token",
      },
    });

    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    expect(pendingPreviewControllerState.has("apply-preview-token")).toBe(
      false,
    );
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(
      postCountBeforeMutation + 3,
    );
    expect(panel.webview.postMessage).toHaveBeenNthCalledWith(
      postCountBeforeMutation + 3,
      {
        type: "applyResult",
        payload: expect.objectContaining({
          operationId: "op-1",
          success: false,
          changesPossible: false,
          outcomeUnknown: false,
        }),
      },
    );
  });

  it("does not warn or retry a mutation reply that resolves false after the panel is disposed", async () => {
    const { panel } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users WHERE id=1"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });
    confirmMutationPreviewMock.mockResolvedValueOnce({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: true,
        affectedRows: 1,
        rowOutcomes: [],
        changesPossible: true,
        outcomeUnknown: false,
      },
    });

    const delivery = deferred<boolean>();
    panel.webview.postMessage.mockImplementationOnce(() => delivery.promise);
    const confirming = panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenCalledTimes(3),
    );
    panel.dispose();
    delivery.resolve(false);
    await confirming;

    expect(panel.webview.postMessage).toHaveBeenCalledTimes(3);
    expect(vscodeMock.module.window.showWarningMessage).not.toHaveBeenCalled();
  });

  it("exports a Mongo page when a hidden field contains an ambiguous EJSON key", async () => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    const driver = new MongoDBDriver({ id: "qa", name: "QA", type: "mongodb" });
    const source = BSON.deserialize(
      BSON.serialize({
        _id: "one",
        payload: { $oid: "507f1f77bcf86cd799439011" },
      }),
      { promoteValues: false, bsonRegExp: true },
    );
    const row = Reflect.get(driver, "toRow").call(driver, source);
    connectionManager.getDriver.mockReturnValue(driver as never);
    getPageMock.mockResolvedValueOnce({
      columns: [
        { name: "_id", nativeType: "string", category: "text" },
        { name: "payload", nativeType: "object", category: "json" },
      ],
      rows: [row],
      totalCount: 1,
    } as never);
    const chunks: ChunkedExportData[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const chunk of loadChunks(new AbortController().signal))
        chunks.push(chunk);
    });
    await panel.webview.dispatchMessage({
      type: "exportJSON",
      payload: { limitToPage: { page: 1, pageSize: 25 }, columnOrder: ["_id"] },
    });
    expect(chunks).toHaveLength(1);
    expect(chunks[0].rows).toEqual([{ _id: "one" }]);
    expect(chunks[0].columns.map((column) => column.name)).toEqual(["_id"]);
  });

  it("forwards Mongo page fields missing from the schema sample and cancels reads on dispose", async () => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: "mongodb",
    });
    const late = {
      name: "late",
      nativeType: "mixed",
      category: "other",
      isReadOnly: true,
    };
    getPageMock.mockResolvedValueOnce({
      columns: [{ name: "id" }, { name: "name" }, late],
      rows: [{ id: 1, late: "x" }],
      totalCount: 1,
    } as never);
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 21, page: 1 },
    });
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableData",
      payload: expect.objectContaining({ fetchId: 21, extraColumns: [late] }),
    });
    const signal = (
      getPageMock.mock.calls.at(-1) as unknown[]
    )[9] as AbortSignal;
    expect(signal).toBeInstanceOf(AbortSignal);
    expect(signal.aborted).toBe(false);
    panel.dispose();
    expect(signal.aborted).toBe(true);
  });

  it.each(
    ["exportCSV", "exportJSON"].flatMap((type) =>
      ["mongodb", "dynamodb"].map((kind) => ({ type, kind })),
    ),
  )("formats native $kind page chunks before column reordering for $type", async ({
    type,
    kind,
  }) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    const driver =
      kind === "mongodb"
        ? new MongoDBDriver({ id: "qa", name: "QA", type: "mongodb" })
        : new DynamoDBDriver({ id: "qa", name: "QA", type: "dynamodb" });
    const source = {
      _id: "one",
      payload: {
        $rapiDB: { type: "ordinary-customer-value" },
        binary: Buffer.from([1]),
        exact:
          kind === "mongodb"
            ? Long.fromString("9007199254740993")
            : "9007199254740993",
        regex: kind === "mongodb" ? new BSONRegExp("a.b", "s") : "text",
      },
    };
    const formatRow = Reflect.get(
      driver,
      kind === "mongodb" ? "toRow" : "formatDynamoRowForDisplay",
    );
    const nativeSource =
      kind === "mongodb"
        ? BSON.deserialize(BSON.serialize(source), {
            promoteValues: false,
            bsonRegExp: true,
          })
        : source;
    const row = formatRow.call(driver, nativeSource);
    const columns = [
      { name: "_id", nativeType: "string", category: "text" },
      { name: "payload", nativeType: "object", category: "json" },
      { name: "sparse", nativeType: "string", category: "text" },
    ];
    connectionManager.getDriver.mockReturnValue(driver as never);
    getPageMock.mockResolvedValueOnce({
      columns,
      rows: [row],
      totalCount: 1,
    } as never);
    const chunks: ChunkedExportData[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const chunk of loadChunks(new AbortController().signal))
        chunks.push(chunk);
    });
    await panel.webview.dispatchMessage({
      type,
      payload: {
        limitToPage: { page: 1, pageSize: 25 },
        columnOrder: ["sparse", "payload", "_id"],
      },
    });
    expect(chunks).toHaveLength(1);
    const chunk = chunks[0];
    expect(chunk.columns.map((c) => c.name)).toEqual([
      "sparse",
      "payload",
      "_id",
    ]);
    expect(chunk.missingCells).toEqual([{ rowIndex: 0, columnIndex: 0 }]);
    const serialized = JSON.parse(
      serializeJsonExportRecord(
        chunk.columns.map((c) => ({
          key: c.name,
          sourceKey: c.name,
          category: c.exportCategory ?? c.category,
          nativeType: c.nativeType,
          value: chunk.rows[0][c.name],
          omit: !Object.hasOwn(chunk.rows[0], c.name),
        })),
      ),
    );
    expect(serialized).not.toHaveProperty("sparse");
    if (kind === "mongodb") {
      expect(serialized.payload).toEqual({
        $rapiDB: { type: "ordinary-customer-value" },
        binary: { $binary: { base64: "AQ==", subType: "00" } },
        exact: { $numberLong: "9007199254740993" },
        regex: { $regularExpression: { pattern: "a.b", options: "s" } },
      });
      expect(chunk.columns[1].exportCategory).toBe("other");
      expect(serialized._id).toBe("one");
    } else {
      expect(serialized.payload.M.$rapiDB.M.type).toEqual({
        S: "ordinary-customer-value",
      });
      expect(serialized.payload.M.binary).toEqual({ B: "AQ==" });
      expect(serialized._id).toEqual({ S: "one" });
    }
  });

  it.each([
    "exportCSV",
    "exportJSON",
  ])("forwards cancellation into the page-only %s read and rejects a late page", async (type) => {
    const { panel } = await openSchemaRefreshPath();
    getPageMock.mockClear();
    const pending = deferred<{ rows: []; totalCount: number; columns: [] }>();
    getPageMock.mockImplementationOnce(() => pending.promise);
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      const controller = new AbortController();
      const iterator = loadChunks(controller.signal)[Symbol.asyncIterator]();
      const next = iterator.next();
      await vi.waitFor(() =>
        expect(getPageMock).toHaveBeenCalledWith(
          "conn-1",
          "db1",
          "public",
          "users",
          3,
          25,
          [],
          null,
          true,
          controller.signal,
        ),
      );
      controller.abort();
      pending.resolve({ rows: [], totalCount: 0, columns: [] });
      await expect(next).rejects.toMatchObject({ name: "AbortError" });
    });
    await panel.webview.dispatchMessage({
      type,
      payload: { limitToPage: { page: 3, pageSize: 25 } },
    });
    expect(exportTableDataMock).toHaveBeenCalledTimes(1);
  });

  it.each(
    [
      "pg",
      "mysql",
      "sqlite",
      "mssql",
      "oracle",
      "mongodb",
      "redis",
      "dynamodb",
    ].flatMap((databaseType) =>
      ["exportCSV", "exportJSON"].map((type) => ({ databaseType, type })),
    ),
  )("requires acknowledgement of non-snapshot full $type for $databaseType", async ({
    databaseType,
    type,
  }) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: databaseType,
    });
    const warning = vscodeMock.module.window.showWarningMessage;
    warning
      .mockResolvedValueOnce(undefined)
      .mockResolvedValueOnce("Export Anyway");

    await panel.webview.dispatchMessage({ type });
    expect(exportTableDataMock).not.toHaveBeenCalled();
    expect(warning).toHaveBeenCalledWith(
      expect.stringMatching(
        /does not guarantee a consistent snapshot.*missing, duplicated, or inconsistent rows/i,
      ),
      { modal: true },
      "Export Anyway",
    );

    await panel.webview.dispatchMessage({ type });
    expect(exportTableDataMock).toHaveBeenCalledOnce();
  });

  it.each([
    "mysql",
    "mssql",
    "mongodb",
    "redis",
    "dynamodb",
  ])("warns for a single %s page export without guaranteed snapshot", async (databaseType) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: databaseType,
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: { limitToPage: { page: 1, pageSize: 25 } },
    });
    expect(vscodeMock.module.window.showWarningMessage).toHaveBeenCalledOnce();
    expect(exportTableDataMock).toHaveBeenCalledOnce();
  });

  it.each([
    "pg",
    "sqlite",
    "oracle",
    "elasticsearch",
  ])("does not add a multi-page warning to a single %s page", async (databaseType) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    if (databaseType === "elasticsearch") {
      const driver = {
        ...connectionManager.getDriver(),
        readTablePage: vi.fn(),
      };
      connectionManager.getDriver.mockReturnValue(driver);
    }
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: databaseType,
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: { limitToPage: { page: 1, pageSize: 25 } },
    });
    expect(vscodeMock.module.window.showWarningMessage).not.toHaveBeenCalled();
    expect(exportTableDataMock).toHaveBeenCalledOnce();
  });

  it.each([
    "exportCSV",
    "exportJSON",
  ])("does not warn for Elasticsearch PIT native %s export, including filters and sort", async (type) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    const driver = {
      ...connectionManager.getDriver(),
      exportTableChunks: vi.fn(),
    };
    connectionManager.getDriver.mockReturnValue(driver);
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: "elasticsearch",
    });
    await panel.webview.dispatchMessage({
      type,
      payload: {
        filters: [{ column: "id", operator: "eq", value: "1" }],
        sort: { column: "id", direction: "asc" },
      },
    });
    expect(vscodeMock.module.window.showWarningMessage).not.toHaveBeenCalled();
    expect(exportTableDataMock).toHaveBeenCalledOnce();
  });

  it.each([
    false,
    true,
  ])("warns when Elasticsearch PIT reader is not the selected path (pageOnly=%s)", async (pageOnly) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: "elasticsearch",
    });
    await panel.webview.dispatchMessage({
      type: "exportJSON",
      payload: pageOnly ? { limitToPage: { page: 1, pageSize: 25 } } : {},
    });
    expect(vscodeMock.module.window.showWarningMessage).toHaveBeenCalledOnce();
  });

  it.each([
    "exportCSV",
    "exportJSON",
  ])("keeps visible-column positions and metadata across sparse chunks for full %s", async (type) => {
    const { panel } = await openSchemaRefreshPath();
    const id = {
      name: "id",
      category: "integer",
      nativeType: "int",
    } as const;
    const name = {
      name: "name",
      category: "text",
      nativeType: "string",
    } as const;
    const hidden = { ...name, name: "hidden" };
    exportAllMock.mockImplementationOnce(async function* () {
      yield {
        columns: [id, name, hidden],
        rows: [{ id: 1, name: "one", hidden: "secret" }],
      };
      yield { columns: [id, hidden], rows: [{ id: 2, hidden: "secret2" }] };
      yield { columns: [name, id], rows: [{ name: "three", id: 3 }] };
    });
    const actual: ChunkedExportData[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const chunk of loadChunks(new AbortController().signal))
        actual.push(chunk);
    });
    await panel.webview.dispatchMessage({
      type,
      payload: {
        columnOrder: ["name", "id"],
        filters: [{ column: "id", operator: "gte", value: "1" }],
        sort: { column: "id", direction: "asc" },
      },
    });
    expect(actual).toEqual([
      { columns: [name, id], rows: [{ name: "one", id: 1 }] },
      {
        columns: [name, id],
        rows: [{ id: 2 }],
        missingCells: [{ rowIndex: 0, columnIndex: 0 }],
      },
      { columns: [name, id], rows: [{ name: "three", id: 3 }] },
    ]);
    expect(exportAllMock).toHaveBeenCalledWith(
      "conn-1",
      "db1",
      "public",
      "users",
      500,
      { column: "id", direction: "asc" },
      [{ column: "id", operator: "gte", value: "1" }],
      expect.any(AbortSignal),
      ["name", "id"],
      type === "exportCSV" ? "csv" : "json",
    );
  });

  it.each([
    "exportCSV",
    "exportJSON",
  ])("preserves prototype-named selected columns in %s", async (type) => {
    const { panel } = await openSchemaRefreshPath();
    const columns = ["__proto__", "constructor", "toString"].map((name) => ({
      name,
      category: "text" as const,
      nativeType: "text",
    }));
    const row = Object.fromEntries([
      ["__proto__", "stored text"],
      ["constructor", null],
      ["toString", "own value"],
    ]);
    exportAllMock.mockImplementationOnce(async function* () {
      yield { columns, rows: [row] };
      yield { columns, rows: [{}] };
    });
    const actual: ChunkedExportData[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const chunk of loadChunks(new AbortController().signal))
        actual.push(chunk);
    });
    await panel.webview.dispatchMessage({
      type,
      payload: { columnOrder: columns.map((column) => column.name) },
    });
    expect(actual[0]?.rows[0]).toEqual(row);
    expect(Object.hasOwn(actual[0].rows[0], "__proto__")).toBe(true);
    expect(Object.getPrototypeOf(actual[0].rows[0])).toBe(Object.prototype);
    expect(Object.entries(actual[1].rows[0])).toEqual([]);
    expect(actual[1].missingCells).toEqual(
      columns.map((_, columnIndex) => ({ rowIndex: 0, columnIndex })),
    );
  });

  it("uses described metadata for a selected column absent even from the first page", async () => {
    const { panel } = await openSchemaRefreshPath();
    const name = {
      name: "name",
      isPrimaryKey: false,
      category: "text",
      nativeType: "string",
    } as const;
    getColumnsMock.mockResolvedValue([
      name,
      { name: "id", isPrimaryKey: true },
    ]);
    await panel.webview.dispatchMessage({ type: "ready" });
    exportAllMock.mockImplementationOnce(async function* () {
      yield {
        columns: [{ name: "id", category: "integer", nativeType: "int" }],
        rows: [{ id: 1 }],
      };
    });
    const actual: ChunkedExportData[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const chunk of loadChunks(new AbortController().signal))
        actual.push(chunk);
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: { columnOrder: ["name", "id"] },
    });
    expect(actual[0]?.columns.map((column) => column.name)).toEqual([
      "name",
      "id",
    ]);
    expect(actual[0]?.columns[0]).toEqual(name);
    expect(actual[0]?.rows).toEqual([{ id: 1 }]);
    expect(actual[0]?.missingCells).toEqual([{ rowIndex: 0, columnIndex: 0 }]);
  });

  it.each([
    { selection: ["unknown"] },
    { selection: ["id", "unknown"] },
    { selection: [] },
    { selection: ["id", "id"] },
  ])("rejects invalid explicit export selection $selection rather than exporting all columns", async ({
    selection,
  }) => {
    const { panel } = await openSchemaRefreshPath();
    exportAllMock.mockImplementationOnce(async function* () {
      yield {
        columns: [{ name: "id", category: "integer", nativeType: "int" }],
        rows: [{ id: 1, hidden: "secret" }],
      };
    });
    let exportError: unknown;
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      const iterator = loadChunks(new AbortController().signal)[
        Symbol.asyncIterator
      ]();
      try {
        await iterator.next();
      } catch (error) {
        exportError = error;
      }
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: { columnOrder: selection },
    });
    expect(exportTableDataMock).toHaveBeenCalledOnce();
    expect(exportError).toBeInstanceOf(Error);
    expect((exportError as Error).message).toMatch(
      /(Unknown export column|column selection)/,
    );
  });

  it("passes the complete schema and rows through when no column selection is supplied", async () => {
    const { panel } = await openSchemaRefreshPath();
    const chunk = {
      columns: [
        { name: "id", category: "integer", nativeType: "int" },
      ] as const,
      rows: [{ id: 1, newField: "must not silently disappear" }],
    };
    exportAllMock.mockImplementationOnce(async function* () {
      yield chunk;
    });
    const actual: ChunkedExportData[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const result of loadChunks(new AbortController().signal))
        actual.push(result);
    });
    await panel.webview.dispatchMessage({ type: "exportCSV" });
    expect(actual).toEqual([chunk]);
  });

  it.each([
    false,
    true,
  ])("stops before reading after reconnect during schema refresh (pageOnly=%s)", async (pageOnly) => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const panel = createdPanel();
    getColumnsMock.mockResolvedValue([{ name: "id", isPrimaryKey: true }]);
    await panel.webview.dispatchMessage({ type: "ready" });
    const pending = deferred<MockColumn[]>();
    getColumnsMock.mockImplementationOnce(() => pending.promise);
    fixture.refresh();
    await vi.waitFor(() => expect(getColumnsMock).toHaveBeenCalledTimes(2));
    getPageMock.mockClear();
    const readStarted = vi.fn();
    exportAllMock.mockImplementationOnce(async function* () {
      readStarted();
      yield { columns: [], rows: [] };
    });
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      const next = loadChunks(new AbortController().signal)
        [Symbol.asyncIterator]()
        .next();
      await Promise.resolve();
      fixture.invalidate();
      pending.resolve([{ name: "id", isPrimaryKey: true }]);
      await expect(next).rejects.toThrow(/export connection changed/i);
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: {
        columnOrder: ["id"],
        ...(pageOnly ? { limitToPage: { page: 1, pageSize: 25 } } : {}),
      },
    });
    expect(readStarted).not.toHaveBeenCalled();
    expect(getPageMock).not.toHaveBeenCalled();
  });

  it("passes a live session guard through the page export service", async () => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const panel = createdPanel();
    const pending = deferred<{ rows: []; totalCount: number; columns: [] }>();
    getPageMock.mockImplementationOnce(() => pending.promise);
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      const next = loadChunks(new AbortController().signal)
        [Symbol.asyncIterator]()
        .next();
      await vi.waitFor(() =>
        expect(getPageChunksCallMock).toHaveBeenCalledOnce(),
      );
      const guard = getPageChunksCallMock.mock.calls[0][9] as () => void;
      expect(guard).toEqual(expect.any(Function));
      fixture.invalidate();
      expect(guard).toThrow(/export connection changed/i);
      pending.resolve({ rows: [], totalCount: 0, columns: [] });
      await expect(next).rejects.toThrow(/export connection changed/i);
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: { limitToPage: { page: 1, pageSize: 25 } },
    });
  });

  it.each([
    false,
    true,
  ])("stops before reading after cancellation during schema refresh (pageOnly=%s)", async (pageOnly) => {
    const fixture = lazyRestoreRegistryFixture();
    fixture.open();
    const panel = createdPanel();
    getColumnsMock.mockResolvedValue([{ name: "id", isPrimaryKey: true }]);
    await panel.webview.dispatchMessage({ type: "ready" });
    const pending = deferred<MockColumn[]>();
    getColumnsMock.mockImplementationOnce(() => pending.promise);
    fixture.refresh();
    await vi.waitFor(() => expect(getColumnsMock).toHaveBeenCalledTimes(2));
    const started = vi.fn();
    exportAllMock.mockImplementationOnce(async function* () {
      started();
      yield { columns: [], rows: [] };
    });
    getPageMock.mockClear();
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      const controller = new AbortController();
      const next = loadChunks(controller.signal)[Symbol.asyncIterator]().next();
      await Promise.resolve();
      controller.abort();
      pending.resolve([{ name: "id", isPrimaryKey: true }]);
      await expect(next).rejects.toMatchObject({ name: "AbortError" });
    });
    await panel.webview.dispatchMessage({
      type: "exportJSON",
      payload: {
        columnOrder: ["id"],
        ...(pageOnly ? { limitToPage: { page: 1, pageSize: 25 } } : {}),
      },
    });
    expect(started).not.toHaveBeenCalled();
    expect(getPageMock).not.toHaveBeenCalled();
  });

  it.each(
    (["exportCSV", "exportJSON"] as const).flatMap((type) =>
      [false, true].flatMap((pageOnly) =>
        ["save-dialog", "pending-read", "between-chunks"].map((stage) => ({
          type,
          pageOnly,
          stage,
        })),
      ),
    ),
  )("rejects $type after a same-schema reconnect ($stage, pageOnly=$pageOnly)", async ({
    type,
    pageOnly,
    stage,
  }) => {
    const { manager, panel, driver, onDispose, setServerHost } =
      await restoreWithRealConnectionManager({
        host: "server-a",
      });
    try {
      await panel.webview.dispatchMessage({ type: "ready" });
      getPageMock.mockReset();
      const pending = deferred<void>();
      const readStarted = deferred<void>();
      const chunk = {
        columns: [
          { name: "id", category: "integer" as const, nativeType: "int" },
        ],
        rows: [{ id: 1 }],
      };
      const closed = vi.fn();
      exportAllMock.mockImplementationOnce(async function* () {
        try {
          readStarted.resolve();
          if (stage === "pending-read") await pending.promise;
          yield chunk;
        } finally {
          closed();
        }
      });
      getPageMock.mockImplementationOnce(async () => {
        readStarted.resolve();
        if (stage === "pending-read") await pending.promise;
        return { ...chunk, totalCount: 1 } as never;
      });
      const reconnect = async () => {
        await driver.disconnect();
        setServerHost("server-b");
        await manager.connectTo("conn-1", "explicit");
      };
      exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
        if (stage === "save-dialog") await reconnect();
        const iterator = loadChunks(new AbortController().signal)[
          Symbol.asyncIterator
        ]();
        const next = iterator.next();
        if (stage === "pending-read") {
          await readStarted.promise;
          await reconnect();
          pending.resolve();
        }
        if (stage === "between-chunks") {
          expect((await next).value?.rows).toEqual(chunk.rows);
          await reconnect();
          await expect(iterator.next()).rejects.toThrow(
            /export connection changed/i,
          );
        } else {
          await expect(next).rejects.toThrow(/export connection changed/i);
        }
      });
      await panel.webview.dispatchMessage({
        type,
        payload: pageOnly ? { limitToPage: { page: 1, pageSize: 25 } } : {},
      });
      expect(exportTableDataMock).toHaveBeenCalledOnce();
      expect(onDispose).not.toHaveBeenCalled();
      if (stage === "save-dialog") {
        expect(closed).not.toHaveBeenCalled();
        expect(getPageMock).not.toHaveBeenCalled();
      } else if (!pageOnly) {
        expect(closed).toHaveBeenCalledOnce();
      }
    } finally {
      await manager.dispose();
    }
  });

  it.each([
    false,
    true,
  ])("rejects a server-A preview with its operation ID after reconnect to same-columns server B (install pending=%s)", async (pendingInstall) => {
    const {
      manager,
      panel,
      driver,
      driverFactory,
      onDispose,
      setConnectDelay,
      setServerHost,
    } = await restoreWithRealConnectionManager({
      realPreviews: true,
      host: "server-a",
    });
    const connecting = deferred<void>();
    let reconnect: Promise<void> | undefined;
    try {
      await panel.webview.dispatchMessage({ type: "ready" });
      prepareDeleteRowsPlanMock.mockResolvedValue(deletePreviewPlan());
      await panel.webview.dispatchMessage({
        type: "deleteRows",
        payload: { operationId: "delete-a", primaryKeysList: [{ id: 1 }] },
      });
      const previewA = lastMutationPreview(panel, "delete-a");
      expect(driver.targetHost).toBe("server-a");
      expect(driver.query).not.toHaveBeenCalled();
      await driver.disconnect();
      setServerHost("server-b");
      expect(onDispose).not.toHaveBeenCalled();
      if (pendingInstall) setConnectDelay(connecting.promise);
      reconnect = manager.connectTo("conn-1", "explicit");
      await vi.waitFor(() => expect(driverFactory).toHaveBeenCalledTimes(2));
      const driverB = driverFactory.mock.results[1].value;
      expect(driverB.targetHost).toBe("server-b");
      if (!pendingInstall) {
        await reconnect;
        await panel.webview.dispatchMessage({ type: "ready" });
        await vi.waitFor(() =>
          expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
            type: "tableInit",
            payload: expect.objectContaining({
              intent: "connectionRefresh",
              columns: [{ name: "id", isPrimaryKey: true }],
            }),
          }),
        );
      } else {
        expect(manager.isConnecting("conn-1")).toBe(true);
        expect(manager.isConnected("conn-1")).toBe(false);
      }
      await panel.webview.dispatchMessage({
        type: "confirmMutationPreview",
        payload: {
          operationId: "delete-a",
          previewToken: previewA.previewToken,
        },
      });
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "deleteResult",
        payload: {
          operationId: "delete-a",
          success: false,
          error: expect.stringContaining("Connection session changed"),
          changesPossible: false,
          outcomeUnknown: false,
          affectedRows: 0,
          rowOutcomes: [],
        },
      });
      expect(executePreparedDeletePlanMock).not.toHaveBeenCalled();
      expect(driverB.runTransaction).not.toHaveBeenCalled();
      expect(driverB.query).not.toHaveBeenCalled();
      expect(driver.query).not.toHaveBeenCalled();

      connecting.resolve();
      await reconnect;
      await panel.webview.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({ intent: "connectionRefresh" }),
        }),
      );
      await panel.webview.dispatchMessage({
        type: "deleteRows",
        payload: { operationId: "delete-b", primaryKeysList: [{ id: 1 }] },
      });
      const previewB = lastMutationPreview(panel, "delete-b");
      expect(previewB.previewToken).not.toBe(previewA.previewToken);
      await panel.webview.dispatchMessage({
        type: "confirmMutationPreview",
        payload: {
          operationId: "delete-b",
          previewToken: previewB.previewToken,
        },
      });
      expect(executePreparedDeletePlanMock).toHaveBeenCalledOnce();
      expect(driverB.query).toHaveBeenCalledTimes(2);
      expect(driverB.query).toHaveBeenNthCalledWith(
        1,
        "DELETE FROM restored_items WHERE id = $1",
        [1],
      );
      expect(driverB.query).toHaveBeenNthCalledWith(
        2,
        'SELECT 1 FROM restored_items WHERE "id" = $1',
        [1],
        { database: "db1" },
      );
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "deleteResult",
        payload: expect.objectContaining({
          operationId: "delete-b",
          success: true,
        }),
      });
      expect(onDispose).not.toHaveBeenCalled();
      expect(driver.query).not.toHaveBeenCalled();
    } finally {
      connecting.resolve();
      setConnectDelay();
      await reconnect;
      await manager.dispose();
    }
  });

  it.each([
    "plan",
    "metadata",
  ] as const)("rejects a late server-A preview preparation waiting on %s after server B's metadata is installed", async (waitingOn) => {
    const { manager, panel, driver, driverFactory, setServerHost } =
      await restoreWithRealConnectionManager({
        realPreviews: true,
        host: "server-a",
      });
    const plan = deferred<ReturnType<typeof deletePreviewPlan>>();
    const metadata = deferred<MockColumn[]>();
    let preparing: Promise<void> | undefined;
    try {
      await panel.webview.dispatchMessage({ type: "ready" });
      if (waitingOn === "metadata") {
        getColumnsMock.mockImplementationOnce(() => metadata.promise);
        manager.refreshSchemaCache("conn-1");
        await vi.waitFor(() => expect(getColumnsMock).toHaveBeenCalledTimes(2));
      } else
        prepareDeleteRowsPlanMock.mockImplementationOnce(() => plan.promise);
      preparing = panel.webview.dispatchMessage({
        type: "deleteRows",
        payload: {
          operationId: "late-delete-a",
          primaryKeysList: [{ id: 1 }],
        },
      });
      if (waitingOn === "plan")
        await vi.waitFor(() =>
          expect(prepareDeleteRowsPlanMock).toHaveBeenCalledOnce(),
        );
      await driver.disconnect();
      setServerHost("server-b");
      await manager.connectTo("conn-1", "explicit");
      await panel.webview.dispatchMessage({ type: "ready" });
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableInit",
          payload: expect.objectContaining({ intent: "connectionRefresh" }),
        }),
      );
      plan.resolve(deletePreviewPlan());
      metadata.resolve([{ name: "id", isPrimaryKey: true }]);
      await preparing;
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "deleteResult",
        payload: expect.objectContaining({
          operationId: "late-delete-a",
          success: false,
          error: expect.stringContaining("Connection session changed"),
        }),
      });
      expect(panel.webview.postMessage).not.toHaveBeenCalledWith({
        type: "tableMutationPreview",
        payload: expect.anything(),
      });
      if (waitingOn === "metadata")
        expect(prepareDeleteRowsPlanMock).not.toHaveBeenCalled();
      expect(executePreparedDeletePlanMock).not.toHaveBeenCalled();
      expect(driverFactory.mock.results[1].value.query).not.toHaveBeenCalled();
      expect(driver.query).not.toHaveBeenCalled();
    } finally {
      plan.resolve(deletePreviewPlan());
      metadata.resolve([]);
      await preparing;
      await manager.dispose();
    }
  });

  it.each([
    ["deleteRows", "deleteResult"],
    ["insertRow", "insertResult"],
    ["applyChanges", "applyResult"],
  ] as const)("rejects %s during the panel's pending initial Connect with a correlated %s", async (kind, resultType) => {
    const { panel, connectionManager, setReadOnly } =
      await restoreDisconnectedPanel();
    setReadOnly(false);
    const connecting = deferred<void>();
    const connect = connectionManager.connectTo.getMockImplementation();
    if (!connect) throw new Error("Expected connect implementation");
    connectionManager.connectTo.mockImplementationOnce(async (...args) => {
      await connecting.promise;
      await connect(...args);
    });
    const ready = panel.webview.dispatchMessage({ type: "ready" });
    try {
      await vi.waitFor(() =>
        expect(connectionManager.connectTo).toHaveBeenCalledOnce(),
      );
      await panel.webview.dispatchMessage({
        type: kind,
        payload: {
          operationId: "pending-connect-mutation",
        },
      });
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: resultType,
        payload: expect.objectContaining({
          operationId: "pending-connect-mutation",
          success: false,
          error: expect.stringContaining("not connected"),
        }),
      });
      expect(prepareDeleteRowsPlanMock).not.toHaveBeenCalled();
      expect(prepareInsertRowMock).not.toHaveBeenCalled();
      expect(prepareApplyChangesPlanMock).not.toHaveBeenCalled();
      expect(createDeleteRowsPreviewMock).not.toHaveBeenCalled();
      expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    } finally {
      connecting.resolve();
      await ready;
    }
  });

  it("keeps an unchanged preview valid across duplicate metadata refresh", async () => {
    const { panel, refresh } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });
    await refresh([
      { name: "id", isPrimaryKey: true },
      { name: "name", isPrimaryKey: false },
    ]);
    confirmMutationPreviewMock.mockResolvedValue({
      type: "deleteResult",
      payload: { operationId: "op-1", success: true },
    });
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    expect(confirmMutationPreviewMock).toHaveBeenCalledWith(
      "preview-token",
      "op-1",
    );
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "deleteResult",
      payload: { operationId: "op-1", success: true },
    });
  });

  it.each([
    true,
    false,
  ])("delivers an in-flight execution's late result (success=%s) after query-triggered metadata refresh", async (success) => {
    const { panel, refresh } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });
    let resolve!: (value: unknown) => void;
    confirmMutationPreviewMock.mockImplementationOnce(
      () =>
        new Promise((done) => {
          resolve = done;
        }),
    );
    const execution = panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    await vi.waitFor(() =>
      expect(confirmMutationPreviewMock).toHaveBeenCalledTimes(1),
    );
    await refresh();
    const result = {
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success,
        ...(success ? {} : { error: "Late driver failure" }),
      },
    };
    resolve(result);
    await execution;
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith(result);
  });

  it("does not reuse a pre-refresh read promise for a new schema", async () => {
    const { panel, refresh } = await openSchemaRefreshPath();
    let resolve!: (value: {
      rows: never[];
      totalCount: number;
      columns: never[];
    }) => void;
    getPageMock.mockImplementationOnce(
      () =>
        new Promise((done) => {
          resolve = done;
        }),
    );
    const first = panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 1, page: 1, pageSize: 25 },
    });
    await vi.waitFor(() => expect(getPageMock).toHaveBeenCalledTimes(1));
    await refresh();
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 2, page: 1, pageSize: 25 },
    });
    expect(getPageMock).toHaveBeenCalledTimes(2);
    resolve({ rows: [], totalCount: 0, columns: [] });
    await first;
  });

  it("rejects a plan whose preparation overlaps metadata refresh", async () => {
    const { panel, refresh } = await openSchemaRefreshPath();
    let resolve!: (value: unknown) => void;
    prepareDeleteRowsPlanMock.mockImplementationOnce(
      () =>
        new Promise((done) => {
          resolve = done;
        }),
    );
    const preparing = panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });
    await vi.waitFor(() =>
      expect(prepareDeleteRowsPlanMock).toHaveBeenCalledTimes(1),
    );
    await refresh();
    resolve({ previewStatements: ["DELETE FROM users WHERE id=1"] });
    await preparing;
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: expect.stringContaining("Schema metadata changed"),
        affectedRows: 0,
        rowOutcomes: [],
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
  });

  it.each([
    false,
    true,
  ])("rejects a refresh starting between schema-wait completion and execution (autoSkip=%s)", async (autoSkip) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users WHERE id=1"],
    });
    const metadata = deferred<MockColumn[]>();
    getColumnsMock.mockImplementationOnce(() => metadata.promise);
    const startRefresh = () => connectionManager.refreshSchemaCache("conn-1");
    let execution: Promise<void>;
    if (autoSkip) {
      connectionManager.getSkipTableMutationPreview.mockImplementationOnce(
        () => {
          queueMicrotask(() => queueMicrotask(startRefresh));
          return true;
        },
      );
      execution = panel.webview.dispatchMessage({
        type: "deleteRows",
        payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
      });
    } else {
      await panel.webview.dispatchMessage({
        type: "deleteRows",
        payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
      });
      execution = panel.webview.dispatchMessage({
        type: "confirmMutationPreview",
        payload: { operationId: "op-1", previewToken: "preview-token" },
      });
      queueMicrotask(startRefresh);
    }
    await execution;
    expect(getColumnsMock).toHaveBeenCalledTimes(2);
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: expect.stringContaining("Schema metadata changed"),
        affectedRows: 0,
        rowOutcomes: [],
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
    metadata.resolve([{ name: "new_id", isPrimaryKey: true }]);
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({
          columns: [{ name: "new_id", isPrimaryKey: true }],
        }),
      }),
    );
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
  });

  it.each([
    false,
    true,
  ])("never prepares old columns under a new pending generation (autoSkip=%s)", async (autoSkip) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getSkipTableMutationPreview.mockReturnValue(autoSkip);
    const metadata = deferred<MockColumn[]>();
    const statements = deferred<string[]>();
    const builder = vi.fn(() => statements.promise);
    const driver = {
      ...connectionManager.getDriver(),
      buildMutationPreviewStatements: builder,
    };
    connectionManager.getDriver.mockReturnValue(driver);
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: {
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "007" } }],
        skippedRows: [],
        previewStatements: [],
      },
    });
    getColumnsMock.mockImplementationOnce(() => metadata.promise);
    const preparation = panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-1",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "007" } }],
      },
    });
    queueMicrotask(() => connectionManager.refreshSchemaCache("conn-1"));
    await vi.waitFor(() => expect(getColumnsMock).toHaveBeenCalledTimes(2));
    metadata.resolve([
      { name: "id", isPrimaryKey: true },
      { name: "new_name", isPrimaryKey: false },
    ]);
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "metadataRefresh" }),
      }),
    );
    statements.resolve(["UPDATE users SET name='007' WHERE id=1"]);
    await preparation;
    expect(prepareApplyChangesPlanMock).not.toHaveBeenCalled();
    expect(builder).not.toHaveBeenCalled();
    expect(createApplyChangesPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "applyResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: expect.stringContaining("Schema metadata changed"),
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "apply-preview-token" },
    });
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
  });

  it.each([
    false,
    true,
  ])("retains the preparation snapshot when metadata resolves during an async preview builder (autoSkip=%s)", async (autoSkip) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getSkipTableMutationPreview.mockReturnValue(autoSkip);
    const metadata = deferred<MockColumn[]>();
    const statements = deferred<string[]>();
    const builder = vi.fn(() => statements.promise);
    const initialColumns = [
      { name: "id", isPrimaryKey: true },
      { name: "name", isPrimaryKey: false },
    ];
    const driver = {
      ...connectionManager.getDriver(),
      buildMutationPreviewStatements: builder,
    };
    connectionManager.getDriver.mockReturnValue(driver);
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: {
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "007" } }],
        skippedRows: [],
        previewStatements: [],
      },
    });
    const preparation = panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-1",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "007" } }],
      },
    });
    await vi.waitFor(() => expect(builder).toHaveBeenCalledTimes(1));
    expect(prepareApplyChangesPlanMock.mock.calls[0]?.[6]).toEqual(
      initialColumns,
    );
    getColumnsMock.mockImplementationOnce(() => metadata.promise);
    connectionManager.refreshSchemaCache("conn-1");
    metadata.resolve([
      { name: "id", isPrimaryKey: true },
      { name: "new_name", isPrimaryKey: false },
    ]);
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "metadataRefresh" }),
      }),
    );
    statements.resolve(["UPDATE users SET name='007' WHERE id=1"]);
    await preparation;
    expect(createApplyChangesPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "applyResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: expect.stringContaining("Schema metadata changed"),
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "apply-preview-token" },
    });
    expect(confirmMutationPreviewMock).not.toHaveBeenCalled();
  });

  it("normalizes fetchPage pagination before querying data service", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledWith(
      expect.any(String),
      expect.any(String),
      1,
      expect.objectContaining({
        enableScripts: true,
        retainContextWhenHidden: true,
      }),
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: {
        fetchId: 1,
        page: "0",
        pageSize: "25000",
        filters: [],
        sort: null,
      },
    });

    expect(getPageMock).toHaveBeenNthCalledWith(
      1,
      "conn-1",
      "db1",
      "public",
      "users",
      1,
      10000,
      [],
      null,
      false,
      expect.any(AbortSignal),
    );

    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: {
        fetchId: 2,
        page: "abc",
        pageSize: "2.9",
        filters: [],
        sort: null,
      },
    });

    expect(getPageMock).toHaveBeenNthCalledWith(
      2,
      "conn-1",
      "db1",
      "public",
      "users",
      1,
      2,
      [],
      null,
      false,
      expect.any(AbortSignal),
    );
  });

  it.each([
    "pg",
    "mongodb",
  ])("wires readonly and %s identity state into the table webview", async (type) => {
    const columns = [{ name: "id", isPrimaryKey: true }];
    getColumnsMock.mockResolvedValueOnce(columns);

    const connectionManager = {
      getConnection: vi.fn(() => ({
        name: "Readonly",
        type,
        readOnly: true,
      })),
      getDriver: vi.fn(() => ({})),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 50),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    expect(createWebviewShellMock).toHaveBeenCalledWith(
      expect.objectContaining({
        extraCspDirectives: ["worker-src blob:"],
        initialState: expect.objectContaining({
          view: "table",
          connectionId: "conn-1",
          database: "db1",
          schema: "public",
          table: "users",
          isView: false,
          connectionReadOnly: true,
          mongoRowIdentity: type === "mongodb",
          defaultPageSize: 50,
        }),
      }),
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({ type: "ready" });

    expect(getColumnsMock).toHaveBeenCalledWith(
      "conn-1",
      "db1",
      "public",
      "users",
    );
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableInit",
      payload: {
        columns,
        intent: "initialize",
        primaryKeyColumns: ["id"],
        isView: false,
        connectionReadOnly: true,
        connectionSessionKey: expect.any(String),
      },
    });
  });

  it("does not let stale column metadata overwrite a schema refresh", async () => {
    let resolveInitialColumns!: (value: MockColumn[]) => void;
    let resolveRefreshedColumns!: (value: MockColumn[]) => void;
    let refreshListener: ((connectionId?: string) => void) | undefined;
    getColumnsMock
      .mockImplementationOnce(
        () =>
          new Promise<MockColumn[]>((resolve) => {
            resolveInitialColumns = resolve;
          }),
      )
      .mockImplementationOnce(
        () =>
          new Promise<MockColumn[]>((resolve) => {
            resolveRefreshedColumns = resolve;
          }),
      );

    const connectionManager = {
      getConnection: vi.fn(() => ({
        name: "Main",
        type: "pg",
        readOnly: false,
      })),
      getDriver: vi.fn(() => ({})),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(
        (listener: (connectionId?: string) => void) => {
          refreshListener = listener;
          return { dispose: vi.fn() };
        },
      ),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    const readyPromise = panel.webview.dispatchMessage({ type: "ready" });
    refreshListener?.("conn-1");
    resolveRefreshedColumns([{ name: "new_id", isPrimaryKey: true }]);
    await Promise.resolve();
    await Promise.resolve();
    resolveInitialColumns([{ name: "old_id", isPrimaryKey: true }]);
    await readyPromise;

    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableInit",
      payload: expect.objectContaining({
        columns: [{ name: "new_id", isPrimaryKey: true }],
      }),
    });
    expect(panel.webview.postMessage).not.toHaveBeenCalledWith(
      expect.objectContaining({
        payload: expect.objectContaining({
          columns: [{ name: "old_id", isPrimaryKey: true }],
        }),
      }),
    );
  });

  it("does not force table re-init for an open panel after connection settings change", async () => {
    const columns = [{ name: "id", isPrimaryKey: true }];
    getColumnsMock.mockResolvedValue(columns);

    let readOnly = false;
    const connectionManager = {
      getConnection: vi.fn(() => ({
        name: "Main",
        type: "pg",
        readOnly,
      })),
      getDriver: vi.fn(() => ({})),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({ type: "ready" });

    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableInit",
      payload: expect.objectContaining({ connectionReadOnly: false }),
    });
    expect(getColumnsMock).toHaveBeenCalledTimes(1);

    readOnly = true;
    vscodeMock.dispatchConfigurationChange("rapidb.connections");

    expect(getColumnsMock).toHaveBeenCalledTimes(1);
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(1);
    expect(panel.title).toContain("[Main]");
  });

  it("reuses existing panel on reveal without re-creating or re-initializing data", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({
        name: "Main",
        type: "pg",
        readOnly: false,
      })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({ type: "ready" });
    expect(getColumnsMock).toHaveBeenCalledTimes(1);

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    expect(vscodeMock.createWebviewPanel).toHaveBeenCalledTimes(1);
    expect(panel.reveal).toHaveBeenCalledTimes(1);
    expect(getColumnsMock).toHaveBeenCalledTimes(1);
  });

  it("deduplicates concurrent fetchPage calls with identical parameters", async () => {
    type FetchResult = { rows: []; totalCount: number; columns: [] };
    let resolveFetch: ((value: FetchResult) => void) | undefined;
    getPageMock.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveFetch = resolve;
        }),
    );

    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    const firstFetchPromise = panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: {
        fetchId: 1,
        page: 1,
        pageSize: 25,
        filters: [],
        sort: null,
      },
    });
    const secondFetchPromise = panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: {
        fetchId: 2,
        page: 1,
        pageSize: 25,
        filters: [],
        sort: null,
      },
    });

    await vi.waitFor(() => expect(getPageMock).toHaveBeenCalledTimes(1));

    if (!resolveFetch) {
      throw new Error("Expected in-flight fetch resolver");
    }
    resolveFetch({ rows: [], totalCount: 0, columns: [] });

    await Promise.all([firstFetchPromise, secondFetchPromise]);

    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableData",
      payload: { fetchId: 1, rows: [], totalCount: 0 },
    });
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableData",
      payload: { fetchId: 2, rows: [], totalCount: 0 },
    });
  });

  it("scopes Elasticsearch pages per viewer and resets on query changes, refresh and disposal", async () => {
    const connectionManager = {
      getConnection: () => ({ name: "ES", type: "elasticsearch" }),
      getDriver: vi.fn(() => ({})),
      getDefaultPageSize: () => 25,
      getConnectionLoss: () => undefined,
      onDidDisconnect: () => ({ dispose: vi.fn() }),
    };
    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "default",
      "indices",
      "records",
    );
    const panel = createdPanel();
    if (!panel) throw new Error("Expected table panel instance");
    let fetchId = 0;
    const read = async (options: Record<string, unknown> = {}) => {
      await panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId: ++fetchId, page: 1, pageSize: 25, ...options },
      });
      expect(getPageMock).toHaveBeenCalledTimes(fetchId);
      expect(panel.webview.postMessage).toHaveBeenCalledWith({
        type: "tableData",
        payload: expect.objectContaining({ fetchId }),
      });
      const args: unknown[] = getPageMock.mock.lastCall ?? [];
      const scope = args.at(-1);
      if (!(scope instanceof AbortSignal))
        throw new Error("Expected an Elasticsearch browsing scope");
      expect(scope.aborted).toBe(false);
      return scope;
    };
    const first = await read();
    expect(await read({ page: 7 })).toBe(first);
    const filters = [{ column: "_id", operator: "eq", value: "some-id" }];
    const filtered = await read({ filters });
    expect(first.aborted).toBe(true);
    const sort = { column: "_source", direction: "desc" };
    const sorted = await read({ filters, sort });
    expect(filtered.aborted).toBe(true);
    const resized = await read({ filters, sort, pageSize: 10 });
    expect(sorted.aborted).toBe(true);
    const refreshed = await read({
      filters,
      sort,
      pageSize: 10,
      refreshMetadata: true,
    });
    expect(resized.aborted).toBe(true);
    const dataOnly = await read({
      filters,
      sort,
      pageSize: 10,
      refreshData: true,
    });
    expect(refreshed.aborted).toBe(true);
    expect(await read({ filters, sort, pageSize: 10, page: 2 })).toBe(dataOnly);
    panel.dispose();
    expect(dataOnly.aborted).toBe(true);
  });

  it("routes deleteRows through mutation preview when prepared plan exists", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => false),
    };

    prepareDeleteRowsPlanMock.mockResolvedValueOnce({
      connectionId: "conn-1",
      database: "db1",
      schema: "public",
      table: "users",
      executionMode: "sequential",
      operations: [{ sql: "DELETE FROM users WHERE id = ?", params: [1] }],
      previewStatements: ["DELETE FROM users WHERE id = 1"],
      verificationCriteriaList: [{ id: 1 }],
    });

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });

    expect(prepareDeleteRowsPlanMock).toHaveBeenCalledWith(
      "conn-1",
      "db1",
      "public",
      "users",
      [{ id: 1 }],
    );
    expect(createDeleteRowsPreviewMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableMutationPreview",
      payload: expect.objectContaining({ kind: "deleteRows" }),
    });
  });

  it("executes deleteRows immediately when preview skipping is enabled", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => true),
    };

    prepareDeleteRowsPlanMock.mockResolvedValueOnce({
      connectionId: "conn-1",
      database: "db1",
      schema: "public",
      table: "users",
      executionMode: "sequential",
      operations: [{ sql: "DELETE FROM users WHERE id = ?", params: [1] }],
      previewStatements: ["DELETE FROM users WHERE id = 1"],
      verificationCriteriaList: [{ id: 1 }],
    });
    confirmMutationPreviewMock.mockResolvedValueOnce({
      type: "deleteResult",
      payload: { success: true },
    });

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });

    expect(confirmMutationPreviewMock).toHaveBeenCalledWith(
      "preview-token",
      "op-1",
    );
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "deleteResult",
      payload: { success: true },
    });
    expect(panel.webview.postMessage).not.toHaveBeenCalledWith({
      type: "tableMutationPreview",
      payload: expect.anything(),
    });
  });

  it("executes insertRow immediately when preview skipping is enabled", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => true),
    };

    prepareInsertRowMock.mockResolvedValueOnce({
      connectionId: "conn-1",
      database: "db1",
      schema: "public",
      table: "users",
      previewStatements: ["INSERT INTO users (id) VALUES (1)"],
    });
    confirmMutationPreviewMock.mockResolvedValueOnce({
      type: "insertResult",
      payload: { success: true },
    });

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "insertRow",
      payload: { operationId: "op-1", values: { id: 1 } },
    });

    expect(createInsertPreviewMock).toHaveBeenCalledOnce();
    expect(confirmMutationPreviewMock).toHaveBeenCalledWith(
      "insert-preview-token",
      "op-1",
    );
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "insertResult",
      payload: { success: true },
    });
    expect(panel.webview.postMessage).not.toHaveBeenCalledWith({
      type: "tableMutationPreview",
      payload: expect.anything(),
    });
  });

  it("executes applyChanges immediately when preview skipping is enabled", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => true),
      getDriver: vi.fn(() => undefined),
    };

    prepareApplyChangesPlanMock.mockReturnValueOnce({
      executable: true,
      plan: {
        operations: [{ sql: "UPDATE users SET name = ? WHERE id = ?" }],
        previewStatements: ["UPDATE users SET name = 'Ada' WHERE id = 1"],
        updates: [],
        skippedRows: [],
      },
      result: {
        success: true,
        rowOutcomes: [],
      },
    });
    confirmMutationPreviewMock.mockResolvedValueOnce({
      type: "applyResult",
      payload: { success: true, rowOutcomes: [] },
    });

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-1",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Ada" } }],
      },
    });

    expect(createApplyChangesPreviewMock).toHaveBeenCalledOnce();
    expect(createApplyChangesPreviewMock).toHaveBeenCalledWith(
      "op-1",
      expect.objectContaining({ inserts: [] }),
    );
    expect(confirmMutationPreviewMock).toHaveBeenCalledWith(
      "apply-preview-token",
      "op-1",
    );
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "applyResult",
      payload: { success: true, rowOutcomes: [] },
    });
    expect(panel.webview.postMessage).not.toHaveBeenCalledWith({
      type: "tableMutationPreview",
      payload: expect.anything(),
    });
  });

  it.each([
    { supportsAtomicUpdateRows: undefined, refused: true },
    { supportsAtomicUpdateRows: true, refused: false },
  ])("checks driver-mode multi-row atomicity before previewing (atomic: $supportsAtomicUpdateRows)", async ({
    supportsAtomicUpdateRows,
    refused,
  }) => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Mongo", type: "mongodb" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => false),
      getDriver: vi.fn(() => ({ supportsAtomicUpdateRows })),
    };
    const updates = [
      { primaryKeys: { _id: 1 }, changes: { name: "Ada" } },
      { primaryKeys: { _id: 2 }, changes: { name: "Grace" } },
    ];
    prepareApplyChangesPlanMock.mockReturnValueOnce({
      executable: true,
      plan: {
        mode: "driver",
        operations: [],
        previewStatements: ["update 1", "update 2"],
        updates,
        skippedRows: [],
      },
    });

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "",
      "users",
    );
    const panel = createdPanel();
    if (!panel) throw new Error("Expected table panel instance");

    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: { operationId: "op-1", updates },
    });

    if (refused) {
      expect(createApplyChangesPreviewMock).not.toHaveBeenCalled();
      expect(panel.webview.postMessage).toHaveBeenCalledWith({
        type: "applyResult",
        payload: {
          operationId: "op-1",
          success: false,
          error:
            "This backend cannot guarantee an atomic multi-operation apply. Apply one row at a time.",
        },
      });
    } else {
      expect(createApplyChangesPreviewMock).toHaveBeenCalledOnce();
    }
  });

  it("builds an Elasticsearch update preview with the driver instance", async () => {
    const driver = new ElasticsearchDriver({ type: "elasticsearch" } as never);
    const get = vi.fn(async () => elasticsearchSourceMetadata("users"));
    Object.assign(driver, { connected: true, client: { indices: { get } } });
    const primaryKeys = elasticsearchKeys(driver, "doc-1");
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Elastic", type: "elasticsearch" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => false),
      getDriver: vi.fn(() => driver),
    };
    prepareApplyChangesPlanMock.mockReturnValueOnce({
      executable: true,
      plan: {
        updates: [{ primaryKeys, changes: { label: "Ada" } }],
        skippedRows: [],
        previewStatements: [],
      },
    });

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "",
      "users",
    );
    const panel = createdPanel();
    if (!panel) throw new Error("Expected table panel instance");

    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-1",
        updates: [{ primaryKeys, changes: { label: "Ada" } }],
      },
    });

    expect(get).toHaveBeenCalledExactlyOnceWith(
      {
        index: "users",
        include_defaults: true,
        flat_settings: true,
        local: false,
      },
      undefined,
    );
    expect(createApplyChangesPreviewMock).toHaveBeenCalledWith(
      "op-1",
      expect.objectContaining({
        apply: expect.objectContaining({
          previewStatements: [
            expect.stringContaining(
              "/users/_update/doc-1?if_seq_no=3&if_primary_term=1",
            ),
          ],
        }),
      }),
    );
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableMutationPreview",
      payload: expect.anything(),
    });
  });

  it("returns immediate success when prepared delete plan is empty", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    prepareDeleteRowsPlanMock.mockResolvedValueOnce(null);

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [] },
    });

    expect(createDeleteRowsPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: true,
        affectedRows: 0,
        rowOutcomes: [],
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
  });

  it("returns delete failure when preparing delete preview plan throws", async () => {
    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    prepareDeleteRowsPlanMock.mockRejectedValueOnce(new Error("Plan failed"));

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });

    expect(createDeleteRowsPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        success: false,
        error: "Plan failed",
        affectedRows: 0,
        changesPossible: false,
        outcomeUnknown: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: { id: 1 },
            status: "skipped",
            success: false,
            message: "Plan failed",
          },
        ],
      },
    });
  });

  it("uses connection-specific object labels in the tab title", () => {
    const redisManager = {
      getConnection: vi.fn(() => ({ name: "Cache", type: "redis" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      redisManager as never,
      "conn-redis",
      "db0",
      "db0",
      "activity",
    );

    expect(vscodeMock.createWebviewPanel).toHaveBeenLastCalledWith(
      "rapidb.tablePanel",
      "activity:* (keyspace) [Cache]",
      expect.anything(),
      expect.anything(),
    );

    TablePanel.disposeAll();

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      redisManager as never,
      "conn-redis",
      "db0",
      "db0",
      REDIS_ALL_KEYS_TABLE,
    );
    expect(vscodeMock.createWebviewPanel).toHaveBeenLastCalledWith(
      "rapidb.tablePanel",
      "All keys (keyspace) [Cache]",
      expect.anything(),
      expect.anything(),
    );
    expect(createWebviewShellMock).toHaveBeenLastCalledWith(
      expect.objectContaining({
        initialState: expect.objectContaining({
          table: REDIS_ALL_KEYS_TABLE,
          displayTableName: "All keys",
        }),
      }),
    );

    TablePanel.disposeAll();

    const mongoManager = {
      getConnection: vi.fn(() => ({ name: "Docs", type: "mongodb" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      mongoManager as never,
      "conn-mongo",
      "app_db",
      "app_db",
      "users",
      false,
      "table",
    );

    expect(vscodeMock.createWebviewPanel).toHaveBeenLastCalledWith(
      "rapidb.tablePanel",
      "users (collection) [Docs]",
      expect.anything(),
      expect.anything(),
    );
  });

  it("redacts known credentials in filter errors without changing driver classification", async () => {
    const password = "synthetic-filter-password-11";
    const message = `invalid input syntax for type uuid: ${password}`;
    getPageMock.mockRejectedValueOnce(new Error(message));
    const isTableFilterError = vi.fn((value: string) => value === message);

    const connectionManager = {
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionDiagnosticContext: () => ({ password }),
      getDriverCapabilities: vi.fn(() => ({ isTableFilterError })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    };

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      connectionManager as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );

    const panel = createdPanel();
    if (!panel) {
      throw new Error("Expected table panel instance");
    }

    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: {
        fetchId: 3,
        page: 1,
        pageSize: 25,
        filters: [{ column: "id", operator: "eq", value: "bad-uuid" }],
        sort: null,
      },
    });

    expect(isTableFilterError).toHaveBeenCalledWith(message);
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableError",
      payload: {
        fetchId: 3,
        error: "invalid input syntax for type uuid: [REDACTED]",
        isFilterError: true,
      },
    });
  });

  it("redacts the table's unexpected driver errors in the toast and the console", async () => {
    const password = "synthetic-table-password-11";
    const failure = new Error(`Driver is unavailable: ${password}`);
    const log = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const connectionManager = {
        getConnection: () => ({ name: "Main", type: "pg" }),
        getConnectionDiagnosticContext: () => ({ password }),
        getDefaultPageSize: () => 25,
        getDriver: () => {
          throw failure;
        },
        getConnectionLoss: () => undefined,
        onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      };
      TablePanel.createOrShow(
        { extensionUri: {} } as never,
        connectionManager as never,
        "conn-1",
        "db1",
        "public",
        "users",
      );
      await createdPanel()?.webview.dispatchMessage({ type: "exportCSV" });
      expect(vscodeMock.module.window.showErrorMessage).toHaveBeenCalledWith(
        "[RapiDB] Unexpected error: Driver is unavailable: [REDACTED]",
      );
      expect(log).toHaveBeenCalledWith(
        "[RapiDB] TablePanel unhandled error:",
        expect.stringContaining("Driver is unavailable: [REDACTED]"),
      );
      expect(JSON.stringify(log.mock.calls)).not.toContain(password);
    } finally {
      log.mockRestore();
    }
  });
});
