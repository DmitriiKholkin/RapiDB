import { BSON, BSONRegExp, Long } from "mongodb";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MutationConflictError } from "../../src/extension/dbDrivers/mutationExecutionState";
import { REDIS_ALL_KEYS_TABLE } from "../../src/extension/dbDrivers/redisKeyspace";
import {
  markRequestRefusal,
  markRetryableRequestRefusal,
} from "../../src/extension/dbDrivers/requestRefusal";
import type { IDBDriver } from "../../src/extension/dbDrivers/types";
import { TABLE_PROJECTION } from "../../src/extension/dbDrivers/types";
import { QueryPanelController } from "../../src/extension/panels/queryPanelController";
import { TablePanel } from "../../src/extension/panels/tablePanel";
import type {
  TablePage,
  TablePageReadOptions,
} from "../../src/extension/table/tableDataContracts";
import type { TableReadService } from "../../src/extension/table/tableReadService";
import type { ChunkedExportData } from "../../src/extension/utils/exportService";
import {
  formatTableCsvExportValue,
  serializeJsonExportRecord,
} from "../../src/extension/utils/exportValueFormat";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
import type { TableMutationPreviewPayload } from "../../src/shared/webviewContracts";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

type MockColumn = { name: string; isPrimaryKey: boolean };

const getColumnsMock = vi.hoisted(() =>
  vi.fn(async (): Promise<MockColumn[]> => []),
);
const getPageMock = vi.hoisted(() =>
  vi.fn<TableReadService["getPage"]>(async () => ({
    rows: [],
    totalCount: 0,
    columns: [],
  })),
);
const getPageChunksMock = vi.hoisted(() =>
  vi.fn<TableReadService["getPageChunks"]>(async function* (...args) {
    const { signal, assertExportSession } = args[8] ?? {};
    const pageArgs: Parameters<TableReadService["getPage"]> = [...args];
    pageArgs[8] = { skipCount: true, signal };
    const { columns, rows } = await getPageMock(...pageArgs);
    assertExportSession?.();
    yield { columns, rows };
  }),
);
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
      plan: import("../../src/extension/table/tableDataContracts").PreparedDeletePlan,
    ) => Promise<string | undefined>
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

vi.mock("../../src/extension/table/tableReadService", () => ({
  TableReadService: class {
    getColumns = getColumnsMock;
    getPage = getPageMock;
    getPageChunks = getPageChunksMock;
    exportAll = exportAllMock;
    clearForConnection = clearForConnectionMock;
  },
}));

vi.mock("../../src/extension/table/tableMutationService", () => ({
  TableMutationService: class {
    prepareInsertRow = prepareInsertRowMock;
    prepareDeleteRowsPlan = prepareDeleteRowsPlanMock;
    executePreparedDeletePlan = executePreparedDeletePlanMock;
  },
}));

vi.mock(
  "../../src/extension/table/tableMutationExecution",
  async (importOriginal) => ({
    getAtomicApplyRefusal: (
      await importOriginal<
        typeof import("../../src/extension/table/tableMutationExecution")
      >()
    ).getAtomicApplyRefusal,
    prepareApplyChangesPlan: prepareApplyChangesPlanMock,
  }),
);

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

function deletePreviewPlan(): import("../../src/extension/table/tableDataContracts").PreparedDeletePlan {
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

  async function openSchemaRefreshPath(type = "pg") {
    let refreshListener: ((connectionId?: string) => void) | undefined;
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main", type })),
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
    });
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

  it("sends the current columns before a page that was read with other ones", async () => {
    const { panel } = await openSchemaRefreshPath("mysql");
    const columns = [
      { name: "id", isPrimaryKey: true },
      { name: "name", isPrimaryKey: false },
      { name: "extra", isPrimaryKey: false },
    ];
    getColumnsMock.mockResolvedValue(columns);
    getPageMock.mockResolvedValue({
      columns: columns as never,
      rows: [{ id: 1, name: "one", extra: "new" }],
      totalCount: 1,
    } as never);
    const sent = () =>
      panel.webview.postMessage.mock.calls.map(
        ([message]: unknown[]) => (message as { type: string }).type,
      );
    const fetchPage = (fetchId: number) =>
      panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId, page: 2, pageSize: 25 },
      });
    panel.webview.postMessage.mockClear();

    await fetchPage(1);
    expect(sent()).toEqual(["tableInit", "tableData"]);
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableInit",
      payload: expect.objectContaining({ intent: "metadataRefresh", columns }),
    });

    await fetchPage(2);
    expect(sent()).toEqual(["tableInit", "tableData", "tableData"]);
  });

  it("answers a page and a result that are too large for one message", async () => {
    const { panel } = await openSchemaRefreshPath("redis");
    getPageMock.mockResolvedValueOnce({
      columns: [{ name: "id" }],
      rows: [{ id: 1 }, { id: 2 }],
      totalCount: 2,
    } as never);
    const tooLarge = new RangeError("Invalid string length");
    panel.webview.postMessage.mockRejectedValueOnce(tooLarge);
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 7, page: 1, pageSize: 500 },
    });
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableError",
        payload: {
          fetchId: 7,
          error: expect.stringMatching(
            /^This page of 2 rows is too large to show.*Choose fewer rows per page/,
          ),
          refused: true,
          pageTooLarge: true,
        },
      }),
    );

    // The same message would fail again, and Apply would wait for ever.
    prepareApplyChangesPlanMock.mockImplementationOnce(() => {
      throw new Error("x".repeat(5000));
    });
    panel.webview.postMessage.mockRejectedValueOnce(tooLarge);
    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: {
        operationId: "op-large",
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
      },
    });
    await vi.waitFor(() =>
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "applyResult",
        payload: {
          operationId: "op-large",
          success: false,
          error: `${"x".repeat(2000)}…`,
        },
      }),
    );
  });

  it("shows no page read with other columns when the new ones cannot be read", async () => {
    const { panel } = await openSchemaRefreshPath("mysql");
    getColumnsMock.mockRejectedValue(new Error("lost packet"));
    getPageMock.mockResolvedValue({
      columns: [{ name: "id" }, { name: "title" }] as never,
      rows: [{ id: 1, title: "one" }],
      totalCount: 1,
    } as never);
    panel.webview.postMessage.mockClear();
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 1, page: 2, pageSize: 25 },
    });
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableError",
      payload: expect.objectContaining({
        fetchId: 1,
        error: expect.stringContaining("lost packet"),
      }),
    });
    expect(panel.webview.postMessage).not.toHaveBeenCalledWith(
      expect.objectContaining({ type: "tableData" }),
    );
  });

  it.each([
    "aux",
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
    const connectionManager = createFakeConnectionManager({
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
    });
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

  it.each([
    "fresh",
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
    const connectionManager = createFakeConnectionManager({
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
    });
    const { TableReadService } = await vi.importActual<
      typeof import("../../src/extension/table/tableReadService")
    >("../../src/extension/table/tableReadService");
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
    const { TableReadService } = await vi.importActual<
      typeof import("../../src/extension/table/tableReadService")
    >("../../src/extension/table/tableReadService");
    const reads = new TableReadService(manager);
    if (realPreviews) {
      const { TableMutationService } = await vi.importActual<
        typeof import("../../src/extension/table/tableMutationService")
      >("../../src/extension/table/tableMutationService");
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
    "a stopped query",
    "Disconnect during a query",
  ])("starts a new session after %s only when the user asks for it", async (cause) => {
    const { manager, panel, driver, driverFactory } =
      await restoreWithRealConnectionManager();
    let block: string | undefined;
    Object.assign(driver, { getAutomaticReconnectBlockReason: () => block });
    const lose = async () => {
      block = "SQLite session was lost. Use Connect.";
    };
    await panel.webview.dispatchMessage({ type: "ready" });
    try {
      if (cause === "a stopped query") await lose();
      else driver.disconnect.mockImplementationOnce(lose);
      driver.isConnected.mockReturnValue(false);
      await manager.disconnectFrom("conn-1");
      const notice = {
        type: "tableConnectionInvalidated",
        payload: {
          message: expect.stringMatching(
            /is disconnected\. Its session is lost, .*temporary tables.*Press Reconnect/,
          ),
          action: "reconnect",
        },
      };
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith(notice);

      for (const payload of [undefined, { reconnect: "yes" }]) {
        panel.webview.postMessage.mockClear();
        await panel.webview.dispatchMessage({ type: "ready", payload });
        expect(panel.webview.postMessage).toHaveBeenCalledExactlyOnceWith(
          notice,
        );
      }
      expect(driverFactory).toHaveBeenCalledOnce();

      await panel.webview.dispatchMessage({
        type: "ready",
        payload: { reconnect: true },
      });
      expect(driverFactory).toHaveBeenCalledTimes(2);
      expect(manager.getAutomaticReconnectBlockReason("conn-1")).toBe(
        undefined,
      );
      expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
        type: "tableInit",
        payload: expect.objectContaining({ intent: "connectionRefresh" }),
      });
    } finally {
      await manager.dispose();
    }
  });

  it.each([
    [
      "disconnected",
      "The connection was disconnected before the export finished.",
    ],
    [
      "lost",
      /^The database server is unreachable: .* Details: read EADDRNOTAVAIL\.$/,
    ],
    ["replaced", /^Export connection changed\. The export was stopped; retry/],
    ["closed", "The table panel was closed before the export finished."],
  ])("says why an export ended between two chunks: %s", async (cause, reason) => {
    const { manager, panel, driver } = await restoreWithRealConnectionManager();
    await panel.webview.dispatchMessage({ type: "ready" });
    try {
      let shown: string | undefined;
      const chunk = { columns: [], rows: [] };
      exportAllMock.mockImplementationOnce(async function* () {
        yield chunk;
        yield chunk;
      });
      exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
        const chunks = loadChunks(new AbortController().signal)[
          Symbol.asyncIterator
        ]();
        await chunks.next();
        if (cause === "lost") {
          driver.onDidLoseConnection.mock.calls[0]?.[0](
            Object.assign(new Error("read EADDRNOTAVAIL"), {
              code: "EADDRNOTAVAIL",
            }),
          );
          await vi.waitFor(() =>
            expect(manager.getDriver("conn-1")).toBe(undefined),
          );
        } else if (cause === "closed") panel.dispose();
        else await manager.disconnectFrom("conn-1");
        if (cause === "replaced") await manager.connectTo("conn-1");
        await chunks.next().catch((failure: Error) => {
          shown = failure.message;
        });
      });
      await panel.webview.dispatchMessage({ type: "exportCSV" });
      // Outside the mock: the panel reports what is thrown inside it.
      expect(shown).toEqual(
        typeof reason === "string" ? reason : expect.stringMatching(reason),
      );
    } finally {
      await manager.dispose();
    }
  });

  it.each([
    [
      "disconnected",
      "Export Anyway",
      "[RapiDB] The export did not run. The connection was disconnected before the export started.",
    ],
    [
      "replaced",
      "Export Anyway",
      "[RapiDB] The export did not run. The connection changed before the export started. Retry using the current connection.",
    ],
    ["disconnected", undefined, undefined],
  ])("explains an export whose connection was %s behind the snapshot warning (answer: %s)", async (cause, answer, message) => {
    const { manager, panel } = await restoreWithRealConnectionManager();
    await panel.webview.dispatchMessage({ type: "ready" });
    try {
      const warning = vscodeMock.module.window.showWarningMessage;
      warning.mockImplementationOnce(async () => {
        await manager.disconnectFrom("conn-1");
        if (cause === "replaced") await manager.connectTo("conn-1");
        return answer;
      });
      await panel.webview.dispatchMessage({ type: "exportCSV" });
      expect(exportTableDataMock).not.toHaveBeenCalled();
      expect(warning.mock.calls.slice(1)).toEqual(message ? [[message]] : []);
    } finally {
      await manager.dispose();
    }
  });

  it.each([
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

  it.each([
    ["a confirmed", { success: true, outcomeUnknown: false }, false],
    ["an unknown", { success: false, outcomeUnknown: true }, true],
  ])("asks to check %s delete after a disconnect only when needed", async (_label, outcome, asks) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    prepareDeleteRowsPlanMock.mockResolvedValue({
      previewStatements: ["DELETE FROM users WHERE id=1"],
    });
    await panel.webview.dispatchMessage({
      type: "deleteRows",
      payload: { operationId: "op-1", primaryKeysList: [{ id: 1 }] },
    });
    confirmMutationPreviewMock.mockResolvedValue({
      type: "deleteResult",
      payload: {
        operationId: "op-1",
        affectedRows: 1,
        rowOutcomes: [],
        changesPossible: true,
        ...outcome,
      },
    });
    await panel.webview.dispatchMessage({
      type: "confirmMutationPreview",
      payload: { operationId: "op-1", previewToken: "preview-token" },
    });
    await panel.webview.dispatchMessage({
      type: "unsavedChangesState",
      payload: { hasUnsavedChanges: false, hasDeleteRecovery: true },
    });
    connectionManager.isConnected.mockReturnValue(false);
    const { connectionNotice } = TablePanel.prototype as unknown as {
      connectionNotice(): { message: string };
    };
    const [instance] = (TablePanel as unknown as { instances: Set<TablePanel> })
      .instances;
    expect(
      connectionNotice.call(instance).message.includes("awaiting verification"),
    ).toBe(asks);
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

  it.each([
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

  it("reports a conflict found while the preview is built as rows that Refresh can review", async () => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    const updates = [1, 2].map((id) => ({
      primaryKeys: { id },
      changes: { name: "Edit" },
    }));
    connectionManager.getDriver.mockReturnValue({
      buildMutationPreviewStatements: vi.fn(
        async (_operation, _database, _schema, _table, { primaryKeys }) => {
          if (primaryKeys.id === 2)
            throw new MutationConflictError("The index was replaced.");
          return ["POST /users"];
        },
      ),
    } as never);
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: { updates, skippedRows: [] },
    });

    await panel.webview.dispatchMessage({
      type: "applyChanges",
      payload: { operationId: "op-1", updates },
    });

    expect(createApplyChangesPreviewMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "applyResult",
      payload: expect.objectContaining({
        success: false,
        error: "The index was replaced.",
        changesPossible: false,
        outcomeUnknown: false,
        failedRows: [0, 1],
        conflictRows: [1],
        rowOutcomes: [0, 1].map((rowIndex) =>
          expect.objectContaining({ rowIndex, status: "not_applied" }),
        ),
      }),
    });
  });

  it.each([
    "resolves false",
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

  it("counts again when a later page was read with other columns than the total", async () => {
    const { panel, refresh } = await openSchemaRefreshPath("mysql");
    const rows = Array.from({ length: 2 }, () => ({}));
    const column = (nativeType: string) => [{ name: "v", nativeType }] as never;
    const before = column("int");
    await refresh(before);
    getPageMock.mockResolvedValue({ rows, columns: before, totalCount: 0 });
    getPageMock.mockResolvedValueOnce({ rows, columns: before, totalCount: 8 });
    const fetch = (page: number) =>
      panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId: page, page, pageSize: 2, filters: [], sort: null },
      });
    const calls = getPageMock.mock.calls.length;
    await fetch(1);
    await fetch(2);
    expect(getPageMock).toHaveBeenCalledTimes(calls + 2);
    // Read again by the driver: the filter now compares another type.
    const after = column("varchar(9)");
    getPageMock.mockResolvedValueOnce({ rows, columns: after, totalCount: 0 });
    getPageMock.mockResolvedValueOnce({ rows, columns: after, totalCount: 40 });
    await fetch(3);
    expect(getPageMock).toHaveBeenCalledTimes(calls + 4);
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableData",
      payload: expect.objectContaining({ fetchId: 3, totalCount: 40 }),
    });
  });

  it("reuses only exact totals for page navigation and recounts after sort, refresh or filter changes", async () => {
    const { panel } = await openSchemaRefreshPath();
    const fetch = async (fetchId: number, page: number, options = {}) => {
      await panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId, page, pageSize: 1, ...options },
      });
      return getPageMock.mock.lastCall?.[8]?.skipCount;
    };
    const rows = [{ id: 1 }];
    const desc = { sort: { column: "id", direction: "desc" } };
    getPageMock.mockResolvedValue({ rows, columns: [], totalCount: 0 });
    getPageMock.mockResolvedValueOnce({ rows, columns: [], totalCount: 8 });
    await fetch(1, 1);
    expect(await fetch(2, 2)).toBe(true);
    getPageMock.mockResolvedValueOnce({ rows, columns: [], totalCount: 7 });
    expect(await fetch(3, 1, desc)).not.toBe(true);
    expect(await fetch(4, 2, desc)).toBe(true);
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableData",
      payload: expect.objectContaining({ fetchId: 4, totalCount: 7 }),
    });
    getPageMock.mockResolvedValueOnce({ rows, columns: [], totalCount: 3 });
    expect(await fetch(5, 1, { ...desc, refreshData: true })).not.toBe(true);
    const filtered = {
      ...desc,
      filters: [{ column: "id", operator: "eq", value: "1" }],
    };
    getPageMock.mockResolvedValueOnce({
      rows,
      columns: [],
      totalCount: 2,
      totalCountIsLowerBound: true,
    });
    expect(await fetch(6, 2, filtered)).not.toBe(true);
    expect(await fetch(7, 1, filtered)).not.toBe(true);
  });

  it("abandons a pending Mongo count when the filter changes", async () => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: "mongodb",
    });
    const pending = deferred<{ rows: []; columns: []; totalCount: number }>();
    const started = deferred<void>();
    getPageMock.mockImplementationOnce(() => {
      started.resolve();
      return pending.promise;
    });
    const first = panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 1, page: 1 },
    });
    await started.promise;
    const signal = getPageMock.mock.lastCall?.[8]?.signal;
    const filters = [{ column: "id", operator: "eq", value: "5" }];
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 2, page: 1, filters },
    });
    expect(signal?.aborted).toBe(true);
    pending.resolve({ rows: [], columns: [], totalCount: 50 });
    await first;
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { fetchId: 3, page: 2, filters },
    });
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableData",
      payload: expect.objectContaining({ fetchId: 3, totalCount: 0 }),
    });
  });

  it.each([
    "pg",
    "mongodb",
    "elasticsearch",
  ])("lets a running %s page load survive a metadata refresh, but not its total", async (type) => {
    const { panel, connectionManager } = await openSchemaRefreshPath(type);
    const pending = [0, 1].map(() => deferred<TablePage>());
    const rows = [{ id: 1 }];
    const load = async (fetchId: number, page: number, options = {}) => {
      const calls = getPageMock.mock.calls.length;
      const done = panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId, page, pageSize: 1, ...options },
      });
      await vi.waitFor(() =>
        expect(getPageMock).toHaveBeenCalledTimes(calls + 1),
      );
      const read = getPageMock.mock.lastCall?.[8];
      return { done, read, aborted: () => isAborted(read) };
    };
    const isAborted = (read?: TablePageReadOptions) =>
      Boolean(read?.signal?.aborted || read?.browsingSnapshot?.aborted);
    const refresh = () => connectionManager.refreshSchemaCache("conn-1");

    getPageMock.mockReturnValueOnce(pending[0].promise);
    const running = await load(1, 1);
    refresh();
    expect(running.aborted()).toBe(false);
    pending[0].resolve({ rows, columns: [], totalCount: 8 });
    await running.done;
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "tableData",
      payload: expect.objectContaining({ fetchId: 1, rows, totalCount: 8 }),
    });
    expect(running.read?.browsingSnapshot?.aborted).toBe(
      type === "elasticsearch" ? true : undefined,
    );

    getPageMock.mockResolvedValueOnce({ rows, columns: [], totalCount: 9 });
    const counted = await load(2, 2);
    await counted.done;
    expect(counted.read?.skipCount).not.toBe(true);

    // A read the refresh left running still ends with a new view and the tab.
    getPageMock.mockReturnValueOnce(pending[1].promise);
    const left = await load(3, 3);
    refresh();
    expect(left.aborted()).toBe(false);
    const sorted = await load(4, 1, {
      sort: { column: "id", direction: "desc" },
    });
    expect(left.aborted()).toBe(true);
    await sorted.done;
    pending[1].resolve({ rows, columns: [], totalCount: 10 });
    await left.done;
    getPageMock.mockReturnValueOnce(new Promise(() => undefined));
    const last = await load(5, 2);
    refresh();
    panel.dispose();
    expect(last.aborted()).toBe(true);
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
    const signal = getPageMock.mock.lastCall?.[8]?.signal;
    expect(signal).toBeInstanceOf(AbortSignal);
    expect(signal?.aborted).toBe(false);
    panel.dispose();
    expect(signal?.aborted).toBe(true);
  });

  it.each([
    { type: "exportCSV", kind: "mongodb" },
    { type: "exportJSON", kind: "dynamodb" },
  ])("formats native $kind page chunks before column reordering for $type", async ({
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
      // MongoDB table CSV writes the values the grid shows, not Extended JSON.
      expect(typeof row.payload).toBe("string");
      expect(
        formatTableCsvExportValue(
          chunk.rows[0].payload,
          chunk.columns[1].category,
          chunk.columns[1].nativeType,
        ),
      ).toBe(row.payload);
      expect(chunk.rows[0]._id).toBe("one");
    } else {
      expect(serialized.payload.M.$rapiDB.M.type).toEqual({
        S: "ordinary-customer-value",
      });
      expect(serialized.payload.M.binary).toEqual({ B: "AQ==" });
      expect(serialized._id).toEqual({ S: "one" });
    }
  });

  it.each([
    "exportJSON",
    "exportCSV",
  ])("leaves a hidden MongoDB field out of %s even when it cannot be written", async (type) => {
    const { panel, connectionManager, refresh } = await openSchemaRefreshPath();
    await refresh([
      { name: "_id", isPrimaryKey: true },
      { name: "hidden", isPrimaryKey: false },
    ]);
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: "mongodb",
    });
    const driver = new MongoDBDriver({ id: "qa", name: "QA", type: "mongodb" });
    connectionManager.getDriver.mockReturnValue(driver as never);
    const row = Reflect.get(driver, "toRow").call(
      driver,
      BSON.deserialize(
        BSON.serialize({ _id: "one", hidden: { $oid: "literal" } }),
        { promoteValues: false },
      ),
    );
    const columns = ["_id", "hidden"].map((name) => ({
      name,
      nativeType: "string",
      category: "text",
    }));
    getPageMock.mockResolvedValueOnce({
      columns,
      rows: [row],
      totalCount: 1,
    } as never);
    const rows: unknown[] = [];
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      for await (const chunk of loadChunks(new AbortController().signal))
        rows.push(...chunk.rows);
    });
    await panel.webview.dispatchMessage({
      type,
      payload: {
        limitToPage: { page: 1, pageSize: 25 },
        columnOrder: ["_id"],
        hiddenColumns: ["hidden"],
      },
    });
    expect(rows).toEqual([{ _id: "one" }]);
  });

  it.each([
    "mongodb",
    "dynamodb",
    "pg",
  ])("fails a %s export on a field the table view has never shown instead of dropping it", async (kind) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: kind,
    });
    const source = { id: "1", name: "one", rare: "RARE-ATTR" };
    let row: Record<string, unknown> = source;
    if (kind !== "pg") {
      const driver =
        kind === "mongodb"
          ? new MongoDBDriver({ id: "qa", name: "QA", type: "mongodb" })
          : new DynamoDBDriver({ id: "qa", name: "QA", type: "dynamodb" });
      const formatRow = Reflect.get(
        driver,
        kind === "mongodb" ? "toRow" : "formatDynamoRowForDisplay",
      );
      const nativeSource =
        kind === "mongodb"
          ? BSON.deserialize(BSON.serialize(source), { promoteValues: false })
          : source;
      connectionManager.getDriver.mockReturnValue(driver as never);
      row = formatRow.call(driver, nativeSource);
    }
    getPageMock.mockResolvedValueOnce({
      columns: [
        { name: "id", nativeType: "string", category: "text" },
        { name: "name", nativeType: "string", category: "text" },
      ],
      rows: [row],
      totalCount: 1,
    } as never);
    let exportError: unknown;
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      try {
        for await (const _chunk of loadChunks(new AbortController().signal));
      } catch (error) {
        exportError = error;
      }
    });
    await panel.webview.dispatchMessage({
      type: "exportJSON",
      payload: {
        limitToPage: { page: 1, pageSize: 25 },
        columnOrder: ["id", "name"],
      },
    });
    expect((exportError as Error | undefined)?.message).toBe(
      `Export stopped: column "rare" is in the table data but not among the Table Viewer's columns, so it would be left out of the file. ${
        kind === "pg"
          ? "If the column was added after the table was opened, Refresh the table and retry; otherwise use a query or a database-native export to include it."
          : "The Table Viewer knows only the fields in its sample and in the pages it loaded, so Refresh may not add it. Use a query or a database-native export to include it."
      }`,
    );
  });

  it.each([
    "mongodb",
    "dynamodb",
  ])("exports a %s field that only an earlier page had shown, or stops", async (kind) => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    connectionManager.getConnection.mockReturnValue({
      name: "Main",
      type: kind,
    });
    const column = (name: string) => ({
      name,
      nativeType: "string",
      category: "text" as const,
    });
    const load = async (row: Record<string, string>, fetchId: number) => {
      getPageMock.mockResolvedValueOnce({
        columns: Object.keys(row).map(column),
        rows: [row],
        totalCount: 1,
      } as never);
      await panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId, page: 1 },
      });
    };
    // A filter shows "rare"; without it the page has no such field.
    await load({ id: "1", rare: "r" }, 1);
    await load({ id: "2" }, 2);
    const exported = async (payload: Record<string, unknown>) => {
      exportAllMock.mockImplementationOnce(async function* () {
        yield { columns: [column("id")], rows: [{ id: "1", rare: "r" }] };
      });
      let result: unknown;
      exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
        try {
          for await (const chunk of loadChunks(new AbortController().signal))
            result = chunk.rows;
        } catch (error) {
          result = (error as Error).message;
        }
      });
      vscodeMock.module.window.showWarningMessage.mockResolvedValueOnce(
        "Export Anyway",
      );
      await panel.webview.dispatchMessage({ type: "exportJSON", payload });
      return result;
    };
    expect(await exported({ columnOrder: ["id"] })).toMatch(
      /^Export stopped: column "rare" is in the table data/,
    );
    expect(
      await exported({ columnOrder: ["id"], hiddenColumns: ["rare"] }),
    ).toEqual([{ id: "1" }]);
    expect(await exported({ columnOrder: ["rare", "id"] })).toEqual([
      { rare: "r", id: "1" },
    ]);
  });

  it.each([
    [
      "added",
      ["id", "name", "extra"],
      /column "extra" is in the table data but not among the Table Viewer's columns/,
    ],
    ["renamed", ["id", "title"], /column "title" is in the table data/],
    ["dropped", ["id"], /the table no longer has the column "name"/],
    ["dropped as its last one", [], /the table no longer has the column "id"/],
  ])("stops a SQL export of an empty table that had a column %s", async (_label, names, message) => {
    const { panel } = await openSchemaRefreshPath("mssql");
    exportAllMock.mockImplementationOnce(async function* () {
      yield {
        columns: names.map((name) => ({
          name,
          category: "text",
          nativeType: "varchar(30)",
        })),
        rows: [],
      };
    });
    let failure: unknown;
    exportTableDataMock.mockImplementationOnce(async ({ loadChunks }) => {
      try {
        for await (const _chunk of loadChunks(new AbortController().signal));
      } catch (error) {
        failure = error;
      }
    });
    await panel.webview.dispatchMessage({
      type: "exportCSV",
      payload: { columnOrder: ["id", "name"] },
    });
    expect((failure as Error | undefined)?.message).toMatch(message);
  });

  it.each([
    "exportCSV",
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
          { skipCount: true, signal: controller.signal },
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

  it.each([
    { databaseType: "pg", type: "exportCSV" },
    { databaseType: "mongodb", type: "exportJSON" },
  ])("requires acknowledgement of non-snapshot full $type for $databaseType", async ({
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
    "mongodb",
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
    "exportCSV",
  ])("keeps visible-column positions and metadata across sparse chunks for full %s", async (type) => {
    // Only a NoSQL chunk may lack a column; for SQL it means a dropped one.
    const { panel, refresh } = await openSchemaRefreshPath("redis");
    // "hidden" is a known column the user hid, so leaving it out is intended.
    await refresh([
      { name: "id", isPrimaryKey: true },
      { name: "name", isPrimaryKey: false },
      { name: "hidden", isPrimaryKey: false },
    ]);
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
        hiddenColumns: ["hidden"],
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
    { selection: ["unknown"] },
    { selection: [] },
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
      payload: { columnOrder: selection, hiddenColumns: ["id"] },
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
      await vi.waitFor(() => expect(getPageChunksMock).toHaveBeenCalledOnce());
      const guard = getPageChunksMock.mock.calls[0][8]?.assertExportSession;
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

  it.each([
    { type: "exportCSV", pageOnly: false, stage: "between-chunks" },
    { type: "exportJSON", pageOnly: true, stage: "pending-read" },
    { type: "exportCSV", pageOnly: true, stage: "save-dialog" },
  ] as const)("rejects $type after a same-schema reconnect ($stage, pageOnly=$pageOnly)", async ({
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
        { database: "db1", [TABLE_PROJECTION]: "number" },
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

  it("retries a failed metadata refresh once when Apply Changes runs", async () => {
    const { panel, connectionManager } = await openSchemaRefreshPath();
    const columns = [
      { name: "id", isPrimaryKey: true },
      { name: "name", isPrimaryKey: false },
    ];
    const failRefresh = async () => {
      getColumnsMock.mockRejectedValueOnce(new Error("database is locked"));
      connectionManager.refreshSchemaCache("conn-1");
      await vi.waitFor(() =>
        expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
          type: "tableError",
          payload: {
            error: "Schema metadata refresh failed: database is locked",
          },
        }),
      );
    };
    const apply = (operationId: string) =>
      panel.webview.dispatchMessage({
        type: "applyChanges",
        payload: {
          operationId,
          updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
        },
      });
    prepareApplyChangesPlanMock.mockReturnValue({
      executable: true,
      plan: {
        updates: [{ primaryKeys: { id: 1 }, changes: { name: "Edit" } }],
        skippedRows: [],
        previewStatements: ["UPDATE users"],
      },
    });

    await failRefresh();
    getColumnsMock.mockRejectedValueOnce(new Error("database is locked"));
    await apply("op-locked");
    expect(prepareApplyChangesPlanMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "applyResult",
      payload: expect.objectContaining({
        operationId: "op-locked",
        success: false,
        error: expect.stringMatching(
          /database is locked\. Nothing was written.*refresh the connection in the RapiDB Explorer/,
        ),
      }),
    });

    getColumnsMock.mockResolvedValue([
      { name: "id", isPrimaryKey: true },
      { name: "renamed", isPrimaryKey: false },
    ]);
    await apply("op-changed");
    expect(prepareApplyChangesPlanMock).not.toHaveBeenCalled();
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "applyResult",
      payload: expect.objectContaining({
        operationId: "op-changed",
        error: expect.stringContaining("Schema metadata changed"),
      }),
    });

    getColumnsMock.mockResolvedValue(columns);
    await panel.webview.dispatchMessage({
      type: "fetchPage",
      payload: { page: 1, pageSize: 25, refreshMetadata: true },
    });
    await failRefresh();
    await apply("op-unlocked");
    expect(prepareApplyChangesPlanMock).toHaveBeenCalledOnce();
    expect(panel.webview.postMessage).toHaveBeenCalledWith({
      type: "tableInit",
      payload: expect.objectContaining({ intent: "metadataRefresh", columns }),
    });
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

  it("normalizes fetchPage pagination before querying data service", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    });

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
      { signal: expect.any(AbortSignal), observeSqlDelete: false },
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
      { signal: expect.any(AbortSignal), observeSqlDelete: false },
    );
  });

  it.each([
    "pg",
    "mongodb",
  ])("wires readonly and %s identity state into the table webview", async (type) => {
    const columns = [{ name: "id", isPrimaryKey: true }];
    getColumnsMock.mockResolvedValueOnce(columns);

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        name: "Readonly",
        type,
        readOnly: true,
      })),
      getDriver: vi.fn(() => ({})),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 50),
    });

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

    const connectionManager = createFakeConnectionManager({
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

  it("reuses existing panel on reveal without re-creating or re-initializing data", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        name: "Main",
        type: "pg",
        readOnly: false,
      })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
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

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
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
    const connectionManager = createFakeConnectionManager({
      getConnection: () => ({ name: "ES", type: "elasticsearch" }),
      getDriver: vi.fn(() => ({})),
      getDefaultPageSize: () => 25,
      getConnectionLoss: () => undefined,
      onDidDisconnect: () => ({ dispose: vi.fn() }),
    });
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
      const scope = getPageMock.mock.lastCall?.[8]?.browsingSnapshot;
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

  it("starts a new Elasticsearch snapshot on a retry only when no page would be skipped", async () => {
    const { panel } = await openSchemaRefreshPath("elasticsearch");
    let fetchId = 0;
    const read = async (page: number, ok = true) => {
      if (!ok) getPageMock.mockRejectedValueOnce(new Error("connection reset"));
      await panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId: ++fetchId, page, pageSize: 100 },
      });
      return getPageMock.mock.lastCall?.[8]?.browsingSnapshot;
    };
    // Never served a page, so the same choice again may start over.
    const failed = await read(3, false);
    const first = await read(3);
    expect(first).not.toBe(failed);
    expect(first?.aborted).toBe(false);
    // In the middle of paging the driver has to refuse the ended snapshot.
    expect(await read(4, false)).toBe(first);
    expect(await read(4, false)).toBe(first);
    // Page 1 starts a new sequence, so nothing is skipped or repeated.
    const restarted = await read(1);
    expect(restarted).not.toBe(first);
    expect(first?.aborted).toBe(true);
    expect(await read(2)).toBe(restarted);
  });

  it("routes deleteRows through mutation preview when prepared plan exists", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => false),
    });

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
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => true),
    });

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
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => true),
    });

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
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => true),
      getDriver: vi.fn(() => undefined),
    });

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
  ])("checks driver-mode multi-row atomicity before previewing (atomic: $supportsAtomicUpdateRows)", async ({
    supportsAtomicUpdateRows,
    refused,
  }) => {
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Mongo", type: "mongodb" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
      getSkipTableMutationPreview: vi.fn(() => false),
      getDriver: vi.fn(() => ({ supportsAtomicUpdateRows })),
    });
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

  it("returns immediate success when prepared delete plan is empty", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    });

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
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    });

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

  it("uses connection-specific object labels in the tab title", async () => {
    const redisManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Cache", type: "redis" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    });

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
      "db0.activity:* (keyspace) [Cache]",
      expect.anything(),
      expect.anything(),
    );

    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      redisManager as never,
      "conn-redis",
      "db5",
      "db5",
      "activity",
    );
    expect(vscodeMock.createWebviewPanel).toHaveBeenLastCalledWith(
      "rapidb.tablePanel",
      "db5.activity:* (keyspace) [Cache]",
      expect.anything(),
      expect.anything(),
    );
    const { TableMutationPreviewController } = await import(
      "../../src/extension/panels/tableMutationPreviewController"
    );
    expect(TableMutationPreviewController).toHaveBeenLastCalledWith(
      expect.objectContaining({ tableName: "db5.activity:*" }),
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
      "db0.All keys (keyspace) [Cache]",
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

    const mongoManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Docs", type: "mongodb" })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
    });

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

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ name: "Main" })),
      getConnectionDiagnosticContext: () => ({ password }),
      getDriverCapabilities: vi.fn(() => ({ isTableFilterError })),
      getConnectionLoss: () => undefined,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      getDefaultPageSize: vi.fn(() => 25),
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

  it("tells the webview which read errors were refusals", async () => {
    getPageMock
      .mockRejectedValueOnce(
        markRequestRefusal(new Error("Redis key paging hit the limit.")),
      )
      .mockRejectedValueOnce(new Error("Query timed out."))
      .mockRejectedValueOnce(
        markRetryableRequestRefusal(
          new Error("Elasticsearch search returned incomplete results."),
        ),
      );
    TablePanel.createOrShow(
      { extensionUri: {} } as never,
      createFakeConnectionManager({
        getConnection: vi.fn(() => ({ name: "Main" })),
        getConnectionLoss: () => undefined,
        onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
        getDefaultPageSize: vi.fn(() => 25),
      }) as never,
      "conn-1",
      "db1",
      "public",
      "users",
    );
    const panel = createdPanel();
    if (!panel) throw new Error("Expected table panel instance");

    for (const fetchId of [3, 4, 5]) {
      await panel.webview.dispatchMessage({
        type: "fetchPage",
        payload: { fetchId, page: 2, pageSize: 25, filters: [], sort: null },
      });
    }

    expect(
      panel.webview.postMessage.mock.calls
        .map(([message]: [{ type: string }]) => message)
        .filter(({ type }: { type: string }) => type === "tableError"),
    ).toEqual([
      {
        type: "tableError",
        payload: {
          fetchId: 3,
          error: "Redis key paging hit the limit.",
          isFilterError: false,
          refused: true,
        },
      },
      {
        type: "tableError",
        payload: {
          fetchId: 4,
          error: "Query timed out.",
          isFilterError: false,
        },
      },
      {
        type: "tableError",
        payload: {
          fetchId: 5,
          error: "Elasticsearch search returned incomplete results.",
          isFilterError: false,
        },
      },
    ]);
  });

  it("redacts the table's unexpected driver errors in the toast and the console", async () => {
    const password = "synthetic-table-password-11";
    const failure = new Error(`Driver is unavailable: ${password}`);
    const logs: LogRecord[] = [];
    const restoreLogger = installLoggerSink((record) => logs.push(record));
    try {
      const connectionManager = createFakeConnectionManager({
        getConnection: () => ({ name: "Main", type: "pg" }),
        getConnectionDiagnosticContext: () => ({ password }),
        getDefaultPageSize: () => 25,
        getDriver: () => {
          throw failure;
        },
        getConnectionLoss: () => undefined,
        onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      });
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
      expect(logs).toContainEqual({
        level: "error",
        context: "TablePanel unhandled error",
        message: expect.stringContaining("Driver is unavailable: [REDACTED]"),
      });
      expect(JSON.stringify(logs)).not.toContain(password);
    } finally {
      restoreLogger();
    }
  });
});
