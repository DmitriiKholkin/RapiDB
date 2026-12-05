import { randomUUID } from "node:crypto";
import * as vscode from "vscode";
import {
  type QueryDatabaseScope,
  queryDatabaseFields,
  queryDatabaseTarget,
  readQueryDatabaseScope,
} from "../../shared/queryDatabaseTarget";
import {
  isRecord,
  parseQueryTargetBinding,
  type QueryEditorLanguage,
  type QueryTargetBinding,
} from "../../shared/webviewContracts";
import type { ConnectionManager } from "../connectionManager";
import { logErrorWithContext } from "../utils/errorHandling";
import { logger } from "../utils/logger";
import {
  attachPanelDisposables,
  attachPanelMessageHandler,
  disposePanelInstances,
} from "./panelLifecycle";
import { createPanelWebviewOptions } from "./panelRetentionPolicy";
import {
  currentQueryTargetSessionKey,
  type QueryPanelCachedResult,
  QueryPanelController,
} from "./queryPanelController";
import {
  APP_WEBVIEW_SHELL_LAYOUT,
  createWebviewShell,
  MONACO_SCROLLBAR_STYLES,
  WEBVIEW_SCROLLBAR_STYLES,
} from "./webviewShell";

const QUERY_PANEL_RETENTION_MODE = "retain" as const;
const QUERY_PANEL_RESOURCES = { includeMediaRoot: true };

interface QueryPanelSerializedState {
  panelId: string;
  connectionId: string;
  initialQueryText?: string;
  formatOnOpen?: boolean;
  isBookmarked?: boolean;
  editorLanguage?: QueryEditorLanguage;
}

function isQueryPanelSerialization(
  value: unknown,
): value is QueryPanelSerializedState {
  if (!value || typeof value !== "object") return false;
  const state = value as Record<string, unknown>;
  return (
    typeof state.panelId === "string" &&
    /^qp_(?:\d+|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$/i.test(
      state.panelId,
    ) &&
    typeof state.connectionId === "string" &&
    (state.initialQueryText === undefined ||
      typeof state.initialQueryText === "string") &&
    (state.formatOnOpen === undefined ||
      typeof state.formatOnOpen === "boolean") &&
    (state.isBookmarked === undefined ||
      typeof state.isBookmarked === "boolean") &&
    (state.editorLanguage === undefined ||
      state.editorLanguage === "sql" ||
      state.editorLanguage === "javascript" ||
      state.editorLanguage === "plaintext" ||
      state.editorLanguage === "json")
  );
}

function pinnedQueryTitle(connectionName: string, database: string): string {
  return `Query — ${connectionName} / ${JSON.stringify(database)}`;
}

export class QueryPanel {
  private static readonly viewType = "rapidb.queryPanel";
  private static panels = new Map<string, QueryPanel>();

  private readonly panel: vscode.WebviewPanel;
  private readonly connectionManager: ConnectionManager;
  private readonly controller: QueryPanelController;
  readonly initialConnectionId: string;
  private readonly formatOnOpen: boolean | undefined;
  private isBookmarked = false;
  private editorLanguage: QueryEditorLanguage | undefined;
  private lastQueryResult: QueryPanelCachedResult | null = null;
  private activeConnectionId: string;

  private constructor(
    panel: vscode.WebviewPanel,
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    connectionId: string,
    initialQueryText?: string,
    formatOnOpen?: boolean,
    isBookmarked?: boolean,
    editorLanguage?: QueryEditorLanguage,
    private readonly panelId?: string,
    private readonly databaseScope?: QueryDatabaseScope,
    initialTargetBinding?: QueryTargetBinding,
  ) {
    this.panel = panel;
    this.connectionManager = connectionManager;
    this.initialConnectionId = connectionId;
    const targetBinding = initialTargetBinding ?? {
      connectionId,
      sessionKey: currentQueryTargetSessionKey(connectionManager, connectionId),
    };
    this.activeConnectionId = targetBinding.connectionId;
    this.formatOnOpen = formatOnOpen;
    this.isBookmarked = isBookmarked ?? false;
    this.editorLanguage = editorLanguage;
    this.controller = new QueryPanelController(
      connectionManager,
      {
        getActiveConnectionId: () => this.activeConnectionId,
        getInitialConnectionId: () => this.initialConnectionId,
        getLastQueryResult: () => this.lastQueryResult,
        postMessage: (message) => {
          // Transport success is not receipt by the document. The controller
          // records the run outcome independently for status reconciliation.
          try {
            const result = this.panel.webview.postMessage(message);
            void Promise.resolve(result).then(
              (delivered) => {
                if (delivered === false) {
                  logger.warn("QueryPanel postMessage dropped (webview gone)");
                }
              },
              (error: unknown) => {
                logger.warn(
                  `QueryPanel postMessage failed: ${error instanceof Error ? error.message : String(error)}`,
                );
              },
            );
          } catch (error: unknown) {
            logger.warn(
              `QueryPanel postMessage threw: ${error instanceof Error ? error.message : String(error)}`,
            );
          }
        },
        setActiveConnectionId: (nextConnectionId) => {
          this.activeConnectionId = nextConnectionId;
        },
        setLastQueryResult: (result) => {
          this.lastQueryResult = result;
        },
        syncTitle: () => {
          this.syncTitle();
        },
      },
      context,
      databaseScope,
      targetBinding,
      this.panelId,
    );
    this.panel.webview.html = this.buildHtml(
      context,
      targetBinding,
      initialQueryText,
    );
    attachPanelMessageHandler(
      this.panel,
      (message) => this.controller.handleMessage(message),
      (error) => {
        const normalized = logErrorWithContext(
          "QueryPanel unhandled error",
          error,
        );
        vscode.window.showErrorMessage(
          `[RapiDB] Unexpected error: ${normalized.message}`,
        );
      },
    );

    const configWatcher = vscode.workspace.onDidChangeConfiguration((event) => {
      if (!event.affectsConfiguration("rapidb.connections")) {
        return;
      }
      this.controller.handleConnectionsChanged();
    });

    const schemaWatcher = connectionManager.onDidSchemaLoad(
      (loadedConnectionId) => {
        void this.controller.handleSchemaLoaded(loadedConnectionId);
      },
    );
    const connectWatcher = connectionManager.onDidConnect(() => {
      this.controller.handleConnectionsChanged();
    });
    const disconnectWatcher = connectionManager.onDidDisconnect(() => {
      this.controller.handleConnectionsChanged();
    });
    const schemaRefreshWatcher = connectionManager.onDidRefreshSchemas(() => {
      this.controller.handleConnectionsChanged();
    });
    const sessionWatcher = connectionManager.onDidChangeConnectionSession?.(
      () => this.controller.handleConnectionsChanged(),
    );
    const bookmarksWatcher = connectionManager.onDidChangeBookmarks?.(() =>
      this.controller.handleBookmarksChanged(),
    );

    attachPanelDisposables(
      this.panel,
      configWatcher,
      schemaWatcher,
      connectWatcher,
      disconnectWatcher,
      schemaRefreshWatcher,
      ...(sessionWatcher ? [sessionWatcher] : []),
      ...(bookmarksWatcher ? [bookmarksWatcher] : []),
    );
    this.panel.onDidDispose(() => {
      void this.controller.dispose().catch((error: unknown) => {
        logger.warn(
          `QueryPanel controller dispose failed: ${error instanceof Error ? error.message : String(error)}`,
        );
      });
    });
  }

  static disposeAll(): void {
    disposePanelInstances(QueryPanel.panels.values(), (panel) => {
      panel.panel.dispose();
    });
    QueryPanel.panels.clear();
  }

  private static trackPanel(panelId: string, instance: QueryPanel): void {
    QueryPanel.panels.set(panelId, instance);
    instance.panel.onDidDispose(() => {
      if (QueryPanel.panels.get(panelId) === instance) {
        QueryPanel.panels.delete(panelId);
      }
    });
  }

  static registerSerializer(
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
  ): vscode.Disposable {
    if (typeof vscode.window.registerWebviewPanelSerializer !== "function") {
      return { dispose: () => undefined };
    }
    return vscode.window.registerWebviewPanelSerializer(QueryPanel.viewType, {
      async deserializeWebviewPanel(panel, state) {
        if (!isRecord(state) || !isRecord(state.initialState)) {
          panel.dispose();
          return;
        }
        const initialState = state.initialState;
        const restored = {
          panelId: initialState.panelId,
          connectionId: initialState.connectionId,
          initialQueryText: initialState.queryText ?? initialState.initialSql,
          formatOnOpen: initialState.formatOnOpen,
          isBookmarked: initialState.isBookmarked,
          editorLanguage: initialState.editorLanguage,
        };
        const databaseScope = readQueryDatabaseScope(initialState);
        if (!isQueryPanelSerialization(restored) || databaseScope === null) {
          panel.dispose();
          return;
        }
        const persistedDraft = state.queryDraft;
        const draft =
          isRecord(persistedDraft) &&
          persistedDraft.panelId === restored.panelId &&
          typeof persistedDraft.text === "string"
            ? persistedDraft
            : undefined;
        const previousBinding = parseQueryTargetBinding(
          draft ? draft.targetBinding : initialState.targetBinding,
        );
        const activeConnectionId =
          databaseScope !== undefined
            ? restored.connectionId
            : (previousBinding?.connectionId ??
              (typeof draft?.activeConnectionId === "string" &&
              draft.activeConnectionId
                ? draft.activeConnectionId
                : restored.connectionId));
        const initializing =
          connectionManager.initializeConnectionCredentialRevision?.(
            activeConnectionId,
          );
        const credentialsVerified = !initializing || (await initializing);
        const instance = new QueryPanel(
          panel,
          context,
          connectionManager,
          restored.connectionId,
          restored.initialQueryText,
          restored.formatOnOpen,
          restored.isBookmarked,
          restored.editorLanguage,
          restored.panelId,
          databaseScope,
          {
            connectionId: activeConnectionId,
            sessionKey:
              credentialsVerified &&
              previousBinding?.connectionId === activeConnectionId
                ? previousBinding.sessionKey
                : null,
          },
        );
        instance.syncTitle();
        QueryPanel.trackPanel(restored.panelId, instance);
      },
    });
  }

  static createOrShow(
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    connectionId: string,
    initialQueryText?: string,
    forceNew = false,
    formatOnOpen?: boolean,
    isBookmarked = false,
    editorLanguage?: QueryEditorLanguage,
    databaseScope?: QueryDatabaseScope,
    initialTargetBinding?: QueryTargetBinding,
  ): QueryPanel {
    const connection = connectionManager.getConnection(connectionId);
    const databaseTarget = queryDatabaseTarget(databaseScope);
    if (
      databaseScope !== undefined &&
      !readQueryDatabaseScope(queryDatabaseFields(databaseScope))
    ) {
      throw new Error(`Invalid ${databaseTarget?.label} query database.`);
    }
    const title =
      databaseTarget === undefined
        ? `Query [${connection?.name ?? connectionId}]`
        : pinnedQueryTitle(
            connection?.name ?? connectionId,
            databaseTarget.database,
          );

    if (!initialTargetBinding && !initialQueryText && !forceNew) {
      for (const panel of QueryPanel.panels.values()) {
        const panelTarget = queryDatabaseTarget(panel.databaseScope);
        if (
          panel.activeConnectionId === connectionId &&
          panelTarget?.type === databaseTarget?.type &&
          panelTarget?.database === databaseTarget?.database
        ) {
          panel.panel.reveal(vscode.ViewColumn.One);
          return panel;
        }
      }
    }

    const panelId = `qp_${randomUUID()}`;
    const webviewPanel = vscode.window.createWebviewPanel(
      QueryPanel.viewType,
      title,
      vscode.ViewColumn.One,
      createPanelWebviewOptions(QUERY_PANEL_RETENTION_MODE, {
        extensionUri: context.extensionUri,
        ...QUERY_PANEL_RESOURCES,
      }),
    );

    const instance = new QueryPanel(
      webviewPanel,
      context,
      connectionManager,
      connectionId,
      initialQueryText,
      formatOnOpen,
      isBookmarked,
      editorLanguage,
      panelId,
      databaseScope,
      initialTargetBinding,
    );
    QueryPanel.trackPanel(panelId, instance);
    return instance;
  }

  private syncTitle(): void {
    const connection = this.connectionManager.getConnection(
      this.activeConnectionId,
    );
    const databaseTarget = queryDatabaseTarget(this.databaseScope);
    this.panel.title =
      databaseTarget === undefined
        ? `Query — ${connection?.name ?? "Select a connection"}`
        : pinnedQueryTitle(
            connection?.name ?? this.initialConnectionId,
            databaseTarget.database,
          );
  }

  private buildHtml(
    context: vscode.ExtensionContext,
    targetBinding: QueryTargetBinding,
    initialQueryText?: string,
  ): string {
    const connection = this.connectionManager.getConnection(
      this.initialConnectionId,
    );
    const databaseTarget = queryDatabaseTarget(this.databaseScope);
    const connectionType = databaseTarget?.type ?? connection?.type ?? "";
    const resolvedQueryText = initialQueryText;
    const driverEditorPresentation =
      databaseTarget === undefined || connection?.type === databaseTarget.type
        ? this.connectionManager.getQueryEditorPresentation(
            this.initialConnectionId,
          )
        : undefined;
    const initialSql = resolvedQueryText ?? "";
    const editorPresentation = driverEditorPresentation
      ? {
          ...driverEditorPresentation,
          ...(this.formatOnOpen !== undefined
            ? { formatOnOpen: this.formatOnOpen }
            : {}),
          ...(this.editorLanguage !== undefined
            ? { editorLanguage: this.editorLanguage }
            : {}),
        }
      : this.editorLanguage !== undefined || this.formatOnOpen !== undefined
        ? {
            formatOnOpen: this.formatOnOpen,
            editorLanguage: this.editorLanguage,
          }
        : undefined;

    return createWebviewShell({
      context,
      webview: this.panel.webview,
      title: "RapiDB Query",
      initialState: {
        view: "query",
        panelId: this.panelId,
        connectionId: this.initialConnectionId,
        connectionType,
        targetBinding,
        queryRunStatus: true,
        ...queryDatabaseFields(this.databaseScope),
        queryText: initialSql,
        initialSql,
        formatOnOpen: this.formatOnOpen,
        isBookmarked: this.isBookmarked ?? false,
        editorLanguage: this.editorLanguage,
        editorPresentation,
        panelRetentionMode: QUERY_PANEL_RETENTION_MODE,
      },
      ...QUERY_PANEL_RESOURCES,
      extraCspDirectives: ["worker-src blob:"],
      ...APP_WEBVIEW_SHELL_LAYOUT,
      extraStyles: `
        ${MONACO_SCROLLBAR_STYLES}
        ${WEBVIEW_SCROLLBAR_STYLES}
      `,
    });
  }
}
