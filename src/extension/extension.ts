import * as vscode from "vscode";
import {
  type ActivationServices,
  createBadgeUpdater,
  createCommandRegistrar,
  getExplorerSchemaScopeForNode,
  hasActiveState,
  isConnectionRootNode,
  setActiveState,
  takeActiveState,
} from "./activation";
import {
  registerConnectionCommands,
  registerExplorerCommands,
  registerMcpCommands,
  registerSavedEntryCommands,
  registerUtilityCommands,
} from "./commands";
import type { ExplorerSchemaScope } from "./connectionManager";
import { ConnectionManager } from "./connectionManager";
import { allowSQLiteDevelopmentRuntime } from "./dbDrivers/sqliteRuntime";
import {
  maybeShowFeedbackPrompt,
  removeObsoleteReviewStoreSetting,
} from "./feedbackPrompt";
import { McpService } from "./mcp/mcpService";
import { createMcpStatusBarItem } from "./mcp/mcpStatusBar";
import { setMcpWriteConfirmation } from "./mcp/mcpWriteConfirmation";
import { createMcpWriteDialog } from "./mcp/mcpWriteDialog";
import { ErdPanel } from "./panels/erdPanel";
import { QueryPanel } from "./panels/queryPanel";
import { TablePanel } from "./panels/tablePanel";
import { BookmarksProvider } from "./providers/bookmarksProvider";
import {
  ConnectionProvider,
  type RapiDBNode,
} from "./providers/connectionProvider";
import { HistoryProvider } from "./providers/historyProvider";
import { setUnverifiedTriggerVisibilityConfirmation } from "./table/lockedTableMutation";
import { installLoggerSink, logger } from "./utils/logger";
import {
  configureSQLiteInstaller,
  formatSQLiteDownloadSize,
  sqliteRuntimeDownloadSummary,
} from "./utils/sqliteInstaller";

function registerAllCommands(
  services: ActivationServices,
  registrar: ReturnType<typeof createCommandRegistrar>,
): void {
  const {
    context,
    connectionManager,
    connectionProvider,
    mcpService,
    refresh,
  } = services;
  const reg = registrar.register;

  registerConnectionCommands({ context, connectionManager, refresh }, reg);
  registerExplorerCommands({ context, connectionManager, refresh }, reg);
  registerSavedEntryCommands({ context, connectionManager }, reg);
  registerUtilityCommands(
    { connectionManager, connectionProvider, refresh },
    reg,
  );
  registerMcpCommands({ mcpService }, reg);
}

function trackExplorerTreeView(
  treeView: vscode.TreeView<RapiDBNode>,
  services: ActivationServices,
): vscode.Disposable[] {
  const { connectionManager, connectionProvider } = services;

  return [
    treeView.onDidExpandElement(({ element }) => {
      connectionProvider.markExplorerNodeExpanded(element);
      const scope: ExplorerSchemaScope | undefined =
        getExplorerSchemaScopeForNode(element);
      if (!scope) {
        return;
      }

      connectionManager.markSchemaScopeExpanded(element.connectionId, scope);
      connectionManager.ensureSchemaScopeLoading(element.connectionId, scope);
    }),
    treeView.onDidCollapseElement(({ element }) => {
      connectionProvider.markExplorerNodeCollapsed(element);
      const scope = getExplorerSchemaScopeForNode(element);
      if (!scope) {
        return;
      }

      connectionManager.markSchemaScopeCollapsed(element.connectionId, scope);
      if (isConnectionRootNode(element)) {
        connectionProvider.markConnectionRootExpanded(
          element.connectionId,
          false,
        );
      }
    }),
  ];
}

function createSupportTreeView<
  TProvider extends { disposable: vscode.Disposable },
>(
  id: "rapidb-history" | "rapidb-bookmarks",
  provider: TProvider,
): vscode.TreeView<unknown> {
  return vscode.window.createTreeView(id, {
    treeDataProvider: provider as unknown as vscode.TreeDataProvider<unknown>,
    showCollapseAll: false,
  });
}

/** Sends the extension log to Output › RapiDB, where users can find it. */
function createLogOutputChannel(): vscode.Disposable {
  const channel = vscode.window.createOutputChannel("RapiDB", { log: true });
  const restoreSink = installLoggerSink(({ level, context, message }) =>
    channel[level](context === undefined ? message : `${context}: ${message}`),
  );
  return {
    dispose() {
      restoreSink();
      channel.dispose();
    },
  };
}

function activateOnce(context: vscode.ExtensionContext): void {
  if (hasActiveState()) {
    logger.warn("activate() called again — skipping duplicate registration");
    return;
  }

  const logOutputChannel = createLogOutputChannel();
  logger.info("Extension activated");

  void removeObsoleteReviewStoreSetting().catch((e) =>
    logger.warn(`Obsolete feedback setting cleanup failed: ${String(e)}`),
  );
  void maybeShowFeedbackPrompt(context).catch((e) =>
    logger.warn(`Feedback prompt failed: ${String(e)}`),
  );

  if (
    context.extensionMode === vscode.ExtensionMode.Development ||
    context.extensionMode === vscode.ExtensionMode.Test
  ) {
    allowSQLiteDevelopmentRuntime(true);
  }
  if (typeof context.globalStorageUri?.fsPath === "string") {
    configureSQLiteInstaller({
      storageRoot: context.globalStorageUri.fsPath,
      log: (message) => logger.info(message),
      isTrusted: () => vscode.workspace.isTrusted,
      withInstallProgress: (task) =>
        Promise.resolve(
          vscode.window.withProgress(
            {
              location: vscode.ProgressLocation.Notification,
              title: "RapiDB: Downloading the SQLite runtime",
              cancellable: true,
            },
            async (progress, token) => {
              const controller = new AbortController();
              const subscription = token.onCancellationRequested(() =>
                controller.abort(),
              );
              let reportedPercent = 0;
              try {
                return await task({
                  signal: controller.signal,
                  report: (received, total) => {
                    const percent = Math.min(
                      100,
                      Math.floor((received / total) * 100),
                    );
                    if (percent <= reportedPercent) return;
                    progress.report({
                      increment: percent - reportedPercent,
                      message: `${formatSQLiteDownloadSize(received)} of ${formatSQLiteDownloadSize(total)} (${percent}%)`,
                    });
                    reportedPercent = percent;
                  },
                });
              } finally {
                subscription.dispose();
              }
            },
          ),
        ),
      allowInstall: async () => {
        const install = "Install SQLite runtime";
        const choice = await vscode.window.showWarningMessage(
          "RapiDB needs to download and install the native better-sqlite3 runtime before opening SQLite databases.",
          {
            modal: true,
            detail: `Downloads ${sqliteRuntimeDownloadSummary()} once, verifies it against hashes pinned in RapiDB and stores it in the extension's global storage.`,
          },
          install,
        );
        return choice === install;
      },
    });
  }

  setUnverifiedTriggerVisibilityConfirmation(async (tables) => {
    const apply = "Apply Without Trigger Check";
    const choice = await vscode.window.showWarningMessage(
      `RapiDB cannot prove that all triggers on ${tables.join(", ")} are visible to this database account.`,
      {
        modal: true,
        detail:
          "Without the TRIGGER privilege (directly or through an active role), triggers can be hidden from information_schema. A hidden trigger may have non-transactional side effects that a rollback does not undo, so RapiDB cannot guarantee that a failed or cancelled write is fully rolled back. Visible triggers still block the write. Nothing has been written yet. Apply this change once anyway?",
      },
      apply,
    );
    return choice === apply;
  });

  const connectionManager = new ConnectionManager(context);
  const connectionProvider = new ConnectionProvider(
    connectionManager,
    context.globalStorageUri?.fsPath,
  );
  const explorerView = vscode.window.createTreeView("rapidb-explorer", {
    treeDataProvider: connectionProvider,
    dragAndDropController: connectionProvider,
    showCollapseAll: true,
  });

  const disposables: vscode.Disposable[] = [
    QueryPanel.registerSerializer(context, connectionManager),
    TablePanel.registerSerializer(context, connectionManager),
    ErdPanel.registerSerializer(context, connectionManager),
    ...trackExplorerTreeView(explorerView, {
      context,
      connectionManager,
      connectionProvider,
      refresh: (id) => connectionProvider.refresh(id),
    }),
  ];

  const updateExplorerBadge = createBadgeUpdater(
    explorerView,
    connectionManager,
  );
  updateExplorerBadge();

  disposables.push(
    explorerView,
    connectionProvider.disposable,
    connectionManager.onDidConnect(updateExplorerBadge),
    connectionManager.onDidDisconnect(updateExplorerBadge),
  );

  const historyProvider = new HistoryProvider(connectionManager);
  const historyView = createSupportTreeView("rapidb-history", historyProvider);
  disposables.push(historyView, historyProvider.disposable);

  const bookmarksProvider = new BookmarksProvider(connectionManager);
  const bookmarksView = createSupportTreeView(
    "rapidb-bookmarks",
    bookmarksProvider,
  );
  disposables.push(bookmarksView, bookmarksProvider.disposable);

  let mcpService: McpService | undefined;
  try {
    mcpService = new McpService(context, connectionManager);
    const mcpWriteDialog = createMcpWriteDialog(context);
    disposables.push(mcpWriteDialog, {
      dispose: () => setMcpWriteConfirmation(undefined),
    });
    setMcpWriteConfirmation(mcpWriteDialog.confirm, mcpWriteDialog.notRun);
    disposables.push(createMcpStatusBarItem(mcpService, connectionManager));
  } catch (error) {
    logger.error("RapiDB MCP server could not be set up", error);
  }

  const services: ActivationServices = {
    context,
    connectionManager,
    connectionProvider,
    mcpService,
    refresh: (id) => connectionProvider.refresh(id),
  };

  const registrar = createCommandRegistrar(context);
  registerAllCommands(services, registrar);

  if (registrar.failures.length > 0) {
    logger.warn(
      `Skipped ${registrar.failures.length} command(s): ${registrar.failures.join(", ")}`,
    );
  }

  for (const d of disposables) {
    context.subscriptions.push(d);
  }

  setActiveState({
    services,
    disposables,
    connectionManager,
    mcpService,
    logOutput: logOutputChannel,
  });
}

export function activate(context: vscode.ExtensionContext): void {
  activateOnce(context);
}

export async function deactivate(): Promise<void> {
  const state = takeActiveState();

  QueryPanel.disposeAll();
  TablePanel.disposeAll();
  ErdPanel.disposeAll();

  if (state) {
    for (const d of state.disposables) {
      d.dispose();
    }
  }

  if (state?.mcpService) {
    try {
      await state.mcpService.stop();
    } catch (e) {
      logger.error("Failed to stop the MCP server", e);
    }
  }

  if (state?.connectionManager) {
    try {
      await state.connectionManager.dispose();
    } catch (e) {
      logger.error("Failed to dispose connection manager", e);
    }
  }

  logger.info("Extension deactivated");
  state?.logOutput?.dispose();
}
