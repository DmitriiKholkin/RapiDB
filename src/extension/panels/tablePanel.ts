import { randomUUID } from "node:crypto";
import * as vscode from "vscode";
import { getDbObjectKindDisplayLabel } from "../../shared/dbObjectKinds";
import { observedNoSqlDeleteBackend } from "../../shared/noSqlDeleteObservation";
import type { SqlDeleteObservation } from "../../shared/sqlDeleteObservation";
import { isSQLitePrimaryKeyValue } from "../../shared/sqliteRowIdentity";
import { coerceFilterExpressions } from "../../shared/tableTypes";
import {
  type ApplyResultPayload,
  type DeleteResultPayload,
  parseTablePanelMessage,
  type TableConnectionNotice,
  type TableInitPayload,
  type TableMutationPreviewPayload,
} from "../../shared/webviewContracts";
import type { ConnectionManager } from "../connectionManager";
import { connectionSessionKey } from "../connectionManagerStore";
import {
  buildDeleteResult,
  unattemptedDeleteResult,
} from "../dbDrivers/deleteOutcomes";
import { MutationConflictError } from "../dbDrivers/mutationExecutionState";
import { sameTableColumns } from "../dbDrivers/mysqlColumnFingerprint";
import {
  redisKeyspaceDisplayName,
  redisKeyspaceFileName,
} from "../dbDrivers/redisKeyspace";
import {
  isRequestRefusal,
  isRetryableRequestRefusal,
} from "../dbDrivers/requestRefusal";
import { isSqlDeleteBackend } from "../dbDrivers/sqlDeleteSnapshot";
import {
  SQLITE_ATTACHMENT_CHANGED,
  type SQLiteAttachmentTarget,
  sqliteAttachmentSchema,
} from "../dbDrivers/sqliteAttachmentTarget";
import type {
  ColumnTypeMeta,
  DriverTableExportChunk,
  DriverTableExportFormat,
  FilterExpression,
  NoSqlDeleteObservation,
} from "../dbDrivers/types";
import { exportEndedError } from "../table/exportSession";
import {
  applyRowTypeHints,
  buildPrevalidationFailedResult,
  PersistedEditValidationError,
  validatePersistedEditRecord,
} from "../table/persistedEditValidation";
import type { SortConfig, TablePage } from "../table/tableDataContracts";
import {
  getAtomicApplyRefusal,
  prepareApplyChangesPlan,
} from "../table/tableMutationExecution";
import { TableMutationService } from "../table/tableMutationService";
import { TableReadService } from "../table/tableReadService";
import { readClipboardTextSafe, writeClipboardText } from "../utils/clipboard";
import { redactDiagnosticText } from "../utils/diagnosticRedaction";
import { normalizeUnknownError } from "../utils/errorHandling";
import {
  type ChunkedExportData,
  exportTableDataAsCsv,
  exportTableDataAsJson,
} from "../utils/exportService";
import { logger } from "../utils/logger";
import {
  attachConnectionScopedPanelLifecycle,
  attachPanelMessageHandler,
  disposePanelInstances,
} from "./panelLifecycle";
import { createPanelWebviewOptions } from "./panelRetentionPolicy";
import { TableMutationPreviewController } from "./tableMutationPreviewController";
import {
  APP_WEBVIEW_SHELL_LAYOUT,
  createWebviewShell,
  WEBVIEW_SCROLLBAR_STYLES,
} from "./webviewShell";

const EXPORT_CHUNK_SIZE = 500;
const TABLE_PANEL_RETENTION_MODE = "retain" as const;
const MUTATION_SESSION_CONFLICT =
  "Connection session changed or is not connected. The previous mutation preview cannot be applied; create a new preview before retrying.";
const MUTATION_SCHEMA_CONFLICT =
  "Schema metadata changed. The previous mutation preview cannot be applied; pending work is retained. Review the schema conflict before retrying.";

function withRetryAdvice(error: string, advice: string): string {
  return `${error}${/[.!?]$/.test(error) ? "" : "."} ${advice} when the database is available, or refresh the connection in the RapiDB Explorer.`;
}

function assertSQLitePanelIdentities(keys: Record<string, unknown>[]): void {
  if (keys.some((row) => !Object.values(row).every(isSQLitePrimaryKeyValue))) {
    throw new Error(
      "SQLite row identity is missing or invalid. Refresh the table and retry.",
    );
  }
}

function redactMutationDiagnostics(
  payload: ApplyResultPayload | DeleteResultPayload,
  secretContext: unknown,
) {
  let changed = false;
  const redact = (text: string): string => {
    const safe = redactDiagnosticText(text, secretContext);
    changed ||= safe !== text;
    return safe;
  };
  const redactOutcome = <T extends { message?: string }>(outcome: T): T => {
    if (outcome.message === undefined) return outcome;
    const message = redact(outcome.message);
    return message === outcome.message ? outcome : { ...outcome, message };
  };
  const safe = {
    ...payload,
    ...(payload.error !== undefined && {
      error: redact(payload.error),
    }),
    ...("warning" in payload &&
      payload.warning !== undefined && {
        warning: redact(payload.warning),
      }),
    ...(payload.rowOutcomes && {
      rowOutcomes: payload.rowOutcomes.map(redactOutcome),
    }),
    ...("insertRowOutcomes" in payload &&
      payload.insertRowOutcomes && {
        insertRowOutcomes: payload.insertRowOutcomes.map(redactOutcome),
      }),
  };
  return changed ? safe : payload;
}

type NotExecutedOutcome = { changesPossible: false; outcomeUnknown: false };

type NotExecutedMutationResult =
  | {
      type: "applyResult" | "insertResult";
      payload: ApplyResultPayload & NotExecutedOutcome;
    }
  | {
      type: "deleteResult";
      payload: DeleteResultPayload & NotExecutedOutcome;
    };

function notExecutedMutationResult(
  operationId: string,
  kind: TableMutationPreviewPayload["kind"],
  error: string,
): NotExecutedMutationResult {
  const payload = {
    operationId,
    success: false,
    error,
    changesPossible: false,
    outcomeUnknown: false,
  } as const;
  return kind === "deleteRows"
    ? {
        type: "deleteResult",
        payload: { ...payload, affectedRows: 0, rowOutcomes: [] },
      }
    : {
        type: kind === "applyChanges" ? "applyResult" : "insertResult",
        payload,
      };
}

type TablePanelObjectKind = "table" | "view" | "materializedView";

interface TablePanelTarget {
  connectionId: string;
  database: string;
  schema: string;
  table: string;
  isView: boolean;
  objectKind?: TablePanelObjectKind;
}

interface TablePanelSerializedState extends Omit<TablePanelTarget, "isView"> {
  isView?: boolean;
  connectionSessionKey?: string;
}

function isTablePanelSerialization(
  value: unknown,
): value is TablePanelSerializedState {
  if (!value || typeof value !== "object") return false;
  const state = value as Record<string, unknown>;
  return (
    typeof state.connectionId === "string" &&
    typeof state.database === "string" &&
    typeof state.schema === "string" &&
    typeof state.table === "string" &&
    (state.isView === undefined || typeof state.isView === "boolean") &&
    (state.objectKind === undefined ||
      state.objectKind === "table" ||
      state.objectKind === "view" ||
      state.objectKind === "materializedView") &&
    (state.connectionSessionKey === undefined ||
      typeof state.connectionSessionKey === "string")
  );
}

function currentConnectionSessionKey(
  connectionManager: ConnectionManager,
  connectionId: string,
): string | null | undefined {
  try {
    if (
      connectionManager.getConnection(connectionId)?.type === "dynamodb" &&
      connectionManager.getQueryTargetSessionKey
    ) {
      return connectionManager.getQueryTargetSessionKey(connectionId);
    }
    return connectionSessionKey(
      connectionManager.getConnection(connectionId),
      connectionManager.getConnectionSessionNonce(connectionId),
    );
  } catch {
    return null;
  }
}

function titleObjectKindLabel(
  connectionType: string | undefined,
  objectKind: TablePanelObjectKind,
): string {
  return getDbObjectKindDisplayLabel(connectionType, objectKind);
}

function shouldShowSchemaPrefix(connectionType: string | undefined): boolean {
  return connectionType !== "mongodb" && connectionType !== "dynamodb";
}

function tableDisplayName(
  connectionType: string | undefined,
  table: string,
): string {
  return connectionType === "redis" ? redisKeyspaceDisplayName(table) : table;
}

function tableFileName(
  connectionType: string | undefined,
  table: string,
): string {
  return connectionType === "redis" ? redisKeyspaceFileName(table) : table;
}

type ExportPayload = {
  sort?: SortConfig | null;
  filters?: unknown[];
  limitToPage?: { page: number; pageSize: number };
  columnOrder?: string[];
  hiddenColumns?: string[];
};

interface TableSchemaSnapshot {
  readonly generation: number;
  readonly connectionGeneration: number;
  readonly columns: ColumnTypeMeta[];
  readonly signature: string;
}

function pickTruthy<T extends object, K extends keyof T & string>(
  source: T,
  keys: readonly K[],
): Partial<Pick<T, K>> {
  return Object.fromEntries(
    keys.flatMap((key) => (source[key] ? [[key, source[key]]] : [])),
  ) as Partial<Pick<T, K>>;
}

/** V8 cannot build the text of a message above about 500 MB. */
function isMessageTooLarge(error: unknown): boolean {
  return (
    error instanceof RangeError || /invalid string length/i.test(String(error))
  );
}

/** A result whose outcome must arrive even if its texts are far too long. */
function shortenTexts(value: unknown): unknown {
  if (typeof value === "string")
    return value.length > 2000 ? `${value.slice(0, 2000)}…` : value;
  if (Array.isArray(value)) return value.map(shortenTexts);
  if (value === null || typeof value !== "object") return value;
  return Object.fromEntries(
    Object.entries(value).map(([key, item]) => [key, shortenTexts(item)]),
  );
}

function droppedDraftWarning(subject: string, reason: string): string {
  return `[RapiDB] ${subject} was reopened without its unsaved changes because ${reason}. The changes were discarded so they cannot be applied to a different database.`;
}

/** The pages of one view: they share a total or an Elasticsearch snapshot. */
interface BrowsingSnapshot {
  /** Undefined once retired: running reads finish, a new one starts over. */
  key: string | undefined;
  controller: AbortController;
  /** Page loads that still use it. */
  reads: number;
  served?: boolean;
  failed?: boolean;
  count?: { requestKey: string; total: number; columns: ColumnTypeMeta[] };
}

export class TablePanel {
  private static readonly viewType = "rapidb.tablePanel";

  private static panels = new Map<string, TablePanel>();
  private static readonly instances = new Set<TablePanel>();

  private readonly panel: vscode.WebviewPanel;
  private readonly key: string;
  private readonly context: vscode.ExtensionContext;
  private readonly reads: TableReadService;
  private readonly mutations: TableMutationService;
  private readonly connectionManager: ConnectionManager;
  private readonly connectionId: string;
  private readonly database: string;
  private readonly schema: string;
  private readonly table: string;
  private readonly isView: boolean;
  private readonly objectKind: TablePanelObjectKind | undefined;
  private readonly target: TablePanelTarget;
  private sessionKey: string | null | undefined;
  private readonly initiallyBoundDynamoTarget: boolean;
  private sessionGeneration: number;
  private readonly previewController: TableMutationPreviewController;
  private disposed = false;
  private hasUnsavedChanges: boolean;
  private webviewHasDeleteRecovery = false;
  private readonly deleteOperations = new Map<
    string,
    "executing" | "replying" | "recovery" | "confirmed"
  >();
  private messageEpoch = 0;
  private webviewReady = false;
  private initialized = false;
  private initializationPromise: Promise<void> | undefined;
  private initializationAttempt:
    | { waitingForConnect: boolean; userReconnect: boolean }
    | undefined;
  private connectionGeneration = 0;
  private metadataInvalidated = false;
  private pageReadAbortController = new AbortController();
  private browsingSnapshot?: BrowsingSnapshot;
  private readonly inFlightPageRequests = new Map<string, Promise<TablePage>>();
  private readonly noSqlDeletePages: Array<
    Map<string, NoSqlDeleteObservation>
  > = [];
  private readonly noSqlExportColumns = new Map<string, ColumnTypeMeta>();
  private sqliteAttachmentTarget?: SQLiteAttachmentTarget;
  private heldTarget: "changed" | "removed" | undefined;
  private connectingNoticeShown = false;
  private postedConnectionNotice: string | undefined;
  private knownConnectionName: string | undefined;

  private schemaSnapshot: TableSchemaSnapshot = {
    generation: 0,
    connectionGeneration: 0,
    columns: [],
    signature: "[]",
  };
  private schemaRefreshGeneration = 0;
  private schemaRefreshPromise: Promise<void> = Promise.resolve();
  private schemaRefreshError: string | null = null;
  /** The last metadata refresh itself failed, so a retry may succeed. */
  private schemaRefreshFailed = false;
  private readonly previewSchemas = new Map<
    string,
    {
      snapshot: TableSchemaSnapshot;
      operationId: string;
      kind: TableMutationPreviewPayload["kind"];
    }
  >();
  private readonly previewOperations = new Map<
    string,
    { kind: TableMutationPreviewPayload["kind"]; executed: boolean }
  >();
  private readonly confirmingPreviewOperationIds = new Set<string>();

  private constructor(
    panel: vscode.WebviewPanel,
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    target: TablePanelTarget,
    restoredDraft = false,
  ) {
    const { connectionId, database, schema, table } = target;
    this.panel = panel;
    this.key = TablePanel.panelKey(connectionId, database, schema, table);
    this.context = context;
    this.reads = new TableReadService(connectionManager);
    this.mutations = new TableMutationService(connectionManager, this.reads);
    this.connectionManager = connectionManager;
    this.connectionId = connectionId;
    this.database = database;
    this.schema = schema;
    this.table = table;
    this.isView = target.isView;
    this.objectKind = target.objectKind;
    this.target = target;
    this.connectionName();
    this.hasUnsavedChanges = restoredDraft;
    this.sessionKey = currentConnectionSessionKey(
      connectionManager,
      connectionId,
    );
    this.initiallyBoundDynamoTarget =
      typeof this.sessionKey === "string" &&
      connectionManager.getConnection(connectionId)?.type === "dynamodb";
    this.sessionGeneration = this.currentSessionGeneration();
    this.previewController = new TableMutationPreviewController({
      connectionId,
      // Redis keyspaces of different databases share names; name the DB.
      tableName:
        this.connectionType() === "redis" && schema
          ? `${schema}.${this.getDisplayTableName()}`
          : this.getDisplayTableName(),
      connectionManager,
      mutations: this.mutations,
      notifyWarning: (message) => {
        void vscode.window.showWarningMessage(
          `[RapiDB] ${redactDiagnosticText(message, this.diagnosticContext())}`,
        );
      },
    });

    this.panel.webview.html = this.buildHtml(context);

    const connectSubscription = connectionManager.onDidConnect(() => {
      void this.retryInitializationAfterConnect();
    });
    const metadataInvalidationSubscription =
      connectionManager.onDidInvalidateConnectionMetadata((id) => {
        if (this.disposed || id !== connectionId) return;
        this.invalidateConnection();
        if (this.holdIfTargetChanged()) return;
        void this.postConnectionNotice();
      });
    // Only a finished disconnect tells whether it ended a SQLite session.
    const disconnectSubscription = connectionManager.onDidDisconnect((id) => {
      if (
        id === connectionId &&
        this.metadataInvalidated &&
        this.isSessionLost()
      )
        void this.postConnectionNotice(undefined, { onlyIfChanged: true });
    });
    const schemaRefreshSubscription = connectionManager.onDidRefreshSchemas(
      (refreshedConnectionId) => {
        if (this.disposed) return;
        if (refreshedConnectionId && refreshedConnectionId !== connectionId) {
          return;
        }
        this.refreshMetadata();
      },
    );
    const sessionSubscription = connectionManager.onDidChangeConnectionSession(
      (changedConnectionId) => {
        if (changedConnectionId === connectionId) this.holdIfTargetChanged();
      },
    );
    const connectionsSubscription = connectionManager.onDidChangeConnections(
      () => {
        if (
          this.disposed ||
          !this.connectingNoticeShown ||
          this.initializationAttempt?.waitingForConnect ||
          connectionManager.isConnecting(connectionId)
        )
          return;
        void this.postConnectionNotice();
      },
    );
    this.panel.onDidDispose(() => {
      if (this.disposed) return;
      this.disposed = true;
      connectionsSubscription.dispose();
      this.messageEpoch++;
      this.pageReadAbortController.abort();
      this.noSqlDeletePages.length = 0;
      this.resetBrowsingSnapshot();
      connectSubscription.dispose();
      metadataInvalidationSubscription.dispose();
      disconnectSubscription.dispose();
      schemaRefreshSubscription.dispose();
      sessionSubscription.dispose();
      this.previewController.clear();
      this.previewSchemas.clear();
      this.deleteOperations.clear();
      TablePanel.instances.delete(this);
      if (TablePanel.panels.get(this.key) === this) {
        TablePanel.panels.delete(this.key);
        for (const instance of TablePanel.instances) {
          if (!instance.disposed && instance.key === this.key) {
            TablePanel.panels.set(this.key, instance);
            break;
          }
        }
      }

      this.reads.clearForConnection(connectionId);
    });

    attachPanelMessageHandler(
      this.panel,
      (message) => this.handleMessage(message),
      (error) => {
        const normalized = logger.error(
          "TablePanel unhandled error",
          error,
          this.diagnosticContext(),
        );
        vscode.window.showErrorMessage(
          `[RapiDB] Unexpected error: ${normalized.message}`,
        );
      },
    );
  }

  private invalidateIfDriverGone(): boolean {
    if (this.disposed || !this.isDisconnected()) return false;
    this.invalidateConnection();
    void this.postConnectionNotice();
    return true;
  }

  private invalidateConnection(): void {
    ++this.connectionGeneration;
    this.noSqlExportColumns.clear();
    this.previewController.clear();
    this.pageReadAbortController.abort();
    this.noSqlDeletePages.length = 0;
    this.resetBrowsingSnapshot();
    this.pageReadAbortController = new AbortController();
    this.inFlightPageRequests.clear();
    if (!this.initializationAttempt?.waitingForConnect) {
      this.initializationAttempt = undefined;
      this.initializationPromise = undefined;
    }
    this.metadataInvalidated = true;
    this.reads.clearForConnection(this.connectionId);
    ++this.schemaRefreshGeneration;
    this.schemaRefreshPromise = Promise.resolve();
    this.schemaRefreshFailed = false;
  }

  private diagnosticContext(): unknown {
    return this.connectionManager.getConnectionDiagnosticContext(
      this.connectionId,
    );
  }

  private static panelKey(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
  ): string {
    return JSON.stringify([connectionId, database, schema, table]);
  }

  static registerSerializer(
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
  ): vscode.Disposable {
    if (typeof vscode.window.registerWebviewPanelSerializer !== "function") {
      return { dispose: () => undefined };
    }
    return vscode.window.registerWebviewPanelSerializer(TablePanel.viewType, {
      async deserializeWebviewPanel(panel, state) {
        const saved =
          state !== null && typeof state === "object"
            ? (state as { initialState?: unknown }).initialState
            : undefined;
        if (!isTablePanelSerialization(saved)) {
          panel.dispose();
          return;
        }
        const target = { ...saved, isView: saved.isView ?? false };
        const initializing =
          connectionManager.initializeConnectionCredentialRevision(
            saved.connectionId,
          );
        const credentialsVerified = !initializing || (await initializing);
        const currentSessionKey = currentConnectionSessionKey(
          connectionManager,
          saved.connectionId,
        );
        const hasDraft =
          (state as { tableDraft?: unknown }).tableDraft !== undefined;
        const restoredAttachmentDraft =
          hasDraft &&
          connectionManager.getConnection(saved.connectionId)?.type ===
            "sqlite" &&
          sqliteAttachmentSchema(saved.database, saved.schema) !== undefined;
        const restoredDynamoTargetMismatch =
          connectionManager.getConnection(saved.connectionId)?.type ===
            "dynamodb" &&
          (!credentialsVerified ||
            !saved.connectionSessionKey ||
            saved.connectionSessionKey !== currentSessionKey);
        if (
          currentSessionKey !== undefined &&
          (restoredAttachmentDraft ||
            restoredDynamoTargetMismatch ||
            (hasDraft &&
              (!credentialsVerified ||
                (saved.connectionSessionKey === undefined
                  ? connectionManager.getConnectionSessionNonce(
                      saved.connectionId,
                    ) !== undefined
                  : saved.connectionSessionKey !== currentSessionKey))))
        ) {
          TablePanel.reopen(
            panel,
            context,
            connectionManager,
            target,
            hasDraft
              ? droppedDraftWarning(
                  restoredAttachmentDraft
                    ? `A restored SQLite table panel for "${saved.table}"`
                    : `A restored table panel for "${saved.table}"`,
                  restoredAttachmentDraft
                    ? "attachment identity cannot be verified across restarts"
                    : !credentialsVerified
                      ? "the saved credentials of its connection could not be verified"
                      : "its connection settings changed since they were made",
                )
              : undefined,
          );
          return;
        }
        panel.title = TablePanel.buildPanelTitle(connectionManager, target);
        TablePanel.trackPanel(
          panel,
          context,
          connectionManager,
          target,
          hasDraft,
        );
      },
    });
  }

  private static buildPanelTitle(
    connectionManager: ConnectionManager,
    { connectionId, schema, table, isView, objectKind }: TablePanelTarget,
  ): string {
    const connection = connectionManager.getConnection(connectionId);
    const connName = connection?.name ?? connectionId;
    const connectionType = connection?.type;
    const effectiveObjectKind = objectKind ?? (isView ? "view" : "table");
    const objType = titleObjectKindLabel(connectionType, effectiveObjectKind);
    const displayTable = tableDisplayName(connectionType, table);
    const schemaPrefix =
      schema && shouldShowSchemaPrefix(connectionType) ? `${schema}.` : "";
    return `${schemaPrefix}${displayTable} (${objType}) [${connName}]`;
  }

  private static trackPanel(
    panel: vscode.WebviewPanel,
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    target: TablePanelTarget,
    restoredDraft = false,
  ): TablePanel {
    const instance = new TablePanel(
      panel,
      context,
      connectionManager,
      target,
      restoredDraft,
    );
    TablePanel.instances.add(instance);
    if (!TablePanel.panels.has(instance.key)) {
      TablePanel.panels.set(instance.key, instance);
    }
    attachConnectionScopedPanelLifecycle(
      panel,
      connectionManager,
      target.connectionId,
      () => {
        instance.connectionName();
        if (instance.holdIfTargetChanged()) return;
        panel.title = TablePanel.buildPanelTitle(connectionManager, target);
      },
      { closeOnDisconnect: false },
    );
    return instance;
  }

  private hasDeleteRecovery(): boolean {
    return this.webviewHasDeleteRecovery || this.deleteOperations.size > 0;
  }

  /** A confirmed delete only waits for its rows to be read again. */
  private hasUnsettledDelete(): boolean {
    const operations = [...this.deleteOperations.values()];
    return operations.length === 0
      ? this.webviewHasDeleteRecovery
      : operations.some((state) => state !== "confirmed");
  }

  private currentSessionGeneration(): number {
    return this.connectionManager.getConnectionSessionGeneration(
      this.connectionId,
    );
  }

  private targetChanged(): boolean {
    const key = currentConnectionSessionKey(
      this.connectionManager,
      this.connectionId,
    );
    return !(
      typeof key === "string" &&
      key === this.sessionKey &&
      this.currentSessionGeneration() === this.sessionGeneration
    );
  }

  private connectionName(): string {
    try {
      const name = this.connectionManager.getConnection(
        this.connectionId,
      )?.name;
      if (name) this.knownConnectionName = name;
    } catch {}
    return this.knownConnectionName ?? this.connectionId;
  }

  private connectionType() {
    return this.connectionManager.getConnection(this.connectionId)?.type;
  }

  private isDisconnected(): boolean {
    return (
      !this.connectionManager.isConnected(this.connectionId) &&
      !this.connectionManager.isConnecting(this.connectionId)
    );
  }

  private connectionNotice(failure?: string): TableConnectionNotice {
    const name = this.connectionName();
    const deleteRecovery = this.hasDeleteRecovery();
    const originalTargetDelete = deleteRecovery
      ? " A previous delete may have affected the original target; verify it there."
      : "";
    if (this.heldTarget === "removed") {
      return {
        message: `Connection "${name}" was removed. This tab shows the last data read from it.${originalTargetDelete}`,
      };
    }
    if (this.heldTarget === "changed") {
      return {
        message:
          this.hasUnsavedChanges || deleteRecovery
            ? `The settings of connection "${name}" changed. This tab still shows data read with the previous settings, and its unsaved changes cannot be applied with the new ones. Reload opens the table with the current settings and discards the unsaved changes.${originalTargetDelete}`
            : `The settings of connection "${name}" changed. This tab still shows data read with the previous settings. Reload opens the table with the current settings.`,
        action: "reload",
      };
    }
    if (this.connectionManager.isConnected(this.connectionId)) {
      return {
        message: `Connection "${name}" is connected again. Refresh to load the current data.`,
        action: "refresh",
      };
    }
    if (this.connectionManager.isConnecting(this.connectionId)) {
      return { message: `Connecting to "${name}"…` };
    }
    const reconnectCaveats = `${
      this.isSessionLost() ? this.lostSessionNotice() : ""
    }${
      this.sqliteAttachmentTarget
        ? " Reconnecting cannot restore this SQLite attachment."
        : ""
    }${
      this.hasUnsettledDelete()
        ? " A delete is in progress or awaiting verification; check the data after reconnecting."
        : ""
    }`;
    return {
      message: `${failure ?? this.disconnectedReason(name)}${reconnectCaveats}`,
      action: "reconnect",
    };
  }

  private isSessionLost(): boolean {
    return (
      this.isDisconnected() &&
      this.connectionManager.getAutomaticReconnectBlockReason(
        this.connectionId,
      ) !== undefined
    );
  }

  private lostSessionNotice(): string {
    const { filePath } =
      this.connectionManager.getConnection(this.connectionId) ?? {};
    return filePath === ":memory:"
      ? " Its in-memory database is lost. Press Reconnect or Refresh to start with a new, empty database."
      : " Its session is lost, with attached databases, temporary tables and uncommitted changes. Press Reconnect or Refresh to start a new session.";
  }

  private disconnectedReason(name = this.connectionName()): string {
    const loss = this.connectionManager.getConnectionLoss(this.connectionId);
    if (!loss) return `Connection "${name}" is disconnected.`;
    return `${loss.summary}${
      loss.detail
        ? ` Details: ${redactDiagnosticText(loss.detail, this.diagnosticContext())}`
        : ""
    }`;
  }

  private async postConnectionNotice(
    failure?: string,
    { onlyIfChanged = false }: { onlyIfChanged?: boolean } = {},
  ): Promise<void> {
    if (this.disposed) return;
    const notice = this.connectionNotice(failure);
    this.connectingNoticeShown =
      this.heldTarget === undefined &&
      !this.connectionManager.isConnected(this.connectionId) &&
      this.connectionManager.isConnecting(this.connectionId);
    this.schemaRefreshError = notice.message;
    this.schemaRefreshFailed = false;
    let message: { type: string; payload: unknown } | undefined;
    if (this.initialized) {
      message = { type: "tableConnectionInvalidated", payload: notice };
    } else if (
      this.webviewReady &&
      this.heldTarget === undefined &&
      this.isDisconnected()
    ) {
      message = {
        type: "tableError",
        payload: { error: failure ?? this.disconnectedReason() },
      };
    } else if (this.heldTarget === "removed") {
      message = {
        type: "tableError",
        payload: {
          error: `The connection this table belongs to no longer exists.${
            this.hasUnsavedChanges
              ? " Its unsaved changes cannot be applied."
              : ""
          }`,
          retryable: false,
        },
      };
    }
    if (!message) return;
    const posted = JSON.stringify(message);
    if (onlyIfChanged && posted === this.postedConnectionNotice) return;
    this.postedConnectionNotice = posted;
    await this.postMessage(message.type, message.payload);
  }

  private replaceWithFreshPanel(warning?: string): void {
    TablePanel.reopen(
      this.panel,
      this.context,
      this.connectionManager,
      this.target,
      warning,
    );
  }

  private static reopen(
    panel: vscode.WebviewPanel,
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    target: TablePanelTarget,
    warning?: string,
  ): void {
    const viewColumn = panel.viewColumn;
    panel.dispose();
    TablePanel.createOrShow(
      context,
      connectionManager,
      target.connectionId,
      target.database,
      target.schema,
      target.table,
      target.isView,
      target.objectKind,
      viewColumn,
    );
    if (warning) void vscode.window.showWarningMessage(warning);
  }

  private holdIfTargetChanged(): boolean {
    if (this.disposed) return true;
    const changed = this.targetChanged();
    if (!changed && this.heldTarget === undefined) return false;
    const key = currentConnectionSessionKey(
      this.connectionManager,
      this.connectionId,
    );
    const hasRetainedWork = this.hasUnsavedChanges || this.hasDeleteRecovery();
    if (!this.initialized && key !== undefined) {
      if (!hasRetainedWork && !this.initiallyBoundDynamoTarget) {
        const wasRemoved = this.heldTarget === "removed";
        this.sessionKey = key;
        this.sessionGeneration = this.currentSessionGeneration();
        this.heldTarget = undefined;
        if (wasRemoved && this.webviewReady) {
          queueMicrotask(() => void this._handleReady());
        }
        return false;
      }
      this.replaceWithFreshPanel(
        hasRetainedWork
          ? droppedDraftWarning(
              `"${this.panel.title}"`,
              "its connection settings changed",
            )
          : undefined,
      );
      return true;
    }
    const held = key === undefined ? "removed" : "changed";
    if (held !== this.heldTarget) {
      this.heldTarget = held;
      this.invalidateConnection();
      void this.postConnectionNotice();
    }
    return true;
  }

  private async postMessage(
    type: string,
    payload: unknown,
    onDeliveryError?: () => void,
  ): Promise<boolean> {
    const epoch = this.messageEpoch;
    if (this.disposed) return false;

    let delivered = false;
    let deliveryError: unknown;
    try {
      delivered = await this.panel.webview.postMessage({ type, payload });
    } catch (error: unknown) {
      deliveryError = error;
    }

    if (delivered || !this.isCurrentMessageEpoch(epoch)) return delivered;

    if (deliveryError !== undefined) {
      logger.error(
        "TablePanel webview message delivery failed",
        deliveryError,
        this.diagnosticContext(),
      );
      onDeliveryError?.();
    }
    const fallback =
      this.createUndeliveredReadFallback(type, payload, deliveryError) ??
      this.createUndeliveredMutationFallback(type, payload, deliveryError);
    if (!fallback) return false;

    if (type === "tableMutationPreview") {
      this.discardUndeliveredPreview(payload);
    }

    const isMutation = type !== "tableData" && type !== "clipboardText";
    try {
      const fallbackDelivered = await this.panel.webview.postMessage(fallback);
      if (
        !fallbackDelivered &&
        isMutation &&
        this.isCurrentMessageEpoch(epoch)
      ) {
        this.reportUndeliveredMutationFallback();
      }
    } catch (error: unknown) {
      if (isMutation && this.isCurrentMessageEpoch(epoch)) {
        this.reportUndeliveredMutationFallback(error);
      }
    }
    return false;
  }

  private isCurrentMessageEpoch(epoch: number): boolean {
    return !this.disposed && epoch === this.messageEpoch;
  }

  /** The webview waits for these replies: without one it would wait for ever. */
  private createUndeliveredReadFallback(
    type: string,
    payload: unknown,
    deliveryError: unknown,
  ): { type: string; payload: unknown } | null {
    if (deliveryError === undefined) return null;
    if (type === "clipboardText") {
      return { type, payload: { ...(payload as object), text: "" } };
    }
    if (type !== "tableData") return null;
    const { fetchId, rows } = payload as { fetchId: number; rows: unknown[] };
    if (!isMessageTooLarge(deliveryError)) {
      return {
        type: "tableError",
        payload: {
          fetchId,
          error: `The rows could not be sent to the table view. Refresh to try again. ${normalizeUnknownError(deliveryError, this.diagnosticContext()).message}`,
        },
      };
    }
    return {
      type: "tableError",
      payload: {
        fetchId,
        error:
          rows.length > 1
            ? `This page of ${rows.length} rows is too large to show: it holds about 500 MB of data or more. Choose fewer rows per page, set a filter, or read only the columns you need in the query editor.`
            : "This row is too large to show: it holds about 500 MB of data or more. Read only the columns you need in the query editor.",
        refused: true,
        pageTooLarge: true,
      },
    };
  }

  private createUndeliveredMutationFallback(
    type: string,
    payload: unknown,
    deliveryError: unknown,
  ): { type: string; payload: unknown } | null {
    if (payload === null || typeof payload !== "object") return null;
    const message = payload as Record<string, unknown>;
    if (typeof message.operationId !== "string") return null;

    if (type === "tableMutationPreview") {
      const resultType =
        message.kind === "applyChanges"
          ? "applyResult"
          : message.kind === "deleteRows"
            ? "deleteResult"
            : message.kind === "insertRow"
              ? "insertResult"
              : null;
      if (!resultType) return null;
      const error = isMessageTooLarge(deliveryError)
        ? "The preview of these changes is too large to show. No changes were applied; apply fewer or smaller changes at a time."
        : "The mutation preview could not be delivered. No changes were applied; retry when the table panel is responsive.";
      return {
        type: resultType,
        payload:
          resultType === "deleteResult"
            ? {
                operationId: message.operationId,
                success: false,
                error,
                affectedRows: 0,
                rowOutcomes: [],
                changesPossible: false,
                outcomeUnknown: false,
              }
            : { operationId: message.operationId, success: false, error },
      };
    }

    if (
      type !== "applyResult" &&
      type !== "deleteResult" &&
      type !== "insertResult"
    ) {
      return null;
    }

    return {
      type,
      payload: isMessageTooLarge(deliveryError)
        ? shortenTexts(payload)
        : payload,
    };
  }

  private discardUndeliveredPreview(payload: unknown): void {
    if (payload === null || typeof payload !== "object") return;
    const preview = payload as Partial<TableMutationPreviewPayload>;
    if (!preview.previewToken || !preview.operationId) return;
    if (
      this.previewSchemas.get(preview.previewToken)?.operationId !==
      preview.operationId
    ) {
      return;
    }
    this.previewSchemas.delete(preview.previewToken);
    this.previewController.cancel(preview.previewToken, preview.operationId);
  }

  private reportUndeliveredMutationFallback(error?: unknown): void {
    if (this.disposed) return;
    const warning =
      "The table mutation response could not be delivered to the panel. Refresh the table and verify before retrying.";
    logger.error(
      "TablePanel mutation fallback delivery failed",
      error ?? new Error(warning),
      this.diagnosticContext(),
    );
    void vscode.window.showWarningMessage(`[RapiDB] ${warning}`);
  }

  private shouldSkipTableMutationPreview(): boolean {
    return this.connectionManager.getSkipTableMutationPreview() === true;
  }

  private async presentOrExecuteMutationPreview(
    preview: TableMutationPreviewPayload,
    preparedSnapshot: TableSchemaSnapshot,
  ): Promise<void> {
    if (!this.isCurrentMutationSession(preparedSnapshot.connectionGeneration)) {
      this.previewController.cancel(preview.previewToken, preview.operationId);
      await this.postConnectionConflict(preview.operationId, preview.kind);
      return;
    }
    const snapshot =
      await this.resolveUnchangedSchemaSnapshot(preparedSnapshot);
    if (!this.isCurrentMutationSession(preparedSnapshot.connectionGeneration)) {
      this.previewController.cancel(preview.previewToken, preview.operationId);
      await this.postConnectionConflict(preview.operationId, preview.kind);
      return;
    }
    if (!snapshot) {
      this.previewController.cancel(preview.previewToken, preview.operationId);
      await this.postSchemaConflict(preview.operationId, preview.kind);
      return;
    }
    if (this.previewSchemas.size >= 50) {
      const oldest = this.previewSchemas.keys().next().value;
      if (oldest !== undefined) this.previewSchemas.delete(oldest);
    }
    this.previewSchemas.set(preview.previewToken, {
      snapshot,
      operationId: preview.operationId,
      kind: preview.kind,
    });
    const executed =
      this.previewOperations.get(preview.operationId)?.executed === true;
    this.previewOperations.delete(preview.operationId);
    if (this.previewOperations.size >= 200) {
      const oldest = this.previewOperations.keys().next().value;
      if (oldest !== undefined) this.previewOperations.delete(oldest);
    }
    this.previewOperations.set(preview.operationId, {
      kind: preview.kind,
      executed,
    });
    if (!this.shouldSkipTableMutationPreview()) {
      await this.postMessage("tableMutationPreview", preview);
      return;
    }
    if (preview.confirmationWarning) {
      await this.postMessage("tableMutationPreview", {
        ...preview,
        text: "",
        sql: "",
        confirmationOnly: true,
      } satisfies TableMutationPreviewPayload);
      return;
    }

    await this._handleConfirmMutationPreview(preview);
  }

  private async settleSchemaRefresh(): Promise<void> {
    let current: Promise<void>;
    do {
      current = this.schemaRefreshPromise;
      await current;
    } while (current !== this.schemaRefreshPromise);
  }

  /**
   * A failed metadata refresh (a locked SQLite file, a dropped packet) is
   * retried once, so Apply and export recover without an Explorer refresh.
   * If the retry reads a different table signature, the snapshot from before
   * the failure is returned: it is no longer current, so callers refuse drafts
   * made against the old schema.
   */
  private async retryFailedSchemaRefresh(): Promise<TableSchemaSnapshot> {
    await this.settleSchemaRefresh();
    const previous = this.schemaSnapshot;
    if (!this.schemaRefreshFailed || this.disposed) return previous;
    this.refreshMetadata();
    await this.settleSchemaRefresh();
    return this.schemaRefreshError === null &&
      this.schemaSnapshot.signature !== previous.signature
      ? previous
      : this.schemaSnapshot;
  }

  private async awaitSchemaRefresh({
    retryFailed = false,
  }: {
    retryFailed?: boolean;
  } = {}): Promise<TableSchemaSnapshot> {
    const retried = retryFailed
      ? await this.retryFailedSchemaRefresh()
      : undefined;
    await this.settleSchemaRefresh();
    if (this.schemaRefreshError)
      throw new Error(
        `Schema metadata refresh failed: ${
          retryFailed && this.schemaRefreshFailed
            ? withRetryAdvice(
                this.schemaRefreshError,
                "Nothing was written; pending work is retained. Retry",
              )
            : this.schemaRefreshError
        }`,
      );
    if (retried && retried !== this.schemaSnapshot) return retried;
    const verification = this.verifyDynamoDBTarget();
    if (verification) await verification;
    return this.schemaSnapshot;
  }

  private isCurrentSchemaSnapshot(snapshot: TableSchemaSnapshot): boolean {
    return (
      snapshot === this.schemaSnapshot &&
      snapshot.connectionGeneration === this.connectionGeneration &&
      snapshot.generation === this.schemaRefreshGeneration &&
      this.schemaRefreshError === null
    );
  }

  private async resolveUnchangedSchemaSnapshot(
    snapshot: TableSchemaSnapshot,
  ): Promise<TableSchemaSnapshot | null> {
    if (this.isCurrentSchemaSnapshot(snapshot)) return snapshot;
    let current: TableSchemaSnapshot;
    try {
      current = await this.awaitSchemaRefresh();
    } catch {
      return null;
    }
    return this.isCurrentSchemaSnapshot(current) &&
      current.connectionGeneration === snapshot.connectionGeneration &&
      current.signature === snapshot.signature
      ? current
      : null;
  }

  private isCurrentMutationSession(generation: number): boolean {
    return (
      !this.disposed &&
      generation === this.connectionGeneration &&
      (!this.initiallyBoundDynamoTarget || !this.targetChanged()) &&
      this.heldTarget === undefined &&
      this.connectionManager.isConnected(this.connectionId) &&
      !this.connectionManager.isConnecting(this.connectionId)
    );
  }

  private assertMutationSession(generation: number): void {
    if (!this.isCurrentMutationSession(generation)) {
      throw new Error(MUTATION_SESSION_CONFLICT);
    }
  }

  private async postConnectionConflict(
    operationId: string,
    kind: TableMutationPreviewPayload["kind"],
  ): Promise<void> {
    const { type, payload } = notExecutedMutationResult(
      operationId,
      kind,
      MUTATION_SESSION_CONFLICT,
    );
    await this.postMessage(type, payload);
  }

  private async postPreviewUnavailable(operationId: string): Promise<void> {
    const operation = this.previewOperations.get(operationId);
    if (!operation) {
      logger.error(
        "TablePanel mutation preview confirmation rejected",
        new Error(`Unknown mutation preview operation ${operationId}.`),
      );
      return;
    }
    const { kind, executed } = operation;
    await this.postMessage(
      kind === "applyChanges"
        ? "applyResult"
        : kind === "deleteRows"
          ? "deleteResult"
          : "insertResult",
      {
        operationId,
        success: false,
        error: executed
          ? "This mutation preview was already confirmed and executed. Refresh the table and verify the data before retrying."
          : "The mutation preview expired and was not executed. No changes were applied; review the changes and retry.",
        changesPossible: executed,
        outcomeUnknown: executed,
        ...(kind === "deleteRows" ? { affectedRows: 0, rowOutcomes: [] } : {}),
      },
    );
  }

  private async postSchemaConflict(
    operationId: string,
    kind: TableMutationPreviewPayload["kind"],
  ): Promise<void> {
    const { type, payload } = notExecutedMutationResult(
      operationId,
      kind,
      MUTATION_SCHEMA_CONFLICT,
    );
    await this.postMessage(type, payload);
  }

  private isConnectionReadOnly(): boolean {
    return (
      this.connectionManager.getConnection(this.connectionId)?.readOnly === true
    );
  }

  private normalizePageRequest(
    page: number | string | undefined,
    pageSize: number | string | undefined,
  ): { page: number; pageSize: number } {
    return {
      page: Math.max(1, Math.floor(Number(page) || 1)),
      pageSize: Math.min(
        10000,
        Math.max(1, Math.floor(Number(pageSize) || 50)),
      ),
    };
  }

  private buildPageRequestKey(
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null,
  ): string {
    return JSON.stringify({
      schemaGeneration: this.schemaRefreshGeneration,
      page,
      pageSize,
      sort,
      filters,
    });
  }

  private resetBrowsingSnapshot(): void {
    if (!this.browsingSnapshot) return;
    this.browsingSnapshot.controller.abort();
    this.browsingSnapshot = undefined;
    this.inFlightPageRequests.clear();
  }

  /**
   * No later page may use the total or the Elasticsearch snapshot. A read that
   * is running still finishes: only a newer read of the grid replaces it.
   */
  private retireBrowsingSnapshot(): void {
    if (!this.browsingSnapshot?.reads) {
      this.resetBrowsingSnapshot();
      return;
    }
    this.browsingSnapshot.key = undefined;
    this.inFlightPageRequests.clear();
  }

  private releaseBrowsingSnapshot(scope: BrowsingSnapshot): void {
    scope.reads--;
    if (scope.reads > 0 || scope.key !== undefined) return;
    if (this.browsingSnapshot === scope) this.resetBrowsingSnapshot();
    else scope.controller.abort();
  }

  private getBrowsingSnapshot(
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null,
  ): BrowsingSnapshot | undefined {
    const type = this.connectionType();
    // Redis counts the materialized keys; DynamoDB owns its cursor/count
    // cache. The scope includes the sort, so a total is reused only while
    // the user pages; a new sort, filter or page size counts again.
    if (!type || type === "redis" || type === "dynamodb") return undefined;
    const key = this.buildPageRequestKey(0, pageSize, filters, sort);
    const current = this.browsingSnapshot;
    // A failed read ends an Elasticsearch snapshot. Starting another one is
    // safe unless it continues pages that came from the ended one.
    const startOver = current?.failed && (page === 1 || !current.served);
    if (!current || current.key !== key || startOver) {
      this.resetBrowsingSnapshot();
      this.browsingSnapshot = {
        key,
        controller: new AbortController(),
        reads: 0,
      };
    }
    return this.browsingSnapshot;
  }

  static disposeAll(): void {
    disposePanelInstances([...TablePanel.instances], (panel) => {
      panel.panel.dispose();
    });
    TablePanel.instances.clear();
    TablePanel.panels.clear();
  }

  static createOrShow(
    context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    isView = false,
    objectKind?: TablePanelObjectKind,
    viewColumn: vscode.ViewColumn = vscode.ViewColumn.One,
  ): void {
    const key = TablePanel.panelKey(connectionId, database, schema, table);
    const existing = TablePanel.panels.get(key);
    if (existing) {
      existing.panel.reveal(vscode.ViewColumn.One);
      return;
    }

    const target = {
      connectionId,
      database,
      schema,
      table,
      isView,
      objectKind,
    };
    const panel = vscode.window.createWebviewPanel(
      TablePanel.viewType,
      TablePanel.buildPanelTitle(connectionManager, target),
      viewColumn,
      createPanelWebviewOptions(TABLE_PANEL_RETENTION_MODE, {
        extensionUri: context.extensionUri,
      }),
    );

    TablePanel.trackPanel(panel, context, connectionManager, target);
  }

  private async handleMessage(msg: unknown): Promise<void> {
    const parsed = parseTablePanelMessage(msg);
    if (!parsed) {
      return;
    }

    switch (parsed.type) {
      case "ready":
        await this._handleReady(parsed.payload?.reconnect);
        break;
      case "reloadTable":
        if (this.heldTarget === "changed") this.replaceWithFreshPanel();
        break;
      case "fetchPage":
        if (parsed.payload) await this._handleFetchPage(parsed.payload);
        break;
      case "applyChanges":
        if (parsed.payload) await this._handleApplyChanges(parsed.payload);
        break;
      case "insertRow":
        if (parsed.payload) await this._handleInsertRow(parsed.payload);
        break;
      case "deleteRows":
        if (parsed.payload) await this._handleDeleteRows(parsed.payload);
        break;
      case "exportCSV":
        await this._handleExport("csv", parsed.payload);
        break;
      case "exportJSON":
        await this._handleExport("json", parsed.payload);
        break;
      case "confirmMutationPreview":
        if (parsed.payload)
          await this._handleConfirmMutationPreview(parsed.payload);
        break;
      case "cancelMutationPreview":
        if (parsed.payload) this._handleCancelMutationPreview(parsed.payload);
        break;
      case "readClipboard":
        if (parsed.payload) await this._handleReadClipboard(parsed.payload);
        break;
      case "writeClipboard":
        if (parsed.payload) {
          await this._handleWriteClipboard(parsed.payload);
        }
        break;
      case "unsavedChangesState":
        if (parsed.payload) {
          this.hasUnsavedChanges = parsed.payload.hasUnsavedChanges;
          this.webviewHasDeleteRecovery =
            parsed.payload.hasDeleteRecovery === true;
          await this.refreshHeldNotice();
        }
        break;
      case "deleteRecoveryResolved":
        if (
          parsed.payload &&
          ["recovery", "confirmed"].includes(
            this.deleteOperations.get(parsed.payload.operationId) ?? "",
          )
        ) {
          this.deleteOperations.delete(parsed.payload.operationId);
          await this.refreshHeldNotice();
        }
        break;
    }
  }

  private async refreshHeldNotice(): Promise<void> {
    if (this.heldTarget)
      await this.postConnectionNotice(undefined, { onlyIfChanged: true });
  }

  private async _handleReadClipboard(
    payload: import("../../shared/webviewContracts").ClipboardReadPayload,
  ): Promise<void> {
    const text = await readClipboardTextSafe();
    await this.postMessage("clipboardText", { ...payload, text });
  }

  private async _handleWriteClipboard({
    text,
    requestId,
    recipient,
  }: import("../../shared/webviewContracts/table").ClipboardWritePayload): Promise<void> {
    let success = false;
    try {
      await writeClipboardText(text);
      success = true;
    } finally {
      if (requestId && recipient) {
        await this.postMessage("clipboardWritten", {
          requestId,
          recipient,
          success,
        });
      }
    }
  }

  private async _handleReady(userReconnect = false): Promise<void> {
    if (this.disposed) return;
    this.webviewReady = true;
    if (this.holdIfTargetChanged()) {
      await this.postConnectionNotice();
      return;
    }
    if (this.initializationPromise) {
      if (userReconnect && this.initializationAttempt)
        this.initializationAttempt.userReconnect = true;
      return this.initializationPromise;
    }
    const attempt = { waitingForConnect: false, userReconnect };
    this.initializationAttempt = attempt;
    this.initializationPromise = this.initializeTable(attempt).finally(() => {
      if (this.initializationAttempt === attempt) {
        this.initializationAttempt = undefined;
        this.initializationPromise = undefined;
      }
    });
    return this.initializationPromise;
  }

  private async retryInitializationAfterConnect(): Promise<void> {
    await Promise.resolve();
    await this.initializationPromise;
    if (
      !this.disposed &&
      this.webviewReady &&
      !this.initialized &&
      this.heldTarget === undefined &&
      this.connectionManager.isConnected(this.connectionId)
    ) {
      this.reads.clearForConnection(this.connectionId);
      await this._handleReady();
    }
  }

  private refreshMetadata(): void {
    if (this.heldTarget || (this.initialized && this.metadataInvalidated))
      return;
    this.retireBrowsingSnapshot();
    this.reads.clearForConnection(this.connectionId);
    const generation = ++this.schemaRefreshGeneration;
    this.schemaRefreshPromise = this.loadTableColumns()
      .then((columns) => {
        if (!this.disposed && generation === this.schemaRefreshGeneration) {
          this.schemaRefreshError = null;
          this.schemaRefreshFailed = false;
          this.postTableInit(
            columns,
            this.initialized
              ? this.metadataInvalidated
                ? "connectionRefresh"
                : "metadataRefresh"
              : "initialize",
          );
        }
      })
      .catch((error: unknown) => {
        if (this.disposed || generation !== this.schemaRefreshGeneration)
          return;
        if (this.invalidateIfDriverGone()) return;
        this.schemaRefreshError = normalizeUnknownError(error).message;
        this.schemaRefreshFailed =
          this.schemaRefreshError !== SQLITE_ATTACHMENT_CHANGED;
        void this.postMessage("tableError", {
          error: `Schema metadata refresh failed: ${redactDiagnosticText(this.schemaRefreshError, this.diagnosticContext())}`,
        });
      });
  }

  private getSQLiteAttachmentSchema(): string | undefined {
    return this.connectionType() === "sqlite"
      ? sqliteAttachmentSchema(this.database, this.schema)
      : undefined;
  }

  private async loadTableColumns(): Promise<ColumnTypeMeta[]> {
    const verification = this.verifyDynamoDBTarget();
    if (verification) await verification;
    const schema = this.getSQLiteAttachmentSchema();
    if (schema && !this.sqliteAttachmentTarget) {
      const target = await this.connectionManager
        .getDriver(this.connectionId)
        ?.getSQLiteAttachmentTarget?.(schema);
      if (!target) throw new Error(SQLITE_ATTACHMENT_CHANGED);
      this.sqliteAttachmentTarget ??= target;
      this.reads.bindSQLiteAttachmentTarget(this.sqliteAttachmentTarget);
    }
    return this.reads.getColumns(
      this.connectionId,
      this.database,
      this.schema,
      this.table,
    );
  }

  private verifyDynamoDBTarget(): Promise<void> | undefined {
    if (
      !this.connectionManager.verifyLiveDynamoDBTarget ||
      this.connectionType() !== "dynamodb"
    )
      return;
    const driver = this.connectionManager.getDriver(this.connectionId);
    if (!driver?.verifyDynamoDBTarget) return;
    if (this.holdIfTargetChanged()) throw new Error(MUTATION_SESSION_CONFLICT);
    return this.connectionManager
      .verifyLiveDynamoDBTarget(this.connectionId, driver)
      .then(() => {
        if (
          this.connectionManager.getDriver(this.connectionId) !== driver ||
          this.holdIfTargetChanged()
        )
          throw new Error(MUTATION_SESSION_CONFLICT);
      });
  }

  private getSQLiteAttachmentScope() {
    if (this.getSQLiteAttachmentSchema() && !this.sqliteAttachmentTarget) {
      throw new Error(SQLITE_ATTACHMENT_CHANGED);
    }
    return this.sqliteAttachmentTarget
      ? { sqliteAttachmentTarget: this.sqliteAttachmentTarget }
      : {};
  }

  private async initializeTable(
    attempt: NonNullable<TablePanel["initializationAttempt"]>,
  ): Promise<void> {
    const epoch = this.messageEpoch;
    const isCurrent = () =>
      this.isCurrentMessageEpoch(epoch) &&
      this.initializationAttempt === attempt;
    let generation: number | undefined;
    try {
      const initializing =
        this.connectionManager.initializeConnectionCredentialRevision(
          this.connectionId,
        );
      if (initializing) {
        if (!(await initializing)) {
          throw new Error(
            "Could not verify the connection's saved credentials. Unlock Secret Storage and retry.",
          );
        }
        if (!isCurrent() || this.holdIfTargetChanged()) return;
      }
      const reconnectBlock =
        this.connectionManager.getAutomaticReconnectBlockReason(
          this.connectionId,
        );
      if (reconnectBlock && !attempt.userReconnect) {
        if (!this.initialized) throw new Error(reconnectBlock);
        await this.postConnectionNotice();
        return;
      }
      if (!this.connectionManager.isConnected(this.connectionId)) {
        attempt.waitingForConnect = true;
        try {
          await this.connectionManager.connectTo(
            this.connectionId,
            attempt.userReconnect ? "explicit" : "automatic",
          );
        } finally {
          attempt.waitingForConnect = false;
        }
        if (!isCurrent()) return;
        if (!this.connectionManager.isConnected(this.connectionId)) {
          if (this.initialized || this.isDisconnected()) {
            await this.postConnectionNotice();
          } else {
            await this.postMessage("tableError", {
              error: this.disconnectedReason(),
            });
          }
          return;
        }
      }
      if (!isCurrent()) return;
      generation = this.schemaRefreshGeneration;
      const cols = await this.loadTableColumns();
      if (!isCurrent() || generation !== this.schemaRefreshGeneration) {
        return;
      }
      this.schemaRefreshError = null;
      this.schemaRefreshFailed = false;
      this.postTableInit(
        cols,
        this.initialized && this.metadataInvalidated
          ? "connectionRefresh"
          : "initialize",
      );
    } catch (err: unknown) {
      if (
        !isCurrent() ||
        (generation !== undefined &&
          generation !== this.schemaRefreshGeneration)
      ) {
        return;
      }
      const error = normalizeUnknownError(err, this.diagnosticContext());
      if (
        this.initialized &&
        this.heldTarget === undefined &&
        this.isDisconnected()
      ) {
        await this.postConnectionNotice(error.message);
        return;
      }
      await this.postMessage("tableError", { error: error.message });
    }
  }

  private postTableInit(
    columns: ColumnTypeMeta[],
    intent: TableInitPayload["intent"] = "initialize",
  ): void {
    if (this.holdIfTargetChanged()) return;
    const reference = this.connectionManager
      .getDriver(this.connectionId)
      ?.getTableDataReference?.(
        this.database,
        this.schema,
        this.table,
        columns,
      );
    this.initialized = true;
    this.metadataInvalidated = false;
    const snapshotColumns =
      reference === undefined ? structuredClone(columns) : columns;
    this.schemaSnapshot = {
      generation: this.schemaRefreshGeneration,
      connectionGeneration: this.connectionGeneration,
      columns: snapshotColumns,
      signature: JSON.stringify(
        reference === undefined
          ? snapshotColumns
          : [snapshotColumns, reference],
      ),
    };
    const primaryKeyColumns = columns
      .filter((column) => column.isPrimaryKey)
      .map((column) => column.name);
    const noSqlDeleteBackend = this.noSqlDeleteBackend();
    const connectionReadOnly = this.isConnectionReadOnly();
    const payload: TableInitPayload = {
      intent,
      columns,
      primaryKeyColumns,
      isView: this.isView,
      connectionReadOnly,
      connectionSessionKey: this.sessionKey ?? undefined,
      ...(this.canObserveSqlDelete()
        ? { requiresSqlDeleteObservation: true }
        : {}),
      ...(noSqlDeleteBackend && !connectionReadOnly && !this.isView
        ? { noSqlDeleteBackend }
        : {}),
    };
    void this.postMessage("tableInit", payload);
  }

  private async _handleFetchPage(
    raw: NonNullable<
      Extract<
        import("../../shared/webviewContracts").TablePanelMessage,
        { type: "fetchPage" }
      >["payload"]
    >,
  ): Promise<void> {
    if (this.heldTarget) {
      await this.postConnectionNotice();
      return;
    }
    const fetchId = raw.fetchId;
    const connectionGeneration = this.connectionGeneration;
    const isCurrentSession = () =>
      !this.disposed && connectionGeneration === this.connectionGeneration;
    const { page, pageSize } = this.normalizePageRequest(
      raw.page,
      raw.pageSize,
    );
    const filters = coerceFilterExpressions(raw.filters);
    const sort = raw.sort ?? null;
    const normalizedFilters = filters as FilterExpression[];
    let scope: BrowsingSnapshot | undefined;
    try {
      if (raw.refreshMetadata) this.refreshMetadata();
      if (raw.conflictRefresh || raw.refreshData) this.resetBrowsingSnapshot();
      scope = this.getBrowsingSnapshot(page, pageSize, normalizedFilters, sort);
      if (scope) scope.reads++;
      const signal = scope?.controller.signal;
      const snapshot = await this.awaitSchemaRefresh();
      if (!isCurrentSession()) return;
      signal?.throwIfAborted();
      this.getSQLiteAttachmentScope();
      if ([...this.deleteOperations.values()].includes("executing")) {
        throw new Error(
          "A delete is still in progress. Refresh again after it finishes.",
        );
      }
      const sortUnsupportedReason =
        sort &&
        snapshot.columns.find((column) => column.name === sort.column)
          ?.sortUnsupportedReason;
      if (sortUnsupportedReason) throw new Error(sortUnsupportedReason);
      const normalizedSort: SortConfig | null = sort;
      const requestKey = this.buildPageRequestKey(
        page,
        pageSize,
        normalizedFilters,
        normalizedSort,
      );
      const freshRead =
        raw.refreshMetadata || raw.conflictRefresh || raw.refreshData;
      // Elasticsearch counts once per snapshot itself.
      const isSnapshotRead = this.connectionType() === "elasticsearch";
      const cached =
        !freshRead && scope?.count?.requestKey !== requestKey
          ? scope?.count?.total
          : undefined;
      const countedColumns = scope?.count?.columns;
      let inFlightRequest = freshRead
        ? undefined
        : this.inFlightPageRequests.get(requestKey);
      if (!inFlightRequest) {
        const read = (skipCount: boolean) =>
          this.reads.getPage(
            this.connectionId,
            this.database,
            this.schema,
            this.table,
            page,
            pageSize,
            normalizedFilters,
            normalizedSort,
            {
              signal:
                signal && !isSnapshotRead
                  ? signal
                  : this.pageReadAbortController.signal,
              ...(skipCount ? { skipCount: true } : {}),
              observeSqlDelete: this.canObserveSqlDelete(),
              conflictRefresh:
                this.connectionType() === "dynamodb"
                  ? freshRead
                  : raw.conflictRefresh,
              browsingSnapshot: isSnapshotRead ? signal : undefined,
            },
          );
        const pageRequest = read(cached !== undefined)
          .then((result) => {
            if (cached === undefined) return result;
            signal?.throwIfAborted();
            const expected = Math.max(
              0,
              Math.min(pageSize, cached - (page - 1) * pageSize),
            );
            // Another client may have changed the last page since our count,
            // or a column: a filter then compares by its new type.
            if (
              result.rows.length !== expected ||
              (this.requiresSqlDeleteObservation() &&
                countedColumns &&
                !sameTableColumns(result.columns, countedColumns))
            )
              return read(false);
            return { ...result, totalCount: cached };
          })
          .finally(() => {
            if (this.inFlightPageRequests.get(requestKey) === pageRequest) {
              this.inFlightPageRequests.delete(requestKey);
            }
          });
        if (!freshRead) {
          this.inFlightPageRequests.set(requestKey, pageRequest);
        }
        inFlightRequest = pageRequest;
      }

      const result = await inFlightRequest;
      if (!isCurrentSession()) return;
      signal?.throwIfAborted();
      if (scope) {
        scope.served = true;
        scope.count =
          isSnapshotRead || result.totalCountIsLowerBound
            ? undefined
            : {
                requestKey,
                total: result.totalCount,
                columns: result.columns,
              };
      }
      if (
        this.requiresSqlDeleteObservation() &&
        result.columns.length > 0 &&
        JSON.stringify(result.columns) !==
          JSON.stringify(this.schemaSnapshot.columns)
      ) {
        // Another program changed the table. The grid must show the columns
        // the page has: with the new ones the webview asks for it again.
        this.refreshMetadata();
        await this.awaitSchemaRefresh();
        if (!isCurrentSession()) return;
      }
      const snapshotColumnNames = new Set(
        this.schemaSnapshot.columns.map((column) => column.name),
      );
      const connectionType = this.connectionType();
      const pageScopedExtraColumns = connectionType === "dynamodb";
      let extraColumns: ColumnTypeMeta[] = [];
      if (pageScopedExtraColumns) {
        const pageAttributeNames = new Set(
          result.rows.flatMap((row) => Object.keys(row)),
        );
        extraColumns = result.columns
          .filter(
            ({ name }) =>
              pageAttributeNames.has(name) && !snapshotColumnNames.has(name),
          )
          .map(
            ({ name, type, nativeType, category, valueSemantics }) =>
              ({
                name,
                type,
                nativeType,
                category,
                valueSemantics,
                nullable: true,
                isReadOnly: true,
                isPrimaryKey: false,
                isForeignKey: false,
                filterable: false,
                filterOperators: [],
              }) satisfies ColumnTypeMeta,
          );
        for (const column of extraColumns) {
          this.noSqlExportColumns.set(column.name, column);
        }
      } else if (connectionType === "mongodb") {
        extraColumns = result.columns.filter(
          (column) => !snapshotColumnNames.has(column.name),
        );
        for (const column of extraColumns) {
          this.noSqlExportColumns.set(column.name, {
            ...column,
            exportCategory: "other",
          });
        }
      }
      const deletePages = [...this.noSqlDeletePages];
      let noSqlDeleteObservationIds: Array<string | null> | undefined;
      if (result.noSqlDeleteObservations) {
        const pageObservations = new Map<string, NoSqlDeleteObservation>();
        noSqlDeleteObservationIds = result.noSqlDeleteObservations.map(
          (observation) => {
            if (!observation) return null;
            const id = randomUUID();
            pageObservations.set(id, observation);
            return id;
          },
        );
        this.noSqlDeletePages.unshift(pageObservations);
        this.noSqlDeletePages.length = Math.min(
          this.noSqlDeletePages.length,
          2,
        );
      }
      const tableData = {
        fetchId,
        ...(extraColumns.length > 0 ? { extraColumns } : {}),
        ...(pageScopedExtraColumns ? { pageScopedExtraColumns } : {}),
        rows: result.rows,
        ...pickTruthy(result, ["rowUpdateBlockReasons"]),
        mongoIdTypes: result.mongoIdTypes,
        ...pickTruthy(result, ["mongoRowMutationBlockReason"]),
        mongoValueTypes: result.mongoValueTypes,
        rowValueTypes: result.rowValueTypes ?? result.mongoValueTypes,
        ...pickTruthy(result, [
          "sqliteRowIdentities",
          "postgresArrayRowIdentities",
          "postgresIntervalRowIdentities",
          "mysqlTimestampRowIdentities",
          "mssqlSqlVariantRowIdentities",
          "oracleTemporalRowIdentities",
          "sqlDeleteObservations",
        ]),
        ...(noSqlDeleteObservationIds ? { noSqlDeleteObservationIds } : {}),
        totalCount: result.totalCount,
        ...(result.totalCountIsLowerBound
          ? { totalCountIsLowerBound: true }
          : {}),
        executionTimeMs: result.executionTimeMs,
      };
      void this.postMessage("tableData", tableData, () => {
        // The grid still shows the page before this one.
        this.noSqlDeletePages.splice(0, Infinity, ...deletePages);
      });
    } catch (err: unknown) {
      if (scope) scope.failed = true;
      if (!isCurrentSession() || this.invalidateIfDriverGone()) return;
      const isFilterError =
        filters.length > 0 &&
        Boolean(
          this.connectionManager
            .getDriverCapabilities(this.connectionId)
            ?.isTableFilterError?.(normalizeUnknownError(err).message),
        );
      this.postMessage("tableError", {
        fetchId,
        error: normalizeUnknownError(err, this.diagnosticContext()).message,
        isFilterError,
        ...(isRequestRefusal(err) && !isRetryableRequestRefusal(err)
          ? { refused: true }
          : {}),
      });
    } finally {
      if (scope) this.releaseBrowsingSnapshot(scope);
    }
  }

  private async _handleApplyChanges(payload: {
    operationId: string;
    updates?: import("../../shared/webviewContracts").RowUpdateMessagePayload[];
    insertValues?: Record<string, unknown>[];
  }): Promise<void> {
    const { operationId, updates, insertValues } = payload;
    const connectionGeneration = this.connectionGeneration;
    const secretContext = this.diagnosticContext();
    try {
      this.assertMutationSession(connectionGeneration);
      const snapshot = await this.awaitSchemaRefresh({ retryFailed: true });
      this.assertMutationSession(connectionGeneration);
      if (!this.isCurrentSchemaSnapshot(snapshot)) {
        await this.postSchemaConflict(operationId, "applyChanges");
        return;
      }
      const driver = this.connectionManager.getDriver(this.connectionId);
      if (updates?.length && driver?.assertTableRowMutationIdentity) {
        await driver.assertTableRowMutationIdentity(
          this.database,
          this.schema,
          this.table,
        );
        this.assertMutationSession(connectionGeneration);
      }
      if (this.connectionType() === "sqlite") {
        assertSQLitePanelIdentities(
          (updates ?? []).map((row) => row.primaryKeys),
        );
      }
      const attachmentScope = this.getSQLiteAttachmentScope();
      if (driver?.checkPersistedEdit) {
        const columnMap = new Map(
          snapshot.columns.map((column) => [column.name, column]),
        );
        const updateFailures = (updates ?? []).map((update) =>
          validatePersistedEditRecord(
            driver,
            update.changes,
            applyRowTypeHints(driver, columnMap, update.originalTypes),
          ),
        );
        const insertFailures = (insertValues ?? []).map((values) =>
          validatePersistedEditRecord(driver, values, columnMap, "Insert"),
        );
        if ([...updateFailures, ...insertFailures].some(Boolean)) {
          await this.postMessage("applyResult", {
            ...redactMutationDiagnostics(
              buildPrevalidationFailedResult(updateFailures, insertFailures),
              secretContext,
            ),
            operationId,
          });
          return;
        }
      }
      const prepared = prepareApplyChangesPlan(
        this.connectionManager,
        this.connectionId,
        this.database,
        this.schema,
        this.table,
        updates ?? [],
        snapshot.columns,
      );
      if (!prepared.executable && !prepared.result.success) {
        await this.postMessage("applyResult", {
          ...redactMutationDiagnostics(prepared.result, secretContext),
          operationId,
        });
        return;
      }
      const previewBuilder =
        driver?.buildMutationPreviewStatements?.bind(driver);
      const conflicts = new Map<number, string>();
      const applyPlan =
        prepared.executable && previewBuilder
          ? {
              ...prepared.plan,
              previewStatements: (
                await Promise.all(
                  prepared.plan.updates.map(async (update, rowIndex) => {
                    if (prepared.plan.skippedRows.includes(rowIndex)) return [];
                    const {
                      primaryKeys,
                      changes,
                      originalValues,
                      originalTypes,
                    } = update;
                    try {
                      return await previewBuilder(
                        "update",
                        this.database,
                        this.schema,
                        this.table,
                        { primaryKeys, changes, originalValues, originalTypes },
                      );
                    } catch (error) {
                      if (!(error instanceof MutationConflictError))
                        throw error;
                      conflicts.set(rowIndex, error.message);
                      return [];
                    }
                  }),
                )
              ).flat(),
            }
          : prepared.executable
            ? prepared.plan
            : null;

      this.assertMutationSession(connectionGeneration);
      if (applyPlan && conflicts.size > 0) {
        const message = [...new Set(conflicts.values())].join(" ");
        const isSkipped = (rowIndex: number) =>
          applyPlan.skippedRows.includes(rowIndex);
        const rows = applyPlan.updates.map((_update, rowIndex) => rowIndex);
        await this.postMessage("applyResult", {
          ...redactMutationDiagnostics(
            {
              success: false,
              error: message,
              changesPossible: false,
              outcomeUnknown: false,
              failedRows: rows.filter((rowIndex) => !isSkipped(rowIndex)),
              conflictRows: [...conflicts.keys()].sort((a, b) => a - b),
              rowOutcomes: rows.map((rowIndex) =>
                isSkipped(rowIndex)
                  ? { rowIndex, success: true, status: "skipped" as const }
                  : {
                      rowIndex,
                      success: false,
                      status: "not_applied" as const,
                      message:
                        conflicts.get(rowIndex) ??
                        "Not applied because another row changed.",
                    },
              ),
            },
            secretContext,
          ),
          operationId,
        });
        return;
      }
      const insertPlans =
        insertValues !== undefined && insertValues.length > 0
          ? await Promise.all(
              insertValues.map((values) =>
                this.mutations.prepareInsertRow(
                  this.connectionId,
                  this.database,
                  this.schema,
                  this.table,
                  values,
                ),
              ),
            )
          : [];

      this.assertMutationSession(connectionGeneration);
      const insertCount = insertPlans?.length ?? 0;
      const preparedSnapshot =
        await this.resolveUnchangedSchemaSnapshot(snapshot);
      this.assertMutationSession(connectionGeneration);
      if (!preparedSnapshot) {
        await this.postSchemaConflict(operationId, "applyChanges");
        return;
      }
      const mutationStatementCount =
        insertCount +
        (prepared.executable
          ? prepared.plan.updates.length - prepared.plan.skippedRows.length
          : 0);
      if (mutationStatementCount > 1) {
        const driver = this.connectionManager.getDriver(this.connectionId);
        const risk =
          getAtomicApplyRefusal(driver, applyPlan, insertPlans) ??
          (await driver?.getMutationAtomicityRisk?.(
            this.database,
            this.schema,
            this.table,
          ));

        if (risk) {
          this.postMessage("applyResult", {
            operationId,
            success: false,
            error: redactDiagnosticText(risk, secretContext),
          });
          return;
        }
      }

      if (!prepared.executable && insertCount === 0) {
        if (prepared.result.warning) {
          void vscode.window.showWarningMessage(
            `[RapiDB] ${redactDiagnosticText(prepared.result.warning, secretContext)}`,
          );
        }
        this.postMessage("applyResult", {
          ...redactMutationDiagnostics(prepared.result, secretContext),
          operationId,
        });
        return;
      }

      await this.presentOrExecuteMutationPreview(
        this.previewController.createApplyChangesPreview(operationId, {
          apply: applyPlan ? { ...applyPlan, ...attachmentScope } : null,
          applyResultWhenEmpty: prepared.executable ? null : prepared.result,
          inserts: insertPlans.map((plan) => ({ ...plan, ...attachmentScope })),
        }),
        preparedSnapshot,
      );
    } catch (err: unknown) {
      const error = normalizeUnknownError(err, secretContext);
      this.postMessage("applyResult", {
        operationId,
        success: false,
        error: error.message,
        ...(err instanceof PersistedEditValidationError
          ? {
              rowOutcomes: (updates ?? []).map((_, rowIndex) => ({
                rowIndex,
                success: false,
                status: "skipped" as const,
                message: "Not applied because an insert failed prevalidation.",
              })),
              insertApplied: false,
            }
          : {}),
      });
    }
  }

  private async _handleInsertRow(payload: {
    operationId: string;
    values?: Record<string, unknown>;
  }): Promise<void> {
    const { operationId, values = {} } = payload;
    const connectionGeneration = this.connectionGeneration;
    const secretContext = this.diagnosticContext();
    try {
      this.assertMutationSession(connectionGeneration);
      const snapshot = await this.awaitSchemaRefresh({ retryFailed: true });
      this.assertMutationSession(connectionGeneration);
      if (!this.isCurrentSchemaSnapshot(snapshot)) {
        await this.postSchemaConflict(operationId, "insertRow");
        return;
      }
      const attachmentScope = this.getSQLiteAttachmentScope();
      const plan = await this.mutations.prepareInsertRow(
        this.connectionId,
        this.database,
        this.schema,
        this.table,
        values,
      );
      await this.presentOrExecuteMutationPreview(
        this.previewController.createInsertPreview(operationId, {
          ...plan,
          ...attachmentScope,
        }),
        snapshot,
      );
    } catch (err: unknown) {
      const error = normalizeUnknownError(err, secretContext);
      this.postMessage("insertResult", {
        operationId,
        success: false,
        error: error.message,
        ...(err instanceof PersistedEditValidationError
          ? {
              status: err.status,
              columns: err.columns,
            }
          : {}),
      });
    }
  }

  private requiresSqlDeleteObservation(): boolean {
    return isSqlDeleteBackend(this.connectionType());
  }

  private noSqlDeleteBackend() {
    return observedNoSqlDeleteBackend(this.connectionType());
  }

  private canObserveSqlDelete(): boolean {
    return (
      this.requiresSqlDeleteObservation() &&
      !this.isView &&
      !this.isConnectionReadOnly()
    );
  }

  private async _handleDeleteRows(payload: {
    operationId: string;
    primaryKeysList?: Array<Record<string, unknown>>;
    sqlDeleteObservations?: Array<SqlDeleteObservation | null>;
    noSqlDeleteObservationIds?: Array<string | null>;
  }): Promise<void> {
    const { operationId, primaryKeysList = [] } = payload;
    const connectionGeneration = this.connectionGeneration;
    const secretContext = this.diagnosticContext();
    try {
      this.assertMutationSession(connectionGeneration);
      const snapshot = await this.awaitSchemaRefresh({ retryFailed: true });
      this.assertMutationSession(connectionGeneration);
      if (!this.isCurrentSchemaSnapshot(snapshot)) {
        await this.postSchemaConflict(operationId, "deleteRows");
        return;
      }
      if (this.connectionType() === "sqlite") {
        assertSQLitePanelIdentities(primaryKeysList);
      }
      const attachmentScope = this.getSQLiteAttachmentScope();
      const noSqlBackend = this.noSqlDeleteBackend();
      const noSqlObservations = noSqlBackend
        ? (payload.noSqlDeleteObservationIds ?? []).map((id) =>
            id
              ? (this.noSqlDeletePages.find((page) => page.has(id))?.get(id) ??
                null)
              : null,
          )
        : undefined;
      const observations: [
        sql?: readonly (SqlDeleteObservation | null)[],
        noSql?: readonly (NoSqlDeleteObservation | null)[],
      ] = noSqlObservations
        ? [undefined, noSqlObservations]
        : this.requiresSqlDeleteObservation()
          ? [payload.sqlDeleteObservations ?? []]
          : [];
      const plan = await this.mutations.prepareDeleteRowsPlan(
        this.connectionId,
        this.database,
        this.schema,
        this.table,
        primaryKeysList,
        ...observations,
      );

      this.assertMutationSession(connectionGeneration);
      const preparedSnapshot =
        await this.resolveUnchangedSchemaSnapshot(snapshot);
      this.assertMutationSession(connectionGeneration);
      if (!preparedSnapshot) {
        await this.postSchemaConflict(operationId, "deleteRows");
        return;
      }
      if (!plan) {
        this.postMessage("deleteResult", {
          operationId,
          ...buildDeleteResult([], { affectedRows: 0 }),
        });
        return;
      }

      await this.presentOrExecuteMutationPreview(
        this.previewController.createDeleteRowsPreview(operationId, {
          ...plan,
          ...attachmentScope,
        }),
        preparedSnapshot,
      );
    } catch (err: unknown) {
      const error = normalizeUnknownError(err, secretContext);
      this.postMessage("deleteResult", {
        operationId,
        ...unattemptedDeleteResult(primaryKeysList, error.message),
      });
    }
  }

  private async _handleExport(
    format: DriverTableExportFormat,
    payload: ExportPayload | undefined,
  ): Promise<void> {
    if (this.heldTarget) {
      await this.postConnectionNotice();
      return;
    }
    const connectionGeneration = this.connectionGeneration;
    const {
      sort = null,
      filters = [],
      limitToPage,
      columnOrder,
      hiddenColumns,
    } = payload ?? {};
    const normalizedLimitToPage = limitToPage
      ? this.normalizePageRequest(limitToPage.page, limitToPage.pageSize)
      : undefined;
    const connectionType = this.connectionType();
    const observedColumns =
      connectionType === "dynamodb" || connectionType === "mongodb"
        ? columnOrder?.flatMap((name) => {
            const column = this.noSqlExportColumns.get(name);
            return column ? [column] : [];
          })
        : undefined;
    const pageMayLackSnapshot =
      connectionType === "mysql" ||
      connectionType === "mssql" ||
      connectionType === "mongodb" ||
      connectionType === "redis" ||
      connectionType === "dynamodb";
    const exportDriver = this.connectionManager.getDriver(this.connectionId);
    const secretContext = this.diagnosticContext();
    const endedError = (started = true) =>
      exportEndedError(
        this.connectionManager,
        this.connectionId,
        exportDriver,
        { started, panelClosed: this.disposed },
      );
    const usesElasticsearchPit =
      connectionType === "elasticsearch" &&
      (normalizedLimitToPage
        ? !!exportDriver?.readTablePage && !exportDriver.readTablePageChunks
        : !!exportDriver?.exportTableChunks);
    if (
      !usesElasticsearchPit &&
      (!normalizedLimitToPage ||
        pageMayLackSnapshot ||
        connectionType === "elasticsearch")
    ) {
      const choice = await vscode.window.showWarningMessage(
        "This export does not guarantee a consistent snapshot. Concurrent inserts, deletes, or updates may cause missing, duplicated, or inconsistent rows, even with sorting. For a consistent export, stop writes or use a database-native snapshot export.",
        { modal: true },
        "Export Anyway",
      );
      if (choice !== "Export Anyway") return;
      if (!this.isCurrentMutationSession(connectionGeneration)) {
        void vscode.window.showWarningMessage(
          `[RapiDB] The export did not run. ${redactDiagnosticText(endedError(false).message, secretContext)}`,
        );
        return;
      }
    }
    const displayTable = tableFileName(connectionType, this.table);
    const fileName = this.schema
      ? `${this.schema}_${displayTable}`
      : displayTable;
    const filterExpressions = coerceFilterExpressions(filters);
    const loadBoundChunks = (signal: AbortSignal) => {
      this.getSQLiteAttachmentScope();
      const assertSession = () => {
        signal.throwIfAborted();
        if (!this.isCurrentMutationSession(connectionGeneration)) {
          throw endedError();
        }
      };
      return this.guardExportSession(
        this.reorderChunks(
          normalizedLimitToPage
            ? this._pageAsChunks(
                normalizedLimitToPage.page,
                normalizedLimitToPage.pageSize,
                sort,
                filterExpressions,
                signal,
                columnOrder,
                assertSession,
                format,
              )
            : this.reads.exportAll(
                this.connectionId,
                this.database,
                this.schema,
                this.table,
                EXPORT_CHUNK_SIZE,
                sort,
                filterExpressions,
                signal,
                columnOrder,
                format,
              ),
          columnOrder,
          assertSession,
          observedColumns,
          hiddenColumns,
        ),
        assertSession,
      );
    };
    const verifyTarget = () => this.verifyDynamoDBTarget();
    const loadChunks =
      connectionType === "dynamodb"
        ? async function* (signal: AbortSignal) {
            const verification = verifyTarget();
            if (verification) await verification;
            yield* loadBoundChunks(signal);
          }
        : loadBoundChunks;

    await (format === "csv" ? exportTableDataAsCsv : exportTableDataAsJson)({
      fileName,
      loadChunks,
      context: this.context,
      secretContext,
    });
  }

  private async *guardExportSession(
    chunks: AsyncIterable<ChunkedExportData>,
    assertSession: () => void,
  ): AsyncIterable<ChunkedExportData> {
    assertSession();
    for await (const chunk of chunks) {
      assertSession();
      yield chunk;
      assertSession();
    }
    assertSession();
  }

  private async *reorderChunks(
    chunks: AsyncIterable<ChunkedExportData>,
    columnOrder: string[] | undefined,
    assertSession: () => void,
    observedColumns: readonly ColumnTypeMeta[] = [],
    hiddenColumns: readonly string[] = [],
  ): AsyncIterable<ChunkedExportData> {
    if (!columnOrder) {
      yield* chunks;
      return;
    }

    if (
      columnOrder.length === 0 ||
      new Set(columnOrder).size !== columnOrder.length
    ) {
      throw new Error(
        "Export column selection must be non-empty and contain no duplicates.",
      );
    }
    await this.retryFailedSchemaRefresh();
    assertSession();
    if (this.schemaRefreshError) {
      throw new Error(
        `Export schema metadata unavailable: ${
          this.schemaRefreshFailed
            ? withRetryAdvice(this.schemaRefreshError, "Retry the export")
            : this.schemaRefreshError
        }`,
      );
    }
    const schemaColumns = this.schemaSnapshot.columns;
    const knownColumns = new Map<string, ChunkedExportData["columns"][number]>(
      schemaColumns.map((column) => [column.name, column]),
    );
    const sparseColumns = new Map(
      observedColumns
        .filter((column) => !knownColumns.has(column.name))
        .map((column) => [column.name, column]),
    );
    // The columns the grid had when the user asked for the export. Only those
    // hidden there are left out by choice. Any other field in the data, also
    // one of an earlier page, would vanish without a word: the export fails.
    const shownColumnNames = new Set([...columnOrder, ...hiddenColumns]);
    const connectionType = this.connectionType();
    const unshownColumnAdvice =
      connectionType === "mongodb" || connectionType === "dynamodb"
        ? "The Table Viewer knows only the fields in its sample and in the pages it loaded, so Refresh may not add it. Use a query or a database-native export to include it."
        : "If the column was added after the table was opened, Refresh the table and retry; otherwise use a query or a database-native export to include it.";

    const assertShown = (name: string) => {
      if (shownColumnNames.has(name)) return;
      throw new Error(
        `Export stopped: column "${name}" is in the table data but not among the Table Viewer's columns, so it would be left out of the file. ${unshownColumnAdvice}`,
      );
    };
    const isSqlTable = isSqlDeleteBackend(connectionType);

    for await (const chunk of chunks) {
      for (const column of chunk.columns) {
        // A sampled NoSQL column may be in no exported document.
        if (isSqlTable) assertShown(column.name);
        knownColumns.set(column.name, column);
      }
      const sourceColumnIndexByName = new Map(
        chunk.columns.map((column, index) => [column.name, index]),
      );
      const sourceMissingCells = new Set(
        chunk.missingCells?.map(
          ({ rowIndex, columnIndex }) => `${rowIndex}:${columnIndex}`,
        ),
      );
      const reorderedColumns = columnOrder.map((name) => {
        const column = sparseColumns.get(name) ?? knownColumns.get(name);
        if (!column) {
          throw new Error(
            `Unknown export column "${name}". Refresh table metadata and retry.`,
          );
        }
        if (isSqlTable && !sourceColumnIndexByName.has(name)) {
          throw new Error(
            `Export stopped: the table no longer has the column "${name}". Refresh the table and retry.`,
          );
        }
        return column;
      });
      // MongoDB writes only the selection: a hidden value may have no JSON form.
      chunk.sourceFieldNames?.forEach(assertShown);
      for (const row of chunk.rows) {
        for (const name of Object.keys(row)) assertShown(name);
      }

      const missingCells: Array<
        NonNullable<ChunkedExportData["missingCells"]>[number]
      > = [];
      const reorderedRows = chunk.rows.map((row, rowIndex) => {
        const entries: Array<[string, unknown]> = [];
        reorderedColumns.forEach((column, columnIndex) => {
          const sourceColumnIndex = sourceColumnIndexByName.get(column.name);
          const isMissing =
            !Object.hasOwn(row, column.name) ||
            (sourceColumnIndex !== undefined &&
              sourceMissingCells.has(`${rowIndex}:${sourceColumnIndex}`));
          if (isMissing) {
            missingCells.push({ rowIndex, columnIndex });
          } else {
            entries.push([column.name, row[column.name]]);
          }
        });
        return Object.fromEntries(entries);
      });

      yield {
        columns: reorderedColumns,
        rows: reorderedRows,
        ...(missingCells.length > 0 ? { missingCells } : {}),
      };
    }
  }

  private async *_pageAsChunks(
    page: number,
    pageSize: number,
    sort: SortConfig | null,
    filters: FilterExpression[],
    signal: AbortSignal,
    selectedColumns?: readonly string[],
    assertSession?: () => void,
    format?: DriverTableExportFormat,
  ): AsyncGenerator<DriverTableExportChunk> {
    assertSession?.();
    signal.throwIfAborted();
    const driver = this.connectionManager.getDriver(this.connectionId);
    for await (const chunk of this.reads.getPageChunks(
      this.connectionId,
      this.database,
      this.schema,
      this.table,
      page,
      pageSize,
      filters,
      sort,
      { signal, assertExportSession: assertSession },
    )) {
      assertSession?.();
      signal.throwIfAborted();
      yield driver?.formatTableExportChunk?.(chunk, selectedColumns, format) ??
        chunk;
    }
  }

  private async _handleConfirmMutationPreview(payload: {
    operationId: string;
    previewToken: string;
  }): Promise<void> {
    if (this.confirmingPreviewOperationIds.has(payload.operationId)) return;
    const schema = this.previewSchemas.get(payload.previewToken);
    if (!schema || schema.operationId !== payload.operationId) {
      await this.postPreviewUnavailable(payload.operationId);
      return;
    }
    this.confirmingPreviewOperationIds.add(payload.operationId);
    try {
      await this.confirmMutationPreview(payload, schema);
    } finally {
      this.confirmingPreviewOperationIds.delete(payload.operationId);
    }
  }

  private async confirmMutationPreview(
    payload: { operationId: string; previewToken: string },
    schema: {
      snapshot: TableSchemaSnapshot;
      operationId: string;
      kind: TableMutationPreviewPayload["kind"];
    },
  ): Promise<void> {
    if (!this.isCurrentMutationSession(schema.snapshot.connectionGeneration)) {
      this.previewSchemas.delete(payload.previewToken);
      this.previewController.cancel(payload.previewToken, payload.operationId);
      await this.postConnectionConflict(payload.operationId, schema.kind);
      return;
    }
    let currentSnapshot: TableSchemaSnapshot;
    try {
      currentSnapshot = await this.awaitSchemaRefresh({ retryFailed: true });
    } catch (error: unknown) {
      this.previewSchemas.delete(payload.previewToken);
      this.previewController.cancel(payload.previewToken, payload.operationId);
      if (
        this.schemaRefreshError === SQLITE_ATTACHMENT_CHANGED ||
        this.schemaRefreshFailed
      ) {
        const { type, payload: result } = notExecutedMutationResult(
          payload.operationId,
          schema.kind,
          this.schemaRefreshFailed
            ? normalizeUnknownError(error, this.diagnosticContext()).message
            : SQLITE_ATTACHMENT_CHANGED,
        );
        await this.postMessage(type, result);
      } else {
        await this.postSchemaConflict(payload.operationId, schema.kind);
      }
      return;
    }
    if (!this.isCurrentMutationSession(schema.snapshot.connectionGeneration)) {
      this.previewSchemas.delete(payload.previewToken);
      this.previewController.cancel(payload.previewToken, payload.operationId);
      await this.postConnectionConflict(payload.operationId, schema.kind);
      return;
    }
    if (
      !this.isCurrentSchemaSnapshot(currentSnapshot) ||
      schema.snapshot.signature !== currentSnapshot.signature
    ) {
      this.previewSchemas.delete(payload.previewToken);
      this.previewController.cancel(payload.previewToken, payload.operationId);
      await this.postSchemaConflict(payload.operationId, schema.kind);
      return;
    }
    this.previewSchemas.delete(payload.previewToken);
    const { operationId } = payload;
    const secretContext = this.diagnosticContext();
    let result:
      | Awaited<ReturnType<TableMutationPreviewController["confirm"]>>
      | undefined;
    try {
      result = await this.previewController.confirm(
        payload.previewToken,
        operationId,
        () => this.deleteOperations.set(operationId, "executing"),
      );
    } catch (error: unknown) {
      if (this.deleteOperations.get(operationId) !== "executing") throw error;
      result = {
        type: "deleteResult",
        payload: {
          operationId,
          success: false,
          affectedRows: 0,
          rowOutcomes: [],
          changesPossible: true,
          outcomeUnknown: true,
          error: normalizeUnknownError(error, secretContext).message,
        },
      };
    } finally {
      const operation = this.previewOperations.get(operationId);
      if (operation && result !== null) operation.executed = true;
    }
    if (!result) {
      await this.postPreviewUnavailable(operationId);
      return;
    }

    if (
      result.payload.success ||
      result.payload.changesPossible ||
      result.payload.outcomeUnknown ||
      (result.type === "applyResult" && result.payload.insertApplied)
    ) {
      this.retireBrowsingSnapshot();
    }
    if (result.type === "deleteResult" && !this.disposed) {
      this.inFlightPageRequests.clear();
      this.deleteOperations.set(
        operationId,
        !result.payload.changesPossible && !result.payload.outcomeUnknown
          ? "replying"
          : result.payload.success && !result.payload.outcomeUnknown
            ? "confirmed"
            : "recovery",
      );
    }
    try {
      await this.postMessage(
        result.type,
        redactMutationDiagnostics(result.payload, secretContext),
      );
    } finally {
      if (this.deleteOperations.get(operationId) === "replying") {
        this.deleteOperations.delete(operationId);
      }
    }
  }

  private _handleCancelMutationPreview(payload: {
    operationId: string;
    previewToken: string;
  }): void {
    if (
      this.previewSchemas.get(payload.previewToken)?.operationId ===
      payload.operationId
    )
      this.previewSchemas.delete(payload.previewToken);
    this.previewController.cancel(payload.previewToken, payload.operationId);
  }

  private buildHtml(context: vscode.ExtensionContext): string {
    return createWebviewShell({
      context,
      webview: this.panel.webview,
      title: `${this.isView ? "View" : "Table"} - ${this.getDisplayTableName()}`,
      initialState: {
        view: "table",
        connectionId: this.connectionId,
        database: this.database,
        schema: this.schema,
        table: this.table,
        displayTableName: this.getDisplayTableName(),
        isView: this.isView,
        objectKind: this.objectKind,
        connectionReadOnly: this.isConnectionReadOnly(),
        mongoRowIdentity: this.connectionType() === "mongodb",
        defaultPageSize: this.connectionManager.getDefaultPageSize(),
        panelRetentionMode: TABLE_PANEL_RETENTION_MODE,
        connectionSessionKey: this.sessionKey ?? undefined,
      },
      extraCspDirectives: ["worker-src blob:"],
      ...APP_WEBVIEW_SHELL_LAYOUT,
      extraStyles: `
        ${WEBVIEW_SCROLLBAR_STYLES}

        .pk-key-icon {
          display: inline-flex; align-items: center; justify-content: center;
          vertical-align: middle;
        }
      `,
    });
  }

  private getDisplayTableName(): string {
    return tableDisplayName(this.connectionType(), this.table);
  }
}
