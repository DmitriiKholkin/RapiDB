import { randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import * as vscode from "vscode";
import { RAPIDB_COMMANDS as CMD } from "../../shared/commandIds";
import {
  isConnectionTlsEnabled,
  resolveConnectionTlsMode,
} from "../../shared/connectionConfig";
import {
  type DataDbObjectKind,
  type DbObjectKind,
  EXPLORER_CATEGORY_CONFIG,
  EXPLORER_CATEGORY_ORDER,
  type ExplorerCategoryId,
  getDbObjectKindCategoryLabel,
  getDbObjectKindDisplayLabel,
  isDataDbObjectKind,
} from "../../shared/dbObjectKinds";
import { REDIS_READ_BUDGET } from "../../shared/safetyContracts";
import {
  formatColumnDetailDescription,
  formatColumnDetailTooltip,
  formatPrimaryKeyRoleLabel,
  type IndexDdlSupport,
} from "../../shared/tableTypes";
import type {
  ConnectionConfig,
  ExplorerSchemaScope,
  ScopeAwareConnectionManagerApi,
} from "../connectionManager";
import type {
  SchemaSnapshotSchemaEntry,
  SchemaSnapshotState,
  TableDetailRequest,
  TableDetailSectionKind,
  TableDetailState,
} from "../connectionManagerModels";
import { sanitizeCredentialBearingUri } from "../connectionSecrets";
import { redisKeyspaceDisplayName } from "../dbDrivers/redisKeyspace";
import type {
  ColumnTypeMeta,
  DriverEntityManifest,
  IndexMeta,
  TableConstraintMeta,
  TriggerMeta,
} from "../dbDrivers/types";
import { resolveDriverTableSectionAvailability } from "../dbDrivers/types";
import { logger } from "../utils/logger";
import {
  composeOpenDdlAwareContextValue,
  type OpenDdlNodeKind,
  type OpenDdlSupportHints,
} from "../utils/openDdlEligibility";

export type NodeKind =
  | "connectionNode_disconnected"
  | "connectionNode_connecting"
  | "connectionNode_connected"
  | "status_loading"
  | "status_error"
  | "folder"
  | "database"
  | "schema"
  | "category_tables"
  | "category_views"
  | "category_materializedViews"
  | "category_functions"
  | "category_procedures"
  | "category_packages"
  | "category_sequences"
  | "category_types"
  | "table"
  | "view"
  | "materializedView"
  | "function"
  | "procedure"
  | "sequence"
  | "type"
  | "table_section_columns"
  | "table_section_constraints"
  | "table_section_indexes"
  | "table_section_triggers"
  | "table_detail_column"
  | "table_detail_constraint"
  | "table_detail_index"
  | "table_detail_trigger"
  | "status_info";

type CategoryKind =
  | "category_tables"
  | "category_views"
  | "category_materializedViews"
  | "category_functions"
  | "category_procedures"
  | "category_packages"
  | "category_sequences"
  | "category_types";

const _coloredIconCache = new Map<string, vscode.Uri>();

function readRegularFile(filePath: string): string | undefined {
  try {
    if (!fs.lstatSync(filePath).isFile()) return undefined;
    const fd = fs.openSync(
      filePath,
      fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0),
    );
    try {
      return fs.readFileSync(fd, "utf8");
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    return undefined;
  }
}

function writePrivateIconFile(
  dir: string,
  fileName: string,
  contents: string,
): string {
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const stat = fs.lstatSync(dir);
  if (!stat.isDirectory()) {
    throw new Error(`Icon directory is not a directory: ${dir}`);
  }
  const filePath = path.join(dir, fileName);
  if (readRegularFile(filePath) === contents) {
    return filePath;
  }
  const tempPath = path.join(dir, `.${fileName}.${randomUUID()}.tmp`);
  fs.writeFileSync(tempPath, contents, {
    encoding: "utf8",
    flag: "wx",
    mode: 0o600,
  });
  try {
    fs.renameSync(tempPath, filePath);
  } catch (error) {
    fs.rmSync(tempPath, { force: true });
    throw error;
  }
  return filePath;
}

function serverIconSvg(fill: string, connected: boolean): string {
  const serverPath = `<path transform="translate(0,0.5)" fill="${fill}" d="M12 11.5a.5.5 0 1 1-1 0a.5.5 0 0 1 1 0M11.5 8a.5.5 0 1 0 0-1a.5.5 0 0 0 0 1M14 4.5c-.001.37-.14.727-.39 1c.25.273.389.63.39 1v2c-.001.37-.14.727-.39 1c.25.273.389.63.39 1v2a1.5 1.5 0 0 1-1.5 1.5h-9A1.5 1.5 0 0 1 2 12.5v-2c.001-.37.14-.727.39-1a1.5 1.5 0 0 1-.39-1v-2c.001-.37.14-.727.39-1a1.5 1.5 0 0 1-.39-1v-2A1.5 1.5 0 0 1 3.5 1h9A1.5 1.5 0 0 1 14 2.5zm-11 0a.5.5 0 0 0 .5.5h9a.5.5 0 0 0 .5-.5v-2a.5.5 0 0 0-.5-.5h-9a.5.5 0 0 0-.5.5zM12.5 6h-9a.5.5 0 0 0-.5.5v2a.5.5 0 0 0 .5.5h9a.5.5 0 0 0 .5-.5v-2a.5.5 0 0 0-.5-.5m.5 4.5a.5.5 0 0 0-.5-.5h-9a.5.5 0 0 0-.5.5v2a.5.5 0 0 0 .5.5h9a.5.5 0 0 0 .5-.5zM11.5 4a.5.5 0 1 0 0-1a.5.5 0 0 0 0 1"/>`;
  if (!connected) {
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16" width="16" height="16">
    ${serverPath}
  </svg>`;
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16" width="16" height="16">
    <mask id="dot-cutout"><rect width="16" height="16" fill="white"/><circle cx="12.5" cy="13" r="4" fill="black"/></mask>
    <g mask="url(#dot-cutout)">${serverPath}</g>
    <circle cx="12.5" cy="13" r="3" fill="${fill}"/>
  </svg>`;
}

function getColoredServerIconUri(
  storageDir: string | undefined,
  hexColor: string,
  connected: boolean,
): vscode.Uri | undefined {
  if (!storageDir) {
    return undefined;
  }
  const safeHex = /^#[0-9a-fA-F]{3,8}$/.test(hexColor) ? hexColor : "#888888";
  const stateSuffix = connected ? "-connected" : "";
  const cacheKey = `${storageDir}:${safeHex}${stateSuffix}`;
  const cached = _coloredIconCache.get(cacheKey);
  if (cached) {
    return cached;
  }
  const safeKey = safeHex.replace("#", "");
  try {
    const uri = vscode.Uri.file(
      writePrivateIconFile(
        path.join(storageDir, "icons"),
        `conn-${safeKey}${stateSuffix}.svg`,
        serverIconSvg(safeHex, connected),
      ),
    );
    _coloredIconCache.set(cacheKey, uri);
    return uri;
  } catch {
    return undefined;
  }
}

const ICON_MAP: Record<NodeKind, string> = {
  connectionNode_disconnected: "server",
  connectionNode_connecting: "sync~spin",
  connectionNode_connected: "rapidb-server-connected",
  status_loading: "sync~spin",
  status_error: "error",
  folder: "folder",
  database: "database",
  schema: "symbol-namespace",
  category_tables: "list-flat",
  category_views: "eye",
  category_materializedViews: "eye",
  category_functions: "symbol-method",
  category_procedures: "symbol-event",
  category_packages: "package",
  category_sequences: "symbol-number",
  category_types: "symbol-structure",
  table: "list-flat",
  view: "eye",
  materializedView: "eye",
  function: "symbol-method",
  procedure: "symbol-event",
  sequence: "symbol-number",
  type: "symbol-structure",
  table_section_columns: "symbol-field",
  table_section_constraints: "lock",
  table_section_indexes: "list-ordered",
  table_section_triggers: "zap",
  table_detail_column: "symbol-field",
  table_detail_constraint: "lock",
  table_detail_index: "list-ordered",
  table_detail_trigger: "zap",
  status_info: "info",
};

const TABLE_SECTION_KIND_TO_NODE_KIND: Record<
  TableDetailSectionKind,
  NodeKind
> = {
  columns: "table_section_columns",
  constraints: "table_section_constraints",
  indexes: "table_section_indexes",
  triggers: "table_section_triggers",
};

const TABLE_SECTION_LABELS: Record<TableDetailSectionKind, string> = {
  columns: "Columns",
  constraints: "Constraints",
  indexes: "Indexes",
  triggers: "Triggers",
};

function formatTooltipObjectKindLabel(label: string): string {
  return label
    .split(/\s+/)
    .filter((part) => part.length > 0)
    .map((part) => part[0]?.toUpperCase() + part.slice(1))
    .join(" ");
}

const PRIMARY_KEY_ICON_COLOR = new vscode.ThemeColor("charts.yellow");
const SORT_KEY_ICON_COLOR = new vscode.ThemeColor("textLink.foreground");
const CONNECTION_NODE_MIME = "application/vnd.rapidb.connection-nodes";
const SCHEMA_LESS_CONNECTION_TYPES = new Set(["mongodb", "dynamodb", "redis"]);
const reportedConnectFailures = new WeakSet<object>();

export function claimConnectFailureReport(error: unknown): boolean {
  if (typeof error !== "object" || error === null) return true;
  if (reportedConnectFailures.has(error)) return false;
  reportedConnectFailures.add(error);
  return true;
}

type ConnectionProviderManager = ScopeAwareConnectionManagerApi & {
  getConnections(): ConnectionConfig[];
  moveConnectionsToFolder(
    connectionIds: readonly string[],
    folderName?: string,
  ): Promise<number>;
  beginConnect(connectionId: string): {
    promise: Promise<void>;
    isNew: boolean;
  };
  isConnected(connectionId: string): boolean;
  isConnecting(connectionId: string): boolean;
  getAutomaticReconnectBlockReason(connectionId: string): string | undefined;
  onDidConnect(listener: (connectionId: string) => void): vscode.Disposable;
  onDidDisconnect(listener: (connectionId: string) => void): vscode.Disposable;
  onDidChangeConnections(
    listener: (connectionId?: string) => void,
  ): vscode.Disposable;
  onDidChangeSchemaState(
    listener: (connectionId: string) => void,
  ): vscode.Disposable;
  onDidRefreshSchemas(
    listener: (connectionId?: string) => void,
  ): vscode.Disposable;
  getConnection(id: string): ConnectionConfig | undefined;
  getDriverEntityManifest(id: string): DriverEntityManifest;
  isConnectionExposedToMcp(connection: ConnectionConfig): boolean;
  isConnectionWritableByMcp(connection: ConnectionConfig): boolean;
};

export class RapiDBNode extends vscode.TreeItem {
  constructor(
    label: string,
    public readonly kind: NodeKind,
    collapsibleState: vscode.TreeItemCollapsibleState,
    public readonly connectionId: string,
    public readonly database?: string,
    public readonly schema?: string,
    public readonly objectName?: string,
    public readonly parentTable?: string,
    public readonly section?: TableDetailSectionKind,
    public readonly detailKey?: string,
    public readonly ddlSupport?: IndexDdlSupport,
    public readonly dataObjectKind?: DataDbObjectKind,
    public readonly constraintKind?: TableConstraintMeta["kind"],
  ) {
    super(label, collapsibleState);

    this.id = JSON.stringify([
      kind,
      connectionId,
      database,
      schema,
      objectName,
      parentTable,
      section,
      detailKey,
      parentTable || section ? dataObjectKind : undefined,
      ...(constraintKind ? [constraintKind] : []),
    ]);

    this.contextValue = kind;
    this.iconPath = new vscode.ThemeIcon(ICON_MAP[kind] ?? "circle-outline");
    this.tooltip = label;
  }
}

const TABLE_DETAIL_SECTIONS: TableDetailSectionKind[] = [
  "columns",
  "constraints",
  "indexes",
  "triggers",
];

function isDataObjectNodeKind(kind: NodeKind): kind is DataDbObjectKind {
  return kind === "table" || kind === "view" || kind === "materializedView";
}

// Only database, schema and data-object nodes own tracked subtrees.
function coversBranch(parent: RapiDBNode, child: RapiDBNode): boolean {
  if (parent.database !== child.database) return false;
  if (parent.kind === "database") return child.kind !== "database";
  return (
    parent.kind === "schema" &&
    parent.schema === child.schema &&
    isDataObjectNodeKind(child.kind)
  );
}

const CATEGORY_TYPES: Record<CategoryKind, DbObjectKind[]> = {
  category_tables: ["table"],
  category_views: ["view"],
  category_materializedViews: ["materializedView"],
  category_functions: ["function"],
  category_procedures: ["procedure"],
  category_packages: ["procedure"],
  category_sequences: ["sequence"],
  category_types: ["type"],
};

const CATEGORY_NODE_KIND_BY_ID: Record<ExplorerCategoryId, CategoryKind> = {
  tables: "category_tables",
  views: "category_views",
  materializedViews: "category_materializedViews",
  functions: "category_functions",
  procedures: "category_procedures",
  sequences: "category_sequences",
  types: "category_types",
};

function splitRootConnectionsByFolder(
  connections: readonly ConnectionConfig[],
): {
  folderNames: string[];
  ungroupedConnections: ConnectionConfig[];
} {
  const folderNames = [
    ...new Set(
      connections
        .map((connection) => connection.folder?.trim())
        .filter((folderName): folderName is string => Boolean(folderName)),
    ),
  ].sort((left, right) => left.localeCompare(right));

  return {
    folderNames,
    ungroupedConnections: connections.filter(
      (connection) => !connection.folder?.trim(),
    ),
  };
}

function sameNames(
  before: readonly { name: string }[] | undefined,
  after: readonly { name: string }[] | undefined,
): boolean {
  return (
    !!before?.length &&
    before.length === after?.length &&
    before.every(({ name }, index) => name === after[index].name)
  );
}

function findSnapshotDatabase(
  state: SchemaSnapshotState,
  databaseName: string,
) {
  return state.snapshot.databases.find((entry) => entry.name === databaseName);
}

function findSnapshotSchema(
  state: SchemaSnapshotState,
  databaseName: string,
  schemaName: string,
) {
  return findSnapshotDatabase(state, databaseName)?.schemas.find(
    (entry) => entry.name === schemaName,
  );
}

// A nonempty names preview already has the complete category presentation.
// Column metadata belongs to the separate table-detail load.
function sameObjectList(
  before: SchemaSnapshotSchemaEntry | undefined,
  after: SchemaSnapshotSchemaEntry | undefined,
): boolean {
  return (
    !!before?.objects.length &&
    !!after &&
    before.objectsTruncated === after.objectsTruncated &&
    before.objects.length === after.objects.length &&
    before.objects.every((object, index) => {
      const next = after.objects[index];
      return (
        object.name === next.name &&
        object.type === next.type &&
        object.routineIdentity === next.routineIdentity
      );
    })
  );
}

export class ConnectionProvider
  implements
    vscode.TreeDataProvider<RapiDBNode>,
    vscode.TreeDragAndDropController<RapiDBNode>
{
  private readonly _onDidChangeTreeData = new vscode.EventEmitter<
    RapiDBNode | undefined | null
  >();
  readonly onDidChangeTreeData = this._onDidChangeTreeData.event;
  readonly dragMimeTypes = [CONNECTION_NODE_MIME];
  readonly dropMimeTypes = [CONNECTION_NODE_MIME];

  private readonly _subscriptions: vscode.Disposable[] = [];
  private readonly _connectionNodes = new Map<string, RapiDBNode>();
  private readonly _expandedConnectionRoots = new Set<string>();
  // The temporary table loader removes section nodes from VS Code's tree.
  // Remember expansion across that gap, never the old metadata or elements.
  // Keyed by section id; the table lets a rebuilt object list drop it.
  private readonly _expandedSections = new Map<
    string,
    Map<string, TableDetailRequest>
  >();
  private readonly _expandedDescendantNodes = new Map<
    string,
    Map<string, RapiDBNode>
  >();
  private readonly _pendingConnectionRefreshIds = new Set<string>();
  private readonly _pendingSchemaIds = new Set<string>();
  // A flattened database can render both its catalog and a schema. Record
  // exactly the states read by getChildren, never start loads during a diff.
  private readonly _renderedScopes = new WeakMap<
    RapiDBNode,
    Array<{
      scope?: ExplorerSchemaScope;
      state: SchemaSnapshotState;
    }>
  >();
  private readonly _loadingTables = new WeakMap<
    RapiDBNode,
    TableDetailRequest
  >();
  private readonly _objectNodes = new WeakMap<
    SchemaSnapshotSchemaEntry,
    Map<
      string,
      {
        type: ConnectionConfig["type"] | undefined;
        manifest: DriverEntityManifest;
        nodes: RapiDBNode[];
      }
    >
  >();
  private readonly _connectionNodeGenerations = new Map<string, number>();
  private _refreshTimer: ReturnType<typeof setTimeout> | null = null;
  private _refreshAllPending = false;
  private _connectedOnlyMode = false;

  constructor(
    private readonly connectionManager: ConnectionProviderManager,
    private readonly iconStorageDir?: string,
  ) {
    const scheduleRefresh = (connectionId?: string) =>
      this.refreshConnectionTree(connectionId);
    this._subscriptions.push(
      connectionManager.onDidConnect(scheduleRefresh),
      connectionManager.onDidDisconnect((connectionId) => {
        this.markConnectionRootExpanded(connectionId, false);
        this._expandedDescendantNodes.delete(connectionId);
        this._expandedSections.delete(connectionId);
        scheduleRefresh(connectionId);
      }),
      connectionManager.onDidChangeConnections(scheduleRefresh),
      connectionManager.onDidChangeSchemaState((id) => {
        this._pendingSchemaIds.add(id);
        this.scheduleRefresh();
      }),
      connectionManager.onDidRefreshSchemas(scheduleRefresh),
      this._onDidChangeTreeData,
    );
  }

  refreshConnectionTree(connectionId?: string): void {
    if (connectionId) {
      this._pendingConnectionRefreshIds.add(connectionId);
    } else {
      this._refreshAllPending = true;
    }
    this.scheduleRefresh();
  }

  private scheduleRefresh(): void {
    if (!this._subscriptions.length) return;
    if (this._refreshTimer !== null) {
      // Do not postpone the names preview while more scopes finish loading.
      return;
    }
    this._refreshTimer = setTimeout(() => {
      this._refreshTimer = null;
      const pendingConnectionIds = [...this._pendingConnectionRefreshIds];
      const schemaIds = [...this._pendingSchemaIds].filter(
        (id) => !this._pendingConnectionRefreshIds.has(id),
      );
      const refreshAll =
        this._refreshAllPending ||
        (this._connectedOnlyMode &&
          pendingConnectionIds.some(
            (id) =>
              this.connectionManager.isConnected(id) !==
              this._connectionNodes.has(id),
          ));

      this._pendingConnectionRefreshIds.clear();
      this._pendingSchemaIds.clear();
      this._refreshAllPending = false;

      if (refreshAll) {
        this._onDidChangeTreeData.fire(undefined);
        return;
      }

      for (const pendingConnectionId of pendingConnectionIds) {
        this.refreshConnectionSubtree(pendingConnectionId);
      }
      for (const id of schemaIds) this.refreshChangedScopes(id);
    }, 50);
  }

  get disposable(): vscode.Disposable {
    return {
      dispose: () => {
        if (this._refreshTimer !== null) {
          clearTimeout(this._refreshTimer);
          this._refreshTimer = null;
        }
        for (const s of this._subscriptions) {
          s.dispose();
        }
        this._subscriptions.length = 0;
      },
    };
  }

  refresh(connectionId?: string): void {
    this.refreshConnectionTree(connectionId);
  }

  async toggleConnectedOnly(): Promise<void> {
    await this.setConnectedOnly(!this._connectedOnlyMode);
  }

  async setConnectedOnly(enabled: boolean): Promise<void> {
    if (this._connectedOnlyMode === enabled) return;
    this._connectedOnlyMode = enabled;
    await vscode.commands.executeCommand(
      "setContext",
      "rapidb.connectedOnlyMode",
      this._connectedOnlyMode,
    );
    this.refresh();
  }

  get connectedOnlyMode(): boolean {
    return this._connectedOnlyMode;
  }

  markExplorerNodeExpanded(node: RapiDBNode): void {
    if (node.id && this.isTableSectionKind(node.kind)) {
      const table = this.toTableDetailRequest(node);
      if (!table) return;
      let sections = this._expandedSections.get(node.connectionId);
      if (!sections) {
        sections = new Map();
        this._expandedSections.set(node.connectionId, sections);
      }
      sections.set(node.id, table);
      return;
    }
    // An expansion can reuse cached children after a load finished hidden.
    if (this.scopeChanged(node)) {
      this._pendingSchemaIds.add(node.connectionId);
      this.scheduleRefresh();
    }
    if (
      !node.id ||
      (node.kind !== "database" &&
        node.kind !== "schema" &&
        !isDataObjectNodeKind(node.kind))
    )
      return;
    let expandedNodes = this._expandedDescendantNodes.get(node.connectionId);
    if (!expandedNodes) {
      expandedNodes = new Map<string, RapiDBNode>();
      this._expandedDescendantNodes.set(node.connectionId, expandedNodes);
    }
    expandedNodes.set(node.id, node);
  }

  markExplorerNodeCollapsed(node: RapiDBNode): void {
    if (node.id && this.isTableSectionKind(node.kind)) {
      this._expandedSections.get(node.connectionId)?.delete(node.id);
      return;
    }
    if (node.kind === "folder" || this.isConnectionNode(node)) {
      return;
    }

    const expandedNodes = this._expandedDescendantNodes.get(node.connectionId);
    if (!expandedNodes || !node.id) {
      return;
    }
    expandedNodes.delete(node.id);
    if (expandedNodes.size === 0) {
      this._expandedDescendantNodes.delete(node.connectionId);
    }
  }

  markConnectionRootExpanded(connectionId: string, expanded: boolean): void {
    if (expanded) {
      this._expandedConnectionRoots.add(connectionId);
      return;
    }

    // Keep the expanded branches: VS Code can re-expand the root from cached
    // children without calling getChildren, and they must still be refreshed.
    this._expandedConnectionRoots.delete(connectionId);
  }

  private refreshConnectionSubtree(connectionId: string): void {
    const connectionNode = this._connectionNodes.get(connectionId);
    if (!connectionNode) return;
    const config = this.connectionManager.getConnection(connectionId);
    // The id carries the state and the failure generation. VS Code moves an
    // element whose id changed in place and keeps its old expansion state, so
    // a slow connect stayed collapsed: a new id must arrive as a new element.
    if (config && this.buildConnectionNode(config).id !== connectionNode.id) {
      this._onDidChangeTreeData.fire(undefined);
      return;
    }
    this._onDidChangeTreeData.fire(connectionNode);
  }

  private refreshChangedScopes(id: string): void {
    const root = this._connectionNodes.get(id);
    if (!root) return;
    if (
      root.kind !== this.connectionNodeKind(id) ||
      !this._renderedScopes.has(root)
    ) {
      this.refreshConnectionSubtree(id);
      return;
    }
    if (this.scopeChanged(root)) {
      this._onDidChangeTreeData.fire(root);
      return;
    }
    const changed = [
      ...(this._expandedDescendantNodes.get(id)?.values() ?? []),
    ].filter((node) => this.scopeChanged(node));
    for (const node of changed) {
      if (!changed.some((parent) => coversBranch(parent, node))) {
        this._onDidChangeTreeData.fire(node);
      }
    }
  }

  private scopeChanged(node: RapiDBNode): boolean {
    const request = this._loadingTables.get(node);
    if (request)
      return (
        this.connectionManager.getTableDetailState(request).status !== "loading"
      );
    return (
      this._renderedScopes.get(node)?.some((rendered) => {
        const { scope, state } = rendered;
        const next = this.connectionManager.getSchemaSnapshotState(
          node.connectionId,
          scope,
        );
        if (this.rendersSame(node, scope, state, next)) {
          rendered.state = next;
          return false;
        }
        return (
          next.snapshot !== state.snapshot ||
          next.status !== state.status ||
          next.error !== state.error ||
          next.isPartial !== state.isPartial
        );
      }) ?? false
    );
  }

  /** True when a state change cannot alter the rows built from this scope.
   * An idle or failed state always rebuilds: rendering starts its load or
   * shows its error. */
  private rendersSame(
    node: RapiDBNode,
    scope: ExplorerSchemaScope | undefined,
    before: SchemaSnapshotState,
    next: SchemaSnapshotState,
  ): boolean {
    if (
      before.status === "error" ||
      before.status === "idle" ||
      (next.status !== "loading" && next.status !== "loaded")
    )
      return false;
    if (scope?.kind === "connectionRoot")
      return sameNames(before.snapshot.databases, next.snapshot.databases);
    // Other nodes that read a database scope also show its objects (DynamoDB).
    if (scope?.kind === "database")
      return (
        node.kind === "database" &&
        sameNames(
          findSnapshotDatabase(before, scope.database)?.schemas,
          findSnapshotDatabase(next, scope.database)?.schemas,
        )
      );
    return (
      scope?.kind === "schema" &&
      before.status === "loading" &&
      before.isPartial &&
      next.status === "loaded" &&
      !next.isPartial &&
      sameObjectList(
        findSnapshotSchema(before, scope.database, scope.schema),
        findSnapshotSchema(next, scope.database, scope.schema),
      ) &&
      ![
        ...(this._expandedDescendantNodes.get(node.connectionId)?.values() ??
          []),
      ].some((child) => coversBranch(node, child))
    );
  }

  collapseAllConnectionRoots(): void {
    this._expandedConnectionRoots.clear();
    this.refresh();
  }

  getTreeItem(element: RapiDBNode): vscode.TreeItem {
    return element;
  }

  async handleDrag(
    source: readonly RapiDBNode[],
    dataTransfer: vscode.DataTransfer,
    _token: vscode.CancellationToken,
  ): Promise<void> {
    const connectionIds = [
      ...new Set(
        source
          .filter((node) => this.isConnectionNode(node))
          .map((node) => node.connectionId.trim())
          .filter((connectionId) => connectionId.length > 0),
      ),
    ];
    if (connectionIds.length === 0) {
      return;
    }

    dataTransfer.set(
      CONNECTION_NODE_MIME,
      new vscode.DataTransferItem(JSON.stringify(connectionIds)),
    );
  }

  async handleDrop(
    target: RapiDBNode | undefined,
    dataTransfer: vscode.DataTransfer,
    _token: vscode.CancellationToken,
  ): Promise<void> {
    if (target && target.kind !== "folder") return;
    const connectionIds = await this.getDraggedConnectionIds(dataTransfer);
    if (!connectionIds.length) return;
    // A successful move publishes onDidChangeConnections.
    await this.connectionManager.moveConnectionsToFolder(
      connectionIds,
      target?.objectName,
    );
  }

  async getChildren(element?: RapiDBNode): Promise<RapiDBNode[]> {
    if (!element) {
      return this.getRootChildren();
    }

    if (element.kind === "folder") {
      return this.getFolderChildren(element);
    }

    // Restoring an expanded branch can replace its elements without another
    // onDidExpandElement. Target the instance VS Code actually asked for.
    this._renderedScopes.delete(element);
    this._loadingTables.delete(element);
    if (this.isConnectionNode(element)) {
      this._expandedDescendantNodes.delete(element.connectionId);
    } else {
      if (element.kind === "database" || element.kind === "schema") {
        const branches = this._expandedDescendantNodes.get(
          element.connectionId,
        );
        branches?.forEach((branch, key) => {
          if (coversBranch(element, branch)) branches.delete(key);
        });
      }
      this.markExplorerNodeExpanded(element);
    }

    if (
      element.kind === "connectionNode_connected" ||
      element.kind === "connectionNode_disconnected"
    ) {
      return this.getConnectionChildren(element);
    }

    if (element.kind === "database") {
      return this.getDatabaseChildren(element);
    }

    if (element.kind === "schema") {
      return this.getSchemaChildren(element);
    }

    if (this.isCategoryKind(element.kind)) {
      return this.getCategoryChildren(element, element.kind);
    }

    if (isDataObjectNodeKind(element.kind)) {
      return this.getTableChildren(element);
    }

    if (this.isTableSectionKind(element.kind)) {
      return this.getTableSectionChildren(element);
    }

    return [];
  }

  private getRootChildren(): RapiDBNode[] {
    const connections = this.connectionManager.getConnections();
    this._connectionNodes.clear();
    this._expandedDescendantNodes.clear();
    this.syncConnectionNodeCache(connections);

    if (this._connectedOnlyMode) {
      const connectedOnly = connections.filter((c) =>
        this.connectionManager.isConnected(c.id),
      );
      return this.sortConnectionsByName(connectedOnly).map((c) =>
        this.makeConnectionNode(c),
      );
    }

    const { folderNames, ungroupedConnections } =
      splitRootConnectionsByFolder(connections);
    const folderNodes = folderNames.map((folderName) =>
      this.makeFolderNode(folderName),
    );

    return [
      ...folderNodes,
      ...this.sortConnectionsByName(ungroupedConnections).map((connection) =>
        this.makeConnectionNode(connection),
      ),
    ];
  }

  private getFolderChildren(element: RapiDBNode): RapiDBNode[] {
    const folderName = element.objectName;
    if (!folderName) {
      return [];
    }

    return this.sortConnectionsByName(
      this.connectionManager
        .getConnections()
        .filter((connection) => connection.folder?.trim() === folderName),
    ).map((connection) => this.makeConnectionNode(connection));
  }

  private isConnectionNode(node: RapiDBNode): boolean {
    return (
      node.kind === "connectionNode_connected" ||
      node.kind === "connectionNode_connecting" ||
      node.kind === "connectionNode_disconnected"
    );
  }

  private async getDraggedConnectionIds(
    dataTransfer: vscode.DataTransfer,
  ): Promise<string[]> {
    const item = dataTransfer.get(CONNECTION_NODE_MIME);
    if (!item) {
      return [];
    }

    const payload = await this.readDataTransferString(item);
    if (!payload) {
      return [];
    }

    try {
      const parsed = JSON.parse(payload);
      if (!Array.isArray(parsed)) {
        return [];
      }

      return [...new Set(parsed)]
        .filter(
          (connectionId): connectionId is string =>
            typeof connectionId === "string" && connectionId.trim().length > 0,
        )
        .map((connectionId) => connectionId.trim());
    } catch {
      return [];
    }
  }

  private async readDataTransferString(
    item: vscode.DataTransferItem,
  ): Promise<string | undefined> {
    if (typeof item.value === "string") {
      return item.value;
    }

    if (typeof item.asString === "function") {
      const value = await item.asString();
      return typeof value === "string" ? value : undefined;
    }

    return undefined;
  }

  private async reportAutomaticConnectFailure(
    element: RapiDBNode,
    error: unknown,
  ): Promise<void> {
    if (!claimConnectFailureReport(error)) return;
    const name =
      this.connectionManager.getConnection(element.connectionId)?.name ??
      element.connectionId;
    const normalized = logger.error(
      `Automatic connect failed for ${name}`,
      error,
    );
    const action = await vscode.window.showErrorMessage(
      `[RapiDB] The last attempt to connect to "${name}" failed: ${normalized.message}`,
      ...(this.connectionManager.getAutomaticReconnectBlockReason(
        element.connectionId,
      )
        ? ["Connect"]
        : []),
      "Edit Connection",
    );
    if (action === "Connect") {
      await vscode.commands.executeCommand(CMD.connect, element);
    } else if (action === "Edit Connection") {
      await vscode.commands.executeCommand(CMD.editConnection, element);
    }
  }

  private async getConnectionChildren(
    element: RapiDBNode,
  ): Promise<RapiDBNode[]> {
    if (!this.connectionManager.isConnected(element.connectionId)) {
      if (element.kind === "connectionNode_connected") {
        if (!this.connectionManager.isConnecting(element.connectionId)) {
          this.markConnectionRootExpanded(element.connectionId, false);
        }
        this.refreshConnectionTree(element.connectionId);
        return [];
      }

      const attempt = this.connectionManager.beginConnect(element.connectionId);
      const collapseConnectionNode = () => {
        this._connectionNodeGenerations.set(
          element.connectionId,
          (this._connectionNodeGenerations.get(element.connectionId) ?? 0) + 1,
        );
        this.markConnectionRootExpanded(element.connectionId, false);
        this.refreshConnectionTree(element.connectionId);
      };
      void attempt.promise.then(
        () => {
          if (
            !this.connectionManager.isConnected(element.connectionId) &&
            !this.connectionManager.isConnecting(element.connectionId)
          ) {
            collapseConnectionNode();
          }
        },
        (error: unknown) => {
          collapseConnectionNode();
          if (attempt.isNew) {
            void this.reportAutomaticConnectFailure(element, error);
          }
        },
      );

      if (attempt.isNew) this.refreshConnectionTree(element.connectionId);

      this.markConnectionRootExpanded(element.connectionId, true);
      return [];
    }

    this.markConnectionRootExpanded(element.connectionId, true);

    const connectionType = this.getConnectionType(element.connectionId);
    const rootState = this.getSchemaState(element, {
      kind: "connectionRoot",
    });
    const state =
      connectionType === "elasticsearch"
        ? this.getSchemaState(element)
        : rootState;
    if (connectionType === "dynamodb") {
      const databaseName = state.snapshot.databases[0]?.name;
      if (!databaseName) {
        return this.appendStateNodes(element, [], state, "Loading tables…");
      }

      const databaseState = this.getSchemaState(element, {
        kind: "database",
        database: databaseName,
      });
      return this.appendStateNodes(
        element,
        // The published catalog has no tables yet and would read "0 items".
        databaseState.status === "loading" &&
          !databaseState.snapshot.databases[0]?.schemas[0]?.objects.length
          ? []
          : this.firstSchemaCategoryNodes(element.connectionId, databaseState),
        state.status === "error" ? state : databaseState,
        "Loading tables…",
      );
    }
    if (this.shouldFlattenConnectionLevel(element.connectionId, state)) {
      return this.appendStateNodes(
        element,
        this.firstSchemaCategoryNodes(element.connectionId, state),
        state,
        "Loading indices…",
      );
    }

    if (
      connectionType === "elasticsearch" &&
      state.status === "loading" &&
      state.snapshot.databases.length <= 1 &&
      (state.snapshot.databases[0]?.schemas.length ?? 0) === 0
    ) {
      return this.appendStateNodes(element, [], state, "Loading indices…");
    }

    const databaseNodes = state.snapshot.databases.map((database) =>
      this.makeDatabaseNode(element.connectionId, database.name),
    );
    return this.appendStateNodes(
      element,
      databaseNodes,
      state,
      "Loading schema…",
    );
  }

  private async getDatabaseChildren(
    element: RapiDBNode,
  ): Promise<RapiDBNode[]> {
    const databaseName = element.database;
    if (!databaseName) {
      return [];
    }

    const state = this.getSchemaState(element, {
      kind: "database",
      database: databaseName,
    });
    const database = findSnapshotDatabase(state, databaseName);
    if (!database) {
      return this.pendingStateNodes(element, state, `Loading ${databaseName}…`);
    }

    const schemas = database.schemas;
    if (
      this.shouldFlattenSchemaLevel(element.connectionId, databaseName, schemas)
    ) {
      const schemaState = this.getSchemaState(element, {
        kind: "schema",
        database: databaseName,
        schema: schemas[0].name,
      });
      const schema = findSnapshotSchema(
        schemaState,
        databaseName,
        schemas[0].name,
      );
      return this.appendStateNodes(
        element,
        // Until the names arrive, the empty catalog entry would read "0 items".
        !schema && schemaState.status === "loading"
          ? []
          : this.categoryNodes(
              element.connectionId,
              databaseName,
              schema ?? schemas[0],
            ),
        state.status === "error" ? state : schemaState,
        `Loading ${databaseName}…`,
      );
    }

    return this.appendStateNodes(
      element,
      schemas.map((schema) =>
        this.makeSchemaNode(element.connectionId, databaseName, schema.name),
      ),
      state,
      `Loading ${databaseName}…`,
    );
  }

  private schemaChildNodes(
    element: RapiDBNode,
    nodes: (
      schema: SchemaSnapshotSchemaEntry,
      databaseName: string,
      schemaName: string,
    ) => RapiDBNode[],
  ): RapiDBNode[] {
    const databaseName = element.database;
    const schemaName = element.schema;
    if (!databaseName || !schemaName) {
      return [];
    }

    const state = this.getSchemaState(element, {
      kind: "schema",
      database: databaseName,
      schema: schemaName,
    });
    const schema = findSnapshotSchema(state, databaseName, schemaName);
    if (!schema) {
      return this.pendingStateNodes(element, state, `Loading ${schemaName}…`);
    }

    return this.appendStateNodes(
      element,
      nodes(schema, databaseName, schemaName),
      state,
      `Loading ${schemaName}…`,
    );
  }

  private async getSchemaChildren(element: RapiDBNode): Promise<RapiDBNode[]> {
    return this.schemaChildNodes(element, (schema, databaseName) =>
      this.categoryNodes(element.connectionId, databaseName, schema),
    );
  }

  private async getCategoryChildren(
    element: RapiDBNode,
    kind: CategoryKind,
  ): Promise<RapiDBNode[]> {
    return this.schemaChildNodes(
      element,
      (schema, databaseName, schemaName) => {
        const type = this.getConnectionType(element.connectionId);
        const manifest = this.getEntityManifest(element.connectionId);
        const key = element.id;
        const cached = key
          ? this._objectNodes.get(schema)?.get(key)
          : undefined;
        if (cached && cached.type === type && cached.manifest === manifest) {
          return cached.nodes.slice();
        }
        this.forgetMissingSections(
          element.connectionId,
          databaseName,
          schemaName,
          schema,
        );
        const filteredObjects = schema.objects.filter((object) =>
          this.objectMatchesCategory(kind, object, type),
        );

        element.description = `(${filteredObjects.length})`;

        const includeSchema = this.hasSchemaConcept(element.connectionId);
        const objectNodes = filteredObjects.map((object) =>
          this.makeObjectNode(
            object.type,
            element.connectionId,
            databaseName,
            schemaName,
            object.name,
            object.routineIdentity,
            manifest,
            type,
            includeSchema,
          ),
        );
        if (schema.objectsTruncated && filteredObjects.length > 0) {
          objectNodes.unshift(this.makeTruncatedObjectsNode(element));
        }
        if (key && Object.isFrozen(schema) && Object.isFrozen(schema.objects)) {
          const categories = this._objectNodes.get(schema) ?? new Map();
          categories.set(key, { type, manifest, nodes: objectNodes.slice() });
          this._objectNodes.set(schema, categories);
        }
        return objectNodes;
      },
    );
  }

  /** Drops remembered sections of tables a complete object list no longer has. */
  private forgetMissingSections(
    connectionId: string,
    database: string,
    schemaName: string,
    schema: SchemaSnapshotSchemaEntry,
  ): void {
    const sections = this._expandedSections.get(connectionId);
    if (!sections?.size || schema.objectsTruncated) return;
    for (const [id, table] of sections) {
      if (
        table.database === database &&
        table.schema === schemaName &&
        !schema.objects.some(
          (object) =>
            object.name === table.table && object.type === table.objectKind,
        )
      )
        sections.delete(id);
    }
  }

  private isOraclePackageRoutine(
    object: Pick<
      SchemaSnapshotSchemaEntry["objects"][number],
      "routineIdentity"
    >,
  ): boolean {
    return (
      typeof object.routineIdentity === "string" &&
      object.routineIdentity.toLowerCase().startsWith("oracle:package")
    );
  }

  private objectMatchesCategory(
    kind: CategoryKind,
    object: SchemaSnapshotSchemaEntry["objects"][number],
    connectionType: ConnectionConfig["type"] | undefined,
  ): boolean {
    if (!CATEGORY_TYPES[kind].includes(object.type)) {
      return false;
    }

    if (connectionType !== "oracle") {
      return kind !== "category_packages";
    }

    if (kind === "category_packages") {
      return this.isOraclePackageRoutine(object);
    }

    if (kind === "category_procedures") {
      return !this.isOraclePackageRoutine(object);
    }

    return true;
  }

  private async getTableChildren(element: RapiDBNode): Promise<RapiDBNode[]> {
    const request = this.toTableDetailRequest(element);
    if (!request) {
      return [];
    }

    this.connectionManager.ensureTableDetailLoading(request);
    const state = this.connectionManager.getTableDetailState(request);
    if (state.status === "loading") this._loadingTables.set(element, request);
    else this._loadingTables.delete(element);

    return (
      this.pendingDetailNodes(element, state, () =>
        this.getObjectDisplayName(request.connectionId, request.table),
      ) ??
      this.makeTableSectionNodes(
        request,
        state,
        this.getEntityManifest(request.connectionId),
      )
    );
  }

  private async getTableSectionChildren(
    element: RapiDBNode,
  ): Promise<RapiDBNode[]> {
    const request = this.toTableDetailRequest(element);
    if (!request || !element.section) {
      return [];
    }

    const manifest = this.getEntityManifest(request.connectionId);
    const availability = resolveDriverTableSectionAvailability(
      manifest,
      request.objectKind,
      element.section,
    );
    if (availability === "not_applicable") {
      return [];
    }

    this.connectionManager.ensureTableDetailLoading(request);
    const state = this.connectionManager.getTableDetailState(request);
    const section = element.section;
    const pending =
      this.pendingDetailNodes(element, state, () =>
        this.getObjectDisplayName(request.connectionId, request.table),
      ) ??
      this.pendingDetailNodes(
        element,
        state.snapshot[section],
        () => TABLE_SECTION_LABELS[section],
      );
    if (pending) {
      return pending;
    }

    switch (section) {
      case "columns":
        return state.snapshot.columns.items.map((column) =>
          this.makeColumnDetailNode(request, column),
        );
      case "constraints":
        return state.snapshot.constraints.items.map((constraint) =>
          this.makeConstraintDetailNode(request, constraint),
        );
      case "indexes":
        return state.snapshot.indexes.items.map((index) =>
          this.makeIndexDetailNode(request, index),
        );
      case "triggers":
        return state.snapshot.triggers.items.map((trigger) =>
          this.makeTriggerDetailNode(request, trigger),
        );
    }
  }

  private getSchemaState(
    node: RapiDBNode,
    scope?: ExplorerSchemaScope,
  ): SchemaSnapshotState {
    const { connectionId } = node;
    if (scope)
      this.connectionManager.ensureSchemaScopeLoading(connectionId, scope);
    const state = this.connectionManager.getSchemaSnapshotState(
      connectionId,
      scope,
    );
    if (!this.isCategoryKind(node.kind)) {
      const scopes = this._renderedScopes.get(node) ?? [];
      scopes.push({ scope, state });
      this._renderedScopes.set(node, scopes);
    }
    return state;
  }

  private appendStateNodes(
    parent: RapiDBNode,
    nodes: RapiDBNode[],
    state: SchemaSnapshotState,
    loadingLabel: string,
  ): RapiDBNode[] {
    if (state.status === "loading") {
      return nodes.length > 0
        ? nodes
        : [this.makeLoadingNode(parent, loadingLabel)];
    }

    if (state.status === "error") {
      return [...nodes, ...this.makeErrorNodes(parent, state.error)];
    }

    return nodes;
  }

  private pendingDetailNodes(
    parent: RapiDBNode,
    state: { status: string; error?: string },
    subject: () => string,
  ): RapiDBNode[] | undefined {
    if (state.status === "loading") {
      return [this.makeLoadingNode(parent, `Loading ${subject()}…`)];
    }

    if (state.status === "error") {
      return this.makeErrorNodes(
        parent,
        state.error ?? `Failed to load ${subject()}`,
      );
    }

    return undefined;
  }

  private pendingStateNodes(
    parent: RapiDBNode,
    state: SchemaSnapshotState,
    loadingLabel: string,
  ): RapiDBNode[] {
    if (state.status === "error") {
      return this.makeErrorNodes(parent, state.error);
    }

    if (state.status === "loading") {
      return [this.makeLoadingNode(parent, loadingLabel)];
    }

    return [];
  }

  private isCategoryKind(kind: NodeKind): kind is CategoryKind {
    return kind in CATEGORY_TYPES;
  }

  private isTableSectionKind(kind: NodeKind): boolean {
    return (
      kind === "table_section_columns" ||
      kind === "table_section_constraints" ||
      kind === "table_section_indexes" ||
      kind === "table_section_triggers"
    );
  }

  private sortConnectionsByName(
    connections: ConnectionConfig[],
  ): ConnectionConfig[] {
    return connections
      .slice()
      .sort((left, right) => left.name.localeCompare(right.name));
  }

  private syncConnectionNodeCache(connections: ConnectionConfig[]): void {
    const liveConnectionIds = new Set(
      connections.map((connection) => connection.id),
    );
    for (const perConnection of [
      this._expandedConnectionRoots,
      this._connectionNodeGenerations,
    ]) {
      for (const connectionId of perConnection.keys()) {
        if (!liveConnectionIds.has(connectionId)) {
          perConnection.delete(connectionId);
        }
      }
    }
  }

  private makeDatabaseNode(
    connectionId: string,
    databaseName: string,
  ): RapiDBNode {
    const scope: ExplorerSchemaScope = {
      kind: "database",
      database: databaseName,
    };
    const collapsibleState = this.connectionManager.isSchemaScopeExpanded(
      connectionId,
      scope,
    )
      ? vscode.TreeItemCollapsibleState.Expanded
      : vscode.TreeItemCollapsibleState.Collapsed;

    const node = new RapiDBNode(
      databaseName,
      "database",
      collapsibleState,
      connectionId,
      databaseName,
    );
    node.tooltip =
      this.getConnectionType(connectionId) === "elasticsearch"
        ? "Indices"
        : `Database: ${databaseName}`;
    return node;
  }

  private makeSchemaNode(
    connectionId: string,
    databaseName: string,
    schemaName: string,
  ): RapiDBNode {
    const scope: ExplorerSchemaScope = {
      kind: "schema",
      database: databaseName,
      schema: schemaName,
    };
    const collapsibleState = this.connectionManager.isSchemaScopeExpanded(
      connectionId,
      scope,
    )
      ? vscode.TreeItemCollapsibleState.Expanded
      : vscode.TreeItemCollapsibleState.Collapsed;

    const node = new RapiDBNode(
      schemaName,
      "schema",
      collapsibleState,
      connectionId,
      databaseName,
      schemaName,
    );
    node.tooltip = this.hasSchemaConcept(connectionId)
      ? `Schema: ${schemaName}`
      : `Database: ${databaseName}`;
    return node;
  }

  private makeObjectNode(
    kind: DbObjectKind,
    connectionId: string,
    databaseName: string,
    schemaName: string,
    objectName: string,
    detailKey: string | undefined,
    manifest: DriverEntityManifest,
    connectionType: ConnectionConfig["type"] | undefined,
    includeSchema: boolean,
  ): RapiDBNode {
    const displayName =
      connectionType === "redis"
        ? redisKeyspaceDisplayName(objectName)
        : objectName;
    const isOraclePackage =
      connectionType === "oracle" &&
      this.isOraclePackageRoutine({ routineIdentity: detailKey });
    const dataObjectKind = isDataDbObjectKind(kind) ? kind : undefined;
    const collapsibleState =
      dataObjectKind &&
      this.supportsTableDetailSections(manifest, dataObjectKind)
        ? vscode.TreeItemCollapsibleState.Collapsed
        : vscode.TreeItemCollapsibleState.None;
    const node = new RapiDBNode(
      displayName,
      kind,
      collapsibleState,
      connectionId,
      databaseName,
      schemaName,
      objectName,
      undefined,
      undefined,
      detailKey,
      undefined,
      dataObjectKind,
    );
    const kindLabel = formatTooltipObjectKindLabel(
      isOraclePackage
        ? "package"
        : getDbObjectKindDisplayLabel(connectionType, kind),
    );
    node.tooltip =
      connectionType === "elasticsearch"
        ? `${kindLabel}: ${displayName}`
        : includeSchema
          ? `${kindLabel}: ${displayName}\nSchema: ${schemaName}\nDatabase: ${databaseName}`
          : `${kindLabel}: ${displayName}\nDatabase: ${databaseName}`;
    if (isOraclePackage) {
      node.iconPath = new vscode.ThemeIcon(ICON_MAP.category_packages);
      node.accessibilityInformation = { label: node.tooltip };
    }
    node.contextValue = composeOpenDdlAwareContextValue(
      kind,
      connectionType,
      manifest,
    );

    if (isDataDbObjectKind(kind)) {
      node.command = {
        command: "rapidb.openTableData",
        title: "Open Data",
        arguments: [node],
      };
    }

    return node;
  }

  private supportsTableDetailSections(
    manifest: DriverEntityManifest,
    kind: DataDbObjectKind,
  ): boolean {
    return TABLE_DETAIL_SECTIONS.some(
      (section) =>
        resolveDriverTableSectionAvailability(manifest, kind, section) ===
        "supported",
    );
  }

  private toTableDetailRequest(
    node: RapiDBNode,
  ): TableDetailRequest | undefined {
    const objectKind = isDataObjectNodeKind(node.kind)
      ? node.kind
      : node.dataObjectKind;
    const table = isDataObjectNodeKind(node.kind)
      ? node.objectName
      : node.parentTable;
    if (
      !node.connectionId ||
      !node.database ||
      !node.schema ||
      !table ||
      !objectKind
    ) {
      return undefined;
    }

    return {
      connectionId: node.connectionId,
      database: node.database,
      schema: node.schema,
      table,
      objectKind,
    };
  }

  private makeTableSectionNodes(
    request: TableDetailRequest,
    state: TableDetailState,
    manifest: DriverEntityManifest,
  ): RapiDBNode[] {
    return TABLE_DETAIL_SECTIONS.filter(
      (section) =>
        resolveDriverTableSectionAvailability(
          manifest,
          request.objectKind,
          section,
        ) === "supported",
    ).map((section) => {
      const sectionState = state.snapshot[section];
      const hasChildren =
        sectionState.status !== "loaded" ||
        sectionState.items.length > 0 ||
        Boolean(sectionState.error);
      const node = new RapiDBNode(
        TABLE_SECTION_LABELS[section],
        TABLE_SECTION_KIND_TO_NODE_KIND[section],
        hasChildren
          ? vscode.TreeItemCollapsibleState.Collapsed
          : vscode.TreeItemCollapsibleState.None,
        request.connectionId,
        request.database,
        request.schema,
        request.table,
        request.table,
        section,
        undefined,
        undefined,
        request.objectKind,
      );
      if (
        hasChildren &&
        node.id &&
        this._expandedSections.get(request.connectionId)?.has(node.id)
      ) {
        node.collapsibleState = vscode.TreeItemCollapsibleState.Expanded;
      }
      node.description = this.describeTableSection(sectionState);
      node.tooltip = this.hasSchemaConcept(request.connectionId)
        ? `${TABLE_SECTION_LABELS[section]} for ${request.schema}.${this.getObjectDisplayName(request.connectionId, request.table)}`
        : `${TABLE_SECTION_LABELS[section]} for ${this.getObjectDisplayName(request.connectionId, request.table)}`;
      return node;
    });
  }

  private describeTableSection(
    state: TableDetailState["snapshot"][TableDetailSectionKind],
  ): string {
    if (state.status === "error") {
      return "error";
    }

    return `(${state.items.length})`;
  }

  private makeColumnDetailNode(
    request: TableDetailRequest,
    column: ColumnTypeMeta,
  ): RapiDBNode {
    const description = formatColumnDetailDescription(column);
    const keyRoleDescription = column.isPrimaryKey
      ? formatPrimaryKeyRoleLabel(column.primaryKeyRole)
      : undefined;
    const node = new RapiDBNode(
      column.name,
      "table_detail_column",
      vscode.TreeItemCollapsibleState.None,
      request.connectionId,
      request.database,
      request.schema,
      column.name,
      request.table,
      "columns",
      column.name,
      undefined,
      request.objectKind,
    );
    if (column.isPrimaryKey) {
      node.iconPath = new vscode.ThemeIcon(
        "key",
        column.primaryKeyRole === "sort"
          ? SORT_KEY_ICON_COLOR
          : PRIMARY_KEY_ICON_COLOR,
      );
    } else if (column.isForeignKey) {
      node.iconPath = new vscode.ThemeIcon("key");
    }
    node.description = keyRoleDescription
      ? `${description} - ${keyRoleDescription.toLowerCase()}`
      : description;
    node.tooltip = formatColumnDetailTooltip(column);
    return node;
  }

  private makeConstraintDetailNode(
    request: TableDetailRequest,
    constraint: TableConstraintMeta,
  ): RapiDBNode {
    const parts = [
      this.formatConstraintKind(constraint.kind),
      constraint.columns.length > 0 ? constraint.columns.join(", ") : undefined,
      constraint.referencedTable
        ? `references ${(constraint.referencedSchema ? `${constraint.referencedSchema}.` : "") + constraint.referencedTable}${constraint.referencedColumns?.length ? ` ${constraint.referencedColumns.join(", ")}` : ""}`
        : undefined,
      constraint.checkExpression
        ? `check: ${constraint.checkExpression}`
        : undefined,
    ].filter((value): value is string => Boolean(value));
    const node = new RapiDBNode(
      constraint.name,
      "table_detail_constraint",
      vscode.TreeItemCollapsibleState.None,
      request.connectionId,
      request.database,
      request.schema,
      constraint.name,
      request.table,
      "constraints",
      constraint.name,
      undefined,
      request.objectKind,
      constraint.kind,
    );
    node.contextValue = this.composeContextValue(
      "table_detail_constraint",
      request.connectionId,
    );
    node.description = parts.join(" - ");
    node.tooltip = this.makeDetailTooltip(constraint.name, node.description);
    return node;
  }

  private makeIndexDetailNode(
    request: TableDetailRequest,
    index: IndexMeta,
  ): RapiDBNode {
    const flags = [
      index.primary ? "primary" : undefined,
      index.unique ? "unique" : undefined,
      index.partial ? "partial" : undefined,
      index.expression ? "expression" : undefined,
    ].filter((value): value is string => Boolean(value));
    const descriptionParts = [
      flags.length > 0 ? flags.join(", ") : undefined,
      index.columns.join(", "),
    ].filter((value): value is string => Boolean(value));
    const node = new RapiDBNode(
      index.name,
      "table_detail_index",
      vscode.TreeItemCollapsibleState.None,
      request.connectionId,
      request.database,
      request.schema,
      index.name,
      request.table,
      "indexes",
      index.name,
      index.ddlSupport,
      request.objectKind,
    );
    node.contextValue = this.composeContextValue(
      "table_detail_index",
      request.connectionId,
      { indexDdlSupport: index.ddlSupport },
    );
    node.description = descriptionParts.join(" - ");
    node.tooltip = this.makeDetailTooltip(index.name, node.description);
    return node;
  }

  private makeTriggerDetailNode(
    request: TableDetailRequest,
    trigger: TriggerMeta,
  ): RapiDBNode {
    const detail = [
      `${trigger.timing} ${trigger.events.join(", ")}`,
      trigger.enabled === false ? "disabled" : undefined,
    ].filter((value): value is string => Boolean(value));
    const node = new RapiDBNode(
      trigger.name,
      "table_detail_trigger",
      vscode.TreeItemCollapsibleState.None,
      request.connectionId,
      request.database,
      request.schema,
      trigger.name,
      request.table,
      "triggers",
      trigger.name,
      undefined,
      request.objectKind,
    );
    node.contextValue = this.composeContextValue(
      "table_detail_trigger",
      request.connectionId,
    );
    node.description = detail.join(", ");
    node.tooltip = this.makeDetailTooltip(trigger.name, node.description);
    return node;
  }

  private composeContextValue(
    kind: OpenDdlNodeKind,
    connectionId: string,
    hints?: OpenDdlSupportHints,
  ): string {
    const connectionType = this.getConnectionType(connectionId);
    return composeOpenDdlAwareContextValue(
      kind,
      connectionType,
      this.getEntityManifest(connectionId),
      hints,
    );
  }

  private getConnectionType(
    connectionId: string,
  ): ConnectionConfig["type"] | undefined {
    const directMatch = this.connectionManager.getConnection(connectionId);
    if (directMatch?.type) {
      return directMatch.type;
    }

    return this.connectionManager
      .getConnections()
      .find((connection) => connection.id === connectionId)?.type;
  }

  private getObjectDisplayName(connectionId: string, name: string): string {
    return this.getConnectionType(connectionId) === "redis"
      ? redisKeyspaceDisplayName(name)
      : name;
  }

  private makeDetailTooltip(name: string, description?: string): string {
    return description ? `${name} ${description}` : name;
  }

  private formatConstraintKind(kind: TableConstraintMeta["kind"]): string {
    return kind.replace(/_/g, " ");
  }

  private makeErrorNodes(
    parent: RapiDBNode,
    message = "Failed to load schema",
  ): RapiDBNode[] {
    return [this.makeError(parent, message)];
  }

  private makeStatusNode(
    parent: RapiDBNode,
    label: string,
    kind: "status_loading" | "status_info" | "status_error",
  ): RapiDBNode {
    return new RapiDBNode(
      label,
      kind,
      vscode.TreeItemCollapsibleState.None,
      parent.connectionId,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      parent.id,
    );
  }

  private makeLoadingNode(parent: RapiDBNode, label: string): RapiDBNode {
    const node = this.makeStatusNode(parent, label, "status_loading");
    node.contextValue = "_status";
    node.tooltip = label;
    return node;
  }

  private makeTruncatedObjectsNode(parent: RapiDBNode): RapiDBNode {
    const isRedis = this.getConnectionType(parent.connectionId) === "redis";
    const label = isRedis
      ? `Showing prefixes from the first ${REDIS_READ_BUDGET.maxScanKeys.toLocaleString("en-US")} keys — some may be missing`
      : "Object list is incomplete";
    const node = this.makeStatusNode(parent, label, "status_info");
    node.contextValue = "_status";
    node.tooltip = isRedis
      ? `Key prefix discovery stopped after ${REDIS_READ_BUDGET.maxScanKeys.toLocaleString("en-US")} keys, so some prefixes may be missing. Open "All keys" to browse the full keyspace.`
      : "Object discovery stopped early; some objects may be missing.";
    return node;
  }

  private makeFolderNode(folderName: string): RapiDBNode {
    const conns = this.connectionManager
      .getConnections()
      .filter((c) => c.folder?.trim() === folderName);
    const node = new RapiDBNode(
      folderName,
      "folder",
      vscode.TreeItemCollapsibleState.Collapsed,
      "",
      undefined,
      undefined,
      folderName,
    );
    node.description = `${conns.length} connection${conns.length !== 1 ? "s" : ""}`;
    node.tooltip = `Folder: ${folderName} (${conns.length} connection${conns.length !== 1 ? "s" : ""})`;

    node.iconPath = new vscode.ThemeIcon("folder");
    return node;
  }

  private connectionNodeKind(connectionId: string): NodeKind {
    if (this.connectionManager.isConnected(connectionId)) {
      return "connectionNode_connected";
    }
    return this.connectionManager.isConnecting(connectionId)
      ? "connectionNode_connecting"
      : "connectionNode_disconnected";
  }

  private makeConnectionNode(config: ConnectionConfig): RapiDBNode {
    const node = this.buildConnectionNode(config);
    this._connectionNodes.set(config.id, node);
    return node;
  }

  private buildConnectionNode(config: ConnectionConfig): RapiDBNode {
    const kind = this.connectionNodeKind(config.id);
    const connected = kind === "connectionNode_connected";
    const connecting = kind === "connectionNode_connecting";

    const node = new RapiDBNode(
      config.name,
      kind,
      this._expandedConnectionRoots.has(config.id)
        ? vscode.TreeItemCollapsibleState.Expanded
        : vscode.TreeItemCollapsibleState.Collapsed,
      config.id,
    );
    const generation = this._connectionNodeGenerations.get(config.id);
    if (generation) {
      node.id = `${node.id}#${generation}`;
    }

    node.description = config.type;
    if (connected) {
      node.accessibilityInformation = {
        label: `${config.name}, ${config.type}, connected`,
      };
    }

    if (config.color && kind !== "connectionNode_connecting") {
      const iconUri = getColoredServerIconUri(
        this.iconStorageDir,
        config.color,
        connected,
      );
      if (iconUri) {
        node.iconPath = { light: iconUri, dark: iconUri };
      }
    }
    node.tooltip = this.buildConnectionTooltip(config);

    if (!connected && !connecting) {
      node.command = {
        command: "rapidb.connect",
        title: "Connect",
        arguments: [node],
      };
    }

    return node;
  }

  private mcpAccessLabel(
    config: ConnectionConfig,
  ): "read-only" | "read-write" | undefined {
    const manager = this.connectionManager;
    if (!manager.isConnectionExposedToMcp(config)) return undefined;
    return manager.isConnectionWritableByMcp(config)
      ? "read-write"
      : "read-only";
  }

  private buildConnectionTooltip(
    config: ConnectionConfig,
  ): vscode.MarkdownString {
    const mcpAccess = this.mcpAccessLabel(config);
    return new vscode.MarkdownString(
      [
        `**${config.name}**`,
        "",
        ...this.connectionTooltipDetails(config),
        ...(mcpAccess ? [`MCP: \`${mcpAccess}\``] : []),
      ].join("\n\n"),
    );
  }

  private tooltipSafeUri(value: string | undefined): string | undefined {
    if (value === undefined) return undefined;
    try {
      return sanitizeCredentialBearingUri(value) ?? value;
    } catch {
      return "—";
    }
  }

  private connectionTooltipDetails(config: ConnectionConfig): string[] {
    if (config.type === "sqlite") {
      const sqliteAccess = config.readOnly ? "read-only" : "read-write";
      return [
        "Type: `sqlite`",
        `File: \`${config.filePath ?? "—"}\``,
        `Access: \`${sqliteAccess}\``,
      ];
    }

    if (config.type === "elasticsearch") {
      const authMode = config.username
        ? "basic"
        : config.apiKey
          ? "api key"
          : "none";
      const endpoint =
        this.tooltipSafeUri(config.connectionUri ?? config.endpoint) ??
        (config.host
          ? `${isConnectionTlsEnabled(resolveConnectionTlsMode(config)) ? "https" : "http"}://${config.host}${config.port ? `:${config.port}` : ""}`
          : "—");
      return [
        "Type: `elasticsearch`",
        `Endpoint: \`${endpoint}\``,
        `Cloud ID: \`${config.cloudId ?? "—"}\``,
        `Auth: \`${authMode}\``,
      ];
    }

    const tlsMode = resolveConnectionTlsMode(config);
    const sslStatus = isConnectionTlsEnabled(tlsMode)
      ? tlsMode !== "requireTrustServerCertificate"
        ? "enabled"
        : "enabled (allow self-signed)"
      : "disabled";
    const databaseLine =
      config.type === "oracle"
        ? `Service Name: \`${config.serviceName ?? "—"}\``
        : `Database: \`${config.database ?? "—"}\``;
    return [
      `Type: \`${config.type}\``,
      `Host: \`${config.host ?? "—"}\``,
      `Port: \`${config.port ?? "—"}\``,
      databaseLine,
      `User: \`${config.username ?? "—"}\``,
      `SSL: \`${sslStatus}\``,
    ];
  }

  private firstSchemaCategoryNodes(
    connectionId: string,
    state: SchemaSnapshotState,
  ): RapiDBNode[] {
    const database = state.snapshot.databases[0];
    const schema = database?.schemas[0];
    return database && schema
      ? this.categoryNodes(connectionId, database.name, schema)
      : [];
  }

  private categoryNodes(
    connectionId: string,
    database: string,
    schema: SchemaSnapshotSchemaEntry,
  ): RapiDBNode[] {
    const manifest = this.getEntityManifest(connectionId);
    const connectionType = this.getConnectionType(connectionId);
    const supportedKinds = new Set(manifest.dbObjectKinds);
    const visibleCategoryIds = EXPLORER_CATEGORY_ORDER.filter((categoryId) =>
      EXPLORER_CATEGORY_CONFIG[categoryId].objectKinds.some((kind) =>
        supportedKinds.has(kind),
      ),
    );
    const categoryKinds: CategoryKind[] = visibleCategoryIds.map(
      (categoryId) => CATEGORY_NODE_KIND_BY_ID[categoryId],
    );
    if (
      connectionType === "oracle" &&
      supportedKinds.has("procedure") &&
      !categoryKinds.includes("category_packages")
    ) {
      const proceduresIndex = categoryKinds.indexOf("category_procedures");
      const insertAt = proceduresIndex >= 0 ? proceduresIndex + 1 : 0;
      categoryKinds.splice(insertAt, 0, "category_packages");
    }

    const counts = new Map<CategoryKind, number>();

    for (const categoryKind of categoryKinds) {
      counts.set(
        categoryKind,
        schema.objects.filter((object) =>
          this.objectMatchesCategory(categoryKind, object, connectionType),
        ).length,
      );
    }

    return categoryKinds.map((categoryKind) => {
      const categoryLabel =
        categoryKind === "category_packages"
          ? "Packages"
          : getDbObjectKindCategoryLabel(
              connectionType,
              EXPLORER_CATEGORY_ORDER.find(
                (categoryId) =>
                  CATEGORY_NODE_KIND_BY_ID[categoryId] === categoryKind,
              ) ?? "tables",
            );
      const count = counts.get(categoryKind) ?? 0;
      const hasItems = count > 0;
      const node = new RapiDBNode(
        categoryLabel,
        categoryKind,

        hasItems
          ? vscode.TreeItemCollapsibleState.Collapsed
          : vscode.TreeItemCollapsibleState.None,
        connectionId,
        database,
        schema.name,
      );
      node.description = `(${count})`;
      if (connectionType === "elasticsearch") {
        node.tooltip = `${categoryLabel} - ${count} item${count !== 1 ? "s" : ""}`;
        return node;
      }

      const scopeLabel = this.hasSchemaConcept(connectionId)
        ? `${schema.name ? `${schema.name}.` : ""}${database}`
        : database;
      node.tooltip = `${categoryLabel} in ${scopeLabel} - ${count} item${count !== 1 ? "s" : ""}`;
      return node;
    });
  }

  private shouldFlattenConnectionLevel(
    connectionId: string,
    state: SchemaSnapshotState,
  ): boolean {
    if (this.getConnectionType(connectionId) !== "elasticsearch") {
      return false;
    }

    if (state.snapshot.databases.length !== 1) {
      return false;
    }

    return state.snapshot.databases[0]?.schemas.length === 1;
  }

  private shouldFlattenSchemaLevel(
    connectionId: string,
    databaseName: string,
    schemas: readonly SchemaSnapshotSchemaEntry[],
  ): boolean {
    if (schemas.length !== 1) {
      return false;
    }

    const connectionType = this.getConnectionType(connectionId);
    if (this.isSchemaLessConnectionType(connectionType)) {
      return true;
    }

    if (connectionType === "elasticsearch") {
      return false;
    }

    return schemas[0]?.name === databaseName;
  }

  private hasSchemaConcept(connectionId: string): boolean {
    const connectionType = this.getConnectionType(connectionId);
    return (
      !this.isSchemaLessConnectionType(connectionType) &&
      connectionType !== "elasticsearch"
    );
  }

  private isSchemaLessConnectionType(
    connectionType: string | undefined,
  ): boolean {
    return connectionType
      ? SCHEMA_LESS_CONNECTION_TYPES.has(connectionType)
      : false;
  }

  private getEntityManifest(connectionId: string): DriverEntityManifest {
    return this.connectionManager.getDriverEntityManifest(connectionId);
  }

  private makeError(parent: RapiDBNode, message: string): RapiDBNode {
    const node = this.makeStatusNode(parent, message, "status_error");
    node.iconPath = new vscode.ThemeIcon(
      "error",
      new vscode.ThemeColor("notificationsErrorIcon.foreground"),
    );
    node.contextValue = "_error";
    node.tooltip = `Error: ${message}`;
    return node;
  }
}
