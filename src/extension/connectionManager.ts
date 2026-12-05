import { randomUUID } from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { isDeepStrictEqual } from "node:util";
import * as vscode from "vscode";
import {
  type ConnectionsSource,
  connectionRequestsMcpAccess,
  connectionRequestsMcpWrites,
  hasAwsCredentialMaterial,
  isConnectionTlsEnabled,
  resolveAwsCredentialMode,
  resolveConnectionTlsMode,
} from "../shared/connectionConfig";
import { resolveMongoRemoteTarget } from "../shared/mongoConnection";
import { resolveMongoDatabaseName } from "../shared/mongoDatabase";
import {
  type QueryDatabaseScope,
  queryDatabaseFields,
} from "../shared/queryDatabaseTarget";
import { getConfiguredRedisDatabaseName } from "../shared/redisDatabase";
import { resolveUrlRemoteTarget } from "../shared/urlRemoteTarget";
import {
  type ConnectionSavePrecondition,
  connectionEditStatesMatch,
  inspectConnectionEditState,
  preserveTrustedSshFingerprint,
  usesStoredCredentials,
} from "./connectionEditState";
import type {
  BookmarkEntry,
  ConnectAttempt,
  ConnectionConfig,
  ConnectionConnectIntent,
  ConnectionManagerLifecycleApi,
  DriverCapabilitiesApi,
  DriverMetadataApi,
  ExplorerSchemaScope,
  HistoryEntry,
  QueryEditorPresentationApi,
  RefreshSchemaRequest,
  SchemaLoadStatus,
  SchemaObjectEntry,
  SchemaScopeKey,
  SchemaSnapshot,
  SchemaSnapshotDatabaseEntry,
  SchemaSnapshotObjectEntry,
  SchemaSnapshotSchemaEntry,
  SchemaSnapshotState,
  ScopeAwareConnectionManagerApi,
  ScopedSchemaCacheEntry,
  ScopedSchemaFragment,
  TableDetailRequest,
  TableDetailState,
  TableStructureSnapshot,
  TestConnectionResult,
} from "./connectionManagerModels";
import {
  bindDynamoDBSshTarget,
  type ConnectionManagerStore,
  canonicalizeOracleServiceName,
  connectionSessionKey,
  connectionSessionSettings,
  type DynamoDBTargetRecord,
  dynamoDBSessionKey,
  sanitizeConnectionSessionConfig,
  VSCodeConnectionManagerStore,
} from "./connectionManagerStore";
import {
  assertConnectionSecretBinding,
  bindConnectionSecret,
  ConnectionSecretBindingError,
  connectionSecretTarget,
  credentialBearingUriChanged,
  isUnboundLegacyConnectionSecret,
  sameConnectionTofuPin,
} from "./connectionSecretBinding";
import {
  type ConnectionSecretClearOptions,
  getAmbiguousCredentialBearingUriFields,
  hasPersistedConnectionConfigChanges,
  omitAmbiguousCredentialBearingUris,
  resolveStoredCredentialBearingUri,
  sanitizeConnectionConfigForResponse,
  sanitizePersistedConnectionConfig,
  serializeConnectionSecretsForConfig,
  serializeConnectionSecretsForStoredConfig,
  shouldForceSecretStorage,
  shouldKeepHandWrittenSecretsInSettings,
} from "./connectionSecrets";
import {
  parseStoredConnectionSecrets,
  readConnectionCredentialRevision,
  withConnectionCredentialRevision,
} from "./connectionSecretsData";
import { DynamoDBDriver } from "./dbDrivers/dynamodb";
import {
  buildDynamoDBClientConfig,
  resolveDynamoDBSshEndpoint,
} from "./dbDrivers/dynamodbConnection";
import { DynamoDBTargetChangedError } from "./dbDrivers/dynamodbTarget";
import { ElasticsearchDriver } from "./dbDrivers/elasticsearch";
import { MongoDBDriver } from "./dbDrivers/mongodb";
import { MSSQLDriver } from "./dbDrivers/mssql";
import { MySQLDriver } from "./dbDrivers/mysql";
import { OracleDriver } from "./dbDrivers/oracle";
import { PostgresDriver } from "./dbDrivers/postgres";
import { RedisDriver } from "./dbDrivers/redis";
import { SQLiteDriver } from "./dbDrivers/sqlite";
import { sqliteFileIdentity } from "./dbDrivers/sqliteFileIdentity";
import { createTimeoutAwareDriver } from "./dbDrivers/timeout";
import {
  DEFAULT_DRIVER_ENTITY_MANIFEST,
  type DriverCapabilities,
  type DriverEntityManifest,
  type DriverStaticMetadata,
  type IDBDriver,
} from "./dbDrivers/types";
import type { DriverConnectionConfig } from "./driverRuntimeConfig";
import {
  type DatabaseLoadMode,
  type DatabaseScopeLoadResult,
  loadConnectionRootCatalog,
  loadDatabaseScope,
  loadSchemaScope,
  loadTableDetail,
  PartialSchemaLoadError,
} from "./schema/schemaLoaders";
import { ConnectionValidationService } from "./services/connectionValidationService";
import { resolvePostgresPort } from "./services/postgresPort";
import {
  type ConnectionSshSettings,
  createSshRuntime,
  normalizeSshFingerprintSha256,
  type SshRuntime,
  type SshRuntimeRequest,
} from "./services/sshRuntime";
import { runAbortableFilesystemOperation } from "./utils/abortableFilesystem";
import { redactDiagnosticValue } from "./utils/diagnosticRedaction";
import { normalizeUnknownError } from "./utils/errorHandling";
import { logger } from "./utils/logger";

export type {
  BookmarkEntry,
  ConnectAttempt,
  ConnectionConfig,
  ConnectionConnectIntent,
  ExplorerSchemaScope,
  HistoryEntry,
  SchemaSnapshot,
  ScopeAwareConnectionManagerApi,
} from "./connectionManagerModels";

interface InternalScopedSchemaCacheEntry extends ScopedSchemaCacheEntry {
  loading: Promise<void> | null;
  retainOnCollapse: boolean;
  fullyLoaded: boolean;
  tableDetails: Map<string, InternalTableDetailCacheEntry>;
}

interface InternalTableDetailCacheEntry extends TableDetailState {
  generation: number;
  loading: Promise<void> | null;
  waitingForSchema: Promise<void> | null;
}

interface ConnectionSchemaCacheEntry extends SchemaSnapshotState {
  loading: Promise<void> | null;
  generation: number;
  defaultDatabaseName: string;
  scopes: Map<SchemaScopeKey, InternalScopedSchemaCacheEntry>;
  expandedScopeKeys: Set<SchemaScopeKey>;
}

const CONNECTION_ROOT_SCOPE: ExplorerSchemaScope = { kind: "connectionRoot" };
const SECRET_STORAGE_READ_HINT =
  "Secret Storage could not be read; saved credentials were not used. Unlock your keychain and retry.";

function connectionSessionChanged(
  previous: ConnectionConfig,
  next: ConnectionConfig,
): boolean {
  const before = connectionSessionSettings(previous);
  const after = connectionSessionSettings(next);
  if (isDeepStrictEqual(before, after)) return false;
  if (next.useSecretStorage !== true) return true;
  try {
    const sanitizedPrevious = sanitizeConnectionSessionConfig(previous);
    const sanitizedAfter = connectionSessionSettings(
      sanitizeConnectionSessionConfig(next),
    );
    if (
      previous.useSecretStorage === true &&
      hasPersistedConnectionConfigChanges(
        sanitizePersistedConnectionConfig(previous),
        previous,
      )
    ) {
      // Moving credentials already present inline into Secret Storage may
      // add a link without moving the connection or changing its auth.
      sanitizedPrevious.secretStorageProfile = next.secretStorageProfile;
    }
    return !(
      isDeepStrictEqual(after, sanitizedAfter) &&
      isDeepStrictEqual(
        connectionSessionSettings(sanitizedPrevious),
        sanitizedAfter,
      )
    );
  } catch {
    return true;
  }
}

function samePersistedConnection(
  previous: ConnectionConfig,
  next: ConnectionConfig,
): boolean {
  return isDeepStrictEqual(
    JSON.parse(JSON.stringify(previous)),
    JSON.parse(JSON.stringify(next)),
  );
}

export function createConnectionRootSchemaScope(): ExplorerSchemaScope {
  return { kind: "connectionRoot" };
}

export function getExplorerSchemaScopeKey(
  scope: ExplorerSchemaScope,
): SchemaScopeKey {
  switch (scope.kind) {
    case "connectionRoot":
      return "connectionRoot";
    case "database":
      return `database:${encodeURIComponent(scope.database)}`;
    case "schema":
      return `schema:${encodeURIComponent(scope.database)}:${encodeURIComponent(scope.schema)}`;
  }
}

function parseExplorerSchemaScopeKey(
  key: SchemaScopeKey,
): ExplorerSchemaScope | undefined {
  if (key === "connectionRoot") {
    return createConnectionRootSchemaScope();
  }

  if (key.startsWith("database:")) {
    return {
      kind: "database",
      database: decodeURIComponent(key.slice("database:".length)),
    };
  }

  if (key.startsWith("schema:")) {
    const encodedParts = key.slice("schema:".length).split(":");
    if (encodedParts.length !== 2) {
      return undefined;
    }

    return {
      kind: "schema",
      database: decodeURIComponent(encodedParts[0]),
      schema: decodeURIComponent(encodedParts[1]),
    };
  }

  return undefined;
}

function isConnectionRootScope(scope?: ExplorerSchemaScope): boolean {
  return !scope || scope.kind === "connectionRoot";
}

function resolveDriverEntityManifest(
  driver: IDBDriver | undefined,
): DriverEntityManifest {
  return driver?.getEntityManifest?.() ?? DEFAULT_DRIVER_ENTITY_MANIFEST;
}

function resolveDriverCapabilities(
  driver: IDBDriver | undefined,
): DriverCapabilities | undefined {
  return driver?.getCapabilities?.();
}

function createEmptySchemaSnapshot(): SchemaSnapshot {
  return { databases: [] };
}

function createSchemaSnapshotState(
  snapshot: SchemaSnapshot,
  status: SchemaLoadStatus,
  isPartial: boolean,
  error?: string,
): SchemaSnapshotState {
  if (error) {
    return {
      snapshot,
      status,
      isPartial,
      error,
    };
  }

  return {
    snapshot,
    status,
    isPartial,
  };
}

function createEmptySchemaSnapshotState(): SchemaSnapshotState {
  return createSchemaSnapshotState(createEmptySchemaSnapshot(), "idle", false);
}

function createEmptyTableStructureSnapshot(): TableStructureSnapshot {
  return {
    columns: {
      status: "idle",
      items: [],
    },
    constraints: {
      status: "idle",
      items: [],
    },
    indexes: {
      status: "idle",
      items: [],
    },
    triggers: {
      status: "idle",
      items: [],
    },
  };
}

function createEmptyTableDetailState(
  request: TableDetailRequest,
): TableDetailState {
  return {
    request: { ...request },
    snapshot: createEmptyTableStructureSnapshot(),
    status: "idle",
    isPartial: false,
  };
}

function cloneTableStructureSnapshot(
  snapshot: TableStructureSnapshot,
): TableStructureSnapshot {
  return {
    columns: {
      status: snapshot.columns.status,
      items: snapshot.columns.items.map((column) => ({ ...column })),
      error: snapshot.columns.error,
    },
    constraints: {
      status: snapshot.constraints.status,
      items: snapshot.constraints.items.map((constraint) => ({
        ...constraint,
        columns: [...constraint.columns],
        referencedColumns: constraint.referencedColumns
          ? [...constraint.referencedColumns]
          : undefined,
      })),
      error: snapshot.constraints.error,
    },
    indexes: {
      status: snapshot.indexes.status,
      items: snapshot.indexes.items.map((index) => ({
        ...index,
        columns: [...index.columns],
      })),
      error: snapshot.indexes.error,
    },
    triggers: {
      status: snapshot.triggers.status,
      items: snapshot.triggers.items.map((trigger) => ({
        ...trigger,
        events: [...trigger.events],
      })),
      error: snapshot.triggers.error,
    },
  };
}

function cloneTableDetailState(state: TableDetailState): TableDetailState {
  return {
    request: { ...state.request },
    snapshot: cloneTableStructureSnapshot(state.snapshot),
    status: state.status,
    isPartial: state.isPartial,
    error: state.error,
  };
}

function createInternalTableDetailCacheEntry(
  request: TableDetailRequest,
  generation: number,
): InternalTableDetailCacheEntry {
  return {
    ...createEmptyTableDetailState(request),
    generation,
    loading: null,
    waitingForSchema: null,
  };
}

function getTableDetailCacheKey(
  request: Omit<TableDetailRequest, "connectionId">,
): string {
  return [request.database, request.schema, request.objectKind, request.table]
    .map((part) => encodeURIComponent(part))
    .join(":");
}

function cloneSchemaSnapshotObjectEntry(
  object: SchemaSnapshotObjectEntry,
): SchemaSnapshotObjectEntry {
  return {
    name: object.name,
    type: object.type,
    ...(object.routineIdentity
      ? { routineIdentity: object.routineIdentity }
      : {}),
    columns: object.columns.map((column) => ({
      name: column.name,
      type: column.type,
    })),
  };
}

function cloneSchemaSnapshotSchemaEntry(
  schema: SchemaSnapshotSchemaEntry,
): SchemaSnapshotSchemaEntry {
  return {
    name: schema.name,
    objects: schema.objects.map(cloneSchemaSnapshotObjectEntry),
    ...(schema.objectsTruncated ? { objectsTruncated: true } : {}),
  };
}

function cloneSchemaSnapshotDatabaseEntry(
  database: SchemaSnapshotDatabaseEntry,
): SchemaSnapshotDatabaseEntry {
  return {
    name: database.name,
    schemas: database.schemas.map(cloneSchemaSnapshotSchemaEntry),
  };
}

function cloneSchemaSnapshot(snapshot: SchemaSnapshot): SchemaSnapshot {
  return {
    databases: snapshot.databases.map(cloneSchemaSnapshotDatabaseEntry),
  };
}

function cloneExplorerSchemaScope(
  scope: ExplorerSchemaScope,
): ExplorerSchemaScope {
  switch (scope.kind) {
    case "connectionRoot":
      return createConnectionRootSchemaScope();
    case "database":
      return { kind: "database", database: scope.database };
    case "schema":
      return {
        kind: "schema",
        database: scope.database,
        schema: scope.schema,
      };
  }
}

function createScopeSnapshotForDatabase(
  database: SchemaSnapshotDatabaseEntry,
): SchemaSnapshot {
  return {
    databases: [database],
  };
}

function createScopeSnapshotForSchema(
  databaseName: string,
  schema: SchemaSnapshotSchemaEntry,
): SchemaSnapshot {
  return {
    databases: [
      {
        name: databaseName,
        schemas: [schema],
      },
    ],
  };
}

function createScopedSchemaCacheEntry(
  scope: ExplorerSchemaScope,
  generation: number,
  state: SchemaSnapshotState,
  fragment: ScopedSchemaFragment = {},
  retainOnCollapse = false,
): InternalScopedSchemaCacheEntry {
  return {
    ...createSchemaSnapshotState(
      cloneSchemaSnapshot(state.snapshot),
      state.status,
      state.isPartial,
      state.error,
    ),
    scope: cloneExplorerSchemaScope(scope),
    key: getExplorerSchemaScopeKey(scope),
    fragment,
    generation,
    loading: null,
    retainOnCollapse,
    fullyLoaded: false,
    tableDetails: new Map<string, InternalTableDetailCacheEntry>(),
  };
}

function createConnectionSchemaCacheEntry(
  generation: number,
  expandedScopeKeys: Set<SchemaScopeKey>,
  defaultDatabaseName: string,
): ConnectionSchemaCacheEntry {
  const state = createEmptySchemaSnapshotState();
  const rootScope = createConnectionRootSchemaScope();
  const scopes = new Map<SchemaScopeKey, InternalScopedSchemaCacheEntry>([
    [
      getExplorerSchemaScopeKey(rootScope),
      createScopedSchemaCacheEntry(rootScope, generation, state, {}, true),
    ],
  ]);

  return {
    ...state,
    loading: null,
    generation,
    defaultDatabaseName,
    scopes,
    expandedScopeKeys,
  };
}

function cloneSchemaSnapshotState(
  state: SchemaSnapshotState,
): SchemaSnapshotState {
  return createSchemaSnapshotState(
    cloneSchemaSnapshot(state.snapshot),
    state.status,
    state.isPartial,
    state.error,
  );
}

function getConfiguredDefaultDatabaseName(config: ConnectionConfig): string {
  if (config.type === "mongodb") {
    return resolveMongoDatabaseName(config);
  }

  if (config.type === "elasticsearch") {
    return "default";
  }

  if (config.type === "dynamodb") {
    return config.awsRegion || "default";
  }

  if (config.type === "oracle") {
    return config.serviceName || config.database || "";
  }

  if (config.type === "redis") {
    return getConfiguredRedisDatabaseName(config);
  }

  return (
    config.database || config.serviceName || (config.filePath ? "main" : "")
  );
}

function isDescendantScope(
  scope: ExplorerSchemaScope,
  ancestor: ExplorerSchemaScope,
): boolean {
  switch (ancestor.kind) {
    case "connectionRoot":
      return scope.kind !== "connectionRoot";
    case "database":
      return scope.kind === "schema" && scope.database === ancestor.database;
    case "schema":
      return false;
  }
}

function mergeSchemaIntoDatabase(
  database: SchemaSnapshotDatabaseEntry,
  schema: SchemaSnapshotSchemaEntry,
): SchemaSnapshotDatabaseEntry {
  const nextDatabase = cloneSchemaSnapshotDatabaseEntry(database);
  const schemaIndex = nextDatabase.schemas.findIndex(
    (entry) => entry.name === schema.name,
  );
  const nextSchema = cloneSchemaSnapshotSchemaEntry(schema);

  if (schemaIndex >= 0) {
    nextDatabase.schemas[schemaIndex] = nextSchema;
    return nextDatabase;
  }

  nextDatabase.schemas.push(nextSchema);
  nextDatabase.schemas.sort((left, right) =>
    left.name.localeCompare(right.name),
  );
  return nextDatabase;
}

function buildAggregateSchemaSnapshot(
  entry: ConnectionSchemaCacheEntry,
): SchemaSnapshot {
  const rootEntry = entry.scopes.get(
    getExplorerSchemaScopeKey(CONNECTION_ROOT_SCOPE),
  ) as InternalScopedSchemaCacheEntry | undefined;
  const orderedDatabaseNames: string[] = [];
  const databaseMap = new Map<string, SchemaSnapshotDatabaseEntry>();

  const ensureDatabaseSlot = (databaseName: string): void => {
    if (!orderedDatabaseNames.includes(databaseName)) {
      orderedDatabaseNames.push(databaseName);
    }
    if (!databaseMap.has(databaseName)) {
      databaseMap.set(databaseName, {
        name: databaseName,
        schemas: [],
      });
    }
  };

  for (const database of rootEntry?.snapshot.databases ?? []) {
    ensureDatabaseSlot(database.name);
  }

  for (const scopedEntry of entry.scopes.values()) {
    if (
      scopedEntry.scope.kind !== "database" ||
      !scopedEntry.fragment.database
    ) {
      continue;
    }

    ensureDatabaseSlot(scopedEntry.fragment.database.name);
    databaseMap.set(
      scopedEntry.fragment.database.name,
      cloneSchemaSnapshotDatabaseEntry(scopedEntry.fragment.database),
    );
  }

  for (const scopedEntry of entry.scopes.values()) {
    if (scopedEntry.scope.kind !== "schema" || !scopedEntry.fragment.schema) {
      continue;
    }

    ensureDatabaseSlot(scopedEntry.scope.database);
    const currentDatabase = databaseMap.get(scopedEntry.scope.database) ?? {
      name: scopedEntry.scope.database,
      schemas: [],
    };
    databaseMap.set(
      scopedEntry.scope.database,
      mergeSchemaIntoDatabase(currentDatabase, scopedEntry.fragment.schema),
    );
  }

  return {
    databases: orderedDatabaseNames
      .map((databaseName) => databaseMap.get(databaseName))
      .filter(
        (database): database is SchemaSnapshotDatabaseEntry =>
          database !== undefined,
      ),
  };
}

function deriveAggregateSchemaState(
  entry: ConnectionSchemaCacheEntry,
  snapshot: SchemaSnapshot,
): Omit<SchemaSnapshotState, "snapshot"> {
  const rootEntry = entry.scopes.get(
    getExplorerSchemaScopeKey(CONNECTION_ROOT_SCOPE),
  ) as InternalScopedSchemaCacheEntry | undefined;
  const baselineEntry = entry.defaultDatabaseName
    ? (entry.scopes.get(
        getExplorerSchemaScopeKey({
          kind: "database",
          database: entry.defaultDatabaseName,
        }),
      ) as InternalScopedSchemaCacheEntry | undefined)
    : undefined;

  if (!rootEntry || rootEntry.status === "idle") {
    return {
      status: "idle",
      isPartial: false,
    };
  }

  if (rootEntry.status === "error") {
    const state = {
      status: "error",
      isPartial: snapshot.databases.length > 0,
    } satisfies Omit<SchemaSnapshotState, "snapshot">;
    return rootEntry.error ? { ...state, error: rootEntry.error } : state;
  }

  if (rootEntry.status === "loading") {
    return {
      status: "loading",
      isPartial: snapshot.databases.length > 0,
    };
  }

  if (entry.defaultDatabaseName) {
    if (!baselineEntry || baselineEntry.status === "idle") {
      return {
        status: "loading",
        isPartial: snapshot.databases.length > 0,
      };
    }

    if (baselineEntry.status === "loading") {
      return {
        status: "loading",
        isPartial: snapshot.databases.length > 0,
      };
    }

    if (baselineEntry.status === "error") {
      const state = {
        status: "error",
        isPartial: snapshot.databases.length > 0,
      } satisfies Omit<SchemaSnapshotState, "snapshot">;
      return baselineEntry.error
        ? { ...state, error: baselineEntry.error }
        : state;
    }
  }

  const failedScope = [...entry.scopes.values()].find(
    (scope) => scope.status === "error",
  );
  return failedScope
    ? {
        status: "error",
        isPartial: snapshot.databases.length > 0,
        error: failedScope.error,
      }
    : { status: "loaded", isPartial: false };
}

function flattenSchemaSnapshot(snapshot: SchemaSnapshot): SchemaObjectEntry[] {
  return snapshot.databases.flatMap((database) =>
    database.schemas.flatMap((schema) =>
      schema.objects.map<SchemaObjectEntry>((object) => ({
        database: database.name,
        schema: schema.name,
        object: object.name,
        type: object.type,
        ...(object.routineIdentity
          ? { routineIdentity: object.routineIdentity }
          : {}),
        columns: object.columns,
      })),
    ),
  );
}

const TEST_CONNECTION_ID = "__test__";
const CONNECTION_CLEANUP_BUDGET_MS = 1_500;

async function awaitBoundedCleanup(
  label: string,
  cleanup: () => void | Promise<void>,
  secretContext?: unknown,
): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const completed = await Promise.race([
    Promise.resolve()
      .then(cleanup)
      .then(
        () => true,
        (error: unknown) => {
          logger.error(`${label} failed during cleanup`, error, secretContext);
          return true;
        },
      ),
    new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), CONNECTION_CLEANUP_BUDGET_MS);
      timer.unref?.();
    }),
  ]);
  if (timer) clearTimeout(timer);
  if (!completed) {
    logger.warn(
      `${label} did not finish within ${CONNECTION_CLEANUP_BUDGET_MS}ms; continuing shutdown.`,
    );
  }
}

interface ConnectionManagerDependencies {
  createSshRuntime?: typeof createSshRuntime;
}

/**
 * Something that holds handles of its own on the databases of connections,
 * for example a second process that has a SQLite file open. It is asked to
 * let go before a driver here is closed.
 */
export type ConnectionReleaseParticipant = (
  /** The connection whose driver is about to close; none means all. */
  connectionId: string | undefined,
  /** Settles once the driver has been closed: nothing is reopened before. */
  closed: Promise<void>,
  /** The identity of the file the outgoing driver opened. */
  sqliteFile?: string,
) => Promise<void>;

export class ConnectionManager
  implements
    ScopeAwareConnectionManagerApi,
    ConnectionManagerLifecycleApi,
    QueryEditorPresentationApi,
    DriverMetadataApi,
    DriverCapabilitiesApi
{
  private readonly validationService = new ConnectionValidationService();
  private readonly store: ConnectionManagerStore;
  private driverMap = new Map<string, IDBDriver>();
  // Reuse the config already hydrated for this exact driver, including for
  // in-flight failures after the connection ID is rebound to another driver.
  private readonly driverDiagnosticConfigs = new WeakMap<
    IDBDriver,
    readonly ConnectionConfig[]
  >();
  private readonly sqliteDriverFiles = new WeakMap<IDBDriver, string>();
  private readonly driverTargetSessions = new WeakMap<
    IDBDriver,
    { key: string | null; generation: number }
  >();
  private readonly dynamoDBTargets = new Map<string, DynamoDBTargetRecord>();
  private readonly automaticReconnectBlocks = new Map<string, string>();
  private readonly sshRuntimeMap = new Map<string, SshRuntime>();
  private readonly disposedSshRuntimes = new WeakSet<SshRuntime>();
  private readonly createSshRuntimeForConnection: typeof createSshRuntime;
  private readonly _secretReadFailures = new Set<string>();
  private readonly _connectingMap = new Map<
    string,
    {
      promise: Promise<void>;
      epoch: number;
    }
  >();
  private readonly _disconnectingMap = new Map<string, Promise<void>>();
  private readonly _connectAbortControllerMap = new Map<
    string,
    AbortController
  >();
  readonly onDidChangeConnections: vscode.Event<void>;
  private readonly _onDidChangeConnections = new vscode.EventEmitter<void>();
  readonly onDidChangeHistory: vscode.Event<void>;
  private readonly _onDidChangeHistory = new vscode.EventEmitter<void>();
  readonly onDidChangeBookmarks: vscode.Event<void>;
  private readonly _onDidChangeBookmarks = new vscode.EventEmitter<void>();
  readonly onDidDisconnect: vscode.Event<string>;
  private readonly _onDidDisconnect = new vscode.EventEmitter<string>();
  readonly onDidConnect: vscode.Event<void>;
  private readonly _onDidConnect = new vscode.EventEmitter<void>();
  readonly onDidInvalidateConnectionMetadata: vscode.Event<string>;
  private readonly _onDidInvalidateConnectionMetadata =
    new vscode.EventEmitter<string>();
  readonly onDidSchemaLoad: vscode.Event<string>;
  private readonly _onDidSchemaLoad = new vscode.EventEmitter<string>();
  readonly onDidChangeSchemaState: vscode.Event<string>;
  private readonly _onDidChangeSchemaState = new vscode.EventEmitter<string>();
  readonly onDidRefreshSchemas: vscode.Event<string | undefined>;
  private readonly _onDidRefreshSchemas = new vscode.EventEmitter<
    string | undefined
  >();
  readonly onDidChangeConnectionSession: vscode.Event<string>;
  private readonly _onDidChangeConnectionSession =
    new vscode.EventEmitter<string>();
  private readonly _connectionSessionGenerations = new Map<string, number>();
  private readonly unpersistedSessionNonces = new Map<string, string>();
  // Only opaque revisions are cached, never the SecretStorage documents.
  private readonly credentialRevisions = new Map<string, string | undefined>();
  private readonly credentialRevisionReads = new Map<
    string,
    Promise<boolean>
  >();
  private readonly credentialChangeSubscription: vscode.Disposable | undefined;
  private _connectionsCache: ConnectionConfig[] | null = null;
  private _connectionsSource: ConnectionsSource = "unknown";
  private readonly releaseParticipants =
    new Set<ConnectionReleaseParticipant>();
  // For each disconnectAll() under way, the connections it has asked them
  // for and has not finished disconnecting yet.
  private readonly releasedForAll = new Set<Set<string>>();
  private readonly _driverStaticMetadataCache = new Map<
    string,
    DriverStaticMetadata
  >();
  private readonly _schemaCacheMap = new Map<
    string,
    ConnectionSchemaCacheEntry
  >();
  private readonly _schemaGenerationMap = new Map<string, number>();
  private readonly _schemaExpandedScopeKeyMap = new Map<
    string,
    Set<SchemaScopeKey>
  >();
  private readonly _connectionEpochMap = new Map<string, number>();
  private _historyMutationTail: Promise<void> = Promise.resolve();
  private _bookmarkMutationTail: Promise<void> = Promise.resolve();
  private _pendingSecretMigration: Promise<void> | null = null;
  private _disposed = false;
  private lastKnownConnections: ConnectionConfig[] = [];
  private readonly pendingCredentialModeWrites = new Map<
    string,
    "profile" | "default"
  >();
  private readonly pendingTrustedFingerprintWrites = new Map<
    string,
    ConnectionConfig
  >();
  constructor(
    context: vscode.ExtensionContext,
    store: ConnectionManagerStore = new VSCodeConnectionManagerStore(context),
    dependencies: ConnectionManagerDependencies = {},
  ) {
    this.store = store;
    this.createSshRuntimeForConnection =
      dependencies.createSshRuntime ?? createSshRuntime;
    this.onDidChangeConnections = this._onDidChangeConnections.event;
    this.onDidChangeHistory = this._onDidChangeHistory.event;
    this.onDidChangeBookmarks = this._onDidChangeBookmarks.event;
    this.onDidConnect = this._onDidConnect.event;
    this.onDidInvalidateConnectionMetadata =
      this._onDidInvalidateConnectionMetadata.event;
    this.onDidDisconnect = this._onDidDisconnect.event;
    this.onDidSchemaLoad = this._onDidSchemaLoad.event;
    this.onDidChangeSchemaState = this._onDidChangeSchemaState.event;
    this.onDidRefreshSchemas = this._onDidRefreshSchemas.event;
    this.onDidChangeConnectionSession =
      this._onDidChangeConnectionSession.event;
    this.store.onDidChangeConfiguration(async (e) => {
      if (this._disposed) return;
      const previous = this.lastKnownConnections;
      this._connectionsCache = null;
      if (e.affectsConfiguration("rapidb.connections")) {
        const current = new Map(
          this.getConnections().map((config) => [config.id, config]),
        );
        for (const before of previous) {
          const next = current.get(before.id);
          if (!next) this.automaticReconnectBlocks.delete(before.id);
          if (
            !usesStoredCredentials(next) ||
            before.secretStorageProfile !== next?.secretStorageProfile
          ) {
            this.credentialRevisions.delete(before.id);
          }
          const expected = this.pendingTrustedFingerprintWrites.get(before.id);
          if (
            next &&
            expected &&
            !connectionSessionChanged(
              {
                ...before,
                ssh: {
                  ...before.ssh,
                  hostFingerprintSha256: expected.ssh?.hostFingerprintSha256,
                },
              },
              next,
            )
          )
            continue;
          const pendingMode = this.pendingCredentialModeWrites.get(before.id);
          if (
            next &&
            pendingMode &&
            before.awsCredentialMode === undefined &&
            !connectionSessionChanged(
              { ...before, awsCredentialMode: pendingMode },
              next,
            )
          )
            continue;
          if (next && !connectionSessionChanged(before, next)) continue;
          this.markConnectionSessionChanged(before.id);
          this.invalidateDriverStaticMetadata(before.id);
          if (this.driverMap.has(before.id) || this.isConnecting(before.id)) {
            void this.disconnectFrom(before.id).catch((error) => {
              logger.error("Failed to disconnect changed connection", error);
            });
          }
        }
        this._onDidChangeConnections.fire();
      }
      if (e.affectsConfiguration("rapidb.queryHistoryLimit")) {
        await this._trimHistoryToLimit();
      }
    }, context.subscriptions);
    this.credentialChangeSubscription = this.store.onDidChangeSecret?.((id) => {
      // Application-scoped delivery also reaches windows that don't use this
      // key. Cold profiles read their initial revision before binding a session.
      if (
        !this._disposed &&
        (this.credentialRevisions.has(id) ||
          this.credentialRevisionReads.has(id) ||
          this.driverMap.has(id) ||
          this.isConnecting(id))
      ) {
        void this.refreshConnectionCredentialRevision(id).catch((error) => {
          logger.error(
            "Could not reconcile a changed credential revision",
            error,
          );
        });
      }
    });
  }

  getConnectionSessionGeneration(id: string): number {
    return this._connectionSessionGenerations.get(id) ?? 0;
  }

  getConnectionSessionNonce(id: string): string | undefined {
    let localNonce = this.unpersistedSessionNonces.get(id);
    try {
      localNonce ??= this.store.readConnectionSessionNonce?.(id);
    } catch {}
    const revision = this.credentialRevisions.get(id);
    return revision === undefined
      ? localNonce
      : JSON.stringify([localNonce ?? null, revision]);
  }

  getQueryTargetSessionKey(id: string): string | null {
    const config = this.getConnection(id);
    const settingsKey = connectionSessionKey(
      config,
      this.getConnectionSessionNonce(id),
    );
    if (!settingsKey || config?.type !== "dynamodb") return settingsKey ?? null;
    const live = this.getDriver(id);
    if (live?.getDynamoDBTargetFingerprint) {
      const fingerprint = this.getDynamoDBTargetFingerprint(
        live,
        this.sshRuntimeMap.get(id),
      );
      const key = fingerprint && dynamoDBSessionKey(settingsKey, fingerprint);
      const owner = this.driverTargetSessions.get(live);
      return key &&
        owner?.key === key &&
        owner.generation === this.getConnectionSessionGeneration(id)
        ? key
        : null;
    }
    // Cold hint for restored panels only. getDriverForQuery must still connect
    // and compare against an observed destination before an operation runs.
    const local = this.dynamoDBTargets.get(id);
    try {
      const remembered =
        local?.settingsKey === settingsKey
          ? local
          : this.store.readDynamoDBTarget?.(id);
      return remembered?.settingsKey === settingsKey && remembered.fingerprint
        ? dynamoDBSessionKey(settingsKey, remembered.fingerprint)
        : null;
    } catch {
      return null;
    }
  }

  private getDynamoDBTargetFingerprint(
    driver: IDBDriver,
    runtime?: SshRuntime,
  ): string | undefined {
    const fingerprint = driver.getDynamoDBTargetFingerprint?.();
    if (!fingerprint || !runtime) return fingerprint;
    return bindDynamoDBSshTarget(
      fingerprint,
      runtime.verifiedFingerprintSha256,
    );
  }

  private rememberDynamoDBTarget(
    id: string,
    settingsKey: string,
    fingerprint: string | null,
  ): void {
    const record = { settingsKey, fingerprint };
    this.dynamoDBTargets.set(id, record);
    void this.store
      .writeDynamoDBTarget?.(id, record)
      .catch((error) =>
        logger.error("Could not remember the DynamoDB target", error),
      );
  }

  // Return no promise on the hot path. A panel restored in a different host
  // must load the same committed revision before it trusts a saved target key.
  initializeConnectionCredentialRevision(
    id: string,
  ): Promise<boolean> | undefined {
    if (this._disposed || !this.credentialChangeSubscription) return;
    const pending =
      this.credentialRevisionReads.get(id) ??
      (!this.credentialRevisions.has(id) &&
      usesStoredCredentials(this.getConnection(id))
        ? this.refreshConnectionCredentialRevision(id)
        : undefined);
    if (pending) return this.awaitCredentialRevisionReads(id, pending);
  }

  private async awaitCredentialRevisionReads(
    id: string,
    pending: Promise<boolean>,
  ): Promise<boolean> {
    let verified = await pending;
    let latest = this.credentialRevisionReads.get(id);
    while (latest && latest !== pending) {
      pending = latest;
      verified = await pending;
      latest = this.credentialRevisionReads.get(id);
    }
    return verified;
  }

  private refreshConnectionCredentialRevision(id: string): Promise<boolean> {
    const pending = this.credentialRevisionReads.get(id) ?? Promise.resolve();
    const read = pending
      .then(async () => {
        if (this._disposed) return true;
        const config = this.getConnection(id);
        if (!config || !usesStoredCredentials(config)) return true;
        const previous = this.credentialRevisions.get(id);
        const hadRevision = this.credentialRevisions.has(id);
        let revision: string | undefined;
        let raw: string | undefined;
        try {
          raw = await this.store.getSecret(id);
          assertConnectionSecretBinding(config, raw);
          revision = readConnectionCredentialRevision(raw);
        } catch (error) {
          if (
            error instanceof ConnectionSecretBindingError &&
            raw !== undefined
          ) {
            // An unreferenced staged document is not a rotation of this
            // target. Existing sessions keep their original credentials.
            // Fresh connections cannot use it, even without a settings event.
            return false;
          }
          // An unreadable event cannot verify that a live session is still safe.
          // A cold read failure alone doesn't change the session key.
          if (
            hadRevision &&
            !this._disposed &&
            previous === this.credentialRevisions.get(id) &&
            this.credentialRevisions.delete(id)
          ) {
            await this.invalidateCredentialSession(id, true);
          }
          // Preserve the existing fallback for legacy profiles without an
          // explicit Secret Storage opt-in or an observed credential revision.
          return (
            !hadRevision &&
            config.secretStorageProfile === undefined &&
            config.useSecretStorage !== true
          );
        }
        const current = this.getConnection(id);
        if (
          this._disposed ||
          previous !== this.credentialRevisions.get(id) ||
          hadRevision !== this.credentialRevisions.has(id) ||
          !current ||
          !usesStoredCredentials(current) ||
          current.secretStorageProfile !== config.secretStorageProfile ||
          connectionSecretTarget(current) !== connectionSecretTarget(config)
        ) {
          return true;
        }
        // Unstamped events include migration and transactional writes/rollbacks.
        // Only the first load or a committed revision can change the baseline.
        if (revision !== undefined || !this.credentialRevisions.has(id)) {
          await this.applyConnectionCredentialRevision(id, revision);
        }
        return true;
      })
      .finally(() => {
        if (this.credentialRevisionReads.get(id) === read) {
          this.credentialRevisionReads.delete(id);
        }
      });
    this.credentialRevisionReads.set(id, read);
    return read;
  }

  private async applyConnectionCredentialRevision(
    id: string,
    revision: string | undefined,
    committedHere = false,
  ): Promise<void> {
    if (this._disposed) return;
    const hadRevision = this.credentialRevisions.has(id);
    if (hadRevision && this.credentialRevisions.get(id) === revision) return;
    this.credentialRevisions.set(id, revision);
    if (!hadRevision && !committedHere && !this.driverMap.has(id)) return;
    await this.invalidateCredentialSession(id, false);
  }

  private async invalidateCredentialSession(
    id: string,
    persistLocalNonce: boolean,
  ): Promise<void> {
    this.invalidateDriverStaticMetadata(id);
    const disconnect =
      this.driverMap.has(id) || this.isConnecting(id)
        ? this.disconnectFrom(id)
        : undefined;
    this.markConnectionSessionChanged(id, persistLocalNonce);
    if (disconnect) await disconnect;
  }

  private markConnectionSessionChanged(
    id: string,
    persistLocalNonce = true,
  ): void {
    this._connectionSessionGenerations.set(
      id,
      this.getConnectionSessionGeneration(id) + 1,
    );
    if (persistLocalNonce) {
      const nonce = randomUUID();
      this.unpersistedSessionNonces.set(id, nonce);
      void this.store.writeConnectionSessionNonce?.(id, nonce).then(
        () => {
          if (this.unpersistedSessionNonces.get(id) === nonce) {
            this.unpersistedSessionNonces.delete(id);
          }
        },
        (error) => {
          logger.error("Could not record connection session change", error);
        },
      );
    }
    this._onDidChangeConnectionSession.fire(id);
  }

  private getHistoryLimit(): number {
    return this.store.getHistoryLimit();
  }
  getDefaultPageSize(): number {
    return this.store.getDefaultPageSize();
  }
  getQueryRowLimit(): number {
    return this.store.getQueryRowLimit();
  }
  getSkipTableMutationPreview(): boolean {
    return this.store.getSkipTableMutationPreview();
  }
  private async _trimHistoryToLimit(): Promise<void> {
    await this._enqueueHistoryMutation(async () => {
      const limit = this.getHistoryLimit();
      const all = this.store.readHistory();
      if (limit === 0) {
        if (all.length > 0) {
          await this.store.writeHistory([]);
          this._onDidChangeHistory.fire();
        }
        return;
      }
      if (all.length > limit) {
        await this.store.writeHistory(all.slice(0, limit));
        this._onDidChangeHistory.fire();
      }
    });
  }

  private async _enqueueHistoryMutation<T>(
    operation: () => Promise<T>,
  ): Promise<T> {
    const run = this._historyMutationTail.then(operation, operation);
    this._historyMutationTail = run.then(
      () => undefined,
      () => undefined,
    );
    return await run;
  }

  private async _enqueueBookmarkMutation<T>(
    operation: () => Promise<T>,
  ): Promise<T> {
    const run = this._bookmarkMutationTail.then(operation, operation);
    this._bookmarkMutationTail = run.then(
      () => undefined,
      () => undefined,
    );
    return await run;
  }

  private _assertNotDisposed(): void {
    if (this._disposed) {
      throw new Error("[RapiDB] ConnectionManager has been disposed");
    }
  }

  private _nextConnectionEpoch(connectionId: string): number {
    const nextEpoch = (this._connectionEpochMap.get(connectionId) ?? 0) + 1;
    this._connectionEpochMap.set(connectionId, nextEpoch);
    return nextEpoch;
  }

  private _isStaleConnectEpoch(connectionId: string, epoch: number): boolean {
    return (
      this._disposed ||
      (this._connectionEpochMap.get(connectionId) ?? 0) !== epoch
    );
  }

  private _scheduleSecretMigration(): void {
    if (
      this._pendingSecretMigration ||
      this.store.canMutateConnections?.() === false
    ) {
      return;
    }

    const pending = Promise.resolve()
      .then(() => {
        if (!this._disposed) return this._migrateAllStoredConnectionSecrets();
      })
      .catch(() => undefined)
      .finally(() => {
        this._pendingSecretMigration = null;
      });

    this._pendingSecretMigration = pending;
  }

  private async _persistConnectionSecretsIfNeeded(
    id: string,
    previous: string | undefined,
    next: string | undefined,
  ): Promise<
    ((settingsWriteUnconfirmed?: boolean) => Promise<void>) | undefined
  > {
    if (next === previous || next === undefined) {
      return undefined;
    }
    return this._stageConnectionSecret(id, previous, next);
  }

  private async _stageConnectionSecret(
    id: string,
    previousSecret: string | undefined,
    stagedSecret: string,
  ): Promise<(settingsWriteUnconfirmed?: boolean) => Promise<void>> {
    const restore = async (settingsWriteUnconfirmed = false): Promise<void> => {
      // A different window may have committed a credential-only revision while
      // this settings write was pending. Do not undo its committed secret.
      if ((await this.store.getSecret(id)) !== stagedSecret) {
        return;
      }
      if (previousSecret === undefined) {
        // Only undo a new key when no settings write could have published it.
        if (!settingsWriteUnconfirmed) await this.store.deleteSecret(id);
      } else {
        await this.store.storeSecret(id, previousSecret);
      }
    };

    try {
      await this.store.storeSecret(id, stagedSecret);
    } catch (writeError) {
      try {
        await restore();
      } catch (rollbackError) {
        throw new AggregateError(
          [writeError, rollbackError],
          `Secret update and rollback both failed for connection "${id}".`,
        );
      }
      throw writeError;
    }

    return restore;
  }

  private _withSecretReadHint(id: string, error: unknown): unknown {
    if (!this._secretReadFailures.has(id)) return error;
    const message = error instanceof Error ? error.message : String(error);
    const hinted = new Error(`${message} ${SECRET_STORAGE_READ_HINT}`, {
      cause: error,
    });
    if (error && typeof error === "object" && "code" in error) {
      Object.assign(hinted, { code: (error as { code: unknown }).code });
    }
    return hinted;
  }

  private async _hasUnflaggedStoredSecrets(
    config: ConnectionConfig,
  ): Promise<boolean> {
    if (
      typeof config.useSecretStorage === "boolean" ||
      !usesStoredCredentials(config)
    )
      return false;
    const raw = await this.store.getSecret(config.id);
    assertConnectionSecretBinding(config, raw);
    return raw !== undefined;
  }

  private async _prepareInlineSecretMigration(config: ConnectionConfig) {
    const persisted = sanitizePersistedConnectionConfig(config);
    const previous = await this.store.getSecret(config.id);
    assertConnectionSecretBinding(config, previous);
    const settingsChanged = hasPersistedConnectionConfigChanges(
      persisted,
      config,
    );
    const next = serializeConnectionSecretsForStoredConfig(config, previous, {
      retainCredentialBearingUris: true,
    });
    if (!settingsChanged && next === previous) return;
    if (next !== previous && settingsChanged) {
      persisted.secretStorageProfile = randomUUID();
    }
    const rollback = await this._persistConnectionSecretsIfNeeded(
      config.id,
      previous,
      next !== previous ? bindConnectionSecret(persisted, next) : previous,
    );
    return { persisted: settingsChanged ? persisted : undefined, rollback };
  }

  // Older DynamoDB profiles have no explicit credential source. Two cases are
  // unambiguous once Secret Storage has been read successfully and holds no
  // AWS access keys for the profile (and no keys are in settings): a named
  // AWS profile means "profile", no profile means the default chain. Persist
  // the source so a later loss of Secret Storage cannot reclassify a profile.
  // Anything else (keys next to a profile name, a read failure, a document
  // already bound to its target) stays unresolved and Edit Connection asks.
  private async _migrateLegacyDynamoDBCredentialMode(
    config: ConnectionConfig,
  ): Promise<void> {
    if (
      config.type !== "dynamodb" ||
      config.awsCredentialMode !== undefined ||
      resolveAwsCredentialMode(config) !== undefined ||
      !usesStoredCredentials(config) ||
      this.store.canMutateConnections?.() === false
    ) {
      return;
    }
    let raw: string | undefined;
    try {
      raw = await this.store.getSecret(config.id);
    } catch {
      return;
    }
    const unambiguous = (stored: ConnectionConfig, value?: string) =>
      (value === undefined || isUnboundLegacyConnectionSecret(stored, value)) &&
      !hasAwsCredentialMaterial(parseStoredConnectionSecrets(value));
    if (!unambiguous(config, raw)) return;
    const mode = config.awsProfile?.trim() ? "profile" : "default";
    const target = connectionSecretTarget(config);
    this.pendingCredentialModeWrites.set(config.id, mode);
    try {
      const changed = await this.store.mutateConnections(async (current) => {
        const index = current.findIndex(({ id }) => id === config.id);
        const stored = current[index];
        if (
          stored?.type !== "dynamodb" ||
          stored.awsCredentialMode !== undefined ||
          resolveAwsCredentialMode(stored) !== undefined ||
          connectionSecretTarget(stored) !== target ||
          (stored.awsProfile?.trim() ? "profile" : "default") !== mode
        ) {
          return { result: false };
        }
        const latest = await this.store.getSecret(config.id);
        if (latest !== raw || !unambiguous(stored, latest)) {
          return { result: false };
        }
        const next = [...current];
        next[index] = { ...stored, awsCredentialMode: mode };
        return { connections: next, result: true };
      });
      if (changed) {
        this._connectionsCache = null;
        this.getConnections();
      }
    } catch (error) {
      logger.error(
        `Could not record the DynamoDB credential source of connection "${config.id}"`,
        error,
      );
    } finally {
      if (this.pendingCredentialModeWrites.get(config.id) === mode) {
        this.pendingCredentialModeWrites.delete(config.id);
      }
    }
  }

  private async _migrateSingleConnectionSecretsIfNeeded(
    config: ConnectionConfig,
  ): Promise<void> {
    if (
      config.type === "sqlite" ||
      !shouldForceSecretStorage(config) ||
      this.store.canMutateConnections?.() === false
    ) {
      return;
    }
    await this.store.mutateConnections(async (storedConnections) => {
      const index = storedConnections.findIndex(
        (connection) => connection.id === config.id,
      );
      if (index < 0 || !shouldForceSecretStorage(storedConnections[index])) {
        return { result: undefined };
      }

      const liveConfig = canonicalizeOracleServiceName(
        storedConnections[index],
      );
      const migration = await this._prepareInlineSecretMigration(liveConfig);
      if (!migration) return { result: undefined };
      const next = [...storedConnections];
      if (migration.persisted) next[index] = migration.persisted;
      return {
        connections: migration.persisted ? next : undefined,
        result: undefined,
        rollback: migration.rollback,
      };
    });
    this._connectionsCache = null;
  }

  private async _migrateAllStoredConnectionSecrets(): Promise<void> {
    const changed = await this.store.mutateConnections(
      async (storedConnections) => {
        if (this._disposed) return { result: false };
        const next = [...storedConnections];
        const rollbacks: Array<(unconfirmed?: boolean) => Promise<void>> = [];
        let hasChanges = false;
        for (let index = 0; index < next.length; index += 1) {
          const connection = canonicalizeOracleServiceName(next[index]);
          try {
            if (await this._hasUnflaggedStoredSecrets(connection)) {
              next[index] = { ...next[index], useSecretStorage: true };
              hasChanges = true;
              continue;
            }
            if (
              connection.type === "sqlite" ||
              !shouldForceSecretStorage(connection)
            ) {
              continue;
            }
            const migration =
              await this._prepareInlineSecretMigration(connection);
            if (migration?.rollback) rollbacks.push(migration.rollback);
            if (migration?.persisted) {
              next[index] = migration.persisted;
              hasChanges = true;
            }
          } catch (error) {
            logger.error(
              `Skipped secret migration for connection "${connection.id}"`,
              error,
            );
          }
        }

        const rollback = async (unconfirmed?: boolean): Promise<void> => {
          const rollbackErrors: unknown[] = [];
          for (const restore of rollbacks.reverse()) {
            try {
              await restore(unconfirmed);
            } catch (error) {
              rollbackErrors.push(error);
            }
          }
          if (rollbackErrors.length > 0) {
            throw new AggregateError(
              rollbackErrors,
              "Secret migration rollback failed.",
            );
          }
        };
        return {
          connections: hasChanges ? next : undefined,
          result: hasChanges,
          rollback: rollbacks.length > 0 ? rollback : undefined,
        };
      },
    );
    this._connectionsCache = null;
    if (changed) {
      this._onDidChangeConnections.fire();
    }
  }

  getConnections(): ConnectionConfig[] {
    this._assertNotDisposed();

    if (this._connectionsCache) {
      return this._connectionsCache;
    }

    this._scheduleSecretMigration();

    // Read around the list: if the settings changed in between, the list is
    // not taken to be the user's own.
    const sourceBefore = this.store.getConnectionsSource();
    this._connectionsCache = this.store.getConnections().map((c) => ({
      ...canonicalizeOracleServiceName({
        ...c,
        id: c.id ?? randomUUID(),
        username: c.username ?? c.user,
      }),
    }));
    const sourceAfter = this.store.getConnectionsSource();
    this._connectionsSource =
      sourceBefore === sourceAfter ? sourceBefore : "unknown";
    this.lastKnownConnections = structuredClone(this._connectionsCache);
    return this._connectionsCache;
  }
  /** Where the connections returned by getConnections() are stored. */
  getConnectionsSource(): ConnectionsSource {
    this.getConnections();
    return this._connectionsSource;
  }
  // A workspace can carry its own connection list, pointing at any host or
  // local file. Only a connection the user saved in their own settings can
  // be offered to MCP clients, whatever the profile itself asks for.
  isConnectionExposedToMcp(
    connection: Pick<ConnectionConfig, "mcpAccess"> | undefined,
  ): boolean {
    return (
      connectionRequestsMcpAccess(connection) &&
      this.getConnectionsSource() === "user"
    );
  }
  /** Whether MCP may ask the user to confirm a write on this connection. */
  isConnectionWritableByMcp(
    connection: Pick<ConnectionConfig, "mcpAccess" | "readOnly"> | undefined,
  ): boolean {
    return (
      this.isConnectionExposedToMcp(connection) &&
      connectionRequestsMcpWrites(connection)
    );
  }
  private invalidateDriverStaticMetadata(connectionId: string): void {
    this._driverStaticMetadataCache.delete(connectionId);
  }
  getConnection(id: string, fresh = false): ConnectionConfig | undefined {
    if (!fresh) return this.getConnections().find((c) => c.id === id);
    this._assertNotDisposed();
    const config = this.store.getConnections().find((c) => c.id === id);
    return (
      config &&
      canonicalizeOracleServiceName({
        ...config,
        username: config.username ?? config.user,
      })
    );
  }
  async saveConnection(
    config: ConnectionConfig,
    clearOptions: ConnectionSecretClearOptions = {},
    precondition?: ConnectionSavePrecondition,
  ): Promise<ConnectionConfig> {
    this._assertNotDisposed();

    const canonicalConfig = canonicalizeOracleServiceName({
      ...config,
      id:
        typeof config.id === "string" && config.id.trim()
          ? config.id
          : randomUUID(),
    });
    if (canonicalConfig.type === "dynamodb") {
      canonicalConfig.awsCredentialMode =
        resolveAwsCredentialMode(canonicalConfig);
      if (canonicalConfig.awsCredentialMode !== "profile") {
        delete canonicalConfig.awsProfile;
      }
      if (canonicalConfig.awsCredentialMode !== "static") {
        delete canonicalConfig.awsAccessKeyId;
        delete canonicalConfig.awsSecretAccessKey;
        delete canonicalConfig.awsSessionToken;
        delete canonicalConfig.awsSessionTokenRequired;
      } else if (canonicalConfig.awsSessionToken?.trim()) {
        canonicalConfig.awsSessionTokenRequired = true;
      }
      // Validate the source before persisting/redacting any secrets.
      buildDynamoDBClientConfig(canonicalConfig);
    }

    const validation = this.validationService.validate(canonicalConfig);
    if (!validation.valid) {
      throw new Error(validation.message ?? "Connection settings are invalid.");
    }

    let persistedConfig = sanitizePersistedConnectionConfig(canonicalConfig);
    // An incoming form / caller never chooses a Secret Storage link.
    delete persistedConfig.secretStorageProfile;
    let replacesSecretProfileWithSqlite = false;
    let credentialCommit: { revision: string; generation: number } | undefined;
    let credentialCommitError: Error | undefined;
    let credentialRollbackFailed = false;
    const sessionChanged = await this.store.mutateConnections(
      async (connections) => {
        const idx = connections.findIndex((c) => c.id === canonicalConfig.id);
        const previous = connections[idx];
        replacesSecretProfileWithSqlite =
          canonicalConfig.type === "sqlite" &&
          previous !== undefined &&
          previous.type !== "sqlite" &&
          previous.useSecretStorage !== false;
        let editSecretSnapshot: string | undefined;
        let repairingStorageBinding = false;
        if (precondition?.kind === "create" && previous) {
          throw new Error(
            "A connection with this ID already exists. Reopen the form to create a new connection.",
          );
        }
        if (precondition?.kind === "edit") {
          if (precondition.id !== canonicalConfig.id || !previous) {
            throw new Error(
              "This connection was deleted. It was not recreated; close this editor.",
            );
          }
          if (!precondition.state) {
            throw new Error(
              "Secret Storage was unavailable when the editor was opened. Reopen Edit Connection before saving.",
            );
          }
          if (usesStoredCredentials(previous)) {
            editSecretSnapshot = await this.store.getSecret(previous.id);
          }
          const { state } = inspectConnectionEditState(
            previous,
            editSecretSnapshot,
          );
          if (!connectionEditStatesMatch(precondition.state, state)) {
            throw new Error(
              "This connection changed since the editor was opened. Reopen Edit Connection before saving.",
            );
          }
          repairingStorageBinding = state.mismatchedSecret !== undefined;
          persistedConfig = preserveTrustedSshFingerprint(
            persistedConfig,
            precondition.state,
            previous,
          );
        }
        let sessionChanged = false;
        let previousSecret: string | undefined;
        let previousEffectiveSecrets: string | undefined;
        if (repairingStorageBinding) {
          // Keep the rejected document only for the credential write's
          // comparison and rollback. Do not hydrate or inherit from it.
          previousSecret = editSecretSnapshot;
        } else if (previous) {
          const safePrevious = omitAmbiguousCredentialBearingUris(previous);
          const hydratedPrevious = await this._hydratePassword(
            safePrevious,
            (stored) => {
              previousSecret = stored;
            },
          );
          previousEffectiveSecrets =
            serializeConnectionSecretsForConfig(hydratedPrevious);
        }
        const storesSecrets =
          canonicalConfig.type !== "sqlite" &&
          shouldForceSecretStorage(canonicalConfig);
        if (storesSecrets && !usesStoredCredentials(previous)) {
          // Read for rollback only. Never inherit an entry with no originating
          // saved profile in this scope, or from a plaintext/SQLite profile.
          previousSecret = await this.store.getSecret(canonicalConfig.id);
        }
        const sameTarget =
          previous !== undefined &&
          getAmbiguousCredentialBearingUriFields(previous).length === 0 &&
          sameConnectionTofuPin(previous, persistedConfig) &&
          connectionSecretTarget(previous) ===
            connectionSecretTarget(persistedConfig);
        const inheritSecrets =
          !repairingStorageBinding &&
          sameTarget &&
          usesStoredCredentials(previous);
        const nextSecrets = storesSecrets
          ? serializeConnectionSecretsForStoredConfig(
              canonicalConfig,
              inheritSecrets ? previousSecret : undefined,
              clearOptions,
            )
          : serializeConnectionSecretsForConfig(canonicalConfig);
        if (storesSecrets) {
          persistedConfig.secretStorageProfile = inheritSecrets
            ? previous?.secretStorageProfile
            : undefined;
          if (
            (!inheritSecrets &&
              (previousSecret !== undefined || nextSecrets !== undefined)) ||
            credentialBearingUriChanged(
              parseStoredConnectionSecrets(
                inheritSecrets ? previousSecret : undefined,
              ),
              parseStoredConnectionSecrets(nextSecrets),
            )
          ) {
            persistedConfig.secretStorageProfile = randomUUID();
          }
        }
        // A new link is published only in settings. Before that, old settings
        // reject the staged document even if both URIs redact to the same URL.
        const nextSecret =
          storesSecrets &&
          (nextSecrets !== previousSecret ||
            persistedConfig.secretStorageProfile !==
              previous?.secretStorageProfile)
            ? bindConnectionSecret(persistedConfig, nextSecrets)
            : nextSecrets;
        if (previous) {
          sessionChanged =
            repairingStorageBinding ||
            connectionSessionChanged(
              sanitizeConnectionConfigForResponse(
                omitAmbiguousCredentialBearingUris(previous),
              ),
              sanitizeConnectionConfigForResponse(persistedConfig),
            ) ||
            !isDeepStrictEqual(
              parseStoredConnectionSecrets(previousEffectiveSecrets),
              parseStoredConnectionSecrets(nextSecrets),
            );
        }
        if (
          sessionChanged &&
          this.credentialChangeSubscription &&
          previous &&
          usesStoredCredentials(previous) &&
          canonicalConfig.type !== "sqlite" &&
          persistedConfig.useSecretStorage === true &&
          isDeepStrictEqual(
            connectionSessionSettings(previous),
            connectionSessionSettings(persistedConfig),
          )
        ) {
          const id = canonicalConfig.id;
          const settingsChanged = !samePersistedConnection(
            previous,
            persistedConfig,
          );
          const assertCredentialsCurrent = async (
            expected: string | undefined,
          ) => {
            if (
              (precondition?.kind === "edit" &&
                editSecretSnapshot !== previousSecret) ||
              (await this.store.getSecret(id)) !== expected
            ) {
              throw new Error(
                "Saved credentials changed during the operation. Please retry.",
              );
            }
          };
          await assertCredentialsCurrent(previousSecret);
          if (nextSecret !== previousSecret) {
            const revision = randomUUID();
            const committedSecret = withConnectionCredentialRevision(
              nextSecret,
              revision,
            );
            const commit = async (expected: string | undefined) => {
              // Participating writers in this settings scope are serialized.
              // SecretStorage still has no CAS across different scopes.
              await assertCredentialsCurrent(expected);
              const generation = this.getConnectionSessionGeneration(id);
              try {
                await this.store.storeSecret(id, committedSecret);
              } catch (error) {
                if (
                  !settingsChanged ||
                  (await this.store.getSecret(id).catch(() => undefined)) !==
                    committedSecret
                ) {
                  throw error;
                }
              }
              credentialCommit = { revision, generation };
            };
            if (!settingsChanged) {
              return {
                result: true,
                commitSecretOnly: () => commit(previousSecret),
              };
            }
            const rollback = await this._stageConnectionSecret(
              id,
              previousSecret,
              nextSecret ?? bindConnectionSecret(persistedConfig, undefined),
            );
            const next = [...connections];
            next[idx] = persistedConfig;
            return {
              connections: next,
              result: true,
              rollback,
              afterSettingsWrite: async () => {
                // Presentation settings don't fence sessions on other hosts.
                // The staged write retained the old revision; publish one only
                // after settings succeed and only for our own staged value.
                try {
                  const current = this.store
                    .getConnections()
                    .find((connection) => connection.id === id);
                  if (
                    !current ||
                    !samePersistedConnection(current, persistedConfig)
                  ) {
                    throw new Error("The saved connection was changed again.");
                  }
                  await commit(nextSecret);
                } catch (error) {
                  let cause = error;
                  try {
                    await rollback(true); // Settings may already reference the staged key.
                  } catch (rollbackError) {
                    credentialRollbackFailed = true;
                    cause = new AggregateError([error, rollbackError]);
                  }
                  // Settings already applied. Never roll back the whole array.
                  // A crash or failed rollback can leave an unstamped secret;
                  // that cannot be treated as a peer commit notification.
                  credentialCommitError = new Error(
                    credentialRollbackFailed
                      ? "The connection settings write completed, but the credential update could not be confirmed and rollback failed. Verify the saved credentials before reconnecting or retrying."
                      : "The connection settings write completed, but the credential update could not be confirmed. Reopen Edit Connection before retrying.",
                    { cause },
                  );
                }
              },
            };
          }
          if (!settingsChanged) return { result: false };
        }
        if (
          storesSecrets &&
          ((precondition?.kind === "edit" &&
            usesStoredCredentials(previous) &&
            editSecretSnapshot !== previousSecret) ||
            (nextSecret !== previousSecret &&
              (await this.store.getSecret(canonicalConfig.id)) !==
                previousSecret))
        ) {
          throw new Error(
            "Saved credentials changed during the operation. Please retry.",
          );
        }
        const rollback = storesSecrets
          ? await this._persistConnectionSecretsIfNeeded(
              canonicalConfig.id,
              previousSecret,
              nextSecret,
            )
          : undefined;
        const next = [...connections];
        if (idx >= 0) {
          next[idx] = persistedConfig;
        } else {
          next.push(persistedConfig);
        }
        return {
          connections: next,
          result: sessionChanged,
          rollback,
        };
      },
    );
    this._connectionsCache = null;
    if (credentialCommitError) {
      const id = canonicalConfig.id;
      try {
        // A peer may have won the save, or the write acknowledgement was
        // inconclusive. Reconcile only what SecretStorage actually exposes.
        const generation = this.getConnectionSessionGeneration(id);
        await this.refreshConnectionCredentialRevision(id);
        if (
          credentialRollbackFailed &&
          !this._disposed &&
          this.getConnectionSessionGeneration(id) === generation
        ) {
          await this.invalidateCredentialSession(id, true);
        }
      } catch (error) {
        logger.error(
          "Could not reconcile a changed credential revision",
          error,
        );
      }
      this._onDidChangeConnections.fire();
      throw credentialCommitError;
    }
    if (credentialCommit !== undefined) {
      const { revision, generation } = credentialCommit;
      const id = canonicalConfig.id;
      if (!this._disposed && usesStoredCredentials(this.getConnection(id))) {
        if (this.getConnectionSessionGeneration(id) === generation) {
          await this.applyConnectionCredentialRevision(id, revision, true);
        } else if (this.credentialRevisions.get(id) !== revision) {
          // Don't install an older acknowledgement over a newer observed commit.
          await this.refreshConnectionCredentialRevision(id);
        }
      }
      this._onDidChangeConnections.fire();
      return sanitizeConnectionConfigForResponse(persistedConfig);
    }
    if (sessionChanged) {
      this.credentialRevisions.delete(canonicalConfig.id);
      this.markConnectionSessionChanged(canonicalConfig.id);
    }
    if (
      persistedConfig.useSecretStorage === false ||
      replacesSecretProfileWithSqlite
    ) {
      this.credentialRevisions.delete(canonicalConfig.id);
    }
    this.invalidateDriverStaticMetadata(canonicalConfig.id);
    if (
      sessionChanged &&
      (this.driverMap.has(canonicalConfig.id) ||
        this.isConnecting(canonicalConfig.id))
    ) {
      await this.disconnectFrom(canonicalConfig.id);
    }
    this._onDidChangeConnections.fire();
    return sanitizeConnectionConfigForResponse(persistedConfig);
  }
  async removeConnection(id: string): Promise<boolean> {
    this._assertNotDisposed();

    const removed = await this.store.mutateConnections((connections) => {
      const remaining = connections.filter(
        (connection) => connection.id !== id,
      );
      if (remaining.length === connections.length) return { result: false };
      // SecretStorage may be shared with workspaces and profiles we cannot
      // inspect. Removing a settings entry is not proof its secret is unused.
      return { connections: remaining, result: true };
    });
    if (!removed) {
      return false;
    }
    this._connectionsCache = null;
    this.credentialRevisions.delete(id);
    this.markConnectionSessionChanged(id);
    // Clear metadata even without an active driver. Do this after the settings
    // commit, so a rejected removal does not disconnect a usable connection.
    await this.disconnectFrom(id);
    this.automaticReconnectBlocks.delete(id);
    this.invalidateDriverStaticMetadata(id);
    await this._purgeHistoryForConnection(id);
    await this._purgeBookmarksForConnection(id);
    this._onDidChangeConnections.fire();
    return true;
  }

  async renameFolder(
    currentFolderName: string,
    nextFolderName: string,
  ): Promise<number> {
    this._assertNotDisposed();

    const sourceFolder = currentFolderName.trim();
    const targetFolder = nextFolderName.trim();
    if (!sourceFolder || !targetFolder || sourceFolder === targetFolder) {
      return 0;
    }

    const renamedCount = await this.store.mutateConnections((connections) => {
      let count = 0;
      const updated = connections.map((connection) => {
        if (connection.folder?.trim() !== sourceFolder) return connection;
        count += 1;
        return { ...connection, folder: targetFolder };
      });
      return { connections: count > 0 ? updated : undefined, result: count };
    });
    if (renamedCount === 0) return 0;
    this._connectionsCache = null;
    this._onDidChangeConnections.fire();
    return renamedCount;
  }

  async moveConnectionsToFolder(
    connectionIds: readonly string[],
    folderName?: string,
  ): Promise<number> {
    this._assertNotDisposed();

    const targetFolder = folderName?.trim() || undefined;
    const idsToMove = new Set(
      connectionIds.map((connectionId) => connectionId.trim()).filter(Boolean),
    );
    if (idsToMove.size === 0) {
      return 0;
    }

    const updatedCount = await this.store.mutateConnections((connections) => {
      let count = 0;
      const updated = connections.map((connection) => {
        if (!idsToMove.has(connection.id)) return connection;
        const currentFolder = connection.folder?.trim() || undefined;
        if (currentFolder === targetFolder) return connection;
        count += 1;
        return { ...connection, folder: targetFolder };
      });
      return { connections: count > 0 ? updated : undefined, result: count };
    });
    if (updatedCount === 0) return 0;
    this._connectionsCache = null;
    this._onDidChangeConnections.fire();
    return updatedCount;
  }

  async removeFolder(folderName: string): Promise<number> {
    this._assertNotDisposed();

    const targetFolder = folderName.trim();
    if (!targetFolder) {
      return 0;
    }

    const updatedCount = await this.store.mutateConnections((connections) => {
      let count = 0;
      const updated = connections.map((connection) => {
        if (connection.folder?.trim() !== targetFolder) return connection;
        count += 1;
        return { ...connection, folder: undefined };
      });
      return { connections: count > 0 ? updated : undefined, result: count };
    });
    if (updatedCount === 0) return 0;
    this._connectionsCache = null;
    this._onDidChangeConnections.fire();
    return updatedCount;
  }

  async _hydratePassword(
    config: ConnectionConfig,
    onSecretRead?: (stored: string | undefined) => void,
  ): Promise<ConnectionConfig> {
    if (
      config.useSecretStorage === false ||
      config.type === "sqlite" ||
      shouldKeepHandWrittenSecretsInSettings(config)
    ) {
      return config;
    }
    let stored: string | undefined;
    try {
      stored = await this.store.getSecret(config.id);
      this._secretReadFailures.delete(config.id);
    } catch (error) {
      if (
        config.useSecretStorage === true ||
        config.secretStorageProfile !== undefined
      )
        throw error;
      this._secretReadFailures.add(config.id);
      logger.error(
        `Could not read Secret Storage for connection "${config.id}"`,
        error,
      );
      return config;
    }
    assertConnectionSecretBinding(config, stored);
    onSecretRead?.(stored);
    if (config.useSecretStorage !== true && stored === undefined) {
      return config;
    }
    const secrets = parseStoredConnectionSecrets(stored);
    const ssh = config.ssh
      ? {
          ...config.ssh,
          password: secrets.sshPassword ?? config.ssh.password,
          privateKey: secrets.sshPrivateKey ?? config.ssh.privateKey,
          passphrase: secrets.sshPassphrase ?? config.ssh.passphrase,
        }
      : undefined;
    return {
      ...config,
      password: secrets.password ?? config.password ?? "",
      apiKey: secrets.apiKey ?? config.apiKey,
      awsAccessKeyId: secrets.awsAccessKeyId ?? config.awsAccessKeyId,
      awsSecretAccessKey:
        secrets.awsSecretAccessKey ?? config.awsSecretAccessKey,
      awsSessionToken: secrets.awsSessionToken ?? config.awsSessionToken,
      connectionUri: resolveStoredCredentialBearingUri(
        config.connectionUri,
        secrets.connectionUri,
      ),
      uri: resolveStoredCredentialBearingUri(config.uri, secrets.uri),
      endpoint: resolveStoredCredentialBearingUri(
        config.endpoint,
        secrets.endpoint,
      ),
      awsEndpoint: resolveStoredCredentialBearingUri(
        config.awsEndpoint,
        secrets.awsEndpoint,
      ),
      ssh,
      tls:
        config.tls !== undefined
          ? {
              ...config.tls,
              keyPassphrase:
                secrets.tlsKeyPassphrase ?? config.tls.keyPassphrase,
            }
          : config.tls,
    };
  }
  private async _purgeEntriesForConnection<
    T extends {
      connectionId: string;
    },
  >(
    connectionId: string,
    read: () => T[],
    write: (entries: T[]) => Promise<void>,
    fire: () => void,
  ): Promise<void> {
    const all = read();
    const filtered = all.filter((e) => e.connectionId !== connectionId);
    if (filtered.length !== all.length) {
      await write(filtered);
      fire();
    }
  }
  private async _purgeHistoryForConnection(
    connectionId: string,
  ): Promise<void> {
    await this._enqueueHistoryMutation(() =>
      this._purgeEntriesForConnection(
        connectionId,
        () => this.store.readHistory(),
        (entries) => this.store.writeHistory(entries),
        () => this._onDidChangeHistory.fire(),
      ),
    );
  }
  getDriverTimeoutSettings() {
    return this.store.getTimeoutSettings();
  }

  private createDriver(config: ConnectionConfig): IDBDriver {
    const timeoutSettingsProvider = () => this.getDriverTimeoutSettings();

    const driver = (() => {
      switch (config.type) {
        case "mysql":
          return new MySQLDriver(config, timeoutSettingsProvider);
        case "pg":
          return new PostgresDriver(config, timeoutSettingsProvider);
        case "sqlite":
          return new SQLiteDriver(config, timeoutSettingsProvider);
        case "mssql":
          return new MSSQLDriver(config, timeoutSettingsProvider);
        case "oracle":
          return new OracleDriver(config, timeoutSettingsProvider);
        case "mongodb":
          return new MongoDBDriver(config, timeoutSettingsProvider);
        case "redis":
          return new RedisDriver(config, timeoutSettingsProvider);
        case "elasticsearch":
          return new ElasticsearchDriver(config, timeoutSettingsProvider);
        case "dynamodb":
          return new DynamoDBDriver(config);
        default: {
          const unknownType: never = config.type;
          throw new Error(`[RapiDB] Unknown driver type: ${unknownType}`);
        }
      }
    })();

    return createTimeoutAwareDriver(driver, timeoutSettingsProvider);
  }

  private buildConnectionSshSettings(
    config: ConnectionConfig,
  ): ConnectionSshSettings | undefined {
    if (!config.ssh) {
      return undefined;
    }

    const ssh = config.ssh;
    const host = ssh.host?.trim();
    const port = ssh.port ?? 22;
    const username = ssh.username?.trim();
    const fingerprintSha256 = ssh.hostFingerprintSha256?.trim();
    const hostVerificationMode =
      ssh.hostVerificationMode === "trustOnFirstUse"
        ? "trustOnFirstUse"
        : "manual";
    if (
      !host ||
      !port ||
      !username ||
      (hostVerificationMode === "manual" && !fingerprintSha256)
    ) {
      throw new Error("[RapiDB] SSH settings are incomplete.");
    }
    const readyTimeoutMs = this.store.getTimeoutSettings().connectionTimeoutMs;

    if (ssh.authMethod === "password") {
      if (!ssh.password) {
        throw new Error("[RapiDB] SSH password is missing.");
      }

      return {
        host,
        port,
        username,
        hostVerificationMode,
        fingerprintSha256,
        readyTimeoutMs,
        auth: {
          kind: "password",
          password: ssh.password,
        },
      };
    }

    if (!ssh.privateKey) {
      throw new Error("[RapiDB] SSH private key is missing.");
    }

    return {
      host,
      port,
      username,
      hostVerificationMode,
      fingerprintSha256,
      readyTimeoutMs,
      auth: {
        kind: "privateKey",
        privateKey: ssh.privateKey,
        passphrase: ssh.passphrase,
      },
    };
  }

  private resolveMongoRemoteTarget(config: ConnectionConfig): {
    host: string;
    port: number;
  } {
    return resolveMongoRemoteTarget(config);
  }

  private resolveRedisRemoteTarget(config: ConnectionConfig): {
    host: string;
    port: number;
  } {
    if (config.connectionUri) {
      const parsed = new URL(config.connectionUri);
      return {
        host: parsed.hostname.replace(/^\[|\]$/g, ""),
        port: parsed.port ? Number.parseInt(parsed.port, 10) : 6379,
      };
    }

    return {
      host: config.host?.trim() || "127.0.0.1",
      port: config.port ?? 6379,
    };
  }

  private resolveUrlRemoteTarget(
    value: string | undefined,
    defaultPort: number,
  ): { host: string; port: number } | undefined {
    return resolveUrlRemoteTarget(value, defaultPort);
  }

  private resolveElasticsearchRemoteTarget(
    config: ConnectionConfig,
  ): { host: string; port: number } | undefined {
    return (
      this.resolveUrlRemoteTarget(
        config.connectionUri ?? config.endpoint,
        isConnectionTlsEnabled(resolveConnectionTlsMode(config)) ? 443 : 9200,
      ) ??
      (config.host?.trim()
        ? {
            host: config.host.trim(),
            port: config.port ?? 9200,
          }
        : undefined)
    );
  }

  private resolveTcpRemoteTarget(config: ConnectionConfig): {
    host: string;
    port: number;
  } {
    switch (config.type) {
      case "pg":
        return {
          host: config.host?.trim() || "localhost",
          port: resolvePostgresPort(config.port),
        };
      case "mysql":
        return {
          host: config.host?.trim() || "localhost",
          port: config.port ?? 3306,
        };
      case "mssql":
        return {
          host: config.host?.trim() || "localhost",
          port: config.port ?? 1433,
        };
      case "oracle":
        return {
          host: config.host?.trim() || "localhost",
          port: config.port ?? 1521,
        };
      case "mongodb":
        return this.resolveMongoRemoteTarget(config);
      case "redis":
        return this.resolveRedisRemoteTarget(config);
      case "elasticsearch": {
        const remoteTarget = this.resolveElasticsearchRemoteTarget(config);
        if (remoteTarget) {
          return remoteTarget;
        }

        throw new Error(
          "[RapiDB] Elasticsearch over SSH requires a fixed host, endpoint, or connection URI when Cloud ID is not used.",
        );
      }
      default: {
        const unsupported = config.type;
        throw new Error(
          `[RapiDB] SSH TCP forwarding is not supported for ${unsupported}.`,
        );
      }
    }
  }

  private resolveSshRuntimeRequest(
    config: ConnectionConfig,
  ): SshRuntimeRequest {
    switch (config.type) {
      case "pg":
      case "mysql":
      case "mssql":
      case "oracle":
      case "mongodb":
      case "redis": {
        const remoteTarget = this.resolveTcpRemoteTarget(config);
        return {
          kind: "tcpForward",
          remoteHost: remoteTarget.host,
          remotePort: remoteTarget.port,
        };
      }
      case "elasticsearch": {
        if (config.cloudId) {
          return { kind: "httpAgent" };
        }

        const remoteTarget = this.resolveTcpRemoteTarget(config);
        return {
          kind: "tcpForward",
          remoteHost: remoteTarget.host,
          remotePort: remoteTarget.port,
        };
      }
      default:
        throw new Error(
          `[RapiDB] SSH is not supported for ${config.type} connections.`,
        );
    }
  }

  private rewriteUriHostPort(
    value: string | undefined,
    host: string,
    port: number,
  ): string | undefined {
    if (!value) {
      return undefined;
    }

    const url = new URL(value);
    url.hostname = host;
    url.port = String(port);
    return url.toString();
  }

  private applySshRuntimeToConfig(
    config: ConnectionConfig,
    runtime: SshRuntime,
  ): DriverConnectionConfig {
    const runtimeConfig = config as DriverConnectionConfig;
    if (runtime.transport.kind === "httpAgent") {
      return {
        ...config,
        runtimeOverrides: {
          ...runtimeConfig.runtimeOverrides,
          transport: runtime.transport,
        },
      } as DriverConnectionConfig;
    }

    const remoteTarget =
      config.type === "pg"
        ? { host: runtime.transport.remoteHost }
        : this.resolveTcpRemoteTarget(config);
    const baseConfig: DriverConnectionConfig = {
      ...config,
      host: runtime.transport.localHost,
      port: runtime.transport.localPort,
      runtimeOverrides: {
        ...runtimeConfig.runtimeOverrides,
        transport: runtime.transport,
      },
    };

    switch (config.type) {
      case "pg":
      case "mysql":
        baseConfig.runtimeOverrides = {
          ...baseConfig.runtimeOverrides,
          tlsServername: remoteTarget.host,
        };
        break;
      case "mssql":
        baseConfig.runtimeOverrides = {
          ...baseConfig.runtimeOverrides,
          mssqlServerName: remoteTarget.host,
        };
        break;
      case "mongodb": {
        const rewrittenConnectionUri = this.rewriteUriHostPort(
          config.connectionUri,
          runtime.transport.localHost,
          runtime.transport.localPort,
        );
        const rewrittenLegacyUri = this.rewriteUriHostPort(
          config.uri,
          runtime.transport.localHost,
          runtime.transport.localPort,
        );

        return {
          ...baseConfig,
          runtimeOverrides: {
            ...baseConfig.runtimeOverrides,
            tlsServername: remoteTarget.host,
          },
          connectionUri: rewrittenConnectionUri,
          uri: rewrittenLegacyUri,
          directConnection: true,
        };
      }
      case "redis":
        return {
          ...baseConfig,
          runtimeOverrides: {
            ...baseConfig.runtimeOverrides,
            tlsServername: remoteTarget.host,
          },
          connectionUri: this.rewriteUriHostPort(
            config.connectionUri,
            runtime.transport.localHost,
            runtime.transport.localPort,
          ),
        };
      case "elasticsearch":
        return {
          ...baseConfig,
          runtimeOverrides: {
            ...baseConfig.runtimeOverrides,
            tlsServername: remoteTarget.host,
          },
          connectionUri: this.rewriteUriHostPort(
            config.connectionUri,
            runtime.transport.localHost,
            runtime.transport.localPort,
          ),
          endpoint: this.rewriteUriHostPort(
            config.endpoint,
            runtime.transport.localHost,
            runtime.transport.localPort,
          ),
        };
      default:
        break;
    }

    return baseConfig;
  }

  private async prepareDriverConfig(
    config: ConnectionConfig,
    signal?: AbortSignal,
  ): Promise<{
    config: DriverConnectionConfig;
    runtime?: SshRuntime;
  }> {
    const sshSettings = this.buildConnectionSshSettings(config);
    if (!sshSettings) {
      return {
        config: config as DriverConnectionConfig,
      };
    }

    const dynamoDBSshEndpoint =
      config.type === "dynamodb"
        ? await resolveDynamoDBSshEndpoint(config, signal)
        : undefined;
    signal?.throwIfAborted();
    const request =
      dynamoDBSshEndpoint?.request ?? this.resolveSshRuntimeRequest(config);
    const runtime = signal
      ? await this.createSshRuntimeForConnection(sshSettings, request, {
          signal,
        })
      : await this.createSshRuntimeForConnection(sshSettings, request);

    try {
      return {
        config: dynamoDBSshEndpoint
          ? {
              ...config,
              runtimeOverrides: {
                transport: runtime.transport,
                dynamoDBSshEndpoint,
              },
            }
          : this.applySshRuntimeToConfig(config, runtime),
        runtime,
      };
    } catch (error) {
      await this.disposeUnboundConnectionResources(undefined, runtime);
      throw error;
    }
  }

  private async persistTrustedSshFingerprintIfNeeded(
    config: ConnectionConfig,
    fingerprintSha256: string,
    signal: AbortSignal,
  ): Promise<void> {
    const ssh = config.ssh;
    if (ssh?.hostVerificationMode !== "trustOnFirstUse") return;
    const verifiedFingerprint =
      normalizeSshFingerprintSha256(fingerprintSha256);
    const connectionId = config.id;
    let expectedWrite: ConnectionConfig | undefined;
    let changed: boolean;
    try {
      changed = await this.store.mutateConnections((connections) => {
        signal.throwIfAborted();
        const index = connections.findIndex((c) => c.id === connectionId);
        const connection = connections[index];
        const currentSsh = connection?.ssh;
        const currentFingerprint = currentSsh?.hostFingerprintSha256
          ? normalizeSshFingerprintSha256(currentSsh.hostFingerprintSha256)
          : undefined;
        if (
          currentSsh?.hostVerificationMode !== "trustOnFirstUse" ||
          currentSsh.host?.trim() !== ssh.host?.trim() ||
          (currentSsh.port ?? 22) !== (ssh.port ?? 22) ||
          currentSsh.username?.trim() !== ssh.username?.trim() ||
          (ssh.hostFingerprintSha256?.trim() &&
            !currentSsh.hostFingerprintSha256?.trim()) ||
          (currentSsh.hostFingerprintSha256?.trim() &&
            currentFingerprint !== verifiedFingerprint)
        ) {
          throw new Error(
            "[RapiDB] SSH trust settings changed during connection setup. Please retry.",
          );
        }
        if (currentFingerprint === verifiedFingerprint) {
          return { result: false };
        }
        const next = [...connections];
        next[index] = {
          ...connection,
          ssh: { ...currentSsh, hostFingerprintSha256: fingerprintSha256 },
        };
        expectedWrite = next[index];
        this.pendingTrustedFingerprintWrites.set(connectionId, expectedWrite);
        return { connections: next, result: true };
      });
    } finally {
      if (
        this.pendingTrustedFingerprintWrites.get(connectionId) === expectedWrite
      ) {
        this.pendingTrustedFingerprintWrites.delete(connectionId);
      }
    }
    if (!changed) return;
    this._connectionsCache = null;
    this.getConnections();
    this.invalidateDriverStaticMetadata(connectionId);
    this._onDidChangeConnections.fire();
  }

  private async resolveValidatedConnectionConfig(
    id: string,
    fallbackConfig: ConnectionConfig,
    connectEpoch: number,
  ): Promise<ConnectionConfig | null> {
    if (this._isStaleConnectEpoch(id, connectEpoch)) {
      return null;
    }

    const liveConfig = this.getConnection(id) ?? fallbackConfig;
    let legacySecret: string | undefined;
    const fullConfig = await this._hydratePassword(liveConfig, (stored) => {
      if (isUnboundLegacyConnectionSecret(liveConfig, stored)) {
        legacySecret = stored;
      }
      if (
        !this.credentialChangeSubscription ||
        this._isStaleConnectEpoch(id, connectEpoch)
      )
        return;
      const revision = readConnectionCredentialRevision(stored);
      if (!this.credentialRevisions.has(id)) {
        this.credentialRevisions.set(id, revision);
        return;
      }
      if (revision === this.credentialRevisions.get(id)) return;
      // A reconnect must never attach newly read credentials to an old query
      // or table binding, even if the storage event hasn't arrived yet.
      void this.applyConnectionCredentialRevision(id, revision).catch(
        (error) => {
          logger.error(
            "Failed to disconnect changed connection credentials",
            error,
          );
        },
      );
    });
    const validation = this.validationService.validate(fullConfig);
    if (!validation.valid) {
      throw new Error(validation.message ?? "Connection settings are invalid.");
    }
    if (legacySecret !== undefined) {
      await this.bindLegacySecretOnFirstUse(liveConfig, legacySecret);
    }

    return fullConfig;
  }

  // Trust on first use for secrets saved before target binding existed: bind
  // the document to the target it is being used with now, under the settings
  // lock, only if neither the profile's target nor the document changed since
  // they were read. Later target changes made outside Edit Connection are
  // then refused. If the binding cannot be written (Secret Storage failure,
  // read-only settings scope) the connection proceeds as before and the
  // binding is retried on the next use.
  private async bindLegacySecretOnFirstUse(
    config: ConnectionConfig,
    raw: string,
  ): Promise<void> {
    if (this.store.canMutateConnections?.() === false) {
      logger.warn(
        `Saved credentials of connection "${config.id}" are not yet bound to their target: this settings scope cannot be edited here.`,
      );
      return;
    }
    const target = connectionSecretTarget(config);
    try {
      await this.store.mutateConnections(async (current) => {
        const stored = current.find(
          (connection) => connection.id === config.id,
        );
        if (
          !stored ||
          connectionSecretTarget(stored) !== target ||
          !isUnboundLegacyConnectionSecret(stored, raw) ||
          (await this.store.getSecret(config.id)) !== raw
        ) {
          return { result: undefined };
        }
        return {
          result: undefined,
          commitSecretOnly: () =>
            this.store.storeSecret(
              config.id,
              bindConnectionSecret(stored, raw),
            ),
        };
      });
    } catch (error) {
      logger.error(
        `Could not bind saved credentials of connection "${config.id}" to their target; retrying on next use`,
        error,
      );
    }
  }

  private async connectPreparedDriver(
    config: ConnectionConfig,
    signal: AbortSignal,
    persistTrustedFingerprint = true,
  ): Promise<{
    driver: IDBDriver;
    runtime?: SshRuntime;
  }> {
    const prepared = await this.prepareDriverConfig(config, signal).catch(
      (error: unknown) => {
        throw redactDiagnosticValue(error, config);
      },
    );
    let driver: IDBDriver | undefined;
    let rejectAbort: ((reason: Error) => void) | undefined;
    let tunnelClosedError: Error | undefined;

    const onAbort = () => {
      void driver?.disconnect().catch(() => undefined);
      rejectAbort?.(new DOMException("Aborted", "AbortError"));
    };
    const tunnelCloseSubscription = prepared.runtime?.onDidClose?.((error) => {
      tunnelClosedError ??= new Error(
        "[RapiDB] SSH tunnel closed before the database connection was established.",
        { cause: error },
      );
      void driver?.disconnect().catch(() => undefined);
      rejectAbort?.(tunnelClosedError);
    });

    try {
      if (prepared.runtime && persistTrustedFingerprint) {
        await this.persistTrustedSshFingerprintIfNeeded(
          config,
          prepared.runtime.verifiedFingerprintSha256,
          signal,
        );
      }
      if (tunnelClosedError) throw tunnelClosedError;
      driver = this.createDriver(prepared.config);
      this.driverDiagnosticConfigs.set(driver, [config, prepared.config]);
      signal.addEventListener("abort", onAbort, { once: true });
      if (signal.aborted) {
        throw new DOMException("Aborted", "AbortError");
      }
      const abortPromise = new Promise<never>((_resolve, reject) => {
        rejectAbort = reject;
      });
      const pendingConnect = driver.connect().finally(async () => {
        if (signal.aborted || tunnelClosedError) {
          await this.disposeUnboundConnectionResources(
            driver,
            prepared.runtime,
          );
        }
      });
      await Promise.race([pendingConnect, abortPromise]);
      signal.throwIfAborted();
      if (tunnelClosedError) throw tunnelClosedError;
      const filePath = prepared.config.filePath;
      if (
        prepared.config.type === "sqlite" &&
        filePath &&
        filePath !== ":memory:"
      ) {
        const file = sqliteFileIdentity(filePath);
        if (file) this.sqliteDriverFiles.set(driver, file);
      }
      return { driver, runtime: prepared.runtime };
    } catch (err) {
      await this.disposeUnboundConnectionResources(driver, prepared.runtime);
      throw normalizeUnknownError(err, [config, prepared.config]);
    } finally {
      signal.removeEventListener("abort", onAbort);
      tunnelCloseSubscription?.dispose();
    }
  }

  private async disposeUnboundConnectionResources(
    driver?: IDBDriver,
    runtime?: SshRuntime,
  ): Promise<void> {
    if (driver) {
      await awaitBoundedCleanup(
        "Unbound database driver disconnect",
        () => driver.disconnect(),
        this.driverDiagnosticConfigs.get(driver),
      );
    }

    if (runtime) {
      await this.disposeSshRuntime(runtime, "Unbound SSH runtime disposal");
    }
  }

  private watchSshRuntime(
    id: string,
    runtime: SshRuntime,
    connectEpoch: number,
  ): void {
    runtime.onDidClose?.(() => {
      if (
        this._disposed ||
        this.disposedSshRuntimes.has(runtime) ||
        this.sshRuntimeMap.get(id) !== runtime ||
        this._isStaleConnectEpoch(id, connectEpoch)
      ) {
        return;
      }
      logger.warn(
        `SSH tunnel for connection "${id}" closed unexpectedly; disconnecting.`,
      );
      void this.disconnectFrom(id)
        .then(() => {
          if (!this._disposed) this._onDidChangeConnections.fire();
        })
        .catch((error) => {
          logger.error("Failed to disconnect after SSH tunnel closed", error);
        });
    });
  }

  private async disposeSshRuntime(
    runtime: SshRuntime,
    label: string,
  ): Promise<void> {
    if (this.disposedSshRuntimes.has(runtime)) return;
    this.disposedSshRuntimes.add(runtime);
    await awaitBoundedCleanup(label, () => runtime.dispose());
  }

  private finalizeConnectAttempt(id: string, connectEpoch: number): void {
    const pendingAttempt = this._connectingMap.get(id);
    if (pendingAttempt?.epoch === connectEpoch) {
      this._connectingMap.delete(id);
    }
    this._onDidChangeConnections.fire();
  }

  registerConnectionReleaseParticipant(
    participant: ConnectionReleaseParticipant,
  ): vscode.Disposable {
    this.releaseParticipants.add(participant);
    return {
      dispose: () => {
        this.releaseParticipants.delete(participant);
      },
    };
  }

  // SQLite folds a write-ahead log back into the database file only when the
  // last handle to close is one that can write. So every other holder lets
  // go first, within the cleanup budget: a slow or failing one does not hold
  // up the disconnect. Call the returned function once the driver is closed.
  private async releaseOtherHandles(
    id: string | undefined,
    sqliteFile?: string,
  ): Promise<() => void> {
    let finish!: () => void;
    const closed = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const label = `Release of other database handles${id === undefined ? "" : ` for ${id}`}`;
    await awaitBoundedCleanup(label, async () => {
      // Every participant is asked and waited for, also when one of them
      // throws or rejects, and every failure is reported.
      const results = await Promise.allSettled(
        [...this.releaseParticipants].map(async (release) =>
          release(id, closed, sqliteFile),
        ),
      );
      for (const result of results) {
        if (result.status === "rejected") {
          logger.error(`${label} failed during cleanup`, result.reason);
        }
      }
    });
    return finish;
  }

  private async disconnectRegisteredDriver(
    id: string,
    preserveConnectingAttempt = false,
  ): Promise<boolean> {
    const hadDriver = this.driverMap.has(id);
    const driver = this.driverMap.get(id);
    // Closing a lost driver may clear its reason. Keep it before teardown;
    // cleanup checks again in case an active SQLite query lost its session
    // during the disconnect.
    this.getAutomaticReconnectBlockReason(id);
    const owner = {
      epoch: this._connectionEpochMap.get(id),
      driver,
      runtime: this.sshRuntimeMap.get(id),
    };
    // Not asked again for a connection that disconnectAll() is closing: the
    // participants were asked once for all of those, and hold until the end.
    // Any other connection, such as one opened meanwhile, is asked for here.
    let releasedForAll = false;
    for (const ids of this.releasedForAll) {
      if (ids.has(id)) releasedForAll = true;
    }
    const driverClosed =
      this.releaseParticipants.size > 0 && !releasedForAll
        ? await this.releaseOtherHandles(
            id,
            driver && this.sqliteDriverFiles.get(driver),
          )
        : undefined;
    try {
      if (driver) {
        await awaitBoundedCleanup(
          `Driver disconnect for ${id}`,
          () => driver.disconnect(),
          this.getConnectionDiagnosticContext(id, driver),
        );
      }
    } finally {
      driverClosed?.();
    }

    await this._cleanupConnectionRuntimeState(
      id,
      preserveConnectingAttempt,
      owner,
    );
    return hadDriver;
  }

  beginConnect(
    id: string,
    intent: ConnectionConnectIntent = "automatic",
  ): ConnectAttempt {
    return this.beginConnectWithOwner(id, intent);
  }

  private beginConnectWithOwner(
    id: string,
    intent: ConnectionConnectIntent,
  ): ConnectAttempt & { epoch?: number } {
    this._assertNotDisposed();

    if (this._disconnectingMap.has(id)) {
      return {
        promise: Promise.reject(
          new Error(
            `[RapiDB] Disconnect in progress: ${id}. Retry Connect after it finishes.`,
          ),
        ),
        isNew: true,
      };
    }
    const reconnectBlock = this.getAutomaticReconnectBlockReason(id);
    if (intent === "automatic" && reconnectBlock) {
      return {
        promise: Promise.reject(new Error(reconnectBlock)),
        isNew: true,
      };
    }

    const pending = this._connectingMap.get(id);
    if (pending) {
      return { promise: pending.promise, isNew: false, epoch: pending.epoch };
    }
    if (this.isConnected(id)) {
      return { promise: Promise.resolve(), isNew: false };
    }
    let resolveAttempt!: () => void;
    let rejectAttempt!: (err: unknown) => void;
    const attempt = new Promise<void>((resolve, reject) => {
      resolveAttempt = resolve;
      rejectAttempt = reject;
    });
    const connectEpoch = this._nextConnectionEpoch(id);
    const ac = new AbortController();
    this._connectAbortControllerMap.set(id, ac);
    this._connectingMap.set(id, {
      promise: attempt,
      epoch: connectEpoch,
    });
    this._onDidInvalidateConnectionMetadata.fire(id);
    this._onDidChangeConnections.fire();
    void (async () => {
      this._secretReadFailures.delete(id);
      try {
        const legacy = this.getConnection(id);
        if (legacy) await this._migrateLegacyDynamoDBCredentialMode(legacy);
        const beforeMigration = this.getConnection(id);
        if (!beforeMigration) {
          throw new Error(`[RapiDB] Connection "${id}" not found`);
        }
        // Migration can publish a profile link while retaining the same
        // inline credentials. Capture the session key after that write.
        await this._migrateSingleConnectionSecretsIfNeeded(beforeMigration);
        const afterMigration = this.getConnection(id);
        if (
          this._isStaleConnectEpoch(id, connectEpoch) ||
          !afterMigration ||
          connectionSessionChanged(beforeMigration, afterMigration)
        ) {
          resolveAttempt();
          return;
        }
        const initializing = this.initializeConnectionCredentialRevision(id);
        if (initializing) await initializing;
        const targetSession = {
          key:
            connectionSessionKey(
              this.getConnection(id),
              this.getConnectionSessionNonce(id),
            ) ?? null,
          generation: this.getConnectionSessionGeneration(id),
        };
        if (this.driverMap.has(id)) {
          await this.disconnectRegisteredDriver(id, true);
        }
        if (this._isStaleConnectEpoch(id, connectEpoch)) {
          resolveAttempt();
          return;
        }
        // The session can be lost while replacing its driver, after the
        // initial check. Only an explicit Connect may replace it then.
        const replacementBlock = this.automaticReconnectBlocks.get(id);
        if (intent === "automatic" && replacementBlock) {
          throw new Error(replacementBlock);
        }
        const config = this.getConnection(id);
        if (!config) {
          throw new Error(`[RapiDB] Connection "${id}" not found`);
        }

        const fullConfig = await this.resolveValidatedConnectionConfig(
          id,
          config,
          connectEpoch,
        );
        // Hydration can reveal a legacy DynamoDB static pair without adding
        // a persisted mode. Check the settings snapshot here, then bind the
        // driver to its independently verified target after connecting.
        const currentSettings =
          fullConfig?.type === "dynamodb" ? this.getConnection(id) : fullConfig;
        if (
          !fullConfig ||
          this._isStaleConnectEpoch(id, connectEpoch) ||
          targetSession.key !==
            (connectionSessionKey(
              currentSettings ?? undefined,
              this.getConnectionSessionNonce(id),
            ) ?? null) ||
          targetSession.generation !== this.getConnectionSessionGeneration(id)
        ) {
          resolveAttempt();
          return;
        }

        const { driver, runtime } = await this.connectPreparedDriver(
          fullConfig,
          ac.signal,
        );
        const checkingRevision = this.credentialRevisionReads.get(id);
        const verified =
          !checkingRevision ||
          (await this.awaitCredentialRevisionReads(id, checkingRevision));

        if (
          !verified ||
          this._isStaleConnectEpoch(id, connectEpoch) ||
          targetSession.generation !==
            this.getConnectionSessionGeneration(id) ||
          targetSession.key !==
            (connectionSessionKey(
              this.getConnection(id),
              this.getConnectionSessionNonce(id),
            ) ?? null)
        ) {
          await this.disposeUnboundConnectionResources(driver, runtime);
          resolveAttempt();
          return;
        }

        const fingerprint = this.getDynamoDBTargetFingerprint(driver, runtime);
        const oldTargetKey = this.getQueryTargetSessionKey(id);
        let targetKey = targetSession.key;
        if (fullConfig.type === "dynamodb") {
          targetKey =
            targetSession.key && fingerprint
              ? dynamoDBSessionKey(targetSession.key, fingerprint)
              : null;
          if (targetSession.key && fingerprint) {
            this.rememberDynamoDBTarget(id, targetSession.key, fingerprint);
          }
        }
        this.driverTargetSessions.set(driver, {
          ...targetSession,
          key: targetKey,
        });
        this.driverMap.set(id, driver);
        if (intent === "explicit") this.automaticReconnectBlocks.delete(id);
        if (runtime) {
          this.sshRuntimeMap.set(id, runtime);
          this.watchSshRuntime(id, runtime, connectEpoch);
        }
        this._invalidateSchemaState(id);
        this._onDidInvalidateConnectionMetadata.fire(id);
        if (
          fullConfig.type === "dynamodb" &&
          oldTargetKey &&
          oldTargetKey !== targetKey
        ) {
          this._onDidChangeConnectionSession.fire(id);
        }
        this._onDidConnect.fire();
        resolveAttempt();
      } catch (err) {
        if (ac.signal.aborted && this._isStaleConnectEpoch(id, connectEpoch)) {
          resolveAttempt();
        } else {
          rejectAttempt(this._withSecretReadHint(id, err));
        }
      } finally {
        if (this._connectAbortControllerMap.get(id) === ac) {
          this._connectAbortControllerMap.delete(id);
        }
        this.finalizeConnectAttempt(id, connectEpoch);
      }
    })();
    return { promise: attempt, isNew: true, epoch: connectEpoch };
  }

  // Some cancelled connect attempts resolve normally. Only the attempt this
  // query joined may supply its driver, even after a same-target reconnect.
  async getDriverForQuery(
    id: string,
    expectedKey: string,
  ): Promise<IDBDriver | undefined> {
    if (!expectedKey) return;
    const initializing = this.initializeConnectionCredentialRevision(id);
    if (initializing && !(await initializing)) return undefined;
    if (this.getQueryTargetSessionKey(id) !== expectedKey) return undefined;
    const generation = this.getConnectionSessionGeneration(id);
    if (!this.isConnected(id)) {
      const attempt = this.beginConnectWithOwner(id, "automatic");
      await attempt.promise;
      if (
        attempt.epoch === undefined ||
        this._isStaleConnectEpoch(id, attempt.epoch)
      ) {
        return undefined;
      }
    }
    const driver = this.getDriver(id);
    if (
      !driver ||
      this.getConnectedDriverSessionKey(id, driver) !== expectedKey
    )
      return;
    await this.verifyLiveDynamoDBTarget(id, driver);
    const owner = this.driverTargetSessions.get(driver);
    return this.getDriver(id) === driver &&
      owner?.key === expectedKey &&
      owner.generation === generation &&
      generation === this.getConnectionSessionGeneration(id) &&
      this.getQueryTargetSessionKey(id) === expectedKey
      ? driver
      : undefined;
  }

  async verifyLiveDynamoDBTarget(id: string, driver: IDBDriver): Promise<void> {
    if (!driver.verifyDynamoDBTarget) return;
    try {
      const pinned = this.driverDiagnosticConfigs.get(driver)?.[0];
      if (pinned && resolveAwsCredentialMode(pinned) === "static") {
        const current = this.getConnection(id);
        if (current?.type !== "dynamodb")
          throw new DynamoDBTargetChangedError();
        const hydrated = await this._hydratePassword(current).catch((error) => {
          if (error instanceof ConnectionSecretBindingError) {
            throw new DynamoDBTargetChangedError();
          }
          throw error;
        });
        if (
          resolveAwsCredentialMode(hydrated) !== "static" ||
          hydrated.awsAccessKeyId?.trim() !== pinned.awsAccessKeyId?.trim() ||
          hydrated.awsSecretAccessKey?.trim() !==
            pinned.awsSecretAccessKey?.trim() ||
          hydrated.awsSessionToken?.trim() !== pinned.awsSessionToken?.trim()
        )
          throw new DynamoDBTargetChangedError();
      }
      if (
        this.getDriver(id) !== driver ||
        !this.getConnectedDriverSessionKey(id, driver)
      )
        throw new DynamoDBTargetChangedError();
      await driver.verifyDynamoDBTarget();
    } catch (error) {
      if (
        error instanceof DynamoDBTargetChangedError &&
        this.getDriver(id) === driver
      ) {
        const settingsKey = connectionSessionKey(
          this.getConnection(id),
          this.getConnectionSessionNonce(id),
        );
        if (settingsKey) this.rememberDynamoDBTarget(id, settingsKey, null);
        await this.invalidateCredentialSession(id, false);
      }
      throw error;
    }
  }
  async connectTo(
    id: string,
    intent: ConnectionConnectIntent = "automatic",
  ): Promise<void> {
    await this.beginConnect(id, intent).promise;
  }

  private acknowledgeSessionLoss(id: string): void {
    if (!this.automaticReconnectBlocks.has(id)) return;
    // Disconnect acknowledges the old session loss. Only an explicit Connect
    // may open its replacement; an existing tab may still target old state.
    this.automaticReconnectBlocks.set(
      id,
      "[RapiDB] Automatic reconnect is disabled after disconnecting the lost SQLite session. Use Connect to start a new session.",
    );
  }

  disconnectFrom(
    id: string,
    intent: ConnectionConnectIntent = "automatic",
  ): Promise<void> {
    const pending = this._disconnectingMap.get(id);
    if (pending) {
      if (intent === "explicit")
        return pending.then(() => {
          this.acknowledgeSessionLoss(id);
        });
      return pending;
    }
    let resolveDisconnect!: () => void;
    let rejectDisconnect!: (error: unknown) => void;
    const disconnect = new Promise<void>((resolve, reject) => {
      resolveDisconnect = resolve;
      rejectDisconnect = reject;
    });
    this._disconnectingMap.set(id, disconnect);
    this._onDidInvalidateConnectionMetadata.fire(id);
    void (async () => {
      try {
        this._nextConnectionEpoch(id);
        const hadPendingConnect = this._connectingMap.has(id);
        this._connectingMap.delete(id);

        const ac = this._connectAbortControllerMap.get(id);
        if (ac) ac.abort();

        const hadDriver = await this.disconnectRegisteredDriver(id);
        if (intent === "explicit") this.acknowledgeSessionLoss(id);
        if (hadDriver || hadPendingConnect) {
          this._onDidDisconnect.fire(id);
        }
        resolveDisconnect();
      } catch (error: unknown) {
        rejectDisconnect(error);
      } finally {
        this._disconnectingMap.delete(id);
      }
    })();
    return disconnect;
  }
  isConnected(id: string): boolean {
    return this.getDriver(id)?.isConnected() ?? false;
  }
  getConnectedCount(): number {
    return [...this.driverMap.keys()].filter((id) => this.isConnected(id))
      .length;
  }
  isConnecting(id: string): boolean {
    return this._connectingMap.has(id);
  }
  getDriver(id: string): IDBDriver | undefined {
    return this._disconnectingMap.has(id) ? undefined : this.driverMap.get(id);
  }

  getConnectedDriverSessionKey(
    id: string,
    driver: IDBDriver,
  ): string | undefined {
    if (
      this._disposed ||
      this.getDriver(id) !== driver ||
      !driver.isConnected()
    ) {
      return;
    }
    const owner = this.driverTargetSessions.get(driver);
    if (
      owner?.key &&
      owner.generation === this.getConnectionSessionGeneration(id) &&
      owner.key === this.getQueryTargetSessionKey(id)
    ) {
      return owner.key;
    }
  }

  getConnectionDiagnosticContext(
    id: string,
    driver = this.driverMap.get(id),
  ): unknown {
    // Do not call getConnections(): warming its cache can schedule migration.
    return (
      (driver && this.driverDiagnosticConfigs.get(driver)) ??
      this._connectionsCache?.find((config) => config.id === id)
    );
  }
  getAutomaticReconnectBlockReason(id: string): string | undefined {
    const reason = this.driverMap.get(id)?.getAutomaticReconnectBlockReason?.();
    if (reason && this.getConnection(id)) {
      this.automaticReconnectBlocks.set(id, reason);
    }
    return this.automaticReconnectBlocks.get(id);
  }

  private resolveDriverStaticMetadata(
    connectionId: string,
  ): DriverStaticMetadata | undefined {
    const driver = this.getDriver(connectionId);
    if (driver) {
      const capabilities = resolveDriverCapabilities(driver);
      return {
        manifest: resolveDriverEntityManifest(driver),
        capabilities,
        editorPresentation: capabilities?.editorPresentation,
      };
    }

    const cachedMetadata = this._driverStaticMetadataCache.get(connectionId);
    if (cachedMetadata) {
      return cachedMetadata;
    }

    const config = this.getConnection(connectionId);
    if (!config) {
      return undefined;
    }

    const metadataDriver = this.createDriver(config);
    const capabilities = resolveDriverCapabilities(metadataDriver);
    const metadata = {
      manifest: resolveDriverEntityManifest(metadataDriver),
      capabilities,
      editorPresentation: capabilities?.editorPresentation,
    };

    this._driverStaticMetadataCache.set(connectionId, metadata);

    return metadata;
  }

  getDriverCapabilities(connectionId: string): DriverCapabilities | undefined {
    return this.resolveDriverStaticMetadata(connectionId)?.capabilities;
  }

  getQueryEditorPresentation(connectionId: string) {
    return this.resolveDriverStaticMetadata(connectionId)?.editorPresentation;
  }

  getDriverEntityManifest(connectionId: string): DriverEntityManifest {
    return (
      this.resolveDriverStaticMetadata(connectionId)?.manifest ??
      DEFAULT_DRIVER_ENTITY_MANIFEST
    );
  }
  getSchema(connectionId: string): SchemaObjectEntry[] {
    return flattenSchemaSnapshot(this.getSchemaSnapshot(connectionId));
  }

  getSchemaSnapshot(connectionId: string): SchemaSnapshot {
    return this.getSchemaSnapshotState(connectionId).snapshot;
  }

  getSchemaSnapshotState(
    connectionId: string,
    scope?: ExplorerSchemaScope,
  ): SchemaSnapshotState {
    const state = this._schemaCacheMap.get(connectionId);
    if (!state) {
      return createEmptySchemaSnapshotState();
    }

    if (!scope) {
      return cloneSchemaSnapshotState(state);
    }

    if (isConnectionRootScope(scope)) {
      const rootState = state.scopes.get(
        getExplorerSchemaScopeKey(CONNECTION_ROOT_SCOPE),
      );
      return rootState
        ? cloneSchemaSnapshotState(rootState)
        : createEmptySchemaSnapshotState();
    }

    const scopedState = state.scopes.get(getExplorerSchemaScopeKey(scope));
    if (scopedState) {
      return cloneSchemaSnapshotState(scopedState);
    }

    if (state.status === "loading") {
      return createSchemaSnapshotState(
        createEmptySchemaSnapshot(),
        "loading",
        false,
      );
    }

    if (state.status === "error") {
      return createSchemaSnapshotState(
        createEmptySchemaSnapshot(),
        "error",
        false,
        state.error,
      );
    }

    return createEmptySchemaSnapshotState();
  }

  getTableDetailState(request: TableDetailRequest): TableDetailState {
    const entry = this._schemaCacheMap.get(request.connectionId);
    if (!entry) {
      return createEmptyTableDetailState(request);
    }

    const schemaEntry = entry.scopes.get(
      getExplorerSchemaScopeKey({
        kind: "schema",
        database: request.database,
        schema: request.schema,
      }),
    );
    const tableDetail = schemaEntry?.tableDetails.get(
      getTableDetailCacheKey(request),
    );

    if (tableDetail) {
      return cloneTableDetailState(tableDetail);
    }

    if (schemaEntry?.status === "loading") {
      return {
        ...createEmptyTableDetailState(request),
        status: "loading",
      };
    }

    if (schemaEntry?.status === "error") {
      return {
        ...createEmptyTableDetailState(request),
        status: "error",
        error: schemaEntry.error,
      };
    }

    return createEmptyTableDetailState(request);
  }

  ensureSchemaSnapshotLoading(connectionId: string): void {
    this.ensureSchemaScopeLoading(
      connectionId,
      createConnectionRootSchemaScope(),
    );
  }

  ensureTableDetailLoading(request: TableDetailRequest): void {
    this.ensureSchemaScopeLoading(request.connectionId, {
      kind: "schema",
      database: request.database,
      schema: request.schema,
    });

    const driver = this.getDriver(request.connectionId);
    const config = this.getConnection(request.connectionId);
    if (!driver || !config) {
      return;
    }

    const entry = this._getOrCreateSchemaCacheEntry(
      request.connectionId,
      config,
    );
    const schemaEntry = this._getOrCreateScopeEntry(
      entry,
      {
        kind: "schema",
        database: request.database,
        schema: request.schema,
      },
      getConfiguredDefaultDatabaseName(config) === request.database,
    );
    const tableDetailKey = getTableDetailCacheKey(request);
    let tableDetailEntry = schemaEntry.tableDetails.get(tableDetailKey);

    if (!tableDetailEntry || tableDetailEntry.generation !== entry.generation) {
      tableDetailEntry = createInternalTableDetailCacheEntry(
        request,
        entry.generation,
      );
      schemaEntry.tableDetails.set(tableDetailKey, tableDetailEntry);
    }

    if (tableDetailEntry.loading || tableDetailEntry.status === "loaded") {
      return;
    }

    if (tableDetailEntry.status === "error") {
      return;
    }

    tableDetailEntry.status = "loading";
    tableDetailEntry.isPartial = false;
    delete tableDetailEntry.error;
    tableDetailEntry.snapshot = {
      columns: { status: "loading", items: [] },
      constraints: { status: "loading", items: [] },
      indexes: { status: "loading", items: [] },
      triggers: { status: "loading", items: [] },
    };
    tableDetailEntry.waitingForSchema = schemaEntry.loading;
    this._onDidChangeSchemaState.fire(request.connectionId);

    let loadPromise: Promise<void> | null = null;
    loadPromise = (async () => {
      try {
        if (tableDetailEntry.waitingForSchema) {
          try {
            await tableDetailEntry.waitingForSchema;
          } catch {}
        }
        tableDetailEntry.waitingForSchema = null;

        if (
          !this._isLiveTableDetailEntry(
            request.connectionId,
            entry,
            schemaEntry,
            tableDetailKey,
            tableDetailEntry,
          )
        ) {
          return;
        }

        if (
          schemaEntry.status === "error" &&
          !schemaEntry.fragment.schema?.objects.some(
            (object) =>
              object.name === request.table &&
              object.type === request.objectKind,
          )
        ) {
          tableDetailEntry.status = "error";
          tableDetailEntry.error =
            schemaEntry.error ??
            `Failed to load schema ${request.database}.${request.schema}`;
          return;
        }

        const nextState = await loadTableDetail(driver, request);
        if (
          !this._isLiveTableDetailEntry(
            request.connectionId,
            entry,
            schemaEntry,
            tableDetailKey,
            tableDetailEntry,
          )
        ) {
          return;
        }

        tableDetailEntry.snapshot = nextState.snapshot;
        tableDetailEntry.status = nextState.status;
        tableDetailEntry.isPartial = nextState.isPartial;
        tableDetailEntry.error = nextState.error;
      } catch (err: unknown) {
        if (
          !this._isLiveTableDetailEntry(
            request.connectionId,
            entry,
            schemaEntry,
            tableDetailKey,
            tableDetailEntry,
          )
        ) {
          return;
        }

        const error = normalizeUnknownError(err);
        tableDetailEntry.status = "error";
        tableDetailEntry.isPartial = false;
        tableDetailEntry.error = error.message;
      } finally {
        if (
          loadPromise &&
          this._isLiveTableDetailEntry(
            request.connectionId,
            entry,
            schemaEntry,
            tableDetailKey,
            tableDetailEntry,
          ) &&
          tableDetailEntry.loading === loadPromise
        ) {
          tableDetailEntry.loading = null;
        }
        this._onDidChangeSchemaState.fire(request.connectionId);
      }
    })();

    tableDetailEntry.loading = loadPromise;
  }

  private _startScopeLoadForScope(
    connectionId: string,
    scope: ExplorerSchemaScope,
    configuredDefaultDatabase: string,
  ): void {
    switch (scope.kind) {
      case "connectionRoot":
        this._startRootSchemaLoad(connectionId, false);
        return;
      case "database": {
        this._startRootSchemaLoad(connectionId, false);
        const loadMode: DatabaseLoadMode =
          configuredDefaultDatabase === scope.database
            ? "baseline"
            : "expanded";
        this._startDatabaseScopeLoad(
          connectionId,
          scope.database,
          false,
          loadMode === "baseline",
          loadMode,
        );
        return;
      }
      case "schema":
        this._startRootSchemaLoad(connectionId, false);
        this._startSchemaScopeLoad(
          connectionId,
          scope.database,
          scope.schema,
          false,
          configuredDefaultDatabase === scope.database,
        );
        return;
    }
  }

  ensureSchemaScopeLoading(
    connectionId: string,
    scope: ExplorerSchemaScope,
  ): void {
    this.markSchemaScopeExpanded(connectionId, scope);
    this.warmSchemaScope(connectionId, scope);
  }

  warmSchemaScope(connectionId: string, scope: ExplorerSchemaScope): void {
    const config = this.getConnection(connectionId);
    const configuredDefaultDatabase = config
      ? getConfiguredDefaultDatabaseName(config)
      : "";

    this._startScopeLoadForScope(
      connectionId,
      scope,
      configuredDefaultDatabase,
    );
  }

  markSchemaScopeExpanded(
    connectionId: string,
    scope: ExplorerSchemaScope,
  ): void {
    const expandedScopeKeys = this._getExpandedScopeKeys(connectionId);
    expandedScopeKeys.add(getExplorerSchemaScopeKey(scope));

    const entry = this._schemaCacheMap.get(connectionId);
    if (entry) {
      entry.expandedScopeKeys = expandedScopeKeys;
    }
  }

  markSchemaScopeCollapsed(
    connectionId: string,
    scope: ExplorerSchemaScope,
  ): void {
    const expandedScopeKeys = this._getExpandedScopeKeys(connectionId);

    for (const expandedScopeKey of [...expandedScopeKeys]) {
      if (
        expandedScopeKey === getExplorerSchemaScopeKey(CONNECTION_ROOT_SCOPE)
      ) {
        continue;
      }

      const expandedScope = parseExplorerSchemaScopeKey(expandedScopeKey);
      if (!expandedScope) {
        expandedScopeKeys.delete(expandedScopeKey);
        continue;
      }

      if (
        expandedScopeKey === getExplorerSchemaScopeKey(scope) ||
        isDescendantScope(expandedScope, scope)
      ) {
        expandedScopeKeys.delete(expandedScopeKey);
      }
    }

    const entry = this._schemaCacheMap.get(connectionId);
    if (!entry) {
      return;
    }

    entry.expandedScopeKeys = expandedScopeKeys;
  }

  isSchemaScopeExpanded(
    connectionId: string,
    scope: ExplorerSchemaScope,
  ): boolean {
    const expandedScopeKeys = this._getExpandedScopeKeys(connectionId);
    return expandedScopeKeys.has(getExplorerSchemaScopeKey(scope));
  }

  refreshSchemaCache(request?: string | RefreshSchemaRequest): void {
    const connectionId =
      typeof request === "string" ? request : request?.connectionId;

    const connectionIds = connectionId
      ? [connectionId]
      : [
          ...new Set([
            ...this.getConnections().map((connection) => connection.id),
            ...this._schemaCacheMap.keys(),
            ...this._schemaGenerationMap.keys(),
          ]),
        ];

    for (const nextConnectionId of connectionIds) {
      this._invalidateSchemaState(nextConnectionId, true);
      this._restoreExpandedSchemaLoads(nextConnectionId);
    }

    this._onDidRefreshSchemas.fire(connectionId);
  }

  async getSchemaAsync(
    connectionId: string,
    database?: string,
  ): Promise<SchemaObjectEntry[]> {
    if (database !== undefined) {
      const scope = { kind: "database", database } as const;
      const scopeKey = getExplorerSchemaScopeKey(scope);
      const getScope = () =>
        this._schemaCacheMap.get(connectionId)?.scopes.get(scopeKey);
      const inFlight = getScope()?.loading;
      if (inFlight) await inFlight;
      // Query completion needs objects in the whole target database, not just
      // the first schema preloaded for a lazily expanded Explorer database.
      if (!inFlight || getScope()?.status !== "error") {
        this._startDatabaseScopeLoad(
          connectionId,
          database,
          true,
          false,
          "baseline",
        );
        await getScope()?.loading;
      }
      return flattenSchemaSnapshot(
        this.getSchemaSnapshotState(connectionId, scope).snapshot,
      );
    }
    const snapshot = await this.getSchemaSnapshotAsync(connectionId);
    return flattenSchemaSnapshot(snapshot);
  }

  async getSchemaSnapshotAsync(connectionId: string): Promise<SchemaSnapshot> {
    this._startRootSchemaLoad(connectionId, true);
    const entry = this._schemaCacheMap.get(connectionId);
    if (entry?.loading) {
      try {
        await entry.loading;
      } catch {}
    }
    return this.getSchemaSnapshot(connectionId);
  }

  private _getSchemaGeneration(connectionId: string): number {
    return this._schemaGenerationMap.get(connectionId) ?? 0;
  }

  private _getExpandedScopeKeys(connectionId: string): Set<SchemaScopeKey> {
    let expandedScopeKeys = this._schemaExpandedScopeKeyMap.get(connectionId);
    if (!expandedScopeKeys) {
      expandedScopeKeys = new Set<SchemaScopeKey>([
        getExplorerSchemaScopeKey(CONNECTION_ROOT_SCOPE),
      ]);
      this._schemaExpandedScopeKeyMap.set(connectionId, expandedScopeKeys);
    }

    return expandedScopeKeys;
  }

  private _invalidateSchemaState(
    connectionId: string,
    retainSnapshot = false,
  ): void {
    const previous = retainSnapshot
      ? this._schemaCacheMap.get(connectionId)
      : undefined;
    this._schemaGenerationMap.set(
      connectionId,
      this._getSchemaGeneration(connectionId) + 1,
    );
    this._schemaCacheMap.delete(connectionId);
    if (previous) {
      const next = createConnectionSchemaCacheEntry(
        this._getSchemaGeneration(connectionId),
        this._getExpandedScopeKeys(connectionId),
        previous.defaultDatabaseName,
      );
      for (const scope of previous.scopes.values()) {
        if (!scope.retainOnCollapse && !next.expandedScopeKeys.has(scope.key)) {
          continue;
        }
        next.scopes.set(
          scope.key,
          createScopedSchemaCacheEntry(
            scope.scope,
            next.generation,
            { snapshot: scope.snapshot, status: "idle", isPartial: true },
            scope.fragment,
            scope.retainOnCollapse,
          ),
        );
      }
      next.snapshot = cloneSchemaSnapshot(previous.snapshot);
      this._schemaCacheMap.set(connectionId, next);
    }
    this._onDidChangeSchemaState.fire(connectionId);
  }

  private async _cleanupConnectionRuntimeState(
    connectionId: string,
    preserveConnectingAttempt: boolean,
    owner: {
      epoch: number | undefined;
      driver: IDBDriver | undefined;
      runtime: SshRuntime | undefined;
    },
  ): Promise<void> {
    if (
      this._connectionEpochMap.get(connectionId) === owner.epoch &&
      this.driverMap.get(connectionId) === owner.driver &&
      this.sshRuntimeMap.get(connectionId) === owner.runtime
    ) {
      this.getAutomaticReconnectBlockReason(connectionId);
      this.driverMap.delete(connectionId);
      this.sshRuntimeMap.delete(connectionId);
      if (!preserveConnectingAttempt) {
        this._connectingMap.delete(connectionId);
      }
      this.invalidateDriverStaticMetadata(connectionId);
      this._schemaCacheMap.delete(connectionId);
      this._schemaGenerationMap.delete(connectionId);
      this._schemaExpandedScopeKeyMap.delete(connectionId);
      this._onDidChangeSchemaState.fire(connectionId);
    }
    if (owner.runtime) {
      await this.disposeSshRuntime(
        owner.runtime,
        `SSH runtime disposal for ${connectionId}`,
      );
    }
  }

  private _restoreExpandedSchemaLoads(connectionId: string): void {
    if (!this.isConnected(connectionId)) {
      return;
    }

    this.ensureSchemaSnapshotLoading(connectionId);
    for (const scopeKey of this._getExpandedScopeKeys(connectionId)) {
      if (scopeKey === getExplorerSchemaScopeKey(CONNECTION_ROOT_SCOPE)) {
        continue;
      }

      const scope = parseExplorerSchemaScopeKey(scopeKey);
      if (!scope) {
        continue;
      }

      this.ensureSchemaScopeLoading(connectionId, scope);
    }
  }

  private _isLiveConnectionEntry(
    connectionId: string,
    entry: ConnectionSchemaCacheEntry,
  ): boolean {
    const live = this._schemaCacheMap.get(connectionId);
    if (
      live !== entry ||
      live?.generation !== entry.generation ||
      this._getSchemaGeneration(connectionId) !== entry.generation
    ) {
      return false;
    }

    return true;
  }

  private _isLiveScopeEntry(
    connectionId: string,
    entry: ConnectionSchemaCacheEntry,
    scopeEntry: InternalScopedSchemaCacheEntry,
  ): boolean {
    if (!this._isLiveConnectionEntry(connectionId, entry)) {
      return false;
    }

    return entry.scopes.get(scopeEntry.key) === scopeEntry;
  }

  private _isLiveTableDetailEntry(
    connectionId: string,
    entry: ConnectionSchemaCacheEntry,
    scopeEntry: InternalScopedSchemaCacheEntry,
    tableDetailKey: string,
    tableDetailEntry: InternalTableDetailCacheEntry,
  ): boolean {
    if (!this._isLiveScopeEntry(connectionId, entry, scopeEntry)) {
      return false;
    }

    return scopeEntry.tableDetails.get(tableDetailKey) === tableDetailEntry;
  }

  private _getOrCreateSchemaCacheEntry(
    connectionId: string,
    config: ConnectionConfig,
  ): ConnectionSchemaCacheEntry {
    const generation = this._getSchemaGeneration(connectionId);
    let entry = this._schemaCacheMap.get(connectionId);

    if (!entry || entry.generation !== generation) {
      entry = createConnectionSchemaCacheEntry(
        generation,
        this._getExpandedScopeKeys(connectionId),
        getConfiguredDefaultDatabaseName(config),
      );
      this._schemaCacheMap.set(connectionId, entry);
    }

    if (!entry.defaultDatabaseName) {
      entry.defaultDatabaseName = getConfiguredDefaultDatabaseName(config);
    }

    return entry;
  }

  private _getOrCreateScopeEntry(
    entry: ConnectionSchemaCacheEntry,
    scope: ExplorerSchemaScope,
    retainOnCollapse = false,
  ): InternalScopedSchemaCacheEntry {
    const scopeKey = getExplorerSchemaScopeKey(scope);
    let scopeEntry = entry.scopes.get(scopeKey);

    if (!scopeEntry || scopeEntry.generation !== entry.generation) {
      scopeEntry = createScopedSchemaCacheEntry(
        scope,
        entry.generation,
        createEmptySchemaSnapshotState(),
        {},
        retainOnCollapse,
      );
      entry.scopes.set(scopeKey, scopeEntry);
    }

    if (retainOnCollapse) {
      scopeEntry.retainOnCollapse = true;
    }

    return scopeEntry;
  }

  private _enterScopeLoadingState(
    connectionId: string,
    entry: ConnectionSchemaCacheEntry,
    scopeEntry: InternalScopedSchemaCacheEntry,
  ): void {
    scopeEntry.status = "loading";
    scopeEntry.isPartial = scopeEntry.snapshot.databases.length > 0;
    delete scopeEntry.error;
    this._commitAggregateSchemaState(connectionId, entry);
  }

  private _markScopeLoadError(
    connectionId: string,
    entry: ConnectionSchemaCacheEntry,
    scopeEntry: InternalScopedSchemaCacheEntry,
    err: unknown,
    commit = true,
  ): void {
    if (
      err instanceof PartialSchemaLoadError &&
      scopeEntry.scope.kind === "schema"
    ) {
      const schema = err.withCachedColumns(scopeEntry.fragment.schema);
      scopeEntry.snapshot = createScopeSnapshotForSchema(
        scopeEntry.scope.database,
        schema,
      );
      this._replaceSchemaScopeFragment(scopeEntry, schema);
    }
    const error = normalizeUnknownError(
      err,
      this.getConnectionDiagnosticContext(connectionId),
    );
    scopeEntry.status = "error";
    scopeEntry.fullyLoaded = false;
    scopeEntry.isPartial = scopeEntry.snapshot.databases.length > 0;
    scopeEntry.error = error.message;
    if (commit) {
      this._commitAggregateSchemaState(connectionId, entry);
    }
  }

  private _commitAggregateSchemaState(
    connectionId: string,
    entry: ConnectionSchemaCacheEntry,
    fireSchemaLoadEvent = false,
  ): boolean {
    if (!this._isLiveConnectionEntry(connectionId, entry)) {
      return false;
    }

    if (!this.isConnected(connectionId)) {
      return false;
    }

    const nextSnapshot = buildAggregateSchemaSnapshot(entry);
    const nextState = deriveAggregateSchemaState(entry, nextSnapshot);

    entry.snapshot = nextSnapshot;
    entry.status = nextState.status;
    entry.isPartial = nextState.isPartial;
    if (nextState.error) {
      entry.error = nextState.error;
    } else {
      delete entry.error;
    }

    this._onDidChangeSchemaState.fire(connectionId);
    if (fireSchemaLoadEvent) {
      this._onDidSchemaLoad.fire(connectionId);
    }
    return true;
  }

  private _startRootSchemaLoad(
    connectionId: string,
    allowRetry: boolean,
  ): void {
    const driver = this.getDriver(connectionId);
    const config = this.getConnection(connectionId);
    if (!driver || !config) {
      return;
    }

    const entry = this._getOrCreateSchemaCacheEntry(connectionId, config);
    const rootEntry = this._getOrCreateScopeEntry(
      entry,
      CONNECTION_ROOT_SCOPE,
      true,
    );

    if (entry.loading) {
      return;
    }

    const baselineKey = entry.defaultDatabaseName
      ? getExplorerSchemaScopeKey({
          kind: "database",
          database: entry.defaultDatabaseName,
        })
      : undefined;
    const baselineEntry = baselineKey
      ? entry.scopes.get(baselineKey)
      : undefined;

    if (
      rootEntry.status === "loaded" &&
      (!entry.defaultDatabaseName || baselineEntry?.status === "loaded")
    ) {
      return;
    }

    if (
      (rootEntry.status === "error" || baselineEntry?.status === "error") &&
      !allowRetry
    ) {
      return;
    }

    rootEntry.status = "loading";
    rootEntry.isPartial = rootEntry.snapshot.databases.length > 0;
    delete rootEntry.error;
    this._commitAggregateSchemaState(connectionId, entry);

    let rootLoadPromise: Promise<void> | null = null;
    rootLoadPromise = (async () => {
      try {
        const { catalogSnapshot, defaultDatabaseName } =
          await this._loadConnectionRootCatalog(driver, config);
        if (!this._isLiveScopeEntry(connectionId, entry, rootEntry)) {
          return;
        }

        entry.defaultDatabaseName = defaultDatabaseName;
        rootEntry.snapshot = catalogSnapshot;
        rootEntry.status = "loaded";
        rootEntry.isPartial = false;
        rootEntry.fullyLoaded = true;
        delete rootEntry.error;
        const databaseNames = new Set(
          catalogSnapshot.databases.map((database) => database.name),
        );
        for (const [key, cached] of entry.scopes) {
          if (
            cached.scope.kind !== "connectionRoot" &&
            !databaseNames.has(cached.scope.database)
          ) {
            entry.scopes.delete(key);
          }
        }

        if (defaultDatabaseName) {
          const defaultDatabaseEntry = this._getOrCreateScopeEntry(
            entry,
            {
              kind: "database",
              database: defaultDatabaseName,
            },
            true,
          );

          defaultDatabaseEntry.retainOnCollapse = true;
          if (
            !defaultDatabaseEntry.loading &&
            defaultDatabaseEntry.status !== "loaded"
          ) {
            defaultDatabaseEntry.status = "loading";
            defaultDatabaseEntry.isPartial =
              defaultDatabaseEntry.snapshot.databases.length > 0;
            delete defaultDatabaseEntry.error;
          }
        }

        if (!this._commitAggregateSchemaState(connectionId, entry)) {
          return;
        }

        if (!defaultDatabaseName) {
          return;
        }

        this._startDatabaseScopeLoad(
          connectionId,
          defaultDatabaseName,
          true,
          true,
          "baseline",
        );

        const liveBaselineEntry = entry.scopes.get(
          getExplorerSchemaScopeKey({
            kind: "database",
            database: defaultDatabaseName,
          }),
        );
        if (liveBaselineEntry?.loading) {
          try {
            await liveBaselineEntry.loading;
          } catch {}
        }
      } catch (err: unknown) {
        if (!this._isLiveScopeEntry(connectionId, entry, rootEntry)) {
          return;
        }

        const error = normalizeUnknownError(
          err,
          this.getConnectionDiagnosticContext(connectionId, driver),
        );
        rootEntry.status = "error";
        rootEntry.isPartial = rootEntry.snapshot.databases.length > 0;
        rootEntry.error = error.message;
        this._commitAggregateSchemaState(connectionId, entry);
      } finally {
        if (
          rootLoadPromise &&
          this._schemaCacheMap.get(connectionId) === entry &&
          entry.loading === rootLoadPromise
        ) {
          entry.loading = null;
        }
      }
    })();

    entry.loading = rootLoadPromise;
  }

  private _prepareScopeLoadContext(
    connectionId: string,
    scope: ExplorerSchemaScope,
    allowRetry: boolean,
    retainOnCollapse: boolean,
  ):
    | {
        driver: IDBDriver;
        entry: ConnectionSchemaCacheEntry;
        scopeEntry: InternalScopedSchemaCacheEntry;
      }
    | undefined {
    const driver = this.getDriver(connectionId);
    const config = this.getConnection(connectionId);
    if (!driver || !config) {
      return undefined;
    }

    const entry = this._getOrCreateSchemaCacheEntry(connectionId, config);
    const scopeEntry = this._getOrCreateScopeEntry(
      entry,
      scope,
      retainOnCollapse,
    );

    if (retainOnCollapse) {
      scopeEntry.retainOnCollapse = true;
    }

    if (scopeEntry.loading) {
      return undefined;
    }

    if (scopeEntry.status === "error" && !allowRetry) {
      return undefined;
    }

    return { driver, entry, scopeEntry };
  }

  private _startDatabaseScopeLoad(
    connectionId: string,
    databaseName: string,
    allowRetry: boolean,
    retainOnCollapse: boolean,
    loadMode: DatabaseLoadMode,
  ): void {
    const databaseScope: ExplorerSchemaScope = {
      kind: "database",
      database: databaseName,
    };
    const scopeContext = this._prepareScopeLoadContext(
      connectionId,
      databaseScope,
      allowRetry,
      retainOnCollapse,
    );
    if (!scopeContext) {
      return;
    }
    const { driver, entry, scopeEntry: databaseEntry } = scopeContext;

    if (databaseEntry.status === "loaded") {
      if (loadMode === "expanded" || databaseEntry.fullyLoaded) {
        return;
      }
    }

    this._enterScopeLoadingState(connectionId, entry, databaseEntry);

    let databaseLoadPromise: Promise<void> | null = null;
    databaseLoadPromise = (async () => {
      try {
        const result = await this._loadDatabaseScopeInternal(
          driver,
          databaseName,
          loadMode,
        );
        if (!this._isLiveScopeEntry(connectionId, entry, databaseEntry)) {
          return;
        }

        databaseEntry.snapshot = createScopeSnapshotForDatabase(
          result.database,
        );
        databaseEntry.status = "loaded";
        databaseEntry.isPartial = false;
        databaseEntry.fragment = {
          database: cloneSchemaSnapshotDatabaseEntry(result.database),
        };
        databaseEntry.fullyLoaded =
          loadMode === "baseline" || result.database.schemas.length <= 1;
        delete databaseEntry.error;
        const schemaNames = new Set(
          result.database.schemas.map((schema) => schema.name),
        );
        for (const [key, cached] of entry.scopes) {
          if (
            cached.scope.kind === "schema" &&
            cached.scope.database === databaseName &&
            !schemaNames.has(cached.scope.schema)
          ) {
            entry.scopes.delete(key);
          }
        }

        for (const schema of result.loadedSchemas) {
          this._upsertLoadedSchemaScope(
            entry,
            databaseName,
            schema,
            retainOnCollapse,
          );
        }

        for (const failed of result.failedSchemas ?? []) {
          const schemaEntry = this._getOrCreateScopeEntry(
            entry,
            { kind: "schema", database: databaseName, schema: failed.name },
            retainOnCollapse,
          );
          this._markScopeLoadError(
            connectionId,
            entry,
            schemaEntry,
            failed.error,
            false,
          );
        }
        if (result.failedSchemas?.length) {
          const database = buildAggregateSchemaSnapshot(entry).databases.find(
            (database) => database.name === databaseName,
          );
          if (database) {
            databaseEntry.snapshot = createScopeSnapshotForDatabase(database);
            databaseEntry.fragment = { database };
          }
          this._markScopeLoadError(
            connectionId,
            entry,
            databaseEntry,
            new Error(
              result.failedSchemas
                .map(
                  (failed) =>
                    `${failed.name}: ${normalizeUnknownError(failed.error).message}`,
                )
                .join("; "),
            ),
            false,
          );
        }

        this._commitAggregateSchemaState(connectionId, entry, true);
      } catch (err: unknown) {
        if (!this._isLiveScopeEntry(connectionId, entry, databaseEntry)) {
          return;
        }
        this._markScopeLoadError(connectionId, entry, databaseEntry, err);
      } finally {
        if (
          databaseLoadPromise &&
          this._isLiveScopeEntry(connectionId, entry, databaseEntry) &&
          databaseEntry.loading === databaseLoadPromise
        ) {
          databaseEntry.loading = null;
        }
      }
    })();

    databaseEntry.loading = databaseLoadPromise;
  }

  private _startSchemaScopeLoad(
    connectionId: string,
    databaseName: string,
    schemaName: string,
    allowRetry: boolean,
    retainOnCollapse: boolean,
  ): void {
    const schemaScope: ExplorerSchemaScope = {
      kind: "schema",
      database: databaseName,
      schema: schemaName,
    };
    const scopeContext = this._prepareScopeLoadContext(
      connectionId,
      schemaScope,
      allowRetry,
      retainOnCollapse,
    );
    if (!scopeContext) {
      return;
    }
    const { driver, entry, scopeEntry: schemaEntry } = scopeContext;

    if (schemaEntry.status === "loaded") {
      return;
    }

    this._enterScopeLoadingState(connectionId, entry, schemaEntry);

    let schemaLoadPromise: Promise<void> | null = null;
    schemaLoadPromise = (async () => {
      try {
        const schema = await this._loadSchemaScopeInternal(
          driver,
          databaseName,
          schemaName,
        );
        if (!this._isLiveScopeEntry(connectionId, entry, schemaEntry)) {
          return;
        }

        schemaEntry.snapshot = createScopeSnapshotForSchema(
          databaseName,
          schema,
        );
        schemaEntry.status = "loaded";
        schemaEntry.isPartial = false;
        this._replaceSchemaScopeFragment(
          schemaEntry,
          schema,
          schemaLoadPromise,
        );
        schemaEntry.fullyLoaded = true;
        delete schemaEntry.error;
        this._commitAggregateSchemaState(connectionId, entry, true);
      } catch (err: unknown) {
        if (!this._isLiveScopeEntry(connectionId, entry, schemaEntry)) {
          return;
        }
        this._markScopeLoadError(connectionId, entry, schemaEntry, err);
      } finally {
        if (
          schemaLoadPromise &&
          this._isLiveScopeEntry(connectionId, entry, schemaEntry) &&
          schemaEntry.loading === schemaLoadPromise
        ) {
          schemaEntry.loading = null;
        }
      }
    })();

    schemaEntry.loading = schemaLoadPromise;
  }

  private _upsertLoadedSchemaScope(
    entry: ConnectionSchemaCacheEntry,
    databaseName: string,
    schema: SchemaSnapshotSchemaEntry,
    retainOnCollapse: boolean,
  ): void {
    const schemaEntry = this._getOrCreateScopeEntry(
      entry,
      {
        kind: "schema",
        database: databaseName,
        schema: schema.name,
      },
      retainOnCollapse,
    );

    schemaEntry.snapshot = createScopeSnapshotForSchema(databaseName, schema);
    schemaEntry.status = "loaded";
    schemaEntry.isPartial = false;
    this._replaceSchemaScopeFragment(schemaEntry, schema);
    schemaEntry.retainOnCollapse =
      schemaEntry.retainOnCollapse || retainOnCollapse;
    schemaEntry.fullyLoaded = true;
    schemaEntry.loading = null;
    delete schemaEntry.error;
  }

  private _replaceSchemaScopeFragment(
    schemaEntry: InternalScopedSchemaCacheEntry,
    schema: SchemaSnapshotSchemaEntry,
    completedLoad: Promise<void> | null = null,
  ): void {
    for (const [key, detail] of schemaEntry.tableDetails) {
      if (!completedLoad || detail.waitingForSchema !== completedLoad) {
        schemaEntry.tableDetails.delete(key);
      }
    }
    schemaEntry.fragment = {
      schema: cloneSchemaSnapshotSchemaEntry(schema),
    };
  }

  private async _loadConnectionRootCatalog(
    driver: IDBDriver,
    config: ConnectionConfig,
  ): Promise<{
    catalogSnapshot: SchemaSnapshot;
    defaultDatabaseName: string;
  }> {
    return loadConnectionRootCatalog(driver, config);
  }

  private async _loadDatabaseScopeInternal(
    driver: IDBDriver,
    databaseName: string,
    loadMode: DatabaseLoadMode,
  ): Promise<DatabaseScopeLoadResult> {
    return loadDatabaseScope(driver, databaseName, loadMode);
  }

  private async _loadSchemaScopeInternal(
    driver: IDBDriver,
    databaseName: string,
    schemaName: string,
  ): Promise<SchemaSnapshotSchemaEntry> {
    return loadSchemaScope(driver, databaseName, schemaName);
  }

  async testConnection(
    config: Omit<ConnectionConfig, "id">,
    signal?: AbortSignal,
  ): Promise<TestConnectionResult> {
    const configWithId = canonicalizeOracleServiceName({
      ...config,
      id: TEST_CONNECTION_ID,
    });
    const validation = this.validationService.validate(configWithId);
    if (!validation.valid) {
      return {
        success: false,
        error: validation.message ?? "Connection settings are invalid.",
        validation,
      };
    }
    let runtime: SshRuntime | undefined;
    let driver: IDBDriver | undefined;
    try {
      const testSignal = signal ?? new AbortController().signal;
      let testConfig = configWithId;
      let successMessage: string | undefined;
      if (
        configWithId.type === "sqlite" &&
        configWithId.filePath &&
        configWithId.filePath !== ":memory:" &&
        !configWithId.readOnly
      ) {
        const target = path.resolve(configWithId.filePath);
        let exists = true;
        try {
          await runAbortableFilesystemOperation(testSignal, () =>
            fs.stat(target),
          );
        } catch (error) {
          const code = (error as NodeJS.ErrnoException).code;
          if (code === "ENOTDIR")
            throw new Error(
              `Directory does not exist: ${path.dirname(target)}`,
            );
          if (code !== "ENOENT") throw error;
          exists = false;
          try {
            const link = await runAbortableFilesystemOperation(testSignal, () =>
              fs.lstat(target),
            );
            if (link.isSymbolicLink())
              throw new Error(
                "SQLite test cannot safely verify a dangling symbolic link.",
              );
          } catch (linkError) {
            if ((linkError as NodeJS.ErrnoException).code !== "ENOENT")
              throw linkError;
          }
        }
        if (exists) {
          const file = await runAbortableFilesystemOperation(
            testSignal,
            () => fs.open(target, "r+"),
            (handle) => handle.close(),
          );
          try {
            testSignal.throwIfAborted();
          } finally {
            const closeFile = file.close();
            void closeFile.catch(() => undefined);
            await runAbortableFilesystemOperation(testSignal, () => closeFile);
          }
        }
        testSignal.throwIfAborted();
        const directory = exists
          ? path.dirname(
              await runAbortableFilesystemOperation(testSignal, () =>
                fs.realpath(target),
              ),
            )
          : path.dirname(target);
        let probe: string;
        try {
          probe = await runAbortableFilesystemOperation(
            testSignal,
            () => fs.mkdtemp(path.join(directory, ".rapidb-test-")),
            (dir) => fs.rmdir(dir),
          );
        } catch (error) {
          const code = (error as NodeJS.ErrnoException).code;
          if (code === "ENOENT" || code === "ENOTDIR")
            throw new Error(`Directory does not exist: ${directory}`);
          throw error;
        }
        const cleanupProbe = fs.rmdir(probe);
        void cleanupProbe.catch(() => undefined);
        await runAbortableFilesystemOperation(testSignal, () => cleanupProbe);
        testSignal.throwIfAborted();
        testConfig = exists
          ? { ...configWithId, readOnly: true }
          : { ...configWithId, filePath: ":memory:", readOnly: false };
        successMessage = exists
          ? "SQLite opened read-only; file and directory write permissions were checked."
          : "SQLite runtime and directory write permissions verified; the database will be created when connecting.";
      } else if (
        configWithId.type === "sqlite" &&
        configWithId.filePath !== ":memory:"
      ) {
        if (configWithId.filePath) {
          const target = path.resolve(configWithId.filePath);
          try {
            await runAbortableFilesystemOperation(testSignal, () =>
              fs.stat(target),
            );
          } catch (error) {
            const code = (error as NodeJS.ErrnoException).code;
            if (code === "ENOENT" || code === "ENOTDIR")
              throw new Error(
                "SQLite file does not exist; read-only connections do not create a database.",
              );
            throw error;
          }
        }
        testConfig = { ...configWithId, readOnly: true };
      }
      const prepared = await this.connectPreparedDriver(
        testConfig,
        testSignal,
        false,
      );
      runtime = prepared.runtime;
      driver = prepared.driver;
      return {
        success: true,
        ...(successMessage ? { message: successMessage } : {}),
      };
    } catch (err: unknown) {
      const error = normalizeUnknownError(err, configWithId);
      return { success: false, error: error.message };
    } finally {
      await this.disposeUnboundConnectionResources(driver, runtime);
    }
  }
  async disconnectAll(): Promise<void> {
    const ids = new Set([
      ...this.driverMap.keys(),
      ...this._connectAbortControllerMap.keys(),
      ...this._disconnectingMap.keys(),
    ]);
    // Also for connections that have no driver here but a handle elsewhere.
    const driversClosed =
      this.releaseParticipants.size > 0
        ? await this.releaseOtherHandles(undefined)
        : undefined;
    const askedFor = new Set(driversClosed ? ids : []);
    this.releasedForAll.add(askedFor);
    try {
      await Promise.allSettled(
        [...ids].map(async (id) => {
          try {
            await this.disconnectFrom(id);
          } finally {
            // A later disconnect of the same connection asks for itself.
            askedFor.delete(id);
          }
        }),
      );
    } finally {
      this.releasedForAll.delete(askedFor);
      driversClosed?.();
    }
  }

  async dispose(): Promise<void> {
    if (this._disposed) {
      return;
    }

    this._disposed = true;
    this.credentialChangeSubscription?.dispose();
    this.credentialRevisionReads.clear();
    this.credentialRevisions.clear();

    for (const connectionId of this._connectingMap.keys()) {
      this._nextConnectionEpoch(connectionId);
    }
    for (const connectionId of this.driverMap.keys()) {
      this._nextConnectionEpoch(connectionId);
    }

    for (const [id] of this._connectAbortControllerMap) {
      this._nextConnectionEpoch(id);
    }
    for (const ac of this._connectAbortControllerMap.values()) {
      ac.abort();
    }
    this._connectAbortControllerMap.clear();

    await this.disconnectAll();
    this.releaseParticipants.clear();
    this.driverMap.clear();
    this.automaticReconnectBlocks.clear();
    this.sshRuntimeMap.clear();
    this._connectingMap.clear();
    this._connectionsCache = null;
    this.lastKnownConnections = [];
    this.pendingTrustedFingerprintWrites.clear();
    this._driverStaticMetadataCache.clear();
    this._schemaCacheMap.clear();
    this._schemaGenerationMap.clear();
    this._schemaExpandedScopeKeyMap.clear();

    this._onDidChangeConnections.dispose();
    this._onDidChangeHistory.dispose();
    this._onDidChangeBookmarks.dispose();
    this._onDidDisconnect.dispose();
    this._onDidConnect.dispose();
    this._onDidInvalidateConnectionMetadata.dispose();
    this._onDidSchemaLoad.dispose();
    this._onDidChangeSchemaState.dispose();
    this._onDidRefreshSchemas.dispose();
    this._onDidChangeConnectionSession.dispose();
    this.unpersistedSessionNonces.clear();
  }
  getHistory(connectionId?: string): HistoryEntry[] {
    const all = this.store.readHistory();
    if (connectionId) {
      return all.filter((e) => e.connectionId === connectionId);
    }
    return all;
  }
  async addToHistory(
    connectionId: string,
    sql: string,
    databaseScope?: QueryDatabaseScope,
    targetSessionKey?: string,
  ): Promise<void> {
    const trimmed = sql.trim();
    if (!trimmed) {
      return;
    }
    if (this.getHistoryLimit() === 0) {
      return;
    }
    const databaseFields = queryDatabaseFields(databaseScope);
    await this._enqueueHistoryMutation(async () => {
      const all = this.store.readHistory();
      const latest = all[0];
      if (
        latest?.sql === trimmed &&
        latest.connectionId === connectionId &&
        latest.postgresDatabase === databaseFields.postgresDatabase &&
        latest.mssqlDatabase === databaseFields.mssqlDatabase &&
        latest.targetSessionKey === targetSessionKey
      )
        return;
      const entry: HistoryEntry = {
        id: randomUUID(),
        sql: trimmed,
        connectionId,
        ...databaseFields,
        ...(targetSessionKey ? { targetSessionKey } : {}),
        executedAt: new Date().toISOString(),
      };
      const updated = [entry, ...all].slice(0, this.getHistoryLimit());
      await this.store.writeHistory(updated);
      this._onDidChangeHistory.fire();
    });
  }
  async clearHistory(): Promise<void> {
    await this._enqueueHistoryMutation(async () => {
      await this.store.writeHistory([]);
      this._onDidChangeHistory.fire();
    });
  }
  getBookmarks(connectionId?: string): BookmarkEntry[] {
    const all = this.store.readBookmarks();
    if (connectionId) {
      return all.filter((b) => b.connectionId === connectionId);
    }
    return all;
  }
  getBookmark(id: string): BookmarkEntry | undefined {
    return this.store.readBookmarks().find((bookmark) => bookmark.id === id);
  }
  async addBookmark(
    connectionId: string,
    sql: string,
    databaseScope?: QueryDatabaseScope,
    targetSessionKey?: string,
  ): Promise<BookmarkEntry> {
    const trimmed = sql.trim();
    const entry: BookmarkEntry = {
      id: randomUUID(),
      sql: trimmed,
      connectionId,
      ...queryDatabaseFields(databaseScope),
      ...(targetSessionKey ? { targetSessionKey } : {}),
      savedAt: new Date().toISOString(),
    };
    return await this._enqueueBookmarkMutation(async () => {
      const all = this.store.readBookmarks();
      await this.store.writeBookmarks([entry, ...all]);
      this._onDidChangeBookmarks.fire();
      return entry;
    });
  }
  async removeBookmark(id: string): Promise<boolean> {
    return await this._enqueueBookmarkMutation(async () => {
      const all = this.store.readBookmarks();
      if (!all.some((bookmark) => bookmark.id === id)) return false;
      await this.store.writeBookmarks(
        all.filter((bookmark) => bookmark.id !== id),
      );
      this._onDidChangeBookmarks.fire();
      return true;
    });
  }
  private async _purgeBookmarksForConnection(
    connectionId: string,
  ): Promise<void> {
    await this._enqueueBookmarkMutation(() =>
      this._purgeEntriesForConnection(
        connectionId,
        () => this.store.readBookmarks(),
        (entries) => this.store.writeBookmarks(entries),
        () => this._onDidChangeBookmarks.fire(),
      ),
    );
  }
  async clearBookmarks(): Promise<void> {
    await this._enqueueBookmarkMutation(async () => {
      await this.store.writeBookmarks([]);
      this._onDidChangeBookmarks.fire();
    });
  }
}
