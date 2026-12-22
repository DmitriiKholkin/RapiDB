import type { Disposable } from "vscode";
import type { ColumnTypeMeta, IndexMeta } from "../../shared/tableTypes";
import type {
  ErdGraph,
  ErdRelationshipEdge,
  ErdTableNode,
} from "../../shared/webviewContracts";
import type {
  ErdExternalReference,
  ErdOmittedTable,
} from "../../shared/webviewContracts/erd";
import type {
  ConnectionManager,
  ExplorerSchemaScope,
} from "../connectionManager";
import type {
  ErdColumn,
  ErdRelations,
  ForeignKeyMeta,
  IDBDriver,
} from "../dbDrivers/types";
import {
  currentSchemaReadMark,
  snapshotErdColumns,
  toErdColumns,
} from "../schema/schemaLoaders";
import { pMapWithLimit } from "../utils/concurrency";

export interface ErdGraphRequest {
  connectionId: string;
  database?: string;
  schema?: string;
}

interface ErdGraphResult {
  graph: ErdGraph;
  fromCache: boolean;
  partial: boolean;
}

type SchemaSnapshotResult = Awaited<
  ReturnType<ConnectionManager["getSchemaSnapshotAsync"]>
>;

interface GraphSourceObject {
  columns?: ErdColumn[];
  relations?: ErdRelations;
  database: string;
  schema: string;
  table: string;
  isView: boolean;
}

interface GraphSourceDetail {
  object: GraphSourceObject;
  columns: Array<
    Pick<ColumnTypeMeta, "name" | "nullable" | "sqliteRowidAlias">
  >;
  foreignKeys: ForeignKeyMeta[];
  uniqueColumnSets: string[][];
}

const ERD_SCOPE_WARMUP_TIMEOUT_MS = 4000;

function foldAsciiCase(value: string): string {
  return value.replace(/[A-Z]/g, (char) => char.toLowerCase());
}

function isAbortError(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    (error as { name?: unknown }).name === "AbortError"
  );
}

type GraphObjectName = Pick<GraphSourceObject, "database" | "schema" | "table">;

function compareGraphSourceObjects(
  left: GraphObjectName,
  right: GraphObjectName,
): number {
  if (left.database !== right.database) {
    return left.database.localeCompare(right.database);
  }
  if (left.schema !== right.schema) {
    return left.schema.localeCompare(right.schema);
  }
  return left.table.localeCompare(right.table);
}

type WarmupScope = Exclude<ExplorerSchemaScope, { kind: "connectionRoot" }>;

interface ScopeCacheWarmupApi {
  warmSchemaScope(connectionId: string, scope: WarmupScope): void;
  getSchemaSnapshot(
    connectionId: string,
  ): Awaited<ReturnType<ConnectionManager["getSchemaSnapshotAsync"]>>;
  getSchemaSnapshotState(
    connectionId: string,
    scope: WarmupScope,
  ): {
    status: "idle" | "loading" | "loaded" | "error";
    error?: string;
  };
  onDidChangeSchemaState(listener: (connectionId: string) => void): Disposable;
}

function supportsScopeCacheWarmup(
  connectionManager: ConnectionManager,
): connectionManager is ConnectionManager & ScopeCacheWarmupApi {
  return (
    typeof connectionManager.warmSchemaScope === "function" &&
    typeof connectionManager.getSchemaSnapshot === "function" &&
    typeof connectionManager.getSchemaSnapshotState === "function" &&
    typeof connectionManager.onDidChangeSchemaState === "function"
  );
}

export class ErdGraphService {
  private readonly cache = new Map<
    string,
    { graph: ErdGraph; partial: boolean }
  >();
  private readonly connectionGenerations = new Map<string, number>();
  private readonly connectionLifecycleGenerations = new Map<string, number>();
  private readonly connectionInvalidationGenerations = new Map<
    string,
    number
  >();
  private readonly requestGenerations = new Map<string, number>();
  private schemaRefreshGeneration = 0;
  private readonly subscriptions: Disposable[];
  private readonly lifecycleAbortController = new AbortController();

  constructor(private readonly connectionManager: ConnectionManager) {
    this.subscriptions = [
      this.connectionManager.onDidDisconnect((connectionId) => {
        this.bumpConnectionGeneration(connectionId);
        this.bumpConnectionLifecycleGeneration(connectionId);
        this.bumpConnectionInvalidationGeneration(connectionId);
        this.invalidateConnection(connectionId);
      }),
      this.connectionManager.onDidRefreshSchemas((connectionId) => {
        if (connectionId) {
          this.bumpConnectionGeneration(connectionId);
          this.bumpConnectionLifecycleGeneration(connectionId);
          this.invalidateConnection(connectionId);
        } else {
          this.schemaRefreshGeneration += 1;
          this.cache.clear();
        }
      }),
    ];
    this.subscriptions.push(
      this.connectionManager.onDidInvalidateConnectionMetadata(
        (connectionId) => {
          this.bumpConnectionGeneration(connectionId);
          this.bumpConnectionLifecycleGeneration(connectionId);
          this.bumpConnectionInvalidationGeneration(connectionId);
          this.invalidateConnection(connectionId);
        },
      ),
    );
  }

  dispose(): void {
    this.lifecycleAbortController.abort();
    for (const subscription of this.subscriptions) {
      subscription.dispose();
    }
    this.subscriptions.length = 0;
    this.cache.clear();
    this.connectionGenerations.clear();
    this.connectionLifecycleGenerations.clear();
    this.connectionInvalidationGenerations.clear();
    this.requestGenerations.clear();
  }

  async getGraph(
    request: ErdGraphRequest,
    forceReload = false,
    signal?: AbortSignal,
    retryAfterSchemaRefresh = true,
  ): Promise<ErdGraphResult> {
    signal?.throwIfAborted();
    const normalized = this.normalizeRequest(request);
    const cacheKey = this.makeCacheKey(normalized);
    if (
      this.connectionManager.isConnecting(normalized.connectionId) ||
      !this.connectionManager.isConnected(normalized.connectionId)
    ) {
      throw new Error("Not connected");
    }

    if (!forceReload) {
      const cached = this.cache.get(cacheKey);
      if (cached) {
        return {
          graph: cached.graph,
          fromCache: true,
          partial: cached.partial,
        };
      }
    } else {
      this.connectionManager.refreshSchemaCache({
        connectionId: normalized.connectionId,
        reason: "manual",
      });
    }
    const requestGeneration = (this.requestGenerations.get(cacheKey) ?? 0) + 1;
    this.requestGenerations.set(cacheKey, requestGeneration);
    // Snapshot columns read before this point may predate DDL from another
    // client; they are read again next to the relations.
    const schemaReadMark = currentSchemaReadMark();

    const connectionLifecycleGeneration =
      this.connectionLifecycleGenerations.get(normalized.connectionId) ?? 0;
    const schemaRefreshGeneration = this.schemaRefreshGeneration;
    const invalidationGeneration =
      this.connectionInvalidationGenerations.get(normalized.connectionId) ?? 0;
    const driver = this.connectionManager.getDriver(normalized.connectionId);
    if (!driver) {
      throw new Error("Not connected");
    }
    let snapshot = await this.connectionManager.getSchemaSnapshotAsync(
      normalized.connectionId,
    );
    signal?.throwIfAborted();
    const warmup = await this.warmRequestedScopeSnapshot(
      normalized,
      driver,
      snapshot,
      signal,
    );
    signal?.throwIfAborted();
    snapshot = warmup.snapshot;
    const generation =
      this.connectionGenerations.get(normalized.connectionId) ?? 0;
    const built = await this.buildGraph(
      normalized,
      driver,
      snapshot,
      schemaReadMark,
      warmup.unloadedSchemas,
      signal,
    );
    signal?.throwIfAborted();
    const metadataIncomplete = built.partial || warmup.partial;
    const graph: ErdGraph = metadataIncomplete
      ? { ...built.graph, metadataIncomplete: true }
      : built.graph;
    const partial =
      metadataIncomplete || (graph.omittedTables?.length ?? 0) > 0;
    if (
      generation !==
        (this.connectionGenerations.get(normalized.connectionId) ?? 0) ||
      connectionLifecycleGeneration !==
        (this.connectionLifecycleGenerations.get(normalized.connectionId) ??
          0) ||
      schemaRefreshGeneration !== this.schemaRefreshGeneration ||
      requestGeneration !== this.requestGenerations.get(cacheKey)
    ) {
      if (
        retryAfterSchemaRefresh &&
        !this.lifecycleAbortController.signal.aborted &&
        requestGeneration === this.requestGenerations.get(cacheKey) &&
        invalidationGeneration ===
          (this.connectionInvalidationGenerations.get(
            normalized.connectionId,
          ) ?? 0)
      ) {
        return await this.getGraph(request, false, signal, false);
      }
      throw new Error("Connection changed while the ERD was loading.");
    }
    if (metadataIncomplete) {
      this.cache.delete(cacheKey);
    } else {
      this.cache.set(cacheKey, { graph, partial });
    }
    return { graph, fromCache: false, partial };
  }

  private normalizeRequest(request: ErdGraphRequest): ErdGraphRequest {
    return {
      connectionId: request.connectionId,
      database: request.database || undefined,
      schema: request.schema || undefined,
    };
  }

  private makeCacheKey(request: ErdGraphRequest): string {
    return JSON.stringify([
      request.connectionId,
      request.database ?? null,
      request.schema ?? null,
    ]);
  }

  private invalidateConnection(connectionId: string): void {
    for (const key of this.cache.keys()) {
      const parsed = JSON.parse(key) as [string, string | null, string | null];
      if (parsed[0] === connectionId) {
        this.cache.delete(key);
      }
    }
  }

  private bumpConnectionGeneration(connectionId: string): void {
    this.connectionGenerations.set(
      connectionId,
      (this.connectionGenerations.get(connectionId) ?? 0) + 1,
    );
  }

  private bumpConnectionInvalidationGeneration(connectionId: string): void {
    this.connectionInvalidationGenerations.set(
      connectionId,
      (this.connectionInvalidationGenerations.get(connectionId) ?? 0) + 1,
    );
  }

  private bumpConnectionLifecycleGeneration(connectionId: string): void {
    this.connectionLifecycleGenerations.set(
      connectionId,
      (this.connectionLifecycleGenerations.get(connectionId) ?? 0) + 1,
    );
  }

  private async buildGraph(
    request: ErdGraphRequest,
    driver: IDBDriver,
    snapshot: SchemaSnapshotResult,
    schemaReadMark: number,
    unloadedSchemas: string[],
    signal?: AbortSignal,
  ): Promise<{ graph: ErdGraph; partial: boolean }> {
    const { objects: snapshotObjects, truncatedSchemas } = this.collectObjects(
      snapshot,
      request,
      schemaReadMark,
    );
    let objects = snapshotObjects;
    let partial = false;
    let driverDiscoveryTruncated = false;
    if (
      request.database &&
      (objects.length === 0 || unloadedSchemas.length > 0)
    ) {
      const discovered = await this.discoverObjectsFromDriver(
        driver,
        request.database,
        request.schema,
        objects.length === 0 ? undefined : unloadedSchemas,
        signal,
      );
      const retained = objects.filter(
        (object) => !discovered.fullyListedSchemas.has(object.schema),
      );
      const seenIds = new Set(
        retained.map((object) =>
          this.tableId(object.database, object.schema, object.table),
        ),
      );
      objects = [
        ...retained,
        ...discovered.objects.filter(
          (object) =>
            !seenIds.has(
              this.tableId(object.database, object.schema, object.table),
            ),
        ),
      ].sort(compareGraphSourceObjects);
      partial = discovered.failed;
      for (const schema of discovered.fullyListedSchemas) {
        truncatedSchemas.delete(schema);
      }
      driverDiscoveryTruncated = discovered.truncated;
    }

    const discoveryTruncated =
      driverDiscoveryTruncated || truncatedSchemas.size > 0;
    partial ||= discoveryTruncated;
    const connectionType = this.connectionManager.getConnection(
      request.connectionId,
    )?.type;
    const catalog: Pick<ErdGraph, "scope" | "discoveryTruncated"> = {
      scope: { database: request.database, schema: request.schema },
      ...(discoveryTruncated
        ? {
            discoveryTruncated:
              connectionType === "redis" ? "redis-prefixes" : "objects",
          }
        : {}),
    };
    if (objects.length === 0) {
      return { graph: { ...catalog, nodes: [], edges: [] }, partial };
    }

    signal?.throwIfAborted();
    if (driver.getErdRelations) {
      const groups = new Map<string, GraphSourceObject[]>();
      for (const object of objects) {
        const key = JSON.stringify([object.database, object.schema]);
        const group = groups.get(key) ?? [];
        group.push(object);
        groups.set(key, group);
      }
      const fetch = driver.getErdRelations.bind(driver);
      // SQLite returns the columns with the relations.
      const describe =
        connectionType === "sqlite"
          ? undefined
          : driver.describeTables?.bind(driver);
      // A failed batch is retried individually below, preserving partial
      // diagrams and diagnostics.
      const attempt = async <T>(read: () => Promise<T>) => {
        try {
          return await read();
        } catch (error) {
          if (isAbortError(error) || signal?.aborted) throw error;
          return undefined;
        }
      };
      await pMapWithLimit(
        [...groups.values()],
        3,
        async (group) => {
          const { database, schema } = group[0];
          for (let offset = 0; offset < group.length; offset += 1000) {
            signal?.throwIfAborted();
            const batch = group.slice(offset, offset + 1000);
            const unread = describe ? batch.filter((o) => !o.columns) : [];
            const [relations, described] = await Promise.all([
              attempt(() =>
                fetch(
                  database,
                  schema,
                  batch.map((o) => o.table),
                ),
              ),
              describe && unread.length > 0
                ? attempt(() =>
                    describe(
                      database,
                      schema,
                      unread.map((o) => o.table),
                    ),
                  )
                : undefined,
            ]);
            for (const object of batch)
              object.relations = relations?.get(object.table);
            for (const object of unread) {
              const columns = described?.get(object.table);
              if (columns?.length)
                object.columns = toErdColumns(driver, columns);
              // Dropped or renamed between the reads.
              else if (described) object.relations = undefined;
            }
          }
        },
        signal,
      );
      if (connectionType !== "sqlite")
        this.discardMismatchedReads(objects, connectionType === "mysql");
    }
    const failures: Array<{ object: GraphSourceObject; error: unknown }> = [];
    const loaded = await pMapWithLimit(
      objects,
      3,
      async (object) => {
        try {
          const [columns, foreignKeys, uniqueColumnSets] = await Promise.all([
            object.relations?.columns ??
              this.currentSnapshotColumns(object, connectionType) ??
              driver.describeColumns(
                object.database,
                object.schema,
                object.table,
              ),
            object.relations?.foreignKeys ??
              driver.getForeignKeys(
                object.database,
                object.schema,
                object.table,
              ),
            object.relations?.uniqueColumnSets ??
              driver
                .getIndexes(object.database, object.schema, object.table)
                .then((indexes) => this.collectUniqueColumnSets(indexes)),
          ]);

          return {
            object,
            columns: columns.map((column) =>
              column.sqliteRowidAlias ? { ...column, nullable: false } : column,
            ),
            foreignKeys,
            uniqueColumnSets,
          };
        } catch (error) {
          if (
            signal?.aborted ||
            this.lifecycleAbortController.signal.aborted ||
            isAbortError(error)
          ) {
            throw error;
          }
          failures.push({ object, error });
          return null;
        }
      },
      signal,
    );
    signal?.throwIfAborted();
    const details = loaded.filter(
      (detail): detail is NonNullable<typeof detail> => detail !== null,
    );
    if (details.length === 0 && failures.length > 0) {
      throw failures[0].error;
    }
    const omittedTables: ErdOmittedTable[] = failures
      .map(({ object, error }) => ({
        database: object.database,
        schema: object.schema,
        table: object.table,
        error: error instanceof Error ? error.message : String(error),
      }))
      .sort(compareGraphSourceObjects);

    const columnCount = Math.max(1, Math.ceil(Math.sqrt(details.length)));
    const nodes: ErdTableNode[] = details.map((detail, index) => ({
      id: this.tableId(
        detail.object.database,
        detail.object.schema,
        detail.object.table,
      ),
      database: detail.object.database,
      schema: detail.object.schema,
      table: detail.object.table,
      isView: detail.object.isView,
      columns: detail.columns.map((column) => ({
        name: column.name,
        // A SQLite column without a declared type has none; only STRICT ANY
        // keeps its name.
        type:
          column.sqliteUntyped && !/^any$/i.test(column.nativeType.trim())
            ? ""
            : column.nativeType,
        isPrimaryKey: column.isPrimaryKey,
        primaryKeyRole: column.primaryKeyRole,
        isForeignKey: column.isForeignKey,
        nullable: column.nullable,
      })),
      position: {
        x: (index % columnCount) * 440,
        y: Math.floor(index / columnCount) * 280,
      },
    }));

    const { edges, externalReferences } = this.collectEdges(
      details,
      omittedTables,
      connectionType === "sqlite",
      connectionType === "mysql",
    );
    edges.sort((left, right) => left.id.localeCompare(right.id));

    return {
      graph: {
        ...catalog,
        nodes,
        edges,
        ...(omittedTables.length > 0 ? { omittedTables } : {}),
        ...(externalReferences.length > 0 ? { externalReferences } : {}),
      },
      partial,
    };
  }

  /** Columns read for this request (snapshot or batch) only next to relations
   * read now: a table missing from the batch (dropped, hidden, batch failed)
   * takes the live per-table path. */
  private currentSnapshotColumns(
    object: GraphSourceObject,
    connectionType: string | undefined,
  ): ErdColumn[] | undefined {
    return object.relations && connectionType !== "sqlite"
      ? object.columns
      : undefined;
  }

  /** Columns and relations are separate reads. A foreign key on a table or
   * column that the other read lacks means DDL landed between them, and either
   * one may be the older: read the tables involved again one by one. */
  private discardMismatchedReads(
    objects: GraphSourceObject[],
    schemaIsDatabase: boolean,
  ): void {
    const byId = new Map(
      objects.map((object) => [
        this.tableId(object.database, object.schema, object.table),
        object,
      ]),
    );
    const lacks = ({ columns, relations }: GraphSourceObject, name: string) =>
      columns ? columns.every((column) => column.name !== name) : !relations;
    const mismatched = new Set<GraphSourceObject>();
    for (const object of objects) {
      for (const key of object.relations?.foreignKeys ?? []) {
        const schema = key.referencedSchema || object.schema;
        const target = byId.get(
          this.tableId(
            schemaIsDatabase ? schema : object.database,
            schema,
            key.referencedTable,
          ),
        );
        if (lacks(object, key.column)) mismatched.add(object);
        if (target && lacks(target, key.referencedColumn))
          mismatched.add(object).add(target);
      }
    }
    for (const object of mismatched) {
      object.columns = undefined;
      object.relations = undefined;
    }
  }

  private collectObjects(
    snapshot: SchemaSnapshotResult,
    request: ErdGraphRequest,
    schemaReadMark: number,
  ): {
    objects: GraphSourceObject[];
    truncatedSchemas: Set<string>;
  } {
    const objects: GraphSourceObject[] = [];
    const truncatedSchemas = new Set<string>();

    for (const databaseEntry of snapshot.databases) {
      if (request.database && databaseEntry.name !== request.database) {
        continue;
      }

      for (const schemaEntry of databaseEntry.schemas) {
        if (request.schema && schemaEntry.name !== request.schema) {
          continue;
        }
        if (schemaEntry.objectsTruncated === true) {
          truncatedSchemas.add(schemaEntry.name);
        }

        for (const objectEntry of schemaEntry.objects) {
          if (objectEntry.type !== "table") {
            continue;
          }
          const projection = snapshotErdColumns.get(objectEntry.columns);
          objects.push({
            database: databaseEntry.name,
            schema: schemaEntry.name,
            table: objectEntry.name,
            columns:
              projection && projection.readMark > schemaReadMark
                ? projection.columns
                : undefined,
            isView: false,
          });
        }
      }
    }

    objects.sort(compareGraphSourceObjects);

    return { objects, truncatedSchemas };
  }

  private async discoverObjectsFromDriver(
    driver: IDBDriver,
    database: string,
    schema: string | undefined,
    schemaNamesOverride?: string[],
    signal?: AbortSignal,
  ): Promise<{
    objects: GraphSourceObject[];
    failed: boolean;
    truncated: boolean;
    fullyListedSchemas: Set<string>;
  }> {
    const fullyListedSchemas = new Set<string>();
    signal?.throwIfAborted();
    if (this.lifecycleAbortController.signal.aborted) {
      return {
        objects: [],
        failed: true,
        truncated: false,
        fullyListedSchemas,
      };
    }

    let failed = false;
    let truncated = false;
    const schemaNames =
      schemaNamesOverride ??
      (schema
        ? [schema]
        : await this.listDriverSchemaNames(driver, database).catch(() => {
            failed = true;
            return [];
          }));

    signal?.throwIfAborted();
    if (schemaNames.length === 0) {
      return { objects: [], failed, truncated, fullyListedSchemas };
    }

    const discoveredBySchema = await pMapWithLimit(
      schemaNames,
      4,
      async (schemaName) => {
        const objects = await driver.listObjects(database, schemaName).then(
          (listed) => {
            if (listed.truncated === true) {
              truncated = true;
            } else {
              fullyListedSchemas.add(schemaName);
            }
            return listed;
          },
          () => {
            failed = true;
            return [];
          },
        );
        return objects
          .filter((object) => object.type === "table")
          .map<GraphSourceObject>((object) => ({
            database,
            schema: schemaName,
            table: object.name,
            isView: false,
          }));
      },
      signal,
    );
    signal?.throwIfAborted();

    return {
      objects: discoveredBySchema.flat().sort(compareGraphSourceObjects),
      failed,
      truncated,
      fullyListedSchemas,
    };
  }

  private async warmRequestedScopeSnapshot(
    request: ErdGraphRequest,
    driver: IDBDriver,
    snapshot: SchemaSnapshotResult,
    signal?: AbortSignal,
  ): Promise<{
    snapshot: SchemaSnapshotResult;
    unloadedSchemas: string[];
    partial: boolean;
  }> {
    if (
      !request.database ||
      !supportsScopeCacheWarmup(this.connectionManager)
    ) {
      return { snapshot, unloadedSchemas: [], partial: false };
    }
    const connectionManager = this.connectionManager;
    const database = request.database;

    const databaseScopeFailed = await this.ensureScopeLoaded(
      request.connectionId,
      { kind: "database", database },
      signal,
    ).then(
      () => false,
      () => true,
    );
    signal?.throwIfAborted();

    snapshot = connectionManager.getSchemaSnapshot(request.connectionId);

    let partial = false;
    const schemaNames = await this.resolveTargetSchemaNames(
      snapshot,
      request,
      driver,
      databaseScopeFailed,
    ).catch(() => {
      partial = true;
      return [];
    });
    signal?.throwIfAborted();
    if (schemaNames.length === 0) {
      return { snapshot, unloadedSchemas: [], partial };
    }

    const unloadedSchemas: string[] = [];
    await pMapWithLimit(
      schemaNames,
      4,
      async (schemaName) => {
        const loaded = await this.ensureScopeLoaded(
          request.connectionId,
          { kind: "schema", database, schema: schemaName },
          signal,
        ).then(
          () => true,
          () => false,
        );
        if (
          !loaded ||
          connectionManager.getSchemaSnapshotState(request.connectionId, {
            kind: "schema",
            database,
            schema: schemaName,
          }).status !== "loaded"
        ) {
          unloadedSchemas.push(schemaName);
        }
      },
      signal,
    );
    signal?.throwIfAborted();

    return {
      snapshot: connectionManager.getSchemaSnapshot(request.connectionId),
      unloadedSchemas,
      partial,
    };
  }

  private async ensureScopeLoaded(
    connectionId: string,
    scope: WarmupScope,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    if (!supportsScopeCacheWarmup(this.connectionManager)) {
      return;
    }

    const label =
      scope.kind === "database"
        ? `${scope.database} database scope`
        : `${scope.database}.${scope.schema} schema`;
    const currentState = this.connectionManager.getSchemaSnapshotState(
      connectionId,
      scope,
    );
    if (currentState.status === "loaded") {
      return;
    }
    if (currentState.status === "error") {
      throw new Error(currentState.error ?? `Failed to load ${label}`);
    }

    this.connectionManager.warmSchemaScope(connectionId, scope);

    const loadingState = this.connectionManager.getSchemaSnapshotState(
      connectionId,
      scope,
    );
    if (loadingState.status === "loaded") {
      return;
    }
    if (loadingState.status === "error") {
      throw new Error(loadingState.error ?? `Failed to load ${label}`);
    }
    if (loadingState.status === "idle") {
      return;
    }

    const abortSignal = signal
      ? AbortSignal.any([signal, this.lifecycleAbortController.signal])
      : this.lifecycleAbortController.signal;
    if (abortSignal.aborted) {
      return;
    }

    await new Promise<void>((resolve, reject) => {
      let settled = false;
      let subscription: Disposable | undefined;
      let abortListener: (() => void) | undefined;
      const timer = setTimeout(() => {
        if (settled) {
          return;
        }

        settled = true;
        cleanup();
        reject(new Error(`Timed out loading ${label}`));
      }, ERD_SCOPE_WARMUP_TIMEOUT_MS);

      const cleanup = (): void => {
        clearTimeout(timer);
        subscription?.dispose();
        if (abortListener) {
          abortSignal.removeEventListener("abort", abortListener);
        }
      };

      const settle = (): void => {
        if (settled || abortSignal.aborted) {
          return;
        }

        const activeDriver = this.connectionManager.getDriver(connectionId);
        if (!activeDriver?.isConnected()) {
          settled = true;
          cleanup();
          resolve();
          return;
        }

        const nextState = this.connectionManager.getSchemaSnapshotState(
          connectionId,
          scope,
        );
        if (nextState.status === "loaded") {
          settled = true;
          cleanup();
          resolve();
          return;
        }
        if (nextState.status === "error") {
          settled = true;
          cleanup();
          reject(new Error(nextState.error ?? `Failed to load ${label}`));
          return;
        }
        if (nextState.status === "idle") {
          settled = true;
          cleanup();
          resolve();
        }
      };

      abortListener = (): void => {
        if (settled) {
          return;
        }

        settled = true;
        cleanup();
        resolve();
      };

      abortSignal.addEventListener("abort", abortListener, { once: true });

      subscription = this.connectionManager.onDidChangeSchemaState(
        (changedConnectionId) => {
          if (changedConnectionId !== connectionId) {
            return;
          }

          settle();
        },
      );

      settle();
    });
  }

  private async resolveTargetSchemaNames(
    snapshot: Awaited<ReturnType<ConnectionManager["getSchemaSnapshotAsync"]>>,
    request: ErdGraphRequest,
    driver: IDBDriver,
    includeDriverSchemas: boolean,
  ): Promise<string[]> {
    if (!request.database) {
      return [];
    }

    if (request.schema) {
      return [request.schema];
    }

    const schemaNamesFromSnapshot =
      snapshot.databases
        .find((database) => database.name === request.database)
        ?.schemas.map((schema) => schema.name)
        .filter((name) => name.length > 0) ?? [];

    if (schemaNamesFromSnapshot.length > 0 && !includeDriverSchemas) {
      return [...new Set(schemaNamesFromSnapshot)];
    }

    return [
      ...new Set([
        ...schemaNamesFromSnapshot,
        ...(await this.listDriverSchemaNames(driver, request.database)),
      ]),
    ];
  }

  private async listDriverSchemaNames(
    driver: IDBDriver,
    database: string,
  ): Promise<string[]> {
    const schemas = await driver.listSchemas(database);
    if (
      schemas.length === 0 &&
      driver.getCapabilities?.().schemaNamespaces === "none"
    ) {
      return [database];
    }
    return [...new Set(schemas.map((schema) => schema.name).filter(Boolean))];
  }

  private collectEdges(
    details: GraphSourceDetail[],
    omittedTables: GraphObjectName[],
    caseInsensitiveIdentifiers: boolean,
    schemaIsDatabase: boolean,
  ): {
    edges: ErdRelationshipEdge[];
    externalReferences: ErdExternalReference[];
  } {
    const seen = new Set<string>();
    const edges: ErdRelationshipEdge[] = [];
    const externalReferences: ErdExternalReference[] = [];
    const detailsById = new Map<string, GraphSourceDetail>();
    const foldedTableIds = new Map<string, string[]>();
    for (const detail of details) {
      const id = this.tableId(
        detail.object.database,
        detail.object.schema,
        detail.object.table,
      );
      detailsById.set(id, detail);
      const foldedId = this.tableId(
        detail.object.database,
        detail.object.schema,
        foldAsciiCase(detail.object.table),
      );
      foldedTableIds.set(foldedId, [
        ...(foldedTableIds.get(foldedId) ?? []),
        id,
      ]);
    }
    const resolveTableId = (
      database: string,
      schema: string,
      table: string,
    ): string | undefined => {
      const exactId = this.tableId(database, schema, table);
      if (detailsById.has(exactId)) {
        return exactId;
      }
      if (!caseInsensitiveIdentifiers) {
        return undefined;
      }
      const candidates = foldedTableIds.get(
        this.tableId(database, schema, foldAsciiCase(table)),
      );
      return candidates?.length === 1 ? candidates[0] : undefined;
    };
    const resolveColumn = (
      detail: GraphSourceDetail,
      column: string,
    ): string => {
      if (
        !caseInsensitiveIdentifiers ||
        detail.columns.some((candidate) => candidate.name === column)
      ) {
        return column;
      }
      const foldedColumn = foldAsciiCase(column);
      const candidates = detail.columns.filter(
        (candidate) => foldAsciiCase(candidate.name) === foldedColumn,
      );
      return candidates.length === 1 ? candidates[0].name : column;
    };
    const foldTableName = (table: string): string =>
      caseInsensitiveIdentifiers ? foldAsciiCase(table) : table;
    const omittedTableIds = new Set(
      omittedTables.map((object) =>
        this.tableId(
          object.database,
          object.schema,
          foldTableName(object.table),
        ),
      ),
    );
    const externalSeen = new Set<string>();
    const externalByConstraint = new Map<string, ErdExternalReference>();

    for (const detail of details) {
      const fromTableId = this.tableId(
        detail.object.database,
        detail.object.schema,
        detail.object.table,
      );
      const nullableByColumn = new Map(
        detail.columns.map((column) => [column.name, column.nullable]),
      );
      const uniqueColumnSets = [...detail.uniqueColumnSets];
      for (const column of detail.columns) {
        if (column.sqliteRowidAlias) uniqueColumnSets.push([column.name]);
      }
      const columnsByConstraint = new Map<string, Set<string>>();
      for (const foreignKey of detail.foreignKeys) {
        const constraintKey = this.foreignKeyConstraintKey(
          foreignKey,
          detail.object.schema,
        );
        const constraintColumns =
          columnsByConstraint.get(constraintKey) ?? new Set<string>();
        constraintColumns.add(foreignKey.column);
        columnsByConstraint.set(constraintKey, constraintColumns);
      }

      for (const foreignKey of detail.foreignKeys) {
        const targetSchema =
          foreignKey.referencedSchema || detail.object.schema;
        const targetDatabase =
          schemaIsDatabase && foreignKey.referencedSchema
            ? foreignKey.referencedSchema
            : detail.object.database;
        const toTableId = resolveTableId(
          targetDatabase,
          targetSchema,
          foreignKey.referencedTable,
        );
        const toDetail = toTableId ? detailsById.get(toTableId) : undefined;

        if (!toTableId || !toDetail) {
          const targetId = this.tableId(
            targetDatabase,
            targetSchema,
            foldTableName(foreignKey.referencedTable),
          );
          if (omittedTableIds.has(targetId)) {
            continue;
          }
          const groupKey = JSON.stringify([
            fromTableId,
            foreignKey.constraintName,
            targetDatabase,
            targetSchema,
            foreignKey.referencedTable,
            foreignKey.constraintName ? null : foreignKey.column,
          ]);
          const columnKey = JSON.stringify([
            groupKey,
            foreignKey.column,
            foreignKey.referencedColumn,
          ]);
          if (externalSeen.has(columnKey)) {
            continue;
          }
          externalSeen.add(columnKey);
          const existing = externalByConstraint.get(groupKey);
          if (existing) {
            existing.fromColumns.push(foreignKey.column);
            existing.columns.push(foreignKey.referencedColumn);
            continue;
          }
          const reference: ErdExternalReference = {
            fromTableId,
            fromColumns: [foreignKey.column],
            constraintName: foreignKey.constraintName,
            database: targetDatabase,
            schema: targetSchema,
            table: foreignKey.referencedTable,
            columns: [foreignKey.referencedColumn],
          };
          externalByConstraint.set(groupKey, reference);
          externalReferences.push(reference);
          continue;
        }
        const toColumn = resolveColumn(toDetail, foreignKey.referencedColumn);

        const edgeId = JSON.stringify([
          fromTableId,
          toTableId,
          foreignKey.constraintName,
          foreignKey.column,
          toColumn,
        ]);

        if (seen.has(edgeId)) {
          continue;
        }
        seen.add(edgeId);

        const constraintColumns = columnsByConstraint.get(
          this.foreignKeyConstraintKey(foreignKey, detail.object.schema),
        );
        edges.push({
          id: edgeId,
          fromTableId,
          toTableId,
          fromColumn: foreignKey.column,
          toColumn,
          constraintName: foreignKey.constraintName,
          cardinality: this.isUniqueColumnSet(
            constraintColumns,
            uniqueColumnSets,
          )
            ? "one-to-one"
            : "many-to-one",
          sourceNullable: [...(constraintColumns ?? [foreignKey.column])].some(
            (column) => nullableByColumn.get(column) ?? false,
          ),
        });
      }
    }

    return { edges, externalReferences };
  }

  private tableId(database: string, schema: string, table: string): string {
    return JSON.stringify([database, schema, table]);
  }

  private foreignKeyConstraintKey(
    foreignKey: ForeignKeyMeta,
    sourceSchema: string,
  ): string {
    return JSON.stringify([
      foreignKey.constraintName,
      foreignKey.referencedSchema || sourceSchema,
      foreignKey.referencedTable,
      foreignKey.constraintName ? null : foreignKey.column,
    ]);
  }

  private isUniqueColumnSet(
    columns: Set<string> | undefined,
    uniqueColumnSets: string[][],
  ): boolean {
    if (!columns || columns.size === 0) {
      return false;
    }
    return uniqueColumnSets.some((uniqueColumns) =>
      uniqueColumns.every((column) => columns.has(column)),
    );
  }

  private collectUniqueColumnSets(indexes: IndexMeta[]): string[][] {
    const columnSets: string[][] = [];

    for (const index of indexes) {
      if (
        (!index.unique && !index.primary) ||
        index.partial ||
        index.expression
      ) {
        continue;
      }
      if (
        index.columns.length === 0 ||
        index.columns.some((column) => !column)
      ) {
        continue;
      }
      columnSets.push(index.columns);
    }

    return columnSets;
  }
}
