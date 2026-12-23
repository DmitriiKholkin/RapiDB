import { describe, expect, it, vi } from "vitest";
import type { SchemaSnapshot } from "../../src/extension/connectionManager";
import { groupErdRelations } from "../../src/extension/dbDrivers/erdRelations";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { REDIS_ALL_KEYS_TABLE } from "../../src/extension/dbDrivers/redisKeyspace";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type {
  IDBDriver,
  TableInfoList,
} from "../../src/extension/dbDrivers/types";
import {
  loadSchemaScope,
  PartialSchemaLoadError,
  snapshotErdColumns,
} from "../../src/extension/schema/schemaLoaders";
import { ErdGraphService } from "../../src/extension/services/erdGraphService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";

function createEventSource<T>() {
  const listeners = new Set<(value: T) => void>();

  return {
    event: vi.fn((listener: (value: T) => void) => {
      listeners.add(listener);
      return {
        dispose: () => {
          listeners.delete(listener);
        },
      };
    }),
    fire(value: T) {
      for (const listener of listeners) {
        listener(value);
      }
    },
  };
}

function redisDiscovery(names: string[], truncated?: boolean): TableInfoList {
  const objects: TableInfoList = names.map((name) => ({
    schema: "",
    type: "table",
    name,
  }));
  if (truncated !== undefined) objects.truncated = truncated;
  return objects;
}

function redisMetadataDriver() {
  return {
    getCapabilities: () => ({ schemaNamespaces: "none" }),
    listSchemas: vi.fn(async () => []),
    listObjects: vi.fn(async () =>
      redisDiscovery([REDIS_ALL_KEYS_TABLE, "users"], true),
    ),
    describeTable: vi.fn(async () => []),
    describeColumns: vi.fn(async () => []),
    getForeignKeys: vi.fn(async () => []),
    getIndexes: vi.fn(async () => []),
  };
}

function redisConnectionManager(
  driver = redisMetadataDriver(),
  loadSnapshot: () => Promise<SchemaSnapshot> = async () => ({ databases: [] }),
) {
  return createFakeConnectionManager({
    getConnection: () => ({ type: "redis" }),
    getDriver: () => driver,
    getSchemaSnapshotAsync: vi.fn(loadSnapshot),
    onDidDisconnect: createEventSource<string>().event,
    onDidRefreshSchemas: createEventSource<string>().event,
  });
}

describe("ErdGraphService", () => {
  it("uses snapshot columns only next to current relations and retries tables missing from the batch", async () => {
    const driver = {
      ...redisMetadataDriver(),
      listObjects: async () => redisDiscovery(["users", "orders", "items"]),
      describeTable: async () => [
        {
          name: "id",
          type: "int",
          nullable: false,
          isPrimaryKey: true,
          isForeignKey: false,
        },
      ],
      describeColumns: vi.fn(async () => [
        {
          name: "fresh",
          nativeType: "text",
          nullable: true,
          isPrimaryKey: false,
          isForeignKey: false,
        },
      ]),
      getErdRelations: async () =>
        new Map([
          ["users", { uniqueColumnSets: [], foreignKeys: [] }],
          [
            "items",
            {
              uniqueColumnSets: [],
              // Added after the snapshot was loaded.
              foreignKeys: [
                {
                  constraintName: "fk",
                  column: "user_id",
                  referencedSchema: "public",
                  referencedTable: "users",
                  referencedColumn: "id",
                },
              ],
            },
          ],
        ]),
    };
    let schema: Awaited<ReturnType<typeof loadSchemaScope>> | undefined;
    const service = new ErdGraphService(
      createFakeConnectionManager({
        getConnection: () => ({ type: "postgres" }),
        getDriver: () => driver,
        // Read for this request, as a cold ERD does.
        getSchemaSnapshotAsync: async () => {
          schema ??= await loadSchemaScope(
            driver as unknown as IDBDriver,
            "app",
            "public",
          );
          return { databases: [{ name: "app", schemas: [schema] }] };
        },
        onDidDisconnect: createEventSource<string>().event,
        onDidRefreshSchemas: createEventSource<void>().event,
      }),
    );
    try {
      const { graph } = await service.getGraph({
        connectionId: "db",
        database: "app",
      });
      expect(graph.nodes.map((node) => node.columns[0]?.name)).toEqual([
        "fresh",
        "fresh",
        "id",
      ]);
      expect(driver.describeColumns).toHaveBeenCalledWith(
        "app",
        "public",
        "items",
      );
      expect(driver.describeColumns).toHaveBeenCalledWith(
        "app",
        "public",
        "orders",
      );
      expect(driver.describeColumns).toHaveBeenCalledTimes(2);
      expect(driver.getIndexes).toHaveBeenCalledTimes(2);
      expect(driver.getForeignKeys.mock.calls).toEqual([
        ["app", "public", "items"],
        ["app", "public", "orders"],
      ]);
      const loaded = schema as NonNullable<typeof schema>;
      schema = new PartialSchemaLoadError(loaded, new Set(["users"]), [
        "offline",
      ]).withCachedColumns(loaded);
      const refreshed = await service.getGraph(
        { connectionId: "db", database: "app" },
        true,
      );
      expect(
        refreshed.graph.nodes.find((n) => n.table === "users")?.columns[0]
          ?.name,
      ).toBe("fresh");
    } finally {
      service.dispose();
    }
  });
  it("re-reads in one batch the columns of a snapshot read before the request", async () => {
    // Another client changes the table after the tree loaded the schema.
    let version = "before";
    const current = () => [
      {
        name: version,
        type: `${version}_t`,
        nullable: version === "before",
        isPrimaryKey: false,
        isForeignKey: false,
      },
    ];
    const driver = {
      ...redisMetadataDriver(),
      listObjects: async () => redisDiscovery(["a", "b"]),
      describeTable: vi.fn(async () => current()),
      describeTables: vi.fn(
        async (_database: string, _schema: string, tables: readonly string[]) =>
          // "b" is missing from the batch and is read alone.
          new Map(tables.filter((t) => t !== "b").map((t) => [t, current()])),
      ),
      columnNativeType: (column: { type: string }) => `native ${column.type}`,
      describeColumns: vi.fn(async () =>
        current().map(({ type, ...column }) => ({
          ...column,
          nativeType: `native ${type}`,
        })),
      ),
      getErdRelations: vi.fn(
        async (_database: string, _schema: string, tables: readonly string[]) =>
          new Map(
            tables.map((t) => [t, { uniqueColumnSets: [], foreignKeys: [] }]),
          ),
      ),
    };
    const schema = await loadSchemaScope(
      driver as unknown as IDBDriver,
      "app",
      "public",
    );
    version = "after";
    driver.describeTables.mockClear();
    const service = new ErdGraphService(
      createFakeConnectionManager({
        getConnection: () => ({ type: "postgres" }),
        getDriver: () => driver,
        getSchemaSnapshotAsync: async () => ({
          databases: [{ name: "app", schemas: [schema] }],
        }),
        onDidDisconnect: createEventSource<string>().event,
        onDidRefreshSchemas: createEventSource<void>().event,
      }),
    );
    try {
      const { graph } = await service.getGraph({
        connectionId: "db",
        database: "app",
      });
      expect(graph.nodes.map((node) => node.columns)).toEqual(
        ["a", "b"].map(() => [
          {
            name: "after",
            type: "native after_t",
            nullable: false,
            isPrimaryKey: false,
            primaryKeyRole: undefined,
            isForeignKey: false,
          },
        ]),
      );
      expect(driver.describeTables).toHaveBeenCalledExactlyOnceWith(
        "app",
        "public",
        ["a", "b"],
      );
      expect(driver.describeColumns).toHaveBeenCalledExactlyOnceWith(
        "app",
        "public",
        "b",
      );
      expect(driver.getErdRelations).toHaveBeenCalledOnce();
    } finally {
      service.dispose();
    }
  });
  it.each([
    {
      renamed: "source column",
      target: "users",
      stale: { column: "old" },
      reread: ["items"],
    },
    {
      renamed: "target column",
      target: "users",
      stale: { referencedColumn: "old" },
      reread: ["items", "users"],
    },
    {
      renamed: "target table",
      target: "people",
      stale: { referencedTable: "users" },
      reread: ["items", "users"],
    },
  ])("re-reads the tables of a foreign key whose $renamed was renamed between the batch reads", async ({
    reread,
    stale,
    target,
  }) => {
    const columns = (table: string) => [
      {
        name: table === "users" ? "id" : "user_id",
        type: "int",
        nativeType: "int",
        nullable: false,
        isPrimaryKey: false,
        isForeignKey: false,
      },
    ];
    const foreignKeys = (table: string, names = {}) =>
      table === "users"
        ? []
        : [
            {
              constraintName: "fk",
              column: "user_id",
              referencedSchema: "public",
              referencedTable: target,
              referencedColumn: "id",
              ...names,
            },
          ];
    const driver = {
      ...redisMetadataDriver(),
      listObjects: async () => redisDiscovery(["audit", "items", "users"]),
      describeTables: async (_database: string, _schema: string, t: string[]) =>
        new Map(
          t
            .filter((name) => name !== "users" || target === "users")
            .map((name) => [name, columns(name)]),
        ),
      describeColumns: vi.fn(async (_database: string, _schema: string, t) =>
        columns(t),
      ),
      getForeignKeys: async (_database: string, _schema: string, t: string) =>
        foreignKeys(t === "items" ? t : "users"),
      getErdRelations: async (
        _database: string,
        _schema: string,
        t: string[],
      ) =>
        new Map(
          t.map((name) => [
            name,
            {
              uniqueColumnSets: [],
              foreignKeys: foreignKeys(
                name === "items" ? name : "users",
                stale,
              ),
            },
          ]),
        ),
    };
    const service = new ErdGraphService(
      createFakeConnectionManager({
        getConnection: () => ({ type: "pg" }),
        getDriver: () => driver,
        getSchemaSnapshotAsync: async () => ({
          databases: [
            {
              name: "app",
              schemas: [
                await loadSchemaScope(
                  driver as unknown as IDBDriver,
                  "app",
                  "public",
                ),
              ],
            },
          ],
        }),
        onDidDisconnect: createEventSource<string>().event,
        onDidRefreshSchemas: createEventSource<void>().event,
      }),
    );
    try {
      const { graph } = await service.getGraph({
        connectionId: "db",
        database: "app",
      });
      const edge = { fromColumn: "user_id", toColumn: "id" };
      expect(graph.edges).toMatchObject(target === "users" ? [edge] : []);
      expect(graph.externalReferences?.map(({ table }) => table)).toEqual(
        target === "users" ? undefined : [target],
      );
      // Other tables keep their batch read.
      expect(driver.describeColumns.mock.calls.map(([, , t]) => t)).toEqual(
        reread,
      );
    } finally {
      service.dispose();
    }
  });
  it("keeps the native types describeColumns reports in the snapshot projection", async () => {
    const driver = new MSSQLDriver({
      id: "m",
      name: "m",
      type: "mssql",
      host: "localhost",
    } as ConnectionConfig);
    vi.spyOn(driver, "listObjects").mockResolvedValue([
      { schema: "dbo", name: "t", type: "table" },
    ]);
    vi.spyOn(driver, "describeTable").mockResolvedValue(
      [
        { name: "phone", type: "phone", baseType: "varchar(20)" },
        { name: "owner", type: "sysname" },
        { name: "id", type: "int" },
      ].map((column) => ({
        ...column,
        nullable: false,
        isPrimaryKey: false,
        isForeignKey: false,
      })),
    );
    const schema = await loadSchemaScope(driver, "app", "dbo");
    const described = await driver.describeColumns("app", "dbo", "t");
    expect(
      snapshotErdColumns
        .get(schema.objects[0].columns)
        ?.columns.map((column) => column.nativeType),
    ).toEqual(described.map((column) => column.nativeType));
    expect(described.map((column) => column.nativeType)).toEqual([
      "varchar(20)",
      "nvarchar(128)",
      "int",
    ]);
  });
  it.each([
    false,
    undefined,
  ])("retries capped direct Redis discovery and caches complete results (truncated flag: %s)", async (flag) => {
    const driver = redisMetadataDriver();
    const service = new ErdGraphService(
      redisConnectionManager(driver) as never,
    );
    const request = { connectionId: "redis-1", database: "db0" };
    try {
      const first = await service.getGraph(request);
      expect(first).toMatchObject({
        fromCache: false,
        partial: true,
        graph: {
          metadataIncomplete: true,
          discoveryTruncated: "redis-prefixes",
        },
      });
      expect(
        first.graph.nodes.map((node) => [node.schema, node.table]),
      ).toEqual([
        ["db0", REDIS_ALL_KEYS_TABLE],
        ["db0", "users"],
      ]);
      expect(await service.getGraph(request)).toEqual(first);
      expect(driver.listObjects).toHaveBeenCalledTimes(2);
      expect(driver.listObjects).toHaveBeenLastCalledWith("db0", "db0");

      driver.listObjects.mockResolvedValueOnce(
        redisDiscovery([REDIS_ALL_KEYS_TABLE, "orders", "users"], flag),
      );
      const complete = await service.getGraph(request);
      expect(complete).toMatchObject({ fromCache: false, partial: false });
      expect(complete.graph).not.toHaveProperty("metadataIncomplete");
      expect(complete.graph).not.toHaveProperty("discoveryTruncated");
      expect(complete.graph.nodes.map((node) => node.table)).toEqual([
        REDIS_ALL_KEYS_TABLE,
        "orders",
        "users",
      ]);
      expect(await service.getGraph(request)).toEqual({
        ...complete,
        fromCache: true,
      });
      expect(driver.listObjects).toHaveBeenCalledTimes(3);

      expect(await service.getGraph(request, true)).toEqual(first);
      expect(await service.getGraph(request)).toEqual(first);
      expect(driver.listObjects).toHaveBeenCalledTimes(5);
    } finally {
      service.dispose();
    }
  });

  it("warns for capped Redis snapshots only in scope and caches a complete reload", async () => {
    const driver = redisMetadataDriver();
    let snapshot: SchemaSnapshot | undefined;
    const getSnapshot = async () => {
      snapshot ??= {
        databases: [
          {
            name: "db0",
            schemas: [
              await loadSchemaScope(
                driver as unknown as IDBDriver,
                "db0",
                "db0",
              ),
            ],
          },
          {
            name: "db1",
            schemas: [
              {
                name: "db1",
                objects: [{ name: "sessions", type: "table", columns: [] }],
              },
            ],
          },
        ],
      };
      return snapshot;
    };
    const manager = {
      ...redisConnectionManager(driver, getSnapshot),
      getSchemaSnapshot: () => snapshot,
      getSchemaSnapshotState: () => ({ status: "loaded" }),
      onDidChangeSchemaState: createEventSource<string>().event,
      warmSchemaScope: vi.fn(),
      refreshSchemaCache: vi.fn(() => {
        snapshot = undefined;
      }),
    };
    const service = new ErdGraphService(manager as never);
    const request = { connectionId: "redis-1", database: "db0" };
    try {
      const first = await service.getGraph(request);
      expect(first).toMatchObject({
        fromCache: false,
        partial: true,
        graph: {
          metadataIncomplete: true,
          discoveryTruncated: "redis-prefixes",
        },
      });
      expect(first.graph.nodes.map((node) => node.table)).toEqual([
        REDIS_ALL_KEYS_TABLE,
        "users",
      ]);
      expect(await service.getGraph(request)).toEqual(first);
      expect(driver.listObjects).toHaveBeenCalledTimes(1);

      const otherRequest = { ...request, database: "db1" };
      const other = await service.getGraph(otherRequest);
      expect(other.partial).toBe(false);
      expect(other.graph).not.toHaveProperty("discoveryTruncated");
      expect(other.graph.nodes.map((node) => node.table)).toEqual(["sessions"]);
      expect(await service.getGraph(otherRequest)).toEqual({
        ...other,
        fromCache: true,
      });
      expect(await service.getGraph({ connectionId: "redis-1" })).toMatchObject(
        { partial: true },
      );

      driver.listObjects.mockResolvedValueOnce(
        redisDiscovery([REDIS_ALL_KEYS_TABLE, "orders", "users"], false),
      );
      const complete = await service.getGraph(request, true);
      expect(manager.refreshSchemaCache).toHaveBeenCalledWith({
        connectionId: "redis-1",
        reason: "manual",
      });
      expect(complete).toMatchObject({ fromCache: false, partial: false });
      expect(complete.graph).not.toHaveProperty("metadataIncomplete");
      expect(complete.graph).not.toHaveProperty("discoveryTruncated");
      expect(complete.graph.nodes.map((node) => node.table)).toEqual([
        REDIS_ALL_KEYS_TABLE,
        "orders",
        "users",
      ]);
      expect(await service.getGraph(request)).toEqual({
        ...complete,
        fromCache: true,
      });
      expect(driver.listObjects).toHaveBeenCalledTimes(2);
    } finally {
      service.dispose();
    }
  });

  it("keeps known Redis prefixes until fallback discovery completes", async () => {
    const snapshot: SchemaSnapshot = {
      databases: [
        {
          name: "db0",
          schemas: [
            {
              name: "db0",
              objectsTruncated: true,
              objects: [REDIS_ALL_KEYS_TABLE, "orders"].map((name) => ({
                name,
                type: "table",
                columns: [],
              })),
            },
          ],
        },
      ],
    };
    const driver = redisMetadataDriver();
    const manager = {
      ...redisConnectionManager(driver, async () => snapshot),
      getSchemaSnapshot: () => snapshot,
      getSchemaSnapshotState: (_id: string, scope: { kind: string }) => ({
        status: scope.kind === "schema" ? "error" : "loaded",
      }),
      onDidChangeSchemaState: createEventSource<string>().event,
      warmSchemaScope: vi.fn(),
    };
    const service = new ErdGraphService(manager as never);
    const request = { connectionId: "redis-1", database: "db0" };
    try {
      driver.listObjects.mockRejectedValueOnce(new Error("Discovery failed"));
      const unavailable = await service.getGraph(request);
      expect(unavailable).toMatchObject({
        fromCache: false,
        partial: true,
        graph: { discoveryTruncated: "redis-prefixes" },
      });
      expect(unavailable.graph.nodes.map((node) => node.table)).toEqual([
        REDIS_ALL_KEYS_TABLE,
        "orders",
      ]);

      const partial = await service.getGraph(request);
      expect(partial).toMatchObject({
        fromCache: false,
        partial: true,
        graph: { discoveryTruncated: "redis-prefixes" },
      });
      expect(partial.graph.nodes.map((node) => node.table)).toEqual([
        REDIS_ALL_KEYS_TABLE,
        "orders",
        "users",
      ]);

      driver.listObjects.mockResolvedValueOnce(
        redisDiscovery([REDIS_ALL_KEYS_TABLE, "users"]),
      );
      const complete = await service.getGraph(request);
      expect(complete).toMatchObject({ fromCache: false, partial: false });
      expect(complete.graph).not.toHaveProperty("discoveryTruncated");
      expect(complete.graph.nodes.map((node) => node.table)).toEqual([
        REDIS_ALL_KEYS_TABLE,
        "users",
      ]);
      expect(await service.getGraph(request)).toEqual({
        ...complete,
        fromCache: true,
      });
    } finally {
      service.dispose();
    }
  });

  it("keeps exact database/schema scopes, metadata requests and cache entries distinct", async () => {
    const names = ["sales", " sales ", "   "];
    const driver = {
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: names.map((name) => ({
          name,
          schemas: names.map((name) => ({
            name,
            objects: [{ name: "orders", type: "table", columns: [] }],
          })),
        })),
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    try {
      for (const database of names) {
        for (const schema of names) {
          const request = { connectionId: "conn-1", database, schema };
          const result = await service.getGraph(request);
          expect(result.fromCache).toBe(false);
          expect(result.graph.scope).toEqual({ database, schema });
          expect(result.graph.nodes).toEqual([
            expect.objectContaining({
              id: JSON.stringify([database, schema, "orders"]),
              database,
              schema,
            }),
          ]);
          for (const method of [
            driver.describeColumns,
            driver.getForeignKeys,
            driver.getIndexes,
          ]) {
            expect(method).toHaveBeenLastCalledWith(database, schema, "orders");
          }
          expect(await service.getGraph(request)).toEqual({
            graph: result.graph,
            fromCache: true,
            partial: false,
          });
        }
      }
      expect(driver.describeColumns).toHaveBeenCalledTimes(9);

      const unscoped = await service.getGraph({ connectionId: "conn-1" });
      expect(unscoped.fromCache).toBe(false);
      expect(unscoped.graph.nodes).toHaveLength(9);
      expect(
        await service.getGraph({
          connectionId: "conn-1",
          database: "",
          schema: "",
        }),
      ).toEqual({ graph: unscoped.graph, fromCache: true, partial: false });
      const databaseOnly = await service.getGraph({
        connectionId: "conn-1",
        database: "sales",
        schema: "",
      });
      expect(databaseOnly.fromCache).toBe(false);
      expect(databaseOnly.graph.nodes).toHaveLength(3);
    } finally {
      service.dispose();
    }
  });

  it.each([
    "discovery",
    "warmup-snapshot",
    "warmup-discovery",
  ])("preserves exact schemas during %s, excluding only empty names", async (mode) => {
    const names = ["sales", " sales ", "   "];
    const snapshot = {
      databases: [
        {
          name: " sales ",
          schemas:
            mode === "warmup-snapshot"
              ? [...names, ""].map((name) => ({ name, objects: [] }))
              : [],
        },
      ],
    };
    const driver = {
      listSchemas: vi.fn(async () =>
        [...names, "", " sales "].map((name) => ({ name })),
      ),
      listObjects: vi.fn(async () => [{ name: "orders", type: "table" }]),
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const warmSchemaScope = vi.fn();
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => snapshot),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      ...(mode === "discovery"
        ? {}
        : {
            getSchemaSnapshot: vi.fn(() => snapshot),
            getSchemaSnapshotState: vi.fn(() => ({ status: "idle" })),
            warmSchemaScope,
            onDidChangeSchemaState: createEventSource<string>().event,
          }),
    });
    const service = new ErdGraphService(connectionManager as never);
    try {
      const { graph } = await service.getGraph({
        connectionId: "conn-1",
        database: " sales ",
      });
      expect(graph.nodes.map((node) => node.schema).sort()).toEqual(
        [...names].sort(),
      );
      expect(driver.listObjects).toHaveBeenCalledTimes(3);
      for (const schema of names) {
        expect(driver.listObjects).toHaveBeenCalledWith(" sales ", schema);
        expect(driver.describeColumns).toHaveBeenCalledWith(
          " sales ",
          schema,
          "orders",
        );
        if (mode !== "discovery") {
          expect(warmSchemaScope).toHaveBeenCalledWith("conn-1", {
            kind: "schema",
            database: " sales ",
            schema,
          });
        }
      }
      if (mode !== "discovery") {
        expect(warmSchemaScope).toHaveBeenCalledTimes(4);
        expect(warmSchemaScope).toHaveBeenCalledWith("conn-1", {
          kind: "database",
          database: " sales ",
        });
      }
    } finally {
      service.dispose();
    }
  });

  it("uses exact foreign-key schema names and falls back only for an empty schema", async () => {
    const schemas = ["source", "sales", " sales ", "   "];
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
        getForeignKeys: vi.fn(async (_database, schema) =>
          schema === "source"
            ? ["", ...schemas.slice(1)].map((referencedSchema, index) => ({
                column: `fk_${index}`,
                referencedSchema,
                referencedTable: "users",
                referencedColumn: "id",
                constraintName: `fk_${index}`,
              }))
            : [],
        ),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: schemas.map((name) => ({
              name,
              objects: [{ name: "users", type: "table", columns: [] }],
            })),
          },
        ],
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    try {
      const { graph } = await service.getGraph({
        connectionId: "conn-1",
        database: "app_db",
      });
      expect(graph.edges.map((edge) => edge.toTableId).sort()).toEqual(
        schemas
          .map((schema) => JSON.stringify(["app_db", schema, "users"]))
          .sort(),
      );
    } finally {
      service.dispose();
    }
  });

  it("preserves quoted case-sensitive and special column names in nodes and foreign keys", async () => {
    const names = ["Foo", "foo", "FOO", "%", "%25", "列/Имя 🐘"];
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns: vi.fn(async () =>
          names.map((name, index) => ({
            name,
            nativeType: "text",
            isPrimaryKey: false,
            isForeignKey: true,
            nullable: index === 1,
          })),
        ),
        getForeignKeys: vi.fn(async () =>
          names.map((name, index) => ({
            column: name,
            referencedSchema: "public",
            referencedTable: "quoted",
            referencedColumn: names[(index + 1) % names.length],
            constraintName: `fk-${index}`,
          })),
        ),
        getIndexes: vi.fn(async () => [
          { name: "unique-Foo", unique: true, columns: ["Foo"] },
        ]),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "quoted", type: "table", columns: [] }],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      onDidChangeSchemaState: createEventSource<string>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    try {
      const { graph } = await service.getGraph({
        connectionId: "conn-1",
        database: "app_db",
        schema: "public",
      });
      expect(graph.nodes[0].id).toBe(
        JSON.stringify(["app_db", "public", "quoted"]),
      );
      expect(graph.nodes[0].columns.map((column) => column.name)).toEqual(
        names,
      );
      expect(graph.edges).toHaveLength(names.length);
      names.forEach((name, index) => {
        expect(
          graph.edges.find((edge) => edge.fromColumn === name),
        ).toMatchObject({
          fromColumn: name,
          toColumn: names[(index + 1) % names.length],
          sourceNullable: index === 1,
          cardinality: index === 0 ? "one-to-one" : "many-to-one",
        });
      });
    } finally {
      service.dispose();
    }
  });

  it("marks every edge of a composite foreign key nullable when any column is nullable", async () => {
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns: vi.fn(async () => [
          {
            name: "tenant_id",
            nativeType: "int",
            isPrimaryKey: false,
            isForeignKey: true,
            nullable: false,
          },
          {
            name: "parent_id",
            nativeType: "int",
            isPrimaryKey: false,
            isForeignKey: true,
            nullable: true,
          },
        ]),
        getForeignKeys: vi.fn(async () =>
          ["tenant_id", "parent_id"].map((column) => ({
            column,
            referencedSchema: "public",
            referencedTable: "items",
            referencedColumn: column === "tenant_id" ? "tenant_id" : "id",
            constraintName: "fk_parent",
          })),
        ),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "items", type: "table", columns: [] }],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      onDidChangeSchemaState: createEventSource<string>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    try {
      const { graph } = await service.getGraph({
        connectionId: "conn-1",
        database: "app_db",
        schema: "public",
      });
      expect(
        graph.edges.map((edge) => [edge.fromColumn, edge.sourceNullable]),
      ).toEqual([
        ["parent_id", true],
        ["tenant_id", true],
      ]);
    } finally {
      service.dispose();
    }
  });

  it("builds deterministic graph nodes and edges", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const describeColumns = vi.fn(async (_database, _schema, table) => [
      {
        name: "id",
        nativeType: "int4",
        isPrimaryKey: true,
        primaryKeyRole: "partition",
        isForeignKey: false,
        nullable: false,
      },
      {
        name: table === "orders" ? "user_id" : `${table}_name`,
        nativeType: "text",
        isPrimaryKey: false,
        isForeignKey: table === "orders",
        nullable: false,
      },
      // SQLite: no declared type (reported as text) and a STRICT ANY column.
      ...["text", "any"].map((nativeType) => ({
        name: `untyped_${nativeType}`,
        nativeType,
        sqliteUntyped: true,
        isPrimaryKey: false,
        isForeignKey: false,
        nullable: true,
      })),
    ]);
    const getForeignKeys = vi.fn(async (_database, _schema, table) => {
      if (table === "orders") {
        return [
          {
            column: "user_id",
            referencedSchema: "public",
            referencedTable: "users",
            referencedColumn: "id",
            constraintName: "orders_user_id_fkey",
          },
        ];
      }
      return [];
    });

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns,
        getForeignKeys,
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [
                  { name: "orders", type: "table", columns: [] },
                  { name: "users", type: "table", columns: [] },
                ],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });

    expect(result.fromCache).toBe(false);
    expect(result.graph.nodes.map((node) => node.table)).toEqual([
      "orders",
      "users",
    ]);
    expect(result.graph.nodes[0]?.columns[0]).toMatchObject({
      name: "id",
      isPrimaryKey: true,
      primaryKeyRole: "partition",
    });
    expect(
      result.graph.nodes[0]?.columns.slice(2).map((column) => column.type),
    ).toEqual(["", "any"]);
    expect(result.graph.edges).toEqual([
      {
        id: JSON.stringify([
          JSON.stringify(["app_db", "public", "orders"]),
          JSON.stringify(["app_db", "public", "users"]),
          "orders_user_id_fkey",
          "user_id",
          "id",
        ]),
        fromTableId: JSON.stringify(["app_db", "public", "orders"]),
        toTableId: JSON.stringify(["app_db", "public", "users"]),
        fromColumn: "user_id",
        toColumn: "id",
        constraintName: "orders_user_id_fkey",
        cardinality: "many-to-one",
        sourceNullable: false,
      },
    ]);

    service.dispose();
  });

  it("deduplicates repeated foreign keys and ignores edges outside the scoped graph", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns: vi.fn(async () => [
          {
            name: "id",
            nativeType: "int4",
            isPrimaryKey: true,
            isForeignKey: false,
            nullable: false,
          },
          {
            name: "user_id",
            nativeType: "int4",
            isPrimaryKey: false,
            isForeignKey: true,
            nullable: true,
          },
        ]),
        getIndexes: vi.fn(async () => []),
        getForeignKeys: vi.fn(async (_database, _schema, table) => {
          if (table !== "orders") {
            return [];
          }

          return [
            {
              column: "user_id",
              referencedSchema: "",
              referencedTable: "users",
              referencedColumn: "id",
              constraintName: "orders_user_id_fkey",
            },
            {
              column: "user_id",
              referencedSchema: "public",
              referencedTable: "users",
              referencedColumn: "id",
              constraintName: "orders_user_id_fkey",
            },
            {
              column: "audit_id",
              referencedSchema: "audit",
              referencedTable: "entries",
              referencedColumn: "id",
              constraintName: "orders_audit_id_fkey",
            },
          ];
        }),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [
                  { name: "orders", type: "table", columns: [] },
                  { name: "users", type: "table", columns: [] },
                ],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });

    expect(result.graph.edges).toEqual([
      {
        id: JSON.stringify([
          JSON.stringify(["app_db", "public", "orders"]),
          JSON.stringify(["app_db", "public", "users"]),
          "orders_user_id_fkey",
          "user_id",
          "id",
        ]),
        fromTableId: JSON.stringify(["app_db", "public", "orders"]),
        toTableId: JSON.stringify(["app_db", "public", "users"]),
        fromColumn: "user_id",
        toColumn: "id",
        constraintName: "orders_user_id_fkey",
        cardinality: "many-to-one",
        sourceNullable: true,
      },
    ]);

    service.dispose();
  });

  it("uses cache and invalidates on schema refresh, not transient state changes", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const describeColumns = vi.fn(async () => [
      {
        name: "id",
        nativeType: "int4",
        isPrimaryKey: true,
        isForeignKey: false,
        nullable: false,
      },
    ]);

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns,
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "users", type: "table", columns: [] }],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);
    const request = {
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    };

    const first = await service.getGraph(request);
    const second = await service.getGraph(request);

    expect(first.fromCache).toBe(false);
    expect(second.fromCache).toBe(true);
    expect(describeColumns).toHaveBeenCalledTimes(1);

    schemaState.fire("conn-1");

    const afterStateChange = await service.getGraph(request);
    expect(afterStateChange.fromCache).toBe(true);
    expect(describeColumns).toHaveBeenCalledTimes(1);

    refresh.fire();

    const third = await service.getGraph(request);
    expect(third.fromCache).toBe(false);
    expect(describeColumns).toHaveBeenCalledTimes(2);

    service.dispose();
  });

  it("bypasses cache on force reload and clears cached graphs on disconnect and refresh", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const describeColumns = vi.fn(async () => [
      {
        name: "id",
        nativeType: "int4",
        isPrimaryKey: true,
        isForeignKey: false,
        nullable: false,
      },
    ]);

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        describeColumns,
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "users", type: "table", columns: [] }],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);
    const request = {
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    };

    await service.getGraph(request);
    await service.getGraph(request, true);
    disconnect.fire("conn-1");
    await service.getGraph(request);
    refresh.fire();
    await service.getGraph(request);

    expect(describeColumns).toHaveBeenCalledTimes(4);

    service.dispose();
  });

  it("throws when the connection is not active", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => undefined),
      getSchemaSnapshotAsync: vi.fn(),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    await expect(
      service.getGraph({
        connectionId: "conn-1",
      }),
    ).rejects.toThrow("Not connected");

    service.dispose();
  });

  it("falls back to driver discovery when database snapshot has no loaded schemas", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        listSchemas: vi.fn(async () => [{ name: "dbo" }]),
        listObjects: vi.fn(async () => [
          { name: "users", type: "table" },
          { name: "v_users", type: "view" },
        ]),
        describeColumns: vi.fn(async () => [
          {
            name: "id",
            nativeType: "int",
            isPrimaryKey: true,
            isForeignKey: false,
            nullable: false,
          },
        ]),
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
    });

    expect(result.graph.nodes).toHaveLength(1);
    expect(result.graph.nodes[0]).toEqual(
      expect.objectContaining({
        database: "app_db",
        schema: "dbo",
        table: "users",
      }),
    );

    service.dispose();
  });

  it("warms unopened database and schema scopes into the tree cache before building the graph", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    let snapshot: SchemaSnapshot = {
      databases: [
        {
          name: "archive_db",
          schemas: [],
        },
      ],
    };
    let databaseScopeLoaded = false;
    const loadedSchemaNames = new Set<string>();

    const warmSchemaScope = vi.fn(
      (
        connectionId: string,
        scope:
          | { kind: "database"; database: string }
          | { kind: "schema"; database: string; schema: string },
      ) => {
        if (connectionId !== "conn-1" || scope.database !== "archive_db") {
          return;
        }

        if (scope.kind === "database") {
          databaseScopeLoaded = true;
          snapshot = {
            databases: [
              {
                name: "archive_db",
                schemas: [
                  { name: "public", objects: [] },
                  { name: "audit", objects: [] },
                ],
              },
            ],
          };
          schemaState.fire(connectionId);
          return;
        }

        snapshot = {
          databases: [
            {
              name: "archive_db",
              schemas: [
                {
                  name: "public",
                  objects: [
                    { name: "users", type: "table" as const, columns: [] },
                  ],
                },
                {
                  name: "audit",
                  objects: [
                    {
                      name: "audit_log",
                      type: "table" as const,
                      columns: [],
                    },
                  ],
                },
              ].filter((schemaEntry) =>
                schemaEntry.name === scope.schema
                  ? true
                  : loadedSchemaNames.has(schemaEntry.name) ||
                    snapshot.databases[0]?.schemas.some(
                      (loadedSchema) => loadedSchema.name === schemaEntry.name,
                    ),
              ),
            },
          ],
        };
        loadedSchemaNames.add(scope.schema);
        schemaState.fire(connectionId);
      },
    );

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        listSchemas: vi.fn(async () => [{ name: "public" }, { name: "audit" }]),
        describeColumns: vi.fn(async (_database, schema, table) => [
          {
            name: schema === "audit" ? "event_id" : "id",
            nativeType: table === "audit_log" ? "bigint" : "int4",
            isPrimaryKey: true,
            isForeignKey: false,
            nullable: false,
          },
        ]),
        listObjects: vi.fn(async () => []),
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => snapshot),
      getSchemaSnapshot: vi.fn(() => snapshot),
      getSchemaSnapshotState: vi.fn(
        (
          _connectionId: string,
          scope:
            | { kind: "database"; database: string }
            | { kind: "schema"; database: string; schema: string },
        ) => ({
          snapshot: { databases: [] },
          status:
            scope.kind === "database"
              ? databaseScopeLoaded
                ? "loaded"
                : "idle"
              : loadedSchemaNames.has(scope.schema)
                ? "loaded"
                : "idle",
          isPartial: false,
        }),
      ),
      warmSchemaScope,
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "archive_db",
    });

    expect(warmSchemaScope).toHaveBeenCalledTimes(3);
    expect(warmSchemaScope).toHaveBeenCalledWith("conn-1", {
      kind: "database",
      database: "archive_db",
    });
    expect(warmSchemaScope).toHaveBeenCalledWith("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "public",
    });
    expect(warmSchemaScope).toHaveBeenCalledWith("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });
    expect(
      result.graph.nodes.map((node) => `${node.schema}.${node.table}`),
    ).toEqual(["audit.audit_log", "public.users"]);

    service.dispose();
  });

  it("bounds scope warmup waiting when schema-state events are never emitted", async () => {
    vi.useFakeTimers();

    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        listSchemas: vi.fn(async () => [{ name: "public" }]),
        listObjects: vi.fn(async () => [{ name: "users", type: "table" }]),
        describeColumns: vi.fn(async () => [
          {
            name: "id",
            nativeType: "int",
            isPrimaryKey: true,
            isForeignKey: false,
            nullable: false,
          },
        ]),
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "archive_db",
            schemas: [],
          },
        ],
      })),
      getSchemaSnapshot: vi.fn(() => ({
        databases: [
          {
            name: "archive_db",
            schemas: [],
          },
        ],
      })),
      getSchemaSnapshotState: vi.fn(() => ({
        snapshot: { databases: [] },
        status: "loading",
        isPartial: false,
      })),
      warmSchemaScope: vi.fn(),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    const graphPromise = service.getGraph({
      connectionId: "conn-1",
      database: "archive_db",
    });

    await vi.advanceTimersByTimeAsync(9000);

    await expect(graphPromise).resolves.toMatchObject({
      graph: {
        nodes: [expect.objectContaining({ table: "users", schema: "public" })],
      },
      fromCache: false,
    });

    service.dispose();
    vi.useRealTimers();
  });

  it("treats idle scope state as a terminal warmup condition", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const getSchemaSnapshotState = vi
      .fn()
      .mockReturnValueOnce({
        snapshot: { databases: [] },
        status: "idle",
        isPartial: false,
      })
      .mockReturnValueOnce({
        snapshot: { databases: [] },
        status: "idle",
        isPartial: false,
      });

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => ({
        isConnected: () => true,
        listSchemas: vi.fn(async () => [{ name: "public" }]),
        listObjects: vi.fn(async () => [{ name: "users", type: "table" }]),
        describeColumns: vi.fn(async () => [
          {
            name: "id",
            nativeType: "int",
            isPrimaryKey: true,
            isForeignKey: false,
            nullable: false,
          },
        ]),
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      })),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [{ name: "archive_db", schemas: [] }],
      })),
      getSchemaSnapshot: vi.fn(() => ({
        databases: [{ name: "archive_db", schemas: [] }],
      })),
      getSchemaSnapshotState,
      warmSchemaScope: vi.fn(),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    await expect(
      service.getGraph({
        connectionId: "conn-1",
        database: "archive_db",
      }),
    ).resolves.toMatchObject({
      graph: {
        nodes: [expect.objectContaining({ table: "users", schema: "public" })],
      },
    });

    expect(connectionManager.warmSchemaScope).toHaveBeenCalledTimes(1);

    service.dispose();
  });

  it("stops warmup waiting when connection is no longer active", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();

    const liveDriver = {
      isConnected: vi.fn(() => false),
      listSchemas: vi.fn(async () => []),
      listObjects: vi.fn(async () => []),
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };

    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => liveDriver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [{ name: "archive_db", schemas: [] }],
      })),
      getSchemaSnapshot: vi.fn(() => ({
        databases: [{ name: "archive_db", schemas: [] }],
      })),
      getSchemaSnapshotState: vi.fn(() => ({
        snapshot: { databases: [] },
        status: "loading",
        isPartial: false,
      })),
      warmSchemaScope: vi.fn(),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });

    const service = new ErdGraphService(connectionManager as never);

    await expect(
      service.getGraph({
        connectionId: "conn-1",
        database: "archive_db",
      }),
    ).resolves.toMatchObject({
      graph: {
        nodes: [],
      },
      fromCache: false,
    });

    service.dispose();
  });

  it("does not cache a graph completed after disconnect", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();
    let resolveColumns!: (value: unknown[]) => void;
    const columns = new Promise<unknown[]>((resolve) => {
      resolveColumns = resolve;
    });
    const driver = {
      describeColumns: vi.fn(() => columns),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "users", type: "table", columns: [] }],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });
    const service = new ErdGraphService(connectionManager as never);
    const pending = service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });

    disconnect.fire("conn-1");
    resolveColumns([]);

    await expect(pending).rejects.toThrow(
      "Connection changed while the ERD was loading",
    );
    service.dispose();
  });

  it("stops issuing metadata queries after the request signal aborts", async () => {
    let releaseColumns!: () => void;
    const columns = new Promise<unknown[]>((resolve) => {
      releaseColumns = () => resolve([]);
    });
    const driver = {
      describeColumns: vi.fn(() => columns),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const tables = Array.from({ length: 10 }, (_, index) => `t${index}`);
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: tables.map((name) => ({
                  name,
                  type: "table",
                  columns: [],
                })),
              },
            ],
          },
        ],
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      onDidChangeSchemaState: createEventSource<string>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    const request = {
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    };
    const controller = new AbortController();
    try {
      const pending = service.getGraph(request, false, controller.signal);
      await vi.waitFor(() => {
        expect(driver.describeColumns).toHaveBeenCalledTimes(3);
      });

      controller.abort();
      releaseColumns();

      await expect(pending).rejects.toMatchObject({ name: "AbortError" });
      expect(driver.describeColumns).toHaveBeenCalledTimes(3);

      const reloaded = await service.getGraph(request);
      expect(reloaded.fromCache).toBe(false);
      expect(reloaded.graph.nodes).toHaveLength(10);
    } finally {
      service.dispose();
    }
  });

  it("stops waiting for schema warmup when the request signal aborts", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const driver = {
      isConnected: vi.fn(() => true),
      listSchemas: vi.fn(async () => []),
      listObjects: vi.fn(async () => []),
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const snapshot = {
      databases: [
        {
          name: "app_db",
          schemas: [
            {
              name: "public",
              objects: [{ name: "users", type: "table", columns: [] }],
            },
          ],
        },
      ],
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => snapshot),
      getSchemaSnapshot: vi.fn(() => snapshot),
      getSchemaSnapshotState: vi.fn(
        (_connectionId: string, scope: { kind: string }) => ({
          status: scope.kind === "schema" ? "loading" : "loaded",
        }),
      ),
      warmSchemaScope: vi.fn(() => {
        setTimeout(() => controller.abort(), 100);
      }),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      onDidChangeSchemaState: createEventSource<string>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    try {
      const pending = service.getGraph(
        { connectionId: "conn-1", database: "app_db" },
        false,
        controller.signal,
      );
      const assertion = expect(pending).rejects.toMatchObject({
        name: "AbortError",
      });
      await vi.advanceTimersByTimeAsync(100);
      await assertion;

      expect(connectionManager.warmSchemaScope).toHaveBeenCalledOnce();
      expect(vi.getTimerCount()).toBe(0);
      expect(driver.listObjects).not.toHaveBeenCalled();
      expect(driver.describeColumns).not.toHaveBeenCalled();
    } finally {
      service.dispose();
      vi.useRealTimers();
    }
  });

  it("rebuilds instead of caching a graph completed after schema refresh", async () => {
    const disconnect = createEventSource<string>();
    const refresh = createEventSource<void>();
    const schemaState = createEventSource<string>();
    let resolveColumns!: (value: unknown[]) => void;
    const columns = new Promise<unknown[]>((resolve) => {
      resolveColumns = resolve;
    });
    const driver = {
      describeColumns: vi.fn(() => columns),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "users", type: "table", columns: [] }],
              },
            ],
          },
        ],
      })),
      onDidDisconnect: disconnect.event,
      onDidRefreshSchemas: refresh.event,
      onDidChangeSchemaState: schemaState.event,
    });
    const service = new ErdGraphService(connectionManager as never);
    const pending = service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });

    refresh.fire();
    resolveColumns([]);

    await expect(pending).resolves.toMatchObject({ fromCache: false });
    expect(connectionManager.getSchemaSnapshotAsync).toHaveBeenCalledTimes(2);
    service.dispose();
  });

  it("discovers schemas whose scope warmup times out and caches the complete graph", async () => {
    vi.useFakeTimers();
    try {
      const snapshot = {
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: [{ name: "users", type: "table", columns: [] }],
              },
              { name: "audit", objects: [] },
            ],
          },
        ],
      };
      const driver = {
        isConnected: () => true,
        listSchemas: vi.fn(async () => [{ name: "public" }, { name: "audit" }]),
        listObjects: vi.fn(async (_database: string, schema: string) =>
          schema === "audit" ? [{ name: "audit_log", type: "table" }] : [],
        ),
        describeColumns: vi.fn(async () => []),
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      };
      const connectionManager = createFakeConnectionManager({
        getDriver: vi.fn(() => driver),
        getSchemaSnapshotAsync: vi.fn(async () => snapshot),
        getSchemaSnapshot: vi.fn(() => snapshot),
        getSchemaSnapshotState: vi.fn(
          (
            _connectionId: string,
            scope: { kind: string; schema?: string },
          ) => ({
            status:
              scope.kind === "schema" && scope.schema === "audit"
                ? "loading"
                : "loaded",
          }),
        ),
        warmSchemaScope: vi.fn(),
        onDidDisconnect: createEventSource<string>().event,
        onDidRefreshSchemas: createEventSource<void>().event,
        onDidChangeSchemaState: createEventSource<string>().event,
      });
      const service = new ErdGraphService(connectionManager as never);
      const request = { connectionId: "conn-1", database: "app_db" };

      const pending = service.getGraph(request);
      await vi.advanceTimersByTimeAsync(5000);
      const result = await pending;

      expect(driver.listObjects).toHaveBeenCalledTimes(1);
      expect(driver.listObjects).toHaveBeenCalledWith("app_db", "audit");
      expect(
        result.graph.nodes.map((node) => `${node.schema}.${node.table}`),
      ).toEqual(["audit.audit_log", "public.users"]);
      expect(result.partial).toBe(false);
      expect(await service.getGraph(request)).toMatchObject({
        fromCache: true,
      });
      service.dispose();
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    { tables: ["audit_log"], discoveryFails: false },
    { tables: [], discoveryFails: false },
    { tables: [], discoveryFails: true },
  ])("replaces stale tables only when schema discovery succeeds: %j", async ({
    tables,
    discoveryFails,
  }) => {
    vi.useFakeTimers();
    try {
      const snapshot = {
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "audit",
                objects: [
                  { name: "dropped_log", type: "table", columns: [] },
                  { name: "audit_log", type: "table", columns: [] },
                ],
              },
            ],
          },
        ],
      };
      const driver = {
        isConnected: () => true,
        listSchemas: vi.fn(async () => [{ name: "audit" }]),
        listObjects: vi.fn(async () => {
          if (discoveryFails) throw new Error("permission denied");
          return tables.map((name) => ({ name, type: "table" }));
        }),
        describeColumns: vi.fn(async () => []),
        getForeignKeys: vi.fn(async () => []),
        getIndexes: vi.fn(async () => []),
      };
      const connectionManager = createFakeConnectionManager({
        getDriver: vi.fn(() => driver),
        getSchemaSnapshotAsync: vi.fn(async () => snapshot),
        getSchemaSnapshot: vi.fn(() => snapshot),
        getSchemaSnapshotState: vi.fn(
          (_connectionId: string, scope: { kind: string }) => ({
            status: scope.kind === "schema" ? "loading" : "loaded",
          }),
        ),
        warmSchemaScope: vi.fn(),
        refreshSchemaCache: vi.fn(),
        onDidDisconnect: createEventSource<string>().event,
        onDidRefreshSchemas: createEventSource<void>().event,
        onDidChangeSchemaState: createEventSource<string>().event,
      });
      const service = new ErdGraphService(connectionManager as never);

      const pending = service.getGraph(
        { connectionId: "conn-1", database: "app_db" },
        true,
      );
      await vi.advanceTimersByTimeAsync(5000);
      const result = await pending;

      expect(
        result.graph.nodes.map((node) => `${node.schema}.${node.table}`),
      ).toEqual(
        discoveryFails
          ? ["audit.audit_log", "audit.dropped_log"]
          : tables.map((table) => `audit.${table}`),
      );
      if (!discoveryFails) {
        expect(driver.describeColumns).not.toHaveBeenCalledWith(
          "app_db",
          "audit",
          "dropped_log",
        );
      }
      expect(result.partial).toBe(discoveryFails);
      service.dispose();
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not cache a partial graph when an unloaded schema cannot be discovered", async () => {
    const snapshot = {
      databases: [
        {
          name: "app_db",
          schemas: [
            {
              name: "public",
              objects: [{ name: "users", type: "table", columns: [] }],
            },
            { name: "audit", objects: [] },
          ],
        },
      ],
    };
    const driver = {
      isConnected: () => true,
      listObjects: vi.fn(async () => {
        throw new Error("permission denied");
      }),
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => snapshot),
      getSchemaSnapshot: vi.fn(() => snapshot),
      getSchemaSnapshotState: vi.fn(
        (_connectionId: string, scope: { kind: string; schema?: string }) =>
          scope.kind === "schema" && scope.schema === "audit"
            ? { status: "error", error: "boom" }
            : { status: "loaded" },
      ),
      warmSchemaScope: vi.fn(),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      onDidChangeSchemaState: createEventSource<string>().event,
    });
    const service = new ErdGraphService(connectionManager as never);
    const request = { connectionId: "conn-1", database: "app_db" };

    const first = await service.getGraph(request);
    expect(first.partial).toBe(true);
    expect(first.graph.nodes.map((node) => node.table)).toEqual(["users"]);
    expect(await service.getGraph(request)).toEqual({
      graph: first.graph,
      fromCache: false,
      partial: true,
    });
    expect(driver.listObjects).toHaveBeenCalledTimes(2);
    const reloaded = await service.getGraph(request, true);
    expect(reloaded).toMatchObject({ fromCache: false, partial: true });
    expect(driver.listObjects).toHaveBeenCalledTimes(3);
    service.dispose();
  });

  it.each([
    true,
    false,
  ])("tracks database scope failures through the driver schema list (listSchemas succeeds: %s)", async (listSchemasSucceeds) => {
    const snapshot = {
      databases: [
        {
          name: "app_db",
          schemas: [
            {
              name: "public",
              objects: [{ name: "users", type: "table", columns: [] }],
            },
          ],
        },
      ],
    };
    const driver = {
      isConnected: () => true,
      listSchemas: vi.fn(async () => {
        if (!listSchemasSucceeds) {
          throw new Error("permission denied");
        }
        return [{ name: "public" }, { name: "audit" }];
      }),
      listObjects: vi.fn(async () => [{ name: "audit_log", type: "table" }]),
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => snapshot),
      getSchemaSnapshot: vi.fn(() => snapshot),
      getSchemaSnapshotState: vi.fn(
        (_connectionId: string, scope: { kind: string; schema?: string }) =>
          scope.kind === "database"
            ? { status: "error", error: "boom" }
            : scope.schema === "public"
              ? { status: "loaded" }
              : { status: "idle" },
      ),
      warmSchemaScope: vi.fn(),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
      onDidChangeSchemaState: createEventSource<string>().event,
    });
    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
    });

    expect(result.partial).toBe(!listSchemasSucceeds);
    expect(
      result.graph.nodes.map((node) => `${node.schema}.${node.table}`),
    ).toEqual(
      listSchemasSucceeds
        ? ["audit.audit_log", "public.users"]
        : ["public.users"],
    );
    service.dispose();
  });

  it("skips driver discovery after the service is disposed", async () => {
    const driver = {
      listSchemas: vi.fn(async () => [{ name: "public" }]),
      listObjects: vi.fn(async () => [{ name: "users", type: "table" }]),
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async () => []),
      getIndexes: vi.fn(async () => []),
    };
    let service!: ErdGraphService;
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => {
        service.dispose();
        return { databases: [{ name: "app_db", schemas: [] }] };
      }),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
    });
    service = new ErdGraphService(connectionManager as never);

    await expect(
      service.getGraph({ connectionId: "conn-1", database: "app_db" }),
    ).rejects.toThrow("Connection changed while the ERD was loading");
    expect(driver.listSchemas).not.toHaveBeenCalled();
    expect(driver.listObjects).not.toHaveBeenCalled();
  });

  it("marks composite foreign keys covered by a unique index as one-to-one", async () => {
    const foreignKeys = [
      {
        column: "tenant_id",
        referencedSchema: "public",
        referencedTable: "accounts",
        referencedColumn: "tenant_id",
        constraintName: "profile_account_fk",
      },
      {
        column: "account_id",
        referencedSchema: "public",
        referencedTable: "accounts",
        referencedColumn: "id",
        constraintName: "profile_account_fk",
      },
      {
        column: "tenant_id",
        referencedSchema: "public",
        referencedTable: "tenants",
        referencedColumn: "id",
        constraintName: "profile_tenant_fk",
      },
    ];
    const indexes = [
      {
        name: "profiles_pkey",
        columns: ["tenant_id", "account_id"],
        unique: true,
        primary: true,
      },
    ];
    const driver = {
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async (_database, _schema, table) =>
        table === "profiles" ? foreignKeys : [],
      ),
      getIndexes: vi.fn(async (_database, _schema, table) =>
        table === "profiles" ? indexes : [],
      ),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: ["accounts", "profiles", "tenants"].map((name) => ({
                  name,
                  type: "table",
                  columns: [],
                })),
              },
            ],
          },
        ],
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
    });
    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });

    expect(
      result.graph.edges.map((edge) => [
        edge.constraintName,
        edge.fromColumn,
        edge.cardinality,
      ]),
    ).toEqual([
      ["profile_account_fk", "account_id", "one-to-one"],
      ["profile_account_fk", "tenant_id", "one-to-one"],
      ["profile_tenant_fk", "tenant_id", "many-to-one"],
    ]);
    service.dispose();
  });

  it.each([
    "partial",
    "unenforced",
  ])("does not treat %s unique indexes as one-to-one", async (flag) => {
    const driver = {
      describeColumns: vi.fn(async () => []),
      getForeignKeys: vi.fn(async (_database, _schema, table) =>
        table === "profiles"
          ? [
              {
                column: "account_id",
                referencedSchema: "public",
                referencedTable: "accounts",
                referencedColumn: "id",
                constraintName: "profile_account_fk",
              },
            ]
          : [],
      ),
      getIndexes: vi.fn(async (_database, _schema, table) =>
        table === "profiles"
          ? [
              {
                name: "profiles_active_account_key",
                columns: ["account_id"],
                unique: true,
                primary: false,
                [flag]: true,
              },
            ]
          : [],
      ),
    };
    const connectionManager = createFakeConnectionManager({
      getDriver: vi.fn(() => driver),
      getSchemaSnapshotAsync: vi.fn(async () => ({
        databases: [
          {
            name: "app_db",
            schemas: [
              {
                name: "public",
                objects: ["accounts", "profiles"].map((name) => ({
                  name,
                  type: "table",
                  columns: [],
                })),
              },
            ],
          },
        ],
      })),
      onDidDisconnect: createEventSource<string>().event,
      onDidRefreshSchemas: createEventSource<void>().event,
    });
    const service = new ErdGraphService(connectionManager as never);

    const result = await service.getGraph({
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
    });

    expect(result.graph.edges.map((edge) => edge.cardinality)).toEqual([
      "many-to-one",
    ]);
    service.dispose();
  });

  it.each([
    "batched",
    "per-table",
  ])("keeps columns with an empty name in %s keys and references", async (read) => {
    const config = {
      id: "erd-empty-name",
      name: "erd-empty-name",
      type: "sqlite",
      filePath: ":memory:",
    } as const;
    const driver = new SQLiteCoreDriver(config);
    if (read === "per-table") {
      driver.getErdRelations = async () => {
        throw new Error("batch failed");
      };
    }
    await driver.connect();
    const service = new ErdGraphService(
      createFakeConnectionManager({
        getConnection: () => config,
        getDriver: () => driver,
        getSchemaSnapshotAsync: async () => ({
          databases: [
            {
              name: "main",
              schemas: [await loadSchemaScope(driver, "main", "main")],
            },
          ],
        }),
        onDidDisconnect: createEventSource<string>().event,
        onDidRefreshSchemas: createEventSource<void>().event,
      }) as never,
    );
    try {
      await driver.query(`
          CREATE TABLE parent ("" INTEGER PRIMARY KEY);
          CREATE TABLE composite (pid REFERENCES parent, "" TEXT, UNIQUE (pid, ""));
          CREATE TABLE expression (pid REFERENCES parent(""), "" TEXT);
          CREATE UNIQUE INDEX expression_key ON expression (pid, lower(""));
          CREATE TABLE single ("" INTEGER UNIQUE REFERENCES parent(""));`);
      const { graph } = await service.getGraph({
        connectionId: config.id,
        database: "main",
      });
      expect(
        graph.edges
          .map((edge) => [
            edge.constraintName,
            edge.fromColumn,
            edge.toColumn,
            edge.cardinality,
          ])
          .sort(),
      ).toEqual([
        ["fk_composite_0", "pid", "", "many-to-one"],
        ["fk_expression_0", "pid", "", "many-to-one"],
        ["fk_single_0", "", "", "one-to-one"],
      ]);
    } finally {
      service.dispose();
      await driver.disconnect();
    }
  });

  it("leaves out a unique index with an unknown part instead of shortening it", () => {
    const part = (key_name: string, col: string | null) => ({
      tbl: "child",
      kind: "I" as const,
      key_name,
      col,
      ref_schema: "",
      ref_table: "",
      ref_col: "",
    });
    const relations = groupErdRelations([
      part("unknown_last", "pid"),
      part("unknown_last", null),
      part("unknown_first", null),
      part("unknown_first", "pid"),
      part("known", "pid"),
      part("known", "code"),
    ]);
    expect(relations.get("child")?.uniqueColumnSets).toEqual([["pid", "code"]]);
  });
});
