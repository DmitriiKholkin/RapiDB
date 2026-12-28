import { beforeEach, describe, expect, it, type Mock, vi } from "vitest";
import {
  REDIS_ALL_KEYS_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
} from "../../src/extension/dbDrivers/redisKeyspace";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";

vi.mock("vscode", () => {
  class EventEmitter<T> {
    private readonly listeners = new Set<(value: T) => void>();

    readonly event = (listener: (value: T) => void) => {
      this.listeners.add(listener);
      return {
        dispose: () => {
          this.listeners.delete(listener);
        },
      };
    };

    fire(value: T): void {
      for (const listener of this.listeners) {
        listener(value);
      }
    }

    dispose(): void {
      this.listeners.clear();
    }
  }

  return {
    EventEmitter,
    ThemeIcon: class ThemeIcon {
      constructor(
        readonly id: string,
        readonly color?: { id: string },
      ) {}
    },
    ThemeColor: class ThemeColor {
      constructor(readonly id: string) {}
    },
    TreeItem: class TreeItem {
      label: string;
      collapsibleState?: number;

      constructor(label: string, collapsibleState?: number) {
        this.label = label;
        this.collapsibleState = collapsibleState;
      }
    },
    TreeItemCollapsibleState: {
      None: 0,
      Collapsed: 1,
      Expanded: 2,
    },
    DataTransferItem: class DataTransferItem {
      constructor(readonly value: string) {}
    },
    MarkdownString: class MarkdownString {
      constructor(readonly value: string) {}
    },
    commands: {
      executeCommand: vi.fn(),
    },
    window: {
      showErrorMessage: vi.fn(async () => undefined),
    },
  };
});

describe("ConnectionProvider", () => {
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

  function loadedState(snapshot: { databases: unknown[] }) {
    return {
      snapshot,
      status: "loaded",
      isPartial: false,
    };
  }

  function loadingState(snapshot: { databases: unknown[] }, isPartial = false) {
    return {
      snapshot,
      status: "loading",
      isPartial,
    };
  }

  function errorState(message: string) {
    return {
      snapshot: { databases: [] },
      status: "error",
      isPartial: false,
      error: message,
    };
  }

  function loadedTableDetailState() {
    return {
      request: {
        connectionId: "conn-1",
        database: "app_db",
        schema: "app_db",
        table: "users",
        objectKind: "table",
      },
      status: "loaded",
      isPartial: false,
      snapshot: {
        columns: {
          status: "loaded",
          items: [
            {
              name: "id",
              type: "integer",
              nativeType: "integer",
              nullable: false,
              isPrimaryKey: true,
              primaryKeyOrdinal: 1,
              isForeignKey: false,
              identityGeneration: "always",
              filterable: true,
              filterOperators: [],
              category: "integer",
              valueSemantics: "plain",
            },
            {
              name: "uid",
              type: "uuid",
              nativeType: "uuid",
              nullable: true,
              defaultValue: "gen_random_uuid()",
              isPrimaryKey: false,
              isForeignKey: true,
              filterable: true,
              filterOperators: [],
              category: "uuid",
              valueSemantics: "plain",
            },
          ],
        },
        constraints: {
          status: "loaded",
          items: [
            {
              name: "pk_users",
              kind: "primary_key",
              columns: ["id"],
              source: "catalog",
            },
          ],
        },
        indexes: {
          status: "loaded",
          items: [
            {
              name: "users_uid_key",
              columns: ["uid"],
              unique: true,
              primary: false,
            },
          ],
        },
        triggers: {
          status: "loaded",
          items: [
            {
              name: "users_audit_trigger",
              timing: "after",
              events: ["insert", "update"],
              orientation: "row",
              enabled: true,
            },
          ],
        },
      },
    };
  }

  function loadingTableDetailState() {
    return {
      request: {
        connectionId: "conn-1",
        database: "app_db",
        schema: "app_db",
        table: "users",
        objectKind: "table",
      },
      status: "loading",
      isPartial: false,
      snapshot: {
        columns: {
          status: "loading",
          items: [],
        },
        constraints: {
          status: "loading",
          items: [],
        },
        indexes: {
          status: "loading",
          items: [],
        },
        triggers: {
          status: "loading",
          items: [],
        },
      },
    };
  }

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("creates unique stable IDs through getChildren across refresh and cloned snapshots", async () => {
    const snapshot = {
      databases: [
        {
          name: "db:main",
          schemas: ["a:b", "a"].map((name, index) => ({
            name,
            objects: [
              { name: index === 0 ? "c" : "b:c", type: "table", columns: [] },
              {
                name: "f:run",
                type: "function",
                columns: [],
                routineIdentity: "oid:1",
              },
              {
                name: "f:run",
                type: "function",
                columns: [],
                routineIdentity: "oid:2",
              },
            ],
          })),
        },
      ],
    };
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn:1", name: "Primary", type: "pg", folder: "Team:DB" },
      ]),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState(structuredClone(snapshot)),
      ),
      ensureTableDetailLoading: vi.fn(),
      getTableDetailState: vi.fn(() => {
        const state = loadedTableDetailState();
        state.snapshot.indexes.items[0].name = "idx:lookup";
        return state;
      }),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });
    const { ConnectionProvider, RapiDBNode } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    async function collect(
      parent?: InstanceType<typeof RapiDBNode>,
    ): Promise<InstanceType<typeof RapiDBNode>[]> {
      const children = await provider.getChildren(parent);
      const descendants = await Promise.all(
        children
          .filter((node) => node.collapsibleState !== 0)
          .map((node) => collect(node)),
      );
      return [...children, ...descendants.flat()];
    }
    const nodes = await collect();
    expect(new Set(nodes.map((node) => node.id)).size).toBe(nodes.length);
    expect(
      nodes.filter((node) => node.kind === "table").map((node) => node.id),
    ).toEqual([
      '["table","conn:1","db:main","a:b","c",null,null,null,null]',
      '["table","conn:1","db:main","a","b:c",null,null,null,null]',
    ]);
    expect(nodes.find((node) => node.kind === "folder")?.id).toBe(
      '["folder","",null,null,"Team:DB",null,null,null,null]',
    );
    expect(
      nodes.find((node) => node.kind === "table_section_indexes")?.id,
    ).toBe(
      '["table_section_indexes","conn:1","db:main","a:b","c","c","indexes",null,"table"]',
    );
    expect(nodes.find((node) => node.kind === "table_detail_index")?.id).toBe(
      '["table_detail_index","conn:1","db:main","a:b","idx:lookup","c","indexes","idx:lookup","table"]',
    );
    const table = nodes.find((node) => node.kind === "table");
    expect(table?.contextValue).toBe("table");
    expect(table?.tooltip).toBe("Table: c\nSchema: a:b\nDatabase: db:main");
    expect(table?.command?.arguments).toEqual([table]);
    provider.refresh();
    expect((await collect()).map((node) => node.id)).toEqual(
      nodes.map((node) => node.id),
    );
  });

  const statusCases = ["loading", "error"] as const;

  it.each(statusCases)("scopes %s status IDs to parents", async (status) => {
    const snapshot = {
      databases: ["app_db", "audit:db"].map((name) => ({
        name,
        schemas: ["public", "audit:scope"].map((schema) => ({
          name: schema,
          objects: [
            { name: "users", type: "table", columns: [] },
            { name: "orders", type: "table", columns: [] },
            { name: "reports:view", type: "view", columns: [] },
          ],
        })),
      })),
    };
    let pending = false;
    let cached = false;
    let error = "Metadata unavailable";
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn:1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        pending
          ? {
              snapshot: structuredClone(cached ? snapshot : { databases: [] }),
              status,
              isPartial: false,
              error,
            }
          : loadedState(structuredClone(snapshot)),
      ),
      ensureTableDetailLoading: vi.fn(),
      getTableDetailState: vi.fn(() => {
        const state = loadedTableDetailState();
        return structuredClone(pending ? { ...state, status, error } : state);
      }),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });
    const { ConnectionProvider, RapiDBNode } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    async function getParents(
      parent?: InstanceType<typeof RapiDBNode>,
    ): Promise<InstanceType<typeof RapiDBNode>[]> {
      const children = await provider.getChildren(parent);
      const expandable = children.filter((node) => node.collapsibleState !== 0);
      const descendants = await Promise.all(expandable.map(getParents));
      return [...expandable, ...descendants.flat()];
    }
    const parents = await getParents();
    expect(new Set(parents.map((node) => node.kind))).toEqual(
      new Set([
        "connectionNode_connected",
        "database",
        "schema",
        "category_tables",
        "category_views",
        "table",
        "view",
        "table_section_columns",
        "table_section_constraints",
        "table_section_indexes",
        "table_section_triggers",
      ]),
    );
    pending = true;
    async function getStatuses(nodes: typeof parents) {
      const branches = await Promise.all(
        nodes.map((node) => provider.getChildren(node)),
      );
      const statuses = branches.map((children) =>
        children.filter((node) => node.kind === `status_${status}`),
      );
      for (const [index, children] of statuses.entries()) {
        expect(children).toHaveLength(1);
        expect(children[0]).toMatchObject({
          kind: `status_${status}`,
          connectionId: "conn:1",
          contextValue: status === "loading" ? "_status" : "_error",
          detailKey: nodes[index].id,
        });
        expect(children[0].command).toBeUndefined();
        expect(children[0].tooltip).toBe(
          status === "loading" ? children[0].label : `Error: ${error}`,
        );
      }
      return statuses.flat();
    }
    const statuses = await getStatuses(parents);
    expect(new Set(statuses.map((node) => node.id)).size).toBe(parents.length);
    const usersAndOrders = statuses.filter(
      (_, index) =>
        parents[index].kind === "table" &&
        parents[index].database === "app_db" &&
        parents[index].schema === "public",
    );
    expect(usersAndOrders).toHaveLength(2);
    expect(new Set(usersAndOrders.map((node) => node.id)).size).toBe(2);
    if (status === "error") {
      cached = true;
      expect((await getStatuses(parents)).map((node) => node.id)).toEqual(
        statuses.map((node) => node.id),
      );
      cached = false;
    }
    pending = false;
    provider.refresh();
    const refreshedParents = await getParents();
    expect(refreshedParents.map((node) => node.id)).toEqual(
      parents.map((node) => node.id),
    );
    pending = true;
    error = "Different error text must not change identity";
    expect(
      (await getStatuses(refreshedParents)).map((node) => node.id),
    ).toEqual(statuses.map((node) => node.id));
  });

  it.each(["error"] as const)("scopes %s section-level IDs", async (status) => {
    let pending = false;
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn:1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "public",
                  objects: [
                    { name: "users", type: "table", columns: [] },
                    { name: "orders", type: "table", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      ensureTableDetailLoading: vi.fn(),
      getTableDetailState: vi.fn(() => {
        const state = loadedTableDetailState();
        return structuredClone(
          pending
            ? {
                ...state,
                snapshot: {
                  ...state.snapshot,
                  columns: { status, items: [], error: "Metadata unavailable" },
                  indexes: { status, items: [], error: "Metadata unavailable" },
                },
              }
            : state,
        );
      }),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    async function getSections() {
      const [root] = await provider.getChildren();
      const [database] = await provider.getChildren(root);
      const [schema] = await provider.getChildren(database);
      const categories = await provider.getChildren(schema);
      const tables = await provider.getChildren(
        categories.find((node) => node.kind === "category_tables"),
      );
      const sections = (
        await Promise.all(tables.map((node) => provider.getChildren(node)))
      ).flat();
      return sections.filter(
        (node) => node.section === "columns" || node.section === "indexes",
      );
    }
    const sections = await getSections();
    pending = true;
    const children = (
      await Promise.all(sections.map((node) => provider.getChildren(node)))
    ).flat();
    expect(children).toHaveLength(4);
    expect(new Set(children.map((node) => node.id)).size).toBe(4);
    expect(children.map((node) => node.detailKey)).toEqual(
      sections.map((node) => node.id),
    );
    expect(children.every((node) => node.kind === `status_${status}`)).toBe(
      true,
    );
    provider.refresh();
    const refreshedSections = await getSections();
    const refreshedChildren = (
      await Promise.all(
        refreshedSections.map((node) => provider.getChildren(node)),
      )
    ).flat();
    expect(refreshedChildren.map((node) => node.id)).toEqual(
      children.map((node) => node.id),
    );
  });

  it.each([
    "pg",
  ])("shows permission errors alongside cached %s children and clears them after retry/empty recovery", async (type) => {
    const snapshot = {
      databases: [
        {
          name: "app_db",
          schemas: [
            {
              name: type === "mysql" ? "app_db" : "public",
              objects: [{ name: "users", type: "table", columns: [] }],
            },
          ],
        },
      ],
    };
    let status = "error";
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [{ id: "conn-1", name: "Primary", type }]),
      getConnection: vi.fn(() => ({ id: "conn-1", name: "Primary", type })),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => ({
        snapshot,
        status,
        isPartial: status !== "loaded",
        ...(status === "error"
          ? { error: "permission denied: schema discovery" }
          : {}),
      })),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    const [root] = await provider.getChildren();
    let parent = root;
    let children = await provider.getChildren(parent);
    const child = (kind: string) => {
      const found = children.find((node) => node.kind === kind);
      if (!found) throw new Error(`No ${kind} node among the children.`);
      return found;
    };
    expect(children.some((node) => node.kind === "status_error")).toBe(true);
    if (type === "pg" || type === "mysql") {
      parent = child("database");
      children = await provider.getChildren(parent);
      expect(children.some((node) => node.kind === "status_error")).toBe(true);
      if (type === "pg") {
        parent = child("schema");
        children = await provider.getChildren(parent);
        expect(children.some((node) => node.kind === "status_error")).toBe(
          true,
        );
      }
    }
    const tables = child("category_tables");
    const failedChildren = await provider.getChildren(tables);
    expect(failedChildren.map((node) => node.kind)).toEqual([
      "table",
      "status_error",
    ]);
    expect(failedChildren[1].tooltip).toContain("permission denied");

    status = "loading";
    expect(
      (await provider.getChildren(tables)).map((node) => node.kind),
    ).toEqual(["table"]);
    status = "loaded";
    expect(
      (await provider.getChildren(parent)).some(
        (node) => node.kind === "status_error",
      ),
    ).toBe(false);
    expect(
      (await provider.getChildren(tables)).map((node) => node.kind),
    ).toEqual(["table"]);
    snapshot.databases[0].schemas[0].objects = [];
    expect(await provider.getChildren(tables)).toEqual([]);
  });

  it("disposes tree listeners, pending refreshes, and manager subscriptions", async () => {
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const connect = createEventSource<string>();
    const disconnect = createEventSource<string>();
    const connections = createEventSource<void>();
    const schemaState = createEventSource<string>();
    const refreshSchemas = createEventSource<void>();
    const provider = new ConnectionProvider(
      createFakeConnectionManager({
        onDidConnect: connect.event,
        onDidDisconnect: disconnect.event,
        onDidChangeConnections: connections.event,
        onDidChangeSchemaState: schemaState.event,
        onDidRefreshSchemas: refreshSchemas.event,
      }),
    );
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);

    vi.useFakeTimers();
    try {
      connections.fire(undefined);
      vi.runAllTimers();
      expect(treeChangeSpy).toHaveBeenCalledExactlyOnceWith(undefined);

      connections.fire(undefined);
      expect(vi.getTimerCount()).toBe(1);
      provider.disposable.dispose();
      provider.disposable.dispose();
      expect(vi.getTimerCount()).toBe(0);

      connect.fire("conn-1");
      disconnect.fire("conn-1");
      connections.fire(undefined);
      schemaState.fire("conn-1");
      refreshSchemas.fire(undefined);
      expect(vi.getTimerCount()).toBe(0);

      provider.refresh();
      expect(treeChangeSpy).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("refreshes only the affected connection subtree when schema state changes", async () => {
    vi.useFakeTimers();

    const schemaState = createEventSource<string>();
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
        { id: "conn-2", name: "Audit", type: "mysql" },
      ]),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: schemaState.event,
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const auditNode = roots.find((node) => node.connectionId === "conn-2");
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);

    schemaState.fire("conn-2");
    await vi.advanceTimersByTimeAsync(60);

    expect(treeChangeSpy).toHaveBeenCalledTimes(1);
    expect(auditNode).toBeDefined();
    expect(treeChangeSpy).toHaveBeenCalledWith(auditNode);

    vi.useRealTimers();
  });

  it("targets the displayed schema through names preview, completion and errors", async () => {
    vi.useFakeTimers();
    try {
      const { connectionManager, schemaState } = createConnectionStateManager({
        isConnected: () => true,
      });
      const snapshot = (names: string[]) => ({
        databases: [
          {
            name: "db",
            schemas: [
              {
                name: "app",
                objects: names.map((name) => ({
                  name,
                  type: "table",
                  columns: [],
                })),
                objectsTruncated: true,
              },
            ],
          },
        ],
      });
      const catalog = loadedState(snapshot([]));
      let state = loadingState({ databases: [] });
      Object.assign(connectionManager, {
        getSchemaSnapshotState: (_id: string, scope: { kind: string }) =>
          scope.kind === "schema" ? state : catalog,
      });
      const { ConnectionProvider } = await import(
        "../../src/extension/providers/connectionProvider"
      );
      const provider = new ConnectionProvider(connectionManager);
      const [root] = await provider.getChildren();
      const [db] = await provider.getChildren(root);
      const [schema] = await provider.getChildren(db);
      expect((await provider.getChildren(schema))[0].kind).toBe(
        "status_loading",
      );
      const changes = vi.fn();
      provider.onDidChangeTreeData(changes);
      state = loadingState(snapshot(["users"]), true);
      schemaState.fire("conn-1");
      vi.advanceTimersByTime(50);
      expect(changes.mock.calls[0][0]).toBe(schema);
      const [tables] = await provider.getChildren(schema);
      expect(tables.description).toBe("(1)");
      expect((await provider.getChildren(tables)).map((n) => n.kind)).toEqual([
        "status_info",
        "table",
      ]);
      state = loadedState(snapshot(["users"]));
      schemaState.fire("conn-1");
      vi.advanceTimersByTime(50);
      expect(changes).toHaveBeenCalledTimes(1);
      state = loadedState(snapshot(["orders", "users"]));
      schemaState.fire("conn-1");
      vi.advanceTimersByTime(50);
      expect(changes.mock.calls[1][0]).toBe(schema);
      expect((await provider.getChildren(schema))[0].description).toBe("(2)");
      state = errorState("permission denied");
      schemaState.fire("conn-1");
      vi.advanceTimersByTime(50);
      expect(changes.mock.calls[2][0]).toBe(schema);
      expect((await provider.getChildren(schema))[0].kind).toBe("status_error");
      expect(changes).toHaveBeenCalledTimes(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    { schemas: ["app", "audit"], type: "pg" },
    { schemas: ["db"], type: "mysql" },
  ])("rebuilds an expanded $type database only when its displayed names change", async ({
    schemas,
    type,
  }) => {
    vi.useFakeTimers();
    try {
      const { connectionManager, schemaState } = createConnectionStateManager({
        isConnected: () => true,
      });
      const snapshot = (names: string[], tables: string[]) => ({
        databases: [
          {
            name: "db",
            schemas: names.map((name) => ({
              name,
              objects: tables.map((table) => ({
                name: table,
                type: "table",
                columns: [],
              })),
            })),
          },
        ],
      });
      const states = {
        connectionRoot: loadedState(snapshot([], [])),
        database: { ...loadedState(snapshot(schemas, [])), isPartial: true },
        schema: loadingState(snapshot(schemas, ["users"]), true),
      };
      Object.assign(connectionManager, {
        getConnections: () => [{ id: "conn-1", name: "Primary", type }],
        getConnection: () => ({ id: "conn-1", name: "Primary", type }),
        getSchemaSnapshotState: (
          _id: string,
          scope: { kind: keyof typeof states },
        ) => states[scope.kind],
      });
      const { ConnectionProvider } = await import(
        "../../src/extension/providers/connectionProvider"
      );
      const provider = new ConnectionProvider(connectionManager);
      const [root] = await provider.getChildren();
      const [db] = await provider.getChildren(root);
      await provider.getChildren(db);
      const changes = vi.fn();
      provider.onDidChangeTreeData(changes);
      const settle = () => {
        schemaState.fire("conn-1");
        vi.advanceTimersByTime(50);
        return changes.mock.calls.splice(0).map(([node]) => node);
      };

      // A query tab asks for columns: the same names load again.
      states.connectionRoot = loadingState(snapshot([], []), true);
      states.database = loadingState(snapshot(schemas, []), true);
      expect(settle()).toEqual([]);
      states.connectionRoot = loadedState(snapshot([], []));
      states.database = loadedState(snapshot(schemas, ["users"]));
      states.schema = loadedState(snapshot(schemas, ["users"]));
      expect(settle()).toEqual([]);

      states.database = loadedState(snapshot([...schemas, "added"], []));
      expect(settle()).toEqual([db]);
      await provider.getChildren(db);
      // A failed reload keeps the old names but adds or removes an error row.
      const kept = snapshot([...schemas, "added"], []);
      states.database = { ...errorState("permission denied"), snapshot: kept };
      expect(settle()).toEqual([db]);
      await provider.getChildren(db);
      states.database = loadingState(kept, true);
      expect(settle()).toEqual([db]);
      // Rows built from an idle state: no load was running for them.
      states.database = { ...loadedState(kept), status: "idle" };
      await provider.getChildren(db);
      states.database = loadingState(kept, true);
      expect(settle()).toEqual([db]);
      states.connectionRoot = loadedState({
        databases: [{ name: "other", schemas: [] }],
      });
      expect(settle()).toEqual([root]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps tracking expanded branches after the connection is collapsed and re-expanded from cache", async () => {
    vi.useFakeTimers();
    try {
      const { connectionManager, schemaState } = createConnectionStateManager({
        isConnected: () => true,
      });
      const catalog = loadedState({
        databases: [{ name: "db", schemas: [{ name: "app", objects: [] }] }],
      });
      let state = loadingState({ databases: [] });
      Object.assign(connectionManager, {
        getSchemaSnapshotState: (_id: string, scope: { kind: string }) =>
          scope.kind === "schema" ? state : catalog,
      });
      const { ConnectionProvider } = await import(
        "../../src/extension/providers/connectionProvider"
      );
      const provider = new ConnectionProvider(connectionManager);
      const [root] = await provider.getChildren();
      const [db] = await provider.getChildren(root);
      const [schema] = await provider.getChildren(db);
      await provider.getChildren(schema);
      // VS Code collapses the root and re-expands it without asking for children.
      provider.markConnectionRootExpanded("conn-1", false);
      provider.markExplorerNodeExpanded(root);
      const changes = vi.fn();
      provider.onDidChangeTreeData(changes);
      state = loadedState({
        databases: [
          {
            name: "db",
            schemas: [
              {
                name: "app",
                objects: [{ name: "users", type: "table", columns: [] }],
              },
            ],
          },
        ],
      });
      schemaState.fire("conn-1");
      vi.advanceTimersByTime(50);
      expect(changes.mock.calls.map(([node]) => node)).toEqual([schema]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("reuses a frozen category only while its menu and detail capabilities match", async () => {
    const { connectionManager } = createConnectionStateManager({
      isConnected: () => true,
    });
    const schema = Object.freeze({
      name: "app",
      objects: Object.freeze([{ name: "users", type: "table", columns: [] }]),
    });
    const state = loadedState({
      databases: [{ name: "db", schemas: [schema] }],
    });
    let manifest = connectionManager.getDriverEntityManifest("conn-1");
    Object.assign(connectionManager, {
      getSchemaSnapshotState: () => state,
      getDriverEntityManifest: () => manifest,
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager);
    const [root] = await provider.getChildren();
    const [db] = await provider.getChildren(root);
    const [app] = await provider.getChildren(db);
    const [tables] = await provider.getChildren(app);
    const [table] = await provider.getChildren(tables);
    expect((await provider.getChildren(tables))[0]).toBe(table);
    manifest = { ...manifest, dbObjectKinds: [] };
    const [updated] = await provider.getChildren(tables);
    expect(updated.contextValue).not.toBe(table.contextValue);
    expect(updated.command?.arguments?.[0]).toBe(updated);
  });

  it("groups folder connections ahead of ungrouped roots and preserves folder metadata", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-b", name: "Zeta", type: "pg", folder: "Team" },
        { id: "conn-c", name: "Solo", type: "sqlite" },
        { id: "conn-a", name: "Alpha", type: "mysql", folder: "Team" },
      ]),
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    expect(roots.map((node) => node.label)).toEqual(["Team", "Solo"]);
    expect(roots[0]).toMatchObject({
      id: '["folder","",null,null,"Team",null,null,null,null]',
      contextValue: "folder",
      description: "2 connections",
      tooltip: "Folder: Team (2 connections)",
    });

    const folderChildren = await provider.getChildren(roots[0]);
    expect(folderChildren.map((node) => node.label)).toEqual(["Alpha", "Zeta"]);
    expect(folderChildren.map((node) => node.description)).toEqual([
      "mysql",
      "pg",
    ]);
  });

  it("moves dropped connections into folders or back to the root and removes empty folders", async () => {
    const connections = [
      { id: "conn-a", name: "Alpha", type: "mysql", folder: "Team" },
      { id: "conn-b", name: "Solo", type: "sqlite" },
      { id: "conn-c", name: "Zeta", type: "pg", folder: "Other" },
    ];
    const moveConnectionsToFolder = vi.fn(
      async (connectionIds: readonly string[], folderName?: string) => {
        let movedCount = 0;
        for (const connection of connections) {
          if (!connectionIds.includes(connection.id)) {
            continue;
          }

          const nextFolder = folderName?.trim() || undefined;
          const currentFolder = connection.folder?.trim() || undefined;
          if (currentFolder === nextFolder) {
            continue;
          }

          connection.folder = nextFolder;
          movedCount += 1;
        }

        return movedCount;
      },
    );
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => connections),
      moveConnectionsToFolder,
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const otherFolder = roots.find((node) => node.label === "Other");

    if (!otherFolder) {
      throw new Error("Expected folder node to exist.");
    }

    const dropToken = {
      isCancellationRequested: false,
      onCancellationRequested: vi.fn((_listener: () => void) => ({
        dispose: vi.fn(),
      })),
    } as never;

    await provider.handleDrop(
      otherFolder,
      {
        get: vi.fn(() => ({
          asString: vi.fn().mockResolvedValue(JSON.stringify(["conn-b"])),
        })),
      } as never,
      dropToken,
    );

    expect(moveConnectionsToFolder).toHaveBeenNthCalledWith(
      1,
      ["conn-b"],
      "Other",
    );
    expect((await provider.getChildren()).map((node) => node.label)).toEqual([
      "Other",
      "Team",
    ]);

    await provider.handleDrop(
      undefined,
      {
        get: vi.fn(() => ({
          asString: vi.fn().mockResolvedValue(JSON.stringify(["conn-a"])),
        })),
      } as never,
      dropToken,
    );

    expect(moveConnectionsToFolder).toHaveBeenNthCalledWith(
      2,
      ["conn-a"],
      undefined,
    );
    expect((await provider.getChildren()).map((node) => node.label)).toEqual([
      "Other",
      "Alpha",
    ]);
  });

  it("keeps connection nodes collapsed and avoids rebuilding the tree for a rejected drag", async () => {
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-d", name: "DragMe", type: "pg", folder: "Team" },
      ]),
      moveConnectionsToFolder: vi.fn(async () => 1),
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const folder = roots[0];
    const folderChildren = await provider.getChildren(folder);
    const dragNode = folderChildren[0];

    const vscode = await import("vscode");
    const changes = vi.fn();
    provider.onDidChangeTreeData(changes);
    vi.useFakeTimers();
    try {
      await provider.handleDrag(
        [dragNode],
        { set: vi.fn() } as never,
        {
          isCancellationRequested: false,
          onCancellationRequested: vi.fn((_listener: () => void) => ({
            dispose: vi.fn(),
          })),
        } as never,
      );

      const updatedChildren = await provider.getChildren(folder);
      expect(updatedChildren[0].collapsibleState).toBe(
        vscode.TreeItemCollapsibleState.Collapsed,
      );

      await provider.handleDrop(
        dragNode,
        {
          get: vi.fn(() => ({
            asString: vi.fn().mockResolvedValue(JSON.stringify(["conn-d"])),
          })),
        } as never,
        {
          isCancellationRequested: false,
          onCancellationRequested: vi.fn((_listener: () => void) => ({
            dispose: vi.fn(),
          })),
        } as never,
      );

      const resetChildren = await provider.getChildren(folder);
      expect(resetChildren[0].collapsibleState).not.toBe(
        vscode.TreeItemCollapsibleState.None,
      );
      vi.runAllTimers();
      expect(changes).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("uses canonical context values for connected and disconnected connection nodes", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-can", name: "Connected PG", type: "pg" },
        { id: "conn-no", name: "Disconnected Redis", type: "redis" },
        {
          id: "conn-limited",
          name: "Disconnected SQLite",
          type: "sqlite",
          filePath: "/tmp/app.db",
          readOnly: true,
        },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-can"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn((id: string) =>
        [
          { id: "conn-can", name: "Connected PG", type: "pg" },
          { id: "conn-no", name: "Disconnected Redis", type: "redis" },
          {
            id: "conn-limited",
            name: "Disconnected SQLite",
            type: "sqlite",
            filePath: "/tmp/app.db",
            readOnly: true,
          },
        ].find((connection) => connection.id === id),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();

    const connectedPg = roots.find((node) => node.connectionId === "conn-can");
    const disconnectedRedis = roots.find(
      (node) => node.connectionId === "conn-no",
    );
    const disconnectedSqlite = roots.find(
      (node) => node.connectionId === "conn-limited",
    );

    expect(connectedPg?.contextValue).toBe("connectionNode_connected");
    expect(disconnectedRedis?.contextValue).toBe("connectionNode_disconnected");
    expect(disconnectedSqlite?.contextValue).toBe(
      "connectionNode_disconnected",
    );
    expect(disconnectedRedis?.collapsibleState).toBe(1);
    expect(disconnectedSqlite?.collapsibleState).toBe(1);
    expect(
      (disconnectedSqlite?.tooltip as { value?: string } | undefined)?.value,
    ).toContain("File: `/tmp/app.db`");
    expect(
      (disconnectedSqlite?.tooltip as { value?: string } | undefined)?.value,
    ).toContain("Access: `read-only`");
    expect(
      (disconnectedSqlite?.tooltip as { value?: string } | undefined)?.value,
    ).not.toContain("WAL");
    expect(disconnectedRedis?.command).toEqual({
      command: "rapidb.connect",
      title: "Connect",
      arguments: [disconnectedRedis],
    });
  });

  it("keeps a connection root expanded when its root state is tracked", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        {
          id: "conn-1",
          name: "Primary",
          type: "pg",
        },
      ]),
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Primary",
        type: "pg",
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    provider.markConnectionRootExpanded("conn-1", true);
    const [connectionNode] = await provider.getChildren();

    expect(connectionNode?.collapsibleState).toBe(2);
  });

  it("collapses an expanded connection root after disconnect events", async () => {
    vi.useFakeTimers();

    const disconnectState = createEventSource<string>();
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        {
          id: "conn-1",
          name: "Primary",
          type: "pg",
        },
      ]),
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Primary",
        type: "pg",
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: disconnectState.event,
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    provider.markConnectionRootExpanded("conn-1", true);

    disconnectState.fire("conn-1");
    await vi.advanceTimersByTimeAsync(60);

    const [connectionNode] = await provider.getChildren();

    expect(connectionNode?.collapsibleState).toBe(1);

    vi.useRealTimers();
  });

  it("starts connecting and defers child loading until after connect succeeds", async () => {
    let connected = false;
    const beginConnect = vi.fn(() => ({
      isNew: true,
      promise: Promise.resolve().then(() => {
        connected = true;
      }),
    }));
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        {
          id: "conn-1",
          name: "Primary",
          type: "pg",
        },
      ]),
      beginConnect,
      isConnected: vi.fn(() => connected),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Primary",
        type: "pg",
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const [connectionNode] = await provider.getChildren();
    const children = await provider.getChildren(connectionNode);

    expect(beginConnect).toHaveBeenCalledWith("conn-1");
    expect(children).toHaveLength(0);
  });

  it("keeps disconnected connection children empty when auto-connect fails", async () => {
    vi.useFakeTimers();
    vi.spyOn(console, "error").mockImplementation(() => undefined);

    const beginConnect = vi.fn(() => ({
      isNew: true,
      promise: Promise.reject(new Error("Failed to connect")),
    }));
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        {
          id: "conn-1",
          name: "Primary",
          type: "oracle",
        },
      ]),
      beginConnect,
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Primary",
        type: "oracle",
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const [connectionNode] = await provider.getChildren();

    const initialChildren = await provider.getChildren(connectionNode);
    await vi.runAllTicks();
    await vi.advanceTimersByTimeAsync(60);
    const childrenAfterFailure = await provider.getChildren(connectionNode);

    expect(beginConnect).toHaveBeenCalled();
    expect(initialChildren).toHaveLength(0);
    expect(childrenAfterFailure).toHaveLength(0);

    vi.useRealTimers();
  });

  function createConnectionStateManager(options: {
    isConnected: () => boolean;
    isConnecting?: () => boolean;
    beginConnect?: () => { isNew: boolean; promise: Promise<void> };
  }) {
    const schemaState = createEventSource<string>();
    const disconnectState = createEventSource<string>();
    const beginConnect = vi.fn(
      options.beginConnect ??
        (() => ({ isNew: true, promise: new Promise<void>(() => {}) })),
    );
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
      ]),
      beginConnect,
      isConnected: vi.fn(options.isConnected),
      isConnecting: vi.fn(options.isConnecting ?? (() => false)),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Primary",
        type: "pg",
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: disconnectState.event,
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: schemaState.event,
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });
    return { connectionManager, schemaState, disconnectState, beginConnect };
  }

  it("coalesces disconnect and schema changes on the displayed connection", async () => {
    vi.useFakeTimers();
    let connected = true;
    const { connectionManager, disconnectState, schemaState } =
      createConnectionStateManager({ isConnected: () => connected });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const [node] = await provider.getChildren();
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);

    schemaState.fire("conn-1");
    await vi.advanceTimersByTimeAsync(60);
    expect(treeChangeSpy.mock.calls).toEqual([[node]]);

    // A new state is a new id: VS Code would keep the old expansion state of
    // an element whose id changed, so the root is rebuilt instead.
    connected = false;
    disconnectState.fire("conn-1");
    schemaState.fire("conn-1");
    await vi.advanceTimersByTimeAsync(60);
    expect(treeChangeSpy.mock.calls).toEqual([[node], [undefined]]);

    vi.useRealTimers();
  });

  it("reports a failed automatic connect once and rebuilds the node collapsed under a new id", async () => {
    vi.useFakeTimers();
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const vscode = await import("vscode");
    const failure = new Error("password authentication failed");
    const { connectionManager, beginConnect } = createConnectionStateManager({
      isConnected: () => false,
      beginConnect: () => ({ isNew: true, promise: Promise.reject(failure) }),
    });
    const { ConnectionProvider, claimConnectFailureReport } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const [node] = await provider.getChildren();
    const originalId = node.id;
    await provider.getChildren(node);
    await vi.advanceTimersByTimeAsync(60);

    expect(beginConnect).toHaveBeenCalledTimes(1);
    expect(vscode.window.showErrorMessage).toHaveBeenCalledTimes(1);
    expect(vscode.window.showErrorMessage).toHaveBeenCalledWith(
      '[RapiDB] The last attempt to connect to "Primary" failed: password authentication failed',
      "Edit Connection",
    );
    expect(claimConnectFailureReport(failure)).toBe(false);
    const [rebuilt] = await provider.getChildren();
    expect(rebuilt?.kind).toBe("connectionNode_disconnected");
    expect(rebuilt?.id).not.toBe(originalId);
    expect(rebuilt?.collapsibleState).toBe(1);

    vi.useRealTimers();
  });

  it("offers explicit Connect from an automatic reconnect block", async () => {
    const vscode = await import("vscode");
    const { connectionManager } = createConnectionStateManager({
      isConnected: () => false,
      beginConnect: () => ({
        isNew: true,
        promise: Promise.reject(
          new Error("SQLite session was lost. Use Connect."),
        ),
      }),
    });
    Object.assign(connectionManager, {
      getAutomaticReconnectBlockReason: () => "SQLite session was lost.",
    });
    vi.mocked(vscode.window.showErrorMessage).mockResolvedValueOnce(
      "Connect" as never,
    );
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    const [node] = await provider.getChildren();
    await provider.getChildren(node);
    await vi.waitFor(() =>
      expect(vscode.commands.executeCommand).toHaveBeenCalledWith(
        "rapidb.connect",
        node,
      ),
    );
  });

  it("uses canonical database context values across connection types", async () => {
    const connections = [
      { id: "conn-pg", name: "PG", type: "pg" },
      { id: "conn-oracle", name: "Oracle", type: "oracle" },
      { id: "conn-mysql", name: "MySQL", type: "mysql" },
      { id: "conn-redis", name: "Redis", type: "redis" },
    ];
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => connections),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [{ name: "app_db", schemas: [] }],
        }),
      ),
      getConnection: vi.fn((id: string) =>
        connections.find((connection) => connection.id === id),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();

    const byConnectionId = new Map<string, string | undefined>();
    for (const root of roots) {
      const databaseNodes = await provider.getChildren(root);
      byConnectionId.set(root.connectionId, databaseNodes[0]?.contextValue);
    }

    expect(byConnectionId.get("conn-pg")).toBe("database");
    expect(byConnectionId.get("conn-oracle")).toBe("database");
    expect(byConnectionId.get("conn-mysql")).toBe("database");
    expect(byConnectionId.get("conn-redis")).toBe("database");
  });

  it("renders Redis virtual keyspaces separately from real prefixes", async () => {
    const connection = { id: "conn-redis", name: "Redis", type: "redis" };
    let detailsLoading = true;
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [connection]),
      getConnection: vi.fn(() => connection),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading: vi.fn(),
      getTableDetailState: vi.fn(() => ({
        status: detailsLoading ? "loading" : "loaded",
        snapshot: {
          columns: { status: "loaded", items: [{ name: "key", type: "text" }] },
          constraints: { status: "loaded", items: [] },
          indexes: { status: "loaded", items: [] },
          triggers: { status: "loaded", items: [] },
        },
      })),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "db0",
              schemas: [
                {
                  name: "db0",
                  objects: [
                    { name: REDIS_ALL_KEYS_TABLE, type: "table", columns: [] },
                    {
                      name: REDIS_UNPREFIXED_KEYS_TABLE,
                      type: "table",
                      columns: [],
                    },
                    { name: "default:", type: "table", columns: [] },
                    { name: "users", type: "table", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tables = categories.find((node) => node.label === "Keyspaces");
    if (!tables) throw new Error("Expected Redis Keyspaces category");

    const nodes = await provider.getChildren(tables);
    expect(nodes.map((node) => node.label)).toEqual([
      "All keys",
      "Unprefixed keys",
      "default:*",
      "users:*",
    ]);
    expect(nodes.map((node) => node.objectName)).toEqual([
      REDIS_ALL_KEYS_TABLE,
      REDIS_UNPREFIXED_KEYS_TABLE,
      "default:",
      "users",
    ]);
    for (const node of nodes) {
      const loading = await provider.getChildren(node);
      expect(loading[0]?.label).toBe(`Loading ${node.label}…`);
    }
    detailsLoading = false;
    for (const node of nodes) {
      const sections = await provider.getChildren(node);
      const columns = sections.find((section) => section.label === "Columns");
      expect(columns?.tooltip).toBe(`Columns for ${node.label}`);
      if (!columns) throw new Error("Expected Redis columns section");
      detailsLoading = true;
      expect((await provider.getChildren(columns))[0]?.label).toBe(
        `Loading ${node.label}…`,
      );
      detailsLoading = false;
    }
    expect(connectionManager.ensureTableDetailLoading).toHaveBeenCalledWith(
      expect.objectContaining({ table: REDIS_ALL_KEYS_TABLE }),
    );
  });

  it("renders multi-schema databases from the shared schema snapshot", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "public",
                  objects: [
                    { name: "users", type: "table", columns: [] },
                    { name: "active_users", type: "view", columns: [] },
                  ],
                },
                {
                  name: "audit",
                  objects: [
                    { name: "sync_events", type: "procedure", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    expect(roots).toHaveLength(1);
    expect(roots[0]?.label).toBe("Primary");

    const databases = await provider.getChildren(roots[0]);
    expect(databases).toHaveLength(1);
    expect(databases[0]?.label).toBe("app_db");

    const schemas = await provider.getChildren(databases[0]);
    expect(schemas.map((node) => node.label)).toEqual(["public", "audit"]);

    const categories = await provider.getChildren(schemas[0]);
    expect(
      categories.map((node) => ({
        label: node.label,
        description: node.description,
      })),
    ).toEqual([
      { label: "Tables", description: "(1)" },
      { label: "Views", description: "(1)" },
      { label: "Materialized Views", description: "(0)" },
      { label: "Functions", description: "(0)" },
      { label: "Procedures", description: "(0)" },
      { label: "Sequences", description: "(0)" },
      { label: "Types", description: "(0)" },
    ]);

    const tableNodes = await provider.getChildren(categories[0]);
    expect(tableNodes.map((node) => node.label)).toEqual(["users"]);
    expect(connectionManager.getDriver).not.toHaveBeenCalled();
  });

  it("flattens MongoDB schema level and shows Collections category", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-mongo", name: "Mongo", type: "mongodb" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-mongo"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [
                    { name: "users", type: "table", columns: [] },
                    { name: "orders", type: "table", columns: [] },
                    { name: "active_users", type: "view", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);

    expect(databases.map((node) => node.label)).toEqual(["app_db"]);

    const databaseChildren = await provider.getChildren(databases[0]);
    expect(databaseChildren.map((node) => node.label)).toContain("Collections");
    expect(databaseChildren.map((node) => node.label)).toContain("Views");
    expect(databaseChildren.map((node) => node.label)).not.toContain("app_db");

    const collectionsCategory = databaseChildren.find(
      (node) => node.label === "Collections",
    );
    if (!collectionsCategory) {
      throw new Error("Expected Collections category for MongoDB");
    }

    const collections = await provider.getChildren(collectionsCategory);
    expect(collections.map((node) => node.label)).toEqual(["users", "orders"]);
    expect(collectionsCategory.tooltip).not.toContain("Schema:");
    expect(collectionsCategory.tooltip).toContain("Collections in app_db");
    expect(collections[0]?.tooltip).toContain("Database: app_db");
    expect(collections[0]?.tooltip).not.toContain("Schema:");

    const viewsCategory = databaseChildren.find(
      (node) => node.label === "Views",
    );
    if (!viewsCategory) {
      throw new Error("Expected Views category for MongoDB");
    }

    const views = await provider.getChildren(viewsCategory);
    expect(views.map((node) => node.label)).toEqual(["active_users"]);
    expect(viewsCategory.tooltip).toContain("Views in app_db");
    expect(views[0]?.tooltip).toContain("View: active_users");
  });

  it("flattens Redis schema level and hides Elasticsearch virtual database and schema levels", async () => {
    const redisManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-redis", name: "redis-conn", type: "redis" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-redis"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getDriverEntityManifest: vi.fn(() => ({
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "not_applicable",
          triggers: "not_applicable",
        },
      })),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "db0",
              schemas: [
                {
                  name: "db0",
                  objects: [{ name: "activity", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const elasticsearchManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        {
          id: "conn-elasticsearch",
          name: "elasticsearch-conn",
          type: "elasticsearch",
        },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-elasticsearch"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getDriverEntityManifest: vi.fn(() => ({
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "not_applicable",
          triggers: "not_applicable",
        },
      })),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "default",
              schemas: [
                {
                  name: "indices",
                  objects: [{ name: "products", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const redisProvider = new ConnectionProvider(redisManager as never);
    const redisRoots = await redisProvider.getChildren();
    const redisDatabases = await redisProvider.getChildren(redisRoots[0]);
    const redisCategories = await redisProvider.getChildren(redisDatabases[0]);

    expect(redisCategories.map((node) => node.label)).toEqual(["Keyspaces"]);
    expect(redisCategories[0]?.tooltip).toContain("Keyspaces in db0");

    const redisObjects = await redisProvider.getChildren(redisCategories[0]);
    expect(redisObjects.map((node) => node.label)).toEqual(["activity:*"]);
    expect(redisObjects[0]?.tooltip).toContain("Keyspace: activity:*");
    expect(redisObjects[0]?.tooltip).toContain("Database: db0");
    expect(redisObjects[0]?.tooltip).not.toContain("Schema:");

    const elasticsearchProvider = new ConnectionProvider(
      elasticsearchManager as never,
    );
    const elasticsearchRoots = await elasticsearchProvider.getChildren();
    const elasticsearchCategories = await elasticsearchProvider.getChildren(
      elasticsearchRoots[0],
    );
    expect(elasticsearchCategories.map((node) => node.label)).toEqual([
      "Indices",
    ]);
    expect(elasticsearchCategories[0]?.tooltip).toBe("Indices - 1 item");

    const elasticsearchObjects = await elasticsearchProvider.getChildren(
      elasticsearchCategories[0],
    );
    expect(elasticsearchObjects.map((node) => node.label)).toEqual([
      "products",
    ]);
    expect(elasticsearchObjects[0]?.tooltip).toBe("Index: products");
  });

  it("opens DynamoDB tables directly from the connection root", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-ddb", name: "Dynamo", type: "dynamodb" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-ddb"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn((_, scope) =>
        scope?.kind === "database" || scope?.kind === "schema"
          ? loadedState({
              databases: [
                {
                  name: "us-east-1",
                  schemas: [
                    {
                      name: "us-east-1",
                      objects: [
                        { name: "users", type: "table", columns: [] },
                        { name: "orders", type: "table", columns: [] },
                      ],
                    },
                  ],
                },
              ],
            })
          : loadedState({
              databases: [{ name: "us-east-1", schemas: [] }],
            }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const rootChildren = await provider.getChildren(roots[0]);

    expect(rootChildren.map((node) => node.label)).toContain("Tables");
    expect(rootChildren.map((node) => node.label)).not.toContain("us-east-1");
    expect(connectionManager.ensureSchemaScopeLoading).toHaveBeenCalledWith(
      "conn-ddb",
      { kind: "database", database: "us-east-1" },
    );

    const tablesCategory = rootChildren.find((node) => node.label === "Tables");
    if (!tablesCategory) {
      throw new Error("Expected Tables category for DynamoDB");
    }

    const tables = await provider.getChildren(tablesCategory);
    expect(tables.map((node) => node.label)).toEqual(["users", "orders"]);
    expect(tablesCategory.tooltip).toContain("Tables in us-east-1");
    expect(tablesCategory.tooltip).not.toContain("Schema:");
    expect(tables[0]?.tooltip).toContain("Database: us-east-1");
    expect(tables[0]?.tooltip).not.toContain("Schema:");
  });

  it("flattens single-schema databases when schema name matches the database", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [
                    { name: "users", type: "table", columns: [] },
                    {
                      name: "latest_users",
                      type: "materializedView",
                      columns: [],
                    },
                    { name: "users_total", type: "function", columns: [] },
                    { name: "refresh_users", type: "procedure", columns: [] },
                    { name: "users_seq", type: "sequence", columns: [] },
                    { name: "user_status", type: "type", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);

    expect(categories.map((node) => node.label)).toEqual([
      "Tables",
      "Views",
      "Materialized Views",
      "Functions",
      "Procedures",
      "Sequences",
      "Types",
    ]);

    const procedureCategory = categories.find(
      (node) => node.label === "Procedures",
    );
    const materializedViewCategory = categories.find(
      (node) => node.label === "Materialized Views",
    );
    const sequenceCategory = categories.find(
      (node) => node.label === "Sequences",
    );
    const typeCategory = categories.find((node) => node.label === "Types");

    if (
      !procedureCategory ||
      !materializedViewCategory ||
      !sequenceCategory ||
      !typeCategory
    ) {
      throw new Error("Expected all schema categories to be present");
    }

    const procedureNodes = await provider.getChildren(procedureCategory);
    const materializedViewNodes = await provider.getChildren(
      materializedViewCategory,
    );
    const sequenceNodes = await provider.getChildren(sequenceCategory);
    const typeNodes = await provider.getChildren(typeCategory);

    expect(procedureNodes.map((node) => node.label)).toEqual(["refresh_users"]);
    expect(materializedViewNodes.map((node) => node.label)).toEqual([
      "latest_users",
    ]);
    expect(sequenceNodes.map((node) => node.label)).toEqual(["users_seq"]);
    expect(typeNodes.map((node) => node.label)).toEqual(["user_status"]);
    expect(connectionManager.getDriver).not.toHaveBeenCalled();
  });

  it("preserves object node ids, tooltips, and command wiring", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [
                    { name: "users", type: "table", columns: [] },
                    {
                      name: "latest_users",
                      type: "materializedView",
                      columns: [],
                    },
                    { name: "users_total", type: "function", columns: [] },
                    { name: "refresh_users", type: "procedure", columns: [] },
                    { name: "users_seq", type: "sequence", columns: [] },
                    { name: "user_status", type: "type", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const materializedViewCategory = categories.find(
      (node) => node.label === "Materialized Views",
    );
    const functionCategory = categories.find(
      (node) => node.label === "Functions",
    );
    const procedureCategory = categories.find(
      (node) => node.label === "Procedures",
    );
    const sequenceCategory = categories.find(
      (node) => node.label === "Sequences",
    );
    const typeCategory = categories.find((node) => node.label === "Types");

    if (
      !materializedViewCategory ||
      !functionCategory ||
      !procedureCategory ||
      !sequenceCategory ||
      !typeCategory
    ) {
      throw new Error("Expected all object categories to be present");
    }

    const materializedViewNode = (
      await provider.getChildren(materializedViewCategory)
    )[0];
    const functionNode = (await provider.getChildren(functionCategory))[0];
    const procedureNode = (await provider.getChildren(procedureCategory))[0];
    const sequenceNode = (await provider.getChildren(sequenceCategory))[0];
    const typeNode = (await provider.getChildren(typeCategory))[0];

    expect(tableNode).toMatchObject({
      id: '["table","conn-1","app_db","app_db","users",null,null,null,null]',
      contextValue: "table",
      tooltip: "Table: users\nSchema: app_db\nDatabase: app_db",
    });
    expect(tableNode?.command).toEqual({
      command: "rapidb.openTableData",
      title: "Open Data",
      arguments: [tableNode],
    });
    expect(materializedViewNode).toMatchObject({
      id: '["materializedView","conn-1","app_db","app_db","latest_users",null,null,null,null]',
      contextValue: "materializedView",
      tooltip:
        "Materialized View: latest_users\nSchema: app_db\nDatabase: app_db",
    });
    expect(materializedViewNode?.command).toEqual({
      command: "rapidb.openTableData",
      title: "Open Data",
      arguments: [materializedViewNode],
    });
    expect(functionNode).toMatchObject({
      id: '["function","conn-1","app_db","app_db","users_total",null,null,null,null]',
      contextValue: "function",
      tooltip: "Function: users_total\nSchema: app_db\nDatabase: app_db",
    });
    expect(functionNode?.command).toBeUndefined();
    expect(procedureNode).toMatchObject({
      id: '["procedure","conn-1","app_db","app_db","refresh_users",null,null,null,null]',
      contextValue: "procedure",
      tooltip: "Procedure: refresh_users\nSchema: app_db\nDatabase: app_db",
    });
    expect(procedureNode?.command).toBeUndefined();
    expect(sequenceNode?.command).toBeUndefined();
    expect(typeNode?.command).toBeUndefined();
  });

  it("returns a loading status node immediately instead of awaiting the full schema load", async () => {
    const getSchemaSnapshotAsync = vi.fn(() => new Promise(() => {}));
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadingState({ databases: [] })),
      getSchemaSnapshotAsync,
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const children = await provider.getChildren(roots[0]);

    expect(children).toHaveLength(1);
    expect(children[0]).toMatchObject({
      id: '["status_loading","conn-1",null,null,null,null,null,"[\\"connectionNode_connected\\",\\"conn-1\\",null,null,null,null,null,null,null]",null]',
      label: "Loading schema…",
      contextValue: "_status",
      tooltip: "Loading schema…",
    });
    expect(connectionManager.ensureSchemaScopeLoading).toHaveBeenCalledWith(
      "conn-1",
      { kind: "connectionRoot" },
    );
    expect(getSchemaSnapshotAsync).not.toHaveBeenCalled();
  });

  it("loads database scopes lazily and shows a database-level placeholder while that scope is pending", async () => {
    const ensureSchemaScopeLoading = vi.fn();
    const getSchemaSnapshotState = vi.fn(
      (_connectionId: string, scope?: { kind: string; database?: string }) => {
        if (scope?.kind === "connectionRoot") {
          return loadedState({
            databases: [{ name: "app_db", schemas: [] }],
          });
        }

        if (scope?.kind === "database" && scope.database === "app_db") {
          return loadingState({ databases: [] });
        }

        return loadedState({ databases: [] });
      },
    );
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading,
      getSchemaSnapshotState,
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const children = await provider.getChildren(databases[0]);

    expect(children).toHaveLength(1);
    expect(children[0]).toMatchObject({
      id: '["status_loading","conn-1",null,null,null,null,null,"[\\"database\\",\\"conn-1\\",\\"app_db\\",null,null,null,null,null,null]",null]',
      label: "Loading app_db…",
      contextValue: "_status",
      tooltip: "Loading app_db…",
    });
    expect(ensureSchemaScopeLoading).toHaveBeenNthCalledWith(1, "conn-1", {
      kind: "connectionRoot",
    });
    expect(ensureSchemaScopeLoading).toHaveBeenNthCalledWith(2, "conn-1", {
      kind: "database",
      database: "app_db",
    });
  });

  it.each([
    "mysql",
    "dynamodb",
  ])("shows a loading row, not empty categories, while a flattened %s branch lists its objects", async (type) => {
    const snapshot = (objects: unknown[]) => ({
      databases: [{ name: "app_db", schemas: [{ name: "app_db", objects }] }],
    });
    // DynamoDB reads the published catalog, MySQL a schema scope without one.
    let state = loadingState(
      type === "dynamodb" ? snapshot([]) : { databases: [] },
    );
    const { connectionManager, schemaState } = createConnectionStateManager({
      isConnected: () => true,
    });
    Object.assign(connectionManager, {
      getConnections: () => [{ id: "conn-1", name: "Primary", type }],
      getConnection: () => ({ id: "conn-1", name: "Primary", type }),
      getSchemaSnapshotState: (_id: string, scope: { kind: string }) =>
        scope.kind === (type === "dynamodb" ? "database" : "schema")
          ? state
          : loadedState(snapshot([])),
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager);
    const [root] = await provider.getChildren();
    const branch =
      type === "dynamodb" ? root : (await provider.getChildren(root))[0];

    expect((await provider.getChildren(branch)).map((n) => n.kind)).toEqual([
      "status_loading",
    ]);
    state = loadingState(
      snapshot([{ name: "users", type: "table", columns: [] }]),
      true,
    );
    expect((await provider.getChildren(branch))[0]).toMatchObject({
      label: "Tables",
      description: "(1)",
    });
    // A database that really is empty still says so.
    state = loadedState(snapshot([]));
    vi.useFakeTimers();
    try {
      const changes = vi.fn();
      provider.onDidChangeTreeData(changes);
      schemaState.fire("conn-1");
      vi.advanceTimersByTime(50);
      expect(changes).toHaveBeenCalledExactlyOnceWith(branch);
    } finally {
      vi.useRealTimers();
    }
    expect((await provider.getChildren(branch))[0].description).toBe("(0)");
  });

  it("returns an error node when loading connection children fails", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => errorState("Snapshot failed")),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const children = await provider.getChildren(roots[0]);

    expect(children).toHaveLength(1);
    expect(children[0]).toMatchObject({
      id: '["status_error","conn-1",null,null,null,null,null,"[\\"connectionNode_connected\\",\\"conn-1\\",null,null,null,null,null,null,null]",null]',
      label: "Snapshot failed",
      contextValue: "_error",
      tooltip: "Error: Snapshot failed",
    });
  });

  it("keeps table click wiring and exposes cached detail sections under expanded tables", async () => {
    const ensureTableDetailLoading = vi.fn();
    const getTableDetailState = vi.fn(() => loadedTableDetailState());
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading,
      getTableDetailState,
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [{ name: "users", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider, RapiDBNode } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const sections = await provider.getChildren(tableNode);
    const columnRows = await provider.getChildren(sections[0]);
    const constraintRows = await provider.getChildren(sections[1]);
    const indexRows = await provider.getChildren(sections[2]);
    const triggerRows = await provider.getChildren(sections[3]);

    expect(tableNode?.command).toEqual({
      command: "rapidb.openTableData",
      title: "Open Data",
      arguments: [tableNode],
    });
    expect(tableNode?.collapsibleState).toBe(1);
    expect(sections.map((node) => node.label)).toEqual([
      "Columns",
      "Constraints",
      "Indexes",
      "Triggers",
    ]);
    expect(columnRows.map((node) => node.label)).toEqual(["id", "uid"]);
    expect(columnRows.map((node) => node.description)).toEqual([
      "integer, auto increment",
      "uuid?, default: gen_random_uuid()",
    ]);
    expect(columnRows[0]?.tooltip).toBe(
      "id integer, auto increment\nPrimary key",
    );
    expect(columnRows[0]?.iconPath).toMatchObject({
      id: "key",
      color: { id: "charts.yellow" },
    });
    expect(columnRows[1]?.iconPath).toMatchObject({
      id: "key",
      color: undefined,
    });
    expect(constraintRows[0]?.command).toBeUndefined();
    expect(indexRows[0]?.command).toBeUndefined();
    expect(triggerRows[0]?.command).toBeUndefined();
    expect(constraintRows[0]).toMatchObject({
      label: "pk_users",
      description: "primary key - id",
    });
    expect(indexRows[0]).toMatchObject({
      label: "users_uid_key",
      description: "unique - uid",
    });
    expect(triggerRows[0]).toMatchObject({
      label: "users_audit_trigger",
      description: "after insert, update",
      tooltip: "users_audit_trigger after insert, update",
    });
    expect(ensureTableDetailLoading).toHaveBeenCalledWith({
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      table: "users",
      objectKind: "table",
    });
    expect(getTableDetailState).toHaveBeenCalledWith({
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      table: "users",
      objectKind: "table",
    });

    // Refresh temporarily replaces the sections with a single loading row.
    provider.markExplorerNodeExpanded(sections[0]);
    getTableDetailState.mockReturnValueOnce(loadingTableDetailState());
    expect((await provider.getChildren(tableNode))[0].kind).toBe(
      "status_loading",
    );
    const afterDdl = loadedTableDetailState();
    afterDdl.snapshot.columns.items[1].name = "added";
    getTableDetailState.mockReturnValue(afterDdl);
    const [columns] = await provider.getChildren(tableNode);
    expect(columns.collapsibleState).toBe(2);
    expect(
      (await provider.getChildren(columns)).map((node) => node.label),
    ).toEqual(["id", "added"]);
    provider.markExplorerNodeCollapsed(columns);
    expect((await provider.getChildren(tableNode))[0].collapsibleState).toBe(1);

    // Only a complete list of its own schema makes a table forget its sections.
    provider.markExplorerNodeExpanded(columns);
    const snapshotState = connectionManager.getSchemaSnapshotState as Mock<
      () => ReturnType<typeof loadedState>
    >;
    const listed = snapshotState();
    for (const { name, objectsTruncated, state } of [
      { name: "app_db", objectsTruncated: true, state: 2 },
      { name: "other", objectsTruncated: false, state: 2 },
      { name: "app_db", objectsTruncated: false, state: 1 },
    ]) {
      snapshotState.mockReturnValueOnce(
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [{ name, objects: [], objectsTruncated }],
            },
          ],
        }),
      );
      const category = new RapiDBNode(
        "Tables",
        "category_tables",
        1,
        "conn-1",
        "app_db",
        name,
      );
      expect(await provider.getChildren(category)).toEqual([]);
      snapshotState.mockReturnValue(listed);
      const [table] = await provider.getChildren(categories[0]);
      const [section] = await provider.getChildren(table);
      expect(section.collapsibleState).toBe(state);
    }
  });

  it("shows a single table-level loader until all table detail sections are ready", async () => {
    const ensureTableDetailLoading = vi.fn();
    const getTableDetailState = vi.fn(() => loadingTableDetailState());
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading,
      getTableDetailState,
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [{ name: "users", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const children = await provider.getChildren(tableNode);

    expect(children).toHaveLength(1);
    expect(children[0]).toMatchObject({
      id: '["status_loading","conn-1",null,null,null,null,null,"[\\"table\\",\\"conn-1\\",\\"app_db\\",\\"app_db\\",\\"users\\",null,null,null,null]",null]',
      label: "Loading users…",
      contextValue: "_status",
      tooltip: "Loading users…",
    });
    expect(ensureTableDetailLoading).toHaveBeenCalledWith({
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      table: "users",
      objectKind: "table",
    });
    expect(getTableDetailState).toHaveBeenCalledWith({
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      table: "users",
      objectKind: "table",
    });
  });

  it("filters schema category nodes using the driver entity manifest from manager", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [
                    { name: "users", type: "table", columns: [] },
                    { name: "active_users", type: "view", columns: [] },
                    {
                      name: "daily_users",
                      type: "materializedView",
                      columns: [],
                    },
                    { name: "users_total", type: "function", columns: [] },
                    { name: "refresh_users", type: "procedure", columns: [] },
                    { name: "users_seq", type: "sequence", columns: [] },
                    { name: "user_status", type: "type", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriverEntityManifest: vi.fn(() => ({
        dbObjectKinds: ["table", "view"],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);

    expect(categories.map((node) => node.label)).toEqual(["Tables", "Views"]);
    expect(connectionManager.getDriverEntityManifest).toHaveBeenCalledWith(
      "conn-1",
    );
  });

  it("hides non-applicable table sections", async () => {
    const ensureTableDetailLoading = vi.fn();
    const getTableDetailState = vi.fn(() => loadedTableDetailState());
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "redis" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading,
      getTableDetailState,
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [{ name: "users", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getDriverEntityManifest: vi.fn(() => ({
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "not_applicable",
          triggers: "not_applicable",
        },
      })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const sections = await provider.getChildren(tableNode);

    expect(sections.map((node) => node.label)).toEqual(["Columns"]);
    expect(ensureTableDetailLoading).toHaveBeenCalled();
    expect(getTableDetailState).toHaveBeenCalled();
  });

  it("injects a Packages category after Procedures for Oracle connections with procedures", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-oracle", name: "Oracle", type: "oracle" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-oracle"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "app_db",
              schemas: [
                {
                  name: "app_db",
                  objects: [
                    { name: "get_name", type: "function", columns: [] },
                    { name: "refresh_users", type: "procedure", columns: [] },
                    {
                      name: "UTL_HTTP",
                      type: "procedure",
                      columns: [],
                      routineIdentity: "oracle:package",
                    },
                    { name: "users_seq", type: "sequence", columns: [] },
                  ],
                },
              ],
            },
          ],
        }),
      ),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const categoryLabels = categories.map((node) => node.label);

    expect(categoryLabels).toContain("Procedures");
    expect(categoryLabels).toContain("Packages");

    const proceduresIndex = categoryLabels.indexOf("Procedures");
    const packagesIndex = categoryLabels.indexOf("Packages");
    expect(packagesIndex).toBe(proceduresIndex + 1);
  });

  it("shows only connected connections at root when connected-only mode is active", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-a", name: "Alpha", type: "pg", folder: "Team" },
        { id: "conn-b", name: "Beta", type: "mysql" },
        { id: "conn-c", name: "Gamma", type: "sqlite" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-a" || id === "conn-c"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const allRoots = await provider.getChildren();
    expect(allRoots.map((node) => node.label)).toEqual([
      "Team",
      "Beta",
      "Gamma",
    ]);

    provider.toggleConnectedOnly();

    const filteredRoots = await provider.getChildren();
    expect(filteredRoots.map((node) => node.label)).toEqual(["Alpha", "Gamma"]);
    expect(
      filteredRoots.every((node) => node.kind === "connectionNode_connected"),
    ).toBe(true);
  });

  it("restores normal tree with folders when connected-only mode is deactivated", async () => {
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-a", name: "Alpha", type: "pg", folder: "Team" },
        { id: "conn-b", name: "Beta", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-a"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    provider.toggleConnectedOnly();
    provider.toggleConnectedOnly();

    const roots = await provider.getChildren();
    expect(roots.map((node) => node.label)).toEqual(["Team", "Beta"]);
    expect(roots[0].kind).toBe("folder");
  });

  it("updates connected-only view automatically when connections change state", async () => {
    vi.useFakeTimers();

    const connectEvents = createEventSource<void>();
    let connectedIds = new Set(["conn-a"]);
    const connectionManager = createFakeConnectionManager({
      getConnections: vi.fn(() => [
        { id: "conn-a", name: "Alpha", type: "pg" },
        { id: "conn-b", name: "Beta", type: "mysql" },
      ]),
      isConnected: vi.fn((id: string) => connectedIds.has(id)),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: connectEvents.event,
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    });

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    provider.toggleConnectedOnly();

    const initialRoots = await provider.getChildren();
    expect(initialRoots.map((node) => node.label)).toEqual(["Alpha"]);

    connectedIds = new Set(["conn-a", "conn-b"]);
    connectEvents.fire();
    await vi.advanceTimersByTimeAsync(60);

    const updatedRoots = await provider.getChildren();
    expect(updatedRoots.map((node) => node.label)).toEqual(["Alpha", "Beta"]);

    vi.useRealTimers();
  });
});
