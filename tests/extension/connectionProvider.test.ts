import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  REDIS_ALL_KEYS_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
} from "../../src/extension/dbDrivers/redisKeyspace";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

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

  it("keeps positional node identity for colons, empty scopes, details and routine keys", async () => {
    const { RapiDBNode } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    type Identity = Parameters<typeof makeNode>;
    function makeNode(
      ...identity: ConstructorParameters<typeof RapiDBNode> extends [
        string,
        infer Kind,
        number,
        ...infer Rest,
      ]
        ? [Kind, ...Rest]
        : never
    ) {
      const [kind, ...rest] = identity;
      return new RapiDBNode("label", kind, 0, ...rest);
    }
    const identities: Identity[] = [
      ["table", "conn:1", "db", "a:b", "c"],
      ["table", "conn:1", "db", "a", "b:c"],
      ["table", "conn", "", "db", "t"],
      ["table", "conn", "db", "", "t"],
      ["table", "conn", undefined, "db", "t"],
      ["table", "conn:db", "a", "b", "c"],
      ["table", "conn", "db:a", "b", "c"],
      ["view", "conn:1", "db", "a:b", "c"],
      [
        "table_section_indexes",
        "conn:1",
        "db",
        "s",
        "t:a",
        "t:a",
        "indexes",
        undefined,
        undefined,
        "table",
      ],
      [
        "table_detail_index",
        "conn:1",
        "db",
        "s",
        "i:a",
        "t:b",
        "indexes",
        "i:a",
        "supported",
        "table",
      ],
      [
        "table_detail_index",
        "conn:1",
        "db",
        "s",
        "i",
        "a:t:b",
        "indexes",
        "i:a",
        "supported",
        "table",
      ],
      [
        "table_detail_index",
        "conn:1",
        "db",
        "s",
        "i:a",
        "t:b",
        "indexes",
        "i:a",
        "supported",
        "view",
      ],
      ["function", "conn:1", "db", "s", "f", undefined, undefined, "oid:12345"],
      ["function", "conn:1", "db", "s", "f", undefined, undefined, "oid:12346"],
      ["folder", "Team:a"],
      ["connectionNode_connected", "Team:a"],
    ];
    const nodes = identities.map((identity) => makeNode(...identity));
    expect(new Set(nodes.map((node) => node.id)).size).toBe(identities.length);
    expect(nodes[0].id).toBe(
      '["table","conn:1","db","a:b","c",null,null,null,null]',
    );
    expect(nodes[2].id).toBe(
      '["table","conn","","db","t",null,null,null,null]',
    );
    expect(nodes[4].id).toBe(
      '["table","conn",null,"db","t",null,null,null,null]',
    );
    expect(nodes[9].id).toBe(
      '["table_detail_index","conn:1","db","s","i:a","t:b","indexes","i:a","table"]',
    );
    expect(nodes[12].id).toBe(
      '["function","conn:1","db","s","f",null,null,"oid:12345",null]',
    );
    expect(identities.map((identity) => makeNode(...identity).id)).toEqual(
      nodes.map((node) => node.id),
    );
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
    const connectionManager = {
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
    };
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
    const connectionManager = {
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
    };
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

  it.each(statusCases)("scopes %s section-level IDs", async (status) => {
    let pending = false;
    const connectionManager = {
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
    };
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
    "mysql",
    "dynamodb",
    "elasticsearch",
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
    const connectionManager = {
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
    };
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
    const provider = new ConnectionProvider({
      onDidConnect: connect.event,
      onDidDisconnect: disconnect.event,
      onDidChangeConnections: connections.event,
      onDidChangeSchemaState: schemaState.event,
      onDidRefreshSchemas: refreshSchemas.event,
    } as never);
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
    const connectionManager = {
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
    };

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

  it("refreshes every affected connection subtree when a global schema refresh fires", async () => {
    vi.useFakeTimers();

    const schemaState = createEventSource<string>();
    const refreshSchemas = createEventSource<void>();
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
        { id: "conn-2", name: "Audit", type: "mysql" },
        { id: "conn-3", name: "Replica", type: "mysql" },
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
      onDidRefreshSchemas: refreshSchemas.event,
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const nodesByConnectionId = new Map(
      roots.map((node) => [node.connectionId, node]),
    );
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);

    schemaState.fire("conn-1");
    schemaState.fire("conn-2");
    schemaState.fire("conn-3");
    refreshSchemas.fire(undefined);
    await vi.advanceTimersByTimeAsync(60);

    const refreshedConnectionIds = new Set(
      treeChangeSpy.mock.calls
        .map(([node]) => node?.connectionId)
        .filter((id): id is string => typeof id === "string"),
    );

    expect(refreshedConnectionIds).toEqual(
      new Set(["conn-1", "conn-2", "conn-3"]),
    );
    expect(nodesByConnectionId.get("conn-1")).toBeDefined();
    expect(nodesByConnectionId.get("conn-2")).toBeDefined();
    expect(nodesByConnectionId.get("conn-3")).toBeDefined();

    vi.useRealTimers();
  });

  it("groups folder connections ahead of ungrouped roots and preserves folder metadata", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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

  it("disables connection node expansion while dragging so only folders act as targets", async () => {
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const connectionManager = {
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
    };

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const folder = roots[0];
    const folderChildren = await provider.getChildren(folder);
    const dragNode = folderChildren[0];

    const vscode = await import("vscode");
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
  });

  it("keeps connection nodes non-expandable while dragging a folder and resets after the drag ends", async () => {
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Alpha", type: "pg", folder: "Team" },
      ]),
      moveConnectionsToFolder: vi.fn(async () => 0),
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
    };

    const provider = new ConnectionProvider(connectionManager as never);
    const vscode = await import("vscode");
    const roots = await provider.getChildren();
    const folder = roots[0];

    await provider.handleDrag(
      [folder],
      { set: vi.fn() } as never,
      {
        isCancellationRequested: false,
        onCancellationRequested: vi.fn((_listener: () => void) => ({
          dispose: vi.fn(),
        })),
      } as never,
    );

    const childrenDuringDrag = await provider.getChildren(folder);
    expect(childrenDuringDrag[0].collapsibleState).toBe(
      vscode.TreeItemCollapsibleState.Collapsed,
    );

    const draggedOverConnection = childrenDuringDrag[0];
    await provider.handleDrop(
      draggedOverConnection,
      {
        get: vi.fn(() => undefined),
      } as never,
      {
        isCancellationRequested: false,
        onCancellationRequested: vi.fn((_listener: () => void) => ({
          dispose: vi.fn(),
        })),
      } as never,
    );

    const childrenAfterDrag = await provider.getChildren(folder);
    expect(childrenAfterDrag[0].collapsibleState).not.toBe(
      vscode.TreeItemCollapsibleState.None,
    );
  });

  it("uses canonical context values for connected and disconnected connection nodes", async () => {
    const connectionManager = {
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
    };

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

  it("shows Service Name in Oracle connection tooltip instead of Database", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [
        {
          id: "conn-oracle",
          name: "OracleDB",
          type: "oracle",
          host: "db.example.com",
          port: 1521,
          serviceName: "XEPDB1",
          username: "hr",
        },
      ]),
      isConnected: vi.fn(() => false),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() => loadedState({ databases: [] })),
      getConnection: vi.fn((id: string) =>
        id === "conn-oracle"
          ? {
              id: "conn-oracle",
              name: "OracleDB",
              type: "oracle",
              host: "db.example.com",
              port: 1521,
              serviceName: "XEPDB1",
              username: "hr",
            }
          : undefined,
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const oracleNode = roots[0];

    expect(
      (oracleNode?.tooltip as { value?: string } | undefined)?.value,
    ).toContain("Service Name: `XEPDB1`");
    expect(
      (oracleNode?.tooltip as { value?: string } | undefined)?.value,
    ).not.toContain("Database:");
  });

  it("keeps a connection root expanded when its root state is tracked", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };
    return { connectionManager, schemaState, disconnectState, beginConnect };
  }

  it("rebuilds a stale connected node as disconnected without reconnecting", async () => {
    vi.useFakeTimers();
    let connected = true;
    const { connectionManager, schemaState, beginConnect } =
      createConnectionStateManager({ isConnected: () => connected });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    provider.markConnectionRootExpanded("conn-1", true);
    const [connectedNode] = await provider.getChildren();
    expect(connectedNode?.kind).toBe("connectionNode_connected");
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);

    connected = false;
    schemaState.fire("conn-1");
    await vi.advanceTimersByTimeAsync(60);

    expect(treeChangeSpy).toHaveBeenCalledWith(undefined);
    expect(treeChangeSpy).not.toHaveBeenCalledWith(connectedNode);
    expect(await provider.getChildren(connectedNode)).toEqual([]);
    expect(beginConnect).not.toHaveBeenCalled();
    const [rebuilt] = await provider.getChildren();
    expect(rebuilt?.kind).toBe("connectionNode_disconnected");
    expect(rebuilt?.collapsibleState).toBe(1);

    vi.useRealTimers();
  });

  it("refreshes the root after a disconnect event", async () => {
    vi.useFakeTimers();
    const { connectionManager, disconnectState } = createConnectionStateManager(
      { isConnected: () => false },
    );
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    await provider.getChildren();
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);

    disconnectState.fire("conn-1");
    await vi.advanceTimersByTimeAsync(60);

    expect(treeChangeSpy).toHaveBeenCalledWith(undefined);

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
    expect(rebuilt?.id).not.toBe(node?.id);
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

  it("leaves reporting of a joined connect attempt to its initiator", async () => {
    vi.useFakeTimers();
    const vscode = await import("vscode");
    const { connectionManager } = createConnectionStateManager({
      isConnected: () => false,
      beginConnect: () => ({
        isNew: false,
        promise: Promise.reject(new Error("refused")),
      }),
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const [node] = await provider.getChildren();
    await provider.getChildren(node);
    await vi.advanceTimersByTimeAsync(60);

    expect(vscode.window.showErrorMessage).not.toHaveBeenCalled();
    const [rebuilt] = await provider.getChildren();
    expect(rebuilt?.collapsibleState).toBe(1);

    vi.useRealTimers();
  });

  it("collapses the node under a new id when an automatic connect ends without connecting", async () => {
    vi.useFakeTimers();
    const vscode = await import("vscode");
    let resolveAttempt!: () => void;
    const { connectionManager } = createConnectionStateManager({
      isConnected: () => false,
      beginConnect: () => ({
        isNew: true,
        promise: new Promise<void>((resolve) => {
          resolveAttempt = resolve;
        }),
      }),
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const [node] = await provider.getChildren();
    await provider.getChildren(node);
    const [connecting] = await provider.getChildren();
    expect(connecting?.collapsibleState).toBe(2);

    resolveAttempt();
    await vi.advanceTimersByTimeAsync(60);

    expect(vscode.window.showErrorMessage).not.toHaveBeenCalled();
    const [rebuilt] = await provider.getChildren();
    expect(rebuilt?.kind).toBe("connectionNode_disconnected");
    expect(rebuilt?.id).not.toBe(node?.id);
    expect(rebuilt?.collapsibleState).toBe(1);

    vi.useRealTimers();
  });

  it("keeps remembered descendants when a stale connected node is reconnecting", async () => {
    vi.useFakeTimers();
    let connected = true;
    let connecting = false;
    const { connectionManager, beginConnect } = createConnectionStateManager({
      isConnected: () => connected,
      isConnecting: () => connecting,
    });
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    provider.markConnectionRootExpanded("conn-1", true);
    const [connectedNode] = await provider.getChildren();
    const descendant = { kind: "table", connectionId: "conn-1", id: "t1" };
    provider.markExplorerNodeExpanded(descendant as never);

    connected = false;
    connecting = true;
    expect(await provider.getChildren(connectedNode)).toEqual([]);
    expect(beginConnect).not.toHaveBeenCalled();

    connected = true;
    connecting = false;
    const [reconnected] = await provider.getChildren();
    expect(reconnected?.collapsibleState).toBe(2);
    const treeChangeSpy = vi.fn();
    provider.onDidChangeTreeData(treeChangeSpy);
    provider.refreshConnectionTree("conn-1");
    expect(treeChangeSpy).toHaveBeenCalledWith(descendant);

    vi.useRealTimers();
  });

  it("uses canonical database context values across connection types", async () => {
    const connections = [
      { id: "conn-pg", name: "PG", type: "pg" },
      { id: "conn-oracle", name: "Oracle", type: "oracle" },
      { id: "conn-mysql", name: "MySQL", type: "mysql" },
      { id: "conn-redis", name: "Redis", type: "redis" },
    ];
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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

  it("shows a non-clickable notice when Redis prefix discovery was truncated", async () => {
    const connection = { id: "conn-redis", name: "Redis", type: "redis" };
    let objectsTruncated = true;
    const connectionManager = {
      getConnections: vi.fn(() => [connection]),
      getConnection: vi.fn(() => connection),
      isConnected: vi.fn(() => true),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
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
                    { name: "users", type: "table", columns: [] },
                  ],
                  ...(objectsTruncated ? { objectsTruncated: true } : {}),
                },
              ],
            },
          ],
        }),
      ),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tables = categories.find((node) => node.label === "Keyspaces");
    if (!tables) throw new Error("Expected Redis Keyspaces category");
    expect(tables.description).toBe("(2)");

    const nodes = await provider.getChildren(tables);
    expect(nodes.map((node) => node.label)).toEqual([
      "Showing prefixes from the first 5,000 keys — some may be missing",
      "All keys",
      "users:*",
    ]);
    const notice = nodes[0];
    expect(notice?.kind).toBe("status_info");
    expect(notice?.contextValue).toBe("_status");
    expect(notice?.command).toBeUndefined();
    expect(notice?.collapsibleState).toBe(0);
    expect(notice?.tooltip).toContain('Open "All keys"');
    expect(nodes[1]?.command).toBeDefined();
    expect(tables.description).toBe("(2)");

    objectsTruncated = false;
    expect(
      (await provider.getChildren(tables)).map((node) => node.label),
    ).toEqual(["All keys", "users:*"]);
  });

  it("renders multi-schema databases from the shared schema snapshot", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const redisManager = {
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
    };

    const elasticsearchManager = {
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
    };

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

  it("keeps Elasticsearch virtual database hidden while the baseline schema is still loading", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [
        {
          id: "conn-elasticsearch",
          name: "elasticsearch-conn",
          type: "elasticsearch",
        },
      ]),
      getConnection: vi.fn(() => ({
        id: "conn-elasticsearch",
        name: "elasticsearch-conn",
        type: "elasticsearch",
      })),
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
      getSchemaSnapshotState: vi.fn((connectionId: string, scope?: unknown) => {
        expect(connectionId).toBe("conn-elasticsearch");

        if (scope) {
          return loadedState({
            databases: [
              {
                name: "default",
                schemas: [],
              },
            ],
          });
        }

        return loadingState(
          {
            databases: [
              {
                name: "default",
                schemas: [],
              },
            ],
          },
          true,
        );
      }),
      getDriver: vi.fn(() => {
        throw new Error("ConnectionProvider should not query drivers directly");
      }),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const children = await provider.getChildren(roots[0]);

    expect(children.map((node) => node.label)).toEqual(["Loading indices…"]);
    expect(children[0]?.kind).toBe("status_loading");
    expect(children[0]?.tooltip).toBe("Loading indices…");
  });

  it("opens DynamoDB tables directly from the connection root", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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

  it("keeps MongoDB collection and index nodes Open DDL enabled", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "NoSQL", type: "mongodb" },
      ]),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "NoSQL",
        type: "mongodb",
      })),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "rapidb",
              schemas: [
                {
                  name: "rapidb",
                  objects: [{ name: "users", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getTableDetailState: vi.fn(() => loadedTableDetailState()),
      getDriverEntityManifest: vi.fn(() => ({
        dbObjectKinds: ["table", "view"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "supported",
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];

    const tableSections = await provider.getChildren(tableNode);
    const indexesSection = tableSections.find(
      (node) => node.label === "Indexes",
    );

    if (!indexesSection) {
      throw new Error("Expected indexes section to be present");
    }

    const indexNode = (await provider.getChildren(indexesSection))[0];

    expect(tableNode?.contextValue).toBe("table");
    expect(indexNode?.contextValue).toBe("table_detail_index");
  });

  it("flags partial indexes in the index detail description", async () => {
    const detail = loadedTableDetailState();
    Object.assign(detail.snapshot.indexes.items[0], {
      unique: true,
      partial: true,
    });
    const connectionManager = {
      getConnections: vi.fn(() => [{ id: "conn-1", name: "PG", type: "pg" }]),
      getConnection: vi.fn(() => ({ id: "conn-1", name: "PG", type: "pg" })),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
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
        }),
      ),
      getTableDetailState: vi.fn(() => detail),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      isSchemaScopeExpanded: vi.fn(() => false),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    };
    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const provider = new ConnectionProvider(connectionManager as never);
    let nodes = await provider.getChildren();
    while (!nodes.some((node) => node.label === "Indexes")) {
      const expandable = nodes.find((node) => node.collapsibleState !== 0);
      if (!expandable) throw new Error("Expected indexes section");
      nodes = await provider.getChildren(expandable);
    }
    const indexesSection = nodes.find((node) => node.label === "Indexes");
    const [indexNode] = await provider.getChildren(indexesSection);
    expect(indexNode?.description).toMatch(/^unique, partial - /);
  });

  it("marks DynamoDB table and index detail nodes with noDdl context values", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "NoSQL", type: "dynamodb" },
      ]),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "NoSQL",
        type: "dynamodb",
      })),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "us-east-1",
              schemas: [
                {
                  name: "us-east-1",
                  objects: [{ name: "users", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getTableDetailState: vi.fn(() => ({
        ...loadedTableDetailState(),
        snapshot: {
          ...loadedTableDetailState().snapshot,
          indexes: {
            status: "loaded",
            items: [
              {
                name: "users_by_email",
                columns: ["email"],
                unique: false,
                primary: false,
                ddlSupport: "unsupported",
              },
            ],
          },
        },
      })),
      getDriverEntityManifest: vi.fn(() => ({
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "supported",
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const categories = await provider.getChildren(roots[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const tableSections = await provider.getChildren(tableNode);
    const indexesSection = tableSections.find(
      (node) => node.label === "Indexes",
    );

    if (!indexesSection) {
      throw new Error("Expected indexes section to be present");
    }

    const indexNode = (await provider.getChildren(indexesSection))[0];

    expect(tableNode?.contextValue).toBe("table_noDdl");
    expect(indexNode?.contextValue).toBe("table_detail_index_noDdl");
  });

  it("renders propagated Elasticsearch index errors through the schema loader when indexes are enabled", async () => {
    const { ElasticsearchDriver } = await import(
      "../../src/extension/dbDrivers/elasticsearch"
    );
    const { loadTableDetail } = await import(
      "../../src/extension/schema/schemaLoaders"
    );
    const { ConnectionProvider, RapiDBNode } = await import(
      "../../src/extension/providers/connectionProvider"
    );
    const config = {
      id: "conn-1",
      name: "Search",
      type: "elasticsearch" as const,
    };
    const driver = new ElasticsearchDriver(config);
    const denied = new Error("security_exception: forbidden index metadata");
    const get = vi.fn().mockRejectedValue(denied);
    Object.assign(driver, { client: { indices: { get } }, connected: true });
    vi.spyOn(driver, "describeColumns").mockResolvedValue([]);
    const manifest = driver.getEntityManifest();
    vi.spyOn(driver, "getEntityManifest").mockReturnValue({
      ...manifest,
      tableSections: { ...manifest.tableSections, indexes: "supported" },
    });
    const request = {
      connectionId: config.id,
      database: "default",
      schema: "indices",
      table: "users",
      objectKind: "table" as const,
    };
    let state = { request, ...(await loadTableDetail(driver, request)) };
    expect(state).toMatchObject({
      status: "loaded",
      isPartial: true,
      snapshot: {
        indexes: { status: "error", items: [], error: denied.message },
      },
    });
    const connectionManager = {
      getConnections: vi.fn(() => [config]),
      getConnection: vi.fn(() => config),
      getDriverEntityManifest: vi.fn(() => driver.getEntityManifest()),
      ensureTableDetailLoading: vi.fn(),
      getTableDetailState: vi.fn(() => state),
      onDidConnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidDisconnect: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeConnections: vi.fn(() => ({ dispose: vi.fn() })),
      onDidChangeSchemaState: vi.fn(() => ({ dispose: vi.fn() })),
      onDidRefreshSchemas: vi.fn(() => ({ dispose: vi.fn() })),
    };
    const provider = new ConnectionProvider(connectionManager as never);
    try {
      const table = new RapiDBNode(
        "users",
        "table",
        1,
        config.id,
        "default",
        "indices",
        "users",
      );
      const indexes = (await provider.getChildren(table)).find(
        (node) => node.section === "indexes",
      );
      if (!indexes) throw new Error("Expected test-enabled Indexes section");
      expect(indexes.description).toBe("error");
      const children = await provider.getChildren(indexes);
      expect(children.map((node) => node.kind)).toEqual(["status_error"]);
      expect(children[0].tooltip).toBe(`Error: ${denied.message}`);

      get.mockResolvedValue({ users: {} });
      state = { request, ...(await loadTableDetail(driver, request)) };
      expect(state.isPartial).toBe(false);
      expect(state.snapshot.indexes.error).toBeUndefined();
      expect(
        (await provider.getChildren(indexes)).map((node) => node.kind),
      ).toEqual(["table_detail_index"]);
      expect(
        (await provider.getChildren(table)).find(
          (node) => node.section === "indexes",
        )?.description,
      ).toBe("(1)");
    } finally {
      provider.disposable.dispose();
    }
  });

  it("hides the Elasticsearch Indexes detail section", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Search", type: "elasticsearch" },
      ]),
      getConnection: vi.fn(() => ({
        id: "conn-1",
        name: "Search",
        type: "elasticsearch",
      })),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "default",
              schemas: [
                {
                  name: "indices",
                  objects: [{ name: "users", type: "table", columns: [] }],
                },
              ],
            },
          ],
        }),
      ),
      getTableDetailState: vi.fn(() => ({
        ...loadedTableDetailState(),
        snapshot: {
          ...loadedTableDetailState().snapshot,
          indexes: { status: "loaded", items: [] },
        },
      })),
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const categories = await provider.getChildren(roots[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const tableSections = await provider.getChildren(tableNode);

    expect(tableNode?.contextValue).toBe("table");
    expect(tableSections.map((node) => node.label)).toEqual(["Columns"]);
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
    const connectionManager = {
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
    };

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

  it("loads schema scopes lazily and shows a schema-level placeholder while that scope is pending", async () => {
    const ensureSchemaScopeLoading = vi.fn();
    const getSchemaSnapshotState = vi.fn(
      (
        _connectionId: string,
        scope?: { kind: string; database?: string; schema?: string },
      ) => {
        if (scope?.kind === "connectionRoot") {
          return loadedState({
            databases: [{ name: "app_db", schemas: [] }],
          });
        }

        if (scope?.kind === "database" && scope.database === "app_db") {
          return loadedState({
            databases: [
              {
                name: "app_db",
                schemas: [
                  { name: "public", objects: [] },
                  { name: "audit", objects: [] },
                ],
              },
            ],
          });
        }

        if (
          scope?.kind === "schema" &&
          scope.database === "app_db" &&
          scope.schema === "public"
        ) {
          return loadingState({ databases: [] });
        }

        return loadedState({ databases: [] });
      },
    );
    const connectionManager = {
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const schemas = await provider.getChildren(databases[0]);
    const children = await provider.getChildren(schemas[0]);

    expect(schemas.map((node) => node.label)).toEqual(["public", "audit"]);
    expect(children).toHaveLength(1);
    expect(children[0]).toMatchObject({
      id: '["status_loading","conn-1",null,null,null,null,null,"[\\"schema\\",\\"conn-1\\",\\"app_db\\",\\"public\\",null,null,null,null,null]",null]',
      label: "Loading public…",
      contextValue: "_status",
      tooltip: "Loading public…",
    });
    expect(ensureSchemaScopeLoading).toHaveBeenNthCalledWith(1, "conn-1", {
      kind: "connectionRoot",
    });
    expect(ensureSchemaScopeLoading).toHaveBeenNthCalledWith(2, "conn-1", {
      kind: "database",
      database: "app_db",
    });
    expect(ensureSchemaScopeLoading).toHaveBeenNthCalledWith(3, "conn-1", {
      kind: "schema",
      database: "app_db",
      schema: "public",
    });
  });

  it("does not append a trailing loading node when a level already has visible children", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-1"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      getSchemaSnapshotState: vi.fn(() =>
        loadingState(
          {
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
          },
          true,
        ),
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const connectionChildren = await provider.getChildren(roots[0]);
    expect(connectionChildren.map((node) => node.label)).toEqual(["app_db"]);

    const schemas = await provider.getChildren(connectionChildren[0]);
    expect(schemas.map((node) => node.label)).toEqual(["public"]);

    const categories = await provider.getChildren(schemas[0]);
    expect(
      categories.map((node) => ({
        label: node.label,
        description: node.description,
      })),
    ).toEqual([
      { label: "Tables", description: "(1)" },
      { label: "Views", description: "(0)" },
      { label: "Materialized Views", description: "(0)" },
      { label: "Functions", description: "(0)" },
      { label: "Procedures", description: "(0)" },
      { label: "Sequences", description: "(0)" },
      { label: "Types", description: "(0)" },
    ]);

    const tables = await provider.getChildren(categories[0]);
    expect(tables.map((node) => node.label)).toEqual(["users"]);
  });

  it("returns an error node when loading connection children fails", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

    const { ConnectionProvider } = await import(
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
  });

  it("distinguishes DynamoDB partition and sort keys in column details", async () => {
    const ensureTableDetailLoading = vi.fn();
    const getTableDetailState = vi.fn(() => ({
      request: {
        connectionId: "conn-ddb",
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
      },
      status: "loaded",
      isPartial: false,
      snapshot: {
        columns: {
          status: "loaded",
          items: [
            {
              name: "tenant_id",
              type: "text",
              nativeType: "text",
              nullable: false,
              isPrimaryKey: true,
              primaryKeyOrdinal: 1,
              primaryKeyRole: "partition",
              isForeignKey: false,
              filterable: true,
              filterOperators: [],
              category: "text",
              valueSemantics: "plain",
            },
            {
              name: "user_id",
              type: "text",
              nativeType: "text",
              nullable: false,
              isPrimaryKey: true,
              primaryKeyOrdinal: 2,
              primaryKeyRole: "sort",
              isForeignKey: false,
              filterable: true,
              filterOperators: [],
              category: "text",
              valueSemantics: "plain",
            },
          ],
        },
        constraints: { status: "loaded", items: [] },
        indexes: { status: "loaded", items: [] },
        triggers: { status: "loaded", items: [] },
      },
    }));
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-ddb", name: "Dynamo", type: "dynamodb" },
      ]),
      isConnected: vi.fn((id: string) => id === "conn-ddb"),
      isConnecting: vi.fn(() => false),
      ensureSchemaScopeLoading: vi.fn(),
      ensureTableDetailLoading,
      getTableDetailState,
      getSchemaSnapshotState: vi.fn(() =>
        loadedState({
          databases: [
            {
              name: "us-east-1",
              schemas: [
                {
                  name: "us-east-1",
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    const roots = await provider.getChildren();
    const categories = await provider.getChildren(roots[0]);
    const tableNode = (await provider.getChildren(categories[0]))[0];
    const sections = await provider.getChildren(tableNode);
    const columnRows = await provider.getChildren(sections[0]);

    expect(columnRows.map((node) => node.description)).toEqual([
      "text - partition key",
      "text - sort key",
    ]);
    expect(columnRows[0]?.tooltip).toBe("tenant_id text\nPartition key");
    expect(columnRows[1]?.tooltip).toBe("user_id text\nSort key");
    expect(columnRows[0]?.iconPath).toMatchObject({
      id: "key",
      color: { id: "charts.yellow" },
    });
    expect(columnRows[1]?.iconPath).toMatchObject({
      id: "key",
      color: { id: "textLink.foreground" },
    });
  });

  it("shows a single table-level loader until all table detail sections are ready", async () => {
    const ensureTableDetailLoading = vi.fn();
    const getTableDetailState = vi.fn(() => loadingTableDetailState());
    const connectionManager = {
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
    };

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

  it("expands views when the resolved policy exposes detail sections", async () => {
    const ensureTableDetailLoading = vi.fn();
    const baseState = loadedTableDetailState();
    const getTableDetailState = vi.fn(() => ({
      ...baseState,
      request: {
        connectionId: "conn-1",
        database: "app_db",
        schema: "app_db",
        table: "active_users",
        objectKind: "view",
      },
      snapshot: {
        ...baseState.snapshot,
        constraints: { status: "loaded", items: [] },
        indexes: { status: "loaded", items: [] },
      },
    }));
    const connectionManager = {
      getConnections: vi.fn(() => [
        { id: "conn-1", name: "Primary", type: "pg" },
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
                  objects: [
                    { name: "active_users", type: "view", columns: [] },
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
        tableSectionOverridesByObjectKind: {
          view: {
            constraints: "not_applicable",
            indexes: "not_applicable",
          },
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const categories = await provider.getChildren(databases[0]);
    const viewNode = (await provider.getChildren(categories[1]))[0];
    const sections = await provider.getChildren(viewNode);
    const columnNodes = await provider.getChildren(sections[0]);

    expect(viewNode?.collapsibleState).toBe(1);
    expect(sections.map((node) => node.label)).toEqual(["Columns", "Triggers"]);
    expect(columnNodes[0]?.id).toBe(
      '["table_detail_column","conn-1","app_db","app_db","id","active_users","columns","id","view"]',
    );
    expect(ensureTableDetailLoading).toHaveBeenCalledWith({
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      table: "active_users",
      objectKind: "view",
    });
    expect(getTableDetailState).toHaveBeenCalledWith({
      connectionId: "conn-1",
      database: "app_db",
      schema: "app_db",
      table: "active_users",
      objectKind: "view",
    });
  });

  it("filters schema category nodes using the driver entity manifest from manager", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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

  it("routes oracle:package routineIdentity objects to Packages category and plain procedures to Procedures", async () => {
    const connectionManager = {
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
              name: "orcl",
              schemas: [
                {
                  name: "HR",
                  objects: [
                    { name: "hire_emp", type: "procedure", columns: [] },
                    {
                      name: "DBMS_OUTPUT",
                      type: "procedure",
                      columns: [],
                      routineIdentity: "oracle:package",
                    },
                    {
                      name: "UTL_FILE",
                      type: "procedure",
                      columns: [],
                      routineIdentity: "oracle:package",
                    },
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const schemaNodes = await provider.getChildren(databases[0]);
    const categories = await provider.getChildren(schemaNodes[0]);

    const proceduresCategory = categories.find(
      (node) => node.label === "Procedures",
    );
    const packagesCategory = categories.find(
      (node) => node.label === "Packages",
    );

    if (!proceduresCategory || !packagesCategory) {
      throw new Error(
        "Expected both Procedures and Packages categories for Oracle",
      );
    }

    const procedureNodes = await provider.getChildren(proceduresCategory);
    const packageNodes = await provider.getChildren(packagesCategory);

    expect(procedureNodes.map((node) => node.label)).toEqual(["hire_emp"]);
    expect(packageNodes.map((node) => node.label)).toEqual([
      "DBMS_OUTPUT",
      "UTL_FILE",
    ]);

    expect(proceduresCategory.description).toBe("(1)");
    expect(packagesCategory.description).toBe("(2)");

    expect(packageNodes[0]).toMatchObject({
      contextValue: "procedure",
      tooltip: expect.stringContaining("Package: DBMS_OUTPUT"),
      iconPath: { id: "package" },
      accessibilityInformation: {
        label: expect.stringContaining("Package: DBMS_OUTPUT"),
      },
    });
    expect(procedureNodes[0]?.tooltip).toContain("Procedure: hire_emp");
  });

  it("does not inject a Packages category for non-Oracle connections", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => [{ id: "conn-pg", name: "PG", type: "pg" }]),
      isConnected: vi.fn((id: string) => id === "conn-pg"),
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
                    { name: "refresh_users", type: "procedure", columns: [] },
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);

    const roots = await provider.getChildren();
    const databases = await provider.getChildren(roots[0]);
    const schemaNodes = await provider.getChildren(databases[0]);
    const categories = await provider.getChildren(schemaNodes[0]);
    const categoryLabels = categories.map((node) => node.label);

    expect(categoryLabels).not.toContain("Packages");
    expect(categoryLabels).toContain("Procedures");
  });

  it("shows only connected connections at root when connected-only mode is active", async () => {
    const connectionManager = {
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
    };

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

  it("refreshes root folders even when connection subtrees are cached", async () => {
    let connections: ConnectionConfig[] = [
      { id: "conn-a", name: "Alpha", type: "sqlite" as const },
    ];
    const connectionManager = {
      getConnections: vi.fn(() => connections),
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    await provider.getChildren();
    const refreshEvents: unknown[] = [];
    provider.onDidChangeTreeData((element) => refreshEvents.push(element));

    connections = [
      ...connections,
      {
        id: "conn-b",
        name: "Beta",
        type: "sqlite",
        folder: "MANUAL_FOLDER_A_20261026",
      },
    ];
    provider.refreshConnectionTree();

    expect(refreshEvents[0]).toBeUndefined();
    expect(refreshEvents).toHaveLength(2);
    expect((await provider.getChildren()).map((node) => node.label)).toEqual([
      "MANUAL_FOLDER_A_20261026",
      "Alpha",
    ]);
  });

  it("restores normal tree with folders when connected-only mode is deactivated", async () => {
    const connectionManager = {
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
    };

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
    const connectionManager = {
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
    };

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

  it("exposes connectedOnlyMode getter reflecting toggle state", async () => {
    const connectionManager = {
      getConnections: vi.fn(() => []),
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
    };

    const { ConnectionProvider } = await import(
      "../../src/extension/providers/connectionProvider"
    );

    const provider = new ConnectionProvider(connectionManager as never);
    expect(provider.connectedOnlyMode).toBe(false);

    provider.toggleConnectedOnly();
    expect(provider.connectedOnlyMode).toBe(true);

    provider.toggleConnectedOnly();
    expect(provider.connectedOnlyMode).toBe(false);
  });
});
