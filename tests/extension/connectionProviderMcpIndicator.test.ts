import { describe, expect, it, vi } from "vitest";

vi.mock("vscode", () => {
  class EventEmitter<T> {
    private readonly listeners = new Set<(value: T) => void>();

    readonly event = (listener: (value: T) => void) => {
      this.listeners.add(listener);
      return { dispose: () => this.listeners.delete(listener) };
    };

    fire(value: T): void {
      for (const listener of this.listeners) listener(value);
    }
  }

  return {
    EventEmitter,
    ThemeIcon: class ThemeIcon {
      constructor(readonly id: string) {}
    },
    ThemeColor: class ThemeColor {
      constructor(readonly id: string) {}
    },
    TreeItem: class TreeItem {
      constructor(
        public label: string,
        public collapsibleState?: number,
      ) {}
    },
    TreeItemCollapsibleState: { None: 0, Collapsed: 1, Expanded: 2 },
    DataTransferItem: class DataTransferItem {
      constructor(readonly value: string) {}
    },
    MarkdownString: class MarkdownString {
      constructor(readonly value: string) {}
    },
    commands: { executeCommand: vi.fn() },
  };
});

type Exposure = "answers" | "refuses" | "cannot say";

// The provider asks the manager, as the MCP server does; "refuses" is a
// manager whose connections come from workspace settings.
async function connectionNode(
  config: Record<string, unknown>,
  exposure: Exposure = "answers",
) {
  const connectionManager = {
    ...(exposure === "cannot say"
      ? {}
      : {
          isConnectionExposedToMcp: (connection: { mcpAccess?: unknown }) =>
            exposure === "answers" &&
            (connection.mcpAccess === "readOnly" ||
              connection.mcpAccess === "readWrite"),
          isConnectionWritableByMcp: (connection: {
            mcpAccess?: unknown;
            readOnly?: boolean;
          }) =>
            exposure === "answers" &&
            connection.mcpAccess === "readWrite" &&
            connection.readOnly !== true,
        }),
    getConnections: vi.fn(() => [config]),
    getConnection: vi.fn(() => config),
    isConnected: vi.fn(() => false),
    isConnecting: vi.fn(() => false),
    ensureSchemaScopeLoading: vi.fn(),
    getSchemaSnapshotState: vi.fn(() => ({
      snapshot: { databases: [] },
      status: "loaded",
      isPartial: false,
    })),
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
  const [node] = await provider.getChildren();
  return {
    description: node?.description,
    tooltip: (node?.tooltip as { value: string }).value,
  };
}

const postgres = {
  id: "pg-1",
  name: "Orders",
  type: "pg",
  host: "db.example.com",
  port: 5432,
  database: "orders",
  username: "reader",
};
const sqlite = {
  id: "sqlite-1",
  name: "Local",
  type: "sqlite",
  filePath: "/data/app.db",
};

describe("explorer MCP indicator", () => {
  it.each([
    ["PostgreSQL", postgres, "pg"],
    ["SQLite", sqlite, "sqlite"],
  ])("marks a %s connection that is exposed to MCP", async (_label, config, type) => {
    const node = await connectionNode({ ...config, mcpAccess: "readOnly" });

    expect(node.description).toBe(`${type} · MCP`);
    expect(node.tooltip).toContain("MCP: `read-only`");
    expect(node.tooltip.endsWith("MCP: `read-only`")).toBe(true);
  });

  it.each([
    ["PostgreSQL", postgres, "pg"],
    ["SQLite", sqlite, "sqlite"],
  ])("marks a %s connection that accepts MCP writes", async (_label, config, type) => {
    const node = await connectionNode({ ...config, mcpAccess: "readWrite" });

    expect(node.description).toBe(`${type} · MCP rw`);
    expect(node.tooltip.endsWith("MCP: `read-write`")).toBe(true);
  });

  it("marks a read-only connection that asks for MCP writes as read-only", async () => {
    const node = await connectionNode({
      ...postgres,
      readOnly: true,
      mcpAccess: "readWrite",
    });

    expect(node.description).toBe("pg · MCP");
    expect(node.tooltip.endsWith("MCP: `read-only`")).toBe(true);
    expect(node.tooltip).not.toContain("read-write");
  });

  it.each([
    ["no setting", {}],
    ["none", { mcpAccess: "none" }],
    ["a value this version does not know", { mcpAccess: "readWriteAll" }],
  ])("leaves a connection with %s unmarked", async (_label, access) => {
    for (const config of [postgres, sqlite]) {
      const node = await connectionNode({ ...config, ...access });

      expect(node.description).toBe(config.type);
      expect(node.tooltip).not.toContain("MCP");
    }
  });

  it.each([
    ["refuses", "readOnly"],
    ["cannot say", "readOnly"],
    ["refuses", "readWrite"],
    ["cannot say", "readWrite"],
  ] as const)("does not mark an opted-in connection when the manager %s (%s)", async (exposure, mcpAccess) => {
    const node = await connectionNode({ ...postgres, mcpAccess }, exposure);

    expect(node.description).toBe("pg");
    expect(node.tooltip).not.toContain("MCP");
  });

  it("keeps the read-only access line of SQLite separate from the MCP line", async () => {
    const node = await connectionNode({
      ...sqlite,
      readOnly: false,
      mcpAccess: "readOnly",
    });

    expect(node.tooltip).toContain("Access: `read-write`");
    expect(node.tooltip).toContain("MCP: `read-only`");
  });
});
