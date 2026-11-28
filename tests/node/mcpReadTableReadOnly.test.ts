import { describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  type ColumnTypeMeta,
  DEFAULT_DRIVER_ENTITY_MANIFEST,
  type IDBDriver,
} from "../../src/extension/dbDrivers/types";
import { MCP_LIMITS } from "../../src/extension/mcp/mcpLimits";
import {
  type McpConnectionManager,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import { TableReadService } from "../../src/extension/table/tableReadService";

vi.mock("vscode", () => ({}));

const COLUMNS: ColumnTypeMeta[] = [
  {
    name: "id",
    type: "integer",
    nativeType: "integer",
    category: "integer",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    isForeignKey: false,
    filterable: true,
    filterOperators: ["eq"],
    valueSemantics: "plain",
  },
];

// A SQL driver the table reader reads through with plain queries, as it
// does for PostgreSQL, SQL Server and Oracle.
function sqlDriver() {
  const query = vi.fn(async (sql: string, ..._rest: unknown[]) =>
    sql.startsWith("SELECT COUNT")
      ? {
          columns: ["cnt"],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
          executionTimeMs: 1,
        }
      : {
          columns: ["id"],
          rows: [{ __col_0: 7 }],
          rowCount: 1,
          executionTimeMs: 1,
        },
  );
  const driver = {
    query,
    isConnected: () => true,
    listDatabases: async () => [{ name: "app", schemas: [] }],
    listSchemas: async (database: string) => [{ name: database }],
    describeColumns: vi.fn(async () => COLUMNS),
    qualifiedTableName: () => '"s"."t"',
    buildOrderByDefault: () => 'ORDER BY "id"',
    buildPagination: (offset: number, limit: number) => ({
      sql: "LIMIT ? OFFSET ?",
      params: [limit, offset],
    }),
    quoteIdentifier: (name: string) => `"${name}"`,
    formatOutputValue: (value: unknown) => value,
  };
  return { driver, query };
}

const queryOptions = (query: ReturnType<typeof sqlDriver>["query"]) =>
  query.mock.calls.map((call) => call[2] as Record<string, unknown>);

describe("read-only reads of MCP's read_table", () => {
  it("the table reader reads pages and counts in a read-only transaction only when asked to", async () => {
    for (const readOnly of [true, false]) {
      const { driver, query } = sqlDriver();
      const reader = new TableReadService(
        {
          getConnection: () => ({ id: "c1" }),
          getDriver: () => driver,
        } as never,
        readOnly ? { readOnly: true } : undefined,
      );

      await reader.getPage("c1", "app", "s", "t", 1, 10, [], null, false);

      expect(query).toHaveBeenCalledTimes(2);
      for (const options of queryOptions(query)) {
        if (readOnly) expect(options).toMatchObject({ readOnly: true });
        else expect(options).not.toHaveProperty("readOnly");
      }
    }
  });

  it("passes the request on to a driver that reads its own pages", async () => {
    const readTablePage = vi.fn(async () => ({
      columns: COLUMNS,
      rows: [],
      totalCount: 0,
    }));
    const reader = new TableReadService(
      {
        getConnection: () => ({ id: "c1", type: "mysql" }),
        getDriver: () => ({ readTablePage }),
      } as never,
      { readOnly: true },
    );

    await reader.getPage("c1", "app", "app", "t", 1, 10, [], null, true);

    expect(readTablePage).toHaveBeenCalledWith(
      expect.objectContaining({ readOnly: true }),
    );
  });

  it.each([
    ["pg", true],
    ["mysql", true],
    // Their drivers refuse or ignore a read-only query; see usage notes.
    ["mssql", false],
    ["oracle", false],
  ] as const)("read_table on %s reads in a read-only transaction: %s", async (type, readOnly) => {
    const { driver, query } = sqlDriver();
    const connection: ConnectionConfig = {
      id: `${type}-1`,
      name: `${type} connection`,
      type,
      host: "db.internal.example",
      database: "app",
      mcpAccess: "readOnly",
    };
    const manager = {
      getConnections: () => [connection],
      getConnection: () => connection,
      isConnectionExposedToMcp: () => true,
      isConnected: () => true,
      connectTo: async () => undefined,
      getDriver: () => driver as unknown as IDBDriver,
      getDriverForQuery: async () => driver as unknown as IDBDriver,
      getQueryTargetSessionKey: () => "key",
      getAutomaticReconnectBlockReason: () => undefined,
      getDriverCapabilities: () => ({ tabularRead: "sql" as const }),
      getDriverEntityManifest: () => DEFAULT_DRIVER_ENTITY_MANIFEST,
      getConnectionDiagnosticContext: () => connection,
      addToHistory: async () => undefined,
      refreshSchemaCache: () => undefined,
    } satisfies McpConnectionManager;
    const tools = new McpToolService({
      connectionManager: manager,
      limits: MCP_LIMITS,
      connectNeedsUser: () => undefined,
    });

    const outcome = await tools.readTable({
      connectionId: connection.id,
      database: "app",
      schema: type === "mysql" ? "app" : "s",
      table: "t",
      includeTotalCount: true,
    });

    expect(outcome.isError, outcome.text).toBe(false);
    expect(query).toHaveBeenCalledTimes(2);
    for (const options of queryOptions(query)) {
      if (readOnly) expect(options).toMatchObject({ readOnly: true });
      else expect(options).not.toHaveProperty("readOnly");
    }
    const marker = "private-count-engine-message";
    const consoleError = vi
      .spyOn(console, "error")
      .mockImplementation(() => undefined);
    try {
      const original = query.getMockImplementation();
      if (!original) throw new Error("Missing query mock");
      query.mockImplementation((sql, ...args) =>
        sql.startsWith("SELECT COUNT")
          ? Promise.reject(new Error(marker))
          : original(sql, ...args),
      );
      const fallback = await tools.readTable({
        connectionId: connection.id,
        database: "app",
        schema: type === "mysql" ? "app" : "s",
        table: "t",
        includeTotalCount: true,
      });
      expect(fallback.isError).toBe(false);
      expect(consoleError).toHaveBeenCalledWith(
        expect.stringContaining("COUNT query failed"),
        "COUNT_FAILED",
      );
      expect(JSON.stringify(consoleError.mock.calls)).not.toContain(marker);
      expect(fallback.text).not.toContain(marker);
    } finally {
      consoleError.mockRestore();
    }
  });
});
