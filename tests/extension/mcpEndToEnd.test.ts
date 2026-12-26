import { rm } from "node:fs/promises";
import { request } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";
import {
  Client,
  StreamableHTTPClientTransport,
} from "@modelcontextprotocol/client";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import type { McpHttpServer } from "../../src/extension/mcp/mcpHttpServer";
import type { McpToolService } from "../../src/extension/mcp/mcpTools";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
import { createProjectTempDir } from "../runtime/tempDirectories";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

const TOKEN = "end-to-end-token-0123456789abcdefghijklmnopqrstuv";
const SECRET_PATH_MARKER = "mcp-e2e-secret-directory-";

interface ToolResponse {
  isError: boolean;
  data: Record<string, unknown>;
  text: string;
}

describe("MCP server end to end against SQLite", () => {
  let directory: string;
  let store: FakeConnectionManagerStore;
  let manager: ConnectionManager;
  let server: McpHttpServer;
  let tools: McpToolService;
  let client: Client;
  const historyBefore: unknown[] = [];

  const exposed: ConnectionConfig = {
    id: "sqlite-exposed",
    name: "Exposed SQLite",
    type: "sqlite",
    folder: "Local",
    mcpAccess: "readOnly",
  };
  const hidden: ConnectionConfig = {
    id: "sqlite-hidden",
    name: "Hidden SQLite",
    type: "sqlite",
  };

  async function call(
    name: string,
    args: Record<string, unknown> = {},
  ): Promise<ToolResponse> {
    const result = (await client.callTool({ name, arguments: args })) as {
      isError?: boolean;
      content: Array<{ type: string; text?: string }>;
    };
    const text = result.content.map((part) => part.text ?? "").join("");
    return {
      isError: result.isError === true,
      data: JSON.parse(text) as Record<string, unknown>,
      text,
    };
  }

  beforeAll(async () => {
    directory = await createProjectTempDir(
      "extension-host",
      SECRET_PATH_MARKER,
    );
    exposed.filePath = join(directory, "exposed.db");
    hidden.filePath = join(directory, "hidden.db");

    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    for (const config of [exposed, hidden]) {
      const seed = new SQLiteDriver(config);
      await seed.connect();
      await seed.query(`
        CREATE TABLE customers (
          id INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          notes TEXT
        );
        CREATE INDEX customers_name ON customers (name);
        CREATE TABLE orders (
          id INTEGER PRIMARY KEY,
          customer_id INTEGER NOT NULL REFERENCES customers (id),
          total REAL
        );
        INSERT INTO customers VALUES
          (1, 'Ada', 'first'), (2, 'Brook', NULL), (3, 'Cy', '${"x".repeat(9000)}');
        INSERT INTO orders VALUES (10, 1, 12.5), (11, 1, 7), (12, 2, 99.25);
        CREATE TABLE inline_desc_key (id INTEGER PRIMARY KEY DESC);
        CREATE TABLE table_desc_key (id INTEGER, PRIMARY KEY (id DESC));
        CREATE TABLE composite_key (id INTEGER, part INTEGER, PRIMARY KEY (id, part));
        CREATE TABLE composite_without_rowid (
          id INTEGER, part INTEGER, PRIMARY KEY (id, part)
        ) WITHOUT ROWID;
      `);
      await seed.disconnect();
    }

    const { ConnectionManager: Manager } = await import(
      "../../src/extension/connectionManager"
    );
    store = new FakeConnectionManagerStore();
    store.setConnections([exposed, hidden]);
    manager = new Manager(createExtensionContextStub() as never, store);
    historyBefore.push(...manager.getHistory());

    const { McpHttpServer: HttpServer } = await import(
      "../../src/extension/mcp/mcpHttpServer"
    );
    const { createRapiDbMcpServer } = await import(
      "../../src/extension/mcp/mcpServer"
    );
    const { McpToolService: Tools } = await import(
      "../../src/extension/mcp/mcpTools"
    );
    tools = new Tools({ connectionManager: manager });
    server = await HttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer: () => createRapiDbMcpServer(tools, "0.0.0-test"),
    });

    client = new Client({ name: "rapidb-e2e", version: "1.0.0" });
    await client.connect(
      new StreamableHTTPClientTransport(new URL(server.url), {
        requestInit: { headers: { Authorization: `Bearer ${TOKEN}` } },
      }),
    );
  });

  afterAll(async () => {
    await client?.close().catch(() => undefined);
    await server?.close();
    await tools?.dispose();
    await manager?.dispose();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  it("announces read-only tools, and execute_write as destructive", async () => {
    const { tools } = await client.listTools();
    expect(tools.map((tool) => tool.name).sort()).toEqual([
      "describe_table",
      "execute_write",
      "list_connections",
      "list_databases",
      "list_objects",
      "list_schemas",
      "read_table",
      "run_query",
    ]);
    for (const tool of tools) {
      expect(tool.annotations).toMatchObject(
        tool.name === "execute_write"
          ? { readOnlyHint: false, destructiveHint: true }
          : { readOnlyHint: true, destructiveHint: false },
      );
    }
  });

  it("lists only the opted-in connection, without its file path", async () => {
    const response = await call("list_connections");
    expect(response.isError).toBe(false);
    expect(response.data.connections).toEqual([
      {
        id: "sqlite-exposed",
        name: "Exposed SQLite",
        type: "sqlite",
        folder: "Local",
        connected: false,
        runQuery: true,
        writes: false,
      },
    ]);
    expect(response.text).not.toContain(SECRET_PATH_MARKER);
    expect(response.text).not.toContain("Hidden");
  });

  it("answers a hidden connection exactly like a missing one", async () => {
    const forHidden = await call("list_databases", {
      connectionId: "sqlite-hidden",
    });
    const forMissing = await call("list_databases", {
      connectionId: "sqlite-absent",
    });
    expect(forHidden.isError).toBe(true);
    expect(forMissing.isError).toBe(true);
    expect(forHidden.data.error).toBe(
      'Connection "sqlite-hidden" was not found or is not enabled for MCP.',
    );
    expect(forMissing.data.error).toBe(
      'Connection "sqlite-absent" was not found or is not enabled for MCP.',
    );
    expect(manager.isConnected("sqlite-hidden")).toBe(false);
  });

  it("browses databases, schemas, objects and table structure", async () => {
    const databases = await call("list_databases", {
      connectionId: exposed.id,
    });
    expect(databases.isError).toBe(false);
    const database = (databases.data.databases as string[])[0];
    expect(typeof database).toBe("string");

    const schemas = await call("list_schemas", {
      connectionId: exposed.id,
      database,
    });
    expect(schemas.isError).toBe(false);
    const schema = (schemas.data.schemas as string[])[0];
    expect(typeof schema).toBe("string");

    const objects = await call("list_objects", {
      connectionId: exposed.id,
      database,
      schema,
    });
    expect(objects.isError).toBe(false);
    expect(objects.data.truncated).toBe(false);
    expect(objects.data.objects).toEqual(
      expect.arrayContaining([
        { name: "customers", type: "table" },
        { name: "orders", type: "table" },
      ]),
    );

    const described = await call("describe_table", {
      connectionId: exposed.id,
      database,
      schema,
      table: "orders",
      includeDdl: true,
    });
    expect(described.isError).toBe(false);
    expect(described.data.columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "id",
          primaryKey: true,
          nullable: false,
        }),
        expect.objectContaining({ name: "customer_id", foreignKey: true }),
      ]),
    );
    expect(described.data.foreignKeys).toEqual([
      expect.objectContaining({
        column: "customer_id",
        referencedTable: "customers",
      }),
    ]);
    expect(String(described.data.ddl)).toContain("CREATE TABLE");
    expect(manager.isConnected(exposed.id)).toBe(false);
    expect(tools.sqliteSessionCount).toBe(1);
  });

  it.each([
    ["inline_desc_key", [true]],
    ["table_desc_key", [false]],
    ["composite_key", [true, true]],
    ["composite_without_rowid", [false, false]],
  ] as const)("reports stored primary-key nullability for %s", async (table, nullable) => {
    const response = await call("describe_table", {
      connectionId: exposed.id,
      database: "main",
      schema: "main",
      table,
    });

    expect(response.isError).toBe(false);
    expect(response.data.columns).toEqual(
      nullable.map((flag, index) =>
        expect.objectContaining({
          name: index === 0 ? "id" : "part",
          primaryKey: true,
          nullable: flag,
        }),
      ),
    );
  });

  it("reads a filtered, sorted table page and marks long values", async () => {
    const databases = await call("list_databases", {
      connectionId: exposed.id,
    });
    const database = (databases.data.databases as string[])[0];
    const schemas = await call("list_schemas", {
      connectionId: exposed.id,
      database,
    });
    const schema = (schemas.data.schemas as string[])[0];

    const page = await call("read_table", {
      connectionId: exposed.id,
      database,
      schema,
      table: "customers",
      sort: { column: "id", direction: "desc" },
      filters: [{ column: "id", operator: "gte", value: "2" }],
      includeTotalCount: true,
    });
    expect(page.isError).toBe(false);
    expect(page.data.columns).toEqual([
      expect.objectContaining({ name: "id" }),
      expect.objectContaining({ name: "name" }),
      expect.objectContaining({ name: "notes" }),
    ]);
    const rows = page.data.rows as unknown[][];
    expect(rows.map((row) => row[1])).toEqual(["Cy", "Brook"]);
    expect(page.data.totalCount).toBe(2);
    expect(page.data.hasMore).toBe(false);
    expect(page.data.truncated).toBe(true);
    expect(String(rows[0][2])).toMatch(
      /…\[truncated: 9000 UTF-16 code units in total\]$/,
    );
    expect(String(rows[0][2]).length).toBeLessThan(9000);

    const unknownSort = await call("read_table", {
      connectionId: exposed.id,
      database,
      schema,
      table: "customers",
      sort: { column: "nope" },
    });
    expect(unknownSort.isError).toBe(true);
  });

  it("runs a read-only query with a row limit and reports truncation", async () => {
    const response = await call("run_query", {
      connectionId: exposed.id,
      query: "SELECT id, total FROM orders ORDER BY id",
      maxRows: 2,
    });
    expect(response.isError).toBe(false);
    expect(response.data.columns).toEqual(["id", "total"]);
    expect(response.data.rows).toEqual([
      [10, 12.5],
      [11, 7],
    ]);
    expect(response.data.truncated).toBe(true);
    expect(response.data.truncationReasons).toEqual([
      expect.stringContaining("row limit of 2"),
    ]);
  });

  it("sends an answer once: one text block, no structured copy and no output schema", async () => {
    const { tools: listed } = await client.listTools();
    for (const tool of listed) {
      expect(tool, tool.name).not.toHaveProperty("outputSchema");
    }
    const body = JSON.stringify({
      jsonrpc: "2.0",
      id: 7,
      method: "tools/call",
      params: {
        name: "read_table",
        arguments: {
          connectionId: exposed.id,
          database: "main",
          schema: "main",
          table: "customers",
        },
      },
    });
    const raw = await new Promise<{ type: string; body: string }>(
      (resolve, reject) => {
        const outgoing = request(
          {
            host: "127.0.0.1",
            port: server.port,
            method: "POST",
            path: "/mcp",
            headers: {
              authorization: `Bearer ${TOKEN}`,
              "content-type": "application/json",
              accept: "application/json, text/event-stream",
              "content-length": String(Buffer.byteLength(body)),
            },
          },
          (response) => {
            const chunks: Buffer[] = [];
            response.on("data", (chunk: Buffer) => chunks.push(chunk));
            response.on("end", () =>
              resolve({
                type: String(response.headers["content-type"] ?? ""),
                body: Buffer.concat(chunks).toString("utf8"),
              }),
            );
            response.on("error", reject);
          },
        );
        outgoing.on("error", reject);
        outgoing.end(body);
      },
    );
    const json = raw.type.includes("text/event-stream")
      ? raw.body
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice("data:".length).trim())
          .join("")
      : raw.body;
    const result = (
      JSON.parse(json) as {
        result: { content: Array<{ type: string; text: string }> };
      }
    ).result;
    expect(Object.keys(result)).toEqual(["content"]);
    expect(result.content).toHaveLength(1);
    expect(result.content[0].type).toBe("text");
    const text = result.content[0].text;
    expect(JSON.parse(text)).toMatchObject({ table: "customers", rowCount: 3 });
    console.info(
      `[mcp-wire] read_table customers: text ${Buffer.byteLength(text)} bytes, HTTP body ${Buffer.byteLength(raw.body)} bytes (${raw.type})`,
    );
  });

  it("refuses writes and never says where the file is", async () => {
    for (const query of [
      "DELETE FROM orders",
      "INSERT INTO orders VALUES (99, 1, 1)",
      "UPDATE orders SET total = 0 RETURNING id",
      "CREATE TABLE created_by_agent (id)",
      "SELECT 1; DROP TABLE orders",
      "PRAGMA query_only = OFF",
      "ATTACH DATABASE ':memory:' AS other",
      "PRAGMA database_list",
      "SELECT file FROM pragma_database_list",
    ]) {
      const response = await call("run_query", {
        connectionId: exposed.id,
        query,
      });
      expect(response.isError, query).toBe(true);
      expect(response.text, query).not.toContain(SECRET_PATH_MARKER);
    }

    const count = await call("run_query", {
      connectionId: exposed.id,
      query: "SELECT count(*) AS n FROM orders",
    });
    expect(count.data.rows).toEqual([[3]]);
  });

  it("works next to the session the user opens, and sees what it commits", async () => {
    await manager.connectTo(exposed.id, "explicit");
    const driver = manager.getDriver(exposed.id);
    if (!driver) throw new Error("expected the user's SQLite session");

    const written = await driver.query("INSERT INTO orders VALUES (97, 2, 5)");
    expect(written.error).toBeUndefined();
    expect(written.affectedRows).toBe(1);
    await driver.query("CREATE TEMP TABLE user_scratch (v TEXT)");

    const count = await call("run_query", {
      connectionId: exposed.id,
      query: "SELECT count(*) AS n FROM orders",
    });
    expect(count.data.rows).toEqual([[4]]);
    const scratch = await call("run_query", {
      connectionId: exposed.id,
      query: "SELECT * FROM user_scratch",
    });
    expect(scratch.isError).toBe(true);
    expect(String(scratch.data.error)).toContain("no such table");
    expect((await call("list_connections")).data.connections).toEqual([
      expect.objectContaining({ id: exposed.id, connected: true }),
    ]);
  });

  it("returns database errors without the file path and keeps history clean", async () => {
    const response = await call("run_query", {
      connectionId: exposed.id,
      query: "SELECT * FROM no_such_table",
    });
    expect(response.isError).toBe(true);
    expect(String(response.data.error)).toContain("no_such_table");
    expect(response.text).not.toContain(SECRET_PATH_MARKER);
    expect(historyBefore).toEqual([]);
    expect(manager.getHistory()).toEqual([]);
  });

  it("bounds a database error once, including its original-length marker", async () => {
    const name = "x".repeat(3000);
    const response = await call("run_query", {
      connectionId: exposed.id,
      query: `SELECT * FROM ${name}`,
    });
    expect(response.isError).toBe(true);
    expect(response.data.error).toHaveLength(2000);
    expect(response.data.error).toMatch(
      /…\[truncated: 3015 UTF-16 code units in total\]$/,
    );
  });

  it("bounds SDK validation output and refuses values on null operators", async () => {
    const target = {
      connectionId: exposed.id,
      database: "main",
      schema: "main",
      table: "customers",
    };
    const invalid = (await client.callTool({
      name: "read_table",
      arguments: { ...target, columns: Array.from({ length: 3000 }, () => 9) },
    })) as { isError?: boolean; content: Array<{ text?: string }> };
    expect(invalid.isError).toBe(true);
    const text = invalid.content[0]?.text ?? "";
    expect(text.length).toBeLessThanOrEqual(2000);
    expect(text).toContain("and 2994 more issues");
    expect(text).not.toContain("columns.6:");
    for (const operator of ["is_null", "is_not_null"]) {
      const refused = await call("read_table", {
        ...target,
        filters: [{ column: "name", operator, value: "must not be ignored" }],
      });
      expect(refused.data.error).toBe(
        `Filter on "name": "${operator}" takes no "value"; omit it.`,
      );
    }
  });

  it("hides and shows a connection without dropping the user's session", async () => {
    const driver = manager.getDriver(exposed.id);
    expect(driver?.isConnected()).toBe(true);
    expect(tools.sqliteSessionCount).toBe(1);
    const disconnects: string[] = [];
    const subscription = manager.onDidDisconnect((id) => disconnects.push(id));
    try {
      await manager.saveConnection({ ...exposed, mcpAccess: "none" });

      expect((await call("list_connections")).data.connections).toEqual([]);
      const hiddenNow = await call("run_query", {
        connectionId: exposed.id,
        query: "SELECT 1",
      });
      expect(hiddenNow.isError).toBe(true);
      expect(hiddenNow.data.error).toBe(
        'Connection "sqlite-exposed" was not found or is not enabled for MCP.',
      );
      await vi.waitFor(() => expect(tools.sqliteSessionCount).toBe(0));
      expect(manager.getDriver(exposed.id)).toBe(driver);
      expect(driver?.isConnected()).toBe(true);

      await manager.saveConnection({ ...exposed, mcpAccess: "readOnly" });

      const visibleAgain = await call("run_query", {
        connectionId: exposed.id,
        query: "SELECT 1 AS one",
      });
      expect(visibleAgain.data.rows).toEqual([[1]]);
      expect(tools.sqliteSessionCount).toBe(1);
      expect(manager.getDriver(exposed.id)).toBe(driver);
      expect(disconnects).toEqual([]);
    } finally {
      subscription.dispose();
    }
  });

  it("closes its process when the user disconnects, and opens one again on demand", async () => {
    await manager.disconnectFrom(exposed.id);

    await vi.waitFor(() => expect(tools.sqliteSessionCount).toBe(0));
    const again = await call("run_query", {
      connectionId: exposed.id,
      query: "SELECT count(*) FROM customers",
    });
    expect(again.data.rows).toEqual([[3]]);
    expect(manager.isConnected(exposed.id)).toBe(false);
  });

  it("ends a call when its client goes away", async () => {
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    try {
      const body = JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: {
          name: "run_query",
          arguments: {
            connectionId: exposed.id,
            query:
              "WITH RECURSIVE counter(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM counter WHERE x < 20000000) SELECT count(*) FROM counter",
          },
        },
      });
      const outgoing = request({
        host: "127.0.0.1",
        port: server.port,
        method: "POST",
        path: "/mcp",
        headers: {
          authorization: `Bearer ${TOKEN}`,
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "content-length": String(Buffer.byteLength(body)),
        },
      });
      outgoing.on("error", () => undefined);
      outgoing.end(body);
      await new Promise((resolve) => setTimeout(resolve, 150));
      const startedAt = Date.now();

      outgoing.destroy();

      await vi.waitFor(
        () =>
          expect(logs.map((record) => record.message)).toContainEqual(
            expect.stringMatching(
              /^MCP run_query on "Exposed SQLite": failed after \d+ ms: cancelled by the client$/,
            ),
          ),
        { timeout: 5_000 },
      );
      expect(Date.now() - startedAt).toBeLessThan(1_500);
    } finally {
      restore();
    }
  });

  it("rejects a client without the token", async () => {
    const anonymous = new Client({ name: "anonymous", version: "1.0.0" });
    await expect(
      anonymous.connect(new StreamableHTTPClientTransport(new URL(server.url))),
    ).rejects.toThrow();
    await anonymous.close().catch(() => undefined);
  });
});

describe("MCP writes end to end against a SQLite file", () => {
  let directory: string;
  let store: FakeConnectionManagerStore;
  let manager: ConnectionManager;
  let server: McpHttpServer;
  let tools: McpToolService;
  let client: Client;
  let setConfirmation: (
    confirm: ((request: { statement: string }) => Promise<boolean>) | undefined,
  ) => void;

  const writable: ConnectionConfig = {
    id: "sqlite-writable",
    name: "Writable SQLite",
    type: "sqlite",
    mcpAccess: "readWrite",
  };

  async function call(
    name: string,
    args: Record<string, unknown>,
  ): Promise<ToolResponse> {
    const result = (await client.callTool({ name, arguments: args })) as {
      isError?: boolean;
      content: Array<{ type: string; text?: string }>;
    };
    const text = result.content.map((part) => part.text ?? "").join("");
    return {
      isError: result.isError === true,
      data: JSON.parse(text) as Record<string, unknown>,
      text,
    };
  }

  async function rows(sql: string): Promise<unknown[]> {
    const Database = createRequire(import.meta.url)("better-sqlite3") as new (
      filePath: string,
      options?: { readonly?: boolean; fileMustExist?: boolean },
    ) => { prepare(sql: string): { all(): unknown[] }; close(): void };
    const native = new Database(writable.filePath as string, {
      readonly: true,
      fileMustExist: true,
    });
    try {
      return native.prepare(sql).all();
    } finally {
      native.close();
    }
  }

  beforeAll(async () => {
    directory = await createProjectTempDir(
      "extension-host",
      SECRET_PATH_MARKER,
    );
    writable.filePath = join(directory, "writable.db");
    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    const seed = new SQLiteDriver(writable);
    await seed.connect();
    await seed.query(
      "PRAGMA journal_mode = WAL; CREATE TABLE ledger (id INTEGER PRIMARY KEY, note TEXT NOT NULL); INSERT INTO ledger VALUES (1, 'seed');",
    );
    await seed.disconnect();

    const { ConnectionManager: Manager } = await import(
      "../../src/extension/connectionManager"
    );
    store = new FakeConnectionManagerStore();
    store.setConnections([writable]);
    manager = new Manager(createExtensionContextStub() as never, store);

    const { McpHttpServer: HttpServer } = await import(
      "../../src/extension/mcp/mcpHttpServer"
    );
    const { createRapiDbMcpServer } = await import(
      "../../src/extension/mcp/mcpServer"
    );
    const { McpToolService: Tools } = await import(
      "../../src/extension/mcp/mcpTools"
    );
    const confirmation = await import(
      "../../src/extension/mcp/mcpWriteConfirmation"
    );
    setConfirmation = (confirm) =>
      confirmation.setMcpWriteConfirmation(confirm);
    tools = new Tools({ connectionManager: manager });
    server = await HttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer: (request) =>
        createRapiDbMcpServer(tools, "0.0.0-test", {
          isCurrent: () => request.isStillAuthorized(),
        }),
    });
    client = new Client({ name: "rapidb-e2e-writes", version: "1.0.0" });
    await client.connect(
      new StreamableHTTPClientTransport(new URL(server.url), {
        requestInit: { headers: { Authorization: `Bearer ${TOKEN}` } },
      }),
    );
  });

  afterAll(async () => {
    setConfirmation?.(undefined);
    await client?.close().catch(() => undefined);
    await server?.close();
    await tools?.dispose();
    await manager?.dispose();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  it("ends the process of a cancelled read, and other reads still get their answers", async () => {
    const endless =
      "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s) SELECT count(*) FROM s WHERE i<0";
    const processOf = () =>
      (
        tools as unknown as {
          sqliteSessions: {
            sessions: Map<
              string,
              {
                driver: {
                  worker: {
                    child?: { pid: number };
                    active?: { request: { args: unknown[] } };
                  };
                };
              }
            >;
          };
        }
      ).sqliteSessions.sessions.get(writable.id)?.driver.worker;
    const cancelRunning = async (client: AbortController) => {
      const pid = await vi.waitFor(() => {
        const worker = processOf();
        expect(worker?.active?.request.args[0]).toContain("RECURSIVE");
        return worker?.child?.pid as number;
      });
      client.abort();
      return pid;
    };
    const expectGone = (pid: number) =>
      vi.waitFor(() => expect(() => process.kill(pid, 0)).toThrow());
    const query = (sql: string, signal?: AbortSignal) =>
      tools.runQuery({ connectionId: writable.id, query: sql }, signal);
    const startedAt = Date.now();

    const first = new AbortController();
    const cancelled = query(endless, first.signal);
    const queued = [
      query("SELECT count(*) FROM ledger"),
      tools.readTable({
        connectionId: writable.id,
        database: "main",
        schema: "main",
        table: "ledger",
        includeTotalCount: true,
      }),
    ];
    const firstPid = await cancelRunning(first);

    expect((await cancelled).text).toContain("cancelled");
    for (const outcome of await Promise.all(queued)) {
      expect(outcome).toMatchObject({ isError: false });
    }
    await expectGone(firstPid);

    const alone = new AbortController();
    const second = query(endless, alone.signal);
    const secondPid = await cancelRunning(alone);
    expect((await second).isError).toBe(true);
    expect(await query("SELECT 1")).toMatchObject({ isError: false });
    await expectGone(secondPid);
    expect(Date.now() - startedAt).toBeLessThan(2_500);

    const lastPid = processOf()?.child?.pid as number;
    await tools.closeSessions();
    await expectGone(lastPid);
  });

  it("runs an approved write once in its own session, after MCP's reader lets go", async () => {
    const before = await call("run_query", {
      connectionId: writable.id,
      query: "SELECT count(*) FROM ledger",
    });
    expect(before.data.rows).toEqual([[1]]);
    expect(tools.sqliteSessionCount).toBe(1);
    const shown: string[] = [];
    setConfirmation(async (request) => {
      shown.push(request.statement);
      return true;
    });
    const statement = "INSERT INTO ledger (id, note) VALUES (2, 'approved')";

    const response = await call("execute_write", {
      connectionId: writable.id,
      statement,
      reason: "Record the approval.",
    });

    expect(response.isError).toBe(false);
    expect(response.data).toMatchObject({
      outcome: "applied",
      affectedRows: 1,
    });
    expect(response.text).not.toContain(SECRET_PATH_MARKER);
    expect(shown).toEqual([statement]);
    expect(await rows("SELECT id, note FROM ledger ORDER BY id")).toEqual([
      { id: 1, note: "seed" },
      { id: 2, note: "approved" },
    ]);
    expect(manager.isConnected(writable.id)).toBe(false);
    expect(tools.sqliteSessionCount).toBe(0);
    expect(manager.getHistory()).toEqual([
      expect.objectContaining({ connectionId: writable.id, sql: statement }),
    ]);
    const after = await call("run_query", {
      connectionId: writable.id,
      query: "SELECT count(*) FROM ledger",
    });
    expect(after.data.rows).toEqual([[2]]);
  });

  it("refreshes the explorer's schema after a DDL write", async () => {
    setConfirmation(async () => true);
    const refreshed: Array<string | undefined> = [];
    const subscription = manager.onDidRefreshSchemas((id) =>
      refreshed.push(id),
    );
    try {
      const response = await call("execute_write", {
        connectionId: writable.id,
        statement: "CREATE TABLE created_by_agent (id INTEGER)",
      });

      expect(response.data).toMatchObject({
        outcome: "applied",
        schemaRefreshed: true,
      });
      expect(refreshed).toContain(writable.id);
      expect(
        await rows(
          "SELECT name FROM sqlite_master WHERE name = 'created_by_agent'",
        ),
      ).toHaveLength(1);
    } finally {
      subscription.dispose();
    }
  });

  it("changes nothing when the user cancels", async () => {
    setConfirmation(async () => false);
    const before = await rows("SELECT * FROM ledger ORDER BY id");
    const history = manager.getHistory().length;

    const response = await call("execute_write", {
      connectionId: writable.id,
      statement: "DELETE FROM ledger",
    });

    expect(response.isError).toBe(true);
    expect(response.data.error).toBe(
      "The user did not confirm the write. Nothing ran.",
    );
    expect(await rows("SELECT * FROM ledger ORDER BY id")).toEqual(before);
    expect(manager.getHistory()).toHaveLength(history);
  });

  it("runs nothing when the client goes away while the dialog is open and the user then approves", async () => {
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    let approve!: (run: boolean) => void;
    const asked = new Promise<void>((resolve) => {
      setConfirmation(
        () =>
          new Promise<boolean>((answer) => {
            approve = answer;
            resolve();
          }),
      );
    });
    const before = await rows("SELECT * FROM ledger ORDER BY id");
    const history = manager.getHistory().length;
    try {
      const body = JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: {
          name: "execute_write",
          arguments: {
            connectionId: writable.id,
            statement: "DELETE FROM ledger",
          },
        },
      });
      const outgoing = request({
        host: "127.0.0.1",
        port: server.port,
        method: "POST",
        path: "/mcp",
        headers: {
          authorization: `Bearer ${TOKEN}`,
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "content-length": String(Buffer.byteLength(body)),
        },
      });
      outgoing.on("error", () => undefined);
      outgoing.end(body);
      await asked;

      outgoing.destroy();
      await vi.waitFor(
        () =>
          expect(logs.map((record) => record.message)).toContainEqual(
            expect.stringMatching(
              /^MCP execute_write on "Writable SQLite": not run after \d+ ms: cancelled by the client while the confirmation was open$/,
            ),
          ),
        { timeout: 5_000 },
      );
      approve(true);
      await new Promise((resolve) => setTimeout(resolve, 200));

      expect(await rows("SELECT * FROM ledger ORDER BY id")).toEqual(before);
      expect(manager.getHistory()).toHaveLength(history);
    } finally {
      restore();
    }
  });

  it("folds the WAL into the file when the user disconnects", async () => {
    await manager.connectTo(writable.id, "explicit");
    await manager.disconnectFrom(writable.id);

    const { stat } = await import("node:fs/promises");
    await expect(stat(`${writable.filePath}-wal`)).rejects.toMatchObject({
      code: "ENOENT",
    });
    expect(await rows("SELECT count(*) AS n FROM ledger")).toEqual([{ n: 2 }]);
  });
});
