import { rm } from "node:fs/promises";
import { join } from "node:path";
import {
  Client,
  StreamableHTTPClientTransport,
} from "@modelcontextprotocol/client";
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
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

const TOKEN = "cancellation-token-0123456789abcdefghijklmnopqrstuv";
const SLOW_QUERY =
  "WITH RECURSIVE counter(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM counter WHERE x < 20000000) SELECT count(*) FROM counter";

describe("MCP calls end when the client gives up on them", () => {
  let directory: string;
  let manager: ConnectionManager;
  let server: McpHttpServer;
  let tools: McpToolService;
  let createTools: () => McpToolService;
  const clients: Client[] = [];

  const sqlite: ConnectionConfig = {
    id: "sqlite-cancel",
    name: "Cancel SQLite",
    type: "sqlite",
    mcpAccess: "readOnly",
  };

  async function connect(
    versionNegotiation?: "legacy" | { pin: string },
  ): Promise<Client> {
    const client = new Client(
      { name: "rapidb-cancel", version: "1.0.0" },
      versionNegotiation === undefined || versionNegotiation === "legacy"
        ? {}
        : { versionNegotiation: { mode: versionNegotiation } },
    );
    await client.connect(
      new StreamableHTTPClientTransport(new URL(server.url), {
        requestInit: { headers: { Authorization: `Bearer ${TOKEN}` } },
      }),
    );
    clients.push(client);
    return client;
  }

  async function expectCancelledSoon(
    client: Client,
    args: { name: string; arguments: Record<string, unknown> },
  ): Promise<void> {
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    try {
      const startedAt = Date.now();
      await expect(client.callTool(args, { timeout: 300 })).rejects.toThrow();
      await vi.waitFor(
        () =>
          expect(logs.map((record) => record.message)).toContainEqual(
            expect.stringMatching(/: cancelled by the client$/),
          ),
        { timeout: 5_000 },
      );
      // Long before the statement would have finished or timed out.
      expect(Date.now() - startedAt).toBeLessThan(2_000);
    } finally {
      restore();
    }
  }

  beforeAll(async () => {
    directory = await createProjectTempDir("extension-host", "mcp-cancel-");
    sqlite.filePath = join(directory, "cancel.db");
    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    const seed = new SQLiteDriver(sqlite);
    await seed.connect();
    await seed.query(
      `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); CREATE VIEW slow_view AS ${SLOW_QUERY};`,
    );
    await seed.disconnect();

    const { ConnectionManager: Manager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([sqlite]);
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
    createTools = () => new Tools({ connectionManager: manager });
    server = await HttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer: (request) =>
        createRapiDbMcpServer(tools, "0.0.0-test", {
          isCurrent: () => request.isStillAuthorized(),
        }),
    });
  });

  // Each client numbers its requests from the start, and a cancellation is
  // ignored for an id another call used in the last minute: every test gets
  // a tool service of its own.
  beforeEach(() => {
    tools = createTools();
  });

  afterEach(async () => {
    for (const client of clients.splice(0)) {
      await client.close().catch(() => undefined);
    }
    await tools?.dispose();
  });

  afterAll(async () => {
    await server?.close();
    await manager?.dispose();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  it("cancels a 2025-era call whose client times out and sends notifications/cancelled", async () => {
    await expectCancelledSoon(await connect("legacy"), {
      name: "run_query",
      arguments: { connectionId: sqlite.id, query: SLOW_QUERY },
    });
  });

  it("cancels a 2025-era read_table whose client times out", async () => {
    await expectCancelledSoon(await connect("legacy"), {
      name: "read_table",
      arguments: {
        connectionId: sqlite.id,
        database: "main",
        schema: "main",
        table: "slow_view",
      },
    });
  });

  it("cancels a 2026-era call whose client times out and drops its stream", async () => {
    await expectCancelledSoon(await connect({ pin: "2026-07-28" }), {
      name: "run_query",
      arguments: { connectionId: sqlite.id, query: SLOW_QUERY },
    });
  });

  it("leaves a call alone when two clients have one with the cancelled id in flight", async () => {
    const [first, second] = [await connect("legacy"), await connect("legacy")];
    // Both clients are at the same request id: neither cancellation may end
    // the other client's call, so both run to their own answer.
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    try {
      const args = {
        name: "run_query",
        arguments: { connectionId: sqlite.id, query: SLOW_QUERY },
      };
      const outcomes = await Promise.allSettled([
        first.callTool(args, { timeout: 300 }),
        second.callTool(args),
      ]);
      expect(outcomes[0].status).toBe("rejected");
      expect(outcomes[1]).toMatchObject({ status: "fulfilled" });
      expect(
        logs.filter((record) =>
          record.message.endsWith("cancelled by the client"),
        ),
      ).toEqual([]);
    } finally {
      restore();
    }
  }, 30_000);
});

describe("MCP writes end when the client gives up during the review", () => {
  let directory: string;
  let manager: ConnectionManager;
  let server: McpHttpServer;
  let tools: McpToolService;
  let client: Client;
  let setConfirmation: (
    confirm:
      | ((
          request: { statement: string },
          signal?: AbortSignal,
        ) => Promise<boolean>)
      | undefined,
  ) => void;

  const writable: ConnectionConfig = {
    id: "sqlite-cancel-write",
    name: "Cancel Write SQLite",
    type: "sqlite",
    mcpAccess: "readWrite",
  };

  beforeAll(async () => {
    directory = await createProjectTempDir("extension-host", "mcp-cancel-");
    writable.filePath = join(directory, "write.db");
    const { SQLiteDriver } = await import(
      "../../src/extension/dbDrivers/sqlite"
    );
    const seed = new SQLiteDriver(writable);
    await seed.connect();
    await seed.query("CREATE TABLE ledger (id INTEGER PRIMARY KEY);");
    await seed.disconnect();
    const { ConnectionManager: Manager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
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
      confirmation.setMcpWriteConfirmation(confirm as never);
    tools = new Tools({ connectionManager: manager });
    server = await HttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer: (request) =>
        createRapiDbMcpServer(tools, "0.0.0-test", {
          isCurrent: () => request.isStillAuthorized(),
        }),
    });
    client = new Client({ name: "rapidb-cancel-writes", version: "1.0.0" });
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

  it("closes the review when a 2025-era client times out, so the next write is asked", async () => {
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    let reviewSignal: AbortSignal | undefined;
    setConfirmation(
      (_request, signal) =>
        new Promise<boolean>((answer) => {
          reviewSignal = signal;
          // Closed by RapiDB, as the editor's review is.
          signal?.addEventListener("abort", () => answer(false), {
            once: true,
          });
        }),
    );
    try {
      await expect(
        client.callTool(
          {
            name: "execute_write",
            arguments: {
              connectionId: writable.id,
              statement: "INSERT INTO ledger VALUES (1)",
            },
          },
          { timeout: 500 },
        ),
      ).rejects.toThrow();
      await vi.waitFor(
        () =>
          expect(logs.map((record) => record.message)).toContainEqual(
            expect.stringMatching(
              /^MCP execute_write on "Cancel Write SQLite": not run after \d+ ms: cancelled by the client while the confirmation was open$/,
            ),
          ),
        { timeout: 5_000 },
      );
      expect(reviewSignal?.aborted).toBe(true);

      setConfirmation(async () => true);
      const next = (await client.callTool({
        name: "execute_write",
        arguments: {
          connectionId: writable.id,
          statement: "INSERT INTO ledger VALUES (2)",
        },
      })) as { isError?: boolean; content: Array<{ text?: string }> };
      expect(next.content[0]?.text).not.toContain("WRITE_CONFIRMATION_BUSY");
      expect(JSON.parse(next.content[0]?.text ?? "{}")).toMatchObject({
        outcome: "applied",
      });
    } finally {
      restore();
    }
  });

  it("lets an approved write that was sent run to completion when the client cancels it, and logs its outcome", async () => {
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    setConfirmation(async () => true);
    // History is recorded as the statement is handed to the driver: the
    // client gives up at that moment, after the write was sent.
    const giveUp = new AbortController();
    const history = manager.addToHistory.bind(manager);
    const spy = vi
      .spyOn(manager, "addToHistory")
      .mockImplementation((...args) => {
        setTimeout(() => giveUp.abort(), 50);
        return history(...args);
      });
    try {
      // Long enough to still be running when the client gives up.
      const statement =
        "INSERT INTO ledger (id) SELECT 1000 + count(*) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5000000) SELECT x FROM c)";
      await expect(
        client.callTool(
          {
            name: "execute_write",
            arguments: { connectionId: writable.id, statement },
          },
          { signal: giveUp.signal },
        ),
      ).rejects.toThrow();
      await vi.waitFor(
        () =>
          expect(logs.map((record) => record.message)).toContainEqual(
            expect.stringMatching(
              /^MCP execute_write on "Cancel Write SQLite": ok, 0 row\(s\), applied, 1 affected row\(s\), the client cancelled or disconnected after the write was sent: it ran to completion and the client may not receive this outcome, \d+ ms$/,
            ),
          ),
        { timeout: 20_000 },
      );
      expect(
        logs.some((record) => /cancelled by the client$/.test(record.message)),
      ).toBe(false);

      const { SQLiteDriver } = await import(
        "../../src/extension/dbDrivers/sqlite"
      );
      const check = new SQLiteDriver({ ...writable, readOnly: true });
      await check.connect();
      try {
        const result = await check.query(
          "SELECT count(*) AS n FROM ledger WHERE id = 5001000",
        );
        expect(Object.values(result.rows[0] ?? {})).toEqual([1]);
      } finally {
        await check.disconnect();
      }
    } finally {
      spy.mockRestore();
      restore();
    }
  }, 30_000);
});
