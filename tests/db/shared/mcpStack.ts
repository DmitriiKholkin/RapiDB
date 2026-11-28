import { randomBytes } from "node:crypto";
import { request } from "node:http";
import {
  Client,
  StreamableHTTPClientTransport,
} from "@modelcontextprotocol/client";
import type { ConnectionManager } from "../../../src/extension/connectionManager";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import type { McpHttpServer } from "../../../src/extension/mcp/mcpHttpServer";
import type { McpToolService } from "../../../src/extension/mcp/mcpTools";
import {
  installLoggerSink,
  type LogRecord,
} from "../../../src/extension/utils/logger";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../../support/fakeConnectionManagerStore";

export interface McpToolReply {
  isError: boolean;
  data: Record<string, unknown>;
  text: string;
  /** Wall time of the call as the client saw it, in milliseconds. */
  elapsedMs: number;
}

export interface RawHttpReply {
  status: number;
  body: string;
}

export interface McpStack {
  token: string;
  manager: ConnectionManager;
  tools: McpToolService;
  server: McpHttpServer;
  client: Client;
  /** Every log record written while the stack was started. */
  logs: LogRecord[];
  store: FakeConnectionManagerStore;
  call(name: string, args?: Record<string, unknown>): Promise<McpToolReply>;
  listToolNames(): Promise<Array<{ name: string; annotations: unknown }>>;
  rawPost(options: {
    headers?: Record<string, string>;
    body?: string | Buffer;
    host?: string;
    path?: string;
  }): Promise<RawHttpReply>;
  dispose(): Promise<void>;
}

/**
 * The same wiring as tests/extension/mcpEndToEnd.test.ts: a real
 * ConnectionManager on the fake store, MCP's own tool service, the HTTP
 * server on 127.0.0.1 with a random port, and an MCP client that reaches
 * every tool over HTTP with the bearer token.
 */
export async function startMcpStack(
  connections: StoredConnectionConfig[],
): Promise<McpStack> {
  const { ConnectionManager: Manager } = await import(
    "../../../src/extension/connectionManager"
  );
  const { McpHttpServer: HttpServer } = await import(
    "../../../src/extension/mcp/mcpHttpServer"
  );
  const { createRapiDbMcpServer } = await import(
    "../../../src/extension/mcp/mcpServer"
  );
  const { McpToolService: Tools } = await import(
    "../../../src/extension/mcp/mcpTools"
  );

  const token = randomBytes(32).toString("hex");
  const logs: LogRecord[] = [];
  const restoreLogs = installLoggerSink((record) => logs.push(record));
  const store = new FakeConnectionManagerStore();
  store.setConnections(connections);
  const manager = new Manager(createExtensionContextStub() as never, store);
  const tools = new Tools({ connectionManager: manager });
  const server = await HttpServer.start({
    port: 0,
    getToken: () => token,
    createMcpServer: (request) =>
      createRapiDbMcpServer(tools, "0.0.0-live", {
        isCurrent: () => request.isStillAuthorized(),
      }),
  });
  const client = new Client({ name: "rapidb-live-matrix", version: "1.0.0" });
  await client.connect(
    new StreamableHTTPClientTransport(new URL(server.url), {
      requestInit: { headers: { Authorization: `Bearer ${token}` } },
    }),
  );

  return {
    token,
    manager,
    tools,
    server,
    client,
    logs,
    store,
    async call(name, args = {}) {
      const startedAt = Date.now();
      const result = (await client.callTool({ name, arguments: args })) as {
        isError?: boolean;
        content: Array<{ type: string; text?: string }>;
      };
      const elapsedMs = Date.now() - startedAt;
      const text = result.content.map((part) => part.text ?? "").join("");
      // The SDK answers an argument it cannot validate with plain text.
      let data: Record<string, unknown>;
      try {
        data = JSON.parse(text) as Record<string, unknown>;
      } catch {
        data = { error: text };
      }
      return {
        isError: result.isError === true,
        data,
        text,
        elapsedMs,
      };
    },
    async listToolNames() {
      const { tools: listed } = await client.listTools();
      return listed.map((tool) => ({
        name: tool.name,
        annotations: tool.annotations,
      }));
    },
    rawPost({ headers = {}, body = "", host, path = "/mcp" }) {
      return new Promise<RawHttpReply>((resolve, reject) => {
        const payload = typeof body === "string" ? Buffer.from(body) : body;
        const outgoing = request(
          {
            host: "127.0.0.1",
            port: server.port,
            method: "POST",
            path,
            headers: {
              "content-type": "application/json",
              accept: "application/json, text/event-stream",
              "content-length": String(payload.byteLength),
              ...(host !== undefined ? { host } : {}),
              ...headers,
            },
          },
          (response) => {
            const chunks: Buffer[] = [];
            response.on("data", (chunk: Buffer) => chunks.push(chunk));
            response.on("end", () =>
              resolve({
                status: response.statusCode ?? 0,
                body: Buffer.concat(chunks).toString("utf8"),
              }),
            );
            response.on("error", reject);
          },
        );
        outgoing.on("error", (error) => {
          // A server that closes the socket on an oversized body ends the
          // request here; that is an answer, reported as status 0.
          resolve({ status: 0, body: String(error.message) });
        });
        outgoing.end(payload);
      });
    },
    async dispose() {
      await client.close().catch(() => undefined);
      await server.close().catch(() => undefined);
      await tools.dispose().catch(() => undefined);
      await manager.dispose().catch(() => undefined);
      restoreLogs();
    },
  };
}
