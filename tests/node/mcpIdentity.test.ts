import {
  createServer as createHttpServer,
  type Server as HttpServer,
  type IncomingHttpHeaders,
  request,
} from "node:http";
import { createServer, type Server } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { McpHttpServer } from "../../src/extension/mcp/mcpHttpServer";
import {
  isRapiDbMcpServerOn,
  MCP_IDENTIFY_PATH,
} from "../../src/extension/mcp/mcpIdentity";
import { createRapiDbMcpServer } from "../../src/extension/mcp/mcpServer";
import type { McpToolService } from "../../src/extension/mcp/mcpTools";

const TOKEN = "identity-layer-token-0123456789abcdefghijklmnopqrstuv";
const OTHER_TOKEN = "another-install-token-0123456789abcdefghijklmnopqrst";
const NONCE = "n".repeat(43);

function listening<T extends Server | HttpServer>(server: T): Promise<number> {
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () =>
      resolve((server.address() as { port: number }).port),
    ),
  );
}

function post(
  port: number,
  body: string,
  headers: Record<string, string> = {},
): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const outgoing = request(
      {
        host: "127.0.0.1",
        port,
        method: "POST",
        path: MCP_IDENTIFY_PATH,
        setHost: false,
        headers: {
          host: `127.0.0.1:${port}`,
          "content-type": "application/json",
          ...headers,
        },
      },
      (response) => {
        let text = "";
        response.on("data", (chunk) => {
          text += chunk;
        });
        response.on("end", () =>
          resolve({ status: response.statusCode ?? 0, body: text }),
        );
      },
    );
    outgoing.on("error", reject);
    outgoing.end(body);
  });
}

describe("MCP server identity", () => {
  const servers: McpHttpServer[] = [];
  const others: Array<Server | HttpServer> = [];

  async function start(token = TOKEN): Promise<McpHttpServer> {
    const server = await McpHttpServer.start({
      port: 0,
      getToken: () => token,
      createMcpServer: () =>
        createRapiDbMcpServer({} as McpToolService, "0.0.0-test"),
    });
    servers.push(server);
    return server;
  }

  afterEach(async () => {
    await Promise.all(servers.splice(0).map((server) => server.close()));
    for (const other of others.splice(0)) {
      (other as HttpServer).closeAllConnections?.();
      await new Promise<void>((resolve) => other.close(() => resolve()));
    }
  });

  it("recognizes a RapiDB server that holds the same token", async () => {
    const server = await start();

    expect(await isRapiDbMcpServerOn(server.port, TOKEN)).toBe(true);
  });

  it("does not take a RapiDB server with another token for this one", async () => {
    const server = await start(OTHER_TOKEN);

    expect(await isRapiDbMcpServerOn(server.port, TOKEN)).toBe(false);
  });

  it("never sends the token to whatever holds the port", async () => {
    const seen: Array<{ headers: IncomingHttpHeaders; body: string }> = [];
    const impostor = createHttpServer((incoming, response) => {
      let body = "";
      incoming.on("data", (chunk) => {
        body += chunk;
      });
      incoming.on("end", () => {
        seen.push({ headers: incoming.headers, body });
        response.writeHead(200, { "content-type": "application/json" });
        response.end(JSON.stringify({ proof: "x".repeat(43) }));
      });
    });
    others.push(impostor);
    const port = await listening(impostor);

    expect(await isRapiDbMcpServerOn(port, TOKEN)).toBe(false);
    expect(seen).toHaveLength(1);
    expect(JSON.stringify(seen)).not.toContain(TOKEN);
  });

  it("is not fooled by a process that relays the question to a real server", async () => {
    const real = await start();
    const relay = createHttpServer((incoming, response) => {
      let body = "";
      incoming.on("data", (chunk) => {
        body += chunk;
      });
      incoming.on("end", async () => {
        const answer = await post(real.port, body);
        response.writeHead(answer.status, {
          "content-type": "application/json",
        });
        response.end(answer.body);
      });
    });
    others.push(relay);
    const port = await listening(relay);

    expect(await isRapiDbMcpServerOn(port, TOKEN)).toBe(false);
  });

  it.each([
    [
      "a raw TCP listener that never answers",
      // Reads, so that it notices when the question is given up.
      () => createServer((socket) => socket.resume()),
    ],
    [
      "a listener that closes the connection",
      () => createServer((socket) => socket.destroy()),
    ],
    [
      "an HTTP server that answers something else",
      () =>
        createHttpServer((_incoming, response) => {
          response.writeHead(404);
          response.end("nope");
        }),
    ],
    [
      "an HTTP server that answers too much",
      () =>
        createHttpServer((_incoming, response) => {
          response.writeHead(200, { "content-type": "application/json" });
          response.end(`{"proof":"${"a".repeat(1_000_000)}"}`);
        }),
    ],
  ])("says no for %s", async (_label, create) => {
    const other = create();
    others.push(other);
    const port = await listening(other);

    expect(await isRapiDbMcpServerOn(port, TOKEN, 300)).toBe(false);
  });

  it("answers only what the protocol asks, under the usual Host and Origin rules", async () => {
    const server = await start();

    expect(
      (await post(server.port, JSON.stringify({ nonce: NONCE }))).status,
    ).toBe(200);
    expect(
      (await post(server.port, JSON.stringify({ nonce: "short" }))).status,
    ).toBe(400);
    expect((await post(server.port, "not json")).status).toBe(400);
    expect(
      (
        await post(server.port, JSON.stringify({ nonce: NONCE }), {
          origin: "https://evil.example",
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await post(server.port, JSON.stringify({ nonce: NONCE }), {
          host: `evil.example:${server.port}`,
        })
      ).status,
    ).toBe(403);
  });

  it("gives no proof while this window has no valid token", async () => {
    const server = await start("");

    const answer = await post(server.port, JSON.stringify({ nonce: NONCE }));

    expect(answer.status).toBe(503);
    expect(answer.body).not.toContain("proof");
  });

  it("does not need the MCP endpoint's bearer token, and gives none away", async () => {
    const server = await start();

    const answer = await post(server.port, JSON.stringify({ nonce: NONCE }));

    expect(answer.status).toBe(200);
    expect(JSON.parse(answer.body)).toEqual({
      proof: expect.stringMatching(/^[A-Za-z0-9_-]{43}$/),
    });
    expect(answer.body).not.toContain(TOKEN);
  });
});
