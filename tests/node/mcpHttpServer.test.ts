import { type IncomingHttpHeaders, request } from "node:http";
import { createConnection, createServer, type Server } from "node:net";
import { networkInterfaces } from "node:os";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  isAllowedMcpOrigin,
  isAuthorizedMcpRequest,
  isLoopbackHostHeader,
  McpHttpServer,
  McpPortInUseError,
  type McpRequestAuthority,
} from "../../src/extension/mcp/mcpHttpServer";
import { MCP_LIMITS } from "../../src/extension/mcp/mcpLimits";
import { createRapiDbMcpServer } from "../../src/extension/mcp/mcpServer";
import type { McpToolService } from "../../src/extension/mcp/mcpTools";

const TOKEN = "http-layer-token-0123456789abcdefghijklmnopqrstuvwx";
const INITIALIZE = JSON.stringify({
  jsonrpc: "2.0",
  id: 1,
  method: "initialize",
  params: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "http-layer-test", version: "1.0.0" },
  },
});

interface RawResponse {
  status: number;
  headers: IncomingHttpHeaders;
  body: string;
}

function send(
  port: number,
  options: {
    path?: string;
    headers?: Record<string, string>;
    body?: string;
    address?: string;
  } = {},
): Promise<RawResponse> {
  const body = options.body ?? INITIALIZE;
  return new Promise((resolve, reject) => {
    const outgoing = request(
      {
        host: options.address ?? "127.0.0.1",
        port,
        method: "POST",
        path: options.path ?? "/mcp",
        // Set explicitly so a test can also send the wrong one.
        setHost: false,
        headers: {
          host: `127.0.0.1:${port}`,
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "content-length": String(Buffer.byteLength(body)),
          ...options.headers,
        },
      },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () =>
          resolve({
            status: response.statusCode ?? 0,
            headers: response.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      },
    );
    outgoing.on("error", reject);
    outgoing.end(body);
  });
}

describe("McpHttpServer", () => {
  const servers: McpHttpServer[] = [];
  const blockers: Server[] = [];
  const createMcpServer = vi.fn(() =>
    createRapiDbMcpServer({} as McpToolService, "0.0.0-test"),
  );

  async function start(
    overrides: Partial<Parameters<typeof McpHttpServer.start>[0]> = {},
  ): Promise<McpHttpServer> {
    const server = await McpHttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer,
      ...overrides,
    });
    servers.push(server);
    return server;
  }

  afterEach(async () => {
    await Promise.all(servers.splice(0).map((server) => server.close()));
    await Promise.all(
      blockers
        .splice(0)
        .map(
          (blocker) =>
            new Promise<void>((resolve) => blocker.close(() => resolve())),
        ),
    );
    createMcpServer.mockClear();
  });

  it("serves an authorized loopback request", async () => {
    const server = await start();

    const response = await send(server.port, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });

    expect(server.url).toBe(`http://127.0.0.1:${server.port}/mcp`);
    expect(response.status).toBe(200);
    expect(response.body).toContain('"serverInfo"');
    expect(response.body).toContain('"rapidb"');
    expect(createMcpServer).toHaveBeenCalled();
  });

  it.each([
    ["no Authorization header", {}],
    [
      "a wrong token of the same length",
      { authorization: `Bearer ${"x".repeat(TOKEN.length)}` },
    ],
    [
      "a prefix of the token",
      { authorization: `Bearer ${TOKEN.slice(0, -1)}` },
    ],
    ["the token with a suffix", { authorization: `Bearer ${TOKEN}x` }],
    ["an empty bearer token", { authorization: "Bearer " }],
    ["another scheme", { authorization: `Basic ${TOKEN}` }],
    ["the bare token", { authorization: TOKEN }],
  ] as Array<
    [string, Record<string, string>]
  >)("answers 401 to %s without reaching the MCP server", async (_label, headers) => {
    const server = await start();

    const response = await send(server.port, { headers });

    expect(response.status).toBe(401);
    expect(response.headers["www-authenticate"]).toBe("Bearer");
    expect(response.body).not.toContain(TOKEN);
    expect(createMcpServer).not.toHaveBeenCalled();
  });

  it.each([
    ["a rebound DNS name", (port: number) => `attacker.example:${port}`],
    [
      "the loopback address on another port",
      (port: number) => `127.0.0.1:${port + 1}`,
    ],
    ["the loopback address without a port", () => "127.0.0.1"],
    ["an empty host", () => ""],
  ] as Array<
    [string, (port: number) => string]
  >)("answers 403 to a Host header naming %s, even with the token", async (_label, host) => {
    const server = await start();

    const response = await send(server.port, {
      headers: {
        host: host(server.port),
        authorization: `Bearer ${TOKEN}`,
      },
    });

    expect(response.status).toBe(403);
    expect(createMcpServer).not.toHaveBeenCalled();
  });

  it.each([
    "https://attacker.example",
    "http://attacker.example:8080",
    "null",
    "file://",
    "http://127.0.0.1.attacker.example",
  ])("answers 403 to the Origin %s, even with the token", async (origin) => {
    const server = await start();

    const response = await send(server.port, {
      headers: { origin, authorization: `Bearer ${TOKEN}` },
    });

    expect(response.status).toBe(403);
    expect(createMcpServer).not.toHaveBeenCalled();
  });

  it("accepts a loopback Origin and the localhost Host name", async () => {
    const server = await start();

    const response = await send(server.port, {
      headers: {
        host: `localhost:${server.port}`,
        origin: "http://localhost:6274",
        authorization: `Bearer ${TOKEN}`,
      },
    });

    expect(response.status).toBe(200);
  });

  it("answers 404 outside the MCP endpoint", async () => {
    const server = await start();

    const response = await send(server.port, {
      path: "/",
      headers: { authorization: `Bearer ${TOKEN}` },
    });

    expect(response.status).toBe(404);
    expect(createMcpServer).not.toHaveBeenCalled();
  });

  it("refuses a request body above the size limit, and only for its size", async () => {
    const server = await start();
    // The same request, made longer in a field that may hold any text.
    const padded = (bytes: number) => {
      const request = JSON.parse(INITIALIZE);
      request.params.clientInfo.name = "";
      request.params.clientInfo.name = "x".repeat(
        bytes - Buffer.byteLength(JSON.stringify(request)),
      );
      return JSON.stringify(request);
    };
    const post = (body: string) =>
      send(server.port, {
        headers: { authorization: `Bearer ${TOKEN}` },
        body,
      }).then(
        (response) => String(response.status),
        (error: NodeJS.ErrnoException) => error.code,
      );

    // The control: a body of exactly the limit is served, so what follows
    // is not some other failure of this connection.
    const atLimit = padded(MCP_LIMITS.requestBodyBytes);
    expect(Buffer.byteLength(atLimit)).toBe(MCP_LIMITS.requestBodyBytes);
    expect(await post(atLimit)).toBe("200");
    expect(createMcpServer).toHaveBeenCalledOnce();

    // One byte more. The answer is sent, and the connection closed, while
    // the body is still being uploaded: the client sees the 413 or a reset
    // upload.
    const outcome = await post(padded(MCP_LIMITS.requestBodyBytes + 1));

    expect(["413", "ECONNRESET", "EPIPE"]).toContain(outcome);
    expect(createMcpServer).toHaveBeenCalledOnce();
  });

  it("rejects an HTTP request burst while requests are still uploading", async () => {
    const getToken = vi.fn(() => TOKEN);
    const server = await start({ getToken });
    const sockets = Array.from({ length: 40 }, () => {
      const socket = createConnection(server.port, "127.0.0.1");
      socket.on("error", () => undefined);
      socket.on("data", () => undefined);
      socket.once("connect", () => {
        socket.write(
          `POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:${server.port}\r\nAuthorization: Bearer ${TOKEN}\r\nContent-Length: 50\r\n\r\n{`,
        );
      });
      return socket;
    });
    try {
      await vi.waitFor(() => expect(getToken).toHaveBeenCalledTimes(40));
      const responses = await Promise.all(
        Array.from({ length: 12 }, () =>
          send(server.port, { headers: { authorization: `Bearer ${TOKEN}` } }),
        ),
      );
      expect(responses.map(({ status }) => status)).toEqual(
        Array(12).fill(503),
      );
      expect(responses[0].body).toContain("Too many MCP HTTP requests");
      expect(createMcpServer).not.toHaveBeenCalled();
    } finally {
      for (const socket of sockets) socket.destroy();
    }
  });

  it("caps sockets that have not sent a request yet", async () => {
    const server = await start();
    const sockets = Array.from({ length: 64 }, () =>
      createConnection(server.port, "127.0.0.1"),
    );
    const opened = sockets.map(
      (socket) =>
        new Promise<void>((resolve, reject) => {
          socket.once("connect", resolve);
          socket.on("error", reject);
        }),
    );
    try {
      await Promise.all(opened);
      const response = await send(server.port, {
        headers: { authorization: `Bearer ${TOKEN}` },
      }).catch((error: NodeJS.ErrnoException) => error.code);
      expect(["ECONNRESET", "EPIPE"]).toContain(response);
      expect(createMcpServer).not.toHaveBeenCalled();
    } finally {
      for (const socket of sockets) socket.destroy();
    }
  });

  it("ends incomplete headers and bodies on independent deadlines", async () => {
    const server = await start();
    const raw = (payload: string) =>
      new Promise<string>((resolve, reject) => {
        const socket = createConnection(server.port, "127.0.0.1");
        let answer = "";
        socket.setEncoding("utf8");
        socket.once("error", reject);
        socket.on("data", (text) => {
          answer += text;
        });
        socket.once("end", () => resolve(answer));
        socket.once("connect", () => socket.write(payload));
      });
    const [headers, body] = await Promise.all([
      raw("POST /mcp HTTP/1.1\r\nHost: "),
      raw(
        `POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:${server.port}\r\nAuthorization: Bearer ${TOKEN}\r\nContent-Length: 50\r\n\r\n{`,
      ),
    ]);
    expect(headers).toContain("408 Request Timeout");
    expect(body).toContain("The MCP request body took too long.");
    expect(createMcpServer).not.toHaveBeenCalled();
  }, 12_000);

  it("tells a request whether its token and the server are still valid", async () => {
    let token = TOKEN;
    const authorities: McpRequestAuthority[] = [];
    const server = await start({
      getToken: () => token,
      createMcpServer: (authority) => {
        authorities.push(authority);
        return createRapiDbMcpServer({} as McpToolService, "0.0.0-test");
      },
    });

    await send(server.port, { headers: { authorization: `Bearer ${TOKEN}` } });
    const [first] = authorities;
    expect(first?.isStillAuthorized()).toBe(true);

    token = `${TOKEN}-replaced`;
    expect(first?.isStillAuthorized()).toBe(false);
    token = TOKEN;
    expect(first?.isStillAuthorized()).toBe(true);

    await server.close();
    expect(first?.isStillAuthorized()).toBe(false);
  });

  it("uses the current token on every request", async () => {
    let token = TOKEN;
    const server = await start({ getToken: () => token });
    token = "replaced-token-0123456789abcdefghijklmnopqrstuvwxyz";

    const withOld = await send(server.port, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    const withNew = await send(server.port, {
      headers: { authorization: `Bearer ${token}` },
    });

    expect(withOld.status).toBe(401);
    expect(withNew.status).toBe(200);
  });

  it("is not reachable through another network interface", async () => {
    const external = Object.values(networkInterfaces())
      .flat()
      .find((entry) => entry && entry.family === "IPv4" && !entry.internal);
    if (!external) return;
    const server = await start();

    await expect(
      send(server.port, {
        address: external.address,
        headers: { authorization: `Bearer ${TOKEN}` },
      }),
    ).rejects.toMatchObject({ code: "ECONNREFUSED" });
  });

  it("refuses to start on another port when the configured one is taken", async () => {
    const blocker = createServer();
    blockers.push(blocker);
    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", () => resolve()),
    );
    const taken = (blocker.address() as { port: number }).port;

    const started = start({ port: taken });

    await expect(started).rejects.toBeInstanceOf(McpPortInUseError);
    await expect(started).rejects.toMatchObject({ port: taken });
  });

  it("listens on the configured port when it is free", async () => {
    const probe = await start();
    const free = probe.port;
    await probe.close();

    const server = await start({ port: free });

    expect(server.port).toBe(free);
  });

  it("stops accepting requests once closed", async () => {
    const server = await start();
    const port = server.port;

    await server.close();
    await server.close();

    await expect(
      send(port, { headers: { authorization: `Bearer ${TOKEN}` } }),
    ).rejects.toMatchObject({ code: "ECONNREFUSED" });
  });
});

describe("MCP request guards", () => {
  it("compares bearer tokens exactly", () => {
    expect(isAuthorizedMcpRequest(`Bearer ${TOKEN}`, TOKEN)).toBe(true);
    expect(isAuthorizedMcpRequest(`bearer ${TOKEN}`, TOKEN)).toBe(true);
    expect(isAuthorizedMcpRequest(`Bearer ${TOKEN} `, TOKEN)).toBe(false);
    expect(isAuthorizedMcpRequest(undefined, TOKEN)).toBe(false);
    expect(isAuthorizedMcpRequest("Bearer ", "")).toBe(false);
    expect(isAuthorizedMcpRequest(undefined, "")).toBe(false);
  });

  it("accepts only the loopback host with the listening port", () => {
    expect(isLoopbackHostHeader("127.0.0.1:4000", 4000)).toBe(true);
    expect(isLoopbackHostHeader("localhost:4000", 4000)).toBe(true);
    expect(isLoopbackHostHeader("LOCALHOST:4000", 4000)).toBe(false);
    expect(isLoopbackHostHeader("127.0.0.1:4001", 4000)).toBe(false);
    expect(isLoopbackHostHeader("127.0.0.1:4000.attacker.example", 4000)).toBe(
      false,
    );
    expect(isLoopbackHostHeader(undefined, 4000)).toBe(false);
  });

  it("accepts a missing Origin and loopback origins only", () => {
    expect(isAllowedMcpOrigin(undefined)).toBe(true);
    expect(isAllowedMcpOrigin("http://127.0.0.1:5173")).toBe(true);
    expect(isAllowedMcpOrigin("http://[::1]:5173")).toBe(true);
    expect(isAllowedMcpOrigin("https://localhost")).toBe(true);
    expect(isAllowedMcpOrigin("https://localhost.attacker.example")).toBe(
      false,
    );
    expect(isAllowedMcpOrigin("vscode-webview://abc")).toBe(false);
    expect(isAllowedMcpOrigin("")).toBe(false);
  });
});
