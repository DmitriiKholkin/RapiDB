import { type IncomingHttpHeaders, request } from "node:http";
import { createConnection, createServer, Server } from "node:net";
import { afterEach, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  isAllowedMcpOrigin,
  isAuthorizedMcpRequest,
  isLoopbackHostHeader,
  McpHttpServer,
  McpPortError,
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
  } = {},
): Promise<RawResponse> {
  const body = options.body ?? INITIALIZE;
  return new Promise((resolve, reject) => {
    const outgoing = request(
      {
        host: "127.0.0.1",
        port,
        method: "POST",
        path: options.path ?? "/mcp",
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
    ["another scheme", { authorization: `Basic ${TOKEN}` }],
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
    "null",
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

    const atLimit = padded(MCP_LIMITS.requestBodyBytes);
    expect(Buffer.byteLength(atLimit)).toBe(MCP_LIMITS.requestBodyBytes);
    expect(await post(atLimit)).toBe("200");
    expect(createMcpServer).toHaveBeenCalledOnce();

    const outcome = await post(padded(MCP_LIMITS.requestBodyBytes + 1));

    expect(["413", "ECONNRESET", "EPIPE"]).toContain(outcome);
    expect(createMcpServer).toHaveBeenCalledOnce();
  });

  describe("JSON-RPC batches", () => {
    const ping = (id: number) => ({ jsonrpc: "2.0", id, method: "ping" });
    const initialize = (protocolVersion: string) => ({
      ...JSON.parse(INITIALIZE),
      params: { ...JSON.parse(INITIALIZE).params, protocolVersion },
    });

    it.each([
      [
        "2025-06-18 in the header",
        { "mcp-protocol-version": "2025-06-18" },
        [ping(1), ping(2)],
      ],
      [
        "2025-06-18 in an initialize request",
        {},
        [initialize("2025-06-18"), ping(2)],
      ],
      [
        "2025-06-18 in a lone initialize request, 2025-03-26 in the header",
        { "mcp-protocol-version": "2025-03-26" },
        [initialize("2025-06-18")],
      ],
    ] as Array<
      [string, Record<string, string>, unknown[]]
    >)("refuses a batch declaring %s", async (_label, headers, batch) => {
      const server = await start();

      const response = await send(server.port, {
        headers: { authorization: `Bearer ${TOKEN}`, ...headers },
        body: JSON.stringify(batch),
      });

      expect(response.status).toBe(400);
      expect(JSON.parse(response.body)).toMatchObject({
        jsonrpc: "2.0",
        id: null,
        error: {
          code: -32600,
          message: expect.stringContaining("batches are not supported"),
        },
      });
      expect(createMcpServer).not.toHaveBeenCalled();
    });

    it.each([["no version (2025-03-26)", {}]] as Array<
      [string, Record<string, string>]
    >)("still serves a batch declaring %s, which allows batches", async (_label, headers) => {
      const server = await start();

      const response = await send(server.port, {
        headers: { authorization: `Bearer ${TOKEN}`, ...headers },
        body: JSON.stringify([ping(1), ping(2)]),
      });

      expect(response.status).toBe(200);
      expect(response.body).toContain('"id":1');
      expect(response.body).toContain('"id":2');
    });

    it("still serves a lone initialize request in a batch declaring 2025-03-26", async () => {
      const server = await start();

      const response = await send(server.port, {
        headers: {
          authorization: `Bearer ${TOKEN}`,
          "mcp-protocol-version": "2025-03-26",
        },
        body: JSON.stringify([initialize("2025-03-26")]),
      });

      expect(response.status).toBe(200);
      expect(response.body).toContain('"protocolVersion":"2025-03-26"');
    });

    it("answers a body that is not JSON with a parse error", async () => {
      const server = await start();

      const response = await send(server.port, {
        headers: { authorization: `Bearer ${TOKEN}` },
        body: "{",
      });

      expect(response.status).toBe(400);
      expect(JSON.parse(response.body)).toMatchObject({
        error: { code: -32700 },
      });
      expect(createMcpServer).not.toHaveBeenCalled();
    });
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

  it("binds only to IPv4 loopback", async () => {
    const listen = vi.spyOn(Server.prototype, "listen");
    onTestFinished(() => listen.mockRestore());

    const server = await start();

    expect(listen.mock.results).toHaveLength(1);
    const [result] = listen.mock.results;
    if (result.type !== "return") throw new Error("listen did not return");
    const bound = result.value;
    expect(bound).toBeInstanceOf(Server);
    expect(bound.listening).toBe(true);
    expect(bound.address()).toEqual({
      address: "127.0.0.1",
      family: "IPv4",
      port: server.port,
    });
  });

  it("refuses to start on another port when the configured one is taken", async () => {
    const blocker = createServer();
    blockers.push(blocker);
    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", () => resolve()),
    );
    const taken = (blocker.address() as { port: number }).port;

    const started = start({ port: taken });

    await expect(started).rejects.toBeInstanceOf(McpPortError);
    await expect(started).rejects.toMatchObject({
      problem: { state: "portInUse", port: taken },
    });
  });

  it("says so when the system does not allow the configured port", async () => {
    const listen = vi.spyOn(Server.prototype, "listen");
    onTestFinished(() => listen.mockRestore());
    listen.mockImplementationOnce(function (this: Server) {
      process.nextTick(() =>
        this.emit(
          "error",
          Object.assign(new Error("listen EACCES: permission denied"), {
            code: "EACCES",
          }),
        ),
      );
      return this;
    });

    const started = start({ port: 23 });

    await expect(started).rejects.toBeInstanceOf(McpPortError);
    await expect(started).rejects.toMatchObject({
      problem: { state: "portDenied", port: 23 },
    });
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

describe("a call whose client closes the connection", () => {
  const servers: McpHttpServer[] = [];
  const ERAS = {
    "2025-06-18": (id: number) => ({
      headers: { "mcp-protocol-version": "2025-06-18" },
      body: {
        jsonrpc: "2.0",
        id,
        method: "tools/call",
        params: {
          name: "run_query",
          arguments: { connectionId: "c", query: "q" },
        },
      },
    }),
    "2026-07-28": (id: number) => ({
      headers: {
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": "tools/call",
        "mcp-name": "run_query",
      },
      body: {
        jsonrpc: "2.0",
        id,
        method: "tools/call",
        params: {
          name: "run_query",
          arguments: { connectionId: "c", query: "q" },
          _meta: {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientInfo": { name: "t", version: "1" },
            "io.modelcontextprotocol/clientCapabilities": {},
          },
        },
      },
    }),
  } as const;

  afterEach(async () => {
    await Promise.all(servers.splice(0).map((server) => server.close()));
  });

  async function startBlocking() {
    const signals: AbortSignal[] = [];
    const tools = {
      runQuery: (_input: unknown, signal: AbortSignal) =>
        new Promise((resolve) => {
          signals.push(signal);
          const settle = () => resolve({ isError: true, text: "{}" });
          if (signal.aborted) settle();
          signal.addEventListener("abort", settle, { once: true });
        }),
    } as unknown as McpToolService;
    const server = await McpHttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer: (authority) =>
        createRapiDbMcpServer(tools, "0.0.0-test", undefined, authority.signal),
    });
    servers.push(server);
    return { server, signals };
  }

  function open(port: number, era: keyof typeof ERAS, id: number) {
    const { headers, body } = ERAS[era](id);
    const text = JSON.stringify(body);
    const outgoing = request(
      {
        host: "127.0.0.1",
        port,
        method: "POST",
        path: "/mcp",
        agent: false,
        headers: {
          authorization: `Bearer ${TOKEN}`,
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "content-length": String(Buffer.byteLength(text)),
          ...headers,
        },
      },
      (response) => {
        response.on("data", () => undefined);
        response.on("error", () => undefined);
      },
    );
    outgoing.on("error", () => undefined);
    return { outgoing, text };
  }

  const expectEnded = (signals: AbortSignal[]) =>
    vi.waitFor(
      () => {
        expect(signals.length).toBeGreaterThan(0);
        expect(signals.every((signal) => signal.aborted)).toBe(true);
      },
      { timeout: 2_000 },
    );

  describe.each(
    Object.keys(ERAS) as Array<keyof typeof ERAS>,
  )("protocol %s", (era) => {
    it("ends a call whose socket closed right after the body", async () => {
      const { server, signals } = await startBlocking();
      const { outgoing, text } = open(server.port, era, 2);
      outgoing.end(text, () => setImmediate(() => outgoing.destroy()));

      await expectEnded(signals);
    });

    it("ends a call whose socket closed while it ran", async () => {
      const { server, signals } = await startBlocking();
      const { outgoing, text } = open(server.port, era, 3);
      outgoing.end(text);
      await vi.waitFor(() => expect(signals).toHaveLength(1));
      outgoing.destroy();

      await expectEnded(signals);
    });
  });
});

describe("a notifications/cancelled for a request id", () => {
  const servers: McpHttpServer[] = [];

  afterEach(async () => {
    await Promise.all(servers.splice(0).map((server) => server.close()));
  });

  async function startCalls() {
    const calls: Array<{ signal: AbortSignal; answer: () => void }> = [];
    const tools = {
      runQuery: (_input: unknown, signal: AbortSignal) =>
        new Promise((resolve) => {
          const answer = () => resolve({ text: "{}" });
          calls.push({ signal, answer });
          signal.addEventListener("abort", answer, { once: true });
        }),
    } as unknown as McpToolService;
    const server = await McpHttpServer.start({
      port: 0,
      getToken: () => TOKEN,
      createMcpServer: (authority) =>
        createRapiDbMcpServer(tools, "0.0.0-test", undefined, authority.signal),
    });
    servers.push(server);
    return { server, calls };
  }

  const headers = {
    authorization: `Bearer ${TOKEN}`,
    "mcp-protocol-version": "2025-06-18",
  };
  const call = (port: number, id: number) =>
    send(port, {
      headers,
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: "tools/call",
        params: {
          name: "run_query",
          arguments: { connectionId: "c", query: "q" },
        },
      }),
    });
  const cancel = (port: number, requestId: number) =>
    send(port, {
      headers,
      body: JSON.stringify({
        jsonrpc: "2.0",
        method: "notifications/cancelled",
        params: { requestId, reason: "timeout" },
      }),
    });

  it("cancels the only call that used the id", async () => {
    const { server, calls } = await startCalls();
    const pending = call(server.port, 8);
    await vi.waitFor(() => expect(calls).toHaveLength(1));

    expect((await cancel(server.port, 8)).status).toBe(202);
    await vi.waitFor(() => expect(calls[0].signal.aborted).toBe(true));
    await pending;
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
