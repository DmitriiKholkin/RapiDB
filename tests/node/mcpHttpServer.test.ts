import { Agent, type IncomingHttpHeaders, request } from "node:http";
import { createConnection, createServer, Server } from "node:net";
import { networkInterfaces } from "node:os";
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
    address?: string;
    agent?: Agent;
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
        ...(options.agent ? { agent: options.agent } : {}),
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

  // Protocol 2025-06-18 removed JSON-RPC batching: one message per POST.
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
        "2025-11-25 in the header",
        { "mcp-protocol-version": "2025-11-25" },
        [ping(1), ping(2)],
      ],
      [
        "2026-07-28 in the header",
        { "mcp-protocol-version": "2026-07-28" },
        [ping(1), ping(2)],
      ],
      [
        "2025-06-18 in an initialize request",
        {},
        [initialize("2025-06-18"), ping(2)],
      ],
      // The SDK negotiates the initialize request's version, not the header's.
      [
        "2025-06-18 in a lone initialize request, 2025-03-26 in the header",
        { "mcp-protocol-version": "2025-03-26" },
        [initialize("2025-06-18")],
      ],
      // A version the SDK does not know negotiates its newest one.
      [
        "an unknown version in a lone initialize request",
        {},
        [initialize("2024-01-01")],
      ],
      [
        "2025-03-26 in a lone initialize request, 2025-06-18 in the header",
        { "mcp-protocol-version": "2025-06-18" },
        [initialize("2025-03-26")],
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

    it.each([
      ["2025-03-26 in the header", { "mcp-protocol-version": "2025-03-26" }],
      ["no version (2025-03-26)", {}],
    ] as Array<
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

// A client that gives up closes its socket and may send nothing else (no
// notifications/cancelled): whenever that happens, the call has to end.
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

  // A tool that runs until its signal ends it, as a blocked query does.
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

  function open(
    port: number,
    era: keyof typeof ERAS,
    id: number,
    agent: Agent | false = false,
  ) {
    const { headers, body } = ERAS[era](id);
    const text = JSON.stringify(body);
    const outgoing = request(
      {
        host: "127.0.0.1",
        port,
        method: "POST",
        path: "/mcp",
        agent,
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
    it("never starts a call whose body did not arrive", async () => {
      const { server, signals } = await startBlocking();
      const { outgoing, text } = open(server.port, era, 1);
      outgoing.write(text.slice(0, 10));
      await new Promise((resolve) => setTimeout(resolve, 50));
      outgoing.destroy();
      await new Promise((resolve) => setTimeout(resolve, 200));

      expect(signals).toEqual([]);
    });

    it("ends a call whose socket closed right after the body", async () => {
      const { server, signals } = await startBlocking();
      const { outgoing, text } = open(server.port, era, 2);
      outgoing.end(text, () => setImmediate(() => outgoing.destroy()));

      // The call may not have started yet when the socket closed: once it
      // does, it starts ended.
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

    it("ends a call on a kept-alive socket that served a request before", async () => {
      const { server, signals } = await startBlocking();
      const agent = new Agent({ keepAlive: true, maxSockets: 1 });
      try {
        const first = await send(server.port, {
          headers: { authorization: `Bearer ${TOKEN}` },
          agent,
        });
        expect(first.status).toBe(200);
        const { outgoing, text } = open(server.port, era, 4, agent);
        outgoing.end(text);
        await vi.waitFor(() => expect(signals).toHaveLength(1));
        outgoing.destroy();

        await expectEnded(signals);
      } finally {
        agent.destroy();
      }
    });

    // On VS Code's runtime (Node 24, undici 7), a Request clone follows the
    // original's signal only through a WeakRef: after a garbage collection
    // its signal never aborts. Model that clone here.
    it("ends a call even when a cloned request's signal never aborts", async () => {
      const clone = Request.prototype.clone;
      vi.spyOn(Request.prototype, "clone").mockImplementation(function (
        this: Request,
      ) {
        const copy = clone.call(this);
        Object.defineProperty(copy, "signal", {
          value: new AbortController().signal,
        });
        return copy;
      });
      const { server, signals } = await startBlocking();
      const { outgoing, text } = open(server.port, era, 5);
      outgoing.end(text);
      await vi.waitFor(() => expect(signals).toHaveLength(1));
      outgoing.destroy();

      await expectEnded(signals);
    });
  });
});

// Request ids are unique only per client: a late notifications/cancelled may
// be for another client's call that had the same id.
describe("a notifications/cancelled for a request id", () => {
  const servers: McpHttpServer[] = [];

  afterEach(async () => {
    vi.restoreAllMocks();
    await Promise.all(servers.splice(0).map((server) => server.close()));
  });

  // Each call runs until the test answers it or its signal ends.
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

  it("leaves a call alone when another call with its id ended recently", async () => {
    const { server, calls } = await startCalls();
    // Client A's call 7 ends; client B's call 7 is still running when A's
    // late cancellation arrives.
    const first = call(server.port, 7);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    calls[0].answer();
    await first;
    const second = call(server.port, 7);
    await vi.waitFor(() => expect(calls).toHaveLength(2));

    expect((await cancel(server.port, 7)).status).toBe(202);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(calls[1].signal.aborted).toBe(false);

    // Once that call is long gone, the id is unambiguous again.
    calls[1].answer();
    await second;
    const now = Date.now();
    vi.spyOn(Date, "now").mockReturnValue(now + 61_000);
    const third = call(server.port, 7);
    await vi.waitFor(() => expect(calls).toHaveLength(3));
    await cancel(server.port, 7);
    await vi.waitFor(() => expect(calls[2].signal.aborted).toBe(true));
    await third;
  });

  it("leaves a call alone when its id was forgotten early to make room", async () => {
    const { server, calls } = await startCalls();
    const first = call(server.port, 7);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    calls[0].answer();
    await first;
    // Over 4,096 other ids end within seconds: the memory of the ended
    // calls drops id 7 long before its 60 seconds are over.
    const agent = new Agent({ keepAlive: true, maxSockets: 32 });
    try {
      const others = calls.length;
      const ending = Array.from({ length: 4200 }, (_, index) =>
        send(server.port, {
          agent,
          headers,
          body: JSON.stringify({
            jsonrpc: "2.0",
            id: 10_000 + index,
            method: "tools/call",
            params: {
              name: "run_query",
              arguments: { connectionId: "c", query: "q" },
            },
          }),
        }),
      );
      const answering = setInterval(() => {
        for (const entry of calls.slice(others)) entry.answer();
      }, 5);
      try {
        await Promise.all(ending);
      } finally {
        clearInterval(answering);
      }
    } finally {
      agent.destroy();
    }
    const second = call(server.port, 7);
    await vi.waitFor(() => expect(calls).toHaveLength(4202));

    expect((await cancel(server.port, 7)).status).toBe(202);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(calls[4201].signal.aborted).toBe(false);

    // 60 seconds after the youngest id it forgot, ids are unambiguous again.
    calls[4201].answer();
    await second;
    const now = Date.now();
    vi.spyOn(Date, "now").mockReturnValue(now + 61_000);
    const third = call(server.port, 8);
    await vi.waitFor(() => expect(calls).toHaveLength(4203));
    await cancel(server.port, 8);
    await vi.waitFor(() => expect(calls[4202].signal.aborted).toBe(true));
    await third;
  }, 60_000);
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
