import { createHash, timingSafeEqual } from "node:crypto";
import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import { type AddressInfo, Socket } from "node:net";
import { toNodeHandler } from "@modelcontextprotocol/node";
import {
  type AuthInfo,
  createMcpHandler,
  DEFAULT_NEGOTIATED_PROTOCOL_VERSION,
  isJsonContentType,
  LATEST_PROTOCOL_VERSION,
  type McpHttpHandler,
  type McpServer,
  SUPPORTED_PROTOCOL_VERSIONS,
} from "@modelcontextprotocol/server";
import {
  MCP_ENDPOINT_PATH,
  MCP_LOOPBACK_ADDRESS,
  mcpEndpointUrl,
} from "./mcpEndpoint";
import {
  answerMcpIdentityQuestion,
  MCP_IDENTIFY_MAX_QUESTION_BYTES,
  MCP_IDENTIFY_PATH,
} from "./mcpIdentity";
import { MCP_LIMITS } from "./mcpLimits";

const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "localhost", "[::1]"]);
const MAX_HTTP_CONNECTIONS = 64;
const MAX_HTTP_REQUESTS = 40;
const HEADER_TIMEOUT_MS = 5_000;
const BODY_TIMEOUT_MS = 5_000;

export interface McpRequestAuthority {
  isStillAuthorized(): boolean;
  readonly signal: AbortSignal;
}

const REVOKED: McpRequestAuthority = {
  isStillAuthorized: () => false,
  signal: new AbortController().signal,
};

export interface McpHttpServerOptions {
  port: number;
  getToken: () => string;
  createMcpServer: (request: McpRequestAuthority) => McpServer;
  onError?: (error: Error) => void;
}

export type McpPortProblem = {
  state: "portInUse" | "portDenied";
  port: number;
};

export const MCP_PORT_PROBLEM_REASONS: Record<McpPortProblem["state"], string> =
  {
    portInUse: "is already in use",
    portDenied: "is not allowed by the system",
  };

const PORT_PROBLEM_CODES = new Map<unknown, McpPortProblem["state"]>([
  ["EADDRINUSE", "portInUse"],
  ["EACCES", "portDenied"],
]);

export class McpPortError extends Error {
  constructor(readonly problem: McpPortProblem) {
    super(`Port ${problem.port} ${MCP_PORT_PROBLEM_REASONS[problem.state]}.`);
    this.name = "McpPortError";
  }
}

function digest(value: string): Buffer {
  return createHash("sha256").update(value, "utf8").digest();
}

export function isAuthorizedMcpRequest(
  authorization: string | undefined,
  token: string,
): boolean {
  const presented = /^Bearer (.+)$/i.exec(authorization ?? "")?.[1];
  return (
    token.length > 0 &&
    timingSafeEqual(digest(presented ?? ""), digest(token)) &&
    presented !== undefined
  );
}

export function isLoopbackHostHeader(
  host: string | undefined,
  port: number,
): boolean {
  return (
    host === `${MCP_LOOPBACK_ADDRESS}:${port}` || host === `localhost:${port}`
  );
}

export function isAllowedMcpOrigin(origin: string | undefined): boolean {
  if (origin === undefined) return true;
  try {
    return LOOPBACK_HOSTNAMES.has(new URL(origin).hostname);
  } catch {
    return false;
  }
}

function reject(
  response: ServerResponse,
  status: number,
  message: string,
  headers: Record<string, string> = {},
): void {
  response.writeHead(status, {
    "content-type": "application/json",
    connection: "close",
    ...headers,
  });
  response.end(JSON.stringify({ error: message }));
}

function rejectJsonRpc(
  response: ServerResponse,
  status: number,
  code: number,
  message: string,
  headers: Record<string, string> = {},
): void {
  response.writeHead(status, {
    "content-type": "application/json",
    ...headers,
  });
  response.end(
    JSON.stringify({ jsonrpc: "2.0", error: { code, message }, id: null }),
  );
}

const BATCHES_REMOVED_IN = "2025-06-18";

function declaredProtocolVersions(
  request: IncomingMessage,
  batch: readonly unknown[],
): string[] {
  const header = request.headers["mcp-protocol-version"];
  const initialize = batch.find(
    (message): message is { params?: { protocolVersion?: unknown } } =>
      typeof message === "object" &&
      message !== null &&
      (message as { method?: unknown }).method === "initialize",
  );
  const requested = initialize?.params?.protocolVersion;
  const negotiated =
    typeof requested !== "string"
      ? undefined
      : (SUPPORTED_PROTOCOL_VERSIONS as readonly string[]).includes(requested)
        ? requested
        : LATEST_PROTOCOL_VERSION;
  const versions = [
    ...(typeof header === "string" ? [header] : []),
    ...(negotiated !== undefined ? [negotiated] : []),
  ];
  return versions.length > 0 ? versions : [DEFAULT_NEGOTIATED_PROTOCOL_VERSION];
}

async function readBodyWithin(
  request: IncomingMessage,
  limit: number,
  refuse: () => void,
): Promise<Buffer | undefined> {
  if (Number(request.headers["content-length"]) > limit) {
    refuse();
    return undefined;
  }
  const chunks: Buffer[] = [];
  let received = 0;
  for await (const chunk of request) {
    const bytes = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
    received += bytes.byteLength;
    if (received > limit) {
      refuse();
      return undefined;
    }
    chunks.push(bytes);
  }
  return Buffer.concat(chunks);
}

const ANSWERED = Symbol("answered");

async function readMcpBody(
  request: IncomingMessage,
  response: ServerResponse,
): Promise<unknown> {
  if (
    request.method?.toUpperCase() !== "POST" ||
    !isJsonContentType(request.headers["content-type"] ?? null)
  ) {
    return undefined;
  }
  const limit = MCP_LIMITS.requestBodyBytes;
  const bytes = await readBodyWithin(request, limit, () =>
    rejectJsonRpc(
      response,
      413,
      -32000,
      `Payload Too Large: Request body must not exceed ${limit} bytes`,
      { connection: "close" },
    ),
  );
  if (bytes === undefined) return ANSWERED;
  let body: unknown;
  try {
    body = JSON.parse(bytes.toString("utf8"));
  } catch {
    rejectJsonRpc(response, 400, -32700, "Parse error: Invalid JSON");
    return ANSWERED;
  }
  if (Array.isArray(body)) {
    const version = declaredProtocolVersions(request, body).find(
      (declared) =>
        /^\d{4}-\d{2}-\d{2}$/.test(declared) && declared >= BATCHES_REMOVED_IN,
    );
    if (version !== undefined) {
      rejectJsonRpc(
        response,
        400,
        -32600,
        `Invalid Request: JSON-RPC batches are not supported in protocol version ${version}. Send one JSON-RPC message per POST.`,
      );
      return ANSWERED;
    }
  }
  return body;
}

async function answerIdentify(
  request: IncomingMessage,
  response: ServerResponse,
  port: number,
  token: string,
): Promise<void> {
  if (request.method?.toUpperCase() !== "POST") {
    reject(response, 405, "Method not allowed.", { allow: "POST" });
    return;
  }
  const bytes = await readBodyWithin(
    request,
    MCP_IDENTIFY_MAX_QUESTION_BYTES,
    () => reject(response, 413, "The question is too large."),
  );
  if (bytes === undefined) return;
  let question: unknown;
  try {
    question = JSON.parse(bytes.toString("utf8"));
  } catch {
    question = undefined;
  }
  const answer = answerMcpIdentityQuestion(question, port, token);
  if (answer.status !== 200) {
    reject(response, answer.status, answer.error);
    return;
  }
  response.writeHead(200, {
    "content-type": "application/json",
    connection: "close",
  });
  response.end(JSON.stringify({ proof: answer.proof }));
}

function listen(server: Server, port: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const onError = (error: Error) => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = () => {
      server.off("error", onError);
      resolve();
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(port, MCP_LOOPBACK_ADDRESS);
  });
}

export class McpHttpServer {
  private closed = false;

  private constructor(
    private readonly server: Server,
    private readonly handler: McpHttpHandler,
    readonly port: number,
  ) {}

  get url(): string {
    return mcpEndpointUrl(this.port);
  }

  static async start(options: McpHttpServerOptions): Promise<McpHttpServer> {
    const reportError = (error: unknown) =>
      options.onError?.(
        error instanceof Error ? error : new Error(String(error)),
      );
    const authorities = new WeakMap<AuthInfo, McpRequestAuthority>();
    const handler = createMcpHandler(
      (context) =>
        options.createMcpServer(
          (context.authInfo && authorities.get(context.authInfo)) ?? REVOKED,
        ),
      {
        onerror: reportError,
        maxRequestBodySize: MCP_LIMITS.requestBodyBytes,
      },
    );
    const serveMcp = toNodeHandler(handler, {
      onerror: reportError,
      maxRequestBodySize: MCP_LIMITS.requestBodyBytes,
    });
    let port = 0;
    let instance: McpHttpServer | undefined;
    let active = 0;
    const headerTimers = new Map<Socket, ReturnType<typeof setTimeout>>();
    const clearHeaderTimer = (socket: Socket) => {
      clearTimeout(headerTimers.get(socket));
      headerTimers.delete(socket);
    };
    const server = createServer(
      {
        headersTimeout: HEADER_TIMEOUT_MS,
        requestTimeout: 0,
        connectionsCheckingInterval: 1_000,
      },
      (request, response) => {
        clearHeaderTimer(request.socket);
        if (active >= MAX_HTTP_REQUESTS) {
          reject(
            response,
            503,
            "Too many MCP HTTP requests. Try again shortly.",
          );
          return;
        }
        active += 1;
        const exchange = new AbortController();
        const socket = request.socket;
        const closed = () => {
          if (response.writableFinished) return;
          exchange.abort(
            new DOMException(
              "The MCP client closed the connection.",
              "AbortError",
            ),
          );
        };
        response.once("close", closed);
        socket.once("close", closed);
        if (socket.destroyed) closed();
        let bodyExpired = false;
        const bodyTimer = setTimeout(() => {
          if (request.complete || response.headersSent) return;
          bodyExpired = true;
          response.once("finish", () => request.socket.destroy());
          reject(response, 408, "The MCP request body took too long.");
        }, BODY_TIMEOUT_MS);
        request.once("end", () => clearTimeout(bodyTimer));
        const token = options.getToken();
        void McpHttpServer.handle(request, response, port, token, async () => {
          const auth: AuthInfo = { token: "", clientId: "", scopes: [] };
          authorities.set(auth, {
            isStillAuthorized: () =>
              instance?.closed === false && options.getToken() === token,
            signal: exchange.signal,
          });
          (request as IncomingMessage & { auth?: AuthInfo }).auth = auth;
          const body = await readMcpBody(request, response);
          if (body === ANSWERED) return;
          return serveMcp(request, response, body);
        })
          .catch((error: unknown) => {
            if (bodyExpired || exchange.signal.aborted) return;
            reportError(error);
            if (!response.headersSent) {
              reject(response, 500, "Internal server error.");
            } else {
              response.destroy();
            }
          })
          .finally(() => {
            clearTimeout(bodyTimer);
            socket.off("close", closed);
            active -= 1;
          });
      },
    );
    server.maxConnections = MAX_HTTP_CONNECTIONS;
    const headerTimeout = (socket: Socket) => {
      clearHeaderTimer(socket);
      socket.end(
        "HTTP/1.1 408 Request Timeout\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
      );
      socket.destroySoon();
    };
    server.on("connection", (socket) => {
      headerTimers.set(
        socket,
        setTimeout(() => headerTimeout(socket), HEADER_TIMEOUT_MS),
      );
      socket.once("close", () => clearHeaderTimer(socket));
    });
    server.on("clientError", (error: NodeJS.ErrnoException, socket) => {
      if (
        error.code === "ERR_HTTP_REQUEST_TIMEOUT" &&
        socket instanceof Socket &&
        headerTimers.has(socket)
      ) {
        headerTimeout(socket);
      } else {
        socket.destroy();
      }
    });
    try {
      await listen(server, options.port);
    } catch (error) {
      const state = PORT_PROBLEM_CODES.get(
        (error as NodeJS.ErrnoException).code,
      );
      if (options.port !== 0 && state) {
        throw new McpPortError({ state, port: options.port });
      }
      throw error;
    }
    port = (server.address() as AddressInfo).port;
    instance = new McpHttpServer(server, handler, port);
    return instance;
  }

  private static async handle(
    request: IncomingMessage,
    response: ServerResponse,
    port: number,
    token: string,
    serve: () => Promise<void>,
  ): Promise<void> {
    if (!isLoopbackHostHeader(request.headers.host, port)) {
      reject(response, 403, "Host is not allowed.");
      return;
    }
    if (!isAllowedMcpOrigin(request.headers.origin)) {
      reject(response, 403, "Origin is not allowed.");
      return;
    }
    const pathname = new URL(request.url ?? "/", "http://localhost").pathname;
    if (pathname === MCP_IDENTIFY_PATH) {
      await answerIdentify(request, response, port, token);
      return;
    }
    if (!isAuthorizedMcpRequest(request.headers.authorization, token)) {
      reject(response, 401, "A valid bearer token is required.", {
        "www-authenticate": "Bearer",
      });
      return;
    }
    if (pathname !== MCP_ENDPOINT_PATH) {
      reject(response, 404, "Not found.");
      return;
    }
    await serve();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const stopped = new Promise<void>((resolve) => {
      this.server.close(() => resolve());
    });
    await this.handler.close().catch(() => undefined);
    this.server.closeAllConnections();
    await stopped;
  }
}
