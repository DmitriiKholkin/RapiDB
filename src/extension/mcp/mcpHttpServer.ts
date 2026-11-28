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
  type McpHttpHandler,
  type McpServer,
} from "@modelcontextprotocol/server";
import { MCP_LIMITS } from "./mcpLimits";

export const MCP_LOOPBACK_ADDRESS = "127.0.0.1";
export const MCP_ENDPOINT_PATH = "/mcp";

const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "localhost", "[::1]"]);
const MAX_HTTP_CONNECTIONS = 64;
const MAX_HTTP_REQUESTS = 40;
const HEADER_TIMEOUT_MS = 5_000;
const BODY_TIMEOUT_MS = 5_000;

/** What one authorized request may still rely on while it runs. */
export interface McpRequestAuthority {
  /**
   * False once the server was closed or the token the request presented is
   * no longer the valid one.
   */
  isStillAuthorized(): boolean;
}

const REVOKED: McpRequestAuthority = { isStillAuthorized: () => false };

export interface McpHttpServerOptions {
  /** Preferred port; 0 lets the system choose a free one. */
  port: number;
  /** Read on every request, so a replaced token takes effect at once. */
  getToken: () => string;
  createMcpServer: (request: McpRequestAuthority) => McpServer;
  onError?: (error: Error) => void;
}

/**
 * The port asked for is in use. A server is never started on another one
 * instead: clients set up for that port would keep sending their token to
 * whatever owns it.
 */
export class McpPortInUseError extends Error {
  constructor(readonly port: number) {
    super(`Port ${port} is already in use.`);
    this.name = "McpPortInUseError";
  }
}

function digest(value: string): Buffer {
  return createHash("sha256").update(value, "utf8").digest();
}

// Hashing first gives timingSafeEqual inputs of one length, so neither the
// token nor its length can be learned from how long a comparison takes.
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

// A page that rebinds its own name to 127.0.0.1 still sends that name here.
export function isLoopbackHostHeader(
  host: string | undefined,
  port: number,
): boolean {
  return (
    host === `${MCP_LOOPBACK_ADDRESS}:${port}` || host === `localhost:${port}`
  );
}

// MCP clients are not browsers and send no Origin. A browser always names the
// page that issued a cross-origin request, and none of those may reach this.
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
    return `http://${MCP_LOOPBACK_ADDRESS}:${this.port}${MCP_ENDPOINT_PATH}`;
  }

  static async start(options: McpHttpServerOptions): Promise<McpHttpServer> {
    const reportError = (error: unknown) =>
      options.onError?.(
        error instanceof Error ? error : new Error(String(error)),
      );
    // The SDK hands the request's AuthInfo object through to the factory
    // unchanged; it carries nothing but its identity.
    const authorities = new WeakMap<AuthInfo, McpRequestAuthority>();
    // A fresh protocol server per request: nothing is kept between requests,
    // so there is no session an attacker could ride on.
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
        // The body has a separate, absolute deadline below.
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
        let bodyExpired = false;
        const bodyTimer = setTimeout(() => {
          if (request.complete || response.headersSent) return;
          bodyExpired = true;
          response.once("finish", () => request.socket.destroy());
          reject(response, 408, "The MCP request body took too long.");
        }, BODY_TIMEOUT_MS);
        request.once("end", () => clearTimeout(bodyTimer));
        const token = options.getToken();
        void McpHttpServer.handle(request, response, port, token, () => {
          const auth: AuthInfo = { token: "", clientId: "", scopes: [] };
          authorities.set(auth, {
            isStillAuthorized: () =>
              instance?.closed === false && options.getToken() === token,
          });
          (request as IncomingMessage & { auth?: AuthInfo }).auth = auth;
          return serveMcp(request, response);
        })
          .catch((error: unknown) => {
            if (bodyExpired) return;
            reportError(error);
            if (!response.headersSent) {
              reject(response, 500, "Internal server error.");
            } else {
              response.destroy();
            }
          })
          .finally(() => {
            clearTimeout(bodyTimer);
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
      // Node's parser has a deadline too. Only send a raw 408 if this
      // socket has never served a request (no response to interleave).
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
      if (
        options.port !== 0 &&
        (error as NodeJS.ErrnoException).code === "EADDRINUSE"
      ) {
        throw new McpPortInUseError(options.port);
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
    if (!isAuthorizedMcpRequest(request.headers.authorization, token)) {
      reject(response, 401, "A valid bearer token is required.", {
        "www-authenticate": "Bearer",
      });
      return;
    }
    if (
      new URL(request.url ?? "/", "http://localhost").pathname !==
      MCP_ENDPOINT_PATH
    ) {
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
    // Aborts requests in flight. Their handlers observe that asynchronously,
    // possibly after this returns; each one cancels only its own operation.
    await this.handler.close().catch(() => undefined);
    this.server.closeAllConnections();
    await stopped;
  }
}
