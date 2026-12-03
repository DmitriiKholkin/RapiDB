import { randomBytes } from "node:crypto";
import * as vscode from "vscode";
import type { ConnectionManager } from "../connectionManager";
import { writeClipboardText } from "../utils/clipboard";
import { logger } from "../utils/logger";
import { McpHttpServer, McpPortInUseError } from "./mcpHttpServer";
import { MCP_LIMITS } from "./mcpLimits";
import { createRapiDbMcpServer, MCP_SERVER_NAME } from "./mcpServer";
import { McpToolService } from "./mcpTools";

export const MCP_DEFINITION_PROVIDER_ID = "rapidb.mcpServer";
export const MCP_TOKEN_SECRET_KEY = "rapidb.mcp.token";

const MCP_TOKEN_BYTES = 32;
const TOKEN_PATTERN = /^[A-Za-z0-9_-]{43,}$/;

function createToken(): string {
  return randomBytes(MCP_TOKEN_BYTES).toString("base64url");
}

export type McpServiceStatus =
  | { state: "running"; url: string; port: number }
  | { state: "portInUse"; port: number }
  | { state: "disabled" | "untrusted" | "stopped" };

function readSettings(): { enabled: boolean; port: number } {
  const configuration = vscode.workspace.getConfiguration("rapidb");
  const port = configuration.get<number>("mcp.port", 0);
  return {
    enabled: configuration.get<boolean>("mcp.enabled", false) === true,
    port:
      typeof port === "number" &&
      Number.isInteger(port) &&
      port >= 0 &&
      port <= 65535
        ? port
        : 0,
  };
}

function portInUseMessage(port: number): string {
  return `The RapiDB MCP server is not running in this window: port ${port}, set in rapidb.mcp.port, is already in use, for example by another VS Code window. RapiDB does not listen on another port instead, so that clients set up for ${port} do not send their token somewhere unexpected. Close what uses the port, choose another port, or set rapidb.mcp.port to 0 for a free port on every start.`;
}

export class McpService {
  private readonly tools: McpToolService;
  private readonly version: string;
  private readonly subscriptions: vscode.Disposable[] = [];
  private readonly definitionsChanged = new vscode.EventEmitter<void>();
  private server: McpHttpServer | undefined;
  private configuredPort = 0;
  private token = "";
  // After a successful store, do not accept the previous token again while
  // waiting for a verified replacement.
  private resetPendingFrom?: string;
  private transition: Promise<void> = Promise.resolve();
  private disposed = false;
  private watchingToken = false;
  // A superseded read follows its replacement rather than applying an
  // older snapshot of Secret Storage.
  private tokenRead?: Promise<"valid" | "missing" | "unavailable">;
  // The fixed port that was in use at the last start, if one was.
  private portInUse: number | undefined;
  private readonly warnedPorts = new Set<number>();

  constructor(
    private readonly context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
  ) {
    this.tools = new McpToolService({ connectionManager });
    this.version = String(
      (context.extension?.packageJSON as { version?: unknown } | undefined)
        ?.version ?? "0.0.0",
    );
    this.subscriptions.push(
      this.definitionsChanged,
      vscode.workspace.onDidChangeConfiguration((event) => {
        if (event.affectsConfiguration("rapidb.mcp")) void this.refresh();
      }),
      vscode.workspace.onDidGrantWorkspaceTrust(() => void this.refresh()),
    );
    this.registerDefinitionProvider();
    void this.refresh();
  }

  getStatus(): McpServiceStatus {
    if (this.server) {
      return {
        state: "running",
        url: this.server.url,
        port: this.server.port,
      };
    }
    const settings = readSettings();
    if (!settings.enabled) return { state: "disabled" };
    if (!vscode.workspace.isTrusted) return { state: "untrusted" };
    return this.portInUse !== undefined && this.portInUse === settings.port
      ? { state: "portInUse", port: this.portInUse }
      : { state: "stopped" };
  }

  /** Applies the current settings and trust state; calls run one at a time. */
  refresh(): Promise<void> {
    this.transition = this.transition
      .then(() => this.applySettings())
      .catch((error: unknown) => {
        logger.error("RapiDB MCP server could not be updated", error);
      });
    return this.transition;
  }

  async copyClientConfig(): Promise<void> {
    await this.refresh();
    const status = this.getStatus();
    if (status.state !== "running") {
      if (status.state === "untrusted") {
        void vscode.window.showWarningMessage(
          "The RapiDB MCP server does not run in an untrusted workspace.",
        );
        return;
      }
      const openSettings = "Open Settings";
      const choice = await vscode.window.showWarningMessage(
        status.state === "disabled"
          ? "The RapiDB MCP server is turned off. Enable the rapidb.mcp.enabled setting first."
          : status.state === "portInUse"
            ? portInUseMessage(status.port)
            : "The RapiDB MCP server could not be started. See the extension host log for the reason.",
        openSettings,
      );
      if (choice === openSettings) {
        await vscode.commands.executeCommand(
          "workbench.action.openSettings",
          "rapidb.mcp",
        );
      }
      return;
    }
    if (!this.token) {
      void vscode.window.showWarningMessage(
        "The RapiDB MCP token reset is pending verification in this window. No client config was copied.",
      );
      return;
    }
    await writeClipboardText(
      `${JSON.stringify(
        {
          mcpServers: {
            [MCP_SERVER_NAME]: {
              type: "http",
              url: status.url,
              headers: { Authorization: `Bearer ${this.token}` },
            },
          },
        },
        null,
        2,
      )}\n`,
    );
    void vscode.window.showInformationMessage(
      `RapiDB MCP config copied. It contains a secret token that grants access to every connection enabled for MCP: do not commit or share it.${
        this.configuredPort === 0
          ? " The port changes on every start; set rapidb.mcp.port to keep the URL stable."
          : ""
      }`,
    );
  }

  async resetToken(): Promise<void> {
    const reset = "Reset Token";
    const choice = await vscode.window.showWarningMessage(
      "Reset the RapiDB MCP token?",
      {
        modal: true,
        detail:
          "From then on, requests with the current token are refused, in this window at once and in other windows as soon as they learn of the new one; a request already accepted finishes, but a write it asks for no longer runs. This affects every MCP client that uses the current token, including every config copied with Copy MCP Config: copy the config again for those clients. VS Code receives the new token by itself.",
      },
      reset,
    );
    if (choice !== reset) return;
    let stored = false;
    // Queued behind a pending start or stop, which reads the stored token.
    this.transition = this.transition.then(async () => {
      const previous = this.resetPendingFrom ?? this.token;
      try {
        // Stored first: a token that cannot be saved would let the old one
        // come back after a restart, so nothing changes in that case.
        await this.context.secrets.store(MCP_TOKEN_SECRET_KEY, createToken());
      } catch (error) {
        logger.error("RapiDB MCP token could not be reset", error);
        return;
      }
      stored = true;
      // A successful store may complete after another window changed the
      // value. Refuse requests until a fresh read verifies the replacement.
      this.resetPendingFrom = previous;
      this.setToken("");
      await this.adoptStoredToken();
    });
    await this.transition;
    if (!stored) {
      void vscode.window.showErrorMessage(
        `The RapiDB MCP token was not reset because Secret Storage could not be written.${this.resetPendingFrom !== undefined ? " The earlier reset is still pending verification; this window refuses all tokens." : " The current token is unchanged."}`,
      );
      return;
    }
    if (this.resetPendingFrom !== undefined) {
      logger.warn(
        "RapiDB MCP token reset is pending Secret Storage verification",
      );
      void vscode.window.showErrorMessage(
        "The RapiDB MCP token reset is pending: Secret Storage could not verify the replacement. This window refuses all tokens until verification succeeds.",
      );
      return;
    }
    logger.info("RapiDB MCP token was reset");
    void vscode.window.showInformationMessage(
      "The RapiDB MCP token was reset. This window now refuses the old token.",
    );
  }

  /**
   * Stops the server, gives running calls a moment to notice that they were
   * aborted, and closes MCP's own database handles.
   */
  async stop(): Promise<void> {
    if (this.disposed) return this.transition;
    this.disposed = true;
    for (const subscription of this.subscriptions.splice(0)) {
      subscription.dispose();
    }
    await this.refresh();
  }

  dispose(): void {
    void this.stop();
  }

  private async applySettings(): Promise<void> {
    const settings = readSettings();
    const shouldRun =
      !this.disposed && settings.enabled && vscode.workspace.isTrusted === true;
    if (this.server && (!shouldRun || settings.port !== this.configuredPort)) {
      const server = this.server;
      this.server = undefined;
      await server.close();
      // Closing aborts the requests; the calls behind them notice a moment
      // later. They are given that moment, and MCP's own database handles
      // are closed whether or not they took it.
      await this.tools.whenIdle(MCP_LIMITS.shutdownGraceMs);
      await this.tools.closeSessions();
      logger.info("RapiDB MCP server stopped");
      this.definitionsChanged.fire();
    }
    if (this.disposed) await this.tools.dispose();
    if (!shouldRun) return;
    if (this.server) {
      if (this.resetPendingFrom !== undefined) await this.adoptStoredToken();
      return;
    }
    // Listening first: a token another window stores while this one reads
    // or creates its own is not missed.
    this.watchToken();
    await this.loadToken();
    let server: McpHttpServer;
    try {
      server = await McpHttpServer.start({
        port: settings.port,
        getToken: () => this.token,
        createMcpServer: (request) =>
          createRapiDbMcpServer(
            this.tools,
            this.version,
            {
              // Read again before a confirmed write runs.
              isCurrent: () =>
                request.isStillAuthorized() &&
                !this.disposed &&
                vscode.workspace.isTrusted === true,
            },
            request.signal,
          ),
        onError: (error) => logger.warn(`RapiDB MCP server: ${error.message}`),
      });
    } catch (error) {
      if (!(error instanceof McpPortInUseError)) throw error;
      this.portInUse = error.port;
      logger.warn(
        `RapiDB MCP server not started: port ${error.port} (rapidb.mcp.port) is already in use.`,
      );
      this.warnAboutPortInUse(error.port);
      return;
    }
    this.portInUse = undefined;
    if (this.disposed) {
      await server.close();
      return;
    }
    this.server = server;
    this.configuredPort = settings.port;
    logger.info(`RapiDB MCP server listening on ${server.url}`);
    this.definitionsChanged.fire();
  }

  // Never on another port: a client given the configured port would keep
  // sending its token there, to whatever process owns that port now. Said
  // once per port in each window; the status says it until it changes.
  private warnAboutPortInUse(port: number): void {
    if (this.warnedPorts.has(port)) return;
    this.warnedPorts.add(port);
    const openSettings = "Open Settings";
    void Promise.resolve(
      vscode.window.showErrorMessage(portInUseMessage(port), openSettings),
    ).then((choice) =>
      choice === openSettings
        ? vscode.commands.executeCommand(
            "workbench.action.openSettings",
            "rapidb.mcp.port",
          )
        : undefined,
    );
  }

  // Persisted so that a client configured once keeps working after a
  // restart. Every window of this editor that shares its Secret Storage
  // shares the token.
  private async loadToken(): Promise<void> {
    const status = await this.adoptStoredToken();
    if (status === "valid" || this.resetPendingFrom !== undefined) return;
    const created = createToken();
    if (status === "missing") {
      try {
        await this.context.secrets.store(MCP_TOKEN_SECRET_KEY, created);
        await this.adoptStoredToken();
      } catch {
        logger.warn(
          "RapiDB MCP token could not be saved to Secret Storage; it is valid for this session only.",
        );
      }
    } else {
      logger.warn(
        "RapiDB MCP token could not be read from Secret Storage; a token for this session only is used.",
      );
    }
    this.token ||= created;
  }

  // Two windows starting together can each create a token; the one that
  // ends up stored is the one every window has to accept.
  private watchToken(): void {
    if (this.watchingToken) return;
    this.watchingToken = true;
    this.subscriptions.push(
      this.context.secrets.onDidChange((event) => {
        if (event.key === MCP_TOKEN_SECRET_KEY) void this.adoptStoredToken();
      }),
    );
  }

  private adoptStoredToken(): Promise<"valid" | "missing" | "unavailable"> {
    const read: Promise<"valid" | "missing" | "unavailable"> = Promise.resolve()
      .then(() => this.context.secrets.get(MCP_TOKEN_SECRET_KEY))
      .then(
        (stored) => {
          if (this.tokenRead && this.tokenRead !== read) return this.tokenRead;
          if (!stored || !TOKEN_PATTERN.test(stored)) return "missing";
          if (stored === this.resetPendingFrom) return "unavailable";
          this.resetPendingFrom = undefined;
          this.setToken(stored);
          return "valid";
        },
        () =>
          this.tokenRead && this.tokenRead !== read
            ? this.tokenRead
            : "unavailable",
      );
    this.tokenRead = read;
    return read;
  }

  private setToken(token: string): void {
    if (token === this.token) return;
    this.token = token;
    if (this.server) this.definitionsChanged.fire();
  }

  // Editors built on older or modified VS Code versions have no MCP API;
  // their users connect clients with the copied config instead.
  private registerDefinitionProvider(): void {
    try {
      const lm = (vscode as { lm?: Partial<typeof vscode.lm> }).lm;
      if (
        typeof lm?.registerMcpServerDefinitionProvider !== "function" ||
        typeof vscode.McpHttpServerDefinition !== "function"
      ) {
        return;
      }
      this.subscriptions.push(
        lm.registerMcpServerDefinitionProvider(MCP_DEFINITION_PROVIDER_ID, {
          onDidChangeMcpServerDefinitions: this.definitionsChanged.event,
          provideMcpServerDefinitions: () =>
            this.server && this.token
              ? [
                  new vscode.McpHttpServerDefinition(
                    "RapiDB",
                    vscode.Uri.parse(this.server.url),
                    { Authorization: `Bearer ${this.token}` },
                    this.version,
                  ),
                ]
              : [],
        }),
      );
    } catch (error) {
      logger.warn(
        `RapiDB MCP server could not be announced to the editor: ${String(error)}`,
      );
    }
  }
}
