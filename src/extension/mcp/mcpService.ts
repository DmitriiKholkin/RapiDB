import { randomBytes } from "node:crypto";
import * as vscode from "vscode";
import type { ConnectionManager } from "../connectionManager";
import { writeClipboardText } from "../utils/clipboard";
import { logger } from "../utils/logger";
import { MCP_SERVER_NAME, mcpEndpointUrl } from "./mcpEndpoint";
import type { McpHttpServer, McpPortProblem } from "./mcpHttpServer";
import { isRapiDbMcpServerOn } from "./mcpIdentity";
import { MCP_LIMITS } from "./mcpLimits";
import { McpToolService } from "./mcpTools";

function httpServer(): typeof import("./mcpHttpServer") {
  return require("./mcpHttpServer");
}

function mcpServer(): typeof import("./mcpServer") {
  return require("./mcpServer");
}

export const MCP_DEFINITION_PROVIDER_ID = "rapidb.mcpServer";
export const MCP_TOKEN_SECRET_KEY = "rapidb.mcp.token";

const MCP_TOKEN_BYTES = 32;
const TOKEN_PATTERN = /^[A-Za-z0-9_-]{43,}$/;

function createToken(): string {
  return randomBytes(MCP_TOKEN_BYTES).toString("base64url");
}

type McpServedElsewhere = {
  state: "servedElsewhere";
  port: number;
  url: string;
};

export type McpServiceStatus =
  | { state: "running"; url: string; port: number }
  | McpServedElsewhere
  | McpPortProblem
  | { state: "disabled" | "starting" | "untrusted" | "stopped" };

export function isMcpServed(
  status: McpServiceStatus,
): status is Extract<McpServiceStatus, { url: string }> {
  return status.state === "running" || status.state === "servedElsewhere";
}

const PORT_RETRY_MS = 5_000;

function readSettings(): {
  enabled: boolean;
  port: number;
  invalidPort?: string;
} {
  const configuration = vscode.workspace.getConfiguration("rapidb");
  const port = configuration.get<unknown>("mcp.port", 0);
  const valid =
    typeof port === "number" &&
    Number.isInteger(port) &&
    port >= 0 &&
    port <= 65535;
  return {
    enabled: configuration.get<boolean>("mcp.enabled", false) === true,
    port: valid ? port : 0,
    ...(valid ? {} : { invalidPort: JSON.stringify(port) }),
  };
}

function portProblemMessage({ state, port }: McpPortProblem): string {
  switch (state) {
    case "portInUse":
      return `The RapiDB MCP server is not running in this window: port ${port}, set in rapidb.mcp.port, is already in use, for example by another VS Code window. RapiDB does not listen on another port instead, so that clients set up for ${port} do not send their token somewhere unexpected. It starts by itself once the port is free. Close what uses the port, choose another port, or set rapidb.mcp.port to 0 for a free port on every start.`;
    case "portDenied":
      return `The RapiDB MCP server is not running in this window: port ${port}, set in rapidb.mcp.port, is not allowed by the system (permission denied). On macOS and Linux, ports below 1024 need administrator rights, and Windows reserves some port ranges. Choose another port, for example one from 1024 to 65535, or set rapidb.mcp.port to 0 for a free port on every start.`;
  }
}

export function mcpStatusMessage(status: McpServiceStatus): string {
  switch (status.state) {
    case "running":
      return `The RapiDB MCP server is running at ${status.url}.`;
    case "servedElsewhere":
      return `Another VS Code window serves RapiDB MCP on port ${status.port} (rapidb.mcp.port), so this window runs no server of its own and takes the port over once that window lets it go. MCP clients reach the connections through that window, and requests to confirm writes appear there. Set rapidb.mcp.port to 0 to run a server in every window.`;
    case "starting":
      return "The RapiDB MCP server is starting.";
    case "disabled":
      return "The RapiDB MCP server is turned off. Enable the rapidb.mcp.enabled setting first.";
    case "untrusted":
      return "The RapiDB MCP server does not run in an untrusted workspace.";
    case "stopped":
      return "The RapiDB MCP server could not be started. See Output › RapiDB for the reason.";
    case "portInUse":
    case "portDenied":
      return portProblemMessage(status);
  }
}

export class McpService {
  private readonly tools: McpToolService;
  private readonly version: string;
  private readonly subscriptions: vscode.Disposable[] = [];
  private readonly definitionsChanged = new vscode.EventEmitter<void>();
  private readonly statusChanged = new vscode.EventEmitter<void>();
  readonly onDidChangeStatus = this.statusChanged.event;
  private pendingRefreshes = 0;
  private server: McpHttpServer | undefined;
  private configuredPort = 0;
  private token = "";
  private resetPendingFrom?: string;
  private transition: Promise<void> = Promise.resolve();
  private disposed = false;
  private watchingToken = false;
  private tokenRead?: Promise<"valid" | "missing" | "unavailable">;
  private portOutcome: McpPortProblem | McpServedElsewhere | undefined;
  private readonly warnedPortProblems = new Set<string>();
  private warnedInvalidPort: string | undefined;
  private readonly portRetryMs: number;
  private portRetry: ReturnType<typeof setTimeout> | undefined;

  constructor(
    private readonly context: vscode.ExtensionContext,
    connectionManager: ConnectionManager,
    options: { portRetryMs?: number } = {},
  ) {
    this.portRetryMs = options.portRetryMs ?? PORT_RETRY_MS;
    this.tools = new McpToolService({ connectionManager });
    this.version = String(
      (context.extension?.packageJSON as { version?: unknown } | undefined)
        ?.version ?? "0.0.0",
    );
    this.subscriptions.push(
      this.definitionsChanged,
      this.statusChanged,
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
    if (this.pendingRefreshes > 0) return { state: "starting" };
    return this.portOutcome ? { ...this.portOutcome } : { state: "stopped" };
  }

  refresh(): Promise<void> {
    return this.queueApply({ quiet: false });
  }

  private queueApply({ quiet }: { quiet: boolean }): Promise<void> {
    if (!quiet) {
      this.pendingRefreshes += 1;
      this.statusChanged.fire();
    }
    let before = "";
    this.transition = this.transition
      .then(() => {
        before = JSON.stringify(this.getStatus());
        return this.applySettings();
      })
      .catch((error: unknown) => {
        this.portOutcome = undefined;
        logger.error("RapiDB MCP server could not be updated", error);
      })
      .then(() => {
        if (!quiet) this.pendingRefreshes -= 1;
        if (!quiet || JSON.stringify(this.getStatus()) !== before) {
          this.statusChanged.fire();
        }
      });
    return this.transition;
  }

  async copyClientConfig(): Promise<void> {
    await this.refresh();
    const status = this.getStatus();
    if (!isMcpServed(status)) {
      if (status.state === "untrusted") {
        void vscode.window.showWarningMessage(mcpStatusMessage(status));
        return;
      }
      const openSettings = "Open Settings";
      const choice = await vscode.window.showWarningMessage(
        mcpStatusMessage(status),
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
        status.state === "servedElsewhere"
          ? " It reaches the server of another VS Code window, where requests to confirm writes appear."
          : this.configuredPort === 0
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
    this.transition = this.transition.then(async () => {
      const previous = this.resetPendingFrom ?? this.token;
      try {
        await this.context.secrets.store(MCP_TOKEN_SECRET_KEY, createToken());
      } catch (error) {
        logger.error("RapiDB MCP token could not be reset", error);
        return;
      }
      stored = true;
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
    clearTimeout(this.portRetry);
    this.portRetry = undefined;
    const settings = readSettings();
    const shouldRun =
      !this.disposed && settings.enabled && vscode.workspace.isTrusted === true;
    if (this.server && (!shouldRun || settings.port !== this.configuredPort)) {
      const server = this.server;
      this.server = undefined;
      this.statusChanged.fire();
      await server.close();
      await this.tools.whenIdle(MCP_LIMITS.shutdownGraceMs);
      await this.tools.closeSessions();
      logger.info("RapiDB MCP server stopped");
      this.definitionsChanged.fire();
    }
    if (this.disposed) await this.tools.dispose();
    if (!shouldRun) {
      this.portOutcome = undefined;
      return;
    }
    // Also while a server runs: an invalid port counts as 0, so nothing restarts.
    if (settings.invalidPort === undefined) this.warnedInvalidPort = undefined;
    else if (this.warnedInvalidPort !== String(settings.invalidPort)) {
      this.warnedInvalidPort = String(settings.invalidPort);
      this.showPortError(
        `rapidb.mcp.port is set to ${settings.invalidPort}, which is not a whole number from 0 to 65535. The RapiDB MCP server uses a free port instead, and it changes on every start.`,
      );
    }
    if (this.server) {
      if (this.resetPendingFrom !== undefined) await this.adoptStoredToken();
      return;
    }
    this.watchToken();
    await this.loadToken();
    let server: McpHttpServer;
    try {
      server = await httpServer().McpHttpServer.start({
        port: settings.port,
        getToken: () => this.token,
        createMcpServer: (request) =>
          mcpServer().createRapiDbMcpServer(
            this.tools,
            this.version,
            {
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
      if (!(error instanceof httpServer().McpPortError)) throw error;
      const { problem } = error;
      this.holdOff(
        problem.state === "portInUse" &&
          (await isRapiDbMcpServerOn(problem.port, this.token))
          ? {
              state: "servedElsewhere",
              port: problem.port,
              url: mcpEndpointUrl(problem.port),
            }
          : problem,
      );
      return;
    }
    this.portOutcome = undefined;
    if (this.disposed) {
      await server.close();
      return;
    }
    this.server = server;
    this.configuredPort = settings.port;
    logger.info(`RapiDB MCP server listening on ${server.url}`);
    this.definitionsChanged.fire();
  }

  private holdOff(outcome: McpPortProblem | McpServedElsewhere): void {
    const changed =
      this.portOutcome?.state !== outcome.state ||
      this.portOutcome.port !== outcome.port;
    this.portOutcome = outcome;
    const retry =
      outcome.state === "portDenied"
        ? ""
        : `; trying again every ${this.portRetryMs} ms`;
    if (outcome.state === "servedElsewhere") {
      if (changed) {
        logger.info(
          `RapiDB MCP server not started: port ${outcome.port} (rapidb.mcp.port) is served by another VS Code window${retry}.`,
        );
      }
    } else {
      if (changed) {
        logger.warn(
          `RapiDB MCP server not started: port ${outcome.port} (rapidb.mcp.port) ${httpServer().MCP_PORT_PROBLEM_REASONS[outcome.state]}${retry}.`,
        );
      }
      this.warnAboutPortProblem(outcome);
    }
    if (!retry) return;
    this.portRetry = setTimeout(() => {
      this.portRetry = undefined;
      if (!this.disposed) void this.queueApply({ quiet: true });
    }, this.portRetryMs);
  }

  private warnAboutPortProblem(problem: McpPortProblem): void {
    this.warnAboutPort(
      `${problem.state}:${problem.port}`,
      mcpStatusMessage(problem),
    );
  }

  private warnAboutPort(key: string, message: string): void {
    if (this.warnedPortProblems.has(key)) return;
    this.warnedPortProblems.add(key);
    this.showPortError(message);
  }

  private showPortError(message: string): void {
    const openSettings = "Open Settings";
    void Promise.resolve(
      vscode.window.showErrorMessage(message, openSettings),
    ).then((choice) =>
      choice === openSettings
        ? vscode.commands.executeCommand(
            "workbench.action.openSettings",
            "rapidb.mcp.port",
          )
        : undefined,
    );
  }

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
