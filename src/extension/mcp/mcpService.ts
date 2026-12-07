import { randomBytes } from "node:crypto";
import * as vscode from "vscode";
import type { ConnectionManager } from "../connectionManager";
import { writeClipboardText } from "../utils/clipboard";
import { logger } from "../utils/logger";
import { mcpEndpointUrl } from "./mcpEndpoint";
import {
  MCP_PORT_PROBLEM_REASONS,
  McpHttpServer,
  McpPortError,
  type McpPortProblem,
} from "./mcpHttpServer";
import { isRapiDbMcpServerOn } from "./mcpIdentity";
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

/**
 * The fixed port is held by the RapiDB MCP server of another window of this
 * editor: its clients reach the same connections through that window.
 */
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

/** Whether a server answers on the status's URL, this window's or another's. */
export function isMcpServed(
  status: McpServiceStatus,
): status is Extract<McpServiceStatus, { url: string }> {
  return status.state === "running" || status.state === "servedElsewhere";
}

/** How often a window whose fixed port is taken tries to take it. */
const PORT_RETRY_MS = 5_000;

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

function portProblemMessage({ state, port }: McpPortProblem): string {
  switch (state) {
    case "portInUse":
      return `The RapiDB MCP server is not running in this window: port ${port}, set in rapidb.mcp.port, is already in use, for example by another VS Code window. RapiDB does not listen on another port instead, so that clients set up for ${port} do not send their token somewhere unexpected. It starts by itself once the port is free. Close what uses the port, choose another port, or set rapidb.mcp.port to 0 for a free port on every start.`;
    case "portDenied":
      return `The RapiDB MCP server is not running in this window: port ${port}, set in rapidb.mcp.port, is not allowed by the system (permission denied). On macOS and Linux, ports below 1024 need administrator rights, and Windows reserves some port ranges. Choose another port, for example one from 1024 to 65535, or set rapidb.mcp.port to 0 for a free port on every start.`;
  }
}

/** One sentence or more on the status, as every RapiDB surface says it. */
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
      return "The RapiDB MCP server could not be started. See the extension host log for the reason.";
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
  /**
   * Fires when applying settings or trust begins, when a running server is
   * taken down, and when applying ends; read getStatus() then. A quiet
   * retry for a taken port fires only when the status changed. Fired from
   * within refresh(), so a listener must not call refresh() itself.
   */
  readonly onDidChangeStatus = this.statusChanged.event;
  // Calls of refresh() that have not ended yet.
  private pendingRefreshes = 0;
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
  // What the last start found when it could not listen on the fixed port:
  // a problem, or a RapiDB server of another window serving it.
  private portOutcome: McpPortProblem | McpServedElsewhere | undefined;
  // Each port problem is said once per port and reason in each window.
  private readonly warnedPortProblems = new Set<string>();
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
    // Replaced whenever the settings are applied again, so never stale here.
    return this.portOutcome ? { ...this.portOutcome } : { state: "stopped" };
  }

  /** Applies the current settings and trust state; calls run one at a time. */
  refresh(): Promise<void> {
    return this.queueApply({ quiet: false });
  }

  // A quiet run is a retry for a taken port: nothing changed that the user
  // did, so the status shows no spinner meanwhile.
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
        // Whatever the last start said about the port no longer holds, and
        // no retry is armed: the status says it could not start.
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
      // Settings cannot change the trust of a workspace.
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
    // Cleared here, not when the run was queued: a run already under way
    // may still arm a retry, and only the run applied last decides.
    clearTimeout(this.portRetry);
    this.portRetry = undefined;
    const settings = readSettings();
    const shouldRun =
      !this.disposed && settings.enabled && vscode.workspace.isTrusted === true;
    if (this.server && (!shouldRun || settings.port !== this.configuredPort)) {
      const server = this.server;
      this.server = undefined;
      // Said at once: closing can take a while, and it serves no one now.
      this.statusChanged.fire();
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
    if (!shouldRun) {
      this.portOutcome = undefined;
      return;
    }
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
      if (!(error instanceof McpPortError)) throw error;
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

  // The fixed port could not be listened on. Logged once while the reason
  // stays the same. A RapiDB server of another window is not worth an error:
  // its clients are served. A taken port is tried again quietly, so that
  // this window serves it once it is free; a port the system refuses stays
  // refused.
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
          `RapiDB MCP server not started: port ${outcome.port} (rapidb.mcp.port) ${MCP_PORT_PROBLEM_REASONS[outcome.state]}${retry}.`,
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

  // Never on another port: a client given the configured port would keep
  // sending its token there, to whatever process owns that port now. Said
  // once per port and reason in each window; the status says it until it
  // changes.
  private warnAboutPortProblem(problem: McpPortProblem): void {
    const key = `${problem.state}:${problem.port}`;
    if (this.warnedPortProblems.has(key)) return;
    this.warnedPortProblems.add(key);
    const openSettings = "Open Settings";
    void Promise.resolve(
      vscode.window.showErrorMessage(mcpStatusMessage(problem), openSettings),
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
