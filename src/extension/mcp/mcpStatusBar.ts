import * as vscode from "vscode";
import { RAPIDB_COMMANDS as CMD } from "../../shared/commandIds";
import type { ConnectionConfig } from "../../shared/connectionConfig";
import {
  isMcpServed,
  type McpServiceStatus,
  mcpStatusMessage,
} from "./mcpService";

export interface McpStatusSource {
  getStatus(): McpServiceStatus;
  readonly onDidChangeStatus: vscode.Event<void>;
}

export interface McpExposureSource {
  getConnections(): ConnectionConfig[];
  isConnectionExposedToMcp(connection: ConnectionConfig): boolean;
  isConnectionWritableByMcp(connection: ConnectionConfig): boolean;
  readonly onDidChangeConnections: vscode.Event<void>;
}

/** How each state looks; `summary` is what a screen reader hears. */
const LOOKS: Record<
  McpServiceStatus["state"],
  { icon: string; summary: string; background?: string }
> = {
  disabled: { icon: "circle-slash", summary: "turned off" },
  starting: { icon: "loading~spin", summary: "starting" },
  running: { icon: "radio-tower", summary: "running" },
  servedElsewhere: {
    icon: "radio-tower",
    summary: "served by another window",
    background: "statusBarItem.warningBackground",
  },
  portInUse: {
    icon: "error",
    summary: "port in use",
    background: "statusBarItem.errorBackground",
  },
  portDenied: {
    icon: "error",
    summary: "port not allowed",
    background: "statusBarItem.errorBackground",
  },
  untrusted: { icon: "shield", summary: "untrusted workspace" },
  stopped: {
    icon: "warning",
    summary: "not started",
    background: "statusBarItem.warningBackground",
  },
};

function exposureSummary(manager: McpExposureSource): string {
  const exposed = manager
    .getConnections()
    .filter((connection) => manager.isConnectionExposedToMcp(connection));
  const writable = exposed.filter((connection) =>
    manager.isConnectionWritableByMcp(connection),
  ).length;
  if (exposed.length === 0) return "No connection is open to MCP.";
  const count =
    exposed.length === 1 ? "1 connection" : `${exposed.length} connections`;
  return writable === 0
    ? `${count} open to MCP, all read-only.`
    : `${count} open to MCP, ${writable} of them read-write.`;
}

/** The actions behind the status bar item, offered as a Quick Pick. */
export async function showMcpActions(service: McpStatusSource): Promise<void> {
  const status = service.getStatus();
  type Action = vscode.QuickPickItem & {
    run: [command: string, ...args: unknown[]];
  };
  // A config is only worth copying while a server answers on its URL.
  const copy: Action = {
    label: "$(copy) Copy MCP Config",
    run: [CMD.copyMcpConfig],
  };
  const actions: Action[] = [
    ...(isMcpServed(status) ? [copy] : []),
    { label: "$(key) Reset MCP Token", run: [CMD.resetMcpToken] },
    {
      label: "$(gear) Open MCP Settings",
      run: ["workbench.action.openSettings", "rapidb.mcp"],
    },
  ];
  const choice = await vscode.window.showQuickPick(actions, {
    title: `RapiDB MCP: ${LOOKS[status.state].summary}`,
  });
  if (!choice) return;
  const [command, ...args] = choice.run;
  await vscode.commands.executeCommand(command, ...args);
}

/**
 * Shows the state of the MCP server of this window while the server is
 * turned on; a click opens its actions.
 */
export function createMcpStatusBarItem(
  service: McpStatusSource,
  manager: McpExposureSource,
): vscode.Disposable {
  const item = vscode.window.createStatusBarItem(
    "rapidb.mcpStatus",
    vscode.StatusBarAlignment.Right,
  );
  item.name = "RapiDB MCP Server";
  item.command = CMD.showMcpActions;

  const update = () => {
    const status = service.getStatus();
    if (status.state === "disabled") {
      item.hide();
      return;
    }
    const look = LOOKS[status.state];
    item.text = `$(${look.icon}) RapiDB MCP`;
    item.accessibilityInformation = { label: `RapiDB MCP: ${look.summary}` };
    item.backgroundColor = look.background
      ? new vscode.ThemeColor(look.background)
      : undefined;
    const message = mcpStatusMessage(status);
    item.tooltip =
      status.state === "running"
        ? `${message}\n\n${exposureSummary(manager)}`
        : message;
    item.show();
  };

  const subscriptions = [
    service.onDidChangeStatus(update),
    manager.onDidChangeConnections(update),
  ];
  update();

  return {
    dispose: () => {
      for (const subscription of subscriptions) subscription.dispose();
      item.dispose();
    },
  };
}
