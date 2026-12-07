import * as vscode from "vscode";
import { RAPIDB_COMMANDS as CMD } from "../../shared/commandIds";
import type { McpService } from "../mcp/mcpService";
import { showMcpActions } from "../mcp/mcpStatusBar";

export interface McpCommandContext {
  readonly mcpService: McpService | undefined;
}

export function registerMcpCommands(
  ctx: McpCommandContext,
  registerCommand: <TArgs extends unknown[]>(
    command: string,
    callback: (...args: TArgs) => unknown,
  ) => vscode.Disposable,
): void {
  const withService =
    (run: (mcpService: McpService) => Promise<void>) => async () => {
      if (!ctx.mcpService) {
        void vscode.window.showWarningMessage(
          "The RapiDB MCP server is not available. See the extension host log for the reason.",
        );
        return;
      }
      await run(ctx.mcpService);
    };

  registerCommand(
    CMD.copyMcpConfig,
    withService((mcpService) => mcpService.copyClientConfig()),
  );
  registerCommand(
    CMD.resetMcpToken,
    withService((mcpService) => mcpService.resetToken()),
  );
  registerCommand(
    CMD.showMcpActions,
    withService((mcpService) => showMcpActions(mcpService)),
  );
}
