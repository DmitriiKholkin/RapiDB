import * as vscode from "vscode";
import { RAPIDB_COMMANDS as CMD } from "../../shared/commandIds";
import type { RegisterCommand } from "../activation/commandRegistrar";
import type { McpService } from "../mcp/mcpService";
import { showMcpActions } from "../mcp/mcpStatusBar";

export interface McpCommandContext {
  readonly mcpService: McpService | undefined;
}

export function registerMcpCommands(
  ctx: McpCommandContext,
  registerCommand: RegisterCommand,
): void {
  const withService =
    (run: (mcpService: McpService) => Promise<void>) => async () => {
      if (!ctx.mcpService) {
        void vscode.window.showWarningMessage(
          "The RapiDB MCP server is not available. See Output › RapiDB for the reason.",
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
