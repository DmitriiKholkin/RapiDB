import { vi } from "vitest";
import {
  registerMcpSqlMatrix,
  registerMcpSqlWriteMatrix,
} from "../shared/mcpSqlMatrix";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

registerMcpSqlMatrix("postgres");
registerMcpSqlWriteMatrix("postgres");
