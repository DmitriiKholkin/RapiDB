import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import { TEST_CONNECTION_SEEDS } from "../../contracts/testingContracts";
import { type McpStack, startMcpStack } from "../shared/mcpStack";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

// run_query sends SQL Server one SELECT: an error after its columns came
// back is that statement's, not a later one of some script.
describe("run_query on SQL Server when the one SELECT fails", () => {
  const exposed: StoredConnectionConfig = {
    ...(TEST_CONNECTION_SEEDS.mssql.connection as StoredConnectionConfig),
    id: "live-mssql-run-query-failure",
    name: "Live mssql run_query failure",
    mcpAccess: "readOnly",
  };
  let stack: McpStack;

  beforeAll(async () => {
    stack = await startMcpStack([exposed]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
  });

  it("names the error of that statement", async () => {
    const outcome = await stack.tools.runQuery({
      connectionId: exposed.id,
      query: "SELECT 1/0 AS x;",
    });
    const answer = JSON.parse(outcome.text) as { error?: string };

    expect(outcome.isError).toBe(true);
    expect(answer.error).not.toMatch(/script|one at a time|individually/i);
    expect(answer.error).toContain("Divide by zero error encountered.");
  });
});
