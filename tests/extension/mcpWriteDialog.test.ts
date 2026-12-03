import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { McpWriteConfirmationRequest } from "../../src/extension/mcp/mcpWriteConfirmation";
import type { MockVscodeState } from "../support/mockVscode";

const vscodeMock = vi.hoisted(() => ({
  state: undefined as unknown as MockVscodeState,
}));

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  const mock = createMockVscodeModule();
  vscodeMock.state = mock.state;
  return mock.module;
});

vi.mock("../../src/extension/panels/webviewShell", () => ({
  createWebviewShell: () => "Review shell",
  FULLSCREEN_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

const { createMcpWriteDialog, MCP_WRITE_REVIEW } = await import(
  "../../src/extension/mcp/mcpWriteDialog"
);

const request: McpWriteConfirmationRequest = {
  connectionName: "Orders",
  engine: "pg",
  target: 'database "app"',
  statement: "DELETE FROM accounts WHERE id = 7",
  mayChangeSchema: false,
  reason: "Remove the duplicate account.",
};

describe("MCP write review", () => {
  let state: MockVscodeState;
  let dialog: ReturnType<typeof createMcpWriteDialog>;

  beforeEach(() => {
    state = vscodeMock.state;
    state.showWarningMessage.mockReset();
    state.createWebviewPanel.mockClear();
    state.panels.splice(0);
    dialog = createMcpWriteDialog({} as never);
  });

  afterEach(() => dialog.dispose());

  async function openReview(ended?: AbortSignal) {
    state.showWarningMessage.mockResolvedValueOnce(MCP_WRITE_REVIEW);
    const pending = dialog.confirm(request, ended);
    await Promise.resolve();
    const [panel] = state.panels;
    expect(panel).toBeDefined();
    return { pending, panel };
  }

  it("offers only a brief review prompt, and cancelling it opens nothing", async () => {
    await expect(dialog.confirm(request)).resolves.toBe(false);

    expect(state.showWarningMessage).toHaveBeenCalledExactlyOnceWith(
      'An MCP client requested a write on "Orders".',
      {
        modal: true,
        detail:
          "Review the full statement and its target before deciding whether to run it.",
      },
      MCP_WRITE_REVIEW,
    );
    expect(state.createWebviewPanel).not.toHaveBeenCalled();
  });

  it("sends the full statement only to the review and waits for an explicit Run", async () => {
    const { pending, panel } = await openReview();
    let settled = false;
    void pending.then(() => {
      settled = true;
    });

    expect(panel.webview.html).toBe("Review shell");
    await panel.webview.dispatchMessage({ type: "runMcpWrite" });
    expect(settled).toBe(false);
    await panel.webview.dispatchMessage({ type: "mcpWriteReviewReady" });
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "mcpWriteReviewContent",
      payload: expect.objectContaining({
        connectionName: "Orders",
        engine: "PostgreSQL",
        target: request.target,
        statement: request.statement,
        language: "sql",
        reason: request.reason,
      }),
    });

    await panel.webview.dispatchMessage({
      type: "runMcpWrite",
      payload: { statement: "different statement" },
    });
    expect(settled).toBe(false);
    await panel.webview.dispatchMessage({ type: "runMcpWrite" });
    await expect(pending).resolves.toBe(true);
    await panel.webview.dispatchMessage({ type: "runMcpWrite" });
    expect(state.showWarningMessage).toHaveBeenCalledTimes(1);
  });

  it("refuses approval from a background tab and allows a new click when active", async () => {
    const { pending, panel } = await openReview();
    await panel.webview.dispatchMessage({ type: "mcpWriteReviewReady" });
    panel.active = false;
    await panel.webview.dispatchMessage({ type: "runMcpWrite" });
    expect(panel.webview.postMessage).toHaveBeenLastCalledWith({
      type: "mcpWriteReviewRunUnavailable",
    });

    panel.active = true;
    await panel.webview.dispatchMessage({ type: "runMcpWrite" });
    await expect(pending).resolves.toBe(true);
  });

  it("returns the same review when VS Code reloads the webview content", async () => {
    const { pending, panel } = await openReview();
    await panel.webview.dispatchMessage({ type: "mcpWriteReviewReady" });
    await panel.webview.dispatchMessage({ type: "mcpWriteReviewReady" });
    expect(panel.webview.postMessage).toHaveBeenCalledTimes(2);
    expect(panel.webview.postMessage.mock.calls[0]).toEqual(
      panel.webview.postMessage.mock.calls[1],
    );
    panel.dispose();
    await expect(pending).resolves.toBe(false);
  });

  it("cancels on Cancel, tab close, timeout and disposal", async () => {
    const cancelled = await openReview();
    await cancelled.panel.webview.dispatchMessage({ type: "cancelMcpWrite" });
    await expect(cancelled.pending).resolves.toBe(false);

    state.panels.splice(0);
    const closed = await openReview();
    closed.panel.dispose();
    await expect(closed.pending).resolves.toBe(false);
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: its review tab was closed before Run was chosen.",
    );

    state.panels.splice(0);
    const ended = new AbortController();
    const expired = await openReview(ended.signal);
    ended.abort("the request expired");
    await expired.panel.webview.dispatchMessage({ type: "runMcpWrite" });
    await expect(expired.pending).resolves.toBe(false);
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: the request expired.",
    );

    state.panels.splice(0);
    const stopping = await openReview();
    dialog.dispose();
    await expect(stopping.pending).resolves.toBe(false);
  });

  it("does not open a review if the request ends before Review Request is chosen", async () => {
    const ended = new AbortController();
    state.showWarningMessage.mockImplementationOnce(async () => {
      ended.abort("the client cancelled");
      return MCP_WRITE_REVIEW;
    });
    await expect(dialog.confirm(request, ended.signal)).resolves.toBe(false);
    expect(state.createWebviewPanel).not.toHaveBeenCalled();
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: the client cancelled.",
    );
  });

  it("continues the sentence with a capitalized reason, keeping acronyms", () => {
    dialog.notRun("The request was cancelled by the client.");
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: the request was cancelled by the client.",
    );
    dialog.notRun("MCP server stopped");
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: MCP server stopped.",
    );
  });
});
