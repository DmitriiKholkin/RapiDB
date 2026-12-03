import { act, fireEvent, render, screen } from "@testing-library/react";
import * as monaco from "monaco-editor";
import { expect, it, vi } from "vitest";
import type { McpWriteReviewContent } from "../../src/shared/webviewContracts/mcpWriteReview";
import { McpWriteReviewView } from "../../src/webview/components/McpWriteReviewView";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  getPostedMessages,
} from "./testUtils";

const review = {
  connectionName: "Test PostgreSQL",
  engine: "PostgreSQL",
  target: 'database "app"',
  language: "sql",
  statement: "UPDATE docs SET note = '<b>test</b>' WHERE id = 9001",
  hiddenStatementCharacters: 0,
  mayChangeSchema: false,
  reason: "<script>Agent's explanation</script>",
} satisfies McpWriteReviewContent;

it("only approves an explicit Run Once action, and never posts the statement back", () => {
  clearPostedMessages();
  render(<McpWriteReviewView />);

  const run = screen.getByRole("button", { name: "Run Once" });
  expect(run).toHaveProperty("disabled", true);
  expect(getPostedMessages()).toEqual([{ type: "mcpWriteReviewReady" }]);
  act(() => dispatchIncomingMessage("mcpWriteReviewContent", review));

  const dialog = screen.getByRole("dialog", { name: "Review MCP Write" });
  expect(document.activeElement).toBe(dialog);
  expect(screen.getByText(review.reason)).toHaveProperty("tagName", "P");
  expect(run).toHaveProperty("disabled", false);
  fireEvent.keyDown(dialog, { key: "Enter" });
  expect(getPostedMessages()).toEqual([{ type: "mcpWriteReviewReady" }]);

  fireEvent.click(run);
  fireEvent.click(run);
  expect(getPostedMessages()).toEqual([
    { type: "mcpWriteReviewReady" },
    { type: "runMcpWrite" },
  ]);
  expect(run).toHaveProperty("disabled", true);

  act(() => dispatchIncomingMessage("mcpWriteReviewRunUnavailable"));
  expect(screen.getByRole("alert").textContent).toContain(
    "Bring this review tab to the front",
  );
  expect(run).toHaveProperty("disabled", false);
  fireEvent.keyDown(dialog, { key: "Escape" });
  expect(getPostedMessages().at(-1)).toEqual({ type: "cancelMcpWrite" });
});

it("names the parsed operation in the header, not only in the list", () => {
  clearPostedMessages();
  render(<McpWriteReviewView />);
  act(() =>
    dispatchIncomingMessage("mcpWriteReviewContent", {
      ...review,
      engine: "DynamoDB",
      language: "json",
      statement: '{"TableName":"t","Key":{"pk":{"S":"a"}}}',
      operations: {
        noun: "DynamoDB DeleteItem request",
        items: ['{"TableName":"t","Key":{"pk":{"S":"a"}}}'],
      },
    }),
  );
  const dialog = screen.getByRole("dialog", { name: "Review MCP Write" });
  expect(dialog.textContent).toContain(
    "Will run: 1 × DynamoDB DeleteItem request",
  );
});

it("says when the statement's line breaks are CRLF", () => {
  clearPostedMessages();
  render(<McpWriteReviewView />);
  act(() =>
    dispatchIncomingMessage("mcpWriteReviewContent", {
      ...review,
      statement: "INSERT INTO t VALUES ('a\r\nb')",
      crlfLineBreaks: true,
    }),
  );
  expect(
    screen.getByRole("dialog", { name: "Review MCP Write" }).textContent,
  ).toContain("Line breaks are CRLF");
});

it("shows formatted SQL with the original a click away, and no close icon", () => {
  const create = vi.spyOn(monaco.editor, "create");
  clearPostedMessages();
  render(<McpWriteReviewView />);
  act(() =>
    dispatchIncomingMessage("mcpWriteReviewContent", {
      ...review,
      sqlDialect: "postgresql",
    }),
  );
  const editor = () =>
    create.mock.results.at(-1)?.value as monaco.editor.ICodeEditor;

  const dialog = screen.getByRole("dialog", { name: "Review MCP Write" });
  expect(dialog.style.outline).toBe("none");
  expect(
    screen.queryByRole("button", { name: /close|cancel mcp write/i }),
  ).toBeNull();
  expect(editor().getValue()).toBe(
    "UPDATE docs\nSET\n  note = '<b>test</b>'\nWHERE\n  id = 9001",
  );
  expect(dialog.textContent).toContain("Run Once sends the original text.");

  fireEvent.click(screen.getByRole("button", { name: "Show Original" }));
  expect(editor().getValue()).toBe(review.statement);
  fireEvent.click(screen.getByRole("button", { name: "Show Formatted" }));
  expect(editor().getValue()).not.toBe(review.statement);

  fireEvent.click(screen.getByRole("button", { name: "Run Once" }));
  // The decision carries nothing: the host runs the text it holds.
  expect(getPostedMessages().at(-1)).toEqual({ type: "runMcpWrite" });
  create.mockRestore();
});

it("shows a compact DynamoDB request as sent: formatting would add whitespace between its tokens", () => {
  const create = vi.spyOn(monaco.editor, "create");
  clearPostedMessages();
  render(<McpWriteReviewView />);
  const statement = '{"TableName":"T","Key":{"id":{"S":"x"}}}';
  act(() =>
    dispatchIncomingMessage("mcpWriteReviewContent", {
      ...review,
      engine: "DynamoDB",
      language: "json",
      statement,
      operations: { noun: "DynamoDB DeleteItem request", items: [statement] },
    }),
  );
  const editor = create.mock.results.at(-1)?.value as monaco.editor.ICodeEditor;
  expect(editor.getValue()).toBe(statement);
  expect(screen.queryByRole("button", { name: "Show Original" })).toBeNull();
  create.mockRestore();
});

it.each([
  "postgresql",
  "mysql",
  "sqlite",
  "transactsql",
  "plsql",
] as const)("shows COUNT (*) and COUNT(*) as written, formatted and original (%s)", (sqlDialect) => {
  const create = vi.spyOn(monaco.editor, "create");
  clearPostedMessages();
  render(<McpWriteReviewView />);
  const statement =
    "UPDATE t SET n = (SELECT COUNT (*) FROM u) WHERE m = (SELECT COUNT(*) FROM u)";
  act(() =>
    dispatchIncomingMessage("mcpWriteReviewContent", {
      ...review,
      statement,
      sqlDialect,
    }),
  );
  const editor = () =>
    create.mock.results.at(-1)?.value as monaco.editor.ICodeEditor;
  // The layout changes only how much whitespace there is.
  const shown = () => editor().getValue().replace(/\s+/g, " ");
  const dialog = screen.getByRole("dialog", { name: "Review MCP Write" });

  expect(dialog.textContent).toContain("Run Once sends the original text.");
  expect(editor().getValue()).toContain("\n      COUNT (*)\n");
  expect(editor().getValue()).toContain("\n      COUNT(*)\n");
  expect(shown()).toBe(
    "UPDATE t SET n = (SELECT COUNT (*) FROM u) WHERE m = (SELECT COUNT(*) FROM u)",
  );
  fireEvent.click(screen.getByRole("button", { name: "Show Original" }));
  expect(editor().getValue()).toBe(statement);
  create.mockRestore();
});
