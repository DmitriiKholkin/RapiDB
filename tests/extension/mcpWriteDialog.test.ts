import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { McpWriteConfirmationRequest } from "../../src/extension/mcp/mcpWriteConfirmation";
import {
  type MockQuickPick,
  MockTabInputTextDiff,
  type MockUri,
  type MockVscodeState,
} from "../support/mockVscode";

const vscodeMock = vi.hoisted(() => ({
  state: undefined as unknown as MockVscodeState,
}));

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  const mock = createMockVscodeModule();
  vscodeMock.state = mock.state;
  return mock.module;
});

const {
  createMcpWriteDialog,
  MCP_DIALOG_STATEMENT_CHARS,
  MCP_STATEMENT_LANGUAGE,
  MCP_STATEMENT_SCHEME,
  MCP_WRITE_ACCEPT_DELAY_MS,
  MCP_WRITE_CANCEL_ITEM,
  MCP_WRITE_REVIEW,
  MCP_WRITE_RUN_NOT_SHOWN,
  MCP_WRITE_RUN_TOO_SOON,
} = await import("../../src/extension/mcp/mcpWriteDialog");

const request: McpWriteConfirmationRequest = {
  connectionName: "Orders",
  engine: "pg",
  target: 'database "app"',
  statement: "DELETE FROM accounts WHERE id = 7",
  mayChangeSchema: false,
  reason: "Remove the duplicate account.",
};

describe("MCP write confirmation dialog", () => {
  let state: MockVscodeState;
  let dialog: ReturnType<typeof createMcpWriteDialog>;
  let now: number;
  let clock: { mockRestore(): void };

  beforeEach(() => {
    state = vscodeMock.state;
    state.showWarningMessage.mockReset();
    state.openTextDocument.mockClear();
    state.setTextDocumentLanguage.mockClear();
    state.showTextDocument.mockClear();
    state.closeTabs.mockClear();
    state.createQuickPick.mockClear();
    state.quickPicks.splice(0);
    state.tabs.splice(0);
    state.extraVisibleTextDocuments.splice(0);
    now = Date.now();
    clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    dialog = createMcpWriteDialog();
  });

  afterEach(() => {
    dialog.dispose();
    clock.mockRestore();
  });

  // Step 1 answered with "Review…"; resolves once step 2 is on screen.
  async function reachRunQuestion(
    confirmation: McpWriteConfirmationRequest = request,
    ended?: AbortSignal,
  ): Promise<{ pending: Promise<boolean>; pick: MockQuickPick }> {
    state.showWarningMessage.mockResolvedValueOnce(MCP_WRITE_REVIEW);
    const pending = dialog.confirm(confirmation, ended);
    await vi.waitFor(() => expect(state.quickPicks).toHaveLength(1));
    return { pending, pick: state.quickPicks[0] };
  }

  function item(pick: MockQuickPick, label: RegExp) {
    const found = pick.items.find((candidate) => label.test(candidate.label));
    if (!found) throw new Error(`no item ${label}`);
    return found;
  }

  function later(ms = MCP_WRITE_ACCEPT_DELAY_MS) {
    now += ms;
  }

  it("offers nothing that runs in its modal first step", async () => {
    state.showWarningMessage.mockResolvedValueOnce(undefined);

    await expect(dialog.confirm(request)).resolves.toBe(false);

    const [message, options, ...buttons] =
      state.showWarningMessage.mock.calls[0];
    expect(message).toBe(
      'An MCP client asks to run a statement that can change data on "Orders".',
    );
    expect(options).toMatchObject({ modal: true });
    expect(options.detail).toContain("\n│ DELETE FROM accounts WHERE id = 7\n");
    expect(options.detail).toContain("\n› Remove the duplicate account.\n");
    // VS Code adds Cancel to every modal dialog itself; the button it
    // focuses is the first, so Enter opens the review and never runs.
    expect(buttons).toEqual([MCP_WRITE_REVIEW]);
    expect(state.createQuickPick).not.toHaveBeenCalled();
    expect(state.openTextDocument).not.toHaveBeenCalled();
  });

  it("asks to run with Cancel first and active, kept open while the editor has focus", async () => {
    const { pending, pick } = await reachRunQuestion();

    expect(pick.title).toBe('Orders: database "app"');
    expect(pick.ignoreFocusOut).toBe(true);
    expect(pick.items.map((candidate) => candidate.label)).toEqual([
      MCP_WRITE_CANCEL_ITEM,
      "Run this statement on Orders",
    ]);
    expect(pick.activeItems).toEqual([pick.items[0]]);
    expect(pick.visible).toBe(true);

    later();
    pick.activate(item(pick, /^Run/));
    later();
    pick.accept();
    await expect(pending).resolves.toBe(true);
    expect(pick.disposed).toBe(true);
  });

  it("shows line breaks in the connection name and target as markers in the question", async () => {
    const { pending, pick } = await reachRunQuestion({
      ...request,
      connectionName: "Orders\nRun",
      target: 'database "app"\r\nTarget: database "prod"',
    });

    expect(pick.title).toBe(
      'Orders⟨U+000A⟩Run: database "app"⟨U+000D⟩⟨U+000A⟩Target: database "prod"',
    );
    expect(item(pick, /^Run/).label).toBe(
      "Run this statement on Orders⟨U+000A⟩Run",
    );
    pick.hide();
    await expect(pending).resolves.toBe(false);
  });

  it("never runs on the default item, as when Enter is pressed", async () => {
    const { pending, pick } = await reachRunQuestion();

    later();
    pick.accept();

    await expect(pending).resolves.toBe(false);
  });

  it("ignores choosing Run in the first second after it became active, and says so", async () => {
    const { pending, pick } = await reachRunQuestion();
    let settled = false;
    void pending.then(() => {
      settled = true;
    });

    later();
    pick.activate(item(pick, /^Run/));
    later(MCP_WRITE_ACCEPT_DELAY_MS - 1);
    pick.accept();
    await Promise.resolve();
    expect(settled).toBe(false);
    expect(pick.visible).toBe(true);
    expect(pick.placeholder).toBe(MCP_WRITE_RUN_TOO_SOON);

    later(1);
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("does not run on Down, Enter, and counts the second from when Run became active", async () => {
    const { pending, pick } = await reachRunQuestion();
    let settled = false;
    void pending.then(() => {
      settled = true;
    });

    later(100);
    pick.activate(item(pick, /^Run/));
    later(500);
    pick.accept();
    // A second after the list appeared, but not after Run became active.
    later(450);
    pick.accept();
    await Promise.resolve();
    expect(settled).toBe(false);
    expect(pick.visible).toBe(true);

    // Away from Run and back: the second starts again.
    later(500);
    pick.activate(item(pick, /^Cancel/));
    pick.activate(item(pick, /^Run/));
    later(MCP_WRITE_ACCEPT_DELAY_MS - 1);
    pick.accept();
    await Promise.resolve();
    expect(settled).toBe(false);
    expect(pick.visible).toBe(true);

    later(1);
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("starts the second again when Run stops being the active item", async () => {
    const { pending, pick } = await reachRunQuestion();
    later();

    // Down, Up, a pause, Down, Enter.
    pick.activate(item(pick, /^Run/));
    pick.activate(item(pick, /^Cancel/));
    later(MCP_WRITE_ACCEPT_DELAY_MS + 500);
    pick.activate(item(pick, /^Run/));
    pick.accept();

    expect(pick.visible).toBe(true);
    expect(pick.placeholder).toBe(MCP_WRITE_RUN_TOO_SOON);
    later();
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("starts the second again after typing in the list", async () => {
    const { pending, pick } = await reachRunQuestion();
    later();

    pick.activate(item(pick, /^Run/));
    later(MCP_WRITE_ACCEPT_DELAY_MS + 500);
    pick.type("x");
    pick.activate(item(pick, /^Run/));
    pick.accept();

    expect(pick.visible).toBe(true);
    expect(pick.placeholder).toBe(MCP_WRITE_RUN_TOO_SOON);
    later();
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("cancels at once when Cancel is chosen, even in the first second", async () => {
    const { pending, pick } = await reachRunQuestion();

    pick.accept();

    expect(pick.disposed).toBe(true);
    await expect(pending).resolves.toBe(false);
  });

  it.each([
    "s",
    "h",
    "this",
    "Run",
    "run this statement",
  ])("does not let typed text %j make Run the active item", async (text) => {
    const { pending, pick } = await reachRunQuestion();
    later();

    pick.type(text);

    expect(pick.value).toBe("");
    expect(pick.activeItems).toEqual([item(pick, /^Cancel/)]);
    later();
    pick.accept();
    await expect(pending).resolves.toBe(false);
  });

  it("ignores choosing Run in the first second after the question appeared", async () => {
    const { pending, pick } = await reachRunQuestion();
    let settled = false;
    void pending.then(() => {
      settled = true;
    });

    pick.activate(item(pick, /^Run/));
    pick.accept();
    later(MCP_WRITE_ACCEPT_DELAY_MS - 1);
    pick.accept();
    await Promise.resolve();
    expect(settled).toBe(false);
    expect(pick.visible).toBe(true);
    expect(pick.placeholder).toBe(MCP_WRITE_RUN_TOO_SOON);

    later(1);
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("treats hiding the question, as Escape does, as Cancel", async () => {
    const { pending, pick } = await reachRunQuestion();
    pick.activate(item(pick, /^Run/));

    pick.hide();

    await expect(pending).resolves.toBe(false);
  });

  it("shows the exact full text in a read-only document beside the editor, and closes it afterwards", async () => {
    const statement = `UPDATE accounts SET note = '${"n".repeat(MCP_DIALOG_STATEMENT_CHARS)}'\r\n\n\n WHERE id = 7;​ DROP TABLE accounts`;
    const { pending, pick } = await reachRunQuestion({
      ...request,
      statement,
    });

    const detail = state.showWarningMessage.mock.calls[0][1].detail as string;
    expect(detail).not.toContain("DROP TABLE accounts");
    expect(detail).toContain(
      "Only the beginning is shown here. The next step shows all of it.",
    );
    const uri = state.openTextDocument.mock.calls[0][0] as MockUri;
    expect(uri.scheme).toBe(MCP_STATEMENT_SCHEME);
    // Its language makes it word-wrap, through configurationDefaults.
    expect(state.setTextDocumentLanguage).toHaveBeenCalledWith(
      await state.openTextDocument.mock.results[0].value,
      MCP_STATEMENT_LANGUAGE,
    );
    const document = await state.setTextDocumentLanguage.mock.results[0].value;
    expect(document.languageId).toBe(MCP_STATEMENT_LANGUAGE);
    expect(document.getText()).toBe(statement);
    expect(state.showTextDocument).toHaveBeenCalledWith(document, {
      viewColumn: -2,
      preview: false,
      preserveFocus: true,
    });
    expect(state.tabs).toHaveLength(1);

    later();
    pick.accept();
    await expect(pending).resolves.toBe(false);
    await vi.waitFor(() => expect(state.tabs).toHaveLength(0));

    // Reopened later, for example from the recently closed editors.
    const reopen = state.openTextDocument as unknown as (
      uri: MockUri,
    ) => Promise<{ getText(): string }>;
    const reopened = await reopen(uri);
    expect(reopened.getText()).toBe(statement);
  });

  it("asks nothing for a request that already ended", async () => {
    const ended = new AbortController();
    ended.abort("the MCP client cancelled the request");

    await expect(dialog.confirm(request, ended.signal)).resolves.toBe(false);

    expect(state.showWarningMessage).not.toHaveBeenCalled();
  });

  it("does not go on to the run question when the request ended during the first step", async () => {
    const ended = new AbortController();
    state.showWarningMessage.mockImplementationOnce(async () => {
      ended.abort("it was not confirmed within 5 minute(s)");
      return MCP_WRITE_REVIEW;
    });

    await expect(dialog.confirm(request, ended.signal)).resolves.toBe(false);

    expect(state.createQuickPick).not.toHaveBeenCalled();
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: it was not confirmed within 5 minute(s).",
    );
  });

  it("closes the run question when the request ends while it is open, and says why", async () => {
    const ended = new AbortController();
    const { pending, pick } = await reachRunQuestion(request, ended.signal);
    pick.activate(item(pick, /^Run/));

    ended.abort("it was not confirmed within 5 minute(s)");

    await expect(pending).resolves.toBe(false);
    expect(pick.disposed).toBe(true);
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: it was not confirmed within 5 minute(s).",
    );
    // Too late now: the question is gone.
    later();
    pick.accept();
    await vi.waitFor(() => expect(state.tabs).toHaveLength(0));
  });

  it("cancels when the statement's tab is closed, and Run can no longer be chosen", async () => {
    const { pending, pick } = await reachRunQuestion();
    later();
    pick.activate(item(pick, /^Run/));
    later();

    await (state.closeTabs as (tabs: unknown[]) => Promise<boolean>)([
      ...state.tabs,
    ]);

    await expect(pending).resolves.toBe(false);
    expect(pick.disposed).toBe(true);
    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: its review tab was closed before Run was chosen.",
    );
    pick.accept();
    await expect(pending).resolves.toBe(false);
  });

  it("keeps the question open while another tab is closed", async () => {
    const { pending, pick } = await reachRunQuestion();

    state.fireTabsChanged();

    expect(pick.disposed).toBe(false);
    pick.hide();
    await expect(pending).resolves.toBe(false);
  });

  it("does not show Run if the review has already closed when showTextDocument returns", async () => {
    state.showWarningMessage.mockResolvedValueOnce(MCP_WRITE_REVIEW);
    const open = state.showTextDocument.getMockImplementation() as
      | ((document: unknown) => Promise<unknown>)
      | undefined;
    state.showTextDocument.mockImplementationOnce(async (document) => {
      await open?.(document);
      state.tabs.splice(0);
      state.fireTabsChanged();
      return document;
    });
    await expect(dialog.confirm(request)).resolves.toBe(false);
    expect(state.createQuickPick).not.toHaveBeenCalled();
  });

  it.each([
    "closed",
    "diff-original",
    "diff-modified",
  ] as const)("does not accept Run when the visible editor snapshot outlasts the standalone tab (%s)", async (view) => {
    const { pending, pick } = await reachRunQuestion();
    const uri = state.openTextDocument.mock.calls[0][0] as MockUri;
    state.extraVisibleTextDocuments.push(uri);
    const other = { ...uri, toString: () => "file:///other" };
    state.tabs.splice(0);
    if (view !== "closed") {
      state.tabs.push({
        input:
          view === "diff-original"
            ? new MockTabInputTextDiff(uri, other)
            : new MockTabInputTextDiff(other, uri),
        isActive: true,
      });
    }
    // No tab-change event has arrived yet.
    pick.activate(item(pick, /^Run/));
    later();
    pick.accept();
    await expect(pending).resolves.toBe(false);
  });

  it("can accept Run with a standalone split still visible after the original closes", async () => {
    const { pending, pick } = await reachRunQuestion();
    const [original] = state.tabs;
    state.tabs.splice(0, 1, { ...original });
    state.fireTabsChanged();
    pick.activate(item(pick, /^Run/));
    later();
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("does not run while the statement is shown in no editor, and runs once it is shown again", async () => {
    const { pending, pick } = await reachRunQuestion();
    const [tab] = state.tabs;
    tab.hidden = true;
    later();
    pick.activate(item(pick, /^Run/));
    later();

    pick.accept();

    expect(pick.disposed).toBe(false);
    expect(pick.placeholder).toBe(MCP_WRITE_RUN_NOT_SHOWN);

    tab.hidden = false;
    pick.accept();
    await expect(pending).resolves.toBe(true);
  });

  it("tells the user why a write did not run", () => {
    dialog.notRun("the connection's session changed.");

    expect(state.showWarningMessage).toHaveBeenLastCalledWith(
      "This MCP write did not run: the connection's session changed.",
    );
  });

  it("removes its document provider when disposed", () => {
    const registration =
      state.registerTextDocumentContentProvider.mock.results.at(-1)?.value;

    dialog.dispose();

    expect(registration.dispose).toHaveBeenCalledOnce();
  });
});
