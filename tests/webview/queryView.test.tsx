import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { QUERY_LIMIT_POLICY } from "../../src/shared/safetyContracts";
import type {
  QueryRunIdentity,
  QueryRunStatusRequest,
} from "../../src/shared/webviewContracts";

const formatMock = vi.hoisted(() => vi.fn((_dialect?: string) => null));
const selectionOverride = vi.hoisted(() => ({
  current: undefined as string | null | undefined,
}));

vi.mock("../../src/webview/components/MonacoEditor", async () => {
  const React = await import("react");

  interface MockMonacoEditorHandle {
    getSelectionOrValue(): string | null;
    getValue(): string;
    setValue(value: string): void;
    clearValue(): void;
    format(dialect?: string): string | null;
    placeCursor(): void;
  }

  interface MockMonacoEditorProps {
    initialValue?: string;
    onChange?: (value: string) => void;
    onSelectionChange?: () => void;
    readOnly?: boolean;
    allowFormatting?: boolean;
    ariaLabel?: string;
    schema?: Array<unknown>;
    dialect?: string;
    language?: string;
    onExecute?: (value: string) => void;
  }

  const MonacoEditor = React.forwardRef<
    MockMonacoEditorHandle,
    MockMonacoEditorProps
  >(function MockMonacoEditor(props, ref) {
    const [value, setValue] = React.useState(props.initialValue ?? "");
    const currentValueRef = React.useRef(props.initialValue ?? "");
    const textareaRef = React.useRef<HTMLTextAreaElement>(null);
    const updateValue = React.useCallback((nextValue: string) => {
      currentValueRef.current = nextValue;
      setValue(nextValue);
    }, []);

    React.useImperativeHandle(
      ref,
      () => ({
        getSelectionOrValue: () => {
          if (selectionOverride.current !== undefined) {
            return selectionOverride.current;
          }
          const textarea = textareaRef.current;
          const start = textarea?.selectionStart ?? 0;
          const end = textarea?.selectionEnd ?? 0;
          return start !== end
            ? currentValueRef.current.slice(start, end)
            : currentValueRef.current;
        },
        getValue: () => currentValueRef.current,
        setValue: (nextValue: string) => {
          updateValue(nextValue);
          props.onChange?.(nextValue);
        },
        clearValue: () => {
          updateValue("");
          props.onChange?.("");
        },
        format: (dialect?: string) => {
          formatMock(dialect);

          if (props.language === "json") {
            try {
              const nextValue = JSON.stringify(
                JSON.parse(currentValueRef.current) as unknown,
                null,
                2,
              );

              if (nextValue !== currentValueRef.current) {
                updateValue(nextValue);
                props.onChange?.(nextValue);
              }

              return null;
            } catch (error: unknown) {
              return error instanceof Error ? error.message : String(error);
            }
          }

          return null;
        },
        placeCursor: () => undefined,
      }),
      [props, updateValue],
    );

    return (
      <div>
        <div data-testid="monaco-schema-count">
          {String(props.schema?.length ?? 0)}
        </div>
        <div data-testid="monaco-language">{props.language ?? "sql"}</div>
        <div data-testid="monaco-allow-formatting">
          {String(props.allowFormatting ?? true)}
        </div>
        <div data-testid="monaco-dialect">{props.dialect ?? "none"}</div>
        <textarea
          ref={textareaRef}
          aria-label={props.ariaLabel ?? "SQL editor"}
          readOnly={props.readOnly}
          value={value}
          onChange={(event) => {
            updateValue(event.target.value);
            props.onChange?.(event.target.value);
          }}
          onSelect={() => props.onSelectionChange?.()}
          onKeyDown={(event) => {
            if (props.readOnly) {
              return;
            }
            if (
              event.key === "F5" ||
              (event.key === "Enter" && (event.ctrlKey || event.metaKey))
            ) {
              props.onExecute?.(value);
            }
          }}
        />
      </div>
    );
  });

  return {
    MonacoEditor,
  };
});

vi.mock("../../src/webview/components/table/TableGrid", () => ({
  TableGrid: ({
    mode,
    status,
    result,
  }: {
    mode?: string;
    status?: string;
    result?: { error?: string; rowCount?: number } | null;
  }) => (
    <div data-testid="results-panel">
      {String(mode ?? "table")}:{status ?? "none"}:
      {result?.error ?? String(result?.rowCount ?? "none")}
    </div>
  ),
}));

import { QueryView } from "../../src/webview/components/QueryView";
import {
  useConnectionStore,
  useQueryStore,
  useSchemaStore,
} from "../../src/webview/store";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  expectNoAxeViolations,
  getLastPostedMessage,
  getPostedMessages,
} from "./testUtils";

describe("QueryView", () => {
  function mockDurableRunState() {
    let persisted: Record<string, unknown> = {
      initialState: { view: "query" },
    };
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      getState: ReturnType<typeof vi.fn>;
      setState: ReturnType<typeof vi.fn>;
      postMessage: ReturnType<typeof vi.fn>;
    };
    api.getState.mockImplementation(() => persisted);
    api.setState.mockImplementation((state: typeof persisted) => {
      persisted = state;
      return state;
    });
    return api;
  }

  function resetDocumentState() {
    useQueryStore.setState(useQueryStore.getInitialState());
    useConnectionStore.setState(useConnectionStore.getInitialState());
    useSchemaStore.setState(useSchemaStore.getInitialState());
    clearPostedMessages();
  }

  function lastRunProbe(): QueryRunStatusRequest {
    const probe = getPostedMessages()
      .filter(({ type }) => type === "getQueryRunStatus")
      .at(-1);
    expect(probe).toBeDefined();
    return probe?.payload as QueryRunStatusRequest;
  }

  function receiveBookmark(payload: unknown) {
    act(() => dispatchIncomingMessage("bookmarkSaved", payload));
  }
  beforeEach(() => {
    clearPostedMessages();
    formatMock.mockClear();
    selectionOverride.current = undefined;
    useQueryStore.setState({
      status: "idle",
      result: null,
      activeOperation: null,
    });
    useConnectionStore.setState({ connections: [], activeConnectionId: "" });
    useSchemaStore.setState({ schemaByConnection: {} });
  });
  afterEach(() => vi.useRealTimers());

  it("leaves room for the results grid, controls and outcome when dragging the splitter down", () => {
    const { container } = render(
      <QueryView connectionId="conn-1" initialQueryText="select 1" />,
    );
    const divider = screen.getByRole("button", {
      name: "Resize editor and results panels",
    });
    const root = container.firstElementChild;
    expect(root).toBe(divider.parentElement);
    Object.defineProperty(root, "clientHeight", { value: 600 });
    const editor = divider.previousElementSibling as HTMLElement;
    fireEvent.mouseDown(divider, { clientY: 250 });
    fireEvent.mouseMove(window, { clientY: 700 });
    fireEvent.mouseUp(window);
    // 600 minus the 36 px query toolbar, 5 px divider, 96 px grid,
    // 28 px results controls, and two 36 px rows of scrollable notices.
    expect(editor.style.height).toBe("363px");
  });

  it("auto-formats on open for SQL editors", async () => {
    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select 1"
        editorPresentation={{
          formatOnOpen: true,
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    await waitFor(() => {
      expect(formatMock).toHaveBeenCalledWith("postgresql");
    });
  });

  it("invalidates pending bookmarks on edits and ignores late, duplicate and out-of-order acknowledgements", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    const editor = screen.getByLabelText("SQL editor");
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    await user.type(editor, ";");
    expect(button.disabled).toBe(false);
    receiveBookmark({ ...(first as object), ok: true });
    expect(button.disabled).toBe(false);
    expect(button.title).toBe("Add to Bookmarks");
    await user.click(button);
    const second = getLastPostedMessage()?.payload;
    await user.type(editor, " ");
    await user.click(button);
    const third = getLastPostedMessage()?.payload;
    expect(third).not.toEqual(second);
    for (const payload of [second, first, second]) {
      receiveBookmark({ ...(payload as object), ok: true });
      expect(button.disabled).toBe(true);
      expect(button.title).toBe("Add to Bookmarks");
    }
    receiveBookmark({ ...(third as object), ok: true });
    expect(button.title).toBe("Already bookmarked");
    await user.type(editor, "--changed");
    receiveBookmark({ ...(third as object), ok: true });
    expect(button.disabled).toBe(false);
    expect(button.title).toBe("Add to Bookmarks");
  });

  it("invalidates A on connection switch, preserves editor text and keeps B busy when A replies", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    dispatchIncomingMessage("connections", [
      { id: "conn-1", name: "A", type: "pg" },
      { id: "conn-2", name: "B", type: "pg" },
    ]);
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-2",
    );
    expect(button.disabled).toBe(false);
    expect(
      (screen.getByLabelText("SQL editor") as HTMLTextAreaElement).value,
    ).toBe("select 1");
    await user.click(button);
    const second = getLastPostedMessage()?.payload;
    expect(second).toMatchObject({
      connectionId: "conn-2",
      queryText: "select 1",
      requestId: expect.any(String),
    });
    receiveBookmark({ ...(first as object), ok: true });
    expect(button.disabled).toBe(true);
    expect(button.title).toBe("Add to Bookmarks");
    receiveBookmark({ ...(second as object), ok: true });
    expect(button.title).toBe("Already bookmarked");
  });

  it("accepts only matching acknowledgements and allows retry after failure", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="  select 1  " />);
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    expect(first).toMatchObject({
      queryText: "select 1",
      requestId: expect.any(String),
    });
    for (const payload of [
      { ok: true },
      { ok: true, requestId: "other" },
      { ok: "yes", ...(first as object) },
      { ok: false, error: "Uncorrelated failure" },
      { ok: false, requestId: "other", error: "Wrong request" },
      { ...(first as object), ok: false, error: 42 },
    ]) {
      receiveBookmark(payload);
      expect(button.disabled).toBe(true);
      expect(button.title).toBe("Add to Bookmarks");
      expect(screen.queryByRole("alert")).toBeNull();
    }
    receiveBookmark({
      ...(first as object),
      ok: false,
      error: "Storage failed",
    });
    expect(button.disabled).toBe(false);
    expect(
      screen.getByRole("alert", { name: "Bookmark error" }).textContent,
    ).toBe("Failed to save bookmark: Storage failed");
    const queryState = useQueryStore.getState();
    expect(queryState.status).toBe("idle");
    expect(queryState.result).toBeNull();
    await user.click(button);
    const retry = getLastPostedMessage()?.payload;
    expect(retry).not.toEqual(first);
    expect(screen.queryByRole("alert")).toBeNull();
    receiveBookmark({ ...(first as object), ok: false, error: "Late failure" });
    expect(button.disabled).toBe(true);
    expect(screen.queryByRole("alert")).toBeNull();
    receiveBookmark({ ...(retry as object), ok: true });
    expect(button.title).toBe("Already bookmarked");
    receiveBookmark({ ...(retry as object), ok: false, error: "Duplicate" });
    expect(button.title).toBe("Already bookmarked");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("keeps a failed script's statement and outcome with the error", () => {
    render(
      <QueryView panelId="query" connectionId="conn-1" initialQueryText="" />,
    );
    const operation = { operationId: "query:7", connectionId: "conn-1" };
    const reply = {
      columns: [],
      columnMeta: [],
      rows: [],
      rowCount: 1,
      affectedRows: 1,
      executionTimeMs: 7,
      error: "Duplicate entry '7' for key 'PRIMARY'",
      ...operation,
    };
    act(() => {
      useQueryStore.getState().setRunning(operation);
      dispatchIncomingMessage("queryResult", {
        ...reply,
        failedStatement: { number: 2, of: 2 },
      });
    });
    // The results grid is mocked here; queryScriptOutcome.test.tsx covers
    // how it presents these fields.
    expect(useQueryStore.getState()).toMatchObject({
      status: "error",
      result: { error: reply.error, failedStatement: { number: 2, of: 2 } },
    });

    // Malformed outcome fields are dropped, valid ones kept.
    act(() => {
      useQueryStore.getState().setRunning(operation);
      dispatchIncomingMessage("queryResult", {
        ...reply,
        failedStatement: { number: "2", of: 2 },
        writeReport: {
          status: "partial",
          summary: "Earlier work was committed.",
        },
      });
    });
    expect(useQueryStore.getState().result).toMatchObject({
      writeReport: {
        status: "partial",
        summary: "Earlier work was committed.",
      },
    });
    expect(useQueryStore.getState().result?.failedStatement).toBeUndefined();
  });

  it.each([
    { error: "Host error without columns" },
    {
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 0,
      resultSets: [null],
    },
  ])("recovers only the matching query from a malformed result: %j", (reply) => {
    render(
      <QueryView panelId="query" connectionId="conn-1" initialQueryText="" />,
    );
    const operation = { operationId: "query:2", connectionId: "conn-1" };
    act(() => {
      useQueryStore.getState().setRunning(operation);
      dispatchIncomingMessage("queryResult", null);
      dispatchIncomingMessage("queryResult", {
        ...reply,
        operationId: operation.operationId,
      });
      dispatchIncomingMessage("queryResult", {
        ...reply,
        ...operation,
        operationId: "query:1",
      });
    });
    expect(useQueryStore.getState().activeOperation).toEqual(operation);
    act(() => {
      dispatchIncomingMessage("queryResult", { ...reply, ...operation });
    });
    expect(useQueryStore.getState()).toMatchObject({
      status: "error",
      result: { error: expect.stringContaining("The query may have executed") },
    });
    act(() => {
      dispatchIncomingMessage("queryResult", {
        ...operation,
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
      });
    });
    expect(useQueryStore.getState().status).toBe("error");
  });

  it.each([
    undefined,
    "",
    "  \n ",
  ])("shows a fallback for bookmark failure detail %j", async (error) => {
    const user = userEvent.setup();
    const { container } = render(
      <QueryView connectionId="conn-1" initialQueryText="select 1" />,
    );
    const button = screen.getByRole("button", { name: "Bookmark" });
    await user.click(button);
    receiveBookmark({
      ...(getLastPostedMessage()?.payload as object),
      ok: false,
      ...(error !== undefined ? { error } : {}),
    });
    expect(
      screen.getByRole("alert", { name: "Bookmark error" }).textContent,
    ).toBe("Failed to save bookmark.");
    expect((button as HTMLButtonElement).disabled).toBe(false);
    await expectNoAxeViolations(container);
  });

  it.each([
    "success",
    "error",
    "running",
  ] as const)("keeps bookmark failures separate from SQL state (%s)", async (status) => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    const button = screen.getByRole("button", { name: "Bookmark" });
    await user.click(button);
    const request = getLastPostedMessage()?.payload;
    act(() => {
      useQueryStore.setState({
        status,
        result:
          status === "running"
            ? null
            : {
                columns: ["id"],
                columnMeta: [],
                rows: [{ id: 1 }],
                rowCount: 1,
                executionTimeMs: 5,
                ...(status === "error" ? { error: "SQL syntax error" } : {}),
              },
      });
    });
    const queryState = useQueryStore.getState();
    const resultsText = screen.getByTestId("results-panel").textContent;
    receiveBookmark({ ...(request as object), ok: false, error: "Disk full" });
    expect(
      screen.getByRole("alert", { name: "Bookmark error" }).textContent,
    ).toBe("Failed to save bookmark: Disk full");
    expect(useQueryStore.getState()).toBe(queryState);
    expect(screen.getByTestId("results-panel").textContent).toBe(resultsText);
    if (status !== "running") {
      await user.click(button);
      const retry = getLastPostedMessage()?.payload;
      expect(screen.queryByRole("alert")).toBeNull();
      receiveBookmark({ ...(retry as object), ok: true });
      expect(useQueryStore.getState()).toBe(queryState);
    }
  });

  it.each([
    "edit",
    "clear",
    "switch",
    "external switch",
    "removal",
  ])("clears bookmark errors on %s and ignores stale failures", async (action) => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-1", name: "A", type: "pg" },
        { id: "conn-2", name: "B", type: "pg" },
      ]),
    );
    const button = screen.getByRole("button", { name: "Bookmark" });
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    receiveBookmark({
      ...(first as object),
      ok: false,
      error: "Storage failed",
    });
    expect(screen.queryByRole("alert")).not.toBeNull();

    const changeContext = async () => {
      if (action === "edit") {
        fireEvent.change(screen.getByLabelText("SQL editor"), {
          target: { value: "select 2" },
        });
      } else if (action === "clear") {
        await user.click(screen.getByRole("button", { name: "Clear" }));
      } else if (action === "switch") {
        await user.selectOptions(
          screen.getByLabelText("Active connection"),
          "conn-2",
        );
      } else if (action === "external switch") {
        act(() => useConnectionStore.getState().setActiveConnection("conn-2"));
      } else {
        act(() =>
          dispatchIncomingMessage("connections", [
            { id: "conn-2", name: "B", type: "pg" },
          ]),
        );
      }
    };
    await changeContext();
    expect(screen.queryByRole("alert")).toBeNull();
    receiveBookmark({
      ...(first as object),
      ok: false,
      error: "Duplicate failure",
    });
    expect(screen.queryByRole("alert")).toBeNull();

    fireEvent.change(screen.getByLabelText("SQL editor"), {
      target: { value: "select 3" },
    });
    if (action === "removal") {
      await user.selectOptions(
        screen.getByLabelText("Active connection"),
        "conn-2",
      );
    }
    await user.click(button);
    const pending = getLastPostedMessage()?.payload;
    expect(getLastPostedMessage()?.type).toBe("addBookmark");
    if (action === "switch" || action === "external switch") {
      act(() => useConnectionStore.getState().setActiveConnection("conn-1"));
    } else if (action === "removal") {
      act(() => dispatchIncomingMessage("connections", []));
    } else {
      await changeContext();
    }
    receiveBookmark({
      ...(pending as object),
      ok: false,
      error: "Stale failure",
    });
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("resets an initially saved bookmark when switching connections", async () => {
    const user = userEvent.setup();
    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select 1"
        isBookmarked
      />,
    );
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-1", name: "A", type: "pg" },
        { id: "conn-2", name: "B", type: "pg" },
      ]),
    );
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    expect(button.title).toBe("Already bookmarked");
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-2",
    );
    expect(button.disabled).toBe(false);
    expect(button.title).toBe("Add to Bookmarks");
  });

  it("keeps refs and state in sync when a matching ack and an edit occur in one event", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    const editor = screen.getByLabelText("SQL editor");
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    act(() => {
      dispatchIncomingMessage("bookmarkSaved", {
        ...(first as object),
        ok: true,
      });
      fireEvent.change(editor, { target: { value: "select 2" } });
    });
    expect(button.disabled).toBe(false);
    expect(button.title).toBe("Add to Bookmarks");
    act(() => {
      fireEvent.click(button);
      fireEvent.click(button);
    });
    expect(
      getPostedMessages().filter((message) => message.type === "addBookmark"),
    ).toHaveLength(2);
    expect(getLastPostedMessage()?.payload).toEqual({
      queryText: "select 2",
      connectionId: "conn-1",
      requestId: "query:bookmark:2",
    });
    await user.click(screen.getByRole("button", { name: "Run" }));
    expect(getLastPostedMessage()?.payload).toMatchObject({
      operationId: expect.any(String),
    });
  });

  it("invalidates pending saves when the active connection is removed without replacing editor text", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    dispatchIncomingMessage("connections", [
      { id: "conn-1", name: "A", type: "pg" },
      { id: "conn-2", name: "B", type: "pg" },
    ]);
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-2", name: "B", type: "pg" },
      ]),
    );
    receiveBookmark({ ...(first as object), ok: true });
    expect(button.disabled).toBe(true);
    expect(button.title).toBe("Add to Bookmarks");
    expect(
      (screen.getByLabelText("SQL editor") as HTMLTextAreaElement).value,
    ).toBe("select 1");
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-2",
    );
    await user.click(button);
    expect(getLastPostedMessage()?.payload).toMatchObject({
      connectionId: "conn-2",
      queryText: "select 1",
    });
  });

  it("offers Stop and sends a cancellation request for the active query", async () => {
    const user = userEvent.setup();
    render(
      <QueryView
        panelId="query-stop"
        connectionId="conn-1"
        initialQueryText="select 1"
      />,
    );

    await user.click(screen.getByRole("button", { name: "Run" }));
    const operation = getPostedMessages().find(
      (message) => message.type === "executeQuery",
    )?.payload as { operationId?: string } | undefined;
    expect(operation?.operationId).toBeTruthy();

    await user.click(screen.getByRole("button", { name: "Stop" }));
    expect(getLastPostedMessage()).toEqual({
      type: "cancelQuery",
      payload: { connectionId: "conn-1", operationId: operation?.operationId },
    });
  });

  it("refreshes the bookmark button after the Explorer deletes the matching bookmark", () => {
    render(
      <QueryView
        panelId="bookmark-tab"
        connectionId="conn-1"
        initialQueryText="select 1"
        isBookmarked
      />,
    );
    expect(screen.getByTitle("Already bookmarked")).toBeTruthy();
    act(() => dispatchIncomingMessage("bookmarksChanged", {}));
    const request = getLastPostedMessage();
    expect(request).toMatchObject({
      type: "checkBookmark",
      payload: { connectionId: "conn-1", queryText: "select 1" },
    });
    act(() =>
      dispatchIncomingMessage("bookmarkChecked", {
        ...(request?.payload as object),
        bookmarked: false,
      }),
    );
    expect(screen.getByTitle("Add to Bookmarks")).toBeTruthy();
  });

  it.each([
    false,
    true,
  ])("checks bookmark membership on restore (bookmark exists: %s)", (bookmarked) => {
    render(
      <QueryView
        panelId="restored-bookmark"
        connectionId="conn-1"
        initialQueryText="select 1"
        isBookmarked={!bookmarked}
      />,
    );
    const check = getPostedMessages().find(
      ({ type }) => type === "checkBookmark",
    );
    expect(check?.payload).toMatchObject({
      queryText: "select 1",
      connectionId: "conn-1",
      requestId: expect.any(String),
    });
    act(() =>
      dispatchIncomingMessage("bookmarkChecked", {
        ...(check?.payload as object),
        bookmarked,
      }),
    );
    expect(
      screen.getByTitle(bookmarked ? "Already bookmarked" : "Add to Bookmarks"),
    ).toBeTruthy();
  });

  it("recovers a running pinned query after reload and reconciles a dropped result without replay", () => {
    vi.useFakeTimers();
    const api = mockDurableRunState();
    const target = {
      id: "pinned-connection",
      name: "Pinned",
      type: "mssql",
      targetSessionKey: "c".repeat(64),
    };
    const view = (
      <QueryView
        panelId="relied-on-run"
        connectionId={target.id}
        mssqlDatabase="Original DB"
        targetBinding={{
          connectionId: target.id,
          sessionKey: target.targetSessionKey,
        }}
        queryRunStatus
        initialQueryText="select 1"
      />
    );
    const sendConnections = () =>
      act(() => dispatchIncomingMessage("connections", [target]));
    const first = render(view);
    sendConnections();
    api.postMessage.mockImplementation((message) => {
      if (message.type === "executeQuery") {
        expect(api.getState()).toMatchObject({
          initialState: { view: "query" },
          queryRun: {
            phase: "pending",
            run: message.payload.run,
            target: {
              name: "Pinned",
              label: 'Pinned / "Original DB" (SQL Server)',
            },
          },
        });
      }
    });
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    const { run } = getLastPostedMessage()?.payload as {
      run: QueryRunIdentity;
    };
    expect(run).toEqual({
      panelId: "relied-on-run",
      connectionId: target.id,
      operationId: expect.any(String),
      targetSessionKey: target.targetSessionKey,
      mssqlDatabase: "Original DB",
    });
    expect(api.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({ type: "executeQuery" }),
    );
    first.unmount();
    resetDocumentState();

    render(view);
    sendConnections();
    const firstProbe = lastRunProbe();
    expect(firstProbe.run).toEqual(run);
    const receive = (payload: unknown) =>
      act(() => dispatchIncomingMessage("queryRunStatus", payload));
    receive({ ...firstProbe, status: "running" });
    expect(useQueryStore.getState().status).toBe("running");
    fireEvent.click(screen.getByRole("button", { name: "Stop" }));
    expect(getLastPostedMessage()).toEqual({
      type: "cancelQuery",
      payload: {
        connectionId: run.connectionId,
        operationId: run.operationId,
        run,
      },
    });
    act(() => vi.advanceTimersByTime(2_000));
    const nextProbe = lastRunProbe();
    expect(nextProbe.requestId).not.toBe(firstProbe.requestId);
    receive({ ...firstProbe, status: "completed" });
    receive({
      ...nextProbe,
      run: { ...run, mssqlDatabase: "Other DB" },
      status: "completed",
    });
    receive({
      ...nextProbe,
      run: { ...run, panelId: "other-panel" },
      status: "completed",
    });
    expect(useQueryStore.getState().status).toBe("running");
    receive({ ...nextProbe, status: "completed" });
    expect(useQueryStore.getState().status).toBe("idle");
    expect(
      screen.getByText(
        /previous query completed, but its result was not received/i,
      ),
    ).toBeTruthy();
    expect(api.getState()).not.toHaveProperty("queryRun");
    expect(
      getPostedMessages().filter(({ type }) => type === "executeQuery"),
    ).toEqual([]);
  });

  it.each([
    true,
    false,
  ])("requires review after status replies stop (status support: %s)", (queryRunStatus) => {
    vi.useFakeTimers();
    const api = mockDurableRunState();
    const view = (
      <QueryView
        panelId="no-reply"
        connectionId="conn-1"
        queryRunStatus={queryRunStatus}
        initialQueryText="select 1"
      />
    );
    const first = render(view);
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    const request = getLastPostedMessage()?.payload as { operationId: string };
    act(() => vi.advanceTimersByTime(8_000));
    if (queryRunStatus) {
      act(() =>
        dispatchIncomingMessage("queryRunStatus", {
          ...lastRunProbe(),
          status: "running",
        }),
      );
      // An ACK confirms activity, not completion; continue probing after it.
      act(() => vi.advanceTimersByTime(8_000));
    }
    expect(useQueryStore.getState().status).toBe("running");
    act(() => vi.advanceTimersByTime(2_000));
    expect(useQueryStore.getState().status).toBe("idle");
    expect(api.getState()).toMatchObject({
      queryRun: { phase: "unknown", run: { operationId: request.operationId } },
    });

    first.unmount();
    resetDocumentState();
    render(view);
    const run = screen.getByRole<HTMLButtonElement>("button", { name: "Run" });
    expect(run.disabled).toBe(true);
    expect(
      screen.getByRole("alert", { name: "Previous query outcome" }).textContent,
    ).toContain("outcome is unknown");
    fireEvent.keyDown(screen.getByLabelText("SQL editor"), { key: "F5" });
    fireEvent.click(run);
    expect(
      getPostedMessages().filter(({ type }) => type === "executeQuery"),
    ).toHaveLength(0);
    fireEvent.click(
      screen.getByRole("button", { name: "I checked the previous query" }),
    );
    expect(api.getState()).not.toHaveProperty("queryRun");
    expect(
      getPostedMessages().filter(({ type }) => type === "executeQuery"),
    ).toHaveLength(0);
    fireEvent.click(run);
    expect(getLastPostedMessage()?.type).toBe("executeQuery");
    expect(getLastPostedMessage()?.payload).not.toMatchObject({
      operationId: request.operationId,
    });
  });

  it("does not send the query if the recovery marker cannot be saved", () => {
    const api = mockDurableRunState();
    api.setState.mockImplementation(() => {
      throw new Error("state write failed");
    });
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    expect(
      getPostedMessages().filter(({ type }) => type === "executeQuery"),
    ).toHaveLength(0);
    expect(screen.getByTestId("results-panel").textContent).toContain(
      "The query was not sent.",
    );
  });

  it("recovers a live run from a lost rejection and does not retry it", () => {
    vi.useFakeTimers();
    const api = mockDurableRunState();
    render(
      <QueryView
        connectionId="conn-1"
        queryRunStatus
        initialQueryText="SELECT 1"
      />,
    );
    const runButton = screen.getByRole<HTMLButtonElement>("button", {
      name: "Run",
    });
    fireEvent.click(runButton);
    const issued = getLastPostedMessage()?.payload as { run: QueryRunIdentity };
    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...issued.run,
        run: issued.run,
        runOutcome: "not-run",
        // No result fields; the next probe can still resolve the marker.
      }),
    );
    expect(runButton.disabled).toBe(true);
    act(() => vi.advanceTimersByTime(2_000));
    act(() =>
      dispatchIncomingMessage("queryRunStatus", {
        ...lastRunProbe(),
        status: "not-run",
      }),
    );
    expect(runButton.disabled).toBe(false);
    expect(
      screen.getByText(/previous query was not sent to the database/i),
    ).toBeTruthy();
    expect(api.getState()).not.toHaveProperty("queryRun");
    expect(
      getPostedMessages().filter(({ type }) => type === "executeQuery"),
    ).toHaveLength(1);
  });

  it("recovers a run for the binding confirmed after the panel HTML was built", () => {
    const api = mockDurableRunState();
    const a = { connectionId: "conn-1", sessionKey: "a".repeat(64) };
    const b = { connectionId: "conn-2", sessionKey: "b".repeat(64) };
    const run = {
      panelId: "old-html",
      operationId: "on-b",
      connectionId: b.connectionId,
      targetSessionKey: b.sessionKey,
    };
    api.setState({ queryRun: { phase: "pending", run } });
    render(
      <QueryView
        panelId={run.panelId}
        connectionId={a.connectionId}
        targetBinding={a}
        queryRunStatus
        initialQueryText="SELECT 1"
      />,
    );
    expect(lastRunProbe().run).toEqual(run);
    fireEvent.click(screen.getByRole("button", { name: "Stop" }));
    expect(
      getPostedMessages().find(({ type }) => type === "cancelQuery"),
    ).toBeUndefined();
    act(() => {
      dispatchIncomingMessage("queryTargetBinding", b);
      dispatchIncomingMessage("connections", [
        {
          id: b.connectionId,
          name: "B",
          type: "pg",
          targetSessionKey: b.sessionKey,
        },
      ]);
    });
    expect(
      screen.getByRole("combobox", { name: "Active connection" }),
    ).toHaveProperty("value", b.connectionId);
    expect(useQueryStore.getState().status).toBe("running");
    act(() =>
      dispatchIncomingMessage("queryRunStatus", {
        ...lastRunProbe(),
        status: "completed",
      }),
    );
    expect(api.getState()).not.toHaveProperty("queryRun");
    expect(useQueryStore.getState().status).toBe("idle");
    expect(
      getPostedMessages().find(({ type }) => type === "executeQuery"),
    ).toBeUndefined();
  });

  it("uses a new operation ID only after review when a restored run has no host record", () => {
    mockDurableRunState();
    const targets = [
      { id: "conn-1", name: "A", type: "pg", targetSessionKey: "a".repeat(64) },
      { id: "conn-2", name: "B", type: "pg", targetSessionKey: "b".repeat(64) },
    ] as const;
    const [targetA, targetB] = targets;
    const view = (
      <QueryView
        panelId="reloaded-query"
        connectionId={targetA.id}
        targetBinding={{
          connectionId: targetA.id,
          sessionKey: targetA.targetSessionKey,
        }}
        queryRunStatus
        initialQueryText="select 1"
      />
    );
    const receiveConnections = () =>
      act(() => dispatchIncomingMessage("connections", targets));
    const first = render(view);
    receiveConnections();
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    const oldOperation = useQueryStore.getState().activeOperation;
    expect(oldOperation).toMatchObject({
      connectionId: targetA.id,
      operationId: expect.any(String),
    });
    first.unmount();

    // A document reload resets the webview stores, unlike a React remount.
    resetDocumentState();
    render(view);
    receiveConnections();
    act(() =>
      dispatchIncomingMessage("queryRunStatus", {
        ...lastRunProbe(),
        status: "unknown",
      }),
    );
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Run" }).disabled,
    ).toBe(true);
    fireEvent.change(
      screen.getByRole("combobox", { name: "Active connection" }),
      { target: { value: targetB.id } },
    );
    const change = getLastPostedMessage();
    expect(change).toEqual({
      type: "activeConnectionChanged",
      payload: {
        connectionId: targetB.id,
        targetSessionKey: targetB.targetSessionKey,
        requestId: expect.any(String),
      },
    });
    act(() =>
      dispatchIncomingMessage("queryTargetChangeResult", {
        requestId: (change?.payload as { requestId: string }).requestId,
        accepted: true,
        binding: {
          connectionId: targetB.id,
          sessionKey: targetB.targetSessionKey,
        },
      }),
    );
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Run" }).disabled,
    ).toBe(true);
    fireEvent.click(
      screen.getByRole("button", { name: "I checked the previous query" }),
    );
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    const newOperation = useQueryStore.getState().activeOperation;
    expect(newOperation).toMatchObject({
      connectionId: targetB.id,
      operationId: expect.any(String),
    });
    expect(newOperation?.operationId).not.toBe(oldOperation?.operationId);
    expect(getLastPostedMessage()).toEqual({
      type: "executeQuery",
      payload: {
        ...newOperation,
        queryText: "select 1",
        targetSessionKey: targetB.targetSessionKey,
        run: expect.objectContaining({
          connectionId: targetB.id,
          targetSessionKey: targetB.targetSessionKey,
        }),
      },
    });
    const { run: activeRun } = getLastPostedMessage()?.payload as {
      run: QueryRunIdentity;
    };

    const reply = {
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 1,
    };
    act(() => {
      dispatchIncomingMessage("queryResult", { ...reply, ...oldOperation });
      dispatchIncomingMessage("queryResult", {
        ...reply,
        ...newOperation,
        connectionId: targetA.id,
      });
      dispatchIncomingMessage("queryResult", {
        ...reply,
        ...oldOperation,
        connectionId: targetB.id,
      });
    });
    expect(useQueryStore.getState().status).toBe("running");
    fireEvent.click(screen.getByRole("button", { name: "Stop" }));
    expect(getLastPostedMessage()).toEqual({
      type: "cancelQuery",
      payload: { ...newOperation, run: activeRun },
    });
    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...reply,
        ...newOperation,
        error: "Query B interrupted",
        run: activeRun,
        runOutcome: "unknown",
      }),
    );
    expect(useQueryStore.getState()).toMatchObject({
      status: "error",
      result: { error: "Query B interrupted" },
    });
  });

  it("blocks Run (including F5) and Bookmark until the latest target selection is acknowledged", () => {
    const targets = ["a", "b", "c"].map((id) => ({
      id,
      name: id,
      type: "pg",
      targetSessionKey: id.repeat(64),
    }));
    const binding = (id: string) => ({
      connectionId: id,
      sessionKey: id.repeat(64),
    });
    render(
      <QueryView
        connectionId="a"
        targetBinding={binding("a")}
        initialQueryText="select 1"
      />,
    );
    act(() => dispatchIncomingMessage("connections", targets));
    clearPostedMessages();
    const select =
      screen.getByLabelText<HTMLSelectElement>("Active connection");
    const editor = screen.getByLabelText("SQL editor");
    const run = screen.getByRole<HTMLButtonElement>("button", { name: "Run" });
    const bookmark = screen.getByRole<HTMLButtonElement>("button", {
      name: "Bookmark",
    });
    const selectTarget = (id: string) => {
      fireEvent.change(select, { target: { value: id } });
      return (getLastPostedMessage()?.payload as { requestId: string })
        .requestId;
    };

    let first!: string;
    act(() => {
      first = selectTarget("b");
      fireEvent.keyDown(editor, { key: "F5" });
      fireEvent.click(bookmark);
    });
    expect(select.value).toBe("b");
    expect(useConnectionStore.getState().activeConnectionId).toBe("a");
    expect(run.disabled).toBe(true);
    expect(bookmark.disabled).toBe(true);
    fireEvent.click(run);
    fireEvent.click(bookmark);
    const second = selectTarget("c");
    const latest = selectTarget("b");
    expect(new Set([first, second, latest]).size).toBe(3);

    act(() => {
      dispatchIncomingMessage("queryTargetChangeResult", {
        requestId: first,
        accepted: true,
        binding: binding("b"),
      });
      dispatchIncomingMessage("queryTargetChangeResult", {
        requestId: second,
        accepted: false,
        binding: binding("a"),
      });
      dispatchIncomingMessage("queryTargetBinding", binding("c"));
      dispatchIncomingMessage("connections", targets);
    });
    fireEvent.keyDown(editor, { key: "F5" });
    expect(getPostedMessages().map(({ type }) => type)).toEqual([
      "activeConnectionChanged",
      "activeConnectionChanged",
      "activeConnectionChanged",
    ]);
    expect(run.disabled).toBe(true);
    expect(bookmark.disabled).toBe(true);
    expect(useConnectionStore.getState().activeConnectionId).toBe("a");

    act(() =>
      dispatchIncomingMessage("queryTargetChangeResult", {
        requestId: latest,
        accepted: true,
        binding: binding("b"),
      }),
    );
    act(() => dispatchIncomingMessage("queryTargetBinding", binding("c")));
    expect(select.value).toBe("b");
    expect(run.disabled).toBe(false);
    expect(bookmark.disabled).toBe(false);
    fireEvent.click(bookmark);
    expect(getLastPostedMessage()).toMatchObject({
      type: "addBookmark",
      payload: {
        connectionId: "b",
        targetSessionKey: "b".repeat(64),
        queryText: "select 1",
      },
    });
    fireEvent.keyDown(editor, { key: "F5" });
    expect(getLastPostedMessage()).toMatchObject({
      type: "executeQuery",
      payload: {
        connectionId: "b",
        targetSessionKey: "b".repeat(64),
        queryText: "select 1",
      },
    });
  });

  it.each([
    "a",
    "b",
  ])("restores the host's confirmed target %s and preserves the draft after a refusal", (confirmedId) => {
    const targets = ["a", "b", "c"].map((id) => ({
      id,
      name: id,
      type: "pg",
      targetSessionKey: id.repeat(64),
    }));
    const initial = { connectionId: "a", sessionKey: "a".repeat(64) };
    const confirmed = {
      connectionId: confirmedId,
      sessionKey: confirmedId.repeat(64),
    };
    render(
      <QueryView
        connectionId="a"
        targetBinding={initial}
        initialQueryText="select 1"
      />,
    );
    act(() => dispatchIncomingMessage("connections", targets));
    const editor = screen.getByLabelText("SQL editor");
    fireEvent.change(editor, { target: { value: "select 2" } });
    const select =
      screen.getByLabelText<HTMLSelectElement>("Active connection");
    fireEvent.change(select, { target: { value: "b" } });
    if (confirmedId === "b") {
      // The host committed B, but the user selected C before the reply arrived.
      fireEvent.change(select, { target: { value: "c" } });
    }
    const { requestId } = getLastPostedMessage()?.payload as {
      requestId: string;
    };
    act(() =>
      dispatchIncomingMessage("queryTargetChangeResult", {
        requestId,
        accepted: false,
        binding: confirmed,
      }),
    );
    expect(
      screen.getByRole("alert", { name: "Target change error" }),
    ).toBeTruthy();
    expect(select.value).toBe(confirmedId);
    expect(editor).toHaveProperty("value", "select 2");
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Bookmark" })
        .disabled,
    ).toBe(false);
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "executeQuery",
      payload: {
        connectionId: confirmedId,
        targetSessionKey: confirmed.sessionKey,
        queryText: "select 2",
      },
    });
  });

  it("persists and restores the current editor text by panel ID", () => {
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      getState: ReturnType<typeof vi.fn>;
      setState: ReturnType<typeof vi.fn>;
    };
    const first = render(
      <QueryView
        panelId="query-draft"
        connectionId="conn-1"
        initialQueryText="select 1"
      />,
    );
    fireEvent.change(screen.getByLabelText("SQL editor"), {
      target: { value: "select 2" },
    });
    const persisted = api.setState.mock.calls.at(-1)?.[0] as
      | Record<string, unknown>
      | undefined;
    expect(persisted?.queryDraft).toEqual({
      panelId: "query-draft",
      text: "select 2",
      activeConnectionId: "conn-1",
    });
    first.unmount();

    api.getState.mockReturnValue(persisted);
    render(
      <QueryView
        panelId="query-draft"
        connectionId="conn-1"
        initialQueryText="select 1"
      />,
    );
    expect(
      (screen.getByLabelText("SQL editor") as HTMLTextAreaElement).value,
    ).toBe("select 2");
  });

  it.each([
    { database: undefined, duplicateName: false, type: "pg" },
    { database: "Pinned DB", duplicateName: false, type: "pg" },
    { database: "Pinned DB", duplicateName: true, type: "pg" },
    { database: "Pinned DB", duplicateName: true, type: "mssql" },
  ])("preserves a retargeted draft and identifies the original connection ($type, duplicate name: $duplicateName)", ({
    database,
    duplicateName,
    type,
  }) => {
    const connectionId = "existing";
    const oldKey = "a".repeat(64);
    const nextKey = "b".repeat(64);
    const connection = {
      id: connectionId,
      name: type === "mssql" ? "SQL Server" : "Same name",
      type,
      duplicateName,
    };
    const api = mockDurableRunState();
    render(
      <QueryView
        panelId="managed-draft"
        connectionId={connectionId}
        {...(type === "pg"
          ? { postgresDatabase: database }
          : { mssqlDatabase: database })}
        targetBinding={{ connectionId, sessionKey: oldKey }}
        initialQueryText="select 1"
      />,
    );
    const connections = (key: string) =>
      act(() =>
        dispatchIncomingMessage("connections", [
          {
            ...connection,
            name: key === oldKey ? connection.name : "Renamed profile",
            database: key === oldKey ? "Original default" : "New default",
            targetSessionKey: key,
          },
        ]),
      );
    connections(oldKey);
    const editor = screen.getByLabelText("SQL editor");
    const run = screen.getByRole<HTMLButtonElement>("button", { name: "Run" });
    fireEvent.change(editor, {
      target: { value: "select current_database()" },
    });
    fireEvent.click(run);
    const submission = getLastPostedMessage();
    expect(submission).toMatchObject({
      type: "executeQuery",
      payload: { connectionId, targetSessionKey: oldKey },
    });
    connections(nextKey);
    expect(run.disabled).toBe(true);
    expect(
      screen.getByRole("alert", { name: "Query target review" }).textContent,
    ).toContain("confirm the target");
    const outcomeAlert = screen.getByRole("alert", {
      name: "Previous query outcome",
    }).textContent;
    expect(outcomeAlert).toContain("outcome is unknown");
    expect(outcomeAlert).toContain(`(${connection.name}`);
    expect(outcomeAlert).toContain(
      JSON.stringify(database ?? "Original default"),
    );
    expect(outcomeAlert).toContain(
      "The connection's settings changed since that run.",
    );
    expect(outcomeAlert).not.toMatch(/Renamed profile|New default/);
    if (type === "mssql")
      expect(outcomeAlert?.match(/SQL Server/g)).toHaveLength(1);
    if (duplicateName) {
      expect(outcomeAlert).toContain(`${connection.name} [${connectionId}]`);
    } else {
      expect(outcomeAlert).not.toContain(connectionId);
    }
    expect(screen.queryByRole("button", { name: "Stop" })).toBeNull();
    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...(submission?.payload as object),
        columns: ["value"],
        rows: [{ value: "old" }],
        rowCount: 1,
        executionTimeMs: 1,
      }),
    );
    expect(useQueryStore.getState().status).toBe("idle");
    fireEvent.keyDown(editor, { key: "F5" });
    expect(
      getPostedMessages().filter(({ type }) => type === "executeQuery"),
    ).toHaveLength(1);
    expect(api.setState.mock.lastCall?.[0]).toMatchObject({
      queryDraft: { targetBinding: { connectionId, sessionKey: oldKey } },
    });
    expect(editor).toHaveProperty("value", "select current_database()");
    fireEvent.click(screen.getByRole("button", { name: "Use current target" }));
    const change = getLastPostedMessage();
    expect(change).toEqual({
      type: "activeConnectionChanged",
      payload: {
        connectionId,
        targetSessionKey: nextKey,
        requestId: expect.any(String),
      },
    });
    expect(run.disabled).toBe(true);
    act(() =>
      dispatchIncomingMessage("queryTargetChangeResult", {
        requestId: (change?.payload as { requestId: string }).requestId,
        accepted: true,
        binding: { connectionId, sessionKey: nextKey },
      }),
    );
    expect(
      screen.queryByRole("alert", { name: "Query target review" }),
    ).toBeNull();
    expect(run.disabled).toBe(true);
    fireEvent.click(
      screen.getByRole("button", { name: "I checked the previous query" }),
    );
    expect(
      screen.queryByRole("alert", { name: "Previous query outcome" }),
    ).toBeNull();
    expect(run.disabled).toBe(false);
    expect(api.setState.mock.lastCall?.[0]).toMatchObject({
      queryDraft: {
        text: "select current_database()",
        targetBinding: { connectionId, sessionKey: nextKey },
      },
    });
    if (database !== undefined) {
      expect(
        screen.queryByRole("combobox", { name: "Active connection" }),
      ).toBeNull();
      expect(screen.getByText(/Pinned target:/).textContent).toContain(
        database,
      );
    }
    fireEvent.click(run);
    expect(getLastPostedMessage()).toMatchObject({
      type: "executeQuery",
      payload: {
        connectionId,
        targetSessionKey: nextKey,
        queryText: "select current_database()",
      },
    });
  });

  it("keeps an older restored draft blocked when the removed profile reappears", () => {
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      getState: ReturnType<typeof vi.fn>;
    };
    const connectionId = "removed-profile";
    api.getState.mockReturnValue({
      queryDraft: {
        panelId: "older-draft",
        activeConnectionId: connectionId,
        text: "select 42",
      },
    });
    render(
      <QueryView
        panelId="older-draft"
        connectionId="initial"
        targetBinding={{ connectionId, sessionKey: null }}
        initialQueryText="select 1"
      />,
    );
    const other = {
      id: "available",
      name: "Available",
      type: "pg",
      targetSessionKey: "c".repeat(64),
    };
    act(() => dispatchIncomingMessage("connections", [other]));
    expect(screen.getByRole("alert").textContent).toContain("unavailable");
    expect(
      screen.queryByRole("button", { name: "Use current target" }),
    ).toBeNull();
    act(() =>
      dispatchIncomingMessage("connections", [
        other,
        {
          id: connectionId,
          name: "Returned",
          type: "pg",
          targetSessionKey: "d".repeat(64),
        },
      ]),
    );
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Run" }).disabled,
    ).toBe(true);
    expect(screen.getByLabelText("SQL editor")).toHaveProperty(
      "value",
      "select 42",
    );
    fireEvent.change(screen.getByLabelText("Active connection"), {
      target: { value: other.id },
    });
    expect(getLastPostedMessage()).toEqual({
      type: "activeConnectionChanged",
      payload: {
        connectionId: other.id,
        targetSessionKey: other.targetSessionKey,
        requestId: expect.any(String),
      },
    });
  });

  it("requires an explicit choice when the persisted active connection was removed", () => {
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      getState: ReturnType<typeof vi.fn>;
    };
    api.getState.mockReturnValue({
      queryDraft: {
        panelId: "query-removed-connection",
        text: "select 1",
        activeConnectionId: "removed-connection",
      },
    });
    render(
      <QueryView
        panelId="query-removed-connection"
        connectionId="removed-connection"
        initialQueryText="select 0"
      />,
    );

    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-2", name: "Secondary", type: "pg" },
        { id: "conn-3", name: "Tertiary", type: "mysql" },
      ]),
    );

    expect(
      (screen.getByLabelText("Active connection") as HTMLSelectElement).value,
    ).toBe("");
    expect(
      (screen.getByRole("button", { name: "Run" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      (screen.getByLabelText("Active connection") as HTMLSelectElement)
        .disabled,
    ).toBe(false);
    expect(screen.getByRole("option", { name: "—" })).toBeTruthy();
    expect(screen.queryByText("Indexing schema…")).toBeNull();
    for (const name of ["Run", "Clear", "Format", "Bookmark"]) {
      expect(
        (screen.getByRole("button", { name }) as HTMLButtonElement).disabled,
      ).toBe(true);
    }
    expect(
      getPostedMessages().some(
        (message) => message.type === "activeConnectionChanged",
      ),
    ).toBe(false);
  });

  it.each([
    {
      text: "select 2",
      draftConnectionId: "conn-1",
      expectedBookmarked: false,
    },
    { text: "select 1", draftConnectionId: "conn-1", expectedBookmarked: true },
    {
      text: "  select 1  ",
      draftConnectionId: "conn-1",
      expectedBookmarked: true,
    },
    {
      text: "select 1",
      draftConnectionId: "conn-2",
      expectedBookmarked: false,
    },
  ])("restores bookmark status for draft $text on $draftConnectionId (bookmarked=$expectedBookmarked)", async ({
    text,
    draftConnectionId,
    expectedBookmarked,
  }) => {
    const user = userEvent.setup();
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      getState: ReturnType<typeof vi.fn>;
    };
    api.getState.mockReturnValue({
      queryDraft: {
        panelId: "qp_42",
        text,
        activeConnectionId: draftConnectionId,
      },
    });
    render(
      <QueryView
        panelId="qp_42"
        connectionId="conn-1"
        initialQueryText="select 1"
        isBookmarked
      />,
    );
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-1", name: "Original", type: "pg" },
        { id: "conn-2", name: "Other", type: "pg" },
      ]),
    );
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    expect(
      (screen.getByLabelText("SQL editor") as HTMLTextAreaElement).value,
    ).toBe(text);
    expect(button.disabled).toBe(expectedBookmarked);
    expect(button.title).toBe(
      expectedBookmarked ? "Already bookmarked" : "Add to Bookmarks",
    );
    clearPostedMessages();
    await user.click(button);
    if (expectedBookmarked) {
      expect(getPostedMessages()).toEqual([]);
      await user.selectOptions(
        screen.getByLabelText("Active connection"),
        "conn-2",
      );
      expect(button.disabled).toBe(false);
      await user.click(button);
      expect(getLastPostedMessage()?.payload).toMatchObject({
        queryText: text.trim(),
        connectionId: "conn-2",
      });
    } else {
      const request = getLastPostedMessage();
      expect(request).toMatchObject({
        type: "addBookmark",
        payload: {
          queryText: text.trim(),
          connectionId: draftConnectionId,
          requestId: expect.any(String),
        },
      });
      receiveBookmark({ ...(request?.payload as object), ok: true });
      expect(button.disabled).toBe(true);
      expect(button.title).toBe("Already bookmarked");
    }
  });

  it("invalidates bookmarks on externally changed active connections", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    const button = screen.getByRole("button", {
      name: "Bookmark",
    }) as HTMLButtonElement;
    await user.click(button);
    const first = getLastPostedMessage()?.payload;
    act(() => {
      useConnectionStore.getState().setActiveConnection("conn-2");
      dispatchIncomingMessage("bookmarkSaved", {
        ...(first as object),
        ok: true,
      });
    });
    expect(button.disabled).toBe(false);
    expect(button.title).toBe("Add to Bookmarks");
    await user.click(button);
    expect(getLastPostedMessage()?.payload).toMatchObject({
      connectionId: "conn-2",
    });
  });

  it("refuses to run several non-empty editor selections", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    dispatchIncomingMessage("connections", [
      { id: "conn-1", name: "First", type: "pg" },
    ]);
    selectionOverride.current = null;

    await user.click(screen.getByRole("button", { name: "Run" }));

    expect(
      getPostedMessages().filter((message) => message.type === "executeQuery"),
    ).toHaveLength(0);
    expect(useQueryStore.getState()).toMatchObject({
      status: "error",
      result: {
        error:
          "Multiple selections cannot be run together. Select a single query to run.",
      },
    });
  });

  it("keeps a running query controllable after the view remounts", async () => {
    const user = userEvent.setup();
    const connections = [{ id: "conn-1", name: "First", type: "pg" }];
    const { unmount } = render(
      <QueryView connectionId="conn-1" initialQueryText="select 1" />,
    );
    dispatchIncomingMessage("connections", connections);
    await user.click(screen.getByRole("button", { name: "Run" }));
    const request = getPostedMessages().find(
      (message) => message.type === "executeQuery",
    )?.payload as { operationId: string; connectionId: string };
    unmount();

    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    act(() => dispatchIncomingMessage("connections", connections));
    expect(useQueryStore.getState().status).toBe("running");

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Stop" }));
    expect(getLastPostedMessage()).toEqual({
      type: "cancelQuery",
      payload: {
        connectionId: request.connectionId,
        operationId: request.operationId,
      },
    });

    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...request,
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
      }),
    );
    expect(useQueryStore.getState().status).toBe("success");
    await user.click(screen.getByRole("button", { name: "Run" }));
    const nextRequest = getLastPostedMessage();
    expect(nextRequest?.type).toBe("executeQuery");
    const newId = (nextRequest?.payload as { operationId: string }).operationId;
    expect(newId).not.toBe(request.operationId);
  });

  it("locks the editor and connection while a query is running", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    dispatchIncomingMessage("connections", [
      { id: "conn-1", name: "First", type: "pg" },
      { id: "conn-2", name: "Second", type: "pg" },
    ]);
    await user.click(screen.getByRole("button", { name: "Run" }));
    const oldRequest = getPostedMessages().find(
      (message) => message.type === "executeQuery",
    )?.payload;
    expect(oldRequest).toMatchObject({
      connectionId: "conn-1",
      operationId: expect.any(String),
    });
    expect(useQueryStore.getState().status).toBe("running");
    const editor = screen.getByLabelText("SQL editor") as HTMLTextAreaElement;
    const connectionSelect = screen.getByRole("combobox", {
      name: "Active connection",
    }) as HTMLSelectElement;
    expect(editor.readOnly).toBe(true);
    expect(connectionSelect.disabled).toBe(true);
    for (const name of ["Run", "Clear", "Format", "Bookmark"]) {
      expect(
        (screen.getByRole("button", { name }) as HTMLButtonElement).disabled,
      ).toBe(true);
    }
    expect(
      (screen.getByRole("button", { name: "Stop" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false);
    fireEvent.keyDown(editor, { key: "F5" });
    fireEvent.keyDown(editor, { key: "Enter", ctrlKey: true });
    expect(
      getPostedMessages().filter((message) => message.type === "executeQuery"),
    ).toHaveLength(1);
    expect(useQueryStore.getState().status).toBe("running");

    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...(oldRequest as object),
        connectionId: "conn-1",
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
      }),
    );
    expect(useQueryStore.getState().status).toBe("success");
    expect(editor.readOnly).toBe(false);
    expect(connectionSelect.disabled).toBe(false);
  });

  it("clears a removed connection without selecting another and ignores stale responses", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-1", name: "First", type: "pg" },
        { id: "conn-2", name: "Second", type: "pg" },
      ]),
    );
    await user.click(screen.getByRole("button", { name: "Run" }));
    const oldRequest = getLastPostedMessage()?.payload as {
      operationId: string;
      connectionId: string;
    };
    expect(useQueryStore.getState().status).toBe("running");

    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-2", name: "Second", type: "pg" },
      ]),
    );
    expect(useQueryStore.getState().status).toBe("idle");
    expect(screen.queryByRole("button", { name: "Stop" })).toBeNull();
    expect(
      (screen.getByRole("button", { name: "Run" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      (screen.getByLabelText("SQL editor") as HTMLTextAreaElement).value,
    ).toBe("select 1");
    expect(useConnectionStore.getState().activeConnectionId).toBe("");
    clearPostedMessages();
    fireEvent.keyDown(screen.getByLabelText("SQL editor"), { key: "F5" });
    fireEvent.keyDown(screen.getByLabelText("SQL editor"), {
      key: "Enter",
      ctrlKey: true,
    });
    expect(getPostedMessages()).toEqual([]);
    const staleResult = {
      ...oldRequest,
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 0,
      error: "Old connection failed",
    };
    act(() => dispatchIncomingMessage("queryResult", staleResult));
    expect(useQueryStore.getState().status).toBe("idle");
    await user.selectOptions(
      screen.getByLabelText("Active connection"),
      "conn-2",
    );
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Run" }).disabled,
    ).toBe(true);
    await user.click(
      screen.getByRole("button", { name: "I checked the previous query" }),
    );
    await user.click(screen.getByRole("button", { name: "Run" }));
    const newRequest = getLastPostedMessage()?.payload as {
      operationId: string;
      connectionId: string;
    };
    expect(newRequest.connectionId).toBe("conn-2");
    expect(newRequest.operationId).not.toBe(oldRequest.operationId);
    act(() => dispatchIncomingMessage("queryResult", staleResult));
    expect(useQueryStore.getState().status).toBe("running");
    await user.click(screen.getByRole("button", { name: "Stop" }));
    expect(getLastPostedMessage()).toEqual({
      type: "cancelQuery",
      payload: {
        connectionId: newRequest.connectionId,
        operationId: newRequest.operationId,
      },
    });
    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...newRequest,
        columns: [],
        rows: [],
        rowCount: 1,
        executionTimeMs: 1,
      }),
    );
    expect(useQueryStore.getState().status).toBe("success");
  });

  it.each([
    "success",
    "error",
  ])("cleans up after the sole connection is removed and ignores stale %s", async (outcome) => {
    const user = userEvent.setup();
    render(
      <QueryView
        panelId="query-empty-connections"
        connectionId="conn-1"
        initialQueryText="select 1"
      />,
    );
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-1", name: "Only connection", type: "pg" },
      ]),
    );
    await user.click(screen.getByRole("button", { name: "Run" }));
    const oldRequest = getLastPostedMessage()?.payload as {
      operationId: string;
      connectionId: string;
    };
    const staleResult = {
      ...oldRequest,
      columns: [],
      rows: [],
      rowCount: 1,
      executionTimeMs: 1,
      ...(outcome === "error" ? { error: "Removed connection failed" } : {}),
    };
    clearPostedMessages();
    act(() => {
      dispatchIncomingMessage("connections", []);
      fireEvent.keyDown(screen.getByLabelText("SQL editor"), { key: "F5" });
      fireEvent.click(screen.getByRole("button", { name: "Bookmark" }));
      dispatchIncomingMessage("queryResult", staleResult);
    });
    expect(useQueryStore.getState()).toMatchObject({
      status: "idle",
      result: null,
    });
    expect(useConnectionStore.getState().activeConnectionId).toBe("");
    expect(screen.queryByRole("button", { name: "Stop" })).toBeNull();
    expect(
      (screen.getByRole("button", { name: "Run" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      (screen.getByRole("button", { name: "Bookmark" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      (screen.getByLabelText("Active connection") as HTMLSelectElement).value,
    ).toBe("");
    expect(screen.getByRole("option", { name: "—" })).toBeTruthy();
    expect(screen.queryByTitle("Loading connections…")).toBeNull();
    expect(
      (screen.getByLabelText("SQL editor") as HTMLTextAreaElement).value,
    ).toBe("select 1");
    fireEvent.keyDown(screen.getByLabelText("SQL editor"), {
      key: "Enter",
      ctrlKey: true,
    });
    expect(getPostedMessages()).toEqual([]);
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      setState: ReturnType<typeof vi.fn>;
    };
    expect(api.setState.mock.calls.at(-1)?.[0]).toMatchObject({
      queryDraft: {
        panelId: "query-empty-connections",
        text: "select 1",
        activeConnectionId: "",
      },
    });

    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-2", name: "New connection", type: "pg" },
      ]),
    );
    expect(useConnectionStore.getState().activeConnectionId).toBe("");
    expect(
      (screen.getByRole("button", { name: "Run" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    await user.selectOptions(
      screen.getByLabelText("Active connection"),
      "conn-2",
    );
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Run" }).disabled,
    ).toBe(true);
    await user.click(
      screen.getByRole("button", { name: "I checked the previous query" }),
    );
    await user.click(screen.getByRole("button", { name: "Run" }));
    const newRequest = getLastPostedMessage()?.payload as {
      operationId: string;
      connectionId: string;
    };
    expect(newRequest.connectionId).toBe("conn-2");
    expect(newRequest.operationId).not.toBe(oldRequest.operationId);
    act(() => dispatchIncomingMessage("queryResult", staleResult));
    expect(useQueryStore.getState().status).toBe("running");
    expect(getPostedMessages()).not.toContainEqual({
      type: "getSchema",
      payload: { connectionId: "conn-1" },
    });
  });

  it("does not restore the removed initial connection from a persisted empty selection", () => {
    const api = window.__vscode as NonNullable<Window["__vscode"]> & {
      getState: ReturnType<typeof vi.fn>;
    };
    api.getState.mockReturnValue({
      queryDraft: {
        panelId: "query-no-connection",
        text: "select 1",
        activeConnectionId: "",
      },
    });
    render(
      <QueryView
        panelId="query-no-connection"
        connectionId="removed-connection"
        initialQueryText="select 0"
      />,
    );
    act(() =>
      dispatchIncomingMessage("connections", [
        { id: "conn-2", name: "Other database", type: "pg" },
      ]),
    );
    for (const name of ["Run", "Clear", "Format", "Bookmark"]) {
      expect(
        (screen.getByRole("button", { name }) as HTMLButtonElement).disabled,
      ).toBe(true);
    }
    expect(screen.getByRole("option", { name: "—" })).toBeTruthy();
    fireEvent.keyDown(screen.getByLabelText("SQL editor"), { key: "F5" });
    expect(useConnectionStore.getState().activeConnectionId).toBe("");
    expect(getPostedMessages()).toEqual([{ type: "getConnections" }]);
    expect(useQueryStore.getState().status).toBe("idle");
  });

  it("auto-formats when the active connection presentation arrives after mount", async () => {
    render(<QueryView connectionId="conn-1" initialQueryText="select 1" />);

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          formatOnOpen: true,
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    await waitFor(() => {
      expect(formatMock).toHaveBeenCalledWith("postgresql");
    });
  });

  it("requests connections and schema, updates the active connection, and reacts to schema messages", async () => {
    const user = userEvent.setup();
    const { container } = render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select * from users"
        connectionType="pg"
        editorPresentation={{
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        }}
      />,
    );

    await waitFor(() => {
      expect(getPostedMessages()).toEqual(
        expect.arrayContaining([
          { type: "getConnections" },
          { type: "getSchema", payload: { connectionId: "conn-1" } },
        ]),
      );
    });

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
      {
        id: "conn-2",
        name: "Mongo",
        type: "mongodb",
        editorPresentation: {
          editorLanguage: "javascript",
        },
      },
      {
        id: "conn-3",
        name: "Redis",
        type: "redis",
        editorPresentation: {
          editorLanguage: "plaintext",
        },
      },
      {
        id: "conn-4",
        name: "Dynamo",
        type: "dynamodb",
        editorPresentation: {
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
          allowFormatting: false,
        },
      },
    ]);
    dispatchIncomingMessage("schema", {
      connectionId: "conn-1",
      schema: [
        {
          database: "app_db",
          schema: "public",
          object: "users",
          columns: [],
        },
      ],
    });

    await waitFor(() => {
      expect(screen.getByTestId("monaco-schema-count").textContent).toBe("1");
    });

    await expectNoAxeViolations(container);

    clearPostedMessages();

    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-2",
    );

    await waitFor(() => {
      expect(getPostedMessages()).toEqual(
        expect.arrayContaining([
          {
            type: "activeConnectionChanged",
            payload: { connectionId: "conn-2" },
          },
          { type: "getSchema", payload: { connectionId: "conn-2" } },
        ]),
      );
    });

    await waitFor(() => {
      expect(screen.getByLabelText("Query editor")).toBeTruthy();
      expect(screen.getByTestId("monaco-language").textContent).toBe(
        "javascript",
      );
      expect(screen.getByTestId("monaco-dialect").textContent).toBe("none");
      expect(
        (screen.getByRole("button", { name: "Format" }) as HTMLButtonElement)
          .disabled,
      ).toBe(true);
    });

    clearPostedMessages();

    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-3",
    );

    await waitFor(() => {
      expect(getPostedMessages()).toEqual(
        expect.arrayContaining([
          {
            type: "activeConnectionChanged",
            payload: { connectionId: "conn-3" },
          },
          { type: "getSchema", payload: { connectionId: "conn-3" } },
        ]),
      );
      expect(screen.getByLabelText("Query editor")).toBeTruthy();
      expect(screen.getByTestId("monaco-language").textContent).toBe(
        "plaintext",
      );
      expect(screen.getByTestId("monaco-dialect").textContent).toBe("none");
    });

    clearPostedMessages();

    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-4",
    );

    await waitFor(() => {
      expect(getPostedMessages()).toEqual(
        expect.arrayContaining([
          {
            type: "activeConnectionChanged",
            payload: { connectionId: "conn-4" },
          },
          { type: "getSchema", payload: { connectionId: "conn-4" } },
        ]),
      );
      expect(screen.getByLabelText("Query editor")).toBeTruthy();
      expect(screen.getByTestId("monaco-language").textContent).toBe("json");
      expect(screen.getByTestId("monaco-dialect").textContent).toBe("none");
      expect(
        (screen.getByRole("button", { name: "Format" }) as HTMLButtonElement)
          .disabled,
      ).toBe(true);
    });
  });

  it("lets active connection presentation override the initial editor language", async () => {
    const user = userEvent.setup();

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText={"db.users.find({ active: true })"}
        editorLanguage="javascript"
        editorPresentation={{
          formatOnOpen: false,
          editorLanguage: "javascript",
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Mongo",
        type: "mongodb",
        editorPresentation: {
          formatOnOpen: false,
          editorLanguage: "javascript",
        },
      },
      {
        id: "conn-2",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          formatOnOpen: true,
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    await waitFor(() => {
      expect(screen.getByTestId("monaco-language").textContent).toBe(
        "javascript",
      );
    });

    await user.selectOptions(
      screen.getByRole("combobox", { name: "Active connection" }),
      "conn-2",
    );

    await waitFor(() => {
      expect(screen.getByLabelText("SQL editor")).toBeTruthy();
      expect(screen.getByTestId("monaco-language").textContent).toBe("sql");
      expect(screen.getByTestId("monaco-dialect").textContent).toBe(
        "postgresql",
      );
    });
  });

  it("replaces the active connection flattened schema array as shared-cache scopes expand", async () => {
    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select * from users"
        editorPresentation={{
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    dispatchIncomingMessage("schema", {
      connectionId: "conn-1",
      schema: [
        {
          database: "app_db",
          schema: "public",
          object: "users",
          columns: [{ name: "id", type: "int" }],
        },
      ],
    });

    await waitFor(() => {
      expect(screen.getByTestId("monaco-schema-count").textContent).toBe("1");
    });

    dispatchIncomingMessage("schema", {
      connectionId: "conn-1",
      schema: [
        {
          database: "app_db",
          schema: "public",
          object: "users",
          columns: [{ name: "id", type: "int" }],
        },
        {
          database: "app_db",
          schema: "audit",
          object: "sync_events",
          columns: [],
        },
      ],
    });

    await waitFor(() => {
      expect(screen.getByTestId("monaco-schema-count").textContent).toBe("2");
    });

    dispatchIncomingMessage("schema", {
      connectionId: "conn-1",
      schema: [
        {
          database: "app_db",
          schema: "public",
          object: "users",
          columns: [{ name: "id", type: "int" }],
        },
      ],
    });

    await waitFor(() => {
      expect(screen.getByTestId("monaco-schema-count").textContent).toBe("1");
    });
  });

  it("shows schema load failures and requests the schema again instead of treating it as loaded", async () => {
    const user = userEvent.setup();
    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select * from users"
        editorPresentation={{
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      { id: "conn-1", name: "Primary", type: "pg" },
      { id: "conn-2", name: "Secondary", type: "pg" },
    ]);
    act(() =>
      dispatchIncomingMessage("schema", {
        connectionId: "conn-1",
        schema: [],
        error: "Not connected.",
      }),
    );

    const notice = await screen.findByText("Schema unavailable");
    expect(notice.closest("[title]")?.getAttribute("title")).toBe(
      "Schema autocomplete unavailable: Not connected.",
    );
    expect(screen.queryByText("Indexing schema…")).toBeNull();

    const combobox = screen.getByRole("combobox", {
      name: "Active connection",
    });
    await user.selectOptions(combobox, "conn-2");
    clearPostedMessages();
    await user.selectOptions(combobox, "conn-1");

    await waitFor(() => {
      expect(getPostedMessages()).toEqual(
        expect.arrayContaining([
          { type: "getSchema", payload: { connectionId: "conn-1" } },
        ]),
      );
    });

    act(() =>
      dispatchIncomingMessage("schema", {
        connectionId: "conn-1",
        schema: [
          {
            database: "app_db",
            schema: "public",
            object: "users",
            columns: [],
          },
        ],
      }),
    );

    await waitFor(() => {
      expect(screen.getByTestId("monaco-schema-count").textContent).toBe("1");
      expect(screen.queryByText("Schema unavailable")).toBeNull();
    });
  });

  it("executes queries, shows result errors, and resets bookmark state after edits", async () => {
    const user = userEvent.setup();

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select 1"
        editorPresentation={{
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    const editor = screen.getByLabelText("SQL editor");
    await user.clear(editor);
    await user.type(editor, "select 42");

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Run" }));
    const request = getLastPostedMessage();

    expect(request).toEqual({
      type: "executeQuery",
      payload: {
        queryText: "select 42",
        connectionId: "conn-1",
        operationId: expect.any(String),
      },
    });

    dispatchIncomingMessage("queryResult", {
      columns: [],
      columnMeta: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 1,
      error: "Stale error",
      operationId: "other-panel:1",
      connectionId: "conn-1",
    });
    expect(screen.getByTestId("results-panel").textContent).toBe(
      "query:running:none",
    );

    dispatchIncomingMessage("queryResult", {
      columns: [],
      columnMeta: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 3,
      error: "Bad SQL",
      ...(request?.payload as object),
    });

    await waitFor(() => {
      expect(screen.getByTestId("results-panel").textContent).toBe(
        "query:error:Bad SQL",
      );
    });

    clearPostedMessages();

    const bookmarkButton = screen.getByRole("button", { name: "Bookmark" });
    await user.click(bookmarkButton);

    expect(getLastPostedMessage()).toEqual({
      type: "addBookmark",
      payload: {
        queryText: "select 42",
        connectionId: "conn-1",
        requestId: "query:bookmark:1",
      },
    });

    dispatchIncomingMessage("bookmarkSaved", {
      ok: true,
      requestId: "query:bookmark:1",
    });

    await waitFor(() => {
      expect((bookmarkButton as HTMLButtonElement).disabled).toBe(true);
    });

    await user.type(editor, ";");

    await waitFor(() => {
      expect((bookmarkButton as HTMLButtonElement).disabled).toBe(false);
    });
    expect(screen.getByTestId("results-panel").textContent).toBe(
      "query:error:Bad SQL",
    );
  });

  it.each([
    { queryText: "", trigger: "button" },
    { queryText: " \t\n", trigger: "keyboard" },
  ])("shows validation feedback for a blank query submitted by $trigger", async ({
    queryText,
    trigger,
  }) => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText={queryText} />);

    if (trigger === "button") {
      await user.click(screen.getByRole("button", { name: "Run" }));
    } else {
      fireEvent.keyDown(screen.getByLabelText("SQL editor"), {
        key: "Enter",
        ctrlKey: true,
      });
    }

    expect(
      getPostedMessages().filter((message) => message.type === "executeQuery"),
    ).toHaveLength(0);
    expect(useQueryStore.getState().status).toBe("error");
    expect(screen.getByTestId("results-panel").textContent).toContain(
      "Select or enter a query before running.",
    );
    expect(
      (screen.getByRole("button", { name: "Run" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false);
  });

  it.each([
    { key: "Enter", blank: "editor" },
    { key: "F5", blank: "editor" },
    { key: "Enter", blank: "selection" },
    { key: "F5", blank: "selection" },
  ])("keeps the pending operation running after blank $blank submission by $key", async ({
    key,
    blank,
  }) => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="  select 1  " />);
    await user.click(screen.getByRole("button", { name: "Run" }));
    const operation = getLastPostedMessage()?.payload as {
      operationId: string;
      connectionId: string;
    };
    const editor = screen.getByLabelText("SQL editor") as HTMLTextAreaElement;
    if (blank === "editor") {
      fireEvent.change(editor, { target: { value: " \t\n" } });
    } else {
      editor.setSelectionRange(0, 2);
      fireEvent.select(editor);
    }
    fireEvent.keyDown(editor, { key, ctrlKey: key === "Enter" });
    expect(useQueryStore.getState().status).toBe("running");
    expect(screen.getByTestId("results-panel").textContent).toBe(
      "query:running:none",
    );
    expect(
      (screen.getByRole("button", { name: "Run" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      getPostedMessages().filter((message) => message.type === "executeQuery"),
    ).toHaveLength(1);
    act(() =>
      dispatchIncomingMessage("queryResult", {
        ...operation,
        columns: [],
        rows: [],
        rowCount: 1,
        executionTimeMs: 1,
      }),
    );
    expect(useQueryStore.getState().status).toBe("success");
    expect(screen.getByTestId("results-panel").textContent).toBe(
      "query:success:1",
    );
  });

  it("clears blank-query validation as soon as a nonblank query is typed", async () => {
    const user = userEvent.setup();
    render(<QueryView connectionId="conn-1" initialQueryText="" />);

    await user.click(screen.getByRole("button", { name: "Run" }));
    expect(screen.getByTestId("results-panel").textContent).toContain(
      "Select or enter a query before running.",
    );

    await user.type(screen.getByLabelText("SQL editor"), "select 1");

    expect(useQueryStore.getState().status).toBe("idle");
    expect(screen.getByTestId("results-panel").textContent).toBe(
      "query:idle:none",
    );
    expect(
      getPostedMessages().filter((message) => message.type === "executeQuery"),
    ).toHaveLength(0);
  });

  it("clears blank-query validation when a nonblank selection becomes effective", () => {
    render(<QueryView connectionId="conn-1" initialQueryText="  select 1  " />);
    const editor = screen.getByLabelText("SQL editor") as HTMLTextAreaElement;
    editor.setSelectionRange(0, 2);
    fireEvent.select(editor);
    fireEvent.keyDown(editor, { key: "Enter", ctrlKey: true });

    expect(screen.getByTestId("results-panel").textContent).toContain(
      "Select or enter a query before running.",
    );

    editor.setSelectionRange(2, 10);
    fireEvent.select(editor);

    expect(useQueryStore.getState().status).toBe("idle");
    expect(screen.getByTestId("results-panel").textContent).toBe(
      "query:idle:none",
    );
  });

  it("caps oversized query results in webview state as a defensive fallback", async () => {
    const user = userEvent.setup();
    const hardCap = QUERY_LIMIT_POLICY.hardCap;

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="select 1"
        editorPresentation={{
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    const oversizedRows = Array.from({ length: hardCap + 2 }, (_, index) => ({
      __col_0: index,
    }));

    await user.click(screen.getByRole("button", { name: "Run" }));

    dispatchIncomingMessage("queryResult", {
      columns: ["n"],
      columnMeta: [],
      rows: oversizedRows,
      rowCount: oversizedRows.length,
      executionTimeMs: 1,
      ...(getLastPostedMessage()?.payload as object),
    });

    await waitFor(() => {
      const result = useQueryStore.getState().result;
      expect(result?.rows.length).toBe(hardCap);
      expect(result?.truncated).toBe(true);
      expect(result?.truncatedAt).toBe(hardCap);
    });
  });

  it("disables SQL formatting affordances for non-SQL connections", async () => {
    const user = userEvent.setup();

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="db.users.find({})"
        editorPresentation={{
          editorLanguage: "javascript",
          formatOnOpen: false,
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Mongo",
        type: "mongodb",
        editorPresentation: {
          editorLanguage: "javascript",
          formatOnOpen: false,
        },
      },
    ]);

    expect(screen.getByLabelText("Query editor")).toBeTruthy();

    const formatButton = screen.getByRole("button", { name: "Format" });
    expect((formatButton as HTMLButtonElement).disabled).toBe(true);

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Run" }));

    expect(getLastPostedMessage()).toEqual({
      type: "executeQuery",
      payload: {
        queryText: "db.users.find({})",
        connectionId: "conn-1",
        operationId: expect.any(String),
      },
    });
  });

  it("defaults Redis queries to plaintext and disables formatting", async () => {
    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="GET app:key"
        formatOnOpen
        editorPresentation={{
          editorLanguage: "plaintext",
          formatOnOpen: false,
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Redis",
        type: "redis",
        editorPresentation: {
          editorLanguage: "plaintext",
          formatOnOpen: false,
        },
      },
    ]);

    expect(screen.getByLabelText("Query editor")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("plaintext");
    expect(screen.getByTestId("monaco-dialect").textContent).toBe("none");

    const formatButton = screen.getByRole("button", { name: "Format" });
    expect((formatButton as HTMLButtonElement).disabled).toBe(true);
    expect(formatMock).not.toHaveBeenCalled();
  });

  it("uses DynamoDB native mode in JSON editor language and honours allowFormatting false", async () => {
    const user = userEvent.setup();
    const initialValue = '{"TableName":"Users"}';

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText={initialValue}
        formatOnOpen
        editorPresentation={{
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
          allowFormatting: false,
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Dynamo",
        type: "dynamodb",
        editorPresentation: {
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
          allowFormatting: false,
        },
      },
    ]);

    expect(screen.getByLabelText("Query editor")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("json");
    expect(screen.getByTestId("monaco-allow-formatting").textContent).toBe(
      "false",
    );

    const formatButton = screen.getByRole("button", { name: "Format" });
    expect((formatButton as HTMLButtonElement).disabled).toBe(true);
    expect(formatMock).not.toHaveBeenCalled();

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Run" }));

    expect(getLastPostedMessage()).toEqual({
      type: "executeQuery",
      payload: {
        queryText: initialValue,
        connectionId: "conn-1",
        operationId: expect.any(String),
      },
    });
  });

  it("formats JSON editors when the presentation does not disable formatting", async () => {
    const user = userEvent.setup();
    const initialValue = '{"TableName":"Users"}';
    const formattedValue = JSON.stringify({ TableName: "Users" }, null, 2);

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText={initialValue}
        editorPresentation={{
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Json",
        type: "dynamodb",
        editorPresentation: {
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
        },
      },
    ]);

    expect(screen.getByTestId("monaco-allow-formatting").textContent).toBe(
      "true",
    );
    await user.click(screen.getByRole("button", { name: "Format" }));

    expect(formatMock).toHaveBeenCalledWith(undefined);
    expect(
      (screen.getByLabelText("Query editor") as HTMLTextAreaElement).value,
    ).toBe(formattedValue);
  });

  it("shows JSON parse failures when formatting invalid JSON queries", async () => {
    const user = userEvent.setup();

    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText='{"TableName":'
        editorPresentation={{
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
        }}
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Json",
        type: "dynamodb",
        editorPresentation: {
          queryMode: "text",
          editorLanguage: "json",
          formatOnOpen: false,
        },
      },
    ]);

    await user.click(screen.getByRole("button", { name: "Format" }));

    await waitFor(() => {
      expect(screen.getByTestId("results-panel").textContent).toContain(
        "error:JSON parse error:",
      );
    });
  });

  it("prefers explicit editorLanguage over connection-derived SQL mode", async () => {
    render(
      <QueryView
        connectionId="conn-1"
        initialQueryText="db.users.find({})"
        connectionType="pg"
        editorLanguage="plaintext"
        formatOnOpen
      />,
    );

    dispatchIncomingMessage("connections", [
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        editorPresentation: {
          editorLanguage: "sql",
          sqlDialect: "postgresql",
        },
      },
    ]);

    expect(screen.getByLabelText("Query editor")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("plaintext");
    expect(screen.getByTestId("monaco-dialect").textContent).toBe("none");

    const formatButton = screen.getByRole("button", { name: "Format" });
    expect((formatButton as HTMLButtonElement).disabled).toBe(true);
    expect(formatMock).not.toHaveBeenCalled();
  });
});
