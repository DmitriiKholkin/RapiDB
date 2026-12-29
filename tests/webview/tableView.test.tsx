import {
  act,
  fireEvent,
  render,
  renderHook,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  type ColumnTypeMeta,
  NULL_SENTINEL,
} from "../../src/shared/tableTypes";
import { ColumnFilterControl } from "../../src/webview/components/table/ColumnFilterControl";
import {
  INSERT_DEFAULT_SENTINEL,
  parsePersistedTableDraft,
  parsePersistedTableViewState,
  serializeTableDraft,
} from "../../src/webview/components/table/tableViewHelpers";
import { useTableMutationController } from "../../src/webview/components/table/useTableMutationController";
import {
  clearPostedMessages,
  columns,
  compositeKeyColumns,
  dispatchIncomingMessage,
  getBodyCell,
  getHeaderCell,
  getLastPostedMessage,
  initializeCommittedTableData,
  lastFetchPayload,
  postedMessagesOfType,
  renderTableView,
  rows,
} from "./tableViewTestKit";
import {
  dispatchIncomingMessage as dispatchRawIncomingMessage,
  getPostedMessages,
} from "./testUtils";

vi.mock("@tanstack/react-virtual", () => ({
  useVirtualizer: ({ count }: { count: number }) => ({
    getVirtualItems: () =>
      Array.from({ length: count }, (_, index) => ({
        index,
        key: index,
        start: index * 26,
        end: (index + 1) * 26,
      })),
    getTotalSize: () => count * 26,
  }),
}));

vi.mock("../../src/webview/components/MonacoEditor", async () => {
  const React = await import("react");

  interface MockMonacoEditorProps {
    initialValue?: string;
    ariaLabel?: string;
    readOnly?: boolean;
    language?: string;
    onChange?: (value: string) => void;
  }

  const MonacoEditor = React.forwardRef(function MonacoEditor(
    props: MockMonacoEditorProps,
    ref: React.ForwardedRef<{
      finishClipboard: () => undefined;
      placeCursor: (options?: {
        reveal?: boolean;
        preserveViewport?: boolean;
      }) => void;
      selectAllKeepCursorEndScrollTop: () => void;
    }>,
  ) {
    const [value, setValue] = React.useState(props.initialValue ?? "");
    const textAreaRef = React.useRef<HTMLTextAreaElement>(null);

    React.useEffect(() => {
      setValue(props.initialValue ?? "");
    }, [props.initialValue]);

    React.useImperativeHandle(ref, () => ({
      finishClipboard: () => undefined,
      placeCursor: () => {
        const textArea = textAreaRef.current;
        if (!textArea) {
          return;
        }

        const end = textArea.value.length;
        textArea.focus();
        textArea.setSelectionRange(end, end);
        textArea.scrollTop = 0;
        textArea.scrollLeft = 0;
      },
      selectAllKeepCursorEndScrollTop: () => {
        const textArea = textAreaRef.current;
        if (!textArea) {
          return;
        }

        textArea.focus();
        const end = textArea.value.length;
        textArea.setSelectionRange(end, end);
        textArea.scrollTop = 0;
        textArea.scrollLeft = 0;
      },
    }));

    return (
      <div>
        <div data-testid="monaco-language">{props.language ?? "sql"}</div>
        <textarea
          ref={textAreaRef}
          aria-label={props.ariaLabel ?? "SQL editor"}
          readOnly={props.readOnly}
          value={value}
          onChange={(event) => {
            setValue(event.target.value);
            props.onChange?.(event.target.value);
          }}
        />
      </div>
    );
  });

  return { MonacoEditor };
});

it.each([
  "text",
] as const)("emits multiline %s equality values unchanged", (category) => {
  const onChange = vi.fn();
  const value = " a\nb ";
  const column: ColumnTypeMeta = {
    name: "label",
    type: category,
    nativeType: category,
    category,
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    valueSemantics: "plain",
    filterOperators: ["eq", "neq"],
  };
  const { rerender } = render(
    <ColumnFilterControl
      column={column}
      draft={{ operator: "eq", value: "" }}
      onChange={onChange}
    />,
  );
  const input = screen.getByRole("textbox", { name: "label filter value" });
  fireEvent.change(input, { target: { value } });
  expect(onChange).toHaveBeenLastCalledWith({ operator: "eq", value });
  rerender(
    <ColumnFilterControl
      column={column}
      draft={{ operator: "eq", value }}
      onChange={onChange}
    />,
  );
  fireEvent.keyDown(input, { key: "Enter", shiftKey: true });
  expect(onChange).toHaveBeenCalledTimes(1);
  expect(input.getAttribute("wrap")).toBe("off");
  fireEvent.keyDown(input, { key: "Enter" });
  expect(onChange).toHaveBeenLastCalledWith(
    { operator: "eq", value },
    { applyImmediately: true },
  );
});
describe("table draft persistence", () => {
  const tableKey = JSON.stringify(["conn", "db", "schema", "items"]);

  it("round-trips pending edits and inserted rows as serializable state", () => {
    const source = {
      entries: [
        {
          originalSignature: JSON.stringify([["id", 7]]),
          changes: new Map<string, unknown>([["name", "updated"]]),
        },
      ],
    };
    const serialized = serializeTableDraft(tableKey, source, [
      {
        name: { value: "new item" },
        id: { value: INSERT_DEFAULT_SENTINEL },
      },
    ]);
    const jsonSafe = JSON.parse(JSON.stringify(serialized)) as unknown;
    const restored = parsePersistedTableDraft(jsonSafe, tableKey);

    expect(restored?.restoreState.entries[0]?.changes).toEqual(
      new Map([["name", "updated"]]),
    );
    expect(restored?.newRows).toEqual([
      {
        name: { value: "new item" },
        id: { value: INSERT_DEFAULT_SENTINEL },
      },
    ]);
    expect(parsePersistedTableDraft(jsonSafe, "another-table")).toBeNull();
  });

  it("restores bounded page, sorting, and valid filter state", () => {
    expect(
      parsePersistedTableViewState(
        {
          tableKey,
          page: 3,
          pageSize: 100,
          sort: { column: "id", direction: "desc" },
          filters: { name: { operator: "like", value: "%literal%" } },
        },
        tableKey,
      ),
    ).toEqual({
      tableKey,
      page: 3,
      pageSize: 100,
      sort: { column: "id", direction: "desc" },
      filters: { name: { operator: "like", value: "%literal%" } },
    });
    expect(
      parsePersistedTableViewState(
        {
          tableKey,
          page: 0,
          pageSize: 10_000,
          sort: null,
          filters: {},
        },
        tableKey,
      ),
    ).toBeNull();
  });
});
it.each([
  [
    "map",
    "json",
    'DynamoDB native value (nested sets/binary): {"M":{"bytes":{"B":"AQ=="}}}',
    'DynamoDB native value (nested sets/binary): {"M":{"bytes":{"B":"Ag=="}}}',
  ],
] as const)("stages supported native DynamoDB %s through the structured dialog", async (nativeType, category, display, edited) => {
  const user = userEvent.setup({ delay: null });
  await initializeCommittedTableData({
    columnDefs: [
      columns[0],
      { ...columns[1], name: "value", type: nativeType, nativeType, category },
    ],
    dataRows: [{ id: 1, value: display }],
  });
  await user.dblClick(getBodyCell("value"));
  const dialog = screen.getByRole("dialog");
  fireEvent.change(screen.getByLabelText("Cell data"), {
    target: { value: edited },
  });
  const apply = within(dialog).getByRole("button", {
    name: "Apply",
  }) as HTMLButtonElement;
  expect(apply.disabled).toBe(false);
  await user.click(apply);
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
  expect(getBodyCell("value").textContent).toContain(edited);
});
it.each([
  "number set",
] as const)("names the 38-digit limit before staging an invalid DynamoDB %s", async (nativeType) => {
  const user = userEvent.setup({ delay: null });
  const isSet = nativeType === "number set";
  const invalid = "123456789012345678901234567890123456789";
  await initializeCommittedTableData({
    columnDefs: [
      columns[0],
      {
        ...columns[1],
        name: "value",
        type: nativeType,
        nativeType,
        category: isSet ? "array" : "decimal",
      },
    ],
    noSqlDeleteBackend: "dynamodb",
    dataRows: [{ id: 1, value: isSet ? "<<1, 2>>" : "2" }],
  });
  await user.dblClick(getBodyCell("value"));
  const editor = screen.getByLabelText(isSet ? "Cell data" : "Cell value");
  fireEvent.change(editor, {
    target: { value: isSet ? `<<${invalid}, 2>>` : invalid },
  });
  if (isSet) {
    expect(
      within(screen.getByRole("dialog")).getByRole<HTMLButtonElement>(
        "button",
        { name: "Apply" },
      ).disabled,
    ).toBe(true);
  } else {
    fireEvent.keyDown(editor, { key: "Enter" });
  }
  expect(screen.getByText(/38 significant digits/)).toBeTruthy();
  expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
});
it("uses actual row list to map metadata for structured cell edits", async () => {
  const user = userEvent.setup({ delay: null });
  const display =
    'DynamoDB native value (nested sets/binary): {"M":{"bytes":{"B":"AQ=="}}}';
  const edited =
    'DynamoDB native value (nested sets/binary): {"M":{"bytes":{"B":"Ag=="}}}';
  const sample =
    'DynamoDB native value (nested sets/binary): {"L":[{"S":"one"}]}';
  await initializeCommittedTableData({
    columnDefs: [
      columns[0],
      {
        ...columns[1],
        name: "value",
        type: "list",
        nativeType: "list",
        category: "array",
      },
    ],
    dataRows: [
      { id: 1, value: sample },
      { id: 2, value: display },
    ],
    rowValueTypes: [
      { value: { nativeType: "list", category: "array" } },
      { value: { nativeType: "map", category: "json" } },
    ],
  });
  await user.dblClick(getBodyCell("value", 1));
  const editor = screen.getByLabelText("Cell data") as HTMLTextAreaElement;
  expect(editor.value).toBe(display);
  const apply = within(screen.getByRole("dialog")).getByRole("button", {
    name: "Apply",
  }) as HTMLButtonElement;
  fireEvent.change(editor, { target: { value: edited } });
  expect(apply.disabled).toBe(false);
  await user.click(apply);
  await user.click(screen.getByRole("button", { name: "Apply Changes" }));
  expect(getLastPostedMessage()).toMatchObject({
    type: "applyChanges",
    payload: {
      updates: [
        {
          primaryKeys: { id: 2 },
          changes: { value: edited },
          originalValues: { value: display },
          originalTypes: { value: { nativeType: "map", category: "json" } },
        },
      ],
    },
  });
});
it.each([
  "Enter",
])("keeps an untouched MISSING field absent on %s, while explicit NULL remains editable", async (action) => {
  const user = userEvent.setup({ delay: null });
  await initializeCommittedTableData({
    columnDefs: [
      columns[0],
      {
        ...columns[1],
        name: "optional",
        ...(action === "Enter" ? { category: "decimal" } : {}),
      },
    ],
    dataRows: [{ id: 1 }],
  });
  await user.dblClick(getBodyCell("optional"));
  if (action === "blur") await user.click(getBodyCell("id"));
  else await user.keyboard("{Enter}");
  expect(getBodyCell("optional").textContent).toContain("MISSING");
  expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
  await user.dblClick(getBodyCell("optional"));
  await user.click(screen.getByRole("button", { name: /^NULL$/ }));
  expect(getBodyCell("optional").textContent).toContain("NULL");
  await user.click(screen.getByRole("button", { name: "Apply Changes" }));
  expect(getLastPostedMessage()).toMatchObject({
    type: "applyChanges",
    payload: { updates: [{ changes: { optional: null } }] },
  });
});

describe("TableView", () => {
  async function stageMetadataWork() {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Edited Alice" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    fireEvent.doubleClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "Draft name" },
    });
    fireEvent.blur(screen.getByLabelText("Cell value"));
    clearPostedMessages();
    return user;
  }
  it("requests a new initialization when Refresh follows connection invalidation", async () => {
    await initializeCommittedTableData();
    await act(async () =>
      dispatchIncomingMessage("tableConnectionInvalidated", {}),
    );
    clearPostedMessages();
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    expect(postedMessagesOfType("ready")).toHaveLength(1);
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        columns,
        primaryKeyColumns: ["id"],
        intent: "initialize",
      }),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: rows.length,
      }),
    );
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Add Row" })
        .disabled,
    ).toBe(false);
    expect(screen.queryByText(/Waiting for metadata/)).toBeNull();
  });
  it("explains a lost connection instead of waiting for a new session", async () => {
    await initializeCommittedTableData();
    const message =
      "The database server is unreachable: the network path to it is unavailable. Press Refresh to reconnect.";

    await act(async () =>
      dispatchIncomingMessage("tableConnectionInvalidated", { message }),
    );

    expect(screen.getByText(message)).toBeTruthy();
    expect(screen.queryByText(/Waiting for metadata/)).toBeNull();
  });
  it.each([
    ["refresh", "Refresh"],
  ] as const)("re-reads with unsaved edits kept when the connection banner offers %s", async (action, label) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Changed" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    await act(async () =>
      dispatchIncomingMessage("tableConnectionInvalidated", {
        message: 'Connection "PG" is disconnected.',
        action,
      }),
    );
    const banner = screen.getByText('Connection "PG" is disconnected.');
    expect(banner).toBeTruthy();
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Apply Changes" })
        .disabled,
    ).toBe(true);
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Export CSV" })
        .disabled,
    ).toBe(true);
    clearPostedMessages();

    const bannerButtons = within(
      banner.closest('[role="alert"]') as HTMLElement,
    ).getAllByRole("button");
    expect(bannerButtons.map((button) => button.textContent)).toEqual([label]);
    fireEvent.click(bannerButtons[0]);

    expect(postedMessagesOfType("ready")).toHaveLength(1);
    expect(screen.queryByText(/unsaved changes.*(Apply|Revert)/i)).toBeNull();
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        columns,
        primaryKeyColumns: ["id"],
        intent: "connectionRefresh",
      }),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: rows.length,
      }),
    );
    expect(screen.queryByText('Connection "PG" is disconnected.')).toBeNull();
    expect(getBodyCell("name").textContent).toContain("Changed");
    expect(
      screen.getByRole<HTMLButtonElement>("button", { name: "Export CSV" })
        .disabled,
    ).toBe(false);
  });
  it("lets toolbar Refresh reconnect a disconnected tab that has unsaved edits", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Changed" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await act(async () =>
      dispatchIncomingMessage("tableConnectionInvalidated", {
        message: 'Connection "PG" is disconnected.',
        action: "reconnect",
      }),
    );
    clearPostedMessages();
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    expect(getPostedMessages()).toEqual([
      { type: "ready", payload: { reconnect: true } },
    ]);
  });
  it("shows the connection banner instead of endless loading when the first page never arrived", async () => {
    renderTableView();
    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableConnectionInvalidated", {
        message: 'Connection "PG" is disconnected.',
        action: "reconnect",
      }),
    );
    expect(screen.getByText('Connection "PG" is disconnected.')).toBeTruthy();
    expect(screen.queryByText("Loading data...")).toBeNull();
    clearPostedMessages();

    fireEvent.click(screen.getByRole("button", { name: "Reconnect" }));
    expect(postedMessagesOfType("ready")).toHaveLength(1);
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        columns,
        primaryKeyColumns: ["id"],
        intent: "connectionRefresh",
      }),
    );
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: rows.length,
      }),
    );
    await waitFor(() => expect(screen.getByRole("table")).toBeTruthy());
    expect(screen.queryByText('Connection "PG" is disconnected.')).toBeNull();
  });
  it("offers Retry when the table could not be opened", async () => {
    renderTableView();
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        error: 'Connection "PG" is disconnected.',
      }),
    );
    expect(screen.getByText('Connection "PG" is disconnected.')).toBeTruthy();
    clearPostedMessages();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(getPostedMessages()).toEqual([{ type: "ready" }]);
    expect(screen.queryByText('Connection "PG" is disconnected.')).toBeNull();
  });
  it("reads the columns again when Retry follows a table without columns", async () => {
    renderTableView();
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        columns: [],
        primaryKeyColumns: [],
      }),
    );
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "ORA-00942: table or view does not exist",
      }),
    );
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(lastFetchPayload()).toMatchObject({ refreshMetadata: true });
  });
  it.each([
    "first",
    "next",
  ])("lets the user choose fewer rows when the %s page is too large to show", async (read) => {
    const user = userEvent.setup({ delay: null });
    const tooLarge = () =>
      act(async () =>
        dispatchIncomingMessage("tableError", {
          fetchId: lastFetchPayload().fetchId,
          error: "This page of 500 rows is too large to show.",
          refused: true,
          pageTooLarge: true,
        }),
      );
    if (read === "first") {
      const sort = { column: "id", direction: "asc" };
      vi.mocked(window.__vscode?.getState)?.mockReturnValue({
        tableView: {
          tableKey: JSON.stringify(["conn-1", "main", "public", "users"]),
          page: 1,
          pageSize: 500,
          sort,
          filters: {},
        },
      });
      renderTableView();
      await act(async () =>
        dispatchIncomingMessage("tableInit", {
          columns,
          primaryKeyColumns: ["id"],
        }),
      );
      await waitFor(() =>
        expect(lastFetchPayload()).toMatchObject({ pageSize: 500, sort }),
      );
    } else {
      await initializeCommittedTableData({ totalCount: 600 });
      await user.selectOptions(screen.getByLabelText("Rows per page"), "500");
    }
    await tooLarge();
    expect(screen.getByText(/too large to show/)).toBeTruthy();
    expect(screen.queryByText("Loading data...")).toBeNull();
    expect(screen.queryByText("Alice") !== null).toBe(read === "next");
    await user.selectOptions(screen.getByLabelText("Rows per page"), "100");
    expect(lastFetchPayload()).toMatchObject({ page: 1, pageSize: 100 });
  });
  it("drops a refused sort over loaded rows so Refresh rereads the shown view", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    clearPostedMessages();
    await user.click(getHeaderCell("id"));
    expect(lastFetchPayload().sort).toEqual({ column: "id", direction: "asc" });
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Sorting exceeded the 10000-row safety limit.",
        refused: true,
      }),
    );
    expect(screen.getByText(/10000-row safety limit/)).toBeTruthy();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);

    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(lastFetchPayload()).toEqual(
      expect.objectContaining({ page: 1, sort: null }),
    );
  });
  it("keeps the requested page after a read error that was not a refusal", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({ totalCount: 60 });
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Next →" }));
    expect(lastFetchPayload().page).toBe(2);
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Query timed out after 30000 ms.",
      }),
    );

    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(lastFetchPayload().page).toBe(2);
  });
  describe("after a failed page read", () => {
    async function answerRead(answer: "rows" | "error") {
      const { fetchId } = lastFetchPayload();
      await act(async () =>
        answer === "rows"
          ? dispatchIncomingMessage("tableData", {
              fetchId,
              rows,
              totalCount: 200,
            })
          : dispatchIncomingMessage("tableError", {
              fetchId,
              error: "connect ECONNREFUSED",
            }),
      );
      clearPostedMessages();
    }
    async function openPage3() {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData({ totalCount: 200 });
      for (let page = 2; page <= 3; page++) {
        await user.click(screen.getByRole("button", { name: "Next →" }));
        await answerRead("rows");
      }
      expect(screen.getByText("Page 3 of 8")).toBeTruthy();
      return user;
    }
    it.each([
      ["Next →", 4],
      ["← Prev", 2],
    ])("counts %s from the page on screen", async (name, page) => {
      const user = await openPage3();
      for (const answer of ["error", "error", "rows"] as const) {
        await user.click(screen.getByRole("button", { name }));
        expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
        expect(lastFetchPayload().page).toBe(page);
        await answerRead(answer);
      }
      expect(screen.getByText(`Page ${page} of 8`)).toBeTruthy();
    });
    it("asks again for a page whose reconnect failed", async () => {
      const user = await openPage3();
      const disconnect = () =>
        act(async () =>
          dispatchIncomingMessage("tableConnectionInvalidated", {
            message: "Disconnected.",
            action: "reconnect",
          }),
        );
      await disconnect();
      for (let attempt = 0; attempt < 2; attempt++) {
        clearPostedMessages();
        await user.click(screen.getByRole("button", { name: "Next →" }));
        expect(postedMessagesOfType("ready")).toEqual([{ type: "ready" }]);
        await disconnect();
      }
      clearPostedMessages();
      await user.click(screen.getByRole("button", { name: "Reconnect" }));
      expect(postedMessagesOfType("ready")).toEqual([
        { type: "ready", payload: { reconnect: true } },
      ]);
      await act(async () =>
        dispatchIncomingMessage("tableInit", {
          columns,
          primaryKeyColumns: ["id"],
          intent: "connectionRefresh",
        }),
      );
      expect(lastFetchPayload().page).toBe(4);
    });
    it("repeats a failed page size or sort, and pages on in the view on screen", async () => {
      const user = await openPage3();
      const size = screen.getByRole("combobox", { name: "Rows per page" });
      for (let attempt = 0; attempt < 2; attempt++) {
        await user.selectOptions(size, "100");
        expect(lastFetchPayload()).toMatchObject({ page: 1, pageSize: 100 });
        await answerRead("error");
        await user.click(getHeaderCell("id"));
        expect(lastFetchPayload()).toMatchObject({
          page: 1,
          pageSize: 25,
          sort: { column: "id", direction: "asc" },
        });
        await answerRead("error");
      }
      await user.click(screen.getByRole("button", { name: "Next →" }));
      expect(lastFetchPayload()).toMatchObject({
        page: 4,
        pageSize: 25,
        sort: null,
      });
    });
    it("does not skip the first page of a filter that failed to load", async () => {
      const user = await openPage3();
      fireEvent.change(
        screen.getByRole("textbox", { name: "name filter value" }),
        { target: { value: "Al" } },
      );
      fireEvent.keyDown(
        screen.getByRole("textbox", { name: "name filter value" }),
        { key: "Enter" },
      );
      expect(lastFetchPayload().page).toBe(1);
      const { filters } = lastFetchPayload();
      expect(filters).toHaveLength(1);
      await answerRead("error");
      await user.click(screen.getByRole("button", { name: "Next →" }));
      expect(lastFetchPayload()).toMatchObject({ page: 1, filters });
    });
    it("reconnects to the page of the edits staged after the failure", async () => {
      const user = await openPage3();
      await user.click(screen.getByRole("button", { name: "Next →" }));
      await answerRead("error");
      await user.dblClick(getBodyCell("name"));
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value: "Changed" },
      });
      await user.click(screen.getByRole("button", { name: "Apply" }));
      await act(async () =>
        dispatchIncomingMessage("tableConnectionInvalidated", {
          message: "Disconnected.",
          action: "reconnect",
        }),
      );
      await user.click(screen.getByRole("button", { name: "Reconnect" }));
      await act(async () =>
        dispatchIncomingMessage("tableInit", {
          columns,
          primaryKeyColumns: ["id"],
          intent: "connectionRefresh",
        }),
      );
      expect(lastFetchPayload().page).toBe(3);
      await answerRead("rows");
      expect(getBodyCell("name").textContent).toContain("Changed");
      await user.click(screen.getByRole("button", { name: "Revert All" }));
      await user.click(screen.getByRole("button", { name: "Next →" }));
      expect(lastFetchPayload().page).toBe(4);
    });
  });
  describe("a write started after a failed page read", () => {
    const answer = (type: string, payload: Record<string, unknown> = {}) =>
      act(async () =>
        dispatchIncomingMessage(type, {
          fetchId: lastFetchPayload().fetchId,
          ...payload,
        }),
      );
    const answerRows = (totalCount = 200, dataRows: unknown[] = rows) =>
      answer("tableData", { rows: dataRows, totalCount });
    async function failNextFromPage3() {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData({ totalCount: 200 });
      for (let page = 2; page <= 3; page++) {
        await user.click(screen.getByRole("button", { name: "Next →" }));
        await answerRows();
      }
      await user.click(screen.getByRole("button", { name: "Next →" }));
      expect(lastFetchPayload().page).toBe(4);
      await answer("tableError", { error: "connect ECONNREFUSED" });
      return user;
    }
    async function applyEdit(user: ReturnType<typeof userEvent.setup>) {
      await user.dblClick(getBodyCell("name"));
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value: "Changed" },
      });
      await user.click(screen.getByRole("button", { name: "Apply" }));
      await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    }
    const applied = {
      success: true,
      rowOutcomes: [{ rowIndex: 0, success: true, status: "applied" }],
    };
    it("stays on the page of the applied row, then pages on from it", async () => {
      const user = await failNextFromPage3();
      clearPostedMessages();
      await applyEdit(user);
      expect(postedMessagesOfType("fetchPage")).toEqual([]);
      await answerApply(applied);
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
      expect(lastFetchPayload().page).toBe(3);
      await answerRows();
      await user.click(screen.getByRole("button", { name: "Refresh" }));
      expect(lastFetchPayload().page).toBe(3);
      await answerRows();
      await user.click(screen.getByRole("button", { name: "Next →" }));
      expect(lastFetchPayload().page).toBe(4);
    });
    it("verifies a delete of unknown outcome on the page of the row", async () => {
      const user = await failNextFromPage3();
      await user.click(screen.getByLabelText("Select row 1"));
      await user.click(screen.getByRole("button", { name: "Delete (1)" }));
      clearPostedMessages();
      await act(async () =>
        dispatchIncomingMessage("deleteResult", {
          success: false,
          affectedRows: 0,
          changesPossible: true,
          outcomeUnknown: true,
          rowOutcomes: [
            {
              rowIndex: 0,
              primaryKeys: { id: 1 },
              status: "unknown",
              success: false,
            },
          ],
        }),
      );
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
      expect(lastFetchPayload().page).toBe(3);
      await answerRows();
      await user.click(screen.getByRole("button", { name: "Refresh" }));
      expect(lastFetchPayload().page).toBe(3);
      // The page went away with its rows: go to the last one that exists.
      await answerRows(50, []);
      expect(lastFetchPayload().page).toBe(2);
    });
    it("undoes a filter that never loaded and says so", async () => {
      const user = await failNextFromPage3();
      const filter = () =>
        screen.getByRole<HTMLInputElement>("textbox", {
          name: "name filter value",
        });
      fireEvent.change(filter(), { target: { value: "Al" } });
      fireEvent.keyDown(filter(), { key: "Enter" });
      expect(lastFetchPayload().filters).toHaveLength(1);
      await answer("tableError", { error: "connect ECONNREFUSED" });
      clearPostedMessages();
      await applyEdit(user);
      expect(filter().value).toBe("");
      expect(
        screen.getByText(/filter change could not be loaded/),
      ).toBeTruthy();
      await answerApply(applied);
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
      expect(lastFetchPayload()).toMatchObject({ page: 3, filters: [] });
    });
    const savedNotice = () => screen.queryByText(/could not be reloaded/);
    it.each([
      [1, 0, "The changes to 1 row were saved"],
      [0, 1, "1 new row was saved"],
      [2, 2, "The changes to 2 rows and 2 new rows were saved"],
    ])("says that %i changed and %i new rows were saved when the reload fails", async (changed, added, text) => {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData();
      for (let index = 0; index < changed; index++) {
        await user.dblClick(getBodyCell("name", index));
        fireEvent.change(screen.getByLabelText("Cell data"), {
          target: { value: "Changed" },
        });
        await user.click(screen.getByRole("button", { name: "Apply" }));
      }
      for (let index = 0; index < added; index++)
        await user.click(screen.getByRole("button", { name: "Add Row" }));
      await user.click(screen.getByRole("button", { name: "Apply Changes" }));
      await answerApply({
        success: true,
        rowOutcomes: Array.from({ length: changed }, (_, rowIndex) => ({
          rowIndex,
          success: true,
          status: "applied",
        })),
      });
      expect(savedNotice()).toBeNull();
      await answer("tableError", { error: "connect ETIMEDOUT" });
      expect(savedNotice()?.textContent).toContain(`${text}, but the table`);
      expect(screen.getByText("connect ETIMEDOUT")).toBeTruthy();
      await user.click(screen.getByRole("button", { name: "Refresh" }));
      expect(savedNotice()).toBeTruthy();
      await answerRows();
      expect(savedNotice()).toBeNull();
    });
    it("says that rows were deleted when the reload fails", async () => {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData();
      await user.click(screen.getByLabelText("Select row 1"));
      await user.click(screen.getByRole("button", { name: "Delete (1)" }));
      await answer("deleteResult", {
        success: true,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: { id: 1 },
            status: "deleted",
            success: true,
          },
        ],
      });
      expect(savedNotice()).toBeNull();
      await answer("tableError", { error: "connect ETIMEDOUT" });
      expect(savedNotice()?.textContent).toContain(
        "1 row was deleted, but the table could not be reloaded, so it is still shown.",
      );
      await user.click(screen.getByRole("button", { name: "Refresh" }));
      await answerRows();
      expect(savedNotice()).toBeNull();
    });
    it("keeps the saved notice through a reconnect until a read succeeds", async () => {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData();
      await applyEdit(user);
      await answerApply(applied);
      await answer("tableConnectionInvalidated", { message: "Lost." });
      expect(savedNotice()).toBeTruthy();
      expect(screen.getByText("Lost.")).toBeTruthy();
      await answer("tableInit", {
        columns,
        primaryKeyColumns: ["id"],
        intent: "connectionRefresh",
      });
      await answer("tableError", { error: "connect ECONNREFUSED" });
      // No rows are left on screen now, only the error with Retry.
      expect(savedNotice()).toBeTruthy();
      await user.click(screen.getByRole("button", { name: "Retry" }));
      await answerRows();
      expect(savedNotice()).toBeNull();
    });
    it("does not count unchanged rows as saved, nor mention a reload that worked", async () => {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData();
      await applyEdit(user);
      await answerApply({
        success: true,
        rowOutcomes: [{ rowIndex: 0, success: true, status: "skipped" }],
      });
      await answer("tableError", { error: "connect ETIMEDOUT" });
      expect(savedNotice()).toBeNull();
      await user.click(screen.getByRole("button", { name: "Refresh" }));
      await answerRows();
      await applyEdit(user);
      await answerApply(applied);
      await answerRows();
      expect(savedNotice()).toBeNull();
    });
    function answerApply(payload: Record<string, unknown>) {
      return act(async () => dispatchIncomingMessage("applyResult", payload));
    }
  });
  it("offers no Retry when the host says retrying cannot help", async () => {
    renderTableView();
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        error: "The connection this table belongs to no longer exists.",
        retryable: false,
      }),
    );
    expect(
      screen.getByText(
        "The connection this table belongs to no longer exists.",
      ),
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });
  it("asks the host to reload a tab whose connection settings changed", async () => {
    await initializeCommittedTableData();
    await act(async () =>
      dispatchIncomingMessage("tableConnectionInvalidated", {
        message: "Settings changed.",
        action: "reload",
      }),
    );
    clearPostedMessages();
    fireEvent.click(screen.getByRole("button", { name: "Reload" }));
    expect(getPostedMessages()).toEqual([{ type: "reloadTable" }]);
  });
  it.each([
    null,
  ])("stages an empty text string with Enter on %s", async (name) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      dataRows: [name === undefined ? { id: 1 } : { id: 1, name }],
    });
    await user.dblClick(getBodyCell("name"));
    await user.keyboard("{Enter}");
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(getBodyCell("name").textContent).not.toMatch(/NULL|MISSING/);
  });
  it("stages explicit NULL for a missing persisted field through the cell editor", async () => {
    const user = userEvent.setup({ delay: null });
    const optionalColumn: ColumnTypeMeta = {
      ...columns[1],
      name: "optional",
    };
    await initializeCommittedTableData({
      columnDefs: [...columns, optionalColumn],
      dataRows: [{ id: 1, name: "Alice" }],
    });

    expect(getBodyCell("optional").textContent).toBe("MISSING");
    clearPostedMessages();
    await user.dblClick(getBodyCell("optional"));
    await user.click(screen.getByTitle("Set field to NULL"));

    expect(getBodyCell("optional").textContent).toBe("NULL");
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(postedMessagesOfType("applyChanges")).toEqual([]);

    const row = screen.getByRole<HTMLInputElement>("checkbox", {
      name: "Select row 1",
    });
    await user.click(row);
    expect(row.checked).toBe(true);
    await user.click(screen.getByRole("button", { name: "Revert All" }));
    expect(row.checked).toBe(false);
    expect(getBodyCell("optional").textContent).toBe("MISSING");
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
    expect(postedMessagesOfType("applyChanges")).toEqual([]);
  });
  it("stages NULL for a missing persisted field through mixed edits", () => {
    const optionalColumn: ColumnTypeMeta = {
      ...columns[1],
      name: "optional",
    };
    const { result } = renderHook(() =>
      useTableMutationController({
        canEditRows: true,
        loadingRef: { current: false },
        columnsRef: { current: [...columns, optionalColumn] },
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef: { current: [{ id: 1 }] },
        mongoIdTypesRef: { current: [] },
        rowValueTypesRef: { current: [] },
        selected: new Set<number>(),
      }),
    );
    const edit = {
      rowIdx: 0,
      column: optionalColumn,
      newVal: null,
      originalVal: undefined,
    };

    act(() => {
      result.current.commitMixedBatchEdits([], [edit]);
    });

    expect(result.current.pendingEdits).toEqual(
      new Map([[0, new Map([["optional", null]])]]),
    );
  });
  it("clears a persisted single edit when restored to its original NULL", () => {
    const optionalColumn: ColumnTypeMeta = {
      ...columns[1],
      name: "optional",
    };
    const { result } = renderHook(() =>
      useTableMutationController({
        canEditRows: true,
        loadingRef: { current: false },
        columnsRef: { current: [...columns, optionalColumn] },
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef: { current: [{ id: 1, optional: null }] },
        mongoIdTypesRef: { current: [] },
        rowValueTypesRef: { current: [] },
        selected: new Set<number>(),
      }),
    );
    const commit = (newVal: string | null) => {
      const edit = {
        rowIdx: 0,
        column: optionalColumn,
        newVal,
        originalVal: null,
      };
      result.current.commitCellEdit(
        edit.rowIdx,
        edit.column,
        edit.newVal,
        edit.originalVal,
      );
    };

    act(() => commit(NULL_SENTINEL));
    expect(result.current.pendingEdits.get(0)?.get("optional")).toBe(
      NULL_SENTINEL,
    );

    act(() => commit(null));
    expect(result.current.pendingEdits).toEqual(new Map());
  });
  it.each([
    ["short", ["string"]],
  ] as const)("fails closed on Mongo rows with %s ID hints", async (_label, hints) => {
    const user = userEvent.setup({ delay: null });
    const hex = "507f1f77bcf86cd799439011";
    await initializeCommittedTableData({
      renderOverrides: { mongoRowIdentity: true },
      columnDefs: [
        {
          ...columns[0],
          name: "_id",
          nativeType: "objectId",
          type: "objectId",
          category: "text",
        },
        columns[1],
      ],
      primaryKeyColumns: ["_id"],
      dataRows: [
        { _id: "safe", name: "Safe" },
        { _id: hex, name: "Ambiguous" },
      ],
      ...(hints === undefined
        ? {}
        : { mongoIdTypes: hints === null ? null : [...hints] }),
    });
    clearPostedMessages();
    const invalid = screen.getByRole("checkbox", {
      name: "Select row 2",
    }) as HTMLInputElement;
    expect(invalid.disabled).toBe(true);
    expect(invalid.title).toContain("MongoDB _id type");
    await user.click(invalid);
    await user.dblClick(getBodyCell("name", 1));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: "Close" }));
    const cell = getBodyCell("name", 1);
    fireEvent.mouseDown(cell, { button: 0 });
    fireEvent.mouseUp(cell);
    fireEvent.paste(window);
    const request = getLastPostedMessage();
    expect(request?.type).toBe("readClipboard");
    clearPostedMessages();
    await act(async () =>
      dispatchIncomingMessage("clipboardText", {
        ...(request?.payload as object),
        text: "Wrong document",
      }),
    );
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
    expect(getBodyCell("name", 1).textContent).toBe("Ambiguous");
    expect(getPostedMessages()).toEqual([]);
  });
  it("does not send a raw Mongo _id when missing hints are bypassed with an injected selection", () => {
    const { result } = renderHook(() =>
      useTableMutationController({
        mongoRowIdentity: true,
        canEditRows: true,
        loadingRef: { current: false },
        columnsRef: { current: columns },
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["_id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef: {
          current: [{ _id: "507f1f77bcf86cd799439011", name: "Ambiguous" }],
        },
        mongoIdTypesRef: { current: [] },
        rowValueTypesRef: { current: [] },
        selected: new Set([0]),
      }),
    );
    clearPostedMessages();
    act(() => {
      result.current.deleteSelected();
      result.current.commitCellEdit(0, columns[1], "Changed", "Ambiguous");
      result.current.applyChanges();
    });
    expect(result.current.pendingEdits.size).toBe(0);
    expect(result.current.mutErr).toContain("MongoDB _id type");
    expect(getPostedMessages()).toEqual([]);
  });
  it("disables Mongo edit and delete controls on a blocked page but leaves inserts available", async () => {
    const user = userEvent.setup({ delay: null });
    const reason =
      "MongoDB Table Viewer cannot edit or delete rows: no shard-key routing.";
    await initializeCommittedTableData({
      renderOverrides: { mongoRowIdentity: true },
      columnDefs: [
        {
          ...columns[0],
          name: "_id",
          type: "string",
          nativeType: "string",
          category: "text",
        },
        columns[1],
      ],
      primaryKeyColumns: ["_id"],
      dataRows: [{ _id: "one", name: "Visible" }],
      mongoIdTypes: ["string"],
      mongoRowMutationBlockReason: reason,
    });
    clearPostedMessages();
    expect(screen.getByRole("alert").textContent).toContain(reason);
    expect(screen.queryByLabelText("Select row 1")).toBeNull();
    expect(screen.queryByRole("button", { name: /Delete/ })).toBeNull();
    await user.dblClick(getBodyCell("name"));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: "Close" }));
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(postedMessagesOfType("deleteRows")).toHaveLength(0);
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
  });
  it("offers no writes for a temporary table and says why", async () => {
    await initializeCommittedTableData({
      columnDefs: columns.map((column) => ({
        ...column,
        sessionTemporaryTable: true as const,
      })),
      primaryKeyColumns: ["id"],
      dataRows: [],
    });
    expect(screen.getByRole("alert").textContent).toContain(
      "one script in the query editor",
    );
    expect(screen.queryByRole("button", { name: "Add Row" })).toBeNull();
    expect(screen.queryByRole("button", { name: /Delete/ })).toBeNull();
  });
  it("follows a table recreated as temporary and back", async () => {
    await initializeCommittedTableData();
    const banner = () => screen.queryByText(/one script in the query editor/);
    for (const temporary of [true, false]) {
      await act(async () =>
        dispatchIncomingMessage("tableInit", {
          intent: "metadataRefresh",
          columns: temporary
            ? columns.map((column) => ({
                ...column,
                sessionTemporaryTable: true as const,
              }))
            : columns,
          primaryKeyColumns: ["id"],
          isView: false,
          connectionReadOnly: false,
        }),
      );
      await act(async () =>
        dispatchIncomingMessage("tableData", {
          fetchId: lastFetchPayload().fetchId,
          rows,
          totalCount: rows.length,
        }),
      );
      expect(banner() !== null).toBe(temporary);
      expect(screen.queryByRole("button", { name: "Add Row" }) === null).toBe(
        temporary,
      );
    }
  });
  it("opens an insert-only Mongo _id read-only on existing rows but not in Add Row", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      renderOverrides: { mongoRowIdentity: true },
      columnDefs: [
        {
          ...columns[0],
          name: "_id",
          type: "string",
          nativeType: "string",
          category: "text",
          insertOnly: true,
        },
        columns[1],
      ],
      primaryKeyColumns: ["_id"],
      dataRows: [{ _id: "one", name: "Visible" }],
      mongoIdTypes: ["string"],
    });
    clearPostedMessages();
    await user.dblClick(getBodyCell("_id"));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: "Close" }));
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    await user.dblClick(getBodyCell("_id"));
    expect(
      (screen.getByLabelText(/^Cell (data|value)$/) as HTMLInputElement)
        .readOnly,
    ).toBe(false);
  });
  it("opens unverified Elasticsearch source read-only without blocking full rows or deletion", async () => {
    const user = userEvent.setup({ delay: null });
    const reason = "Elasticsearch updates require a complete stored _source.";
    await initializeCommittedTableData({
      columnDefs: [
        {
          ...columns[0],
          name: "_id",
          nativeType: "text",
          type: "text",
          category: "text",
        },
        {
          ...columns[0],
          name: "_identity",
          nativeType: "text",
          type: "text",
          category: "text",
          isReadOnly: true,
        },
        {
          ...columns[1],
          name: "_source",
          nativeType: "json",
          type: "json",
          category: "json",
        },
      ],
      primaryKeyColumns: ["_id", "_identity"],
      dataRows: [
        { _id: "first", _identity: "first-key", _source: '{"visible":1}' },
        { _id: "second", _identity: "second-key", _source: '{"full":2}' },
      ],
      rowUpdateBlockReasons: [reason, null],
    });
    clearPostedMessages();
    await user.dblClick(getBodyCell("_source", 0));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    expect(screen.getByText(/complete stored _source/)).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Close" }));
    expect(getPostedMessages()).toEqual([]);
    await user.dblClick(getBodyCell("_source", 1));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(false);
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    await user.click(screen.getByRole("checkbox", { name: "Select row 1" }));
    await user.click(screen.getByRole("button", { name: /Delete/ }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "deleteRows",
      payload: { primaryKeysList: [{ _id: "first", _identity: "first-key" }] },
    });
  });
  it.each([
    ["stream", false],
    ["hash", true],
  ] as const)("refuses a Redis %s delete without an observation (refresh hint=%s)", async (type, refreshHint) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      columnDefs: [
        { ...columns[0], name: "key", type: "text", category: "text" },
        { ...columns[1], name: "type" },
      ],
      primaryKeyColumns: ["key"],
      noSqlDeleteBackend: "redis",
      dataRows: [{ key: "qa_fix:k", type }],
    });
    clearPostedMessages();
    await user.click(screen.getByRole("checkbox", { name: "Select row 1" }));
    await user.click(screen.getByRole("button", { name: /Delete/ }));
    expect(getPostedMessages()).toEqual([]);
    const message = screen.getByText(/Redis Table Viewer delete/).textContent;
    expect(message).toContain("Use the Query Editor");
    expect(message?.includes("Refresh and retry")).toBe(refreshHint);
  });
  it("blocks a NULL component of a composite row key", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      columnDefs: [...compositeKeyColumns, columns[1]],
      primaryKeyColumns: ["tenant_id", "user_id"],
      dataRows: [
        { tenant_id: null, user_id: "same", name: "Unsafe" },
        { tenant_id: "tenant", user_id: "same", name: "Safe" },
      ],
    });
    clearPostedMessages();
    expect(
      (
        screen.getByRole("checkbox", {
          name: "Select row 1",
        }) as HTMLInputElement
      ).disabled,
    ).toBe(true);
    await user.dblClick(getBodyCell("name", 0));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    expect(
      screen.getByText(/primary key tenant_id is NULL or missing/),
    ).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Close" }));
    expect(getPostedMessages()).toEqual([]);
    await user.click(screen.getByRole("checkbox", { name: "Select all rows" }));
    await user.click(screen.getByRole("button", { name: /Delete/ }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "deleteRows",
      payload: { primaryKeysList: [{ tenant_id: "tenant", user_id: "same" }] },
    });
  });
  it("selects and deletes only safely addressable rows in a mixed page", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      dataRows: [
        { id: null, name: "First null" },
        { id: null, name: "Second null" },
        { id: 3, name: "Safe" },
      ],
    });
    clearPostedMessages();
    await user.click(screen.getByRole("checkbox", { name: "Select all rows" }));
    expect(
      (
        screen.getByRole("checkbox", {
          name: "Select row 1",
        }) as HTMLInputElement
      ).checked,
    ).toBe(false);
    expect(
      (
        screen.getByRole("checkbox", {
          name: "Select row 2",
        }) as HTMLInputElement
      ).checked,
    ).toBe(false);
    expect(
      (
        screen.getByRole("checkbox", {
          name: "Select row 3",
        }) as HTMLInputElement
      ).checked,
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: /Delete/ }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "deleteRows",
      payload: { primaryKeysList: [{ id: 3 }] },
    });
  });
  it("guards injected invalid selection and direct single/batch/mixed edits in the mutation hook", () => {
    const { result } = renderHook(() =>
      useTableMutationController({
        canEditRows: true,
        loadingRef: { current: false },
        columnsRef: { current: columns },
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef: {
          current: [
            { id: 1, name: "Safe" },
            { id: null, name: "Unsafe" },
          ],
        },
        mongoIdTypesRef: { current: [] },
        rowValueTypesRef: { current: [] },
        selected: new Set([0, 1]),
      }),
    );
    clearPostedMessages();
    const edits = [
      { rowIdx: 0, column: columns[1], newVal: "Changed", originalVal: "Safe" },
      {
        rowIdx: 1,
        column: columns[1],
        newVal: "Changed",
        originalVal: "Unsafe",
      },
    ];
    act(() => {
      result.current.deleteSelected();
      result.current.handleStartEdit(1, columns[0]);
      result.current.commitCellEdit(1, columns[1], "Changed", "Unsafe");
      result.current.commitBatchCellEdits(edits);
      result.current.commitMixedBatchEdits([], edits);
      result.current.applyChanges();
    });
    expect(result.current.pendingEdits.size).toBe(0);
    expect(result.current.editCell).toBeNull();
    expect(result.current.mutErr).toContain("NULL or missing");
    expect(getPostedMessages()).toEqual([]);
  });
  it.each([
    "add",
  ])("preserves edits, drafts, history and row identities on %s metadata refresh", async (change) => {
    const user = await stageMetadataWork();
    const nextColumns =
      change === "add"
        ? [...columns, { ...columns[1], name: "extra" }]
        : change === "header"
          ? columns.map((column) => ({ ...column, isForeignKey: true }))
          : columns;
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        intent: "metadataRefresh",
        columns: nextColumns,
        primaryKeyColumns: ["id"],
      }),
    );
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);
    expect(screen.queryByText(/Schema conflict/)).toBeNull();
    expect(getBodyCell("name").textContent).toContain("Draft name");
    expect(getBodyCell("name", 1).textContent).toContain("Edited Alice");
    if (change === "add")
      expect(getBodyCell("extra").textContent).toContain("DEFAULT");
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(getBodyCell("name").textContent).toContain("DEFAULT");
    await user.click(screen.getByRole("button", { name: "Redo" }));
    expect(getBodyCell("name").textContent).toContain("Draft name");
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: 1 },
            changes: { name: "Edited Alice" },
            originalValues: { name: "Alice" },
          },
        ],
        insertValues: [{ name: "Draft name" }],
      },
    });
  });
  it.each([
    "pk",
  ])("retains work and explicitly blocks old-schema writes on %s metadata conflict until manual revert", async (change) => {
    const user = await stageMetadataWork();
    const nextColumns =
      change === "drop"
        ? columns.filter((column) => column.name !== "name")
        : columns.map((column) =>
            column.name === "name"
              ? {
                  ...column,
                  ...(change === "rename" ? { name: "renamed" } : {}),
                  ...(change === "type"
                    ? {
                        type: "integer",
                        nativeType: "integer",
                        category: "number" as const,
                      }
                    : {}),
                  ...(change === "computed"
                    ? { isComputed: true, computedExpression: "id + 1" }
                    : {}),
                }
              : column,
          );
    const nextKeys = change === "pk" ? ["name"] : ["id"];
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        intent: "metadataRefresh",
        columns: nextColumns,
        primaryKeyColumns: nextKeys,
      }),
    );
    expect(
      screen.getByText(/Schema conflict: pending work is retained/),
    ).toBeTruthy();
    expect(getBodyCell("name").textContent).toContain("Draft name");
    expect(getBodyCell("name", 1).textContent).toContain("Edited Alice");
    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);
    await act(async () =>
      dispatchRawIncomingMessage("tableData", {
        rows: [{ id: 999, name: "Stale read" }],
        totalCount: 1,
      }),
    );
    expect(getBodyCell("name").textContent).toContain("Draft name");
    expect(getBodyCell("name", 1).textContent).toContain("Edited Alice");
    await user.click(screen.getByRole("button", { name: "Revert All" }));
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [{ id: 1, name: "Alice", renamed: "Renamed Alice" }],
        totalCount: 1,
      }),
    );
    expect(screen.queryByText(/Schema conflict/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
    if (change === "rename")
      expect(getBodyCell("renamed").textContent).toContain("Renamed Alice");
    if (change === "drop")
      expect(screen.queryByRole("columnheader", { name: /^name/ })).toBeNull();
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
    });
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
  });
  it.each([
    "rename",
    "drop",
  ])("takes over a %s of a column when only undo steps are left", async (change) => {
    await initializeCommittedTableData({ totalCount: 60 });
    fireEvent.doubleClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Changed" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    const nextColumns =
      change === "drop"
        ? [columns[0]]
        : [columns[0], { ...columns[1], name: "renamed" }];
    clearPostedMessages();
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        intent: "metadataRefresh",
        columns: nextColumns,
        primaryKeyColumns: ["id"],
      }),
    );
    // A real draft keeps its rows and the message.
    expect(screen.getByText(/Schema conflict/)).toBeTruthy();
    expect(getBodyCell("name").textContent).toBe("Changed");
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);

    fireEvent.click(screen.getByRole("button", { name: "Undo" }));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [{ id: 1, renamed: "New" }],
        totalCount: 60,
      }),
    );
    expect(screen.queryByText(/Schema conflict/)).toBeNull();
    expect(screen.queryByRole("columnheader", { name: /^name/ })).toBeNull();
    // Its step belongs to columns that are gone.
    expect(screen.queryByRole("button", { name: "Redo" })).toBeNull();
    expect(
      screen.getByRole("button", { name: "Add Row" }).hasAttribute("disabled"),
    ).toBe(false);
  });
  it.each([
    true,
  ])("reconciles a failed apply only when changes are possible (unknown=%s)", async (outcomeUnknown) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Pending Alice" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()?.type).toBe("applyChanges");

    await act(async () =>
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: outcomeUnknown
          ? "Transaction outcome is unknown. Refresh and verify before retrying."
          : "UPDATE verification requires rollback support on this table.",
        changesPossible: outcomeUnknown,
        outcomeUnknown,
        rowOutcomes: [
          {
            rowIndex: 0,
            success: false,
            status: "skipped",
            message: outcomeUnknown ? "Outcome unknown" : "Not executed",
          },
        ],
      }),
    );

    expect(postedMessagesOfType("fetchPage")).toHaveLength(
      outcomeUnknown ? 1 : 0,
    );
    expect(getBodyCell("name").textContent).toContain("Pending Alice");
    expect(
      screen.getByText(
        outcomeUnknown
          ? /outcome is unknown/
          : /verification requires rollback support/,
      ),
    ).toBeTruthy();
  });
});
