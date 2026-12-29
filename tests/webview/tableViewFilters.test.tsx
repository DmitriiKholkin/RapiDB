import {
  act,
  fireEvent,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";
import { DEBOUNCE } from "../../src/webview/components/table/tableViewHelpers";
import {
  autoIncrementColumns,
  autoIncrementRows,
  clearPostedMessages,
  columns,
  dispatchIncomingMessage,
  getBodyCell,
  getHeaderCell,
  getLastPostedMessage,
  initializeCommittedTableData,
  lastFetchPayload,
  noPkColumns,
  noPkRows,
  postedMessagesOfType,
  redisKeyColumns,
  renderTableView,
  rows,
} from "./tableViewTestKit";
import {
  dispatchIncomingMessage as dispatchRawIncomingMessage,
  getPostedMessages,
  getLastPostedMessage as getRawLastPostedMessage,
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

describe("TableView", () => {
  it("requests pages, debounces filter application, and renders filter errors", async () => {
    renderTableView();

    expect(getPostedMessages()).toEqual([
      { type: "ready" },
      { type: "unsavedChangesState", payload: { hasUnsavedChanges: false } },
    ]);

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({
          page: 1,
          pageSize: 25,
          filters: [],
          sort: null,
        }),
      });
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows,
        totalCount: 51,
      });
    });

    expect(screen.getByText("51 rows total")).toBeTruthy();

    clearPostedMessages();

    fireEvent.click(screen.getByRole("button", { name: "Next →" }));

    await act(async () => {
      await Promise.resolve();
    });

    expect(getLastPostedMessage()).toEqual({
      type: "fetchPage",
      payload: expect.objectContaining({ page: 2, pageSize: 25 }),
    });

    expect(
      screen.getByRole("status", { name: "Loading data..." }),
    ).toBeTruthy();
    expect(screen.getByText("51 rows total")).toBeTruthy();
    expect(screen.getByText("Page 1 of 3")).toBeTruthy();
    expect(screen.getByText("Alice")).toBeTruthy();

    const nextPageFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: nextPageFetch.fetchId,
        rows,
        totalCount: 51,
      });
    });

    await waitFor(() => {
      expect(screen.getByText("Page 2 of 3")).toBeTruthy();
    });

    clearPostedMessages();

    fireEvent.change(screen.getByLabelText("name filter value"), {
      target: { value: "ali" },
    });

    expect(getPostedMessages()).toHaveLength(0);

    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, DEBOUNCE + 50));
    });

    expect(getLastPostedMessage()).toEqual({
      type: "fetchPage",
      payload: expect.objectContaining({
        page: 1,
        filters: [{ column: "name", operator: "like", value: "ali" }],
      }),
    });

    expect(
      screen.getByRole("status", { name: "Loading data..." }),
    ).toBeTruthy();
    expect(screen.getByText("51 rows total")).toBeTruthy();
    expect(screen.getByText("Page 2 of 3")).toBeTruthy();
    expect(screen.getByText("Alice")).toBeTruthy();

    const filteredFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableError", {
        fetchId: filteredFetch.fetchId,
        error: "Bad filter expression",
        isFilterError: true,
      });
    });

    expect(screen.getByText(/Bad filter expression/)).toBeTruthy();
    // The table may well have rows; they were only not read.
    expect(screen.getByText("Total unavailable")).toBeTruthy();
    expect(screen.getByText("Rows were not loaded")).toBeTruthy();
    expect(screen.queryByText("No rows found")).toBeNull();
    expect(screen.queryByText("Alice")).toBeNull();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    expect(
      screen.queryByRole("status", { name: "Loading data..." }),
    ).toBeNull();

    fireEvent.click(screen.getByTitle("Dismiss"));

    expect(screen.queryByText("Bad filter expression")).toBeNull();
    expect(screen.queryByText("No rows found")).toBeNull();
  });
  it("does not reapply an immediate filter and clear its server error in Strict Mode", async () => {
    await initializeCommittedTableData({
      columnDefs: [
        columns[0],
        {
          ...columns[1],
          filterOperators: [...columns[1].filterOperators, "is_null"],
        },
      ],
      renderOverrides: { strictMode: true },
    });
    vi.useFakeTimers();
    clearPostedMessages();

    fireEvent.click(
      screen.getByRole("button", { name: "name filter operator" }),
    );
    fireEvent.click(screen.getByRole("menuitemradio", { name: /Is NULL/ }));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    act(() => {
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Server rejected the filter",
        isFilterError: true,
      });
    });
    expect(screen.getByText("Server rejected the filter")).toBeTruthy();

    act(() => vi.advanceTimersByTime(DEBOUNCE));

    expect(screen.getByText("Server rejected the filter")).toBeTruthy();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
  });
  describe("filter text typed while rows load", () => {
    const nameFilter = () =>
      screen.getByLabelText("name filter value") as HTMLInputElement;
    // Keys go to the focused element, as from a real keyboard.
    const typeText = (text: string) => {
      for (const key of text) {
        const target = document.activeElement;
        if (!(target instanceof HTMLInputElement)) continue;
        const at = target.selectionStart ?? target.value.length;
        const value = target.value.slice(0, at) + key + target.value.slice(at);
        fireEvent.input(target, { target: { value } });
        if (target.value === value) target.setSelectionRange(at + 1, at + 1);
      }
    };
    const settleFilter = () => act(() => vi.advanceTimersByTime(DEBOUNCE));
    const nameFilters = () =>
      postedMessagesOfType("fetchPage").map(
        ({ payload }) => (payload as { filters: unknown[] }).filters,
      );
    const like = (value: string) => [
      { column: "name", operator: "like", value },
    ];
    const answer = (fetchId: number | undefined, name: string) =>
      act(() =>
        dispatchIncomingMessage("tableData", {
          fetchId,
          rows: [{ id: 1, name }],
          totalCount: 1,
        }),
      );
    async function startFilteredLoad() {
      await initializeCommittedTableData();
      vi.useFakeTimers();
      clearPostedMessages();
      nameFilter().focus();
      typeText("note");
      settleFilter();
      expect(nameFilters()).toEqual([like("note")]);
      return lastFetchPayload().fetchId;
    }

    it("keeps the text, focus and cursor, then reads once with the newest filter", async () => {
      const older = await startFilteredLoad();
      expect(document.activeElement).toBe(nameFilter());
      nameFilter().setSelectionRange(2, 2);
      typeText("22");

      expect(nameFilter().value).toBe("no22te");
      expect(nameFilter().selectionStart).toBe(4);
      settleFilter();
      expect(nameFilters()).toEqual([like("note")]);

      answer(older, "old rows");
      expect(nameFilter().value).toBe("no22te");
      expect(document.activeElement).toBe(nameFilter());
      expect(nameFilters()).toEqual([like("note"), like("no22te")]);
      const newer = lastFetchPayload().fetchId;

      answer(newer, "new rows");
      answer(older, "stale rows");
      expect(screen.getByText("new rows")).toBeTruthy();
      expect(screen.queryByText("stale rows")).toBeNull();
      expect(nameFilters()).toHaveLength(2);
      settleFilter();
      expect(nameFilters()).toHaveLength(2);
    });

    it("waits for a pause in typing, or for Enter, after the running read ends", async () => {
      const first = await startFilteredLoad();
      typeText(" 2");
      answer(first, "old rows");
      typeText("2");
      expect(nameFilters()).toEqual([like("note")]);
      settleFilter();
      expect(nameFilters()).toEqual([like("note"), like("note 22")]);

      typeText("1");
      fireEvent.keyDown(nameFilter(), { key: "Enter" });
      expect(nameFilters()).toHaveLength(2);
      answer(lastFetchPayload().fetchId, "newer rows");
      expect(nameFilters().slice(2)).toEqual([like("note 221")]);
    });

    it.each([
      ["fails", { error: "Statement timed out" }],
      ["is refused", { error: "Too many keys", refused: true }],
    ])("applies the filter that gets ready as the running read %s", async (_, reply) => {
      await initializeCommittedTableData({ totalCount: 60 });
      vi.useFakeTimers();
      clearPostedMessages();
      fireEvent.click(screen.getByRole("button", { name: "Next →" }));
      nameFilter().focus();
      typeText("note");
      // One render restores the refused page and applies the filter.
      act(() => {
        dispatchIncomingMessage("tableError", {
          fetchId: lastFetchPayload().fetchId,
          ...reply,
        });
        vi.advanceTimersByTime(DEBOUNCE);
      });
      expect(nameFilters()).toEqual([[], like("note")]);
      expect(lastFetchPayload().page).toBe(1);
      answer(lastFetchPayload().fetchId, "new rows");
      expect(screen.getByText("new rows")).toBeTruthy();
      expect(screen.queryByText(reply.error)).toBeNull();
    });

    it("does not repeat a failed read when its filter was typed back meanwhile", async () => {
      const older = await startFilteredLoad();
      typeText("x");
      fireEvent.input(nameFilter(), { target: { value: "note" } });
      settleFilter();
      act(() =>
        dispatchIncomingMessage("tableError", {
          fetchId: older,
          error: "Statement timed out",
        }),
      );
      expect(nameFilters()).toHaveLength(1);
      expect(screen.getByText("Statement timed out")).toBeTruthy();
    });

    describe("when the running read is refused", () => {
      const refusal = /cannot compare/;
      const refuse = () =>
        act(() =>
          dispatchIncomingMessage("tableError", {
            fetchId: lastFetchPayload().fetchId,
            error: 'Column id cannot compare "bad" with eq.',
            isFilterError: true,
            refused: true,
          }),
        );
      const idFilter = () => screen.getByLabelText("id filter value");
      const setId = (value: string) =>
        fireEvent.input(idFilter(), { target: { value } });
      async function startBadFilter() {
        await initializeCommittedTableData();
        // Leaves only undo history, which must not keep the old rows.
        editName("edited");
        fireEvent.click(screen.getByRole("button", { name: "Undo" }));
        vi.useFakeTimers();
        clearPostedMessages();
        setId("bad");
        settleFilter();
        expect(nameFilters()).toHaveLength(1);
      }

      it("keeps the error, and no old rows, after Enter on the same filter", async () => {
        await startBadFilter();
        fireEvent.keyDown(idFilter(), { key: "Enter" });
        refuse();
        const expectRefusal = () => {
          expect(screen.getByText(refusal)).toBeTruthy();
          expect(screen.queryByText("Alice")).toBeNull();
          expect(screen.queryByRole("button", { name: "Redo" })).toBeNull();
          expect(nameFilters()).toHaveLength(1);
        };
        expectRefusal();
        // Neither Enter afterwards nor the text typed back clears it, and
        // neither does a space that is not sent.
        fireEvent.keyDown(idFilter(), { key: "Enter" });
        setId("bad ");
        settleFilter();
        expectRefusal();
        setId("bad2");
        setId("bad");
        settleFilter();
        expectRefusal();
      });

      it.each([
        ["another value", () => setId("7"), "7"],
        ["a cleared filter", () => setId(""), undefined],
      ])("reads once with %s typed meanwhile", async (_, change, value) => {
        await startBadFilter();
        change();
        fireEvent.keyDown(idFilter(), { key: "Enter" });
        refuse();
        expect(nameFilters().slice(1)).toEqual([
          value ? [{ column: "id", operator: "eq", value }] : [],
        ]);
        expect(screen.queryByText(refusal)).toBeNull();
        answer(lastFetchPayload().fetchId, "new rows");
        expect(screen.getByText("new rows")).toBeTruthy();
      });
    });

    it("says that rows kept after a failed filter do not match it", async () => {
      await startFilteredLoad();
      fireEvent.keyDown(nameFilter(), { key: "Enter" });
      const mismatch = () => screen.queryByText(/loaded before this filter/);
      act(() =>
        dispatchIncomingMessage("tableError", {
          fetchId: lastFetchPayload().fetchId,
          error: "Statement timed out",
        }),
      );
      expect(nameFilters()).toHaveLength(1);
      fireEvent.click(
        screen.getByRole("button", { name: "Dismiss read error" }),
      );
      expect(screen.getByText("Alice")).toBeTruthy();
      expect(mismatch()).toBeTruthy();
      fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
      expect(mismatch()).toBeNull();
      answer(lastFetchPayload().fetchId, "note rows");
      expect(mismatch()).toBeNull();
    });

    it("says it as long as the connection is gone, also for a filter that waits", async () => {
      const older = await startFilteredLoad();
      const mismatch = () => screen.queryByText(/loaded before this filter/);
      answer(older, "note rows");
      fireEvent.click(getHeaderCell("id"));
      typeText("2");
      settleFilter();
      expect(mismatch()).toBeNull();
      act(() => dispatchIncomingMessage("tableConnectionInvalidated"));
      expect(mismatch()).toBeTruthy();
      // Asks for the new session, which has not answered yet.
      fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
      expect(postedMessagesOfType("ready")).toHaveLength(1);
      fireEvent.click(getBodyCell("name"));
      expect(mismatch()).toBeTruthy();
    });

    it("keeps the reason of a refused sort when a filter waited for it", async () => {
      await startFilteredLoad();
      answer(lastFetchPayload().fetchId, "note rows");
      fireEvent.click(getHeaderCell("id"));
      typeText("2");
      settleFilter();
      act(() =>
        dispatchIncomingMessage("tableError", {
          fetchId: lastFetchPayload().fetchId,
          error: "Sorting exceeded the 10000-row safety limit.",
          refused: true,
        }),
      );
      expect(lastFetchPayload()).toMatchObject({
        filters: like("note2"),
        sort: null,
      });
      answer(lastFetchPayload().fetchId, "new rows");
      expect(
        screen.getAllByText(/sort was not applied.*10000-row/),
      ).toHaveLength(1);
    });

    it("does not reconnect for a waiting filter, but applies it in the new session", async () => {
      await startFilteredLoad();
      typeText(" 22");
      settleFilter();
      clearPostedMessages();
      act(() => dispatchIncomingMessage("tableConnectionInvalidated"));
      settleFilter();
      expect(getPostedMessages()).toEqual([]);
      expect(nameFilter().value).toBe("note 22");
      act(() =>
        dispatchIncomingMessage("tableInit", {
          columns,
          primaryKeyColumns: ["id"],
          intent: "connectionRefresh",
        }),
      );
      settleFilter();
      answer(lastFetchPayload().fetchId, "older rows");
      expect(lastFetchPayload().filters).toEqual(like("note 22"));
      answer(lastFetchPayload().fetchId, "new rows");
      expect(nameFilter().value).toBe("note 22");
      expect(screen.getByText("new rows")).toBeTruthy();

      act(() => dispatchIncomingMessage("tableConnectionInvalidated"));
      clearPostedMessages();
      nameFilter().focus();
      typeText("1");
      settleFilter();
      // Typed after the disconnect: this asks for the connection.
      expect(postedMessagesOfType("ready")).toHaveLength(1);
    });

    const unsavedWarning = /Apply or revert pending changes before loading/;
    const editName = (value: string) => {
      fireEvent.doubleClick(getBodyCell("name"));
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value },
      });
      fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    };

    it("says why a filter waits for unsaved edits until they are undone", async () => {
      const older = await startFilteredLoad();
      typeText(" 22");
      answer(older, "old rows");
      editName("edited");
      settleFilter();
      // Refused: the warning of this attempt must go with the edits as well.
      typeText("x");
      editName("edited again");

      expect(screen.getByText(unsavedWarning)).toBeTruthy();
      expect(nameFilter().value).toBe("note 22");
      expect(getBodyCell("name").textContent).toBe("edited again");
      expect(nameFilters()).toEqual([like("note")]);

      fireEvent.click(screen.getByRole("button", { name: "Undo" }));
      expect(screen.getByText(unsavedWarning)).toBeTruthy();
      fireEvent.click(screen.getByRole("button", { name: "Undo" }));
      expect(nameFilters()).toEqual([like("note"), like("note 22")]);
      answer(lastFetchPayload().fetchId, "new rows");
      expect(screen.queryByText(unsavedWarning)).toBeNull();
    });

    it("refuses a filter with the usual warning while rows reload under unsaved edits", async () => {
      await initializeCommittedTableData();
      editName("edited");
      fireEvent.click(screen.getByRole("button", { name: "Apply Changes" }));
      act(() =>
        dispatchIncomingMessage("applyResult", {
          success: true,
          rowOutcomes: [
            { rowIndex: 0, success: false, status: "verification_failed" },
          ],
        }),
      );
      expect(
        screen.getByRole("status", { name: "Loading data..." }),
      ).toBeTruthy();
      fireEvent.input(nameFilter(), { target: { value: "note" } });
      expect(nameFilter().value).toBe("");
      expect(screen.getByText(unsavedWarning)).toBeTruthy();
    });
  });
  it("does not take the focus when a load runs while another part of VS Code has it", async () => {
    await initializeCommittedTableData({ totalCount: 60 });
    const next = screen.getByRole("button", { name: "Next →" });
    next.focus();
    const hasFocus = vi.spyOn(document, "hasFocus").mockReturnValue(false);
    fireEvent.click(next);
    expect(
      screen.getByRole("status", { name: "Loading data..." }),
    ).toBeTruthy();
    expect(document.activeElement).toBe(next);
    hasFocus.mockRestore();
  });
  it("does not show rows of the previous filter under a filter the host refused", async () => {
    await initializeCommittedTableData({
      columnDefs: [
        columns[0],
        {
          ...columns[1],
          filterOperators: [...columns[1].filterOperators, "is_null"],
        },
      ],
    });
    clearPostedMessages();

    fireEvent.click(
      screen.getByRole("button", { name: "name filter operator" }),
    );
    fireEvent.click(screen.getByRole("menuitemradio", { name: /Is NULL/ }));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Redis filtering read the 2000-key safety limit.",
        refused: true,
      }),
    );

    expect(screen.getByText(/2000-key safety limit/)).toBeTruthy();
    expect(screen.queryByText("Alice")).toBeNull();
    expect(screen.queryByText("2 rows total")).toBeNull();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
  });
  it("keeps the filter row when the first read is refused so a key filter can load the key", async () => {
    renderTableView({ table: "qa_b7" });
    dispatchIncomingMessage("tableInit", {
      columns: redisKeyColumns,
      primaryKeyColumns: ["key"],
    });
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Redis key paging reads at most 5000 keys.",
        refused: true,
      }),
    );

    expect(screen.getByText(/at most 5000 keys/)).toBeTruthy();
    fireEvent.click(
      screen.getByRole("button", { name: "key filter operator" }),
    );
    fireEvent.click(screen.getByRole("menuitemradio", { name: /Equals/ }));
    const input = screen.getByLabelText("key filter value");
    fireEvent.change(input, { target: { value: "qa_b7:big:1" } });
    fireEvent.keyDown(input, { key: "Enter" });
    expect(lastFetchPayload().filters).toEqual([
      { column: "key", operator: "eq", value: "qa_b7:big:1" },
    ]);
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [{ key: "qa_b7:big:1", value: "one" }],
        totalCount: 1,
      }),
    );
    expect(screen.getByText("one")).toBeTruthy();
  });
  it("combines immediate edits to different filters in the same batch", async () => {
    await initializeCommittedTableData({
      columnDefs: columns.map((column) => ({
        ...column,
        filterOperators: [...column.filterOperators, "is_null"],
      })),
    });
    clearPostedMessages();

    fireEvent.click(screen.getByRole("button", { name: "id filter operator" }));
    fireEvent.click(
      screen.getByRole("button", { name: "name filter operator" }),
    );
    const selectNull = (column: string) =>
      within(
        screen.getByRole("menu", { name: `${column} filter operators` }),
      ).getByRole("menuitemradio", { name: /Is NULL/ });
    const id = selectNull("id");
    const name = selectNull("name");
    act(() => {
      fireEvent.click(id);
      fireEvent.click(name);
    });

    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    expect(lastFetchPayload().filters).toEqual([
      { column: "id", operator: "is_null" },
      { column: "name", operator: "is_null" },
    ]);
  });
  it("offers exact text operators beside Contains and sends Equals as typed", async () => {
    const textColumn: ColumnTypeMeta = {
      ...columns[1],
      filterOperators: ["like", "eq", "neq", "in", "is_null", "is_not_null"],
    };
    await initializeCommittedTableData({
      columnDefs: [columns[0], textColumn],
    });
    const trigger = screen.getByRole("button", {
      name: "name filter operator",
    });
    expect(trigger.textContent).toBe("~");
    fireEvent.click(trigger);
    expect(
      within(screen.getByRole("menu", { name: "name filter operators" }))
        .getAllByRole("menuitemradio")
        .map((item) => item.textContent),
    ).toEqual([
      "xNo filter",
      "~Contains",
      "=Equals",
      "!=Not equal",
      "inIn list",
      "NIs NULL",
      "!NIs NOT NULL",
    ]);
    fireEvent.click(screen.getByRole("menuitemradio", { name: /Equals/ }));
    clearPostedMessages();
    const input = screen.getByLabelText("name filter value");
    fireEvent.change(input, { target: { value: " 100 " } });
    fireEvent.keyDown(input, { key: "Enter" });
    expect(lastFetchPayload().filters).toEqual([
      { column: "name", operator: "eq", value: " 100 " },
    ]);
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [],
        totalCount: 0,
      });
    });

    fireEvent.click(
      screen.getByRole("button", { name: "name filter operator" }),
    );
    fireEvent.click(screen.getByRole("menuitemradio", { name: /In list/ }));
    await waitFor(() =>
      expect(
        screen.getByLabelText("name filter value").getAttribute("placeholder"),
      ).toBe("filter, filter"),
    );
    expect(lastFetchPayload().filters).toEqual([
      { column: "name", operator: "in", value: "100" },
    ]);
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [],
        totalCount: 0,
      });
    });
    fireEvent.change(screen.getByLabelText("name filter value"), {
      target: { value: "100, 2100" },
    });
    fireEvent.keyDown(screen.getByLabelText("name filter value"), {
      key: "Enter",
    });
    expect(lastFetchPayload().filters).toEqual([
      { column: "name", operator: "in", value: "100, 2100" },
    ]);
  });
  it("shows validation for incomplete Between filters and recovers when completed", async () => {
    const filterColumns: ColumnTypeMeta[] = [
      {
        ...columns[0],
        filterOperators: [...columns[0].filterOperators, "between", "in"],
      },
      columns[1],
    ];
    await initializeCommittedTableData({ columnDefs: filterColumns });
    clearPostedMessages();

    fireEvent.click(screen.getByRole("button", { name: "id filter operator" }));
    fireEvent.click(screen.getByRole("menuitemradio", { name: /Between/ }));
    const start = screen.getByRole("textbox", { name: "id filter start" });
    const end = screen.getByRole("textbox", { name: "id filter end" });
    fireEvent.change(start, { target: { value: "25" } });
    fireEvent.keyDown(start, { key: "Enter" });

    expect(screen.getByText(/requires both bounds/)).toBeTruthy();
    expect(screen.getByText("2 rows total")).toBeTruthy();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);

    fireEvent.change(end, { target: { value: "35" } });
    fireEvent.keyDown(end, { key: "Enter" });

    await waitFor(() => {
      expect(lastFetchPayload()).toMatchObject({
        filters: [{ column: "id", operator: "between", value: ["25", "35"] }],
      });
    });
    expect(screen.queryByText(/requires both bounds/)).toBeNull();
  });
  it("does not refetch on duplicate tableInit and preserves committed data", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await waitFor(() => {
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows,
        totalCount: rows.length,
      });
    });

    await waitFor(() => {
      expect(screen.getByText("Alice")).toBeTruthy();
    });

    clearPostedMessages();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await act(async () => {
      await Promise.resolve();
    });

    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);
    expect(screen.getByText("Alice")).toBeTruthy();
    expect(screen.getByRole("table")).toBeTruthy();
    expect(
      screen.queryByRole("status", { name: "Loading data..." }),
    ).toBeNull();
  });
  it("emits exactly one fetchPage message per paging and sorting action", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await waitFor(() => {
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    });

    let currentFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: currentFetch.fetchId,
        rows,
        totalCount: 51,
      });
    });

    await waitFor(() => {
      expect(screen.getByRole("table")).toBeTruthy();
    });

    clearPostedMessages();
    fireEvent.click(screen.getByRole("button", { name: "Next →" }));

    await waitFor(() => {
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 2, pageSize: 25 }),
      });
    });

    currentFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: currentFetch.fetchId,
        rows,
        totalCount: 51,
      });
    });

    clearPostedMessages();
    fireEvent.change(screen.getByLabelText("Rows per page"), {
      target: { value: "100" },
    });

    await waitFor(() => {
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 100 }),
      });
    });

    currentFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: currentFetch.fetchId,
        rows,
        totalCount: 51,
      });
    });

    clearPostedMessages();
    fireEvent.click(screen.getByText("id"));

    await waitFor(() => {
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({
          page: 1,
          pageSize: 100,
          sort: { column: "id", direction: "asc" },
        }),
      });
    });
  });
  it("preserves committed rows when a refetch fails with a read error", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({
          page: 1,
          pageSize: 25,
          filters: [],
          sort: null,
        }),
      });
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows,
        totalCount: 51,
      });
    });

    await waitFor(() => {
      expect(screen.getByText("Page 1 of 3")).toBeTruthy();
    });

    clearPostedMessages();

    fireEvent.click(screen.getByRole("button", { name: "Next →" }));

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 2, pageSize: 25 }),
      });
    });

    expect(
      screen.getByRole("status", { name: "Loading data..." }),
    ).toBeTruthy();
    expect(screen.getByText("51 rows total")).toBeTruthy();
    expect(screen.getByText("Page 1 of 3")).toBeTruthy();
    expect(screen.getByText("Alice")).toBeTruthy();

    const nextPageFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableError", {
        fetchId: nextPageFetch.fetchId,
        error: "Read failed",
      });
    });

    expect(screen.getByText("Read failed")).toBeTruthy();
    expect(screen.getByText("51 rows total")).toBeTruthy();
    expect(screen.getByText("Page 1 of 3")).toBeTruthy();
    expect(screen.getByText("Alice")).toBeTruthy();
    expect(
      screen.queryByRole("status", { name: "Loading data..." }),
    ).toBeNull();

    fireEvent.click(screen.getByTitle("Dismiss"));

    expect(screen.queryByText("Read failed")).toBeNull();
  });
  it("preserves a reopened NULL cell when editing is untouched", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows: [{ id: 1, name: null }],
        totalCount: 1,
      });
    });

    await waitFor(() => {
      expect(screen.getByText("NULL")).toBeTruthy();
    });

    const nullCell = screen.getByText("NULL").closest("td");
    if (!(nullCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected NULL cell to be rendered");
    }

    fireEvent.doubleClick(nullCell);
    const editInput = screen.getByLabelText("Cell value");
    fireEvent.blur(editInput);

    expect(screen.getByText("NULL")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
  });
  it("blocks undo and redo during refetch and preserves history if the read fails", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Edited" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.click(screen.getByRole("button", { name: "Undo" }));
    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
      fireEvent.keyDown(document.body, {
        key: "z",
        code: "KeyZ",
        ctrlKey: true,
        metaKey: true,
        shiftKey: true,
      });
    });
    expect(getBodyCell("name").textContent).toBe("Alice");
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
      shiftKey: true,
    });
    expect(getBodyCell("name").textContent).toBe("Alice");
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Read failed",
      }),
    );
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
      shiftKey: true,
    });
    expect(getBodyCell("name").textContent).toBe("Edited");
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(getBodyCell("name").textContent).toBe("Alice");
  });
  it.each([
    "keyboard",
  ])("uses the correct paste target inside a selection (%s)", async (source) => {
    const user = userEvent.setup({ delay: null });
    renderTableView();
    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });
    await waitFor(() => expect(getLastPostedMessage()?.type).toBe("fetchPage"));
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: rows.length,
      }),
    );
    const first = screen.getByText("Alice").closest("td");
    const second = screen.getByText("Bob").closest("td");
    if (!first || !second) throw new Error("Expected table cells");
    fireEvent.mouseDown(first, { button: 0 });
    fireEvent.mouseUp(first);
    fireEvent.mouseDown(second, { button: 0, shiftKey: true });
    fireEvent.mouseUp(second);
    fireEvent.mouseDown(second, { button: 2 });
    if (source === "context") {
      fireEvent.contextMenu(second);
      await user.click(screen.getByRole("menuitem", { name: "Paste" }));
    } else {
      fireEvent.paste(window);
    }
    const request = getLastPostedMessage();
    expect(request?.type).toBe("readClipboard");
    await act(async () =>
      dispatchIncomingMessage("clipboardText", {
        ...(request?.payload as object),
        text: "Pasted",
      }),
    );
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: source === "context" ? 2 : 1 },
            changes: { name: "Pasted" },
            originalValues: { name: source === "context" ? "Bob" : "Alice" },
          },
        ],
      },
    });
  });
  it("keeps the grid context menu open on a press inside it, and closes it on Escape or a press outside", async () => {
    await initializeCommittedTableData();
    const cell = screen.getAllByRole("cell")[0];
    const menu = () =>
      screen.queryByRole("menu", { name: "Grid context menu" });

    fireEvent.contextMenu(cell);
    fireEvent.pointerDown(screen.getByRole("menuitem", { name: "Copy" }));
    expect(menu()).not.toBeNull();

    fireEvent.keyDown(document.body, { key: "Escape" });
    expect(menu()).toBeNull();

    fireEvent.contextMenu(cell);
    expect(menu()).not.toBeNull();
    fireEvent.pointerDown(document.body);
    expect(menu()).toBeNull();
  });

  it("copies and pastes a multiline cell as one cell", async () => {
    const user = userEvent.setup({ delay: null });
    const multilineText = 'first line\nsecond\tline with "quotes"';

    await initializeCommittedTableData({
      dataRows: [
        { id: 1, name: multilineText },
        { id: 2, name: "Target" },
      ],
    });

    const sourceCell = screen.getByText(/first line.*second/).closest("td");
    if (!sourceCell) throw new Error("Expected multiline source cell");

    fireEvent.mouseDown(sourceCell, { button: 0 });
    fireEvent.mouseUp(sourceCell);
    fireEvent.contextMenu(sourceCell);
    await user.click(screen.getByRole("menuitem", { name: "Copy" }));

    const copyMessage = getLastPostedMessage();
    expect(copyMessage).toEqual({
      type: "writeClipboard",
      payload: {
        text: '"first line\nsecond\tline with ""quotes"""',
      },
    });
    const clipboardText = (copyMessage?.payload as { text: string }).text;

    const targetCell = screen.getByText("Target").closest("td");
    if (!targetCell) throw new Error("Expected paste target cell");
    fireEvent.mouseDown(targetCell, { button: 0 });
    fireEvent.mouseUp(targetCell);
    clearPostedMessages();
    fireEvent.paste(window);

    const pasteRequest = getLastPostedMessage();
    expect(pasteRequest?.type).toBe("readClipboard");
    await act(async () =>
      dispatchIncomingMessage("clipboardText", {
        ...(pasteRequest?.payload as object),
        text: clipboardText,
      }),
    );

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: 2 },
            changes: { name: multilineText },
            originalValues: { name: "Target" },
          },
        ],
      },
    });
  });
  it("preserves a confirmed rejected draft on Refresh", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();

    fireEvent.doubleClick(getBodyCell("name", 1));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alice" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    expect(getBodyCell("name", 1).textContent).toBe("Alice");
    expect(screen.getByText(/1 row with unsaved changes/)).toBeTruthy();

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    await act(async () =>
      dispatchIncomingMessage("applyResult", {
        success: false,
        error:
          "Transaction was not executed; no changes were made. UNIQUE constraint failed: users.name",
        changesPossible: false,
        outcomeUnknown: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            success: false,
            status: "skipped",
            message: "Transaction was not executed; no changes were made.",
          },
        ],
      }),
    );

    expect(
      screen.getByText(/UNIQUE constraint failed: users\.name/),
    ).toBeTruthy();
    expect(getBodyCell("name", 1).textContent).toBe("Alice");
    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false);

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(getLastPostedMessage()).toBeUndefined();
    expect(screen.getByText(/1 row with unsaved changes/)).toBeTruthy();
    expect(getBodyCell("name", 1).textContent).toBe("Alice");
  });
  it("retains failed edits across previewed apply flows", async () => {
    const user = userEvent.setup({ delay: null });

    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows,
        totalCount: rows.length,
      });
    });

    await waitFor(() => {
      expect(screen.getByText("Alice")).toBeTruthy();
    });

    const aliceCell = screen.getByText("Alice").closest("td");
    if (!(aliceCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected Alice cell to be rendered");
    }

    fireEvent.doubleClick(aliceCell);

    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alicia" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(screen.getByText(/1 row with unsaved changes/)).toBeTruthy();
    expect(screen.getByText("Alicia")).toBeTruthy();

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: 1 },
            changes: { name: "Alicia" },
            originalValues: { name: "Alice" },
          },
        ],
      },
    });

    dispatchIncomingMessage("tableMutationPreview", {
      previewToken: "preview-1",
      kind: "applyChanges",
      title: "Preview changes",
      text: "update users set name = 'Alicia' where id = 1;",
      contentType: "application/sql",
      sql: "update users set name = 'Alicia' where id = 1;",
      statementCount: 1,
    });

    await waitFor(() => {
      expect(screen.getByRole("dialog")).toBeTruthy();
    });
    expect(screen.getByText("Waiting for confirmation…")).toBeTruthy();
    expect(screen.queryByText("Applying…")).toBeNull();

    fireEvent.keyDown(screen.getByRole("dialog"), { key: "Escape" });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "cancelMutationPreview",
        payload: { previewToken: "preview-1" },
      });
    });

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    dispatchIncomingMessage("tableMutationPreview", {
      previewToken: "preview-2",
      kind: "applyChanges",
      title: "Preview changes",
      text: "update users set name = 'Alicia' where id = 1;",
      contentType: "application/sql",
      sql: "update users set name = 'Alicia' where id = 1;",
      statementCount: 1,
    });

    await waitFor(() => {
      expect(screen.getByRole("dialog")).toBeTruthy();
    });

    const dialog = screen.getByRole("dialog");
    await user.click(
      within(dialog).getByRole("button", { name: "Apply Changes" }),
    );

    expect(getLastPostedMessage()).toEqual({
      type: "confirmMutationPreview",
      payload: { previewToken: "preview-2" },
    });

    clearPostedMessages();

    dispatchRawIncomingMessage("applyResult", {
      operationId: "table-mutation:stale",
      success: true,
    });
    expect(getRawLastPostedMessage()).toBeUndefined();

    dispatchIncomingMessage("applyResult", {
      success: true,
      rowOutcomes: [
        {
          rowIndex: 0,
          success: false,
          status: "verification_failed",
          message: "Concurrent update detected",
        },
      ],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });

    const refetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: refetch.fetchId,
        rows: [
          { id: 1, name: "Alice" },
          { id: 2, name: "Bob" },
        ],
        totalCount: 2,
      });
    });

    await waitFor(() => {
      expect(screen.getByText(/1 row with unsaved changes/)).toBeTruthy();
    });

    expect(screen.getByText("Alicia")).toBeTruthy();
  });
  it("hides selection and delete for tables without primary key and opens read-only cell editor", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns: noPkColumns,
      primaryKeyColumns: [],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows: noPkRows,
        totalCount: noPkRows.length,
      });
    });

    expect(screen.getByRole("button", { name: "Add Row" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: /^Delete \(/ })).toBeNull();
    expect(screen.queryByLabelText("Select all rows")).toBeNull();
    expect(screen.queryByLabelText("Select row 1")).toBeNull();

    const aliceCell = screen.getByText("Alice").closest("td");
    if (!(aliceCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected readable cell");
    }

    fireEvent.doubleClick(aliceCell);

    const editInput = screen.getByLabelText("Cell data");
    expect((editInput as HTMLTextAreaElement).readOnly).toBe(true);
    expect(screen.queryByRole("button", { name: "NULL" })).toBeNull();
  });
  it("opens auto-increment cells in read-only mode when table has no primary key", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns: autoIncrementColumns,
      primaryKeyColumns: [],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows: autoIncrementRows,
        totalCount: autoIncrementRows.length,
      });
    });

    const seqCell = screen.getByText("10").closest("td");
    if (!(seqCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected auto-increment cell");
    }

    fireEvent.doubleClick(seqCell);

    const editInput = await waitFor(() => screen.getByLabelText("Cell value"));
    expect((editInput as HTMLInputElement).readOnly).toBe(true);
  });
  it("keeps generated columns read-only in persisted rows and insert drafts", async () => {
    const user = userEvent.setup({ delay: null });
    renderTableView();
    const generatedColumns: ColumnTypeMeta[] = [
      ...noPkColumns,
      {
        name: "name_lower",
        type: "TEXT",
        nativeType: "TEXT",
        nullable: true,
        isPrimaryKey: false,
        isForeignKey: false,
        isComputed: true,
        generatedKind: "stored",
        computedExpression: "lower(name)",
        category: "text",
        filterable: true,
        filterOperators: ["eq", "like"],
        valueSemantics: "plain",
      },
    ];
    dispatchIncomingMessage("tableInit", {
      columns: generatedColumns,
      primaryKeyColumns: [],
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });
    const initialFetch = lastFetchPayload();
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows: [{ code: "A-1", name: "Alice", name_lower: "alice" }],
        totalCount: 1,
      }),
    );

    fireEvent.doubleClick(getBodyCell("name_lower"));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe("alice");
    await user.click(screen.getByRole("button", { name: "Close" }));

    await user.click(screen.getByRole("button", { name: "Add Row" }));
    expect(getBodyCell("name_lower", 0).textContent).toContain("DEFAULT");
    fireEvent.doubleClick(getBodyCell("name_lower", 0));
    expect(screen.queryByLabelText("Cell data")).toBeNull();
  });
});
