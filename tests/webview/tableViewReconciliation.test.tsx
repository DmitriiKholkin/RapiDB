import {
  act,
  fireEvent,
  renderHook,
  screen,
  waitFor,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";
import { TableView } from "../../src/webview/components/TableView";
import { DEBOUNCE } from "../../src/webview/components/table/tableViewHelpers";
import { useTableMutationController } from "../../src/webview/components/table/useTableMutationController";
import {
  clearPostedMessages,
  columns,
  dispatchIncomingMessage,
  dragHeaderToStart,
  dragResizeHandle,
  fkColumns,
  fkRows,
  getBodyCell,
  getDataHeaderOrder,
  getHeaderCell,
  getHeaderColumnIds,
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
  async function refreshMetadataWithoutWork(
    nextColumns: ColumnTypeMeta[],
    nextRows: readonly Record<string, unknown>[],
  ) {
    clearPostedMessages();
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        intent: "metadataRefresh",
        columns: nextColumns,
        primaryKeyColumns: ["id"],
      }),
    );
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: nextRows,
        totalCount: nextRows.length,
      }),
    );
  }
  async function stageDirtyDeleteWork(dataRows = rows) {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({ dataRows });
    for (let index = 0; index < dataRows.length; index++) {
      await user.dblClick(getBodyCell("name", index));
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value: `Pending ${dataRows[index].name}` },
      });
      await user.click(screen.getByRole("button", { name: "Apply" }));
    }
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    fireEvent.doubleClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "Delete survivor draft" },
    });
    fireEvent.blur(screen.getByLabelText("Cell value"));
    return user;
  }
  it("reconciles applied and uncertain UPDATE rows independently", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();

    await user.dblClick(getBodyCell("name", 0));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Pending Alice" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.dblClick(getBodyCell("name", 1));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Pending Bob" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    const operationId = (
      getRawLastPostedMessage()?.payload as { operationId: string }
    ).operationId;
    const result = {
      operationId,
      success: false,
      error:
        "The update partially succeeded. Refresh and verify before retrying.",
      changesPossible: true,
      outcomeUnknown: true,
      rowOutcomes: [
        { rowIndex: 0, success: true, status: "applied" },
        { rowIndex: 1, success: false, status: "unknown" },
      ],
    };
    await act(async () => {
      dispatchRawIncomingMessage("applyResult", result);
      dispatchRawIncomingMessage("applyResult", result);
    });

    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [
          { id: 1, name: "Authoritative Alice" },
          { id: 2, name: "Bob" },
        ],
        totalCount: 2,
      }),
    );

    expect(getBodyCell("name", 0).textContent).toContain("Authoritative Alice");
    expect(getBodyCell("name", 0).textContent).not.toContain("Pending Alice");
    expect(getBodyCell("name", 1).textContent).toContain("Pending Bob");
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(screen.getByText(/partially succeeded/)).toBeTruthy();
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    const retry = getRawLastPostedMessage()?.payload as {
      operationId: string;
      updates: unknown[];
    };
    expect(retry.operationId).not.toBe(operationId);
    expect(retry.updates).toEqual([
      {
        primaryKeys: { id: 2 },
        changes: { name: "Pending Bob" },
        originalValues: { name: "Bob" },
      },
    ]);
    await act(async () => dispatchRawIncomingMessage("applyResult", result));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);
    expect(screen.getByRole("button", { name: "Applying…" })).toBeTruthy();
  });
  it("keeps unknown apply reconciliation locked after a failed read and restores edits by original identity", async () => {
    const user = userEvent.setup({ delay: null });
    const stageCell = async (
      column: string,
      rowIndex: number,
      value: string,
    ) => {
      await user.dblClick(getBodyCell(column, rowIndex));
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value },
      });
      await user.click(screen.getByRole("button", { name: "Apply" }));
    };
    await initializeCommittedTableData({
      columnDefs: redisKeyColumns,
      primaryKeyColumns: ["key"],
      dataRows: [
        { key: "users:1", value: "old value" },
        { key: "users:3", value: "old other" },
      ],
    });

    await stageCell("key", 0, "users:2");
    await stageCell("value", 0, "pending value");
    await stageCell("value", 1, "pending other");
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(postedMessagesOfType("applyChanges")).toHaveLength(1);

    await act(async () =>
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: "Redis update acknowledgement was lost.",
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [
          { rowIndex: 0, success: false, status: "unknown" },
          { rowIndex: 1, success: true, status: "applied" },
        ],
      }),
    );
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    const failedFetchId = lastFetchPayload().fetchId;
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: failedFetchId,
        error: "Temporary verification read failure",
      }),
    );

    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(true);
    expect(
      (screen.getByRole("button", { name: "Refresh" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false);

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);

    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [
          { key: "users:1", value: "old value" },
          { key: "users:3", value: "confirmed other" },
        ],
        totalCount: 2,
      }),
    );

    expect(getBodyCell("key", 0).textContent).toContain("users:2");
    expect(getBodyCell("value", 0).textContent).toContain("pending value");
    expect(getBodyCell("value", 1).textContent).toContain("confirmed other");
    expect(getBodyCell("value", 1).textContent).not.toContain("pending other");
    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false);
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { key: "users:1" },
            changes: { key: "users:2", value: "pending value" },
            originalValues: { key: "users:1", value: "old value" },
          },
        ],
      },
    });
  });
  it("does not let Revert All unlock mutations before unknown apply verification", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Pending Alice" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.click(screen.getByLabelText("Select row 1"));
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    await act(async () =>
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: "Write outcome is unknown.",
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [{ rowIndex: 0, success: false, status: "unknown" }],
      }),
    );
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    expect(
      screen
        .getByRole("button", { name: "Revert All" })
        .hasAttribute("disabled"),
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: "Revert All" }));
    expect(getBodyCell("name").textContent).toContain("Pending Alice");
    await act(async () =>
      dispatchIncomingMessage("tableError", {
        fetchId: lastFetchPayload().fetchId,
        error: "Verification read failed",
      }),
    );

    await user.click(screen.getByRole("button", { name: "Revert All" }));
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
    expect(
      (screen.getByRole("button", { name: "Add Row" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      screen
        .getByRole("button", { name: "Delete (0)" })
        .hasAttribute("disabled"),
    ).toBe(true);
    // No drafts are left, so only the dismiss button can clear the warning,
    // and only after an explicit Refresh has succeeded.
    const dismissButton = () =>
      screen.getByRole("button", { name: "Dismiss warning" });
    // Focusable, so that a screen reader can read why it does nothing yet.
    dismissButton().focus();
    expect(document.activeElement).toBe(dismissButton());
    expect(dismissButton().getAttribute("aria-disabled")).toBe("true");
    expect(dismissButton().title).toMatch(/^Refresh .* first/);
    await user.click(dismissButton());
    expect(
      screen.getByText(/first refresh may precede a late write/),
    ).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    await user.click(screen.getByRole("button", { name: "Delete (0)" }));
    fireEvent.doubleClick(getBodyCell("name"));
    expect(screen.queryByLabelText("Cell data")).toBeNull();
    expect(screen.queryByText(/^DEFAULT$/)).toBeNull();
    expect(postedMessagesOfType("deleteRows")).toHaveLength(0);
    expect(postedMessagesOfType("applyChanges")).toHaveLength(1);

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: rows.length,
      }),
    );
    expect(
      (screen.getByRole("button", { name: "Add Row" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false);
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
    // The saved draft restores the warning after a reload: it must go too.
    const savedDraft = () =>
      vi.mocked(window.__vscode as VSCodeAPI).setState.mock.lastCall?.[0];
    expect(savedDraft()).toHaveProperty("tableDraft");
    // Starting an edit is no statement about the earlier write.
    await user.dblClick(getBodyCell("name"));
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(
      screen.getByText(/first refresh may precede a late write/),
    ).toBeTruthy();
    expect(savedDraft()).toHaveProperty("tableDraft");
    expect(dismissButton().getAttribute("aria-disabled")).toBe("false");
    expect(dismissButton().title).toBe("Dismiss");
    await user.click(dismissButton());
    expect(
      screen.queryByText(/first refresh may precede a late write/),
    ).toBeNull();
    // The button is gone; focus goes on to the grid.
    expect(document.activeElement?.contains(getBodyCell("name"))).toBe(true);
    expect(document.activeElement).not.toBe(document.body);
    expect(savedDraft()).not.toHaveProperty("tableDraft");
  });
  describe("the Refresh that must settle an unknown outcome", () => {
    const click = (name: string) =>
      fireEvent.click(screen.getByRole("button", { name }));
    const answer = (type: string, payload: Record<string, unknown>) =>
      act(async () =>
        dispatchIncomingMessage(type, {
          fetchId: lastFetchPayload().fetchId,
          ...payload,
        }),
      );
    const fail = () => answer("tableError", { error: "Read failed" });
    const load = () => answer("tableData", { rows, totalCount: rows.length });
    const newColumns = () =>
      answer("tableInit", {
        intent: "metadataRefresh",
        columns: [...columns, { ...columns[1], name: "another" }],
        primaryKeyColumns: ["id"],
      });
    const unknown = {
      success: false,
      error: "Write lost.",
      changesPossible: true,
      outcomeUnknown: true,
      rowOutcomes: [{ rowIndex: 0, success: false, status: "unknown" }],
    };
    const writes = {
      Apply: {
        start: async () => {
          fireEvent.doubleClick(getBodyCell("name"));
          fireEvent.change(screen.getByLabelText("Cell data"), {
            target: { value: "Changed" },
          });
          click("Apply");
          click("Apply Changes");
          await answer("applyResult", unknown);
          await fail();
          click("Revert All");
        },
        settled: () =>
          screen
            .getByRole("button", { name: "Dismiss warning" })
            .getAttribute("aria-disabled") === "false",
      },
      Delete: {
        start: async () => {
          fireEvent.click(screen.getByLabelText("Select row 1"));
          click("Delete (1)");
          await answer("deleteResult", { ...unknown, affectedRows: 0 });
          await fail();
        },
        settled: () =>
          screen.queryByRole("button", {
            name: "Acknowledge delete warning",
          }) !== null,
      },
    };

    it.each([
      ["Apply", "failed"],
      ["Apply", "was replaced"],
      ["Delete", "failed"],
      ["Delete", "was replaced"],
    ] as const)("does not count another read after an %s when it %s", async (kind, end) => {
      const { start, settled } = writes[kind];
      await initializeCommittedTableData();
      await start();
      click("Refresh");
      const refresh = lastFetchPayload().fetchId;
      if (end === "failed") await fail();
      await newColumns();
      expect(lastFetchPayload().fetchId).not.toBe(refresh);
      await load();
      expect(settled()).toBe(false);

      click("Refresh");
      await load();
      expect(settled()).toBe(true);
    });

    it("drops the failed reload of a confirmed delete once the rows are read", async () => {
      await initializeCommittedTableData();
      fireEvent.click(screen.getByLabelText("Select row 1"));
      click("Delete (1)");
      await answer("deleteResult", {
        success: true,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [{ rowIndex: 0, success: true, status: "deleted" }],
      });
      await fail();
      expect(screen.queryByText(/delete refresh failed/)).not.toBeNull();
      click("Refresh");
      await load();
      expect(screen.queryByText(/delete refresh failed/)).toBeNull();
    });

    const filter = (value: string) => {
      const input = screen.getByLabelText<HTMLInputElement>("id filter value");
      fireEvent.change(input, { target: { value } });
      fireEvent.keyDown(input, { key: "Enter" });
    };
    const canAddRow = () =>
      !screen.getByRole("button", { name: "Add Row" }).hasAttribute("disabled");

    it.each([
      "Apply",
      "Delete",
    ] as const)("can use another view after the check of an %s failed", async (kind) => {
      const { start, settled } = writes[kind];
      await initializeCommittedTableData();
      await start();
      clearPostedMessages();
      filter("1");
      expect(lastFetchPayload().filters).toHaveLength(1);
      // This read shows rows, but it is not the Refresh that settles the write.
      await load();
      expect(settled()).toBe(false);
      expect(canAddRow()).toBe(false);
      fireEvent.click(getHeaderCell("id"));
      await fail();
      expect(postedMessagesOfType("fetchPage")).toHaveLength(2);
      // That read was no check, so it adds nothing to the warning.
      expect(screen.queryAllByText(/refresh failed.*refresh failed/)).toEqual(
        [],
      );

      click("Refresh");
      await load();
      expect(settled()).toBe(true);
      expect(canAddRow()).toBe(true);
    });

    it("keeps drafts under a refused filter until they are reverted", async () => {
      await initializeCommittedTableData();
      const refuse = () =>
        answer("tableError", {
          error: "Not a number",
          isFilterError: true,
          refused: true,
        });
      filter("bad");
      await refuse();
      click("Add Row");
      click("Apply Changes");
      await answer("applyResult", { ...unknown, rowOutcomes: undefined });
      await refuse();
      clearPostedMessages();
      filter("");
      expect(postedMessagesOfType("fetchPage")).toHaveLength(0);

      click("Revert All");
      filter("");
      expect(lastFetchPayload().filters).toEqual([]);
      await load();
      expect(writes.Apply.settled()).toBe(false);
      click("Refresh");
      await load();
      expect(writes.Apply.settled()).toBe(true);
    });

    it("counts one Refresh that also reconnects after a failed check", async () => {
      const { start, settled } = writes.Apply;
      await initializeCommittedTableData();
      await start();
      await act(async () =>
        dispatchIncomingMessage("tableConnectionInvalidated"),
      );
      click("Refresh");
      await answer("tableInit", {
        intent: "connectionRefresh",
        columns,
        primaryKeyColumns: ["id"],
      });
      await load();
      expect(settled()).toBe(true);
    });
  });
  it("does not permit editing new persisted columns against an unread old-row snapshot", async () => {
    const user = await stageMetadataWork();
    await act(async () =>
      dispatchIncomingMessage("tableInit", {
        intent: "metadataRefresh",
        columns: [
          ...columns,
          { ...columns[0], name: "extra", isPrimaryKey: false },
        ],
        primaryKeyColumns: ["id"],
      }),
    );
    fireEvent.doubleClick(getBodyCell("extra", 1));
    expect(screen.queryByLabelText("Cell value")).toBeNull();
    fireEvent.doubleClick(getBodyCell("extra", 0));
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "42" },
    });
    fireEvent.blur(screen.getByLabelText("Cell value"));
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
        insertValues: [{ name: "Draft name", extra: "42" }],
      },
    });
  });
  it("preflights the live baseline before closing an editor or mutating either batch", () => {
    const extra = { ...columns[0], name: "extra", isPrimaryKey: false };
    const columnsRef = { current: columns };
    const committedColumnNamesRef = {
      current: new Set(columns.map((column) => column.name)),
    };
    const { result } = renderHook(() =>
      useTableMutationController({
        canEditRows: true,
        loadingRef: { current: false },
        committedColumnNamesRef,
        columnsRef,
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef: { current: rows },
        mongoIdTypesRef: { current: [] },
        rowValueTypesRef: { current: [] },
        selected: new Set(),
      }),
    );
    act(() => result.current.startInsertRow());
    act(() => result.current.handleStartDraftEdit(0, columns[1]));
    const batch = result.current.commitBatchCellEdits;
    const mixed = result.current.commitMixedBatchEdits;
    columnsRef.current = [...columns, extra];
    const persisted = [
      {
        rowIdx: 0,
        column: columns[1],
        newVal: "Safe prefix",
        originalVal: "Alice",
      },
      { rowIdx: 0, column: extra, newVal: "42", originalVal: undefined },
      { rowIdx: 1, column: extra, newVal: "43", originalVal: undefined },
    ];
    act(() => {
      expect(batch(persisted)).toHaveLength(2);
      expect(
        mixed([{ rowIdx: 0, column: extra, newVal: "41" }], persisted),
      ).toHaveLength(2);
    });
    expect(result.current.pendingEdits.size).toBe(0);
    expect(result.current.newRows[0]).not.toHaveProperty("extra");
    expect(result.current.editCell).toEqual({
      kind: "draft",
      rowIdx: 0,
      col: "name",
    });
    act(() => result.current.undoAction());
    expect(result.current.newRows).toHaveLength(0);
  });
  it.each([
    "MacIntel",
  ])("uses the platform redo modifier and preserves Shift+Z on %s", async (platform) => {
    vi.spyOn(navigator, "platform", "get").mockReturnValue(platform);
    const user = await stageMetadataWork();
    await user.click(screen.getByRole("button", { name: "Undo" }));
    const modifier =
      platform === "MacIntel" ? { metaKey: true } : { ctrlKey: true };
    const ignoredEvents = [
      { key: "y", code: "KeyY" },
      {
        key: "y",
        code: "KeyY",
        ...(platform === "MacIntel" ? { ctrlKey: true } : { metaKey: true }),
      },
      { key: "Y", code: "KeyY", ...modifier, shiftKey: true },
      { key: "y", code: "KeyY", ...modifier, altKey: true },
      { key: "x", code: "KeyY", ...modifier },
      { key: ";", code: "KeyZ", ...modifier },
      { key: ":", code: "KeyZ", ...modifier, shiftKey: true },
      { key: "6", code: "KeyY", ...modifier },
    ];
    for (const init of ignoredEvents) {
      const event = new KeyboardEvent("keydown", {
        bubbles: true,
        cancelable: true,
        ...init,
      });
      fireEvent(document.body, event);
      expect(event.defaultPrevented).toBe(false);
      expect(getBodyCell("name", 0).textContent).toContain("DEFAULT");
      expect(getBodyCell("name", 1).textContent).toContain("Edited Alice");
    }
    for (const tag of ["input", "textarea", "select"]) {
      const input = document.createElement(tag);
      document.body.appendChild(input);
      const event = new KeyboardEvent("keydown", {
        bubbles: true,
        cancelable: true,
        key: "н",
        code: "KeyY",
        ...modifier,
      });
      fireEvent(input, event);
      expect(event.defaultPrevented).toBe(false);
      expect(getBodyCell("name", 0).textContent).toContain("DEFAULT");
      input.remove();
    }
    fireEvent.keyDown(document.body, { key: "н", code: "KeyY", ...modifier });
    expect(getBodyCell("name", 0).textContent).toBe("Draft name");
    fireEvent.keyDown(document.body, { key: "я", code: "KeyZ", ...modifier });
    expect(getBodyCell("name", 0).textContent).toContain("DEFAULT");
    fireEvent.keyDown(document.body, {
      key: "Я",
      code: "KeyZ",
      ...modifier,
      shiftKey: true,
    });
    expect(getBodyCell("name", 0).textContent).toBe("Draft name");
    vi.restoreAllMocks();
  });
  it("undoes and redoes draft rows from the keyboard on tables without a primary key", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      columnDefs: noPkColumns,
      primaryKeyColumns: [],
      dataRows: noPkRows,
    });
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    expect(getBodyCell("name").textContent).toContain("DEFAULT");
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
    });
    expect(getBodyCell("name").textContent).toBe("Alice");
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
      shiftKey: true,
    });
    expect(getBodyCell("name").textContent).toContain("DEFAULT");
  });
  it("keeps column widths and order when a page reveals extra columns", async () => {
    await initializeCommittedTableData({ totalCount: 50 });
    dragResizeHandle(
      screen.getByRole("button", { name: "Resize name column" }),
      40,
    );
    const resizedWidth = getHeaderCell("name").style.width;
    dragHeaderToStart("name", "id");
    expect(getDataHeaderOrder()).toEqual(["name", "id"]);

    clearPostedMessages();
    fireEvent.click(screen.getByRole("button", { name: "Next →" }));
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        extraColumns: [{ ...columns[1], name: "extra" }],
        rows: [{ id: 26, name: "Zed", extra: "found later" }],
        totalCount: 50,
      }),
    );
    expect(screen.getByText("found later")).toBeTruthy();
    expect(getDataHeaderOrder()).toEqual(["name", "id", "extra"]);
    expect(getHeaderCell("name").style.width).toBe(resizedWidth);
    fireEvent.click(screen.getByRole("button", { name: "Export JSON" }));
    fireEvent.click(screen.getByRole("button", { name: /Export visible/ }));
    expect(postedMessagesOfType("exportJSON").at(-1)?.payload).toMatchObject({
      columnOrder: ["name", "id", "extra"],
    });
  });
  it("keeps the user column layout when a metadata refresh without pending work rebuilds the grid", async () => {
    const note = { ...columns[1], name: "note" };
    await initializeCommittedTableData({
      columnDefs: [...columns, note],
      dataRows: [{ id: 1, name: "Alice", note: "First note" }],
    });
    dragHeaderToStart("name", "id");
    dragResizeHandle(
      screen.getByRole("button", { name: "Resize name column" }),
      40,
    );
    dragResizeHandle(
      screen.getByRole("button", { name: "Resize note column" }),
      -1000,
    );
    const nameWidth = getHeaderCell("name").style.width;
    const noteWidth = getHeaderCell("note").style.width;
    expect(getDataHeaderOrder()).toEqual(["name", "id", "note"]);
    expect(noteWidth).toBe("0px");
    const tableBefore = screen.getByRole("table");

    await refreshMetadataWithoutWork(
      [columns[0], { ...columns[1], nullable: false }, note],
      [{ id: 1, name: "Alice", note: "First note" }],
    );
    expect(screen.getByRole("table")).not.toBe(tableBefore);
    expect(getHeaderColumnIds()).toEqual(["__sel", "name", "id", "note"]);
    expect(getHeaderCell("name").style.width).toBe(nameWidth);
    expect(getHeaderCell("note").style.width).toBe(noteWidth);
    fireEvent.click(screen.getByRole("button", { name: "Export JSON" }));
    expect(postedMessagesOfType("exportJSON").at(-1)?.payload).toMatchObject({
      columnOrder: ["name", "id"],
      hiddenColumns: ["note"],
    });
  });
  it("resets the user column layout for a different table", async () => {
    const { rerender } = await initializeCommittedTableData();
    const defaultWidth = getHeaderCell("name").style.width;
    dragHeaderToStart("name", "id");
    dragResizeHandle(
      screen.getByRole("button", { name: "Resize name column" }),
      40,
    );
    expect(getDataHeaderOrder()).toEqual(["name", "id"]);
    expect(getHeaderCell("name").style.width).not.toBe(defaultWidth);

    rerender(
      <TableView
        connectionId="conn-1"
        database="main"
        schema="public"
        table="orders"
      />,
    );
    expect(getDataHeaderOrder()).toEqual(["id", "name"]);
    expect(getHeaderCell("name").style.width).toBe(defaultWidth);
    fireEvent.click(screen.getByRole("button", { name: "Export JSON" }));
    expect(postedMessagesOfType("exportJSON").at(-1)?.payload).toMatchObject({
      columnOrder: ["id", "name"],
    });
  });
  it.each([
    ["read-only connection", { connectionReadOnly: true }],
  ] as const)("does not intercept undo and redo shortcuts on a %s", async (_label, renderOverrides) => {
    await initializeCommittedTableData({ renderOverrides });
    expect(screen.queryByRole("button", { name: "Add Row" })).toBeNull();
    for (const init of [
      { key: "z", code: "KeyZ" },
      { key: "z", code: "KeyZ", shiftKey: true },
      { key: "y", code: "KeyY" },
    ]) {
      const event = new KeyboardEvent("keydown", {
        bubbles: true,
        cancelable: true,
        ctrlKey: true,
        metaKey: true,
        ...init,
      });
      fireEvent(document.body, event);
      expect(event.defaultPrevented).toBe(false);
    }
  });
  it("ends table resize at the mouseup width and replaces gestures without leftover listeners", async () => {
    await initializeCommittedTableData();
    const add = vi.spyOn(document, "addEventListener");
    const remove = vi.spyOn(document, "removeEventListener");
    const handle = screen.getByRole("button", { name: "Resize name column" });
    const header = handle.closest("th") as HTMLElement;
    const startWidth = Number.parseFloat(header.style.width);
    fireEvent.mouseDown(handle, { button: 2, clientX: 200 });
    expect(
      add.mock.calls.filter(
        ([type]) => type === "mousemove" || type === "mouseup",
      ),
    ).toHaveLength(0);
    fireEvent.mouseDown(handle, { button: 0, clientX: 200 });
    fireEvent.mouseMove(document, { clientX: 240 });
    expect(Number.parseFloat(header.style.width)).toBe(startWidth + 40);
    fireEvent.mouseDown(handle, { button: 0, clientX: 240 });
    fireEvent.mouseUp(document, { clientX: 270 });
    expect(Number.parseFloat(header.style.width)).toBe(startWidth + 70);
    for (const [type, listener] of add.mock.calls.filter(
      ([t]) => t === "mousemove" || t === "mouseup",
    )) {
      expect(
        remove.mock.calls.some(([t, l]) => t === type && l === listener),
      ).toBe(true);
    }
    fireEvent.mouseMove(document, { clientX: 500 });
    fireEvent.mouseUp(document, { clientX: 500 });
    expect(Number.parseFloat(header.style.width)).toBe(startWidth + 70);
    expect(document.querySelector(".rapidb-column-drag-ghost")).toBeNull();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    add.mockRestore();
    remove.mockRestore();
  });
  it.each([
    [
      "a delete of unknown outcome",
      "deleteResult",
      {
        affectedRows: 0,
        outcomeUnknown: true,
        changesPossible: true,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: { id: 1 },
            status: "unknown",
            success: false,
          },
        ],
      },
      /delete.*unknown/i,
      { refreshData: true },
    ],
    [
      "an Apply of unknown outcome",
      "applyResult",
      { rowOutcomes: "unreadable" },
      /invalid|unknown/i,
      { refreshData: true },
    ],
    [
      "an Apply conflict",
      "applyResult",
      {
        error: "Row changed.",
        changesPossible: false,
        outcomeUnknown: false,
        conflictRows: [0],
        rowOutcomes: [{ rowIndex: 0, success: false, status: "not_applied" }],
      },
      /data changed before Apply/,
      { conflictRefresh: true },
    ],
  ])("lets Refresh reconnect a tab with %s and keeps the warning", async (_label, type, result, warning, nextRead) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    if (type === "deleteResult") {
      await user.click(screen.getByLabelText("Select row 1"));
      await user.click(screen.getByRole("button", { name: "Delete (1)" }));
    } else {
      await user.dblClick(getBodyCell("name"));
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value: "Pending Alice" },
      });
      await user.click(screen.getByRole("button", { name: "Apply" }));
      await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    }
    const invalidate = () =>
      act(async () =>
        dispatchIncomingMessage("tableConnectionInvalidated", {
          message: "Disconnected. Press Reconnect or Refresh.",
          action: "reconnect",
        }),
      );
    await invalidate();
    await act(async () =>
      dispatchIncomingMessage(type, { success: false, ...result }),
    );
    expect(screen.getAllByText(warning).length).toBeGreaterThan(0);
    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Refresh" }));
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
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: rows.length,
      }),
    );
    expect(screen.getAllByText(warning).length).toBeGreaterThan(0);

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(lastFetchPayload()).toMatchObject(nextRead);
  });
  it("refreshes after a committed delete whose verification read was not executed", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.click(screen.getByLabelText("Select row 1"));
    await user.click(screen.getByRole("button", { name: "Delete (1)" }));
    const operationId = (
      getRawLastPostedMessage()?.payload as { operationId: string }
    ).operationId;
    clearPostedMessages();

    await act(async () =>
      dispatchRawIncomingMessage("deleteResult", {
        operationId,
        success: false,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: false,
        error:
          "Delete committed, but verification failed: 1 row was affected. Refresh and verify before retrying. Verification read was not executed.",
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
    expect(
      screen.getByText(/Delete committed, but verification failed/),
    ).toBeTruthy();
    expect(screen.queryByText(/late write/)).toBeNull();
  });
  it.each([
    "unknown",
  ])("retains %s delete work and drafts while dropping only confirmed identities", async (status) => {
    const dataRows = [...rows, { id: 3, name: "Carol" }];
    const user = await stageDirtyDeleteWork(dataRows);
    await user.click(screen.getByLabelText("Select row 2"));
    await user.click(screen.getByLabelText("Select row 1"));
    await user.click(screen.getByLabelText("Select row 3"));
    await user.click(screen.getByRole("button", { name: "Delete (3)" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "deleteRows",
      payload: { primaryKeysList: [{ id: 2 }, { id: 1 }, { id: 3 }] },
    });
    await act(async () =>
      dispatchIncomingMessage("deleteResult", {
        success: false,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [
          {
            rowIndex: 1,
            primaryKeys: { id: 1 },
            status: "deleted",
            success: true,
          },
          ...(status === "missing"
            ? []
            : [
                { rowIndex: 0, primaryKeys: { id: 2 }, status, success: false },
              ]),
        ],
      }),
    );
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [dataRows[2]],
        totalCount: 1,
      }),
    );
    expect(getBodyCell("name").textContent).toContain("Delete survivor draft");
    expect(getBodyCell("name", 1).textContent).toContain("Pending Carol");
    expect(
      screen.getByText(/Unable to match 1 row of unverified changes/),
    ).toBeTruthy();
    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(true);
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [dataRows[2], dataRows[1]],
        totalCount: 2,
      }),
    );
    expect(getBodyCell("name", 2).textContent).toContain("Pending Bob");
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(postedMessagesOfType("applyChanges").at(-1)).toMatchObject({
      type: "applyChanges",
      payload: {
        updates: [
          { primaryKeys: { id: 3 }, changes: { name: "Pending Carol" } },
          { primaryKeys: { id: 2 }, changes: { name: "Pending Bob" } },
        ],
        insertValues: [{ name: "Delete survivor draft" }],
      },
    });
  });
  it.each([
    true,
  ])("uses the delete request identity snapshot after live rows and selection change (target missing=%s)", (targetMissing) => {
    const rowsRef = { current: [...rows] };
    const fetchPage = vi.fn();
    const { result, rerender } = renderHook(
      ({ selected }) =>
        useTableMutationController({
          canEditRows: true,
          loadingRef: { current: false },
          columnsRef: { current: columns },
          fetchPageRef: { current: fetchPage },
          pkColsRef: { current: ["id"] },
          preserveScrollPositionRef: { current: vi.fn() },
          rowsRef,
          mongoIdTypesRef: { current: [] },
          rowValueTypesRef: { current: [] },
          selected,
        }),
      { initialProps: { selected: new Set([0]) } },
    );
    act(() =>
      result.current.commitCellEdit(0, columns[1], "Pending Alice", "Alice"),
    );
    act(() =>
      result.current.commitCellEdit(1, columns[1], "Pending Bob", "Bob"),
    );
    act(() => result.current.commitCellEdit(0, columns[0], "2", 1));
    act(() => result.current.deleteSelected());
    const operationId = (
      getRawLastPostedMessage()?.payload as { operationId: string }
    ).operationId;
    act(() => {
      const nextRows = targetMissing ? [rows[1]] : [rows[1], rows[0]];
      result.current.handleRowsCommitted(nextRows, ["id"], [], []);
      rowsRef.current = nextRows;
    });
    rerender({ selected: new Set([0]) });
    expect(result.current.unresolvedPendingEdits).toHaveLength(
      targetMissing ? 1 : 0,
    );
    act(() =>
      dispatchRawIncomingMessage("deleteResult", {
        operationId,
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
      }),
    );
    expect(result.current.pendingEdits).toEqual(
      new Map([[0, new Map([["name", "Pending Bob"]])]]),
    );
    expect(fetchPage).toHaveBeenCalledTimes(1);
    act(() => result.current.handleRowsCommitted([rows[1]], ["id"], [], []));
    expect(result.current.unresolvedPendingEdits).toEqual([]);
    expect(result.current.pendingEdits.get(0)?.get("name")).toBe("Pending Bob");
  });
  it("prunes only the confirmed Mongo identity when ObjectId and string display values coincide", () => {
    const id = "507f1f77bcf86cd799439011";
    const rowsRef = {
      current: [
        { _id: id, name: "ObjectId row" },
        { _id: id, name: "String row" },
      ],
    };
    const mongoIdTypesRef = {
      current: ["objectId", "string"] as Array<"objectId" | "string" | null>,
    };
    const { result } = renderHook(() =>
      useTableMutationController({
        mongoRowIdentity: true,
        canEditRows: true,
        loadingRef: { current: false },
        columnsRef: { current: columns },
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["_id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef,
        mongoIdTypesRef,
        rowValueTypesRef: { current: [] },
        selected: new Set([0]),
      }),
    );
    act(() =>
      result.current.commitCellEdit(
        0,
        columns[1],
        "Deleted edit",
        "ObjectId row",
      ),
    );
    act(() =>
      result.current.commitCellEdit(1, columns[1], "Kept edit", "String row"),
    );
    act(() => result.current.deleteSelected());
    act(() =>
      dispatchIncomingMessage("deleteResult", {
        success: true,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: {
              _id: { $rapidbMongoId: { type: "objectId", value: id } },
            },
            status: "deleted",
            success: true,
          },
        ],
      }),
    );
    expect(result.current.pendingEdits).toEqual(
      new Map([[1, new Map([["name", "Kept edit"]])]]),
    );
    act(() => {
      result.current.handleRowsCommitted(
        [rowsRef.current[1]],
        ["_id"],
        mongoIdTypesRef.current,
        ["string"],
      );
      rowsRef.current = [rowsRef.current[1]];
      mongoIdTypesRef.current = ["string"];
    });
    expect(result.current.unresolvedPendingEdits).toEqual([]);
    act(() => result.current.undoAction());
    expect(result.current.pendingEdits.size).toBe(0);
    act(() => result.current.redoAction());
    expect(result.current.pendingEdits).toEqual(
      new Map([[0, new Map([["name", "Kept edit"]])]]),
    );
  });
  it.each([
    ["clears a failed insert's banner", false],
    ["keeps an unknown insert outcome's warning", true],
  ] as const)("%s after a later delete succeeds", (_label, outcomeUnknown) => {
    const { result } = renderHook(() =>
      useTableMutationController({
        canEditRows: true,
        loadingRef: { current: false },
        columnsRef: { current: columns },
        fetchPageRef: { current: vi.fn() },
        pkColsRef: { current: ["id"] },
        preserveScrollPositionRef: { current: vi.fn() },
        rowsRef: { current: rows },
        mongoIdTypesRef: { current: [] },
        rowValueTypesRef: { current: [] },
        selected: new Set([1]),
      }),
    );
    act(() => result.current.startInsertRow());
    act(() => result.current.applyChanges());
    act(() =>
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: "All inserts failed: duplicate key",
        insertApplied: false,
        changesPossible: outcomeUnknown,
        outcomeUnknown,
      }),
    );
    expect(result.current.applyStatus?.message).toContain("All inserts failed");
    act(() => result.current.deleteSelected());
    act(() =>
      dispatchIncomingMessage("deleteResult", {
        success: true,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            primaryKeys: { id: 2 },
            status: "deleted",
            success: true,
          },
        ],
      }),
    );
    if (outcomeUnknown) {
      expect(result.current.applyStatus?.message).toContain("unknown");
    } else {
      expect(result.current.applyStatus).toBeNull();
    }
    expect(result.current.newRows).toHaveLength(1);
  });
  it("hides Revert All when only undo history remains", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alicia" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    expect(screen.getByRole("button", { name: "Revert All" })).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(screen.getByText("Undo/redo history retained")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Revert All" })).toBeNull();
  });
  it("dispatches table export messages directly when all rows are visible", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData();
    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Export CSV" }));
    await user.click(screen.getByRole("button", { name: "Export JSON" }));

    expect(getPostedMessages()).toEqual([
      {
        type: "exportCSV",
        payload: {
          sort: null,
          filters: [],
          columnOrder: ["id", "name"],
          hiddenColumns: [],
        },
      },
      {
        type: "exportJSON",
        payload: {
          sort: null,
          filters: [],
          columnOrder: ["id", "name"],
          hiddenColumns: [],
        },
      },
    ]);
  });
  it("dispatches paged export payload when exporting visible rows from the choice dialog", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData({ totalCount: rows.length + 10 });
    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Export CSV" }));

    expect(screen.getByRole("dialog")).toBeTruthy();

    await user.click(
      screen.getByRole("button", { name: "Export visible (2 rows)" }),
    );

    expect(getPostedMessages()).toEqual([
      {
        type: "exportCSV",
        payload: {
          sort: null,
          filters: [],
          limitToPage: {
            page: 1,
            pageSize: 25,
          },
          columnOrder: ["id", "name"],
          hiddenColumns: [],
        },
      },
    ]);
  });
  it("shows only a fullscreen loader until the first dataset is committed", async () => {
    renderTableView();

    expect(
      screen.getByRole("status", { name: "Loading data..." }),
    ).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByRole("button", { name: "Add Row" })).toBeNull();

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

    expect(
      screen.getByRole("status", { name: "Loading data..." }),
    ).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByRole("button", { name: "Add Row" })).toBeNull();

    const initialFetch = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: initialFetch.fetchId,
        rows,
        totalCount: rows.length,
      });
    });

    await waitFor(() => {
      expect(screen.getByRole("table")).toBeTruthy();
    });

    expect(
      screen.queryByRole("status", { name: "Loading data..." }),
    ).toBeNull();
    expect(screen.getByRole("button", { name: "Add Row" })).toBeTruthy();
  });
  it("shows key icons for both primary and foreign key columns", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns: fkColumns,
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
        rows: fkRows,
        totalCount: fkRows.length,
      });
    });

    await waitFor(() => {
      expect(screen.getByRole("table")).toBeTruthy();
    });

    const pkHeader = screen.getByText("id").closest("th");
    const fkHeader = screen.getByText("role_id").closest("th");

    expect(pkHeader?.querySelectorAll(".codicon-key")).toHaveLength(1);
    expect(fkHeader?.querySelectorAll(".codicon-key")).toHaveLength(1);
    expect(
      (pkHeader?.querySelector(".codicon-key") as HTMLElement | null)?.style
        .color,
    ).toBe("var(--vscode-editorWarning-foreground, #8f5b00)");
  });
  it("shows column detail tooltip on header hover text", async () => {
    renderTableView();

    const tooltipColumn: ColumnTypeMeta = {
      ...fkColumns[1],
      defaultValue: "42",
    };

    dispatchIncomingMessage("tableInit", {
      columns: [tooltipColumn],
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
        rows: [{ role_id: 10 }],
        totalCount: 1,
      });
    });

    await waitFor(() => {
      expect(screen.getByRole("table")).toBeTruthy();
    });

    const headerCell = screen.getByText("role_id").closest("th");
    if (!(headerCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected role_id header cell to be rendered");
    }

    const headerTitle = headerCell.getAttribute("title");
    expect(headerTitle).toContain("INTEGER, default: 42");
    expect(headerTitle).toContain("Foreign key");
  });
  it("handles a column with an empty name like any other column", async () => {
    const user = userEvent.setup({ delay: null });
    const [id, name] = columns;
    await initializeCommittedTableData({
      // The other names look like ids the grid could make up for it.
      columnDefs: [id, { ...name, name: "" }, { ...name, name: "__empty" }],
      dataRows: [{ id: 1, "": "Nameless", __empty: "Named" }],
      totalCount: 50,
    });
    expect(getDataHeaderOrder()).toEqual(["id", "", "__empty"]);
    expect(getHeaderCell("").textContent).toBe("(empty name)");

    const resize = screen.getByRole("button", {
      name: "Resize (empty name) column",
    });
    dragResizeHandle(resize, 40);
    const width = getHeaderCell("").style.width;
    expect(width).not.toBe(getHeaderCell("__empty").style.width);
    dragHeaderToStart("", "id");
    expect(getDataHeaderOrder()).toEqual(["", "id", "__empty"]);
    dragHeaderToStart("id", "");
    expect(getDataHeaderOrder()).toEqual(["id", "", "__empty"]);
    dragHeaderToStart("", "id");
    expect(getDataHeaderOrder()).toEqual(["", "id", "__empty"]);
    expect(getHeaderCell("").style.width).toBe(width);

    fireEvent.mouseDown(screen.getByText("Nameless"), { button: 0 });
    fireEvent.mouseUp(document);
    screen.getByText("Nameless").closest<HTMLElement>("[tabindex]")?.focus();
    fireEvent.keyDown(document.activeElement ?? document.body, {
      key: "c",
      ctrlKey: true,
      metaKey: true,
    });
    expect(postedMessagesOfType("writeClipboard").at(-1)?.payload).toEqual({
      text: "Nameless",
    });
    fireEvent.keyDown(document.activeElement ?? document.body, { key: "F2" });
    expect(
      screen.getByRole("dialog", { name: "Cell data: (empty name)" }),
    ).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Changed" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    expect(screen.getByText("Changed")).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "applyChanges",
      payload: {
        updates: [
          { changes: { "": "Changed" }, originalValues: { "": "Nameless" } },
        ],
      },
    });
    await act(async () =>
      dispatchIncomingMessage("applyResult", { success: true }),
    );
    const answer = () =>
      act(async () =>
        dispatchIncomingMessage("tableData", {
          fetchId: lastFetchPayload().fetchId,
          rows: [{ id: 1, "": "Changed", __empty: "Named" }],
          totalCount: 50,
        }),
      );
    await answer();

    fireEvent.click(getHeaderCell(""));
    expect(lastFetchPayload().sort).toEqual({ column: "", direction: "asc" });
    await answer();
    const filter = screen.getByLabelText("(empty name) filter value");
    fireEvent.change(filter, { target: { value: "x" } });
    fireEvent.keyDown(filter, { key: "Enter" });
    expect(lastFetchPayload().filters).toEqual([
      { column: "", operator: "like", value: "x" },
    ]);
    await answer();
    fireEvent.click(screen.getByRole("button", { name: "Export JSON" }));
    fireEvent.click(screen.getByRole("button", { name: /Export visible/ }));
    expect(postedMessagesOfType("exportJSON").at(-1)?.payload).toMatchObject({
      columnOrder: ["", "id", "__empty"],
    });
  });
  it("collapses and reopens a table column from the resize divider", async () => {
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
        totalCount: rows.length,
      });
    });

    await waitFor(() => {
      expect(screen.getByRole("table")).toBeTruthy();
    });

    const nameHeader = screen.getByText("name").closest("th");
    if (!(nameHeader instanceof HTMLTableCellElement)) {
      throw new Error("Expected name header cell to be rendered");
    }

    const resizeHandle = screen.getByRole("button", {
      name: "Resize name column",
    });

    dragResizeHandle(resizeHandle, -500);

    await waitFor(() => {
      expect(nameHeader.style.width).toBe("0px");
    });

    expect(screen.queryByText("Alice")).toBeNull();

    dragResizeHandle(resizeHandle, 320);

    await waitFor(() => {
      expect(Number.parseFloat(nameHeader.style.width)).toBeGreaterThan(0);
    });

    expect(screen.getByText("Alice")).toBeTruthy();
  });
  it.each([
    "page",
  ])("does not replay an undone edit against another PK after a %s commit", async (transition) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({ totalCount: 51 });

    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alice edited" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(getBodyCell("name").textContent).toBe("Alice");

    clearPostedMessages();
    if (transition === "page") {
      fireEvent.click(screen.getByRole("button", { name: "Next →" }));
    } else if (transition === "sort") {
      fireEvent.click(screen.getByText("id", { exact: true }));
    } else if (transition === "filter") {
      fireEvent.change(screen.getByLabelText("name filter value"), {
        target: { value: "Carol" },
      });
      await act(async () => {
        await new Promise((resolve) => setTimeout(resolve, DEBOUNCE + 50));
      });
    } else {
      fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    }
    await waitFor(() => {
      expect(getLastPostedMessage()?.type).toBe("fetchPage");
    });
    const fetch = lastFetchPayload();
    if (transition === "page") expect(fetch.page).toBe(2);
    if (transition === "sort") {
      expect(fetch.sort).toEqual({ column: "id", direction: "asc" });
    }
    if (transition === "filter") {
      expect(fetch.filters).toEqual([
        { column: "name", operator: "like", value: "Carol" },
      ]);
    }
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: fetch.fetchId,
        rows: [{ id: 26, name: "Carol" }],
        totalCount: 51,
      });
      fireEvent.keyDown(document.body, {
        key: "z",
        code: "KeyZ",
        ctrlKey: true,
        metaKey: true,
        shiftKey: true,
      });
    });
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
      shiftKey: true,
    });
    expect(getBodyCell("name").textContent).toBe("Carol");
    expect(screen.queryByText(/unsaved changes/)).toBeNull();
    expect(postedMessagesOfType("applyChanges")).toHaveLength(0);

    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Carol edited" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.click(screen.getByRole("button", { name: /Apply Changes/ }));
    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: 26 },
            changes: { name: "Carol edited" },
            originalValues: { name: "Carol" },
          },
        ],
      },
    });
  });
  it("clears undo snapshots while retaining pending edits by PK on a rows commit", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.dblClick(getBodyCell("name"));
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alice edited" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        rows: [rows[1], rows[0]],
        totalCount: 2,
      });
    });
    expect(
      (screen.getByRole("button", { name: "Undo" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    expect(
      (screen.getByRole("button", { name: "Redo" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
    });
    expect(getBodyCell("name", 0).textContent).toBe("Bob");
    expect(getBodyCell("name", 1).textContent).toBe("Alice edited");
    await user.click(screen.getByRole("button", { name: /Apply Changes/ }));
    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: 1 },
            changes: { name: "Alice edited" },
            originalValues: { name: "Alice" },
          },
        ],
      },
    });
  });
  it("disables next page for a single matching row", async () => {
    renderTableView();
    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
    });
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    const fetch = lastFetchPayload();
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: fetch.fetchId,
        rows: rows.slice(0, 1),
        totalCount: 1,
      });
    });
    expect(screen.getByText("1 row total")).toBeTruthy();
    expect(screen.getByText("Page 1 of 1")).toBeTruthy();
    expect(
      (screen.getByRole("button", { name: "Next →" }) as HTMLButtonElement)
        .disabled,
    ).toBe(true);
  });
  it("labels a failed count as a lower bound, including in export, and retains an empty later page", async () => {
    await initializeCommittedTableData({ totalCount: 100 });
    fireEvent.click(screen.getByRole("button", { name: "Next →" }));
    await waitFor(() => expect(lastFetchPayload().page).toBe(2));
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows,
        totalCount: 27,
        totalCountIsLowerBound: true,
      });
    });
    expect(screen.getByText("At least 27 rows")).toBeTruthy();
    expect(screen.getByText("Page 2")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Export JSON" }));
    expect(screen.getByText("at least 27 rows")).toBeTruthy();
    expect(
      screen.getByRole("button", { name: /Export full table/ }).textContent,
    ).not.toContain("27");
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(3),
    );
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [],
        totalCount: 0,
        totalCountIsLowerBound: true,
      });
    });
    expect(screen.getByText("Total unavailable")).toBeTruthy();
    expect(screen.getByText("Page 2")).toBeTruthy();
    expect(lastFetchPayload().page).toBe(2);
    expect(postedMessagesOfType("fetchPage")).toHaveLength(3);
  });
});
