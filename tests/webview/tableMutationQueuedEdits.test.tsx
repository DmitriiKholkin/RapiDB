import {
  act,
  fireEvent,
  render,
  renderHook,
  screen,
} from "@testing-library/react";
import { createRef } from "react";
import { describe, expect, it, vi } from "vitest";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";
import { TableGrid } from "../../src/webview/components/table/TableGrid";
import {
  parsePersistedTableDraft,
  rowsInInsertOrder,
  serializeTableDraft,
} from "../../src/webview/components/table/tableViewHelpers";
import { useTableMutationController } from "../../src/webview/components/table/useTableMutationController";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  getLastPostedMessage,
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
    scrollToIndex: () => undefined,
  }),
}));

const column: ColumnTypeMeta = {
  name: "value",
  type: "text",
  nativeType: "text",
  category: "text",
  nullable: true,
  isPrimaryKey: false,
  isForeignKey: false,
  filterable: true,
  filterOperators: ["eq"],
  valueSemantics: "plain",
};

function setup() {
  const params = {
    canEditRows: true,
    loadingRef: { current: false },
    columnsRef: { current: [column] },
    fetchPageRef: { current: vi.fn() },
    pkColsRef: { current: ["id"] },
    preserveScrollPositionRef: { current: vi.fn() },
    rowsRef: { current: [{ id: 1, value: "A" }] },
    mongoIdTypesRef: { current: [] },
    rowValueTypesRef: { current: [] },
    selected: new Set<number>(),
  };
  return renderHook(() => useTableMutationController(params));
}

describe("queued table edits", () => {
  it.each([
    0, -1,
  ])("shows a paste error when a write starts before the reply for row %s", (row) => {
    const { result } = setup();
    act(() => {
      result.current.startInsertRow();
      result.current.commitDraftCellEdit(0, column, "A");
    });
    const view = render(
      <TableGrid
        canEditRows
        canSelectAndDeleteRows={false}
        colSizes={{}}
        columns={[column]}
        editCell={null}
        filterDrafts={{}}
        loading={false}
        loadingRef={{ current: false }}
        fetchEpochRef={{ current: 0 }}
        newRows={result.current.newRows}
        onCancelEdit={vi.fn()}
        onBatchCellEdit={result.current.commitBatchCellEdits}
        onCommitCellEdit={vi.fn()}
        onCommitDraftCellEdit={vi.fn()}
        onMixedBatchEdit={result.current.commitMixedBatchEdits}
        onFilterDraftChange={vi.fn()}
        onSelectionChange={vi.fn()}
        onSort={vi.fn()}
        onOpenStructuredCell={vi.fn()}
        onStartDraftEdit={vi.fn()}
        onStartEdit={vi.fn()}
        pendingEdits={result.current.pendingEdits}
        rows={[{ id: 1, value: "A" }]}
        scrollRef={createRef()}
        selected={new Set()}
        sort={null}
      />,
    );
    const cell = view.container.querySelector<HTMLElement>(
      `td[data-row="${row}"][data-col="0"]`,
    );
    if (!cell) throw new Error("Missing grid cell");
    fireEvent.mouseDown(cell, { button: 0 });
    fireEvent.mouseUp(document);
    clearPostedMessages();
    fireEvent.paste(window);
    const request = getLastPostedMessage();
    expect(request?.type).toBe("readClipboard");

    act(() => {
      result.current.applyChanges();
      expect(getLastPostedMessage()?.type).toBe("applyChanges");
      dispatchIncomingMessage("clipboardText", {
        ...(request?.payload as object),
        text: "not staged",
      });
      expect(
        result.current.commitMixedBatchEdits(
          [{ rowIdx: 0, column, newVal: "not staged" }],
          [],
        ),
      ).toEqual([
        { kind: "blocked", message: expect.stringMatching(/in progress/) },
      ]);
    });
    expect(screen.getByText(/A table operation is in progress/)).toBeTruthy();
    expect(result.current.pendingEdits.size).toBe(0);
    expect(result.current.newRows[0].value.value).toBe("A");
  });

  it.each([
    "single",
    "batch",
    "mixed",
  ] as const)("applies queued persisted reversion via %s", (kind) => {
    const { result } = setup();
    act(() => {
      result.current.commitCellEdit(0, column, "B", "A");
      const edit = { rowIdx: 0, column, newVal: "A", originalVal: "A" };
      if (kind === "single") result.current.commitCellEdit(0, column, "A", "A");
      if (kind === "batch") result.current.commitBatchCellEdits([edit]);
      if (kind === "mixed") result.current.commitMixedBatchEdits([], [edit]);
    });
    expect(result.current.pendingEdits.size).toBe(0);
    act(() => result.current.undoAction());
    expect(result.current.pendingEdits.get(0)?.get("value")).toBe("B");
  });

  it.each([
    "single",
    "batch",
  ] as const)("applies queued draft reversion via %s", (kind) => {
    const { result } = setup();
    act(() => result.current.startInsertRow());
    act(() => result.current.commitDraftCellEdit(0, column, "A"));
    act(() => {
      result.current.commitDraftCellEdit(0, column, "B");
      if (kind === "single") result.current.commitDraftCellEdit(0, column, "A");
      else
        result.current.commitMixedBatchEdits(
          [{ rowIdx: 0, column, newVal: "A" }],
          [],
        );
    });
    expect(result.current.newRows[0].value.value).toBe("A");
    act(() => result.current.undoAction());
    expect(result.current.newRows[0].value.value).toBe("B");
  });

  it("keeps mixed draft and persisted paste atomic across undo", () => {
    const { result } = setup();
    act(() => result.current.startInsertRow());
    act(() => result.current.commitDraftCellEdit(0, column, "A"));
    act(() => {
      result.current.commitDraftCellEdit(0, column, "B");
      result.current.commitCellEdit(0, column, "B", "A");
      result.current.commitMixedBatchEdits(
        [{ rowIdx: 0, column, newVal: "A" }],
        [{ rowIdx: 0, column, newVal: "A", originalVal: "A" }],
      );
    });
    expect(result.current.newRows[0].value.value).toBe("A");
    expect(result.current.pendingEdits.size).toBe(0);
    act(() => result.current.undoAction());
    expect(result.current.newRows[0].value.value).toBe("B");
    expect(result.current.pendingEdits.get(0)?.get("value")).toBe("B");
  });

  it("inserts new rows as they were added, and pasted lines as they were copied", () => {
    const { result } = setup();
    const { current: table } = result;
    const shown = () =>
      result.current.newRows.map(({ value }) => String(value.value));
    act(() => table.startInsertRow());
    act(() => result.current.commitDraftCellEdit(0, column, "parent"));
    act(() => result.current.startInsertRow());
    act(() => result.current.commitDraftCellEdit(0, column, "child"));
    act(() => result.current.startInsertRow());
    act(() => result.current.startInsertRow());
    act(() => {
      result.current.commitMixedBatchEdits(
        ["line 1", "line 2"].map((newVal, rowIdx) => ({
          rowIdx,
          column,
          newVal,
        })),
        [],
      );
    });
    act(() => result.current.startInsertRow());
    act(() => result.current.commitDraftCellEdit(0, column, "last"));
    act(() => result.current.undoAction());
    act(() => result.current.redoAction());
    expect(shown()).toEqual(["last", "line 1", "line 2", "child", "parent"]);

    const saved = serializeTableDraft(
      "table",
      { entries: [] },
      result.current.newRows,
    );
    const restored = parsePersistedTableDraft(
      JSON.parse(JSON.stringify(saved)),
      "table",
    );
    clearPostedMessages();
    act(() => result.current.applyChanges());
    const inserted = ["parent", "child", "line 1", "line 2", "last"];
    expect(getLastPostedMessage()).toMatchObject({
      payload: { insertValues: inserted.map((value) => ({ value })) },
    });
    expect(
      rowsInInsertOrder(restored?.newRows ?? []).map(
        ({ value }) => value.value,
      ),
    ).toEqual(inserted);
  });
});
