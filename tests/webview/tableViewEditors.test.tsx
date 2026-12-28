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
import { CELL_PREVIEW_LIMIT } from "../../src/webview/utils/cellPreview";
import {
  clearPostedMessages,
  columns,
  dispatchIncomingMessage,
  getBodyCell,
  getLastPostedMessage,
  initializeCommittedTableData,
  lastFetchPayload,
  noPkColumns,
  operatorVisibilityColumns,
  postedMessagesOfType,
  renderTableView,
  rows,
  structuredColumns,
  structuredRows,
} from "./tableViewTestKit";
import {
  dispatchIncomingMessage as dispatchRawIncomingMessage,
  expectNoAxeViolations,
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
  describe("R8 generated full-value inspection", () => {
    const longText = `${"Résumé 😀\ncomputed text\t".repeat(160)}END of generated text`;
    const rawJson = `{"counter":9007199254740993,"text":${JSON.stringify(longText)}}`;
    const formattedJson = `{\n  "counter": 9007199254740993,\n  "text": ${JSON.stringify(longText)}\n}`;
    const generatedColumns: ColumnTypeMeta[] = [
      ...columns,
      {
        ...structuredColumns[1],
        name: "computed_json",
        isComputed: true,
        computedExpression: "json_object('text', name)",
      },
      {
        ...columns[1],
        name: "generated_text",
        nullable: true,
        generatedKind: "stored",
      },
    ];
    const dataRows = [
      {
        id: 1,
        name: "Alice",
        computed_json: rawJson,
        generated_text: longText,
      },
    ];
    const cases = [
      { column: "computed_json", language: "json", value: formattedJson },
      { column: "generated_text", language: "plaintext", value: longText },
    ];

    for (const mode of ["writable"]) {
      for (const gesture of ["F2"]) {
        it.each(
          cases,
        )(`opens full $column read-only via ${gesture} in ${mode}`, async ({
          column,
          language,
          value,
        }) => {
          const user = userEvent.setup({ delay: null });
          await initializeCommittedTableData({
            columnDefs: generatedColumns,
            primaryKeyColumns: mode === "no-pk" ? [] : ["id"],
            dataRows,
            renderOverrides: {
              isView: mode === "readonly-view",
              connectionReadOnly: mode === "readonly-connection",
            },
          });
          const cell = getBodyCell(column);
          expect(cell.textContent?.length).toBeLessThanOrEqual(
            CELL_PREVIEW_LIMIT,
          );
          expect(cell.textContent).not.toContain("END of generated text");
          clearPostedMessages();
          if (gesture === "F2") {
            await user.click(cell);
            await user.keyboard("{F2}");
          } else {
            await user.dblClick(cell);
          }

          const dialog = screen.getByRole("dialog", {
            name: `Cell data: ${column}`,
          });
          const editor = within(dialog).getByLabelText(
            "Cell data",
          ) as HTMLTextAreaElement;
          expect(editor.readOnly).toBe(true);
          expect(editor.value).toBe(value);
          expect(
            within(dialog).getByTestId("monaco-language").textContent,
          ).toBe(language);
          expect(
            within(dialog).queryByRole("button", { name: "NULL" }),
          ).toBeNull();
          expect(
            within(dialog).queryByRole("button", { name: "DEF" }),
          ).toBeNull();
          expect(screen.queryByLabelText("Cell value")).toBeNull();
          fireEvent.change(editor, { target: { value: "forbidden mutation" } });
          expect(
            within(dialog).queryByRole("button", { name: "Apply" }),
          ).toBeNull();
          expect(
            within(dialog).queryByRole("button", { name: "Cancel" }),
          ).toBeNull();
          expect(dialog.textContent).not.toContain("Apply");
          await user.click(
            within(dialog).getByRole("button", { name: "Close" }),
          );
          expect(screen.queryByRole("dialog")).toBeNull();
          expect(
            screen.queryByRole("button", { name: "Apply Changes" }),
          ).toBeNull();
          expect(screen.queryByText(/unsaved changes/)).toBeNull();
          expect(getPostedMessages()).toEqual([]);

          await user.dblClick(getBodyCell(column));
          expect(
            (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
          ).toBe(value);
          await user.click(
            screen.getByRole("button", { name: "Close cell data" }),
          );
          expect(getPostedMessages()).toEqual([]);

          await user.click(getBodyCell(column));
          fireEvent.paste(window);
          if (mode === "writable") {
            const request = getLastPostedMessage();
            expect(request?.type).toBe("readClipboard");
            await act(async () =>
              dispatchIncomingMessage("clipboardText", {
                ...(request?.payload as object),
                text: "forbidden mutation",
              }),
            );
            expect(screen.getByText(/Paste failed/)).toBeTruthy();
          } else {
            expect(getPostedMessages()).toEqual([]);
          }
          expect(
            screen.queryByRole("button", { name: "Apply Changes" }),
          ).toBeNull();
          expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
          expect(postedMessagesOfType("insertRow")).toHaveLength(0);
          expect(postedMessagesOfType("deleteRows")).toHaveLength(0);
        });
      }
    }

    it.each(
      cases,
    )("blocks $column draft opening and paste, while inspection never enters the insert payload", async ({
      column,
    }) => {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData({
        columnDefs: generatedColumns,
        dataRows,
      });
      await user.dblClick(getBodyCell(column));
      await user.click(screen.getByRole("button", { name: "Close" }));
      await user.click(screen.getByRole("button", { name: "Add Row" }));
      const cell = getBodyCell(column);
      expect(Number(cell.dataset.row)).toBeLessThan(0);
      expect(cell.textContent).toBe("DEFAULT");
      await user.dblClick(cell);
      await user.click(cell);
      await user.keyboard("{F2}");
      expect(screen.queryByRole("dialog")).toBeNull();
      expect(screen.queryByLabelText("Cell value")).toBeNull();

      clearPostedMessages();
      fireEvent.paste(window);
      const request = getLastPostedMessage();
      expect(request?.type).toBe("readClipboard");
      await act(async () =>
        dispatchIncomingMessage("clipboardText", {
          ...(request?.payload as object),
          text: "forbidden mutation",
        }),
      );
      expect(screen.getByText(/Paste failed/)).toBeTruthy();
      expect(getBodyCell(column).textContent).toBe("DEFAULT");
      expect(postedMessagesOfType("applyChanges")).toHaveLength(0);
      await user.click(screen.getByRole("button", { name: "Apply Changes" }));
      expect(getLastPostedMessage()).toMatchObject({
        type: "applyChanges",
        payload: { updates: [], insertValues: [{}] },
      });
    });

    it.each([
      true,
    ])("keeps scalar generated inspection read-only (readonly connection: %s)", async (connectionReadOnly) => {
      const user = userEvent.setup({ delay: null });
      await initializeCommittedTableData({
        columnDefs: [
          ...columns,
          {
            ...columns[0],
            name: "computed_number",
            isPrimaryKey: false,
            isComputed: true,
            nullable: true,
          },
        ],
        dataRows: [{ id: 1, name: "Alice", computed_number: 1234 }],
        renderOverrides: { connectionReadOnly },
      });
      clearPostedMessages();
      await user.dblClick(getBodyCell("computed_number"));
      const editor = screen.getByLabelText("Cell value") as HTMLInputElement;
      expect(editor.readOnly).toBe(true);
      expect(editor.value).toBe("1234");
      expect(screen.queryByRole("button", { name: "NULL" })).toBeNull();
      fireEvent.change(editor, { target: { value: "9999" } });
      await user.keyboard("{Enter}");
      expect(getBodyCell("computed_number").textContent).toBe("1234");
      expect(
        screen.queryByRole("button", { name: "Apply Changes" }),
      ).toBeNull();
      expect(getPostedMessages()).toEqual([]);
    });
  });
  it.each([
    "persisted",
  ])("rejects paste into a virtual generated column in %s rows without staging it", async (rowKind) => {
    const user = userEvent.setup({ delay: null });
    const generatedColumn: ColumnTypeMeta = {
      name: "name_lower",
      type: "TEXT",
      nativeType: "TEXT",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      isComputed: true,
      computedExpression: "lower(name)",
      generatedKind: "virtual",
      isPersisted: false,
      category: "text",
      filterable: true,
      filterOperators: ["eq", "like"],
      valueSemantics: "plain",
    };
    await initializeCommittedTableData({
      columnDefs: [...columns, generatedColumn],
      dataRows: [{ id: 1, name: "Alice", name_lower: "alice" }],
    });
    if (rowKind === "draft") {
      await user.click(screen.getByRole("button", { name: "Add Row" }));
    }

    const cell = getBodyCell("name_lower");
    fireEvent.mouseDown(cell, { button: 0 });
    fireEvent.mouseUp(cell);
    clearPostedMessages();
    fireEvent.paste(window);
    const request = getLastPostedMessage();
    expect(request?.type).toBe("readClipboard");

    await act(async () =>
      dispatchIncomingMessage("clipboardText", {
        ...(request?.payload as object),
        text: "overwritten",
      }),
    );

    expect(screen.getByText(/Paste failed/)).toBeTruthy();
    expect(getBodyCell("name_lower").textContent).toContain(
      rowKind === "draft" ? "DEFAULT" : "alice",
    );
    if (rowKind === "persisted") {
      expect(
        screen.queryByRole("button", { name: "Apply Changes" }),
      ).toBeNull();
    } else {
      await user.click(screen.getByRole("button", { name: "Apply Changes" }));
      expect(getLastPostedMessage()).toMatchObject({
        type: "applyChanges",
        payload: { insertValues: [{}] },
      });
    }
  });
  it.each([
    // The paste covers name and score of row 1.
    [
      "another cell",
      1,
      "27",
      { 1: { name: "Eve", score: "5" }, 2: { score: "27" } },
    ],
    ["a pasted cell", 0, "27", { 1: { name: "Eve", score: "27" } }],
    [
      "a pasted cell without typing",
      0,
      null,
      { 1: { name: "Eve", score: "5" } },
    ],
  ])("keeps what was typed in %s while a paste waited for the clipboard", async (_, row, typed, changes) => {
    const user = userEvent.setup({ delay: null });
    const score: ColumnTypeMeta = {
      ...columns[0],
      name: "score",
      isPrimaryKey: false,
      primaryKeyOrdinal: undefined,
    };
    await initializeCommittedTableData({
      columnDefs: [...columns, score],
      dataRows: rows.map((data) => ({ ...data, score: 10 })),
    });
    await user.click(getBodyCell("name"));
    fireEvent.paste(window);
    const request = getLastPostedMessage();
    expect(request?.type).toBe("readClipboard");
    await user.dblClick(getBodyCell("score", row));
    const editor = () => screen.queryByLabelText("Cell value");
    if (typed !== null)
      fireEvent.input(editor() as HTMLElement, { target: { value: typed } });
    act(() =>
      dispatchIncomingMessage("clipboardText", {
        ...(request?.payload as object),
        text: "Eve\t5",
      }),
    );
    expect(getBodyCell("name").textContent).toBe("Eve");
    if (typed === null) expect(editor()).toBeNull();
    else {
      expect(document.activeElement).toBe(editor());
      fireEvent.keyDown(editor() as HTMLElement, { key: "Enter" });
      expect(getBodyCell("score", row).textContent).toBe(typed);
      // The typed value came last, so it is undone first.
      await user.click(screen.getByRole("button", { name: "Undo" }));
      expect(getBodyCell("name").textContent).toBe("Eve");
      expect(getBodyCell("score", row).textContent).toBe(row ? "10" : "5");
      await user.click(screen.getByRole("button", { name: "Redo" }));
    }
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    const { updates } = getLastPostedMessage()?.payload as {
      updates: { primaryKeys: { id: number }; changes: object }[];
    };
    expect(
      Object.fromEntries(
        updates.map(({ primaryKeys, changes }) => [primaryKeys.id, changes]),
      ),
    ).toEqual(changes);
  });
  it.each([
    "existing",
    "new",
  ])("does not paste over a cell of an %s row that was edited after the paste was asked for", async (kind) => {
    const user = userEvent.setup({ delay: null });
    const score: ColumnTypeMeta = {
      ...columns[0],
      name: "score",
      isPrimaryKey: false,
      primaryKeyOrdinal: undefined,
    };
    await initializeCommittedTableData({
      columnDefs: [...columns, score],
      dataRows: rows.map((data) => ({ ...data, score: 10 })),
    });
    if (kind === "new")
      await user.click(screen.getByRole("button", { name: "Add Row" }));
    const values = () =>
      ["name", "score"].map((name) => getBodyCell(name).textContent);
    const before = values();
    const pasteLate = async (typed: string, text: string) => {
      await user.click(getBodyCell("name"));
      fireEvent.paste(window);
      const request = getLastPostedMessage();
      expect(request?.type).toBe("readClipboard");
      await user.dblClick(getBodyCell("score"));
      const editor = screen.getByLabelText("Cell value");
      fireEvent.input(editor, { target: { value: typed } });
      fireEvent.keyDown(editor, { key: "Enter" });
      act(() =>
        dispatchIncomingMessage("clipboardText", {
          ...(request?.payload as object),
          text,
        }),
      );
    };
    await pasteLate("27", "Eve\t5");
    expect(values()).toEqual(["Eve", "27"]);
    expect(screen.getByText(/1 cell .*kept its newer value/)).toBeTruthy();
    expect(screen.queryByText(/Paste failed/)).toBeNull();
    // An older value of the cell is no newer edit.
    await pasteLate("27", "Ann\t6");
    expect(values()).toEqual(["Ann", "6"]);
    expect(screen.queryByText(/newer value/)).toBeNull();
    // The paste is undone first, and leaves the typed value alone.
    await user.click(screen.getByRole("button", { name: "Undo" }));
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(values()).toEqual([before[0], "27"]);
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(values()).toEqual(before);
  });
  it("uses view-style readonly behavior for readonly connections", async () => {
    renderTableView({ connectionReadOnly: true });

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

    expect(screen.queryByRole("button", { name: "Add Row" })).toBeNull();
    expect(screen.queryByRole("button", { name: /^Delete \(/ })).toBeNull();
    expect(screen.queryByLabelText("Select all rows")).toBeNull();
    expect(screen.queryByLabelText("Select row 1")).toBeNull();

    const aliceCell = screen.getByText("Alice").closest("td");
    if (!(aliceCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected readonly cell");
    }

    fireEvent.doubleClick(aliceCell);

    const editInput = screen.getByLabelText("Cell data");
    expect((editInput as HTMLTextAreaElement).readOnly).toBe(true);
    expect(screen.queryByRole("button", { name: "NULL" })).toBeNull();
  });
  it("applies readonly state from a later tableInit payload", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
      connectionReadOnly: false,
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({
          page: 1,
          pageSize: 25,
        }),
      });
    });

    const fetchPayload = lastFetchPayload();

    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: fetchPayload.fetchId,
        rows,
        totalCount: rows.length,
      });
    });

    await waitFor(() => {
      expect(screen.getByRole("button", { name: "Add Row" })).toBeTruthy();
    });

    clearPostedMessages();

    dispatchIncomingMessage("tableInit", {
      columns,
      primaryKeyColumns: ["id"],
      connectionReadOnly: true,
    });

    await act(async () => {
      await Promise.resolve();
    });

    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);

    await waitFor(() => {
      expect(screen.queryByRole("button", { name: "Add Row" })).toBeNull();
    });
  });
  it("opens structured JSON cells in the large modal and marks persisted edits as pending on apply", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData({
      columnDefs: structuredColumns,
      primaryKeyColumns: ["id"],
      dataRows: structuredRows,
    });

    clearPostedMessages();

    await user.dblClick(getBodyCell("payload"));

    const dialog = screen.getByRole("dialog");
    expect(screen.getByText("Cell data: payload")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("json");

    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: {
        value:
          '{\n  "name": "Alice",\n  "meta": {\n    "active": false\n  }\n}',
      },
    });

    await user.click(within(dialog).getByRole("button", { name: "Apply" }));

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(getBodyCell("payload").style.background).toContain(
      "rgba(200, 150, 0, 0.23)",
    );
    expect(getPostedMessages()).toEqual([
      { type: "unsavedChangesState", payload: { hasUnsavedChanges: true } },
    ]);
  });
  it("discards modal-only structured cell edits on cancel", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData({
      columnDefs: structuredColumns,
      primaryKeyColumns: ["id"],
      dataRows: structuredRows,
    });

    await user.dblClick(getBodyCell("payload"));

    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: '{\n  "name": "Changed"\n}' },
    });

    await user.click(screen.getByRole("button", { name: "Cancel" }));

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();

    await user.dblClick(getBodyCell("payload"));

    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe('{\n  "name": "Alice",\n  "meta": {\n    "active": true\n  }\n}');
  });
  it("supports nullable structured cells through the modal NULL action", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData({
      columnDefs: structuredColumns,
      primaryKeyColumns: ["id"],
      dataRows: structuredRows,
    });

    clearPostedMessages();

    await user.dblClick(getBodyCell("payload"));
    await user.click(screen.getByRole("button", { name: "NULL" }));

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(getBodyCell("payload").style.background).toContain(
      "rgba(200, 150, 0, 0.23)",
    );

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        updates: [
          {
            primaryKeys: { id: 1 },
            changes: { payload: null },
            originalValues: {
              payload: '{"name":"Alice","meta":{"active":true}}',
            },
          },
        ],
      },
    });
  });
  it.each([
    "text",
  ] as const)("opens persisted and draft %s cells with F2 using current values", async (category) => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData({
      columnDefs: [columns[0], { ...columns[1], category }],
    });

    await user.click(getBodyCell("name"));
    await user.keyboard("{F2}");
    expect(screen.getByTestId("monaco-language").textContent).toBe("plaintext");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe("Alice");
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "pending\ntext" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.click(getBodyCell("name"));
    await user.keyboard("{F2}");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe("pending\ntext");
    fireEvent.keyDown(screen.getByLabelText("Cell data"), { key: "Escape" });

    await user.click(screen.getByRole("button", { name: "Add Row" }));
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    const draftCell = getBodyCell("name", 1);
    expect(Number(draftCell.dataset.row)).toBeLessThan(0);
    await user.click(draftCell);
    await user.keyboard("{F2}");
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "draft text" },
    });
    await user.keyboard("{Enter}");
    await user.click(getBodyCell("name", 1));
    await user.keyboard("{F2}");
    expect(screen.getByTestId("monaco-language").textContent).toBe("plaintext");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe("draft text");
    await user.click(screen.getByRole("button", { name: "NULL" }));
    await user.click(getBodyCell("name", 1));
    await user.keyboard("{F2}");
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(screen.getByLabelText("Cell value")).toBeTruthy();
  });
  it("opens multiline text columns in the plaintext dialog and preserves line breaks", async () => {
    const user = userEvent.setup({ delay: null });
    const multilineText = "first line\r\nsecond line";

    await initializeCommittedTableData({
      dataRows: [{ id: 1, name: multilineText }],
    });

    const textCell = getBodyCell("name");
    expect(textCell.textContent).toBe("first line↵second line");

    await user.dblClick(textCell);

    expect(screen.getByRole("dialog")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("plaintext");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe(multilineText.replace(/\r\n/g, "\n"));

    const editedText = "\nupdated first line\nupdated second line\n";
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: editedText },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));
    await user.dblClick(getBodyCell("name"));

    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe(editedText);
  });
  it("opens structured draft array cells in the large modal and reuses existing insert commit flow", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData({
      columnDefs: structuredColumns,
      primaryKeyColumns: ["id"],
      dataRows: structuredRows,
    });

    await user.click(screen.getByRole("button", { name: "Add Row" }));
    await user.dblClick(getBodyCell("tags"));

    expect(screen.getByTestId("monaco-language").textContent).toBe("json");

    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: '[\n  "one",\n  "two"\n]' },
    });

    await user.click(screen.getByRole("button", { name: "Apply" }));

    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        updates: [],
        insertValues: [
          {
            tags: '[\n  "one",\n  "two"\n]',
          },
        ],
      },
    });
  });
  it("opens xml-like structured cells in readonly mode without posting mutations", async () => {
    const user = userEvent.setup({ delay: null });

    await initializeCommittedTableData({
      columnDefs: structuredColumns,
      primaryKeyColumns: ["id"],
      dataRows: structuredRows,
      renderOverrides: { connectionReadOnly: true },
    });

    clearPostedMessages();

    await user.dblClick(getBodyCell("xml_doc"));

    expect(screen.getByText("Cell data: xml_doc")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("xml");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
    expect(screen.queryByRole("button", { name: "Null" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Apply" })).toBeNull();

    await user.click(screen.getByRole("button", { name: "Close" }));

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
    expect(getPostedMessages()).toEqual([]);
  });
  it("requests delete preview with selected primary keys", async () => {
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
      expect(screen.getByLabelText("Select row 1")).toBeTruthy();
    });

    await waitFor(() => {
      expect(screen.getByText("2 rows total")).toBeTruthy();
    });

    await expectNoAxeViolations(document.body);

    await user.click(screen.getByLabelText("Select row 1"));

    await waitFor(() => {
      expect(screen.getByRole("button", { name: "Delete (1)" })).toBeTruthy();
    });

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Delete (1)" }));

    expect(getLastPostedMessage()).toEqual({
      type: "deleteRows",
      payload: { primaryKeysList: [{ id: 1 }] },
    });

    await act(async () => {
      dispatchIncomingMessage("tableMutationPreview", {
        previewToken: "delete-preview-1",
        kind: "deleteRows",
        title: "Apply changes to users",
        text: "delete from users where id = 1;",
        contentType: "application/sql",
        sql: "delete from users where id = 1;",
        statementCount: 1,
      });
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
      payload: { previewToken: "delete-preview-1" },
    });
  });
  it("keeps a double click on the dialog or page where it began", async () => {
    // The browser counts presses at one place, also when a dialog closes or
    // opens between them: the second one has detail 2 on another element.
    const press = (target: Element, detail: 1 | 2) => {
      fireEvent.mouseDown(target, { detail });
      fireEvent.mouseUp(target, { detail });
      fireEvent.click(target, { detail });
      if (detail === 2) fireEvent.doubleClick(target, { detail });
    };
    const inDialog = (name: string) =>
      within(screen.getByRole("dialog")).getByRole("button", { name });
    await initializeCommittedTableData();
    const name = () => getBodyCell("name");
    // A normal double click opens the cell, also right after a dialog closed.
    for (const button of ["Close cell data", "Cancel", "Apply"]) {
      press(name(), 1);
      press(name(), 2);
      fireEvent.change(screen.getByLabelText("Cell data"), {
        target: { value: "typed" },
      });
      press(inDialog(button), 1);
      press(name(), 2);
      expect(screen.queryByRole("dialog")).toBeNull();
    }

    // The first press asks for the review, the second lands on its button.
    const preview = () =>
      dispatchIncomingMessage("tableMutationPreview", {
        previewToken: "double-click",
        kind: "applyChanges",
        title: "Apply changes to users",
        text: "UPDATE users",
        contentType: "application/sql",
        sql: "UPDATE users",
        statementCount: 1,
      });
    press(screen.getByRole("button", { name: "Apply Changes" }), 1);
    act(preview);
    press(inDialog("Apply Changes"), 2);
    expect(postedMessagesOfType("confirmMutationPreview")).toEqual([]);
    press(inDialog("Apply Changes"), 1);
    press(name(), 2);
    expect(postedMessagesOfType("confirmMutationPreview")).toHaveLength(1);
    expect(screen.queryByRole("dialog")).toBeNull();
  });
  it("sends MongoDB _id types from the selected rows, not the sampled column type", async () => {
    const user = userEvent.setup({ delay: null });
    renderTableView({ mongoRowIdentity: true });
    const mongoColumns = [
      {
        ...columns[0],
        name: "_id",
        nativeType: "objectId",
        isPrimaryKey: true,
      },
    ];
    dispatchIncomingMessage("tableInit", {
      columns: mongoColumns,
      primaryKeyColumns: ["_id"],
    });
    await waitFor(() =>
      expect(postedMessagesOfType("fetchPage")).toHaveLength(1),
    );
    const fetch = lastFetchPayload();
    const id = "507f1f77bcf86cd799439011";
    await act(async () => {
      dispatchIncomingMessage("tableData", {
        fetchId: fetch.fetchId,
        rows: [{ _id: id }, { _id: id }],
        mongoIdTypes: ["objectId", "string"],
        totalCount: 2,
      });
    });
    await user.click(screen.getByLabelText("Select row 2"));
    await user.click(screen.getByRole("button", { name: "Delete (1)" }));
    expect(getLastPostedMessage()).toEqual({
      type: "deleteRows",
      payload: {
        primaryKeysList: [
          { _id: { $rapidbMongoId: { type: "string", value: id } } },
        ],
      },
    });
  });
  it("cancels delete preview and allows sending delete request again", async () => {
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

    await user.click(screen.getByLabelText("Select row 1"));

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Delete (1)" }));

    expect(getLastPostedMessage()).toEqual({
      type: "deleteRows",
      payload: { primaryKeysList: [{ id: 1 }] },
    });

    dispatchIncomingMessage("tableMutationPreview", {
      previewToken: "delete-preview-cancel",
      kind: "deleteRows",
      title: "Apply changes to users",
      text: "delete from users where id = 1;",
      contentType: "application/sql",
      sql: "delete from users where id = 1;",
      statementCount: 1,
    });

    await waitFor(() => {
      expect(screen.getByRole("dialog")).toBeTruthy();
    });
    expect(screen.getByText("Waiting for confirmation…")).toBeTruthy();
    expect(screen.queryByText("Deleting…")).toBeNull();

    const dialog = screen.getByRole("dialog");
    await user.click(within(dialog).getByRole("button", { name: "Cancel" }));

    expect(getLastPostedMessage()).toEqual({
      type: "cancelMutationPreview",
      payload: { previewToken: "delete-preview-cancel" },
    });

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Delete (1)" }));

    expect(getLastPostedMessage()).toEqual({
      type: "deleteRows",
      payload: { primaryKeysList: [{ id: 1 }] },
    });
  });
  it("preserves draft undo and redo across no-op commits without conflating DEFAULT, NULL or empty", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.click(screen.getByRole("button", { name: "Add Row" }));
    const draft = () => getBodyCell("id", 0);
    fireEvent.doubleClick(draft());
    await user.click(screen.getByRole("button", { name: "DEF" }));
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(screen.queryByText("DEFAULT")).toBeNull();
    fireEvent.keyDown(document.body, {
      key: "z",
      code: "KeyZ",
      ctrlKey: true,
      metaKey: true,
      shiftKey: true,
    });
    expect(draft().textContent).toContain("DEFAULT");

    fireEvent.doubleClick(draft());
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "42" },
    });
    fireEvent.blur(screen.getByLabelText("Cell value"));
    fireEvent.doubleClick(draft());
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "43" },
    });
    fireEvent.keyDown(screen.getByLabelText("Cell value"), { key: "Enter" });
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(draft().textContent).toBe("42");
    fireEvent.doubleClick(draft());
    fireEvent.blur(screen.getByLabelText("Cell value"));
    expect(
      (screen.getByRole("button", { name: "Redo" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false);
    await user.click(screen.getByRole("button", { name: "Redo" }));
    expect(draft().textContent).toBe("43");
    await user.click(screen.getByRole("button", { name: "Undo" }));
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(draft().textContent).toContain("DEFAULT");

    fireEvent.doubleClick(getBodyCell("name", 0));
    await user.click(screen.getByRole("button", { name: "NULL" }));
    expect(getBodyCell("name", 0).textContent).toBe("NULL");
    fireEvent.doubleClick(getBodyCell("name", 0));
    await user.click(screen.getByRole("button", { name: "NULL" }));
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(getBodyCell("name", 0).textContent).toContain("DEFAULT");
    await user.click(screen.getByRole("button", { name: "Redo" }));
    fireEvent.doubleClick(getBodyCell("name", 0));
    fireEvent.keyDown(screen.getByLabelText("Cell value"), { key: "Enter" });
    expect(getBodyCell("name", 0).textContent).toBe("NULL");
    await user.click(screen.getByRole("button", { name: "Undo" }));
    expect(getBodyCell("name", 0).textContent).toContain("DEFAULT");
  });
  it("supports insert with all DEFAULT fields and explicit draft edits", async () => {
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

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Add Row" }));

    expect(
      (screen.getByRole("button", { name: "Add Row" }) as HTMLButtonElement)
        .disabled,
    ).toBe(false);

    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false);

    const table = screen.getByRole("table");
    const bodyRows = Array.from(table.querySelectorAll("tbody > tr"));
    expect(bodyRows[0]?.textContent ?? "").not.toContain("Alice");
    expect(bodyRows[1]?.textContent ?? "").toContain("Alice");
    expect(bodyRows[2]?.textContent ?? "").toContain("Bob");

    expect(screen.queryByLabelText(/Include .* in insert/i)).toBeNull();

    const tableEl = screen.getByRole("table");
    const headerCells = Array.from(
      tableEl.querySelectorAll("thead tr:first-child th"),
    );
    const nameColumnIndex = headerCells.findIndex((cell) =>
      (cell.textContent ?? "").includes("name"),
    );
    if (nameColumnIndex < 0) {
      throw new Error("Expected name column header");
    }

    const draftRow = tableEl.querySelector("tbody tr");
    const nameCell = draftRow?.querySelectorAll("td")[nameColumnIndex] ?? null;
    if (!(nameCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected inline draft cell");
    }

    expect(nameCell.textContent ?? "").toContain("DEFAULT");

    expect(nameCell.style.background).toContain("rgba(200, 150, 0, 0.23)");

    fireEvent.doubleClick(nameCell);

    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false);

    expect(screen.getByLabelText("Cell value")).toBeTruthy();
    expect(
      (screen.getByLabelText("Cell value") as HTMLInputElement).placeholder,
    ).toBe("");
    expect(screen.getByRole("button", { name: "DEF" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "NULL" })).toBeTruthy();

    fireEvent.keyDown(screen.getByLabelText("Cell value"), { key: "Enter" });
    expect(screen.queryByLabelText("Cell value")).toBeNull();
    expect(nameCell.textContent ?? "").toContain("DEFAULT");

    fireEvent.doubleClick(nameCell);
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "x" },
    });
    fireEvent.change(screen.getByLabelText("Cell value"), {
      target: { value: "" },
    });
    fireEvent.keyDown(screen.getByLabelText("Cell value"), { key: "Enter" });

    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false);

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: { updates: [], insertValues: [{ name: "" }] },
    });

    await act(async () => {
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: "Insert failed",
      });
    });

    await waitFor(() => {
      expect(
        screen.getByRole("button", { name: "Apply Changes" }),
      ).toBeTruthy();
    });

    clearPostedMessages();

    fireEvent.doubleClick(nameCell);
    await user.click(screen.getByRole("button", { name: "DEF" }));

    expect(
      (
        screen.getByRole("button", {
          name: "Apply Changes",
        }) as HTMLButtonElement
      ).disabled,
    ).toBe(false);

    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: { updates: [], insertValues: [{}] },
    });

    await act(async () => {
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: "Insert failed",
      });
    });

    await waitFor(() => {
      expect(
        screen.getByRole("button", { name: "Apply Changes" }),
      ).toBeTruthy();
    });

    clearPostedMessages();

    fireEvent.doubleClick(nameCell);
    await user.click(screen.getByRole("button", { name: "NULL" }));
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: { updates: [], insertValues: [{ name: null }] },
    });
  });
  it("restores normal toolbar state after reverting inline insert mode", async () => {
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

    await user.click(screen.getByRole("button", { name: "Add Row" }));
    await user.click(screen.getByRole("button", { name: "Revert All" }));

    expect(screen.getByRole("button", { name: "Add Row" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();

    const table = screen.getByRole("table");
    const bodyRows = Array.from(table.querySelectorAll("tbody > tr"));
    expect(bodyRows[0]?.textContent ?? "").toContain("Alice");
  });
  it("exits inline insert mode safely when a new table schema is initialized", async () => {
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

    await user.click(screen.getByRole("button", { name: "Add Row" }));
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();

    dispatchIncomingMessage("tableInit", {
      columns: noPkColumns,
      primaryKeyColumns: [],
    });

    await waitFor(() => {
      expect(screen.getByRole("button", { name: "Add Row" })).toBeTruthy();
    });

    expect(screen.queryByRole("button", { name: "Apply Changes" })).toBeNull();
  });
  it.each([
    "update",
  ])("retains mixed pending edits and draft after %s prevalidation failure", async (failedKind) => {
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

    const aliceCell = screen.getByText("Alice").closest("td");
    if (!(aliceCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected Alice cell to be rendered");
    }

    fireEvent.doubleClick(aliceCell);
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alicia" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));

    await user.click(screen.getByRole("button", { name: "Add Row" }));

    expect(screen.getByText(/2 rows with unsaved changes/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Insert Row" })).toBeNull();

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        insertValues: [{}],
        updates: [
          {
            primaryKeys: { id: 1 },
            changes: { name: "Alicia" },
            originalValues: { name: "Alice" },
          },
        ],
      },
    });
    const request = getLastPostedMessage();
    const error = 'Column "name" cannot persist the requested value exactly.';
    const operationId = (
      getRawLastPostedMessage()?.payload as { operationId: string }
    ).operationId;
    const result = {
      operationId,
      success: false,
      error,
      insertApplied: false,
      rowOutcomes: [
        {
          rowIndex: 0,
          success: false,
          status: failedKind === "update" ? "prevalidation_failed" : "skipped",
          columns: failedKind === "update" ? ["name"] : undefined,
          message: error,
        },
      ],
      insertRowOutcomes: [
        {
          rowIndex: 0,
          success: false,
          status: failedKind === "insert" ? "prevalidation_failed" : "skipped",
          message: error,
        },
      ],
    };
    await act(async () => {
      dispatchRawIncomingMessage("applyResult", result);
      dispatchRawIncomingMessage("applyResult", result);
    });
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);
    expect(screen.queryByText(/write outcome is unknown/i)).toBeNull();
    expect(
      screen
        .getByRole("button", { name: "Apply Changes" })
        .hasAttribute("disabled"),
    ).toBe(false);
    expect(screen.getByText("Alicia")).toBeTruthy();
    expect(screen.getAllByText(/^DEFAULT$/).length).toBeGreaterThan(0);
    expect(screen.getByText(error)).toBeTruthy();
    expect(screen.queryByRole("dialog")).toBeNull();
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()).toEqual(request);
  });
  it("clears a committed draft once on duplicate correlated results and retries only failed updates", async () => {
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

    const aliceCell = screen.getByText("Alice").closest("td");
    if (!(aliceCell instanceof HTMLTableCellElement)) {
      throw new Error("Expected Alice cell to be rendered");
    }

    fireEvent.doubleClick(aliceCell);
    fireEvent.change(screen.getByLabelText("Cell data"), {
      target: { value: "Alicia" },
    });
    await user.click(screen.getByRole("button", { name: "Apply" }));

    await user.click(screen.getByRole("button", { name: "Add Row" }));

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "applyChanges",
      payload: {
        insertValues: [{}],
        updates: [
          {
            primaryKeys: { id: 1 },
            changes: { name: "Alicia" },
            originalValues: { name: "Alice" },
          },
        ],
      },
    });

    const operationId = (
      getRawLastPostedMessage()?.payload as { operationId: string }
    ).operationId;
    const result = {
      operationId,
      success: false,
      error: "Update failed",
      insertApplied: true,
      changesPossible: true,
      outcomeUnknown: false,
      rowOutcomes: [{ rowIndex: 0, success: false, status: "not_applied" }],
      insertRowOutcomes: [{ rowIndex: 0, success: true, status: "applied" }],
    };
    await act(async () => {
      dispatchRawIncomingMessage("applyResult", result);
      dispatchRawIncomingMessage("applyResult", result);
    });

    await waitFor(() => {
      expect(getLastPostedMessage()).toEqual({
        type: "fetchPage",
        payload: expect.objectContaining({ page: 1, pageSize: 25 }),
      });
    });

    expect(screen.queryByText(/^DEFAULT$/)).toBeNull();
    expect(
      screen.getByText(/Insert was applied, but update changes were not/),
    ).toBeTruthy();
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Revert All" })).toBeTruthy();
    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    expect(screen.queryByText(/write outcome is unknown/i)).toBeNull();
    await act(async () =>
      dispatchIncomingMessage("tableData", {
        fetchId: lastFetchPayload().fetchId,
        rows: [...rows, { id: 3, name: "Inserted default" }],
        totalCount: 3,
      }),
    );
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
    const retryOperationId = (
      getRawLastPostedMessage()?.payload as { operationId: string }
    ).operationId;
    expect(retryOperationId).not.toBe(operationId);
    await act(async () => dispatchRawIncomingMessage("applyResult", result));
    expect(postedMessagesOfType("fetchPage")).toHaveLength(0);
    expect(screen.getByRole("button", { name: "Applying…" })).toBeTruthy();
  });
  it("reconciles a possibly applied draft insert without claiming it succeeded", async () => {
    const user = userEvent.setup({ delay: null });
    await initializeCommittedTableData();
    await user.click(screen.getByRole("button", { name: "Add Row" }));

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(getLastPostedMessage()?.type).toBe("applyChanges");

    await act(async () =>
      dispatchIncomingMessage("applyResult", {
        success: false,
        error: "Driver lost the acknowledgement after the insert.",
        changesPossible: true,
        outcomeUnknown: true,
      }),
    );

    expect(postedMessagesOfType("fetchPage")).toHaveLength(1);
    expect(screen.getAllByText(/^DEFAULT$/).length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Apply Changes" })).toBeTruthy();
    expect(screen.getByText(/write outcome is unknown/i)).toBeTruthy();
    expect(screen.queryByText(/Insert was applied/)).toBeNull();
  });
  it("renders filter operator menus according to column filter policy payload", async () => {
    renderTableView();

    dispatchIncomingMessage("tableInit", {
      columns: operatorVisibilityColumns,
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
        rows: [],
        totalCount: 0,
      });
    });

    await waitFor(() => {
      expect(
        screen.getByRole("button", { name: "tags filter operator" }),
      ).toBeTruthy();
    });

    fireEvent.click(
      screen.getByRole("button", { name: "tags filter operator" }),
    );

    const tagsMenu = screen.getByRole("menu", {
      name: "tags filter operators",
    });
    expect(
      within(tagsMenu).getByRole("menuitemradio", { name: /Equals/i }),
    ).toBeTruthy();
    expect(
      within(tagsMenu).getByRole("menuitemradio", { name: /In list/i }),
    ).toBeTruthy();
    expect(
      within(tagsMenu).getByRole("menuitemradio", { name: /Is NULL/i }),
    ).toBeTruthy();
    expect(
      within(tagsMenu).getByRole("menuitemradio", { name: /Is NOT NULL/i }),
    ).toBeTruthy();
    expect(
      within(tagsMenu).queryByRole("menuitemradio", { name: /Greater than/i }),
    ).toBeNull();

    fireEvent.click(
      screen.getByRole("button", { name: "title filter operator" }),
    );

    const titleMenu = screen.getByRole("menu", {
      name: "title filter operators",
    });
    expect(
      within(titleMenu).getByRole("menuitemradio", { name: /Equals/i }),
    ).toBeTruthy();
    expect(
      within(titleMenu).getByRole("menuitemradio", { name: /Contains/i }),
    ).toBeTruthy();
    expect(
      within(titleMenu).queryByRole("menuitemradio", { name: /Is NULL/i }),
    ).toBeNull();
    expect(
      within(titleMenu).queryByRole("menuitemradio", {
        name: /Is NOT NULL/i,
      }),
    ).toBeNull();

    fireEvent.click(
      screen.getByRole("button", { name: "geom filter operator" }),
    );

    const geomMenu = screen.getByRole("menu", {
      name: "geom filter operators",
    });
    expect(
      within(geomMenu).getByRole("menuitemradio", { name: /Is NULL/i }),
    ).toBeTruthy();
    expect(
      within(geomMenu).getByRole("menuitemradio", { name: /Is NOT NULL/i }),
    ).toBeTruthy();
    expect(
      within(geomMenu).queryByRole("menuitemradio", { name: /Equals/i }),
    ).toBeNull();

    const geomFilterInput = screen.getByLabelText("geom filter value");
    expect((geomFilterInput as HTMLInputElement).disabled).toBe(true);
  });
  it("renders fatal table errors", async () => {
    renderTableView();

    dispatchIncomingMessage("tableError", { error: "Database offline" });

    await waitFor(() => {
      expect(screen.getByText("Database offline")).toBeTruthy();
    });
  });
});
