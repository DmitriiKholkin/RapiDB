import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { createRef, useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { LargeMonacoDialog } from "../../src/webview/components/LargeMonacoDialog";
import {
  MonacoEditor,
  type MonacoEditorHandle,
} from "../../src/webview/components/MonacoEditor";
import {
  createMonacoEditorChunk,
  monacoEditorChunk,
} from "../../src/webview/components/monacoEditorChunk";
import type { StructuredCellDialogState } from "../../src/webview/components/table/structuredCellDialog";
import { TableDialogs } from "../../src/webview/components/table/TableDialogs";
import { lazyChunk } from "../../src/webview/utils/lazyChunk";
import {
  __resetMockMonacoState,
  __setMockSelectionText,
  editor as mockEditor,
  Selection,
} from "../mocks/monaco-editor";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  getPostedMessages,
} from "./testUtils";

afterEach(() => {
  __resetMockMonacoState();
  clearPostedMessages();
  vi.restoreAllMocks();
});

type MockEditorInstance = ReturnType<typeof mockEditor.create>;

function spyOnEditorInstance(
  extend: (instance: MockEditorInstance) => void,
): () => MockEditorInstance {
  const create = mockEditor.create;
  const spy = vi.spyOn(mockEditor, "create").mockImplementation((...args) => {
    const instance = create(...args);
    extend(instance);
    return instance;
  });
  return () => spy.mock.results[0].value;
}

function clipboardMessages() {
  return getPostedMessages().filter(
    (message) =>
      message.type === "writeClipboard" || message.type === "readClipboard",
  );
}

// The editor chunk resolves or fails only when the test says so.
async function deferEditorChunk() {
  const editor = await import("../../src/webview/components/MonacoEditor");
  const attempts: {
    resolve: (module: typeof editor) => void;
    reject: (error: Error) => void;
  }[] = [];
  const load = vi.fn(
    () =>
      new Promise<typeof editor>((resolve, reject) => {
        attempts.push({ resolve, reject });
      }),
  );
  const chunk = lazyChunk(load);
  vi.spyOn(monacoEditorChunk, "load").mockImplementation(chunk.load);
  vi.spyOn(monacoEditorChunk, "loaded").mockImplementation(chunk.loaded);
  return {
    load,
    resolve: () => act(async () => attempts.at(-1)?.resolve(editor)),
    reject: () =>
      act(async () => attempts.at(-1)?.reject(new Error("offline"))),
  };
}

function dialogButtons() {
  return within(screen.getByRole("dialog"))
    .getAllByRole("button")
    .map(
      (button) =>
        `${button.textContent}${button.matches(":disabled") ? " (disabled)" : ""}`,
    );
}

function CellDialog(props: { onCancel?: () => void; onConfirm?: () => void }) {
  return (
    <LargeMonacoDialog
      title="Cell data"
      description="notes"
      ariaLabel="Cell value"
      language="plaintext"
      initialValue="staged"
      confirmLabel="Apply"
      focusEditorOnOpen
      extraActions={<button type="button">NULL</button>}
      onCancel={props.onCancel ?? vi.fn()}
      onConfirm={props.onConfirm ?? vi.fn()}
    />
  );
}

const notesCell: StructuredCellDialogState = {
  rowKind: "persisted",
  rowIdx: 0,
  column: {
    name: "notes",
    type: "text",
    category: "text",
    nativeType: "text",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    filterOperators: [],
    valueSemantics: "plain",
  },
  title: "Cell data: notes",
  description: "Text data in notes.",
  language: "plaintext",
  initialText: "note 4",
  draftText: "note 4",
  originalValue: "note 4",
  nullable: true,
  readOnly: false,
  initialIsNull: false,
  isNull: false,
};

// The table's cell dialog, whose state follows the typing only when the test
// calls `render`, as on a busy machine.
function renderCellDialog(initial = notesCell) {
  const noop = vi.fn();
  let setCell: (cell: StructuredCellDialogState) => void = noop;
  let cell = initial;
  const typed: string[] = [];
  function Table() {
    const [dialog, setDialog] = useState(initial);
    setCell = setDialog;
    return (
      <TableDialogs
        exportChoice={null}
        mutationPreview={null}
        structuredCellDialog={dialog}
        rowsLength={1}
        totalCount={1}
        onCancelExport={noop}
        onCancelMutationPreview={noop}
        onCancelStructuredCellDialog={noop}
        onChangeStructuredCellDialog={(value) => typed.push(value)}
        onConfirmMutationPreview={noop}
        onConfirmStructuredCellDialog={noop}
        onExportAll={noop}
        onExportVisible={noop}
        onSetStructuredCellDialogNull={noop}
        onSetStructuredCellDialogDefault={noop}
      />
    );
  }
  render(<Table />);
  return {
    typed,
    renderTyped: (draftText: string) => {
      cell = { ...cell, draftText, isNull: false };
      act(() => setCell(cell));
    },
    open: (next: StructuredCellDialogState) => {
      cell = next;
      act(() => setCell(next));
    },
  };
}

describe("MonacoEditor", () => {
  it("keeps every typed character when the cell dialog's state arrives late", () => {
    const instance = spyOnEditorInstance(() => {});
    const dialog = renderCellDialog();
    const setValue = vi.spyOn(instance(), "setValue");
    const type = (text: string) => act(() => instance().setValue(text));
    // Three keys before the first render, then the renders one by one.
    type("a");
    type("ab");
    type("abc");
    setValue.mockClear();
    for (const text of ["a", "ab", "abc"]) {
      dialog.renderTyped(text);
      expect(instance().getValue()).toBe("abc");
    }
    // Back to the text the cell had: still typing, not a value from outside.
    type("note 4");
    type("note 4!");
    setValue.mockClear();
    dialog.renderTyped("note 4");
    expect(instance().getValue()).toBe("note 4!");
    // No setValue at all: it would drop the undo history and the cursor.
    expect(setValue).not.toHaveBeenCalled();
    expect(dialog.typed).toEqual(["a", "ab", "abc", "note 4", "note 4!"]);
  });

  it("applies a key typed right before the Apply click, and only a valid text", () => {
    const instance = spyOnEditorInstance(() => {});
    const onChange = vi.fn();
    const onConfirm = vi.fn();
    function Dialog() {
      const [text, setText] = useState("line\r\nbreak");
      return (
        <LargeMonacoDialog
          title="Cell data"
          description="notes"
          ariaLabel="Cell value"
          language="plaintext"
          initialValue={"line\r\nbreak"}
          confirmLabel="Apply"
          confirmDisabled={text === "not valid"}
          onChange={(value) => {
            onChange(value);
            setText(value);
          }}
          onCancel={vi.fn()}
          onConfirm={() => onConfirm(text)}
        />
      );
    }
    render(<Dialog />);
    const apply = screen.getByRole("button", { name: "Apply" });
    // Untouched text is confirmed as it came, not as the editor holds it.
    fireEvent.click(apply);
    expect(onConfirm).toHaveBeenLastCalledWith("line\r\nbreak");
    expect(onChange).not.toHaveBeenCalled();
    // Inside one act() React has not rendered the key when the click comes.
    const typeAndClick = (text: string) =>
      act(() => {
        instance().setValue(text);
        apply.click();
      });
    typeAndClick("typed");
    expect(onConfirm).toHaveBeenLastCalledWith("typed");
    onConfirm.mockClear();
    typeAndClick("not valid");
    expect(onConfirm).not.toHaveBeenCalled();
  });

  // Monaco holds one line break for the whole text and drops a leading BOM.
  it.each([
    [
      "a changed, an added and a removed line",
      "a\nb\r\nc\nd\r\ne\nf",
      "a\nbX\nc\nnew\nd\nf",
      "a\nbX\r\nc\nnew\nd\r\nf",
    ],
    ["lone CRs", "a\rb\rc", "a\r\nbX\r\nc\r\nd", "a\rbX\rc\rd"],
    [
      "two BOMs, of which Monaco drops one,",
      "\uFEFF\uFEFFa\nb\r\nc",
      "\uFEFF\uFEFFa\nb\ncX",
      "\uFEFF\uFEFFa\nb\r\ncX",
    ],
    [
      "a line that ends in CR joined to an LF",
      "a\rb\n\nc",
      "a\n\nc",
      "a\r\r\nc",
    ],
  ])("applies %s without changing the other line breaks", (_, original, typed, applied) => {
    const instance = spyOnEditorInstance(() => {});
    const onChange = vi.fn();
    render(
      <LargeMonacoDialog
        title="Cell data"
        description="notes"
        ariaLabel="Cell value"
        language="plaintext"
        initialValue={original}
        confirmLabel="Apply"
        onChange={onChange}
        onCancel={vi.fn()}
        onConfirm={vi.fn()}
      />,
    );
    const apply = (text: string) => {
      act(() => instance().setValue(text));
      fireEvent.click(screen.getByRole("button", { name: "Apply" }));
      return onChange.mock.lastCall?.[0];
    };
    expect(apply(typed)).toBe(applied);
    // Everything undone, in the form Monaco has it: no change to apply.
    const undone = original.replace(/\r\n?|\n/g, "\n");
    expect(apply(undone)).toBe(original);
  });

  type Edit = [start: number, end: number, text: string];
  it.each<[string, string, Edit[][], string]>([
    ["the first of two equal lines goes", "a\r\na\nb", [[[0, 2, ""]]], "a\nb"],
    [
      "a line moves down",
      "a\r\nb\nc",
      [
        [
          [0, 0, "b\n"],
          [1, 3, ""],
        ],
      ],
      "b\na\r\nc",
    ],
    [
      "a line is cut and pasted",
      "a\r\nb\nc\nd",
      [[[0, 2, ""]], [[2, 2, "a\n"]]],
      "b\na\r\nc\nd",
    ],
    ["lines are sorted", "b\r\na\nb\nc", [[[0, 5, "a\nb\nb"]]], "a\nb\r\nb\nc"],
    ["it is one CR", "\r", [[[0, 0, "x"]]], "x\r\r"],
    ["it is one BOM", "\uFEFF", [[[0, 0, "x"]]], "\uFEFFx"],
  ])("applies the lines that stay with their own breaks when %s", (_, original, steps, applied) => {
    const instance = spyOnEditorInstance(() => {});
    const onChange = vi.fn();
    render(
      <LargeMonacoDialog
        title="Cell data"
        description="notes"
        ariaLabel="Cell value"
        language="plaintext"
        initialValue={original}
        confirmLabel="Apply"
        onChange={onChange}
        onCancel={vi.fn()}
        onConfirm={vi.fn()}
      />,
    );
    const applyAfter = (edit: () => void) => {
      act(edit);
      fireEvent.click(screen.getByRole("button", { name: "Apply" }));
      return onChange.mock.lastCall?.[0];
    };
    const typeSteps = () => {
      for (const edits of steps) instance().type(...edits);
    };
    expect(applyAfter(typeSteps)).toBe(applied);
    expect(applyAfter(() => instance().undo(steps.length))).toBe(original);
    expect(applyAfter(() => instance().redo(steps.length))).toBe(applied);
  });

  it("applies a paste or cut asked for before Apply, once the clipboard answers", async () => {
    const instance = spyOnEditorInstance(() => {});
    const onConfirm = vi.fn();
    const onChange = vi.fn();
    const onCancel = vi.fn();
    render(
      <LargeMonacoDialog
        title="Cell data"
        description="notes"
        ariaLabel="Cell value"
        language="plaintext"
        initialValue="old"
        confirmLabel="Apply"
        onChange={onChange}
        onCancel={onCancel}
        onConfirm={onConfirm}
      />,
    );
    const menuItem = (name: string) => {
      fireEvent.contextMenu(screen.getByTestId("mock-monaco-dom"));
      fireEvent.click(screen.getByRole("menuitem", { name }));
      return clipboardMessages().at(-1)?.payload as object;
    };
    const apply = () =>
      fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    const answer = (type: string, payload: object) =>
      act(async () => dispatchIncomingMessage(type, payload));

    const paste = menuItem("Paste");
    apply();
    apply();
    expect(onConfirm).not.toHaveBeenCalled();
    await answer("clipboardText", { ...paste, text: "pasted" });
    expect(onChange).toHaveBeenLastCalledWith("pasted");
    expect(onConfirm).toHaveBeenCalledOnce();

    // Not cut: the dialog stays open and says so. Apply then takes the text.
    __setMockSelectionText("pasted");
    const cut = menuItem("Cut");
    apply();
    await answer("clipboardWritten", { ...cut, success: false });
    expect(screen.getByRole("alert").textContent).toMatch(/nothing was cut/);
    expect(onConfirm).toHaveBeenCalledOnce();
    apply();
    expect(onConfirm).toHaveBeenCalledTimes(2);

    // No answer at all: Cancel works meanwhile, and a late answer is ignored.
    vi.useFakeTimers();
    try {
      __setMockSelectionText("");
      const lost = menuItem("Paste");
      apply();
      fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
      expect(onCancel).toHaveBeenCalledOnce();
      // Shown only when the wait is long enough to notice.
      expect(screen.queryByRole("status")).toBeNull();
      await act(() => vi.advanceTimersByTimeAsync(300));
      expect(screen.getByRole("status").textContent).toBe(
        "Waiting for the clipboard…",
      );
      await act(() => vi.advanceTimersByTimeAsync(5000));
      expect(screen.getByRole("alert").textContent).toMatch(/did not answer/);
      expect(onConfirm).toHaveBeenCalledTimes(2);
      await answer("clipboardText", { ...lost, text: "late" });
      expect(instance().getValue()).toBe("pasted");
      act(() => instance().setValue("typed"));
      apply();
      expect(screen.queryByRole("alert")).toBeNull();
      expect(onChange).toHaveBeenLastCalledWith("typed");
      expect(onConfirm).toHaveBeenCalledTimes(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it("shows another cell opened in the cell dialog, also one with the same original text", () => {
    const create = vi.spyOn(mockEditor, "create");
    const shown = () => create.mock.results.at(-1)?.value.getValue();
    const dialog = renderCellDialog();
    act(() => create.mock.results[0].value.setValue("typed"));
    dialog.renderTyped("typed");
    dialog.open({ ...notesCell, rowIdx: 1 });
    expect(shown()).toBe("note 4");
    dialog.open({
      ...notesCell,
      rowIdx: 2,
      initialText: "ignored",
      draftText: "ignored",
      initialIsNull: true,
      isNull: true,
    });
    expect(shown()).toBe("");
  });

  it("opens the cell dialog at once while the editor loads, with Apply disabled and focus inside", async () => {
    const chunk = await deferEditorChunk();
    const applyDuringCreate: boolean[] = [];
    const instance = spyOnEditorInstance(() => {
      applyDuringCreate.push(
        !screen.getByRole("button", { name: "Apply" }).matches(":disabled"),
      );
    });
    const grid = document.createElement("button");
    document.body.append(grid);
    grid.focus();
    const onCancel = vi.fn();
    const onConfirm = vi.fn();
    try {
      const { unmount } = render(
        <CellDialog onCancel={onCancel} onConfirm={onConfirm} />,
      );
      const dialog = screen.getByRole("dialog", { name: "Cell data" });
      // aria-busy would let screen readers skip the status and Cancel.
      expect(dialog.closest("[aria-busy]")).toBeNull();
      expect(screen.getByRole("status").textContent).toBe("Loading editor…");
      // Apply keeps its place, so a click aimed at Cancel cannot land on it.
      expect(dialogButtons()).toEqual(["", "Cancel", "Apply (disabled)"]);
      const cancel = screen.getByRole("button", { name: "Cancel" });
      const apply = screen.getByRole("button", { name: "Apply" });
      fireEvent.click(apply);
      expect(onConfirm).not.toHaveBeenCalled();
      expect(onCancel).not.toHaveBeenCalled();
      // Keys typed meanwhile stay in the dialog, not in the grid behind it.
      expect(dialog.contains(document.activeElement)).toBe(true);
      fireEvent.keyDown(document.activeElement ?? dialog, { key: "Escape" });
      expect(onCancel).toHaveBeenCalledOnce();

      await chunk.resolve();
      expect(screen.getByRole("dialog")).toBe(dialog);
      expect(screen.queryByRole("status")).toBeNull();
      expect(instance().getValue()).toBe("staged");
      expect(screen.getByRole("button", { name: "Cancel" })).toBe(cancel);
      expect(screen.getByRole("button", { name: "Apply" })).toBe(apply);
      expect(dialogButtons()).toEqual(["", "NULL", "Cancel", "Apply"]);
      unmount();
      expect(document.activeElement).toBe(grid);

      // A loaded editor shows at once, without a loading state. The first one
      // enables Apply only when its text is there, not when the chunk arrives.
      render(<CellDialog />);
      expect(applyDuringCreate).toEqual([false, true]);
      expect(screen.queryByRole("status")).toBeNull();
      expect(screen.getByRole("button", { name: "Apply" })).toBeTruthy();
    } finally {
      grid.remove();
    }
  });

  it("gives the loaded editor focus only if the user has not moved it", async () => {
    vi.spyOn(window, "requestAnimationFrame").mockImplementation((run) => {
      run(0);
      return 0;
    });
    const focused = vi.fn();
    spyOnEditorInstance((instance) => {
      vi.spyOn(instance, "focus").mockImplementation(focused);
    });
    const open = async (moveFocus: () => void) => {
      vi.mocked(monacoEditorChunk.load).mockRestore?.();
      vi.mocked(monacoEditorChunk.loaded).mockRestore?.();
      const chunk = await deferEditorChunk();
      const { unmount } = render(<CellDialog />);
      moveFocus();
      await chunk.resolve();
      return unmount;
    };
    (await open(() => {}))();
    expect(focused).toHaveBeenCalledOnce();
    // To a control in the dialog.
    (
      await open(() => screen.getByRole("button", { name: "Cancel" }).focus())
    )();
    expect(focused).toHaveBeenCalledOnce();
    // To another part of VS Code: the editor waits until the user is back.
    const hasFocus = vi.spyOn(document, "hasFocus");
    const close = await open(() => hasFocus.mockReturnValue(false));
    expect(focused).toHaveBeenCalledOnce();
    fireEvent.focus(window);
    expect(focused).toHaveBeenCalledTimes(2);
    close();
  });

  it("does not pull the focus out of another part of VS Code", async () => {
    const hasFocus = vi.spyOn(document, "hasFocus").mockReturnValue(false);
    const focused = vi.fn();
    const actions = new Map<string, () => void>();
    const instance = spyOnEditorInstance((created) => {
      vi.spyOn(created, "focus").mockImplementation(focused);
      vi.spyOn(created, "addAction").mockImplementation(({ id, run }) => {
        actions.set(id, run);
        return { dispose: () => {} };
      });
    });
    const ref = createRef<MonacoEditorHandle>();
    const { unmount } = render(<MonacoEditor ref={ref} initialValue="" />);
    // A late paste is applied where it belongs, but moves no focus.
    act(() => actions.get("rapidb.paste")?.());
    act(() =>
      dispatchIncomingMessage("clipboardText", {
        ...(clipboardMessages().at(-1)?.payload as object),
        text: "pasted",
      }),
    );
    expect(instance().getValue()).toBe("pasted");
    // The cursor placed after formatting on open waits for the user.
    ref.current?.placeCursor();
    expect(focused).not.toHaveBeenCalled();
    fireEvent.focus(window);
    expect(focused).toHaveBeenCalledOnce();
    unmount();

    // So does a dialog that the host's answer opens, and one that it closes.
    const grid = document.createElement("button");
    document.body.append(grid);
    grid.focus();
    try {
      const preview = render(<CellDialog />);
      expect(document.activeElement).toBe(grid);
      fireEvent.focus(window);
      expect(document.activeElement).toBe(screen.getByRole("dialog"));
      preview.unmount();
      expect(document.activeElement).toBe(document.body);
      hasFocus.mockReturnValue(true);
      fireEvent.focus(window);
      expect(document.activeElement).toBe(grid);
    } finally {
      grid.remove();
    }
  });

  it("closes a read-only dialog with the same Close button before and after the editor loads", async () => {
    const chunk = await deferEditorChunk();
    const create = vi.spyOn(mockEditor, "create");
    const onCancel = vi.fn();
    const dialog = (
      <LargeMonacoDialog
        title="Cell data"
        description="notes"
        ariaLabel="Cell value"
        language="plaintext"
        initialValue="staged"
        readOnly
        hideCancelAction
        confirmLabel="Close"
        onCancel={onCancel}
        onConfirm={vi.fn()}
      />
    );
    const first = render(dialog);
    expect(dialogButtons()).toEqual(["", "Close"]);
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(onCancel).toHaveBeenCalledOnce();
    first.unmount();
    // Closed while loading: nothing mounts later, and it opens again.
    await chunk.resolve();
    expect(create).not.toHaveBeenCalled();
    render(dialog);
    expect(create).toHaveBeenCalledOnce();
    expect(dialogButtons()).toEqual(["", "Close"]);
  });

  it("keeps the cell dialog open and retries a failed import with the original value", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const chunk = await deferEditorChunk();
    const instance = spyOnEditorInstance(() => {});
    render(<CellDialog />);
    const dialog = screen.getByRole("dialog");
    await chunk.reject();
    expect(dialog.textContent).toMatch(/failed to load/i);
    // Retry is not where Apply will be: a double click must not confirm.
    expect(dialogButtons()).toEqual([
      "",
      "Retry",
      "Cancel",
      "Apply (disabled)",
    ]);
    const retry = screen.getByRole("button", { name: "Retry" });
    retry.focus();
    fireEvent.click(retry);
    // The same dialog shows the new attempt, with focus still inside.
    expect(screen.getByRole("dialog")).toBe(dialog);
    expect(screen.getByRole("status").textContent).toBe("Loading editor…");
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(dialog.contains(document.activeElement)).toBe(true);
    await chunk.resolve();
    expect(instance().getValue()).toBe("staged");
    expect(chunk.load).toHaveBeenCalledTimes(2);
  });

  it("loads the editor only when the dialog stops showing just a message", async () => {
    const chunk = await deferEditorChunk();
    const instance = spyOnEditorInstance(() => {});
    const onConfirm = vi.fn();
    const preview = (unavailableMessage?: string) => (
      <LargeMonacoDialog
        title="Apply changes"
        description="1 planned operation."
        ariaLabel="Mutation preview"
        language="sql"
        initialValue="UPDATE t SET a = 1"
        readOnly
        unavailableMessage={unavailableMessage}
        confirmLabel="Apply Changes"
        onCancel={vi.fn()}
        onConfirm={onConfirm}
      />
    );
    const { rerender } = render(preview("Preview is disabled."));
    const dialog = screen.getByRole("dialog");
    expect(chunk.load).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Apply Changes" }));
    expect(onConfirm).toHaveBeenCalledOnce();

    rerender(preview());
    expect(chunk.load).toHaveBeenCalledOnce();
    expect(screen.getByRole("status").textContent).toBe("Loading editor…");
    expect(dialogButtons()).toEqual(["", "Cancel", "Apply Changes (disabled)"]);
    await chunk.resolve();
    expect(instance().getValue()).toBe("UPDATE t SET a = 1");
    expect(dialogButtons()).toEqual(["", "Cancel", "Apply Changes"]);

    // There and back again: the loaded editor shows at once.
    rerender(preview("Preview is disabled."));
    expect(screen.queryByTestId("mock-monaco-dom")).toBeNull();
    rerender(preview());
    expect(screen.getByTestId("mock-monaco-dom")).toBeTruthy();
    expect(screen.queryByRole("status")).toBeNull();
    expect(screen.getByRole("dialog")).toBe(dialog);
    expect(chunk.load).toHaveBeenCalledOnce();
  });

  it("notifies the current selection callback and disposes the subscription on unmount", () => {
    const create = mockEditor.create;
    const disposeSelection = vi.fn();
    const disposeEditor = vi.fn();
    vi.spyOn(mockEditor, "create").mockImplementation((...args) => {
      const instance = create(...args);
      const subscribe = instance.onDidChangeCursorSelection;
      vi.spyOn(instance, "onDidChangeCursorSelection").mockImplementation(
        (listener) => {
          const subscription = subscribe(listener);
          return {
            dispose: () => {
              disposeSelection();
              return subscription.dispose();
            },
          };
        },
      );
      const dispose = instance.dispose;
      vi.spyOn(instance, "dispose").mockImplementation(() => {
        disposeEditor();
        dispose();
      });
      return instance;
    });
    const firstCallback = vi.fn();
    const nextCallback = vi.fn();
    const ref = createRef<MonacoEditorHandle>();
    const { rerender, unmount } = render(
      <MonacoEditor
        ref={ref}
        initialValue="select 1"
        onSelectionChange={firstCallback}
      />,
    );
    const instance = vi.mocked(mockEditor.create).mock.results[0].value;
    expect(instance.onDidChangeCursorSelection).toHaveBeenCalledTimes(1);
    instance.setSelection(new Selection(1, 1, 1, 7));
    expect(firstCallback).toHaveBeenCalledTimes(1);
    expect(ref.current?.getSelectionOrValue()).toBe("select");

    rerender(
      <MonacoEditor
        ref={ref}
        initialValue="select 1"
        onSelectionChange={nextCallback}
      />,
    );
    __setMockSelectionText("1");
    expect(nextCallback).toHaveBeenCalledTimes(1);
    expect(ref.current?.getSelectionOrValue()).toBe("1");
    instance.setPosition({ lineNumber: 1, column: 9 });
    expect(nextCallback).toHaveBeenCalledTimes(2);
    expect(ref.current?.getSelectionOrValue()).toBe("select 1");
    expect(firstCallback).toHaveBeenCalledTimes(1);

    unmount();
    expect(disposeSelection).toHaveBeenCalledTimes(1);
    expect(disposeEditor).toHaveBeenCalledTimes(1);
    __setMockSelectionText("select");
    expect(nextCallback).toHaveBeenCalledTimes(2);
  });

  it("applies a new initialValue without onChange, and reports the next edit", () => {
    const instance = spyOnEditorInstance(() => {});
    const handleChange = vi.fn();

    const { rerender } = render(
      <MonacoEditor initialValue='{"key":1}' onChange={handleChange} />,
    );

    rerender(<MonacoEditor initialValue="" onChange={handleChange} />);

    expect(instance().getValue()).toBe("");
    expect(handleChange).not.toHaveBeenCalled();
    instance().setValue("typed");
    expect(handleChange.mock.calls.map(([text]) => text)).toEqual(["typed"]);
  });

  it("shows a custom context menu and copies selected Monaco text", async () => {
    __setMockSelectionText("select 1");

    const { container } = render(<MonacoEditor initialValue="select 1" />);

    fireEvent.contextMenu(container.firstChild as HTMLElement, {
      clientX: 24,
      clientY: 24,
    });

    const copyButton = await screen.findByRole("menuitem", { name: "Copy" });
    fireEvent.click(copyButton);

    expect(window.__vscode?.postMessage).toHaveBeenCalledWith({
      type: "writeClipboard",
      payload: { text: "select 1" },
    });
    expect(
      screen.queryByRole("menu", { name: "Editor context menu" }),
    ).toBeNull();
  });

  it("shows paste in the custom context menu and requests clipboard text", async () => {
    const { container } = render(<MonacoEditor initialValue="select 1" />);

    fireEvent.contextMenu(container.firstChild as HTMLElement, {
      clientX: 24,
      clientY: 24,
    });

    const pasteButton = await screen.findByRole("menuitem", { name: "Paste" });
    fireEvent.click(pasteButton);

    expect(window.__vscode?.postMessage).toHaveBeenCalledWith({
      type: "readClipboard",
      payload: expect.objectContaining({
        requestId: expect.any(String),
        recipient: expect.stringContaining("monaco:"),
      }),
    });
  });

  it("cuts selected Monaco text from the custom context menu", async () => {
    __setMockSelectionText("select 1");

    const ref = createRef<MonacoEditorHandle>();
    const { container } = render(
      <MonacoEditor ref={ref} initialValue="select 1" />,
    );

    fireEvent.contextMenu(container.firstChild as HTMLElement, {
      clientX: 24,
      clientY: 24,
    });

    const cutButton = await screen.findByRole("menuitem", { name: "Cut" });
    fireEvent.click(cutButton);

    expect(window.__vscode?.postMessage).toHaveBeenCalledWith({
      type: "writeClipboard",
      payload: {
        text: "select 1",
        requestId: expect.any(String),
        recipient: expect.stringContaining("monaco:"),
      },
    });
    expect(ref.current?.getValue()).toBe("select 1");
    const request = getPostedMessages().find(
      (message) => message.type === "writeClipboard",
    )?.payload as { requestId: string; recipient: string };
    act(() =>
      dispatchIncomingMessage("clipboardWritten", {
        requestId: request.requestId,
        recipient: request.recipient,
        success: true,
      }),
    );
    expect(ref.current?.getValue()).toBe("");
  });

  it("keeps cut text when the clipboard write is not confirmed", async () => {
    __setMockSelectionText("select 1");
    const ref = createRef<MonacoEditorHandle>();
    const { container } = render(
      <MonacoEditor ref={ref} initialValue="select 1" />,
    );
    fireEvent.contextMenu(container.firstChild as HTMLElement, {
      clientX: 24,
      clientY: 24,
    });
    fireEvent.click(await screen.findByRole("menuitem", { name: "Cut" }));
    const request = getPostedMessages().find(
      (message) => message.type === "writeClipboard",
    )?.payload as { requestId: string; recipient: string };
    act(() =>
      dispatchIncomingMessage("clipboardWritten", {
        requestId: request.requestId,
        recipient: request.recipient,
        success: false,
      }),
    );
    expect(ref.current?.getValue()).toBe("select 1");
  });

  it("does not replace the selection when the clipboard has no text", () => {
    const executeEdits = vi.fn();
    spyOnEditorInstance((instance) => {
      Object.assign(instance, { executeEdits });
    });
    __setMockSelectionText("important");
    const { container } = render(<MonacoEditor initialValue="important" />);
    fireEvent.contextMenu(container.firstChild as HTMLElement, {
      clientX: 24,
      clientY: 24,
    });
    fireEvent.click(screen.getByRole("menuitem", { name: "Paste" }));
    const request = getPostedMessages().find(
      (message) => message.type === "readClipboard",
    )?.payload as { requestId: string; recipient: string };

    act(() =>
      dispatchIncomingMessage("clipboardText", { ...request, text: "" }),
    );

    expect(executeEdits).not.toHaveBeenCalled();
  });

  it("limits clipboard shortcuts to editor text focus and ignores widget clipboard events", () => {
    const addAction = vi.fn(
      (_descriptor: {
        keybindings?: number[];
        keybindingContext?: string;
        run: () => void;
      }) => ({ dispose: () => {} }),
    );
    spyOnEditorInstance((instance) => {
      Object.assign(instance, { addAction });
    });
    __setMockSelectionText("select");
    render(<MonacoEditor initialValue="select 1" />);
    clearPostedMessages();

    const clipboardContexts = addAction.mock.calls.flatMap(([descriptor]) => {
      clearPostedMessages();
      descriptor.run();
      return clipboardMessages().length > 0
        ? (descriptor.keybindings ?? []).map(() => descriptor.keybindingContext)
        : [];
    });
    expect(clipboardContexts).toEqual([
      "editorTextFocus",
      "editorTextFocus",
      "editorTextFocus",
      "editorTextFocus",
    ]);

    __setMockSelectionText("select");
    const domNode = screen.getByTestId("mock-monaco-dom");
    const overlayWidgets = document.createElement("div");
    overlayWidgets.className = "overlayWidgets";
    const findInput = document.createElement("textarea");
    overlayWidgets.appendChild(findInput);
    const replaceInput = document.createElement("input");
    const contentWidgets = document.createElement("div");
    contentWidgets.className = "contentWidgets";
    const contentWidgetChild = document.createElement("span");
    contentWidgets.appendChild(contentWidgetChild);
    domNode.append(overlayWidgets, replaceInput, contentWidgets);
    clearPostedMessages();
    const widgetEvents = [findInput, replaceInput, contentWidgetChild].flatMap(
      (target) =>
        ["copy", "cut", "paste"].map((type) =>
          fireEvent(
            target,
            new Event(type, { bubbles: true, cancelable: true }),
          ),
        ),
    );
    expect(widgetEvents.every(Boolean)).toBe(true);
    expect(clipboardMessages()).toEqual([]);
    // Our menu would paste into the SQL instead of the Find box.
    expect(fireEvent.contextMenu(findInput)).toBe(true);
    expect(screen.queryByRole("menu")).toBeNull();

    const editorInput = document.createElement("textarea");
    editorInput.className = "inputarea";
    domNode.appendChild(editorInput);
    expect(
      fireEvent(
        editorInput,
        new Event("copy", { bubbles: true, cancelable: true }),
      ),
    ).toBe(false);
    expect(
      fireEvent(
        editorInput,
        new Event("paste", { bubbles: true, cancelable: true }),
      ),
    ).toBe(false);
    expect(clipboardMessages()).toEqual([
      { type: "writeClipboard", payload: { text: "select" } },
      {
        type: "readClipboard",
        payload: expect.objectContaining({ requestId: expect.any(String) }),
      },
    ]);

    const editContext = document.createElement("div");
    editContext.className = "native-edit-context";
    domNode.appendChild(editContext);
    clearPostedMessages();
    expect(
      fireEvent(
        editContext,
        new Event("copy", { bubbles: true, cancelable: true }),
      ),
    ).toBe(false);
    expect(clipboardMessages()).toEqual([
      { type: "writeClipboard", payload: { text: "select" } },
    ]);
  });

  it("runs a secondary selection and refuses several non-empty selections", () => {
    const value = "select 1;\nselect 2;";
    let selections: Selection[] = [];
    const range = (startColumn: number, endColumn: number, lineNumber = 1) => ({
      startLineNumber: lineNumber,
      startColumn,
      endLineNumber: lineNumber,
      endColumn,
      isEmpty: () => startColumn === endColumn,
    });
    spyOnEditorInstance((instance) => {
      const getModel = instance.getModel;
      Object.assign(instance, {
        getSelections: () => selections,
        getModel: () => ({
          ...getModel(),
          getValueInRange: (selected: ReturnType<typeof range>) =>
            value
              .split("\n")
              [selected.startLineNumber - 1].slice(
                selected.startColumn - 1,
                selected.endColumn - 1,
              ),
        }),
      });
    });
    const onExecute = vi.fn();
    const ref = createRef<MonacoEditorHandle>();
    render(
      <MonacoEditor ref={ref} initialValue={value} onExecute={onExecute} />,
    );

    selections = [range(1, 1), range(1, 9, 2)] as unknown as Selection[];
    expect(ref.current?.getSelectionOrValue()).toBe("select 2");

    selections = [range(1, 1), range(1, 1, 2)] as unknown as Selection[];
    expect(ref.current?.getSelectionOrValue()).toBe(value);

    selections = [range(1, 9), range(1, 9, 2)] as unknown as Selection[];
    expect(ref.current?.getSelectionOrValue()).toBeNull();
  });

  it("places the cursor at the end of the inserted text reported by Monaco", () => {
    const executeEdits = vi.fn();
    const setPosition = vi.fn();
    const revealPosition = vi.fn();
    spyOnEditorInstance((instance) => {
      Object.assign(instance, {
        executeEdits,
        setPosition,
        revealPosition,
        getPosition: () => ({ lineNumber: 2, column: 4 }),
      });
    });
    const { container } = render(<MonacoEditor initialValue="" />);
    fireEvent.contextMenu(container.firstChild as HTMLElement, {
      clientX: 24,
      clientY: 24,
    });
    fireEvent.click(screen.getByRole("menuitem", { name: "Paste" }));
    const request = getPostedMessages().find(
      (message) => message.type === "readClipboard",
    )?.payload as { requestId: string; recipient: string };

    act(() =>
      dispatchIncomingMessage("clipboardText", {
        ...request,
        text: "a\r\nbcd",
      }),
    );

    expect(executeEdits).toHaveBeenCalledTimes(1);
    const computeCursorState = executeEdits.mock.calls[0][2] as (
      inverseEdits: Array<{
        range: { endLineNumber: number; endColumn: number };
        identifier: { major: number; minor: number };
      }>,
    ) => Selection[] | null;
    expect(
      computeCursorState([
        {
          range: { endLineNumber: 2, endColumn: 4 },
          identifier: { major: 0, minor: 0 },
        },
      ]),
    ).toEqual([new Selection(2, 4, 2, 4)]);
    expect(setPosition).not.toHaveBeenCalled();
    expect(revealPosition).toHaveBeenCalledWith({ lineNumber: 2, column: 4 });
  });
});

describe("monacoEditorChunk", () => {
  it("shares one retry between pending callers and caches its result", async () => {
    const chunk = lazyChunk(
      vi.fn(async () => "ready").mockRejectedValueOnce(new Error("offline")),
    );
    await expect(chunk.load()).rejects.toThrow("offline");
    const pending = chunk.load();
    expect(chunk.load()).toBe(pending);
    expect(await pending).toBe("ready");
    expect(chunk.load()).toBe(pending);
  });

  it.each([
    ["load", false],
    ["error", true],
  ] as const)("activates the deferred Monaco stylesheet and resolves after its %s", async (event, logs) => {
    vi.resetModules();
    const errorLog = vi.spyOn(console, "error").mockImplementation(() => {});
    const href = "vscode-webview-resource:/dist/webview/MonacoEditor.css";
    const link = document.createElement("link");
    link.dataset.monacoHref = href;
    document.head.append(link);
    try {
      const { monacoEditorChunk } = await import(
        "../../src/webview/components/monacoEditorChunk"
      );
      const loaded = vi.fn();
      void monacoEditorChunk.load().then(loaded);
      expect(link.rel).toBe("stylesheet");
      expect(link.getAttribute("href")).toBe(href);
      await Promise.resolve();
      expect(loaded).not.toHaveBeenCalled();

      link.dispatchEvent(new Event(event));
      await waitFor(() =>
        expect(loaded).toHaveBeenCalledWith(
          expect.objectContaining({ formatSQLOrError: expect.any(Function) }),
        ),
      );
      expect(errorLog).toHaveBeenCalledTimes(logs ? 1 : 0);
    } finally {
      // An error replaces the link with a fresh inert one.
      for (const deferred of document.head.querySelectorAll(
        "link[data-monaco-href]",
      )) {
        deferred.remove();
      }
    }
  });

  it("retries a failed stylesheet on the next load and keeps a loaded one", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const href = "vscode-webview-resource:/dist/webview/MonacoEditor.css";
    const failed = document.createElement("link");
    failed.dataset.monacoHref = href;
    const main = document.createElement("link");
    document.head.append(failed, main);
    const deferred = () =>
      document.head.querySelector<HTMLLinkElement>("link[data-monaco-href]");
    try {
      const editor = await import("../../src/webview/components/MonacoEditor");
      const importEditor = vi
        .fn(async () => editor)
        .mockRejectedValueOnce(new Error("offline"));
      const chunk = createMonacoEditorChunk(importEditor);
      const fresh = (previous: HTMLLinkElement | null) => {
        const link = deferred();
        expect(link).not.toBe(previous);
        expect(link?.nextElementSibling).toBe(main);
        expect(link?.rel).toBe("");
        return link;
      };
      // Both fail: Retry fetches the stylesheet again, in its place.
      await expect(chunk.load()).rejects.toThrow("offline");
      failed.dispatchEvent(new Event("error"));
      const second = fresh(failed);
      const retry = chunk.load();
      expect(second?.getAttribute("href")).toBe(href);
      expect(second?.rel).toBe("stylesheet");
      // Only the stylesheet fails: the editor still opens, unstyled.
      second?.dispatchEvent(new Event("error"));
      await expect(retry).resolves.toBe(editor);
      const third = fresh(second);
      // The next dialog fetches the stylesheet again, but not the editor.
      await expect(chunk.load()).resolves.toBe(editor);
      expect(third?.rel).toBe("stylesheet");
      third?.dispatchEvent(new Event("load"));
      await chunk.load();
      expect(deferred()).toBe(third);
      expect(importEditor).toHaveBeenCalledTimes(2);
    } finally {
      deferred()?.remove();
      failed.remove();
      main.remove();
    }
  });
});
