import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { createRef } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

interface Range {
  startLineNumber: number;
  startColumn: number;
  endLineNumber: number;
  endColumn: number;
}

interface Edit {
  range: Range;
  text: string;
}

type CursorStateComputer = (
  inverseEdits: Array<{
    range: Range;
    identifier: { major: number; minor: number };
  }>,
) => unknown[] | null;

interface ActionDescriptor {
  id: string;
  run: () => void;
}

interface MultiCursorEditor {
  /** Edits from the keyboard: offsets into the text, from the last one. */
  type(...edits: Array<[start: number, end: number, text: string]>): void;
  undo(value: string): void;
  getValue(): string;
  setValue(value: string): void;
  setSelections(ranges: Range[]): void;
  setEOL(eol: string): void;
  executeEdits: ReturnType<
    typeof vi.fn<
      (source: string, edits: Edit[], cursor?: CursorStateComputer) => boolean
    >
  >;
  actions: ActionDescriptor[];
  domNode: HTMLElement;
}

const monacoState = vi.hoisted(() => ({
  current: null as MultiCursorEditor | null,
}));

vi.mock("monaco-editor", async (importOriginal) => {
  const actual =
    await importOriginal<typeof import("../mocks/monaco-editor")>();
  const { contentChanged, editText } = actual;
  return {
    ...actual,
    editor: {
      ...actual.editor,
      create: (container: HTMLElement, options: { value?: string }) => {
        const base = actual.editor.create(container, options);
        let value = options.value ?? "";
        let eol = "\n";
        let selections: Range[] = [
          {
            startLineNumber: 1,
            startColumn: 1,
            endLineNumber: 1,
            endColumn: 1,
          },
        ];
        type Changed = ReturnType<typeof contentChanged>;
        const listeners = new Set<(event: Changed) => void>();
        const replace = (
          edits: { start: number; end: number; text: string }[],
        ) => {
          const { text, changes } = editText(
            value,
            edits.map(({ start, end, text: inserted }) => [
              start,
              end,
              inserted,
            ]),
          );
          value = text;
          const event = contentChanged(changes);
          for (const listener of listeners) listener(event);
        };
        const lines = () => value.split(eol);
        const offsetAt = (line: number, column: number) =>
          lines()
            .slice(0, line - 1)
            .reduce((sum, text) => sum + text.length + eol.length, 0) +
          column -
          1;
        const toSelection = (range: Range) => ({
          ...range,
          isEmpty: () =>
            range.startLineNumber === range.endLineNumber &&
            range.startColumn === range.endColumn,
        });
        const model = {
          ...base.getModel(),
          getEOL: () => eol,
          getOffsetAt: (at: { lineNumber: number; column: number }) =>
            offsetAt(at.lineNumber, at.column),
          getPositionAt: (offset: number) => {
            const before = value.slice(0, offset).split(eol);
            return {
              lineNumber: before.length,
              column: (before.at(-1) ?? "").length + 1,
            };
          },
          getLineCount: () => lines().length,
          getLineContent: (line: number) => lines()[line - 1] ?? "",
          getLineMaxColumn: (line: number) =>
            (lines()[line - 1]?.length ?? 0) + 1,
          getValueInRange: (range: Range) =>
            value.slice(
              offsetAt(range.startLineNumber, range.startColumn),
              offsetAt(range.endLineNumber, range.endColumn),
            ),
        };
        const actions: ActionDescriptor[] = [];
        const instance = {
          ...base,
          getValue: () => value,
          getModel: () => model,
          getSelection: () => toSelection(selections[0]),
          getSelections: () => selections.map(toSelection),
          setValue: (next: string) => {
            value = next;
            for (const listener of listeners) listener(contentChanged());
          },
          addAction: (descriptor: ActionDescriptor) => {
            actions.push(descriptor);
            return { dispose: () => {} };
          },
          executeEdits: vi.fn(
            (_source: string, edits: Edit[], _cursor?: CursorStateComputer) => {
              replace(
                edits.map(({ range, text }) => ({
                  start: offsetAt(range.startLineNumber, range.startColumn),
                  end: offsetAt(range.endLineNumber, range.endColumn),
                  text,
                })),
              );
              return true;
            },
          ),
          onDidChangeModelContent: (listener: (event: Changed) => void) => {
            listeners.add(listener);
            return { dispose: () => listeners.delete(listener) };
          },
        };
        monacoState.current = {
          type: (...edits) =>
            replace(edits.map(([start, end, text]) => ({ start, end, text }))),
          undo: (previous) => {
            value = previous;
            const event = contentChanged([], { isUndoing: true });
            for (const listener of listeners) listener(event);
          },
          getValue: () => value,
          setValue: instance.setValue,
          setSelections: (next) => {
            // Emits the selection event.
            actual.__setMockSelectionText("");
            selections = next;
          },
          setEOL: (next) => {
            eol = next;
          },
          executeEdits: instance.executeEdits,
          actions,
          domNode: base.getDomNode(),
        };
        return instance;
      },
    },
  };
});

import {
  MonacoEditor,
  type MonacoEditorHandle,
} from "../../src/webview/components/MonacoEditor";
import {
  __resetMockMonacoState,
  mockShowMessage,
  Selection,
} from "../mocks/monaco-editor";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  getPostedMessages,
} from "./testUtils";

const range = (
  startLineNumber: number,
  startColumn: number,
  endLineNumber = startLineNumber,
  endColumn = startColumn,
): Range => ({ startLineNumber, startColumn, endLineNumber, endColumn });

function editor(): MultiCursorEditor {
  const current = monacoState.current;
  if (!current) throw new Error("Monaco editor was not created");
  return current;
}

function runAction(id: string) {
  const action = editor().actions.find((candidate) => candidate.id === id);
  if (!action) throw new Error(`missing action ${id}`);
  act(() => action.run());
}

function lastPayload<T>(type: string): T {
  return getPostedMessages()
    .filter((message) => message.type === type)
    .at(-1)?.payload as T;
}

function writtenTexts() {
  return getPostedMessages()
    .filter((message) => message.type === "writeClipboard")
    .map((message) => (message.payload as { text: string }).text);
}

function acknowledgeCut(success: boolean) {
  const request = lastPayload<{ requestId: string; recipient: string }>(
    "writeClipboard",
  );
  act(() =>
    dispatchIncomingMessage("clipboardWritten", {
      requestId: request.requestId,
      recipient: request.recipient,
      success,
    }),
  );
}

function answerPaste(
  text: string,
  request = lastPayload<object>("readClipboard"),
) {
  act(() => dispatchIncomingMessage("clipboardText", { ...request, text }));
}

/** Pastes with the edits made between the request and the answer. */
function paste() {
  runAction("rapidb.paste");
  return lastPayload<object>("readClipboard");
}

function pasteWhile(edit: (typing: MultiCursorEditor) => void) {
  runAction("rapidb.paste");
  act(() => edit(editor()));
  answerPaste("PASTE");
  return editor().getValue();
}

const QUERY = "select a\nfrom t\nwhere b";

describe("MonacoEditor multi-cursor clipboard", () => {
  beforeEach(() => {
    monacoState.current = null;
    __resetMockMonacoState();
    clearPostedMessages();
  });

  it("enables the context menu Copy/Cut when only a secondary cursor has a selection", () => {
    const { container } = render(<MonacoEditor initialValue={QUERY} />);
    editor().setSelections([range(1, 1), range(2, 1, 2, 5)]);
    const root = container.firstChild as HTMLElement;

    fireEvent.contextMenu(root, { clientX: 24, clientY: 24 });
    const copy = within(root).getByRole("menuitem", { name: "Copy" });
    expect(copy).toHaveProperty("disabled", false);
    fireEvent.click(copy);

    expect(writtenTexts()).toEqual(["select a\nfrom"]);
  });

  it("spreads external text across cursors when the line count matches and otherwise pastes it whole", () => {
    render(<MonacoEditor initialValue={"a\nb"} />);
    editor().setSelections([range(1, 2), range(2, 2)]);
    runAction("rapidb.paste");
    answerPaste("1\r\n2\r\n");
    expect(editor().getValue()).toBe("a1\nb2");

    editor().setSelections([range(1, 3), range(2, 3)]);
    runAction("rapidb.paste");
    answerPaste("x\ny\nz");
    expect(editor().getValue()).toBe("a1x\ny\nz\nb2x\ny\nz");
  });

  it("copies and cuts whole lines for empty selections and pastes a copied line above the cursor", () => {
    render(<MonacoEditor initialValue={QUERY} />);
    editor().setSelections([range(2, 3)]);
    runAction("rapidb.copy");
    expect(writtenTexts()).toEqual(["from t\n"]);

    editor().setSelections([range(3, 4)]);
    runAction("rapidb.paste");
    answerPaste("from t\n");
    expect(editor().getValue()).toBe("select a\nfrom t\nfrom t\nwhere b");
    const [, edits, computeCursorState] = editor().executeEdits.mock.calls[0];
    expect(edits[0].range).toEqual(range(3, 1));
    expect(
      computeCursorState?.([
        { range: range(3, 1, 4, 1), identifier: { major: 0, minor: 0 } },
      ]),
    ).toEqual([new Selection(4, 4, 4, 4)]);

    clearPostedMessages();
    editor().setSelections([range(1, 2), range(1, 5), range(4, 1)]);
    runAction("rapidb.cut");
    expect(writtenTexts()).toEqual(["select a\nwhere b\n"]);
    acknowledgeCut(true);
    expect(editor().getValue()).toBe("from t\nfrom t");
  });

  it("keeps a paste and the text typed before the clipboard answers", () => {
    render(<MonacoEditor initialValue="one two" />);
    // Typed at the cursor: after the paste, as if it had come at once.
    editor().setSelections([range(1, 4)]);
    expect(
      pasteWhile(({ type }) => {
        type([3, 3, "a"]);
        type([4, 4, "b"]);
        type([4, 5, ""]);
      }),
    ).toBe("onePASTEa two");
    // Elsewhere, and at two cursors.
    editor().setValue("a\nb");
    editor().setSelections([range(1, 2), range(2, 2)]);
    expect(pasteWhile(({ type }) => type([1, 1, "x"], [3, 3, "x"]))).toBe(
      "aPASTEx\nbPASTEx",
    );
    // Over the selection that the paste and the key both replace.
    editor().setValue("one two");
    editor().setSelections([range(1, 5, 1, 8)]);
    expect(
      pasteWhile(({ type }) => {
        type([4, 7, "x"]);
        type([0, 1, "O"]);
      }),
    ).toBe("One PASTEx");
    // The cursor stays with the typing.
    expect(editor().executeEdits.mock.lastCall?.[2]).toBeUndefined();
  });

  it.each<[string, (typing: MultiCursorEditor) => void, string]>([
    [
      "part of the selection is deleted",
      ({ type }) => type([3, 4, ""]),
      "a bd",
    ],
    ["Undo runs", ({ undo }) => undo("a"), "a"],
    ["another text is set", ({ setValue }) => setValue("b"), "b"],
  ])("drops the paste, and says so, when %s before the answer", (_, edit, text) => {
    render(<MonacoEditor initialValue="a bcd" />);
    editor().setSelections([range(1, 3, 1, 6)]);
    expect(pasteWhile(edit)).toBe(text);
    expect(mockShowMessage.mock.lastCall?.[0]).toMatch(/nothing was pasted/);
  });

  it("does every paste and cut in the order asked, before the first answer", () => {
    render(<MonacoEditor initialValue="one two" />);
    // Over a selection, twice, and one after a typed character.
    editor().setSelections([range(1, 1, 1, 4)]);
    const first = paste();
    const second = paste();
    act(() => editor().type([0, 3, "x"]));
    editor().setSelections([range(1, 2)]);
    const third = paste();
    answerPaste("1", first);
    answerPaste("3", third);
    answerPaste("2", second);
    expect(editor().getValue()).toBe("12x3 two");
    // Cut and paste of one selection leaves the text as it was.
    editor().setSelections([range(1, 1, 1, 3)]);
    runAction("rapidb.cut");
    const cutAndPasted = paste();
    acknowledgeCut(true);
    expect(editor().getValue()).toBe("x3 two");
    answerPaste("12", cutAndPasted);
    expect(editor().getValue()).toBe("12x3 two");
    expect(mockShowMessage).not.toHaveBeenCalled();
  });

  it("ends the wait when the user changes the text or selection, and keeps that selection", async () => {
    const ref = createRef<MonacoEditorHandle>();
    render(<MonacoEditor ref={ref} initialValue="one two" />);
    // A selection that starts where the text is pasted has to include it.
    for (const [change, pushesSelection] of [
      [() => editor().type([7, 7, "!"]), true],
      [() => editor().setSelections([range(1, 5, 1, 8)]), false],
    ] as const) {
      editor().setSelections([range(1, 1)]);
      runAction("rapidb.paste");
      const finished = ref.current?.finishClipboard(() => {});
      act(change);
      expect(await finished).toMatch(/text or selection changed/);
      answerPaste("P");
      const [, operations, cursor] = editor().executeEdits.mock.lastCall ?? [];
      expect(operations).toMatchObject([{ forceMoveMarkers: pushesSelection }]);
      expect(cursor).toBeUndefined();
    }
    expect(editor().getValue()).toBe("PPone two!");
    expect(ref.current?.finishClipboard(() => {})).toBeUndefined();
  });

  it.each([
    "rapidb.paste",
    "rapidb.cut",
  ])("ends the wait when the user asks for another %s, which still happens", async (another) => {
    const ref = createRef<MonacoEditorHandle>();
    render(<MonacoEditor ref={ref} initialValue="WHERE id=1" />);
    editor().setSelections([range(1, 11)]);
    runAction("rapidb.paste");
    const first = lastPayload<object>("readClipboard");
    const finished = ref.current?.finishClipboard(() => {});
    runAction(another);
    answerPaste("0", first);
    if (another === "rapidb.cut") acknowledgeCut(true);
    else answerPaste("0");
    expect(await finished).toMatch(/text or selection changed/);
    expect(editor().getValue()).toBe(
      another === "rapidb.cut" ? "0" : "WHERE id=100",
    );
    expect(mockShowMessage).not.toHaveBeenCalled();
  });

  it.each([
    ["the host never answers", null, /only 1 of 2 pastes and cuts was done/],
    ["the clipboard is empty", "", /empty.*so one paste was not done/],
  ])("does not say that nothing was pasted when only the second paste fails: %s", async (_, answer, message) => {
    vi.useFakeTimers();
    try {
      const ref = createRef<MonacoEditorHandle>();
      render(<MonacoEditor ref={ref} initialValue="" />);
      runAction("rapidb.paste");
      const first = lastPayload<object>("readClipboard");
      runAction("rapidb.paste");
      const finished = ref.current?.finishClipboard(() => {});
      answerPaste("one", first);
      if (answer === null) vi.advanceTimersByTime(5000);
      else answerPaste(answer);
      expect(await finished).toMatch(message);
      expect(editor().getValue()).toBe("one");
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    [
      "one that failed before",
      /only 1 of 3 pastes/,
      () => {
        const first = paste();
        const second = paste();
        paste();
        answerPaste("1", first);
        answerPaste("", second);
      },
    ],
    [
      "a paste with its own text",
      /only 1 of 2 pastes/,
      () => {
        paste();
        fireEvent.paste(screen.getByTestId("mock-monaco-dom"), {
          clipboardData: { getData: () => "1" },
        });
      },
    ],
  ])("counts %s when the host never answers", async (_, message, edit) => {
    vi.useFakeTimers();
    try {
      const ref = createRef<MonacoEditorHandle>();
      render(<MonacoEditor ref={ref} initialValue="" />);
      edit();
      const finished = ref.current?.finishClipboard(() => {});
      vi.advanceTimersByTime(5000);
      expect(await finished).toMatch(message);
      expect(editor().getValue()).toBe("1");
    } finally {
      vi.useRealTimers();
    }
  });

  it("takes the text of a paste event without asking the host", () => {
    const { getByTestId } = render(<MonacoEditor initialValue="one" />);
    editor().setSelections([range(1, 4)]);
    fireEvent.paste(getByTestId("mock-monaco-dom"), {
      clipboardData: { getData: () => " two" },
    });
    expect(editor().getValue()).toBe("one two");
    expect(lastPayload("readClipboard")).toBeUndefined();
  });
});
