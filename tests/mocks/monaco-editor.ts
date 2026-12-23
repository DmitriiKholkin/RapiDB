import { vi } from "vitest";

interface ContentChange {
  range: {
    startLineNumber: number;
    startColumn: number;
    endLineNumber: number;
    endColumn: number;
  };
  rangeOffset: number;
  rangeLength: number;
  text: string;
}

export interface ContentChangedEvent {
  changes: ContentChange[];
  isFlush: boolean;
  isRedoing: boolean;
  isUndoing: boolean;
}

/** As from Monaco: a flush for a new text, or the changes of an edit. */
export function contentChanged(
  changes?: ContentChange[],
  event: Partial<ContentChangedEvent> = {},
): ContentChangedEvent {
  return {
    changes: changes ?? [],
    isFlush: !changes,
    isRedoing: false,
    isUndoing: false,
    ...event,
  };
}

type TextEdit = readonly [start: number, end: number, text: string];

/** Applies edits given as offsets into the text, all from before the edit. */
export function editText(value: string, edits: readonly TextEdit[]) {
  let text = value;
  const changes = [...edits]
    .sort((a, b) => b[0] - a[0])
    .map(([start, end, inserted]): ContentChange => {
      const positionAt = (offset: number) => {
        const lines = value.slice(0, offset).split(/\r\n|\n/);
        return [lines.length, (lines.at(-1) ?? "").length + 1] as const;
      };
      const [startLineNumber, startColumn] = positionAt(start);
      const [endLineNumber, endColumn] = positionAt(end);
      text = text.slice(0, start) + inserted + text.slice(end);
      return {
        range: { startLineNumber, startColumn, endLineNumber, endColumn },
        rangeOffset: start,
        rangeLength: end - start,
        text: inserted,
      };
    });
  return { text, changes };
}

/** As a Monaco model holds a text: one line break, and no leading BOM. */
function modelText(value: string) {
  let text = value.replace(/^\uFEFF/, "");
  // Monaco's own bug: it doubles a CR that is the whole text.
  if (text === "\r") text = "\r\r";
  const breaks = text.match(/\r\n|\r|\n/g) ?? [];
  if (new Set(breaks).size < 2 && breaks[0] !== "\r") return text;
  const withCr = breaks.filter((lineBreak) => lineBreak !== "\n").length;
  const eol = withCr > breaks.length / 2 ? "\r\n" : "\n";
  return text.replace(/\r\n|\r|\n/g, eol);
}

type ChangeListener = (event: ContentChangedEvent) => void;

interface MockEdit {
  text: string;
}

/** Monaco's message at the cursor (editor.contrib.messageController). */
export const mockShowMessage = vi.fn();
let mockSelectionText = "";
const selectionEmitters = new Set<() => void>();

export function __setMockSelectionText(text: string) {
  mockSelectionText = text;
  for (const emit of selectionEmitters) emit();
}

export function __resetMockMonacoState() {
  mockSelectionText = "";
  mockShowMessage.mockClear();
  selectionEmitters.clear();
}

function createMockEditor(container: HTMLElement, initialValue: string) {
  let value = modelText(initialValue);
  const changeListeners = new Set<ChangeListener>();
  const domNode = document.createElement("div");
  let scrollTop = 0;
  let scrollLeft = 0;
  domNode.setAttribute("data-testid", "mock-monaco-dom");
  container.appendChild(domNode);

  const getSelection = () => {
    return {
      startLineNumber: 1,
      startColumn: 1,
      endLineNumber: 1,
      endColumn: mockSelectionText.length + 1,
      isEmpty: () => mockSelectionText.length === 0,
    };
  };
  const selectionListeners = new Set<
    (event: { selection: ReturnType<typeof getSelection> }) => void
  >();
  const emitSelection = () => {
    for (const listener of selectionListeners) {
      listener({ selection: getSelection() });
    }
  };
  selectionEmitters.add(emitSelection);
  let versionId = 1;
  let alternativeVersionId = 1;
  type Version = [value: string, alternativeVersionId: number];
  const undoStack: Version[] = [];
  const redoStack: Version[] = [];
  /** One undo or redo of several edits, as Monaco groups typing. */
  const goBack = (
    from: Version[],
    to: Version[],
    steps: number,
    flags: { isUndoing: true } | { isRedoing: true },
  ) => {
    for (let i = 0; i < steps; i++) {
      const version = from.pop();
      if (!version) break;
      to.push([value, alternativeVersionId]);
      [value, alternativeVersionId] = version;
    }
    versionId++;
    for (const listener of changeListeners) listener(contentChanged([], flags));
  };
  const edit = (edits: readonly TextEdit[], isFlush = false) => {
    undoStack.push([value, alternativeVersionId]);
    redoStack.length = 0;
    const { text, changes } = editText(value, edits);
    value = text;
    alternativeVersionId = ++versionId;
    for (const listener of changeListeners)
      listener(contentChanged(changes, { isFlush }));
  };
  const model = {
    getFullModelRange: () => ({
      startLineNumber: 1,
      startColumn: 1,
      endLineNumber: 1,
      endColumn: value.length + 1,
    }),
    getLineCount: () => 1,
    getLineMaxColumn: () => value.length + 1,
    getLineContent: () => value,
    getEOL: () => "\n",
    getWordUntilPosition: (position: { column: number }) => ({
      word: "",
      startColumn: position.column,
      endColumn: position.column,
    }),
    getPositionAt: (offset: number) => ({ lineNumber: 1, column: offset + 1 }),
    getOffsetAt: (position: { column: number }) => position.column - 1,
    getValueInRange: () => mockSelectionText || value,
    getVersionId: () => versionId,
    getAlternativeVersionId: () => alternativeVersionId,
  };

  return {
    getValue: () => value,
    setValue: (nextValue: string) =>
      edit([[0, value.length, modelText(nextValue)]], true),
    /** Edits from the keyboard, in one step. */
    type: (...edits: TextEdit[]) => edit(edits),
    undo: (steps = 1) =>
      goBack(undoStack, redoStack, steps, { isUndoing: true }),
    redo: (steps = 1) =>
      goBack(redoStack, undoStack, steps, { isRedoing: true }),
    updateOptions: () => {},
    getModel: () => model,
    getSelection,
    getSelections(this: {
      getSelection: () => ReturnType<typeof getSelection>;
    }) {
      return [this.getSelection()];
    },
    getPosition: () => ({ lineNumber: 1, column: value.length + 1 }),
    setPosition: (_position: { lineNumber: number; column: number }) =>
      __setMockSelectionText(""),
    setSelection: (selection: Selection) => {
      const offsetAt = (lineNumber: number, column: number) =>
        value
          .split("\n")
          .slice(0, lineNumber - 1)
          .join("\n").length +
        (lineNumber > 1 ? 1 : 0) +
        column -
        1;
      const start = offsetAt(
        selection.selectionStartLineNumber,
        selection.selectionStartColumn,
      );
      const end = offsetAt(
        selection.positionLineNumber,
        selection.positionColumn,
      );
      __setMockSelectionText(
        value.slice(Math.min(start, end), Math.max(start, end)),
      );
    },
    revealPosition: () => {},
    focus: () => {},
    layout: () => {},
    getScrollTop: () => scrollTop,
    getScrollLeft: () => scrollLeft,
    setScrollTop: (next: number) => {
      scrollTop = next;
    },
    setScrollLeft: (next: number) => {
      scrollLeft = next;
    },
    addAction: (_descriptor: {
      id: string;
      label: string;
      precondition?: string;
      keybindings?: number[];
      keybindingContext?: string;
      run: () => void;
    }) => ({ dispose: () => {} }),
    trigger: () => {},
    getContribution: () => ({ showMessage: mockShowMessage }),
    getDomNode: () => domNode,
    getOption: () => false,
    executeEdits: (_source: string, edits: MockEdit[]) => {
      const nextText = edits[0]?.text;
      if (nextText === undefined) {
        return;
      }

      const start = mockSelectionText ? value.indexOf(mockSelectionText) : 0;
      const end = mockSelectionText
        ? start + mockSelectionText.length
        : value.length;
      edit([[start, end, nextText]]);
    },
    pushUndoStop: () => {},
    onDidChangeModelContent: (listener: ChangeListener) => {
      changeListeners.add(listener);
      return {
        dispose: () => {
          changeListeners.delete(listener);
        },
      };
    },
    onDidChangeCursorSelection: (
      listener: (event: { selection: ReturnType<typeof getSelection> }) => void,
    ) => {
      selectionListeners.add(listener);
      return {
        dispose: () => {
          selectionListeners.delete(listener);
        },
      };
    },
    dispose: () => {
      changeListeners.clear();
      selectionListeners.clear();
      selectionEmitters.delete(emitSelection);
      domNode.remove();
    },
  };
}

export const editor = {
  create: (container: HTMLElement, options: { value?: string }) =>
    createMockEditor(container, options.value ?? ""),
  defineTheme: () => {},
  setTheme: () => {},
  setModelLanguage: () => {},
  EditorOption: {
    readOnly: 1,
  },
};

export const languages = {
  registerCompletionItemProvider: () => ({ dispose: () => {} }),
  CompletionItemKind: {
    Class: 0,
    Field: 1,
    Function: 2,
    Keyword: 3,
    Module: 4,
    Value: 5,
  },
};

export const KeyMod = {
  CtrlCmd: 1 << 11,
  Shift: 1 << 10,
  Alt: 1 << 9,
};

export const KeyCode = {
  Enter: 3,
  KeyC: 33,
  KeyF: 36,
  KeyV: 52,
  KeyX: 54,
  F5: 63,
};

export class Selection {
  constructor(
    public selectionStartLineNumber: number,
    public selectionStartColumn: number,
    public positionLineNumber: number,
    public positionColumn: number,
  ) {}
}
