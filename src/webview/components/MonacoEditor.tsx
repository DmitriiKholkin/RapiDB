import * as monaco from "monaco-editor";
import type React from "react";
import {
  forwardRef,
  useCallback,
  useEffect,
  useImperativeHandle,
  useRef,
  useState,
} from "react";
import * as sqlFormatter from "sql-formatter";
import { formatSqlWithinBudget } from "../../shared/sqlFormatBudget";
import type { ClipboardTextPayload } from "../../shared/webviewContracts";
import type { QueryEditorSqlDialect } from "../../shared/webviewContracts/query";
import type { ClipboardWrittenPayload } from "../../shared/webviewContracts/table";
import type { SchemaObject } from "../store";
import { cssVar } from "../utils/cssVar";
import { formatJsonPreservingTokens } from "../utils/jsonFormatting";
import { focusWhenPresent, nothingHasFocus } from "../utils/lateFocus";
import { onMessage, postMessage } from "../utils/messaging";
import { hasPostgresStringContinuation } from "../utils/postgresStringContinuation";
import {
  buildSqlCompletionSuggestions,
  type SqlCompletionSuggestionKind,
} from "../utils/sqlCompletionSuggestions";
import {
  contextMenuItemBaseStyle,
  contextMenuSurfaceStyle,
  useContextMenuDismiss,
} from "./contextMenu";
import {
  buildClipboardData,
  buildPasteEdits,
  type EditorClipboardData,
  followEdit,
  type OffsetRange,
  rememberClipboardData,
  toPlainRange,
} from "./monacoClipboard";

type MonacoHostWindow = Window & {
  __monacoEnvSet?: boolean;
};

type MonacoHostGlobal = typeof globalThis & {
  MonacoEnvironment?: {
    getWorker(): Worker;
  };
};

interface TrackedPasteOperation
  extends monaco.editor.IIdentifiedSingleEditOperation {
  identifier: { major: number; minor: number };
  _isTracked: true;
}

type IdentifiedInverseEdit = monaco.editor.IValidEditOperation & {
  identifier?: TrackedPasteOperation["identifier"] | null;
};

/** Monaco's own notice at the cursor, which it also announces. */
interface MessageContribution extends monaco.editor.IEditorContribution {
  showMessage(message: string, position: monaco.IPosition): void;
}

const monacoWindow = window as MonacoHostWindow;
const monacoGlobal = self as MonacoHostGlobal;

if (!monacoWindow.__monacoEnvSet) {
  monacoWindow.__monacoEnvSet = true;
  monacoGlobal.MonacoEnvironment = {
    getWorker(): Worker {
      const blob = new Blob(["self.onmessage=function(){}"], {
        type: "application/javascript",
      });
      const url = URL.createObjectURL(blob);
      const worker = new Worker(url);

      URL.revokeObjectURL(url);
      return worker;
    },
  };
}

const RAPIDB_THEME = "rapidb-vscode";

function themeBase(): "vs-dark" | "vs" | "hc-black" | "hc-light" {
  const k = document.body.dataset.vscodeThemeKind ?? "";
  if (k === "vscode-high-contrast") {
    return "hc-black";
  }
  if (k === "vscode-high-contrast-light") {
    return "hc-light";
  }
  if (k === "vscode-light") {
    return "vs";
  }
  return "vs-dark";
}

function applyVSCodeTheme(): void {
  const base = themeBase();
  const isLight = base === "vs" || base === "hc-light";

  monaco.editor.defineTheme(RAPIDB_THEME, {
    base,
    inherit: true,

    rules: [],

    colors: {
      "editor.background":
        cssVar("--vscode-editor-background") ||
        (isLight ? "#ffffff" : "#1e1e1e"),
      "editor.foreground":
        cssVar("--vscode-editor-foreground") ||
        (isLight ? "#000000" : "#d4d4d4"),
    },
  });

  monaco.editor.setTheme(RAPIDB_THEME);
}

let providerDisposable: monaco.IDisposable | null = null;

const schemaGetterByModel = new WeakMap<
  monaco.editor.ITextModel,
  () => SchemaObject[]
>();

function monacoCompletionKindFor(
  kind: SqlCompletionSuggestionKind,
): monaco.languages.CompletionItemKind {
  switch (kind) {
    case "class":
      return monaco.languages.CompletionItemKind.Class;
    case "field":
      return monaco.languages.CompletionItemKind.Field;
    case "function":
      return monaco.languages.CompletionItemKind.Function;
    case "keyword":
      return monaco.languages.CompletionItemKind.Keyword;
    case "module":
      return monaco.languages.CompletionItemKind.Module;
    default:
      return monaco.languages.CompletionItemKind.Value;
  }
}

function ensureCompletionProvider() {
  if (providerDisposable) {
    return;
  }

  providerDisposable = monaco.languages.registerCompletionItemProvider("sql", {
    triggerCharacters: [" ", ".", "(", ","],

    provideCompletionItems(model, position) {
      const schema = schemaGetterByModel.get(model)?.() ?? [];

      const word = model.getWordUntilPosition(position);
      const range: monaco.IRange = {
        startLineNumber: position.lineNumber,
        endLineNumber: position.lineNumber,
        startColumn: word.startColumn,
        endColumn: word.endColumn,
      };

      const lineUpToCursor = model
        .getLineContent(position.lineNumber)
        .slice(0, position.column - 1);
      return {
        // Monaco owns the item and its cursor range. Keep cached descriptors
        // independent of earlier requests, including those from other models.
        suggestions: buildSqlCompletionSuggestions(schema, lineUpToCursor).map(
          (item) => ({
            label: item.label,
            detail: item.detail,
            insertText: item.insertText,
            sortText: item.sortText,
            kind: monacoCompletionKindFor(item.kind),
            range,
          }),
        ),
      };
    },
  });
}

function getSelectionOrValueFromEditor(
  editor: monaco.editor.IStandaloneCodeEditor,
): string | null {
  const model = editor.getModel();
  const selections = (editor.getSelections() ?? []).filter(
    (selection) => !selection.isEmpty(),
  );
  if (!model || selections.length === 0) {
    return editor.getValue();
  }
  if (selections.length > 1) {
    return null;
  }
  return model.getValueInRange(selections[0]);
}

/** A paste or cut that waits for the clipboard, which only the host can use. */
interface PendingClipboardEdit {
  action: "paste" | "cut";
  requestId: string;
  model: monaco.editor.ITextModel | null;
  /** Kept in place while the text changes; null once that place is gone. */
  ranges: OffsetRange[] | null;
  /** The user typed or selected something since, so the cursor is theirs. */
  cursorMoved: boolean;
}

// How long Apply or Run waits for the host, and when it says that it waits.
const CLIPBOARD_TIMEOUT_MS = 5000;
const CLIPBOARD_SLOW_MS = 300;

export interface MonacoEditorHandle {
  getValue(): string;
  getSelectionOrValue(): string | null;
  setValue(v: string): void;
  clearValue(): void;
  /**
   * undefined when no paste or cut waits for the clipboard. Otherwise resolves
   * to null once the text includes them all, or to a sentence that says why the
   * text is not the one the user meant: one failed, the host did not answer, or
   * the user changed the text or selection, or asked for another paste or cut,
   * meanwhile. onSlow runs when the wait is long enough to show. Never resolves
   * after an unmount.
   */
  finishClipboard(onSlow: () => void): Promise<string | null> | undefined;

  format(dialect?: string): string | null;
  focus(): void;
  layout(): void;

  placeCursor(options?: { reveal?: boolean; preserveViewport?: boolean }): void;
  selectAllKeepCursorEndScrollTop(): void;
}

const ORACLE_Q_QUOTE_CLOSERS: Readonly<Record<string, string>> = {
  "[": "]",
  "{": "}",
  "(": ")",
  "<": ">",
};

type TextSpan = readonly [start: number, end: number];

/** "/" lines and q-quoted literals outside Oracle comments and literals. */
function scanOracleText(sql: string): {
  slashLines: TextSpan[];
  qQuotes: TextSpan[];
  unterminatedQQuote: boolean;
} {
  const slashLines: TextSpan[] = [];
  const qQuotes: TextSpan[] = [];
  let unterminatedQQuote = false;
  const slashLine = /[ \t]*\/[ \t]*(?=\r?\n|$)/y;
  let i = 0;
  const skipTo = (end: number) => {
    i = end < 0 ? sql.length : end;
  };
  while (i < sql.length) {
    if (i === 0 || sql[i - 1] === "\n") {
      slashLine.lastIndex = i;
      if (slashLine.test(sql)) {
        slashLines.push([i, slashLine.lastIndex]);
        i = slashLine.lastIndex;
        continue;
      }
    }
    const rest = sql.slice(i, i + 3);
    const qQuote = /^[nN]?[qQ]'/.exec(rest);
    if (rest.startsWith("--")) skipTo(sql.indexOf("\n", i));
    else if (rest.startsWith("/*")) {
      const end = sql.indexOf("*/", i + 2);
      skipTo(end < 0 ? end : end + 2);
    } else if (qQuote && !/[\w$#]/.test(sql[i - 1] ?? "")) {
      const open = i + qQuote[0].length;
      const close = ORACLE_Q_QUOTE_CLOSERS[sql[open]] ?? sql[open];
      const end = sql.indexOf(`${close}'`, open + 1);
      if (end < 0) unterminatedQQuote = true;
      else qQuotes.push([i, end + 2]);
      skipTo(end < 0 ? end : end + 2);
    } else if (sql[i] === "'" || sql[i] === '"') {
      const quote = sql[i];
      let j = i + 1;
      while (j < sql.length && !(sql[j] === quote && sql[j + 1] !== quote)) {
        j += sql[j] === quote ? 2 : 1;
      }
      skipTo(j + 1);
    } else i++;
  }
  return { slashLines, qQuotes, unterminatedQQuote };
}

/** Splits at "/" lines, but not inside Oracle comments and literals. */
function splitAtSqlPlusSlashLines(sql: string): string[] {
  const parts: string[] = [];
  let start = 0;
  for (const [lineStart, lineEnd] of scanOracleText(sql).slashLines) {
    parts.push(sql.slice(start, lineStart));
    start = lineEnd;
  }
  parts.push(sql.slice(start));
  return parts;
}

/**
 * sql-formatter splits a multi-line q'[...]' after the q, which changes the
 * literal. Formats with each q-quoted literal swapped for a placeholder name
 * and puts the literals back verbatim, or refuses.
 */
function formatOracleKeepingQQuotes(
  sql: string,
  format: (masked: string) => string,
): { result: string } | { error: string } {
  const { qQuotes, unterminatedQQuote } = scanOracleText(sql);
  if (unterminatedQQuote) {
    return {
      error:
        "The script has an unterminated q'...' literal, so it was not formatted.",
    };
  }
  let prefix = "rapidb_qlit";
  while (sql.toLowerCase().includes(prefix)) prefix += "x";
  let masked = sql;
  for (const [index, [start, end]] of [...qQuotes.entries()].reverse()) {
    masked = `${masked.slice(0, start)}${prefix}${index}_${masked.slice(end)}`;
  }
  let result = format(masked);
  for (const [index, [start, end]] of qQuotes.entries()) {
    const pieces = result.split(`${prefix}${index}_`);
    if (pieces.length !== 2) {
      return {
        error:
          "RapiDB could not format the script without changing a q'...' literal, so it was not formatted.",
      };
    }
    result = pieces.join(sql.slice(start, end));
  }
  return { result };
}

export function formatSQLOrError(
  sql: string,
  dialect = "sql",
): { result: string } | { error: string } {
  if (!sql.trim()) {
    return { result: sql };
  }
  if (dialect === "postgresql" && hasPostgresStringContinuation(sql)) {
    return { result: sql };
  }
  const formatPart = (part: string) =>
    formatSqlWithinBudget(sqlFormatter, part, {
      language: dialect as QueryEditorSqlDialect,
      tabWidth: 2,
      keywordCase: "upper",
      linesBetweenQueries: 1,
      indentStyle: "standard",
    });
  try {
    if (dialect === "plsql") {
      // sql-formatter reads a SQL*Plus "/" line as division and joins it to
      // the next statement, which Oracle then cannot run.
      return formatOracleKeepingQQuotes(sql, (masked) =>
        splitAtSqlPlusSlashLines(masked)
          .map((part) => (part.trim() ? formatPart(part) : ""))
          .join("\n/\n")
          .trim(),
      );
    }
    const result = formatPart(sql);
    return { result };
  } catch (err: unknown) {
    const message = err instanceof Error ? err.message : String(err);
    // After the first line sql-formatter lists its grammar rules: 78 KB for one
    // missing bracket, megabytes for nested ones.
    return { error: message.split("\n", 1)[0].slice(0, 300) };
  }
}

export function formatJSONOrError(
  input: string,
): { result: string } | { error: string } {
  return formatJsonPreservingTokens(input);
}

function formatEditorValueOrError(options: {
  value: string;
  language: string;
  dialect?: string;
}): { result: string } | { error: string } | null {
  const { value, language, dialect } = options;

  if (language === "sql") {
    return formatSQLOrError(value, dialect ?? "sql");
  }

  if (language === "json") {
    return formatJSONOrError(value);
  }

  return null;
}

/** What changed the text. The model already holds the new text. */
export interface TextEdit {
  event: monaco.editor.IModelContentChangedEvent;
  model: monaco.editor.ITextModel;
  previous: string;
}

interface Props {
  /**
   * The editor owns its text. A changed initialValue replaces that text, the
   * undo history and the cursor, so pass only a value from outside. Text that
   * came from onChange would arrive late and overwrite newer keys.
   */
  initialValue?: string;
  schema?: SchemaObject[];
  dialect?: string;
  language?: string;
  onChange?: (value: string, edit: TextEdit) => void;
  onReady?: () => void;
  onSelectionChange?: () => void;
  onExecute?: (value: string | null) => void;
  height?: string | number;
  readOnly?: boolean;
  allowFormatting?: boolean;
  ariaLabel?: string;
}

interface ContextMenuState {
  x: number;
  y: number;
  hasSelection: boolean;
  readOnly: boolean;
}

/** Whether an event belongs to a widget, as the Find box, not to the text. */
function isWidgetTarget(target: EventTarget | null): boolean {
  return (
    target instanceof Element &&
    (target.closest(".overlayWidgets, .contentWidgets") !== null ||
      target instanceof HTMLInputElement ||
      (target instanceof HTMLTextAreaElement &&
        !target.matches(".inputarea, .ime-text-area")))
  );
}

export const MonacoEditor = forwardRef<MonacoEditorHandle, Props>(
  function MonacoEditor(
    {
      initialValue = "",
      schema = [],
      dialect = "sql",
      language = "sql",
      onChange,
      onReady,
      onSelectionChange,
      onExecute,
      height = "100%",
      readOnly = false,
      allowFormatting = true,
      ariaLabel = "SQL editor",
    },
    ref,
  ) {
    const rootRef = useRef<HTMLDivElement>(null);
    const containerRef = useRef<HTMLDivElement>(null);
    const editorRef = useRef<monaco.editor.IStandaloneCodeEditor | null>(null);
    const initialValueRef = useRef(initialValue);
    const onChangeRef = useRef(onChange);
    const onReadyRef = useRef(onReady);
    const onSelectionChangeRef = useRef(onSelectionChange);
    const onExecuteRef = useRef(onExecute);
    const readOnlyRef = useRef(readOnly);
    const allowFormattingRef = useRef(allowFormatting);
    const ariaLabelRef = useRef(ariaLabel);
    const languageRef = useRef(language);
    const suppressChangeEventRef = useRef(false);
    const hasSelectionRef = useRef<() => boolean>(() => false);
    const copySelectionRef = useRef<() => void>(() => {});
    const cutSelectionRef = useRef<() => void>(() => {});
    const pasteClipboardRef = useRef<() => void>(() => {});
    const finishClipboardRef = useRef<MonacoEditorHandle["finishClipboard"]>(
      () => undefined,
    );
    const [contextMenu, setContextMenu] = useState<ContextMenuState | null>(
      null,
    );
    const [hoveredItem, setHoveredItem] = useState<
      "copy" | "cut" | "paste" | null
    >(null);
    const menuRef = useRef<HTMLDivElement>(null);
    const cancelFocusRef = useRef<() => void>(undefined);

    const closeContextMenu = useCallback(() => {
      setHoveredItem(null);
      setContextMenu(null);
    }, []);

    const runContextAction = (action: () => void) => {
      action();
      closeContextMenu();
      editorRef.current?.focus();
    };

    useEffect(() => {
      initialValueRef.current = initialValue;
    }, [initialValue]);

    useEffect(() => {
      onChangeRef.current = onChange;
    }, [onChange]);

    useEffect(() => {
      onReadyRef.current = onReady;
    }, [onReady]);

    useEffect(() => {
      onSelectionChangeRef.current = onSelectionChange;
    }, [onSelectionChange]);

    useEffect(() => {
      onExecuteRef.current = onExecute;
    }, [onExecute]);

    useEffect(() => {
      readOnlyRef.current = readOnly;
      editorRef.current?.updateOptions({
        readOnly,
        domReadOnly: readOnly,
      });
    }, [readOnly]);

    useEffect(() => {
      allowFormattingRef.current = allowFormatting;
    }, [allowFormatting]);

    useEffect(() => {
      ariaLabelRef.current = ariaLabel;
      editorRef.current?.updateOptions({
        ariaLabel,
      });
    }, [ariaLabel]);

    useEffect(() => {
      const editor = editorRef.current;
      if (!editor) {
        return;
      }
      if (editor.getValue() !== initialValue) {
        suppressChangeEventRef.current = true;
        try {
          editor.setValue(initialValue);
        } finally {
          suppressChangeEventRef.current = false;
        }
      }
    }, [initialValue]);

    const schemaRef = useRef<SchemaObject[]>([]);
    useEffect(() => {
      schemaRef.current = schema;
    }, [schema]);

    const dialectRef = useRef(dialect);
    useEffect(() => {
      dialectRef.current = dialect;
    }, [dialect]);

    useEffect(() => {
      languageRef.current = language;
      const editor = editorRef.current;
      if (editor) {
        const model = editor.getModel();
        if (model) {
          monaco.editor.setModelLanguage(model, language);
        }
      }
    }, [language]);

    useImperativeHandle(ref, () => ({
      getValue: () => editorRef.current?.getValue() ?? "",
      getSelectionOrValue: () => {
        const editor = editorRef.current;
        if (!editor) return "";
        return getSelectionOrValueFromEditor(editor);
      },
      setValue: (v) => editorRef.current?.setValue(v),
      clearValue: () => {
        const editor = editorRef.current;
        const model = editor?.getModel();
        if (!editor || !model || model.getValueLength() === 0) return;
        editor.pushUndoStop();
        editor.executeEdits("rapidb-clear-query", [
          { range: model.getFullModelRange(), text: "" },
        ]);
        editor.pushUndoStop();
      },
      finishClipboard: (onSlow) => finishClipboardRef.current(onSlow),
      format: (requestedDialect?: string) => {
        const editor = editorRef.current;
        if (
          !editor ||
          !allowFormattingRef.current ||
          editor.getOption(monaco.editor.EditorOption.readOnly)
        ) {
          return null;
        }
        const model = editor.getModel();
        if (!model) {
          return null;
        }
        const raw = editor.getValue();
        const out = formatEditorValueOrError({
          value: raw,
          language: languageRef.current,
          dialect: requestedDialect ?? dialectRef.current,
        });
        if (!out) {
          return null;
        }
        if ("error" in out) {
          return out.error;
        }
        if (out.result === raw) {
          return null;
        }
        editor.pushUndoStop();
        editor.executeEdits("format-sql", [
          {
            range: model.getFullModelRange(),
            text: out.result,
            forceMoveMarkers: true,
          },
        ]);
        editor.pushUndoStop();
        return null;
      },
      focus: () => editorRef.current?.focus(),
      layout: () => editorRef.current?.layout(),
      placeCursor: (options) => {
        const editor = editorRef.current;
        if (!editor) {
          return;
        }
        const model = editor.getModel();
        if (!model) {
          editor.focus();
          return;
        }
        const content = editor.getValue();
        let position: monaco.IPosition;
        if (!content.trim()) {
          position = { lineNumber: 1, column: 1 };
        } else {
          const lastLine = model.getLineCount();
          position = {
            lineNumber: lastLine,
            column: model.getLineMaxColumn(lastLine),
          };
        }

        const preserveViewport = options?.preserveViewport ?? false;
        const scrollTop = preserveViewport ? editor.getScrollTop() : null;
        const scrollLeft = preserveViewport ? editor.getScrollLeft() : null;

        editor.setPosition(position);
        // Can run long after the tab opened, as after formatting on open.
        cancelFocusRef.current?.();
        if (document.hasFocus()) editor.focus();
        else
          cancelFocusRef.current = focusWhenPresent(() => {
            if (nothingHasFocus()) editor.focus();
          });

        if (options?.reveal ?? true) {
          editor.revealPosition(position);
        }

        if (preserveViewport) {
          if (scrollTop !== null) {
            editor.setScrollTop(scrollTop);
          }
          if (scrollLeft !== null) {
            editor.setScrollLeft(scrollLeft);
          }
        }
      },
      selectAllKeepCursorEndScrollTop: () => {
        const editor = editorRef.current;
        if (!editor) {
          return;
        }
        const model = editor.getModel();
        if (!model) {
          editor.focus();
          return;
        }

        const lastLine = model.getLineCount();
        const lastColumn = model.getLineMaxColumn(lastLine);
        editor.setSelection(new monaco.Selection(1, 1, lastLine, lastColumn));
        editor.setScrollTop(0);
        editor.setScrollLeft(0);
        editor.focus();
      },
    }));

    useEffect(() => {
      if (!containerRef.current) {
        return;
      }

      ensureCompletionProvider();

      applyVSCodeTheme();

      const editor = monaco.editor.create(containerRef.current, {
        value: initialValueRef.current,
        language: languageRef.current,
        theme: RAPIDB_THEME,
        ariaLabel: ariaLabelRef.current,
        fontSize: parseInt(
          getComputedStyle(document.body).getPropertyValue(
            "--vscode-editor-font-size",
          ) || "13",
          10,
        ),
        fontFamily:
          getComputedStyle(document.body)
            .getPropertyValue("--vscode-editor-font-family")
            .trim() || "Menlo, Monaco, 'Courier New', monospace",
        lineNumbers: "on",
        minimap: { enabled: false },
        scrollBeyondLastLine: false,
        automaticLayout: true,
        wordWrap: "on",
        tabSize: 2,
        insertSpaces: true,
        renderWhitespace: "selection",
        cursorBlinking: "smooth",
        smoothScrolling: true,
        contextmenu: false,
        // Monaco's own paste handler sees a paste event before nativePaste does
        // and inserts the text later, where finishClipboard cannot wait for it.
        pasteAs: { enabled: false },
        // Monaco 0.53 inserts text dropped from outside as a snippet with a
        // literal "$0" at its end. Moving a selection by dragging still works.
        dropIntoEditor: { enabled: false },
        folding: true,
        scrollbar: { verticalScrollbarSize: 8, horizontalScrollbarSize: 8 },
        overviewRulerLanes: 0,
        hideCursorInOverviewRuler: true,
        padding: { top: 8, bottom: 8 },
        suggestOnTriggerCharacters: true,
        quickSuggestions: { other: true, comments: false, strings: false },
        suggest: { showKeywords: true, showWords: false, filterGraceful: true },
        readOnly: readOnlyRef.current,
        domReadOnly: readOnlyRef.current,
      });
      editorRef.current = editor;

      const editorModel = editor.getModel();
      const getSchema = () => schemaRef.current;
      if (editorModel) {
        schemaGetterByModel.set(editorModel, getSchema);
      }

      const getEditorSelections = (): monaco.Selection[] => {
        const selections = editor.getSelections();
        if (selections && selections.length > 0) {
          return selections;
        }
        const selection = editor.getSelection();
        return selection ? [selection] : [];
      };

      const getInsertRanges = (): monaco.IRange[] => {
        const selections = getEditorSelections();
        if (selections.length > 0) {
          return selections.map(toPlainRange);
        }
        const pos = editor.getPosition() ?? { lineNumber: 1, column: 1 };
        return [
          {
            startLineNumber: pos.lineNumber,
            startColumn: pos.column,
            endLineNumber: pos.lineNumber,
            endColumn: pos.column,
          },
        ];
      };

      const getClipboardData = (): EditorClipboardData | null => {
        const model = editor.getModel();
        const selections = getEditorSelections();
        if (!model || selections.length === 0) {
          return null;
        }
        return buildClipboardData(model, selections.map(toPlainRange));
      };

      const insertText = (
        text: string,
        ranges: monaco.IRange[],
        keepCursor: boolean,
      ) => {
        const model = editor.getModel();
        if (!model) {
          editor.trigger("keyboard", "type", { text });
          return;
        }
        const edits = buildPasteEdits(text, ranges);
        // Pushing the markers would move the start of a selection made since
        // behind the pasted text, and Run would leave that text out.
        const growSelection =
          keepCursor &&
          getEditorSelections().some((selection) => !selection.isEmpty());
        const operations = edits.map(
          ({ range, text: editText }, index): TrackedPasteOperation => ({
            range,
            text: editText,
            forceMoveMarkers: !growSelection,
            identifier: { major: index, minor: 0 },
            _isTracked: true,
          }),
        );
        editor.pushUndoStop();
        const cursorAfterPaste = (
          inverseEdits: monaco.editor.IValidEditOperation[],
        ) => {
          const insertedRanges = new Map<number, monaco.Range>();
          for (const edit of inverseEdits as IdentifiedInverseEdit[]) {
            if (edit.identifier?.minor === 0) {
              insertedRanges.set(edit.identifier.major, edit.range);
            }
          }
          const selections: monaco.Selection[] = [];
          for (const [index, edit] of edits.entries()) {
            const range = insertedRanges.get(index);
            if (!range) return null;
            const column = edit.keepColumn ?? range.endColumn;
            selections.push(
              new monaco.Selection(
                range.endLineNumber,
                column,
                range.endLineNumber,
                column,
              ),
            );
          }
          return selections;
        };
        editor.executeEdits(
          "paste",
          operations,
          keepCursor ? undefined : cursorAfterPaste,
        );
        editor.pushUndoStop();
        const newPos = editor.getPosition();
        if (newPos && !keepCursor) {
          editor.revealPosition(newPos);
        }
      };

      const showNotice = (message: string) => {
        const position = editor.getPosition();
        if (position)
          editor
            .getContribution<MessageContribution>(
              "editor.contrib.messageController",
            )
            ?.showMessage(message, position);
      };

      const clipboardRecipient = `monaco:${crypto.randomUUID()}`;
      // In the order the user asked for them.
      const pendingEdits: PendingClipboardEdit[] = [];
      // Asked for and done since the queue was last empty: a problem with one
      // must not say that nothing was pasted.
      let askedEdits = 0;
      let doneEdits = 0;
      let applyingEdit: PendingClipboardEdit | null = null;
      let wait: {
        end: (problem: string | null) => void;
        timers: ReturnType<typeof setTimeout>[];
      } | null = null;
      const endWait = (problem: string | null) => {
        for (const timer of wait?.timers ?? []) clearTimeout(timer);
        wait?.end(problem);
        wait = null;
      };
      const endWaitForChange = () =>
        endWait(
          "The text or selection changed while RapiDB waited for the clipboard.",
        );
      const userChangedEditor = () => {
        for (const pending of pendingEdits) pending.cursorMoved = true;
        endWaitForChange();
      };
      const awaitClipboard = (
        action: PendingClipboardEdit["action"],
        ranges: monaco.IRange[],
      ) => {
        // Asked for after Apply or Run, so not part of what they act on.
        endWaitForChange();
        if (pendingEdits.length === 0) askedEdits = doneEdits = 0;
        askedEdits++;
        const model = editor.getModel();
        const requestId = crypto.randomUUID();
        const offsetAt = (lineNumber: number, column: number) =>
          model?.getOffsetAt({ lineNumber, column }) ?? 0;
        pendingEdits.push({
          action,
          requestId,
          model,
          ranges: ranges.map((range) => [
            offsetAt(range.startLineNumber, range.startColumn),
            offsetAt(range.endLineNumber, range.endColumn),
          ]),
          cursorMoved: false,
        });
        return { requestId, recipient: clipboardRecipient };
      };
      /**
       * Ends one paste or cut: `apply` does it where it belongs now, unless
       * `failure` or a change of the text says that it cannot be done.
       */
      const settleClipboard = (
        action: PendingClipboardEdit["action"],
        payload: { requestId?: string; recipient?: string },
        failure: string | null,
        apply: (ranges: monaco.IRange[], cursorMoved: boolean) => void,
      ) => {
        const pending = pendingEdits.find(
          (edit) =>
            edit.action === action && edit.requestId === payload.requestId,
        );
        if (!pending || payload.recipient !== clipboardRecipient) return;
        const model = editor.getModel();
        const ranges =
          model && model === pending.model && !readOnlyRef.current
            ? pending.ranges
            : null;
        if (model && ranges && !failure) {
          applyingEdit = pending;
          try {
            apply(
              ranges.map(([start, end]) => {
                const from = model.getPositionAt(start);
                const to = model.getPositionAt(end);
                return {
                  startLineNumber: from.lineNumber,
                  startColumn: from.column,
                  endLineNumber: to.lineNumber,
                  endColumn: to.column,
                };
              }),
              pending.cursorMoved,
            );
          } finally {
            applyingEdit = null;
          }
        }
        const missed =
          doneEdits === 0 && pendingEdits.length === 1
            ? action === "paste"
              ? "nothing was pasted"
              : "nothing was cut"
            : `one ${action} was not done`;
        pendingEdits.splice(pendingEdits.indexOf(pending), 1);
        if (ranges && !failure) doneEdits++;
        const problem = failure
          ? `${failure}, so ${missed}.`
          : ranges
            ? null
            : action === "paste"
              ? `The text changed before the paste arrived, so ${missed}.`
              : "The text changed before it was cut, so it was copied but not removed.";
        if (!problem) {
          if (pendingEdits.length === 0) endWait(null);
        } else if (wait) {
          endWait(problem);
        } else if (!failure) {
          showNotice(problem);
        }
      };
      const requestClipboard = () => {
        postMessage(
          "readClipboard",
          awaitClipboard("paste", getInsertRanges()),
        );
      };
      const unsubClipboard = onMessage<ClipboardTextPayload>(
        "clipboardText",
        (payload) => {
          settleClipboard(
            "paste",
            payload,
            payload.text === ""
              ? "The clipboard is empty or could not be read"
              : null,
            // The editor had the focus when the paste was asked for. If it is
            // elsewhere now, the user moved it there.
            (ranges, cursorMoved) =>
              insertText(payload.text, ranges, cursorMoved),
          );
        },
      );
      const unsubClipboardWritten = onMessage<ClipboardWrittenPayload>(
        "clipboardWritten",
        (payload) => {
          settleClipboard(
            "cut",
            payload,
            payload.success ? null : "The clipboard could not be written",
            (ranges) => {
              editor.pushUndoStop();
              editor.executeEdits(
                "native-cut",
                ranges.map((range) => ({
                  range,
                  text: "",
                  forceMoveMarkers: true,
                })),
              );
              editor.pushUndoStop();
            },
          );
        },
      );
      finishClipboardRef.current = (onSlow) => {
        if (pendingEdits.length === 0) return undefined;
        return new Promise((end) => {
          wait = {
            end,
            timers: [
              setTimeout(onSlow, CLIPBOARD_SLOW_MS),
              setTimeout(() => {
                // A later answer must not change the text behind the user's back.
                pendingEdits.length = 0;
                endWait(
                  `VS Code did not answer within ${CLIPBOARD_TIMEOUT_MS / 1000} seconds, so ${
                    doneEdits === 0
                      ? "nothing was pasted or cut"
                      : `only ${doneEdits} of ${askedEdits} pastes and cuts ${doneEdits === 1 ? "was" : "were"} done`
                  }.`,
                );
              }, CLIPBOARD_TIMEOUT_MS),
            ],
          };
        });
      };

      const domNode = editor.getDomNode();
      const nativePaste = (e: ClipboardEvent) => {
        if (readOnlyRef.current || isWidgetTarget(e.target)) {
          return;
        }
        e.preventDefault();
        e.stopImmediatePropagation();
        // The event has the text (on Linux also that of a middle click, which
        // the host cannot read): no need to wait for the host.
        const text = e.clipboardData?.getData("text/plain");
        if (text) {
          insertText(text, getInsertRanges(), false);
          askedEdits++;
          doneEdits++;
        } else requestClipboard();
      };

      const getExecText = () => getSelectionOrValueFromEditor(editor);
      const hasSelection = () =>
        getEditorSelections().some((selection) => !selection.isEmpty());
      const writeClipboardThenDelete = (data: EditorClipboardData) => {
        rememberClipboardData(data);
        postMessage("writeClipboard", {
          text: data.text,
          ...awaitClipboard("cut", data.cutRanges),
        });
      };
      const copySelection = () => {
        const data = getClipboardData();
        if (!data) {
          return false;
        }
        rememberClipboardData(data);
        postMessage("writeClipboard", { text: data.text });
        return true;
      };
      const cutSelection = () => {
        if (readOnlyRef.current) {
          return false;
        }
        const data = getClipboardData();
        if (!data) {
          return false;
        }
        writeClipboardThenDelete(data);
        return true;
      };
      const pasteClipboard = () => {
        if (readOnlyRef.current) {
          return;
        }
        requestClipboard();
      };

      hasSelectionRef.current = hasSelection;
      copySelectionRef.current = copySelection;
      cutSelectionRef.current = cutSelection;
      pasteClipboardRef.current = pasteClipboard;

      const nativeCopy = (e: ClipboardEvent) => {
        if (isWidgetTarget(e.target)) {
          return;
        }
        if (!copySelection()) {
          return;
        }
        e.preventDefault();
        e.stopImmediatePropagation();
      };
      const nativeCut = (e: ClipboardEvent) => {
        if (isWidgetTarget(e.target)) {
          return;
        }
        if (!cutSelection()) {
          return;
        }
        e.preventDefault();
        e.stopImmediatePropagation();
      };

      const actionDisposables = [
        editor.addAction({
          id: "rapidb.copy",
          label: "RapiDB: Copy",
          keybindings: [monaco.KeyMod.CtrlCmd | monaco.KeyCode.KeyC],
          keybindingContext: "editorTextFocus",
          run: () => {
            copySelection();
          },
        }),
        editor.addAction({
          id: "rapidb.cut",
          label: "RapiDB: Cut",
          precondition: "!editorReadonly",
          keybindings: [monaco.KeyMod.CtrlCmd | monaco.KeyCode.KeyX],
          keybindingContext: "editorTextFocus",
          run: () => {
            cutSelection();
          },
        }),
        editor.addAction({
          id: "rapidb.paste",
          label: "RapiDB: Paste",
          precondition: "!editorReadonly",
          keybindings: [
            monaco.KeyMod.CtrlCmd | monaco.KeyCode.KeyV,
            monaco.KeyMod.CtrlCmd | monaco.KeyMod.Shift | monaco.KeyCode.KeyV,
          ],
          keybindingContext: "editorTextFocus",
          run: () => {
            pasteClipboard();
          },
        }),
      ];

      domNode?.addEventListener("copy", nativeCopy, true);
      domNode?.addEventListener("cut", nativeCut, true);
      domNode?.addEventListener("paste", nativePaste, true);

      actionDisposables.push(
        editor.addAction({
          id: "rapidb.execute",
          label: "RapiDB: Execute Query",
          precondition: "!editorReadonly",
          keybindings: [
            monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter,
            monaco.KeyCode.F5,
          ],
          // Not in the Find widget, where Cmd/Ctrl+Enter means Replace All.
          keybindingContext: "editorTextFocus",
          run: () => {
            if (readOnlyRef.current) {
              return;
            }
            onExecuteRef.current?.(getExecText());
          },
        }),
        editor.addAction({
          id: "rapidb.format",
          label: "RapiDB: Format Document",
          precondition: "!editorReadonly",
          keybindings: [
            monaco.KeyMod.Shift | monaco.KeyMod.Alt | monaco.KeyCode.KeyF,
          ],
          keybindingContext: "editorTextFocus",
          run: () => {
            if (readOnlyRef.current || !allowFormattingRef.current) {
              return;
            }
            const model = editor.getModel();
            if (!model) {
              return;
            }
            const raw = editor.getValue();
            const out = formatEditorValueOrError({
              value: raw,
              language: languageRef.current,
              dialect: dialectRef.current,
            });
            if (!out) {
              return;
            }
            if ("error" in out) {
              showNotice(out.error);
              return;
            }
            if (out.result === raw) {
              return;
            }
            editor.pushUndoStop();
            editor.executeEdits("format-sql", [
              {
                range: model.getFullModelRange(),
                text: out.result,
                forceMoveMarkers: true,
              },
            ]);
            editor.pushUndoStop();
          },
        }),
      );

      let text = editor.getValue();
      const changeDisposable = editor.onDidChangeModelContent((event) => {
        // Our own edit comes before those the user asked for later, and leaves
        // the cursor after those asked for earlier.
        let editIsBefore = false;
        for (const pending of pendingEdits) {
          if (pending === applyingEdit) {
            editIsBefore = true;
            continue;
          }
          pending.cursorMoved ||= !editIsBefore;
          pending.ranges &&= followEdit(pending.ranges, event, editIsBefore);
        }
        if (!applyingEdit) userChangedEditor();
        const previous = text;
        text = editor.getValue();
        const model = editor.getModel();
        if (suppressChangeEventRef.current || !model) return;
        onChangeRef.current?.(text, { event, model, previous });
      });
      const selectionDisposable = editor.onDidChangeCursorSelection(() => {
        if (!applyingEdit) userChangedEditor();
        onSelectionChangeRef.current?.();
      });

      const observer = new MutationObserver(() => {
        applyVSCodeTheme();
      });
      observer.observe(document.body, {
        attributes: true,
        attributeFilter: ["data-vscode-theme-kind", "class"],
      });

      onReadyRef.current?.();

      return () => {
        observer.disconnect();
        cancelFocusRef.current?.();
        changeDisposable.dispose();
        selectionDisposable.dispose();
        unsubClipboard();
        unsubClipboardWritten();
        for (const timer of wait?.timers ?? []) clearTimeout(timer);
        finishClipboardRef.current = () => undefined;
        domNode?.removeEventListener("copy", nativeCopy, true);
        domNode?.removeEventListener("cut", nativeCut, true);
        domNode?.removeEventListener("paste", nativePaste, true);
        hasSelectionRef.current = () => false;
        copySelectionRef.current = () => {};
        cutSelectionRef.current = () => {};
        pasteClipboardRef.current = () => {};
        for (const disposable of actionDisposables) {
          disposable.dispose();
        }
        if (editorModel && schemaGetterByModel.get(editorModel) === getSchema) {
          schemaGetterByModel.delete(editorModel);
        }
        editor.dispose();
      };
    }, []);

    useEffect(() => {
      const root = rootRef.current;
      if (!root) {
        return;
      }

      const handleContextMenu = (event: MouseEvent) => {
        // Our menu edits the SQL. VS Code's own menu serves the Find box.
        if (isWidgetTarget(event.target)) return;
        event.preventDefault();

        const menuWidth = 100;
        const menuHeight = 80;
        const x = Math.min(
          Math.max(event.clientX, 4),
          window.innerWidth - menuWidth - 4,
        );
        const y = Math.min(
          Math.max(event.clientY, 4),
          window.innerHeight - menuHeight - 4,
        );

        setContextMenu({
          x,
          y,
          hasSelection: hasSelectionRef.current(),
          readOnly: readOnlyRef.current,
        });
      };

      root.addEventListener("contextmenu", handleContextMenu);

      return () => {
        root.removeEventListener("contextmenu", handleContextMenu);
      };
    }, []);

    useContextMenuDismiss(contextMenu, menuRef, closeContextMenu, true);

    return (
      <div
        ref={rootRef}
        style={{
          position: "relative",
          width: "100%",
          height,
          overflow: "hidden",
        }}
      >
        <div
          ref={containerRef}
          style={{ width: "100%", height: "100%", overflow: "hidden" }}
        />
        {contextMenu ? (
          <div
            ref={menuRef}
            role="menu"
            aria-label="Editor context menu"
            style={contextMenuSurfaceStyle("fixed", contextMenu, 100, 8)}
          >
            {(
              [
                [
                  "cut",
                  "Cut",
                  !contextMenu.hasSelection || contextMenu.readOnly,
                  cutSelectionRef,
                ],
                ["copy", "Copy", !contextMenu.hasSelection, copySelectionRef],
                ["paste", "Paste", contextMenu.readOnly, pasteClipboardRef],
              ] as const
            ).map(([item, label, disabled, actionRef]) => (
              <button
                key={item}
                type="button"
                role="menuitem"
                disabled={disabled}
                onClick={() => {
                  runContextAction(actionRef.current);
                }}
                onMouseEnter={() => {
                  setHoveredItem(item);
                }}
                onMouseLeave={() => {
                  setHoveredItem(null);
                }}
                style={menuButtonStyle(disabled, hoveredItem === item)}
              >
                {label}
              </button>
            ))}
          </div>
        ) : null}
      </div>
    );
  },
);

function menuButtonStyle(
  disabled: boolean,
  hovered = false,
): React.CSSProperties {
  return {
    ...contextMenuItemBaseStyle(disabled, hovered, "#ffffff"),
    borderRadius: 5,
    padding: "5px 10px",
    textAlign: "left",
    font: "inherit",
    cursor: disabled ? "default" : "pointer",
    opacity: disabled ? 0.6 : 1,
    width: "100%",
  };
}
