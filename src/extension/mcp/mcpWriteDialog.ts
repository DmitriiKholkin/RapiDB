import { randomUUID } from "node:crypto";
import * as vscode from "vscode";
import type { ConnectionType } from "../../shared/connectionTypes";
import type {
  McpWriteConfirmation,
  McpWriteConfirmationRequest,
  McpWriteNotRunNotice,
} from "./mcpWriteConfirmation";

export const MCP_STATEMENT_SCHEME = "rapidb-mcp-statement";
/** Its documents word-wrap: see configurationDefaults in package.json. */
export const MCP_STATEMENT_LANGUAGE = "rapidb-mcp-statement";
export const MCP_WRITE_REVIEW = "Review…";
export const MCP_WRITE_CANCEL_ITEM = "Cancel: do not run";
export const MCP_WRITE_RUN_TOO_SOON =
  "Run was chosen less than a second after it was highlighted. Choose it again to run the statement.";
export const MCP_WRITE_RUN_NOT_SHOWN =
  "The statement is not shown in any editor. Bring its tab to the front and read it, then choose Run again.";
export const MCP_WRITE_REVIEW_CLOSED =
  "its review tab was closed before Run was chosen";
export const MCP_DIALOG_STATEMENT_CHARS = 1500;
export const MCP_DIALOG_STATEMENT_LINES = 30;
/**
 * Lines wider than this, in columns as displayColumns counts them, are
 * broken, and the rest goes on a line of its own that starts with the
 * gutter mark and "↪". The dialog may still wrap or cut a line: the exact
 * text is read in the second step.
 */
export const MCP_DIALOG_LINE_COLUMNS = 40;
/** Choosing Run this soon after it became the active item is ignored. */
export const MCP_WRITE_ACCEPT_DELAY_MS = 1000;
/** Lines of the statement start with this in the dialog. */
export const MCP_STATEMENT_GUTTER = "│ ";
/** Lines of the agent's reason start with this in the dialog. */
export const MCP_REASON_GUTTER = "› ";
// Statements stay readable in their document for a while after the
// question was answered, for example when the tab is reopened.
const KEPT_STATEMENTS = 20;
const LONG_BLANK_RUN = 9;

const ENGINE_LABELS: Readonly<Record<ConnectionType, string>> = {
  pg: "PostgreSQL",
  mysql: "MySQL / MariaDB",
  sqlite: "SQLite",
  mssql: "SQL Server",
  oracle: "Oracle",
  mongodb: "MongoDB",
  redis: "Redis",
  elasticsearch: "Elasticsearch",
  dynamodb: "DynamoDB",
};

// Characters that do not show, or that reorder or disguise the text around
// them: default-ignorable code points (tag characters, variation selectors,
// zero-width and bidirectional controls among them), other control and
// format characters, line and paragraph separators, lone surrogates,
// private-use and unassigned code points, spaces other than U+0020, the
// characters VS Code's own invisible-character list adds (the Hangul
// fillers, U+2800 BRAILLE PATTERN BLANK, U+FFFC and a few more), and
// U+1D159 MUSICAL SYMBOL NULL NOTEHEAD, which is drawn blank. Line feeds,
// carriage returns that end a line, and tabs are kept: every line of a
// statement gets a gutter mark of its own, so none of them can hide text.
const HIDDEN_CHARACTER =
  /\p{Default_Ignorable_Code_Point}|\p{Cc}|\p{Cf}|\p{Cs}|\p{Co}|\p{Cn}|\p{Zl}|\p{Zp}|[\u00A0\u1680\u2000-\u200A\u202F\u205F\u3000]|[\u115F\u1160\u1CBB\u1CBC\u2800\u3164\uFFA0\uFFFC\u{133FC}\u{1D159}]/u;

// Counted as two columns, erring wide: East Asian wide and fullwidth
// characters, and emoji.
const WIDE_CHARACTER =
  /\p{Extended_Pictographic}|\p{Emoji_Presentation}|\p{Script=Han}|\p{Script=Hiragana}|\p{Script=Katakana}|\p{Script=Hangul}|\p{Script=Bopomofo}|\p{Script=Yi}|\p{Script=Tangut}|[\u1100-\u115F\u2E80-\u303E\u3190-\u33FF\uA960-\uA97F\uFE10-\uFE19\uFE30-\uFE6F\uFF00-\uFF60\uFFE0-\uFFE6]/u;
const COMBINING_MARK = /\p{Mn}|\p{Me}/u;

/**
 * The columns text takes up, erring wide: wide characters count 2, a tab 8
 * and combining marks 0.
 */
export function displayColumns(text: string): number {
  let columns = 0;
  for (const character of text) {
    if (COMBINING_MARK.test(character)) continue;
    columns += character === "\t" ? 8 : WIDE_CHARACTER.test(character) ? 2 : 1;
  }
  return columns;
}

function hiddenMarker(character: string): string {
  const code = character.codePointAt(0) ?? 0;
  return `⟨U+${code.toString(16).toUpperCase().padStart(4, "0")}⟩`;
}

/**
 * Text as the dialog shows it: characters that do not show, or that reorder
 * or disguise the text around them, are replaced by a visible marker, so
 * what the user reads is what runs.
 */
export function revealHiddenCharacters(text: string): {
  text: string;
  hidden: number;
} {
  let hidden = 0;
  let shown = "";
  const characters = Array.from(text);
  for (let index = 0; index < characters.length; index += 1) {
    const character = characters[index];
    if (
      character === "\n" ||
      character === "\t" ||
      (character === "\r" && characters[index + 1] === "\n") ||
      !HIDDEN_CHARACTER.test(character)
    ) {
      shown += character;
      continue;
    }
    hidden += 1;
    shown += hiddenMarker(character);
  }
  return { text: shown, hidden };
}

/**
 * One line of text as the dialog shows it, in pieces that are never split:
 * hidden characters become markers, and a long run of spaces and hidden
 * characters, in any mix, becomes a single marker. Tabs are kept unless
 * `keepTabs` is false.
 */
function displayPieces(line: string, keepTabs = true): string[] {
  const pieces: string[] = [];
  const characters = Array.from(line);
  let index = 0;
  while (index < characters.length) {
    let end = index;
    while (
      end < characters.length &&
      (characters[end] === " " ||
        characters[end] === "\t" ||
        HIDDEN_CHARACTER.test(characters[end]))
    ) {
      end += 1;
    }
    if (end - index >= LONG_BLANK_RUN) {
      const run = characters.slice(index, end);
      pieces.push(
        run.every((character) => character === " " || character === "\t")
          ? `⟨${run.length} spaces⟩`
          : `⟨${run.length} blank or invisible characters⟩`,
      );
      index = end;
      continue;
    }
    const character = characters[index];
    pieces.push(
      (!keepTabs || character !== "\t") && HIDDEN_CHARACTER.test(character)
        ? hiddenMarker(character)
        : character,
    );
    index += 1;
  }
  return pieces;
}

/** A line broken into parts of at most `columns`, at a space where one is near. */
function wrapPieces(pieces: readonly string[], columns: number): string[] {
  const parts: string[] = [];
  let current: string[] = [];
  let width = 0;
  for (const piece of pieces) {
    const pieceWidth = displayColumns(piece);
    while (width + pieceWidth > columns && current.length > 0) {
      const space = current.lastIndexOf(" ");
      const breakAt =
        space >= current.length / 2 && space > 0 ? space + 1 : current.length;
      parts.push(current.slice(0, breakAt).join(""));
      current = current.slice(breakAt);
      width = displayColumns(current.join(""));
    }
    current.push(piece);
    width += pieceWidth;
  }
  parts.push(current.join(""));
  return parts;
}

/**
 * A value the dialog shows within one line, such as the target: line breaks
 * and tabs are shown as markers too, so that it cannot span lines.
 */
function oneLine(text: string): string {
  return displayPieces(text, false).join("");
}

/**
 * Lines of text the dialog shows, each starting with `gutter`, or with the
 * gutter and "↪" where a long line goes on. Hidden characters are shown as
 * markers. A run of blank lines, or of whitespace within a line, is shown as
 * a marker, so that neither can push the rest of the text out of sight.
 */
export function gutterLines(
  text: string,
  gutter: string,
  columns = MCP_DIALOG_LINE_COLUMNS,
): string[] {
  const continuation = `${gutter.trimEnd()}↪ `;
  const lines: string[] = [];
  let blank = 0;
  const flushBlank = () => {
    if (blank === 1) lines.push(gutter.trimEnd());
    else if (blank > 1) lines.push(`${gutter}⟨${blank} blank lines⟩`);
    blank = 0;
  };
  for (const line of text.split(/\r?\n/)) {
    if (/^[ \t]*$/.test(line)) {
      blank += 1;
      continue;
    }
    flushBlank();
    const [first = "", ...rest] = wrapPieces(
      displayPieces(line),
      columns - displayColumns(continuation),
    );
    lines.push(gutter + first, ...rest.map((part) => continuation + part));
  }
  flushBlank();
  return lines;
}

/** The first lines that fit the dialog, and whether that was all of them. */
function excerpt(lines: readonly string[]): {
  lines: string[];
  complete: boolean;
} {
  const shown: string[] = [];
  let chars = 0;
  for (const line of lines) {
    if (shown.length >= MCP_DIALOG_STATEMENT_LINES) {
      return { lines: shown, complete: false };
    }
    const room = MCP_DIALOG_STATEMENT_CHARS - chars;
    if (line.length > room) {
      // By code point: never half of a surrogate pair.
      const cut = Array.from(line).slice(0, Math.max(0, room)).join("");
      if (cut.length > 0) shown.push(`${cut}…`);
      return { lines: shown, complete: false };
    }
    shown.push(line);
    chars += line.length;
  }
  return { lines: shown, complete: true };
}

function operationLines(items: readonly string[]): string[] {
  return items.flatMap((item, index) => {
    const number = `${index + 1}. `;
    const [first = "", ...rest] = gutterLines(
      item,
      "",
      MCP_DIALOG_LINE_COLUMNS - displayColumns(MCP_STATEMENT_GUTTER + number),
    );
    return [
      `${MCP_STATEMENT_GUTTER}${number}${first}`,
      ...rest.map(
        (line) => `${MCP_STATEMENT_GUTTER}${" ".repeat(number.length)}${line}`,
      ),
    ];
  });
}

function plural(count: number, noun: string): string {
  return `${count} ${noun}${count === 1 ? "" : "s"}`;
}

/** The first, modal step: nothing can be run from it. */
export function buildMcpWriteDialog(request: McpWriteConfirmationRequest): {
  message: string;
  detail: string;
} {
  const statement = revealHiddenCharacters(request.statement);
  const reason =
    request.reason === undefined
      ? undefined
      : revealHiddenCharacters(request.reason);
  const name = oneLine(request.connectionName);
  const operations = request.operations;
  const body = excerpt(
    operations
      ? operationLines(operations.items)
      : gutterLines(request.statement, MCP_STATEMENT_GUTTER),
  );
  const reasonLines =
    request.reason === undefined
      ? []
      : excerpt(gutterLines(request.reason, MCP_REASON_GUTTER)).lines;
  const detail = [
    `Connection: ${name} (${ENGINE_LABELS[request.engine]})`,
    `Target: ${oneLine(request.target)}`,
    ...(request.mayChangeSchema
      ? ["This statement may change the database schema."]
      : []),
    ...(statement.hidden > 0
      ? [
          `The statement contains ${plural(statement.hidden, "invisible character")}, shown as ⟨U+…⟩.`,
        ]
      : []),
    ...(reason && reason.hidden > 0
      ? [
          `The reason contains ${plural(reason.hidden, "invisible character")}, shown as ⟨U+…⟩.`,
        ]
      : []),
    "",
    operations
      ? `This will run ${plural(operations.items.length, operations.noun)}, as RapiDB reads the statement:`
      : "Statement:",
    ...body.lines,
    ...(body.complete
      ? []
      : ["Only the beginning is shown here. The next step shows all of it."]),
    ...(reason
      ? [
          "",
          "Reason given by the agent (its own claim, not verified by RapiDB):",
          ...reasonLines,
        ]
      : []),
    "",
    `Nothing runs from this dialog. "${MCP_WRITE_REVIEW}" opens the exact statement in an editor and then asks whether to run it. This dialog can wrap or shorten the text: read the exact statement there before you choose Run.`,
  ].join("\n");
  return {
    message: `An MCP client asks to run a statement that can change data on "${name}".`,
    detail,
  };
}

function notRunMessage(reason: string): string {
  return `This MCP write did not run: ${reason.replace(/\.+$/, "")}.`;
}

/**
 * The only way an MCP write can run. A modal dialog describes it and offers
 * only to review it; the exact statement then opens in a read-only editor,
 * and a question that defaults to Cancel asks whether to run it.
 */
export function createMcpWriteDialog(): {
  confirm: McpWriteConfirmation;
  notRun: McpWriteNotRunNotice;
  dispose(): void;
} {
  const statements = new Map<string, string>();
  const provider = vscode.workspace.registerTextDocumentContentProvider(
    MCP_STATEMENT_SCHEME,
    {
      provideTextDocumentContent: (uri) =>
        statements.get(uri.path.split("/")[1] ?? "") ??
        "This statement is no longer available.",
    },
  );
  const notRun: McpWriteNotRunNotice = (reason) => {
    void vscode.window.showWarningMessage(notRunMessage(reason));
  };

  // Splits appear as separate text tabs. A diff (on either side) does not
  // count as review: it may omit unchanged lines or hide one side.
  const reviewTabs = (uri: vscode.Uri) =>
    vscode.window.tabGroups.all
      .flatMap((group) => group.tabs)
      .filter(
        (tab) =>
          tab.input instanceof vscode.TabInputText &&
          tab.input.uri.toString() === uri.toString(),
      );
  const closeTabs = async (uri: vscode.Uri) => {
    const tabs = reviewTabs(uri);
    if (tabs.length > 0) await vscode.window.tabGroups.close(tabs);
  };
  // Shown in an editor group, whether or not that group has the focus: the
  // list itself holds the focus while the statement is read.
  const isShown = (uri: vscode.Uri) =>
    vscode.window.visibleTextEditors.some(
      (editor) => editor.document.uri.toString() === uri.toString(),
    );

  const askToRun = (
    request: McpWriteConfirmationRequest,
    ended: AbortSignal | undefined,
    uri: vscode.Uri,
  ): Promise<boolean> => {
    const name = oneLine(request.connectionName);
    const pick = vscode.window.createQuickPick();
    const cancelItem: vscode.QuickPickItem = {
      label: MCP_WRITE_CANCEL_ITEM,
      alwaysShow: true,
    };
    const runItem: vscode.QuickPickItem = {
      label: `Run this statement on ${name}`,
      description: ENGINE_LABELS[request.engine],
      alwaysShow: true,
    };
    pick.title = `${name}: ${oneLine(request.target)}`;
    pick.placeholder =
      "The exact statement is open in the editor. Choose Run to run it once; anything else cancels.";
    pick.ignoreFocusOut = true;
    pick.items = [cancelItem, runItem];
    pick.activeItems = [cancelItem];
    return new Promise<boolean>((resolve) => {
      let runActiveSince = Number.POSITIVE_INFINITY;
      let finished = false;
      const subscriptions: vscode.Disposable[] = [];
      const finish = (run: boolean) => {
        if (finished) return;
        finished = true;
        ended?.removeEventListener("abort", onEnded);
        for (const subscription of subscriptions.splice(0)) {
          subscription.dispose();
        }
        pick.dispose();
        resolve(run);
      };
      const onEnded = () => {
        finish(false);
        notRun(String(ended?.reason));
      };
      const checkPresence = (tabs = reviewTabs(uri)) => {
        if (tabs.length > 0) return true;
        finish(false);
        notRun(MCP_WRITE_REVIEW_CLOSED);
        return false;
      };
      subscriptions.push(
        // Run is answered for the text in that tab: once it is closed,
        // there is nothing the answer could be about.
        vscode.window.tabGroups.onDidChangeTabs(() => {
          checkPresence();
        }),
        pick.onDidChangeActive(([active]) => {
          if (active !== runItem) runActiveSince = Number.POSITIVE_INFINITY;
          else if (runActiveSince === Number.POSITIVE_INFINITY) {
            runActiveSince = Date.now();
          }
        }),
        // Typing filters and re-sorts the items, and makes the first match
        // active: that could be Run after a few keystrokes.
        pick.onDidChangeValue((value) => {
          runActiveSince = Number.POSITIVE_INFINITY;
          if (value !== "") pick.value = "";
          pick.activeItems = [cancelItem];
        }),
        pick.onDidAccept(() => {
          const now = Date.now();
          const [chosen] = pick.selectedItems.length
            ? pick.selectedItems
            : pick.activeItems;
          // Anything but Run cancels at once, however soon.
          if (chosen !== runItem) {
            finish(false);
            return;
          }
          const tabs = reviewTabs(uri);
          if (!checkPresence(tabs)) return;
          if (
            pick.activeItems[0] !== runItem ||
            now - runActiveSince < MCP_WRITE_ACCEPT_DELAY_MS
          ) {
            pick.placeholder = MCP_WRITE_RUN_TOO_SOON;
            return;
          }
          if (!tabs.some((tab) => tab.isActive) || !isShown(uri)) {
            pick.placeholder = MCP_WRITE_RUN_NOT_SHOWN;
            return;
          }
          finish(true);
        }),
        pick.onDidHide(() => finish(false)),
      );
      ended?.addEventListener("abort", onEnded, { once: true });
      if (ended?.aborted) onEnded();
      else if (checkPresence()) pick.show();
    });
  };

  const confirm: McpWriteConfirmation = async (request, ended) => {
    if (ended?.aborted) return false;
    const { message, detail } = buildMcpWriteDialog(request);
    const choice = await vscode.window.showWarningMessage(
      message,
      { modal: true, detail },
      MCP_WRITE_REVIEW,
    );
    if (choice !== MCP_WRITE_REVIEW) return false;
    if (ended?.aborted) {
      notRun(String(ended.reason));
      return false;
    }
    const id = randomUUID();
    statements.set(id, request.statement);
    for (const old of statements.keys()) {
      if (statements.size <= KEPT_STATEMENTS) break;
      statements.delete(old);
    }
    const uri = vscode.Uri.from({
      scheme: MCP_STATEMENT_SCHEME,
      path: `/${id}/MCP write statement`,
    });
    try {
      const document = await vscode.languages.setTextDocumentLanguage(
        await vscode.workspace.openTextDocument(uri),
        MCP_STATEMENT_LANGUAGE,
      );
      await vscode.window.showTextDocument(document, {
        viewColumn: vscode.ViewColumn.Beside,
        preview: false,
        preserveFocus: true,
      });
      if (reviewTabs(uri).length === 0) {
        notRun(MCP_WRITE_REVIEW_CLOSED);
        return false;
      }
      if (ended?.aborted) {
        notRun(String(ended.reason));
        return false;
      }
      return await askToRun(request, ended, uri);
    } finally {
      void closeTabs(uri).catch(() => undefined);
    }
  };
  return { confirm, notRun, dispose: () => provider.dispose() };
}
