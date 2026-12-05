import * as vscode from "vscode";
import type { ConnectionType } from "../../shared/connectionTypes";
import type { McpWriteReviewContent } from "../../shared/webviewContracts/mcpWriteReview";
import {
  parseEnvelope,
  parseEnvelopeTextPayload,
} from "../../shared/webviewContracts/shared";
import { webviewContentOptions } from "../panels/webviewContentOptions";
import {
  createWebviewShell,
  FULLSCREEN_WEBVIEW_SHELL_LAYOUT,
  MONACO_SCROLLBAR_STYLES,
  WEBVIEW_SCROLLBAR_STYLES,
} from "../panels/webviewShell";
import { writeClipboardText } from "../utils/clipboard";
import type {
  McpWriteConfirmation,
  McpWriteConfirmationRequest,
  McpWriteNotRunNotice,
} from "./mcpWriteConfirmation";

export const MCP_WRITE_REVIEW = "Review Request";
const REVIEW_TITLE = "Review MCP Write";
const REVIEW_CLOSED = "its review tab was closed before Run was chosen";

const ENGINE_LABELS: Record<ConnectionType, string> = {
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

const REVIEW_LANGUAGES: Record<
  ConnectionType,
  McpWriteReviewContent["language"]
> = {
  pg: "sql",
  mysql: "sql",
  sqlite: "sql",
  mssql: "sql",
  oracle: "sql",
  mongodb: "javascript",
  redis: "plaintext",
  elasticsearch: "plaintext",
  dynamodb: "json",
};

const REVIEW_SQL_DIALECTS: Partial<
  Record<ConnectionType, McpWriteReviewContent["sqlDialect"]>
> = {
  pg: "postgresql",
  mysql: "mysql",
  sqlite: "sqlite",
  mssql: "transactsql",
  oracle: "plsql",
};

// Keep characters that can hide, disguise or reorder a statement out of its
// visual review, including inside quoted data and reasons. Preserve ordinary
// line breaks and indentation in the editor. The marker brackets ⟨ ⟩ are
// shown as markers too, so text spelling a marker never looks like one.
const HIDDEN_CHARACTER =
  /\p{Default_Ignorable_Code_Point}|\p{Cc}|\p{Cf}|\p{Cs}|\p{Co}|\p{Cn}|\p{Zl}|\p{Zp}|[\u00A0\u1680\u2000-\u200A\u202F\u205F\u3000]|[\u115F\u1160\u1CBB\u1CBC\u2800\u3164\uFFA0\uFFFC\u{133FC}\u{1D159}]|[⟨⟩]/u;

function hiddenMarker(character: string): string {
  const code = character.codePointAt(0) ?? 0;
  return `⟨U+${code.toString(16).toUpperCase().padStart(4, "0")}⟩`;
}

export function revealHiddenCharacters(text: string): {
  text: string;
  hidden: number;
} {
  let hidden = 0;
  // The editor shows CRLF and LF alike. When a text mixes them, the CR can be
  // data (inside a literal), so it is shown before its line break.
  const mixedLineBreaks = /\r\n/.test(text) && /(?<!\r)\n/.test(text);
  const shown = text.replace(/\r\n|[\s\S]/gu, (character) => {
    if (character === "\r\n" && mixedLineBreaks) {
      hidden += 1;
      return `${hiddenMarker("\r")}\n`;
    }
    if (
      character === "\n" ||
      character === "\r\n" ||
      character === "\t" ||
      !HIDDEN_CHARACTER.test(character)
    ) {
      return character;
    }
    hidden += 1;
    return hiddenMarker(character);
  });
  return { text: shown, hidden };
}

function oneLine(text: string): string {
  return Array.from(text, (character) =>
    HIDDEN_CHARACTER.test(character) ? hiddenMarker(character) : character,
  ).join("");
}

export function buildMcpWriteReview(
  request: McpWriteConfirmationRequest,
): McpWriteReviewContent {
  const statement = revealHiddenCharacters(request.statement);
  const reason =
    request.reason === undefined
      ? undefined
      : revealHiddenCharacters(request.reason);
  return {
    connectionName: oneLine(request.connectionName),
    engine: ENGINE_LABELS[request.engine],
    target: oneLine(request.target),
    language: REVIEW_LANGUAGES[request.engine],
    ...(REVIEW_SQL_DIALECTS[request.engine] && {
      sqlDialect: REVIEW_SQL_DIALECTS[request.engine],
    }),
    statement: statement.text,
    hiddenStatementCharacters: statement.hidden,
    // Mixed line breaks mark each CR instead (revealHiddenCharacters).
    ...(/\r\n/.test(request.statement) &&
      !/(?<!\r)\n/.test(request.statement) && { crlfLineBreaks: true }),
    mayChangeSchema: request.mayChangeSchema,
    ...(reason && {
      reason: reason.text,
      hiddenReasonCharacters: reason.hidden,
    }),
    ...(request.operations && {
      operations: {
        noun: request.operations.noun,
        items: request.operations.items.map(
          (item) => revealHiddenCharacters(item).text,
        ),
      },
    }),
  };
}

export function createMcpWriteDialog(context: vscode.ExtensionContext): {
  confirm: McpWriteConfirmation;
  notRun: McpWriteNotRunNotice;
  dispose(): void;
} {
  let disposed = false;
  let closeReview: (() => void) | undefined;
  const notRun: McpWriteNotRunNotice = (reason) => {
    // The reason continues the sentence: "…did not run: the request was…",
    // keeping acronyms such as "MCP" as they are.
    const text = reason
      .replace(/\.+$/, "")
      .replace(/^([A-Z])(?=[a-z])/, (letter) => letter.toLowerCase());
    void vscode.window.showWarningMessage(
      `This MCP write did not run: ${text}.`,
    );
  };

  const confirm: McpWriteConfirmation = async (request, ended) => {
    if (disposed || ended?.aborted) return false;
    const choice = await vscode.window.showWarningMessage(
      `An MCP client requested a write on "${oneLine(request.connectionName)}".`,
      {
        modal: true,
        detail:
          "Review the full statement and its target before deciding whether to run it.",
      },
      MCP_WRITE_REVIEW,
    );
    if (disposed || choice !== MCP_WRITE_REVIEW) return false;
    if (ended?.aborted) {
      notRun(String(ended.reason));
      return false;
    }

    const content = buildMcpWriteReview(request);
    const panel = vscode.window.createWebviewPanel(
      "rapidb.mcpWriteReview",
      REVIEW_TITLE,
      vscode.ViewColumn.Active,
      // The options the webview shell sets: see webviewContentOptions.
      webviewContentOptions({ extensionUri: context.extensionUri }),
    );

    return new Promise<boolean>((resolve, reject) => {
      let finished = false;
      let reviewRequested = false;
      const subscriptions: vscode.Disposable[] = [];
      const close = () => finish(false);
      const cleanup = () => {
        ended?.removeEventListener("abort", onEnded);
        for (const subscription of subscriptions) subscription.dispose();
        if (closeReview === close) closeReview = undefined;
      };
      const finish = (run: boolean, closed = false) => {
        if (finished) return;
        finished = true;
        cleanup();
        resolve(run);
        if (!closed) panel.dispose();
      };
      const onEnded = () => {
        finish(false);
        notRun(String(ended?.reason));
      };
      closeReview = close;
      subscriptions.push(
        panel.onDidDispose(() => {
          finish(false, true);
          notRun(REVIEW_CLOSED);
        }),
        panel.webview.onDidReceiveMessage(async (message: unknown) => {
          if (finished || ended?.aborted) return;
          const envelope = parseEnvelope(message);
          if (!envelope) return;
          if (
            envelope.type === "writeClipboard" &&
            panel.active &&
            panel.visible
          ) {
            const clipboard = parseEnvelopeTextPayload(envelope);
            if (clipboard) await writeClipboardText(clipboard.text);
            return;
          }
          // Approval carries no SQL, target, or other data from the panel.
          if (envelope.payload !== undefined) return;
          switch (envelope.type) {
            case "mcpWriteReviewReady":
              reviewRequested = true;
              await panel.webview.postMessage({
                type: "mcpWriteReviewContent",
                payload: content,
              });
              break;
            case "cancelMcpWrite":
              finish(false);
              break;
            case "runMcpWrite":
              if (reviewRequested && panel.active && panel.visible) {
                finish(true);
              } else {
                await panel.webview.postMessage({
                  type: "mcpWriteReviewRunUnavailable",
                });
              }
              break;
          }
        }),
      );
      ended?.addEventListener("abort", onEnded, { once: true });
      if (ended?.aborted) {
        onEnded();
        return;
      }
      try {
        panel.webview.html = createWebviewShell({
          context,
          webview: panel.webview,
          title: REVIEW_TITLE,
          initialState: { view: "mcpWriteReview" },
          ...FULLSCREEN_WEBVIEW_SHELL_LAYOUT,
          extraCspDirectives: ["worker-src blob:"],
          extraStyles: WEBVIEW_SCROLLBAR_STYLES + MONACO_SCROLLBAR_STYLES,
        });
      } catch (error) {
        finished = true;
        cleanup();
        panel.dispose();
        reject(error);
      }
    });
  };

  return {
    confirm,
    notRun,
    dispose() {
      disposed = true;
      closeReview?.();
    },
  };
}
