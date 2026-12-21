import type { ReactElement } from "react";
import type {
  QueryInitialState,
  WebviewInitialState,
} from "../../shared/webviewContracts";
import { parseWebviewInitialState } from "../../shared/webviewContracts";
import { lazyChunk, lazyComponent } from "../utils/lazyChunk";
import { ErrorBoundary } from "./ErrorBoundary";
import { monacoEditorChunk } from "./monacoEditorChunk";

// Each view is a separate chunk, so a panel evaluates only its own view. The
// query and MCP review views show an editor at once: they load the editor
// chunk in parallel and render when both are ready, as with a single bundle.
function withEditor<T>(importView: () => Promise<T>): () => Promise<T> {
  return () => {
    const view = importView();
    const editor = monacoEditorChunk.load();
    if (monacoEditorChunk.loaded()) return view;
    // Observe both failures immediately, even if the other import is pending.
    return Promise.all([view, editor]).then(([module]) => module);
  };
}

const ConnectionFormView = lazyComponent(
  lazyChunk(() => import("./ConnectionFormView")),
  (m) => m.ConnectionFormView,
);
const ErdView = lazyComponent(
  lazyChunk(() => import("./ErdView")),
  (m) => m.ErdView,
);
const McpWriteReviewView = lazyComponent(
  lazyChunk(withEditor(() => import("./McpWriteReviewView"))),
  (m) => m.McpWriteReviewView,
);
const QueryView = lazyComponent(
  lazyChunk(withEditor(() => import("./QueryView"))),
  (m) => m.QueryView,
);
const TableView = lazyComponent(
  lazyChunk(() => import("./TableView")),
  (m) => m.TableView,
);

const fallbackState: QueryInitialState = {
  view: "query",
  connectionId: "",
  connectionType: "",
};

export function App(): ReactElement {
  const state: WebviewInitialState =
    parseWebviewInitialState(window.__RAPIDB_INITIAL_STATE__) ?? fallbackState;

  switch (state.view) {
    case "query":
      return (
        <ErrorBoundary context="QueryView">
          <QueryView
            panelId={state.panelId ?? "query"}
            connectionId={state.connectionId ?? ""}
            connectionType={state.connectionType ?? ""}
            postgresDatabase={state.postgresDatabase}
            mssqlDatabase={state.mssqlDatabase}
            targetBinding={state.targetBinding}
            queryRunStatus={state.queryRunStatus}
            initialQueryText={state.queryText ?? state.initialSql ?? ""}
            formatOnOpen={state.formatOnOpen}
            isBookmarked={state.isBookmarked ?? false}
            editorLanguage={state.editorLanguage}
            editorPresentation={state.editorPresentation}
          />
        </ErrorBoundary>
      );
    case "table":
      return (
        <ErrorBoundary context="TableView">
          <TableView
            connectionId={state.connectionId ?? ""}
            database={state.database ?? ""}
            schema={state.schema ?? ""}
            table={state.table ?? ""}
            displayTableName={state.displayTableName}
            isView={state.isView ?? false}
            connectionReadOnly={state.connectionReadOnly ?? false}
            mongoRowIdentity={state.mongoRowIdentity ?? false}
            defaultPageSize={state.defaultPageSize}
          />
        </ErrorBoundary>
      );
    case "erd":
      return (
        <ErrorBoundary context="ErdView">
          <ErdView
            connectionId={state.connectionId ?? ""}
            database={state.database}
            schema={state.schema}
          />
        </ErrorBoundary>
      );
    case "connection":
      return (
        <ErrorBoundary context="ConnectionFormView">
          <ConnectionFormView
            existing={state.existing}
            mcpAccessUnavailable={state.mcpAccessUnavailable}
          />
        </ErrorBoundary>
      );
    case "mcpWriteReview":
      return (
        <ErrorBoundary context="McpWriteReviewView">
          <McpWriteReviewView />
        </ErrorBoundary>
      );

    default: {
      const unknownView = (state as { view?: string }).view ?? "unknown";
      return (
        <div style={{ padding: 16, color: "var(--vscode-errorForeground)" }}>
          Unknown view: {unknownView}
        </div>
      );
    }
  }
}
