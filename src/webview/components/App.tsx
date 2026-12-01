import type { ReactElement } from "react";
import type {
  QueryInitialState,
  WebviewInitialState,
} from "../../shared/webviewContracts";
import { parseWebviewInitialState } from "../../shared/webviewContracts";
import { ConnectionFormView } from "./ConnectionFormView";
import { ErdView } from "./ErdView";
import { ErrorBoundary } from "./ErrorBoundary";
import { McpWriteReviewView } from "./McpWriteReviewView";
import { QueryView } from "./QueryView";
import { TableView } from "./TableView";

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
