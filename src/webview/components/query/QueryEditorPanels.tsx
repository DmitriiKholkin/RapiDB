import type React from "react";
import type { RefObject } from "react";
import type { QueryEditorSqlDialect } from "../../../shared/webviewContracts";
import type { QueryResult, QueryStatus, SchemaObject } from "../../store";
import { ChunkLoadError, useChunk } from "../../utils/lazyChunk";
import { ErrorBoundary } from "../ErrorBoundary";
import type { MonacoEditorHandle } from "../MonacoEditor";
import { monacoEditorChunk } from "../monacoEditorChunk";
import { TableGrid } from "../table/TableGrid";
import { DIVIDER_H, QUERY_EDITOR_RESERVED_HEIGHT } from "./queryViewHelpers";

const hideCrashedResults = {
  label: "Hide results",
  message:
    "Results hidden. No query was rerun. If the query could have changed data, verify the outcome before running it again.",
};

interface QueryEditorPanelsProps {
  allowFormatting: boolean;
  editorHeight: number;
  editorLabel: string;
  editorRef: RefObject<MonacoEditorHandle | null>;
  initialQueryText: string;
  isResizing: boolean;
  language: string;
  result: QueryResult | null;
  schema: readonly SchemaObject[];
  sqlDialect?: QueryEditorSqlDialect;
  status: QueryStatus;
  onEditorChange: (value: string) => void;
  onEditorSelectionChange: () => void;
  onExecute: () => void;
  onStartResizing: (event: React.MouseEvent<HTMLButtonElement>) => void;
}

export function QueryEditorPanels({
  allowFormatting,
  editorHeight,
  editorLabel,
  editorRef,
  initialQueryText,
  isResizing,
  language,
  result,
  schema,
  sqlDialect,
  status,
  onEditorChange,
  onEditorSelectionChange,
  onExecute,
  onStartResizing,
}: QueryEditorPanelsProps): React.ReactElement {
  // Loaded before the query view renders (see App).
  const { module, retry } = useChunk(monacoEditorChunk);
  const MonacoEditor = module?.MonacoEditor;
  return (
    <>
      <div
        style={{
          height: editorHeight,
          maxHeight: `max(0px, calc(100% - ${QUERY_EDITOR_RESERVED_HEIGHT}px))`,
          flexShrink: 0,
          overflow: "hidden",
        }}
      >
        {retry && <ChunkLoadError retry={retry} />}
        {MonacoEditor && (
          <MonacoEditor
            ref={editorRef}
            initialValue={initialQueryText || ""}
            schema={schema as SchemaObject[]}
            dialect={sqlDialect}
            language={language}
            ariaLabel={editorLabel}
            readOnly={status === "running"}
            allowFormatting={allowFormatting}
            onExecute={onExecute}
            onChange={onEditorChange}
            onSelectionChange={onEditorSelectionChange}
            height="100%"
          />
        )}
      </div>

      <button
        type="button"
        aria-label="Resize editor and results panels"
        onMouseDown={onStartResizing}
        style={{
          display: "block",
          width: "100%",
          height: DIVIDER_H,
          flexShrink: 0,
          cursor: "row-resize",
          background: isResizing
            ? "var(--vscode-focusBorder)"
            : "var(--vscode-panel-border)",
          transition: isResizing ? "none" : "background 150ms",
          userSelect: "none",
          border: "none",
          padding: 0,
        }}
        title="Drag to resize"
      />

      <div style={{ flex: 1, overflow: "auto", minHeight: 0 }}>
        <ErrorBoundary
          key={`${status}:${result?.operationId ?? ""}`}
          context="Query results"
          hideOnError={
            result && (status === "success" || status === "error")
              ? hideCrashedResults
              : undefined
          }
        >
          <TableGrid mode="query" status={status} result={result} />
        </ErrorBoundary>
      </div>
    </>
  );
}
