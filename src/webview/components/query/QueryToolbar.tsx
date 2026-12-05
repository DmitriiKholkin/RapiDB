import type React from "react";
import type { ConnectionEntry, QueryStatus } from "../../store";
import { queryRunShortcutLabel } from "../../utils/platform";
import { Icon } from "../Icon";
import {
  buildQueryGhostButtonStyle,
  buildQueryPrimaryButtonStyle,
  queryConnectionName,
  querySelectStyle,
  queryToolbarStyle,
} from "./queryViewHelpers";

interface QueryToolbarProps {
  bookmarked: boolean;
  bookmarking: boolean;
  canFormat: boolean;
  connectionId: string;
  pinnedDatabase?: string;
  pinnedTargetUnavailable: boolean;
  targetReviewRequired: boolean;
  runReviewRequired: boolean;
  connections: readonly ConnectionEntry[];
  formatButtonTitle: string;
  schemaError?: string | null;
  schemaLoading: boolean;
  selectedConnectionId: string;
  status: QueryStatus;
  onBookmark: () => void;
  onCancel: () => void;
  onClear: () => void;
  onConnectionChange: (connectionId: string) => void;
  onFormat: () => void;
  onRun: () => void;
}

export function QueryToolbar({
  bookmarked,
  bookmarking,
  canFormat,
  connectionId,
  pinnedDatabase,
  pinnedTargetUnavailable,
  targetReviewRequired,
  runReviewRequired,
  connections,
  formatButtonTitle,
  schemaError,
  schemaLoading,
  selectedConnectionId,
  status,
  onBookmark,
  onCancel,
  onClear,
  onConnectionChange,
  onFormat,
  onRun,
}: QueryToolbarProps): React.ReactElement {
  const noConnection = !selectedConnectionId;
  const queryRunning = status === "running";
  const runDisabled =
    queryRunning ||
    noConnection ||
    pinnedTargetUnavailable ||
    targetReviewRequired;
  const connectionDisabled =
    queryRunning || (connections.length === 0 && !selectedConnectionId);
  const bookmarkDisabled = bookmarked || bookmarking || runDisabled;
  const clearDisabled = noConnection || queryRunning;
  const formatDisabled = noConnection || !canFormat || queryRunning;
  const pinnedConnection = connections[0];
  const pinnedTarget =
    pinnedDatabase === undefined
      ? undefined
      : `${pinnedConnection ? queryConnectionName(pinnedConnection) : connectionId} / ${JSON.stringify(pinnedDatabase)}${pinnedTargetUnavailable ? " (connection unavailable)" : ""}`;
  return (
    <div style={queryToolbarStyle}>
      {pinnedTarget !== undefined ? (
        <span
          title={`${pinnedTarget}\nOpen a new query to use a different target.`}
          style={{
            minWidth: 0,
            overflow: "hidden",
            textOverflow: "ellipsis",
            whiteSpace: "pre",
          }}
        >
          Pinned target: {pinnedTarget}
        </span>
      ) : (
        <select
          aria-label="Active connection"
          style={querySelectStyle}
          value={selectedConnectionId}
          disabled={connectionDisabled}
          onChange={(event) => onConnectionChange(event.target.value)}
        >
          {connections.length === 0 ? (
            <option value={selectedConnectionId}>
              {selectedConnectionId ? connectionId : "—"}
            </option>
          ) : (
            <>
              {!connections.some(({ id }) => id === selectedConnectionId) && (
                <option value={selectedConnectionId} disabled>
                  {selectedConnectionId
                    ? "Previous connection unavailable"
                    : "—"}
                </option>
              )}
              {connections.map((connection) => (
                <option key={connection.id} value={connection.id}>
                  {queryConnectionName(connection)} ({connection.type})
                </option>
              ))}
            </>
          )}
        </select>
      )}

      {pinnedDatabase === undefined &&
        connections.length === 0 &&
        selectedConnectionId && (
          <Icon
            name="sync"
            size={11}
            spin
            style={{ opacity: 0.55, marginLeft: 2, flexShrink: 0 }}
            title="Loading connections…"
          />
        )}

      <button
        type="button"
        style={buildQueryPrimaryButtonStyle(runDisabled || runReviewRequired)}
        disabled={runDisabled || runReviewRequired}
        onClick={onRun}
        title={`Run query (${queryRunShortcutLabel()} / F5)`}
      >
        <Icon name="run" size={13} style={{ marginRight: 4 }} />
        Run
      </button>

      {status === "running" && (
        <button
          type="button"
          style={buildQueryGhostButtonStyle(false)}
          onClick={onCancel}
          title="Cancel running query"
        >
          <Icon name="debug-stop" size={13} style={{ marginRight: 4 }} />
          Stop
        </button>
      )}

      <button
        type="button"
        style={buildQueryGhostButtonStyle(clearDisabled)}
        disabled={clearDisabled}
        onClick={onClear}
        title="Clear query"
      >
        <Icon name="close" size={13} style={{ marginRight: 4 }} />
        Clear
      </button>

      <button
        type="button"
        style={buildQueryGhostButtonStyle(formatDisabled)}
        disabled={formatDisabled}
        onClick={onFormat}
        title={formatButtonTitle}
      >
        <Icon name="symbol-color" size={13} style={{ marginRight: 4 }} />
        Format
      </button>

      <button
        type="button"
        style={{
          ...buildQueryGhostButtonStyle(bookmarkDisabled),
          ...(bookmarked
            ? {
                color: "var(--vscode-charts-yellow, #e5c07b)",
                border: "1px solid var(--vscode-charts-yellow, #e5c07b)",
              }
            : {}),
        }}
        disabled={bookmarkDisabled}
        onClick={onBookmark}
        title={bookmarked ? "Already bookmarked" : "Add to Bookmarks"}
      >
        <Icon name="bookmark" size={13} style={{ marginRight: 4 }} />
        Bookmark
      </button>

      <div style={{ flex: 1 }} />

      {schemaLoading && (
        <span
          style={{
            fontSize: 11,
            opacity: 0.45,
            display: "flex",
            alignItems: "center",
            gap: 4,
            flexShrink: 0,
          }}
        >
          <Icon name="sync" size={11} spin />
          Indexing schema…
        </span>
      )}

      {!schemaLoading && schemaError && (
        <span
          role="status"
          title={`Schema autocomplete unavailable: ${schemaError}`}
          style={{
            fontSize: 11,
            opacity: 0.6,
            display: "flex",
            alignItems: "center",
            gap: 4,
            flexShrink: 0,
          }}
        >
          <Icon name="warning" size={11} />
          Schema unavailable
        </span>
      )}

      <span style={{ fontSize: 11, opacity: 0.35 }}>
        {queryRunShortcutLabel()}
      </span>
    </div>
  );
}
