import type { FilterExpression } from "../../../shared/tableTypes";
import { Icon } from "../Icon";
import { type ExportFormat, TableExportActions } from "./TableExportActions";
import {
  MAX_DRAFT_ROWS,
  TOOLBAR_H,
  tableButtonStyle,
  tableMutationProgressLabel,
} from "./tableViewHelpers";

interface TableToolbarProps {
  canSelectAndDeleteRows: boolean;
  committedFilters: FilterExpression[];
  deleting: boolean;
  /** A change preview is open: nothing runs until the user confirms it. */
  awaitingConfirmation?: boolean;
  executionTimeMs?: number;
  mutationBusy: boolean;
  schemaBlocked?: boolean;
  draftRowCount: number;
  readOnlyTable: boolean;
  selectedCount: number;
  totalCount: number;
  totalCountIsLowerBound: boolean;
  onAddRow: () => void;
  onDeleteSelected: () => void;
  onExport: (format: ExportFormat, filters: unknown[]) => void;
  onRefresh: () => void;
}

export function TableToolbar({
  canSelectAndDeleteRows,
  committedFilters,
  deleting,
  awaitingConfirmation = false,
  executionTimeMs,
  mutationBusy,
  schemaBlocked = false,
  draftRowCount,
  readOnlyTable,
  selectedCount,
  totalCount,
  totalCountIsLowerBound,
  onAddRow,
  onDeleteSelected,
  onExport,
  onRefresh,
}: TableToolbarProps) {
  return (
    <div
      style={{
        height: TOOLBAR_H,
        flexShrink: 0,
        display: "flex",
        alignItems: "center",
        gap: 6,
        padding: "0 10px",
        borderBottom: "1px solid var(--vscode-panel-border)",
        background: "var(--vscode-editorGroupHeader-tabsBackground)",
      }}
    >
      {!readOnlyTable && (
        <>
          <button
            type="button"
            style={tableButtonStyle(
              "primary",
              mutationBusy || schemaBlocked || draftRowCount >= MAX_DRAFT_ROWS,
            )}
            disabled={
              mutationBusy || schemaBlocked || draftRowCount >= MAX_DRAFT_ROWS
            }
            onClick={onAddRow}
          >
            <Icon name="add" size={13} style={{ marginRight: 4 }} />
            Add Row
          </button>
          {canSelectAndDeleteRows && (
            <button
              type="button"
              style={tableButtonStyle(
                "danger",
                selectedCount === 0 || mutationBusy || schemaBlocked,
              )}
              disabled={selectedCount === 0 || mutationBusy || schemaBlocked}
              onClick={onDeleteSelected}
            >
              <Icon name="trash" size={13} style={{ marginRight: 4 }} />
              {deleting
                ? tableMutationProgressLabel(awaitingConfirmation, "Deleting…")
                : `Delete (${selectedCount})`}
            </button>
          )}
        </>
      )}

      <button
        type="button"
        style={tableButtonStyle("ghost", mutationBusy)}
        disabled={mutationBusy}
        onClick={onRefresh}
      >
        <Icon name="refresh" size={13} style={{ marginRight: 4 }} />
        Refresh
      </button>
      <TableExportActions
        disabled={mutationBusy}
        onExport={(format) => onExport(format, committedFilters)}
      />
      <div style={{ flex: 1 }} />
      <span style={{ fontSize: 11, opacity: 0.5 }}>
        {executionTimeMs !== undefined && (
          <span style={{ marginRight: 8 }}>
            {executionTimeMs < 1000
              ? `${executionTimeMs}ms`
              : `${(executionTimeMs / 1000).toFixed(1)}s`}
          </span>
        )}
        {totalCountIsLowerBound
          ? totalCount > 0
            ? `At least ${totalCount.toLocaleString()} ${totalCount === 1 ? "row" : "rows"}`
            : "Total unavailable"
          : `${totalCount.toLocaleString()} ${totalCount === 1 ? "row" : "rows"} total`}
      </span>
    </div>
  );
}
