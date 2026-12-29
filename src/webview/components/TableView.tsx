import {
  type CSSProperties,
  useCallback,
  useEffect,
  useRef,
  useState,
} from "react";
import {
  type ColumnTypeMeta as ColumnMeta,
  type MongoValueTypeHint,
  tableWriteBlockReason,
} from "../../shared/tableTypes";
import type { Row } from "../types";
import { postMessage } from "../utils/messaging";
import { readWebviewState, updateWebviewState } from "../utils/vscodeState";
import { ABOVE_LOADING_OVERLAY, GridLoadingOverlay } from "./GridOverlay";
import { TableDialogs } from "./table/TableDialogs";
import type { ExportFormat } from "./table/TableExportActions";
import { TableFooter } from "./table/TableFooter";
import { TableGrid, type TableGridLayout } from "./table/TableGrid";
import {
  SavedNoticeBanner,
  TableMutationStatusBar,
  TableStatusBanners,
} from "./table/TableStatusBanners";
import { TableToolbar } from "./table/TableToolbar";
import {
  getInitialPageSize,
  INSERT_DEFAULT_SENTINEL,
  parsePersistedTableDraft,
  parsePersistedTableViewState,
  type TableFetchOptions,
  type TableSortState,
  tableButtonStyle,
  UNSAVED_NAVIGATION_WARNING,
} from "./table/tableViewHelpers";
import { useTableDataController } from "./table/useTableDataController";
import { useTableMutationController } from "./table/useTableMutationController";

interface Props {
  connectionId: string;
  database: string;
  schema: string;
  table: string;
  displayTableName?: string;
  isView?: boolean;
  connectionReadOnly?: boolean;
  mongoRowIdentity?: boolean;
  defaultPageSize?: number;
}

interface ExportChoiceState {
  format: ExportFormat;
  filters: unknown[];
  sort: TableSortState;
  page: number;
  pageSize: number;
  columns: ExportColumns;
}

interface ExportColumns {
  columnOrder: string[];
  hiddenColumns: string[];
}

// TableGrid reads this variable, so a load does not re-render its header.
const filterRowAboveOverlay = {
  "--rapidb-filter-row-z": ABOVE_LOADING_OVERLAY,
} as CSSProperties;

function resolveTableExportMessageType(format: ExportFormat) {
  return format === "csv" ? "exportCSV" : "exportJSON";
}

export function TableView({
  connectionId,
  database,
  schema,
  table,
  displayTableName = table,
  isView = false,
  connectionReadOnly = false,
  mongoRowIdentity = false,
  defaultPageSize,
}: Props) {
  const initialPageSize = getInitialPageSize(defaultPageSize);
  const tableDraftKey = JSON.stringify([connectionId, database, schema, table]);
  const [restoredState] = useState(() => {
    const persisted = readWebviewState<Record<string, unknown>>({});
    const draft = parsePersistedTableDraft(persisted.tableDraft, tableDraftKey);
    return {
      draft,
      view:
        draft?.mutation?.conflictView ??
        parsePersistedTableViewState(persisted.tableView, tableDraftKey),
    };
  });
  const effectiveReadOnly = isView || connectionReadOnly;
  const columnsRef = useRef<ColumnMeta[]>([]);
  const rowsRef = useRef<Row[]>([]);
  const mongoIdTypesRef = useRef<Array<"objectId" | "string" | null>>([]);
  const rowValueTypesRef = useRef<Array<Record<string, MongoValueTypeHint>>>(
    [],
  );
  const pkColsRef = useRef<string[]>([]);
  const scrollRef = useRef<HTMLDivElement>(null);
  const fetchPageRef = useRef<(options?: TableFetchOptions) => void>(
    () => undefined,
  );
  const preserveScrollPositionRef = useRef<() => void>(() => undefined);
  const mutationBridgeRef = useRef<{
    handleRowsCommitted: (
      rows: readonly Row[],
      primaryKeyColumns: readonly string[],
      previousMongoIdTypes: readonly ("objectId" | "string" | null)[],
      mongoIdTypes: readonly ("objectId" | "string" | null)[],
      previousRowValueTypes?: readonly Record<string, MongoValueTypeHint>[],
      nextRowValueTypes?: readonly Record<string, MongoValueTypeHint>[],
      conflictRefresh?: boolean,
    ) => void;
    resetForTableInit: () => void;
    handleReadFailed: () => void;
    handleReadReplaced: () => void;
    handleRowsDropped: () => void;
    isFilterNavigationBlocked: () => boolean;
    getMetadataRefreshState: () => {
      busy: boolean;
      hasWork: boolean;
      hasRowEdits?: boolean;
      hasDrafts?: boolean;
      reconciliationPending?: boolean;
      applyConflict?: boolean;
      applying?: boolean;
    };
  }>({
    handleRowsCommitted: () => undefined,
    resetForTableInit: () => undefined,
    handleReadFailed: () => undefined,
    handleReadReplaced: () => undefined,
    handleRowsDropped: () => undefined,
    isFilterNavigationBlocked: () => false,
    getMetadataRefreshState: () => ({ busy: false, hasWork: false }),
  });

  const [selected, setSelected] = useState<Set<number>>(new Set());
  const [exportChoice, setExportChoice] = useState<ExportChoiceState | null>(
    null,
  );
  const columnOrderRef = useRef<string[]>([]);
  const hiddenColumnIdsRef = useRef<Set<string>>(new Set());
  const gridLayoutRef = useRef<TableGridLayout | null>(null);
  const pasteStructureEpochRef = useRef(0);
  const data = useTableDataController({
    pasteStructureEpochRef,
    initialPageSize,
    initialView: restoredState.view,
    readOnlyTable: effectiveReadOnly,
    columnsRef,
    rowsRef,
    mongoIdTypesRef,
    rowValueTypesRef,
    pkColsRef,
    scrollRef,
    fetchPageRef,
    preserveScrollPositionRef,
    onTableInit: () => mutationBridgeRef.current.resetForTableInit(),
    getMetadataRefreshState: () =>
      mutationBridgeRef.current.getMetadataRefreshState(),
    isFilterNavigationBlocked: () =>
      mutationBridgeRef.current.isFilterNavigationBlocked(),
    onReadFailed: () => mutationBridgeRef.current.handleReadFailed(),
    onReadReplaced: () => mutationBridgeRef.current.handleReadReplaced(),
    onRowsDropped: () => mutationBridgeRef.current.handleRowsDropped(),
    onRowsCommitted: (
      rows,
      primaryKeyColumns,
      previousTypes,
      nextTypes,
      previousRowTypes,
      nextRowTypes,
      conflictRefresh,
    ) =>
      mutationBridgeRef.current.handleRowsCommitted(
        rows,
        primaryKeyColumns,
        previousTypes,
        nextTypes,
        previousRowTypes,
        nextRowTypes,
        conflictRefresh,
      ),
  });
  const getExportColumns = (): ExportColumns => {
    const columnNames = new Set(data.columns.map((column) => column.name));
    const ids = columnOrderRef.current.filter((id) => columnNames.has(id));
    const isHidden = (id: string) => hiddenColumnIdsRef.current.has(id);
    return {
      columnOrder: ids.filter((id) => !isHidden(id)),
      hiddenColumns: ids.filter(isHidden),
    };
  };

  const hasPrimaryKey = data.pkCols.length > 0;
  const canEditRows =
    !data.readOnlyTable && hasPrimaryKey && !data.mongoRowMutationBlockReason;
  const canSelectAndDeleteRows = canEditRows;

  const mutation = useTableMutationController({
    pasteStructureEpochRef,
    initialDraft: restoredState.draft,
    tableDraftKey,
    mongoRowIdentity,
    canEditRows,
    canInsertRows: !data.readOnlyTable,
    loading: data.loading,
    loadingRef: data.loadingRef,
    metadataBlockedRef: data.metadataBlockedRef,
    committedColumnNamesRef: data.committedColumnNamesRef,
    columnsRef,
    fetchPageRef,
    onWriteStart: data.settleOnShownView,
    getCommittedView: data.getCommittedView,
    pkColsRef,
    preserveScrollPositionRef,
    rowsRef,
    mongoIdTypesRef,
    rowValueTypesRef,
    selected,
  });

  mutationBridgeRef.current.resetForTableInit = mutation.resetForTableInit;
  mutationBridgeRef.current.handleRowsCommitted = mutation.handleRowsCommitted;
  mutationBridgeRef.current.handleReadFailed = mutation.handleReadFailed;
  mutationBridgeRef.current.handleReadReplaced = mutation.handleReadReplaced;
  mutationBridgeRef.current.handleRowsDropped = mutation.handleRowsDropped;
  mutationBridgeRef.current.isFilterNavigationBlocked =
    mutation.isFilterNavigationBlocked;
  mutationBridgeRef.current.getMetadataRefreshState =
    mutation.getMetadataRefreshState;
  const { setEditCell } = mutation;
  const cancelCellEdit = useCallback(() => setEditCell(null), [setEditCell]);

  const canPersistTableView =
    data.hasCommittedData || (data.initialSortCleared && data.loading);
  const reviewingConflict =
    mutation.applyConflictRefreshRequired ||
    mutation.unresolvedPendingEdits.some((entry) => entry.applyConflict);
  const { getCommittedView } = data;
  useEffect(() => {
    if (!canPersistTableView) return;
    updateWebviewState((state) => ({
      ...state,
      tableView: (reviewingConflict && getCommittedView(tableDraftKey)) || {
        tableKey: tableDraftKey,
        page: data.intendedPage,
        pageSize: data.requestedPageSize,
        sort: data.sort,
        filters: data.filterDrafts,
      },
    }));
  }, [
    canPersistTableView,
    data.filterDrafts,
    data.intendedPage,
    data.requestedPageSize,
    data.sort,
    getCommittedView,
    reviewingConflict,
    tableDraftKey,
  ]);

  useEffect(() => {
    void data.metadataTick;
    void data.loading;
    void mutation.pendingEdits;
    void mutation.newRows;
    void mutation.applying;
    void mutation.deleting;
    void mutation.editCell;
    void mutation.structuredCellDialog;
    void mutation.canUndo;
    void mutation.canRedo;
    void mutation.reconciliationRequired;
    data.retryMetadataRefresh();
    data.retryPendingFilter();
  }, [
    data.metadataTick,
    data.retryMetadataRefresh,
    data.retryPendingFilter,
    data.loading,
    mutation.pendingEdits,
    mutation.newRows,
    mutation.applying,
    mutation.deleting,
    mutation.editCell,
    mutation.structuredCellDialog,
    mutation.canUndo,
    mutation.canRedo,
    mutation.reconciliationRequired,
  ]);

  useEffect(() => {
    void data.rows;
    setSelected(new Set());
  }, [data.rows]);

  const totalPages = data.totalCountIsLowerBound
    ? null
    : Math.max(1, Math.ceil(data.totalCount / data.pageSize));
  const unresolvedPendingCount = mutation.unresolvedPendingEdits.length;
  const unresolvedPendingColumns = [
    ...new Set(
      mutation.unresolvedPendingEdits.flatMap((entry) => [
        ...entry.changes.keys(),
      ]),
    ),
  ];
  const unmatchablePendingCount = mutation.unresolvedPendingEdits.filter(
    (entry) => entry.baselineMissing,
  ).length;
  const pendingCount = mutation.pendingEdits.size + unresolvedPendingCount;
  const unsavedRowCount = pendingCount + mutation.newRows.length;
  const insertValueCount = mutation.newRows.reduce(
    (sum, row) =>
      sum +
      Object.values(row).filter(
        (cell) => cell.value !== INSERT_DEFAULT_SENTINEL,
      ).length,
    0,
  );
  const showMissingPrimaryKeyNotice =
    data.hasCommittedData &&
    !data.readOnlyTable &&
    !data.mongoRowMutationBlockReason &&
    data.isInitialized &&
    !hasPrimaryKey;
  const mutationBusy = data.loading || mutation.applying || mutation.deleting;
  const canLoadDifferentRows =
    unsavedRowCount === 0 &&
    !mutationBusy &&
    !mutation.applyConflictRefreshRequired &&
    !mutation.editCell &&
    !mutation.structuredCellDialog;
  const guardRowNavigation = (action: () => void) => {
    if (data.loadingRef.current) return;
    if (!canLoadDifferentRows) {
      mutation.blockNavigationWithUnsavedChanges();
      return;
    }
    action();
  };
  const changeFilter: typeof data.updateFilterDraft = (...change) => {
    // A filter typed while rows load is kept and applied after that read.
    const waitsForRead = data.loading || data.loadingRef.current;
    if (unsavedRowCount > 0 || (!waitsForRead && !canLoadDifferentRows)) {
      mutation.blockNavigationWithUnsavedChanges();
      return;
    }
    data.updateFilterDraft(...change);
  };
  // Rows edited after the filter was typed keep it waiting: say why.
  const filterWaitsForEdits =
    data.filterDraftPending && unsavedRowCount > 0 && !mutationBusy;
  const showRefetchOverlay = data.loading && data.hasCommittedData;
  const reconnect = () => {
    if (data.loadingRef.current) return;
    data.fetchPage({ refreshMetadata: true, reconnect: true });
  };
  const savedNotice = (
    <SavedNoticeBanner message={mutation.unloadedSaveNotice} />
  );
  const statusBanners = (
    <TableStatusBanners
      schemaWarning={data.schemaWarning}
      schemaWarningAction={data.schemaWarningAction}
      schemaWarningActionDisabled={mutationBusy}
      onSchemaWarningAction={(action) => {
        if (action === "reload") postMessage("reloadTable");
        else reconnect();
      }}
      rowMutationBlockReason={
        tableWriteBlockReason(data.columns) ??
        (data.hasCommittedData && !data.readOnlyTable
          ? data.mongoRowMutationBlockReason
          : null)
      }
      filterError={data.filterError}
      readError={data.readError}
      rowsPrecedeFilter={data.rowsPrecedeFilter}
      showMissingPrimaryKeyNotice={showMissingPrimaryKeyNotice}
      onDismissFilterError={data.clearFilterError}
      onDismissReadError={() => data.setReadError(null)}
    />
  );

  if (data.error) {
    const errorBox = (
      <div
        style={{
          margin: 12,
          padding: "10px 14px",
          borderRadius: 3,
          fontSize: 13,
          background: "var(--vscode-inputValidation-errorBackground)",
          border: "1px solid var(--vscode-inputValidation-errorBorder)",
          color: "var(--vscode-errorForeground)",
        }}
      >
        <div role="alert">
          <strong>Error:</strong> {data.error}
        </div>
        {data.canRetryInitialization && (
          <div style={{ display: "flex", gap: 6, marginTop: 8 }}>
            <button
              type="button"
              style={tableButtonStyle("primary")}
              onClick={data.retryInitialization}
            >
              Retry
            </button>
          </div>
        )}
        {data.canRetryInitialRead && (
          <div style={{ display: "flex", gap: 6, marginTop: 8 }}>
            <button
              type="button"
              style={tableButtonStyle("primary")}
              onClick={() => data.retryInitialRead()}
            >
              Retry
            </button>
            {data.requestedSort && (
              <button
                type="button"
                style={tableButtonStyle()}
                onClick={() => data.retryInitialRead(true)}
              >
                Clear Sort and Retry
              </button>
            )}
          </div>
        )}
      </div>
    );
    return (
      <>
        {savedNotice}
        {errorBox}
      </>
    );
  }

  if (!data.hasCommittedData) {
    const waitingForConnection =
      data.connectionInvalidated && Boolean(data.schemaWarning);
    return (
      <main
        aria-label={`Table data for ${displayTableName}`}
        aria-busy={!waitingForConnection}
        style={{
          display: "flex",
          flexDirection: "column",
          height: "100vh",
          overflow: "hidden",
          position: "relative",
        }}
      >
        {savedNotice}
        {waitingForConnection ? (
          statusBanners
        ) : (
          <GridLoadingOverlay mode="fullscreen" message="Loading data..." />
        )}
      </main>
    );
  }

  return (
    <main
      aria-label={`Table data for ${displayTableName}`}
      aria-busy={showRefetchOverlay}
      style={{
        display: "flex",
        flexDirection: "column",
        height: "100vh",
        overflow: "hidden",
        position: "relative",
        ...(showRefetchOverlay && filterRowAboveOverlay),
      }}
    >
      {showRefetchOverlay && (
        <GridLoadingOverlay
          mode="overlay"
          message="Loading data..."
          trapFocus
        />
      )}

      {savedNotice}
      {statusBanners}

      <TableToolbar
        canSelectAndDeleteRows={canSelectAndDeleteRows}
        committedFilters={data.committedFilters}
        deleting={mutation.deleting}
        awaitingConfirmation={mutation.mutationPreview !== null}
        executionTimeMs={data.executionTimeMs}
        mutationBusy={mutationBusy}
        exportBlocked={data.connectionInvalidated}
        schemaBlocked={
          Boolean(data.schemaWarning) ||
          mutation.reconciliationRequired ||
          unresolvedPendingCount > 0
        }
        draftRowCount={mutation.newRows.length}
        readOnlyTable={data.readOnlyTable}
        selectedCount={selected.size}
        totalCount={data.totalCount}
        totalCountIsLowerBound={data.totalCountIsLowerBound}
        onAddRow={mutation.startInsertRow}
        onDeleteSelected={mutation.deleteSelected}
        onExport={(format, filters) => {
          if (
            data.totalCountIsLowerBound ||
            data.totalCount > data.rows.length
          ) {
            setExportChoice({
              format,
              filters,
              sort: data.sort,
              page: data.page,
              pageSize: data.pageSize,
              columns: getExportColumns(),
            });
            return;
          }

          postMessage(resolveTableExportMessageType(format), {
            sort: data.sort,
            filters,
            ...getExportColumns(),
          });
        }}
        onRefresh={() => {
          if (!mutation.retryReconciliation(data.connectionInvalidated)) {
            if (unresolvedPendingCount > 0)
              data.fetchPage({ refreshData: true, reconnect: true });
            else if (data.connectionInvalidated) reconnect();
            else
              guardRowNavigation(() =>
                data.fetchPage({ refreshMetadata: true }),
              );
          }
        }}
      />

      <TableMutationStatusBar
        applyStatus={
          mutation.applyStatus ??
          (filterWaitsForEdits ? UNSAVED_NAVIGATION_WARNING : null)
        }
        applyStatusNeedsRefresh={mutation.applyStatusNeedsRefresh}
        schemaBlocked={
          Boolean(data.schemaWarning) ||
          mutation.reconciliationRequired ||
          unresolvedPendingCount > 0
        }
        reconciliationPending={mutation.reconciliationRequired}
        applying={mutation.applying}
        awaitingConfirmation={mutation.mutationPreview !== null}
        loading={data.loading}
        insertValueCount={insertValueCount}
        mutErr={mutation.mutErr}
        newRowExists={mutation.newRows.length > 0}
        readOnlyTable={data.readOnlyTable}
        unsavedRowCount={unsavedRowCount}
        unresolvedPendingCount={unresolvedPendingCount}
        unresolvedPendingColumns={unresolvedPendingColumns}
        conflictDrafts={mutation.unresolvedPendingEdits.filter(
          (entry) => entry.applyConflict,
        )}
        unmatchablePendingCount={unmatchablePendingCount}
        canUndo={mutation.canUndo}
        canRedo={mutation.canRedo}
        onApplyChanges={mutation.applyChanges}
        onDismissApplyStatus={() => {
          // The button goes away with the banner; do not lose the focus.
          if (mutation.dismissApplyStatus())
            scrollRef.current?.focus({ preventScroll: true });
        }}
        onDismissMutationError={mutation.dismissMutationError}
        onAcknowledgeDeleteRecovery={
          mutation.canAcknowledgeDeleteRecovery
            ? mutation.acknowledgeDeleteRecovery
            : undefined
        }
        onRevertChanges={() => {
          if (mutation.revertChanges()) setSelected(new Set());
        }}
        onDiscardUnresolved={
          mutation.applyConflictRefreshRequired
            ? undefined
            : mutation.discardUnresolvedPendingEdits
        }
        onUndo={mutation.undoAction}
        onRedo={mutation.redoAction}
      />

      <TableGrid
        key={tableDraftKey}
        columnOrderRef={columnOrderRef}
        hiddenColumnIdsRef={hiddenColumnIdsRef}
        layoutRef={gridLayoutRef}
        layoutKey={tableDraftKey}
        pasteStructureEpochRef={pasteStructureEpochRef}
        mongoColumnTypes={mongoRowIdentity}
        canEditRows={
          canEditRows &&
          !mutationBusy &&
          !mutation.reconciliationRequired &&
          unresolvedPendingCount === 0
        }
        canPasteIntoPersistedRows={canEditRows && unresolvedPendingCount === 0}
        getPasteBlockReason={mutation.getPasteBlockReason}
        getRowMutationBlockReason={mutation.getRowMutationBlockReason}
        getRowUpdateBlockReason={mutation.getRowUpdateBlockReason}
        canSelectAndDeleteRows={
          canSelectAndDeleteRows &&
          !data.schemaWarning &&
          !mutation.reconciliationRequired &&
          unresolvedPendingCount === 0
        }
        rowSelectionDisabled={mutationBusy}
        rowsNotLoaded={
          data.totalCountIsLowerBound &&
          data.totalCount === 0 &&
          (data.readError ?? data.filterError) !== null
        }
        colSizes={data.colSizes}
        columns={data.columns}
        nonSortableColumnNames={data.pageScopedColumnNames}
        editCell={mutation.editCell}
        filterDrafts={data.filterDrafts}
        loading={data.loading}
        loadingRef={data.loadingRef}
        fetchEpochRef={data.fetchEpochRef}
        newRows={mutation.newRows}
        onCancelEdit={cancelCellEdit}
        onEditorDirtyChange={mutation.setInlineEditorDirty}
        onBatchCellEdit={mutation.commitBatchCellEdits}
        onCommitCellEdit={mutation.commitCellEdit}
        onCommitDraftCellEdit={mutation.commitDraftCellEdit}
        onMixedBatchEdit={mutation.commitMixedBatchEdits}
        onFilterDraftChange={changeFilter}
        onOpenStructuredCell={mutation.openStructuredCellDialog}
        getRowCellColumn={mutation.getRowCellColumn}
        onSelectionChange={setSelected}
        onSort={(column) => guardRowNavigation(() => data.handleSort(column))}
        onStartDraftEdit={mutation.handleStartDraftEdit}
        onStartEdit={mutation.handleStartEdit}
        pendingEdits={mutation.pendingEdits}
        rows={data.rows}
        scrollRef={scrollRef}
        selected={selected}
        sort={data.sort}
      />

      <TableFooter
        page={data.page}
        pageSize={data.pageSize}
        totalPages={totalPages}
        hasNextPage={
          totalPages === null
            ? data.rows.length === data.pageSize
            : data.page < totalPages
        }
        onNextPage={() =>
          guardRowNavigation(() => data.turnPage(1, totalPages))
        }
        onPreviousPage={() =>
          guardRowNavigation(() => data.turnPage(-1, totalPages))
        }
        onPageSizeChange={(pageSize) =>
          guardRowNavigation(() => data.changePageSize(pageSize))
        }
      />

      <TableDialogs
        exportChoice={exportChoice}
        mutationPreview={mutation.mutationPreview}
        structuredCellDialog={mutation.structuredCellDialog}
        rowsLength={data.rows.length}
        totalCount={data.totalCount}
        totalCountIsLowerBound={data.totalCountIsLowerBound}
        onCancelExport={() => setExportChoice(null)}
        onCancelMutationPreview={mutation.cancelMutationPreview}
        onCancelStructuredCellDialog={mutation.cancelStructuredCellDialog}
        onChangeStructuredCellDialog={mutation.updateStructuredCellDialogDraft}
        onConfirmMutationPreview={mutation.confirmMutationPreview}
        onConfirmStructuredCellDialog={mutation.confirmStructuredCellDialog}
        onExportAll={() => {
          if (!exportChoice) {
            return;
          }

          postMessage(resolveTableExportMessageType(exportChoice.format), {
            sort: exportChoice.sort,
            filters: exportChoice.filters,
            ...exportChoice.columns,
          });
          setExportChoice(null);
        }}
        onExportVisible={() => {
          if (!exportChoice) {
            return;
          }

          postMessage(resolveTableExportMessageType(exportChoice.format), {
            sort: exportChoice.sort,
            filters: exportChoice.filters,
            limitToPage: {
              page: exportChoice.page,
              pageSize: exportChoice.pageSize,
            },
            ...exportChoice.columns,
          });
          setExportChoice(null);
        }}
        onSetStructuredCellDialogNull={mutation.setStructuredCellDialogNull}
        onSetStructuredCellDialogDefault={
          mutation.setStructuredCellDialogDefault
        }
      />
    </main>
  );
}
