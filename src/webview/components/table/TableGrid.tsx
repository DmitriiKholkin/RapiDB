import {
  flexRender,
  getCoreRowModel,
  type ColumnDef as TanColumnDef,
  useReactTable,
} from "@tanstack/react-table";
import {
  defaultRangeExtractor,
  useVirtualizer,
  type Range as VirtualRange,
} from "@tanstack/react-virtual";
import React, {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { redisBinarySnapshotDisplay } from "../../../shared/redisValueSnapshot";
import {
  type ColumnTypeMeta as ColumnMeta,
  type FilterDraft,
  type FilterDraftMap,
  isNumericCategory,
} from "../../../shared/tableTypes";
import type { ClipboardTextPayload } from "../../../shared/webviewContracts";
import type { QueryResult, QueryStatus } from "../../store";
import type {
  EditTarget,
  InsertDraftRow,
  PendingEdits,
  Row,
} from "../../types";
import { getCellPreviewTitle } from "../../utils/cellPreview";
import {
  buildCellSelectionClassName,
  buildGridRowCss,
} from "../../utils/cellSelectionBorders";
import { columnLabel } from "../../utils/columnLabel";
import { injectStyleOnce } from "../../utils/cssVar";
import { isEditableElement } from "../../utils/editableElement";
import { onMessage, postMessage } from "../../utils/messaging";
import {
  formatNormalizedPasteValue,
  PASTE_LOADING_MESSAGE,
  type PasteError,
  type PasteValidationError,
  parseTsv,
  validatePasteData,
  validatePasteValue,
} from "../../utils/pasteUtils";
import { KEEPS_FOCUS_WHILE_LOADING } from "../GridOverlay";
import { Icon, visuallyHiddenStyle } from "../Icon";
import { CellDisplay } from "./CellDisplay";
import { ColumnFilterControl } from "./ColumnFilterControl";
import { EditInput, toEditValue } from "./EditInput";
import { GridContextMenu } from "./GridContextMenu";
import { QueryModeTableGrid } from "./grid/QueryModeTableGrid";
import {
  BottomSpacerRow,
  ColumnGapCell,
  ColumnResizeHandle,
  GridErrorAlert,
  getBaseTableStyle,
  getDisplaySize,
  HeaderContent,
  isCollapsedWidth,
  TopSpacerRow,
} from "./gridSubComponents";
import {
  getStructuredCellDialogValue,
  type StructuredCellDialogValue,
} from "./structuredCellDialog";
import {
  buildColumnHeaderTitle,
  canEditColumn,
  canOpenColumn,
  canUpdateColumn,
  FILTER_H,
  HEADER_H,
  INSERT_DEFAULT_SENTINEL,
  keyIconColor,
  ROW_H,
  type TableSortState,
} from "./tableViewHelpers";
import {
  type CellRange,
  type CellSelectionRowHandlers,
  getCellFromPoint,
  useCellSelection,
} from "./useCellSelection";
import { useColumnDragReorder } from "./useColumnDragReorder";
import {
  type ColumnSlot,
  rowSelection,
  useGridColumns,
  useGridEvent,
} from "./useGridColumns";

injectStyleOnce(
  "rapidb-table-row-style",
  buildGridRowCss(
    ".rdb-trow",
    '.rdb-trow:not([data-selected="true"]):hover',
    "rdb-tcell",
  ),
);
injectStyleOnce(
  "rapidb-results-row-style",
  buildGridRowCss(".rdb-rrow", ".rdb-rrow:hover", "rdb-rcell"),
);
injectStyleOnce(
  "rapidb-column-drag-style",
  [
    "th[data-column-id] { cursor: grab; }",
    "th[data-column-id]:active { cursor: grabbing; }",
    '[data-column-dragging="true"] {',
    "  cursor: grabbing !important;",
    "  user-select: none !important;",
    "  background: var(--vscode-editor-selectionBackground, rgba(38, 79, 120, 0.6)) !important;",
    "  border-color: transparent !important;",
    "}",
    ".rapidb-column-drag-ghost {",
    "  position: fixed;",
    "  z-index: 10000;",
    "  pointer-events: none;",
    "  background: var(--vscode-editorGroupHeader-tabsBackground);",
    "  border: 1px solid var(--vscode-focusBorder);",
    "  box-shadow: 0 4px 12px rgba(0,0,0,0.3);",
    "  display: flex;",
    "  align-items: center;",
    "  gap: 4px;",
    "  padding: 0 8px;",
    "  height: 26px;",
    "  font-size: 12px;",
    "  font-weight: 600;",
    "  font-family: var(--vscode-editor-font-family, monospace);",
    "  white-space: nowrap;",
    "  opacity: 0.95;",
    "  border-radius: 3px;",
    "}",
  ].join("\n"),
);

function toDraftEditInitialValue(value: unknown): string | null {
  if (value === INSERT_DEFAULT_SENTINEL) {
    return "";
  }

  return toEditValue(value);
}

function resolveRedisValueEditColumn(
  column: ColumnMeta,
  storageType: unknown,
): ColumnMeta {
  if (!column.redisValue) return column;
  switch (storageType) {
    case "string":
      return { ...column, nativeType: storageType, category: "text" };
    case "hash":
      return { ...column, nativeType: storageType, category: "json" };
    case "list":
    case "set":
    case "zset":
    case "stream":
      return { ...column, nativeType: storageType, category: "array" };
    default:
      return { ...column, category: "other" };
  }
}

export interface TableGridLayout {
  key: string;
  columnNames: string[];
  columnOrder: string[];
  columnSizing: Record<string, number>;
}

interface TableGridProps {
  /** An error replaced the rows, so their absence says nothing about the table. */
  rowsNotLoaded?: boolean;
  getRowMutationBlockReason?: (rowIdx: number) => string | null;
  getRowUpdateBlockReason?: (rowIdx: number) => string | null;
  canEditRows: boolean;
  canPasteIntoPersistedRows?: boolean;
  getPasteBlockReason?: () => string | null;
  canSelectAndDeleteRows: boolean;
  rowSelectionDisabled?: boolean;
  colSizes: Record<string, number>;
  columns: readonly ColumnMeta[];
  editCell: EditTarget | null;
  filterDrafts: FilterDraftMap;
  loading: boolean;
  loadingRef: React.MutableRefObject<boolean>;
  fetchEpochRef: React.MutableRefObject<number>;
  newRows: InsertDraftRow[];
  onCancelEdit: () => void;
  onEditorDirtyChange?: (dirty: boolean) => void;
  onBatchCellEdit: (
    edits: Array<{
      rowIdx: number;
      column: ColumnMeta;
      newVal: string | null;
      originalVal: unknown;
    }>,
  ) => PasteError[] | undefined;
  onCommitCellEdit: (
    rowIdx: number,
    column: ColumnMeta,
    newVal: string | null,
    originalVal: unknown,
  ) => void;
  onCommitDraftCellEdit: (
    rowIdx: number,
    column: ColumnMeta,
    value: string | null,
  ) => void;
  onMixedBatchEdit: (
    draftEdits: Array<{
      rowIdx: number;
      column: ColumnMeta;
      newVal: string | null;
    }>,
    persistedEdits: Array<{
      rowIdx: number;
      column: ColumnMeta;
      newVal: string | null;
      originalVal: unknown;
    }>,
  ) => PasteError[] | undefined;
  onFilterDraftChange: (
    columnName: string,
    nextDraft: FilterDraft | undefined,
    options?: { applyImmediately?: boolean },
  ) => void;
  onSelectionChange: (selection: Set<number>) => void;
  onSort: (column: string) => void;
  nonSortableColumnNames?: ReadonlySet<string>;
  getRowCellColumn?: (rowIdx: number, column: ColumnMeta) => ColumnMeta;
  onOpenStructuredCell: (options: {
    rowKind: "persisted" | "draft";
    rowIdx?: number;
    column: ColumnMeta;
    value: StructuredCellDialogValue;
    currentValue: unknown;
    originalValue: unknown;
    readOnly: boolean;
  }) => void;
  onStartDraftEdit: (rowIdx: number, column: ColumnMeta) => void;
  onStartEdit: (rowIdx: number, column: ColumnMeta) => void;
  pendingEdits: PendingEdits;
  rows: Row[];
  scrollRef: React.RefObject<HTMLDivElement | null>;
  selected: ReadonlySet<number>;
  sort: TableSortState;
  columnOrderRef?: React.MutableRefObject<string[]>;
  hiddenColumnIdsRef?: React.MutableRefObject<Set<string>>;
  layoutRef?: React.MutableRefObject<TableGridLayout | null>;
  layoutKey?: string;
  pasteStructureEpochRef?: React.MutableRefObject<number>;
  mongoColumnTypes?: boolean;
}

interface QueryModeTableGridProps {
  mode: "query";
  status: QueryStatus;
  result: QueryResult | null;
}

type UnifiedTableGridProps = TableGridProps | QueryModeTableGridProps;

export function TableGrid(props: UnifiedTableGridProps) {
  if ("mode" in props && props.mode === "query") {
    return <QueryModeTableGrid status={props.status} result={props.result} />;
  }

  const tableProps = props as TableGridProps;
  return <TableDataGrid {...tableProps} />;
}

function TableDataGrid({
  getRowCellColumn,
  getRowMutationBlockReason,
  getRowUpdateBlockReason = getRowMutationBlockReason,
  canEditRows,
  canPasteIntoPersistedRows = canEditRows,
  getPasteBlockReason,
  canSelectAndDeleteRows,
  rowSelectionDisabled = false,
  rowsNotLoaded = false,
  colSizes: defaultColSizes,
  columns,
  editCell,
  filterDrafts,
  loading,
  loadingRef,
  fetchEpochRef,
  newRows,
  onCancelEdit,
  onEditorDirtyChange,
  onBatchCellEdit,
  onCommitCellEdit,
  onCommitDraftCellEdit,
  onMixedBatchEdit,
  onFilterDraftChange,
  onSelectionChange,
  onSort,
  nonSortableColumnNames,
  onOpenStructuredCell,
  onStartDraftEdit,
  onStartEdit,
  pendingEdits,
  rows,
  scrollRef,
  selected,
  sort,
  columnOrderRef: exportColumnOrderRef,
  hiddenColumnIdsRef,
  layoutRef,
  layoutKey = "",
  pasteStructureEpochRef,
  mongoColumnTypes = false,
}: TableGridProps) {
  const selectableRowIndexes = useMemo(
    () =>
      rows.flatMap((_, index) =>
        getRowMutationBlockReason?.(index) ? [] : [index],
      ),
    [rows, getRowMutationBlockReason],
  );
  const columnsMap = useMemo(
    () => new Map(columns.map((column) => [column.name, column])),
    [columns],
  );

  const colSizes = useMemo(() => {
    const sizes: Record<string, number> = Object.create(null);
    for (const name of columnsMap.keys()) {
      if (Object.hasOwn(defaultColSizes, name)) {
        sizes[name] = defaultColSizes[name];
      }
    }
    return sizes;
  }, [defaultColSizes, columnsMap]);

  const columnsMapRef = useRef(columnsMap);

  const selectionColumnId = useMemo(() => {
    let id = "__sel";
    while (columnsMap.has(id)) id += "_";
    return id;
  }, [columnsMap]);
  // The grid knows columns by name, but TanStack refuses an empty id. Only
  // TanStack sees this one, and no column of the table has it as its name.
  const emptyNameId = useMemo(() => {
    let id = "__empty";
    while (columnsMap.has(id)) id += "_";
    return id;
  }, [columnsMap]);
  const [restoredLayout] = useState(() =>
    layoutRef?.current?.key === layoutKey ? layoutRef.current : null,
  );
  const [columnSizingState, setColumnSizing] = useState<Record<string, number>>(
    () => {
      const { [selectionColumnId]: _, ...sizing } =
        restoredLayout?.columnSizing ?? {};
      return sizing;
    },
  );
  const columnSizing = useMemo<Record<string, number>>(
    () => Object.assign(Object.create(null), columnSizingState),
    [columnSizingState],
  );
  const [columnOrder, setColumnOrder] = useState<string[]>(
    () => restoredLayout?.columnOrder ?? [],
  );
  const columnOrderRef = useRef(columnOrder);
  const syncedColumnNamesRef = useRef<string[]>(
    restoredLayout?.columnNames ?? [],
  );

  useEffect(() => {
    void columns;
    if (!layoutRef) return;
    layoutRef.current = {
      key: layoutKey,
      columnNames: syncedColumnNamesRef.current,
      columnOrder,
      columnSizing: columnSizingState,
    };
  }, [layoutRef, layoutKey, columns, columnOrder, columnSizingState]);
  const columnSizingRef = useRef(columnSizing);
  const colSizesRef = useRef(colSizes);

  useLayoutEffect(() => {
    columnsMapRef.current = columnsMap;
    columnOrderRef.current = columnOrder;
    columnSizingRef.current = columnSizing;
    colSizesRef.current = colSizes;
  }, [columnOrder, columnSizing, colSizes, columnsMap]);

  useEffect(() => {
    if (exportColumnOrderRef) {
      exportColumnOrderRef.current = columnOrder;
    }
  }, [columnOrder, exportColumnOrderRef]);

  useEffect(() => {
    if (!hiddenColumnIdsRef) return;
    const hidden = new Set<string>();
    for (const id of columnOrder) {
      const size = columnSizing[id] ?? colSizes[id] ?? 160;
      if (size <= 1) {
        hidden.add(id);
      }
    }
    hiddenColumnIdsRef.current = hidden;
  }, [columnOrder, columnSizing, colSizes, hiddenColumnIdsRef]);

  const containerRef = React.useRef<HTMLDivElement>(null);
  const [pasteErrors, setPasteErrors] = useState<PasteError[]>([]);
  const [copyBlocked, setCopyBlocked] = useState(false);
  const newRowsRef = useRef(newRows);
  const pendingEditsRef = useRef(pendingEdits);
  const scrollToCellRef = useRef<(row: number, col: number) => void>(() => {});

  useLayoutEffect(() => {
    newRowsRef.current = newRows;
    pendingEditsRef.current = pendingEdits;
  }, [newRows, pendingEdits]);

  const dataColCount = columns.length;
  const selColOffset = canSelectAndDeleteRows ? 1 : 0;
  const totalColCount = dataColCount + selColOffset;

  const onCellNavigate = useCallback((row: number, col: number) => {
    scrollToCellRef.current(row, col);
  }, []);

  const getCellValue = useCallback(
    (rowIndex: number, colIndex: number) => {
      const colId = columnOrderRef.current[colIndex];
      if (colId === undefined || colId === selectionColumnId) return undefined;
      if (rowIndex < 0) {
        const draftIdx = rowIndex + newRowsRef.current.length;
        const draft = newRowsRef.current[draftIdx];
        if (!draft) return undefined;
        const dv = Object.hasOwn(draft, colId)
          ? draft[colId]?.value
          : undefined;
        if (dv === INSERT_DEFAULT_SENTINEL) return undefined;
        return dv;
      }
      const row = rows[rowIndex];
      if (!row) return undefined;
      const pendingRow = pendingEdits.get(rowIndex);
      const value = pendingRow?.has(colId)
        ? pendingRow.get(colId)
        : Object.hasOwn(row, colId)
          ? row[colId]
          : undefined;
      return (
        redisBinarySnapshotDisplay(
          value,
          columnsMapRef.current.get(colId)?.nativeType,
        ) ?? value
      );
    },
    [rows, pendingEdits, selectionColumnId],
  );

  const handleCopyText = useCallback((text: string) => {
    setCopyBlocked(false);
    postMessage("writeClipboard", { text });
  }, []);

  const handleAbsentCopy = useCallback(() => setCopyBlocked(true), []);

  const clipboardRecipientRef = useRef(`table-grid:${crypto.randomUUID()}`);
  const pendingPasteRef = useRef<
    | {
        requestId: string;
        range: CellRange;
        context: { row: number; col: number } | null;
        fetchEpoch: number;
        structureEpoch: number | undefined;
        edits: PendingEdits;
        drafts: InsertDraftRow[];
      }
    | { requestId: string; blockedReason: string }
    | null
  >(null);
  const committedStructureEpochRef = useRef(pasteStructureEpochRef?.current);
  const layoutUpdatePendingRef = useRef(false);
  const selectionRangeRef = useRef<CellRange | null>(null);
  const pasteContextRef = useRef<{
    current: { row: number; col: number } | null;
  } | null>(null);

  const getBusyPasteMessage = useCallback(
    () =>
      loadingRef.current
        ? PASTE_LOADING_MESSAGE
        : (getPasteBlockReason?.() ?? null),
    [loadingRef, getPasteBlockReason],
  );
  const canHandlePersistedPaste = useCallback(
    () =>
      canPasteIntoPersistedRows &&
      (canEditRows || Boolean(getBusyPasteMessage())),
    [canPasteIntoPersistedRows, canEditRows, getBusyPasteMessage],
  );

  const pasteLayout = JSON.stringify(
    columnOrder.map((id) => [
      id,
      isCollapsedWidth(columnSizing[id] ?? colSizes[id] ?? 160),
    ]),
  );
  useLayoutEffect(() => {
    committedStructureEpochRef.current = pasteStructureEpochRef?.current;
    layoutUpdatePendingRef.current = false;
  });
  // biome-ignore lint/correctness/useExhaustiveDependencies: these values invalidate an outstanding request, not a derived render value.
  useLayoutEffect(() => {
    const request = pendingPasteRef.current;
    if (request && "range" in request) {
      const blockedReason = getBusyPasteMessage();
      pendingPasteRef.current = blockedReason
        ? { requestId: request.requestId, blockedReason }
        : null;
    }
    setCopyBlocked(false);
  }, [
    pasteLayout,
    columns,
    rows,
    newRows.length,
    pasteStructureEpochRef ? null : newRows,
    pasteStructureEpochRef,
    canEditRows,
    canSelectAndDeleteRows,
    loading,
    fetchEpochRef,
    getBusyPasteMessage,
  ]);

  const handlePaste = useCallback(
    (fromContextMenu = false) => {
      if (
        layoutUpdatePendingRef.current ||
        committedStructureEpochRef.current !== pasteStructureEpochRef?.current
      )
        return;
      const contextCell = fromContextMenu
        ? pasteContextRef.current?.current
        : null;
      const range = contextCell
        ? {
            anchorRow: contextCell.row,
            anchorCol: contextCell.col,
            activeRow: contextCell.row,
            activeCol: contextCell.col,
          }
        : selectionRangeRef.current;
      if (!range) return;
      const targetRow = Math.min(range.anchorRow, range.activeRow);
      if (targetRow >= 0 && !canHandlePersistedPaste()) return;
      if (targetRow < -newRowsRef.current.length) return;
      const reason = getBusyPasteMessage();
      if (reason) {
        pendingPasteRef.current = null;
        setPasteErrors([{ kind: "blocked", message: reason }]);
        return;
      }
      const requestId = crypto.randomUUID();
      pendingPasteRef.current = {
        requestId,
        range: { ...range },
        context: contextCell ?? null,
        fetchEpoch: fetchEpochRef.current,
        structureEpoch: pasteStructureEpochRef?.current,
        edits: pendingEditsRef.current,
        drafts: newRowsRef.current,
      };
      postMessage("readClipboard", {
        requestId,
        recipient: clipboardRecipientRef.current,
      });
    },
    [
      canHandlePersistedPaste,
      getBusyPasteMessage,
      fetchEpochRef,
      pasteStructureEpochRef,
    ],
  );

  const isColumnCollapsed = useCallback(
    (visualColIndex: number) => {
      const colId = columnOrderRef.current[visualColIndex];
      if (colId === undefined || colId === selectionColumnId) return false;
      const size = columnSizing[colId] ?? colSizes[colId] ?? 160;
      return isCollapsedWidth(size);
    },
    [columnSizing, colSizes, selectionColumnId],
  );

  const selection = useCellSelection({
    rowCount: rows.length,
    colCount: totalColCount,
    minRow: newRows.length > 0 ? -newRows.length : 0,
    minCol: selColOffset,
    getCellValue,
    scrollRef,
    getCellFromPoint,
    onCopy: handleCopyText,
    onAbsentCopy: handleAbsentCopy,
    onPaste: handlePaste,
    isColumnCollapsed,
    onCellNavigate,
  });

  useLayoutEffect(() => {
    selectionRangeRef.current = selection.range;
    setCopyBlocked(false);
  }, [selection.range]);

  pasteContextRef.current = selection.contextMenuCellRef;

  const handleContextMenuOpen = useCallback(
    (target: HTMLElement) => {
      const cell = target.closest("td[data-row][data-col]");
      if (!cell || !containerRef.current?.contains(cell)) {
        selection.contextMenuCellRef.current = null;
        return;
      }
      const row = Number(cell.getAttribute("data-row"));
      const col = Number(cell.getAttribute("data-col"));
      selection.contextMenuCellRef.current =
        Number.isInteger(row) && Number.isInteger(col) ? { row, col } : null;
    },
    [selection.contextMenuCellRef],
  );
  const handleContextMenuClose = useCallback(() => {
    selection.contextMenuCellRef.current = null;
  }, [selection.contextMenuCellRef]);

  const openCell = useCallback(
    (row: number, columnId: string) => {
      const schemaColumn = columnsMap.get(columnId);
      const isDraft = row < 0;
      const rowIdx = isDraft ? row + newRows.length : row;
      const column = schemaColumn?.redisValue
        ? resolveRedisValueEditColumn(
            schemaColumn,
            isDraft ? "string" : rows[rowIdx]?.type,
          )
        : schemaColumn && !isDraft
          ? (getRowCellColumn?.(rowIdx, schemaColumn) ?? schemaColumn)
          : schemaColumn;
      const rowKind = isDraft ? "draft" : "persisted";
      if (
        !canOpenColumn(column, rowKind) ||
        isCollapsedWidth(columnSizing[columnId] ?? colSizes[columnId] ?? 160) ||
        (editCell?.kind === rowKind &&
          editCell.rowIdx === rowIdx &&
          editCell.col === columnId)
      ) {
        return;
      }
      if (isDraft ? !newRows[rowIdx] : !rows[rowIdx]) return;

      const originalValue = isDraft
        ? Object.hasOwn(newRows[rowIdx], columnId)
          ? newRows[rowIdx][columnId]?.value
          : INSERT_DEFAULT_SENTINEL
        : rows[rowIdx][columnId];
      const pendingRow = pendingEdits.get(rowIdx);
      const currentValue = isDraft
        ? originalValue
        : pendingRow?.has(columnId)
          ? pendingRow.get(columnId)
          : originalValue;
      const structuredValue = getStructuredCellDialogValue(
        isDraft &&
          (currentValue === INSERT_DEFAULT_SENTINEL ||
            currentValue === undefined)
          ? column.redisValue
            ? undefined
            : null
          : currentValue,
        column,
      );
      if (structuredValue) {
        onOpenStructuredCell({
          rowKind,
          rowIdx,
          column,
          value: structuredValue,
          currentValue,
          originalValue: isDraft ? currentValue : originalValue,
          readOnly:
            !isDraft &&
            (!canEditRows ||
              !canUpdateColumn(column) ||
              redisBinarySnapshotDisplay(currentValue, column.nativeType) !==
                undefined ||
              Boolean(getRowUpdateBlockReason?.(rowIdx))),
        });
      } else {
        (isDraft ? onStartDraftEdit : onStartEdit)(rowIdx, column);
      }
    },
    [
      columnsMap,
      getRowCellColumn,
      newRows,
      rows,
      columnSizing,
      colSizes,
      editCell,
      pendingEdits,
      canEditRows,
      getRowUpdateBlockReason,
      onOpenStructuredCell,
      onStartDraftEdit,
      onStartEdit,
    ],
  );

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      const target = event.target instanceof HTMLElement ? event.target : null;
      if (
        event.key === "F2" &&
        selection.range &&
        target &&
        scrollRef.current?.contains(target) &&
        target.tagName !== "SELECT" &&
        document.activeElement?.tagName !== "SELECT" &&
        !isEditableElement(target) &&
        !isEditableElement(document.activeElement)
      ) {
        const columnId = columnOrderRef.current[selection.range.activeCol];
        if (columnId !== undefined) {
          event.preventDefault();
          openCell(selection.range.activeRow, columnId);
        }
        return;
      }
      if (
        (event.key === "v" || event.key === "V") &&
        (event.ctrlKey || event.metaKey) &&
        ((target !== scrollRef.current &&
          !(
            target?.matches("td[data-row][data-col]") &&
            scrollRef.current?.contains(target)
          )) ||
          document.activeElement !== scrollRef.current ||
          (!canHandlePersistedPaste() &&
            (selection.range
              ? Math.min(selection.range.anchorRow, selection.range.activeRow)
              : 0) >= 0))
      ) {
        return;
      }
      selection.handleKeyDown(event);
    };
    window.addEventListener("keydown", handleKeyDown, true);
    return () => window.removeEventListener("keydown", handleKeyDown, true);
  }, [
    canHandlePersistedPaste,
    openCell,
    scrollRef,
    selection.handleKeyDown,
    selection.range,
  ]);

  useEffect(() => {
    const handlePasteEvent = (event: ClipboardEvent) => {
      const scroll = scrollRef.current;
      const target = event.target;
      if (
        !scroll ||
        document.activeElement !== scroll ||
        (target !== scroll &&
          target !== event.currentTarget &&
          target !== document)
      ) {
        return;
      }
      const range = selectionRangeRef.current;
      if (!range) return;
      const topRow = Math.min(range.anchorRow, range.activeRow);
      if (topRow >= 0 && !canHandlePersistedPaste()) return;
      if (topRow < -newRowsRef.current.length) return;
      event.preventDefault();
      event.stopPropagation();
      handlePaste();
    };
    window.addEventListener("paste", handlePasteEvent, true);
    return () => window.removeEventListener("paste", handlePasteEvent, true);
  }, [canHandlePersistedPaste, handlePaste, scrollRef]);

  const handleCopy = useCallback(() => {
    const text = selection.copySelection();
    if (text) {
      handleCopyText(text);
    }
  }, [selection.copySelection, handleCopyText]);

  useEffect(() => {
    const handleClipboardText = ({
      requestId,
      recipient,
      text,
    }: ClipboardTextPayload) => {
      const request = pendingPasteRef.current;
      if (
        recipient !== clipboardRecipientRef.current ||
        !request ||
        request.requestId !== requestId
      )
        return;
      pendingPasteRef.current = null;
      if (!text.length) return;
      if ("blockedReason" in request) {
        setPasteErrors([{ kind: "blocked", message: request.blockedReason }]);
        return;
      }
      if (loadingRef.current) {
        setPasteErrors([{ kind: "blocked", message: PASTE_LOADING_MESSAGE }]);
        return;
      }
      if (
        request.fetchEpoch !== fetchEpochRef.current ||
        request.structureEpoch !== pasteStructureEpochRef?.current
      ) {
        return;
      }
      const { range: requestedRange, context: requestedContext } = request;
      // The clipboard can answer after the user edited a cell of this paste:
      // such a cell is left out, and here the user is told.
      const finishPaste = (
        errors: PasteError[] | undefined,
        skipped: number,
      ) => {
        setPasteErrors(
          errors?.length || skipped === 0
            ? (errors ?? [])
            : [
                {
                  kind: "skipped",
                  message:
                    skipped === 1
                      ? "1 cell was edited after this paste was asked for, so it kept its newer value."
                      : `${skipped} cells were edited after this paste was asked for, so they kept their newer values.`,
                },
              ],
        );
        if (
          !errors?.length &&
          requestedContext &&
          selection.contextMenuCellRef.current === requestedContext
        )
          selection.contextMenuCellRef.current = null;
      };

      const pasteData = parseTsv(text);
      if (pasteData.rows.length === 0) return;

      const startRow = Math.min(
        requestedRange.anchorRow,
        requestedRange.activeRow,
      );
      const anchorCol = Math.min(
        requestedRange.anchorCol,
        requestedRange.activeCol,
      );
      const startCol = anchorCol - selColOffset;

      if (!canEditRows && startRow >= 0) return;

      const visiblePasteColumns: ColumnMeta[] = [];
      for (let i = anchorCol; i < columnOrderRef.current.length; i++) {
        const colId = columnOrderRef.current[i];
        if (colId === selectionColumnId) continue;
        const size =
          columnSizingRef.current[colId] ?? colSizesRef.current[colId] ?? 160;
        if (isCollapsedWidth(size)) continue;
        const meta = columnsMapRef.current.get(colId);
        if (meta) {
          visiblePasteColumns.push(meta);
        }
      }

      if (visiblePasteColumns.length === 0) {
        setPasteErrors([
          {
            rowIndex: startRow,
            columnIndex: anchorCol,
            columnName: "",
            value: "",
            message: "No visible columns to paste into",
          },
        ]);
        return;
      }

      if (startCol < 0) {
        setPasteErrors([
          {
            rowIndex: startRow,
            columnIndex: anchorCol,
            columnName: "",
            value: "",
            message: "Cannot paste into selection column",
          },
        ]);
        return;
      }

      if (startRow < 0) {
        const draftCount = newRowsRef.current.length;
        if (draftCount === 0) return;

        const startVirtualIndex = startRow + draftCount;

        const errors: PasteValidationError[] = [];
        const normalizedCells: Array<{
          targetVirtualIndex: number;
          column: ColumnMeta;
          value: string;
          normalized: unknown;
        }> = [];

        for (let r = 0; r < pasteData.rows.length; r++) {
          const row = pasteData.rows[r];
          const targetVirtualIndex = startVirtualIndex + r;
          if (targetVirtualIndex >= draftCount) {
            errors.push({
              rowIndex: targetVirtualIndex,
              columnIndex: anchorCol,
              columnName: "",
              value: row.join("\t"),
              message: `Paste starting in a new row cannot continue into existing rows: ${pasteData.rows.length - r} more pasted row${pasteData.rows.length - r === 1 ? "" : "s"} than new rows. Add more new rows first.`,
            });
            break;
          }

          for (let c = 0; c < row.length; c++) {
            const value = row[c];
            const targetCol = startCol + c;
            const column = visiblePasteColumns[c];
            const reject = (columnName: string, message: string) => {
              errors.push({
                rowIndex: targetVirtualIndex,
                columnIndex: targetCol + selColOffset,
                columnName,
                value,
                message,
              });
            };
            if (!column) {
              reject("", "Paste would exceed the visible column bounds");
              continue;
            }

            const columnName = column.name;
            if (!canEditColumn(column)) {
              reject(
                columnName,
                `Cannot paste into read-only column "${columnName}"`,
              );
              continue;
            }

            const validation = validatePasteValue(
              value,
              column,
              pasteData.quoted?.[r]?.[c],
              { mongoTypes: mongoColumnTypes },
            );
            if (!validation.valid) {
              reject(column.name, validation.error ?? "Validation failed");
              continue;
            }

            normalizedCells.push({
              targetVirtualIndex,
              column,
              value,
              normalized: validation.coercedValue,
            });
          }
        }

        if (errors.length > 0) {
          setPasteErrors(errors);
          return;
        }

        const draftEdits = normalizedCells.map((cell) => ({
          rowIdx: cell.targetVirtualIndex,
          column: cell.column,
          newVal: formatNormalizedPasteValue(cell.value, cell.normalized),
        }));

        const current = draftEdits.filter(
          ({ rowIdx, column }) =>
            request.drafts[rowIdx]?.[column.name]?.value ===
            newRowsRef.current[rowIdx]?.[column.name]?.value,
        );
        finishPaste(
          current.length > 0 ? onMixedBatchEdit(current, []) : undefined,
          draftEdits.length - current.length,
        );
        return;
      }

      const validationResult = validatePasteData(
        pasteData,
        startRow,
        0,
        visiblePasteColumns,
        rows.length,
        canUpdateColumn,
        { mongoTypes: mongoColumnTypes },
      );

      if (validationResult.errors.length > 0) {
        setPasteErrors(validationResult.errors);
        return;
      }

      const edits: Array<{
        rowIdx: number;
        column: ColumnMeta;
        newVal: string | null;
        originalVal: unknown;
      }> = [];

      for (let r = 0; r < validationResult.rows.length; r++) {
        const normalizedRow = validationResult.rows[r];
        const targetRow = startRow + r;

        for (const cell of normalizedRow) {
          const persistedRow = rows[targetRow];
          const originalValue =
            persistedRow && Object.hasOwn(persistedRow, cell.column.name)
              ? persistedRow[cell.column.name]
              : undefined;
          const coercedValue = formatNormalizedPasteValue(
            cell.value,
            cell.normalized,
          );

          edits.push({
            rowIdx: targetRow,
            column: cell.column,
            newVal: coercedValue,
            originalVal: originalValue,
          });
        }
      }

      const current = edits.filter(
        ({ rowIdx, column }) =>
          request.edits.get(rowIdx)?.get(column.name) ===
          pendingEditsRef.current.get(rowIdx)?.get(column.name),
      );
      finishPaste(onBatchCellEdit(current), edits.length - current.length);
    };

    const unsubscribe = onMessage<ClipboardTextPayload>(
      "clipboardText",
      handleClipboardText,
    );

    return unsubscribe;
  }, [
    canEditRows,
    rows,
    selectionColumnId,
    selColOffset,
    onBatchCellEdit,
    onMixedBatchEdit,
    loadingRef,
    fetchEpochRef,
    pasteStructureEpochRef,
    mongoColumnTypes,
    selection.contextMenuCellRef.current,
    selection.contextMenuCellRef,
  ]);

  useEffect(() => {
    void rows;
    void selColOffset;
    selection.clearSelection();
    selection.contextMenuCellRef.current = null;
  }, [
    rows,
    selColOffset,
    selection.clearSelection,
    selection.contextMenuCellRef,
  ]);

  useLayoutEffect(() => {
    const columnNames = columns.map((column) => column.name);
    const previousNames = syncedColumnNamesRef.current;
    syncedColumnNamesRef.current = columnNames;
    const previous = columnOrderRef.current;
    const previousNameSet = new Set(previousNames);
    const previousDataOrder = previous.filter((id) => previousNameSet.has(id));
    const reordered = previousDataOrder.some(
      (id, index) => id !== previousNames[index],
    );
    const available = new Set(columnNames);
    setColumnSizing((current) => {
      const stale = Object.keys(current).filter((id) => !available.has(id));
      if (stale.length === 0 || available.size === 0) return current;
      const pruned = { ...current };
      for (const id of stale) delete pruned[id];
      return pruned;
    });
    const retained = reordered
      ? previousDataOrder.filter((id) => available.has(id))
      : columnNames;
    const retainedSet = new Set(retained);
    const next = [
      ...(canSelectAndDeleteRows ? [selectionColumnId] : []),
      ...retained,
      ...columnNames.filter((name) => !retainedSet.has(name)),
    ];
    if (
      next.length === previous.length &&
      next.every((id, index) => id === previous[index])
    )
      return;
    if (previous.some((id, index) => id !== next[index])) {
      selection.clearSelection();
      selection.contextMenuCellRef.current = null;
    }
    columnOrderRef.current = next;
    setColumnOrder(next);
  }, [
    columns,
    canSelectAndDeleteRows,
    selectionColumnId,
    selection.clearSelection,
    selection.contextMenuCellRef,
  ]);

  const resizeCleanupRef = useRef<(() => void) | null>(null);
  const cancelResize = useCallback(() => {
    resizeCleanupRef.current?.();
  }, []);
  useEffect(() => cancelResize, [cancelResize]);

  const {
    onHeaderMouseDown: handleHeaderMouseDown,
    cancelDrag,
    consumeDragClick,
  } = useColumnDragReorder({
    getColumnOrder: () => columnOrderRef.current,
    setColumnOrder: (updater) => {
      pendingPasteRef.current = null;
      layoutUpdatePendingRef.current = true;
      setColumnOrder(updater);
    },
    excludedIds: [selectionColumnId],
  });

  const checkbox = useCallback(
    (index: number) => (
      <input
        type="checkbox"
        aria-label={`Select row ${index + 1}`}
        disabled={
          rowSelectionDisabled || Boolean(getRowMutationBlockReason?.(index))
        }
        title={getRowMutationBlockReason?.(index) ?? undefined}
        checked={selected.has(index)}
        onChange={(event: React.ChangeEvent<HTMLInputElement>) => {
          if (rowSelectionDisabled || getRowMutationBlockReason?.(index))
            return;
          const nextSelection = new Set(selected);
          if (event.target.checked) {
            nextSelection.add(index);
          } else {
            nextSelection.delete(index);
          }
          onSelectionChange(nextSelection);
        }}
        style={{
          cursor: "pointer",
          accentColor: "var(--vscode-button-background)",
          margin: 0,
        }}
      />
    ),
    [
      selected,
      onSelectionChange,
      rowSelectionDisabled,
      getRowMutationBlockReason,
    ],
  );
  const editor = useMemo(
    () => ({
      canEditRows,
      onCommitCellEdit,
      onCancelEdit,
      onEditorDirtyChange,
    }),
    [canEditRows, onCommitCellEdit, onCancelEdit, onEditorDirtyChange],
  );
  const tanColumns = useMemo<TanColumnDef<Row>[]>(
    () => [
      ...(canSelectAndDeleteRows
        ? [
            {
              id: selectionColumnId,
              size: 36,
              header: () => (
                <input
                  type="checkbox"
                  aria-label="Select all rows"
                  disabled={
                    rowSelectionDisabled || selectableRowIndexes.length === 0
                  }
                  checked={
                    selectableRowIndexes.length > 0 &&
                    selected.size === selectableRowIndexes.length
                  }
                  ref={(element) => {
                    if (element) {
                      element.indeterminate =
                        selected.size > 0 &&
                        selected.size < selectableRowIndexes.length;
                    }
                  }}
                  onChange={(event) => {
                    if (rowSelectionDisabled) return;
                    onSelectionChange(
                      event.target.checked
                        ? new Set(selectableRowIndexes)
                        : new Set(),
                    );
                  }}
                  style={{
                    cursor: "pointer",
                    accentColor: "var(--vscode-button-background)",
                    margin: 0,
                  }}
                />
              ),
            } as TanColumnDef<Row>,
          ]
        : []),
      ...columns.map(
        (column): TanColumnDef<Row> => ({
          id: column.name || emptyNameId,
          accessorFn: (row) =>
            Object.hasOwn(row, column.name) ? row[column.name] : undefined,
          meta: column,
          size:
            colSizes[column.name] ??
            defaultColSizes[`${column.name}key`] ??
            160,
          minSize: 1,
          maxSize: 800,
          header: () => (
            <span
              title={buildColumnHeaderTitle(column)}
              style={{ display: "flex", alignItems: "center", gap: 4 }}
            >
              {columnLabel(column.name)}
              {column.isPrimaryKey && (
                <Icon
                  name="key"
                  size={13}
                  color={keyIconColor(column.primaryKeyRole)}
                  style={{ marginLeft: 2 }}
                />
              )}
              {column.isForeignKey && (
                <Icon
                  name="key"
                  size={13}
                  color="var(--vscode-foreground)"
                  style={{ marginLeft: 2 }}
                />
              )}
            </span>
          ),
        }),
      ),
    ],
    [
      selectionColumnId,
      emptyNameId,
      canSelectAndDeleteRows,
      rowSelectionDisabled,
      selectableRowIndexes,
      colSizes,
      defaultColSizes,
      columns,
      onSelectionChange,
      selected,
    ],
  );

  const tanLayout = useMemo(
    () =>
      columnsMap.has("")
        ? {
            columnSizing: Object.assign(Object.create(null), columnSizing, {
              [emptyNameId]: columnSizing[""],
            }) as Record<string, number>,
            columnOrder: columnOrder.map((name) => name || emptyNameId),
          }
        : { columnSizing, columnOrder },
    [columnsMap, emptyNameId, columnSizing, columnOrder],
  );
  const tanTable = useReactTable({
    data: rows,
    columns: tanColumns,
    state: tanLayout,
    onColumnSizingChange: setColumnSizing,
    onColumnOrderChange: setColumnOrder,
    getCoreRowModel: getCoreRowModel(),
    columnResizeMode: "onChange",
    enableColumnResizing: true,
  });
  // The server already ordered the page. Only the headers need TanStack;
  // building its row model would retain a second object graph per open tab.
  const draftRowCount = newRows.length;
  const hasDraftRow = draftRowCount > 0;
  const editingVirtualIndex = editCell
    ? editCell.kind === "draft"
      ? editCell.rowIdx
      : editCell.rowIdx + draftRowCount
    : null;
  const rangeExtractor = useCallback(
    (range: VirtualRange) => {
      const indexes = defaultRangeExtractor(range);
      if (
        editingVirtualIndex === null ||
        editingVirtualIndex < 0 ||
        editingVirtualIndex >= range.count ||
        indexes.includes(editingVirtualIndex)
      ) {
        return indexes;
      }
      return [...indexes, editingVirtualIndex].sort((a, b) => a - b);
    },
    [editingVirtualIndex],
  );
  const virtualizer = useVirtualizer({
    count: rows.length + draftRowCount,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ROW_H,
    overscan: 15,
    rangeExtractor,
  });
  const virtualItems = virtualizer.getVirtualItems();
  const totalVirtualHeight = virtualizer.getTotalSize();

  const leafColumns = tanTable.getVisibleLeafColumns();
  const gridColumns = useMemo(
    () =>
      leafColumns.map(({ id, getSize }) => ({
        id: id === emptyNameId ? "" : id,
        getSize,
      })),
    [leafColumns, emptyNameId],
  );
  const { slots, reveal } = useGridColumns(
    scrollRef,
    gridColumns,
    columnSizing,
    editCell?.col,
  );
  const handleOpen = useGridEvent(openCell);
  const scrollToCell = useCallback(
    (row: number, col: number) => {
      const virtualIndex = row + draftRowCount;
      reveal(col);
      virtualizer.scrollToIndex(virtualIndex, { align: "auto" });
      requestAnimationFrame(() => {
        requestAnimationFrame(() => {
          if (col === selColOffset) {
            scrollRef.current?.scrollTo({ left: 0 });
          }
          const cell = scrollRef.current?.querySelector(
            `td[data-row="${row}"][data-col="${col}"]`,
          ) as HTMLElement | null;
          cell?.scrollIntoView({ block: "nearest", inline: "nearest" });
        });
      });
    },
    [draftRowCount, scrollRef, selColOffset, reveal, virtualizer],
  );

  useLayoutEffect(() => {
    scrollToCellRef.current = scrollToCell;
  }, [scrollToCell]);

  const sortColumn = useGridEvent(onSort);
  const changeFilter = useGridEvent(onFilterDraftChange);
  const groups = tanTable.getHeaderGroups();
  const resizing = tanTable.getState().columnSizingInfo.isResizingColumn;
  // biome-ignore lint/correctness/useExhaustiveDependencies: TanStack getters read sizing and resizing through stable header objects.
  const head = useMemo(
    () => (
      <thead>
        {groups.map((headerGroup) => (
          <tr key={headerGroup.id}>
            {headerGroup.headers.map((header, index) => {
              const isSelectionColumn = header.column.id === selectionColumnId;
              const columnId =
                header.column.id === emptyNameId ? "" : header.column.id;
              const columnMeta = header.column.columnDef.meta as
                | ColumnMeta
                | undefined;
              const canSort =
                !isSelectionColumn &&
                !columnMeta?.sortUnsupportedReason &&
                !nonSortableColumnNames?.has(columnId);
              const headerSize = header.getSize();
              const isCollapsed = isCollapsedWidth(headerSize);
              const displayHeaderSize = getDisplaySize(headerSize);
              const isSorted = sort?.column === columnId;
              const sortDirection = isSorted ? (sort?.direction ?? null) : null;

              return (
                <th
                  key={header.id}
                  aria-colindex={index + 1}
                  data-column-id={columnId}
                  title={
                    isSelectionColumn || !columnMeta
                      ? undefined
                      : buildColumnHeaderTitle(columnMeta)
                  }
                  style={{
                    width: displayHeaderSize,
                    height: HEADER_H,
                    padding: isSelectionColumn
                      ? "0 6px"
                      : isCollapsed
                        ? 0
                        : "0 8px",
                    textAlign: isSelectionColumn ? "center" : "left",
                    background: isSorted
                      ? "var(--vscode-list-inactiveSelectionBackground, rgba(128,128,128,0.1))"
                      : "var(--vscode-editorGroupHeader-tabsBackground)",
                    borderRight: "1px solid var(--vscode-panel-border)",
                    borderLeft: "1px solid var(--vscode-panel-border)",
                    position: "sticky",
                    top: 0,
                    zIndex: 2,
                    whiteSpace: "nowrap",
                    overflow: "visible",
                    fontWeight: 600,
                    boxSizing: "border-box",
                    userSelect: "none",
                    cursor: isSelectionColumn ? "default" : "grab",
                  }}
                  onMouseDown={(event) => {
                    if (!isSelectionColumn && event.button === 0) {
                      cancelResize();
                      handleHeaderMouseDown(columnId, event);
                    }
                  }}
                  onClick={() => {
                    if (!isSelectionColumn) {
                      if (!consumeDragClick() && canSort) {
                        sortColumn(columnId);
                      }
                    }
                  }}
                >
                  <HeaderContent
                    isCollapsed={isCollapsed}
                    justifyContent={isSelectionColumn ? "center" : "flex-start"}
                  >
                    <span
                      style={{
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                      }}
                    >
                      {flexRender(
                        header.column.columnDef.header,
                        header.getContext(),
                      )}
                    </span>
                    {canSort && (
                      <span
                        style={{
                          opacity: isSorted ? 1 : 0.25,
                          fontSize: 10,
                          flexShrink: 0,
                        }}
                      >
                        {sortDirection === "asc" ? (
                          <Icon name="triangle-up" size={10} />
                        ) : sortDirection === "desc" ? (
                          <Icon name="triangle-down" size={10} />
                        ) : (
                          <Icon name="unfold" size={10} />
                        )}
                      </span>
                    )}
                  </HeaderContent>
                  {!isSelectionColumn && header.column.getCanResize() && (
                    <ColumnResizeHandle
                      ariaLabel={`Resize ${columnLabel(columnId)} column`}
                      tabIndex={-1}
                      onMouseDown={(event) => {
                        if (event.button !== 0) return;
                        event.preventDefault();
                        event.stopPropagation();
                        cancelResize();
                        cancelDrag();

                        const startSize = Math.max(headerSize, 1);
                        const startX = event.clientX;

                        const applyWidth = (clientX: number) => {
                          const nextWidth = Math.max(
                            1,
                            startSize + (clientX - startX),
                          );
                          const oldWidth =
                            columnSizingRef.current[columnId] ??
                            colSizesRef.current[columnId] ??
                            160;
                          if (
                            isCollapsedWidth(oldWidth) !==
                            isCollapsedWidth(nextWidth)
                          ) {
                            pendingPasteRef.current = null;
                            layoutUpdatePendingRef.current = true;
                          }
                          setColumnSizing((previous) => ({
                            ...previous,
                            [columnId]: nextWidth,
                          }));
                        };

                        const onMove = (moveEvent: MouseEvent) => {
                          applyWidth(moveEvent.clientX);
                        };

                        const onUp = (upEvent: MouseEvent) => {
                          applyWidth(upEvent.clientX);
                          cleanup();
                        };
                        const cleanup = () => {
                          document.removeEventListener("mousemove", onMove);
                          document.removeEventListener("mouseup", onUp);
                          resizeCleanupRef.current = null;
                        };

                        resizeCleanupRef.current = cleanup;
                        document.addEventListener("mousemove", onMove);
                        document.addEventListener("mouseup", onUp);
                      }}
                      onClick={(event) => event.stopPropagation()}
                      isResizing={header.column.getIsResizing()}
                    />
                  )}
                </th>
              );
            })}
          </tr>
        ))}
        <tr {...{ [KEEPS_FOCUS_WHILE_LOADING]: "" }}>
          {groups[0]?.headers.map((header, index) => {
            const isSelectionColumn = header.column.id === selectionColumnId;
            const columnId =
              header.column.id === emptyNameId ? "" : header.column.id;
            const column = columnsMap.get(columnId);
            const headerSize = header.getSize();
            const isCollapsed = isCollapsedWidth(headerSize);
            const displayHeaderSize = getDisplaySize(headerSize);

            return (
              <th
                key={`${header.id}_f`}
                aria-colindex={index + 1}
                data-column-id={columnId}
                style={{
                  width: displayHeaderSize,
                  height: FILTER_H,
                  padding: isSelectionColumn || isCollapsed ? 0 : "2px 4px",
                  background: "var(--vscode-editorGroupHeader-tabsBackground)",
                  borderRight: "1px solid var(--vscode-panel-border)",
                  borderLeft: "1px solid var(--vscode-panel-border)",
                  borderBottom: "1px solid var(--vscode-panel-border)",
                  position: "sticky",
                  top: HEADER_H,
                  zIndex: "var(--rapidb-filter-row-z, 2)",
                  boxSizing: "border-box",
                  boxShadow:
                    "0 -1px 0 0 var(--vscode-editorGroupHeader-tabsBackground)",
                  overflow: "visible",
                }}
              >
                {isSelectionColumn || isCollapsed ? (
                  <span style={visuallyHiddenStyle}>Selection column</span>
                ) : column ? (
                  <GridFilter
                    column={column}
                    draft={filterDrafts[columnId]}
                    onChange={changeFilter}
                  />
                ) : null}
              </th>
            );
          })}
        </tr>
      </thead>
    ),
    [
      groups,
      columnSizing,
      resizing,
      handleHeaderMouseDown,
      consumeDragClick,
      sort,
      nonSortableColumnNames,
      sortColumn,
      selectionColumnId,
      emptyNameId,
      columnsMap,
      filterDrafts,
      changeFilter,
      cancelResize,
      cancelDrag,
    ],
  );
  return (
    <div
      ref={containerRef}
      style={{ flex: 1, overflow: "hidden", position: "relative" }}
    >
      <div
        ref={scrollRef}
        style={{
          width: "100%",
          height: "100%",
          overflow: "auto",
          outline: "none",
        }}
        tabIndex={0}
      >
        <table
          aria-colcount={totalColCount}
          style={getBaseTableStyle(tanTable.getTotalSize())}
        >
          {head}
          <tbody>
            <TopSpacerRow
              colSpan={tanColumns.length}
              height={virtualItems[0]?.start ?? 0}
            />
            {virtualItems.flatMap((virtualRow, itemIndex) => {
              const previousEnd =
                itemIndex > 0 ? virtualItems[itemIndex - 1].end : null;
              const gapRow =
                previousEnd !== null && virtualRow.start > previousEnd ? (
                  <TopSpacerRow
                    key={`gap-${virtualRow.key}`}
                    colSpan={tanColumns.length}
                    height={virtualRow.start - previousEnd}
                  />
                ) : null;
              if (hasDraftRow && virtualRow.index < draftRowCount) {
                const draftIdx = virtualRow.index;
                return [
                  gapRow,
                  <DraftTableRow
                    key={virtualRow.key}
                    rowIndex={draftIdx}
                    draftRowCount={draftRowCount}
                    columns={columns}
                    slots={slots}
                    draft={newRows[draftIdx]}
                    editingCol={
                      editCell?.kind === "draft" && editCell.rowIdx === draftIdx
                        ? editCell.col
                        : null
                    }
                    onOpenCell={handleOpen}
                    onCommit={onCommitDraftCellEdit}
                    onCancelEdit={onCancelEdit}
                    onEditorDirtyChange={onEditorDirtyChange}
                    selection={selection}
                  />,
                ];
              }

              const persistedIndex = virtualRow.index - draftRowCount;
              const row = rows[persistedIndex];
              const isSelected = selected.has(persistedIndex);
              const editingCol =
                editCell?.kind === "persisted" &&
                editCell.rowIdx === persistedIndex
                  ? editCell.col
                  : null;

              return [
                gapRow,
                <TableRow
                  key={virtualRow.key}
                  row={row}
                  visualIndex={virtualRow.index}
                  rowIndex={persistedIndex}
                  isSelected={isSelected}
                  pendingCols={pendingEdits.get(persistedIndex)}
                  columnsMap={columnsMap}
                  editingCol={editingCol}
                  onOpenCell={handleOpen}
                  slots={slots}
                  selection={rowSelection(selection, persistedIndex)}
                  down={selection.handleCellMouseDown}
                  enter={selection.handleCellMouseEnter}
                  checkbox={canSelectAndDeleteRows ? checkbox : undefined}
                  editor={editingCol !== null ? editor : undefined}
                  blockReason={getRowUpdateBlockReason?.(persistedIndex)}
                />,
              ];
            })}
            <BottomSpacerRow
              virtualItems={virtualItems}
              totalVirtualHeight={totalVirtualHeight}
              colSpan={tanColumns.length}
            />
          </tbody>
        </table>
      </div>

      {!loading && rows.length === 0 && !hasDraftRow && (
        <div
          style={{
            display: "flex",
            flexDirection: "column",
            alignItems: "center",
            justifyContent: "center",
            height: 200,
            opacity: 0.4,
            userSelect: "none",
          }}
        >
          <Icon name="inbox" size={28} style={{ opacity: 0.4 }} />
          <div style={{ fontSize: 13, marginTop: 8 }}>
            {rowsNotLoaded ? "Rows were not loaded" : "No rows found"}
          </div>
        </div>
      )}

      {copyBlocked && (
        <GridErrorAlert
          zIndex={11}
          dismissAriaLabel="Dismiss copy error"
          onDismiss={() => setCopyBlocked(false)}
        >
          Copy blocked: the selection contains DEFAULT or MISSING cells, which
          plain-text copy would turn into NULL. Select a range without them.
        </GridErrorAlert>
      )}

      {pasteErrors.length > 0 && (
        <GridErrorAlert
          zIndex={10}
          dismissTitle="Dismiss"
          onDismiss={() => setPasteErrors([])}
        >
          {pasteErrors.every(
            (error) => !("kind" in error) || error.kind !== "skipped",
          ) && (
            <div style={{ fontWeight: 600, marginBottom: 4 }}>
              Paste failed: {pasteErrors.length} error
              {pasteErrors.length > 1 ? "s" : ""}
            </div>
          )}
          <div style={{ opacity: 0.9, maxHeight: 60, overflow: "auto" }}>
            {pasteErrors.slice(0, 3).map((error) =>
              "kind" in error ? (
                <div key="blocked" style={{ marginBottom: 2 }}>
                  {error.message}
                </div>
              ) : (
                <div
                  key={`${error.rowIndex}-${error.columnIndex}-${error.columnName}`}
                  style={{ marginBottom: 2 }}
                >
                  {error.columnName
                    ? `Row ${error.rowIndex + 1}, ${error.columnName}: `
                    : `Row ${error.rowIndex + 1}: `}
                  {error.message}
                </div>
              ),
            )}
            {pasteErrors.length > 3 && (
              <div style={{ opacity: 0.7, fontStyle: "italic" }}>
                ...and {pasteErrors.length - 3} more error
                {pasteErrors.length - 3 > 1 ? "s" : ""}
              </div>
            )}
          </div>
        </GridErrorAlert>
      )}

      <GridContextMenu
        containerRef={containerRef}
        onOpen={handleContextMenuOpen}
        onClose={handleContextMenuClose}
        onCopy={handleCopy}
        onPaste={() => handlePaste(true)}
        canPaste={canPasteIntoPersistedRows || newRows.length > 0}
      />
    </div>
  );
}

const GridFilter = React.memo(function GridFilter({
  column,
  draft,
  onChange,
}: {
  column: ColumnMeta;
  draft?: FilterDraft;
  onChange: TableGridProps["onFilterDraftChange"];
}) {
  return (
    <ColumnFilterControl
      column={column}
      draft={draft}
      onChange={(value, options) => onChange(column.name, value, options)}
    />
  );
});

type EditorProps = Pick<
  TableGridProps,
  "canEditRows" | "onCommitCellEdit" | "onCancelEdit" | "onEditorDirtyChange"
>;
const TableRow = React.memo(function TableRow({
  row,
  visualIndex,
  rowIndex,
  isSelected,
  pendingCols,
  columnsMap,
  editingCol,
  onOpenCell,
  selection,
  slots,
  down,
  enter,
  editor,
  blockReason,
  checkbox,
}: {
  row: Row;
  visualIndex: number;
  rowIndex: number;
  isSelected: boolean;
  pendingCols?: Map<string, unknown>;
  columnsMap: Map<string, ColumnMeta>;
  editingCol: string | null;
  onOpenCell: (rowIndex: number, columnId: string) => void;
  slots: readonly ColumnSlot[];
  selection?: CellSelectionRowHandlers;
  down: CellSelectionRowHandlers["handleCellMouseDown"];
  enter: CellSelectionRowHandlers["handleCellMouseEnter"];
  editor?: EditorProps;
  blockReason?: string | null;
  checkbox?: (index: number) => React.ReactNode;
}) {
  return (
    <tr
      className="rdb-trow"
      data-even={String(visualIndex % 2 === 0)}
      data-editing-col={editingCol ?? ""}
      data-selected={String(isSelected)}
      style={{
        height: ROW_H,
        ...(isSelected
          ? { background: "var(--vscode-list-activeSelectionBackground)" }
          : {}),
      }}
    >
      {slots.map((slot) => {
        if ("span" in slot)
          return <ColumnGapCell key={`gap:${slot.index}`} span={slot.span} />;
        const { id: columnId, index: cellIndex, width } = slot;
        const columnDef = columnsMap.get(columnId);
        return (
          <TableCell
            key={`col:${columnId}`}
            columnDef={columnDef}
            columnId={columnId}
            cellIndex={cellIndex}
            cellSize={width}
            rowIndex={rowIndex}
            original={row}
            isCellPending={pendingCols?.has(columnId) ?? false}
            pendingValue={pendingCols?.get(columnId)}
            editor={columnId === editingCol ? editor : undefined}
            blockReason={blockReason}
            checkbox={!columnDef ? checkbox : undefined}
            className={buildCellSelectionClassName(
              "rdb-trow-cell",
              "rdb-tcell",
              columnDef ? selection : undefined,
              rowIndex,
              cellIndex,
            )}
            down={down}
            enter={enter}
            onOpenCell={onOpenCell}
          />
        );
      })}
    </tr>
  );
});

const TableCell = React.memo(function TableCell({
  columnDef,
  columnId,
  cellIndex,
  cellSize,
  rowIndex,
  original,
  isCellPending,
  pendingValue,
  editor,
  blockReason,
  checkbox,
  className,
  down,
  enter,
  onOpenCell,
}: {
  columnDef?: ColumnMeta;
  columnId: string;
  cellIndex: number;
  cellSize: number;
  rowIndex: number;
  original: Row;
  isCellPending: boolean;
  pendingValue: unknown;
  editor?: EditorProps;
  blockReason?: string | null;
  checkbox?: (index: number) => React.ReactNode;
  className: string;
  down: CellSelectionRowHandlers["handleCellMouseDown"];
  enter: CellSelectionRowHandlers["handleCellMouseEnter"];
  onOpenCell: (row: number, id: string) => void;
}) {
  const isPrimaryKey = columnDef?.isPrimaryKey ?? false;

  const isCollapsed = isCollapsedWidth(cellSize);
  const displayCellSize = isCollapsed ? 0 : cellSize;
  const primaryKeyLabel = isPrimaryKey
    ? columnDef?.primaryKeyRole === "sort"
      ? "Sort key"
      : columnDef?.primaryKeyRole === "partition"
        ? "Partition key"
        : "Primary key"
    : undefined;
  const isSelectionColumn = !columnDef;
  const isEditing = !!editor;
  const originalValue = Object.hasOwn(original, columnId)
    ? original[columnId]
    : undefined;
  const displayValue = isCellPending ? pendingValue : originalValue;
  const editColumn =
    editor && columnDef
      ? resolveRedisValueEditColumn(columnDef, original.type)
      : undefined;
  const title = useMemo(
    () =>
      !isCollapsed && isPrimaryKey
        ? `${primaryKeyLabel}: ${getCellPreviewTitle(originalValue)}`
        : undefined,
    [isCollapsed, isPrimaryKey, primaryKeyLabel, originalValue],
  );
  const canOpenCellEditor =
    !isSelectionColumn && canOpenColumn(columnDef, "persisted");

  const isDataCol = !isSelectionColumn;

  return (
    <td
      aria-colindex={cellIndex + 1}
      data-row={isDataCol ? rowIndex : undefined}
      data-col={isDataCol ? cellIndex : undefined}
      className={className}
      style={{
        width: displayCellSize,
        height: ROW_H,
        padding: isEditing
          ? "0"
          : isSelectionColumn
            ? "0 6px"
            : isCollapsed
              ? 0
              : "0 0 0 8px",
        textAlign: isSelectionColumn
          ? "center"
          : columnDef && isNumericCategory(columnDef.category)
            ? "right"
            : "left",
        border: "1px solid var(--vscode-panel-border)",
        whiteSpace: "nowrap",
        overflow: "hidden",
        textOverflow: "ellipsis",
        boxSizing: "border-box",
        verticalAlign: "middle",
        cursor: canOpenCellEditor && !isCollapsed ? "pointer" : "default",
        userSelect: isSelectionColumn ? "auto" : "none",
        background: isCellPending ? "rgba(200, 150, 0, 0.23)" : undefined,
      }}
      title={title}
      onMouseDown={(event) => {
        if (isDataCol && !isCollapsed && !isEditing) {
          down(rowIndex, cellIndex, event);
        }
      }}
      onMouseEnter={(event) => {
        if (isDataCol) {
          enter(rowIndex, cellIndex, event);
        }
      }}
      onDoubleClick={() => {
        if (!isEditing && columnDef && canOpenCellEditor && !isCollapsed) {
          onOpenCell(rowIndex, columnId);
        }
      }}
    >
      {!isCollapsed &&
        (!columnDef ? (
          checkbox?.(rowIndex)
        ) : editor && editColumn ? (
          <EditInput
            initial={toEditValue(displayValue)}
            initialMissing={displayValue === undefined}
            commitEmptyTextOnEnter
            nullable={columnDef.nullable}
            category={editColumn.category}
            postgresEnum={editColumn.postgresEnum}
            readOnly={
              !editor.canEditRows ||
              !canUpdateColumn(columnDef) ||
              Boolean(blockReason)
            }
            onCommit={(value) =>
              editor.onCommitCellEdit(rowIndex, columnDef, value, originalValue)
            }
            onCancel={editor.onCancelEdit}
            onDirtyChange={editor.onEditorDirtyChange}
          />
        ) : (
          <div title={blockReason ?? undefined}>
            <CellDisplay
              value={displayValue}
              isMissing={!isCellPending && !Object.hasOwn(original, columnId)}
              isPending={isCellPending}
              category={columnDef.category}
              nativeType={columnDef.nativeType}
            />
          </div>
        ))}
    </td>
  );
});

function DraftTableRow({
  columns,
  slots,
  draft,
  rowIndex,
  draftRowCount,
  editingCol,
  onOpenCell,
  onCommit,
  onCancelEdit,
  onEditorDirtyChange,
  selection,
}: {
  columns: readonly ColumnMeta[];
  slots: readonly ColumnSlot[];
  draft: InsertDraftRow;
  rowIndex: number;
  draftRowCount: number;
  editingCol: string | null;
  onOpenCell: (rowIndex: number, columnId: string) => void;
  onCommit: (rowIdx: number, column: ColumnMeta, value: string | null) => void;
  onCancelEdit: () => void;
  onEditorDirtyChange?: (dirty: boolean) => void;
  selection?: CellSelectionRowHandlers;
}) {
  const columnsMap = useMemo(
    () => new Map(columns.map((column) => [column.name, column])),
    [columns],
  );

  return (
    <tr className="rdb-trow" data-even="true" data-selected="false">
      {slots.map((column) => {
        if ("span" in column)
          return (
            <ColumnGapCell key={`gap:${column.index}`} span={column.span} />
          );
        const columnId = column.id;
        const columnDef = columnsMap.get(columnId);
        const isSelectionColumn = !columnDef;

        if (isSelectionColumn || !columnDef) {
          return (
            <td
              key={`col:${columnId}`}
              aria-colindex={column.index + 1}
              style={{
                width: column.width,
                height: ROW_H,
                padding: "0 6px",
                textAlign: "center",
                border: "1px solid var(--vscode-panel-border)",
                boxSizing: "border-box",
                background: "rgba(200, 150, 0, 0.23)",
              }}
            />
          );
        }

        const draftCell = (Object.hasOwn(draft, columnId)
          ? draft[columnId]
          : undefined) ?? { value: INSERT_DEFAULT_SENTINEL };
        const canOpenCellEditor = canOpenColumn(columnDef, "draft");
        const isEditing = editingCol === columnId;
        const isDefault = draftCell.value === INSERT_DEFAULT_SENTINEL;
        const displayValue = draftCell.value;
        const columnSize = column.width;
        const isCollapsed = isCollapsedWidth(columnSize);
        const displayColumnSize = isCollapsed ? 0 : columnSize;
        const colIndex = column.index;
        const isDataCol = !isSelectionColumn;
        const selRow = rowIndex - draftRowCount;
        return (
          <td
            key={`col:${columnId}`}
            aria-colindex={colIndex + 1}
            data-row={isDataCol ? selRow : undefined}
            data-col={isDataCol ? colIndex : undefined}
            className={buildCellSelectionClassName(
              "rdb-trow-cell",
              "rdb-tcell",
              selection,
              selRow,
              colIndex,
            )}
            style={{
              width: displayColumnSize,
              height: ROW_H,
              padding: isEditing ? "0" : isCollapsed ? "0" : "0 0 0 8px",
              textAlign: isNumericCategory(columnDef.category)
                ? "right"
                : "left",
              border: "1px solid var(--vscode-panel-border)",
              whiteSpace: "nowrap",
              overflow: "hidden",
              textOverflow: "ellipsis",
              boxSizing: "border-box",
              verticalAlign: "middle",
              cursor: canOpenCellEditor && !isCollapsed ? "pointer" : "default",
              userSelect: "none",
              background: "rgba(200, 150, 0, 0.23)",
            }}
            onMouseDown={(event) => {
              if (isDataCol && !isCollapsed && selection && !isEditing) {
                selection.handleCellMouseDown(selRow, colIndex, event);
              }
            }}
            onMouseEnter={(event) => {
              if (isDataCol && selection) {
                selection.handleCellMouseEnter(selRow, colIndex, event);
              }
            }}
            onDoubleClick={() => {
              if (canOpenCellEditor && !isCollapsed) {
                onOpenCell(selRow, columnId);
              }
            }}
          >
            <div
              style={{
                display: "flex",
                alignItems: "center",
                width: "100%",
                height: "100%",
              }}
            >
              <div
                style={{
                  minWidth: 0,
                  flex: 1,
                  height: "100%",
                  display: "flex",
                  alignItems: "center",
                  justifyContent: isNumericCategory(columnDef.category)
                    ? "flex-end"
                    : "flex-start",
                }}
              >
                {!isCollapsed && isEditing ? (
                  <EditInput
                    initial={toDraftEditInitialValue(draftCell.value)}
                    initialMissing={isDefault}
                    nullable={columnDef.nullable}
                    category={
                      resolveRedisValueEditColumn(columnDef, "string").category
                    }
                    postgresEnum={columnDef.postgresEnum}
                    suppressPlaceholder
                    showDefaultButton
                    onSetDefault={() =>
                      onCommit(rowIndex, columnDef, INSERT_DEFAULT_SENTINEL)
                    }
                    onCommit={(value) => onCommit(rowIndex, columnDef, value)}
                    onCancel={onCancelEdit}
                    onDirtyChange={onEditorDirtyChange}
                  />
                ) : !isCollapsed && isDefault ? (
                  <span style={{ fontStyle: "italic", opacity: 0.65 }}>
                    DEFAULT
                  </span>
                ) : !isCollapsed ? (
                  <CellDisplay
                    value={displayValue}
                    isPending
                    category={columnDef.category}
                    nativeType={columnDef.nativeType}
                  />
                ) : null}
              </div>
            </div>
          </td>
        );
      })}
    </tr>
  );
}
