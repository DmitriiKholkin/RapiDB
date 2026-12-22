import {
  flexRender,
  getCoreRowModel,
  getSortedRowModel,
  type OnChangeFn,
  type SortingState,
  type ColumnDef as TanColumnDef,
  useReactTable,
} from "@tanstack/react-table";
import { useVirtualizer } from "@tanstack/react-virtual";
import React, {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { QueryResult } from "../../../store";
import { getCellPreviewTitle } from "../../../utils/cellPreview";
import { buildCellSelectionClassName } from "../../../utils/cellSelectionBorders";
import {
  calcColWidths,
  type Column as SizingColumn,
} from "../../../utils/columnSizing";
import { isEditableElement } from "../../../utils/editableElement";
import { QUERY_RESULTS_MIN_HEIGHT } from "../../../utils/layout";
import { postMessage } from "../../../utils/messaging";
import { formatScalarValueForDisplay } from "../../../utils/valueFormatting";
import { Icon } from "../../Icon";
import { LargeMonacoDialog } from "../../LargeMonacoDialog";
import { CellDisplay } from "../CellDisplay";
import { EditInput, toEditValue } from "../EditInput";
import { GridContextMenu } from "../GridContextMenu";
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
} from "../gridSubComponents";
import { HEADER_H, ROW_H } from "../tableViewHelpers";
import {
  type CellSelectionRowHandlers,
  getCellFromPoint,
  useCellSelection,
} from "../useCellSelection";
import { useColumnDragReorder } from "../useColumnDragReorder";
import {
  type ColumnSlot,
  rowSelection,
  useGridColumns,
  useGridEvent,
} from "../useGridColumns";
import { exactNumericSortingFn } from "./queryResultSorting";

interface QueryResultsGridProps {
  result: QueryResult;
  columnOrder: string[];
  onColumnOrderChange: React.Dispatch<React.SetStateAction<string[]>>;
  sorting: SortingState;
  onSortingChange: React.Dispatch<React.SetStateAction<SortingState>>;
  columnSizing: Record<string, number>;
  onColumnSizingChange: React.Dispatch<
    React.SetStateAction<Record<string, number>>
  >;
}

type ResultRow = { original: QueryResult["rows"][number]; index: number };
const EMPTY_ROWS: QueryResult["rows"] = [];

// Keep TanStack's row objects out of rendered cells and event handlers.
// Only the permutation changes when sorting; source indexes identify missing cells.
function useResultRows(rows: QueryResult["rows"], sorted: ResultRow[]) {
  const source = useMemo(
    () => rows.map((original, index) => ({ original, index })),
    [rows],
  );
  return useMemo(
    () => (sorted.length ? sorted.map((row) => source[row.index]) : source),
    [source, sorted],
  );
}

export function QueryResultsGrid({
  result,
  columnOrder,
  onColumnOrderChange: setColumnOrder,
  sorting,
  onSortingChange: setSorting,
  columnSizing,
  onColumnSizingChange: setColumnSizing,
}: QueryResultsGridProps) {
  const { columns: colNames, columnMeta, rows } = result;
  const [activeCell, setActiveCell] = useState<{
    rowIndex: number;
    columnId: string;
  } | null>(null);
  const [cellPreview, setCellPreview] = useState<{
    columnName: string;
    value: string;
    isNull: boolean;
    isMissing: boolean;
    sourceResult: QueryResult;
  } | null>(null);
  const [copyBlocked, setCopyBlocked] = useState(false);
  const scrollRef = React.useRef<HTMLDivElement>(null);
  const containerRef = React.useRef<HTMLDivElement>(null);

  useEffect(() => {
    setCellPreview((preview) =>
      preview?.sourceResult === result ? preview : null,
    );
  }, [result]);

  const colCount = colNames.length;
  const missingCellKeys = useMemo(
    () =>
      new Set(
        result.missingCells?.map(
          ({ rowIndex, columnIndex }) => `${rowIndex}:${columnIndex}`,
        ),
      ),
    [result.missingCells],
  );
  const sortedRowsRef = useRef<readonly ResultRow[]>([]);
  const scrollToCellRef = useRef<(row: number, col: number) => void>(() => {});

  const onCellNavigate = useCallback((row: number, col: number) => {
    scrollToCellRef.current(row, col);
  }, []);

  const openCell = useCallback(
    (rowIndex: number, columnId: string) => {
      const row = sortedRowsRef.current[rowIndex];
      const raw = row?.original[columnId];
      const columnIndex = Number.parseInt(columnId.replace("__col_", ""), 10);
      const isMissing =
        row !== undefined && missingCellKeys.has(`${row.index}:${columnIndex}`);
      const isNull = !isMissing && raw == null;
      const displayValue = isMissing
        ? "MISSING"
        : isNull
          ? "NULL"
          : formatScalarValueForDisplay(raw);
      const category = columnMeta[columnIndex]?.category;
      const isPlainText =
        category === "text" ||
        category === "lob" ||
        (category === undefined && typeof raw === "string");
      if (isMissing || isPlainText || /[\r\n]/.test(displayValue)) {
        setActiveCell(null);
        setCellPreview({
          columnName: colNames[columnIndex] ?? columnId,
          value: isMissing ? "" : displayValue,
          isNull,
          isMissing,
          sourceResult: result,
        });
        return;
      }

      setActiveCell({ rowIndex, columnId });
    },
    [colNames, columnMeta, missingCellKeys, result],
  );

  const getCellValue = useCallback(
    (rowIndex: number, visualColIndex: number) => {
      const sortedRow = sortedRowsRef.current[rowIndex];
      if (!sortedRow) return undefined;
      const colId = columnOrderRef.current[visualColIndex];
      if (!colId) return undefined;
      const columnIndex = Number.parseInt(colId.replace("__col_", ""), 10);
      if (missingCellKeys.has(`${sortedRow.index}:${columnIndex}`)) {
        return undefined;
      }
      return sortedRow.original[colId] ?? null;
    },
    [missingCellKeys],
  );

  const handleCopyText = useCallback((text: string) => {
    setCopyBlocked(false);
    postMessage("writeClipboard", { text });
  }, []);

  const handleAbsentCopy = useCallback(() => setCopyBlocked(true), []);

  const isColumnCollapsed = useCallback(
    (visualColIndex: number) => {
      const colId = columnOrderRef.current[visualColIndex];
      return colId ? isCollapsedWidth(columnSizing[colId] ?? 160) : true;
    },
    [columnSizing],
  );

  const selection = useCellSelection({
    rowCount: rows.length,
    colCount,
    getCellValue,
    scrollRef,
    getCellFromPoint,
    onCopy: handleCopyText,
    onAbsentCopy: handleAbsentCopy,
    isColumnCollapsed,
    onCellNavigate,
  });

  useEffect(() => {
    void selection.range;
    setCopyBlocked(false);
  }, [selection.range]);

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      const target = event.target instanceof HTMLElement ? event.target : null;
      if (
        event.key === "F2" &&
        selection.range &&
        target &&
        scrollRef.current?.contains(target) &&
        !isEditableElement(target) &&
        !isEditableElement(document.activeElement)
      ) {
        const columnId = columnOrderRef.current[selection.range.activeCol];
        if (columnId) {
          event.preventDefault();
          openCell(selection.range.activeRow, columnId);
        }
        return;
      }
      selection.handleKeyDown(event);
    };
    window.addEventListener("keydown", handleKeyDown, true);
    return () => window.removeEventListener("keydown", handleKeyDown, true);
  }, [openCell, selection.handleKeyDown, selection.range]);

  const handleCopy = useCallback(() => {
    const text = selection.copySelection();
    if (text) {
      handleCopyText(text);
    }
  }, [selection.copySelection, handleCopyText]);

  useEffect(() => {
    void result;
    void rows;
    void sorting;
    setCopyBlocked(false);
    selection.clearSelection();
    selection.contextMenuCellRef.current = null;
  }, [
    result,
    rows,
    sorting,
    selection.clearSelection,
    selection.contextMenuCellRef,
  ]);

  const colSizes = useMemo(
    () =>
      calcColWidths(
        colNames.map(
          (name, index): SizingColumn => ({
            name,
            dataKey: `__col_${index}`,
            isPrimaryKey: false,
            isForeignKey: false,
          }),
        ),
        rows,
        { hPad: 19 },
      ),
    [colNames, rows],
  );

  const columns = useMemo<TanColumnDef<Record<string, unknown>>[]>(
    () =>
      colNames.map((name, index) => {
        const key = `__col_${index}`;
        const category = columnMeta[index]?.category;
        return {
          id: key,
          accessorKey: key,
          // Match TanStack's getAutoSortDir even with an empty row model.
          sortDescFirst: typeof rows[0]?.[key] !== "string",
          header: name,
          ...(category === "integer" ||
          category === "decimal" ||
          category === "float"
            ? { sortingFn: exactNumericSortingFn, sortUndefined: false }
            : {}),
          size: colSizes[key] ?? 160,
          minSize: 1,
          maxSize: 800,
        };
      }),
    [colNames, colSizes, columnMeta, rows],
  );

  const handleSortingChange = React.useCallback<OnChangeFn<SortingState>>(
    (updater) => {
      setActiveCell(null);
      setSorting(updater);
    },
    [setSorting],
  );

  const columnOrderRef = React.useRef(columnOrder);

  const { onHeaderMouseDown: handleHeaderMouseDown, consumeDragClick } =
    useColumnDragReorder({
      getColumnOrder: () => columnOrderRef.current,
      setColumnOrder: (updater) => setColumnOrder(updater),
    });

  const table = useReactTable({
    // Only local sorting needs TanStack's per-row methods and caches.
    data: sorting.length ? rows : EMPTY_ROWS,
    columns,
    state: { sorting, columnSizing, columnOrder },
    onSortingChange: handleSortingChange,
    onColumnSizingChange: setColumnSizing,
    onColumnOrderChange: setColumnOrder,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    columnResizeMode: "onChange",
    enableColumnResizing: true,
  });

  const tableRows = useResultRows(rows, table.getRowModel().rows);
  const virtualizer = useVirtualizer({
    count: tableRows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ROW_H,
    overscan: 20,
  });
  const virtualItems = virtualizer.getVirtualItems();
  const totalVirtualHeight = virtualizer.getTotalSize();

  const { slots, reveal } = useGridColumns(
    scrollRef,
    table.getVisibleLeafColumns(),
    columnSizing,
    activeCell?.columnId,
  );
  const deactivate = useCallback(() => setActiveCell(null), []);
  const handleOpen = useGridEvent(openCell);
  const scrollToCell = useCallback(
    (row: number, col: number) => {
      reveal(col);
      virtualizer.scrollToIndex(row, { align: "auto" });
      requestAnimationFrame(() => {
        requestAnimationFrame(() => {
          if (col === 0) {
            scrollRef.current?.scrollTo({ left: 0 });
          }
          const cell = scrollRef.current?.querySelector(
            `td[data-row="${row}"][data-col="${col}"]`,
          ) as HTMLElement | null;
          cell?.scrollIntoView({ block: "nearest", inline: "nearest" });
        });
      });
    },
    [reveal, virtualizer],
  );

  useLayoutEffect(() => {
    columnOrderRef.current = columnOrder;
    sortedRowsRef.current = tableRows;
    scrollToCellRef.current = scrollToCell;
  }, [columnOrder, scrollToCell, tableRows]);

  const groups = table.getHeaderGroups();
  const resizing = table.getState().columnSizingInfo.isResizingColumn;
  // biome-ignore lint/correctness/useExhaustiveDependencies: TanStack getters read sizing, resizing and sorting through stable header objects.
  const head = useMemo(
    () => (
      <thead>
        {groups.map((headerGroup) => (
          <tr key={headerGroup.id}>
            {headerGroup.headers.map((header, index) => {
              const sorted = header.column.getIsSorted();
              const headerSize = header.getSize();
              const isCollapsed = isCollapsedWidth(headerSize);
              const displayHeaderSize = getDisplaySize(headerSize);

              return (
                <th
                  key={header.id}
                  aria-colindex={index + 1}
                  data-column-id={header.id}
                  aria-sort={
                    sorted === "asc"
                      ? "ascending"
                      : sorted === "desc"
                        ? "descending"
                        : "none"
                  }
                  style={{
                    width: displayHeaderSize,
                    height: HEADER_H,
                    padding: isCollapsed ? 0 : "0 8px",
                    textAlign: "left",
                    background:
                      "var(--vscode-editorGroupHeader-tabsBackground)",
                    borderRight: "1px solid var(--vscode-panel-border)",
                    borderLeft: "1px solid var(--vscode-panel-border)",
                    position: "sticky",
                    top: 0,
                    zIndex: 2,
                    whiteSpace: "nowrap",
                    overflow: "visible",
                    textOverflow: "ellipsis",
                    userSelect: "none",
                    cursor: header.column.getCanSort() ? "grab" : "default",
                    fontWeight: 600,
                    color: "var(--vscode-foreground)",
                    boxSizing: "border-box",
                  }}
                  onMouseDown={(event) =>
                    handleHeaderMouseDown(header.id, event)
                  }
                  onClick={(event) => {
                    if (!consumeDragClick()) {
                      header.column.getToggleSortingHandler()?.(event);
                    }
                  }}
                >
                  <HeaderContent
                    isCollapsed={isCollapsed}
                    justifyContent="flex-start"
                  >
                    <button
                      type="button"
                      aria-label={`Sort by ${colNames[Number.parseInt(header.column.id.replace("__col_", ""), 10)] ?? header.column.id}`}
                      disabled={!header.column.getCanSort()}
                      style={{
                        display: "flex",
                        alignItems: "center",
                        gap: 4,
                        minWidth: 0,
                        maxWidth: "100%",
                        padding: 0,
                        border: "none",
                        background: "transparent",
                        color: "inherit",
                        font: "inherit",
                        cursor: "pointer",
                        textAlign: "left",
                      }}
                      onMouseDown={(event) => event.stopPropagation()}
                      onClick={(event) => {
                        event.stopPropagation();
                        consumeDragClick();
                        header.column.getToggleSortingHandler()?.(event);
                      }}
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
                      {sorted === "asc" && (
                        <Icon
                          name="triangle-up"
                          size={10}
                          style={{ opacity: 0.7 }}
                        />
                      )}
                      {sorted === "desc" && (
                        <Icon
                          name="triangle-down"
                          size={10}
                          style={{ opacity: 0.7 }}
                        />
                      )}
                      {!sorted && header.column.getCanSort() && (
                        <Icon
                          name="unfold"
                          size={10}
                          style={{ opacity: 0.2 }}
                        />
                      )}
                    </button>
                  </HeaderContent>

                  {header.column.getCanResize() && (
                    <ColumnResizeHandle
                      ariaLabel={`Resize ${typeof header.column.columnDef.header === "string" ? header.column.columnDef.header : header.column.id} column`}
                      onMouseDown={(event) => {
                        event.stopPropagation();
                        header.getResizeHandler()(event);
                      }}
                      onTouchStart={(event) => {
                        event.stopPropagation();
                        header.getResizeHandler()(event);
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
      </thead>
    ),
    [
      groups,
      columnSizing,
      resizing,
      handleHeaderMouseDown,
      consumeDragClick,
      sorting,
      colNames,
    ],
  );
  return (
    <div
      ref={containerRef}
      style={{
        flex: 1,
        minHeight: QUERY_RESULTS_MIN_HEIGHT,
        overflow: "hidden",
        position: "relative",
      }}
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
          aria-colcount={colCount}
          style={getBaseTableStyle(table.getTotalSize())}
        >
          {head}
          <tbody>
            <TopSpacerRow
              colSpan={columns.length}
              height={virtualItems[0]?.start ?? 0}
            />

            {virtualItems.map((virtualRow) => {
              const row = tableRows[virtualRow.index];
              return (
                <QueryTableRow
                  key={virtualRow.key}
                  row={row}
                  index={virtualRow.index}
                  columnMeta={columnMeta}
                  activeCell={
                    activeCell?.rowIndex === virtualRow.index
                      ? activeCell
                      : null
                  }
                  missingCellKeys={missingCellKeys}
                  onOpenCell={handleOpen}
                  onDeactivateCell={deactivate}
                  slots={slots}
                  selection={rowSelection(selection, virtualRow.index)}
                  down={selection.handleCellMouseDown}
                  enter={selection.handleCellMouseEnter}
                />
              );
            })}

            <BottomSpacerRow
              virtualItems={virtualItems}
              totalVirtualHeight={totalVirtualHeight}
              colSpan={columns.length}
            />
          </tbody>
        </table>
      </div>
      {copyBlocked && (
        <GridErrorAlert
          zIndex={10}
          dismissAriaLabel="Dismiss copy error"
          onDismiss={() => setCopyBlocked(false)}
        >
          Copy blocked: the selection contains MISSING cells, which plain-text
          copy would turn into NULL. Select a range without them.
        </GridErrorAlert>
      )}
      <GridContextMenu containerRef={containerRef} onCopy={handleCopy} />
      {cellPreview?.sourceResult === result && (
        <LargeMonacoDialog
          title={`Cell data: ${cellPreview.columnName}`}
          description={
            cellPreview.isMissing
              ? `${cellPreview.columnName} is MISSING (attribute absent).`
              : cellPreview.isNull
                ? `${cellPreview.columnName} is NULL (no value).`
                : `Text data in ${cellPreview.columnName}.`
          }
          unavailableMessage={
            cellPreview.isMissing
              ? "This item does not contain the attribute. Copy is unavailable: plain text cannot preserve an absent value."
              : undefined
          }
          initialValue={cellPreview.value}
          language="plaintext"
          ariaLabel="Cell data"
          readOnly
          confirmLabel="Close"
          closeAriaLabel="Close cell data"
          hideCancelAction
          fullWindow
          focusEditorOnOpen
          onCancel={() => setCellPreview(null)}
          onConfirm={() => setCellPreview(null)}
        />
      )}
    </div>
  );
}

export const QueryTableRow = React.memo(function QueryTableRow({
  row,
  index,
  columnMeta,
  activeCell,
  missingCellKeys,
  onOpenCell,
  onDeactivateCell,
  selection,
  slots,
  down,
  enter,
}: {
  row: ResultRow;
  index: number;
  columnMeta: QueryResult["columnMeta"];
  activeCell: { rowIndex: number; columnId: string } | null;
  missingCellKeys: ReadonlySet<string>;
  onOpenCell: (rowIndex: number, columnId: string) => void;
  onDeactivateCell: () => void;
  slots: readonly ColumnSlot[];
  selection?: CellSelectionRowHandlers;
  down: CellSelectionRowHandlers["handleCellMouseDown"];
  enter: CellSelectionRowHandlers["handleCellMouseEnter"];
}) {
  return (
    <tr
      className="rdb-rrow"
      data-even={String(index % 2 === 0)}
      style={{ height: ROW_H }}
    >
      {slots.map((slot) => {
        if ("span" in slot)
          return <ColumnGapCell key={`gap:${slot.index}`} span={slot.span} />;
        const { id, index: visualPos, width } = slot;
        const columnIndex = Number.parseInt(id.replace("__col_", ""), 10);
        const category = Number.isNaN(columnIndex)
          ? undefined
          : (columnMeta[columnIndex]?.category ?? undefined);
        const isMissing = missingCellKeys.has(`${row.index}:${columnIndex}`);
        const cellClasses = buildCellSelectionClassName(
          "rdb-rrow-cell",
          "rdb-rcell",
          selection,
          index,
          visualPos,
        );

        return (
          <QueryCell
            key={id}
            id={id}
            index={index}
            visualPos={visualPos}
            raw={row.original[id]}
            category={category}
            isMissing={isMissing}
            isEditing={activeCell?.columnId === id}
            cellSize={width}
            cellClasses={cellClasses}
            down={down}
            enter={enter}
            onOpenCell={onOpenCell}
            onDeactivateCell={onDeactivateCell}
          />
        );
      })}
    </tr>
  );
});

const QueryCell = React.memo(function QueryCell({
  id,
  index,
  visualPos,
  raw,
  category,
  isMissing,
  isEditing,
  cellSize,
  cellClasses,
  down,
  enter,
  onOpenCell,
  onDeactivateCell,
}: {
  id: string;
  index: number;
  visualPos: number;
  raw: unknown;
  category: React.ComponentProps<typeof CellDisplay>["category"];
  isMissing: boolean;
  isEditing: boolean;
  cellSize: number;
  cellClasses: string;
  down: CellSelectionRowHandlers["handleCellMouseDown"];
  enter: CellSelectionRowHandlers["handleCellMouseEnter"];
  onOpenCell: (row: number, id: string) => void;
  onDeactivateCell: () => void;
}) {
  const isCollapsed = isCollapsedWidth(cellSize);
  const displayCellSize = getDisplaySize(cellSize);
  const title = useMemo(
    () =>
      isCollapsed || raw == null || isMissing ? "" : getCellPreviewTitle(raw),
    [isCollapsed, raw, isMissing],
  );
  return (
    <td
      aria-colindex={visualPos + 1}
      data-column-id={id}
      data-row={index}
      data-col={visualPos}
      className={cellClasses}
      style={{
        width: displayCellSize,
        height: ROW_H,
        padding: isEditing ? "0" : isCollapsed ? 0 : "0 8px",
        border: "1px solid var(--vscode-panel-border)",
        textAlign: "left",
        whiteSpace: "nowrap",
        overflow: "hidden",
        textOverflow: "ellipsis",
        boxSizing: "border-box",
        verticalAlign: "middle",
        cursor: isCollapsed ? "default" : "pointer",
        userSelect: "none",
      }}
      title={
        isCollapsed
          ? ""
          : isMissing
            ? "This item does not contain the attribute."
            : title
      }
      onMouseDown={(event) => {
        if (!isCollapsed) {
          down(index, visualPos, event);
        }
      }}
      onMouseEnter={(event) => {
        enter(index, visualPos, event);
      }}
      onDoubleClick={() => {
        if (!isCollapsed && !isEditing) {
          onOpenCell(index, id);
        }
      }}
    >
      {!isCollapsed && isEditing ? (
        <EditInput
          initial={toEditValue(raw)}
          category={category}
          nullable
          readOnly
          onCommit={onDeactivateCell}
          onCancel={onDeactivateCell}
        />
      ) : (
        !isCollapsed && (
          <CellDisplay
            value={raw}
            isPending={false}
            isMissing={isMissing}
            category={category}
          />
        )
      )}
    </td>
  );
});

export function QueryEmptyState({
  icon,
  primary,
  secondary,
}: {
  icon: string;
  primary: string;
  secondary?: string;
}) {
  return (
    <div
      style={{
        display: "flex",
        flexDirection: "column",
        alignItems: "center",
        justifyContent: "center",
        height: "100%",
        gap: 6,
        opacity: 0.45,
        userSelect: "none",
      }}
    >
      <Icon name={icon} size={28} />
      <div style={{ fontSize: 13 }}>{primary}</div>
      {secondary && <div style={{ fontSize: 11 }}>{secondary}</div>}
    </div>
  );
}

export function QuerySpinner() {
  return <Icon name="sync" size={14} spin />;
}
