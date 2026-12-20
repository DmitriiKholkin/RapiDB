import type { MutableRefObject } from "react";
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import {
  type CellRange,
  isCellInRange,
  normalizeRange,
} from "../../utils/cellSelectionBorders";
import { isEditableElement } from "../../utils/editableElement";
import { serializeTsv } from "../../utils/pasteUtils";
import { formatScalarValueForDisplay } from "../../utils/valueFormatting";

export type { CellRange };

function cellRange(row: number, col: number): CellRange {
  return { anchorRow: row, anchorCol: col, activeRow: row, activeCol: col };
}

function extendTo(row: number, col: number) {
  return (prev: CellRange | null): CellRange | null =>
    prev && (prev.activeRow !== row || prev.activeCol !== col)
      ? { ...prev, activeRow: row, activeCol: col }
      : prev;
}

export interface UseCellSelectionOptions {
  rowCount: number;
  colCount: number;
  minRow?: number;
  minCol?: number;
  getCellValue: (rowIndex: number, colIndex: number) => unknown;
  scrollRef: React.RefObject<HTMLDivElement | null>;
  getCellFromPoint: (
    x: number,
    y: number,
  ) => { row: number; col: number } | null;
  onCopy?: (text: string) => void;
  onAbsentCopy?: () => void;
  onPaste?: () => void;
  isColumnCollapsed?: (colIndex: number) => boolean;
  onCellNavigate?: (row: number, col: number) => void;
}

export interface UseCellSelectionReturn {
  range: CellRange | null;
  handleCellMouseDown: (
    rowIndex: number,
    colIndex: number,
    event: React.MouseEvent,
  ) => void;
  handleCellMouseEnter: (
    rowIndex: number,
    colIndex: number,
    event: React.MouseEvent,
  ) => void;
  handleKeyDown: (event: KeyboardEvent) => void;
  isCellSelected: (rowIndex: number, colIndex: number) => boolean;
  isCellAnchor: (rowIndex: number, colIndex: number) => boolean;
  clearSelection: () => void;
  copySelection: () => string | null;
  contextMenuCellRef: MutableRefObject<{
    row: number;
    col: number;
  } | null>;
}

export type CellSelectionRowHandlers = Pick<
  UseCellSelectionReturn,
  | "handleCellMouseDown"
  | "handleCellMouseEnter"
  | "isCellSelected"
  | "isCellAnchor"
  | "range"
>;

export function getCellFromPoint(
  x: number,
  y: number,
): { row: number; col: number } | null {
  const element = document.elementFromPoint(x, y) as HTMLElement | null;
  if (!element) return null;
  const td = element.closest("td[data-row][data-col]");
  if (!td) return null;
  const row = Number.parseInt(td.getAttribute("data-row") ?? "", 10);
  const col = Number.parseInt(td.getAttribute("data-col") ?? "", 10);
  if (Number.isNaN(row) || Number.isNaN(col)) return null;
  return { row, col };
}

function serializeToTsv(
  range: CellRange,
  getCellValue: (rowIndex: number, colIndex: number) => unknown,
  isColumnCollapsed?: (colIndex: number) => boolean,
  onAbsentCopy?: () => void,
): string | null {
  const { minRow, maxRow, minCol, maxCol } = normalizeRange(range);
  const rows: (string | null)[][] = [];

  for (let row = minRow; row <= maxRow; row++) {
    const cells: (string | null)[] = [];
    for (let col = minCol; col <= maxCol; col++) {
      if (isColumnCollapsed?.(col)) continue;
      const value = getCellValue(row, col);
      if (value === undefined && onAbsentCopy) {
        onAbsentCopy();
        return null;
      }
      if (value === null || value === undefined) {
        cells.push(null);
      } else {
        cells.push(formatScalarValueForDisplay(value));
      }
    }
    if (cells.length > 0) {
      rows.push(cells);
    }
  }

  return serializeTsv(rows);
}

export function useCellSelection({
  rowCount,
  colCount,
  minRow = 0,
  minCol = 0,
  getCellValue,
  scrollRef,
  getCellFromPoint,
  onCopy,
  onAbsentCopy,
  onPaste,
  isColumnCollapsed,
  onCellNavigate,
}: UseCellSelectionOptions): UseCellSelectionReturn {
  const [range, setRange] = useState<CellRange | null>(null);
  const isDraggingRef = useRef(false);
  const isMouseDownRef = useRef(false);
  const mouseDownPosRef = useRef({ x: 0, y: 0 });
  const autoScrollIntervalRef = useRef<number | null>(null);

  const rangeRef = useRef(range);
  const rowCountRef = useRef(rowCount);
  const minRowRef = useRef(minRow);
  const minColRef = useRef(minCol);
  const colCountRef = useRef(colCount);
  const getCellValueRef = useRef(getCellValue);
  const onCopyRef = useRef(onCopy);
  const onAbsentCopyRef = useRef(onAbsentCopy);
  const onPasteRef = useRef(onPaste);
  const isColumnCollapsedRef = useRef(isColumnCollapsed);
  const onCellNavigateRef = useRef(onCellNavigate);

  useLayoutEffect(() => {
    rangeRef.current = range;
    rowCountRef.current = rowCount;
    minRowRef.current = minRow;
    minColRef.current = minCol;
    colCountRef.current = colCount;
    getCellValueRef.current = getCellValue;
    onCopyRef.current = onCopy;
    onAbsentCopyRef.current = onAbsentCopy;
    onPasteRef.current = onPaste;
    isColumnCollapsedRef.current = isColumnCollapsed;
    onCellNavigateRef.current = onCellNavigate;
  });

  const contextMenuCellRef = useRef<{ row: number; col: number } | null>(null);

  const DRAG_THRESHOLD = 5;

  const stopAutoScroll = useCallback(() => {
    if (autoScrollIntervalRef.current !== null) {
      clearInterval(autoScrollIntervalRef.current);
      autoScrollIntervalRef.current = null;
    }
  }, []);

  const startAutoScroll = useCallback(
    (clientX: number, clientY: number) => {
      stopAutoScroll();

      const scrollElement = scrollRef.current;
      if (!scrollElement) {
        return;
      }

      const rect = scrollElement.getBoundingClientRect();
      const edgeThreshold = 30;
      const scrollSpeed = 8;

      autoScrollIntervalRef.current = window.setInterval(() => {
        let dx = 0;
        let dy = 0;

        if (clientY < rect.top + edgeThreshold) {
          dy = -scrollSpeed;
        } else if (clientY > rect.bottom - edgeThreshold) {
          dy = scrollSpeed;
        }

        if (clientX < rect.left + edgeThreshold) {
          dx = -scrollSpeed;
        } else if (clientX > rect.right - edgeThreshold) {
          dx = scrollSpeed;
        }

        if (dx !== 0 || dy !== 0) {
          scrollElement.scrollBy(dx, dy);

          const updatedCell = getCellFromPoint(clientX, clientY);
          if (updatedCell) {
            setRange(extendTo(updatedCell.row, updatedCell.col));
          }
        }
      }, 16);
    },
    [scrollRef, getCellFromPoint, stopAutoScroll],
  );

  useEffect(() => {
    const handleMouseMove = (event: MouseEvent) => {
      if (!isMouseDownRef.current) {
        return;
      }

      if (!isDraggingRef.current) {
        const dx = event.clientX - mouseDownPosRef.current.x;
        const dy = event.clientY - mouseDownPosRef.current.y;
        if (Math.abs(dx) > DRAG_THRESHOLD || Math.abs(dy) > DRAG_THRESHOLD) {
          isDraggingRef.current = true;
        } else {
          return;
        }
      }

      const cell = getCellFromPoint(event.clientX, event.clientY);
      if (cell) {
        setRange(extendTo(cell.row, cell.col));
      }

      startAutoScroll(event.clientX, event.clientY);
    };

    const handleMouseUp = () => {
      isMouseDownRef.current = false;
      isDraggingRef.current = false;
      stopAutoScroll();
    };

    const handleVisibilityChange = () => {
      if (document.hidden) handleMouseUp();
    };
    window.addEventListener("blur", handleMouseUp);
    document.addEventListener("visibilitychange", handleVisibilityChange);
    document.addEventListener("mousemove", handleMouseMove);
    document.addEventListener("mouseup", handleMouseUp);

    return () => {
      window.removeEventListener("blur", handleMouseUp);
      document.removeEventListener("visibilitychange", handleVisibilityChange);
      document.removeEventListener("mousemove", handleMouseMove);
      document.removeEventListener("mouseup", handleMouseUp);
      stopAutoScroll();
    };
  }, [getCellFromPoint, startAutoScroll, stopAutoScroll]);

  const handleCellMouseDown = useCallback(
    (rowIndex: number, colIndex: number, event: React.MouseEvent) => {
      const range = rangeRef.current;
      const target = event.target as HTMLElement;
      const isInput =
        target.tagName === "INPUT" || target.tagName === "TEXTAREA";

      if (event.button !== 0) {
        if (event.button === 2) {
          if (isInput) {
            return;
          }

          const activeElement = document.activeElement as HTMLElement | null;
          if (activeElement && activeElement !== target) {
            activeElement.blur();
          }
          event.preventDefault();
          scrollRef.current?.focus({ preventScroll: true });

          contextMenuCellRef.current = { row: rowIndex, col: colIndex };

          if (!range || !isCellInRange(range, rowIndex, colIndex)) {
            setRange(cellRange(rowIndex, colIndex));
          }
        }
        return;
      }

      if (!isInput) {
        event.preventDefault();
        const activeElement = document.activeElement as HTMLElement | null;
        if (activeElement && activeElement !== target) {
          activeElement.blur();
        }
        scrollRef.current?.focus({ preventScroll: true });
      }

      contextMenuCellRef.current = null;

      if (event.shiftKey && range) {
        setRange({
          ...range,
          activeRow: rowIndex,
          activeCol: colIndex,
        });
      } else {
        setRange(cellRange(rowIndex, colIndex));
        isMouseDownRef.current = true;
        mouseDownPosRef.current = { x: event.clientX, y: event.clientY };
        isDraggingRef.current = false;
      }
    },
    [scrollRef],
  );

  const handleCellMouseEnter = useCallback(
    (rowIndex: number, colIndex: number) => {
      if (!isDraggingRef.current) {
        return;
      }

      setRange(extendTo(rowIndex, colIndex));
    },
    [],
  );

  const handleKeyDown = useCallback((event: KeyboardEvent) => {
    const currentRange = rangeRef.current;
    const currentRowCount = rowCountRef.current;
    const currentMinRow = minRowRef.current;
    const currentMinCol = minColRef.current;
    const currentColCount = colCountRef.current;
    const currentGetCellValue = getCellValueRef.current;
    const currentOnCopy = onCopyRef.current;
    const currentOnAbsentCopy = onAbsentCopyRef.current;
    const currentOnPaste = onPasteRef.current;
    const currentIsColumnCollapsed = isColumnCollapsedRef.current;
    const currentOnCellNavigate = onCellNavigateRef.current;

    const target = event.target as HTMLElement | null;
    const isCut = event.key === "x" || event.key === "X";
    const isCopy = event.key === "c" || event.key === "C";
    const isPaste = event.key === "v" || event.key === "V";
    const isClipboardShortcut =
      (isCopy || isCut || isPaste) && (event.ctrlKey || event.metaKey);

    if (scrollRef.current && !scrollRef.current.contains(target as Node)) {
      return;
    }

    if (
      isEditableElement(target) ||
      isEditableElement(document.activeElement)
    ) {
      return;
    }

    if (!currentRange) {
      return;
    }

    if (isClipboardShortcut) {
      event.stopPropagation();
    }

    const { activeRow, activeCol } = currentRange;

    const moveTo = (row: number, col: number, extend = false) => {
      if (row === activeRow && col === activeCol) return;
      setRange(
        extend
          ? { ...currentRange, activeRow: row, activeCol: col }
          : cellRange(row, col),
      );
      currentOnCellNavigate?.(row, col);
    };

    switch (event.key) {
      case "ArrowUp": {
        event.preventDefault();
        moveTo(
          Math.max(currentMinRow, activeRow - 1),
          activeCol,
          event.shiftKey,
        );
        break;
      }
      case "ArrowDown": {
        event.preventDefault();
        moveTo(
          Math.min(currentRowCount - 1, activeRow + 1),
          activeCol,
          event.shiftKey,
        );
        break;
      }
      case "ArrowLeft": {
        event.preventDefault();
        moveTo(
          activeRow,
          Math.max(currentMinCol, activeCol - 1),
          event.shiftKey,
        );
        break;
      }
      case "ArrowRight": {
        event.preventDefault();
        moveTo(
          activeRow,
          Math.min(currentColCount - 1, activeCol + 1),
          event.shiftKey,
        );
        break;
      }
      case "Tab": {
        if (target !== scrollRef.current) break;
        const newCol = event.shiftKey
          ? Math.max(currentMinCol, activeCol - 1)
          : Math.min(currentColCount - 1, activeCol + 1);
        if (newCol === activeCol) break;
        event.preventDefault();
        moveTo(activeRow, newCol);
        break;
      }
      case "Enter": {
        event.preventDefault();
        moveTo(Math.min(currentRowCount - 1, activeRow + 1), activeCol);
        break;
      }
      case "c":
      case "C":
      case "x":
      case "X": {
        if (event.ctrlKey || event.metaKey) {
          event.preventDefault();
          const text = serializeToTsv(
            currentRange,
            currentGetCellValue,
            currentIsColumnCollapsed,
            currentOnAbsentCopy,
          );
          if (text && currentOnCopy) {
            currentOnCopy(text);
          } else if (text) {
            navigator.clipboard.writeText(text).catch(() => {});
          }
        }
        break;
      }
      case "v":
      case "V": {
        if (event.ctrlKey || event.metaKey) {
          event.preventDefault();
          if (currentOnPaste) {
            currentOnPaste();
          }
        }
        break;
      }
      case "Escape": {
        setRange(null);
        break;
      }
    }
  }, []);

  const isCellSelected = useCallback(
    (rowIndex: number, colIndex: number): boolean => {
      return range !== null && isCellInRange(range, rowIndex, colIndex);
    },
    [range],
  );

  const isCellAnchor = useCallback(
    (rowIndex: number, colIndex: number): boolean => {
      if (!range) {
        return false;
      }
      return range.anchorRow === rowIndex && range.anchorCol === colIndex;
    },
    [range],
  );

  const clearSelection = useCallback(() => {
    setRange(null);
  }, []);

  const copySelection = useCallback((): string | null => {
    if (!range) {
      return null;
    }
    return serializeToTsv(
      range,
      getCellValue,
      isColumnCollapsedRef.current,
      onAbsentCopyRef.current,
    );
  }, [range, getCellValue]);

  return {
    range,
    handleCellMouseDown,
    handleCellMouseEnter,
    handleKeyDown,
    isCellSelected,
    isCellAnchor,
    clearSelection,
    copySelection,
    contextMenuCellRef,
  };
}
