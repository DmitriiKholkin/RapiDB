import {
  type RefObject,
  useCallback,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { flushSync } from "react-dom";
import type { CellSelectionRowHandlers } from "./useCellSelection";

interface GridColumn {
  id: string;
  index: number;
  width: number;
}

export type ColumnSlot = GridColumn | { span: number; index: number };

// Keep the full first header row: it owns fixed table layout, resize targets,
// reorder hit testing and filter tab order. Body gaps use that same layout.
export function useGridColumns(
  scrollRef: RefObject<HTMLDivElement | null>,
  columns: readonly { id: string; getSize(): number }[],
  sizing: Record<string, number>,
  editingId?: string,
) {
  // biome-ignore lint/correctness/useExhaustiveDependencies: getSize reads TanStack's mutable sizing state.
  const layout = useMemo(() => {
    let left = 0;
    return columns.map(({ id, getSize }, index) => {
      const width = getSize();
      const column = { id, index, width, left };
      left += width;
      return column;
    });
  }, [columns, sizing]);
  const [viewport, setViewport] = useState({ left: 0, width: 1024 });
  const wide = columns.length > 32;
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!wide || !el) return;
    let last: { left: number; width: number } | null = null;
    const update = (sync: boolean) => {
      // Stay inside the overscan while scrolling, without reconciling every pixel.
      const left = Math.round(el.scrollLeft / 128) * 128;
      const width = el.clientWidth || 1024;
      // Most scroll events stay in the same step: skip the state update entirely.
      if (last?.left === left && last.width === width) return;
      last = { left, width };
      const apply = () =>
        setViewport((prev) =>
          prev.left === left && prev.width === width ? prev : { left, width },
        );
      // A scheduled update renders after the next paint, so a jump wider than
      // the overscan (scrollbar drag) would flash an empty frame. Render before
      // that paint, as @tanstack/react-virtual does for rows.
      if (sync) flushSync(apply);
      else apply();
    };
    const onScrollOrResize = () => update(true);
    update(false);
    el.addEventListener("scroll", onScrollOrResize, { passive: true });
    const observer =
      typeof ResizeObserver === "undefined"
        ? null
        : new ResizeObserver(onScrollOrResize);
    observer?.observe(el);
    return () => {
      observer?.disconnect();
      el.removeEventListener("scroll", onScrollOrResize);
    };
  }, [scrollRef, wide]);

  const slots = useMemo(() => {
    if (!wide) return layout;
    const result: ColumnSlot[] = [];
    let next = 0;
    const gap = (end: number) => {
      // HTML caps colSpan at 1000.
      while (next < end) {
        const span = Math.min(1000, end - next);
        result.push({ span, index: next });
        next += span;
      }
    };
    for (const col of layout) {
      if (
        col.id !== editingId &&
        (col.left + col.width < viewport.left - 240 ||
          col.left > viewport.left + viewport.width + 240)
      )
        continue;
      gap(col.index);
      result.push(col);
      next = col.index + 1;
    }
    gap(layout.length);
    return result;
  }, [layout, wide, viewport, editingId]);

  const reveal = useCallback(
    (index: number) => {
      const el = scrollRef.current;
      if (!wide || !el) return;
      // The target td may not exist yet. The header has its actual browser width.
      const header = el.querySelector("thead tr")?.children[index];
      if (!header) return;
      const rect = header.getBoundingClientRect();
      const left = rect.left - el.getBoundingClientRect().left;
      if (left < 0) el.scrollLeft += left;
      else if (left + rect.width > el.clientWidth)
        el.scrollLeft += left + rect.width - el.clientWidth;
    },
    [scrollRef, wide],
  );
  return { slots, reveal };
}

export function rowSelection(selection: CellSelectionRowHandlers, row: number) {
  const range = selection.range;
  return range &&
    row >= Math.min(range.anchorRow, range.activeRow) &&
    row <= Math.max(range.anchorRow, range.activeRow)
    ? selection
    : undefined;
}

// Event handlers must see the last committed grid, even when a row bails out.
export function useGridEvent<T extends unknown[]>(
  handler: (...args: T) => void,
) {
  const current = useRef(handler);
  useLayoutEffect(() => {
    current.current = handler;
  }, [handler]);
  return useCallback((...args: T) => current.current(...args), []);
}
