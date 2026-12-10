import { fireEvent, screen, waitFor } from "@testing-library/react";

export function getTableHeaders(): HTMLTableCellElement[] {
  const tables = document.querySelectorAll('[data-testid="workflow-table"]');
  if (tables.length === 0) {
    return [];
  }
  const table = tables[tables.length - 1];
  return Array.from(table.querySelectorAll("thead tr:first-child th"));
}

export function findResizeHandle(columnId: string): HTMLButtonElement | null {
  return screen.queryByRole("button", {
    name: `Resize ${columnId} column`,
  });
}

function getHeaderColumnId(cell: HTMLTableCellElement): string | null {
  return cell.getAttribute("data-column-id");
}

function dragResizeHandle(
  handle: HTMLElement,
  deltaX: number,
  startX = 200,
): void {
  fireEvent.mouseDown(handle, { clientX: startX, buttons: 1 });
  fireEvent.mouseMove(document, { clientX: startX + deltaX, buttons: 1 });
  fireEvent.mouseUp(document, { clientX: startX + deltaX, buttons: 0 });
}

export function resizeColumn(
  columnId: string,
  deltaX: number,
  startX = 200,
): void {
  const handle = findResizeHandle(columnId);
  if (!handle) {
    throw new Error(`No resize handle found for column ${columnId}`);
  }
  dragResizeHandle(handle, deltaX, startX);
}

export function hideColumn(columnId: string): void {
  resizeColumn(columnId, -10_000);
}

export function getBodyCell(
  columnId: string,
  rowIndex = 0,
): HTMLTableCellElement {
  const table = screen.getByRole("table");
  const headers = Array.from(table.querySelectorAll("thead tr:first-child th"));
  const columnIndex = headers.findIndex(
    (h) => h.getAttribute("data-column-id") === columnId,
  );
  if (columnIndex < 0) {
    throw new Error(`Column ${columnId} not in table`);
  }
  const cell = table.querySelectorAll(`tbody tr:nth-child(${rowIndex + 1}) td`)[
    columnIndex
  ];
  if (!(cell instanceof HTMLTableCellElement)) {
    throw new Error(`Cell at (${rowIndex}, ${columnId}) is not TD`);
  }
  return cell;
}

export function waitForColumn(
  columnId: string,
  options: { timeout?: number } = {},
): Promise<void> {
  return waitFor(
    () => {
      const found = getTableHeaders().some(
        (h) => getHeaderColumnId(h) === columnId,
      );
      if (!found) {
        throw new Error(`Column ${columnId} not yet visible`);
      }
    },
    { timeout: options.timeout ?? 2000 },
  );
}

export function waitForRowCount(
  expected: number,
  options: { timeout?: number } = {},
): Promise<void> {
  return waitFor(
    () => {
      const tables = document.querySelectorAll(
        '[data-testid="workflow-table"]',
      );
      const lastTable = tables[tables.length - 1];
      const count = lastTable?.querySelectorAll("tbody tr").length ?? 0;
      if (count < expected) {
        throw new Error(`Expected at least ${expected} rows, got ${count}`);
      }
    },
    { timeout: options.timeout ?? 2000 },
  );
}
