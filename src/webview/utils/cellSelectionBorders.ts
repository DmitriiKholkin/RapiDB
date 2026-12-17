export interface CellRange {
  anchorRow: number;
  anchorCol: number;
  activeRow: number;
  activeCol: number;
}

export function normalizeRange(range: CellRange): {
  minRow: number;
  maxRow: number;
  minCol: number;
  maxCol: number;
} {
  return {
    minRow: Math.min(range.anchorRow, range.activeRow),
    maxRow: Math.max(range.anchorRow, range.activeRow),
    minCol: Math.min(range.anchorCol, range.activeCol),
    maxCol: Math.max(range.anchorCol, range.activeCol),
  };
}

export function isCellInRange(
  range: CellRange,
  rowIndex: number,
  colIndex: number,
): boolean {
  const { minRow, maxRow, minCol, maxCol } = normalizeRange(range);
  return (
    rowIndex >= minRow &&
    rowIndex <= maxRow &&
    colIndex >= minCol &&
    colIndex <= maxCol
  );
}

type CellClassPrefix = "rdb-tcell" | "rdb-rcell";

export function buildCellSelectionClassName(
  baseClass: string,
  prefix: CellClassPrefix,
  selection:
    | {
        range: CellRange | null;
        isCellSelected: (rowIndex: number, colIndex: number) => boolean;
        isCellAnchor: (rowIndex: number, colIndex: number) => boolean;
      }
    | undefined,
  rowIndex: number,
  colIndex: number,
): string {
  const range = selection?.range;
  if (!selection || !range) return baseClass;
  const classes = [baseClass];
  const selected = selection.isCellSelected(rowIndex, colIndex);
  if (selected) classes.push(`${prefix}-selected`);
  if (selection.isCellAnchor(rowIndex, colIndex)) {
    classes.push(`${prefix}-anchor`);
  }
  if (selected) {
    const { minRow, maxRow, minCol, maxCol } = normalizeRange(range);
    if (rowIndex === minRow) classes.push(`${prefix}-border-top`);
    if (rowIndex === maxRow) classes.push(`${prefix}-border-bottom`);
    if (colIndex === minCol) classes.push(`${prefix}-border-left`);
    if (colIndex === maxCol) classes.push(`${prefix}-border-right`);
  }
  return classes.join(" ");
}

export function buildGridRowCss(
  rowSelector: string,
  hoverSelector: string,
  prefix: CellClassPrefix,
): string {
  const edge = (selector: string, offset: string) =>
    `${selector} { box-shadow: inset ${offset} 0 var(--vscode-focusBorder, #007fd4); }`;
  const top = `.${prefix}-border-top`;
  const bottom = `.${prefix}-border-bottom`;
  const left = `.${prefix}-border-left`;
  const right = `.${prefix}-border-right`;
  return [
    `${rowSelector} { transition: background 60ms; }`,
    `${rowSelector}[data-even="true"]  { background: var(--vscode-editor-background); }`,
    `${rowSelector}[data-even="false"] { background: var(--vscode-list-inactiveSelectionBackground, rgba(128,128,128,0.04)); }`,
    `${hoverSelector} { background: var(--vscode-list-hoverBackground); }`,
    `.${prefix}-selected { background: var(--vscode-editor-selectionBackground, rgba(38, 79, 120, 0.6)) !important; }`,
    `.${prefix}-anchor { outline: 2px solid var(--vscode-focusBorder, #007fd4); outline-offset: -2px; }`,
    edge(top, "0 2px"),
    edge(bottom, "0 -2px"),
    edge(left, "2px 0"),
    edge(right, "-2px 0"),
    edge(top + left, "2px 2px"),
    edge(top + right, "-2px 2px"),
    edge(bottom + left, "2px -2px"),
    edge(bottom + right, "-2px -2px"),
  ].join("\n");
}
