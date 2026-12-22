import type { SortingState } from "@tanstack/react-table";
import { fireEvent, render } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { compareExactNumericValues } from "../../src/shared/exactNumericComparison";
import { QueryModeTableGrid } from "../../src/webview/components/table/grid/QueryModeTableGrid";
import { QueryResultsGrid } from "../../src/webview/components/table/grid/QueryResultsGrid";
import type { QueryResult } from "../../src/webview/store";

vi.mock("../../src/webview/components/table/CellDisplay", () => ({
  CellDisplay: ({ value }: { value: unknown }) => <span>{String(value)}</span>,
}));

vi.mock("@tanstack/react-virtual", () => ({
  useVirtualizer: ({ count }: { count: number }) => ({
    getVirtualItems: () =>
      Array.from({ length: count }, (_, index) => ({
        index,
        key: index,
        start: index * 26,
        end: (index + 1) * 26,
      })),
    getTotalSize: () => count * 26,
    scrollToIndex: () => undefined,
  }),
}));

const decimalResult: QueryResult = {
  columns: ["amount"],
  columnMeta: [{ category: "decimal" }],
  rows: [{ __col_0: "10" }, { __col_0: "2" }],
  rowCount: 2,
  executionTimeMs: 1,
};

function QueryResultsGridHarness({ result }: { result: QueryResult }) {
  const [sorting, setSorting] = useState<SortingState>([]);
  const [columnOrder, setColumnOrder] = useState(["__col_0"]);
  const [columnSizing, setColumnSizing] = useState<Record<string, number>>({});

  return (
    <QueryResultsGrid
      result={result}
      columnOrder={columnOrder}
      onColumnOrderChange={setColumnOrder}
      sorting={sorting}
      onSortingChange={setSorting}
      columnSizing={columnSizing}
      onColumnSizingChange={setColumnSizing}
    />
  );
}

it("windows wide results and exposes the logical column count", () => {
  const columns = Array.from({ length: 40 }, (_, i) => `field${i}`);
  const { container } = render(
    <QueryResultsGridHarness result={{ ...decimalResult, columns }} />,
  );
  expect(container.querySelectorAll("tr[data-even] td").length).toBeLessThan(
    80,
  );
  expect(container.querySelector("table")?.getAttribute("aria-colcount")).toBe(
    "40",
  );
  const table = container.querySelector("table") as HTMLTableElement;
  const scroller = table.parentElement as HTMLDivElement;
  const lastCell = () =>
    container.querySelector('tr[data-even] td[aria-colindex="40"]');
  expect(lastCell()).toBeNull();
  scroller.scrollLeft = Number.parseFloat(table.style.width) - 300;
  // Outside act(): the window must move inside the scroll event itself,
  // before the browser can paint the empty gap.
  const actEnvironment = Reflect.get(globalThis, "IS_REACT_ACT_ENVIRONMENT");
  Reflect.set(globalThis, "IS_REACT_ACT_ENVIRONMENT", false);
  try {
    scroller.dispatchEvent(new Event("scroll"));
    expect(lastCell()).not.toBeNull();
  } finally {
    Reflect.set(globalThis, "IS_REACT_ACT_ENVIRONMENT", actEnvironment);
  }
});

function readRowValues(container: HTMLElement): string[] {
  return Array.from(
    container.querySelectorAll("tr[data-even]"),
    (row) => row.textContent?.trim() ?? "",
  );
}

it("names a total for a truncated result only when the driver counted it", () => {
  const show = (rowCount: number, rowCountKind?: "returned") => {
    const result = {
      ...decimalResult,
      rowCount,
      rowCountKind,
      truncated: true,
      truncatedAt: 2,
    };
    const { container, unmount } = render(
      <QueryModeTableGrid result={result} status="success" />,
    );
    const text = container.textContent ?? "";
    unmount();
    return text;
  };
  const count = (n: number) => n.toLocaleString();
  expect(show(12345, "returned")).toContain(
    `2 of ${count(12345)} rows returned (display truncated)`,
  );
  // A read stopped early: rowCount is only the rows received until then.
  const stopped = show(3);
  expect(stopped).toContain("2 rows (truncated — query returned more)");
  expect(stopped).not.toMatch(/2 of|3 rows/);
});

it("renders and switches script tabs with no duplicate top-level rows", () => {
  const { container, getByRole } = render(
    <QueryModeTableGrid
      status="success"
      result={{
        columns: [],
        columnMeta: [],
        rows: [],
        rowCount: 3,
        executionTimeMs: 1,
        resultSets: [
          { ...decimalResult, id: "first" },
          {
            id: "second",
            columns: ["name"],
            rows: [{ __col_0: "Ada" }],
            rowCount: 1,
          },
        ],
      }}
    />,
  );
  expect(readRowValues(container)).toEqual(["10", "2"]);
  fireEvent.click(getByRole("tab", { name: /Result 2/ }));
  expect(readRowValues(container)).toEqual(["Ada"]);
});

describe("Query Results exact numeric sorting", () => {
  it("sorts text case-insensitively and naturally when the grid detects alphanumeric values", () => {
    const values = [
      "item10",
      "item2",
      "A",
      "a",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "item3",
    ];
    const result: QueryResult = {
      ...decimalResult,
      columnMeta: [{ category: "text" }],
      rows: values.map((value) => ({ __col_0: value })),
      rowCount: values.length,
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "A",
      "a",
      "item2",
      "item3",
      "item10",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
    ]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "item10",
      "item3",
      "item2",
      "A",
      "a",
    ]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(values);
    fireEvent.click(header);
    expect(readRowValues(container).slice(0, 3)).toEqual(["A", "a", "item2"]);
  });

  it("keeps MISSING cells on their source row through the desc, asc, unsorted cycle", () => {
    const result: QueryResult = {
      ...decimalResult,
      columns: ["n", "attr"],
      columnMeta: [{ category: null }, { category: null }],
      rows: [
        { __col_0: 1, __col_1: "x" },
        { __col_0: 3 },
        { __col_0: 2, __col_1: "y" },
      ],
      missingCells: [{ rowIndex: 1, columnIndex: 1 }],
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;
    const missingRows = () =>
      Array.from(
        container.querySelectorAll('td[data-column-id="__col_1"]'),
        (cell) =>
          cell.getAttribute("title") ===
          "This item does not contain the attribute.",
      );

    expect(missingRows()).toEqual([false, true, false]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(["3undefined", "2y", "1x"]);
    expect(missingRows()).toEqual([true, false, false]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(["1x", "2y", "3undefined"]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(["1x", "3undefined", "2y"]);
    expect(missingRows()).toEqual([false, true, false]);
  });

  it("sorts exact decimal strings numerically in both directions", () => {
    const { container } = render(
      <QueryResultsGridHarness result={decimalResult} />,
    );
    const header = container.querySelector('th[data-column-id="__col_0"]');

    expect(header).not.toBeNull();
    fireEvent.click(header as HTMLTableCellElement);
    expect(readRowValues(container)).toEqual(["2", "10"]);

    fireEvent.click(header as HTMLTableCellElement);
    expect(readRowValues(container)).toEqual(["10", "2"]);
  });

  it("sorts malformed formatted values as text instead of tying them with numbers", () => {
    const values = ["$1,234,", "$1,234.00", "1.2.", "12"];
    const result: QueryResult = {
      ...decimalResult,
      rows: values.map((value) => ({ __col_0: value })),
      rowCount: values.length,
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;

    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "12",
      "$1,234.00",
      "$1,234,",
      "1.2.",
    ]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "1.2.",
      "$1,234,",
      "$1,234.00",
      "12",
    ]);
  });

  it("keeps large exact integer digits and compares their numeric order", () => {
    const result: QueryResult = {
      ...decimalResult,
      columns: ["value"],
      columnMeta: [{ category: "integer" }],
      rows: [
        { __col_0: "1234567890123456789" },
        { __col_0: "9007199254740993" },
      ],
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;

    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "9007199254740993",
      "1234567890123456789",
    ]);

    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "1234567890123456789",
      "9007199254740993",
    ]);
  });

  it("uses the shared numeric null/undefined order in both directions", () => {
    const result: QueryResult = {
      ...decimalResult,
      rows: [
        { __col_0: "10" },
        { __col_0: undefined },
        { __col_0: "2" },
        { __col_0: null },
      ],
      rowCount: 4,
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(["undefined", "null", "2", "10"]);
    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(["10", "2", "undefined", "null"]);
  });

  it("does not guess that numeric-looking text is a number without metadata", () => {
    const result: QueryResult = {
      ...decimalResult,
      columnMeta: [{ category: null }],
      rows: [{ __col_0: "2" }, { __col_0: "10" }],
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;

    fireEvent.click(header);
    expect(readRowValues(container)).toEqual(["10", "2"]);
  });

  it("sorts mixed SQLite integer and real values using exact numeric comparison", () => {
    const result: QueryResult = {
      ...decimalResult,
      columnMeta: [{ category: "decimal" }],
      rows: [{ __col_0: "9007199254740993" }, { __col_0: 9007199254740992 }],
    };
    const { container } = render(<QueryResultsGridHarness result={result} />);
    const header = container.querySelector(
      'th[data-column-id="__col_0"]',
    ) as HTMLTableCellElement;

    fireEvent.click(header);
    expect(readRowValues(container)).toEqual([
      "9007199254740992",
      "9007199254740993",
    ]);
  });

  it.each([
    ["-10", "-2", -1],
    ["1.25", "1.2500", 0],
    ["0.001", "0.01", -1],
    ["9e19", "100000000000000000000", -1],
    ["-2.5e2", "-249", -1],
    [9007199254740993n, "9007199254740992", 1],
    [Number.NEGATIVE_INFINITY, 0, -1],
    [0, Number.POSITIVE_INFINITY, -1],
    ["-Infinity", "-100000000000000000000", -1],
    ["NaN", "Infinity", 1],
    ["$1,234.56", "€1.234,56", 0],
    ["($1,234.56)", "-1234.56", 0],
    ["1 234,56 €", "1234.56", 0],
    ["5-", "-5", 0],
    ["2024-01-05", "-20240105", 1],
    ["v2", "2", 1],
    ["1-2", "-12", 1],
    ["$0.125", "0.125", 0],
    ["€0,1234", "0.1234", 0],
    ["$1,2345", "1.2345", 0],
    ["$1234,567", "1234.567", 0],
    ["$1,234", "1234", 0],
    ["€1.234.567", "1234567", 0],
  ])("compares exact numeric tokens %s and %s", (left, right, expected) => {
    expect(compareExactNumericValues(left, right)).toBe(expected);
  });
});
