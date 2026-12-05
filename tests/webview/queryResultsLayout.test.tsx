import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { QueryModeTableGrid } from "../../src/webview/components/table/grid/QueryModeTableGrid";
import { QUERY_RESULTS_MIN_HEIGHT } from "../../src/webview/utils/layout";

// In a short results panel (the editor above, VS Code's bottom panel open)
// the response metadata of Elasticsearch or DynamoDB took all the height and
// the grid got none, so no row was shown. The grid keeps a minimum height and
// everything above it shrinks (and scrolls) first.
describe("query results layout in a short panel", () => {
  it.each([
    undefined,
    "A statement failed",
  ])("keeps the controls and grid visible while notices scroll (error: %s)", (error) => {
    const set = {
      id: "result-1",
      columns: ["_id"],
      rows: [{ __col_0: "1" }],
      rowCount: 1,
    };
    render(
      <QueryModeTableGrid
        status="success"
        result={{
          ...set,
          columnMeta: [],
          rowCountKind: "returned",
          executionTimeMs: 1,
          responseMetadata: [{ took: 1, timed_out: false }],
          error,
          warnings: ["A query warning"],
          resultSetsTruncated: true,
          truncated: true,
          resultSets: [set, { ...set, id: "result-2" }],
        }}
      />,
    );
    const grid = screen
      .getByRole("table")
      .closest<HTMLElement>('[style*="min-height"]');
    expect(grid?.style.minHeight).toBe(`${QUERY_RESULTS_MIN_HEIGHT}px`);
    const controls = grid?.previousElementSibling as HTMLElement;
    const notices = controls.previousElementSibling as HTMLElement;
    expect(notices.style.flexShrink).toBe("1");
    expect(notices.style.minHeight).toBe(error ? "24px" : "0px");
    expect(notices.style.overflow).toBe("auto");
    expect(notices.tabIndex).toBe(0);
    expect(controls.style.flexShrink).toBe("0");
    expect(controls).toBe(grid?.previousElementSibling);
    expect(
      controls.contains(screen.getByRole("button", { name: "Export CSV" })),
    ).toBe(true);
    const tabs = screen.getByRole("tablist");
    expect(tabs.parentElement).toBe(grid?.parentElement);
    expect(tabs.style.flexShrink).toBe("0");
    expect(tabs.nextElementSibling).toBe(notices);
    for (const item of [
      screen.getByLabelText("Response metadata"),
      screen.getByText(/Some result sets were omitted/),
      screen.getByText(/Result limited to/),
      error ? screen.getByRole("alert") : screen.getByText(/A query warning/),
    ]) {
      expect(notices.contains(item)).toBe(true);
    }
  });
});
