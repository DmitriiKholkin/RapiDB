import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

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
  }),
}));

vi.mock("../../src/webview/components/MonacoEditor", async () => {
  const React = await import("react");
  const MonacoEditor = React.forwardRef(function MonacoEditor(
    props: {
      initialValue?: string;
      ariaLabel?: string;
      readOnly?: boolean;
      language?: string;
    },
    ref: React.ForwardedRef<{
      finishClipboard: () => undefined;
      selectAllKeepCursorEndScrollTop: () => void;
    }>,
  ) {
    const textAreaRef = React.useRef<HTMLTextAreaElement>(null);
    React.useImperativeHandle(ref, () => ({
      finishClipboard: () => undefined,
      selectAllKeepCursorEndScrollTop: () => textAreaRef.current?.focus(),
    }));
    return (
      <div>
        <div data-testid="monaco-language">{props.language ?? "sql"}</div>
        <textarea
          ref={textAreaRef}
          aria-label={props.ariaLabel ?? "SQL editor"}
          readOnly={props.readOnly}
          value={props.initialValue ?? ""}
          onChange={() => undefined}
        />
      </div>
    );
  });

  return { MonacoEditor };
});

import { TableGrid } from "../../src/webview/components/table/TableGrid";
import { clearPostedMessages, getPostedMessages } from "./testUtils";

let originalGetBoundingClientRect: typeof HTMLElement.prototype.getBoundingClientRect;

beforeEach(() => {
  originalGetBoundingClientRect = HTMLElement.prototype.getBoundingClientRect;
});

afterEach(() => {
  HTMLElement.prototype.getBoundingClientRect = originalGetBoundingClientRect;
  clearPostedMessages();
});

function dragResizeHandle(handle: HTMLElement, deltaX: number): void {
  const startX = 200;
  const endX = Math.max(0, startX + deltaX);
  fireEvent.mouseDown(handle, { clientX: startX, buttons: 1 });
  fireEvent.mouseMove(document, { clientX: endX, buttons: 1 });
  fireEvent.mouseUp(document, { clientX: endX, buttons: 0 });
}

describe("TableGrid query mode", () => {
  it("left-aligns numeric query results", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name"],
          columnMeta: [],
          rows: [{ __col_0: 123, __col_1: "Alice" }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const cells = screen.getAllByRole("cell");

    expect((cells[0] as HTMLElement).style.textAlign).toBe("left");
    expect((cells[1] as HTMLElement).style.textAlign).toBe("left");
    expect((cells[0] as HTMLElement).style.userSelect).toBe("none");
    expect((cells[1] as HTMLElement).style.userSelect).toBe("none");
  });

  it("opens the cell editor on double click", async () => {
    const user = userEvent.setup({ delay: null });

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id"],
          columnMeta: [],
          rows: [{ __col_0: 123 }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    await user.dblClick(screen.getByRole("cell"));

    expect(screen.getByLabelText("Cell value")).toBeDefined();
  });

  it("keeps structured-looking query results on the inline editor path", async () => {
    const user = userEvent.setup({ delay: null });

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["payload"],
          columnMeta: [{ category: "json" }],
          rows: [{ __col_0: '{"nested":{"ok":true}}' }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    await user.dblClick(screen.getByRole("cell"));

    expect(screen.getByLabelText("Cell value")).toBeDefined();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("opens single-line query text in a read-only plaintext preview", async () => {
    const user = userEvent.setup({ delay: null });

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["notes"],
          columnMeta: [{ category: "text" }],
          rows: [{ __col_0: "single line" }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    await user.dblClick(screen.getByRole("cell"));

    expect(screen.getByRole("dialog")).toBeTruthy();
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe("single line");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
  });

  it("marks line breaks in JSON query result cells", () => {
    const rawJson = '{\n  "name": "Alice",\n  "meta": { "active":  true }\n}';
    const expectedSingleLine = rawJson.replace(/\r\n|\r|\n/g, "↵");

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["payload"],
          columnMeta: [{ category: "json" }],
          rows: [{ __col_0: rawJson }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const cell = screen.getByRole("cell");
    const valueNode = cell.querySelector("span");

    expect(valueNode).toBeTruthy();
    expect((valueNode as HTMLSpanElement).style.whiteSpace).toBe("pre");
    expect(valueNode?.textContent).toBe(expectedSingleLine);
  });

  it("marks line breaks in XML-like query result cells without native type metadata", () => {
    const rawXml =
      '<root>\n  <item id="1">Alice</item>\n  <item id="2">Bob</item>\n</root>';
    const expectedSingleLine = rawXml.replace(/\r\n|\r|\n/g, "↵");

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["payload"],
          columnMeta: [{ category: "text" }],
          rows: [{ __col_0: rawXml }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const cell = screen.getByRole("cell");
    const valueNode = cell.querySelector("span");

    expect(valueNode).toBeTruthy();
    expect((valueNode as HTMLSpanElement).style.whiteSpace).toBe("pre");
    expect(valueNode?.textContent).toBe(expectedSingleLine);
  });

  it("opens multiline query text in a read-only plaintext preview", async () => {
    const user = userEvent.setup({ delay: null });
    const rawText = "first line\r\nsecond line";

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["notes"],
          columnMeta: [{ category: "text" }],
          rows: [{ __col_0: rawText }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    await user.dblClick(screen.getByRole("cell"));

    expect(screen.getByRole("dialog")).toBeTruthy();
    expect(screen.getByText("Cell data: notes")).toBeTruthy();
    expect(screen.getByTestId("monaco-language").textContent).toBe("plaintext");
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe(rawText.replace(/\r\n/g, "\n"));
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).readOnly,
    ).toBe(true);
  });

  it("opens the selected query text cell with F2", async () => {
    const user = userEvent.setup({ delay: null });
    const { container } = render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["notes"],
          columnMeta: [{ category: "text" }],
          rows: [{ __col_0: "single line" }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    fireEvent.mouseDown(screen.getByRole("cell"), { button: 0 });
    fireEvent.mouseUp(screen.getByRole("cell"));
    const scrollContainer = screen.getByRole("table").parentElement;
    if (!scrollContainer)
      throw new Error("Expected query grid scroll container");
    fireEvent.keyDown(scrollContainer, { key: "F2" });

    expect(screen.getByRole("dialog")).toBeTruthy();
    expect(
      (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
    ).toBe("single line");

    const dialog = screen.getByRole("dialog");
    expect(container.contains(dialog)).toBe(false);
    expect(dialog.parentElement?.parentElement).toBe(document.body);
    expect(dialog.parentElement?.style.position).toBe("fixed");
    expect(dialog.parentElement?.style.inset).toBe("0px");
    expect(dialog.parentElement?.style.padding).toBe("24px");
    expect(dialog.style.width).toBe("100%");
    expect(dialog.style.maxHeight).toBe("calc(100vh - 48px)");
    expect(
      screen.getByLabelText("Cell data").parentElement?.parentElement?.style
        .height,
    ).toBe("60vh");
    await waitFor(() => {
      expect(document.activeElement).toBe(screen.getByLabelText("Cell data"));
    });
    await user.tab();
    expect(document.activeElement).toBe(
      screen.getByRole("button", { name: "Close" }),
    );
    await user.tab();
    expect(document.activeElement).toBe(
      screen.getByRole("button", { name: "Close cell data" }),
    );
    await user.tab({ shift: true });
    expect(document.activeElement).toBe(
      screen.getByRole("button", { name: "Close" }),
    );
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(document.activeElement).toBe(scrollContainer);

    await user.keyboard("{F2}");
    await user.click(screen.getByRole("button", { name: "Close" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(document.activeElement).toBe(scrollContainer);

    await user.keyboard("{F2}");
    await user.click(screen.getByRole("button", { name: "Close cell data" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(document.activeElement).toBe(scrollContainer);
  });

  it("collapses and reopens a result column from the resize divider", async () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name"],
          columnMeta: [],
          rows: [{ __col_0: 1, __col_1: "Alice" }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const nameHeader = screen.getByText("name").closest("th");
    if (!(nameHeader instanceof HTMLTableCellElement)) {
      throw new Error("Expected name header cell to be rendered");
    }

    const resizeHandle = screen.getByRole("button", {
      name: "Resize name column",
    });

    dragResizeHandle(resizeHandle, -500);

    await waitFor(() => {
      expect(nameHeader.style.width).toBe("0px");
    });

    expect(screen.queryByText("Alice")).toBeNull();

    dragResizeHandle(resizeHandle, 320);

    await waitFor(() => {
      expect(Number.parseFloat(nameHeader.style.width)).toBeGreaterThan(0);
    });

    expect(screen.getByText("Alice")).toBeTruthy();
  });

  it("does not start a column drag when the user grabs the resize handle", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name", "email"],
          columnMeta: [],
          rows: [
            {
              __col_0: 1,
              __col_1: "Alice",
              __col_2: "alice@test.com",
            },
          ],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const table = screen.getByRole("table");
    const initialHeaders = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    ).map((th) => th.textContent);
    expect(initialHeaders).toEqual(["id", "name", "email"]);

    const resizeHandle = screen.getByRole("button", {
      name: "Resize name column",
    });

    fireEvent.mouseDown(resizeHandle, {
      clientX: 100,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: 110,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: 250,
      clientY: 14,
      buttons: 1,
    });

    expect(document.querySelector(".rapidb-column-drag-ghost")).toBeNull();

    fireEvent.mouseUp(document, { clientX: 250, clientY: 14, buttons: 0 });

    const finalHeaders = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    ).map((th) => th.textContent);
    expect(finalHeaders).toEqual(["id", "name", "email"]);
  });

  it("posts exportResults messages from result toolbar actions", async () => {
    const user = userEvent.setup({ delay: null });

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id"],
          columnMeta: [],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    await user.click(screen.getByRole("button", { name: "Export CSV" }));
    await user.click(screen.getByRole("button", { name: "Export JSON" }));

    expect(getPostedMessages()).toEqual([
      { type: "exportResultsCSV", payload: { columnOrder: ["__col_0"] } },
      { type: "exportResultsJSON", payload: { columnOrder: ["__col_0"] } },
    ]);
  });

  it("exports duplicate-name columns by position after sorting, dragging, and hiding", async () => {
    const user = userEvent.setup({ delay: null });
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["value", "value"],
          columnMeta: [{ category: "integer" }, { category: "text" }],
          rows: [
            { __col_0: 2, __col_1: "a" },
            { __col_0: 1, __col_1: "b" },
          ],
          rowCount: 2,
          executionTimeMs: 5,
        }}
      />,
    );
    await user.click(screen.getByRole("button", { name: "Export CSV" }));
    expect(getPostedMessages().at(-1)).toEqual({
      type: "exportResultsCSV",
      payload: { columnOrder: ["__col_0", "__col_1"] },
    });
    const headers = screen.getAllByRole("columnheader");
    fireEvent.click(headers[0]);
    await user.click(screen.getByRole("button", { name: "Export JSON" }));
    expect(getPostedMessages().at(-1)).toEqual({
      type: "exportResultsJSON",
      payload: {
        columnOrder: ["__col_0", "__col_1"],
        sort: [{ id: "__col_0", desc: true }],
      },
    });
    fireEvent.click(headers[1]);
    headers.forEach((header, i) => {
      header.getBoundingClientRect = () => ({
        x: i * 100,
        y: 0,
        width: 100,
        height: 28,
        left: i * 100,
        right: (i + 1) * 100,
        top: 0,
        bottom: 28,
        toJSON: () => {},
      });
    });
    fireEvent.mouseDown(headers[0], { clientX: 50, clientY: 14, buttons: 1 });
    fireEvent.mouseMove(document, { clientX: 60, clientY: 14, buttons: 1 });
    fireEvent.mouseMove(document, { clientX: 180, clientY: 14, buttons: 1 });
    fireEvent.mouseUp(document, { clientX: 180, buttons: 0 });
    expect(
      screen.getAllByRole("columnheader").map((h) => h.dataset.columnId),
    ).toEqual(["__col_1", "__col_0"]);
    await user.click(screen.getByRole("button", { name: "Export CSV" }));
    expect(getPostedMessages().at(-1)).toEqual({
      type: "exportResultsCSV",
      payload: {
        columnOrder: ["__col_1", "__col_0"],
        sort: [{ id: "__col_1", desc: false }],
      },
    });
    dragResizeHandle(
      screen.getAllByRole("button", { name: "Resize value column" })[1],
      -1000,
    );
    await user.click(screen.getByRole("button", { name: "Export JSON" }));
    expect(getPostedMessages().at(-1)).toEqual({
      type: "exportResultsJSON",
      payload: {
        columnOrder: ["__col_1"],
        sort: [{ id: "__col_1", desc: false }],
      },
    });
  });

  it.each([
    [
      true,
      2,
      "Result limited to 2 rows: a query without .limit(n) shows only its first documents. Add .limit(n) to the query to show more",
    ],
    [false, 2, "Increase RapiDB: Query Row Limit in settings to show more."],
    [
      false,
      10_000,
      "Result limited to 10,000 rows, the most the query editor shows. Narrow the query to see other rows.",
    ],
  ])("explains a returned-rows cut (default limit %s, cut at %i)", (defaultLimit, cutAt, advice) => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["_id"],
          columnMeta: [],
          rows: [{ __col_0: 1 }, { __col_0: 2 }],
          rowCount: 2,
          executionTimeMs: 1,
          truncated: true,
          truncatedAt: cutAt,
          ...(defaultLimit
            ? { truncatedAtDefaultLimit: true as const }
            : { rowCountKind: "returned" as const }),
        }}
      />,
    );

    const banner = screen.getByText(
      (_content, element) =>
        element?.tagName === "SPAN" &&
        (element.textContent ?? "").startsWith("Result limited to"),
    );
    expect(banner.textContent).toContain(advice);
  });

  it("shows export actions on the left, metrics on the right, and no refresh button", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id"],
          columnMeta: [],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const exportCsvButton = screen.getByRole("button", { name: "Export CSV" });
    const exportJsonButton = screen.getByRole("button", {
      name: "Export JSON",
    });
    const queryMetrics = screen.getByText("1 row");

    expect(screen.queryByRole("button", { name: "Refresh" })).toBeNull();

    const exportGroup = exportCsvButton.parentElement;
    const toolbar = exportGroup?.parentElement;

    expect(exportGroup).not.toBeNull();
    expect(toolbar).not.toBeNull();
    expect(exportGroup?.contains(exportCsvButton)).toBe(true);
    expect(exportGroup?.contains(exportJsonButton)).toBe(true);
    expect(toolbar?.firstElementChild).toBe(exportGroup);
    expect(toolbar?.lastElementChild).toBe(queryMetrics);
    expect(screen.getByText("5 ms")).toBeTruthy();
  });

  it("reorders columns by dragging header across another header", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name", "email"],
          columnMeta: [],
          rows: [{ __col_0: 1, __col_1: "Alice", __col_2: "alice@test.com" }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const table = screen.getByRole("table");
    const headers = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    );

    expect(headers.map((th) => th.textContent)).toEqual([
      "id",
      "name",
      "email",
    ]);

    const nameHeader = headers[1];
    const emailHeader = headers[2];

    nameHeader.getBoundingClientRect = vi.fn(() => ({
      x: 60,
      y: 0,
      width: 80,
      height: 28,
      left: 60,
      top: 0,
      right: 140,
      bottom: 28,
      toJSON: () => {},
    }));
    emailHeader.getBoundingClientRect = vi.fn(() => ({
      x: 140,
      y: 0,
      width: 120,
      height: 28,
      left: 140,
      top: 0,
      right: 260,
      bottom: 28,
      toJSON: () => {},
    }));

    const startX = 100;
    fireEvent.mouseDown(nameHeader, {
      clientX: startX,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: startX + 10,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, { clientX: 200, clientY: 14, buttons: 1 });
    fireEvent.mouseUp(document, { clientX: 200, buttons: 0 });

    const reorderedHeaders = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    );
    expect(reorderedHeaders.map((th) => th.textContent)).toEqual([
      "id",
      "email",
      "name",
    ]);
  });

  it("does not trigger sorting when a drag occurs", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name"],
          columnMeta: [],
          rows: [{ __col_0: 1, __col_1: "Alice" }],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const table = screen.getByRole("table");
    const nameHeader = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    ).find((th) => th.textContent === "name");

    expect(nameHeader).toBeTruthy();
    if (!nameHeader) return;

    nameHeader.getBoundingClientRect = vi.fn(() => ({
      x: 60,
      y: 0,
      width: 80,
      height: 28,
      left: 60,
      top: 0,
      right: 140,
      bottom: 28,
      toJSON: () => {},
    }));

    const startX = 100;
    fireEvent.mouseDown(nameHeader, {
      clientX: startX,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: startX + 10,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: startX + 30,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseUp(document, { clientX: startX + 30, buttons: 0 });

    const sortIcon = nameHeader?.querySelector(
      'svg, [data-testid="sort-icon"]',
    );
    expect(sortIcon).toBeNull();
  });

  it("allows sorting via simple click without drag", async () => {
    const user = userEvent.setup({ delay: null });

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name"],
          columnMeta: [],
          rows: [
            { __col_0: 1, __col_1: "Alice" },
            { __col_0: 2, __col_1: "Bob" },
          ],
          rowCount: 2,
          executionTimeMs: 5,
        }}
      />,
    );

    const nameHeader = screen.getByText("name").closest("th");
    expect(nameHeader).toBeTruthy();
    if (!nameHeader) return;

    await user.click(nameHeader);

    const table = screen.getByRole("table");
    const cells = Array.from(table.querySelectorAll("tbody td"));
    const nameCells = cells.filter((_, i) => i % 2 === 1);
    const names = nameCells.map((td) => td.textContent);

    expect(names).toEqual(["Alice", "Bob"]);
  });

  it("still sorts on a click that follows a completed drag", async () => {
    const user = userEvent.setup({ delay: null });

    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name"],
          columnMeta: [],
          rows: [
            { __col_0: 1, __col_1: "Charlie" },
            { __col_0: 2, __col_1: "Alice" },
            { __col_0: 3, __col_1: "Bob" },
          ],
          rowCount: 3,
          executionTimeMs: 5,
        }}
      />,
    );

    const table = screen.getByRole("table");
    const nameHeader = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    ).find((th) => th.textContent === "name");
    const idHeader = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    ).find((th) => th.textContent === "id");
    expect(nameHeader).toBeTruthy();
    expect(idHeader).toBeTruthy();
    if (!nameHeader || !idHeader) return;

    (nameHeader as HTMLElement).getBoundingClientRect = vi.fn(() => ({
      x: 0,
      y: 0,
      width: 50,
      height: 28,
      left: 0,
      top: 0,
      right: 50,
      bottom: 28,
      toJSON: () => ({}),
    }));
    (idHeader as HTMLElement).getBoundingClientRect = vi.fn(() => ({
      x: 50,
      y: 0,
      width: 50,
      height: 28,
      left: 50,
      top: 0,
      right: 100,
      bottom: 28,
      toJSON: () => ({}),
    }));

    fireEvent.mouseDown(nameHeader, {
      clientX: 25,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: 90,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseUp(document, { clientX: 90, clientY: 14, buttons: 0 });

    const newNameHeader = Array.from(
      table.querySelectorAll("thead tr:first-child th"),
    ).find((th) => th.textContent === "name");
    expect(newNameHeader).toBeTruthy();
    if (!newNameHeader) return;
    await user.click(newNameHeader);

    const cells = Array.from(table.querySelectorAll("tbody td"));
    const nameCells = cells.filter((_, i) => i % 2 === 1);
    const names = nameCells.map((td) => td.textContent);
    expect(names).toEqual(["Alice", "Bob", "Charlie"]);
  });

  it("does not flicker when dragging a column across a wider neighbor (center-line hysteresis)", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name", "email"],
          columnMeta: [],
          rows: [
            {
              __col_0: 1,
              __col_1: "Alice",
              __col_2: "alice@test.com",
            },
          ],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const table = screen.getByRole("table");
    const widths: Record<string, number> = {
      __col_0: 40,
      __col_1: 40,
      __col_2: 200,
    };

    HTMLElement.prototype.getBoundingClientRect = vi.fn(function (
      this: HTMLElement,
    ) {
      const id = this.getAttribute("data-column-id") ?? "";
      const order = Array.from(
        table.querySelectorAll("thead tr:first-child th"),
      ).map((th) => th.getAttribute("data-column-id") ?? "");
      const indexInOrder = order.indexOf(id);
      if (indexInOrder === -1) {
        return {
          x: 0,
          y: 0,
          width: 0,
          height: 28,
          left: 0,
          top: 0,
          right: 0,
          bottom: 28,
          toJSON: () => ({}),
        };
      }
      let cursor = 0;
      for (let i = 0; i < indexInOrder; i++) {
        cursor += widths[order[i]] ?? 100;
      }
      const w = widths[id] ?? 100;
      return {
        x: cursor,
        y: 0,
        width: w,
        height: 28,
        left: cursor,
        top: 0,
        right: cursor + w,
        bottom: 28,
        toJSON: () => ({}),
      };
    });

    function getOrderedHeaders(): HTMLElement[] {
      return Array.from(
        table.querySelectorAll("thead tr:first-child th"),
      ) as HTMLElement[];
    }

    expect(getOrderedHeaders().map((th) => th.textContent)).toEqual([
      "id",
      "name",
      "email",
    ]);

    const nameHeader = getOrderedHeaders()[1];
    fireEvent.mouseDown(nameHeader, {
      clientX: 60,
      clientY: 14,
      buttons: 1,
    });

    fireEvent.mouseMove(document, {
      clientX: 100,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: 140,
      clientY: 14,
      buttons: 1,
    });
    let after = getOrderedHeaders().map((th) => th.textContent);
    expect(after).toEqual(["id", "name", "email"]);

    fireEvent.mouseMove(document, {
      clientX: 220,
      clientY: 14,
      buttons: 1,
    });
    after = getOrderedHeaders().map((th) => th.textContent);
    expect(after).toEqual(["id", "email", "name"]);

    fireEvent.mouseMove(document, {
      clientX: 240,
      clientY: 14,
      buttons: 1,
    });
    fireEvent.mouseMove(document, {
      clientX: 260,
      clientY: 14,
      buttons: 1,
    });
    after = getOrderedHeaders().map((th) => th.textContent);
    expect(after).toEqual(["id", "email", "name"]);

    fireEvent.mouseUp(document, { clientX: 260, buttons: 0 });
  });

  it("reverses a previous swap when the cursor crosses the center back", () => {
    render(
      <TableGrid
        mode="query"
        status="success"
        result={{
          columns: ["id", "name", "email"],
          columnMeta: [],
          rows: [
            {
              __col_0: 1,
              __col_1: "Alice",
              __col_2: "alice@test.com",
            },
          ],
          rowCount: 1,
          executionTimeMs: 5,
        }}
      />,
    );

    const table = screen.getByRole("table");
    const widths: Record<string, number> = {
      __col_0: 40,
      __col_1: 40,
      __col_2: 200,
    };

    HTMLElement.prototype.getBoundingClientRect = vi.fn(function (
      this: HTMLElement,
    ) {
      const id = this.getAttribute("data-column-id") ?? "";
      const order = Array.from(
        table.querySelectorAll("thead tr:first-child th"),
      ).map((th) => th.getAttribute("data-column-id") ?? "");
      const indexInOrder = order.indexOf(id);
      if (indexInOrder === -1) {
        return {
          x: 0,
          y: 0,
          width: 0,
          height: 28,
          left: 0,
          top: 0,
          right: 0,
          bottom: 28,
          toJSON: () => ({}),
        };
      }
      let cursor = 0;
      for (let i = 0; i < indexInOrder; i++) {
        cursor += widths[order[i]] ?? 100;
      }
      const w = widths[id] ?? 100;
      return {
        x: cursor,
        y: 0,
        width: w,
        height: 28,
        left: cursor,
        top: 0,
        right: cursor + w,
        bottom: 28,
        toJSON: () => ({}),
      };
    });

    function getOrderedHeaders(): HTMLElement[] {
      return Array.from(
        table.querySelectorAll("thead tr:first-child th"),
      ) as HTMLElement[];
    }

    const nameHeader = getOrderedHeaders()[1];
    fireEvent.mouseDown(nameHeader, {
      clientX: 60,
      clientY: 14,
      buttons: 1,
    });

    fireEvent.mouseMove(document, {
      clientX: 220,
      clientY: 14,
      buttons: 1,
    });
    let after = getOrderedHeaders().map((th) => th.textContent);
    expect(after).toEqual(["id", "email", "name"]);

    fireEvent.mouseMove(document, {
      clientX: 50,
      clientY: 14,
      buttons: 1,
    });
    after = getOrderedHeaders().map((th) => th.textContent);
    expect(after).toEqual(["id", "name", "email"]);

    fireEvent.mouseUp(document, { clientX: 50, buttons: 0 });
  });
});
