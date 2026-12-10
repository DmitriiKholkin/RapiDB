import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { afterEach, expect, vi } from "vitest";
import type {
  ColumnTypeMeta,
  MongoValueTypeHint,
} from "../../src/shared/tableTypes";
import { TableView } from "../../src/webview/components/TableView";
import {
  clearPostedMessages as clearRawPostedMessages,
  dispatchIncomingMessage as dispatchRawIncomingMessage,
  getPostedMessages,
  getLastPostedMessage as getRawLastPostedMessage,
  type PostedMessage,
} from "./testUtils";

let activeTableMutationOperationId: string | undefined;
function captureTableMutationOperationId(): void {
  const payload = getPostedMessages()
    .reverse()
    .find(({ type }) =>
      [
        "applyChanges",
        "insertRow",
        "deleteRows",
        "confirmMutationPreview",
        "cancelMutationPreview",
      ].includes(type),
    )?.payload;
  if (
    payload &&
    typeof payload === "object" &&
    "operationId" in payload &&
    typeof payload.operationId === "string"
  ) {
    expect(payload.operationId).toMatch(/^table-mutation:[^:]+:\d+$/);
    activeTableMutationOperationId = payload.operationId;
  }
}
export function clearPostedMessages(): void {
  captureTableMutationOperationId();
  clearRawPostedMessages();
}
export function getLastPostedMessage(): PostedMessage | undefined {
  const message = getRawLastPostedMessage();
  captureTableMutationOperationId();
  if (
    !message?.payload ||
    typeof message.payload !== "object" ||
    ![
      "applyChanges",
      "insertRow",
      "deleteRows",
      "confirmMutationPreview",
      "cancelMutationPreview",
    ].includes(message.type)
  ) {
    return message;
  }
  const { operationId: _operationId, ...payload } = message.payload as Record<
    string,
    unknown
  >;
  return { ...message, payload };
}
export function dispatchIncomingMessage<TPayload>(
  type: string,
  payload?: TPayload,
): void {
  captureTableMutationOperationId();
  const mutationResponseTypes = new Set([
    "tableMutationPreview",
    "applyResult",
    "insertResult",
    "deleteResult",
  ]);
  if (
    mutationResponseTypes.has(type) &&
    payload &&
    typeof payload === "object" &&
    activeTableMutationOperationId
  ) {
    dispatchRawIncomingMessage(type, {
      ...payload,
      operationId: activeTableMutationOperationId,
    });
    return;
  }
  dispatchRawIncomingMessage(type, payload);
}
export const columns: ColumnTypeMeta[] = [
  {
    name: "id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    isForeignKey: false,
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "name",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
];
export const rows = [
  { id: 1, name: "Alice" },
  { id: 2, name: "Bob" },
];
export const structuredColumns: ColumnTypeMeta[] = [
  {
    name: "id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    isForeignKey: false,
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "payload",
    type: "JSON",
    nativeType: "JSON",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "json",
    filterable: true,
    filterOperators: ["eq", "like", "is_null", "is_not_null"],
    valueSemantics: "plain",
  },
  {
    name: "tags",
    type: "TEXT[]",
    nativeType: "TEXT[]",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "array",
    filterable: true,
    filterOperators: ["eq", "like", "is_null", "is_not_null"],
    valueSemantics: "plain",
  },
  {
    name: "xml_doc",
    type: "XML",
    nativeType: "XML",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like", "is_null", "is_not_null"],
    valueSemantics: "plain",
  },
];
export const structuredRows = [
  {
    id: 1,
    payload: '{"name":"Alice","meta":{"active":true}}',
    tags: '["alpha","beta"]',
    xml_doc: '<root><item id="1">Alice</item></root>',
  },
];
export const fkColumns: ColumnTypeMeta[] = [
  {
    name: "id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    primaryKeyRole: "partition",
    isForeignKey: false,
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "role_id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: true,
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
];
export const fkRows = [{ id: 1, role_id: 10 }];
export const compositeKeyColumns: ColumnTypeMeta[] = [
  {
    name: "tenant_id",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    primaryKeyRole: "partition",
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
  {
    name: "user_id",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 2,
    primaryKeyRole: "sort",
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
];
export const noPkColumns: ColumnTypeMeta[] = [
  {
    name: "code",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
  {
    name: "name",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
];
export const noPkRows = [
  { code: "A-1", name: "Alice" },
  { code: "B-2", name: "Bob" },
];
export const autoIncrementColumns: ColumnTypeMeta[] = [
  {
    name: "seq",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    identityGeneration: "auto_increment",
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "label",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
];
export const autoIncrementRows = [{ seq: 10, label: "First" }];
export const operatorVisibilityColumns: ColumnTypeMeta[] = [
  {
    name: "tags",
    type: "TEXT[]",
    nativeType: "TEXT[]",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "in", "is_null", "is_not_null"],
    valueSemantics: "plain",
  },
  {
    name: "title",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
  {
    name: "geom",
    type: "GEOMETRY",
    nativeType: "GEOMETRY",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "json",
    filterable: false,
    filterOperators: ["is_null", "is_not_null"],
    valueSemantics: "plain",
  },
];
export const redisKeyColumns: ColumnTypeMeta[] = [
  {
    name: "key",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
  {
    name: "value",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
];
export function lastFetchPayload(): {
  fetchId?: number;
  page?: number;
  pageSize?: number;
  filters?: unknown;
  sort?: unknown;
} {
  const payload = postedMessagesOfType("fetchPage").at(-1)?.payload;
  if (!payload || typeof payload !== "object") {
    throw new Error("Expected a fetchPage payload to be posted");
  }

  return payload as {
    fetchId?: number;
    page?: number;
    pageSize?: number;
    filters?: unknown;
    sort?: unknown;
  };
}
export function postedMessagesOfType(type: string) {
  return getPostedMessages().filter((message) => message.type === type);
}
export function renderTableView(overrides?: {
  mongoRowIdentity?: boolean;
  connectionReadOnly?: boolean;
  defaultPageSize?: number;
  isView?: boolean;
  table?: string;
  displayTableName?: string;
  strictMode?: boolean;
}) {
  return render(
    <TableView
      connectionId="conn-1"
      database="main"
      schema="public"
      connectionReadOnly={overrides?.connectionReadOnly}
      mongoRowIdentity={overrides?.mongoRowIdentity}
      defaultPageSize={overrides?.defaultPageSize}
      isView={overrides?.isView}
      table={overrides?.table ?? "users"}
      displayTableName={overrides?.displayTableName}
    />,
    { reactStrictMode: overrides?.strictMode },
  );
}
export function dragResizeHandle(handle: HTMLElement, deltaX: number): void {
  const startX = 200;
  const endX = Math.max(0, startX + deltaX);
  fireEvent.mouseDown(handle, { clientX: startX, buttons: 1 });
  fireEvent.mouseMove(document, { clientX: endX, buttons: 1 });
  fireEvent.mouseUp(document, { clientX: endX, buttons: 0 });
}
export async function initializeCommittedTableData(overrides?: {
  columnDefs?: ColumnTypeMeta[];
  primaryKeyColumns?: string[];
  dataRows?: readonly Record<string, unknown>[];
  rowUpdateBlockReasons?: Array<string | null>;
  noSqlDeleteBackend?: "dynamodb" | "redis" | "mongodb";
  mongoIdTypes?: Array<"objectId" | "string" | null | undefined> | null;
  mongoRowMutationBlockReason?: string;
  rowValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  renderOverrides?: {
    mongoRowIdentity?: boolean;
    connectionReadOnly?: boolean;
    defaultPageSize?: number;
    isView?: boolean;
    table?: string;
    strictMode?: boolean;
  };
  totalCount?: number;
}) {
  const view = renderTableView(overrides?.renderOverrides);

  const columnDefs = overrides?.columnDefs ?? columns;
  const primaryKeyColumns = overrides?.primaryKeyColumns ?? ["id"];

  dispatchIncomingMessage("tableInit", {
    columns: columnDefs,
    primaryKeyColumns,
    noSqlDeleteBackend: overrides?.noSqlDeleteBackend,
  });

  await waitFor(() => {
    expect(getLastPostedMessage()).toEqual({
      type: "fetchPage",
      payload: expect.objectContaining({
        page: 1,
        pageSize: 25,
        filters: [],
        sort: null,
      }),
    });
  });

  const initialFetch = lastFetchPayload();
  const committedRows = overrides?.dataRows ?? rows;
  const committedCount = overrides?.totalCount ?? committedRows.length;

  await act(async () => {
    dispatchIncomingMessage("tableData", {
      fetchId: initialFetch.fetchId,
      rows: committedRows,
      rowUpdateBlockReasons: overrides?.rowUpdateBlockReasons,
      totalCount: committedCount,
      ...(overrides?.mongoRowMutationBlockReason
        ? { mongoRowMutationBlockReason: overrides.mongoRowMutationBlockReason }
        : {}),
      ...(overrides?.rowValueTypes
        ? { rowValueTypes: overrides.rowValueTypes }
        : {}),
      ...(overrides && Object.hasOwn(overrides, "mongoIdTypes")
        ? { mongoIdTypes: overrides.mongoIdTypes }
        : {}),
    });
  });

  await waitFor(() => {
    expect(screen.getByRole("table")).toBeTruthy();
  });
  return view;
}
export function getBodyCell(
  columnName: string,
  rowIndex = 0,
): HTMLTableCellElement {
  const tableEl = screen.getByRole("table");
  const headerCells = Array.from(
    tableEl.querySelectorAll("thead tr:first-child th"),
  );
  const columnIndex = headerCells.findIndex((cell) =>
    (cell.textContent ?? "").includes(columnName),
  );

  if (columnIndex < 0) {
    throw new Error(`Expected ${columnName} column header`);
  }

  const bodyRows = Array.from(tableEl.querySelectorAll("tbody tr"));
  const targetCell = bodyRows[rowIndex]?.querySelectorAll("td")[columnIndex];
  if (!(targetCell instanceof HTMLTableCellElement)) {
    throw new Error(`Expected ${columnName} body cell`);
  }

  return targetCell;
}
export function getHeaderCell(columnId: string): HTMLElement {
  return screen
    .getByRole("table")
    .querySelector(
      `thead tr:first-child th[data-column-id="${columnId}"]`,
    ) as HTMLElement;
}
export function getHeaderColumnIds(): string[] {
  return Array.from(
    screen
      .getByRole("table")
      .querySelectorAll("thead tr:first-child th[data-column-id]"),
  ).map((header) => header.getAttribute("data-column-id") ?? "");
}
export function getDataHeaderOrder(): string[] {
  return getHeaderColumnIds().filter((id) => id !== "__sel");
}
export function dragHeaderToStart(
  columnId: string,
  firstColumnId: string,
): void {
  const rect = (left: number) =>
    ({
      x: left,
      y: 0,
      left,
      top: 0,
      right: left + 100,
      bottom: 28,
      width: 100,
      height: 28,
      toJSON: () => ({}),
    }) as DOMRect;
  getHeaderCell(firstColumnId).getBoundingClientRect = () => rect(0);
  getHeaderCell(columnId).getBoundingClientRect = () => rect(100);
  fireEvent.mouseDown(getHeaderCell(columnId), {
    button: 0,
    clientX: 150,
    clientY: 14,
  });
  fireEvent.mouseMove(document, { clientX: 140, clientY: 14 });
  fireEvent.mouseMove(document, { clientX: 20, clientY: 14 });
  fireEvent.mouseUp(document, { clientX: 20, clientY: 14 });
}

afterEach(() => {
  vi.useRealTimers();
  clearPostedMessages();
});
