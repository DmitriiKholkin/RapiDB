import { create } from "zustand";
import type { DbObjectKind } from "../../shared/dbObjectKinds";
import { QUERY_LIMIT_POLICY } from "../../shared/safetyContracts";
import type {
  QueryColumnMeta,
  QueryMissingCell,
} from "../../shared/tableTypes";
import type {
  QueryEditorPresentation,
  QueryOperationIdentity,
  QueryResultCounts,
  QueryResultSet,
} from "../../shared/webviewContracts";

export interface QueryResult extends QueryResultCounts {
  operationId?: string;
  connectionId?: string;
  requestToken?: number;
  columns: string[];
  columnMeta: QueryColumnMeta[];
  rows: Record<string, unknown>[];
  resultSets?: QueryResultSet[];
  resultSetsTruncated?: boolean;
  responseMetadata?: Record<string, unknown>[];
  missingCells?: QueryMissingCell[];
  executionTimeMs: number;
  warnings?: string[];
  error?: string;
  cancelledRead?: true;
  /** With `error`: the statement of the script that failed. */
  failedStatement?: { number: number; of: number };
  /** With `error`: all statements ran, but the closing COMMIT failed. */
  closingCommitFailed?: true;
  /** With `error`: all statements ran, but the closing savepoint release failed. */
  closingReleaseFailed?: true;
  /** With `error`: what the script's earlier statements did, in RapiDB's words. */
  writeReport?: { status: "partial" | "failed" | "unknown"; summary: string };
  /** With `error`: the database rolled back everything the script did. */
  batchRolledBack?: boolean;

  truncated?: boolean;
  truncatedBySize?: boolean;

  truncatedAt?: number;
}

export function hasQueryResultDetails(result: QueryResult): boolean {
  return (
    result.columns.length > 0 ||
    (result.resultSets?.length ?? 0) > 0 ||
    (result.rowCountKind === "returned" &&
      (result.affectedRows !== undefined ||
        result.affectedRowsUnknown === true ||
        (result.responseMetadata?.length ?? 0) > 0))
  );
}

export type QueryStatus = "idle" | "running" | "success" | "error";

export interface QueryState {
  status: QueryStatus;
  result: QueryResult | null;
  activeOperation: QueryOperationIdentity | null;
  setRunning: (operation: QueryOperationIdentity) => void;
  setResult: (result: QueryResult) => void;
  setError: (error: string, outcome?: QueryErrorOutcome) => void;
  reset: () => void;
}

export type QueryErrorOutcome = Pick<
  QueryResult,
  | "cancelledRead"
  | "failedStatement"
  | "closingCommitFailed"
  | "closingReleaseFailed"
  | "writeReport"
  | "batchRolledBack"
>;

/** The valid outcome fields of an untrusted query reply. */
export function readQueryErrorOutcome(payload: unknown): QueryErrorOutcome {
  if (typeof payload !== "object" || payload === null) return {};
  const {
    cancelledRead,
    failedStatement,
    closingCommitFailed,
    closingReleaseFailed,
    writeReport,
    batchRolledBack,
  } = payload as Record<string, unknown>;
  const outcome: QueryErrorOutcome = {};
  if (cancelledRead === true) outcome.cancelledRead = true;
  if (batchRolledBack === true) outcome.batchRolledBack = true;
  if (closingCommitFailed === true) {
    outcome.closingCommitFailed = true;
  } else if (closingReleaseFailed === true) {
    outcome.closingReleaseFailed = true;
  } else if (typeof failedStatement === "object" && failedStatement !== null) {
    const { number, of } = failedStatement as Record<string, unknown>;
    if (
      Number.isSafeInteger(number) &&
      Number.isSafeInteger(of) &&
      (number as number) >= 1 &&
      (number as number) <= (of as number)
    ) {
      outcome.failedStatement = { number: number as number, of: of as number };
    }
  }
  if (typeof writeReport === "object" && writeReport !== null) {
    const { status, summary } = writeReport as Record<string, unknown>;
    if (
      (status === "partial" || status === "failed" || status === "unknown") &&
      typeof summary === "string"
    ) {
      outcome.writeReport = { status, summary };
    }
  }
  return outcome;
}

const WEBVIEW_QUERY_RESULT_HARD_CAP = QUERY_LIMIT_POLICY.hardCap;

function normalizeQueryResult(result: QueryResult): QueryResult {
  const columnMeta = Array.isArray(result.columnMeta) ? result.columnMeta : [];
  const rows = Array.isArray(result.rows) ? result.rows : [];
  let remainingRows = WEBVIEW_QUERY_RESULT_HARD_CAP;
  const resultSets = result.resultSets?.map((resultSet) => {
    const setRows = Array.isArray(resultSet.rows) ? resultSet.rows : [];
    const cappedRows = setRows.slice(0, remainingRows);
    remainingRows = Math.max(0, remainingRows - cappedRows.length);
    const setTruncated =
      resultSet.truncated === true || cappedRows.length < setRows.length;
    return {
      ...resultSet,
      rows: cappedRows,
      rowCount:
        cappedRows.length < setRows.length
          ? Math.max(resultSet.rowCount, setRows.length)
          : resultSet.rowCount,
      truncated: setTruncated,
      ...(setTruncated ? { truncatedAt: cappedRows.length } : {}),
    };
  });
  const rowCount =
    Number.isFinite(result.rowCount) && result.rowCount >= 0
      ? result.rowCount
      : rows.length;
  const rowsExceedHardCap = rows.length > WEBVIEW_QUERY_RESULT_HARD_CAP;

  const resultSetsChanged = resultSets?.some(
    (resultSet, index) => resultSet !== result.resultSets?.[index],
  );
  if (
    !rowsExceedHardCap &&
    !resultSetsChanged &&
    columnMeta === result.columnMeta &&
    !("failedStatement" in result) &&
    !("closingCommitFailed" in result) &&
    !("closingReleaseFailed" in result) &&
    !("writeReport" in result) &&
    !("batchRolledBack" in result)
  ) {
    return result;
  }

  const cappedRows = rowsExceedHardCap
    ? rows.slice(0, WEBVIEW_QUERY_RESULT_HARD_CAP)
    : rows;
  const normalizedTruncated = result.truncated || rowsExceedHardCap;
  const {
    cancelledRead,
    failedStatement,
    closingCommitFailed,
    closingReleaseFailed,
    writeReport,
    batchRolledBack,
    ...data
  } = result;
  const normalized: QueryResult = {
    ...data,
    ...readQueryErrorOutcome({
      cancelledRead,
      failedStatement,
      closingCommitFailed,
      closingReleaseFailed,
      writeReport,
      batchRolledBack,
    }),
    columnMeta,
    ...(resultSets ? { resultSets } : {}),
    rows: cappedRows,
    rowCount: rowsExceedHardCap ? Math.max(rowCount, rows.length) : rowCount,
    truncated: normalizedTruncated,
  };

  if (normalizedTruncated) {
    normalized.truncatedAt = cappedRows.length;
  }

  return normalized;
}

export interface ConnectionEntry {
  id: string;
  name: string;
  type: string;
  database?: string;
  duplicateName?: boolean;
  targetSessionKey?: string | null;
  editorPresentation?: QueryEditorPresentation;
}

export interface ConnectionState {
  connections: ConnectionEntry[];
  activeConnectionId: string;
  setConnections: (conns: ConnectionEntry[]) => void;
  setActiveConnection: (id: string) => void;
}

export interface SchemaColumn {
  name: string;
  type: string;
}

export interface SchemaObject {
  database: string;
  schema: string;
  object: string;
  type?: DbObjectKind;
  columns: SchemaColumn[];
}

export interface SchemaState {
  schemaByConnection: Record<string, SchemaObject[]>;
  setSchema: (connectionId: string, schema: SchemaObject[]) => void;
  getSchema: (connectionId: string) => SchemaObject[];
}

export const useQueryStore = create<QueryState>((set) => ({
  status: "idle",
  result: null,
  activeOperation: null,
  setRunning: (operation) =>
    set({ status: "running", result: null, activeOperation: operation }),
  setResult: (result) =>
    set({ status: "success", result: normalizeQueryResult(result) }),
  setError: (error, outcome) =>
    set({
      status: "error",
      result: {
        columns: [],
        columnMeta: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
        error,
        ...outcome,
      },
    }),
  reset: () => set({ status: "idle", result: null, activeOperation: null }),
}));

export const useConnectionStore = create<ConnectionState>((set) => ({
  connections: [],
  activeConnectionId: "",
  setConnections: (connections) => set({ connections }),
  setActiveConnection: (id) => set({ activeConnectionId: id }),
}));

export const useSchemaStore = create<SchemaState>((set, get) => ({
  schemaByConnection: {},
  setSchema: (connectionId, schema) =>
    set((s) => ({
      schemaByConnection: { ...s.schemaByConnection, [connectionId]: schema },
    })),
  getSchema: (connectionId) => get().schemaByConnection[connectionId] ?? [],
}));
