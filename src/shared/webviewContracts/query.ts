import type { ConnectionType } from "../connectionTypes";
import {
  type QueryDatabaseFields,
  queryDatabaseFields,
  readQueryDatabaseScope,
} from "../queryDatabaseTarget";
import type { QueryColumnMeta } from "../tableTypes";
import type { PanelRetentionState, WebviewMessageEnvelope } from "./shared";
import {
  isRecord,
  parseEnvelope,
  parseEnvelopeQueryPayload,
  parseOptionalPayloadRecord,
  parseRequiredPayloadRecord,
  readConnectionType,
  readOneOf,
  readOptionalBoolean,
  readOptionalNumber,
  readOptionalString,
  readRequiredString,
} from "./shared";
import {
  type ClipboardReadPayload,
  type ClipboardWritePayload,
  parseClipboardWritePayload,
  readClipboardRequest,
} from "./table";

export type QueryEditorLanguage = "sql" | "javascript" | "plaintext" | "json";

export type QueryEditorMode = "sql" | "text";

export type QueryEditorSqlDialect =
  | "postgresql"
  | "mysql"
  | "transactsql"
  | "sqlite"
  | "plsql"
  | "sql";

export interface QueryEditorPresentation {
  queryMode?: QueryEditorMode;
  formatOnOpen?: boolean;
  editorLanguage?: QueryEditorLanguage;
  sqlDialect?: QueryEditorSqlDialect;
  allowFormatting?: boolean;
}

export interface QueryTargetBinding {
  connectionId: string;
  sessionKey: string | null;
}

export interface QueryTargetChangeResult {
  requestId: string;
  accepted: boolean;
  binding: QueryTargetBinding;
}

function readQuerySessionKey(value: unknown): string | undefined {
  return typeof value === "string" && /^[0-9a-f]{64}$/.test(value)
    ? value
    : undefined;
}

export function parseQueryTargetBinding(
  value: unknown,
): QueryTargetBinding | undefined {
  if (!isRecord(value)) return undefined;
  const connectionId = readRequiredString(value, "connectionId");
  const sessionKey =
    value.sessionKey === null ? null : readQuerySessionKey(value.sessionKey);
  return connectionId && sessionKey !== undefined
    ? { connectionId, sessionKey }
    : undefined;
}

export function parseQueryTargetChangeResult(
  input: unknown,
): QueryTargetChangeResult | undefined {
  if (!isRecord(input) || typeof input.accepted !== "boolean") return;
  const requestId = readRequiredString(input, "requestId");
  const binding = parseQueryTargetBinding(input.binding);
  return requestId && binding
    ? { requestId, accepted: input.accepted, binding }
    : undefined;
}

export interface QueryInitialState
  extends PanelRetentionState,
    QueryDatabaseFields {
  view: "query";
  panelId?: string;
  connectionId: string;
  connectionType?: ConnectionType | "";
  targetBinding?: QueryTargetBinding;
  queryRunStatus?: boolean;
  queryText?: string;
  initialSql?: string;
  formatOnOpen?: boolean;
  isBookmarked?: boolean;
  editorLanguage?: QueryEditorLanguage;
  editorPresentation?: QueryEditorPresentation;
}

const QUERY_EDITOR_LANGUAGES: readonly QueryEditorLanguage[] = [
  "sql",
  "javascript",
  "plaintext",
  "json",
];

const QUERY_EDITOR_MODES: readonly QueryEditorMode[] = ["sql", "text"];

const QUERY_EDITOR_SQL_DIALECTS: readonly QueryEditorSqlDialect[] = [
  "postgresql",
  "mysql",
  "transactsql",
  "sqlite",
  "plsql",
  "sql",
];

function readQueryEditorPresentation(
  value: Record<string, unknown>,
): QueryEditorPresentation {
  return {
    queryMode: readOneOf(value.queryMode, QUERY_EDITOR_MODES),
    formatOnOpen: readOptionalBoolean(value, "formatOnOpen"),
    editorLanguage: readOneOf(value.editorLanguage, QUERY_EDITOR_LANGUAGES),
    sqlDialect: readOneOf(value.sqlDialect, QUERY_EDITOR_SQL_DIALECTS),
    allowFormatting: readOptionalBoolean(value, "allowFormatting"),
  };
}

export function parseQueryInitialState(
  input: Record<string, unknown>,
): QueryInitialState | null {
  const connectionId = readRequiredString(input, "connectionId");
  const connectionType = readConnectionType(input.connectionType);
  const databaseScope = readQueryDatabaseScope(input);
  if (!connectionId || connectionType === undefined || databaseScope === null) {
    return null;
  }

  const nested: QueryEditorPresentation = isRecord(input.editorPresentation)
    ? readQueryEditorPresentation(input.editorPresentation)
    : {};
  const topLevel = readQueryEditorPresentation(input);
  const presentation: QueryEditorPresentation = {
    queryMode: nested.queryMode ?? topLevel.queryMode,
    formatOnOpen: nested.formatOnOpen ?? topLevel.formatOnOpen,
    editorLanguage: nested.editorLanguage ?? topLevel.editorLanguage,
    sqlDialect: nested.sqlDialect ?? topLevel.sqlDialect,
    allowFormatting: nested.allowFormatting ?? topLevel.allowFormatting,
  };
  const hasPresentation = Object.values(presentation).some(
    (field) => field !== undefined,
  );

  const queryText =
    readOptionalString(input, "queryText") ??
    readOptionalString(input, "initialSql");

  return {
    view: "query",
    panelId: readOptionalString(input, "panelId"),
    connectionId,
    connectionType,
    ...(input.targetBinding !== undefined
      ? {
          targetBinding: parseQueryTargetBinding(input.targetBinding) ?? {
            connectionId,
            sessionKey: null,
          },
        }
      : {}),
    ...queryDatabaseFields(databaseScope),
    ...(input.queryRunStatus === true ? { queryRunStatus: true } : {}),
    queryText,
    initialSql: queryText,
    formatOnOpen: presentation.formatOnOpen,
    isBookmarked: readOptionalBoolean(input, "isBookmarked"),
    editorLanguage: presentation.editorLanguage,
    editorPresentation: hasPresentation ? presentation : undefined,
  };
}

export interface QueryResultExportPayload {
  columnOrder?: string[];
  resultSetIndex?: number;
  sort?: { id: string; desc: boolean }[];
}

export interface QuerySchemaPayload<TSchemaObject> {
  connectionId: string;
  schema: TSchemaObject[];
  error?: string;
}

export interface QueryResultCounts {
  rowCount: number;
  rowCountKind?: "returned";
  /** Rows were cut at the engine's default sample size; an explicit limit in the query shows more. */
  truncatedAtDefaultLimit?: true;
  affectedRows?: number;
  affectedRowsKind?: "processed-writes";
  affectedRowsUnknown?: boolean;
}

export interface QueryResultSet {
  id: string;
  columns: string[];
  columnMeta?: QueryColumnMeta[];
  rows: Record<string, unknown>[];
  rowCount: number;
  affectedRows?: number;
  truncated?: boolean;
  truncatedBySize?: boolean;
  truncatedAt?: number;
  partial?: boolean;
}

export interface QueryBookmarkPayload {
  queryText: string;
  sql?: string;
  connectionId?: string;
  targetSessionKey?: string;
  requestId?: string;
}

export interface BookmarkSavedPayload {
  ok: boolean;
  error?: string;
  requestId?: string;
}

export function parseBookmarkSavedPayload(
  input: unknown,
): BookmarkSavedPayload | null {
  if (!isRecord(input) || typeof input.ok !== "boolean") {
    return null;
  }
  const requestId = readOptionalString(input, "requestId");
  if (input.requestId !== undefined && !requestId?.trim()) {
    return null;
  }
  if (input.error !== undefined && typeof input.error !== "string") {
    return null;
  }
  return {
    ok: input.ok,
    ...(requestId !== undefined ? { requestId } : {}),
    ...(input.error !== undefined ? { error: input.error } : {}),
  };
}

function isQueryColumnId(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^__col_(0|[1-9]\d*)$/.test(value) &&
    Number.isSafeInteger(Number(value.slice(6)))
  );
}

export interface QueryOperationIdentity {
  connectionId: string;
  operationId: string;
}

export interface QueryRunIdentity
  extends QueryOperationIdentity,
    QueryDatabaseFields {
  panelId: string;
  targetSessionKey: string | null;
}

export type QueryRunOutcome = "completed" | "not-run" | "unknown";
export type QueryRunStatus = "accepted" | "running" | QueryRunOutcome;

export interface QueryRunStatusRequest {
  run: QueryRunIdentity;
  requestId: string;
}

export interface QueryRunStatusReply extends QueryRunStatusRequest {
  status: QueryRunStatus;
}

function readRunId(
  input: Record<string, unknown>,
  key: string,
): string | undefined {
  const id = readRequiredString(input, key);
  return id && id.length <= 256 ? id : undefined;
}

export function parseQueryRunIdentity(
  input: unknown,
): QueryRunIdentity | undefined {
  if (!isRecord(input)) return;
  const panelId = readRunId(input, "panelId");
  const operationId = readRunId(input, "operationId");
  const connectionId = readRunId(input, "connectionId");
  const databaseScope = readQueryDatabaseScope(input);
  const targetSessionKey =
    input.targetSessionKey === null
      ? null
      : readQuerySessionKey(input.targetSessionKey);
  if (
    !panelId ||
    !operationId ||
    !connectionId ||
    databaseScope === null ||
    targetSessionKey === undefined
  )
    return;
  return {
    panelId,
    operationId,
    connectionId,
    targetSessionKey,
    ...queryDatabaseFields(databaseScope),
  };
}

export function sameQueryRun(
  left: QueryRunIdentity,
  right: QueryRunIdentity,
): boolean {
  return (
    left.panelId === right.panelId &&
    left.operationId === right.operationId &&
    left.connectionId === right.connectionId &&
    left.targetSessionKey === right.targetSessionKey &&
    left.postgresDatabase === right.postgresDatabase &&
    left.mssqlDatabase === right.mssqlDatabase
  );
}

function parseQueryRunStatusRequest(
  input: unknown,
): QueryRunStatusRequest | undefined {
  if (!isRecord(input)) return;
  const requestId = readRunId(input, "requestId");
  const run = parseQueryRunIdentity(input.run);
  if (requestId && run) return { requestId, run };
}

export function parseQueryRunOutcome(
  input: unknown,
): QueryRunOutcome | undefined {
  if (input === "completed" || input === "not-run" || input === "unknown")
    return input;
}

export function parseQueryRunStatusReply(
  input: unknown,
): QueryRunStatusReply | undefined {
  if (!isRecord(input)) return;
  const request = parseQueryRunStatusRequest(input);
  const status =
    input.status === "accepted" || input.status === "running"
      ? input.status
      : parseQueryRunOutcome(input.status);
  if (request && status) return { ...request, status };
}

export type QueryPanelMessage =
  | WebviewMessageEnvelope<
      "activeConnectionChanged",
      { connectionId: string; targetSessionKey?: string; requestId?: string }
    >
  | WebviewMessageEnvelope<
      "executeQuery",
      {
        queryText: string;
        sql?: string;
        connectionId?: string;
        targetSessionKey?: string;
        operationId?: string;
        run?: QueryRunIdentity;
        /**
         * Set when Run waited for the clipboard: `ConnectionEntry.disconnects`
         * at the click. The host does not run the query if it changed since.
         */
        disconnects?: number;
      }
    >
  | WebviewMessageEnvelope<
      "cancelQuery",
      QueryOperationIdentity & { run?: QueryRunIdentity }
    >
  | WebviewMessageEnvelope<"getQueryRunStatus", QueryRunStatusRequest>
  | WebviewMessageEnvelope<"getConnections">
  | WebviewMessageEnvelope<"getSchema", { connectionId?: string }>
  | WebviewMessageEnvelope<"exportResultsCSV", QueryResultExportPayload>
  | WebviewMessageEnvelope<"exportResultsJSON", QueryResultExportPayload>
  | WebviewMessageEnvelope<"readClipboard", ClipboardReadPayload>
  | WebviewMessageEnvelope<"writeClipboard", ClipboardWritePayload>
  | WebviewMessageEnvelope<
      "addBookmark" | "checkBookmark",
      QueryBookmarkPayload
    >;

export function parseQueryPanelMessage(
  input: unknown,
): QueryPanelMessage | null {
  const envelope = parseEnvelope(input);
  if (!envelope) {
    return null;
  }

  switch (envelope.type) {
    case "activeConnectionChanged": {
      if (!isRecord(envelope.payload)) {
        return null;
      }
      const connectionId = readRequiredString(envelope.payload, "connectionId");
      const requestId = readRequiredString(envelope.payload, "requestId");
      if (envelope.payload.requestId !== undefined && !requestId) return null;
      const targetSessionKey = readQuerySessionKey(
        envelope.payload.targetSessionKey,
      );
      return connectionId
        ? {
            type: envelope.type,
            payload: {
              connectionId,
              ...(targetSessionKey !== undefined ? { targetSessionKey } : {}),
              ...(requestId ? { requestId } : {}),
            },
          }
        : null;
    }

    case "addBookmark":
    case "checkBookmark": {
      const payload = parseEnvelopeQueryPayload(envelope);
      if (!payload || !isRecord(envelope.payload)) {
        return null;
      }
      const requestId = readOptionalString(envelope.payload, "requestId");
      const targetSessionKey = readQuerySessionKey(
        envelope.payload.targetSessionKey,
      );
      if (envelope.payload.requestId !== undefined && !requestId?.trim()) {
        return null;
      }
      return {
        type: envelope.type,
        payload: {
          ...payload,
          ...(targetSessionKey !== undefined ? { targetSessionKey } : {}),
          ...(requestId !== undefined ? { requestId } : {}),
        },
      };
    }

    case "executeQuery": {
      const payload = parseEnvelopeQueryPayload(envelope);
      if (!payload || !isRecord(envelope.payload)) return null;
      const targetSessionKey = readQuerySessionKey(
        envelope.payload.targetSessionKey,
      );
      const operationId = readOptionalString(envelope.payload, "operationId");
      const run = parseQueryRunIdentity(envelope.payload.run);
      const disconnects = readOptionalNumber(envelope.payload, "disconnects");
      if (
        envelope.payload.run !== undefined &&
        (!run ||
          run.connectionId !== payload.connectionId ||
          run.operationId !== operationId ||
          (envelope.payload.targetSessionKey !== undefined &&
            targetSessionKey === undefined) ||
          run.targetSessionKey !== (targetSessionKey ?? null))
      )
        return null;
      return {
        type: envelope.type,
        payload: {
          ...payload,
          operationId,
          ...(targetSessionKey !== undefined ? { targetSessionKey } : {}),
          ...(run ? { run } : {}),
          ...(disconnects !== undefined ? { disconnects } : {}),
        },
      };
    }

    case "cancelQuery": {
      if (!isRecord(envelope.payload)) return null;
      const connectionId = readRequiredString(envelope.payload, "connectionId");
      const operationId = readRequiredString(envelope.payload, "operationId");
      const run = parseQueryRunIdentity(envelope.payload.run);
      if (
        envelope.payload.run !== undefined &&
        (!run ||
          run.connectionId !== connectionId ||
          run.operationId !== operationId)
      )
        return null;
      return connectionId && operationId
        ? {
            type: envelope.type,
            payload: { connectionId, operationId, ...(run ? { run } : {}) },
          }
        : null;
    }

    case "getQueryRunStatus": {
      const payload = parseQueryRunStatusRequest(envelope.payload);
      return payload ? { type: envelope.type, payload } : null;
    }

    case "getConnections":
      return { type: envelope.type };

    case "readClipboard": {
      const payload = parseRequiredPayloadRecord(envelope);
      const request = payload ? readClipboardRequest(payload) : null;
      return request ? { type: envelope.type, payload: request } : null;
    }

    case "exportResultsCSV":
    case "exportResultsJSON": {
      const payload = parseOptionalPayloadRecord(envelope);
      if (!payload) return null;
      const { columnOrder, resultSetIndex, sort } = payload;
      if (
        columnOrder !== undefined &&
        (!Array.isArray(columnOrder) ||
          !columnOrder.every(isQueryColumnId) ||
          new Set(columnOrder).size !== columnOrder.length)
      ) {
        return null;
      }
      if (
        resultSetIndex !== undefined &&
        (typeof resultSetIndex !== "number" ||
          !Number.isSafeInteger(resultSetIndex) ||
          resultSetIndex < 0)
      ) {
        return null;
      }
      if (
        sort !== undefined &&
        (!Array.isArray(sort) ||
          !sort.every(
            (rule) =>
              isRecord(rule) &&
              isQueryColumnId(rule.id) &&
              typeof rule.desc === "boolean",
          ) ||
          new Set(sort.map((rule) => rule.id)).size !== sort.length)
      ) {
        return null;
      }
      return {
        type: envelope.type,
        payload: {
          ...(columnOrder !== undefined ? { columnOrder } : {}),
          ...(resultSetIndex !== undefined ? { resultSetIndex } : {}),
          ...(sort !== undefined
            ? { sort: sort.map(({ id, desc }) => ({ id, desc })) }
            : {}),
        },
      };
    }

    case "writeClipboard": {
      const payload = parseClipboardWritePayload(envelope.payload);
      return payload ? { type: envelope.type, payload } : null;
    }

    case "getSchema": {
      const payload = parseOptionalPayloadRecord(envelope);
      if (!payload) {
        return null;
      }
      return {
        type: envelope.type,
        payload: {
          connectionId: readOptionalString(payload, "connectionId"),
        },
      };
    }

    default:
      return null;
  }
}
