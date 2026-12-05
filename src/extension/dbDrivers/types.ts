import type {
  DataDbObjectKind,
  DbObjectKind,
  DdlOnlyDbObjectKind,
} from "../../shared/dbObjectKinds";
import { DB_OBJECT_KINDS } from "../../shared/dbObjectKinds";
import type { MySQLTimestampRowIdentity } from "../../shared/mysqlTimestampRowIdentity";
import type { OperationCancellationContext } from "../../shared/safetyContracts";
import type { SqlDeleteObservation } from "../../shared/sqlDeleteObservation";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  FilterExpression,
  FilterOperator,
  ForeignKeyMeta,
  IndexMeta,
  MongoValueTypeHint,
  QueryColumnMeta,
  QueryMissingCell,
  TableConstraintMeta,
  TriggerMeta,
  TypeCategory,
} from "../../shared/tableTypes";
import type {
  QueryEditorPresentation,
  QueryResultCounts,
  QueryResultSet,
} from "../../shared/webviewContracts";
import type { SQLiteAttachmentTarget } from "./sqliteAttachmentTarget";

export {
  type ColumnMeta,
  type ColumnTypeMeta,
  type FilterExpression,
  type FilterOperator,
  type ForeignKeyMeta,
  type GeneratedKind,
  type IndexMeta,
  type MongoValueTypeHint,
  NULL_SENTINEL,
  type QueryColumnMeta,
  type TableConstraintMeta,
  type TriggerMeta,
  type TypeCategory,
  type ValueSemantics,
} from "../../shared/tableTypes";
export const ISO_DATETIME_RE =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}(?::?\d{2})?)?$/;
export const DATE_ONLY_RE = /^\d{4}-\d{2}-\d{2}$/;
export const DATETIME_SQL_RE =
  /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?([+-]\d{2}(?::?\d{2})?)?$/;
export interface TableInfo {
  schema: string;
  name: string;
  type: DbObjectKind;
  routineIdentity?: string;
}
export type TableInfoList = TableInfo[] & {
  truncated?: boolean;
  omittedBinaryKeys?: boolean;
};
/**
 * Columns sampled from stored data. `omittedBinaryKeys`: the Redis sample
 * left out keys whose names are not valid UTF-8.
 */
export type ColumnTypeMetaList = ColumnTypeMeta[] & {
  omittedBinaryKeys?: boolean;
};
export interface QueryJsonExportOverrides {
  /** Exact integers keyed by column ID, aligned with display rows. JSON only. */
  jsonExportCellOverrides?: readonly (
    | Readonly<Record<string, bigint>>
    | undefined
  )[];
}
export interface DriverQueryResultSet
  extends QueryResultSet,
    QueryJsonExportOverrides {}
export interface QueryResult
  extends QueryResultCounts,
    QueryJsonExportOverrides {
  columns: string[];
  columnMeta?: QueryColumnMeta[];
  rows: Record<string, unknown>[];
  /** Positional export data. An undefined entry falls back to the display row. */
  exportRows?: (Record<string, unknown> | undefined)[];
  /** When supplied, exportRows are JSON-only; CSV uses the display rows. */
  serializeJsonExportRow?: (entries: readonly [string, unknown][]) => string;
  responseMetadata?: Record<string, unknown>[];
  missingCells?: QueryMissingCell[];
  /**
   * Where a driver merged the rows of a script's statements into one set
   * (MongoDB): how many of `rows` each statement returned, in order.
   */
  statementRows?: number[];
  /** With statementRows: whether the driver cut each statement's rows. */
  statementTruncated?: boolean[];
  executionTimeMs: number;
  truncated?: boolean;
  truncatedBySize?: boolean;
  resultSets?: DriverQueryResultSet[];
  resultSetsTruncated?: boolean;
  /** Execution warnings that do not imply an incomplete response. */
  warnings?: string[];
  error?: string;
  /** The Query Editor stopped a read-only request or one that was never sent. */
  cancelledRead?: true;
  /**
   * The database answered `error` for the request on a live session, so the
   * run's outcome is known (earlier statements may have taken effect).
   * Never set for transport loss, timeouts, cancellation or fatal errors.
   */
  serverReportedError?: boolean;
  /**
   * Set with `error` when the database rolled back everything the script
   * did: none of its statements, including those before the failing one,
   * was committed.
   */
  batchRolledBack?: boolean;
  /**
   * With `error`: the statement of the script that failed, where the driver
   * sends each statement as one request and so knows which one it was.
   */
  failedStatement?: { number: number; of: number };
  /** With `error`: all script statements ran, but RapiDB's closing COMMIT failed. */
  closingCommitFailed?: true;
  /** With `error`: all SQLite statements ran, but the closing savepoint release failed. */
  closingReleaseFailed?: true;
  /**
   * Set instead of `affectedRows` when the script ran transaction control
   * of its own (BEGIN, COMMIT, ROLLBACK, a savepoint, or code that can run
   * them): the rows its statements reported can include rows it rolled back.
   */
  affectedRowsWithheld?: "transaction-control";
  /**
   * What a write did where the engine reported more than `error` and the
   * counts say: requests of a batch it did not process, items that failed,
   * transactions it discarded.
   */
  writeReport?: QueryWriteReport;
}
export interface QueryWriteReport {
  /**
   * "partial": by the engine's own reply, some of the write took effect and
   * some did not (or earlier work may have taken effect); "failed": none
   * of it did; "unknown": the available replies do not settle the outcome.
   */
  status: "partial" | "failed" | "unknown";
  /** RapiDB's own description of the reply; it quotes no stored data. */
  summary: string;
  /** Counts the engine reported, under names that say what they count. */
  counts?: Record<string, number>;
  /** The items that failed, as the engine reported them. */
  itemErrors?: QueryWriteItemError[];
  /** Keys of the requests the engine did not process. */
  unprocessed?: unknown[];
  /** Per-statement reports when an engine issues a script in parts. */
  statements?: {
    statement: number;
    /** "processed": the batch was handled, without evidence of an item change. */
    status: QueryWriteReport["status"] | "applied" | "processed";
    counts?: Record<string, number>;
  }[];
  diagnosticsTruncated?: boolean;
}
export interface QueryWriteItemError {
  /** The containing statement in a script, from 1. */
  statement?: number;
  /** The item's position in the request, from 0, as the engine numbers it. */
  index?: number;
  /** The engine's code: a MongoDB error code or an HTTP status. */
  code?: number;
  /** The engine's name for the code, such as an Elasticsearch error type. */
  codeName?: string;
  /** The engine's message. Shown to an MCP client only where `code` allows. */
  message?: string;
  engine: "mongodb" | "elasticsearch";
}
export interface DatabaseExecutionScope {
  database?: string;
  sqliteAttachmentTarget?: SQLiteAttachmentTarget;
}
export interface QueryExecutionOptions extends DatabaseExecutionScope {
  /** Return structured write diagnostics, not unfiltered raw reply errors. */
  omitRawWriteDiagnostics?: boolean;
  requestToken?: number;
  readOnly?: boolean;
  signal?: AbortSignal;
  deadline?: number;
  hardCap?: number;
  /** Return a failed script's statement position and earlier results to the editor. */
  retainScriptFailure?: boolean;
  /** SQLite: return the failed statement and earlier rows, including after a savepoint rollback. */
  retainRolledBackResults?: boolean;
  /**
   * How many rows a read without a limit of its own returns, for a driver
   * that would otherwise return its default sample (MongoDB: 100).
   */
  sampleRows?: number;
  /**
   * Runs on a session of its own: nothing an earlier statement left in a
   * shared session (a Redis SELECT, MULTI or WATCH, a PostgreSQL SET) reaches
   * this one, and what this one leaves is discarded with it. Drivers whose
   * sessions keep no such state, or that never share one, ignore it.
   */
  ownSession?: boolean;
  /**
   * The text was sent to be written (MCP execute_write). DynamoDB then reads
   * a body of only TableName and Key as DeleteItem, not GetItem.
   */
  nativeWriteIntent?: boolean;
}
const STATEMENT_RESULT_SETS = Symbol("rapidb.statementResultSets");
/**
 * Attaches the results of each statement of a script that the driver shows
 * as one cell (Elasticsearch), in order. Not enumerable: it is not copied
 * into webview messages, only read by MCP, which returns them as sets.
 */
export function withStatementResultSets<T extends QueryResult>(
  result: T,
  sets: DriverQueryResultSet[],
): T {
  Object.defineProperty(result, STATEMENT_RESULT_SETS, {
    value: sets,
    enumerable: false,
  });
  return result;
}
export function statementResultSetsOf(
  result: QueryResult,
): DriverQueryResultSet[] | undefined {
  return (result as { [STATEMENT_RESULT_SETS]?: DriverQueryResultSet[] })[
    STATEMENT_RESULT_SETS
  ];
}
export function colKey(index: number): string {
  return `__col_${index}`;
}
export interface DatabaseInfo {
  name: string;
  schemas: SchemaInfo[];
}
export type DatabaseInfoList = DatabaseInfo[] & { truncated?: boolean };
export interface SchemaInfo {
  name: string;
}
export interface FilterConditionResult {
  sql: string;
  params: unknown[];
}
export interface MutationSqlExpression {
  sql: string;
  params: unknown[];
  previewColumns?: ColumnTypeMeta[];
}

export type ReadOnlyQueryDecision =
  | { allowed: true }
  | { allowed: false; reason: string };

export type ReadOnlyQueryGuard = (queryText: string) => ReadOnlyQueryDecision;

export interface DriverCapabilities {
  tabularRead: "sql" | "nosql";
  rejectsUnknownMutationColumn?: (columnName: string) => boolean;
  unsupportedMutationColumnMessage?: (columnName: string) => string | undefined;
  schemaNamespaces?: "none";
  queryMode?: "sql" | "text";
  supportsMutations?: boolean;
  boundedQueryResults?: boolean;
  editorPresentation?: QueryEditorPresentation;
  isTableFilterError?: (message: string) => boolean;
  readOnlyQueryGuard?: ReadOnlyQueryGuard;
  schemaMutationGuard?: (queryText: string) => boolean;
}

export interface DriverStaticMetadata {
  manifest: DriverEntityManifest;
  capabilities?: DriverCapabilities;
  editorPresentation?: QueryEditorPresentation;
}

export type DriverTableSectionKind =
  | "columns"
  | "constraints"
  | "indexes"
  | "triggers";

export type DriverEntityAvailability = "supported" | "not_applicable";

export type DriverTableSectionOverridesByObjectKind = Readonly<
  Partial<
    Record<
      DataDbObjectKind,
      Partial<Record<DriverTableSectionKind, DriverEntityAvailability>>
    >
  >
>;

export interface DriverEntityManifest {
  dbObjectKinds: readonly DbObjectKind[];
  tableSections: Readonly<
    Record<DriverTableSectionKind, DriverEntityAvailability>
  >;
  tableSectionOverridesByObjectKind?: DriverTableSectionOverridesByObjectKind;
}

export const DEFAULT_DRIVER_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: DB_OBJECT_KINDS,
  tableSections: {
    columns: "supported",
    constraints: "supported",
    indexes: "supported",
    triggers: "supported",
  },
};

export function resolveDriverTableSectionAvailability(
  manifest: DriverEntityManifest,
  objectKind: DataDbObjectKind,
  section: DriverTableSectionKind,
): DriverEntityAvailability {
  return (
    manifest.tableSectionOverridesByObjectKind?.[objectKind]?.[section] ??
    manifest.tableSections[section]
  );
}

export interface DriverSortConfig {
  column: string;
  direction: "asc" | "desc";
}

export interface DriverTablePageRequest {
  database: string;
  schema: string;
  table: string;
  page: number;
  pageSize: number;
  filters: FilterExpression[];
  sort: DriverSortConfig | null;
  skipCount: boolean;
  omitRowIdentity?: boolean;
  observeSqlDelete?: boolean;
  observeNoSqlDelete?: boolean;
  conflictRefresh?: boolean;
  /** Stable across pages of one viewer/query. Abort when that view is reset. */
  browsingSnapshot?: AbortSignal;
  /** The column metadata the filters were validated against. */
  filterColumns?: readonly ColumnTypeMeta[];
  /**
   * Read inside a transaction the engine keeps read-only (MySQL START
   * TRANSACTION READ ONLY), so that a view or function cannot write.
   */
  readOnly?: boolean;
  signal?: AbortSignal;
  deadline?: number;
}

export interface DriverTablePageResult {
  columns: ColumnTypeMeta[];
  rows: Record<string, unknown>[];
  /** Page-aligned reasons to block updates, without blocking row deletion. */
  rowUpdateBlockReasons?: Array<string | null>;
  mongoIdTypes?: Array<"objectId" | "string" | null>;
  mongoRowMutationBlockReason?: string;
  mongoValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  rowValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  mysqlTimestampRowIdentities?: MySQLTimestampRowIdentity[];
  sqlDeleteObservations?: Array<SqlDeleteObservation | null>;
  noSqlDeleteObservations?: Array<NoSqlDeleteObservation | null>;
  totalCount: number;
  /** The count query failed: totalCount only says how many rows at least. */
  totalCountIsLowerBound?: boolean;
  /** The count was reused from an earlier call. */
  totalCountFromCache?: boolean;
  /** Whether the ORDER BY tells every row apart; absent when not known. */
  uniqueOrder?: boolean;
  /**
   * Redis, for a read with `omitRowIdentity`: keys whose names are not
   * valid UTF-8 were left out of the rows and the count.
   */
  omittedBinaryKeys?: boolean;
  executionTimeMs?: number;
}

export interface DriverTableExportRequest {
  database: string;
  schema: string;
  table: string;
  chunkSize: number;
  filters?: FilterExpression[];
  filterColumns?: readonly ColumnTypeMeta[];
  sort?: DriverSortConfig | null;
}

export type DriverTableExportChunk = Pick<
  DriverTablePageResult,
  "columns" | "rows"
> & {
  missingCells?: QueryMissingCell[];
};

export type DriverTableExportFormat = "csv" | "json";

export interface DriverUpdateRowsRequest {
  database: string;
  schema: string;
  table: string;
  updates: Array<{
    primaryKeys: Record<string, unknown>;
    changes: Record<string, unknown>;
    originalValues?: Record<string, unknown>;
    originalTypes?: Record<string, MongoValueTypeHint>;
  }>;
}

export interface DriverInsertRowRequest {
  database: string;
  schema: string;
  table: string;
  values: Record<string, unknown>;
}

export interface DriverDeleteRowsRequest {
  database: string;
  schema: string;
  table: string;
  primaryKeyValuesList: Record<string, unknown>[];
}

/** Extension-owned handle. Only its issuing driver can resolve the native state. */
export interface NoSqlDeleteObservation {
  readonly backend: "mongodb" | "redis";
}

export interface PreparedObservedDelete {
  previewStatements: string[];
  execute(context?: DriverOperationContext): Promise<DriverMutationResult>;
}

export interface DriverMutationResult {
  affectedRows: number;
  rowOutcomes?: import("../../shared/webviewContracts").DeleteRowOutcome[];
  updateRowOutcomes?: DriverUpdateRowOutcome[];
}
export interface DriverUpdateRowOutcome {
  rowIndex: number;
  status: "applied" | "not_applied" | "unknown";
  /** The row no longer matched the update's identity or concurrency condition. */
  conflict?: true;
}
export interface DriverOperationContext {
  signal: AbortSignal;
  deadline: number;
  onDeleteProgress?: (result: DriverMutationResult) => void;
}
export interface PaginationResult {
  sql: string;
  params: unknown[];
}
export interface PersistedEditCheckOptions {
  persistedValue: unknown;
  originalValue?: unknown;
}
export interface PersistedEditCheckResult {
  ok: boolean;
  shouldVerify: boolean;
  message?: string;
}
export interface IDBDriver {
  /** The observed DynamoDB destination, never a credential or profile name. */
  getDynamoDBTargetFingerprint?(): string | undefined;
  verifyDynamoDBTarget?(): Promise<void>;
  readonly supportsAtomicUpdateRows?: boolean;
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  isConnected(): boolean;
  getAutomaticReconnectBlockReason?(): string | undefined;
  cancelCurrentOperation?(
    context?: OperationCancellationContext,
  ): Promise<void> | void;
  recycleConnectionAfterTimeout?(
    context?: OperationCancellationContext,
  ): Promise<void> | void;
  getEntityManifest?(): DriverEntityManifest;
  getCapabilities?(): DriverCapabilities;
  listDatabases(): Promise<DatabaseInfoList>;
  listSchemas(database: string): Promise<SchemaInfo[]>;
  listObjects(
    database: string,
    schema: string,
    options?: { includeAliases?: boolean },
  ): Promise<TableInfoList>;
  /** Exact object lookup when column discovery does not check the catalog. */
  tableExists?(
    database: string,
    schema: string,
    table: string,
  ): Promise<boolean>;
  getSQLiteAttachmentTarget?(schema: string): Promise<SQLiteAttachmentTarget>;
  describeSQLiteAttachmentColumns?(
    target: SQLiteAttachmentTarget,
    table: string,
  ): Promise<ColumnTypeMeta[]>;
  describeTable(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnMeta[]>;
  describeColumns(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]>;
  /**
   * describeColumns without reading values: a column whose metadata comes
   * from sampled values (the Redis value column) keeps a placeholder, for
   * callers that do not filter or sort on it.
   */
  describeColumnsWithoutSamples?(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]>;
  /** Request-specific metadata for a filtered sample. */
  describeFilterColumns?(
    database: string,
    schema: string,
    table: string,
    filters: readonly FilterExpression[],
    hasCachedSample: boolean,
  ): Promise<ColumnTypeMeta[] | undefined>;
  getIndexes(
    database: string,
    schema: string,
    table: string,
  ): Promise<IndexMeta[]>;
  getForeignKeys(
    database: string,
    schema: string,
    table: string,
  ): Promise<ForeignKeyMeta[]>;
  getConstraints(
    database: string,
    schema: string,
    table: string,
  ): Promise<TableConstraintMeta[]>;
  getTriggers(
    database: string,
    schema: string,
    table: string,
  ): Promise<TriggerMeta[] | null>;
  getConstraintDDL(
    database: string,
    schema: string,
    table: string,
    constraintName: string,
    constraintKind?: TableConstraintMeta["kind"],
  ): Promise<string>;
  getIndexDDL(
    database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string>;
  getTriggerDDL(
    database: string,
    schema: string,
    table: string,
    triggerName: string,
  ): Promise<string>;
  getCreateTableDDL(
    database: string,
    schema: string,
    table: string,
  ): Promise<string>;
  getObjectDefinition(
    database: string,
    schema: string,
    name: string,
    kind: DdlOnlyDbObjectKind,
  ): Promise<string | null>;
  getRoutineDefinition(
    database: string,
    schema: string,
    name: string,
    kind: "function" | "procedure",
    routineIdentity?: string,
  ): Promise<string>;
  query(
    sql: string,
    params?: unknown[],
    operationContext?: QueryExecutionOptions,
  ): Promise<QueryResult>;
  readTablePage?(
    request: DriverTablePageRequest,
  ): Promise<DriverTablePageResult>;
  clearTableReadCache?(): void;
  readTablePageChunks?(
    request: DriverTablePageRequest,
  ): AsyncIterable<DriverTableExportChunk>;
  exportTableChunks?(
    request: DriverTableExportRequest,
    signal?: AbortSignal,
  ): AsyncIterable<DriverTableExportChunk>;
  formatTableExportChunk?(
    chunk: DriverTableExportChunk,
    selectedColumns?: readonly string[],
    format?: DriverTableExportFormat,
  ): DriverTableExportChunk;
  validateTableUpdates?(
    updates: readonly Pick<
      DriverUpdateRowsRequest["updates"][number],
      "changes" | "originalValues" | "originalTypes"
    >[],
  ): void;
  /** Preflight for previews targeting existing rows; writes must check again. */
  assertTableRowMutationIdentity?(
    database: string,
    schema: string,
    table: string,
  ): Promise<void>;
  updateRows?(
    request: DriverUpdateRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult>;
  insertRow?(
    request: DriverInsertRowRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult>;
  deleteRows?(
    request: DriverDeleteRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult>;
  prepareObservedDelete?(
    request: DriverDeleteRowsRequest,
    observations: readonly NoSqlDeleteObservation[],
  ): PreparedObservedDelete;
  buildMutationPreviewStatement?(
    operation: "insert" | "update" | "delete",
    database: string,
    schema: string,
    table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      originalValues?: Record<string, unknown>;
      originalTypes?: Record<string, MongoValueTypeHint>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
  ): string;
  buildMutationPreviewStatements?(
    operation: "insert" | "update" | "delete",
    database: string,
    schema: string,
    table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      originalValues?: Record<string, unknown>;
      originalTypes?: Record<string, MongoValueTypeHint>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
  ): Promise<string[]>;
  runTransaction(
    operations: TransactionOperation[],
    context?: TransactionContext,
    scope?: TransactionOptions,
  ): Promise<void>;
  getMutationAtomicityRisk?(
    database: string,
    schema: string,
    table: string,
  ): Promise<string | null>;
  /** This driver checks Table Viewer rollback support on the DML session. */
  readonly usesLockedTableMutationChecks?: boolean;
  quoteIdentifier(name: string): string;
  qualifiedTableName(database: string, schema: string, table: string): string;
  /** Table Viewer row scope, derived from the same catalog read as the columns. */
  getTableDataReference?(
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): string;
  buildTableDataProjection?(columns: readonly ColumnTypeMeta[]): string;
  /** Project a stored key without the display/driver conversion; null opts out. */
  buildTablePrimaryKeyExpr?(column: ColumnTypeMeta): string | null;
  buildVerificationValueExpr?(column: ColumnTypeMeta): string;
  formatTableDataValue?(
    value: unknown,
    column: ColumnTypeMeta,
    projectionValues: Record<string, unknown>,
    columnIndex: number,
    columns?: readonly ColumnTypeMeta[],
  ): unknown;
  shouldFallbackTableDataProjection?(error: unknown): boolean;
  buildPagination(
    offset: number,
    limit: number,
    paramIndex: number,
  ): PaginationResult;
  buildOrderByDefault(cols: ColumnTypeMeta[], tableReference?: string): string;
  buildTableDataOrderExpression?(
    columnName: string,
    tableReference: string,
  ): string;
  getTableRowIdentityOrderExpressions?(
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): Promise<string[]>;
  /**
   * True when those expressions name a physical row id, so that ordering by
   * them tells every row apart.
   */
  readonly rowIdentityOrderIsUnique?: boolean;
  coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown;
  coerceTableEditValue?(
    value: unknown,
    column: ColumnTypeMeta,
    options?: { preserveNativeType?: boolean },
  ): unknown;
  coercePrimaryKeyValue?(value: unknown, column: ColumnTypeMeta): unknown;
  buildPrimaryKeyComparison?(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null;
  /** Locate an explicit key after a write, from input rather than a loaded row identity. */
  buildWrittenPrimaryKeyComparison?(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null;
  coerceOriginalValue?(value: unknown, column: ColumnTypeMeta): unknown;
  buildOriginalValueComparison?(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string;
  buildOriginalValueComparisonWithParams?(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
    tableAlias?: string,
  ): MutationSqlExpression | null;
  getUpdateTableAlias?(): string | null;
  formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown;
  checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null;
  normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): string | [string, string] | undefined;
  buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    paramIndex: number,
  ): FilterConditionResult | null;
  /** Optional hidden projection for cursor values not preserved by display SQL. */
  buildCursorValueExpr?(column: ColumnTypeMeta): string | undefined;
  buildCursorComparison?(
    column: ColumnTypeMeta,
    operator: "eq" | "gt" | "lt",
    rawValue: unknown,
    paramIndex: number,
  ): FilterConditionResult;
  /** Leading SQL keywords for a generated Table Viewer mutation. */
  buildTableMutationVerb?(verb: "INSERT" | "UPDATE"): string;
  buildInsertDefaultValuesSql(
    qualifiedTableName: string,
    columns?: readonly ColumnTypeMeta[],
  ): string;
  buildInsertValueExpr(column: ColumnTypeMeta, paramIndex: number): string;
  buildSetExpr(column: ColumnTypeMeta, paramIndex: number): string;
  buildMutationValueExpr?(
    column: ColumnTypeMeta,
    value: unknown,
    operation: "insert" | "update",
    originalValue?: unknown,
    paramIndex?: number,
  ): MutationSqlExpression | null;
  materializePreviewSql(sql: string, params?: readonly unknown[]): string;
}
export interface TransactionContext extends DriverOperationContext {}

export interface TransactionVerification {
  rowIndex: number;
  mutation?: "insert" | "update";
  sql: string;
  params: unknown[];
  values: Array<{
    column: ColumnTypeMeta;
    expectedValue: unknown;
    originalValue?: unknown;
  }>;
  /** SQLite appends exact, indexed predicates from the resolved RETURNING tokens. */
  sqlitePrimaryKeyColumns?: string[];
  /** A NULL key is not unique; SQLite must capture and verify a physical rowid. */
  sqliteNullableKeyUpdate?: {
    schema: string;
    table: string;
    columns: string[];
  };
  identity?: {
    operationIndex: number;
    parameterIndexes: number[];
    allowNull?: boolean;
  };
}

export interface TransactionOptions extends DatabaseExecutionScope {
  verifications?: TransactionVerification[];
  lockedTableMutation?: {
    targets: readonly TableMutationTarget[];
    assertWritable: () => void;
    /**
     * Qualified table names for which the user explicitly accepted that
     * trigger visibility cannot be proven. Visible triggers still block.
     */
    acceptUnverifiedTriggerVisibility?: readonly string[];
  };
}

export interface TableMutationTarget {
  database: string;
  schema: string;
  table: string;
  event: "INSERT" | "UPDATE" | "DELETE";
}

export interface TransactionOperation {
  sql: string;
  params?: unknown[];
  checkAffectedRows?: boolean;
  expectedAffectedRows?: number;
  guardedDelete?: boolean;
  /** Lock one key before Oracle re-reads LOB contents in DELETE. */
  oracleDeleteRowLock?: { sql: string; params: unknown[] };
  captureIdentity?: {
    sql?: string;
    params?: unknown[];
    mysqlInsertId?: {
      sql: string;
      zero?: { columnName: string; keyIndex: number; guardSql: string };
    };
    mysqlKeyGuard?: { sql: string; params: unknown[]; mutation?: "update" };
    oracleOutTypes?: Array<"string" | "buffer">;
    mssqlSelect?: string;
    mssqlInsertTarget?: { database: string; schema: string; table: string };
  };
}

export class GuardedDeleteConflictError extends Error {
  constructor() {
    super(
      "A selected row changed, was replaced, or was deleted since it was loaded. The delete could not match it. Refresh the table and review the rows before retrying.",
    );
  }
}

export function assertTransactionAffectedRows(
  operation: TransactionOperation,
  affectedRows: number,
): void {
  if (operation.guardedDelete && affectedRows === 0) {
    throw new GuardedDeleteConflictError();
  }
  if (operation.checkAffectedRows && affectedRows === 0) {
    throw new Error(
      "Row not found — the row may have been modified or deleted by another user",
    );
  }
  if (
    operation.expectedAffectedRows !== undefined &&
    affectedRows !== operation.expectedAffectedRows
  ) {
    throw new Error(
      `Mutation affected ${affectedRows} row(s); expected ${operation.expectedAffectedRows}. One or more rows may have been modified or deleted by another user.`,
    );
  }
}
const TEXT_OPS: FilterOperator[] = ["like", "eq", "neq", "in"];
const JSON_OPS: FilterOperator[] = ["like"];
const INTERVAL_OPS: FilterOperator[] = ["eq", "neq"];
const UUID_OPS: FilterOperator[] = ["like", "eq", "neq", "in"];
const ENUM_OPS: FilterOperator[] = ["like", "eq", "neq", "in"];
const BOOL_OPS: FilterOperator[] = ["eq", "neq"];
const BINARY_OPS: FilterOperator[] = ["eq", "neq"];
const SEARCH_OPS: FilterOperator[] = ["like"];
const ARRAY_OPS: FilterOperator[] = ["like"];
const NULL_ONLY_OPS: FilterOperator[] = ["is_null", "is_not_null"];
const EXTENDED_OPS: FilterOperator[] = [
  "eq",
  "neq",
  "gt",
  "gte",
  "lt",
  "lte",
  "between",
  "in",
];

export function composeFilterOperators(
  operators: readonly FilterOperator[],
  nullable: boolean,
): FilterOperator[] {
  const scalarOperators = operators.filter(
    (operator) => operator !== "is_null" && operator !== "is_not_null",
  );

  return nullable ? [...scalarOperators, ...NULL_ONLY_OPS] : scalarOperators;
}

/** Text operators that need `=` on the native type; withheld where it has none. */
export function withoutExactTextFilterOperators(
  operators: readonly FilterOperator[],
): FilterOperator[] {
  return operators.filter(
    (operator) => operator !== "eq" && operator !== "neq" && operator !== "in",
  );
}

export function resolveFilterOperators(
  cat: TypeCategory,
  options: { filterable: boolean; nullable: boolean },
): FilterOperator[] {
  if (!options.filterable) {
    return options.nullable ? [...NULL_ONLY_OPS] : [];
  }

  return composeFilterOperators(
    filterOperatorsForCategory(cat),
    options.nullable,
  );
}

export function filterOperatorsForCategory(
  cat: TypeCategory,
): FilterOperator[] {
  switch (cat) {
    case "integer":
      return EXTENDED_OPS;
    case "decimal":
      return EXTENDED_OPS;
    case "float":
      return EXTENDED_OPS;
    case "uuid":
      return UUID_OPS;
    case "text":
      return TEXT_OPS;
    case "json":
      return JSON_OPS;
    case "enum":
      return ENUM_OPS;
    case "date":
      return EXTENDED_OPS;
    case "time":
      return EXTENDED_OPS;
    case "datetime":
      return EXTENDED_OPS;
    case "interval":
      return INTERVAL_OPS;
    case "boolean":
      return BOOL_OPS;
    case "binary":
      return BINARY_OPS;
    case "spatial":
      return BINARY_OPS;
    case "array":
      return ARRAY_OPS;
    case "other":
      return SEARCH_OPS;
    default:
      return [];
  }
}
