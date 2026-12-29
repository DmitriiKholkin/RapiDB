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

export type ErdColumn = Pick<
  ColumnTypeMeta,
  | "name"
  | "nativeType"
  | "nullable"
  | "isPrimaryKey"
  | "primaryKeyRole"
  | "isForeignKey"
  | "sqliteRowidAlias"
  | "sqliteUntyped"
>;

export interface ErdRelations {
  foreignKeys: ForeignKeyMeta[];
  uniqueColumnSets: string[][];
  columns?: ErdColumn[];
}

/** Reads of this same table from the current operation. A pending read is
 * awaited instead of repeated; one that resolves to `undefined` (failed or not
 * applicable) is read again by the driver. SQLiteDriver resolves them before
 * the worker boundary. */
export type ConstraintInput<T> = T | PromiseLike<T | undefined>;
export interface ConstraintInputs {
  columns?: ConstraintInput<ColumnTypeMeta[]>;
  indexes?: ConstraintInput<IndexMeta[]>;
  foreignKeys?: ConstraintInput<ForeignKeyMeta[]>;
}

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
export type ColumnTypeMetaList = ColumnTypeMeta[] & {
  omittedBinaryKeys?: boolean;
};
export interface QueryJsonExportOverrides {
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
  exportRows?: (Record<string, unknown> | undefined)[];
  serializeJsonExportRow?: (entries: readonly [string, unknown][]) => string;
  responseMetadata?: Record<string, unknown>[];
  /**
   * For a SQLite table page: per row, one letter for the storage type of each
   * value (`i`nteger, `r`eal, `t`ext, `b`lob, `n`ull).
   */
  sqliteStorage?: string[];
  missingCells?: QueryMissingCell[];
  statementRows?: number[];
  statementTruncated?: boolean[];
  executionTimeMs: number;
  truncated?: boolean;
  truncatedBySize?: boolean;
  resultSets?: DriverQueryResultSet[];
  resultSetsTruncated?: boolean;
  warnings?: string[];
  error?: string;
  cancelledRead?: true;
  serverReportedError?: boolean;
  batchRolledBack?: boolean;
  failedStatement?: { number: number; of: number };
  closingCommitFailed?: true;
  closingReleaseFailed?: true;
  affectedRowsWithheld?: "transaction-control";
  writeReport?: QueryWriteReport;
}
export interface QueryWriteReport {
  status: "partial" | "failed" | "unknown";
  summary: string;
  counts?: Record<string, number>;
  itemErrors?: QueryWriteItemError[];
  unprocessed?: unknown[];
  statements?: {
    statement: number;
    status: QueryWriteReport["status"] | "applied" | "processed";
    counts?: Record<string, number>;
  }[];
  diagnosticsTruncated?: boolean;
}
export interface QueryWriteItemError {
  statement?: number;
  index?: number;
  code?: number;
  codeName?: string;
  message?: string;
  engine: "mongodb" | "elasticsearch";
}
export interface DatabaseExecutionScope {
  database?: string;
  sqliteAttachmentTarget?: SQLiteAttachmentTarget;
}
// Only for SELECTs built by the table readers/verifier. Symbols cannot be
// supplied by the webview or MCP. Unknown relation metadata fails closed.
export const REUSABLE_TABLE_COLUMN = Symbol("rapidb.reusableTableColumn");
export const GENERATED_TABLE_READ = Symbol("rapidb.generatedTableRead");
// The table behind the described columns, for the drivers (PostgreSQL, Oracle)
// that check with the read that the name still means a plain table: cached metadata may
// be older than the table.
export const TABLE_SOURCE = Symbol("rapidb.tableSource");
export interface TableSource {
  readonly schema: string;
  readonly table: string;
}
// Describes the SELECT list, not the source. Even a count can read a view.
export const TABLE_PROJECTION = Symbol("rapidb.tableProjection");
export function generatedTableReadOptions(
  columns: readonly ColumnTypeMeta[],
): QueryExecutionOptions {
  if (
    !columns.length ||
    !columns.every(
      (column) =>
        REUSABLE_TABLE_COLUMN in column &&
        column[REUSABLE_TABLE_COLUMN] === true,
    )
  )
    return {};
  const source: TableSource | undefined = Reflect.get(columns[0], TABLE_SOURCE);
  return {
    [GENERATED_TABLE_READ]: true,
    ...(source ? { [TABLE_SOURCE]: source } : {}),
  };
}
export interface QueryExecutionOptions extends DatabaseExecutionScope {
  [TABLE_PROJECTION]?: "number" | "page";
  [GENERATED_TABLE_READ]?: true;
  [TABLE_SOURCE]?: TableSource;
  omitRawWriteDiagnostics?: boolean;
  requestToken?: number;
  readOnly?: boolean;
  signal?: AbortSignal;
  deadline?: number;
  hardCap?: number;
  /** For a proven pure read, a truncated rowCount may count retained rows only. */
  allowShortRead?: boolean;
  retainScriptFailure?: boolean;
  retainRolledBackResults?: boolean;
  sampleRows?: number;
  ownSession?: boolean;
  nativeWriteIntent?: boolean;
  onInterruptedWrite?: (report: () => QueryWriteReport | undefined) => void;
  /** Asks for `QueryResult.sqliteStorage`. */
  sqliteStorage?: boolean;
}
const STATEMENT_RESULT_SETS = Symbol("rapidb.statementResultSets");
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
  browsingSnapshot?: AbortSignal;
  filterColumns?: readonly ColumnTypeMeta[];
  readOnly?: boolean;
  signal?: AbortSignal;
  deadline?: number;
}

export interface DriverTablePageResult {
  columns: ColumnTypeMeta[];
  rows: Record<string, unknown>[];
  rowUpdateBlockReasons?: Array<string | null>;
  mongoIdTypes?: Array<"objectId" | "string" | null>;
  mongoRowMutationBlockReason?: string;
  mongoValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  rowValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  mysqlTimestampRowIdentities?: MySQLTimestampRowIdentity[];
  sqlDeleteObservations?: Array<SqlDeleteObservation | null>;
  noSqlDeleteObservations?: Array<NoSqlDeleteObservation | null>;
  totalCount: number;
  totalCountIsLowerBound?: boolean;
  totalCountFromCache?: boolean;
  uniqueOrder?: boolean;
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
  /** Every field of the source documents, when rows hold only a selection. */
  sourceFieldNames?: readonly string[];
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
  /** From `prepareObservedDelete` of the same driver, for the same keys. */
  observed?: PreparedObservedDelete;
}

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
  /** For the user, about writes whose outcome stands. */
  warning?: string;
}
export interface DriverUpdateRowOutcome {
  rowIndex: number;
  status: "applied" | "not_applied" | "unknown";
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
  /** A new row in a table without a primary key is accepted unverified. */
  keyOptional?: true;
  message?: string;
}
export interface MutationPreviewData {
  primaryKeys?: Record<string, unknown>;
  changes?: Record<string, unknown>;
  originalValues?: Record<string, unknown>;
  originalTypes?: Record<string, MongoValueTypeHint>;
  values?: Record<string, unknown>;
  primaryKeyValuesList?: Array<Record<string, unknown>>;
}
export type ConnectionLossListener = (error: unknown) => void;

export interface DriverSubscription {
  dispose(): void;
}

export function groupCatalogRows<T extends { TABLE_NAME: string }>(
  rows: readonly T[],
  singleTable?: string,
) {
  const grouped = new Map<string, T[]>();
  for (const row of rows) {
    const key = singleTable ?? row.TABLE_NAME;
    const group = grouped.get(key);
    if (group) group.push(row);
    else grouped.set(key, [row]);
  }
  return grouped;
}

export interface IDBDriver {
  getDynamoDBTargetFingerprint?(): string | undefined;
  verifyDynamoDBTarget?(): Promise<void>;
  readonly supportsAtomicUpdateRows?: boolean;
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  isConnected(): boolean;
  onDidLoseConnection?(listener: ConnectionLossListener): DriverSubscription;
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
    options?: { includeAliases?: boolean; exactName?: string },
  ): Promise<TableInfoList>;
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
  /** Same metadata as describeTable, keyed by exact catalog name. Missing keys retry individually. */
  describeTables?(
    database: string,
    schema: string,
    tables: readonly string[],
  ): Promise<Map<string, ColumnMeta[]>>;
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
  describeColumnsWithoutSamples?(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]>;
  describeFilterColumns?(
    database: string,
    schema: string,
    table: string,
    filters: readonly FilterExpression[],
    hasCachedSample: boolean,
  ): Promise<ColumnTypeMeta[] | undefined>;
  /** Only indexes relevant to cardinality. Missing entries are retried individually. */
  getErdRelations?(
    database: string,
    schema: string,
    tables: readonly string[],
  ): Promise<Map<string, ErdRelations>>;
  /** The `nativeType` that `describeColumns` reports for a `describeTable` column. */
  columnNativeType?(column: ColumnMeta): string;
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
    inputs?: ConstraintInputs,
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
  /** Asked only for a table that shows no columns. */
  getUnreadableTableReason?(
    database: string,
    schema: string,
    table: string,
  ): Promise<string | undefined>;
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
    data: MutationPreviewData,
  ): string;
  buildMutationPreviewStatements?(
    operation: "insert" | "update" | "delete",
    database: string,
    schema: string,
    table: string,
    data: MutationPreviewData,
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
  /**
   * Why a single write statement on the table that the server rejected may
   * still have left changes (a non-transactional engine, or triggers that can
   * write where a failed statement is not rolled back), or null when the
   * rejection leaves nothing behind.
   */
  getFailedWriteEffectRisk?(
    database: string,
    schema: string,
    table: string,
  ): Promise<string | null>;
  readonly usesLockedTableMutationChecks?: boolean;
  qualifiedTableName(database: string, schema: string, table: string): string;
  getTableDataReference?(
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): string;
  buildTableDataProjection?(columns: readonly ColumnTypeMeta[]): string;
  buildTablePrimaryKeyExpr?(column: ColumnTypeMeta): string | null;
  buildVerificationValueExpr?(column: ColumnTypeMeta): string;
  /**
   * For types whose text the server rewrites: selects the written value itself
   * when the server finds the stored one equal, otherwise the stored text.
   */
  buildVerificationComparison?(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null;
  formatTableDataValue?(
    value: unknown,
    column: ColumnTypeMeta,
    projectionValues: Record<string, unknown>,
    columnIndex: number,
    columns?: readonly ColumnTypeMeta[],
  ): unknown;
  shouldFallbackTableDataProjection?(error: unknown): boolean;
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
  readonly rowIdentityOrderIsUnique?: boolean;
  /** Last ORDER BY term for a relation with no key or row identity, such as a view: rows tie only when all their values are equal. */
  buildRowValueOrderExpression?(tableReference: string): string;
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
  buildWrittenPrimaryKeyComparison?(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null;
  /** Exact check added next to the key `=` when that `=` follows a collation that can match a different stored key. */
  buildPrimaryKeyIdentityGuard?(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null;
  coerceOriginalValue?(value: unknown, column: ColumnTypeMeta): unknown;
  /** Per row, how a value is stored where its column does not tell. */
  tableRowValueTypes?(
    columns: readonly ColumnTypeMeta[],
    rows: readonly Record<string, unknown>[],
    result: QueryResult,
  ): Array<Record<string, MongoValueTypeHint>> | undefined;
  /** The column of one cell whose stored type the page read as `hint`. */
  storedValueColumn?(
    column: ColumnTypeMeta,
    hint: MongoValueTypeHint,
  ): ColumnTypeMeta;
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
  buildCursorValueExpr?(column: ColumnTypeMeta): string | undefined;
  buildCursorComparison?(
    column: ColumnTypeMeta,
    operator: "eq" | "gt" | "lt",
    rawValue: unknown,
    paramIndex: number,
  ): FilterConditionResult;
  buildTableMutationVerb?(verb: "INSERT" | "UPDATE"): string;
  buildInsertDefaultValuesSql(
    qualifiedTableName: string,
    columns?: readonly ColumnTypeMeta[],
  ): string;
  buildMutationValueExpr?(
    column: ColumnTypeMeta,
    value: unknown,
    operation: "insert" | "update",
    originalValue?: unknown,
    paramIndex?: number,
  ): MutationSqlExpression | null;
}

/** SQL text builders. Drivers that read and write tables through their own hooks do not provide them. */
export interface SqlDialect {
  quoteIdentifier(name: string): string;
  buildPagination(
    offset: number,
    limit: number,
    paramIndex: number,
  ): PaginationResult;
  buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    paramIndex: number,
  ): FilterConditionResult | null;
  buildInsertValueExpr(column: ColumnTypeMeta, paramIndex: number): string;
  buildSetExpr(column: ColumnTypeMeta, paramIndex: number): string;
  materializePreviewSql(sql: string, params?: readonly unknown[]): string;
}

export type SqlDriver = IDBDriver & SqlDialect;

export function isSqlDriver(driver: IDBDriver): driver is SqlDriver {
  return driver.getCapabilities?.().tabularRead !== "nosql";
}
export interface TransactionContext extends DriverOperationContext {}

export interface TransactionVerification {
  rowIndex: number;
  /** UNION ALL read; the last projected column identifies the member. */
  batch?: TransactionVerification[];
  mutation?: "insert" | "update";
  sql: string;
  params: unknown[];
  values: Array<{
    column: ColumnTypeMeta;
    expectedValue: unknown;
    originalValue?: unknown;
  }>;
  sqlitePrimaryKeyColumns?: string[];
  sqliteNullableKeyUpdate?: {
    schema: string;
    table: string;
    columns: string[];
  };
  identity?: {
    operationIndex: number;
    parameterIndexes: number[];
    allowNull?: boolean;
    /** The operation returned the stored values themselves: nothing to read. */
    returned?: true;
    /** NULL was returned for a key that is not the requested one. */
    onlyRequested?: true;
  };
  returnedRows?: Record<string, unknown>[];
  /**
   * Reads for when `sql` finds no row: another edited row may have been given
   * the replaced key in a different spelling. One that finds the row is enough.
   */
  reusedKeyReads?: () => Array<{ sql: string; params: unknown[] }>;
}

export interface TransactionOptions extends DatabaseExecutionScope {
  verifications?: TransactionVerification[];
  /** The tables a Table Viewer transaction writes, with the kind of write. */
  mutationTargets?: readonly TableMutationTarget[];
  lockedTableMutation?: {
    targets: readonly TableMutationTarget[];
    assertWritable: () => void;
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
      "A selected row changed, was replaced, or was deleted since it was loaded, a column was added to the table, or a trigger skipped the delete. The delete did not affect that row. Refresh the table and review the rows before retrying.",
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
      "Row not found — the row may have been modified or deleted by another user, or a trigger skipped the change",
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
