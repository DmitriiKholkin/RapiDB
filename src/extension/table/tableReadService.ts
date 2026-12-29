import type { ConnectionType } from "../../shared/connectionTypes";
import { isMssqlSqlVariantPrimaryKeyValue } from "../../shared/mssqlSqlVariantRowIdentity";
import { observedNoSqlDeleteBackend } from "../../shared/noSqlDeleteObservation";
import { isOracleTemporalPrimaryKeyValue } from "../../shared/oracleTemporalRowIdentity";
import { isPostgresIntervalPrimaryKeyValue } from "../../shared/postgresIntervalRowIdentity";
import { isSQLitePrimaryKeyValue } from "../../shared/sqliteRowIdentity";
import type { ConnectionManager } from "../connectionManager";
import { isServerReportedQueryError } from "../dbDrivers/queryErrorOutcome";
import { markRequestRefusal } from "../dbDrivers/requestRefusal";
import {
  buildSqlDeleteSnapshot,
  readSqlDeleteObservations,
} from "../dbDrivers/sqlDeleteSnapshot";
import { assertSqlFilterBindLimit } from "../dbDrivers/sqlFilterPrelude";
import {
  SQLITE_ATTACHMENT_CHANGED,
  type SQLiteAttachmentTarget,
} from "../dbDrivers/sqliteAttachmentTarget";
import type {
  ColumnTypeMeta,
  DriverTableExportChunk,
  DriverTableExportFormat,
  FilterExpression,
  IDBDriver,
  QueryResult,
  SqlDriver,
} from "../dbDrivers/types";
import {
  generatedTableReadOptions,
  isSqlDriver,
  TABLE_PROJECTION,
} from "../dbDrivers/types";
import { connectionLossSummary } from "../utils/connectionLoss";
import { normalizeUnknownError } from "../utils/errorHandling";
import { logger } from "../utils/logger";
import { exportEndedError } from "./exportSession";
import {
  assertFilterExpressionShapes,
  buildWhere,
  validateFilterExpressions,
} from "./filterSql";
import type {
  SortConfig,
  TablePage,
  TablePageReadOptions,
} from "./tableDataContracts";
import { tableDataReference } from "./tableDataReference";

const TABLE_COLUMNS_CHANGED =
  "The columns of this table changed while the page was read. Refresh the table and retry.";
const EXPORT_COLUMNS_CHANGED =
  "Export stopped: the columns of this table changed while it was exported. Refresh the table and retry.";

type ExportOrderColumn = {
  column: ColumnTypeMeta;
  direction: "asc" | "desc";
};

type ExportCursor = Record<string, unknown>;

function validateSqlPageBindCount(
  type: ConnectionType,
  bindCount: number,
): void {
  if (type === "mssql") {
    assertSqlFilterBindLimit(
      "SQL Server (2,100 total, including RPC arguments)",
      2098,
      bindCount,
    );
  } else if (type === "pg") {
    assertSqlFilterBindLimit("PostgreSQL", 65535, bindCount);
  } else if (type === "sqlite") {
    assertSqlFilterBindLimit("SQLite", 32766, bindCount);
  }
}

function sameNames(left: readonly string[], right: readonly string[]): boolean {
  return (
    left.length === right.length &&
    left.every((name, index) => name === right[index])
  );
}

function hasEnforcedPrimaryKey(columns: readonly ColumnTypeMeta[]): boolean {
  const keys = columns.filter((column) => column.isPrimaryKey);
  return (
    keys.length > 0 &&
    keys.every((column) => !column.nullable || column.sqliteRowidAlias)
  );
}

export class TableReadService {
  private readonly columnCache = new Map<string, ColumnTypeMeta[]>();
  private readonly columnCacheGenerations = new Map<string, number>();
  private readonly rowIdentityOrderCache = new Map<string, string[]>();
  private sqliteAttachmentTarget?: SQLiteAttachmentTarget;

  private encodeKeyPart(value: string): string {
    return `${value.length}:${value}`;
  }

  constructor(
    private readonly connectionManager: ConnectionManager,
    private readonly options: {
      readOnly?: boolean;
      countFailureLog?: "code";
    } = {},
  ) {}

  private readOnlyScope() {
    return this.options.readOnly ? { readOnly: true } : {};
  }

  bindSQLiteAttachmentTarget(target: SQLiteAttachmentTarget): void {
    this.sqliteAttachmentTarget ??= target;
  }

  private getSQLiteAttachmentScope() {
    return this.sqliteAttachmentTarget
      ? { sqliteAttachmentTarget: this.sqliteAttachmentTarget }
      : {};
  }

  clearForConnection(connectionId: string): void {
    this.columnCacheGenerations.set(
      connectionId,
      (this.columnCacheGenerations.get(connectionId) ?? 0) + 1,
    );
    this.connectionManager.getDriver(connectionId)?.clearTableReadCache?.();
    for (const key of this.columnCache.keys()) {
      if (key.startsWith(`${this.encodeKeyPart(connectionId)}|`)) {
        this.columnCache.delete(key);
      }
    }
    for (const key of this.rowIdentityOrderCache.keys()) {
      if (key.startsWith(`${this.encodeKeyPart(connectionId)}|`)) {
        this.rowIdentityOrderCache.delete(key);
      }
    }
  }

  private forgetColumns(
    ...table: Parameters<TableReadService["columnCacheKey"]>
  ): void {
    const key = this.columnCacheKey(...table);
    this.columnCache.delete(key);
    this.columnCache.delete(`${key}|unsampled`);
    this.rowIdentityOrderCache.delete(key);
  }

  /**
   * An export writes each value by its column's type and must have every
   * column, so it starts from what the table looks like now. NoSQL drivers
   * describe a sample and take the fields from the documents themselves.
   */
  private startSqlExport(
    ...table: Parameters<TableReadService["columnCacheKey"]>
  ): void {
    if (isSqlDriver(this.getConnectionDriver(table[0]).driver))
      this.forgetColumns(...table);
  }

  /** Reads the columns again after the server showed that they changed. */
  private async rereadColumns(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    this.forgetColumns(connectionId, database, schema, table);
    return this.getColumns(connectionId, database, schema, table);
  }

  async getColumns(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    forColumns?: readonly string[],
    filters?: readonly FilterExpression[],
  ): Promise<ColumnTypeMeta[]> {
    if (forColumns) {
      const columns = await this.readColumns(
        connectionId,
        database,
        schema,
        table,
        false,
      );
      if (
        !columns.some(
          (column) => column.redisValue && forColumns.includes(column.name),
        )
      ) {
        return columns;
      }
      if (filters?.length) {
        const { driver } = this.getConnectionDriver(connectionId);
        const targeted = await driver.describeFilterColumns?.(
          database,
          schema,
          table,
          filters,
          this.columnCache.has(
            this.columnCacheKey(connectionId, database, schema, table),
          ),
        );
        if (targeted) return targeted;
      }
    }
    return this.readColumns(connectionId, database, schema, table, true);
  }

  private async readColumns(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    sampleValues: boolean,
  ): Promise<ColumnTypeMeta[]> {
    const cacheKey = this.columnCacheKey(connectionId, database, schema, table);
    const unsampledKey = `${cacheKey}|unsampled`;
    const cached =
      this.columnCache.get(cacheKey) ??
      (sampleValues ? undefined : this.columnCache.get(unsampledKey));
    if (cached) {
      return cached;
    }

    const generation = this.columnCacheGenerations.get(connectionId) ?? 0;
    const { driver } = this.getConnectionDriver(connectionId);
    const target = this.sqliteAttachmentTarget;
    const unsampled =
      !sampleValues && !target && driver.describeColumnsWithoutSamples;
    const columns = target
      ? await driver.describeSQLiteAttachmentColumns?.(target, table)
      : unsampled
        ? await driver.describeColumnsWithoutSamples?.(database, schema, table)
        : await driver.describeColumns(database, schema, table);
    if (!columns) throw new Error(SQLITE_ATTACHMENT_CHANGED);
    if ((this.columnCacheGenerations.get(connectionId) ?? 0) === generation) {
      this.columnCache.set(unsampled ? unsampledKey : cacheKey, columns);
    }
    return columns;
  }

  private async getRowIdentityOrderExpressions(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): Promise<string[]> {
    const { driver } = this.getConnectionDriver(connectionId);
    if (
      !driver.getTableRowIdentityOrderExpressions ||
      hasEnforcedPrimaryKey(columns)
    ) {
      return [];
    }
    const cacheKey = this.columnCacheKey(connectionId, database, schema, table);
    const cached = this.rowIdentityOrderCache.get(cacheKey);
    if (cached) {
      return cached;
    }

    const generation = this.columnCacheGenerations.get(connectionId) ?? 0;
    let expressions: string[];
    try {
      expressions = await driver.getTableRowIdentityOrderExpressions(
        database,
        schema,
        table,
        columns,
      );
    } catch (error: unknown) {
      logger.warn(
        `Row identity lookup failed, reading without a row tie-breaker: ${
          normalizeUnknownError(
            error,
            this.connectionManager.getConnectionDiagnosticContext(
              connectionId,
              driver,
            ),
          ).message
        }`,
      );
      return [];
    }
    if ((this.columnCacheGenerations.get(connectionId) ?? 0) === generation) {
      this.rowIdentityOrderCache.set(cacheKey, expressions);
    }
    return expressions;
  }

  async getPage(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null = null,
    {
      skipCount = false,
      signal,
      assertExportSession,
      observeSqlDelete = false,
      conflictRefresh = false,
      browsingSnapshot,
    }: TablePageReadOptions = {},
  ): Promise<TablePage> {
    assertExportSession?.();
    signal?.throwIfAborted();
    browsingSnapshot?.throwIfAborted();
    assertFilterExpressionShapes(filters);

    const { driver } = this.getConnectionDriver(connectionId);
    const columns =
      filters.length > 0
        ? await this.getColumns(
            connectionId,
            database,
            schema,
            table,
            filters.map((filter) => filter.column),
            filters,
          )
        : undefined;
    assertExportSession?.();
    signal?.throwIfAborted();
    browsingSnapshot?.throwIfAborted();
    if (columns) {
      validateFilterExpressions(filters, columns);
    }

    if (driver.readTablePage) {
      const connection = this.connectionManager.getConnection(connectionId);
      const observeNoSqlDelete =
        !assertExportSession &&
        !connection?.readOnly &&
        driver.prepareObservedDelete &&
        observedNoSqlDeleteBackend(connection?.type);
      const mysqlKey =
        connection?.type === "mysql"
          ? this.columnCacheKey(connectionId, database, schema, table)
          : undefined;
      const generation = this.columnCacheGenerations.get(connectionId);
      const pageColumns =
        columns ?? (mysqlKey ? this.columnCache.get(mysqlKey) : undefined);
      const result = await driver.readTablePage({
        database,
        schema,
        table,
        page,
        pageSize,
        filters,
        sort,
        skipCount,
        ...(assertExportSession ? { omitRowIdentity: true } : {}),
        ...(observeSqlDelete ? { observeSqlDelete: true } : {}),
        ...(observeNoSqlDelete ? { observeNoSqlDelete: true } : {}),
        ...(conflictRefresh ? { conflictRefresh: true } : {}),
        ...(browsingSnapshot ? { browsingSnapshot } : {}),
        ...(pageColumns ? { filterColumns: pageColumns } : {}),
        ...this.readOnlyScope(),
        ...(signal ? { signal } : {}),
      });
      // On a cold, unfiltered read keep discovery inside the driver's
      // cancellable page deadline, then share it with subsequent reads. The
      // driver also reads the columns again when the table no longer has them.
      if (
        mysqlKey &&
        result.columns !== pageColumns &&
        this.columnCacheGenerations.get(connectionId) === generation
      ) {
        this.columnCache.set(mysqlKey, result.columns);
      }
      return result;
    }

    const cached =
      columns ??
      this.columnCache.get(
        this.columnCacheKey(connectionId, database, schema, table),
      );
    const read = (knownColumns?: ColumnTypeMeta[]) =>
      this.readFallbackPage(
        connectionId,
        database,
        schema,
        table,
        page,
        pageSize,
        filters,
        sort,
        skipCount,
        knownColumns,
        assertExportSession,
        signal,
        { observeSqlDelete },
      );
    try {
      return await read(cached);
    } catch (error) {
      if (!cached || !isServerReportedQueryError(error)) throw error;
      assertExportSession?.();
      signal?.throwIfAborted();
      // Perhaps another program renamed or dropped a column the read names.
      const current = await this.rereadColumns(
        connectionId,
        database,
        schema,
        table,
      ).catch(() => cached);
      signal?.throwIfAborted();
      if (
        current.length === 0 ||
        JSON.stringify(current) === JSON.stringify(cached)
      )
        throw error;
      if (columns) validateFilterExpressions(filters, current);
      return read(current);
    }
  }

  /** The reason to show for an export whose connection went away under it. */
  private endedExportError(
    connectionId: string,
    driver: IDBDriver | undefined,
    error: unknown,
    signal: AbortSignal | undefined,
  ): unknown {
    const current = this.connectionManager.getDriver(connectionId);
    if (signal?.aborted || current === driver) return error;
    if (
      !current &&
      this.connectionManager.getConnectionLoss(connectionId) &&
      connectionLossSummary(error)
    )
      return error;
    // Not kept as the cause: a network code in it would be explained again.
    logger.error(
      "Export ended with its connection",
      error,
      this.connectionManager.getConnectionDiagnosticContext(
        connectionId,
        driver,
      ),
    );
    return exportEndedError(this.connectionManager, connectionId, driver);
  }

  async *getPageChunks(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null = null,
    options: Pick<TablePageReadOptions, "signal" | "assertExportSession"> = {},
  ): AsyncGenerator<DriverTableExportChunk> {
    const driver = this.connectionManager.getDriver(connectionId);
    try {
      this.startSqlExport(connectionId, database, schema, table);
      yield* this.readPageChunks(
        connectionId,
        database,
        schema,
        table,
        page,
        pageSize,
        filters,
        sort,
        options,
      );
    } catch (error) {
      throw this.endedExportError(connectionId, driver, error, options.signal);
    }
  }

  private async *readPageChunks(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null,
    {
      signal,
      assertExportSession,
    }: Pick<TablePageReadOptions, "signal" | "assertExportSession">,
  ): AsyncGenerator<DriverTableExportChunk> {
    assertExportSession?.();
    const { driver } = this.getConnectionDriver(connectionId);
    if (!driver.readTablePageChunks) {
      const result = await this.getPage(
        connectionId,
        database,
        schema,
        table,
        page,
        pageSize,
        filters,
        sort,
        { skipCount: true, signal, assertExportSession },
      );
      yield { columns: result.columns, rows: result.rows };
      return;
    }
    signal?.throwIfAborted();
    assertFilterExpressionShapes(filters);
    let columns: ColumnTypeMeta[] | undefined;
    if (filters.length > 0) {
      columns = await this.getColumns(
        connectionId,
        database,
        schema,
        table,
        filters.map((filter) => filter.column),
        filters,
      );
      assertExportSession?.();
      signal?.throwIfAborted();
      validateFilterExpressions(filters, columns);
    }
    assertExportSession?.();
    signal?.throwIfAborted();
    yield* driver.readTablePageChunks({
      database,
      schema,
      table,
      page,
      pageSize,
      filters,
      sort,
      skipCount: true,
      ...(columns ? { filterColumns: columns } : {}),
      ...(signal ? { signal } : {}),
    });
  }

  private async readFallbackPage(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null,
    skipCount: boolean,
    knownColumns?: ColumnTypeMeta[],
    assertExportSession?: () => void,
    signal?: AbortSignal,
    {
      observeSqlDelete = false,
      completeExport = false,
      changedColumns,
    }: {
      observeSqlDelete?: boolean;
      completeExport?: boolean;
      /** Set on the one repeated read: what the first read expected and got. */
      changedColumns?: { expected: string[]; actual: string[] };
    } = {},
  ): Promise<TablePage> {
    assertExportSession?.();
    signal?.throwIfAborted();
    const startTime = performance.now();
    const { driver, type } = this.getSqlConnectionDriver(connectionId);

    const qualifiedTableName = driver.qualifiedTableName(
      database,
      schema,
      table,
    );
    const columns =
      knownColumns ??
      (await this.getColumns(connectionId, database, schema, table));
    if (columns.length === 0) {
      const reason = await driver.getUnreadableTableReason?.(
        database,
        schema,
        table,
      );
      if (reason) throw markRequestRefusal(new Error(reason));
    }
    assertExportSession?.();
    signal?.throwIfAborted();
    const { clause: whereClause, params: whereParams } = buildWhere(
      driver,
      filters,
      columns,
    );
    const from = tableDataReference(driver, database, schema, table, columns);
    const offset = (page - 1) * pageSize;
    const rowIdentityOrder = await this.getRowIdentityOrderExpressions(
      connectionId,
      database,
      schema,
      table,
      columns,
    );
    // Without a key or row identity, ties in the sort would let export OFFSET pages repeat or skip rows.
    // Only a complete export pays for sorting whole row values; browsing keeps the cheap sort.
    const rowValueOrder =
      completeExport &&
      rowIdentityOrder.length === 0 &&
      !hasEnforcedPrimaryKey(columns)
        ? driver.buildRowValueOrderExpression?.(qualifiedTableName)
        : undefined;
    const orderByClause = this.resolveFallbackOrderBy(
      driver,
      columns,
      sort,
      qualifiedTableName,
      rowValueOrder ? [rowValueOrder] : rowIdentityOrder,
    );
    const uniqueOrder =
      hasEnforcedPrimaryKey(columns) ||
      (rowIdentityOrder.length > 0 && driver.rowIdentityOrderIsUnique === true);
    assertExportSession?.();
    signal?.throwIfAborted();
    let pagination = driver.buildPagination(
      offset,
      pageSize,
      whereParams.length + 1,
    );
    validateSqlPageBindCount(
      type,
      whereParams.length + pagination.params.length,
    );
    const count = await this.readFallbackTotalCount(
      connectionId,
      driver,
      database,
      from,
      whereClause,
      whereParams,
      skipCount,
      columns,
      signal,
    );
    assertExportSession?.();
    signal?.throwIfAborted();
    const fetchPageSize = count.countFailed ? pageSize + 1 : pageSize;
    if (fetchPageSize !== pageSize) {
      pagination = driver.buildPagination(
        offset,
        fetchPageSize,
        whereParams.length + 1,
      );
      validateSqlPageBindCount(
        type,
        whereParams.length + pagination.params.length,
      );
    }
    const effectiveOrderBy =
      orderByClause ||
      driver.buildOrderByDefault(
        columns,
        driver.buildTableDataOrderExpression ? qualifiedTableName : undefined,
      );
    const baseParams = [...whereParams, ...pagination.params];
    const projection = driver.buildTableDataProjection?.(columns) ?? "*";
    const identityColumns = columns.flatMap((column) => {
      const expression =
        column.isPrimaryKey &&
        !(
          assertExportSession &&
          (column.mssqlSqlVariantPrimaryKey || column.oracleTemporalPrimaryKey)
        ) &&
        driver.buildTablePrimaryKeyExpr?.(column);
      return expression ? [{ column, expression }] : [];
    });
    const displayNames = new Set(columns.map(({ name }) => name));
    let identityAliasIndex = 0;
    const identityProjection = identityColumns
      .map(({ column, expression }) => {
        const prefix = column.postgresArrayPrimaryKey
          ? "pg_array"
          : column.postgresIntervalPrimaryKey
            ? "pg_interval"
            : column.oracleTemporalPrimaryKey
              ? "oracle_temporal"
              : undefined;
        if (!prefix) return `, ${expression}`;
        let alias: string;
        do {
          alias = `__rapidb_${prefix}_key_${identityAliasIndex++}`;
        } while (displayNames.has(alias));
        return `, ${expression} AS ${driver.quoteIdentifier(alias)}`;
      })
      .join("");
    const deleteSnapshot = observeSqlDelete
      ? buildSqlDeleteSnapshot(
          this.connectionManager.getConnection(connectionId)?.type,
          driver,
          columns,
        )
      : undefined;
    const displayNamesFolded = new Set(
      columns.map(({ name }) => name.toLowerCase()),
    );
    let deleteAliasIndex = 0;
    const deleteProjectionColumns = deleteSnapshot?.expressions.map(
      (expression) => {
        let alias: string;
        do {
          alias = `__rapidb_delete_${deleteAliasIndex++}`;
        } while (displayNamesFolded.has(alias));
        return { alias, expression };
      },
    );
    const deleteProjection = deleteProjectionColumns
      ?.map(
        ({ alias, expression }) =>
          `, ${expression} AS ${driver.quoteIdentifier(alias)}`,
      )
      .join("");
    const pageQuery = (base: string, snapshot = "") =>
      `SELECT ${base}${identityProjection}${snapshot} FROM ${from} ${whereClause} ${effectiveOrderBy} ${pagination.sql}`;
    const read = (snapshot?: string) =>
      this.readFallbackDataResult(
        driver,
        database,
        pageQuery(projection, snapshot),
        baseParams,
        columns,
        projection === "*" ? undefined : pageQuery("*", snapshot),
        assertExportSession,
        signal,
      );
    let hasDeleteProjection = Boolean(deleteProjection);
    const dataResult = await read(deleteProjection).catch((error: unknown) => {
      if (!deleteProjection) throw error;
      signal?.throwIfAborted();
      hasDeleteProjection = false;
      return read();
    });
    signal?.throwIfAborted();
    const deleteColumnCount =
      hasDeleteProjection &&
      deleteProjectionColumns?.length &&
      deleteProjectionColumns.every(
        ({ alias }, index) =>
          dataResult.columns.at(index - deleteProjectionColumns.length) ===
          alias,
      )
        ? deleteProjectionColumns.length
        : 0;
    const displayColumnCount =
      dataResult.columns.length - identityColumns.length - deleteColumnCount;
    const displayColumns = dataResult.columns.slice(0, displayColumnCount);
    const expectedColumns = columns.map(({ name }) => name);
    if (
      projection === "*" &&
      dataResult.rows.length > 0 &&
      !sameNames(displayColumns, expectedColumns)
    ) {
      // Another program changed the table since its columns were read.
      if (!changedColumns) {
        const current = await this.rereadColumns(
          connectionId,
          database,
          schema,
          table,
        );
        if (
          completeExport &&
          !sameNames(
            current.map(({ name }) => name),
            expectedColumns,
          )
        )
          throw new Error(EXPORT_COLUMNS_CHANGED);
        return this.readFallbackPage(
          connectionId,
          database,
          schema,
          table,
          page,
          pageSize,
          filters,
          sort,
          skipCount,
          current,
          assertExportSession,
          signal,
          {
            observeSqlDelete,
            completeExport,
            changedColumns: {
              expected: expectedColumns,
              actual: displayColumns,
            },
          },
        );
      }
      // A relation whose own columns simply differ from its catalog entry
      // gives the same answer twice; anything else is still changing.
      if (
        !sameNames(changedColumns.expected, expectedColumns) ||
        !sameNames(changedColumns.actual, displayColumns)
      )
        throw new Error(TABLE_COLUMNS_CHANGED);
    }
    const fetchedRows = this.formatQueryRows(driver, columns, {
      ...dataResult,
      columns: displayColumns,
    });
    const hasMoreRows = count.countFailed && fetchedRows.length > pageSize;
    const rows = hasMoreRows ? fetchedRows.slice(0, pageSize) : fetchedRows;
    const readIdentities = <T>(
      encode: (value: unknown) => T,
      includes: (column: ColumnTypeMeta) => boolean = () => true,
    ): Record<string, T>[] =>
      dataResult.rows
        .slice(0, rows.length)
        .map((row) =>
          Object.fromEntries(
            identityColumns.flatMap(({ column }, index) =>
              includes(column)
                ? [
                    [
                      column.name,
                      encode(row[`__col_${displayColumnCount + index}`]),
                    ],
                  ]
                : [],
            ),
          ),
        );
    const hasMssqlSqlVariantIdentities = identityColumns.some(
      ({ column }) => column.mssqlSqlVariantPrimaryKey,
    );
    const hasPostgresArrayIdentities = identityColumns.some(
      ({ column }) => column.postgresArrayPrimaryKey,
    );
    const hasPostgresIntervalIdentities = identityColumns.some(
      ({ column }) => column.postgresIntervalPrimaryKey,
    );
    const hasOracleTemporalIdentities = identityColumns.some(
      ({ column }) => column.oracleTemporalPrimaryKey,
    );
    const identities = hasMssqlSqlVariantIdentities
      ? {
          mssqlSqlVariantRowIdentities: readIdentities((value) => {
            const key = { $rapidbMssqlVariantKey: value };
            return isMssqlSqlVariantPrimaryKeyValue(key) ? key : null;
          }),
        }
      : hasPostgresArrayIdentities
        ? {
            postgresArrayRowIdentities: readIdentities(
              (value) =>
                typeof value === "string" ? { $rapidbPgArrayKey: value } : null,
              (column) => column.postgresArrayPrimaryKey === true,
            ),
          }
        : hasOracleTemporalIdentities
          ? {
              oracleTemporalRowIdentities: readIdentities((value) => {
                const key = { $rapidbOracleTemporalKey: value };
                return isOracleTemporalPrimaryKeyValue(key) ? key : null;
              }),
            }
          : identityColumns.length > 0 && !hasPostgresIntervalIdentities
            ? {
                sqliteRowIdentities: readIdentities((value) => {
                  const key = { $rapidbSqliteKey: value };
                  return isSQLitePrimaryKeyValue(key) ? key : null;
                }),
              }
            : {};
    const rowValueTypes = driver.tableRowValueTypes?.(
      columns,
      rows,
      dataResult,
    );
    const executionTimeMs = Math.round(performance.now() - startTime);

    return {
      columns,
      rows,
      ...(rowValueTypes ? { rowValueTypes } : {}),
      ...identities,
      ...(hasPostgresIntervalIdentities
        ? {
            postgresIntervalRowIdentities: readIdentities(
              (value) => {
                const key = {
                  $rapidbPgIntervalKey: Buffer.isBuffer(value)
                    ? value.toString("hex")
                    : null,
                };
                return isPostgresIntervalPrimaryKeyValue(key) ? key : null;
              },
              (column) => !!column.postgresIntervalPrimaryKey,
            ),
          }
        : {}),
      ...(deleteSnapshot && deleteColumnCount > 0
        ? {
            sqlDeleteObservations: readSqlDeleteObservations(
              deleteSnapshot,
              dataResult.rows.slice(0, rows.length),
              dataResult.columns.length - deleteColumnCount,
            ),
          }
        : {}),
      totalCount: count.countFailed
        ? rows.length > 0
          ? offset + rows.length + (hasMoreRows ? 1 : 0)
          : 0
        : count.totalCount,
      ...(count.countFailed ? { totalCountIsLowerBound: true } : {}),
      uniqueOrder,
      executionTimeMs,
    };
  }

  private isArithmeticOverflowError(error: unknown): boolean {
    return /arithmetic overflow/i.test(this.readErrorMessage(error));
  }

  async *exportAll(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    chunkSize = 500,
    sort: SortConfig | null = null,
    filters: FilterExpression[] = [],
    signal?: AbortSignal,
    selectedColumns?: readonly string[],
    format?: DriverTableExportFormat,
  ): AsyncGenerator<DriverTableExportChunk> {
    const { driver } = this.getConnectionDriver(connectionId);
    let invalidated = false;
    const subscription =
      this.connectionManager.onDidInvalidateConnectionMetadata?.((id) => {
        if (id === connectionId) invalidated = true;
      });
    const assertSession = () => {
      signal?.throwIfAborted();
      if (
        invalidated ||
        this.connectionManager.getDriver(connectionId) !== driver
      ) {
        throw exportEndedError(this.connectionManager, connectionId, driver);
      }
    };
    try {
      assertSession();
      this.startSqlExport(connectionId, database, schema, table);
      for await (const chunk of this.exportAllChunks(
        connectionId,
        database,
        schema,
        table,
        chunkSize,
        sort,
        filters,
        signal,
        selectedColumns,
        assertSession,
        format,
      )) {
        assertSession();
        yield chunk;
        assertSession();
      }
      assertSession();
    } catch (error) {
      throw this.endedExportError(connectionId, driver, error, signal);
    } finally {
      subscription?.dispose();
    }
  }

  private async *exportAllChunks(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    chunkSize: number,
    sort: SortConfig | null,
    filters: FilterExpression[],
    signal?: AbortSignal,
    selectedColumns?: readonly string[],
    assertSession?: () => void,
    format?: DriverTableExportFormat,
  ): AsyncGenerator<DriverTableExportChunk> {
    const { driver } = this.getConnectionDriver(connectionId);
    assertFilterExpressionShapes(filters);
    if (driver.exportTableChunks) {
      let columns: ColumnTypeMeta[] | undefined;
      if (filters.length > 0) {
        columns = await this.getColumns(
          connectionId,
          database,
          schema,
          table,
          filters.map((filter) => filter.column),
          filters,
        );
        assertSession?.();
        validateFilterExpressions(filters, columns);
      }
      assertSession?.();
      yield* driver.exportTableChunks(
        {
          database,
          schema,
          table,
          chunkSize,
          filters,
          sort,
          ...(columns ? { filterColumns: columns } : {}),
        },
        signal,
      );
      return;
    }
    const fallbackColumns = !driver.readTablePage
      ? await this.getColumns(connectionId, database, schema, table)
      : undefined;
    assertSession?.();
    if (fallbackColumns) {
      const keysetOrder = this.resolveKeysetExportOrder(fallbackColumns, sort);
      if (keysetOrder) {
        yield* this.exportAllWithKeysetPagination(
          connectionId,
          database,
          schema,
          table,
          chunkSize,
          filters,
          fallbackColumns,
          keysetOrder,
          signal,
          assertSession,
        );
        return;
      }
    }

    let page = 1;
    let exportedColumns: string | undefined;

    while (true) {
      assertSession?.();

      let rowCount = 0;
      let emptyColumns: ColumnTypeMeta[] | undefined;
      const chunks =
        fallbackColumns && !driver.readTablePageChunks
          ? [
              await this.readFallbackPage(
                connectionId,
                database,
                schema,
                table,
                page,
                chunkSize,
                filters,
                sort,
                true,
                fallbackColumns,
                assertSession,
                signal,
                { completeExport: true },
              ),
            ]
          : this.readPageChunks(
              connectionId,
              database,
              schema,
              table,
              page,
              chunkSize,
              filters,
              sort,
              { signal, assertExportSession: assertSession },
            );
      for await (const chunk of chunks) {
        assertSession?.();
        if (chunk.rows.length === 0) {
          emptyColumns ??= chunk.columns;
          continue;
        }
        rowCount += chunk.rows.length;
        if (isSqlDriver(driver)) {
          const columns = JSON.stringify(chunk.columns);
          exportedColumns ??= columns;
          if (columns !== exportedColumns)
            throw new Error(EXPORT_COLUMNS_CHANGED);
        }
        yield driver.formatTableExportChunk?.(chunk, selectedColumns, format) ??
          chunk;
      }

      if (rowCount === 0) {
        if (page === 1) {
          yield { columns: emptyColumns ?? [], rows: [] };
        }
        break;
      }

      if (rowCount < chunkSize) {
        break;
      }

      page += 1;
    }
  }

  private resolveFallbackOrderBy(
    driver: SqlDriver,
    columns: ColumnTypeMeta[],
    sort: SortConfig | null,
    tableReference?: string,
    rowIdentityOrder: readonly string[] = [],
  ): string {
    if (!sort) {
      const defaultOrderBy = driver.buildOrderByDefault(
        columns,
        driver.buildTableDataOrderExpression ? tableReference : undefined,
      );
      if (rowIdentityOrder.length === 0) return defaultOrderBy;
      const tieBreakers = rowIdentityOrder
        .map((expression) => `${expression} ASC`)
        .join(", ");
      if (!defaultOrderBy) return `ORDER BY ${tieBreakers}`;
      return columns.some((column) => column.isPrimaryKey)
        ? `${defaultOrderBy}, ${tieBreakers}`
        : defaultOrderBy;
    }
    const name = (columnName: string) =>
      tableReference && driver.buildTableDataOrderExpression
        ? driver.buildTableDataOrderExpression(columnName, tableReference)
        : driver.quoteIdentifier(columnName);
    const clauses = [
      `${name(sort.column)} ${sort.direction === "desc" ? "DESC" : "ASC"}`,
      ...columns
        .filter((column) => column.isPrimaryKey && column.name !== sort.column)
        .sort(
          (left, right) =>
            (left.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER) -
            (right.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER),
        )
        .map((column) => `${name(column.name)} ASC`),
      ...rowIdentityOrder
        .filter((expression) => expression !== name(sort.column))
        .map((expression) => `${expression} ASC`),
    ];
    return `ORDER BY ${clauses.join(", ")}`;
  }

  private async readFallbackTotalCount(
    connectionId: string,
    driver: IDBDriver,
    database: string,
    from: string,
    whereClause: string,
    whereParams: unknown[],
    skipCount: boolean,
    columns: ColumnTypeMeta[],
    signal?: AbortSignal,
  ): Promise<{ totalCount: number; countFailed: boolean }> {
    if (skipCount) {
      return { totalCount: 0, countFailed: false };
    }

    try {
      const countSql = `SELECT COUNT(*) AS cnt FROM ${from} ${whereClause}`;
      const countResult = await driver.query(countSql, whereParams, {
        [TABLE_PROJECTION]: "number",
        ...generatedTableReadOptions(columns),
        database,
        ...this.getSQLiteAttachmentScope(),
        ...this.readOnlyScope(),
        ...(signal ? { signal } : {}),
      });
      signal?.throwIfAborted();
      if (countResult.error) {
        throw new Error(countResult.error);
      }
      return {
        totalCount: this.readCountQueryValue(countResult),
        countFailed: false,
      };
    } catch (error: unknown) {
      signal?.throwIfAborted();
      if (error instanceof Error && error.message === SQLITE_ATTACHMENT_CHANGED)
        throw error;
      logger.warn(
        `COUNT query failed, falling back to a lower-bound totalCount: ${
          this.options.countFailureLog === "code"
            ? "COUNT_FAILED"
            : normalizeUnknownError(
                error,
                this.connectionManager.getConnectionDiagnosticContext(
                  connectionId,
                  driver,
                ),
              ).message
        }`,
      );
      return { totalCount: 0, countFailed: true };
    }
  }

  private readCountQueryValue(result: QueryResult): number {
    const countRow = result.rows[0] as Record<string, unknown> | undefined;
    return Number(
      countRow?.__col_0 ??
        countRow?.cnt ??
        countRow?.CNT ??
        countRow?.count ??
        0,
    );
  }

  private async readFallbackDataResult(
    driver: IDBDriver,
    database: string,
    dataSql: string,
    params: unknown[],
    columns: ColumnTypeMeta[],
    projectionFallbackSql?: string,
    assertExportSession?: () => void,
    signal?: AbortSignal,
  ): Promise<QueryResult> {
    try {
      assertExportSession?.();
      signal?.throwIfAborted();
      const result = await driver.query(dataSql, params, {
        [TABLE_PROJECTION]: "page",
        ...generatedTableReadOptions(columns),
        database,
        ...this.getSQLiteAttachmentScope(),
        ...this.readOnlyScope(),
        ...(signal ? { signal } : {}),
      });
      signal?.throwIfAborted();
      if (result.error) {
        throw new Error(result.error);
      }
      return result;
    } catch (error: unknown) {
      signal?.throwIfAborted();
      this.rethrowComputedColumnOverflow(error, columns);
      if (
        projectionFallbackSql &&
        driver.shouldFallbackTableDataProjection?.(error)
      ) {
        try {
          assertExportSession?.();
          signal?.throwIfAborted();
          const fallbackResult = await driver.query(
            projectionFallbackSql,
            params,
            {
              [TABLE_PROJECTION]: "page",
              ...generatedTableReadOptions(columns),
              database,
              ...this.getSQLiteAttachmentScope(),
              ...this.readOnlyScope(),
              ...(signal ? { signal } : {}),
            },
          );
          signal?.throwIfAborted();
          if (fallbackResult.error) {
            throw new Error(fallbackResult.error);
          }
          return fallbackResult;
        } catch (fallbackError: unknown) {
          this.rethrowComputedColumnOverflow(fallbackError, columns);
          throw fallbackError;
        }
      }
      throw error;
    }
  }

  private rethrowComputedColumnOverflow(
    error: unknown,
    columns: ColumnTypeMeta[],
  ): void {
    if (!this.isArithmeticOverflowError(error)) {
      return;
    }

    const computedColumns = columns
      .filter((column) => column.isComputed)
      .map((column) => column.name);
    if (computedColumns.length === 0) {
      return;
    }

    const message = this.readErrorMessage(error);
    throw new Error(
      `${message} (computed columns: ${computedColumns.join(", ")})`,
    );
  }

  private readErrorMessage(error: unknown): string {
    return error instanceof Error ? error.message : String(error ?? "");
  }

  private formatQueryRows(
    driver: IDBDriver,
    columns: ColumnTypeMeta[],
    result: QueryResult,
  ): Record<string, unknown>[] {
    return result.rows.map((row) => {
      const projectionValues = Object.fromEntries(
        result.columns.map((columnName, index) => [
          columnName,
          row[`__col_${index}`],
        ]),
      );
      return Object.fromEntries(
        columns.map((column, columnIndex) => {
          const value = projectionValues[column.name];
          const formatted = driver.formatTableDataValue
            ? driver.formatTableDataValue(
                value,
                column,
                projectionValues,
                columnIndex,
                columns,
              )
            : driver.formatOutputValue(value, column);
          return [column.name, formatted];
        }),
      );
    });
  }

  private async *exportAllWithKeysetPagination(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    chunkSize: number,
    filters: FilterExpression[],
    columns: ColumnTypeMeta[],
    order: readonly ExportOrderColumn[],
    signal?: AbortSignal,
    assertSession?: () => void,
  ): AsyncGenerator<{
    columns: ColumnTypeMeta[];
    rows: Record<string, unknown>[];
  }> {
    const { driver, type } = this.getSqlConnectionDriver(connectionId);
    const qualifiedTableName = driver.qualifiedTableName(
      database,
      schema,
      table,
    );
    assertSession?.();
    const from = tableDataReference(driver, database, schema, table, columns);
    const orderByClause = this.buildOrderByClause(
      driver,
      order,
      qualifiedTableName,
    );
    const cursorExpressions = order.flatMap(({ column }) => {
      const expression = driver.buildCursorValueExpr?.(column);
      return expression ? [{ column, expression }] : [];
    });
    const displayNames = new Set(columns.map(({ name }) => name));
    let cursorAliasIndex = 0;
    const cursorProjection = cursorExpressions
      .map(({ expression }) => {
        let alias: string;
        do {
          alias = `__rapidb_cursor_${cursorAliasIndex++}`;
        } while (displayNames.has(alias));
        return `, ${expression} AS ${driver.quoteIdentifier(alias)}`;
      })
      .join("");
    let cursor: ExportCursor | null = null;

    while (true) {
      assertSession?.();

      const { clause: baseWhereClause, params: baseWhereParams } = buildWhere(
        driver,
        filters,
        columns,
      );
      const cursorCondition = cursor
        ? this.buildCursorCondition(
            driver,
            order,
            cursor,
            baseWhereParams.length + 1,
          )
        : null;
      const whereClause = this.combineWhereClauses(
        baseWhereClause,
        cursorCondition?.clause,
      );
      const pagination = driver.buildPagination(
        0,
        chunkSize,
        baseWhereParams.length + (cursorCondition?.params.length ?? 0) + 1,
      );
      const projection = driver.buildTableDataProjection?.(columns) ?? "*";
      const sql = `SELECT ${projection}${cursorProjection} FROM ${from} ${whereClause} ${orderByClause} ${pagination.sql}`;
      const fallbackSql =
        projection === "*"
          ? undefined
          : `SELECT *${cursorProjection} FROM ${from} ${whereClause} ${orderByClause} ${pagination.sql}`;
      const params = [
        ...baseWhereParams,
        ...(cursorCondition?.params ?? []),
        ...pagination.params,
      ];
      validateSqlPageBindCount(type, params.length);
      const dataResult = await this.readFallbackDataResult(
        driver,
        database,
        sql,
        params,
        columns,
        fallbackSql,
        assertSession,
        signal,
      );
      const displayCount = dataResult.columns.length - cursorExpressions.length;
      const displayColumns = dataResult.columns.slice(0, displayCount);
      const expectedColumns = columns.map(({ name }) => name);
      if (
        projection === "*" &&
        dataResult.rows.length > 0 &&
        !sameNames(displayColumns, expectedColumns)
      ) {
        const current = await this.rereadColumns(
          connectionId,
          database,
          schema,
          table,
        );
        assertSession?.();
        if (
          !sameNames(
            current.map(({ name }) => name),
            expectedColumns,
          )
        )
          throw new Error(EXPORT_COLUMNS_CHANGED);
      }
      const rows = this.formatQueryRows(driver, columns, {
        ...dataResult,
        columns: displayColumns,
      });

      if (rows.length === 0) {
        if (cursor === null) {
          yield { columns, rows: [] };
        }
        break;
      }

      const lastRawRow = dataResult.rows[dataResult.rows.length - 1];
      const nextCursor = this.createCursorFromRow(
        Object.fromEntries([
          ...displayColumns.map((name, index) => [
            name,
            lastRawRow[`__col_${index}`],
          ]),
          ...cursorExpressions.map(({ column }, index) => [
            column.name,
            lastRawRow[`__col_${displayCount + index}`],
          ]),
        ]),
        order,
      );
      const previousCursor = cursor;
      if (
        previousCursor &&
        order.every(
          ({ column }) =>
            this.toCursorFilterValue(previousCursor[column.name]) ===
            this.toCursorFilterValue(nextCursor[column.name]),
        )
      ) {
        throw new Error(
          "Export cursor did not advance; export was stopped to avoid repeating rows.",
        );
      }
      yield { columns, rows };

      if (rows.length < chunkSize) break;
      cursor = nextCursor;
    }
  }

  private resolveKeysetExportOrder(
    columns: ColumnTypeMeta[],
    sort: SortConfig | null,
  ): ExportOrderColumn[] | null {
    const byName = new Map(columns.map((column) => [column.name, column]));
    const primaryKeys = columns
      .filter((column) => column.isPrimaryKey)
      .sort(
        (left, right) =>
          (left.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER) -
          (right.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER),
      );

    if (primaryKeys.length === 0) {
      return null;
    }

    const order: ExportOrderColumn[] = [];
    if (sort) {
      const sortedColumn = byName.get(sort.column);
      if (!sortedColumn || sortedColumn.nullable) {
        return null;
      }

      order.push({
        column: sortedColumn,
        direction: sort.direction,
      });
    }

    for (const primaryKeyColumn of primaryKeys) {
      if (!order.some((entry) => entry.column.name === primaryKeyColumn.name)) {
        order.push({ column: primaryKeyColumn, direction: "asc" });
      }
    }

    const canBuildCursor = order.every((entry) => {
      const operators = new Set(entry.column.filterOperators);
      return (
        entry.column.filterable &&
        !entry.column.nullable &&
        operators.has("eq") &&
        (entry.direction === "asc" ? operators.has("gt") : operators.has("lt"))
      );
    });

    return canBuildCursor ? order : null;
  }

  private buildOrderByClause(
    driver: SqlDriver,
    order: readonly ExportOrderColumn[],
    tableReference?: string,
  ): string {
    const clauses = order.map(
      (entry) =>
        `${tableReference && driver.buildTableDataOrderExpression ? driver.buildTableDataOrderExpression(entry.column.name, tableReference) : driver.quoteIdentifier(entry.column.name)} ${entry.direction === "desc" ? "DESC" : "ASC"}`,
    );
    return `ORDER BY ${clauses.join(", ")}`;
  }

  private createCursorFromRow(
    row: Record<string, unknown>,
    order: readonly ExportOrderColumn[],
  ): ExportCursor {
    return Object.fromEntries(
      order.map((entry) => [entry.column.name, row[entry.column.name]]),
    );
  }

  private buildCursorCondition(
    driver: SqlDriver,
    order: readonly ExportOrderColumn[],
    cursor: ExportCursor,
    paramIndex: number,
  ): { clause: string; params: unknown[] } {
    const disjunctionParts: string[] = [];
    const params: unknown[] = [];

    for (let index = 0; index < order.length; index += 1) {
      const prefixParts: string[] = [];
      for (let prefix = 0; prefix < index; prefix += 1) {
        const prefixColumn = order[prefix].column;
        prefixParts.push(
          `(${this.buildExactCursorComparison(
            driver,
            prefixColumn,
            "eq",
            cursor[prefixColumn.name],
            paramIndex,
            params,
          )})`,
        );
      }

      const current = order[index];
      const comparison = this.buildExactCursorComparison(
        driver,
        current.column,
        current.direction === "desc" ? "lt" : "gt",
        cursor[current.column.name],
        paramIndex,
        params,
      );
      const segment = [...prefixParts, `(${comparison})`].join(" AND ");
      disjunctionParts.push(`(${segment})`);
    }

    return {
      clause: disjunctionParts.join(" OR "),
      params,
    };
  }

  private buildExactCursorComparison(
    driver: SqlDriver,
    column: ColumnTypeMeta,
    operator: "eq" | "gt" | "lt",
    value: unknown,
    paramIndex: number,
    params: unknown[],
  ): string {
    if (value === null || value === undefined) {
      throw new Error(
        `Export cursor is missing a non-null value for ${column.name}.`,
      );
    }
    const index = paramIndex + params.length;
    const comparison = driver.buildCursorComparison
      ? driver.buildCursorComparison(column, operator, value, index)
      : {
          sql: `${driver.quoteIdentifier(column.name)} ${operator === "eq" ? "=" : operator === "gt" ? ">" : "<"} ${driver.buildInsertValueExpr(column, index)}`,
          params: [driver.coerceInputValue(value, column)],
        };
    params.push(...comparison.params);
    return comparison.sql;
  }

  private toCursorFilterValue(value: unknown): string | undefined {
    if (value === null || value === undefined) {
      return undefined;
    }

    if (value instanceof Date) {
      return value.toISOString();
    }

    return String(value);
  }

  private combineWhereClauses(
    baseWhereClause: string,
    cursorClause?: string,
  ): string {
    const trimmedCursorClause = cursorClause?.trim();
    if (!trimmedCursorClause) {
      return baseWhereClause;
    }

    if (!baseWhereClause) {
      return `WHERE (${trimmedCursorClause})`;
    }

    const normalizedBase = baseWhereClause.trim();
    const withoutWhere = /^where\s+/i.test(normalizedBase)
      ? normalizedBase.replace(/^where\s+/i, "")
      : normalizedBase;
    return `WHERE (${withoutWhere}) AND (${trimmedCursorClause})`;
  }

  private columnCacheKey(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
  ): string {
    return [connectionId, database, schema, table]
      .map((value) => this.encodeKeyPart(value))
      .join("|");
  }

  private getConnectionDriver(connectionId: string): {
    driver: IDBDriver;
    type: ConnectionType;
  } {
    const reconnectBlock =
      this.connectionManager.getAutomaticReconnectBlockReason?.(connectionId);
    if (reconnectBlock) throw new Error(reconnectBlock);
    const connection = this.connectionManager.getConnection(connectionId);
    const driver = this.connectionManager.getDriver(connectionId);
    if (!connection || !driver) {
      throw new Error(`[RapiDB] Not connected: ${connectionId}`);
    }

    return { driver, type: connection.type };
  }

  private getSqlConnectionDriver(connectionId: string): {
    driver: SqlDriver;
    type: ConnectionType;
  } {
    const { driver, type } = this.getConnectionDriver(connectionId);
    if (!isSqlDriver(driver)) {
      throw new Error(
        "[RapiDB] This connection does not read tables with SQL.",
      );
    }
    return { driver, type };
  }
}
