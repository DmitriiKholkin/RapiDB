import {
  noSqlDeleteObservationError,
  observedNoSqlDeleteBackend,
} from "../../shared/noSqlDeleteObservation";
import {
  MISSING_DELETE_OBSERVATION,
  type SqlDeleteObservation,
} from "../../shared/sqlDeleteObservation";
import type { ConnectionManager } from "../connectionManager";
import {
  buildDeleteResult,
  DeleteExecutionError,
  getDeleteEvidence,
  unattemptedDeleteResult,
} from "../dbDrivers/deleteOutcomes";
import {
  isMutationNotExecutedError,
  MutationNotExecutedError,
} from "../dbDrivers/mutationExecutionState";
import { isServerReportedQueryError } from "../dbDrivers/queryErrorOutcome";
import {
  buildSqlDeleteSnapshot,
  sqlDeleteSnapshotComparison,
} from "../dbDrivers/sqlDeleteSnapshot";
import type { SQLiteAttachmentTarget } from "../dbDrivers/sqliteAttachmentTarget";
import type {
  ColumnTypeMeta,
  DriverMutationResult,
  IDBDriver,
  NoSqlDeleteObservation,
  PreparedObservedDelete,
  TransactionOperation,
} from "../dbDrivers/types";
import { pMapWithLimit } from "../utils/concurrency";
import { assertConnectionWritable } from "../utils/readOnlyGuards";
import { buildInsertRowOperation } from "./insertSql";
import { prepareInsertVerification } from "./insertVerification";
import {
  lockedTableMutationOptions,
  runLockedTableTransaction,
} from "./lockedTableMutation";
import {
  PersistedEditValidationError,
  validateInsertColumnNames,
  validatePersistedEditRecord,
} from "./persistedEditValidation";
import type {
  PreparedDeletePlan,
  PreparedInsertPlan,
  TableColumnsProvider,
} from "./tableDataContracts";
import { tableDataReference } from "./tableDataReference";
import {
  appendPrimaryKeyComparison,
  buildUpdateRowSql,
  coercePrimaryKeyValues,
  coerceRecord,
  filterWritableRecord,
  writableEntries,
} from "./updateSql";

const DELETE_VERIFICATION_CONCURRENCY_LIMIT = 8;

function coerceTableEditRecord(
  driver: IDBDriver,
  record: Record<string, unknown>,
  columnMetaByName: Map<string, ColumnTypeMeta>,
): Record<string, unknown> {
  if (!driver.coerceTableEditValue) {
    return coerceRecord(driver, record, columnMetaByName);
  }
  return Object.fromEntries(
    Object.entries(record).map(([name, value]) => {
      const column = columnMetaByName.get(name);
      if (!column) return [name, value];
      try {
        return [name, driver.coerceTableEditValue?.(value, column)];
      } catch (error) {
        throw new PersistedEditValidationError({
          columns: [name],
          message: error instanceof Error ? error.message : String(error),
        });
      }
    }),
  );
}

function primaryKeyIdentityPart(value: unknown): string | undefined {
  if (value instanceof Uint8Array) {
    return `bytes:${Buffer.from(value).toString("hex")}`;
  }
  if (value instanceof Date) {
    return `date:${value.getTime()}`;
  }
  if (value !== null && typeof value === "object") {
    try {
      return `object:${JSON.stringify(value)}`;
    } catch {
      return undefined;
    }
  }
  return `${typeof value}:${String(value)}`;
}

function uniquePrimaryKeyIdentities(
  primaryKeyValuesList: readonly Record<string, unknown>[],
): { uniqueIndexes: number[]; uniquePositions: number[] } {
  const positionByKey = new Map<string, number>();
  const uniqueIndexes: number[] = [];
  const uniquePositions = primaryKeyValuesList.map((primaryKeys, index) => {
    const parts = Object.keys(primaryKeys)
      .sort()
      .map((columnName) => {
        const part = primaryKeyIdentityPart(primaryKeys[columnName]);
        return part === undefined ? undefined : [columnName, part];
      });
    const key = parts.some((part) => part === undefined)
      ? undefined
      : JSON.stringify(parts);
    const existing = key === undefined ? undefined : positionByKey.get(key);
    if (existing !== undefined) {
      return existing;
    }
    const position = uniqueIndexes.push(index) - 1;
    if (key !== undefined) {
      positionByKey.set(key, position);
    }
    return position;
  });
  return { uniqueIndexes, uniquePositions };
}

function expandUniqueDeleteEvidence(
  evidence: DriverMutationResult,
  uniquePositions: readonly number[],
): DriverMutationResult {
  if (!evidence.rowOutcomes) {
    return evidence;
  }
  const outcomeByPosition = new Map<
    number,
    NonNullable<DriverMutationResult["rowOutcomes"]>[number]
  >();
  for (const outcome of evidence.rowOutcomes) {
    if (!outcomeByPosition.has(outcome.rowIndex)) {
      outcomeByPosition.set(outcome.rowIndex, outcome);
    }
  }
  return {
    ...evidence,
    rowOutcomes: uniquePositions.flatMap((position, rowIndex) => {
      const outcome = outcomeByPosition.get(position);
      return outcome ? [{ ...outcome, rowIndex }] : [];
    }),
  };
}

/**
 * A single INSERT the server rejected took no effect, unless the driver cannot
 * rule out changes that survive the rejection (a non-transactional MySQL
 * table, or a trigger that may have written elsewhere first).
 */
async function singleInsertRejection(
  driver: IDBDriver,
  plan: Pick<PreparedInsertPlan, "database" | "schema" | "table">,
  error: unknown,
): Promise<unknown> {
  if (!isServerReportedQueryError(error) || !driver.getFailedWriteEffectRisk) {
    return error;
  }
  try {
    const risk = await driver.getFailedWriteEffectRisk(
      plan.database,
      plan.schema,
      plan.table,
    );
    if (risk !== null) return error;
  } catch {
    return error;
  }
  return new MutationNotExecutedError(
    error instanceof Error ? error.message : String(error),
    error,
  );
}

export class TableMutationService {
  constructor(
    private readonly connectionManager: ConnectionManager,
    private readonly columnsProvider: TableColumnsProvider,
  ) {}
  async updateRow(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    primaryKeyValues: Record<string, unknown>,
    changes: Record<string, unknown>,
  ): Promise<void> {
    assertConnectionWritable(
      this.connectionManager,
      connectionId,
      "update data",
    );
    const { driver } = this.getConnectionDriver(connectionId);
    const columns = await this.columnsProvider.getColumns(
      connectionId,
      database,
      schema,
      table,
    );
    const columnMetaByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    const failure = validatePersistedEditRecord(
      driver,
      changes,
      columnMetaByName,
    );
    if (failure) throw new PersistedEditValidationError(failure);
    if (driver.updateRows) {
      driver.validateTableUpdates?.([{ changes }]);
      const writableChanges = filterWritableRecord(changes, columnMetaByName);
      if (Object.keys(writableChanges).length === 0) {
        return;
      }
      const primaryKeys = coercePrimaryKeyValues(
        driver,
        primaryKeyValues,
        columns,
      );
      const coercedChanges = coerceRecord(
        driver,
        writableChanges,
        columnMetaByName,
      );
      try {
        assertConnectionWritable(
          this.connectionManager,
          connectionId,
          "update data",
        );
        if (this.connectionManager.getDriver(connectionId) !== driver) {
          throw new Error(
            "Connection changed during mutation preflight. Prepare the changes again before retrying.",
          );
        }
      } catch (error) {
        throw new MutationNotExecutedError(
          error instanceof Error ? error.message : String(error),
          error,
        );
      }
      const result = await driver.updateRows({
        database,
        schema,
        table,
        updates: [
          {
            primaryKeys,
            changes: coercedChanges,
          },
        ],
      });
      const rowOutcome = result.updateRowOutcomes?.find(
        ({ rowIndex }) => rowIndex === 0,
      );
      if (rowOutcome?.status === "applied") {
        return;
      }
      if (rowOutcome?.status === "unknown") {
        throw new Error(
          "Update may have been applied. Refresh and verify the row before retrying.",
        );
      }
      if (rowOutcome?.status === "not_applied") {
        throw new Error(
          "Row not found — the row may have been modified or deleted by another user",
        );
      }
      if (result.affectedRows === 0) {
        throw new Error(
          "Row not found — the row may have been modified or deleted by another user",
        );
      }
      if (result.affectedRows !== 1) {
        throw new Error(
          "Update outcome is unknown. Refresh and verify the row before retrying.",
        );
      }
      return;
    }

    const operation = buildUpdateRowSql(
      driver,
      database,
      schema,
      table,
      primaryKeyValues,
      changes,
      columns,
    );
    if (!operation) {
      return;
    }
    try {
      const risk = await driver.getMutationAtomicityRisk?.(
        database,
        schema,
        table,
      );
      if (risk) {
        throw new Error(
          `UPDATE verification requires rollback support. ${risk}`,
        );
      }
      assertConnectionWritable(
        this.connectionManager,
        connectionId,
        "update data",
      );
      if (this.connectionManager.getDriver(connectionId) !== driver) {
        throw new Error(
          "Connection changed during mutation preflight. Prepare the changes again before retrying.",
        );
      }
    } catch (error) {
      throw new MutationNotExecutedError(
        error instanceof Error ? error.message : String(error),
        error,
      );
    }
    await runLockedTableTransaction(
      lockedTableMutationOptions(
        this.connectionManager,
        driver,
        connectionId,
        "update data",
        [{ database, schema, table, event: "UPDATE" }],
      ),
      (locked) =>
        driver.runTransaction(
          [{ ...operation, checkAffectedRows: true, expectedAffectedRows: 1 }],
          undefined,
          {
            database,
            ...locked,
          },
        ),
    );
  }
  async insertRow(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    values: Record<string, unknown>,
  ): Promise<void> {
    const plan = await this.prepareInsertRow(
      connectionId,
      database,
      schema,
      table,
      values,
    );
    await this.executePreparedInsertPlan(plan);
  }
  async prepareInsertRow(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    values: Record<string, unknown>,
  ): Promise<PreparedInsertPlan> {
    assertConnectionWritable(
      this.connectionManager,
      connectionId,
      "insert data",
    );
    const { driver } = this.getConnectionDriver(connectionId);
    const columns = await this.columnsProvider.getColumns(
      connectionId,
      database,
      schema,
      table,
    );
    const columnMetaByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    const unknownColumnFailure = validateInsertColumnNames(
      driver,
      values,
      columnMetaByName,
    );
    if (unknownColumnFailure) {
      throw new PersistedEditValidationError(unknownColumnFailure);
    }
    const failure = validatePersistedEditRecord(
      driver,
      values,
      columnMetaByName,
      "Insert",
    );
    if (failure) throw new PersistedEditValidationError(failure);
    if (driver.insertRow) {
      const writableValues = Object.fromEntries(
        writableEntries(values, columnMetaByName),
      );
      const coercedValues = coerceTableEditRecord(
        driver,
        writableValues,
        columnMetaByName,
      );
      const previewStatements = driver.buildMutationPreviewStatements
        ? await driver.buildMutationPreviewStatements(
            "insert",
            database,
            schema,
            table,
            { values: coercedValues },
          )
        : [
            driver.buildMutationPreviewStatement
              ? driver.buildMutationPreviewStatement(
                  "insert",
                  database,
                  schema,
                  table,
                  { values: coercedValues },
                )
              : `INSERT ${driver.qualifiedTableName(database, schema, table)} ${JSON.stringify(coercedValues)}`,
          ];
      return {
        connectionId,
        database,
        schema,
        table,
        mode: "driver",
        values: coercedValues,
        operation: {
          sql: "-- driver-hook-insert",
          params: [],
        },
        previewStatements,
        verificationCriteria: null,
      };
    }

    const writableValues = Object.fromEntries(
      writableEntries(values, columnMetaByName),
    );
    const coercedWritableValues = coerceRecord(
      driver,
      writableValues,
      columnMetaByName,
    );
    const primaryKeyColumns = columns
      .filter((column) => column.isPrimaryKey)
      .map((column) => column.name);
    const hasFullPrimaryKeyCriteria =
      primaryKeyColumns.length > 0 &&
      primaryKeyColumns.every(
        (columnName) => coercedWritableValues[columnName] !== undefined,
      );
    const verificationCriteria = hasFullPrimaryKeyCriteria
      ? Object.fromEntries(
          primaryKeyColumns.map((columnName) => [
            columnName,
            coercedWritableValues[columnName],
          ]),
        )
      : null;
    let insertPreviewColumns: ColumnTypeMeta[] = [];
    const operation = buildInsertRowOperation(
      driver,
      database,
      schema,
      table,
      values,
      columns,
      undefined,
      (columns) => {
        insertPreviewColumns = columns;
      },
    );
    const oracleLikeDriver = driver as {
      materializePreviewInsertSql?: (
        sql: string,
        params: readonly unknown[] | undefined,
        columns: readonly ColumnTypeMeta[],
      ) => string;
    };
    const verification = prepareInsertVerification(
      driver,
      this.connectionManager.getConnection(connectionId)?.type,
      database,
      schema,
      table,
      writableValues,
      columns,
      operation,
    );
    const previewSql =
      typeof oracleLikeDriver.materializePreviewInsertSql === "function"
        ? oracleLikeDriver.materializePreviewInsertSql(
            operation.sql,
            operation.params,
            insertPreviewColumns,
          )
        : driver.materializePreviewSql(operation.sql, operation.params);
    return {
      connectionId,
      database,
      schema,
      table,
      operation,
      previewStatements: [previewSql],
      verificationCriteria,
      verification,
    };
  }
  async executePreparedInsertPlan(plan: PreparedInsertPlan): Promise<void> {
    let driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>;
    try {
      assertConnectionWritable(
        this.connectionManager,
        plan.connectionId,
        "insert data",
      );
      driver = this.getConnectionDriver(plan.connectionId).driver;
    } catch (error) {
      throw new MutationNotExecutedError(
        error instanceof Error ? error.message : String(error),
        error,
      );
    }
    if (plan.mode === "driver") {
      if (!driver.insertRow) {
        throw new MutationNotExecutedError(
          "Insert is not supported by this driver.",
        );
      }
      const result = await driver.insertRow({
        database: plan.database,
        schema: plan.schema,
        table: plan.table,
        values: plan.values ?? {},
      });
      if (result.affectedRows === 0) {
        throw new Error(
          "Insert failed: the database reported 0 rows affected.",
        );
      }
      return;
    }

    if (plan.verification) {
      let risk: string | null | undefined;
      try {
        risk = await driver.getMutationAtomicityRisk?.(
          plan.database,
          plan.schema,
          plan.table,
        );
      } catch (error) {
        throw new MutationNotExecutedError(
          `Could not verify INSERT rollback support before execution. ${error instanceof Error ? error.message : String(error)}`,
          error,
        );
      }
      if (risk)
        throw new MutationNotExecutedError(
          `INSERT verification requires rollback support. ${risk}`,
        );
      try {
        assertConnectionWritable(
          this.connectionManager,
          plan.connectionId,
          "insert data",
        );
        if (this.connectionManager.getDriver(plan.connectionId) !== driver) {
          throw new Error(
            "Connection changed during mutation preflight. Prepare the changes again before retrying.",
          );
        }
      } catch (error) {
        throw new MutationNotExecutedError(
          error instanceof Error ? error.message : String(error),
          error,
        );
      }
      const verification = plan.verification;
      await runLockedTableTransaction(
        lockedTableMutationOptions(
          this.connectionManager,
          driver,
          plan.connectionId,
          "insert data",
          [
            {
              database: plan.database,
              schema: plan.schema,
              table: plan.table,
              event: "INSERT",
            },
          ],
        ),
        (locked) =>
          driver.runTransaction(
            [{ ...plan.operation, checkAffectedRows: true }],
            undefined,
            {
              database: plan.database,
              ...locked,
              ...(plan.sqliteAttachmentTarget
                ? { sqliteAttachmentTarget: plan.sqliteAttachmentTarget }
                : {}),
              verifications: [verification],
            },
          ),
      );
      return;
    }
    let result: Awaited<ReturnType<IDBDriver["query"]>>;
    try {
      result = await driver.query(plan.operation.sql, plan.operation.params, {
        database: plan.database,
        ...(plan.sqliteAttachmentTarget
          ? { sqliteAttachmentTarget: plan.sqliteAttachmentTarget }
          : {}),
      });
    } catch (error) {
      throw await singleInsertRejection(driver, plan, error);
    }
    if (result.error) throw new Error(result.error);
    const affectedRows = result.affectedRowsUnknown
      ? undefined
      : (result.affectedRows ?? result.rowCount);
    if (affectedRows !== undefined && affectedRows === 0) {
      throw new Error(
        "Insert failed: the database reported 0 rows affected. The row may have been rejected by a trigger or constraint.",
      );
    }
  }
  async deleteRows(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    primaryKeyValuesList: Record<string, unknown>[],
  ): Promise<void> {
    const plan = await this.prepareDeleteRowsPlan(
      connectionId,
      database,
      schema,
      table,
      primaryKeyValuesList,
    );
    if (!plan) {
      return;
    }
    await this.executePreparedDeletePlan(plan);
  }
  async prepareDeleteRowsPlan(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    primaryKeyValuesList: Record<string, unknown>[],
    observations?: readonly (SqlDeleteObservation | null)[],
    noSqlObservations?: readonly (NoSqlDeleteObservation | null)[],
  ): Promise<PreparedDeletePlan | null> {
    if (primaryKeyValuesList.length === 0) {
      return null;
    }
    assertConnectionWritable(
      this.connectionManager,
      connectionId,
      "delete data",
    );
    const { driver } = this.getConnectionDriver(connectionId);
    const backend = this.connectionManager.getConnection(connectionId)?.type;
    const observedBackend = observedNoSqlDeleteBackend(backend);
    const missingNoSqlObservation = () =>
      new Error(
        observedBackend
          ? noSqlDeleteObservationError[observedBackend]
          : MISSING_DELETE_OBSERVATION,
      );
    if (
      noSqlObservations &&
      (!driver.deleteRows || observedBackend === "dynamodb")
    )
      throw missingNoSqlObservation();
    const columns = await this.columnsProvider.getColumns(
      connectionId,
      database,
      schema,
      table,
    );
    const columnMetaByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    if (driver.deleteRows) {
      if (observations !== undefined) {
        throw new Error(MISSING_DELETE_OBSERVATION);
      }
      const coercedPrimaryKeyValuesList = primaryKeyValuesList.map(
        (criteria) => {
          return coercePrimaryKeyValues(driver, criteria, columns, "delete");
        },
      );
      const { uniqueIndexes, uniquePositions } = uniquePrimaryKeyIdentities(
        coercedPrimaryKeyValuesList,
      );
      const uniqueKeys = uniqueIndexes.map(
        (index) => coercedPrimaryKeyValuesList[index],
      );
      if (driver.assertTableRowMutationIdentity) {
        await driver.assertTableRowMutationIdentity(database, schema, table);
      }
      let observedPlan: PreparedObservedDelete | undefined;
      if (noSqlObservations) {
        if (
          !driver.prepareObservedDelete ||
          !observedBackend ||
          noSqlObservations.length !== primaryKeyValuesList.length
        ) {
          throw missingNoSqlObservation();
        }
        const uniqueObservations = uniqueIndexes.map((index) => {
          const observation = noSqlObservations[index];
          if (!observation) throw missingNoSqlObservation();
          return observation;
        });
        if (
          uniquePositions.some(
            (position, index) =>
              noSqlObservations[index] !== uniqueObservations[position],
          )
        ) {
          throw missingNoSqlObservation();
        }
        observedPlan = driver.prepareObservedDelete(
          { database, schema, table, primaryKeyValuesList: uniqueKeys },
          uniqueObservations,
        );
      }
      const previewKeys =
        backend === "redis" ? uniqueKeys : coercedPrimaryKeyValuesList;
      const previewStatements =
        observedPlan?.previewStatements ??
        (driver.buildMutationPreviewStatements
          ? await driver.buildMutationPreviewStatements(
              "delete",
              database,
              schema,
              table,
              {
                primaryKeyValuesList: previewKeys,
              },
            )
          : driver.buildMutationPreviewStatement
            ? [
                driver.buildMutationPreviewStatement(
                  "delete",
                  database,
                  schema,
                  table,
                  {
                    primaryKeyValuesList: previewKeys,
                  },
                ),
              ]
            : coercedPrimaryKeyValuesList.map(
                (criteria) =>
                  `DELETE ${driver.qualifiedTableName(database, schema, table)} ${JSON.stringify(criteria)}`,
              ));
      return {
        connectionId,
        database,
        schema,
        table,
        mode: "driver",
        executionMode: "sequential",
        primaryKeyValuesList: coercedPrimaryKeyValuesList,
        ...(observedPlan
          ? { observedDelete: { driver, plan: observedPlan } }
          : {}),
        rowIdentities: primaryKeyValuesList,
        operations: [],
        previewStatements,
        verificationCriteriaList: uniqueKeys,
      };
    }

    const qualifiedTableName = tableDataReference(
      driver,
      database,
      schema,
      table,
      columns,
    );
    const primaryKeyColumns = columns.filter((column) => column.isPrimaryKey);
    if (primaryKeyColumns.length === 0) {
      throw new Error(
        "Delete requires a primary key so the affected rows can be targeted safely.",
      );
    }
    const primaryKeyColumnNames = primaryKeyColumns.map(
      (column) => column.name,
    );
    const allCoercedPrimaryKeys = primaryKeyValuesList.map((row) => {
      const coerced = coercePrimaryKeyValues(driver, row, columns, "delete");
      const normalizedPrimaryKeys = Object.fromEntries(
        primaryKeyColumnNames.map((columnName) => [
          columnName,
          coerced[columnName],
        ]),
      );
      return normalizedPrimaryKeys;
    });
    const { uniqueIndexes, uniquePositions } = uniquePrimaryKeyIdentities(
      allCoercedPrimaryKeys,
    );
    const coercedPrimaryKeys = uniqueIndexes.map(
      (index) => allCoercedPrimaryKeys[index],
    );
    if (coercedPrimaryKeys.length === 0) {
      return null;
    }
    const guarded = observations !== undefined;
    const snapshot = guarded
      ? buildSqlDeleteSnapshot(backend, driver, columns)
      : undefined;
    if (guarded) {
      if (!snapshot || observations.length !== primaryKeyValuesList.length) {
        throw new Error(MISSING_DELETE_OBSERVATION);
      }
      for (const [index, observation] of observations.entries()) {
        if (
          !observation ||
          observation.shape !== snapshot.shape ||
          observation.values.length !== snapshot.expressions.length ||
          ![...observation.values].every(
            (value) =>
              typeof value === "string" && snapshot.valuePattern.test(value),
          )
        ) {
          throw new Error(MISSING_DELETE_OBSERVATION);
        }
        const first = observations[uniqueIndexes[uniquePositions[index]]];
        if (
          !first ||
          observation.values.some((value, i) => value !== first.values[i])
        ) {
          throw new Error(MISSING_DELETE_OBSERVATION);
        }
      }
    }
    const operations =
      !guarded &&
      primaryKeyColumnNames.length === 1 &&
      !driver.buildPrimaryKeyComparison?.(
        primaryKeyColumns[0],
        coercedPrimaryKeys[0][primaryKeyColumnNames[0]],
        1,
      ) &&
      (backend === "pg" ||
        backend === "sqlite" ||
        backend === "mssql" ||
        backend === "oracle")
        ? this.buildDeleteUniqueKeyBatchOperations(
            driver,
            qualifiedTableName,
            columnMetaByName,
            primaryKeyColumnNames[0],
            coercedPrimaryKeys,
          )
        : this.buildDeletePrimaryKeyOperations(
            driver,
            qualifiedTableName,
            columnMetaByName,
            coercedPrimaryKeys,
            snapshot && observations
              ? (index, parameters) =>
                  snapshot.expressions.map((expression, i) => {
                    const value = observations[uniqueIndexes[index]]?.values[i];
                    if (value === undefined)
                      throw new Error(MISSING_DELETE_OBSERVATION);
                    parameters.push(value);
                    return sqlDeleteSnapshotComparison(
                      backend,
                      expression,
                      parameters.length,
                    );
                  })
              : undefined,
            snapshot?.oracleLobLock,
          );
    if (operations.length > 1) {
      const atomicityRisk = await driver.getMutationAtomicityRisk?.(
        database,
        schema,
        table,
      );
      if (atomicityRisk) {
        throw new Error(atomicityRisk);
      }
    }
    return {
      connectionId,
      database,
      schema,
      table,
      executionMode: "transaction",
      rowIdentities: primaryKeyValuesList,
      operations,
      previewStatements: operations.map((operation) =>
        driver.materializePreviewSql(operation.sql, operation.params),
      ),
      verificationCriteriaList: coercedPrimaryKeys,
      ...(driver.getTableDataReference
        ? { sqlTableReference: qualifiedTableName }
        : {}),
    };
  }
  async executePreparedDeletePlan(plan: PreparedDeletePlan): Promise<void> {
    const identities = plan.rowIdentities ?? plan.verificationCriteriaList;
    let driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>;
    try {
      assertConnectionWritable(
        this.connectionManager,
        plan.connectionId,
        "delete data",
      );
      driver = this.getConnectionDriver(plan.connectionId).driver;
    } catch (error) {
      throw new DeleteExecutionError(
        unattemptedDeleteResult(
          identities,
          error instanceof Error ? error.message : String(error),
        ),
      );
    }
    if (plan.mode === "driver") {
      if (!driver.deleteRows) {
        throw new DeleteExecutionError(
          unattemptedDeleteResult(
            identities,
            "Delete is not supported by this driver.",
          ),
        );
      }
      if (plan.observedDelete && plan.observedDelete.driver !== driver) {
        throw new DeleteExecutionError(
          unattemptedDeleteResult(
            identities,
            "Connection changed after the delete preview. Refresh the table and try again.",
          ),
        );
      }
      const primaryKeyValuesList = plan.primaryKeyValuesList ?? [];
      const { uniqueIndexes, uniquePositions } =
        uniquePrimaryKeyIdentities(primaryKeyValuesList);
      try {
        const result = plan.observedDelete
          ? await plan.observedDelete.plan.execute()
          : await driver.deleteRows({
              database: plan.database,
              schema: plan.schema,
              table: plan.table,
              primaryKeyValuesList: uniqueIndexes.map(
                (index) => primaryKeyValuesList[index],
              ),
            });
        const outcome = buildDeleteResult(
          identities,
          expandUniqueDeleteEvidence(result, uniquePositions),
        );
        if (!outcome.success) throw new DeleteExecutionError(outcome);
      } catch (error) {
        if (error instanceof DeleteExecutionError) throw error;
        if (isMutationNotExecutedError(error)) {
          throw new DeleteExecutionError(
            unattemptedDeleteResult(
              identities,
              error instanceof Error ? error.message : String(error),
            ),
          );
        }
        const evidence = getDeleteEvidence(error);
        throw new DeleteExecutionError(
          buildDeleteResult(
            identities,
            evidence
              ? expandUniqueDeleteEvidence(evidence, uniquePositions)
              : { affectedRows: 0 },
            error instanceof Error ? error.message : String(error),
          ),
        );
      }
      return;
    }

    try {
      const risk = await driver.getMutationAtomicityRisk?.(
        plan.database,
        plan.schema,
        plan.table,
      );
      if (risk) {
        throw new Error(
          `DELETE verification requires rollback support. ${risk}`,
        );
      }
      assertConnectionWritable(
        this.connectionManager,
        plan.connectionId,
        "delete data",
      );
      if (this.connectionManager.getDriver(plan.connectionId) !== driver) {
        throw new Error(
          "Connection changed during mutation preflight. Prepare the changes again before retrying.",
        );
      }
    } catch (error) {
      throw new DeleteExecutionError(
        unattemptedDeleteResult(
          identities,
          error instanceof Error ? error.message : String(error),
        ),
      );
    }

    let committed = false;
    try {
      await runLockedTableTransaction(
        lockedTableMutationOptions(
          this.connectionManager,
          driver,
          plan.connectionId,
          "delete data",
          [
            {
              database: plan.database,
              schema: plan.schema,
              table: plan.table,
              event: "DELETE",
            },
          ],
        ),
        (locked) =>
          driver.runTransaction(plan.operations, undefined, {
            database: plan.database,
            ...locked,
            ...(plan.sqliteAttachmentTarget
              ? { sqliteAttachmentTarget: plan.sqliteAttachmentTarget }
              : {}),
          }),
      );
      committed = true;
      const columns = await this.columnsProvider.getColumns(
        plan.connectionId,
        plan.database,
        plan.schema,
        plan.table,
      );
      await this.verifyRowsDeleted(
        driver,
        plan.database,
        plan.schema,
        plan.table,
        columns,
        plan.verificationCriteriaList,
        plan.sqliteAttachmentTarget,
        plan.sqlTableReference,
      );
    } catch (error) {
      if (!committed && isMutationNotExecutedError(error)) {
        throw new DeleteExecutionError(
          unattemptedDeleteResult(
            identities,
            error instanceof Error ? error.message : String(error),
          ),
        );
      }
      throw new DeleteExecutionError(
        buildDeleteResult(
          plan.rowIdentities ?? plan.verificationCriteriaList,
          {
            affectedRows: committed ? plan.verificationCriteriaList.length : 0,
          },
          error instanceof Error ? error.message : String(error),
          committed ? { committed: true } : undefined,
        ),
      );
    }
  }
  private async verifyRowsDeleted(
    driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>,
    database: string,
    schema: string,
    table: string,
    columns: ColumnTypeMeta[],
    criteriaList: Record<string, unknown>[],
    sqliteAttachmentTarget?: SQLiteAttachmentTarget,
    sqlTableReference?: string,
  ): Promise<void> {
    if (criteriaList.length === 0) return;
    const from =
      sqlTableReference ??
      tableDataReference(driver, database, schema, table, columns);
    const existenceChecks = await pMapWithLimit(
      criteriaList,
      DELETE_VERIFICATION_CONCURRENCY_LIMIT,
      async (criteria) =>
        await this.rowExistsByCriteria(
          driver,
          database,
          from,
          columns,
          criteria,
          sqliteAttachmentTarget,
        ),
    );
    if (existenceChecks.some((exists) => exists)) {
      throw new Error(
        "Delete verification failed: at least one row is still visible after delete.",
      );
    }
  }
  private async rowExistsByCriteria(
    driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>,
    database: string,
    from: string,
    columns: ColumnTypeMeta[],
    criteria: Record<string, unknown>,
    sqliteAttachmentTarget?: SQLiteAttachmentTarget,
  ): Promise<boolean> {
    const criteriaEntries = Object.entries(criteria);
    if (criteriaEntries.length === 0) {
      return false;
    }
    const columnMetaByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    const parameters: unknown[] = [];
    const whereParts = criteriaEntries.map(([columnName, value]) =>
      appendPrimaryKeyComparison(
        driver,
        columnMetaByName.get(columnName) ?? columnName,
        value,
        parameters,
      ),
    );
    const result = await driver.query(
      `SELECT 1 FROM ${from} WHERE ${whereParts.join(" AND ")}`,
      parameters,
      {
        database,
        ...(sqliteAttachmentTarget ? { sqliteAttachmentTarget } : {}),
      },
    );
    if (result.error) throw new Error(result.error);
    return result.rows.length > 0;
  }
  private buildDeleteUniqueKeyBatchOperations(
    driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>,
    qualifiedTableName: string,
    columnMetaByName: Map<string, ColumnTypeMeta>,
    primaryKeyColumn: string,
    rows: Record<string, unknown>[],
  ): TransactionOperation[] {
    const column = columnMetaByName.get(primaryKeyColumn);
    const key = driver.quoteIdentifier(primaryKeyColumn);
    const values = rows.map((row) => row[primaryKeyColumn]);
    const chunkSize = 500;
    const operations: TransactionOperation[] = [];
    for (let index = 0; index < values.length; index += chunkSize) {
      const chunk = values.slice(index, index + chunkSize);
      const placeholders = chunk
        .map((_, placeholderIndex) =>
          column
            ? driver.buildInsertValueExpr(column, placeholderIndex + 1)
            : "?",
        )
        .join(", ");
      operations.push({
        sql: `DELETE FROM ${qualifiedTableName} WHERE ${key} IN (SELECT ${key} FROM ${qualifiedTableName} WHERE ${key} IN (${placeholders}) GROUP BY ${key} HAVING COUNT(*) = 1)`,
        params: chunk,
        expectedAffectedRows: chunk.length,
      });
    }
    return operations;
  }
  private buildDeletePrimaryKeyOperations(
    driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>,
    qualifiedTableName: string,
    columnMetaByName: Map<string, ColumnTypeMeta>,
    rows: Record<string, unknown>[],
    appendObservation?: (rowIndex: number, parameters: unknown[]) => string[],
    oracleLobLock?: boolean,
  ): TransactionOperation[] {
    return rows.map((row, rowIndex) => {
      const parameters: unknown[] = [];
      const whereParts = Object.entries(row).map(([columnName, value]) =>
        appendPrimaryKeyComparison(
          driver,
          columnMetaByName.get(columnName) ?? columnName,
          value,
          parameters,
        ),
      );
      const oracleDeleteRowLock = oracleLobLock
        ? {
            sql: `SELECT 1 FROM ${qualifiedTableName} WHERE ${whereParts.join(" AND ")} FOR UPDATE`,
            params: [...parameters],
          }
        : undefined;
      if (appendObservation) {
        whereParts.push(...appendObservation(rowIndex, parameters));
      }
      return {
        sql: `DELETE FROM ${qualifiedTableName} WHERE ${whereParts.join(" AND ")}`,
        params: parameters,
        expectedAffectedRows: 1,
        ...(appendObservation ? { guardedDelete: true } : {}),
        ...(oracleDeleteRowLock ? { oracleDeleteRowLock } : {}),
      };
    });
  }
  private getConnectionDriver(connectionId: string): {
    driver: NonNullable<ReturnType<ConnectionManager["getDriver"]>>;
  } {
    const reconnectBlock =
      this.connectionManager.getAutomaticReconnectBlockReason?.(connectionId);
    if (reconnectBlock) throw new Error(reconnectBlock);
    const connection = this.connectionManager.getConnection(connectionId);
    const driver = this.connectionManager.getDriver(connectionId);
    if (!connection || !driver) {
      throw new Error(`[RapiDB] Not connected: ${connectionId}`);
    }
    return { driver };
  }
}
