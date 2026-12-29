import {
  noSqlDeleteObservationError,
  observedNoSqlDeleteBackend,
} from "../../shared/noSqlDeleteObservation";
import {
  MISSING_DELETE_OBSERVATION,
  type SqlDeleteObservation,
} from "../../shared/sqlDeleteObservation";
import { tableWriteBlockReason } from "../../shared/tableTypes";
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
  mutationNotSent,
} from "../dbDrivers/mutationExecutionState";
import {
  isQueryNotSent,
  isServerReportedQueryError,
} from "../dbDrivers/queryErrorOutcome";
import {
  buildSqlDeleteSnapshot,
  sqlDeleteColumnGuard,
  sqlDeleteSnapshotComparison,
} from "../dbDrivers/sqlDeleteSnapshot";
import type { SQLiteAttachmentTarget } from "../dbDrivers/sqliteAttachmentTarget";
import type {
  ColumnTypeMeta,
  DriverMutationResult,
  IDBDriver,
  NoSqlDeleteObservation,
  PreparedObservedDelete,
  SqlDriver,
  TransactionOperation,
} from "../dbDrivers/types";
import {
  generatedTableReadOptions,
  isSqlDriver,
  TABLE_PROJECTION,
} from "../dbDrivers/types";
import { pMapWithLimit } from "../utils/concurrency";
import { errorMessage } from "../utils/errorHandling";
import { assertConnectionWritable } from "../utils/readOnlyGuards";
import { buildInsertRowOperation } from "./insertSql";
import { prepareInsertVerification } from "./insertVerification";
import {
  assertDriverStillWritable,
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
import { notExecutedTransactionMessage } from "./tableMutationExecution";
import {
  appendPrimaryKeyComparison,
  coercePrimaryKeyValues,
  coerceRecord,
  filterWritableRecord,
  VERIFICATION_BATCH_BYTES,
  verificationBindBytes,
} from "./updateSql";

const DELETE_VERIFICATION_CONCURRENCY_LIMIT = 8;
const DELETE_VERIFICATION_BATCH_SIZE = 64;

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
          message: errorMessage(error),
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
  if (isQueryNotSent(error)) return mutationNotSent(error);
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
  return mutationNotSent(error);
}

export class TableMutationService {
  constructor(
    private readonly connectionManager: ConnectionManager,
    private readonly columnsProvider: TableColumnsProvider,
  ) {}
  async prepareInsertRow(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    values: Record<string, unknown>,
  ): Promise<PreparedInsertPlan> {
    const driver = this.requireWritableDriver(connectionId, "insert data");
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
    const writableValues = filterWritableRecord(values, columnMetaByName);
    if (driver.insertRow || !isSqlDriver(driver)) {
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
    const written = { sql: operation.sql, params: operation.params };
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
    // The values an INSERT returns for the check say nothing about the edit.
    const shown = verification?.identity?.returned ? written : operation;
    const previewSql =
      typeof oracleLikeDriver.materializePreviewInsertSql === "function"
        ? oracleLikeDriver.materializePreviewInsertSql(
            shown.sql,
            shown.params,
            insertPreviewColumns,
          )
        : driver.materializePreviewSql(shown.sql, shown.params);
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
  /** Returns a warning about an insert that succeeded. */
  async executePreparedInsertPlan(
    plan: PreparedInsertPlan,
  ): Promise<string | undefined> {
    const manager = this.connectionManager;
    let driver: IDBDriver;
    try {
      driver = this.requireWritableDriver(plan.connectionId, "insert data");
    } catch (error) {
      throw mutationNotSent(error);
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
      return result.warning;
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
          `Could not verify INSERT rollback support before execution. ${errorMessage(error)}`,
          error,
        );
      }
      if (risk)
        throw new MutationNotExecutedError(
          `INSERT verification requires rollback support. ${risk}`,
        );
      try {
        assertDriverStillWritable(
          manager,
          driver,
          plan.connectionId,
          "insert data",
        );
      } catch (error) {
        throw mutationNotSent(error);
      }
      const verification = plan.verification;
      await runLockedTableTransaction(
        lockedTableMutationOptions(
          manager,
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
    const driver = this.requireWritableDriver(connectionId, "delete data");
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
    const blocked = tableWriteBlockReason(columns);
    if (blocked) throw new Error(`Nothing was deleted. ${blocked}`);
    const columnMetaByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    if (driver.deleteRows || !isSqlDriver(driver)) {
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
              ? (index, parameters) => [
                  ...snapshot.expressions.map((expression, i) => {
                    const value = observations[uniqueIndexes[index]]?.values[i];
                    if (value === undefined)
                      throw new Error(MISSING_DELETE_OBSERVATION);
                    parameters.push(value);
                    return sqlDeleteSnapshotComparison(
                      backend,
                      expression,
                      parameters.length,
                    );
                  }),
                  sqlDeleteColumnGuard(
                    backend,
                    driver,
                    { database, schema, table },
                    columns.length,
                    parameters,
                  ),
                ]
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
  /** Returns a warning about a delete that succeeded. */
  async executePreparedDeletePlan(
    plan: PreparedDeletePlan,
  ): Promise<string | undefined> {
    const manager = this.connectionManager;
    const identities = plan.rowIdentities ?? plan.verificationCriteriaList;
    const unattempted = (message: string) =>
      new DeleteExecutionError(unattemptedDeleteResult(identities, message));
    let driver: IDBDriver;
    try {
      driver = this.requireWritableDriver(plan.connectionId, "delete data");
    } catch (error) {
      throw unattempted(errorMessage(error));
    }
    if (plan.mode === "driver") {
      if (!driver.deleteRows) {
        throw unattempted("Delete is not supported by this driver.");
      }
      if (plan.observedDelete && plan.observedDelete.driver !== driver) {
        throw unattempted(
          "Connection changed after the delete preview. Refresh the table and try again.",
        );
      }
      const primaryKeyValuesList = plan.primaryKeyValuesList ?? [];
      const { uniqueIndexes, uniquePositions } =
        uniquePrimaryKeyIdentities(primaryKeyValuesList);
      try {
        // Always through the driver: its wrapper adds the time limit.
        const result = await driver.deleteRows({
          database: plan.database,
          schema: plan.schema,
          table: plan.table,
          primaryKeyValuesList: uniqueIndexes.map(
            (index) => primaryKeyValuesList[index],
          ),
          ...(plan.observedDelete
            ? { observed: plan.observedDelete.plan }
            : {}),
        });
        const outcome = buildDeleteResult(
          identities,
          expandUniqueDeleteEvidence(result, uniquePositions),
        );
        if (!outcome.success) {
          if (outcome.error && result.warning)
            outcome.error = `${outcome.error} ${result.warning}`;
          throw new DeleteExecutionError(outcome);
        }
        return result.warning;
      } catch (error) {
        if (error instanceof DeleteExecutionError) throw error;
        if (isMutationNotExecutedError(error)) {
          throw unattempted(errorMessage(error));
        }
        const evidence = getDeleteEvidence(error);
        throw new DeleteExecutionError(
          buildDeleteResult(
            identities,
            evidence
              ? expandUniqueDeleteEvidence(evidence, uniquePositions)
              : { affectedRows: 0 },
            errorMessage(error),
          ),
        );
      }
    }
    if (!isSqlDriver(driver)) {
      throw unattempted("Delete is not supported by this driver.");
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
      assertDriverStillWritable(
        manager,
        driver,
        plan.connectionId,
        "delete data",
      );
    } catch (error) {
      throw unattempted(errorMessage(error));
    }

    // Every driver compares each statement's server-reported count with
    // expectedAffectedRows and rolls back on a mismatch, so after COMMIT the
    // database reported exactly their sum. Without an expectation it is unknown.
    const affectedRows = plan.operations.every(
      (operation) => operation.expectedAffectedRows !== undefined,
    )
      ? plan.operations.reduce(
          (sum, operation) => sum + (operation.expectedAffectedRows ?? 0),
          0,
        )
      : undefined;
    let committed = false;
    try {
      await runLockedTableTransaction(
        lockedTableMutationOptions(
          manager,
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
        throw unattempted(notExecutedTransactionMessage(error));
      }
      throw new DeleteExecutionError(
        buildDeleteResult(
          identities,
          { affectedRows: committed ? (affectedRows ?? 0) : 0 },
          errorMessage(error),
          committed
            ? { committed: true, countUnknown: affectedRows === undefined }
            : undefined,
        ),
      );
    }
  }
  private async verifyRowsDeleted(
    driver: SqlDriver,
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
    // The outcome only depends on whether *any* key survived. Keep each
    // driver's exact comparison (including composite keys and type guards).
    const columnMap = new Map(columns.map((column) => [column.name, column]));
    const batches: { predicates: string[]; params: unknown[] }[] = [];
    let batch = { predicates: [] as string[], params: [] as unknown[] };
    const budget =
      VERIFICATION_BATCH_BYTES -
      Buffer.byteLength(`SELECT 1 FROM ${from} WHERE `);
    let bytes = 0;
    for (const criteria of criteriaList) {
      const entries = Object.entries(criteria);
      if (!entries.length) continue;
      const predicate = (params: unknown[]) =>
        entries
          .map(([name, value]) =>
            appendPrimaryKeyComparison(
              driver,
              columnMap.get(name) ?? name,
              value,
              params,
            ),
          )
          .join(" AND ");
      const offset = batch.params.length;
      let sql = predicate(batch.params);
      // Bound both the bind count and the expanded MySQL text protocol
      // payload. Leave unusually large/structured keys on their own.
      const size =
        Buffer.byteLength(sql) +
        6 +
        verificationBindBytes(batch.params.slice(offset));
      if (
        batch.predicates.length &&
        (batch.predicates.length >= DELETE_VERIFICATION_BATCH_SIZE ||
          batch.params.length > 900 ||
          bytes + size > budget)
      ) {
        batch.params.length = offset;
        batches.push(batch);
        batch = { predicates: [], params: [] };
        bytes = 0;
        sql = predicate(batch.params);
      }
      batch.predicates.push(sql);
      bytes += size;
    }
    if (batch.predicates.length) batches.push(batch);
    const existenceChecks = await pMapWithLimit(
      batches,
      DELETE_VERIFICATION_CONCURRENCY_LIMIT,
      async ({ predicates, params }) => {
        const where =
          predicates.length === 1
            ? predicates[0]
            : `(${predicates.join(") OR (")})`;
        const result = await driver.query(
          `SELECT 1 FROM ${from} WHERE ${where}`,
          params,
          {
            [TABLE_PROJECTION]: "number",
            ...generatedTableReadOptions(columns),
            database,
            ...(sqliteAttachmentTarget ? { sqliteAttachmentTarget } : {}),
          },
        );
        if (result.error) throw new Error(result.error);
        return result.rows.length > 0;
      },
    );
    if (existenceChecks.some((exists) => exists)) {
      throw new Error(
        "Delete verification failed: at least one row is still visible after delete.",
      );
    }
  }
  private buildDeleteUniqueKeyBatchOperations(
    driver: SqlDriver,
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
    driver: SqlDriver,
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
  private requireWritableDriver(
    connectionId: string,
    action: string,
  ): IDBDriver {
    assertConnectionWritable(this.connectionManager, connectionId, action);
    const reconnectBlock =
      this.connectionManager.getAutomaticReconnectBlockReason(connectionId);
    if (reconnectBlock) throw new Error(reconnectBlock);
    const connection = this.connectionManager.getConnection(connectionId);
    const driver = this.connectionManager.getDriver(connectionId);
    if (!connection || !driver) {
      throw new Error(`[RapiDB] Not connected: ${connectionId}`);
    }
    return driver;
  }
}
