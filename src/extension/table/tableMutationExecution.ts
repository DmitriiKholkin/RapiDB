import type {
  ApplyResultPayload,
  ApplyRowOutcome,
} from "../../shared/webviewContracts";
import type { ConnectionManager } from "../connectionManager";
import { isMutationNotExecutedError } from "../dbDrivers/mutationExecutionState";
import { canonicalizeExactNumeric } from "../dbDrivers/numericUtils";
import { isPostgresStatementRejectedAndRolledBack } from "../dbDrivers/postgresStatementRejection";
import { sqliteTableSchema } from "../dbDrivers/sqliteAttachmentTarget";
import { TransactionVerificationError } from "../dbDrivers/transactionVerification";
import type {
  ColumnTypeMeta,
  DriverMutationResult,
  DriverUpdateRowOutcome,
  IDBDriver,
  MutationSqlExpression,
  SqlDriver,
  TransactionOperation,
  TransactionOptions,
  TransactionVerification,
} from "../dbDrivers/types";
import { isSqlDriver } from "../dbDrivers/types";
import { DriverUpdateRowsError } from "../dbDrivers/updateRowOutcomes";
import { normalizeUnknownError } from "../utils/errorHandling";
import { assertConnectionWritable } from "../utils/readOnlyGuards";
import {
  capturedKeyExpression,
  oracleCapturedIdentityComparison,
  oracleInsertIdentity,
} from "./insertIdentitySql";
import {
  assertDriverStillWritable,
  lockedTableMutationOptions,
  runLockedTableTransaction,
} from "./lockedTableMutation";
import {
  applyRowTypeHints,
  buildPrevalidationFailedResult,
  validatePersistedEditRecord,
} from "./persistedEditValidation";
import type {
  PreparedApplyPlan,
  PreparedApplyPlanResult,
  PreparedInsertPlan,
  RowUpdate,
  VerificationTarget,
} from "./tableDataContracts";
import { tableDataReference } from "./tableDataReference";
import {
  appendPrimaryKeyComparison,
  buildUpdateRowSql,
  coercePrimaryKeyValues,
  coerceRecord,
  filterWritableRecord,
  VERIFICATION_BATCH_BYTES,
  verificationBindBytes,
  verificationProjection,
} from "./updateSql";

const ATOMIC_APPLY_REFUSAL =
  "This backend cannot guarantee an atomic multi-operation apply. Apply one row at a time.";

export function getAtomicApplyRefusal(
  driver: Pick<IDBDriver, "supportsAtomicUpdateRows"> | undefined,
  apply: PreparedApplyPlan | null,
  inserts: readonly PreparedInsertPlan[],
): string | null {
  if (
    apply?.mode !== "driver" &&
    !inserts.some((plan) => plan.mode === "driver")
  ) {
    return null;
  }
  if (
    apply?.mode === "driver" &&
    inserts.length === 0 &&
    driver?.supportsAtomicUpdateRows === true
  ) {
    return null;
  }
  return ATOMIC_APPLY_REFUSAL;
}

export async function executeAtomicSqlApplyPlan(
  connectionManager: ConnectionManager,
  apply: PreparedApplyPlan | null,
  inserts: readonly PreparedInsertPlan[],
): Promise<ApplyResultPayload> {
  const connectionId = apply?.connectionId ?? inserts[0]?.connectionId;
  if (!connectionId) {
    return { success: true, rowOutcomes: [] };
  }
  const atomicApplyRefusal = getAtomicApplyRefusal(
    connectionManager.getDriver(connectionId),
    apply,
    inserts,
  );
  if (atomicApplyRefusal) {
    return { success: false, error: atomicApplyRefusal };
  }
  if (apply?.mode === "driver") {
    return executePreparedApplyPlan(connectionManager, apply);
  }
  let executionStarted = false;
  try {
    assertConnectionWritable(connectionManager, connectionId, "apply changes");
    const driver = connectionManager.getDriver(connectionId);
    if (!driver) {
      return { success: false, error: "Not connected" };
    }
    if (!isSqlDriver(driver)) {
      return { success: false, error: ATOMIC_APPLY_REFUSAL };
    }
    const database = apply?.database ?? inserts[0]?.database;
    const sqliteAttachmentTarget =
      apply?.sqliteAttachmentTarget ?? inserts[0]?.sqliteAttachmentTarget;
    const sameAttachment = (plan: PreparedApplyPlan | PreparedInsertPlan) =>
      plan.sqliteAttachmentTarget?.schema === sqliteAttachmentTarget?.schema &&
      plan.sqliteAttachmentTarget?.generation ===
        sqliteAttachmentTarget?.generation;
    if (
      (apply &&
        (apply.connectionId !== connectionId || !sameAttachment(apply))) ||
      inserts.some(
        (plan) =>
          plan.connectionId !== connectionId ||
          plan.database !== database ||
          !sameAttachment(plan),
      )
    ) {
      throw new Error(
        "An atomic apply must target one connection and database.",
      );
    }
    const options = apply
      ? buildTransactionOptions(driver, apply)
      : { database };
    const insertVerifications = inserts.flatMap((plan, index) =>
      plan.verification
        ? [
            {
              ...plan.verification,
              rowIndex: -1 - index,
              ...(plan.verification.identity
                ? {
                    identity: {
                      ...plan.verification.identity,
                      operationIndex: index,
                    },
                  }
                : {}),
            },
          ]
        : [],
    );
    const verifications = [
      ...insertVerifications,
      ...(options.verifications ?? []).map((verification) =>
        verification.identity
          ? {
              ...verification,
              identity: {
                ...verification.identity,
                operationIndex:
                  verification.identity.operationIndex + inserts.length,
              },
            }
          : verification,
      ),
    ];
    const operations = [
      ...inserts.map((plan) => ({
        ...plan.operation,
        checkAffectedRows: true,
      })),
      ...(apply?.operations ?? []),
    ];
    const targets = [
      ...(apply && apply.operations.length > 0
        ? [
            {
              database: apply.database,
              schema: apply.schema,
              table: apply.table,
              event: "UPDATE" as const,
              verification: "UPDATE" as const,
            },
          ]
        : []),
      ...inserts.map((plan) => ({
        database: plan.database,
        schema: plan.schema,
        table: plan.table,
        event: "INSERT" as const,
        ...(plan.verification ? { verification: "INSERT" as const } : {}),
      })),
    ];
    await assertMutationRollbackSupport(driver, targets, operations.length);
    assertDriverStillWritable(
      connectionManager,
      driver,
      connectionId,
      "apply changes",
    );
    executionStarted = true;
    await runLockedTableTransaction(
      lockedTableMutationOptions(
        connectionManager,
        driver,
        connectionId,
        "apply changes",
        targets,
      ),
      (locked) =>
        driver.runTransaction(operations, undefined, {
          ...options,
          ...locked,
          ...(sqliteAttachmentTarget ? { sqliteAttachmentTarget } : {}),
          ...(verifications.length ? { verifications } : {}),
        }),
    );
    return {
      ...(apply
        ? appliedPlanResult(apply)
        : { success: true, rowOutcomes: [] }),
      insertApplied: inserts.length > 0,
    };
  } catch (error: unknown) {
    if (error instanceof TransactionVerificationError && apply) {
      return verificationFailedResult(apply, error);
    }
    if (error instanceof TransactionVerificationError) {
      return {
        success: false,
        error: error.rollbackConfirmed
          ? error.message
          : `${error.message} Transaction outcome is unknown. Refresh and verify before retrying.`,
        changesPossible: !error.rollbackConfirmed,
        outcomeUnknown: !error.rollbackConfirmed,
        rowOutcomes: [],
      };
    }
    return transactionFailedResult(
      connectionManager,
      connectionId,
      error,
      executionStarted,
      apply?.updates ?? [],
    );
  }
}
export function prepareApplyChangesPlan(
  connectionManager: ConnectionManager,
  connectionId: string,
  database: string,
  schema: string,
  table: string,
  updates: RowUpdate[],
  columns: ColumnTypeMeta[],
): PreparedApplyPlanResult {
  if (updates.length === 0) {
    return { executable: false, result: { success: true, rowOutcomes: [] } };
  }
  assertConnectionWritable(connectionManager, connectionId, "apply changes");
  const driver = connectionManager.getDriver(connectionId);
  if (!driver) {
    return {
      executable: false,
      result: { success: false, error: "Not connected" },
    };
  }

  const columnMap = new Map(columns.map((column) => [column.name, column]));
  const failures = updates.map((update) =>
    validatePersistedEditRecord(
      driver,
      update.changes,
      applyRowTypeHints(driver, columnMap, update.originalTypes),
    ),
  );
  if (failures.some(Boolean)) {
    return {
      executable: false,
      result: buildPrevalidationFailedResult(failures),
    };
  }
  driver.validateTableUpdates?.(updates);
  const primaryKeysByRow = updates.map((update) =>
    Object.keys(filterWritableRecord(update.changes, columnMap)).length > 0
      ? coercePrimaryKeyValues(driver, update.primaryKeys, columns)
      : null,
  );

  if (driver.updateRows || !isSqlDriver(driver)) {
    const skippedRows = new Set<number>();
    const coercedUpdates = updates.map((update, rowIndex) => {
      const rowColumnMap = applyRowTypeHints(
        driver,
        columnMap,
        update.originalTypes,
      );
      const writableChanges = filterWritableRecord(
        update.changes,
        rowColumnMap,
      );
      if (Object.keys(writableChanges).length === 0) {
        skippedRows.add(rowIndex);
      }
      return {
        primaryKeys:
          primaryKeysByRow[rowIndex] ??
          coerceRecord(driver, update.primaryKeys, columnMap),
        changes: Object.fromEntries(
          Object.entries(writableChanges).map(([name, value]) => {
            const column = rowColumnMap.get(name);
            const rowTypeHint = update.originalTypes?.[name];
            const hasRowTypeHint =
              rowTypeHint !== undefined &&
              rowTypeHint.nativeType !== "null" &&
              rowTypeHint.nativeType !== "undefined" &&
              rowTypeHint.nativeType !== "missing";
            return [
              name,
              column
                ? driver.coerceTableEditValue
                  ? driver.coerceTableEditValue(value, column, {
                      preserveNativeType: hasRowTypeHint,
                    })
                  : driver.coerceInputValue(value, column)
                : value,
            ];
          }),
        ),
        ...(update.originalValues
          ? {
              originalValues: Object.fromEntries(
                Object.entries(update.originalValues).map(([name, value]) => {
                  const column = rowColumnMap.get(name);
                  return [
                    name,
                    column
                      ? driver.coerceOriginalValue
                        ? driver.coerceOriginalValue(value, column)
                        : driver.coerceInputValue(value, column)
                      : value,
                  ];
                }),
              ),
            }
          : {}),
        ...(update.originalTypes
          ? { originalTypes: update.originalTypes }
          : {}),
      };
    });
    const executableUpdates = coercedUpdates.filter(
      (_update, rowIndex) => !skippedRows.has(rowIndex),
    );
    if (executableUpdates.length === 0) {
      return noChangesToApply(updates);
    }
    return {
      executable: true,
      plan: {
        connectionId,
        database,
        schema,
        table,
        mode: "driver",
        cols: columns,
        updates: coercedUpdates,
        operations: [],
        previewStatements:
          driver.buildMutationPreviewStatements &&
          !driver.buildMutationPreviewStatement
            ? []
            : executableUpdates.map(
                ({ primaryKeys, changes, originalValues, originalTypes }) =>
                  driver.buildMutationPreviewStatement
                    ? driver.buildMutationPreviewStatement(
                        "update",
                        database,
                        schema,
                        table,
                        {
                          primaryKeys,
                          changes,
                          originalValues,
                          originalTypes,
                        },
                      )
                    : `UPDATE ${driver.qualifiedTableName(database, schema, table)} ${JSON.stringify({ primaryKeys, changes, originalValues })}`,
              ),
        skippedRows: [...skippedRows],
        verificationTargets: [],
      },
    };
  }

  const previewDriver = driver as typeof driver & {
    materializePreviewColumnSql?: (
      sql: string,
      params: readonly unknown[] | undefined,
      columns: readonly (ColumnTypeMeta | undefined)[],
    ) => string;
  };
  const operations: PreparedApplyPlan["operations"] = [];
  const previewStatements: string[] = [];
  const verificationTargets: VerificationTarget[] = [];
  const skippedRows = new Set<number>();
  const keyColumns = columns.filter((column) => column.isPrimaryKey);
  const backend = connectionManager.getConnection(connectionId)?.type;
  const hasPostgresExactKey = keyColumns.some(
    (column) =>
      column.postgresArrayPrimaryKey || column.postgresIntervalPrimaryKey,
  );
  const hasOracleTemporalKey =
    backend === "oracle" &&
    keyColumns.some((column) => driver.buildTablePrimaryKeyExpr?.(column));
  const capturesPostgresKey =
    backend === "pg" && keyColumns.every((column) => column.postgresReturning);
  const oracleIdentity =
    backend === "oracle" ? oracleKeyIdentity(driver, keyColumns) : undefined;
  const hasSQLiteKey =
    backend === "sqlite" &&
    Boolean(driver.buildPrimaryKeyComparison) &&
    keyColumns.some((column) => driver.buildTablePrimaryKeyExpr?.(column));
  for (const [
    rowIndex,
    { primaryKeys, changes, originalValues, originalTypes },
  ] of updates.entries()) {
    const rowColumnMap = applyRowTypeHints(driver, columnMap, originalTypes);
    const verificationValues: VerificationTarget["values"] = [];
    const verificationPrimaryKeys = { ...primaryKeys };
    const uncheckedKeys = new Set<ColumnTypeMeta>();
    const sqliteNullKeyColumns: string[] = [];
    for (const [columnName, nextValue] of Object.entries(
      filterWritableRecord(changes, columnMap),
    )) {
      const column = rowColumnMap.get(columnName);
      if (!column) {
        continue;
      }
      if (column.isPrimaryKey) {
        verificationPrimaryKeys[columnName] = nextValue;
        if (hasSQLiteKey && nextValue === null) {
          sqliteNullKeyColumns.push(columnName);
        }
      }
      const check = driver.checkPersistedEdit(column, nextValue);
      if (check?.shouldVerify) {
        verificationValues.push({
          column,
          expectedValue: nextValue,
          ...(originalValues && Object.hasOwn(originalValues, columnName)
            ? { originalValue: originalValues[columnName] }
            : {}),
        });
      } else if (column.isPrimaryKey) uncheckedKeys.add(column);
    }
    let previewColumns: Array<ColumnTypeMeta | undefined> = [];
    const operation = buildUpdateRowSql(
      driver,
      database,
      schema,
      table,
      primaryKeys,
      changes,
      originalTypes
        ? columns.map((column) => rowColumnMap.get(column.name) ?? column)
        : columns,
      originalValues,
      (columns) => {
        previewColumns = columns;
      },
    );
    if (!operation) {
      skippedRows.add(rowIndex);
      continue;
    }
    const captureSQLiteRowid = sqliteNullKeyColumns.length > 0;
    const keyEdited = keyColumns.some((column) =>
      Object.hasOwn(changes, column.name),
    );
    // A trigger can keep the old key, and the requested one can be another
    // row's: read back the row under the key it really has.
    const captureColumns =
      !captureSQLiteRowid &&
      (verificationValues.length > 0 ||
        (capturesPostgresKey && uncheckedKeys.size > 0)) &&
      (hasPostgresExactKey ||
        (keyEdited && (hasSQLiteKey || capturesPostgresKey || oracleIdentity)))
        ? keyColumns
        : undefined;
    const operationIndex = operations.length;
    const oracleReturning = captureColumns ? oracleIdentity : undefined;
    const params = [...operation.params];
    const sql = oracleReturning
      ? `${operation.sql} RETURNING ${oracleReturning.map(({ expression }) => expression).join(", ")} INTO ${oracleReturning.map((_, index) => `:${operation.params.length + index + 1}`).join(", ")}`
      : captureColumns
        ? `${operation.sql} RETURNING ${captureColumns
            .map((column, index) => {
              const key = capturedKeyExpression(driver, backend, column);
              const expr =
                capturesPostgresKey && uncheckedKeys.has(column)
                  ? `CASE WHEN ${appendPrimaryKeyComparison(driver, column, driver.coerceInputValue(changes[column.name], column), params)} THEN ${key} END`
                  : key;
              return hasSQLiteKey
                ? expr
                : `${expr} AS ${driver.quoteIdentifier(`__col_${index}`)}`;
            })
            .join(", ")}`
        : operation.sql;
    const writtenKeyComparisons = Object.fromEntries(
      verificationValues.length > 0
        ? keyColumns.flatMap((column) => {
            if (!Object.hasOwn(changes, column.name)) return [];
            const comparison = driver.buildWrittenPrimaryKeyComparison?.(
              column,
              changes[column.name],
              1,
            );
            return comparison ? [[column.name, comparison]] : [];
          })
        : [],
    );
    const mysqlKeyGuard =
      backend === "mysql" && Object.keys(writtenKeyComparisons).length > 0
        ? buildMySQLUpdatedKeyGuard(
            driver,
            driver.qualifiedTableName(database, schema, table),
            columnMap,
            primaryKeysByRow[rowIndex] ?? primaryKeys,
            verificationPrimaryKeys,
            writtenKeyComparisons,
          )
        : undefined;
    operations.push({
      sql,
      params,
      checkAffectedRows: true,
      expectedAffectedRows: 1,
      ...(captureColumns || captureSQLiteRowid || mysqlKeyGuard
        ? {
            captureIdentity: oracleReturning
              ? {
                  oracleOutTypes: oracleReturning.map(({ outType }) => outType),
                }
              : mysqlKeyGuard
                ? { mysqlKeyGuard }
                : {},
          }
        : {}),
    });
    const previewSql =
      oracleReturning || capturesPostgresKey ? operation.sql : sql;
    previewStatements.push(
      typeof previewDriver.materializePreviewColumnSql === "function"
        ? previewDriver.materializePreviewColumnSql(
            previewSql,
            operation.params,
            previewColumns,
          )
        : driver.materializePreviewSql(previewSql, operation.params),
    );
    verificationTargets.push({
      rowIndex,
      primaryKeys: hasSQLiteKey ? primaryKeys : verificationPrimaryKeys,
      ...(keyEdited ? { keyEdited: true as const } : {}),
      ...(captureColumns || captureSQLiteRowid
        ? {
            capturedIdentity: {
              columns: captureColumns ?? [],
              operationIndex,
              sqlite: hasSQLiteKey,
              ...(captureSQLiteRowid ? { sqliteNullKeyColumns } : {}),
              ...(capturesPostgresKey && uncheckedKeys.size > 0
                ? { onlyRequested: true as const }
                : {}),
              ...(oracleReturning
                ? {
                    oracle: true,
                    writtenColumns: hasOracleTemporalKey
                      ? []
                      : keyColumns.flatMap(({ name }, index) =>
                          oracleReturning[index].expression ===
                          driver.quoteIdentifier(name)
                            ? []
                            : [name],
                        ),
                  }
                : {}),
            },
          }
        : keyEdited && backend !== "sqlite" && !mysqlKeyGuard
          ? { replacedKey: primaryKeys }
          : {}),
      ...(Object.keys(writtenKeyComparisons).length > 0
        ? { writtenKeyComparisons }
        : {}),
      values: verificationValues,
    });
  }
  if (operations.length === 0) {
    return noChangesToApply(updates);
  }
  dropReusedKeys(verificationTargets, keyColumns);
  return {
    executable: true,
    plan: {
      connectionId,
      database,
      schema,
      table,
      cols: columns,
      updates,
      operations,
      previewStatements,
      skippedRows: [...skippedRows],
      verificationTargets,
    },
  };
}

/** Undefined when Oracle cannot return one of the key columns as text. */
function oracleKeyIdentity(
  driver: SqlDriver,
  keyColumns: readonly ColumnTypeMeta[],
) {
  try {
    return keyColumns.map((column) =>
      oracleInsertIdentity(column, driver.quoteIdentifier(column.name)),
    );
  } catch {
    return undefined;
  }
}

/**
 * Another edited row may take over a key, which is then not a leftover. Only
 * keys that are certainly equal are matched here: the server compares the other
 * spellings, and only when a leftover seems to exist (`reusedKeyReads`).
 */
function dropReusedKeys(
  targets: readonly VerificationTarget[],
  keyColumns: readonly ColumnTypeMeta[],
): void {
  const text = (key: Record<string, unknown>) =>
    JSON.stringify(
      keyColumns.map(({ name, category }) => {
        const value = key[name];
        return (
          (category === "integer" || category === "decimal"
            ? canonicalizeExactNumeric(value, null)?.canonical
            : undefined) ??
          (typeof value === "object" ? JSON.stringify(value) : String(value))
        );
      }),
    );
  const written = new Map(
    targets
      .filter((target) => target.replacedKey)
      .map((target) => [text(target.primaryKeys), target]),
  );
  for (const target of written.size > 1 ? targets : []) {
    if (!target.replacedKey) continue;
    const heir = written.get(text(target.replacedKey));
    if (heir && heir !== target) delete target.replacedKey;
  }
}

export async function executePreparedApplyPlan(
  connectionManager: ConnectionManager,
  plan: PreparedApplyPlan,
): Promise<ApplyResultPayload> {
  try {
    assertConnectionWritable(
      connectionManager,
      plan.connectionId,
      "apply changes",
    );
  } catch (error: unknown) {
    return {
      success: false,
      error: error instanceof Error ? error.message : String(error),
    };
  }

  const driver = connectionManager.getDriver(plan.connectionId);
  if (!driver) {
    return { success: false, error: "Not connected" };
  }
  const skippedRows = new Set(plan.skippedRows);
  if (plan.mode === "driver") {
    if (!driver.updateRows) {
      return { success: false, error: "Driver does not support updates." };
    }
    const executableUpdates = plan.updates.filter(
      (_update, rowIndex) => !skippedRows.has(rowIndex),
    );
    const executableRowIndexes = plan.updates.flatMap((_, rowIndex) =>
      skippedRows.has(rowIndex) ? [] : [rowIndex],
    );
    try {
      const result = await driver.updateRows({
        database: plan.database,
        schema: plan.schema,
        table: plan.table,
        updates: executableUpdates.map((update) => ({
          primaryKeys: update.primaryKeys,
          changes: update.changes,
          ...(update.originalValues
            ? { originalValues: update.originalValues }
            : {}),
          ...(update.originalTypes
            ? { originalTypes: update.originalTypes }
            : {}),
        })),
      });
      return buildDriverApplyResult(
        plan,
        skippedRows,
        executableRowIndexes,
        result,
      );
    } catch (error: unknown) {
      const message = error instanceof Error ? error.message : String(error);
      if (error instanceof DriverUpdateRowsError) {
        return buildDriverApplyResult(
          plan,
          skippedRows,
          executableRowIndexes,
          error.result,
          message,
        );
      }
      const notExecuted = isMutationNotExecutedError(error);
      return {
        success: false,
        error: message,
        changesPossible: !notExecuted,
        outcomeUnknown: !notExecuted,
        rowOutcomes: plan.updates.map((_, rowIndex) =>
          skippedRows.has(rowIndex)
            ? buildSkippedOutcome(rowIndex, "No changes to apply.")
            : buildDriverFailureOutcome(rowIndex, notExecuted, message),
        ),
      };
    }
  }
  if (!isSqlDriver(driver)) {
    return { success: false, error: "Driver does not support updates." };
  }

  let executionStarted = false;
  try {
    const options = buildTransactionOptions(driver, plan);
    const target = {
      database: plan.database,
      schema: plan.schema,
      table: plan.table,
      event: "UPDATE" as const,
      verification: "UPDATE" as const,
    };
    await assertMutationRollbackSupport(
      driver,
      [target],
      plan.operations.length,
    );
    assertDriverStillWritable(
      connectionManager,
      driver,
      plan.connectionId,
      "apply changes",
    );
    executionStarted = true;
    await runLockedTableTransaction(
      lockedTableMutationOptions(
        connectionManager,
        driver,
        plan.connectionId,
        "apply changes",
        [target],
      ),
      (locked) =>
        driver.runTransaction(plan.operations, undefined, {
          ...options,
          ...locked,
        }),
    );
    return appliedPlanResult(plan);
  } catch (error: unknown) {
    if (error instanceof TransactionVerificationError) {
      return verificationFailedResult(plan, error);
    }
    return transactionFailedResult(
      connectionManager,
      plan.connectionId,
      error,
      executionStarted,
      plan.updates,
      skippedRows,
    );
  }
}

export function notExecutedTransactionMessage(
  error: unknown,
  postgresRejectedAndRolledBack = isPostgresStatementRejectedAndRolledBack(
    error,
  ),
): string {
  const detail = normalizeUnknownError(error).message;
  return postgresRejectedAndRolledBack
    ? `PostgreSQL rejected the statement and rolled back the transaction; no changes were made. ${detail}`
    : `Transaction was not executed; no changes were made. ${detail}`;
}

function transactionFailedResult(
  connectionManager: ConnectionManager,
  connectionId: string,
  error: unknown,
  executionStarted: boolean,
  updates: readonly unknown[],
  skippedRows?: ReadonlySet<number>,
): ApplyResultPayload {
  const postgresRejectedAndRolledBack =
    executionStarted &&
    connectionManager.getConnection(connectionId)?.type === "pg" &&
    isPostgresStatementRejectedAndRolledBack(error);
  const notExecuted =
    isMutationNotExecutedError(error) || postgresRejectedAndRolledBack;
  const outcomeUnknown = executionStarted && !notExecuted;
  const detail = error instanceof Error ? error.message : String(error);
  const message = !executionStarted
    ? detail
    : notExecuted
      ? notExecutedTransactionMessage(error, postgresRejectedAndRolledBack)
      : `Transaction failed; its outcome may be unknown. Refresh and verify the data before retrying. ${detail}`;
  return {
    success: false,
    error: message,
    changesPossible: outcomeUnknown,
    outcomeUnknown,
    rowOutcomes: updates.map((_, rowIndex) =>
      skippedRows?.has(rowIndex)
        ? buildSkippedOutcome(rowIndex, "No changes to apply.")
        : buildSkippedOutcome(rowIndex, message, false),
    ),
  };
}

function buildDriverApplyResult(
  plan: PreparedApplyPlan,
  skippedRows: ReadonlySet<number>,
  executableRowIndexes: readonly number[],
  result: DriverMutationResult,
  error?: string,
): ApplyResultPayload {
  const resolvedOutcomes = resolveDriverUpdateOutcomes(
    executableRowIndexes.length,
    result,
  );
  const requestIndexByRow = new Map(
    executableRowIndexes.map((rowIndex, requestIndex) => [
      rowIndex,
      requestIndex,
    ]),
  );
  const appliedCount = resolvedOutcomes.filter(
    (status) => status === "applied",
  ).length;
  const notAppliedMessage =
    error !== undefined && appliedCount === 0
      ? `This row was not updated. The apply failed: ${error}`
      : "This row was not updated; it may have changed or been deleted since it was loaded.";
  const rowOutcomes = plan.updates.map((_, rowIndex) => {
    if (skippedRows.has(rowIndex)) {
      return buildSkippedOutcome(rowIndex, "No changes to apply.");
    }
    const requestIndex = requestIndexByRow.get(rowIndex);
    const status =
      requestIndex === undefined
        ? "unknown"
        : (resolvedOutcomes[requestIndex] ?? "unknown");
    if (status === "applied") {
      return { rowIndex, success: true, status } satisfies ApplyRowOutcome;
    }
    return {
      rowIndex,
      success: false,
      status,
      message:
        status === "unknown"
          ? "This row may have been updated; refresh and verify before retrying."
          : notAppliedMessage,
    } satisfies ApplyRowOutcome;
  });
  const failedRows = rowOutcomes.flatMap((outcome) =>
    outcome.status === "not_applied" || outcome.status === "unknown"
      ? [outcome.rowIndex]
      : [],
  );
  const unknownCount = resolvedOutcomes.filter(
    (status) => status === "unknown",
  ).length;
  if (failedRows.length === 0 && error === undefined) {
    return {
      success: true,
      rowOutcomes,
      ...(result.warning && { warning: result.warning }),
    };
  }

  const conflictRows =
    appliedCount === 0 && unknownCount === 0
      ? (result.updateRowOutcomes ?? []).flatMap(
          ({ rowIndex, conflict, status }) =>
            conflict === true && status === "not_applied"
              ? [executableRowIndexes[rowIndex]]
              : [],
        )
      : [];
  // A conflict reply already gets the webview's warning that no changes were written.
  const message =
    failedRows.length === 0
      ? `The update was applied to ${appliedCount} row(s), but the driver reported an error. Refresh the table and verify the data. ${error}`
      : error !== undefined
        ? appliedCount === 0 && unknownCount === 0 && conflictRows.length === 0
          ? `No changes were written. ${error}`
          : error
        : unknownCount > 0
          ? "One or more row outcomes are unknown. Refresh the table and verify before retrying."
          : appliedCount > 0
            ? `The update partially succeeded (${appliedCount} of ${executableRowIndexes.length} row(s)). Refresh the table and verify before retrying.`
            : "One or more rows changed after they were loaded. Refresh the table and retry.";
  return {
    success: false,
    error: result.warning ? `${message} ${result.warning}` : message,
    failedRows,
    changesPossible: appliedCount > 0 || unknownCount > 0,
    outcomeUnknown: unknownCount > 0,
    rowOutcomes,
    ...(conflictRows.length > 0 && { conflictRows }),
  };
}

function resolveDriverUpdateOutcomes(
  updateCount: number,
  result: DriverMutationResult,
): DriverUpdateRowOutcome["status"][] {
  const supplied = result.updateRowOutcomes;
  if (Array.isArray(supplied) && supplied.length > 0) {
    const byIndex = new Map<number, DriverUpdateRowOutcome["status"]>();
    let malformed = false;
    for (const outcome of supplied) {
      if (
        !Number.isInteger(outcome.rowIndex) ||
        outcome.rowIndex < 0 ||
        outcome.rowIndex >= updateCount ||
        byIndex.has(outcome.rowIndex) ||
        !["applied", "not_applied", "unknown"].includes(outcome.status)
      ) {
        malformed = true;
        break;
      }
      byIndex.set(outcome.rowIndex, outcome.status);
    }
    if (!malformed) {
      const outcomes: DriverUpdateRowOutcome["status"][] = Array.from(
        { length: updateCount },
        (_, index) => byIndex.get(index) ?? "unknown",
      );
      if (result.affectedRows !== undefined) {
        const appliedCount = outcomes.filter(
          (status) => status === "applied",
        ).length;
        if (
          !Number.isInteger(result.affectedRows) ||
          result.affectedRows !== appliedCount
        ) {
          return Array.from({ length: updateCount }, () => "unknown");
        }
      }
      return outcomes;
    }
    return Array.from({ length: updateCount }, () => "unknown");
  }

  if (Number.isInteger(result.affectedRows)) {
    if (result.affectedRows === updateCount) {
      return Array.from({ length: updateCount }, () => "applied");
    }
    if (result.affectedRows === 0) {
      return Array.from({ length: updateCount }, () => "not_applied");
    }
  }
  return Array.from({ length: updateCount }, () => "unknown");
}

function buildDriverFailureOutcome(
  rowIndex: number,
  notExecuted: boolean,
  message: string,
): ApplyRowOutcome {
  return {
    rowIndex,
    success: false,
    status: notExecuted ? "not_applied" : "unknown",
    message: `The update operation ${notExecuted ? "was not executed" : "may have been applied"}: ${message}`,
  };
}

function appliedPlanResult(plan: PreparedApplyPlan): ApplyResultPayload {
  const skippedRows = new Set(plan.skippedRows);
  const rowOutcomes = plan.updates.map((_, rowIndex) => {
    if (skippedRows.has(rowIndex)) {
      return buildSkippedOutcome(rowIndex, "No changes to apply.");
    }
    return {
      rowIndex,
      success: true,
      status: "applied",
    } satisfies ApplyRowOutcome;
  });
  return { success: true, rowOutcomes };
}
function verificationFailedResult(
  plan: PreparedApplyPlan,
  error: TransactionVerificationError,
): ApplyResultPayload {
  const failure = error.verificationFailure;
  const skippedRows = new Set(plan.skippedRows);
  return {
    success: false,
    error: `${error.message}${error.rollbackConfirmed ? " The transaction was rolled back." : " Transaction outcome is unknown."} Refresh and verify the data before retrying.`,
    changesPossible: !error.rollbackConfirmed,
    outcomeUnknown: !error.rollbackConfirmed,
    ...(failure.mutation !== "insert"
      ? { failedRows: failure.batchRows ?? [failure.rowIndex] }
      : {}),
    rowOutcomes: plan.updates.map((_, rowIndex) =>
      !skippedRows.has(rowIndex) && !error.rollbackConfirmed
        ? buildDriverFailureOutcome(rowIndex, false, error.message)
        : failure.mutation !== "insert" &&
            (failure.batchRows?.includes(rowIndex) ??
              rowIndex === failure.rowIndex)
          ? {
              rowIndex,
              success: false,
              status: "verification_failed",
              columns: failure.columns,
              message: failure.message,
            }
          : buildSkippedOutcome(
              rowIndex,
              skippedRows.has(rowIndex)
                ? "No changes to apply."
                : "The transaction was aborted because another row failed verification.",
              skippedRows.has(rowIndex),
            ),
    ),
  };
}
function noChangesToApply(
  updates: readonly unknown[],
): PreparedApplyPlanResult {
  return {
    executable: false,
    result: {
      success: true,
      rowOutcomes: updates.map((_, rowIndex) =>
        buildSkippedOutcome(rowIndex, "No changes to apply."),
      ),
    },
  };
}
function buildSkippedOutcome(
  rowIndex: number,
  message: string,
  success = true,
): ApplyRowOutcome {
  return {
    rowIndex,
    success,
    status: "skipped",
    message,
  };
}
function buildTransactionOptions(
  driver: SqlDriver,
  plan: PreparedApplyPlan,
): TransactionOptions {
  const {
    database,
    schema,
    table,
    cols: columns,
    verificationTargets: targets,
  } = plan;
  const columnMetaByName = new Map(
    columns.map((column) => [column.name, column]),
  );
  const verifications: TransactionVerification[] = [];
  let group: TransactionVerification[] = [];
  let selects: string[] = [];
  let binds: unknown[] = [];
  let bytes = 0;
  function flush() {
    if (group.length > 1) {
      verifications.push({
        ...group[0],
        batch: group,
        // Keep the first duplicate visible even to drivers with a row cap.
        sql: `${selects.join(" UNION ALL ")} ORDER BY ${group[0].values.length + 1}`,
        params: binds,
      });
    } else if (group.length) verifications.push(group[0]);
    group = [];
    selects = [];
    binds = [];
    bytes = 0;
  }
  for (const target of targets) {
    const captured = target.capturedIdentity;
    const sqliteNullKeyColumns = captured?.sqliteNullKeyColumns;
    if (
      target.values.length === 0 &&
      !sqliteNullKeyColumns &&
      !captured?.onlyRequested
    ) {
      continue;
    }
    const from = tableDataReference(driver, database, schema, table, columns);
    const keyWhereParts = (
      { primaryKeys, writtenKeyComparisons }: VerificationTarget,
      params: unknown[],
    ) =>
      buildVerificationKeyWhereParts(
        driver,
        columnMetaByName,
        captured
          ? Object.fromEntries(
              (captured.writtenColumns ?? []).map((name) => [
                name,
                primaryKeys[name],
              ]),
            )
          : primaryKeys,
        params,
        writtenKeyComparisons,
      );
    const readKey = (heirs: readonly VerificationTarget[]) => {
      const params: unknown[] = [];
      const whereParts = keyWhereParts(target, params);
      const capturedFrom = params.length;
      if (captured && !captured.sqlite) {
        captured.columns.forEach((column) => {
          if (captured.oracle) {
            whereParts.push(
              oracleCapturedIdentityComparison(
                column,
                driver.quoteIdentifier(column.name),
                params.length + 1,
              ),
            );
            params.push(null);
            return;
          }
          whereParts.push(
            appendPrimaryKeyComparison(driver, column, null, params),
          );
        });
      }
      if (target.replacedKey) {
        const replaced = buildVerificationKeyWhereParts(
          driver,
          columnMetaByName,
          target.replacedKey,
          params,
        ).join(" AND ");
        const written = [target, ...heirs].map(
          (row) => `NOT (${keyWhereParts(row, params).join(" AND ")})`,
        );
        whereParts.push(
          `NOT EXISTS (SELECT 1 FROM ${from} WHERE ${[replaced, ...written].join(" AND ")})`,
        );
      }
      const keyBinds = params.length;
      const projection = verificationProjection(driver, target.values, params);
      return {
        sql: `SELECT ${projection || "1"} FROM ${from}${captured?.sqlite ? "" : ` WHERE ${whereParts.join(" AND ")}`}`,
        params,
        projection,
        keyBinds,
        capturedFrom,
      };
    };
    const {
      sql,
      params: parameters,
      projection,
      keyBinds,
      capturedFrom,
    } = readKey([]);
    const heirs = target.replacedKey
      ? targets.filter(
          (other) =>
            other !== target && other.keyEdited && !other.capturedIdentity,
        )
      : [];
    const parameterIndexes = sqliteNullKeyColumns
      ? [0]
      : (captured?.columns.map((_, index) => capturedFrom + index) ?? []);
    const verification: TransactionVerification = {
      rowIndex: target.rowIndex,
      ...(captured?.sqlite ? { mutation: "update" as const } : {}),
      sql,
      params: captured?.sqlite ? parameterIndexes.map(() => null) : parameters,
      values: target.values,
      ...(heirs.length
        ? { reusedKeyReads: () => reusedKeyReads(readKey, heirs) }
        : {}),
      ...(captured
        ? {
            ...(sqliteNullKeyColumns
              ? {
                  sqliteNullableKeyUpdate: {
                    schema: sqliteTableSchema(database, schema),
                    table,
                    columns: sqliteNullKeyColumns,
                  },
                }
              : captured.sqlite
                ? {
                    sqlitePrimaryKeyColumns: captured.columns.map(
                      ({ name }) => name,
                    ),
                  }
                : {}),
            identity: {
              operationIndex: captured.operationIndex,
              parameterIndexes,
              // Without other values to read back the returned key is enough.
              ...(captured.onlyRequested ? { onlyRequested: true } : {}),
              ...(target.values.length === 0 && captured.onlyRequested
                ? { returned: true }
                : {}),
            },
          }
        : {}),
    };
    // Same projection and native numeric types only: no UNION coercion of
    // LOBs, temporal values or driver-specific representations. Preserve each
    // original predicate, including comparison semantics and duplicate keys.
    const size =
      Buffer.byteLength(sql) + 64 + verificationBindBytes(parameters);
    if (
      group.length &&
      (group[0].sql !== sql ||
        group.length >= 32 ||
        binds.length + parameters.length > 900 ||
        bytes + size > VERIFICATION_BATCH_BYTES)
    )
      flush();
    if (
      captured ||
      target.replacedKey ||
      target.writtenKeyComparisons ||
      parameters.length > keyBinds ||
      size > VERIFICATION_BATCH_BYTES ||
      target.values.length > 128 ||
      !target.values.every(
        ({ column }) =>
          column.category === "integer" || column.category === "decimal",
      )
    ) {
      flush();
      verifications.push(verification);
      continue;
    }
    const where = buildVerificationKeyWhereParts(
      driver,
      columnMetaByName,
      target.primaryKeys,
      binds,
    );
    const ordinal = driver.quoteIdentifier(`__col_${target.values.length}`);
    selects.push(
      `SELECT ${projection}, ${group.length} AS ${ordinal} FROM ${from} WHERE ${where.join(" AND ")}`,
    );
    bytes += size;
    group.push(verification);
  }
  flush();
  return {
    database,
    ...(plan.sqliteAttachmentTarget
      ? { sqliteAttachmentTarget: plan.sqliteAttachmentTarget }
      : {}),
    ...(verifications.length ? { verifications } : {}),
  };
}

/**
 * The same read, in which a row under the replaced key is no leftover when it
 * has the key another edited row was given. There is at most one such row, so
 * the first read that finds the edited row proves it.
 */
function reusedKeyReads(
  readKey: (heirs: readonly VerificationTarget[]) => {
    sql: string;
    params: unknown[];
  },
  heirs: readonly VerificationTarget[],
): Array<{ sql: string; params: unknown[] }> {
  const { params } = readKey([]);
  const heirBinds = readKey(heirs.slice(0, 1)).params.length - params.length;
  const size = Math.max(
    1,
    Math.floor((900 - params.length) / Math.max(1, heirBinds)),
  );
  return Array.from({ length: Math.ceil(heirs.length / size) }, (_, index) => {
    const { sql, params } = readKey(
      heirs.slice(index * size, (index + 1) * size),
    );
    return { sql, params };
  });
}

function buildVerificationKeyWhereParts(
  driver: SqlDriver,
  columns: Map<string, ColumnTypeMeta>,
  keys: Record<string, unknown>,
  params: unknown[],
  written?: Record<string, MutationSqlExpression>,
): string[] {
  return Object.entries(keys).map(([name, raw]) => {
    const comparison = written && Object.hasOwn(written, name) && written[name];
    if (comparison) {
      params.push(...comparison.params);
      return comparison.sql;
    }
    const column = columns.get(name);
    const value = column
      ? driver.coercePrimaryKeyValue
        ? driver.coercePrimaryKeyValue(raw, column)
        : driver.coerceInputValue(raw, column)
      : raw;
    return appendPrimaryKeyComparison(driver, column ?? name, value, params);
  });
}

function buildMySQLUpdatedKeyGuard(
  driver: SqlDriver,
  qualified: string,
  columns: Map<string, ColumnTypeMeta>,
  oldKey: Record<string, unknown>,
  newKey: Record<string, unknown>,
  written: Record<string, MutationSqlExpression>,
): NonNullable<
  NonNullable<TransactionOperation["captureIdentity"]>["mysqlKeyGuard"]
> {
  const params: unknown[] = [];
  const destination = buildVerificationKeyWhereParts(
    driver,
    columns,
    newKey,
    params,
    written,
  ).join(" AND ");
  const source = buildVerificationKeyWhereParts(
    driver,
    columns,
    oldKey,
    params,
  ).join(" AND ");
  return {
    sql: `SELECT 1 FROM ${qualified} WHERE ${destination} AND NOT (${source}) LIMIT 1 FOR UPDATE`,
    params,
    mutation: "update",
  };
}

async function assertMutationRollbackSupport(
  driver: IDBDriver,
  targets: Array<{
    database: string;
    schema: string;
    table: string;
    verification?: "INSERT" | "UPDATE";
  }>,
  operationCount: number,
): Promise<void> {
  const uniqueTargets = new Map<string, (typeof targets)[number]>();
  for (const target of targets) {
    const key = `${target.database}\u0000${target.schema}\u0000${target.table}`;
    const previous = uniqueTargets.get(key);
    if (previous) {
      previous.verification ??= target.verification;
    } else {
      uniqueTargets.set(key, { ...target });
    }
  }

  for (const target of uniqueTargets.values()) {
    if (operationCount < 2 && !target.verification) continue;
    const risk = await driver.getMutationAtomicityRisk?.(
      target.database,
      target.schema,
      target.table,
    );
    if (risk) {
      throw new Error(
        target.verification
          ? `${target.verification} verification requires rollback support. ${risk}`
          : risk,
      );
    }
  }
}
