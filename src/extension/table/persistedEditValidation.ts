import {
  isColumnReadOnly,
  isServerGeneratedColumn,
  type MongoValueTypeHint,
  tableWriteBlockReason,
} from "../../shared/tableTypes";
import type {
  ApplyResultPayload,
  ApplyRowOutcome,
} from "../../shared/webviewContracts";
import {
  type ColumnTypeMeta,
  type IDBDriver,
  isSqlDriver,
} from "../dbDrivers/types";
import { unknownSqlMutationColumns, writableEntries } from "./updateSql";

export interface PersistedEditFailure {
  columns: string[];
  message: string;
}

export function applyRowTypeHints(
  driver: IDBDriver,
  columnMap: Map<string, ColumnTypeMeta>,
  originalTypes: Record<string, MongoValueTypeHint> | undefined,
): Map<string, ColumnTypeMeta> {
  const rowColumnMap = new Map(columnMap);
  if (isSqlDriver(driver)) {
    if (!driver.storedValueColumn) return rowColumnMap;
    for (const [name, hint] of Object.entries(originalTypes ?? {})) {
      const column = rowColumnMap.get(name);
      if (column)
        rowColumnMap.set(name, driver.storedValueColumn(column, hint));
    }
    return rowColumnMap;
  }
  for (const [name, hint] of Object.entries(originalTypes ?? {})) {
    if (
      hint.nativeType === "null" ||
      hint.nativeType === "undefined" ||
      hint.nativeType === "missing"
    ) {
      continue;
    }
    const column = rowColumnMap.get(name);
    if (column) {
      rowColumnMap.set(name, {
        ...column,
        category: hint.category,
        nativeType: hint.nativeType,
        ...(hint.bsonSubtype !== undefined
          ? { bsonSubtype: hint.bsonSubtype }
          : {}),
      });
    }
  }
  return rowColumnMap;
}

export function validatePersistedEditRecord(
  driver: IDBDriver,
  values: Record<string, unknown>,
  columnMap: Map<string, ColumnTypeMeta>,
  operation: "Insert" | "Update" = "Update",
): PersistedEditFailure | null {
  const blocked = tableWriteBlockReason(columnMap.values());
  if (blocked) {
    return {
      columns: Object.keys(values),
      message: `Nothing was changed. ${blocked}`,
    };
  }
  const unknownColumns = unknownSqlMutationColumns(driver, values, columnMap);
  if (unknownColumns.length > 0) {
    return {
      columns: unknownColumns,
      message: `${operation} contains unknown column${unknownColumns.length === 1 ? "" : "s"} ${unknownColumns.map((name) => `"${name}"`).join(", ")}. Refresh the table schema and try again.`,
    };
  }
  const columns: string[] = [];
  const messages: string[] = [];
  const generatedColumns = Object.entries(values)
    .filter(
      ([name, value]) =>
        value !== undefined && isServerGeneratedColumn(columnMap.get(name)),
    )
    .map(([name]) => name);
  if (generatedColumns.length > 0) {
    columns.push(...generatedColumns);
    messages.push(
      `Generated column${generatedColumns.length === 1 ? "" : "s"} ${generatedColumns.map((name) => `"${name}"`).join(", ")} ${generatedColumns.length === 1 ? "is" : "are"} read-only and cannot be written.`,
    );
  }
  const readOnlyColumns = Object.entries(values)
    .filter(
      ([name, value]) =>
        value !== undefined &&
        isColumnReadOnly(columnMap.get(name)) &&
        !isServerGeneratedColumn(columnMap.get(name)),
    )
    .map(([name]) => name);
  if (readOnlyColumns.length > 0) {
    columns.push(...readOnlyColumns);
    messages.push(
      `Read-only column${readOnlyColumns.length === 1 ? "" : "s"} ${readOnlyColumns.map((name) => `"${name}"`).join(", ")} ${readOnlyColumns.length === 1 ? "is" : "are"} not writable.`,
    );
  }
  for (const [name, value] of writableEntries(values, columnMap)) {
    const column = columnMap.get(name);
    if (!column) continue;
    const check = driver.checkPersistedEdit(column, value);
    if (check?.ok === false) {
      columns.push(name);
      messages.push(
        check.message ??
          `Column "${name}" cannot persist the requested value exactly.`,
      );
    }
  }
  return columns.length ? { columns, message: messages.join(" ") } : null;
}

export function validateInsertColumnNames(
  driver: IDBDriver,
  values: Record<string, unknown>,
  columnMap: Map<string, ColumnTypeMeta>,
): PersistedEditFailure | null {
  const unsupportedMessage =
    driver.getCapabilities?.().unsupportedMutationColumnMessage;
  const unsupported = Object.entries(values).flatMap(([name, value]) => {
    const message =
      value !== undefined && !columnMap.has(name)
        ? unsupportedMessage?.(name)
        : undefined;
    return message ? [{ name, message }] : [];
  });
  if (unsupported.length > 0) {
    return {
      columns: unsupported.map(({ name }) => name),
      message: unsupported.map(({ message }) => message).join(" "),
    };
  }
  const unknownColumns = unknownSqlMutationColumns(driver, values, columnMap);
  if (unknownColumns.length === 0) return null;
  return {
    columns: unknownColumns,
    message: `Insert contains unknown column${unknownColumns.length === 1 ? "" : "s"} ${unknownColumns.map((name) => `"${name}"`).join(", ")}. Refresh the table schema and try again.`,
  };
}

export class PersistedEditValidationError extends Error {
  readonly status = "prevalidation_failed" as const;
  readonly columns: string[];
  constructor(failure: PersistedEditFailure) {
    super(failure.message);
    this.name = "PersistedEditValidationError";
    this.columns = failure.columns;
  }
}

export function buildPrevalidationFailedResult(
  updateFailures: readonly (PersistedEditFailure | null)[],
  insertFailures: readonly (PersistedEditFailure | null)[] = [],
): ApplyResultPayload {
  const error = [...updateFailures, ...insertFailures]
    .flatMap((failure) => (failure ? [failure.message] : []))
    .join(" ");
  const outcomes = (
    failures: readonly (PersistedEditFailure | null)[],
  ): ApplyRowOutcome[] =>
    failures.map((failure, rowIndex) => ({
      rowIndex,
      success: false,
      status: failure ? "prevalidation_failed" : "skipped",
      message:
        failure?.message ??
        "Not applied because another row failed prevalidation.",
      ...(failure ? { columns: failure.columns } : {}),
    }));
  return {
    success: false,
    error,
    failedRows: updateFailures.flatMap((failure, index) =>
      failure ? [index] : [],
    ),
    rowOutcomes: outcomes(updateFailures),
    ...(insertFailures.length
      ? { insertApplied: false, insertRowOutcomes: outcomes(insertFailures) }
      : {}),
  };
}
