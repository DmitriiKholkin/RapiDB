import { isColumnReadOnly } from "../../shared/tableTypes";
import type {
  ColumnTypeMeta,
  IDBDriver,
  MutationSqlExpression,
  SqlDriver,
} from "../dbDrivers/types";
import { tableDataReference } from "./tableDataReference";

export function coerceRecord(
  drv: IDBDriver,
  record: Record<string, unknown>,
  colMap: Map<string, ColumnTypeMeta>,
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(record).map(([k, v]) => {
      const meta = colMap.get(k);
      return [k, meta ? drv.coerceInputValue(v, meta) : v];
    }),
  );
}

export function writableEntries(
  values: Record<string, unknown>,
  colMap: Map<string, ColumnTypeMeta>,
): Array<[string, unknown]> {
  return Object.entries(values).filter(([columnName, value]) => {
    if (value === undefined) return false;
    return isWritableColumn(colMap.get(columnName));
  });
}

export function unknownSqlMutationColumns(
  driver: IDBDriver,
  values: Record<string, unknown>,
  colMap: Map<string, ColumnTypeMeta>,
): string[] {
  const capabilities = driver.getCapabilities?.();
  const rejectsUnknown =
    capabilities?.tabularRead === "sql"
      ? () => true
      : capabilities?.rejectsUnknownMutationColumn;
  if (!rejectsUnknown) return [];
  return Object.entries(values)
    .filter(
      ([name, value]) =>
        value !== undefined && !colMap.has(name) && rejectsUnknown(name),
    )
    .map(([name]) => name);
}

export function filterWritableRecord(
  record: Record<string, unknown>,
  colMap: Map<string, ColumnTypeMeta>,
): Record<string, unknown> {
  return Object.fromEntries(writableEntries(record, colMap));
}

export function assertExactPrimaryKeyShape(
  primaryKeyValues: Record<string, unknown>,
  columns: readonly ColumnTypeMeta[],
  operation: "update" | "delete" = "update",
): void {
  const expected = columns
    .filter((column) => column.isPrimaryKey)
    .map((column) => column.name);
  const provided = Object.keys(primaryKeyValues);
  const expectedSet = new Set(expected);
  if (
    expected.length === 0 ||
    provided.length !== expected.length ||
    provided.some(
      (columnName) =>
        !expectedSet.has(columnName) ||
        primaryKeyValues[columnName] === null ||
        primaryKeyValues[columnName] === undefined,
    )
  ) {
    throw new Error(
      operation === "delete"
        ? "Delete requires the full primary key for the target row, with no NULL or missing values."
        : "Update requires the full primary key for the target row, with no NULL or missing values.",
    );
  }
}

export function coercePrimaryKeyValues(
  driver: IDBDriver,
  values: Record<string, unknown>,
  columns: readonly ColumnTypeMeta[],
  operation: "update" | "delete" = "update",
): Record<string, unknown> {
  assertExactPrimaryKeyShape(values, columns, operation);
  const columnMap = new Map(columns.map((column) => [column.name, column]));
  const coerced = Object.fromEntries(
    Object.entries(values).map(([name, value]) => {
      const column = columnMap.get(name);
      if (!column) throw new Error("Unknown primary key column.");
      return [
        name,
        driver.coercePrimaryKeyValue
          ? driver.coercePrimaryKeyValue(value, column)
          : driver.coerceInputValue(value, column),
      ];
    }),
  );
  assertExactPrimaryKeyShape(coerced, columns, operation);
  return coerced;
}

// Bounds a generated verification batch, including MySQL COM_QUERY text with
// expanded binds. 64 KiB is far below any server's max_allowed_packet default
// (1 MiB or more since MySQL 5.5) and below statements RapiDB already sends.
export const VERIFICATION_BATCH_BYTES = 65536;

// Upper bound for a text-protocol parameter including quotes and escaping.
// Keep large or structured keys on their original single-row path.
export function verificationBindBytes(params: readonly unknown[]): number {
  let bytes = 0;
  for (const value of params) {
    if (typeof value === "string") bytes += 2 * Buffer.byteLength(value) + 2;
    else if (typeof value === "number" || typeof value === "boolean")
      bytes += 32;
    else return Infinity;
  }
  return bytes;
}

/** The SELECT list of a verification read; its own binds go to the end of `params`. */
export function verificationProjection(
  driver: SqlDriver,
  values: readonly { column: ColumnTypeMeta; expectedValue: unknown }[],
  params: unknown[],
): string {
  return values
    .map(({ column, expectedValue }, index) => {
      const compared = driver.buildVerificationComparison?.(
        column,
        driver.coerceInputValue(expectedValue, column),
        params.length + 1,
      );
      if (compared) params.push(...compared.params);
      const expression =
        compared?.sql ??
        driver.buildVerificationValueExpr?.(column) ??
        driver.quoteIdentifier(column.name);
      return `${expression} AS ${driver.quoteIdentifier(`__col_${index}`)}`;
    })
    .join(", ");
}

export function appendPrimaryKeyComparison(
  driver: SqlDriver,
  column: ColumnTypeMeta | string,
  value: unknown,
  params: unknown[],
  previewColumns?: Array<ColumnTypeMeta | undefined>,
): string {
  if (typeof column === "string") {
    if (driver.buildPrimaryKeyComparison)
      throw new Error("Unknown primary key column.");
    params.push(value);
    previewColumns?.push(undefined);
    return `${driver.quoteIdentifier(column)} = ?`;
  }
  const paramIndex = params.length + 1;
  const expression = driver.buildPrimaryKeyComparison?.(
    column,
    value,
    paramIndex,
  ) ?? {
    sql: `${driver.quoteIdentifier(column.name)} = ${driver.buildInsertValueExpr(column, paramIndex)}`,
    params: [value],
  };
  return appendMutationExpression(expression, column, params, previewColumns);
}

function appendMutationExpression(
  expression: MutationSqlExpression,
  column: ColumnTypeMeta | undefined,
  params: unknown[],
  previewColumns?: Array<ColumnTypeMeta | undefined>,
): string {
  params.push(...expression.params);
  previewColumns?.push(
    ...(expression.previewColumns ?? expression.params.map(() => column)),
  );
  return expression.sql;
}

export function buildUpdateRowSql(
  drv: SqlDriver,
  database: string,
  schema: string,
  table: string,
  pkValues: Record<string, unknown>,
  changes: Record<string, unknown>,
  cols: ColumnTypeMeta[],
  originalValues: Record<string, unknown> = {},
  onPreviewColumns?: (columns: Array<ColumnTypeMeta | undefined>) => void,
): { sql: string; params: unknown[] } | null {
  const colMap = new Map(cols.map((c) => [c.name, c]));
  const unknownColumns = unknownSqlMutationColumns(drv, changes, colMap);
  if (unknownColumns.length > 0) {
    throw new Error(
      `Update contains unknown column${unknownColumns.length === 1 ? "" : "s"} ${unknownColumns.map((name) => `"${name}"`).join(", ")}. Refresh the table schema and try again.`,
    );
  }

  const coercedChanges = coerceRecord(
    drv,
    filterWritableRecord(changes, colMap),
    colMap,
  );
  if (Object.keys(coercedChanges).length === 0) return null;
  const coercedPk = coercePrimaryKeyValues(drv, pkValues, cols);
  const canUseSqlOriginalCoercion =
    drv.getCapabilities?.().tabularRead === "sql";
  const coercedOriginalValues = Object.fromEntries(
    writableEntries(originalValues, colMap)
      .filter(([name]) => {
        const column = colMap.get(name);
        return !column?.isPrimaryKey || !drv.buildTablePrimaryKeyExpr?.(column);
      })
      .map(([columnName, value]) => {
        const column = colMap.get(columnName);
        return [
          columnName,
          column && canUseSqlOriginalCoercion && drv.coerceOriginalValue
            ? drv.coerceOriginalValue(value, column)
            : column
              ? drv.coerceInputValue(value, column)
              : value,
        ];
      }),
  );

  const setCols = Object.keys(coercedChanges);
  const pkCols = Object.keys(coercedPk);

  const params: unknown[] = [];
  const previewColumns: Array<ColumnTypeMeta | undefined> = [];
  const tableAlias = drv.getUpdateTableAlias?.() ?? undefined;
  const qt = tableDataReference(drv, database, schema, table, cols);
  const updateTarget = tableAlias
    ? `${qt} ${drv.quoteIdentifier(tableAlias)}`
    : qt;

  const setParts = setCols.map((c) => {
    const meta = colMap.get(c);
    if (meta && drv.buildMutationValueExpr) {
      const mutationValue = drv.buildMutationValueExpr(
        meta,
        coercedChanges[c],
        "update",
        coercedOriginalValues[c],
        params.length + 1,
      );
      if (mutationValue) {
        return `${drv.quoteIdentifier(c)} = ${appendMutationExpression(mutationValue, meta, params, previewColumns)}`;
      }
    }
    params.push(coercedChanges[c]);
    previewColumns.push(meta);
    return meta
      ? drv.buildSetExpr(meta, params.length)
      : `${drv.quoteIdentifier(c)} = ?`;
  });

  const whereParts = pkCols.map((c) =>
    appendPrimaryKeyComparison(
      drv,
      colMap.get(c) ?? c,
      coercedPk[c],
      params,
      previewColumns,
    ),
  );
  for (const columnName of pkCols) {
    const meta = colMap.get(columnName);
    const guard =
      meta &&
      drv.buildPrimaryKeyIdentityGuard?.(
        meta,
        coercedPk[columnName],
        params.length + 1,
      );
    if (!guard) continue;
    whereParts.push(
      appendMutationExpression(guard, meta, params, previewColumns),
    );
  }
  for (const [columnName, value] of Object.entries(coercedOriginalValues)) {
    const identifier = drv.quoteIdentifier(columnName);
    if (value === null) {
      whereParts.push(`${identifier} IS NULL`);
      continue;
    }
    const meta = colMap.get(columnName);
    const expandedComparison =
      meta && drv.buildOriginalValueComparisonWithParams
        ? drv.buildOriginalValueComparisonWithParams(
            meta,
            value,
            params.length + 1,
            tableAlias,
          )
        : null;
    if (expandedComparison) {
      whereParts.push(
        appendMutationExpression(
          expandedComparison,
          meta,
          params,
          previewColumns,
        ),
      );
      continue;
    }
    params.push(value);
    previewColumns.push(meta);
    whereParts.push(
      meta && drv.buildOriginalValueComparison
        ? drv.buildOriginalValueComparison(meta, params.length)
        : `${identifier} = ${meta ? drv.buildInsertValueExpr(meta, params.length) : "?"}`,
    );
  }

  onPreviewColumns?.(previewColumns);
  const update = drv.buildTableMutationVerb?.("UPDATE") ?? "UPDATE";
  return {
    sql: `${update} ${updateTarget} SET ${setParts.join(", ")} WHERE ${whereParts.join(" AND ")}`,
    params,
  };
}

function isWritableColumn(
  column: ColumnTypeMeta | undefined,
): column is ColumnTypeMeta {
  return !!column && !isColumnReadOnly(column);
}
