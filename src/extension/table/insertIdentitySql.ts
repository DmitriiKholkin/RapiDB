import { isMssqlSqlVariantPrimaryKeyColumn } from "../../shared/mssqlSqlVariantRowIdentity";
import { mssqlSqlVariantPrimaryKeyExpression } from "../dbDrivers/mssqlSqlVariantIdentity";
import {
  oracleTemporalIdentityComparison,
  oracleTemporalIdentityKind,
  oracleTemporalIdentityProjection,
} from "../dbDrivers/oracleTemporalIdentity";
import type { ColumnTypeMeta, SqlDriver } from "../dbDrivers/types";

/** A key column in RETURNING. */
export function capturedKeyExpression(
  driver: SqlDriver,
  backend: string | undefined,
  column: ColumnTypeMeta,
): string {
  const name = driver.quoteIdentifier(column.name);
  return (
    driver.buildTablePrimaryKeyExpr?.(column) ??
    // A JavaScript number loses NaN and cannot be trusted for 1e20.
    (backend === "pg" && column.category === "float"
      ? `${name}::pg_catalog.text`
      : name)
  );
}

export function oracleInsertIdentity(
  column: ColumnTypeMeta,
  name: string,
): {
  expression: string;
  outType: "string" | "buffer";
} {
  const native = column.nativeType.toUpperCase().trim();
  const temporal = oracleTemporalIdentityKind(native);
  let expression = name;
  if (native === "BINARY_FLOAT" || native === "BINARY_DOUBLE") {
    const converter =
      native === "BINARY_FLOAT"
        ? "CAST_FROM_BINARY_FLOAT"
        : "CAST_FROM_BINARY_DOUBLE";
    expression = `RAWTOHEX(UTL_RAW.${converter}(${name}))`;
  } else if (
    column.category === "integer" ||
    column.category === "decimal" ||
    column.category === "float"
  ) {
    expression = `TO_CHAR(${name}, 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')`;
  } else if (temporal) {
    expression = oracleTemporalIdentityProjection(temporal, name);
  } else if (column.category === "interval") {
    expression = `TO_CHAR(${name})`;
  } else if (native === "ROWID") {
    expression = `ROWIDTOCHAR(${name})`;
  } else if (native === "UROWID") {
    expression = `CAST(${name} AS VARCHAR2(4000))`;
  } else if (native === "BOOLEAN") {
    expression = `CASE WHEN ${name} THEN '1' WHEN NOT ${name} THEN '0' END`;
  } else if (column.category === "binary") {
    return { expression: name, outType: "buffer" };
  } else if (column.category !== "text" && column.category !== "uuid") {
    throw new Error(
      `INSERT verification cannot capture Oracle primary key type ${column.nativeType}; no data was written.`,
    );
  }
  return { expression, outType: "string" };
}

export function oracleCapturedIdentityComparison(
  column: ColumnTypeMeta,
  name: string,
  paramIndex: number,
): string {
  const temporal = oracleTemporalIdentityKind(column.nativeType);
  return temporal
    ? oracleTemporalIdentityComparison(temporal, name, "=", paramIndex)
    : `${oracleInsertIdentity(column, name).expression} = :${paramIndex}`;
}

export function mssqlInsertIdentityExpression(
  column: ColumnTypeMeta,
  name: string,
): string {
  const native = column.nativeType.toLowerCase().trim();
  if (native === "hierarchyid") return `${name}.ToString()`;
  if (isMssqlSqlVariantPrimaryKeyColumn(column)) {
    return mssqlSqlVariantPrimaryKeyExpression(name);
  }
  if (column.category === "float")
    return `CONVERT(varchar(32), CONVERT(varbinary(8), ${name}), 2)`;
  if (column.category === "decimal") return `CONVERT(varchar(100), ${name}, 2)`;
  if (
    column.category === "date" ||
    column.category === "time" ||
    column.category === "datetime"
  )
    return `CONVERT(nvarchar(64), ${name}, 127)`;
  return name;
}

export function mssqlInsertIdentityCollation(
  collation: string | undefined,
  identityType: string,
): string {
  if (collation === undefined) return "";
  if (
    typeof collation !== "string" ||
    !/^[A-Za-z][A-Za-z0-9_]*$/.test(collation) ||
    collation.toLowerCase() === "database_default" ||
    !/^(?:n?varchar|n?char)\(\d+\)$/i.test(identityType)
  ) {
    throw new Error(
      "INSERT verification cannot capture MSSQL primary-key collation metadata; no data was written.",
    );
  }
  return ` COLLATE ${collation}`;
}

export function mssqlInsertIdentityType(column: ColumnTypeMeta): string {
  if (isMssqlSqlVariantPrimaryKeyColumn(column)) return "sql_variant";
  const native = column.nativeType.trim();
  const type = /^(?:timestamp|rowversion)$/i.test(native)
    ? "binary(8)"
    : /^sysname$/i.test(native)
      ? "nvarchar(128)"
      : native;
  if (
    !/^(?:bigint|int|integer|smallint|tinyint|bit|float(?:\(\d+\))?|real|money|smallmoney|uniqueidentifier|hierarchyid|sql_variant|date|datetime|smalldatetime|(?:datetime2|datetimeoffset|time)(?:\(\d+\))?|(?:decimal|numeric)(?:\(\d+(?:\s*,\s*\d+)?\))?|(?:n?varchar|n?char|varbinary|binary)(?:\(\d+\))?)$/i.test(
      type,
    )
  ) {
    throw new Error(
      `INSERT verification cannot capture MSSQL primary key type ${native}; no data was written.`,
    );
  }
  return type;
}
