import { canonicalizeExactNumeric } from "../dbDrivers/numericUtils";
import type {
  ColumnTypeMeta,
  SqlDriver,
  TransactionOperation,
  TransactionVerification,
} from "../dbDrivers/types";
import {
  mssqlInsertIdentityExpression,
  oracleCapturedIdentityComparison,
} from "./insertIdentitySql";
import { buildInsertRowOperation } from "./insertSql";
import { tableDataReference } from "./tableDataReference";
import { verificationProjection, writableEntries } from "./updateSql";

export function prepareInsertVerification(
  driver: SqlDriver,
  backend: string | undefined,
  database: string,
  schema: string,
  table: string,
  requested: Record<string, unknown>,
  columns: ColumnTypeMeta[],
  operation: TransactionOperation,
): TransactionVerification | undefined {
  const columnMap = new Map(columns.map((column) => [column.name, column]));
  const keys = columns.filter((column) => column.isPrimaryKey);
  const writable = writableEntries(requested, columnMap);
  let keyRequired = false;
  const values = writable.flatMap(([name, expectedValue]) => {
    const column = columnMap.get(name);
    if (
      backend === "oracle" &&
      column?.isPrimaryKey &&
      /^(?:DATE$|TIMESTAMP(?:\(|\s|$))/i.test(column.nativeType.trim())
    )
      return [];
    if (
      column?.isPrimaryKey &&
      driver.coerceInputValue(expectedValue, column) === null &&
      ((backend === "sqlite" &&
        keys.length === 1 &&
        column.nativeType.trim().toUpperCase() === "INTEGER") ||
        (backend === "mysql" && column.identityGeneration === "auto_increment"))
    )
      return [];
    if (!column) return [];
    const check = driver.checkPersistedEdit(column, expectedValue);
    if (!check?.shouldVerify) return [];
    keyRequired ||= !check.keyOptional;
    return [{ column, expectedValue }];
  });
  if (!values.length) return undefined;
  if (!keys.length) {
    if (
      backend === "pg" &&
      values.every(({ column }) => column.postgresReturning)
    ) {
      const params = [...(operation.params ?? [])];
      operation.sql += ` RETURNING ${verificationProjection(driver, values, params)}`;
      operation.params = params;
      operation.captureIdentity = {};
      operation.expectedAffectedRows = 1;
      return {
        rowIndex: 0,
        mutation: "insert",
        sql: operation.sql,
        params: [],
        values,
        identity: { operationIndex: 0, parameterIndexes: [], returned: true },
      };
    }
    if (!keyRequired) return undefined;
    throw new Error(
      "INSERT verification requires a reliable primary key; no data was written.",
    );
  }
  const qualified = tableDataReference(
    driver,
    database,
    schema,
    table,
    columns,
  );
  const keyValues = keys.map((column) =>
    requested[column.name] === undefined
      ? null
      : driver.coerceInputValue(requested[column.name], column),
  );
  const generated = keys.some(
    (column, index) =>
      requested[column.name] === undefined || keyValues[index] === null,
  );
  const supportsReturning =
    backend === "sqlite" ||
    backend === "pg" ||
    backend === "mssql" ||
    backend === "oracle";
  const mysqlAutoKey =
    backend === "mysql"
      ? keys.find((column) => column.identityGeneration === "auto_increment")
      : undefined;
  const captureKeys = supportsReturning || Boolean(mysqlAutoKey);
  if (captureKeys || generated) {
    if (
      backend === "sqlite" ||
      backend === "pg" ||
      backend === "mssql" ||
      backend === "oracle"
    ) {
      Object.assign(
        operation,
        buildInsertRowOperation(
          driver,
          database,
          schema,
          table,
          requested,
          columns,
          { backend, columns: keys },
        ),
      );
    } else if (backend === "mysql") {
      if (!mysqlAutoKey) {
        const generatedKeys = keys
          .filter((_, index) => keyValues[index] === null)
          .map(({ name }) => JSON.stringify(name))
          .join(", ");
        throw new Error(
          `MySQL does not tell RapiDB which value a DEFAULT gave the primary key ${generatedKeys}, so the new row could not be checked; no data was written. Type a value for the key instead, for example one from SELECT UUID().`,
        );
      }
      operation.captureIdentity = {
        mysqlInsertId: {
          sql: `SELECT ${keys.map((column, index) => `${driver.buildTablePrimaryKeyExpr?.(column) ?? driver.quoteIdentifier(column.name)} AS ${driver.quoteIdentifier(`__col_${index}`)}`).join(", ")} FROM ${qualified} WHERE ${driver.quoteIdentifier(mysqlAutoKey.name)} = ${driver.buildInsertValueExpr(mysqlAutoKey, 1)} LIMIT 2`,
          ...(writable.some(
            ([name, value]) =>
              name === mysqlAutoKey.name &&
              canonicalizeExactNumeric(
                driver.coerceInputValue(value, mysqlAutoKey),
                null,
              )?.canonical === "0",
          )
            ? {
                zero: {
                  columnName: mysqlAutoKey.name,
                  keyIndex: keys.indexOf(mysqlAutoKey),
                  guardSql: `SELECT 1 FROM ${qualified} WHERE ${driver.quoteIdentifier(mysqlAutoKey.name)} = ${driver.buildInsertValueExpr(mysqlAutoKey, 1)} LIMIT 1 FOR UPDATE`,
                },
              }
            : {}),
        },
      };
      operation.expectedAffectedRows = 1;
    } else {
      throw new Error(
        "INSERT verification cannot capture this generated primary key on this backend; no data was written. Provide the primary key explicitly.",
      );
    }
  }
  const keyBinds = keys.map((column, index) => {
    const name = driver.quoteIdentifier(column.name);
    const domainEnum = column.postgresDomainEnumBase
      ? driver.buildPrimaryKeyComparison?.(column, keyValues[index], index + 1)
      : null;
    if (domainEnum) return { ...domainEnum, comparison: domainEnum.sql };
    const mysqlKey =
      backend === "mysql" && !captureKeys && keyValues[index] !== null;
    const written = mysqlKey
      ? driver.buildWrittenPrimaryKeyComparison?.(
          column,
          keyValues[index],
          index + 1,
        )
      : null;
    if (written) return { ...written, comparison: written.sql };
    const comparison =
      mysqlKey && column.category !== "spatial"
        ? driver.buildOriginalValueComparisonWithParams?.(
            column,
            keyValues[index],
            index + 1,
          )
        : null;
    if (comparison) return { ...comparison, comparison: comparison.sql };
    const mutation = mysqlKey
      ? driver.buildMutationValueExpr?.(
          column,
          keyValues[index],
          "insert",
          undefined,
          index + 1,
        )
      : null;
    const bind =
      mutation && mutation.sql !== "?"
        ? { sql: mutation.sql, params: mutation.params }
        : {
            sql: driver.buildInsertValueExpr(column, index + 1),
            params: [keyValues[index]],
          };
    return { ...bind, comparison: `${name} = ${bind.sql}` };
  });
  const keyBindParams = keyBinds.flatMap((bind) => bind.params);
  if (backend === "mysql" && !captureKeys) {
    operation.captureIdentity = {
      mysqlKeyGuard: {
        sql: `SELECT 1 FROM ${qualified} WHERE ${keyBinds.map((bind) => bind.comparison).join(" AND ")} LIMIT 1 FOR UPDATE`,
        params: keyBindParams,
      },
    };
    operation.expectedAffectedRows = 1;
  }
  const params = captureKeys ? keys.map(() => null) : [...keyBindParams];
  const select = `SELECT ${verificationProjection(driver, values, params)} FROM ${qualified}`;
  if (backend === "sqlite" && driver.buildTablePrimaryKeyExpr) {
    return {
      rowIndex: 0,
      mutation: "insert",
      sql: select,
      params: keys.map(() => null),
      values,
      sqlitePrimaryKeyColumns: keys.map(({ name }) => name),
      identity: {
        operationIndex: 0,
        parameterIndexes: keys.map((_, index) => index),
        allowNull: true,
      },
    };
  }
  return {
    rowIndex: 0,
    mutation: "insert",
    sql: `${select} WHERE ${keys
      .map((column, index) => {
        if (!captureKeys) return keyBinds[index].comparison;
        if (
          (backend === "pg" &&
            (column.postgresDomainEnumBase ||
              column.postgresArrayPrimaryKey ||
              column.postgresIntervalPrimaryKey)) ||
          (backend === "mysql" && driver.buildTablePrimaryKeyExpr?.(column))
        ) {
          return (
            driver.buildPrimaryKeyComparison?.(column, null, index + 1)?.sql ??
            keyBinds[index].comparison
          );
        }
        const name = driver.quoteIdentifier(column.name);
        if (backend === "oracle") {
          return oracleCapturedIdentityComparison(column, name, index + 1);
        }
        const expression =
          backend === "mssql"
            ? mssqlInsertIdentityExpression(column, name)
            : name;
        const bind = backend === "mssql" ? "?" : keyBinds[index].sql;
        return `${expression} ${backend === "sqlite" ? "IS" : "="} ${bind}`;
      })
      .join(" AND ")}`,
    params,
    values,
    ...(captureKeys
      ? {
          identity: {
            operationIndex: 0,
            parameterIndexes: keys.map((_, index) => index),
            ...(backend === "sqlite" ? { allowNull: true } : {}),
          },
        }
      : {}),
  };
}
