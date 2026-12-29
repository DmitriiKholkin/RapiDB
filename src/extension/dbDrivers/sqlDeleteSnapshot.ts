import { createHash } from "node:crypto";
import type { ConnectionType } from "../../shared/connectionTypes";
import type { SqlDeleteObservation } from "../../shared/sqlDeleteObservation";
import { mssqlSqlVariantPrimaryKeyExpression } from "./mssqlSqlVariantIdentity";
import { sqliteTableSchema } from "./sqliteAttachmentTarget";
import type { ColumnTypeMeta, SqlDriver } from "./types";

interface SqlDeleteSnapshot {
  readonly expressions: readonly string[];
  readonly shape: string;
  readonly valuePattern: RegExp;
  readonly oracleLobLock?: boolean;
}

export function isSqlDeleteBackend(type: ConnectionType | undefined): boolean {
  return (
    type === "pg" ||
    type === "sqlite" ||
    type === "mysql" ||
    type === "mssql" ||
    type === "oracle"
  );
}

export function buildSqlDeleteSnapshot(
  backend: ConnectionType | undefined,
  driver: Pick<SqlDriver, "quoteIdentifier" | "buildTablePrimaryKeyExpr">,
  columns: readonly ColumnTypeMeta[],
): SqlDeleteSnapshot | undefined {
  if (!columns.some((column) => column.isPrimaryKey)) return undefined;
  const shape = createHash("sha256")
    .update(JSON.stringify([backend, columns]))
    .digest("hex");
  if (backend === "pg") {
    return {
      shape,
      expressions: [
        `(tableoid::pg_catalog.text || ':' || xmin::pg_catalog.text || ':' || ctid::pg_catalog.text) COLLATE pg_catalog."C"`,
      ],
      valuePattern: /^\d+:\d+:\(\d+,\d+\)$/,
    };
  }
  if (backend === "mssql") {
    const version = columns.find((column) =>
      ["rowversion", "timestamp"].includes(typeName(column)),
    );
    if (version && !version.nullable) {
      const legacyLobs = columns.filter((column) =>
        ["text", "ntext", "image"].includes(typeName(column)),
      );
      return {
        shape,
        expressions: [
          `CONVERT(varchar(16), CONVERT(binary(8), ${driver.quoteIdentifier(version.name)}), 2)`,
          ...legacyLobs.map((column) =>
            mssqlLeaf(driver.quoteIdentifier(column.name), typeName(column)),
          ),
        ],
        valuePattern: /^(?:[0-9a-f]{16}|[0-9a-f]{64})$/i,
      };
    }
  }

  const combine = (left: string, right: string): string => {
    if (backend === "sqlite") return `RAPIDB_DELETE_HASH(${left} || ${right})`;
    return `SHA2(CONCAT(${left}, ${right}), 256)`;
  };
  const leaves: string[] = [];
  for (const column of columns) {
    const name = driver.quoteIdentifier(column.name);
    const type = typeName(column);
    const expression =
      backend === "sqlite"
        ? sqliteLeaf(name, driver.buildTablePrimaryKeyExpr?.(column))
        : backend === "mysql"
          ? mysqlLeaf(name, type, column)
          : backend === "mssql"
            ? mssqlLeaf(name, type)
            : backend === "oracle"
              ? oracleLeaf(name, type)
              : undefined;
    if (!expression) return undefined;
    leaves.push(expression);
  }
  return {
    shape,
    expressions:
      backend === "oracle" || backend === "mssql"
        ? leaves
        : [balanced(leaves, combine)],
    valuePattern: /^[0-9a-f]{64}$/i,
    ...(backend === "oracle" &&
    columns.some((column) => isOracleLob(typeName(column)))
      ? { oracleLobLock: true }
      : {}),
  };
}

const NULL_DIGEST = `'${"0".repeat(64)}'`;

function typeName(column: ColumnTypeMeta): string {
  return (column.baseType ?? column.nativeType)
    .replace(/\([^)]*\)/g, "")
    .trim()
    .toLowerCase();
}

function balanced(
  leaves: string[],
  combine: (left: string, right: string) => string,
): string {
  if (leaves.length === 1) return leaves[0];
  const mid = Math.floor(leaves.length / 2);
  return combine(
    balanced(leaves.slice(0, mid), combine),
    balanced(leaves.slice(mid), combine),
  );
}

function sqliteLeaf(
  name: string,
  expr: string | null | undefined,
): string | undefined {
  return expr
    ? `RAPIDB_DELETE_HASH(CASE WHEN typeof(${name}) = 'real' THEN ${name} ELSE COALESCE(${expr}, 'n:') END)`
    : undefined;
}

function mysqlLeaf(
  name: string,
  type: string,
  column: ColumnTypeMeta,
): string | undefined {
  let bytes: string;
  if (type === "timestamp") {
    bytes = `CAST(CAST(UNIX_TIMESTAMP(${name}) AS DECIMAL(20,6)) AS BINARY)`;
  } else if (column.category === "spatial") {
    bytes = `CONCAT(ST_SRID(${name}), ':', ST_AsWKB(${name}))`;
  } else if (
    /^(?:float|double|double precision|real)(?: unsigned)?$/.test(type)
  ) {
    bytes = `CAST((${name} * 1e0) AS BINARY)`;
  } else if (
    ["enum", "set", "bit", "year"].includes(type) ||
    type.endsWith(" zerofill")
  ) {
    // The DELETE also says key = 42, and MySQL then hashes that 42 instead of
    // the column. As a number both give the same text; 00000042 would not.
    bytes = `CAST((${name} + 0) AS BINARY)`;
  } else if (
    /^(?:tinyint|smallint|mediumint|int|integer|bigint|decimal|numeric)(?: unsigned)?$/.test(
      type,
    ) ||
    /^(?:var)?(?:char|binary)$|^(?:tiny|medium|long)?(?:text|blob)$/.test(
      type,
    ) ||
    ["date", "datetime", "time"].includes(type)
  ) {
    bytes = `CAST(${name} AS BINARY)`;
  } else {
    return nullOnly(name);
  }
  return `CASE WHEN ${name} IS NULL THEN ${NULL_DIGEST} ELSE SHA2(${bytes}, 256) END`;
}

function mssqlHash(bytes: string): string {
  return `CONVERT(varchar(64), HASHBYTES('SHA2_256', ${bytes}), 2)`;
}

function mssqlLeaf(name: string, type: string): string {
  let bytes: string;
  switch (type) {
    case "sql_variant":
      bytes = `CONVERT(varbinary(max), ${mssqlSqlVariantPrimaryKeyExpression(name)})`;
      break;
    case "geometry":
    case "geography":
      bytes = `CONVERT(binary(4), ${name}.STSrid) + ${name}.AsBinaryZM()`;
      break;
    case "text":
      bytes = `CONVERT(varbinary(max), CONVERT(varchar(max), ${name}))`;
      break;
    case "ntext":
    case "xml":
      bytes = `CONVERT(varbinary(max), CONVERT(nvarchar(max), ${name}))`;
      break;
    default:
      if (
        !/^(?:bigint|binary|bit|char|date|datetime|datetime2|datetimeoffset|decimal|float|image|int|money|nchar|numeric|nvarchar|real|rowversion|smalldatetime|smallint|smallmoney|time|timestamp|tinyint|uniqueidentifier|varbinary|varchar)$/.test(
          type,
        )
      )
        return nullOnly(name);
      bytes = `CONVERT(varbinary(max), ${name})`;
  }
  return `CASE WHEN ${name} IS NULL THEN ${NULL_DIGEST} ELSE ${mssqlHash(bytes)} END`;
}

function oracleHash(value: string): string {
  return `RAWTOHEX(STANDARD_HASH(${value}, 'SHA256'))`;
}

function isOracleLob(type: string): boolean {
  return ["clob", "nclob", "blob"].includes(type);
}

function oracleLeaf(name: string, type: string): string | undefined {
  const onNull = `CASE WHEN ${name} IS NULL THEN ${NULL_DIGEST}`;
  let value: string;
  if (isOracleLob(type)) {
    const length = `DBMS_LOB.GETLENGTH(${name})`;
    const limit = type === "blob" ? 2000 : 500;
    return `${onNull} WHEN ${length} = 0 THEN '${"1".repeat(64)}' WHEN ${length} <= ${limit} THEN ${oracleHash(`DBMS_LOB.SUBSTR(${name}, ${limit}, 1)`)} END`;
  }
  if (/^(?:n?char|n?varchar2|raw|rowid|urowid)$/.test(type)) {
    value = name;
  } else if (
    /^(?:number|float|binary_float|binary_double|date|timestamp(?: with (?:local )?time zone)?|interval (?:year to month|day to second))$/.test(
      type,
    )
  ) {
    value = `DUMP(${name}, 16)`;
  } else {
    return type === "long" || type === "long raw" ? undefined : nullOnly(name);
  }
  return `${onNull} ELSE ${oracleHash(value)} END`;
}

function nullOnly(name: string): string {
  return `CASE WHEN ${name} IS NULL THEN ${NULL_DIGEST} END`;
}

export function readSqlDeleteObservations(
  snapshot: SqlDeleteSnapshot,
  rows: readonly Record<string, unknown>[],
  index: number,
): Array<SqlDeleteObservation | null> {
  return rows.map((row) => {
    const values = snapshot.expressions.map(
      (_, offset) => row[`__col_${index + offset}`],
    );
    return values.every(
      (value): value is string =>
        typeof value === "string" && snapshot.valuePattern.test(value),
    )
      ? { shape: snapshot.shape, values }
      : null;
  });
}

export function sqlDeleteSnapshotComparison(
  backend: ConnectionType | undefined,
  expression: string,
  paramIndex: number,
): string {
  if (backend === "mysql")
    return `CAST((${expression}) AS BINARY) = CAST(? AS BINARY)`;
  return `(${expression}) = ${placeholder(backend, paramIndex)}`;
}

function placeholder(
  backend: ConnectionType | undefined,
  paramIndex: number,
): string {
  return backend === "pg"
    ? `$${paramIndex}`
    : backend === "oracle"
      ? `:${paramIndex}`
      : "?";
}

/**
 * True while the table has as many columns as the snapshot was built from. The
 * DELETE holds the table's lock when it reads the catalog, so no column can
 * appear in between; a dropped or renamed one fails the snapshot expressions.
 * Count what the driver's describeColumns lists, or every delete is refused.
 */
export function sqlDeleteColumnGuard(
  backend: ConnectionType | undefined,
  driver: Pick<SqlDriver, "quoteIdentifier" | "qualifiedTableName">,
  target: { database: string; schema: string; table: string },
  columnCount: number,
  params: unknown[],
): string {
  const { database, schema, table } = target;
  const bind = (value: string) => {
    params.push(value);
    return placeholder(backend, params.length);
  };
  const qualified = () =>
    bind(driver.qualifiedTableName(database, schema, table));
  let from: string;
  switch (backend) {
    case "pg": {
      // Under REPEATABLE READ and SERIALIZABLE the catalog is read as it was
      // before the DELETE waited for the table's lock. The privilege functions
      // see it as it is now: NULL for a column that does not exist, and an
      // added one takes the number after the last. An older server may answer for
      // any number, so compare with one that cannot exist.
      const relation = `${qualified()}::pg_catalog.regclass`;
      const missing = (attnum: string) =>
        `pg_catalog.has_column_privilege(${relation}, (${attnum})::pg_catalog.int2, 'SELECT') IS NULL`;
      return `(SELECT COUNT(*) FILTER (WHERE NOT attisdropped) = ${columnCount} AND (${missing("MAX(attnum) + 1")}) = (${missing("32767")}) FROM pg_catalog.pg_attribute WHERE attrelid = ${relation} AND attnum > 0)`;
    }
    case "mysql":
      from = `information_schema.COLUMNS WHERE TABLE_SCHEMA = ${bind(database)} AND TABLE_NAME = ${bind(table)}`;
      break;
    case "mssql": {
      const sys = database ? `${driver.quoteIdentifier(database)}.sys` : "sys";
      from = `${sys}.columns c JOIN ${sys}.types t ON t.user_type_id = c.user_type_id WHERE c.object_id = OBJECT_ID(${qualified()})`;
      break;
    }
    case "oracle":
      from = `SYS.ALL_TAB_COLS WHERE OWNER = ${bind(schema)} AND TABLE_NAME = ${bind(table)} AND HIDDEN_COLUMN = 'NO'`;
      break;
    default:
      from = `pragma_table_xinfo(${bind(table)}, ${bind(sqliteTableSchema(database, schema))}) WHERE hidden <> 1`;
  }
  return `(SELECT COUNT(*) FROM ${from}) = ${columnCount}`;
}
