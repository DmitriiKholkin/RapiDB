import type { ColumnMeta } from "./types";

/** What the table looked like when these columns were described. */
export const MYSQL_TABLE_FINGERPRINT = Symbol("rapidb.mysqlTableFingerprint");

// One number per column from what a page read, a row key or an edit depends
// on. The sum is a table's fingerprint: 48 bits a column cannot overflow the
// DECIMAL sum, and the ordinal makes it sensitive to the order.
export function mysqlColumnHashSql(alias: string): string {
  return `CAST(CONV(LEFT(SHA2(CONCAT_WS(',', ${alias}.ORDINAL_POSITION, ${alias}.COLUMN_TYPE, ${alias}.IS_NULLABLE, ${alias}.COLUMN_KEY = 'PRI', ${alias}.EXTRA, IFNULL(${alias}.COLLATION_NAME, ''), MD5(IFNULL(${alias}.GENERATION_EXPRESSION, '')), ${alias}.COLUMN_NAME), 256), 12), 16, 10) AS UNSIGNED)`;
}

/**
 * Binds: database, table. Inside a read of the same table the metadata lock of
 * that statement covers it, so it describes exactly the rows it comes with.
 */
export const MYSQL_TABLE_FINGERPRINT_SQL = `(SELECT CAST(SUM(${mysqlColumnHashSql("rapidb_c")}) AS CHAR) FROM information_schema.COLUMNS rapidb_c WHERE rapidb_c.TABLE_SCHEMA = ? AND rapidb_c.TABLE_NAME = ?)`;

export function sumMysqlColumnHashes(
  hashes: readonly unknown[],
): string | undefined {
  let sum = 0n;
  for (const hash of hashes) {
    if (!/^\d+$/.test(String(hash))) return undefined;
    sum += BigInt(String(hash));
  }
  return hashes.length > 0 ? String(sum) : undefined;
}

/** Also tells apart what no column shows, such as another collation. */
export function sameTableColumns(
  left: readonly ColumnMeta[],
  right: readonly ColumnMeta[],
): boolean {
  return (
    left === right ||
    (mysqlTableFingerprint(left) === mysqlTableFingerprint(right) &&
      JSON.stringify(left) === JSON.stringify(right))
  );
}

export function mysqlTableFingerprint(
  columns: readonly ColumnMeta[] | undefined,
): string | undefined {
  return columns?.[0] && Reflect.get(columns[0], MYSQL_TABLE_FINGERPRINT);
}
