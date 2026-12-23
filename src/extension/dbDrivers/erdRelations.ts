import type { ErdRelations } from "./types";

/** A table marker distinguishes an empty catalog from an omitted table.
 * Drivers emit only unconditional, enforced unique/primary keys: ERD uses
 * indexes solely to decide whether the referencing columns are unique.
 * An index part that is not a plain column has a null `col`, which leaves out
 * the whole index: without that part its columns would look unique. An empty
 * string is a real SQLite column name. */
export type ErdRelationRow = {
  tbl: string;
  key_name: string;
  ref_schema: string;
  ref_table: string;
  ref_col: string;
} & (
  | { kind: "I"; col: string | null }
  | { kind: "T" | "F" | "C"; col: string }
);

export function groupErdRelations(rows: ErdRelationRow[]) {
  const result = new Map<string, ErdRelations>();
  const indexes = new Map<
    string,
    { entry: ErdRelations; columns: (string | null)[] }
  >();
  for (const row of rows) {
    let entry = result.get(row.tbl);
    if (!entry) {
      entry = { uniqueColumnSets: [], foreignKeys: [] };
      result.set(row.tbl, entry);
    }
    if (row.kind === "F") {
      entry.foreignKeys.push({
        constraintName: row.key_name,
        column: row.col,
        referencedSchema: row.ref_schema,
        referencedTable: row.ref_table,
        referencedColumn: row.ref_col,
      });
    } else if (row.kind === "I") {
      const key = JSON.stringify([row.tbl, row.key_name]);
      let index = indexes.get(key);
      if (!index) {
        index = { entry, columns: [] };
        indexes.set(key, index);
      }
      index.columns.push(row.col);
    }
  }
  for (const { entry, columns } of indexes.values()) {
    if (columns.every((column) => column !== null)) {
      entry.uniqueColumnSets.push(columns);
    }
  }
  return result;
}
