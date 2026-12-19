import type { ErdRelations } from "./types";

/** A table marker distinguishes an empty catalog from an omitted table.
 * Drivers emit only unconditional unique/primary keys: ERD uses indexes
 * solely to decide whether the referencing columns are unique. */
export interface ErdRelationRow {
  tbl: string;
  kind: "T" | "I" | "F" | "C";
  key_name: string;
  col: string;
  ref_schema: string;
  ref_table: string;
  ref_col: string;
}

export function groupErdRelations(rows: ErdRelationRow[]) {
  const result = new Map<string, ErdRelations>();
  const indexes = new Map<string, string[]>();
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
    } else if (row.kind === "I" && row.col) {
      const key = JSON.stringify([row.tbl, row.key_name]);
      let index = indexes.get(key);
      if (!index) {
        index = [];
        indexes.set(key, index);
        entry.uniqueColumnSets.push(index);
      }
      index.push(row.col);
    }
  }
  return result;
}
