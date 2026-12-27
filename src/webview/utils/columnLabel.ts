/** The name to show: MongoDB fields and SQLite columns may be named "". */
export function columnLabel(name: string): string {
  return name === "" ? "(empty name)" : name;
}
