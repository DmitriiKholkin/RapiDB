export function isPostgresQueryDatabase(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !value.includes("\0");
}
