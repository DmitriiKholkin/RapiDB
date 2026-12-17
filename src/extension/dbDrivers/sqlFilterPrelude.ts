import { markRequestRefusal } from "./requestRefusal";

export function splitSqlFilterList(value: string): string[] {
  return value
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean);
}

export function assertSqlFilterBindLimit(
  engine: string,
  limit: number,
  count: number,
): void {
  if (count > limit) {
    throw markRequestRefusal(
      new Error(
        `[RapiDB Filter] ${engine} allows at most ${limit.toLocaleString("en-US")} parameters per table query, including paging.`,
      ),
    );
  }
}
