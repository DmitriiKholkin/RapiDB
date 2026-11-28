import { keepsFilterValueAsEntered } from "../../shared/tableTypes";
import { markRequestRefusal } from "./requestRefusal";
import type {
  ColumnTypeMeta,
  FilterConditionResult,
  FilterOperator,
} from "./types";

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

export interface SqlFilterPreambleInput {
  column: ColumnTypeMeta;
  operator: FilterOperator;
  value: string | [string, string] | undefined;
  quoteIdentifier: (identifier: string) => string;
}

export type SqlFilterPreambleResult =
  | {
      kind: "resolved";
      condition: FilterConditionResult;
    }
  | {
      kind: "ready";
      columnSql: string;
      value: string | [string, string];
    }
  | null;

export function createSqlFilterPreamble({
  column,
  operator,
  value,
  quoteIdentifier,
}: SqlFilterPreambleInput): SqlFilterPreambleResult {
  const columnSql = quoteIdentifier(column.name);
  switch (operator) {
    case "is_null":
      return {
        kind: "resolved",
        condition: { sql: `${columnSql} IS NULL`, params: [] },
      };
    case "is_not_null":
      return {
        kind: "resolved",
        condition: { sql: `${columnSql} IS NOT NULL`, params: [] },
      };
    default:
      if (!column.filterable || value === undefined) {
        return null;
      }
      if (
        operator === "in" &&
        typeof value === "string" &&
        splitSqlFilterList(value).length === 0
      ) {
        throw markRequestRefusal(
          new Error(
            `[RapiDB Filter] Column ${column.name} expects a filter value.`,
          ),
        );
      }

      return {
        kind: "ready",
        columnSql,
        value:
          typeof value === "string" &&
          !keepsFilterValueAsEntered(column.category, operator)
            ? value.trim()
            : value,
      };
  }
}
