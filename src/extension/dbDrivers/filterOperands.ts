import {
  compareNumericTokens,
  normalizeNumericToken,
} from "../../shared/numericNormalization";
import type { TypeCategory } from "../../shared/tableTypes";
import { isValidDateOnly } from "../utils/dateUtils";
import { markRequestRefusal } from "./requestRefusal";
import { splitSqlFilterList } from "./sqlFilterPrelude";

export function invalidTypedFilterValueError(
  columnName: string,
  operator: string,
  value: string,
  expected: string,
): Error {
  const shown = value.length > 80 ? `${value.slice(0, 80)}…` : value;
  return markRequestRefusal(
    new Error(
      `[RapiDB Filter] Column ${columnName} cannot compare ${JSON.stringify(shown)} with ${operator}: it expects ${expected}.`,
    ),
  );
}
export const NUMBER_FILTER_FORMAT = "a number, such as 42 or -1.5";
export const DATE_FILTER_FORMAT = "a date as YYYY-MM-DD";
export const DATETIME_FILTER_FORMAT =
  "a date and time as YYYY-MM-DD HH:MM:SS[.fff], optionally with Z or an offset such as +02:00 (a date alone means midnight)";
export const TIME_FILTER_FORMAT = "a time as HH:MM:SS[.fff]";
const TEMPORAL_FILTER_TEXT_RE =
  /^(\d{4})-(\d{1,2})-(\d{1,2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:[.,](\d+))?)?)?\s*(Z|[+-]\d{2}(?::?\d{2})?)?$/i;
const TIME_FILTER_TEXT_RE =
  /^-?(?:\d+ )?(\d{1,3}):(\d{2})(?::(\d{2})(?:\.\d+)?)?\s*(?:Z|[+-]\d{2}(?::?\d{2})?)?$/i;
export function isTemporalFilterText(value: string): boolean {
  const match = TEMPORAL_FILTER_TEXT_RE.exec(value.trim());
  if (!match) return false;
  const [, year, month, day, hours, minutes, seconds] = match;
  const date = `${year}-${month.padStart(2, "0")}-${day.padStart(2, "0")}`;
  return (
    isValidDateOnly(date) &&
    (hours === undefined || Number(hours) < 24) &&
    (minutes === undefined || Number(minutes) < 60) &&
    (seconds === undefined || Number(seconds) < 60)
  );
}
export function isTimeFilterText(value: string): boolean {
  const match = TIME_FILTER_TEXT_RE.exec(value.trim());
  return (
    match !== null &&
    Number(match[2]) < 60 &&
    (match[3] === undefined || Number(match[3]) < 60)
  );
}
const COMPARISON_FILTER_OPERATORS = ["eq", "neq", "gt", "gte", "lt", "lte"];
export function isComparisonFilterOperator(operator: string): boolean {
  return COMPARISON_FILTER_OPERATORS.includes(operator);
}
export function isTemporalCategory(
  category: string,
): category is "date" | "time" | "datetime" {
  return category === "date" || category === "time" || category === "datetime";
}
/**
 * What a single-precision column stores for a number. A number it cannot hold
 * (too large, or too close to zero) stays as it is and equals no stored value.
 */
export function singlePrecisionFilterNumber(value: number): number {
  const single = Math.fround(value);
  return Number.isFinite(single) && (single !== 0 || value === 0)
    ? single
    : value;
}
export function hasNumericFilterOperands(
  operator: string,
  value: string | [string, string],
): boolean {
  const operands = Array.isArray(value)
    ? value
    : operator === "in"
      ? splitSqlFilterList(value)
      : [value];
  return operands.every(
    (operand) => operand.trim() !== "" && !Number.isNaN(Number(operand)),
  );
}
/** Oracle writes a BC year with a minus sign. */
function withoutYearSign(value: string): string {
  return value.trim().replace(/^-/, "");
}
function temporalBoundKey(value: string): { zoned: boolean; key: number } {
  const match = TEMPORAL_FILTER_TEXT_RE.exec(withoutYearSign(value));
  if (!match) return { zoned: false, key: Number.NaN };
  const [, year, month, day, hours, minutes, seconds, fraction, zone] = match;
  const date = new Date(0);
  // Date.UTC would read the years 0 to 99 as 1900 to 1999.
  date.setUTCFullYear(
    value.trim().startsWith("-") ? -Number(year) : Number(year),
    Number(month) - 1,
    Number(day),
  );
  let key = date.setUTCHours(
    Number(hours ?? 0),
    Number(minutes ?? 0),
    Number(seconds ?? 0),
  );
  key += Number(`0.${fraction ?? "0"}`) * 1000;
  if (zone && zone.toUpperCase() !== "Z") {
    const [, sign, offsetHours, offsetMinutes = "0"] =
      /^([+-])(\d{2}):?(\d{2})?$/.exec(zone) ?? [];
    const offset = (Number(offsetHours) * 60 + Number(offsetMinutes)) * 60_000;
    key -= sign === "-" ? -offset : offset;
  }
  return { zoned: zone !== undefined, key };
}
export function assertFilterBetweenOrder(
  column: { name: string; category: TypeCategory },
  bounds: readonly [string, string],
  shown: readonly [string, string] = bounds,
): void {
  const [low, high] = bounds;
  let order: number | null = null;
  if (
    column.category === "integer" ||
    column.category === "float" ||
    column.category === "decimal"
  ) {
    const left = normalizeNumericToken(low);
    const right = normalizeNumericToken(high);
    if (left !== null && right !== null) {
      order = Math.sign(compareNumericTokens(left, right) ?? 0);
    }
  } else if (
    (column.category === "date" || column.category === "datetime") &&
    isTemporalFilterText(withoutYearSign(low)) &&
    isTemporalFilterText(withoutYearSign(high))
  ) {
    const left = temporalBoundKey(low);
    const right = temporalBoundKey(high);
    if (
      left.zoned === right.zoned &&
      Number.isFinite(left.key) &&
      Number.isFinite(right.key)
    ) {
      order = Math.sign(left.key - right.key);
    }
  }
  if (order === 1) {
    const [high, low] = shown.map((bound) => JSON.stringify(bound));
    const reason = `[RapiDB Filter] Column ${column.name} between needs the lower bound first: ${high} is greater than ${low}, so it would match nothing.`;
    // The Table Viewer has two boxes; MCP read_table takes a JSON pair.
    throw markRequestRefusal(
      new Error(
        `${reason} Put ${low} in the first box and ${high} in the second.`,
      ),
      `${reason} Pass [${low}, ${high}].`,
    );
  }
}
