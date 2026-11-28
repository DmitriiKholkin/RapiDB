import {
  compareNumericTokens,
  normalizeNumericToken,
} from "../../shared/numericNormalization";
import type { TypeCategory } from "../../shared/tableTypes";
import { markRequestRefusal } from "./requestRefusal";

// Checks of typed filter operands that every driver shares, raised before
// anything is sent. Kept free of driver imports so NoSQL drivers can use it.

function isValidDateOnly(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const parsed = new Date(`${value}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime())) return false;
  const [year, month, day] = value.split("-").map(Number);
  return (
    parsed.getUTCFullYear() === year &&
    parsed.getUTCMonth() + 1 === month &&
    parsed.getUTCDate() === day
  );
}

/**
 * A refusal that names the column, the operator, the value given and the
 * form the column's type needs, raised before anything is sent.
 */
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
// Hours past 23 and a leading sign or day count: MySQL TIME is a duration.
const TIME_FILTER_TEXT_RE =
  /^-?(?:\d+ )?(\d{1,3}):(\d{2})(?::(\d{2})(?:\.\d+)?)?\s*(?:Z|[+-]\d{2}(?::?\d{2})?)?$/i;
/** A date, or a date and time, in the ISO/SQL forms every SQL engine reads. */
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
/**
 * Comparable instant of a temporal filter bound, or null when the two bounds
 * cannot be compared without the session's time zone.
 */
function temporalBoundKey(value: string): { zoned: boolean; key: number } {
  const match = TEMPORAL_FILTER_TEXT_RE.exec(value.trim());
  if (!match) return { zoned: false, key: Number.NaN };
  const [, year, month, day, hours, minutes, seconds, fraction, zone] = match;
  let key = Date.UTC(
    Number(year),
    Number(month) - 1,
    Number(day),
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
/**
 * Refuses a between whose lower bound is greater than its upper bound: SQL
 * BETWEEN would match nothing, which reads like an answer.
 */
export function assertFilterBetweenOrder(
  column: { name: string; category: TypeCategory },
  bounds: readonly [string, string],
  /** The bounds as the caller gave them, when they were rewritten. */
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
    isTemporalFilterText(low) &&
    isTemporalFilterText(high)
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
    throw markRequestRefusal(
      new Error(
        `[RapiDB Filter] Column ${column.name} between needs the lower bound first: ${JSON.stringify(shown[0])} is greater than ${JSON.stringify(shown[1])}, so it would match nothing. Pass [${JSON.stringify(shown[1])}, ${JSON.stringify(shown[0])}].`,
      ),
    );
  }
}
