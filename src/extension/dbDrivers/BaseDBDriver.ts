import type { DdlOnlyDbObjectKind } from "../../shared/dbObjectKinds";
import { normalizeNumericToken } from "../../shared/numericNormalization";
import {
  keepsFilterValueAsEntered,
  normalizeBinaryHexDisplayPrefix,
} from "../../shared/tableTypes";
import type {
  QueryEditorPresentation,
  QueryEditorSqlDialect,
} from "../../shared/webviewContracts";
import { isoToLocalDateStr as isoToSharedLocalDateStr } from "../utils/dateUtils";
import {
  canonicalizeJsonNumericValues,
  canonicalizeJsonPreservingRawNumbers,
  parseJsonPreservingRawNumbers,
  serializeCanonicalJson,
} from "../utils/jsonCanonical";
import { createSqlReadOnlyQueryGuard } from "../utils/readOnlyGuards";
import { ConnectionLossSignal } from "./connectionLossSignal";
import {
  assertFilterBetweenOrder,
  DATE_FILTER_FORMAT,
  DATETIME_FILTER_FORMAT,
  invalidTypedFilterValueError,
  isTemporalFilterText,
  isTimeFilterText,
  NUMBER_FILTER_FORMAT,
  TIME_FILTER_FORMAT,
} from "./filterOperands";
import { literalContainsPattern } from "./literalContains";
import { markRequestRefusal } from "./requestRefusal";
import {
  createSqlFilterPreamble,
  type SqlFilterPreambleResult,
  splitSqlFilterList,
} from "./sqlFilterPrelude";
import type { QuestionMarkPlaceholderOptions } from "./sqlPlaceholders";
import {
  indexedPlaceholderOffsets,
  questionMarkPlaceholderOffsets,
  replaceIndexedPlaceholders,
  replaceQuestionMarkPlaceholders,
} from "./sqlPlaceholders";
import {
  type DriverTimeoutSettingsProvider,
  type DriverTimeoutSettingsSnapshot,
  getDefaultDriverTimeoutSettings,
} from "./timeout";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  ConnectionLossListener,
  DatabaseInfo,
  DriverCapabilities,
  DriverSubscription,
  FilterConditionResult,
  FilterOperator,
  ForeignKeyMeta,
  IDBDriver,
  IndexMeta,
  MutationSqlExpression,
  PaginationResult,
  PersistedEditCheckOptions,
  PersistedEditCheckResult,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableConstraintMeta,
  TableInfo,
  TransactionContext,
  TransactionOperation,
  TransactionOptions,
  TriggerMeta,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  DATE_ONLY_RE,
  DATETIME_SQL_RE,
  ISO_DATETIME_RE,
  resolveFilterOperators,
  withoutExactTextFilterOperators,
} from "./types";

const pad2 = (n: number) => String(n).padStart(2, "0");
const SQL_FILTER_ERROR_RE =
  /^\[RapiDB Filter\]|invalid input syntax|invalid input value for enum|invalid cidr|malformed array|not a valid (binary|hex|uuid)|syntax error in input|invalid value for type|invalid number|operator does not exist|conversion failed|arithmetic overflow|ORA-00932|ORA-0(1410|1841|1843|1858|1861|6502)|ORA-01722|incorrect (date|datetime|time)|Incorrect integer value|Truncated incorrect|data truncat/i;
export function formatDatetimeForDisplay(val: unknown): string | null {
  if (val instanceof Date) {
    if (Number.isNaN(val.getTime())) return null;
    const ms = val.getUTCMilliseconds();
    const frac = ms > 0 ? `.${String(ms).padStart(3, "0")}` : "";
    return (
      `${val.getUTCFullYear()}-${pad2(val.getUTCMonth() + 1)}-${pad2(val.getUTCDate())} ` +
      `${pad2(val.getUTCHours())}:${pad2(val.getUTCMinutes())}:${pad2(val.getUTCSeconds())}${frac}`
    );
  }
  if (typeof val === "string") {
    const m =
      /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?([+-]\d{2}(?::?\d{2})?|Z)?$/.exec(
        val,
      );
    if (m) {
      const [, date, time, rawFrac, tz] = m;
      let fracStr = "";
      if (rawFrac && rawFrac.length > 1) {
        const digits = rawFrac.slice(1).replace(/0+$/, "");
        if (digits.length > 0) {
          fracStr = `.${digits}`;
        }
      }
      const normalizedTimezone =
        tz && tz !== "Z"
          ? normalizeSqlDatetimeOffsetSpacing(`2000-01-01 00:00:00${tz}`).slice(
              "2000-01-01 00:00:00".length,
            )
          : (tz ?? "");
      return `${date} ${time}${fracStr}${normalizedTimezone}`;
    }
  }
  return null;
}
export function isoToLocalDateStr(iso: string): string | null {
  return isoToSharedLocalDateStr(iso);
}
export function hexFromBuffer(val: Buffer): string {
  return `0x${val.toString("hex")}`;
}
export function normalizeNumericDisplayValue(value: number): number | string {
  return Number.isFinite(value) ? value : String(value);
}
function escapePreviewSqlString(value: string): string {
  return value.replace(/'/g, "''");
}

function ensureSqlTerminator(sql: string): string {
  const trimmed = sql.trimEnd();
  return trimmed.endsWith(";") ? trimmed : `${trimmed};`;
}
function formatGenericPreviewSqlLiteral(value: unknown): string {
  if (value === null || value === undefined) {
    return "NULL";
  }
  if (typeof value === "string") {
    return `'${escapePreviewSqlString(value)}'`;
  }
  if (typeof value === "number") {
    return Number.isFinite(value) ? String(value) : "NULL";
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "boolean") {
    return value ? "TRUE" : "FALSE";
  }
  if (value instanceof Date) {
    const formatted = formatDatetimeForDisplay(value) ?? value.toISOString();
    return `'${escapePreviewSqlString(formatted)}'`;
  }
  if (Buffer.isBuffer(value)) {
    return `X'${value.toString("hex")}'`;
  }
  if (value instanceof ArrayBuffer) {
    return `X'${Buffer.from(new Uint8Array(value)).toString("hex")}'`;
  }
  if (ArrayBuffer.isView(value)) {
    return `X'${Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("hex")}'`;
  }
  try {
    return `'${escapePreviewSqlString(JSON.stringify(value))}'`;
  } catch {
    return `'${escapePreviewSqlString(String(value))}'`;
  }
}
function materializeSequentialPreviewSql(
  sql: string,
  params: readonly unknown[],
  formatLiteral: (value: unknown) => string,
  placeholderOptions: QuestionMarkPlaceholderOptions,
): string {
  const offsets = questionMarkPlaceholderOffsets(sql, placeholderOptions);
  if (offsets.length !== params.length) {
    throw new Error(
      `[RapiDB] Preview parameter mismatch: SQL has ${offsets.length} placeholder(s) but ${params.length} value(s) were supplied.`,
    );
  }
  return replaceQuestionMarkPlaceholders(sql, offsets, (index) =>
    formatLiteral(params[index]),
  );
}
function materializeIndexedPreviewSql(
  sql: string,
  params: readonly unknown[],
  marker: "$" | ":",
  formatLiteral: (value: unknown) => string,
  placeholderOptions: QuestionMarkPlaceholderOptions,
): string {
  const offsets = indexedPlaceholderOffsets(sql, marker, placeholderOptions);
  return replaceIndexedPlaceholders(sql, offsets, (placeholder) => {
    if (placeholder.index < 0 || placeholder.index >= params.length) {
      throw new Error(
        `[RapiDB] Preview parameter mismatch: ${placeholder.text} is out of range for ${params.length} value(s).`,
      );
    }
    return formatLiteral(params[placeholder.index]);
  });
}
export function parseHexToBuffer(value: string): Buffer {
  const stripped =
    value.startsWith("\\x") ||
    value.startsWith("\\X") ||
    value.startsWith("0x") ||
    value.startsWith("0X")
      ? value.slice(2)
      : value;
  if (/^[0-9a-fA-F]*$/.test(stripped)) {
    if (stripped.length % 2 !== 0) {
      throw new Error(
        `Invalid hex value: odd number of hex digits in "${value}". ` +
          "Each byte requires exactly 2 hex digits.",
      );
    }
    return Buffer.from(stripped, "hex");
  }
  throw new Error(`Invalid hex string: "${value}"`);
}
export function isHexLike(value: string): boolean {
  if (
    value.startsWith("\\x") ||
    value.startsWith("\\X") ||
    value.startsWith("0x") ||
    value.startsWith("0X")
  ) {
    const digits = value.slice(2);
    return digits.length % 2 === 0 && /^[0-9a-fA-F]*$/.test(digits);
  }
  return /^[0-9a-fA-F]+$/.test(value) && value.length % 2 === 0;
}
function normalizeBooleanFilterValue(value: string): "true" | "false" | null {
  const normalized = value.trim().toLowerCase();
  if (normalized === "true" || normalized === "1") return "true";
  if (normalized === "false" || normalized === "0") return "false";
  return null;
}
function normalizeDateFilterValue(value: string): string | null {
  const normalized = value.trim();
  const normalizedSql = normalizeSqlDatetimeOffsetSpacing(normalized);
  if (DATE_ONLY_RE.test(normalized)) {
    return isValidDateOnly(normalized) ? normalized : null;
  }
  if (ISO_DATETIME_RE.test(normalized)) {
    if (!hasValidDateTimeParts(normalized)) {
      return null;
    }
    if (!hasExplicitTimezone(normalized)) {
      const dateOnly = normalized.slice(0, 10);
      return isValidDateOnly(dateOnly) ? dateOnly : null;
    }
    return isoToLocalDateStr(normalized);
  }
  if (DATETIME_SQL_RE.test(normalizedSql)) {
    if (!hasValidDateTimeParts(normalizedSql)) {
      return null;
    }
    if (hasExplicitTimezone(normalizedSql)) {
      return isoToLocalDateStr(normalizedSql.replace(" ", "T"));
    }
    const dateOnly = normalizedSql.slice(0, 10);
    return isValidDateOnly(dateOnly) ? dateOnly : null;
  }
  return null;
}

export {
  assertFilterBetweenOrder,
  DATE_FILTER_FORMAT,
  DATETIME_FILTER_FORMAT,
  invalidTypedFilterValueError,
  isTemporalFilterText,
  isTimeFilterText,
  NUMBER_FILTER_FORMAT,
  TIME_FILTER_FORMAT,
} from "./filterOperands";
export function looksLikeDateInput(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}(?:[ T].*)?$/.test(value.trim());
}
export function hasExplicitTimezone(value: string): boolean {
  return /[zZ]|[+-]\d{2}(?::?\d{2})?$/.test(value);
}
export function normalizeSqlDatetimeOffsetSpacing(value: string): string {
  const compact = value.replace(/ ([+-]\d{2}(?::?\d{2})?)$/, "$1");
  if (/[+-]\d{2}:\d{2}$/.test(compact)) {
    return compact;
  }
  if (/[+-]\d{4}$/.test(compact)) {
    return compact.replace(/([+-]\d{2})(\d{2})$/, "$1:$2");
  }
  if (/[+-]\d{2}$/.test(compact)) {
    return `${compact}:00`;
  }
  return compact;
}
function isValidDateOnly(value: string): boolean {
  if (!DATE_ONLY_RE.test(value)) return false;
  const parsed = new Date(`${value}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime())) return false;
  const [year, month, day] = value.split("-").map(Number);
  return (
    parsed.getUTCFullYear() === year &&
    parsed.getUTCMonth() + 1 === month &&
    parsed.getUTCDate() === day
  );
}
function hasValidDateTimeParts(value: string): boolean {
  const match =
    /^(\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(?: ?(?:Z|[+-]\d{2}(?::?\d{2})?))?$/i.exec(
      value,
    );
  if (!match) return false;
  const [, date, rawHours, rawMinutes, rawSeconds] = match;
  const hours = Number(rawHours);
  const minutes = Number(rawMinutes);
  const seconds = Number(rawSeconds);
  return isValidDateOnly(date) && hours < 24 && minutes < 60 && seconds < 60;
}
function invalidFilterInputError(columnName: string, expected: string): Error {
  return markRequestRefusal(
    new Error(`[RapiDB Filter] Column ${columnName} expects ${expected}.`),
  );
}
function normalizeNumericFilterToken(rawValue: string): string | null {
  return normalizeNumericToken(rawValue);
}
const UUID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
interface ExactNumericConstraint {
  precision: number | null;
  scale: number | null;
}
interface CanonicalPersistedEditValue {
  canonical: string | null;
}
type PersistedEditCanonicalizer = (
  value: unknown,
) => CanonicalPersistedEditValue | null;
interface CanonicalExactNumericValue {
  canonical: string;
  integerDigits: number;
  leadingFractionZeros: number;
  fractionDigits: number;
  scaleOverflow: boolean;
}
function parseTypePrecisionScale(nativeType: string): ExactNumericConstraint {
  const match = /\((\d+)(?:\s*,\s*(-?\d+))?\)/.exec(nativeType);
  if (!match) {
    return { precision: null, scale: null };
  }
  return {
    precision: Number.parseInt(match[1], 10),
    scale: match[2] === undefined ? null : Number.parseInt(match[2], 10),
  };
}
const MAX_EXACT_NUMERIC_EXPONENT = 16383;
function numberToDecimalString(value: number): string {
  const raw = value.toString();
  if (!/[eE]/.test(raw)) {
    return raw;
  }
  const [mantissa, exponentText] = raw.toLowerCase().split("e");
  const exponent = Number.parseInt(exponentText, 10);
  const sign = mantissa.startsWith("-") ? "-" : "";
  const unsignedMantissa = mantissa.replace(/^[+-]/, "");
  const [integerPart, fractionPart = ""] = unsignedMantissa.split(".");
  return shiftDecimalPoint(sign, integerPart, fractionPart, exponent);
}
function expandDecimalExponent(raw: string): string | null {
  const match = /^([+-])?(\d*)(?:\.(\d*))?[eE]([+-]?\d+)$/.exec(raw);
  if (!match || `${match[2]}${match[3] ?? ""}` === "") {
    return null;
  }
  const exponent = Number.parseInt(match[4], 10);
  if (Math.abs(exponent) > MAX_EXACT_NUMERIC_EXPONENT) {
    return null;
  }
  return shiftDecimalPoint(
    match[1] === "-" ? "-" : "",
    match[2],
    match[3] ?? "",
    exponent,
  );
}
function shiftDecimalPoint(
  sign: string,
  integerPart: string,
  fractionPart: string,
  exponent: number,
): string {
  const digits = `${integerPart}${fractionPart}`;
  const decimalIndex = integerPart.length + exponent;
  if (decimalIndex <= 0) {
    return `${sign}0.${"0".repeat(Math.abs(decimalIndex))}${digits}`;
  }
  if (decimalIndex >= digits.length) {
    return `${sign}${digits}${"0".repeat(decimalIndex - digits.length)}`;
  }
  return `${sign}${digits.slice(0, decimalIndex)}.${digits.slice(decimalIndex)}`;
}
function parseDecimalString(value: unknown): string | null {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "number") {
    return Number.isFinite(value) ? numberToDecimalString(value) : null;
  }
  if (typeof value !== "string") {
    return null;
  }
  const trimmed = value.trim();
  return trimmed === "" ? null : trimmed;
}
function canonicalizeExactNumeric(
  value: unknown,
  scale: number | null,
): CanonicalExactNumericValue | null {
  const parsed = parseDecimalString(value);
  if (parsed === null) {
    return null;
  }
  const raw = /[eE]/.test(parsed) ? expandDecimalExponent(parsed) : parsed;
  if (raw === null) {
    return null;
  }
  const match = /^([+-])?(?:(\d+)(?:\.(\d*))?|\.(\d+))$/.exec(raw);
  if (!match) {
    return null;
  }
  const sign = match[1] === "-" ? "-" : "";
  const integerPart = match[2] ?? "0";
  const fractionPart = match[3] ?? match[4] ?? "";
  const normalizedInteger = integerPart.replace(/^0+(?=\d)/, "");
  if (scale !== null) {
    if (scale < 0) {
      return null;
    }
    const overflowDigits = fractionPart.slice(scale);
    const scaleOverflow = /[1-9]/.test(overflowDigits);
    const normalizedFraction = fractionPart.slice(0, scale).padEnd(scale, "0");
    const isZero =
      normalizedInteger.replace(/^0+/, "") === "" &&
      /^0*$/.test(normalizedFraction);
    const integerDigits =
      normalizedInteger.replace(/^0+/, "") === ""
        ? 0
        : normalizedInteger.replace(/^0+/, "").length;
    return {
      canonical:
        scale === 0
          ? isZero
            ? "0"
            : `${sign}${normalizedInteger.replace(/^0+/, "") || "0"}`
          : `${isZero ? "" : sign}${normalizedInteger.replace(/^0+/, "") || "0"}.${normalizedFraction}`,
      integerDigits,
      leadingFractionZeros: normalizedFraction.match(/^0*/)?.[0].length ?? 0,
      fractionDigits: normalizedFraction.length,
      scaleOverflow,
    };
  }
  const trimmedFraction = fractionPart.replace(/0+$/, "");
  const normalizedInt = normalizedInteger.replace(/^0+/, "") || "0";
  const isZero = normalizedInt === "0" && trimmedFraction === "";
  return {
    canonical:
      `${isZero ? "" : sign}${normalizedInt}${trimmedFraction ? `.${trimmedFraction}` : ""}` ||
      "0",
    integerDigits: normalizedInt === "0" ? 0 : normalizedInt.length,
    leadingFractionZeros: trimmedFraction.match(/^0*/)?.[0].length ?? 0,
    fractionDigits: trimmedFraction.length,
    scaleOverflow: false,
  };
}
export function canonicalizeExactNumericText(value: unknown): string | null {
  return canonicalizeExactNumeric(value, null)?.canonical ?? null;
}
function formatDiagnosticValue(value: unknown): string {
  if (value === null) return "NULL";
  if (value === undefined) return "<missing>";
  if (typeof value === "string") return JSON.stringify(value);
  if (value instanceof Date) {
    const formatted = formatDatetimeForDisplay(value) ?? value.toISOString();
    return JSON.stringify(formatted);
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}
function buildValidationMessage(
  columnName: string,
  constraint: ExactNumericConstraint,
  canonical: CanonicalExactNumericValue,
): string | null {
  if (canonical.scaleOverflow && constraint.scale !== null) {
    return `Column "${columnName}" accepts at most ${constraint.scale} fractional digit${constraint.scale === 1 ? "" : "s"}.`;
  }
  if (constraint.precision !== null) {
    if (constraint.scale !== null) {
      const allowedIntegerDigits = Math.max(
        constraint.precision - constraint.scale,
        0,
      );
      if (
        canonical.integerDigits > allowedIntegerDigits ||
        (constraint.scale > constraint.precision &&
          canonical.leadingFractionZeros <
            constraint.scale - constraint.precision)
      ) {
        return `Column "${columnName}" exceeds precision ${constraint.precision} with scale ${constraint.scale}.`;
      }
    } else if (
      canonical.integerDigits + canonical.fractionDigits >
      constraint.precision
    ) {
      return `Column "${columnName}" exceeds precision ${constraint.precision}.`;
    }
  }
  return null;
}
function canonicalizeNullishPersistedEditValue(
  value: unknown,
): CanonicalPersistedEditValue | null {
  if (value === null) {
    return { canonical: null };
  }
  return null;
}
function canonicalizeTextPersistedEditValue(
  value: unknown,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  if (typeof value === "string") {
    return { canonical: value };
  }
  if (
    typeof value === "number" ||
    typeof value === "boolean" ||
    typeof value === "bigint"
  ) {
    return { canonical: String(value) };
  }
  return null;
}
function canonicalizeBooleanPersistedEditValue(
  value: unknown,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  if (value === true || value === 1) {
    return { canonical: "true" };
  }
  if (value === false || value === 0) {
    return { canonical: "false" };
  }
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.trim().toLowerCase();
  if (["true", "t", "1"].includes(normalized)) {
    return { canonical: "true" };
  }
  if (["false", "f", "0"].includes(normalized)) {
    return { canonical: "false" };
  }
  return null;
}
function canonicalizeUuidPersistedEditValue(
  value: unknown,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.trim().toLowerCase();
  if (!UUID_RE.test(normalized)) {
    return null;
  }
  return { canonical: normalized };
}
function stableJsonValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => stableJsonValue(item));
  }
  if (value !== null && typeof value === "object") {
    const proto = Object.getPrototypeOf(value);
    if (proto === Object.prototype || proto === null) {
      return Object.fromEntries(
        Object.keys(value)
          .sort()
          .map((key) => [
            key,
            stableJsonValue((value as Record<string, unknown>)[key]),
          ]),
      );
    }
  }
  return value;
}
function canonicalizeJsonPersistedEditValue(
  value: unknown,
  normalizeNumbers = false,
): CanonicalPersistedEditValue | null {
  const canonical = canonicalizeJsonPersistedEditText(value);
  if (!canonical || canonical.canonical === null || !normalizeNumbers) {
    return canonical;
  }
  const normalized = canonicalizeJsonNumericValues(canonical.canonical);
  return normalized === null ? canonical : { canonical: normalized };
}
function canonicalizeJsonPersistedEditText(
  value: unknown,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed === "") {
      return null;
    }
    const canonical = canonicalizeJsonPreservingRawNumbers(trimmed);
    if (canonical === null) {
      try {
        return { canonical: JSON.stringify(JSON.parse(trimmed)) };
      } catch {
        return null;
      }
    }
    return { canonical };
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return { canonical: JSON.stringify(value) };
  }
  if (value !== null && typeof value === "object") {
    try {
      return { canonical: JSON.stringify(stableJsonValue(value)) };
    } catch {
      return null;
    }
  }
  return null;
}
function canonicalizeJsonArrayPersistedEditValue(
  value: unknown,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed === "") {
      return null;
    }
    const parsed = parseJsonPreservingRawNumbers(trimmed);
    if (parsed === undefined) {
      return null;
    }
    if (!Array.isArray(parsed)) {
      return null;
    }
    return { canonical: serializeCanonicalJson(parsed) };
  }
  if (Array.isArray(value)) {
    try {
      return { canonical: JSON.stringify(stableJsonValue(value)) };
    } catch {
      return null;
    }
  }
  return null;
}
function toPersistedEditBuffer(value: unknown): Buffer | null {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value);
  }
  if (value instanceof ArrayBuffer) {
    return Buffer.from(new Uint8Array(value));
  }
  return null;
}
function canonicalizeBinaryPersistedEditValue(
  value: unknown,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  const buffer = toPersistedEditBuffer(value);
  if (buffer) {
    return { canonical: hexFromBuffer(buffer).toLowerCase() };
  }
  if (typeof value !== "string") {
    return null;
  }
  if (value === "") {
    return { canonical: "0x" };
  }
  if (!isHexLike(value)) {
    return null;
  }
  return {
    canonical: hexFromBuffer(parseHexToBuffer(value)).toLowerCase(),
  };
}
const SINGLE_PRECISION_SIGNIFICANT_DIGITS = 7;
function roundToShortestSinglePrecision(value: number): number {
  const single = Math.fround(value);
  for (let digits = 1; digits < 9; digits++) {
    const candidate = Number.parseFloat(single.toPrecision(digits));
    if (Math.fround(candidate) === single) {
      return candidate;
    }
  }
  return Number.parseFloat(single.toPrecision(9));
}
export function canonicalizeApproximateNumericPersistedEditValue(
  value: unknown,
  significantDigits: number,
): CanonicalPersistedEditValue | null {
  const nullish = canonicalizeNullishPersistedEditValue(value);
  if (nullish) {
    return nullish;
  }
  const raw = parseDecimalString(value);
  if (raw === null) {
    return null;
  }
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) {
    return null;
  }
  return {
    canonical: (significantDigits <= SINGLE_PRECISION_SIGNIFICANT_DIGITS
      ? roundToShortestSinglePrecision(parsed)
      : Number.parseFloat(parsed.toPrecision(significantDigits))
    ).toString(),
  };
}
function findApproximateNumericPrecisionLoss(
  value: unknown,
  significantDigits: number,
): {
  roundedValue: string;
} | null {
  if (typeof value !== "string") {
    return null;
  }
  const raw = parseDecimalString(value);
  if (raw === null) {
    return null;
  }
  const requested = canonicalizeExactNumeric(raw, null);
  if (!requested) {
    return null;
  }
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) {
    return null;
  }
  const roundedNumber =
    significantDigits <= SINGLE_PRECISION_SIGNIFICANT_DIGITS
      ? roundToShortestSinglePrecision(parsed)
      : Number.parseFloat(parsed.toPrecision(significantDigits));
  const rounded = canonicalizeExactNumeric(
    numberToDecimalString(roundedNumber),
    null,
  );
  if (!rounded || requested.canonical === rounded.canonical) {
    return null;
  }
  return {
    roundedValue: rounded.canonical,
  };
}
export abstract class BaseDBDriver implements IDBDriver {
  protected readonly connectionLoss = new ConnectionLossSignal();

  protected constructor(
    private readonly timeoutSettingsProvider: DriverTimeoutSettingsProvider = getDefaultDriverTimeoutSettings,
  ) {}

  onDidLoseConnection(listener: ConnectionLossListener): DriverSubscription {
    return this.connectionLoss.subscribe(listener);
  }

  abstract connect(): Promise<void>;
  abstract disconnect(): Promise<void>;
  abstract isConnected(): boolean;
  abstract listDatabases(): Promise<DatabaseInfo[]>;
  abstract listSchemas(database: string): Promise<SchemaInfo[]>;
  abstract listObjects(database: string, schema: string): Promise<TableInfo[]>;
  abstract describeTable(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnMeta[]>;
  abstract getIndexes(
    database: string,
    schema: string,
    table: string,
  ): Promise<IndexMeta[]>;
  abstract getForeignKeys(
    database: string,
    schema: string,
    table: string,
  ): Promise<ForeignKeyMeta[]>;
  abstract getCreateTableDDL(
    database: string,
    schema: string,
    table: string,
  ): Promise<string>;
  abstract getObjectDefinition(
    database: string,
    schema: string,
    name: string,
    kind: DdlOnlyDbObjectKind,
  ): Promise<string | null>;
  abstract getRoutineDefinition(
    database: string,
    schema: string,
    name: string,
    kind: "function" | "procedure",
    routineIdentity?: string,
  ): Promise<string>;
  abstract query(
    sql: string,
    params?: unknown[],
    operationContext?: QueryExecutionOptions,
  ): Promise<QueryResult>;
  abstract runTransaction(
    operations: TransactionOperation[],
    context?: TransactionContext,
    scope?: TransactionOptions,
  ): Promise<void>;

  protected getTimeoutSettings(): DriverTimeoutSettingsSnapshot {
    return this.timeoutSettingsProvider();
  }

  protected getConnectionTimeoutMs(): number {
    return this.getTimeoutSettings().connectionTimeoutMs;
  }

  protected getDbOperationTimeoutMs(): number {
    return this.getTimeoutSettings().dbOperationTimeoutMs;
  }

  protected getQueryEditorPresentation(): QueryEditorPresentation {
    return {
      formatOnOpen: true,
      editorLanguage: "sql",
      sqlDialect: this.getQueryEditorSqlDialect(),
    };
  }

  protected getQueryEditorSqlDialect(): QueryEditorSqlDialect {
    return "sql";
  }

  getCapabilities(): DriverCapabilities {
    return {
      tabularRead: "sql",
      queryMode: "sql",
      supportsMutations: true,
      editorPresentation: this.getQueryEditorPresentation(),
      isTableFilterError: (message: string) =>
        SQL_FILTER_ERROR_RE.test(message) &&
        !/arithmetic overflow/i.test(message),
      readOnlyQueryGuard: createSqlReadOnlyQueryGuard(
        this.getQueryEditorSqlDialect(),
      ),
    };
  }

  async getMutationAtomicityRisk(
    _database: string,
    _schema: string,
    _table: string,
  ): Promise<string | null> {
    return null;
  }

  async getFailedWriteEffectRisk(
    database: string,
    schema: string,
    table: string,
  ): Promise<string | null> {
    const risk = await this.getMutationAtomicityRisk(database, schema, table);
    if (risk) return risk;
    const triggers = await this.getTriggers(database, schema, table);
    if (triggers === null)
      return `RapiDB cannot list the triggers of ${table}.`;
    return triggers.length > 0
      ? `Table ${table} has a trigger, which can keep changes after the statement failed.`
      : null;
  }
  abstract mapTypeCategory(nativeType: string): TypeCategory;
  protected abstract getValueSemantics(
    nativeType: string,
    category: TypeCategory,
  ): ValueSemantics;
  isBooleanType(nativeType: string): boolean {
    return (
      this.getValueSemantics(nativeType, this.mapTypeCategory(nativeType)) ===
      "boolean"
    );
  }
  isBitType(nativeType: string): boolean {
    return (
      this.getValueSemantics(nativeType, this.mapTypeCategory(nativeType)) ===
      "bit"
    );
  }
  abstract isDatetimeWithTime(nativeType: string): boolean;
  async describeColumns(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    const cols = await this.describeTable(database, schema, table);
    return cols.map((c) => this.enrichColumn(c));
  }
  async getConstraints(
    database: string,
    schema: string,
    table: string,
  ): Promise<TableConstraintMeta[]> {
    const [columns, indexes, foreignKeys] = await Promise.all([
      this.describeColumns(database, schema, table),
      this.getIndexes(database, schema, table),
      this.getForeignKeys(database, schema, table),
    ]);
    const constraints: TableConstraintMeta[] = [];

    const primaryKeyColumns = columns
      .filter((column) => column.isPrimaryKey)
      .sort((left, right) => {
        const leftOrdinal = left.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER;
        const rightOrdinal = right.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER;
        return leftOrdinal - rightOrdinal;
      })
      .map((column) => column.name);

    if (primaryKeyColumns.length > 0) {
      const primaryIndex = indexes.find((index) => index.primary);
      constraints.push({
        name: primaryIndex?.name ?? `pk_${table}`,
        kind: "primary_key",
        columns: primaryKeyColumns,
        source: "derived",
        ...(primaryIndex ? {} : { generatedName: true }),
      });
    }

    for (const index of indexes) {
      if (
        index.primary ||
        !index.unique ||
        index.partial ||
        index.expression ||
        index.uniqueConstraint === false
      ) {
        continue;
      }

      constraints.push({
        name: index.name,
        kind: "unique",
        columns: [...index.columns],
        source: "derived",
      });
    }

    const foreignKeyMap = new Map<string, TableConstraintMeta>();
    for (const foreignKey of foreignKeys) {
      const existing = foreignKeyMap.get(foreignKey.constraintName);
      if (existing) {
        existing.columns.push(foreignKey.column);
        if (foreignKey.referencedColumn) {
          existing.referencedColumns = [
            ...(existing.referencedColumns ?? []),
            foreignKey.referencedColumn,
          ];
        }
        continue;
      }

      foreignKeyMap.set(foreignKey.constraintName, {
        name: foreignKey.constraintName,
        kind: "foreign_key",
        columns: [foreignKey.column],
        referencedSchema: foreignKey.referencedSchema,
        referencedTable: foreignKey.referencedTable,
        referencedColumns: foreignKey.referencedColumn
          ? [foreignKey.referencedColumn]
          : [],
        source: "derived",
        ...(foreignKey.generatedName ? { generatedName: true } : {}),
      });
    }

    constraints.push(...foreignKeyMap.values());
    return constraints;
  }
  async getTriggers(
    _database: string,
    _schema: string,
    _table: string,
  ): Promise<TriggerMeta[] | null> {
    return null;
  }
  async getConstraintDDL(
    database: string,
    schema: string,
    table: string,
    constraintName: string,
    constraintKind?: TableConstraintMeta["kind"],
  ): Promise<string> {
    const constraint = (
      await this.getConstraints(database, schema, table)
    ).find(
      (entry) =>
        entry.name === constraintName &&
        (!constraintKind || entry.kind === constraintKind),
    );
    if (!constraint) {
      throw new Error(`Constraint "${constraintName}" not found`);
    }

    const qualifiedTableName = this.qualifiedTableName(database, schema, table);
    const quotedConstraintName = this.quoteIdentifier(constraint.name);
    const quotedColumns = constraint.columns.map((columnName) =>
      this.quoteIdentifier(columnName),
    );

    switch (constraint.kind) {
      case "primary_key":
        return `ALTER TABLE ${qualifiedTableName} ADD CONSTRAINT ${quotedConstraintName} PRIMARY KEY (${quotedColumns.join(", ")});`;
      case "unique":
        return `ALTER TABLE ${qualifiedTableName} ADD CONSTRAINT ${quotedConstraintName} UNIQUE (${quotedColumns.join(", ")});`;
      case "foreign_key": {
        const referencedTable = constraint.referencedTable;
        if (!referencedTable) {
          throw new Error(
            `Constraint "${constraint.name}" is missing the referenced table`,
          );
        }
        const referencedColumns = (constraint.referencedColumns ?? []).map(
          (columnName) => this.quoteIdentifier(columnName),
        );
        const referencedQualifiedName = this.qualifiedReferencedTableName(
          database,
          constraint.referencedSchema,
          referencedTable,
        );
        return `ALTER TABLE ${qualifiedTableName} ADD CONSTRAINT ${quotedConstraintName} FOREIGN KEY (${quotedColumns.join(", ")}) REFERENCES ${referencedQualifiedName} (${referencedColumns.join(", ")});`;
      }
      case "check": {
        const expression = constraint.checkExpression?.trim();
        if (!expression) {
          throw new Error(
            `Constraint "${constraint.name}" is missing the check expression`,
          );
        }
        const normalizedExpression = /^CHECK\b/i.test(expression)
          ? expression
          : `CHECK (${expression})`;
        return `ALTER TABLE ${qualifiedTableName} ADD CONSTRAINT ${quotedConstraintName} ${normalizedExpression};`;
      }
    }
  }
  async getIndexDDL(
    database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    const index = (await this.getIndexes(database, schema, table)).find(
      (entry) => entry.name === indexName,
    );
    if (!index) {
      throw new Error(`Index "${indexName}" not found`);
    }

    const qualifiedTableName = this.qualifiedTableName(database, schema, table);
    const quotedColumns = index.columns.map((columnName) =>
      this.quoteIdentifier(columnName),
    );
    if (index.primary) {
      return `ALTER TABLE ${qualifiedTableName} ADD PRIMARY KEY (${quotedColumns.join(", ")});`;
    }

    const uniqueKeyword = index.unique ? "UNIQUE " : "";
    return `CREATE ${uniqueKeyword}INDEX ${this.quoteIdentifier(index.name)} ON ${qualifiedTableName} (${quotedColumns.join(", ")});`;
  }
  async getTriggerDDL(
    database: string,
    schema: string,
    table: string,
    triggerName: string,
  ): Promise<string> {
    const trigger = (await this.getTriggers(database, schema, table))?.find(
      (entry) => entry.name === triggerName,
    );
    if (!trigger) {
      throw new Error(`Trigger "${triggerName}" not found`);
    }

    if (trigger.definition?.trim()) {
      return ensureSqlTerminator(trigger.definition);
    }

    const timing =
      trigger.timing === "instead_of"
        ? "INSTEAD OF"
        : trigger.timing.toUpperCase();
    const events = trigger.events
      .map((event) => event.toUpperCase())
      .join(" OR ");
    const orientation =
      trigger.orientation === "row"
        ? " FOR EACH ROW"
        : trigger.orientation === "statement"
          ? " FOR EACH STATEMENT"
          : "";
    const ddl = `CREATE TRIGGER ${this.quoteIdentifier(trigger.name)} ${timing} ${events} ON ${this.qualifiedTableName(database, schema, table)}${orientation}\nBEGIN\n  -- trigger body is not available\nEND`;
    return ensureSqlTerminator(ddl);
  }
  protected enrichColumn(col: ColumnMeta): ColumnTypeMeta {
    const category = this.mapTypeCategory(col.type);
    const valueSemantics = this.getValueSemantics(col.type, category);
    const filterable = this.isFilterable(col.type, category);
    const operators: FilterOperator[] = resolveFilterOperators(category, {
      filterable,
      nullable: col.nullable,
    });
    const filterOperators =
      category === "text" && !this.supportsExactTextFilter(col.type)
        ? withoutExactTextFilterOperators(operators)
        : operators;
    return {
      ...col,
      category,
      nativeType: col.type,
      filterable,
      filterOperators,
      valueSemantics,
    };
  }
  protected isFilterable(_nativeType: string, category: TypeCategory): boolean {
    return !["lob", "spatial", "interval"].includes(category);
  }
  protected supportsExactTextFilter(_nativeType: string): boolean {
    return true;
  }
  quoteIdentifier(name: string): string {
    return `"${name.replace(/"/g, '""')}"`;
  }
  protected qualifiedReferencedTableName(
    database: string,
    schema: string | undefined,
    table: string,
  ): string {
    return this.qualifiedTableName(database, schema ?? "", table);
  }
  qualifiedTableName(_database: string, schema: string, table: string): string {
    const parts: string[] = [];
    if (schema) parts.push(this.quoteIdentifier(schema));
    parts.push(this.quoteIdentifier(table));
    return parts.join(".");
  }
  buildPagination(
    offset: number,
    limit: number,
    _paramIndex: number,
  ): PaginationResult {
    return {
      sql: `LIMIT ? OFFSET ?`,
      params: [limit, offset],
    };
  }
  buildOrderByDefault(cols: ColumnTypeMeta[], tableReference?: string): string {
    const pkCols = cols
      .filter((c) => c.isPrimaryKey)
      .sort((left, right) => {
        const leftOrdinal = left.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER;
        const rightOrdinal = right.primaryKeyOrdinal ?? Number.MAX_SAFE_INTEGER;
        return leftOrdinal - rightOrdinal;
      });
    if (pkCols.length === 0) return "";
    return `ORDER BY ${pkCols.map((c) => `${tableReference ? `${tableReference}.` : ""}${this.quoteIdentifier(c.name)}`).join(", ")}`;
  }
  buildInsertDefaultValuesSql(
    qualifiedTableName: string,
    _columns?: readonly ColumnTypeMeta[],
  ): string {
    return `INSERT INTO ${qualifiedTableName} DEFAULT VALUES`;
  }
  buildInsertValueExpr(_column: ColumnTypeMeta, _paramIndex: number): string {
    return "?";
  }
  buildCursorComparison(
    column: ColumnTypeMeta,
    operator: "eq" | "gt" | "lt",
    rawValue: unknown,
    paramIndex: number,
  ): FilterConditionResult {
    return {
      sql: `${this.quoteIdentifier(column.name)} ${this.sqlOperator(operator)} ${this.buildInsertValueExpr(column, paramIndex)}`,
      params: [this.coerceInputValue(rawValue, column)],
    };
  }
  buildSetExpr(column: ColumnTypeMeta, _paramIndex: number): string {
    return `${this.quoteIdentifier(column.name)} = ?`;
  }
  buildOriginalValueComparison(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    return `${this.quoteIdentifier(column.name)} = ${this.buildInsertValueExpr(column, paramIndex)}`;
  }
  /** Identity guard for engines whose text key `=` follows a collation that can match a different stored key. */
  protected buildExactTextKeyGuard(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null {
    if (column.category !== "text" || typeof value !== "string") return null;
    return {
      sql: this.buildOriginalValueComparison(column, paramIndex),
      params: [value],
    };
  }
  protected formatPreviewSqlLiteral(value: unknown): string {
    return formatGenericPreviewSqlLiteral(value);
  }
  protected getQuestionMarkPlaceholderOptions(): QuestionMarkPlaceholderOptions {
    return {};
  }
  materializePreviewSql(sql: string, params?: readonly unknown[]): string {
    return this.materializePreviewSqlWithOptions(
      sql,
      params,
      this.getQuestionMarkPlaceholderOptions(),
    );
  }
  protected materializePreviewSqlWithOptions(
    sql: string,
    params: readonly unknown[] | undefined,
    placeholderOptions: QuestionMarkPlaceholderOptions,
  ): string {
    if (!params || params.length === 0) {
      return sql;
    }
    const formatLiteral = (value: unknown) =>
      this.formatPreviewSqlLiteral(value);
    if (indexedPlaceholderOffsets(sql, "$", placeholderOptions).length > 0) {
      return materializeIndexedPreviewSql(
        sql,
        params,
        "$",
        formatLiteral,
        placeholderOptions,
      );
    }
    if (indexedPlaceholderOffsets(sql, ":", placeholderOptions).length > 0) {
      return materializeIndexedPreviewSql(
        sql,
        params,
        ":",
        formatLiteral,
        placeholderOptions,
      );
    }
    return materializeSequentialPreviewSql(
      sql,
      params,
      formatLiteral,
      placeholderOptions,
    );
  }
  protected hasBooleanSemantics(
    column: Pick<ColumnTypeMeta, "valueSemantics">,
  ): boolean {
    return column.valueSemantics === "boolean";
  }
  protected hasBitSemantics(
    column: Pick<ColumnTypeMeta, "valueSemantics">,
  ): boolean {
    return column.valueSemantics === "bit";
  }
  protected parseBooleanInput(value: string): boolean | null {
    const lower = value.trim().toLowerCase();
    if (lower === "true" || lower === "1") return true;
    if (lower === "false" || lower === "0") return false;
    return null;
  }
  coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined || value === "") return value;
    if (typeof value !== "string") return value;
    const booleanValue = this.parseBooleanInput(value);
    if (this.hasBooleanSemantics(column) && booleanValue !== null) {
      return booleanValue
        ? this.coerceBooleanTrue()
        : this.coerceBooleanFalse();
    }
    if (this.hasBitSemantics(column)) {
      const bitValue = this.coerceBitInputValue(value, column);
      if (bitValue !== undefined) {
        return bitValue;
      }
    }
    if (column.category === "binary" && isHexLike(value)) {
      return parseHexToBuffer(value);
    }
    return value;
  }
  protected coerceBooleanTrue(): unknown {
    return true;
  }
  protected coerceBooleanFalse(): unknown {
    return false;
  }
  protected coerceBitInputValue(
    _value: string,
    _column: ColumnTypeMeta,
  ): unknown | undefined {
    return undefined;
  }
  formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined) return value;
    if (Buffer.isBuffer(value)) return hexFromBuffer(value);
    if (typeof value === "number") {
      return normalizeNumericDisplayValue(value);
    }
    if (
      column.category === "binary" &&
      typeof value === "string" &&
      isHexLike(value)
    ) {
      return hexFromBuffer(
        parseHexToBuffer(normalizeBinaryHexDisplayPrefix(value)),
      );
    }
    if (typeof value === "bigint") return value.toString();
    if (value instanceof Date) {
      if (column.category === "date") {
        return isoToLocalDateStr(value.toISOString()) ?? value;
      }
      return formatDatetimeForDisplay(value) ?? value;
    }
    if (
      typeof value === "string" &&
      (column.category === "json" || column.category === "array")
    ) {
      return value;
    }
    if (value !== null && typeof value === "object") {
      return JSON.stringify(value);
    }
    if (this.isDatetimeWithTime(column.nativeType)) {
      const formatted = formatDatetimeForDisplay(value);
      if (formatted !== null) return formatted;
    }
    return value;
  }
  checkPersistedEdit(
    _column: ColumnTypeMeta,
    _expectedValue: unknown,
    _options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return null;
  }
  protected parseExactNumericConstraint(
    nativeType: string,
  ): ExactNumericConstraint {
    return parseTypePrecisionScale(nativeType);
  }
  protected checkExactNumericPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    constraint: ExactNumericConstraint | null,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    if (!constraint) {
      return null;
    }
    const expectedNullish =
      canonicalizeNullishPersistedEditValue(expectedValue);
    if (expectedNullish) {
      if (options === undefined) {
        return {
          ok: true,
          shouldVerify: true,
        };
      }
      const actualNullish = canonicalizeNullishPersistedEditValue(
        options.persistedValue,
      );
      if (
        !actualNullish ||
        actualNullish.canonical !== expectedNullish.canonical
      ) {
        return {
          ok: false,
          shouldVerify: true,
          message: `${column.name} stored ${formatDiagnosticValue(options.persistedValue)} instead of ${formatDiagnosticValue(expectedValue)}`,
        };
      }
      return {
        ok: true,
        shouldVerify: true,
      };
    }
    const expected = canonicalizeExactNumeric(expectedValue, constraint.scale);
    if (!expected) {
      return null;
    }
    if (options === undefined) {
      const message = buildValidationMessage(column.name, constraint, expected);
      if (message) {
        return {
          ok: false,
          shouldVerify: false,
          message,
        };
      }
      return {
        ok: true,
        shouldVerify: true,
      };
    }
    const actual = canonicalizeExactNumeric(
      options.persistedValue,
      constraint.scale,
    );
    if (!actual || actual.canonical !== expected.canonical) {
      return {
        ok: false,
        shouldVerify: true,
        message: `${column.name} stored ${formatDiagnosticValue(options.persistedValue)} instead of ${formatDiagnosticValue(expectedValue)}`,
      };
    }
    return {
      ok: true,
      shouldVerify: true,
    };
  }
  protected checkNormalizedPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options: PersistedEditCheckOptions | undefined,
    canonicalize: PersistedEditCanonicalizer,
    invalidMessage?: string,
  ): PersistedEditCheckResult | null {
    const expected = canonicalize(expectedValue);
    if (!expected) {
      return invalidMessage
        ? {
            ok: false,
            shouldVerify: false,
            message: invalidMessage,
          }
        : null;
    }
    if (options === undefined) {
      return {
        ok: true,
        shouldVerify: true,
      };
    }
    const actual = canonicalize(options.persistedValue);
    if (!actual || actual.canonical !== expected.canonical) {
      return {
        ok: false,
        shouldVerify: true,
        message: `${column.name} stored ${formatDiagnosticValue(options.persistedValue)} instead of ${formatDiagnosticValue(expectedValue)}`,
      };
    }
    return {
      ok: true,
      shouldVerify: true,
    };
  }
  protected checkTextPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      canonicalizeTextPersistedEditValue,
      `Column "${column.name}" expects a text value.`,
    );
  }
  protected checkFixedWidthCharPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      (value) => {
        const nullish = canonicalizeNullishPersistedEditValue(value);
        if (nullish) {
          return nullish;
        }
        if (typeof value === "string") {
          return { canonical: value.replace(/ +$/, "") };
        }
        if (
          typeof value === "number" ||
          typeof value === "boolean" ||
          typeof value === "bigint"
        ) {
          return { canonical: String(value).replace(/ +$/, "") };
        }
        return null;
      },
      `Column "${column.name}" expects a text value.`,
    );
  }
  protected checkBooleanPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      canonicalizeBooleanPersistedEditValue,
      `Column "${column.name}" expects true or false.`,
    );
  }
  protected checkUuidPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      canonicalizeUuidPersistedEditValue,
      `Column "${column.name}" expects a valid UUID.`,
    );
  }
  protected checkJsonPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
    normalizeNumbers = false,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      (value) => canonicalizeJsonPersistedEditValue(value, normalizeNumbers),
      `Column "${column.name}" expects valid JSON.`,
    );
  }
  protected checkJsonArrayPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      canonicalizeJsonArrayPersistedEditValue,
      `Column "${column.name}" expects a JSON array value.`,
    );
  }
  protected checkBinaryPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      canonicalizeBinaryPersistedEditValue,
      `Column "${column.name}" expects a hex value like 0xDEADBEEF.`,
    );
  }
  protected checkApproximateNumericPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    significantDigits: number,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    if (options === undefined) {
      const precisionLoss = findApproximateNumericPrecisionLoss(
        expectedValue,
        significantDigits,
      );
      if (precisionLoss) {
        return {
          ok: false,
          shouldVerify: false,
          message:
            `Column "${column.name}" exceeds the reliable precision of this approximate numeric type ` +
            `(${significantDigits} significant digits) and would round to ${precisionLoss.roundedValue}.`,
        };
      }
    }
    return this.checkNormalizedPersistedEdit(
      column,
      expectedValue,
      options,
      (value) =>
        canonicalizeApproximateNumericPersistedEditValue(
          value,
          significantDigits,
        ),
      `Column "${column.name}" expects a numeric value.`,
    );
  }
  normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): string | [string, string] | undefined {
    if (operator === "is_null" || operator === "is_not_null") {
      return undefined;
    }
    if (value === undefined) {
      return undefined;
    }
    if (operator === "between") {
      if (!Array.isArray(value)) {
        return value;
      }
      const bounds: [string, string] = [
        this.normalizeScalarFilterValue(column, value[0], operator),
        this.normalizeScalarFilterValue(column, value[1], operator),
      ];
      if (!this.hasBooleanSemantics(column)) {
        assertFilterBetweenOrder(column, bounds);
      }
      return bounds;
    }
    if (typeof value !== "string") {
      return value;
    }
    return this.normalizeScalarFilterValue(column, value, operator);
  }
  protected acceptsTemporalFilterKeyword(
    _column: ColumnTypeMeta,
    _value: string,
    _operator: FilterOperator,
  ): boolean {
    return false;
  }
  protected assertTemporalFilterText(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string,
  ): void {
    if (
      operator === "like" ||
      operator === "ilike" ||
      this.acceptsTemporalFilterKeyword(column, value, operator)
    ) {
      return;
    }
    if (column.category === "datetime" && !isTemporalFilterText(value)) {
      throw invalidTypedFilterValueError(
        column.name,
        operator,
        value,
        DATETIME_FILTER_FORMAT,
      );
    }
    if (column.category === "time" && !isTimeFilterText(value)) {
      throw invalidTypedFilterValueError(
        column.name,
        operator,
        value,
        TIME_FILTER_FORMAT,
      );
    }
  }
  protected normalizeScalarFilterValue(
    column: ColumnTypeMeta,
    rawValue: string,
    operator: FilterOperator,
  ): string {
    const keepAsEntered = keepsFilterValueAsEntered(column.category, operator);
    if (rawValue.trim() === "" && !keepAsEntered) {
      throw invalidFilterInputError(column.name, "a filter value");
    }
    const value = keepAsEntered ? rawValue : rawValue.trim();
    if (this.hasBooleanSemantics(column)) {
      const normalized = normalizeBooleanFilterValue(value);
      if (!normalized) {
        throw invalidFilterInputError(column.name, "true or false");
      }
      return normalized;
    }
    if (this.isNumericCategory(column.category)) {
      if (operator === "in") {
        const rawValues = splitSqlFilterList(value);
        if (rawValues.length === 0) {
          throw invalidFilterInputError(column.name, "comma-separated numbers");
        }
        const values = rawValues.map((part) =>
          normalizeNumericFilterToken(part),
        );
        const invalid = rawValues.find((_, index) => values[index] === null);
        if (invalid !== undefined) {
          throw invalidTypedFilterValueError(
            column.name,
            operator,
            invalid,
            "comma-separated numbers",
          );
        }
        return values.join(", ");
      }
      const normalizedNumericValue = normalizeNumericFilterToken(value);
      if (!normalizedNumericValue) {
        throw invalidTypedFilterValueError(
          column.name,
          operator,
          value,
          NUMBER_FILTER_FORMAT,
        );
      }
      return normalizedNumericValue;
    }
    if (column.category === "date") {
      if (operator === "like" || operator === "ilike") {
        return value;
      }
      if (this.acceptsTemporalFilterKeyword(column, value, operator)) {
        return value;
      }
      if (operator === "in") {
        const values = splitSqlFilterList(value);
        if (values.length === 0) {
          throw invalidFilterInputError(column.name, "comma-separated dates");
        }
        const normalizedValues = values.map((part) => {
          const normalizedDate = normalizeDateFilterValue(part);
          if (!normalizedDate) {
            throw invalidTypedFilterValueError(
              column.name,
              operator,
              part,
              `comma-separated dates, each ${DATE_FILTER_FORMAT}`,
            );
          }
          return normalizedDate;
        });
        return normalizedValues.join(", ");
      }
      const normalizedDate = normalizeDateFilterValue(value);
      if (normalizedDate) {
        return normalizedDate;
      }
      throw invalidTypedFilterValueError(
        column.name,
        operator,
        value,
        DATE_FILTER_FORMAT,
      );
    }
    if (column.category === "datetime" || column.category === "time") {
      if (operator === "in") {
        for (const part of splitSqlFilterList(value)) {
          this.assertTemporalFilterText(column, operator, part);
        }
      } else {
        this.assertTemporalFilterText(column, operator, value);
      }
    }
    return value;
  }
  buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    paramIndex: number,
  ): FilterConditionResult | null {
    const preamble = this.createFilterConditionPreamble(
      column,
      operator,
      value,
    );
    if (!preamble) return null;
    if (preamble.kind === "resolved") return preamble.condition;
    const col = preamble.columnSql;
    const val = preamble.value;
    if (column.category === "array") {
      if (operator !== "like" && operator !== "ilike") {
        return null;
      }
      const arrayValue = typeof val === "string" ? val : val[0];
      return this.buildArrayLikeFilter(col, arrayValue, paramIndex);
    }
    if (
      column.category === "binary" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const sqlOp = operator === "neq" ? "!=" : "=";
      return {
        sql: `${col} ${sqlOp} ?`,
        params: [this.coerceInputValue(val, column)],
      };
    }
    if (
      this.hasBooleanSemantics(column) &&
      (operator === "eq" || operator === "neq")
    ) {
      const strVal = (typeof val === "string" ? val : val[0]).toLowerCase();
      if (strVal === "true" || strVal === "false") {
        return this.buildBooleanFilter(
          col,
          operator,
          strVal === "true",
          paramIndex,
        );
      }
    }
    if (
      this.isNumericCategory(column.category) &&
      typeof val === "string" &&
      !Number.isNaN(Number(val)) &&
      val !== ""
    ) {
      return this.buildNumericFilter(col, column, operator, val, paramIndex);
    }
    if (operator === "between" && Array.isArray(val)) {
      return this.buildBetweenFilter(col, column, val, paramIndex);
    }
    return this.buildTextFilter(
      col,
      column,
      operator,
      typeof val === "string" ? val : val[0],
      paramIndex,
    );
  }
  protected isNumericCategory(cat: TypeCategory): boolean {
    return cat === "integer" || cat === "float" || cat === "decimal";
  }
  protected buildBooleanFilter(
    col: string,
    operator: FilterOperator,
    isTrue: boolean,
    _paramIndex: number,
  ): FilterConditionResult {
    const op = operator === "neq" ? "!=" : "=";
    return { sql: `${col} ${op} ?`, params: [isTrue ? 1 : 0] };
  }
  protected buildNumericFilter(
    col: string,
    _column: ColumnTypeMeta,
    operator: FilterOperator,
    val: string,
    _paramIndex: number,
  ): FilterConditionResult {
    const num = Number(val);
    const sqlOp = this.sqlOperator(operator);
    return { sql: `${col} ${sqlOp} ?`, params: [num] };
  }
  protected buildBetweenFilter(
    col: string,
    _column: ColumnTypeMeta,
    val: [string, string],
    _paramIndex: number,
  ): FilterConditionResult {
    return { sql: `${col} BETWEEN ? AND ?`, params: [val[0], val[1]] };
  }
  protected buildTextFilter(
    col: string,
    _column: ColumnTypeMeta,
    operator: FilterOperator,
    val: string,
    _paramIndex: number,
  ): FilterConditionResult {
    const sqlOp = this.sqlOperator(operator);
    if (operator === "like" || operator === "ilike") {
      return {
        sql: `CAST(${col} AS CHAR) LIKE ? ESCAPE '!'`,
        params: [literalContainsPattern(val)],
      };
    }
    if (operator === "eq" || operator === "neq") {
      return {
        sql: `${col} ${operator === "neq" ? "<>" : "="} ?`,
        params: [val],
      };
    }
    if (operator === "in") {
      const parts = splitSqlFilterList(val);
      return {
        sql: `${col} IN (${parts.map(() => "?").join(", ")})`,
        params: parts,
      };
    }
    return { sql: `${col} ${sqlOp} ?`, params: [val] };
  }
  protected buildArrayLikeFilter(
    col: string,
    val: string,
    _paramIndex: number,
  ): FilterConditionResult {
    return {
      sql: `CAST(${col} AS CHAR) LIKE ? ESCAPE '!'`,
      params: [literalContainsPattern(val)],
    };
  }
  protected createFilterConditionPreamble(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): SqlFilterPreambleResult {
    return createSqlFilterPreamble({
      column,
      operator,
      value,
      quoteIdentifier: (identifier) => this.quoteIdentifier(identifier),
    });
  }
  protected sqlOperator(op: FilterOperator): string {
    switch (op) {
      case "eq":
        return "=";
      case "neq":
        return "!=";
      case "gt":
        return ">";
      case "gte":
        return ">=";
      case "lt":
        return "<";
      case "lte":
        return "<=";
      default:
        return "=";
    }
  }
}
