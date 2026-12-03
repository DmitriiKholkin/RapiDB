import type { QueryColumnMeta } from "../../shared/tableTypes";
import {
  formatDatetimeForDisplay,
  hexFromBuffer,
  isHexLike,
  normalizeNumericDisplayValue,
  parseHexToBuffer,
} from "../dbDrivers/BaseDBDriver";
import {
  colKey,
  type DriverQueryResultSet,
  type QueryResult,
} from "../dbDrivers/types";
import { serializeArrayPreservingRawTokens } from "./arraySerialization";
import { stringifyJsonKeepingNegativeZero } from "./jsonNegativeZero";

export interface FormattedQueryResult extends QueryResult {
  columnMeta: QueryColumnMeta[];
  rows: Record<string, unknown>[];
  truncated: boolean;
  truncatedAt: number;
  resultSets?: FormattedQueryResultSet[];
}

export interface FormattedQueryResultSet extends DriverQueryResultSet {
  columnMeta: QueryColumnMeta[];
  rows: Record<string, unknown>[];
  truncated: boolean;
  truncatedAt: number;
}

export function formatQueryResult(
  result: QueryResult,
  rowLimit: number,
): FormattedQueryResult {
  const truncated = result.truncated === true || result.rows.length > rowLimit;
  const sampledRows = truncated ? result.rows.slice(0, rowLimit) : result.rows;
  let remainingRows = rowLimit;
  const resultSets = result.resultSets?.map((resultSet) => {
    const formatted = formatQueryResultSet(resultSet, remainingRows);
    remainingRows = Math.max(0, remainingRows - formatted.rows.length);
    return formatted;
  });
  // PostgreSQL exposes its first set as top-level aliases for driver callers.
  // Both views have the same row limit, so reuse the already formatted set.
  const first = result.resultSets?.[0];
  const primary =
    first?.rows === result.rows &&
    first.columns === result.columns &&
    first.columnMeta === result.columnMeta
      ? resultSets?.[0]
      : undefined;
  const columnMeta =
    primary?.columnMeta ??
    resolveQueryColumnMeta(result.columns, result.columnMeta);

  return {
    ...result,
    ...(result.exportRows
      ? { exportRows: result.exportRows.slice(0, sampledRows.length) }
      : {}),
    ...(result.jsonExportCellOverrides
      ? {
          jsonExportCellOverrides: result.jsonExportCellOverrides.slice(
            0,
            sampledRows.length,
          ),
        }
      : {}),
    ...(result.missingCells
      ? {
          missingCells: result.missingCells.filter(
            ({ rowIndex }) => rowIndex < sampledRows.length,
          ),
        }
      : {}),
    columnMeta,
    rows:
      primary?.rows ??
      normalizeQueryRows(sampledRows, result.columns, columnMeta),
    truncated,
    truncatedAt: sampledRows.length,
    resultSets,
  };
}

function formatQueryResultSet(
  result: DriverQueryResultSet,
  rowLimit: number,
): FormattedQueryResultSet {
  const truncated = result.truncated === true || result.rows.length > rowLimit;
  const sampledRows = truncated ? result.rows.slice(0, rowLimit) : result.rows;
  const columnMeta = resolveQueryColumnMeta(result.columns, result.columnMeta);
  return {
    ...result,
    ...(result.jsonExportCellOverrides
      ? {
          jsonExportCellOverrides: result.jsonExportCellOverrides.slice(
            0,
            sampledRows.length,
          ),
        }
      : {}),
    columnMeta,
    rows: normalizeQueryRows(sampledRows, result.columns, columnMeta),
    truncated,
    truncatedAt: sampledRows.length,
  };
}

export function isPointLike(
  value: object,
): value is { x: unknown; y: unknown } {
  return "x" in value && "y" in value && Object.keys(value).length === 2;
}

export function isCircleLike(value: object): value is {
  x: unknown;
  y: unknown;
  radius: unknown;
} {
  return (
    "x" in value &&
    "y" in value &&
    "radius" in value &&
    Object.keys(value).length === 3
  );
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

function trimNumericFraction(value: number): string {
  if (Number.isInteger(value)) {
    return String(value);
  }
  return value
    .toString()
    .replace(/(\.\d*?[1-9])0+$/, "$1")
    .replace(/\.0+$/, "");
}

function safeStringify(value: unknown): string {
  try {
    return stringifyJsonKeepingNegativeZero(value) as string;
  } catch {
    return String(value);
  }
}

const INTERVAL_FIELDS = [
  "years",
  "months",
  "days",
  "hours",
  "minutes",
  "seconds",
  "milliseconds",
  "microseconds",
] as const;

const INTERVAL_KEY_SET: ReadonlySet<string> = new Set(INTERVAL_FIELDS);

const NUMERIC_ARRAY_ELEMENT_TYPE_RE =
  /^(?:smallint|integer|bigint|int[248]?|numeric|decimal|real|double precision|float[48]|oid)$/;

function isNumericArrayNativeType(nativeType: string | undefined): boolean {
  if (nativeType === undefined) return false;
  const type = nativeType
    .trim()
    .toLowerCase()
    .replace(/^pg_catalog\./, "");
  if (type.startsWith("_")) {
    return /^_(?:int[248]|numeric|float[48]|oid)$/.test(type);
  }

  const elementType = type.replace(/(?:\s*\[\])+$/, "");
  return (
    elementType !== type &&
    NUMERIC_ARRAY_ELEMENT_TYPE_RE.test(
      elementType.replace(/\s*\(\s*\d+(?:\s*,\s*-?\d+)?\s*\)$/, ""),
    )
  );
}

type IntervalFieldValues = Record<(typeof INTERVAL_FIELDS)[number], number>;

function readIntervalFields(
  record: Record<string, unknown>,
): IntervalFieldValues {
  return {
    years: isFiniteNumber(record.years) ? record.years : 0,
    months: isFiniteNumber(record.months) ? record.months : 0,
    days: isFiniteNumber(record.days) ? record.days : 0,
    hours: isFiniteNumber(record.hours) ? record.hours : 0,
    minutes: isFiniteNumber(record.minutes) ? record.minutes : 0,
    seconds: isFiniteNumber(record.seconds) ? record.seconds : 0,
    milliseconds: isFiniteNumber(record.milliseconds) ? record.milliseconds : 0,
    microseconds: isFiniteNumber(record.microseconds) ? record.microseconds : 0,
  };
}

export function isEmptyPostgresIntervalObject(value: object): boolean {
  const proto: unknown = Object.getPrototypeOf(value);
  return (
    Object.keys(value).length === 0 &&
    proto !== null &&
    proto !== Object.prototype &&
    typeof (proto as { toPostgres?: unknown }).toPostgres === "function" &&
    typeof (proto as { toISO?: unknown }).toISO === "function"
  );
}

function isRecognizedIntervalRecord(record: Record<string, unknown>): boolean {
  const keys = Object.keys(record);
  if (keys.length === 0) return isEmptyPostgresIntervalObject(record);
  return keys.every(
    (key) => INTERVAL_KEY_SET.has(key) && isFiniteNumber(record[key]),
  );
}

function appendIntervalSegment(
  iso: string,
  value: number,
  suffix: string,
): string {
  return value !== 0 ? `${iso}${trimNumericFraction(value)}${suffix}` : iso;
}

function buildIntervalIso(fields: IntervalFieldValues): string {
  const normalizedSeconds =
    fields.seconds +
    fields.milliseconds / 1000 +
    fields.microseconds / 1_000_000;

  let iso = "P";
  iso = appendIntervalSegment(iso, fields.years, "Y");
  iso = appendIntervalSegment(iso, fields.months, "M");
  iso = appendIntervalSegment(iso, fields.days, "D");

  if (fields.hours !== 0 || fields.minutes !== 0 || normalizedSeconds !== 0) {
    iso += "T";
    iso = appendIntervalSegment(iso, fields.hours, "H");
    iso = appendIntervalSegment(iso, fields.minutes, "M");
    if (normalizedSeconds !== 0) {
      iso += `${trimNumericFraction(normalizedSeconds)}S`;
    }
  }

  return iso === "P" ? "P0D" : iso;
}

function formatIntervalLikeObject(value: object): string | null {
  const record = value as Record<string, unknown>;
  if (!isRecognizedIntervalRecord(record)) {
    return null;
  }
  return buildIntervalIso(readIntervalFields(record));
}

function normalizeQueryRows(
  rows: readonly Record<string, unknown>[],
  columns: readonly string[],
  columnMeta: readonly QueryColumnMeta[],
): Record<string, unknown>[] {
  return rows.map((row) => {
    const normalized: Record<string, unknown> = {};

    for (const [index, key] of columns.entries()) {
      const normalizedKey = colKey(index);
      const value = Object.hasOwn(row, normalizedKey)
        ? row[normalizedKey]
        : row[key];
      const category = columnMeta[index]?.category ?? null;

      if (typeof value === "number") {
        normalized[normalizedKey] = normalizeNumericDisplayValue(value);
        continue;
      }

      if (typeof value === "bigint") {
        normalized[normalizedKey] = value.toString();
        continue;
      }

      if (Buffer.isBuffer(value)) {
        normalized[normalizedKey] = hexFromBuffer(value);
        continue;
      }

      if (
        category === "binary" &&
        typeof value === "string" &&
        isHexLike(value)
      ) {
        normalized[normalizedKey] = hexFromBuffer(parseHexToBuffer(value));
        continue;
      }

      if (
        value !== null &&
        typeof value === "object" &&
        !(value instanceof Date) &&
        !Buffer.isBuffer(value)
      ) {
        if (category === "spatial" && isCircleLike(value)) {
          normalized[normalizedKey] =
            `<(${String(value.x)},${String(value.y)}),${String(value.radius)}>`;
          continue;
        }

        if (category === "spatial" && isPointLike(value)) {
          normalized[normalizedKey] =
            `(${String(value.x)}, ${String(value.y)})`;
          continue;
        }

        const intervalLike =
          category === "interval" ? formatIntervalLikeObject(value) : null;
        if (intervalLike !== null) {
          normalized[normalizedKey] = intervalLike;
          continue;
        }

        if (Array.isArray(value)) {
          // Some numeric array parsers return strings to avoid precision loss.
          normalized[normalizedKey] = serializeArrayPreservingRawTokens(
            value,
            isNumericArrayNativeType(columnMeta[index]?.nativeType),
          );
          continue;
        }

        normalized[normalizedKey] = safeStringify(value);
        continue;
      }

      const formattedDatetime =
        value instanceof Date ||
        category === "date" ||
        category === "datetime" ||
        category === "time"
          ? formatDatetimeForDisplay(value)
          : null;
      normalized[normalizedKey] =
        formattedDatetime !== null ? formattedDatetime : value;
    }

    return normalized;
  });
}

function resolveQueryColumnMeta(
  columns: string[],
  rawMeta: QueryColumnMeta[] | undefined,
): QueryColumnMeta[] {
  return columns.map((_, index) => {
    const nativeType = rawMeta?.[index]?.nativeType;
    return {
      category: rawMeta?.[index]?.category ?? null,
      ...(nativeType !== undefined ? { nativeType } : {}),
    };
  });
}
