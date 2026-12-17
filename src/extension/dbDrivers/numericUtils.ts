export interface CanonicalExactNumericValue {
  canonical: string;
  integerDigits: number;
  fractionDigits: number;
  scaleOverflow: boolean;
}

/**
 * Digit counts for checking a value against a declared precision and scale.
 * `integerDigits` is 0 when the integer part is zero, and
 * `leadingFractionZeros` counts zeros right after the decimal point.
 */
export interface ExactNumericPrecisionValue {
  canonical: string;
  integerDigits: number;
  leadingFractionZeros: number;
  fractionDigits: number;
  scaleOverflow: boolean;
}

const MAX_EXACT_NUMERIC_EXPONENT = 16383;

export function numberWithoutTrailingZeros(value: number): string {
  if (Number.isInteger(value)) {
    return String(value);
  }
  return value
    .toString()
    .replace(/(\.\d*?[1-9])0+$/, "$1")
    .replace(/\.0+$/, "");
}
export function numberToDecimalString(value: number): string {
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

export function parseDecimalString(value: unknown): string | null {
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

/**
 * Plain decimal text only: a string with an exponent is rejected.
 * `integerDigits` is at least 1, so a zero integer part counts as one digit.
 */
export function canonicalizeExactNumeric(
  value: unknown,
  scale: number | null,
): CanonicalExactNumericValue | null {
  const raw = parseDecimalString(value);
  if (raw === null) {
    return null;
  }
  const decimal = canonicalizePlainDecimal(raw, scale);
  if (!decimal) {
    return null;
  }
  return {
    canonical: decimal.canonical,
    integerDigits: Math.max(1, decimal.integerDigits),
    fractionDigits: decimal.fractionDigits,
    scaleOverflow: decimal.scaleOverflow,
  };
}

/**
 * Also accepts a string exponent (`1e3`, `.5E-2`, `1.e+4`) whose absolute
 * value is at most 16383. See ExactNumericPrecisionValue for the digit counts.
 */
export function canonicalizeExactNumericForPrecision(
  value: unknown,
  scale: number | null,
): ExactNumericPrecisionValue | null {
  const parsed = parseDecimalString(value);
  if (parsed === null) {
    return null;
  }
  const raw = /[eE]/.test(parsed) ? expandDecimalExponent(parsed) : parsed;
  return raw === null ? null : canonicalizePlainDecimal(raw, scale);
}

function canonicalizePlainDecimal(
  raw: string,
  scale: number | null,
): ExactNumericPrecisionValue | null {
  const match = /^([+-])?(?:(\d+)(?:\.(\d*))?|\.(\d+))$/.exec(raw);
  if (!match) {
    return null;
  }
  const sign = match[1] === "-" ? "-" : "";
  const integer = (match[2] ?? "").replace(/^0+/, "");
  const fractionPart = match[3] ?? match[4] ?? "";
  if (scale !== null) {
    if (scale < 0) {
      return null;
    }
    const scaleOverflow = /[1-9]/.test(fractionPart.slice(scale));
    const fraction = fractionPart.slice(0, scale).padEnd(scale, "0");
    const isZero = integer === "" && /^0*$/.test(fraction);
    return {
      canonical:
        scale === 0
          ? isZero
            ? "0"
            : `${sign}${integer || "0"}`
          : `${isZero ? "" : sign}${integer || "0"}.${fraction}`,
      integerDigits: integer.length,
      leadingFractionZeros: countLeadingZeros(fraction),
      fractionDigits: fraction.length,
      scaleOverflow,
    };
  }
  const fraction = fractionPart.replace(/0+$/, "");
  const isZero = integer === "" && fraction === "";
  return {
    canonical: `${isZero ? "" : sign}${integer || "0"}${fraction ? `.${fraction}` : ""}`,
    integerDigits: integer.length,
    leadingFractionZeros: countLeadingZeros(fraction),
    fractionDigits: fraction.length,
    scaleOverflow: false,
  };
}

function countLeadingZeros(digits: string): number {
  return /^0*/.exec(digits)?.[0].length ?? 0;
}
