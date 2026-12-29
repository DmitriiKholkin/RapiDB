import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import oracledb from "oracledb";

/**
 * node-oracledb turns every number of a JSON value into a JavaScript number,
 * which keeps about 16 digits. Oracle stores up to 40, so a number that loses
 * digits is kept as its text instead.
 */
class OracleJsonNumber {
  readonly #text: string;
  constructor(text: string) {
    this.#text = text;
  }
  /**
   * Not `instanceof`: a "__proto__" key in the JSON sets the prototype of the
   * object that node-oracledb makes, so an object could pass for a number.
   */
  static textOf(value: unknown): string | undefined {
    return typeof value === "object" && value !== null && #text in value
      ? value.#text
      : undefined;
  }
}

interface OsonDecoderPrototype {
  _decodeNode?(): unknown;
  parseOracleNumber?(bytes: Uint8Array): string;
}

/** Digits and exponent without leading and trailing zeros. */
function decimalKey(text: string): string {
  const match = /^(-?)(\d*)\.?(\d*)(?:e([+-]?\d+))?$/i.exec(text);
  if (!match) return text;
  const [, sign, whole, fraction, exponent = "0"] = match;
  const digits = `${whole}${fraction}`.replace(/^0+/, "");
  const significant = digits.replace(/0+$/, "");
  if (!significant) return "0";
  const scale =
    Number(exponent) - fraction.length + digits.length - significant.length;
  return `${sign}${significant}e${scale}`;
}

/** Without these internal methods (oracledb 6.10) the numbers stay rounded. */
function keepOracleJsonNumbers(
  prototype: OsonDecoderPrototype | undefined,
): void {
  const decode = prototype?._decodeNode;
  const parse = prototype?.parseOracleNumber;
  if (!prototype || typeof decode !== "function" || typeof parse !== "function")
    return;
  let parsed = "";
  prototype.parseOracleNumber = function (bytes) {
    parsed = parse.call(this, bytes);
    return parsed;
  };
  prototype._decodeNode = function () {
    parsed = "";
    const value = decode.call(this);
    // After an object or array the text is that of its last number.
    return typeof value === "number" &&
      // Up to 15 digits always survive.
      parsed.length > 15 &&
      decimalKey(parsed) !== decimalKey(String(value))
      ? new OracleJsonNumber(parsed.replace(/^(-?)\./, "$10."))
      : value;
  };
}

try {
  keepOracleJsonNumbers(
    createRequire(__filename)("oracledb/lib/impl/datahandlers/oson.js")
      .OsonDecoder?.prototype,
  );
} catch {}

const NUMBER_MARKER = `rapidb-oracle-number-${randomUUID()}:`;

/**
 * JSON text for a value with a number that JavaScript cannot hold, `undefined`
 * for any other value. `convert` prepares the values that JSON has no type for.
 */
export function exactOracleJsonText(
  value: unknown,
  convert: (value: unknown) => unknown,
): string | undefined {
  let exact = false;
  const mark = (entry: unknown): unknown => {
    const text = OracleJsonNumber.textOf(entry);
    if (text !== undefined) {
      exact = true;
      return `${NUMBER_MARKER}${text}`;
    }
    if (Array.isArray(entry)) return entry.map(mark);
    if (
      entry !== null &&
      typeof entry === "object" &&
      !(entry instanceof Date) &&
      !ArrayBuffer.isView(entry) &&
      !(entry instanceof oracledb.SparseVector)
    )
      return Object.fromEntries(
        Object.entries(entry).map(([key, item]) => [key, mark(item)]),
      );
    return entry;
  };
  const marked = mark(value);
  return exact
    ? JSON.stringify(convert(marked)).replace(
        new RegExp(`"${NUMBER_MARKER}([^"]*)"`, "g"),
        "$1",
      )
    : undefined;
}
