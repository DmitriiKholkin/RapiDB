import { types } from "node:util";
import {
  Binary,
  BSON,
  BSONRegExp,
  BSONSymbol,
  Code,
  DBRef,
  Decimal128,
  Double,
  Int32,
  Long,
  MaxKey,
  MinKey,
  ObjectId,
  Timestamp,
} from "mongodb";
import {
  mongoOutOfRangeDateMs,
  mongoWireDbRefLayout,
  mongoWireIsDbPointer,
} from "./mongodbExportBson";

// Keys by which an Extended JSON reader takes a document for a typed value,
// and the $literal this representation wraps such a document in.
export const MONGO_TYPED_VALUE_KEYS: ReadonlySet<string> = new Set([
  "$oid",
  "$binary",
  "$uuid",
  "$symbol",
  "$numberInt",
  "$numberDecimal",
  "$numberDouble",
  "$numberLong",
  "$minKey",
  "$maxKey",
  "$regex",
  "$regularExpression",
  "$timestamp",
  "$date",
  "$code",
  "$undefined",
  "$dbPointer",
  "$ref",
  "$literal",
]);

// MongoDB stores text as UTF-8: a lone surrogate becomes U+FFFD.
const LONE_SURROGATE_RE =
  /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/g;

function storedText(text: string): string {
  return text.replace(LONE_SURROGATE_RE, "�");
}

function isInt32(value: number): boolean {
  return (
    Number.isInteger(value) &&
    value >= -2147483648 &&
    value <= 2147483647 &&
    !Object.is(value, -0)
  );
}

function canonicalDouble(value: number): unknown {
  return BSON.EJSON.serialize(new Double(value), { relaxed: false });
}

function setOwn(record: Record<string, unknown>, key: string, value: unknown) {
  Object.defineProperty(record, key, {
    configurable: true,
    enumerable: true,
    value,
    writable: true,
  });
}

/**
 * Called for every value before it is converted: a result other than
 * undefined is used as it is, in place of the value.
 */
export type MongoTypedJsonReplacer = (value: unknown) => unknown;

/**
 * Called for every document once its fields are converted (`source` is the
 * value it was converted from): what it returns stands for the document.
 */
export type MongoTypedJsonDocumentMarker = (
  document: Record<string, unknown>,
  source: object,
) => unknown;

// A document with a key an Extended JSON wrapper uses, in {"$literal": …}.
const literalTypedLike: MongoTypedJsonDocumentMarker = (document) =>
  Object.keys(document).some((key) => MONGO_TYPED_VALUE_KEYS.has(key))
    ? { $literal: document }
    : document;

/**
 * A BSON value as JSON that keeps its type, so that two different stored
 * values never read the same. It is Extended JSON v2: relaxed where a JSON
 * value can stand for one BSON type only, canonical where it could stand for
 * two; read with an Extended JSON parser in canonical mode, it gives the
 * stored types back.
 * - Strings, booleans and null are themselves. A JSON number is an Int32
 *   when whole, a Double otherwise.
 * - A whole Double, -0, NaN and ±Infinity are {"$numberDouble": "4.0"}; every
 *   Int64 is {"$numberLong"} and every Decimal128 {"$numberDecimal"}.
 * - Dates, ObjectIds, binary, regexes, timestamps, code, symbols, MinKey,
 *   MaxKey and DBRefs (with their extra fields) are their Extended JSON
 *   wrappers; values in them, a code scope included, are converted the same
 *   way.
 * - A document with a key such a wrapper uses ($numberLong, $date, $ref…)
 *   is put in {"$literal": …}, so that it never reads as a typed value
 *   (`markDocument` replaces this rule).
 */
export function toMongoTypedJson(
  value: unknown,
  replace?: MongoTypedJsonReplacer,
  markDocument: MongoTypedJsonDocumentMarker = literalTypedLike,
): unknown {
  const convert = (entry: unknown): unknown => {
    const replaced = replace?.(entry);
    if (replaced !== undefined) return replaced;
    if (entry === undefined) return { $undefined: true };
    if (entry === null || typeof entry === "boolean") return entry;
    if (typeof entry === "string") return storedText(entry);
    if (typeof entry === "number") {
      // A JS number is written as an Int32 when it fits one, else a Double.
      return isInt32(entry) ||
        (Number.isFinite(entry) && !Number.isInteger(entry))
        ? entry
        : canonicalDouble(entry);
    }
    if (typeof entry === "bigint") return { $numberLong: entry.toString() };
    if (typeof entry !== "object") return String(entry);
    if (entry instanceof Int32) return entry.valueOf();
    if (entry instanceof Double) {
      const number = entry.valueOf();
      return Number.isFinite(number) && !Number.isInteger(number)
        ? number
        : canonicalDouble(number);
    }
    if (entry instanceof Timestamp) {
      return { $timestamp: { t: entry.t, i: entry.i } };
    }
    if (entry instanceof Long) return { $numberLong: entry.toString() };
    if (entry instanceof Decimal128) {
      return { $numberDecimal: entry.toString() };
    }
    if (entry instanceof Date) {
      const outOfRange = mongoOutOfRangeDateMs(entry);
      if (outOfRange !== undefined) {
        return { $date: { $numberLong: outOfRange.toString() } };
      }
      if (Number.isNaN(entry.getTime())) {
        throw new TypeError("MongoDB date without a stored value.");
      }
      return BSON.EJSON.serialize(entry, { relaxed: true });
    }
    if (entry instanceof ObjectId) return { $oid: entry.toHexString() };
    if (entry instanceof Binary) {
      return BSON.EJSON.serialize(entry, { relaxed: true });
    }
    if (types.isUint8Array(entry)) {
      return BSON.EJSON.serialize(new Binary(entry), { relaxed: true });
    }
    if (entry instanceof RegExp || entry instanceof BSONRegExp) {
      return BSON.EJSON.serialize(entry, { relaxed: true });
    }
    if (entry instanceof BSONSymbol) return { $symbol: entry.valueOf() };
    if (entry instanceof MinKey) return { $minKey: 1 };
    if (entry instanceof MaxKey) return { $maxKey: 1 };
    if (entry instanceof Code) {
      return {
        $code: storedText(entry.code),
        ...(entry.scope ? { $scope: convert(entry.scope) } : {}),
      };
    }
    if (entry instanceof DBRef) {
      if (mongoWireIsDbPointer(entry) === true) {
        return {
          $dbPointer: {
            $ref: storedText(
              entry.db ? `${entry.db}.${entry.collection}` : entry.collection,
            ),
            $id: convert(entry.oid),
          },
        };
      }
      const layout = mongoWireDbRefLayout(entry);
      if (layout) {
        // The document as stored. Only $ref, $id, then $db (if any) first
        // is a DBRef to an Extended JSON reader; any other order is a
        // document, put in $literal like any document with a $ref key.
        const values: Record<string, unknown> = {
          ...entry.fields,
          $ref: layout.ref,
          $id: entry.oid,
          ...(layout.db !== undefined ? { $db: layout.db } : {}),
        };
        const document: Record<string, unknown> = {};
        for (const key of layout.keys) {
          setOwn(document, storedText(key), convert(values[key]));
        }
        const [first, second, third] = layout.keys;
        const canonical =
          first === "$ref" &&
          second === "$id" &&
          (layout.db === undefined || third === "$db");
        return canonical ? document : markDocument(document, entry);
      }
      const result: Record<string, unknown> = {
        $ref: storedText(entry.collection),
        $id: convert(entry.oid),
        ...(entry.db ? { $db: storedText(entry.db) } : {}),
      };
      for (const [key, field] of Object.entries(entry.fields)) {
        setOwn(result, storedText(key), convert(field));
      }
      return result;
    }
    if (Array.isArray(entry)) return entry.map(convert);
    if (entry instanceof BSON.BSONValue) {
      return BSON.EJSON.serialize(entry, { relaxed: false });
    }
    const document: Record<string, unknown> = {};
    for (const [key, field] of Object.entries(entry)) {
      setOwn(document, storedText(key), convert(field));
    }
    return markDocument(document, entry);
  };
  return convert(value);
}
