import {
  Binary,
  BSON,
  BSONRegExp,
  Decimal128,
  type Document,
  Double,
  Int32,
  Long,
  ObjectId,
  Timestamp,
} from "./clients/mongodb";
import { withStoredKeyOrder } from "./mongodbKeyOrder";

type ExactBson =
  | { type: "object"; fields: Array<[string, ExactBson]> }
  | { type: "array"; elements: ExactBson[] }
  | { type: "double"; value: Double; negativeZero?: boolean }
  | { type: "decimal"; value: Decimal128; text: string }
  | { type: string; value: unknown };

export const MONGO_DELETE_OBSERVATION_LIMITS = Object.freeze({
  wireBytes: 256 * 1024,
  nodes: 2048,
  depth: 12,
});

export interface MongoDeleteState {
  id: ObjectId | string;
  document: ExactBson;
  timeSeries?: boolean;
  retainedBytes: number;
}

export function observeMongoDeleteState(
  document: Document,
  wire: Uint8Array,
  timeSeries = false,
): MongoDeleteState | undefined {
  const limits = MONGO_DELETE_OBSERVATION_LIMITS;
  if (
    wire.byteLength > limits.wireBytes ||
    !(typeof document._id === "string" || document._id instanceof ObjectId)
  ) {
    return undefined;
  }

  const sameBytes = (value: unknown) =>
    Buffer.from(wire).equals(BSON.serialize(value as Document));
  const maxNodes = limits.nodes;
  let remaining = maxNodes;
  const read = (value: unknown, depth: number): ExactBson => {
    if (--remaining < 0 || depth > limits.depth)
      throw new Error("BSON shape limit");
    if (Array.isArray(value)) {
      return {
        type: "array",
        elements: value.map((entry) => read(entry, depth + 1)),
      };
    }
    if (value instanceof Map) {
      return {
        type: "object",
        fields: [...value].map(([key, entry]) => [key, read(entry, depth + 1)]),
      };
    }
    if (
      value &&
      typeof value === "object" &&
      Object.getPrototypeOf(value) === Object.prototype
    ) {
      return {
        type: "object",
        fields: Object.entries(value).map(([key, entry]) => [
          key,
          read(entry, depth + 1),
        ]),
      };
    }
    if (value instanceof Double) {
      if (Number.isNaN(value.value))
        throw new Error("Unsupported BSON equality");
      return value.value === 0
        ? { type: "double", value, negativeZero: Object.is(value.value, -0) }
        : { type: "double", value };
    }
    if (value instanceof Decimal128) {
      const text = value.toString();
      if (
        /nan/i.test(text) ||
        !Buffer.from(Decimal128.fromString(text).bytes).equals(
          Buffer.from(value.bytes),
        )
      ) {
        throw new Error("Unsupported BSON equality");
      }
      return { type: "decimal", value, text };
    }
    if (value instanceof RegExp || value instanceof BSONRegExp) {
      return { type: "regex", value };
    }
    const type =
      value === null
        ? "null"
        : typeof value === "boolean"
          ? "bool"
          : typeof value === "string"
            ? "string"
            : value instanceof ObjectId
              ? "objectId"
              : value instanceof Timestamp
                ? "timestamp"
                : value instanceof Int32
                  ? "int"
                  : value instanceof Long
                    ? "long"
                    : value instanceof Date && Number.isFinite(value.getTime())
                      ? "date"
                      : value instanceof Binary
                        ? "binData"
                        : undefined;
    if (!type) throw new Error("Unsupported BSON equality");
    return { type, value };
  };

  try {
    let stored: unknown = document;
    if (!sameBytes(document)) {
      stored = withStoredKeyOrder(document, wire);
      if (!sameBytes(stored)) return undefined;
    }
    const snapshot = read(stored, 0);
    // No field path can name such a field (see buildMongoObservedDeleteFilter).
    if (
      timeSeries &&
      Object.keys(document).some((key) => /^$|^\$|\./.test(key))
    )
      return undefined;
    return {
      id: document._id,
      document: snapshot,
      ...(timeSeries ? { timeSeries } : {}),
      retainedBytes: wire.byteLength + (maxNodes - remaining) * 256,
    };
  } catch {
    return undefined;
  }
}

export function buildMongoObservedDeleteFilter(
  observation: MongoDeleteState,
): Document {
  const literal = (value: unknown) => ({ $literal: value });
  const match = (value: string | Document, snapshot: ExactBson): Document => {
    const sameType = { $eq: [{ $type: value }, snapshot.type] };
    if ("fields" in snapshot) {
      return {
        $cond: [
          sameType,
          {
            $let: {
              vars: { entries: { $objectToArray: value } },
              in: {
                $and: [
                  {
                    $eq: [
                      {
                        $map: {
                          input: "$$entries",
                          as: "entry",
                          in: "$$entry.k",
                        },
                      },
                      literal(snapshot.fields.map(([key]) => key)),
                    ],
                  },
                  ...snapshot.fields.map(([, child], index) => ({
                    $let: {
                      vars: { member: { $arrayElemAt: ["$$entries", index] } },
                      in: match("$$member.v", child),
                    },
                  })),
                ],
              },
            },
          },
          false,
        ],
      };
    }
    if ("elements" in snapshot) {
      return {
        $cond: [
          sameType,
          {
            $and: [
              { $eq: [{ $size: value }, snapshot.elements.length] },
              ...snapshot.elements.map((child, index) =>
                match({ $arrayElemAt: [value, index] }, child),
              ),
            ],
          },
          false,
        ],
      };
    }
    if (snapshot.type === "decimal" && "text" in snapshot) {
      return {
        $and: [
          sameType,
          { $eq: [{ $toString: value }, literal(snapshot.text)] },
        ],
      };
    }
    const equal = { $eq: [value, literal(snapshot.value)] };
    if (snapshot.type === "double" && "negativeZero" in snapshot) {
      return {
        $and: [
          sameType,
          equal,
          {
            $eq: [
              { $lt: [{ $atan2: [value, -1] }, 0] },
              snapshot.negativeZero === true,
            ],
          },
        ],
      };
    }
    return { $and: [sameType, equal] };
  };
  const { document } = observation;
  if (observation.timeSeries && "fields" in document) {
    // In a time series delete $$ROOT is the internal bucket, not the
    // measurement, but field paths and $jsonSchema see the measurement. The
    // server does not keep the order of a measurement's own fields.
    return {
      _id: { $eq: observation.id },
      $jsonSchema: {
        required: document.fields.map(([key]) => key),
        properties: Object.fromEntries(
          document.fields.map(([key]) => [key, {}]),
        ),
        additionalProperties: false,
      },
      $expr: {
        $and: document.fields.map(([key, child]) => match(`$${key}`, child)),
      },
    };
  }
  return {
    _id: { $eq: observation.id },
    $expr: match("$$ROOT", document),
  };
}
