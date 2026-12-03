import { types } from "node:util";
import {
  type AbstractCursor,
  BSON,
  Code,
  DBRef,
  type Document,
  ObjectId,
} from "mongodb";

// The SDK always decodes 0x0c as a DBRef and may split its namespace at a dot.
// Record provenance without changing the values used for display, CSV or edits.
const wireDbRefTypes = new WeakMap<DBRef, string | false>();

// The SDK can inherit useBigInt64 from the URI, but BSON rejects it with
// promoteValues: false. Keep int64 as BSON Long on type-preserving paths.
export const MONGO_NATIVE_BSON_OPTIONS = {
  useBigInt64: false,
  promoteValues: false,
  bsonRegExp: true,
} as const;

export const MONGO_EXPORT_BSON_OPTIONS = {
  ...MONGO_NATIVE_BSON_OPTIONS,
  raw: true,
} as const;

export const MONGO_TABLE_BSON_OPTIONS = {
  ...MONGO_EXPORT_BSON_OPTIONS,
  batchSize: 8,
} as const;

export function mongoWireIsDbPointer(ref: DBRef): boolean | undefined {
  const type = wireDbRefTypes.get(ref);
  return type === undefined ? undefined : typeof type === "string";
}

function couldBeDbPointer(ref: DBRef): boolean {
  return ref.oid instanceof ObjectId && Object.keys(ref.fields).length === 0;
}

export function mongoExportDbPointerNamespace(ref: DBRef): string | undefined {
  const wireType = wireDbRefTypes.get(ref);
  if (typeof wireType === "string") return wireType;
  if (wireType === undefined && couldBeDbPointer(ref)) {
    // Even a DBRef with a database name might have come from a dotted DBPointer.
    throw new Error(
      "MongoDB export cannot distinguish this DBRef from a deprecated BSON DBPointer because the SDK did not expose its original BSON bytes. Use a BSON backup to preserve this value's type.",
    );
  }
  return undefined;
}

// A BSON date beyond ±8.64e15 ms decodes to an Invalid Date; its stored
// milliseconds, read from the document's bytes.
const outOfRangeDates = new WeakMap<Date, bigint>();

export function mongoOutOfRangeDateMs(value: Date): bigint | undefined {
  return outOfRangeDates.get(value);
}

// A DBRef's $id is its oid, not one of its fields: its stored element is
// named $id all the same.
function storedMembers(document: Document): Record<string, unknown> {
  return document instanceof DBRef
    ? { ...document.fields, $id: document.oid }
    : document;
}

// Whether values decoded with the document that holds them (arrays and code
// scopes) need its bytes: for a date beyond the range of a JavaScript Date,
// or a code scope the SDK took for a DBRef.
function needsInlineLayout(values: readonly unknown[]): boolean {
  return values.some((value) =>
    value instanceof Date
      ? Number.isNaN(value.getTime())
      : Array.isArray(value)
        ? needsInlineLayout(value)
        : value instanceof Code &&
          value.scope !== null &&
          typeof value.scope === "object" &&
          (value.scope instanceof DBRef ||
            needsInlineLayout(Object.values(storedMembers(value.scope)))),
  );
}

/**
 * A DBRef as its document is stored: the SDK takes any document whose `$`
 * keys are `$ref`, `$id` and `$db` for a DBRef, splits a dotted `$ref` and
 * puts the keys in its own order, so different documents decode alike.
 */
export interface MongoWireDbRefLayout {
  /** The document's keys, in stored order. */
  keys: string[];
  ref: string;
  /** The stored `$db`: absent, a string, or null. */
  db?: string | null;
}

const wireDbRefLayouts = new WeakMap<DBRef, MongoWireDbRefLayout>();

export function mongoWireDbRefLayout(
  ref: DBRef,
): MongoWireDbRefLayout | undefined {
  return wireDbRefLayouts.get(ref);
}

// Sizes of the BSON element values that have a fixed one.
const BSON_FIXED_SIZES = new Map([
  [0x01, 8],
  [0x06, 0],
  [0x07, 12],
  [0x08, 1],
  [0x09, 8],
  [0x0a, 0],
  [0x10, 4],
  [0x11, 8],
  [0x12, 8],
  [0x13, 16],
  [0x7f, 0],
  [0xff, 0],
]);

// Walks the top-level elements of one BSON document (or array): each
// element's type, name, and where its value starts and how long it is.
function forEachBsonElement(
  bytes: Uint8Array,
  visit: (type: number, name: string, offset: number, size: number) => void,
): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 4;
  while (offset < bytes.length) {
    const type = bytes[offset++];
    if (type === 0x00) return;
    const nameEnd = bytes.indexOf(0, offset);
    if (nameEnd < 0) return;
    const name = Buffer.from(bytes.subarray(offset, nameEnd)).toString("utf8");
    offset = nameEnd + 1;
    let size = BSON_FIXED_SIZES.get(type);
    if (size === undefined) {
      if (offset + 4 > bytes.length) return;
      const length = view.getInt32(offset, true);
      if ([0x02, 0x0d, 0x0e].includes(type)) size = 4 + length;
      else if (type === 0x05) size = 5 + length;
      else if (type === 0x0c) size = 16 + length;
      else if ([0x03, 0x04, 0x0f].includes(type)) size = length;
      else if (type === 0x0b) {
        const patternEnd = bytes.indexOf(0, offset);
        size = bytes.indexOf(0, patternEnd + 1) + 1 - offset;
      } else return;
    }
    if (size < 0 || offset + size > bytes.length) return;
    visit(type, name, offset, size);
    offset += size;
  }
}

// Embedded documents are decoded, and walked, on their own; arrays and code
// scopes are decoded with the document that holds them, so what their values
// cannot carry is recorded from its bytes.
function recordInlineLayouts(
  bytes: Uint8Array,
  members: Record<string, unknown> | unknown[],
): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  forEachBsonElement(bytes, (type, name, offset, size) => {
    const value = (members as Record<string, unknown>)[name];
    if (type === 0x09 && value instanceof Date) {
      if (Number.isNaN(value.getTime())) {
        outOfRangeDates.set(value, view.getBigInt64(offset, true));
      }
    } else if (type === 0x04 && Array.isArray(value)) {
      recordInlineLayouts(bytes.subarray(offset, offset + size), value);
    } else if (type === 0x0f && value instanceof Code && value.scope) {
      // int32 total length, the code as a BSON string, then the scope.
      const scopeStart = offset + 8 + view.getInt32(offset + 4, true);
      if (scopeStart + 4 > offset + size) return;
      const scopeEnd = scopeStart + view.getInt32(scopeStart, true);
      if (scopeEnd > offset + size) return;
      const scope = bytes.subarray(scopeStart, scopeEnd);
      // The SDK takes a scope with DBRef keys for a DBRef, as it does a
      // document: its stored order and $ref come from its bytes.
      if (value.scope instanceof DBRef) recordDbRefLayout(scope, value.scope);
      recordInlineLayouts(scope, storedMembers(value.scope));
    }
  });
}

function readBsonString(bytes: Uint8Array, offset: number, size: number) {
  // int32 length (with the trailing NUL), the UTF-8 bytes, then NUL.
  return Buffer.from(bytes.subarray(offset + 4, offset + size - 1)).toString(
    "utf8",
  );
}

function recordDbRefLayout(bytes: Uint8Array, ref: DBRef): void {
  const keys: string[] = [];
  let stored: string | undefined;
  let db: string | null | undefined;
  forEachBsonElement(bytes, (type, name, offset, size) => {
    keys.push(name);
    if (name === "$ref" && type === 0x02) {
      stored = readBsonString(bytes, offset, size);
    } else if (name === "$db") {
      db = type === 0x02 ? readBsonString(bytes, offset, size) : null;
    }
  });
  if (stored === undefined) return;
  wireDbRefLayouts.set(ref, {
    keys,
    ref: stored,
    ...(db !== undefined ? { db } : {}),
  });
}

function deserializeMongoExportDocument(
  bytes: Uint8Array,
  validateUtf8: boolean,
): Document {
  const document = BSON.deserialize(bytes, {
    ...MONGO_EXPORT_BSON_OPTIONS,
    validation: { utf8: validateUtf8 },
  });
  const members = storedMembers(document);
  if (document instanceof DBRef) {
    recordDbRefLayout(bytes, document);
  }
  if (needsInlineLayout(Object.values(members))) {
    recordInlineLayouts(bytes, members);
  }
  decodeMongoRawDocument(document, validateUtf8);
  return document;
}

function decodeMongoRawValue(value: unknown, validateUtf8: boolean): unknown {
  // In raw mode BSON still decodes the root, arrays and Code scopes, but
  // leaves embedded documents as byte views. Binary values are BSON Binary
  // (promoteValues is false), so a byte view always means an embedded document.
  if (types.isUint8Array(value)) {
    return deserializeMongoExportDocument(value, validateUtf8);
  }
  if (value instanceof DBRef && couldBeDbPointer(value)) {
    // Only wire DBPointer becomes an inline DBRef here. BSON 7.2 splits a
    // namespace only at exactly one dot; reverse that conversion losslessly.
    wireDbRefTypes.set(
      value,
      value.db === undefined
        ? value.collection
        : `${value.db}.${value.collection}`,
    );
  } else if (value instanceof Code && value.scope) {
    decodeMongoRawDocument(value.scope, validateUtf8);
  } else if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      value[index] = decodeMongoRawValue(value[index], validateUtf8);
    }
  }
  return value;
}

function decodeMongoRawDocument(
  document: Document,
  validateUtf8: boolean,
  isCommandReply = false,
): void {
  // The document itself may be promoted to DBRef, but it is not a DBPointer
  // element: it came from a known document boundary or a Code scope.
  const members = document instanceof DBRef ? document.fields : document;
  if (document instanceof DBRef) {
    wireDbRefTypes.set(document, false);
    document.oid = decodeMongoRawValue(document.oid, validateUtf8) as ObjectId;
  }
  for (const name of Object.keys(members)) {
    members[name] = decodeMongoRawValue(
      members[name],
      // Match the driver's UTF-8 exception for command write errors.
      validateUtf8 && !(isCommandReply && name === "writeErrors"),
    );
  }
}

export function readMongoExportCursor(
  cursor: AbstractCursor,
  validateUtf8 = true,
  signal?: AbortSignal,
): Promise<Document[]> {
  // Decode while consuming each batch; do not collect or retain raw row views.
  const decoded = cursor.map?.((value: Document) => {
    signal?.throwIfAborted();
    if (!types.isUint8Array(value)) return value;
    return deserializeMongoExportDocument(value, validateUtf8);
  });
  // A cursor adapter may already return decoded documents. If so, the JSON
  // serializer still refuses any ambiguous DBRef without wire provenance.
  return (decoded ?? cursor).toArray();
}

export async function* iterateMongoTableCursor(
  cursor: AsyncIterable<Document>,
  acceptBytes: (bytes: number) => void,
  validateUtf8 = true,
  signal?: AbortSignal,
): AsyncGenerator<{
  document: Document;
  bsonBytes: number;
  wire?: Uint8Array;
}> {
  signal?.throwIfAborted();
  // Returning or throwing closes the SDK iterator, including a live server
  // cursor. The SDK exposes raw document views, not decoded objects.
  for await (const value of cursor) {
    signal?.throwIfAborted();
    if (types.isUint8Array(value)) {
      const bsonBytes = value.byteLength;
      acceptBytes(bsonBytes);
      // BSON Binary and other decoded values may hold views into these bytes.
      // Copy the accepted document, so they can't pin the entire SDK reply.
      const wire = Buffer.from(value);
      yield {
        document: deserializeMongoExportDocument(wire, validateUtf8),
        bsonBytes,
        wire,
      };
    } else {
      // For adapters that already decoded a document, compute size without
      // serializing or manufacturing wire evidence.
      const bsonBytes = BSON.calculateObjectSize(value, {
        ignoreUndefined: false,
      });
      acceptBytes(bsonBytes);
      yield { document: value, bsonBytes };
    }
  }
  signal?.throwIfAborted();
}

export function decodeMongoExportCommand(document: Document): Document {
  decodeMongoRawDocument(document, true, true);
  return document;
}
