import { types } from "node:util";
import {
  type AbstractCursor,
  BSON,
  Code,
  DBRef,
  type Document,
  ObjectId,
} from "./clients/mongodb";

const wireDbRefTypes = new WeakMap<DBRef, string | false>();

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
    throw new Error(
      "MongoDB export cannot distinguish this DBRef from a deprecated BSON DBPointer because the SDK did not expose its original BSON bytes. Use a BSON backup to preserve this value's type.",
    );
  }
  return undefined;
}

const outOfRangeDates = new WeakMap<Date, bigint>();

export function mongoOutOfRangeDateMs(value: Date): bigint | undefined {
  return outOfRangeDates.get(value);
}

function storedMembers(document: Document): Record<string, unknown> {
  return document instanceof DBRef
    ? { ...document.fields, $id: document.oid }
    : document;
}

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

export interface MongoWireDbRefLayout {
  keys: string[];
  ref: string;
  db?: string | null;
}

const wireDbRefLayouts = new WeakMap<DBRef, MongoWireDbRefLayout>();

export function mongoWireDbRefLayout(
  ref: DBRef,
): MongoWireDbRefLayout | undefined {
  return wireDbRefLayouts.get(ref);
}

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

export function forEachBsonElement(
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
      const scopeStart = offset + 8 + view.getInt32(offset + 4, true);
      if (scopeStart + 4 > offset + size) return;
      const scopeEnd = scopeStart + view.getInt32(scopeStart, true);
      if (scopeEnd > offset + size) return;
      const scope = bytes.subarray(scopeStart, scopeEnd);
      if (value.scope instanceof DBRef) recordDbRefLayout(scope, value.scope);
      recordInlineLayouts(scope, storedMembers(value.scope));
    }
  });
}

function readBsonString(bytes: Uint8Array, offset: number, size: number) {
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
  if (types.isUint8Array(value)) {
    return deserializeMongoExportDocument(value, validateUtf8);
  }
  if (value instanceof DBRef && couldBeDbPointer(value)) {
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
  const members = document instanceof DBRef ? document.fields : document;
  if (document instanceof DBRef) {
    wireDbRefTypes.set(document, false);
    document.oid = decodeMongoRawValue(document.oid, validateUtf8) as ObjectId;
  }
  for (const name of Object.keys(members)) {
    members[name] = decodeMongoRawValue(
      members[name],
      validateUtf8 && !(isCommandReply && name === "writeErrors"),
    );
  }
}

export function readMongoExportCursor(
  cursor: AbstractCursor,
  validateUtf8 = true,
  signal?: AbortSignal,
): Promise<Document[]> {
  const decoded = cursor.map?.((value: Document) => {
    signal?.throwIfAborted();
    if (!types.isUint8Array(value)) return value;
    return deserializeMongoExportDocument(value, validateUtf8);
  });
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
  for await (const value of cursor) {
    signal?.throwIfAborted();
    if (types.isUint8Array(value)) {
      const bsonBytes = value.byteLength;
      acceptBytes(bsonBytes);
      const wire = Buffer.from(value);
      yield {
        document: deserializeMongoExportDocument(wire, validateUtf8),
        bsonBytes,
        wire,
      };
    } else {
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
