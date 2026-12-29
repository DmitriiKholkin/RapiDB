import {
  Binary,
  BSON,
  BSONRegExp,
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
import { describe, expect, it } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { TableReadService } from "../../src/extension/table/tableReadService";

async function exportedDocument(
  document: Record<string, unknown>,
  rename = false,
  selectedColumns?: readonly string[],
) {
  const bytes = Buffer.from(BSON.serialize(document));
  if (rename) {
    const key = Buffer.from("_userkind\0");
    let offset = bytes.indexOf(key);
    while (offset !== -1) {
      Buffer.from("_bsontype").copy(bytes, offset);
      offset = bytes.indexOf(key, offset + key.length);
    }
  }
  const driver = new MongoDBDriver({
    id: "export-keys",
    name: "Export keys",
    type: "mongodb",
  });
  const find = (_query: unknown, options: BSON.DeserializeOptions) => {
    const cursor = {
      sort: () => cursor,
      skip: () => cursor,
      limit: () => cursor,
      async *[Symbol.asyncIterator]() {
        yield options.raw ? bytes : BSON.deserialize(bytes, options);
      },
    };
    return cursor;
  };
  Object.assign(driver, {
    requireDb: () => ({ collection: () => ({ find }) }),
    collectionType: async () => "collection",
  });
  const manager = {
    getConnection: () => ({ type: "mongodb" }),
    getDriver: () => driver,
  } as unknown as ConnectionManager;
  const service = new TableReadService(manager);
  const page = await service.getPage(
    "export-keys",
    "qa",
    "qa",
    "items",
    1,
    10,
    [],
    null,
    { skipCount: true },
  );
  const chunks = [];
  for await (const chunk of service.exportAll(
    "export-keys",
    "qa",
    "qa",
    "items",
    10,
    null,
    [],
    undefined,
    selectedColumns,
  ))
    chunks.push(chunk);
  expect(chunks).toHaveLength(1);
  return { page, exported: JSON.parse(JSON.stringify(chunks[0].rows[0])) };
}

describe("MongoDB native export distinguishes document keys from BSON instances", () => {
  it("matches canonical EJSON for native types including nested Code/DBRef", async () => {
    const source = {
      _id: "native",
      oid: new ObjectId("507f1f77bcf86cd799439011"),
      bin: new Binary(Buffer.from([0, 255]), 0),
      n: new Int32(42),
      long: Long.fromString("9007199254740993"),
      double: new Double(-0),
      decimal: Decimal128.fromString("1.2300"),
      regex: new BSONRegExp("a.b", "s"),
      date: new Date("2024-02-29T12:34:56.123Z"),
      timestamp: new Timestamp({ t: 42, i: 2 }),
      min: new MinKey(),
      max: new MaxKey(),
      code: new Code("return n", { n: new Int32(7) }),
      ref: new DBRef("items", new ObjectId("507f1f77bcf86cd799439012"), "qa", {
        extra: Long.fromString("9007199254740993"),
      }),
    };
    const { exported } = await exportedDocument(source);
    expect(exported).toEqual(BSON.EJSON.serialize(source, { relaxed: false }));
  });
});
