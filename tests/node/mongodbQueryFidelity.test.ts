import { Binary, BSON, Decimal128, type Document, Long } from "mongodb";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { colKey, type QueryResult } from "../../src/extension/dbDrivers/types";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

const BYTES = "ABEiM0RVZneImaq7zN3u/w==";

// BSON dates beyond ±8.64e15 ms cannot be built from a JS Date: serialize an
// int64 and turn its element into a date.
function withDateElements(document: Document, names: string[]): Uint8Array {
  const bytes = Buffer.from(BSON.serialize(document));
  for (const name of names) {
    const element = Buffer.concat([
      Buffer.from([0x12]),
      Buffer.from(name),
      Buffer.from([0]),
    ]);
    const at = bytes.indexOf(element);
    if (at < 0) throw new Error(`No int64 element ${name}`);
    bytes[at] = 0x09;
  }
  return bytes;
}

function cell(result: QueryResult, column: string, row = 0): unknown {
  return result.rows[row]?.[colKey(result.columns.indexOf(column))];
}

describe("MongoDB query results and metadata", () => {
  let server: Awaited<ReturnType<typeof startMongoWireFixture>>;
  let driver: MongoDBDriver;
  const batch = (command: Document, firstBatch: Document[]) => ({
    ok: 1,
    cursor: {
      id: Long.ZERO,
      ns: `${command.$db}.${command.find ?? command.aggregate ?? "$cmd"}`,
      firstBatch,
    },
  });

  beforeAll(async () => {
    server = await startMongoWireFixture((command) => {
      if (command.listCollections) return batch(command, []);
      if (command.listIndexes) {
        return batch(command, [
          { v: 2, key: { _id: 1 }, name: "_id_" },
          {
            v: 2,
            key: { a: 1 },
            name: "a_1",
            unique: true,
            partialFilterExpression: { a: { $exists: true } },
          },
        ]);
      }
      if (command.find === "users") {
        const all = [{ _id: 1 }, { _id: 2 }, { _id: 3 }];
        return batch(
          command,
          command.filter?._id === null ? [] : all.slice(0, command.limit),
        );
      }
      if (command.aggregate === "values") {
        return batch(command, [
          {
            v: {
              generic: new Binary(Buffer.from(BYTES, "base64"), 0),
              uuid: new Binary(Buffer.from(BYTES, "base64"), 4),
              long: Long.fromString("9007199254740993"),
              decimal: Decimal128.fromString("9007199254740993"),
              text: "9007199254740993",
            },
            uuid: new Binary(Buffer.from(BYTES, "base64"), 4),
          },
        ]);
      }
      if (command.aggregate === "dates") {
        return withDateElements(
          batch(command, [
            {
              pos: Long.fromString("8640000000000001"),
              neg: Long.fromString("-8640000000000001"),
              list: [Long.fromString("8640000000000002")],
            },
          ]),
          ["pos", "neg", "0"],
        );
      }
      if (command.update) {
        return {
          ok: 1,
          n: 1,
          nModified: 0,
          upserted: [{ index: 0, _id: 100 }],
        };
      }
      if (command.delete) return { ok: 1, n: 2 };
      if (command.insert) return { ok: 1, n: 3 };
      return { ok: 0, errmsg: "Unexpected command in MongoDB test fixture" };
    });
    driver = new MongoDBDriver({
      id: "mongo-query-fidelity",
      name: "MongoDB query fidelity",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
    });
    await driver.connect();
  });

  afterAll(async () => {
    try {
      await driver?.disconnect();
    } finally {
      await server?.close();
    }
  });

  it("says which statement of a script was cut at the row limit", async () => {
    const cutFirst = await driver.query(
      "db.users.find({}, {_id:1}).sort({_id:1}); db.users.find({_id:null}, {_id:1})",
      undefined,
      { sampleRows: 2 },
    );
    expect(cutFirst.statementRows).toEqual([2, 0]);
    expect(cutFirst.statementTruncated).toEqual([true, false]);

    const cutLast = await driver.query(
      "db.users.find({_id:null}, {_id:1}); db.users.find({}, {_id:1}).sort({_id:1})",
      undefined,
      { sampleRows: 2 },
    );
    expect(cutLast.statementRows).toEqual([0, 2]);
    expect(cutLast.statementTruncated).toEqual([false, true]);
  });

  it("reports _id_ as unique and the filter of a partial index", async () => {
    await expect(driver.getIndexes("db", "db", "items")).resolves.toEqual([
      { name: "_id_", columns: ["_id"], unique: true, primary: true },
      {
        name: "a_1",
        columns: ["a"],
        unique: true,
        primary: false,
        partial: true,
        predicate: '{"a":{"$exists":true}}',
      },
    ]);
  });

  it.each([
    [
      "update",
      "db.runCommand({update:'c',updates:[{q:{_id:100},u:{$set:{label:'x'}},upsert:true}]})",
      1,
    ],
    ["delete", "db.runCommand({delete:'c',deletes:[{q:{},limit:0}]})", 2],
    ["insert", "db.runCommand({insert:'c',documents:[{},{},{}]})", 3],
  ])("counts the documents a raw %s command wrote", async (_name, query, affected) => {
    const result = await driver.query(query);
    expect(result.error).toBeUndefined();
    expect(result.affectedRows).toBe(affected);
  });

  it("keeps BSON types apart inside documents in query cells", async () => {
    const result = await driver.query("db.values.aggregate([])");
    expect(JSON.parse(String(cell(result, "v")))).toEqual({
      generic: { $binary: { base64: BYTES, subType: "00" } },
      uuid: { $binary: { base64: BYTES, subType: "04" } },
      long: { $numberLong: "9007199254740993" },
      decimal: { $numberDecimal: "9007199254740993" },
      text: "9007199254740993",
    });
    // A top-level value keeps its plain display form.
    expect(cell(result, "uuid")).toBe("0x00112233445566778899aabbccddeeff");
  });

  it("shows dates outside the JavaScript range by their stored value", async () => {
    const result = await driver.query("db.dates.aggregate([])");
    expect(cell(result, "pos")).toBe(
      '{"$date":{"$numberLong":"8640000000000001"}}',
    );
    expect(cell(result, "neg")).toBe(
      '{"$date":{"$numberLong":"-8640000000000001"}}',
    );
    expect(JSON.parse(String(cell(result, "list")))).toEqual([
      { $date: { $numberLong: "8640000000000002" } },
    ]);
    const serialize = result.serializeJsonExportRow;
    expect(serialize).toBeDefined();
    const exported = JSON.parse(
      serialize?.(
        result.columns.map((name, index) => [
          name,
          result.exportRows?.[0]?.[colKey(index)],
        ]),
      ) ?? "",
    );
    expect(exported.pos).toEqual({
      $date: { $numberLong: "8640000000000001" },
    });
  });
});

describe("MongoDB write review operations", () => {
  const items = (statement: string) =>
    parseNonSqlWrite("mongodb", statement)?.operations.items;

  it.each([
    ["new Date()", "<current time at execution>"],
    ["Date()", "<current time at execution>"],
    ["ISODate()", "<current time at execution>"],
    ["new Date(new Date())", "<current time at execution>"],
    ["ObjectId()", "<new ObjectId at execution>"],
    ["new ObjectId()", "<new ObjectId at execution>"],
  ])("does not show a concrete value for %s", (literal, shown) => {
    expect(items(`db.qa6_types.insertOne({_id:110,d:${literal}})`)).toEqual([
      `db.qa6_types.insertOne({"_id":110,"d":${shown}})`,
    ]);
  });

  it("shows values that do not depend on the time of execution as they are", () => {
    expect(
      items(
        "db.t.insertOne({d:new Date('2024-01-01T00:00:00Z'),o:ObjectId('507f1f77bcf86cd799439011')})",
      ),
    ).toEqual([
      'db.t.insertOne({"d":{"$date":"2024-01-01T00:00:00Z"},"o":{"$oid":"507f1f77bcf86cd799439011"}})',
    ]);
  });
});
