import {
  Binary,
  BSONRegExp,
  Code,
  DBRef,
  Decimal128,
  type Document,
  Double,
  Int32,
  Long,
  MaxKey,
  MinKey,
  ObjectId,
  Timestamp,
} from "mongodb";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { toMongoTypedJson } from "../../src/extension/dbDrivers/mongodbTypedJson";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

const items = (statement: string) =>
  parseNonSqlWrite("mongodb", statement)?.operations.items;

describe("MongoDB write review shows what runs (QA w2-mongodb)", () => {
  it("refuses a lone surrogate, which BSON would send as U+FFFD", () => {
    expect(() =>
      items("db.w2m_preview.insertOne({_id:1,surrogate:'\\uD800'})"),
    ).toThrow(/U\+D800.*written as an escape.*U\+FFFD.*Nothing ran/s);
  });

  it("shows int64 exactly, execution-time values in a code scope and the server's timestamp", () => {
    expect(
      items(
        "db.w2m_preview.insertOne({_id:1,big:9007199254740993n,omitted:null,array:[null],plainNegativeZero:-0,scope:Code('return x;',{x:NumberLong('9007199254740993'),dbl:Double(1),d:new Date(),oid:ObjectId()}),taggedDate:new Date(),taggedId:ObjectId(),zeroTimestamp:Timestamp(0,0),ejsonDocument:{$minKey:1},realMin:MinKey()})",
      ),
    ).toEqual([
      'db.w2m_preview.insertOne({"_id":1,"big":{"$numberLong":"9007199254740993"},"omitted":null,"array":[null],"plainNegativeZero":0,"scope":{"$code":"return x;","$scope":{"x":{"$numberLong":"9007199254740993"},"dbl":{"$numberDouble":"1.0"},"d":<current time at execution>,"oid":<new ObjectId at execution>}},"taggedDate":<current time at execution>,"taggedId":<new ObjectId at execution>,"zeroTimestamp":<server timestamp at execution>,"ejsonDocument":<document {"$minKey":1}>,"realMin":{"$minKey":1}})',
    ]);
  });

  it("marks execution-time values in arrays, nested documents and DBRefs", () => {
    expect(
      items(
        "db.t.insertOne({a:[new Date(), {b:ObjectId()}], c:{d:{e:ISODate()}}, r:DBRef('o', ObjectId())})",
      ),
    ).toEqual([
      'db.t.insertOne({"a":[<current time at execution>,{"b":<new ObjectId at execution>}],"c":{"d":{"e":<current time at execution>}},"r":{"$ref":"o","$id":<new ObjectId at execution>}})',
    ]);
  });

  it.each([
    // Only top-level fields other than _id of an inserted or replacing
    // document are set by the server.
    [
      "db.t.insertMany([{_id:Timestamp(0,0),t:Timestamp(0,0),n:{t:Timestamp(0,0)},a:[Timestamp(0,0)]}])",
      'db.t.insertMany([{"_id":{"$timestamp":{"t":0,"i":0}},"t":<server timestamp at execution>,"n":{"t":{"$timestamp":{"t":0,"i":0}}},"a":[{"$timestamp":{"t":0,"i":0}}]}])',
    ],
    [
      "db.t.insertOne({t:Timestamp(1,0)})",
      'db.t.insertOne({"t":{"$timestamp":{"t":1,"i":0}}})',
    ],
    [
      "db.t.updateOne({_id:1},{$set:{t:Timestamp(0,0)}})",
      'db.t.updateOne({"_id":1}, {"$set":{"t":{"$timestamp":{"t":0,"i":0}}}})',
    ],
    [
      "db.runCommand({insert:'t',documents:[{t:Timestamp(0,0)}]})",
      'db.runCommand({"insert":"t","documents":[{"t":<server timestamp at execution>}]})',
    ],
    [
      "db.runCommand({update:'t',updates:[{q:{},u:{t:Timestamp(0,0)}},{q:{},u:{$set:{t:Timestamp(0,0)}}}]})",
      'db.runCommand({"update":"t","updates":[{"q":{},"u":{"t":<server timestamp at execution>}},{"q":{},"u":{"$set":{"t":{"$timestamp":{"t":0,"i":0}}}}}]})',
    ],
    [
      "db.runCommand({findAndModify:'t',query:{},update:{t:Timestamp(0,0)}})",
      'db.runCommand({"findAndModify":"t","query":{},"update":{"t":<server timestamp at execution>}})',
    ],
    // A replacement upsert is stored with the replacement's timestamps set;
    // an operator or pipeline upsert stores the value as it is.
    [
      "db.runCommand({update:'t',updates:[{q:{k:Timestamp(0,0)},u:{t:Timestamp(0,0)},upsert:true},{q:{k:Timestamp(0,0)},u:{$set:{t:Timestamp(0,0)}},upsert:true},{q:{},u:[{$set:{t:{$literal:Timestamp(0,0)}}}],upsert:true}]})",
      'db.runCommand({"update":"t","updates":[{"q":{"k":{"$timestamp":{"t":0,"i":0}}},"u":{"t":<server timestamp at execution>},"upsert":true},{"q":{"k":{"$timestamp":{"t":0,"i":0}}},"u":{"$set":{"t":{"$timestamp":{"t":0,"i":0}}}},"upsert":true},{"q":{},"u":[{"$set":{"t":{"$literal":{"$timestamp":{"t":0,"i":0}}}}}],"upsert":true}]})',
    ],
    [
      "db.runCommand({findandmodify:'t',query:{},update:{_id:Timestamp(0,0),t:Timestamp(0,0)},upsert:true})",
      'db.runCommand({"findandmodify":"t","query":{},"update":{"_id":{"$timestamp":{"t":0,"i":0}},"t":<server timestamp at execution>},"upsert":true})',
    ],
    // bypassEmptyTsReplacement: true keeps every empty timestamp of the
    // command as it is; false, like leaving it out, does not.
    [
      "db.runCommand({insert:'t',documents:[{t:Timestamp(0,0)}],bypassEmptyTsReplacement:true})",
      'db.runCommand({"insert":"t","documents":[{"t":{"$timestamp":{"t":0,"i":0}}}],"bypassEmptyTsReplacement":true})',
    ],
    [
      "db.runCommand({insert:'t',documents:[{t:Timestamp(0,0)}],bypassEmptyTsReplacement:false})",
      'db.runCommand({"insert":"t","documents":[{"t":<server timestamp at execution>}],"bypassEmptyTsReplacement":false})',
    ],
    [
      "db.runCommand({update:'t',updates:[{q:{},u:{t:Timestamp(0,0)},upsert:true}],bypassEmptyTsReplacement:true})",
      'db.runCommand({"update":"t","updates":[{"q":{},"u":{"t":{"$timestamp":{"t":0,"i":0}}},"upsert":true}],"bypassEmptyTsReplacement":true})',
    ],
    [
      "db.runCommand({findAndModify:'t',query:{},update:{t:Timestamp(0,0)},bypassEmptyTsReplacement:true})",
      'db.runCommand({"findAndModify":"t","query":{},"update":{"t":{"$timestamp":{"t":0,"i":0}}},"bypassEmptyTsReplacement":true})',
    ],
    // MongoDB 8's bulkWrite inserts and replaces as insert and update do.
    [
      "db.adminCommand({bulkWrite:1,ops:[{insert:0,document:{_id:Timestamp(0,0),t:Timestamp(0,0),n:{t:Timestamp(0,0)}}},{update:0,filter:{},updateMods:{t:Timestamp(0,0)},upsert:true},{update:0,filter:{},updateMods:{$set:{t:Timestamp(0,0)}}},{update:0,filter:{},updateMods:[{$set:{t:{$literal:Timestamp(0,0)}}}]}],nsInfo:[{ns:'d.t'}]})",
      'db.getSiblingDB("admin").runCommand({"bulkWrite":1,"ops":[{"insert":0,"document":{"_id":{"$timestamp":{"t":0,"i":0}},"t":<server timestamp at execution>,"n":{"t":{"$timestamp":{"t":0,"i":0}}}}},{"update":0,"filter":{},"updateMods":{"t":<server timestamp at execution>},"upsert":true},{"update":0,"filter":{},"updateMods":{"$set":{"t":{"$timestamp":{"t":0,"i":0}}}}},{"update":0,"filter":{},"updateMods":[{"$set":{"t":{"$literal":{"$timestamp":{"t":0,"i":0}}}}}]}],"nsInfo":[{"ns":"d.t"}]})',
    ],
    [
      "db.adminCommand({bulkWrite:1,ops:[{insert:0,document:{t:Timestamp(0,0)}},{update:0,filter:{},updateMods:{t:Timestamp(0,0)}}],nsInfo:[{ns:'d.t'}],bypassEmptyTsReplacement:true})",
      'db.getSiblingDB("admin").runCommand({"bulkWrite":1,"ops":[{"insert":0,"document":{"t":{"$timestamp":{"t":0,"i":0}}}},{"update":0,"filter":{},"updateMods":{"t":{"$timestamp":{"t":0,"i":0}}}}],"nsInfo":[{"ns":"d.t"}],"bypassEmptyTsReplacement":true})',
    ],
    // $out and $merge store documents a pipeline computes: whether an empty
    // timestamp is kept depends on the stage, its options and the server.
    [
      "db.t.aggregate([{$match:{k:Timestamp(0,0)}},{$addFields:{t:Timestamp(0,0)}},{$out:'o'}])",
      'db.t.aggregate([{"$match":{"k":<Timestamp(0, 0) or server timestamp, depending on stage and server>}},{"$addFields":{"t":<Timestamp(0, 0) or server timestamp, depending on stage and server>}},{"$out":"o"}])',
    ],
    [
      "db.runCommand({aggregate:'t',pipeline:[{$addFields:{t:Timestamp(0,0)}},{$merge:{into:'o',whenMatched:'replace'}}],cursor:{}})",
      'db.runCommand({"aggregate":"t","pipeline":[{"$addFields":{"t":<Timestamp(0, 0) or server timestamp, depending on stage and server>}},{"$merge":{"into":"o","whenMatched":"replace"}}],"cursor":{}})',
    ],
    [
      "db.t.aggregate([{$addFields:{t:Timestamp(0,0)}}])",
      'db.t.aggregate([{"$addFields":{"t":{"$timestamp":{"t":0,"i":0}}}}])',
    ],
  ])("shows where the server sets an empty timestamp: %s", (statement, shown) => {
    expect(items(statement)).toEqual([shown]);
  });

  it("never rounds a number and tells the stored number types apart", () => {
    expect(
      items(
        "db.t.insertOne({i:NumberInt(4),n:4,d:Double(4),f:2.5,big:3000000000,l:NumberLong(4),m:Double(-0),x:NumberDecimal('4')})",
      ),
    ).toEqual([
      'db.t.insertOne({"i":4,"n":4,"d":{"$numberDouble":"4.0"},"f":2.5,"big":{"$numberDouble":"3000000000.0"},"l":{"$numberLong":"4"},"m":{"$numberDouble":"-0.0"},"x":{"$numberDecimal":"4"}})',
    ]);
  });
});

describe("MongoDB typed values for MCP (QA w2-mongodb)", () => {
  const typed = (value: unknown) => JSON.stringify(toMongoTypedJson(value));
  const bytes = Buffer.from([0x00, 0xff]);

  it.each([
    [
      "int64, Decimal128 and a string",
      [Long.fromNumber(4), Decimal128.fromString("4"), "4"],
    ],
    ["int32, double, int64", [new Int32(4), new Double(4), Long.fromNumber(4)]],
    ["-0 and +0", [new Double(-0), new Double(0), new Int32(0)]],
    [
      "binary subtypes and their hex text",
      [new Binary(bytes, 0), new Binary(bytes, 2), "0x00ff"],
    ],
    ["MinKey and its text", [new MinKey(), "MinKey()", new MaxKey()]],
    ["a regex and its text", [new BSONRegExp("abc", "i"), "/abc/i"]],
    [
      "an ObjectId and its hex",
      [new ObjectId("00112233445566778899aabb"), "00112233445566778899aabb"],
    ],
    [
      "a date and its text",
      [
        new Date("2024-01-01T00:00:00Z"),
        "2024-01-01 00:00:00",
        "2024-01-01T00:00:00Z",
      ],
    ],
    ["code and its text", [new Code("return 1;"), "return 1;"]],
    [
      "documents that look like typed values and the typed values",
      [
        { $numberLong: "5" },
        Long.fromNumber(5),
        { $binary: { base64: "AP8=", subType: "02" } },
        new Binary(bytes, 2),
        { $minKey: 1 },
        new MinKey(),
        { $literal: { $minKey: 1 } },
      ],
    ],
    [
      "DBRefs with different extra fields",
      [
        new DBRef("t", new ObjectId("00112233445566778899aabb"), "db", {
          extra: "first",
        }),
        new DBRef("t", new ObjectId("00112233445566778899aabb"), "db", {
          extra: "second",
        }),
        new DBRef("t", new ObjectId("00112233445566778899aabb"), "db"),
      ],
    ],
    ["a document and its JSON text", [{ a: 1 }, '{"a":1}']],
    ["an empty timestamp and 0", [new Timestamp({ t: 0, i: 0 }), 0, Long.ZERO]],
  ])("never shows %s alike", (_name, values) => {
    const shown = values.map(typed);
    expect(new Set(shown).size, shown.join(" | ")).toBe(values.length);
  });

  it("keeps the type of every value at every depth, as Extended JSON v2", () => {
    expect(
      toMongoTypedJson({
        l: Long.fromString("9007199254740993"),
        d: Decimal128.fromString("4"),
        b: new Binary(bytes, 2),
        i: new Int32(4),
        f: new Double(4),
        g: new Double(2.5),
        r: new BSONRegExp("abc", "i"),
        s: "4",
        dt: new Date("2024-01-01T00:00:00Z"),
        c: new Code("return x;", { x: Long.fromNumber(2), f: new Double(2) }),
        o: new ObjectId("00112233445566778899aabb"),
        k: new MinKey(),
        n: [new Double(Number.NaN), new Double(-0), null, true],
        ref: new DBRef("t", new ObjectId("00112233445566778899aabb"), "db", {
          extra: Long.fromNumber(1),
        }),
        ts: new Timestamp({ t: 5, i: 1 }),
      }),
    ).toEqual({
      l: { $numberLong: "9007199254740993" },
      d: { $numberDecimal: "4" },
      b: { $binary: { base64: "AP8=", subType: "02" } },
      i: 4,
      f: { $numberDouble: "4.0" },
      g: 2.5,
      r: { $regularExpression: { pattern: "abc", options: "i" } },
      s: "4",
      dt: { $date: "2024-01-01T00:00:00Z" },
      c: {
        $code: "return x;",
        $scope: { x: { $numberLong: "2" }, f: { $numberDouble: "2.0" } },
      },
      o: { $oid: "00112233445566778899aabb" },
      k: { $minKey: 1 },
      n: [{ $numberDouble: "NaN" }, { $numberDouble: "-0.0" }, null, true],
      ref: {
        $ref: "t",
        $id: { $oid: "00112233445566778899aabb" },
        $db: "db",
        extra: { $numberLong: "1" },
      },
      ts: { $timestamp: { t: 5, i: 1 } },
    });
  });
});

describe("MongoDB write outcomes (QA w2-mongodb)", () => {
  let server: Awaited<ReturnType<typeof startMongoWireFixture>>;
  let driver: MongoDBDriver;

  beforeAll(async () => {
    server = await startMongoWireFixture((command: Document) => {
      if (command.listCollections) {
        return {
          ok: 1,
          cursor: { id: Long.ZERO, ns: `${command.$db}.$cmd`, firstBatch: [] },
        };
      }
      if (command.update === "dup") {
        // The first update matched a document it left as it was; the
        // second hit a unique index.
        return {
          ok: 1,
          n: 1,
          nModified: 0,
          writeErrors: [
            {
              index: 1,
              code: 11000,
              errmsg:
                'E11000 duplicate key error collection: db.dup index: k_1 dup key: { k: "used" }',
            },
          ],
        };
      }
      if (command.insert) return { ok: 1, n: command.documents.length };
      if (command.findAndModify) {
        return {
          ok: 1,
          lastErrorObject: { n: 1, updatedExisting: true },
          value: { _id: 1, flag: true },
        };
      }
      return { ok: 0, errmsg: "Unexpected command in MongoDB test fixture" };
    });
    driver = new MongoDBDriver({
      id: "mongo-mcp-fidelity",
      name: "MongoDB MCP fidelity",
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

  it("reports a raw update that changed nothing before its write error as failed", async () => {
    const result = await driver.query(
      "db.runCommand({update:'dup',updates:[{q:{_id:0},u:{$set:{k:'used'}}},{q:{_id:2},u:{$set:{k:'used'}}}],ordered:false})",
      undefined,
      { omitRawWriteDiagnostics: true },
    );
    expect(result.writeReport).toMatchObject({
      status: "failed",
      counts: { n: 1, nModified: 0, writeErrors: 1 },
      itemErrors: [{ index: 1, code: 11000 }],
    });
  });

  it("leaves out the count of a script with a write it cannot count", async () => {
    const result = await driver.query(
      "db.fam.insertOne({_id:1,flag:false}); db.runCommand({findAndModify:'fam',query:{_id:1},update:{$set:{flag:true}},new:true})",
      undefined,
      { omitRawWriteDiagnostics: true },
    );
    expect(result.error).toBeUndefined();
    expect(result.affectedRows).toBeUndefined();
  });

  it("still counts a script whose writes all report a count", async () => {
    const result = await driver.query(
      "db.fam.insertOne({_id:1}); db.fam.insertOne({_id:2})",
      undefined,
      { omitRawWriteDiagnostics: true },
    );
    expect(result.affectedRows).toBe(2);
  });
});
