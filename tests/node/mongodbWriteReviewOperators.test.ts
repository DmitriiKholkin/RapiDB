import { BSON, type Document, Long } from "mongodb";
import { describe, expect, it } from "vitest";
import {
  MongoDBDriver,
  parseMongoQueryOperations,
} from "../../src/extension/dbDrivers/mongodb";
import { MONGO_TYPED_VALUE_KEYS } from "../../src/extension/dbDrivers/mongodbTypedJson";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

// The MongoDB write review ("Operations as interpreted by RapiDB") shows
// operators as written: a $literal of the statement is the one the driver
// sends. Only a document an Extended JSON reader would take for a typed
// value is marked, with <document …>, which no MongoDB text uses.

const items = (statement: string) =>
  parseNonSqlWrite("mongodb", statement)?.operations.items;

const MARK = "\u0000document";
// The review's wrappers: $literal and $regex are MongoDB operators there.
const WRAPPER_KEYS = new Set(
  [...MONGO_TYPED_VALUE_KEYS].filter(
    (key) => key !== "$literal" && key !== "$regex",
  ),
);

// <document {…}> as {MARK: {…}}, outside JSON strings.
function unmark(text: string): string {
  let out = "";
  let inString = false;
  const open: number[] = [];
  let depth = 0;
  for (let index = 0; index < text.length; index++) {
    const character = text[index] as string;
    if (inString) {
      out += character;
      if (character === "\\") out += text[++index];
      else if (character === '"') inString = false;
      continue;
    }
    if (character === '"') inString = true;
    if (text.startsWith("<document ", index)) {
      out += `{${JSON.stringify(MARK)}:`;
      open.push(depth);
      index += "<document ".length - 1;
      continue;
    }
    if (character === "{" || character === "[") depth++;
    if (character === "}" || character === "]") depth--;
    if (character === ">" && open.at(-1) === depth) {
      open.pop();
      out += "}";
      continue;
    }
    out += character;
  }
  return out;
}

// A value of the review text as the BSON value it stands for.
function revive(node: unknown): unknown {
  if (Array.isArray(node)) return node.map(revive);
  if (node === null || typeof node !== "object") return node;
  const record = node as Record<string, unknown>;
  const keys = Object.keys(record);
  if (keys.length === 1 && keys[0] === MARK) {
    const document = record[MARK] as Record<string, unknown>;
    return Object.fromEntries(
      Object.entries(document).map(([key, value]) => [key, revive(value)]),
    );
  }
  if (keys.some((key) => WRAPPER_KEYS.has(key))) {
    return BSON.EJSON.deserialize(record, { relaxed: false });
  }
  return Object.fromEntries(
    Object.entries(record).map(([key, value]) => [key, revive(value)]),
  );
}

function reviewedArgs(item: string): unknown[] {
  const match =
    /^db(?:\.getSiblingDB\("[^"]*"\))?(?:\.\w+)?\.\w+\((.*)\)$/s.exec(item);
  if (!match) throw new Error(`Unexpected review item: ${item}`);
  return revive(JSON.parse(`[${unmark(match[1] as string)}]`)) as unknown[];
}

const bytes = (args: readonly unknown[]) =>
  Buffer.from(BSON.serialize({ args }));

describe("MongoDB write review shows operators as written", () => {
  it.each([
    [
      "an update pipeline's $literal",
      'db.c.updateOne({_id:1}, [{$set: {status: {$literal: "closed"}}}])',
      'db.c.updateOne({"_id":1}, [{"$set":{"status":{"$literal":"closed"}}}])',
    ],
    [
      "a $literal of an empty timestamp in a pipeline",
      "db.c.updateOne({_id:1}, [{$set: {t: {$literal: Timestamp(0,0)}}}])",
      'db.c.updateOne({"_id":1}, [{"$set":{"t":{"$literal":{"$timestamp":{"t":0,"i":0}}}}}])',
    ],
    [
      "a $literal document with a wrapper key",
      'db.c.updateOne({_id:1}, [{$set: {v: {$literal: {$numberLong: "5"}}}}])',
      'db.c.updateOne({"_id":1}, [{"$set":{"v":{"$literal":<document {"$numberLong":"5"}>}}}])',
    ],
    [
      "a document with $regex or $literal keys inside a $literal",
      'db.c.updateOne({_id:1}, [{$set: {v: {$literal: {$regex: "x", w: {$literal: 1}}}}}])',
      'db.c.updateOne({"_id":1}, [{"$set":{"v":{"$literal":<document {"$regex":"x","w":<document {"$literal":1}>}>}}}])',
    ],
    [
      "query operators in a filter, $regex included",
      'db.c.deleteMany({name: {$regex: "^a", $options: "i"}, n: {$in: [1, 2]}, $expr: {$eq: ["$a", {$literal: "$b"}]}})',
      'db.c.deleteMany({"name":{"$regex":"^a","$options":"i"},"n":{"$in":[1,2]},"$expr":{"$eq":["$a",{"$literal":"$b"}]}})',
    ],
    [
      "update operators",
      "db.c.updateMany({name: {$regex: 'x'}}, {$set: {a: NumberLong(5)}, $inc: {n: 1}, $push: {l: {$each: [1], $slice: -2}}})",
      'db.c.updateMany({"name":{"$regex":"x"}}, {"$set":{"a":{"$numberLong":"5"}},"$inc":{"n":1},"$push":{"l":{"$each":[1],"$slice":-2}}})',
    ],
    [
      "a $match and a $literal in an aggregate pipeline",
      'db.c.aggregate([{$match: {a: {$regex: "x"}}}, {$project: {v: {$literal: {$date: 1}}, w: {$literal: "$x"}}}, {$out: "o"}])',
      'db.c.aggregate([{"$match":{"a":{"$regex":"x"}}},{"$project":{"v":{"$literal":<document {"$date":1}>},"w":{"$literal":"$x"}}},{"$out":"o"}])',
    ],
    [
      "an inserted document with keys a wrapper or an operator uses",
      "db.c.insertOne({a: {$minKey: 1}, b: MinKey(), c: {$literal: 1}, d: {$regex: 'x'}, e: {$set: 1}})",
      'db.c.insertOne({"a":<document {"$minKey":1}>,"b":{"$minKey":1},"c":<document {"$literal":1}>,"d":<document {"$regex":"x"}>,"e":{"$set":1}})',
    ],
    [
      "documents of insertMany",
      "db.c.insertMany([{a: {$literal: 'x'}}, {b: [{$regex: 'y'}]}])",
      'db.c.insertMany([{"a":<document {"$literal":"x"}>},{"b":[<document {"$regex":"y"}>]}])',
    ],
    [
      "a raw update: filter, replacement, pipeline and arrayFilters",
      "db.runCommand({update: 'c', updates: [{q: {a: {$regex: 'x'}}, u: {r: {$literal: 1}}}, {q: {}, u: [{$set: {s: {$literal: 'closed'}}}]}, {q: {}, u: {$set: {'l.$[e].v': 1}}, arrayFilters: [{'e.v': {$regex: 'y'}}]}]})",
      'db.runCommand({"update":"c","updates":[{"q":{"a":{"$regex":"x"}},"u":{"r":<document {"$literal":1}>}},{"q":{},"u":[{"$set":{"s":{"$literal":"closed"}}}]},{"q":{},"u":{"$set":{"l.$[e].v":1}},"arrayFilters":[{"e.v":{"$regex":"y"}}]}]})',
    ],
    [
      "a raw insert",
      "db.runCommand({insert: 'c', documents: [{a: {$regex: 'x'}, b: {$oid: 'x'}}]})",
      'db.runCommand({"insert":"c","documents":[{"a":<document {"$regex":"x"}>,"b":<document {"$oid":"x"}>}]})',
    ],
    [
      "a raw findAndModify with a replacement and with a pipeline",
      "db.runCommand({findAndModify: 'c', query: {a: {$regex: 'x'}}, update: {r: {$literal: 1}}})",
      'db.runCommand({"findAndModify":"c","query":{"a":{"$regex":"x"}},"update":{"r":<document {"$literal":1}>}})',
    ],
    [
      "a raw findAndModify with a pipeline",
      "db.runCommand({findAndModify: 'c', query: {}, update: [{$set: {s: {$literal: 'closed'}}}]})",
      'db.runCommand({"findAndModify":"c","query":{},"update":[{"$set":{"s":{"$literal":"closed"}}}]})',
    ],
    [
      "MongoDB 8's bulkWrite",
      "db.adminCommand({bulkWrite: 1, ops: [{insert: 0, document: {a: {$literal: 1}}}, {update: 0, filter: {a: {$regex: 'x'}}, updateMods: [{$set: {s: {$literal: 'closed'}}}]}, {update: 0, filter: {}, updateMods: {r: {$regex: 'y'}}}, {delete: 0, filter: {a: {$regex: 'z'}}}], nsInfo: [{ns: 'd.c'}]})",
      'db.getSiblingDB("admin").runCommand({"bulkWrite":1,"ops":[{"insert":0,"document":{"a":<document {"$literal":1}>}},{"update":0,"filter":{"a":{"$regex":"x"}},"updateMods":[{"$set":{"s":{"$literal":"closed"}}}]},{"update":0,"filter":{},"updateMods":{"r":<document {"$regex":"y"}>}},{"delete":0,"filter":{"a":{"$regex":"z"}}}],"nsInfo":[{"ns":"d.c"}]})',
    ],
    // Values of classic update operators are data: MongoDB 7 stores
    // {$regex: "a"} under $set as a document with a field named $regex.
    [
      "documents with $regex or $literal keys set by update operators",
      'db.c.updateOne({_id: 1}, {$set: {x: {$regex: "a"}, y: {$literal: 1}}, $setOnInsert: {s: {n: {$regex: "b"}}}, $max: {m: [{$literal: 2}]}, $unset: {u: {$regex: "c"}}})',
      'db.c.updateOne({"_id":1}, {"$set":{"x":<document {"$regex":"a"}>,"y":<document {"$literal":1}>},"$setOnInsert":{"s":{"n":<document {"$regex":"b"}>}},"$max":{"m":[<document {"$literal":2}>]},"$unset":{"u":<document {"$regex":"c"}>}})',
    ],
    [
      "values $push and $addToSet add, with and without modifiers",
      'db.c.updateMany({}, {$push: {l: {$regex: "a"}, k: {$slice: 5, $each: [{$regex: "b"}]}}, $addToSet: {m: {x: 1, $each: [{$literal: 1}]}, n: {$each: [{$literal: 2}]}}})',
      'db.c.updateMany({}, {"$push":{"l":<document {"$regex":"a"}>,"k":{"$slice":5,"$each":[<document {"$regex":"b"}>]}},"$addToSet":{"m":{"x":1,"$each":[<document {"$literal":1}>]},"n":{"$each":[<document {"$literal":2}>]}}})',
    ],
    [
      "a $pull condition and the values of $pullAll",
      'db.c.updateOne({_id: 1}, {$pull: {l: {$regex: "^a"}}, $pullAll: {k: [{$literal: 1}]}})',
      'db.c.updateOne({"_id":1}, {"$pull":{"l":{"$regex":"^a"}},"$pullAll":{"k":[<document {"$literal":1}>]}})',
    ],
    [
      "update operators of a raw update",
      "db.runCommand({update: 'c', updates: [{q: {a: {$regex: 'x'}}, u: {$set: {r: {$regex: 'y'}}}}]})",
      'db.runCommand({"update":"c","updates":[{"q":{"a":{"$regex":"x"}},"u":{"$set":{"r":<document {"$regex":"y"}>}}}]})',
    ],
    [
      "update operators of a raw findAndModify",
      "db.runCommand({findAndModify: 'c', query: {a: {$regex: 'x'}}, update: {$push: {l: {$literal: 1}}}})",
      'db.runCommand({"findAndModify":"c","query":{"a":{"$regex":"x"}},"update":{"$push":{"l":<document {"$literal":1}>}}})',
    ],
    [
      "update operators of MongoDB 8's bulkWrite",
      "db.adminCommand({bulkWrite: 1, ops: [{update: 0, filter: {a: {$regex: 'x'}}, updateMods: {$set: {r: {$literal: 1}}}}], nsInfo: [{ns: 'd.c'}]})",
      'db.getSiblingDB("admin").runCommand({"bulkWrite":1,"ops":[{"update":0,"filter":{"a":{"$regex":"x"}},"updateMods":{"$set":{"r":<document {"$literal":1}>}}}],"nsInfo":[{"ns":"d.c"}]})',
    ],
    [
      "a raw aggregate",
      "db.runCommand({aggregate: 'c', pipeline: [{$match: {a: {$regex: 'x'}}}, {$set: {s: {$literal: 'closed'}}}, {$merge: {into: 'o'}}], cursor: {}})",
      'db.runCommand({"aggregate":"c","pipeline":[{"$match":{"a":{"$regex":"x"}}},{"$set":{"s":{"$literal":"closed"}}},{"$merge":{"into":"o"}}],"cursor":{}})',
    ],
  ])("%s", (_label, statement, shown) => {
    const reviewed = items(statement);
    expect(reviewed).toEqual([shown]);
    // Read back, the review is the BSON the driver is given to send.
    const [operation] = parseMongoQueryOperations(statement);
    expect(operation).toBeDefined();
    expect(bytes(reviewedArgs(reviewed?.[0] as string))).toEqual(
      bytes(operation?.args ?? []),
    );
  });

  it("never shows a document like the typed value it could be taken for", () => {
    const shown = items(
      "db.c.insertOne({a: {$numberLong: '5'}, b: NumberLong(5), c: {$date: 0}, d: new Date(0)})",
    )?.[0];
    expect(shown).toBe(
      'db.c.insertOne({"a":<document {"$numberLong":"5"}>,"b":{"$numberLong":"5"},"c":<document {"$date":0}>,"d":{"$date":"1970-01-01T00:00:00Z"}})',
    );
  });
});

describe("MongoDB write review refuses what BSON would send differently", () => {
  it.each([
    ["an array", 'db.c.insertOne({a: Code("var x = 1", [1, 2])})'],
    ["a date", 'db.c.insertOne({a: Code("var x = 1", new Date(0))})'],
    ["an ObjectId", 'db.c.insertOne({a: Code("x", ObjectId())})'],
    ["a regex", 'db.c.insertOne({a: Code("x", /y/)})'],
    // Neither a scope nor sent: the review would show code without one.
    ["a string", 'db.c.insertOne({a: Code("return n", "n")})'],
    ["a number", 'db.c.insertOne({a: Code("return n", 5)})'],
    ["a boolean", 'db.c.insertOne({a: Code("return n", true)})'],
    ["false", 'db.c.insertOne({a: Code("return n", false)})'],
    ["an empty string", 'db.c.insertOne({a: Code("return n", "")})'],
    ["a long", 'db.c.insertOne({a: Code("return n", NumberLong(1))})'],
  ])("refuses a Code scope that is %s before review", (_label, statement) => {
    const refusal = /Code scope must be a document.*Nothing was sent/s;
    // The parser query() uses refuses it, so the Query Editor does too.
    expect(() => parseMongoQueryOperations(statement)).toThrow(refusal);
    expect(() => items(statement)).toThrow(refusal);
  });

  it.each([
    ['Code("var x = 1", {y: 2})', '{"$code":"var x = 1","$scope":{"y":2}}'],
    ['Code("var x = 1", {})', '{"$code":"var x = 1","$scope":{}}'],
    ['Code("var x = 1")', '{"$code":"var x = 1"}'],
    ['Code("var x = 1", undefined)', '{"$code":"var x = 1"}'],
  ])("keeps %s", (code, shown) => {
    expect(items(`db.c.insertOne({a: ${code}})`)).toEqual([
      `db.c.insertOne({"a":${shown}})`,
    ]);
  });

  it.each([
    ["a string", 'db.c.insertOne({a: "x\\uD800"})', "D800"],
    ["a field name", 'db.c.insertOne({"\\uD800": 11, "\\uFFFD": 22})', "D800"],
    ["a nested field name", 'db.c.insertOne({a: [{"\\uDC00": 1}]})', "DC00"],
    ["a symbol", 'db.c.insertOne({a: BSONSymbol("\\uD800")})', "D800"],
    [
      "a regex pattern",
      'db.c.insertOne({a: BSONRegExp("\\uD800", "i")})',
      "D800",
    ],
    ["code", 'db.c.insertOne({a: Code("\\uD800")})', "D800"],
    ["a code scope", 'db.c.insertOne({a: Code("x", {"\\uD800": 1})})', "D800"],
    ["a DBRef collection", 'db.c.insertOne({a: DBRef("\\uD800", 1)})', "D800"],
    ["a filter", 'db.c.deleteMany({a: "\\uDBFF"})', "DBFF"],
    ["an update", 'db.c.updateOne({_id: 1}, {$set: {a: "\\uD800"}})', "D800"],
    [
      "a pipeline",
      'db.c.aggregate([{$match: {a: "\\uD800"}}, {$out: "o"}])',
      "D800",
    ],
    [
      "a collection name",
      'db.getCollection("\\uD800").insertOne({a: 1})',
      "D800",
    ],
    [
      "a database name",
      'db.getSiblingDB("\\uDC00").c.insertOne({a: 1})',
      "DC00",
    ],
  ])("refuses a lone surrogate in %s, which BSON sends as U+FFFD", (_label, statement, code) => {
    expect(() => items(statement)).toThrow(
      new RegExp(
        `U\\+${code}.*written as an escape.*U\\+FFFD.*Nothing ran`,
        "s",
      ),
    );
  });

  it("keeps characters written as surrogate pairs", () => {
    expect(
      items('db.c.insertOne({"\\uD83D\\uDE00": "\\uD83D\\uDE00"})'),
    ).toEqual(['db.c.insertOne({"😀":"😀"})']);
  });
});

describe("MongoDB raw update reply with a write error", () => {
  const writeError = {
    index: 1,
    code: 11000,
    errmsg: "E11000 duplicate key error",
  };

  async function report(
    reply: Document,
    statement = "db.runCommand({update: 'c', updates: [{q: {_id: 1}, u: {$set: {k: 'a'}}}, {q: {_id: 2}, u: {$set: {k: 'a'}}}], ordered: false})",
  ) {
    const server = await startMongoWireFixture((command) =>
      command.listCollections
        ? { ok: 1, cursor: { id: Long.ZERO, ns: "db.$cmd", firstBatch: [] } }
        : reply,
    );
    const driver = new MongoDBDriver({
      id: "mongo-raw-update-reply",
      name: "MongoDB raw update reply",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
    });
    try {
      await driver.connect();
      return await driver.query(statement, undefined, {
        omitRawWriteDiagnostics: true,
      });
    } finally {
      await driver.disconnect().catch(() => undefined);
      await server.close();
    }
  }

  it.each([
    // n counts the documents matched, changed or not.
    ["only n", { n: 1 }, "unknown"],
    ["n and nModified 0", { n: 1, nModified: 0 }, "failed"],
    ["n and nModified 1", { n: 1, nModified: 1 }, "partial"],
    [
      "an upsert without nModified",
      { n: 1, upserted: [{ index: 0, _id: 1 }] },
      "partial",
    ],
  ])("reports %s by its changes", async (_label, counts, status) => {
    const result = await report({
      ok: 1,
      ...counts,
      writeErrors: [writeError],
    });
    expect(result.writeReport?.status).toBe(status);
    expect(result.writeReport?.counts).toMatchObject({ writeErrors: 1 });
  });

  it.each([
    [
      "insert",
      "db.runCommand({insert: 'c', documents: [{_id: 1}, {_id: 1}], ordered: false})",
    ],
    [
      "delete",
      "db.runCommand({delete: 'c', deletes: [{q: {_id: 1}, limit: 1}, {q: {_id: 2}, limit: 1}], ordered: false})",
    ],
  ])("takes n of a raw %s for what it wrote", async (_label, statement) => {
    const changed = await report(
      { ok: 1, n: 1, writeErrors: [writeError] },
      statement,
    );
    expect(changed.writeReport?.status).toBe("partial");
    const unchanged = await report(
      { ok: 1, n: 0, writeErrors: [writeError] },
      statement,
    );
    expect(unchanged.writeReport?.status).toBe("failed");
  });
});
