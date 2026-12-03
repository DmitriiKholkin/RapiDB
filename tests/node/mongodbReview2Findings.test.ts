import { BSON, Code, type Document, Long, ObjectId } from "mongodb";
import { describe, expect, it } from "vitest";
import {
  MongoDBDriver,
  parseMongoQueryOperations,
} from "../../src/extension/dbDrivers/mongodb";
import {
  iterateMongoTableCursor,
  readMongoExportCursor,
} from "../../src/extension/dbDrivers/mongodbExportBson";
import { toMongoTypedJson } from "../../src/extension/dbDrivers/mongodbTypedJson";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

// Second code review of the MongoDB driver and its MCP write review.

async function withDriver<T>(
  respond: (command: Document) => Document | Uint8Array | undefined,
  uriOptions: string,
  run: (driver: MongoDBDriver) => Promise<T>,
): Promise<T> {
  const server = await startMongoWireFixture((command) =>
    command.listCollections
      ? { ok: 1, cursor: { id: Long.ZERO, ns: "db.$cmd", firstBatch: [] } }
      : respond(command),
  );
  const driver = new MongoDBDriver({
    id: "mongo-review2",
    name: "MongoDB review 2",
    type: "mongodb",
    mongoConnectionMode: "uri",
    connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true${uriOptions}`,
  });
  try {
    await driver.connect();
    return await run(driver);
  } finally {
    await driver.disconnect().catch(() => undefined);
    await server.close();
  }
}

describe("MongoDB undefined values (review 2, finding 1)", () => {
  it("is a value BSON writes as null or leaves out, by the ignoreUndefined option", () => {
    // Why the review cannot show it: the same parsed filter goes out as two
    // different filters, and the second matches every document.
    const filter = { status: undefined };
    expect(
      BSON.deserialize(BSON.serialize(filter, { ignoreUndefined: false })),
    ).toEqual({ status: null });
    expect(
      BSON.deserialize(BSON.serialize(filter, { ignoreUndefined: true })),
    ).toEqual({});
  });

  it.each([
    "db.c.deleteMany({status: undefined})",
    "db.c.deleteOne({a: 1, b: {$in: [1, undefined]}})",
    "db.c.updateMany({a: 1}, {$set: {b: undefined}})",
    "db.c.updateOne({a: undefined}, {$set: {b: 1}})",
    "db.c.insertOne({_id: 1, omitted: undefined})",
    "db.c.insertMany([{_id: 1}, {_id: 2, a: [undefined]}])",
    "db.c.aggregate([{$match: {a: undefined}}, {$out: 'x'}])",
    "db.c.insertOne({s: Code('return x;', {x: undefined})})",
    "db.runCommand({delete: 'c', deletes: [{q: {a: undefined}, limit: 0}]})",
    "db.runCommand({update: 'c', updates: [{q: {}, u: {$set: {a: 1}}, upsert: undefined}]})",
  ])("refuses %s before the write review", (statement) => {
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(
      /undefined.*null.*\$exists/s,
    );
  });

  it("still takes an argument that is undefined as one left out", () => {
    expect(() =>
      parseMongoQueryOperations("db.c.find({}, undefined)"),
    ).not.toThrow();
    // A missing filter of deleteMany was refused before, and still is.
    expect(() =>
      parseNonSqlWrite("mongodb", "db.c.deleteMany(undefined)"),
    ).toThrow();
  });

  it.each([
    "db.c.find({status: undefined})",
    "db.c.findOne({a: {$ne: undefined}})",
    "db.c.countDocuments({a: undefined})",
    "db.c.aggregate([{$match: {a: undefined}}])",
    "db.c.find({}).sort({a: undefined})",
    "db.runCommand({find: 'c', filter: {a: undefined}})",
  ])("refuses the read %s too, as it reads by a filter other than the one written", (statement) => {
    expect(() => parseMongoQueryOperations(statement)).toThrow(
      /undefined.*null.*\$exists/s,
    );
  });

  it.each([
    ["ignoreUndefined=true", "&ignoreUndefined=true"],
    ["ignoreUndefined=false", "&ignoreUndefined=false"],
    ["the default", ""],
  ])("sends nothing for an undefined filter field with %s", async (_label, uriOptions) => {
    const sent: Document[] = [];
    await withDriver(
      (command) => {
        sent.push(command);
        return command.find
          ? { ok: 1, cursor: { id: Long.ZERO, ns: "db.c", firstBatch: [] } }
          : { ok: 1, n: 3 };
      },
      uriOptions,
      async (driver) => {
        await expect(
          driver.query("db.c.deleteMany({status: undefined})"),
        ).rejects.toThrow(/undefined/);
        await expect(
          driver.query("db.c.find({status: undefined})", undefined, {
            readOnly: true,
          }),
        ).rejects.toThrow(/undefined/);
        // null is shown and sent as null with either option.
        const deleted = await driver.query("db.c.deleteMany({status: null})");
        expect(deleted.error).toBeUndefined();
      },
    );
    expect(sent.map((command) => Object.keys(command)[0])).toEqual(["delete"]);
    expect(sent[0]?.deletes).toEqual([{ q: { status: null }, limit: 0 }]);
  });
});

describe("MongoDB write outcome after a write error (review 2, finding 2)", () => {
  const validation = {
    index: 0,
    code: 121,
    errmsg: "Document failed validation",
  };

  it.each([
    [
      "updateMany",
      "db.c.updateMany({}, {$set: {a: 1}})",
      { ok: 1, n: 0, nModified: 0, writeErrors: [validation] },
    ],
    [
      "deleteMany",
      "db.c.deleteMany({a: 1})",
      { ok: 1, n: 0, writeErrors: [validation] },
    ],
  ])("reports %s stopped at its first candidate as unknown, not partial", async (_label, statement, reply) => {
    // The SDK throws only writeErrors[0], whose index is the request's.
    const result = await withDriver(
      () => reply,
      "",
      (driver) => driver.query(statement),
    );
    expect(result.writeReport).toMatchObject({
      status: "unknown",
      itemErrors: [{ index: 0, code: 121 }],
    });
    expect(result.affectedRowsUnknown).toBe(true);
    expect(result.affectedRows).toBeUndefined();
  });

  it.each([
    ["no change", { nModified: 0 }, "failed"],
    ["a change", { nModified: 2 }, "partial"],
  ])("uses counts a helper error carries: %s", async (_label, counts, status) => {
    const { MongoServerError } = await import("mongodb");
    const error = new MongoServerError({ ...validation, ...counts });
    const updateMany = async () => {
      throw error;
    };
    const driver = new MongoDBDriver({
      id: "mongo-review2-helper",
      name: "MongoDB review 2 helper",
      type: "mongodb",
    });
    Object.assign(driver, {
      connected: true,
      client: { db: () => ({ collection: () => ({ updateMany }) }) },
    });
    const result = await driver.query("db.c.updateMany({}, {$set: {a: 1}})");
    expect(result.writeReport?.status).toBe(status);
  });

  const bulkWrite =
    'db.adminCommand({bulkWrite: 1, ops: [{insert: 0, document: {_id: 1}}, {update: 0, filter: {}, updateMods: {$set: {a: 1}}, multi: true}], nsInfo: [{ns: "db.c"}]})';
  const bulkReply = (counts: Document) => ({
    ok: 1,
    nErrors: 1,
    ...counts,
    cursor: {
      id: Long.ZERO,
      ns: "admin.$cmd.bulkWrite",
      firstBatch: [{ ok: 0, idx: 0, code: 121, errmsg: "failed validation" }],
    },
  });
  const zero = {
    nInserted: 0,
    nMatched: 0,
    nModified: 0,
    nUpserted: 0,
    nDeleted: 0,
  };

  it.each([
    ["every change counter is 0", zero, "failed"],
    // Matched is not changed.
    ["only nMatched is above 0", { ...zero, nMatched: 3 }, "failed"],
    ["nInserted is 1", { ...zero, nInserted: 1 }, "partial"],
    ["nModified is 2", { ...zero, nModified: 2 }, "partial"],
    ["nUpserted is 1", { ...zero, nUpserted: 1 }, "partial"],
    ["nDeleted is 1", { ...zero, nDeleted: 1 }, "partial"],
    ["it has no counters", {}, "unknown"],
    ["a counter is missing", { nInserted: 0, nModified: 0 }, "unknown"],
  ])("reports a raw bulkWrite whose reply says %s", async (_label, counts, status) => {
    const result = await withDriver(
      (command) =>
        command.bulkWrite ? bulkReply(counts) : { ok: 0, errmsg: "no" },
      "",
      (driver) => driver.query(bulkWrite),
    );
    expect(result.writeReport?.status).toBe(status);
    expect(result.writeReport?.counts).toMatchObject({ writeErrors: 1 });
  });
});

describe("MongoDB read command cursor with explain off (review 2, finding 3)", () => {
  const run = async (statement: string) => {
    const sent: Document[] = [];
    const result = await withDriver(
      (command) => {
        sent.push(command);
        if (command.killCursors) return { ok: 1, cursorsKilled: [77] };
        if (command.explain === true) {
          return { ok: 1, queryPlanner: { winningPlan: {} } };
        }
        return {
          ok: 1,
          cursor: {
            id: Long.fromNumber(77),
            ns: "db.c",
            firstBatch: [{ _id: 1 }],
          },
        };
      },
      "",
      (driver) => driver.query(statement, undefined, { readOnly: true }),
    );
    return { result, sent };
  };

  it.each([
    "explain: false",
    "explain: 0",
    "explain: NumberInt(0)",
    "explain: null",
  ])("closes the cursor of a read-only aggregate with %s in its own session", async (explain) => {
    const { result, sent } = await run(
      `db.runCommand({aggregate: 'c', pipeline: [], cursor: {}, ${explain}})`,
    );
    expect(result.error).toBeUndefined();
    expect(sent.map((command) => Object.keys(command)[0])).toEqual([
      "aggregate",
      "killCursors",
    ]);
    expect(sent[1]?.lsid).toEqual(sent[0]?.lsid);
  });

  it("answers an explain, which opens no cursor, without killCursors", async () => {
    const { result, sent } = await run(
      "db.runCommand({aggregate: 'c', pipeline: [], cursor: {}, explain: true})",
    );
    expect(result.error).toBeUndefined();
    expect(result.columns).toContain("queryPlanner");
    expect(sent.map((command) => Object.keys(command)[0])).toEqual([
      "aggregate",
    ]);
  });
});

describe("MongoDB Code scope that reads as a DBRef (review 2, finding 4)", () => {
  const id = new ObjectId("507f1f77bcf86cd799439011");
  const oid = { $oid: "507f1f77bcf86cd799439011" };

  // Both MCP readers: run_query's export cursor and read_table's cursor.
  async function bothReaders(bytes: Uint8Array): Promise<unknown[]> {
    const cursor = {
      map: (fn: (value: Document) => Document) => ({
        toArray: async () => [fn(bytes as unknown as Document)],
      }),
    };
    const [found] = await readMongoExportCursor(cursor as never);
    const read: Document[] = [];
    for await (const { document } of iterateMongoTableCursor(
      (async function* () {
        yield Buffer.from(bytes) as unknown as Document;
      })(),
      () => undefined,
    )) {
      read.push(document);
    }
    return [found, read[0]].map((document) =>
      JSON.parse(JSON.stringify(toMongoTypedJson(document?.v))),
    );
  }

  it("keeps two different stored scopes apart, each in its stored order", async () => {
    const dotted = await bothReaders(
      BSON.serialize({
        v: new Code("return 1;", { $id: id, $ref: "db.coll" }),
      }),
    );
    const split = await bothReaders(
      BSON.serialize({
        v: new Code("return 1;", { $ref: "coll", $id: id, $db: "db" }),
      }),
    );
    for (const value of dotted) {
      expect(JSON.stringify(value)).toBe(
        JSON.stringify({
          $code: "return 1;",
          $scope: { $literal: { $id: oid, $ref: "db.coll" } },
        }),
      );
    }
    for (const value of split) {
      expect(JSON.stringify(value)).toBe(
        JSON.stringify({
          $code: "return 1;",
          $scope: { $ref: "coll", $id: oid, $db: "db" },
        }),
      );
    }
  });

  it("keeps a dotted $ref of a scope in an array and in a nested scope", async () => {
    const [inArray] = await bothReaders(
      BSON.serialize({
        v: [new Code("a", { $ref: "db.coll", $id: id })],
      }),
    );
    expect(inArray).toEqual([
      { $code: "a", $scope: { $ref: "db.coll", $id: oid } },
    ]);
    const [nested] = await bothReaders(
      BSON.serialize({
        v: new Code("a", { inner: [new Code("b", { $id: 1, $ref: "x.y" })] }),
      }),
    );
    expect(JSON.stringify(nested)).toBe(
      JSON.stringify({
        $code: "a",
        $scope: {
          inner: [
            { $code: "b", $scope: { $literal: { $id: 1, $ref: "x.y" } } },
          ],
        },
      }),
    );
  });

  it("returns the extreme date stored as a scope's $id exactly", async () => {
    const bytes = Buffer.from(
      BSON.serialize({
        v: new Code("a", { $ref: "c", $id: Long.MAX_VALUE }),
      }),
    );
    // Retype the int64 element $id as a date.
    const element = Buffer.concat([
      Buffer.from([0x12]),
      Buffer.from("$id"),
      Buffer.from([0]),
    ]);
    bytes[bytes.indexOf(element)] = 0x09;
    for (const value of await bothReaders(bytes)) {
      expect(value).toEqual({
        $code: "a",
        $scope: {
          $ref: "c",
          $id: { $date: { $numberLong: "9223372036854775807" } },
        },
      });
    }
  });
});
