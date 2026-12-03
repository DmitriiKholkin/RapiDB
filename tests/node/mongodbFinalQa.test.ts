import {
  BSON,
  Code,
  type Document,
  Int32,
  Long,
  ObjectId,
  Timestamp,
} from "mongodb";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  MongoDBDriver,
  parseMongoQueryOperations,
} from "../../src/extension/dbDrivers/mongodb";
import {
  iterateMongoTableCursor,
  readMongoExportCursor,
} from "../../src/extension/dbDrivers/mongodbExportBson";
import { toMongoTypedJson } from "../../src/extension/dbDrivers/mongodbTypedJson";
import { colKey } from "../../src/extension/dbDrivers/types";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

// Final QA findings on MongoDB (typed Extended JSON, the write review and
// run_query's read check).

// Decodes BSON documents as the MCP readers do: raw bytes, then the export
// decoder, which records what the SDK's values cannot carry.
async function decode(...documents: Uint8Array[]): Promise<Document[]> {
  const cursor = {
    map: (fn: (value: Document) => Document) => ({
      toArray: async () =>
        documents.map((bytes) => fn(bytes as unknown as Document)),
    }),
  };
  return readMongoExportCursor(cursor as never);
}

// A BSON date beyond ±8.64e15 ms: serialize an int64 and retype its element.
function withDateElement(document: Document, name: string): Uint8Array {
  const bytes = Buffer.from(BSON.serialize(document));
  const element = Buffer.concat([
    Buffer.from([0x12]),
    Buffer.from(name),
    Buffer.from([0]),
  ]);
  const at = bytes.indexOf(element);
  if (at < 0) throw new Error(`No int64 element ${name}`);
  bytes[at] = 0x09;
  return bytes;
}

const typed = (value: unknown) => JSON.stringify(toMongoTypedJson(value));

describe("MongoDB typed values: Code with scope (finding 3)", () => {
  it("returns a code scope's extreme date exactly, unlike a string of the same JSON text", async () => {
    const [scoped, text] = await decode(
      withDateElement(
        {
          _id: "dateScope",
          v: new Code("return n", {
            n: Long.fromString("9223372036854775807"),
          }),
        },
        "n",
      ),
      BSON.serialize({
        _id: "dateScopeText",
        v: '{"code":"return n","scope":{"n":null}}',
      }),
    );
    expect(typed(scoped?.v)).toBe(
      '{"$code":"return n","$scope":{"n":{"$date":{"$numberLong":"9223372036854775807"}}}}',
    );
    expect(typed(text?.v)).toBe(
      JSON.stringify('{"code":"return n","scope":{"n":null}}'),
    );
  });

  it("reaches an extreme date in an array and a document inside the scope", async () => {
    const bytes = withDateElement(
      {
        v: new Code("f", {
          list: [Long.fromString("-9223372036854775808")],
          doc: { d: Long.fromString("8640000000000001") },
        }),
      },
      "d",
    );
    // The array element is named "0".
    const element = Buffer.concat([
      Buffer.from([0x12]),
      Buffer.from("0"),
      Buffer.from([0]),
    ]);
    bytes[Buffer.from(bytes).indexOf(element)] = 0x09;
    const [document] = await decode(bytes);
    expect(toMongoTypedJson(document?.v)).toEqual({
      $code: "f",
      $scope: {
        list: [{ $date: { $numberLong: "-9223372036854775808" } }],
        doc: { d: { $date: { $numberLong: "8640000000000001" } } },
      },
    });
  });
});

describe("MongoDB typed values: DBRefs as stored (finding 4)", () => {
  const id = new ObjectId("507f1f77bcf86cd799439011");
  const oid = { $oid: "507f1f77bcf86cd799439011" };
  const stored = async (v: Document) =>
    toMongoTypedJson((await decode(BSON.serialize({ v })))[0]?.v);

  it("keeps a dotted $ref without $db apart from a $ref with $db", async () => {
    const dotted = await stored({ $ref: "db.coll", $id: id });
    const split = await stored({ $ref: "coll", $id: id, $db: "db" });
    expect(dotted).toEqual({ $ref: "db.coll", $id: oid });
    expect(split).toEqual({ $ref: "coll", $id: oid, $db: "db" });
    expect(JSON.stringify(dotted)).not.toBe(JSON.stringify(split));
  });

  it("returns a document with $id before $ref as a plain document in its order", async () => {
    const reversed = await stored({ $id: id, $ref: "coll", $db: "db" });
    expect(JSON.stringify(reversed)).toBe(
      JSON.stringify({ $literal: { $id: oid, $ref: "coll", $db: "db" } }),
    );
    expect(
      JSON.stringify(await stored({ $ref: "coll", $id: id, $db: "db" })),
    ).not.toBe(JSON.stringify(reversed));
  });

  it.each([
    ["the largest", "9223372036854775807"],
    ["the smallest", "-9223372036854775808"],
  ])("returns %s date stored as a DBRef's $id exactly, on both read paths", async (_label, ms) => {
    const bytes = withDateElement(
      { _id: 1, v: { $ref: "coll", $id: Long.fromString(ms), $db: "db" } },
      "$id",
    );
    const expected = {
      $ref: "coll",
      $id: { $date: { $numberLong: ms } },
      $db: "db",
    };
    // run_query's cursor reader
    const [found] = await decode(bytes);
    expect(toMongoTypedJson(found?.v)).toEqual(expected);
    // read_table's cursor reader
    const read: Document[] = [];
    for await (const { document } of iterateMongoTableCursor(
      (async function* () {
        yield bytes as unknown as Document;
      })(),
      () => undefined,
    )) {
      read.push(document);
    }
    expect(toMongoTypedJson(read[0]?.v)).toEqual(expected);
  });

  it("keeps a dotted $ref with its own $db, and extra fields in place", async () => {
    expect(await stored({ $ref: "a.b", $id: id, $db: "x" })).toEqual({
      $ref: "a.b",
      $id: oid,
      $db: "x",
    });
    expect(
      JSON.stringify(
        await stored({ $ref: "c", $id: new Int32(1), extra: 1, $db: "d" }),
      ),
    ).toBe(
      JSON.stringify({
        $literal: { $ref: "c", $id: 1, extra: 1, $db: "d" },
      }),
    );
    expect(
      JSON.stringify(
        await stored({ $ref: "c", $id: new Int32(1), $db: "d", extra: 1 }),
      ),
    ).toBe(JSON.stringify({ $ref: "c", $id: 1, $db: "d", extra: 1 }));
  });
});

describe("MongoDB write review: a field named _bsontype (finding 6)", () => {
  it("still shows the server's timestamp in a document with a _bsontype field", () => {
    // BSON writes a null _bsontype as a field; any other value it refuses.
    expect(
      parseNonSqlWrite(
        "mongodb",
        "db.c.insertOne({_id:9,_bsontype:null,t:Timestamp(0,0)})",
      )?.operations.items,
    ).toEqual([
      'db.c.insertOne({"_id":9,"_bsontype":null,"t":<server timestamp at execution>})',
    ]);
  });

  it.each([
    "db.c.insertOne({_id:9,_bsontype:'Long',v:1})",
    "db.c.insertOne({_id:9,_bsontype:'Timestamp',t:Timestamp(0,0)})",
    "db.c.insertOne({_id:9,_bsontype:1})",
    "db.c.insertMany([{_id:1},{_id:2,a:{_bsontype:'x'}}])",
    "db.c.updateOne({_id:1},{$set:{a:[{_bsontype:'Long'}]}})",
    "db.runCommand({insert:'c',documents:[{_bsontype:'Long'}]})",
  ])("refuses %s before the review, as the driver's BSON cannot send it", (statement) => {
    // What the driver would send: its BSON refuses it before any request.
    const [operation] = parseMongoQueryOperations(statement);
    expect(() =>
      BSON.serialize({ args: operation?.args, chain: operation?.chainOps }),
    ).toThrow(
      statement.includes(":1}") ? BSON.BSONError : BSON.BSONVersionError,
    );
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(/_bsontype/);
  });

  it("matches the driver, which refuses such a document without sending it", async () => {
    const inserts: Document[] = [];
    const server = await startMongoWireFixture((command) => {
      if (command.insert) inserts.push(command);
      return command.listCollections
        ? { ok: 1, cursor: { id: Long.ZERO, ns: "db.$cmd", firstBatch: [] } }
        : { ok: 1, n: 1 };
    });
    const driver = new MongoDBDriver({
      id: "mongo-bsontype",
      name: "MongoDB _bsontype",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
    });
    try {
      await driver.connect();
      await expect(
        driver.query("db.c.insertOne({_id:9,_bsontype:'Long',v:1})"),
      ).rejects.toThrow(BSON.BSONVersionError);
      expect(inserts).toEqual([]);
    } finally {
      await driver.disconnect();
      await server.close();
    }
  });

  it("does not take a user document with _bsontype for a BSON value", () => {
    expect(typed({ _bsontype: "Long", t: new Timestamp({ t: 0, i: 0 }) })).toBe(
      '{"_bsontype":"Long","t":{"$timestamp":{"t":0,"i":0}}}',
    );
  });
});

describe("MongoDB index metadata and read commands (findings 5 and 8)", () => {
  let server: Awaited<ReturnType<typeof startMongoWireFixture>>;
  let driver: MongoDBDriver;
  const commands: Document[] = [];
  const batch = (
    command: Document,
    firstBatch: Document[],
    id = Long.ZERO,
  ) => ({
    ok: 1,
    cursor: {
      id,
      ns: `${command.$db}.${command.find ?? command.aggregate ?? command.listIndexes ?? "$cmd"}`,
      firstBatch,
    },
  });

  beforeAll(async () => {
    server = await startMongoWireFixture((command) => {
      commands.push(command);
      if (command.listCollections) return batch(command, []);
      if (command.listIndexes) {
        return batch(command, [
          { v: 2, key: { _id: 1 }, name: "_id_" },
          {
            v: 2,
            key: { expires: 1 },
            name: "partial_ttl",
            expireAfterSeconds: 3600,
            sparse: true,
            collation: { locale: "en", strength: 2 },
            partialFilterExpression: {
              active: true,
              lng: { $gte: Long.fromString("9007199254740993") },
            },
          },
        ]);
      }
      if (command.ping) return { ok: 1 };
      if (command.find === "c") {
        return batch(command, [{ _id: 1, key: "a" }], Long.fromNumber(77));
      }
      if (command.killCursors) return { ok: 1, cursorsKilled: [77] };
      return { ok: 0, errmsg: "Unexpected command in MongoDB test fixture" };
    });
    driver = new MongoDBDriver({
      id: "mongo-final-qa",
      name: "MongoDB final QA",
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

  it("gives a partial index predicate exactly, and the TTL and other index options", async () => {
    const indexes = await driver.getIndexes("db", "db", "c");
    expect(indexes[1]).toEqual({
      name: "partial_ttl",
      columns: ["expires"],
      unique: false,
      primary: false,
      partial: true,
      predicate:
        '{"active":true,"lng":{"$gte":{"$numberLong":"9007199254740993"}}}',
      options: {
        expireAfterSeconds: 3600,
        sparse: true,
        collation: { locale: "en", strength: 2 },
      },
    });
    expect(indexes[0]).not.toHaveProperty("options");
  });

  it.each([
    "db.runCommand({ping:1})",
    "db.runCommand({buildInfo:1})",
    "db.runCommand({find:'c',filter:{key:'a'}})",
    "db.runCommand({aggregate:'c',pipeline:[{$match:{}}],cursor:{}})",
    "db.runCommand({count:'c',query:{}})",
    "db.runCommand({distinct:'c',key:'k'})",
    "db.runCommand({listIndexes:'c'})",
    "db.runCommand({listCollections:1})",
    "db.runCommand({collStats:'c'})",
    "db.runCommand({dbStats:1})",
    "db.adminCommand({ping:1})",
  ])("takes the read command %s as a read", (query) => {
    expect(driver.getCapabilities().readOnlyQueryGuard?.(query)).toEqual({
      allowed: true,
    });
  });

  it.each([
    "db.runCommand({insert:'c',documents:[{}]})",
    "db.runCommand({aggregate:'c',pipeline:[{$out:'x'}],cursor:{}})",
    "db.runCommand({aggregate:'c',pipeline:[{$facet:{a:[{$merge:'x'}]}}],cursor:{}})",
    "db.runCommand({aggregate:'c',cursor:{}})",
    "db.runCommand({find:'c',startTransaction:true,autocommit:false,txnNumber:1})",
    "db.runCommand({findAndModify:'c',query:{},remove:true})",
    "db.runCommand({drop:'c'})",
    "db.runCommand({eval:'1'})",
    "db.runCommand('ping')",
    "db.runCommand({ping:1}); db.c.insertOne({})",
    // Its reply names the replica set's hosts.
    "db.runCommand({hello:1})",
    "db.adminCommand({hello:1})",
  ])("refuses %s as a write", (query) => {
    expect(driver.getCapabilities().readOnlyQueryGuard?.(query)).toMatchObject({
      allowed: false,
    });
  });

  it("runs a read command on a read-only query and closes a cursor it leaves open", async () => {
    const ping = await driver.query("db.runCommand({ping:1})", undefined, {
      readOnly: true,
    });
    expect(ping.error).toBeUndefined();
    expect(ping.rows[0]?.[colKey(ping.columns.indexOf("ok"))]).toBe(1);
    commands.length = 0;
    const found = await driver.query(
      "db.runCommand({find:'c',filter:{key:'a'}})",
      undefined,
      { readOnly: true },
    );
    expect(found.error).toBeUndefined();
    expect(commands.map((command) => Object.keys(command)[0])).toEqual([
      "find",
      "killCursors",
    ]);
    expect(commands[1]).toMatchObject({ killCursors: "c" });
    // The SDK's cursor sends killCursors in the session that owns it.
    expect(commands[1].lsid).toEqual(commands[0].lsid);
    expect(found.rows).toHaveLength(1);
    expect(found.columns).toEqual(["ok", "cursor"]);
  });
});

describe("MongoDB read command cursor cleanup", () => {
  it.each([
    { label: "without a deadline", deadline: false },
    { label: "within a tool deadline", deadline: true },
  ])("does not wait on a stalled killCursors $label", async ({ deadline }) => {
    const commands: string[] = [];
    const server = await startMongoWireFixture((command) => {
      commands.push(Object.keys(command)[0]);
      if (command.listCollections) {
        return {
          ok: 1,
          cursor: { id: Long.ZERO, ns: "db.$cmd", firstBatch: [] },
        };
      }
      if (command.find === "c") {
        return {
          ok: 1,
          cursor: {
            id: Long.fromNumber(77),
            ns: "db.c",
            firstBatch: [{ _id: 1 }],
          },
        };
      }
      return undefined; // killCursors never answers.
    });
    const driver = new MongoDBDriver({
      id: "mongo-cursor-cleanup",
      name: "MongoDB cursor cleanup",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
    });
    try {
      await driver.connect();
      const startedAt = Date.now();
      const found = await driver.query("db.runCommand({find:'c'})", undefined, {
        readOnly: true,
        ...(deadline ? { deadline: Date.now() + 30_000 } : {}),
      });
      expect(Date.now() - startedAt).toBeLessThan(3_000);
      expect(found.error).toBeUndefined();
      expect(found.rows).toHaveLength(1);
      expect(commands).toContain("killCursors");
    } finally {
      await driver.disconnect().catch(() => undefined);
      await server.close();
    }
  }, 10_000);
});
