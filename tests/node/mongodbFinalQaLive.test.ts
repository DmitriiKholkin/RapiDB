import { randomUUID } from "node:crypto";
import { Code, Long, MongoClient, ObjectId } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../src/extension/connectionManagerModels";
import { type McpStack, startMcpStack } from "../db/shared/mcpStack";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

/**
 * Final QA findings on MongoDB through MCP, with the server of the compose
 * stack (RAPIDB_LIVE_NOSQL=1), in a database of this run's own.
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `fq_mongo_${randomUUID().replaceAll("-", "")}`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;
const connection: StoredConnectionConfig = {
  id: "live-mongodb-final-qa",
  name: "Live MongoDB final QA",
  type: "mongodb",
  connectionUri: uri,
  database,
  directConnection: true,
  mcpAccess: "readOnly",
};
const OID = new ObjectId("507f1f77bcf86cd799439011");

// The BSON serializer writes Long.fromNumber(getTime()): 2^63 saturates at
// the largest int64, a date no JavaScript Date can hold.
class LargestDate extends Date {
  override getTime(): number {
    return 2 ** 63;
  }
}
class SmallestDate extends Date {
  override getTime(): number {
    return -(2 ** 63);
  }
}

liveDescribe("MongoDB final QA through MCP", () => {
  let stack: McpStack;
  let native: MongoClient;
  const db = () => native.db(database);
  const values = async (table: string) => {
    const reply = await stack.call("read_table", {
      connectionId: connection.id,
      database,
      schema: database,
      table,
      sort: { column: "_id", direction: "asc" },
    });
    expect(reply.isError, reply.text).toBe(false);
    const columns = (reply.data.columns as Array<{ name: string }>).map(
      (column) => column.name,
    );
    return Object.fromEntries(
      (reply.data.rows as unknown[][]).map((row) => [
        row[columns.indexOf("_id")],
        row[columns.indexOf("v")],
      ]),
    );
  };

  beforeAll(async () => {
    native = new MongoClient(uri);
    await native.connect();
    await db()
      .collection("scopes")
      .insertMany([
        { _id: "dateScope", v: new Code("return n", { n: new LargestDate() }) },
        { _id: "dateScopeText", v: '{"code":"return n","scope":{"n":null}}' },
      ] as never[]);
    await db()
      .collection("refs")
      .insertMany([
        { _id: "dbref", v: { $ref: "coll", $id: OID, $db: "db" } },
        { _id: "dotted", v: { $ref: "db.coll", $id: OID } },
        { _id: "reversed", v: { $id: OID, $ref: "coll", $db: "db" } },
      ] as never[]);
    await db()
      .collection("scopeRefs")
      .insertMany([
        { _id: "dotted", v: new Code("a", { $id: OID, $ref: "db.coll" }) },
        {
          _id: "split",
          v: new Code("a", { $ref: "coll", $id: OID, $db: "db" }),
        },
        {
          _id: "date",
          v: new Code("a", { $ref: "c", $id: new LargestDate() }),
        },
      ] as never[]);
    await db()
      .collection("dateRefs")
      .insertMany([
        { _id: "max", v: { $ref: "coll", $id: new LargestDate() } },
        { _id: "min", v: { $ref: "coll", $id: new SmallestDate() } },
      ] as never[]);
    await db()
      .collection("indexed")
      .insertMany([
        { _id: 1, key: "a" },
        { _id: 2, key: "b" },
        { _id: 3, key: "c" },
      ] as never[]);
    await db()
      .collection("indexed")
      .createIndex(
        { expires: 1 },
        {
          name: "partial_ttl",
          expireAfterSeconds: 3600,
          partialFilterExpression: {
            active: true,
            lng: { $gte: Long.fromString("9007199254740993") },
          },
        },
      );
    stack = await startMcpStack([connection]);
  });

  afterAll(async () => {
    await stack?.dispose();
    await native
      ?.db(database)
      .dropDatabase()
      .catch(() => undefined);
    await native?.close().catch(() => undefined);
  });

  it("returns a code scope's extreme date exactly, apart from a string of the same JSON text (finding 3)", async () => {
    expect(await values("scopes")).toEqual({
      dateScope: {
        $code: "return n",
        $scope: { n: { $date: { $numberLong: "9223372036854775807" } } },
      },
      dateScopeText: '{"code":"return n","scope":{"n":null}}',
    });
  });

  it("returns each DBRef-like document as stored (finding 4)", async () => {
    const oid = { $oid: OID.toHexString() };
    const expected = {
      dbref: { $ref: "coll", $id: oid, $db: "db" },
      dotted: { $ref: "db.coll", $id: oid },
      reversed: { $literal: { $id: oid, $ref: "coll", $db: "db" } },
    };
    const read = await values("refs");
    expect(read).toEqual(expected);
    expect(JSON.stringify(read.reversed)).toBe(
      JSON.stringify(expected.reversed),
    );
    const found = await stack.call("run_query", {
      connectionId: connection.id,
      query: "db.refs.find({}).sort({_id:1})",
    });
    expect(found.isError, found.text).toBe(false);
    expect((found.data.rows as unknown[][]).map((row) => row[1])).toEqual(
      Object.values(expected),
    );
  });

  it("returns extreme dates stored as a DBRef's $id exactly, in read_table and run_query", async () => {
    const ref = (ms: string) => ({
      $ref: "coll",
      $id: { $date: { $numberLong: ms } },
    });
    const expected = {
      max: ref("9223372036854775807"),
      min: ref("-9223372036854775808"),
    };
    expect(await values("dateRefs")).toEqual(expected);
    const found = await stack.call("run_query", {
      connectionId: connection.id,
      query: "db.dateRefs.find({}).sort({_id:1})",
    });
    expect(found.isError, found.text).toBe(false);
    expect((found.data.rows as unknown[][]).map((row) => row[1])).toEqual(
      Object.values(expected),
    );
  });

  it("describes a partial TTL index with its exact predicate and expireAfterSeconds (finding 5)", async () => {
    const reply = await stack.call("describe_table", {
      connectionId: connection.id,
      database,
      schema: database,
      table: "indexed",
    });
    expect(reply.isError, reply.text).toBe(false);
    expect(
      (reply.data.indexes as Array<{ name: string }>).find(
        (index) => index.name === "partial_ttl",
      ),
    ).toEqual({
      name: "partial_ttl",
      columns: ["expires"],
      unique: false,
      primary: false,
      partial: true,
      predicate:
        '{"active":true,"lng":{"$gte":{"$numberLong":"9007199254740993"}}}',
      options: { expireAfterSeconds: 3600 },
    });
  });

  it("runs read-only commands in run_query and closes a cursor they leave open (finding 8)", async () => {
    const ping = await stack.call("run_query", {
      connectionId: connection.id,
      query: "db.runCommand({ping:1})",
    });
    expect(ping.isError, ping.text).toBe(false);
    expect(ping.data.columns).toEqual(["ok"]);

    const found = await stack.call("run_query", {
      connectionId: connection.id,
      query:
        "db.runCommand({find:'indexed',filter:{},sort:{_id:1},batchSize:1})",
    });
    expect(found.isError, found.text).toBe(false);
    const columns = found.data.columns as string[];
    const cursor = (found.data.rows as unknown[][])[0]?.[
      columns.indexOf("cursor")
    ] as { id: { $numberLong: string }; firstBatch: unknown[] };
    expect(cursor.firstBatch).toEqual([{ _id: 1, key: "a" }]);
    expect(cursor.id.$numberLong).not.toBe("0");
    const idle = await native
      .db("admin")
      .aggregate([
        { $currentOp: { idleCursors: true, allUsers: true } },
        {
          $match: {
            type: "idleCursor",
            "cursor.cursorId": Long.fromString(cursor.id.$numberLong),
          },
        },
      ])
      .toArray();
    expect(idle).toEqual([]);

    for (const statement of [
      "db.runCommand({insert:'indexed',documents:[{_id:9}]})",
      "db.runCommand({aggregate:'indexed',pipeline:[{$out:'copied'}],cursor:{}})",
    ]) {
      const refused = await stack.call("run_query", {
        connectionId: connection.id,
        query: statement,
      });
      expect(refused.isError, statement).toBe(true);
    }
    expect(await db().collection("indexed").countDocuments()).toBe(3);
    expect(await db().listCollections({ name: "copied" }).toArray()).toEqual(
      [],
    );
  });

  it("returns a code scope that reads as a DBRef as stored (review 2, finding 4)", async () => {
    const oid = { $oid: OID.toHexString() };
    const expected = {
      date: {
        $code: "a",
        $scope: {
          $ref: "c",
          $id: { $date: { $numberLong: "9223372036854775807" } },
        },
      },
      dotted: {
        $code: "a",
        $scope: { $literal: { $id: oid, $ref: "db.coll" } },
      },
      split: { $code: "a", $scope: { $ref: "coll", $id: oid, $db: "db" } },
    };
    const read = await values("scopeRefs");
    expect(JSON.stringify(read)).toBe(JSON.stringify(expected));
    const found = await stack.call("run_query", {
      connectionId: connection.id,
      query: "db.scopeRefs.find({}).sort({_id:1})",
    });
    expect(found.isError, found.text).toBe(false);
    expect(
      JSON.stringify((found.data.rows as unknown[][]).map((row) => row[1])),
    ).toBe(JSON.stringify(Object.values(expected)));
  });

  it("closes the cursor of a read-only aggregate with explain: false (review 2, finding 3)", async () => {
    const found = await stack.call("run_query", {
      connectionId: connection.id,
      query:
        "db.runCommand({aggregate:'indexed',pipeline:[{$sort:{_id:1}}],cursor:{batchSize:1},explain:false})",
    });
    expect(found.isError, found.text).toBe(false);
    const columns = found.data.columns as string[];
    const cursor = (found.data.rows as unknown[][])[0]?.[
      columns.indexOf("cursor")
    ] as { id: { $numberLong: string }; firstBatch: unknown[] };
    expect(cursor.firstBatch).toEqual([{ _id: 1, key: "a" }]);
    expect(cursor.id.$numberLong).not.toBe("0");
    const idle = await native
      .db("admin")
      .aggregate([
        { $currentOp: { idleCursors: true, allUsers: true } },
        {
          $match: {
            type: "idleCursor",
            "cursor.cursorId": Long.fromString(cursor.id.$numberLong),
          },
        },
      ])
      .toArray();
    expect(idle).toEqual([]);
  });

  it("refuses a filter with undefined, which the driver may send as null or leave out (review 2, finding 1)", async () => {
    const refused = await stack.call("run_query", {
      connectionId: connection.id,
      query: "db.indexed.find({key: undefined})",
    });
    expect(refused.isError).toBe(true);
    expect(refused.text).toMatch(/undefined/);
  });
});
