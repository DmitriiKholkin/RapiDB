import { randomUUID } from "node:crypto";
import {
  Binary,
  BSONRegExp,
  Code,
  DBRef,
  Decimal128,
  Double,
  Int32,
  Long,
  MinKey,
  MongoClient,
  ObjectId,
} from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  type McpWriteConfirmationRequest,
  setMcpWriteConfirmation,
} from "../../src/extension/mcp/mcpWriteConfirmation";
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
 * MongoDB values through MCP, with the server of the compose stack
 * (RAPIDB_LIVE_NOSQL=1): two different stored values never read the same
 * (QA w2-mongodb).
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `w2m_typed_${randomUUID().replaceAll("-", "")}`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;
const connection: StoredConnectionConfig = {
  id: "live-mongodb-typed",
  name: "Live MongoDB typed",
  type: "mongodb",
  connectionUri: uri,
  database,
  directConnection: true,
  mcpAccess: "readWrite",
};
const BYTES = Buffer.from([0x00, 0xff]);
const OID = new ObjectId("00112233445566778899aabb");

// Each value as MCP returns it, by _id.
const EXPECTED: Record<string, unknown> = {
  "01": { $numberLong: "4" },
  "02": "4",
  "03": { $numberDecimal: "4" },
  "04": { $numberDouble: "-0.0" },
  "05": { $numberDouble: "0.0" },
  "06": { $binary: { base64: "AP8=", subType: "00" } },
  "07": { $binary: { base64: "AP8=", subType: "02" } },
  "08": { $minKey: 1 },
  "09": "MinKey()",
  "10": { $regularExpression: { pattern: "abc", options: "i" } },
  "11": "/abc/i",
  "12": 4,
  "13": { $numberDouble: "4.0" },
  "14": 2.5,
  "15": { $oid: "00112233445566778899aabb" },
  "16": "00112233445566778899aabb",
  "17": { $date: "2024-01-01T00:00:00Z" },
  "18": "2024-01-01 00:00:00",
  "19": { $literal: { $numberLong: "5" } },
  "20": { a: 1 },
  "21": '{"a":1}',
  "22": {
    $ref: "target",
    $id: { $oid: "00112233445566778899aabb" },
    $db: "other",
    extra: "first",
  },
  "23": {
    $ref: "target",
    $id: { $oid: "00112233445566778899aabb" },
    $db: "other",
    extra: "second",
  },
  "24": {
    l: { $numberLong: "4" },
    i: 4,
    f: { $numberDouble: "4.0" },
    c: { $code: "return x;", $scope: { x: { $numberLong: "2" } } },
    s: "4",
  },
  "25": [{ $numberLong: "4" }, "4", 4],
};

liveDescribe(
  "MongoDB values through MCP keep their type (QA w2-mongodb)",
  () => {
    let stack: McpStack;
    let native: MongoClient;
    const asked: McpWriteConfirmationRequest[] = [];

    const valuesOf = (reply: { data: Record<string, unknown> }) => {
      const columns = (
        reply.data.columns as Array<string | { name: string }>
      ).map((column) => (typeof column === "string" ? column : column.name));
      const id = columns.indexOf("_id");
      const v = columns.indexOf("v");
      return Object.fromEntries(
        (reply.data.rows as unknown[][]).map((row) => [row[id], row[v]]),
      );
    };

    beforeAll(async () => {
      native = new MongoClient(uri);
      await native.connect();
      const values: unknown[] = [
        Long.fromNumber(4),
        "4",
        Decimal128.fromString("4"),
        new Double(-0),
        new Double(0),
        new Binary(BYTES, 0),
        new Binary(BYTES, 2),
        new MinKey(),
        "MinKey()",
        new BSONRegExp("abc", "i"),
        "/abc/i",
        new Int32(4),
        new Double(4),
        new Double(2.5),
        OID,
        "00112233445566778899aabb",
        new Date("2024-01-01T00:00:00Z"),
        "2024-01-01 00:00:00",
        { $numberLong: "5" },
        { a: 1 },
        '{"a":1}',
        new DBRef("target", OID, "other", { extra: "first" }),
        new DBRef("target", OID, "other", { extra: "second" }),
        {
          l: Long.fromNumber(4),
          i: new Int32(4),
          f: new Double(4),
          c: new Code("return x;", { x: Long.fromNumber(2) }),
          s: "4",
        },
        [Long.fromNumber(4), "4", new Int32(4)],
      ];
      await native
        .db(database)
        .collection("values")
        .insertMany(
          values.map((v, index) => ({
            _id: String(index + 1).padStart(2, "0"),
            v,
          })) as never[],
        );
      stack = await startMcpStack([connection]);
      setMcpWriteConfirmation(async (request) => {
        asked.push(request);
        return true;
      });
    });

    afterAll(async () => {
      setMcpWriteConfirmation(undefined);
      await stack?.dispose();
      await native
        ?.db(database)
        .dropDatabase()
        .catch(() => undefined);
      await native?.close().catch(() => undefined);
    });

    it("returns every value of read_table with its type", async () => {
      const reply = await stack.call("read_table", {
        connectionId: connection.id,
        database,
        schema: database,
        table: "values",
        pageSize: 50,
      });
      expect(reply.isError, reply.text).toBe(false);
      expect(valuesOf(reply)).toEqual(EXPECTED);
    });

    it.each([
      ["find", "db.values.find({}).sort({_id:1})"],
      ["aggregate", "db.values.aggregate([{$sort:{_id:1}}])"],
    ])("returns every value of a %s with its type", async (_name, query) => {
      const reply = await stack.call("run_query", {
        connectionId: connection.id,
        query,
      });
      expect(reply.isError, reply.text).toBe(false);
      expect(valuesOf(reply)).toEqual(EXPECTED);
    });

    it("tells a computed document that looks like a typed value from the typed value", async () => {
      const reply = await stack.call("run_query", {
        connectionId: connection.id,
        query:
          "db.values.aggregate([{$limit:1},{$project:{_id:0,a:{$literal:[NumberLong('5'),{$numberLong:'5'},BinData(2,'AP8='),{$binary:{base64:'AP8=',subType:'02'}}]}}}])",
      });
      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data.rows).toEqual([
        [
          [
            { $numberLong: "5" },
            { $literal: { $numberLong: "5" } },
            { $binary: { base64: "AP8=", subType: "02" } },
            { $literal: { $binary: { base64: "AP8=", subType: "02" } } },
          ],
        ],
      ]);
    });

    it("answers an update that changed nothing before its write error as failed", async () => {
      await native
        .db(database)
        .collection("dup")
        .insertMany([
          { _id: 0, k: "used" },
          { _id: 2, k: "taken" },
        ] as never[]);
      await native
        .db(database)
        .collection("dup")
        .createIndex({ k: 1 }, { unique: true });

      const reply = await stack.call("execute_write", {
        connectionId: connection.id,
        statement:
          "db.runCommand({update:'dup',updates:[{q:{_id:0},u:{$set:{k:'used'}}},{q:{_id:2},u:{$set:{k:'used'}}}],ordered:false})",
        reason: "QA w2-mongodb raw-noop",
      });

      expect(reply.isError).toBe(true);
      expect(reply.data).toMatchObject({
        outcome: "failed",
        counts: { n: 1, nModified: 0, writeErrors: 1 },
        itemErrors: [{ index: 1, code: 11000 }],
      });
      expect(reply.data.error).toMatch(/nothing of it took effect/);
    });

    it.each([
      // MongoDB 7+ answers ok for a collection that does not exist.
      ["a missing collection", "drop_missing", false, "failed"],
      ["an existing collection", "drop_existing", true, "partial"],
    ])("answers a drop of %s before a rejected insert by what the drop did", async (_label, name, exists, outcome) => {
      if (exists) {
        await native
          .db(database)
          .collection(name)
          .insertOne({ _id: 1 } as never);
      }
      await native
        .db(database)
        .collection("drop_then_dup")
        .updateOne({ _id: 0 } as never, { $set: { k: 1 } }, { upsert: true });

      const reply = await stack.call("execute_write", {
        connectionId: connection.id,
        statement: `db.${name}.drop(); db.drop_then_dup.insertOne({_id:0})`,
        reason: "drop then duplicate",
      });

      expect(reply.isError).toBe(true);
      expect(reply.data.outcome, reply.text).toBe(outcome);
      const collections = await native
        .db(database)
        .listCollections({ name })
        .toArray();
      expect(collections).toEqual([]);
    });

    it("leaves out affectedRows of a script whose findAndModify has no count, and says why", async () => {
      const reply = await stack.call("execute_write", {
        connectionId: connection.id,
        statement:
          "db.fam.insertOne({_id:1,flag:false}); db.runCommand({findAndModify:'fam',query:{_id:1},update:{$set:{flag:true}},new:true})",
        reason: "QA w2-mongodb find-modify-count",
      });

      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data.outcome).toBe("applied");
      expect(reply.data).not.toHaveProperty("affectedRows");
      expect(reply.data.notes).toEqual([
        expect.stringMatching(
          /^affectedRows is left out: MongoDB reported no document count/,
        ),
      ]);
      expect(
        await native
          .db(database)
          .collection("fam")
          .findOne({ _id: 1 } as never),
      ).toEqual({ _id: 1, flag: true });
    });
  },
);
