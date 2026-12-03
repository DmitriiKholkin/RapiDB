import { randomUUID } from "node:crypto";
import { type Document, MongoClient } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { parseMongoQueryOperations } from "../../src/extension/dbDrivers/mongodb";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";

/**
 * The write review marks a document with a $regex or $literal key as data
 * (<document …>) where an update operator stores it as written, and shows
 * it as an operator where the server reads it as one: checked against the
 * server of the compose stack (RAPIDB_LIVE_NOSQL=1).
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `rapidb_update_operands_${randomUUID().replaceAll("-", "")}`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;

liveDescribe("MongoDB review of update operator operands (live)", () => {
  let native: MongoClient;

  beforeAll(async () => {
    native = new MongoClient(uri);
    await native.connect();
  });

  afterAll(async () => {
    await native?.db(database).dropDatabase();
    await native?.close();
  });

  async function apply(statement: string): Promise<Document | null> {
    const [operation] = parseMongoQueryOperations(statement);
    const collection = native
      .db(database)
      .collection<{ _id: number } & Document>("c");
    await collection.deleteMany({});
    await collection.insertOne({ _id: 1, l: ["ab", "b"] });
    const [filter, update] = operation?.args as [Document, Document];
    await collection.updateOne(filter, update);
    return collection.findOne({ _id: 1 });
  }

  it.each([
    [
      'db.c.updateOne({_id: 1}, {$set: {x: {$regex: "a"}, y: {$literal: 1}}})',
      { x: { $regex: "a" }, y: { $literal: 1 } },
      ['"x":<document {"$regex":"a"}>', '"y":<document {"$literal":1}>'],
    ],
    [
      'db.c.updateOne({_id: 1}, {$push: {l: {$regex: "a"}}, $addToSet: {m: {x: 1, $each: [1]}}})',
      { l: ["ab", "b", { $regex: "a" }], m: [{ x: 1, $each: [1] }] },
      ['"l":<document {"$regex":"a"}>', '"m":{"x":1,"$each":[1]}'],
    ],
    [
      "db.c.updateOne({_id: 1}, {$push: {l: {$slice: 5, $each: [{$literal: 2}]}}})",
      { l: ["ab", "b", { $literal: 2 }] },
      ['"l":{"$slice":5,"$each":[<document {"$literal":2}>]}'],
    ],
    [
      // $pull reads {$regex: "^a"} as a condition: "ab" is removed.
      'db.c.updateOne({_id: 1}, {$pull: {l: {$regex: "^a"}}})',
      { l: ["b"] },
      ['"l":{"$regex":"^a"}'],
    ],
  ])("%s", async (statement, stored, shown) => {
    const item = parseNonSqlWrite("mongodb", statement)?.operations.items[0];
    for (const part of shown) expect(item).toContain(part);
    expect(await apply(statement)).toMatchObject(stored);
  });
});
