import { randomUUID } from "node:crypto";
import { Client as ElasticsearchClient } from "@elastic/elasticsearch";
import { MongoClient } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { logger } from "../../src/extension/utils/logger";

// A field named __proto__ is a plain key to MongoDB and Elasticsearch. The
// engines whose request objects reach the wire as written must store it as
// the write review shows it, and a filter on it must not widen to every
// document (RAPIDB_LIVE_NOSQL=1). DynamoDB's SDK drops it, so DynamoDB
// refuses it: see dynamodbRequestShape.test.ts.
const live = process.env.RAPIDB_LIVE_NOSQL === "1";
const id = randomUUID().replaceAll("-", "");
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

describe.runIf(live)("Field named __proto__ (live)", () => {
  beforeAll(() => {
    vi.spyOn(logger, "error").mockReturnValue(new Error("teardown"));
  });

  describe("MongoDB", () => {
    const uri =
      "mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/admin?authSource=admin&directConnection=true";
    const database = `rapidb_proto_${id}`;
    const admin = new MongoClient(uri);
    const driver = new MongoDBDriver({
      id: database,
      name: database,
      type: "mongodb",
      connectionUri: uri,
      database,
    });
    const collection = () => admin.db(database).collection("c");
    // Own keys of each stored document, __proto__ included.
    const stored = async () =>
      (
        await collection()
          .find({}, { sort: { _id: 1 } })
          .toArray()
      ).map((document) => JSON.parse(JSON.stringify(document)));

    beforeAll(async () => {
      await admin.connect();
      await driver.connect();
    });
    afterAll(async () => {
      await driver.disconnect();
      await admin.db(database).dropDatabase();
      await admin.close();
    });

    it("stores a computed __proto__ key as the review shows it", async () => {
      const text =
        'db.c.insertMany([{_id: 1, ["__proto__"]: {b: 2}}, {_id: 2, n: {["__proto__"]: 3}}])';
      expect(parseNonSqlWrite("mongodb", text)?.operations.items).toEqual([
        'db.c.insertMany([{"_id":1,"__proto__":{"b":2}},{"_id":2,"n":{"__proto__":3}}])',
      ]);
      await driver.query(text, undefined, { nativeWriteIntent: true });
      expect(await stored()).toEqual([
        JSON.parse('{"_id":1,"__proto__":{"b":2}}'),
        JSON.parse('{"_id":2,"n":{"__proto__":3}}'),
      ]);
    });

    it("updates and filters on __proto__ without widening", async () => {
      await driver.query(
        'db.c.updateMany({["__proto__"]: {b: 2}}, {$set: {["__proto__"]: 9}})',
        undefined,
        { nativeWriteIntent: true },
      );
      expect(await stored()).toEqual([
        JSON.parse('{"_id":1,"__proto__":9}'),
        JSON.parse('{"_id":2,"n":{"__proto__":3}}'),
      ]);
      await driver.query('db.c.deleteMany({["__proto__"]: 9})', undefined, {
        nativeWriteIntent: true,
      });
      expect(await stored()).toEqual([
        JSON.parse('{"_id":2,"n":{"__proto__":3}}'),
      ]);
      await driver.query(
        'db.c.aggregate([{$match: {_id: 2}}, {$project: {_id: 1, ["__proto__"]: "$n"}}, {$merge: {into: "m"}}])',
        undefined,
        { nativeWriteIntent: true },
      );
      const merged = await admin.db(database).collection("m").find().toArray();
      expect(JSON.parse(JSON.stringify(merged))).toEqual([
        JSON.parse('{"_id":2,"__proto__":{"__proto__":3}}'),
      ]);
    });
  });

  describe("Elasticsearch", () => {
    const node = "http://127.0.0.1:9200";
    const index = `rapidb-proto-${id}`;
    const client = new ElasticsearchClient({
      node,
      headers: {
        accept: "application/vnd.elasticsearch+json; compatible-with=8",
        "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
      },
    });
    const driver = new ElasticsearchDriver({
      id: "proto",
      name: "proto",
      type: "elasticsearch",
      endpoint: node,
    });
    // The stored _source as text, so an own __proto__ key stays visible.
    const source = async (docId: string) => {
      const response = await fetch(`${node}/${index}/_source/${docId}`);
      return JSON.parse(await response.text());
    };

    beforeAll(async () => {
      await client.indices.create({ index });
      await driver.connect();
    });
    afterAll(async () => {
      await driver.disconnect();
      await client.indices.delete({ index });
      await client.close();
    });

    it("stores and updates a __proto__ field as the review shows it", async () => {
      const put = `PUT /${index}/_doc/1?refresh=true\n{"a":1,"__proto__":{"b":2},"n":{"__proto__":3}}`;
      expect(parseNonSqlWrite("elasticsearch", put)?.operations.items).toEqual([
        `PUT /${index}/_doc/1?refresh=true\n${JSON.stringify(
          JSON.parse('{"a":1,"__proto__":{"b":2},"n":{"__proto__":3}}'),
          undefined,
          2,
        )}`,
      ]);
      await driver.query(put, undefined, { nativeWriteIntent: true });
      expect(await source("1")).toEqual(
        JSON.parse('{"a":1,"__proto__":{"b":2},"n":{"__proto__":3}}'),
      );
      await driver.query(
        `POST /${index}/_update/1?refresh=true\n{"doc":{"__proto__":{"c":4}}}`,
        undefined,
        { nativeWriteIntent: true },
      );
      expect(await source("1")).toEqual(
        JSON.parse('{"a":1,"__proto__":{"b":2,"c":4},"n":{"__proto__":3}}'),
      );
    });
  });
});
