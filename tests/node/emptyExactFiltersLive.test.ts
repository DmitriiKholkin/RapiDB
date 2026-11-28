import { randomUUID } from "node:crypto";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  PutItemCommand,
} from "@aws-sdk/client-dynamodb";
import { Client as ElasticsearchClient } from "@elastic/elasticsearch";
import { MongoClient } from "mongodb";
import { createClient } from "redis";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import type {
  DriverTablePageRequest,
  FilterExpression,
  IDBDriver,
} from "../../src/extension/dbDrivers/types";
import { logger } from "../../src/extension/utils/logger";

// MCP read_table sends an empty or all-space eq or neq on text as given. Each
// engine matches the empty or all-space text exactly where it can store it.
const live = process.env.RAPIDB_LIVE_NOSQL === "1";
const id = randomUUID().replaceAll("-", "");
const exact = [
  ["eq", ""],
  ["eq", "  "],
  ["neq", ""],
  ["neq", "  "],
] as const;

async function read(
  driver: IDBDriver,
  base: Omit<DriverTablePageRequest, "filters">,
  filter: FilterExpression,
  name: (row: Record<string, unknown>) => string,
): Promise<string[]> {
  const page = await driver.readTablePage?.({ ...base, filters: [filter] });
  return (page?.rows ?? []).map(name).sort();
}

describe.runIf(live)("Empty and all-space exact filters (live)", () => {
  beforeAll(() => {
    // Disconnecting logs the cancelled connection attempts.
    vi.spyOn(logger, "error").mockReturnValue(new Error("teardown"));
  });

  describe("MongoDB", () => {
    const uri =
      "mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/admin?authSource=admin&directConnection=true";
    const database = `rapidb_empty_${id}`;
    const admin = new MongoClient(uri);
    const driver = new MongoDBDriver({
      id: database,
      name: database,
      type: "mongodb",
      connectionUri: uri,
      database,
    });
    beforeAll(async () => {
      await admin.connect();
      await admin
        .db(database)
        .collection<{ _id: string; v?: unknown }>("text")
        .insertMany([
          { _id: "empty", v: "" },
          { _id: "spaces", v: "  " },
          { _id: "a", v: "a" },
          { _id: "null", v: null },
          { _id: "missing" },
        ]);
      await admin
        .db(database)
        .collection<{ _id: string; v: unknown }>("mixed")
        .insertMany([
          { _id: "spaces", v: "  " },
          { _id: "number", v: 7 },
        ]);
      await driver.connect();
    });
    afterAll(async () => {
      await driver.disconnect();
      await admin.db(database).dropDatabase();
      await admin.close();
    });
    const base = (table: string) => ({
      database,
      schema: database,
      table,
      page: 1,
      pageSize: 50,
      sort: null,
      skipCount: false,
      omitRowIdentity: true,
    });

    it.each(exact)("%s %j on a string field", async (operator, value) => {
      const ids = await read(
        driver,
        base("text"),
        { column: "v", operator, value },
        (row) => String(row._id),
      );
      const all = ["a", "empty", "missing", "null", "spaces"];
      const match = value === "" ? "empty" : "spaces";
      expect(ids).toEqual(
        operator === "eq" ? [match] : all.filter((name) => name !== match),
      );
    });

    it("an all-space value on a field mixing strings and numbers", async () => {
      expect(
        await read(
          driver,
          base("mixed"),
          { column: "v", operator: "eq", value: "  " },
          (row) => String(row._id),
        ),
      ).toEqual(["spaces"]);
    });
  });

  describe("Redis", () => {
    const url = "redis://:redis_pass123@127.0.0.1:6379/0";
    const prefix = `rapidb_empty_${id}`;
    const admin = createClient({ url });
    const driver = new RedisDriver({
      id: "empty",
      name: "empty",
      type: "redis",
      connectionUri: url,
    });
    const k = (suffix: string) => `${prefix}:${suffix}`;
    beforeAll(async () => {
      await admin.connect();
      await admin.set(k(""), "empty key");
      await admin.set(k("  "), "space key");
      await admin.set(k("a"), "");
      await admin.set(k("b"), "  ");
      await driver.connect();
    });
    afterAll(async () => {
      await driver.disconnect();
      const keys = await admin.keys(`${prefix}:*`);
      if (keys.length) await admin.del(keys);
      await admin.close();
    });
    const base = {
      database: "db0",
      schema: "",
      table: prefix,
      page: 1,
      pageSize: 50,
      sort: null,
      skipCount: false,
    };
    const keys = (filter: FilterExpression) =>
      read(driver, base, filter, (row) => String(row.key));

    it.each(exact)("%s %j on key", async (operator, value) => {
      const all = [k(""), k("  "), k("a"), k("b")];
      expect(await keys({ column: "key", operator, value: k(value) })).toEqual(
        operator === "eq"
          ? [k(value)]
          : all.filter((key) => key !== k(value)).sort(),
      );
    });

    it.each(exact)("%s %j on value", async (operator, value) => {
      const match = value === "" ? k("a") : k("b");
      const all = [k(""), k("  "), k("a"), k("b")];
      expect(await keys({ column: "value", operator, value })).toEqual(
        operator === "eq" ? [match] : all.filter((key) => key !== match).sort(),
      );
    });

    it.each(exact)("%s %j on type, trimmed", async (operator, value) => {
      expect(await keys({ column: "type", operator, value })).toHaveLength(
        operator === "eq" ? 0 : 4,
      );
    });
  });

  describe("Elasticsearch", () => {
    const node = "http://127.0.0.1:9200";
    const index = `rapidb-empty-${id}`;
    const client = new ElasticsearchClient({
      node,
      headers: {
        accept: "application/vnd.elasticsearch+json; compatible-with=8",
        "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
      },
    });
    const driver = new ElasticsearchDriver({
      id: "empty",
      name: "empty",
      type: "elasticsearch",
      endpoint: node,
    });
    beforeAll(async () => {
      await client.indices.create({ index });
      await client.index({ index, id: "  ", document: { v: 1 } });
      await client.index({ index, id: "a", document: { v: 2 }, refresh: true });
      await driver.connect();
    });
    afterAll(async () => {
      await driver.disconnect();
      await client.indices.delete({ index });
      await client.close();
    });

    it.each(exact)("%s %j on _id", async (operator, value) => {
      const ids = await read(
        driver,
        {
          database: "default",
          schema: "indices",
          table: index,
          page: 1,
          pageSize: 50,
          sort: null,
          skipCount: false,
        },
        { column: "_id", operator, value },
        (row) => String(row._id),
      );
      // No document has an empty _id.
      const match = value === "" ? [] : ["  "];
      expect(ids).toEqual(
        operator === "eq"
          ? match
          : ["  ", "a"].filter((name) => !match.includes(name)),
      );
    });
  });

  describe("DynamoDB", () => {
    const table = `rapidb_empty_${id}`;
    const settings = {
      region: "us-east-1",
      endpoint: "http://127.0.0.1:8000",
      credentials: { accessKeyId: "rapidb", secretAccessKey: "rapidb-secret" },
    };
    const client = new DynamoDBClient(settings);
    const driver = new DynamoDBDriver({
      id: "empty",
      name: "empty",
      type: "dynamodb",
      awsRegion: settings.region,
      endpoint: settings.endpoint,
      awsAccessKeyId: settings.credentials.accessKeyId,
      awsSecretAccessKey: settings.credentials.secretAccessKey,
    });
    beforeAll(async () => {
      await client.send(
        new CreateTableCommand({
          TableName: table,
          AttributeDefinitions: [
            { AttributeName: "pk", AttributeType: "S" },
            { AttributeName: "sk", AttributeType: "S" },
          ],
          KeySchema: [
            { AttributeName: "pk", KeyType: "HASH" },
            { AttributeName: "sk", KeyType: "RANGE" },
          ],
          BillingMode: "PAY_PER_REQUEST",
        }),
      );
      for (const [pk, sk, note] of [
        ["a", "1", ""],
        ["  ", "2", "  "],
        ["b", "  ", "x"],
      ])
        await client.send(
          new PutItemCommand({
            TableName: table,
            Item: { pk: { S: pk }, sk: { S: sk }, note: { S: note } },
          }),
        );
      await driver.connect();
    });
    afterAll(async () => {
      await driver.disconnect();
      await client.send(new DeleteTableCommand({ TableName: table }));
      client.destroy();
    });
    const rows = (filter: FilterExpression) =>
      read(
        driver,
        {
          database: settings.region,
          schema: settings.region,
          table,
          page: 1,
          pageSize: 50,
          sort: null,
          skipCount: false,
        },
        filter,
        (row) => `${row.pk}|${row.sk}`,
      );
    const all = ["  |2", "a|1", "b|  "];

    // A key cannot be empty: eq "" matches no item, neq "" every item.
    it.each([
      ["pk", "eq", "", []],
      ["pk", "eq", "  ", ["  |2"]],
      ["pk", "neq", "", all],
      ["pk", "neq", "  ", ["a|1", "b|  "]],
      ["sk", "eq", "", []],
      ["sk", "eq", "  ", ["b|  "]],
      ["sk", "neq", "", all],
      ["note", "eq", "", ["a|1"]],
      ["note", "eq", "  ", ["  |2"]],
      ["note", "neq", "", ["  |2", "b|  "]],
    ] as const)("%s %s %j", async (column, operator, value, expected) => {
      expect(await rows({ column, operator, value })).toEqual(expected);
    });
  });
});
