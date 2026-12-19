import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import {
  CreateTableCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DynamoDBClient,
  ListTablesCommand,
} from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
} from "@aws-sdk/lib-dynamodb";
import { Client as ElasticsearchClient } from "@elastic/elasticsearch";
import {
  Decimal128,
  Double,
  Int32,
  Long,
  MongoClient,
  ObjectId,
} from "mongodb";
import { createClient as createRedisClient } from "redis";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb.ts";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch.ts";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb.ts";
import { RedisDriver } from "../../src/extension/dbDrivers/redis.ts";
import { REDIS_ALL_KEYS_TABLE } from "../../src/extension/dbDrivers/redisKeyspace.ts";
import type {
  ColumnTypeMeta,
  DriverTablePageResult,
  DriverUpdateRowsRequest,
  QueryResult,
} from "../../src/extension/dbDrivers/types.ts";
import { TableReadService } from "../../src/extension/table/tableReadService.ts";
import { createFakeConnectionManager } from "../support/fakeConnectionManager.ts";

const LOOPBACK_HOST = "127.0.0.1";
const REDIS_URL = `redis://:redis_pass123@${LOOPBACK_HOST}:6379`;
const MONGO_URI = `mongodb://mongo_admin:mongo_pass123@${LOOPBACK_HOST}:27017/rapidb_mongo_db?authSource=admin&directConnection=true`;
const ELASTIC_NODE = `http://${LOOPBACK_HOST}:9200`;
const DYNAMODB_ENDPOINT = `http://${LOOPBACK_HOST}:8000`;
type LiveTransport = "direct" | "ssh";

function createElasticsearchAdminClient(): ElasticsearchClient {
  return new ElasticsearchClient({
    node: ELASTIC_NODE,
    headers: {
      accept: "application/vnd.elasticsearch+json; compatible-with=8",
      "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
    },
  });
}

interface DriverSession<TDriver> {
  driver: TDriver;
  dispose: () => Promise<void>;
}

async function loadLiveSshManagerHarness() {
  return import("../support/liveSshManagerHarness.ts");
}

function log(message: string): void {
  console.log(`[RapiDB:nosql-live] ${message}`);
}

async function waitFor(
  label: string,
  action: () => Promise<void>,
  timeoutMs = 180_000,
  retryDelayMs = 2_000,
): Promise<void> {
  const startedAt = Date.now();
  let lastError = "No attempts were made.";

  while (Date.now() - startedAt < timeoutMs) {
    try {
      await action();
      log(`${label} became ready in ${Date.now() - startedAt}ms.`);
      return;
    } catch (error) {
      lastError = error instanceof Error ? error.message : String(error);
      await delay(retryDelayMs);
    }
  }

  throw new Error(
    `${label} did not become ready within ${timeoutMs}ms. Last error: ${lastError}`,
  );
}

function rowsFromQuery(result: QueryResult): Array<Record<string, unknown>> {
  return result.rows.map((row) =>
    Object.fromEntries(
      result.columns.map((columnName, index) => [
        columnName,
        row[`__col_${index}`],
      ]),
    ),
  );
}

function findColumn(columns: ColumnTypeMeta[], name: string): ColumnTypeMeta {
  const column = columns.find((candidate) => candidate.name === name);
  assert(column, `Expected column ${name}.`);
  return column;
}

function findRow(
  page: DriverTablePageResult,
  predicate: (row: Record<string, unknown>) => boolean,
): Record<string, unknown> {
  const row = page.rows.find(predicate);
  assert(row, "Expected matching row in page result.");
  return row;
}

function isDynamoResourceNotFound(error: unknown): boolean {
  const name =
    error && typeof error === "object" && "name" in error
      ? String((error as { name?: unknown }).name)
      : "";
  const message = error instanceof Error ? error.message : String(error);
  return (
    /ResourceNotFoundException/i.test(name) ||
    /ResourceNotFoundException/i.test(message) ||
    /non-existent table/i.test(message)
  );
}

async function waitForRedis(): Promise<void> {
  await waitFor("Redis", async () => {
    const client = createRedisClient({ url: REDIS_URL });
    client.on("error", () => undefined);
    await client.connect();
    try {
      const pong = await client.ping();
      assert.equal(pong, "PONG");
    } finally {
      await client.close();
    }
  });
}

async function waitForMongo(): Promise<void> {
  await waitFor("MongoDB", async () => {
    const client = new MongoClient(MONGO_URI);
    await client.connect();
    try {
      await client.db("admin").command({ ping: 1 });
    } finally {
      await client.close();
    }
  });
}

async function waitForElasticsearch(): Promise<void> {
  await waitFor(
    "Elasticsearch",
    async () => {
      const client = createElasticsearchAdminClient();
      await client.ping();
      await client.cluster.health({
        wait_for_status: "yellow",
        timeout: "60s",
      });
      await client.close();
    },
    300_000,
    4_000,
  );
}

function createDynamoAdminClient(): DynamoDBClient {
  return new DynamoDBClient({
    region: "us-east-1",
    endpoint: DYNAMODB_ENDPOINT,
    credentials: {
      accessKeyId: "rapidb",
      secretAccessKey: "rapidb-secret",
    },
  });
}

async function waitForDynamo(): Promise<void> {
  await waitFor("DynamoDB Local", async () => {
    const client = createDynamoAdminClient();
    try {
      await client.send(new ListTablesCommand({ Limit: 1 }));
    } finally {
      client.destroy();
    }
  });
}

async function createRedisDriverSession(
  transport: LiveTransport,
): Promise<DriverSession<RedisDriver>> {
  if (transport === "direct") {
    const driver = new RedisDriver({
      id: "redis-live",
      name: "Redis Live",
      type: "redis",
      host: LOOPBACK_HOST,
      port: 6379,
      password: "redis_pass123",
    });
    await driver.connect();
    return {
      driver,
      dispose: async () => {
        await driver.disconnect();
      },
    };
  }

  const {
    connectLiveDriverViaManager,
    disposeManagedLiveDriverSession,
    withTrustOnFirstUseSsh,
  } = await loadLiveSshManagerHarness();
  const session = await connectLiveDriverViaManager(
    withTrustOnFirstUseSsh({
      id: "redis-live-ssh",
      name: "Redis Live SSH",
      type: "redis",
      host: "redis",
      port: 6379,
      password: "redis_pass123",
    }),
  );

  return {
    driver: session.driver as RedisDriver,
    dispose: async () => {
      await disposeManagedLiveDriverSession(session);
    },
  };
}

export async function createMongoDriverSession(
  transport: LiveTransport,
): Promise<DriverSession<MongoDBDriver>> {
  if (transport === "direct") {
    const driver = new MongoDBDriver({
      id: "mongo-live",
      name: "Mongo Live",
      type: "mongodb",
      connectionUri: MONGO_URI,
      database: "rapidb_mongo_db",
      directConnection: true,
    });
    await driver.connect();
    return {
      driver,
      dispose: async () => {
        await driver.disconnect();
      },
    };
  }

  const {
    connectLiveDriverViaManager,
    disposeManagedLiveDriverSession,
    withTrustOnFirstUseSsh,
  } = await loadLiveSshManagerHarness();
  const session = await connectLiveDriverViaManager(
    withTrustOnFirstUseSsh({
      id: "mongo-live-ssh",
      name: "Mongo Live SSH",
      type: "mongodb",
      connectionUri:
        "mongodb://mongo_admin:mongo_pass123@mongo:27017/rapidb_mongo_db?authSource=admin&directConnection=true",
      database: "rapidb_mongo_db",
      directConnection: true,
    }),
  );

  return {
    driver: session.driver as MongoDBDriver,
    dispose: async () => {
      await disposeManagedLiveDriverSession(session);
    },
  };
}

async function createElasticsearchDriverSession(
  transport: LiveTransport,
): Promise<DriverSession<ElasticsearchDriver>> {
  if (transport === "direct") {
    const driver = new ElasticsearchDriver({
      id: "elastic-live",
      name: "Elastic Live",
      type: "elasticsearch",
      host: LOOPBACK_HOST,
      port: 9200,
    });
    await driver.connect();
    return {
      driver,
      dispose: async () => {
        await driver.disconnect();
      },
    };
  }

  const {
    connectLiveDriverViaManager,
    disposeManagedLiveDriverSession,
    withTrustOnFirstUseSsh,
  } = await loadLiveSshManagerHarness();
  const session = await connectLiveDriverViaManager(
    withTrustOnFirstUseSsh({
      id: "elastic-live-ssh",
      name: "Elastic Live SSH",
      type: "elasticsearch",
      endpoint: "http://elasticsearch:9200",
    }),
  );

  return {
    driver: session.driver as ElasticsearchDriver,
    dispose: async () => {
      await disposeManagedLiveDriverSession(session);
    },
  };
}

async function createDynamoDriverSession(
  transport: LiveTransport,
): Promise<DriverSession<DynamoDBDriver>> {
  if (transport === "direct") {
    const driver = new DynamoDBDriver({
      id: "dynamo-live",
      name: "Dynamo Live",
      type: "dynamodb",
      awsRegion: "us-east-1",
      endpoint: DYNAMODB_ENDPOINT,
      awsAccessKeyId: "rapidb",
      awsSecretAccessKey: "rapidb-secret",
    });
    await driver.connect();
    return {
      driver,
      dispose: async () => {
        await driver.disconnect();
      },
    };
  }

  const {
    connectLiveDriverViaManager,
    disposeManagedLiveDriverSession,
    withTrustOnFirstUseSsh,
  } = await loadLiveSshManagerHarness();
  const session = await connectLiveDriverViaManager(
    withTrustOnFirstUseSsh({
      id: "dynamo-live-ssh",
      name: "Dynamo Live SSH",
      type: "dynamodb",
      awsRegion: "us-east-1",
      endpoint: "http://dynamodb:8000",
      awsAccessKeyId: "rapidb",
      awsSecretAccessKey: "rapidb-secret",
    }),
  );

  return {
    driver: session.driver as DynamoDBDriver,
    dispose: async () => {
      await disposeManagedLiveDriverSession(session);
    },
  };
}

async function verifyRedisDriver(transport: LiveTransport): Promise<void> {
  log("Seeding Redis fixtures...");
  const seedClient = createRedisClient({ url: REDIS_URL });
  seedClient.on("error", () => undefined);
  await seedClient.connect();
  try {
    await seedClient.flushDb();
    await seedClient.set("users:1", "Alice");
    await seedClient.hSet("users:2", { first: "Bob", last: "Builder" });
    await seedClient.rPush("users:3", ["draft", "published"]);
    await seedClient.sAdd("users:4", ["alpha", "beta"]);
    await seedClient.zAdd("users:5", [
      { value: "silver", score: 5 },
      { value: "gold", score: 10 },
    ]);
  } finally {
    await seedClient.close();
  }

  log(
    `Verifying RedisDriver against live Redis${transport === "ssh" ? " over SSH" : ""}...`,
  );
  const session = await createRedisDriverSession(transport);
  const driver = session.driver;
  try {
    await verifyRedisDefaultPrefix(driver);
    assert.equal(driver.isConnected(), true);
    const databases = await driver.listDatabases();
    assert(databases.some((database) => database.name === "db0"));

    const objects = await driver.listObjects();
    assert.deepEqual(
      objects.map((entry) => entry.name),
      [REDIS_ALL_KEYS_TABLE, "users"],
    );

    const columns = await driver.describeColumns("db0", "db0", "users");
    assert.equal(findColumn(columns, "key").isPrimaryKey, true);
    assert.equal(findColumn(columns, "value").category, "other");
    assert.equal(
      findColumn(columns, "value").nativeType,
      "mixed(string, hash, list, set, zset)",
    );
    await driver.query('SET strings:stage6 "plain"');
    try {
      const homogeneous = await driver.describeColumns("db0", "db0", "strings");
      assert.equal(findColumn(homogeneous, "value").category, "text");
      assert.equal(findColumn(homogeneous, "value").nativeType, "string");
    } finally {
      await driver.query("DEL strings:stage6");
    }

    const page = await driver.readTablePage({
      database: "db0",
      schema: "db0",
      table: "users",
      page: 1,
      pageSize: 10,
      filters: [],
      sort: { column: "key", direction: "asc" },
      skipCount: false,
    });
    assert.equal(page.totalCount, 5);
    assert.deepEqual(
      page.rows.map((row) => row.key),
      ["users:1", "users:2", "users:3", "users:4", "users:5"],
    );
    assert.equal(
      findRow(page, (row) => row.key === "users:2").value,
      '{"first":"Bob","last":"Builder"}',
    );
    assert.equal(
      findRow(page, (row) => row.key === "users:5").value,
      '[{"value":"silver","score":5},{"value":"gold","score":10}]',
    );

    const queryResult = await driver.query("GET users:1");
    assert.equal(queryResult.rowCount, 1);
    assert.equal(queryResult.rows[0]?.__col_0, "Alice");

    await driver.insertRow({
      database: "db0",
      schema: "default",
      table: "users",
      values: { key: "users:6", value: { role: "editor" } },
    });
    await driver.updateRows({
      database: "db0",
      schema: "default",
      table: "users",
      updates: [
        {
          primaryKeys: { key: "users:1" },
          changes: { value: "Alice Updated" },
        },
      ],
    });
    await driver.deleteRows({
      database: "db0",
      schema: "default",
      table: "users",
      primaryKeyValuesList: [{ key: "users:6" }],
    });

    const verifyClient = createRedisClient({ url: REDIS_URL });
    verifyClient.on("error", () => undefined);
    await verifyClient.connect();
    try {
      assert.equal(await verifyClient.get("users:1"), "Alice Updated");
      assert.equal(await verifyClient.get("users:6"), null);
    } finally {
      await verifyClient.close();
    }
  } finally {
    await session.dispose();
  }
}

async function verifyRedisDefaultPrefix(driver: RedisDriver): Promise<void> {
  log("Verifying B09 default/all-keys navigation in DB15 (owned keys only)...");
  const seed = createRedisClient({ url: `${REDIS_URL}/15` });
  seed.on("error", () => undefined);
  await seed.connect();
  const id = `b09_${process.pid}_${Date.now().toString(36)}`;
  const orphan = `${id}_orphan`;
  const keys = [orphan, `default:${id}:a`, `default:${id}:b`, `users:${id}`];
  const manager = createFakeConnectionManager({
    getConnection: () => ({ id: "redis-b09", type: "redis" }),
    getDriver: () => driver,
  });
  const read = new TableReadService(manager as never);
  try {
    await seed.set(keys[0], "outside");
    await seed.set(keys[1], "a");
    await seed.set(keys[2], "b");
    await seed.set(keys[3], "outside");
    const names = (await driver.listObjects("db15")).map((entry) => entry.name);
    for (const name of [REDIS_ALL_KEYS_TABLE, "default:", "users"])
      assert(names.includes(name));
    const native = await read.getPage(
      "redis-b09",
      "db15",
      "",
      "default:",
      1,
      100,
      [],
      { column: "key", direction: "asc" },
    );
    assert(native.rows.every((row) => String(row.key).startsWith("default:")));
    for (const key of keys.slice(1, 3))
      assert(native.rows.some((row) => row.key === key));
    const all = await read.getPage(
      "redis-b09",
      "db15",
      "",
      "default",
      1,
      100,
      [],
      null,
    );
    for (const key of keys) assert(all.rows.some((row) => row.key === key));
    const fallback = await read.getPage(
      "redis-b09",
      "db15",
      "",
      "default:",
      1,
      100,
      [{ column: "key", operator: "like", value: id }],
      { column: "value", direction: "desc" },
    );
    assert.deepEqual(
      fallback.rows.map((row) => row.key),
      [keys[2], keys[1]],
    );
    const columns = await driver.describeColumns("db15", "", "default:");
    assert.equal(findColumn(columns, "key").isPrimaryKey, true);
    assert.equal(findColumn(columns, "value").nativeType, "string");
    const exported: unknown[] = [];
    for await (const chunk of read.exportAll(
      "redis-b09",
      "db15",
      "",
      "default:",
      100,
    )) {
      assert(chunk.rows.every((row) => String(row.key).startsWith("default:")));
      exported.push(...chunk.rows.map((row) => row.key));
    }
    for (const key of keys.slice(1, 3)) assert(exported.includes(key));
    await driver.updateRows({
      database: "db15",
      schema: "",
      table: "default:",
      updates: [
        { primaryKeys: { key: keys[1] }, changes: { value: "updated" } },
      ],
    });
    assert.equal(await seed.get(keys[1]), "updated");
    assert.equal(await seed.get(keys[3]), "outside");
    await driver.deleteRows({
      database: "db15",
      schema: "",
      table: "default:",
      primaryKeyValuesList: [{ key: keys[2] }],
    });
    assert.equal(await seed.get(keys[2]), null);
    assert.equal(await seed.get(keys[0]), "outside");
    await seed.del(orphan);
    const remaining = (await driver.listObjects("db15")).map(
      (entry) => entry.name,
    );
    assert(remaining.includes("default:"));
    let hasOrphans = false;
    for await (const batch of seed.scanIterator()) {
      if (batch.some((key) => !key.includes(":") || key.startsWith(":")))
        hasOrphans = true;
    }
    assert.equal(remaining.includes("default"), hasOrphans);
  } finally {
    try {
      await seed.del(keys);
    } finally {
      await seed.close();
    }
  }
}

async function verifyMongoDriver(transport: LiveTransport): Promise<void> {
  log("Seeding MongoDB fixtures...");
  const mongoAlphaId = new ObjectId("507f1f77bcf86cd799439011");
  const mongoBravoId = new ObjectId("507f1f77bcf86cd799439012");
  const mongoCharlieId = new ObjectId("507f1f77bcf86cd799439013");
  const mongoAlphaHex = mongoAlphaId.toHexString();
  const mongoBravoHex = mongoBravoId.toHexString();
  const client = new MongoClient(MONGO_URI);
  await client.connect();
  try {
    const db = client.db("rapidb_mongo_db");
    await db.dropDatabase();
    await db.collection("users").insertMany([
      {
        _id: mongoAlphaId,
        email: "alpha@example.com",
        active: true,
        created_at: new Date("2026-04-01T09:00:00.000Z"),
        profile: { tier: "free" },
      },
      {
        _id: mongoBravoId,
        email: "bravo@example.com",
        active: false,
        created_at: new Date("2026-04-02T10:30:00.000Z"),
        profile: { tier: "pro" },
      },
    ]);
    await db
      .collection("users")
      .createIndex({ email: 1 }, { name: "users_by_email", unique: true });
    await db.createCollection("active_users", {
      viewOn: "users",
      pipeline: [{ $match: { active: true } }],
    });
  } finally {
    await client.close();
  }

  log(
    `Verifying MongoDBDriver against live MongoDB${transport === "ssh" ? " over SSH" : ""}...`,
  );
  const session = await createMongoDriverSession(transport);
  const driver = session.driver;
  try {
    assert.equal(driver.isConnected(), true);
    const databases = await driver.listDatabases();
    assert(databases.some((database) => database.name === "rapidb_mongo_db"));

    const objects = await driver.listObjects("rapidb_mongo_db");
    assert.deepEqual(
      objects.map((entry) => [entry.name, entry.type]),
      [
        ["users", "table"],
        ["active_users", "view"],
      ],
    );

    const columns = await driver.describeColumns(
      "rapidb_mongo_db",
      "rapidb_mongo_db",
      "users",
    );
    assert.equal(findColumn(columns, "_id").isPrimaryKey, true);
    assert.equal(findColumn(columns, "created_at").category, "datetime");
    assert.equal(findColumn(columns, "profile").category, "json");

    const indexes = await driver.getIndexes(
      "rapidb_mongo_db",
      "rapidb_mongo_db",
      "users",
    );
    assert(indexes.some((index) => index.name === "users_by_email"));

    const page = await driver.readTablePage({
      database: "rapidb_mongo_db",
      schema: "rapidb_mongo_db",
      table: "users",
      page: 1,
      pageSize: 10,
      filters: [],
      sort: { column: "email", direction: "asc" },
      skipCount: false,
    });
    assert.equal(page.totalCount, 2);
    assert.deepEqual(
      page.rows.map((row) => row._id),
      [mongoAlphaHex, mongoBravoHex],
    );
    assert.equal(
      findRow(page, (row) => row._id === mongoAlphaHex).profile,
      '{"tier":"free"}',
    );

    const queryResult = await driver.query(
      "db.users.find({ active: true }).limit(5)",
    );
    const queryRows = rowsFromQuery(queryResult);
    assert.equal(queryRows.length, 1);
    assert.equal(queryRows[0]?.email, "alpha@example.com");

    await driver.insertRow({
      database: "rapidb_mongo_db",
      schema: "rapidb_mongo_db",
      table: "users",
      values: {
        _id: mongoCharlieId,
        email: "charlie@example.com",
        active: true,
        profile: { tier: "starter" },
      },
    });
    const updated = await driver.updateRows({
      database: "rapidb_mongo_db",
      schema: "rapidb_mongo_db",
      table: "users",
      updates: [
        {
          primaryKeys: { _id: mongoCharlieId },
          changes: { active: false, email: "charlie+updated@example.com" },
        },
      ],
    });
    assert.equal(updated.affectedRows, 1);
    const deleted = await driver.deleteRows({
      database: "rapidb_mongo_db",
      schema: "rapidb_mongo_db",
      table: "users",
      primaryKeyValuesList: [{ _id: mongoCharlieId }],
    });
    assert.equal(deleted.affectedRows, 1);

    const operation = () => ({
      deadline: Date.now() + 500,
      signal: AbortSignal.timeout(500),
    });
    const verifyClient = new MongoClient(MONGO_URI, {
      serverSelectionTimeoutMS: 400,
      connectTimeoutMS: 400,
      socketTimeoutMS: 500,
    });
    await verifyClient.connect();
    const verifyDb = verifyClient.db("rapidb_mongo_db");
    const qaCollections = ["qa_ci_notes", "qa_numeric_edits"];
    const dropQaCollections = () =>
      Promise.all(qaCollections.map((name) => verifyDb.dropCollection(name)));
    try {
      const doc = await verifyDb
        .collection("users")
        .findOne({ _id: mongoCharlieId });
      assert.equal(doc, null);
      await dropQaCollections();

      // A case-insensitive collection collation must not widen the _id or baseline match of a table edit.
      await verifyDb.createCollection("qa_ci_notes", {
        collation: { locale: "en", strength: 2 },
      });
      const notes = verifyDb.collection<{
        _id: string;
        owner: number;
        label: string;
      }>("qa_ci_notes");
      const applyEdit = async () =>
        (
          await driver.updateRows(
            {
              database: "rapidb_mongo_db",
              schema: "rapidb_mongo_db",
              table: "qa_ci_notes",
              updates: [
                {
                  primaryKeys: { _id: "A" },
                  changes: { label: "submitted" },
                  originalValues: { label: "Draft" },
                },
              ],
            },
            operation(),
          )
        ).affectedRows;
      await notes.insertOne({ _id: "a", owner: 2, label: "Draft" });
      assert.equal(await applyEdit(), 0);
      await notes.deleteMany({});
      await notes.insertOne({ _id: "A", owner: 1, label: "DRAFT" });
      assert.equal(await applyEdit(), 0);
      await notes.updateOne({ _id: "A" }, { $set: { label: "Draft" } });
      assert.equal(await applyEdit(), 1);
      assert.deepEqual(await notes.find().toArray(), [
        { _id: "A", owner: 1, label: "submitted" },
      ]);

      // Mongo $eq treats Int32(1) and Long(1) as equal; an edit read as Int32 must not overwrite a Long.
      const numeric = verifyDb.collection<{ _id: string; qty: unknown }>(
        "qa_numeric_edits",
      );
      type NumericBaseline = Int32 | Double | Decimal128;
      const resetQty = (qty: NumericBaseline) =>
        numeric.updateOne({ _id: "n1" }, { $set: { qty } });
      type QtyEdit = DriverUpdateRowsRequest["updates"][number];
      const qtyTarget = {
        database: "rapidb_mongo_db",
        schema: "rapidb_mongo_db",
        table: "qa_numeric_edits",
      };
      const applyQtyEdit = (edit: QtyEdit) =>
        driver.updateRows({ ...qtyTarget, updates: [edit] }, operation());
      const previewQtyEdit = async (edit: QtyEdit, expectedMatches: number) => {
        const preview = driver.buildMutationPreviewStatement(
          "update",
          qtyTarget.database,
          qtyTarget.schema,
          qtyTarget.table,
          edit,
        );
        const result = await driver.query(preview, undefined, operation());
        assert.equal(result.error, undefined);
        const [reply] = rowsFromQuery(result);
        assert.equal(reply.n, expectedMatches);
        assert.equal(reply.nModified, expectedMatches);
      };
      const qtyEdit: QtyEdit = {
        primaryKeys: { _id: "n1" },
        changes: { qty: new Int32(2) },
        originalValues: { qty: 1 },
        originalTypes: {
          qty: { category: "integer", nativeType: "int" },
        },
      };
      const storedQtyType = async () =>
        (
          await numeric
            .aggregate<{ type: string; qty: number | Decimal128 }>([
              { $match: { _id: "n1" } },
              { $project: { _id: 0, qty: 1, type: { $type: "$qty" } } },
            ])
            .toArray()
        )[0];
      await numeric.insertOne({ _id: "n1", qty: Long.fromInt(1) });
      const decimalEdit: QtyEdit = {
        ...qtyEdit,
        originalValues: { qty: Decimal128.fromString("1") },
        originalTypes: {
          qty: { category: "decimal", nativeType: "decimal128" },
        },
      };
      for (const stale of [qtyEdit, decimalEdit]) {
        await previewQtyEdit(stale, 0);
        assert.equal((await applyQtyEdit(stale)).affectedRows, 0);
        assert.deepEqual(await storedQtyType(), { qty: 1, type: "long" });
      }
      const verifyFreshEdit = async (
        edit: QtyEdit,
        baseline: NumericBaseline,
        type: "double" | "int" | "decimal",
      ) => {
        const qty = type === "decimal" ? Decimal128.fromString("2") : 2;
        await previewQtyEdit(edit, 1);
        assert.deepEqual(await storedQtyType(), { qty, type });
        await resetQty(baseline);
        assert.equal((await applyQtyEdit(edit)).affectedRows, 1);
        assert.deepEqual(await storedQtyType(), { qty, type });
      };
      for (const [edit, baseline] of [
        [qtyEdit, new Int32(1)],
        [decimalEdit, Decimal128.fromString("1")],
      ] as const) {
        await resetQty(baseline);
        await verifyFreshEdit(edit, baseline, "int");
      }

      const readQtyEdit = async (
        nativeType: "double" | "decimal",
      ): Promise<QtyEdit> => {
        const page = await driver.readTablePage({
          ...qtyTarget,
          ...operation(),
          page: 1,
          pageSize: 1,
          filters: [],
          sort: null,
          skipCount: true,
        });
        const hint = page.mongoValueTypes?.[0].qty;
        assert(hint);
        assert.equal(hint.nativeType, nativeType);
        const column = { ...findColumn(page.columns, "qty"), ...hint };
        // The grid receives the baseline through JSON, which normalizes numeric -0.
        const original = JSON.parse(JSON.stringify(page.rows[0].qty));
        return {
          primaryKeys: { _id: page.rows[0]._id },
          originalValues: {
            qty: driver.coerceOriginalValue(original, column),
          },
          originalTypes: { qty: hint },
          changes: { qty: driver.coerceTableEditValue("2", column) },
        };
      };
      for (const value of [NaN, Infinity, -Infinity]) {
        const baseline = new Double(value);
        await resetQty(baseline);
        await verifyFreshEdit(await readQtyEdit("double"), baseline, "double");
      }

      for (const [baseline, replacement, type] of [
        [
          Decimal128.fromString("1.0"),
          Decimal128.fromString("1.00"),
          "decimal",
        ],
        [new Double(-0), new Double(0), "double"],
        [new Double(0), new Double(-0), "double"],
      ] as const) {
        await resetQty(baseline);
        const edit = await readQtyEdit(type);
        await resetQty(replacement);
        await previewQtyEdit(edit, 0);
        assert.equal((await applyQtyEdit(edit)).affectedRows, 0);
        assert.deepEqual(await storedQtyType(), {
          qty: replacement instanceof Double ? replacement.value : replacement,
          type,
        });
        await resetQty(baseline);
        await verifyFreshEdit(edit, baseline, type);
      }
    } finally {
      try {
        await dropQaCollections();
      } finally {
        await verifyClient.close();
      }
    }
  } finally {
    await session.dispose();
  }
}

async function verifyElasticsearchDriver(
  transport: LiveTransport,
): Promise<void> {
  log("Seeding Elasticsearch fixtures...");
  const client = createElasticsearchAdminClient();
  try {
    await client.indices.delete({ index: "users", ignore_unavailable: true });
    await client.indices.create({
      index: "users",
      mappings: {
        properties: {
          email: { type: "keyword" },
          active: { type: "boolean" },
          created_at: { type: "date" },
          profile: { type: "object" },
        },
      },
    });
    await client.index({
      index: "users",
      id: "user-1",
      document: {
        email: "alpha@example.com",
        active: true,
        created_at: "2026-04-01T09:00:00.000Z",
        profile: { tier: "free" },
      },
      refresh: "wait_for",
    });
    await client.index({
      index: "users",
      id: "user-2",
      document: {
        email: "bravo@example.com",
        active: false,
        created_at: "2026-04-02T10:30:00.000Z",
        profile: { tier: "pro" },
      },
      refresh: "wait_for",
    });
  } finally {
    await client.close();
  }

  log(
    `Verifying ElasticsearchDriver against live Elasticsearch${transport === "ssh" ? " over SSH" : ""}...`,
  );
  const session = await createElasticsearchDriverSession(transport);
  const driver = session.driver;
  try {
    assert.equal(driver.isConnected(), true);
    const objects = await driver.listObjects();
    assert(objects.some((entry) => entry.name === "users"));

    const columns = await driver.describeColumns("default", "indices", "users");
    assert.equal(findColumn(columns, "_id").isPrimaryKey, true);
    assert.equal(findColumn(columns, "_source").category, "json");

    const indexes = await driver.getIndexes("default", "indices", "users");
    assert(indexes.some((index) => index.name === "users_id_idx"));

    const page = await driver.readTablePage({
      database: "default",
      schema: "indices",
      table: "users",
      page: 1,
      pageSize: 10,
      filters: [],
      sort: { column: "_id", direction: "asc" },
      skipCount: false,
    });
    assert.equal(page.totalCount, 2);
    assert.deepEqual(
      page.rows.map((row) => row._id),
      ["user-1", "user-2"],
    );
    assert.equal(
      typeof findRow(page, (row) => row._id === "user-1")._source,
      "string",
    );

    const queryResult = await driver.query(
      'POST /users/_search\n{\n  "query": {\n    "term": {\n      "active": true\n    }\n  },\n  "size": 10\n}',
    );
    const queryRows = rowsFromQuery(queryResult);
    assert.equal(queryRows.length, 1);
    assert.equal(queryRows[0]?._id, "user-1");
    assert.equal(
      typeof queryRows[0]?._source === "string" &&
        queryRows[0]?._source.includes("alpha@example.com"),
      true,
    );

    await driver.insertRow({
      database: "default",
      schema: "indices",
      table: "users",
      values: {
        _id: "user-3",
        _source: {
          email: "charlie@example.com",
          active: true,
          profile: { tier: "starter" },
        },
      },
    });
    const readInsertedRow = async () => {
      const current = await driver.readTablePage({
        database: "default",
        schema: "indices",
        table: "users",
        page: 1,
        pageSize: 10,
        filters: [],
        sort: { column: "_id", direction: "asc" },
        skipCount: false,
      });
      const row = findRow(current, (entry) => entry._id === "user-3");
      const primaryKeys = Object.fromEntries(
        current.columns
          .filter((column) => column.isPrimaryKey)
          .map((column) => [column.name, row[column.name]]),
      );
      assert.equal(typeof primaryKeys._identity, "string");
      return { row, primaryKeys };
    };
    const inserted = await readInsertedRow();
    const update = await driver.updateRows({
      database: "default",
      schema: "indices",
      table: "users",
      updates: [
        {
          primaryKeys: inserted.primaryKeys,
          changes: {
            _source: {
              email: "charlie+updated@example.com",
              active: false,
              profile: { tier: "starter" },
            },
          },
        },
      ],
    });
    assert.equal(update.affectedRows, 1);
    const updated = await readInsertedRow();
    assert.equal(
      JSON.parse(String(updated.row._source)).email,
      "charlie+updated@example.com",
    );
    const deletion = await driver.deleteRows({
      database: "default",
      schema: "indices",
      table: "users",
      primaryKeyValuesList: [updated.primaryKeys],
    });
    assert.equal(deletion.affectedRows, 1);

    const verifyClient = createElasticsearchAdminClient();
    try {
      const exists = await verifyClient.exists({
        index: "users",
        id: "user-3",
      });
      assert.equal(exists, false);
    } finally {
      await verifyClient.close();
    }
  } finally {
    await session.dispose();
  }
}

async function waitForDynamoTableRemoved(
  client: DynamoDBClient,
  tableName: string,
): Promise<void> {
  await waitFor(
    `DynamoDB table deletion (${tableName})`,
    async () => {
      try {
        await client.send(new DescribeTableCommand({ TableName: tableName }));
        throw new Error(`Table ${tableName} still exists.`);
      } catch (error) {
        if (isDynamoResourceNotFound(error)) {
          return;
        }
        throw error;
      }
    },
    120_000,
    1_500,
  );
}

async function waitForDynamoTableActive(
  client: DynamoDBClient,
  tableName: string,
): Promise<void> {
  await waitFor(
    `DynamoDB table activation (${tableName})`,
    async () => {
      const response = await client.send(
        new DescribeTableCommand({ TableName: tableName }),
      );
      assert.equal(response.Table?.TableStatus, "ACTIVE");
    },
    120_000,
    1_500,
  );
}

async function deleteDynamoTable(tableName: string): Promise<void> {
  const client = createDynamoAdminClient();
  try {
    try {
      await client.send(new DeleteTableCommand({ TableName: tableName }));
    } catch (error) {
      if (isDynamoResourceNotFound(error)) return;
      throw error;
    }
    await waitForDynamoTableRemoved(client, tableName);
  } finally {
    client.destroy();
  }
}

async function verifyDynamoDriver(transport: LiveTransport): Promise<void> {
  log("Seeding DynamoDB Local fixtures...");
  const adminClient = createDynamoAdminClient();
  const documentClient = DynamoDBDocumentClient.from(adminClient, {
    marshallOptions: { removeUndefinedValues: true },
  });
  const tableName = `users-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  let tableCreated = false;
  try {
    try {
      await adminClient.send(new DeleteTableCommand({ TableName: tableName }));
      await waitForDynamoTableRemoved(adminClient, tableName);
    } catch (error) {
      if (!isDynamoResourceNotFound(error)) {
        throw error;
      }
    }

    await adminClient.send(
      new CreateTableCommand({
        TableName: tableName,
        AttributeDefinitions: [
          { AttributeName: "tenant_id", AttributeType: "S" },
          { AttributeName: "user_id", AttributeType: "S" },
          { AttributeName: "email", AttributeType: "S" },
        ],
        KeySchema: [
          { AttributeName: "tenant_id", KeyType: "HASH" },
          { AttributeName: "user_id", KeyType: "RANGE" },
        ],
        ProvisionedThroughput: {
          ReadCapacityUnits: 1,
          WriteCapacityUnits: 1,
        },
        GlobalSecondaryIndexes: [
          {
            IndexName: "email-index",
            KeySchema: [
              { AttributeName: "email", KeyType: "HASH" },
              { AttributeName: "user_id", KeyType: "RANGE" },
            ],
            Projection: { ProjectionType: "ALL" },
            ProvisionedThroughput: {
              ReadCapacityUnits: 1,
              WriteCapacityUnits: 1,
            },
          },
        ],
      }),
    );
    tableCreated = true;
    await waitForDynamoTableActive(adminClient, tableName);

    await documentClient.send(
      new PutCommand({
        TableName: tableName,
        Item: {
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "alpha@example.com",
          age: 31,
          active: true,
          profile: { tier: "pro", visits: 3 },
          tags: new Set(["alpha", "beta"]),
          history: [1, "two", true],
          payload: Buffer.from([0xde, 0xad, 0xbe, 0xef]),
        },
      }),
    );
    await documentClient.send(
      new PutCommand({
        TableName: tableName,
        Item: {
          tenant_id: "tenant-2",
          user_id: "user-2",
          email: "bravo@example.com",
          age: 28,
          active: false,
          profile: { tier: "free", visits: 1 },
          tags: new Set(["gamma"]),
          history: [2, "three", false],
          payload: Buffer.from([0xca, 0xfe, 0xba, 0xbe]),
        },
      }),
    );
  } catch (error) {
    if (tableCreated) await deleteDynamoTable(tableName);
    throw error;
  } finally {
    adminClient.destroy();
  }

  log(
    `Verifying DynamoDBDriver against live DynamoDB Local${transport === "ssh" ? " over SSH" : ""}...`,
  );
  const session = await createDynamoDriverSession(transport);
  const driver = session.driver;
  try {
    assert.equal(driver.isConnected(), true);
    const databases = await driver.listDatabases();
    assert.deepEqual(databases, [{ name: "us-east-1", schemas: [] }]);

    const objects = await driver.listObjects("us-east-1");
    assert(objects.some((object) => object.name === tableName));

    const columns = await driver.describeColumns(
      "us-east-1",
      "us-east-1",
      tableName,
    );
    assert.equal(findColumn(columns, "tenant_id").primaryKeyRole, "partition");
    assert.equal(findColumn(columns, "user_id").primaryKeyRole, "sort");
    assert.equal(findColumn(columns, "email").category, "text");
    assert.equal(findColumn(columns, "profile").category, "json");

    const indexes = await driver.getIndexes(
      "us-east-1",
      "us-east-1",
      tableName,
    );
    assert(indexes.some((index) => index.name === "email-index"));

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: tableName,
      page: 1,
      pageSize: 10,
      filters: [],
      sort: { column: "user_id", direction: "asc" },
      skipCount: false,
    });
    assert.equal(page.totalCount, 2);
    assert.deepEqual(
      page.rows.map((row) => row.user_id),
      ["user-1", "user-2"],
    );
    assert.equal(
      findRow(page, (row) => row.user_id === "user-1").profile,
      '{"tier":"pro","visits":3}',
    );
    assert.equal(
      findRow(page, (row) => row.user_id === "user-1").payload,
      "0xdeadbeef",
    );

    const queryResult = await driver.query(
      JSON.stringify({
        TableName: tableName,
        FilterExpression: "#tenant = :tenant",
        ExpressionAttributeNames: {
          "#tenant": "tenant_id",
        },
        ExpressionAttributeValues: {
          ":tenant": { S: "tenant-1" },
        },
      }),
      ["Scan"],
    );
    const queryRows = rowsFromQuery(queryResult);
    assert.equal(queryRows.length, 1);
    assert.equal(queryRows[0]?.tenant_id, "tenant-1");

    await driver.insertRow({
      database: "us-east-1",
      schema: "us-east-1",
      table: tableName,
      values: {
        tenant_id: "tenant-3",
        user_id: "user-3",
        email: "charlie@example.com",
        age: 22,
      },
    });
    await driver.updateRows({
      database: "us-east-1",
      schema: "us-east-1",
      table: tableName,
      updates: [
        {
          primaryKeys: { tenant_id: "tenant-3", user_id: "user-3" },
          changes: { email: "charlie+updated@example.com", age: 23 },
        },
      ],
    });
    await driver.deleteRows({
      database: "us-east-1",
      schema: "us-east-1",
      table: tableName,
      primaryKeyValuesList: [{ tenant_id: "tenant-3", user_id: "user-3" }],
    });

    const verifyClient = createDynamoAdminClient();
    const verifyDocumentClient = DynamoDBDocumentClient.from(verifyClient, {
      marshallOptions: { removeUndefinedValues: true },
    });
    try {
      const item = await verifyDocumentClient.send(
        new GetCommand({
          TableName: tableName,
          Key: { tenant_id: "tenant-3", user_id: "user-3" },
        }),
      );
      assert.equal(item.Item, undefined);
    } finally {
      verifyClient.destroy();
    }
  } finally {
    try {
      await session.dispose();
    } finally {
      await deleteDynamoTable(tableName);
    }
  }
}

export async function runNoSqlLiveCheck(): Promise<void> {
  log("Waiting for NoSQL services...");
  await waitForRedis();
  await waitForMongo();
  await waitForElasticsearch();
  await waitForDynamo();

  for (const transport of ["direct", "ssh"] as const) {
    await verifyRedisDriver(transport);
    await verifyMongoDriver(transport);
    await verifyElasticsearchDriver(transport);
    await verifyDynamoDriver(transport);
  }

  log("Live NoSQL driver verification completed successfully.");
}
