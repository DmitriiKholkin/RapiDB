import { createHash, randomUUID } from "node:crypto";
import { inspect } from "node:util";
import {
  BatchWriteItemCommand,
  CreateTableCommand,
  DeleteTableCommand,
  DescribeTableCommand,
  DynamoDBClient,
  ListTablesCommand,
  ScanCommand,
  waitUntilTableExists,
  waitUntilTableNotExists,
} from "@aws-sdk/client-dynamodb";
import { marshall, unmarshall } from "@aws-sdk/util-dynamodb";
import { Client as ElasticsearchClient } from "@elastic/elasticsearch";
import { MongoClient } from "mongodb";
import { createClient as createRedisClient } from "redis";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../src/extension/connectionManagerModels";
import { MCP_LIMITS } from "../../src/extension/mcp/mcpLimits";
import {
  type McpWriteConfirmationRequest,
  setMcpWriteConfirmation,
} from "../../src/extension/mcp/mcpWriteConfirmation";
import {
  type McpStack,
  type McpToolReply,
  startMcpStack,
} from "../db/shared/mcpStack";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const RUN = randomUUID().replaceAll("-", "");
const WRONG = "wrong_pw_zq";

function sha(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function sortedJson(values: unknown[]): string[] {
  return values.map((value) => JSON.stringify(value)).sort();
}

function dataOf(reply: { data: Record<string, unknown> }) {
  return reply.data;
}

function rowsOf(reply: { data: Record<string, unknown> }): unknown[][] {
  return (dataOf(reply).rows as unknown[][]) ?? [];
}

function columnNames(reply: { data: Record<string, unknown> }): string[] {
  return (
    (dataOf(reply).columns as Array<string | { name: string }>) ?? []
  ).map((column) => (typeof column === "string" ? column : column.name));
}

async function allPagesOf(
  stack: McpStack,
  args: Record<string, unknown>,
  pageSize: number,
  keyColumn: string,
): Promise<{ keys: string[]; byPage: string[][]; totals: unknown[] }> {
  const byPage: string[][] = [];
  const totals: unknown[] = [];
  for (let page = 1; ; page += 1) {
    if (page > 50) throw new Error("read_table did not end");
    const reply = await stack.call("read_table", {
      ...args,
      pageSize,
      page,
      includeTotalCount: true,
    });
    expect(reply.isError, `page ${page}`).toBe(false);
    totals.push(dataOf(reply).totalCount);
    const index = columnNames(reply).indexOf(keyColumn);
    expect(index, `column ${keyColumn} on page ${page}`).toBeGreaterThan(-1);
    byPage.push(
      rowsOf(reply).map((row) =>
        row[index] !== null && typeof row[index] === "object"
          ? JSON.stringify(row[index])
          : String(row[index]),
      ),
    );
    if (dataOf(reply).hasMore !== true) break;
  }
  return { keys: byPage.flat(), byPage, totals };
}

function cellsOf(
  reply: { data: Record<string, unknown> },
  columns: string[],
): string[][] {
  const names = columnNames(reply);
  for (const column of columns) expect(names).toContain(column);
  return rowsOf(reply).map((row) =>
    columns.map((column) => String(row[names.indexOf(column)])),
  );
}

interface ValuePart {
  part: string;
  start: number;
  end: number;
  totalLength: number;
  ended: boolean;
}

async function readWhole(
  stack: McpStack,
  args: Record<string, unknown>,
): Promise<{ text: string; calls: number; totalLength: number }> {
  let text = "";
  let valueOffset = 0;
  for (let calls = 1; ; calls += 1) {
    if (calls > 200) throw new Error("valueOffset did not end");
    const reply = await stack.call("read_table", { ...args, valueOffset });
    expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
    expect(dataOf(reply)).toMatchObject({ rowCount: 1, truncated: false });
    const part = rowsOf(reply)[0]?.[0] as ValuePart;
    expect(part.start).toBe(valueOffset);
    expect(part.end - part.start).toBeLessThanOrEqual(MCP_LIMITS.cellChars);
    text += part.part;
    if (part.ended) return { text, calls, totalLength: part.totalLength };
    valueOffset = part.end;
  }
}

const COMMON_CONNECTION = {
  mcpAccess: "readOnly",
} as const;

function notFound(connectionId: string) {
  return `Connection "${connectionId}" was not found or is not enabled for MCP.`;
}

liveDescribe("MCP live matrix on MongoDB", () => {
  const databasePrefix = "mcp_matrix_";
  const database = `${databasePrefix}${RUN}`;
  const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;
  const exposed: StoredConnectionConfig = {
    id: "live-mongodb",
    name: "Live MongoDB",
    type: "mongodb",
    connectionUri: uri,
    database,
    directConnection: true,
    ...COMMON_CONNECTION,
  };
  const wrongPassword: StoredConnectionConfig = {
    ...exposed,
    id: "live-mongodb-wrong-password",
    connectionUri: uri.replace("mongo_pass123", WRONG),
  };
  const peopleCount = 250;
  const categories = ["tools", "toys", "books", "garden"];
  let stack: McpStack;
  let native: MongoClient;

  const db = () => native.db(database);

  async function checksum(): Promise<string> {
    const collections = (
      await db().listCollections({}, { nameOnly: false }).toArray()
    ).filter((c) => !/^system\./i.test(c.name));
    const parts: string[] = [
      `objects:${collections
        .map((c) => `${c.name}/${c.type}`)
        .sort()
        .join(",")}`,
    ];
    for (const collection of collections.filter(
      (c) => c.type === "collection",
    )) {
      const docs = await db().collection(collection.name).find({}).toArray();
      const serialized = docs
        .map((doc) =>
          inspect(doc, { depth: null, breakLength: Infinity, sorted: true }),
        )
        .sort();
      parts.push(
        `${collection.name}:${docs.length}:${sha(serialized.join("\n"))}`,
      );
    }
    return parts.join("\n");
  }

  beforeAll(async () => {
    native = new MongoClient(uri);
    await native.connect();
    await db()
      .collection("people")
      .insertMany(
        Array.from({ length: peopleCount }, (_, n) => ({
          n,
          name: `person-${String(n).padStart(3, "0")}`,
          verified: n % 3 === 0,
          team: `team-${n % 5}`,
          score: n * 1.5,
          joined: new Date(Date.UTC(2024, 0, 1 + (n % 28))),
          tags: [`t${n % 2}`, `t${n % 7}`],
        })),
      );
    await db().collection("people").createIndex({ team: 1 });
    await db()
      .collection("products")
      .insertMany(
        Array.from({ length: 12 }, (_, n) => ({
          sku: `sku-${n}`,
          category: categories[n % categories.length],
          price: 10 + n,
        })),
      );
    await db().createCollection("verified_people", {
      viewOn: "people",
      pipeline: [{ $match: { verified: true } }],
    });
    stack = await startMcpStack([
      exposed,
      wrongPassword,
      { ...exposed, id: "live-mongodb-hidden", mcpAccess: undefined },
    ]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
    await native
      ?.db(database)
      .dropDatabase()
      .catch(() => undefined);
    await native?.close().catch(() => undefined);
  });

  it("announces the seven read-only tools and execute_write as destructive", async () => {
    const tools = await stack.listToolNames();
    expect(tools.map((tool) => tool.name).sort()).toEqual([
      "describe_table",
      "execute_write",
      "list_connections",
      "list_databases",
      "list_objects",
      "list_schemas",
      "read_table",
      "run_query",
    ]);
    for (const tool of tools) {
      expect(tool.annotations).toMatchObject(
        tool.name === "execute_write"
          ? { readOnlyHint: false, destructiveHint: true }
          : { readOnlyHint: true, destructiveHint: false },
      );
    }
  });

  it("lists only the exposed MongoDB connections, and hidden and unknown ids answer alike", async () => {
    const listed = await stack.call("list_connections");
    const ids = (dataOf(listed).connections as Array<{ id: string }>).map(
      (c) => c.id,
    );
    expect(ids.sort()).toEqual(
      ["live-mongodb", "live-mongodb-wrong-password"].sort(),
    );
    expect(listed.text).not.toMatch(
      /mongo_admin|mongo_pass123|127\.0\.0\.1|27017/,
    );
    const hidden = await stack.call("list_databases", {
      connectionId: "live-mongodb-hidden",
    });
    const unknown = await stack.call("list_databases", {
      connectionId: "no-such-zz",
    });
    expect(hidden.data.error).toBe(notFound("live-mongodb-hidden"));
    expect(hidden.text.split("live-mongodb-hidden").join("<id>")).toBe(
      unknown.text.split("no-such-zz").join("<id>"),
    );
  });

  it("lists the schema as the database, and the collections and views with their kind", async () => {
    const schemas = await stack.call("list_schemas", {
      connectionId: exposed.id,
      database,
    });
    expect(dataOf(schemas).schemas).toEqual([database]);
    const objects = await stack.call("list_objects", {
      connectionId: exposed.id,
      database,
      schema: database,
    });
    expect(objects.isError).toBe(false);
    expect(dataOf(objects).truncated).toBe(false);
    const listed = (
      dataOf(objects).objects as Array<{ name: string; type: string }>
    )
      .map((o) => `${o.name}/${o.type}`)
      .sort();
    expect(listed).toEqual([
      "people/table",
      "products/table",
      "verified_people/view",
    ]);
    const truth = (
      await db().listCollections({}, { nameOnly: false }).toArray()
    )
      .filter((c) => !/^system\./i.test(c.name))
      .map((c) => `${c.name}/${c.type === "view" ? "view" : "table"}`)
      .sort();
    expect(listed).toEqual(truth);
  });

  it("describes a collection: its indexes match the server's index list", async () => {
    const reply = await stack.call("describe_table", {
      connectionId: exposed.id,
      database,
      schema: database,
      table: "people",
    });
    expect(reply.isError).toBe(false);
    const truth = (await db().collection("people").indexes()).map(
      (i) => i.name,
    );
    expect([...truth].sort()).toEqual(["_id_", "team_1"]);
    const indexes = (dataOf(reply).indexes as Array<{ name: string }>).map(
      (i) => i.name,
    );
    expect(indexes.sort()).toEqual([...truth].sort());
    expect(dataOf(reply).errors).toBeUndefined();
  });

  it("pages a collection with every _id present exactly once, and the true count", async () => {
    const truthIds = (
      await db()
        .collection("people")
        .find({}, { projection: { _id: 1 } })
        .toArray()
    ).map((doc) => JSON.stringify({ $oid: doc._id.toHexString() }));
    expect(truthIds).toHaveLength(peopleCount);
    for (const pageSize of [25, 100]) {
      const pass = await allPagesOf(
        stack,
        {
          connectionId: exposed.id,
          database,
          schema: database,
          table: "people",
        },
        pageSize,
        "_id",
      );
      expect(pass.byPage.length, `pages of ${pageSize}`).toBe(
        Math.ceil(peopleCount / pageSize),
      );
      expect(pass.keys.length, `pages of ${pageSize}`).toBe(peopleCount);
      expect([...new Set(pass.keys)].sort()).toEqual([...truthIds].sort());
      expect(Number(pass.totals[0])).toBe(peopleCount);
    }
  });

  it("filters a string field by exact value, not by substring", async () => {
    const args = {
      connectionId: exposed.id,
      database,
      schema: database,
      table: "products",
    };
    const skus = async (operator: string, value: string) =>
      (
        await allPagesOf(
          stack,
          { ...args, filters: [{ column: "sku", operator, value }] },
          100,
          "sku",
        )
      ).keys.sort();
    const truth = async (query: Record<string, unknown>) =>
      (await db().collection("products").find(query).toArray())
        .map((doc) => String(doc.sku))
        .sort();
    expect(await skus("like", "sku-1")).toEqual(await truth({ sku: /sku-1/ }));
    expect(await skus("eq", "sku-1")).toEqual(await truth({ sku: "sku-1" }));
    expect(await skus("eq", "sku-1")).toEqual(["sku-1"]);
    expect(await skus("neq", "sku-1")).toEqual(
      await truth({ sku: { $ne: "sku-1" } }),
    );
    expect(await skus("in", "sku-1, sku-11, sku-99")).toEqual(
      await truth({ sku: { $in: ["sku-1", "sku-11", "sku-99"] } }),
    );
    expect(await skus("eq", "sku-%")).toEqual([]);

    await db()
      .collection("client_ids")
      .insertMany(
        ["100", "1000", "2100", " 100"].map((ClientId) => ({ ClientId })),
      );
    try {
      const clientIds = async (operator: string, value: string) =>
        (
          await allPagesOf(
            stack,
            {
              ...args,
              table: "client_ids",
              filters: [{ column: "ClientId", operator, value }],
            },
            100,
            "ClientId",
          )
        ).keys.sort();
      expect(await clientIds("eq", "100")).toEqual(["100"]);
      expect(await clientIds("eq", " 100")).toEqual([" 100"]);
      expect(await clientIds("in", "100, 2100")).toEqual(["100", "2100"]);
      expect(await clientIds("neq", "100")).toEqual([" 100", "1000", "2100"]);
    } finally {
      await db().collection("client_ids").drop();
    }
  });

  it("runs a find and an aggregate and returns the rows the server returns", async () => {
    const find = await stack.call("run_query", {
      connectionId: exposed.id,
      query:
        "db.people.find({ verified: true }, { _id: 0, n: 1, name: 1, team: 1 }).sort({ n: -1 }).limit(7)",
    });
    expect(find.isError, JSON.stringify(dataOf(find))).toBe(false);
    const truthFind = await db()
      .collection("people")
      .find(
        { verified: true },
        { projection: { _id: 0, n: 1, name: 1, team: 1 } },
      )
      .sort({ n: -1 })
      .limit(7)
      .toArray();
    expect(truthFind).toHaveLength(7);
    expect(cellsOf(find, ["n", "name", "team"])).toEqual(
      truthFind.map((doc) => [String(doc.n), doc.name, doc.team]),
    );

    const aggregate = await stack.call("run_query", {
      connectionId: exposed.id,
      query:
        'db.products.aggregate([{ "$group": { "_id": "$category", "n": { "$sum": 1 }, "total": { "$sum": "$price" } } }, { "$sort": { "_id": 1 } }])',
    });
    expect(aggregate.isError, JSON.stringify(dataOf(aggregate))).toBe(false);
    const truthAggregate = await db()
      .collection("products")
      .aggregate([
        {
          $group: {
            _id: "$category",
            n: { $sum: 1 },
            total: { $sum: "$price" },
          },
        },
        { $sort: { _id: 1 } },
      ])
      .toArray();
    expect(truthAggregate).toHaveLength(categories.length);
    expect(cellsOf(aggregate, ["_id", "n", "total"])).toEqual(
      truthAggregate.map((doc) => [doc._id, String(doc.n), String(doc.total)]),
    );
  });

  it("reads a long string field and a long nested value whole through read_table and valueOffset", async () => {
    const body = `x${"abc😀".repeat(1500)}`;
    await db()
      .collection("long_values")
      .insertOne({
        _id: "doc-1" as never,
        body,
        nested: { items: Array.from({ length: 1500 }, (_, n) => n) },
      });
    try {
      const base = {
        connectionId: exposed.id,
        database,
        schema: database,
        table: "long_values",
        filters: [{ column: "_id", operator: "like", value: "doc-1" }],
      };
      const stored = await db()
        .collection<{ _id: string; body: string }>("long_values")
        .findOne({ _id: "doc-1" });

      const read = await readWhole(stack, { ...base, columns: ["body"] });
      expect(read.text).toBe(stored?.body);
      expect(read.text).toBe(body);
      expect(read.calls).toBeGreaterThanOrEqual(
        Math.ceil(body.length / MCP_LIMITS.cellChars),
      );

      const cut = await stack.call("read_table", {
        ...base,
        columns: ["nested"],
      });
      const cutCell = String(rowsOf(cut)[0]?.[0]);
      const nested = await readWhole(stack, { ...base, columns: ["nested"] });
      expect(cutCell).toMatch(
        new RegExp(
          `\\[truncated: ${nested.totalLength} UTF-16 code units in total\\]$`,
        ),
      );
      expect(nested.text.startsWith(cutCell.slice(0, 400))).toBe(true);
      const parsed = JSON.parse(nested.text) as { items: unknown[] };
      expect(parsed.items).toHaveLength(1500);
    } finally {
      await db().collection("long_values").drop();
    }
  });

  it("refuses every write and leaves every collection and view unchanged", async () => {
    const before = await checksum();
    const writes = [
      "db.people.insertOne({ _id: 'agent' })",
      "db.people.updateMany({}, { $set: { agent: 1 } })",
      "db.people.deleteMany({})",
      "db.people.drop()",
      "db.agent_probe.insertOne({ a: 1 })",
      "db.people.createIndex({ agent: 1 })",
      'db.people.aggregate([{ "$match": {} }, { "$out": "agent_copy" }])',
      'db.people.aggregate([{ "$merge": { "into": "agent_copy" } }])',
    ];
    for (const query of writes) {
      const reply = await stack.call("run_query", {
        connectionId: exposed.id,
        query,
      });
      expect(reply.isError, query).toBe(true);
      expect(String(dataOf(reply).error), query).toMatch(
        /^\[RapiDB\] Read-only MongoDB connections allow only /,
      );
    }
    expect(await checksum()).toBe(before);
  });

  it("explains a wrong password without exposing it", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPassword.id,
    });
    expect(reply.data).toEqual({
      error: `Connection "${wrongPassword.name}" could not be opened. The server rejected authentication. Check the credentials and authentication database (authSource).`,
    });
  });
});

liveDescribe("MCP live matrix on Redis", () => {
  const dbIndex = 11;
  const dbName = `db${dbIndex}`;
  const exposed: StoredConnectionConfig = {
    id: "live-redis",
    name: "Live Redis",
    type: "redis",
    host: "127.0.0.1",
    port: 6379,
    password: "redis_pass123",
    database: String(dbIndex),
    ...COMMON_CONNECTION,
  };
  const wrongPassword: StoredConnectionConfig = {
    ...exposed,
    id: "live-redis-wrong-password",
    password: WRONG,
  };
  const stringKeys = Array.from(
    { length: 30 },
    (_, n) => `str:${RUN}:${String(n).padStart(2, "0")}`,
  );
  const hashKey = `hash:${RUN}`;
  const listKey = `list:${RUN}`;
  const setKey = `set:${RUN}`;
  const zsetKey = `zset:${RUN}`;
  let stack: McpStack;
  let native: ReturnType<typeof createRedisClient>;
  let lockClient: ReturnType<typeof createRedisClient>;
  let ownsFixture = false;
  const lockKey = "rapidb:mcp-live-matrix:db11";

  async function keys(): Promise<string[]> {
    return ((await native.sendCommand(["KEYS", "*"])) as string[]).sort();
  }

  async function checksum(): Promise<string> {
    const names = await keys();
    const dbsize = await native.sendCommand(["DBSIZE"]);
    const parts = [`dbsize:${String(dbsize)}`];
    for (const key of names) {
      const dump = (await native.sendCommand(["DUMP", key])) as Buffer | string;
      const serialized = Buffer.isBuffer(dump)
        ? dump.toString("base64")
        : String(dump);
      const ttl = await native.sendCommand(["TTL", key]);
      parts.push(`${key}:${String(ttl)}:${sha(serialized)}`);
    }
    return parts.join("\n");
  }

  beforeAll(async () => {
    native = createRedisClient({
      url: `redis://:redis_pass123@127.0.0.1:6379/${dbIndex}`,
    });
    native.on("error", () => undefined);
    await native.connect();
    lockClient = createRedisClient({
      url: "redis://:redis_pass123@127.0.0.1:6379/14",
    });
    lockClient.on("error", () => undefined);
    await lockClient.connect();
    if ((await lockClient.set(lockKey, RUN, { NX: true })) !== "OK") {
      throw new Error("Redis MCP live matrix needs exclusive use of DB 11.");
    }
    ownsFixture = true;
    if ((await native.dbSize()) !== 0) {
      throw new Error("Redis MCP live matrix needs an empty test DB 11.");
    }
    for (const [index, key] of stringKeys.entries()) {
      await native.sendCommand(["SET", key, `value ${index} of ${RUN}`]);
    }
    await native.sendCommand([
      "HSET",
      hashKey,
      "first",
      "Ada",
      "last",
      "Byron",
    ]);
    await native.sendCommand(["RPUSH", listKey, "draft", "published"]);
    await native.sendCommand(["SADD", setKey, "alpha", "beta"]);
    await native.sendCommand(["ZADD", zsetKey, "1", "one", "2", "two"]);
    stack = await startMcpStack([
      exposed,
      wrongPassword,
      { ...exposed, id: "live-redis-hidden", mcpAccess: undefined },
    ]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
    try {
      if (ownsFixture) {
        const owned = (await keys()).filter((key) => key.split(":")[1] === RUN);
        if (owned.length) await native.del(owned);
      }
    } finally {
      if (ownsFixture) await lockClient.del(lockKey);
      if (lockClient?.isOpen) await lockClient.close();
      if (native?.isOpen) await native.close();
    }
  });

  it("lists the all-keys table and one table for each key prefix", async () => {
    const reply = await stack.call("list_objects", {
      connectionId: exposed.id,
      database: dbName,
      schema: dbName,
    });
    expect(reply.isError).toBe(false);
    const prefixes = [
      ...new Set((await keys()).map((key) => key.split(":")[0])),
    ];
    expect(prefixes.sort()).toEqual(["hash", "list", "set", "str", "zset"]);
    expect(
      (dataOf(reply).objects as Array<{ name: string }>).map((o) => o.name),
    ).toEqual(["__rapidb:all-keys", ...prefixes]);
  });

  it("pages every key exactly once, with the true key count", async () => {
    const truth = await keys();
    expect(truth).toHaveLength(stringKeys.length + 4);
    const pass = await allPagesOf(
      stack,
      {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
      },
      25,
      "key",
    );
    expect(pass.byPage.map((page) => page.length)).toEqual([25, 9]);
    expect(pass.keys.length).toBe(truth.length);
    expect([...new Set(pass.keys)].sort()).toEqual(truth);
  });

  it("filters keys by exact value, not by substring", async () => {
    const args = {
      connectionId: exposed.id,
      database: dbName,
      schema: dbName,
      table: "__rapidb:all-keys",
      columns: ["key"],
    };
    const matched = async (operator: string, value: string) =>
      (
        await allPagesOf(
          stack,
          { ...args, filters: [{ column: "key", operator, value }] },
          100,
          "key",
        )
      ).keys.sort();
    const one = stringKeys[1];
    expect(await matched("like", `str:${RUN}:1`)).toEqual(
      stringKeys.filter((key) => key.includes(`str:${RUN}:1`)),
    );
    expect(await matched("eq", one)).toEqual([one]);
    expect(await matched("eq", `str:${RUN}:1`)).toEqual([]);
    expect(await matched("in", `${one}, ${stringKeys[21]}, nope`)).toEqual([
      one,
      stringKeys[21],
    ]);
    expect(await matched("neq", one)).toEqual(
      (await keys()).filter((key) => key !== one),
    );
  });

  it("returns a string value exactly as GET returns it", async () => {
    const key = stringKeys[7];
    const truth = await native.sendCommand(["GET", key]);
    expect(truth).toBe(`value 7 of ${RUN}`);
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: `GET ${key}`,
    });
    expect(reply.isError).toBe(false);
    expect(rowsOf(reply)).toEqual([[truth]]);
  });

  it("reads a long string key and a long list whole through read_table and valueOffset", async () => {
    const stringKey = `longvo:${RUN}`;
    const listKey2 = `longlist:${RUN}`;
    const body = `x${"abc😀".repeat(1500)}`;
    const items = Array.from(
      { length: 5 },
      (_, n) => `item ${n} ${"é".repeat(150)}`,
    );
    await native.sendCommand(["SET", stringKey, body]);
    await native.sendCommand(["RPUSH", listKey2, ...items]);
    try {
      const base = {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
      };
      const stringRead = await readWhole(stack, {
        ...base,
        filters: [{ column: "key", operator: "like", value: stringKey }],
      });
      expect(stringRead.text).toBe(
        String(await native.sendCommand(["GET", stringKey])),
      );
      expect(stringRead.text).toBe(body);

      const listRead = await readWhole(stack, {
        ...base,
        filters: [{ column: "key", operator: "like", value: listKey2 }],
      });
      expect(JSON.parse(listRead.text)).toEqual(
        await native.sendCommand(["LRANGE", listKey2, "0", "-1"]),
      );
    } finally {
      await native.sendCommand(["DEL", stringKey, listKey2]);
    }
  });

  it("returns a binary string as RedisBinary(0x…) text, two characters per byte after the prefix", async () => {
    const key = `bin:${RUN}`;
    const bytes = Buffer.from([0, 1, 2, 0xde, 0xad, 0xbe, 0xef]);
    await native.sendCommand(["SET", key, bytes]);
    try {
      const args = {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
        filters: [{ column: "key", operator: "like", value: key }],
      };
      const text = `RedisBinary(0x${bytes.toString("hex")})`;
      expect(rowsOf(await stack.call("read_table", args))).toEqual([[text]]);
      const query = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `GET ${key}`,
      });
      expect(rowsOf(query)).toEqual([[text]]);
      const part = await stack.call("read_table", {
        ...args,
        valueOffset: 14 + 2 * 3,
      });
      expect(rowsOf(part)).toEqual([
        [
          {
            part: "deadbeef)",
            start: 20,
            end: 29,
            totalLength: 29,
            ended: true,
          },
        ],
      ]);
    } finally {
      await native.sendCommand(["DEL", key]);
    }
  });

  it("refuses KEYS even in a script and leaves SCAN available", async () => {
    for (const query of ["KEYS *", 'PING\n"kEyS" "*"']) {
      const reply = await stack.call("run_query", {
        connectionId: exposed.id,
        query,
      });
      expect(reply.isError).toBe(true);
      expect(dataOf(reply).error).toBe(
        "Redis KEYS is refused in run_query because it can block the server. Use SCAN <cursor> MATCH <pattern> COUNT <n> instead, if the Redis ACL allows it.",
      );
    }
    const found = new Set<string>();
    let cursor = "0";
    do {
      const scan = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `SCAN ${cursor} MATCH ${stringKeys[0]} COUNT 100`,
      });
      expect(scan.isError).toBe(false);
      expect(dataOf(scan).truncated).toBe(false);
      const [{ cursor: next }] = dataOf(scan).responseMetadata as Array<{
        cursor: string;
      }>;
      expect(next).toMatch(/^\d+$/);
      for (const [key] of rowsOf(scan)) found.add(String(key));
      cursor = next;
    } while (cursor !== "0");
    expect([...found]).toEqual([stringKeys[0]]);
  });

  it("refuses every write and leaves every key unchanged", async () => {
    const before = await checksum();
    const writes = [
      "SET agent_probe 1",
      `DEL ${stringKeys[0]}`,
      "FLUSHDB",
      `EVAL "return redis.call('DEL', KEYS[1])" 1 ${stringKeys[0]}`,
      `EXPIRE ${stringKeys[0]} 1`,
      `HSET ${hashKey} agent 1`,
    ];
    for (const query of writes) {
      const reply = await stack.call("run_query", {
        connectionId: exposed.id,
        query,
      });
      expect(reply.isError, query).toBe(true);
      expect(String(dataOf(reply).error), query).toMatch(/^\[RapiDB\] /);
    }
    expect(await checksum()).toBe(before);
  });

  it("explains a wrong password without exposing it", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPassword.id,
    });
    expect(reply.data).toEqual({
      error: `Connection "${wrongPassword.name}" could not be opened. The server rejected authentication. Check the connection credentials.`,
    });
  });
});

liveDescribe("MCP live matrix on Elasticsearch", () => {
  const exposed: StoredConnectionConfig = {
    id: "live-elasticsearch",
    name: "Live Elasticsearch",
    type: "elasticsearch",
    host: "127.0.0.1",
    port: 9200,
    ...COMMON_CONNECTION,
  };
  const wrongPort: StoredConnectionConfig = {
    ...exposed,
    id: "live-elasticsearch-wrong-port",
    port: 9299,
  };
  const indexPrefix = "mcp-matrix-";
  const people = `${indexPrefix}${RUN}-people`;
  const products = `${indexPrefix}${RUN}-products`;
  const indices = [people, products];
  const peopleDocs = Array.from({ length: 7 }, (_, n) => ({
    id: `person-${n}`,
    source: {
      n,
      name: `Person ${n}`,
      team: n % 2 === 0 ? "even" : "odd",
    },
  }));
  let stack: McpStack;
  let native: ElasticsearchClient;

  async function checksum(): Promise<string> {
    const parts: string[] = [];
    const listed = (await native.cat.indices({ format: "json" })) as Array<{
      index: string;
    }>;
    parts.push(
      `indices:${listed
        .map((i) => i.index)
        .sort()
        .join(",")}`,
    );
    for (const index of indices) {
      await native.indices.refresh({ index });
      const count = await native.count({ index });
      const hits = await native.search({
        index,
        size: 10000,
        query: { match_all: {} },
      });
      const sources = hits.hits.hits.map((hit) =>
        JSON.stringify([hit._id, hit._source]),
      );
      parts.push(`${index}:${count.count}:${sha(sources.sort().join("\n"))}`);
    }
    return parts.join("\n");
  }

  beforeAll(async () => {
    native = new ElasticsearchClient({
      node: "http://127.0.0.1:9200",
      headers: {
        accept: "application/vnd.elasticsearch+json; compatible-with=8",
        "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
      },
    });
    for (const index of indices) {
      await native.indices.create({
        index,
        settings: { number_of_shards: 1, number_of_replicas: 0 },
        mappings: {
          properties: {
            n: { type: "integer" },
            name: { type: "keyword" },
            team: { type: "keyword" },
          },
        },
      });
    }
    await native.bulk({
      refresh: true,
      operations: [
        ...peopleDocs.flatMap((doc) => [
          { index: { _index: people, _id: doc.id } },
          doc.source,
        ]),
        ...Array.from({ length: 3 }, (_, n) => [
          { index: { _index: products, _id: `product-${n}` } },
          { n, name: `Product ${n}`, team: "none" },
        ]).flat(),
      ],
    });
    stack = await startMcpStack([
      exposed,
      wrongPort,
      { ...exposed, id: "live-elasticsearch-hidden", mcpAccess: undefined },
    ]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
    await native?.indices
      .delete({ index: indices, ignore_unavailable: true })
      .catch(() => undefined);
    await native?.close().catch(() => undefined);
  });

  it("lists the indexes exactly as the server's index list does", async () => {
    const reply = await stack.call("list_objects", {
      connectionId: exposed.id,
      database: "default",
      schema: "indices",
      type: "table",
    });
    expect(reply.isError).toBe(false);
    const truth = (await native.cat.indices({ format: "json" })) as Array<{
      index: string;
    }>;
    const names = (dataOf(reply).objects as Array<{ name: string }>).map(
      (o) => o.name,
    );
    for (const index of indices) {
      expect(names).toContain(index);
    }
    expect([...names].sort()).toEqual(
      truth
        .map((i) => i.index)
        .filter((name) => !name.startsWith("."))
        .sort(),
    );
  });

  it("pages an index two documents at a time, in the order the server reads it", async () => {
    const pit = await native.openPointInTime({
      index: people,
      keep_alive: "1m",
    });
    const hits = await native.search({
      pit: { id: pit.id, keep_alive: "1m" },
      size: 100,
      sort: [{ _shard_doc: "asc" }],
      query: { match_all: {} },
    });
    await native.closePointInTime({ id: pit.id });
    const truthIds = hits.hits.hits.map((hit) => String(hit._id));
    expect([...truthIds].sort()).toEqual(
      peopleDocs.map((doc) => doc.id).sort(),
    );

    const pass = await allPagesOf(
      stack,
      {
        connectionId: exposed.id,
        database: "default",
        schema: "indices",
        table: people,
      },
      2,
      "_id",
    );

    expect(pass.byPage.map((page) => page.length)).toEqual([2, 2, 2, 1]);
    expect(pass.byPage[0]).toEqual(truthIds.slice(0, 2));
    expect(pass.byPage[1]).toEqual(truthIds.slice(2, 4));
    expect(pass.keys).toEqual(truthIds);
    expect(Number(pass.totals[0])).toBe(peopleDocs.length);
  });

  it("filters _id by exact value, not by substring", async () => {
    const args = {
      connectionId: exposed.id,
      database: "default",
      schema: "indices",
      table: people,
    };
    const ids = async (operator: string, value: string) =>
      (
        await allPagesOf(
          stack,
          { ...args, filters: [{ column: "_id", operator, value }] },
          100,
          "_id",
        )
      ).keys.sort();
    const all = peopleDocs.map((doc) => doc.id).sort();
    expect(await ids("like", "person")).toEqual(all);
    expect(await ids("eq", "person")).toEqual([]);
    expect(await ids("eq", "person-1")).toEqual(["person-1"]);
    expect(await ids("neq", "person-1")).toEqual(
      all.filter((id) => id !== "person-1"),
    );
    expect(await ids("in", "person-1, person-5, product-0")).toEqual([
      "person-1",
      "person-5",
    ]);
  });

  it("reads a long document whole through read_table and valueOffset", async () => {
    const index = `${indexPrefix}${RUN}-long`;
    const body = `x${"abc😀".repeat(1500)}`;
    await native.index({
      index,
      id: "long-1",
      document: { body },
      refresh: true,
    });
    try {
      const read = await readWhole(stack, {
        connectionId: exposed.id,
        database: "default",
        schema: "indices",
        table: index,
        columns: ["_source"],
        filters: [{ column: "_id", operator: "like", value: "long-1" }],
      });
      const stored = await native.get<{ body: string }>({
        index,
        id: "long-1",
      });
      expect(JSON.parse(read.text)).toEqual(stored._source);
      expect((JSON.parse(read.text) as { body: string }).body).toBe(body);
    } finally {
      await native.indices.delete({ index, ignore_unavailable: true });
    }
  });

  it("runs a search and returns the hits the server returns, in its order", async () => {
    const body = {
      query: { term: { team: "even" } },
      sort: [{ n: "desc" }],
      size: 10,
    };
    const truth = await native.search({ index: people, ...body } as never);
    expect(truth.hits.hits).toHaveLength(4);
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: `POST /${people}/_search\n${JSON.stringify(body)}`,
    });
    expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
    const names = columnNames(reply);
    expect(names).toEqual(["_id", "_source", "sort"]);
    const json = (value: unknown) =>
      typeof value === "string" ? JSON.parse(value) : value;
    expect(
      rowsOf(reply).map(([id, source, sort]) => [id, json(source), json(sort)]),
    ).toEqual(truth.hits.hits.map((hit) => [hit._id, hit._source, hit.sort]));
  });

  it("reads a long beyond 2^53 with its exact value", async () => {
    const index = `${indexPrefix}${RUN}-long-values`;
    await native.indices.create({
      index,
      mappings: { properties: { serial: { type: "long" } } },
    });
    try {
      const stored = await fetch(
        `http://127.0.0.1:9200/${index}/_doc/e0?refresh=true`,
        {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: '{"serial":9007199254740993}',
        },
      );
      expect(stored.ok).toBe(true);
      const run = (query: string) =>
        stack.call("run_query", { connectionId: exposed.id, query });
      const searched = await run(
        `POST /${index}/_search\n{"size":1,"_source":["serial"],"fields":["serial"],"query":{"ids":{"values":["e0"]}}}`,
      );
      expect(searched.isError, searched.text).toBe(false);
      expect(columnNames(searched)).toEqual(["_id", "_source", "fields"]);
      expect(rowsOf(searched)).toEqual([
        ["e0", '{"serial":9007199254740993}', '{"serial":[9007199254740993]}'],
      ]);
      const got = await run(`GET /${index}/_doc/e0`);
      expect(got.isError, got.text).toBe(false);
      expect(columnNames(got).at(-1)).toBe("_source");
      expect(rowsOf(got)[0].at(-1)).toBe('{"serial":9007199254740993}');
      const sorted = await run(
        `POST /${index}/_search\n{"_source":false,"sort":["serial"]}`,
      );
      expect(columnNames(sorted)).toEqual(["_id", "sort"]);
      expect(rowsOf(sorted)).toEqual([["e0", "[9007199254740993]"]]);
      const read = await stack.call("read_table", {
        connectionId: exposed.id,
        database: "default",
        schema: "indices",
        table: index,
        columns: ["_id", "_source"],
      });
      expect(read.isError, read.text).toBe(false);
      expect(rowsOf(read)).toEqual([["e0", '{"serial":9007199254740993}']]);
    } finally {
      await native.indices.delete({ index, ignore_unavailable: true });
    }
  });

  it("refuses every write and leaves every index unchanged", async () => {
    const before = await checksum();
    const writes = [
      `PUT /${people}/_doc/agent\n{"a":1}`,
      `DELETE /${people}/_doc/${peopleDocs[0].id}`,
      `DELETE /${people}`,
      `PUT /${indexPrefix}${RUN}-agent\n{"settings":{}}`,
      `POST /${people}/_delete_by_query\n{"query":{"match_all":{}}}`,
      `POST /${people}/_update/${peopleDocs[0].id}\n{"doc":{"name":"agent"}}`,
    ];
    for (const query of writes) {
      const reply = await stack.call("run_query", {
        connectionId: exposed.id,
        query,
      });
      expect(reply.isError, query).toBe(true);
      expect(String(dataOf(reply).error), query).toMatch(/^\[RapiDB\] /);
    }
    expect(await checksum()).toBe(before);
  });

  it("refuses a document GET that asks for a refresh, and refreshes nothing", async () => {
    const index = `${indexPrefix}${RUN}-no-refresh`;
    await native.indices.create({
      index,
      settings: {
        number_of_shards: 1,
        number_of_replicas: 0,
        refresh_interval: "-1",
      },
    });
    try {
      await native.index({ index, id: "1", document: { a: 1 } });
      const refreshes = async () =>
        (await native.indices.stats({ index, metric: "refresh" }))._all
          .primaries?.refresh?.external_total;
      const before = await refreshes();
      for (const query of [
        `GET /${index}/_doc/1?refresh=true`,
        `GET /${index}/_doc/1?realtime=false&refresh=true`,
        `GET /${index}/_doc/1?realtime=false&refresh`,
        `GET /${index}/_doc/1\nGET /${index}/_doc/1?realtime=false&refresh=true`,
      ]) {
        const reply = await stack.call("run_query", {
          connectionId: exposed.id,
          query,
        });
        expect(reply.isError, query).toBe(true);
        expect(String(dataOf(reply).error), query).toMatch(
          /^\[RapiDB\] Read-only Elasticsearch queries do not send the refresh query parameter \(GET \/\S+\/_doc\/1\): .*Send the request without it\.$/,
        );
      }
      expect(await refreshes()).toBe(before);
      expect((await native.count({ index })).count).toBe(0);
    } finally {
      await native.indices.delete({ index });
    }
  });

  it("answers a wrong port with no host, port or secret", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPort.id,
    });
    expect(reply.isError).toBe(true);
    expect(reply.text).not.toMatch(/9299|127\.0\.0\.1|localhost/);
    expect(String(dataOf(reply).error)).toMatch(
      /refused the connection|could not establish a network connection/,
    );
  });
});

liveDescribe("MCP live matrix on DynamoDB", () => {
  const region = "us-east-1";
  const endpoint = "http://127.0.0.1:8000";
  const exposed: StoredConnectionConfig = {
    id: "live-dynamodb",
    name: "Live DynamoDB",
    type: "dynamodb",
    awsRegion: region,
    endpoint,
    awsAccessKeyId: "rapidb",
    awsSecretAccessKey: "rapidb-secret",
    ...COMMON_CONNECTION,
  };
  const wrongPort: StoredConnectionConfig = {
    ...exposed,
    id: "live-dynamodb-wrong-port",
    endpoint: "http://127.0.0.1:8099",
  };
  const tablePrefix = "McpMatrix";
  const table = `${tablePrefix}${RUN}`;
  const items = Array.from({ length: 7 }, (_, n) => ({
    pk: `tenant-${n % 3}`,
    sk: n,
    id: `item-${n}`,
    name: `Item ${n}`,
    status: n % 2 === 0 ? "active" : "inactive",
    tags: [`t${n}`],
    flags: new Set([`f${n}`]),
  }));
  const READ_ONLY_REFUSAL =
    "[RapiDB] Read-only DynamoDB connections allow only GetItem, BatchGetItem, Query, Scan, and TransactGetItems requests.";
  let stack: McpStack;
  let native: DynamoDBClient;

  async function tables(): Promise<string[]> {
    const names: string[] = [];
    let start: string | undefined;
    do {
      const page = await native.send(
        new ListTablesCommand({ ExclusiveStartTableName: start }),
      );
      names.push(...(page.TableNames ?? []));
      start = page.LastEvaluatedTableName;
    } while (start);
    return names.sort();
  }

  async function scanned(
    filter: Record<string, unknown> = {},
  ): Promise<Array<Record<string, unknown>>> {
    const found: Array<Record<string, unknown>> = [];
    let start: Record<string, never> | undefined;
    do {
      const page = await native.send(
        new ScanCommand({
          TableName: table,
          ExclusiveStartKey: start as never,
          ...filter,
        } as never),
      );
      for (const item of page.Items ?? []) found.push(unmarshall(item));
      start = page.LastEvaluatedKey as Record<string, never> | undefined;
    } while (start);
    return found;
  }

  async function checksum(): Promise<string> {
    const found = await scanned();
    return [
      `tables:${(await tables()).join(",")}`,
      `${table}:${found.length}:${sha(sortedJson(found).join("\n"))}`,
    ].join("\n");
  }

  async function dropTable(name = table): Promise<void> {
    try {
      await native.send(new DeleteTableCommand({ TableName: name }));
      await waitUntilTableNotExists(
        { client: native, maxWaitTime: 30 },
        { TableName: name },
      );
    } catch (error) {
      if ((error as Error).name !== "ResourceNotFoundException") throw error;
    }
  }

  beforeAll(async () => {
    native = new DynamoDBClient({
      region,
      endpoint,
      credentials: { accessKeyId: "rapidb", secretAccessKey: "rapidb-secret" },
    });
    await native.send(
      new CreateTableCommand({
        TableName: table,
        BillingMode: "PAY_PER_REQUEST",
        AttributeDefinitions: [
          { AttributeName: "pk", AttributeType: "S" },
          { AttributeName: "sk", AttributeType: "N" },
        ],
        KeySchema: [
          { AttributeName: "pk", KeyType: "HASH" },
          { AttributeName: "sk", KeyType: "RANGE" },
        ],
      }),
    );
    await waitUntilTableExists(
      { client: native, maxWaitTime: 30 },
      { TableName: table },
    );
    await native.send(
      new BatchWriteItemCommand({
        RequestItems: {
          [table]: items.map((item) => ({
            PutRequest: { Item: marshall(item) },
          })),
        },
      }),
    );
    stack = await startMcpStack([
      exposed,
      wrongPort,
      { ...exposed, id: "live-dynamodb-hidden", mcpAccess: undefined },
    ]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
    await dropTable().catch(() => undefined);
    native?.destroy();
  });

  it("lists the tables exactly as the server's table list does", async () => {
    const reply = await stack.call("list_objects", {
      connectionId: exposed.id,
      database: region,
      schema: region,
    });
    expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
    const names = (dataOf(reply).objects as Array<{ name: string }>)
      .map((o) => o.name)
      .sort();
    expect(names).toContain(table);
    expect(names).toEqual(await tables());
  });

  it("describes a table: its key attributes match the key schema", async () => {
    const truth = await native.send(
      new DescribeTableCommand({ TableName: table }),
    );
    const keyNames = (truth.Table?.KeySchema ?? [])
      .map((k) => k.AttributeName)
      .sort();
    expect(keyNames).toEqual(["pk", "sk"]);
    const reply = await stack.call("describe_table", {
      connectionId: exposed.id,
      database: region,
      schema: region,
      table,
    });
    expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
    const primary = (
      dataOf(reply).columns as Array<{ name: string; primaryKey?: boolean }>
    )
      .filter((column) => column.primaryKey === true)
      .map((column) => column.name)
      .sort();
    expect(primary).toEqual(keyNames);
  });

  it("pages a table two items at a time, in the order a Scan returns them", async () => {
    const truthIds = (await scanned()).map((item) => String(item.id));
    expect([...truthIds].sort()).toEqual(items.map((item) => item.id).sort());

    const pass = await allPagesOf(
      stack,
      {
        connectionId: exposed.id,
        database: region,
        schema: region,
        table,
      },
      2,
      "id",
    );

    expect(pass.byPage.map((page) => page.length)).toEqual([2, 2, 2, 1]);
    expect(pass.byPage[0]).toEqual(truthIds.slice(0, 2));
    expect(pass.byPage[1]).toEqual(truthIds.slice(2, 4));
    expect(pass.keys).toEqual(truthIds);
    expect(Number(pass.totals[0])).toBe(items.length);
  });

  it("filters a string attribute by exact value, not by substring", async () => {
    const args = {
      connectionId: exposed.id,
      database: region,
      schema: region,
      table,
    };
    const ids = async (column: string, operator: string, value: string) =>
      (
        await allPagesOf(
          stack,
          { ...args, filters: [{ column, operator, value }] },
          100,
          "id",
        )
      ).keys.sort();
    const where = (test: (item: (typeof items)[number]) => boolean) =>
      items
        .filter(test)
        .map((item) => item.id)
        .sort();
    expect(await ids("status", "like", "active")).toEqual(where(() => true));
    expect(await ids("status", "eq", "active")).toEqual(
      where((item) => item.status === "active"),
    );
    expect(await ids("status", "neq", "active")).toEqual(
      where((item) => item.status !== "active"),
    );
    expect(await ids("status", "in", "inactive, gone")).toEqual(
      where((item) => item.status === "inactive"),
    );
    expect(await ids("pk", "eq", "tenant-1")).toEqual(
      where((item) => item.pk === "tenant-1"),
    );
    expect(await ids("pk", "eq", "tenant-")).toEqual([]);
  });

  it("runs a filtered Scan and returns the items the server returns", async () => {
    const filter = {
      FilterExpression: "#s = :s",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: { ":s": { S: "active" } },
    };
    const truth = await scanned(filter);
    expect(truth).toHaveLength(4);
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: JSON.stringify({ TableName: table, ...filter }),
    });
    expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
    expect(cellsOf(reply, ["id", "pk", "sk", "name", "status"])).toEqual(
      truth.map((item) => [
        String(item.id),
        String(item.pk),
        String(item.sk),
        String(item.name),
        String(item.status),
      ]),
    );
  });

  it("refuses every write to an existing item and leaves the table unchanged", async () => {
    const before = await checksum();
    const key = { pk: { S: items[0].pk }, sk: { N: String(items[0].sk) } };
    const read = await stack.call("run_query", {
      connectionId: exposed.id,
      query: JSON.stringify({
        TableName: table,
        Key: key,
        ConsistentRead: true,
      }),
    });
    expect(read.isError, JSON.stringify(dataOf(read))).toBe(false);
    expect(cellsOf(read, ["id"])).toEqual([[items[0].id]]);

    const writes = [
      { TableName: table, Item: { ...key, id: { S: "agent" } } },
      { TableName: table, Key: key, ReturnValues: "ALL_OLD" },
      {
        TableName: table,
        Key: key,
        UpdateExpression: "SET flag = :v",
        ExpressionAttributeValues: { ":v": { S: "y" } },
      },
      {
        RequestItems: {
          [table]: [{ DeleteRequest: { Key: key } }],
        },
      },
      {
        TransactItems: [{ Delete: { TableName: table, Key: key } }],
      },
    ];
    for (const write of writes) {
      const reply = await stack.call("run_query", {
        connectionId: exposed.id,
        query: JSON.stringify(write),
      });
      expect(reply.isError, JSON.stringify(write)).toBe(true);
      expect(dataOf(reply), JSON.stringify(write)).toEqual({
        error: READ_ONLY_REFUSAL,
      });
    }
    expect(await checksum()).toBe(before);
  });

  it("answers a wrong port with no host, port or secret", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPort.id,
    });
    expect(reply.isError).toBe(true);
    expect(String(dataOf(reply).error)).toContain("refused the connection");
    expect(reply.text).not.toMatch(/8099|127\.0\.0\.1|localhost/);
  });
});

interface NoSqlWriteCase {
  engine: string;
  connection: StoredConnectionConfig;
  setUp(): Promise<void>;
  tearDown(): Promise<void>;
  state(): Promise<string>;
  approved: { statement: string; applied(): Promise<boolean> };
  destructive: string;
  ddl?: { statement: string; exists(): Promise<boolean> };
  outcomes?: Array<{
    title: string;
    run(
      execute: (statement: string) => Promise<McpToolReply>,
      context: {
        query(query: string): Promise<McpToolReply>;
        asked: McpWriteConfirmationRequest[];
        setOperationTimeout(seconds: number | undefined): void;
      },
    ): Promise<void>;
  }>;
}

function registerNoSqlWriteCase(build: () => NoSqlWriteCase): void {
  const spec = build();
  liveDescribe(`MCP writes live on ${spec.engine}`, () => {
    const { connection } = spec;
    const readOnly = {
      ...connection,
      id: `${connection.id}-read`,
      name: `${connection.name} read`,
      mcpAccess: "readOnly",
    } as StoredConnectionConfig;
    let stack: McpStack;
    const asked: McpWriteConfirmationRequest[] = [];
    let answer = true;
    const execute = (statement: string, connectionId = connection.id) =>
      stack.call("execute_write", { connectionId, statement });

    beforeAll(async () => {
      await spec.setUp();
      stack = await startMcpStack([connection, readOnly]);
      setMcpWriteConfirmation(async (request) => {
        asked.push(request);
        return answer;
      });
    }, 120_000);

    afterAll(async () => {
      setMcpWriteConfirmation(undefined);
      await stack?.dispose();
      await spec.tearDown();
    });

    it("refuses a read-only exposed connection without asking", async () => {
      asked.length = 0;
      const before = await spec.state();

      const reply = await execute(spec.destructive, readOnly.id);

      expect(reply.data).toEqual({
        error: `Connection "${readOnly.name}" is not enabled for MCP writes.`,
      });
      expect(asked).toEqual([]);
      expect(await spec.state()).toBe(before);
    });

    it("runs an approved write exactly once and records it in history", async () => {
      answer = true;
      asked.length = 0;

      const reply = await execute(spec.approved.statement);

      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data.outcome).toBe("applied");
      expect(asked.map((request) => request.statement)).toEqual([
        spec.approved.statement,
      ]);
      expect(asked[0].operations?.items).toHaveLength(1);
      expect(await spec.approved.applied()).toBe(true);
      expect(stack.manager.getHistory()).toContainEqual(
        expect.objectContaining({
          connectionId: connection.id,
          sql: spec.approved.statement,
        }),
      );
    });

    it("changes nothing when the user cancels", async () => {
      answer = false;
      const before = await spec.state();

      const reply = await execute(spec.destructive);

      expect(reply.data).toEqual({
        error: "The user did not confirm the write. Nothing ran.",
      });
      expect(await spec.state()).toBe(before);
    });

    const ddl = spec.ddl;
    if (ddl) {
      it("refreshes the schema after a write that changes it", async () => {
        answer = true;
        const refreshed: Array<string | undefined> = [];
        const subscription = stack.manager.onDidRefreshSchemas((id) =>
          refreshed.push(id),
        );
        try {
          const reply = await execute(ddl.statement);

          expect(reply.isError, reply.text).toBe(false);
          expect(reply.data).toMatchObject({
            outcome: "applied",
            schemaRefreshed: true,
          });
          expect(refreshed).toContain(connection.id);
          expect(await ddl.exists()).toBe(true);
        } finally {
          subscription.dispose();
        }
      });
    }

    for (const outcome of spec.outcomes ?? []) {
      it(outcome.title, async () => {
        answer = true;
        asked.length = 0;
        await outcome.run((statement) => execute(statement), {
          query: (query) =>
            stack.call("run_query", { connectionId: connection.id, query }),
          asked,
          setOperationTimeout: (seconds) =>
            stack.store.setTimeoutSettings({
              dbOperationTimeoutSeconds: seconds,
            }),
        });
      });
    }
  });
}

registerNoSqlWriteCase(() => {
  const prefix = "mcp_writes_";
  const database = `${prefix}${RUN}`;
  const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;
  const native = new MongoClient(uri);
  const db = () => native.db(database);
  return {
    engine: "MongoDB",
    connection: {
      id: "live-mongodb-writes",
      name: "Writable MongoDB",
      type: "mongodb",
      connectionUri: uri,
      database,
      directConnection: true,
      mcpAccess: "readWrite",
    },
    async setUp() {
      await native.connect();
      await db()
        .collection("probe")
        .insertMany([{ _id: "seed-1" as never, note: "seed" }]);
    },
    async tearDown() {
      await db()
        .dropDatabase()
        .catch(() => undefined);
      await native.close().catch(() => undefined);
    },
    async state() {
      const names = (await db().listCollections().toArray())
        .map((c) => c.name)
        .sort();
      const docs = await db().collection("probe").find({}).toArray();
      return `${names.join(",")}|${sha(sortedJson(docs).join("\n"))}`;
    },
    approved: {
      statement: `db.probe.insertOne({ _id: "approved-1", note: "approved" })`,
      applied: async () =>
        (await db()
          .collection("probe")
          .countDocuments({ _id: "approved-1" as never })) === 1,
    },
    destructive: "db.probe.deleteMany({})",
    outcomes: [
      {
        title:
          "reports an ordered insert the server answered with a write error as partial, with its counts and the item's error",
        async run(execute) {
          const reply = await execute(
            `db.probe.insertMany([{ _id: "ordered-1" }, { _id: "seed-1" }, { _id: "ordered-3" }])`,
          );

          expect(reply.isError).toBe(true);
          expect(reply.data).toMatchObject({
            outcome: "partial",
            affectedRows: 1,
            counts: { insertedCount: 1, writeErrors: 1 },
            itemErrors: [
              {
                index: 1,
                code: 11000,
                message: expect.stringMatching(/^E11000 duplicate key error/),
              },
            ],
          });
          const ids = (await db().collection("probe").find({}).toArray()).map(
            (doc) => String(doc._id),
          );
          expect(ids).toContain("ordered-1");
          expect(ids).not.toContain("ordered-3");
        },
      },
    ],
    ddl: {
      statement: `db.createCollection("probe_created")`,
      exists: async () =>
        (await db().listCollections({ name: "probe_created" }).toArray())
          .length === 1,
    },
  };
});

registerNoSqlWriteCase(() => {
  const dbIndex = 12;
  const native = createRedisClient({
    url: `redis://:redis_pass123@127.0.0.1:6379/${dbIndex}`,
  });
  native.on("error", () => undefined);
  const key = (name: string) => `mcpw:${RUN}:${name}`;
  const newPrefixKey = `mcpw-new-${RUN}:key`;
  const ownedKeys = async () => [
    ...(await native.keys(key("*"))),
    newPrefixKey,
  ];
  return {
    engine: "Redis",
    connection: {
      id: "live-redis-writes",
      name: "Writable Redis",
      type: "redis",
      host: "127.0.0.1",
      port: 6379,
      password: "redis_pass123",
      database: String(dbIndex),
      mcpAccess: "readWrite",
    },
    async setUp() {
      await native.connect();
      await native.sendCommand(["SET", key("seed"), "seed"]);
    },
    async tearDown() {
      if (native.isOpen) {
        try {
          await vi.waitFor(() => native.ping(), { timeout: 6000 });
          await native.del(await ownedKeys());
        } finally {
          await native.close();
        }
      }
    },
    async state() {
      const names = (await ownedKeys()).sort();
      const values = [];
      for (const name of names) {
        values.push(
          `${name}=${String(await native.sendCommand(["GET", name]))}`,
        );
      }
      return values.join("\n");
    },
    approved: {
      statement: `SET ${key("approved")} approved`,
      applied: async () =>
        String(await native.sendCommand(["GET", key("approved")])) ===
        "approved",
    },
    destructive: `DEL ${key("seed")}`,
    ddl: {
      statement: `SET ${newPrefixKey} value`,
      exists: async () =>
        String(await native.sendCommand(["GET", newPrefixKey])) === "value",
    },
    outcomes: [
      {
        title:
          "runs a write in the configured database even after another write selected a different one",
        async run(execute) {
          const other = createRedisClient({
            url: "redis://:redis_pass123@127.0.0.1:6379/1",
          });
          other.on("error", () => undefined);
          await other.connect();
          try {
            expect((await execute("SELECT 1")).data.outcome).toBe("applied");
            const reply = await execute(`SET ${key("selected")} here`);

            expect(reply.data.outcome).toBe("applied");
            expect(
              String(await native.sendCommand(["GET", key("selected")])),
            ).toBe("here");
            expect(await other.sendCommand(["EXISTS", key("selected")])).toBe(
              0,
            );
          } finally {
            await other.sendCommand(["DEL", key("selected")]);
            await other.close();
          }
        },
      },
      {
        title:
          "reports a script the time limit stopped after a change as partial, with the blocked command unknown",
        async run(execute, { setOperationTimeout }) {
          setOperationTimeout(1);
          try {
            const reply = await execute(
              `INCR ${key("counted")}\nBLPOP ${key("never")} 0`,
            );

            expect(reply.data).toMatchObject({
              outcome: "partial",
              statements: [{ statement: 2, status: "unknown" }],
              error: expect.stringMatching(
                /^The outcome of Redis statement 2 of 2 is unknown\./,
              ),
            });
            expect(
              String(await native.sendCommand(["GET", key("counted")])),
            ).toBe("1");
          } finally {
            setOperationTimeout(undefined);
          }
        },
      },
    ],
  };
});

registerNoSqlWriteCase(() => {
  const prefix = "mcp-writes-";
  const index = `${prefix}${RUN}`;
  const ddlIndex = `${index}-created`;
  const native = new ElasticsearchClient({
    node: "http://127.0.0.1:9200",
    headers: {
      accept: "application/vnd.elasticsearch+json; compatible-with=8",
      "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
    },
  });
  return {
    engine: "Elasticsearch",
    connection: {
      id: "live-elasticsearch-writes",
      name: "Writable Elasticsearch",
      type: "elasticsearch",
      host: "127.0.0.1",
      port: 9200,
      mcpAccess: "readWrite",
    },
    async setUp() {
      await native.indices.create({
        index,
        settings: { number_of_shards: 1, number_of_replicas: 0 },
      });
      await native.index({
        index,
        id: "seed-1",
        document: { note: "seed" },
        refresh: true,
      });
    },
    async tearDown() {
      await native.indices
        .delete({ index: [index, ddlIndex], ignore_unavailable: true })
        .catch(() => undefined);
      await native.close().catch(() => undefined);
    },
    async state() {
      const exists = await native.indices.exists({ index });
      if (!exists) return "missing";
      await native.indices.refresh({ index });
      const hits = await native.search({
        index,
        size: 100,
        query: { match_all: {} },
        sort: ["_doc"],
      });
      return sha(
        sortedJson(hits.hits.hits.map((hit) => [hit._id, hit._source])).join(
          "\n",
        ),
      );
    },
    approved: {
      statement: `PUT /${index}/_doc/approved-1?refresh=true\n{"note":"approved"}`,
      applied: async () =>
        (await native.get({ index, id: "approved-1" })).found === true,
    },
    destructive: `DELETE /${index}`,
    outcomes: [
      {
        title:
          "answers a delete of a missing document with 0 rows, alone and in a script, and says what a rejected request did",
        async run(execute) {
          const missing = await execute(`DELETE /${index}/_doc/never-there`);
          expect(missing.isError, missing.text).toBe(false);
          expect(missing.data).toMatchObject({
            outcome: "applied",
            affectedRows: 0,
            columns: ["result", "index", "id"],
            rows: [["not_found", index, "never-there"]],
          });

          const script = await execute(
            [
              `PUT /${index}/_doc/script-a?refresh=true\n{"note":"a"}`,
              `DELETE /${index}/_doc/never-there`,
              `PUT /${index}/_doc/script-b?refresh=true\n{"note":"b"}`,
            ].join("\n"),
          );
          expect(script.isError, script.text).toBe(false);
          expect(script.data).toMatchObject({
            outcome: "applied",
            affectedRows: 2,
          });
          expect(
            (await native.exists({ index, id: "script-b" })) === true,
          ).toBe(true);

          const conflict = await execute(
            `PUT /${index}/_doc/seed-1?op_type=create\n{"note":"again"}`,
          );
          expect(conflict.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(/version_conflict_engine_exception/),
            note: "The database reported this error. Nothing took effect: Elasticsearch rejected the request, which changes a single document or creates a single index as a whole.",
          });

          const partial = await execute(
            [
              `PUT /${index}/_doc/script-c\n{"note":"c"}`,
              `PUT /${index}/_doc/seed-1?op_type=create\n{"note":"again"}`,
            ].join("\n"),
          );
          expect(partial.data).toMatchObject({
            outcome: "partial",
            databaseError: expect.stringMatching(
              /version_conflict_engine_exception/,
            ),
          });
        },
      },
    ],
    ddl: {
      statement: `PUT /${ddlIndex}\n{"settings":{"number_of_shards":1,"number_of_replicas":0}}`,
      exists: () => native.indices.exists({ index: ddlIndex }),
    },
  };
});

registerNoSqlWriteCase(() => {
  const region = "us-east-1";
  const tablePrefix = "McpWrites";
  const table = `${tablePrefix}${RUN}`;
  const native = new DynamoDBClient({
    region,
    endpoint: "http://127.0.0.1:8000",
    credentials: { accessKeyId: "rapidb", secretAccessKey: "rapidb-secret" },
  });
  async function dropTable(name: string): Promise<void> {
    try {
      await native.send(new DeleteTableCommand({ TableName: name }));
      await waitUntilTableNotExists(
        { client: native, maxWaitTime: 30 },
        { TableName: name },
      );
    } catch (error) {
      if ((error as Error).name !== "ResourceNotFoundException") throw error;
    }
  }
  async function items(): Promise<Record<string, unknown>[]> {
    const page = await native.send(
      new ScanCommand({ TableName: table, ConsistentRead: true }),
    );
    return (page.Items ?? []).map((item) => unmarshall(item));
  }
  return {
    engine: "DynamoDB",
    connection: {
      id: "live-dynamodb-writes",
      name: "Writable DynamoDB",
      type: "dynamodb",
      awsRegion: region,
      endpoint: "http://127.0.0.1:8000",
      awsAccessKeyId: "rapidb",
      awsSecretAccessKey: "rapidb-secret",
      mcpAccess: "readWrite",
    },
    async setUp() {
      await native.send(
        new CreateTableCommand({
          TableName: table,
          BillingMode: "PAY_PER_REQUEST",
          AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
          KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
        }),
      );
      await waitUntilTableExists(
        { client: native, maxWaitTime: 30 },
        { TableName: table },
      );
      await native.send(
        new BatchWriteItemCommand({
          RequestItems: {
            [table]: [
              {
                PutRequest: { Item: marshall({ pk: "seed-1", note: "seed" }) },
              },
            ],
          },
        }),
      );
    },
    async tearDown() {
      await dropTable(table).catch(() => undefined);
      native.destroy();
    },
    async state() {
      return sha(sortedJson(await items()).join("\n"));
    },
    approved: {
      statement: JSON.stringify({
        TableName: table,
        Item: { pk: { S: "approved-1" }, note: { S: "approved" } },
      }),
      applied: async () =>
        (await items()).filter((item) => item.pk === "approved-1").length === 1,
    },
    destructive: JSON.stringify({
      TableName: table,
      Key: { pk: { S: "seed-1" } },
      ReturnValues: "ALL_OLD",
    }),
    outcomes: [
      {
        title:
          "keeps the first DynamoDB batch's known counts if a later request fails",
        async run(execute) {
          const batch = (tableName: string, id: string) =>
            JSON.stringify({
              RequestItems: {
                [tableName]: [{ PutRequest: { Item: { pk: { S: id } } } }],
              },
            });
          const reply = await execute(
            [
              batch(table, "first-e2"),
              batch(`${table}Missing`, "second-e2"),
              batch(table, "third-e2"),
            ].join("\n"),
          );
          expect(reply.data).toMatchObject({
            outcome: "unknown",
            processedWriteRequests: 1,
            failedStatement: { number: 2, of: 3 },
            statements: [
              {
                statement: 1,
                status: "processed",
                counts: { processedWriteRequests: 1 },
              },
              { statement: 2, status: "failed" },
            ],
          });
          const keys = (await items()).map(({ pk }) => pk);
          expect(keys).toContain("first-e2");
          expect(keys).not.toContain("third-e2");
        },
      },
    ],
  };
});
