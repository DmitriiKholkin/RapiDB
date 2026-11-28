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
import { Admin, Collection, MongoClient } from "mongodb";
import { createClient as createRedisClient } from "redis";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  REDIS_QUICKLIST_PREFLIGHT_BYTES,
  REDIS_QUICKLIST_READ,
} from "../../src/extension/dbDrivers/redis";
import { MCP_LIMITS } from "../../src/extension/mcp/mcpLimits";
import {
  type McpWriteConfirmationRequest,
  setMcpWriteConfirmation,
} from "../../src/extension/mcp/mcpWriteConfirmation";
import { TableReadService } from "../../src/extension/table/tableReadService";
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

/**
 * The NoSQL engines through MCP, each answer compared with the engine's own
 * client. Runs with the other NoSQL live checks: RAPIDB_LIVE_NOSQL=1, with
 * the compose services up.
 *
 * Every engine gets fixtures of this run's own, written with the native
 * client into a namespace nothing else uses (a MongoDB database, a Redis
 * logical database, Elasticsearch indices, a DynamoDB table) and removed
 * afterwards. A killed run may leave fixtures; never sweep another run's
 * namespace. Redis's read matrix needs an empty, reserved DB 11 and sole
 * access to this test server (it measures wire traffic and changes CONFIG).
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
// Connections that fail take the driver's own connect timeout to say so.
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

// Part of every fixture name of this run.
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

// run_query names its columns as strings; read_table as { name, type } objects.
function columnNames(reply: { data: Record<string, unknown> }): string[] {
  return (
    (dataOf(reply).columns as Array<string | { name: string }>) ?? []
  ).map((column) => (typeof column === "string" ? column : column.name));
}

/** Keys of one MCP read_table pass over every page, in the page order. */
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
    byPage.push(rowsOf(reply).map((row) => String(row[index])));
    if (dataOf(reply).hasMore !== true) break;
  }
  return { keys: byPage.flat(), byPage, totals };
}

/** The named columns of each row of a reply, as text, in the reply's order. */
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

/** One value of one row read whole with read_table and valueOffset. */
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

// What a connection that cannot be opened answers: its RapiDB name and
// nothing about the host, port, user or password behind it.
function couldNotBeOpened(connection: StoredConnectionConfig) {
  return `Connection "${connection.name}" could not be opened. Connect it in RapiDB to see the reason.`;
}

function notFound(connectionId: string) {
  return `Connection "${connectionId}" was not found or is not enabled for MCP.`;
}

// ---------------------------------------------------------------------------
// MongoDB
// ---------------------------------------------------------------------------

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
  const wrongPort: StoredConnectionConfig = {
    ...exposed,
    id: "live-mongodb-wrong-port",
    connectionUri: uri.replace(":27017/", ":27099/"),
  };
  // More documents than one default page, and than two pages of 100.
  const peopleCount = 250;
  const categories = ["tools", "toys", "books", "garden"];
  let stack: McpStack;
  let native: MongoClient;

  const db = () => native.db(database);

  async function checksum(): Promise<string> {
    // system.* namespaces are not user data.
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
      wrongPort,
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

  it("rejects invalid schemas and distinguishes a missing collection from an empty one", async () => {
    const base = { connectionId: exposed.id, database, schema: database };
    for (const tool of [
      "list_objects",
      "describe_table",
      "read_table",
    ] as const) {
      const wrong = await stack.call(tool, {
        ...base,
        schema: "nonsense",
        ...(tool === "list_objects" ? {} : { table: "people" }),
      });
      expect(wrong.isError, wrong.text).toBe(true);
      expect(wrong.data.error).toMatch(/schema.*list_schemas/i);
    }
    await db().createCollection("empty_round_j");
    try {
      for (const tool of ["describe_table", "read_table"] as const) {
        const missing = await stack.call(tool, {
          ...base,
          table: "missing_round_j",
        });
        expect(missing.isError, missing.text).toBe(true);
        expect(missing.data.error).toMatch(/not found.*list_objects/i);
        const empty = await stack.call(tool, {
          ...base,
          table: "empty_round_j",
        });
        expect(empty.isError, empty.text).toBe(false);
      }
    } finally {
      await db().collection("empty_round_j").drop();
    }
  });

  it("lists only the exposed MongoDB connections, and hidden and unknown ids answer alike", async () => {
    const listed = await stack.call("list_connections");
    const ids = (dataOf(listed).connections as Array<{ id: string }>).map(
      (c) => c.id,
    );
    expect(ids.sort()).toEqual(
      [
        "live-mongodb",
        "live-mongodb-wrong-password",
        "live-mongodb-wrong-port",
      ].sort(),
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

  it("lists the databases exactly as the server's own catalog does", async () => {
    const truth = (await native.db().admin().listDatabases()).databases.map(
      (d) => d.name,
    );
    expect(truth).toContain(database);
    const reply = await stack.call("list_databases", {
      connectionId: exposed.id,
    });
    expect(reply.isError).toBe(false);
    expect([...(dataOf(reply).databases as string[])].sort()).toEqual(
      [...truth].sort(),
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
    // The same names the server's own catalog has, without system.*.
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
    ).map((doc) => doc._id.toHexString());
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

    // Numeric-looking strings stay strings: 100 is not 1000 or 2100.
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

  it("accepts empty and all-space exact values on a numeric-first mixed field", async () => {
    const collection = db().collection("mixed_blank");
    try {
      await collection.insertMany([
        { v: 7, id: "number" },
        { v: "", id: "blank" },
        { v: "  ", id: "spaces" },
      ]);
      for (const [value, id] of [
        ["", "blank"],
        ["  ", "spaces"],
      ]) {
        const reply = await stack.call("read_table", {
          connectionId: exposed.id,
          database,
          schema: database,
          table: collection.collectionName,
          columns: ["id"],
          filters: [{ column: "v", operator: "eq", value }],
        });
        expect(reply.isError, reply.text).toBe(false);
        expect(reply.data.rows).toEqual([[id]]);
      }
    } finally {
      await collection.drop();
    }
  });

  it("returns the real page and a note if the MongoDB count fails", async () => {
    const count = vi
      .spyOn(Collection.prototype, "countDocuments")
      .mockRejectedValueOnce(new Error("count denied"));
    try {
      const reply = await stack.call("read_table", {
        connectionId: exposed.id,
        database,
        schema: database,
        table: "people",
        pageSize: 2,
        includeTotalCount: true,
      });
      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data).toMatchObject({
        rowCount: 2,
        hasMore: true,
        nextOffset: 2,
        notes: [expect.stringContaining("row count could not be read")],
      });
      expect(reply.data).not.toHaveProperty("totalCount");
    } finally {
      count.mockRestore();
    }
  });

  it("marks the configured-database fallback when MongoDB cannot list databases", async () => {
    const list = vi
      .spyOn(Admin.prototype, "listDatabases")
      .mockRejectedValueOnce(new Error("denied"));
    try {
      const reply = await stack.call("list_databases", {
        connectionId: exposed.id,
      });
      expect(reply.data).toMatchObject({
        databases: [database],
        truncated: true,
        truncationReasons: [expect.stringContaining("listDatabases failed")],
      });
    } finally {
      list.mockRestore();
    }
  });

  it("reports unavailable MongoDB indexes instead of an empty section", async () => {
    const indexes = vi
      .spyOn(Collection.prototype, "indexes")
      .mockRejectedValueOnce(new Error("denied"));
    try {
      const reply = await stack.call("describe_table", {
        connectionId: exposed.id,
        database,
        schema: database,
        table: "people",
      });
      expect(reply.isError).toBe(false);
      expect(reply.data).not.toHaveProperty("indexes");
      expect(reply.data.errors).toEqual([expect.stringContaining("indexes:")]);
    } finally {
      indexes.mockRestore();
    }
  });

  it("reports the MongoDB field and local-candidate limits as actionable refusals", async () => {
    const wide = db().collection("wide_read_limit");
    const many = db().collection("local_read_limit");
    try {
      await wide.insertOne(
        Object.fromEntries(
          Array.from({ length: 1024 }, (_, n) => [`f${n}`, n]),
        ),
      );
      await many.insertMany(
        Array.from({ length: 10001 }, (_, n) => ({ meta: { n } })),
      );
      const args = {
        connectionId: exposed.id,
        database,
        schema: database,
        pageSize: 1,
      };
      const shape = await stack.call("read_table", {
        ...args,
        table: wide.collectionName,
      });
      const candidates = await stack.call("read_table", {
        ...args,
        table: many.collectionName,
        filters: [{ column: "meta", operator: "like", value: "absent" }],
      });
      for (const [reply, reason] of [
        [shape, "1024 distinct fields"],
        [candidates, "10000 candidate documents"],
      ] as const) {
        expect(reply.isError, reply.text).toBe(true);
        expect(reply.text).toContain(reason);
        expect(reply.text).toContain("run_query");
      }
    } finally {
      await wide.drop();
      await many.drop();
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

  it("bounds a find at the default row count and marks it truncated", async () => {
    const total = await db().collection("people").countDocuments();
    expect(total).toBe(peopleCount);
    expect(total).toBeGreaterThan(MCP_LIMITS.defaultRows);
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: "db.people.find({})",
    });
    expect(reply.isError).toBe(false);
    expect(rowsOf(reply).length).toBe(MCP_LIMITS.defaultRows);
    expect(dataOf(reply).truncated).toBe(true);
    const full = await stack.call("run_query", {
      connectionId: exposed.id,
      query: "db.people.find({})",
      maxRows: 1000,
    });
    expect(rowsOf(full).length).toBe(total);
    expect(dataOf(full).truncated).toBe(false);
  });

  it("names the limit that was reached when a result is cut, and no other", async () => {
    const reasonsOf = (reply: { data: Record<string, unknown> }) =>
      ((dataOf(reply).truncationReasons as string[]) ?? []).join(" ");
    // The row limit of the call.
    const capped = await stack.call("run_query", {
      connectionId: exposed.id,
      query: "db.people.find({}).limit(200)",
      maxRows: 50,
    });
    expect(rowsOf(capped).length).toBe(50);
    expect(dataOf(capped).truncated).toBe(true);
    expect(reasonsOf(capped)).toContain("row limit of 50");
    // A limit of 1000 that 250 documents never reach is not named.
    const wide = await stack.call("run_query", {
      connectionId: exposed.id,
      query: "db.people.find({})",
      maxRows: 1000,
    });
    expect(wide.isError).toBe(false);
    expect(reasonsOf(wide)).not.toContain("row limit of 1000");
    // With an explicit limit every document comes back, and nothing is cut.
    const explicit = await stack.call("run_query", {
      connectionId: exposed.id,
      query: "db.people.find({}).limit(1000)",
      maxRows: 1000,
    });
    expect(rowsOf(explicit).length).toBe(peopleCount);
    expect(dataOf(explicit).truncated).toBe(false);
  });

  it("marks a value longer than the cell limit as cut, with its full length", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query:
        'db.people.aggregate([{ "$limit": 1 }, { "$project": { "big": { "$literal": "' +
        "x".repeat(5000) +
        '" } } }])',
    });
    expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
    const column = columnNames(reply).indexOf("big");
    expect(column).toBeGreaterThan(-1);
    const cell = String(rowsOf(reply)[0]?.[column] ?? "");
    expect(cell).toMatch(/\[truncated: 5000 UTF-16 code units in total\]$/);
    expect(dataOf(reply).truncated).toBe(true);
    expect(
      ((dataOf(reply).truncationReasons as string[]) ?? []).join(" "),
    ).toContain("$substrCP");

    // The part the advice points to, read as it says.
    const part = await stack.call("run_query", {
      connectionId: exposed.id,
      query:
        'db.people.aggregate([{ "$limit": 1 }, { "$project": { "big": { "$literal": "' +
        `${"x".repeat(4990)}0123456789` +
        '" } } }, { "$project": { "part": { "$substrCP": ["$big", 4990, 500] } } }])',
    });
    expect(part.isError, JSON.stringify(dataOf(part))).toBe(false);
    expect(rowsOf(part)[0]?.[columnNames(part).indexOf("part")]).toBe(
      "0123456789",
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

      // The cut and the parts count the same text.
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

  it("cannot read a document larger than 2 MiB with read_table, and $substrCP still reads its field", async () => {
    const big = `${"y".repeat(2_500_000)}0123456789`;
    await db()
      .collection("huge_values")
      .insertOne({ _id: "huge-1" as never, big });
    try {
      const reply = await stack.call("read_table", {
        connectionId: exposed.id,
        database,
        schema: database,
        table: "huge_values",
        columns: ["big"],
        valueOffset: 2_500_000,
      });
      expect(reply.isError).toBe(true);
      const part = await stack.call("run_query", {
        connectionId: exposed.id,
        query:
          'db.huge_values.aggregate([{ "$project": { "part": { "$substrCP": ["$big", 2500000, 500] } } }])',
      });
      expect(part.isError, JSON.stringify(dataOf(part))).toBe(false);
      expect(rowsOf(part)[0]?.[columnNames(part).indexOf("part")]).toBe(
        "0123456789",
      );
    } finally {
      await db().collection("huge_values").drop();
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

  it("returns the server's own error text for a bad operator, verbatim", async () => {
    const query = "db.people.find({ $bogus: 1 })";
    let truth = "";
    try {
      await db()
        .collection("people")
        .find({ $bogus: 1 } as never)
        .toArray();
    } catch (error) {
      truth = (error as Error).message;
    }
    expect(truth).toContain("$bogus");
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query,
    });
    expect(reply.isError).toBe(true);
    expect(String(dataOf(reply).error)).toBe(truth);
  });

  it("says so when the time limit a query set for itself ends it", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query:
        'db.people.find({ $where: "sleep(50) || true" }, {}, { maxTimeMS: 200 })',
    });
    expect(reply.isError).toBe(true);
    expect(dataOf(reply)).toEqual({
      error:
        "The operation ran into the time limit set for it in the request (maxTimeMS) before it finished.",
    });
  });

  it("answers a wrong password and a wrong port with no host, port or secret", async () => {
    for (const id of [wrongPassword.id, wrongPort.id]) {
      const reply = await stack.call("list_databases", { connectionId: id });
      expect(reply.isError, id).toBe(true);
      expect(reply.text, id).not.toMatch(
        /27099|127\.0\.0\.1|localhost|mongo_pass123|wrong_pw_zq|authentication failed/i,
      );
    }
  });

  it("answers a wrong password with the sentence that names the connection only", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPassword.id,
    });
    expect(reply.data).toEqual({ error: couldNotBeOpened(wrongPassword) });
  });
});

// ---------------------------------------------------------------------------
// Redis
// ---------------------------------------------------------------------------

liveDescribe("MCP live matrix on Redis", () => {
  // A logical database of this suite's own: the others use 0 and 15.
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
  const wrongPort: StoredConnectionConfig = {
    ...exposed,
    id: "live-redis-wrong-port",
    port: 6399,
  };
  // A user whose ACL denies the read-only scripts.
  const noScripts: StoredConnectionConfig = {
    ...exposed,
    id: "live-redis-no-eval-ro",
    username: `rapidb_no_eval_ro_${RUN}`,
    password: "no_eval_ro_pw",
  };
  it("still describes and reads an empty Redis prefix", async () => {
    const base = {
      connectionId: exposed.id,
      database: dbName,
      schema: dbName,
      table: `empty-round-j-${RUN}`,
    };
    const described = await stack.call("describe_table", base);
    expect(described.isError, described.text).toBe(false);
    const page = await stack.call("read_table", base);
    expect(page.isError, page.text).toBe(false);
    expect(rowsOf(page)).toEqual([]);
  });
  // More keys than one page of 25, of every data type.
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
  let depthBefore = "0";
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
    const depth = await native.sendCommand([
      "CONFIG",
      "GET",
      "list-compress-depth",
    ]);
    depthBefore = String(
      Array.isArray(depth)
        ? depth[1]
        : (depth as unknown as Record<string, unknown>)["list-compress-depth"],
    );
    await native.sendCommand([
      "ACL",
      "SETUSER",
      String(noScripts.username),
      "reset",
      "on",
      `>${noScripts.password}`,
      "~*",
      "&*",
      "+@all",
      "-eval_ro",
      "-evalsha_ro",
    ]);
    stack = await startMcpStack([
      exposed,
      wrongPassword,
      wrongPort,
      noScripts,
      { ...exposed, id: "live-redis-hidden", mcpAccess: undefined },
    ]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
    try {
      if (ownsFixture) {
        const owned = (await keys()).filter((key) => key.split(":")[1] === RUN);
        if (owned.length) await native.del(owned);
        await native.sendCommand([
          "ACL",
          "DELUSER",
          String(noScripts.username),
        ]);
      }
    } finally {
      if (ownsFixture) await lockClient.del(lockKey);
      if (lockClient?.isOpen) await lockClient.close();
      if (native?.isOpen) await native.close();
    }
  });

  // Bytes the server has sent to all its clients.
  async function bytesSent(): Promise<number> {
    const info = String(await native.sendCommand(["INFO", "stats"]));
    return Number(/total_net_output_bytes:(\d+)/.exec(info)?.[1]);
  }

  // A list created while list-compress-depth was 1, whose compressed nodes
  // stay compressed after the setting is back at its value.
  async function compressedList(key: string, members: number): Promise<void> {
    await native.sendCommand(["CONFIG", "SET", "list-compress-depth", "1"]);
    try {
      await native.sendCommand(["RPUSH", key, "head"]);
      await native.sendCommand([
        "EVAL",
        "for i = 1, tonumber(ARGV[2]) do redis.call('RPUSH', KEYS[1], string.rep('a', tonumber(ARGV[1]))) end return 1",
        "1",
        key,
        String(1024 * 1024),
        String(members),
      ]);
      await native.sendCommand(["RPUSH", key, "tail"]);
    } finally {
      await native.sendCommand([
        "CONFIG",
        "SET",
        "list-compress-depth",
        depthBefore,
      ]);
    }
  }

  it("lists the keyspace databases as the server reports them", async () => {
    const info = String(await native.sendCommand(["INFO", "keyspace"]));
    const truth = info
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => /^db\d+:/.test(line))
      .map((line) => line.split(":")[0]);
    expect(truth).toContain(dbName);
    const reply = await stack.call("list_databases", {
      connectionId: exposed.id,
    });
    expect(reply.isError).toBe(false);
    // The same databases, with the connection's own one named first.
    const listed = dataOf(reply).databases as string[];
    expect(listed[0]).toBe(dbName);
    expect([...listed].sort()).toEqual([...truth].sort());
  });

  it("compares empty and all-space Redis values exactly despite blank-only samples", async () => {
    const table = `blank_${RUN}`;
    const empty = `${table}:empty`;
    const space = `${table}:space`;
    await native.mSet({ [empty]: "", [space]: " " });
    try {
      for (const [value, key] of [
        ["", empty],
        [" ", space],
      ]) {
        const reply = await stack.call("read_table", {
          connectionId: exposed.id,
          database: dbName,
          schema: dbName,
          table,
          columns: ["key", "value"],
          filters: [{ column: "value", operator: "eq", value }],
        });
        expect(reply.isError, JSON.stringify(reply)).toBe(false);
        expect(rowsOf(reply)).toEqual([[key, value]]);
      }
    } finally {
      await native.del([empty, space]);
    }
  });

  it("lists the all-keys table and one table for each key prefix", async () => {
    const reply = await stack.call("list_objects", {
      connectionId: exposed.id,
      database: dbName,
      schema: dbName,
    });
    expect(reply.isError).toBe(false);
    // The text before the first ":" of each key, as the explorer groups them.
    const prefixes = [
      ...new Set((await keys()).map((key) => key.split(":")[0])),
    ];
    expect(prefixes.sort()).toEqual(["hash", "list", "set", "str", "zset"]);
    expect(
      (dataOf(reply).objects as Array<{ name: string }>).map((o) => o.name),
    ).toEqual(["__rapidb:all-keys", ...prefixes]);
  });

  it("marks omitted non-UTF-8 keys and skips non-applicable DDL", async () => {
    const key = Buffer.concat([
      Buffer.from(`binary:${RUN}`),
      Buffer.from([0xff]),
    ]);
    await native.sendCommand(["SET", key, "owned"]);
    try {
      const listed = await stack.call("list_objects", {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
      });
      expect(listed.data).toMatchObject({
        truncated: true,
        truncationReasons: [expect.stringContaining("non-UTF-8 keys")],
      });
    } finally {
      await native.sendCommand(["DEL", key]);
    }
    const described = await stack.call("describe_table", {
      connectionId: exposed.id,
      database: dbName,
      schema: dbName,
      table: "str",
      includeDdl: true,
    });
    expect(described.isError).toBe(false);
    expect(described.data).not.toHaveProperty("ddl");
    expect(described.data).not.toHaveProperty("errors");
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

  it("filters the type column ignoring case and surrounding spaces", async () => {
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
          { ...args, filters: [{ column: "type", operator, value }] },
          100,
          "key",
        )
      ).keys.sort();
    const typed = async (test: (type: string) => boolean) => {
      const names: string[] = [];
      for (const key of await keys()) {
        if (test(String(await native.sendCommand(["TYPE", key])))) {
          names.push(key);
        }
      }
      return names;
    };
    expect(await matched("eq", " HASH ")).toEqual([hashKey]);
    expect(await matched("in", "List , zSet")).toEqual(
      [listKey, zsetKey].sort(),
    );
    expect(await matched("neq", "String")).toEqual(
      await typed((type) => type !== "string"),
    );
    expect(await matched("eq", "has")).toEqual([]);
  });

  it("refuses an unknown parameter before anything runs, and notes a * in like as text", async () => {
    const args = {
      connectionId: exposed.id,
      database: dbName,
      schema: dbName,
      table: "__rapidb:all-keys",
      columns: ["key"],
    };
    const readTable = vi.spyOn(stack.tools, "readTable");
    try {
      const limit = await stack.call("read_table", { ...args, limit: 10 });
      expect(limit.isError).toBe(true);
      expect(limit.text).toContain(
        'Unknown parameter "limit" (use "pageSize"), refused rather than ignored.',
      );
      const op = await stack.call("read_table", {
        ...args,
        filters: [{ column: "key", op: "eq", value: stringKeys[1] }],
      });
      expect(op.isError).toBe(true);
      expect(op.text).toContain(
        'filters.0: Unknown parameter "op" (use "operator")',
      );
      expect(readTable).not.toHaveBeenCalled();
    } finally {
      readTable.mockRestore();
    }

    const glob = await stack.call("read_table", {
      ...args,
      filters: [{ column: "key", operator: "like", value: `str:${RUN}:*` }],
    });
    expect(glob.isError, glob.text).toBe(false);
    expect(rowsOf(glob)).toEqual([]);
    expect(dataOf(glob).notes).toEqual([
      expect.stringContaining(
        "A like filter value contains % or *: like matches %, _ and * as literal characters, not wildcards",
      ),
    ]);
    const plain = await stack.call("read_table", {
      ...args,
      filters: [{ column: "key", operator: "like", value: `str:${RUN}:1` }],
    });
    expect(plain.isError, plain.text).toBe(false);
    expect(rowsOf(plain).length).toBeGreaterThan(0);
    expect(dataOf(plain).notes ?? []).not.toContainEqual(
      expect.stringContaining("A like filter value"),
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

  it("reads the rest of a long string key with GETRANGE, as the advice says", async () => {
    const key = `long:${RUN}`;
    const multibyte = `longmb:${RUN}`;
    await native.sendCommand(["SET", key, `${"x".repeat(500)}0123456789`]);
    await native.sendCommand(["SET", multibyte, "é".repeat(600)]);
    try {
      const cut = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `GET ${key}`,
      });
      expect(String(rowsOf(cut)[0]?.[0])).toMatch(
        /\[truncated: 510 UTF-16 code units in total\]$/,
      );
      expect(
        ((dataOf(cut).truncationReasons as string[]) ?? []).join(" "),
      ).toContain("GETRANGE <key> 500 999");

      const rest = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `GETRANGE ${key} 500 999`,
      });
      expect(rest.isError, JSON.stringify(dataOf(rest))).toBe(false);
      expect(rowsOf(rest)).toEqual([["0123456789"]]);

      // Two bytes per character: a range that ends inside one is binary.
      const split = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `GETRANGE ${multibyte} 0 4`,
      });
      expect(rowsOf(split)).toEqual([["RedisBinary(0xc3a9c3a9c3)"]]);
      const whole = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `GETRANGE ${multibyte} 0 5`,
      });
      expect(rowsOf(whole)).toEqual([["ééé"]]);
    } finally {
      await native.sendCommand(["DEL", key, multibyte]);
    }
  });

  it("reads a long string key and a long list whole through read_table and valueOffset", async () => {
    const stringKey = `longvo:${RUN}`;
    const listKey2 = `longlist:${RUN}`;
    const body = `x${"abc😀".repeat(1500)}`;
    // Small enough for the compact encoding the driver reads whole.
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

  it("reads a list outside the compact encoding whole through MCP and the Table Viewer", async () => {
    const key = `quicklist:${RUN}`;
    // 200 items of about 100 bytes: more than one listpack node holds.
    const items = Array.from(
      { length: 200 },
      (_, n) => `item ${String(n).padStart(3, "0")} ${"q".repeat(91)}`,
    );
    await native.sendCommand(["RPUSH", key, ...items]);
    try {
      expect(
        String(await native.sendCommand(["OBJECT", "ENCODING", key])),
      ).toBe("quicklist");
      const truth = await native.sendCommand(["LRANGE", key, "0", "-1"]);
      expect(truth).toEqual(items);

      const filters = [{ column: "key", operator: "like", value: key }];
      const cut = await stack.call("read_table", {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
        filters,
      });
      expect(cut.isError, JSON.stringify(dataOf(cut))).toBe(false);
      const cell = rowsOf(cut)[0]?.[0];
      // The value itself, cut, and not a RedisValueUnavailable marker.
      expect(JSON.stringify(cell)).not.toContain("RedisValue");
      expect(typeof cell).toBe("string");
      expect(cell).toMatch(/…\[truncated: \d+ UTF-16 code units in total\]$/);
      const whole = await readWhole(stack, {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
        filters,
      });
      expect(whole.calls).toBeGreaterThan(1);
      expect(JSON.parse(whole.text)).toEqual(truth);

      // The Table Viewer reads the same value through the same driver.
      if (!stack.manager.getDriver(exposed.id)) {
        await stack.manager.connectTo(exposed.id);
      }
      const page = await new TableReadService(stack.manager).getPage(
        exposed.id,
        dbName,
        dbName,
        "__rapidb:all-keys",
        1,
        25,
        [{ column: "key", operator: "like", value: key }],
        { column: "key", direction: "asc" },
      );
      expect(page.rows).toHaveLength(1);
      expect(page.rows[0]?.value).toBe(JSON.stringify(truth));
    } finally {
      await native.sendCommand(["DEL", key]);
    }
  });

  it("sends no member of a list whose members pass the limit, even with compressed nodes MEMORY USAGE undercounts", async () => {
    const key = `hidden:${RUN}:0`;
    const others = [1, 2, 3].map((n) => `hidden:${RUN}:${n}`);
    await compressedList(key, 50);
    for (const other of others) await compressedList(other, 20);
    try {
      expect(
        String(await native.sendCommand(["OBJECT", "ENCODING", key])),
      ).toBe("quicklist");
      const usage = async (name: string) =>
        Number(
          await native.sendCommand(["MEMORY", "USAGE", name, "SAMPLES", "0"]),
        );
      // MEMORY USAGE far below the members: 50 MiB are refused by the
      // quicklist preflight, 20 MiB pass it, and the script stops at the
      // first member past "head", which crosses 256 KiB.
      const keyUsage = await usage(key);
      expect(keyUsage).toBeGreaterThan(REDIS_QUICKLIST_PREFLIGHT_BYTES);
      expect(keyUsage).toBeLessThanOrEqual(1024 * 1024);
      for (const other of others)
        expect(await usage(other)).toBeLessThanOrEqual(
          REDIS_QUICKLIST_PREFLIGHT_BYTES,
        );
      const crossed = `RedisValueTooLarge(list, ${keyUsage} bytes)`;
      const stopped = `RedisValueTooLarge(list, more than ${256 * 1024} bytes)`;
      const bounded = async (read: () => Promise<unknown>) => {
        const before = await bytesSent();
        const result = await read();
        const sent = (await bytesSent()) - before;
        expect(sent).toBeLessThan(256 * 1024);
        return result;
      };
      if (!stack.manager.getDriver(exposed.id)) {
        await stack.manager.connectTo(exposed.id);
      }
      const service = new TableReadService(stack.manager);
      const viewerPage = (filters: unknown[]) =>
        service.getPage(
          exposed.id,
          dbName,
          dbName,
          "__rapidb:all-keys",
          1,
          25,
          filters as never,
          { column: "key", direction: "asc" },
        );

      // One key, filtered on its name, in the Table Viewer and through MCP.
      const one = (await bounded(() =>
        viewerPage([{ column: "key", operator: "like", value: key }]),
      )) as Awaited<ReturnType<typeof viewerPage>>;
      expect(JSON.stringify(one.rows[0]?.value)).toContain(crossed);
      const mcp = (await bounded(() =>
        stack.call("read_table", {
          connectionId: exposed.id,
          database: dbName,
          schema: dbName,
          table: "__rapidb:all-keys",
          columns: ["value"],
          filters: [{ column: "key", operator: "like", value: key }],
        }),
      )) as Awaited<ReturnType<typeof stack.call>>;
      expect(JSON.stringify(rowsOf(mcp)[0]?.[0])).toContain(crossed);

      // A page that holds all four, and a filter on the value, which reads
      // every value of the keyspace to compare it.
      const all = (await bounded(() =>
        viewerPage([
          { column: "key", operator: "like", value: `hidden:${RUN}:` },
        ]),
      )) as Awaited<ReturnType<typeof viewerPage>>;
      expect(all.rows.map((row) => JSON.stringify(row.value))).toEqual(
        [crossed, stopped, stopped, stopped].map((displayValue) =>
          JSON.stringify({ __rapidbRedisOversized: 1, displayValue }),
        ),
      );
      // It is refused, as for any value the driver does not read whole.
      const byValue = await bounded(() =>
        viewerPage([
          { column: "value", operator: "like", value: "no such value" },
        ]).catch((error: unknown) => error),
      );
      expect(String(byValue)).toContain(
        `Redis key '${key}' has a value beyond the table viewer read limit`,
      );
    } finally {
      await native.sendCommand(["DEL", key, ...others]);
    }
  });

  it("reads a list outside the compact encoding at its byte limit, and marks one byte more", async () => {
    const at = `bytes-at:${RUN}`;
    const over = `bytes-over:${RUN}`;
    const quarter = "m".repeat(64 * 1024);
    await native.sendCommand(["RPUSH", at, quarter, quarter, quarter, quarter]);
    await native.sendCommand([
      "RPUSH",
      over,
      quarter,
      quarter,
      quarter,
      `${quarter}m`,
    ]);
    try {
      for (const key of [at, over]) {
        expect(
          String(await native.sendCommand(["OBJECT", "ENCODING", key])),
        ).toBe("quicklist");
      }
      if (!stack.manager.getDriver(exposed.id)) {
        await stack.manager.connectTo(exposed.id);
      }
      const page = await new TableReadService(stack.manager).getPage(
        exposed.id,
        dbName,
        dbName,
        "__rapidb:all-keys",
        1,
        25,
        [{ column: "key", operator: "like", value: "bytes-" }],
        { column: "key", direction: "asc" },
      );
      const byKey = Object.fromEntries(
        page.rows
          .filter((row) => row.key === at || row.key === over)
          .map((row) => [row.key, row.value]),
      );
      expect(byKey[at]).toBe(
        JSON.stringify(await native.sendCommand(["LRANGE", at, "0", "-1"])),
      );
      // The read stopped at the limit: the marker gives it as a lower bound.
      expect(byKey[over]).toEqual({
        __rapidbRedisOversized: 1,
        displayValue: `RedisValueTooLarge(list, more than ${256 * 1024} bytes)`,
      });
    } finally {
      await native.sendCommand(["DEL", at, over]);
    }
  });

  it("stops the quicklist script itself at 1,000 entries and at 256 KiB", async () => {
    const atEntries = `entries-at:${RUN}`;
    const overEntries = `entries-over:${RUN}`;
    const atBytes = `script-bytes-at:${RUN}`;
    const overBytes = `script-bytes-over:${RUN}`;
    const items = (count: number) =>
      Array.from(
        { length: count },
        (_, n) => `entry ${String(n).padStart(4, "0")} ${"e".repeat(20)}`,
      );
    const quarter = "m".repeat(64 * 1024);
    await native.sendCommand(["RPUSH", atEntries, ...items(1000)]);
    await native.sendCommand(["RPUSH", overEntries, ...items(1001)]);
    await native.sendCommand([
      "RPUSH",
      atBytes,
      quarter,
      quarter,
      quarter,
      quarter,
    ]);
    await native.sendCommand([
      "RPUSH",
      overBytes,
      quarter,
      quarter,
      quarter,
      `${quarter}m`,
    ]);
    const script = (key: string) =>
      native.sendCommand(["EVAL_RO", REDIS_QUICKLIST_READ, "1", key]);
    try {
      for (const key of [atEntries, overEntries, atBytes, overBytes]) {
        expect(
          String(await native.sendCommand(["OBJECT", "ENCODING", key])),
        ).toBe("quicklist");
      }
      // The length is checked inside the script, before any member is read.
      expect(await script(overEntries)).toEqual([1001]);
      expect(await script(atEntries)).toEqual([
        1000,
        items(1000).join("").length,
        items(1000),
      ]);
      expect(await script(overBytes)).toEqual([4, 256 * 1024 + 1]);
      expect(await script(atBytes)).toEqual([
        4,
        256 * 1024,
        [quarter, quarter, quarter, quarter],
      ]);
    } finally {
      await native.sendCommand([
        "DEL",
        atEntries,
        overEntries,
        atBytes,
        overBytes,
      ]);
    }
  });

  it("reads a list outside the compact encoding with EVAL when the ACL denies EVAL_RO", async () => {
    const key = `noscript:${RUN}`;
    const members = Array.from(
      { length: 200 },
      (_, n) => `item ${n} ${"q".repeat(91)}`,
    );
    await native.sendCommand(["RPUSH", key, ...members]);
    try {
      const reply = await stack.call("read_table", {
        connectionId: noScripts.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
        filters: [{ column: "key", operator: "like", value: key }],
      });
      expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
      // The value is longer than the cut, so it comes back cut.
      const cell = String(rowsOf(reply)[0]?.[0]);
      expect(cell.startsWith(JSON.stringify(members).slice(0, 400))).toBe(true);
      expect(cell).toContain("[truncated:");
    } finally {
      await native.sendCommand(["DEL", key]);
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
      // Byte 3 (0xde) starts at 14 + 2 * 3.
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

  it("says which values a page's read budget left unread, and reads one alone", async () => {
    const keys = Array.from(
      { length: 20 },
      (_, n) => `notloaded:${RUN}:${String(n).padStart(2, "0")}`,
    );
    const big = "s".repeat(4 * 1024 * 1024 - 16);
    for (const key of keys) await native.sendCommand(["SET", key, big]);
    try {
      const args = {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["key", "value"],
        filters: [
          { column: "key", operator: "like", value: `notloaded:${RUN}:` },
        ],
        sort: { column: "key" },
      };
      const page = await stack.call("read_table", { ...args, pageSize: 20 });
      expect(page.isError, JSON.stringify(dataOf(page))).toBe(false);
      const unread = rowsOf(page).filter((row) =>
        JSON.stringify(row[1]).includes("RedisValueNotLoaded(string,"),
      );
      expect(unread.length).toBeGreaterThan(0);
      expect(dataOf(page).notes).toContain(
        "Some values are RedisValueNotLoaded(…) markers: this page's read budget ran out before they were read. Read such a row alone (eq on its key) or with a smaller pageSize.",
      );
      const alone = await stack.call("read_table", {
        ...args,
        columns: ["value"],
        filters: [
          { column: "key", operator: "like", value: String(unread[0]?.[0]) },
        ],
        valueOffset: 0,
      });
      expect(rowsOf(alone)[0]?.[0]).toMatchObject({
        start: 0,
        totalLength: big.length,
      });
      expect(dataOf(alone)).not.toHaveProperty("notes");
    } finally {
      await native.sendCommand(["DEL", ...keys]);
    }
  });

  it("returns a marker, not the value, for a list longer than the driver reads and for a stream", async () => {
    const key = `biglist:${RUN}`;
    const streamKey = `stream:${RUN}`;
    await native.sendCommand([
      "RPUSH",
      key,
      ...Array.from({ length: 1001 }, (_, n) => String(n)),
    ]);
    await native.sendCommand(["XADD", streamKey, "1-1", "field", "value"]);
    try {
      const stream = await stack.call("read_table", {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
        filters: [{ column: "key", operator: "like", value: streamKey }],
      });
      expect(JSON.stringify(rowsOf(stream)[0]?.[0])).toContain(
        "RedisValueUnavailable(stream, no byte-bounded read)",
      );
      const entries = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `XRANGE ${streamKey} - +`,
      });
      expect(entries.isError, JSON.stringify(dataOf(entries))).toBe(false);
      expect(JSON.stringify(rowsOf(entries))).toContain("value");
      const reply = await stack.call("read_table", {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
        table: "__rapidb:all-keys",
        columns: ["value"],
        filters: [{ column: "key", operator: "like", value: key }],
      });
      expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
      expect(JSON.stringify(rowsOf(reply)[0]?.[0])).toContain(
        "RedisValueTooLarge(list, 1001 entries)",
      );
      const tail = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `LRANGE ${key} 1000 1000`,
      });
      expect(rowsOf(tail)).toEqual([['["1000"]']]);
    } finally {
      await native.sendCommand(["DEL", key, streamKey]);
    }
  });

  it("answers a small list whole, with no limit named", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: `LRANGE ${listKey} 0 -1`,
    });
    expect(reply.isError).toBe(false);
    expect(rowsOf(reply)).toEqual([['["draft","published"]']]);
    expect(dataOf(reply).truncated).toBe(false);
    expect(dataOf(reply)).not.toHaveProperty("truncationReasons");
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
      // Match one known key so MCP does not truncate the JSON reply cell.
      // Even with an exact MATCH, an intermediate SCAN page can be empty.
      const scan = await stack.call("run_query", {
        connectionId: exposed.id,
        query: `SCAN ${cursor} MATCH ${stringKeys[0]} COUNT 100`,
      });
      expect(scan.isError).toBe(false);
      expect(dataOf(scan).truncated).toBe(false);
      expect(rowsOf(scan)).toEqual([[expect.any(String)]]);
      const [next, keys] = JSON.parse(String(rowsOf(scan)[0][0])) as [
        string,
        string[],
      ];
      expect(next).toMatch(/^\d+$/);
      expect(Array.isArray(keys)).toBe(true);
      for (const key of keys) found.add(key);
      cursor = next;
    } while (cursor !== "0");
    expect([...found]).toEqual([stringKeys[0]]);
  });

  it("marks database discovery incomplete when the Redis ACL denies INFO", async () => {
    await native.sendCommand([
      "ACL",
      "SETUSER",
      String(noScripts.username),
      "-info",
    ]);
    try {
      const reply = await stack.call("list_databases", {
        connectionId: noScripts.id,
      });
      expect(reply.isError).toBe(false);
      expect(dataOf(reply)).toMatchObject({
        databases: [dbName],
        truncated: true,
        truncationReasons: [
          "Redis database discovery is incomplete: INFO keyspace failed. Only the configured database is known.",
        ],
      });
    } finally {
      await native.sendCommand([
        "ACL",
        "SETUSER",
        String(noScripts.username),
        "+info",
      ]);
    }
  });

  it("lists the all-keys table first even before an uppercase prefix", async () => {
    const upper = `Upper:${RUN}`;
    await native.sendCommand(["SET", upper, "1"]);
    try {
      const reply = await stack.call("list_objects", {
        connectionId: exposed.id,
        database: dbName,
        schema: dbName,
      });
      expect(reply.isError).toBe(false);
      expect(
        (dataOf(reply).objects as Array<{ name: string }>).map((o) => o.name),
      ).toEqual([
        "__rapidb:all-keys",
        "Upper",
        "hash",
        "list",
        "set",
        "str",
        "zset",
      ]);
    } finally {
      await native.sendCommand(["DEL", upper]);
    }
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

  it("returns the server's own WRONGTYPE text, verbatim", async () => {
    let truth = "";
    try {
      await native.sendCommand(["GET", hashKey]);
    } catch (error) {
      truth = (error as Error).message;
    }
    expect(truth).toMatch(/^WRONGTYPE /);
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: `GET ${hashKey}`,
    });
    expect(reply.isError).toBe(true);
    expect(String(dataOf(reply).error)).toBe(truth);
  });

  it("answers a wrong password and a wrong port with no host, port or secret", async () => {
    for (const id of [wrongPassword.id, wrongPort.id]) {
      const reply = await stack.call("list_databases", { connectionId: id });
      expect(reply.isError, id).toBe(true);
      expect(reply.text, id).not.toMatch(
        /6399|127\.0\.0\.1|localhost|redis_pass123|wrong_pw_zq|WRONGPASS|NOAUTH/,
      );
    }
  });

  it("answers a wrong password with the sentence that names the connection only", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPassword.id,
    });
    expect(reply.data).toEqual({ error: couldNotBeOpened(wrongPassword) });
  });
});

// ---------------------------------------------------------------------------
// Elasticsearch
// ---------------------------------------------------------------------------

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
  // Enough documents for four pages of two.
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

  it("lists an index alias as a view and describes and reads it", async () => {
    const alias = `${people}-current`;
    const base = {
      connectionId: exposed.id,
      database: "default",
      schema: "indices",
    };
    await native.indices.putAlias({ index: people, name: alias });
    try {
      const listed = await stack.call("list_objects", {
        ...base,
        type: "view",
        nameContains: alias,
      });
      expect(listed.isError, listed.text).toBe(false);
      expect(listed.data.objects).toContainEqual({ name: alias, type: "view" });
      const described = await stack.call("describe_table", {
        ...base,
        table: alias,
      });
      expect(described.isError, described.text).toBe(false);
      const read = await stack.call("read_table", { ...base, table: alias });
      expect(read.isError, read.text).toBe(false);
      expect(rowsOf(read)).toHaveLength(peopleDocs.length);
      const statement = `PUT /${alias}/_doc/person-0\n{"n":999}`;
      expect(
        (
          await stack.call("run_query", {
            connectionId: exposed.id,
            query: statement,
          })
        ).isError,
      ).toBe(true);
      expect(
        (
          await stack.call("execute_write", {
            connectionId: exposed.id,
            statement,
          })
        ).isError,
      ).toBe(true);
      expect(
        (await native.get({ index: people, id: "person-0" }))._source,
      ).toEqual(peopleDocs[0].source);
    } finally {
      await native.indices.deleteAlias({ index: people, name: alias });
    }
  });

  it("rejects a nonexistent Elasticsearch index in both table tools", async () => {
    for (const tool of ["describe_table", "read_table"] as const) {
      const reply = await stack.call(tool, {
        connectionId: exposed.id,
        database: "default",
        schema: "indices",
        table: `${people}-missing`,
      });
      expect(reply.isError, reply.text).toBe(true);
      expect(reply.data.error).toMatch(/not found.*list_objects/i);
    }
  });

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

  it("answers a hidden connection exactly like an unknown one", async () => {
    const hidden = await stack.call("list_objects", {
      connectionId: "live-elasticsearch-hidden",
      database: "default",
      schema: "indices",
    });
    const unknown = await stack.call("list_objects", {
      connectionId: "no-such-zz",
      database: "default",
      schema: "indices",
    });
    expect(hidden.data.error).toBe(notFound("live-elasticsearch-hidden"));
    expect(hidden.text.split("live-elasticsearch-hidden").join("<id>")).toBe(
      unknown.text.split("no-such-zz").join("<id>"),
    );
  });

  it("answers the database and schema of the connection as the driver names them", async () => {
    const databases = await stack.call("list_databases", {
      connectionId: exposed.id,
    });
    expect(dataOf(databases).databases).toEqual(["default"]);
    const schemas = await stack.call("list_schemas", {
      connectionId: exposed.id,
      database: "default",
    });
    expect(dataOf(schemas).schemas).toEqual(["indices"]);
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
    // What a table read is on the server: a point in time, in shard order.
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

  it("leaves the Table Viewer's row token out of what MCP returns", async () => {
    const args = {
      connectionId: exposed.id,
      database: "default",
      schema: "indices",
      table: people,
    };
    const read = await stack.call("read_table", { ...args, pageSize: 2 });
    expect(read.isError, JSON.stringify(dataOf(read))).toBe(false);
    expect(columnNames(read)).toEqual(["_id", "_source"]);
    expect(read.text).not.toContain("_identity");

    // An offset inside a page also reads the next page and merges its columns.
    const inside = await stack.call("read_table", {
      ...args,
      pageSize: 2,
      offset: 1,
    });
    expect(inside.isError, JSON.stringify(dataOf(inside))).toBe(false);
    expect(columnNames(inside)).toEqual(["_id", "_source"]);
    expect(dataOf(inside).rowCount).toBe(2);
    expect(inside.text).not.toContain("_identity");

    const described = await stack.call("describe_table", args);
    expect(described.isError).toBe(false);
    expect(described.text).not.toContain("_identity");
    expect(
      (dataOf(described).columns as Array<{ name: string }>).map(
        ({ name }) => name,
      ),
    ).toEqual(["_id", "_source"]);

    const asked = await stack.call("read_table", {
      ...args,
      columns: ["_identity"],
    });
    expect(asked.isError).toBe(true);
    expect(dataOf(asked).error).toBe(
      '"columns" names no such column: ["_identity"]. The table\'s columns are ["_id","_source"].',
    );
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
    // Each hit is its id and its source document.
    const names = columnNames(reply);
    expect(names).toEqual(["_id", "_source"]);
    expect(
      rowsOf(reply).map(([id, source]) => [
        id,
        typeof source === "string" ? JSON.parse(source) : source,
      ]),
    ).toEqual(truth.hits.hits.map((hit) => [hit._id, hit._source]));
  });

  it("explains when the summary uses up maxRows before search hits", async () => {
    const body = { size: 2, aggs: { teams: { terms: { field: "team" } } } };
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: `POST /${people}/_search\n${JSON.stringify(body)}`,
      maxRows: 1,
    });
    expect(reply.isError, reply.text).toBe(false);
    expect(dataOf(reply).resultSets).toEqual([
      expect.objectContaining({ rowCount: 1, truncated: false }),
      expect.objectContaining({
        rows: [],
        rowCount: 0,
        truncated: true,
        truncationReasons: [
          "No rows returned: earlier result sets used up maxRows. Run a query for this result set on its own.",
        ],
      }),
    ]);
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

  it("answers a wrong port with no host, port or secret", async () => {
    const reply = await stack.call("list_databases", {
      connectionId: wrongPort.id,
    });
    expect(reply.isError).toBe(true);
    expect(reply.text).not.toMatch(/9299|127\.0\.0\.1|localhost|ECONNREFUSED/);
    expect(reply.data).toEqual({ error: couldNotBeOpened(wrongPort) });
  });
});

// ---------------------------------------------------------------------------
// DynamoDB
// ---------------------------------------------------------------------------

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

  it("explains the supported bare request bodies instead of accepting an operation wrapper", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: '{"PutItem":{"TableName":"Example","Item":{"id":{"S":"1"}}}}',
    });
    expect(reply.isError).toBe(true);
    expect(reply.data.error).toMatch(
      /bare.*PutItem.*BatchWriteItem.*TransactWriteItems/i,
    );
  });

  it("rejects a nonexistent DynamoDB table in both table tools", async () => {
    for (const tool of ["describe_table", "read_table"] as const) {
      const reply = await stack.call(tool, {
        connectionId: exposed.id,
        database: region,
        schema: region,
        table: `${table}Missing`,
      });
      expect(reply.isError, reply.text).toBe(true);
      expect(reply.data.error).toMatch(/not found.*list_objects/i);
    }
  });
  // Enough items for four pages of two, under a partition and a sort key.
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

  /** Every item of the fixture table, in the order a Scan returns them. */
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

  it("answers a hidden connection exactly like an unknown one", async () => {
    const hidden = await stack.call("list_objects", {
      connectionId: "live-dynamodb-hidden",
      database: region,
      schema: region,
    });
    const unknown = await stack.call("list_objects", {
      connectionId: "no-such-zz",
      database: region,
      schema: region,
    });
    expect(hidden.data.error).toBe(notFound("live-dynamodb-hidden"));
    expect(hidden.text.split("live-dynamodb-hidden").join("<id>")).toBe(
      unknown.text.split("no-such-zz").join("<id>"),
    );
  });

  it("answers the database and schema of the connection as the driver names them", async () => {
    const databases = await stack.call("list_databases", {
      connectionId: exposed.id,
    });
    expect(dataOf(databases).databases).toEqual([region]);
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

  it("returns RapiDB's refusal of a value a number attribute cannot take, after the metadata reads only", async () => {
    const send = vi.spyOn(DynamoDBClient.prototype, "send");
    try {
      const reply = await stack.call("read_table", {
        connectionId: exposed.id,
        database: region,
        schema: region,
        table,
        filters: [{ column: "sk", operator: "eq", value: "12abc" }],
      });
      expect(reply.isError).toBe(true);
      expect(JSON.parse(reply.text)).toEqual({
        error:
          'Invalid DynamoDB table filter: column "sk" requires a numeric value; received "12abc".',
      });
      // DescribeTable and the Scan that samples the attributes for the
      // column metadata; no read with the filter.
      const sent = send.mock.calls.map(
        ([command]) =>
          command as {
            constructor: { name: string };
            input?: { FilterExpression?: unknown; Limit?: unknown };
          },
      );
      expect(sent.length).toBeGreaterThan(0);
      for (const command of sent) {
        expect(["DescribeTableCommand", "ScanCommand"]).toContain(
          command.constructor.name,
        );
        expect(command.input?.FilterExpression).toBeUndefined();
      }
    } finally {
      send.mockRestore();
    }
  });

  it("refuses an in list longer than DynamoDB's 100 operands, and sends 100", async () => {
    const args = {
      connectionId: exposed.id,
      database: region,
      schema: region,
      table,
    };
    // sk is a number attribute; the others take any text.
    const list = (count: number, extra: string, numeric = false) =>
      [
        ...Array.from({ length: count - 1 }, (_, n) =>
          numeric ? String(900_000 + n) : `none-${n}`,
        ),
        extra,
      ].join(", ");
    for (const column of ["status", "pk", "sk"]) {
      const tooMany = await stack.call("read_table", {
        ...args,
        filters: [
          {
            column,
            operator: "in",
            value: list(101, String(items[0].sk), column === "sk"),
          },
        ],
      });
      expect(tooMany.isError, column).toBe(true);
      expect(JSON.parse(tooMany.text).error).toBe(
        `Invalid DynamoDB table filter: column "${column}" lists 101 values for in; DynamoDB accepts at most 100.`,
      );
    }
    const hundred = await allPagesOf(
      stack,
      {
        ...args,
        filters: [
          { column: "status", operator: "in", value: list(100, "active") },
        ],
      },
      100,
      "id",
    );
    expect(hundred.keys.sort()).toEqual(
      items
        .filter((item) => item.status === "active")
        .map((item) => item.id)
        .sort(),
    );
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

  it("advertises Contains, not In list, on DynamoDB list and set columns", async () => {
    const args = {
      connectionId: exposed.id,
      database: region,
      schema: region,
      table,
      columns: ["id"],
    };
    for (const [column, value] of [
      ["tags", "t2"],
      ["flags", "f2"],
    ]) {
      const refused = await stack.call("read_table", {
        ...args,
        filters: [{ column, operator: "in", value }],
      });
      expect(refused.isError, refused.text).toBe(true);
      expect(refused.text).toContain("does not support in");
      const allowed = await stack.call("read_table", {
        ...args,
        filters: [{ column, operator: "like", value }],
      });
      expect(allowed.isError, allowed.text).toBe(false);
      expect(allowed.data.rows).toEqual([["item-2"]]);
    }
  });

  it("keeps native scan counts even when no rows were requested", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: JSON.stringify({ TableName: table, Select: "COUNT" }),
    });
    expect(reply.isError, reply.text).toBe(false);
    expect(reply.data).toMatchObject({
      rowCount: 0,
      truncated: false,
      responseMetadata: [
        { request: 1, count: items.length, scannedCount: items.length },
      ],
    });
  });

  it("returns a DynamoDB page and note if the native count fails", async () => {
    const send = DynamoDBClient.prototype.send;
    const spy = vi.spyOn(DynamoDBClient.prototype, "send");
    spy.mockImplementation(function (this: DynamoDBClient, ...args: unknown[]) {
      const command = args[0] as ScanCommand;
      if (command.input.Select === "COUNT")
        return Promise.reject(new Error("count denied"));
      return Reflect.apply(send, this, args);
    } as typeof send);
    try {
      const reply = await stack.call("read_table", {
        connectionId: exposed.id,
        database: region,
        schema: region,
        table,
        pageSize: 1,
        includeTotalCount: true,
        filters: [
          { column: "pk", operator: "eq", value: "tenant-0" },
          { column: "status", operator: "eq", value: "active" },
        ],
        columns: ["id"],
      });
      expect(reply.isError, reply.text).toBe(false);
      expect(reply.data).not.toHaveProperty("totalCount");
      expect(reply.data).toMatchObject({
        rowCount: 1,
        hasMore: true,
        nextOffset: 1,
        notes: [expect.stringContaining("row count could not be read")],
      });
    } finally {
      spy.mockRestore();
    }
  });

  it("refuses every write to an existing item and leaves the table unchanged", async () => {
    const before = await checksum();
    // The key of an item that is there: each of these would change it.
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
    expect(reply.data).toEqual({ error: couldNotBeOpened(wrongPort) });
    expect(reply.text).not.toMatch(/8099|127\.0\.0\.1|localhost|ECONNREFUSED/);
  });

  // Last in this block: the driver keeps the count it makes here.
  it("reads past a count the driver kept from before items were added", async () => {
    const args = {
      connectionId: exposed.id,
      database: region,
      schema: region,
      table,
      includeTotalCount: true,
    };
    // Counted now, and kept for the table whatever the page size.
    const counted = await stack.call("read_table", { ...args, pageSize: 3 });
    expect(dataOf(counted).totalCount).toBe(items.length);

    const added = [1000, 1001].map((sk) => ({
      pk: items[0].pk,
      sk,
      id: `added-${sk}`,
      name: `Added ${sk}`,
      status: "active",
    }));
    await native.send(
      new BatchWriteItemCommand({
        RequestItems: {
          [table]: added.map((item) => ({
            PutRequest: { Item: marshall(item) },
          })),
        },
      }),
    );
    try {
      const truth = (await scanned()).map((item) => String(item.id));
      expect(truth).toHaveLength(items.length + added.length);
      const seen: string[] = [];
      const totals: unknown[] = [];
      let offset = 0;
      for (let call = 0; call < 5; call += 1) {
        const reply = await stack.call("read_table", {
          ...args,
          offset,
          pageSize: items.length,
        });
        expect(reply.isError, JSON.stringify(dataOf(reply))).toBe(false);
        const index = columnNames(reply).indexOf("id");
        seen.push(...rowsOf(reply).map((row) => String(row[index])));
        totals.push(dataOf(reply).totalCount);
        expect(dataOf(reply).notes).toEqual([
          expect.stringMatching(
            /^On DynamoDB, totalCount is a count RapiDB kept/,
          ),
        ]);
        if (dataOf(reply).hasMore !== true) break;
        offset = Number(dataOf(reply).nextOffset);
      }
      // The first page still reports the kept count, and the walk goes on.
      expect(totals[0]).toBe(items.length);
      expect(seen).toEqual(truth);
    } finally {
      await native.send(
        new BatchWriteItemCommand({
          RequestItems: {
            [table]: added.map((item) => ({
              DeleteRequest: { Key: marshall({ pk: item.pk, sk: item.sk }) },
            })),
          },
        }),
      );
    }
  });
});

// ---------------------------------------------------------------------------
// execute_write
// ---------------------------------------------------------------------------

/**
 * One engine's execute_write checks: fixtures of their own in a namespace
 * nothing else uses, each outcome checked with the engine's own client.
 */
interface NoSqlWriteCase {
  engine: string;
  connection: StoredConnectionConfig;
  setUp(): Promise<void>;
  tearDown(): Promise<void>;
  /** Everything the writes could touch, as one comparable text. */
  state(): Promise<string>;
  approved: { statement: string; applied(): Promise<boolean> };
  /** A statement that would change the state if it ran. */
  destructive: string;
  /** A write that makes the explorer reload, and how to see it natively. */
  ddl?: { statement: string; exists(): Promise<boolean> };
  /** A write that is still running after `seconds`, if the engine can wait. */
  slow?: (seconds: number) => string;
  /** A statement of several operations, and how its driver splits it. */
  split?: { statement: string; items: string[] };
  /** What execute_write reports where the engine's reply says more. */
  outcomes?: Array<{
    title: string;
    run(
      execute: (statement: string) => Promise<McpToolReply>,
      context: {
        /** run_query on the same (writable) connection. */
        query(query: string): Promise<McpToolReply>;
        /** The confirmations asked for so far in this case. */
        asked: McpWriteConfirmationRequest[];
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
      // As the driver parses it, shown in the dialog.
      expect(asked[0].operations?.items).toHaveLength(1);
      expect(await spec.approved.applied()).toBe(true);
      expect(stack.manager.getHistory()).toContainEqual(
        expect.objectContaining({
          connectionId: connection.id,
          sql: spec.approved.statement,
        }),
      );
    });

    const split = spec.split;
    if (split) {
      it("shows each operation of a statement the driver splits", async () => {
        answer = false;
        asked.length = 0;
        const before = await spec.state();

        await execute(split.statement);

        expect(asked[0].operations?.items).toEqual(split.items);
        expect(await spec.state()).toBe(before);
      });
    }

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
    } else {
      it.skip("refreshes the schema after a write that changes it [N/A: the driver names no write that changes the explorer]", () =>
        undefined);
    }

    for (const outcome of spec.outcomes ?? []) {
      it(outcome.title, async () => {
        answer = true;
        asked.length = 0;
        await outcome.run((statement) => execute(statement), {
          query: (query) =>
            stack.call("run_query", { connectionId: connection.id, query }),
          asked,
        });
      });
    }

    const slow = spec.slow;
    if (slow) {
      it("reports a write that timed out after it was sent as outcome unknown", async () => {
        answer = true;
        stack.store.setTimeoutSettings({ dbOperationTimeoutSeconds: 1 });
        try {
          const reply = await execute(slow(3));

          expect(reply.isError).toBe(true);
          expect(reply.data).toEqual({
            outcome: "unknown",
            error: expect.stringMatching(
              /^Outcome unknown: check the database\./,
            ),
            ...(connection.type === "redis" ? { schemaRefreshed: true } : {}),
          });
        } finally {
          stack.store.setTimeoutSettings({});
        }
      });
    } else {
      it.skip("reports a write that timed out after it was sent as outcome unknown [N/A: the engine cannot wait]", () =>
        undefined);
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
      {
        title:
          "reports an insert command with writeErrors as partial, and one where nothing was inserted as failed",
        async run(execute) {
          const partial = await execute(
            `db.runCommand({ insert: "probe", documents: [{ _id: "command-1" }, { _id: "seed-1" }, { _id: "command-3" }], ordered: false })`,
          );
          expect(partial.data).toMatchObject({
            outcome: "partial",
            counts: { n: 2, writeErrors: 1 },
            itemErrors: [{ index: 1, code: 11000 }],
          });

          const failed = await execute(
            `db.runCommand({ insert: "probe", documents: [{ _id: "seed-1" }] })`,
          );
          expect(failed.data).toMatchObject({
            outcome: "failed",
            counts: { n: 0, writeErrors: 1 },
          });
          expect(partial.data.columns).not.toContain("writeErrors");
          const script = await execute(
            'db.runCommand({insert:"probe",documents:[{_id:"seed-1"}]}); db.probe.insertOne({_id:"unsent-e2"})',
          );
          expect(script.data).toMatchObject({
            outcome: "failed",
            counts: { n: 0, writeErrors: 1 },
            failedStatement: { number: 1, of: 2 },
            itemErrors: [{ statement: 1, index: 0, code: 11000 }],
          });
          expect(
            (await db().collection("probe").find({}).toArray()).map(
              ({ _id }) => _id,
            ),
          ).not.toContain("unsent-e2");
          expect(
            await db()
              .collection("probe")
              .countDocuments({
                _id: { $in: ["command-1", "command-3"] } as never,
              }),
          ).toBe(2);
        },
      },
      {
        title:
          "reports an updateMany stopped by a write error as partial, and a rejected single-document write as nothing taking effect",
        async run(execute) {
          const unique = db().collection("probe_unique");
          await unique.createIndex({ code: 1 }, { unique: true });
          await unique.insertMany([
            { _id: 1 as never, code: "U1" },
            { _id: 2 as never, code: "U2" },
            { _id: 3 as never, code: "U3" },
          ]);
          try {
            const many = await execute(
              `db.probe_unique.updateMany({ _id: { $in: [2, 3] } }, { $set: { code: "U9" } })`,
            );
            expect(many.isError).toBe(true);
            expect(many.data).toMatchObject({
              outcome: "partial",
              error: expect.stringMatching(
                /^MongoDB stopped updateMany at a write error\. Documents it changed before the error stay changed/,
              ),
              itemErrors: [{ code: 11000 }],
              databaseError: expect.stringMatching(/^E11000 duplicate key/),
            });
            expect(many.data).not.toHaveProperty("affectedRows");
            // The first document matched did change.
            expect(
              (await unique.find({ code: "U9" }).toArray()).map(
                ({ _id }) => _id,
              ),
            ).toHaveLength(1);

            const one = await execute(
              `db.probe_unique.insertOne({ _id: 1, code: "again" })`,
            );
            expect(one.data).toMatchObject({
              outcome: "failed",
              error: expect.stringMatching(/^E11000 duplicate key/),
              note: "The database reported this error. Nothing took effect: MongoDB rejected the operation, which changes a single document, index or collection as a whole.",
            });
          } finally {
            await unique.drop().catch(() => undefined);
          }
        },
      },
      {
        title:
          "says a drop() of a missing collection dropped nothing, and refuses a read before asking",
        async run(execute, { query, asked }) {
          const dropped = await execute("db.probe_never_created.drop()");
          expect(dropped.isError, dropped.text).toBe(false);
          expect(dropped.data.outcome).toBe("applied");
          expect(dropped.data.notes).toContainEqual(
            'MongoDB answered ok without dropping anything: collection "probe_never_created" did not exist.',
          );

          asked.length = 0;
          const read = await execute("db.probe.find({})");
          expect(read.data).toEqual({
            error:
              "execute_write runs only writes, and this statement only reads: run it with run_query (or read rows with read_table). Nothing ran.",
          });
          expect(asked).toEqual([]);
          const viaQuery = await query('db.probe.insertOne({ _id: "q" })');
          expect(String(viaQuery.data.error)).toMatch(
            /^\[RapiDB\] run_query accepts only reads; use execute_write for writes\. It allows only .* on MongoDB\.$/,
          );
        },
      },
      {
        title:
          "answers a script with one result set per statement, names a missing collection, and says a refused request did nothing (findings 10 and 12)",
        async run(execute, { query }) {
          const script = await query(
            "db.probe.find({}, { note: 1 }); db.probe_never_created.countDocuments({}); db.probe.countDocuments({})",
          );
          expect(script.isError, script.text).toBe(false);
          expect(script.data.resultSets).toEqual([
            {
              columns: ["_id", "note"],
              rows: expect.arrayContaining([["seed-1", "seed"]]),
              rowCount: expect.any(Number),
              truncated: false,
            },
            { columns: ["count"], rows: [[0]], rowCount: 1, truncated: false },
            {
              columns: ["count"],
              rows: [[expect.any(Number)]],
              rowCount: 1,
              truncated: false,
            },
          ]);
          expect(script.data.notes).toEqual(
            expect.arrayContaining([
              `Collection "probe_never_created" does not exist in database "${database}". MongoDB answers a read of a missing collection with no documents (and countDocuments with 0), as the shell does. Check the name with list_objects.`,
            ]),
          );
          const missing = await query("db.probe_never_created.find({})");
          expect(missing.data).toMatchObject({ rows: [], rowCount: 0 });
          expect(missing.data.notes).toEqual([
            expect.stringContaining(
              'Collection "probe_never_created" does not exist',
            ),
          ]);

          const dropIndex = await execute(
            'db.runCommand({ dropIndexes: "probe", index: "no_such_index_m" })',
          );
          expect(dropIndex.data).toMatchObject({
            outcome: "failed",
            note: "The database reported this error. Nothing took effect: MongoDB refused the request before running it (it could not parse it, or a name or option in it is not valid or not there).",
          });
          const merge = await execute(
            'db.probe.aggregate([{ $merge: { into: "probe_merged", whenMatched: "keep" } }])',
          );
          expect(merge.data).toMatchObject({
            outcome: "failed",
            note: expect.stringMatching(
              /^The database reported this error\. Nothing took effect: MongoDB refused the request before running it/,
            ),
          });
          const session = await execute(
            "const s = db.getMongo().startSession(); s.startTransaction();",
          );
          expect(String(session.data.error)).toContain(
            "a variable declaration (const, let or var) is not supported",
          );
          expect(session.text).not.toContain("FirstStatement");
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
  // A logical database of this suite's own: the read matrix uses 11, the
  // other live checks 0 and 15.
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
          // The timeout case returns before Redis finishes its script.
          // Don't clean up until the server accepts commands again.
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
    split: {
      statement: `SET ${key("split")} hello;DEL ${key("seed")}`,
      items: [`SET ${key("split")} hello`, `DEL ${key("seed")}`],
    },
    outcomes: [
      {
        title:
          "refuses KEYS as a read in execute_write, with the SCAN pointer, and names an unknown command in run_query (findings 4 and 5)",
        async run(execute, { query, asked }) {
          asked.length = 0;
          const keys = await execute("KEYS *");
          expect(keys.data).toEqual({
            error:
              "execute_write runs only writes, and this statement only reads. Redis KEYS is refused in run_query because it can block the server. Use SCAN <cursor> MATCH <pattern> COUNT <n> instead, if the Redis ACL allows it. Run that with run_query. Nothing ran.",
          });
          expect(asked).toEqual([]);
          expect((await query("FOOBAR x")).data).toEqual({
            error:
              '[RapiDB] run_query accepts only reads; use execute_write for writes. It allows only read commands on Redis. "FOOBAR" is not a Redis read command RapiDB knows: a write, or a command name it does not know.',
          });
          expect((await query("  ")).data).toEqual({
            error: '"query" is empty: it holds no statement. Nothing ran.',
          });
        },
      },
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
          "reports a discarded or unfinished transaction as failed, and a later write does not join it",
        async run(execute) {
          const discarded = await execute(
            `MULTI; SET ${key("discarded")} x; DISCARD`,
          );
          expect(discarded.isError).toBe(true);
          expect(discarded.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(/discarded them\. No command outside/),
          });

          const open = await execute(`MULTI; SET ${key("open")} x`);
          expect(open.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(/the script ended without EXEC/),
          });
          const after = await execute(`SET ${key("after")} y`);
          expect(after.data.outcome).toBe("applied");

          expect(await native.sendCommand(["EXISTS", key("discarded")])).toBe(
            0,
          );
          expect(await native.sendCommand(["EXISTS", key("open")])).toBe(0);
          expect(String(await native.sendCommand(["GET", key("after")]))).toBe(
            "y",
          );
        },
      },
      {
        title:
          "reports an EXEC with a failed command and a WATCH-aborted EXEC by what ran",
        async run(execute) {
          await native.sendCommand(["SET", key("text"), "abc"]);
          const execErrors = await execute(
            `MULTI; INCR ${key("text")}; SET ${key("sibling")} ok; EXEC`,
          );
          expect(execErrors.data).toMatchObject({
            outcome: "partial",
            error: expect.stringMatching(
              /returned errors in the EXEC result at statement 4/,
            ),
          });
          expect(
            String(await native.sendCommand(["GET", key("sibling")])),
          ).toBe("ok");

          const watched = await execute(
            `WATCH ${key("watched")}; SET ${key("watched")} changed; MULTI; SET ${key("watched")} txn; EXEC`,
          );
          expect(watched.data).toMatchObject({
            outcome: "partial",
            error: expect.stringMatching(
              /returned nil \(a WATCHed key changed\)\. Commands outside those transactions ran/,
            ),
          });
          expect(
            String(await native.sendCommand(["GET", key("watched")])),
          ).toBe("changed");
        },
      },
      {
        title:
          "labels a failed command by what can have been written, alone and in a script",
        async run(execute) {
          await native.sendCommand(["SET", key("plain"), "abc"]);
          const before = String(
            await native.sendCommand(["GET", key("plain")]),
          );
          const unknownCommand = await execute(`FOOBAR ${key("plain")} x`);
          expect(unknownCommand.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(
              /Nothing took effect: Redis refused the command before running it/,
            ),
          });
          const wrongType = await execute(`LPUSH ${key("plain")} x`);
          expect(wrongType.data).toMatchObject({
            outcome: "failed",
            error: expect.stringMatching(
              /Nothing took effect: the command wrote nothing before its error/,
            ),
            databaseError: expect.stringMatching(/^WRONGTYPE /),
          });
          const firstOfThree = await execute(
            `LPUSH ${key("plain")} x; SET ${key("never")} y; SET ${key("never2")} z`,
          );
          expect(firstOfThree.data).toMatchObject({
            outcome: "failed",
            failedStatement: { number: 1, of: 3 },
          });
          const afterWrite = await execute(
            `SET ${key("written")} y; LPUSH ${key("plain")} x`,
          );
          expect(afterWrite.data).toMatchObject({
            outcome: "partial",
            error: expect.stringMatching(/Earlier statements may have written/),
          });
          // A script can write before its error.
          const script = await execute(
            `EVAL "redis.call('SET', KEYS[1], 'by script') return redis.error_reply('stopped')" 1 ${key("scripted")}`,
          );
          expect(script.data.outcome).toBe("partial");
          expect(String(await native.sendCommand(["GET", key("plain")]))).toBe(
            before,
          );
          expect(await native.sendCommand(["EXISTS", key("never")])).toBe(0);
        },
      },
      {
        title:
          "refuses a read in execute_write, accepts Redis read commands in run_query, and words its refusal for a writable connection",
        async run(execute, { query, asked }) {
          await native.sendCommand(["SET", key("bits"), "a"]);
          const read = await execute(`GET ${key("bits")}`);
          expect(read.data).toEqual({
            error:
              "execute_write runs only writes, and this statement only reads: run it with run_query (or read rows with read_table). Nothing ran.",
          });
          expect(asked).toEqual([]);
          for (const command of [
            `GETBIT ${key("bits")} 1`,
            `BITCOUNT ${key("bits")}`,
            `EVAL_RO "return redis.call('GET', KEYS[1])" 1 ${key("bits")}`,
            `OBJECT ENCODING ${key("bits")}`,
          ]) {
            const reply = await query(command);
            expect(reply.isError, `${command}: ${reply.text}`).toBe(false);
          }
          const write = await query(`SET ${key("bits")} b`);
          expect(write.data.error).toBe(
            '[RapiDB] run_query accepts only reads; use execute_write for writes. It allows only read commands on Redis. "SET" is not a Redis read command RapiDB knows: a write, or a command name it does not know.',
          );
        },
      },
    ],
    // A script that has written its key and then keeps the server busy.
    slow: (seconds) =>
      `EVAL "redis.call('SET', KEYS[1], 'slow') local started = redis.call('TIME')[1] while redis.call('TIME')[1] - started < ${seconds} do end return 1" 1 ${key("slow")}`,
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
          "reports mapping and settings acknowledgements without document counts",
        async run(execute) {
          const mapping = await execute(
            `PUT /${index}/_mapping\n{"properties":{"e2_flag":{"type":"boolean"}}}`,
          );
          const settings = await execute(
            `PUT /${index}/_settings\n{"index":{"refresh_interval":"5s"}}`,
          );
          for (const reply of [mapping, settings]) {
            expect(reply.isError, reply.text).toBe(false);
            expect(reply.data.outcome).toBe("applied");
            expect(reply.data).not.toHaveProperty("affectedRows");
          }
          expect(
            (await native.indices.getMapping({ index }))[index].mappings
              .properties?.e2_flag,
          ).toEqual({ type: "boolean" });
          expect(
            (await native.indices.getSettings({ index }))[index].settings?.index
              ?.refresh_interval,
          ).toBe("5s");
        },
      },
      {
        title:
          "counts an update that changed nothing as 0 rows, and an alias change as none",
        async run(execute) {
          const noop = await execute(
            `POST /${index}/_update/seed-1\n{"doc":{"note":"seed"}}`,
          );
          expect(noop.data).toMatchObject({
            outcome: "applied",
            affectedRows: 0,
          });

          const alias = await execute(
            `POST /_aliases\n{"actions":[{"add":{"index":"${index}","alias":"${index}-alias"}}]}`,
          );
          expect(alias.isError, alias.text).toBe(false);
          expect(alias.data.outcome).toBe("applied");
          expect(alias.data).not.toHaveProperty("affectedRows");
          expect(
            await native.indices.existsAlias({ name: `${index}-alias` }),
          ).toBe(true);
        },
      },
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
      {
        title:
          "lists the supported requests when refusing one, refuses a read, and returns no row for a search without hits",
        async run(execute, { query, asked }) {
          const refresh = await execute(`POST /${index}/_refresh`);
          expect(String(refresh.data.error)).toMatch(
            /^Unsupported Elasticsearch REST command: POST \/.*\/_refresh\. To make a write visible to searches at once, add \?refresh=wait_for .* Supported requests: PUT \/<index> \(create\)/,
          );
          const bulk = await execute(
            `POST /_bulk\n{"index":{"_index":"${index}","_id":"bulk-1"}}\n{"note":"bulk"}\n`,
          );
          expect(String(bulk.data.error)).toMatch(
            /^Unsupported Elasticsearch REST command: POST \/_bulk\. _bulk is not supported: .* Supported requests: /,
          );
          const read = await execute(`GET /${index}/_doc/seed-1`);
          expect(read.data).toEqual({
            error:
              "execute_write runs only writes, and this statement only reads: run it with run_query (or read rows with read_table). Nothing ran.",
          });
          expect(asked).toEqual([]);

          const noHits = await query(
            `POST /${index}/_search\n{"query":{"term":{"note":"nothing-here"}}}`,
          );
          expect(noHits.isError, noHits.text).toBe(false);
          expect(noHits.data).toMatchObject({ columns: [], rows: [] });
          expect(noHits.data.responseMetadata).toEqual([
            { request: 1, hits: { total: { value: 0, relation: "eq" } } },
          ]);
          expect(noHits.data.notes).toEqual([
            'No document is returned: the hit total is 0 (in responseMetadata). A search with "size": 0 and no aggregations returns only that total.',
          ]);
        },
      },
      {
        title:
          "answers a GET of a missing document, a size 0 search and a script of searches as reads can use them (findings 2 and 11)",
        async run(execute, { query }) {
          const missing = await query(`GET /${index}/_doc/never-there-m`);
          expect(missing.isError, missing.text).toBe(false);
          expect(missing.data).toMatchObject({
            columns: ["_id", "_index", "found"],
            rows: [["never-there-m", index, false]],
          });

          const total = await query(
            `POST /${index}/_search\n{"size":0,"track_total_hits":true,"query":{"match_all":{}}}`,
          );
          expect(total.isError, total.text).toBe(false);
          expect(total.data).toMatchObject({ columns: [], rows: [] });
          expect(total.data.notes).toEqual([
            expect.stringMatching(
              /^No document is returned: the hit total is \d+ \(in responseMetadata\)\. A search with "size": 0 and no aggregations returns only that total\.$/,
            ),
          ]);

          const script = await query(
            [
              `POST /${index}/_search\n{"size":5,"query":{"match_all":{}}}`,
              `GET /${index}/_doc/seed-1`,
            ].join("\n"),
          );
          expect(script.isError, script.text).toBe(false);
          const sets = script.data.resultSets as Array<{
            columns: string[];
            rows: unknown[][];
          }>;
          expect(sets).toHaveLength(2);
          expect(sets[1].rows).toEqual([expect.arrayContaining(["seed-1"])]);
          expect(script.data.notes).toEqual(
            expect.arrayContaining([
              expect.stringContaining(
                "Each request of the script has its own result set(s), in order.",
              ),
            ]),
          );
          // maxRows is shared across the sets of the script.
          const limited = await query(
            [
              `POST /${index}/_search\n{"size":5,"query":{"match_all":{}}}`,
              `GET /${index}/_doc/seed-1`,
            ].join("\n"),
          );
          expect(limited.data.resultSets).toBeDefined();

          const mapping = await execute(
            `PUT /${index}/_mapping\n{"properties":{"note":{"type":"integer"}}}`,
          );
          expect(mapping.data).toMatchObject({
            outcome: "failed",
            note: "The database reported this error. Nothing took effect: Elasticsearch checks a mapping, settings or index deletion request on one index before applying it, and rejected it.",
          });
          const aliases = await execute(
            `POST /_aliases\n{"actions":[{"remove":{"index":"${index}","alias":"no-such-alias-m"}}]}`,
          );
          expect(aliases.data).toMatchObject({
            outcome: "failed",
            note: expect.stringContaining(
              "Nothing took effect: Elasticsearch applies the actions of an _aliases request together or not at all",
            ),
          });
        },
      },
      {
        title: "says why the results of a long script are cut",
        async run(execute) {
          const statements = Array.from(
            { length: 30 },
            (_, n) => `PUT /${index}/_doc/long-${n}\n{"note":"long ${n}"}`,
          );
          const reply = await execute(statements.join("\n"));
          expect(reply.isError, reply.text).toBe(false);
          expect(reply.data).toMatchObject({
            outcome: "applied",
            affectedRows: 30,
            truncated: true,
            truncationReasons: [
              expect.stringMatching(
                /cell value\(s\) longer than 500 UTF-16 code units \(most characters are one, an emoji two\) were cut/,
              ),
            ],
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
                status: "applied",
                counts: { processedWriteRequests: 1 },
              },
              { statement: 2, status: "unknown" },
            ],
          });
          const keys = (await items()).map(({ pk }) => pk);
          expect(keys).toContain("first-e2");
          expect(keys).not.toContain("third-e2");
        },
      },
      {
        title:
          "reads TableName and Key alone as a DeleteItem in execute_write and a GetItem in run_query, and says a COUNT covers one page (findings 3 and 7)",
        async run(execute, { query, asked }) {
          await native.send(
            new BatchWriteItemCommand({
              RequestItems: {
                [table]: Array.from({ length: 5 }, (_, n) => ({
                  PutRequest: { Item: marshall({ pk: `count-${n}`, n }) },
                })),
              },
            }),
          );
          const body = JSON.stringify({
            TableName: table,
            Key: { pk: { S: "count-0" } },
          });
          const got = await query(body);
          expect(got.isError, got.text).toBe(false);
          expect(got.data.rows).toEqual([expect.arrayContaining(["count-0"])]);

          asked.length = 0;
          const deleted = await execute(body);
          expect(deleted.isError, deleted.text).toBe(false);
          expect(deleted.data).toMatchObject({ outcome: "applied" });
          expect(deleted.data.notes).toEqual([
            'affectedRows is left out: DynamoDB does not say whether a DeleteItem found an item. Add "ReturnValues": "ALL_OLD" to get the deleted item back and a count of 1 or 0. It is not 0.',
          ]);
          expect(asked[0].operations?.noun).toBe("DynamoDB DeleteItem request");
          expect(
            (await items()).filter((item) => item.pk === "count-0"),
          ).toEqual([]);

          const page = await query(
            JSON.stringify({ TableName: table, Select: "COUNT", Limit: 2 }),
          );
          expect(page.isError, page.text).toBe(false);
          expect(page.data.truncated).toBe(true);
          expect(page.data.truncationReasons).toEqual([
            expect.stringMatching(
              /^Request 1 counted one native page only: count 2 \(scannedCount 2\) is not the total\. .* add up the counts until no lastEvaluatedKey comes back\.$/,
            ),
          ]);
          const whole = await query(
            JSON.stringify({ TableName: table, Select: "COUNT" }),
          );
          expect(whole.data.truncated).toBe(false);
          expect(whole.data.responseMetadata).toEqual([
            {
              request: 1,
              count: (await items()).length,
              scannedCount: (await items()).length,
            },
          ]);
        },
      },
      {
        title: "reports the requests a batch write processed, not rows changed",
        async run(execute) {
          const reply = await execute(
            JSON.stringify({
              RequestItems: {
                [table]: [
                  { PutRequest: { Item: { pk: { S: "batch-1" } } } },
                  { DeleteRequest: { Key: { pk: { S: "never-there" } } } },
                ],
              },
            }),
          );

          expect(reply.isError, reply.text).toBe(false);
          expect(reply.data).toMatchObject({
            outcome: "applied",
            processedWriteRequests: 2,
          });
          expect(reply.data).not.toHaveProperty("affectedRows");
          expect(
            (await items()).filter((item) => item.pk === "batch-1"),
          ).toHaveLength(1);
        },
      },
      {
        title:
          "refuses unknown request members and reads before asking, and says a rejected request did nothing",
        async run(execute, { query, asked }) {
          const before = sha(sortedJson(await items()).join("\n"));
          const unknownMember = await execute(
            JSON.stringify({
              TableName: table,
              Item: { pk: { S: "frobnicated" } },
              Frobnicate: true,
            }),
          );
          expect(unknownMember.data).toEqual({
            error: expect.stringMatching(
              /^This PutItem request has member\(s\) PutItem does not take: "Frobnicate"\. The AWS SDK would drop them without a word, so RapiDB sends nothing\. PutItem takes: TableName, Item, ConditionExpression, /,
            ),
          });
          for (const read of [
            {
              TableName: table,
              Key: { pk: { S: "seed-1" } },
              ProjectionExpression: "pk",
            },
            { TableName: table, Limit: 2 },
          ]) {
            const reply = await execute(JSON.stringify(read));
            expect(reply.data).toEqual({
              error:
                "execute_write runs only writes, and this statement only reads: run it with run_query (or read rows with read_table). Nothing ran.",
            });
          }
          const admin = await execute(
            JSON.stringify({
              TableName: table,
              AttributeDefinitions: [
                { AttributeName: "pk", AttributeType: "S" },
              ],
              GlobalSecondaryIndexUpdates: [],
            }),
          );
          expect(String(admin.data.error)).toMatch(
            /does not support table administration requests \(CreateTable, UpdateTable, DeleteTable\)/,
          );
          expect(asked).toEqual([]);

          const conditional = await execute(
            JSON.stringify({
              TableName: table,
              Item: { pk: { S: "seed-1" }, note: { S: "replaced" } },
              ConditionExpression: "attribute_not_exists(pk)",
            }),
          );
          expect(conditional.data).toMatchObject({
            outcome: "failed",
            error: "The conditional request failed",
            note: "The database reported this error. Nothing took effect: DynamoDB rejected the request as a whole.",
          });
          expect(sha(sortedJson(await items()).join("\n"))).toBe(before);

          const viaQuery = await query(
            JSON.stringify({ TableName: table, Item: { pk: { S: "q" } } }),
          );
          expect(viaQuery.data.error).toBe(
            "[RapiDB] run_query accepts only reads; use execute_write for writes. It allows only GetItem, BatchGetItem, Query, Scan, and TransactGetItems requests on DynamoDB.",
          );
        },
      },
    ],
  };
});
