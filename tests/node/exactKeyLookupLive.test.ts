import { randomUUID } from "node:crypto";
import { Client as ElasticsearchClient } from "@elastic/elasticsearch";
import { createClient } from "redis";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import type {
  DriverTablePageRequest,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";
import { logger } from "../../src/extension/utils/logger";

// eq and in on the Redis key and the Elasticsearch _id fetch those keys
// directly. Every request runs twice, once with the lookup and once with it
// turned off (the keyspace scan or full index read), and must answer the same.
const lookup = vi.hoisted(() => ({ off: false }));
vi.mock("../../src/extension/dbDrivers/nosqlUtils", async (importOriginal) => {
  const actual =
    await importOriginal<
      typeof import("../../src/extension/dbDrivers/nosqlUtils")
    >();
  return {
    ...actual,
    exactFilterValues: (
      ...args: Parameters<typeof actual.exactFilterValues>
    ) => (lookup.off ? undefined : actual.exactFilterValues(...args)),
  };
});

const live = process.env.RAPIDB_LIVE_NOSQL === "1";
// A database of its own: keys other suites write to db0 cannot change what a
// scan here returns.
const redisDatabase = 11;
const redisUri = (() => {
  const url = new URL(
    process.env.RAPIDB_DATA_SAFETY_REDIS_URI ??
      "redis://:redis_pass123@127.0.0.1:6379/0",
  );
  url.pathname = `/${redisDatabase}`;
  return url.toString();
})();
const esNode = process.env.RAPIDB_LIVE_ES_URL ?? "http://127.0.0.1:9200";

type Filters = FilterExpression[];
type Sort = DriverTablePageRequest["sort"];

describe.runIf(live)("Redis eq and in on key without a scan (live)", () => {
  const id = randomUUID();
  const prefix = `rapidb_lookup_${id}`;
  const k = (name: string) => `${prefix}:${name}`;
  let admin: ReturnType<typeof createClient>;
  let driver: RedisDriver;
  let scanCalls: { mock: { calls: unknown[] } };
  const stringKeys = [
    "a",
    "A",
    "a ",
    " a",
    "comma,key",
    "\u00fc",
    "u\u0308",
    "emoji 😀",
    "nested:x",
    "",
    "lead:*?[x]",
  ];
  const outside = [
    `${prefix}other:a`,
    `${prefix}`,
    `x${prefix}:a`,
    `:${prefix}-colon-first`,
    `${prefix}-unprefixed-${id}`,
  ];

  beforeAll(async () => {
    admin = createClient({ url: redisUri });
    await admin.connect();
    for (const [index, name] of stringKeys.entries()) {
      await admin.set(k(name), `v${index}`);
      if (index % 3 === 0) await admin.expire(k(name), 1000 + index);
    }
    await admin.hSet(k("hash"), { f: "1" });
    await admin.rPush(k("list"), ["x", "y"]);
    await admin.expire(k("list"), 500);
    await admin.sAdd(k("set"), ["m"]);
    await admin.zAdd(k("zset"), [{ score: 2, value: "z" }]);
    for (const key of outside) await admin.set(key, "outside");
    // A table prefix with glob characters, and a key its unescaped pattern
    // would match.
    await admin.set(k("g*?[x]:m"), "glob");
    await admin.set(k("gzzqx:m"), "decoy");
    driver = new RedisDriver({
      id: "redis-lookup",
      name: "Redis lookup",
      type: "redis",
      connectionUri: redisUri,
    });
    await driver.connect();
    // SCANs of this driver only, not the server's: other clients scan too.
    scanCalls = vi.spyOn(
      driver as unknown as { scanKeys: (...args: unknown[]) => unknown },
      "scanKeys",
    );
  });

  afterAll(async () => {
    vi.spyOn(logger, "error").mockReturnValue(new Error("teardown"));
    await driver?.disconnect();
    if (admin?.isOpen) {
      const keys = [
        ...(await admin.keys(`${prefix}*`)),
        ...(await admin.keys(`*${prefix}*`)),
      ];
      if (keys.length) await admin.del([...new Set(keys)]);
      await admin.close();
    }
  });

  async function scans(): Promise<number> {
    return scanCalls.mock.calls.length;
  }

  // The rows of two reads a moment apart: the same keys, values and types,
  // a TTL on the same keys, and TTLs at most 2 seconds apart.
  function expectSameRows(
    direct: Record<string, unknown>[],
    scanned: Record<string, unknown>[],
  ) {
    const identity = (rows: Record<string, unknown>[]) =>
      rows.map(({ ttl, ...row }) => ({ ...row, hasTtl: ttl !== null }));
    expect(identity(direct)).toEqual(identity(scanned));
    direct.forEach((row, index) => {
      if (typeof row.ttl === "number")
        expect(
          Math.abs(row.ttl - Number(scanned[index]?.ttl)),
        ).toBeLessThanOrEqual(2);
    });
  }

  async function both(
    table: string,
    filters: Filters,
    sort: Sort = null,
    page = 1,
    pageSize = 50,
  ) {
    const request = {
      database: `db${redisDatabase}`,
      schema: "",
      table,
      page,
      pageSize,
      filters,
      sort,
      skipCount: false,
    };
    const scansBefore = await scans();
    const direct = await driver.readTablePage(request);
    const directScans = (await scans()) - scansBefore;
    lookup.off = true;
    try {
      const scanned = await driver.readTablePage(request);
      return { direct, scanned, directScans };
    } finally {
      lookup.off = false;
    }
  }

  const eq = (value: string): FilterExpression => ({
    column: "key",
    operator: "eq",
    value,
  });
  const inList = (value: string): FilterExpression => ({
    column: "key",
    operator: "in",
    value,
  });

  const cases: Array<
    [string, () => [string, Filters, Sort?, number?, number?]]
  > = [
    ["eq on a key", () => [prefix, [eq(k("a"))]]],
    ["eq is case-sensitive", () => [prefix, [eq(k("a").toUpperCase())]]],
    ["eq keeps a trailing space", () => [prefix, [eq(k("a "))]]],
    ["eq keeps a leading space", () => [prefix, [eq(k(" a"))]]],
    ["eq on a key with a comma", () => [prefix, [eq(k("comma,key"))]]],
    ["eq does not normalize Unicode", () => [prefix, [eq(k("\u00fc"))]]],
    ["eq on the decomposed form", () => [prefix, [eq(k("u\u0308"))]]],
    ["eq on an emoji key", () => [prefix, [eq(k("emoji 😀"))]]],
    ["eq on the empty suffix", () => [prefix, [eq(k(""))]]],
    ["eq on glob characters", () => [prefix, [eq(k("lead:*?[x]"))]]],
    ["eq on a nested key", () => [prefix, [eq(k("nested:x"))]]],
    ["eq on a missing key", () => [prefix, [eq(k("missing"))]]],
    ["eq on a key outside the prefix", () => [prefix, [eq(outside[0])]]],
    ["eq on the prefix itself", () => [prefix, [eq(prefix)]]],
    [
      "eq on a key that only contains the prefix",
      () => [prefix, [eq(outside[2])]],
    ],
    ["eq on a lone surrogate", () => [prefix, [eq(`${k("a")}\ud800`)]]],
    [
      "eq on each type",
      () => [
        prefix,
        [inList(["hash", "list", "set", "zset"].map(k).join(","))],
      ],
    ],
    [
      "in trims and skips empty entries",
      () => [prefix, [inList(` ${k("a")} ,, ${k("A")},${k("missing")} `)]],
    ],
    [
      "in with duplicates",
      () => [prefix, [inList(`${k("a")},${k("a")},${k("\u00fc")}`)]],
    ],
    [
      "in cannot name a key with a comma",
      () => [prefix, [inList(k("comma,key"))]],
    ],
    ["in with only empty entries", () => [prefix, [inList(" , ")]]],
    [
      "eq with a type filter",
      () => [
        prefix,
        [eq(k("list")), { column: "type", operator: "eq", value: " LIST " }],
      ],
    ],
    [
      "eq with a contradicting type filter",
      () => [
        prefix,
        [eq(k("list")), { column: "type", operator: "eq", value: "hash" }],
      ],
    ],
    [
      "in with a TTL filter",
      () => [
        prefix,
        [
          inList(stringKeys.map(k).join(",")),
          { column: "ttl", operator: "is_not_null" },
        ],
      ],
    ],
    [
      "in with a TTL range",
      () => [
        prefix,
        [
          inList(stringKeys.map(k).join(",")),
          { column: "ttl", operator: "gt", value: "1003" },
        ],
      ],
    ],
    [
      "in sorted by TTL",
      () => [
        prefix,
        [inList(stringKeys.map(k).join(","))],
        { column: "ttl", direction: "desc" },
      ],
    ],
    [
      "in sorted by type",
      () => [
        prefix,
        [inList(["zset", "a", "hash", "list"].map(k).join(","))],
        { column: "type", direction: "asc" },
      ],
    ],
    [
      "in sorted by key, descending, second page",
      () => [
        prefix,
        [inList(stringKeys.map(k).join(","))],
        { column: "key", direction: "desc" },
        2,
        3,
      ],
    ],
    [
      "in, unsorted, last page",
      () => [prefix, [inList(stringKeys.map(k).join(","))], null, 4, 3],
    ],
    [
      "eq and like on key",
      () => [
        prefix,
        [eq(k("comma,key")), { column: "key", operator: "like", value: "," }],
      ],
    ],
    [
      "two eq filters on different keys",
      () => [prefix, [eq(k("a")), eq(k("A"))]],
    ],
    [
      "eq and in, the eq smaller",
      () => [prefix, [inList(`${k("a")},${k("A")}`), eq(k("A"))]],
    ],
    [
      "eq with is_not_null on key",
      () => [prefix, [eq(k("a")), { column: "key", operator: "is_not_null" }]],
    ],
    [
      "all keys",
      () => [
        "__rapidb:all-keys",
        [inList(`${k("a")},${outside[0]},${outside[3]}`)],
      ],
    ],
    [
      "empty prefix",
      () => ["__rapidb:empty-prefix", [inList(`${k("a")},${outside[3]}`)]],
    ],
    [
      "unprefixed keys",
      () => [
        "__rapidb:unprefixed-keys",
        [inList(`${k("a")},${outside[1]},${outside[4]}`)],
      ],
    ],
    [
      "a prefix with glob characters",
      () => [k("g*?[x]"), [inList(`${k("g*?[x]:m")},${k("gzzqx:m")}`)]],
    ],
    [
      "glob characters after the prefix",
      () => [`${prefix}:lead`, [eq(k("lead:*?[x]"))]],
    ],
  ];

  it.each(
    cases,
  )("%s answers as the scan does, without SCAN", async (_label, make) => {
    const [table, filters, sort, page, pageSize] = make();
    const { direct, scanned, directScans } = await both(
      table,
      filters,
      sort ?? null,
      page,
      pageSize,
    );
    expectSameRows(direct.rows, scanned.rows);
    expect(direct.totalCount).toBe(scanned.totalCount);
    expect(direct.columns).toEqual(scanned.columns);
    expect(directScans).toBe(0);
  });

  it("finds the matching rows the differential expects", async () => {
    const { direct } = await both(prefix, [
      inList(` ${k("a")} ,, ${k("A")},${k("missing")},${outside[0]}`),
    ]);
    expect(direct.rows.map((row) => row.key)).toEqual([k("a"), k("A")]);
    expect(direct.rows[0]).toEqual({
      key: k("a"),
      value: "v0",
      ttl: expect.any(Number),
      type: "string",
    });
    const unprefixed = await both("__rapidb:unprefixed-keys", [
      inList(`${k("a")},${outside[1]},${outside[4]}`),
    ]);
    expect(unprefixed.direct.rows.map((row) => row.key)).toEqual([
      outside[1],
      outside[4],
    ]);
    const glob = await both(k("g*?[x]"), [
      inList(`${k("g*?[x]:m")},${k("gzzqx:m")}`),
    ]);
    expect(glob.direct.rows.map((row) => row.key)).toEqual([k("g*?[x]:m")]);
  });

  it("reads the keys eq or in names for value filters and sorts too", async () => {
    const { direct, scanned, directScans } = await both(
      prefix,
      [
        inList(`${k("a")},${k("A")},${k("missing")}`),
        { column: "value", operator: "like", value: "v" },
      ],
      { column: "value", direction: "asc" },
    );
    expectSameRows(direct.rows, scanned.rows);
    expect(direct.rows.map((row) => row.key)).toEqual([k("a"), k("A")]);
    expect(direct.totalCount).toBe(scanned.totalCount);
    expect(directScans).toBe(0);
  });

  it("finds a key in a table past the 2,000-key filtering limit", async () => {
    const big = `${prefix}:big`;
    for (let start = 0; start < 2500; start += 500) {
      const multi = admin.multi();
      for (let n = start; n < start + 500; n++)
        multi.set(`${big}:${n}`, `b${n}`);
      await multi.exec();
    }
    const request = {
      database: `db${redisDatabase}`,
      schema: "",
      table: big,
      page: 1,
      pageSize: 10,
      filters: [inList(`${big}:2499,${big}:7,${big}:missing`)],
      sort: null,
      skipCount: false,
    };
    const scansBefore = await scans();
    const page = await driver.readTablePage(request);
    expect(page.rows).toEqual([
      { key: `${big}:2499`, value: "b2499", ttl: null, type: "string" },
      { key: `${big}:7`, value: "b7", ttl: null, type: "string" },
    ]);
    expect(page.totalCount).toBe(2);
    expect((await scans()) - scansBefore).toBe(0);
    lookup.off = true;
    try {
      await expect(driver.readTablePage(request)).rejects.toThrow(
        /2000-key safety limit/,
      );
    } finally {
      lookup.off = false;
    }
  }, 60000);
});

describe.runIf(live)(
  "Elasticsearch eq and in on _id with an ids query (live)",
  () => {
    const client = new ElasticsearchClient({
      node: esNode,
      maxRetries: 0,
      headers: {
        accept: "application/vnd.elasticsearch+json; compatible-with=8",
        "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
      },
    });
    const id = randomUUID();
    const first = `rapidb-lookup-a-${id}`;
    const second = `rapidb-lookup-b-${id}`;
    const alias = `rapidb-lookup-alias-${id}`;
    const big = `rapidb-lookup-big-${id}`;
    const ids = [
      "a",
      "A",
      "a ",
      " a",
      "comma,id",
      "\u00fc",
      "u\u0308",
      "1",
      "01",
      "x".repeat(300),
      "doc-1",
      "doc-2",
      "doc-3",
    ];
    let driver: ElasticsearchDriver;
    let searches: Array<Record<string, unknown>>;

    beforeAll(async () => {
      for (const index of [first, second]) {
        await client.indices.create({
          index,
          settings: { number_of_shards: 2, number_of_replicas: 0 },
        });
      }
      await client.indices.putAlias({ index: [first, second], name: alias });
      const seeded = await client.bulk({
        refresh: true,
        operations: [
          ...ids.flatMap((docId, ordinal) => [
            { index: { _index: first, _id: docId } },
            { ordinal, tag: ordinal % 2 ? "odd" : "even" },
          ]),
          { index: { _index: second, _id: "a" } },
          { ordinal: 100, tag: "second" },
          { index: { _index: second, _id: "only-second" } },
          { ordinal: 101, tag: "second" },
        ],
      });
      expect(seeded.errors).toBe(false);
      driver = new ElasticsearchDriver({
        id: "es-lookup",
        name: "ES lookup",
        type: "elasticsearch",
        endpoint: esNode,
      });
      await driver.connect();
      const esClient = (driver as unknown as { client: { search: unknown } })
        .client as { search: (...args: unknown[]) => Promise<unknown> };
      const search = esClient.search.bind(esClient);
      searches = [];
      esClient.search = (body: unknown, ...rest: unknown[]) => {
        searches.push(
          (body as { query?: Record<string, unknown> }).query ?? {},
        );
        return search(body, ...rest);
      };
    });

    afterAll(async () => {
      vi.spyOn(logger, "error").mockReturnValue(new Error("teardown"));
      await driver?.disconnect();
      await client.indices
        .delete({ index: [first, second, big], ignore_unavailable: true })
        .catch(() => undefined);
      await client.close();
    });

    const eq = (value: string): FilterExpression => ({
      column: "_id",
      operator: "eq",
      value,
    });
    const inList = (value: string): FilterExpression => ({
      column: "_id",
      operator: "in",
      value,
    });

    async function both(
      table: string,
      filters: Filters,
      sort: Sort = null,
      page = 1,
      pageSize = 50,
    ) {
      const request = {
        database: "default",
        schema: "indices",
        table,
        page,
        pageSize,
        filters,
        sort,
        skipCount: false,
      };
      searches.length = 0;
      const direct = await driver.readTablePage(request);
      const directQueries = [...searches];
      lookup.off = true;
      try {
        const scanned = await driver.readTablePage(request);
        const strip = (
          rows: Record<string, unknown>[],
        ): Record<string, unknown>[] =>
          rows.map(({ _identity, ...row }) => ({
            ...row,
            identity: typeof _identity,
          }));
        return {
          direct: { ...direct, rows: strip(direct.rows) },
          scanned: { ...scanned, rows: strip(scanned.rows) },
          directQueries,
        };
      } finally {
        lookup.off = false;
      }
    }

    const cases: Array<
      [string, () => [string, Filters, Sort?, number?, number?]]
    > = [
      ["eq on an _id", () => [first, [eq("a")]]],
      ["eq is case-sensitive", () => [first, [eq("A")]]],
      ["eq keeps spaces", () => [first, [eq("a ")]]],
      ["eq keeps a leading space", () => [first, [eq(" a")]]],
      ["eq on an _id with a comma", () => [first, [eq("comma,id")]]],
      ["eq does not normalize Unicode", () => [first, [eq("u\u0308")]]],
      ["eq does not compare numbers", () => [first, [eq("1")]]],
      ["eq on a long _id", () => [first, [eq("x".repeat(300))]]],
      ["eq on a missing _id", () => [first, [eq("missing")]]],
      ["eq on the empty string", () => [first, [eq("")]]],
      ["eq on an _id over 512 bytes", () => [first, [eq("x".repeat(600))]]],
      ["in with only empty entries", () => [first, [inList(" , ")]]],
      [
        "in with an empty entry and an _id",
        () => [first, [inList("a,"), eq("")]],
      ],
      ["eq on a lone surrogate", () => [first, [eq("a\ud800")]]],
      [
        "in trims and skips empty entries",
        () => [first, [inList(" a ,, A,missing ")]],
      ],
      ["in with duplicates", () => [first, [inList("a,a,\u00fc,01")]]],
      [
        "in cannot name an _id with a comma",
        () => [first, [inList("comma,id")]],
      ],
      [
        "in with a _source filter",
        () => [
          first,
          [
            inList("doc-1,doc-2,doc-3,a"),
            { column: "_source", operator: "like", value: "odd" },
          ],
        ],
      ],
      [
        "in sorted by _id, descending, second page",
        () => [
          first,
          [inList("doc-1,doc-2,doc-3,a,A")],
          { column: "_id", direction: "desc" },
          2,
          2,
        ],
      ],
      [
        "in sorted by _source",
        () => [
          first,
          [inList("doc-1,doc-2,doc-3")],
          { column: "_source", direction: "asc" },
        ],
      ],
      ["two eq filters", () => [first, [eq("a"), eq("A")]]],
      [
        "eq and in, the eq smaller",
        () => [first, [inList("a,A,doc-1"), eq("doc-1")]],
      ],
      [
        "an alias over two indexes with the same _id",
        () => [alias, [inList("a,only-second")]],
      ],
      [
        "a wildcard over both indexes",
        () => [
          `rapidb-lookup-*-${id}`,
          [eq("a")],
          { column: "_source", direction: "asc" },
        ],
      ],
    ];

    it.each(
      cases,
    )("%s answers as the full read does, with an ids query", async (_label, make) => {
      const [table, filters, sort, page, pageSize] = make();
      const { direct, scanned, directQueries } = await both(
        table,
        filters,
        sort ?? null,
        page,
        pageSize,
      );
      expect(direct.rows).toEqual(scanned.rows);
      expect(direct.totalCount).toBe(scanned.totalCount);
      expect(direct.columns).toEqual(scanned.columns);
      expect(directQueries.length).toBeGreaterThan(0);
      for (const query of directQueries) expect(query).toHaveProperty("ids");
    });

    it("returns the documents the filters select, from every index of an alias", async () => {
      const { direct } = await both(alias, [inList("a,only-second,missing")], {
        column: "_source",
        direction: "asc",
      });
      expect(direct.rows.map((row) => row._id)).toEqual([
        "a",
        "a",
        "only-second",
      ]);
      expect(direct.totalCount).toBe(3);
    });

    it("finds documents by eq and in on _id in an index past the 10,000-row read limit", async () => {
      await client.indices.create({
        index: big,
        settings: { number_of_shards: 2, number_of_replicas: 0 },
      });
      for (let start = 0; start < 10_001; start += 2_500) {
        const seeded = await client.bulk({
          operations: Array.from(
            { length: Math.min(2_500, 10_001 - start) },
            (_, offset) => [
              { index: { _index: big, _id: `doc-${start + offset}` } },
              { n: start + offset },
            ],
          ).flat(),
        });
        expect(seeded.errors).toBe(false);
      }
      await client.indices.refresh({ index: big });
      const request = (filters: Filters) => ({
        database: "default",
        schema: "indices",
        table: big,
        page: 1,
        pageSize: 10,
        filters,
        sort: { column: "_id", direction: "asc" } as const,
        skipCount: false,
      });
      searches.length = 0;
      const one = await driver.readTablePage(request([eq("doc-10000")]));
      expect(one.rows.map((row) => row._id)).toEqual(["doc-10000"]);
      expect(one.totalCount).toBe(1);
      const some = await driver.readTablePage(
        request([inList("doc-0, doc-5000, doc-10000, missing")]),
      );
      expect(some.rows.map((row) => row._id)).toEqual([
        "doc-0",
        "doc-10000",
        "doc-5000",
      ]);
      expect(some.totalCount).toBe(3);
      expect(searches.length).toBeGreaterThan(0);
      for (const query of searches) expect(query).toHaveProperty("ids");
      // The same filters without the ids query read the whole index.
      lookup.off = true;
      try {
        await expect(
          driver.readTablePage(request([eq("doc-10000")])),
        ).rejects.toThrow(/10000-row safety limit/);
      } finally {
        lookup.off = false;
      }
    }, 120000);

    it("keeps the full read for filters without eq or in on _id", async () => {
      const { direct, scanned, directQueries } = await both(first, [
        { column: "_id", operator: "like", value: "doc" },
      ]);
      expect(direct.rows).toEqual(scanned.rows);
      expect(directQueries).toEqual([{ match_all: {} }]);
    });
  },
);
