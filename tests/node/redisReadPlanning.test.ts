import { describe, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import {
  isRequestRefusal,
  requestRefusalMessage,
} from "../../src/extension/dbDrivers/requestRefusal";
import type {
  ColumnTypeMeta,
  DriverTablePageRequest,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";
import { REDIS_READ_BUDGET } from "../../src/shared/safetyContracts";
import { withRedisReplyMapping } from "../support/redisReplyMapping";

type Stored = { type: string; value?: string; ttl?: number };

// A keyspace of strings whose keys can change between commands: `later`
// replaces an entry after its first TYPE.
function harness(
  entries: Record<string, Stored>,
  later: Record<string, Stored | null> = {},
) {
  const driver = new RedisDriver({
    id: "plan",
    name: "Plan",
    type: "redis",
    host: "localhost",
  });
  const typed = new Set<string>();
  const current = (key: string): Stored | undefined => {
    if (typed.has(key) && key in later) return later[key] ?? undefined;
    return entries[key];
  };
  const client = {
    scan: vi.fn(async () => ({ cursor: "0", keys: Object.keys(entries) })),
    type: vi.fn(async (key: string) => {
      const type = current(key)?.type ?? "none";
      typed.add(key);
      return type;
    }),
    ttl: vi.fn(async (key: string) => current(key)?.ttl ?? -1),
    strLen: vi.fn(async (key: string) => current(key)?.value?.length ?? 0),
    xLen: vi.fn(async () => 1),
    get: vi.fn(async (key: string) => current(key)?.value ?? null),
    // Strings are read with GETRANGE; a collection here reads as gone.
    sendCommand: vi.fn(async () => null),
  };
  const mapped = withRedisReplyMapping(client);
  Object.assign(driver, {
    connected: true,
    client: mapped,
    getDatabaseClient: async () => mapped,
  });
  const service = new TableReadService({
    getDriver: () => driver,
    getConnection: () => ({ id: "plan", type: "redis", readOnly: true }),
  } as unknown as ConnectionManager);
  return { driver, client, service };
}

function request(
  filters: FilterExpression[],
  overrides: Partial<DriverTablePageRequest> = {},
): DriverTablePageRequest {
  return {
    database: "db0",
    schema: "",
    table: "k",
    page: 1,
    pageSize: 50,
    filters,
    sort: null,
    skipCount: false,
    ...overrides,
  };
}

const keys = (rows: Record<string, unknown>[]) =>
  rows.map((row) => row.key).sort();

describe("Redis keys that are gone or changed after planning", () => {
  it("exports later live rows even if an entire planned chunk vanishes", async () => {
    const { client, service } = harness({
      "k:a": { type: "string", value: "1", ttl: -2 },
      "k:b": { type: "string", value: "2" },
      "k:c": { type: "string", value: "3" },
    });
    const rows: unknown[] = [];
    for await (const chunk of service.exportAll("plan", "db0", "", "k", 1)) {
      rows.push(...chunk.rows.map((row) => row.key));
    }
    expect(rows).toEqual(["k:b", "k:c"]);
    expect(client.scan).toHaveBeenCalledOnce();
  });

  it.each([
    "scan",
    "direct",
  ])("does not accept TTL -2 as persistent (%s)", async (path) => {
    const { driver, client } = harness({
      "k:gone": { type: "string", value: "", ttl: -2 },
    });
    const filters: FilterExpression[] = [
      { column: "ttl", operator: "is_null" },
    ];
    if (path === "direct")
      filters.push({ column: "key", operator: "eq", value: "k:gone" });
    const page = await driver.readTablePage(request(filters));
    expect(page.rows).toEqual([]);
    expect(page.totalCount).toBe(0);
    expect(client.strLen).not.toHaveBeenCalled();
  });
  it("drops a key named by eq or in that does not exist", async () => {
    const { driver, client } = harness({
      "k:1": { type: "string", value: "a" },
    });
    const page = await driver.readTablePage(
      request([{ column: "key", operator: "in", value: "k:1, k:missing" }]),
    );
    expect(keys(page.rows)).toEqual(["k:1"]);
    expect(page.totalCount).toBe(1);
    expect(client.scan).not.toHaveBeenCalled();
  });

  it("drops a scanned key that expired before its TYPE", async () => {
    const { driver, client } = harness({
      "k:1": { type: "string", value: "a" },
    });
    client.scan.mockResolvedValue({ cursor: "0", keys: ["k:1", "k:gone"] });
    const page = await driver.readTablePage(
      request([{ column: "type", operator: "neq", value: "hash" }]),
    );
    expect(keys(page.rows)).toEqual(["k:1"]);
    expect(page.totalCount).toBe(1);
  });

  it("does not give a page slot to a key that is gone before its TYPE", async () => {
    const { driver, client } = harness({
      "k:1": { type: "string", value: "a" },
    });
    client.scan.mockResolvedValue({ cursor: "0", keys: ["k:0gone", "k:1"] });
    const page = await driver.readTablePage(
      request([{ column: "ttl", operator: "is_null" }], {
        pageSize: 1,
      }),
    );
    expect(keys(page.rows)).toEqual(["k:1"]);
    expect(page.totalCount).toBe(1);
  });

  it("drops a key that expired or changed type between planning and reading, and counts it out", async () => {
    const { driver } = harness(
      {
        "k:1": { type: "string", value: "a" },
        "k:2": { type: "string", value: "b" },
        "k:3": { type: "string", value: "c" },
      },
      { "k:2": null, "k:3": { type: "hash" } },
    );
    const page = await driver.readTablePage(
      request([{ column: "type", operator: "eq", value: "string" }]),
    );
    expect(keys(page.rows)).toEqual(["k:1"]);
    expect(page.rows.every((row) => row.type === "string")).toBe(true);
    expect(page.totalCount).toBe(1);
  });

  it("drops a key whose TTL no longer passes the filter when it is read", async () => {
    const { driver } = harness(
      {
        "k:1": { type: "string", value: "a" },
        "k:2": { type: "string", value: "b" },
      },
      { "k:2": { type: "string", value: "b", ttl: 30 } },
    );
    const page = await driver.readTablePage(
      request([{ column: "ttl", operator: "is_null" }]),
    );
    expect(keys(page.rows)).toEqual(["k:1"]);
    expect(page.totalCount).toBe(1);
  });

  it("drops keys that vanished from an export too", async () => {
    const { driver } = harness(
      {
        "k:1": { type: "string", value: "a" },
        "k:2": { type: "string", value: "b" },
      },
      { "k:2": null },
    );
    const rows: Record<string, unknown>[] = [];
    for await (const chunk of driver.readTablePageChunks(
      request([{ column: "key", operator: "like", value: "k:" }]),
    ))
      rows.push(...chunk.rows);
    expect(keys(rows)).toEqual(["k:1"]);
  });
});

const integerValue = {
  name: "value",
  category: "integer",
} as unknown as ColumnTypeMeta;

it("sorts numeric values after filtering only by type", async () => {
  const { service } = harness({
    "k:2": { type: "string", value: "2" },
    "k:11": { type: "string", value: "11" },
  });
  const page = await service.getPage(
    "plan",
    "db0",
    "",
    "k",
    1,
    5,
    [{ column: "type", operator: "eq", value: "string" }],
    { column: "value", direction: "asc" },
  );
  expect(page.rows.map((row) => row.value)).toEqual(["2", "11"]);
});

describe("Redis value ranges keep the comparison they were validated for", () => {
  const numbersAndText = {
    "k:2": { type: "string", value: "2" },
    "k:10": { type: "string", value: "10" },
    "k:11": { type: "string", value: "11" },
    "k:xyz": { type: "string", value: "xyz" },
  };

  it("cold-samples values eligible by TTL even after 200 rejected keys", async () => {
    const entries: Record<string, Stored> = Object.fromEntries(
      Array.from({ length: 200 }, (_, index) => [
        `k:excluded:${index}`,
        { type: "string", value: "text", ttl: 5 },
      ]),
    );
    entries["k:eligible"] = { type: "string", value: "2", ttl: 30 };
    const { client, service } = harness(entries);
    client.scan
      .mockResolvedValueOnce({
        cursor: "1",
        keys: Object.keys(entries).slice(0, 200),
      })
      .mockResolvedValueOnce({ cursor: "0", keys: ["k:eligible"] });
    const page = await service.getPage("plan", "db0", "", "k", 1, 5, [
      { column: "ttl", operator: "gt", value: "10" },
      { column: "value", operator: "gt", value: "1" },
    ]);
    expect(keys(page.rows)).toEqual(["k:eligible"]);
    expect(client.strLen.mock.calls).toEqual([["k:eligible"], ["k:eligible"]]);
  });

  it("plans a cold 2,000-key range read within the MCP deadline", async () => {
    vi.useFakeTimers({ loopLimit: 20_000 });
    try {
      const scanned = Array.from({ length: 2000 }, (_, i) => `k:${i}`);
      const rtt = <T>(reply: T) =>
        new Promise<T>((resolve) => setTimeout(() => resolve(reply), 130));
      const { client, service } = harness({});
      Object.assign(client, { withAbortSignal: () => client });
      client.scan.mockImplementation(async (cursor?: string) =>
        cursor === "0"
          ? { cursor: "1", keys: scanned.slice(0, 1000) }
          : { cursor: "0", keys: scanned.slice(1000) },
      );
      client.type.mockImplementation(() => rtt("string"));
      client.ttl.mockImplementation((key) => rtt(key === "k:0" ? 100 : 5));
      client.strLen.mockImplementation(() => rtt(1));
      client.get.mockImplementation(() => rtt("2"));
      const filters: FilterExpression[] = [
        { column: "ttl", operator: "gt", value: "10" },
        { column: "value", operator: "gt", value: "1" },
      ];
      const abort = new AbortController();
      const start = Date.now();
      const timer = setTimeout(() => abort.abort(), 30_000);
      const result = service
        .getColumns("plan", "db0", "", "k", ["ttl", "value"], filters)
        .then(async () => {
          const page = await service.getPage(
            "plan",
            "db0",
            "",
            "k",
            1,
            1,
            filters,
            null,
            false,
            abort.signal,
          );
          return { keys: keys(page.rows) };
        })
        .catch((error: unknown) => ({ error: String(error) }))
        .then((outcome) => ({ ...outcome, elapsed: Date.now() - start }))
        .finally(() => clearTimeout(timer));
      await vi.runAllTimersAsync();
      const outcome = await result;
      expect(outcome).toMatchObject({ keys: ["k:0"] });
      expect(outcome.elapsed).toBeLessThan(30_000);
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops presampling at 200 eligible keys without scanning the next batch", async () => {
    const entries = Object.fromEntries(
      Array.from({ length: 2000 }, (_, i) => [
        `k:${i}`,
        { type: "string", value: "2", ttl: 100 },
      ]),
    );
    const scanned = Object.keys(entries);
    const { client, service } = harness(entries);
    client.scan
      .mockResolvedValueOnce({ cursor: "1", keys: scanned.slice(0, 1000) })
      .mockResolvedValueOnce({ cursor: "0", keys: scanned.slice(1000) });
    const columns = await service.getColumns(
      "plan",
      "db0",
      "",
      "k",
      ["ttl", "value"],
      [
        { column: "ttl", operator: "gt", value: "10" },
        { column: "value", operator: "gt", value: "1" },
      ],
    );
    expect(columns.find(({ name }) => name === "value")?.category).toBe(
      "integer",
    );
    expect(client.scan).toHaveBeenCalledOnce();
    expect(client.type).toHaveBeenCalledTimes(400); // 200 metadata, then 200 value reads
    expect(client.strLen).toHaveBeenCalledTimes(200);
  });

  it("returns no rows instead of assuming text when no value is eligible", async () => {
    const { client, service } = harness({
      "k:excluded": { type: "string", value: "text", ttl: 5 },
    });
    const page = await service.getPage("plan", "db0", "", "k", 1, 5, [
      { column: "ttl", operator: "gt", value: "10" },
      { column: "value", operator: "gt", value: "1" },
    ]);
    expect(page.rows).toEqual([]);
    expect(page.totalCount).toBe(0);
    expect(client.strLen).not.toHaveBeenCalled();
  });

  it("keeps the validated range category in paged and full exports and sorts by it", async () => {
    const entries = {
      "k:2": numbersAndText["k:2"],
      "k:11": numbersAndText["k:11"],
    };
    const { service } = harness(entries);
    await service.getColumns("plan", "db0", "", "k", ["value"]);
    Object.assign(entries, { "k:xyz": numbersAndText["k:xyz"] });
    const filters: FilterExpression[] = [
      { column: "value", operator: "neq", value: "xyz" },
      { column: "value", operator: "gt", value: "1" },
    ];
    const sort = { column: "value", direction: "asc" } as const;
    const page = await service.getPage(
      "plan",
      "db0",
      "",
      "k",
      1,
      5,
      filters,
      sort,
    );
    expect(page.rows.map((row) => row.key)).toEqual(["k:2", "k:11"]);
    for (const chunks of [
      service.getPageChunks("plan", "db0", "", "k", 1, 5, filters, sort),
      service.exportAll("plan", "db0", "", "k", 1, sort, filters),
    ]) {
      const exported: unknown[] = [];
      for await (const chunk of chunks)
        exported.push(...chunk.rows.map((row) => row.key));
      expect(exported).toEqual(["k:2", "k:11"]);
    }
  });

  it("validates a range against the keys eligible for direct lookup, without SCAN", async () => {
    const { client, service } = harness(numbersAndText);
    client.scan.mockRejectedValue(new Error("NOPERM SCAN"));
    const page = await service.getPage("plan", "db0", "", "k", 1, 5, [
      { column: "key", operator: "eq", value: "k:11" },
      { column: "value", operator: "gt", value: "10" },
    ]);
    expect(keys(page.rows)).toEqual(["k:11"]);
    expect(client.scan).not.toHaveBeenCalled();
    expect(new Set(client.type.mock.calls.map(([key]) => key))).toEqual(
      new Set(["k:11"]),
    );
  });

  it("does not spend value work on a stream excluded by type", async () => {
    const { client, service } = harness({
      "k:1": { type: "string", value: "abc" },
      "k:stream": { type: "stream" },
    });
    const page = await service.getPage("plan", "db0", "", "k", 1, 5, [
      { column: "type", operator: "eq", value: "string" },
      { column: "value", operator: "like", value: "abc" },
    ]);
    expect(keys(page.rows)).toEqual(["k:1"]);
    expect(client.xLen).not.toHaveBeenCalled();
  });

  it("refuses a malformed operand before any scan or value read", async () => {
    const { client, service } = harness(numbersAndText);
    const error = await service
      .getPage("plan", "db0", "", "k", 1, 5, [
        { column: "value", operator: "between", value: ["1", "not numeric"] },
      ])
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(client.scan).not.toHaveBeenCalled();
    expect(client.type).not.toHaveBeenCalled();
  });

  it("parses surrounding whitespace for ranges without trimming exact comparisons", async () => {
    const { service } = harness({
      "k:date": { type: "string", value: " 2026-01-02T00:00:00Z " },
    });
    const page = (filters: FilterExpression[]) =>
      service.getPage("plan", "db0", "", "k", 1, 5, filters);
    expect(
      keys(
        (
          await page([
            {
              column: "value",
              operator: "between",
              value: [" 2026-01-01T00:00:00Z ", " 2026-01-03T00:00:00Z "],
            },
          ])
        ).rows,
      ),
    ).toEqual(["k:date"]);
    expect(
      keys(
        (
          await page([
            {
              column: "value",
              operator: "eq",
              value: "2026-01-02T00:00:00Z",
            },
          ])
        ).rows,
      ),
    ).toEqual([]);
  });
  it("accepts exact blank value filters even if the sample has no comparison category", async () => {
    const { service } = harness({
      "k:empty": { type: "string", value: "" },
      "k:space": { type: "string", value: " " },
    });
    for (const [value, key] of [
      ["", "k:empty"],
      [" ", "k:space"],
    ]) {
      const page = await service.getPage("plan", "db0", "", "k", 1, 5, [
        { column: "value", operator: "eq", value },
      ]);
      expect(keys(page.rows)).toEqual([key]);
    }
  });

  it("refuses, without naming a key, when a candidate is not a number", async () => {
    const { driver } = harness(numbersAndText);
    const error = await driver
      .readTablePage(
        request([{ column: "value", operator: "gt", value: "10" }], {
          filterColumns: [integerValue],
        }),
      )
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    const text = requestRefusalMessage(error as Error);
    expect(text).toContain("[RapiDB Filter] Column value");
    expect(text).not.toContain("k:");
    expect(text).not.toContain("xyz");
  });

  it("compares numbers as numbers when the other filters leave only numbers", async () => {
    const { driver } = harness(numbersAndText);
    const page = await driver.readTablePage(
      request(
        [
          { column: "key", operator: "neq", value: "k:xyz" },
          { column: "value", operator: "gt", value: "10" },
        ],
        { filterColumns: [integerValue] },
      ),
    );
    // Not the text order, where "2" > "10".
    expect(keys(page.rows)).toEqual(["k:11"]);
  });

  it("never compares a range as text, validated or not", async () => {
    const { driver } = harness(numbersAndText);
    const error = await driver
      .readTablePage(
        request([{ column: "value", operator: "gt", value: "10" }]),
      )
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
  });

  it("reads only the keys eq or in names for a value filter, without a scan", async () => {
    const { driver, client } = harness(numbersAndText);
    const page = await driver.readTablePage(
      request(
        [
          { column: "key", operator: "in", value: "k:2, k:11" },
          { column: "value", operator: "gt", value: "10" },
        ],
        { filterColumns: [integerValue] },
      ),
    );
    expect(keys(page.rows)).toEqual(["k:11"]);
    expect(client.scan).not.toHaveBeenCalled();
    expect(client.type.mock.calls.map(([key]) => key).sort()).toEqual([
      "k:11",
      "k:2",
    ]);
  });
});

describe("Redis read limits are refusals an MCP client sees", () => {
  const many = (count: number) =>
    Object.fromEntries(
      Array.from({ length: count }, (_, index) => [
        `k:${index}`,
        { type: "string", value: String(index) },
      ]),
    );

  it.each([
    [
      "filtering",
      [{ column: "key", operator: "like", value: "k:" }],
      REDIS_READ_BUDGET.maxValueReads,
    ],
    ["paging", [], REDIS_READ_BUDGET.maxScanKeys],
  ] as const)("refuses %s past its key limit and names eq/in on key", async (_label, filters, limit) => {
    const { driver } = harness(many(limit + 1));
    const error = await driver
      .readTablePage(request([...filters]))
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toContain(`at most ${limit} keys`);
    expect(String(error)).toContain("eq or in on key");
  });

  it("refuses when SCAN does not finish within its budget", async () => {
    const { driver, client } = harness({});
    let cursor = 0;
    client.scan.mockImplementation(async () => ({
      cursor: String(++cursor),
      keys: [],
    }));
    const error = await driver
      .readTablePage(request([]))
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toContain("eq or in on key");
  });

  it("gives MCP the value-filter refusal without the key", async () => {
    const { driver } = harness({
      "k:secret-name": { type: "string", value: "a" },
    });
    Object.assign(driver, {
      readBoundedRedisValue: async () => ({
        value: {
          __rapidbRedisOversized: 1,
          displayValue:
            "RedisValueUnavailable(string, bounded read denied or unsupported)",
        },
      }),
    });
    const error = (await driver
      .readTablePage(
        request([{ column: "value", operator: "like", value: "a" }]),
      )
      .catch((caught: unknown) => caught)) as Error;
    expect(isRequestRefusal(error)).toBe(true);
    // The Table Viewer keeps the key; MCP gets text without it.
    expect(error.message).toContain("k:secret-name");
    expect(requestRefusalMessage(error)).toBe(
      "A value in this keyspace cannot be loaded for filtering or sorting by value. Exclude its key with a key, type, or TTL filter, narrow the table, or remove value filters and sorting.",
    );
  });
});

describe("Redis exact filters with an empty or all-space value", () => {
  const stored = {
    "": { type: "string", value: "empty key" },
    "  ": { type: "string", value: "space key" },
    a: { type: "string", value: "" },
    b: { type: "string", value: "  " },
  };
  const page = async (filters: FilterExpression[]) => {
    const { driver, client } = harness(stored);
    const result = await driver.readTablePage(
      request(filters, { table: "__rapidb:all-keys" }),
    );
    return { keys: keys(result.rows), scanned: client.scan.mock.calls.length };
  };

  it("reads the empty and the all-space key directly", async () => {
    expect(await page([{ column: "key", operator: "eq", value: "" }])).toEqual({
      keys: [""],
      scanned: 0,
    });
    expect(
      await page([{ column: "key", operator: "eq", value: "  " }]),
    ).toEqual({
      keys: ["  "],
      scanned: 0,
    });
    expect(
      (await page([{ column: "key", operator: "neq", value: "" }])).keys,
    ).toEqual(["  ", "a", "b"]);
  });

  it("matches an empty or all-space value exactly", async () => {
    expect(
      (await page([{ column: "value", operator: "eq", value: "" }])).keys,
    ).toEqual(["a"]);
    expect(
      (await page([{ column: "value", operator: "eq", value: "  " }])).keys,
    ).toEqual(["b"]);
    expect(
      (await page([{ column: "value", operator: "neq", value: "" }])).keys,
    ).toEqual(["", "  ", "b"]);
  });

  it("trims the type, so an empty type matches no key", async () => {
    expect(
      (await page([{ column: "type", operator: "eq", value: "  " }])).keys,
    ).toEqual([]);
    expect(
      (await page([{ column: "type", operator: "neq", value: "" }])).keys,
    ).toHaveLength(4);
  });
});
