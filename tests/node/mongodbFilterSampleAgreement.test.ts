import { randomUUID } from "node:crypto";
import { Decimal128, Double, MongoClient, ObjectId } from "mongodb";
import { describe, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import type {
  ColumnTypeMeta,
  DriverTablePageRequest,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";
import { mockMongoCursorIterator } from "../support/mockMongoCursorIterator";

type MongoDocument = Record<string, unknown>;

// find() honours limit() only: criteria are asserted, not evaluated.
function setup(documents: MongoDocument[]) {
  const driver = new MongoDBDriver({ id: "s", name: "S", type: "mongodb" });
  const find = vi.fn((_criteria: unknown, _options?: unknown) => {
    let limit = Number.POSITIVE_INFINITY;
    const cursor = {
      sort: vi.fn(() => cursor),
      skip: vi.fn(() => cursor),
      limit: vi.fn((value: number) => {
        limit = value;
        return cursor;
      }),
      toArray: vi.fn(async () => documents.slice(0, limit)),
      [Symbol.asyncIterator]: mockMongoCursorIterator,
    };
    return cursor;
  });
  const collection = {
    find,
    aggregate: vi.fn(() => ({
      [Symbol.asyncIterator]: mockMongoCursorIterator,
      toArray: async () => [],
    })),
    countDocuments: vi.fn(async () => documents.length),
  };
  Object.assign(driver, {
    connected: true,
    client: {
      db: () => ({
        collection: () => collection,
        listCollections: () => ({
          toArray: async () => [{ name: "items", type: "collection" }],
        }),
      }),
    },
  });
  // The criteria of the page read; the first find() calls are schema samples.
  const pageCriteria = () =>
    find.mock.calls.find(
      ([criteria]) =>
        criteria !== undefined &&
        criteria !== null &&
        Object.keys(criteria as object).length > 0,
    )?.[0];
  return { driver, find, pageCriteria, count: collection.countDocuments };
}

function request(
  filters: FilterExpression[],
  overrides: Partial<DriverTablePageRequest> = {},
): DriverTablePageRequest {
  return {
    database: "db",
    schema: "",
    table: "items",
    page: 1,
    pageSize: 100,
    filters,
    sort: null,
    skipCount: false,
    omitRowIdentity: true,
    ...overrides,
  };
}

const sampleDisagreement = [
  ...Array.from({ length: 50 }, (_, index) => ({ _id: index + 1, ref: "100" })),
  { _id: 51, ref: 100 },
];

describe("MongoDB filters use the schema observation they were validated against", () => {
  it("compares as the 50-document metadata sample says, not as the larger page sample", async () => {
    const { driver, pageCriteria } = setup(sampleDisagreement);
    const ref = (await driver.describeColumns("db", "", "items")).find(
      (column) => column.name === "ref",
    );
    expect(ref?.mongoMixedNumericText).toBeUndefined();
    await driver.readTablePage(
      request([{ column: "ref", operator: "eq", value: "100" }]),
    );
    expect(pageCriteria()).toEqual({ ref: "100" });
  });

  it("refuses, before reading a page, when the field's types changed since validation", async () => {
    const stale = setup(sampleDisagreement);
    const validated = await stale.driver.describeColumns("db", "", "items");
    const { driver, find } = setup([
      { _id: 0, ref: 100 },
      ...sampleDisagreement,
    ]);
    const error = await driver
      .readTablePage(
        request([{ column: "ref", operator: "eq", value: "100" }], {
          filterColumns: validated,
        }),
      )
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toContain("Refresh the table");
    // Only the schema sample was read.
    expect(find).toHaveBeenCalledTimes(1);
    expect(find.mock.calls[0]?.[0]).toEqual({});
  });

  it("keeps the mixed string/number rule on copies of the column metadata", async () => {
    const { driver } = setup([
      { _id: 1, ref: "100" },
      { _id: 2, ref: 100 },
    ]);
    const columns = (await driver.describeColumns("db", "", "items")).map(
      (column) => ({ ...column }),
    );
    const internal = driver as unknown as {
      buildMongoFilterCriteria(
        filters: FilterExpression[],
        columns: ColumnTypeMeta[],
      ): Record<string, unknown>;
    };
    const ref = columns.find((column) => column.name === "ref");
    expect(ref?.mongoMixedNumericText).toBe(true);
    const numeric = internal.buildMongoFilterCriteria(
      [{ column: "ref", operator: "eq", value: "100" }],
      columns,
    ) as { ref: unknown };
    expect(typeof numeric.ref).toBe("object");
    expect(String(numeric.ref)).toBe("100");
    expect(
      internal.buildMongoFilterCriteria(
        [{ column: "ref", operator: "eq", value: '"100"' }],
        columns,
      ),
    ).toEqual({ ref: "100" });
  });

  it.each([
    [
      "0.1",
      {
        $or: [
          { ref: { $eq: Decimal128.fromString("0.1") } },
          { ref: { $eq: new Double(0.1) } },
        ],
      },
    ],
    [
      "0.10000000000000001",
      { ref: Decimal128.fromString("0.10000000000000001") },
    ],
    ['"0.1"', { ref: "0.1" }],
  ])("uses only exact candidates for mixed Double/string equality with %s", async (value, criteria) => {
    const { driver, pageCriteria } = setup([
      { _id: 1, ref: new Double(0.1) },
      { _id: 2, ref: "0.1" },
    ]);
    const columns = await driver.describeColumns("db", "", "items");
    expect(columns.find(({ name }) => name === "ref")).toMatchObject({
      nativeType: "double",
      mongoMixedNumericText: true,
    });
    await driver.readTablePage(
      request([{ column: "ref", operator: "eq", value }], {
        filterColumns: columns,
      }),
    );
    expect(pageCriteria()).toEqual(criteria);
  });

  it.each([
    "7",
    new ObjectId("64a1b2c3d4e5f67890abcdef"),
  ])("carries an absent field's validated predicate (%s)", async (value) => {
    const stale = setup([{ _id: 1, ref: value }]);
    const filterColumns = await stale.driver.describeColumns("db", "", "items");
    const { driver, pageCriteria } = setup([{ _id: 2 }]);
    await driver.readTablePage(
      request([{ column: "ref", operator: "eq", value: String(value) }], {
        filterColumns,
      }),
    );
    expect(pageCriteria()).toEqual({ ref: value });
  });

  it.each([
    "",
    "  ",
  ])("accepts blank exact text through TableReadService: %j", async (value) => {
    const { driver, pageCriteria } = setup([
      { _id: 1, ref: 7 },
      { _id: 2, ref: value },
    ]);
    const service = new TableReadService({
      getDriver: () => driver,
      getConnection: () => ({ id: "s", type: "mongodb" }),
    } as unknown as ConnectionManager);
    await service.getPage("s", "db", "", "items", 1, 10, [
      { column: "ref", operator: "eq", value },
    ]);
    expect(pageCriteria()).toEqual({ ref: value });
  });

  it("keeps the rows when count fails, but does not swallow cancellation", async () => {
    const { driver, count } = setup([{ _id: 1 }]);
    count.mockRejectedValueOnce(new Error("count failed"));
    expect(await driver.readTablePage(request([]))).toMatchObject({
      rows: [{ _id: 1 }],
      totalCount: 1,
      totalCountIsLowerBound: true,
    });
    const cancelled = new Error("cancelled");
    cancelled.name = "AbortError";
    count.mockRejectedValueOnce(cancelled);
    await expect(driver.readTablePage(request([]))).rejects.toBe(cancelled);
  });
});

const mongoUri =
  process.env.RAPIDB_MONGO_PREFLIGHT_AUDIT_URL ??
  (process.env.RAPIDB_LIVE_NOSQL === "1"
    ? "mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/admin"
    : undefined);

it.skipIf(!mongoUri)(
  "matches the Double and Decimal128 but not the string in a live mixed MongoDB column",
  async () => {
    const database = `rapidb_mixed_filter_${randomUUID()}`;
    const client = new MongoClient(mongoUri ?? "");
    const driver = new MongoDBDriver({
      id: database,
      name: database,
      type: "mongodb",
      connectionUri: mongoUri,
      database,
    });
    try {
      await client
        .db(database)
        .collection("items")
        .insertMany([
          { label: "double", ref: new Double(0.1) },
          { label: "string", ref: "0.1" },
          { label: "decimal", ref: Decimal128.fromString("0.1") },
        ]);
      await driver.connect();
      const columns = await driver.describeColumns(database, "", "items");
      expect(columns.find(({ name }) => name === "ref")).toMatchObject({
        nativeType: "double",
        mongoMixedNumericText: true,
      });
      const labels = async (value: string) => {
        const page = await driver.readTablePage(
          request([{ column: "ref", operator: "eq", value }], {
            database,
            filterColumns: columns,
          }),
        );
        return page.rows.map(({ label }) => label).sort();
      };
      expect(await labels("0.1")).toEqual(["decimal", "double"]);
      expect(await labels('"0.1"')).toEqual(["string"]);
    } finally {
      try {
        await client.db(database).dropDatabase();
      } finally {
        await Promise.all([driver.disconnect(), client.close()]);
      }
    }
  },
);

describe("MongoDB Contains on strings mixed with ObjectIds", () => {
  const hex = "64a1b2c3d4e5f67890abcdef";
  it.each([
    [
      "string first",
      [
        { _id: 1, ref: hex },
        { _id: 2, ref: new ObjectId(hex) },
      ],
    ],
    [
      "ObjectId first",
      [
        { _id: 2, ref: new ObjectId(hex) },
        { _id: 1, ref: hex },
      ],
    ],
  ])("matches both displayed values, %s", async (_label, documents) => {
    const { driver, find } = setup(documents);
    const ref = (await driver.describeColumns("db", "", "items")).find(
      (column) => column.name === "ref",
    );
    expect(ref?.filterOperators).toContain("like");
    expect(ref?.filterOperators).not.toContain("eq");
    const page = await driver.readTablePage(
      request([{ column: "ref", operator: "like", value: "64a1b2" }]),
    );
    expect(page.rows.map((row) => row._id).sort()).toEqual([1, 2]);
    expect(page.totalCount).toBe(2);
    // Compared in RapiDB: no $regex, which would match the strings only.
    expect(JSON.stringify(find.mock.calls)).not.toContain("$regex");
  });

  it("keeps a Contains validated on the same text types seen in a different order", async () => {
    const original = [
      { _id: 1, ref: hex },
      { _id: 2, ref: new ObjectId(hex) },
    ];
    const filterColumns = await setup(original).driver.describeColumns(
      "db",
      "",
      "items",
    );
    const { driver } = setup([...original].reverse());
    const page = await driver.readTablePage(
      request([{ column: "ref", operator: "like", value: "64a1" }], {
        filterColumns,
      }),
    );
    expect(page.rows.map((row) => row._id).sort()).toEqual([1, 2]);
  });

  it("keeps text equality native when another filter is local", async () => {
    const { driver, pageCriteria } = setup([
      { _id: 1, ref: new ObjectId(hex), v: "wanted" },
    ]);
    await driver.readTablePage(
      request([
        { column: "ref", operator: "like", value: "64a1" },
        { column: "v", operator: "eq", value: "wanted" },
      ]),
    );
    expect(pageCriteria()).toEqual({ v: "wanted" });
  });
});

describe("MongoDB string fields take Equals, Not equal and In list values as given", () => {
  const documents = [
    { _id: 1, v: '"quoted"' },
    { _id: 2, v: "quoted" },
    { _id: 3, v: "" },
    { _id: 4, v: "  " },
  ];

  it.each([
    ['"quoted"', { v: '"quoted"' }],
    ["'quoted'", { v: "'quoted'" }],
    ["", { v: "" }],
    ["  ", { v: "  " }],
    [" quoted ", { v: " quoted " }],
  ])("eq %j", async (value, criteria) => {
    const { driver, find } = setup(documents);
    await driver.readTablePage(
      request([{ column: "v", operator: "eq", value }]),
    );
    expect(find.mock.calls.at(-1)?.[0]).toEqual(criteria);
  });

  it("neq and in keep quotes too", async () => {
    const { driver, find } = setup(documents);
    await driver.readTablePage(
      request([{ column: "v", operator: "neq", value: '"quoted"' }]),
    );
    expect(find.mock.calls.at(-1)?.[0]).toEqual({
      $and: [{ v: { $ne: '"quoted"' } }],
    });
    await driver.readTablePage(
      request([{ column: "v", operator: "in", value: '"quoted", quoted' }]),
    );
    expect(find.mock.calls.at(-1)?.[0]).toEqual({
      v: { $in: ['"quoted"', "quoted"] },
    });
  });

  it("an all-space value on a field mixing strings and numbers is a string as given", async () => {
    const { driver, find } = setup([
      { _id: 1, v: "  " },
      { _id: 2, v: 7 },
    ]);
    await driver.readTablePage(
      request([{ column: "v", operator: "eq", value: "  " }]),
    );
    expect(find.mock.calls.at(-1)?.[0]).toEqual({ v: "  " });
    await driver.readTablePage(
      request([{ column: "v", operator: "neq", value: "" }]),
    );
    expect(find.mock.calls.at(-1)?.[0]).toEqual({ $and: [{ v: { $ne: "" } }] });
  });

  it("refuses a number no BSON type holds before any document is read", async () => {
    const { driver, find } = setup([
      { _id: 1, n: 1.5 },
      { _id: 2, n: 2.5 },
    ]);
    const error = await driver
      .readTablePage(
        request([{ column: "n", operator: "gt", value: "1e99999" }]),
      )
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(find).toHaveBeenCalledTimes(1);
  });

  it("refuses a malformed literal before any document is read", async () => {
    const { driver, find } = setup([
      { _id: 1, v: "a" },
      { _id: 2, v: 7 },
    ]);
    const error = await driver
      .readTablePage(request([{ column: "v", operator: "eq", value: '"a"b"' }]))
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toContain("[RapiDB Filter] Column v");
    // The schema sample only: no page read and no scan in the extension.
    expect(find).toHaveBeenCalledTimes(1);
    expect(find.mock.calls[0]?.[0]).toEqual({});
  });
});
