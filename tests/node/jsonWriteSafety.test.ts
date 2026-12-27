import { Decimal128, Long } from "mongodb";
import { describe, expect, it, vi } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { ElasticsearchSerializer } from "../../src/extension/dbDrivers/elasticsearchSerializer";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { prepareApplyChangesPlan } from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { parseJsonForWrite } from "../../src/extension/utils/jsonWriteSafety";
import { NUMERIC_COMPARISON_LIMITS } from "../../src/shared/numericNormalization";
import {
  elasticsearchKeys,
  elasticsearchSourceMetadata,
} from "../support/elasticsearchIdentity";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockStandaloneMongoClient } from "../support/mockStandaloneMongoClient";
import { applyChangesTransactional } from "../support/tableMutations";

const unsafe = [
  "9007199254740993",
  "-9007199254740993",
  "9.007199254740993e15",
  "9007199254740993.0",
  "1000000000000000100",
  "0.10000000000000001",
  "1e400",
  "1e-400",
  `1${"0".repeat(5000)}`,
];
const column = {
  name: "_source",
  nativeType: "object",
  category: "json",
} as ColumnTypeMeta;
const idColumn: ColumnTypeMeta = {
  ...column,
  name: "_id",
  category: "text",
  nativeType: "string",
  isPrimaryKey: true,
};
const drivers = [
  new ElasticsearchDriver({ id: "es", name: "es", type: "elasticsearch" }),
  new MongoDBDriver({ id: "mongo", name: "mongo", type: "mongodb" }),
];

describe("JSON numeric write safety", () => {
  it.each(
    unsafe,
  )("rejects nested inaccurate token %s before coercion", (token) => {
    const text = `{"nested":[{"amount":${token}}]}`;
    expect(() => parseJsonForWrite(text)).toThrow(/numeric precision/);
    for (const driver of drivers) {
      expect(() => driver.coerceInputValue(text, column)).toThrow(
        /numeric precision/,
      );
      expect(driver.checkPersistedEdit(column, text)).toMatchObject({
        ok: false,
        shouldVerify: false,
        message: expect.stringContaining("numeric precision"),
      });
    }
  });

  it.each([
    "42",
    "9007199254740992",
    "13000.0",
    "1e3",
    "1E+23",
    "0.1",
    "-0",
    "-0.0",
    '"9007199254740993"',
    "null",
    "true",
  ])("allows unchanged numeric value or nonnumber %s", (token) => {
    const text = `{"amount":${token}}`;
    expect(parseJsonForWrite(text)).toEqual(JSON.parse(text));
    for (const driver of drivers) {
      expect(driver.coerceInputValue(text, column)).toEqual(JSON.parse(text));
      expect(driver.checkPersistedEdit(column, text)).toBeNull();
    }
  });

  it("does not treat string contents/keys/marker-like objects as numbers", () => {
    const text =
      '{"__proto__":{"raw":"9007199254740993"},"9007199254740993":"escaped \\" 1e400"}';
    expect(parseJsonForWrite(text)).toEqual(JSON.parse(text));
  });

  it("validates strict JSON syntax and every duplicate-key token", () => {
    expect(() => parseJsonForWrite('{"x":01}')).toThrow(SyntaxError);
    expect(() => parseJsonForWrite('{"x":9007199254740993,"x":1}')).toThrow(
      /numeric precision/,
    );
  });

  it("fails closed when bounded decimal comparison cannot compare a finite token", () => {
    expect(() =>
      parseJsonForWrite(
        `0.${"0".repeat(NUMERIC_COMPARISON_LIMITS.maxTokenLength)}`,
      ),
    ).toThrow(/numeric precision/);
  });

  it("leaves typed exact BSON scalars untouched", () => {
    for (const value of [
      Long.fromString("9007199254740993"),
      Decimal128.fromString("9007199254740993"),
    ]) {
      expect(drivers[1].coerceInputValue(value, column)).toBe(value);
    }
  });

  it.each([
    "json",
    "array",
  ] as const)("allows repairing existing Mongo %s doubles while retaining the optimistic predicate", async (category) => {
    const mongo = new MongoDBDriver({
      id: "mongo",
      name: "mongo",
      type: "mongodb",
    });
    const updateOne = vi
      .fn()
      .mockResolvedValue({ acknowledged: true, matchedCount: 1 });
    Object.assign(mongo, {
      connected: true,
      client: mockStandaloneMongoClient({ updateOne }),
    });
    const meta: ColumnTypeMeta = { ...column, name: "payload", category };
    const oldText =
      category === "json"
        ? '{"amount":1000000000000000100}'
        : "[1000000000000000100]";
    const newText = category === "json" ? '{"amount":42}' : "[42]";
    const manager = createFakeConnectionManager({
      getConnection: () => ({ readOnly: false }),
      getDriver: () => mongo,
    });
    const result = await applyChangesTransactional(
      manager,
      "mongo",
      "db",
      "",
      "items",
      [
        {
          primaryKeys: {
            _id: { $rapidbMongoId: { type: "string", value: "actual" } },
          },
          changes: { payload: newText },
          originalValues: { payload: oldText },
        },
      ],
      [meta, idColumn],
    );
    expect(result.success).toBe(true);
    expect(updateOne.mock.calls[0][0]).toEqual({
      _id: { $eq: "actual" },
      payload: { $eq: JSON.parse(oldText) },
      $expr: {
        $and: [{ $eq: ["$payload", { $literal: JSON.parse(oldText) }] }],
      },
    });
    expect(updateOne.mock.calls[0][1]).toEqual({
      $set: { payload: JSON.parse(newText) },
    });
    expect(() => mongo.coerceInputValue(oldText, meta)).toThrow(
      /numeric precision/,
    );
  });

  it("allows safe Elasticsearch repairs with existing imprecise display originals", async () => {
    const es = new ElasticsearchDriver({
      id: "es",
      name: "es",
      type: "elasticsearch",
    });
    const columns = await es.describeColumns("db", "", "items");
    const manager = createFakeConnectionManager({
      getConnection: () => ({ readOnly: false }),
      getDriver: () => es,
    });
    expect(
      prepareApplyChangesPlan(
        manager,
        "es",
        "db",
        "",
        "items",
        [
          {
            primaryKeys: elasticsearchKeys(es, "actual", "items"),
            changes: { _source: '{"amount":42}' },
            originalValues: { _source: '{"amount":9007199254740993}' },
          },
        ],
        columns,
      ).executable,
    ).toBe(true);
  });

  it("rejects inaccurate REST writes and entire REST batches before SDK calls", async () => {
    const es = new ElasticsearchDriver({
      id: "es",
      name: "es",
      type: "elasticsearch",
    });
    const index = vi.fn();
    const update = vi.fn();
    Object.assign(es, { connected: true, client: { index, update } });
    await expect(
      es.query('PUT /items/_doc/a\n{"amount":9007199254740993}'),
    ).rejects.toThrow(/numeric precision/);
    await expect(
      es.query(
        'PUT /items/_doc/a\n{"amount":42}\nPOST /items/_update/b\n{"doc":{"amount":9007199254740993}}',
      ),
    ).rejects.toThrow(/numeric precision/);
    expect(index).not.toHaveBeenCalled();
    expect(update).not.toHaveBeenCalled();
  });

  const elasticsearch = () => {
    const driver = new ElasticsearchDriver({
      id: "es",
      name: "es",
      type: "elasticsearch",
    });
    const index = vi.fn().mockResolvedValue({ result: "created" });
    const update = vi.fn().mockResolvedValue({ result: "updated" });
    const get = vi.fn(async ({ index: name }: { index: string }) =>
      elasticsearchSourceMetadata(name),
    );
    Object.assign(driver, {
      connected: true,
      client: { index, update, indices: { get } },
    });
    const sent = (value: unknown) =>
      new ElasticsearchSerializer().serialize(value as Record<string, unknown>);
    return { driver, index, update, sent };
  };

  it("sends the numbers of an Elasticsearch request in the spelling they were typed in", async () => {
    const { driver, index, update, sent } = elasticsearch();
    const body =
      '{"price":10.0,"nested":[{"a":1.50},1e3,[1E+2,0.10]],"__proto__":{"x":2.0},"big":1000000000000000000000,"zero":-0.0,"text":"1.0","same":10}';
    await driver.query(
      `PUT /items/_doc/1\n${body}\nPOST /items/_update/1\n{"doc":${body}}`,
    );
    expect(sent(index.mock.calls[0][0].document)).toBe(body);
    expect(sent(update.mock.calls[0][0].body)).toBe(`{"doc":${body}}`);
    const { items } = ElasticsearchDriver.describeQueryRequests(
      'PUT /items/_doc/1\n{"price":10.0}',
    );
    expect(items[0]).toContain('"price": 10.0');
  });

  it("keeps the spelling of untouched and typed numbers in Elasticsearch table edits and inserts", async () => {
    const { driver, index, update, sent } = elasticsearch();
    const stored =
      '{"price":1.0,"list":[2.50,{"x":1e3}],"big":9007199254740993}';
    const hit = (
      new ElasticsearchSerializer().deserialize(
        `{"hits":{"hits":[{"_id":"1","_source":${stored}}]}}`,
      ) as { hits: { hits: { _source: unknown }[] } }
    ).hits.hits[0];
    const [row] = (
      driver as unknown as {
        hitsToRows(hits: unknown[]): { _source: string }[];
      }
    ).hitsToRows([hit]);
    expect(row._source).toBe(stored);

    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "es", readOnly: false }),
      getDriver: () => driver,
    });
    const columns = await driver.describeColumns("db", "", "items");
    const next = '{"price":1.0,"list":[2.50,{"x":7.0}]}';
    const result = await applyChangesTransactional(
      manager,
      "es",
      "db",
      "",
      "items",
      [
        {
          primaryKeys: elasticsearchKeys(driver, "1", "items"),
          changes: { _source: next },
          originalValues: { _source: row._source },
        },
      ],
      columns,
    );
    expect(result.success).toBe(true);
    const { params } = update.mock.calls[0][0].script;
    expect(sent(params)).toBe(`{"original":${stored},"next":${next}}`);

    const service = new TableMutationService(manager, {
      getColumns: async () => columns,
    });
    const plan = await service.prepareInsertRow("es", "db", "", "items", {
      _source: '{"price":7.0}',
    });
    expect(JSON.stringify(plan)).toContain('\\"price\\": 7.0');
    await service.executePreparedInsertPlan(plan);
    expect(sent(index.mock.calls[0][0].document)).toBe('{"price":7.0}');
  });

  it("refuses a repeated JSON key before anything is sent to Elasticsearch", async () => {
    const { driver, index } = elasticsearch();
    await expect(
      driver.query('PUT /items/_doc/1\n{"a":[{"b":1.0,"\\u0062":2}]}'),
    ).rejects.toThrow(/key "b" more than once/);
    expect(index).not.toHaveBeenCalled();
    expect(() => driver.coerceInputValue('{"a":1,"a":2}', column)).toThrow(
      /key "a" more than once/,
    );
    expect(
      driver
        .getCapabilities()
        .readOnlyQueryGuard(
          'POST /items/_search\n{"size":1,"size":2,"query":{}}',
        ),
    ).toMatchObject({ allowed: false });
    // The same key in different objects is fine.
    expect(
      driver.coerceInputValue('{"a":{"a":1},"b":[{"a":1},{"a":2}]}', column),
    ).toEqual({ a: { a: 1 }, b: [{ a: 1 }, { a: 2 }] });
  });

  it("retains Mongo syntax fallback without swallowing precision errors, and preserves display", () => {
    const mongo = drivers[1];
    expect(mongo.coerceInputValue("not JSON", column)).toBe("not JSON");
    const text = '{"amount":9007199254740993}';
    expect(mongo.formatOutputValue(text, column)).toBe(text);
    expect(() =>
      mongo.coerceInputValue(text, { ...column, category: "array" }),
    ).toThrow(/numeric precision/);
  });

  it.each(
    drivers,
  )("rejects inserts, updates and whole batches before driver writes (%s)", async (driver) => {
    const insert = vi.spyOn(driver, "insertRow");
    const update = vi.spyOn(driver, "updateRows");
    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "test", readOnly: false }),
      getDriver: () => driver,
    });
    const service = new TableMutationService(manager, {
      getColumns: async () => [column],
    });
    const bad = { _source: '{"amount":9007199254740993}' };
    await expect(
      service.prepareInsertRow("test", "db", "", "items", bad),
    ).rejects.toThrow(/numeric precision/);
    const result = await applyChangesTransactional(
      manager,
      "test",
      "db",
      "",
      "items",
      [
        { primaryKeys: { _id: "a" }, changes: { _source: '{"amount":42}' } },
        { primaryKeys: { _id: "b" }, changes: bad },
      ],
      [column],
    );
    expect(result).toMatchObject({
      success: false,
      failedRows: [1],
      error: expect.stringMatching(/numeric precision/),
    });
    expect(insert).not.toHaveBeenCalled();
    expect(update).not.toHaveBeenCalled();
    vi.restoreAllMocks();
  });
});
