import {
  Binary,
  BSON,
  BSONRegExp,
  Decimal128,
  type Document,
  Double,
  Int32,
  Long,
  ObjectId,
} from "mongodb";
import { describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import {
  REDIS_COMPARE_DELETE,
  REDIS_OBSERVE_DELETE,
} from "../../src/extension/dbDrivers/redisDeleteObservation";
import {
  createDriverTimeoutSettingsSnapshot,
  createTimeoutAwareDriver,
} from "../../src/extension/dbDrivers/timeout";
import type {
  ColumnTypeMeta,
  IDBDriver,
  NoSqlDeleteObservation,
} from "../../src/extension/dbDrivers/types";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { TableReadService } from "../../src/extension/table/tableReadService";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockStandaloneMongoClient } from "../support/mockStandaloneMongoClient";

const table = "items";
const schema = "";
const idHex = "507f1f77bcf86cd799439011";
const mongoKeys = (type = "objectId") => ({
  _id: { $rapidbMongoId: { type, value: idHex } },
});

function harness(
  driver: IDBDriver,
  type: "mongodb" | "redis" | "dynamodb",
  database: string,
  key: string,
) {
  const columns: ColumnTypeMeta[] = [
    {
      name: key,
      type: "string",
      nativeType: "string",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      isForeignKey: false,
      filterable: true,
      filterOperators: [],
      valueSemantics: "plain",
    },
  ];
  vi.spyOn(driver, "describeColumns").mockResolvedValue(columns);
  let current = driver;
  const manager = createFakeConnectionManager({
    getConnection: () => ({ id: type, type }),
    getDriver: () => current,
  });
  const service = new TableReadService(manager);
  const mutations = new TableMutationService(manager, service);
  return {
    columns,
    mutations,
    replaceDriver: (driver: IDBDriver) => {
      current = driver;
    },
    read: () =>
      service.getPage(type, database, schema, table, 1, 50, [], null, {
        skipCount: true,
      }),
    preview: (
      keys: Record<string, unknown>[],
      observations: readonly (NoSqlDeleteObservation | null)[],
      target = table,
    ) =>
      mutations.prepareDeleteRowsPlan(
        type,
        database,
        schema,
        target,
        keys,
        undefined,
        observations,
      ),
  };
}

const entriesOf = (value: unknown): Array<[string, unknown]> =>
  value instanceof Map ? [...value] : Object.entries(value as Document);

function mongoMatch(
  doc: Document,
  filter: Document,
  timeSeries: boolean,
): boolean {
  if (
    !Buffer.from(BSON.serialize({ id: doc._id })).equals(
      BSON.serialize({ id: filter._id.$eq }),
    )
  )
    return false;
  const bsonType = (value: unknown) =>
    value === undefined
      ? "missing"
      : value === null
        ? "null"
        : value instanceof ObjectId
          ? "objectId"
          : value instanceof Int32
            ? "int"
            : value instanceof Long
              ? "long"
              : value instanceof Double
                ? "double"
                : value instanceof Decimal128
                  ? "decimal"
                  : value instanceof RegExp || value instanceof BSONRegExp
                    ? "regex"
                    : value instanceof Binary
                      ? "binData"
                      : Array.isArray(value)
                        ? "array"
                        : typeof value;
  const numeric = (value: unknown): string | undefined => {
    if (value instanceof Double || value instanceof Int32)
      return value.value === 0 ? "0" : String(value.value);
    if (typeof value === "number") return value === 0 ? "0" : String(value);
    if (value instanceof Long) return value.toString();
    if (value instanceof Decimal128) {
      const n = Number(value.toString());
      return n === 0 ? "0" : String(n);
    }
    return undefined;
  };
  const schema = filter.$jsonSchema;
  if (
    schema &&
    (schema.additionalProperties !== false ||
      schema.required.some((key: string) => !Object.hasOwn(doc, key)) ||
      Object.keys(doc).some((key) => !Object.hasOwn(schema.properties, key)))
  )
    return false;
  const evaluate = (expr: unknown, vars: Document): unknown => {
    if (typeof expr === "string" && expr.startsWith("$$")) {
      const [name, property] = expr.slice(2).split(".");
      return property ? vars[name]?.[property] : vars[name];
    }
    if (typeof expr === "string" && expr.startsWith("$"))
      return doc[expr.slice(1)];
    if (expr === null || typeof expr !== "object") return expr;
    const [[op, args]] = Object.entries(expr);
    const run = (value: unknown) => evaluate(value, vars);
    switch (op) {
      case "$literal":
        return args;
      case "$type":
        return bsonType(run(args));
      case "$eq": {
        const left = run(args[0]);
        const right = run(args[1]);
        const [a, b] = [numeric(left), numeric(right)];
        if (a !== undefined && b !== undefined) return a === b;
        return Buffer.from(BSON.serialize({ value: left })).equals(
          BSON.serialize({ value: right }),
        );
      }
      case "$toString": {
        const value = run(args);
        return value instanceof Decimal128 ? value.toString() : String(value);
      }
      case "$atan2": {
        const [y, x] = (args as unknown[]).map(run);
        const number = (value: unknown) =>
          value instanceof Double ? value.value : Number(value);
        return Math.atan2(number(y), number(x));
      }
      case "$lt": {
        const [left, right] = (args as unknown[]).map(run);
        return (left as number) < (right as number);
      }
      case "$and":
        return (args as unknown[]).every(run);
      case "$cond":
        return run(run(args[0]) ? args[1] : args[2]);
      case "$objectToArray":
        return entriesOf(run(args)).map(([k, v]) => ({ k, v }));
      case "$let":
        return evaluate(args.in, {
          ...vars,
          ...Object.fromEntries(
            Object.entries(args.vars).map(([key, value]) => [key, run(value)]),
          ),
        });
      case "$map":
        return (run(args.input) as unknown[]).map((value) =>
          evaluate(args.in, { ...vars, [args.as]: value }),
        );
      case "$arrayElemAt":
        return (run(args[0]) as unknown[])[args[1]];
      case "$size":
        return (run(args) as unknown[]).length;
      default:
        throw new Error(`Unexpected expression ${op}`);
    }
  };
  // In a time series delete $$ROOT is the internal bucket.
  const ROOT = timeSeries ? { control: {}, meta: {}, data: {} } : doc;
  return evaluate(filter.$expr, { ROOT }) === true;
}

function mongoHarness(doc: Document, raw = true, type = "collection") {
  const driver = new MongoDBDriver({
    id: "mongodb",
    name: "Mongo",
    type: "mongodb",
  });
  const h = harness(driver, "mongodb", "db", "_id");
  let current: Document | undefined = doc;
  const cursor = {
    sort: () => cursor,
    skip: () => cursor,
    limit: () => cursor,
    async *[Symbol.asyncIterator]() {
      if (current) yield raw ? BSON.serialize(current) : current;
    },
  };
  const find = vi.fn(() => cursor);
  const remove = vi.fn(async (filter: Document, _options: unknown) => {
    const deletedCount =
      current && mongoMatch(current, filter, type === "timeseries") ? 1 : 0;
    if (deletedCount) current = undefined;
    return { acknowledged: true, deletedCount };
  });
  const client = mockStandaloneMongoClient({ find, deleteOne: remove });
  Object.assign(driver, {
    connected: true,
    client,
    describeSchemaColumns: async (...args: unknown[]) => {
      (args[5] as (type: string) => void)(type);
      return h.columns;
    },
  });
  return {
    ...h,
    driver,
    client,
    find,
    remove,
    replaceRow: (doc: Document) => {
      current = doc;
    },
    current: () => current,
  };
}

describe("MongoDB observed grid delete", () => {
  const doc = () => ({
    _id: new ObjectId(idHex),
    nested: {
      nullable: null,
      numbers: [
        new Int32(7),
        Long.fromString("9007199254740993"),
        new Double(0.5),
      ],
    },
    data: new Binary(Buffer.from([0, 0xff]), 128),
  });

  it("binds the observation to the native _id and target, then deletes a matching BSON document", async () => {
    const h = mongoHarness(doc());
    const { noSqlDeleteObservations = [] } = await h.read();
    await expect(
      h.preview([mongoKeys("string")], noSqlDeleteObservations),
    ).rejects.toThrow(/exact BSON/);
    await expect(
      h.preview([mongoKeys()], noSqlDeleteObservations, "another"),
    ).rejects.toThrow(/exact BSON/);
    expect(h.remove).not.toHaveBeenCalled();
    const plan = await h.preview(
      [mongoKeys(), mongoKeys()],
      [noSqlDeleteObservations[0], noSqlDeleteObservations[0]],
    );
    if (!plan) throw new Error("Expected an observed delete plan");
    await h.mutations.executePreparedDeletePlan(plan);
    expect(h.remove).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        _id: { $eq: new ObjectId(idHex) },
        $expr: expect.any(Object),
      }),
      { collation: { locale: "simple" } },
    );
    expect(h.current()).toBeUndefined();
  });

  it.each([
    [doc(), false],
    [{ ...doc(), value: new Double(Number.NaN) }, true],
    [{ ...doc(), value: Decimal128.fromString("NaN") }, true],
  ])("refuses a row without exact provenance or exact equality before a write", async (doc, raw) => {
    const h = mongoHarness(doc, raw);
    const page = await h.read();
    expect(page.noSqlDeleteObservations).toEqual([null]);
    await expect(
      h.preview([mongoKeys()], page.noSqlDeleteObservations ?? []),
    ).rejects.toThrow(/exact BSON/);
    expect(h.remove).not.toHaveBeenCalled();
  });

  const byYear = (...years: string[]) => ({
    _id: new ObjectId(idHex),
    years: new Map(years.map((year) => [year, new Int32(1)])),
  });

  it.each([
    [byYear("2024", "2023"), byYear("2023", "2024"), "collection"],
    [doc(), { ...doc(), extra: new Int32(1) }, "timeseries"],
    [
      { ...doc(), value: new Int32(1) },
      { ...doc(), value: new Double(1) },
      "timeseries",
    ],
  ])("deletes the exact row, but not a changed one: %#", async (row, changed, type) => {
    for (const next of [row, changed]) {
      const h = mongoHarness(row, true, type);
      const page = await h.read();
      const plan = await h.preview(
        [mongoKeys()],
        page.noSqlDeleteObservations ?? [],
      );
      if (!plan) throw new Error("Expected an observed delete plan");
      h.replaceRow(next);
      const outcome = await h.mutations
        .executePreparedDeletePlan(plan)
        .catch((error: unknown) => error);
      expect(h.remove).toHaveBeenCalledOnce();
      expect(h.current()).toBe(next === row ? undefined : changed);
      if (next !== row)
        expect(outcome).toMatchObject({
          deleteResult: { rowOutcomes: [{ status: "notfound" }] },
        });
    }
  });

  it("ends with an unknown outcome when the server never answers", async () => {
    const h = mongoHarness(doc());
    h.replaceDriver(
      createTimeoutAwareDriver(h.driver, () =>
        createDriverTimeoutSettingsSnapshot({ dbOperationTimeoutSeconds: 1 }),
      ),
    );
    const plan = await h.preview(
      [mongoKeys()],
      (await h.read()).noSqlDeleteObservations ?? [],
    );
    if (!plan) throw new Error("Expected an observed delete plan");
    vi.useFakeTimers();
    try {
      h.remove.mockReturnValue(new Promise(() => {}));
      const outcome = h.mutations
        .executePreparedDeletePlan(plan)
        .catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(h.remove).toHaveBeenCalledOnce();
      expect(await outcome).toMatchObject({
        deleteResult: {
          outcomeUnknown: true,
          rowOutcomes: [{ status: "unknown" }],
        },
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("rechecks topology after preview and does not attempt a write through a router", async () => {
    const h = mongoHarness(doc());
    const plan = await h.preview(
      [mongoKeys()],
      (await h.read()).noSqlDeleteObservations ?? [],
    );
    if (!plan) throw new Error("Expected an observed delete plan");
    const hello = {
      ok: 1,
      isWritablePrimary: true,
      maxWireVersion: 21,
      msg: "isdbgrid",
    };
    vi.spyOn(h.client, "db").mockReturnValue({
      command: async () => hello,
      collection: () => ({}),
    });
    await expect(
      h.mutations.executePreparedDeletePlan(plan),
    ).rejects.toMatchObject({
      deleteResult: {
        outcomeUnknown: false,
        rowOutcomes: [{ status: "skipped" }],
      },
    });
    expect(h.remove).not.toHaveBeenCalled();
  });
});

function redisHarness() {
  const driver = new RedisDriver({ id: "redis", name: "Redis", type: "redis" });
  const h = harness(driver, "redis", "db0", "key");
  const state = new Map<
    string,
    {
      type: string;
      bytes: Buffer;
      expiry: number;
      rawValue?: Buffer[];
      visibleHash?: Buffer;
    }
  >([
    [
      "a",
      {
        type: "string",
        bytes: Buffer.from([0xff, 0x00]),
        expiry: 1876000000000,
      },
    ],
    ["b", { type: "string", bytes: Buffer.alloc(0), expiry: -1 }],
    ["c", { type: "string", bytes: Buffer.from("last"), expiry: -1 }],
  ]);
  const sendCommand = vi.fn(
    async ([
      command,
      script,
      count,
      key,
      type,
      expiry,
      bytes,
      visibleHash,
    ]: ReadonlyArray<string | Buffer>) => {
      const row = state.get(String(key));
      expect(count).toBe("1");
      if (command === "EVAL_RO") {
        expect(script).toBe(REDIS_OBSERVE_DELETE);
        expect(expiry).toBe("1");
        return row && row.type === type
          ? [
              Buffer.from(row.type),
              row.expiry,
              row.expiry < 0 ? -1 : 42,
              row.type === "string" ? null : row.bytes,
              row.rawValue ?? row.bytes,
              row.visibleHash ?? null,
            ]
          : null;
      }
      expect(command).toBe("EVAL");
      expect(script).toBe(REDIS_COMPARE_DELETE);
      if (
        row &&
        row.type === type &&
        String(row.expiry) === expiry &&
        row.bytes.equals(bytes as Buffer) &&
        (row.type !== "hash" || row.visibleHash?.equals(visibleHash as Buffer))
      ) {
        state.delete(String(key));
        return 1;
      }
      return 0;
    },
  );
  const client = {
    sendCommand,
    scan: async () => ({
      cursor: "0",
      keys: [...state.keys()].map((key) => Buffer.from(key)),
    }),
    type: async (key: string) => state.get(key)?.type ?? "none",
    strLen: async (key: string) => state.get(key)?.bytes.length ?? 0,
    hLen: async (key: string) => (state.get(key)?.rawValue?.length ?? 0) / 2,
    getRange: async (key: string) => state.get(key)?.bytes,
    withTypeMapping: () => client,
    del: vi.fn(),
  };
  Object.assign(driver, {
    client,
    connected: true,
    getDatabaseClient: async () => client,
  });
  return { ...h, driver, state, client, sendCommand };
}

describe("Redis observed grid delete", () => {
  it("uses the collection's native payload, not matching display values", async () => {
    const h = redisHarness();
    const collection = {
      type: "hash",
      expiry: -1,
      bytes: Buffer.from([0, 1, 2]),
      rawValue: [Buffer.from([0xff]), Buffer.from("item")],
      visibleHash: Buffer.from([0xff]),
    };
    h.state.set("a", collection);
    const page = await h.read();
    expect(page.rows[0].value).toMatchObject({
      displayValue: JSON.stringify({ "RedisBinary(0xff)": "item" }),
    });
    h.state.set("a", {
      ...collection,
      bytes: Buffer.from([0, 2, 1]),
      rawValue: [Buffer.from("RedisBinary(0xff)"), Buffer.from("item")],
    });
    const plan = await h.preview(
      [{ key: "a" }],
      (page.noSqlDeleteObservations ?? []).slice(0, 1),
    );
    if (!plan) throw new Error("Expected an observed delete plan");
    await expect(
      h.mutations.executePreparedDeletePlan(plan),
    ).rejects.toMatchObject({
      deleteResult: {
        affectedRows: 0,
        outcomeUnknown: false,
        rowOutcomes: [{ status: "notfound" }],
      },
    });
    expect(h.state.has("a")).toBe(true);
  });
});
