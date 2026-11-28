import { randomUUID } from "node:crypto";
import { Int32, Long, MongoClient, Timestamp } from "mongodb";
import { createClient } from "redis";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { applyChangesTransactional } from "../../src/extension/table/tableMutationExecution";
import { logger } from "../../src/extension/utils/logger";

const live = process.env.RAPIDB_LIVE_NOSQL === "1";
const redisUri =
  process.env.RAPIDB_DATA_SAFETY_REDIS_URI ??
  "redis://:redis_pass123@127.0.0.1:6379/0";
const mongoUri =
  process.env.RAPIDB_DATA_SAFETY_MONGO_URI ??
  "mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/rapidb_mongo_db?authSource=admin&directConnection=true";

describe.runIf(live)("Redis edit failure data safety (live Lua)", () => {
  let admin: ReturnType<typeof createClient>;
  let drivers: RedisDriver[];
  let prefix: string;
  let key: string;
  let users: string[];
  beforeEach(async () => {
    prefix = `rapidb_safety:${randomUUID()}:`;
    key = `${prefix}source`;
    drivers = [];
    users = [];
    admin = createClient({ url: redisUri });
    admin.on("error", () => undefined);
    await admin.connect();
  });
  afterEach(async () => {
    vi.spyOn(logger, "error").mockReturnValue(new Error("teardown"));
    await Promise.allSettled(drivers.map((driver) => driver.disconnect()));
    if (admin?.isOpen) {
      const keys = await admin.keys(`${prefix}*`);
      if (keys.length) await admin.del(keys);
      for (const user of users)
        await admin.sendCommand(["ACL", "DELUSER", user]);
      await admin.close();
    }
  });
  async function makeDriver(deniedCommand?: string, selectors?: string[]) {
    const url = new URL(redisUri);
    if (deniedCommand) {
      const user = `rapidb_safety_${randomUUID()}`;
      users.push(user);
      await admin.sendCommand([
        "ACL",
        "SETUSER",
        user,
        "reset",
        "on",
        ">safety-pass",
        `~${prefix}*`,
        "+@all",
        `-${deniedCommand}`,
        ...(selectors ?? []),
      ]);
      url.username = user;
      url.password = "safety-pass";
    }
    const driver = new RedisDriver({
      id: "redis-safety",
      name: "Redis safety",
      type: "redis",
      connectionUri: url.toString(),
    });
    drivers.push(driver);
    await driver.connect();
    return driver;
  }
  async function seed(kind: string) {
    if (kind === "string") await admin.set(key, "original");
    else if (kind === "hash") await admin.hSet(key, { field: "original" });
    else if (kind === "list") await admin.rPush(key, ["original"]);
    else if (kind === "set") await admin.sAdd(key, ["original"]);
    else await admin.zAdd(key, [{ score: 1, value: "original" }]);
    await admin.pExpire(key, 120000);
    return admin.sendCommand(["DUMP", key]);
  }
  function update(
    driver: RedisDriver,
    changes: Record<string, unknown>,
    originalValues?: Record<string, unknown>,
  ) {
    return driver.updateRows({
      database: "db0",
      schema: "",
      table: prefix,
      updates: [{ primaryKeys: { key }, changes, originalValues }],
    });
  }
  async function expectPreserved(original: unknown) {
    expect(await admin.sendCommand(["DUMP", key])).toEqual(original);
    expect(await admin.pTTL(key)).toBeGreaterThan(100000);
    expect(await admin.pTTL(key)).toBeLessThanOrEqual(120000);
    expect(await admin.keys(`${prefix}*`)).toEqual([key]);
  }

  it.each([
    ["string", "\ud800"],
    ["hash", '{"field":"\\ud800"}'],
    ["hash", '{"\\ud800":"value"}'],
    ["list", '["ok","\\ud800"]'],
    ["set", '["ok","\\ud800"]'],
    ["zset", '[{"score":1,"value":"\\ud800"}]'],
  ])("preserves %s and TTL on invalid Unicode %j, including rename", async (kind, value) => {
    const original = await seed(kind);
    const driver = await makeDriver();
    await expect(
      update(driver, { key: `${prefix}target`, value }),
    ).rejects.toThrow(/unpaired UTF-16 surrogate/);
    await expectPreserved(original);
  });

  it.each([
    ["string", "set", "next"],
    ["hash", "hset", '{"field":"next"}'],
    ["list", "rpush", '["next"]'],
    ["set", "sadd", '["next"]'],
    ["zset", "zadd", '[{"score":2,"value":"next"}]'],
    ["hash", "pexpire", '{"field":"next"}'],
    ["hash", "rename", '{"field":"next"}'],
    ["hash", "del", '{"field":"next"}'],
  ])("preserves %s when %s is denied and cleans staging keys", async (kind, command, value) => {
    const original = await seed(kind);
    const driver = await makeDriver(command);
    await expect(
      update(driver, { key: `${prefix}target`, value }),
    ).rejects.toThrow(/permission/i);
    await expectPreserved(original);
  });

  // The script checks its commands and compares the stored value before its
  // first write. A list is compared with LINDEX when only LRANGE is denied.
  it.each([
    ["list", "lrange", '["next"]', '["original"]', ["-lindex"]],
    ["hash", "hget", '{"field":"next"}', '{"field":"original"}', []],
    ["hash", "pttl", '{"field":"next"}', '{"field":"original"}', []],
    ["hash", "exists", '{"field":"next"}', '{"field":"original"}', []],
    ["hash", "del", "{}", '{"field":"original"}', []],
  ])("reports a %s edit as not applied when the ACL denies %s", async (kind, command, value, shown, rules) => {
    const original = await seed(kind);
    const error = await update(
      await makeDriver(command, rules),
      { value },
      { value: shown },
    ).catch((caught: unknown) => caught);
    expect(String(error)).toContain(
      `Redis edit requires ${command.toUpperCase()} permission on its keys.`,
    );
    expect((error as { result?: unknown }).result).toEqual({
      affectedRows: 0,
      updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
    });
    await expectPreserved(original);
  });

  it("reports an edit as not applied when only the staging key denies EXISTS", async () => {
    const original = await seed("hash");
    const driver = await makeDriver("exists", [`(+exists ~${key})`]);
    const error = await update(driver, { value: '{"field":"next"}' }).catch(
      (caught: unknown) => caught,
    );
    expect(String(error)).toContain(
      "Redis edit requires EXISTS permission on its keys.",
    );
    expect((error as { result?: unknown }).result).toEqual({
      affectedRows: 0,
      updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
    });
    await expectPreserved(original);
  });

  it("renames when separate Redis 7 selectors allow EXISTS on each key", async () => {
    const original = await seed("hash");
    const target = `${prefix}target`;
    const driver = await makeDriver("exists", [
      `(+exists ~${key})`,
      `(+exists ~${target})`,
    ]);
    expect(await update(driver, { key: target })).toMatchObject({
      affectedRows: 1,
    });
    expect(await admin.sendCommand(["DUMP", target])).toEqual(original);
    expect(await admin.pTTL(target)).toBeGreaterThan(100000);
    expect(await admin.keys(`${prefix}*`)).toEqual([target]);
  });

  it("checks Redis 7 key-specific DEL selectors before committing a rename", async () => {
    const original = await seed("hash");
    const driver = await makeDriver("del", [
      `(+del ~${prefix}*:rapidb-edit:*)`,
    ]);
    await expect(
      update(driver, { key: `${prefix}target`, value: '{"field":"next"}' }),
    ).rejects.toThrow(/permission/i);
    await expectPreserved(original);
  });

  it.each([
    ["string", "next", "GET", "next"],
    ["hash", '{"field":"next"}', "HGETALL", { field: "next" }],
    ["list", '["a","b"]', "LRANGE", ["a", "b"]],
    ["set", '["a"]', "SMEMBERS", ["a"]],
    ["zset", '[{"score":2,"value":"next"}]', "ZRANGE", ["next"]],
  ])("successfully replaces %s and keeps TTL across rename", async (kind, value, readCommand, expected) => {
    await seed(kind);
    const driver = await makeDriver();
    const target = `${prefix}target`;
    expect(await update(driver, { key: target, value })).toMatchObject({
      affectedRows: 1,
    });
    const args =
      readCommand === "LRANGE" || readCommand === "ZRANGE"
        ? [target, "0", "-1"]
        : [target];
    expect(await admin.sendCommand([readCommand, ...args])).toEqual(expected);
    expect(await admin.pTTL(target)).toBeGreaterThan(100000);
    expect(await admin.keys(`${prefix}*`)).toEqual([target]);
  });

  it.each([
    "{}",
    "[]",
  ])("keeps empty-collection deletion semantics for %s", async (value) => {
    await seed(value === "{}" ? "hash" : "list");
    expect(await update(await makeDriver(), { value })).toMatchObject({
      affectedRows: 1,
    });
    expect(await admin.keys(`${prefix}*`)).toEqual([]);
  });

  // An empty collection deletes the key: emptying it and renaming it in one
  // edit is refused before the script runs, whatever the TTL change, an
  // occupied target or an ACL that denies RENAME.
  it.each([
    ["hash", "{}", '{"field":"original"}'],
    ["list", "[]", '["original"]'],
    ["set", "[]", '["original"]'],
    ["zset", "[]", '[{"value":"original","score":1}]'],
  ])("refuses to empty a %s and rename it in the same edit", async (kind, value, shown) => {
    const original = await seed(kind);
    const target = `${prefix}target`;
    const cases: Array<[string | undefined, Record<string, unknown>]> = [
      [undefined, {}],
      [undefined, { ttl: "60" }],
      [undefined, { ttl: "-1" }],
      ["rename", {}],
    ];
    for (const [denied, ttl] of cases) {
      const driver = await makeDriver(denied);
      const error = await update(
        driver,
        { key: target, value, ...ttl },
        { value: shown },
      ).catch((caught: unknown) => caught);
      expect(String(error)).toContain(
        "An empty Redis value deletes the key, so it cannot be renamed in the same edit. Delete the row, or rename the key on its own and keep a non-empty value.",
      );
      expect((error as { result?: unknown }).result).toEqual({
        affectedRows: 0,
        updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
      });
      await expectPreserved(original);
    }
    await admin.set(target, "unrelated");
    await expect(
      update(await makeDriver(), { key: target, value }, { value: shown }),
    ).rejects.toThrow(/rename the key on its own/);
    expect(await admin.get(target)).toBe("unrelated");
    expect(await admin.sendCommand(["DUMP", key])).toEqual(original);
  });

  it("replaces in place, sets/persists TTL and rejects stale values or occupied targets", async () => {
    await seed("hash");
    const driver = await makeDriver();
    await update(driver, { value: '{"field":"next"}', ttl: "60" });
    expect(await admin.hGetAll(key)).toEqual({ field: "next" });
    expect(await admin.pTTL(key)).toBeGreaterThan(50000);
    expect(await admin.pTTL(key)).toBeLessThanOrEqual(60000);
    await expect(
      update(driver, { value: "{}" }, { value: '{"field":"original"}' }),
    ).rejects.toThrow(/changed/);
    await admin.set(`${prefix}target`, "unrelated");
    await expect(
      update(driver, { key: `${prefix}target`, value: '{"field":"other"}' }),
    ).rejects.toThrow(/already exists/);
    expect(await admin.get(`${prefix}target`)).toBe("unrelated");
    expect(await admin.hGetAll(key)).toEqual({ field: "next" });
    await update(driver, { value: '{"field":"persisted"}', ttl: "-1" });
    expect(await admin.pTTL(key)).toBe(-1);
    expect(await admin.keys(`${prefix}*`)).toHaveLength(2);
  });

  // The script compares a list in LRANGE batches of 16: changes at the
  // edges of a batch, in the last partial batch, and in the length.
  const listMembers = Array.from(
    { length: 40 },
    (_, n) => `member ${String(n).padStart(2, "0")} ${"l".repeat(300)}`,
  );
  it("applies a list edit when the list still holds the value the grid showed", async () => {
    await admin.rPush(key, listMembers);
    expect(await admin.sendCommand(["OBJECT", "ENCODING", key])).toBe(
      "quicklist",
    );
    const next = [...listMembers];
    next[39] = "edited";
    expect(
      await update(
        await makeDriver(),
        { value: JSON.stringify(next) },
        { value: JSON.stringify(listMembers) },
      ),
    ).toEqual({ affectedRows: 1 });
    expect(await admin.lRange(key, 0, -1)).toEqual(next);
  });

  const changed = (index: number, shown = listMembers) => {
    const list = [...shown];
    list[index] = "changed";
    return list;
  };
  const shown33 = listMembers.slice(0, 33);
  const shown32 = listMembers.slice(0, 32);
  it.each([
    ["first member", listMembers, changed(0)],
    ["last member of a batch", listMembers, changed(15)],
    ["first member of a batch", listMembers, changed(16)],
    ["last member", listMembers, changed(39)],
    ["length (one more)", listMembers, [...listMembers, "appended"]],
    ["length (one fewer)", listMembers, listMembers.slice(0, -1)],
    ["member at index 32 of a 33-entry list", shown33, changed(32, shown33)],
    [
      "length (one more appended to a 32-entry list)",
      shown32,
      [...shown32, "appended"],
    ],
  ])("refuses a list edit with a conflict when its %s changed", async (_label, shown, current) => {
    await admin.rPush(key, current);
    const original = await admin.sendCommand(["DUMP", key]);
    const error = await update(
      await makeDriver(),
      { value: JSON.stringify(["replacement"]) },
      { value: JSON.stringify(shown) },
    ).catch((caught: unknown) => caught);
    expect(String(error)).toContain(
      "Redis value changed after the row was loaded.",
    );
    expect((error as { result?: unknown }).result).toEqual({
      affectedRows: 0,
      updateRowOutcomes: [
        { rowIndex: 0, status: "not_applied", conflict: true },
      ],
    });
    expect(await admin.sendCommand(["DUMP", key])).toEqual(original);
    expect(await admin.keys(`${prefix}*`)).toEqual([key]);
  });
});

describe.runIf(live)("MongoDB integer mutation data safety (live BSON)", () => {
  let admin: MongoClient;
  let driver: MongoDBDriver;
  let table: string;
  const database = "rapidb_safety";
  const base: ColumnTypeMeta = {
    name: "amount",
    type: "int",
    nativeType: "int",
    category: "integer",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    filterOperators: [],
    valueSemantics: "plain",
  };
  beforeEach(async () => {
    table = `integers_${randomUUID().replaceAll("-", "")}`;
    admin = new MongoClient(mongoUri, { promoteValues: false });
    await admin.connect();
    driver = new MongoDBDriver({
      id: "mongo-safety",
      name: "Mongo safety",
      type: "mongodb",
      connectionUri: mongoUri,
      database,
    });
    await driver.connect();
  });
  afterEach(async () => {
    await driver?.disconnect();
    if (admin) {
      await admin.db(database).collection(table).drop();
      await admin.close();
    }
  });
  it("rejects malformed mutation filters and ignored limits without changing the collection", async () => {
    const collection = admin.db(database).collection(table);
    await collection.insertMany([
      { _id: "one", active: true },
      { _id: "two", active: true },
    ] as never);
    const target = `db.getSiblingDB("${database}").getCollection("${table}")`;
    for (const mutation of [
      "deleteMany()",
      "deleteMany(null)",
      "deleteMany(42)",
      "deleteMany([])",
      "deleteMany({}).limit(1)",
      "updateMany(null, {$set: {active: false}})",
      "updateMany({}, {$set: {active: false}}).limit(1)",
    ]) {
      await expect(
        driver.query(
          `${target}.insertOne({_id: "unexpected"}); ${target}.${mutation}`,
        ),
      ).rejects.toThrow(/filter|cursor modifier/i);
      expect(
        await collection
          .find({}, { promoteValues: true })
          .sort({ _id: 1 })
          .toArray(),
      ).toEqual([
        { _id: "one", active: true },
        { _id: "two", active: true },
      ]);
    }
    await driver.query(`${target}.deleteMany({_id: "one"})`);
    expect(Number(await collection.countDocuments())).toBe(1);
    await driver.query(`${target}.deleteMany({})`);
    expect(Number(await collection.countDocuments())).toBe(0);
  });
  it("does not round a BSON Timestamp filter into another document's identity", async () => {
    const collection = admin.db(database).collection(table);
    await collection.insertOne({ _id: new Timestamp({ t: 1, i: 0 }) } as never);
    const target = `db.getSiblingDB("${database}").getCollection("${table}")`;
    for (const literal of [
      "Timestamp(1.5, 0)",
      "Timestamp(1, 0.5)",
      "Timestamp({t: 1.5, i: 0})",
    ]) {
      await expect(
        driver.query(
          `${target}.insertOne({_id: "unexpected"}); ${target}.deleteOne({_id: ${literal}})`,
        ),
      ).rejects.toThrow(/Timestamp.*integer/i);
      expect(Number(await collection.countDocuments())).toBe(1);
    }
    await driver.query(`${target}.deleteOne({_id: Timestamp(1, 0)})`);
    expect(Number(await collection.countDocuments())).toBe(0);
  });
  it("does not redirect an invalid explicit database name to the default database", async () => {
    const collection = admin.db(database).collection(table);
    await collection.insertOne({ _id: "keep" } as never);
    for (const name of ['""', "null", "undefined", "0"]) {
      await expect(
        driver.query(
          `db.getCollection("${table}").insertOne({_id: "unexpected"}); db.getSiblingDB(${name}).getCollection("${table}").deleteMany({})`,
        ),
      ).rejects.toThrow(/name.*non-empty string/i);
      expect(Number(await collection.countDocuments())).toBe(1);
    }
  });
  it.each([
    'NumberLong("9223372036854775808")',
    'NumberLong("18446744073709551616")',
    'NumberInt("1.5")',
    'NumberLong("12junk")',
  ])("rejects unsafe mongosh literal %s without deleting another document or submitting earlier writes", async (literal) => {
    const collection = admin.db(database).collection(table);
    await collection.insertMany([
      { _id: Long.fromString("-9223372036854775808") },
      { _id: new Int32(0) },
      { _id: new Int32(1) },
      { _id: new Int32(12) },
    ] as never);
    const target = `db.getSiblingDB("${database}").getCollection("${table}")`;
    await expect(
      driver.query(
        `${target}.insertOne({_id:"unexpected"}); ${target}.deleteOne({_id:${literal}})`,
      ),
    ).rejects.toThrow(/integer|range/i);
    expect(Number(await collection.countDocuments())).toBe(4);
    expect(await collection.findOne({ _id: "unexpected" } as never)).toBeNull();
  });
  it("persists exact BSON types and int32/int64 boundaries from mongosh literals", async () => {
    const target = `db.getSiblingDB("${database}").getCollection("${table}")`;
    await driver.query(
      `${target}.insertOne({_id:"bounds", minInt:NumberInt("-2147483648"), maxInt:NumberInt("2147483647"), minLong:NumberLong("-9223372036854775808"), maxLong:NumberLong("9223372036854775807")})`,
    );
    const saved = await admin
      .db(database)
      .collection(table)
      .findOne({ _id: "bounds" } as never);
    for (const [name, expected, type] of [
      ["minInt", "-2147483648", Int32],
      ["maxInt", "2147483647", Int32],
      ["minLong", "-9223372036854775808", Long],
      ["maxLong", "9223372036854775807", Long],
    ] as const) {
      expect(saved?.[name]).toBeInstanceOf(type);
      expect(saved?.[name].toString()).toBe(expected);
    }
  });
  it.each([
    [{ $ne: "never" }, "concurrent value"],
    [{ $exists: true }, "concurrent value"],
    [{ $gt: 0 }, 42],
    ["before", ["before", "concurrent value"]],
    [{ nested: true }, [{ nested: true }, { concurrent: true }]],
    [null, [null, "concurrent value"]],
    [["before"], [["before"], "concurrent value"]],
    [/before/i, "BEFORE"],
  ])("does not overwrite a concurrent edit when the original document is %j", async (original, concurrent) => {
    const collection = admin.db(database).collection(table);
    await collection.insertOne({ _id: "one", payload: original } as never);
    const update = {
      primaryKeys: { _id: "one" },
      changes: { payload: { replacement: true } },
      originalValues: { payload: original },
    };
    await collection.updateOne({ _id: "one" } as never, {
      $set: { payload: concurrent },
    });
    const result = await driver.updateRows({
      database,
      schema: "",
      table,
      updates: [update],
    });
    expect(result.affectedRows).toBe(0);
    expect(
      (
        await collection.findOne({ _id: "one" } as never, {
          promoteValues: true,
        })
      )?.payload,
    ).toEqual(concurrent);

    await collection.updateOne({ _id: "one" } as never, {
      $set: { payload: original },
    });
    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(1);
    expect(
      (await collection.findOne({ _id: "one" } as never))?.payload,
    ).toEqual({ replacement: true });
  });
  it.each([
    "__proto__",
    "price$usd",
  ])("guards the complete value of literal field %j", async (field) => {
    const collection = admin.db(database).collection(table);
    await collection.insertOne({
      _id: "one",
      [field]: ["before", "concurrent"],
    } as never);
    const update = {
      primaryKeys: { _id: "one" },
      changes: { [field]: "replacement" },
      originalValues: { [field]: "before" },
    };
    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(0);
    await collection.updateOne({ _id: "one" } as never, {
      $set: { [field]: "before" },
    });
    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(1);
  });
  it.each([
    "null",
    "missing",
  ] as const)("keeps an exact %s type guard rather than matching array elements", async (nativeType) => {
    const collection = admin.db(database).collection(table);
    await collection.insertOne({ _id: "one", payload: [null] } as never);
    const update = {
      primaryKeys: { _id: "one" },
      changes: { payload: "replacement" },
      originalValues: { payload: nativeType === "null" ? null : undefined },
      originalTypes: { payload: { category: "other" as const, nativeType } },
    };
    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(0);
    await collection.updateOne(
      { _id: "one" } as never,
      nativeType === "null"
        ? { $set: { payload: null } }
        : { $unset: { payload: "" } },
    );
    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(1);
  });
  it("persists explicit BSON null for a field that was missing and rejects a stale missing baseline", async () => {
    const collection = admin.db(database).collection(table);
    await collection.insertOne({ _id: "missing-to-null" } as never);
    const update = {
      primaryKeys: { _id: "missing-to-null" },
      changes: { payload: null },
      originalValues: { payload: undefined },
      originalTypes: {
        payload: { category: "other" as const, nativeType: "missing" },
      },
    };

    expect(
      await collection.findOne({ _id: "missing-to-null" } as never),
    ).not.toHaveProperty("payload");
    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(1);

    const saved = await collection.findOne({ _id: "missing-to-null" } as never);
    expect(Object.hasOwn(saved ?? {}, "payload")).toBe(true);
    expect(saved?.payload).toBeNull();

    expect(
      (
        await driver.updateRows({
          database,
          schema: "",
          table,
          updates: [update],
        })
      ).affectedRows,
    ).toBe(0);
    expect(
      await collection.findOne({ _id: "missing-to-null" } as never),
    ).toMatchObject({ _id: "missing-to-null", payload: null });
  });
  it.each([
    ["int", "-2147483648", "2147483647", "2147483648", Int32],
    [
      "long",
      "-9223372036854775808",
      "9223372036854775807",
      "9223372036854775808",
      Long,
    ],
  ] as const)("writes %s boundaries exactly and rejects overflow without changing any row", async (nativeType, min, max, overflow, bsonType) => {
    const collection = admin.db(database).collection(table);
    await collection.insertMany([
      { _id: "one", amount: new bsonType(1) },
      { _id: "two", amount: new bsonType(2) },
    ] as never);
    const config = {
      id: "mongo-safety",
      name: "Mongo safety",
      type: "mongodb",
    } as const;
    const manager = { getDriver: () => driver, getConnection: () => config };
    const columns = [
      {
        ...base,
        name: "_id",
        nativeType: "string",
        category: "text" as const,
        isPrimaryKey: true,
      },
      { ...base, nativeType },
    ];
    const page = await driver.readTablePage({
      database,
      schema: "",
      table,
      page: 1,
      pageSize: 25,
      sort: { column: "_id", direction: "asc" },
      filters: [],
      skipCount: false,
    });
    expect(page.rows.map((row) => row._id)).toEqual(["one", "two"]);
    expect(page.mongoValueTypes).toMatchObject([
      { amount: { nativeType, category: "integer" } },
      { amount: { nativeType, category: "integer" } },
    ]);
    const updates = (values: string[]) =>
      values.map((amount, index) => ({
        primaryKeys: {
          _id: {
            $rapidbMongoId: { type: "string", value: index ? "two" : "one" },
          },
        },
        changes: { amount },
        originalTypes: page.mongoValueTypes?.[index],
      }));
    await expect(
      applyChangesTransactional(
        manager as never,
        config.id,
        database,
        "",
        table,
        updates([min, max]),
        columns,
      ),
    ).resolves.toMatchObject({ success: true });
    const saved = await collection.find().sort({ _id: 1 }).toArray();
    expect(saved.map((row) => row.amount.toString())).toEqual([min, max]);
    for (const row of saved) expect(row.amount).toBeInstanceOf(bsonType);
    await expect(
      applyChangesTransactional(
        manager as never,
        config.id,
        database,
        "",
        table,
        updates(["123", overflow]),
        columns,
      ),
    ).rejects.toThrow(/out of range/);
    expect(
      (await collection.find().sort({ _id: 1 }).toArray()).map((row) =>
        row.amount.toString(),
      ),
    ).toEqual([min, max]);
  });
});
