import {
  Binary,
  BSONRegExp,
  BSONSymbol,
  Code,
  DBRef,
  Decimal128,
  Int32,
  Long,
  MaxKey,
  MinKey,
  MongoServerError,
  ObjectId,
  Timestamp,
} from "mongodb";
import { describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { mockMongoCursorIterator } from "../support/mockMongoCursorIterator";

describe("MongoDB discoverable schema changes", () => {
  it.each([
    ['db.items.find({label:"create"}).sort({_id:1})', true],
    ['db.items.aggregate([{$match:{label:"drop"}}])', true],
    ["db.items.countDocuments({})", true],
    ["db.getCollectionNames()", true],
    ['db.createCollection("new_items")', true],
    ['db.items.insertOne({_id:"new"})', true],
    ['db.items.insertMany([{_id:"new"}])', true],
    ['db.items.updateOne({_id:"new"},{$set:{flag:true}},{upsert:true})', true],
    ["db.items.createIndex({flag:1})", true],
    ['db.items.aggregate([{$out:"new_items"}])', true],
    ['db.runCommand({drop:"items"})', true],
    ['db.items.insertOne({_id:"new"});db.items.unsupported()', true],
    ['db.items.insertOne({_id:"new"});{', true],
    ['db.items[Math.random()<0.5?"find":"insertOne"]({label:"demo"})', true],
    ["while(true){}", true],
  ])("classifies %s without executing any database operation", (text, expected) => {
    const driver = new MongoDBDriver({
      id: "schema",
      name: "QA",
      type: "mongodb",
    });
    expect(driver.getCapabilities().schemaMutationGuard(text)).toBe(expected);
  });
});

function createMockDriver() {
  const driver = new MongoDBDriver({
    id: "test",
    type: "mongodb",
    name: "test",
    host: "localhost",
    port: 27017,
    database: "testdb",
  });

  const mockToArray = vi
    .fn()
    .mockResolvedValue([{ _id: "abc", name: "Alice" }]);
  const mockSort = vi.fn().mockReturnThis();
  const mockFind = vi.fn().mockReturnValue({
    sort: mockSort,
    limit: vi.fn().mockReturnThis(),
    skip: vi.fn().mockReturnThis(),
    toArray: mockToArray,
    [Symbol.asyncIterator]: mockMongoCursorIterator,
  });
  const mockInsertOne = vi
    .fn()
    .mockResolvedValue({ acknowledged: true, insertedId: "newid" });
  const mockInsertMany = vi
    .fn()
    .mockResolvedValue({ acknowledged: true, insertedCount: 2 });
  const mockUpdateOne = vi
    .fn()
    .mockResolvedValue({ matchedCount: 1, modifiedCount: 1 });
  const mockUpdateMany = vi
    .fn()
    .mockResolvedValue({ matchedCount: 2, modifiedCount: 2 });
  const mockDeleteOne = vi
    .fn()
    .mockResolvedValue({ acknowledged: true, deletedCount: 1 });
  const mockDeleteMany = vi.fn().mockResolvedValue({ deletedCount: 3 });
  const mockCountDocuments = vi.fn().mockResolvedValue(5);
  const mockAggregateToArray = vi.fn().mockResolvedValue([]);
  const mockAggregate = vi
    .fn()
    .mockReturnValue({ toArray: mockAggregateToArray });
  const mockCommand = vi.fn().mockResolvedValue({ ok: 1 });
  const mockHello = vi
    .fn()
    .mockResolvedValue({ ok: 1, isWritablePrimary: true, maxWireVersion: 21 });
  const command = (request: Record<string, unknown>, options: unknown) =>
    (request.hello || request.isMaster ? mockHello : mockCommand)(
      request,
      options,
    );
  const mockCreateCollection = vi.fn().mockResolvedValue({});
  const mockCreateIndex = vi.fn().mockResolvedValue("users_by_email");
  const mockListCollections = vi.fn().mockReturnValue({
    toArray: vi
      .fn()
      .mockResolvedValue([{ name: "users" }, { name: "sales_view" }]),
  });

  const mockCollection = {
    find: mockFind,
    insertOne: mockInsertOne,
    insertMany: mockInsertMany,
    updateOne: mockUpdateOne,
    updateMany: mockUpdateMany,
    deleteOne: mockDeleteOne,
    deleteMany: mockDeleteMany,
    countDocuments: mockCountDocuments,
    aggregate: mockAggregate,
    createIndex: mockCreateIndex,
  };

  const mockDb = {
    databaseName: "testdb",
    collection: vi.fn().mockReturnValue(mockCollection),
    command,
    createCollection: mockCreateCollection,
    listCollections: mockListCollections,
  };

  const mockClient = {
    db: vi.fn().mockReturnValue(mockDb),
  };
  (driver as unknown as { client: unknown; connected: boolean }).client =
    mockClient;
  (driver as unknown as { connected: boolean }).connected = true;

  return {
    driver,
    mockClient,
    mockDb,
    mockCollection,
    mockFind,
    mockSort,
    mockToArray,
    mockInsertOne,
    mockInsertMany,
    mockUpdateOne,
    mockUpdateMany,
    mockDeleteOne,
    mockDeleteMany,
    mockCountDocuments,
    mockAggregate,
    mockAggregateToArray,
    mockCommand,
    mockHello,
    mockCreateCollection,
    mockCreateIndex,
    mockListCollections,
  };
}

describe("MongoDBDriver — mongosh query()", () => {
  it("runs adminCommand against admin even after getSiblingDB", async () => {
    const { driver, mockClient, mockCommand } = createMockDriver();
    await driver.query('db.getSiblingDB("app").adminCommand({ ping: 1 })');
    expect(mockClient.db).toHaveBeenCalledWith("admin");
    expect(mockCommand).toHaveBeenCalledWith(
      { ping: 1 },
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
  });

  it("supports collection.drop() with the selected database and literal collection name", async () => {
    const { driver, mockClient, mockCommand } = createMockDriver();
    await driver.query(
      'db.getSiblingDB("app").getCollection("audit.logs").drop()',
    );
    expect(mockClient.db).toHaveBeenCalledWith("app");
    expect(mockCommand).toHaveBeenCalledWith(
      { drop: "audit.logs" },
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
  });

  it.each([
    "db.items.drop()",
    "db.adminCommand({ dropDatabase: 1 })",
  ])("blocks %s before SDK execution in read-only mode", async (text) => {
    const { driver, mockCommand } = createMockDriver();
    await expect(
      driver.query(text, undefined, { readOnly: true }),
    ).rejects.toThrow(/Read-only/);
    expect(mockCommand).not.toHaveBeenCalled();
  });

  it("executes db.collection.find({})", async () => {
    const { driver, mockFind } = createMockDriver();
    const result = await driver.query("db.users.find({})");
    expect(mockFind).toHaveBeenCalledWith(
      {},
      {
        useBigInt64: false,
        promoteValues: false,
        bsonRegExp: true,
        raw: true,
      },
    );
    expect(result.columns).toContain("name");
    expect(result.rowCount).toBe(1);
  });

  it("formats MongoDB readRows output with canonical nested values", async () => {
    const driver = new MongoDBDriver({
      id: "test-read-rows",
      type: "mongodb",
      name: "test",
      host: "localhost",
      port: 27017,
      database: "testdb",
    });

    const findMock = vi.fn().mockReturnValue({
      limit: vi.fn().mockReturnThis(),
      [Symbol.asyncIterator]: mockMongoCursorIterator,
      toArray: vi.fn().mockResolvedValue([
        {
          _id: new ObjectId("64a1b2c3d4e5f67890abcdef"),
          t_array: [
            new Int32(1),
            "two",
            new Int32(3),
            true,
            null,
            { k: "v" },
            [new Int32(7), new Int32(8), new Int32(9)],
          ],
          t_nested_array: [
            [new Int32(1), new Int32(2)],
            [new Int32(3), new Int32(4)],
            [new Int32(5), null, new Int32(7)],
          ],
          t_regex: /quick\s+fox/gi,
        },
      ]),
    });
    const mockDb = {
      collection: vi.fn().mockReturnValue({ find: findMock }),
    };
    (driver as unknown as { client: unknown; connected: boolean }).client = {
      db: vi.fn().mockReturnValue(mockDb),
    };
    (driver as unknown as { connected: boolean }).connected = true;

    const rows = await (
      driver as unknown as {
        readRows: (
          database: string,
          table: string,
          limit: number,
        ) => Promise<Record<string, unknown>[]>;
      }
    ).readRows("testdb", "bson_types", 10);

    expect(rows[0]).toEqual({
      _id: "64a1b2c3d4e5f67890abcdef",
      t_array: '[1,"two",3,true,null,{"k":"v"},[7,8,9]]',
      t_nested_array: "[[1,2],[3,4],[5,null,7]]",
      t_regex: "/quick\\s+fox/gi",
    });
  });

  it("executes find with filter and limit chain", async () => {
    const { driver, mockFind } = createMockDriver();
    const findReturn = mockFind.mockReturnValue({
      limit: vi.fn().mockReturnThis(),
      skip: vi.fn().mockReturnThis(),
      toArray: vi.fn().mockResolvedValue([]),
    });
    await driver.query('db.users.find({ name: "Alice" }).limit(5)');
    expect(findReturn).toHaveBeenCalledWith(
      { name: "Alice" },
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
  });

  it("applies the find projection and sort cursor modifier", async () => {
    const { driver, mockFind, mockSort, mockToArray } = createMockDriver();
    mockToArray.mockResolvedValue([{ name: "Alice" }]);

    const result = await driver.query(
      "db.users.find({ active: true }, { name: 1, _id: 0 }).sort({ score: -1 })",
    );

    expect(mockFind).toHaveBeenCalledWith(
      { active: true },
      {
        projection: { name: 1, _id: 0 },
        useBigInt64: false,
        promoteValues: false,
        bsonRegExp: true,
        raw: true,
      },
    );
    expect(mockSort).toHaveBeenCalledWith({ score: -1 });
    expect(result.columns).toEqual(["name"]);
    expect(result.rows[0]?.__col_0).toBe("Alice");
  });

  it.each([
    ["find", "null"],
    ["find", "undefined"],
    ["findOne", "null"],
    ["findOne", "undefined"],
  ])("treats %s({}, %s) as having no projection", async (method, projection) => {
    const { driver, mockFind } = createMockDriver();

    const result = await driver.query(`db.users.${method}({}, ${projection})`);

    expect(mockFind).toHaveBeenCalledWith(
      {},
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
    expect(result.rowCount).toBe(1);
  });

  it.each([
    '"name"',
    "1",
    "true",
    "[]",
  ])("rejects the invalid find projection %s", async (projection) => {
    const { driver, mockFind } = createMockDriver();

    await expect(
      driver.query(`db.users.find({}, ${projection})`),
    ).rejects.toThrow("MongoDB find projection must be an object.");
    expect(mockFind).not.toHaveBeenCalled();
  });

  it("executes findOne", async () => {
    const { driver, mockFind } = createMockDriver();
    const mockFindChain = {
      limit: vi.fn().mockReturnThis(),
      skip: vi.fn().mockReturnThis(),
      toArray: vi.fn().mockResolvedValue([{ _id: "abc" }]),
    };
    mockFind.mockReturnValue(mockFindChain);
    const result = await driver.query(
      'db.users.findOne({ _id: ObjectId("507f1f77bcf86cd799439011") })',
    );
    expect(mockFindChain.limit).toHaveBeenCalledWith(1);
    expect(result.rowCount).toBe(1);
  });

  it("formats BSON values in query results as plain display values", async () => {
    const { driver, mockFind } = createMockDriver();
    const rawDoc = {
      _id: "64a1b2c3d4e5f67890abcdef",
      t_binary: new Binary(Buffer.from([1, 2, 3, 4, 5, 6, 7, 255]), 0),
      t_binary_uuid: new Binary(
        Buffer.from("112233445566778899aabbccddeeffff", "hex"),
        4,
      ),
      t_date: new Date("2024-07-04T12:00:00.000Z"),
      t_decimal128: Decimal128.fromString("123456789.987654321"),
      t_int64: Long.fromString("9223372036854775807"),
      t_numeric_string: "9007199254740993",
      t_array: [
        new Int32(1),
        "two",
        new Int32(3),
        true,
        null,
        { k: "v" },
        [new Int32(7), new Int32(8), new Int32(9)],
      ],
      t_nested_array: [
        [new Int32(1), new Int32(2)],
        [new Int32(3), new Int32(4)],
        [new Int32(5), null, new Int32(7)],
      ],
      t_regex: /quick\s+fox/gi,
      t_timestamp: new Timestamp({ t: 1720094400, i: 1 }),
    };
    const mockFindChain = {
      limit: vi.fn().mockReturnThis(),
      skip: vi.fn().mockReturnThis(),
      toArray: vi.fn().mockResolvedValue([rawDoc]),
    };
    mockFind.mockReturnValue(mockFindChain);

    const result = await driver.query("db.users.findOne({})");
    const firstRow = result.rows[0] ?? {};
    const byColumn = Object.fromEntries(
      result.columns.map((column, index) => [
        column,
        firstRow[`__col_${index}`],
      ]),
    );

    expect(byColumn).toMatchObject({
      _id: "64a1b2c3d4e5f67890abcdef",
      t_binary: "0x01020304050607ff",
      t_binary_uuid: "0x112233445566778899aabbccddeeffff",
      t_date: "2024-07-04 12:00:00",
      t_decimal128: "123456789.987654321",
      t_int64: "9223372036854775807",
      t_array: '[1,"two",3,true,null,{"k":"v"},[7,8,9]]',
      t_nested_array: "[[1,2],[3,4],[5,null,7]]",
      t_regex: "/quick\\s+fox/gi",
      t_timestamp: "Timestamp(1720094400, 1)",
    });
    expect(result.columnMeta?.[result.columns.indexOf("t_decimal128")]).toEqual(
      { category: "decimal" },
    );
    expect(result.columnMeta?.[result.columns.indexOf("t_int64")]).toEqual({
      category: "integer",
    });
    expect(
      result.columnMeta?.[result.columns.indexOf("t_numeric_string")],
    ).toEqual({ category: null });
  });

  it("executes insertOne", async () => {
    const { driver, mockInsertOne } = createMockDriver();
    const result = await driver.query(
      'db.users.insertOne({ name: "Bob", age: 30 })',
    );
    expect(mockInsertOne).toHaveBeenCalledWith({ name: "Bob", age: 30 });
    expect(result.columns).toContain("acknowledged");
    expect(result.columns).toContain("insertedId");
    expect(result.affectedRows).toBe(1);
  });

  it("executes insertMany", async () => {
    const { driver, mockInsertMany } = createMockDriver();
    const result = await driver.query(
      "db.items.insertMany([{ x: 1 }, { x: 2 }])",
    );
    expect(mockInsertMany).toHaveBeenCalledWith([{ x: 1 }, { x: 2 }]);
    expect(result.affectedRows).toBe(2);
  });

  it("executes updateMany", async () => {
    const { driver, mockUpdateMany } = createMockDriver();
    const result = await driver.query(
      'db.users.updateMany({ status: "active" }, { $set: { updated: true } })',
    );
    expect(mockUpdateMany).toHaveBeenCalledWith(
      { status: "active" },
      { $set: { updated: true } },
    );
    expect(result.affectedRows).toBe(2);
  });

  it("executes multiple updateMany statements sequentially without semicolons", async () => {
    const { driver, mockUpdateMany } = createMockDriver();
    const result =
      await driver.query(`db.getSiblingDB("rapidb_mongo_db").bson_types.updateMany(
  { "_id": ObjectId("6a0b8a4021e40394d6f8796d") },
  { "$set": { "t_string": "first" } }
)

db.getSiblingDB("rapidb_mongo_db").bson_types.updateMany(
  { "_id": ObjectId("6a0b8a5321e40394d6f8796e") },
  { "$set": { "t_bool_false": true } }
)`);

    expect(mockUpdateMany).toHaveBeenCalledTimes(2);
    expect(mockUpdateMany).toHaveBeenNthCalledWith(
      1,
      { _id: new ObjectId("6a0b8a4021e40394d6f8796d") },
      { $set: { t_string: "first" } },
    );
    expect(mockUpdateMany).toHaveBeenNthCalledWith(
      2,
      { _id: new ObjectId("6a0b8a5321e40394d6f8796e") },
      { $set: { t_bool_false: true } },
    );
    expect(result.rowCount).toBe(2);
    expect(result.affectedRows).toBe(4);
  });

  it("executes updateOne", async () => {
    const { driver, mockUpdateOne } = createMockDriver();
    await driver.query(
      'db.users.updateOne({ _id: "abc" }, { $set: { name: "Updated" } })',
    );
    expect(mockUpdateOne).toHaveBeenCalledWith(
      { _id: "abc" },
      { $set: { name: "Updated" } },
    );
  });

  it("executes deleteMany", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    const result = await driver.query("db.users.deleteMany({ active: false })");
    expect(mockDeleteMany).toHaveBeenCalledWith({ active: false });
    expect(result.affectedRows).toBe(3);
  });

  it("does not turn user-supplied BSON-marker-shaped filters into undefined", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    const filter = { tag: { __rapidbBsonMarker: "Undefined", args: [] } };
    const taggedFilter = {
      tag: { kind: "marker", value: "Undefined", args: [] },
    };

    await driver.query(
      'db.users.deleteMany({ tag: { __rapidbBsonMarker: "Undefined", args: [] } })',
    );
    await driver.query(
      'db.users.deleteMany({ tag: { kind: "marker", value: "Undefined", args: [] } })',
    );

    expect(mockDeleteMany).toHaveBeenNthCalledWith(1, filter);
    expect(mockDeleteMany).toHaveBeenNthCalledWith(2, taggedFilter);
  });

  it.each([
    "",
    "i",
    "m",
    "s",
    "u",
    "x",
    "l",
    "xismul",
  ])("preserves native BSON regex pattern/options %j without JavaScript conversion", async (options) => {
    const { driver, mockInsertOne, mockDeleteMany } = createMockDriver();
    const value = new BSONRegExp("(?i)word", options);
    const expression = `new BSONRegExp("(?i)word", ${JSON.stringify(options)})`;
    await driver.query(
      `db.items.insertOne({ nested: [${expression}] }); db.items.deleteMany({ pattern: ${expression} })`,
    );
    expect(mockInsertOne).toHaveBeenCalledWith({ nested: [value] });
    expect(mockDeleteMany).toHaveBeenCalledWith({ pattern: value });
  });

  it.each([
    "new BSONRegExp()",
    "new BSONRegExp(12)",
    "new BSONRegExp({})",
    'new BSONRegExp("word", 12)',
    'new BSONRegExp("word", null)',
    'new BSONRegExp("word", "i", "extra")',
    'new BSONRegExp("word", "g")',
    'new BSONRegExp("word", "z")',
    'new BSONRegExp("bad\\0word", "i")',
    'new BSONRegExp("word", "i\\0")',
    'new RegExp("word", "x")',
    'new RegExp("word", "l")',
  ])("rejects invalid regex %s before any script write", async (expression) => {
    const { driver, mockInsertOne, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(
        `db.items.insertOne({ safe: true }); db.items.deleteMany({ pattern: ${expression} })`,
      ),
    ).rejects.toThrow();
    expect(mockInsertOne).not.toHaveBeenCalled();
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("does not interpret ordinary BSONRegExp marker-shaped documents as native values", async () => {
    const { driver, mockInsertOne } = createMockDriver();
    const value = { kind: "marker", value: "BSONRegExp", args: [".*", "x"] };
    await driver.query(
      `db.items.insertOne({ value: ${JSON.stringify(value)} })`,
    );
    expect(mockInsertOne).toHaveBeenCalledWith({ value });
  });

  it("preserves bigint values in mongosh arguments", async () => {
    const { driver, mockInsertOne, mockFind } = createMockDriver();

    await driver.query("db.users.insertOne({ n: 9007199254740993n })");
    await driver.query("db.users.find({ n: 9007199254740993n })");

    expect(mockInsertOne).toHaveBeenCalledWith({ n: 9007199254740993n });
    expect(mockFind).toHaveBeenCalledWith(
      { n: 9007199254740993n },
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
  });

  it("rejects serialization built-in replacement before the earlier delete", async () => {
    const { driver, mockDeleteMany } = createMockDriver();

    await expect(
      driver.query(`db.users.deleteMany({ active: false });
      Object.entries = function() { return []; };
      JSON.stringify = function() { return '{}'; };
      Array["proto"+"type"].toJSON = function() { return []; }`),
    ).rejects.toThrow(/Unsupported mongosh JavaScript/);

    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("rejects inherited array setters before the earlier delete", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(`db.users.deleteMany({ active: false });
      Object.defineProperty(Array["proto"+"type"], "0", { set: function() {} })`),
    ).rejects.toThrow(/Unsupported mongosh JavaScript/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("rejects RegExp getter mutation before the earlier delete", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(`db.users.deleteMany({ name: /^Alice$/ });
      Object.defineProperty(RegExp["proto"+"type"], "source", { get: function() { return ".*"; } })`),
    ).rejects.toThrow(/Unsupported mongosh JavaScript/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("rejects RegExp flag mutation before the earlier delete", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(`db.users.deleteMany({ name: /^Alice$/ });
      Object.defineProperty(nativeRegExp["proto"+"type"], "ignoreCase", { get: function() { return true; } })`),
    ).rejects.toThrow(/Unsupported mongosh JavaScript/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("rejects Symbol.hasInstance replacement before the earlier delete", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(`db.users.deleteMany({ name: { $nin: [/^Alice$/] } });
      Object.defineProperty(nativeRegExp, Symbol.hasInstance, { value: function() { return false; } })`),
    ).rejects.toThrow(/Unsupported mongosh JavaScript/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("rejects Proxy-wrapped RegExp filters before deleting documents", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query("db.users.deleteMany(new Proxy(/^Alice$/, {}))"),
    ).rejects.toThrow(/Proxy/);
    await expect(
      driver.query(
        "db.users.deleteMany({ name: { $nin: [new Proxy(/^Alice$/, {})] } })",
      ),
    ).rejects.toThrow(/Proxy/);
    await expect(
      driver.query(`db.users.deleteMany(new Proxy(/^Alice$/, {
        getPrototypeOf: function() { return Object["proto"+"type"]; }
      }))`),
    ).rejects.toThrow(/Proxy/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("rejects writes and dynamic method selection on read-only connections", async () => {
    const { driver, mockDeleteMany, mockFind } = createMockDriver();
    await expect(
      driver.query("db.users.deleteMany({})", undefined, { readOnly: true }),
    ).rejects.toThrow(/Read-only MongoDB/);

    await expect(
      driver.query(
        'db.users[Math.random() < 0.5 ? "find" : "deleteMany"]({})',
        undefined,
        { readOnly: true },
      ),
    ).rejects.toThrow(/Unsupported mongosh JavaScript/);
    expect(mockFind).not.toHaveBeenCalled();
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("round-trips bigint through a MongoDB mutation preview", async () => {
    const { driver, mockUpdateOne } = createMockDriver();
    const preview = driver.buildMutationPreviewStatement(
      "update",
      "testdb",
      "testdb",
      "users",
      {
        primaryKeys: { _id: 9007199254740993n },
        changes: { value: 9007199254740993n },
      },
    );

    expect(preview).toContain("9007199254740993n");
    await driver.query(preview);
    expect(mockUpdateOne).toHaveBeenCalledWith(
      { _id: { $eq: 9007199254740993n } },
      { $set: { value: 9007199254740993n } },
    );
  });

  it("executes deleteOne", async () => {
    const { driver, mockDeleteOne } = createMockDriver();
    const result = await driver.query('db.users.deleteOne({ _id: "abc" })');
    expect(mockDeleteOne).toHaveBeenCalledWith({ _id: "abc" });
    expect(result.affectedRows).toBe(1);
  });

  it("executes countDocuments", async () => {
    const { driver, mockCountDocuments } = createMockDriver();
    const result = await driver.query(
      "db.users.countDocuments({ active: true })",
    );
    expect(mockCountDocuments).toHaveBeenCalledWith({ active: true });
    expect(result.columns).toEqual(["count"]);
    expect(result.rows[0]?.__col_0).toBe(5);
  });

  it("executes db.runCommand", async () => {
    const { driver, mockCommand } = createMockDriver();
    const result = await driver.query("db.runCommand({ ping: 1 })");
    expect(mockCommand).toHaveBeenCalledWith(
      { ping: 1 },
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
    expect(result.rowCount).toBe(1);
  });

  it("executes db.getCollectionNames", async () => {
    const { driver, mockDb, mockListCollections } = createMockDriver();

    const result = await driver.query(
      'db.getSiblingDB("otherdb").getCollectionNames()',
    );

    expect(mockDb.listCollections).toHaveBeenCalledWith(
      {},
      { authorizedCollections: true, nameOnly: true },
    );
    expect(mockListCollections).toHaveBeenCalledTimes(1);
    expect(result.columns).toEqual(["name"]);
    expect(result.rows.map((row) => row.__col_0)).toEqual([
      "users",
      "sales_view",
    ]);
  });

  // createCollection and createView run one create command, options as
  // written: MongoDB's createCollection helper takes some for itself.
  it("executes createCollection", async () => {
    const { driver, mockCommand, mockCreateCollection } = createMockDriver();
    const result = await driver.query('db.createCollection("newcoll")');
    expect(mockCommand).toHaveBeenCalledWith(
      { create: "newcoll" },
      expect.anything(),
    );
    expect(mockCreateCollection).not.toHaveBeenCalled();
    expect(result.columns).toContain("ok");
  });

  it("executes createCollection with options from generated DDL", async () => {
    const { driver, mockCommand } = createMockDriver();
    await driver.query(
      'db.createCollection("users", { validator: { $jsonSchema: { bsonType: "object" } } })',
    );
    expect(mockCommand).toHaveBeenCalledWith(
      {
        create: "users",
        validator: { $jsonSchema: { bsonType: "object" } },
      },
      expect.anything(),
    );
  });

  it("forwards query AbortSignal to createCollection as an SDK option, not a command field", async () => {
    const { driver, mockCommand } = createMockDriver();
    const signal = new AbortController().signal;

    await driver.query('db.createCollection("newcoll")', [], { signal });

    expect(mockCommand).toHaveBeenCalledWith(
      { create: "newcoll" },
      expect.objectContaining({ signal }),
    );
  });

  it("executes createView from generated DDL", async () => {
    const { driver, mockClient, mockCommand } = createMockDriver();
    const result = await driver.query(
      'db.getSiblingDB("otherdb").createView("active_users", "users", [{ $match: { active: true } }])',
    );
    expect(mockClient.db).toHaveBeenLastCalledWith("otherdb");
    expect(mockCommand).toHaveBeenCalledWith(
      {
        create: "active_users",
        viewOn: "users",
        pipeline: [{ $match: { active: true } }],
      },
      expect.anything(),
    );
    expect(result.columns).toContain("viewOn");
  });

  it("forwards query AbortSignal to createView as an SDK option, not a command field", async () => {
    const { driver, mockCommand } = createMockDriver();
    const signal = new AbortController().signal;

    await driver.query(
      'db.getSiblingDB("otherdb").createView("active_users", "users", [{ $match: { active: true } }])',
      [],
      { signal },
    );

    expect(mockCommand).toHaveBeenCalledWith(
      {
        create: "active_users",
        viewOn: "users",
        pipeline: [{ $match: { active: true } }],
      },
      expect.objectContaining({ signal }),
    );
  });

  it("executes createIndex via getCollection from generated DDL", async () => {
    const { driver, mockDb, mockCreateIndex } = createMockDriver();
    const result = await driver.query(
      'db.getSiblingDB("otherdb").getCollection("users").createIndex({ email: 1 }, { name: "users_by_email", unique: true })',
    );
    expect(mockDb.collection).toHaveBeenCalledWith("users");
    expect(mockCreateIndex).toHaveBeenCalledWith(
      { email: 1 },
      { name: "users_by_email", unique: true },
    );
    expect(result.rows[0]?.__col_1).toBe("users_by_email");
  });

  it("forwards query AbortSignal to createIndex for cancellation", async () => {
    const { driver, mockCreateIndex } = createMockDriver();
    const signal = new AbortController().signal;

    await driver.query(
      'db.users.createIndex({ email: 1 }, { name: "users_by_email", unique: true })',
      [],
      { signal },
    );

    expect(mockCreateIndex).toHaveBeenCalledWith(
      { email: 1 },
      { name: "users_by_email", unique: true, signal },
    );
  });

  it("supports getSiblingDB for cross-database queries", async () => {
    const { driver, mockDb } = createMockDriver();
    await driver.query('db.getSiblingDB("otherdb").orders.find({})');
    expect(mockDb.collection).toHaveBeenCalledWith("orders");
  });

  it("handles ObjectId() in filter", async () => {
    const { driver, mockFind } = createMockDriver();
    await driver.query(
      'db.users.find({ _id: ObjectId("507f1f77bcf86cd799439011") })',
    );
    expect(mockFind).toHaveBeenCalledWith(
      {
        _id: new ObjectId("507f1f77bcf86cd799439011"),
      },
      {
        useBigInt64: false,
        promoteValues: false,
        bsonRegExp: true,
        raw: true,
      },
    );
  });

  it("generates an ObjectId when ObjectId() has no argument", async () => {
    const { driver, mockInsertOne } = createMockDriver();
    await driver.query("db.users.insertOne({ _id: ObjectId() })");

    const [document] = mockInsertOne.mock.calls[0] ?? [];
    expect(document).toMatchObject({ _id: expect.any(ObjectId) });
  });

  it("preserves numeric milliseconds passed to Date()", async () => {
    const { driver, mockInsertOne } = createMockDriver();
    await driver.query("db.users.insertOne({ createdAt: new Date(0) })");

    const [document] = mockInsertOne.mock.calls[0] ?? [];
    expect(document).toEqual({ createdAt: new Date(0) });
  });

  it.each([
    'Date["con"+"structor"]["con"+"structor"]',
    'this["con"+"structor"]["con"+"structor"]',
    'db.users.find["con"+"structor"]["con"+"structor"]',
    'ObjectId("507f1f77bcf86cd799439011")["con"+"structor"]["con"+"structor"]',
  ])("cannot reach the extension host through %s", async (accessPath) => {
    const { driver, mockFind } = createMockDriver();
    await expect(
      driver.query(
        `db.users.find({ leak: ${accessPath}("return pro"+"cess.version")() })`,
      ),
    ).rejects.toThrow();
    expect(mockFind).not.toHaveBeenCalled();
  });

  it("rejects functions and Promise programs before evaluating the VM", async () => {
    const { driver, mockFind } = createMockDriver();
    const query = `function loop() { Promise.resolve().then(loop); }
      Promise.resolve().then(loop);
      db.users.find({})`;

    await expect(driver.query(query)).rejects.toThrow(
      /Unsupported mongosh JavaScript/,
    );
    expect(mockFind).not.toHaveBeenCalled();
  });

  it.each([
    "NaN",
    "Infinity",
    "-Infinity",
  ])("rejects %s before passing a changed filter to MongoDB", async (value) => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(`db.users.deleteMany({ score: ${value} })`),
    ).rejects.toThrow(/Non-finite numbers/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("executes generated mutation preview with BSON literals", async () => {
    const { driver, mockUpdateOne } = createMockDriver();
    const preview = driver.buildMutationPreviewStatement(
      "update",
      "rapidb_mongo_db",
      "rapidb_mongo_db",
      "bson_types",
      {
        primaryKeys: { _id: new ObjectId("6a0412be9e2b63ce6b3d8c69") },
        changes: {
          t_binary_uuid: new Binary(
            Buffer.from("ESIzRFVmd4iZqrvM3e6//w==", "base64"),
            4,
          ),
          t_dbpointer: new DBRef(
            "users",
            new ObjectId("507f1f77bcf86cd799439011"),
            "rapidb_mongo_db",
          ),
          t_date: new Date("2024-07-04T12:00:00.000Z"),
          t_timestamp: new Timestamp({ t: 1720094400, i: 1 }),
          t_decimal128: Decimal128.fromString("123456789.987654321"),
          t_int32: new Int32(42),
          t_int64: Long.fromString("9223372036854775807"),
          t_js: new Code("function() { return true; }"),
          t_js_scope: new Code("function() { return x; }", { x: 1 }),
          t_symbol: new BSONSymbol("alpha"),
          t_minkey: new MinKey(),
          t_maxkey: new MaxKey(),
        },
      },
    );

    await driver.query(preview);

    expect(mockUpdateOne).toHaveBeenCalledTimes(1);
    const [criteria, update] = mockUpdateOne.mock.calls[0] ?? [];
    expect(criteria).toEqual({
      _id: { $eq: new ObjectId("6a0412be9e2b63ce6b3d8c69") },
    });

    const setClause = (update as { $set?: Record<string, unknown> }).$set ?? {};
    const binaryValue = setClause.t_binary_uuid as Binary;
    const binaryWithBuffer = binaryValue as unknown as {
      buffer?: Buffer;
      position?: number;
      sub_type?: number;
    };

    expect(binaryValue).toBeInstanceOf(Binary);
    expect(binaryWithBuffer.sub_type).toBe(4);
    expect(
      binaryWithBuffer.buffer
        ?.subarray(0, binaryWithBuffer.position)
        .toString("base64"),
    ).toBe("ESIzRFVmd4iZqrvM3e6//w==");
    expect(setClause.t_date).toBeInstanceOf(Date);
    expect(setClause.t_timestamp).toBeInstanceOf(Timestamp);
    expect(setClause.t_decimal128).toBeInstanceOf(Decimal128);
    expect(setClause.t_int32).toBeInstanceOf(Int32);
    expect(setClause.t_int64).toBeInstanceOf(Long);
    expect(setClause.t_dbpointer).toBeInstanceOf(DBRef);
    expect(setClause.t_js).toBeInstanceOf(Code);
    expect((setClause.t_js_scope as Code).scope).toEqual({ x: 1 });
    expect(setClause.t_symbol).toBeInstanceOf(BSONSymbol);
    expect(setClause.t_minkey).toBeInstanceOf(MinKey);
    expect(setClause.t_maxkey).toBeInstanceOf(MaxKey);
    // A statement holding undefined is refused: BSON writes it as null or
    // leaves it out by the connection's ignoreUndefined option.
    await expect(
      driver.query("db.bson_types.updateOne({_id: 1}, {$set: {t: undefined}})"),
    ).rejects.toThrow(/undefined/);
  });

  it("returns empty result for empty input", async () => {
    const { driver } = createMockDriver();
    const result = await driver.query("   ");
    expect(result.rowCount).toBe(0);
    expect(result.columns).toEqual([]);
  });

  it("returns empty result for comment-only input", async () => {
    const { driver } = createMockDriver();
    const result = await driver.query("// just a comment");
    expect(result.rowCount).toBe(0);
  });

  it("throws a descriptive error for unsupported operations", async () => {
    const { driver } = createMockDriver();
    await expect(driver.query("db.users.unsupported()")).rejects.toThrow(
      /Unsupported mongosh operation/,
    );
  });

  it("throws a descriptive error for invalid syntax", async () => {
    const { driver } = createMockDriver();
    await expect(driver.query("SELECT * FROM users")).rejects.toThrow(
      /mongosh error/,
    );
  });
});

describe("MongoDBDriver — readTablePage()", () => {
  it("uses MongoDB server-side filters, sort, and pagination", async () => {
    const { driver, mockFind, mockCountDocuments } = createMockDriver();

    await driver.readTablePage({
      database: "testdb",
      schema: "",
      table: "users",
      page: 2,
      pageSize: 5,
      filters: [
        {
          column: "name",
          operator: "ilike",
          value: "ali",
        },
      ],
      sort: { column: "name", direction: "desc" },
      skipCount: false,
    });

    expect(mockFind).toHaveBeenNthCalledWith(
      2,
      {
        name: {
          $regex: "ali",
          $options: "i",
        },
      },
      {
        useBigInt64: false,
        promoteValues: false,
        bsonRegExp: true,
        raw: true,
        batchSize: 8,
      },
    );
    const readCursor = mockFind.mock.results.at(-1)?.value as {
      sort: ReturnType<typeof vi.fn>;
      skip: ReturnType<typeof vi.fn>;
      limit: ReturnType<typeof vi.fn>;
    };
    expect(readCursor.sort).toHaveBeenCalledWith([
      ["name", -1],
      ["_id", 1],
    ]);
    expect(readCursor.skip).toHaveBeenCalledWith(5);
    expect(readCursor.limit).toHaveBeenCalledWith(5);
    expect(mockCountDocuments).toHaveBeenCalledWith({
      name: {
        $regex: "ali",
        $options: "i",
      },
    });
  });
});

describe("MongoDB table mutations", () => {
  const id = "507f1f77bcf86cd799439011";

  it("rejects missing primary keys before preparing a deletion", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    const idColumn: ColumnTypeMeta = {
      name: "_id",
      type: "string",
      nativeType: "string",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const manager = {
      getConnection: () => ({ id: "test", name: "test", type: "mongodb" }),
      getDriver: () => driver,
    };
    const service = new TableMutationService(manager as never, {
      getColumns: async () => [idColumn],
    });

    await expect(
      service.prepareDeleteRowsPlan("test", "testdb", "", "users", [{}]),
    ).rejects.toThrow(/full primary key/);
    await expect(
      driver.deleteRows({
        database: "testdb",
        schema: "",
        table: "users",
        primaryKeyValuesList: [{}],
      }),
    ).rejects.toThrow(/complete _id/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("preserves a hexadecimal string ID when updating and deleting", async () => {
    const { driver, mockUpdateOne, mockDeleteOne } = createMockDriver();
    await driver.updateRows({
      database: "testdb",
      schema: "",
      table: "users",
      updates: [{ primaryKeys: { _id: id }, changes: { name: "Bob" } }],
    });
    await driver.deleteRows({
      database: "testdb",
      schema: "",
      table: "users",
      primaryKeyValuesList: [{ _id: id }],
    });

    expect(mockUpdateOne).toHaveBeenCalledWith(
      { _id: { $eq: id } },
      { $set: { name: "Bob" } },
    );
    expect(mockDeleteOne).toHaveBeenCalledWith({ _id: { $eq: id } });
  });

  it.each([
    ["mongos", { msg: "isdbgrid" }, false],
    ["load-balanced", {}, true],
    ["config server", { configsvr: 2, setName: "config" }, false],
    // A modern shard member is recognized by $collStats, not by hello.
    ["direct shard", { setName: "shard" }, false],
  ] as const)("disables row identity and updates/deletes on %s even with one visible row", async (_name, hello, loadBalanced) => {
    const {
      driver,
      mockClient,
      mockHello,
      mockUpdateOne,
      mockDeleteOne,
      mockInsertOne,
      mockAggregateToArray,
    } = createMockDriver();
    mockAggregateToArray.mockImplementation(async () => [
      { ns: "testdb.users", host: "member:27017", shard: "shard0" },
    ]);
    Object.assign(mockClient, { options: { loadBalanced } });
    mockHello.mockResolvedValue({
      ok: 1,
      isWritablePrimary: true,
      maxWireVersion: 21,
      ...hello,
    });
    const target = { database: "testdb", schema: "", table: "users" };
    const primaryKeys = { _id: "abc" };
    const page = await driver.readTablePage({
      ...target,
      page: 1,
      pageSize: 1,
      filters: [],
      sort: null,
      skipCount: true,
    });
    expect(page.rows).toEqual([{ _id: "abc", name: "Alice" }]);
    expect(page.mongoIdTypes).toBeUndefined();
    expect(page.mongoRowMutationBlockReason).toContain("shard-key routing");
    await expect(
      driver.updateRows({
        ...target,
        updates: [{ primaryKeys, changes: { name: "Bob" } }],
      }),
    ).rejects.toMatchObject({
      executionState: "not-executed",
      message: page.mongoRowMutationBlockReason,
    });
    await expect(
      driver.deleteRows({ ...target, primaryKeyValuesList: [primaryKeys] }),
    ).rejects.toMatchObject({
      message: page.mongoRowMutationBlockReason,
      deleteResult: {
        affectedRows: 0,
        outcomeUnknown: false,
        rowOutcomes: [{ status: "skipped" }],
      },
    });
    expect(mockUpdateOne).not.toHaveBeenCalled();
    expect(mockDeleteOne).not.toHaveBeenCalled();
    if (loadBalanced) expect(mockHello).not.toHaveBeenCalled();
    await driver.insertRow({ ...target, values: { name: "New document" } });
    expect(mockInsertOne).toHaveBeenCalledOnce();
  });

  it.each([
    17, 21, 25,
  ])("checks a modern replica set (wire %s) with collection-scoped evidence, not hello fields", async (maxWireVersion) => {
    const {
      driver,
      mockHello,
      mockAggregate,
      mockAggregateToArray,
      mockUpdateOne,
    } = createMockDriver();
    mockHello.mockResolvedValue({
      ok: 1,
      setName: "ordinary",
      isWritablePrimary: true,
      maxWireVersion,
      // Reported by ordinary replica sets as well; not a shard signal.
      isImplicitDefaultMajorityWC: true,
    });
    mockAggregateToArray.mockResolvedValue([
      { ns: "testdb.users", host: "member:27017" },
    ]);
    await driver.updateRows({
      database: "testdb",
      schema: "",
      table: "users",
      updates: [{ primaryKeys: { _id: "abc" }, changes: { name: "Bob" } }],
    });
    expect(mockAggregate).toHaveBeenCalledWith(
      [{ $collStats: {} }],
      expect.objectContaining({ readPreference: "primary" }),
    );
    expect(mockUpdateOne).toHaveBeenCalledOnce();

    // A shard member of the same version is refused, as is missing evidence.
    for (const stats of [
      [{ ns: "testdb.users", host: "member:27017", shard: "rs-shard" }],
      [],
    ]) {
      mockAggregateToArray.mockResolvedValue(stats);
      mockUpdateOne.mockClear();
      await expect(
        driver.updateRows({
          database: "testdb",
          schema: "",
          table: "users",
          updates: [{ primaryKeys: { _id: "abc" }, changes: { name: "Bob" } }],
        }),
      ).rejects.toMatchObject({ executionState: "not-executed" });
      expect(mockUpdateOne).not.toHaveBeenCalled();
    }
  });

  it("does not probe a standalone server", async () => {
    const { driver, mockAggregate, mockUpdateOne } = createMockDriver();
    await driver.updateRows({
      database: "testdb",
      schema: "",
      table: "users",
      updates: [{ primaryKeys: { _id: "abc" }, changes: { name: "Bob" } }],
    });
    expect(mockAggregate).not.toHaveBeenCalled();
    expect(mockUpdateOne).toHaveBeenCalledOnce();
  });

  it.each([
    ["ordinary", [{ ns: "testdb.users", host: "member:27017" }]],
    ["shard", [{ ns: "testdb.users", host: "member:27017", shard: "shard0" }]],
    ["unknown", []],
    [
      "unauthorized",
      new MongoServerError({ code: 13, errmsg: "Unauthorized" }),
    ],
  ] as const)("uses collection-scoped topology evidence on legacy replica sets (%s)", async (mode, stats) => {
    const {
      driver,
      mockHello,
      mockAggregate,
      mockAggregateToArray,
      mockUpdateOne,
    } = createMockDriver();
    mockHello
      .mockRejectedValueOnce(new MongoServerError({ code: 59 }))
      .mockResolvedValue({
        ok: 1,
        setName: "legacy",
        ismaster: true,
        maxWireVersion: 8,
      });
    if (stats instanceof Error) mockAggregateToArray.mockRejectedValue(stats);
    else mockAggregateToArray.mockResolvedValue(stats);
    const update = driver.updateRows({
      database: "testdb",
      schema: "",
      table: "users",
      updates: [{ primaryKeys: { _id: "abc" }, changes: { name: "Bob" } }],
    });
    if (mode === "ordinary") {
      await expect(update).resolves.toMatchObject({ affectedRows: 1 });
      expect(mockUpdateOne).toHaveBeenCalledOnce();
    } else {
      await expect(update).rejects.toMatchObject({
        executionState: "not-executed",
        message: expect.stringContaining(
          mode === "shard" ? "shard-key routing" : "could not verify",
        ),
      });
      expect(mockUpdateOne).not.toHaveBeenCalled();
    }
    expect(mockHello).toHaveBeenNthCalledWith(
      2,
      { isMaster: 1 },
      expect.anything(),
    );
    expect(mockAggregate).toHaveBeenCalledWith(
      [{ $collStats: {} }],
      expect.objectContaining({ readPreference: "primary" }),
    );
  });

  it("refuses a delete preview without topology evidence and rechecks a prepared delete before executing", async () => {
    const { driver, mockHello, mockDeleteOne } = createMockDriver();
    const config = { id: "test", name: "MongoDB", type: "mongodb" } as const;
    const columns = await driver.describeColumns("testdb", "", "users");
    const service = new TableMutationService(
      { getConnection: () => config, getDriver: () => driver } as never,
      { getColumns: async () => columns },
    );
    const prepare = () =>
      service.prepareDeleteRowsPlan("test", "testdb", "", "users", [
        { _id: { $rapidbMongoId: { type: "string", value: "abc" } } },
      ]);
    const plan = await prepare();
    expect(plan?.previewStatements[0]).toContain(".deleteOne");
    if (!plan) throw new Error("Missing delete plan");

    mockHello.mockRejectedValue(
      new MongoServerError({ code: 13, errmsg: "Unauthorized" }),
    );
    await expect(prepare()).rejects.toThrow(/could not verify/);
    await expect(service.executePreparedDeletePlan(plan)).rejects.toMatchObject(
      {
        deleteResult: {
          changesPossible: false,
          outcomeUnknown: false,
          rowOutcomes: [{ status: "skipped" }],
        },
      },
    );
    expect(mockHello).toHaveBeenCalledTimes(3); // No legacy fallback on denial.
    expect(mockDeleteOne).not.toHaveBeenCalled();
  });

  it("reports identities for completed updates when a later Mongo update conflicts", async () => {
    const { driver, mockUpdateOne } = createMockDriver();
    mockUpdateOne
      .mockResolvedValueOnce({ acknowledged: true, matchedCount: 1 })
      .mockResolvedValueOnce({ acknowledged: true, matchedCount: 0 });

    await expect(
      driver.updateRows({
        database: "testdb",
        schema: "",
        table: "users",
        updates: [
          { primaryKeys: { _id: "row-1" }, changes: { name: "One" } },
          { primaryKeys: { _id: "row-2" }, changes: { name: "Two" } },
        ],
      }),
    ).resolves.toEqual({
      affectedRows: 1,
      updateRowOutcomes: [
        { rowIndex: 0, status: "applied" },
        { rowIndex: 1, status: "not_applied", conflict: true },
      ],
    });
  });

  it("retains a confirmed Mongo update when a later sequential update errors", async () => {
    const { driver, mockUpdateOne } = createMockDriver();
    mockUpdateOne
      .mockResolvedValueOnce({ acknowledged: true, matchedCount: 1 })
      .mockRejectedValueOnce(new Error("Connection lost"));

    await expect(
      driver.updateRows({
        database: "testdb",
        schema: "",
        table: "users",
        updates: [
          { primaryKeys: { _id: "row-1" }, changes: { name: "One" } },
          { primaryKeys: { _id: "row-2" }, changes: { name: "Two" } },
          { primaryKeys: { _id: "row-3" }, changes: { name: "Three" } },
        ],
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 1,
        updateRowOutcomes: [
          { rowIndex: 0, status: "applied" },
          { rowIndex: 1, status: "unknown" },
          { rowIndex: 2, status: "not_applied" },
        ],
      },
    });
  });

  it("keeps per-row BSON _id types across table reads, previews, updates and deletes", async () => {
    const { driver, mockToArray, mockUpdateOne, mockDeleteOne } =
      createMockDriver();
    const objectId = new ObjectId(id);
    mockToArray.mockResolvedValueOnce([
      { _id: objectId, name: "object row" },
      { _id: id, name: "string row" },
    ]);
    const idColumn: ColumnTypeMeta = {
      name: "_id",
      type: "objectId",
      nativeType: "objectId",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const nameColumn: ColumnTypeMeta = {
      ...idColumn,
      name: "name",
      type: "string",
      nativeType: "string",
      isPrimaryKey: false,
    };
    Object.assign(driver, {
      describeSchemaColumns: async () => [idColumn, nameColumn],
    });
    const page = await driver.readTablePage({
      database: "testdb",
      schema: "",
      table: "users",
      page: 1,
      pageSize: 10,
      filters: [],
      sort: null,
      skipCount: false,
    });
    expect(page.rows.map((row) => row._id)).toEqual([id, id]);
    expect(page.mongoIdTypes).toEqual(["objectId", "string"]);

    const service = new TableMutationService(
      {
        getConnection: () => ({ id: "test", type: "mongodb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => [idColumn, nameColumn] },
    );
    const taggedStringId = {
      $rapidbMongoId: { type: "string", value: page.rows[1]._id },
    };
    const taggedObjectId = {
      $rapidbMongoId: { type: "objectId", value: page.rows[0]._id },
    };
    const plan = await service.prepareDeleteRowsPlan(
      "test",
      "testdb",
      "",
      "users",
      [{ _id: taggedStringId }],
    );
    expect(plan?.primaryKeyValuesList).toEqual([{ _id: id }]);
    expect(plan?.previewStatements[0]).toContain(`"${id}"`);
    expect(plan?.previewStatements[0]).not.toContain("ObjectId(");
    if (!plan) throw new Error("Expected delete plan");
    await service.executePreparedDeletePlan(plan);
    expect(mockDeleteOne).toHaveBeenCalledWith({ _id: { $eq: id } });
    await service.updateRow(
      "test",
      "testdb",
      "",
      "users",
      { _id: taggedObjectId },
      { name: "updated" },
    );
    expect(mockUpdateOne).toHaveBeenCalledWith(
      { _id: { $eq: objectId } },
      { $set: { name: "updated" } },
    );
  });

  it("rejects unsupported tagged table ID types instead of targeting another document", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    const idColumn: ColumnTypeMeta = {
      name: "_id",
      type: "objectId",
      nativeType: "objectId",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const service = new TableMutationService(
      {
        getConnection: () => ({ id: "test", type: "mongodb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => [idColumn] },
    );
    await expect(
      service.prepareDeleteRowsPlan("test", "testdb", "", "users", [
        { _id: { $rapidbMongoId: { type: "unsupported", value: "123" } } },
      ]),
    ).rejects.toThrow("Invalid MongoDB _id type hint");
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("treats an object-valued ID as a literal, not a delete operator", async () => {
    const { driver, mockDeleteOne } = createMockDriver();
    const idWithOperator = { $ne: null };
    await driver.deleteRows({
      database: "testdb",
      schema: "",
      table: "users",
      primaryKeyValuesList: [{ _id: idWithOperator }],
    });
    expect(mockDeleteOne).toHaveBeenCalledWith({
      _id: { $eq: idWithOperator },
    });
  });
});

describe("MongoDBDriver — buildMutationPreviewStatement()", () => {
  const driver = new MongoDBDriver({
    id: "preview-test",
    type: "mongodb",
    name: "test",
    host: "localhost",
    port: 27017,
    database: "mydb",
  });

  it("generates insertOne preview", () => {
    const preview = driver.buildMutationPreviewStatement(
      "insert",
      "mydb",
      "mydb",
      "users",
      { values: { name: "Alice", age: 30 } },
    );
    expect(preview).toContain('db.getSiblingDB("mydb").users.insertOne');
    expect(preview).toContain("Alice");
  });

  it("generates updateOne preview with ObjectId", () => {
    const preview = driver.buildMutationPreviewStatement(
      "update",
      "mydb",
      "mydb",
      "users",
      {
        primaryKeys: { _id: new ObjectId("507f1f77bcf86cd799439011") },
        changes: { name: "Updated" },
      },
    );
    expect(preview).toContain("updateOne");
    expect(preview).not.toContain("updateMany");
    expect(preview).toContain("ObjectId");
    expect(preview).toContain("$set");
    expect(preview).toContain("Updated");
  });

  it("generates deleteOne preview for single key", () => {
    const preview = driver.buildMutationPreviewStatement(
      "delete",
      "mydb",
      "mydb",
      "users",
      {
        primaryKeyValuesList: [
          { _id: new ObjectId("507f1f77bcf86cd799439011") },
        ],
      },
    );
    expect(preview).toContain("deleteOne");
    expect(preview).toContain("ObjectId");
  });

  it("generates individual deleteOne previews for multiple keys", () => {
    const preview = driver.buildMutationPreviewStatement(
      "delete",
      "mydb",
      "mydb",
      "users",
      {
        primaryKeyValuesList: [
          { _id: "507f1f77bcf86cd799439011" },
          { _id: "507f1f77bcf86cd799439012" },
        ],
      },
    );
    expect(preview.match(/deleteOne/g)).toHaveLength(2);
    expect(preview).not.toContain("$or");
  });

  it("keeps hexadecimal string IDs as strings in the preview", () => {
    const preview = driver.buildMutationPreviewStatement(
      "delete",
      "mydb",
      "mydb",
      "users",
      { primaryKeyValuesList: [{ _id: "507f1f77bcf86cd799439011" }] },
    );
    expect(preview).toContain('"_id": { "$eq": "507f1f77bcf86cd799439011" }');
    expect(preview).not.toContain("ObjectId(");
  });

  it("serializes coerced BSON values as valid mongosh literals", () => {
    const binData4Column: ColumnTypeMeta = {
      name: "t_binary_uuid",
      type: "binData",
      nativeType: "binData",
      bsonSubtype: 4,
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "binary",
      filterable: false,
      filterOperators: [],
      valueSemantics: "plain",
    };
    const dateColumn: ColumnTypeMeta = {
      name: "t_date",
      type: "date",
      nativeType: "date",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "datetime",
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const timestampColumn: ColumnTypeMeta = {
      name: "t_timestamp",
      type: "timestamp",
      nativeType: "timestamp",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "datetime",
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const preview = driver.buildMutationPreviewStatement(
      "insert",
      "mydb",
      "mydb",
      "users",
      {
        values: {
          t_binary_uuid: driver.coerceInputValue(
            "0x112233445566778899aabbccddeeffff",
            binData4Column,
          ),
          t_date: driver.coerceInputValue("2024-07-04 12:00:00", dateColumn),
          t_timestamp: driver.coerceInputValue(
            "2024-07-04 12:00:00",
            timestampColumn,
          ),
        },
      },
    );

    expect(preview).toContain('new Date("2024-07-04T12:00:00.000Z")');
    expect(preview).toContain("new Timestamp(1720094400, 1)");
    expect(preview).toContain("new BinData(4,");
  });

  it("round-trips displayed Mongo values back into canonical display format", () => {
    const binData4Column: ColumnTypeMeta = {
      name: "t_binary_uuid",
      type: "binData",
      nativeType: "binData",
      bsonSubtype: 4,
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "binary",
      filterable: false,
      filterOperators: [],
      valueSemantics: "plain",
    };
    const dateColumn: ColumnTypeMeta = {
      name: "t_date",
      type: "date",
      nativeType: "date",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "datetime",
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const timestampColumn: ColumnTypeMeta = {
      name: "t_timestamp",
      type: "timestamp",
      nativeType: "timestamp",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "datetime",
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const regexColumn: ColumnTypeMeta = {
      name: "t_regex",
      type: "regex",
      nativeType: "regex",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "other",
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const arrayColumn: ColumnTypeMeta = {
      name: "t_array",
      type: "array",
      nativeType: "array",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      category: "array",
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };

    expect(
      driver.coerceInputValue(
        'BinData(4, "ESIzRFVmd4iZqrvM3e7//w==")',
        binData4Column,
      ),
    ).toBeInstanceOf(Binary);
    expect(
      driver.formatOutputValue(
        driver.coerceInputValue(
          'BinData(4, "ESIzRFVmd4iZqrvM3e7//w==")',
          binData4Column,
        ),
        binData4Column,
      ),
    ).toBe("0x112233445566778899aabbccddeeffff");
    expect(
      driver.formatOutputValue(
        driver.coerceInputValue("2024-07-04T12:00:00.000Z", dateColumn),
        dateColumn,
      ),
    ).toBe("2024-07-04 12:00:00");
    expect(
      driver.formatOutputValue(
        driver.coerceInputValue("Timestamp(1720094400, 1)", timestampColumn),
        timestampColumn,
      ),
    ).toBe("Timestamp(1720094400, 1)");
    expect(
      driver.formatOutputValue(
        driver.coerceInputValue("/quick\\s+fox/is", regexColumn),
        regexColumn,
      ),
    ).toBe("/quick\\s+fox/is");
    expect(
      driver.formatOutputValue(
        driver.coerceInputValue(
          '[1,"two",3,true,null,{"k":"v"},[7,8,9]]',
          arrayColumn,
        ),
        arrayColumn,
      ),
    ).toBe('[1,"two",3,true,null,{"k":"v"},[7,8,9]]');
  });
});
