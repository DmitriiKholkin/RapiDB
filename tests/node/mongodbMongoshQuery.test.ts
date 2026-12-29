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
  MongoNetworkError,
  MongoServerError,
  ObjectId,
  Timestamp,
} from "mongodb";
import { describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockMongoCursorIterator } from "../support/mockMongoCursorIterator";
import { applyChangesTransactional } from "../support/tableMutations";

describe("MongoDB discoverable schema changes", () => {
  it.each([
    ['db.items.find({label:"create"}).sort({_id:1})', true],
    ['db.items.insertOne({_id:"new"})', true],
    ['db.items.aggregate([{$out:"new_items"}])', true],
    ['db.items[Math.random()<0.5?"find":"insertOne"]({label:"demo"})', true],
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
  it.each([
    { sampleRows: 1 },
    { hardCap: 1 },
  ])("closes listCollections after a single overflow document: %o", async (limit) => {
    const { driver, mockListCollections } = createMockDriver();
    const closed = vi.fn();
    mockListCollections.mockReturnValueOnce(
      (async function* () {
        try {
          yield { name: "users" };
          yield { name: "orders" };
          throw new Error("read beyond the probe");
        } finally {
          closed();
        }
      })(),
    );
    expect(
      await driver.query("db.getCollectionNames()", [], {
        readOnly: true,
        ...limit,
      }),
    ).toMatchObject({
      rows: [{ __col_0: "users" }],
      truncated: true,
      rowCount: 1,
    });
    expect(closed).toHaveBeenCalledOnce();
  });
  it.each([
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

  it("executes deleteMany", async () => {
    const { driver, mockDeleteMany } = createMockDriver();
    const result = await driver.query("db.users.deleteMany({ active: false })");
    expect(mockDeleteMany).toHaveBeenCalledWith({ active: false });
    expect(result.affectedRows).toBe(3);
  });

  it.each([
    ["-0.0", -0],
    ["0 * -1", -0],
    ["-0.5 + 0.5", 0],
  ])("keeps the sign of zero for %s in documents and filters, as mongosh does", async (expression, expected) => {
    const { driver, mockInsertOne, mockFind } = createMockDriver();
    await driver.query(
      `db.users.insertOne({ a: ${expression}, n: [${expression}] }); db.users.find({ a: ${expression} })`,
    );
    const document = mockInsertOne.mock.calls[0][0];
    expect(Object.is(document.a, expected)).toBe(true);
    expect(Object.is(document.n[0], expected)).toBe(true);
    expect(Object.is(mockFind.mock.calls[0][0].a, expected)).toBe(true);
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
    'new BSONRegExp("word", "g")',
    'new RegExp("word", "x")',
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

  it("names getCollection for a collection name with dots", async () => {
    const { driver, mockFind } = createMockDriver();
    await expect(driver.query("db.fs.files.find({}).limit(1)")).rejects.toThrow(
      'use db.getCollection("fs.files").find(...)',
    );
    expect(mockFind).not.toHaveBeenCalled();
  });

  it("marks an unsupported cursor modifier as a refusal, whose text MCP shows", async () => {
    const { driver, mockFind } = createMockDriver();
    const error = await driver
      .query("db.items.find({}).count()")
      .catch((reason: unknown) => reason);
    expect(error).toMatchObject({
      message: expect.stringContaining('modifier "count" is not supported'),
    });
    expect(isRequestRefusal(error)).toBe(true);
    expect(mockFind).not.toHaveBeenCalled();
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

  it("executes db.runCommand", async () => {
    const { driver, mockCommand } = createMockDriver();
    const result = await driver.query("db.runCommand({ ping: 1 })");
    expect(mockCommand).toHaveBeenCalledWith(
      { ping: 1 },
      { useBigInt64: false, promoteValues: false, bsonRegExp: true, raw: true },
    );
    expect(result.rowCount).toBe(1);
  });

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

  it.each([
    'Date["con"+"structor"]["con"+"structor"]',
    'db.users.find["con"+"structor"]["con"+"structor"]',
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
  ])("rejects %s before passing a changed filter to MongoDB", async (value) => {
    const { driver, mockDeleteMany } = createMockDriver();
    await expect(
      driver.query(`db.users.deleteMany({ score: ${value} })`),
    ).rejects.toThrow(/Non-finite numbers/);
    expect(mockDeleteMany).not.toHaveBeenCalled();
  });

  it("executes generated mutation preview with BSON literals", async () => {
    const { driver, mockCommand } = createMockDriver();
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

    expect(mockCommand).toHaveBeenCalledTimes(1);
    const [command] = mockCommand.mock.calls[0] ?? [];
    const [{ q: criteria, u: update, collation }] = (
      command as { updates: Array<Record<string, unknown>> }
    ).updates;
    expect(criteria).toEqual({
      _id: { $eq: new ObjectId("6a0412be9e2b63ce6b3d8c69") },
    });
    expect(collation).toEqual({ locale: "simple" });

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
    await expect(
      driver.query("db.bson_types.updateOne({_id: 1}, {$set: {t: undefined}})"),
    ).rejects.toThrow(/undefined/);
  });

  it("throws a descriptive error for unsupported operations", async () => {
    const { driver } = createMockDriver();
    await expect(driver.query("db.users.unsupported()")).rejects.toThrow(
      /Unsupported mongosh operation/,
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
    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "test", name: "test", type: "mongodb" }),
      getDriver: () => driver,
    });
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

  it.each([
    ["mongos", { msg: "isdbgrid" }, false],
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
    17,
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

  it.each([
    ["ordinary", [{ ns: "testdb.users", host: "member:27017" }]],
    ["shard", [{ ns: "testdb.users", host: "member:27017", shard: "shard0" }]],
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

  it.each([
    [
      new MongoNetworkError("read ECONNRESET"),
      /No changes were written.*ECONN/,
    ],
    [new MongoServerError({ code: 13 }), /could not verify a standalone/],
  ])("opens the table but refuses edits when the topology check fails (%s)", async (failure, message) => {
    const { driver, mockHello, mockUpdateOne, mockDeleteOne } =
      createMockDriver();
    mockHello.mockRejectedValue(failure);
    const target = { database: "testdb", schema: "", table: "users" };
    const primaryKeys = { _id: "abc" };
    await expect(
      driver.readTablePage({
        ...target,
        page: 1,
        pageSize: 1,
        filters: [],
        sort: null,
        skipCount: true,
      }),
    ).resolves.toMatchObject({
      mongoRowMutationBlockReason: expect.stringContaining("could not verify"),
    });
    const refusal = { executionState: "not-executed" };
    for (const attempt of [
      driver.assertTableRowMutationIdentity("testdb", "", "users"),
      driver.updateRows({
        ...target,
        updates: [{ primaryKeys, changes: { name: "Bob" } }],
      }),
    ]) {
      const error = await attempt.catch((reason: unknown) => reason);
      expect(error).toMatchObject(refusal);
      expect(String(error)).toMatch(message);
    }
    await expect(
      driver.deleteRows({ ...target, primaryKeyValuesList: [primaryKeys] }),
    ).rejects.toMatchObject({
      message: expect.stringMatching(message),
      deleteResult: {
        outcomeUnknown: false,
        rowOutcomes: [{ status: "skipped" }],
      },
    });
    expect(mockUpdateOne).not.toHaveBeenCalled();
    expect(mockDeleteOne).not.toHaveBeenCalled();
  });

  it("refuses a delete preview without topology evidence and rechecks a prepared delete before executing", async () => {
    const { driver, mockHello, mockDeleteOne } = createMockDriver();
    const config = { id: "test", name: "MongoDB", type: "mongodb" } as const;
    const columns = await driver.describeColumns("testdb", "", "users");
    const service = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => config,
        getDriver: () => driver,
      }),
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
    expect(mockHello).toHaveBeenCalledTimes(3);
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

  it.each([
    [
      "duplicate key",
      new MongoServerError({ code: 11000, errmsg: "E11000 duplicate key" }),
      false,
    ],
    [
      "validation",
      new MongoServerError({ code: 121, errmsg: "Document failed validation" }),
      false,
    ],
    [
      "interrupted",
      new MongoServerError({
        code: 11601,
        errmsg: "operation was interrupted",
      }),
      true,
    ],
    ["network", new Error("connection reset"), true],
  ] as const)("reports a %s error on a single-document table update as not executed only when the server answered", async (_name, error, unknown) => {
    const { driver, mockUpdateOne } = createMockDriver();
    mockUpdateOne.mockRejectedValueOnce(error);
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
    const emailColumn: ColumnTypeMeta = {
      ...idColumn,
      name: "email",
      isPrimaryKey: false,
    };
    const result = await applyChangesTransactional(
      createFakeConnectionManager({
        getConnection: () => ({ id: "test", type: "mongodb" }),
        getDriver: () => driver,
      }),
      "test",
      "testdb",
      "",
      "users",
      [
        {
          primaryKeys: {
            _id: { $rapidbMongoId: { type: "string", value: "s3" } },
          },
          changes: { email: "a@x" },
        },
      ],
      [idColumn, emailColumn],
    );
    expect(result).toMatchObject({
      success: false,
      error: expect.stringContaining(error.message),
      changesPossible: unknown,
      outcomeUnknown: unknown,
      rowOutcomes: [{ status: unknown ? "unknown" : "not_applied" }],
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

    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "test", type: "mongodb" }),
      getDriver: () => driver,
    });
    const service = new TableMutationService(manager, {
      getColumns: async () => [idColumn, nameColumn],
    });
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
    expect(
      await applyChangesTransactional(
        manager,
        "test",
        "testdb",
        "",
        "users",
        [
          {
            primaryKeys: { _id: taggedObjectId },
            changes: { name: "updated" },
          },
        ],
        [idColumn, nameColumn],
      ),
    ).toMatchObject({ success: true });
    expect(mockUpdateOne).toHaveBeenCalledWith(
      { _id: { $eq: objectId } },
      { $set: { name: "updated" } },
      { collation: { locale: "simple" } },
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
      createFakeConnectionManager({
        getConnection: () => ({ id: "test", type: "mongodb" }),
        getDriver: () => driver,
      }),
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

  it("generates a single-document update command preview with ObjectId", () => {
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
    expect(preview).toContain('runCommand({ "update": "users"');
    expect(preview).toContain('"collation": { "locale": "simple" }');
    expect(preview).not.toContain("multi");
    expect(preview).toContain("ObjectId");
    expect(preview).toContain("$set");
    expect(preview).toContain("Updated");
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
      driver.coerceTableEditValue(
        "0x112233445566778899aabbccddeeffff",
        binData4Column,
      ),
    ).toMatchObject({ sub_type: 4, position: 16 });
    for (const short of ["0xdeadbeef", "0xdead"]) {
      expect(() => driver.coerceTableEditValue(short, binData4Column)).toThrow(
        /UUID.*16 bytes/,
      );
    }
    expect(() =>
      driver.coerceTableEditValue("0xdeadbeef", binData4Column),
    ).toThrow(
      'MongoDB field t_binary_uuid holds UUIDs (BinData subtype 4), which must be exactly 16 bytes; 0xdeadbeef has 4 bytes. Enter 32 hex digits, or BinData(0, "<base64>") for other binary data.',
    );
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
