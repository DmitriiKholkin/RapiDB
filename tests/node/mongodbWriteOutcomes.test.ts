import {
  type BulkWriteResult,
  Long,
  MongoBulkWriteError,
  MongoNetworkError,
  MongoNetworkTimeoutError,
  MongoOperationTimeoutError,
  ObjectId,
} from "mongodb";
import { describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import { isQueryNotSent } from "../../src/extension/dbDrivers/queryOutcomeMarks";
import { classifyConnectionLoss } from "../../src/extension/utils/connectionLoss";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

const config = {
  id: "mongo-write-outcomes",
  name: "MongoDB write outcomes",
  type: "mongodb",
} as const;

describe("MongoDB interrupted bulk inserts", () => {
  const networkError = new MongoNetworkError("connection dropped");
  it.each([
    ["SDK network wrapper", networkError],
    ["SDK network timeout wrapper", new MongoNetworkTimeoutError("timed out")],
    [
      "SDK operation timeout wrapper",
      new MongoOperationTimeoutError("timed out"),
    ],
    ["nested cause", new Error("bulk interrupted", { cause: networkError })],
  ])("reports only confirmed counts, without a total, for %s", async (_label, cause) => {
    const deleteMany = vi.fn().mockResolvedValue({ deletedCount: 2 });
    const insert = "db.items.insertMany([{a: 1}, {a: 2}])";
    for (const confirmed of [1, 0]) {
      const result = { insertedCount: confirmed } as BulkWriteResult;
      const error = new MongoBulkWriteError(cause, result);
      const insertMany = vi.fn().mockRejectedValue(error);
      const driver = new MongoDBDriver(config);
      Object.assign(driver, {
        connected: true,
        client: {
          db: () => ({ collection: () => ({ insertMany, deleteMany }) }),
        },
      });
      const unlessConfirmed = confirmed > 0 ? "partial" : "unknown";
      for (const [query, status] of [
        [insert, unlessConfirmed],
        [`${insert}; db.items.deleteMany({later: true})`, unlessConfirmed],
        [
          `db.items.deleteMany({before: true}); ${insert}; db.items.deleteMany({later: true})`,
          "partial",
        ],
      ]) {
        const response = await driver
          .query(query)
          .catch((error: unknown) => error);
        expect.soft(response).toMatchObject({
          error: expect.stringContaining("could not confirm"),
          affectedRowsUnknown: true,
          writeReport: {
            status,
            summary: expect.stringContaining("could not confirm"),
          },
        });
        if (confirmed > 0) {
          expect.soft(response).toMatchObject({
            writeReport: { counts: { confirmedInsertedCount: 1 } },
          });
        } else {
          expect
            .soft(response)
            .not.toHaveProperty("writeReport.counts.confirmedInsertedCount");
        }
        expect.soft(response).not.toHaveProperty("serverReportedError", true);
        expect
          .soft(response)
          .not.toHaveProperty("affectedRows", expect.any(Number));
      }
    }
    expect(deleteMany).toHaveBeenCalledTimes(2);
    expect(deleteMany).toHaveBeenCalledWith({ before: true });
    expect(deleteMany).not.toHaveBeenCalledWith({ later: true });
  });

  it.each([
    {
      label: "top-level server timeout without a client deadline",
      reply: { ok: 0, code: 50, errmsg: "time limit expired" },
      deadline: false,
      confirmed: 999,
    },
    {
      label: "per-item timeout with a client deadline",
      reply: {
        ok: 1,
        n: 1,
        writeErrors: [{ index: 1, code: 50, errmsg: "time limit expired" }],
      },
      deadline: true,
      confirmed: 1000,
    },
    {
      label: "write-concern timeout with a client deadline",
      reply: {
        ok: 1,
        n: 1,
        writeConcernError: { code: 50, errmsg: "time limit expired" },
      },
      deadline: true,
      confirmed: 0,
    },
  ])("keeps only confirmed inserts after $label", async ({
    reply,
    deadline,
    confirmed,
  }) => {
    const insert = vi.fn();
    const fixture = await startMongoWireFixture((command) => {
      if (command.listCollections) {
        return {
          ok: 1,
          cursor: {
            id: Long.ZERO,
            ns: "test.$cmd.listCollections",
            firstBatch: [],
          },
        };
      }
      if (command.insert === "items") {
        insert(command);
        return insert.mock.calls.length === 1
          ? { ok: 1, n: command.documents.length }
          : reply;
      }
      return { ok: 1 };
    });
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test`,
    });
    try {
      await driver.connect();
      const docs = Array.from({ length: 1001 }, (_, a) => ({ a }));
      const result = await driver
        .query(
          `db.items.insertMany(${JSON.stringify(docs)}); db.items.deleteMany({})`,
          undefined,
          deadline ? { deadline: Date.now() + 5000 } : undefined,
        )
        .catch((error: unknown) => error);
      expect(insert).toHaveBeenCalledTimes(2);
      expect(result).not.toBeInstanceOf(Error);
      expect(result).toMatchObject({
        affectedRowsUnknown: true,
        writeReport: {
          status: confirmed > 0 ? "partial" : "unknown",
          statements: [expect.objectContaining({ statement: 1 })],
        },
      });
      if (confirmed > 0) {
        expect(result).toMatchObject({
          writeReport: { counts: { confirmedInsertedCount: confirmed } },
        });
      } else {
        expect(result).not.toHaveProperty(
          "writeReport.counts.confirmedInsertedCount",
        );
      }
      expect(result).not.toHaveProperty("affectedRows", expect.any(Number));
    } finally {
      await driver.disconnect();
      await fixture.close();
    }
  });
});

describe("MongoDB script totals after a partially applied write", () => {
  const catalog = {
    ok: 1,
    cursor: { id: Long.ZERO, ns: "test.$cmd.listCollections", firstBatch: [] },
  };

  it.each([
    {
      label: "an ordered raw insert that wrote one document",
      statement:
        'db.runCommand({insert: "items", documents: [{_id: 2}, {_id: 1}]})',
      reply: {
        ok: 1,
        n: 1,
        writeErrors: [{ index: 1, code: 11000, errmsg: "duplicate key" }],
      },
      total: 2,
    },
    {
      label: "a raw update that modified one document",
      statement:
        'db.runCommand({update: "items", updates: [{q: {}, u: {$set: {a: 1}}}, {q: {}, u: {$set: {_id: 3}}}]})',
      reply: {
        ok: 1,
        n: 1,
        nModified: 1,
        writeErrors: [{ index: 1, code: 66, errmsg: "immutable field" }],
      },
      total: 2,
    },
    {
      label: "a raw bulkWrite whose reply has no countable total",
      statement:
        'db.adminCommand({bulkWrite: 1, ops: [{insert: 0, document: {_id: 2}}, {insert: 0, document: {_id: 1}}], nsInfo: [{ns: "test.items"}]})',
      reply: {
        ok: 1,
        nErrors: 1,
        nInserted: 1,
        cursor: {
          id: Long.ZERO,
          ns: "admin.$cmd.bulkWrite",
          firstBatch: [{ ok: 0, idx: 1, code: 11000, errmsg: "duplicate" }],
        },
      },
      total: undefined,
    },
  ])("never reports a total below what $label confirmed", async ({
    statement,
    reply,
    total,
  }) => {
    let inserts = 0;
    const fixture = await startMongoWireFixture((command) => {
      if (command.listCollections) return catalog;
      if (command.insert === "items" && inserts++ === 0) return { ok: 1, n: 1 };
      return reply;
    });
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test`,
    });
    try {
      await driver.connect();
      const result = await driver.query(
        `db.items.insertOne({_id: 1}); ${statement}`,
      );
      expect(result.error).toBeDefined();
      expect(result.writeReport?.status).toBe("partial");
      expect(result.affectedRows).toBe(total);
    } finally {
      await driver.disconnect();
      await fixture.close();
    }
  });

  it("omits the total when a helper stopped at an uncounted write error", async () => {
    const insertOne = vi
      .fn()
      .mockResolvedValue({ acknowledged: true, insertedId: 1 });
    const error = Object.assign(
      new (await import("mongodb")).MongoServerError({
        ok: 0,
        code: 11000,
        errmsg: "duplicate key",
      }),
      { index: 0 },
    );
    const updateMany = vi.fn().mockRejectedValue(error);
    const driver = new MongoDBDriver(config);
    Object.assign(driver, {
      connected: true,
      client: {
        db: () => ({ collection: () => ({ insertOne, updateMany }) }),
      },
    });
    const result = await driver.query(
      "db.items.insertOne({_id: 1}); db.items.updateMany({}, {$set: {_id: 2}})",
    );
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.statements).toEqual([
      expect.objectContaining({ statement: 1, status: "applied" }),
      expect.objectContaining({ statement: 2, status: "unknown" }),
    ]);
    expect(result.affectedRows).toBeUndefined();
    expect(result.affectedRowsUnknown).toBe(true);
  });

  it.each([
    [
      "a write that changed nothing",
      "db.items.deleteMany({none: 1})",
      "unknown",
    ],
    [
      "a write that changed something",
      "db.items.deleteMany({a: 1})",
      "partial",
    ],
  ])("decides a script with an unconfirmed statement after %s", async (_label, first, status) => {
    const deleteMany = vi
      .fn()
      .mockImplementation(async (filter: Record<string, unknown>) => ({
        acknowledged: true,
        deletedCount: "none" in filter ? 0 : 3,
      }));
    const updateMany = vi
      .fn()
      .mockRejectedValue(new MongoNetworkError("connection dropped"));
    const driver = new MongoDBDriver(config);
    Object.assign(driver, {
      connected: true,
      client: {
        db: () => ({ collection: () => ({ deleteMany, updateMany }) }),
      },
    });
    const result = await driver
      .query(`${first}; db.items.updateMany({}, {$set: {b: 1}})`)
      .catch((error: unknown) => error);
    expect(result).toMatchObject({
      writeReport: {
        status,
        statements: expect.arrayContaining([
          expect.objectContaining({ statement: 2, status: "unknown" }),
        ]),
      },
    });
    expect(result).not.toHaveProperty("affectedRows", expect.any(Number));
  });
});

describe("MongoDB script outcome by what each completed statement changed", () => {
  const catalog = {
    ok: 1,
    cursor: { id: Long.ZERO, ns: "test.$cmd.listCollections", firstBatch: [] },
  };
  const duplicate = {
    ok: 1,
    n: 0,
    writeErrors: [{ index: 0, code: 11000, errmsg: "duplicate key" }],
  };
  const emptyCursor = (ns: string) => ({
    ok: 1,
    cursor: { id: Long.ZERO, ns, firstBatch: [] },
  });
  const bulkWriteReply = (nInserted: number) => ({
    ok: 1,
    nErrors: 0,
    nInserted,
    nMatched: 0,
    nModified: 0,
    nUpserted: 0,
    nDeleted: 0,
    cursor: { id: Long.ZERO, ns: "admin.$cmd.bulkWrite", firstBatch: [] },
  });

  it.each([
    ["db.missing.drop()", { ok: 1 }, "failed"],
    [
      "db.items2.drop()",
      { ok: 1, ns: "test.items2", nIndexesWas: 1 },
      "partial",
    ],
    ["db.runCommand({drop: 'missing'})", { ok: 1 }, "failed"],
    [
      "db.runCommand({createIndexes: 'items', indexes: [{key: {a: 1}, name: 'a_1'}]})",
      {
        ok: 1,
        numIndexesBefore: 2,
        numIndexesAfter: 2,
        note: "all indexes already exist",
      },
      "failed",
    ],
    [
      "db.runCommand({createIndexes: 'items', indexes: [{key: {a: 1}, name: 'a_1'}]})",
      { ok: 1, numIndexesBefore: 1, numIndexesAfter: 2 },
      "partial",
    ],
    [
      "db.runCommand({findAndModify: 'items', query: {_id: 9}, update: {$set: {a: 1}}})",
      { ok: 1, lastErrorObject: { n: 0, updatedExisting: false }, value: null },
      "failed",
    ],
    [
      "db.runCommand({findAndModify: 'items', query: {_id: 9}, update: {$set: {a: 1}}, upsert: true})",
      {
        ok: 1,
        lastErrorObject: { n: 1, updatedExisting: false, upserted: 9 },
        value: null,
      },
      "partial",
    ],
    [
      "db.runCommand({findAndModify: 'items', query: {_id: 9}, remove: true})",
      { ok: 1, lastErrorObject: { n: 1 }, value: { _id: 9 } },
      "partial",
    ],
    [
      "db.runCommand({findAndModify: 'items', query: {_id: 9}, update: {$set: {a: 1}}})",
      {
        ok: 1,
        lastErrorObject: { n: 1, updatedExisting: true },
        value: { _id: 9, a: 1 },
      },
      "unknown",
    ],
    [
      "db.adminCommand({bulkWrite: 1, ops: [{insert: 0, document: {_id: 2}}], nsInfo: [{ns: 'test.other'}]})",
      bulkWriteReply(0),
      "failed",
    ],
    [
      "db.adminCommand({bulkWrite: 1, ops: [{insert: 0, document: {_id: 2}}], nsInfo: [{ns: 'test.other'}]})",
      bulkWriteReply(1),
      "partial",
    ],
    [
      "db.items.updateOne({_id: 9}, {$set: {a: 1}})",
      { ok: 1, n: 0, nModified: 0 },
      "failed",
    ],
    [
      "db.items.createIndex({a: 1})",
      {
        ok: 1,
        numIndexesBefore: 2,
        numIndexesAfter: 2,
        note: "all indexes already exist",
      },
      "unknown",
    ],
    ["db.createCollection('other')", { ok: 1 }, "unknown"],
    [
      "db.items.aggregate([{$out: 'other'}])",
      emptyCursor("test.items"),
      "unknown",
    ],
    ["db.runCommand({collMod: 'items'})", { ok: 1 }, "unknown"],
  ])("%s then a rejected insert: %s → %s", async (first, reply, status) => {
    const fixture = await startMongoWireFixture((command) => {
      if (command.listCollections) return catalog;
      if (command.insert === "items") return duplicate;
      return reply;
    });
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test`,
    });
    try {
      await driver.connect();
      const result = await driver.query(
        `${first}; db.items.insertOne({_id: 1})`,
      );
      expect(result.error).toBeDefined();
      expect(result.writeReport?.status).toBe(status);
      expect(result.writeReport?.statements).toEqual([
        expect.objectContaining({ statement: 1, status: "applied" }),
        expect.objectContaining({ statement: 2, status: "failed" }),
      ]);
      if (status === "unknown") {
        expect(result.writeReport?.summary).toMatch(
          /Statement 1 completed, but MongoDB's reply does not say whether it changed anything\./,
        );
      }
    } finally {
      await driver.disconnect();
      await fixture.close();
    }
  });

  it.each([
    "db.items.aggregate([{$match: {n: {$lt: 5}}}, {$out: 'other'}])",
    "db.items.aggregate([{$merge: {into: 'other'}}])",
  ])("does not claim 0 rows affected for %s", async (statement) => {
    const fixture = await startMongoWireFixture((command) =>
      command.listCollections ? catalog : emptyCursor("test.items"),
    );
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test`,
    });
    try {
      await driver.connect();
      const result = await driver.query(statement);
      expect(result.error).toBeUndefined();
      expect(result.affectedRows).toBeUndefined();
      expect(result.affectedRowsUnknown).toBe(true);
    } finally {
      await driver.disconnect();
      await fixture.close();
    }
  });
});

describe("MongoDB Query Editor writes on a connection with w=0", () => {
  const catalog = {
    ok: 1,
    cursor: { id: Long.ZERO, ns: "test.$cmd.listCollections", firstBatch: [] },
  };

  it("uses the raw insert's write concern and reply instead of the URI default", async () => {
    const receive = vi.fn();
    const fixture = await startMongoWireFixture((command) => {
      if (command.listCollections) return catalog;
      if (command.insert === "items") receive(command);
      return command.writeConcern?.w === 0 ? { ok: 1 } : { ok: 1, n: 1 };
    });
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test?w=0`,
    });
    try {
      await driver.connect();
      const result = await driver.query(
        'db.runCommand({insert: "items", documents: [{a: 1}]})',
      );
      expect(receive).toHaveBeenCalledOnce();
      expect(receive.mock.calls[0][0]).not.toHaveProperty("writeConcern");
      expect(result).toMatchObject({
        columns: ["ok", "n"],
        rows: [{ __col_0: 1, __col_1: 1 }],
        rowCount: 1,
      });
      expect(result.writeReport).toBeUndefined();
      expect(result.affectedRowsUnknown).toBeUndefined();
      const unacknowledged = await driver.query(
        'db.runCommand({insert: "items", documents: [{a: 1}], writeConcern: {w: 0}})',
      );
      expect(unacknowledged).toMatchObject({
        affectedRowsUnknown: true,
        writeReport: { status: "unknown" },
      });
    } finally {
      await driver.disconnect();
      await fixture.close();
    }
  });

  it("retains a locally generated insertOne ID without claiming acknowledged writes", async () => {
    const fixture = await startMongoWireFixture((command) =>
      command.listCollections ? catalog : undefined,
    );
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test?w=0`,
    });
    try {
      await driver.connect();
      const result = await driver.query("db.items.insertOne({a: 1})");
      expect(result).toMatchObject({
        columns: ["acknowledged", "insertedId"],
        rows: [{ __col_0: false, __col_1: expect.any(String) }],
        rowCount: 1,
        affectedRowsUnknown: true,
        writeReport: { status: "unknown" },
      });
      expect(ObjectId.isValid(result.rows[0].__col_1 as string)).toBe(true);
      expect(result.affectedRows).toBeUndefined();
    } finally {
      await driver.disconnect();
      await fixture.close();
    }
  });
});

describe("MongoDB writes while the server cannot be reached", () => {
  it("are not executed only when no connection was available for them", async () => {
    let cut = false;
    const sent: string[] = [];
    const fixture = await startMongoWireFixture((command, socket) => {
      if (command.insert) sent.push("insert");
      if (cut) {
        socket.destroy();
        return undefined;
      }
      return {
        ok: 1,
        cursor: { id: Long.ZERO, ns: "test.items", firstBatch: [] },
      };
    });
    const driver = new MongoDBDriver({
      ...config,
      connectionUri: `mongodb://127.0.0.1:${fixture.port}/test?serverSelectionTimeoutMS=50`,
    });
    const failure = (operation: Promise<unknown>) =>
      operation.then(
        () => undefined,
        (error: unknown) => error,
      );
    const insertRow = () =>
      failure(
        driver.insertRow({
          database: "test",
          schema: "",
          table: "items",
          values: { _id: 1 },
        }),
      );
    const queries = [
      "db.items.insertOne({a: 1})",
      "db.items.insertMany([{a: 1}])",
      "db.items.insertOne({a: 1}); db.items.insertOne({a: 2})",
    ];
    await driver.connect();
    try {
      cut = true;
      expect(isMutationNotExecutedError(await insertRow())).toBe(false);
      expect(sent).toHaveLength(1);
      cut = false;
      await driver.disconnect();
      await driver.connect();
      cut = true;
      expect(isQueryNotSent(await failure(driver.query(queries[0])))).toBe(
        false,
      );
      expect(sent).toHaveLength(2);

      await fixture.close();
      sent.length = 0;
      // Notices that the server is gone.
      await failure(driver.query("db.items.find({})"));
      const refused = await insertRow();
      expect(isMutationNotExecutedError(refused)).toBe(true);
      expect(String(refused)).toMatch(/not sent\. There was no connection/);
      for (const query of queries)
        expect(isQueryNotSent(await failure(driver.query(query)))).toBe(true);

      const unsent = await failure(driver.query(queries[0]));
      expect(String(unsent)).toMatch(/not sent\. There was no connection/);
      expect(classifyConnectionLoss(unsent)).toEqual(
        classifyConnectionLoss((unsent as Error).cause),
      );

      const closing = insertRow();
      await driver.disconnect();
      expect(isMutationNotExecutedError(await closing)).toBe(true);
      expect(sent).toEqual([]);
    } finally {
      await driver.disconnect();
    }
  });
});
