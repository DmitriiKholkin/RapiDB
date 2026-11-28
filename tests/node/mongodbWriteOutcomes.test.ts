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
  ])("reports an unknown outcome and only confirmed counts for %s", async (_label, cause) => {
    const result = { insertedCount: 1 } as BulkWriteResult;
    const error = new MongoBulkWriteError(cause, result);
    const insertMany = vi.fn().mockRejectedValue(error);
    const deleteMany = vi.fn().mockResolvedValue({ deletedCount: 2 });
    const driver = new MongoDBDriver(config);
    Object.assign(driver, {
      connected: true,
      client: {
        db: () => ({ collection: () => ({ insertMany, deleteMany }) }),
      },
    });

    const insert = "db.items.insertMany([{a: 1}, {a: 2}])";
    for (const query of [
      insert,
      `${insert}; db.items.deleteMany({later: true})`,
      `db.items.deleteMany({before: true}); ${insert}; db.items.deleteMany({later: true})`,
    ]) {
      const response = await driver
        .query(query)
        .catch((error: unknown) => error);
      expect.soft(response).toMatchObject({
        error: expect.stringContaining("could not confirm"),
        affectedRowsUnknown: true,
        writeReport: {
          status: "unknown",
          counts: { confirmedInsertedCount: 1 },
          summary: expect.stringContaining("could not confirm"),
        },
      });
      expect.soft(response).not.toHaveProperty("serverReportedError", true);
      expect
        .soft(response)
        .not.toHaveProperty("affectedRows", expect.any(Number));
    }
    expect(deleteMany).toHaveBeenCalledExactlyOnceWith({ before: true });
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
      confirmed: 999,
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
      // Against this wire fixture, the SDK puts 999 documents in batch one.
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
          status: "unknown",
          counts: { confirmedInsertedCount: confirmed },
        },
      });
      expect(result).not.toHaveProperty("affectedRows", expect.any(Number));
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
