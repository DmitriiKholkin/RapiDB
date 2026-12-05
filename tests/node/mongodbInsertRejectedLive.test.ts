import { randomUUID } from "node:crypto";
import { MongoClient } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

/**
 * A grid insert MongoDB rejects (a duplicate _id: E11000) wrote nothing: a
 * single-document insert is atomic. Its outcome is known, so the draft stays
 * re-appliable instead of "outcome unknown". Live server of the compose
 * stack (RAPIDB_LIVE_NOSQL=1), in a database of this run's own.
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `ins_rej_${randomUUID().replaceAll("-", "")}`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;

liveDescribe("MongoDB insert the server rejected", () => {
  let client: MongoClient;
  const driver = new MongoDBDriver({
    id: "live-mongodb-insert-rejected",
    name: "Live MongoDB insert rejected",
    type: "mongodb",
    connectionUri: uri,
    database,
    directConnection: true,
  } as ConnectionConfig);

  beforeAll(async () => {
    client = await MongoClient.connect(uri);
    await client
      .db(database)
      .collection("items")
      .insertOne({ _id: "a" } as never);
    await driver.connect();
  });

  afterAll(async () => {
    await driver.disconnect().catch(() => undefined);
    await client
      ?.db(database)
      .dropDatabase()
      .catch(() => undefined);
    await client?.close();
  });

  it("reports a duplicate _id as not executed", async () => {
    const error = await driver
      .insertRow({
        database,
        schema: "",
        table: "items",
        values: { _id: "a", n: 1 },
      } as never)
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );
    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).toMatch(/E11000/);
    expect(isMutationNotExecutedError(error)).toBe(true);
    expect(await client.db(database).collection("items").countDocuments()).toBe(
      1,
    );
  });
});
