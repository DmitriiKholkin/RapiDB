import { randomUUID } from "node:crypto";
import { MongoClient } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";

/**
 * createCollection, createView and createIndex against the MongoDB server of
 * the compose stack (RAPIDB_LIVE_NOSQL=1), in a database of this run's own:
 * each sends the one command the write review shows (see
 * mongodbSdkCommandFidelity.test.ts for the BSON sent).
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `rapidb_sdk_cmd_${randomUUID().replaceAll("-", "")}`;
const other = `${database}_other`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;

liveDescribe("MongoDB helpers send the command reviewed (live)", () => {
  let native: MongoClient;
  let driver: MongoDBDriver;
  const collections = async (name: string) =>
    native.db(name).listCollections().toArray();

  beforeAll(async () => {
    native = new MongoClient(uri);
    await native.connect();
    driver = new MongoDBDriver({
      id: database,
      name: "MongoDB SDK command fidelity",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: uri,
      database,
    });
    await driver.connect();
  });

  afterAll(async () => {
    await driver?.disconnect().catch(() => undefined);
    for (const name of [database, other]) {
      await native
        ?.db(name)
        .dropDatabase()
        .catch(() => undefined);
    }
    await native?.close();
  });

  it("creates a collection and a view with their options as written", async () => {
    await driver.query(
      'db.createCollection("capped", {capped: true, size: 4096}); ' +
        'db.createCollection("ts", {timeseries: {timeField: "t"}}); ' +
        'db.createView("v", "capped", [{$match: {a: 1}}])',
    );
    const byName = Object.fromEntries(
      (await collections(database)).map((entry) => [entry.name, entry]),
    );
    expect(
      (byName.capped as { options?: Record<string, unknown> } | undefined)
        ?.options,
    ).toMatchObject({ capped: true, size: 4096 });
    expect(byName.ts?.type).toBe("timeseries");
    expect(byName.v).toMatchObject({
      type: "view",
      options: { viewOn: "capped", pipeline: [{ $match: { a: 1 } }] },
    });
  });

  it("sends a driver setting as a command field, which the server refuses", async () => {
    await expect(
      driver.query(
        `db.createCollection("routed", {dbName: ${JSON.stringify(other)}})`,
      ),
    ).rejects.toThrow(/dbName/);
    expect(await collections(other)).toEqual([]);
    expect(
      (await collections(database)).some((entry) => entry.name === "routed"),
    ).toBe(false);
  });

  it("refuses $db and the create option before sending anything", async () => {
    await expect(
      driver.query(
        `db.runCommand({create: "elsewhere", $db: ${JSON.stringify(other)}})`,
      ),
    ).rejects.toThrow(/\$db/);
    await expect(
      driver.query('db.createCollection("reviewed", {create: "sent"})'),
    ).rejects.toThrow(/"create"/);
    await expect(
      driver.query(
        'db.createCollection("enc", {encryptedFields: {fields: []}})',
      ),
    ).rejects.toThrow(/encryptedFields/);
    const names = (await collections(database)).map((entry) => entry.name);
    expect(names).not.toEqual(
      expect.arrayContaining([expect.stringMatching(/elsewhere|sent|enc/)]),
    );
    expect(await collections(other)).toEqual([]);
  });

  it("creates an index with the options it sends as written", async () => {
    await driver.query(
      'db.items.createIndex({a: 1}, {name: "a_unique", unique: true, partialFilterExpression: {a: {$exists: true}}})',
    );
    const index = (await native.db(database).collection("items").indexes())
      .filter((entry) => entry.name === "a_unique")
      .at(0);
    expect(index).toMatchObject({
      key: { a: 1 },
      unique: true,
      partialFilterExpression: { a: { $exists: true } },
    });
  });

  it("sends a statement's own maxTimeMS under a query deadline, and the server enforces it", async () => {
    await native.db(database).collection("slow").insertOne({ a: 1 });
    const deadline = () => ({ deadline: Date.now() + 30_000 });
    for (const statement of [
      'db.slow.find({$where: "sleep(500) || true"}, {}, {maxTimeMS: 50})',
      'db.runCommand({find: "slow", filter: {$where: "sleep(500) || true"}, maxTimeMS: 50})',
    ]) {
      const error = await driver.query(statement, undefined, deadline()).then(
        () => undefined,
        (failure: unknown) => failure,
      );
      // The server's MaxTimeMSExpired (which the driver wraps in its timeout
      // error): the server had 50 ms, not the time left of the deadline.
      const serverError =
        (error as { cause?: unknown } | undefined)?.cause ?? error;
      expect(serverError, statement).toMatchObject({
        codeName: "MaxTimeMSExpired",
      });
    }
    const created = await driver.query(
      'db.createCollection("timed", {maxTimeMS: 5000})',
      undefined,
      deadline(),
    );
    expect(created.error).toBeUndefined();
    expect(
      (await collections(database)).some((entry) => entry.name === "timed"),
    ).toBe(true);
  });

  it("refuses a createIndex commitQuorum of null before sending anything", async () => {
    await expect(
      driver.query("db.quorum.createIndex({a: 1}, {commitQuorum: null})"),
    ).rejects.toThrow(/commitQuorum of null/);
    expect(
      (await collections(database)).some((entry) => entry.name === "quorum"),
    ).toBe(false);
  });
});
