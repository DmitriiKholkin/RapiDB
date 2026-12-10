import { type Document, Long } from "mongodb";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { colKey } from "../../src/extension/dbDrivers/types";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

describe("MongoDB index metadata and read commands (findings 5 and 8)", () => {
  let server: Awaited<ReturnType<typeof startMongoWireFixture>>;
  let driver: MongoDBDriver;
  const commands: Document[] = [];
  const batch = (
    command: Document,
    firstBatch: Document[],
    id = Long.ZERO,
  ) => ({
    ok: 1,
    cursor: {
      id,
      ns: `${command.$db}.${command.find ?? command.aggregate ?? command.listIndexes ?? "$cmd"}`,
      firstBatch,
    },
  });

  beforeAll(async () => {
    server = await startMongoWireFixture((command) => {
      commands.push(command);
      if (command.listCollections) return batch(command, []);
      if (command.listIndexes) {
        return batch(command, [
          { v: 2, key: { _id: 1 }, name: "_id_" },
          {
            v: 2,
            key: { expires: 1 },
            name: "partial_ttl",
            expireAfterSeconds: 3600,
            sparse: true,
            collation: { locale: "en", strength: 2 },
            partialFilterExpression: {
              active: true,
              lng: { $gte: Long.fromString("9007199254740993") },
            },
          },
        ]);
      }
      if (command.ping) return { ok: 1 };
      if (command.find === "c") {
        return batch(command, [{ _id: 1, key: "a" }], Long.fromNumber(77));
      }
      if (command.killCursors) return { ok: 1, cursorsKilled: [77] };
      return { ok: 0, errmsg: "Unexpected command in MongoDB test fixture" };
    });
    driver = new MongoDBDriver({
      id: "mongo-final-qa",
      name: "MongoDB final QA",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
    });
    await driver.connect();
  });

  afterAll(async () => {
    try {
      await driver?.disconnect();
    } finally {
      await server?.close();
    }
  });

  it("runs a read command on a read-only query and closes a cursor it leaves open", async () => {
    const ping = await driver.query("db.runCommand({ping:1})", undefined, {
      readOnly: true,
    });
    expect(ping.error).toBeUndefined();
    expect(ping.rows[0]?.[colKey(ping.columns.indexOf("ok"))]).toBe(1);
    commands.length = 0;
    const found = await driver.query(
      "db.runCommand({find:'c',filter:{key:'a'}})",
      undefined,
      { readOnly: true },
    );
    expect(found.error).toBeUndefined();
    expect(commands.map((command) => Object.keys(command)[0])).toEqual([
      "find",
      "killCursors",
    ]);
    expect(commands[1]).toMatchObject({ killCursors: "c" });
    expect(commands[1].lsid).toEqual(commands[0].lsid);
    expect(found.rows).toHaveLength(1);
    expect(found.columns).toEqual(["ok", "cursor"]);
  });
});
