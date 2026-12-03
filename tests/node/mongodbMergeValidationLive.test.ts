import { randomUUID } from "node:crypto";
import { MongoClient } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../src/extension/connectionManagerModels";
import { setMcpWriteConfirmation } from "../../src/extension/mcp/mcpWriteConfirmation";
import { type McpStack, startMcpStack } from "../db/shared/mcpStack";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

/**
 * A $merge into a collection with a validator, of valid and invalid
 * documents, against the compose server (RAPIDB_LIVE_NOSQL=1). MongoDB keeps
 * the valid documents it wrote before the validation error, and its error
 * has no counts: execute_write says the outcome is unknown, not failed.
 * A $out stopped the same way leaves its target as it was, and no temporary
 * collection behind: there the outcome is failed, nothing taking effect.
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `rapidb_merge_${randomUUID().replaceAll("-", "")}`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;
const connection: StoredConnectionConfig = {
  id: "live-mongodb-merge-validation",
  name: "Live MongoDB $merge validation",
  type: "mongodb",
  connectionUri: uri,
  database,
  directConnection: true,
  mcpAccess: "readWrite",
};

describe.runIf(LIVE)("MongoDB $merge stopped by validation (live)", () => {
  let native: MongoClient;
  let stack: McpStack;
  const target = () => native.db(database).collection("validated");

  beforeAll(async () => {
    native = new MongoClient(uri);
    await native.connect();
    const db = native.db(database);
    await db.createCollection("validated", {
      validator: { $jsonSchema: { required: ["ok"] } },
      validationAction: "error",
    });
    // Only _id 3 fails validation. MongoDB 7.0 writes the others despite it
    // ($merge writes its batches unordered).
    await db
      .collection<{ _id: number; ok?: number }>("source")
      .insertMany(
        [1, 2, 3, 4, 5].map((n) => (n === 3 ? { _id: n } : { _id: n, ok: 1 })),
      );
    stack = await startMcpStack([connection]);
    setMcpWriteConfirmation(async () => true);
  });

  afterAll(async () => {
    setMcpWriteConfirmation(undefined);
    await stack?.dispose();
    await native
      ?.db(database)
      .dropDatabase()
      .catch(() => undefined);
    await native?.close().catch(() => undefined);
  });

  const write = (statement: string) =>
    stack.call("execute_write", {
      connectionId: connection.id,
      statement,
      reason: "$merge validation outcome",
    });

  it.each([
    ["alone", ""],
    ["after a ping in a script", "db.runCommand({ping: 1}); "],
  ])("reports a $merge that kept documents before the error as unknown, %s", async (_label, prefix) => {
    await target().deleteMany({});
    const reply = await write(
      `${prefix}db.source.aggregate([{$sort: {_id: 1}}, {$merge: {into: "validated"}}])`,
    );
    expect(reply.isError).toBe(true);
    expect(reply.data).toMatchObject({
      outcome: "unknown",
      databaseError: expect.stringMatching(/Document failed validation/),
    });
    // What the server kept: valid documents, though the reply had no count.
    const kept = (await target().find().toArray()).map(({ _id }) => _id);
    console.info(`$merge kept ${JSON.stringify(kept)}`);
    expect(kept).toEqual(expect.arrayContaining([1, 2]));
    expect(kept).not.toContain(3);
  });

  // $out writes a temporary collection and renames it over the target at
  // the end: a validation or runtime error leaves the target as it was.
  it.each([
    ["a validation error", "", "validated", /Document failed validation/],
    [
      "a runtime error part-way, after a ping in a script",
      "db.runCommand({ping: 1}); ",
      "plain",
      /divide by zero/,
    ],
  ])("reports a $out stopped by %s as failed, nothing taking effect", async (_label, prefix, into, message) => {
    const db = native.db(database);
    await target().deleteMany({});
    await target().insertOne({ _id: "before" as never, ok: 1 });
    await db.collection("plain").deleteMany({});
    await db.collection("plain").insertOne({ _id: "before" as never });
    const pipeline =
      into === "validated"
        ? `[{$sort: {_id: 1}}, {$out: "validated"}]`
        : `[{$sort: {_id: 1}}, {$project: {v: {$divide: [1, {$subtract: ["$_id", 4]}]}}}, {$out: "plain"}]`;
    const reply = await write(`${prefix}db.source.aggregate(${pipeline})`);
    expect(reply.isError).toBe(true);
    expect(reply.data.outcome).toBe("failed");
    expect(
      String(prefix ? reply.data.databaseError : reply.data.error),
    ).toMatch(message);
    if (!prefix) {
      expect(reply.data.note).toMatch(
        /^The database reported this error\. Nothing took effect: MongoDB writes \$out to a temporary collection/,
      );
    }
    expect(
      (await db.collection(into).find().toArray()).map(({ _id }) => _id),
    ).toEqual(["before"]);
    const names = (await db.listCollections({}, { nameOnly: true }).toArray())
      .map(({ name }) => name)
      .sort();
    expect(names).toEqual(["plain", "source", "validated"]);
  });
});
