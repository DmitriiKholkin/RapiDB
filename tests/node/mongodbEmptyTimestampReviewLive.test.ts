import { randomUUID } from "node:crypto";
import { type Document, MongoClient, Timestamp } from "mongodb";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  type McpWriteConfirmationRequest,
  setMcpWriteConfirmation,
} from "../../src/extension/mcp/mcpWriteConfirmation";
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
 * The write review of a MongoDB statement against what the server of the
 * compose stack stores for Timestamp(0, 0) (RAPIDB_LIVE_NOSQL=1): it shows
 * the server's timestamp exactly where the server sets one.
 */
const LIVE = process.env.RAPIDB_LIVE_NOSQL === "1";
const liveDescribe = LIVE ? describe : describe.skip;
vi.setConfig({ testTimeout: 60_000, hookTimeout: 120_000 });

const database = `rapidb_empty_ts_${randomUUID().replaceAll("-", "")}`;
const uri = `mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/${database}?authSource=admin&directConnection=true`;
const connection: StoredConnectionConfig = {
  id: "live-mongodb-empty-ts",
  name: "Live MongoDB empty timestamps",
  type: "mongodb",
  connectionUri: uri,
  database,
  directConnection: true,
  mcpAccess: "readWrite",
};

const SERVER = "<server timestamp at execution>";
const UNCERTAIN =
  "<Timestamp(0, 0) or server timestamp, depending on stage and server>";
const LITERAL = '{"$timestamp":{"t":0,"i":0}}';
const Z = "Timestamp(0,0)";

// What the review shows for the field t: the first one in the operation.
function shownForT(item: string): string | undefined {
  for (const shown of [SERVER, UNCERTAIN, LITERAL]) {
    if (item.includes(`"t":${shown}`)) return shown;
  }
  return undefined;
}

const isEmpty = (value: unknown) =>
  value instanceof Timestamp && value.t === 0 && value.i === 0;

liveDescribe("MongoDB write review of empty timestamps (live)", () => {
  let native: MongoClient;
  let stack: McpStack;
  let major = 0;
  const asked: McpWriteConfirmationRequest[] = [];

  beforeAll(async () => {
    native = new MongoClient(uri);
    await native.connect();
    const info = await native.db("admin").command({ buildInfo: 1 });
    major = Number(String(info.version).split(".")[0]);
    console.info(`MongoDB server ${info.version}`);
    await native
      .db(database)
      .collection("c")
      .insertMany(
        ["upd_repl", "upd_repl_bypass", "fam_repl", "helper_set"].map(
          (tag) => ({ tag }),
        ),
      );
    stack = await startMcpStack([connection]);
    setMcpWriteConfirmation(async (request) => {
      asked.push(request);
      return true;
    });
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

  async function write(statement: string): Promise<{
    item: string;
    reply: Awaited<ReturnType<McpStack["call"]>>;
  }> {
    asked.length = 0;
    const reply = await stack.call("execute_write", {
      connectionId: connection.id,
      statement,
      reason: "empty timestamp review",
    });
    expect(asked).toHaveLength(1);
    const items = asked[0]?.operations?.items ?? [];
    expect(items).toHaveLength(1);
    return { item: items[0] as string, reply };
  }

  async function stored(collection: string, tag: string): Promise<Document> {
    const document = await native
      .db(database)
      .collection(collection)
      .findOne({ tag });
    expect(document, tag).not.toBeNull();
    return document as Document;
  }

  it.each([
    ["insertOne", `db.c.insertOne({tag:'insertOne',t:${Z}})`],
    ["insertMany", `db.c.insertMany([{tag:'insertMany',t:${Z}}])`],
    [
      "raw_insert",
      `db.runCommand({insert:'c',documents:[{tag:'raw_insert',t:${Z}}]})`,
    ],
    [
      "raw_insert_bypass",
      `db.runCommand({insert:'c',documents:[{tag:'raw_insert_bypass',t:${Z}}],bypassEmptyTsReplacement:true})`,
    ],
    [
      "raw_insert_nobypass",
      `db.runCommand({insert:'c',documents:[{tag:'raw_insert_nobypass',t:${Z}}],bypassEmptyTsReplacement:false})`,
    ],
    [
      "upd_repl",
      `db.runCommand({update:'c',updates:[{q:{tag:'upd_repl'},u:{tag:'upd_repl',t:${Z}}}]})`,
    ],
    [
      "upd_repl_bypass",
      `db.runCommand({update:'c',updates:[{q:{tag:'upd_repl_bypass'},u:{tag:'upd_repl_bypass',t:${Z}}}],bypassEmptyTsReplacement:true})`,
    ],
    [
      "upd_repl_upsert",
      `db.runCommand({update:'c',updates:[{q:{tag:'upd_repl_upsert'},u:{tag:'upd_repl_upsert',t:${Z}},upsert:true}]})`,
    ],
    [
      "upd_set_upsert",
      `db.runCommand({update:'c',updates:[{q:{tag:'upd_set_upsert'},u:{$set:{t:${Z}}},upsert:true}]})`,
    ],
    [
      "upd_pipeline_upsert",
      `db.runCommand({update:'c',updates:[{q:{tag:'upd_pipeline_upsert'},u:[{$replaceWith:{tag:'upd_pipeline_upsert',t:${Z}}}],upsert:true}]})`,
    ],
    [
      "fam_repl",
      `db.runCommand({findAndModify:'c',query:{tag:'fam_repl'},update:{tag:'fam_repl',t:${Z}}})`,
    ],
    [
      "fam_repl_upsert_bypass",
      `db.runCommand({findAndModify:'c',query:{tag:'fam_repl_upsert_bypass'},update:{tag:'fam_repl_upsert_bypass',t:${Z}},upsert:true,bypassEmptyTsReplacement:true})`,
    ],
    [
      "fam_set_upsert",
      `db.runCommand({findandmodify:'c',query:{tag:'fam_set_upsert'},update:{$set:{t:${Z}}},upsert:true})`,
    ],
    ["helper_set", `db.c.updateOne({tag:'helper_set'},{$set:{t:${Z}}})`],
  ])("shows what the server stores: %s", async (tag, statement) => {
    const { item, reply } = await write(statement);
    expect(reply.isError, reply.text).toBe(false);
    const document = await stored("c", tag);
    expect(shownForT(item), item).toBe(isEmpty(document.t) ? LITERAL : SERVER);
  });

  it("shows _id and nested empty timestamps of an insert as stored", async () => {
    const { item, reply } = await write(
      `db.c.insertOne({_id:${Z},tag:'nested',t:${Z},n:{t:${Z}},a:[${Z}]})`,
    );
    expect(reply.isError, reply.text).toBe(false);
    const document = await stored("c", "nested");
    expect(isEmpty(document._id)).toBe(true);
    expect(isEmpty(document.n.t)).toBe(true);
    expect(isEmpty(document.a[0])).toBe(true);
    expect(isEmpty(document.t)).toBe(false);
    expect(item).toContain(`"_id":${LITERAL}`);
    expect(item).toContain(`"n":{"t":${LITERAL}}`);
    expect(item).toContain(`"a":[${LITERAL}]`);
    expect(item).toContain(`"t":${SERVER}`);
  });

  it("shows bulkWrite inserts and replacements as MongoDB 8 stores them", async () => {
    const { item, reply } = await write(
      `db.adminCommand({bulkWrite:1,ops:[{insert:0,document:{tag:'bulk_insert',t:${Z}}},{update:0,filter:{tag:'bulk_repl'},updateMods:{tag:'bulk_repl',t:${Z}},upsert:true}],nsInfo:[{ns:'${database}.c'}]})`,
    );
    expect(item).toContain(`"document":{"tag":"bulk_insert","t":${SERVER}}`);
    expect(item).toContain(`"updateMods":{"tag":"bulk_repl","t":${SERVER}}`);
    if (major < 8) {
      // Before MongoDB 8 the server refuses the command: nothing is stored.
      expect(reply.isError).toBe(true);
      expect(
        await native
          .db(database)
          .collection("c")
          .countDocuments({
            tag: { $in: ["bulk_insert", "bulk_repl"] },
          }),
      ).toBe(0);
      return;
    }
    expect(reply.isError, reply.text).toBe(false);
    expect(isEmpty((await stored("c", "bulk_insert")).t)).toBe(false);
    expect(isEmpty((await stored("c", "bulk_repl")).t)).toBe(false);
  });

  it("shows an empty timestamp a $out pipeline writes as uncertain", async () => {
    const { item, reply } = await write(
      `db.c.aggregate([{$match:{tag:'insertOne'}},{$project:{_id:0,tag:'out',t:${Z}}},{$out:'o'}])`,
    );
    expect(reply.isError, reply.text).toBe(false);
    expect(item).toContain(`"t":${UNCERTAIN}`);
    // Stored either way; MongoDB 7 sets it.
    expect((await stored("o", "out")).t).toBeInstanceOf(Timestamp);
  });
});
