import { type Document, Long, MongoServerError } from "mongodb";
import { describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import {
  queryNoEffectReason,
  reportedQueryErrorOf,
} from "../../src/extension/dbDrivers/queryOutcomeMarks";
import type { QueryResult } from "../../src/extension/dbDrivers/types";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

// A server error is proof that nothing took effect only for an operation
// MongoDB applies whole (one document, index or collection, or a $out, which
// replaces its target only at the end), or for one it refused before
// running. Anything else ($merge, insertMany, updateMany, raw commands) can
// have written documents before the error: MongoDB documents that $merge
// keeps the documents it wrote before a schema validation error. Without
// counts the outcome is unknown, not failed.

const validation = {
  ok: 0,
  code: 121,
  codeName: "DocumentValidationFailure",
  errmsg: "Document failed validation",
};
const unrecognizedStage = {
  ok: 0,
  code: 40324,
  errmsg: "Unrecognized pipeline stage name: '$mergee'",
};

async function run(
  statement: string,
  fail: (command: Document) => Document | undefined,
): Promise<{ result?: QueryResult; error?: unknown; sent: string[] }> {
  const sent: string[] = [];
  const server = await startMongoWireFixture((command) => {
    if (command.listCollections) {
      return {
        ok: 1,
        cursor: { id: Long.ZERO, ns: "db.$cmd", firstBatch: [] },
      };
    }
    const name = Object.keys(command)[0];
    sent.push(name);
    return (
      fail(command) ??
      (name === "ping"
        ? { ok: 1 }
        : name === "insert"
          ? { ok: 1, n: 1 }
          : { ok: 1, cursor: { id: Long.ZERO, ns: "db.c", firstBatch: [] } })
    );
  });
  const driver = new MongoDBDriver({
    id: "mongo-write-error-outcome",
    name: "MongoDB write error outcome",
    type: "mongodb",
    mongoConnectionMode: "uri",
    connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
  });
  try {
    await driver.connect();
    try {
      return { result: await driver.query(statement), sent };
    } catch (error) {
      return { error, sent };
    }
  } finally {
    await driver.disconnect().catch(() => undefined);
    await server.close();
  }
}

const onAggregate = (reply: Document) => (command: Document) =>
  command.aggregate ? reply : undefined;
const onFindAndModify = (reply: Document) => (command: Document) =>
  command.findAndModify ? reply : undefined;
const onInsert = (reply: Document) => (command: Document) =>
  command.insert ? reply : undefined;

describe("MongoDB write outcome after a server error without counts", () => {
  it.each([
    ["$merge", "db.c.aggregate([{$match: {}}, {$merge: {into: 'o'}}])"],
    [
      "a raw aggregate with $merge",
      "db.runCommand({aggregate: 'c', pipeline: [{$merge: {into: 'o'}}], cursor: {}})",
    ],
    [
      "$out after a $merge in a $lookup pipeline",
      "db.c.aggregate([{$lookup: {from: 'x', pipeline: [{$merge: {into: 'm'}}], as: 'j'}}, {$out: 'o'}])",
    ],
  ])("reports %s stopped by a validation error as unknown", async (_label, statement) => {
    const { result, error } = await run(statement, onAggregate(validation));
    expect(error).toBeUndefined();
    expect(result?.writeReport).toMatchObject({ status: "unknown" });
    expect(result?.writeReport?.summary).toMatch(/before the error.*stay/);
    expect(result?.serverReportedError).toBe(true);
    expect(result?.affectedRows).toBeUndefined();
    expect(result?.affectedRowsUnknown).toBe(true);
    // The server's own error stays with the result, for MCP to show.
    const reported = reportedQueryErrorOf(result as object);
    expect(reported).toBeInstanceOf(MongoServerError);
    expect(Number((reported as MongoServerError).code)).toBe(121);
    expect(result?.error).toBe("The server reported an error (code 121).");
  });

  // MongoDB writes $out to a temporary collection and renames it over the
  // target at the end: after an error the target is as it was (checked live
  // in mongodbMergeValidationLive.test.ts).
  it.each([
    ["$out", "db.c.aggregate([{$match: {}}, {$out: 'o'}])"],
    [
      "$out to another database",
      "db.c.aggregate([{$out: {db: 'other', coll: 'o'}}])",
    ],
    [
      "a raw aggregate with $out",
      "db.runCommand({aggregate: 'c', pipeline: [{$out: 'o'}], cursor: {}})",
    ],
  ])("says nothing took effect for %s stopped by a server error", async (_label, statement) => {
    const { result, error } = await run(statement, onAggregate(validation));
    expect(result).toBeUndefined();
    expect(queryNoEffectReason(error)).toMatch(/temporary collection/);
  });

  it("leaves a $out with a write concern error unknown: the rename may have happened", async () => {
    const { result, error } = await run(
      "db.c.aggregate([{$out: 'o'}])",
      onAggregate({
        ok: 1,
        cursor: { id: Long.ZERO, ns: "db.c", firstBatch: [] },
        writeConcernError: {
          code: 64,
          errmsg: "waiting for replication timed out",
        },
      }),
    );
    if (error !== undefined) {
      expect(queryNoEffectReason(error)).toBeUndefined();
    } else {
      expect(result?.writeReport?.status).not.toBe("failed");
    }
  });

  it("reports a script's $out stopped by a server error as failed", async () => {
    const { result } = await run(
      "db.runCommand({ping: 1}); db.c.aggregate([{$out: 'o'}])",
      onAggregate(validation),
    );
    expect(result?.writeReport).toMatchObject({
      status: "failed",
      statements: [{ statement: 2, status: "failed" }],
    });
  });

  it("reports an insertMany whose command the server refused part-way as unknown", async () => {
    const { result, error } = await run(
      "db.c.insertMany([{_id: 1}, {_id: 2}])",
      onInsert(validation),
    );
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("still says nothing took effect for a $merge refused before it ran", async () => {
    const { result, error } = await run(
      "db.c.aggregate([{$merge: {into: 'o'}}])",
      onAggregate(unrecognizedStage),
    );
    expect(result).toBeUndefined();
    expect(queryNoEffectReason(error)).toMatch(/refused the request/);
  });

  it.each([
    [
      "insertOne",
      "db.c.insertOne({_id: 1})",
      onInsert({
        ...validation,
        ok: 1,
        n: 0,
        writeErrors: [
          { index: 0, code: 121, errmsg: "Document failed validation" },
        ],
      }),
    ],
    [
      "a raw findAndModify",
      "db.runCommand({findAndModify: 'c', query: {_id: 1}, update: {$set: {a: 1}}})",
      onFindAndModify(validation),
    ],
  ])("still says nothing took effect for %s, which changes one document", async (_label, statement, fail) => {
    const { result, error } = await run(statement, fail);
    expect(result).toBeUndefined();
    expect(queryNoEffectReason(error)).toMatch(/single document/);
  });

  it("reports a script's $merge stopped by a validation error as unknown, not failed", async () => {
    const { result, error, sent } = await run(
      "db.runCommand({ping: 1}); db.c.aggregate([{$merge: {into: 'o'}}]); db.c.insertOne({_id: 9})",
      onAggregate(validation),
    );
    expect(error).toBeUndefined();
    expect(sent).toEqual(["ping", "aggregate"]);
    expect(result?.writeReport).toMatchObject({
      status: "unknown",
      statements: [{ statement: 2, status: "unknown" }],
    });
    expect(result?.failedStatement).toEqual({ number: 2, of: 3 });
    expect(result?.serverReportedError).toBe(true);
    expect(reportedQueryErrorOf(result as object)).toBeInstanceOf(
      MongoServerError,
    );
  });

  it("reports a script's rejected findAndModify as failed: it changes one document", async () => {
    const { result } = await run(
      "db.runCommand({ping: 1}); db.runCommand({findAndModify: 'c', query: {_id: 1}, update: {$set: {a: 1}}})",
      onFindAndModify(validation),
    );
    expect(result?.writeReport).toMatchObject({
      status: "failed",
      statements: [{ statement: 2, status: "failed" }],
    });
  });

  it("reports a script's $merge refused before it ran as failed", async () => {
    const { result } = await run(
      "db.runCommand({ping: 1}); db.c.aggregate([{$merge: {into: 'o'}}])",
      onAggregate(unrecognizedStage),
    );
    expect(result?.writeReport).toMatchObject({
      status: "failed",
      statements: [{ statement: 2, status: "failed" }],
    });
  });
});
