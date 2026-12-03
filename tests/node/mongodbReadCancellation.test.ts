import type { Socket } from "node:net";
import { type Document, Long, MongoNetworkError } from "mongodb";
import { describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { reportedQueryErrorOf } from "../../src/extension/dbDrivers/queryOutcomeMarks";
import { colKey } from "../../src/extension/dbDrivers/types";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

async function withFixture(
  respond: (command: Document, socket: Socket) => Document | undefined,
  run: (driver: MongoDBDriver) => Promise<void>,
) {
  const server = await startMongoWireFixture((command, socket) => {
    if (command.listCollections) {
      return {
        ok: 1,
        cursor: { id: Long.ZERO, ns: "db.$cmd", firstBatch: [] },
      };
    }
    return respond(command, socket);
  });
  const driver = new MongoDBDriver({
    id: "mongo-read-cancellation",
    name: "MongoDB read cancellation",
    type: "mongodb",
    mongoConnectionMode: "uri",
    connectionUri: `mongodb://127.0.0.1:${server.port}/db?directConnection=true`,
  });
  try {
    await driver.connect();
    await run(driver);
  } finally {
    await driver.disconnect().catch(() => undefined);
    await server.close();
  }
}

describe("MongoDB cursor read commands on cancellation", () => {
  it.each([
    "db.runCommand({find:'c'})",
    "db.runCommand({aggregate:'c',pipeline:[{$match:{}}],cursor:{}})",
  ])("abort the command on the wire: %s", async (query) => {
    let sent: Socket | undefined;
    await withFixture(
      (command, socket) => {
        if (command.find === "c" || command.aggregate === "c") {
          sent = socket;
          return undefined; // The command runs on and on.
        }
        return { ok: 1 };
      },
      async (driver) => {
        const cancel = new AbortController();
        const pending = driver.query(query, undefined, {
          readOnly: true,
          signal: cancel.signal,
        });
        await expect.poll(() => sent).toBeDefined();
        const closed = new Promise<string>((resolve) => {
          if (sent?.destroyed) resolve("closed");
          else sent?.once("close", () => resolve("closed"));
          setTimeout(() => resolve("still open"), 3_000);
        });
        cancel.abort(new DOMException("Cancelled.", "AbortError"));
        await expect(pending).rejects.toMatchObject({ name: "AbortError" });
        // The SDK gives up the command's connection, as for any other
        // cancelled command, instead of waiting for its reply.
        expect(await closed).toBe("closed");
      },
    );
  }, 10_000);
});

describe("MongoDB read scripts that fail after a completed read", () => {
  it("keep the earlier result set when the connection is lost", async () => {
    await withFixture(
      (command, socket) => {
        if (command.ping) return { ok: 1 };
        if (command.buildInfo) {
          socket.destroy();
          return undefined;
        }
        return { ok: 0, errmsg: "Unexpected command" };
      },
      async (driver) => {
        const result = await driver.query(
          "db.runCommand({ping:1}); db.runCommand({buildInfo:1})",
          undefined,
          { readOnly: true },
        );
        expect(result.failedStatement).toEqual({ number: 2, of: 2 });
        expect(result.error).toMatch(/MongoDB statement 2 of 2 failed/);
        expect(result.serverReportedError).toBeUndefined();
        expect(result.statementRows).toEqual([1]);
        expect(result.rows).toHaveLength(1);
        expect(result.rows[0]?.[colKey(result.columns.indexOf("ok"))]).toBe(1);
        // The native error stays with the result, for MCP to withhold its
        // text.
        expect(reportedQueryErrorOf(result)).toBeInstanceOf(MongoNetworkError);
      },
    );
  }, 10_000);

  it("still end with the cancellation when the caller cancels", async () => {
    const cancel = new AbortController();
    await withFixture(
      (command) => {
        if (command.ping) return { ok: 1 };
        if (command.buildInfo) {
          cancel.abort(new DOMException("Cancelled.", "AbortError"));
          return undefined;
        }
        return { ok: 0, errmsg: "Unexpected command" };
      },
      async (driver) => {
        await expect(
          driver.query(
            "db.runCommand({ping:1}); db.runCommand({buildInfo:1})",
            undefined,
            { readOnly: true, signal: cancel.signal },
          ),
        ).rejects.toMatchObject({ name: "AbortError" });
      },
    );
  }, 10_000);
});
