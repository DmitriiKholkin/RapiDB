import { describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import {
  isQueryNotSent,
  isServerReportedQueryError,
} from "../../src/extension/dbDrivers/queryErrorOutcome";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

// MongoDB scripts are parsed and checked before the first request: an error
// there sent nothing, so the run's outcome is known and the Query Editor
// must not ask the user to check the database.
describe("MongoDB query errors raised before anything is sent", () => {
  const driver = new MongoDBDriver({
    id: "mongo-not-sent",
    name: "Mongo not sent",
    type: "mongodb",
    host: "127.0.0.1",
    port: 1,
    database: "db",
  } as ConnectionConfig);

  it.each([
    ["a syntax error", "db.items.find({name: })", {}],
    ["a negative limit", "db.items.find({}).limit(-1)", {}],
    ["an invalid NumberLong", 'db.items.insertOne({n: NumberLong("abc")})', {}],
    [
      "a write on a read-only run",
      "db.items.deleteMany({})",
      { readOnly: true },
    ],
  ] as const)("marks %s as not sent", async (_label, text, options) => {
    const error = await driver.query(text, undefined, options).then(
      () => undefined,
      (failure: unknown) => failure,
    );
    expect(error).toBeInstanceOf(Error);
    expect(isQueryNotSent(error)).toBe(true);
    expect(isServerReportedQueryError(error)).toBe(true);
  });
});
