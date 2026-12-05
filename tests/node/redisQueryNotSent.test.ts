import { describe, expect, it } from "vitest";
import {
  isQueryNotSent,
  isServerReportedQueryError,
} from "../../src/extension/dbDrivers/queryErrorOutcome";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

// A Redis script is split and tokenized before its first command is sent:
// an error there sent nothing, so the run's outcome is known and the Query
// Editor must not ask the user to check the database.
describe("Redis query errors raised before anything is sent", () => {
  const driver = new RedisDriver({
    id: "redis-not-sent",
    name: "Redis not sent",
    type: "redis",
    host: "127.0.0.1",
    port: 1,
  } as ConnectionConfig);

  it.each([
    ["an unterminated quote", 'GET "unterminated'],
    ["a lone surrogate escape", 'GET "\\uD800"'],
    ["a quote in a later statement", 'PING\nGET "unterminated'],
  ])("marks %s as not sent", async (_label, text) => {
    const error = await driver.query(text).then(
      () => undefined,
      (failure: unknown) => failure,
    );
    expect(error).toBeInstanceOf(Error);
    expect(isQueryNotSent(error)).toBe(true);
    expect(isServerReportedQueryError(error)).toBe(true);
  });
});
