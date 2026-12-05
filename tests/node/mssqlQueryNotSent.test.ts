import { describe, expect, it } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import {
  isQueryNotSent,
  isServerReportedQueryError,
} from "../../src/extension/dbDrivers/queryErrorOutcome";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

// SQL Server checks a script before it opens a session: an error there means
// nothing reached the server, so the run's outcome is known (no effect) and
// the Query Editor must not ask the user to check the database.
describe("MSSQL query errors raised before anything is sent", () => {
  const driver = new MSSQLDriver({
    id: "mssql-not-sent",
    name: "MSSQL not sent",
    type: "mssql",
    host: "127.0.0.1",
    port: 1,
    username: "sa",
    password: "unused",
  } as ConnectionConfig);

  it.each([
    ["an unterminated quote", "SELECT 1 AS before_quote;\nSELECT 'abc", {}],
    ["an invalid pinned database", "SELECT 1", { database: "" }],
    ["parameters in a GO script", "SELECT ?\nGO\nSELECT 2", {}, [1]],
    ["a write on a read-only run", "DELETE FROM t", { readOnly: true }],
  ] as const)("marks %s as not sent", async (_label, sql, options, params?) => {
    const error = await driver
      .query(sql, params ? [...params] : undefined, options)
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );
    expect(error).toBeInstanceOf(Error);
    expect(isQueryNotSent(error)).toBe(true);
    expect(isServerReportedQueryError(error)).toBe(true);
  });
});
