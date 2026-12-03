import { describe, expect, it, vi } from "vitest";
import {
  hasPostgresCopyFromStdin,
  POSTGRES_COPY_FROM_STDIN_MESSAGE,
  PostgresDriver,
} from "../../src/extension/dbDrivers/postgres";
import { isQueryNotSent } from "../../src/extension/dbDrivers/queryErrorOutcome";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";

describe("hasPostgresCopyFromStdin", () => {
  it.each([
    "COPY t FROM STDIN",
    "copy public.t (id, val) from stdin;",
    "COPY t FROM STDIN WITH (FORMAT csv)",
    "COPY BINARY t FROM STDIN",
    "INSERT INTO t VALUES (1); COPY t FROM STDIN",
  ])("finds %s", (sql) => {
    expect(hasPostgresCopyFromStdin(sql)).toBe(true);
  });

  it.each([
    "COPY t TO STDOUT",
    "COPY (SELECT 1) TO STDOUT",
    "COPY t FROM '/tmp/t.csv'",
    "COPY stdin FROM '/tmp/t.csv'",
    "COPY t FROM PROGRAM 'cat'",
    "SELECT 'COPY t FROM STDIN'",
    "INSERT INTO t (copy, stdin) VALUES (1, 2)",
  ])("does not find %s", (sql) => {
    expect(hasPostgresCopyFromStdin(sql)).toBe(false);
  });
});

describe("PostgresDriver.query with COPY FROM STDIN", () => {
  it("refuses it before taking a connection, as not sent", async () => {
    const driver = new PostgresDriver({
      id: "pg-copy",
      name: "PG",
      type: "pg",
      host: "localhost",
    });
    const connect = vi.fn();
    (driver as unknown as { pool: unknown }).pool = {
      connect,
      totalCount: 0,
      idleCount: 0,
      waitingCount: 0,
    };

    const error = await driver
      .query("COPY t (id) FROM STDIN", undefined, {
        hardCap: 11,
        ownSession: true,
      })
      .then(
        () => undefined,
        (reason: unknown) => reason,
      );

    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).toBe(POSTGRES_COPY_FROM_STDIN_MESSAGE);
    expect(isRequestRefusal(error)).toBe(true);
    expect(isQueryNotSent(error)).toBe(true);
    expect(connect).not.toHaveBeenCalled();
  });
});
