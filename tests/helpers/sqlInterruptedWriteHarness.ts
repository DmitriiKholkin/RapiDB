import { EventEmitter } from "node:events";
import mssql from "mssql";
import type { Query } from "mysql2";
import { DatabaseError } from "pg";
import { vi } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import type { BoundedPostgresQuery } from "../../src/extension/dbDrivers/postgresBoundedQuery";
import { mssqlCompletionTokenHarness } from "./mssqlCompletionTokenHarness";
import {
  MockMssqlRequest,
  mockMssqlSessionPool,
} from "./mssqlQuerySessionHarness";

export const PRIVATE_HOST = "db.internal.example";

export const oracleConnectionLost = () =>
  Object.assign(
    new Error(
      `NJS-500: connection to the Oracle Database was broken (host ${PRIVATE_HOST} port 1521)`,
    ),
    { code: "NJS-500" },
  );

export const oracleEndOfFile = () =>
  Object.assign(
    new Error(
      `ORA-03113: end-of-file on communication channel ${PRIVATE_HOST}`,
    ),
    { code: "ORA-03113", errorNum: 3113 },
  );

const oracleCancelled = () =>
  Object.assign(
    new Error("ORA-01013: user requested cancel of current operation"),
    {
      code: "ORA-01013",
      errorNum: 1013,
    },
  );

export function oracleInterruptedHarness(
  options: {
    failing?: RegExp;
    error?: () => Error;
    hang?: RegExp;
    commitError?: () => Error;
  } = {},
) {
  let broken: ((error: Error) => void) | undefined;
  let lost = false;
  const connection = {
    execute: vi.fn(async (sql: string) => {
      if (sql.startsWith("ALTER SESSION SET NLS_")) return {};
      if (options.failing?.test(sql)) {
        lost = true;
        throw (options.error ?? oracleConnectionLost)();
      }
      if (options.hang?.test(sql)) {
        return new Promise((_, reject) => {
          broken = reject;
        });
      }
      if (/^\s*(INSERT|UPDATE|DELETE)/i.test(sql)) return { rowsAffected: 1 };
      return {};
    }),
    commit: vi.fn(async () => {
      if (options.commitError) {
        lost = true;
        throw options.commitError();
      }
    }),
    rollback: vi.fn(async () => {
      if (lost) throw oracleConnectionLost();
    }),
    close: vi.fn(async (_options?: unknown) => {
      if (lost) throw oracleConnectionLost();
    }),
    break: vi.fn(async () => {
      broken?.(oracleCancelled());
    }),
  };
  const driver = new OracleDriver({
    id: "oracle-interrupted",
    name: "oracle-interrupted",
    type: "oracle",
  });
  Reflect.set(driver, "pool", { getConnection: vi.fn(async () => connection) });
  return {
    driver,
    connection,
    waitForHang: async () => {
      while (!broken) await new Promise((resolve) => setImmediate(resolve));
    },
  };
}

export const mysqlConnectionLost = () =>
  Object.assign(
    new Error(
      `Connection lost: The server closed the connection. (${PRIVATE_HOST}:3306)`,
    ),
    { code: "PROTOCOL_CONNECTION_LOST", fatal: true },
  );

export const mysqlQueryInterrupted = () =>
  Object.assign(new Error(`Query execution was interrupted ${PRIVATE_HOST}`), {
    code: "ER_QUERY_INTERRUPTED",
    errno: 1317,
    sqlState: "70100",
  });

export const mysqlSessionKilled = () =>
  Object.assign(new Error(`Session was killed ${PRIVATE_HOST}`), {
    code: "ER_SESSION_WAS_KILLED",
    errno: 3169,
    sqlState: "HY000",
  });

export function mysqlInterruptedHarness(
  options: {
    failing?: string;
    error?: () => Error;
    hang?: string;
    inTransaction?: RegExp;
  } = {},
) {
  let hung = false;
  const native = Object.assign(new EventEmitter(), {
    config: {},
    _handshakePacket: { serverVersion: "8.0.36" },
    query: vi.fn((command: Query) => {
      const text = Reflect.get(command, "sql") as string;
      if (text === options.hang) {
        hung = true;
        return command;
      }
      queueMicrotask(() => {
        if (text === options.failing) {
          const error = (options.error ?? mysqlConnectionLost)();
          if (Reflect.get(error, "fatal") === true) native.emit("error", error);
          else command.emit("error", error);
          return;
        }
        const inTransaction =
          options.inTransaction?.test(text) === true ||
          /^START TRANSACTION$/i.test(text);
        command.emit("result", {
          affectedRows: /^INSERT/i.test(text) ? 1 : 0,
          warningStatus: 0,
          serverStatus: inTransaction ? 3 : 2,
          info: "",
        });
        command.emit("end");
      });
      return command;
    }),
  });
  const connection = {
    connection: native,
    threadId: 0,
    query: vi.fn(
      async (
        input: { sql: string } | string,
      ): Promise<[unknown, unknown[]]> => {
        const text = typeof input === "string" ? input : input.sql;
        if (text === "SELECT @@SESSION.sql_mode AS __rapidb_sql_mode") {
          return [[{ __rapidb_sql_mode: "STRICT_TRANS_TABLES" }], []];
        }
        if (text === "DO 0") return [{ serverStatus: 2 }, []];
        return [[], []];
      },
    ),
    destroy: vi.fn(),
    release: vi.fn(),
  };
  const driver = new MySQLDriver(
    {
      id: "mysql-interrupted",
      name: "MySQL",
      type: "mysql",
      host: "localhost",
    },
    () => ({
      connectionTimeoutMs: 1000,
      connectionTimeoutSeconds: 1,
      dbOperationTimeoutMs: 1000,
      dbOperationTimeoutSeconds: 1,
    }),
  );
  Reflect.set(driver, "pool", { getConnection: vi.fn(async () => connection) });
  return {
    driver,
    connection,
    waitForHang: async () => {
      while (!hung) await new Promise((resolve) => setImmediate(resolve));
    },
  };
}

export const mssqlConnectionLost = () =>
  Object.assign(
    new Error(`Connection lost - read ECONNRESET ${PRIVATE_HOST}`),
    {
      name: "ConnectionError",
      code: "ESOCKET",
    },
  );

export function mssqlInterruptedHarness(
  options: {
    count?: number;
    inBatchCount?: number;
    hang?: boolean;
    killedAfterRows?: boolean;
  } = {},
) {
  const [first, failing, next] = Array.from(
    { length: 3 },
    () => new MockMssqlRequest(),
  );
  const pool = mockMssqlSessionPool([first, failing, next]);
  const driver = new MSSQLDriver({
    id: "mssql-interrupted",
    name: "MSSQL",
    type: "mssql",
  });
  Object.assign(driver, { pool });
  const tokens = mssqlCompletionTokenHarness(pool.connections[0], first);
  first.execute.mockImplementation(async () => {
    await tokens.complete(0xc3, options.count ?? 1);
    return {
      recordsets: [],
      recordset: [],
      rowsAffected: [options.count ?? 1],
      output: {},
    };
  });
  const inBatch = mssqlCompletionTokenHarness(pool.connections[0], failing);
  let hung = false;
  failing.execute.mockImplementation(async () => {
    if (options.inBatchCount !== undefined) {
      await inBatch.complete(0xc3, options.inBatchCount);
    }
    if (options.hang) {
      hung = true;
      return new Promise(() => {});
    }
    pool.connections[0].closed = true;
    if (options.killedAfterRows) {
      failing.emit("recordset", [{ name: "m", type: mssql.Int }]);
      failing.emit("row", [1]);
      throw Object.assign(
        new Error(
          "Cannot continue the execution because the session is in the kill state.",
        ),
        { name: "RequestError", code: "EREQUEST", number: 596, class: 21 },
      );
    }
    throw mssqlConnectionLost();
  });
  return {
    driver,
    pool,
    next,
    waitForHang: async () => {
      while (!hung) await new Promise((resolve) => setImmediate(resolve));
    },
  };
}

type WireQuery = BoundedPostgresQuery & {
  handleCommandComplete(message: { text: string }, connection: object): void;
  handleError(error: Error, connection: object): void;
  handleReadyForQuery(connection: object): void;
};

export const postgresConnectionLost = () =>
  new Error(`Connection terminated unexpectedly (${PRIVATE_HOST}:5432)`);

export const postgresTerminated = () =>
  Object.assign(
    new DatabaseError(
      "terminating connection due to administrator command",
      0,
      "error",
    ),
    { code: "57P01", severity: "FATAL" },
  );

export const postgresCancelled = () =>
  Object.assign(
    new DatabaseError("canceling statement due to user request", 0, "error"),
    { code: "57014", severity: "ERROR" },
  );

export function postgresInterruptedHarness(
  tags: readonly string[],
  error: () => Error = postgresConnectionLost,
  ready = false,
) {
  const client = {
    query: vi.fn((query: WireQuery | string) => {
      if (typeof query === "string") {
        return Promise.reject(postgresConnectionLost());
      }
      queueMicrotask(() => {
        for (const tag of tags) query.handleCommandComplete({ text: tag }, {});
        query.handleError(error(), {});
        if (ready) query.handleReadyForQuery({});
      });
      return query;
    }),
    release: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
  };
  const driver = new PostgresDriver({
    id: "pg-interrupted",
    name: "PG",
    type: "pg",
    host: "localhost",
  });
  Reflect.set(driver, "pool", {
    connect: vi.fn(async () => client),
    totalCount: 0,
    idleCount: 1,
    waitingCount: 0,
  });
  return { driver, client };
}

export const WRITE_OPTIONS = { ownSession: true, hardCap: 101 } as const;
