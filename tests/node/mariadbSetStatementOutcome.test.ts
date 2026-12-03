import type { FieldPacket, Query } from "mysql2";
import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { queryNoEffectReason } from "../../src/extension/dbDrivers/queryErrorOutcome";
import type { QueryResult } from "../../src/extension/dbDrivers/types";

// What an MCP write reports when a MariaDB script fails after, or at, a
// SET STATEMENT var = value[, ...] FOR <statement>: MariaDB runs the inner
// statement with those variables set for it, so RapiDB classifies it by the
// inner statement. MySQL 8 has no SET STATEMENT, so mysql2 replies are
// mocked with a MariaDB handshake.

type Reply = {
  rows?: number;
  info?: string;
  inTransaction?: boolean;
  warnings?: readonly (readonly [string, number])[];
  /** A row set without the OK packet that reports the transaction state. */
  resultSet?: boolean;
};

const MISSING = "SELECT * FROM missing_zz";
const serverError = (message: string, code: string, errno: number) =>
  Object.assign(new Error(message), { code, errno, sqlState: "HY000" });

function harness(
  replies: Record<string, Reply>,
  options: {
    sqlMode?: string;
    notes?: number;
    failing?: Record<string, Error>;
    /** The catalog lists a table without transactions (MyISAM). */
    nonTransactional?: boolean;
  } = {},
) {
  const failing: Record<string, Error> = {
    [MISSING]: serverError(
      "Table 'qa.missing_zz' doesn't exist",
      "ER_NO_SUCH_TABLE",
      1146,
    ),
    ...options.failing,
  };
  const sqlMode = options.sqlMode ?? "STRICT_TRANS_TABLES";
  let last: Reply = {};
  const native = {
    config: {},
    _handshakePacket: { serverVersion: "11.4.2-MariaDB" },
    query: vi.fn((command: Query) => {
      const text = Reflect.get(command, "sql") as string;
      queueMicrotask(() => {
        if (failing[text]) {
          command.emit("error", failing[text]);
          return;
        }
        const reply = replies[text] ?? {};
        last = reply;
        if (reply.resultSet) {
          command.emit("fields", [
            { name: "id", columnType: 3, columnLength: 11 } as FieldPacket,
          ]);
          command.emit("result", [1]);
        } else {
          command.emit("result", {
            affectedRows: reply.rows ?? 0,
            warningStatus: reply.warnings?.length ?? 0,
            serverStatus: reply.inTransaction ? 3 : 2,
            info: reply.info ?? "",
          });
        }
        command.emit("end");
      });
      return command;
    }),
  };
  const connection = {
    connection: native,
    query: vi.fn(
      async (
        input: { sql: string } | string,
      ): Promise<[unknown, unknown[]]> => {
        const text = typeof input === "string" ? input : input.sql;
        if (text === "SHOW WARNINGS") {
          return [
            (last.warnings ?? []).map(([level, code]) => [level, code, "msg"]),
            [],
          ];
        }
        if (text === "SELECT @@SESSION.sql_notes") {
          return [[[options.notes ?? 1]], []];
        }
        if (text === "SELECT @@SESSION.sql_mode AS __rapidb_sql_mode") {
          return [[{ __rapidb_sql_mode: sqlMode }], []];
        }
        if (text === "SELECT @@SESSION.sql_mode") return [[[sqlMode]], []];
        if (text === "SELECT @@SESSION.sql_mode, DATABASE()") {
          return [[[sqlMode, "qa"]], []];
        }
        if (options.nonTransactional && text.includes("information_schema")) {
          return [[["qa", "t", 1]], []];
        }
        // No non-transactional tables, no triggers.
        return [[], []];
      },
    ),
    destroy: vi.fn(),
    release: vi.fn(),
  };
  const driver = new MySQLDriver(
    { id: "mariadb", name: "MariaDB", type: "mysql", host: "localhost" },
    () => ({
      connectionTimeoutMs: 1000,
      connectionTimeoutSeconds: 1,
      dbOperationTimeoutMs: 1000,
      dbOperationTimeoutSeconds: 1,
    }),
  );
  Reflect.set(driver, "pool", { getConnection: vi.fn(async () => connection) });
  return driver;
}

async function run(
  script: string,
  replies: Record<string, Reply> = {},
  options?: Parameters<typeof harness>[1],
): Promise<{ result?: QueryResult; error?: unknown }> {
  try {
    return {
      result: await harness(replies, options).query(script, undefined, {
        ownSession: true,
        hardCap: 101,
      }),
    };
  } catch (error) {
    return { error };
  }
}

const expectFailed = ({ result, error }: Awaited<ReturnType<typeof run>>) => {
  expect(result).toBeUndefined();
  expect(error).toBeInstanceOf(Error);
  expect(queryNoEffectReason(error)).toBeDefined();
};

const PREFIX = "SET STATEMENT max_statement_time=5 FOR";
const START = "START TRANSACTION";
const INSERT_IN_TRANSACTION = "INSERT INTO t (id) VALUES (7)";
const inTransaction = {
  [START]: { inTransaction: true },
  [INSERT_IN_TRANSACTION]: { rows: 1, inTransaction: true },
};

describe("MariaDB SET STATEMENT ... FOR, classified by its inner statement", () => {
  it.each([
    ["one variable", PREFIX],
    [
      "several variables, with commas inside brackets and strings",
      "SET STATEMENT max_statement_time = 5, optimizer_switch = CONCAT('index_merge=off', ',mrr=on'), sort_buffer_size = GREATEST(1024, 2048) FOR",
    ],
    [
      "a backslash in a value (default mode)",
      String.raw`SET STATEMENT lc_time_names = 'C:\x', max_statement_time = 5 FOR`,
    ],
  ])("reports partial after an INSERT it ran (%s)", async (_, prefix) => {
    const insert = `${prefix} INSERT INTO t (id) VALUES (2)`;
    const { result, error } = await run(`${insert}; ${MISSING}`, {
      [insert]: { rows: 1 },
    });
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reads a backslash in a value under NO_BACKSLASH_ESCAPES", async () => {
    const insert = String.raw`SET STATEMENT lc_time_names = 'C:\' FOR INSERT INTO t (id) VALUES (2)`;
    const { result } = await run(
      `${insert}; ${MISSING}`,
      { [insert]: { rows: 1 } },
      { sqlMode: "NO_BACKSLASH_ESCAPES" },
    );
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it("reads an UPDATE that matched a row without changing it as possible work", async () => {
    const update = `${PREFIX} UPDATE t SET n = n WHERE id = 1`;
    const { result } = await run(`${update}; ${MISSING}`, {
      [update]: { rows: 1, info: "Rows matched: 1  Changed: 0  Warnings: 0" },
    });
    expect(result?.writeReport?.status).toBe("unknown");
  });

  // A row set read before the error comes back with the result: the
  // outcome is in its report instead of a thrown error.
  it.each([
    ["on its own", ""],
    [
      "in a transaction (a row set has no OK packet)",
      `${START}; ${INSERT_IN_TRANSACTION}; `,
    ],
  ])("reports failed after a SELECT it ran %s", async (_, before) => {
    const select = `${PREFIX} SELECT * FROM t`;
    const { result, error } = await run(`${before}${select}; ${MISSING}`, {
      ...inTransaction,
      [select]: { resultSet: true },
    });
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("failed");
    expect(result?.writeReport?.summary).toMatch(/Nothing took effect/);
  });

  it("reports failed after a CREATE TABLE IF NOT EXISTS whose note shows it did nothing", async () => {
    const ddl = `${PREFIX} CREATE TABLE IF NOT EXISTS t (id INT)`;
    expectFailed(
      await run(`${ddl}; ${MISSING}`, {
        [ddl]: { warnings: [["Note", 1050]] },
      }),
    );
  });

  it("reports partial after a CREATE TABLE IF NOT EXISTS that created its table", async () => {
    const ddl = `${PREFIX} CREATE TABLE IF NOT EXISTS t (id INT)`;
    const { result, error } = await run(`${ddl}; ${MISSING}`);
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
  });

  it("counts the objects of the inner statement, not the variables", async () => {
    const ddl =
      "SET STATEMENT max_statement_time = 5, lock_wait_timeout = 10 FOR DROP TABLE IF EXISTS a";
    expectFailed(
      await run(`${ddl}; ${MISSING}`, {
        [ddl]: { warnings: [["Note", 1051]] },
      }),
    );
  });

  it("reports unknown after a CREATE TABLE IF NOT EXISTS run with sql_notes = 0", async () => {
    const ddl =
      "SET STATEMENT sql_notes = 0 FOR CREATE TABLE IF NOT EXISTS t (id INT)";
    const { result, error } = await run(`${ddl}; ${MISSING}`);
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("counts the transaction a failing inner DDL committed implicitly", async () => {
    const ddl = `${PREFIX} CREATE TABLE t2 (id INT)`;
    const { result, error } = await run(
      `${START}; ${INSERT_IN_TRANSACTION}; ${ddl}`,
      inTransaction,
      {
        failing: {
          [ddl]: serverError(
            "Table 't2' already exists",
            "ER_TABLE_EXISTS_ERROR",
            1050,
          ),
        },
      },
    );
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });

  it.each([
    ["failed when its tables all have transactions", false, undefined],
    ["unknown when one of its tables has none", true, "unknown"],
  ])("reports a failing inner INSERT as %s", async (_, nonTransactional, status) => {
    const insert = `${PREFIX} INSERT INTO t (id) VALUES (1)`;
    const outcome = await run(
      insert,
      {},
      {
        nonTransactional,
        failing: {
          [insert]: serverError("Duplicate entry '1'", "ER_DUP_ENTRY", 1062),
        },
      },
    );
    if (status) expect(outcome.result?.writeReport?.status).toBe(status);
    else expectFailed(outcome);
  });

  it("reports unknown when an inner CALL fails (its procedure may have committed work)", async () => {
    const call = `${PREFIX} CALL p()`;
    const { result, error } = await run(
      call,
      {},
      {
        failing: {
          [call]: serverError("Duplicate entry '1'", "ER_DUP_ENTRY", 1062),
        },
      },
    );
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("reports unknown after an inner CALL before a failing statement", async () => {
    const call = `${PREFIX} CALL p()`;
    const { result } = await run(`${call}; ${MISSING}`);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("follows an inner ROLLBACK of the transaction", async () => {
    const rollback = `${PREFIX} ROLLBACK`;
    expectFailed(
      await run(`${START}; ${INSERT_IN_TRANSACTION}; ${rollback}; ${MISSING}`, {
        ...inTransaction,
      }),
    );
  });

  it("does not take a SET STATEMENT without FOR for a plain SET", async () => {
    // Not valid MariaDB; were it to complete, RapiDB cannot tell what ran.
    const statement = "SET STATEMENT max_statement_time = 5";
    const { result } = await run(`${statement}; ${MISSING}`);
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("still reads SET of a variable named statement as a SET", async () => {
    expectFailed(await run(`SET statement = 1; ${MISSING}`));
  });
});
