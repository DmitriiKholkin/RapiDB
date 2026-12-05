import type { Query } from "mysql2";
import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { queryNoEffectReason } from "../../src/extension/dbDrivers/queryErrorOutcome";
import type { QueryResult } from "../../src/extension/dbDrivers/types";

// How an MCP write classifies the statements of a MySQL script that fails,
// with mysql2 replies mocked (a localized server, or replies a live server
// cannot be made to send). Live counterparts: tests/db/mysql/
// scriptOutcomeClassification.test.ts.

type Reply = { rows?: number; info?: string; inTransaction?: boolean };

const MISSING = "SELECT * FROM missing_zz";
const DUPLICATE = Object.assign(
  new Error("Duplicate entry '1' for key 't.PRIMARY'"),
  { code: "ER_DUP_ENTRY", errno: 1062, sqlState: "23000" },
);

it("remembers a MySQL editor rollback across a successful SELECT before a rejected write", async () => {
  const insert = "INSERT INTO t (id) VALUES (2)";
  const duplicate = "INSERT INTO t (id) VALUES (1)";
  const driver = harness(
    {
      BEGIN: { inTransaction: true },
      [insert]: { inTransaction: true, rows: 1 },
    },
    { failing: { [duplicate]: DUPLICATE } },
  );
  const result = await driver.query(
    `BEGIN; ${insert}; ROLLBACK; SELECT 1; ${duplicate}`,
    undefined,
    { hardCap: 101, retainScriptFailure: true },
  );
  expect(result).toMatchObject({
    failedStatement: { number: 5, of: 5 },
    error: expect.stringContaining(
      "The script's ROLLBACK undid its earlier changes.",
    ),
    writeReport: {
      summary: "The rollback covers only the statements before it.",
    },
  });
});

function harness(
  replies: Record<string, Reply>,
  options: { sqlMode?: string; failing?: Record<string, Error> } = {},
) {
  const missing = Object.assign(
    new Error("Table 'qa.missing_zz' doesn't exist"),
    { code: "ER_NO_SUCH_TABLE", errno: 1146, sqlState: "42S02" },
  );
  const failing: Record<string, Error> = {
    [MISSING]: missing,
    ...options.failing,
  };
  const sqlMode = options.sqlMode ?? "STRICT_TRANS_TABLES";
  const native = {
    config: {},
    _handshakePacket: { serverVersion: "8.0.36" },
    query: vi.fn((command: Query) => {
      const text = Reflect.get(command, "sql") as string;
      queueMicrotask(() => {
        if (failing[text]) {
          command.emit("error", failing[text]);
          return;
        }
        const reply = replies[text] ?? {};
        command.emit("result", {
          affectedRows: reply.rows ?? 0,
          warningStatus: 0,
          serverStatus: reply.inTransaction ? 3 : 2,
          info: reply.info ?? "",
        });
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
        if (text === "SELECT @@SESSION.sql_mode AS __rapidb_sql_mode") {
          return [[{ __rapidb_sql_mode: sqlMode }], []];
        }
        if (text === "SELECT @@SESSION.sql_mode") return [[[sqlMode]], []];
        if (text === "SELECT @@SESSION.sql_mode, DATABASE()") {
          return [[[sqlMode, "qa"]], []];
        }
        // No non-transactional tables, no triggers.
        return [[], []];
      },
    ),
    destroy: vi.fn(),
    release: vi.fn(),
  };
  const driver = new MySQLDriver(
    { id: "mysql", name: "MySQL", type: "mysql", host: "localhost" },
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
  options?: { sqlMode?: string; failing?: Record<string, Error> },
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

describe("MySQL outcome classification with backslashes in string literals", () => {
  it.each([
    ["the default mode", "STRICT_TRANS_TABLES", String.raw`'C:\temp\x'`],
    ["the default mode", "STRICT_TRANS_TABLES", String.raw`'it\'s'`],
    [
      "NO_BACKSLASH_ESCAPES",
      "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES",
      String.raw`'C:\temp\x'`,
    ],
    [
      "NO_BACKSLASH_ESCAPES",
      "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES",
      String.raw`'C:\'`,
    ],
  ])("reports failed for a duplicate-key INSERT under %s (%s) with %s", async (_, sqlMode, literal) => {
    const insert = `INSERT INTO t (id, p) VALUES (1, ${literal})`;
    const { result, error } = await run(
      insert,
      {},
      { sqlMode, failing: { [insert]: DUPLICATE } },
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/Duplicate entry/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it("reads an upsert with a backslash literal as an upsert", async () => {
    const upsert = String.raw`INSERT INTO t (id, p) VALUES (1, 'C:\x'), (2, 'C:\y') ON DUPLICATE KEY UPDATE p = VALUES(p)`;
    // Both rows were duplicates left as they were (CLIENT_FOUND_ROWS: 1 each).
    const { result } = await run(`${upsert}; ${MISSING}`, {
      [upsert]: { rows: 2, info: "Records: 2  Duplicates: 2  Warnings: 0" },
    });
    expect(result?.writeReport?.status).toBe("unknown");
  });
});

describe("MySQL UPDATE outcome on a server with localized messages", () => {
  // ER_UPDATE_INFO and ER_INSERT_INFO from share/messages_to_clients.txt.
  const update = "UPDATE t SET n = n WHERE id = 1";

  it.each([
    [
      "English, unchanged",
      "Rows matched: 1  Changed: 0  Warnings: 0",
      "unknown",
    ],
    ["English, changed", "Rows matched: 1  Changed: 1  Warnings: 0", "partial"],
    [
      "French, unchanged",
      "Enregistrements correspondants: 1  Modifiés: 0  Warnings: 0",
      "unknown",
    ],
    [
      // No change RapiDB can read: possible, not definite.
      "French, changed",
      "Enregistrements correspondants: 1  Modifiés: 1  Warnings: 0",
      "unknown",
    ],
    ["no info", "", "unknown"],
  ])("reports an UPDATE that matched a row (%s: %j) as %s", async (_, info, status) => {
    const { result } = await run(`${update}; ${MISSING}`, {
      [update]: { rows: 1, info },
    });
    expect(result?.writeReport?.status).toBe(status);
  });

  it("reads WITH ... UPDATE as an UPDATE", async () => {
    const statement =
      "WITH c AS (SELECT 1 AS id) UPDATE t JOIN c USING (id) SET t.n = t.n";
    const { result } = await run(`${statement}; ${MISSING}`, {
      [statement]: {
        rows: 1,
        info: "Enregistrements correspondants: 1  Modifiés: 0  Warnings: 0",
      },
    });
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("still counts the rows a localized multi-row INSERT inserted", async () => {
    const insert = "INSERT INTO t (id) VALUES (5), (6)";
    const { result } = await run(`${insert}; ${MISSING}`, {
      [insert]: {
        rows: 2,
        info: "Enregistrements: 2  Doublons: 0  Avertissements: 0",
      },
    });
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(2);
  });

  it("does not read a localized multi-row upsert as a change", async () => {
    const upsert =
      "INSERT INTO t (id) VALUES (5), (6) ON DUPLICATE KEY UPDATE id = id";
    const { result } = await run(`${upsert}; ${MISSING}`, {
      [upsert]: {
        rows: 2,
        info: "Enregistrements: 2  Doublons: 2  Avertissements: 0",
      },
    });
    expect(result?.writeReport?.status).toBe("unknown");
  });
});

describe("MySQL SET scope on assignment targets", () => {
  it.each([
    "SET @saved = @@GLOBAL.sql_mode",
    "SET @saved := @@global.sql_mode, @p = @@PERSIST.x",
    "SET SESSION sql_select_limit = @@GLOBAL.sql_select_limit",
    "SET @@SESSION.sql_select_limit = 10, @y = (SELECT @@GLOBAL.max_connections)",
    "SET @global = 1, @persist = 2",
    "SET sql_select_limit = IF(@@GLOBAL.read_only, 1, 2)",
  ])("reports failed after %s", async (set) => {
    const { result, error } = await run(`${set}; ${MISSING}`);
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/doesn't exist/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it.each([
    "SET GLOBAL max_connections = 200",
    "SET @@GLOBAL.max_connections = 200",
    "SET @@global.max_connections = @@global.max_connections",
    "SET @x = 1, GLOBAL max_connections = 200",
    "SET @x = (SELECT 1), @@GLOBAL.max_connections = 200",
    "SET PERSIST max_connections = 200",
    "SET PERSIST_ONLY back_log = 100",
    "SET @@PERSIST.max_connections = 200",
    "SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED",
  ])("reports partial after %s", async (set) => {
    const { result, error } = await run(`${set}; ${MISSING}`);
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
  });
});
