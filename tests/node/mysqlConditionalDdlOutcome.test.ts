import type { Query } from "mysql2";
import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { queryNoEffectReason } from "../../src/extension/dbDrivers/queryErrorOutcome";
import type { QueryResult } from "../../src/extension/dbDrivers/types";

// What an MCP write reports when a MariaDB script fails after an IF [NOT]
// EXISTS statement, with mysql2 replies mocked: no MariaDB server runs in
// the test setup. The notes are those MariaDB raises for a clause it skips
// (sql/sql_table.cc handle_if_exists_options, sql/sql_acl.cc,
// sql/sql_sequence.cc, sql/sql_view.cc, sql/sql_rename.cc; codes from
// sql/share/errmsg-utf8.txt and the MariaDB Error Code Reference):
// 1054 ER_BAD_FIELD_ERROR, 1060 ER_DUP_FIELDNAME, 1061 ER_DUP_KEYNAME (also
// for a skipped ADD PRIMARY KEY / FOREIGN KEY), 1091
// ER_CANT_DROP_FIELD_OR_KEY, 1146 ER_NO_SUCH_TABLE, 1176
// ER_KEY_DOES_NOT_EXISTS, 1396 ER_CANNOT_USER, 1507
// ER_PARTITION_DOES_NOT_EXIST, 1517 ER_SAME_NAME_PARTITION, 1826
// ER_DUP_CONSTRAINT_NAME, 1973-1976 ER_USER/ROLE_CREATE/DROP_EXISTS, 4091
// ER_UNKNOWN_SEQUENCES, 4092 ER_UNKNOWN_VIEW.

type Reply = {
  warnings?: readonly (readonly [string, number])[];
  /** OK packet warning count, when it differs from the warnings stored. */
  warningCount?: number;
  rows?: number;
  inTransaction?: boolean;
};

const MISSING = "SELECT * FROM missing_zz";

type Options = {
  notes?: number;
  showWarningsFails?: boolean;
  sqlMode?: string;
};

function harness(replies: Record<string, Reply>, options: Options = {}) {
  const sql: string[] = [];
  let last: Reply = {};
  const missing = Object.assign(
    new Error("Table 'qa.missing_zz' doesn't exist"),
    { code: "ER_NO_SUCH_TABLE", errno: 1146, sqlState: "42S02" },
  );
  const native = {
    config: {},
    _handshakePacket: { serverVersion: "11.4.2-MariaDB" },
    query: vi.fn((command: Query) => {
      const text = Reflect.get(command, "sql") as string;
      sql.push(text);
      queueMicrotask(() => {
        if (text === MISSING) {
          command.emit("error", missing);
          return;
        }
        const reply = replies[text] ?? {};
        last = reply;
        command.emit("result", {
          affectedRows: reply.rows ?? 0,
          warningStatus: reply.warningCount ?? reply.warnings?.length ?? 0,
          serverStatus: reply.inTransaction ? 3 : 2,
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
        sql.push(text);
        if (text === "SHOW WARNINGS") {
          if (options.showWarningsFails) throw new Error("connection lost");
          return [
            (last.warnings ?? []).map(([level, code]) => [level, code, "msg"]),
            [],
          ];
        }
        if (text === "SELECT @@SESSION.sql_notes") {
          return [[[options.notes ?? 1]], []];
        }
        const sqlMode = options.sqlMode ?? "STRICT_TRANS_TABLES";
        if (text === "SELECT @@SESSION.sql_mode") return [[[sqlMode]], []];
        if (text === "SELECT @@SESSION.sql_mode AS __rapidb_sql_mode") {
          return [[{ __rapidb_sql_mode: sqlMode }], []];
        }
        return [{ serverStatus: 2, warningStatus: 0 }, []];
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
  return { driver, sql };
}

async function run(
  script: string,
  replies: Record<string, Reply>,
  options?: Options,
): Promise<{ result?: QueryResult; error?: unknown }> {
  const { driver } = harness(replies, options);
  try {
    return {
      result: await driver.query(script, undefined, {
        ownSession: true,
        hardCap: 101,
      }),
    };
  } catch (error) {
    return { error };
  }
}

const note = (code: number): [string, number] => ["Note", code];

describe("MariaDB IF [NOT] EXISTS statements before a failing statement", () => {
  it.each([
    [
      "ADD COLUMN IF NOT EXISTS",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT",
      [1060],
    ],
    [
      "ADD IF NOT EXISTS",
      "ALTER TABLE t ADD IF NOT EXISTS c INT FIRST",
      [1060],
    ],
    [
      "ADD COLUMN IF NOT EXISTS (list)",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS (a INT, b VARCHAR(10))",
      [1060, 1060],
    ],
    [
      "ADD INDEX IF NOT EXISTS",
      "ALTER TABLE t ADD INDEX IF NOT EXISTS i (c)",
      [1061],
    ],
    [
      "ADD UNIQUE KEY IF NOT EXISTS",
      "ALTER TABLE t ADD CONSTRAINT u UNIQUE KEY IF NOT EXISTS u (c)",
      [1061],
    ],
    [
      "ADD PRIMARY KEY IF NOT EXISTS",
      "ALTER TABLE t ADD PRIMARY KEY IF NOT EXISTS (id)",
      [1061],
    ],
    [
      "ADD FOREIGN KEY IF NOT EXISTS",
      "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY IF NOT EXISTS (c) REFERENCES p (id)",
      [1061],
    ],
    [
      "ADD CONSTRAINT IF NOT EXISTS ... CHECK",
      "ALTER TABLE t ADD CONSTRAINT IF NOT EXISTS ck CHECK (c > 0)",
      [1826],
    ],
    [
      "ADD PARTITION IF NOT EXISTS",
      "ALTER TABLE t ADD PARTITION IF NOT EXISTS (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (20))",
      [1517],
    ],
    ["DROP COLUMN IF EXISTS", "ALTER TABLE t DROP COLUMN IF EXISTS c", [1091]],
    ["DROP IF EXISTS", "ALTER TABLE t DROP IF EXISTS c", [1091]],
    ["DROP INDEX IF EXISTS", "ALTER TABLE t DROP INDEX IF EXISTS i", [1091]],
    ["DROP KEY IF EXISTS", "ALTER TABLE t DROP KEY IF EXISTS i", [1091]],
    [
      "DROP FOREIGN KEY IF EXISTS",
      "ALTER TABLE t DROP FOREIGN KEY IF EXISTS fk",
      [1091],
    ],
    [
      "DROP CONSTRAINT IF EXISTS",
      "ALTER TABLE t DROP CONSTRAINT IF EXISTS ck",
      [1091],
    ],
    [
      "DROP PARTITION IF EXISTS",
      "ALTER TABLE t DROP PARTITION IF EXISTS p1, p2",
      [1507, 1507],
    ],
    [
      "CHANGE COLUMN IF EXISTS",
      "ALTER TABLE t CHANGE COLUMN IF EXISTS a b INT",
      [1054],
    ],
    ["MODIFY IF EXISTS", "ALTER TABLE t MODIFY IF EXISTS a BIGINT", [1054]],
    [
      "ALTER COLUMN IF EXISTS",
      "ALTER TABLE t ALTER COLUMN IF EXISTS a SET DEFAULT 1",
      [1054],
    ],
    [
      "RENAME COLUMN IF EXISTS",
      "ALTER TABLE t RENAME COLUMN IF EXISTS a TO b",
      [1054],
    ],
    [
      "RENAME INDEX IF EXISTS",
      "ALTER TABLE t RENAME INDEX IF EXISTS i TO j",
      [1176],
    ],
    [
      "ALTER KEY IF EXISTS",
      "ALTER TABLE t ALTER KEY IF EXISTS i IGNORED",
      [1176],
    ],
    [
      "several conditional clauses with ALGORITHM and LOCK",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT, DROP INDEX IF EXISTS i, ALGORITHM = INPLACE, LOCK = NONE",
      [1060, 1091],
    ],
    [
      "ALTER ONLINE IGNORE TABLE IF EXISTS with a qualified name and WAIT",
      "ALTER ONLINE IGNORE TABLE IF EXISTS `db`.`t` WAIT 5 ADD COLUMN IF NOT EXISTS c INT",
      [1060],
    ],
    [
      "an unquoted qualified name and NOWAIT",
      "ALTER TABLE db.t NOWAIT DROP COLUMN IF EXISTS c",
      [1091],
    ],
    ["DROP USER IF EXISTS", "DROP USER IF EXISTS 'u'@'%'", [1974]],
    ["CREATE USER IF NOT EXISTS", "CREATE USER IF NOT EXISTS 'u'@'%'", [1973]],
    ["CREATE ROLE IF NOT EXISTS", "CREATE ROLE IF NOT EXISTS r", [1975]],
    ["DROP ROLE IF EXISTS", "DROP ROLE IF EXISTS r", [1976]],
    ["DROP VIEW IF EXISTS", "DROP VIEW IF EXISTS v", [4092]],
    ["DROP SEQUENCE IF EXISTS", "DROP SEQUENCE IF EXISTS s", [4091]],
    [
      "ALTER SEQUENCE IF EXISTS",
      "ALTER SEQUENCE IF EXISTS s RESTART WITH 1",
      [4091],
    ],
    [
      "ALTER USER IF EXISTS",
      "ALTER USER IF EXISTS 'u'@'%' ACCOUNT LOCK",
      [1396],
    ],
    [
      "RENAME TABLE IF EXISTS",
      "RENAME TABLE IF EXISTS a TO b, c TO d",
      [1146, 1146],
    ],
  ] as const)("reports failed after a %s that did nothing", async (_, ddl, codes) => {
    const { result, error } = await run(`${ddl}; ${MISSING}`, {
      [ddl]: { warnings: codes.map(note) },
    });
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/doesn't exist/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it.each([
    [
      "a clause without IF [NOT] EXISTS",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT, ADD COLUMN d INT",
      [1060],
    ],
    [
      "a table option",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT, ENGINE = InnoDB",
      [1060],
    ],
    [
      "partitioning",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT PARTITION BY HASH (id) PARTITIONS 2",
      [1060],
    ],
    [
      "fewer notes than conditional clauses",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT, DROP INDEX IF EXISTS i",
      [1060],
    ],
    [
      "a note for one column of a list",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS (a INT, b INT)",
      [1060],
    ],
    [
      "a note for one partition of several",
      "ALTER TABLE t DROP PARTITION IF EXISTS p1, p2",
      [1507],
    ],
    ["no note", "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT", []],
    [
      "a missing table (ALTER TABLE IF EXISTS raises no note)",
      "ALTER TABLE IF EXISTS t ADD COLUMN c INT",
      [],
    ],
    [
      "a note another statement kind raises",
      "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT",
      [1146],
    ],
  ] as const)("reports partial after an ALTER with %s", async (_, ddl, codes) => {
    const { result, error } = await run(`${ddl}; ${MISSING}`, {
      [ddl]: { warnings: codes.map(note) },
    });
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("partial");
  });

  // The first default reads the same way in both modes; the second only
  // under NO_BACKSLASH_ESCAPES, so the script is split on that mode.
  it.each([
    ["the default mode", "STRICT_TRANS_TABLES", String.raw`'C:\x'`],
    ["NO_BACKSLASH_ESCAPES", "NO_BACKSLASH_ESCAPES", String.raw`'C:\x'`],
    ["NO_BACKSLASH_ESCAPES", "NO_BACKSLASH_ESCAPES", String.raw`'C:\'`],
  ])("reports failed after a no-op ADD COLUMN IF NOT EXISTS with a backslash default under %s (%s): %s", async (_, sqlMode, literal) => {
    const ddl = `ALTER TABLE t ADD COLUMN IF NOT EXISTS c VARCHAR(10) DEFAULT ${literal}, DROP INDEX IF EXISTS i`;
    const { result, error } = await run(
      `${ddl}; ${MISSING}`,
      { [ddl]: { warnings: [note(1060), note(1091)] } },
      { sqlMode },
    );
    expect(result).toBeUndefined();
    expect(String(error)).toMatch(/doesn't exist/);
    expect(queryNoEffectReason(error)).toBeDefined();
  });

  it("reports partial when the note is a warning", async () => {
    const ddl = "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT";
    const { result } = await run(`${ddl}; ${MISSING}`, {
      [ddl]: { warnings: [["Warning", 1060]] },
    });
    expect(result?.writeReport?.status).toBe("partial");
  });

  it.each([
    ["notes are off", { notes: 0 }, {}],
    [
      "its warnings were not all stored",
      {},
      { warnings: [note(1060)], warningCount: 2 },
    ],
    [
      "its warnings cannot be read",
      { showWarningsFails: true },
      { warnings: [note(1060)] },
    ],
  ] as const)("reports unknown after an ALTER ... IF NOT EXISTS when %s", async (_, options, reply) => {
    const ddl = "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT";
    const { result, error } = await run(
      `${ddl}; ${MISSING}`,
      { [ddl]: reply },
      options,
    );
    expect(error).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("counts the transaction a no-op ALTER ... IF NOT EXISTS committed implicitly", async () => {
    const ddl = "ALTER TABLE t ADD COLUMN IF NOT EXISTS c INT";
    const insert = "DELETE FROM t WHERE id = 5";
    const { result } = await run(
      `START TRANSACTION; ${insert}; ${ddl}; ${MISSING}`,
      {
        "START TRANSACTION": { inTransaction: true },
        [insert]: { rows: 1, inTransaction: true },
        [ddl]: { warnings: [note(1060)] },
      },
    );
    expect(result?.writeReport?.status).toBe("partial");
    expect(result?.affectedRows).toBe(1);
  });
});
