import { EventEmitter } from "node:events";
import { createRequire } from "node:module";
import oracledb from "oracledb";
import { afterEach, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  OracleDriver,
  splitOracleStatements,
} from "../../src/extension/dbDrivers/oracle";
import type { ColumnMeta } from "../../src/extension/dbDrivers/types";
import {
  generatedTableReadOptions,
  REUSABLE_TABLE_COLUMN,
  TABLE_PROJECTION,
  TABLE_SOURCE,
} from "../../src/extension/dbDrivers/types";
import { prepareApplyChangesPlan } from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { buildUpdateRowSql } from "../../src/extension/table/updateSql";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { insertTableRow } from "../support/tableMutations";

class InspectableOracleDriver extends OracleDriver {
  column(name: string, type: string) {
    const meta: ColumnMeta = {
      name,
      type,
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
    };
    return this.enrichColumn(meta);
  }
}

const config = { id: "oracle-regr", name: "Oracle", type: "oracle" as const };

it.each([
  ["SELECT LEVEL FROM SYS.DUAL CONNECT BY LEVEL <= 100", 1],
  ["SELECT my_function(LEVEL) FROM SYS.DUAL CONNECT BY LEVEL <= 100", 2],
] as const)("closes the cursor after the required fetches: %s", async (sql, calls) => {
  const oracle = driver();
  const getRows = vi
    .fn()
    .mockResolvedValueOnce([[1], [2], [3]])
    .mockResolvedValue([]);
  const close = vi.fn();
  vi.spyOn(
    oracle as unknown as { getConnection(): Promise<unknown> },
    "getConnection",
  ).mockResolvedValue({
    execute: async () => ({
      resultSet: {
        metaData: [{ name: "N", dbType: oracledb.DB_TYPE_NUMBER }],
        getRows,
        close,
      },
    }),
    commit: vi.fn(),
    close: vi.fn(),
  });
  const result = await oracle.query(sql, [], {
    hardCap: 2,
    allowShortRead: true,
  });
  expect(result.truncated).toBe(true);
  expect(close).toHaveBeenCalledOnce();
  expect(getRows).toHaveBeenCalledTimes(calls);
});
const driver = () => new InspectableOracleDriver(config);

function mockPool(
  target: OracleDriver,
  execute: (sql: string, binds?: unknown) => unknown,
) {
  const connection = {
    callTimeout: 0,
    execute: vi.fn(async (sql: string, binds?: unknown) => execute(sql, binds)),
    commit: vi.fn(async () => undefined),
    rollback: vi.fn(async () => undefined),
    close: vi.fn(async (_options?: { drop?: boolean }) => undefined),
    break: vi.fn(async () => undefined),
    ping: vi.fn(async () => undefined),
  };
  const pool = {
    connectionsInUse: 0,
    connectionsOpen: 1,
    getConnection: vi.fn(async () => connection),
  };
  Object.assign(target, { pool });
  return Object.assign(connection, { pool });
}

function mockLease(
  target: OracleDriver,
  execute: (sql: string, binds?: unknown) => unknown,
) {
  const connection = {
    execute: vi.fn(async (sql: string, binds?: unknown) => execute(sql, binds)),
    close: vi.fn(async () => undefined),
  };
  vi.spyOn(
    target as unknown as { getConnection(): Promise<unknown> },
    "getConnection",
  ).mockResolvedValue(connection);
  return connection;
}

describe("Oracle LOB binds", () => {
  const large = "x".repeat(5000);

  it("binds large CLOB, BLOB, JSON, XML and SDO values as LOBs", () => {
    const oracle = driver();
    expect(
      oracle.buildOriginalValueComparisonWithParams(
        oracle.column("DOC", "CLOB"),
        large,
        3,
      ),
    ).toEqual({
      sql: 'DBMS_LOB.COMPARE("DOC", TO_CLOB(:3)) = 0',
      params: [{ type: oracledb.DB_TYPE_CLOB, val: large }],
    });
    const bytes = Buffer.alloc(2500, 1);
    expect(
      oracle.buildOriginalValueComparisonWithParams(
        oracle.column("BIN", "BLOB"),
        bytes,
        2,
      ),
    ).toEqual({
      sql: 'DBMS_LOB.COMPARE("BIN", :2) = 0',
      params: [{ type: oracledb.DB_TYPE_BLOB, val: bytes }],
    });
    expect(
      oracle.buildOriginalValueComparisonWithParams(
        oracle.column("GEOM", "SDO_GEOMETRY"),
        large,
        1,
      )?.params,
    ).toEqual([{ type: oracledb.DB_TYPE_CLOB, val: large }]);
    expect(
      oracle.buildOriginalValueComparisonWithParams(
        oracle.column("J", "JSON"),
        `{"v":"${large}"}`,
        1,
      )?.params,
    ).toEqual([{ type: oracledb.DB_TYPE_CLOB, val: `{"v":"${large}"}` }]);
    const xml = oracle.column("X", "XMLTYPE");
    expect(
      oracle.buildMutationValueExpr(xml, `<a>${large}</a>`, "update", null, 1),
    ).toMatchObject({
      sql: "XMLTYPE(:1)",
      params: [{ type: oracledb.DB_TYPE_CLOB, val: `<a>${large}</a>` }],
    });
    expect(
      oracle.buildOriginalValueComparisonWithParams(xml, `<a>${large}</a>`, 1)
        ?.params,
    ).toEqual([{ type: oracledb.DB_TYPE_CLOB, val: `<a>${large}</a>` }]);
  });

  it("binds multibyte-safe CLOB thresholds as LOBs", () => {
    const oracle = driver();
    const text = "x".repeat(1500);
    expect(
      oracle.buildOriginalValueComparisonWithParams(
        oracle.column("DOC", "CLOB"),
        text,
        1,
      )?.params,
    ).toEqual([{ type: oracledb.DB_TYPE_CLOB, val: text }]);
  });

  it("keeps small LOB values as plain binds", () => {
    const oracle = driver();
    expect(
      oracle.buildOriginalValueComparisonWithParams(
        oracle.column("DOC", "CLOB"),
        "small",
        1,
      )?.params,
    ).toEqual(["small"]);
  });

  it("binds large CLOB and BLOB filter values as LOBs", () => {
    const oracle = driver();
    const clob = oracle.column("DOC", "CLOB");
    expect(oracle.buildFilterCondition(clob, "eq", large, 1)).toEqual({
      sql: 'NVL(DBMS_LOB.COMPARE("DOC", TO_CLOB(:1)), 1) = 0',
      params: [{ type: oracledb.DB_TYPE_CLOB, val: large }],
    });
    const blob = oracle.column("BIN", "BLOB");
    const hex = `0x${"ab".repeat(2500)}`;
    expect(oracle.buildFilterCondition(blob, "eq", hex, 1)?.params).toEqual([
      {
        type: oracledb.DB_TYPE_BLOB,
        val: Buffer.from("ab".repeat(2500), "hex"),
      },
    ]);
  });

  it("renders typed binds as literals in previews", () => {
    const oracle = driver();
    const doc = oracle.column("DOC", "CLOB");
    const update = buildUpdateRowSql(
      oracle,
      "",
      "APP",
      "T",
      { DOC: "pk" },
      { DOC: "next" },
      [{ ...doc, isPrimaryKey: true }],
      { DOC: large },
    );
    if (!update) throw new Error("Expected update SQL");
    const preview = oracle.materializePreviewSql(update.sql, update.params);
    expect(preview).toContain("TO_CLOB('xxx");
    expect(preview).not.toContain("[object Object]");
    expect(preview).not.toContain('"val"');
  });
});

describe("Oracle INTERVAL filters", () => {
  it("compares intervals natively instead of against CAST text", () => {
    const oracle = driver();
    expect(
      oracle.buildFilterCondition(
        oracle.column("DS", "INTERVAL DAY(2) TO SECOND(6)"),
        "eq",
        "1 02:03:04.5",
        1,
      ),
    ).toEqual({ sql: '"DS" = TO_DSINTERVAL(:1)', params: ["1 02:03:04.5"] });
    expect(
      oracle.buildFilterCondition(
        oracle.column("YM", "INTERVAL YEAR(2) TO MONTH"),
        "neq",
        "-1-02",
        4,
      ),
    ).toEqual({ sql: '"YM" <> TO_YMINTERVAL(:4)', params: ["-1-02"] });
  });

  it("rejects malformed interval filter text before it reaches Oracle", () => {
    const oracle = driver();
    const ds = oracle.column("DS", "INTERVAL DAY(2) TO SECOND(6)");
    const ym = oracle.column("YM", "INTERVAL YEAR(2) TO MONTH");
    for (const value of [
      "1 02:03:04.5",
      "-3 4:05:06",
      "2 1:2:3",
      "P1DT2H3M4.5S",
    ]) {
      expect(oracle.normalizeFilterValue(ds, "eq", value)).toBe(value);
    }
    for (const value of ["1-02", "-10-3", "P1Y2M"]) {
      expect(oracle.normalizeFilterValue(ym, "neq", value)).toBe(value);
    }
    expect(() => oracle.normalizeFilterValue(ds, "eq", "1 day")).toThrow(
      "[RapiDB Filter] Column DS expects a valid Oracle interval value.",
    );
    expect(() => oracle.normalizeFilterValue(ym, "eq", "1 02:03:04")).toThrow(
      TypeError,
    );
    expect(oracle.normalizeFilterValue(ds, "like", "1 day")).toBe("1 day");
  });
});

describe("Oracle NUMBER and FLOAT values", () => {
  it("adds a leading zero to unconstrained fractional NUMBER text", () => {
    const handler = (
      driver() as unknown as {
        _fetchTypeHandler(meta: unknown): {
          converter(value: unknown): unknown;
        };
      }
    )._fetchTypeHandler({
      dbType: oracledb.DB_TYPE_NUMBER,
      precision: 126,
      scale: -127,
    });
    expect(handler.converter(".5")).toBe("0.5");
    expect(handler.converter("-.25")).toBe("-0.25");
    expect(handler.converter("12.5")).toBe("12.5");
  });

  it("binds FLOAT input as exact decimal text and verifies it canonically", () => {
    const oracle = driver();
    const float = oracle.column("F", "FLOAT(126)");
    expect(oracle.coerceInputValue(" 1.2345678901234567890123 ", float)).toBe(
      "1.2345678901234567890123",
    );
    expect(
      oracle.coerceInputValue("1.5", oracle.column("B", "BINARY_DOUBLE")),
    ).toBe(1.5);
    for (const [expected, persisted] of [
      ["0.5", ".5"],
      ["1.50", "1.5"],
      ["1e3", "1000"],
      ["-0.25", "-.25"],
    ]) {
      expect(
        oracle.checkPersistedEdit(float, expected, {
          persistedValue: persisted,
        })?.ok,
      ).toBe(true);
    }
    expect(
      oracle.checkPersistedEdit(float, "1.25", { persistedValue: "1.2" })?.ok,
    ).toBe(false);
  });

  it("rejects non-decimal FLOAT input with a friendly error", () => {
    const oracle = driver();
    const float = oracle.column("F", "FLOAT(126)");
    for (const value of ["0x10", "0b1", "0o7", "Infinity", "1e"]) {
      expect(() => oracle.coerceInputValue(value, float)).toThrow(
        'Column "F" expects a numeric value.',
      );
    }
    for (const value of ["+1.", ".5", "-2.5E-3", "7"]) {
      expect(oracle.coerceInputValue(value, float)).toBe(value);
    }
  });

  it("verifies FLOAT(54..125) at the digits Oracle retains", () => {
    const oracle = driver();
    const float = oracle.column("F", "FLOAT(60)");
    expect(
      oracle.checkPersistedEdit(float, "0.1234567890123456789", {
        persistedValue: "0.123456789012345679",
      })?.ok,
    ).toBe(true);
    expect(
      oracle.checkPersistedEdit(float, "0.25", { persistedValue: "0.24" })?.ok,
    ).toBe(false);
  });
});

describe("Oracle session setup", () => {
  afterEach(() => vi.useRealTimers());

  it("keeps idle sessions warm without requiring a background refill", async () => {
    vi.useFakeTimers();
    const oracle = driver();
    const pool = {
      connectionsOpen: 1,
      connectionsInUse: 0,
      getConnection: async () => ({ ping: vi.fn(), close: vi.fn() }),
    };
    // Select the promise overload rather than the callback overload.
    const client: {
      createPool(options: oracledb.PoolAttributes): Promise<oracledb.Pool>;
    } = oracledb;
    const create = vi
      .spyOn(client, "createPool")
      .mockResolvedValueOnce(pool as unknown as oracledb.Pool);
    try {
      await oracle.connect();
      expect(create).toHaveBeenCalledWith(
        expect.objectContaining({ poolMin: 0, poolTimeout: 120 }),
      );
      vi.advanceTimersByTime(240_000);
      pool.connectionsOpen = 0;
      expect(oracle.isConnected()).toBe(true);
    } finally {
      create.mockRestore();
    }
  });

  it.each([
    ["ORA-00001", 1, true],
    ["ORA-01013", 1013, true],
    ["NJS-500", undefined, false],
  ] as const)("reports connectivity after dropping a session on %s", async (code, errorNum, connected) => {
    vi.useFakeTimers();
    const oracle = driver();
    const connection = mockPool(oracle, (sql) => {
      if (sql.startsWith("ALTER SESSION")) return {};
      throw Object.assign(new Error(code), { code, errorNum });
    });
    const { pool } = connection;
    if (!connected) connection.rollback.mockRejectedValue(new Error(code));
    connection.close.mockImplementation(async (options) => {
      if (options?.drop) pool.connectionsOpen = 0;
    });
    let answerPing = () => {};
    connection.ping.mockImplementation(
      () =>
        new Promise<undefined>((resolve) => {
          answerPing = () => resolve(undefined);
        }),
    );

    await expect(oracle.query("INSERT INTO T VALUES (1)")).rejects.toThrow(
      code,
    );
    expect(pool.connectionsOpen).toBe(0);
    expect(oracle.isConnected()).toBe(connected);
    // An unanswered drop makes one replacement attempt, never a retry loop.
    await vi.advanceTimersByTimeAsync(240_000);
    expect(pool.getConnection).toHaveBeenCalledTimes(connected ? 1 : 2);
    expect(oracle.isConnected()).toBe(connected);
    answerPing();
    await vi.waitFor(() => expect(oracle.isConnected()).toBe(true));
  });

  it("clears a loss with a session checked out after it, unless a newer loss follows", async () => {
    const oracle = driver();
    let answerSetup = () => {};
    let loseDuringSetup = false;
    const connection = mockPool(oracle, (sql) => {
      if (!sql.startsWith("ALTER SESSION")) return { rows: [] };
      if (!loseDuringSetup) return {};
      return new Promise((resolve) => {
        answerSetup = () => resolve({});
      });
    });
    const { pool } = connection;
    const refused = () =>
      Object.assign(new Error("listener unavailable"), { code: "NJS-511" });
    for (const newerLoss of [false, true]) {
      loseDuringSetup = newerLoss;
      // The pool is full: the query waits for a session while another
      // operation's checkout confirms a loss.
      let handOut = () => {};
      pool.getConnection.mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            handOut = () => resolve(connection);
          }),
      );
      pool.getConnection.mockRejectedValueOnce(refused());
      const queued = oracle.query("SELECT 1 FROM DUAL");
      await expect(oracle.query("SELECT 2 FROM DUAL")).rejects.toThrow(
        "listener unavailable",
      );
      expect(oracle.isConnected()).toBe(false);
      handOut();
      if (newerLoss) {
        await vi.waitFor(() =>
          expect(connection.execute).toHaveBeenLastCalledWith(
            expect.stringMatching(/^ALTER SESSION/),
          ),
        );
        pool.getConnection.mockRejectedValueOnce(refused());
        await expect(oracle.query("SELECT 3 FROM DUAL")).rejects.toThrow();
        loseDuringSetup = false;
        answerSetup();
      }
      await queued;
      expect(oracle.isConnected()).toBe(!newerLoss);
      if (newerLoss) {
        await oracle.query("SELECT 4 FROM DUAL");
        expect(oracle.isConnected()).toBe(true);
      }
    }
  });

  it("looks past dead pooled sessions when it checks a loss, but opens only one", async () => {
    for (const reachable of [true, false]) {
      const oracle = driver();
      const connection = mockPool(oracle, (sql) => {
        if (sql.startsWith("ALTER SESSION")) return {};
        throw Object.assign(new Error("NJS-500"), { code: "NJS-500" });
      });
      const { pool } = connection;
      const lost = new Error("NJS-500");
      connection.rollback.mockRejectedValue(lost);
      pool.connectionsOpen = 2;
      // The cut also killed the free session; its release removes it.
      connection.close.mockImplementation(async () => {
        pool.connectionsOpen--;
      });
      connection.ping.mockRejectedValueOnce(lost);
      if (!reachable) connection.ping.mockRejectedValue(lost);
      await expect(oracle.query("SELECT 1 FROM DUAL")).rejects.toThrow();
      await vi.waitFor(() => expect(connection.ping).toHaveBeenCalledTimes(2));
      await new Promise((resolve) => setImmediate(resolve));
      expect(oracle.isConnected()).toBe(reachable);
      expect(connection.ping).toHaveBeenCalledTimes(2);
    }
  });

  it("counts a cancelled transaction as connected only when its rollback answered", async () => {
    for (const rollbackAnswered of [true, false]) {
      const oracle = driver();
      const ac = new AbortController();
      const connection = mockPool(oracle, (sql) => {
        if (sql.startsWith("ALTER SESSION")) return {};
        ac.abort();
        throw Object.assign(new Error("ORA-01013"), {
          code: "ORA-01013",
          errorNum: 1013,
        });
      });
      const { pool } = connection;
      if (!rollbackAnswered) {
        connection.rollback.mockRejectedValue(new Error("NJS-500"));
        // The replacement session fails too: the loss stays.
        connection.ping.mockRejectedValue(new Error("NJS-500"));
      }
      connection.close.mockImplementation(async (options) => {
        if (options?.drop) pool.connectionsOpen = 0;
      });
      await expect(
        oracle.runTransaction([{ sql: "INSERT INTO T VALUES (1)" }], {
          signal: ac.signal,
          deadline: Number.POSITIVE_INFINITY,
        }),
      ).rejects.toThrow();
      expect(connection.close).toHaveBeenCalledWith({ drop: true });
      expect(oracle.isConnected()).toBe(rollbackAnswered);
    }
  });

  it("retains only checked generated reads after a successful read-only rollback", async () => {
    const oracle = driver();
    let plain = true;
    const connection = Object.assign(
      mockPool(oracle, (sql) => ({
        outBinds: { plain: "7:1" },
        rows: sql.includes("FROM all_tab_cols")
          ? [
              {
                COLUMN_NAME: "ID",
                DATA_TYPE: "NUMBER",
                DATA_TYPE_OWNER: null,
                VIRTUAL_COLUMN: "NO",
                BASE_TABLE: 1,
              },
            ]
          : sql.includes("SYS.USER_POLICIES") && plain
            ? [[1]]
            : [],
      })),
      { transactionInProgress: false, _impl: {} },
    );
    const columns = await oracle.describeColumns("", "APP", "T");
    connection.close.mockClear();
    const options = {
      readOnly: true,
      [TABLE_PROJECTION]: "number",
      ...generatedTableReadOptions(columns),
    } as const;
    const sql = 'SELECT COUNT(*) FROM "APP"."T"';
    await oracle.query(sql, [], options);
    expect(connection.rollback).toHaveBeenCalledBefore(connection.close);
    expect(connection.close).toHaveBeenLastCalledWith();
    // The source check reads the current dictionary, after the read-only
    // transaction: inside it Oracle answers as of the transaction start.
    const check = connection.execute.mock.calls.findIndex(([text]) =>
      text.includes("SYS.USER_POLICIES"),
    );
    expect(connection.execute.mock.invocationCallOrder[check]).toBeGreaterThan(
      connection.rollback.mock.invocationCallOrder[0],
    );
    plain = false;
    await oracle.query(sql, [], options);
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
    plain = true;
    await oracle.query(sql, [], { readOnly: true, requestToken: 1 });
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
    await expect(
      oracle.query(`${sql} WHERE 1 = :1`, [1], { readOnly: true }),
    ).rejects.toThrow(/Read-only/);
    await expect(
      oracle.query(`${sql} WHERE 1 = :2`, [1], options),
    ).rejects.toThrow(/Read-only/);
    await expect(
      oracle.query(`${sql} WHERE 1 = :1; COMMIT`, [1], options),
    ).rejects.toThrow(/Read-only/);
    connection.rollback.mockRejectedValueOnce(new Error("rollback failed"));
    await expect(oracle.query(sql, [], options)).rejects.toThrow(
      "rollback failed",
    );
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
  });

  it("skips describe for a generated count and commits only if a transaction started", async () => {
    const oracle = driver();
    const getStatementInfo = vi.fn(async () => ({}));
    const connection = Object.assign(
      mockPool(oracle, () => ({})),
      {
        transactionInProgress: false,
        getStatementInfo,
      },
    );
    const sql = "SELECT COUNT(*) AS cnt FROM t";
    await oracle.query(sql, [], { [TABLE_PROJECTION]: "number" });
    expect(getStatementInfo).not.toHaveBeenCalled();
    expect(connection.commit).not.toHaveBeenCalled();
    connection.transactionInProgress = true;
    await oracle.query(sql, [], { [TABLE_PROJECTION]: "number" });
    expect(connection.commit).toHaveBeenCalledOnce();
    connection.transactionInProgress = false;
    await oracle.query(sql, [], { requestToken: 1 });
    expect(getStatementInfo).toHaveBeenCalledOnce();
    expect(connection.commit).toHaveBeenCalledTimes(2);
  });

  it("reads ordinary key metadata without probing object or collection dictionaries", async () => {
    const oracle = driver();
    const connection = mockPool(oracle, (sql) => ({
      rows: sql.includes("FROM all_tab_cols")
        ? [{ COLUMN_NAME: "ID", DATA_TYPE: "NUMBER", DATA_TYPE_OWNER: null }]
        : sql.includes("cols.position")
          ? [
              { COLUMN_NAME: "ID", CONSTRAINT_TYPE: "P", POSITION: 1 },
              { COLUMN_NAME: "ID", CONSTRAINT_TYPE: "R", POSITION: 2 },
            ]
          : [],
    }));
    expect(await oracle.describeTable("", "APP", "T")).toMatchObject([
      {
        name: "ID",
        isPrimaryKey: true,
        primaryKeyOrdinal: 1,
        isForeignKey: true,
      },
    ]);
    expect(connection.execute).toHaveBeenCalledTimes(5);
  });

  it("forces '.' as the decimal separator for string number binds", async () => {
    const oracle = driver();
    const connection = mockPool(oracle, () => ({ rows: [] }));
    await oracle.listDatabases();
    const setup = connection.execute.mock.calls.filter(([sql]) =>
      sql.startsWith("ALTER SESSION"),
    );
    expect(setup).toHaveLength(1);
    expect(setup[0][0]).toContain("NLS_TIMESTAMP_FORMAT");
    expect(setup[0][0]).toContain("NLS_TIMESTAMP_TZ_FORMAT");
    expect(
      connection.execute.mock.calls.some(([sql]) =>
        /ALTER SESSION SET .*NLS_NUMERIC_CHARACTERS = '\.,'/.test(sql),
      ),
    ).toBe(true);
  });

  it("drops pooled sessions after user SQL that alters session state", async () => {
    const oracle = driver();
    const connection = mockPool(oracle, () => ({}));
    // node-oracledb 6.10 Thin ignores drop; only a failed health check
    // keeps the pool from handing the session out again.
    const impl = { isHealthy: () => true };
    Object.assign(connection, { thin: true, _impl: impl });
    const { pool } = connection;
    connection.close.mockImplementation(async () => {
      pool.connectionsOpen = 0;
      expect(oracle.isConnected()).toBe(true);
    });
    await oracle.query("ALTER SESSION SET CURRENT_SCHEMA = OTHER");
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
    expect(impl.isHealthy()).toBe(false);
    expect(oracle.isConnected()).toBe(true);
    // Only a confirmed loss marks the driver; the connection manager's own
    // check decides about a timeout.
    pool.getConnection.mockRejectedValueOnce(
      Object.assign(new Error("connect timeout"), { code: "NJS-510" }),
    );
    await expect(oracle.query("SELECT 1 FROM DUAL")).rejects.toThrow(
      "connect timeout",
    );
    expect(oracle.isConnected()).toBe(true);
    pool.getConnection.mockRejectedValueOnce(
      Object.assign(new Error("listener unavailable"), { code: "NJS-511" }),
    );
    await expect(oracle.query("SELECT 1 FROM DUAL")).rejects.toThrow(
      "listener unavailable",
    );
    expect(oracle.isConnected()).toBe(false);
    await oracle.query("SELECT 1 FROM DUAL");
    expect(oracle.isConnected()).toBe(true);
  });

  // A procedure, a function in a SELECT or a trigger can change NLS, roles,
  // contexts or package state without any trace in the SQL text.
  it.each([
    "BEGIN set_nls_date_format; END;",
    "SELECT pkg.bump FROM dual",
    "UPDATE t SET c = 1",
  ])("drops the pooled session after user SQL: %s", async (sql) => {
    const oracle = driver();
    const connection = mockPool(oracle, () => ({ rows: [], rowsAffected: 1 }));
    await oracle.query(sql, [], { requestToken: 1 });
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
    expect(oracle.isConnected()).toBe(true);
  });

  it("drops the session after a table edit, whose triggers can change its state", async () => {
    const oracle = driver();
    const connection = mockPool(oracle, () => ({ rowsAffected: 1 }));
    await oracle.runTransaction([{ sql: "UPDATE T SET C = 1" }]);
    expect(connection.commit).toHaveBeenCalledBefore(connection.close);
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
    expect(oracle.isConnected()).toBe(true);
    // The row lock reads a view or a policy function before any DML.
    connection.close.mockClear();
    const oracleDeleteRowLock = { sql: "SELECT 1 FROM T FOR UPDATE" };
    await expect(
      oracle.runTransaction([
        {
          sql: "DELETE FROM T",
          oracleDeleteRowLock: { ...oracleDeleteRowLock, params: [] },
        },
      ]),
    ).rejects.toThrow();
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
    // An unanswered rollback is a loss, as after a query.
    connection.commit.mockRejectedValueOnce(new Error("NJS-500"));
    connection.rollback.mockRejectedValueOnce(new Error("NJS-500"));
    connection.ping.mockRejectedValue(new Error("NJS-500"));
    await expect(
      oracle.runTransaction([{ sql: "UPDATE T SET C = 1" }]),
    ).rejects.toThrow();
    expect(oracle.isConnected()).toBe(false);
  });

  it("restores the DBMS_METADATA transform that a DDL read changes in its session", async () => {
    const oracle = driver();
    const connection = mockPool(oracle, (sql) => {
      if (resetFails && sql.includes("'DEFAULT'")) throw new Error("ORA-01013");
      return { rows: [{ DDL: "CREATE SEQUENCE S" }] };
    });
    const impl = { isHealthy: () => true };
    Object.assign(connection, { thin: true, _impl: impl });
    let resetFails = false;
    await oracle.getObjectDefinition("", "APP", "S", "sequence");
    const calls = connection.execute.mock.calls.map(([sql]) => sql);
    expect(calls.at(-2)).toContain("GET_DDL");
    expect(calls.at(-1)).toContain("'DEFAULT', TRUE");
    expect(impl.isHealthy()).toBe(true);
    resetFails = true;
    await oracle.getObjectDefinition("", "APP", "S", "sequence");
    expect(impl.isHealthy()).toBe(false);
  });

  // Counts sessions like the Thin pool: a new one opens only without a free
  // one, and `drop` closes it.
  function countingPool(oracle: OracleDriver) {
    const connection = mockPool(oracle, () => ({ rowsAffected: 1 }));
    const pool = Object.assign(connection.pool, { poolMax: 5, logons: 0 });
    const logon = vi.fn(async () => undefined);
    pool.getConnection.mockImplementation(async () => {
      if (pool.connectionsOpen === pool.connectionsInUse) {
        pool.logons++;
        await logon();
        pool.connectionsOpen++;
      }
      pool.connectionsInUse++;
      return connection;
    });
    connection.close.mockImplementation(async (options) => {
      pool.connectionsInUse--;
      if (options?.drop) pool.connectionsOpen--;
    });
    return { connection, pool, logon };
  }

  describe("replacement session", () => {
    it("opens in the background only for a user who keeps running queries", async () => {
      vi.useFakeTimers();
      const oracle = driver();
      const { pool } = countingPool(oracle);
      await oracle.query("SELECT 1 FROM DUAL");
      await vi.advanceTimersByTimeAsync(130_000);
      expect(pool).toMatchObject({ logons: 0, connectionsOpen: 0 });
      await oracle.query("SELECT 2 FROM DUAL");
      await vi.advanceTimersByTimeAsync(1_000);
      expect(pool).toMatchObject({ logons: 1, connectionsOpen: 0 });
      // The third query opens its own session and one for the fourth.
      await oracle.query("SELECT 3 FROM DUAL");
      await vi.advanceTimersByTimeAsync(1_000);
      expect(pool).toMatchObject({ logons: 3, connectionsOpen: 1 });
      await oracle.query("SELECT 4 FROM DUAL");
      expect(pool).toMatchObject({ logons: 4 });
    });

    it("serves the refresh after a table edit without a second logon", async () => {
      const oracle = driver();
      const { pool, logon } = countingPool(oracle);
      let opened = () => {};
      logon.mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            opened = () => resolve(undefined);
          }),
      );
      await oracle.runTransaction([
        { sql: "UPDATE T SET C = 1" },
        { sql: "UPDATE T SET C = 2" },
      ]);
      // Still opening: the refresh waits for it instead of opening another.
      const refresh = oracle.listDatabases();
      opened();
      await refresh;
      expect(pool).toMatchObject({ logons: 1, connectionsOpen: 1 });
    });

    it("makes one attempt, without marking a loss when it fails", async () => {
      const oracle = driver();
      const { pool, logon } = countingPool(oracle);
      logon.mockRejectedValueOnce(
        Object.assign(new Error("refused"), { code: "NJS-511" }),
      );
      await oracle.runTransaction([{ sql: "UPDATE T SET C = 1" }]);
      await vi.waitFor(() => expect(logon).toHaveBeenCalledOnce());
      await new Promise((resolve) => setImmediate(resolve));
      expect(pool.logons).toBe(1);
      expect(oracle.isConnected()).toBe(true);
      // The next operation makes its own attempt.
      await oracle.listDatabases();
      expect(pool.logons).toBe(2);
    });

    it("does not fail an operation that waited for it", async () => {
      const oracle = driver();
      const { pool, logon } = countingPool(oracle);
      let fail = () => {};
      logon.mockImplementationOnce(
        () =>
          new Promise((_resolve, reject) => {
            fail = () => reject(new Error("reset"));
          }),
      );
      await oracle.runTransaction([{ sql: "UPDATE T SET C = 1" }]);
      const refresh = oracle.listDatabases();
      fail();
      await refresh;
      expect(pool.logons).toBe(2);
    });

    it("is not handed to the pool of a new connection", async () => {
      const oracle = driver();
      const { logon } = countingPool(oracle);
      logon.mockImplementationOnce(() => new Promise(() => {}));
      await oracle.runTransaction([{ sql: "UPDATE T SET C = 1" }]);
      expect(logon).toHaveBeenCalledOnce();
      const { pool } = mockPool(oracle, () => ({}));
      pool.connectionsInUse = 1;
      await oracle.listDatabases();
      expect(pool.getConnection).toHaveBeenCalledOnce();
    });
  });

  it("tries again while the listener has no free handler, for a limited time", async () => {
    vi.useFakeTimers();
    const oracle = driver();
    const { pool, logon } = countingPool(oracle);
    pool.connectionsOpen = 0;
    const busy = Object.assign(
      new Error(
        "NJS-511: connection to listener at host db port 1521 was refused. (CONNECTION_ID=x)\nCause: ORA-12516",
      ),
      { code: "NJS-511" },
    );
    logon.mockRejectedValueOnce(busy).mockRejectedValueOnce(busy);
    const served = oracle.listDatabases();
    await vi.advanceTimersByTimeAsync(1_000);
    await served;
    expect(pool.logons).toBe(3);

    pool.connectionsOpen = 0;
    logon.mockRejectedValue(busy);
    const refused = expect(oracle.listDatabases()).rejects.toThrow("ORA-12516");
    await vi.advanceTimersByTimeAsync(5_000);
    await refused;
    expect(oracle.isConnected()).toBe(true);

    const waiting = expect(oracle.listDatabases()).rejects.toThrow("closed");
    await oracle.disconnect();
    await waiting;
    const { logons } = pool;
    await vi.advanceTimersByTimeAsync(5_000);
    expect(pool.logons).toBe(logons);
  });

  describe("a logon without an answer", () => {
    function hangingPools(oracle: OracleDriver) {
      vi.useFakeTimers();
      const first = countingPool(oracle);
      let answer = () => {};
      first.logon.mockImplementation(
        () =>
          new Promise((resolve) => {
            answer = () => resolve(undefined);
          }),
      );
      const second = countingPool(driver());
      first.pool.connectionsOpen = second.pool.connectionsOpen = 0;
      const client: {
        createPool(options: oracledb.PoolAttributes): Promise<oracledb.Pool>;
      } = oracledb;
      const create = vi
        .spyOn(client, "createPool")
        .mockResolvedValue(second.pool as unknown as oracledb.Pool);
      onTestFinished(() => create.mockRestore());
      const close = vi.fn(async () => undefined);
      for (const { pool } of [first, second]) Object.assign(pool, { close });
      return { first, second, create, close, answer: () => answer() };
    }

    it("holds up neither the operation that asked for it nor the others", async () => {
      const oracle = driver();
      const { first, second, create } = hangingPools(oracle);
      const operations = Promise.all([
        oracle.listDatabases(),
        oracle.listDatabases(),
      ]);
      await vi.advanceTimersByTimeAsync(1_000);
      await operations;
      await oracle.listDatabases();
      expect(create).toHaveBeenCalledOnce();
      expect(first.pool.logons).toBe(2);
      expect(second.pool).toMatchObject({ logons: 1, connectionsInUse: 0 });
    });

    it("does not hold up the operation after an edit, however old it is", async () => {
      const oracle = driver();
      const { first, second } = hangingPools(oracle);
      first.pool.connectionsOpen = 1;
      await oracle.runTransaction([{ sql: "UPDATE T SET C = 1" }]);
      await vi.advanceTimersByTimeAsync(60_000);
      // Nobody waits for it, so nothing more is opened.
      expect(second.pool.logons).toBe(0);
      const next = oracle.listDatabases();
      await vi.advanceTimersByTimeAsync(0);
      await next;
      expect(second.pool.logons).toBe(1);
      expect(oracle.isConnected()).toBe(true);
    });

    it("still serves the operation when the server was only slow", async () => {
      const oracle = driver();
      const { first, second, answer } = hangingPools(oracle);
      second.logon.mockImplementation(() => new Promise(() => {}));
      const slow = oracle.listDatabases();
      await vi.advanceTimersByTimeAsync(1_500);
      answer();
      await slow;
      expect(first.pool).toMatchObject({ logons: 1, connectionsInUse: 0 });
    });

    it("still serves the operation when only the second logon fails", async () => {
      const oracle = driver();
      const { first, second, answer } = hangingPools(oracle);
      second.logon.mockRejectedValue(new Error("reset"));
      const slow = oracle.listDatabases();
      await vi.advanceTimersByTimeAsync(3_000);
      answer();
      await slow;
      expect(first.pool.connectionsInUse).toBe(0);
      // Nor does a first logon that never ends hide the failure for long.
      const failed = expect(oracle.listDatabases()).rejects.toThrow("reset");
      await vi.advanceTimersByTimeAsync(5_000);
      await failed;
    });

    it("leaves nothing of a pool it replaced, and tries again when it could not", async () => {
      const oracle = driver();
      const { first, second, create, close } = hangingPools(oracle);
      create.mockRejectedValueOnce(new Error("no pool"));
      const failed = expect(oracle.listDatabases()).rejects.toThrow("no pool");
      await vi.advanceTimersByTimeAsync(1_000);
      await failed;
      expect(close).not.toHaveBeenCalled();
      // Released while the next pool was being created.
      create.mockImplementationOnce(async () => {
        first.pool.connectionsOpen = 1;
        return second.pool as unknown as oracledb.Pool;
      });
      const next = oracle.listDatabases();
      await vi.advanceTimersByTimeAsync(0);
      await next;
      expect(first.pool.connectionsOpen).toBe(0);
      expect(close).toHaveBeenCalledOnce();
    });

    it("replaces a limited number of pools whose logon never ends", async () => {
      const oracle = driver();
      const { create, close } = hangingPools(oracle);
      close.mockReturnValue(new Promise(() => {}));
      create.mockImplementation(async () => {
        const { pool, logon } = countingPool(driver());
        logon.mockReturnValue(new Promise(() => {}));
        return Object.assign(pool, {
          connectionsOpen: 0,
          close,
        }) as unknown as oracledb.Pool;
      });
      for (let i = 0; i < 6; i++) {
        void oracle.listDatabases();
        await vi.advanceTimersByTimeAsync(2_000);
      }
      expect(create).toHaveBeenCalledTimes(3);
    });

    it("opens nothing more once disconnected", async () => {
      const oracle = driver();
      const { create } = hangingPools(oracle);
      const waiting = expect(oracle.listDatabases()).rejects.toThrow("closed");
      await oracle.disconnect();
      await waiting;
      await vi.advanceTimersByTimeAsync(5_000);
      expect(create).not.toHaveBeenCalled();
    });
  });

  it("refuses every write to a temporary table before anything is sent", async () => {
    const oracle = new OracleDriver({ ...config, username: "me" });
    const connection = mockPool(oracle, (sql) => ({
      rows: sql.includes("FROM all_tab_cols")
        ? [
            {
              COLUMN_NAME: "ID",
              DATA_TYPE: "NUMBER",
              DATA_TYPE_OWNER: null,
              VIRTUAL_COLUMN: "NO",
              BASE_TABLE: sql.includes("t.temporary, 'Y', 2, 1") ? 2 : 1,
            },
          ]
        : sql.includes("constraint_type IN")
          ? [{ COLUMN_NAME: "ID", POSITION: 1, CONSTRAINT_TYPE: "P" }]
          : [],
    }));
    const columns = await oracle.describeColumns("", "ME", "STAGE");
    const manager = createFakeConnectionManager({
      getDriver: () => oracle,
      getConnection: () => ({ ...config }),
    });
    const service = new TableMutationService(manager as never, {
      getColumns: async () => columns,
    });
    connection.execute.mockClear();
    const scope = [config.id, "", "ME", "STAGE"] as const;
    const reason = /Nothing was .*temporary table.*one script/;
    await expect(
      insertTableRow(service, ...scope, { ID: "1" }),
    ).rejects.toThrow(reason);
    await expect(
      service.prepareDeleteRowsPlan(...scope, [{ ID: 1 }]),
    ).rejects.toThrow(reason);
    expect(
      prepareApplyChangesPlan(
        manager as never,
        ...scope,
        [{ primaryKeys: { ID: 1 }, changes: { ID: "2" } }],
        columns,
      ),
    ).toMatchObject({
      executable: false,
      result: {
        rowOutcomes: [{ message: expect.stringMatching(reason) }],
      },
    });
    expect(connection.execute).not.toHaveBeenCalled();
  });

  it("keeps the session after paging through a plain table of any schema", async () => {
    const oracle = new OracleDriver({ ...config, username: "me" });
    let plain: string | null | Error = "7:1";
    const connection = Object.assign(
      mockPool(oracle, (sql) => {
        if (plain instanceof Error && sql.includes("SYS.ALL_POLICIES"))
          throw plain;
        return {
          outBinds: { plain },
          rows: sql.includes("FROM all_tab_cols")
            ? [
                {
                  COLUMN_NAME: "ID",
                  DATA_TYPE: "NUMBER",
                  DATA_TYPE_OWNER: null,
                  VIRTUAL_COLUMN: "NO",
                  // USER_TABLES cannot see a table of another schema.
                  BASE_TABLE: sql.includes("SYS.ALL_TABLES") ? 1 : 0,
                },
              ]
            : [],
        };
      }),
      {
        _impl: {} as object | undefined,
        transactionInProgress: false,
        getStatementInfo: async () => ({ metaData: [{ name: "ID" }] }),
      },
    );
    const columns = await oracle.describeColumns("", "APP", "T");
    const options = {
      [TABLE_PROJECTION]: "page",
      ...generatedTableReadOptions(columns),
    } as const;
    const sql = 'SELECT "ID" FROM "APP"."T"';
    connection.execute.mockClear();
    await oracle.query(sql, [], options);
    expect(connection.close).toHaveBeenLastCalledWith();
    // One round trip sets the session up and checks the source.
    expect(connection.execute.mock.calls).toEqual([
      [
        expect.stringMatching(/SYS\.ALL_POLICIES[\s\S]*ALTER SESSION/),
        expect.objectContaining({ owner: "APP", name: "T" }),
      ],
      [sql, expect.anything(), expect.anything()],
    ]);
    // The next page needs no more, although it also proves the page before.
    connection.execute.mockClear();
    await oracle.query(sql, [], options);
    expect(connection.close).toHaveBeenLastCalledWith();
    expect(connection.execute).toHaveBeenCalledTimes(2);
    // Without the driver's internals nothing can mark the session: drop it.
    connection._impl = undefined;
    await oracle.query(sql, [], options);
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
    // Since the describe the table became a view or got a policy.
    connection._impl = {};
    plain = null;
    await oracle.query(sql, [], options);
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
    // A hardened database refuses the check: the formats are set without it.
    plain = Object.assign(new Error("ORA-06550"), { errorNum: 6550 });
    await oracle.query(sql, [], options);
    expect(connection.execute.mock.calls.at(-2)).toEqual([
      expect.stringMatching(/^ALTER SESSION/),
    ]);
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
    plain = "7:1";
    // Read-only reuse needs USER_POLICIES, so another schema is not even checked.
    await oracle.query('SELECT COUNT(*) FROM "APP"."T"', [], {
      ...options,
      readOnly: true,
    });
    expect(connection.close).toHaveBeenLastCalledWith({ drop: true });
    expect(
      connection.execute.mock.calls.some(([sql]) =>
        sql.includes("SYS.USER_POLICIES"),
      ),
    ).toBe(false);
  });
});

// Between its check and its read a table can become a view that runs user code.
describe("Oracle session of a finished table read", () => {
  const plainColumns = [
    {
      [REUSABLE_TABLE_COLUMN]: true,
      [TABLE_SOURCE]: { schema: "APP", table: "T" },
    },
  ] as unknown as Parameters<typeof generatedTableReadOptions>[0];
  const read = {
    [TABLE_PROJECTION]: "number",
    ...generatedTableReadOptions(plainColumns),
  } as const;
  const COUNT = 'SELECT COUNT(*) FROM "APP"."T"';

  /** A pool of separate sessions; `check` answers each check of the table. */
  function sessionPool(oracle: OracleDriver, check: () => Promise<string>) {
    const free: unknown[] = [];
    const log: string[] = [];
    let count = 0;
    const pool = {
      poolMax: 5,
      connectionsOpen: 0,
      connectionsInUse: 0,
      close: vi.fn(async () => undefined),
      getConnection: vi.fn(async (): Promise<unknown> => {
        pool.connectionsInUse++;
        if (free.length > 0) return free.pop();
        pool.connectionsOpen++;
        const id = ++count;
        const session = {
          _impl: {},
          transactionInProgress: false,
          execute: async (sql: string, binds?: Record<string, unknown>) => {
            if (!sql.includes("SYS.ALL_POLICIES")) {
              if (!sql.startsWith("ALTER")) log.push(`${id} ${sql}`);
              return { rows: [] };
            }
            const table = await check();
            return {
              outBinds: {
                last: binds?.lastName ? table : null,
                plain: binds?.name ? table : null,
              },
            };
          },
          getStatementInfo: async () => ({}),
          commit: async () => undefined,
          rollback: async () => undefined,
          ping: async () => undefined,
          break: vi.fn(async () => undefined),
          close: async (options?: { drop?: boolean }) => {
            pool.connectionsInUse--;
            if (options?.drop) {
              pool.connectionsOpen--;
              log.push(`${id} dropped`);
            } else free.push(session);
          },
        };
        return session;
      }),
    };
    Object.assign(oracle, { pool });
    return { pool, log };
  }
  const flashbackMode = Object.assign(new Error("ORA-08182: Flashback mode"), {
    code: "ORA-08182",
    errorNum: 8182,
  });

  it.each<[string, () => Promise<string>, boolean]>([
    ["the same table", async () => "7:1", true],
    ["another object or a later DDL", async () => "7:2", false],
    ["left in flashback mode", () => Promise.reject(flashbackMode), false],
  ])("reaches user SQL only when proven: %s", async (_name, answer, kept) => {
    const oracle = driver();
    const check = vi.fn<() => Promise<string>>(async () => "7:1");
    const { log } = sessionPool(oracle, check);
    await oracle.query(COUNT, [], read);
    // Nothing is sent after the read; the next checkout asks.
    expect(check).toHaveBeenCalledOnce();
    check.mockImplementation(answer);
    await oracle.query("SELECT 1 FROM DUAL");
    expect(log.slice(0, -1)).toEqual([
      `1 ${COUNT}`,
      ...(kept ? [] : ["1 dropped"]),
      `${kept ? 1 : 2} SELECT 1 FROM DUAL`,
    ]);
    expect(oracle.isConnected()).toBe(true);
  });

  it("does not serve the next page or a catalog read after a replaced table", async () => {
    const oracle = driver();
    let table = "7:1";
    const { log } = sessionPool(oracle, async () => table);
    await oracle.query(COUNT, [], read);
    table = "8:1";
    await oracle.query(COUNT, [], read);
    table = "9:1";
    await oracle.listDatabases();
    expect(log.map((line) => line.slice(0, 9))).toEqual([
      "1 SELECT ",
      "1 dropped",
      "2 SELECT ",
      "2 dropped",
      "3 SELECT ",
    ]);
  });

  it("sends nothing more when the connection is lost or closed during the check", async () => {
    const lost = driver();
    const check = vi.fn<() => Promise<string>>(async () => "7:1");
    const first = sessionPool(lost, check);
    await lost.query(COUNT, [], read);
    check.mockRejectedValueOnce(
      Object.assign(new Error("NJS-500: connection broken"), {
        code: "NJS-500",
      }),
    );
    await expect(lost.query("DELETE FROM T")).rejects.toThrow("NJS-500");
    expect(first.log).toEqual([`1 ${COUNT}`, "1 dropped"]);

    const closed = driver();
    const second = sessionPool(closed, check);
    await closed.query(COUNT, [], read);
    let stop = (_error: Error) => {};
    check.mockImplementationOnce(
      () =>
        new Promise((_, reject) => {
          stop = reject;
        }),
    );
    const listing = expect(closed.listDatabases()).rejects.toThrow(/closed/i);
    await vi.waitFor(() => expect(check).toHaveBeenCalledTimes(4));
    const disconnecting = closed.disconnect();
    stop(Object.assign(new Error("ORA-01013: cancelled"), { errorNum: 1013 }));
    await Promise.all([listing, disconnecting]);
    expect(second.pool.getConnection).toHaveBeenCalledTimes(2);
  });
});

describe("Oracle trigger DDL", () => {
  it("uses DBMS_METADATA with the trigger owner", async () => {
    const oracle = driver();
    const connection = mockLease(oracle, (sql) => {
      if (sql.includes("FROM all_triggers")) {
        return {
          rows: [
            {
              OWNER: "TRG_OWNER",
              DESCRIPTION: "trg BEFORE INSERT ON t FOR EACH ROW",
              WHEN_CLAUSE: null,
              TRIGGER_BODY: "BEGIN NULL; END;",
            },
          ],
        };
      }
      if (sql.includes("DBMS_METADATA.GET_DDL('TRIGGER'")) {
        return { rows: [{ DDL: "CREATE OR REPLACE TRIGGER native" }] };
      }
      return { rows: [] };
    });
    await expect(oracle.getTriggerDDL("", "APP", "T", "TRG")).resolves.toBe(
      "CREATE OR REPLACE TRIGGER native",
    );
    expect(connection.execute).toHaveBeenCalledWith(
      "SELECT DBMS_METADATA.GET_DDL('TRIGGER', :1, :2) AS ddl FROM dual",
      ["TRG", "TRG_OWNER"],
      expect.anything(),
    );
  });

  it("falls back to DESCRIPTION, WHEN_CLAUSE and TRIGGER_BODY", async () => {
    const oracle = driver();
    mockLease(oracle, (sql) => {
      if (sql.includes("FROM all_triggers")) {
        return {
          rows: [
            {
              OWNER: "TRG_OWNER",
              DESCRIPTION:
                "trg\nBEFORE UPDATE OF amount ON app.t\nREFERENCING NEW AS n\nFOR EACH ROW\n",
              WHEN_CLAUSE: "n.amount > 0",
              TRIGGER_BODY: "BEGIN\n  :n.flag := 1;\nEND;",
            },
          ],
        };
      }
      if (sql.includes("DBMS_METADATA.GET_DDL")) {
        throw new Error("ORA-31603");
      }
      return { rows: [] };
    });
    await expect(oracle.getTriggerDDL("", "APP", "T", "TRG")).resolves.toBe(
      [
        'CREATE OR REPLACE TRIGGER "TRG_OWNER"."TRG"',
        "BEFORE UPDATE OF amount ON app.t",
        "REFERENCING NEW AS n",
        "FOR EACH ROW",
        "WHEN (n.amount > 0)",
        "BEGIN",
        "  :n.flag := 1;",
        "END;",
      ].join("\n"),
    );
  });
});

describe("Oracle national character binds", () => {
  it("binds NCHAR, NVARCHAR2 and NCLOB values in the national character set", () => {
    const oracle = driver();
    expect(
      oracle.coerceInputValue("Привет", oracle.column("N", "NVARCHAR2(20)")),
    ).toEqual({ type: oracledb.DB_TYPE_NVARCHAR, val: "Привет" });
    expect(
      oracle.coerceInputValue("你好", oracle.column("N", "NCHAR(4)")),
    ).toEqual({ type: oracledb.DB_TYPE_NCHAR, val: "你好" });
    const nclob = oracle.column("N", "NCLOB");
    expect(oracle.coerceInputValue("😀", nclob)).toEqual({
      type: oracledb.DB_TYPE_NVARCHAR,
      val: "😀",
    });
    expect(oracle.coerceInputValue("ж".repeat(3000), nclob)).toEqual({
      type: oracledb.DB_TYPE_NCLOB,
      val: "ж".repeat(3000),
    });
    expect(
      oracle.coerceInputValue("plain", oracle.column("V", "VARCHAR2(9)")),
    ).toBe("plain");
  });

  it("binds national character filters and renders N'' previews", () => {
    const oracle = driver();
    const column = oracle.column("N", "NVARCHAR2(20)");
    expect(oracle.buildFilterCondition(column, "like", "ж", 1)).toEqual({
      sql: `UPPER("N") LIKE UPPER(:1) ESCAPE '!'`,
      params: [{ type: oracledb.DB_TYPE_NVARCHAR, val: "%ж%" }],
    });
    expect(
      oracle.materializePreviewSql("SELECT :1 FROM dual", [
        oracle.coerceInputValue("ж", column),
      ]),
    ).toBe("SELECT N'ж' FROM dual");
    expect(
      oracle.formatOutputValue(oracle.coerceInputValue("ж", column), column),
    ).toBe("ж");
  });
});

describe("Oracle empty strings", () => {
  it.each([
    "VARCHAR2(10)",
    "CHAR(3)",
    "NVARCHAR2(10)",
    "CLOB",
  ])("treats '' as NULL for %s", (type) => {
    const oracle = driver();
    const column = oracle.column("C", type);
    expect(oracle.coerceInputValue("", column)).toBeNull();
    expect(
      oracle.checkPersistedEdit(column, "", { persistedValue: null })?.ok,
    ).toBe(true);
    expect(
      oracle.checkPersistedEdit(column, "", { persistedValue: "x" })?.ok,
    ).toBe(false);
  });

  it("compares an empty original value with IS NULL", () => {
    const oracle = driver();
    const id = { ...oracle.column("ID", "NUMBER(10,0)"), isPrimaryKey: true };
    const text = oracle.column("C", "VARCHAR2(10)");
    expect(
      buildUpdateRowSql(
        oracle,
        "",
        "APP",
        "T",
        { ID: "1" },
        { C: "x" },
        [id, text],
        { C: "" },
      )?.sql,
    ).toContain('"C" IS NULL');
  });

  it.each([
    "CLOB",
    "NCLOB",
    "BLOB",
  ])("matches an empty %s original as NULL or zero-length", (type) => {
    const oracle = driver();
    const id = { ...oracle.column("ID", "NUMBER(10,0)"), isPrimaryKey: true };
    const lob = oracle.column("DOC", type);
    const update = buildUpdateRowSql(
      oracle,
      "",
      "APP",
      "T",
      { ID: "1" },
      { DOC: type === "BLOB" ? "0x01" : "x" },
      [id, lob],
      { DOC: "" },
    );
    expect(update?.sql).toContain(
      '("DOC" IS NULL OR DBMS_LOB.GETLENGTH("DOC") = 0)',
    );
    expect(update?.params).toHaveLength(2);
  });

  it.each([
    "0x",
    "\\x",
    Buffer.alloc(0),
  ])("matches an empty-hex BLOB original %s as NULL or zero-length", (original) => {
    const oracle = driver();
    const id = { ...oracle.column("ID", "NUMBER(10,0)"), isPrimaryKey: true };
    const lob = oracle.column("BIN", "BLOB");
    const update = buildUpdateRowSql(
      oracle,
      "",
      "APP",
      "T",
      { ID: "1" },
      { BIN: "0x01" },
      [id, lob],
      { BIN: original },
    );
    expect(update?.sql).toContain(
      '("BIN" IS NULL OR DBMS_LOB.GETLENGTH("BIN") = 0)',
    );
    expect(update?.params).toEqual([Buffer.from([1]), "1"]);
  });
});

describe("Oracle catalog metadata", () => {
  it("still selects from a table without columns, so that Oracle says it is gone", () => {
    expect(new OracleDriver(config).buildTableDataProjection([])).toBe("*");
  });

  it("lists invalid objects", async () => {
    const oracle = driver();
    const connection = mockLease(oracle, (sql) =>
      sql.includes("FROM all_objects")
        ? { rows: [{ OBJECT_NAME: "BROKEN_VIEW", OBJECT_TYPE: "VIEW" }] }
        : { rows: [] },
    );
    await expect(oracle.listObjects("", "APP")).resolves.toEqual([
      { schema: "APP", name: "BROKEN_VIEW", type: "view" },
    ]);
    const objectSql = connection.execute.mock.calls.find(([sql]) =>
      sql.includes("FROM all_objects"),
    )?.[0];
    expect(objectSql).not.toMatch(/status/i);
  });

  it("falls back to SEARCH_CONDITION before 12.2 and hides generated NOT NULL checks", async () => {
    const oracle = driver();
    const connection = mockLease(oracle, (sql) => {
      if (sql.includes("search_condition_vc")) {
        throw new Error('ORA-00904: "SEARCH_CONDITION_VC": invalid identifier');
      }
      if (sql.includes("AS search_condition")) {
        return {
          rows: [
            {
              CONSTRAINT_NAME: "CK_AMOUNT",
              GENERATED: "USER NAME",
              SEARCH_CONDITION: "amount > 0",
            },
            {
              CONSTRAINT_NAME: "SYS_C001",
              GENERATED: "GENERATED NAME",
              SEARCH_CONDITION: '"ID" IS NOT NULL',
            },
          ],
        };
      }
      return { rows: [] };
    });
    await expect(oracle.getConstraints("", "APP", "T")).resolves.toEqual([
      {
        name: "CK_AMOUNT",
        kind: "check",
        columns: [],
        checkExpression: "amount > 0",
        source: "catalog",
      },
    ]);
    expect(connection.close).toHaveBeenCalledTimes(1);
  });

  it("reads constraints on a single pooled connection", async () => {
    const oracle = driver();
    let leased = 0;
    const connection = {
      execute: vi.fn(async (sql: string) =>
        sql.includes("fk.constraint_type = 'R'")
          ? {
              rows: [
                {
                  CONSTRAINT_NAME: "FK_PARENT",
                  COLUMN_NAME: "PARENT_ID",
                  R_OWNER: "APP",
                  R_TABLE_NAME: "PARENT",
                  R_COLUMN_NAME: "ID",
                },
              ],
            }
          : { rows: [] },
      ),
      close: vi.fn(async () => {
        leased--;
      }),
    };
    vi.spyOn(
      oracle as unknown as { getConnection(): Promise<unknown> },
      "getConnection",
    ).mockImplementation(async () => {
      if (leased >= 1) throw new Error("pool exhausted");
      leased++;
      return connection;
    });
    await expect(oracle.getConstraints("", "APP", "T")).resolves.toEqual([
      {
        name: "FK_PARENT",
        kind: "foreign_key",
        columns: ["PARENT_ID"],
        referencedSchema: "APP",
        referencedTable: "PARENT",
        referencedColumns: ["ID"],
        source: "catalog",
      },
    ]);
    expect(leased).toBe(0);
  });
});

describe("Oracle BFILE values", () => {
  it("releases fetched BFILE locators and shows a read-only placeholder", async () => {
    const oracle = driver();
    const errorHandled: boolean[] = [];
    const lobs = [0, 1, 2].map(() => {
      const lob = Object.assign(new EventEmitter(), {
        destroy: vi.fn(() => {
          process.nextTick(() => {
            const handled = lob.listenerCount("error") > 0;
            errorHandled.push(handled);
            if (handled) lob.emit("error", new Error("NJS-003: invalid LOB"));
          });
        }),
      });
      return lob;
    });
    const bfileMeta = { name: "F", dbType: oracledb.DB_TYPE_BFILE };
    const connection = {
      execute: vi.fn(
        async (
          _sql: string,
          _binds: unknown,
          options: oracledb.ExecuteOptions,
        ) => {
          const handler = options.fetchTypeHandler?.(
            bfileMeta as oracledb.Metadata<unknown>,
          );
          const rows = [null, lobs[0], lobs[1], lobs[2]].map((value) => [
            handler?.converter ? handler.converter(value) : value,
          ]);
          let fetched = false;
          return {
            resultSet: {
              metaData: [bfileMeta],
              getRows: async () => {
                if (fetched) return [];
                fetched = true;
                return rows;
              },
              close: async () => undefined,
            },
          };
        },
      ),
      commit: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    };
    vi.spyOn(
      oracle as unknown as { getConnection(): Promise<unknown> },
      "getConnection",
    ).mockResolvedValue(connection);
    const result = await oracle.query("SELECT f FROM t", undefined, {
      hardCap: 2,
    });
    expect(result.rows).toEqual([{ __col_0: null }, { __col_0: "(BFILE)" }]);
    expect(result.rowCount).toBe(4);
    for (const lob of lobs) expect(lob.destroy).toHaveBeenCalledOnce();
    await new Promise((resolve) => setImmediate(resolve));
    expect(errorHandled).toEqual([true, true, true]);
    expect(oracle.column("F", "BFILE").isReadOnly).toBe(true);
  });
});

describe("Oracle WITH FUNCTION statements", () => {
  it("keeps 12c PL/SQL declarations with their query", () => {
    expect(
      splitOracleStatements(
        "WITH FUNCTION f RETURN NUMBER IS v NUMBER; BEGIN SELECT 1 INTO v FROM dual; RETURN v; END;\nSELECT f FROM dual;\nSELECT 2 FROM dual;",
      ),
    ).toEqual([
      "WITH FUNCTION f RETURN NUMBER IS v NUMBER; BEGIN SELECT 1 INTO v FROM dual; RETURN v; END;\nSELECT f FROM dual",
      "SELECT 2 FROM dual",
    ]);
    expect(
      splitOracleStatements(
        "WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nSELECT f FROM dual\n/\nSELECT 2 FROM dual",
      ),
    ).toEqual([
      "WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nSELECT f FROM dual",
      "SELECT 2 FROM dual",
    ]);
  });

  it("ends at a factored query and ignores INTO inside quoted identifiers", () => {
    expect(
      splitOracleStatements(
        "WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nc AS (SELECT f() x FROM dual)\nSELECT * FROM c;\nSELECT 2 FROM dual;",
      ),
    ).toEqual([
      "WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nc AS (SELECT f() x FROM dual)\nSELECT * FROM c",
      "SELECT 2 FROM dual",
    ]);
    expect(
      splitOracleStatements(
        'WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nSELECT f AS "INTO" FROM dual;\nSELECT 2 FROM dual;',
      ),
    ).toEqual([
      'WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nSELECT f AS "INTO" FROM dual',
      "SELECT 2 FROM dual",
    ]);
    expect(
      splitOracleStatements(
        "WITH function AS (SELECT 1 x FROM dual) SELECT x FROM function;\nSELECT 2 FROM dual;",
      ),
    ).toEqual([
      "WITH function AS (SELECT 1 x FROM dual) SELECT x FROM function",
      "SELECT 2 FROM dual",
    ]);
  });
});

describe("Oracle query values", () => {
  const { BaseBuffer } = createRequire(import.meta.url)(
    "oracledb/lib/impl/datahandlers/buffer.js",
  ) as { BaseBuffer: new (bytes: Buffer) => { parseOracleDate: ParseDate } };
  type ParseDate = (bytes: Buffer, useLocalTime?: boolean) => Date;
  /** A value as node-oracledb makes it from the bytes of the server. */
  const received = (bytes: number[], useLocalTime: boolean) =>
    new BaseBuffer(Buffer.alloc(1)).parseOracleDate(
      Buffer.from(bytes),
      useLocalTime,
    );
  const timestamp = () =>
    received([120, 126, 5, 4, 11, 7, 15, 52, 186, 154, 208], true);
  const zoned = (...zone: number[]) =>
    received([120, 126, 5, 4, 21, 31, 1, 7, 91, 202, 0, ...zone], false);

  type Column = { name: string; dbType?: unknown; dbTypeName?: string };
  const run = async (
    sql: string,
    metaData: Column[],
    rows: unknown[][],
    { implicit = false, describe = vi.fn(async () => ({})) } = {},
  ) => {
    const oracle = driver();
    const cursor = {
      metaData,
      getRows: vi.fn(async () => rows.splice(0)),
      close: vi.fn(async () => undefined),
    };
    const execute = vi.fn(
      async (
        _sql: string,
        _binds: unknown,
        options: oracledb.ExecuteOptions,
      ) => {
        for (const column of metaData)
          options.fetchTypeHandler?.(column as oracledb.Metadata<unknown>);
        return implicit ? { implicitResults: [cursor] } : { resultSet: cursor };
      },
    );
    vi.spyOn(
      oracle as unknown as { getConnection(): Promise<unknown> },
      "getConnection",
    ).mockResolvedValue({
      execute,
      getStatementInfo: describe,
      commit: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    });
    return { result: await oracle.query(sql), execute };
  };
  const cells = (rows: Record<string, unknown>[]) =>
    rows.map((row) => Object.values(row));

  it("are exact when the SQL has to run as written", async () => {
    const { result } = await run(
      "SELECT t.*, s.NEXTVAL FROM t",
      [
        { name: "TS", dbType: oracledb.DB_TYPE_TIMESTAMP },
        { name: "TZ", dbType: oracledb.DB_TYPE_TIMESTAMP_TZ },
        { name: "REGION", dbType: oracledb.DB_TYPE_TIMESTAMP_TZ },
        { name: "LTZ", dbType: oracledb.DB_TYPE_TIMESTAMP_LTZ },
        { name: "AD", dbType: oracledb.DB_TYPE_DATE },
        { name: "BC", dbType: oracledb.DB_TYPE_DATE },
        { name: "OBJ", dbType: oracledb.DB_TYPE_OBJECT },
        { name: "VEC", dbType: oracledb.DB_TYPE_VECTOR },
      ],
      [
        [
          timestamp(),
          zoned(12, 30),
          zoned(129, 144),
          zoned(),
          received([100, 144, 3, 15, 1, 1, 1], true),
          received([100, 56, 3, 15, 1, 1, 1], true),
          { AT: timestamp(), LIST: [zoned(28, 60)] },
          new Float32Array([1, 2.5]),
        ],
      ],
    );
    expect(cells(result.rows)).toEqual([
      [
        "2026-05-04 10:06:14.884644560",
        "2026-05-04 12:00:00.123456000 -08:30",
        "2026-05-04 20:30:00.123456000 +00:00",
        "2026-05-04 20:30:00.123456000Z",
        "0044-03-15 00:00:00",
        "-0044-03-15 00:00:00",
        {
          AT: "2026-05-04T10:06:14.88464456",
          LIST: ["2026-05-05T04:30:00.123456+08:00"],
        },
        [1, 2.5],
      ],
    ]);
    expect(result.warnings).toBeUndefined();
  });

  it("are projected under names of their own when a name is repeated", async () => {
    const describe = vi
      .fn()
      .mockResolvedValueOnce({
        statementType: oracledb.STMT_TYPE_SELECT,
        metaData: [
          { name: "D", dbColumnName: "D", dbType: oracledb.DB_TYPE_DATE },
          { name: "D_1", dbColumnName: "D", dbType: oracledb.DB_TYPE_CLOB },
        ],
      })
      .mockResolvedValueOnce({
        metaData: [0, 1, 2].map((index) => ({
          name: `__RAPIDB_Q_COL_${index}`,
        })),
      });
    const { result, execute } = await run(
      "SELECT a.*, b.* FROM a, b -- end",
      [0, 1, 2].map((index) => ({ name: `__RAPIDB_Q_COL_${index}` })),
      [["0044-03-15 00:00:00", null, "1"]],
      { describe },
    );
    expect(execute.mock.calls[0][0]).toMatch(
      /^WITH "\w+" \("__RAPIDB_COL_0", "__RAPIDB_COL_1"\) AS \(SELECT a\.\*, b\.\* FROM a, b -- end\n\) SELECT .* ORDER BY /,
    );
    expect(result.columns).toEqual(["D", "D"]);
    expect(cells(result.rows)).toEqual([["0044-03-15 00:00:00", ""]]);
  });

  it("keep the numbers of a JSON value that JavaScript would round", async () => {
    const { BaseBuffer: Base } = createRequire(import.meta.url)(
      "oracledb/lib/impl/datahandlers/buffer.js",
    );
    const { OsonDecoder } = createRequire(import.meta.url)(
      "oracledb/lib/impl/datahandlers/oson.js",
    );
    // Oracle's own number format: sign and exponent, then base-100 digits.
    const node = (...bytes: number[]) =>
      Object.assign(Object.create(OsonDecoder.prototype), new Base(1), {
        buf: Buffer.from([0x20 + bytes.length - 1, ...bytes]),
        size: bytes.length + 1,
        pos: 0,
      })._decodeNode();
    const big = node(0xc8, 91, 8, 20, 93, 55, 75, 10, 94);
    const half = node(0xc0, 51);
    expect(half).toBe(0.5);
    // node-oracledb assigns the keys to a plain object, so a "__proto__" key
    // replaces its prototype.
    const odd = Object.setPrototypeOf({ a: big }, { x: 2 });
    const hidden = Object.setPrototypeOf({ a: 1 }, big);
    const { result } = await run(
      "SELECT j FROM t",
      [{ name: "J", dbType: oracledb.DB_TYPE_JSON }],
      [
        [{ id: big, list: [half, big], text: "x" }],
        [big],
        [{ id: 1, half }],
        [odd],
        [hidden],
      ],
    );
    expect(cells(result.rows)).toEqual([
      ['{"id":9007199254740993,"list":[0.5,9007199254740993],"text":"x"}'],
      ["9007199254740993"],
      [{ id: 1, half: 0.5 }],
      ['{"a":9007199254740993}'],
      [expect.objectContaining({ a: 1 })],
    ]);
  });

  it("says that it cannot read ANYDATA beside a LOB", async () => {
    const describe = vi
      .fn()
      .mockResolvedValueOnce({
        statementType: oracledb.STMT_TYPE_SELECT,
        metaData: [
          { name: "A", dbType: oracledb.DB_TYPE_OBJECT, opaque: true },
          { name: "C", dbType: oracledb.DB_TYPE_CLOB },
        ],
      })
      .mockResolvedValueOnce({
        statementType: oracledb.STMT_TYPE_SELECT,
        metaData: [0, 1, 2].map((index) => ({
          name: `__RAPIDB_Q_COL_${index}`,
        })),
      });
    const { result } = await run(
      "SELECT a, c FROM t",
      [
        { name: "__RAPIDB_Q_COL_0", dbTypeName: "SYS.ANYDATA" },
        { name: "__RAPIDB_Q_COL_1", dbType: oracledb.DB_TYPE_CLOB },
        { name: "__RAPIDB_Q_COL_2" },
      ],
      [[{}, null, null]],
      { describe },
    );
    expect(result.columns).toEqual(["A", "C"]);
    expect(result.warnings).toEqual([
      expect.stringContaining('Column "A": RapiDB cannot read ANYDATA'),
    ]);
  });

  it("are projected beside a column that JSON_OBJECT does not take", async () => {
    const describe = vi
      .fn()
      .mockResolvedValueOnce({
        statementType: oracledb.STMT_TYPE_SELECT,
        metaData: [
          { name: "O", dbType: oracledb.DB_TYPE_OBJECT },
          { name: "D", dbType: oracledb.DB_TYPE_DATE },
        ],
      })
      .mockRejectedValueOnce(new Error("ORA-40478"))
      .mockResolvedValueOnce({
        statementType: oracledb.STMT_TYPE_SELECT,
        metaData: [0, 1].map((index) => ({ name: `__RAPIDB_Q_COL_${index}` })),
      });
    const { execute } = await run("SELECT o, d FROM t", [], [], { describe });
    expect(execute.mock.calls[0][0]).toContain("TO_CHAR(");
    expect(execute.mock.calls[0][0]).not.toContain("JSON_OBJECT(");
  });

  it("asks a returned cursor for rows in the fetch that defines its LOBs", async () => {
    const lob = [{ name: "C", dbType: oracledb.DB_TYPE_CLOB }];
    const block = await run("BEGIN p; END;", lob, [["x"], [null]], {
      implicit: true,
    });
    expect(block.execute.mock.calls[0][2].prefetchRows).toBeGreaterThan(0);
    expect(cells(block.result.rows)).toEqual([["x"], [null]]);
    expect(block.result.warnings).toEqual([
      expect.stringMatching(/^Column "C": an empty CLOB or BLOB is also shown/),
    ]);
    // A SELECT keeps running nothing ahead of the first read of its rows.
    const select = await run("SELECT 1 FROM dual", [], []);
    expect(select.execute.mock.calls[0][2].prefetchRows).toBe(0);
  });

  it("closes the cursors of a CURSOR column and says that it does not read them", async () => {
    const nested = { getRows: vi.fn(), close: vi.fn(async () => undefined) };
    const { result } = await run(
      "SELECT CURSOR(SELECT 1 FROM dual) c FROM dual",
      [{ name: "C", dbType: oracledb.DB_TYPE_CURSOR }],
      [[nested]],
    );
    expect(cells(result.rows)).toEqual([["(CURSOR)"]]);
    expect(nested.close).toHaveBeenCalledOnce();
    expect(result.warnings).toHaveLength(1);
  });
});

describe("Oracle BC dates", () => {
  it.each([
    ["DATE", "-0044-03-15 01:02:03", "-0044-03-15 01:02:03"],
    ["TIMESTAMP(9)", "-0044-03-15 01:02:03.5", "-0044-03-15 01:02:03.5"],
    [
      "TIMESTAMP(6) WITH TIME ZONE",
      "-0044-03-15 01:02:03.5 -08:00",
      "-0044-03-15 01:02:03.5 -08:00",
    ],
  ])("are shown, written and verified with their sign as %s", (type, text, bound) => {
    const oracle = driver();
    const column = oracle.column("D", type);
    expect(oracle.buildTableDataProjection([column])).toContain(
      'LTRIM(TO_CHAR("D", \'SYYYY-MM-DD',
    );
    expect(oracle.formatOutputValue(text, column)).toBe(text);
    expect(oracle.coerceInputValue(text, column)).toBe(bound);
    expect(oracle.buildInsertValueExpr(column, 1)).toContain("'SYYYY-MM-DD");
    expect(
      oracle.checkPersistedEdit(column, text, { persistedValue: text })?.ok,
    ).toBe(true);
    expect(
      oracle.checkPersistedEdit(column, text, { persistedValue: text.slice(1) })
        ?.ok,
    ).toBe(false);
  });
});
