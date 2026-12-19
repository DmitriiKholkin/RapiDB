import type { Query } from "mysql2";
import oracledb from "oracledb";
import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

describe("database-native read-only query execution", () => {
  it("wraps MySQL editor reads in a READ ONLY transaction", async () => {
    const lifecycle: string[] = [];
    const query = vi.fn(async (input: unknown) => {
      if (
        typeof input === "object" &&
        input &&
        Reflect.get(input, "sql") === "DO 0"
      ) {
        lifecycle.push("DO 0");
        return [{ serverStatus: 2 }, []];
      }
      if (typeof input === "string") {
        lifecycle.push(input);
        return [[], []];
      }
      lifecycle.push("query");
      return [[[1]], [{ name: "value", type: 3 }]];
    });
    const connection = {
      connection: {
        config: {},
        query: vi.fn((command: Query) => {
          lifecycle.push("query");
          queueMicrotask(() => command.emit("end"));
          return command;
        }),
      },
      query,
      release: vi.fn(() => {
        lifecycle.push("release");
      }),
      destroy: vi.fn(() => lifecycle.push("destroy")),
    };
    const driver = new MySQLDriver({
      id: "mysql-readonly-native",
      name: "MySQL",
      type: "mysql",
      host: "localhost",
      database: "test",
    } as ConnectionConfig);
    (driver as unknown as { pool: unknown }).pool = {
      getConnection: vi.fn(async () => connection),
    };

    await driver.query("select 1; select 2", undefined, {
      requestToken: 1,
      readOnly: true,
      hardCap: 10,
    });

    expect(query.mock.calls[0]?.[0]).toBe("START TRANSACTION READ ONLY");
    expect(query.mock.calls.at(-1)?.[0]).toMatchObject({ sql: "DO 0" });
    expect(lifecycle).toEqual([
      "START TRANSACTION READ ONLY",
      "query",
      "query",
      "ROLLBACK",
      "DO 0",
      "destroy",
    ]);
  });

  it("sends a simple PostgreSQL scan unchanged as a limited portal, never expressions or scripts", async () => {
    const sent: { text: string; queryMode?: string }[] = [];
    const client = {
      query: vi.fn(async (input: unknown) => {
        if (typeof input === "string") return { rows: [] };
        const query = input as {
          text: string;
          queryMode?: string;
          handleReadyForQuery(connection: object): void;
        };
        sent.push(query);
        query.handleReadyForQuery({});
      }),
      getTransactionStatus: () => "I",
      release: vi.fn(),
    };
    const driver = new PostgresDriver({ id: "pg", name: "pg", type: "pg" });
    Object.assign(driver, {
      _connected: true,
      pool: {
        connect: async () => client,
        waitingCount: 0,
        idleCount: 1,
        totalCount: 1,
      },
    });
    for (const sql of [
      "SELECT * FROM items",
      "SELECT nextval('s') FROM items",
      "SELECT * FROM items; SELECT 2",
    ]) {
      await driver.query(sql, [], {
        allowShortRead: true,
        hardCap: 2,
        requestToken: 1,
      });
    }
    expect(sent.map((q) => q.queryMode)).toEqual([
      "extended",
      undefined,
      undefined,
    ]);
    expect(sent[0].text).toBe("SELECT * FROM items");
    // No catalog checks or transaction for a result within the cap.
    expect(
      client.query.mock.calls
        .map(([sql]) => sql)
        .filter(
          (sql) => typeof sql === "string" && !/^(DISCARD|SET)\b/.test(sql),
        ),
    ).toEqual([]);
    expect(client.release).toHaveBeenCalledTimes(3);
  });

  it("wraps PostgreSQL editor reads in a READ ONLY transaction", async () => {
    const query = vi.fn(async (input: unknown) => {
      if (typeof input === "string") {
        return { rows: [] };
      }
      return { fields: [{ name: "value" }], rows: [[1]], rowCount: 1 };
    });
    const client = { query, release: vi.fn() };
    const driver = new PostgresDriver({
      id: "pg-readonly-native",
      name: "Postgres",
      type: "pg",
      host: "localhost",
      database: "test",
    } as ConnectionConfig);
    (driver as unknown as { pool: unknown; _connected: boolean }).pool = {
      connect: vi.fn(async () => client),
      waitingCount: 0,
      idleCount: 1,
      totalCount: 1,
    };
    (driver as unknown as { _connected: boolean })._connected = true;

    await driver.query("select 1; select 2", undefined, {
      requestToken: 2,
      readOnly: true,
    });

    expect(query.mock.calls[0]?.[0]).toBe("BEGIN READ ONLY");
    expect(query.mock.calls[1]?.[0]).toMatchObject({
      text: "select 1; select 2",
    });
    expect(query.mock.calls.slice(2).map(([sql]) => sql)).toEqual([
      "ROLLBACK",
      "DISCARD ALL",
      "SET extra_float_digits = 3",
    ]);
  });

  it.each([
    "read",
    "setup error",
    "query error",
  ] as const)("handles an Oracle read on its leased transaction: %s", async (testCase) => {
    const lifecycle: string[] = [];
    const execute = vi.fn(async (sql: string) => {
      if (sql.startsWith("ALTER SESSION")) return {};
      lifecycle.push(sql);
      if (testCase === "setup error" && sql === "SET TRANSACTION READ ONLY")
        throw new Error("read-only setup failed");
      if (testCase === "query error" && sql.startsWith("select"))
        throw new Error("query failed");
      return {};
    });
    const connection = {
      callTimeout: 0,
      execute,
      getStatementInfo: async () => ({}),
      rollback: vi.fn(async () => {
        lifecycle.push("rollback");
      }),
      commit: vi.fn(async () => undefined),
      close: vi.fn(async () => {
        lifecycle.push("close");
      }),
    };
    const driver = new OracleDriver({
      id: "oracle-readonly-native",
      name: "Oracle",
      type: "oracle",
      host: "localhost",
      serviceName: "xe",
    } as ConnectionConfig);
    const getConnection = vi.fn(async () => connection);
    (driver as unknown as { pool: unknown }).pool = {
      getConnection,
      connectionsInUse: 0,
      connectionsOpen: 1,
    };

    await expect(
      driver.query("select 1 from dual; select 2 from dual", undefined, {
        requestToken: 3,
        readOnly: true,
      }),
    ).rejects.toThrow("allow only one supported SELECT");
    expect(getConnection).not.toHaveBeenCalled();

    const query = driver.query(
      "select 1 from dual; -- trailing comment",
      undefined,
      {
        readOnly: true,
      },
    );
    if (testCase === "read") await query;
    else
      await expect(query).rejects.toThrow(
        testCase === "setup error" ? "read-only setup failed" : "query failed",
      );
    expect(lifecycle).toEqual([
      "SET TRANSACTION READ ONLY",
      ...(testCase === "setup error" ? [] : ["select 1 from dual"]),
      "rollback",
      "close",
    ]);
    expect(connection.commit).not.toHaveBeenCalled();
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
  });

  it("never describes or executes the user's Oracle SQL when column binding fails", async () => {
    const getStatementInfo = vi.fn(async (sql: string) => {
      const field = /SELECT ("R[0-9a-z]+"\."missing") FROM/.exec(sql)?.[1];
      if (field)
        throw Object.assign(
          new Error(`ORA-00904: ${field}: invalid identifier`),
          { errorNum: 904 },
        );
      return { metaData: [{ name: "ID", dbType: oracledb.DB_TYPE_NUMBER }] };
    });
    const connection = {
      execute: vi.fn(async (_sql: string) => ({})),
      getStatementInfo,
      rollback: vi.fn(async () => undefined),
      commit: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    };
    const driver = new OracleDriver({
      id: "oracle-readonly-native",
      name: "Oracle",
      type: "oracle",
      host: "localhost",
      serviceName: "xe",
    } as ConnectionConfig);
    (driver as unknown as { pool: unknown }).pool = {
      getConnection: async () => connection,
    };
    await expect(
      driver.query('SELECT "missing" FROM app.items', undefined, {
        readOnly: true,
      }),
    ).rejects.toThrow("requires expressions to reference unambiguous columns");
    expect(getStatementInfo.mock.calls).toEqual([
      ['SELECT * FROM "APP"."ITEMS" WHERE 1 = 0'],
      [
        expect.stringMatching(
          /^SELECT ("R[0-9a-z]+")\."missing" FROM "APP"\."ITEMS" \1 WHERE 1 = 0$/,
        ),
      ],
    ]);
    expect(
      connection.execute.mock.calls
        .map(([sql]) => sql)
        .filter((sql) => !sql.startsWith("ALTER SESSION")),
    ).toEqual(["SET TRANSACTION READ ONLY"]);
    expect(connection.rollback).toHaveBeenCalledOnce();
    expect(connection.commit).not.toHaveBeenCalled();
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
  });

  it("falls back to parse-only Oracle shape metadata without fetching an unrelated object column", async () => {
    const shape = 'SELECT * FROM "APP"."ITEMS" WHERE 1 = 0';
    const getStatementInfo = vi.fn(async (sql: string) => {
      if (sql === shape)
        throw new TypeError(
          "options.connection._getDbObjectClass is not a function",
        );
      return {};
    });
    const connection = {
      getStatementInfo,
      execute: vi.fn(async (sql: string, _bindings?: unknown) => {
        if (sql.includes("DBMS_SQL.DESCRIBE_COLUMNS3"))
          return {
            outBinds: {
              columns: JSON.stringify([
                { name: "ID", type: 2 },
                { name: "OBJECT_VALUE", type: 109 },
              ]),
            },
          };
        return {};
      }),
      rollback: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    };
    const driver = new OracleDriver({
      id: "oracle",
      name: "Oracle",
      type: "oracle",
    });
    (driver as unknown as { pool: unknown }).pool = {
      getConnection: async () => connection,
    };
    await driver.query("SELECT i.id FROM app.items i", undefined, {
      readOnly: true,
    });
    expect(connection.execute).toHaveBeenCalledWith(
      expect.stringContaining("DBMS_SQL.DESCRIBE_COLUMNS3"),
      expect.objectContaining({
        sql_text: expect.objectContaining({ val: shape }),
      }),
    );
    expect(connection.execute).toHaveBeenCalledWith(
      expect.stringMatching(
        /^SELECT ("R[0-9a-z]+")\."ID" FROM app\.items +\1$/,
      ),
      [],
      expect.objectContaining({ autoCommit: false }),
    );
    expect(connection.rollback).toHaveBeenCalledOnce();
  });

  it.each([
    false,
    true,
  ])("does not dispatch an Oracle SELECT cancelled during describe (describe rejects: %s)", async (describeRejects) => {
    const controller = new AbortController();
    const cancelled = new Error("request stopped");
    const connection = {
      execute: vi.fn(async (_sql: string) => ({})),
      getStatementInfo: vi.fn(async () => {
        controller.abort(cancelled);
        if (describeRejects)
          throw new TypeError("_getDbObjectClass describe failed");
        return {};
      }),
      break: vi.fn(async () => undefined),
      rollback: vi.fn(async () => undefined),
      commit: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    };
    const driver = new OracleDriver({
      id: "oracle-readonly-native",
      name: "Oracle",
      type: "oracle",
    } as ConnectionConfig);
    (driver as unknown as { pool: unknown }).pool = {
      getConnection: async () => connection,
    };
    await expect(
      driver.query("SELECT 1 FROM dual", undefined, {
        readOnly: true,
        signal: controller.signal,
      }),
    ).rejects.toBe(cancelled);
    expect(connection.getStatementInfo).toHaveBeenCalledExactlyOnceWith(
      "SELECT 1 FROM dual",
    );
    expect(
      connection.execute.mock.calls
        .map(([sql]) => sql)
        .filter((sql) => !sql.startsWith("ALTER SESSION")),
    ).toEqual(["SET TRANSACTION READ ONLY"]);
    expect(connection.break).toHaveBeenCalledOnce();
    expect(connection.rollback).toHaveBeenCalledOnce();
    expect(connection.commit).not.toHaveBeenCalled();
    expect(connection.close).toHaveBeenCalledWith({ drop: true });
  });

  it.each([
    "setup",
    "shape",
    "describe",
  ] as const)("does not dispatch a pending Oracle SELECT when the deadline passes during %s, even without an abort", async (stage) => {
    let now = 100;
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    const controller = new AbortController();
    const connection = {
      execute: vi.fn(async (sql: string) => {
        if (stage === "setup" && sql === "SET TRANSACTION READ ONLY") now = 101;
        return {};
      }),
      getStatementInfo: vi.fn(async (sql: string) => {
        if (stage === "shape" || !sql.includes("WHERE 1 = 0")) now = 101;
        return { metaData: [{ name: "ID", dbType: oracledb.DB_TYPE_NUMBER }] };
      }),
      rollback: vi.fn(async () => undefined),
      commit: vi.fn(async () => undefined),
      close: vi.fn(async () => undefined),
    };
    const driver = new OracleDriver({
      id: "oracle",
      name: "Oracle",
      type: "oracle",
    });
    (driver as unknown as { pool: unknown }).pool = {
      getConnection: async () => connection,
    };
    try {
      await expect(
        driver.query("SELECT i.id FROM app.items i", undefined, {
          readOnly: true,
          deadline: 101,
          signal: controller.signal,
        }),
      ).rejects.toThrow("Oracle query deadline exceeded");
      expect(controller.signal.aborted).toBe(false);
      expect(connection.getStatementInfo).toHaveBeenCalledTimes(
        stage === "setup" ? 0 : stage === "shape" ? 1 : 2,
      );
      expect(
        connection.execute.mock.calls
          .map(([sql]) => sql)
          .filter((sql) => !sql.startsWith("ALTER SESSION")),
      ).toEqual(["SET TRANSACTION READ ONLY"]);
      expect(connection.rollback).toHaveBeenCalledOnce();
      expect(connection.commit).not.toHaveBeenCalled();
      expect(connection.close).toHaveBeenCalledWith({ drop: true });
    } finally {
      clock.mockRestore();
    }
  });
});
