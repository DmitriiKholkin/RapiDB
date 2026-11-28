import { describe, expect, it } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import type { DriverCapabilities } from "../../src/extension/dbDrivers/types";
import {
  boundQueryToRowLimit,
  getQueryExecutionBlockReason,
  isQueryExecutionReadOnly,
  MSSQL_READ_ONLY_ENFORCEMENT_MESSAGE,
  MYSQL_EXECUTABLE_COMMENT_MESSAGE,
  preflightQuery,
} from "../../src/extension/utils/queryPreflight";
import {
  createSqlReadOnlyQueryGuard,
  ORACLE_READ_ONLY_ENFORCEMENT_MESSAGE,
} from "../../src/extension/utils/readOnlyGuards";

function manager(
  connection: Partial<ConnectionConfig> & { type: ConnectionConfig["type"] },
  capabilities?: Partial<DriverCapabilities>,
) {
  return {
    getConnection: () =>
      ({ id: "c", name: "Connection", ...connection }) as ConnectionConfig,
    getDriverCapabilities: () =>
      capabilities
        ? ({ tabularRead: "sql", ...capabilities } as DriverCapabilities)
        : undefined,
  };
}

describe("query pre-flight", () => {
  describe("getQueryExecutionBlockReason", () => {
    it("lets a regular connection run anything except MySQL executable comments", () => {
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "pg" }),
          "c",
          "DROP TABLE t",
        ),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "mssql" }),
          "c",
          "DELETE FROM t",
        ),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "oracle" }),
          "c",
          "DELETE FROM t",
        ),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "mysql" }),
          "c",
          "SELECT 1 /*!50000 , SLEEP(1) */",
        ),
      ).toBe(MYSQL_EXECUTABLE_COMMENT_MESSAGE);
      // The comment form only executes on MySQL and MariaDB.
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "pg" }),
          "c",
          "SELECT 1 /*!50000 , 2 */",
        ),
      ).toBeUndefined();
    });

    it("applies the read-only guard to a read-only connection", () => {
      const pg = manager({ type: "pg", readOnly: true });
      expect(getQueryExecutionBlockReason(pg, "c", "SELECT 1")).toBeUndefined();
      expect(getQueryExecutionBlockReason(pg, "c", "DELETE FROM t")).toContain(
        "read-only",
      );
    });

    it("blocks MSSQL and Oracle entirely when read-only", () => {
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "mssql", readOnly: true }),
          "c",
          "SELECT 1",
        ),
      ).toBe(MSSQL_READ_ONLY_ENFORCEMENT_MESSAGE);
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "oracle", readOnly: true }),
          "c",
          "SELECT 1 FROM dual",
        ),
      ).toBe(ORACLE_READ_ONLY_ENFORCEMENT_MESSAGE);
    });

    it("gives a forced read-only query the protection of a read-only connection", () => {
      const force = { forceReadOnly: true };
      for (const type of ["pg", "mysql", "sqlite"] as const) {
        const regular = manager({ type, readOnly: false });
        const readOnly = manager({ type, readOnly: true });
        for (const query of [
          "SELECT 1",
          "DELETE FROM t",
          "SELECT 1; UPDATE t SET a = 1",
          "CREATE TABLE t (a int)",
        ]) {
          expect(
            getQueryExecutionBlockReason(regular, "c", query, force),
            `${type}: ${query}`,
          ).toBe(getQueryExecutionBlockReason(readOnly, "c", query));
        }
      }
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "mssql" }),
          "c",
          "SELECT 1",
          force,
        ),
      ).toBe(MSSQL_READ_ONLY_ENFORCEMENT_MESSAGE);
      expect(
        getQueryExecutionBlockReason(
          manager({ type: "oracle" }),
          "c",
          "SELECT 1 FROM dual",
          force,
        ),
      ).toBe(ORACLE_READ_ONLY_ENFORCEMENT_MESSAGE);
    });

    it("uses the guard a driver publishes instead of the SQL one", () => {
      const redis = manager(
        { type: "redis" },
        {
          readOnlyQueryGuard: (query) =>
            query.startsWith("GET")
              ? { allowed: true }
              : { allowed: false, reason: "redis says no" },
        },
      );
      const force = { forceReadOnly: true };
      expect(
        getQueryExecutionBlockReason(redis, "c", "GET key", force),
      ).toBeUndefined();
      expect(getQueryExecutionBlockReason(redis, "c", "SET key 1", force)).toBe(
        "redis says no",
      );
      expect(
        getQueryExecutionBlockReason(redis, "c", "SET key 1"),
      ).toBeUndefined();
    });

    it("refuses the Redis KEYS command only when the MCP option is set", () => {
      const config = {
        id: "c",
        name: "Redis",
        type: "redis",
        readOnly: true,
      } as const;
      const redis = manager(config, new RedisDriver(config).getCapabilities());
      const options = { refuseRedisKeys: true };
      expect(
        getQueryExecutionBlockReason(redis, "c", "KEYS *"),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(redis, "c", "GET KEYS", options),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(redis, "c", 'PING; "kEyS" "*"', options),
      ).toContain("Use SCAN <cursor> MATCH <pattern> COUNT <n> instead");
      // Redis itself keeps EVAL_RO from writing: a read command.
      expect(
        getQueryExecutionBlockReason(
          redis,
          "c",
          'EVAL_RO "return 1" 0',
          options,
        ),
      ).toBeUndefined();
    });
  });

  describe("server file access", () => {
    const strict = { forceReadOnly: true, refuseServerFileAccess: true };
    // The guard each SQL driver publishes for its own dialect.
    const sql = (type: "pg" | "mysql" | "sqlite") =>
      manager(
        { type },
        {
          readOnlyQueryGuard: createSqlReadOnlyQueryGuard(
            ({ pg: "postgresql", mysql: "mysql", sqlite: "sqlite" } as const)[
              type
            ],
          ),
        },
      );

    it("is refused only when the caller asks for it", () => {
      const pg = manager({ type: "pg", readOnly: true });
      const query = "SELECT pg_read_file('/etc/passwd')";

      // A read-only connection in the query editor keeps what it had.
      expect(getQueryExecutionBlockReason(pg, "c", query)).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(pg, "c", query, { forceReadOnly: true }),
      ).toBeUndefined();
      expect(getQueryExecutionBlockReason(pg, "c", query, strict)).toBe(
        "[RapiDB] Queries that use pg_read_file() are not available here: it reads or writes files of the database server host or reveals where the database is stored.",
      );
    });

    it.each([
      ["pg", "SELECT pg_ls_dir('/')", "pg_ls_dir()"],
      ["mysql", "SELECT LOAD_FILE('/etc/passwd')", "load_file()"],
      ["sqlite", "PRAGMA database_list", "PRAGMA database_list"],
      [
        "sqlite",
        "SELECT file FROM pragma_database_list",
        "pragma_database_list",
      ],
    ] as const)("names what %s refuses in %s", (type, query, access) => {
      expect(
        getQueryExecutionBlockReason(sql(type), "c", query, strict),
      ).toContain(`Queries that use ${access} are not available here`);
    });

    it("leaves other queries and other engines alone", () => {
      for (const [type, query] of [
        ["pg", "SELECT current_user, inet_server_addr()"],
        ["mysql", "SELECT USER(), @@hostname"],
        ["sqlite", "PRAGMA table_info(users)"],
      ] as const) {
        expect(
          getQueryExecutionBlockReason(sql(type), "c", query, strict),
          query,
        ).toBeUndefined();
      }
      expect(
        getQueryExecutionBlockReason(
          manager(
            { type: "mongodb" },
            { readOnlyQueryGuard: () => ({ allowed: true }) },
          ),
          "c",
          "db.users.find({ note: 'pg_read_file(' })",
          strict,
        ),
      ).toBeUndefined();
    });
  });

  describe("SQL passed as text to extension functions", () => {
    const query =
      "SELECT * FROM pgr_dijkstra('select id, source, target, cost from edges', 1, 2)";
    const pg = (readOnly: boolean) =>
      manager(
        { type: "pg", readOnly },
        { readOnlyQueryGuard: createSqlReadOnlyQueryGuard("postgresql") },
      );

    it("is refused only when the caller asks for it", () => {
      // The query editor, on a read-only connection and on a regular one.
      expect(
        getQueryExecutionBlockReason(pg(true), "c", query),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(pg(false), "c", query),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(pg(false), "c", query, {
          forceReadOnly: true,
          refuseServerFileAccess: true,
        }),
      ).toBeUndefined();
      expect(
        getQueryExecutionBlockReason(pg(false), "c", query, {
          forceReadOnly: true,
          refuseUncheckedSqlText: true,
        }),
      ).toBe(
        "[RapiDB] Queries that use pgr_dijkstra() are not available here: it runs SQL passed to it as text, which cannot be checked.",
      );
    });

    it("concerns PostgreSQL only", () => {
      expect(
        getQueryExecutionBlockReason(
          manager(
            { type: "mysql" },
            { readOnlyQueryGuard: createSqlReadOnlyQueryGuard("mysql") },
          ),
          "c",
          "SELECT pgr_dijkstra(1)",
          { forceReadOnly: true, refuseUncheckedSqlText: true },
        ),
      ).toBeUndefined();
    });
  });

  it("reports whether a query has to run read-only", () => {
    expect(isQueryExecutionReadOnly(manager({ type: "pg" }), "c")).toBe(false);
    expect(
      isQueryExecutionReadOnly(manager({ type: "pg", readOnly: true }), "c"),
    ).toBe(true);
    expect(
      isQueryExecutionReadOnly(manager({ type: "pg" }), "c", {
        forceReadOnly: true,
      }),
    ).toBe(true);
  });

  describe("boundQueryToRowLimit", () => {
    it("rewrites SQL for a driver that does not bound results itself", () => {
      const bounded = boundQueryToRowLimit(
        manager({ type: "pg" }, {}),
        "c",
        "SELECT id FROM users",
        100,
      );
      if ("error" in bounded) throw new Error(bounded.error);
      expect(bounded.driverBounded).toBe(false);
      expect(bounded.hardCapProbeLimit).toBe(101);
      expect(bounded.queryText).not.toBe("SELECT id FROM users");
      expect(bounded.queryText).toContain("101");
    });

    it("leaves the text alone for a driver that bounds results itself", () => {
      expect(
        boundQueryToRowLimit(
          manager({ type: "pg" }, { boundedQueryResults: true }),
          "c",
          "SELECT id FROM users",
          25,
        ),
      ).toEqual({
        queryText: "SELECT id FROM users",
        hardCapProbeLimit: 26,
        driverBounded: true,
      });
    });

    it("leaves non-SQL query languages alone", () => {
      expect(
        boundQueryToRowLimit(
          manager({ type: "mongodb" }, {}),
          "c",
          "db.users.find({})",
          10,
        ),
      ).toEqual({
        queryText: "db.users.find({})",
        hardCapProbeLimit: 11,
        driverBounded: false,
      });
    });

    it("reports SQL that cannot be bounded safely", () => {
      const bounded = boundQueryToRowLimit(
        manager({ type: "pg" }, {}),
        "c",
        "SELECT 'unterminated",
        10,
      );
      expect(bounded).toEqual({
        error: expect.stringContaining(
          "cannot be safely bounded by the configured row limit",
        ),
      });
    });
  });

  describe("preflightQuery", () => {
    const pg = (readOnly: boolean) =>
      manager(
        { type: "pg", readOnly },
        {
          boundedQueryResults: true,
          readOnlyQueryGuard: createSqlReadOnlyQueryGuard("postgresql"),
        },
      );

    it("returns the bounded query and how it has to run", () => {
      const bounded = {
        ok: true,
        queryText: "SELECT 1",
        hardCapProbeLimit: 101,
        driverBounded: true,
      };
      expect(preflightQuery(pg(false), "c", "SELECT 1", 100)).toEqual(bounded);
      expect(
        preflightQuery(pg(false), "c", "SELECT 1", 100, {
          forceReadOnly: true,
        }),
      ).toEqual(bounded);
      expect(preflightQuery(pg(true), "c", "SELECT 1", 100)).toEqual(bounded);
    });

    it("refuses before bounding", () => {
      expect(
        preflightQuery(pg(false), "c", "DELETE FROM t", 100, {
          forceReadOnly: true,
        }),
      ).toEqual({ ok: false, error: expect.stringContaining("read-only") });
      expect(
        preflightQuery(pg(false), "c", "DELETE FROM t", 100),
      ).toMatchObject({ ok: true, queryText: "DELETE FROM t" });
    });
  });
});
