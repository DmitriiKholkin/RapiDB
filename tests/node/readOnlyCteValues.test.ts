import { describe, expect, it } from "vitest";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

// Final QA finding 10: a CTE whose body is VALUES only reads, as does the
// same CTE with SELECT … UNION ALL.
describe("read-only CTEs with a VALUES body", () => {
  const sqlite = new SQLiteDriver({
    id: "sqlite-cte-values",
    name: "SQLite",
    type: "sqlite",
    filePath: ":memory:",
  } as ConnectionConfig).getCapabilities().readOnlyQueryGuard;
  const postgres = new PostgresDriver({
    id: "pg-cte-values",
    name: "PostgreSQL",
    type: "pg",
    host: "127.0.0.1",
    port: 5432,
    database: "db",
    username: "u",
    password: "p",
  } as ConnectionConfig).getCapabilities().readOnlyQueryGuard;

  it.each([
    "WITH f3_x(n) AS (VALUES (1),(2)) SELECT n FROM f3_x ORDER BY n",
    "WITH f3_x AS (VALUES (1),(2)) SELECT * FROM f3_x",
    "WITH a(n) AS (VALUES (1)), b(m) AS (SELECT n FROM a) SELECT m FROM b",
    "WITH f3_x(n) AS (SELECT 1 UNION ALL SELECT 2) SELECT n FROM f3_x ORDER BY n",
  ])("takes %s as a read", (query) => {
    expect(sqlite?.(query)).toEqual({ allowed: true });
    expect(postgres?.(query)).toEqual({ allowed: true });
  });

  it.each([
    "WITH x(n) AS (VALUES ((SELECT 1))) DELETE FROM t",
    "WITH x(n) AS (VALUES (1)) INSERT INTO t SELECT n FROM x",
    "WITH x(n) AS (VALUES (1)) UPDATE t SET a = 1",
  ])("still refuses %s", (query) => {
    expect(sqlite?.(query)).toMatchObject({ allowed: false });
  });
});
