import { describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManager";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";

const config = {
  id: "sqlite-metadata-regressions",
  name: "SQLite metadata regressions",
  type: "sqlite",
  filePath: "/tmp/sqlite-metadata-regressions.sqlite",
} as ConnectionConfig;

function driverWithDb(
  all: (sql: string, params?: unknown[]) => unknown[],
  get: (sql: string, params?: unknown[]) => unknown = () => null,
  attached = ["aux"],
) {
  const driver = new SQLiteCoreDriver(config);
  const databaseList = (sql: string, params?: unknown[]) =>
    sql === "PRAGMA database_list"
      ? [
          { seq: 0, name: "main", file: "/tmp/main.sqlite" },
          ...attached.map((name, index) => ({
            seq: index + 2,
            name,
            file: `/tmp/${index}.sqlite`,
          })),
        ]
      : all(sql, params);
  (driver as unknown as { db: unknown }).db = {
    isOpen: true,
    all: vi.fn(databaseList),
    get: vi.fn(get),
  };
  return driver;
}

describe("SQLite trigger metadata", () => {
  it("matches the trigger table case-insensitively", async () => {
    const all = vi.fn((sql: string, params?: unknown[]) => {
      expect(sql).toBe(
        `SELECT name, sql FROM "main".sqlite_master WHERE type='trigger' AND tbl_name = ? COLLATE NOCASE ORDER BY name`,
      );
      expect(params).toEqual(["users"]);
      return [
        {
          name: "tr",
          sql: "CREATE TRIGGER tr AFTER INSERT ON USERS BEGIN SELECT 1; END",
        },
      ];
    });
    const get = vi.fn((sql: string, params?: unknown[]) => {
      expect(sql).toBe(
        `SELECT sql FROM "main".sqlite_master WHERE type='trigger' AND tbl_name = ? COLLATE NOCASE AND name = ?`,
      );
      expect(params).toEqual(["users", "tr"]);
      return {
        sql: "CREATE TRIGGER tr AFTER INSERT ON USERS BEGIN SELECT 1; END",
      };
    });
    const driver = driverWithDb(all, get);

    await expect(driver.getTriggers("main", "main", "users")).resolves.toEqual([
      expect.objectContaining({
        name: "tr",
        timing: "after",
        events: ["insert"],
      }),
    ]);
    await expect(
      driver.getTriggerDDL("main", "main", "users", "tr"),
    ).resolves.toBe(
      "CREATE TRIGGER tr AFTER INSERT ON USERS BEGIN SELECT 1; END;",
    );
  });
});
