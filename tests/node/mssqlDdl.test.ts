import * as mssql from "mssql";
import { describe, expect, it, vi } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const baseConfig = {
  id: "mssql-ddl-test",
  name: "MSSQL DDL Test",
  type: "mssql",
  host: "127.0.0.1",
  port: 1433,
  database: "test_db",
  username: "user",
  password: "pass",
} as const satisfies Partial<ConnectionConfig>;

type QueryResult = { recordset: Array<Record<string, unknown>> };

function makeDriver(): MSSQLDriver {
  return new MSSQLDriver(baseConfig as ConnectionConfig);
}

function attachPool(
  driver: MSSQLDriver,
  queryHandler: (sql: string) => QueryResult,
) {
  const query = vi.fn((sql: string) => Promise.resolve(queryHandler(sql)));
  const input = vi.fn().mockReturnThis();
  const request = vi.fn(() => ({ query, input }));
  const pool = {
    request,
    close: vi.fn(),
    on: vi.fn(),
  };
  (driver as unknown as { pool: typeof pool }).pool = pool;
  return { pool, request, query, input };
}

describe("MSSQL DDL generation", () => {
  it.each([
    "view",
    "function",
    "procedure",
  ] as const)("binds apostrophes and bracket delimiters when loading %s DDL", async (kind) => {
    const driver = makeDriver();
    const { query, input } = attachPool(driver, (sql) => ({
      recordset: sql.includes("INFORMATION_SCHEMA.TABLES")
        ? [{ TABLE_TYPE: "VIEW" }]
        : [{ def: "definition" }],
    }));
    const database = "db's]name";
    const schema = "schema's]name";
    const name = "O'Brien]";
    const result =
      kind === "view"
        ? await driver.getCreateTableDDL(database, schema, name)
        : await driver.getRoutineDefinition(database, schema, name, kind);
    expect(result).toBe("definition");
    expect(query).toHaveBeenLastCalledWith(
      "SELECT sm.definition AS def FROM [db's]]name].sys.sql_modules sm WHERE sm.object_id = OBJECT_ID(@objectName)",
    );
    expect(input).toHaveBeenCalledWith(
      "objectName",
      mssql.NVarChar,
      "[db's]]name].[schema's]]name].[O'Brien]]]",
    );
    expect(query.mock.calls.at(-1)?.[0]).not.toContain(name);
  });

  it("returns view definition instead of table DDL for views", async () => {
    const driver = makeDriver();
    const queries: string[] = [];
    const { request } = attachPool(driver, (sql) => {
      queries.push(sql);
      if (sql.includes("INFORMATION_SCHEMA.TABLES")) {
        return { recordset: [{ TABLE_TYPE: "VIEW" }] };
      }
      if (sql.includes("sys.sql_modules")) {
        return {
          recordset: [
            {
              def: "CREATE VIEW [test_schema].[v_employees] AS SELECT [emp_id], [emp_name] FROM [test_schema].[employees]",
            },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });

    const ddl = await driver.getCreateTableDDL(
      "test_db",
      "test_schema",
      "v_employees",
    );

    expect(ddl).toBe(
      "CREATE VIEW [test_schema].[v_employees] AS SELECT [emp_id], [emp_name] FROM [test_schema].[employees]",
    );
    expect(request).toHaveBeenCalledTimes(2);
    expect(queries[0]).toContain("INFORMATION_SCHEMA.TABLES");
    expect(queries[1]).toContain("[test_db].sys.sql_modules");
  });

  it("continues to render table DDL for base tables", async () => {
    const driver = makeDriver();
    attachPool(driver, (sql) => {
      if (sql.includes("INFORMATION_SCHEMA.TABLES")) {
        return { recordset: [{ TABLE_TYPE: "BASE TABLE" }] };
      }
      if (sql.includes("AS idx_name")) return { recordset: [] };
      if (sql.includes("AS constraint_name")) return { recordset: [] };
      if (sql.includes("sys.columns")) {
        return {
          recordset: [
            {
              COLUMN_NAME: "emp_id",
              DATA_TYPE: "int",
              max_length: 4,
              precision: 10,
              scale: 0,
              IS_NULLABLE: 0,
              is_identity: 0,
              is_computed: 0,
              COMPUTED_DEFINITION: null,
              is_persisted: 0,
              COLUMN_DEFAULT: null,
              IS_PK: 1,
              PK_ORDINAL: 1,
            },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });

    const ddl = await driver.getCreateTableDDL(
      "test_db",
      "test_schema",
      "employees",
    );

    expect(ddl).toBe(
      "CREATE TABLE [test_schema].[employees] (\n  [emp_id] int NOT NULL PRIMARY KEY\n);",
    );
  });
});
