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

  it("keeps user-named DEFAULT constraint names and leaves system names out", async () => {
    const driver = makeDriver();
    const column = {
      DATA_TYPE: "nvarchar",
      max_length: 100,
      precision: 0,
      scale: 0,
      IS_NULLABLE: 0,
      is_identity: 0,
      is_computed: 0,
      COMPUTED_DEFINITION: null,
      is_persisted: 0,
      IS_PK: 0,
      PK_ORDINAL: null,
    };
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
              ...column,
              COLUMN_NAME: "note",
              COLUMN_DEFAULT: "(N'dflt')",
              DEFAULT_NAME: "df_note]x",
              DEFAULT_IS_SYSTEM_NAMED: false,
            },
            {
              ...column,
              COLUMN_NAME: "tag",
              COLUMN_DEFAULT: "(N't')",
              DEFAULT_NAME: "DF__notes__tag__1A2B3C4D",
              DEFAULT_IS_SYSTEM_NAMED: true,
            },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });

    const ddl = await driver.getCreateTableDDL("test_db", "dbo", "notes");

    expect(ddl).toBe(
      "CREATE TABLE [dbo].[notes] (\n" +
        "  [note] nvarchar(50) NOT NULL CONSTRAINT [df_note]]x] DEFAULT (N'dflt'),\n" +
        "  [tag] nvarchar(50) NOT NULL DEFAULT (N't')\n" +
        ");",
    );
  });

  it("keeps the order and direction of primary key columns", async () => {
    const driver = makeDriver();
    const column = { DATA_TYPE: "int", IS_NULLABLE: 0, IS_PK: 1 };
    attachPool(driver, (sql) => ({
      recordset: sql.includes("INFORMATION_SCHEMA.TABLES")
        ? [{ TABLE_TYPE: "BASE TABLE" }]
        : sql.includes("AS PK_DESCENDING")
          ? [
              { ...column, COLUMN_NAME: "b", PK_ORDINAL: 2 },
              {
                ...column,
                COLUMN_NAME: "a",
                PK_ORDINAL: 1,
                PK_DESCENDING: true,
              },
            ]
          : [],
    }));
    expect(await driver.getCreateTableDDL("test_db", "dbo", "t")).toContain(
      "PRIMARY KEY ([a] DESC, [b])",
    );
  });

  it("names the schema of user-defined types and keeps SPARSE, NULL and an XML schema collection", async () => {
    const driver = makeDriver();
    const column = {
      max_length: 60,
      precision: 0,
      scale: 0,
      IS_NULLABLE: 1,
      is_identity: 0,
      is_computed: 0,
      IS_PK: 0,
    };
    attachPool(driver, (sql) => ({
      recordset: sql.includes("INFORMATION_SCHEMA.TABLES")
        ? [{ TABLE_TYPE: "BASE TABLE" }]
        : sql.includes("AS USER_TYPE_SCHEMA")
          ? [
              {
                ...column,
                COLUMN_NAME: "phone",
                DATA_TYPE: "ph]one",
                USER_TYPE_SCHEMA: "types",
                COLLATION_NAME: "Latin1_General_BIN",
              },
              { ...column, COLUMN_NAME: "owner", DATA_TYPE: "sysname" },
              {
                ...column,
                COLUMN_NAME: "note",
                DATA_TYPE: "nvarchar",
                is_sparse: true,
              },
              {
                ...column,
                COLUMN_NAME: "extra",
                DATA_TYPE: "xml",
                is_column_set: true,
              },
              {
                ...column,
                COLUMN_NAME: "typed",
                DATA_TYPE: "xml",
                xml_collection_id: 65536,
                XML_COLLECTION_SCHEMA: "dbo",
                XML_COLLECTION_NAME: "or]der",
                is_xml_document: true,
              },
              {
                ...column,
                COLUMN_NAME: "guid",
                DATA_TYPE: "uniqueidentifier",
                IS_NULLABLE: 0,
                is_rowguidcol: true,
              },
              {
                ...column,
                COLUMN_NAME: "twice",
                DATA_TYPE: "int",
                IS_NULLABLE: 0,
                is_computed: 1,
                is_persisted: 1,
                COMPUTED_DEFINITION: "isnull([a],(0))*(2)",
              },
            ]
          : [],
    }));

    expect(await driver.getCreateTableDDL("test_db", "dbo", "people")).toBe(
      "CREATE TABLE [dbo].[people] (\n" +
        "  [phone] [types].[ph]]one] NULL,\n" +
        "  [owner] sysname NULL,\n" +
        "  [note] nvarchar(30) SPARSE,\n" +
        "  [extra] xml COLUMN_SET FOR ALL_SPARSE_COLUMNS,\n" +
        "  [typed] xml(DOCUMENT [dbo].[or]]der]),\n" +
        "  [guid] uniqueidentifier ROWGUIDCOL NOT NULL,\n" +
        "  [twice] AS (isnull([a],(0))*(2)) PERSISTED NOT NULL\n" +
        ");",
    );
  });
});
