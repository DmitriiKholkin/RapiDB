import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteCoreDriver as SQLiteDriver } from "../../src/extension/dbDrivers/sqliteCore";
import {
  loadSchemaScope,
  PartialSchemaLoadError,
} from "../../src/extension/schema/schemaLoaders";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const mysqlConfig = {
  id: "mysql-schema-metadata",
  name: "MySQL Schema Metadata",
  type: "mysql",
  host: "127.0.0.1",
  port: 3306,
  database: "rapidb",
  username: "root",
  password: "root",
} as const satisfies Partial<ConnectionConfig>;

const postgresConfig = {
  id: "postgres-schema-metadata",
  name: "Postgres Schema Metadata",
  type: "pg",
  host: "127.0.0.1",
  port: 5432,
  database: "rapidb",
  username: "postgres",
  password: "postgres",
} as const satisfies Partial<ConnectionConfig>;

const oracleConfig = {
  id: "oracle-schema-metadata",
  name: "Oracle Schema Metadata",
  type: "oracle",
  host: "127.0.0.1",
  port: 1521,
  serviceName: "FREEPDB1",
  username: "system",
  password: "oracle",
} as const satisfies Partial<ConnectionConfig>;

const sqliteConfig = {
  id: "sqlite-schema-metadata",
  name: "SQLite Schema Metadata",
  type: "sqlite",
  filePath: "/tmp/rapidb-schema-metadata.sqlite",
} as const satisfies Partial<ConnectionConfig>;

describe("describeTable schema metadata", () => {
  it("retries missing bulk rows individually and reports partial failures by object", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    vi.spyOn(driver, "listObjects").mockResolvedValue([
      { schema: "public", name: "ok", type: "table" },
      { schema: "public", name: "broken", type: "view" },
      { schema: "public", name: "seq", type: "sequence" },
    ]);
    const col = {
      name: "id",
      type: "int",
      nullable: false,
      isPrimaryKey: true,
      isForeignKey: false,
    };
    const bulk = vi
      .spyOn(driver, "describeTables")
      .mockResolvedValue(new Map([["ok", [col]]]));
    const single = vi
      .spyOn(driver, "describeTable")
      .mockRejectedValue(new Error("not visible"));
    const result = await loadSchemaScope(driver, "rapidb", "public").catch(
      (error) => error,
    );
    expect(result).toBeInstanceOf(PartialSchemaLoadError);
    expect(result.failedObjects).toEqual(new Set(["broken"]));
    expect(result.schema.objects[0].columns).toEqual([
      { name: "id", type: "int" },
    ]);
    expect(bulk).toHaveBeenCalledWith("rapidb", "public", ["ok", "broken"]);
    expect(single).toHaveBeenCalledTimes(1);
    bulk.mockRejectedValue(new Error("old server"));
    single.mockResolvedValue([col]);
    const recovered = await loadSchemaScope(driver, "rapidb", "public");
    expect(recovered.objects[1].columns).toEqual([{ name: "id", type: "int" }]);
  });
  it("keeps interleaved columns and empty relations separate in a PostgreSQL batch", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    const query = vi.fn(async (_sql: string) => [
      { rows: [{ set_config: "off" }] },
      {
        rows: [
          {
            table_name: "a",
            column_name: "id",
            data_type: "integer",
            is_pk: true,
          },
          {
            table_name: "b",
            column_name: "id",
            data_type: "uuid",
            is_pk: false,
          },
          { table_name: "empty", column_name: null },
          { table_name: "a", column_name: "x", data_type: "text" },
        ],
      },
    ]);
    Object.assign(driver, { pool: { query } });
    const result = await driver.describeTables("rapidb", "public", [
      "a",
      "b",
      "empty",
    ]);
    // The batch plan is costed far above jit_above_cost: JIT must be off
    // inside the same message, and names never appear as SQL text.
    const sql = query.mock.calls[0][0];
    expect(sql).toMatch(/^SELECT pg_catalog\.set_config\('jit', 'off', true\)/);
    expect(sql).not.toContain('"empty"');
    expect(result.get("a")).toMatchObject([
      { name: "id", isPrimaryKey: true },
      { name: "x" },
    ]);
    expect(result.get("b")).toMatchObject([
      { name: "id", type: "uuid", isPrimaryKey: false },
    ]);
    expect(result.get("empty")).toEqual([]);
    expect(query).toHaveBeenCalledTimes(1);
  });
  it("reads MySQL batch CHECK clauses in one materialized query, only for text tables", async () => {
    const driver = new MySQLDriver(mysqlConfig as ConnectionConfig);
    const column = (TABLE_NAME: string, COLUMN_NAME: string, type: string) => ({
      TABLE_NAME,
      COLUMN_NAME,
      COLUMN_TYPE: type,
      IS_NULLABLE: "YES",
      IS_PRIMARY_KEY: 0,
      IS_FOREIGN_KEY: 0,
    });
    const query = vi.fn(async ({ sql }: { sql: string }) => [
      sql.includes("CHECK_CONSTRAINTS")
        ? [
            { TABLE_NAME: "docs", CHECK_CLAUSE: "json_valid(`body`)" },
            {
              TABLE_NAME: "docs",
              CHECK_CLAUSE: "json_valid(`note`)",
              ENFORCED: "NO",
            },
          ]
        : [
            column("docs", "body", "longtext"),
            column("docs", "note", "text"),
            column("nums", "id", "int"),
          ],
      [],
    ]);
    Object.assign(driver, { pool: { query } });

    const result = await driver.describeTables("rapidb", "rapidb", [
      "docs",
      "nums",
    ]);

    expect(result.get("docs")?.map((c) => c.exportCategory)).toEqual([
      "json",
      undefined,
    ]);
    expect(result.get("nums")).toMatchObject([{ name: "id" }]);
    expect(query).toHaveBeenCalledTimes(2);
    // Joining the two views directly took 3.4 s for 1000 tables on MySQL 8.
    const [checks] = query.mock.calls[1] as unknown as [
      { sql: string; values: unknown[] },
    ];
    expect(checks.sql).toContain("LIMIT 18446744073709551615");
    expect(checks.values).toEqual(["rapidb", ["docs"], "rapidb"]);
  });
  it("describes an Oracle batch with constant SQL and leaves named-type tables to describeTable", async () => {
    const driver = new OracleDriver(oracleConfig as ConnectionConfig);
    const column = (
      table: string,
      name: string,
      type: string,
      owner = null,
    ) => ({
      TABLE_NAME: table,
      COLUMN_NAME: name,
      DATA_TYPE: type,
      DATA_TYPE_OWNER: owner,
      DATA_LENGTH: 22,
      NULLABLE: "N",
      DATA_DEFAULT: null,
      VIRTUAL_COLUMN: "NO",
      BASE_TABLE: 1,
    });
    const execute = vi.fn(async (sql: string, _binds: unknown[]) => ({
      rows: sql.includes("all_tab_identity_cols")
        ? [{ TABLE_NAME: "A", COLUMN_NAME: "ID", GENERATION_TYPE: "ALWAYS" }]
        : sql.includes("all_constraints")
          ? [
              {
                TABLE_NAME: "A",
                COLUMN_NAME: "ID",
                POSITION: 1,
                CONSTRAINT_TYPE: "P",
              },
              {
                TABLE_NAME: "A",
                COLUMN_NAME: "DOC",
                CONSTRAINT_TYPE: "C",
                SEARCH_CONDITION_VC: "DOC IS JSON",
              },
            ]
          : [
              column("A", "ID", "NUMBER"),
              column("A", "DOC", "CLOB"),
              column("B", "O", "ADDRESS_T", "APP" as never),
            ],
    }));
    Object.assign(driver, {
      getConnection: async () => ({ execute, close: async () => undefined }),
    });

    const first = await driver.describeTables("rapidb", "APP", ["A", "B"]);
    await driver.describeTables("rapidb", "APP", ["A", "B", "C"]);

    expect(first.has("B")).toBe(false);
    expect(first.get("A")).toMatchObject([
      { name: "ID", isPrimaryKey: true, identityGeneration: "always" },
      { name: "DOC", type: "CLOB IS JSON", isPrimaryKey: false },
    ]);
    // A new IN list per batch size was a hard parse of 0.3-1.8 s each time.
    expect(new Set(execute.mock.calls.map(([sql]) => sql)).size).toBe(3);
    expect(execute.mock.calls[3][1]).toEqual([
      "APP",
      { type: "SYS.ODCIVARCHAR2LIST", val: ["A", "B", "C"] },
    ]);
  });
  it("leaves a broken SQLite object out of a batch so only it is retried", async () => {
    const driver = new SQLiteDriver(sqliteConfig as ConnectionConfig);
    vi.spyOn(driver, "describeTable").mockImplementation(
      async (_database, _schema, table) => {
        if (table === "broken_view") throw new Error("no such table: gone");
        return [];
      },
    );
    const result = await driver.describeTables("main", "main", [
      "ok",
      "broken_view",
    ]);
    expect([...result.keys()]).toEqual(["ok"]);
  });
  it("separates MySQL defaults, on-update clauses, and generated metadata", async () => {
    const driver = new MySQLDriver(mysqlConfig as ConnectionConfig);
    const rows = [
      {
        COLUMN_NAME: "id",
        COLUMN_TYPE: "int",
        IS_NULLABLE: "NO",
        COLUMN_DEFAULT: null,
        GENERATION_EXPRESSION: null,
        EXTRA: "auto_increment",
        IS_PRIMARY_KEY: 1,
        PRIMARY_KEY_ORDINAL: 1,
        IS_FOREIGN_KEY: 0,
      },
      {
        COLUMN_NAME: "created_at",
        COLUMN_TYPE: "timestamp(6)",
        IS_NULLABLE: "NO",
        COLUMN_DEFAULT: "CURRENT_TIMESTAMP(6)",
        GENERATION_EXPRESSION: null,
        EXTRA: "DEFAULT_GENERATED on update CURRENT_TIMESTAMP(6)",
        IS_PRIMARY_KEY: 0,
        PRIMARY_KEY_ORDINAL: null,
        IS_FOREIGN_KEY: 0,
      },
      {
        COLUMN_NAME: "public_id",
        COLUMN_TYPE: "char(36)",
        IS_NULLABLE: "NO",
        COLUMN_DEFAULT: "uuid()",
        GENERATION_EXPRESSION: null,
        EXTRA: "DEFAULT_GENERATED",
        IS_PRIMARY_KEY: 0,
        PRIMARY_KEY_ORDINAL: null,
        IS_FOREIGN_KEY: 0,
      },
      {
        COLUMN_NAME: "slug",
        COLUMN_TYPE: "varchar(255)",
        IS_NULLABLE: "YES",
        COLUMN_DEFAULT: null,
        GENERATION_EXPRESSION: "lcase(concat(`public_id`, '-', `created_at`))",
        EXTRA: "STORED GENERATED",
        IS_PRIMARY_KEY: 0,
        PRIMARY_KEY_ORDINAL: null,
        IS_FOREIGN_KEY: 0,
      },
      {
        COLUMN_NAME: "slug_preview",
        COLUMN_TYPE: "varchar(255)",
        IS_NULLABLE: "YES",
        COLUMN_DEFAULT: null,
        GENERATION_EXPRESSION: "lcase(`public_id`)",
        EXTRA: "VIRTUAL GENERATED",
        IS_PRIMARY_KEY: 0,
        PRIMARY_KEY_ORDINAL: null,
        IS_FOREIGN_KEY: 0,
      },
    ];
    const query = vi.fn(async () => [rows, []]);
    (driver as unknown as { pool: { query: typeof query } }).pool = {
      query,
    } as never;

    const columns = await driver.describeTable("rapidb", "rapidb", "audit_log");

    expect(columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "id",
          identityGeneration: "auto_increment",
          isComputed: false,
        }),
        expect.objectContaining({
          name: "created_at",
          defaultValue: "CURRENT_TIMESTAMP(6)",
          onUpdateExpression: "CURRENT_TIMESTAMP(6)",
        }),
        expect.objectContaining({
          name: "public_id",
          defaultValue: "uuid()",
        }),
        expect.objectContaining({
          name: "slug",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: "lcase(concat(`public_id`, '-', `created_at`))",
          generatedKind: "stored",
          isPersisted: true,
        }),
        expect.objectContaining({
          name: "slug_preview",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: "lcase(`public_id`)",
          generatedKind: "virtual",
          isPersisted: false,
        }),
      ]),
    );
  });

  it("surfaces Postgres stored and virtual generated columns without reusing defaultValue", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    const query = vi.fn(async () => ({
      rows: [
        {
          column_name: "id",
          data_type: "integer",
          is_nullable: false,
          column_default: null,
          generated_kind: null,
          identity_kind: "d",
          is_pk: true,
          pk_ordinal: 1,
          is_fk: false,
        },
        {
          column_name: "ext_id",
          data_type: "integer",
          is_nullable: false,
          column_default: null,
          generated_kind: null,
          identity_kind: "a",
          is_pk: false,
          pk_ordinal: null,
          is_fk: false,
        },
        {
          column_name: "created_at",
          data_type: "timestamp with time zone",
          is_nullable: false,
          column_default: "CURRENT_TIMESTAMP",
          generated_kind: null,
          identity_kind: null,
          is_pk: false,
          pk_ordinal: null,
          is_fk: false,
        },
        {
          column_name: "slug",
          data_type: "text",
          is_nullable: true,
          column_default: "lower(display_name)",
          generated_kind: "s",
          identity_kind: null,
          is_pk: false,
          pk_ordinal: null,
          is_fk: false,
        },
        {
          column_name: "slug_virtual",
          data_type: "text",
          is_nullable: true,
          column_default: "upper(display_name)",
          generated_kind: "v",
          identity_kind: null,
          is_pk: false,
          pk_ordinal: null,
          is_fk: false,
        },
      ],
    }));
    (driver as unknown as { pool: { query: typeof query } }).pool = {
      query,
    } as never;

    const columns = await driver.describeTable("rapidb", "public", "users");

    expect(columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "id",
          type: "integer",
          identityGeneration: "by_default",
          isComputed: false,
          generatedKind: undefined,
          computedExpression: undefined,
        }),
        expect.objectContaining({
          name: "ext_id",
          identityGeneration: "always",
          isReadOnly: true,
        }),
        expect.objectContaining({
          name: "created_at",
          defaultValue: "CURRENT_TIMESTAMP",
          isComputed: false,
        }),
        expect.objectContaining({
          name: "slug",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: "lower(display_name)",
          generatedKind: "stored",
          isPersisted: true,
        }),
        expect.objectContaining({
          name: "slug_virtual",
          type: "text",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: "upper(display_name)",
          generatedKind: "virtual",
          isPersisted: false,
        }),
      ]),
    );
    expect(columns.find((c) => c.name === "id")?.isReadOnly).toBeUndefined();
  });

  it("surfaces Oracle virtual columns separately from default expressions", async () => {
    const driver = new OracleDriver(oracleConfig as ConnectionConfig);
    const execute = vi.fn(async (sql: string) => {
      if (sql.includes("FROM all_tab_cols")) {
        return {
          rows: [
            {
              COLUMN_NAME: "CREATED_AT",
              DATA_TYPE: "TIMESTAMP",
              DATA_PRECISION: null,
              DATA_SCALE: null,
              DATA_LENGTH: 11,
              NULLABLE: "N",
              DATA_DEFAULT: "CURRENT_TIMESTAMP",
              VIRTUAL_COLUMN: "NO",
              COLUMN_ID: 1,
            },
            {
              COLUMN_NAME: "SLUG",
              DATA_TYPE: "VARCHAR2",
              DATA_PRECISION: null,
              DATA_SCALE: null,
              DATA_LENGTH: 128,
              NULLABLE: "Y",
              DATA_DEFAULT: 'LOWER("NAME")',
              VIRTUAL_COLUMN: "YES",
              COLUMN_ID: 2,
            },
            {
              COLUMN_NAME: "XML_DOC",
              DATA_TYPE: "XMLTYPE",
              DATA_PRECISION: null,
              DATA_SCALE: null,
              DATA_LENGTH: 2000,
              NULLABLE: "Y",
              DATA_DEFAULT: null,
              VIRTUAL_COLUMN: "YES",
              COLUMN_ID: 3,
            },
            ...(["ID_A", "ID_D"] as const).map((name, index) => ({
              COLUMN_NAME: name,
              DATA_TYPE: "NUMBER",
              DATA_PRECISION: null,
              DATA_SCALE: null,
              DATA_LENGTH: 22,
              NULLABLE: "N",
              DATA_DEFAULT: null,
              VIRTUAL_COLUMN: "NO",
              COLUMN_ID: 4 + index,
            })),
          ],
        };
      }
      if (sql.includes("constraint_type IN ('P', 'R')")) {
        return { rows: [] };
      }
      if (sql.includes("FROM all_tab_identity_cols")) {
        return {
          rows: [
            { COLUMN_NAME: "ID_A", GENERATION_TYPE: "ALWAYS" },
            { COLUMN_NAME: "ID_D", GENERATION_TYPE: "BY DEFAULT ON NULL" },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    (
      driver as unknown as {
        getConnection: () => Promise<{
          execute: typeof execute;
          close(): Promise<void>;
        }>;
      }
    ).getConnection = async () => ({
      execute,
      close: async () => undefined,
    });

    const columns = await driver.describeTable("rapidb", "app", "users");

    expect(columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "CREATED_AT",
          defaultValue: "CURRENT_TIMESTAMP",
          isComputed: false,
        }),
        expect.objectContaining({
          name: "SLUG",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: 'LOWER("NAME")',
          generatedKind: "virtual",
          isPersisted: false,
        }),
        expect.objectContaining({
          name: "XML_DOC",
          isComputed: false,
          computedExpression: undefined,
          generatedKind: undefined,
        }),
        expect.objectContaining({
          name: "ID_A",
          identityGeneration: "always",
          isReadOnly: true,
        }),
        expect.objectContaining({
          name: "ID_D",
          identityGeneration: "by_default",
        }),
      ]),
    );
    expect(columns.find((c) => c.name === "ID_D")?.isReadOnly).toBeUndefined();
    const ddl = await (
      driver as unknown as {
        _fallbackDDL: (
          conn: unknown,
          schema: string,
          table: string,
        ) => Promise<string>;
      }
    )._fallbackDDL({ execute }, "app", "users");
    expect(ddl).toContain('"XML_DOC" XMLTYPE');
    expect(ddl).not.toContain('"XML_DOC" XMLTYPE GENERATED');
    expect(ddl).toContain(
      '"SLUG" VARCHAR2(128) GENERATED ALWAYS AS (LOWER("NAME")) VIRTUAL',
    );
  });

  it("extracts SQLite generated expressions and storage mode from CREATE TABLE SQL", async () => {
    const driver = new SQLiteDriver(sqliteConfig as ConnectionConfig);
    const all = vi.fn((sql: string, params?: unknown[]) => {
      if (sql === "PRAGMA database_list") {
        return [{ seq: 0, name: "main", file: "/tmp/generated.sqlite" }];
      }
      if (sql.startsWith('PRAGMA "main".table_xinfo("users")')) {
        return [
          {
            name: "id",
            type: "INTEGER",
            notnull: 0,
            dflt_value: null,
            pk: 1,
            hidden: 0,
          },
          {
            name: "name",
            type: "TEXT",
            notnull: 1,
            dflt_value: null,
            pk: 0,
            hidden: 0,
          },
          {
            name: "slug_virtual",
            type: "TEXT",
            notnull: 0,
            dflt_value: null,
            pk: 0,
            hidden: 2,
          },
          {
            name: "slug_stored",
            type: "TEXT",
            notnull: 0,
            dflt_value: null,
            pk: 0,
            hidden: 3,
          },
          {
            name: "updated_at",
            type: "TEXT",
            notnull: 0,
            dflt_value: "CURRENT_TIMESTAMP",
            pk: 0,
            hidden: 0,
          },
        ];
      }
      if (sql.startsWith('PRAGMA "main".foreign_key_list("users")')) {
        return [];
      }
      if (
        sql ===
        "SELECT sql FROM \"main\".sqlite_master WHERE type='table' AND name=?"
      ) {
        expect(params).toEqual(["users"]);
        return [
          {
            sql: `CREATE TABLE "users" (
              "id" INTEGER PRIMARY KEY AUTOINCREMENT,
              "name" TEXT NOT NULL,
              "slug_virtual" TEXT GENERATED ALWAYS AS (lower("name")) VIRTUAL,
              "slug_stored" TEXT GENERATED ALWAYS AS (trim("name" || '-' || "id")) STORED,
              "updated_at" TEXT DEFAULT CURRENT_TIMESTAMP
            )`,
          },
        ];
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    (driver as unknown as { db: { isOpen: boolean; all: typeof all } }).db = {
      isOpen: true,
      all,
      get: vi.fn((sql: string) => {
        expect(sql).toBe('PRAGMA "main".table_list("users")');
        return { type: "table", wr: 0, strict: 0 };
      }),
    } as never;

    const columns = await driver.describeTable("main", "main", "users");

    expect(columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "slug_virtual",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: 'lower("name")',
          generatedKind: "virtual",
          isPersisted: false,
        }),
        expect.objectContaining({
          name: "slug_stored",
          defaultValue: undefined,
          isComputed: true,
          computedExpression: 'trim("name" || \'-\' || "id")',
          generatedKind: "stored",
          isPersisted: true,
        }),
        expect.objectContaining({
          name: "updated_at",
          defaultValue: "CURRENT_TIMESTAMP",
        }),
      ]),
    );
  });
});
