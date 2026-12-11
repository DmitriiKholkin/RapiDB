import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteCoreDriver as SQLiteDriver } from "../../src/extension/dbDrivers/sqliteCore";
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
      if (sql.includes("constraint_type = 'P'")) {
        return { rows: [] };
      }
      if (sql.includes("constraint_type = 'R'")) {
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
