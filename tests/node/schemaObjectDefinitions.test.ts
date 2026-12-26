import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import { SQLiteCoreDriver as SQLiteDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const mysqlConfig = {
  id: "mysql-schema-object-definitions",
  name: "MySQL Schema Objects",
  type: "mysql",
  host: "127.0.0.1",
  port: 3306,
  database: "rapidb",
  username: "root",
  password: "root",
} as const satisfies Partial<ConnectionConfig>;

const postgresConfig = {
  id: "pg-schema-object-definitions",
  name: "Postgres Schema Objects",
  type: "pg",
  host: "127.0.0.1",
  port: 5432,
  database: "rapidb",
  username: "postgres",
  password: "postgres",
} as const satisfies Partial<ConnectionConfig>;

const mssqlConfig = {
  id: "mssql-schema-object-definitions",
  name: "MSSQL Schema Objects",
  type: "mssql",
  host: "127.0.0.1",
  port: 1433,
  database: "rapidb",
  username: "sa",
  password: "Password123!",
} as const satisfies Partial<ConnectionConfig>;

const oracleConfig = {
  id: "oracle-schema-object-definitions",
  name: "Oracle Schema Objects",
  type: "oracle",
  host: "127.0.0.1",
  port: 1521,
  serviceName: "FREEPDB1",
  username: "system",
  password: "oracle",
} as const satisfies Partial<ConnectionConfig>;

const sqliteConfig = {
  id: "sqlite-schema-object-definitions",
  name: "SQLite Schema Objects",
  type: "sqlite",
  filePath: "/tmp/rapidb-schema-object-definitions.sqlite",
} as const satisfies Partial<ConnectionConfig>;

const mongodbConfig = {
  id: "mongodb-schema-object-definitions",
  name: "MongoDB Schema Objects",
  type: "mongodb",
  host: "127.0.0.1",
  port: 27017,
  database: "rapidb",
} as const satisfies Partial<ConnectionConfig>;

const dynamodbConfig = {
  id: "dynamodb-schema-object-definitions",
  name: "DynamoDB Schema Objects",
  type: "dynamodb",
  awsRegion: "us-east-1",
} as const satisfies Partial<ConnectionConfig>;

const elasticsearchConfig = {
  id: "elasticsearch-schema-object-definitions",
  name: "Elasticsearch Schema Objects",
  type: "elasticsearch",
  host: "127.0.0.1",
  port: 9200,
  database: "rapidb",
} as const satisfies Partial<ConnectionConfig>;

const redisConfig = {
  id: "redis-schema-object-definitions",
  name: "Redis Schema Objects",
  type: "redis",
  host: "127.0.0.1",
  port: 6379,
} as const satisfies Partial<ConnectionConfig>;

describe("schema object definitions", () => {
  it("lists Postgres materialized views, sequences, and types", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string) => {
      if (sql.includes("has_any_column_privilege"))
        throw Object.assign(new Error("restricted catalog"), { code: "42501" });
      if (sql.includes("information_schema.tables")) {
        return {
          rows: [
            { name: "users", type: "BASE TABLE" },
            { name: "active_users", type: "VIEW" },
          ],
        };
      }
      if (sql.includes("pg_matviews")) {
        return { rows: [{ name: "daily_users" }] };
      }
      if (sql.includes("pg_proc")) {
        return {
          rows: [
            {
              name: "refresh_users",
              routine_id: "42001",
              type: "procedure",
            },
          ],
        };
      }
      if (sql.includes("information_schema.sequences")) {
        return { rows: [{ name: "users_id_seq" }] };
      }
      if (sql.includes("FROM pg_type t")) {
        return { rows: [{ name: "user_status" }] };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });

    (
      driver as unknown as {
        withDatabasePool: (
          database: string,
          callback: (pool: { query: typeof query }) => Promise<unknown>,
        ) => Promise<unknown>;
      }
    ).withDatabasePool = async (_database, callback) => callback({ query });

    await expect(driver.listObjects("rapidb", "public")).resolves.toEqual(
      expect.arrayContaining([
        { schema: "public", name: "users", type: "table" },
        { schema: "public", name: "active_users", type: "view" },
        {
          schema: "public",
          name: "daily_users",
          type: "materializedView",
        },
        {
          schema: "public",
          name: "users_id_seq",
          type: "sequence",
        },
        { schema: "public", name: "user_status", type: "type" },
        {
          schema: "public",
          name: "refresh_users",
          type: "procedure",
          routineIdentity: "oid:42001",
        },
      ]),
    );
  });

  it("uses Postgres routine identity to fetch overloaded routine definition", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string, params?: unknown[]) => {
      if (sql.includes("WHERE p.oid = $1::oid")) {
        expect(params).toEqual(["16432"]);
        return {
          rows: [
            {
              def: "CREATE FUNCTION public.digest(bytea, text) RETURNS text LANGUAGE sql AS $$ SELECT 'x'; $$;",
            },
          ],
        };
      }

      throw new Error(`Unexpected SQL: ${sql}`);
    });

    (driver as unknown as { pool: { query: typeof query } }).pool = {
      query,
    } as never;

    await expect(
      driver.getRoutineDefinition(
        "rapidb",
        "public",
        "digest",
        "function",
        "oid:16432",
      ),
    ).resolves.toContain("digest(bytea, text)");
  });

  it("renders Postgres materialized view, sequence, and type DDL", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string, params?: unknown[]) => {
      if (sql.includes("SELECT c.relkind") && sql.includes("c.relkind IN")) {
        expect(params).toEqual(["public", "daily_users"]);
        return { rows: [{ relkind: "m" }] };
      }
      if (sql.includes("CREATE MATERIALIZED VIEW")) {
        return {
          rows: [
            {
              def: 'CREATE MATERIALIZED VIEW "public"."daily_users" AS\n SELECT 1;',
            },
          ],
        };
      }
      if (sql.includes("FROM pg_sequences")) {
        return {
          rows: [
            {
              data_type: "bigint",
              start_value: "1",
              min_value: "1",
              max_value: "9223372036854775807",
              increment_by: "1",
              cycle: false,
              cache_size: "1",
            },
          ],
        };
      }
      if (sql.includes("format_type(t.typbasetype")) {
        return {
          rows: [
            {
              typtype: "e",
              typnotnull: false,
              typdefault: null,
              base_type: null,
            },
          ],
        };
      }
      if (sql.includes("FROM pg_enum e")) {
        return {
          rows: [{ enumlabel: "active" }, { enumlabel: "archived" }],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });

    (driver as unknown as { pool: { query: typeof query } }).pool = {
      query,
    } as never;

    vi.spyOn(
      driver as unknown as { createPool(): unknown },
      "createPool",
    ).mockReturnValue({
      on: vi.fn(),
      connect: async () => ({ query, release: vi.fn() }),
      end: async () => undefined,
    } as never);
    await expect(
      driver.getCreateTableDDL("rapidb", "public", "daily_users"),
    ).resolves.toBe(
      'CREATE MATERIALIZED VIEW "public"."daily_users" AS\n SELECT 1;',
    );
    await expect(
      driver.getObjectDefinition(
        "rapidb",
        "public",
        "users_id_seq",
        "sequence",
      ),
    ).resolves.toBe(
      'CREATE SEQUENCE "public"."users_id_seq" INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 CACHE 1 NO CYCLE;',
    );
    await expect(
      driver.getObjectDefinition("rapidb", "public", "user_status", "type"),
    ).resolves.toBe(
      "CREATE TYPE \"public\".\"user_status\" AS ENUM ('active', 'archived');",
    );
  });

  it("preserves Postgres DOMAIN CHECK constraints in Show DDL", async () => {
    const driver = new PostgresDriver(postgresConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string, params?: unknown[]) => {
      if (sql.includes("format_type(t.typbasetype")) {
        expect(params).toEqual(["public", "manual_qa_domain_20261025"]);
        return {
          rows: [
            {
              type_oid: "16384",
              typtype: "d",
              typnotnull: true,
              typdefault: "0",
              base_type: "integer",
            },
          ],
        };
      }
      if (sql.includes("con.contypid = $1::oid")) {
        expect(params).toEqual(["16384"]);
        return {
          rows: [
            {
              constraint_name: "manual_qa_domain_20261025_check",
              definition: "CHECK ((VALUE >= 0) AND (VALUE <= 10))",
              is_validated: true,
            },
            {
              constraint_name: "manual_qa_domain_20261025_not_five",
              definition: "CHECK (VALUE <> 5) NOT VALID",
              is_validated: false,
            },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    (driver as unknown as { pool: { query: typeof query } }).pool = {
      query,
    } as never;

    await expect(
      driver.getObjectDefinition(
        "rapidb",
        "public",
        "manual_qa_domain_20261025",
        "type",
      ),
    ).resolves.toBe(
      'CREATE DOMAIN "public"."manual_qa_domain_20261025" AS integer DEFAULT 0 NOT NULL;\nALTER DOMAIN "public"."manual_qa_domain_20261025" ADD CONSTRAINT "manual_qa_domain_20261025_check" CHECK ((VALUE >= 0) AND (VALUE <= 10));\nALTER DOMAIN "public"."manual_qa_domain_20261025" ADD CONSTRAINT "manual_qa_domain_20261025_not_five" CHECK (VALUE <> 5) NOT VALID;',
    );
  });

  it("lists MSSQL sequences and user-defined types and renders their DDL", async () => {
    const driver = new MSSQLDriver(mssqlConfig as ConnectionConfig);
    let sequenceIsCached = 1;
    let sequenceCacheSize: number | null = 20;
    const query = vi.fn((sql: string) => {
      if (sql.includes("SERVERPROPERTY('ProductVersion')")) {
        return Promise.resolve({ recordset: [{ major_version: 11 }] });
      }
      if (sql.includes("INFORMATION_SCHEMA.TABLES")) {
        return Promise.resolve({
          recordset: [{ name: "users", type: "BASE TABLE" }],
        });
      }
      if (sql.includes("sys.objects o")) {
        return Promise.resolve({
          recordset: [{ name: "refresh_users", type: "procedure" }],
        });
      }
      if (
        sql.includes("sys.sequences seq") &&
        sql.includes("ORDER BY seq.name")
      ) {
        return Promise.resolve({ recordset: [{ name: "users_id_seq" }] });
      }
      if (sql.includes("sys.types t") && sql.includes("ORDER BY t.name")) {
        return Promise.resolve({ recordset: [{ name: "user_status" }] });
      }
      if (
        sql.includes("FROM [rapidb].sys.sequences seq") &&
        sql.includes("seq.name = @name")
      ) {
        return Promise.resolve({
          recordset: [
            {
              start_value: 10,
              increment: 5,
              minimum_value: 10,
              maximum_value: 1000,
              is_cycling: 0,
              is_cached: sequenceIsCached,
              cache_size: sequenceCacheSize,
            },
          ],
        });
      }
      if (
        sql.includes("FROM [rapidb].sys.types t") &&
        sql.includes("t.name = @name")
      ) {
        expect(sql).not.toContain("tt.is_memory_optimized");
        return Promise.resolve({
          recordset: [
            {
              base_type: "nvarchar",
              max_length: 40,
              precision: 0,
              scale: 0,
              is_nullable: 1,
            },
          ],
        });
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    const request = vi.fn(() => ({ query, input: vi.fn().mockReturnThis() }));
    (driver as unknown as { pool: { request: typeof request } }).pool = {
      request,
      close: vi.fn(),
      on: vi.fn(),
    } as never;

    await expect(driver.listObjects("rapidb", "dbo")).resolves.toEqual(
      expect.arrayContaining([
        { schema: "dbo", name: "users", type: "table" },
        { schema: "dbo", name: "users_id_seq", type: "sequence" },
        { schema: "dbo", name: "user_status", type: "type" },
      ]),
    );
    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "users_id_seq", "sequence"),
    ).resolves.toBe(
      "CREATE SEQUENCE [dbo].[users_id_seq] START WITH 10 INCREMENT BY 5 MINVALUE 10 MAXVALUE 1000 NO CYCLE CACHE 20;",
    );
    sequenceCacheSize = null;
    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "users_id_seq", "sequence"),
    ).resolves.toBe(
      "CREATE SEQUENCE [dbo].[users_id_seq] START WITH 10 INCREMENT BY 5 MINVALUE 10 MAXVALUE 1000 NO CYCLE CACHE;",
    );
    sequenceIsCached = 0;
    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "users_id_seq", "sequence"),
    ).resolves.toBe(
      "CREATE SEQUENCE [dbo].[users_id_seq] START WITH 10 INCREMENT BY 5 MINVALUE 10 MAXVALUE 1000 NO CYCLE NO CACHE;",
    );
    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "user_status", "type"),
    ).resolves.toBe("CREATE TYPE [dbo].[user_status] FROM nvarchar(20) NULL;");
  });

  it("lists MSSQL table-valued types and renders their table metadata as DDL", async () => {
    const driver = new MSSQLDriver(mssqlConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string, inputs: Map<string, unknown>) => {
      if (sql.includes("SERVERPROPERTY('ProductVersion')")) {
        return { recordset: [{ major_version: 16 }] };
      }
      if (sql.includes("INFORMATION_SCHEMA.TABLES")) {
        return { recordset: [] };
      }
      if (sql.includes("sys.objects o")) {
        return { recordset: [] };
      }
      if (sql.includes("sys.sequences seq")) {
        return { recordset: [] };
      }
      if (sql.includes("sys.types t") && sql.includes("ORDER BY t.name")) {
        return { recordset: [{ name: "manual_pair_type" }] };
      }
      if (sql.includes("sys.types t") && sql.includes("t.name = @name")) {
        expect(inputs.get("name")).toBe("manual_pair_type");
        return {
          recordset: [
            {
              is_table_type: 1,
              type_table_object_id: 700,
              is_memory_optimized: 0,
              base_type: null,
              max_length: 0,
              precision: 0,
              scale: 0,
              is_nullable: 0,
            },
          ],
        };
      }
      if (
        sql.includes("sys.columns c") &&
        sql.includes("c.object_id = @objectId")
      ) {
        expect(sql).toContain("[rapidb].sys.schemas us");
        expect(sql).not.toContain("TYPE_SCHEMA_NAME(c.user_type_id)");
        expect(inputs.get("objectId")).toBe(700);
        return {
          recordset: [
            {
              column_name: "id",
              data_type: "int",
              max_length: 4,
              precision: 10,
              scale: 0,
              is_nullable: 0,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 1,
              identity_seed: "1",
              identity_increment: "1",
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              is_xml_document: 0,
              column_default: null,
            },
            {
              column_name: "label",
              data_type: "nvarchar",
              max_length: 100,
              precision: 0,
              scale: 0,
              is_nullable: 1,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: "Latin1_General_100_CI_AS",
              xml_collection_schema: null,
              xml_collection_name: null,
              is_xml_document: 0,
              column_default: "(N'label')",
            },
            {
              column_name: "label_upper",
              data_type: "nvarchar",
              max_length: 100,
              precision: 0,
              scale: 0,
              is_nullable: 1,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 1,
              computed_definition: "upper([label])",
              is_persisted: 1,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              is_xml_document: 0,
              column_default: null,
            },
            {
              column_name: "nonpersisted_nn",
              data_type: "int",
              max_length: 4,
              precision: 10,
              scale: 0,
              is_nullable: 0,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 1,
              computed_definition: "isnull([id], 0)",
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              xml_collection_id: 0,
              is_xml_document: 0,
              default_object_id: 0,
              column_default: null,
            },
            {
              column_name: "payload",
              data_type: "xml",
              max_length: -1,
              precision: 0,
              scale: 0,
              is_nullable: 1,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: "dbo",
              xml_collection_name: "Payload",
              xml_collection_id: 23,
              is_xml_document: 1,
              column_default: null,
            },
            {
              column_name: "guid_col",
              data_type: "uniqueidentifier",
              max_length: 16,
              precision: 0,
              scale: 0,
              is_nullable: 0,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 1,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              is_xml_document: 0,
              column_default: null,
            },
            {
              column_name: "alias_col",
              data_type: "manual_alias",
              max_length: 32,
              precision: 0,
              scale: 0,
              is_nullable: 1,
              is_user_defined: 1,
              type_schema: "types",
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: "Latin1_General_100_CI_AS",
              xml_collection_schema: null,
              xml_collection_name: null,
              is_xml_document: 0,
              column_default: null,
            },
          ],
        };
      }
      if (sql.includes("sys.indexes i")) {
        return {
          recordset: [
            {
              index_id: 1,
              index_name: "PK_manual_pair_type",
              is_primary_key: 1,
              is_unique_constraint: 0,
              is_unique: 1,
              ignore_dup_key: 0,
              type_desc: "CLUSTERED",
              is_hash: 0,
              bucket_count: null,
              column_name: "id",
              key_ordinal: 1,
              is_descending_key: 0,
              is_included_column: 0,
            },
            {
              index_id: 2,
              index_name: "IX_label",
              is_primary_key: 0,
              is_unique_constraint: 0,
              is_unique: 0,
              ignore_dup_key: 0,
              type_desc: "NONCLUSTERED",
              is_hash: 0,
              bucket_count: null,
              column_name: "label",
              key_ordinal: 1,
              is_descending_key: 0,
              is_included_column: 0,
            },
            {
              index_id: 2,
              index_name: "IX_label",
              is_primary_key: 0,
              is_unique_constraint: 0,
              is_unique: 0,
              ignore_dup_key: 0,
              type_desc: "NONCLUSTERED",
              is_hash: 0,
              bucket_count: null,
              column_name: "id",
              key_ordinal: 0,
              is_descending_key: 0,
              is_included_column: 1,
            },
          ],
        };
      }
      if (sql.includes("sys.check_constraints")) {
        return {
          recordset: [
            {
              name: "CK_manual_pair_type_id",
              definition: "([id] > 0)",
            },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    const request = vi.fn(() => {
      const inputs = new Map<string, unknown>();
      const requestObject = {
        input: vi.fn((key: string, _type: unknown, value: unknown) => {
          inputs.set(key, value);
          return requestObject;
        }),
        query: (sql: string) => query(sql, inputs),
      };
      return requestObject;
    });
    (driver as unknown as { pool: { request: typeof request } }).pool = {
      request,
      close: vi.fn(),
      on: vi.fn(),
    } as never;

    await expect(driver.listObjects("rapidb", "dbo")).resolves.toEqual(
      expect.arrayContaining([
        { schema: "dbo", name: "manual_pair_type", type: "type" },
      ]),
    );
    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "manual_pair_type", "type"),
    ).resolves.toBe(
      "CREATE TYPE [dbo].[manual_pair_type] AS TABLE (\n" +
        "  [id] int NOT NULL IDENTITY (1, 1),\n" +
        "  [label] nvarchar(50) COLLATE Latin1_General_100_CI_AS NULL DEFAULT (N'label'),\n" +
        "  [label_upper] AS upper([label]) PERSISTED,\n" +
        "  [nonpersisted_nn] AS isnull([id], 0),\n" +
        "  [payload] xml (DOCUMENT [dbo].[Payload]) NULL,\n" +
        "  [guid_col] uniqueidentifier NOT NULL ROWGUIDCOL,\n" +
        "  [alias_col] [types].[manual_alias] NULL,\n" +
        "PRIMARY KEY CLUSTERED ([id] ASC),\n" +
        "INDEX [IX_label] NONCLUSTERED ([label] ASC) INCLUDE ([id]),\n" +
        "  CHECK ([id] > 0)\n" +
        ");",
    );
  });

  it("renders memory-optimized MSSQL table types with hash index metadata", async () => {
    const driver = new MSSQLDriver(mssqlConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string) => {
      if (sql.includes("SERVERPROPERTY('ProductVersion')")) {
        return { recordset: [{ major_version: 16 }] };
      }
      if (sql.includes("t.name = @name")) {
        return {
          recordset: [
            {
              is_table_type: 1,
              type_table_object_id: 701,
              is_memory_optimized: 1,
              base_type: null,
              max_length: 0,
              precision: 0,
              scale: 0,
              is_nullable: 0,
            },
          ],
        };
      }
      if (
        sql.includes("sys.columns c") &&
        sql.includes("ORDER BY c.column_id")
      ) {
        return {
          recordset: [
            {
              column_name: "id",
              data_type: "int",
              max_length: 4,
              precision: 10,
              scale: 0,
              is_nullable: 0,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              is_xml_document: 0,
              column_default: null,
            },
          ],
        };
      }
      if (sql.includes("sys.indexes i")) {
        expect(sql).toContain("sys.hash_indexes hi");
        expect(sql).toContain("i.type = 7");
        return {
          recordset: [
            {
              index_id: 1,
              index_name: "PK_manual_hash_type",
              is_primary_key: 1,
              is_unique_constraint: 0,
              is_unique: 1,
              ignore_dup_key: 0,
              type_desc: "NONCLUSTERED HASH",
              is_hash: 1,
              bucket_count: 1024,
              column_name: "id",
              key_ordinal: 1,
              is_descending_key: 0,
              is_included_column: 0,
            },
          ],
        };
      }
      if (sql.includes("sys.check_constraints")) {
        return { recordset: [] };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    const request = vi.fn(() => {
      const requestObject = {
        input: vi.fn().mockReturnThis(),
        query: (sql: string) => query(sql),
      };
      return requestObject;
    });
    (driver as unknown as { pool: { request: typeof request } }).pool = {
      request,
      close: vi.fn(),
      on: vi.fn(),
    } as never;

    const ddl = await driver.getObjectDefinition(
      "rapidb",
      "dbo",
      "manual_hash_type",
      "type",
    );
    expect(ddl).toBe(
      "CREATE TYPE [dbo].[manual_hash_type] AS TABLE (\n" +
        "  [id] int NOT NULL,\n" +
        "PRIMARY KEY NONCLUSTERED HASH ([id]) WITH (BUCKET_COUNT = 1024)\n" +
        ") WITH (MEMORY_OPTIMIZED = ON);",
    );
  });

  it("uses legacy MSSQL catalog queries before SQL Server 2014", async () => {
    const driver = new MSSQLDriver(mssqlConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string) => {
      if (sql.includes("SERVERPROPERTY('ProductVersion')")) {
        return { recordset: [{ major_version: 11 }] };
      }
      if (sql.includes("t.name = @name")) {
        expect(sql).not.toContain("tt.is_memory_optimized");
        return {
          recordset: [
            {
              is_table_type: 1,
              type_table_object_id: 702,
              is_memory_optimized: 0,
              base_type: null,
              max_length: 0,
              precision: 0,
              scale: 0,
              is_nullable: 0,
            },
          ],
        };
      }
      if (
        sql.includes("sys.columns c") &&
        sql.includes("ORDER BY c.column_id")
      ) {
        return {
          recordset: [
            {
              column_name: "value",
              data_type: "int",
              max_length: 4,
              precision: 10,
              scale: 0,
              is_nullable: 0,
              is_user_defined: 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              xml_collection_id: 0,
              is_xml_document: 0,
              default_object_id: 0,
              column_default: null,
            },
          ],
        };
      }
      if (sql.includes("sys.indexes i")) {
        expect(sql).not.toContain("sys.hash_indexes");
        expect(sql).not.toContain("i.type = 7");
        return {
          recordset: [
            {
              index_id: 1,
              index_name: "PK_manual_legacy_type",
              is_primary_key: 1,
              is_unique_constraint: 0,
              is_unique: 1,
              ignore_dup_key: 0,
              type_desc: "CLUSTERED",
              is_hash: 0,
              bucket_count: null,
              column_name: "value",
              key_ordinal: 1,
              is_descending_key: 0,
              is_included_column: 0,
            },
          ],
        };
      }
      if (sql.includes("sys.check_constraints")) {
        return { recordset: [] };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    const request = vi.fn(() => {
      const requestObject = {
        input: vi.fn().mockReturnThis(),
        query: (sql: string) => query(sql),
      };
      return requestObject;
    });
    (driver as unknown as { pool: { request: typeof request } }).pool = {
      request,
      close: vi.fn(),
      on: vi.fn(),
    } as never;

    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "manual_legacy_type", "type"),
    ).resolves.toBe(
      "CREATE TYPE [dbo].[manual_legacy_type] AS TABLE (\n" +
        "  [value] int NOT NULL,\n" +
        "PRIMARY KEY CLUSTERED ([value] ASC)\n" +
        ");",
    );
  });

  it("does not fabricate MSSQL table-type DDL when referenced metadata is missing", async () => {
    const driver = new MSSQLDriver(mssqlConfig as ConnectionConfig);
    let metadataCase: "xml" | "udt" | "default" | "unknown-version" = "xml";
    const query = vi.fn(async (sql: string) => {
      if (sql.includes("SERVERPROPERTY('ProductVersion')")) {
        return {
          recordset: [
            {
              major_version: metadataCase === "unknown-version" ? null : 16,
            },
          ],
        };
      }
      if (sql.includes("t.name = @name")) {
        return {
          recordset: [
            {
              is_table_type: 1,
              type_table_object_id: 703,
              is_memory_optimized: 0,
              base_type: null,
              max_length: 0,
              precision: 0,
              scale: 0,
              is_nullable: 0,
            },
          ],
        };
      }
      if (
        sql.includes("sys.columns c") &&
        sql.includes("ORDER BY c.column_id")
      ) {
        const isXml = metadataCase === "xml";
        const isUdt = metadataCase === "udt";
        return {
          recordset: [
            {
              column_name: "value",
              data_type: isXml ? "xml" : isUdt ? "manual_alias" : "int",
              max_length: isXml ? -1 : 4,
              precision: 10,
              scale: 0,
              is_nullable: 1,
              is_user_defined: isUdt ? 1 : 0,
              type_schema: null,
              is_computed: 0,
              computed_definition: null,
              is_persisted: 0,
              is_identity: 0,
              identity_seed: null,
              identity_increment: null,
              is_rowguidcol: 0,
              collation_name: null,
              xml_collection_schema: null,
              xml_collection_name: null,
              xml_collection_id: isXml ? 42 : 0,
              is_xml_document: 0,
              default_object_id: metadataCase === "default" ? 99 : 0,
              column_default: null,
            },
          ],
        };
      }
      if (sql.includes("sys.indexes i")) {
        return { recordset: [] };
      }
      if (sql.includes("sys.check_constraints")) {
        return { recordset: [] };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    const request = vi.fn(() => {
      const requestObject = {
        input: vi.fn().mockReturnThis(),
        query: (sql: string) => query(sql),
      };
      return requestObject;
    });
    (driver as unknown as { pool: { request: typeof request } }).pool = {
      request,
      close: vi.fn(),
      on: vi.fn(),
    } as never;

    const metadataCases: Array<"xml" | "udt" | "default" | "unknown-version"> =
      ["xml", "udt", "default", "unknown-version"];
    for (const testCase of metadataCases) {
      metadataCase = testCase;
      await expect(
        driver.getObjectDefinition(
          "rapidb",
          "dbo",
          "manual_missing_meta",
          "type",
        ),
      ).resolves.toBeNull();
    }
  });

  it("does not fabricate DDL for MSSQL CLR types without a native base type", async () => {
    const driver = new MSSQLDriver(mssqlConfig as ConnectionConfig);
    const query = vi.fn(async (sql: string) => {
      if (sql.includes("SERVERPROPERTY('ProductVersion')")) {
        return { recordset: [{ major_version: 16 }] };
      }
      if (sql.includes("t.name = @name")) {
        return {
          recordset: [
            {
              is_table_type: 0,
              type_table_object_id: null,
              is_memory_optimized: 0,
              base_type: null,
              max_length: 16,
              precision: 0,
              scale: 0,
              is_nullable: 0,
            },
          ],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    });
    const request = vi.fn(() => {
      const requestObject = {
        input: vi.fn().mockReturnThis(),
        query: (sql: string) => query(sql),
      };
      return requestObject;
    });
    (driver as unknown as { pool: { request: typeof request } }).pool = {
      request,
      close: vi.fn(),
      on: vi.fn(),
    } as never;

    await expect(
      driver.getObjectDefinition("rapidb", "dbo", "manual_clr_type", "type"),
    ).resolves.toBeNull();
  });

  it("keeps MySQL limited to tables, views, and routines", async () => {
    const driver = new MySQLDriver(mysqlConfig as ConnectionConfig);
    const query = vi.fn(
      async (options: string | { sql: string; values?: unknown[] }) => {
        const sql = typeof options === "string" ? options : options.sql;
        const values = typeof options === "string" ? undefined : options.values;

        if (sql.includes("information_schema.TABLES")) {
          expect(values).toEqual(["rapidb"]);
          return [
            [
              { name: "users", type: "BASE TABLE" },
              { name: "active_users", type: "VIEW" },
            ],
            [],
          ];
        }
        if (sql.includes("information_schema.ROUTINES")) {
          expect(values).toEqual(["rapidb"]);
          return [
            [
              { name: "refresh_users", type: "PROCEDURE" },
              { name: "users_search", type: "FUNCTION" },
            ],
            [],
          ];
        }
        throw new Error(`Unexpected SQL: ${sql}`);
      },
    );

    (driver as unknown as { pool: { query: typeof query } }).pool = {
      query,
    } as never;

    const objects = await driver.listObjects("rapidb", "ignored");

    expect(objects).toEqual([
      { schema: "rapidb", name: "users", type: "table" },
      { schema: "rapidb", name: "active_users", type: "view" },
      { schema: "rapidb", name: "refresh_users", type: "procedure" },
      { schema: "rapidb", name: "users_search", type: "function" },
    ]);
    expect(
      objects.some(
        (object) =>
          object.type === "materializedView" ||
          object.type === "sequence" ||
          object.type === "type",
      ),
    ).toBe(false);
    await expect(
      driver.getObjectDefinition("rapidb", "ignored", "user_status", "type"),
    ).resolves.toBeNull();
  });

  it("keeps SQLite limited to tables and views and returns null DDL-only definitions", async () => {
    const driver = new SQLiteDriver(sqliteConfig as ConnectionConfig);
    const all = vi.fn((sql: string) => {
      if (sql === "PRAGMA database_list") {
        return [{ seq: 0, name: "main", file: "/tmp/schema-objects.sqlite" }];
      }
      expect(sql).toContain('FROM "main".sqlite_master');
      expect(sql).toContain("type IN ('table','view')");
      return [
        { name: "users", type: "table" },
        { name: "active_users", type: "view" },
      ];
    });

    (driver as unknown as { db: { isOpen: boolean; all: typeof all } }).db = {
      isOpen: true,
      all,
    } as never;

    await expect(driver.listObjects("rapidb", "main")).resolves.toEqual([
      { schema: "main", name: "users", type: "table" },
      { schema: "main", name: "active_users", type: "view" },
    ]);
    await expect(
      driver.getObjectDefinition("rapidb", "main", "users_id_seq", "sequence"),
    ).resolves.toBeNull();
    await expect(
      driver.getObjectDefinition("rapidb", "main", "user_status", "type"),
    ).resolves.toBeNull();
  });

  it("lists MongoDB collections and views while hiding system namespaces", async () => {
    const driver = new MongoDBDriver(mongodbConfig as ConnectionConfig);
    const toArray = vi.fn().mockResolvedValue([
      { name: "system.views", type: "collection" },
      { name: "users", type: "collection" },
      { name: "active_users", type: "view" },
    ]);
    const listCollections = vi.fn().mockReturnValue({ toArray });

    (
      driver as unknown as {
        client: {
          db: (database?: string) => {
            listCollections: typeof listCollections;
          };
        };
        connected: boolean;
      }
    ).client = {
      db: vi.fn().mockReturnValue({ listCollections }),
    };
    (driver as unknown as { connected: boolean }).connected = true;

    await expect(driver.listObjects("rapidb")).resolves.toEqual([
      { schema: "rapidb", name: "users", type: "table" },
      { schema: "rapidb", name: "active_users", type: "view" },
    ]);
    expect(listCollections).toHaveBeenCalledWith(
      {},
      { nameOnly: true, authorizedCollections: true },
    );
  });

  it("renders MongoDB collection, view, and index DDL in mongosh syntax", async () => {
    const driver = new MongoDBDriver(mongodbConfig as ConnectionConfig);
    const listCollections = vi.fn(({ name }: { name?: string }) => ({
      toArray: vi.fn().mockResolvedValue(
        name === "active_users"
          ? [
              {
                name: "active_users",
                type: "view",
                options: {
                  viewOn: "users",
                  pipeline: [{ $match: { active: true } }],
                },
              },
            ]
          : [
              {
                name: "users",
                type: "collection",
                options: {
                  validator: { $jsonSchema: { bsonType: "object" } },
                },
              },
            ],
      ),
    }));
    const indexes = vi.fn().mockResolvedValue([
      {
        name: "users_by_email",
        key: { email: 1 },
        unique: true,
      },
      {
        name: "users_search",
        key: { active: 1, _fts: "text", _ftsx: 1 },
        weights: { name: 3, description: 1 },
        default_language: "english",
      },
    ]);

    (
      driver as unknown as {
        client: {
          db: (database: string) => {
            listCollections: typeof listCollections;
            collection: (name: string) => { indexes: typeof indexes };
          };
        };
        connected: boolean;
      }
    ).client = {
      db: vi.fn((_database: string) => ({
        listCollections,
        collection: vi.fn((_name: string) => ({ indexes })),
      })),
    };
    (driver as unknown as { connected: boolean }).connected = true;

    const usersIndexDDL =
      'db.getSiblingDB("rapidb").getCollection("users").createIndex(\n  { "email": 1 },\n  { "name": "users_by_email", "unique": true }\n);';
    const textIndexDDL =
      'db.getSiblingDB("rapidb").getCollection("users").createIndex(\n  { "active": 1, "name": "text", "description": "text" },\n  { "name": "users_search", "weights": { "name": 3, "description": 1 }, "default_language": "english" }\n);';
    await expect(
      driver.getCreateTableDDL("rapidb", "ignored", "users"),
    ).resolves.toBe(
      `db.getSiblingDB("rapidb").createCollection(\n  "users",\n  { "validator": { "$jsonSchema": { "bsonType": "object" } } }\n);\n\n${usersIndexDDL}\n\n${textIndexDDL}`,
    );
    await expect(
      driver.getCreateTableDDL("rapidb", "ignored", "active_users"),
    ).resolves.toBe(
      'db.getSiblingDB("rapidb").createView(\n  "active_users",\n  "users",\n  [{ "$match": { "active": true } }]\n);',
    );
    expect(listCollections).toHaveBeenCalledWith(
      { name: "active_users" },
      { nameOnly: false },
    );
    await expect(
      driver.getIndexDDL("rapidb", "ignored", "users", "users_by_email"),
    ).resolves.toBe(usersIndexDDL);
  });

  it("renders Elasticsearch index DDL with filtered settings, mappings, and aliases", async () => {
    const driver = new ElasticsearchDriver(
      elasticsearchConfig as ConnectionConfig,
    );

    (
      driver as unknown as {
        client: {
          indices: {
            get: typeof vi.fn;
          };
        };
        connected: boolean;
      }
    ).client = {
      indices: {
        get: vi.fn().mockResolvedValue({
          users: {
            settings: {
              index: {
                number_of_shards: "1",
                number_of_replicas: "1",
                provided_name: "users",
                creation_date: "1700000000000",
                uuid: "abc123",
                version: { created: "8500000" },
              },
            },
            mappings: {
              properties: {
                email: { type: "keyword" },
              },
            },
            aliases: {
              users_read: {},
            },
          },
        }),
      },
    };
    (driver as unknown as { connected: boolean }).connected = true;

    await expect(
      driver.getCreateTableDDL("default", "indices", "users"),
    ).resolves.toBe(
      'PUT /users\n{\n  "settings": {\n    "number_of_shards": "1",\n    "number_of_replicas": "1"\n  },\n  "mappings": {\n    "properties": {\n      "email": {\n        "type": "keyword"\n      }\n    }\n  },\n  "aliases": {\n    "users_read": {}\n  }\n}',
    );
  });

  it("preserves exact Oracle quoted identifiers while hiding only matching materialized-view storage tables", async () => {
    const driver = new OracleDriver(oracleConfig as ConnectionConfig);
    const close = vi.fn(async () => undefined);
    const execute = vi.fn(async (sql: string, _binds?: unknown[]) => {
      if (sql.includes("FROM all_mviews"))
        return {
          rows: [
            { MVIEW_NAME: "ORDERS", COMPILE_STATE: "VALID" },
            { MVIEW_NAME: "QuotedMv ", COMPILE_STATE: "VALID" },
            { MVIEW_NAME: "BAD_MV", COMPILE_STATE: "NEEDS_COMPILE" },
          ],
        };
      if (sql.includes("FROM all_objects"))
        return {
          rows: [
            { OBJECT_NAME: "ORDERS", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "ORDERS", OBJECT_TYPE: "MATERIALIZED VIEW" },
            { OBJECT_NAME: "orders", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "ORDERS ", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: " Orders", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "QuotedMv ", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "QuotedMv", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "quotedmv ", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "BAD_MV", OBJECT_TYPE: "TABLE" },
          ],
        };
      throw Error(`Unexpected SQL: ${sql}`);
    });
    Object.assign(driver, { getConnection: async () => ({ execute, close }) });
    expect(await driver.listObjects("FREEPDB1", "app")).toEqual([
      { schema: "app", name: "orders", type: "table" },
      { schema: "app", name: "ORDERS ", type: "table" },
      { schema: "app", name: " Orders", type: "table" },
      { schema: "app", name: "QuotedMv", type: "table" },
      { schema: "app", name: "quotedmv ", type: "table" },
      { schema: "app", name: "ORDERS", type: "materializedView" },
      { schema: "app", name: "QuotedMv ", type: "materializedView" },
      { schema: "app", name: "BAD_MV", type: "materializedView" },
    ]);
    expect(execute.mock.calls[0][0]).not.toMatch(/compile_state\s*=/i);
    expect(close).toHaveBeenCalledOnce();
    expect(execute.mock.calls.map(([, binds]) => binds)).toEqual([
      ["app"],
      ["app"],
    ]);
  });

  it("lists Oracle materialized views, sequences, and types and renders metadata DDL", async () => {
    const driver = new OracleDriver(oracleConfig as ConnectionConfig);
    const execute = vi.fn(async (sql: string) => {
      if (sql.includes("FROM all_mviews") && sql.includes("mview_name = :2")) {
        return { rows: [{ MVIEW_NAME: "DAILY_USERS" }] };
      }
      if (sql.includes("FROM all_mviews")) {
        return {
          rows: [{ MVIEW_NAME: "DAILY_USERS", COMPILE_STATE: "VALID" }],
        };
      }
      if (
        sql.includes("FROM all_objects") &&
        sql.includes("SELECT object_name, object_type")
      ) {
        return {
          rows: [
            { OBJECT_NAME: "USERS", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "DAILY_USERS", OBJECT_TYPE: "TABLE" },
            { OBJECT_NAME: "USERS_ID_SEQ", OBJECT_TYPE: "SEQUENCE" },
            { OBJECT_NAME: "USER_STATUS", OBJECT_TYPE: "TYPE" },
          ],
        };
      }
      if (sql.includes("SELECT object_type FROM all_objects")) {
        return { rows: [{ OBJECT_TYPE: "TABLE" }] };
      }
      if (sql.includes("DBMS_METADATA.SET_TRANSFORM_PARAM")) {
        return { rows: [] };
      }
      if (sql.includes("DBMS_METADATA.GET_DDL('MATERIALIZED_VIEW'")) {
        return {
          rows: [
            {
              DDL: 'CREATE MATERIALIZED VIEW "APP"."DAILY_USERS" AS SELECT 1;',
            },
          ],
        };
      }
      if (sql.includes("DBMS_METADATA.GET_DDL('SEQUENCE'")) {
        return {
          rows: [{ DDL: 'CREATE SEQUENCE "APP"."USERS_ID_SEQ" START WITH 1;' }],
        };
      }
      if (sql.includes("DBMS_METADATA.GET_DDL('TYPE'")) {
        return {
          rows: [
            {
              DDL: 'CREATE TYPE "APP"."USER_STATUS" AS OBJECT (STATUS VARCHAR2(32));',
            },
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

    const objects = await driver.listObjects("rapidb", "app");
    expect(objects).toEqual(
      expect.arrayContaining([
        { schema: "app", name: "USERS", type: "table" },
        {
          schema: "app",
          name: "DAILY_USERS",
          type: "materializedView",
        },
        { schema: "app", name: "USERS_ID_SEQ", type: "sequence" },
        { schema: "app", name: "USER_STATUS", type: "type" },
      ]),
    );
    expect(objects.filter((object) => object.name === "DAILY_USERS")).toEqual([
      { schema: "app", name: "DAILY_USERS", type: "materializedView" },
    ]);
    await expect(
      driver.getCreateTableDDL("rapidb", "app", "daily_users"),
    ).resolves.toBe(
      'CREATE MATERIALIZED VIEW "APP"."DAILY_USERS" AS SELECT 1;',
    );
    await expect(
      driver.getObjectDefinition("rapidb", "app", "users_id_seq", "sequence"),
    ).resolves.toBe('CREATE SEQUENCE "APP"."USERS_ID_SEQ" START WITH 1;');
    await expect(
      driver.getObjectDefinition("rapidb", "app", "user_status", "type"),
    ).resolves.toBe(
      'CREATE TYPE "APP"."USER_STATUS" AS OBJECT (STATUS VARCHAR2(32));',
    );
  });

  it("does not report TABLE DDL when materialized view metadata is unavailable", async () => {
    const driver = new OracleDriver(oracleConfig as ConnectionConfig);
    const execute = vi.fn(async (sql: string) => {
      if (sql.includes("FROM all_mviews")) {
        return { rows: [{ MVIEW_NAME: "DAILY_USERS" }] };
      }
      if (sql.includes("DBMS_METADATA.SET_TRANSFORM_PARAM")) {
        return { rows: [] };
      }
      if (sql.includes("DBMS_METADATA.GET_DDL('MATERIALIZED_VIEW'")) {
        throw new Error("metadata unavailable");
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

    await expect(
      driver.getCreateTableDDL("rapidb", "APP", "DAILY_USERS"),
    ).resolves.toBe(
      '-- Materialized view DDL not available for "APP"."DAILY_USERS"',
    );
    expect(execute).not.toHaveBeenCalledWith(
      expect.stringContaining("DBMS_METADATA.GET_DDL('TABLE'"),
      expect.anything(),
      expect.anything(),
    );
  });

  it("fails closed when Oracle cannot check whether an object is a materialized view", async () => {
    const driver = new OracleDriver(oracleConfig as ConnectionConfig);
    const execute = vi.fn(async (sql: string) => {
      if (sql.includes("FROM all_mviews")) {
        throw new Error("ALL_MVIEWS unavailable");
      }
      if (sql.includes("SELECT object_type FROM all_objects")) {
        return { rows: [{ OBJECT_TYPE: "TABLE" }] };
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

    await expect(
      driver.getCreateTableDDL("rapidb", "APP", "DAILY_USERS"),
    ).resolves.toBe('-- DDL not available for "APP"."DAILY_USERS"');
    expect(execute).not.toHaveBeenCalledWith(
      expect.stringContaining("DBMS_METADATA.GET_DDL('TABLE'"),
      expect.anything(),
      expect.anything(),
    );
    expect(execute).not.toHaveBeenCalledWith(
      expect.stringContaining("FROM all_tables"),
      expect.anything(),
      expect.anything(),
    );
  });

  it("declares driver-specific entity manifests for all supported drivers", () => {
    const manifests = {
      mssql: new MSSQLDriver(
        mssqlConfig as ConnectionConfig,
      ).getEntityManifest(),
      mysql: new MySQLDriver(
        mysqlConfig as ConnectionConfig,
      ).getEntityManifest(),
      postgres: new PostgresDriver(
        postgresConfig as ConnectionConfig,
      ).getEntityManifest(),
      sqlite: new SQLiteDriver(
        sqliteConfig as ConnectionConfig,
      ).getEntityManifest(),
      oracle: new OracleDriver(
        oracleConfig as ConnectionConfig,
      ).getEntityManifest(),
      mongodb: new MongoDBDriver(
        mongodbConfig as ConnectionConfig,
      ).getEntityManifest(),
      dynamodb: new DynamoDBDriver(
        dynamodbConfig as ConnectionConfig,
      ).getEntityManifest(),
      elasticsearch: new ElasticsearchDriver(
        elasticsearchConfig as ConnectionConfig,
      ).getEntityManifest(),
      redis: new RedisDriver(
        redisConfig as ConnectionConfig,
      ).getEntityManifest(),
    };

    expect(manifests).toEqual({
      mssql: {
        dbObjectKinds: [
          "table",
          "view",
          "function",
          "procedure",
          "sequence",
          "type",
        ],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
        tableSectionOverridesByObjectKind: {
          view: {
            constraints: "not_applicable",
            triggers: "not_applicable",
          },
        },
      },
      mysql: {
        dbObjectKinds: ["table", "view", "function", "procedure"],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
        tableSectionOverridesByObjectKind: {
          view: {
            constraints: "not_applicable",
            indexes: "not_applicable",
            triggers: "not_applicable",
          },
        },
      },
      postgres: {
        dbObjectKinds: [
          "table",
          "view",
          "materializedView",
          "function",
          "procedure",
          "sequence",
          "type",
        ],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
        tableSectionOverridesByObjectKind: {
          view: {
            constraints: "not_applicable",
            indexes: "not_applicable",
          },
          materializedView: {
            constraints: "not_applicable",
            triggers: "not_applicable",
          },
        },
      },
      sqlite: {
        dbObjectKinds: ["table", "view"],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
        tableSectionOverridesByObjectKind: {
          view: {
            constraints: "not_applicable",
            indexes: "not_applicable",
          },
        },
      },
      oracle: {
        dbObjectKinds: [
          "table",
          "view",
          "materializedView",
          "function",
          "procedure",
          "sequence",
          "type",
        ],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
        tableSectionOverridesByObjectKind: {
          view: {
            constraints: "not_applicable",
            indexes: "not_applicable",
          },
          materializedView: {
            constraints: "not_applicable",
            triggers: "not_applicable",
          },
        },
      },
      mongodb: {
        dbObjectKinds: ["table", "view"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "supported",
          triggers: "not_applicable",
        },
        tableSectionOverridesByObjectKind: {
          view: {
            indexes: "not_applicable",
          },
        },
      },
      dynamodb: {
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "supported",
          triggers: "not_applicable",
        },
      },
      elasticsearch: {
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "not_applicable",
          triggers: "not_applicable",
        },
      },
      redis: {
        dbObjectKinds: ["table"],
        tableSections: {
          columns: "supported",
          constraints: "not_applicable",
          indexes: "not_applicable",
          triggers: "not_applicable",
        },
      },
    });
  });
});
