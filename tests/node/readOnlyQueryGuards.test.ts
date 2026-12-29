import { describe, expect, it } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import type { ReadOnlyQueryGuard } from "../../src/extension/dbDrivers/types";
import {
  mayChangeDatabaseSchema,
  UNRECOGNIZED_READ_HINT,
} from "../../src/extension/utils/readOnlyGuards";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

function requireReadOnlyQueryGuard(guard: ReadOnlyQueryGuard | undefined) {
  if (!guard) {
    throw new Error("Expected driver readOnlyQueryGuard to be defined");
  }
  return guard;
}

describe("readonly query guards", () => {
  it("detects schema-changing SQL without matching comments or literals", () => {
    expect(
      mayChangeDatabaseSchema("ALTER TABLE users ADD COLUMN active int"),
    ).toBe(true);
    expect(
      mayChangeDatabaseSchema("SELECT 'DROP TABLE users' -- CREATE TABLE x"),
    ).toBe(false);
  });

  it("detects DDL hidden inside a PostgreSQL DO block", () => {
    expect(
      mayChangeDatabaseSchema(
        "DO $$ BEGIN CREATE TABLE audit_log (id int); END $$;",
      ),
    ).toBe(true);
    expect(
      mayChangeDatabaseSchema(
        "DO $migration$ BEGIN ALTER TABLE users ADD COLUMN active boolean; END $migration$;",
      ),
    ).toBe(true);
  });

  it("detects table creation, attachment, foreign imports, and renames as schema changes", () => {
    expect(
      mayChangeDatabaseSchema(
        "SELECT * INTO new_users FROM users",
        "postgresql",
      ),
    ).toBe(true);
    expect(
      mayChangeDatabaseSchema(
        "WITH src AS (SELECT 1 AS id) SELECT id INTO new_users FROM src",
        "transactsql",
      ),
    ).toBe(true);
    expect(
      mayChangeDatabaseSchema("ATTACH DATABASE 'other.db' AS other", "sqlite"),
    ).toBe(true);
    expect(mayChangeDatabaseSchema("DETACH DATABASE other", "sqlite")).toBe(
      true,
    );
    expect(
      mayChangeDatabaseSchema(
        "IMPORT FOREIGN SCHEMA remote FROM SERVER srv INTO public",
        "postgresql",
      ),
    ).toBe(true);
    expect(
      mayChangeDatabaseSchema(
        "EXEC sp_rename 'dbo.users', 'members'",
        "transactsql",
      ),
    ).toBe(true);
    expect(
      mayChangeDatabaseSchema(
        "INSERT INTO users SELECT * FROM staged_users",
        "postgresql",
      ),
    ).toBe(false);
    expect(
      mayChangeDatabaseSchema("SELECT 'INTO x' AS label", "transactsql"),
    ).toBe(false);
    expect(mayChangeDatabaseSchema("SELECT id INTO @id FROM t", "mysql")).toBe(
      false,
    );
  });

  it("allows dialect-safe read-only SQL statements", () => {
    const driver = new PostgresDriver({
      id: "pg-readonly-guard",
      name: "pg-readonly-guard",
      type: "pg",
      host: "localhost",
      port: 5432,
      database: "postgres",
      username: "postgres",
      password: "postgres",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );

    expect(guard("select 1")).toEqual({ allowed: true });
    expect(guard("show search_path")).toEqual({ allowed: true });
    expect(guard("table users")).toEqual({ allowed: true });
    expect(guard("table public.users")).toEqual({ allowed: true });
    expect(guard("table users for update").allowed).toBe(false);
    expect(
      guard("table pg_class order by pg_terminate_backend(123)").allowed,
    ).toBe(false);
    expect(guard("values (1), (2)")).toEqual({ allowed: true });
    expect(guard("explain select * from users")).toEqual({ allowed: true });
    for (const sql of ["(select 1) union all (select 2)", "table a for share"])
      expect(guard(sql)).toEqual({
        allowed: false,
        reason: `[RapiDB] Read-only SQL connections allow only read-only queries.${UNRECOGNIZED_READ_HINT}`,
      });
    expect(guard("explain analyze select * from users")).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
    expect(
      guard(
        "with moved as (delete from users returning *) select * from moved",
      ),
    ).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
    expect(guard("select * into temp_users from users")).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
  });

  it("allows dialect-specific metadata commands for MySQL and SQLite", () => {
    const mysqlDriver = new MySQLDriver({
      id: "mysql-readonly-guard",
      name: "mysql-readonly-guard",
      type: "mysql",
      host: "localhost",
      port: 3306,
      database: "mysql",
      username: "root",
      password: "root",
    } as ConnectionConfig);
    const mysqlGuard = requireReadOnlyQueryGuard(
      mysqlDriver.getCapabilities().readOnlyQueryGuard,
    );

    expect(mysqlGuard("show databases")).toEqual({ allowed: true });
    expect(mysqlGuard("describe users")).toEqual({ allowed: true });
    expect(mysqlGuard("desc select * from users")).toEqual({
      allowed: true,
    });
    expect(mysqlGuard("explain format=json select * from users")).toEqual({
      allowed: true,
    });

    const sqliteDriver = new SQLiteDriver({
      id: "sqlite-readonly-guard",
      name: "sqlite-readonly-guard",
      type: "sqlite",
      filePath: "/tmp/test.db",
    } as ConnectionConfig);
    const sqliteGuard = requireReadOnlyQueryGuard(
      sqliteDriver.getCapabilities().readOnlyQueryGuard,
    );

    expect(sqliteGuard('pragma table_xinfo("users")')).toEqual({
      allowed: true,
    });
    expect(sqliteGuard("explain query plan select * from users")).toEqual({
      allowed: true,
    });
    expect(sqliteGuard("pragma foreign_keys = on")).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
    expect(sqliteGuard("pragma journal_mode(wal)")).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
    expect(sqliteGuard('pragma table_info("users")')).toEqual({
      allowed: true,
    });
    expect(sqliteGuard("pragma optimize")).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
  });

  it.each([
    ["pg", PostgresDriver],
    ["mysql", MySQLDriver],
    ["sqlite", SQLiteDriver],
  ] as const)("allows a %s read through several CTEs and refuses it when a later CTE writes", (type, Driver) => {
    const guard = requireReadOnlyQueryGuard(
      new Driver({
        id: `${type}-several-ctes`,
        name: `${type}-several-ctes`,
        type,
        host: "localhost",
        filePath: "/tmp/test.db",
      } as ConnectionConfig).getCapabilities().readOnlyQueryGuard,
    );

    expect(
      guard(
        "WITH src AS (SELECT id FROM items), other AS (SELECT id FROM src) SELECT id FROM other ORDER BY id;",
      ),
    ).toEqual({ allowed: true });
    expect(
      guard(
        "WITH src AS (SELECT id FROM items), moved AS (DELETE FROM items RETURNING id) SELECT id FROM moved;",
      ),
    ).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only SQL connections allow only read-only queries.",
    });
  });

  it("classifies MSSQL SQL and fails closed for arbitrary Oracle SQL", () => {
    const mssqlDriver = new MSSQLDriver({
      id: "mssql-readonly-guard",
      name: "mssql-readonly-guard",
      type: "mssql",
      host: "localhost",
      port: 1433,
      database: "master",
      username: "sa",
      password: "pass",
    } as ConnectionConfig);
    const mssqlGuard = requireReadOnlyQueryGuard(
      mssqlDriver.getCapabilities().readOnlyQueryGuard,
    );

    expect(mssqlGuard("select 1")).toEqual({ allowed: true });
    expect(mssqlGuard("values (1), (2)").allowed).toBe(false);
    expect(mssqlGuard("exec sp_help users")).toEqual({
      allowed: false,
      reason: expect.stringContaining("Read-only SQL Server connections"),
    });

    const oracleDriver = new OracleDriver({
      id: "oracle-readonly-guard",
      name: "oracle-readonly-guard",
      type: "oracle",
      host: "localhost",
      port: 1521,
      serviceName: "xe",
      username: "system",
      password: "oracle",
    } as ConnectionConfig);
    const oracleGuard = requireReadOnlyQueryGuard(
      oracleDriver.getCapabilities().readOnlyQueryGuard,
    );

    for (const sql of [
      "select audit_touch() from dual",
      "select orders_seq.NEXTVAL from dual",
      "select app.orders_seq.nextval from dual",
      'select "app" . "orders seq" /* gap */ . "NEXTVAL" from dual',
      "select app /* owner */ . orders_seq . /* sequence */ NEXTVAL from dual",
      "select nextval, orders_seq_nextval, orders_seq.nextvalue from dual",
      'select "orders_seq"."nextval" from dual',
      "select q'[unterminated",
      "explain plan for select 1 from dual",
    ]) {
      expect(oracleGuard(sql), sql).toEqual({
        allowed: false,
        reason: expect.stringContaining(
          "Read-only Oracle connections allow only one supported SELECT",
        ),
      });
    }
    for (const sql of [
      "select 1 from dual",
      "with src as (select 1 from dual) select * from src",
      "select 'orders_seq.NEXTVAL' from dual",
      "select q'[orders_seq.NEXTVAL]' from dual",
      "select 1 from dual /* orders_seq.NEXTVAL */",
      'select "NEXTVAL" from dual',
      "select q'[an apostrophe's; DELETE FROM t]' as example from dual",
    ]) {
      expect(oracleGuard(sql), sql).toEqual({ allowed: true });
    }
  });

  it("uses mongosh operation parsing to block MongoDB mutations", () => {
    const driver = new MongoDBDriver({
      id: "mongo-readonly-guard",
      name: "mongo-readonly-guard",
      type: "mongodb",
      host: "localhost",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );

    expect(guard("db.users.find({ active: true })")).toEqual({
      allowed: true,
    });
    expect(guard("db.getCollectionNames()")).toEqual({ allowed: true });
    expect(
      guard(
        'db.users.aggregate([{ $match: { active: true } }, { $out: "archive" }])',
      ),
    ).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only MongoDB connections allow only find, findOne, countDocuments, getCollectionNames, and aggregate queries without $out or $merge (read-only cursor modifiers only), and db.runCommand with ping, buildInfo, find, aggregate (without $out or $merge), count, distinct, listCollections, listIndexes, collStats or dbStats.",
    });
    expect(guard("db.users.deleteMany({ active: false })")).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only MongoDB connections allow only find, findOne, countDocuments, getCollectionNames, and aggregate queries without $out or $merge (read-only cursor modifiers only), and db.runCommand with ping, buildInfo, find, aggregate (without $out or $merge), count, distinct, listCollections, listIndexes, collStats or dbStats.",
    });
  });

  it("uses Redis command parsing to block write commands", () => {
    const driver = new RedisDriver({
      id: "redis-readonly-guard",
      name: "redis-readonly-guard",
      type: "redis",
      host: "localhost",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );

    expect(guard("GET users:1")).toEqual({ allowed: true });
    expect(guard('SET users:1 "Alice"')).toEqual({
      allowed: false,
      reason: "[RapiDB] Read-only Redis connections allow only read commands.",
    });
  });

  it("uses REST method and path classification for Elasticsearch", () => {
    const driver = new ElasticsearchDriver({
      id: "es-readonly-guard",
      name: "es-readonly-guard",
      type: "elasticsearch",
      host: "localhost",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );

    expect(guard('POST /users/_search\n{"query":{"match_all":{}}}')).toEqual({
      allowed: true,
    });
    expect(guard("DELETE /users/_doc/doc-1")).toEqual({
      allowed: false,
      reason:
        '[RapiDB] Read-only Elasticsearch connections allow only GET requests, POST _search requests, and opening or closing a point in time (POST /<index>/_pit without a body, DELETE /_pit with a body of only its "id").',
    });
  });

  it.each([
    "GET /users/_doc/1?refresh=true",
    "GET /users/_doc/1?refresh",
    "GET /users/_doc/1?refresh=",
    "GET /users/_doc/1?realtime=false&refresh=true",
    "GET /users/_doc/1?refresh=wait_for",
    "GET /users/_doc/1?refresh=false",
    "GET /users/_doc/1?re%66resh=true",
    "GET /users/_search?refresh=true",
    'POST /users/_search?refresh=true\n{"query":{"match_all":{}}}',
    "GET /users/_mapping?refresh=true",
    "GET /users/_settings?refresh=true",
    "POST /users/_pit?keep_alive=1m&refresh=true",
    "GET /users/_doc/1\nGET /users/_doc/2?refresh=true",
  ])("refuses the refresh parameter on an Elasticsearch read: %s", (query) => {
    const driver = new ElasticsearchDriver({
      id: "es-readonly-refresh",
      name: "es-readonly-refresh",
      type: "elasticsearch",
      host: "localhost",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );
    expect(guard(query)).toEqual({
      allowed: false,
      reason: expect.stringMatching(
        /^\[RapiDB\] Read-only Elasticsearch queries do not send the refresh query parameter \((GET|POST) \/users\/\S+\): .*Send the request without it\.$/,
      ),
    });
  });

  it("still allows Elasticsearch reads with parameters that change nothing", () => {
    const driver = new ElasticsearchDriver({
      id: "es-readonly-params",
      name: "es-readonly-params",
      type: "elasticsearch",
      host: "localhost",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );
    for (const query of [
      "GET /users/_doc/1?realtime=false&preference=_local&routing=a",
      "GET /users/_search?request_cache=true&timeout=1s",
      "GET /users/_settings?include_defaults=true&master_timeout=5s",
      "POST /users/_pit?keep_alive=1m&preference=_local",
    ]) {
      expect(guard(query), query).toEqual({ allowed: true });
    }
  });

  it("uses DynamoDB request-shape inference to block mutations", () => {
    const driver = new DynamoDBDriver({
      id: "dynamo-readonly-guard",
      name: "dynamo-readonly-guard",
      type: "dynamodb",
      awsRegion: "us-east-1",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );

    expect(guard('{"TableName":"Users","Key":{"id":{"S":"1"}}}')).toEqual({
      allowed: true,
    });
    expect(guard('{"TableName":"Users","Item":{"id":{"S":"1"}}}')).toEqual({
      allowed: false,
      reason:
        "[RapiDB] Read-only DynamoDB connections allow only GetItem, BatchGetItem, Query, Scan, and TransactGetItems requests.",
    });
  });

  it("safe-denies malformed DynamoDB payloads", () => {
    const driver = new DynamoDBDriver({
      id: "dynamo-readonly-malformed",
      name: "dynamo-readonly-malformed",
      type: "dynamodb",
      awsRegion: "us-east-1",
    } as ConnectionConfig);
    const guard = requireReadOnlyQueryGuard(
      driver.getCapabilities().readOnlyQueryGuard,
    );

    expect(guard("{")).toEqual(
      expect.objectContaining({
        allowed: false,
        reason: expect.any(String),
      }),
    );
  });
});
