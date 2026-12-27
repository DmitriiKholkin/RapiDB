import { describe, expect, it } from "vitest";
import {
  findServerFileAccess,
  findUncheckedSqlTextCall,
  sqlReadOnlyQueryGuard,
} from "../../src/extension/utils/readOnlyGuards";
import type { QueryEditorSqlDialect } from "../../src/shared/webviewContracts";

function allowed(query: string, dialect: QueryEditorSqlDialect): boolean {
  return sqlReadOnlyQueryGuard(query, dialect).allowed;
}

describe("read-only guard: functions that run SQL given as text", () => {
  const unchecked = (query: string) =>
    findUncheckedSqlTextCall(query, "postgresql");

  it.each([
    [
      "SELECT query_to_xml('select pg_terminate_backend(pid) from pg_stat_activity', true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT query_to_xml($q$select pg_reload_conf()$q$, true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT * FROM ts_stat('select pg_cancel_backend(pid)::text::tsvector from pg_stat_activity')",
      "ts_stat()",
    ],
    [
      "SELECT ts_rewrite('a & b'::tsquery, 'select t, s from aliases')",
      "ts_rewrite()",
    ],
    [
      "SELECT * FROM crosstab('select 1, 2, 3') AS ct(a int, b int)",
      "crosstab()",
    ],
    [
      "SELECT pg_catalog.\"query_to_xml\" ('select 1', true, false, '')",
      "query_to_xml()",
    ],
    [
      "TABLE users; SELECT query_to_xml('select 1', true, false, '')",
      "query_to_xml()",
    ],
  ])("PostgreSQL allows %s in the editor; MCP finds %s", (query, call) => {
    expect(allowed(query, "postgresql")).toBe(true);
    expect(unchecked(query)).toBe(call);
  });

  it.each([
    "SELECT * FROM dblink('dbname=app', 'delete from users') AS t(a int)",
    "SELECT dblink_exec('dbname=app', 'drop table users')",
    "SELECT pg_background_launch('vacuum users')",
  ])("PostgreSQL refuses %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(false);
  });

  it.each([
    "SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;Trusted_Connection=yes;', 'DELETE FROM t; SELECT 1') AS r",
    "SELECT * FROM OPENQUERY(linked, 'DELETE FROM t; SELECT 1')",
  ])("Transact-SQL refuses %s", (query) => {
    expect(allowed(query, "transactsql")).toBe(false);
  });

  it.each([
    "SELECT ts_rewrite('a & b'::tsquery, 'a'::tsquery, 'c'::tsquery)",
    "SELECT name FROM functions WHERE name = 'query_to_xml('",
    "SELECT t.query_to_xml FROM exports t",
  ])("PostgreSQL allows %s, and MCP finds nothing in it", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
    expect(unchecked(query)).toBeUndefined();
  });

  it.each([
    "SELECT ts_rewrite('a'::tsquery, 'select 1' || (ARRAY['x','y'])[1])",
    "SELECT ts_rewrite('a'::tsquery, , 'select 1')",
    "SELECT ts_rewrite('a'::tsquery, 'b'::tsquery, 'c'::tsquery, 'd')",
    "SELECT ts_rewrite(q)",
  ])("MCP finds a ts_rewrite that is not the three-argument form for certain: %s", (query) => {
    expect(unchecked(query)).toBe("ts_rewrite()");
  });

  it.each([
    "SELECT ts_rewrite('a'::tsquery, 'select 1' || ARRAY[1,2]::text)",
  ])("the editor allows a ts_rewrite of any form on a read-only connection: %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });

  it.each([
    "SELECT ts_rewrite(q, f(a, b), g(c, (d), e)) FROM queries",
    "SELECT ts_rewrite(query => q, target => t, substitute => s) FROM queries",
  ])("PostgreSQL allows the three-argument form, and MCP too: %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
    expect(unchecked(query)).toBeUndefined();
  });

  it("has no such function-level indirection to refuse in MySQL and SQLite", () => {
    expect(allowed("PREPARE s FROM 'DELETE FROM t'; EXECUTE s", "mysql")).toBe(
      false,
    );
    expect(allowed("EXECUTE IMMEDIATE 'DELETE FROM t'", "mysql")).toBe(false);
    expect(allowed("SELECT load_extension('x')", "sqlite")).toBe(true);
    expect(findServerFileAccess("SELECT load_extension('x')", "sqlite")).toBe(
      "load_extension()",
    );
  });
});

describe("server file access finder", () => {
  it.each([
    ["postgresql", "SELECT pg_read_file('/etc/passwd')", "pg_read_file()"],
    [
      "postgresql",
      "SELECT pg_read_file_old('/etc/hostname', 0, 64)",
      "pg_read_file_old()",
    ],
    ["postgresql", "SELECT * FROM pg_hba_file_rules()", "pg_hba_file_rules()"],
    ["postgresql", "SELECT * FROM pg_ls_dir('/')", "pg_ls_dir()"],
    [
      "postgresql",
      "SELECT * FROM pg_ls_some_future_dir()",
      "pg_ls_some_future_dir()",
    ],
    ["postgresql", "SELECT lo_import('/etc/passwd')", "lo_import()"],
    ["mysql", "SELECT LOAD_FILE('/etc/passwd')", "load_file()"],
    ["sqlite", "SELECT readfile('/etc/passwd')", "readfile()"],
    ["sqlite", "PRAGMA database_list", "PRAGMA database_list"],
    ["sqlite", "SELECT file FROM pragma_database_list", "pragma_database_list"],
  ] as const)("%s: finds it in %s", (dialect, query, access) => {
    expect(findServerFileAccess(query, dialect)).toBe(access);
  });

  it.each([
    'PRAGMA "Database_List"',
    "PRAGMA [database_list]",
    'PRAGMA "main".`database_list`',
    "pragma 'database_list'",
  ])("finds the SQLite file path pragma however it is quoted: %s", (query) => {
    expect(findServerFileAccess(query, "sqlite", "sqliteFilePath")).toBe(
      "PRAGMA database_list",
    );
  });

  it.each([
    "SELECT file FROM 'pragma_database_list'",
    "SELECT file FROM main.'PRAGMA_DATABASE_LIST'",
    "SELECT 1 FROM t JOIN 'pragma_database_list' ON 1",
    "SELECT file FROM t AS a, 'pragma_database_list'()",
  ])("finds the SQLite file path table however it is quoted: %s", (query) => {
    expect(findServerFileAccess(query, "sqlite", "sqliteFilePath")).toBe(
      "pragma_database_list",
    );
  });

  it.each([
    ["postgresql", "SELECT 'pg_read_file(''/etc/passwd'')'"],
    ["postgresql", "SELECT 1 -- pg_read_file('/etc/passwd')"],
    ["postgresql", "SELECT pg_read_file_old FROM t"],
    ["sqlite", "PRAGMA table_info(database_list)"],
    ["sqlite", "PRAGMA \"table_info\"('database_list')"],
    ["sqlite", "SELECT 1, 'pragma_database_list' FROM t"],
    ["sqlite", "INSERT INTO t VALUES (1, 'pragma_database_list')"],
    ["postgresql", "SELECT * FROM pragma_database_list"],
  ] as const)("%s: finds nothing in %s", (dialect, query) => {
    expect(findServerFileAccess(query, dialect)).toBeUndefined();
  });

  it("answers for text it cannot scan as if it had found something", () => {
    expect(findServerFileAccess("SELECT 'unterminated", "postgresql")).toBe(
      "text that cannot be classified",
    );
    expect(
      findServerFileAccess("SELECT 1 /*!50000 , LOAD_FILE('/x') */", "mysql"),
    ).toBe("text that cannot be classified");
  });

  it("does not change what the read-only guard decides about a quoted name", () => {
    for (const [query, dialect] of [
      ["SELECT \"pg_read_file\"('/x')", "postgresql"],
      ['SELECT file FROM "pragma_database_list"', "sqlite"],
      ["SELECT file FROM [pragma_database_list]", "sqlite"],
      ['SELECT "load_file" FROM t', "mysql"],
    ] as const) {
      expect(allowed(query, dialect), query).toBe(true);
    }
  });
});

describe("read-only guard: adminpack functions that change server files", () => {
  it.each([
    "SELECT pg_file_write('/tmp/x', 'data', false)",
    "SELECT pg_file_rename('postgresql.conf', 'postgresql.conf.bak')",
    "SELECT PG_FILE_UNLINK ('pg_hba.conf')",
    "SELECT pg_file_sync('base')",
    "SELECT pg_logfile_rotate()",
  ])("PostgreSQL refuses %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(false);
  });

  it.each([
    "SELECT pg_file_read('postgresql.conf', 0, 100)",
    "SELECT pg_file_write, pg_file_unlink FROM audit_columns",
  ])("PostgreSQL still allows %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });
});

describe("pgRouting functions, which run SQL passed as text", () => {
  const routing = [
    "SELECT * FROM pgr_dijkstra('select pg_terminate_backend(1)::bigint as id, 1 as source, 2 as target, 1 as cost', 1, 2)",
    "SELECT * FROM \"pgr_ksp\"('select * from edges', 1, 2, 3)",
    "SELECT 1; SELECT * FROM pgr_bfs('select * from edges', 1)",
  ];

  it.each(routing)("the read-only guard still allows %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });

  it.each(routing)("a caller that asks finds the call in %s", (query) => {
    expect(findUncheckedSqlTextCall(query, "postgresql")).toMatch(
      /^pgr_[a-z]+\(\)$/,
    );
  });

  const internal: Array<[string, string]> = [
    [
      "SELECT * FROM _pgr_dijkstra('select pg_terminate_backend(1)::bigint as id, 1 as source, 2 as target, 1 as cost', ARRAY[1]::bigint[], ARRAY[2]::bigint[], true, false, true, 0)",
      "_pgr_dijkstra()",
    ],
    [
      "SELECT _pgr_get_statement('select pg_terminate_backend(1)')",
      "_pgr_get_statement()",
    ],
    [
      "SELECT * FROM \"_trsp\"('select * from edges', 'select 1', ARRAY[1], ARRAY[2], true)",
      "_trsp()",
    ],
  ];

  it.each(
    internal,
  )("a caller that asks finds the internal call in %s", (query, call) => {
    expect(findUncheckedSqlTextCall(query, "postgresql")).toBe(call);
  });

  it.each(internal)("the read-only guard still allows %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });

  it.each([
    "SELECT _trsp, _v4trsp, _pgr_cost FROM edges",
    "SELECT my_trsp('select 1')",
    "SELECT 1 -- pgr_dijkstra('select 1', 1, 2)",
  ])("finds nothing in %s", (query) => {
    expect(findUncheckedSqlTextCall(query, "postgresql")).toBeUndefined();
  });

  it("answers for text it cannot scan as if it had found a call", () => {
    expect(findUncheckedSqlTextCall("SELECT 'unterminated", "postgresql")).toBe(
      "text that cannot be classified",
    );
  });
});
