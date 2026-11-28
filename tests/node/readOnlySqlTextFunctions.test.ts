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

  // They run that SQL in the calling transaction, so the READ ONLY
  // transaction of a read-only connection holds for it: the query editor
  // allows them there, as it does pgRouting. A caller that must not run SQL
  // it cannot check (MCP run_query) finds them with findUncheckedSqlTextCall.
  it.each([
    [
      "SELECT query_to_xml('select pg_terminate_backend(pid) from pg_stat_activity', true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT query_to_xml('select pg_advisory_lock(42)', true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT query_to_xml($q$select pg_reload_conf()$q$, true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT query_to_xmlschema('select 1', true, false, '')",
      "query_to_xmlschema()",
    ],
    [
      "SELECT query_to_xml_and_xmlschema('select 1', true, false, '')",
      "query_to_xml_and_xmlschema()",
    ],
    [
      "SELECT cursor_to_xml('c'::refcursor, 10, true, false, '')",
      "cursor_to_xml()",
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
      "SELECT ts_rewrite(q, $$select pg_notify('c', 'x'), null$$) FROM queries",
      "ts_rewrite()",
    ],
    [
      "SELECT * FROM xpath_table('id', 'doc', 'docs', '/a', 'true') AS t(id int, a text)",
      "xpath_table()",
    ],
    [
      "SELECT * FROM crosstab('select 1, 2, 3') AS ct(a int, b int)",
      "crosstab()",
    ],
    ["SELECT * FROM crosstab2('select 1, 2, 3')", "crosstab2()"],
    [
      "SELECT * FROM connectby('tree', 'id', 'parent', '1', 0) AS t(id int, parent int, level int)",
      "connectby()",
    ],
    // Schema-qualified, quoted, spaced and commented spellings.
    [
      "SELECT pg_catalog.query_to_xml('select 1', true, false, '')",
      "query_to_xml()",
    ],
    ["SELECT \"query_to_xml\"('select 1', true, false, '')", "query_to_xml()"],
    [
      "SELECT pg_catalog.\"query_to_xml\" ('select 1', true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT QUERY_TO_XML /* why */ ('select 1', true, false, '')",
      "query_to_xml()",
    ],
    [
      "SELECT 1 WHERE EXISTS (SELECT query_to_xml('select 1', true, false, ''))",
      "query_to_xml()",
    ],
    [
      "WITH x AS (SELECT query_to_xml('select 1', true, false, '') AS doc) SELECT doc FROM x",
      "query_to_xml()",
    ],
    [
      "SELECT * FROM (VALUES (1)) v(a), LATERAL (SELECT ts_stat('select 1')) s",
      "ts_stat()",
    ],
    [
      "EXPLAIN SELECT query_to_xml('select 1', true, false, '')",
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

  // These run the SQL outside the read-only transaction (another session,
  // another server): refused for every read-only connection.
  it.each([
    "SELECT * FROM dblink('dbname=app', 'delete from users') AS t(a int)",
    "SELECT dblink_exec('dbname=app', 'drop table users')",
    "SELECT pg_background_launch('vacuum users')",
    "SELECT run_command_on_workers('drop table users')",
    "SELECT aws_s3.query_export_to_s3('select * from users', 'bucket', 'key')",
  ])("PostgreSQL refuses %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(false);
  });

  it.each([
    "SELECT * FROM OPENROWSET('SQLNCLI', 'Server=x;Trusted_Connection=yes;', 'DELETE FROM t; SELECT 1') AS r",
    "SELECT * FROM OPENQUERY(linked, 'DELETE FROM t; SELECT 1')",
    "SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=x').db.dbo.t",
  ])("Transact-SQL refuses %s", (query) => {
    expect(allowed(query, "transactsql")).toBe(false);
  });

  it.each([
    // The three-argument form substitutes values and runs nothing.
    "SELECT ts_rewrite('a & b'::tsquery, 'a'::tsquery, 'c'::tsquery)",
    "SELECT ts_rewrite(q, (SELECT target FROM aliases LIMIT 1), f(a, b)) FROM queries",
    // The names as data, columns and tables.
    "SELECT name FROM functions WHERE name = 'query_to_xml('",
    "SELECT ts_stat, crosstab, connectby FROM report_columns",
    "SELECT * FROM crosstab",
    "SELECT t.query_to_xml FROM exports t",
    "SELECT table_to_xml('users'::regclass, true, false, '')",
    "SELECT to_tsvector('english', body), ts_headline(body, q) FROM docs",
    "SELECT xpath('/a/text()', doc) FROM docs",
  ])("PostgreSQL allows %s, and MCP finds nothing in it", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
    expect(unchecked(query)).toBeUndefined();
  });

  // A comma between "[" and "]" must not pass for the separator of a
  // third argument: the count keeps the brackets.
  it.each([
    "SELECT ts_rewrite('a'::tsquery, 'select ''a''::tsquery, ''b''::tsquery from (select pg_terminate_backend(pid) from pg_stat_activity) s --' || ARRAY[1,2]::text)",
    "SELECT ts_rewrite('a'::tsquery, 'select 1' || (ARRAY['x','y'])[1])",
    "SELECT ts_rewrite('a'::tsquery, $q$select pg_reload_conf()$q$ || arr[1:2]::text) FROM t",
    "SELECT ts_rewrite(q, 'select 1' || (SELECT ARRAY[a, b]::text FROM t)) FROM queries",
    "SELECT ts_rewrite('a'::tsquery, 'select 1' || '{a,b}'::text[]::text || ARRAY[ARRAY[1,2],ARRAY[3,4]]::text)",
    // An empty argument, brackets that do not match, braces: none of them
    // is the safe form for certain.
    "SELECT ts_rewrite[]('a'::tsquery, 'select 1' || ARRAY[1,2]::text)",
    "SELECT ts_rewrite('a'::tsquery, , 'select 1')",
    "SELECT ts_rewrite('a'::tsquery, 'select 1', )",
    "SELECT ts_rewrite('a'::tsquery, ARRAY[1, 'c'::tsquery)",
    "SELECT ts_rewrite('a'::tsquery, (1], 'c'::tsquery)",
    "SELECT ts_rewrite('a'::tsquery, {1, 2}, 'c'::tsquery)",
    "SELECT ts_rewrite('a'::tsquery, 'b'::tsquery, 'c'::tsquery, 'd')",
    "SELECT \"ts_rewrite\"('a'::tsquery, 'select 1' || ARRAY[1,2]::text)",
    "SELECT pg_catalog.ts_rewrite('a'::tsquery, 'select 1' || ARRAY[1,2]::text)",
    "WITH x AS (SELECT ts_rewrite('a'::tsquery, 'select 1' || ARRAY[1,2]::text) AS r) SELECT r FROM x",
    "SELECT 1; SELECT ts_rewrite('a'::tsquery, 'select 1' || ARRAY[1,2]::text)",
    // Arguments that cannot be counted.
    "SELECT ts_rewrite(q, a, b",
    "SELECT ts_rewrite()",
    "SELECT ts_rewrite(q)",
  ])("MCP finds a ts_rewrite that is not the three-argument form for certain: %s", (query) => {
    expect(unchecked(query)).toBe("ts_rewrite()");
  });

  it.each([
    "SELECT ts_rewrite('a'::tsquery, 'select 1' || ARRAY[1,2]::text)",
    "SELECT ts_rewrite('a'::tsquery, ARRAY[1, 'c'::tsquery)",
    "SELECT ts_rewrite(q)",
  ])("the editor allows a ts_rewrite of any form on a read-only connection: %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });

  it.each([
    "SELECT ts_rewrite('a & b'::tsquery, 'a'::tsquery, 'c'::tsquery)",
    "SELECT ts_rewrite(q, f(a, b), g(c, (d), e)) FROM queries",
    "SELECT ts_rewrite(query => q, target => t, substitute => s) FROM queries",
    "SELECT ts_rewrite(q, t, s), ts_rewrite(q, t, s) FROM queries",
    // An array argument: its comma is no separator, in either count.
    "SELECT ts_rewrite(q, (ARRAY['a'::tsquery, 'b'::tsquery])[1], 'c'::tsquery) FROM queries",
    "SELECT ts_rewrite(q, t, (ARRAY[s, s])[2]) FROM queries",
    // No call at all.
    "SELECT ts_rewrite[1] FROM t",
  ])("PostgreSQL allows the three-argument form, and MCP too: %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
    expect(unchecked(query)).toBeUndefined();
  });

  it("has no such function-level indirection to refuse in MySQL and SQLite", () => {
    // Prepared statements are statements there, and refused as such.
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
      "SELECT pg_read_binary_file('/etc/passwd')",
      "pg_read_binary_file()",
    ],
    ["postgresql", "SELECT * FROM pg_ls_dir('/')", "pg_ls_dir()"],
    ["postgresql", "SELECT * FROM pg_ls_waldir()", "pg_ls_waldir()"],
    // Added in PostgreSQL 17, and whatever a later release adds.
    [
      "postgresql",
      "SELECT * FROM pg_ls_summariesdir()",
      "pg_ls_summariesdir()",
    ],
    [
      "postgresql",
      "SELECT * FROM pg_ls_some_future_dir()",
      "pg_ls_some_future_dir()",
    ],
    [
      "postgresql",
      'SELECT * FROM "pg_ls_summariesdir"()',
      "pg_ls_summariesdir()",
    ],
    ["postgresql", "SELECT pg_stat_file('x')", "pg_stat_file()"],
    [
      "postgresql",
      "SELECT pg_file_write('/tmp/x', 'd', false)",
      "pg_file_write()",
    ],
    ["postgresql", "SELECT lo_import('/etc/passwd')", "lo_import()"],
    ["postgresql", "SELECT lo_export(1, '/tmp/x')", "lo_export()"],
    ["postgresql", "SELECT \"pg_read_file\"('/x')", "pg_read_file()"],
    ["postgresql", "SELECT 1; SELECT pg_ls_dir('/')", "pg_ls_dir()"],
    ["mysql", "SELECT LOAD_FILE('/etc/passwd')", "load_file()"],
    ["mysql", "SELECT `load_file`('/etc/passwd')", "load_file()"],
    ["sqlite", "SELECT readfile('/etc/passwd')", "readfile()"],
    ["sqlite", "PRAGMA database_list", "PRAGMA database_list"],
    ["sqlite", "pragma main.database_list", "PRAGMA database_list"],
    ["sqlite", 'PRAGMA "main".database_list', "PRAGMA database_list"],
    ["sqlite", "PRAGMA database_list;", "PRAGMA database_list"],
    ["sqlite", "SELECT file FROM pragma_database_list", "pragma_database_list"],
    [
      "sqlite",
      "SELECT file FROM [pragma_database_list]",
      "pragma_database_list",
    ],
    [
      "sqlite",
      "SELECT * FROM main.pragma_database_list()",
      "pragma_database_list",
    ],
  ] as const)("%s: finds it in %s", (dialect, query, access) => {
    expect(findServerFileAccess(query, dialect)).toBe(access);
  });

  it.each([
    ["postgresql", "SELECT 'pg_read_file(''/etc/passwd'')'"],
    ["postgresql", "SELECT pg_read_file FROM audit"],
    ["postgresql", "SELECT 1 -- pg_read_file('/etc/passwd')"],
    ["postgresql", "SELECT pg_relation_filepath('users')"],
    ["mysql", "SELECT 'load_file(x)'"],
    ["sqlite", "PRAGMA table_info(database_list_copy)"],
    // A table that happens to have the pragma's name.
    ["sqlite", "PRAGMA table_info(database_list)"],
    ["sqlite", "PRAGMA main.table_info(database_list)"],
    ["sqlite", "PRAGMA index_list('database_list')"],
    ["sqlite", "SELECT database_list FROM notes"],
    ["postgresql", "SELECT pg_ls_dir FROM audit"],
    ["sqlite", "SELECT name FROM pragma_table_info('users')"],
    // Only SQLite has the table-valued pragma.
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
    "SELECT pg_catalog.pg_file_write('/tmp/x', 'data', true)",
    "SELECT \"pg_file_write\"('/tmp/x', 'data', false)",
    "SELECT pg_file_rename('postgresql.conf', 'postgresql.conf.bak')",
    "SELECT pg_file_rename('a', 'b', 'c')",
    "SELECT pg_file_unlink('pg_hba.conf')",
    "SELECT PG_FILE_UNLINK ('pg_hba.conf')",
    "SELECT pg_file_sync('base')",
    "SELECT pg_logfile_rotate()",
    "SELECT 1 WHERE (SELECT pg_file_unlink('x'))",
  ])("PostgreSQL refuses %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(false);
  });

  it.each([
    // Reading server files is left to the database account, as before.
    "SELECT pg_file_read('postgresql.conf', 0, 100)",
    "SELECT pg_file_length('postgresql.conf')",
    "SELECT * FROM pg_logdir_ls()",
    "SELECT pg_read_file('postgresql.conf')",
    // The names as columns.
    "SELECT pg_file_write, pg_file_unlink FROM audit_columns",
  ])("PostgreSQL still allows %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });
});

describe("pgRouting functions, which run SQL passed as text", () => {
  const routing = [
    "SELECT * FROM pgr_dijkstra('select id, source, target, cost from edges', 1, 2)",
    "SELECT * FROM pgr_dijkstra('select pg_terminate_backend(1)::bigint as id, 1 as source, 2 as target, 1 as cost', 1, 2)",
    "SELECT * FROM public.pgr_astar($q$select * from edges$q$, 1, 2)",
    "SELECT * FROM \"pgr_ksp\"('select * from edges', 1, 2, 3)",
    "SELECT * FROM PGR_DRIVINGDISTANCE ('select * from edges', 1, 10)",
    "WITH r AS (SELECT * FROM pgr_dijkstra('select * from edges', 1, 2)) SELECT * FROM r",
    "SELECT 1; SELECT * FROM pgr_bfs('select * from edges', 1)",
  ];

  // A routing query on a read-only connection in the query editor.
  it.each(routing)("the read-only guard still allows %s", (query) => {
    expect(allowed(query, "postgresql")).toBe(true);
  });

  it.each(routing)("a caller that asks finds the call in %s", (query) => {
    expect(findUncheckedSqlTextCall(query, "postgresql")).toMatch(
      /^pgr_[a-z]+\(\)$/,
    );
  });

  // The internal functions the public ones call take the same SQL text
  // (signature list of pgRouting 3.6: _pgr_…, _trsp and _v4trsp).
  const internal: Array<[string, string]> = [
    [
      "SELECT * FROM _pgr_dijkstra('select pg_terminate_backend(1)::bigint as id, 1 as source, 2 as target, 1 as cost', ARRAY[1]::bigint[], ARRAY[2]::bigint[], true, false, true, 0)",
      "_pgr_dijkstra()",
    ],
    [
      "SELECT * FROM _pgr_ksp('select * from edges', 1, 2, 2, true, false)",
      "_pgr_ksp()",
    ],
    [
      "SELECT _pgr_get_statement('select pg_terminate_backend(1)')",
      "_pgr_get_statement()",
    ],
    [
      "SELECT * FROM public._pgr_astar($q$select * from edges$q$, 'select 1', true, 5, 1, 1, false)",
      "_pgr_astar()",
    ],
    [
      "SELECT * FROM \"_pgr_dijkstra\"('select * from edges', 'select 1', true, false, true)",
      "_pgr_dijkstra()",
    ],
    [
      "SELECT * FROM public.\"_PGR_KSP\" ('select * from edges', 1, 2, 2, true, false)",
      "_pgr_ksp()",
    ],
    ["SELECT * FROM __pgr_future('select * from edges')", "__pgr_future()"],
    [
      "SELECT * FROM _trsp('select * from edges', 'select 1', ARRAY[1], ARRAY[2], true)",
      "_trsp()",
    ],
    [
      "SELECT * FROM _v4trsp('select * from edges', 'select 1', ARRAY[1], ARRAY[2], true)",
      "_v4trsp()",
    ],
    [
      "SELECT * FROM public._V4TRSP ('select * from edges', 'select 1', 'select 2', true)",
      "_v4trsp()",
    ],
    [
      "SELECT * FROM \"_trsp\"('select * from edges', 'select 1', ARRAY[1], ARRAY[2], true)",
      "_trsp()",
    ],
    [
      "SELECT * FROM pg_catalog.\"_v4trsp\"('select * from edges', 'select 1', 'select 2', true)",
      "_v4trsp()",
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
    "SELECT _trspx('select 1')",
    "SELECT my_trsp('select 1')",
    "SELECT _v5trsp('select 1')",
    "SELECT x_pgr_dijkstra('select 1')",
    "SELECT pgr_cost FROM edges",
    "SELECT 'pgr_dijkstra(''select 1'', 1, 2)' AS example",
    "SELECT 1 -- pgr_dijkstra('select 1', 1, 2)",
    "SELECT my_pgr_wrapper(1)",
    "SELECT id, source, target FROM edges WHERE cost < 5",
  ])("finds nothing in %s", (query) => {
    expect(findUncheckedSqlTextCall(query, "postgresql")).toBeUndefined();
  });

  it("answers for text it cannot scan as if it had found a call", () => {
    expect(findUncheckedSqlTextCall("SELECT 'unterminated", "postgresql")).toBe(
      "text that cannot be classified",
    );
  });
});
