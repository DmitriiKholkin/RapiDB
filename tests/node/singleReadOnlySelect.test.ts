import { describe, expect, it, vi } from "vitest";
import {
  bindOracleRead,
  OracleReadBindingError,
} from "../../src/extension/utils/oracleReadBinding";
import { singleReadOnlySelect } from "../../src/extension/utils/singleReadOnlySelect";

describe("the SQL Server and Oracle read-only SELECT subset", () => {
  it.each([
    ["mssql", ";WITH c (id) AS (SELECT 1) SELECT TOP (10) c.id FROM c;"],
    ["mssql", "SELECT 1 AS value UNION ALL SELECT 2 ORDER BY value"],
    ["mssql", "SELECT CONVERT(decimal(10,2), -1.25e+2) AS [amount]"],
    [
      "mssql",
      "SELECT [o].[id], COUNT(*) AS n FROM [db].[sales].[orders] AS [o] LEFT JOIN dbo.items i ON i.id = o.id WHERE o.id IN (1, 2) GROUP BY o.id ORDER BY n DESC OFFSET 0 ROWS FETCH NEXT 2 ROWS ONLY",
    ],
    ["mssql", "SELECT [a]]b], N'update; go' FROM dbo.t /* comments */"],
    [
      "oracle",
      "WITH src AS (SELECT 1 AS id FROM dual) SELECT s.id, COUNT(*) AS n FROM src s JOIN dual d ON s.id = 1 GROUP BY s.id",
    ],
    [
      "oracle",
      "SELECT ROW_NUMBER() OVER (PARTITION BY t.id ORDER BY t.created_at DESC) AS rn FROM app.items t",
    ],
    [
      "oracle",
      "SELECT q'[contains a ' and ;]' AS text FROM dual /* result only */;",
    ],
    [
      "oracle",
      "SELECT CASE WHEN id NOT BETWEEN 1 AND 2 THEN 'a' ELSE 'b' END FROM items WHERE EXISTS (SELECT 1 FROM dual) FETCH FIRST 5 ROWS ONLY",
    ],
    ["oracle", "SELECT * FROM app.a_view"],
  ] as const)("accepts a supported %s query: %s", (dialect, sql) => {
    expect(singleReadOnlySelect(sql, dialect)).toHaveProperty("sql");
  });

  it.each([
    "mssql",
    "oracle",
  ] as const)("rejects unsupported %s SQL", (dialect) => {
    for (const sql of [
      "UPDATE items SET n = 1",
      "SELECT 1; SELECT 2",
      "SELECT 1 SELECT 2",
      "SELECT 1 INTO new_table",
      "SELECT * FROM items FOR UPDATE",
      "SELECT * FROM items; -- another statement\nDELETE FROM items",
      "WITH c AS (SELECT 1) DELETE FROM items",
      "WITH c AS (DELETE FROM items) SELECT * FROM c",
      "SELECT a.custom_function() FROM items",
      "SELECT custom_function() FROM items",
      'SELECT "custom_function"() FROM items',
      "SELECT * FROM",
      "SELECT (1",
      "SELECT 1 /* unterminated",
      "SELECT 'unterminated",
    ]) {
      expect(singleReadOnlySelect(sql, dialect), sql).toHaveProperty("reason");
    }
  });

  it.each([
    ["mssql", "SELECT NEXT VALUE FOR dbo.item_seq"],
    ["mssql", "SELECT @name = 1"],
    ["mssql", "SELECT * FROM dbo.items WITH (UPDLOCK)"],
    ["mssql", "SELECT * FROM server1.db1.dbo.items"],
    ["mssql", "SELECT 1\nGO"],
    ["mssql", "SELECT 1\nCHECKPOINT"],
    ["mssql", "SELECT 1\nSETUSER"],
    ["mssql", "SELECT * FROM dbo.items SETUSER"],
    ["oracle", 'SELECT app."item seq"."NEXTVAL" FROM dual'],
    ["oracle", "SELECT * FROM items@remote"],
    ["oracle", "SELECT DB_NAME() FROM dual"],
    ["oracle", "SELECT q'[unterminated"],
  ] as const)("rejects dialect-specific %s SQL: %s", (dialect, sql) => {
    expect(singleReadOnlySelect(sql, dialect)).toHaveProperty("reason");
  });

  it("returns just the validated statement and preserves its contents", () => {
    expect(
      singleReadOnlySelect(
        "-- heading\n;WITH c AS (SELECT N'foo;bar' x)\nSELECT x FROM c; -- end",
        "mssql",
      ),
    ).toEqual({
      sql: "WITH c AS (SELECT N'foo;bar' x)\nSELECT x FROM c",
    });
  });

  it("does not match Unicode word tokens to ASCII built-in names", () => {
    expect(
      singleReadOnlySelect(
        "SELECT RANK() OVER (ORDER BY 1) FROM dual",
        "oracle",
      ),
    ).toHaveProperty("reason");
    expect(
      singleReadOnlySelect('SELECT "K" FROM dual', "oracle"),
    ).toHaveProperty("sql");
  });

  it.each([
    "1d",
    "2F",
    ".25D",
    "4.5e-2f",
    "6.E+3D",
  ])("keeps the Oracle numeric suffix inside the expression: %s", (literal) => {
    const sql = `SELECT ${literal}, ${literal} AS measure FROM dual`;
    const read = singleReadOnlySelect(sql, "oracle");
    if ("reason" in read || !read.oracle)
      throw new Error("expected an Oracle SELECT plan");
    expect(
      read.oracle.query.blocks[0].items.map(({ start, end, alias }) => ({
        expression: sql.slice(start, end),
        alias,
      })),
    ).toEqual([
      { expression: literal, alias: undefined },
      { expression: literal, alias: "MEASURE" },
    ]);
  });

  it("requires a separate token for a bare alias after an Oracle number", () => {
    expect(
      singleReadOnlySelect("SELECT 1measure FROM dual", "oracle"),
    ).toHaveProperty("reason");
    expect(
      singleReadOnlySelect("SELECT 1 d FROM dual", "oracle"),
    ).toHaveProperty("oracle.query.blocks.0.items.0.alias", "D");
  });

  it("collects physical SQL Server sources for all reads, including nested queries", () => {
    const sql =
      'WITH c AS (SELECT id FROM [db].[dbo].[a]]b]) SELECT c.id FROM c JOIN (SELECT id FROM "other") t ON c.id = t.id';
    const read = singleReadOnlySelect(`-- header\n;${sql};`, "mssql");
    if ("reason" in read) throw new Error(read.reason);
    expect(
      read.mssqlSources?.map(({ name, start, end }) => [
        name,
        read.sql.slice(start, end),
      ]),
    ).toEqual([
      [["db", "dbo", "a]b"], "[db].[dbo].[a]]b]"],
      [["other"], '"other"'],
    ]);
    expect(
      singleReadOnlySelect("SELECT COUNT(*) FROM dbo.items", "mssql"),
    ).toMatchObject({ mssqlSources: [{ name: ["dbo", "items"] }] });
    expect(singleReadOnlySelect("SELECT 1", "mssql")).not.toHaveProperty(
      "mssqlSources",
    );
    expect(
      singleReadOnlySelect("SELECT CAST(1 AS NUMBER)", "mssql"),
    ).toHaveProperty("reason");
  });

  it("records the visible CTE names for differently spelled unqualified sources", () => {
    const read = singleReadOnlySelect(
      "WITH Picked AS (SELECT id FROM dbo.items), next_pick AS (SELECT id FROM [PICKED]) SELECT id FROM [NEXT_PICK]",
      "mssql",
    );
    if ("reason" in read) throw new Error(read.reason);
    expect(
      read.mssqlSources?.map(({ name, visibleCtes }) => ({
        name,
        visibleCtes,
      })),
    ).toEqual([
      { name: ["dbo", "items"], visibleCtes: undefined },
      { name: ["PICKED"], visibleCtes: ["Picked", "next_pick"] },
      { name: ["NEXT_PICK"], visibleCtes: ["Picked", "next_pick"] },
    ]);
  });
});

describe("Oracle read-only expression binding", () => {
  function bind(
    sql: string,
    resolve: (name: readonly string[]) => Promise<string[]>,
    check = async (_name: readonly string[], _column: string) => false,
    isSafe = (_column: string) => true,
  ) {
    const read = singleReadOnlySelect(sql, "oracle");
    if ("reason" in read || !read.oracle)
      throw new Error("expected an Oracle SELECT plan");
    return bindOracleRead(
      sql,
      read.oracle.range,
      read.oracle.query,
      async (name) =>
        (await resolve(name)).map((column) => ({
          name: column,
          safeScalar: isSafe(column),
        })),
      async (name, column) =>
        (await check(name, column))
          ? { name: column, safeScalar: isSafe(column) }
          : undefined,
    );
  }

  it("resolves table columns, CTE outputs, joins and a correlated subquery", async () => {
    const catalog = vi.fn(async (name: readonly string[]) =>
      name.at(-1) === "ITEMS" ? ["ID", "GROUP_ID"] : ["ID"],
    );
    const result = await bind(
      "WITH picked(n) AS (SELECT i.id FROM app.items i WHERE i.group_id IS NOT NULL) SELECT p.n, COUNT(g.id) AS nrows FROM picked p JOIN groups g ON g.id = p.n WHERE EXISTS (SELECT 1 FROM app.items x WHERE x.id = p.n) GROUP BY p.n ORDER BY nrows",
      catalog,
    );
    expect(catalog.mock.calls).toEqual([[["APP", "ITEMS"]], [["GROUPS"]]]);
    expect(result.sql).toMatch(/COUNT\("R[0-9a-z]+"\."ID"\) AS nrows/);
    expect(result.sql).toMatch(/GROUP BY "R[0-9a-z]+"\."N" ORDER BY nrows$/);
    expect(result.sql).not.toContain("p.n");
    expect(result.sql).not.toContain("x.id");
    expect(result.displayNames).toBeUndefined();
  });

  it("uses fresh correlation names without inventing SQL output aliases", async () => {
    const sql = 'SELECT t."price" * 2 FROM "Items" t';
    const cols = async () => ["price"];
    const result = await bind(sql, cols);
    expect(result.sql).toMatch(
      /^SELECT ("R[0-9a-z]+")\."price" \* 2 FROM "Items"\s+\1$/,
    );
    const repeated = await bind(sql, cols);
    expect(repeated.sql).not.toBe(result.sql);
    expect(repeated.displayNames).toEqual(result.displayNames);
    expect(result.displayNames).toEqual(['t."price" * 2']);
  });

  it("maps computed headers by their result positions even after wildcard expansion", async () => {
    const result = await bind(
      "SELECT a.*, ABS(a.price), a.price AS amount FROM items a",
      async () => ["ID", "PRICE"],
    );
    expect(result.displayNames).toEqual([
      undefined,
      undefined,
      "ABS(a.price)",
      undefined,
    ]);
  });

  it("does not shadow a real sort column with an invented computed-projection alias", async () => {
    const result = await bind(
      "SELECT price * 2 FROM items ORDER BY expr_1 FETCH FIRST 1 ROW ONLY",
      async () => ["PRICE", "EXPR_1"],
    );
    expect(result.sql).toMatch(
      /^SELECT ("R[0-9a-z]+")\."PRICE" \* 2 FROM items \1 ORDER BY \1\."EXPR_1" FETCH FIRST 1 ROW ONLY$/,
    );
  });

  it("qualifies a wildcard sort column instead of trusting an implicit output label", async () => {
    const result = await bind("SELECT * FROM items ORDER BY id", async () => [
      "ID",
    ]);
    expect(result.sql).toMatch(
      /^SELECT \* FROM items ("R[0-9a-z]+") ORDER BY \1\."ID"$/,
    );
  });

  it("checks named columns independently of wildcard projection and enclosing scopes", async () => {
    const catalog = vi.fn(async (name: readonly string[]) =>
      name[0] === "INNER_ITEMS" ? ["VISIBLE_ID"] : ["ID"],
    );
    const check = vi.fn(
      async (name: readonly string[], column: string) =>
        name[0] === "INNER_ITEMS" && column === "ID",
    );
    const sql =
      "SELECT o.id, (SELECT id FROM inner_items i) AS chosen FROM outer_items o";
    const result = await bind(sql, catalog, check);
    expect(check.mock.calls[0]?.slice(0, 2)).toEqual([["INNER_ITEMS"], "ID"]);
    expect(result.sql).toMatch(
      /^SELECT ("R[0-9a-z]+")\."ID", \(SELECT ("R[0-9a-z]+")\."ID" FROM inner_items +\2\) AS chosen FROM outer_items +\1$/,
    );
    const uncertain = new Error("describe metadata is unavailable");
    await expect(
      bind(sql, catalog, async () => {
        throw uncertain;
      }),
    ).rejects.toBe(uncertain);
  });

  it.each([
    "SELECT missing FROM items",
    'SELECT "APP"."MISSING" FROM items',
    "SELECT i.missing FROM items i",
    "SELECT id FROM items i JOIN groups g ON i.id = g.id",
    "SELECT * FROM items ORDER BY missing",
    "SELECT id FROM (SELECT missing FROM items) s",
    "WITH picks AS (SELECT id FROM items) SELECT missing FROM picks",
    "SELECT id FROM items WHERE EXISTS (SELECT missing FROM groups)",
  ])("refuses unbound or ambiguous names: %s", async (sql) => {
    await expect(bind(sql, async () => ["ID"])).rejects.toBeInstanceOf(
      OracleReadBindingError,
    );
  });

  it("accepts an explicit result alias for ordering without asking the catalog", async () => {
    const catalog = vi.fn(async () => []);
    const sql = "SELECT 1 AS value FROM dual ORDER BY value";
    expect(await bind(sql, catalog)).toEqual({ sql });
    expect(catalog).not.toHaveBeenCalled();
  });

  it.each([
    "SELECT id FROM items ORDER BY shape",
    "SELECT DISTINCT * FROM items",
    "SELECT i.* FROM items i",
    "WITH src AS (SELECT * FROM items) SELECT id FROM src",
    "SELECT id FROM items WHERE shape IS NULL",
  ])("refuses Oracle object-valued references and wildcards: %s", async (sql) => {
    await expect(
      bind(
        sql,
        async () => ["ID", "SHAPE"],
        undefined,
        (name) => name !== "SHAPE",
      ),
    ).rejects.toThrow("object or unverified types");
  });

  it("checks types for invisible columns but does not block unrelated scalar reads", async () => {
    const resolve = async () => ["ID", "SHAPE"];
    await expect(
      bind("SELECT id FROM items", resolve, undefined, (name) => name === "ID"),
    ).resolves.toHaveProperty("sql");
    await expect(
      bind(
        "SELECT id FROM items ORDER BY hidden_shape",
        resolve,
        async () => true,
        (name) => name === "ID",
      ),
    ).rejects.toThrow("object or unverified types");
  });
});
