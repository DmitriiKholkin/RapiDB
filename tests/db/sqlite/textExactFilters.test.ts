import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { SQLiteDriver } from "../../../src/extension/dbDrivers/sqlite";
import { SQLiteCoreDriver } from "../../../src/extension/dbDrivers/sqliteCore";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import { createProjectTempDir } from "../../runtime/tempDirectories";

const drivers: SQLiteCoreDriver[] = [];
afterEach(async () => {
  await Promise.all(drivers.splice(0).map((driver) => driver.disconnect()));
});

describe.each([
  "native",
  "worker",
  "file",
] as const)("%s SQLite storage classes", (mode) => {
  it("uses only exact numeric twins on untyped and strict ANY columns, including direct views", async () => {
    const config = {
      id: `affinity-${mode}`,
      name: "SQLite storage classes",
      type: "sqlite" as const,
      filePath:
        mode === "file"
          ? join(await createProjectTempDir("db-sqlite"), "affinities.db")
          : ":memory:",
    };
    const driver =
      mode === "native"
        ? new SQLiteCoreDriver(config)
        : new SQLiteDriver(config);
    drivers.push(driver);
    await driver.connect();
    const service = new TableReadService({
      getConnection: () => config,
      getDriver: () => driver,
    } as never);

    for (const [table, declaration] of [
      ["untyped", "(id INTEGER PRIMARY KEY, v)"],
      ["mixed", "(id INTEGER PRIMARY KEY, v ANY) STRICT"],
    ]) {
      await driver.query(`CREATE TABLE ${table} ${declaration}`);
      await driver.query(
        `INSERT INTO ${table} VALUES (1, 9223372036854775808.0), (2, '9223372036854775808'), (3, '9223372036854776000'), (4, NULL), (5, 0.1)`,
      );
      await driver.query(
        `CREATE VIEW ${table}_view AS SELECT id, v AS val FROM ${table}`,
      );
      for (const [source, name] of [
        [table, "v"],
        [`${table}_view`, "val"],
      ]) {
        const columns = await service.getColumns(config.id, "", "main", source);
        expect(columns.find((column) => column.name === name)).toMatchObject({
          category: "text",
          sqliteUntyped: true,
          filterOperators: [
            "like",
            "eq",
            "neq",
            "in",
            "is_null",
            "is_not_null",
          ],
        });
        const ids = async (operator: "eq" | "neq" | "in", value: string) =>
          (
            await service.getPage(
              config.id,
              "",
              "main",
              source,
              1,
              20,
              [{ column: name, operator, value }],
              { column: "id", direction: "asc" },
            )
          ).rows.map((row) => row.id);
        expect(await ids("eq", "9223372036854775808")).toEqual([1, 2]);
        expect(await ids("eq", "9223372036854776000")).toEqual([3]);
        expect(await ids("neq", "9223372036854775808")).toEqual([3, 5]);
        expect(
          await ids("in", "9223372036854775808, , 9223372036854776000"),
        ).toEqual([1, 2, 3]);
        expect(await ids("eq", "0.1")).toEqual([]);
        expect(
          await ids(
            "eq",
            "0.1000000000000000055511151231257827021181583404541015625",
          ),
        ).toEqual([5]);
      }
    }
  });
});

describe.each([
  "native",
  "worker",
] as const)("real in-memory %s SQLite exact text filters", (mode) => {
  it("matches whole values as entered, never superstrings or wildcards", async () => {
    const config = {
      id: "text-eq-sqlite",
      name: "Text eq SQLite",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver =
      mode === "native"
        ? new SQLiteCoreDriver(config)
        : new SQLiteDriver(config);
    drivers.push(driver);
    await driver.connect();
    await driver.query(
      "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT, nocase TEXT COLLATE NOCASE)",
    );
    const values = [
      "100",
      "1000",
      "2100",
      " 100",
      "100 ",
      String.raw`a%_*'\b`,
      "雪😀",
      "Abc",
      null,
    ];
    for (const [index, value] of values.entries())
      await driver.query("INSERT INTO items VALUES (?, ?, ?)", [
        index + 1,
        value,
        value,
      ]);
    const service = new TableReadService({
      getConnection: () => config,
      getDriver: () => driver,
    } as never);
    const ids = async (
      column: string,
      operator: "eq" | "neq" | "in",
      value: string,
    ) =>
      (
        await service.getPage(
          config.id,
          "",
          "main",
          "items",
          1,
          100,
          [{ column, operator, value }],
          { column: "id", direction: "asc" },
        )
      ).rows.map((row) => row.id);

    for (const [index, value] of values.entries()) {
      if (value === null) continue;
      expect(await ids("value", "eq", value), value).toEqual([index + 1]);
    }
    expect(await ids("value", "neq", "100")).toEqual([2, 3, 4, 5, 6, 7, 8]);
    expect(await ids("value", "in", "100, 2100, 雪😀")).toEqual([1, 3, 7]);
    for (const needle of ["%", "_", "*", "1%", "10_", "\\"]) {
      expect(await ids("value", "eq", needle), needle).toEqual([]);
    }
    expect(await ids("value", "eq", "abc")).toEqual([]);
    expect(await ids("nocase", "eq", "abc")).toEqual([8]);
  });

  it("matches numbers stored in a column without a declared type", async () => {
    const config = {
      id: "untyped-eq-sqlite",
      name: "Untyped eq SQLite",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver =
      mode === "native"
        ? new SQLiteCoreDriver(config)
        : new SQLiteDriver(config);
    drivers.push(driver);
    await driver.connect();
    await driver.query("CREATE TABLE items (id INTEGER PRIMARY KEY, value)");
    for (const [id, value] of [
      [1, 100],
      [2, "100"],
      [3, 100.5],
      [4, "100.5"],
      [5, 9007199254740993n],
      [6, "x"],
    ] as const)
      await driver.query("INSERT INTO items VALUES (?, ?)", [id, value]);
    const service = new TableReadService({
      getConnection: () => config,
      getDriver: () => driver,
    } as never);
    const ids = async (operator: "eq" | "neq" | "in", value: string) =>
      (
        await service.getPage(
          config.id,
          "",
          "main",
          "items",
          1,
          100,
          [{ column: "value", operator, value }],
          { column: "id", direction: "asc" },
        )
      ).rows.map((row) => row.id);

    expect(await ids("eq", "100")).toEqual([1, 2]);
    expect(await ids("eq", "100.5")).toEqual([3, 4]);
    expect(await ids("eq", "9007199254740993")).toEqual([5]);
    expect(await ids("eq", "9007199254740992")).toEqual([]);
    expect(await ids("neq", "100")).toEqual([3, 4, 5, 6]);
    expect(await ids("in", "x, 100.5")).toEqual([3, 4, 6]);
    // Only a number that holds the entered value exactly is added.
    expect(await ids("eq", "9007199254740993.0")).toEqual([5]);
    expect(await ids("eq", "9007199254740992.5")).toEqual([]);
    expect(await ids("in", "x,, 100,")).toEqual([1, 2, 6]);
  });

  it("treats a view column over a column without a declared type as one", async () => {
    const config = {
      id: "untyped-view-sqlite",
      name: "Untyped view SQLite",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver =
      mode === "native"
        ? new SQLiteCoreDriver(config)
        : new SQLiteDriver(config);
    drivers.push(driver);
    await driver.connect();
    await driver.query(
      "CREATE TABLE items (id INTEGER PRIMARY KEY, value, data BLOB)",
    );
    await driver.query(
      "CREATE VIEW v AS SELECT id, value, value AS alias, data FROM items",
    );
    for (const [id, value] of [
      [1, 9007199254740992n],
      [2, 9007199254740993n],
      [3, 5],
      [4, "5"],
      [5, 5.0],
      [6, "x"],
    ] as const)
      await driver.query("INSERT INTO items (id, value) VALUES (?, ?)", [
        id,
        value,
      ]);
    const service = new TableReadService({
      getConnection: () => config,
      getDriver: () => driver,
    } as never);
    const columns = await service.getColumns(config.id, "", "main", "v");
    for (const name of ["value", "alias"]) {
      expect(
        columns.find((column) => column.name === name),
        name,
      ).toMatchObject({ category: "text", sqliteUntyped: true });
    }
    // A declared BLOB keeps its type through the view.
    expect(columns.find((column) => column.name === "data")?.category).toBe(
      "binary",
    );
    const ids = async (table: string, column: string, value: string) =>
      (
        await service.getPage(
          config.id,
          "",
          "main",
          table,
          1,
          100,
          [{ column, operator: "eq", value }],
          { column: "id", direction: "asc" },
        )
      ).rows.map((row) => row.id);
    expect(await ids("v", "value", "5")).toEqual([3, 4, 5]);
    expect(await ids("v", "alias", "5")).toEqual([3, 4, 5]);
    expect(await ids("v", "value", "9007199254740993.0")).toEqual([2]);
  });

  it("orders a nullable primary key by rowid too, which SQLite lets repeat NULL", async () => {
    const config = {
      id: "nullable-key-sqlite",
      name: "Nullable key SQLite",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver =
      mode === "native"
        ? new SQLiteCoreDriver(config)
        : new SQLiteDriver(config);
    drivers.push(driver);
    await driver.connect();
    await driver.query("CREATE TABLE k (code TEXT PRIMARY KEY, n INT)");
    await driver.query(
      "CREATE TABLE w (code TEXT PRIMARY KEY, n INT) WITHOUT ROWID",
    );
    await driver.query("INSERT INTO k VALUES (NULL, 1), (NULL, 2), ('a', 3)");
    await driver.query("INSERT INTO w VALUES ('b', 1), ('a', 2)");
    const sent: string[] = [];
    const query = driver.query.bind(driver);
    driver.query = ((sql: string, ...rest: unknown[]) => {
      sent.push(sql);
      return (query as (...args: unknown[]) => ReturnType<typeof query>)(
        sql,
        ...rest,
      );
    }) as typeof driver.query;
    const service = new TableReadService({
      getConnection: () => config,
      getDriver: () => driver,
    } as never);
    const page = (table: string, number: number) =>
      service.getPage(config.id, "", "main", table, number, 2, [], null, true);

    const first = await page("k", 1);
    const second = await page("k", 2);
    expect(first.uniqueOrder).toBe(true);
    expect([...first.rows, ...second.rows].map((row) => row.n).sort()).toEqual([
      1, 2, 3,
    ]);
    expect(sent.some((sql) => /ORDER BY .*"code".*, rowid ASC/.test(sql))).toBe(
      true,
    );

    sent.length = 0;
    // WITHOUT ROWID: SQLite enforces NOT NULL on the key; no rowid exists.
    const keyed = await page("w", 1);
    expect(keyed.uniqueOrder).toBe(true);
    expect(keyed.rows.map((row) => row.code)).toEqual(["a", "b"]);
    expect(sent.some((sql) => /rowid/i.test(sql))).toBe(false);
  });
});
