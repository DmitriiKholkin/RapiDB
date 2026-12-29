import { afterEach, describe, expect, it } from "vitest";
import { SQLiteDriver } from "../../../src/extension/dbDrivers/sqlite";
import { TableMutationService } from "../../../src/extension/table/tableMutationService";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import { coerceFilterExpressions } from "../../../src/shared/tableTypes";
import { createFakeConnectionManager } from "../../support/fakeConnectionManager";
import {
  applyChangesTransactional,
  insertTableRow,
} from "../../support/tableMutations";

const drivers: SQLiteDriver[] = [];
afterEach(async () => {
  await Promise.all(drivers.splice(0).map((driver) => driver.disconnect()));
});

async function setup(strict = false) {
  const config = {
    id: "stage4-native",
    name: "Native",
    type: "sqlite" as const,
    filePath: ":memory:",
  };
  const driver = new SQLiteDriver(config);
  drivers.push(driver);
  await driver.connect();
  await driver.query(
    `CREATE TABLE edits (id INTEGER PRIMARY KEY, amount INTEGER, bytes BLOB)${strict ? " STRICT" : ""}; INSERT INTO edits VALUES(1,0,NULL)`,
  );
  const manager = createFakeConnectionManager({
    getDriver: () => driver,
    getConnection: () => config,
  });
  const service = new TableReadService(manager as never);
  const mutations = new TableMutationService(manager as never, service);
  const columns = await service.getColumns(config.id, "", "main", "edits");
  return { config, driver, manager, service, mutations, columns };
}

describe("stage 4 review real SQLite affinity and binary persisted edits", () => {
  it.each([
    ["amount", "1.25", "real", 1.25],
    ["amount", "-0.125", "real", -0.125],
    ["bytes", "[222,173]", "blob", "DEAD"],
    ["bytes", '{"0":222,"1":173}', "blob", "DEAD"],
  ])("stores %s %s losslessly through insert and apply", async (name, value, storage, expected) => {
    const s = await setup();
    const meta = s.columns.find((column) => column.name === name);
    if (!meta) throw new Error("Missing actual metadata");
    expect(meta.category).toBe(name === "amount" ? "integer" : "binary");
    const result = await applyChangesTransactional(
      s.manager as never,
      s.config.id,
      "",
      "main",
      "edits",
      [{ primaryKeys: { id: 1 }, changes: { [name]: value } }],
      s.columns,
    );
    expect(result).toMatchObject({
      success: true,
      rowOutcomes: [{ success: true, status: "applied" }],
    });
    expect(result.warning).toBeUndefined();
    await insertTableRow(s.mutations, s.config.id, "", "main", "edits", {
      id: 2,
      [name]: value,
    });
    const expr = name === "bytes" ? "hex(bytes)" : "amount";
    const rows = (
      await s.driver.query(
        `SELECT ${expr},typeof(${name}) FROM edits ORDER BY id`,
      )
    ).rows;
    expect(rows).toEqual([
      { __col_0: expected, __col_1: storage },
      { __col_0: expected, __col_1: storage },
    ]);
  });

  it.each([
    ["", "43", 43, "integer"],
    [" STRICT", "3.25", 3.25, "real"],
    ["", "9007199254740993", "9007199254740993", "integer"],
    [" STRICT", "007", "007", "text"],
  ])("stores %s untyped/ANY input %s with the kind the user typed", async (strict, value, stored, storage) => {
    const s = await setup();
    await s.driver.query(
      `CREATE TABLE qa_mixed (id INTEGER PRIMARY KEY, mixed ${strict ? "ANY" : ""})${strict}; INSERT INTO qa_mixed VALUES(1,42),(2,'42')`,
    );
    const page = await s.service.getPage(
      s.config.id,
      "",
      "main",
      "qa_mixed",
      1,
      10,
      [],
    );
    const result = await applyChangesTransactional(
      s.manager as never,
      s.config.id,
      "",
      "main",
      "qa_mixed",
      page.rows.map((row, index) => ({
        primaryKeys: { ...page.sqliteRowIdentities?.[index] },
        changes: { mixed: value },
        originalValues: { mixed: row.mixed },
      })),
      page.columns,
    );
    expect(result).toMatchObject({ success: true });
    expect(result.warning).toBeUndefined();
    await insertTableRow(s.mutations, s.config.id, "", "main", "qa_mixed", {
      id: 3,
      mixed: value,
    });
    const rows = await s.driver.query(
      "SELECT mixed, typeof(mixed) FROM qa_mixed ORDER BY id",
      [],
    );
    expect(rows.rows).toEqual(
      [1, 2, 3].map(() => ({ __col_0: stored, __col_1: storage })),
    );
  });

  it("reads, filters, sorts, edits and adds a column with an empty name", async () => {
    const s = await setup();
    await s.driver.query(
      `CREATE TABLE qa_fix_panels_empty (id INTEGER PRIMARY KEY, "" TEXT); INSERT INTO qa_fix_panels_empty VALUES (1, 'b'), (2, 'a'), (3, 'c')`,
    );
    const table = [s.config.id, "", "main", "qa_fix_panels_empty"] as const;
    const read = async (value?: string) =>
      (
        await s.service.getPage(
          ...table,
          1,
          10,
          coerceFilterExpressions(
            value ? [{ column: "", operator: "eq", value }] : [],
          ),
          { column: "", direction: "asc" },
        )
      ).rows;
    expect(await read()).toEqual([
      { id: 2, "": "a" },
      { id: 1, "": "b" },
      { id: 3, "": "c" },
    ]);
    expect(await read("c")).toEqual([{ id: 3, "": "c" }]);
    const result = await applyChangesTransactional(
      s.manager as never,
      ...table,
      [
        {
          primaryKeys: { id: 1 },
          changes: { "": "z" },
          originalValues: { "": "b" },
        },
      ],
      await s.service.getColumns(...table),
    );
    expect(result).toMatchObject({ success: true });
    await insertTableRow(s.mutations, ...table, { id: 4, "": "d" });
    expect(await read()).toEqual([
      { id: 2, "": "a" },
      { id: 3, "": "c" },
      { id: 4, "": "d" },
      { id: 1, "": "z" },
    ]);
  });

  it("saves a REAL value the grid shows, at full double precision", async () => {
    const s = await setup();
    await s.driver.query(
      "CREATE TABLE qa_fix_real (id INTEGER PRIMARY KEY, r REAL); INSERT INTO qa_fix_real VALUES (1, 0), (2, 0), (3, 0)",
    );
    const columns = await s.service.getColumns(
      s.config.id,
      "",
      "main",
      "qa_fix_real",
    );
    const values = ["0.30000000000000004", "Infinity", "-Infinity"];
    const result = await applyChangesTransactional(
      s.manager as never,
      s.config.id,
      "",
      "main",
      "qa_fix_real",
      values.map((r, index) => ({
        primaryKeys: { id: index + 1 },
        changes: { r },
      })),
      columns,
    );
    expect(result.error).toBeUndefined();
    const rows = await s.driver.query(
      "SELECT quote(r), typeof(r) FROM qa_fix_real ORDER BY id",
    );
    expect(rows.rows).toEqual([
      { __col_0: "0.30000000000000004", __col_1: "real" },
      { __col_0: "9.0e+999", __col_1: "real" },
      { __col_0: "-9.0e+999", __col_1: "real" },
    ]);
    const back = await applyChangesTransactional(
      s.manager as never,
      s.config.id,
      "",
      "main",
      "qa_fix_real",
      [
        {
          primaryKeys: { id: 2 },
          changes: { r: "1.5" },
          originalValues: { r: "Infinity" },
        },
      ],
      columns,
    );
    expect(back.error).toBeUndefined();
  });

  /** Opens a table like the panel; `edit` sends what its webview sends. */
  async function openTable(
    s: Awaited<ReturnType<typeof setup>>,
    table: string,
    filter?: { operator: "eq" | "neq" | "like"; value: string },
  ) {
    const args = [s.config.id, "", "main", table] as const;
    const page = await s.service.getPage(
      ...args,
      1,
      50,
      filter ? coerceFilterExpressions([{ column: "v", ...filter }]) : [],
    );
    return {
      page,
      shown: page.rows.map((row) => row.v),
      edit: (rowIndex: number, value: unknown) =>
        applyChangesTransactional(
          s.manager as never,
          ...args,
          [
            {
              primaryKeys: { ...page.sqliteRowIdentities?.[rowIndex] },
              changes: { v: value },
              originalValues: { v: page.rows[rowIndex].v },
              originalTypes: {
                v: page.rowValueTypes?.[rowIndex].v ?? {
                  category: "other",
                  nativeType: "missing",
                },
              },
            },
          ],
          page.columns,
        ),
    };
  }
  const stored = async (driver: SQLiteDriver, table: string) =>
    (
      await driver.query(`SELECT typeof(v), quote(v) FROM ${table} ORDER BY id`)
    ).rows.map((row) => `${row.__col_0} ${row.__col_1}`);

  it.each([
    "BINARY(16)",
    "BYTEA",
    "GEOMETRY",
  ])("stores 0x input in a %s column as bytes and keeps its text as text", async (type) => {
    const s = await setup();
    await s.driver.query(
      `CREATE TABLE qa_bytes (id INTEGER PRIMARY KEY, v ${type}); INSERT INTO qa_bytes VALUES (1, NULL), (2, 'cafe'), (3, '0x0011'), (4, x'0012')`,
    );
    const { page, shown, edit } = await openTable(s, "qa_bytes");
    expect(shown).toEqual([null, "cafe", "0x0011", "0x0012"]);
    expect(page.rowValueTypes).toEqual([
      {},
      {},
      { v: { category: "other", nativeType: "text" } },
      {},
    ]);
    expect(await edit(0, "0x0011")).toMatchObject({ success: true });
    expect(await edit(1, "cafes")).toMatchObject({ success: true });
    expect(await edit(3, "0x001")).toMatchObject({
      success: false,
      error: expect.stringContaining("expects a hex value"),
    });
    await insertTableRow(s.mutations, s.config.id, "", "main", "qa_bytes", {
      id: 5,
      v: "\\x0011",
    });
    expect(await stored(s.driver, "qa_bytes")).toEqual([
      "blob X'0011'",
      "text 'cafes'",
      "text '0x0011'",
      "blob X'0012'",
      "blob X'0011'",
    ]);
    const ids = async (operator: "eq" | "neq" | "like", value: string) =>
      (await openTable(s, "qa_bytes", { operator, value })).page.rows.map(
        ({ id }) => id,
      );
    expect(await ids("eq", "0x0011")).toEqual([1, 3, 5]);
    expect(await ids("neq", "0x0011")).toEqual([2, 4]);
    expect(await ids("eq", "cafes")).toEqual([2]);
    expect(await ids("like", "0x00")).toEqual([1, 3, 4, 5]);
    // A 0x text saved by an earlier version becomes the bytes it stands for.
    const text = await openTable(s, "qa_bytes");
    expect(await text.edit(2, "0x0013")).toMatchObject({ success: true });
    expect((await stored(s.driver, "qa_bytes"))[2]).toBe("blob X'0013'");
  });

  it.each([
    ["BOOLEAN", "'true'", "x'74727565'", "false", "integer 0"],
    ["BLOB", "'[1,2,3]'", "x'5b312c322c335d'", "[1,2,4]", "text '[1,2,4]'"],
    ["TEXT", "x'ff00'", "'0xff00'", "0xff01", "blob X'FF01'"],
    ["DECIMAL(9,2)", "9e999", "'Infinity'", "2.5", "real 2.5"],
  ])("edits a %s cell that holds %s by its stored type", async (type, value, sameLook, next, expected) => {
    const s = await setup();
    await s.driver.query(
      `CREATE TABLE qa_kinds (id INTEGER PRIMARY KEY, v ${type}); INSERT INTO qa_kinds VALUES (1, ${value})`,
    );
    const { edit } = await openTable(s, "qa_kinds");
    await s.driver.query(`UPDATE qa_kinds SET v = ${sameLook}`);
    const changed = await stored(s.driver, "qa_kinds");
    expect(await edit(0, next)).toMatchObject({
      success: false,
      error: expect.stringContaining("Row not found"),
    });
    expect(await stored(s.driver, "qa_kinds")).toEqual(changed);
    await s.driver.query(`UPDATE qa_kinds SET v = ${value}`);
    expect(await edit(0, next)).toMatchObject({ success: true });
    expect(await stored(s.driver, "qa_kinds")).toEqual([expected]);
  });

  it("gives the real reason when stored text is not valid UTF-8", async () => {
    const s = await setup();
    await s.driver.query(
      "CREATE TABLE qa_utf (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO qa_utf VALUES (1, CAST(x'ff41' AS TEXT)), (2, char(65533))",
    );
    const { edit } = await openTable(s, "qa_utf");
    expect(await edit(0, "x")).toMatchObject({
      success: false,
      changesPossible: false,
      error: expect.stringContaining("is not valid UTF-8"),
    });
    expect(await edit(1, "x")).toMatchObject({ success: true });
  });

  it("finds the text true in a BOOLEAN column", async () => {
    const s = await setup();
    await s.driver.query(
      "CREATE TABLE qa_flags (id INTEGER PRIMARY KEY, v BOOLEAN); INSERT INTO qa_flags VALUES (1, 1), (2, 'True'), (3, 0), (4, 'x'), (5, NULL)",
    );
    const ids = async (operator: "eq" | "neq") =>
      (
        await openTable(s, "qa_flags", { operator, value: "true" })
      ).page.rows.map(({ id }) => id);
    expect(await ids("eq")).toEqual([1, 2]);
    expect(await ids("neq")).toEqual([3, 4]);
  });

  it("leaves STRICT integer enforcement to the actual SQLite table", async () => {
    const s = await setup(true);
    const meta = s.columns.find((column) => column.name === "amount");
    if (!meta) throw new Error("Missing actual metadata");
    expect(s.driver.checkPersistedEdit(meta, "1.25")?.ok).not.toBe(false);
    expect(
      await applyChangesTransactional(
        s.manager as never,
        s.config.id,
        "",
        "main",
        "edits",
        [{ primaryKeys: { id: 1 }, changes: { amount: "1.25" } }],
        s.columns,
      ),
    ).toMatchObject({
      success: false,
      error: expect.stringMatching(/REAL value.*INTEGER column/),
    });
    await expect(
      insertTableRow(s.mutations, s.config.id, "", "main", "edits", {
        id: 2,
        amount: "1.25",
      }),
    ).rejects.toThrow(/REAL value.*INTEGER column/);
    expect((await s.driver.query("SELECT amount FROM edits")).rows).toEqual([
      { __col_0: 0 },
    ]);
  });

  it.each([
    ["NOCASE", "DRAFT"],
    ["RTRIM", "Draft "],
  ])("rejects a stale text baseline that only %s collation treats as equal", async (collation, concurrent) => {
    const s = await setup();
    await s.driver.query(
      `CREATE TABLE qa_notes (id INTEGER PRIMARY KEY, name TEXT COLLATE ${collation}); INSERT INTO qa_notes VALUES(1,'Draft')`,
    );
    const page = await s.service.getPage(
      s.config.id,
      "",
      "main",
      "qa_notes",
      1,
      10,
      [],
    );
    const edit = {
      primaryKeys: { ...page.sqliteRowIdentities?.[0] },
      changes: { name: "submitted" },
      originalValues: { name: page.rows[0].name },
    };
    const apply = () =>
      applyChangesTransactional(
        s.manager as never,
        s.config.id,
        "",
        "main",
        "qa_notes",
        [edit],
        page.columns,
      );
    const stored = async () =>
      (await s.driver.query("SELECT name FROM qa_notes")).rows;
    await s.driver.query("UPDATE qa_notes SET name = ?", [concurrent]);
    expect(await apply()).toMatchObject({ success: false });
    expect(await stored()).toEqual([{ __col_0: concurrent }]);
    await s.driver.query("UPDATE qa_notes SET name = 'Draft'");
    expect(await apply()).toMatchObject({ success: true });
    expect(await stored()).toEqual([{ __col_0: "submitted" }]);
  });

  it.each([
    "[256]",
    "[-1]",
    "[1.5]",
    "[true]",
  ])("does not relax existing byte-array range validation for %s", async (input) => {
    const s = await setup();
    const meta = s.columns.find((column) => column.name === "bytes");
    if (!meta) throw new Error("Missing actual metadata");
    expect(s.driver.coerceInputValue(input, meta)).toBe(input);
    await expect(
      insertTableRow(s.mutations, s.config.id, "", "main", "edits", {
        id: 2,
        bytes: input,
      }),
    ).rejects.toMatchObject({
      status: "prevalidation_failed",
      columns: ["bytes"],
    });
  });
});
