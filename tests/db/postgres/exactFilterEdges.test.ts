import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { PostgresDriver } from "../../../src/extension/dbDrivers/postgres";
import { isQueryBatchRolledBack } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import { isRequestRefusal } from "../../../src/extension/dbDrivers/requestRefusal";
import type { FilterExpression } from "../../../src/extension/dbDrivers/types";
import { TableMutationService } from "../../../src/extension/table/tableMutationService";
import { TableReadService } from "../../../src/extension/table/tableReadService";
import type { ConnectionConfig } from "../../../src/shared/connectionConfig";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createFakeConnectionManager } from "../../support/fakeConnectionManager";
import { rowsFromQuery } from "../../support/liveDbHarness";
import {
  applyChangesTransactional,
  deleteTableRows,
  insertTableRow,
} from "../../support/tableMutations";

describe("PostgreSQL exact filters and enum domains (live)", () => {
  let config: ConnectionConfig;
  let driver: PostgresDriver;
  let service: TableReadService;
  let mutations: TableMutationService;
  const schema = `exact_edges_${process.pid}_${Date.now().toString(36)}`;
  const q = (name: string) => `"${schema}"."${name}"`;
  const manager = createFakeConnectionManager({
    getDriver: () => driver,
    getConnection: () => config,
  });
  const database = () => config.database ?? "";
  let longName: string;

  const ids = async (
    table: string,
    filter: FilterExpression,
  ): Promise<number[]> =>
    (
      await service.getPage(
        config.id,
        database(),
        schema,
        table,
        1,
        50,
        [filter],
        { column: "id", direction: "asc" },
      )
    ).rows.map((row) => Number(row.id));

  beforeAll(async () => {
    config = await resolveConnectionSeed("postgres");
    driver = new PostgresDriver(config);
    await driver.connect();
    const nameLimit = await driver.query("SHOW max_identifier_length");
    longName = "a".repeat(Number(nameLimit.rows[0].__col_0));
    service = new TableReadService(manager as never);
    mutations = new TableMutationService(manager as never, service);
    await driver.query(`CREATE SCHEMA "${schema}"`);
    await driver.query(
      `CREATE TYPE ${q("mood")} AS ENUM ('happy', ' happy ', '', E'two\\nlines')`,
    );
    await driver.query(`CREATE DOMAIN ${q("mood_d")} AS ${q("mood")}`);
    await driver.query(
      `CREATE TABLE ${q("t")} (id integer PRIMARY KEY, m ${q("mood")}, d ${q("mood_d")}, tx text, n name)`,
    );
    await driver.query(
      `INSERT INTO ${q("t")} VALUES
        (1, 'happy', 'happy', 'x', '${longName}'),
        (2, ' happy ', ' happy ', '', 'b'),
        (3, '', '', '   ', NULL),
        (4, NULL, NULL, NULL, 'c')`,
    );
  });

  afterAll(async () => {
    if (!driver) return;
    try {
      await driver.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    } finally {
      await driver.disconnect();
    }
  });

  it("compares enum labels as entered, spaces included", async () => {
    await driver.query(
      `INSERT INTO ${q("t")} (id, m) VALUES (80, E'two\\nlines')`,
    );
    try {
      expect(
        await ids("t", { column: "m", operator: "eq", value: "two\nlines" }),
      ).toEqual([80]);
    } finally {
      await driver.query(`DELETE FROM ${q("t")} WHERE id = 80`);
    }
    expect(
      await ids("t", { column: "m", operator: "eq", value: " happy " }),
    ).toEqual([2]);
    expect(
      await ids("t", { column: "m", operator: "eq", value: "happy" }),
    ).toEqual([1]);
    expect(
      await ids("t", { column: "m", operator: "neq", value: " happy " }),
    ).toEqual([1, 3]);
    expect(
      await ids("t", { column: "m", operator: "in", value: " happy ,, " }),
    ).toEqual([1]);
  });

  it("compares name length in the database encoding", async () => {
    const target = `${schema}_latin1`;
    const latin1 = new PostgresDriver({ ...config, database: target });
    let created = false;
    try {
      await driver.query(
        `CREATE DATABASE "${target}" TEMPLATE template0 ENCODING 'LATIN1' LOCALE 'C'`,
      );
      created = true;
      await latin1.connect();
      const service = new TableReadService(
        createFakeConnectionManager({
          getDriver: () => latin1,
          getConnection: () => ({ ...config, database: target }),
        }),
      );
      await latin1.query("CREATE TABLE n (id integer PRIMARY KEY, value name)");
      const fit = "é".repeat(40);
      const nameLimit = await latin1.query("SHOW max_identifier_length");
      const max = "é".repeat(Number(nameLimit.rows[0].__col_0));
      await latin1.query("INSERT INTO n VALUES (1, $1), (2, $2), (3, NULL)", [
        fit,
        max,
      ]);
      const ids = async (operator: "eq" | "neq" | "in", value: string) =>
        (
          await service.getPage(
            config.id,
            target,
            "public",
            "n",
            1,
            20,
            [{ column: "value", operator, value }],
            { column: "id", direction: "asc" },
          )
        ).rows.map((row) => row.id);
      expect(await ids("eq", fit)).toEqual([1]);
      expect(await ids("in", `${fit}, ${max}x, ${max}`)).toEqual([1, 2]);
      const impossible = `${"a".repeat(64)}😀`;
      expect(await ids("in", `${fit}, ${impossible}`)).toEqual([1]);
      expect(await ids("in", `${impossible}, ${max}x`)).toEqual([]);
      const unrepresentable = "a😀";
      expect(await ids("in", `${fit}, ${unrepresentable}, ${max}`)).toEqual([
        1, 2,
      ]);
      expect(await ids("in", unrepresentable)).toEqual([]);
      expect(await ids("eq", unrepresentable)).toEqual([]);
      expect(await ids("neq", unrepresentable)).toEqual([1, 2]);
      expect(await ids("neq", fit)).toEqual([2]);
      expect(await ids("eq", `${max}x`)).toEqual([]);
      expect(await ids("neq", `${max}x`)).toEqual([1, 2]);
    } finally {
      try {
        await latin1.disconnect();
      } finally {
        if (created) await driver.query(`DROP DATABASE "${target}"`);
      }
    }
  });

  it("inserts, changes, reloads and guarded-deletes a domain-over-enum primary key", async () => {
    const table = "domain_key";
    const scope = [config.id, database(), schema, table] as const;
    await driver.query(
      `CREATE TABLE ${q(table)} (k ${q("mood_d")} PRIMARY KEY, note text)`,
    );
    await insertTableRow(mutations, ...scope, { k: "happy", note: "before" });
    const columns = await service.getColumns(...scope);
    expect(
      await applyChangesTransactional(
        manager as never,
        ...scope,
        [
          {
            primaryKeys: { k: "happy" },
            changes: { k: "two\nlines", note: "after" },
            originalValues: { note: "before" },
          },
        ],
        columns,
      ),
    ).toMatchObject({ success: true });
    const page = await service.getPage(...scope, 1, 20, [], null, {
      observeSqlDelete: true,
    });
    expect(page.rows).toEqual([{ k: "two\nlines", note: "after" }]);
    const observation = page.sqlDeleteObservations?.[0];
    expect(observation).toBeTruthy();
    const deletion = await mutations.prepareDeleteRowsPlan(
      ...scope,
      [{ k: page.rows[0].k }],
      [observation ?? null],
    );
    if (!deletion) throw new Error("Missing guarded delete plan");
    await mutations.executePreparedDeletePlan(deletion);
    expect((await service.getPage(...scope, 1, 20, [])).rows).toEqual([]);
  });

  it("selects an empty or all-space value when one is named", async () => {
    expect(await ids("t", { column: "m", operator: "eq", value: "" })).toEqual([
      3,
    ]);
    expect(await ids("t", { column: "tx", operator: "eq", value: "" })).toEqual(
      [2],
    );
    expect(
      await ids("t", { column: "tx", operator: "eq", value: "   " }),
    ).toEqual([3]);
    expect(
      await ids("t", { column: "tx", operator: "neq", value: "" }),
    ).toEqual([1, 3]);
    await expect(
      ids("t", { column: "tx", operator: "like", value: " " }),
    ).rejects.toThrow(/expects a filter value/);
  });

  it("uses the server name length limit for exact and membership comparisons", async () => {
    expect(
      await ids("t", { column: "n", operator: "eq", value: longName }),
    ).toEqual([1]);
    expect(
      await ids("t", { column: "n", operator: "eq", value: `${longName}x` }),
    ).toEqual([]);
    expect(
      await ids("t", { column: "n", operator: "in", value: `${longName}x, b` }),
    ).toEqual([2]);
    expect(
      await ids("t", { column: "n", operator: "in", value: `${longName}, b` }),
    ).toEqual([1, 2]);
    expect(
      await ids("t", { column: "n", operator: "neq", value: `${longName}x` }),
    ).toEqual([1, 2, 4]);
  });

  it("finds an array by any part of the text the grid shows", async () => {
    await driver.query(
      `CREATE TABLE ${q("arr")} (id integer PRIMARY KEY, i int[], tx text[], b int[], bx box[], ts timestamp[], js json[], bl boolean[], i2 int[])`,
    );
    await driver.query(
      `INSERT INTO ${q("arr")} VALUES
        (1, '{1,2,NULL}', '{"a,b",c,"e\\"f"}', '[0:1]={5,6}', '{(1,1),(0,0)}',
         '{"2024-01-02 03:04:05"}', ARRAY['{"k": 1}']::json[], '{t,f}', '{{1,2},{3,4}}'),
        (2, '{3}', '{x}', '{5}', '{(9,9),(8,8)}', '{"2025-01-01 00:00:00"}', '{}', '{f}', '{{9}}')`,
    );
    const [row] = (
      await service.getPage(config.id, database(), schema, "arr", 1, 50, [], {
        column: "id",
        direction: "asc",
      })
    ).rows;
    const cases: [string, string][] = [
      ["i", "1,2,null"],
      ["tx", '"a,b","c"'],
      ["tx", '"e\\"f"]'],
      ["b", "[0:1]={5,6}"],
      ["bx", "(1,1),(0,0)"],
      ["ts", "2024-01-02 03:04"],
      ["js", '"k'],
      ["bl", "[true,false]"],
      ["i2", "[1,2],[3"],
    ];
    for (const [column, needle] of cases) {
      expect(String(row[column])).toContain(needle);
      expect({
        column,
        ids: await ids("arr", { column, operator: "like", value: needle }),
      }).toEqual({ column, ids: [1] });
    }
  });

  it("refuses a NUL character in a text filter before it is sent", async () => {
    const error = await ids("t", {
      column: "tx",
      operator: "eq",
      value: "a\u0000b",
    }).catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toMatch(/NUL character/);
  });

  it("updates a domain over an enum with its original value checked", async () => {
    const columns = await service.getColumns(
      config.id,
      database(),
      schema,
      "t",
    );
    const update = (from: string, to: string) =>
      applyChangesTransactional(
        manager as never,
        config.id,
        database(),
        schema,
        "t",
        [
          {
            primaryKeys: { id: 1 },
            changes: { d: to },
            originalValues: { d: from },
          },
        ],
        columns,
      );
    expect(await update("happy", "two\nlines")).toMatchObject({
      success: true,
    });
    const stale = await update("happy", "");
    expect(stale.success).toBe(false);
    expect(stale.error).toMatch(/modified or deleted/);
    expect(stale.error).not.toMatch(/operator does not exist/);
    expect(
      rowsFromQuery(
        await driver.query(`SELECT d::text FROM ${q("t")} WHERE id = 1`),
      ),
    ).toEqual([{ d: "two\nlines" }]);
  });

  it("refuses a bit string of another length instead of padding or cutting it", async () => {
    const table = "bits";
    const scope = [config.id, database(), schema, table] as const;
    await driver.query(
      `CREATE TABLE ${q(table)} (id integer PRIMARY KEY, b bit(8), one bit, vb varbit(4))`,
    );
    await driver.query(
      `INSERT INTO ${q(table)} VALUES (1, '00000001', '0', '1')`,
    );
    const { rows, columns } = await service.getPage(...scope, 1, 10, []);
    const update = (changes: Record<string, string>) =>
      applyChangesTransactional(
        manager as never,
        ...scope,
        [{ primaryKeys: { id: 1 }, changes, originalValues: rows[0] }],
        columns,
      );
    for (const [changes, message] of [
      [{ b: "101" }, /length 3 does not match type bit\(8\)/],
      [{ one: "10" }, /length 2 does not match type bit\(1\)/],
      [{ vb: "101011" }, /too long for type bit varying\(4\)/],
    ] as const) {
      const result = await update(changes);
      expect(result).toMatchObject({ success: false, outcomeUnknown: false });
      expect(result.error).toMatch(message);
      await expect(
        insertTableRow(mutations, ...scope, { id: "2", ...changes }),
      ).rejects.toThrow(message);
    }
    expect(await update({ b: "10101010", vb: "10" })).toMatchObject({
      success: true,
    });
    expect(
      rowsFromQuery(
        await driver.query(
          `SELECT b::text, one::text, vb::text FROM ${q(table)}`,
        ),
      ),
    ).toEqual([{ b: "10101010", one: "0", vb: "10" }]);
  });

  it("edits, filters and deletes domains over bytea and an array like their base types", async () => {
    const table = "domains";
    const scope = [config.id, database(), schema, table] as const;
    await driver.query(`CREATE DOMAIN ${q("bytes")} AS bytea;
      CREATE DOMAIN ${q("key")} AS ${q("bytes")} CHECK (octet_length(VALUE) = 1);
      CREATE DOMAIN ${q("scores")} AS numeric(6,2)[];
      CREATE TABLE ${q(table)} (id ${q("key")} PRIMARY KEY, v ${q("bytes")}, s ${q("scores")});
      INSERT INTO ${q(table)} VALUES ('\\x01', '\\x01', '{1}'), ('\\x02', NULL, NULL)`);
    const page = (filters: FilterExpression[] = []) =>
      service.getPage(...scope, 1, 10, filters);
    const { rows, columns } = await page();
    expect(rows[0]).toEqual({ id: "0x01", v: "0x01", s: "[1.00]" });
    const update = (row: number, changes: Record<string, unknown>) =>
      applyChangesTransactional(
        manager as never,
        ...scope,
        [
          {
            primaryKeys: { id: rows[row].id },
            changes,
            originalValues: rows[row],
          },
        ],
        columns,
      );
    expect(await update(0, { v: "0xBEEF", s: "[2.5,3]" })).toMatchObject({
      success: true,
    });
    expect((await update(0, { v: "0x99" })).error).toMatch(
      /modified or deleted/,
    );
    expect((await update(1, { id: "0x0A0B" })).error).toMatch(
      /violates check constraint/,
    );
    expect((await update(1, { s: "[1.005]" })).success).toBe(false);
    await insertTableRow(mutations, ...scope, { id: "0x03", v: "0xAB" });
    expect(
      (await page([{ column: "v", operator: "eq", value: "0xAB" }])).rows,
    ).toEqual([{ id: "0x03", v: "0xab", s: null }]);
    await deleteTableRows(mutations, ...scope, [
      { id: "0x02" },
      { id: "0x03" },
    ]);
    expect(
      rowsFromQuery(
        await driver.query(
          `SELECT id::text, v::text, s::text FROM ${q(table)}`,
        ),
      ),
    ).toEqual([{ id: "\\x01", v: "\\xbeef", s: "{2.50,3.00}" }]);
  });

  it("saves valid non-canonical network and text-search input", async () => {
    const table = "canon";
    const scope = [config.id, database(), schema, table] as const;
    await driver.query(
      `CREATE TABLE ${q(table)} (id integer PRIMARY KEY, ip inet, net cidr, mac macaddr, v tsvector, tq tsquery)`,
    );
    await driver.query(`INSERT INTO ${q(table)} (id) VALUES (1)`);
    const columns = await service.getColumns(...scope);
    const result = await applyChangesTransactional(
      manager as never,
      ...scope,
      [
        {
          primaryKeys: { id: 1 },
          changes: {
            ip: "::FFFF:1.2.3.4",
            net: "10.1",
            mac: "08-00-2B-01-02-03",
            v: "y:2 x:1",
            tq: "a&b",
          },
        },
      ],
      columns,
    );
    expect(result.error).toBeUndefined();
    expect(result).toMatchObject({ success: true });
    expect(
      rowsFromQuery(
        await driver.query(
          `SELECT ip::text, net::text, mac::text, v::text, tq::text FROM ${q(table)}`,
        ),
      ),
    ).toEqual([
      {
        ip: "::ffff:1.2.3.4/128",
        net: "10.1.0.0/16",
        mac: "08:00:2b:01:02:03",
        v: "'x':1 'y':2",
        tq: "'a' & 'b'",
      },
    ]);
    await driver.query(
      `CREATE FUNCTION ${q("keep_ip")}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.ip := OLD.ip; RETURN NEW; END $$;
       CREATE TRIGGER keep_ip BEFORE UPDATE ON ${q(table)} FOR EACH ROW EXECUTE FUNCTION ${q("keep_ip")}()`,
    );
    expect(
      await applyChangesTransactional(
        manager as never,
        ...scope,
        [{ primaryKeys: { id: 1 }, changes: { ip: "10.0.0.2" } }],
        columns,
      ),
    ).toMatchObject({
      success: false,
      error: expect.stringMatching(/ip stored .* was rolled back/),
    });
  });

  it("claims no rollback when the session ends with a fatal error", async () => {
    const failure = (sql: string) =>
      driver.query(sql).then(
        () => undefined,
        (error: unknown) => error,
      );
    const fatal = await failure(
      `INSERT INTO ${q("t")} (id) VALUES (90); SELECT pg_terminate_backend(pg_backend_pid())`,
    );
    expect(fatal).toMatchObject({ code: "57P01" });
    expect(isQueryBatchRolledBack(fatal)).toBe(false);
    const duplicate = await failure(
      `INSERT INTO ${q("t")} (id) VALUES (91); INSERT INTO ${q("t")} (id) VALUES (1)`,
    );
    expect(duplicate).toMatchObject({ code: "23505" });
    expect(isQueryBatchRolledBack(duplicate)).toBe(true);
  });
});
