import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { PostgresDriver } from "../../../src/extension/dbDrivers/postgres";
import { isQueryBatchRolledBack } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import { isRequestRefusal } from "../../../src/extension/dbDrivers/requestRefusal";
import type { FilterExpression } from "../../../src/extension/dbDrivers/types";
import {
  applyChangesTransactional,
  TableDataService,
} from "../../../src/extension/tableDataService";
import type { ConnectionConfig } from "../../../src/shared/connectionConfig";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { rowsFromQuery } from "../../support/liveDbHarness";

describe("PostgreSQL exact filters and enum domains (live)", () => {
  let config: ConnectionConfig;
  let driver: PostgresDriver;
  let service: TableDataService;
  const schema = `exact_edges_${process.pid}_${Date.now().toString(36)}`;
  const q = (name: string) => `"${schema}"."${name}"`;
  const manager = { getDriver: () => driver, getConnection: () => config };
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
    service = new TableDataService(manager as never);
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
    // In list entries are still trimmed.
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
      const service = new TableDataService({
        getDriver: () => latin1,
        getConnection: () => ({ ...config, database: target }),
      } as never);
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
    await service.insertRow(...scope, { k: "happy", note: "before" });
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
    const page = await service.getPage(
      ...scope,
      1,
      20,
      [],
      null,
      false,
      undefined,
      true,
    );
    expect(page.rows).toEqual([{ k: "two\nlines", note: "after" }]);
    const observation = page.sqlDeleteObservations?.[0];
    expect(observation).toBeTruthy();
    const deletion = await service.prepareDeleteRowsPlan(
      ...scope,
      [{ k: page.rows[0].k }],
      [observation ?? null],
    );
    if (!deletion) throw new Error("Missing guarded delete plan");
    await service.executePreparedDeletePlan(deletion);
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
    // A stale original is a conflict, not an operator error.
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

  it("claims no rollback when the session ends with a fatal error", async () => {
    const failure = (sql: string) =>
      driver.query(sql).then(
        () => undefined,
        (error: unknown) => error,
      );
    // The backend ends itself: 57P01, which leaves the batch's fate unknown.
    const fatal = await failure(
      `INSERT INTO ${q("t")} (id) VALUES (90); SELECT pg_terminate_backend(pg_backend_pid())`,
    );
    expect(fatal).toMatchObject({ code: "57P01" });
    expect(isQueryBatchRolledBack(fatal)).toBe(false);
    // A server-reported error in the same batch shape is still claimed.
    const duplicate = await failure(
      `INSERT INTO ${q("t")} (id) VALUES (91); INSERT INTO ${q("t")} (id) VALUES (1)`,
    );
    expect(duplicate).toMatchObject({ code: "23505" });
    expect(isQueryBatchRolledBack(duplicate)).toBe(true);
  });
});
