import { DatabaseSync } from "node:sqlite";
import { describe, expect, it, vi } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import {
  TransactionIdentityStore,
  verifyTransaction,
} from "../../src/extension/dbDrivers/transactionVerification";
import { buildInsertRowOperation } from "../../src/extension/table/insertSql";
import { prepareInsertVerification } from "../../src/extension/table/insertVerification";
import {
  executePreparedApplyPlan,
  prepareApplyChangesPlan,
} from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { buildUpdateRowSql } from "../../src/extension/table/updateSql";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockPostgresTableScope } from "../support/mockPostgresTableScope";
import { runGeneratedRead } from "../support/runGeneratedRead";
import {
  applyChangesTransactional,
  insertTableRow,
} from "../support/tableMutations";

const columns: ColumnTypeMeta[] = [
  {
    name: "id",
    type: "integer",
    nativeType: "integer",
    category: "integer",
    nullable: false,
    isPrimaryKey: true,
    isForeignKey: false,
    filterable: true,
    filterOperators: [],
    valueSemantics: "plain",
  },
  {
    name: "amount",
    type: "numeric(4,2)",
    nativeType: "numeric(4,2)",
    category: "decimal",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    filterOperators: [],
    valueSemantics: "plain",
  },
];

function setup(hooks = false) {
  const driver = new PostgresDriver({
    id: "prevalidation",
    name: "prevalidation",
    type: "pg",
  });
  mockPostgresTableScope(driver);
  const preview = vi.spyOn(driver, "materializePreviewSql");
  const query = vi.spyOn(driver, "query").mockResolvedValue({
    rows: [],
    columns: [],
    rowCount: 1,
    executionTimeMs: 0,
  });
  const transaction = vi.spyOn(driver, "runTransaction").mockResolvedValue();
  const coerce = vi.spyOn(driver, "coerceInputValue");
  const hookUpdate = vi.fn();
  const hookInsert = vi.fn();
  if (hooks)
    Object.assign(driver, { updateRows: hookUpdate, insertRow: hookInsert });
  const manager = createFakeConnectionManager({
    getDriver: () => driver,
    getConnection: () => ({ id: "prevalidation", type: "pg" }),
  });
  const service = new TableMutationService(manager as never, {
    getColumns: async () => columns,
  });
  return {
    driver,
    preview,
    query,
    transaction,
    coerce,
    hookUpdate,
    hookInsert,
    manager,
    service,
  };
}

describe("B01 raw persisted-edit prevalidation", () => {
  it.each([
    false,
    true,
  ])("rejects the entire batch before coercion, preview or writes (hooks %s)", async (hooks) => {
    const s = setup(hooks);
    const result = await applyChangesTransactional(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [
        { primaryKeys: { id: 1 }, changes: { amount: "2.34" } },
        { primaryKeys: { id: 2 }, changes: { amount: "1.239" } },
        { primaryKeys: { id: 3 }, changes: { amount: "999" } },
      ],
      columns,
    );
    expect(result).toMatchObject({
      success: false,
      failedRows: [1, 2],
      rowOutcomes: [
        { rowIndex: 0, success: false, status: "skipped" },
        {
          rowIndex: 1,
          success: false,
          status: "prevalidation_failed",
          columns: ["amount"],
          message: expect.stringContaining("2 fractional digits"),
        },
        {
          rowIndex: 2,
          success: false,
          status: "prevalidation_failed",
          columns: ["amount"],
          message: expect.stringContaining("precision 4"),
        },
      ],
    });
    for (const spy of [
      s.preview,
      s.query,
      s.transaction,
      s.coerce,
      s.hookUpdate,
    ])
      expect(spy).not.toHaveBeenCalled();
  });
  it.each([
    false,
    true,
  ])("insert and insert preparation cannot bypass diagnostics (hooks %s)", async (hooks) => {
    const s = setup(hooks);
    for (const run of [
      () =>
        insertTableRow(s.service, "prevalidation", "db", "public", "items", {
          amount: "1.239",
        }),
      () =>
        s.service.prepareInsertRow("prevalidation", "db", "public", "items", {
          amount: "1.239",
        }),
    ])
      await expect(run()).rejects.toMatchObject({
        status: "prevalidation_failed",
        columns: ["amount"],
        message: expect.stringContaining("2 fractional digits"),
      });
    for (const spy of [
      s.preview,
      s.query,
      s.transaction,
      s.coerce,
      s.hookUpdate,
      s.hookInsert,
    ])
      expect(spy).not.toHaveBeenCalled();
  });
  it.each([
    false,
    true,
  ])("rejects unknown SQL UPDATE keys before coercion, preview or writes (hooks %s)", async (hooks) => {
    const s = setup(hooks);
    const result = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [
        { primaryKeys: {}, changes: { amuont: "2.34" } },
        { primaryKeys: { id: 2 }, changes: { amount: "2.34", amuont: "3" } },
      ],
      columns,
    );

    expect(result).toMatchObject({
      executable: false,
      result: {
        success: false,
        failedRows: [0, 1],
        rowOutcomes: [
          {
            rowIndex: 0,
            status: "prevalidation_failed",
            columns: ["amuont"],
            message: expect.stringContaining('unknown column "amuont"'),
          },
          {
            rowIndex: 1,
            status: "prevalidation_failed",
            columns: ["amuont"],
            message: expect.stringContaining('unknown column "amuont"'),
          },
        ],
      },
    });
    for (const spy of [
      s.preview,
      s.query,
      s.transaction,
      s.coerce,
      s.hookUpdate,
    ])
      expect(spy).not.toHaveBeenCalled();

    expect(() =>
      buildUpdateRowSql(
        s.driver,
        "db",
        "public",
        "items",
        { id: 1 },
        { amuont: "2.34" },
        columns,
      ),
    ).toThrow('unknown column "amuont"');
  });

  it("still prepares and executes a normal SQL UPDATE", async () => {
    const s = setup();
    const prepared = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [{ primaryKeys: { id: 2 }, changes: { amount: "2.34" } }],
      columns,
    );
    expect(prepared).toMatchObject({
      executable: true,
      plan: { operations: [{ sql: expect.stringContaining('"amount" =') }] },
    });
    if (!prepared.executable) throw new Error("Expected an UPDATE plan");
    expect(
      await executePreparedApplyPlan(s.manager as never, prepared.plan),
    ).toMatchObject({ success: true, rowOutcomes: [{ status: "applied" }] });
    expect(s.query).not.toHaveBeenCalled();
    expect(s.transaction).toHaveBeenCalledExactlyOnceWith(
      [
        {
          sql: expect.stringContaining('"amount" ='),
          params: ["2.34", 2],
          checkAffectedRows: true,
          expectedAffectedRows: 1,
        },
      ],
      undefined,
      {
        database: "db",
        mutationTargets: [expect.objectContaining({ event: "UPDATE" })],
        verifications: [
          expect.objectContaining({
            rowIndex: 0,
            sql: expect.stringContaining('SELECT "amount"'),
            params: [2],
          }),
        ],
      },
    );
  });

  it("keeps unknown NoSQL identity and pseudo keys outside SQL validation", () => {
    const s = setup();
    vi.spyOn(s.driver, "getCapabilities").mockReturnValue({
      ...s.driver.getCapabilities(),
      tabularRead: "nosql",
    });
    const prepared = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [
        {
          primaryKeys: { _id: "mongo-id" },
          changes: { _id: "mongo-id", $rapidbMongoId: { type: "objectId" } },
        },
      ],
      columns,
    );
    expect(prepared).toMatchObject({
      executable: false,
      result: { success: true, rowOutcomes: [{ status: "skipped" }] },
    });
  });

  it("ignores undefined changes and omitted identity/default values", async () => {
    const s = setup();
    const check = vi.spyOn(s.driver, "checkPersistedEdit");
    const prepared = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [{ primaryKeys: {}, changes: { amount: undefined } }],
      columns,
    );
    expect(prepared).toMatchObject({
      executable: false,
      result: { success: true, rowOutcomes: [{ status: "skipped" }] },
    });
    await expect(
      s.service.prepareInsertRow("prevalidation", "db", "public", "items", {}),
    ).resolves.toMatchObject({ operation: { params: [] } });
    expect(check).not.toHaveBeenCalled();
  });

  it("honors ok:false independently of shouldVerify and reports every failed column", () => {
    const s = setup();
    vi.spyOn(s.driver, "checkPersistedEdit").mockReturnValue({
      ok: false,
      shouldVerify: true,
    });
    const result = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [{ primaryKeys: { id: 1 }, changes: { id: "2", amount: "0.12" } }],
      columns,
    );
    expect(result).toMatchObject({
      executable: false,
      result: {
        success: false,
        rowOutcomes: [
          {
            rowIndex: 0,
            status: "prevalidation_failed",
            success: false,
            columns: ["id", "amount"],
            message: expect.stringContaining('Column "amount"'),
          },
        ],
      },
    });
    expect(s.coerce).not.toHaveBeenCalled();
    expect(s.preview).not.toHaveBeenCalled();
  });
});

describe("PostgreSQL values that an assignment refuses and a cast changes", () => {
  const column = (nativeType: string, extra: Partial<ColumnTypeMeta> = {}) =>
    ({
      ...columns[1],
      name: "v",
      type: nativeType,
      nativeType,
      category: "other",
      ...extra,
    }) satisfies ColumnTypeMeta;

  it("writes a bit string without a cast that would pad or cut it", () => {
    const { driver } = setup();
    const cols = [columns[0], column("bit(8)")];
    expect(
      buildUpdateRowSql(
        driver,
        "db",
        "public",
        "items",
        { id: 1 },
        { v: "101" },
        cols,
        { v: "00000001" },
      )?.sql,
    ).toContain('SET "v" = $1 WHERE "id" = $2 AND "v" = $3::bit(8)');
    expect(
      buildInsertRowOperation(
        driver,
        "db",
        "public",
        "items",
        { v: "101" },
        cols,
      ).sql,
    ).toMatch(/VALUES \(\$1\)$/);
  });

  it('refuses text longer than the one byte of a "char"', () => {
    const { driver } = setup();
    const check = (value: string) =>
      driver.checkPersistedEdit(column('"char"'), value);
    expect(check("bc")).toMatchObject({ ok: false });
    expect(check("b")).toBeNull();
    expect(check("\\351")).toBeNull();
  });

  it.each([
    [
      "numeric(5,-2)",
      ["126", "0.5", "10000000"],
      ["100", "1.2e3", "0", "-300"],
    ],
    ["numeric(3,5)", ["0.012", "0.001234"], ["0.00999", "0"]],
  ])("refuses only what %s would round or overflow", async (nativeType, refused, accepted) => {
    const { driver } = setup();
    const target = column(nativeType, { category: "decimal" });
    for (const value of refused)
      expect(driver.checkPersistedEdit(target, value)).toMatchObject({
        ok: false,
      });
    for (const value of accepted)
      expect(driver.checkPersistedEdit(target, value)).toMatchObject({
        ok: true,
        shouldVerify: true,
      });
    const stored = (value: string, persistedValue: string) =>
      driver.checkPersistedEdit(target, value, { persistedValue })?.ok;
    expect(stored(accepted[0], accepted[0])).toBe(true);
    expect(stored(accepted[0], "0")).toBe(false);
    expect(driver.checkPersistedEdit(target, "NaN")).toBeNull();
  });

  it("adds a row with a negative-scale number to a table without a primary key", () => {
    const { driver } = setup();
    const cols = [column("numeric(5,-2)", { category: "decimal" })];
    const verify = (values: Record<string, unknown>, all = cols) =>
      prepareInsertVerification(
        driver,
        "pg",
        "db",
        "public",
        "items",
        values,
        all,
        { sql: "" },
      );
    expect(verify({ v: "100" })).toBeUndefined();
    expect(() =>
      verify({ v: "100", t: "x" }, [
        ...cols,
        column("text", { name: "t", category: "text" }),
      ]),
    ).toThrow("requires a reliable primary key");
  });

  it.each([
    ["numeric(10,2)", "1.005", "1.01"],
    ["real", "1.23456789", "1.5"],
  ])("limits a domain over %s like the type itself", (base, refused, accepted) => {
    const { driver } = setup();
    const domain = column("public.d", { postgresDomainBase: base });
    expect(driver.checkPersistedEdit(domain, refused)).toMatchObject({
      ok: false,
    });
    expect(driver.checkPersistedEdit(domain, accepted)).toEqual({
      ok: true,
      shouldVerify: true,
      keyOptional: true,
    });
  });

  it.each([
    ["numeric(6,2)", "12.34", "12.340", "12.35"],
    ["name", "é".repeat(40), "é".repeat(40), "é".repeat(31)],
    ["boolean", "t", true, false],
  ])("reads a domain over %s back like the type itself", (base, value, same, changed) => {
    const { driver } = setup();
    const domain = column("public.d", { postgresDomainBase: base });
    const check = (persistedValue: unknown) =>
      driver.checkPersistedEdit(domain, value, { persistedValue });
    expect(check(same)).toMatchObject({ ok: true });
    expect(check(changed)).toMatchObject({ ok: false });
    // The enum under a domain has no check of its own.
    expect(
      driver.checkPersistedEdit(
        column("public.d", { postgresDomainBase: "public.mood" }),
        "ok",
      ),
    ).toBeNull();
  });

  it("lets the server compare types whose text it rewrites, behind the key binds", async () => {
    const s = setup();
    const cols = [
      columns[0],
      column("inet", { name: "ip", category: "text" }),
      column("public.span", { name: "d", postgresDomainBase: "interval(0)" }),
    ];
    const prepared = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [
        {
          primaryKeys: { id: 2 },
          changes: { ip: "10.0.0.1/32", d: "P1D" },
        },
      ],
      cols,
    );
    if (!prepared.executable) throw new Error("Expected an UPDATE plan");
    await executePreparedApplyPlan(s.manager as never, prepared.plan);
    const update = s.transaction.mock.calls[0][2]?.verifications?.[0];
    expect(update?.params).toEqual([2, "10.0.0.1/32", "P1D"]);
    expect(update?.sql).toMatch(
      /\$2::pg_catalog\.text::pg_catalog\.inet.*\$3::pg_catalog\.text::pg_catalog\.interval::.* WHERE "id" = \$1$/,
    );
    const insert = prepareInsertVerification(
      s.driver,
      "pg",
      "db",
      "public",
      "items",
      { id: 3, ip: "10.0.0.1/32" },
      cols,
      { sql: "" },
    );
    expect(insert?.params).toEqual([null, "10.0.0.1/32"]);
    expect(insert?.identity?.parameterIndexes).toEqual([0]);
    const stored = (persistedValue: unknown) =>
      s.driver.checkPersistedEdit(cols[1], "10.0.0.1/32", { persistedValue });
    // The server answers with the written text when both are equal.
    expect(stored("10.0.0.1/32")).toMatchObject({ ok: true });
    expect(stored("10.0.0.9/32")).toMatchObject({ ok: false });
  });

  it("verifies the row under the key a trigger left, not under the requested one", async () => {
    const s = setup();
    const key = { ...columns[0], postgresReturning: true as const };
    const plan = (changes: Record<string, unknown>, cols = [key, columns[1]]) =>
      prepareApplyChangesPlan(
        s.manager as never,
        "prevalidation",
        "db",
        "public",
        "items",
        [{ primaryKeys: { id: 1 }, changes }],
        cols,
      );
    const verify = async (prepared: ReturnType<typeof plan>) => {
      if (!prepared.executable) throw new Error("Expected an UPDATE plan");
      s.transaction.mockClear();
      await executePreparedApplyPlan(s.manager as never, prepared.plan);
      const [operations, , options] = s.transaction.mock.calls[0];
      return { sql: operations[0].sql, check: options?.verifications?.[0] };
    };
    const captured = await verify(plan({ id: 2 }));
    expect(captured.sql).toMatch(/ RETURNING "id" AS "__col_0"$/);
    expect(captured.check).toMatchObject({
      params: [null],
      identity: { operationIndex: 0, parameterIndexes: [0] },
    });
    const other = await verify(plan({ amount: "1" }));
    expect(other.sql).not.toContain("RETURNING");
    // A rule or a policy can refuse RETURNING: the old key must be gone.
    const refused = await verify(plan({ id: 2 }, columns));
    expect(refused.sql).not.toContain("RETURNING");
    expect(refused.check?.sql).toMatch(
      /WHERE "id" = \$1 AND NOT EXISTS \(SELECT 1 FROM .* WHERE "id" = \$2 AND NOT \("id" = \$3\)\)$/,
    );
    expect(refused.check?.params).toEqual([2, 1, 2]);
  });

  it("verifies a new row without a primary key by what the INSERT returns", async () => {
    const s = setup();
    const returning = { postgresReturning: true as const };
    const cols = [
      { ...columns[0], isPrimaryKey: false, ...returning },
      column("inet", { name: "ip", category: "text", ...returning }),
    ];
    s.service = new TableMutationService(s.manager as never, {
      getColumns: async () => cols,
    });
    const values = { id: 7, ip: "10.0.0.1/32" };
    const plan = await s.service.prepareInsertRow(
      "prevalidation",
      "db",
      "public",
      "items",
      values,
    );
    expect(plan.operation.sql).toMatch(
      /VALUES \(\$1, \$2\) RETURNING "id" AS "__col_0", CASE WHEN .*\$3::pg_catalog\.text::pg_catalog\.inet.* AS "__col_1"$/,
    );
    expect(plan.operation.params).toEqual([7, "10.0.0.1/32", "10.0.0.1/32"]);
    expect(plan.previewStatements.join()).not.toContain("RETURNING");
    await s.service.executePreparedInsertPlan(plan);
    const [operations, , options] = s.transaction.mock.calls[0];
    const outcome = async (row: Record<string, unknown>) => {
      const identities = new TransactionIdentityStore();
      const read = vi.fn();
      await identities.capture(0, operations[0], [row], read);
      await verifyTransaction(
        s.driver,
        identities.resolve(options?.verifications),
        read,
      );
      expect(read).not.toHaveBeenCalled();
    };
    await outcome({ __col_0: 7, __col_1: "10.0.0.1/32" });
    await expect(outcome({ __col_0: 7, __col_1: "::1" })).rejects.toThrow(
      'ip stored "::1"',
    );
    // A view, a rule or a policy can refuse RETURNING: insert as before.
    cols[1] = { ...cols[1], postgresReturning: undefined };
    await expect(
      s.service.prepareInsertRow("prevalidation", "db", "public", "items", {
        ip: values.ip,
      }),
    ).resolves.toMatchObject({ verification: undefined });
  });

  it("asks for the requested key itself when its type is not compared after an edit", async () => {
    const s = setup();
    const key = column("date", {
      category: "date",
      isPrimaryKey: true,
      postgresReturning: true,
    });
    const prepared = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [{ primaryKeys: { v: "2020-01-01" }, changes: { v: "2020-01-02" } }],
      [key],
    );
    if (!prepared.executable) throw new Error("Expected an UPDATE plan");
    expect(prepared.plan.previewStatements.join()).not.toContain("RETURNING");
    await executePreparedApplyPlan(s.manager as never, prepared.plan);
    const [operations, , options] = s.transaction.mock.calls[0];
    expect(operations[0]).toMatchObject({
      sql: expect.stringMatching(
        / RETURNING CASE WHEN "v" = \$3 THEN "v" END AS "__col_0"$/,
      ),
      params: ["2020-01-02", "2020-01-01", "2020-01-02"],
    });
    const outcome = async (returned: unknown) => {
      const identities = new TransactionIdentityStore();
      const read = vi.fn();
      const row = { __col_0: returned };
      await identities.capture(0, operations[0], [row], read);
      await verifyTransaction(
        s.driver,
        identities.resolve(options?.verifications),
        read,
      );
      expect(read).not.toHaveBeenCalled();
    };
    await outcome("2020-01-02");
    await expect(outcome(null)).rejects.toThrow("requested primary key");
  });

  it("does not take a key that another edited row took over for a leftover", () => {
    const { manager } = setup();
    const prepared = prepareApplyChangesPlan(
      manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      [
        { primaryKeys: { id: 1 }, changes: { id: 5 } },
        { primaryKeys: { id: 2 }, changes: { id: "01" } },
      ],
      columns,
    );
    if (!prepared.executable) throw new Error("Expected an UPDATE plan");
    expect(
      prepared.plan.verificationTargets.map((target) => target.replacedKey),
    ).toEqual([undefined, { id: 2 }]);
  });

  it.each([
    ["given to another row in another spelling", ["y", "A"], true],
    ["kept by a trigger", ["y", "c"], false],
  ])("lets the server decide whether a key was %s", async (_, keys, ok) => {
    const s = setup();
    const id = column("varchar(9)", { name: "id", category: "text" });
    const cols = [{ ...id, isPrimaryKey: true }, columns[1]];
    const prepared = prepareApplyChangesPlan(
      s.manager as never,
      "prevalidation",
      "db",
      "public",
      "items",
      ["a", "b"].map((old, index) => ({
        primaryKeys: { id: old },
        changes: { id: keys[index] },
      })),
      cols,
    );
    if (!prepared.executable) throw new Error("Expected an UPDATE plan");
    await executePreparedApplyPlan(s.manager as never, prepared.plan);
    // The table after the edits: a trigger that kept "a" copied the row to "y".
    const db = new DatabaseSync(":memory:");
    db.exec(
      `ATTACH ':memory:' AS public; CREATE TABLE public.items (id TEXT COLLATE NOCASE PRIMARY KEY);
       INSERT INTO public.items VALUES ${[...keys, ...(ok ? [] : ["a"])].map((key) => `('${key}')`).join(", ")}`,
    );
    const read = vi.fn(async (check: { sql: string; params: unknown[] }) =>
      runGeneratedRead(db, check.sql, check.params),
    );
    const checked = verifyTransaction(
      s.driver,
      s.transaction.mock.calls[0][2]?.verifications,
      read as never,
    );
    if (ok) await checked;
    else await expect(checked).rejects.toThrow("read back uniquely");
    db.close();
  });

  it("captures an Oracle key that a trigger can keep, and still uses the index", async () => {
    const driver = new OracleDriver({ id: "o", name: "o", type: "oracle" });
    const transaction = vi.spyOn(driver, "runTransaction").mockResolvedValue();
    const manager = createFakeConnectionManager({
      getDriver: () => driver,
      getConnection: () => ({ id: "o", type: "oracle" }),
    });
    const number = { ...columns[0], name: "N", nativeType: "NUMBER" };
    const text = column("CHAR(5)", { name: "C", category: "text" });
    const prepared = prepareApplyChangesPlan(
      manager as never,
      "o",
      "",
      "APP",
      "ITEMS",
      [{ primaryKeys: { N: 1, C: "a" }, changes: { N: 2, C: "b" } }],
      [number, { ...text, isPrimaryKey: true }],
    );
    if (!prepared.executable) throw new Error("Expected an UPDATE plan");
    await executePreparedApplyPlan(manager as never, prepared.plan);
    const [operations, , options] = transaction.mock.calls[0];
    expect(operations[0].sql).toMatch(
      / RETURNING TO_CHAR\("N".*\), "C" INTO :5, :6$/,
    );
    expect(options?.verifications?.[0]).toMatchObject({
      sql: expect.stringMatching(
        / WHERE "N" = :1 AND TO_CHAR\("N".*\) = :2 AND "C" = :3$/,
      ),
      params: [2, null, null],
      identity: { parameterIndexes: [1, 2] },
    });
  });

  it.each([
    ["interval day", "2", "2 day"],
    ["interval hour to minute", "1 day 2", "1 day 2 minute"],
    ["interval minute to second", "-1:30", "-0:1:30"],
    ["interval minute to second", "1:30:05", "1:30:05"],
  ])("reads the bare numbers of a domain over %s as its fields: %s", (base, value, read) => {
    const { driver } = setup();
    const compared = (extra: Partial<ColumnTypeMeta>) =>
      driver.buildVerificationComparison(
        column("public.d", { category: "interval", ...extra }),
        value,
        1,
      )?.params;
    expect(compared({ postgresDomainBase: base })).toEqual([
      ...new Set([value, read]),
    ]);
    // An assignment to the column itself reads the value before its fields.
    expect(compared({ nativeType: base })).toEqual([value]);
  });

  it.each([
    ["inet[]", "array", "inet[]", ["10.0.0.1/32"]],
    ["bigint[]", "array", "int8[]", ["007"]],
    ["xml", "text", "xml", '<?xml version="1.0"?><a/>'],
    ["bytea", "binary", "bytea", "\\001"],
  ] as const)("lets the server compare a domain over %s", (base, category, type, input) => {
    const { driver } = setup();
    const value = typeof input === "string" ? input : JSON.stringify(input);
    const domain = column("public.d", { category, postgresDomainBase: base });
    const written = driver.coerceInputValue(value, domain);
    expect(
      driver.buildVerificationComparison(domain, written, 1),
    ).toMatchObject({
      sql: expect.stringContaining(`::pg_catalog.${type}::pg_catalog.text`),
      params: [written],
    });
    const check = (persistedValue: unknown) =>
      driver.checkPersistedEdit(domain, value, { persistedValue });
    expect(check(written)).toMatchObject({ ok: true });
    expect(check("other")).toMatchObject({ ok: false });
  });

  it.each([
    ["money", "12.345", "ARRAY[$1::pg_catalog.text]"],
    ["money[]", "{5.555}", "$1::pg_catalog.text::pg_catalog.text[]"],
  ])("compares the digits of %s too, which the server rounds", (nativeType, value, elements) => {
    const { driver } = setup();
    const compared = (type: string) =>
      driver.buildVerificationComparison(
        column(type, { category: type.endsWith("[]") ? "array" : "other" }),
        value,
        1,
      )?.sql;
    expect(compared(nativeType)).toContain(
      `NOT EXISTS (SELECT 1 FROM pg_catalog.unnest(${elements})`,
    );
    expect(compared("inet")).not.toContain("NOT EXISTS");
  });

  it.each([
    ['{"milliseconds":250}', "PT0.25S"],
    ['{"days":3,"seconds":1,"microseconds":7}', "P3DT1.000007S"],
    ['{"hours":"2","days":null}', "PT2H"],
    ['{"seconds":59,"microseconds":123457}', "PT59.123457S"],
  ])("writes the interval %s with all its parts", (value, written) => {
    const { driver } = setup();
    for (const target of [
      column("interval", { category: "interval" }),
      column("public.d", { postgresDomainBase: "interval" }),
    ])
      expect(driver.coerceInputValue(value, target)).toBe(written);
  });

  it.each([
    ["set('x','y')", "utf8mb4_0900_ai_ci", "y,X,y", "x,y", true],
    ["set('x','y')", "utf8mb4_0900_ai_ci", "y,x", "y", false],
    ["enum('Red','2')", "utf8mb4_general_ci", "RED", "Red", true],
    ["enum('a','A')", "utf8mb4_bin", "A", "a", false],
  ])("compares a MySQL %s value under %s with the member it stores", (nativeType, collation, value, persistedValue, ok) => {
    const driver = new MySQLDriver({
      id: "m",
      name: "m",
      type: "mysql",
      host: "h",
      username: "u",
    });
    const member = { ...column(nativeType, { category: "enum" }), collation };
    expect(
      driver.checkPersistedEdit(member, value, { persistedValue })?.ok,
    ).toBe(ok);
  });

  it("shows a stored binary value as hex when it differs from the edit", () => {
    const driver = new MySQLDriver({
      id: "m",
      name: "m",
      type: "mysql",
      host: "h",
      username: "u",
    });
    const message = (persistedValue: Buffer) =>
      driver.checkPersistedEdit(
        column("binary(4)", { category: "binary" }),
        "0x0102",
        { persistedValue },
      )?.message;
    expect(message(Buffer.from([1, 2, 0, 0]))).toBe(
      'v stored 0x01020000 instead of "0x0102"',
    );
    expect(message(Buffer.alloc(100))).toContain("… (100 bytes) instead of");
  });

  it("finds a SQL Server real key by the value the column stores", () => {
    const driver = new MSSQLDriver({
      id: "s",
      name: "s",
      type: "mssql",
      host: "h",
      username: "u",
    });
    const key = (nativeType: string) =>
      driver.buildPrimaryKeyComparison(
        column(nativeType, { category: "float" }),
        "0.7",
      );
    expect(key("real")).toEqual({
      sql: "[v] = CAST(? AS real)",
      params: ["0.7"],
    });
    expect(key("float")).toBeNull();
  });

  it("refuses interval parts that the server would misread or round away", () => {
    const { driver } = setup();
    const target = column("interval", { category: "interval" });
    // PostgreSQL ignores the punctuation: this is two seconds.
    for (const value of ['{"weeks":2}', '{"microseconds":0.5}'])
      expect(driver.checkPersistedEdit(target, value)).toMatchObject({
        ok: false,
      });
    expect(driver.checkPersistedEdit(target, "{}")?.ok).toBe(true);
  });

  it("refuses a tsvector that the server would cut", () => {
    const { driver } = setup();
    const target = column("tsvector", { category: "text" });
    const check = (value: string) => driver.checkPersistedEdit(target, value);
    const positions = (count: number, from = 1) =>
      Array.from({ length: count }, (_, index) => from + index).join(",");
    for (const value of [
      "b:1 'it''s':21001",
      "a:1,16384a",
      "'a\\\nb' z:19000",
      "'x'y:20000",
      "a:2b7",
      `a:${positions(257)}`,
      // The server puts both spellings of one word together.
      `a:${positions(130)} 'a':${positions(130, 131)}`,
    ])
      expect(check(value)).toMatchObject({ ok: false });
    for (const value of [
      "'a:21001':3",
      "a\\:99999 :20000 b:16383",
      `a:${positions(256)}`,
      `a:${positions(256)} \\a:1,2`,
    ])
      expect(check(value)).toMatchObject({ ok: true, keyOptional: true });
    expect(
      driver.checkPersistedEdit(
        column("tsvector[]", { category: "array" }),
        '["b:1","a:20000"]',
      ),
    ).toMatchObject({ ok: false });
  });

  it("adds a row with an array or binary domain to a table without a primary key", () => {
    const { driver } = setup();
    for (const [category, base, value] of [
      ["array", "integer[]", "{1,2}"],
      ["binary", "bytea", "\\x0102"],
    ] as const) {
      const domain = column("public.d", { category, postgresDomainBase: base });
      expect(driver.checkPersistedEdit(domain, value)).toMatchObject({
        shouldVerify: true,
        keyOptional: true,
      });
      expect(
        driver.checkPersistedEdit(column(base, { category }), value),
      ).toEqual({ ok: true, shouldVerify: true });
    }
  });

  it("refuses a domain over name that is certainly cut, also without a primary key", () => {
    const { driver } = setup();
    const domain = column("public.d", { postgresDomainBase: "name" });
    const verify = (v: string) => driver.checkPersistedEdit(domain, v);
    expect(verify("a".repeat(63))).toMatchObject({ keyOptional: true });
    expect(verify("a".repeat(64))).toMatchObject({ ok: false });
  });
});
