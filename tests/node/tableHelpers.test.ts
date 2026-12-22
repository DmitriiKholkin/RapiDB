import { DatabaseSync } from "node:sqlite";
import { describe, expect, it, vi } from "vitest";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import {
  TransactionVerificationError,
  verifyTransaction,
} from "../../src/extension/dbDrivers/transactionVerification";
import type {
  ColumnTypeMeta,
  IDBDriver,
  SqlDriver,
  TransactionVerification,
} from "../../src/extension/dbDrivers/types";
import { assertTransactionAffectedRows } from "../../src/extension/dbDrivers/types";
import { DriverUpdateRowsError } from "../../src/extension/dbDrivers/updateRowOutcomes";
import { buildWhere } from "../../src/extension/table/filterSql";
import { buildInsertRowOperation } from "../../src/extension/table/insertSql";
import {
  executeAtomicSqlApplyPlan,
  executePreparedApplyPlan,
  prepareApplyChangesPlan,
} from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { TableReadService } from "../../src/extension/table/tableReadService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockPostgresTableScope } from "../support/mockPostgresTableScope";
import { runGeneratedRead } from "../support/runGeneratedRead";
import {
  applyChangesTransactional,
  deleteTableRows,
} from "../support/tableMutations";

const columns: ColumnTypeMeta[] = [
  {
    name: "id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    isForeignKey: false,
    identityGeneration: "auto_increment",
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "display_name",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
  {
    name: "amount",
    type: "DECIMAL(10,2)",
    nativeType: "DECIMAL(10,2)",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "decimal",
    filterable: true,
    filterOperators: ["eq", "between"],
    valueSemantics: "plain",
  },
  {
    name: "amount_x2",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    isComputed: true,
    computedExpression: "amount * 2",
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt", "is_null", "is_not_null"],
    valueSemantics: "plain",
  },
];

const compositePrimaryKeyColumns: ColumnTypeMeta[] = [
  {
    name: "tenant_id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 1,
    isForeignKey: false,
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "external_id",
    type: "INTEGER",
    nativeType: "INTEGER",
    nullable: false,
    isPrimaryKey: true,
    primaryKeyOrdinal: 2,
    isForeignKey: false,
    category: "integer",
    filterable: true,
    filterOperators: ["eq", "gt", "lt"],
    valueSemantics: "plain",
  },
  {
    name: "description",
    type: "TEXT",
    nativeType: "TEXT",
    nullable: false,
    isPrimaryKey: false,
    isForeignKey: false,
    category: "text",
    filterable: true,
    filterOperators: ["eq", "like"],
    valueSemantics: "plain",
  },
];

const fakeDriver: SqlDriver = {
  connect: async () => undefined,
  disconnect: async () => undefined,
  isConnected: () => true,
  listDatabases: async () => [],
  listSchemas: async () => [],
  listObjects: async () => [],
  describeTable: async () => [],
  describeColumns: async () => columns,
  getIndexes: async () => [],
  getForeignKeys: async () => [],
  getConstraints: async () => [],
  getTriggers: async () => [],
  getConstraintDDL: async () => "",
  getIndexDDL: async () => "",
  getTriggerDDL: async () => "",
  getCreateTableDDL: async () => "",
  getObjectDefinition: async () => null,
  getRoutineDefinition: async () => "",
  query: async () => ({
    columns: [],
    rows: [],
    rowCount: 0,
    executionTimeMs: 0,
  }),
  runTransaction: async () => undefined,
  quoteIdentifier: (name: string) => `"${name}"`,
  qualifiedTableName: (_database: string, schema: string, table: string) =>
    `${schema}.${table}`,
  buildPagination: (offset: number, limit: number) => ({
    sql: `LIMIT ${limit} OFFSET ${offset}`,
    params: [],
  }),
  buildOrderByDefault: () => "ORDER BY 1",
  coerceInputValue: (value: unknown) => value,
  formatOutputValue: (value: unknown) => value,
  checkPersistedEdit: (column, expectedValue, options) => {
    if (column.name === "amount" && expectedValue === "invalid") {
      return { ok: false, shouldVerify: false, message: "Invalid amount" };
    }

    if (column.name === "amount" && options?.persistedValue === "mismatch") {
      return { ok: false, shouldVerify: true, message: "Persisted mismatch" };
    }

    if (column.name === "amount") {
      return { ok: true, shouldVerify: true };
    }

    return null;
  },
  normalizeFilterValue: (_column, _operator, value) => value,
  buildFilterCondition: (column, operator, value, paramIndex) => ({
    sql:
      operator === "between"
        ? `${column.name} BETWEEN $${paramIndex} AND $${paramIndex + 1}`
        : `${column.name} ${operator} $${paramIndex}`,
    params: value === undefined ? [] : Array.isArray(value) ? value : [value],
  }),
  buildInsertDefaultValuesSql: (qualifiedTableName: string) =>
    `INSERT INTO ${qualifiedTableName} DEFAULT VALUES`,
  buildInsertValueExpr: (_column, paramIndex) => `$${paramIndex}`,
  buildSetExpr: (column, paramIndex) => `"${column.name}" = $${paramIndex}`,
  materializePreviewSql: (sql, params = []) => `${sql} -- ${params.join(",")}`,
};

const fakePostgresConnection: ConnectionConfig = {
  id: "conn-1",
  name: "Table helpers PostgreSQL",
  type: "pg",
  host: "localhost",
  port: 5432,
  database: "main",
  username: "postgres",
  readOnly: false,
};

function postgresManager(
  driver: IDBDriver,
  connection: ConnectionConfig = fakePostgresConnection,
) {
  return createFakeConnectionManager({
    getDriver: (id: string) => (id === connection.id ? driver : undefined),
    getConnection: (id: string) =>
      id === connection.id ? connection : undefined,
  });
}

describe("table helpers", () => {
  it.each([
    false,
    true,
  ])("rejects unsafe original keys before SQL/hooks or previews (hooks: %s)", async (hooks) => {
    const query = vi.fn(fakeDriver.query);
    const transaction = vi.fn(fakeDriver.runTransaction);
    const updateRows = vi.fn(async () => ({ affectedRows: 1 }));
    const deleteRows = vi.fn(async () => ({ affectedRows: 1 }));
    const preview = vi.fn(() => "preview");
    const driver: SqlDriver = {
      ...fakeDriver,
      query,
      runTransaction: transaction,
      materializePreviewSql: preview,
      ...(hooks
        ? { updateRows, deleteRows, buildMutationPreviewStatement: preview }
        : {}),
      coerceInputValue: (value) => (value === "null-display" ? null : value),
    };
    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "conn" }),
      getDriver: () => driver,
    });
    const service = new TableMutationService(manager, {
      getColumns: async () => columns,
    });
    for (const primaryKeys of [
      { id: null },
      { id: undefined },
      {},
      { id: "null-display" },
    ]) {
      const updates = [
        { primaryKeys: { id: 1 }, changes: { display_name: "ok" } },
        { primaryKeys, changes: { display_name: "unsafe" } },
      ];
      expect(() =>
        prepareApplyChangesPlan(
          manager,
          "conn",
          "db",
          "public",
          "users",
          updates,
          columns,
        ),
      ).toThrow(/full primary key/);
      await expect(
        deleteTableRows(service, "conn", "db", "public", "users", [
          { id: 1 },
          primaryKeys,
        ]),
      ).rejects.toThrow(/full primary key/);
    }
    expect(preview).not.toHaveBeenCalled();
    expect(query).not.toHaveBeenCalled();
    expect(transaction).not.toHaveBeenCalled();
    expect(updateRows).not.toHaveBeenCalled();
    expect(deleteRows).not.toHaveBeenCalled();
  });

  it.each([
    "driver page",
    "keyset",
    "offset fallback",
  ])("exports the column schema of an empty table via %s", async (pagination) => {
    const driver: IDBDriver = {
      ...fakeDriver,
      ...(pagination === "driver page"
        ? {
            readTablePage: vi.fn(async () => ({
              columns,
              rows: [],
              totalCount: 0,
              executionTimeMs: 0,
            })),
          }
        : {
            describeColumns: vi.fn(async () =>
              pagination === "keyset"
                ? columns
                : columns.map((column) => ({
                    ...column,
                    isPrimaryKey: false,
                  })),
            ),
          }),
    };
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "conn" }),
        getDriver: () => driver,
      }),
    );
    const chunks = [];
    for await (const chunk of service.exportAll(
      "conn",
      "db",
      "public",
      "users",
    )) {
      chunks.push(chunk);
    }

    expect(chunks).toHaveLength(1);
    expect(chunks[0]?.columns.map((column) => column.name)).toEqual(
      columns.map((column) => column.name),
    );
    expect(chunks[0]?.rows).toEqual([]);
  });

  it("builds a combined WHERE clause from valid filters", () => {
    const result = buildWhere(
      fakeDriver,
      [
        { column: "display_name", operator: "like", value: "Alpha" },
        { column: "amount", operator: "between", value: ["10", "20"] },
      ],
      columns,
    );

    expect(result.clause).toBe(
      "WHERE display_name like $1 AND amount BETWEEN $2 AND $3",
    );
    expect(result.params).toEqual(["Alpha", "10", "20"]);
  });

  it("rejects forged null-only filters when a column policy excludes them", () => {
    const nonNullableColumns: ColumnTypeMeta[] = [
      {
        name: "display_name",
        type: "TEXT",
        nativeType: "TEXT",
        nullable: false,
        isPrimaryKey: false,
        isForeignKey: false,
        category: "text",
        filterable: true,
        filterOperators: ["eq", "like"],
        valueSemantics: "plain",
      },
    ];

    expect(() =>
      buildWhere(
        fakeDriver,
        [{ column: "display_name", operator: "is_null" }],
        nonNullableColumns,
      ),
    ).toThrow(
      "[RapiDB Filter] Column display_name does not support is_null filters.",
    );

    expect(() =>
      buildWhere(
        fakeDriver,
        [{ column: "display_name", operator: "is_not_null" }],
        nonNullableColumns,
      ),
    ).toThrow(
      "[RapiDB Filter] Column display_name does not support is_not_null filters.",
    );
  });

  it("builds an insert operation including explicit key and identity values", () => {
    const operation = buildInsertRowOperation(
      fakeDriver,
      "main",
      "public",
      "fixture_rows",
      {
        id: 99,
        display_name: "Gamma",
        amount: "10.25",
        ignored: "noop",
      },
      columns,
    );

    expect(operation.sql).toBe(
      'INSERT INTO public.fixture_rows ("id", "display_name", "amount") VALUES ($1, $2, $3)',
    );
    expect(operation.params).toEqual([99, "Gamma", "10.25"]);
  });

  it("builds a default-values insert operation when no fields are provided", () => {
    const operation = buildInsertRowOperation(
      fakeDriver,
      "main",
      "public",
      "fixture_rows",
      {},
      columns,
    );

    expect(operation.sql).toBe(
      "INSERT INTO public.fixture_rows DEFAULT VALUES",
    );
    expect(operation.params).toEqual([]);
  });

  it("omits computed columns from insert operations", () => {
    const operation = buildInsertRowOperation(
      fakeDriver,
      "main",
      "public",
      "fixture_rows",
      {
        display_name: "Gamma",
        amount: "10.25",
        amount_x2: "20.50",
      },
      columns,
    );

    expect(operation.sql).toBe(
      'INSERT INTO public.fixture_rows ("display_name", "amount") VALUES ($1, $2)',
    );
    expect(operation.params).toEqual(["Gamma", "10.25"]);
  });

  it("builds Oracle-safe default-only insert SQL using explicit DEFAULT expressions", () => {
    const oracleLikeDriver: SqlDriver = {
      ...fakeDriver,
      quoteIdentifier: (name: string) => `"${name}"`,
      qualifiedTableName: (_database: string, schema: string, table: string) =>
        `"${schema}"."${table}"`,
      buildInsertDefaultValuesSql: (
        qualifiedTableName: string,
        tableColumns?: readonly ColumnTypeMeta[],
      ) => {
        if (!tableColumns || tableColumns.length === 0) {
          return `INSERT INTO ${qualifiedTableName} DEFAULT VALUES`;
        }

        const columnNames = tableColumns.map((column) => `"${column.name}"`);
        const defaults = tableColumns.map(() => "DEFAULT");

        return `INSERT INTO ${qualifiedTableName} (${columnNames.join(", ")}) VALUES (${defaults.join(", ")})`;
      },
      buildInsertValueExpr: (_column, paramIndex) => `:${paramIndex}`,
      buildSetExpr: (column, paramIndex) => `"${column.name}" = :${paramIndex}`,
    };

    const operation = buildInsertRowOperation(
      oracleLikeDriver,
      "main",
      "PUBLIC",
      "fixture_rows",
      {},
      columns,
    );

    expect(operation.sql).toBe(
      'INSERT INTO "PUBLIC"."fixture_rows" ("id", "display_name", "amount") VALUES (DEFAULT, DEFAULT, DEFAULT)',
    );
    expect(operation.params).toEqual([]);
  });

  it("blocks the whole batch before preview when persisted-edit prevalidation fails", () => {
    const result = prepareApplyChangesPlan(
      createFakeConnectionManager({
        getDriver: () => fakeDriver,
      }),
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { amount: "invalid" },
        },
        {
          primaryKeys: { id: 2 },
          changes: { id: 3 },
        },
      ],
      columns,
    );

    expect(result).toMatchObject({
      executable: false,
      result: {
        success: false,
        error: "Invalid amount",
        failedRows: [0],
        rowOutcomes: [
          {
            rowIndex: 0,
            success: false,
            status: "prevalidation_failed",
            columns: ["amount"],
            message: "Invalid amount",
          },
          { rowIndex: 1, success: false, status: "skipped" },
        ],
      },
    });
  });

  it("adds original edited values to SQL update predicates", () => {
    const result = prepareApplyChangesPlan(
      postgresManager(fakeDriver) as never,
      fakePostgresConnection.id,
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { display_name: "new" },
          originalValues: { display_name: "old" },
        },
      ],
      columns,
    );
    expect(result.executable).toBe(true);
    if (!result.executable) throw new Error("Expected executable plan");
    expect(result.plan.operations[0]).toEqual({
      sql: 'UPDATE public.fixture_rows SET "display_name" = $1 WHERE "id" = $2 AND "display_name" = $3',
      params: ["new", 1, "old"],
      checkAffectedRows: true,
      expectedAffectedRows: 1,
    });
  });

  it("runs SQL inserts and updates in one transaction", async () => {
    const runTransaction = vi.fn(async () => undefined);
    const driver = { ...fakeDriver, runTransaction };
    const result = await executeAtomicSqlApplyPlan(
      createFakeConnectionManager({
        getConnection: () => ({ readOnly: false }),
        getDriver: () => driver,
      }),
      {
        connectionId: "conn-1",
        database: "main",
        schema: "public",
        table: "fixture_rows",
        cols: columns,
        updates: [{ primaryKeys: { id: 1 }, changes: { display_name: "new" } }],
        operations: [
          { sql: "UPDATE fixture_rows SET display_name = ?", params: ["new"] },
        ],
        previewStatements: [],
        skippedRows: [],
        verificationTargets: [],
      },
      [
        {
          connectionId: "conn-1",
          database: "main",
          schema: "public",
          table: "fixture_rows",
          operation: {
            sql: "INSERT INTO fixture_rows VALUES (?)",
            params: [2],
          },
          previewStatements: [],
          verificationCriteria: null,
        },
      ],
    );

    expect(result.success).toBe(true);
    expect(runTransaction).toHaveBeenCalledWith(
      [
        {
          sql: "INSERT INTO fixture_rows VALUES (?)",
          params: [2],
          checkAffectedRows: true,
        },
        { sql: "UPDATE fixture_rows SET display_name = ?", params: ["new"] },
      ],
      undefined,
      {
        database: "main",
        mutationTargets: [
          expect.objectContaining({ event: "UPDATE" }),
          expect.objectContaining({ event: "INSERT" }),
        ],
      },
    );
  });

  it.each([
    {
      scenario: "mismatch",
      second: ["mismatch"],
      message: "Persisted mismatch",
    },
    { scenario: "missing", second: [], message: "read back uniquely" },
    {
      scenario: "duplicate",
      second: ["20.25", "20.25"],
      message: "read back uniquely",
    },
  ])("checks edits in one read and attributes a $scenario by input position, not result order", async ({
    second,
    message,
  }) => {
    const read = vi.fn(async () => [
      ...second.map((value) => ({ __col_0: value, __col_1: 1 })),
      { __col_0: "10.25", __col_1: 0 },
    ]);
    const manager = postgresManager({
      ...fakeDriver,
      runTransaction: async (_, context, options) =>
        verifyTransaction(fakeDriver, options?.verifications, read, context),
    });
    const result = await applyChangesTransactional(
      manager,
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [
        { primaryKeys: { id: 1 }, changes: { amount: "10.25" } },
        { primaryKeys: { id: 2 }, changes: {} },
        { primaryKeys: { id: 3 }, changes: { amount: "20.25" } },
      ],
      columns,
    );
    expect(read).toHaveBeenCalledOnce();
    expect(result).toMatchObject({
      success: false,
      failedRows: [2],
      error: expect.stringContaining(message),
    });
  });

  it("merges at most 32 numeric checks per read, keeps text checks per row and fails every member of a failed merged read", async () => {
    let verifications: TransactionVerification[] = [];
    const manager = postgresManager({
      ...fakeDriver,
      checkPersistedEdit: (column, value, options) =>
        column.name === "display_name"
          ? { ok: true, shouldVerify: true }
          : fakeDriver.checkPersistedEdit(column, value, options),
      runTransaction: async (_, context, options) => {
        verifications = options?.verifications ?? [];
        await verifyTransaction(
          fakeDriver,
          verifications,
          async () => {
            throw new Error("boom");
          },
          context,
        ).catch((error: unknown) => {
          if (error instanceof TransactionVerificationError)
            error.rollbackConfirmed = true;
          throw error;
        });
      },
    });
    const result = await applyChangesTransactional(
      manager,
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [
        ...Array.from({ length: 34 }, (_, index) => ({
          primaryKeys: { id: index + 1 },
          changes: { amount: "1.25" },
        })),
        { primaryKeys: { id: 35 }, changes: { display_name: "text" } },
        { primaryKeys: { id: 36 }, changes: { display_name: "text" } },
      ],
      columns,
    );
    expect(verifications.map((v) => v.batch?.length ?? 1)).toEqual([
      32, 2, 1, 1,
    ]);
    // Without an explicit order a driver's row cap could hide a duplicate;
    // SQLite below keeps the UNION order either way.
    expect(verifications[0].sql).toContain("ORDER BY");
    // Run the generated reads: every row must come back under its position.
    const database = new DatabaseSync(":memory:");
    try {
      database.exec(
        "ATTACH ':memory:' AS public; CREATE TABLE public.fixture_rows (id INTEGER, display_name TEXT, amount TEXT)",
      );
      const insert = database.prepare(
        "INSERT INTO public.fixture_rows VALUES (?, ?, ?)",
      );
      for (let id = 40; id > 0; id--) insert.run(id, `name ${id}`, `${id}.25`);
      const read = ({ sql, params }: TransactionVerification) =>
        runGeneratedRead(database, sql, params).map((row) =>
          Object.values(row),
        );
      expect(verifications.map(read)).toEqual([
        Array.from({ length: 32 }, (_, index) => [`${index + 1}.25`, index]),
        [
          ["33.25", 0],
          ["34.25", 1],
        ],
        [["name 35"]],
        [["name 36"]],
      ]);
    } finally {
      database.close();
    }
    const batch = Array.from({ length: 32 }, (_, index) => index);
    expect(result).toMatchObject({
      success: false,
      failedRows: batch,
      error: expect.stringContaining("Verification query failed: boom"),
    });
    expect(
      result.rowOutcomes
        ?.filter((outcome) => outcome.status === "verification_failed")
        .map((outcome) => outcome.rowIndex),
    ).toEqual(batch);
  });

  it.each([
    { rollbackConfirmed: true, status: "verification_failed" },
    { rollbackConfirmed: false, status: "unknown" },
  ])("passes verification into an atomic transaction and fails the whole apply on mismatch (rollback confirmed: $rollbackConfirmed)", async ({
    rollbackConfirmed,
    status,
  }) => {
    const query = vi.fn(async () => ({
      columns: ["__col_0"],
      rows: [{ __col_0: "mismatch" }],
      rowCount: 1,
      executionTimeMs: 0,
    }));
    const transactionRead = vi.fn(async () => [{ __col_0: "mismatch" }]);
    const driver: IDBDriver = {
      ...fakeDriver,
      query,
      runTransaction: async (_operations, context, options) => {
        await verifyTransaction(
          fakeDriver,
          options?.verifications,
          transactionRead,
          context,
        ).catch((error: unknown) => {
          if (error instanceof TransactionVerificationError) {
            error.rollbackConfirmed = rollbackConfirmed;
          }
          throw error;
        });
      },
    };
    const manager = postgresManager(driver) as never;
    const prepared = prepareApplyChangesPlan(
      manager,
      fakePostgresConnection.id,
      "main",
      "public",
      "fixture_rows",
      [
        { primaryKeys: { id: 1 }, changes: { amount: "10.25" } },
        { primaryKeys: { id: 2 }, changes: {} },
      ],
      columns,
    );
    if (!prepared.executable) throw new Error("Expected executable plan");
    const result = await executeAtomicSqlApplyPlan(manager, prepared.plan, [
      {
        connectionId: "conn-1",
        database: "main",
        schema: "public",
        table: "fixture_rows",
        operation: { sql: "INSERT INTO fixture_rows VALUES (3)" },
        previewStatements: [],
        verificationCriteria: null,
      },
    ]);
    expect(query).not.toHaveBeenCalled();
    expect(transactionRead).toHaveBeenCalledOnce();
    expect(result).toMatchObject({
      success: false,
      failedRows: [0],
      changesPossible: !rollbackConfirmed,
      outcomeUnknown: !rollbackConfirmed,
      rowOutcomes: [
        { rowIndex: 0, status },
        { rowIndex: 1, status: "skipped" },
      ],
    });
    if (rollbackConfirmed) {
      expect(result.rowOutcomes?.[0]).toMatchObject({ columns: ["amount"] });
    }
    expect(result.insertApplied).not.toBe(true);
  });

  it("returns executable preview statements for valid row updates and skips empty changes", () => {
    const result = prepareApplyChangesPlan(
      postgresManager(fakeDriver) as never,
      fakePostgresConnection.id,
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { display_name: "Alpha Updated", amount: "10.25" },
        },
        {
          primaryKeys: { id: 2 },
          changes: {},
        },
      ],
      columns,
    );

    expect(result.executable).toBe(true);
    if (!result.executable) {
      throw new Error("Expected executable plan");
    }

    expect(result.plan.previewStatements).toHaveLength(1);
    expect(result.plan.previewStatements[0]).toContain(
      "UPDATE public.fixture_rows",
    );
    expect(result.plan.skippedRows).toEqual([1]);
  });

  it("rejects updates that do not provide the complete primary key", () => {
    const compositeColumns = [
      { ...columns[0], name: "tenant_id", primaryKeyOrdinal: 1 },
      { ...columns[0], name: "row_id", primaryKeyOrdinal: 2 },
      ...columns.slice(1),
    ];

    expect(() =>
      prepareApplyChangesPlan(
        createFakeConnectionManager({ getDriver: () => fakeDriver }),
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [
          {
            primaryKeys: { tenant_id: 1 },
            changes: { display_name: "Unsafe" },
          },
        ],
        compositeColumns,
      ),
    ).toThrow("Update requires the full primary key");
  });

  it.each([
    true,
    false,
  ])("respects the driver's temporal verification decision (%s), not on-update metadata", async (shouldVerify) => {
    const temporalColumns: ColumnTypeMeta[] = [
      {
        name: "id",
        type: "INTEGER",
        nativeType: "INTEGER",
        nullable: false,
        isPrimaryKey: true,
        primaryKeyOrdinal: 1,
        isForeignKey: false,
        category: "integer",
        filterable: true,
        filterOperators: ["eq"],
        valueSemantics: "plain",
      },
      {
        name: "updated_at",
        type: "TIMESTAMP",
        nativeType: "TIMESTAMP",
        nullable: true,
        isPrimaryKey: false,
        isForeignKey: false,
        onUpdateExpression: "CURRENT_TIMESTAMP",
        category: "datetime",
        filterable: true,
        filterOperators: ["eq", "neq", "is_null", "is_not_null"],
        valueSemantics: "plain",
      },
    ];

    const check = vi.fn(
      (_column: ColumnTypeMeta, _value: unknown, _options?: unknown) => ({
        ok: true,
        shouldVerify,
      }),
    );
    const strictDriver: IDBDriver = {
      ...fakeDriver,
      describeColumns: async () => temporalColumns,
      checkPersistedEdit: check,
      runTransaction: async (_operations, _context, options) => {
        await verifyTransaction(
          strictDriver,
          options?.verifications,
          async () => [{ __col_0: "2026-05-29 13:45:36.917354" }],
        );
      },
    };

    const manager = postgresManager(strictDriver) as never;
    const prepared = prepareApplyChangesPlan(
      manager,
      fakePostgresConnection.id,
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { updated_at: "2026-05-29 13:45:36.917354" },
        },
      ],
      temporalColumns,
    );

    expect(prepared.executable).toBe(true);
    if (!prepared.executable) {
      throw new Error("Expected executable plan");
    }

    expect(prepared.plan.verificationTargets[0]?.values).toEqual(
      shouldVerify
        ? [
            {
              column: temporalColumns[1],
              expectedValue: "2026-05-29 13:45:36.917354",
            },
          ]
        : [],
    );

    const result = await executePreparedApplyPlan(manager, prepared.plan);

    expect(result.success).toBe(true);
    expect(result.warning).toBeUndefined();
    expect(check.mock.calls.some((call) => call[2] !== undefined)).toBe(
      shouldVerify,
    );
  });

  it("uses column-aware PostgreSQL preview materialization for typed array updates", () => {
    const connection: ConnectionConfig = {
      ...fakePostgresConnection,
      id: "conn-pg",
      name: "pg-preview-test",
    };
    const postgresDriver = new PostgresDriver(connection);
    mockPostgresTableScope(postgresDriver);

    const postgresColumns: ColumnTypeMeta[] = [
      {
        name: "id",
        type: "integer",
        nativeType: "integer",
        nullable: false,
        isPrimaryKey: true,
        primaryKeyOrdinal: 1,
        isForeignKey: false,
        category: "integer",
        filterable: true,
        filterOperators: ["eq"],
        valueSemantics: "plain",
      },
      {
        name: "col_jsonb_array",
        type: "jsonb[]",
        nativeType: "jsonb[]",
        nullable: true,
        isPrimaryKey: false,
        isForeignKey: false,
        category: "array",
        filterable: true,
        filterOperators: ["like", "is_null", "is_not_null"],
        valueSemantics: "plain",
      },
    ];

    const result = prepareApplyChangesPlan(
      postgresManager(postgresDriver, connection) as never,
      connection.id,
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { col_jsonb_array: ['{"a":1}', '{"b":3}'] },
        },
      ],
      postgresColumns,
    );

    expect(result.executable).toBe(true);
    if (!result.executable) {
      throw new Error("Expected executable plan");
    }

    expect(result.plan.previewStatements).toHaveLength(1);
    expect(result.plan.previewStatements[0]).toContain(
      `"col_jsonb_array" = CAST(ARRAY['{"a":1}', '{"b":3}'] AS jsonb[])`,
    );
  });

  it("requires the full primary key for delete previews", async () => {
    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "conn-1" }),
        getDriver: () => fakeDriver,
      }),
      {
        getColumns: async () => compositePrimaryKeyColumns,
      },
    );

    await expect(
      mutationService.prepareDeleteRowsPlan(
        "conn-1",
        "main",
        "public",
        "composite_fixture_rows",
        [{ tenant_id: 1 }],
      ),
    ).rejects.toThrow(/full primary key/i);

    await expect(
      mutationService.prepareDeleteRowsPlan(
        "conn-1",
        "main",
        "public",
        "composite_fixture_rows",
        [{ tenant_id: 1, external_id: 2, description: "extra" }],
      ),
    ).rejects.toThrow(/full primary key/i);
  });

  it("reports delete (not update) when driver-backed delete misses primary key", async () => {
    const driver: IDBDriver = {
      ...fakeDriver,
      deleteRows: async () => ({ affectedRows: 1 }),
    };
    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "conn-1" }),
        getDriver: () => driver,
      }),
      {
        getColumns: async () => compositePrimaryKeyColumns,
      },
    );

    await expect(
      mutationService.prepareDeleteRowsPlan(
        "conn-1",
        "main",
        "public",
        "composite_fixture_rows",
        [{ tenant_id: 1 }],
      ),
    ).rejects.toThrow(/Delete requires the full primary key/);
  });

  it("fails driver-backed update plans closed on partial matches", async () => {
    const driver: IDBDriver = {
      ...fakeDriver,
      coerceInputValue: (value, column) => {
        if (typeof value !== "string") {
          return value;
        }
        if (column.category === "integer") {
          return Number.parseInt(value, 10);
        }
        if (column.name === "display_name") {
          return value.trim().toUpperCase();
        }
        return value;
      },
      updateRows: async () => ({ affectedRows: 1 }),
    };

    const prepared = prepareApplyChangesPlan(
      createFakeConnectionManager({
        getDriver: () => driver,
      }),
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: "1" },
          changes: { display_name: " Alpha Updated " },
        },
        {
          primaryKeys: { id: "2" },
          changes: { display_name: " Beta Updated " },
        },
      ],
      columns,
    );

    expect(prepared.executable).toBe(true);
    if (!prepared.executable) {
      throw new Error("Expected executable plan");
    }

    expect(prepared.plan.mode).toBe("driver");
    expect(prepared.plan.previewStatements).toEqual([
      'UPDATE public.fixture_rows {"primaryKeys":{"id":1},"changes":{"display_name":"ALPHA UPDATED"}}',
      'UPDATE public.fixture_rows {"primaryKeys":{"id":2},"changes":{"display_name":"BETA UPDATED"}}',
    ]);

    const result = await executePreparedApplyPlan(
      createFakeConnectionManager({
        getDriver: () => driver,
      }),
      prepared.plan,
    );

    expect(result).toEqual(
      expect.objectContaining({
        success: false,
        changesPossible: true,
        outcomeUnknown: true,
        error:
          "One or more row outcomes are unknown. Refresh the table and verify before retrying.",
        rowOutcomes: expect.arrayContaining([
          expect.objectContaining({
            rowIndex: 0,
            success: false,
            status: "unknown",
          }),
          expect.objectContaining({
            rowIndex: 1,
            success: false,
            status: "unknown",
          }),
        ]),
      }),
    );
  });

  it("preserves no-change flags when a driver proves an update was not executed", async () => {
    const notExecuted = Object.assign(new Error("operation remained queued"), {
      code: "NOT_EXECUTED",
    });
    const driver: IDBDriver = {
      ...fakeDriver,
      updateRows: async () => {
        throw notExecuted;
      },
    };
    const prepared = prepareApplyChangesPlan(
      createFakeConnectionManager({ getDriver: () => driver }),
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [{ primaryKeys: { id: 1 }, changes: { display_name: "Updated" } }],
      columns,
    );
    if (!prepared.executable) throw new Error("Expected executable plan");

    const result = await executePreparedApplyPlan(
      createFakeConnectionManager({ getDriver: () => driver }),
      prepared.plan,
    );

    expect(result).toMatchObject({
      success: false,
      changesPossible: false,
      outcomeUnknown: false,
    });
  });

  it("skips driver-backed updates whose writable change set becomes empty", async () => {
    const updateRowsSpy = vi.fn(async () => ({ affectedRows: 1 }));
    const driver: IDBDriver = {
      ...fakeDriver,
      updateRows: updateRowsSpy,
    };

    const prepared = prepareApplyChangesPlan(
      createFakeConnectionManager({
        getDriver: () => driver,
      }),
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { display_name: undefined, missing: "ignored" },
        },
        {
          primaryKeys: { id: 2 },
          changes: { display_name: "Updated" },
        },
      ],
      columns,
    );

    expect(prepared.executable).toBe(true);
    if (!prepared.executable) {
      throw new Error("Expected executable plan");
    }

    expect(prepared.plan.previewStatements).toEqual([
      'UPDATE public.fixture_rows {"primaryKeys":{"id":2},"changes":{"display_name":"Updated"}}',
    ]);
    expect(prepared.plan.skippedRows).toEqual([0]);

    const result = await executePreparedApplyPlan(
      createFakeConnectionManager({
        getDriver: () => driver,
      }),
      prepared.plan,
    );

    expect(updateRowsSpy).toHaveBeenCalledWith({
      database: "main",
      schema: "public",
      table: "fixture_rows",
      updates: [
        {
          primaryKeys: { id: 2 },
          changes: { display_name: "Updated" },
        },
      ],
    });
    expect(result).toEqual({
      success: true,
      rowOutcomes: [
        {
          rowIndex: 0,
          success: true,
          status: "skipped",
          message: "No changes to apply.",
        },
        { rowIndex: 1, success: true, status: "applied" },
      ],
    });
  });

  it("uses driver mutation hooks for update, insert, and delete flows", async () => {
    const updateRows = async () => ({ affectedRows: 1 });
    const insertRow = async () => ({ affectedRows: 1 });
    const deleteRows: NonNullable<IDBDriver["deleteRows"]> = async () => ({
      affectedRows: 2,
      rowOutcomes: [
        {
          rowIndex: 0,
          primaryKeys: { id: 1 },
          success: true,
          status: "deleted",
        },
        {
          rowIndex: 1,
          primaryKeys: { id: 2 },
          success: true,
          status: "deleted",
        },
      ],
    });
    const driver: IDBDriver = {
      ...fakeDriver,
      coerceInputValue: (value, column) => {
        if (typeof value !== "string") {
          return value;
        }
        if (column.category === "integer") {
          return Number.parseInt(value, 10);
        }
        if (column.name === "display_name") {
          return value.trim().toUpperCase();
        }
        return value;
      },
      updateRows,
      insertRow,
      deleteRows,
    };
    const updateRowsSpy = vi.spyOn(driver, "updateRows");
    const insertRowSpy = vi.spyOn(driver, "insertRow");
    const deleteRowsSpy = vi.spyOn(driver, "deleteRows");

    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "conn-1" }),
      getDriver: () => driver,
    });
    const mutationService = new TableMutationService(manager, {
      getColumns: async () => columns,
    });

    expect(
      await applyChangesTransactional(
        manager,
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [
          {
            primaryKeys: { id: "1" },
            changes: { display_name: "  Updated  " },
          },
        ],
        columns,
      ),
    ).toMatchObject({ success: true, rowOutcomes: [{ status: "applied" }] });

    expect(updateRowsSpy).toHaveBeenCalledWith({
      database: "main",
      schema: "public",
      table: "fixture_rows",
      updates: [
        {
          primaryKeys: { id: 1 },
          changes: { display_name: "UPDATED" },
        },
      ],
    });

    const insertPlan = await mutationService.prepareInsertRow(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      { id: "3", display_name: " inserted " },
    );

    expect(insertPlan.mode).toBe("driver");
    expect(insertPlan.previewStatements).toEqual([
      'INSERT public.fixture_rows {"id":3,"display_name":"INSERTED"}',
    ]);

    await mutationService.executePreparedInsertPlan(insertPlan);

    expect(insertRowSpy).toHaveBeenCalledWith({
      database: "main",
      schema: "public",
      table: "fixture_rows",
      values: { id: 3, display_name: "INSERTED" },
    });

    const deletePlan = await mutationService.prepareDeleteRowsPlan(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [{ id: "1" }, { id: "2" }],
    );

    expect(deletePlan).not.toBeNull();
    expect(deletePlan?.mode).toBe("driver");
    expect(deletePlan?.previewStatements).toEqual([
      'DELETE public.fixture_rows {"id":1}',
      'DELETE public.fixture_rows {"id":2}',
    ]);

    if (!deletePlan) {
      throw new Error("Expected delete plan");
    }
    await mutationService.executePreparedDeletePlan(deletePlan);

    expect(deleteRowsSpy).toHaveBeenCalledWith({
      database: "main",
      schema: "public",
      table: "fixture_rows",
      primaryKeyValuesList: [{ id: 1 }, { id: 2 }],
    });
  });

  it.each([
    [
      0,
      "not_applied",
      false,
      "One or more rows changed after they were loaded. Refresh the table and retry.",
      "This row was not updated; it may have changed or been deleted since it was loaded.",
    ],
    [
      undefined,
      "unknown",
      true,
      "One or more row outcomes are unknown. Refresh the table and verify before retrying.",
      "This row may have been updated; refresh and verify before retrying.",
    ],
  ] as const)("does not treat a driver update reporting %s affected rows as applied", async (affectedRows, status, outcomeUnknown, error, message) => {
    const driver: IDBDriver = {
      ...fakeDriver,
      updateRows: async () => ({ affectedRows }) as never,
    };

    expect(
      await applyChangesTransactional(
        createFakeConnectionManager({
          getConnection: () => ({ id: "conn-1" }),
          getDriver: () => driver,
        }),
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [{ primaryKeys: { id: 1 }, changes: { display_name: "Missing" } }],
        columns,
      ),
    ).toMatchObject({
      success: false,
      error,
      failedRows: [0],
      changesPossible: outcomeUnknown,
      outcomeUnknown,
      rowOutcomes: [{ rowIndex: 0, success: false, status, message }],
    });
  });

  it("says no change was written when the driver refused every row", async () => {
    const driver: IDBDriver = {
      ...fakeDriver,
      updateRows: async () => {
        throw new DriverUpdateRowsError(
          "Item size to update has exceeded the maximum allowed size",
          {
            affectedRows: 0,
            updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
          },
        );
      },
    };

    expect(
      await applyChangesTransactional(
        createFakeConnectionManager({
          getConnection: () => ({ id: "conn-1" }),
          getDriver: () => driver,
        }),
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [{ primaryKeys: { id: 1 }, changes: { display_name: "Big" } }],
        columns,
      ),
    ).toMatchObject({
      success: false,
      error:
        "No changes were written. Item size to update has exceeded the maximum allowed size",
      changesPossible: false,
      outcomeUnknown: false,
    });
  });

  it("leaves the no-write sentence of a write conflict to the webview's conflict warning", async () => {
    const driver: IDBDriver = {
      ...fakeDriver,
      updateRows: async () => {
        throw new DriverUpdateRowsError("version_conflict_engine_exception", {
          affectedRows: 0,
          updateRowOutcomes: [
            { rowIndex: 0, status: "not_applied", conflict: true },
          ],
        });
      },
    };

    expect(
      await applyChangesTransactional(
        createFakeConnectionManager({
          getConnection: () => ({ id: "conn-1" }),
          getDriver: () => driver,
        }),
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [{ primaryKeys: { id: 1 }, changes: { display_name: "Late" } }],
        columns,
      ),
    ).toMatchObject({
      success: false,
      error: "version_conflict_engine_exception",
      conflictRows: [0],
      changesPossible: false,
    });
  });

  it("blocks readonly connections in prepare-time mutation paths", async () => {
    const readonlyManager = createFakeConnectionManager({
      getConnection: () => ({
        id: "conn-1",
        name: "Readonly",
        readOnly: true,
      }),
      getDriver: () => fakeDriver,
    });
    const readonlyMutationService = new TableMutationService(
      readonlyManager as never,
      {
        getColumns: async () => columns,
      },
    );

    await expect(
      readonlyMutationService.prepareInsertRow(
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        { id: 3, display_name: "Inserted" },
      ),
    ).rejects.toThrow(/read-only/i);

    await expect(
      readonlyMutationService.prepareDeleteRowsPlan(
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [{ id: 1 }],
      ),
    ).rejects.toThrow(/read-only/i);

    expect(() =>
      prepareApplyChangesPlan(
        readonlyManager as never,
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [
          {
            primaryKeys: { id: 1 },
            changes: { display_name: "Updated" },
          },
        ],
        columns,
      ),
    ).toThrow(/read-only/i);
  });

  it("blocks readonly connections in prepared execution paths", async () => {
    const writableManager = createFakeConnectionManager({
      getConnection: () => ({
        id: "conn-1",
        name: "Writable",
        readOnly: false,
      }),
      getDriver: () => fakeDriver,
    });
    const readonlyManager = createFakeConnectionManager({
      getConnection: () => ({
        id: "conn-1",
        name: "Readonly",
        readOnly: true,
      }),
      getDriver: () => fakeDriver,
    });
    const writableMutationService = new TableMutationService(
      writableManager as never,
      {
        getColumns: async () => columns,
      },
    );
    const readonlyMutationService = new TableMutationService(
      readonlyManager as never,
      {
        getColumns: async () => columns,
      },
    );

    const insertPlan = await writableMutationService.prepareInsertRow(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      { id: 3, display_name: "Inserted" },
    );
    await expect(
      readonlyMutationService.executePreparedInsertPlan(insertPlan),
    ).rejects.toThrow(/read-only/i);

    const deletePlan = await writableMutationService.prepareDeleteRowsPlan(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [{ id: 1 }],
    );
    if (!deletePlan) {
      throw new Error("Expected delete plan");
    }
    expect(deletePlan.executionMode).toBe("transaction");
    await expect(
      readonlyMutationService.executePreparedDeletePlan(deletePlan),
    ).rejects.toThrow(/read-only/i);

    const preparedApply = prepareApplyChangesPlan(
      writableManager as never,
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      [
        {
          primaryKeys: { id: 1 },
          changes: { display_name: "Updated" },
        },
      ],
      columns,
    );
    if (!preparedApply.executable) {
      throw new Error("Expected executable apply plan");
    }

    await expect(
      executePreparedApplyPlan(readonlyManager as never, preparedApply.plan),
    ).resolves.toEqual({
      success: false,
      error: expect.stringMatching(/read-only/i),
    });
  });

  it("verifies every deleted key in bounded concurrent batches", async () => {
    const checked: unknown[] = [];
    let checks = 0;
    let inFlightExistenceChecks = 0;
    let maxInFlightExistenceChecks = 0;

    const driver: IDBDriver = {
      ...fakeDriver,
      query: async (sql: string, params = []) => {
        if (sql.startsWith("SELECT 1 FROM")) {
          checked.push(...params);
          inFlightExistenceChecks += 1;
          maxInFlightExistenceChecks = Math.max(
            maxInFlightExistenceChecks,
            inFlightExistenceChecks,
          );
          checks++;
          await Promise.resolve();
          inFlightExistenceChecks--;
        }

        return {
          columns: [],
          rows: [],
          rowCount: 0,
          executionTimeMs: 0,
        };
      },
    };

    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({
          id: "conn-1",
          name: "Writable",
          readOnly: false,
        }),
        getDriver: () => driver,
      }),
      {
        getColumns: async () => columns,
      },
    );

    const deletePlan = await mutationService.prepareDeleteRowsPlan(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      Array.from({ length: 513 }, (_, index) => ({ id: index + 1 })),
    );

    if (!deletePlan) {
      throw new Error("Expected delete plan");
    }

    await mutationService.executePreparedDeletePlan(deletePlan);
    expect(checks).toBe(9);
    expect(checked).toEqual(Array.from({ length: 513 }, (_, i) => i + 1));
    expect(maxInFlightExistenceChecks).toBeGreaterThan(1);
    expect(maxInFlightExistenceChecks).toBeLessThanOrEqual(8);
  });

  it("deletes each MySQL single-key row with its own exact affected-row expectation", async () => {
    const getMutationAtomicityRisk = vi.fn(async () => null);
    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({
          id: "conn-1",
          name: "Writable",
          type: "mysql",
          readOnly: false,
        }),
        getDriver: () => ({ ...fakeDriver, getMutationAtomicityRisk }),
      }),
      { getColumns: async () => columns },
    );

    const plan = await mutationService.prepareDeleteRowsPlan(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      Array.from({ length: 1001 }, (_, index) => ({ id: index + 1 })),
    );

    expect(plan?.executionMode).toBe("transaction");
    expect(plan?.operations).toHaveLength(1001);
    expect(plan?.operations[1000]).toEqual({
      sql: expect.not.stringContaining(" IN ("),
      params: [1001],
      expectedAffectedRows: 1,
    });
    expect(
      plan?.operations.every(
        (operation) =>
          operation.expectedAffectedRows === 1 &&
          operation.params?.length === 1,
      ),
    ).toBe(true);
    expect(getMutationAtomicityRisk).toHaveBeenCalledWith(
      "main",
      "public",
      "fixture_rows",
    );
  });

  it("batches PostgreSQL single-key deletes with a unique-key guard and exact counts", async () => {
    const getMutationAtomicityRisk = vi.fn(async () => null);
    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({
          id: "conn-1",
          name: "Writable",
          type: "pg",
          readOnly: false,
        }),
        getDriver: () => ({ ...fakeDriver, getMutationAtomicityRisk }),
      }),
      { getColumns: async () => columns },
    );

    const plan = await mutationService.prepareDeleteRowsPlan(
      "conn-1",
      "main",
      "public",
      "fixture_rows",
      Array.from({ length: 1001 }, (_, index) => ({ id: index + 1 })),
    );

    expect(plan?.executionMode).toBe("transaction");
    expect(
      plan?.operations.map((operation) => operation.expectedAffectedRows),
    ).toEqual([500, 500, 1]);
    expect(
      plan?.operations.map((operation) => operation.params?.length),
    ).toEqual([500, 500, 1]);
    for (const operation of plan?.operations ?? []) {
      expect(operation.sql).toMatch(
        /^DELETE FROM .+ WHERE (\S+) IN \(SELECT \1 FROM .+ WHERE \1 IN \(.+\) GROUP BY \1 HAVING COUNT\(\*\) = 1\)$/,
      );
    }
    expect(getMutationAtomicityRisk).toHaveBeenCalledWith(
      "main",
      "public",
      "fixture_rows",
    );
  });

  it("blocks risky multi-statement delete plans before execution", async () => {
    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({
          id: "conn-1",
          name: "Writable",
          readOnly: false,
        }),
        getDriver: () => ({
          ...fakeDriver,
          getMutationAtomicityRisk: async () => "non-transactional table",
        }),
      }),
      { getColumns: async () => compositePrimaryKeyColumns },
    );

    await expect(
      mutationService.prepareDeleteRowsPlan(
        "conn-1",
        "main",
        "public",
        "fixture_rows",
        [
          { tenant_id: 1, external_id: 1 },
          { tenant_id: 1, external_id: 2 },
        ],
      ),
    ).rejects.toThrow("non-transactional table");
  });

  it("rejects exact affected-row mismatches", () => {
    expect(() =>
      assertTransactionAffectedRows(
        { sql: "DELETE", expectedAffectedRows: 2 },
        1,
      ),
    ).toThrow(/affected 1 row.*expected 2/i);
  });

  it("names a skipping trigger when a checked change matches no row", () => {
    expect(() =>
      assertTransactionAffectedRows(
        { sql: "UPDATE", checkAffectedRows: true },
        0,
      ),
    ).toThrow(
      "Row not found — the row may have been modified or deleted by another user, or a trigger skipped the change",
    );
  });
});
