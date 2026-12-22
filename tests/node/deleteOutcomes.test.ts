import { DatabaseSync } from "node:sqlite";
import { ObjectId } from "mongodb";
import { DatabaseError } from "pg";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  DeleteExecutionError,
  getDeleteEvidence,
} from "../../src/extension/dbDrivers/deleteOutcomes";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { MutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { PostgresStatementRejectedAndRolledBackError } from "../../src/extension/dbDrivers/postgresStatementRejection";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import { createTimeoutAwareDriver } from "../../src/extension/dbDrivers/timeout";
import type {
  ColumnTypeMeta,
  DriverDeleteRowsRequest,
  IDBDriver,
} from "../../src/extension/dbDrivers/types";
import { TABLE_PROJECTION } from "../../src/extension/dbDrivers/types";
import { TableMutationPreviewController } from "../../src/extension/panels/tableMutationPreviewController";
import type { PreparedDeletePlan } from "../../src/extension/table/tableDataContracts";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import {
  elasticsearchIndexSettings,
  elasticsearchKeys,
} from "../support/elasticsearchIdentity";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockPostgresTableScope } from "../support/mockPostgresTableScope";
import { mockStandaloneMongoClient } from "../support/mockStandaloneMongoClient";
import { runGeneratedRead } from "../support/runGeneratedRead";

const engines = ["redis", "dynamodb", "elasticsearch", "mongodb"] as const;
type Engine = (typeof engines)[number];
const config = { id: "delete", name: "delete" };
const postgresIdColumn: ColumnTypeMeta = {
  name: "id",
  type: "integer",
  nativeType: "integer",
  category: "integer",
  nullable: false,
  isPrimaryKey: true,
  primaryKeyOrdinal: 1,
  isForeignKey: false,
  filterable: true,
  filterOperators: ["eq", "neq", "gt", "gte", "lt", "lte", "between", "in"],
  valueSemantics: "plain",
};
const timeoutSettings = () => ({
  connectionTimeoutMs: 1000,
  connectionTimeoutSeconds: 1,
  dbOperationTimeoutMs: 25,
  dbOperationTimeoutSeconds: 1,
});

function harness(engine: Engine, write: (index: number) => Promise<boolean>) {
  let index = 0;
  const call = vi.fn(async (..._args: unknown[]) => {
    const exists = await write(index++);
    switch (engine) {
      case "redis":
        return exists ? 1 : 0;
      case "dynamodb":
        if (!exists)
          throw Object.assign(new Error("missing"), {
            name: "ConditionalCheckFailedException",
          });
        return { Attributes: { id: { S: "old" } } };
      case "elasticsearch":
        return { result: exists ? "deleted" : "not_found" };
      case "mongodb":
        return { acknowledged: true, deletedCount: exists ? 1 : 0 };
    }
  });
  const driver =
    engine === "redis"
      ? new RedisDriver({ ...config, type: engine })
      : engine === "dynamodb"
        ? new DynamoDBDriver({ ...config, type: engine })
        : engine === "elasticsearch"
          ? new ElasticsearchDriver({ ...config, type: engine })
          : new MongoDBDriver({ ...config, type: engine });
  const client = {
    del: call,
    send: call,
    delete: call,
    deleteOne: call,
    withAbortSignal: vi.fn(() => client),
    indices: { getSettings: async () => elasticsearchIndexSettings("items") },
  };
  if (driver instanceof MongoDBDriver) {
    Object.assign(driver, {
      connected: true,
      client: mockStandaloneMongoClient({ deleteOne: call }),
    });
  } else {
    Object.assign(driver, {
      getDatabaseClient: async () => client,
      requireClient: () => client,
      getTableSchema: async () => ({ keys: ["id"] }),
      requireDb: () => ({ collection: () => client }),
    });
    if (driver instanceof ElasticsearchDriver)
      Object.assign(driver, { connected: true, client });
  }
  const identities = ["a", "b", "c"].map((id) =>
    engine === "redis"
      ? { key: id }
      : engine === "dynamodb"
        ? { id }
        : driver instanceof ElasticsearchDriver
          ? elasticsearchKeys(driver, id, "items")
          : { _id: id },
  );
  const request: DriverDeleteRowsRequest = {
    database: "db0",
    schema: "",
    table: "items",
    primaryKeyValuesList: identities,
  };
  return { driver, call, request, identities };
}

afterEach(() => vi.useRealTimers());

describe.each(engines)("B12 %s delete evidence", (engine) => {
  it("reports an already cancelled batch as skipped without sending writes", async () => {
    const { driver, request, call } = harness(engine, async () => true);
    const abort = new AbortController();
    abort.abort(new Error("cancel before delete"));
    const error = await driver
      .deleteRows(request, { signal: abort.signal, deadline: Infinity })
      .catch((error: unknown) => error);
    expect(getDeleteEvidence(error)?.affectedRows).toBe(0);
    expect(
      getDeleteEvidence(error)?.rowOutcomes?.map((row) => row.status),
    ).toEqual(["skipped", "skipped", "skipped"]);
    expect(call).not.toHaveBeenCalled();
  });

  it("identifies the missing row while retaining completed deletes", async () => {
    const { driver, request } = harness(engine, async (index) => index !== 1);
    const result = await driver.deleteRows(request);
    expect(result.affectedRows).toBe(2);
    expect(result.rowOutcomes?.map((row) => row.status)).toEqual([
      "deleted",
      "notfound",
      "deleted",
    ]);
    expect(result.rowOutcomes?.map((row) => row.primaryKeys)).toEqual(
      request.primaryKeyValuesList,
    );
  });

  it("retains the completed prefix on a network error and skips remaining requests", async () => {
    const { driver, request, call } = harness(engine, async (index) => {
      if (index === 1) throw new Error("connection lost after send");
      return true;
    });
    const error = await driver
      .deleteRows(request)
      .catch((error: unknown) => error);
    const result = getDeleteEvidence(error);
    expect(result?.affectedRows).toBe(1);
    expect(result?.rowOutcomes?.map((row) => row.status)).toEqual([
      "deleted",
      "unknown",
      "skipped",
    ]);
    expect(result?.rowOutcomes?.[1].message).toContain("connection lost");
    expect(call).toHaveBeenCalledTimes(2);
  });

  it("snapshots the completed prefix at timeout and fences writes after late settlement", async () => {
    vi.useFakeTimers();
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const {
      driver: raw,
      request,
      call,
    } = harness(engine, async (index) => {
      if (index === 1) await gate;
      return true;
    });
    const driver = createTimeoutAwareDriver(raw, timeoutSettings);
    const pending = driver.deleteRows(request).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(25);
    const error = await pending;
    expect(error).toMatchObject({ name: "DriverTimeoutError" });
    expect(getDeleteEvidence(error)?.affectedRows).toBe(1);
    expect(
      getDeleteEvidence(error)?.rowOutcomes?.map((row) => row.status),
    ).toEqual(["deleted", "unknown", "skipped"]);
    finish();
    await vi.advanceTimersByTimeAsync(0);
    expect(call).toHaveBeenCalledTimes(2);
    expect(getDeleteEvidence(error)?.affectedRows).toBe(1);
    expect(getDeleteEvidence(error)?.rowOutcomes?.[1].status).toBe("unknown");
  });

  it("honors caller cancellation between rows and reports unattempted rows as skipped", async () => {
    const abort = new AbortController();
    const { driver, request, call } = harness(engine, async () => {
      abort.abort(new Error("cancel delete"));
      return true;
    });
    const error = await driver
      .deleteRows(request, { signal: abort.signal, deadline: Infinity })
      .catch((error: unknown) => error);
    expect(getDeleteEvidence(error)?.affectedRows).toBe(1);
    expect(
      getDeleteEvidence(error)?.rowOutcomes?.map((row) => row.status),
    ).toEqual(["deleted", "skipped", "skipped"]);
    expect(call).toHaveBeenCalledOnce();
  });
});

function service(driver: Pick<IDBDriver, "deleteRows" | "runTransaction">) {
  return new TableMutationService(
    createFakeConnectionManager({
      getDriver: () => driver,
      getConnection: () => ({ ...config, type: "mongodb" }),
    }),
    { getColumns: async () => [] },
  );
}
function plan(
  identities: Record<string, unknown>[],
  mode: "driver" | "sql" = "driver",
): PreparedDeletePlan {
  return {
    connectionId: config.id,
    database: "db",
    schema: "",
    table: "items",
    mode,
    executionMode: mode === "driver" ? "sequential" : "transaction",
    primaryKeyValuesList: identities,
    rowIdentities: identities,
    verificationCriteriaList: identities,
    operations: [
      {
        sql: "DELETE FROM items WHERE id IN (?, ?, ?)",
        expectedAffectedRows: identities.length,
      },
    ],
    previewStatements: ["delete preview"],
  };
}

describe("B12 service and preview results", () => {
  it("keeps colliding-looking composite identities distinct and deduplicates only exact repeats", async () => {
    const keys = [
      { a: 'x|"b"=string:y', b: "z" },
      { a: "x", b: 'y|"b"=string:z' },
    ];
    const deleteRows = vi.fn<NonNullable<IDBDriver["deleteRows"]>>(
      async ({ primaryKeyValuesList }) => ({
        affectedRows: primaryKeyValuesList.length,
        rowOutcomes: primaryKeyValuesList.map((primaryKeys, rowIndex) => ({
          rowIndex,
          primaryKeys,
          success: true,
          status: "deleted" as const,
        })),
      }),
    );
    await service({
      deleteRows,
      runTransaction: vi.fn(),
    }).executePreparedDeletePlan(plan([...keys, keys[0]]));
    expect(deleteRows).toHaveBeenCalledExactlyOnceWith({
      database: "db",
      schema: "",
      table: "items",
      primaryKeyValuesList: keys,
    });
  });

  it("expands different delete outcomes to the correct composite identities and repeats", async () => {
    const keys = [
      { a: 'x|"b"=string:y', b: "z" },
      { a: "x", b: 'y|"b"=string:z' },
    ];
    const rowOutcomes = keys.map((primaryKeys, rowIndex) => ({
      rowIndex,
      primaryKeys,
      success: rowIndex === 0,
      status: rowIndex === 0 ? ("deleted" as const) : ("failed" as const),
    }));
    await expect(
      service({
        deleteRows: async () => ({ affectedRows: 1, rowOutcomes }),
        runTransaction: vi.fn(),
      }).executePreparedDeletePlan(plan([...keys, keys[0]])),
    ).rejects.toMatchObject({
      deleteResult: {
        affectedRows: 1,
        outcomeUnknown: false,
        rowOutcomes: [...rowOutcomes, { ...rowOutcomes[0], rowIndex: 2 }],
      },
    });
  });

  it.each([
    "dynamodb",
    "elasticsearch",
  ] as const)("reports a local %s identity validation failure after a completed delete", async (engine) => {
    const { driver, request, call } = harness(engine, async () => true);
    request.primaryKeyValuesList[1] = {};
    const error = await driver
      .deleteRows(request)
      .catch((error: unknown) => error);
    expect(getDeleteEvidence(error)?.affectedRows).toBe(1);
    expect(
      getDeleteEvidence(error)?.rowOutcomes?.map((row) => row.status),
    ).toEqual(["deleted", "failed", "skipped"]);
    expect(call).toHaveBeenCalledOnce();
  });

  it("reports all Redis deletes as unattempted when a key fails local validation", async () => {
    const { driver, request, call } = harness("redis", async () => true);
    request.primaryKeyValuesList[1] = {};
    const error = await driver
      .deleteRows(request)
      .catch((error: unknown) => error);
    expect(getDeleteEvidence(error)).toMatchObject({
      affectedRows: 0,
      outcomeUnknown: false,
      rowOutcomes: [
        { status: "skipped" },
        { status: "skipped" },
        { status: "skipped" },
      ],
    });
    expect(call).not.toHaveBeenCalled();
  });

  it("does not infer which rows were deleted from a legacy aggregate partial count", async () => {
    const prepared = plan([{ id: 1 }, { id: 2 }, { id: 3 }]);
    const error = await service({
      deleteRows: async () => ({ affectedRows: 1 }),
      runTransaction: vi.fn(),
    })
      .executePreparedDeletePlan(prepared)
      .catch((error: unknown) => error);
    expect(error).toMatchObject({
      deleteResult: {
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [
          { status: "unknown" },
          { status: "unknown" },
          { status: "unknown" },
        ],
      },
    });
  });

  it("does not infer per-row success from an exact aggregate count", async () => {
    const identities = [{ id: 1 }, { id: 2 }, { id: 3 }];
    const error = await service({
      deleteRows: async () => ({ affectedRows: identities.length }),
      runTransaction: vi.fn(),
    })
      .executePreparedDeletePlan(plan(identities))
      .catch((caught: unknown) => caught);

    expect(error).toMatchObject({
      deleteResult: {
        success: false,
        affectedRows: identities.length,
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: identities.map(() => ({ status: "unknown" })),
      },
    });
  });

  it("keeps duplicate IDs unknown when an aggregate delete races with reinsertion", async () => {
    const identities = [{ id: 1 }, { id: 1 }];
    const rows = ["selected row"];
    let signalFirstDelete!: () => void;
    let releaseSecondDelete!: () => void;
    const firstDelete = new Promise<void>((resolve) => {
      signalFirstDelete = resolve;
    });
    const reinsertionReady = new Promise<void>((resolve) => {
      releaseSecondDelete = resolve;
    });
    const deleteRows = vi.fn(async () => {
      let affectedRows = 0;
      if (rows.length > 0) {
        rows.shift();
        affectedRows++;
      }
      signalFirstDelete();
      await reinsertionReady;
      if (rows.length > 0) {
        rows.shift();
        affectedRows++;
      }
      return { affectedRows };
    });
    const pending = service({ deleteRows, runTransaction: vi.fn() })
      .executePreparedDeletePlan(plan(identities))
      .catch((caught: unknown) => caught);
    const concurrentReinsert = (async () => {
      await firstDelete;
      rows.push("concurrent reinsertion");
      releaseSecondDelete();
    })();
    await concurrentReinsert;
    const error = await pending;

    expect(deleteRows).toHaveBeenCalledOnce();
    expect(rows).toEqual([]);
    expect(error).toMatchObject({
      deleteResult: {
        success: false,
        affectedRows: identities.length,
        outcomeUnknown: true,
        rowOutcomes: [{ status: "unknown" }, { status: "unknown" }],
      },
    });
  });

  it("keeps the confirmed delete count through the service after a wrapper timeout", async () => {
    vi.useFakeTimers();
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const {
      driver: raw,
      identities,
      call,
    } = harness("mongodb", async (index) => {
      if (index === 1) await gate;
      return true;
    });
    const wrapped = createTimeoutAwareDriver(raw, timeoutSettings);
    const pending = service(wrapped)
      .executePreparedDeletePlan(plan(identities))
      .catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(25);
    const error = await pending;
    expect(error).toMatchObject({
      deleteResult: {
        affectedRows: 1,
        outcomeUnknown: true,
        changesPossible: true,
        rowOutcomes: [
          { status: "deleted" },
          { status: "unknown" },
          { status: "skipped" },
        ],
      },
    });
    expect(error).toHaveProperty(
      "message",
      expect.stringContaining("partially changed"),
    );
    finish();
    await vi.advanceTimersByTimeAsync(0);
    expect(call).toHaveBeenCalledTimes(2);
  });

  it("reports unacknowledged Mongo deletes as unknown rather than confirmed", async () => {
    const { driver, request, call } = harness("mongodb", async () => true);
    call.mockResolvedValue({ acknowledged: false, deletedCount: 1 });
    const error = await driver
      .deleteRows(request)
      .catch((error: unknown) => error);
    expect(getDeleteEvidence(error)?.affectedRows).toBe(0);
    expect(
      getDeleteEvidence(error)?.rowOutcomes?.map((row) => row.status),
    ).toEqual(["unknown", "skipped", "skipped"]);
    expect(call).toHaveBeenCalledOnce();
  });

  it("reports actual Mongo BSON matching without guessing string identities", async () => {
    const { driver, request, call } = harness(
      "mongodb",
      async (index) => index === 0,
    );
    const objectId = new ObjectId("507f1f77bcf86cd799439011");
    request.primaryKeyValuesList = [
      { _id: objectId },
      { _id: objectId.toHexString() },
    ];
    await driver.deleteRows(request);
    expect(call.mock.calls[0][0]).toEqual({ _id: { $eq: objectId } });
    expect(call.mock.calls[1][0]).toEqual({
      _id: { $eq: objectId.toHexString() },
    });
  });

  it("preserves original tagged row identities, count, and partial result through confirmation", async () => {
    const { driver, request } = harness(
      "mongodb",
      async (index) => index === 0,
    );
    const prepared = plan(request.primaryKeyValuesList);
    prepared.rowIdentities = request.primaryKeyValuesList.map((row) => ({
      _id: { $rapidbMongoId: { type: "string", value: row._id } },
    }));
    const svc = service(driver);
    const controller = new TableMutationPreviewController({
      connectionId: config.id,
      tableName: "items",
      connectionManager: createFakeConnectionManager({
        getQueryEditorPresentation: () => undefined,
      }),
      mutations: {
        executePreparedDeletePlan: svc.executePreparedDeletePlan.bind(svc),
        executePreparedInsertPlan: vi.fn(),
      },
      notifyWarning: vi.fn(),
    });
    const preview = controller.createDeleteRowsPreview("delete-1", prepared);
    const result = await controller.confirm(preview.previewToken, "delete-1");
    expect(result).toMatchObject({
      type: "deleteResult",
      payload: {
        operationId: "delete-1",
        success: false,
        affectedRows: 1,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [
          { status: "deleted", primaryKeys: prepared.rowIdentities[0] },
          { status: "notfound" },
          { status: "notfound" },
        ],
      },
    });
    expect(result?.payload.error).toContain("partially changed");
    expect(
      await controller.confirm(preview.previewToken, "delete-1"),
    ).toBeNull();
  });

  it("does not execute a second preview for an already executed operation ID", async () => {
    const execute = vi.fn(async () => undefined);
    const controller = new TableMutationPreviewController({
      connectionId: config.id,
      tableName: "items",
      connectionManager: createFakeConnectionManager({
        getQueryEditorPresentation: () => undefined,
      }),
      mutations: {
        executePreparedDeletePlan: execute,
        executePreparedInsertPlan: vi.fn(),
      },
      notifyWarning: vi.fn(),
    });
    const first = controller.createDeleteRowsPreview(
      "same-id",
      plan([{ id: 1 }]),
    );
    const duplicate = controller.createDeleteRowsPreview(
      "same-id",
      plan([{ id: 1 }]),
    );
    expect(await controller.confirm(first.previewToken, "wrong-id")).toBeNull();
    await controller.confirm(first.previewToken, "same-id");
    expect(
      await controller.confirm(duplicate.previewToken, "same-id"),
    ).toBeNull();
    expect(execute).toHaveBeenCalledOnce();
    const retry = controller.createDeleteRowsPreview(
      "new-id",
      plan([{ id: 1 }]),
    );
    expect(
      await controller.confirm(retry.previewToken, "new-id"),
    ).toMatchObject({ payload: { operationId: "new-id" } });
    expect(execute).toHaveBeenCalledTimes(2);
  });

  it.each([
    { survivors: [3], status: "deleted" },
    { survivors: [1, 3], status: "unknown" },
    { survivors: [2, 3], status: "unknown" },
  ])("verifies a SQL preview delete with one read of every deleted key (still present: $survivors)", async ({
    survivors,
    status,
  }) => {
    const identities = [{ id: 1 }, { id: 2 }];
    const driver = new PostgresDriver({
      id: config.id,
      name: config.name,
      type: "pg",
    });
    mockPostgresTableScope(driver);
    const runTransaction = vi
      .spyOn(driver, "runTransaction")
      .mockResolvedValue();
    const query = vi
      .spyOn(driver, "query")
      .mockImplementation(async (sql, params = []) => {
        const database = new DatabaseSync(":memory:");
        try {
          database.exec(
            `CREATE TABLE items (id INTEGER); INSERT INTO items VALUES ${survivors.map((id) => `(${id})`).join(", ")}`,
          );
          const rows = runGeneratedRead(
            database,
            sql.replace(driver.qualifiedTableName("db", "", "items"), "items"),
            params,
          );
          return {
            columns: [],
            rows,
            rowCount: rows.length,
            executionTimeMs: 0,
          };
        } finally {
          database.close();
        }
      });
    const manager = createFakeConnectionManager({
      getDriver: () => driver,
      getConnection: () => ({ ...config, type: "pg" }),
      getQueryEditorPresentation: () => undefined,
    });
    const tableMutationService = new TableMutationService(manager as never, {
      getColumns: async () => [postgresIdColumn],
    });
    const controller = new TableMutationPreviewController({
      connectionId: config.id,
      tableName: "items",
      connectionManager: manager as never,
      mutations: {
        executePreparedDeletePlan:
          tableMutationService.executePreparedDeletePlan.bind(
            tableMutationService,
          ),
        executePreparedInsertPlan: vi.fn(),
      },
      notifyWarning: vi.fn(),
    });
    const preview = controller.createDeleteRowsPreview(
      "confirmed-delete",
      plan(identities, "sql"),
    );

    expect(
      await controller.confirm(preview.previewToken, "confirmed-delete"),
    ).toMatchObject({
      type: "deleteResult",
      payload: {
        success: status === "deleted",
        ...(status === "deleted"
          ? { affectedRows: identities.length, outcomeUnknown: false }
          : {}),
        rowOutcomes: identities.map((primaryKeys, rowIndex) => ({
          rowIndex,
          primaryKeys,
          status,
        })),
      },
    });
    expect(runTransaction).toHaveBeenCalledOnce();
    expect(query).toHaveBeenCalledOnce();
    expect(query.mock.calls[0].slice(1)).toEqual([
      identities.map(({ id }) => id),
      { [TABLE_PROJECTION]: "number", database: "db" },
    ]);
  });

  it("preserves SQL expected-count guards and treats a transaction error as unknown", async () => {
    const runTransaction = vi.fn(async () => {
      throw new Error("commit response lost");
    });
    const prepared = plan([{ id: 1 }, { id: 2 }], "sql");
    const error = await service({ runTransaction })
      .executePreparedDeletePlan(prepared)
      .catch((error: unknown) => error);
    expect(error).toBeInstanceOf(DeleteExecutionError);
    expect(error).toMatchObject({
      deleteResult: {
        success: false,
        affectedRows: 0,
        changesPossible: true,
        outcomeUnknown: true,
        rowOutcomes: [{ status: "unknown" }, { status: "unknown" }],
      },
    });
    expect(runTransaction).toHaveBeenCalledWith(
      prepared.operations,
      undefined,
      {
        database: "db",
        mutationTargets: [expect.objectContaining({ event: "DELETE" })],
      },
    );
    expect(prepared.operations[0].expectedAffectedRows).toBe(2);
  });

  it.each([
    [
      new PostgresStatementRejectedAndRolledBackError(
        new DatabaseError('violates foreign key constraint "fk"', 0, "error"),
      ),
      "PostgreSQL rejected the statement and rolled back the transaction; no changes were made. ",
    ],
    [
      new MutationNotExecutedError("ORA-02292: integrity constraint violated"),
      "Transaction was not executed; no changes were made. ",
    ],
  ])("says no rows were deleted when the server rejected the delete (%#)", async (rejection, outcome) => {
    const prepared = plan([{ id: 1 }, { id: 2 }], "sql");
    const error = await service({
      deleteRows: vi.fn(),
      runTransaction: vi.fn(async () => {
        throw rejection;
      }),
    })
      .executePreparedDeletePlan(prepared)
      .catch((caught: unknown) => caught);
    expect(error).toMatchObject({
      deleteResult: {
        success: false,
        affectedRows: 0,
        changesPossible: false,
        outcomeUnknown: false,
        error: `${outcome}${rejection.message}`,
        rowOutcomes: [{ status: "skipped" }, { status: "skipped" }],
      },
    });
  });

  it.each([
    ["metadata", 2],
    ["verification", 2],
    ["verification", undefined],
  ] as const)("reports the checked database count after a committed delete and failed %s read (count: %s)", async (failedRead, count) => {
    const driver = new PostgresDriver({
      id: config.id,
      name: config.name,
      type: "pg",
    });
    mockPostgresTableScope(driver);
    const events: string[] = [];
    const runTransaction = vi
      .spyOn(driver, "runTransaction")
      .mockImplementation(async () => {
        events.push("committed");
      });
    const queuedRead = Object.assign(
      new Error("verification read was queued"),
      {
        code: "NOT_EXECUTED",
      },
    );
    const query = vi.spyOn(driver, "query").mockImplementation(async () => {
      events.push("verification");
      throw queuedRead;
    });
    const getColumns = vi.fn(async () => {
      events.push("metadata");
      if (failedRead === "metadata") {
        throw new Error("metadata read failed after commit");
      }
      return [postgresIdColumn];
    });
    const manager = createFakeConnectionManager({
      getDriver: () => driver,
      getConnection: () => ({ ...config, type: "pg" }),
    });
    const tableMutationService = new TableMutationService(manager as never, {
      getColumns,
    });
    const prepared = plan([{ id: 1 }, { id: 2 }], "sql");
    if (count === undefined) delete prepared.operations[0].expectedAffectedRows;
    const error = await tableMutationService
      .executePreparedDeletePlan(prepared)
      .catch((caught: unknown) => caught);

    expect(runTransaction).toHaveBeenCalledOnce();
    expect(getColumns).toHaveBeenCalledOnce();
    expect(query).toHaveBeenCalledTimes(failedRead === "verification" ? 1 : 0);
    expect(events).toEqual(
      failedRead === "verification"
        ? ["committed", "metadata", "verification"]
        : ["committed", "metadata"],
    );
    expect(error).toBeInstanceOf(DeleteExecutionError);
    expect(error).toMatchObject({
      deleteResult: {
        success: false,
        affectedRows: count ?? 0,
        changesPossible: true,
        outcomeUnknown: false,
        rowOutcomes: [{ status: "unknown" }, { status: "unknown" }],
      },
    });
    expect((error as DeleteExecutionError).deleteResult.error).toContain(
      count === undefined
        ? "Delete committed, but verification failed: affected row count is unknown"
        : `Delete committed, but verification failed: the database reported ${count} row(s) affected by DELETE`,
    );
    expect((error as DeleteExecutionError).deleteResult.error).toContain(
      failedRead === "verification"
        ? queuedRead.message
        : "metadata read failed after commit",
    );
    expect((error as DeleteExecutionError).deleteResult.error).not.toMatch(
      /late write|in-flight write/i,
    );
    expect(
      (error as DeleteExecutionError).deleteResult.rowOutcomes.map(
        (row) => row.status,
      ),
    ).not.toContain("skipped");
  });
});
