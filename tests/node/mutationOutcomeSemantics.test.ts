import { createServer as createHttpServer } from "node:http";
import {
  type AddressInfo,
  createServer as createTcpServer,
  type Socket,
} from "node:net";
import mssql from "mssql";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManager";
import { DatabaseError } from "../../src/extension/dbDrivers/clients/pg";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import {
  isMutationNotExecutedError,
  MutationNotExecutedError,
} from "../../src/extension/dbDrivers/mutationExecutionState";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { isQueryNotSent } from "../../src/extension/dbDrivers/queryErrorOutcome";
import { markQueryNotSent } from "../../src/extension/dbDrivers/queryOutcomeMarks";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";
import { TransactionVerificationError } from "../../src/extension/dbDrivers/transactionVerification";
import { TableMutationPreviewController } from "../../src/extension/panels/tableMutationPreviewController";
import type { PreparedInsertPlan } from "../../src/extension/table/tableDataContracts";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { classifyConnectionLoss } from "../../src/extension/utils/connectionLoss";
import { elasticsearchKeys } from "../support/elasticsearchIdentity";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";

const config = { id: "insert-outcome", name: "insert-outcome" };

async function confirmSingleDriverInsert(
  error: Error,
  type: "mongodb" | "pg" = "mongodb",
) {
  const insertedRows: Record<string, unknown>[] = [];
  const insertRow = vi.fn(async () => {
    if (
      !isMutationNotExecutedError(error) &&
      !(
        type === "pg" &&
        error instanceof DatabaseError &&
        (error as Error & { code?: string }).code === "23502"
      )
    ) {
      insertedRows.push({ name: "new row" });
    }
    throw error;
  });
  const driver = { insertRow };
  const connectionManager = createFakeConnectionManager({
    getConnection: () => ({ ...config, type, readOnly: false }),
    getDriver: () => driver,
    getQueryEditorPresentation: () => undefined,
  });
  const mutations = new TableMutationService(connectionManager as never, {
    getColumns: async () => [],
  });
  const controller = new TableMutationPreviewController({
    connectionId: config.id,
    tableName: "items",
    connectionManager: connectionManager as never,
    mutations,
    notifyWarning: vi.fn(),
  });
  const insert: PreparedInsertPlan = {
    connectionId: config.id,
    database: "db",
    schema: "",
    table: "items",
    mode: "driver",
    values: { name: "new row" },
    operation: { sql: "INSERT INTO items", params: [] },
    previewStatements: ["INSERT INTO items"],
    verificationCriteria: null,
  };
  const preview = controller.createApplyChangesPreview("insert-one", {
    apply: null,
    applyResultWhenEmpty: null,
    inserts: [insert],
  });

  return {
    controller,
    insert,
    insertRow,
    insertedRows,
    result: await controller.confirm(preview.previewToken, "insert-one"),
  };
}

async function confirmSingleVerifiedInsert(options: {
  atomicityRisk: string | null;
  transactionError?: Error;
  standalone?: boolean;
}) {
  const driver = {
    getMutationAtomicityRisk: vi.fn().mockResolvedValue(options.atomicityRisk),
    runTransaction: vi.fn(async () => {
      if (options.transactionError) throw options.transactionError;
    }),
  };
  const connectionManager = createFakeConnectionManager({
    getConnection: () => ({ ...config, type: "postgres", readOnly: false }),
    getDriver: () => driver,
    getQueryEditorPresentation: () => undefined,
  });
  const mutations = new TableMutationService(connectionManager as never, {
    getColumns: async () => [],
  });
  const controller = new TableMutationPreviewController({
    connectionId: config.id,
    tableName: "items",
    connectionManager: connectionManager as never,
    mutations,
    notifyWarning: vi.fn(),
  });
  const insert: PreparedInsertPlan = {
    connectionId: config.id,
    database: "db",
    schema: "public",
    table: "items",
    mode: "sql",
    values: { name: "new row" },
    operation: { sql: "INSERT INTO items", params: [] },
    previewStatements: ["INSERT INTO items"],
    verificationCriteria: { name: "new row" },
    verification: {
      rowIndex: 0,
      mutation: "insert",
      sql: "SELECT name FROM items",
      params: [],
      values: [],
    },
  };
  const preview = options.standalone
    ? controller.createInsertPreview("insert-verified", insert)
    : controller.createApplyChangesPreview("insert-verified", {
        apply: null,
        applyResultWhenEmpty: null,
        inserts: [insert],
      });

  return {
    driver,
    result: await controller.confirm(preview.previewToken, "insert-verified"),
  };
}

describe("mutation outcome semantics", () => {
  it.each([
    [false, false],
    [true, false],
    [false, true],
    [true, true],
  ])("treats verification rollback confirmation %s explicitly for standalone=%s insert previews", async (confirmed, standalone) => {
    const error = new TransactionVerificationError({
      rowIndex: 0,
      mutation: "insert",
      columns: [],
      message: "read failed",
    });
    error.rollbackConfirmed = confirmed;
    const { result } = await confirmSingleVerifiedInsert({
      atomicityRisk: null,
      transactionError: error,
      standalone,
    });
    expect(result?.payload).toMatchObject({
      success: false,
      changesPossible: !confirmed,
      outcomeUnknown: !confirmed,
    });
  });
  it("does not replay an unknown INSERT with a fresh preview token or after clear", async () => {
    const { controller, insert, insertRow, result } =
      await confirmSingleDriverInsert(new Error("Acknowledgement lost"));
    expect(result?.payload).toMatchObject({ outcomeUnknown: true });
    controller.clear();
    const retry = controller.createApplyChangesPreview("insert-one", {
      apply: null,
      applyResultWhenEmpty: null,
      inserts: [insert],
    });
    expect(
      await controller.confirm(retry.previewToken, "insert-one"),
    ).toBeNull();
    const standalone = controller.createInsertPreview("insert-one", insert);
    expect(
      await controller.confirm(standalone.previewToken, "insert-one"),
    ).toBeNull();
    expect(insertRow).toHaveBeenCalledOnce();
  });

  it("reports PostgreSQL SQLSTATE rejections as definite insert failures", async () => {
    const error = new DatabaseError(
      'null value in column "id" violates not-null constraint',
      0,
      "error",
    );
    error.code = "23502";
    const { result, insertedRows } = await confirmSingleDriverInsert(
      error,
      "pg",
    );

    expect(result?.payload).toMatchObject({
      success: false,
      changesPossible: false,
      outcomeUnknown: false,
    });
    expect(result?.payload.error).toContain("violates not-null constraint");
    expect(result?.payload.error).not.toContain("outcome is unknown");
    expect(insertedRows).toEqual([]);
  });

  it("reports a DynamoDB conditional duplicate as a definite insert failure", async () => {
    const error = new MutationNotExecutedError(
      "Insert rejected because an item with the same primary key already exists. No item was written.",
      Object.assign(new Error("The conditional request failed"), {
        name: "ConditionalCheckFailedException",
      }),
    );
    const { result, insertedRows } = await confirmSingleDriverInsert(error);

    expect(result?.payload).toMatchObject({
      success: false,
      changesPossible: false,
      outcomeUnknown: false,
    });
    expect(result?.payload.error).toContain("same primary key already exists");
    expect(result?.payload.error).not.toContain("outcome is unknown");
    expect(insertedRows).toEqual([]);
  });

  it("reports standalone PostgreSQL SQLSTATE rejections as definite insert failures", async () => {
    const error = new DatabaseError(
      'null value in column "id" violates not-null constraint',
      0,
      "error",
    );
    error.code = "23502";
    const controller = new TableMutationPreviewController({
      connectionId: config.id,
      tableName: "items",
      connectionManager: createFakeConnectionManager({
        getConnection: () => ({ ...config, type: "pg", readOnly: false }),
        getQueryEditorPresentation: () => undefined,
      }),
      mutations: {
        executePreparedInsertPlan: vi.fn().mockRejectedValue(error),
        executePreparedDeletePlan: vi.fn(),
      },
      notifyWarning: vi.fn(),
    });
    const insert: PreparedInsertPlan = {
      connectionId: config.id,
      database: "db",
      schema: "public",
      table: "items",
      mode: "sql",
      values: { id: null },
      operation: { sql: "INSERT INTO items (id) VALUES (NULL)", params: [] },
      previewStatements: ["INSERT INTO items (id) VALUES (NULL)"],
      verificationCriteria: null,
    };
    const preview = controller.createInsertPreview("standalone-pg", insert);
    const result = await controller.confirm(
      preview.previewToken,
      "standalone-pg",
    );

    expect(result?.payload).toMatchObject({
      success: false,
      changesPossible: false,
      outcomeUnknown: false,
    });
    expect(result?.payload.error).not.toContain("outcome is unknown");
  });

  it("keeps PostgreSQL connection failures outcome-unknown", async () => {
    const error = new DatabaseError("connection lost", 0, "error");
    error.code = "08006";
    const { result } = await confirmSingleDriverInsert(error, "pg");

    expect(result?.payload).toMatchObject({
      success: false,
      changesPossible: true,
      outcomeUnknown: true,
    });
  });

  it("keeps PostgreSQL socket EPIPE errors outcome-unknown", async () => {
    const error = Object.assign(new Error("socket write failed"), {
      code: "EPIPE",
    });
    const { result, insertedRows } = await confirmSingleDriverInsert(
      error,
      "pg",
    );

    expect(result?.payload).toMatchObject({
      success: false,
      changesPossible: true,
      outcomeUnknown: true,
    });
    expect(insertedRows).toEqual([{ name: "new row" }]);
  });

  it("consumes standalone insert operation IDs before execution and reports uncertainty", async () => {
    let rejectInsert!: (error: Error) => void;
    const executePreparedInsertPlan = vi.fn(
      () =>
        new Promise<undefined>((_resolve, reject) => {
          rejectInsert = reject;
        }),
    );
    const controller = new TableMutationPreviewController({
      connectionId: config.id,
      tableName: "items",
      connectionManager: createFakeConnectionManager({
        getQueryEditorPresentation: () => undefined,
      }),
      mutations: {
        executePreparedInsertPlan,
        executePreparedDeletePlan: vi.fn(),
      },
      notifyWarning: vi.fn(),
    });
    const insert: PreparedInsertPlan = {
      connectionId: config.id,
      database: "db",
      schema: "",
      table: "items",
      mode: "driver",
      values: {},
      operation: { sql: "INSERT", params: [] },
      previewStatements: ["INSERT"],
      verificationCriteria: null,
    };
    const first = controller.createInsertPreview("standalone", insert);
    const second = controller.createInsertPreview("standalone", insert);
    const running = controller.confirm(first.previewToken, "standalone");
    expect(
      await controller.confirm(second.previewToken, "standalone"),
    ).toBeNull();
    rejectInsert(new Error("Lost acknowledgement"));
    expect(await running).toMatchObject({
      type: "insertResult",
      payload: {
        success: false,
        changesPossible: true,
        outcomeUnknown: true,
        error: expect.stringContaining("do not repeat"),
      },
    });
    expect(executePreparedInsertPlan).toHaveBeenCalledOnce();
  });

  it.each([
    "driver",
    "sql",
  ] as const)("does not reconcile a %s insert rejected before any execution", async (mode) => {
    for (const reason of [
      "readonly",
      "disconnected",
      "blocked",
      "missing",
    ] as const) {
      let rejected = false;
      const driver = {
        insertRow: vi.fn(),
        query: vi.fn(),
        runTransaction: vi.fn(),
      };
      const connectionManager = createFakeConnectionManager({
        getConnection: () =>
          rejected && reason === "missing"
            ? undefined
            : {
                ...config,
                type: "mongodb",
                readOnly: rejected && reason === "readonly",
              },
        getDriver: () =>
          rejected && reason === "disconnected" ? undefined : driver,
        getAutomaticReconnectBlockReason: () =>
          rejected && reason === "blocked" ? "Reconnect is blocked" : undefined,
        getQueryEditorPresentation: () => undefined,
      });
      const service = new TableMutationService(connectionManager as never, {
        getColumns: async () => [],
      });
      const controller = new TableMutationPreviewController({
        connectionId: config.id,
        tableName: "items",
        connectionManager: connectionManager as never,
        mutations: service,
        notifyWarning: vi.fn(),
      });
      const insert: PreparedInsertPlan = {
        connectionId: config.id,
        database: "db",
        schema: "",
        table: "items",
        mode,
        values: { name: "new row" },
        operation: { sql: "INSERT INTO items", params: [] },
        previewStatements: ["INSERT INTO items"],
        verificationCriteria: null,
      };
      const preview = controller.createApplyChangesPreview("preflight", {
        apply: null,
        applyResultWhenEmpty: null,
        inserts: [insert],
      });
      rejected = true;
      expect(
        await controller.confirm(preview.previewToken, "preflight"),
      ).toMatchObject({
        type: "applyResult",
        payload: {
          success: false,
          changesPossible: false,
          outcomeUnknown: false,
        },
      });
      expect(driver.insertRow).not.toHaveBeenCalled();
      expect(driver.query).not.toHaveBeenCalled();
      expect(driver.runTransaction).not.toHaveBeenCalled();
    }
  });

  it("reconciles a single driver insert after its write acknowledgement is lost", async () => {
    const { result, insertRow, insertedRows } = await confirmSingleDriverInsert(
      new Error("connection lost after write"),
    );

    expect(insertRow).toHaveBeenCalledOnce();
    expect(insertedRows).toEqual([{ name: "new row" }]);
    expect(result).toMatchObject({
      type: "applyResult",
      payload: {
        success: false,
        changesPossible: true,
        outcomeUnknown: true,
      },
    });
    expect(result?.payload).not.toHaveProperty("insertApplied");
  });

  it("does not reconcile a single driver insert proven not executed", async () => {
    const notExecuted = Object.assign(new Error("insert remained queued"), {
      code: "NOT_EXECUTED",
    });
    const { result, insertRow, insertedRows } =
      await confirmSingleDriverInsert(notExecuted);

    expect(insertRow).toHaveBeenCalledOnce();
    expect(insertedRows).toEqual([]);
    expect(result).toMatchObject({
      type: "applyResult",
      payload: {
        success: false,
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
    expect(result?.payload).not.toHaveProperty("insertApplied");
  });

  it("does not reconcile a single verified insert rejected by unsafe-target preflight", async () => {
    const { driver, result } = await confirmSingleVerifiedInsert({
      atomicityRisk: "Table items does not support transactional rollback.",
    });

    expect(driver.getMutationAtomicityRisk).toHaveBeenCalledOnce();
    expect(driver.runTransaction).not.toHaveBeenCalled();
    expect(result).toMatchObject({
      type: "applyResult",
      payload: {
        success: false,
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
    expect(result?.payload).not.toHaveProperty("insertApplied");
  });

  it("does not reconcile a single verified insert rolled back after verification failure", async () => {
    const verificationError = new TransactionVerificationError({
      rowIndex: 0,
      mutation: "insert",
      columns: ["name"],
      message: "Persisted value did not match.",
    });
    verificationError.rollbackConfirmed = true;
    const { driver, result } = await confirmSingleVerifiedInsert({
      atomicityRisk: null,
      transactionError: verificationError,
    });

    expect(driver.getMutationAtomicityRisk).toHaveBeenCalledOnce();
    expect(driver.runTransaction).toHaveBeenCalledOnce();
    expect(result).toMatchObject({
      type: "applyResult",
      payload: {
        success: false,
        changesPossible: false,
        outcomeUnknown: false,
      },
    });
    expect(result?.payload).not.toHaveProperty("insertApplied");
  });
});

describe("a write whose session is lost", () => {
  const lost = () =>
    // What Node reports for a host with several addresses: no text of its own.
    new AggregateError([
      Object.assign(new Error("connect ECONNREFUSED ::1:9"), {
        code: "ECONNREFUSED",
      }),
    ]);
  const write = [{ sql: "UPDATE t SET a = 1" }];
  /** A session that fails at `failing`, and at everything after it. */
  function session(failing: RegExp) {
    let dead = false;
    const sent: string[] = [];
    const send = async (sql: string | { sql: string }) => {
      const text = typeof sql === "string" ? sql : sql.sql;
      sent.push(text);
      dead ||= failing.test(text);
      if (dead) throw lost();
      return Object.assign([{ affectedRows: 1, warningStatus: 0 }, []], {
        rows: [],
        rowCount: 1,
        rowsAffected: 1,
      });
    };
    return { sent, send };
  }
  type Drivers = Record<
    "pg" | "mysql" | "mssql" | "oracle",
    (send: ReturnType<typeof session>["send"] | undefined) => {
      runTransaction(operations: typeof write): Promise<void>;
    }
  >;
  const drivers: Drivers = {
    pg: (send) => {
      const driver = new PostgresDriver({ id: "l", name: "l", type: "pg" });
      const client = { query: send, release() {}, on() {}, off() {} };
      const connect = async () => {
        if (!send) throw lost();
        return client;
      };
      Reflect.set(driver, "pool", { connect, totalCount: 0, idleCount: 1 });
      return driver;
    },
    mysql: (send) => {
      const driver = new MySQLDriver({ id: "l", name: "l", type: "mysql" });
      const connection = {
        connection: {},
        query: send,
        beginTransaction: () => send?.("BEGIN"),
        commit: () => send?.("COMMIT"),
        destroy() {},
        release() {},
      };
      const getConnection = async () => {
        if (!send) throw lost();
        return connection;
      };
      Reflect.set(driver, "pool", { getConnection });
      return driver;
    },
    mssql: (send) => {
      const driver = new MSSQLDriver({ id: "l", name: "l", type: "mssql" });
      Reflect.set(driver, "pool", { connected: true });
      const { prototype } = mssql.Transaction;
      vi.spyOn(prototype, "begin").mockImplementation((async () => {
        if (!send) throw lost();
        await send("BEGIN");
      }) as never);
      vi.spyOn(prototype, "rollback").mockImplementation((async () =>
        send?.("ROLLBACK")) as never);
      vi.spyOn(prototype, "request").mockReturnValue({
        query: send,
        cancel() {},
        on() {},
        input() {},
      } as never);
      return driver;
    },
    oracle: (send) => {
      const driver = new OracleDriver({ id: "l", name: "l", type: "oracle" });
      const connection = {
        execute: (sql: string) =>
          send?.(sql.startsWith("UPDATE") ? sql : "BEGIN"),
        rollback: () => send?.("ROLLBACK"),
        close: async () => undefined,
      };
      const getConnection = async () => {
        if (!send) throw lost();
        return connection;
      };
      const pool = { getConnection, connectionsOpen: 1, connectionsInUse: 0 };
      Reflect.set(driver, "pool", pool);
      return driver;
    },
  };

  it.each(
    Object.keys(drivers) as (keyof Drivers)[],
  )("is not executed on %s until the write itself was sent", async (engine) => {
    const failure = async (send?: ReturnType<typeof session>["send"]) => {
      try {
        await drivers[engine](send).runTransaction(write);
      } catch (error) {
        return error;
      }
      throw new Error("Expected a failure");
    };

    const refused = await failure();
    expect(isMutationNotExecutedError(refused)).toBe(true);
    expect(refused).toMatchObject({ message: "connect ECONNREFUSED ::1:9" });
    expect(classifyConnectionLoss(refused)).toMatchObject({ confirmed: true });

    const beforeWrite = session(/^BEGIN/);
    expect(isMutationNotExecutedError(await failure(beforeWrite.send))).toBe(
      true,
    );
    expect(beforeWrite.sent).not.toContain(write[0].sql);

    const atWrite = session(/^UPDATE/);
    expect(isMutationNotExecutedError(await failure(atWrite.send))).toBe(false);
  });

  it("is not executed on mssql when a value cannot be bound, even if the rollback fails", async () => {
    const { sent, send } = session(/^ROLLBACK/);
    const driver = drivers.mssql(send);
    const unbound = [{ sql: "UPDATE t SET a = ?", params: [1, 2] }];
    await expect(driver.runTransaction(unbound)).rejects.toSatisfy(
      isMutationNotExecutedError,
    );
    expect(sent).toEqual(["BEGIN", "ROLLBACK"]);
  });

  it("reports an insert that was never sent as not executed", async () => {
    const error = markQueryNotSent(new Error("connect ECONNREFUSED"));
    const driver = { query: vi.fn().mockRejectedValue(error) };
    const mutations = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({ ...config, type: "mssql", readOnly: false }),
        getDriver: () => driver,
      }) as never,
      { getColumns: async () => [] },
    );
    const insert = mutations.executePreparedInsertPlan({
      connectionId: config.id,
      database: "db",
      schema: "",
      table: "items",
      operation: { sql: "INSERT INTO items", params: [] },
      previewStatements: [],
      verificationCriteria: null,
    });
    await expect(insert).rejects.toSatisfy(isMutationNotExecutedError);
    await expect(insert).rejects.toThrow("connect ECONNREFUSED");
  });
});

describe("writes that succeeded with a warning", () => {
  it.each([
    "insert",
    "delete",
    "apply",
  ] as const)("shows the driver's warning and keeps the %s successful", async (kind) => {
    const warning = "The table may show old values for a while.";
    const written = async () => ({
      affectedRows: 1,
      rowOutcomes: [{ rowIndex: 0, status: "deleted" }],
      warning,
    });
    const connectionManager = createFakeConnectionManager({
      getConnection: () => ({
        ...config,
        type: "elasticsearch",
        readOnly: false,
      }),
      getDriver: () => ({
        insertRow: written,
        deleteRows: written,
        updateRows: written,
      }),
      getQueryEditorPresentation: () => undefined,
    });
    const notifyWarning = vi.fn();
    const controller = new TableMutationPreviewController({
      connectionId: config.id,
      tableName: "items",
      connectionManager: connectionManager as never,
      mutations: new TableMutationService(connectionManager as never, {
        getColumns: async () => [],
      }),
      notifyWarning,
    });
    const plan = {
      connectionId: config.id,
      database: "",
      schema: "",
      table: "items",
      mode: "driver",
      operations: [],
      previewStatements: [],
      primaryKeyValuesList: [{ _id: "1" }],
      verificationCriteriaList: [{ _id: "1" }],
      updates: [{ primaryKeys: { _id: "1" }, changes: { a: 1 } }],
      skippedRows: [],
    } as never;
    const preview =
      kind === "insert"
        ? controller.createInsertPreview(kind, plan)
        : kind === "delete"
          ? controller.createDeleteRowsPreview(kind, plan)
          : controller.createApplyChangesPreview(kind, {
              apply: plan,
              applyResultWhenEmpty: null,
              inserts: [],
            });
    const result = await controller.confirm(preview.previewToken, kind);
    expect(result?.payload.success).toBe(true);
    expect(notifyWarning).toHaveBeenCalledExactlyOnceWith(warning);
  });
});

describe("writes whose connection could not be opened", () => {
  const item = { id: "1" };
  const cleanups: (() => unknown)[] = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  async function startServer(type: "elasticsearch" | "dynamodb" | "redis") {
    let cut = false;
    const sockets = new Set<Socket>();
    const server =
      type === "redis"
        ? createTcpServer((socket) => {
            socket.on("data", (data) => {
              const commands = data.toString().match(/^\*\d+\r$/gm) ?? [];
              if (/\r\n(?:SET|DEL)\r\n/.test(data.toString())) socket.destroy();
              else socket.write("+OK\r\n".repeat(commands.length));
            });
          })
        : createHttpServer((_request, response) => {
            response.setHeader("x-elastic-product", "Elasticsearch");
            response.setHeader("content-type", "application/json");
            response.end('{"TableNames":[]}');
          });
    server.prependListener("connection", (socket: Socket) => {
      sockets.add(socket);
      socket.on("error", () => undefined);
      if (cut) socket.destroy();
    });
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );
    const dropAll = () => {
      for (const socket of sockets) socket.destroy();
    };
    const stop = async () => {
      if (server.listening)
        await new Promise((resolve) => {
          server.close(resolve);
          dropAll();
        });
    };
    cleanups.push(stop);
    return {
      port: (server.address() as AddressInfo).port,
      stop,
      /** Like a tunnel whose far end is gone: the connect succeeds, then the socket closes. */
      cut: () => {
        cut = true;
        dropAll();
      },
    };
  }

  async function connectDriver(type: "elasticsearch" | "dynamodb" | "redis") {
    const server = await startServer(type);
    const base = { id: type, name: type, type };
    const driver =
      type === "elasticsearch"
        ? new ElasticsearchDriver({
            ...base,
            host: "localhost",
            port: server.port,
          } as ConnectionConfig)
        : type === "dynamodb"
          ? new DynamoDBDriver({
              ...base,
              endpoint: `http://localhost:${server.port}`,
              awsRegion: "local",
              awsCredentialSource: "static",
              awsAccessKeyId: "a",
              awsSecretAccessKey: "b",
            } as ConnectionConfig)
          : new RedisDriver({
              ...base,
              host: "127.0.0.1",
              port: server.port,
            } as ConnectionConfig);
    await driver.connect();
    cleanups.push(() => driver.disconnect());
    if (driver instanceof ElasticsearchDriver) {
      // Reads made before the write would fail first and hide the write.
      const checks = driver as unknown as Record<string, () => Promise<void>>;
      vi.spyOn(checks, "checkMutationSource").mockResolvedValue();
      vi.spyOn(checks, "checkInsertTarget").mockResolvedValue();
      vi.spyOn(checks, "checkMutationIndexGeneration").mockResolvedValue();
    }
    if (driver instanceof DynamoDBDriver)
      vi.spyOn(
        driver as unknown as { getTableSchema(): Promise<unknown> },
        "getTableSchema",
      ).mockResolvedValue({ keys: ["id"] });
    return { driver, server };
  }

  const target = { database: "", schema: "", table: "t" };
  const outcomes = async (
    driver: ElasticsearchDriver | DynamoDBDriver,
    statement: string,
  ) => {
    const failure = (operation: Promise<unknown>) =>
      operation.then(
        () => undefined,
        (error: unknown) => error,
      );
    const keys =
      driver instanceof ElasticsearchDriver
        ? elasticsearchKeys(driver, "1", "t")
        : item;
    const values =
      driver instanceof ElasticsearchDriver ? { _source: "{}" } : item;
    const changes =
      driver instanceof ElasticsearchDriver ? { _source: "{}" } : { a: "2" };
    return {
      insert: await failure(driver.insertRow({ ...target, values })),
      update: await failure(
        driver.updateRows({
          ...target,
          updates: [{ primaryKeys: keys, changes }],
        }),
      ),
      remove: await failure(
        driver.deleteRows({ ...target, primaryKeyValuesList: [keys, keys] }),
      ),
      query: await failure(
        driver.query(statement, undefined, { nativeWriteIntent: true }),
      ),
    };
  };
  const statements = {
    elasticsearch: 'PUT /t/_doc/1\n{"a":1}',
    dynamodb: '{"TableName":"t","Item":{"id":{"S":"1"}}}',
  };

  it.each([
    "elasticsearch",
    "dynamodb",
  ] as const)("reports %s writes as not sent only when the connection was refused", async (type) => {
    const { driver, server } = await connectDriver(type);
    const nosql = driver as ElasticsearchDriver | DynamoDBDriver;

    server.cut();
    const cut = await outcomes(nosql, statements[type]);
    expect(isMutationNotExecutedError(cut.insert)).toBe(false);
    expect(cut.update).toMatchObject({
      result: { updateRowOutcomes: [{ status: "unknown" }] },
    });
    expect(cut.remove).toMatchObject({
      deleteResult: { rowOutcomes: [{ status: "unknown" }, {}] },
    });
    expect(isQueryNotSent(cut.query)).toBe(false);

    await server.stop();
    const refused = await outcomes(nosql, statements[type]);
    expect(refused.insert).toMatchObject({
      executionState: "not-executed",
      message: expect.stringMatching(/not sent.*connect ECONNREFUSED/),
    });
    expect(refused.update).toMatchObject({
      result: { updateRowOutcomes: [{ status: "not_applied" }] },
    });
    expect(refused.remove).toMatchObject({
      deleteResult: {
        rowOutcomes: [{ status: "failed" }, { status: "skipped" }],
      },
    });
    expect(isQueryNotSent(refused.query)).toBe(true);
    for (const error of [refused.insert, refused.update, refused.query])
      expect(classifyConnectionLoss(error)).toMatchObject({ confirmed: true });

    if (driver instanceof ElasticsearchDriver) {
      vi.restoreAllMocks();
      const { update, remove } = await outcomes(
        driver,
        statements.elasticsearch,
      );
      for (const error of [update, remove])
        expect(String(error)).toMatch(/not sent.*connect ECONNREFUSED/);
    }
  });

  it("reports Redis writes as not sent only while its connection is down", async () => {
    const { driver, server } = await connectDriver("redis");
    const redis = driver as RedisDriver;
    const insert = (database = "") =>
      redis
        .insertRow({ ...target, database, values: { key: "k", value: "v" } })
        .catch((error: unknown) => error);
    const remove = () =>
      redis
        .deleteRows({ ...target, primaryKeyValuesList: [{ key: "k" }] })
        .catch((error: unknown) => error);

    // The server takes the command and closes the connection without a reply.
    const lost = await insert();
    expect(lost).toBeInstanceOf(Error);
    expect(isMutationNotExecutedError(lost)).toBe(false);

    await server.stop();
    // No connection to this database yet.
    expect(await insert("db1")).toMatchObject({
      executionState: "not-executed",
      message: expect.stringMatching(/not sent.*ECONNREFUSED/),
    });
    // Queued on the connection that is being reopened, until the driver gives up.
    await vi.waitFor(() => expect(redis.isConnected()).toBe(false));
    const queued = [insert(), remove()];
    await new Promise((resolve) => setImmediate(resolve));
    await redis.disconnect();
    const [inserted, removed] = await Promise.all(queued);
    expect(inserted).toMatchObject({ executionState: "not-executed" });
    expect(removed).toMatchObject({
      deleteResult: { rowOutcomes: [{ status: "failed" }] },
    });
  });
});
