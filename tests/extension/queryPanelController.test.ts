import { DatabaseError } from "pg";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
  DriverCapabilities,
  QueryResult,
} from "../../src/extension/dbDrivers/types";
import type { QueryPanelCachedResult } from "../../src/extension/panels/queryPanelController";
import { createSqlReadOnlyQueryGuard } from "../../src/extension/utils/readOnlyGuards";
import type { ConnectionType } from "../../src/shared/connectionTypes";
import type {
  QueryRunIdentity,
  QueryRunStatus,
} from "../../src/shared/webviewContracts";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import {
  MONGO_ERROR_URI,
  mongoCredentialError,
} from "../support/mongoCredentialError";

describe("QueryPanelController", () => {
  let showWarningMessage: ReturnType<typeof vi.fn>;
  let exportQueryResultsAsCsv: ReturnType<typeof vi.fn>;
  let exportQueryResultsAsJson: ReturnType<typeof vi.fn>;
  let formatQueryResult: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    vi.resetModules();

    showWarningMessage = vi.fn();
    exportQueryResultsAsCsv = vi.fn(async () => undefined);
    exportQueryResultsAsJson = vi.fn(async () => undefined);
    formatQueryResult = vi.fn(
      (result: {
        columns: string[];
        rows: Record<string, unknown>[];
        columnMeta?: unknown[];
        rowCount?: number;
        executionTimeMs?: number;
      }) => ({
        columns: result.columns,
        columnMeta: result.columnMeta ?? [],
        rows: result.rows,
        rowCount: result.rowCount ?? result.rows.length,
        executionTimeMs: result.executionTimeMs ?? 0,
      }),
    );

    vi.doMock("vscode", () => ({
      window: {
        showWarningMessage,
      },
      env: {
        clipboard: {
          readText: vi.fn(async () => ""),
        },
      },
    }));

    vi.doMock("../../src/extension/utils/exportService", () => ({
      exportQueryResultsAsCsv,
      exportQueryResultsAsJson,
    }));

    vi.doMock("../../src/extension/utils/queryResultFormatting", () => ({
      formatQueryResult,
    }));
  });

  describe("query run status", () => {
    const connectionId = "status-connection";
    const panelId = "status-panel";
    const targetSessionKey = "a".repeat(64);
    const pinned = "Original DB";
    const result: QueryResult = {
      columns: ["value"],
      rows: [{ value: 1 }],
      rowCount: 1,
      executionTimeMs: 1,
    };

    async function createController(
      duplicateName = false,
      type: ConnectionType = "pg",
      profile: { readOnly?: boolean; filePath?: string } = {},
      capabilities?: DriverCapabilities,
    ) {
      let sessionKey = targetSessionKey;
      let connected = true;
      let saved: object | undefined = { id: connectionId, type, ...profile };
      let loss: { at: number; summary: string; detail?: string } | undefined;
      const driver = {
        query: vi.fn(async () => result),
        cancelCurrentOperation: vi.fn(async () => undefined),
        isConnected: () => connected,
      };
      const manager = createFakeConnectionManager({
        getConnection: () => saved as { id: string; type: ConnectionType },
        getConnectionLoss: () => loss,
        getDriverCapabilities: () => (saved ? capabilities : undefined),
        getConnections: () => [
          { id: connectionId, name: "Primary", type },
          ...(duplicateName
            ? [{ id: "other", name: "Primary", type: "pg" }]
            : []),
        ],
        getQueryTargetSessionKey: () => sessionKey,
        getQueryEditorPresentation: () => undefined,
        getDriver: () => (connected ? driver : undefined),
        getDriverForQuery: vi.fn(async () => driver),
        getQueryRowLimit: () => 100,
        addToHistory: vi.fn(async () => undefined),
      });
      const view = {
        getActiveConnectionId: () => connectionId,
        getInitialConnectionId: () => connectionId,
        getLastQueryResult: () => null,
        postMessage: vi.fn((_message: unknown) => false),
        setActiveConnectionId: vi.fn(),
        setLastQueryResult: vi.fn(),
        syncTitle: vi.fn(),
      };
      const { QueryPanelController } = await import(
        "../../src/extension/panels/queryPanelController"
      );
      const build = () =>
        new QueryPanelController(
          manager as never,
          view,
          undefined,
          type === "pg" ? pinned : undefined,
          { connectionId, sessionKey: targetSessionKey },
          panelId,
        );
      const controller = build();
      const identity = (operationId: string): QueryRunIdentity => ({
        panelId,
        connectionId,
        operationId,
        targetSessionKey,
        ...(type === "pg" ? { postgresDatabase: pinned } : {}),
      });
      const submit = (run: QueryRunIdentity, queryText = "SELECT 1") =>
        controller.handleMessage({
          type: "executeQuery",
          payload: {
            connectionId: run.connectionId,
            operationId: run.operationId,
            targetSessionKey: run.targetSessionKey,
            queryText,
            run,
          },
        });
      const stop = (run: QueryRunIdentity) =>
        controller.handleMessage({
          type: "cancelQuery",
          payload: {
            connectionId: run.connectionId,
            operationId: run.operationId,
            run,
          },
        });
      const expectStatus = async (
        run: QueryRunIdentity,
        status: QueryRunStatus,
        host = controller,
      ) => {
        const requestId = `${run.operationId}-probe`;
        await host.handleMessage({
          type: "getQueryRunStatus",
          payload: { run, requestId },
        });
        expect(view.postMessage).toHaveBeenLastCalledWith({
          type: "queryRunStatus",
          payload: { run, requestId, status },
        });
      };
      return {
        build,
        controller,
        driver,
        expectStatus,
        identity,
        manager,
        stop,
        submit,
        view,
        replaceTarget: () => {
          sessionKey = "b".repeat(64);
        },
        disconnect: (recorded?: typeof loss) => {
          connected = false;
          loss = recorded;
        },
        removeConnection: () => {
          connected = false;
          saved = undefined;
        },
      };
    }

    it("reconciles accepted, running and completed without replaying text, rows, or execution", async () => {
      const {
        build,
        driver,
        expectStatus,
        identity,
        manager,
        stop,
        submit,
        view,
      } = await createController();
      let connect!: () => void;
      let finish!: () => void;
      manager.getDriverForQuery.mockImplementationOnce(async () => {
        await new Promise<void>((resolve) => {
          connect = resolve;
        });
        return driver;
      });
      driver.query.mockImplementationOnce(async () => {
        await new Promise<void>((resolve) => {
          finish = resolve;
        });
        return result;
      });
      const run = identity("known");
      const running = submit(run);
      await expectStatus(run, "accepted");
      await submit(run);
      expect(manager.getDriverForQuery).toHaveBeenCalledOnce();
      connect();
      await vi.waitFor(() => expect(driver.query).toHaveBeenCalledOnce());
      expect(driver.query).toHaveBeenCalledWith(
        expect.stringContaining("SELECT 1"),
        undefined,
        expect.objectContaining({ database: pinned }),
      );
      await expectStatus(run, "running");
      for (const wrong of [
        { ...run, panelId: "other-panel" },
        { ...run, postgresDatabase: "Other DB" },
        { ...run, targetSessionKey: "b".repeat(64) },
      ]) {
        await expectStatus(wrong, "unknown");
        await stop(wrong);
      }
      expect(driver.cancelCurrentOperation).not.toHaveBeenCalled();
      await stop(run);
      await expectStatus(run, "running");
      finish();
      await running;
      expect(view.postMessage).toHaveBeenLastCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          run,
          runOutcome: "completed",
          rows: result.rows,
        }),
      });
      await expectStatus(run, "completed");
      await expectStatus(run, "unknown", build());
      await submit(run);
      expect(driver.query).toHaveBeenCalledOnce();
    });

    it.each([
      [
        "a PostgreSQL syntax error",
        () =>
          Object.assign(
            new DatabaseError('syntax error at or near "SELEC"', 0, "error"),
            {
              code: "42601",
            },
          ),
        "completed",
      ],
      [
        "a wrapped MySQL server error",
        () =>
          new Error("line 2: You have an error in your SQL syntax", {
            cause: Object.assign(new Error("parse"), {
              code: "ER_PARSE_ERROR",
              errno: 1064,
              sqlState: "42000",
              fatal: false,
            }),
          }),
        "completed",
      ],
      [
        "a PostgreSQL connection failure",
        () =>
          Object.assign(
            new DatabaseError("terminating connection", 0, "error"),
            {
              code: "57P01",
            },
          ),
        "unknown",
      ],
      ["a driver timeout", () => new Error("Query timed out"), "unknown"],
    ] as const)("records %s as a %s run", async (_label, makeError, outcome) => {
      const { driver, expectStatus, identity, submit, view } =
        await createController();
      driver.query.mockRejectedValueOnce(makeError());
      const run = identity(`error-${outcome}-${_label}`);
      await submit(run);
      expect(view.postMessage).toHaveBeenLastCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          run,
          runOutcome: outcome,
          error: expect.any(String),
        }),
      });
      await expectStatus(run, outcome);
    });

    const ONLY_READ = "The query only read data, so it changed nothing.";
    const NOTE =
      "Mutation outcome may be unknown. Refresh and verify the data before retrying.";
    const SQLITE_LOST =
      "[RapiDB] SQLite disconnected. The active SQLite request outcome is unknown (OUTCOME_UNKNOWN); if it contained a write, it may have partially or fully persisted. Refresh and verify before retrying. SQLite execution process was stopped and the connection is closed.";
    const DISCONNECTED = `[RapiDB] The connection was disconnected before the query finished. ${ONLY_READ}`;

    async function nativeCapabilities(type: ConnectionType) {
      const connection = { id: connectionId, name: "Primary", type } as never;
      switch (type) {
        case "mongodb": {
          const { MongoDBDriver } = await import(
            "../../src/extension/dbDrivers/mongodb"
          );
          return new MongoDBDriver(connection).getCapabilities();
        }
        case "redis": {
          const { RedisDriver } = await import(
            "../../src/extension/dbDrivers/redis"
          );
          return new RedisDriver(connection).getCapabilities();
        }
        case "elasticsearch": {
          const { ElasticsearchDriver } = await import(
            "../../src/extension/dbDrivers/elasticsearch"
          );
          return new ElasticsearchDriver(connection).getCapabilities();
        }
        case "dynamodb": {
          const { DynamoDBDriver } = await import(
            "../../src/extension/dbDrivers/dynamodb"
          );
          return new DynamoDBDriver(connection).getCapabilities();
        }
        default:
          return undefined;
      }
    }

    it.each<
      [
        ConnectionType,
        string,
        string,
        { readOnly?: boolean; filePath?: string },
        string,
      ]
    >([
      [
        "mongodb",
        "db.items.find({})",
        "Operation interrupted because client was closed",
        {},
        DISCONNECTED,
      ],
      ["redis", "GET a", "Disconnects client", {}, DISCONNECTED],
      [
        "elasticsearch",
        "GET /items/_search",
        "The client is destroyed",
        { readOnly: true },
        DISCONNECTED,
      ],
      [
        "sqlite",
        "SELECT 1",
        SQLITE_LOST,
        { filePath: ":memory:" },
        `${DISCONNECTED} The SQLite in-memory database was lost when the execution process stopped.`,
      ],
    ])("counts a %s read ended by Disconnect as finished", async (type, queryText, raw, profile, error) => {
      const { disconnect, driver, expectStatus, identity, submit, view } =
        await createController(
          false,
          type,
          profile,
          await nativeCapabilities(type),
        );
      driver.query.mockImplementationOnce(async () => {
        disconnect();
        throw new Error(raw);
      });
      const run = identity(`disconnected-${type}`);
      await submit(run, queryText);
      expect(view.postMessage).toHaveBeenLastCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          run,
          runOutcome: "completed",
          error,
        }),
      });
      await expectStatus(run, "completed");
    });

    it.each<[string, ConnectionType, string]>([
      ["a write", "mssql", "DELETE FROM users"],
      ["a script with a write", "sqlite", "SELECT 1; DELETE FROM users"],
      ["a mixed Redis script", "redis", "GET a\nSET a 1"],
      ["a PostgreSQL SELECT", "pg", "SELECT 1"],
      ["a MySQL SELECT", "mysql", "SELECT 1"],
      ["an Oracle SELECT", "oracle", "SELECT 1 FROM dual"],
      ["text it cannot classify", "mongodb", "db.items.unheardOf("],
    ])("leaves %s ended by Disconnect or a lost network unknown", async (_label, type, queryText) => {
      const { ConnectionLossError } = await import(
        "../../src/extension/utils/connectionLoss"
      );
      const { disconnect, driver, expectStatus, identity, submit, view } =
        await createController(
          false,
          type,
          { readOnly: false },
          await nativeCapabilities(type),
        );
      const lost = new ConnectionLossError(
        "The database server is not responding.",
        undefined,
        { note: NOTE },
      );
      for (const [label, fail] of [
        ["lost", () => lost],
        [
          "disconnected",
          () => {
            disconnect();
            return new Error("socket closed");
          },
        ],
      ] as const) {
        driver.query.mockImplementationOnce(async () => {
          throw fail();
        });
        const run = identity(`${label}-${type}`);
        await submit(run, queryText);
        expect(view.postMessage).toHaveBeenLastCalledWith({
          type: "queryResult",
          payload: expect.objectContaining({
            run,
            runOutcome: "unknown",
            error: label === "lost" ? lost.message : "socket closed",
          }),
        });
        await expectStatus(run, "unknown");
      }
    });

    it("gives the reason of a lost connection or a timeout that ended a read, without a possible change", async () => {
      const { ConnectionLossError } = await import(
        "../../src/extension/utils/connectionLoss"
      );
      const { DriverTimeoutError } = await import(
        "../../src/extension/dbDrivers/timeout"
      );
      const { disconnect, driver, identity, submit, view } =
        await createController(false, "mssql");
      const summary = "The database server is not responding.";
      for (const [label, fail, error] of [
        [
          "silent",
          () => new ConnectionLossError(summary, undefined, { note: NOTE }),
          `${summary} ${ONLY_READ}`,
        ],
        [
          "reset",
          () =>
            Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }),
          `The connection to the database server was closed unexpectedly. Details: socket hang up. ${ONLY_READ}`,
        ],
        [
          "timeout",
          () => new DriverTimeoutError("dbOperation", "query", 180_000),
          `Database operation timed out after 180 second(s) while running query. ${ONLY_READ}`,
        ],
        [
          "lost by another operation",
          () => {
            disconnect({ at: 1, summary, detail: "read ETIMEDOUT" });
            return new Error("Connection is closed");
          },
          `${summary} Details: read ETIMEDOUT. ${ONLY_READ}`,
        ],
      ] as const) {
        driver.query.mockImplementationOnce(async () => {
          throw fail();
        });
        const run = identity(label);
        await submit(run);
        expect(view.postMessage).toHaveBeenLastCalledWith({
          type: "queryResult",
          payload: expect.objectContaining({
            run,
            runOutcome: "completed",
            error,
          }),
        });
      }
    });

    it.each([
      ["SELECT 1", "completed"],
      ["DELETE FROM users", "unknown"],
    ] as const)("classifies %s by the connection it ran on after that connection is removed", async (queryText, status) => {
      const { driver, expectStatus, identity, removeConnection, submit } =
        await createController(false, "mssql");
      driver.query.mockImplementationOnce(async () => {
        removeConnection();
        throw new Error("Connection is closed");
      });
      const run = identity(`removed-${status}`);
      await submit(run, queryText);
      await expectStatus(run, status);
    });

    it.each([
      [
        "a read script",
        '{"TableName":"t"}\n{"TableName":"u"}',
        { failedStatement: { number: 2, of: 3 } },
        "completed",
        `${DISCONNECTED} Statement 2 of 3 did not finish; later statements did not run.`,
      ],
      [
        "a script the driver knows only read so far",
        "PutItem",
        { cancelledRead: true as const },
        "completed",
        "[RapiDB] The connection was disconnected before the query finished. raw reason",
      ],
      [
        "a script with a write",
        "PutItem",
        { failedStatement: { number: 2, of: 3 } },
        "unknown",
        "raw reason",
      ],
    ] as const)("keeps the rows of %s ended by Disconnect and reports its outcome", async (_label, queryText, extra, runOutcome, error) => {
      formatQueryResult.mockImplementation((value: object) => ({
        columnMeta: [],
        ...value,
      }));
      const { disconnect, driver, identity, submit, view } =
        await createController(false, "dynamodb", {}, {
          readOnlyQueryGuard: (text: string) =>
            text === "PutItem"
              ? { allowed: false, reason: "write" }
              : { allowed: true },
        } as DriverCapabilities);
      driver.query.mockImplementationOnce(async () => {
        disconnect();
        return {
          ...result,
          error: "raw reason",
          writeReport: { status: "unknown", summary: "may have changed" },
          ...extra,
        } as QueryResult;
      });
      const run = identity(`partial-${_label}`);
      await submit(run, queryText);
      const posted = view.postMessage.mock.lastCall?.[0] as {
        payload: QueryResult;
      };
      expect(posted.payload).toMatchObject({
        run,
        runOutcome,
        error,
        rows: result.rows,
      });
      expect(posted.payload.cancelledRead).toBeUndefined();
      expect(posted.payload.writeReport !== undefined).toBe(
        runOutcome === "unknown",
      );
    });

    it("says why an export of results from a replaced connection does not run", async () => {
      const { controller, replaceTarget } = await createController();
      replaceTarget();
      await controller.handleMessage({ type: "exportResultsCSV" });
      expect(exportQueryResultsAsCsv).not.toHaveBeenCalled();
      expect(showWarningMessage).toHaveBeenCalledExactlyOnceWith(
        expect.stringMatching(/no file was written: the connection changed/),
      );
    });

    it("records pre-start cancellation as not run and driver errors after Stop as unknown", async () => {
      const { driver, expectStatus, identity, manager, stop, submit, view } =
        await createController();
      let connect!: () => void;
      manager.getDriverForQuery.mockImplementationOnce(async () => {
        await new Promise<void>((resolve) => {
          connect = resolve;
        });
        return driver;
      });
      const beforeStart = identity("before-start");
      const connecting = submit(beforeStart);
      await vi.waitFor(() =>
        expect(manager.getDriverForQuery).toHaveBeenCalledOnce(),
      );
      await stop(beforeStart);
      await expectStatus(beforeStart, "not-run");
      connect();
      await connecting;
      expect(driver.query).not.toHaveBeenCalled();

      let fail!: () => void;
      driver.query.mockImplementationOnce(
        () =>
          new Promise((_resolve, reject) => {
            fail = () => reject(new Error("Query stopped"));
          }),
      );
      const inDriver = identity("in-driver");
      const running = submit(inDriver);
      await vi.waitFor(() => expect(driver.query).toHaveBeenCalledOnce());
      await stop(inDriver);
      fail();
      await running;
      expect(view.postMessage).toHaveBeenLastCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          runOutcome: "unknown",
          error: expect.stringContaining(
            "cancellation does not confirm rollback",
          ),
        }),
      });
      await expectStatus(inDriver, "unknown");
    });

    it("settles a superseded preparation and retains only a bounded set of terminal summaries", async () => {
      const { driver, expectStatus, identity, manager, submit } =
        await createController();
      let connect!: () => void;
      manager.getDriverForQuery.mockImplementationOnce(async () => {
        await new Promise<void>((resolve) => {
          connect = resolve;
        });
        return driver;
      });
      const old = identity("superseded");
      const before = submit(old);
      await vi.waitFor(() =>
        expect(manager.getDriverForQuery).toHaveBeenCalledOnce(),
      );
      const latest = identity("next");
      await submit(latest);
      await expectStatus(old, "not-run");
      connect();
      await before;
      expect(driver.query).toHaveBeenCalledOnce();
      await expectStatus(old, "not-run");
      await expectStatus(latest, "completed");
      for (let i = 0; i < 32; i++) await submit(identity(`completed-${i}`));
      await expectStatus(old, "unknown");
      await expectStatus(latest, "unknown");
      await expectStatus(identity("completed-31"), "completed");
    });
  });

  it.each(
    ["query", "connect"].flatMap((route) =>
      [MONGO_ERROR_URI].map((uri) => ({
        route,
        uri,
      })),
    ),
  )("redacts upstream Mongo URI errors in the $route response: $uri", async ({
    route,
    uri,
  }) => {
    const upstream = mongoCredentialError(uri);
    const query = vi.fn(async (_queryText: string) => {
      throw upstream;
    });
    const connection = {
      id: "mongo",
      name: "Mongo",
      type: "mongodb",
      connectionUri: uri,
    };
    const connectionManager = createFakeConnectionManager({
      getConnection: () => connection,
      isConnected: () => route === "query",
      connectTo: vi.fn(async () => {
        throw upstream;
      }),
      getQueryRowLimit: () => 100,
      getDriver: () => ({ query }),
      addToHistory: vi.fn(async () => undefined),
      refreshSchemaCache: vi.fn(),
    });
    const view = {
      getActiveConnectionId: () => "mongo",
      getInitialConnectionId: () => "mongo",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );
    const queryText = `db.runCommand({ comment: ${JSON.stringify(uri)} })`;
    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText, connectionId: "mongo" },
    });
    expect(view.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "queryResult",
        payload: expect.objectContaining({
          error: expect.stringContaining("Protocol and host list are required"),
        }),
      }),
    );
    expect(JSON.stringify(view.postMessage.mock.calls)).not.toMatch(
      /H10_MONGO_SENTINEL|H10_QUERY_SECRET|H10_SECRET|h10-user|user:123/,
    );
    if (route === "query") expect(query.mock.calls[0]?.[0]).toBe(queryText);
    expect(upstream.message).toContain(uri);
    expect(connection.connectionUri).toBe(uri);
  });

  it("keeps explicit, active, then initial connection precedence", async () => {
    const query = vi.fn(async () => ({
      columns: ["id"],
      rows: [{ id: 1 }],
      columnMeta: [],
      rowCount: 1,
      executionTimeMs: 5,
    }));
    const addToHistory = vi.fn(async () => undefined);
    const addBookmark = vi.fn(async () => undefined);
    const getSchemaAsync = vi.fn(async () => []);
    const connectTo = vi.fn(async () => undefined);
    const isConnected = vi.fn(
      (connectionId: string) => connectionId !== "initial",
    );
    let activeConnectionId = "active";

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn((connectionId: string) => ({
        id: connectionId,
        name: "Primary",
      })),
      isConnected,
      connectTo,
      addToHistory,
      addBookmark,
      getDriver: vi.fn((connectionId: string) =>
        connectionId === "override" || connectionId === "active"
          ? { query }
          : undefined,
      ),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync,
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
      getQueryEditorPresentation: vi.fn(() => undefined),
      getDriverEntityManifest: vi.fn(() => undefined),
      getDriverCapabilities: vi.fn(() => undefined),
      getSkipTableMutationPreview: vi.fn(() => false),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => activeConnectionId),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select 1", connectionId: "override" },
    });

    expect(isConnected).toHaveBeenNthCalledWith(1, "override");
    expect(addToHistory).toHaveBeenNthCalledWith(
      1,
      "override",
      "select 1",
      undefined,
      undefined,
    );
    expect(query).toHaveBeenNthCalledWith(1, "select 1", undefined, {
      requestToken: 1,
      retainScriptFailure: true,
    });

    await controller.handleMessage({
      type: "addBookmark",
      payload: { queryText: "select 2" },
    });

    expect(addBookmark).toHaveBeenCalledWith(
      "active",
      "select 2",
      undefined,
      undefined,
    );

    activeConnectionId = "";

    await controller.handleMessage({
      type: "getSchema",
      payload: {},
    });

    expect(isConnected).toHaveBeenLastCalledWith("initial");
    expect(connectTo).not.toHaveBeenCalledWith("initial");
    expect(getSchemaAsync).not.toHaveBeenCalled();
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "schema",
      payload: { connectionId: "initial", schema: [], error: "Not connected." },
    });
  });

  it("echoes bookmark request IDs on success and failure and rejects malformed IDs before storage", async () => {
    const addBookmark = vi.fn(
      async (_connectionId: string, _queryText: string) => undefined,
    );
    const view = {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "initial",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({ addBookmark } as never, view);
    await controller.handleMessage({
      type: "addBookmark",
      payload: {
        queryText: "select 1",
        connectionId: "conn:1",
        requestId: "bookmark:1",
      },
    });
    expect(addBookmark).toHaveBeenCalledWith(
      "conn:1",
      "select 1",
      undefined,
      undefined,
    );
    expect(view.postMessage).toHaveBeenLastCalledWith({
      type: "bookmarkSaved",
      payload: { ok: true, requestId: "bookmark:1" },
    });
    addBookmark.mockRejectedValueOnce(new Error("Storage failed"));
    await controller.handleMessage({
      type: "addBookmark",
      payload: {
        queryText: "select 2",
        requestId: "bookmark:2",
      },
    });
    expect(view.postMessage).toHaveBeenLastCalledWith({
      type: "bookmarkSaved",
      payload: { ok: false, error: "Storage failed", requestId: "bookmark:2" },
    });
    for (const requestId of [null, 123, "", "   "]) {
      await controller.handleMessage({
        type: "addBookmark",
        payload: { queryText: "select 3", requestId },
      });
    }
    expect(addBookmark).toHaveBeenCalledTimes(2);
    await controller.handleMessage({
      type: "addBookmark",
      payload: { sql: "select 4" },
    });
    expect(view.postMessage).toHaveBeenLastCalledWith({
      type: "bookmarkSaved",
      payload: { ok: true },
    });
  });

  it.each([
    { failure: { cause: new Error("Disk full") }, message: "Disk full" },
  ])("reports bookmark storage failures without changing SQL results and permits retry: $message", async ({
    failure,
    message,
  }) => {
    const addBookmark = vi
      .fn(async () => undefined)
      .mockRejectedValueOnce(failure);
    const cachedResult = {
      columns: ["id"],
      columnMeta: [],
      rows: [{ id: 1 }],
      rowCount: 1,
      executionTimeMs: 5,
    };
    const view = {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "initial",
      getLastQueryResult: () => cachedResult,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({ addBookmark } as never, view);
    await controller.handleMessage({
      type: "addBookmark",
      payload: {
        connectionId: "explicit",
        queryText: "select 1",
        requestId: "save:1",
      },
    });
    expect(view.postMessage.mock.calls).toEqual([
      [
        {
          type: "bookmarkSaved",
          payload: { ok: false, error: message, requestId: "save:1" },
        },
      ],
    ]);
    expect(view.setLastQueryResult).not.toHaveBeenCalled();
    expect(view.setActiveConnectionId).not.toHaveBeenCalled();

    await controller.handleMessage({
      type: "addBookmark",
      payload: {
        connectionId: "explicit",
        queryText: "select 1",
        requestId: "save:2",
      },
    });
    expect(addBookmark).toHaveBeenNthCalledWith(
      1,
      "explicit",
      "select 1",
      undefined,
      undefined,
    );
    expect(addBookmark).toHaveBeenNthCalledWith(
      2,
      "explicit",
      "select 1",
      undefined,
      undefined,
    );
    expect(view.postMessage).toHaveBeenCalledTimes(2);
    expect(view.postMessage).toHaveBeenLastCalledWith({
      type: "bookmarkSaved",
      payload: { ok: true, requestId: "save:2" },
    });
    expect(view.setLastQueryResult).not.toHaveBeenCalled();
    expect(view.getLastQueryResult()).toBe(cachedResult);
  });

  it.each([
    "exportResultsCSV",
  ])("%s follows grid text sorting and preserves native row alignment", async (type) => {
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const values = [
      "item10",
      "item2",
      "A",
      "a",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "z",
      "item3",
    ];
    const cached = {
      columns: ["value"],
      columnMeta: [{ category: "text" as const }],
      rows: values.map((value) => ({ __col_0: value })),
      exportRows: values.map((_, index) => ({ __col_0: { source: index } })),
      missingCells: [{ rowIndex: 11, columnIndex: 0 }],
    };
    const controller = new QueryPanelController({} as never, {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "initial",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });
    const exporter =
      type === "exportResultsCSV"
        ? exportQueryResultsAsCsv
        : exportQueryResultsAsJson;
    for (const [desc, indices] of [
      [false, [2, 3, 1, 11, 0, 4, 5, 6, 7, 8, 9, 10]],
      [true, [4, 5, 6, 7, 8, 9, 10, 0, 11, 1, 2, 3]],
    ] as const) {
      await controller.handleMessage({
        type,
        payload: { sort: [{ id: "__col_0", desc }] },
      });
      expect(exporter).toHaveBeenLastCalledWith(
        {
          ...cached,
          rows: indices.map((i) => cached.rows[i]),
          exportRows: indices.map((i) => cached.exportRows[i]),
          missingCells: [{ rowIndex: indices.indexOf(11), columnIndex: 0 }],
        },
        { context: undefined },
      );
    }
  });

  it.each([
    "exportResultsJSON",
  ])("%s preserves duplicate columns through default export, reorder, and sort", async (type) => {
    const cached = {
      columns: ["value", "value"],
      columnMeta: [
        { category: "integer" as const },
        { category: "text" as const },
      ],
      rows: [
        { __col_0: 2, __col_1: "a" },
        { __col_0: 1, __col_1: "c" },
        { __col_0: 1, __col_1: "b" },
      ],
      exportRows: [
        { __col_0: { N: "2" }, __col_1: { S: "a" } },
        { __col_0: { N: "1" }, __col_1: { S: "c" } },
        { __col_0: { N: "1" }, __col_1: { S: "b" } },
      ],
    };
    const snapshot = structuredClone(cached);
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({} as never, {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "initial",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });
    const exporter =
      type === "exportResultsCSV"
        ? exportQueryResultsAsCsv
        : exportQueryResultsAsJson;
    for (const payload of [
      undefined,
      { columnOrder: ["__col_0", "__col_1"] },
    ]) {
      await controller.handleMessage({ type, payload });
      expect(exporter).toHaveBeenLastCalledWith(snapshot, {
        context: undefined,
      });
    }
    await controller.handleMessage({
      type,
      payload: { columnOrder: ["__col_1", "__col_0"] },
    });
    expect(exporter).toHaveBeenLastCalledWith(
      {
        ...cached,
        columnMeta: [cached.columnMeta[1], cached.columnMeta[0]],
        rows: [
          { __col_0: "a", __col_1: 2 },
          { __col_0: "c", __col_1: 1 },
          { __col_0: "b", __col_1: 1 },
        ],
        exportRows: [
          { __col_0: { S: "a" }, __col_1: { N: "2" } },
          { __col_0: { S: "c" }, __col_1: { N: "1" } },
          { __col_0: { S: "b" }, __col_1: { N: "1" } },
        ],
      },
      { context: undefined },
    );
    for (const [id, desc, indices] of [
      ["__col_0", false, [1, 2, 0]],
      ["__col_1", false, [0, 2, 1]],
      ["__col_1", true, [1, 2, 0]],
    ] as const) {
      await controller.handleMessage({
        type,
        payload: { sort: [{ id, desc }] },
      });
      expect(exporter).toHaveBeenLastCalledWith(
        {
          ...cached,
          rows: indices.map((i) => cached.rows[i]),
          exportRows: indices.map((i) => cached.exportRows[i]),
        },
        { context: undefined },
      );
    }
    await controller.handleMessage({
      type,
      payload: {
        columnOrder: ["__col_1", "__col_0"],
        sort: [
          { id: "__col_0", desc: false },
          { id: "__col_1", desc: false },
        ],
      },
    });
    expect(exporter).toHaveBeenLastCalledWith(
      {
        ...cached,
        columnMeta: [cached.columnMeta[1], cached.columnMeta[0]],
        rows: [
          { __col_0: "b", __col_1: 1 },
          { __col_0: "c", __col_1: 1 },
          { __col_0: "a", __col_1: 2 },
        ],
        exportRows: [
          { __col_0: { S: "b" }, __col_1: { N: "1" } },
          { __col_0: { S: "c" }, __col_1: { N: "1" } },
          { __col_0: { S: "a" }, __col_1: { N: "2" } },
        ],
      },
      { context: undefined },
    );
    await controller.handleMessage({
      type,
      payload: {
        columnOrder: ["__col_1"],
        sort: [{ id: "__col_0", desc: false }],
      },
    });
    expect(exporter).toHaveBeenLastCalledWith(
      {
        columns: ["value"],
        columnMeta: [cached.columnMeta[1]],
        rows: [{ __col_0: "c" }, { __col_0: "b" }, { __col_0: "a" }],
        exportRows: [
          { __col_0: { S: "c" } },
          { __col_0: { S: "b" } },
          { __col_0: { S: "a" } },
        ],
      },
      { context: undefined },
    );
    expect(cached).toEqual(snapshot);

    exporter.mockClear();
    for (const payload of [
      { columnOrder: ["__col_0", "__col_2"] },
      { sort: [{ id: "__col_2", desc: false }] },
    ]) {
      await controller.handleMessage({ type, payload });
    }
    expect(exporter).not.toHaveBeenCalled();
    expect(showWarningMessage).toHaveBeenCalledTimes(2);
  });

  it.each([
    "pg",
    "mysql",
  ])("%s posts each script row once and exports only aggregate-capped rows", async (type) => {
    const actual = await vi.importActual<
      typeof import("../../src/extension/utils/queryResultFormatting")
    >("../../src/extension/utils/queryResultFormatting");
    formatQueryResult.mockImplementation(actual.formatQueryResult);
    const first = Array.from({ length: 6000 }, (_, i) => ({ __col_0: i }));
    const second = Array.from({ length: 4001 }, (_, i) => ({ __col_0: i }));
    const raw = {
      columns: ["first"],
      rows: first,
      rowCount: 10001,
      executionTimeMs: 1,
      resultSets: [
        { id: "one", columns: ["first"], rows: first, rowCount: 6000 },
        { id: "two", columns: ["second"], rows: second, rowCount: 4001 },
      ],
    };
    const query = vi.fn(async () => raw);
    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "qa", type }),
      getDriver: () => ({ query }),
      getDriverCapabilities: () => ({ boundedQueryResults: true }),
      isConnected: () => true,
      getQueryRowLimit: () => 10000,
      addToHistory: vi.fn(async () => undefined),
    });
    let cached: ReturnType<typeof actual.formatQueryResult> | null = null;
    const view = {
      getActiveConnectionId: () => "qa",
      getInitialConnectionId: () => "qa",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn((value) => {
        cached = value;
      }),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(manager as never, view);
    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "SELECT first; SELECT second" },
    });
    const posted = view.postMessage.mock.calls.find(
      ([message]) => message.type === "queryResult",
    )?.[0].payload;
    expect(posted).toMatchObject({ columns: [], columnMeta: [], rows: [] });
    expect(posted.resultSets[0].rows).toHaveLength(first.length);
    expect(posted.resultSets[1]).toMatchObject({
      truncated: true,
      truncatedAt: 4000,
      rowCount: 4001,
    });
    expect(posted.resultSets[1].rows).toHaveLength(4000);
    for (const type of ["exportResultsJSON", "exportResultsCSV"]) {
      showWarningMessage.mockResolvedValueOnce("Export displayed rows");
      await controller.handleMessage({ type, payload: { resultSetIndex: 1 } });
      const exporter =
        type === "exportResultsJSON"
          ? exportQueryResultsAsJson
          : exportQueryResultsAsCsv;
      expect(exporter).toHaveBeenLastCalledWith(posted.resultSets[1], {
        context: undefined,
      });
      expect(showWarningMessage).toHaveBeenLastCalledWith(
        expect.stringContaining("first 4,000 displayed rows"),
        { modal: true },
        "Export displayed rows",
      );
    }
  });

  it("warns and skips both exports when cached results are empty", async () => {
    const connectionManager = createFakeConnectionManager({
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => ({ columns: [], rows: [] })),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({ type: "exportResultsCSV" });
    await controller.handleMessage({ type: "exportResultsJSON" });

    expect(showWarningMessage).toHaveBeenCalledTimes(2);
    expect(showWarningMessage).toHaveBeenCalledWith(
      "[RapiDB] No query results to export.",
    );
    expect(exportQueryResultsAsCsv).not.toHaveBeenCalled();
    expect(exportQueryResultsAsJson).not.toHaveBeenCalled();
  });

  it.each([
    { cancellation: "succeeds", outcome: "error" },
    { cancellation: "fails", outcome: "success" },
    { cancellation: "times out", outcome: "success" },
  ])("preserves the correct $outcome outcome when manual cancellation $cancellation", async ({
    cancellation,
    outcome,
  }) => {
    const result = {
      columns: ["id"],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
      executionTimeMs: 1,
    };
    let resolveQuery!: (value: typeof result) => void;
    let rejectQuery!: (error: Error) => void;
    const pendingQuery = new Promise<typeof result>((resolve, reject) => {
      resolveQuery = resolve;
      rejectQuery = reject;
    });
    const finishQuery = () => {
      if (outcome === "error") rejectQuery(new Error("Driver query error"));
      else resolveQuery(result);
    };
    let finishLateCancellation!: () => void;
    const cancelCurrentOperation = vi.fn(async () => {
      finishQuery();
      if (cancellation === "fails") throw new Error("Cancel failed");
      if (cancellation === "times out") {
        await new Promise<void>((resolve) => {
          finishLateCancellation = resolve;
        });
      }
    });
    const driver = {
      query: vi.fn(() => pendingQuery),
      ...(cancellation === "unavailable" ? {} : { cancelCurrentOperation }),
    };
    const connectionManager = createFakeConnectionManager({
      getConnection: () => ({ id: "active", name: "Primary", type: "pg" }),
      isConnected: () => true,
      addToHistory: vi.fn(async () => undefined),
      getDriver: () => driver,
      getQueryRowLimit: () => 100,
    });
    const view = {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );
    const running = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select 1", operationId: "manual:1" },
    });
    await vi.waitFor(() => expect(driver.query).toHaveBeenCalledOnce());
    vi.useFakeTimers();
    try {
      const cancelling = controller.handleMessage({
        type: "cancelQuery",
        payload: { connectionId: "active", operationId: "manual:1" },
      });
      if (cancellation === "unavailable") finishQuery();
      if (cancellation === "times out") {
        await vi.advanceTimersByTimeAsync(1500);
      }
      await cancelling;
      await running;
      expect(view.postMessage).toHaveBeenCalledOnce();
      expect(view.postMessage).toHaveBeenCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          operationId: "manual:1",
          connectionId: "active",
          ...(outcome === "error"
            ? {
                error:
                  cancellation === "succeeds"
                    ? "[RapiDB] Query failed after a cancellation request. Driver query error. The operation outcome may be unknown; cancellation does not confirm rollback."
                    : "Driver query error",
              }
            : result),
        }),
      });
      expect(showWarningMessage).toHaveBeenCalledTimes(
        cancellation === "succeeds" ? 0 : 1,
      );
      if (cancellation === "times out") {
        let finishNextQuery!: (value: typeof result) => void;
        driver.query.mockImplementationOnce(
          () =>
            new Promise((resolve) => {
              finishNextQuery = resolve;
            }),
        );
        const nextRun = controller.handleMessage({
          type: "executeQuery",
          payload: { queryText: "select 2", operationId: "manual:2" },
        });
        await vi.waitFor(() => expect(driver.query).toHaveBeenCalledTimes(2));
        finishLateCancellation();
        await Promise.resolve();
        await controller.handleMessage({
          type: "cancelQuery",
          payload: { connectionId: "active", operationId: "manual:1" },
        });
        expect(cancelCurrentOperation).toHaveBeenCalledOnce();
        expect(view.postMessage).toHaveBeenCalledOnce();
        finishNextQuery(result);
        await nextRun;
        expect(view.postMessage).toHaveBeenCalledTimes(2);
        expect(view.postMessage).toHaveBeenLastCalledWith({
          type: "queryResult",
          payload: expect.objectContaining({
            ...result,
            operationId: "manual:2",
          }),
        });
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    ["sqlite", "SELECT * FROM items", "read", "/test/hk.db"],
    ["sqlite", "SELECT * FROM items", "lost", ":memory:"],
    ["pg", "SELECT * FROM items", "unknown", undefined],
  ] as const)("on %s, reports the outcome of Stop on %j as %s (%s)", async (type, queryText, outcome, filePath) => {
    const driverError = Object.assign(
      new Error(
        "[RapiDB] operation cancelled (manual) The active request outcome is unknown (OUTCOME_UNKNOWN).",
      ),
      { code: "OUTCOME_UNKNOWN", executionState: "unknown" },
    );
    let rejectQuery!: (error: Error) => void;
    const driver = {
      query: vi.fn(
        () =>
          new Promise<never>((_resolve, reject) => {
            rejectQuery = reject;
          }),
      ),
      cancelCurrentOperation: vi.fn(async () => {
        rejectQuery(driverError);
      }),
      isConnected: () => outcome !== "lost",
    };
    const connectionManager = createFakeConnectionManager({
      getConnection: () => ({ id: "db", name: "DB", type, filePath }),
      getDriverCapabilities: () => ({ boundedQueryResults: true }),
      isConnected: () => true,
      addToHistory: vi.fn(async () => undefined),
      getDriver: () => driver,
      getQueryRowLimit: () => 100,
    });
    const view = {
      getActiveConnectionId: () => "db",
      getInitialConnectionId: () => "db",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );
    const running = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText, operationId: "db:cancel" },
    });
    await vi.waitFor(() => expect(driver.query).toHaveBeenCalledOnce());
    await controller.handleMessage({
      type: "cancelQuery",
      payload: { connectionId: "db", operationId: "db:cancel" },
    });
    await running;
    const posted = view.postMessage.mock.calls
      .map(
        ([message]) =>
          message as {
            type: string;
            payload: { error?: string; cancelledRead?: true };
          },
      )
      .find(({ type: kind }) => kind === "queryResult");
    expect(posted?.payload.error).toBe(
      outcome === "read"
        ? "[RapiDB] Query cancelled. It only read data, so it changed nothing."
        : outcome === "lost"
          ? "[RapiDB] Query cancelled. The SQLite in-memory database was lost when the execution process stopped."
          : "[RapiDB] operation cancelled (manual). The active request outcome is unknown (OUTCOME_UNKNOWN).",
    );
    expect(posted?.payload.cancelledRead).toBe(
      outcome === "unknown" ? undefined : true,
    );
  });

  it("stops a query through its signal when the driver has no cancel hook", async () => {
    let received: AbortSignal | undefined;
    const driver = {
      query: vi.fn(
        (_text: string, _params: unknown, options?: { signal?: AbortSignal }) =>
          new Promise<never>((_resolve, reject) => {
            received = options?.signal;
            options?.signal?.addEventListener("abort", () =>
              reject(
                Object.assign(new Error("This operation was aborted"), {
                  name: "AbortError",
                }),
              ),
            );
          }),
      ),
    };
    const connectionManager = createFakeConnectionManager({
      getConnection: () => ({ id: "db", name: "DB", type: "mongodb" }),
      getDriverCapabilities: () => ({}),
      isConnected: () => true,
      addToHistory: vi.fn(async () => undefined),
      getDriver: () => driver,
      getQueryRowLimit: () => 100,
    });
    const view = {
      getActiveConnectionId: () => "db",
      getInitialConnectionId: () => "db",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );
    const running = controller.handleMessage({
      type: "executeQuery",
      payload: {
        queryText: 'db.items.find({$where: "sleep(1000) || true"})',
        operationId: "db:stop",
      },
    });
    await vi.waitFor(() => expect(driver.query).toHaveBeenCalledOnce());
    expect(received?.aborted).toBe(false);
    await controller.handleMessage({
      type: "cancelQuery",
      payload: { connectionId: "db", operationId: "db:stop" },
    });
    await running;
    expect(received?.aborted).toBe(true);
    expect(showWarningMessage).not.toHaveBeenCalledWith(
      expect.stringContaining("does not support cancelling"),
    );
    const posted = view.postMessage.mock.calls
      .map(
        ([message]) => message as { type: string; payload: { error?: string } },
      )
      .find(({ type: kind }) => kind === "queryResult");
    expect(posted?.payload.error).toMatch(/cancel/i);
  });

  it("cancels a query request that is still waiting for its connection", async () => {
    let finishConnect!: () => void;
    const pendingConnect = new Promise<void>((resolve) => {
      finishConnect = resolve;
    });
    const query = vi.fn(async () => ({
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 1,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Primary",
        type: "pg",
      })),
      getDriverCapabilities: vi.fn(() => undefined),
      isConnected: vi.fn(() => false),
      connectTo: vi.fn(() => pendingConnect),
      addToHistory: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getQueryRowLimit: vi.fn(() => 100),
    });
    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "active"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );
    const running = controller.handleMessage({
      type: "executeQuery",
      payload: {
        queryText: "select 1",
        operationId: "panel:connect:1",
      },
    });
    await vi.waitFor(() =>
      expect(connectionManager.connectTo).toHaveBeenCalledOnce(),
    );

    await controller.handleMessage({
      type: "cancelQuery",
      payload: { connectionId: "active", operationId: "panel:connect:1" },
    });

    expect(view.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "queryResult",
        payload: expect.objectContaining({
          operationId: "panel:connect:1",
          error: "[RapiDB] Query cancelled.",
        }),
      }),
    );
    finishConnect();
    await running;
    expect(query).not.toHaveBeenCalled();
  });

  it("requires explicit confirmation before exporting a truncated query result", async () => {
    showWarningMessage.mockResolvedValue("Export displayed rows");
    const cached = {
      columns: ["id"],
      rows: [{ __col_0: 1 }],
      truncated: true,
      truncatedAt: 100,
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({} as never, {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });

    await controller.handleMessage({ type: "exportResultsCSV" });

    expect(showWarningMessage).toHaveBeenCalledWith(
      expect.stringContaining("only the first 1 displayed row"),
      { modal: true },
      "Export displayed rows",
    );
    expect(exportQueryResultsAsCsv).toHaveBeenCalledOnce();
  });

  it("requires explicit confirmation before exporting a partial result set", async () => {
    showWarningMessage.mockResolvedValue("Export partial result");
    const partial = {
      id: "result-2",
      columns: ["id"],
      columnMeta: [],
      rows: [{ __col_0: 1 }],
      rowCount: 2,
      partial: true,
      truncated: false,
      truncatedAt: 1,
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({} as never, {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => ({
        columns: ["id"],
        rows: [{ __col_0: 1 }],
        resultSets: [partial],
      }),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });

    await controller.handleMessage({ type: "exportResultsCSV" });

    expect(showWarningMessage).toHaveBeenCalledWith(
      expect.stringContaining("only rows received before the error"),
      { modal: true },
      "Export partial result",
    );
    expect(exportQueryResultsAsCsv).toHaveBeenCalledWith(partial, {
      context: undefined,
    });
  });

  it.each([
    { format: "csv", withResultSets: false },
    { format: "json", withResultSets: true },
  ] as const)("confirms exporting $format after a batch error (result sets: $withResultSets)", async ({
    format,
    withResultSets,
  }) => {
    const realFormatting = await vi.importActual<
      typeof import("../../src/extension/utils/queryResultFormatting")
    >("../../src/extension/utils/queryResultFormatting");
    formatQueryResult.mockImplementation(realFormatting.formatQueryResult);
    const completed = {
      id: "result-1",
      columns: ["value"],
      columnMeta: [{ category: "number" as const }],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
    };
    const query = vi.fn(async () => ({
      ...completed,
      executionTimeMs: 1,
      error: "syntax error near FROM",
      ...(withResultSets ? { resultSets: [completed] } : {}),
    }));
    let cached: QueryPanelCachedResult | null = null;
    const view = {
      getActiveConnectionId: () => "mysql",
      getInitialConnectionId: () => "mysql",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: (result: QueryPanelCachedResult | null) => {
        cached = result;
      },
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      createFakeConnectionManager({
        getConnection: () => ({ id: "mysql", type: "mysql" }),
        isConnected: () => true,
        getQueryRowLimit: () => 100,
        getDriver: () => ({ query }),
        addToHistory: vi.fn(async () => undefined),
        refreshSchemaCache: vi.fn(),
      }),
      view,
    );
    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "SELECT 1; SELECT FROM;" },
    });
    expect(query).toHaveBeenCalledOnce();
    expect(view.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "queryResult",
        payload: expect.objectContaining({ error: "syntax error near FROM" }),
      }),
    );
    const request = {
      type: format === "csv" ? "exportResultsCSV" : "exportResultsJSON",
    } as const;
    await controller.handleMessage(request);
    expect(showWarningMessage).toHaveBeenCalledWith(
      expect.stringContaining("only rows received before the error"),
      { modal: true },
      "Export partial result",
    );
    expect(exportQueryResultsAsCsv).not.toHaveBeenCalled();
    expect(exportQueryResultsAsJson).not.toHaveBeenCalled();

    showWarningMessage.mockResolvedValue("Export partial result");
    await controller.handleMessage(request);
    const exporter =
      format === "csv" ? exportQueryResultsAsCsv : exportQueryResultsAsJson;
    expect(exporter).toHaveBeenCalledOnce();
    expect(exporter).toHaveBeenCalledWith(
      expect.objectContaining({ rows: [{ __col_0: 1 }], partial: true }),
      { context: undefined },
    );
  });

  it("exports the requested SQL Server result set", async () => {
    const selectedSet = {
      id: "result-2",
      columns: ["second_value"],
      columnMeta: [{ category: null }],
      rows: [{ __col_0: 2 }],
      rowCount: 1,
      truncated: false,
      truncatedAt: 1,
    };
    const cached = {
      columns: ["first_value"],
      columnMeta: [{ category: null }],
      rows: [{ __col_0: 1 }],
      resultSets: [
        {
          id: "result-1",
          columns: ["first_value"],
          columnMeta: [{ category: null }],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
          truncated: false,
          truncatedAt: 1,
        },
        selectedSet,
      ],
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({} as never, {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });

    await controller.handleMessage({
      type: "exportResultsCSV",
      payload: { resultSetIndex: 1 },
    });

    expect(exportQueryResultsAsCsv).toHaveBeenCalledWith(selectedSet, {
      context: undefined,
    });
  });

  it.each([
    "exportResultsCSV",
  ] as const)("refuses %s when every result column is collapsed", async (type) => {
    const cached = {
      columns: ["id", "name"],
      columnMeta: [{ category: null }, { category: null }],
      rows: [{ __col_0: 1, __col_1: "Ada" }],
      truncated: true,
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController({} as never, {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => cached,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    });

    await controller.handleMessage({ type, payload: { columnOrder: [] } });

    expect(showWarningMessage).toHaveBeenCalledOnce();
    expect(showWarningMessage).toHaveBeenCalledWith(
      "[RapiDB] All result columns are collapsed. Expand at least one column to export.",
    );
    expect(exportQueryResultsAsCsv).not.toHaveBeenCalled();
    expect(exportQueryResultsAsJson).not.toHaveBeenCalled();
  });

  it("clamps the configured row limit to the safety policy before driver.query", async () => {
    const query = vi.fn(async () => ({
      columns: ["id"],
      rows: [{ id: 1 }],
      columnMeta: [],
      rowCount: 1,
      executionTimeMs: 2,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Primary",
        type: "pg",
      })),
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getDriverCapabilities: vi.fn(() => ({ boundedQueryResults: true })),
      getQueryRowLimit: vi.fn(() => 50_000),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select * from users" },
    });

    expect(query).toHaveBeenCalledWith("select * from users", undefined, {
      requestToken: 1,
      retainScriptFailure: true,
      hardCap: 10001,
      allowShortRead: true,
    });
    expect(formatQueryResult).toHaveBeenCalledWith(
      expect.objectContaining({ rows: [{ id: 1 }] }),
      10000,
    );
  });

  async function executeSqlCapCase(
    type: string,
    queryText: string,
    bounded = false,
  ) {
    const query = vi.fn(async () => ({
      columns: ["id"],
      rows: [{ id: 1 }],
      columnMeta: [],
      rowCount: bounded ? 100 : 1,
      ...(bounded ? { truncated: true, affectedRows: 100 } : {}),
      executionTimeMs: 1,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({ id: "active", name: "Primary", type })),
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(),
      addToHistory: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getDriverCapabilities: vi.fn(() =>
        bounded ? { boundedQueryResults: true } : undefined,
      ),
      getQueryRowLimit: vi.fn(() => 10),
      refreshSchemaCache: vi.fn(),
    });
    const view = {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    await new QueryPanelController(
      connectionManager as never,
      view,
    ).handleMessage({
      type: "executeQuery",
      payload: { queryText, operationId: "cap-case", connectionId: "active" },
    });
    return { query, connectionManager, view };
  }

  it.each([
    ["pg", "UPDATE items SET id = id + 1 RETURNING *; SHOW ALL"],
    ["sqlite", "UPDATE items SET id = id + 1 RETURNING *; PRAGMA user_version"],
  ])("passes original %s SQL and its collection budget to a capable driver", async (dialect, original) => {
    const actual = await vi.importActual<
      typeof import("../../src/extension/utils/queryResultFormatting")
    >("../../src/extension/utils/queryResultFormatting");
    formatQueryResult.mockImplementation(actual.formatQueryResult);
    const { query, connectionManager, view } = await executeSqlCapCase(
      dialect,
      original,
      true,
    );
    expect(query).toHaveBeenCalledWith(original, undefined, {
      requestToken: 1,
      hardCap: 11,
      allowShortRead: true,
      retainScriptFailure: true,
      ...(dialect === "sqlite" ? { retainRolledBackResults: true } : {}),
    });
    expect(connectionManager.addToHistory).toHaveBeenCalledWith(
      "active",
      original,
      undefined,
      undefined,
    );
    expect(view.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "queryResult",
        payload: expect.objectContaining({
          rowCount: 100,
          affectedRows: 100,
          truncated: true,
          truncatedAt: 1,
        }),
      }),
    );
  });

  it.each([
    "SELECT 1; UPDATE items SET id = id + 1",
  ])("passes MySQL SQL unchanged using the production driver's capability: %s", async (original) => {
    const { MySQLDriver } = await import("../../src/extension/dbDrivers/mysql");
    const driver = new MySQLDriver({
      id: "mysql",
      name: "MySQL",
      type: "mysql",
    });
    const { query, view } = await executeSqlCapCase(
      "mysql",
      original,
      driver.getCapabilities().boundedQueryResults,
    );
    expect(query).toHaveBeenCalledWith(original, undefined, {
      requestToken: 1,
      hardCap: 11,
      allowShortRead: true,
      retainScriptFailure: true,
    });
    expect(view.setLastQueryResult).toHaveBeenCalled();
  });

  it.each([
    {
      queryText: 'db.items.insertOne({_id:"new"});db.runCommand({invalid:1})',
      fails: true,
      refresh: true,
    },
  ])("refreshes MongoDB discovery after attempted native writes ($fails)", async ({
    queryText,
    fails,
    refresh,
  }) => {
    const { MongoDBDriver } = await import(
      "../../src/extension/dbDrivers/mongodb"
    );
    const connection = { id: "mongo", name: "QA", type: "mongodb" as const };
    const nativeDriver = new MongoDBDriver(connection);
    const query = vi.fn(async () => {
      if (fails) throw new Error("Later native command failed");
      return { columns: [], rows: [], rowCount: 0, executionTimeMs: 0 };
    });
    const manager = createFakeConnectionManager({
      getConnection: () => connection,
      isConnected: () => true,
      getDriver: () => ({ query }),
      getDriverCapabilities: () => nativeDriver.getCapabilities(),
      getQueryRowLimit: () => 100,
      addToHistory: vi.fn(async () => undefined),
      refreshSchemaCache: vi.fn(),
    });
    const view = {
      getActiveConnectionId: () => "mongo",
      getInitialConnectionId: () => "mongo",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    await new QueryPanelController(manager as never, view).handleMessage({
      type: "executeQuery",
      payload: { connectionId: "mongo", queryText },
    });
    expect(query).toHaveBeenCalledOnce();
    expect(manager.refreshSchemaCache).toHaveBeenCalledTimes(refresh ? 1 : 0);
    expect(view.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "queryResult",
        payload: expect.objectContaining(
          fails ? { error: "Later native command failed" } : { rows: [] },
        ),
      }),
    );
  });

  it("blocks MySQL/MariaDB executable comments before query dispatch", async () => {
    async function runWithConnectionType(type: string, queryText: string) {
      const query = vi.fn(async () => ({
        columns: ["id"],
        rows: [{ id: 1 }],
        columnMeta: [],
        rowCount: 1,
        executionTimeMs: 2,
      }));
      const addToHistory = vi.fn(async () => undefined);
      const connectionManager = createFakeConnectionManager({
        getConnection: vi.fn(() => ({
          id: "active",
          name: "Primary",
          type,
        })),
        isConnected: vi.fn(() => true),
        connectTo: vi.fn(async () => undefined),
        addToHistory,
        addBookmark: vi.fn(async () => undefined),
        getDriver: vi.fn(() => ({ query })),
        getDriverCapabilities: vi.fn(() => ({ boundedQueryResults: true })),
        getQueryRowLimit: vi.fn(() => 50_000),
        getSchemaAsync: vi.fn(async () => []),
        getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
        refreshSchemaCache: vi.fn(),
      });
      const view = {
        getActiveConnectionId: vi.fn(() => "active"),
        getInitialConnectionId: vi.fn(() => "initial"),
        getLastQueryResult: vi.fn(() => null),
        postMessage: vi.fn(),
        setActiveConnectionId: vi.fn(),
        setLastQueryResult: vi.fn(),
        syncTitle: vi.fn(),
      };
      const { QueryPanelController } = await import(
        "../../src/extension/panels/queryPanelController"
      );
      await new QueryPanelController(
        connectionManager as never,
        view,
      ).handleMessage({
        type: "executeQuery",
        payload: { queryText },
      });
      return { query, addToHistory, view };
    }

    const mysqlExecutable = await runWithConnectionType(
      "mysql",
      "SELECT 1 /*!50000 SELECT 1 */",
    );
    const mariaDbExecutable = await runWithConnectionType(
      "mysql",
      "/*M!100100 SELECT 1 */",
    );
    const mixedMysql = await runWithConnectionType(
      "mysql",
      String.raw`SELECT 'a\'b' AS "x\" /*!50000 , 1 AS y */`,
    );
    const mixedMariaDb = await runWithConnectionType(
      "mysql",
      String.raw`SELECT 'a\'b' AS "x\" /*M!100100 , 1 AS y */`,
    );
    for (const result of [
      mysqlExecutable,
      mariaDbExecutable,
      mixedMysql,
      mixedMariaDb,
    ]) {
      expect(result.query).not.toHaveBeenCalled();
      expect(result.addToHistory).not.toHaveBeenCalled();
      expect(result.view.postMessage).toHaveBeenCalledWith(
        expect.objectContaining({
          type: "queryResult",
          payload: expect.objectContaining({
            error: expect.stringContaining("server executes their contents"),
          }),
        }),
      );
    }

    const quotedText = await runWithConnectionType(
      "mysql",
      "SELECT '/*!50000 SELECT 1 */' AS comment_text",
    );
    expect(quotedText.query).toHaveBeenCalledOnce();

    for (const code of [0, 1, 8, 14, 31, 127]) {
      for (const wrapper of [
        "/*!50000 ordinary text */",
        "/*M!100100 ordinary text */",
      ]) {
        const queryText = `SELECT 1 --${String.fromCharCode(code)} ${wrapper}`;
        const result = await runWithConnectionType("mysql", queryText);
        expect(result.query).toHaveBeenCalledOnce();
        expect(result.query).toHaveBeenCalledWith(
          queryText,
          undefined,
          expect.any(Object),
        );
        expect(result.addToHistory).toHaveBeenCalledOnce();
        expect(result.view.postMessage).toHaveBeenCalledWith(
          expect.objectContaining({
            type: "queryResult",
            payload: expect.objectContaining({ rows: [{ id: 1 }] }),
          }),
        );
      }
    }

    const postgres = await runWithConnectionType(
      "pg",
      "SELECT 1 /*!50000 SELECT 1 */",
    );
    expect(postgres.query).toHaveBeenCalledOnce();
  });

  it("pushes only complete cached schema for the active connection after switching", async () => {
    vi.useFakeTimers();
    const getSchema = vi.fn((connectionId: string) => [
      {
        database: "app_db",
        schema: connectionId === "conn-1" ? "public" : "audit",
        object: connectionId === "conn-1" ? "users" : "events",
        columns: [],
      },
    ]);
    const connectionManager = createFakeConnectionManager({
      getSchema,
      getSchemaSnapshotState: vi
        .fn(() => ({ status: "loaded", isPartial: false }))
        .mockReturnValueOnce({ status: "loading", isPartial: true })
        .mockReturnValueOnce({ status: "loaded", isPartial: true }),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "conn-1"),
      getInitialConnectionId: vi.fn(() => "conn-2"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    controller.handleSchemaLoaded("conn-1");
    await vi.advanceTimersByTimeAsync(100);
    controller.handleSchemaLoaded("conn-1");
    await vi.advanceTimersByTimeAsync(100);
    expect(view.postMessage).not.toHaveBeenCalled();
    controller.handleSchemaLoaded("conn-1");
    await vi.advanceTimersByTimeAsync(100);

    expect(getSchema).toHaveBeenCalledWith("conn-1");
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "schema",
      payload: {
        connectionId: "conn-1",
        schema: [
          {
            database: "app_db",
            schema: "public",
            object: "users",
            columns: [],
          },
        ],
      },
    });

    view.postMessage.mockClear();

    controller.handleSchemaLoaded("conn-2");
    controller.handleSchemaLoaded("conn-3");
    await vi.advanceTimersByTimeAsync(100);
    vi.useRealTimers();

    expect(getSchema).toHaveBeenCalledTimes(1);
    expect(view.postMessage).not.toHaveBeenCalled();
  });

  it.each([
    { type: "pg", queryText: "DELETE FROM accounts", blocked: true },
    { type: "pg", queryText: "SELECT 1", blocked: false },
  ])("rechecks $type read-only policy after connecting ($queryText)", async ({
    type,
    queryText,
    blocked,
  }) => {
    let connection = { id: "active", name: "Primary", type, readOnly: false };
    const query = vi.fn(async () => ({ columns: [], rows: [], rowCount: 0 }));
    const manager = createFakeConnectionManager({
      getConnection: () => connection,
      isConnected: () => false,
      connectTo: vi.fn(async () => {
        connection = { ...connection, readOnly: true };
      }),
      getDriver: () => ({ query }),
      getDriverCapabilities: () => ({
        boundedQueryResults: true,
        readOnlyQueryGuard: createSqlReadOnlyQueryGuard(),
      }),
      getQueryRowLimit: () => 100,
      addToHistory: vi.fn(async () => undefined),
      refreshSchemaCache: vi.fn(),
    });
    const view = {
      getActiveConnectionId: () => "active",
      getInitialConnectionId: () => "active",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    await new QueryPanelController(manager as never, view).handleMessage({
      type: "executeQuery",
      payload: { queryText },
    });
    if (blocked) {
      expect(query).not.toHaveBeenCalled();
      expect(manager.addToHistory).not.toHaveBeenCalled();
      expect(view.postMessage).toHaveBeenCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          error: expect.stringMatching(/read.only/i),
        }),
      });
    } else {
      expect(query).toHaveBeenCalledWith(queryText, undefined, {
        requestToken: 1,
        hardCap: 101,
        allowShortRead: true,
        readOnly: true,
        retainScriptFailure: true,
      });
    }
  });

  it("blocks non-read queries on readonly connections before connect and history", async () => {
    const query = vi.fn(async () => ({
      columns: ["id"],
      rows: [{ id: 1 }],
      rowCount: 1,
      executionTimeMs: 5,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Readonly",
        type: "pg",
        readOnly: true,
      })),
      getDriverCapabilities: vi.fn(() => ({
        readOnlyQueryGuard: (queryText: string) =>
          /^\s*select\b/i.test(queryText)
            ? { allowed: true as const }
            : {
                allowed: false as const,
                reason:
                  "[RapiDB] Read-only SQL connections allow only read-only queries.",
              },
      })),
      isConnected: vi.fn(() => false),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "update users set name = 'Alice'" },
    });

    expect(connectionManager.isConnected).not.toHaveBeenCalled();
    expect(connectionManager.connectTo).not.toHaveBeenCalled();
    expect(connectionManager.addToHistory).not.toHaveBeenCalled();
    expect(query).not.toHaveBeenCalled();
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "queryResult",
      payload: {
        columns: [],
        columnMeta: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
        error:
          "[RapiDB] Read-only SQL connections allow only read-only queries.",
      },
    });
  });

  it.each([
    {
      type: "pg",
      dialect: "postgresql" as const,
      queryText: "SELECT 1; $body$; DELETE FROM users",
    },
    {
      type: "mssql",
      dialect: "transactsql" as const,
      queryText: "SELECT 1; SELECT [unterminated",
    },
    {
      type: "mysql",
      dialect: "mysql" as const,
      queryText: "SELECT GET_LOCK #x\n('rapidb',0)",
    },
  ])("blocks unsafe $type read-only SQL in the query controller before connection/history", async ({
    type,
    dialect,
    queryText,
  }) => {
    const query = vi.fn(async () => ({
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 0,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Readonly",
        type,
        readOnly: true,
      })),
      getDriverCapabilities: vi.fn(() => ({
        readOnlyQueryGuard: createSqlReadOnlyQueryGuard(dialect),
      })),
      isConnected: vi.fn(() => false),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getQueryRowLimit: vi.fn(() => 100),
    });
    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "active"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText },
    });

    expect(connectionManager.connectTo).not.toHaveBeenCalled();
    expect(connectionManager.addToHistory).not.toHaveBeenCalled();
    expect(query).not.toHaveBeenCalled();
    expect(view.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "queryResult",
        payload: expect.objectContaining({
          error:
            type === "oracle" || type === "mssql"
              ? expect.stringContaining("allow only one supported SELECT")
              : "[RapiDB] Read-only SQL connections allow only read-only queries.",
        }),
      }),
    );
  });

  it.each([
    { readOnly: true, capabilitiesAvailable: false },
    { readOnly: false, capabilitiesAvailable: true },
  ])("enforces the Oracle editor boundary from saved settings: %j", async ({
    readOnly,
    capabilitiesAvailable,
  }) => {
    const query = vi.fn(async () => ({
      columns: ["N"],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
      executionTimeMs: 1,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "oracle",
        name: "Oracle",
        type: "oracle",
        readOnly,
      })),
      getDriverCapabilities: vi.fn(() =>
        capabilitiesAvailable
          ? {
              readOnlyQueryGuard: () => ({ allowed: true as const }),
            }
          : undefined,
      ),
      isConnected: vi.fn(() => false),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getQueryRowLimit: vi.fn(() => 100),
      refreshSchemaCache: vi.fn(),
    });
    const view = {
      getActiveConnectionId: () => "oracle",
      getInitialConnectionId: () => "oracle",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );
    await controller.handleMessage({
      type: "executeQuery",
      payload: {
        queryText: "SELECT audit_touch() FROM dual",
        operationId: "oracle-audit",
      },
    });
    if (readOnly) {
      expect(connectionManager.connectTo).not.toHaveBeenCalled();
      expect(connectionManager.addToHistory).not.toHaveBeenCalled();
      expect(query).not.toHaveBeenCalled();
      expect(view.postMessage).toHaveBeenCalledWith({
        type: "queryResult",
        payload: expect.objectContaining({
          error: expect.stringContaining(
            "Read-only Oracle connections allow only one supported SELECT",
          ),
          connectionId: "oracle",
          operationId: "oracle-audit",
        }),
      });
    } else {
      expect(connectionManager.connectTo).toHaveBeenCalledOnce();
      expect(connectionManager.addToHistory).toHaveBeenCalledOnce();
      expect(query).toHaveBeenCalledOnce();
      expect(view.setLastQueryResult).toHaveBeenCalledOnce();
    }
  });

  it.each([
    ["mssql", "SELECT 1"],
  ])("runs one %s read in read-only mode", async (type, queryText) => {
    const query = vi.fn(async () => ({
      columns: ["N"],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
      executionTimeMs: 1,
    }));
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "sql-readonly",
        name: "Readonly SQL",
        type,
        readOnly: true,
      })),
      getDriverCapabilities: vi.fn(() => ({
        boundedQueryResults: true,
      })),
      getQueryRowLimit: vi.fn(() => 100),
      addToHistory: vi.fn(async () => undefined),
      isConnected: vi.fn(() => true),
      getDriver: vi.fn(() => ({ query })),
    });
    const view = {
      getActiveConnectionId: vi.fn(() => "sql-readonly"),
      getInitialConnectionId: vi.fn(() => "sql-readonly"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText },
    });

    expect(query).toHaveBeenCalledExactlyOnceWith(
      queryText,
      undefined,
      expect.objectContaining({ readOnly: true }),
    );
    expect(view.setLastQueryResult).toHaveBeenCalledOnce();
  });

  it("posts a query error instead of silently returning when the driver is unavailable", async () => {
    const addToHistory = vi.fn(async () => undefined);
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Primary",
        type: "pg",
      })),
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(async () => undefined),
      addToHistory,
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => undefined),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select 1", connectionId: "active" },
    });

    expect(addToHistory).not.toHaveBeenCalled();
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "queryResult",
      payload: {
        columns: [],
        columnMeta: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
        error:
          "[RapiDB] Cannot execute query: driver is unavailable for active.",
      },
    });
  });

  it("suppresses stale schema payloads when a newer schema request completes first", async () => {
    let resolveFirst: ((value: unknown[]) => void) | undefined;
    let resolveSecond: ((value: unknown[]) => void) | undefined;

    const getSchemaAsync = vi.fn((connectionId: string) => {
      if (connectionId === "conn-1") {
        return new Promise<unknown[]>((resolve) => {
          resolveFirst = resolve;
        });
      }
      return new Promise<unknown[]>((resolve) => {
        resolveSecond = resolve;
      });
    });

    const connectionManager = createFakeConnectionManager({
      isConnected: vi.fn(() => true),
      getSchemaAsync,
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "conn-1"),
      getInitialConnectionId: vi.fn(() => "conn-1"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const first = controller.handleMessage({
      type: "getSchema",
      payload: { connectionId: "conn-1" },
    });
    const second = controller.handleMessage({
      type: "getSchema",
      payload: { connectionId: "conn-2" },
    });

    resolveSecond?.([{ object: "newer" }]);
    await second;

    resolveFirst?.([{ object: "stale" }]);
    await first;

    expect(view.postMessage).toHaveBeenCalledTimes(1);
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "schema",
      payload: { connectionId: "conn-2", schema: [{ object: "newer" }] },
    });
  });

  it("answers every getSchema, even while loading, and skips identical load pushes", async () => {
    vi.useFakeTimers();
    try {
      const schema = [{ object: "users", columns: [{ name: "id" }] }];
      const connectionManager = createFakeConnectionManager({
        isConnected: vi.fn(() => true),
        getSchema: vi.fn(() => structuredClone(schema)),
        getSchemaAsync: vi.fn(async () => schema),
        getSchemaSnapshotState: vi
          .fn(() => ({ status: "loaded", isPartial: false }))
          .mockReturnValueOnce({ status: "loading", isPartial: true }),
      });
      const view = {
        getActiveConnectionId: vi.fn(() => "conn-1"),
        getInitialConnectionId: vi.fn(() => "conn-1"),
        getLastQueryResult: vi.fn(() => null),
        postMessage: vi.fn(),
        setActiveConnectionId: vi.fn(),
        setLastQueryResult: vi.fn(),
        syncTitle: vi.fn(),
      };
      const { QueryPanelController } = await import(
        "../../src/extension/panels/queryPanelController"
      );
      const controller = new QueryPanelController(
        connectionManager as never,
        view,
      );
      const getSchema = { type: "getSchema", payload: {} };

      await controller.handleMessage(getSchema);
      expect(view.postMessage).toHaveBeenCalledTimes(1);
      controller.handleSchemaLoaded("conn-1");
      await vi.advanceTimersByTimeAsync(100);
      expect(view.postMessage).toHaveBeenCalledTimes(1);
      // A re-mounted webview has lost the earlier answer.
      await controller.handleMessage(getSchema);
      expect(view.postMessage).toHaveBeenCalledTimes(2);
      expect(view.postMessage).toHaveBeenLastCalledWith({
        type: "schema",
        payload: { connectionId: "conn-1", schema },
      });
      connectionManager.getSchema.mockReturnValueOnce([]);
      controller.handleSchemaLoaded("conn-1");
      await controller.dispose();
      await vi.advanceTimersByTimeAsync(100);
      expect(view.postMessage).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not execute or persist stale query after a newer request supersedes it", async () => {
    let connected = false;
    let connectAttempt = 0;
    let resolveFirstConnect: (() => void) | undefined;
    const connectTo = vi.fn(async () => {
      connectAttempt += 1;
      if (connectAttempt > 1) {
        connected = true;
        return;
      }
      await new Promise<void>((resolve) => {
        resolveFirstConnect = () => {
          connected = true;
          resolve();
        };
      });
    });

    const query = vi.fn(async (queryText: string) => ({
      columns: ["q"],
      rows: [{ q: queryText }],
      columnMeta: [],
      rowCount: 1,
      executionTimeMs: 1,
    }));
    const addToHistory = vi.fn(async () => undefined);

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Writable",
        type: "pg",
        readOnly: false,
      })),
      getDriverCapabilities: vi.fn(() => ({})),
      isConnected: vi.fn(() => connected),
      connectTo,
      addToHistory,
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const first = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select stale" },
    });

    await Promise.resolve();

    const second = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select fresh" },
    });

    resolveFirstConnect?.();

    await Promise.all([first, second]);

    expect(query).toHaveBeenCalledTimes(1);
    expect(query).toHaveBeenCalledWith("select fresh", undefined, {
      requestToken: 2,
      retainScriptFailure: true,
    });
    expect(addToHistory).toHaveBeenCalledTimes(1);
    expect(addToHistory).toHaveBeenCalledWith(
      "active",
      "select fresh",
      undefined,
      undefined,
    );
  });

  it("actively cancels in-flight query execution when superseded", async () => {
    let resolveFirstQuery: ((value: unknown) => void) | undefined;
    const query = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirstQuery = resolve;
          }),
      )
      .mockImplementationOnce(async (queryText: string) => ({
        columns: ["q"],
        rows: [{ q: queryText }],
        columnMeta: [],
        rowCount: 1,
        executionTimeMs: 1,
      }));
    const driver = {
      query,
      cancelledTokens: [] as number[],
      async cancelCurrentOperation(context?: { requestToken?: number }) {
        this.cancelledTokens.push(context?.requestToken ?? -1);
      },
    };
    const cancelCurrentOperation = vi.spyOn(driver, "cancelCurrentOperation");

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Writable",
        type: "pg",
        readOnly: false,
      })),
      getDriverCapabilities: vi.fn(() => ({})),
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => driver),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const first = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select slow" },
    });

    await Promise.resolve();

    const second = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select fresh" },
    });

    resolveFirstQuery?.({
      columns: ["q"],
      rows: [{ q: "select slow" }],
      columnMeta: [],
      rowCount: 1,
      executionTimeMs: 1,
    });

    await Promise.all([first, second]);

    expect(cancelCurrentOperation).toHaveBeenCalledTimes(1);
    expect(driver.cancelledTokens).toEqual([1]);
    expect(cancelCurrentOperation).toHaveBeenCalledWith(
      expect.objectContaining({
        reason: "superseded",
        operationName: "query",
        connectionId: "active",
        requestToken: 1,
        supersededByRequestToken: 2,
      }),
    );
  });

  it("rejects superseded execution when cancellation is unsupported", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    let resolveFirstQuery: ((value: unknown) => void) | undefined;
    const query = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirstQuery = resolve;
          }),
      )
      .mockImplementationOnce(async (queryText: string) => ({
        columns: ["q"],
        rows: [{ q: queryText }],
        columnMeta: [],
        rowCount: 1,
        executionTimeMs: 1,
      }));

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Writable",
        type: "pg",
        readOnly: false,
      })),
      getDriverCapabilities: vi.fn(() => ({})),
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query })),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const first = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select slow" },
    });

    await Promise.resolve();

    const second = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select fresh" },
    });

    await second;

    resolveFirstQuery?.({
      columns: ["q"],
      rows: [{ q: "select slow" }],
      columnMeta: [],
      rowCount: 1,
      executionTimeMs: 1,
    });
    await first;

    expect(query).toHaveBeenCalledTimes(1);
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "queryResult",
      payload: expect.objectContaining({
        error:
          "[RapiDB] Cannot execute query while a previous query is still running for this connection.",
      }),
    });

    expect(warnSpy).toHaveBeenCalledTimes(1);
    expect(warnSpy.mock.calls[0]?.[0]).toContain(
      "Query cancellation is not supported",
    );

    warnSpy.mockRestore();
  });

  it("rejects superseded execution when cancellation throws", async () => {
    const password = "synthetic-cancel-password-11";
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    let resolveFirstQuery: ((value: unknown) => void) | undefined;
    const cancelCurrentOperation = vi.fn(async () => {
      throw new Error(`cancel failed for ${password}`);
    });
    const query = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirstQuery = resolve;
          }),
      )
      .mockImplementationOnce(async (queryText: string) => ({
        columns: ["q"],
        rows: [{ q: queryText }],
        columnMeta: [],
        rowCount: 1,
        executionTimeMs: 1,
      }));

    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn(() => ({
        id: "active",
        name: "Writable",
        type: "pg",
        readOnly: false,
      })),
      getConnectionDiagnosticContext: () => ({ password }),
      getDriverCapabilities: vi.fn(() => ({})),
      isConnected: vi.fn(() => true),
      connectTo: vi.fn(async () => undefined),
      addToHistory: vi.fn(async () => undefined),
      addBookmark: vi.fn(async () => undefined),
      getDriver: vi.fn(() => ({ query, cancelCurrentOperation })),
      getQueryRowLimit: vi.fn(() => 100),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "active"),
      getInitialConnectionId: vi.fn(() => "initial"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const first = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select slow" },
    });

    await Promise.resolve();

    const second = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select fresh" },
    });

    await second;

    expect(query).toHaveBeenCalledTimes(1);
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "queryResult",
      payload: expect.objectContaining({
        error:
          "[RapiDB] Cannot execute query while a previous query is still running for this connection.",
      }),
    });
    expect(errorSpy).toHaveBeenCalledWith(
      "[RapiDB] Failed to cancel superseded query execution:",
      expect.objectContaining({
        message: "cancel failed for [REDACTED]",
        stack: expect.stringContaining("cancel failed for [REDACTED]"),
      }),
    );
    expect(errorSpy.mock.calls[0]?.[1].stack).not.toContain(password);

    resolveFirstQuery?.({
      columns: ["q"],
      rows: [{ q: "select slow" }],
      columnMeta: [],
      rowCount: 1,
      executionTimeMs: 1,
    });
    await first;

    errorSpy.mockRestore();
  });

  it("flags schema load failures recorded by the shared schema cache", async () => {
    const apiKey = "synthetic-schema-api-key-11";
    const partialSchema = [{ object: "users" }];
    const connectionManager = createFakeConnectionManager({
      isConnected: vi.fn(() => true),
      getConnectionDiagnosticContext: () => ({ apiKey }),
      getSchemaAsync: vi.fn(async () => partialSchema),
      getSchemaSnapshotState: vi.fn(() => ({
        status: "error",
        error: `permission denied for schema audit: ${apiKey}`,
      })),
    });
    const view = {
      getActiveConnectionId: vi.fn(() => "conn-1"),
      getInitialConnectionId: vi.fn(() => "conn-1"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await controller.handleMessage({
      type: "getSchema",
      payload: { connectionId: "conn-1" },
    });

    expect(connectionManager.getSchemaSnapshotState).toHaveBeenCalledWith(
      "conn-1",
    );
    expect(view.postMessage).toHaveBeenCalledWith({
      type: "schema",
      payload: {
        connectionId: "conn-1",
        schema: partialSchema,
        error: "permission denied for schema audit: [REDACTED]",
      },
    });
  });

  it("redacts a bare secret in schema load rejection logs and the webview error", async () => {
    const password = "synthetic-schema-password-11";
    const schemaError = new Error(`schema failed for ${password}`);
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const connectionManager = createFakeConnectionManager({
      isConnected: vi.fn(() => true),
      getConnectionDiagnosticContext: () => ({ password }),
      getSchemaAsync: vi.fn(async () => {
        throw schemaError;
      }),
    });

    const view = {
      getActiveConnectionId: vi.fn(() => "conn-1"),
      getInitialConnectionId: vi.fn(() => "conn-1"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };

    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    await expect(
      controller.handleMessage({
        type: "getSchema",
        payload: { connectionId: "conn-1" },
      }),
    ).resolves.toBeUndefined();

    expect(view.postMessage).toHaveBeenCalledWith({
      type: "schema",
      payload: {
        connectionId: "conn-1",
        schema: [],
        error: "schema failed for [REDACTED]",
      },
    });
    expect(errorSpy).toHaveBeenCalledExactlyOnceWith(
      "[RapiDB] Failed to load schema:",
      expect.objectContaining({
        message: "schema failed for [REDACTED]",
        stack: expect.stringContaining("schema failed for [REDACTED]"),
      }),
    );
    expect(errorSpy.mock.calls[0]?.[1].stack).not.toContain(password);
    expect(schemaError.message).toContain(password);

    errorSpy.mockRestore();
  });

  it.each([
    "thrown",
  ])("redacts bare query diagnostics without redacting data (%s)", async (mode) => {
    const password = "synthetic-query-password-11";
    const message = `Query failed near ${password}`;
    const driverResult = {
      columns: ["example"],
      columnMeta: [],
      rows: [{ __col_0: password }],
      rowCount: 1,
      executionTimeMs: 1,
      error: message,
    };
    const driver = {
      query: vi.fn(async () => {
        if (mode === "thrown") throw new Error(message);
        return driverResult;
      }),
    };
    formatQueryResult.mockImplementationOnce((result) => result);
    const getConnectionDiagnosticContext = vi.fn(() => ({ password }));
    const manager = createFakeConnectionManager({
      getConnectionDiagnosticContext,
      getConnection: () => ({ type: "pg" }),
      getQueryRowLimit: () => 100,
      isConnected: () => true,
      getDriver: () => driver,
      addToHistory: vi.fn(async () => undefined),
    });
    const view = {
      getActiveConnectionId: () => "other-conn",
      getInitialConnectionId: () => "other-conn",
      getLastQueryResult: () => null,
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn(),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(manager as never, view);

    await controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select 1", connectionId: "conn-1" },
    });

    expect(getConnectionDiagnosticContext).toHaveBeenCalledWith(
      "conn-1",
      driver,
    );
    expect(view.postMessage).toHaveBeenCalledExactlyOnceWith({
      type: "queryResult",
      payload: expect.objectContaining({
        error: "Query failed near [REDACTED]",
        rows: mode === "partial" ? driverResult.rows : [],
      }),
    });
    if (mode === "partial") {
      expect(view.setLastQueryResult).toHaveBeenCalledWith(
        expect.objectContaining({ partial: true, rows: driverResult.rows }),
      );
    }
  });

  it("cancels and invalidates the owned query on connection switch and disposal", async () => {
    let activeConnectionId = "conn-1";
    let resolveQuery: ((value: unknown) => void) | undefined;
    const query = vi.fn(
      () =>
        new Promise((resolve) => {
          resolveQuery = resolve;
        }),
    );
    const driver = {
      query,
      cancellationReasons: [] as string[],
      async cancelCurrentOperation(context?: { reason?: string }) {
        this.cancellationReasons.push(context?.reason ?? "unknown");
      },
    };
    const cancelCurrentOperation = vi.spyOn(driver, "cancelCurrentOperation");
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn((id: string) => ({
        id,
        name: id,
        type: "pg",
        readOnly: false,
      })),
      getDriverCapabilities: vi.fn(() => ({})),
      isConnected: vi.fn(() => true),
      getDriver: vi.fn(() => driver),
      getQueryRowLimit: vi.fn(() => 100),
      addToHistory: vi.fn(async () => undefined),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });
    const view = {
      getActiveConnectionId: vi.fn(() => activeConnectionId),
      getInitialConnectionId: vi.fn(() => "conn-1"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn((id: string) => {
        activeConnectionId = id;
      }),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const first = controller.handleMessage({
      type: "executeQuery",
      payload: {
        queryText: "select slow",
        connectionId: "conn-1",
        operationId: "panel-1:1",
      },
    });
    await Promise.resolve();
    await controller.handleMessage({
      type: "activeConnectionChanged",
      payload: { connectionId: "conn-2" },
    });

    expect(cancelCurrentOperation).toHaveBeenCalledWith(
      expect.objectContaining({
        reason: "superseded",
        connectionId: "conn-1",
      }),
    );
    resolveQuery?.({ columns: [], rows: [], rowCount: 0, executionTimeMs: 1 });
    await first;
    expect(view.postMessage).not.toHaveBeenCalledWith(
      expect.objectContaining({ type: "queryResult" }),
    );

    const second = controller.handleMessage({
      type: "executeQuery",
      payload: {
        queryText: "select slower",
        connectionId: "conn-2",
        operationId: "panel-1:2",
      },
    });
    await Promise.resolve();
    await controller.dispose();
    expect(cancelCurrentOperation).toHaveBeenLastCalledWith(
      expect.objectContaining({
        reason: "lifecycle_shutdown",
        connectionId: "conn-2",
      }),
    );
    expect(driver.cancellationReasons).toEqual([
      "superseded",
      "lifecycle_shutdown",
    ]);
    resolveQuery?.({ columns: [], rows: [], rowCount: 0, executionTimeMs: 1 });
    await second;
  });

  describe("bound target selection", () => {
    function deferred<T>() {
      let resolve!: (value: T) => void;
      let reject!: (reason: Error) => void;
      const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
      });
      return { promise, resolve, reject };
    }

    async function setup() {
      const { currentQueryTargetSessionKey, QueryPanelController } =
        await import("../../src/extension/panels/queryPanelController");
      const connections = ["a", "b", "c"].map((id) => ({
        id,
        name: id,
        type: "pg",
      }));
      const driver = { query: vi.fn(async () => ({ columns: [], rows: [] })) };
      const verification = new Map<string, Promise<boolean>>();
      const manager = createFakeConnectionManager({
        getConnections: () => connections,
        getConnection: (id: string) =>
          connections.find((connection) => connection.id === id),
        initializeConnectionCredentialRevision: (id: string) =>
          verification.get(id),
        getQueryEditorPresentation: () => undefined,
        getQueryRowLimit: () => 100,
        getDriver: () => driver,
        getDriverForQuery: vi.fn(async () => driver),
        isConnected: () => false,
        addToHistory: vi.fn(async () => undefined),
        addBookmark: vi.fn(async () => undefined),
      });
      let activeConnectionId = "a";
      const view = {
        getActiveConnectionId: () => activeConnectionId,
        getInitialConnectionId: () => "a",
        getLastQueryResult: () => null,
        postMessage: vi.fn(),
        setActiveConnectionId: vi.fn((id: string) => {
          activeConnectionId = id;
        }),
        setLastQueryResult: vi.fn(),
        syncTitle: vi.fn(),
      };
      const binding = (id: string) => ({
        connectionId: id,
        sessionKey: currentQueryTargetSessionKey(manager as never, id),
      });
      const controller = new QueryPanelController(
        manager as never,
        view,
        undefined,
        undefined,
        binding("a"),
      );
      const change = (id: string, requestId: string) =>
        controller.handleMessage({
          type: "activeConnectionChanged",
          payload: {
            connectionId: id,
            targetSessionKey: binding(id).sessionKey,
            requestId,
          },
        });
      const run = (id: string, operationId: string) =>
        controller.handleMessage({
          type: "executeQuery",
          payload: {
            connectionId: id,
            targetSessionKey: binding(id).sessionKey,
            operationId,
            queryText: "select 1",
          },
        });
      const replies = () =>
        view.postMessage.mock.calls
          .map(([message]) => message)
          .filter(({ type }) => type === "queryTargetChangeResult")
          .map(({ payload }) => payload);
      return {
        binding,
        change,
        controller,
        driver,
        manager,
        replies,
        run,
        verification,
        view,
      };
    }

    it("does not run or bookmark against the old binding during verification", async () => {
      const {
        binding,
        change,
        controller,
        driver,
        manager,
        replies,
        run,
        verification,
        view,
      } = await setup();
      const preparing = deferred<typeof driver>();
      manager.getDriverForQuery.mockReturnValueOnce(preparing.promise);
      const earlierRun = run("a", "preparing");
      await vi.waitFor(() =>
        expect(manager.getDriverForQuery).toHaveBeenCalledOnce(),
      );

      const credential = deferred<boolean>();
      verification.set("b", credential.promise);
      const switching = change("b", "switch");
      await run("a", "while-pending");
      await controller.handleMessage({
        type: "addBookmark",
        payload: {
          connectionId: "a",
          targetSessionKey: binding("a").sessionKey,
          requestId: "bookmark",
          queryText: "select 1",
        },
      });
      preparing.resolve(driver);
      await earlierRun;
      expect(driver.query).not.toHaveBeenCalled();
      expect(manager.addToHistory).not.toHaveBeenCalled();
      expect(manager.addBookmark).not.toHaveBeenCalled();
      expect(manager.getDriverForQuery).toHaveBeenCalledOnce();
      for (const operationId of ["preparing", "while-pending"]) {
        expect(view.postMessage).toHaveBeenCalledWith({
          type: "queryResult",
          payload: expect.objectContaining({
            operationId,
            connectionId: "a",
            error: expect.stringContaining("Wait for"),
          }),
        });
      }
      expect(view.postMessage).toHaveBeenCalledWith({
        type: "bookmarkSaved",
        payload: {
          requestId: "bookmark",
          ok: false,
          error: expect.stringContaining("Wait for"),
        },
      });
      expect(replies()).toEqual([]);

      credential.resolve(true);
      await switching;
      expect(replies()).toEqual([
        { requestId: "switch", accepted: true, binding: binding("b") },
      ]);
      await run("a", "old-after-confirmation");
      expect(driver.query).not.toHaveBeenCalled();
      await run("b", "confirmed");
      expect(manager.getDriverForQuery).toHaveBeenLastCalledWith(
        "b",
        binding("b").sessionKey,
      );
      expect(driver.query).toHaveBeenCalledOnce();
    });

    it("acknowledges reselecting the confirmed target and supersedes the pending choice", async () => {
      const { binding, change, replies, verification, view } = await setup();
      const older = deferred<boolean>();
      verification.set("b", older.promise);
      const first = change("b", "first");
      await change("a", "back");
      older.resolve(true);
      await first;
      expect(view.setActiveConnectionId).not.toHaveBeenCalled();
      expect(replies()).toEqual([
        { requestId: "back", accepted: true, binding: binding("a") },
      ]);
    });
  });

  it("resolves schema pushes to the pending connection while a switch is in flight", async () => {
    let activeConnectionId = "conn-1";
    let resolveQuery: ((value: unknown) => void) | undefined;
    const cancellations: Array<() => void> = [];
    const driver = {
      query: vi.fn(
        () =>
          new Promise((resolve) => {
            resolveQuery = resolve;
          }),
      ),
      cancelCurrentOperation: vi.fn(
        () =>
          new Promise<void>((resolve) => {
            cancellations.push(resolve);
          }),
      ),
    };
    const connectionManager = createFakeConnectionManager({
      getConnection: vi.fn((id: string) => ({ id, name: id, type: "pg" })),
      getConnections: vi.fn(() => []),
      getQueryEditorPresentation: vi.fn(() => undefined),
      getDriverCapabilities: vi.fn(() => ({})),
      isConnected: vi.fn(() => true),
      getDriver: vi.fn(() => driver),
      getQueryRowLimit: vi.fn(() => 100),
      addToHistory: vi.fn(async () => undefined),
      getSchemaAsync: vi.fn(async () => []),
      getSchemaSnapshotState: vi.fn(() => ({ status: "loaded" })),
    });
    const view = {
      getActiveConnectionId: vi.fn(() => activeConnectionId),
      getInitialConnectionId: vi.fn(() => "conn-1"),
      getLastQueryResult: vi.fn(() => null),
      postMessage: vi.fn(),
      setActiveConnectionId: vi.fn((id: string) => {
        activeConnectionId = id;
      }),
      setLastQueryResult: vi.fn(),
      syncTitle: vi.fn(),
    };
    const { QueryPanelController } = await import(
      "../../src/extension/panels/queryPanelController"
    );
    const controller = new QueryPanelController(
      connectionManager as never,
      view,
    );

    const running = controller.handleMessage({
      type: "executeQuery",
      payload: { queryText: "select slow", connectionId: "conn-1" },
    });
    await vi.waitFor(() => expect(driver.query).toHaveBeenCalledOnce());

    const pendingSwitch = controller.handleMessage({
      type: "activeConnectionChanged",
      payload: { connectionId: "conn-2" },
    });
    await vi.waitFor(() => expect(cancellations).toHaveLength(1));

    controller.handleConnectionsChanged();
    await vi.waitFor(() =>
      expect(connectionManager.getSchemaAsync).toHaveBeenCalledWith("conn-2"),
    );
    expect(connectionManager.getSchemaAsync).not.toHaveBeenCalledWith("conn-1");

    cancellations[0]();
    await pendingSwitch;
    expect(activeConnectionId).toBe("conn-2");

    resolveQuery?.({ columns: [], rows: [], rowCount: 0, executionTimeMs: 1 });
    await running;
  });
});
