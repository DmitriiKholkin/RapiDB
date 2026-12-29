import type { OperationCancellationContext } from "../../shared/safetyContracts";
import { ConnectionLossError } from "../utils/connectionLoss";
import { sqlReadOnlyQueryGuard } from "../utils/readOnlyGuards";
import { SQLiteCoreDriver } from "./sqliteCore";
import {
  type SQLitePrivateReads,
  SQLiteWorkerClient,
} from "./sqliteWorkerClient";
import type {
  SQLiteWorkerConfig,
  SQLiteWorkerMethod,
} from "./sqliteWorkerProtocol";
import {
  type DriverTimeoutSettingsProvider,
  isGeneratedTableSelect,
} from "./timeout";
import {
  type QueryExecutionOptions,
  type QueryResult,
  TABLE_PROJECTION,
  type TransactionContext,
  type TransactionOperation,
  type TransactionOptions,
} from "./types";

const SQLITE_PROCESS_STOPPED =
  "The SQLite execution process stopped unexpectedly.";

export class SQLiteDriver extends SQLiteCoreDriver {
  readonly driverTimeoutsManagedInternally = true;
  private readonly worker: SQLiteWorkerClient;
  constructor(
    private readonly connectionConfig: SQLiteWorkerConfig,
    settings?: DriverTimeoutSettingsProvider,
    privateReads?: SQLitePrivateReads,
  ) {
    super(connectionConfig, settings);
    this.worker = new SQLiteWorkerClient(
      connectionConfig.readOnly === true &&
        connectionConfig.filePath !== ":memory:"
        ? privateReads
        : undefined,
    );
    this.worker.onDidStopUnexpectedly((error) =>
      this.connectionLoss.report(
        new ConnectionLossError(
          SQLITE_PROCESS_STOPPED,
          error instanceof Error ? error.message : String(error),
          { cause: error },
        ),
      ),
    );
  }
  override connect(): Promise<void> {
    if (!this.connectionConfig.filePath)
      return Promise.reject(new Error("[RapiDB] SQLite requires a filePath"));
    return this.worker.open(
      this.connectionConfig,
      this.getConnectionTimeoutMs(),
    );
  }
  override disconnect(): Promise<void> {
    return this.worker.close();
  }
  override isConnected(): boolean {
    return this.worker.connected;
  }
  isProcessRunning(): boolean {
    return this.worker.running;
  }
  getAutomaticReconnectBlockReason(): string | undefined {
    if (!this.worker.sessionLost) return undefined;
    const recovery =
      this.connectionConfig.filePath === ":memory:"
        ? "This starts a new empty in-memory database."
        : "File data is retained, but ATTACH, temporary tables and session state must be recreated; refresh data before retrying mutations.";
    return `[RapiDB] SQLite session was lost. Automatic reconnect is disabled. Use Connect to reconnect explicitly. ${recovery}`;
  }
  cancelCurrentOperation(
    context?: OperationCancellationContext,
  ): Promise<void> {
    return this.worker.cancel(context);
  }
  private call<M extends SQLiteWorkerMethod>(
    method: M,
    args: Parameters<SQLiteCoreDriver[M]>,
  ): ReturnType<SQLiteCoreDriver[M]> {
    return this.worker.call(
      method,
      args,
      this.getDbOperationTimeoutMs(),
    ) as ReturnType<SQLiteCoreDriver[M]>;
  }
  override listDatabases() {
    return this.call("listDatabases", []);
  }
  override listSchemas(...args: Parameters<SQLiteCoreDriver["listSchemas"]>) {
    return this.call("listSchemas", args);
  }
  override listObjects(...args: Parameters<SQLiteCoreDriver["listObjects"]>) {
    return this.call("listObjects", args);
  }
  override getSQLiteAttachmentTarget(
    ...args: Parameters<SQLiteCoreDriver["getSQLiteAttachmentTarget"]>
  ) {
    return this.call("getSQLiteAttachmentTarget", args);
  }
  override describeTable(
    ...args: Parameters<SQLiteCoreDriver["describeTable"]>
  ) {
    return this.call("describeTable", args);
  }
  override describeTables(
    ...args: Parameters<SQLiteCoreDriver["describeTables"]>
  ) {
    return this.call("describeTables", args);
  }
  override getErdRelations(
    ...args: Parameters<SQLiteCoreDriver["getErdRelations"]>
  ) {
    return this.call("getErdRelations", args);
  }
  override describeColumns(
    ...args: Parameters<SQLiteCoreDriver["describeColumns"]>
  ) {
    return this.call("describeColumns", args);
  }
  override describeSQLiteAttachmentColumns(
    ...args: Parameters<SQLiteCoreDriver["describeSQLiteAttachmentColumns"]>
  ) {
    return this.call("describeSQLiteAttachmentColumns", args);
  }
  override getIndexes(...args: Parameters<SQLiteCoreDriver["getIndexes"]>) {
    return this.call("getIndexes", args);
  }
  override getForeignKeys(
    ...args: Parameters<SQLiteCoreDriver["getForeignKeys"]>
  ) {
    return this.call("getForeignKeys", args);
  }
  override async getConstraints(
    ...[database, schema, table, inputs]: Parameters<
      SQLiteCoreDriver["getConstraints"]
    >
  ) {
    // Promises do not cross the worker boundary.
    const [columns, indexes, foreignKeys] = await Promise.all([
      inputs?.columns,
      inputs?.indexes,
      inputs?.foreignKeys,
    ]);
    return this.call("getConstraints", [
      database,
      schema,
      table,
      inputs && { columns, indexes, foreignKeys },
    ]);
  }
  override getTriggers(...args: Parameters<SQLiteCoreDriver["getTriggers"]>) {
    return this.call("getTriggers", args);
  }
  override getConstraintDDL(
    ...args: Parameters<SQLiteCoreDriver["getConstraintDDL"]>
  ) {
    return this.call("getConstraintDDL", args);
  }
  override getIndexDDL(...args: Parameters<SQLiteCoreDriver["getIndexDDL"]>) {
    return this.call("getIndexDDL", args);
  }
  override getTriggerDDL(
    ...args: Parameters<SQLiteCoreDriver["getTriggerDDL"]>
  ) {
    return this.call("getTriggerDDL", args);
  }
  override getCreateTableDDL(
    ...args: Parameters<SQLiteCoreDriver["getCreateTableDDL"]>
  ) {
    return this.call("getCreateTableDDL", args);
  }
  override getObjectDefinition(
    ...args: Parameters<SQLiteCoreDriver["getObjectDefinition"]>
  ) {
    return this.call("getObjectDefinition", args);
  }
  override getRoutineDefinition(
    ...args: Parameters<SQLiteCoreDriver["getRoutineDefinition"]>
  ) {
    return this.call("getRoutineDefinition", args);
  }
  override query(
    sql: string,
    params?: unknown[],
    context?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    const { signal, ...workerContext } = context ?? {};
    return this.worker.call(
      "query",
      [
        sql,
        params,
        // Symbols do not cross the worker boundary.
        context
          ? {
              ...workerContext,
              ...(context[TABLE_PROJECTION] === "page"
                ? { sqliteStorage: true }
                : {}),
            }
          : undefined,
      ],
      this.getDbOperationTimeoutMs(),
      context?.requestToken,
      signal,
      context?.deadline,
      signal !== undefined && sqlReadOnlyQueryGuard(sql, "sqlite").allowed,
      isGeneratedTableSelect(context),
    );
  }
  override runTransaction(
    operations: TransactionOperation[],
    context?: TransactionContext,
    scope?: TransactionOptions,
  ): Promise<void> {
    return this.worker.call(
      "runTransaction",
      [operations, undefined, scope],
      this.getDbOperationTimeoutMs(),
      undefined,
      context?.signal,
      context?.deadline,
    );
  }
}
