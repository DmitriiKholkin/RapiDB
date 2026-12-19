import pgPackage from "pg/package.json";
import { BoundedQueryRows } from "./boundedQueryRows";
import {
  Query,
  type QueryArrayConfig,
  type QueryArrayResult,
} from "./clients/pg";
import type { PostgresCommitsInside } from "./postgres";
import { PostgresQueryResultBudget } from "./postgresQueryResultBudget";

type Result = QueryArrayResult<unknown[]> & {
  parseRow(fields: readonly unknown[]): unknown[];
};
type Completion = (error: Error | null, result?: Result) => void;
export type BoundedPgResultField = {
  name: string;
  dataTypeID?: number;
};
export type BoundedPgResultSet = {
  fields: BoundedPgResultField[];
  rows: unknown[][];
  rowCount: number;
  truncated: boolean;
  truncatedBySize?: boolean;
  completed: boolean;
  partial?: boolean;
};

export const POSTGRES_MAX_RETAINED_RESULT_SETS = 100;
export const POSTGRES_MAX_RETAINED_RESULT_COLUMNS = 4096;

const POSTGRES_AFFECTED_ROW_COMMANDS: ReadonlySet<string> = new Set([
  "INSERT",
  "UPDATE",
  "DELETE",
  "MERGE",
]);

export function addPostgresAffectedRows(
  total: number | undefined,
  result: { command?: string | null; rowCount?: number | null },
): number | undefined {
  if (!result.command || !POSTGRES_AFFECTED_ROW_COMMANDS.has(result.command))
    return total;
  return (total ?? 0) + (result.rowCount ?? 0);
}

const POSTGRES_TRANSACTION_CONTROL_COMMANDS: ReadonlySet<string> = new Set([
  "BEGIN",
  "START",
  "COMMIT",
  "COMMIT PREPARED",
  "ROLLBACK",
  "ROLLBACK PREPARED",
  "SAVEPOINT",
  "RELEASE",
  "PREPARE TRANSACTION",
  "DO",
  "CALL",
]);

export function isPostgresTransactionControlCommand(
  command: string | null | undefined,
): boolean {
  return (
    typeof command === "string" &&
    POSTGRES_TRANSACTION_CONTROL_COMMANDS.has(command.toUpperCase())
  );
}

export interface PostgresSavepointStatement {
  tag: "SAVEPOINT" | "RELEASE" | "ROLLBACK";
  savepoint?: string;
  unreadable?: true;
}

export interface PostgresPreparedStatement {
  action: "prepare" | "commit" | "rollback";
  gid?: string;
}

export interface PostgresScriptStatement {
  hiddenWrite: boolean;
  commitsInside?: PostgresCommitsInside;
  conditional?: "single" | "multi";
  prepared?: PostgresPreparedStatement;
}

const StreamingQueryBase = Query as unknown as new (
  config: QueryArrayConfig,
  callback: Completion,
) => Query<unknown[]> & {
  _result: Result;
  _results: Result | Result[];
  _accumulateRows: boolean | Completion;
  _canceledDueToError: Error | false;
  _checkForMultirow(): void;
  handleCommandComplete(message: { text?: string }, connection: object): void;
  handleError(error: Error, connection: object): void;
  handleReadyForQuery(connection: object): void;
  handleRowDescription(message: unknown): void;
  handleDataRow(message: unknown): void;
};

const SUPPORTED_PG_VERSION = "8.21.0";

function assertStreamingCompatibility(
  query: InstanceType<typeof StreamingQueryBase>,
): void {
  const incompatible = (detail: string): never => {
    throw new Error(
      `[RapiDB] Cannot safely bound PostgreSQL query results: incompatible pg ${pgPackage.version} (${detail}). Expected the JavaScript Query implementation from pg ${SUPPORTED_PG_VERSION}; query was not submitted. No fully buffered fallback is allowed.`,
    );
  };
  if (pgPackage.version !== SUPPORTED_PG_VERSION)
    incompatible("unvalidated version");
  if (query._canceledDueToError !== false)
    incompatible("unexpected parser-error state");
  for (const method of [
    "_checkForMultirow",
    "handleRowDescription",
    "handleDataRow",
    "handleCommandComplete",
    "handleReadyForQuery",
    "submit",
  ]) {
    if (typeof Reflect.get(StreamingQueryBase.prototype, method) !== "function")
      incompatible(`missing Query.${method}`);
  }
  const result = query._result;
  if (
    !result ||
    query._results !== result ||
    !Array.isArray(result.rows) ||
    result.rows.length !== 0 ||
    !Array.isArray(result.fields) ||
    result.fields.length !== 0 ||
    Reflect.get(result, "rowAsArray") !== true ||
    result.command !== null ||
    result.rowCount !== null
  )
    incompatible("unexpected _result/_results shape");
  for (const method of [
    "addFields",
    "parseRow",
    "addRow",
    "addCommandComplete",
  ]) {
    if (typeof Reflect.get(result, method) !== "function")
      incompatible(`missing Result.${method}`);
  }
  try {
    const probe = new StreamingQueryBase(
      { text: "", rowMode: "array" },
      () => {},
    );
    let emitted = 0;
    probe.on("row", () => emitted++);
    probe.handleRowDescription({ fields: [] });
    if (typeof probe._accumulateRows !== "function")
      throw new Error("missing _accumulateRows callback switch");
    probe._accumulateRows = false;
    probe.handleDataRow({ fields: [] });
    if (emitted !== 1 || probe._result.rows.length !== 0)
      throw new Error("_accumulateRows does not disable row buffering");
  } catch (error) {
    incompatible(
      `row-buffering probe failed: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

export class BoundedPostgresQuery extends StreamingQueryBase {
  readonly retained: BoundedQueryRows<unknown[]>;
  readonly resultSets: BoundedPgResultSet[] = [];
  resultSetsTruncated = false;
  affectedRows: number | undefined;
  transactionControl = false;
  committedWork = false;
  transactionSettled = false;
  committedWorkUnclear = false;
  savepointStatements: readonly PostgresSavepointStatement[] | undefined;
  scriptStatements:
    | {
        statements?: readonly PostgresScriptStatement[];
        hiddenWrite: boolean;
        conditionalDdl?: boolean;
      }
    | undefined;
  noticesShowSkips = false;
  readonly preparedTransactions = new Map<
    string | undefined,
    { work: boolean; unclear: boolean }
  >();
  completedStatements = 0;
  private savepointStatementIndex = 0;
  private savepoints: { name: string; work: boolean; unclear: boolean }[] = [];
  private savepointTags = 0;
  private pendingWorkUnclear = false;
  private pendingWork = false;
  private statementReturnsRows = false;
  private activeResultSet: BoundedPgResultSet | undefined;
  private activeResultSetCompleted = false;
  private retainedRowCount = 0;
  private seenResultSetCount = 0;
  private retainedColumnCount = 0;
  private statementSkipped = false;

  constructor(
    text: string,
    values: unknown[],
    limit: number,
    complete: Completion,
    private readonly budget = new PostgresQueryResultBudget(),
  ) {
    super({ text, values, rowMode: "array" }, complete);
    assertStreamingCompatibility(this);
    this.retained = new BoundedQueryRows(limit);
  }

  override handleDataRow(message: { fields: unknown[] }): void {
    const output = this.activeResultSet;
    if (!output || this._canceledDueToError !== false) return;
    let row: unknown[] | undefined;
    if (!output.truncated && this.retainedRowCount < this.retained.limit) {
      const wireBytes = this.budget.wireRowSize(message.fields);
      if (wireBytes === undefined) {
        output.truncatedBySize = true;
      } else {
        let decoded: unknown[];
        try {
          decoded = this._result.parseRow(message.fields);
        } catch (error) {
          this._canceledDueToError = error as Error;
          return;
        }
        if (this.budget.retainRow(decoded, wireBytes)) row = decoded;
        else output.truncatedBySize = true;
      }
    }
    output.rowCount++;
    if (row) {
      this.retained.add(row);
      this.retainedRowCount++;
    } else {
      this.retained.rowCount++;
      output.truncated = true;
    }
  }

  override _checkForMultirow(): void {
    const previous = this._result;
    super._checkForMultirow();
    this._results = this._result;
    if (previous !== this._result) {
      this.retained.reset();
      this.activeResultSet = undefined;
      this.activeResultSetCompleted = false;
    }
  }

  override handleRowDescription(message: unknown): void {
    const fields =
      (message as { fields?: BoundedPgResultField[] }).fields ?? [];
    this.statementReturnsRows = true;
    this.seenResultSetCount++;
    this.activeResultSet = undefined;
    this.activeResultSetCompleted = false;
    if (
      this.seenResultSetCount > POSTGRES_MAX_RETAINED_RESULT_SETS ||
      this.retainedColumnCount + fields.length >
        POSTGRES_MAX_RETAINED_RESULT_COLUMNS ||
      !this.budget.retainFields(fields)
    ) {
      this._checkForMultirow();
      this.resultSetsTruncated = true;
      this._accumulateRows = false;
      return;
    }
    super.handleRowDescription(message);
    const output: BoundedPgResultSet = {
      fields: fields.map(({ name, dataTypeID }) => ({ name, dataTypeID })),
      rows: this.retained.rows,
      rowCount: 0,
      truncated: false,
      completed: false,
    };
    this.resultSets.push(output);
    this.retainedColumnCount += fields.length;
    this.activeResultSet = output;
    this.activeResultSetCompleted = false;
    this._accumulateRows = false;
  }

  handleNotice(notice: {
    severity?: string;
    message?: string;
    where?: string;
  }): void {
    if (
      notice.severity === "NOTICE" &&
      !notice.where &&
      /\b(?:already exists|does not exist)\b.*, skipping$/s.test(
        notice.message ?? "",
      )
    )
      this.statementSkipped = true;
  }

  override handleCommandComplete(
    message: { text?: string },
    connection: object,
  ): void {
    super.handleCommandComplete(message, connection);
    this.affectedRows = addPostgresAffectedRows(
      this.affectedRows,
      this._result,
    );
    this.transactionControl ||= isPostgresTransactionControlCommand(
      message.text ?? this._result.command,
    );
    const tag = message.text ?? this._result.command ?? "";
    const statement = this.completedStatements++;
    const statementInfo = this.scriptStatements?.statements?.[statement];
    const skipped = this.statementSkipped;
    this.statementSkipped = false;
    this.transactionSettled ||=
      tag === "COMMIT" ||
      tag === "COMMIT PREPARED" ||
      tag === "ROLLBACK PREPARED" ||
      tag === "PREPARE TRANSACTION";
    if (tag === "COMMIT") {
      this.committedWork ||= this.pendingWork;
      this.committedWorkUnclear ||= this.pendingWorkUnclear;
      this.endTransaction();
    } else if (tag === "PREPARE TRANSACTION") {
      this.preparedTransactions.set(
        this.preparedGid(statementInfo, "prepare"),
        { work: this.pendingWork, unclear: this.pendingWorkUnclear },
      );
      this.endTransaction();
    } else if (tag === "COMMIT PREPARED" || tag === "ROLLBACK PREPARED") {
      this.settlePrepared(
        tag === "COMMIT PREPARED" ? "commit" : "rollback",
        statementInfo,
      );
    } else if (tag === "SAVEPOINT" || tag === "RELEASE" || tag === "ROLLBACK") {
      this.trackSavepointStatement(tag);
    } else if ((addPostgresAffectedRows(undefined, this._result) ?? 0) > 0) {
      this.pendingWork = true;
    } else if (
      /^(CREATE|ALTER|DROP|TRUNCATE|COMMENT|GRANT|REVOKE|REFRESH|SECURITY LABEL|IMPORT FOREIGN SCHEMA|REASSIGN OWNED)\b/.test(
        tag,
      ) ||
      /^(REINDEX|CLUSTER|ANALYZE)$/.test(tag) ||
      (/^SELECT\b/.test(tag) && !this.statementReturnsRows)
    ) {
      const conditional = this.scriptStatements?.statements
        ? statementInfo?.conditional
        : this.scriptStatements?.conditionalDdl
          ? "multi"
          : undefined;
      if (conditional === undefined || (this.noticesShowSkips && !skipped)) {
        this.pendingWork = true;
      } else if (!(conditional === "single" && this.noticesShowSkips)) {
        this.pendingWorkUnclear = true;
      }
    } else if (
      tag === "DO" ||
      tag === "CALL" ||
      ((/^SELECT\b/.test(tag) || tag === "EXPLAIN") &&
        (this.scriptStatements?.statements
          ? (this.scriptStatements.statements[statement]?.hiddenWrite ?? true)
          : (this.scriptStatements?.hiddenWrite ?? false)))
    ) {
      this.pendingWorkUnclear = true;
    }
    this.statementReturnsRows = false;
    if (this.activeResultSet) {
      const decodedCompletely = this._canceledDueToError === false;
      this.activeResultSetCompleted = decodedCompletely;
      this.activeResultSet.completed = decodedCompletely;
      if (!decodedCompletely) this.activeResultSet.partial = true;
      this.activeResultSet.truncated =
        this.activeResultSet.rowCount > this.activeResultSet.rows.length;
    }
  }

  private preparedGid(
    statement: PostgresScriptStatement | undefined,
    action: PostgresPreparedStatement["action"],
  ): string | undefined {
    return statement?.prepared?.action === action
      ? statement.prepared.gid
      : undefined;
  }

  private settlePrepared(
    action: "commit" | "rollback",
    statement: PostgresScriptStatement | undefined,
  ): void {
    const gid = this.preparedGid(statement, action);
    const prepared =
      gid === undefined ? undefined : this.preparedTransactions.get(gid);
    if (gid !== undefined) this.preparedTransactions.delete(gid);
    if (action === "rollback") return;
    if (prepared) {
      this.committedWork ||= prepared.work;
      this.committedWorkUnclear ||= prepared.unclear;
    } else {
      this.committedWorkUnclear = true;
    }
  }

  private endTransaction(): void {
    this.pendingWork = false;
    this.pendingWorkUnclear = false;
    this.savepoints = [];
    this.savepointTags = 0;
  }

  private trackSavepointStatement(
    tag: PostgresSavepointStatement["tag"],
  ): void {
    const next = this.savepointStatements?.[this.savepointStatementIndex++];
    const statement = next?.tag === tag && !next.unreadable ? next : undefined;
    if (next?.tag !== tag) this.savepointStatements = undefined;
    const name = statement?.savepoint;
    let index = this.savepoints.length - 1;
    while (index >= 0 && this.savepoints[index].name !== name) index--;
    if (tag === "SAVEPOINT") {
      this.savepointTags++;
      if (name !== undefined)
        this.savepoints.push({
          name,
          work: this.pendingWork,
          unclear: this.pendingWorkUnclear,
        });
    } else if (tag === "RELEASE") {
      if (index >= 0) this.savepoints.length = index;
    } else if ((statement && name === undefined) || this.savepointTags === 0) {
      this.endTransaction();
    } else if (index >= 0) {
      const savepoint = this.savepoints[index];
      this.savepoints.length = index + 1;
      this.pendingWork = savepoint.work;
      this.pendingWorkUnclear = savepoint.unclear;
    } else {
      this.pendingWorkUnclear ||= this.pendingWork;
      this.pendingWork = false;
    }
  }

  override handleReadyForQuery(connection: object): void {
    super.handleReadyForQuery(connection);
  }

  override handleError(error: Error, connection: object): void {
    super.handleError(error, connection);
  }

  markIncompleteResultPartial(): void {
    if (this.activeResultSet && !this.activeResultSetCompleted) {
      this.activeResultSet.partial = true;
    }
  }

  markAllResultSetsPartial(): void {
    for (const resultSet of this.resultSets) resultSet.partial = true;
  }

  get hasRecoverableResult(): boolean {
    return this.resultSets.some(
      (resultSet) => resultSet.completed || resultSet.rowCount > 0,
    );
  }

  get currentResult(): Result {
    return this._result;
  }
}
