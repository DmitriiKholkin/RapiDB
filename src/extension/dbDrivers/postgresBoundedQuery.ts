import { Query, type QueryArrayConfig, type QueryArrayResult } from "pg";
import pgPackage from "pg/package.json";
import { BoundedQueryRows } from "./boundedQueryRows";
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

// Command tags count only the top-level statement (never trigger work), so a
// script's DML total is the sum of its DML tags; SELECT/SHOW tags are skipped.
export function addPostgresAffectedRows(
  total: number | undefined,
  result: { command?: string | null; rowCount?: number | null },
): number | undefined {
  if (!result.command || !POSTGRES_AFFECTED_ROW_COMMANDS.has(result.command))
    return total;
  return (total ?? 0) + (result.rowCount ?? 0);
}

// Tags (their first word) of statements that start, end or roll back a
// transaction or part of one (END and ABORT report COMMIT and ROLLBACK),
// and of DO and CALL, whose code
// can do so too. After one of them, a DML tag can count rows that were
// rolled back.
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

/**
 * A SAVEPOINT, RELEASE or ROLLBACK statement of a script, by the tag its
 * completion reports. `savepoint` is the name it gives (as PostgreSQL
 * compares it); a ROLLBACK without one ends the transaction. `unreadable`:
 * RapiDB could not read which savepoint the statement names.
 */
export interface PostgresSavepointStatement {
  tag: "SAVEPOINT" | "RELEASE" | "ROLLBACK";
  savepoint?: string;
  unreadable?: true;
}

/** A PREPARE TRANSACTION, COMMIT PREPARED or ROLLBACK PREPARED statement. */
export interface PostgresPreparedStatement {
  action: "prepare" | "commit" | "rollback";
  /** The transaction identifier, where RapiDB could read it. */
  gid?: string;
}

/** What RapiDB read of one statement of a script (postgresScriptStatements). */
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
  /** Whether a statement's tag is one of transaction control. */
  transactionControl = false;
  committedWork = false;
  /**
   * A statement that ends or settles a transaction completed: COMMIT (or
   * END), or COMMIT/ROLLBACK PREPARED and PREPARE TRANSACTION. Without one,
   * nothing a script did can have been committed before its end.
   */
  transactionSettled = false;
  /**
   * Whether a COMMIT may have committed work: RapiDB could not tell what a
   * ROLLBACK before it undid (see `savepointStatements`).
   */
  committedWorkUnclear = false;
  /**
   * The script's SAVEPOINT, RELEASE and ROLLBACK statements, in order: the
   * nth such tag completes the nth of them (no other statement reports these
   * tags). ROLLBACK TO SAVEPOINT reports the tag ROLLBACK as well, and undoes
   * only the work done after the savepoint.
   */
  savepointStatements: readonly PostgresSavepointStatement[] | undefined;
  /**
   * The script's statements, in order (see postgresScriptStatements): which
   * can write under a SELECT or EXPLAIN tag. Where they are not known, any
   * statement of such a script can (`hiddenWrite`).
   */
  scriptStatements:
    | {
        statements?: readonly PostgresScriptStatement[];
        hiddenWrite: boolean;
        conditionalDdl?: boolean;
      }
    | undefined;
  /**
   * Whether the session receives NOTICEs, in English, for the whole script:
   * then a DDL statement with IF [NOT] EXISTS that skipped its work says so
   * ("…, skipping"), and one that did not did its work. Set by the caller,
   * which also passes on the session's notices (handleNotice).
   */
  noticesShowSkips = false;
  /**
   * Transactions PREPARE TRANSACTION left prepared that no later COMMIT or
   * ROLLBACK PREPARED of the script settled, by identifier (undefined where
   * RapiDB could not read it), with the work each holds. They outlive the
   * session, holding their locks.
   */
  readonly preparedTransactions = new Map<
    string | undefined,
    { work: boolean; unclear: boolean }
  >();
  /** The statements PostgreSQL completed (one CommandComplete each). */
  completedStatements = 0;
  private savepointStatementIndex = 0;
  /** The open transaction's savepoints, with whether work preceded each. */
  private savepoints: { name: string; work: boolean; unclear: boolean }[] = [];
  private savepointTags = 0;
  private pendingWorkUnclear = false;
  private pendingWork = false;
  /** Whether the statement now running described a result set. */
  private statementReturnsRows = false;
  private activeResultSet: BoundedPgResultSet | undefined;
  private activeResultSetCompleted = false;
  private retainedRowCount = 0;
  private seenResultSetCount = 0;
  private retainedColumnCount = 0;
  /** Whether the running statement reported that it skipped its work. */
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
        // Match pg's parser-error handling, which reports the error at
        // ReadyForQuery. A size limit is NOT a parser/execution error.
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
      // Keep a prefix in each set. Drain/count subsequent rows and continue
      // executing the script without decoding data that won't be displayed.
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

  /**
   * A NOTICE the session received while the script ran. Only the statement's
   * own skip notice counts ('relation "x" already exists, skipping', 'table
   * "x" does not exist, skipping'): that one has no context (live-checked).
   * A notice of code
   * the statement ran (a function, trigger or event trigger, also its own
   * IF [NOT] EXISTS DDL) carries the context it was raised in.
   */
  handleNotice(notice: {
    severity?: string;
    message?: string;
    where?: string;
  }): void {
    if (
      notice.severity === "NOTICE" &&
      !notice.where &&
      // Also 'operator class "x" does not exist for access method "y", …'.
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
      // REINDEX, CLUSTER and ANALYZE of one table or index run in the
      // transaction (a COMMIT keeps the rebuilt index or table, the
      // statistics).
      /^(REINDEX|CLUSTER|ANALYZE)$/.test(tag) ||
      // CREATE TABLE … AS, SELECT … INTO and CREATE MATERIALIZED VIEW report
      // a SELECT tag, but describe no result set.
      (/^SELECT\b/.test(tag) && !this.statementReturnsRows)
    ) {
      // DDL with IF [NOT] EXISTS reports its tag also where it skipped its
      // work; only its NOTICE tells.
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
      // What DO and CALL changed, and what a data-modifying WITH under a
      // SELECT or an EXPLAIN ANALYZE wrote, no tag counts.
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

  /**
   * COMMIT PREPARED commits the work of the transaction it names: work the
   * script prepared, or work RapiDB did not see (prepared before the script
   * or under an identifier it could not read). ROLLBACK PREPARED undoes it.
   */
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
    // Past a statement that does not match, the rest cannot be matched.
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
    } else if (
      (statement && name === undefined) ||
      // ROLLBACK TO needs a savepoint of the transaction.
      this.savepointTags === 0
    ) {
      this.endTransaction();
    } else if (index >= 0) {
      // Work done before the savepoint stays in the transaction.
      const savepoint = this.savepoints[index];
      this.savepoints.length = index + 1;
      this.pendingWork = savepoint.work;
      this.pendingWorkUnclear = savepoint.unclear;
    } else {
      // A rollback of the whole transaction, or to a savepoint RapiDB could
      // not follow: what of the transaction's work stays is not known.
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
