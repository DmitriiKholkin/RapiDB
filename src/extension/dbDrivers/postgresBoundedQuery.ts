import pgPackage from "pg/package.json";
import { BoundedQueryRows } from "./boundedQueryRows";
import {
  DatabaseError,
  Query,
  type QueryArrayConfig,
  type QueryArrayResult,
} from "./clients/pg";
import type { PostgresCommitsInside } from "./postgres";
import { PostgresQueryResultBudget } from "./postgresQueryResultBudget";
import type { TableSource } from "./types";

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

export interface PortalConnection {
  parse(options: { text: string; name: string; types: unknown[] }): void;
  bind(options: { portal: string; statement: string; values: unknown[] }): void;
  execute(options: { portal: string; rows: number }): void;
  close(options: { type: "P"; name: string }): void;
  flush(): void;
  sync(): void;
}

/**
 * "stop": the statement is pure by its text; stop after the probe row.
 * "verify-table": a `SELECT * FROM name`; stop only if the relation the
 * server resolved (RowDescription table OID, locked by the open portal) is a
 * plain heap table.
 */
export type PostgresPortalLimit = "stop" | "verify-table";

const SAMPLE_CHECK_PORTAL = "rapidb_sample_check";

// Read while the suspended portal holds ACCESS SHARE on the relation: RLS,
// rules, kind and column changes need stronger locks. User-defined types run
// their own output functions; a virtual generated column is an expression.
// relam 2 is heap; before PostgreSQL 12 a table is always heap and has 0.
function plainHeapTableSql(oid: number): string {
  return `SELECT c.relkind = 'r' AND NOT c.relrowsecurity AND NOT c.relhasrules
  AND NOT c.relhassubclass AND c.relam IN (0, 2)
  AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_attribute a
    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      AND (a.atttypid >= 16384 OR pg_catalog.to_jsonb(a)->>'attgenerated' = 'v'))
FROM pg_catalog.pg_class c WHERE c.oid = ${oid}`;
}

// What the name means now: the same condition as `reusable` of the described
// columns, which may be older. User-defined types start at OID 16384.
const PLAIN_TABLE_BY_NAME_SQL = `SELECT c.relkind = 'r' AND NOT c.relrowsecurity AND NOT c.relhasrules
  AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_attribute a
    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      AND a.atttypid >= 16384)
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2`;

const StreamingQueryBase = Query as unknown as new (
  config: QueryArrayConfig,
  callback: Completion,
) => Omit<Query<unknown[]>, "submit"> & {
  _result: Result;
  _results: Result | Result[];
  _accumulateRows: boolean | Completion;
  _canceledDueToError: Error | false;
  _checkForMultirow(): void;
  queryMode?: string;
  _getRows(connection: PortalConnection, rows?: number): void;
  handlePortalSuspended(connection: PortalConnection): void;
  handleCommandComplete(message: { text?: string }, connection: object): void;
  handleError(error: Error, connection: object): void;
  handleReadyForQuery(connection: object): void;
  handleRowDescription(message: unknown): void;
  handleDataRow(message: unknown): void;
  submit(connection: object): Error | null;
};

const SUPPORTED_PG_VERSION = "8.21.0";

/** What the query classes below need of pg but its API does not promise. */
function findProtocolIncompatibility(): string | undefined {
  if (pgPackage.version !== SUPPORTED_PG_VERSION) return "unvalidated version";
  for (const method of [
    "_checkForMultirow",
    "_getRows",
    "handlePortalSuspended",
    "handleRowDescription",
    "handleDataRow",
    "handleCommandComplete",
    "handleError",
    "handleReadyForQuery",
    "submit",
  ]) {
    if (typeof Reflect.get(StreamingQueryBase.prototype, method) !== "function")
      return `missing Query.${method}`;
  }
  const query = new StreamingQueryBase(
    { text: "", rowMode: "array" },
    () => {},
  );
  if (query._canceledDueToError !== false)
    return "unexpected parser-error state";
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
    return "unexpected _result/_results shape";
  for (const method of [
    "addFields",
    "parseRow",
    "addRow",
    "addCommandComplete",
  ]) {
    if (typeof Reflect.get(result, method) !== "function")
      return `missing Result.${method}`;
  }
  try {
    let emitted = 0;
    query.on("row", () => emitted++);
    query.handleRowDescription({ fields: [] });
    if (typeof query._accumulateRows !== "function")
      throw new Error("missing _accumulateRows callback switch");
    query._accumulateRows = false;
    query.handleDataRow({ fields: [] });
    if (emitted !== 1 || query._result.rows.length !== 0)
      throw new Error("_accumulateRows does not disable row buffering");
  } catch (error) {
    return `row-buffering probe failed: ${error instanceof Error ? error.message : String(error)}`;
  }
  try {
    // The classes add their own messages in _getRows(), before the Sync.
    const sent: string[] = [];
    const record = (message: string) => () => void sent.push(message);
    const probe = new StreamingQueryBase(
      { text: "SELECT", rowMode: "array" },
      () => {},
    );
    probe.queryMode = "extended";
    probe._getRows = record("_getRows");
    probe.submit({
      stream: {},
      parsedStatements: {},
      parse: record("parse"),
      bind: record("bind"),
      describe: record("describe"),
      query: record("query"),
      sync: record("sync"),
    });
    if (sent.join() !== "parse,bind,describe,_getRows")
      throw new Error(`submit() sent ${sent.join()}`);
  } catch (error) {
    return `extended-protocol probe failed: ${error instanceof Error ? error.message : String(error)}`;
  }
  return undefined;
}

let protocolIncompatibility: { detail: string | undefined } | undefined;

/**
 * Why the query classes below cannot run on the loaded pg, if so. Checked
 * once: the library does not change while it is loaded.
 */
export function postgresProtocolIncompatibility(): string | undefined {
  protocolIncompatibility ??= { detail: findProtocolIncompatibility() };
  const { detail } = protocolIncompatibility;
  return (
    detail &&
    `incompatible pg ${pgPackage.version} (${detail}). Expected the JavaScript Query implementation from pg ${SUPPORTED_PG_VERSION}. Install that version, or check postgresBoundedQuery.ts and postgresSessionCancel.ts against the new one and update SUPPORTED_PG_VERSION.`
  );
}

function assertProtocolCompatibility(): void {
  const incompatibility = postgresProtocolIncompatibility();
  if (incompatibility)
    throw new Error(
      `[RapiDB] Cannot safely bound PostgreSQL query results: ${incompatibility} The query was not submitted. No fully buffered fallback is allowed.`,
    );
}

/**
 * A generated table read with a check of its relation in the same round trip.
 * Both run before one Sync, so in one transaction: the read still holds its
 * lock on the relation, and replacing the table or adding row security or a
 * rule waits for a stronger one. The check therefore describes what was read.
 */
export class CheckedPostgresTableRead extends StreamingQueryBase {
  plainTable = false;
  private readCompleted = false;

  constructor(
    text: string,
    values: unknown[],
    private readonly source: TableSource,
    complete: Completion,
  ) {
    super({ text, values, rowMode: "array" }, complete);
    assertProtocolCompatibility();
    this.queryMode = "extended";
  }

  override _getRows(connection: PortalConnection): void {
    connection.execute({ portal: "", rows: 0 });
    connection.parse({ text: PLAIN_TABLE_BY_NAME_SQL, name: "", types: [] });
    connection.bind({
      portal: "",
      statement: "",
      values: [this.source.schema, this.source.table],
    });
    connection.execute({ portal: "", rows: 0 });
    connection.sync();
  }

  override handleDataRow(message: { fields: unknown[] }): void {
    if (this.readCompleted) this.plainTable = message.fields[0] === "t";
    else super.handleDataRow(message);
  }

  override handleCommandComplete(
    message: { text?: string },
    connection: object,
  ): void {
    if (this.readCompleted) return;
    super.handleCommandComplete(message, connection);
    this.readCompleted = true;
  }
}

const MAX_TIMER_MS = 2 ** 31 - 1;

/**
 * DISCARD ALL and `setting` before one Sync, so in one round trip. DISCARD ALL
 * comes first because the server refuses it inside a transaction.
 */
export class PostgresSessionReset extends StreamingQueryBase {
  /** pg's own time limit for this query; it reads it in Client.query(). */
  query_timeout?: number;
  private sent = false;

  constructor(
    private readonly setting: string,
    complete: Completion,
  ) {
    super({ text: "DISCARD ALL", rowMode: "array" }, complete);
    assertProtocolCompatibility();
    this.queryMode = "extended";
  }

  /**
   * Sends it now, behind a statement the server has not answered yet. The
   * client must still queue this query, to receive the answer. The server
   * answers the earlier statement by itself, whatever becomes of this one.
   *
   * From here on the client must not get another statement before this one is
   * answered. pg must not time it out either: it would drop the query from its
   * queue and give the answer to the next one. The caller limits the wait and
   * then discards the client.
   */
  sendAhead(connection: PortalConnection): void {
    super.submit(connection);
    this.sent = true;
    this.query_timeout = MAX_TIMER_MS;
  }

  override submit(connection: object): Error | null {
    return this.sent ? null : super.submit(connection);
  }

  override _getRows(connection: PortalConnection): void {
    connection.execute({ portal: "", rows: 0 });
    connection.parse({ text: this.setting, name: "", types: [] });
    connection.bind({ portal: "", statement: "", values: [] });
    connection.execute({ portal: "", rows: 0 });
    connection.sync();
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
  private portalLimit: PostgresPortalLimit | undefined;
  private portalSynced = false;
  private portalCheck: "idle" | "running" | "plain" = "idle";
  private sourceTable: number | undefined;
  stoppedEarly = false;

  constructor(
    text: string,
    values: unknown[],
    limit: number,
    complete: Completion,
    private readonly budget = new PostgresQueryResultBudget(),
  ) {
    super({ text, values, rowMode: "array" }, complete);
    assertProtocolCompatibility();
    this.retained = new BoundedQueryRows(limit);
  }

  /** Only for a single statement without parameters. */
  limitPortal(mode: PostgresPortalLimit): void {
    this.queryMode = "extended";
    this.portalLimit = mode;
  }

  private syncPortal(connection: PortalConnection): void {
    this.portalSynced = true;
    connection.sync();
  }

  override _getRows(connection: PortalConnection, rows?: number): void {
    if (!this.portalLimit) {
      super._getRows(connection, rows);
      return;
    }
    // Leave pg's `rows` unset so CommandComplete does not send a Sync of its
    // own; this class sends exactly one.
    connection.execute({ portal: "", rows: this.retained.limit + 1 });
    if (this.portalLimit === "stop") {
      connection.close({ type: "P", name: "" });
      this.syncPortal(connection);
    } else {
      connection.flush();
    }
  }

  override handlePortalSuspended(connection: PortalConnection): void {
    if (!this.portalLimit) {
      super.handlePortalSuspended(connection);
      return;
    }
    if (this.portalLimit === "stop") {
      this.stopPortal();
      return;
    }
    const table = this.sourceTable;
    if (table === undefined) {
      this.drainPortal(connection);
      return;
    }
    // The unnamed portal survives a Parse of the unnamed statement.
    this.portalCheck = "running";
    connection.parse({ text: plainHeapTableSql(table), name: "", types: [] });
    connection.bind({ portal: SAMPLE_CHECK_PORTAL, statement: "", values: [] });
    connection.execute({ portal: SAMPLE_CHECK_PORTAL, rows: 0 });
    connection.flush();
  }

  private drainPortal(connection: PortalConnection): void {
    connection.execute({ portal: "", rows: 0 });
    this.syncPortal(connection);
  }

  private stopPortal(): void {
    this.stoppedEarly = true;
    if (this.activeResultSet && this._canceledDueToError === false) {
      this.activeResultSet.completed = this.activeResultSetCompleted = true;
      this.activeResultSet.rowCount = this.activeResultSet.rows.length;
    }
  }

  override handleDataRow(message: { fields: unknown[] }): void {
    if (this.portalCheck !== "idle") {
      if (message.fields[0] === "t") this.portalCheck = "plain";
      return;
    }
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
      (message as { fields?: (BoundedPgResultField & { tableID?: number })[] })
        .fields ?? [];
    const tables = new Set(fields.map((field) => field.tableID));
    const [table] = tables;
    this.sourceTable =
      tables.size === 1 && Number.isSafeInteger(table) && table !== 0
        ? table
        : undefined;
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
    const portal = connection as PortalConnection;
    if (this.portalCheck !== "idle") {
      const plain = this.portalCheck === "plain";
      this.portalCheck = "idle";
      portal.close({ type: "P", name: SAMPLE_CHECK_PORTAL });
      if (plain) {
        portal.close({ type: "P", name: "" });
        this.syncPortal(portal);
        this.stopPortal();
      } else {
        this.drainPortal(portal);
      }
      return;
    }
    super.handleCommandComplete(message, connection);
    if (this.portalLimit && !this.portalSynced) this.syncPortal(portal);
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
    // Without a Sync the server keeps skipping messages and never sends
    // ReadyForQuery, so the connection would hang.
    if (
      this.portalLimit &&
      !this.portalSynced &&
      error instanceof DatabaseError
    ) {
      this.portalCheck = "idle";
      this.syncPortal(connection as PortalConnection);
    }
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
