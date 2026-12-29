import { randomUUID } from "node:crypto";
import * as mssql from "mssql";
import { normalizeConnectionTlsConfig } from "../../shared/connectionConfig";
import type { DdlOnlyDbObjectKind } from "../../shared/dbObjectKinds";
import {
  isMssqlSqlVariantPrimaryKeyColumn,
  isMssqlSqlVariantPrimaryKeyValue,
  mssqlSqlVariantKeyChangeMessage,
} from "../../shared/mssqlSqlVariantRowIdentity";
import { isMssqlQueryDatabase } from "../../shared/queryDatabaseTarget";
import type { OperationCancellationContext } from "../../shared/safetyContracts";
import { MSSQL_GO_LINE_SOURCE } from "../../shared/sqlScriptSeparators";
import type { QueryResultSet } from "../../shared/webviewContracts";
import type { ConnectionConfig } from "../connectionManager";
import {
  getMssqlServerName,
  getSshTcpForwardTransport,
} from "../driverRuntimeConfig";
import { normalizeUnknownError } from "../utils/errorHandling";
import { logger } from "../utils/logger";
import {
  type MssqlReadSource,
  singleReadOnlySelect,
} from "../utils/singleReadOnlySelect";
import { scanSqlForCap } from "../utils/sqlStatementScan";
import {
  BaseDBDriver,
  baseTypeName,
  formatDatetimeForDisplay,
  hasExplicitTimezone,
  invalidTypedFilterValueError,
  isComparisonFilterOperator,
  isoToLocalDateStr,
  isTemporalCategory,
  normalizeSqlDatetimeOffsetSpacing,
} from "./BaseDBDriver";
import { queryCollectionLimit, sampledResult } from "./boundedQueryRows";
import { closeDriverResource, createTimeoutRecycler } from "./driverCleanup";
import { type ErdRelationRow, groupErdRelations } from "./erdRelations";
import { exactNumericFilterLiteral } from "./exactNumericFilter";
import {
  hasNumericFilterOperands,
  singlePrecisionFilterNumber,
} from "./filterOperands";
import {
  interruptedAfterCommitFields,
  interruptedAfterCommitReport,
} from "./interruptedWriteReport";
import { literalContainsPattern } from "./literalContains";
import {
  getMetadataContext,
  withMetadataResource,
} from "./metadataCancellation";
import {
  MssqlAffectedRows,
  type MssqlCompletionCount,
} from "./mssqlAffectedRows";
import {
  isMssqlDmlCompletion,
  isMssqlNonDmlCompletion,
  type MssqlCompletionEvent,
  type MssqlStatementCompletionMetadata,
  omitsMssqlRowCount,
} from "./mssqlCompletionMetadata";
import { mssqlInsertGuard } from "./mssqlInsertGuard";
import { MssqlQuerySession } from "./mssqlQuerySession";
import {
  mssqlSqlVariantDisplayExpression,
  mssqlSqlVariantPrimaryKeyExpression,
} from "./mssqlSqlVariantIdentity";
import {
  MutationNotExecutedError,
  mutationNotSent,
} from "./mutationExecutionState";
import {
  isMssqlTriggerEndedTransaction,
  isServerReportedQueryError,
  MSSQL_TRIGGER_ENDED_TRANSACTION,
  markQueryNotSent,
  OpenTransactionRolledBackError,
  reportedQueryErrorOf,
  withReportedQueryError,
} from "./queryErrorOutcome";
import { markRequestRefusal } from "./requestRefusal";

const MSSQL_SAVE_TRANSACTION_COMMAND = 0xd6;
const MSSQL_SET_OPTION_COMMANDS = new Set([0xb9, 0xba]);
const MSSQL_NON_WRITING_COMMANDS = new Set([
  ...MSSQL_SET_OPTION_COMMANDS,
  0xc0,
  0xe2,
  0xf7,
  MSSQL_SAVE_TRANSACTION_COMMAND,
]);
const MSSQL_ROLLBACK_COMMAND = 0xd2;
const MSSQL_COMMIT_COMMAND = 0xd5;
const MSSQL_EXECUTE_COMMAND = 0xe0;

type MssqlPendingWork = { dml: boolean; other: boolean; unclear: boolean };
type MssqlWorkState = {
  keptDml: boolean;
  keptOther: boolean;
  keptUnclear: boolean;
  pendingDml: boolean;
  pendingOther: boolean;
  pendingUnclear: boolean;
  savepoints: MssqlPendingWork[];
  wasInTransaction: boolean;
  rolledBackSince: boolean;
  ranProcedure: boolean;
};

class MssqlWriteWork {
  private keptDml = false;
  private keptOther = false;
  private keptUnclear = false;
  private pendingDml = false;
  private pendingOther = false;
  private pendingUnclear = false;
  private savepoints: MssqlPendingWork[] = [];
  private wasInTransaction = false;
  private rolledBackSince = false;
  private rollbackUnexplained = false;
  private rolledBackAtError = false;
  private beforeNested: MssqlWorkState | undefined;
  private nestedEndedTransaction = false;
  private beforeAbortedStatement: MssqlWorkState | undefined;
  openAtError = false;
  ranProcedure = false;

  constructor(
    private readonly inTransaction: () => boolean,
    private readonly editorExecution: boolean,
  ) {}

  get rolledBackTransaction(): boolean {
    return this.rolledBackAtError || this.rollbackUnexplained;
  }

  rolledBack(): void {
    this.pendingDml = false;
    this.pendingOther = false;
    this.pendingUnclear = false;
    this.savepoints = [];
    this.rolledBackSince = true;
    this.rollbackUnexplained = true;
    if (this.beforeNested) {
      Object.assign(this.beforeNested, {
        pendingDml: false,
        pendingOther: false,
        pendingUnclear: false,
        savepoints: [],
        rolledBackSince: true,
      });
    }
  }

  failedInProcedure(): void {
    this.ranProcedure = true;
    this.keptUnclear = true;
  }

  failed(nested: boolean, undoNested: boolean): void {
    if (!nested) {
      const before = undoNested ? this.beforeNested : undefined;
      if (before && !this.nestedEndedTransaction) this.restore(before);
      this.beforeAbortedStatement = this.nestedEndedTransaction
        ? before
        : undefined;
      this.beforeNested = undefined;
      this.nestedEndedTransaction = false;
    }
    this.rolledBackAtError ||= this.rollbackUnexplained;
    this.rollbackUnexplained = false;
    this.openAtError ||= this.inTransaction();
  }

  undoAbortedStatement(): void {
    if (this.beforeAbortedStatement) this.restore(this.beforeAbortedStatement);
    this.beforeAbortedStatement = undefined;
  }

  private snapshot(): MssqlWorkState {
    return {
      keptDml: this.keptDml,
      keptOther: this.keptOther,
      keptUnclear: this.keptUnclear,
      pendingDml: this.pendingDml,
      pendingOther: this.pendingOther,
      pendingUnclear: this.pendingUnclear,
      savepoints: [...this.savepoints],
      wasInTransaction: this.wasInTransaction,
      rolledBackSince: this.rolledBackSince,
      ranProcedure: this.ranProcedure,
    };
  }

  private restore(state: MssqlWorkState): void {
    Object.assign(this, state, { savepoints: [...state.savepoints] });
  }

  completed(
    metadata: MssqlStatementCompletionMetadata | undefined,
    nested = false,
  ): void {
    this.beforeAbortedStatement = undefined;
    if (nested) {
      this.beforeNested ??= this.snapshot();
      this.nestedEndedTransaction ||=
        metadata?.curCmd === MSSQL_COMMIT_COMMAND ||
        metadata?.curCmd === MSSQL_ROLLBACK_COMMAND;
    } else {
      this.beforeNested = undefined;
      this.nestedEndedTransaction = false;
    }
    if (this.rollbackUnexplained) {
      this.rolledBackAtError ||= metadata?.curCmd !== MSSQL_ROLLBACK_COMMAND;
      this.rollbackUnexplained = false;
    }
    const nowInTransaction = this.inTransaction();
    this.settle(nowInTransaction);
    if (nowInTransaction && metadata?.curCmd === MSSQL_SAVE_TRANSACTION_COMMAND)
      this.savepoints.push({
        dml: this.pendingDml,
        other: this.pendingOther,
        unclear: this.pendingUnclear,
      });
    if (nowInTransaction && metadata?.curCmd === MSSQL_ROLLBACK_COMMAND) {
      this.rolledBackToSavepoint();
      return;
    }
    if (metadata?.curCmd === MSSQL_EXECUTE_COMMAND) {
      this.ranProcedure = true;
      if (nowInTransaction) this.pendingUnclear = true;
      else this.keptUnclear = true;
      return;
    }
    const rowCount = metadata?.rowCount;
    const isDml = isMssqlDmlCompletion(metadata);
    const dml =
      isDml && (rowCount === undefined ? this.editorExecution : rowCount > 0);
    const changed = isDml
      ? rowCount !== 0
      : (metadata !== undefined || !this.editorExecution) &&
        !isMssqlNonDmlCompletion(metadata) &&
        !MSSQL_NON_WRITING_COMMANDS.has(metadata?.curCmd ?? -1);
    if (changed) {
      if (nowInTransaction) {
        if (dml) this.pendingDml = true;
        else this.pendingOther = true;
      } else if (dml) this.keptDml = true;
      else this.keptOther = true;
    }
  }

  private rolledBackToSavepoint(): void {
    const candidates = this.savepoints;
    const all = (key: keyof MssqlPendingWork) =>
      candidates.length > 0 && candidates.every((work) => work[key]);
    const differ = (key: keyof MssqlPendingWork) =>
      candidates.some((work) => work[key]) && !all(key);
    const pendingBefore =
      this.pendingDml || this.pendingOther || this.pendingUnclear;
    this.pendingUnclear =
      candidates.length === 0
        ? pendingBefore
        : all("unclear") ||
          differ("unclear") ||
          differ("dml") ||
          differ("other");
    this.pendingDml = all("dml");
    this.pendingOther = all("other");
  }

  private settle(nowInTransaction: boolean): void {
    if (this.wasInTransaction && !nowInTransaction && !this.rolledBackSince) {
      this.keptDml ||= this.pendingDml;
      this.keptOther ||= this.pendingOther;
      this.keptUnclear ||= this.pendingUnclear;
    }
    if (!nowInTransaction) {
      this.pendingDml = false;
      this.pendingOther = false;
      this.pendingUnclear = false;
      this.savepoints = [];
    }
    this.wasInTransaction = nowInTransaction;
    this.rolledBackSince = false;
  }

  get committedDml(): boolean {
    return this.keptDml;
  }

  kept(): "none" | "some" | "possible" {
    this.settle(this.inTransaction());
    return this.keptDml
      ? "some"
      : this.keptOther || this.keptUnclear
        ? "possible"
        : "none";
  }

  get onlyUnclear(): boolean {
    return !this.keptDml && !this.keptOther && this.keptUnclear;
  }
}

import { splitSqlFilterList } from "./sqlFilterPrelude";
import {
  type QuestionMarkPlaceholderOptions,
  questionMarkPlaceholderOffsets,
  replaceQuestionMarkPlaceholders,
} from "./sqlPlaceholders";
import {
  formatHexSqlPreviewLiteral,
  formatSqlPreviewStringLiteral,
} from "./sqlPreviewLiterals";
import {
  type DriverTimeoutSettingsProvider,
  throwIfQueryCancelled,
  throwIfTransactionCancelled,
} from "./timeout";
import {
  TransactionIdentityStore,
  TransactionVerificationError,
  verifyTransaction,
} from "./transactionVerification";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  DatabaseInfo,
  DriverEntityManifest,
  FilterConditionResult,
  FilterOperator,
  MutationSqlExpression,
  PaginationResult,
  PersistedEditCheckOptions,
  PersistedEditCheckResult,
  QueryColumnMeta,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableInfo,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  assertTransactionAffectedRows,
  DATE_ONLY_RE,
  DATETIME_SQL_RE,
  groupCatalogRows,
  ISO_DATETIME_RE,
  REUSABLE_TABLE_COLUMN,
} from "./types";

const MSSQL_TEDIOUS_EXACT_NUMERIC_PATCH_KEY = Symbol.for(
  "rapidb.mssqlTediousExactNumericPatch",
);
const MSSQL_MAX_RETAINED_RESULT_SETS = 100;
const MSSQL_MAX_RETAINED_RESULT_COLUMNS = 4096;

function isMssqlCatalogScan(sql: string): boolean {
  if (
    !/^\s*select\s+(?:top\s*\(\d+\)\s+)?(?:\*|(?:\w+\.)?\w+)\s+from\s+/i.test(
      sql,
    )
  )
    return false;
  const read = singleReadOnlySelect(sql, "mssql");
  return (
    !("reason" in read) &&
    !!read.mssqlSources?.length &&
    read.mssqlSources.every(
      ({ name }) =>
        name.length === 2 &&
        name[0] === "sys" &&
        /^(?:all_)?(?:objects|columns)$/.test(name[1]),
    ) &&
    !/[^\w\s*.();]/.test(sql) &&
    !/[()]/.test(sql.replace(/^\s*select\s+top\s*\(\d+\)/i, ""))
  );
}

interface MssqlResultBudget {
  remainingSets: number;
  remainingColumns: number;
}

export interface MssqlBatch {
  sql: string;
  repeatCount: number;
}

export function parseMssqlBatches(sql: string): MssqlBatch[] {
  const separators = new Set(
    scanSqlForCap(sql, "mssql")
      .filter(
        (token) => token.kind === "word" && token.text.toLowerCase() === "go",
      )
      .map((token) => token.start),
  );
  const batches: MssqlBatch[] = [];
  let start = 0;
  for (const match of sql.matchAll(new RegExp(MSSQL_GO_LINE_SOURCE, "gim"))) {
    if (!separators.has(match.index + match[0].search(/\S/))) continue;
    const repeatCount = match[1] === undefined ? 1 : Number(match[1]);
    if (!Number.isSafeInteger(repeatCount) || repeatCount < 1) {
      throw new Error(
        "[RapiDB] SQL Server GO repeat count must be a positive integer.",
      );
    }
    const batch = sql.slice(start, match.index).trim();
    if (batch) batches.push({ sql: batch, repeatCount });
    start = match.index + match[0].length;
  }
  const finalBatch = sql.slice(start).trim();
  if (finalBatch) batches.push({ sql: finalBatch, repeatCount: 1 });
  return batches;
}

export function setsMssqlXactAbortOff(sql: string): boolean {
  const words = scanSqlForCap(sql, "mssql").map((token) =>
    token.kind === "word" ? token.text.toUpperCase() : "",
  );
  return words.some(
    (word, index) =>
      word === "SET" &&
      words[index + 1] === "XACT_ABORT" &&
      words[index + 2] === "OFF",
  );
}

const MSSQL_STATEMENT_HEADS = new Set(
  `ADD ALTER BACKUP BEGIN BREAK BULK CHECKPOINT CLOSE COMMIT CONTINUE CREATE
  DBCC DEALLOCATE DECLARE DELETE DENY DISABLE DROP ELSE ENABLE END EXEC EXECUTE
  FETCH GET GOTO GRANT IF INSERT KILL MERGE MOVE OPEN PRINT RAISERROR READTEXT
  RECEIVE RECONFIGURE RESTORE RETURN REVERT REVOKE ROLLBACK SAVE SELECT SEND SET
  SETUSER SHUTDOWN THROW TRUNCATE UPDATE UPDATETEXT USE WAITFOR WHILE WITH
  WRITETEXT`.split(/\s+/),
);

function runsMssqlProcedure(sql: string): boolean {
  try {
    const tokens = scanSqlForCap(sql, "mssql");
    const first = tokens.findIndex((token) => token.text !== ";");
    const head = tokens[first];
    return (
      (head !== undefined &&
        ((head.kind === "word" &&
          !MSSQL_STATEMENT_HEADS.has(head.text.toUpperCase())) ||
          head.kind === "quoted") &&
        tokens[first + 1]?.text !== ":") ||
      tokens.some(
        (token) => token.kind === "word" && /^EXEC(UTE)?$/i.test(token.text),
      )
    );
  } catch {
    return true;
  }
}

type TediousReadValueResult = {
  value: unknown;
  offset: number;
};

type TediousValueParserModule = {
  readValue: (
    buf: Buffer,
    offset: number,
    metadata: {
      type?: { name?: string };
      precision?: number;
      scale?: number;
    },
    options: unknown,
  ) => TediousReadValueResult;
};

type TediousHelpersModule = {
  Result: new <T>(value: T, offset: number) => TediousReadValueResult;
  NotEnoughDataError: new (byteCount: number) => Error;
};

type MssqlSqlType = Parameters<mssql.Request["input"]>[1];
type MssqlSqlVariantSnapshot = {
  __rapidbSqlVariant: 1;
  displayValue: string;
  baseType: string;
  precision: number | null;
  scale: number | null;
  maxLength: number | null;
  collation: string | null;
  binaryHex: string;
};
type MssqlSpatialSnapshot = {
  __rapidbSpatial: 1;
  displayValue: string;
  srid: number;
  binaryHex: string;
};

function isMssqlSqlVariantSnapshot(
  value: unknown,
): value is MssqlSqlVariantSnapshot {
  if (!value || typeof value !== "object") return false;
  const snapshot = value as Partial<MssqlSqlVariantSnapshot>;
  return (
    snapshot.__rapidbSqlVariant === 1 &&
    typeof snapshot.displayValue === "string" &&
    typeof snapshot.baseType === "string" &&
    (snapshot.precision === null || Number.isSafeInteger(snapshot.precision)) &&
    (snapshot.scale === null || Number.isSafeInteger(snapshot.scale)) &&
    (snapshot.maxLength === null || Number.isSafeInteger(snapshot.maxLength)) &&
    (snapshot.collation === null || typeof snapshot.collation === "string") &&
    typeof snapshot.binaryHex === "string" &&
    /^(?:[0-9a-f]{2})*$/i.test(snapshot.binaryHex)
  );
}

function isMssqlSpatialSnapshot(value: unknown): value is MssqlSpatialSnapshot {
  if (!value || typeof value !== "object") return false;
  const snapshot = value as Partial<MssqlSpatialSnapshot>;
  return (
    snapshot.__rapidbSpatial === 1 &&
    typeof snapshot.displayValue === "string" &&
    typeof snapshot.srid === "number" &&
    Number.isSafeInteger(snapshot.srid) &&
    snapshot.srid >= -2_147_483_648 &&
    snapshot.srid <= 2_147_483_647 &&
    typeof snapshot.binaryHex === "string" &&
    /^(?:[0-9a-f]{2})*$/i.test(snapshot.binaryHex)
  );
}

function mssqlSqlVariantProjectionAlias(
  columnIndex: number,
  property:
    | "base_type"
    | "precision"
    | "scale"
    | "max_length"
    | "collation"
    | "binary_hex",
  columns: readonly ColumnTypeMeta[] = [],
): string {
  return mssqlCompanionProjectionAlias(
    `__rapidb_sql_variant_${columnIndex}_${property}`,
    columns,
  );
}

function mssqlSpatialProjectionAlias(
  columnIndex: number,
  columns: readonly ColumnTypeMeta[] = [],
): string {
  return mssqlCompanionProjectionAlias(
    `__rapidb_spatial_${columnIndex}_binary_hex`,
    columns,
  );
}

function mssqlCompanionProjectionAlias(
  base: string,
  columns: readonly ColumnTypeMeta[],
): string {
  const names = new Set(columns.map((column) => column.name.toLowerCase()));
  let alias = base;
  for (let suffix = 1; names.has(alias.toLowerCase()); suffix++)
    alias = `${base}_${suffix}`;
  return alias;
}

function mssqlSqlVariantNumber(value: unknown): number | null {
  if (typeof value === "number" && Number.isSafeInteger(value)) return value;
  if (typeof value === "string" && /^-?\d+$/.test(value)) {
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) ? parsed : null;
  }
  return null;
}

function mssqlSqlVariantNativeType(snapshot: MssqlSqlVariantSnapshot): string {
  const baseType = snapshot.baseType.toLowerCase();
  const precision = snapshot.precision;
  const scale = snapshot.scale;
  const maxLength = snapshot.maxLength;
  let type: string;

  if (baseType === "decimal" || baseType === "numeric") {
    if (
      precision === null ||
      !Number.isInteger(precision) ||
      precision < 1 ||
      precision > 38 ||
      scale === null ||
      !Number.isInteger(scale) ||
      scale < 0 ||
      scale > precision
    ) {
      throw new TypeError(
        "SQL Server did not return valid precision metadata for this sql_variant value. Refresh the table and try again.",
      );
    }
    type = `decimal(${precision},${scale})`;
  } else if (baseType === "float") {
    if (precision !== 24 && precision !== 53) {
      throw new TypeError(
        "SQL Server returned unsupported float precision metadata for this sql_variant value.",
      );
    }
    type = `float(${precision})`;
  } else if (baseType === "binary" || baseType === "varbinary") {
    if (
      maxLength === null ||
      !Number.isInteger(maxLength) ||
      maxLength < 1 ||
      maxLength > 8000
    ) {
      throw new TypeError(
        "SQL Server returned unsupported binary length metadata for this sql_variant value.",
      );
    }
    type = `${baseType}(${maxLength})`;
  } else if (["char", "varchar", "nchar", "nvarchar"].includes(baseType)) {
    if (
      maxLength === null ||
      !Number.isInteger(maxLength) ||
      maxLength < 1 ||
      maxLength > 8000
    ) {
      throw new TypeError(
        "SQL Server returned unsupported character length metadata for this sql_variant value.",
      );
    }
    const length = baseType.startsWith("n") ? maxLength / 2 : maxLength;
    if (!Number.isInteger(length) || length < 1) {
      throw new TypeError(
        "SQL Server returned invalid character length metadata for this sql_variant value.",
      );
    }
    type = `${baseType}(${length})`;
  } else if (
    baseType === "time" ||
    baseType === "datetime2" ||
    baseType === "datetimeoffset"
  ) {
    if (scale === null || !Number.isInteger(scale) || scale < 0 || scale > 7) {
      throw new TypeError(
        "SQL Server returned invalid temporal scale metadata for this sql_variant value.",
      );
    }
    type = `${baseType}(${scale})`;
  } else if (
    [
      "bigint",
      "bit",
      "date",
      "datetime",
      "int",
      "money",
      "real",
      "smalldatetime",
      "smallint",
      "smallmoney",
      "tinyint",
      "uniqueidentifier",
    ].includes(baseType)
  ) {
    type = baseType;
  } else {
    throw new TypeError(
      `Editing SQL Server sql_variant values with base type "${snapshot.baseType}" is not supported safely.`,
    );
  }

  return type;
}

function mssqlSqlVariantInputExpression(
  snapshot: MssqlSqlVariantSnapshot,
): string {
  const type = mssqlSqlVariantNativeType(snapshot);
  const baseType = snapshot.baseType.toLowerCase();
  const converted = ["binary", "varbinary"].includes(baseType)
    ? `CONVERT(${type}, ?, 1)`
    : `CAST(? AS ${type})`;
  if (!["char", "varchar", "nchar", "nvarchar"].includes(baseType))
    return converted;
  if (typeof snapshot.collation !== "string" || !snapshot.collation) {
    throw new TypeError(
      "SQL Server did not return collation metadata for this sql_variant character value.",
    );
  }
  if (!/^[A-Za-z][A-Za-z0-9_]*$/.test(snapshot.collation)) {
    throw new TypeError(
      "SQL Server returned invalid collation metadata for this sql_variant value.",
    );
  }
  return `CAST(? COLLATE ${snapshot.collation} AS ${type})`;
}

interface NamedRow {
  name: string;
}
interface ObjectRow {
  name: string;
  type: string;
}
interface DescribeColumnRow {
  reusable?: number;
  COLUMN_NAME: string;
  DATA_TYPE: string;
  BASE_TYPE?: string;
  COLLATION_NAME?: string | null;
  max_length: number;
  precision: number;
  scale: number;
  IS_NULLABLE: boolean | number;
  is_identity: boolean | number;
  is_computed: boolean | number;
  COMPUTED_DEFINITION: string | null;
  is_persisted: boolean | number;
  COLUMN_DEFAULT: string | null;
  IS_PK: number;
  PK_ORDINAL: number | null;
  IS_FK: number;
}
interface IndexRow {
  idx_name: string;
  col_name: string;
  is_unique: boolean | number;
  is_pk: boolean | number;
  is_uq?: boolean | number | null;
  has_filter?: boolean | number | null;
  unenforced?: boolean | number | null;
  index_type?: number;
  type_desc?: string | null;
}
interface IndexDdlRow {
  index_type: number;
  is_unique: boolean | number;
  is_primary_key: boolean | number;
  is_unique_constraint: boolean | number;
  ignore_dup_key: boolean | number;
  filter_definition: string | null;
  column_name: string;
  is_descending_key: boolean | number;
  is_included_column: boolean | number;
  type_desc?: string | null;
  xml_index_type?: number | null;
  secondary_type_desc?: string | null;
  using_xml_index?: string | null;
}
interface ConstraintStateRow {
  constraint_name: string;
  is_disabled: boolean | number;
  is_not_trusted: boolean | number;
  is_not_for_replication: boolean | number;
}
interface CheckConstraintRow extends ConstraintStateRow {
  definition: string | null;
}
interface ForeignKeyRow extends ConstraintStateRow {
  column_name: string;
  ref_schema: string;
  ref_table: string;
  ref_column: string;
  delete_action?: string | null;
  update_action?: string | null;
}
interface DdlColumnRow {
  COLUMN_NAME: string;
  DATA_TYPE: string;
  /** Only for a user-defined type: system types need no schema. */
  USER_TYPE_SCHEMA?: string | null;
  is_sparse?: boolean | number;
  is_column_set?: boolean | number;
  xml_collection_id?: number;
  XML_COLLECTION_SCHEMA?: string | null;
  XML_COLLECTION_NAME?: string | null;
  is_xml_document?: boolean | number;
  is_rowguidcol?: boolean | number;
  max_length: number;
  precision: number;
  scale: number;
  IS_NULLABLE: boolean | number;
  is_identity: boolean | number;
  is_computed: boolean | number;
  COMPUTED_DEFINITION: string | null;
  is_persisted: boolean | number;
  COLUMN_DEFAULT: string | null;
  DEFAULT_NAME?: string | null;
  DEFAULT_IS_SYSTEM_NAMED?: boolean | number | null;
  COLLATION_NAME: string | null;
  IDENTITY_SEED: string | null;
  IDENTITY_INCREMENT: string | null;
  IS_PK: number;
  PK_ORDINAL: number | null;
  PK_DESCENDING?: boolean | number | null;
}
interface ObjectTypeRow {
  TABLE_TYPE: string;
}
interface MssqlUserTypeRow {
  is_table_type: boolean | number;
  type_table_object_id: number | null;
  is_memory_optimized: boolean | number;
  base_type: string | null;
  max_length: number;
  precision: number;
  scale: number;
  is_nullable: boolean | number;
}
interface MssqlServerVersionRow {
  major_version: number | null;
}
interface MssqlTableTypeColumnRow {
  column_name: string;
  data_type: string;
  max_length: number;
  precision: number;
  scale: number;
  is_nullable: boolean | number;
  is_user_defined: boolean | number;
  type_schema: string | null;
  is_computed: boolean | number;
  computed_definition: string | null;
  is_persisted: boolean | number;
  is_identity: boolean | number;
  identity_seed: string | number | null;
  identity_increment: string | number | null;
  is_rowguidcol: boolean | number;
  collation_name: string | null;
  xml_collection_schema: string | null;
  xml_collection_name: string | null;
  xml_collection_id: number;
  is_xml_document: boolean | number;
  default_object_id: number;
  column_default: string | null;
}
interface MssqlTableTypeIndexColumnRow {
  index_id: number;
  index_name: string;
  is_primary_key: boolean | number;
  is_unique_constraint: boolean | number;
  is_unique: boolean | number;
  ignore_dup_key: boolean | number;
  type_desc: string;
  is_hash: boolean | number;
  bucket_count: number | null;
  column_name: string;
  key_ordinal: number;
  is_descending_key: boolean | number;
  is_included_column: boolean | number;
}
interface MssqlTableTypeCheckConstraintRow {
  name: string;
  definition: string;
}
function canonicalizeMssqlBitPersistedEditValue(value: unknown): {
  canonical: string;
} | null {
  if (value === null) {
    return { canonical: "__rapidb_null__" };
  }
  if (value === true || value === 1) {
    return { canonical: "1" };
  }
  if (value === false || value === 0) {
    return { canonical: "0" };
  }
  if (typeof value !== "string") {
    return null;
  }
  const normalized = value.trim().toLowerCase();
  if (normalized === "true" || normalized === "1") {
    return { canonical: "1" };
  }
  if (normalized === "false" || normalized === "0") {
    return { canonical: "0" };
  }
  return null;
}
interface RoutineDefinitionRow {
  def: string | null;
}
interface MssqlArrayColumnMeta {
  index: number;
  name: string;
  type: MssqlSqlType;
  scale?: number;
  precision?: number;
  nullable: boolean;
  identity: boolean;
  readOnly: boolean;
}
interface MssqlArrayResult extends mssql.IResult<unknown[]> {
  columns?: MssqlArrayColumnMeta[][];
}

function mssqlArrayRow(
  row: unknown,
  columns: MssqlArrayColumnMeta[],
): unknown[] {
  if (Array.isArray(row)) return row;
  const values =
    row !== null && typeof row === "object"
      ? (row as Record<string, unknown>)
      : undefined;
  return columns.map((column, index) => {
    if (values && Object.hasOwn(values, index)) return values[index];
    if (values && Object.hasOwn(values, column.name))
      return values[column.name];
    return columns.length === 1 ? row : undefined;
  });
}

type MssqlRollbackCallback = (error?: unknown, ...result: unknown[]) => void;

type MssqlTransactionEnd = (
  callback: MssqlRollbackCallback,
  ...args: unknown[]
) => unknown;

type MssqlRollbackConnection = {
  rollbackTransaction: MssqlTransactionEnd;
  commitTransaction?: MssqlTransactionEnd;
  close?: () => void;
  hasError?: boolean;
  removeListener?: (event: string, listener: () => void) => unknown;
};

function discardFailedMssqlBegin(transaction: mssql.Transaction): void {
  const state = transaction as unknown as {
    _acquiredConnection?: MssqlRollbackConnection | null;
    _acquiredConfig?: unknown;
    _abort?: () => void;
    parent: { release(connection: MssqlRollbackConnection): unknown };
  };
  const connection = state._acquiredConnection;
  if (!connection) return;
  if (state._abort) {
    connection.removeListener?.("rollbackTransaction", state._abort);
  }
  state._acquiredConnection = null;
  state._acquiredConfig = null;
  connection.hasError = true;
  try {
    connection.close?.();
  } finally {
    state.parent.release(connection);
  }
}

type MssqlRollbackFence = {
  restore: () => void;
  closeError: () => unknown;
  invoked: () => boolean;
};

function fenceFailedMssqlTransactionEnd(
  transaction: mssql.Transaction,
  method: "commitTransaction" | "rollbackTransaction",
  onDetached?: (error: unknown) => void,
): MssqlRollbackFence | undefined {
  const state = transaction as unknown as {
    _acquiredConnection?: MssqlRollbackConnection | null;
  };
  const connection = state._acquiredConnection;
  const endTransaction = connection?.[method];
  if (!connection || typeof endTransaction !== "function") {
    return undefined;
  }

  const endDescriptor = Object.getOwnPropertyDescriptor(connection, method);
  let capturedCloseError: unknown;
  let invoked = false;
  const fencedEnd = function (
    this: MssqlRollbackConnection,
    callback: MssqlRollbackCallback,
    ...args: unknown[]
  ) {
    invoked = true;
    return endTransaction.call(
      this,
      (error, ...result) => {
        if (onDetached && state._acquiredConnection !== connection) {
          onDetached(error);
          return;
        }
        if (error) {
          this.hasError = true;
          try {
            this.close?.();
          } catch (closeError) {
            capturedCloseError = closeError;
          }
        }
        callback(error, ...result);
      },
      ...args,
    );
  };
  connection[method] = fencedEnd;

  return {
    restore: () => {
      if (connection[method] !== fencedEnd) return;
      if (endDescriptor) {
        Object.defineProperty(connection, method, endDescriptor);
      } else {
        delete (connection as Partial<MssqlRollbackConnection>)[method];
      }
    },
    closeError: () => capturedCloseError,
    invoked: () => invoked,
  };
}

const MSSQL_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table", "view", "function", "procedure", "sequence", "type"],
  tableSections: {
    columns: "supported",
    constraints: "supported",
    indexes: "supported",
    triggers: "supported",
  },
  tableSectionOverridesByObjectKind: {
    view: {
      constraints: "not_applicable",
      triggers: "not_applicable",
    },
  },
};

function ensureTediousBufferLength(
  buf: Buffer,
  offset: number,
  byteLength: number,
  helpers: TediousHelpersModule,
): void {
  if (buf.length < offset + byteLength) {
    throw new helpers.NotEnoughDataError(offset + byteLength);
  }
}

function readTediousUInt8(
  buf: Buffer,
  offset: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  ensureTediousBufferLength(buf, offset, 1, helpers);
  return new helpers.Result(buf.readUInt8(offset), offset + 1);
}

function readTediousUnsignedBigIntLE(
  buf: Buffer,
  offset: number,
  byteLength: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  ensureTediousBufferLength(buf, offset, byteLength, helpers);
  let value = 0n;
  for (let index = 0; index < byteLength; index += 1) {
    value |= BigInt(buf[offset + index]) << BigInt(index * 8);
  }
  return new helpers.Result(value, offset + byteLength);
}

function formatTwoDigits(value: number): string {
  return String(value).padStart(2, "0");
}

function formatMssqlYear(value: number): string {
  const sign = value < 0 ? "-" : "";
  const absolute = Math.abs(value);
  return `${sign}${String(absolute).padStart(4, "0")}`;
}

function normalizeMssqlYearPrefix(value: string): string {
  const dateOnlyMatch = /^(\d{1,4})-(\d{2})-(\d{2})$/.exec(value);
  if (dateOnlyMatch) {
    const [, year, month, day] = dateOnlyMatch;
    return `${year.padStart(4, "0")}-${month}-${day}`;
  }
  const dateTimeMatch =
    /^(\d{1,4})-(\d{2})-(\d{2})([ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?: ?(?:Z|[+-]\d{2}(?::?\d{2})?))?)$/i.exec(
      value,
    );
  if (dateTimeMatch) {
    const [, year, month, day, tail] = dateTimeMatch;
    return `${year.padStart(4, "0")}-${month}-${day}${tail}`;
  }
  return value;
}

function formatMssqlOffsetMinutes(offsetMinutes: number): string {
  const sign = offsetMinutes < 0 ? "-" : "+";
  const absolute = Math.abs(offsetMinutes);
  const hours = Math.floor(absolute / 60);
  const minutes = absolute % 60;
  return `${sign}${formatTwoDigits(hours)}:${formatTwoDigits(minutes)}`;
}

function formatMssqlFractionFromMilliseconds(value: number): string {
  return value > 0
    ? `.${String(value).padStart(3, "0").replace(/0+$/, "")}`
    : "";
}

function formatMssqlDateParts(
  year: number,
  month: number,
  day: number,
): string {
  return `${formatMssqlYear(year)}-${formatTwoDigits(month)}-${formatTwoDigits(day)}`;
}

function formatMssqlTimeParts(
  hours: number,
  minutes: number,
  seconds: number,
  fraction = "",
): string {
  return `${formatTwoDigits(hours)}:${formatTwoDigits(minutes)}:${formatTwoDigits(seconds)}${fraction}`;
}

function formatMssqlDateTimeParts(
  date: { year: number; month: number; day: number },
  time: { hours: number; minutes: number; seconds: number; fraction?: string },
  offset?: string,
): string {
  return `${formatMssqlDateParts(date.year, date.month, date.day)} ${formatMssqlTimeParts(time.hours, time.minutes, time.seconds, time.fraction ?? "")}${offset ?? ""}`;
}

function formatMssqlLocalDate(value: Date): string {
  return formatMssqlDateParts(
    value.getFullYear(),
    value.getMonth() + 1,
    value.getDate(),
  );
}

function formatMssqlLocalTime(value: Date): string {
  return formatMssqlTimeParts(
    value.getHours(),
    value.getMinutes(),
    value.getSeconds(),
    formatMssqlFractionFromMilliseconds(value.getMilliseconds()),
  );
}

function canonicalizeMssqlTemporalPersistedEditValue(
  value: unknown,
  baseType: string,
): string | null {
  if (typeof value === "string") {
    if (baseType === "date") {
      return normalizeDateLiteral(value);
    }
    if (baseType === "time") {
      return normalizeMssqlTemporalFraction(
        normalizeMssqlTemporalClock(value.trim()),
      );
    }
    if (
      baseType === "datetime" ||
      baseType === "datetime2" ||
      baseType === "smalldatetime" ||
      baseType === "datetimeoffset"
    ) {
      const literal = normalizeMssqlYearPrefix(
        normalizeMssqlTemporalClock(value.trim()),
      );
      const normalized = DATE_ONLY_RE.test(literal)
        ? `${literal} 00:00:00`
        : normalizeDatetimeLiteral(literal);
      const wallClock =
        baseType === "datetimeoffset"
          ? hasExplicitTimezone(normalized)
            ? normalized.replace(/(?:Z|-00:00)$/i, "+00:00")
            : `${normalized}+00:00`
          : normalized.replace(/(?:Z|[+-]\d{2}(?::?\d{2})?)$/i, "");
      return normalizeMssqlTemporalFraction(wallClock.replace("T", " "));
    }
    return value;
  }
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    return null;
  }
  const fraction = formatMssqlFractionFromMilliseconds(value.getMilliseconds());
  if (baseType === "date") {
    return formatMssqlDateParts(
      value.getFullYear(),
      value.getMonth() + 1,
      value.getDate(),
    );
  }
  if (baseType === "time") {
    return formatMssqlTimeParts(
      value.getHours(),
      value.getMinutes(),
      value.getSeconds(),
      fraction,
    );
  }
  if (baseType === "datetimeoffset") {
    return formatMssqlDateTimeParts(
      {
        year: value.getFullYear(),
        month: value.getMonth() + 1,
        day: value.getDate(),
      },
      {
        hours: value.getHours(),
        minutes: value.getMinutes(),
        seconds: value.getSeconds(),
        fraction,
      },
      formatMssqlOffsetMinutes(-value.getTimezoneOffset()),
    );
  }
  if (
    baseType === "datetime" ||
    baseType === "datetime2" ||
    baseType === "smalldatetime"
  ) {
    return formatMssqlDateTimeParts(
      {
        year: value.getFullYear(),
        month: value.getMonth() + 1,
        day: value.getDate(),
      },
      {
        hours: value.getHours(),
        minutes: value.getMinutes(),
        seconds: value.getSeconds(),
        fraction,
      },
    );
  }
  return null;
}

function normalizeMssqlTemporalClock(value: string): string {
  return value.replace(
    /(^|[ T])(\d{1,2}):(\d{2})(?::(\d{2})(\.\d+)?)?(?=(?:\s?(?:Z|[+-]\d{2}(?::?\d{2})?))?$)/i,
    (
      _match,
      prefix: string,
      hours: string,
      minutes: string,
      seconds: string | undefined,
      fraction: string | undefined,
    ) =>
      `${prefix}${hours.padStart(2, "0")}:${minutes}:${seconds ?? "00"}${fraction ?? ""}`,
  );
}

function normalizeMssqlTemporalFraction(value: string): string {
  return value.replace(
    /\.(\d+)(?=(?:Z|[+-]\d{2}(?::?\d{2})?)?$)/i,
    (_match, fraction: string) => {
      const significantFraction = fraction.replace(/0+$/, "");
      return significantFraction ? `.${significantFraction}` : "";
    },
  );
}

function readTediousDateTimeOffsetValue(
  buf: Buffer,
  offset: number,
  dataLength: number,
  scale: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  const timeByteLength = dataLength - 5;
  if (timeByteLength < 3 || timeByteLength > 5) {
    throw new Error(
      `Unsupported DateTimeOffset dataLength ${String(dataLength)} for scale ${String(scale)}`,
    );
  }

  const timeUnitsResult = readTediousUnsignedBigIntLE(
    buf,
    offset,
    timeByteLength,
    helpers,
  );
  offset = timeUnitsResult.offset;
  let ticks = timeUnitsResult.value as bigint;
  for (let digit = scale; digit < 7; digit += 1) {
    ticks *= 10n;
  }

  ensureTediousBufferLength(buf, offset, 5, helpers);
  const days =
    buf.readUInt8(offset) |
    (buf.readUInt8(offset + 1) << 8) |
    (buf.readUInt8(offset + 2) << 16);
  offset += 3;
  const timezoneOffsetMinutes = buf.readInt16LE(offset);
  offset += 2;

  const ticksPerSecond = 10_000_000n;
  const ticksPerMinute = ticksPerSecond * 60n;
  const ticksPerDay = ticksPerSecond * 86_400n;
  let localTicksOfDay = ticks + BigInt(timezoneOffsetMinutes) * ticksPerMinute;
  let localDays = BigInt(days);
  if (localTicksOfDay < 0n) {
    const dayBorrow = (-localTicksOfDay - 1n) / ticksPerDay + 1n;
    localDays -= dayBorrow;
    localTicksOfDay += dayBorrow * ticksPerDay;
  } else if (localTicksOfDay >= ticksPerDay) {
    const dayCarry = localTicksOfDay / ticksPerDay;
    localDays += dayCarry;
    localTicksOfDay -= dayCarry * ticksPerDay;
  }

  const secondsOfDay = localTicksOfDay / ticksPerSecond;
  const fractionTicks = localTicksOfDay % ticksPerSecond;
  const hours = Number(secondsOfDay / 3600n);
  const minutes = Number((secondsOfDay % 3600n) / 60n);
  const seconds = Number(secondsOfDay % 60n);

  const date = new Date(Date.UTC(2000, 0, Number(localDays) - 730118));
  const fractionDigits = fractionTicks.toString().padStart(7, "0");
  const fraction = scale > 0 ? `.${fractionDigits.slice(0, scale)}` : "";
  const formatted = formatMssqlDateTimeParts(
    {
      year: date.getUTCFullYear(),
      month: date.getUTCMonth() + 1,
      day: date.getUTCDate(),
    },
    {
      hours,
      minutes,
      seconds,
      fraction,
    },
    formatMssqlOffsetMinutes(timezoneOffsetMinutes),
  );
  return new helpers.Result(formatted, offset);
}

function readTediousDateValue(
  buf: Buffer,
  offset: number,
  dataLength: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  if (dataLength !== 3) {
    throw new Error(`Unsupported Date dataLength ${String(dataLength)}`);
  }

  ensureTediousBufferLength(buf, offset, 3, helpers);
  const days =
    buf.readUInt8(offset) |
    (buf.readUInt8(offset + 1) << 8) |
    (buf.readUInt8(offset + 2) << 16);
  offset += 3;
  const date = new Date(Date.UTC(2000, 0, days - 730118));
  return new helpers.Result(
    formatMssqlDateParts(
      date.getUTCFullYear(),
      date.getUTCMonth() + 1,
      date.getUTCDate(),
    ),
    offset,
  );
}

function readTediousTimeCore(
  buf: Buffer,
  offset: number,
  dataLength: number,
  scale: number,
  helpers: TediousHelpersModule,
): { ticks: bigint; offset: number } {
  const unitsResult = readTediousUnsignedBigIntLE(
    buf,
    offset,
    dataLength,
    helpers,
  );
  offset = unitsResult.offset;
  let ticks = unitsResult.value as bigint;
  for (let digit = scale; digit < 7; digit += 1) {
    ticks *= 10n;
  }
  return { ticks, offset };
}

function formatTicksAsTimeString(ticks: bigint, scale: number): string {
  const ticksPerSecond = 10_000_000n;
  const secondsOfDay = ticks / ticksPerSecond;
  const fractionTicks = ticks % ticksPerSecond;
  const hours = Number(secondsOfDay / 3600n);
  const minutes = Number((secondsOfDay % 3600n) / 60n);
  const seconds = Number(secondsOfDay % 60n);
  const fractionDigits = fractionTicks.toString().padStart(7, "0");
  const fraction = scale > 0 ? `.${fractionDigits.slice(0, scale)}` : "";
  return formatMssqlTimeParts(hours, minutes, seconds, fraction);
}

function readTediousTimeValue(
  buf: Buffer,
  offset: number,
  dataLength: number,
  scale: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  if (dataLength < 3 || dataLength > 5) {
    throw new Error(`Unsupported Time dataLength ${String(dataLength)}`);
  }
  const parsed = readTediousTimeCore(buf, offset, dataLength, scale, helpers);
  return new helpers.Result(
    formatTicksAsTimeString(parsed.ticks, scale),
    parsed.offset,
  );
}

function readTediousDateTime2Value(
  buf: Buffer,
  offset: number,
  dataLength: number,
  scale: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  const timeByteLength = dataLength - 3;
  if (timeByteLength < 3 || timeByteLength > 5) {
    throw new Error(
      `Unsupported DateTime2 dataLength ${String(dataLength)} for scale ${String(scale)}`,
    );
  }

  const timeParsed = readTediousTimeCore(
    buf,
    offset,
    timeByteLength,
    scale,
    helpers,
  );
  offset = timeParsed.offset;
  ensureTediousBufferLength(buf, offset, 3, helpers);
  const days =
    buf.readUInt8(offset) |
    (buf.readUInt8(offset + 1) << 8) |
    (buf.readUInt8(offset + 2) << 16);
  offset += 3;

  const date = new Date(Date.UTC(2000, 0, days - 730118));
  return new helpers.Result(
    `${formatMssqlDateParts(
      date.getUTCFullYear(),
      date.getUTCMonth() + 1,
      date.getUTCDate(),
    )} ${formatTicksAsTimeString(timeParsed.ticks, scale)}`,
    offset,
  );
}

type TediousModernTemporalType =
  | "Date"
  | "Time"
  | "DateTime2"
  | "DateTimeOffset";

function readTediousModernTemporalValue(
  buf: Buffer,
  offset: number,
  dataLength: number,
  type: TediousModernTemporalType,
  scale: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  switch (type) {
    case "Date":
      return readTediousDateValue(buf, offset, dataLength, helpers);
    case "Time":
      return readTediousTimeValue(buf, offset, dataLength, scale, helpers);
    case "DateTime2":
      return readTediousDateTime2Value(buf, offset, dataLength, scale, helpers);
    case "DateTimeOffset":
      return readTediousDateTimeOffsetValue(
        buf,
        offset,
        dataLength,
        scale,
        helpers,
      );
  }
}

function readTediousLegacyDateTimeValue(
  buf: Buffer,
  offset: number,
  dataLength: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  ensureTediousBufferLength(buf, offset, dataLength, helpers);
  const smallDateTime = dataLength === 4;
  const days = smallDateTime
    ? buf.readUInt16LE(offset)
    : buf.readInt32LE(offset);
  const milliseconds = smallDateTime
    ? buf.readUInt16LE(offset + 2) * 60_000
    : Math.round((buf.readUInt32LE(offset + 4) * 10) / 3);
  const date = new Date(Date.UTC(1900, 0, 1 + days) + milliseconds);
  const fraction = formatMssqlFractionFromMilliseconds(
    date.getUTCMilliseconds(),
  );
  return new helpers.Result(
    formatMssqlDateTimeParts(
      {
        year: date.getUTCFullYear(),
        month: date.getUTCMonth() + 1,
        day: date.getUTCDate(),
      },
      {
        hours: date.getUTCHours(),
        minutes: date.getUTCMinutes(),
        seconds: date.getUTCSeconds(),
        fraction,
      },
    ),
    offset + dataLength,
  );
}

function readTediousDateTimeNValue(
  buf: Buffer,
  offset: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  const dataLengthResult = readTediousUInt8(buf, offset, helpers);
  const dataLength = dataLengthResult.value as number;
  offset = dataLengthResult.offset;
  if (dataLength === 0) {
    return new helpers.Result(null, offset);
  }
  if (dataLength !== 4 && dataLength !== 8) {
    throw new Error(`Unsupported DateTimeN dataLength ${String(dataLength)}`);
  }
  return readTediousLegacyDateTimeValue(buf, offset, dataLength, helpers);
}

function formatScaledBigInt(value: bigint, scale: number): string {
  const negative = value < 0n;
  const absoluteValue = negative ? -value : value;
  const digits = absoluteValue.toString();
  if (scale <= 0) {
    return `${negative ? "-" : ""}${digits}`;
  }
  const paddedDigits = digits.padStart(scale + 1, "0");
  const integerPart = paddedDigits.slice(0, -scale);
  const fractionPart = paddedDigits.slice(-scale);
  return `${negative ? "-" : ""}${integerPart}.${fractionPart}`;
}

function readTediousExactNumericValue(
  buf: Buffer,
  offset: number,
  metadata: { precision?: number; scale?: number },
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  const dataLengthResult = readTediousUInt8(buf, offset, helpers);
  const dataLength = dataLengthResult.value as number;
  offset = dataLengthResult.offset;
  if (dataLength === 0) {
    return new helpers.Result(null, offset);
  }
  const signResult = readTediousUInt8(buf, offset, helpers);
  const sign = (signResult.value as number) === 1 ? 1n : -1n;
  offset = signResult.offset;
  const magnitudeResult = readTediousUnsignedBigIntLE(
    buf,
    offset,
    dataLength - 1,
    helpers,
  );
  const magnitude = magnitudeResult.value as bigint;
  return new helpers.Result(
    formatScaledBigInt(magnitude * sign, metadata.scale ?? 0),
    magnitudeResult.offset,
  );
}

function readTediousSmallMoneyValue(
  buf: Buffer,
  offset: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  ensureTediousBufferLength(buf, offset, 4, helpers);
  return new helpers.Result(
    formatScaledBigInt(BigInt(buf.readInt32LE(offset)), 4),
    offset + 4,
  );
}

function readTediousMoneyValue(
  buf: Buffer,
  offset: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  ensureTediousBufferLength(buf, offset, 8, helpers);
  const value =
    (BigInt(buf.readInt32LE(offset)) << 32n) +
    BigInt(buf.readUInt32LE(offset + 4));
  return new helpers.Result(formatScaledBigInt(value, 4), offset + 8);
}

function readTediousMoneyNValue(
  buf: Buffer,
  offset: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult {
  const dataLengthResult = readTediousUInt8(buf, offset, helpers);
  const dataLength = dataLengthResult.value as number;
  offset = dataLengthResult.offset;
  if (dataLength === 0) {
    return new helpers.Result(null, offset);
  }
  if (dataLength === 4) {
    return readTediousSmallMoneyValue(buf, offset, helpers);
  }
  if (dataLength === 8) {
    return readTediousMoneyValue(buf, offset, helpers);
  }
  throw new Error(`Unsupported MoneyN dataLength ${String(dataLength)}`);
}

const TEDIOUS_VARIANT_MONEY = 0x3c;
const TEDIOUS_VARIANT_SMALL_MONEY = 0x7a;
const TEDIOUS_VARIANT_DECIMAL_N = 0x6a;
const TEDIOUS_VARIANT_NUMERIC_N = 0x6c;
const TEDIOUS_VARIANT_SMALL_DATETIME = 0x3a;
const TEDIOUS_VARIANT_DATETIME = 0x3d;
const TEDIOUS_VARIANT_MODERN_TEMPORAL_TYPES = new Map<
  number,
  TediousModernTemporalType
>([
  [0x28, "Date"],
  [0x29, "Time"],
  [0x2a, "DateTime2"],
  [0x2b, "DateTimeOffset"],
]);

function readTediousExactVariantValue(
  buf: Buffer,
  offset: number,
  helpers: TediousHelpersModule,
): TediousReadValueResult | undefined {
  ensureTediousBufferLength(buf, offset, 4, helpers);
  const dataLength = buf.readUInt32LE(offset);
  if (dataLength === 0) {
    return undefined;
  }
  ensureTediousBufferLength(buf, offset + 4, 2, helpers);
  const baseType = buf.readUInt8(offset + 4);
  const propBytes = buf.readUInt8(offset + 5);
  const valueOffset = offset + 6;
  const temporalType = TEDIOUS_VARIANT_MODERN_TEMPORAL_TYPES.get(baseType);
  if (temporalType !== undefined) {
    const hasScale = temporalType !== "Date";
    if (propBytes !== (hasScale ? 1 : 0) || dataLength <= propBytes + 2) {
      throw new Error(`Invalid sql_variant ${temporalType} header`);
    }
    const scale = hasScale
      ? (readTediousUInt8(buf, valueOffset, helpers).value as number)
      : 0;
    if (scale > 7) {
      throw new Error(`Invalid sql_variant ${temporalType} scale`);
    }
    return readTediousModernTemporalValue(
      buf,
      valueOffset + propBytes,
      dataLength - propBytes - 2,
      temporalType,
      scale,
      helpers,
    );
  }
  switch (baseType) {
    case TEDIOUS_VARIANT_SMALL_DATETIME:
    case TEDIOUS_VARIANT_DATETIME: {
      const valueLength = baseType === TEDIOUS_VARIANT_SMALL_DATETIME ? 4 : 8;
      if (propBytes !== 0 || dataLength !== valueLength + 2) {
        throw new Error("Invalid sql_variant legacy datetime header");
      }
      return readTediousLegacyDateTimeValue(
        buf,
        valueOffset,
        valueLength,
        helpers,
      );
    }
    case TEDIOUS_VARIANT_SMALL_MONEY:
      return readTediousSmallMoneyValue(buf, valueOffset, helpers);
    case TEDIOUS_VARIANT_MONEY:
      return readTediousMoneyValue(buf, valueOffset, helpers);
    case TEDIOUS_VARIANT_DECIMAL_N:
    case TEDIOUS_VARIANT_NUMERIC_N: {
      ensureTediousBufferLength(buf, valueOffset, propBytes + 1, helpers);
      const scale = buf.readUInt8(valueOffset + 1);
      const sign = buf.readUInt8(valueOffset + propBytes) === 1 ? 1n : -1n;
      const magnitudeResult = readTediousUnsignedBigIntLE(
        buf,
        valueOffset + propBytes + 1,
        dataLength - propBytes - 3,
        helpers,
      );
      return new helpers.Result(
        formatScaledBigInt((magnitudeResult.value as bigint) * sign, scale),
        magnitudeResult.offset,
      );
    }
    default:
      return undefined;
  }
}

function patchMssqlTediousExactNumericParsing(): void {
  const globalScope = globalThis as Record<PropertyKey, unknown>;
  if (globalScope[MSSQL_TEDIOUS_EXACT_NUMERIC_PATCH_KEY]) {
    return;
  }

  const tediousValueParser =
    require("tedious/lib/value-parser") as TediousValueParserModule;
  const tediousHelpers =
    require("tedious/lib/token/helpers") as TediousHelpersModule;
  const originalReadValue = tediousValueParser.readValue;

  tediousValueParser.readValue = (buf, offset, metadata, options) => {
    switch (metadata.type?.name) {
      case "NumericN":
      case "DecimalN":
        return readTediousExactNumericValue(
          buf,
          offset,
          metadata,
          tediousHelpers,
        );
      case "SmallMoney":
        return readTediousSmallMoneyValue(buf, offset, tediousHelpers);
      case "Money":
        return readTediousMoneyValue(buf, offset, tediousHelpers);
      case "MoneyN":
        return readTediousMoneyNValue(buf, offset, tediousHelpers);
      case "Variant":
        return (
          readTediousExactVariantValue(buf, offset, tediousHelpers) ??
          originalReadValue(buf, offset, metadata, options)
        );
      case "SmallDateTime":
        return readTediousLegacyDateTimeValue(buf, offset, 4, tediousHelpers);
      case "DateTime":
        return readTediousLegacyDateTimeValue(buf, offset, 8, tediousHelpers);
      case "DateTimeN":
        return readTediousDateTimeNValue(buf, offset, tediousHelpers);
      case "Date":
      case "Time":
      case "DateTime2":
      case "DateTimeOffset": {
        const length = readTediousUInt8(buf, offset, tediousHelpers);
        if (length.value === 0) {
          return new tediousHelpers.Result(null, length.offset);
        }
        return readTediousModernTemporalValue(
          buf,
          length.offset,
          length.value as number,
          metadata.type.name,
          Math.max(0, Math.min(7, metadata.scale ?? 7)),
          tediousHelpers,
        );
      }
      default:
        return originalReadValue(buf, offset, metadata, options);
    }
  };

  globalScope[MSSQL_TEDIOUS_EXACT_NUMERIC_PATCH_KEY] = true;
}

patchMssqlTediousExactNumericParsing();

const MSSQL_TIME_RE = /^\d{2}:\d{2}:\d{2}(?:\.\d{1,7})?$/;
const INTEGER_RE = /^-?\d+$/;
const DECIMAL_RE = /^-?\d+(?:\.\d+)?$/;
const APPROXIMATE_NUMERIC_RE = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/;
const MSSQL_LIKE_MAX_NVARCHAR_CHARS = 3900;
const MSSQL_CHARINDEX_MAX_NVARCHAR_CHARS = 4000;
function mssqlCharindexContains(
  columnSql: string,
  value: string,
): FilterConditionResult {
  if (value.length > MSSQL_CHARINDEX_MAX_NVARCHAR_CHARS) {
    throw markRequestRefusal(
      new TypeError(
        "[RapiDB Filter] SQL Server Contains supports at most 4000 UTF-16 code units. Shorten the search value.",
      ),
    );
  }
  return {
    sql: `CHARINDEX(CAST(? AS NVARCHAR(MAX)), CAST(${columnSql} AS NVARCHAR(MAX))) > 0`,
    params: [value],
  };
}
const MSSQL_UNIQUEIDENTIFIER_RE =
  /^(?:\{[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})$/i;
function mssqlTextParamExpr(column: ColumnTypeMeta, value: string): string {
  return column.category === "text" &&
    ["char", "varchar"].includes(baseTypeName(column.nativeType)) &&
    /^\p{ASCII}*$/u.test(value)
    ? `CAST(? AS VARCHAR(${value.length > 8000 ? "MAX" : "8000"}))`
    : "?";
}
function mssqlLiteralContainsPattern(value: string): string {
  return literalContainsPattern(value).replace(/\[/g, "[[]");
}
function mssqlExactNumericFilterLiteral(
  column: ColumnTypeMeta,
  rawValue: string,
): { value: string; scale: number } {
  return exactNumericFilterLiteral(
    rawValue.replace(/^([+-]?\d+)\.$/, "$1"),
    column.name,
    38,
    38,
  );
}
function mssqlNumericFilterParam(
  column: ColumnTypeMeta,
  rawValue: string,
): string | number | bigint {
  if (column.category === "decimal") {
    return mssqlExactNumericFilterLiteral(column, rawValue).value;
  }
  if (
    column.category === "integer" &&
    baseTypeName(column.nativeType) === "bigint" &&
    /^[+-]?\d+$/.test(rawValue)
  ) {
    return BigInt(rawValue);
  }
  if (column.category === "integer" && !/^[+-]?\d+$/.test(rawValue)) {
    return mssqlExactNumericFilterLiteral(column, rawValue).value;
  }
  return Number(rawValue);
}
function mssqlDecimalCastType(column: ColumnTypeMeta): string {
  const type =
    typeof column.nativeType === "string"
      ? column.nativeType.trim().toLowerCase()
      : "";
  if (type === "money" || type === "smallmoney") return type;

  const match =
    /^(decimal|numeric)(?:\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$/.exec(type);
  if (match) {
    const [, baseType, precisionText, scaleText] = match;
    if (precisionText === undefined) return baseType;
    const precision = Number(precisionText);
    const scale = Number(scaleText ?? "0");
    if (precision >= 1 && precision <= 38 && scale <= precision) {
      return scaleText === undefined
        ? `${baseType}(${precision})`
        : `${baseType}(${precision},${scale})`;
    }
  }

  throw new TypeError(
    `Invalid SQL Server decimal type metadata for column "${column.name}". Expected decimal or numeric (precision 1–38, scale 0–precision), money, or smallmoney.`,
  );
}
function mssqlNumericParamExpr(
  column: ColumnTypeMeta,
  rawValue?: string,
): string {
  if (rawValue !== undefined && column.category === "decimal") {
    const { value, scale } = mssqlExactNumericFilterLiteral(column, rawValue);
    const integerDigits = value
      .replace(/^-/, "")
      .split(".")[0]
      .replace(/^0+/, "").length;
    return `CAST(? AS decimal(${Math.max(1, integerDigits + scale)},${scale}))`;
  }
  if (
    rawValue !== undefined &&
    column.category === "integer" &&
    !/^[+-]?\d+$/.test(rawValue)
  ) {
    const { scale } = mssqlExactNumericFilterLiteral(column, rawValue);
    return `CAST(? AS decimal(38,${scale}))`;
  }
  return column.category === "decimal"
    ? `CAST(? AS ${mssqlDecimalCastType(column)})`
    : "?";
}
function mssqlDisplayedTemporalDiffUpperBound(rawValue: string): number | null {
  const fractionMatch = /\.(\d+)(?: ?(?:Z|[+-]\d{2}(?::?\d{2})?))?$/i.exec(
    rawValue.trim(),
  );
  if (!fractionMatch) {
    return 999;
  }
  const digits = fractionMatch[1].length;
  if (digits > 3) {
    return null;
  }

  return 10 ** (3 - digits) - 1;
}

function mssqlFloatSignificantDigits(nativeType: string): number {
  const normalized = nativeType.toLowerCase().trim();
  if (normalized.startsWith("real")) {
    return 7;
  }
  const match = /^float(?:\((\d+)\))?/.exec(normalized);
  if (!match?.[1]) {
    return 17;
  }
  return Number.parseInt(match[1], 10) <= 24 ? 7 : 17;
}
function mssqlSinglePrecisionFilterType(nativeType: string): string | null {
  const normalized = nativeType.toLowerCase().trim();
  if (baseTypeName(normalized) === "real") return "real";
  if (
    normalized.startsWith("float") &&
    mssqlFloatSignificantDigits(normalized) === 7
  ) {
    return "float(24)";
  }
  return null;
}
function mssqlFullType(
  typeName: string,
  maxLength: number,
  precision: number,
  scale: number,
): string {
  const t = typeName.toLowerCase();
  if (["varchar", "char", "varbinary", "binary"].includes(t)) {
    return maxLength === -1 ? `${t}(max)` : `${t}(${maxLength})`;
  }
  if (["nvarchar", "nchar"].includes(t)) {
    return maxLength === -1 ? `${t}(max)` : `${t}(${maxLength / 2})`;
  }
  if (["decimal", "numeric"].includes(t)) {
    return `${t}(${precision},${scale})`;
  }
  if (t === "float") {
    return `float(${precision})`;
  }
  if (["datetime2", "datetimeoffset", "time"].includes(t)) {
    return `${t}(${scale})`;
  }
  return typeName;
}
function mssqlOuterParenCloses(s: string): number {
  let depth = 0;
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if (ch === "'" || ch === "[") {
      const close = ch === "'" ? "'" : "]";
      i++;
      while (i < s.length) {
        if (s[i] === close) {
          if (s[i + 1] !== close) break;
          i++;
        }
        i++;
      }
    } else if (ch === "(") {
      depth++;
    } else if (ch === ")" && --depth === 0) {
      return i;
    }
  }
  return -1;
}
export function cleanMssqlDefault(raw: string): string {
  let s = raw.trim();
  while (s.startsWith("(") && mssqlOuterParenCloses(s) === s.length - 1) {
    s = s.slice(1, -1).trim();
  }
  if (s.startsWith("N'") && s.endsWith("'")) {
    s = s.slice(1);
  }
  return s;
}
const escapeMssqlId = (s: string) => s.replace(/]/g, "]]");
type MssqlSpatialInput = { wkt: string; srid: number | null };
function parseMssqlSpatialInput(
  value: string,
  spatialType?: "geometry" | "geography",
): MssqlSpatialInput {
  const match = /^(?:SRID\s*=\s*(-?\d+)\s*;\s*)?([\s\S]+)$/i.exec(value.trim());
  const wkt = match?.[2]?.trim();
  const sridText = match?.[1];
  const srid = sridText === undefined ? null : Number(sridText);
  if (
    !wkt ||
    !/^(?:fullglobe\b$|(?:point|linestring|polygon|multipoint|multilinestring|multipolygon|geometrycollection|circularstring|compoundcurve|curvepolygon)\s*(?:\(|empty\b))/i.test(
      wkt,
    ) ||
    (srid !== null &&
      (!Number.isSafeInteger(srid) ||
        srid < -2_147_483_648 ||
        srid > 2_147_483_647)) ||
    (spatialType === "geometry" && /^fullglobe\b/i.test(wkt))
  ) {
    throw new TypeError(
      "Enter SQL Server spatial data as WKT, optionally prefixed with SRID=...;.",
    );
  }
  return { wkt, srid };
}
function isUnicodeMssqlLiteralType(nativeType: string): boolean {
  return ["nchar", "nvarchar", "ntext", "xml", "sql_variant"].includes(
    baseTypeName(nativeType),
  );
}
function formatMssqlStringPreviewLiteral(
  value: string,
  nativeType?: string,
): string {
  // Strings are bound as nvarchar; a plain literal would pass non-ASCII text through the database code page.
  return formatSqlPreviewStringLiteral(
    value,
    (nativeType !== undefined && isUnicodeMssqlLiteralType(nativeType)) ||
      /[^\p{ASCII}]/u.test(value)
      ? "N"
      : "",
  );
}
function normalizeDatetimeLiteral(value: string): string {
  const literal = normalizeMssqlYearPrefix(value.trim());
  return DATE_ONLY_RE.test(literal)
    ? literal
    : normalizeSqlDatetimeOffsetSpacing(literal);
}
function isMssqlLegacyDatetimeType(nativeType: string): boolean {
  const baseType = baseTypeName(nativeType);
  return baseType === "datetime" || baseType === "smalldatetime";
}
function languageNeutralMssqlDatetimeLiteral(
  value: string,
  nativeType: string,
): string {
  if (!isMssqlLegacyDatetimeType(nativeType)) return value;
  const literal = normalizeMssqlTemporalClock(value.trim());
  if (DATE_ONLY_RE.test(literal)) return `${literal}T00:00:00`;
  return literal.replace(/^(\d{4}-\d{2}-\d{2}) (?=\d{2}:\d{2}:\d{2})/, "$1T");
}
function mssqlSqlVariantInputParam(
  value: unknown,
  nativeType: string,
): unknown {
  if (typeof value !== "string") return value;
  const baseType = baseTypeName(nativeType);
  if (baseType === "float" || baseType === "real") {
    const trimmed = value.trim();
    if (!APPROXIMATE_NUMERIC_RE.test(trimmed)) return value;
    const numeric = Number(trimmed);
    return Number.isFinite(numeric) ? numeric : value;
  }
  return languageNeutralMssqlDatetimeLiteral(value, nativeType);
}
function normalizeDateLiteral(value: string): string {
  const trimmed = normalizeMssqlYearPrefix(value.trim());
  if (DATE_ONLY_RE.test(trimmed)) {
    return trimmed;
  }
  if (ISO_DATETIME_RE.test(trimmed)) {
    if (!hasExplicitTimezone(trimmed)) {
      return trimmed.slice(0, 10);
    }
    return isoToLocalDateStr(trimmed) ?? trimmed.slice(0, 10);
  }
  const normalizedSql = normalizeSqlDatetimeOffsetSpacing(trimmed);
  if (DATETIME_SQL_RE.test(normalizedSql)) {
    if (hasExplicitTimezone(normalizedSql)) {
      return (
        isoToLocalDateStr(normalizedSql.replace(" ", "T")) ??
        normalizedSql.slice(0, 10)
      );
    }
    return normalizedSql.slice(0, 10);
  }
  return trimmed;
}
function isSetFlag(value: boolean | number | null | undefined): boolean {
  return value === true || value === 1;
}
function columnTypeName(meta: MssqlArrayColumnMeta | undefined): string {
  const rawType = meta?.type;
  if (!rawType) return "";
  if (typeof rawType === "function") {
    return rawType.name;
  }
  return typeof rawType.type === "function" ? rawType.type.name : "";
}

function mssqlQueryColumnMeta(meta: MssqlArrayColumnMeta): QueryColumnMeta {
  const typeName = columnTypeName(meta).toLowerCase();
  if (["tinyint", "smallint", "int", "bigint"].includes(typeName)) {
    return { category: "integer" };
  }
  if (["decimal", "numeric", "money", "smallmoney"].includes(typeName)) {
    return { category: "decimal" };
  }
  if (["float", "real"].includes(typeName)) {
    return { category: "float" };
  }
  return { category: null };
}
function temporalSearchLiteral(value: string): string {
  const trimmed = value.trim();
  const hasMatchingQuotes =
    (trimmed.startsWith('"') && trimmed.endsWith('"')) ||
    (trimmed.startsWith("'") && trimmed.endsWith("'"));
  const unquoted =
    hasMatchingQuotes && trimmed.length >= 2 ? trimmed.slice(1, -1) : trimmed;
  return normalizeDatetimeLiteral(unquoted).replace(" ", "T");
}
function datetimeOffsetSearchLiteral(value: string): string {
  const normalized = temporalSearchLiteral(value);
  const match =
    /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?([+-]\d{2}:\d{2}|Z)$/i.exec(
      normalized,
    );
  if (!match) {
    return normalized;
  }
  const prefix = match[1];
  const fraction = match[2] ?? "";
  const offset = match[3];
  if (fraction === "") {
    return normalized;
  }
  const compactFraction = fraction.replace(/0+$/, "");
  if (compactFraction === "") {
    return `${prefix}%${offset}`;
  }
  return `${prefix}${compactFraction}%${offset}`;
}
const MSSQL_FILTER_DENYLIST = new Set([
  "hierarchyid",
  "sql_variant",
  "timestamp",
  "rowversion",
]);
export class MSSQLDriver extends BaseDBDriver {
  protected override getQueryEditorSqlDialect() {
    return "transactsql" as const;
  }

  private pool: mssql.ConnectionPool | null = null;
  private readonly poolConnections = new Map<
    mssql.ConnectionPool,
    Set<mssql.Connection>
  >();
  private readonly config: ConnectionConfig;
  private readonly activeRequests = new Map<
    mssql.Request,
    number | undefined
  >();
  private readonly querySessions = new Set<MssqlQuerySession>();
  private readonly recycleAfterTimeout = createTimeoutRecycler(this);
  private connectionEpoch = 0;
  constructor(
    config: ConnectionConfig,
    timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
  ) {
    super(timeoutSettingsProvider);
    this.config = config;
  }
  private requirePool(): mssql.ConnectionPool {
    const metadata = getMetadataContext();
    if (this.pool) {
      if (metadata)
        return new Proxy(this.pool, {
          get(target, property) {
            if (property === "request")
              return () => {
                metadata.signal.throwIfAborted();
                const request = target.request();
                const query = request.query;
                request.query = ((...args: unknown[]) =>
                  withMetadataResource(
                    () => request.cancel(),
                    () => Reflect.apply(query, request, args),
                  )) as typeof query;
                return request;
              };
            const value = Reflect.get(target, property, target);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });
      return this.pool;
    }
    throw new Error("[RapiDB] MSSQL connection is not open");
  }
  private poolConfig(): mssql.config {
    const forwardedTransport = getSshTcpForwardTransport(this.config);
    const serverHost = forwardedTransport?.localHost ?? this.config.host;
    const serverPort = forwardedTransport?.localPort ?? this.config.port;
    if (!serverHost) {
      throw new Error("[RapiDB] MSSQL host is required");
    }
    const tlsConfig = normalizeConnectionTlsConfig(this.config);
    const trustCert = tlsConfig?.mode === "requireTrustServerCertificate";
    const runtimeServerName = getMssqlServerName(this.config);
    return {
      server: serverHost,
      port: serverPort,
      database: this.config.database,
      // tarn awaits async validators (including node-mssql's own SELECT 1)
      // although its declaration only accepts synchronous predicates.
      pool: {
        idleTimeoutMillis: 120_000,
        validate: MssqlQuerySession.validate,
      } as unknown as mssql.config["pool"],
      user: this.config.username,
      password: this.config.password,
      connectionTimeout: this.getConnectionTimeoutMs(),
      requestTimeout: this.getDbOperationTimeoutMs(),
      options: {
        encrypt: tlsConfig !== undefined,
        trustServerCertificate: trustCert,
        enableArithAbort: true,
        abortTransactionOnError: true,
        serverName: tlsConfig
          ? (runtimeServerName ?? (!trustCert ? this.config.host : undefined))
          : undefined,
        useUTC: false,
      },
    };
  }
  private createNVarCharType(value: unknown): MssqlSqlType {
    const length = typeof value === "string" ? value.length : 0;
    return mssql.NVarChar(length === 0 || length > 4000 ? mssql.MAX : length);
  }
  private normalizeInputValue(
    value: unknown,
    column?: ColumnTypeMeta,
  ): unknown {
    if (value === null || value === undefined || value === "") return value;
    if (typeof value !== "string") return value;
    if (column?.category === "text") return value;
    const trimmed = value.trim();
    if (trimmed === "") return value;
    if (column && this.hasBitSemantics(column)) {
      const normalized = this.parseBooleanInput(trimmed);
      if (normalized !== null) {
        return normalized ? 1 : 0;
      }
    }
    if (column?.category === "binary") {
      return super.coerceInputValue(trimmed, column);
    }
    if (column?.category === "integer") {
      if (INTEGER_RE.test(trimmed)) {
        return baseTypeName(column.nativeType) === "bigint"
          ? BigInt(trimmed)
          : Number(trimmed);
      }
      return value;
    }
    if (column?.category === "float") {
      return DECIMAL_RE.test(trimmed) ? Number(trimmed) : value;
    }
    if (column?.category === "decimal") {
      return DECIMAL_RE.test(trimmed) ? trimmed : value;
    }
    if (column?.category === "date") {
      return normalizeDateLiteral(trimmed);
    }
    if (column?.category === "time") {
      return MSSQL_TIME_RE.test(trimmed) ? trimmed : value;
    }
    if (column?.category === "datetime") {
      const normalized = isMssqlLegacyDatetimeType(column.nativeType)
        ? normalizeMssqlTemporalClock(normalizeDatetimeLiteral(trimmed))
        : normalizeDatetimeLiteral(trimmed);
      return ISO_DATETIME_RE.test(normalized) ||
        DATETIME_SQL_RE.test(normalized.replace("T", " ")) ||
        (isMssqlLegacyDatetimeType(column.nativeType) &&
          DATE_ONLY_RE.test(normalized))
        ? languageNeutralMssqlDatetimeLiteral(normalized, column.nativeType)
        : value;
    }
    if (DATE_ONLY_RE.test(trimmed) || MSSQL_TIME_RE.test(trimmed)) {
      return trimmed;
    }
    const normalizedDateTime = normalizeDatetimeLiteral(trimmed);
    if (
      ISO_DATETIME_RE.test(normalizedDateTime) ||
      DATETIME_SQL_RE.test(normalizedDateTime.replace("T", " "))
    ) {
      return normalizedDateTime;
    }
    return value;
  }
  private typeForValue(value: unknown): MssqlSqlType {
    if (Buffer.isBuffer(value)) {
      return mssql.VarBinary(value.length === 0 ? mssql.MAX : value.length);
    }
    if (typeof value === "bigint") return mssql.BigInt;
    if (typeof value === "number") {
      if (!Number.isFinite(value) || !Number.isInteger(value)) {
        return mssql.Float;
      }
      if (!Number.isSafeInteger(value)) {
        return mssql.Float;
      }
      if (value >= 0 && value <= 255) return mssql.TinyInt;
      if (value >= -32768 && value <= 32767) return mssql.SmallInt;
      if (value >= -2147483648 && value <= 2147483647) return mssql.Int;
      return mssql.BigInt;
    }
    if (typeof value === "boolean") return mssql.Bit;
    if (value instanceof Date) return mssql.DateTime2(7);
    return this.createNVarCharType(value);
  }
  private bindRequestInput(
    request: mssql.Request,
    name: string,
    rawValue: unknown,
  ): void {
    const value = rawValue === undefined ? null : rawValue;
    request.input(name, this.typeForValue(value), value);
  }
  private bindPositionalParameters(
    request: mssql.Request,
    sql: string,
    params?: readonly unknown[],
  ): string {
    if (!params || params.length === 0) {
      return sql;
    }
    const offsets = questionMarkPlaceholderOffsets(
      sql,
      this.getQuestionMarkPlaceholderOptions(),
    );
    if (offsets.length !== params.length) {
      throw new Error(
        `[RapiDB] MSSQL parameter mismatch: SQL has ${offsets.length} placeholder(s) but ${params.length} value(s) were supplied.`,
      );
    }
    return replaceQuestionMarkPlaceholders(sql, offsets, (index) => {
      const name = `p${index + 1}`;
      this.bindRequestInput(request, name, params[index]);
      return `@${name}`;
    });
  }
  private formatQueryValue(
    value: unknown,
    columnMeta: MssqlArrayColumnMeta | undefined,
  ): unknown {
    const typeName = columnTypeName(columnMeta);
    if (typeName === "Bit") {
      if (value === true || value === 1 || value === "1") {
        return 1;
      }
      if (value === false || value === 0 || value === "0") {
        return 0;
      }
    }
    if (typeName === "Real" && typeof value === "number") {
      return Number.isFinite(value) ? value : null;
    }
    if (value instanceof Date && !Number.isNaN(value.getTime())) {
      if (typeName === "DateTime" || typeName === "SmallDateTime") {
        return `${formatMssqlLocalDate(value)} ${formatMssqlLocalTime(value)}`;
      }
      if (typeName === "Date") {
        return formatMssqlLocalDate(value);
      }
      if (typeName === "Time") {
        return formatMssqlLocalTime(value);
      }
      if (typeName === "DateTimeOffset") {
        return `${formatMssqlLocalDate(value)} ${formatMssqlLocalTime(value)}${formatMssqlOffsetMinutes(-value.getTimezoneOffset())}`;
      }
    }
    return value;
  }
  async connect(): Promise<void> {
    const epoch = ++this.connectionEpoch;
    for (const session of this.querySessions) session.cancel();
    if (this.pool !== null) {
      const previousPool = this.pool;
      this.pool = null;
      try {
        await this.closePool(previousPool);
      } catch {}
    }
    this.assertConnectionEpoch(epoch);
    const connections = new Set<mssql.Connection>();
    // The server names the database first (4060), then says the login failed;
    // the client reports only the last error.
    let databaseRefusal: string | undefined;
    const pool = new mssql.ConnectionPool({
      ...this.poolConfig(),
      beforeConnect: (connection) => {
        connections.add(connection);
        connection.on("errorMessage", (error) => {
          if (error.number === 4060) databaseRefusal = error.message;
        });
        connection.once("end", () => connections.delete(connection));
      },
    });
    this.poolConnections.set(pool, connections);
    pool.on("error", (err: unknown) => {
      logger.error("MSSQL pool error", err);
      if (this.pool === pool) this.connectionLoss.reportIfLost(err);
    });
    try {
      await pool.connect();
      this.assertConnectionEpoch(epoch);
      this.pool = pool;
    } catch (error) {
      await this.closePool(pool).catch(() => undefined);
      if (databaseRefusal && error instanceof mssql.ConnectionError) {
        error.message = `${databaseRefusal} ${error.message}`;
      }
      throw error;
    }
  }
  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw new DOMException(
        "MSSQL connection attempt cancelled",
        "AbortError",
      );
    }
  }

  async disconnect(): Promise<void> {
    this.connectionEpoch += 1;
    for (const session of this.querySessions) session.cancel();
    const pool = this.pool;
    this.pool = null;
    if (pool) await this.closePool(pool);
  }

  private async closePool(pool: mssql.ConnectionPool): Promise<void> {
    const connections = this.poolConnections.get(pool);
    this.poolConnections.delete(pool);
    try {
      await closeDriverResource(
        () => pool.close(),
        () => {
          for (const connection of connections ?? []) {
            try {
              connection.close();
            } catch (error) {
              logger.error("MSSQL transport cleanup failed", error);
            }
          }
        },
      );
    } finally {
      connections?.clear();
    }
  }

  async cancelCurrentOperation(
    context?: OperationCancellationContext,
  ): Promise<void> {
    if (
      context?.operationName !== "query" ||
      context.requestToken === undefined
    ) {
      return;
    }
    for (const session of this.querySessions) {
      if (session.requestToken === context.requestToken) session.cancel();
    }
    for (const [request, requestToken] of this.activeRequests) {
      if (requestToken !== context.requestToken) {
        continue;
      }
      try {
        request.cancel();
      } catch {}
    }
  }

  async recycleConnectionAfterTimeout(): Promise<void> {
    await this.recycleAfterTimeout();
  }

  private tableRequest(schema: string, table: string): mssql.Request {
    return this.requirePool()
      .request()
      .input("schema", mssql.NVarChar, schema)
      .input("table", mssql.NVarChar, table);
  }

  private async executeTrackedRequest<T>(
    request: mssql.Request,
    operation: (request: mssql.Request) => Promise<T>,
    requestToken?: number,
  ): Promise<T> {
    this.activeRequests.set(request, requestToken);
    try {
      return await operation(request);
    } finally {
      this.activeRequests.delete(request);
    }
  }

  isConnected(): boolean {
    return this.pool?.connected ?? false;
  }

  getEntityManifest(): DriverEntityManifest {
    return MSSQL_ENTITY_MANIFEST;
  }

  async listDatabases(): Promise<DatabaseInfo[]> {
    const res = await this.requirePool()
      .request()
      .query<NamedRow>(
        `SELECT name
         FROM sys.databases 
         WHERE database_id > 4 AND
          HAS_DBACCESS(name) = 1 AND
          state_desc = 'ONLINE' ORDER BY name`,
      );
    return res.recordset.map((row) => ({
      name: row.name,
      schemas: [],
    }));
  }
  async listSchemas(database: string): Promise<SchemaInfo[]> {
    const res = await this.requirePool()
      .request()
      .query<NamedRow>(`SELECT name
        FROM [${escapeMssqlId(database)}].sys.schemas
        WHERE principal_id < 16384
          AND name NOT IN ('sys', 'INFORMATION_SCHEMA', 'guest')
        ORDER BY name`);
    return res.recordset.map((row) => ({ name: row.name }));
  }
  async listObjects(
    database: string,
    schema: string,
    { exactName }: { exactName?: string } = {},
  ): Promise<TableInfo[]> {
    const objects: TableInfo[] = [];
    const request = () => {
      const req = this.requirePool()
        .request()
        .input("schema", mssql.NVarChar, schema);
      return exactName === undefined
        ? req
        : req.input("exactName", mssql.NVarChar, exactName);
    };
    const tableRes =
      await request().query<ObjectRow>(`SELECT TABLE_NAME AS name, TABLE_TYPE AS type
         FROM [${escapeMssqlId(database)}].INFORMATION_SCHEMA.TABLES
         WHERE TABLE_SCHEMA = @schema ${exactName === undefined ? "" : "AND TABLE_NAME=@exactName"} ORDER BY TABLE_NAME`);
    for (const row of tableRes.recordset) {
      objects.push({
        schema,
        name: row.name,
        type: (row.type.includes("VIEW")
          ? "view"
          : "table") as TableInfo["type"],
      });
    }
    try {
      const routineRes = await request().query<ObjectRow>(`SELECT o.name,
                  CASE o.type WHEN 'P' THEN 'procedure' WHEN 'PC' THEN 'procedure'
                              WHEN 'FN' THEN 'function'  WHEN 'IF' THEN 'function'
                              WHEN 'TF' THEN 'function'  WHEN 'AF' THEN 'function'
                              ELSE 'function' END AS type
           FROM [${escapeMssqlId(database)}].sys.objects o
           JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = o.schema_id
           WHERE s.name = @schema AND o.type IN ('P','PC','FN','IF','TF','AF')
           ${exactName === undefined ? "" : "AND o.name=@exactName"}
           ORDER BY o.name`);
      for (const row of routineRes.recordset) {
        objects.push({
          schema,
          name: row.name,
          type: row.type as TableInfo["type"],
        });
      }
    } catch {}
    try {
      const sequenceRes = await request().query<NamedRow>(`SELECT seq.name
           FROM [${escapeMssqlId(database)}].sys.sequences seq
           JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = seq.schema_id
           WHERE s.name = @schema
           ${exactName === undefined ? "" : "AND seq.name=@exactName"}
           ORDER BY seq.name`);
      for (const row of sequenceRes.recordset) {
        objects.push({
          schema,
          name: row.name,
          type: "sequence",
        });
      }
    } catch {}
    try {
      const typeRes = await request().query<NamedRow>(`SELECT t.name
           FROM [${escapeMssqlId(database)}].sys.types t
           JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = t.schema_id
           WHERE s.name = @schema
             AND t.is_user_defined = 1
             ${exactName === undefined ? "" : "AND t.name=@exactName"}
           ORDER BY t.name`);
      for (const row of typeRes.recordset) {
        objects.push({
          schema,
          name: row.name,
          type: "type",
        });
      }
    } catch {}
    return objects;
  }
  async describeTable(
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    return (
      (await this.readCatalogColumns(database, schema, table)).get(table) ?? []
    );
  }
  async describeTables(
    database: string,
    schema: string,
    tables: readonly string[],
  ) {
    return this.readCatalogColumns(database, schema, tables);
  }
  private async readCatalogColumns(
    database: string,
    schema: string,
    table: string | readonly string[],
  ) {
    const request =
      typeof table === "string"
        ? this.tableRequest(schema, table)
        : this.requirePool().request().input("schema", mssql.NVarChar, schema);
    // A single parameter avoids compiling a different 1000-parameter plan per batch.
    if (typeof table !== "string")
      request.input("tables", mssql.NVarChar(mssql.MAX), JSON.stringify(table));
    const filter =
      typeof table === "string"
        ? "= @table"
        : `IN (SELECT name FROM OPENJSON(@tables) WITH (name nvarchar(128) '$'))`;
    const res = await request.query<
      DescribeColumnRow & { TABLE_NAME: string }
    >(`SELECT
           o.name AS TABLE_NAME,
           CASE WHEN o.type = 'U' AND c.is_computed = 0 AND ut.is_user_defined = 0
                AND ut.is_assembly_type = 0 THEN 1 ELSE 0 END AS reusable,
           c.name                                                AS COLUMN_NAME,
           ut.name                                              AS DATA_TYPE,
           CASE WHEN ut.is_assembly_type = 1 THEN ut.name
                ELSE bt.name END                                AS BASE_TYPE,
           c.max_length,
           c.precision,
           c.scale,
           c.collation_name                                    AS COLLATION_NAME,
           c.is_nullable                                        AS IS_NULLABLE,
           c.is_identity,
           c.is_computed,
           cc.definition                                        AS COMPUTED_DEFINITION,
           cc.is_persisted,
           dc.definition                                        AS COLUMN_DEFAULT,
           CASE WHEN pk.column_id IS NOT NULL THEN 1 ELSE 0 END AS IS_PK,
           pk.key_ordinal                                       AS PK_ORDINAL,
           CASE WHEN fk.parent_column_id IS NOT NULL THEN 1 ELSE 0 END AS IS_FK
         FROM [${escapeMssqlId(database)}].sys.columns c
         JOIN [${escapeMssqlId(database)}].sys.types ut ON ut.user_type_id = c.user_type_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.types bt ON bt.user_type_id = c.system_type_id AND bt.system_type_id = c.system_type_id
         JOIN [${escapeMssqlId(database)}].sys.objects  o ON o.object_id = c.object_id
         JOIN [${escapeMssqlId(database)}].sys.schemas  s ON s.schema_id  = o.schema_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.computed_columns cc
           ON cc.object_id = c.object_id AND cc.column_id = c.column_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.default_constraints dc
           ON dc.object_id = c.default_object_id
         LEFT JOIN (
           SELECT ic.object_id, ic.column_id, ic.key_ordinal
           FROM [${escapeMssqlId(database)}].sys.index_columns ic
           JOIN [${escapeMssqlId(database)}].sys.indexes       i
             ON i.object_id = ic.object_id AND i.index_id = ic.index_id
           WHERE i.is_primary_key = 1
         ) pk ON pk.object_id = c.object_id AND pk.column_id = c.column_id
         LEFT JOIN (
           SELECT DISTINCT fkc.parent_object_id, fkc.parent_column_id
           FROM [${escapeMssqlId(database)}].sys.foreign_key_columns fkc
         ) fk ON fk.parent_object_id = c.object_id AND fk.parent_column_id = c.column_id
         WHERE s.name = @schema AND o.name ${filter}
         ORDER BY c.column_id`);
    const result = new Map<string, ColumnMeta[]>();
    for (const [name, rows] of groupCatalogRows(
      res.recordset,
      typeof table === "string" ? table : undefined,
    )) {
      result.set(
        name,
        rows.map((row): ColumnMeta => {
          const isIdentity = isSetFlag(row.is_identity);
          const isRowVersion = [row.DATA_TYPE, row.BASE_TYPE].some(
            (typeName) =>
              typeName != null &&
              ["rowversion", "timestamp"].includes(baseTypeName(typeName)),
          );
          const isComputed = isSetFlag(row.is_computed);
          const isPersisted = isComputed
            ? isSetFlag(row.is_persisted)
            : undefined;
          const defaultValue =
            !isComputed && row.COLUMN_DEFAULT != null
              ? cleanMssqlDefault(row.COLUMN_DEFAULT)
              : undefined;
          return {
            ...(row.reusable === 1 ? { [REUSABLE_TABLE_COLUMN]: true } : {}),
            name: row.COLUMN_NAME,
            type: mssqlFullType(
              row.DATA_TYPE,
              row.max_length,
              row.precision,
              row.scale,
            ),
            ...(row.BASE_TYPE && row.BASE_TYPE !== row.DATA_TYPE
              ? {
                  baseType: mssqlFullType(
                    row.BASE_TYPE,
                    row.max_length,
                    row.precision,
                    row.scale,
                  ),
                }
              : {}),
            ...(row.COLLATION_NAME ? { collation: row.COLLATION_NAME } : {}),
            nullable: isSetFlag(row.IS_NULLABLE),
            defaultValue,
            identityGeneration: isIdentity ? "always" : undefined,
            isReadOnly: isIdentity || isRowVersion,
            isComputed,
            computedExpression: row.COMPUTED_DEFINITION ?? undefined,
            generatedKind: isComputed
              ? isPersisted
                ? "stored"
                : "virtual"
              : undefined,
            isPersisted,
            isPrimaryKey: row.IS_PK === 1,
            ...(row.IS_PK === 1 &&
            baseTypeName(row.BASE_TYPE ?? row.DATA_TYPE) === "sql_variant"
              ? { mssqlSqlVariantPrimaryKey: true }
              : {}),
            primaryKeyOrdinal: row.PK_ORDINAL ?? undefined,
            isForeignKey: row.IS_FK === 1,
          };
        }),
      );
    }
    return result;
  }
  private async pinReadOnlySources(
    session: MssqlQuerySession,
    sql: string,
    sources: readonly MssqlReadSource[],
  ): Promise<{ sql: string; plain: boolean }> {
    let plain = true;
    const refusal = () =>
      markRequestRefusal(
        new Error(
          "[RapiDB] SQL Server read-only queries require lockable base tables whose column types can be verified and do not include CLR types. RapiDB checks every column in each table, even columns not selected. Views, synonyms and other sources that cannot be pinned are not supported. Nothing ran.",
        ),
      );
    const quote = (parts: readonly string[]) =>
      parts.map((part) => `[${escapeMssqlId(part)}]`).join(".");
    const cteResolution = new Map<string, boolean>();
    const resolvesToCte = async (source: MssqlReadSource) => {
      if (!source.visibleCtes?.length) return false;
      const key = JSON.stringify([source.name, source.visibleCtes]);
      const cached = cteResolution.get(key);
      if (cached !== undefined) return cached;
      const marker = `rapidb_${randomUUID().replaceAll("-", "")}`;
      const ctes = source.visibleCtes
        .map((name) => `${quote([name])} AS (SELECT 1 AS ${quote([marker])})`)
        .join(", ");
      const probe = `WITH ${ctes} SELECT * FROM ${quote(source.name)}`;
      const request = session
        .request()
        .input("probe", mssql.NVarChar(mssql.MAX), probe);
      const result = await session.execute(request, (tracked) =>
        tracked.query<{ name: string | null; errorNumber: number | null }>(`
          SELECT name, error_number AS errorNumber
          FROM sys.dm_exec_describe_first_result_set(@probe, NULL, 0)
        `),
      );
      const columns = result.recordset;
      if (
        !columns?.length ||
        columns.some(({ errorNumber }) => errorNumber !== null)
      )
        throw refusal();
      const isCte = columns.length === 1 && columns[0].name === marker;
      cteResolution.set(key, isCte);
      return isCte;
    };
    interface SourceMetadata {
      objectId: number;
      databaseName: string;
      schemaName: string;
      tableName: string;
      columnCount: number | string;
      unverified: number | null;
      computed: number | null;
      is_memory_optimized?: boolean | number | null;
      is_external?: boolean | number | null;
    }
    const isAbsentOrOff = (flag: boolean | number | null | undefined) =>
      flag === undefined || flag === false || flag === 0;
    const resolve = async (name: readonly string[]) => {
      if (name.at(-1)?.startsWith("#")) throw refusal();
      const database = name.length === 3 ? name[0] : null;
      const catalog = database === null ? "sys" : `${quote([database])}.sys`;
      const request = session
        .request()
        .input("source", mssql.NVarChar, quote(name))
        .input("database", mssql.NVarChar, database);
      const result = await session.execute(request, (tracked) =>
        tracked.query<SourceMetadata>(`
          SELECT t.*, t.object_id AS objectId,
                 CASE WHEN @database IS NULL THEN DB_NAME()
                      ELSE DB_NAME(DB_ID(@database)) END AS databaseName,
                 s.name AS schemaName, t.name AS tableName,
                 types.columnCount, types.unverified, types.computed
          FROM ${catalog}.tables t
          JOIN ${catalog}.schemas s ON s.schema_id = t.schema_id
          CROSS APPLY (
            SELECT COUNT_BIG(c.column_id) AS columnCount,
                   MAX(CONVERT(int, c.is_computed)) AS computed,
                   MAX(CASE WHEN c.system_type_id IS NULL OR c.system_type_id = 240
                              OR ty.is_assembly_type IS NULL OR ty.is_assembly_type = 1
                            THEN 1 ELSE 0 END) AS unverified
            FROM ${catalog}.columns c
            LEFT JOIN ${catalog}.types ty ON ty.user_type_id = c.user_type_id
            WHERE c.object_id = t.object_id
          ) types
          WHERE t.object_id = OBJECT_ID(@source, N'U')
            AND t.is_ms_shipped = 0
        `),
      );
      const table = result.recordset?.[0];
      if (
        !table?.databaseName ||
        !table.schemaName ||
        !table.tableName ||
        !Number.isInteger(table.objectId) ||
        !isAbsentOrOff(table.is_memory_optimized) ||
        !isAbsentOrOff(table.is_external)
      ) {
        throw refusal();
      }
      return table;
    };

    const replacements = new Map<string, string>();
    const locked = new Map<string, number>();
    let offset = 0;
    let pinnedSql = "";
    for (const source of [...sources].sort((a, b) => a.start - b.start)) {
      if (await resolvesToCte(source)) continue;
      const originalName = quote(source.name);
      let canonical = replacements.get(originalName);
      if (!canonical) {
        const table = await resolve(source.name);
        const qualified = [
          table.databaseName,
          table.schemaName,
          table.tableName,
        ];
        canonical = quote(qualified);
        const lockedId = locked.get(canonical);
        if (lockedId === undefined) {
          await session.execute(session.request(), (request) =>
            request.batch(
              `DECLARE @rapidb_touch int; SELECT TOP (1) @rapidb_touch = 1 FROM ${canonical} WITH (TABLOCK, HOLDLOCK) OPTION (EXPAND VIEWS);`,
            ),
          );
          if (!session.hasOpenTransaction()) throw refusal();
          const verified = await resolve(qualified);
          if (
            verified.objectId !== table.objectId ||
            !(Number(verified.columnCount) > 0) ||
            verified.unverified !== 0
          )
            throw refusal();
          plain &&= verified.computed === 0;
          locked.set(canonical, table.objectId);
        } else if (lockedId !== table.objectId) {
          throw refusal();
        }
        replacements.set(originalName, canonical);
      }
      pinnedSql += sql.slice(offset, source.start) + canonical;
      offset = source.end;
    }
    return { sql: pinnedSql + sql.slice(offset), plain };
  }

  async query(
    sql: string,
    params?: unknown[],
    operationContext?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    throwIfQueryCancelled(operationContext);
    const database = operationContext?.database;
    const start = Date.now();
    let hardCap: ReturnType<typeof queryCollectionLimit>;
    let read: ReturnType<typeof singleReadOnlySelect> | undefined;
    let batches: ReturnType<typeof parseMssqlBatches>;
    try {
      if (database !== undefined && !isMssqlQueryDatabase(database)) {
        throw new Error("[RapiDB] Invalid SQL Server query database.");
      }
      hardCap = queryCollectionLimit(operationContext?.hardCap);
      read = operationContext?.readOnly
        ? singleReadOnlySelect(sql, "mssql")
        : undefined;
      if (read && "reason" in read) throw new Error(read.reason);
      batches = read
        ? [{ sql: read.sql, repeatCount: 1 }]
        : parseMssqlBatches(sql);
      if (batches.length > 1 && params && params.length > 0) {
        throw new Error(
          "[RapiDB] MSSQL:parameters are not supported in multi-batch scripts (GO). " +
            "Use parameters only in single queries without the GO separator.",
        );
      }
    } catch (error) {
      throw markQueryNotSent(error);
    }
    if (batches.length === 0) {
      return {
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: Date.now() - start,
      };
    }
    const epoch = this.connectionEpoch;
    const session = new MssqlQuerySession(
      this.requirePool(),
      operationContext,
      () => this.assertConnectionEpoch(epoch),
    );
    this.querySessions.add(session);
    let failedResult: QueryResult | undefined;
    let resultError: Error | undefined;
    let interruptedAfterCommit = false;
    let dispatched = false;
    try {
      return await session.run(async () => {
        if (database !== undefined && !session.isInDatabase(database)) {
          const result = await session.execute(session.request(), (request) =>
            request.batch<{ databaseName: string }>(
              `USE [${escapeMssqlId(database)}]; SELECT DB_NAME() AS databaseName;`,
            ),
          );
          if (result.recordset?.[0]?.databaseName !== database) {
            throw new Error(
              "[RapiDB] SQL Server did not enter the pinned database. The query was not executed.",
            );
          }
        }
        const lockedRead = read?.mssqlSources;
        let pinnedPlain = false;
        if (lockedRead) {
          await session.execute(session.request(), (request) =>
            request.batch("BEGIN TRANSACTION;"),
          );
          if (!session.hasOpenTransaction()) {
            throw new Error(
              "[RapiDB] SQL Server read-only locking transaction did not start. Nothing ran.",
            );
          }
          const pinned = await this.pinReadOnlySources(
            session,
            batches[0].sql,
            lockedRead,
          );
          batches[0].sql = pinned.sql;
          pinnedPlain =
            pinned.plain &&
            /^\s*select\s+\*\s+from\s+\w+(?:\.\w+){0,2}\s*;?\s*$/i.test(sql);
        }
        // ROWCOUNT lives only on this leased session, which is reset before
        // release. Never set it for an arbitrary batch (it also limits DML).
        const sample =
          hardCap !== undefined &&
          operationContext?.allowShortRead &&
          !params?.length &&
          batches.length === 1 &&
          batches[0].repeatCount === 1 &&
          (pinnedPlain || isMssqlCatalogScan(sql));
        if (sample && hardCap !== undefined) {
          await session.execute(session.request(), (request) =>
            request.batch(`SET ROWCOUNT ${hardCap + 1};`),
          );
        }
        let lastResult: QueryResult = {
          columns: [],
          rows: [],
          rowCount: 0,
          executionTimeMs: 0,
        };
        const resultSets: QueryResultSet[] = [];
        const resultBudget: MssqlResultBudget = {
          remainingSets: MSSQL_MAX_RETAINED_RESULT_SETS,
          remainingColumns: MSSQL_MAX_RETAINED_RESULT_COLUMNS,
        };
        let retainedRows = 0;
        let resultRowCount = 0;
        let affectedRows = 0;
        let affectedRowsUnknown = false;
        let resultSetsTruncated = false;
        let stopBatches = false;
        let submittedBatches = 0;
        const totalBatches = batches.reduce(
          (total, batch) => total + batch.repeatCount,
          0,
        );
        const laterBatchesNotRun = () =>
          ` Batch ${submittedBatches} of ${totalBatches}${
            totalBatches > batches.length ? " (GO repeats counted)" : ""
          } failed; later GO batches were not run.`;
        let earlierWork = false;
        let countedAny = false;
        const observedWork = new MssqlWriteWork(
          () => session.hasOpenTransaction(),
          !operationContext?.ownSession,
        );
        const work = operationContext?.ownSession ? observedWork : undefined;
        const stopWatchingRollback = session.onTransactionRollback(() =>
          observedWork.rolledBack(),
        );
        try {
          for (const [batchIndex, { sql: batch, repeatCount }] of [
            ...batches.entries(),
          ]) {
            const currentParams = batches.length === 1 ? params : undefined;
            const runsProcedure = runsMssqlProcedure(batch);
            for (let repetition = 0; repetition < repeatCount; repetition++) {
              const remainingHardCap =
                hardCap === undefined
                  ? undefined
                  : Math.max(0, hardCap - retainedRows);
              let batchResult: QueryResult;
              let batchDmlCompleted = false;
              let batchStatementCompleted = false;
              const afterError = { error: false, completed: false, set: false };
              submittedBatches++;
              try {
                batchResult = await this._executeBatch(
                  session,
                  batch,
                  currentParams,
                  start,
                  remainingHardCap,
                  resultBudget,
                  operationContext?.ownSession,
                  {
                    onDispatch: () => {
                      dispatched = true;
                    },
                    onDmlComplete: () => {
                      batchDmlCompleted = true;
                    },
                    onStatementComplete: (metadata, event) => {
                      observedWork.completed(metadata, event === "doneInProc");
                      batchStatementCompleted = true;
                      if (!afterError.error) return;
                      afterError.completed = true;
                      afterError.set ||=
                        metadata?.curCmd === undefined ||
                        MSSQL_SET_OPTION_COMMANDS.has(metadata.curCmd);
                    },
                    onStatementError: (metadata, event) => {
                      observedWork.failed(
                        event === "doneInProc",
                        event === "done" &&
                          metadata.rowCount === undefined &&
                          !runsProcedure,
                      );
                      afterError.error = true;
                    },
                  },
                );
              } catch (error) {
                if (
                  work?.committedDml &&
                  (session.hasStopped() || !isServerReportedQueryError(error))
                ) {
                  batchResult = {
                    columns: [],
                    rows: [],
                    rowCount: 0,
                    executionTimeMs: Date.now() - start,
                    error: normalizeUnknownError(error, this.config).message,
                  };
                } else if (
                  (!earlierWork &&
                    !(
                      !work &&
                      (batchDmlCompleted || observedWork.kept() !== "none") &&
                      isServerReportedQueryError(error)
                    ) &&
                    resultSets.length === 0 &&
                    !resultSetsTruncated) ||
                  session.hasStopped()
                ) {
                  if (
                    !work &&
                    submittedBatches < totalBatches &&
                    !session.hasStopped() &&
                    isServerReportedQueryError(error)
                  ) {
                    throw new Error(
                      `${normalizeUnknownError(error, this.config).message}${laterBatchesNotRun()}`,
                      { cause: error },
                    );
                  }
                  throw error;
                } else
                  batchResult = withReportedQueryError(
                    {
                      columns: [],
                      rows: [],
                      rowCount: 0,
                      executionTimeMs: Date.now() - start,
                      error: normalizeUnknownError(error, this.config).message,
                      ...(isServerReportedQueryError(error)
                        ? { serverReportedError: true }
                        : {}),
                    },
                    error,
                  );
              }
              if (
                !work &&
                batchResult.error !== undefined &&
                batchResult.serverReportedError === true &&
                !session.hasStopped()
              ) {
                const open = session.hasOpenTransaction();
                const kept = observedWork.kept();
                const rolledBack = observedWork.rolledBackTransaction;
                const mayHaveCommitted =
                  kept !== "none" || observedWork.ranProcedure;
                const onlyUnclassified = !batchDmlCompleted && !earlierWork;
                const summary = [
                  mayHaveCommitted
                    ? open || rolledBack
                      ? "Changes outside a rolled-back transaction may already be committed."
                      : kept !== "some"
                        ? "Statements completed; any changes they made may already be committed."
                        : "Data-changing statements completed; any changes they made may already be committed."
                    : "",
                  rolledBack && (!onlyUnclassified || mayHaveCommitted)
                    ? "SQL Server rolled back the open transaction at the error."
                    : "",
                  open && (!onlyUnclassified || mayHaveCommitted)
                    ? "The transaction the batch left open was rolled back when RapiDB reset the session."
                    : "",
                ]
                  .filter(Boolean)
                  .join(" ");
                if (summary)
                  batchResult.writeReport = { status: "unknown", summary };
              }
              if (
                batchResult.error !== undefined &&
                work?.committedDml &&
                (session.hasStopped() ||
                  batchResult.serverReportedError !== true)
              ) {
                interruptedAfterCommit = true;
                batchResult = {
                  ...batchResult,
                  ...interruptedAfterCommitFields(
                    interruptedAfterCommitReport({
                      engine: "SQL Server",
                      unit: "batch",
                      completed: submittedBatches - 1,
                      total: totalBatches,
                      committed:
                        "Statements of the script changed rows outside a transaction, or in one that was committed, and that work stays.",
                      ...(submittedBatches < totalBatches
                        ? { remark: "Later GO batches were not submitted." }
                        : {}),
                    }),
                  ),
                };
              }
              if (batchResult.error && read) {
                batchResult.failedStatement = { number: 1, of: 1 };
              }
              const priorAffectedRows = affectedRowsUnknown
                ? undefined
                : affectedRows;
              resultSetsTruncated ||= batchResult.resultSetsTruncated === true;
              affectedRowsUnknown ||= batchResult.affectedRowsUnknown === true;
              countedAny ||= batchResult.affectedRows !== undefined;
              affectedRows += batchResult.affectedRows ?? 0;
              for (const resultSet of batchResult.resultSets ?? []) {
                retainedRows += resultSet.rows.length;
                resultRowCount += resultSet.rowCount;
                resultSets.push({
                  ...resultSet,
                  id: `result-${resultSets.length + 1}`,
                });
              }
              lastResult =
                resultSets.length > 0
                  ? {
                      ...batchResult,
                      columns: resultSets[0].columns,
                      columnMeta: resultSets[0].columnMeta,
                      rows: resultSets[0].rows,
                      rowCount: resultRowCount,
                      resultSets,
                    }
                  : {
                      ...batchResult,
                      rowCount: affectedRowsUnknown ? 0 : affectedRows,
                    };
              lastResult.affectedRows = affectedRowsUnknown
                ? undefined
                : work && !countedAny
                  ? undefined
                  : affectedRows;
              if (affectedRowsUnknown) lastResult.affectedRowsUnknown = true;
              if (resultSetsTruncated) lastResult.resultSetsTruncated = true;
              withReportedQueryError(
                lastResult,
                reportedQueryErrorOf(batchResult),
              );
              if (batchResult.error) {
                if (
                  operationContext?.ownSession &&
                  batchResult.serverReportedError &&
                  work
                ) {
                  const priorBatches =
                    submittedBatches === 1
                      ? ""
                      : ` Prior ${submittedBatches === 2 ? "batch 1" : `batches 1–${submittedBatches - 1}`} completed: ${priorAffectedRows === undefined ? "affected row count unavailable" : `${priorAffectedRows} ${priorAffectedRows === 1 ? "row" : "rows"} affected`}.`;
                  const open = session.hasOpenTransaction();
                  const reportedError = reportedQueryErrorOf(batchResult);
                  const triggerEnded =
                    isMssqlTriggerEndedTransaction(reportedError);
                  if (triggerEnded) work.undoAbortedStatement();
                  const procName = Reflect.get(
                    Object(reportedError),
                    "procName",
                  );
                  if (
                    runsProcedure &&
                    ((typeof procName === "string" && procName !== "") ||
                      !(
                        !batchStatementCompleted &&
                        currentParams === undefined &&
                        (await this.batchFailsToParse(
                          session,
                          batch,
                          reportedError,
                        ))
                      ))
                  ) {
                    work.failedInProcedure();
                  }
                  const kept = work.kept();
                  const xactAbortOff =
                    !afterError.set &&
                    setsMssqlXactAbortOff(
                      batches
                        .slice(0, batchIndex + 1)
                        .map((submitted) => submitted.sql)
                        .join("\n"),
                    ) &&
                    (await this.sessionXactAbortOff(session));
                  const continued = afterError.completed
                    ? `SQL Server went on with the batch${work.openAtError ? `, and the transaction open at the error stayed open${open ? "" : " until the script ended it"}` : ""}.`
                    : "";
                  lastResult.affectedRows = undefined;
                  lastResult.writeReport = {
                    status: triggerEnded
                      ? "unknown"
                      : kept === "none"
                        ? "failed"
                        : kept === "some"
                          ? "partial"
                          : "unknown",
                    summary: `SQL Server reported an error in submitted batch ${submittedBatches} of ${totalBatches}.${priorBatches} ${
                      triggerEnded
                        ? `A trigger ended the transaction (error 3609): it may have changed data after that rollback, outside any transaction, so what took effect is unknown.${kept === "some" ? " Statements of the script also changed data that no rollback undid, and that stays." : ""}`
                        : kept === "none"
                          ? "Nothing took effect: no statement of the script changed data outside a transaction that was rolled back."
                          : kept === "some"
                            ? "Statements of the script changed data that no rollback undid (outside a transaction, or in one that was committed), and that stays."
                            : work.ranProcedure
                              ? "A procedure the script ran (EXEC) may have changed data and committed it, also before an error it raised: SQL Server does not report what a procedure changed (SET NOCOUNT ON hides even its statements)."
                              : work.onlyUnclear
                                ? "A ROLLBACK TRANSACTION went back to a savepoint, and RapiDB cannot tell which one: changes in the transaction the script then committed may have taken effect."
                                : "Statements of the script that SQL Server did not identify as reads or DML (DDL, EXEC and the like), or DML it completed without a row count (SET NOCOUNT ON), may have taken effect."
                    }${work.rolledBackTransaction ? " SQL Server rolled back the open transaction at the error." : ""}${xactAbortOff ? ` XACT_ABORT was OFF at the error${continued ? `: ${continued}` : "."}` : continued ? ` After the error, ${continued}` : ""}${open ? " The transaction the batch left open was rolled back when RapiDB reset the session." : ""}${submittedBatches < totalBatches ? " Later GO batches were not submitted." : ""}`,
                  };
                }
                if (
                  !work &&
                  submittedBatches < totalBatches &&
                  lastResult.error !== undefined
                ) {
                  lastResult.error += laterBatchesNotRun();
                }
                stopBatches = true;
                break;
              }
              earlierWork ||= batchDmlCompleted;
            }
            if (stopBatches) break;
          }
        } finally {
          stopWatchingRollback();
        }
        if (lockedRead && session.hasOpenTransaction()) {
          await session.execute(session.request(), (request) =>
            request.batch("ROLLBACK TRANSACTION;"),
          );
        }
        if (work && !lastResult.error && session.hasOpenTransaction()) {
          const kept = work.kept();
          throw new OpenTransactionRolledBackError(
            "MSSQL script ended with an open transaction; it cannot be reported as successful.",
            { earlierWork: kept },
          );
        }
        lastResult.executionTimeMs = Date.now() - start;
        if (lastResult.error) {
          failedResult = lastResult;
          resultError = new Error(lastResult.error);
          throw resultError;
        }
        return sample ? sampledResult(lastResult) : lastResult;
      });
    } catch (error) {
      if (failedResult && interruptedAfterCommit) return failedResult;
      if (failedResult) {
        this.assertConnectionEpoch(epoch);
        throwIfQueryCancelled(operationContext);
        if (error === resultError && !session.hasStopped()) {
          return failedResult;
        }
        if (error !== resultError) {
          throw Object.assign(
            new Error(
              `${failedResult.error} ${normalizeUnknownError(error, this.config).message}`,
              { cause: error },
            ),
            { executionState: "unknown" as const },
          );
        }
      }
      throw dispatched ? error : markQueryNotSent(error);
    } finally {
      this.querySessions.delete(session);
    }
  }
  private async sessionXactAbortOff(
    session: MssqlQuerySession,
  ): Promise<boolean> {
    try {
      const result = await session.execute(session.request(), (request) =>
        request.batch<{ xactAbort: number }>(
          "SELECT CAST(@@OPTIONS & 16384 AS int) AS xactAbort;",
        ),
      );
      return result.recordset?.[0]?.xactAbort === 0;
    } catch {
      return false;
    }
  }

  private async batchFailsToParse(
    session: MssqlQuerySession,
    batch: string,
    error: unknown,
  ): Promise<boolean> {
    const number = Reflect.get(Object(error), "number");
    const message = Reflect.get(Object(error), "message");
    if (typeof number !== "number" || typeof message !== "string") return false;
    try {
      await session.execute(session.request(), (request) =>
        request
          .input("batch", mssql.NVarChar(mssql.MAX), batch)
          .query("EXEC sys.sp_describe_undeclared_parameters @tsql = @batch;"),
      );
      return false;
    } catch (probeError) {
      const probe = Object(probeError) as {
        number?: unknown;
        precedingErrors?: unknown;
      };
      return (
        probe.number === 11501 &&
        Array.isArray(probe.precedingErrors) &&
        probe.precedingErrors.some(
          (preceding) =>
            Reflect.get(Object(preceding), "number") === number &&
            Reflect.get(Object(preceding), "message") === message,
        )
      );
    }
  }

  private async _executeBatch(
    session: MssqlQuerySession,
    sql: string,
    params?: unknown[],
    start = Date.now(),
    hardCap?: number,
    resultBudget: MssqlResultBudget = {
      remainingSets: MSSQL_MAX_RETAINED_RESULT_SETS,
      remainingColumns: MSSQL_MAX_RETAINED_RESULT_COLUMNS,
    },
    reportWrite = false,
    telemetry?: {
      onDispatch: () => void;
      onDmlComplete: () => void;
      onStatementComplete?: (
        metadata: MssqlStatementCompletionMetadata | undefined,
        event: MssqlCompletionEvent,
      ) => void;
      onStatementError?: (
        metadata: MssqlStatementCompletionMetadata,
        event: MssqlCompletionEvent,
      ) => void;
    },
  ): Promise<QueryResult> {
    const req = session.request();
    req.arrayRowMode = true;
    return session.execute(req, async (trackedReq) => {
      const finalSql = this.bindPositionalParameters(trackedReq, sql, params);
      const resultSets: QueryResultSet[] = [];
      let activeResultSet:
        | {
            columnsMeta: MssqlArrayColumnMeta[];
            output: QueryResultSet;
            completed: boolean;
          }
        | undefined;
      let retainedRowCount = 0;
      let receivedRecordset = false;
      let resultSetsTruncated = false;
      let streamError: Error | undefined;
      let completionTracked = false;
      let recordsetOpen = false;
      let pendingCount: Omit<MssqlCompletionCount, "command"> | undefined;
      const statementAffectedRows = new MssqlAffectedRows();
      let unclassifiedCountSeen = false;
      let omittedDmlCount = false;
      let dmlCounted = false;

      const onRecordset = (columnsMeta: MssqlArrayColumnMeta[]) => {
        if (activeResultSet) activeResultSet.completed = true;
        activeResultSet = undefined;
        receivedRecordset = true;
        if (!columnsMeta.length) return;
        recordsetOpen = true;
        if (
          resultBudget.remainingSets === 0 ||
          columnsMeta.length > resultBudget.remainingColumns
        ) {
          resultSetsTruncated = true;
          return;
        }
        resultBudget.remainingSets--;
        resultBudget.remainingColumns -= columnsMeta.length;
        const output = {
          id: `result-${resultSets.length + 1}`,
          columns: columnsMeta.map((column) =>
            column.name === "" ? " " : column.name,
          ),
          columnMeta: columnsMeta.map(mssqlQueryColumnMeta),
          rows: [] as Record<string, unknown>[],
          rowCount: 0,
          truncated: false,
        };
        activeResultSet = { columnsMeta, output, completed: false };
        resultSets.push(output);
      };
      const onRow = (row: unknown) => {
        const currentResultSet = activeResultSet;
        if (!currentResultSet) return;
        currentResultSet.output.rowCount++;
        if (hardCap !== undefined && retainedRowCount >= hardCap) {
          currentResultSet.output.truncated = true;
          return;
        }
        const values = mssqlArrayRow(row, currentResultSet.columnsMeta);
        currentResultSet.output.rows.push(
          Object.fromEntries(
            values.map((value, index) => [
              `__col_${index}`,
              this.formatQueryValue(value, currentResultSet.columnsMeta[index]),
            ]),
          ),
        );
        retainedRowCount++;
      };
      const onAffected = (count: number) => {
        unclassifiedCountSeen ||= count > 0;
        pendingCount = { count, closesRecordset: recordsetOpen };
        recordsetOpen = false;
        if (activeResultSet && !activeResultSet.completed) {
          activeResultSet.output.affectedRows = count;
          activeResultSet.completed = true;
        }
      };
      const onStatementComplete = (
        event: "done" | "doneInProc" | "doneProc",
        metadata?: MssqlStatementCompletionMetadata,
      ) => {
        if (activeResultSet) activeResultSet.completed = true;
        completionTracked = true;
        const pending = pendingCount;
        pendingCount = undefined;
        recordsetOpen = false;
        if (metadata?.sqlError !== true) {
          telemetry?.onStatementComplete?.(metadata, event);
        } else {
          telemetry?.onStatementError?.(metadata, event);
        }
        if (event === "done" && pending && isMssqlDmlCompletion(metadata)) {
          dmlCounted = true;
        }
        // SET NOCOUNT ON: the statement may have changed rows, not zero rows.
        omittedDmlCount ||=
          (reportWrite || event === "done") && omitsMssqlRowCount(metadata);
        if (metadata?.sqlError === false && isMssqlDmlCompletion(metadata)) {
          if (metadata.rowCount !== 0) telemetry?.onDmlComplete();
        }
        statementAffectedRows.complete(
          event,
          pending && metadata?.sqlError !== true
            ? {
                ...pending,
                command: isMssqlDmlCompletion(metadata)
                  ? "dml"
                  : isMssqlNonDmlCompletion(metadata)
                    ? "nonDml"
                    : "unknown",
              }
            : undefined,
        );
      };
      let triggerRollbackError: Error | undefined;
      const onError = (error: Error) => {
        streamError ??= error;
        if (
          (error as { number?: unknown }).number ===
          MSSQL_TRIGGER_ENDED_TRANSACTION
        ) {
          triggerRollbackError = error;
        }
        if (activeResultSet && !activeResultSet.completed) {
          activeResultSet.output.partial = true;
        }
      };
      const toFormattedError = (error: unknown): Error => {
        const lineNumber = (error as { lineNumber?: unknown } | null)
          ?.lineNumber;
        if (
          typeof lineNumber !== "number" ||
          lineNumber <= 0 ||
          !Number.isSafeInteger(lineNumber)
        ) {
          return error instanceof Error ? error : new Error(String(error));
        }
        return new Error(
          `${normalizeUnknownError(error, this.config).message} (SQL Server line ${lineNumber})`,
          { cause: error },
        );
      };
      const createResult = (error?: unknown): QueryResult => {
        const firstResultSet = resultSets[0];
        const counted = omittedDmlCount
          ? undefined
          : completionTracked
            ? statementAffectedRows.value
            : unclassifiedCountSeen
              ? undefined
              : 0;
        const scriptAffectedRows =
          reportWrite && counted === 0 && !dmlCounted ? undefined : counted;
        const rowCount = firstResultSet
          ? resultSets.reduce(
              (total, resultSet) => total + resultSet.rowCount,
              0,
            )
          : (scriptAffectedRows ?? 0);
        return {
          columns: firstResultSet?.columns ?? [],
          columnMeta: firstResultSet?.columnMeta ?? [],
          rows: firstResultSet?.rows ?? [],
          rowCount,
          affectedRows: scriptAffectedRows,
          ...(scriptAffectedRows === undefined
            ? { affectedRowsUnknown: true }
            : {}),
          ...(resultSets.length > 0 ? { resultSets } : {}),
          ...(resultSetsTruncated ? { resultSetsTruncated: true } : {}),
          ...(error !== undefined
            ? {
                error: normalizeUnknownError(error, this.config).message,
                ...(isServerReportedQueryError(error)
                  ? { serverReportedError: true }
                  : {}),
              }
            : {}),
          executionTimeMs: Date.now() - start,
        };
      };

      trackedReq.stream = true;
      trackedReq.on("recordset", onRecordset);
      trackedReq.on("row", onRow);
      trackedReq.on("rowsaffected", onAffected);
      trackedReq.on("error", onError);
      const stopTrackingCompletion = session.trackStatementCompletions(
        trackedReq,
        onStatementComplete,
      );
      try {
        let response: MssqlArrayResult | undefined;
        let executionError: unknown;
        try {
          telemetry?.onDispatch();
          response = (await (params?.length
            ? trackedReq.query(finalSql)
            : trackedReq.batch(finalSql))) as MssqlArrayResult;
          if (!completionTracked) {
            unclassifiedCountSeen ||=
              response.rowsAffected?.some((count) => count > 0) ?? false;
          }
          executionError = triggerRollbackError ?? streamError;
        } catch (error) {
          executionError = triggerRollbackError ?? error;
        }

        if (!receivedRecordset && response) {
          const bufferedRecordsets =
            Array.isArray(response.recordsets) && response.recordsets.length > 0
              ? response.recordsets
              : response.recordset
                ? [response.recordset]
                : [];
          for (const [index, recordset] of bufferedRecordsets.entries()) {
            const recordsetColumns = (
              recordset as unknown as { columns?: MssqlArrayColumnMeta[] }
            )?.columns;
            const columnsMeta =
              response.columns?.[index] ?? recordsetColumns ?? [];
            if (!columnsMeta.length) continue;
            onRecordset(columnsMeta);
            for (const row of (recordset ?? []) as unknown[][]) onRow(row);
          }
        }

        if (executionError !== undefined) {
          const triggerEnded =
            reportWrite && executionError === triggerRollbackError;
          if (
            resultSets.length === 0 &&
            !resultSetsTruncated &&
            !triggerEnded &&
            !(reportWrite && isServerReportedQueryError(executionError))
          )
            throw toFormattedError(executionError);
          if (activeResultSet && !activeResultSet.completed) {
            activeResultSet.output.partial = true;
          }
          return withReportedQueryError(
            {
              ...createResult(toFormattedError(executionError)),
              ...(triggerEnded ? { serverReportedError: true } : {}),
            },
            executionError,
          );
        }
        return createResult();
      } finally {
        stopTrackingCompletion();
        trackedReq.off("recordset", onRecordset);
        trackedReq.off("row", onRow);
        trackedReq.off("rowsaffected", onAffected);
        trackedReq.off("error", onError);
      }
    });
  }
  async getErdRelations(
    database: string,
    schema: string,
    tables: readonly string[],
  ) {
    const sys = `[${escapeMssqlId(database)}].sys`;
    const result = await this.requirePool()
      .request()
      .input("schema", mssql.NVarChar, schema)
      .input("tables", mssql.NVarChar(mssql.MAX), JSON.stringify(tables))
      .query<ErdRelationRow>(`WITH targets AS (
        SELECT o.object_id,o.name FROM ${sys}.objects o JOIN ${sys}.schemas s ON s.schema_id=o.schema_id
        WHERE s.name=@schema AND o.name IN (SELECT name FROM OPENJSON(@tables) WITH (name nvarchar(128) '$'))
      )
      SELECT name AS tbl,'T' AS kind,NULL AS key_name,NULL AS col,NULL AS ref_schema,
             NULL AS ref_table,NULL AS ref_col,0 AS pos FROM targets
      UNION ALL
      SELECT t.name,'I',i.name,c.name,NULL,NULL,NULL,ic.key_ordinal
      FROM targets t JOIN ${sys}.indexes i ON i.object_id=t.object_id
      JOIN ${sys}.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id
      JOIN ${sys}.columns c ON c.object_id=t.object_id AND c.column_id=ic.column_id
      WHERE (i.is_unique=1 OR i.is_primary_key=1) AND i.has_filter=0
        AND i.is_disabled=0 AND i.is_hypothetical=0
        AND (ic.key_ordinal>0 OR i.type IN (3,4,5,6))
      UNION ALL
      SELECT t.name,'F',f.name,c.name,s.name,r.name,b.name,k.constraint_column_id
      FROM targets t JOIN ${sys}.foreign_key_columns k ON k.parent_object_id=t.object_id
      JOIN ${sys}.foreign_keys f ON f.object_id=k.constraint_object_id
      JOIN ${sys}.columns c ON c.object_id=t.object_id AND c.column_id=k.parent_column_id
      JOIN ${sys}.objects r ON r.object_id=k.referenced_object_id
      JOIN ${sys}.schemas s ON s.schema_id=r.schema_id
      JOIN ${sys}.columns b ON b.object_id=r.object_id AND b.column_id=k.referenced_column_id
      ORDER BY tbl,kind,key_name,pos`);
    return groupErdRelations(result.recordset);
  }
  async getIndexes(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").IndexMeta[]> {
    const request = this.tableRequest(schema, table);
    const res =
      await request.query<IndexRow>(`SELECT i.name AS idx_name, c.name AS col_name,
                i.is_unique AS is_unique, i.is_primary_key AS is_pk,
                i.is_unique_constraint AS is_uq,
                i.has_filter AS has_filter,
                i.is_disabled | i.is_hypothetical AS unenforced,
                i.type AS index_type, i.type_desc AS type_desc
         FROM [${escapeMssqlId(database)}].sys.indexes i
         JOIN [${escapeMssqlId(database)}].sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
         JOIN [${escapeMssqlId(database)}].sys.columns c ON c.object_id = i.object_id AND c.column_id = ic.column_id
         JOIN [${escapeMssqlId(database)}].sys.objects o ON o.object_id = i.object_id
         JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = o.schema_id
         WHERE s.name = @schema AND o.name = @table
           AND (ic.key_ordinal > 0 OR i.type IN (3, 4, 5, 6))
         ORDER BY i.name, ic.key_ordinal, ic.index_column_id`);
    const map = new Map<string, import("./types").IndexMeta>();
    for (const row of res.recordset) {
      if (!map.has(row.idx_name)) {
        const unique = isSetFlag(row.is_unique);
        const primary = isSetFlag(row.is_pk);
        const kind =
          row.index_type !== undefined &&
          ![0, 1, 2].includes(Number(row.index_type)) &&
          row.type_desc
            ? row.type_desc
            : undefined;
        map.set(row.idx_name, {
          name: row.idx_name,
          columns: [],
          unique,
          primary,
          ...(isSetFlag(row.has_filter) ? { partial: true } : {}),
          ...(isSetFlag(row.unenforced) ? { unenforced: true } : {}),
          ...(kind ? { kind } : {}),
          ...(unique && !primary
            ? { uniqueConstraint: isSetFlag(row.is_uq) }
            : {}),
        });
      }
      const entry = map.get(row.idx_name);
      if (entry) {
        entry.columns.push(row.col_name);
      }
    }
    return [...map.values()];
  }
  override async getIndexDDL(
    database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    return this.indexDdl(
      database,
      schema,
      table,
      indexName,
      this.qualifiedTableName(database, schema, table),
    );
  }
  private async indexDdl(
    database: string,
    schema: string,
    table: string,
    indexName: string,
    qualifiedTableName: string,
  ): Promise<string> {
    const res = await this.tableRequest(schema, table)
      .input("index", mssql.NVarChar, indexName)
      .query<IndexDdlRow>(`SELECT i.type AS index_type, i.type_desc, i.is_unique,
                i.is_primary_key, i.is_unique_constraint, i.ignore_dup_key,
                i.filter_definition, c.name AS column_name,
                ic.is_descending_key, ic.is_included_column,
                xi.xml_index_type, xi.secondary_type_desc,
                pxi.name AS using_xml_index
         FROM [${escapeMssqlId(database)}].sys.indexes i
         JOIN [${escapeMssqlId(database)}].sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
         JOIN [${escapeMssqlId(database)}].sys.columns c ON c.object_id = i.object_id AND c.column_id = ic.column_id
         JOIN [${escapeMssqlId(database)}].sys.objects o ON o.object_id = i.object_id
         JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = o.schema_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.xml_indexes xi ON xi.object_id = i.object_id AND xi.index_id = i.index_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.indexes pxi ON pxi.object_id = xi.object_id AND pxi.index_id = xi.using_xml_index_id
         WHERE s.name = @schema AND o.name = @table AND i.name = @index
           AND (ic.key_ordinal > 0 OR ic.is_included_column = 1 OR i.type IN (3, 4, 5, 6))
         ORDER BY CASE WHEN ic.key_ordinal > 0 THEN 0 ELSE 1 END,
                  ic.key_ordinal, ic.index_column_id`);
    const rows = res.recordset;
    const [first] = rows;
    if (!first) {
      throw new Error(`Index "${indexName}" not found`);
    }
    const indexType = Number(first.index_type);
    const quotedName = this.quoteIdentifier(indexName);
    const xmlIndexType =
      first.xml_index_type == null ? undefined : Number(first.xml_index_type);
    if (indexType === 3 && (xmlIndexType === 0 || xmlIndexType === 1)) {
      const column = this.quoteIdentifier(first.column_name);
      if (xmlIndexType === 0) {
        return `CREATE PRIMARY XML INDEX ${quotedName} ON ${qualifiedTableName} (${column});`;
      }
      const secondary = String(first.secondary_type_desc ?? "").toUpperCase();
      if (first.using_xml_index && /^(PATH|VALUE|PROPERTY)$/.test(secondary)) {
        return `CREATE XML INDEX ${quotedName} ON ${qualifiedTableName} (${column}) USING XML INDEX ${this.quoteIdentifier(first.using_xml_index)} FOR ${secondary};`;
      }
    }
    if (![1, 2, 5, 6].includes(indexType)) {
      throw new Error(
        `RapiDB does not generate the definition of the ${first.type_desc ?? `type ${indexType}`} index "${indexName}".`,
      );
    }
    const clustering =
      indexType === 1 || indexType === 5 ? "CLUSTERED" : "NONCLUSTERED";
    const filter = first.filter_definition
      ? ` WHERE ${first.filter_definition}`
      : "";
    if (indexType === 5 || indexType === 6) {
      const columns =
        indexType === 6
          ? ` (${rows.map((row) => this.quoteIdentifier(row.column_name)).join(", ")})`
          : "";
      return `CREATE ${clustering} COLUMNSTORE INDEX ${quotedName} ON ${qualifiedTableName}${columns}${filter};`;
    }
    const keys = rows
      .filter((row) => !isSetFlag(row.is_included_column))
      .map(
        (row) =>
          `${this.quoteIdentifier(row.column_name)}${isSetFlag(row.is_descending_key) ? " DESC" : ""}`,
      );
    const included = rows
      .filter((row) => isSetFlag(row.is_included_column))
      .map((row) => this.quoteIdentifier(row.column_name));
    const options = isSetFlag(first.ignore_dup_key)
      ? " WITH (IGNORE_DUP_KEY = ON)"
      : "";
    if (
      isSetFlag(first.is_primary_key) ||
      isSetFlag(first.is_unique_constraint)
    ) {
      const constraint = isSetFlag(first.is_primary_key)
        ? "PRIMARY KEY"
        : "UNIQUE";
      return `ALTER TABLE ${qualifiedTableName} ADD CONSTRAINT ${quotedName} ${constraint} ${clustering} (${keys.join(", ")})${options};`;
    }
    const unique = isSetFlag(first.is_unique) ? "UNIQUE " : "";
    const include =
      included.length > 0 ? ` INCLUDE (${included.join(", ")})` : "";
    return `CREATE ${unique}${clustering} INDEX ${quotedName} ON ${qualifiedTableName} (${keys.join(", ")})${include}${filter}${options};`;
  }
  private async queryForeignKeyRows(
    database: string,
    schema: string,
    table: string,
    constraintName?: string,
  ): Promise<ForeignKeyRow[]> {
    const request = this.tableRequest(schema, table);
    if (constraintName !== undefined) {
      request.input("constraint", mssql.NVarChar, constraintName);
    }
    const res =
      await request.query<ForeignKeyRow>(`SELECT fk.name AS constraint_name,
                pc.name AS column_name,
                rs.name AS ref_schema,
                ro.name AS ref_table,
                rc.name AS ref_column,
                fk.is_disabled,
                fk.is_not_trusted,
                fk.is_not_for_replication,
                fk.delete_referential_action_desc AS delete_action,
                fk.update_referential_action_desc AS update_action
         FROM [${escapeMssqlId(database)}].sys.foreign_keys fk
         JOIN [${escapeMssqlId(database)}].sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id
         JOIN [${escapeMssqlId(database)}].sys.columns pc ON pc.object_id = fkc.parent_object_id AND pc.column_id = fkc.parent_column_id
         JOIN [${escapeMssqlId(database)}].sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id
         JOIN [${escapeMssqlId(database)}].sys.objects ro ON ro.object_id = fkc.referenced_object_id
         JOIN [${escapeMssqlId(database)}].sys.schemas rs ON rs.schema_id = ro.schema_id
         JOIN [${escapeMssqlId(database)}].sys.objects po ON po.object_id = fkc.parent_object_id
         JOIN [${escapeMssqlId(database)}].sys.schemas ps ON ps.schema_id = po.schema_id
         WHERE ps.name = @schema AND po.name = @table${constraintName !== undefined ? " AND fk.name = @constraint" : ""}
         ORDER BY fk.name, fkc.constraint_column_id`);
    return res.recordset;
  }
  async getForeignKeys(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").ForeignKeyMeta[]> {
    const rows = await this.queryForeignKeyRows(database, schema, table);
    return rows.map((row) => ({
      constraintName: row.constraint_name,
      column: row.column_name,
      referencedSchema: row.ref_schema,
      referencedTable: row.ref_table,
      referencedColumn: row.ref_column,
    }));
  }
  override async getConstraintDDL(
    database: string,
    schema: string,
    table: string,
    constraintName: string,
    constraintKind?: import("./types").TableConstraintMeta["kind"],
  ): Promise<string> {
    const kind =
      constraintKind ??
      (await this.getConstraints(database, schema, table).then(
        (constraints) =>
          constraints.find((entry) => entry.name === constraintName)?.kind,
        () => "foreign_key" as const,
      ));
    if (kind === "primary_key" || kind === "unique") {
      return this.getIndexDDL(database, schema, table, constraintName);
    }
    const foreignKeyRows =
      kind === "foreign_key"
        ? await this.queryForeignKeyRows(
            database,
            schema,
            table,
            constraintName,
          )
        : [];
    const qualifiedName = this.qualifiedTableName(database, schema, table);
    if (foreignKeyRows.length > 0) {
      return this.renderForeignKey(qualifiedName, foreignKeyRows, database);
    }
    if (kind === "check") {
      const [check] = await this.queryCheckConstraintRows(
        database,
        schema,
        table,
        constraintName,
      );
      if (check?.definition) {
        return this.renderCheckConstraint(
          qualifiedName,
          check,
          check.definition,
        );
      }
    }
    return super.getConstraintDDL(
      database,
      schema,
      table,
      constraintName,
      constraintKind,
    );
  }
  private renderConstraint(
    qualifiedName: string,
    row: ConstraintStateRow,
    definition: string,
  ): string {
    const name = this.quoteIdentifier(row.constraint_name);
    const disabled = isSetFlag(row.is_disabled);
    const trust =
      disabled || isSetFlag(row.is_not_trusted) ? " WITH NOCHECK" : "";
    const add = `ALTER TABLE ${qualifiedName}${trust} ADD CONSTRAINT ${name} ${definition};`;
    return disabled
      ? `${add}\nALTER TABLE ${qualifiedName} NOCHECK CONSTRAINT ${name};`
      : add;
  }

  private renderForeignKey(
    qualifiedName: string,
    rows: ForeignKeyRow[],
    database = "",
  ): string {
    const [foreignKey] = rows;
    const action = (clause: string, value: string | null | undefined) =>
      value && value !== "NO_ACTION"
        ? ` ON ${clause} ${value.replace("_", " ")}`
        : "";
    const columns = rows.map((row) => this.quoteIdentifier(row.column_name));
    const referencedColumns = rows.map((row) =>
      this.quoteIdentifier(row.ref_column),
    );
    const reference = this.qualifiedReferencedTableName(
      database,
      foreignKey.ref_schema,
      foreignKey.ref_table,
    );
    return this.renderConstraint(
      qualifiedName,
      foreignKey,
      `FOREIGN KEY (${columns.join(", ")}) REFERENCES ${reference} (${referencedColumns.join(", ")})${action("DELETE", foreignKey.delete_action)}${action("UPDATE", foreignKey.update_action)}${isSetFlag(foreignKey.is_not_for_replication) ? " NOT FOR REPLICATION" : ""}`,
    );
  }

  private renderCheckConstraint(
    qualifiedName: string,
    check: CheckConstraintRow,
    definition: string,
  ): string {
    const replication = isSetFlag(check.is_not_for_replication)
      ? " NOT FOR REPLICATION"
      : "";
    return this.renderConstraint(
      qualifiedName,
      check,
      `CHECK${replication} ${definition}`,
    );
  }

  private async queryCheckConstraintRows(
    database: string,
    schema: string,
    table: string,
    constraintName?: string,
  ): Promise<CheckConstraintRow[]> {
    const request = this.tableRequest(schema, table);
    if (constraintName !== undefined)
      request.input("constraint", mssql.NVarChar, constraintName);
    const res =
      await request.query<CheckConstraintRow>(`SELECT cc.name AS constraint_name,
               cc.definition,
               cc.is_disabled,
               cc.is_not_trusted,
               cc.is_not_for_replication
        FROM [${escapeMssqlId(database)}].sys.check_constraints cc
        JOIN [${escapeMssqlId(database)}].sys.objects o ON o.object_id = cc.parent_object_id
        JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = o.schema_id
         WHERE s.name = @schema AND o.name = @table${constraintName !== undefined ? " AND cc.name = @constraint" : ""}
         ORDER BY cc.name`);
    return res.recordset;
  }

  async getConstraints(
    database: string,
    schema: string,
    table: string,
    inputs?: import("./types").ConstraintInputs,
  ): Promise<import("./types").TableConstraintMeta[]> {
    const constraints = await super.getConstraints(
      database,
      schema,
      table,
      inputs,
    );
    const checks = await this.queryCheckConstraintRows(database, schema, table);
    constraints.push(
      ...checks.map((row) => ({
        name: row.constraint_name,
        kind: "check" as const,
        columns: [],
        checkExpression: row.definition ?? undefined,
        source: "catalog" as const,
      })),
    );
    return constraints;
  }
  async getTriggers(
    database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").TriggerMeta[] | null> {
    const res = await this.tableRequest(schema, table).query<{
      trigger_name: string;
      is_disabled: boolean | number | null;
      is_instead_of_trigger: boolean | number | null;
      is_insert: boolean | number | null;
      is_update: boolean | number | null;
      is_delete: boolean | number | null;
      definition: string | null;
    }>(`SELECT tr.name AS trigger_name,
               tr.is_disabled,
               tr.is_instead_of_trigger,
               CASE WHEN EXISTS (SELECT 1 FROM [${escapeMssqlId(database)}].sys.trigger_events te
                 WHERE te.object_id = tr.object_id AND te.type_desc = 'INSERT') THEN 1 ELSE 0 END AS is_insert,
               CASE WHEN EXISTS (SELECT 1 FROM [${escapeMssqlId(database)}].sys.trigger_events te
                 WHERE te.object_id = tr.object_id AND te.type_desc = 'UPDATE') THEN 1 ELSE 0 END AS is_update,
               CASE WHEN EXISTS (SELECT 1 FROM [${escapeMssqlId(database)}].sys.trigger_events te
                 WHERE te.object_id = tr.object_id AND te.type_desc = 'DELETE') THEN 1 ELSE 0 END AS is_delete,
               sm.definition AS definition
        FROM [${escapeMssqlId(database)}].sys.triggers tr
        JOIN [${escapeMssqlId(database)}].sys.tables tbl ON tbl.object_id = tr.parent_id
        JOIN [${escapeMssqlId(database)}].sys.schemas sch ON sch.schema_id = tbl.schema_id
        LEFT JOIN [${escapeMssqlId(database)}].sys.sql_modules sm ON sm.object_id = tr.object_id
        WHERE sch.name = @schema AND tbl.name = @table
        ORDER BY tr.name`);
    return res.recordset.map((row) => {
      const events: import("./types").TriggerMeta["events"] = [];
      if (isSetFlag(row.is_insert)) {
        events.push("insert");
      }
      if (isSetFlag(row.is_update)) {
        events.push("update");
      }
      if (isSetFlag(row.is_delete)) {
        events.push("delete");
      }
      if (events.length === 0) {
        events.push("unknown");
      }
      return {
        name: row.trigger_name,
        timing: isSetFlag(row.is_instead_of_trigger) ? "instead_of" : "after",
        events,
        orientation: "statement",
        enabled: !isSetFlag(row.is_disabled),
        definition: row.definition ?? undefined,
      };
    });
  }
  override async getTriggerDDL(
    database: string,
    schema: string,
    table: string,
    triggerName: string,
  ): Promise<string> {
    const res = await this.tableRequest(schema, table)
      .input("triggerName", mssql.NVarChar, triggerName)
      .query<{ definition: string | null }>(
        `SELECT sm.definition AS definition
       FROM [${escapeMssqlId(database)}].sys.triggers tr
       JOIN [${escapeMssqlId(database)}].sys.tables tbl ON tbl.object_id = tr.parent_id
       JOIN [${escapeMssqlId(database)}].sys.schemas sch ON sch.schema_id = tbl.schema_id
       LEFT JOIN [${escapeMssqlId(database)}].sys.sql_modules sm ON sm.object_id = tr.object_id
       WHERE sch.name = @schema
         AND tbl.name = @table
         AND tr.name = @triggerName`,
      );
    const definition = res.recordset[0]?.definition?.trim();
    if (!definition) {
      throw new Error(`Trigger "${triggerName}" not found`);
    }
    return definition.endsWith(";") ? definition : `${definition};`;
  }
  async getCreateTableDDL(
    database: string,
    schema: string,
    table: string,
  ): Promise<string> {
    const request = this.tableRequest(schema, table);
    const objectTypeRes = await request.query<ObjectTypeRow>(`SELECT TABLE_TYPE
         FROM [${escapeMssqlId(database)}].INFORMATION_SCHEMA.TABLES
         WHERE TABLE_SCHEMA = @schema AND TABLE_NAME = @table`);
    if (objectTypeRes.recordset[0]?.TABLE_TYPE === "VIEW") {
      const viewDef = await this.requirePool()
        .request()
        .input(
          "objectName",
          mssql.NVarChar,
          this.qualifiedTableName(database, schema, table),
        )
        .query<RoutineDefinitionRow>(
          `SELECT sm.definition AS def FROM [${escapeMssqlId(database)}].sys.sql_modules sm WHERE sm.object_id = OBJECT_ID(@objectName)`,
        );
      return (
        viewDef.recordset[0]?.def ??
        `-- DDL not available for "${schema}"."${table}"`
      );
    }
    const cols = await this.requirePool()
      .request()
      .input("database", mssql.NVarChar, database)
      .input("schema", mssql.NVarChar, schema)
      .input("table", mssql.NVarChar, table)
      .query<DdlColumnRow>(`SELECT
           c.name                              AS COLUMN_NAME,
           t.name                              AS DATA_TYPE,
           CASE WHEN t.is_user_defined = 1 THEN ts.name END AS USER_TYPE_SCHEMA,
           c.is_sparse,
           c.is_column_set,
           c.xml_collection_id,
           xss.name                            AS XML_COLLECTION_SCHEMA,
           xsc.name                            AS XML_COLLECTION_NAME,
           c.is_xml_document,
           c.is_rowguidcol,
           c.max_length,
           c.precision,
           c.scale,
           c.is_nullable                       AS IS_NULLABLE,
           c.is_identity,
           c.is_computed,
           cc.definition                       AS COMPUTED_DEFINITION,
           cc.is_persisted,
           dc.definition                       AS COLUMN_DEFAULT,
           dc.name                             AS DEFAULT_NAME,
           dc.is_system_named                  AS DEFAULT_IS_SYSTEM_NAMED,
           CASE WHEN c.collation_name <> CONVERT(sysname, DATABASEPROPERTYEX(@database, 'Collation'))
                THEN c.collation_name END      AS COLLATION_NAME,
           CONVERT(nvarchar(128), idc.seed_value)      AS IDENTITY_SEED,
           CONVERT(nvarchar(128), idc.increment_value) AS IDENTITY_INCREMENT,
           CASE WHEN pk.column_id IS NOT NULL THEN 1 ELSE 0 END AS IS_PK,
           pk.key_ordinal                      AS PK_ORDINAL,
           pk.is_descending_key                AS PK_DESCENDING
         FROM [${escapeMssqlId(database)}].sys.columns c
         JOIN [${escapeMssqlId(database)}].sys.types    t ON t.user_type_id = c.user_type_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.schemas ts ON ts.schema_id = t.schema_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.xml_schema_collections xsc
           ON xsc.xml_collection_id = NULLIF(c.xml_collection_id, 0)
         LEFT JOIN [${escapeMssqlId(database)}].sys.schemas xss ON xss.schema_id = xsc.schema_id
         JOIN [${escapeMssqlId(database)}].sys.objects  o ON o.object_id = c.object_id
         JOIN [${escapeMssqlId(database)}].sys.schemas  s ON s.schema_id  = o.schema_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.computed_columns cc
           ON cc.object_id = c.object_id AND cc.column_id = c.column_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.default_constraints dc
           ON dc.object_id = c.default_object_id
         LEFT JOIN [${escapeMssqlId(database)}].sys.identity_columns idc
           ON idc.object_id = c.object_id AND idc.column_id = c.column_id
         LEFT JOIN (
           SELECT ic.object_id, ic.column_id, ic.key_ordinal, ic.is_descending_key
           FROM [${escapeMssqlId(database)}].sys.index_columns ic
           JOIN [${escapeMssqlId(database)}].sys.indexes       i
             ON i.object_id = ic.object_id AND i.index_id = ic.index_id
           WHERE i.is_primary_key = 1
         ) pk ON pk.object_id = c.object_id AND pk.column_id = c.column_id
         WHERE s.name = @schema AND o.name = @table
         ORDER BY c.column_id`);
    const pkCols = cols.recordset
      .filter((row) => row.IS_PK === 1)
      .sort(
        (left, right) =>
          (left.PK_ORDINAL ?? Number.MAX_SAFE_INTEGER) -
          (right.PK_ORDINAL ?? Number.MAX_SAFE_INTEGER),
      )
      .map(
        (row) =>
          `${this.quoteIdentifier(row.COLUMN_NAME)}${isSetFlag(row.PK_DESCENDING) ? " DESC" : ""}`,
      );
    const qualifiedName = this.qualifiedTableName("", schema, table);
    const indexes = await this.getIndexes(database, schema, table);
    const primary = indexes.find((index) => index.primary);
    const colDefs = cols.recordset.map((row) => {
      if (isSetFlag(row.is_computed) && row.COMPUTED_DEFINITION) {
        // SQL Server allows NOT NULL only on a persisted computed column.
        const persisted = isSetFlag(row.is_persisted)
          ? ` PERSISTED${isSetFlag(row.IS_NULLABLE) ? "" : " NOT NULL"}`
          : "";
        return `  ${this.quoteIdentifier(row.COLUMN_NAME)} AS (${row.COMPUTED_DEFINITION})${persisted}`;
      }
      if (isSetFlag(row.is_column_set)) {
        return `  ${this.quoteIdentifier(row.COLUMN_NAME)} xml COLUMN_SET FOR ALL_SPARSE_COLUMNS`;
      }
      const typ = row.USER_TYPE_SCHEMA
        ? `${this.quoteIdentifier(row.USER_TYPE_SCHEMA)}.${this.quoteIdentifier(row.DATA_TYPE)}`
        : row.XML_COLLECTION_SCHEMA && row.XML_COLLECTION_NAME
          ? `xml(${isSetFlag(row.is_xml_document) ? "DOCUMENT" : "CONTENT"} ${this.quoteIdentifier(row.XML_COLLECTION_SCHEMA)}.${this.quoteIdentifier(row.XML_COLLECTION_NAME)})`
          : Number(row.xml_collection_id ?? 0) > 0
            ? "xml /* its XML schema collection is not visible to this login */"
            : mssqlFullType(
                row.DATA_TYPE,
                row.max_length,
                row.precision,
                row.scale,
              );
      // SQL Server allows no COLLATE on a user-defined type.
      const collation =
        !row.USER_TYPE_SCHEMA &&
        row.COLLATION_NAME &&
        /^\w+$/.test(row.COLLATION_NAME)
          ? ` COLLATE ${row.COLLATION_NAME}`
          : "";
      const sparse = isSetFlag(row.is_sparse) ? " SPARSE" : "";
      const rowGuid = isSetFlag(row.is_rowguidcol) ? " ROWGUIDCOL" : "";
      // Without NULL these types can make the column NOT NULL.
      const nullable = !isSetFlag(row.IS_NULLABLE)
        ? " NOT NULL"
        : row.USER_TYPE_SCHEMA || /^(sysname|timestamp)$/.test(row.DATA_TYPE)
          ? " NULL"
          : "";
      const identity = isSetFlag(row.is_identity)
        ? ` IDENTITY(${row.IDENTITY_SEED ?? 1},${row.IDENTITY_INCREMENT ?? 1})`
        : "";
      const defaultName =
        row.DEFAULT_NAME && !isSetFlag(row.DEFAULT_IS_SYSTEM_NAMED)
          ? ` CONSTRAINT ${this.quoteIdentifier(row.DEFAULT_NAME)}`
          : "";
      const def = row.COLUMN_DEFAULT
        ? `${defaultName} DEFAULT ${row.COLUMN_DEFAULT}`
        : "";
      const pk =
        !primary && pkCols.length === 1 && row.IS_PK === 1
          ? " PRIMARY KEY"
          : "";
      return `  ${this.quoteIdentifier(row.COLUMN_NAME)} ${typ}${collation}${sparse}${identity}${rowGuid}${nullable}${def}${pk}`;
    });
    if (primary && pkCols.length > 0) {
      const primaryDdl = await this.indexDdl(
        database,
        schema,
        table,
        primary.name,
        qualifiedName,
      ).catch(() => undefined);
      const clustering = /\bNONCLUSTERED\b/.test(primaryDdl ?? "")
        ? " NONCLUSTERED"
        : /\bCLUSTERED\b/.test(primaryDdl ?? "")
          ? " CLUSTERED"
          : "";
      colDefs.push(
        `  CONSTRAINT ${this.quoteIdentifier(primary.name)} PRIMARY KEY${clustering} (${pkCols.join(", ")})`,
      );
    } else if (pkCols.length > 1) {
      colDefs.push(`  PRIMARY KEY (${pkCols.join(", ")})`);
    }
    const commentName = (name: string) =>
      this.quoteIdentifier(name).replace(
        /[\n\r\u0085\u2028\u2029]/g,
        (character) =>
          `\\u${character.charCodeAt(0).toString(16).toUpperCase().padStart(4, "0")}`,
      );
    const indexDdl: string[] = [];
    const usingOthers: string[] = [];
    for (const index of indexes) {
      if (index.primary) continue;
      const ddl = await this.indexDdl(
        database,
        schema,
        table,
        index.name,
        qualifiedName,
      ).catch(() => undefined);
      if (ddl === undefined) {
        indexDdl.push(
          `-- Index ${commentName(index.name)}${index.kind ? ` (${index.kind})` : ""} is not included: RapiDB could not generate its definition.`,
        );
      } else if (ddl.startsWith("CREATE XML INDEX ")) {
        usingOthers.push(ddl);
      } else {
        indexDdl.push(ddl);
      }
    }
    const constraintDdl: string[] = [];
    try {
      const [foreignKeys, checks] = await Promise.all([
        this.queryForeignKeyRows(database, schema, table),
        this.queryCheckConstraintRows(database, schema, table),
      ]);
      const keysByName = new Map<string, ForeignKeyRow[]>();
      for (const row of foreignKeys) {
        const rows = keysByName.get(row.constraint_name);
        if (rows) rows.push(row);
        else keysByName.set(row.constraint_name, [row]);
      }
      for (const rows of keysByName.values()) {
        constraintDdl.push(this.renderForeignKey(qualifiedName, rows));
      }
      for (const check of checks) {
        constraintDdl.push(
          check.definition
            ? this.renderCheckConstraint(qualifiedName, check, check.definition)
            : `-- Constraint ${commentName(check.constraint_name)} is not included: RapiDB could not generate its definition.`,
        );
      }
    } catch {
      constraintDdl.push(
        "-- Foreign keys and CHECK constraints are not included: RapiDB could not read them.",
      );
    }
    return [
      `CREATE TABLE ${qualifiedName} (\n${colDefs.join(",\n")}\n);`,
      ...indexDdl,
      ...usingOthers,
      ...constraintDdl,
    ].join("\n");
  }
  async getObjectDefinition(
    database: string,
    schema: string,
    name: string,
    kind: DdlOnlyDbObjectKind,
  ): Promise<string | null> {
    return kind === "sequence"
      ? this.getSequenceDefinition(database, schema, name)
      : this.getTypeDefinition(database, schema, name);
  }
  async getRoutineDefinition(
    database: string,
    schema: string,
    name: string,
    _kind: "function" | "procedure",
    _routineIdentity?: string,
  ): Promise<string> {
    const res = await this.requirePool()
      .request()
      .input(
        "objectName",
        mssql.NVarChar,
        this.qualifiedTableName(database, schema, name),
      )
      .query<RoutineDefinitionRow>(
        `SELECT sm.definition AS def FROM [${escapeMssqlId(database)}].sys.sql_modules sm WHERE sm.object_id = OBJECT_ID(@objectName)`,
      );
    const def = res.recordset[0]?.def ?? null;
    return def ?? `-- Definition not available for [${schema}].[${name}]`;
  }

  private async getSequenceDefinition(
    database: string,
    schema: string,
    name: string,
  ): Promise<string | null> {
    const res = await this.requirePool()
      .request()
      .input("schema", mssql.NVarChar, schema)
      .input("name", mssql.NVarChar, name)
      .query<{
        start_value: string | number;
        increment: string | number;
        minimum_value: string | number;
        maximum_value: string | number;
        is_cycling: boolean | number;
        is_cached: boolean | number;
        cache_size: string | number | null;
        type_name?: string | null;
        precision?: number | null;
        scale?: number | null;
      }>(`SELECT CONVERT(nvarchar(100), seq.start_value) AS start_value,
                 CONVERT(nvarchar(100), seq.increment) AS increment,
                 CONVERT(nvarchar(100), seq.minimum_value) AS minimum_value,
                 CONVERT(nvarchar(100), seq.maximum_value) AS maximum_value,
                 seq.is_cycling,
                 seq.is_cached,
                 seq.cache_size,
                 TYPE_NAME(seq.system_type_id) AS type_name,
                 seq.precision,
                 seq.scale
          FROM [${escapeMssqlId(database)}].sys.sequences seq
          JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = seq.schema_id
          WHERE s.name = @schema
            AND seq.name = @name`);
    const row = res.recordset[0];
    if (!row) {
      return null;
    }

    const typeName = row.type_name?.toLowerCase();
    const clauses = [
      `CREATE SEQUENCE ${this.qualifiedTableName("", schema, name)}`,
      ...(typeName
        ? [
            typeName === "decimal" || typeName === "numeric"
              ? `AS ${typeName}(${row.precision ?? 18},${row.scale ?? 0})`
              : `AS ${typeName}`,
          ]
        : []),
      `START WITH ${row.start_value}`,
      `INCREMENT BY ${row.increment}`,
      `MINVALUE ${row.minimum_value}`,
      `MAXVALUE ${row.maximum_value}`,
      isSetFlag(row.is_cycling) ? "CYCLE" : "NO CYCLE",
      isSetFlag(row.is_cached)
        ? row.cache_size === null
          ? "CACHE"
          : `CACHE ${row.cache_size}`
        : "NO CACHE",
    ];
    return `${clauses.join(" ")};`;
  }

  private async getTypeDefinition(
    database: string,
    schema: string,
    name: string,
  ): Promise<string | null> {
    const pool = this.requirePool();
    const versionResult = await pool
      .request()
      .query<MssqlServerVersionRow>(
        `SELECT CONVERT(int, PARSENAME(CONVERT(varchar(128), SERVERPROPERTY('ProductVersion')), 4)) AS major_version`,
      );
    const rawMajorVersion = versionResult.recordset[0]?.major_version;
    const majorVersion =
      rawMajorVersion === null || rawMajorVersion === undefined
        ? Number.NaN
        : Number(rawMajorVersion);
    const hasMemoryOptimizedCatalog =
      Number.isFinite(majorVersion) && majorVersion >= 12;
    const memoryOptimizedColumn = hasMemoryOptimizedCatalog
      ? "tt.is_memory_optimized"
      : "CONVERT(bit, 0)";

    const res = await pool
      .request()
      .input("schema", mssql.NVarChar, schema)
      .input("name", mssql.NVarChar, name)
      .query<MssqlUserTypeRow>(`SELECT t.is_table_type,
                 tt.type_table_object_id,
                 ${memoryOptimizedColumn} AS is_memory_optimized,
                 bt.name AS base_type,
                 t.max_length,
                 t.precision,
                 t.scale,
                 t.is_nullable
          FROM [${escapeMssqlId(database)}].sys.types t
          JOIN [${escapeMssqlId(database)}].sys.schemas s ON s.schema_id = t.schema_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.table_types tt ON tt.user_type_id = t.user_type_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.types bt ON bt.user_type_id = t.system_type_id AND bt.user_type_id = bt.system_type_id
          WHERE s.name = @schema
            AND t.name = @name
            AND t.is_user_defined = 1`);
    const row = res.recordset[0];
    if (!row) {
      return null;
    }

    if (isSetFlag(row.is_table_type)) {
      if (row.type_table_object_id === null || !Number.isFinite(majorVersion)) {
        return null;
      }
      return this.getTableTypeDefinition(
        database,
        schema,
        name,
        row.type_table_object_id,
        isSetFlag(row.is_memory_optimized),
        hasMemoryOptimizedCatalog,
      );
    }

    if (!row.base_type) {
      return null;
    }

    const baseType = mssqlFullType(
      row.base_type,
      row.max_length,
      row.precision,
      row.scale,
    );
    const nullability = isSetFlag(row.is_nullable) ? "NULL" : "NOT NULL";
    return `CREATE TYPE ${this.qualifiedTableName("", schema, name)} FROM ${baseType} ${nullability};`;
  }
  private async getTableTypeDefinition(
    database: string,
    schema: string,
    name: string,
    typeTableObjectId: number,
    isMemoryOptimized: boolean,
    hasMemoryOptimizedCatalog: boolean,
  ): Promise<string | null> {
    const pool = this.requirePool();
    const columns = await pool
      .request()
      .input("objectId", mssql.Int, typeTableObjectId)
      .query<MssqlTableTypeColumnRow>(`SELECT c.name AS column_name,
                 ut.name AS data_type,
                 c.max_length,
                 c.precision,
                 c.scale,
                 c.is_nullable,
                 ut.is_user_defined,
                 us.name AS type_schema,
                 c.is_computed,
                 cc.definition AS computed_definition,
                 cc.is_persisted,
                 CASE WHEN ic.column_id IS NULL THEN 0 ELSE 1 END AS is_identity,
                 CONVERT(nvarchar(128), ic.seed_value) AS identity_seed,
                 CONVERT(nvarchar(128), ic.increment_value) AS identity_increment,
                 c.is_rowguidcol,
                 c.collation_name,
                 xml_schema.name AS xml_collection_name,
                 xml_schema_schema.name AS xml_collection_schema,
                 c.xml_collection_id,
                 c.is_xml_document,
                 c.default_object_id,
                 dc.definition AS column_default
          FROM [${escapeMssqlId(database)}].sys.columns c
          JOIN [${escapeMssqlId(database)}].sys.types ut ON ut.user_type_id = c.user_type_id
          JOIN [${escapeMssqlId(database)}].sys.schemas us ON us.schema_id = ut.schema_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.computed_columns cc
            ON cc.object_id = c.object_id AND cc.column_id = c.column_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.identity_columns ic
            ON ic.object_id = c.object_id AND ic.column_id = c.column_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.default_constraints dc
            ON dc.object_id = c.default_object_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.xml_schema_collections xml_schema
            ON xml_schema.xml_collection_id = c.xml_collection_id
          LEFT JOIN [${escapeMssqlId(database)}].sys.schemas xml_schema_schema
            ON xml_schema_schema.schema_id = xml_schema.schema_id
          WHERE c.object_id = @objectId
          ORDER BY c.column_id`);
    if (columns.recordset.length === 0) {
      return null;
    }

    const hashIndexMetadata = hasMemoryOptimizedCatalog
      ? `CASE WHEN hi.index_id IS NULL THEN 0 ELSE 1 END AS is_hash,
                 hi.bucket_count,`
      : `CONVERT(bit, 0) AS is_hash,
                 CONVERT(int, NULL) AS bucket_count,`;
    const hashIndexJoin = hasMemoryOptimizedCatalog
      ? `LEFT JOIN [${escapeMssqlId(database)}].sys.hash_indexes hi
            ON hi.object_id = i.object_id AND hi.index_id = i.index_id`
      : "";
    const hashIndexFilter = hasMemoryOptimizedCatalog ? " OR i.type = 7" : "";
    const indexColumns = await pool
      .request()
      .input("objectId", mssql.Int, typeTableObjectId)
      .query<MssqlTableTypeIndexColumnRow>(`SELECT i.index_id,
                 i.name AS index_name,
                 i.is_primary_key,
                 i.is_unique_constraint,
                 i.is_unique,
                 i.ignore_dup_key,
                 i.type_desc,
                 ${hashIndexMetadata}
                 c.name AS column_name,
                 ic.key_ordinal,
                 ic.is_descending_key,
                 ic.is_included_column
          FROM [${escapeMssqlId(database)}].sys.indexes i
          ${hashIndexJoin}
          JOIN [${escapeMssqlId(database)}].sys.index_columns ic
            ON ic.object_id = i.object_id AND ic.index_id = i.index_id
          JOIN [${escapeMssqlId(database)}].sys.columns c
            ON c.object_id = ic.object_id AND c.column_id = ic.column_id
          WHERE i.object_id = @objectId
            AND i.index_id > 0
            AND i.is_hypothetical = 0
            AND (ic.key_ordinal > 0 OR ic.is_included_column = 1${hashIndexFilter})
          ORDER BY i.index_id, CASE WHEN ic.key_ordinal > 0 THEN 0 ELSE 1 END,
                   ic.key_ordinal, ic.index_column_id`);

    const checks = await pool
      .request()
      .input("objectId", mssql.Int, typeTableObjectId)
      .query<MssqlTableTypeCheckConstraintRow>(`SELECT name, definition
          FROM [${escapeMssqlId(database)}].sys.check_constraints
          WHERE parent_object_id = @objectId
          ORDER BY name`);

    const definitions = columns.recordset.map((column) => {
      const columnName = this.quoteIdentifier(column.column_name);
      if (isSetFlag(column.is_computed)) {
        if (isMemoryOptimized) {
          return null;
        }
        if (!column.computed_definition) {
          return null;
        }
        const persisted = isSetFlag(column.is_persisted) ? " PERSISTED" : "";
        const notNull =
          persisted && !isSetFlag(column.is_nullable) ? " NOT NULL" : "";
        return `  ${columnName} AS ${column.computed_definition}${persisted}${notNull}`;
      }

      const hasXmlCollection = Number(column.xml_collection_id ?? 0) > 0;
      const isUserDefinedType = isSetFlag(column.is_user_defined);
      const userDefinedTypeSchema = column.type_schema;
      const xmlCollectionType =
        hasXmlCollection &&
        column.xml_collection_schema &&
        column.xml_collection_name
          ? `xml (${isSetFlag(column.is_xml_document) ? "DOCUMENT" : "CONTENT"} ${this.quoteIdentifier(column.xml_collection_schema)}.${this.quoteIdentifier(column.xml_collection_name)})`
          : null;
      if (hasXmlCollection && !xmlCollectionType) {
        return null;
      }
      if (isUserDefinedType && !userDefinedTypeSchema) {
        return null;
      }
      if (Number(column.default_object_id ?? 0) > 0 && !column.column_default) {
        return null;
      }
      if (
        isSetFlag(column.is_identity) &&
        (column.identity_seed === null ||
          column.identity_seed === undefined ||
          column.identity_increment === null ||
          column.identity_increment === undefined)
      ) {
        return null;
      }

      const dataType =
        isUserDefinedType && userDefinedTypeSchema
          ? `${this.quoteIdentifier(userDefinedTypeSchema)}.${this.quoteIdentifier(column.data_type)}`
          : column.data_type.toLowerCase() === "xml" && xmlCollectionType
            ? xmlCollectionType
            : mssqlFullType(
                column.data_type,
                column.max_length,
                column.precision,
                column.scale,
              );
      // SQL Server allows no brackets here, and no COLLATE on a user-defined type.
      const collation =
        column.collation_name &&
        !isUserDefinedType &&
        /^\w+$/.test(column.collation_name)
          ? ` COLLATE ${column.collation_name}`
          : "";
      const nullable = isSetFlag(column.is_nullable) ? " NULL" : " NOT NULL";
      const defaultValue = column.column_default
        ? ` DEFAULT ${column.column_default}`
        : "";
      const identity = isSetFlag(column.is_identity)
        ? ` IDENTITY${column.identity_seed !== null && column.identity_increment !== null ? ` (${column.identity_seed}, ${column.identity_increment})` : ""}`
        : "";
      if (
        isMemoryOptimized &&
        isSetFlag(column.is_identity) &&
        (Number(column.identity_seed) !== 1 ||
          Number(column.identity_increment) !== 1)
      ) {
        return null;
      }
      const rowGuid = isSetFlag(column.is_rowguidcol) ? " ROWGUIDCOL" : "";
      return `  ${columnName} ${dataType}${collation}${nullable}${defaultValue}${identity}${rowGuid}`;
    });
    if (definitions.some((definition) => definition === null)) {
      return null;
    }
    const tableDefinitions = definitions.filter(
      (definition): definition is string => definition !== null,
    );

    const indexes = new Map<
      number,
      {
        name: string;
        primary: boolean;
        unique: boolean;
        ignoreDupKey: boolean;
        type: string;
        hash: boolean;
        bucketCount: number | null;
        columns: string[];
        included: string[];
      }
    >();
    for (const row of indexColumns.recordset) {
      let index = indexes.get(row.index_id);
      if (!index) {
        index = {
          name: row.index_name,
          primary: isSetFlag(row.is_primary_key),
          unique:
            isSetFlag(row.is_unique_constraint) || isSetFlag(row.is_unique),
          ignoreDupKey: isSetFlag(row.ignore_dup_key),
          type: row.type_desc,
          hash: isSetFlag(row.is_hash),
          bucketCount: row.bucket_count,
          columns: [],
          included: [],
        };
        indexes.set(row.index_id, index);
      }
      if (isSetFlag(row.is_included_column)) {
        index.included.push(this.quoteIdentifier(row.column_name));
      } else {
        const direction = index.hash
          ? ""
          : isSetFlag(row.is_descending_key)
            ? " DESC"
            : " ASC";
        index.columns.push(
          `${this.quoteIdentifier(row.column_name)}${direction}`,
        );
      }
    }
    for (const index of indexes.values()) {
      const keys = index.columns.join(", ");
      if (index.hash) {
        const bucketCount = index.bucketCount;
        if (
          !isMemoryOptimized ||
          !bucketCount ||
          bucketCount <= 0 ||
          !keys ||
          index.included.length > 0
        ) {
          return null;
        }
        const prefix = index.primary
          ? "PRIMARY KEY"
          : `INDEX ${this.quoteIdentifier(index.name)}`;
        tableDefinitions.push(
          `${prefix} NONCLUSTERED HASH (${keys}) WITH (BUCKET_COUNT = ${bucketCount})`,
        );
        continue;
      }

      if (!keys || !["CLUSTERED", "NONCLUSTERED"].includes(index.type)) {
        return null;
      }
      if (
        isMemoryOptimized &&
        (index.type !== "NONCLUSTERED" ||
          index.included.length > 0 ||
          (index.unique && !index.primary))
      ) {
        return null;
      }
      if (index.unique && !index.primary && index.included.length > 0) {
        return null;
      }

      const constraint = index.primary
        ? "PRIMARY KEY"
        : index.unique
          ? "UNIQUE"
          : null;
      if (!constraint && index.ignoreDupKey) {
        return null;
      }
      const type =
        index.type === "NONCLUSTERED" ? " NONCLUSTERED" : " CLUSTERED";
      const keyWithType = `${constraint ?? `INDEX ${this.quoteIdentifier(index.name)}`}${type} (${keys})`;
      const includes =
        index.included.length > 0
          ? ` INCLUDE (${index.included.join(", ")})`
          : "";
      const options =
        constraint && index.ignoreDupKey ? " WITH (IGNORE_DUP_KEY = ON)" : "";
      tableDefinitions.push(`${keyWithType}${includes}${options}`);
    }
    if (isMemoryOptimized && checks.recordset.length > 0) {
      return null;
    }
    for (const check of checks.recordset) {
      tableDefinitions.push(`  CHECK ${check.definition}`);
    }

    const memoryOptimized = isMemoryOptimized
      ? " WITH (MEMORY_OPTIMIZED = ON)"
      : "";
    return `CREATE TYPE ${this.qualifiedTableName("", schema, name)} AS TABLE (\n${tableDefinitions.join(",\n")}\n)${memoryOptimized};`;
  }
  private async beginTransaction(
    context?: import("./types").TransactionContext,
  ): Promise<mssql.Transaction> {
    throwIfTransactionCancelled(context);
    const tx = new mssql.Transaction(this.requirePool());
    try {
      await tx.begin();
    } catch (error) {
      try {
        discardFailedMssqlBegin(tx);
      } catch (cleanupError) {
        throw new AggregateError(
          [error, cleanupError],
          `MSSQL transaction begin and session cleanup failed. ${normalizeUnknownError(error).message}`,
        );
      }
      throw error;
    }
    return tx;
  }
  async runTransaction(
    operations: import("./types").TransactionOperation[],
    context?: import("./types").TransactionContext,
    scope?: import("./types").TransactionOptions,
  ): Promise<void> {
    const tx = await this.beginTransaction(context).catch((error) => {
      throw mutationNotSent(error);
    });
    let dmlSent = false;
    let activeRequest: mssql.Request | undefined;
    let commitAttempted = false;
    let commitFence: MssqlRollbackFence | undefined;
    let serverRollbackError: MutationNotExecutedError | undefined;
    let serverRollback = "none" as "none" | "after-error" | "before-error";
    let errorSeen = false;
    let triggerEndedTransaction = false;
    const acquired = (tx as unknown as { _acquiredConnection?: unknown })
      ._acquiredConnection as
      | {
          on?: unknown;
          removeListener?: unknown;
        }
      | null
      | undefined;
    const resetSession = MssqlQuerySession.requireReset(acquired);
    const physical =
      typeof acquired?.on === "function" &&
      typeof acquired.removeListener === "function"
        ? (acquired as {
            on(
              event: string,
              listener: (token?: { number: number }) => void,
            ): unknown;
            removeListener(
              event: string,
              listener: (token?: { number: number }) => void,
            ): unknown;
          })
        : undefined;
    const onErrorMessage = (token?: { number: number }) => {
      errorSeen = true;
      triggerEndedTransaction ||=
        token?.number === MSSQL_TRIGGER_ENDED_TRANSACTION;
    };
    const onRollbackTransaction = () => {
      if (!errorSeen) serverRollback = "before-error";
      else if (serverRollback === "none") serverRollback = "after-error";
    };
    physical?.on("errorMessage", onErrorMessage);
    physical?.on("rollbackTransaction", onRollbackTransaction);
    const cancel = () => {
      try {
        activeRequest?.cancel();
      } catch {}
    };
    context?.signal.addEventListener("abort", cancel, { once: true });
    try {
      const identities = new TransactionIdentityStore();
      for (const [index, op] of operations.entries()) {
        throwIfTransactionCancelled(context);
        if (op.captureIdentity?.mssqlSelect) {
          const guard = mssqlInsertGuard(op.captureIdentity.mssqlInsertTarget);
          const guardRequest = tx.request();
          activeRequest = guardRequest;
          await this.executeTrackedRequest(guardRequest, async (trackedReq) => {
            trackedReq.input("p1", mssql.NVarChar(128), guard.params[0]);
            trackedReq.input("p2", mssql.NVarChar(128), guard.params[1]);
            trackedReq.input("p3", mssql.NVarChar(517), guard.params[2]);
            return trackedReq.query(guard.sql);
          });
          activeRequest = undefined;
          throwIfTransactionCancelled(context);
        }
        const req = tx.request();
        const checkAffectedRows =
          op.checkAffectedRows || op.expectedAffectedRows !== undefined;
        const affectedRowsParameter = "__rapidb_affected_rows";
        if (checkAffectedRows) {
          req.output(affectedRowsParameter, mssql.Int);
        }
        activeRequest = req;
        const res = await this.executeTrackedRequest(
          req,
          async (trackedReq) => {
            const finalSql = this.bindPositionalParameters(
              trackedReq,
              op.sql,
              op.params,
            );
            let sql = checkAffectedRows
              ? `${finalSql}\n;SET @${affectedRowsParameter} = @@ROWCOUNT;`
              : finalSql;
            if (op.captureIdentity?.mssqlSelect)
              sql += `\n${op.captureIdentity.mssqlSelect}`;
            dmlSent = true;
            return await trackedReq.query(sql);
          },
        );
        activeRequest = undefined;
        if (checkAffectedRows) {
          assertTransactionAffectedRows(
            op,
            res.output[affectedRowsParameter] ?? 0,
          );
        }
        await identities.capture(
          index,
          op,
          op.captureIdentity?.mssqlSelect
            ? Array.isArray(res.recordsets)
              ? (res.recordsets.at(-1) ?? [])
              : []
            : (res.recordset ?? []),
          async (sql, params) => {
            const req = tx.request();
            activeRequest = req;
            const result = await this.executeTrackedRequest(
              req,
              async (trackedReq) =>
                trackedReq.query(
                  this.bindPositionalParameters(trackedReq, sql, params),
                ),
            );
            activeRequest = undefined;
            return result.recordset ?? [];
          },
        );
      }
      await verifyTransaction(
        this,
        identities.resolve(scope?.verifications),
        async (verification) => {
          const req = tx.request();
          req.arrayRowMode = true;
          activeRequest = req;
          const res = (await this.executeTrackedRequest(
            req,
            async (trackedReq) =>
              trackedReq.query(
                this.bindPositionalParameters(
                  trackedReq,
                  verification.sql,
                  verification.params,
                ),
              ),
          )) as MssqlArrayResult;
          activeRequest = undefined;
          const metadata = res.columns?.[0] ?? [];
          return ((res.recordset ?? []) as unknown[][]).map((row) =>
            Object.fromEntries(
              mssqlArrayRow(row, metadata).map((value, index) => [
                `__col_${index}`,
                this.formatQueryValue(value, metadata[index]),
              ]),
            ),
          );
        },
        context,
      );
      throwIfTransactionCancelled(context);
      commitAttempted = true;
      let serverRolledBack = false;
      let detachedSettled = false;
      let rollbackSettleTimer: NodeJS.Immediate | undefined;
      let rejectDetachedCommit!: (error: unknown) => void;
      const detachedCommit = new Promise<never>((_, reject) => {
        rejectDetachedCommit = reject;
      });
      const settleDetachedCommit = (commitError: unknown) => {
        if (detachedSettled) return;
        detachedSettled = true;
        if (rollbackSettleTimer) clearImmediate(rollbackSettleTimer);
        if (!serverRolledBack) {
          rejectDetachedCommit(
            commitError ??
              new Error(
                "MSSQL COMMIT returned after its connection was released.",
              ),
          );
          return;
        }
        const reason =
          commitError ??
          (tx as unknown as { _abortReason?: unknown })._abortReason;
        serverRollbackError = new MutationNotExecutedError(
          `[RapiDB] SQL Server rolled back the transaction during COMMIT; no changes were applied.${
            reason === undefined || reason === null
              ? ""
              : ` (${normalizeUnknownError(reason).message})`
          }`,
          reason ?? undefined,
        );
        rejectDetachedCommit(serverRollbackError);
      };
      const onServerRollback = (aborted?: boolean) => {
        if (aborted !== true || !commitFence?.invoked()) return;
        serverRolledBack = true;
        rollbackSettleTimer = setImmediate(settleDetachedCommit, undefined);
      };
      commitFence = fenceFailedMssqlTransactionEnd(
        tx,
        "commitTransaction",
        settleDetachedCommit,
      );
      tx.on("rollback", onServerRollback);
      try {
        await Promise.race([tx.commit(), detachedCommit]);
      } finally {
        tx.removeListener("rollback", onServerRollback);
        if (rollbackSettleTimer) clearImmediate(rollbackSettleTimer);
        commitFence?.restore();
      }
    } catch (error) {
      if (serverRollbackError !== undefined && error === serverRollbackError) {
        throw error;
      }
      if (commitAttempted && commitFence?.invoked()) {
        const closeError = commitFence?.closeError();
        const errors: unknown[] = [error];
        if (closeError !== undefined) errors.push(closeError);
        const diagnostics = [
          `commit error: ${normalizeUnknownError(error).message}`,
          ...(closeError === undefined
            ? []
            : [
                `session close error: ${normalizeUnknownError(closeError).message}`,
              ]),
        ].join("; ");
        throw new AggregateError(
          errors,
          `MSSQL COMMIT failed; the transaction outcome is unknown (${diagnostics}).`,
          { cause: error },
        );
      }
      const rollbackFence = fenceFailedMssqlTransactionEnd(
        tx,
        "rollbackTransaction",
      );
      try {
        await tx.rollback();
      } catch (rollbackError) {
        if (!dmlSent) throw mutationNotSent(error);
        if (triggerEndedTransaction) {
          throw new AggregateError(
            [error, rollbackError],
            "A trigger ended the transaction.",
          );
        }
        const serverRolledBack =
          !commitAttempted &&
          serverRollback === "after-error" &&
          !triggerEndedTransaction &&
          (tx as unknown as { _aborted?: boolean })._aborted === true &&
          (rollbackError as { code?: unknown } | null)?.code === "EABORT";
        if (!serverRolledBack) {
          const closeError = rollbackFence?.closeError();
          const errors: unknown[] = [error, rollbackError];
          if (closeError !== undefined) errors.push(closeError);
          const diagnostics = [
            `original transaction error: ${normalizeUnknownError(error).message}`,
            `rollback error: ${normalizeUnknownError(rollbackError).message}`,
            ...(closeError === undefined
              ? []
              : [
                  `session close error: ${normalizeUnknownError(closeError).message}`,
                ]),
          ].join("; ");
          throw new AggregateError(
            errors,
            `MSSQL transaction and rollback failed (${diagnostics}).`,
          );
        }
      } finally {
        rollbackFence?.restore();
      }
      if (triggerEndedTransaction) {
        throw new Error("A trigger ended the transaction.", { cause: error });
      }
      if (!commitAttempted) {
        if (error instanceof TransactionVerificationError) {
          error.rollbackConfirmed = true;
        } else if (!(error instanceof MutationNotExecutedError)) {
          throw new MutationNotExecutedError(
            error instanceof Error ? error.message : String(error),
            error,
          );
        }
      }
      throw error;
    } finally {
      context?.signal.removeEventListener("abort", cancel);
      resetSession();
      physical?.removeListener("errorMessage", onErrorMessage);
      physical?.removeListener("rollbackTransaction", onRollbackTransaction);
    }
  }
  mapTypeCategory(nativeType: string): TypeCategory {
    const ct = baseTypeName(nativeType);
    if (ct === "bit") return "integer";
    if (["tinyint", "smallint", "int", "bigint"].includes(ct)) return "integer";
    if (["real", "float"].includes(ct)) return "float";
    if (["decimal", "numeric", "money", "smallmoney"].includes(ct))
      return "decimal";
    if (ct === "date") return "date";
    if (ct === "time") return "time";
    if (
      ["datetime", "datetime2", "datetimeoffset", "smalldatetime"].includes(ct)
    ) {
      return "datetime";
    }
    if (ct === "timestamp" || ct === "rowversion") return "binary";
    if (["binary", "varbinary", "image"].includes(ct)) return "binary";
    if (ct === "uniqueidentifier") return "uuid";
    if (["text", "ntext", "xml"].includes(ct)) return "text";
    if (["geography", "geometry"].includes(ct)) return "spatial";
    if (ct === "hierarchyid" || ct === "sql_variant") return "other";
    if (ct.includes("char") || ct.includes("varchar")) return "text";
    return "other";
  }
  override columnNativeType(column: ColumnMeta): string {
    return (
      column.baseType ??
      (column.type.toLowerCase() === "sysname" ? "nvarchar(128)" : column.type)
    );
  }
  protected override enrichColumn(column: ColumnMeta): ColumnTypeMeta {
    const enriched = super.enrichColumn({
      ...column,
      type: this.columnNativeType(column),
    });
    if (enriched.valueSemantics === "bit") {
      return {
        ...enriched,
        type: column.type,
        filterOperators: enriched.filterOperators.filter((operator) =>
          ["eq", "neq", "is_null", "is_not_null"].includes(operator),
        ),
      };
    }
    return { ...enriched, type: column.type };
  }
  protected getValueSemantics(
    nativeType: string,
    _category: TypeCategory,
  ): ValueSemantics {
    return baseTypeName(nativeType) === "bit" ? "bit" : "plain";
  }
  override normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): string | [string, string] | undefined {
    if (
      this.hasBitSemantics(column) &&
      (operator === "eq" || operator === "neq") &&
      typeof value === "string" &&
      value.trim() !== ""
    ) {
      const parsed = this.parseBooleanInput(value);
      if (parsed === null) {
        throw invalidTypedFilterValueError(
          column.name,
          operator,
          value.trim(),
          "0 or 1 (true or false also work)",
        );
      }
      return parsed ? "1" : "0";
    }
    return super.normalizeFilterValue(column, operator, value);
  }
  isDatetimeWithTime(nativeType: string): boolean {
    const ct = baseTypeName(nativeType);
    return [
      "datetime",
      "datetime2",
      "datetimeoffset",
      "smalldatetime",
    ].includes(ct);
  }
  protected override isFilterable(
    nativeType: string,
    category: TypeCategory,
  ): boolean {
    if (category === "spatial") {
      return !MSSQL_FILTER_DENYLIST.has(baseTypeName(nativeType));
    }
    return (
      super.isFilterable(nativeType, category) &&
      !MSSQL_FILTER_DENYLIST.has(baseTypeName(nativeType))
    );
  }
  protected override supportsExactTextFilter(nativeType: string): boolean {
    return !["text", "ntext", "xml"].includes(baseTypeName(nativeType));
  }
  override quoteIdentifier(name: string): string {
    return `[${name.replace(/]/g, "]]")}]`;
  }
  override qualifiedTableName(
    database: string,
    schema: string,
    table: string,
  ): string {
    const parts: string[] = [];
    if (database) {
      parts.push(this.quoteIdentifier(database));
    }
    if (schema) {
      parts.push(this.quoteIdentifier(schema));
    }
    parts.push(this.quoteIdentifier(table));
    return parts.join(".");
  }
  override buildPagination(
    offset: number,
    limit: number,
    _paramIndex: number,
  ): PaginationResult {
    return {
      sql: `OFFSET ? ROWS FETCH NEXT ? ROWS ONLY`,
      params: [offset, limit],
    };
  }
  override buildInsertValueExpr(
    column: ColumnTypeMeta,
    _paramIndex: number,
  ): string {
    if (column.category === "decimal") {
      return `CAST(? AS ${mssqlDecimalCastType(column)})`;
    }
    return "?";
  }
  buildMutationValueExpr(
    column: ColumnTypeMeta,
    value: unknown,
    operation: "insert" | "update",
    originalValue?: unknown,
  ): { sql: string; params: unknown[] } | null {
    if (operation === "update" && isMssqlSqlVariantPrimaryKeyColumn(column)) {
      throw new TypeError(mssqlSqlVariantKeyChangeMessage(column.name));
    }
    const type = baseTypeName(column.nativeType);
    if (type === "sql_variant") {
      if (operation !== "update" || originalValue == null) return null;
      if (!isMssqlSqlVariantSnapshot(originalValue)) {
        throw new TypeError(
          `Refresh the Table Viewer before editing SQL Server sql_variant column "${column.name}" so its original base type can be preserved.`,
        );
      }
      const nativeType = mssqlSqlVariantNativeType(originalValue);
      const effectiveColumn = {
        ...column,
        nativeType,
        category: this.mapTypeCategory(nativeType),
      };
      const check = this.checkPersistedEdit(effectiveColumn, value);
      if (check?.ok === false)
        throw new TypeError(
          check.message ?? `Invalid value for ${column.name}.`,
        );
      if (
        typeof value === "string" &&
        ["nvarchar", "nchar"].includes(originalValue.baseType.toLowerCase()) &&
        Buffer.byteLength(value, "utf16le") > (originalValue.maxLength ?? 0)
      ) {
        throw new TypeError(
          `Column "${column.name}" exceeds the original sql_variant ${nativeType} length.`,
        );
      }
      return {
        sql: mssqlSqlVariantInputExpression(originalValue),
        params: [mssqlSqlVariantInputParam(value, nativeType)],
      };
    }
    if (type !== "geometry" && type !== "geography") return null;
    if (value === null) {
      return { sql: "NULL", params: [] };
    }
    if (typeof value !== "string") {
      throw new TypeError(
        `Column "${column.name}" expects spatial WKT text for editing.`,
      );
    }
    const spatial = parseMssqlSpatialInput(
      value,
      type as "geometry" | "geography",
    );
    if (
      type === "geography" &&
      spatial.srid === null &&
      (operation === "insert" ||
        originalValue === null ||
        originalValue === undefined)
    ) {
      throw new TypeError(
        `Specify an SRID prefix such as SRID=4326; for a new geography value in column "${column.name}".`,
      );
    }
    const quotedColumn = this.quoteIdentifier(column.name);
    const defaultSrid = type === "geography" ? 4326 : 0;
    const sridExpression =
      spatial.srid !== null
        ? String(spatial.srid)
        : operation === "update"
          ? `COALESCE(${quotedColumn}.STSrid, ${defaultSrid})`
          : String(defaultSrid);
    return {
      sql: `${type}::STGeomFromText(?, ${sridExpression})`,
      params: [spatial.wkt],
    };
  }
  buildTableDataOrderExpression(
    columnName: string,
    tableReference: string,
  ): string {
    return `${tableReference}.${this.quoteIdentifier(columnName)}`;
  }
  buildTablePrimaryKeyExpr(column: ColumnTypeMeta): string | null {
    return isMssqlSqlVariantPrimaryKeyColumn(column)
      ? mssqlSqlVariantPrimaryKeyExpression(this.quoteIdentifier(column.name))
      : null;
  }
  coercePrimaryKeyValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (!isMssqlSqlVariantPrimaryKeyColumn(column)) {
      return this.coerceInputValue(value, column);
    }
    if (!isMssqlSqlVariantPrimaryKeyValue(value)) {
      throw new TypeError(
        `Refresh the table to load the exact stored identity for SQL Server sql_variant primary key "${column.name}". If the key subtype is unsupported, use the Query Editor with an explicitly typed key.`,
      );
    }
    return { $rapidbMssqlVariantKey: value.$rapidbMssqlVariantKey };
  }
  buildPrimaryKeyComparison(
    column: ColumnTypeMeta,
    value: unknown,
  ): MutationSqlExpression | null {
    const expression = this.buildTablePrimaryKeyExpr(column);
    if (!expression) {
      // A real holds 0.7 rounded, which no longer equals the 0.7 of a parameter.
      const single =
        value !== null && mssqlSinglePrecisionFilterType(column.nativeType);
      return single
        ? {
            sql: `${this.quoteIdentifier(column.name)} = CAST(? AS ${single})`,
            params: [value],
          }
        : null;
    }
    if (!isMssqlSqlVariantPrimaryKeyValue(value)) {
      throw new TypeError(
        `Missing exact stored identity for SQL Server sql_variant primary key "${column.name}". Refresh the table and try again.`,
      );
    }
    return { sql: `${expression} = ?`, params: [value.$rapidbMssqlVariantKey] };
  }
  readonly buildPrimaryKeyIdentityGuard = this.buildExactTextKeyGuard;
  buildTableDataProjection(columns: readonly ColumnTypeMeta[]): string {
    if (columns.length === 0) return "*";
    const projection: string[] = [];
    columns.forEach((column, columnIndex) => {
      const quoted = this.quoteIdentifier(column.name);
      if (column.category === "spatial") {
        projection.push(
          `CASE WHEN ${quoted} IS NULL THEN CAST(NULL AS nvarchar(max)) ELSE N'SRID=' + CONVERT(nvarchar(11), ${quoted}.STSrid) + N';' + ${quoted}.ToString() END AS ${quoted}`,
        );
        projection.push(
          `CASE WHEN ${quoted} IS NULL THEN CAST(NULL AS varchar(max)) ELSE CONVERT(varchar(max), ${quoted}.AsBinaryZM(), 2) END AS ${this.quoteIdentifier(mssqlSpatialProjectionAlias(columnIndex, columns))}`,
        );
      } else if (
        baseTypeName(column.nativeType) === "sql_variant" &&
        !column.isPrimaryKey
      ) {
        projection.push(
          `${mssqlSqlVariantDisplayExpression(quoted)} AS ${quoted}`,
        );
      } else {
        projection.push(`${quoted} AS ${quoted}`);
      }
      if (
        baseTypeName(column.nativeType) === "sql_variant" &&
        !column.isPrimaryKey
      ) {
        const properties = [
          ["base_type", "BaseType"],
          ["precision", "Precision"],
          ["scale", "Scale"],
          ["max_length", "MaxLength"],
          ["collation", "Collation"],
        ] as const;
        for (const [aliasName, property] of properties) {
          const alias = this.quoteIdentifier(
            mssqlSqlVariantProjectionAlias(columnIndex, aliasName, columns),
          );
          projection.push(
            `SQL_VARIANT_PROPERTY(${quoted}, '${property}') AS ${alias}`,
          );
        }
        const binaryAlias = this.quoteIdentifier(
          mssqlSqlVariantProjectionAlias(columnIndex, "binary_hex", columns),
        );
        projection.push(
          `CONVERT(varchar(max), CONVERT(varbinary(8000), ${quoted}), 2) AS ${binaryAlias}`,
        );
      }
    });
    return projection.join(", ");
  }
  buildVerificationValueExpr(column: ColumnTypeMeta): string {
    const name = this.quoteIdentifier(column.name);
    if (
      baseTypeName(column.nativeType) !== "sql_variant" &&
      !isMssqlSqlVariantPrimaryKeyColumn(column)
    )
      return name;
    const properties = [
      "BaseType",
      "Precision",
      "Scale",
      "MaxLength",
      "Collation",
    ];
    const fields = ["baseType", "precision", "scale", "maxLength", "collation"];
    const expressions = properties.map(
      (property, index) =>
        `${index === 0 || index === 4 ? "CONVERT(nvarchar(128)," : "CONVERT(int,"} SQL_VARIANT_PROPERTY(${name}, '${property}')) AS ${fields[index]}`,
    );
    return `CASE WHEN ${name} IS NULL THEN NULL ELSE (SELECT 1 AS __rapidbSqlVariant, ${mssqlSqlVariantDisplayExpression(name)} AS displayValue, ${expressions.join(", ")}, CONVERT(varchar(max), CONVERT(varbinary(8000), ${name}), 2) AS binaryHex FOR JSON PATH, INCLUDE_NULL_VALUES, WITHOUT_ARRAY_WRAPPER) END`;
  }
  formatTableDataValue(
    value: unknown,
    column: ColumnTypeMeta,
    projectionValues: Record<string, unknown>,
    columnIndex: number,
    columns: readonly ColumnTypeMeta[] = [],
  ): unknown {
    if (column.category === "spatial") {
      if (value === null || value === undefined) {
        return this.formatOutputValue(value, column);
      }
      const displayValue = this.formatOutputValue(value, column);
      const binaryHex =
        projectionValues[mssqlSpatialProjectionAlias(columnIndex, columns)];
      if (
        typeof displayValue !== "string" ||
        typeof binaryHex !== "string" ||
        !/^(?:[0-9a-f]{2})*$/i.test(binaryHex)
      ) {
        return displayValue;
      }
      const { srid } = parseMssqlSpatialInput(
        displayValue,
        baseTypeName(column.nativeType) as "geometry" | "geography",
      );
      if (srid === null) return displayValue;
      return {
        __rapidbSpatial: 1,
        displayValue,
        srid,
        binaryHex,
      } satisfies MssqlSpatialSnapshot;
    }
    if (
      baseTypeName(column.nativeType) !== "sql_variant" ||
      column.isPrimaryKey ||
      value === null ||
      value === undefined
    ) {
      return this.formatOutputValue(value, column);
    }

    const readProjection = (
      property: Parameters<typeof mssqlSqlVariantProjectionAlias>[1],
    ) =>
      projectionValues[
        mssqlSqlVariantProjectionAlias(columnIndex, property, columns)
      ];
    const baseType = readProjection("base_type");
    const binaryHex = readProjection("binary_hex");
    if (typeof baseType !== "string" || typeof binaryHex !== "string") {
      return this.formatOutputValue(value, column);
    }
    const displayValue = this.formatOutputValue(value, column);
    const collation = readProjection("collation");
    return {
      __rapidbSqlVariant: 1,
      displayValue:
        typeof displayValue === "string" ? displayValue : String(displayValue),
      baseType,
      precision: mssqlSqlVariantNumber(readProjection("precision")),
      scale: mssqlSqlVariantNumber(readProjection("scale")),
      maxLength: mssqlSqlVariantNumber(readProjection("max_length")),
      collation: typeof collation === "string" ? collation : null,
      binaryHex,
    } satisfies MssqlSqlVariantSnapshot;
  }
  shouldFallbackTableDataProjection(error: unknown): boolean {
    return /common language runtime\s*\(clr\)\s*is not enabled/i.test(
      error instanceof Error ? error.message : String(error ?? ""),
    );
  }
  coerceOriginalValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (column.category === "spatial") {
      if (value === null || value === undefined) return value;
      if (isMssqlSpatialSnapshot(value)) return value;
      throw new TypeError(
        `Refresh the Table Viewer before editing SQL Server spatial column "${column.name}" so its original SRID and Z/M coordinates can be checked safely.`,
      );
    }
    if (
      baseTypeName(column.nativeType) === "sql_variant" &&
      isMssqlSqlVariantSnapshot(value)
    ) {
      return value;
    }
    return this.coerceInputValue(value, column);
  }
  buildOriginalValueComparisonWithParams(
    column: ColumnTypeMeta,
    value: unknown,
    _paramIndex: number,
    tableAlias?: string,
  ): { sql: string; params: unknown[] } | null {
    if (column.category === "spatial") {
      if (!isMssqlSpatialSnapshot(value)) {
        throw new TypeError(
          `Refresh the Table Viewer before editing SQL Server spatial column "${column.name}" so its original SRID and Z/M coordinates can be checked safely.`,
        );
      }
      const name = tableAlias
        ? `${this.quoteIdentifier(tableAlias)}.${this.quoteIdentifier(column.name)}`
        : this.quoteIdentifier(column.name);
      return {
        sql: `${name}.STSrid = ? AND ${name}.AsBinaryZM() = ?`,
        params: [value.srid, Buffer.from(value.binaryHex, "hex")],
      };
    }
    if (baseTypeName(column.nativeType) !== "sql_variant") return null;
    if (!isMssqlSqlVariantSnapshot(value)) {
      throw new TypeError(
        `Refresh the Table Viewer before editing SQL Server sql_variant column "${column.name}" so the original value can be checked safely.`,
      );
    }

    const name = tableAlias
      ? `${this.quoteIdentifier(tableAlias)}.${this.quoteIdentifier(column.name)}`
      : this.quoteIdentifier(column.name);
    return {
      sql: [
        `CONVERT(nvarchar(128), SQL_VARIANT_PROPERTY(${name}, 'BaseType')) = ?`,
        `COALESCE(CONVERT(int, SQL_VARIANT_PROPERTY(${name}, 'Precision')), -1) = ?`,
        `COALESCE(CONVERT(int, SQL_VARIANT_PROPERTY(${name}, 'Scale')), -1) = ?`,
        `COALESCE(CONVERT(int, SQL_VARIANT_PROPERTY(${name}, 'MaxLength')), -1) = ?`,
        `COALESCE(CONVERT(nvarchar(128), SQL_VARIANT_PROPERTY(${name}, 'Collation')), N'') = ?`,
        `CONVERT(varbinary(8000), ${name}) = ?`,
      ].join(" AND "),
      params: [
        value.baseType,
        value.precision ?? -1,
        value.scale ?? -1,
        value.maxLength ?? -1,
        value.collation ?? "",
        Buffer.from(value.binaryHex, "hex"),
      ],
    };
  }
  override buildCursorComparison(
    column: ColumnTypeMeta,
    operator: "eq" | "gt" | "lt",
    rawValue: unknown,
    paramIndex: number,
  ): FilterConditionResult {
    if (baseTypeName(column.nativeType) === "datetime") {
      return {
        sql: `${this.quoteIdentifier(column.name)} ${this.sqlOperator(operator)} CAST(? AS datetime)`,
        params: [this.coerceInputValue(rawValue, column)],
      };
    }
    return super.buildCursorComparison(column, operator, rawValue, paramIndex);
  }
  override buildOriginalValueComparison(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    const name = this.quoteIdentifier(column.name);
    const type = baseTypeName(column.nativeType);
    if (type === "image") return `CONVERT(varbinary(max), ${name}) = ?`;
    if (column.category === "text" || type === "xml") {
      const value = type === "xml" ? "CONVERT(xml, ?)" : "?";
      return `CONVERT(varbinary(max), CONVERT(nvarchar(max), ${name})) = CONVERT(varbinary(max), CONVERT(nvarchar(max), ${value}))`;
    }
    if (type === "geometry" || type === "geography") {
      return `${name}.STAsBinary() = ${type}::STGeomFromText(?, ${name}.STSrid).STAsBinary()`;
    }
    return super.buildOriginalValueComparison(column, paramIndex);
  }
  protected override getQuestionMarkPlaceholderOptions(): QuestionMarkPlaceholderOptions {
    return { dialect: "mssql" };
  }
  materializePreviewInsertSql(
    sql: string,
    params: readonly unknown[] | undefined,
    columns: readonly ColumnTypeMeta[],
  ): string {
    return this.materializePreviewColumnSql(sql, params, columns);
  }
  materializePreviewColumnSql(
    sql: string,
    params: readonly unknown[] | undefined,
    columns: readonly (ColumnTypeMeta | undefined)[],
  ): string {
    if (!params || params.length === 0) {
      return sql;
    }
    const offsets = questionMarkPlaceholderOffsets(
      sql,
      this.getQuestionMarkPlaceholderOptions(),
    );
    if (offsets.length !== params.length) {
      throw new Error(
        `[RapiDB] Preview parameter mismatch: SQL has ${offsets.length} placeholder(s) but ${params.length} value(s) were supplied.`,
      );
    }
    return replaceQuestionMarkPlaceholders(sql, offsets, (index) => {
      const value = params[index];
      const column = columns[index];
      if (typeof value === "string" && column) {
        return formatMssqlStringPreviewLiteral(value, column.nativeType);
      }
      return this.formatPreviewSqlLiteral(value);
    });
  }
  protected override formatPreviewSqlLiteral(value: unknown): string {
    if (typeof value === "string") {
      return formatMssqlStringPreviewLiteral(value);
    }
    if (typeof value === "boolean") {
      return value ? "1" : "0";
    }
    if (Buffer.isBuffer(value)) {
      return formatHexSqlPreviewLiteral(value, { prefix: "0x" });
    }
    if (value instanceof ArrayBuffer) {
      return formatHexSqlPreviewLiteral(Buffer.from(new Uint8Array(value)), {
        prefix: "0x",
      });
    }
    if (ArrayBuffer.isView(value)) {
      return formatHexSqlPreviewLiteral(
        Buffer.from(value.buffer, value.byteOffset, value.byteLength),
        { prefix: "0x" },
      );
    }
    return super.formatPreviewSqlLiteral(value);
  }
  override buildOrderByDefault(
    columns: ColumnTypeMeta[],
    tableReference?: string,
  ): string {
    const byPrimaryKey = super.buildOrderByDefault(columns, tableReference);
    if (byPrimaryKey) return byPrimaryKey;
    const comparableCols = columns.filter((column) =>
      this.isComparableOrderColumn(column),
    );
    if (comparableCols.length > 0) {
      return `ORDER BY ${comparableCols.map((column) => `${tableReference ? `${tableReference}.` : ""}${this.quoteIdentifier(column.name)}`).join(", ")}`;
    }
    return "ORDER BY (SELECT NULL)";
  }
  private isComparableOrderColumn(column: ColumnTypeMeta): boolean {
    const type = baseTypeName(column.nativeType);
    if (["text", "ntext", "xml", "image"].includes(type)) return false;
    return (
      !["other", "spatial", "lob"].includes(column.category) ||
      type === "hierarchyid" ||
      type === "sql_variant"
    );
  }
  async getTableRowIdentityOrderExpressions(
    database: string,
    schema: string,
    table: string,
    columns: readonly ColumnTypeMeta[],
  ): Promise<string[]> {
    const tableReference = this.qualifiedTableName(database, schema, table);
    return columns
      .filter((column) => this.isComparableOrderColumn(column))
      .map((column) =>
        this.buildTableDataOrderExpression(column.name, tableReference),
      );
  }
  override coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    return this.normalizeInputValue(value, column);
  }
  override formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined) return value;
    if (this.hasBitSemantics(column)) {
      if (value === true || value === 1 || value === "1") return 1;
      if (value === false || value === 0 || value === "0") return 0;
    }
    if (Buffer.isBuffer(value)) return super.formatOutputValue(value, column);
    if (typeof value === "bigint") return value.toString();
    if (value instanceof Date && !Number.isNaN(value.getTime())) {
      const ct = baseTypeName(column.nativeType);
      if (ct === "date") {
        return formatMssqlLocalDate(value);
      }
      if (ct === "time") {
        return formatMssqlLocalTime(value);
      }
      if (ct === "datetimeoffset") {
        return `${formatMssqlLocalDate(value)} ${formatMssqlLocalTime(value)}${formatMssqlOffsetMinutes(-value.getTimezoneOffset())}`;
      }
      if (ct === "datetime" || ct === "datetime2" || ct === "smalldatetime") {
        return `${formatMssqlLocalDate(value)} ${formatMssqlLocalTime(value)}`;
      }
      const formatted = formatDatetimeForDisplay(value);
      if (formatted !== null) return formatted;
    }
    if (typeof value === "string") {
      const ct = baseTypeName(column.nativeType);
      if (ct === "datetimeoffset") {
        return normalizeDatetimeLiteral(value).replace("T", " ");
      }
      if (ct === "datetime" || ct === "smalldatetime") {
        return value.replace(
          /^(\d{4}-\d{2}-\d{2})T(?=\d{2}:\d{2}:\d{2})/,
          "$1 ",
        );
      }
    }
    return value;
  }
  override checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    if (
      baseTypeName(column.nativeType) === "sql_variant" ||
      isMssqlSqlVariantPrimaryKeyColumn(column)
    ) {
      if (options === undefined) return { ok: true, shouldVerify: true };
      if (expectedValue === null) {
        return {
          ok: options.persistedValue === null,
          shouldVerify: true,
          message: `Column "${column.name}" did not preserve the requested SQL NULL.`,
        };
      }
      let persisted: unknown = options.persistedValue;
      if (typeof persisted === "string") {
        try {
          persisted = JSON.parse(persisted);
        } catch {
          persisted = null;
        }
      }
      if (!isMssqlSqlVariantSnapshot(persisted)) {
        return {
          ok: false,
          shouldVerify: true,
          message: `Column "${column.name}" could not be read back with its sql_variant type metadata.`,
        };
      }
      const original = options.originalValue;
      if (
        isMssqlSqlVariantSnapshot(original) &&
        (original.baseType.toLowerCase() !== persisted.baseType.toLowerCase() ||
          mssqlSqlVariantNativeType(original) !==
            mssqlSqlVariantNativeType(persisted) ||
          original.collation !== persisted.collation)
      ) {
        return {
          ok: false,
          shouldVerify: true,
          message: `Column "${column.name}" did not preserve the original sql_variant subtype or collation.`,
        };
      }
      const nativeType = mssqlSqlVariantNativeType(persisted);
      return (
        this.checkPersistedEdit(
          {
            ...column,
            nativeType,
            baseType: undefined,
            category: this.mapTypeCategory(nativeType),
          },
          expectedValue,
          { persistedValue: persisted.displayValue },
        ) ?? {
          ok: false,
          shouldVerify: true,
          message: `The persisted sql_variant base type ${nativeType} cannot be verified safely.`,
        }
      );
    }
    if (this.hasBitSemantics(column)) {
      return this.checkNormalizedPersistedEdit(
        column,
        expectedValue,
        options,
        canonicalizeMssqlBitPersistedEditValue,
        `Column "${column.name}" expects 0 or 1.`,
      );
    }
    if (column.category === "integer") {
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        { precision: null, scale: 0 },
        options,
      );
    }
    const baseType = baseTypeName(column.nativeType);
    if (column.category === "decimal") {
      if (baseType === "money") {
        return this.checkExactNumericPersistedEdit(
          column,
          expectedValue,
          { precision: 19, scale: 4 },
          options,
        );
      }
      if (baseType === "smallmoney") {
        return this.checkExactNumericPersistedEdit(
          column,
          expectedValue,
          { precision: 10, scale: 4 },
          options,
        );
      }
      if (!["decimal", "numeric"].includes(baseType)) {
        return null;
      }
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        this.parseExactNumericConstraint(column.nativeType),
        options,
      );
    }
    if (column.category === "float") {
      if (
        typeof expectedValue === "string" &&
        !APPROXIMATE_NUMERIC_RE.test(expectedValue.trim())
      ) {
        return {
          ok: false,
          shouldVerify: false,
          message: `Column "${column.name}" expects a numeric value.`,
        };
      }
      return this.checkApproximateNumericPersistedEdit(
        column,
        expectedValue,
        mssqlFloatSignificantDigits(column.nativeType),
        options,
      );
    }
    if (column.category === "uuid") {
      return this.checkUuidPersistedEdit(column, expectedValue, options);
    }
    if (column.category === "binary") {
      return this.checkBinaryPersistedEdit(column, expectedValue, options);
    }
    if (isTemporalCategory(column.category)) {
      const baseType = baseTypeName(column.nativeType);
      const precision =
        /^(?:time|datetime2|datetimeoffset)(?:\(\s*(\d+)\s*\))?$/i.exec(
          column.nativeType.trim(),
        );
      if (options === undefined && precision) {
        const canonical = canonicalizeMssqlTemporalPersistedEditValue(
          expectedValue,
          baseType,
        );
        const fraction = canonical?.match(/:\d{2}\.(\d+)/)?.[1] ?? "";
        const scale = Number(precision[1] ?? 7);
        if (fraction.length > scale) {
          return {
            ok: false,
            shouldVerify: false,
            message: `Column "${column.name}" supports at most ${scale} fractional second digits.`,
          };
        }
      }
      return this.checkNormalizedPersistedEdit(
        column,
        expectedValue,
        options,
        (value) => {
          if (value === null) return { canonical: null };
          const canonical = canonicalizeMssqlTemporalPersistedEditValue(
            value,
            baseType,
          );
          return canonical === null ? null : { canonical };
        },
      );
    }
    if (column.category === "text") {
      if (["char", "nchar"].includes(baseType)) {
        return this.checkFixedWidthCharPersistedEdit(
          column,
          expectedValue,
          options,
        );
      }
      return this.checkTextPersistedEdit(column, expectedValue, options);
    }
    return null;
  }
  override buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    paramIndex: number,
  ): FilterConditionResult | null {
    if (
      operator === "between" &&
      column.filterable &&
      this.isNumericCategory(column.category) &&
      (!Array.isArray(value) ||
        value.length !== 2 ||
        typeof value[0] !== "string" ||
        typeof value[1] !== "string" ||
        value[0].trim() === "" ||
        value[1].trim() === "")
    ) {
      throw markRequestRefusal(
        new TypeError(
          `[RapiDB Filter] Column ${column.name} expects two nonempty string values for between filters.`,
        ),
      );
    }
    return super.buildFilterCondition(column, operator, value, paramIndex);
  }
  protected override buildPreparedFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    col: string,
    val: string | [string, string],
    _paramIndex: number,
  ): FilterConditionResult | null {
    const isNumeric = this.isNumericCategory(column.category);
    if (column.category === "array") {
      if (operator !== "like" && operator !== "ilike") {
        return null;
      }
      const arrayValue = typeof val === "string" ? val : val[0];
      return mssqlCharindexContains(col, arrayValue);
    }
    if (
      column.category === "uuid" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      const entries = operator === "in" ? splitSqlFilterList(val) : [val];
      if (entries.some((entry) => !MSSQL_UNIQUEIDENTIFIER_RE.test(entry))) {
        throw markRequestRefusal(
          new Error(
            `[RapiDB Filter] Column ${column.name} expects a uniqueidentifier: 32 hexadecimal digits as 8-4-4-4-12, optionally in braces.`,
          ),
        );
      }
    }
    if (
      column.category === "binary" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const sqlOp = operator === "neq" ? "<>" : "=";
      const leftExpr =
        baseTypeName(column.nativeType) === "image"
          ? `CONVERT(VARBINARY(MAX), ${col})`
          : col;
      const rightExpr =
        baseTypeName(column.nativeType) === "image"
          ? "CONVERT(VARBINARY(MAX), ?)"
          : "?";
      return {
        sql: `${leftExpr} ${sqlOp} ${rightExpr}`,
        params: [this.coerceInputValue(val, column)],
      };
    }
    if (
      this.hasBitSemantics(column) &&
      (operator === "eq" || operator === "neq")
    ) {
      const strVal = (typeof val === "string" ? val : val[0]).toLowerCase();
      const normalized = this.parseBooleanInput(strVal);
      if (normalized !== null) {
        const boolVal = normalized ? 1 : 0;
        const sqlOp = operator === "neq" ? "<>" : "=";
        return { sql: `${col} ${sqlOp} ?`, params: [boolVal] };
      }
    }
    if (column.category === "spatial" && typeof val === "string") {
      if (operator !== "eq" && operator !== "neq") {
        return null;
      }
      const { wkt, srid } = parseMssqlSpatialInput(
        val,
        baseTypeName(column.nativeType) as "geometry" | "geography",
      );
      const sqlOp = operator === "neq" ? "<>" : "=";
      const wktComparison = `${col}.ToString() ${sqlOp} ?`;
      const spatialComparison =
        srid === null
          ? wktComparison
          : operator === "neq"
            ? `(${col}.STSrid <> ${srid} OR ${wktComparison})`
            : `${col}.STSrid = ${srid} AND ${wktComparison}`;
      return {
        sql: spatialComparison,
        params: [wkt],
      };
    }
    if (
      column.category === "float" &&
      hasNumericFilterOperands(operator, val)
    ) {
      const single = mssqlSinglePrecisionFilterType(column.nativeType);
      const filter = this.buildOperandFilter(col, operator, val, (raw) => {
        const value = Number(raw);
        const stored = singlePrecisionFilterNumber(value);
        // A number no real can hold would overflow the cast.
        return single && Math.fround(stored) === stored
          ? { sql: `CAST(? AS ${single})`, value }
          : { sql: "?", value };
      });
      if (filter) return filter;
    }
    if (isNumeric && Array.isArray(val)) {
      return {
        sql: `${col} BETWEEN ${mssqlNumericParamExpr(column, val[0])} AND ${mssqlNumericParamExpr(column, val[1])}`,
        params: [
          mssqlNumericFilterParam(column, val[0]),
          mssqlNumericFilterParam(column, val[1]),
        ],
      };
    }
    if (isNumeric && typeof val === "string") {
      if (operator === "in") {
        const tokens = splitSqlFilterList(val);
        const parts = tokens.map((part) =>
          mssqlNumericFilterParam(column, part),
        );
        return {
          sql: `${col} IN (${tokens.map((part) => mssqlNumericParamExpr(column, part)).join(", ")})`,
          params: parts,
        };
      }
      if (!Number.isNaN(Number(val)) && val !== "") {
        const sqlOp = this.sqlOperator(operator);
        return {
          sql: `${col} ${sqlOp} ${mssqlNumericParamExpr(column, val)}`,
          params: [mssqlNumericFilterParam(column, val)],
        };
      }
    }
    if (column.category === "date") {
      const v = typeof val === "string" ? val : val[0];
      if (Array.isArray(val)) {
        return {
          sql: `${col} BETWEEN CAST(? AS date) AND CAST(? AS date)`,
          params: [val[0], val[1]],
        };
      }
      if (operator === "in") {
        const parts = splitSqlFilterList(v);
        return {
          sql: `${col} IN (${parts.map(() => "CAST(? AS date)").join(", ")})`,
          params: parts,
        };
      }
      if (isComparisonFilterOperator(operator)) {
        const sqlOp = operator === "neq" ? "<>" : this.sqlOperator(operator);
        return {
          sql: `${col} ${sqlOp} CAST(? AS date)`,
          params: [v],
        };
      }
      return {
        sql: `CONVERT(CHAR(10), ${col}, 23) LIKE ?`,
        params: [`%${v}%`],
      };
    }
    if (column.category === "time") {
      const v = typeof val === "string" ? val : val[0];
      if (Array.isArray(val)) {
        return {
          sql: `CAST(${col} AS time) BETWEEN CAST(? AS time) AND CAST(? AS time)`,
          params: [val[0], val[1]],
        };
      }
      if (operator === "in") {
        const parts = splitSqlFilterList(v);
        return {
          sql: `CAST(${col} AS time) IN (${parts.map(() => "CAST(? AS time)").join(", ")})`,
          params: parts,
        };
      }
      if (isComparisonFilterOperator(operator)) {
        if (operator === "eq" || operator === "neq") {
          const diffUpperBound = mssqlDisplayedTemporalDiffUpperBound(v);
          if (diffUpperBound !== null) {
            const diffExpr = `DATEDIFF(millisecond, CAST(? AS time), CAST(${col} AS time))`;
            const rangeExpr = `${diffExpr} BETWEEN 0 AND ?`;
            return {
              sql: operator === "neq" ? `NOT (${rangeExpr})` : rangeExpr,
              params: [v, diffUpperBound],
            };
          }
        }
        const sqlOp = operator === "neq" ? "<>" : this.sqlOperator(operator);
        return {
          sql: `CAST(${col} AS time) ${sqlOp} CAST(? AS time)`,
          params: [v],
        };
      }
      return {
        sql: `CONVERT(VARCHAR(16), CAST(${col} AS time(7))) LIKE ?`,
        params: [`%${v}%`],
      };
    }
    if (this.isDatetimeWithTime(column.nativeType)) {
      const v = typeof val === "string" ? val : val[0];
      const isDateTimeOffset =
        baseTypeName(column.nativeType) === "datetimeoffset";
      const datetimeFilterLiteral = (raw: string) =>
        languageNeutralMssqlDatetimeLiteral(
          normalizeDatetimeLiteral(raw),
          column.nativeType,
        );
      if (Array.isArray(val)) {
        return {
          sql: `${col} BETWEEN ? AND ?`,
          params: [
            datetimeFilterLiteral(val[0]),
            datetimeFilterLiteral(val[1]),
          ],
        };
      }
      if (operator === "in") {
        const parts = splitSqlFilterList(v).map(datetimeFilterLiteral);
        return {
          sql: `${col} IN (${parts.map(() => "?").join(", ")})`,
          params: parts,
        };
      }
      if (isComparisonFilterOperator(operator)) {
        if (operator === "eq" || operator === "neq") {
          const normalizedValue = datetimeFilterLiteral(v);
          const baseType = baseTypeName(column.nativeType);
          if (baseType === "datetime" || baseType === "smalldatetime") {
            const comparisonExpr = `${col} ${operator === "neq" ? "<>" : "="} CAST(? AS ${baseType})`;
            return {
              sql: comparisonExpr,
              params: [normalizedValue],
            };
          }
          const diffUpperBound = mssqlDisplayedTemporalDiffUpperBound(v);
          if (isDateTimeOffset && diffUpperBound === null) {
            const comparisonExpr = `${col} ${operator === "neq" ? "<>" : "="} CAST(? AS datetimeoffset(7))`;
            return {
              sql: comparisonExpr,
              params: [normalizedValue],
            };
          }
          if (diffUpperBound !== null) {
            const castType =
              baseTypeName(column.nativeType) === "datetimeoffset"
                ? "datetimeoffset(7)"
                : "datetime2(7)";
            const startExpr = `CAST(? AS ${castType})`;
            const rangeExpr = `${col} >= ${startExpr} AND ${col} <= DATEADD(nanosecond, ?, ${startExpr})`;
            return {
              sql: operator === "neq" ? `NOT (${rangeExpr})` : rangeExpr,
              params: [
                normalizedValue,
                (diffUpperBound + 1) * 1_000_000 - 100,
                normalizedValue,
              ],
            };
          }
        }
        const sqlOp = operator === "neq" ? "<>" : this.sqlOperator(operator);
        return {
          sql: `${col} ${sqlOp} ?`,
          params: [datetimeFilterLiteral(v)],
        };
      }
      if (isDateTimeOffset) {
        const normalizedExpr = `REPLACE(REPLACE(REPLACE(CONVERT(VARCHAR(40), ${col}, 127), 'Z', '+00:00'), ' +', '+'), ' -', '-')`;
        return {
          sql: `${normalizedExpr} LIKE ?`,
          params: [`%${datetimeOffsetSearchLiteral(v)}%`],
        };
      }
      return {
        sql: `CONVERT(VARCHAR(33), ${col}, 126) LIKE ?`,
        params: [`%${temporalSearchLiteral(v)}%`],
      };
    }
    if (operator === "between" && Array.isArray(val)) {
      return { sql: `${col} BETWEEN ? AND ?`, params: [val[0], val[1]] };
    }
    if (operator === "in" && typeof val === "string") {
      const parts = splitSqlFilterList(val);
      return {
        sql: `${col} IN (${parts.map((part) => mssqlTextParamExpr(column, part)).join(", ")})`,
        params: parts,
      };
    }
    const v = typeof val === "string" ? val : val[0];
    if (operator === "like" || operator === "ilike") {
      const pattern = mssqlLiteralContainsPattern(v);
      if (pattern.length > MSSQL_LIKE_MAX_NVARCHAR_CHARS) {
        return mssqlCharindexContains(col, v);
      }
      return {
        sql: `CAST(${col} AS NVARCHAR(MAX)) LIKE ? ESCAPE '!'`,
        params: [pattern],
      };
    }
    if (operator === "eq" || operator === "neq") {
      const sqlOp = operator === "neq" ? "<>" : "=";
      return {
        sql: `${col} ${sqlOp} ${mssqlTextParamExpr(column, v)}`,
        params: [v],
      };
    }
    return {
      sql: `CAST(${col} AS NVARCHAR(MAX)) LIKE ?`,
      params: [`%${v}%`],
    };
  }
}
