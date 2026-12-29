import type { MssqlSqlVariantRowIdentity } from "../../shared/mssqlSqlVariantRowIdentity";
import type { MySQLTimestampRowIdentity } from "../../shared/mysqlTimestampRowIdentity";
import type { OracleTemporalRowIdentity } from "../../shared/oracleTemporalRowIdentity";
import type { PostgresArrayRowIdentity } from "../../shared/postgresArrayRowIdentity";
import type { PostgresIntervalRowIdentity } from "../../shared/postgresIntervalRowIdentity";
import type { SqlDeleteObservation } from "../../shared/sqlDeleteObservation";
import type { SQLiteRowIdentity } from "../../shared/sqliteRowIdentity";
import type { ApplyResultPayload } from "../../shared/webviewContracts";
import type { SQLiteAttachmentTarget } from "../dbDrivers/sqliteAttachmentTarget";
import type {
  ColumnTypeMeta,
  IDBDriver,
  MongoValueTypeHint,
  MutationSqlExpression,
  NoSqlDeleteObservation,
  PreparedObservedDelete,
  TransactionOperation,
  TransactionVerification,
} from "../dbDrivers/types";

export interface SortConfig {
  column: string;
  direction: "asc" | "desc";
}

export interface TablePageReadOptions {
  skipCount?: boolean;
  signal?: AbortSignal;
  assertExportSession?: () => void;
  observeSqlDelete?: boolean;
  conflictRefresh?: boolean;
  browsingSnapshot?: AbortSignal;
}

export interface TablePage {
  columns: ColumnTypeMeta[];
  rows: Record<string, unknown>[];
  rowUpdateBlockReasons?: Array<string | null>;
  mongoIdTypes?: Array<"objectId" | "string" | null>;
  mongoRowMutationBlockReason?: string;
  mongoValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  rowValueTypes?: Array<Record<string, MongoValueTypeHint>>;
  sqliteRowIdentities?: SQLiteRowIdentity[];
  postgresArrayRowIdentities?: PostgresArrayRowIdentity[];
  postgresIntervalRowIdentities?: PostgresIntervalRowIdentity[];
  mysqlTimestampRowIdentities?: MySQLTimestampRowIdentity[];
  mssqlSqlVariantRowIdentities?: MssqlSqlVariantRowIdentity[];
  oracleTemporalRowIdentities?: OracleTemporalRowIdentity[];
  sqlDeleteObservations?: Array<SqlDeleteObservation | null>;
  noSqlDeleteObservations?: Array<NoSqlDeleteObservation | null>;
  totalCount: number;
  totalCountIsLowerBound?: boolean;
  totalCountFromCache?: boolean;
  uniqueOrder?: boolean;
  omittedBinaryKeys?: boolean;
  executionTimeMs?: number;
}

export interface RowUpdate {
  primaryKeys: Record<string, unknown>;
  changes: Record<string, unknown>;
  originalValues?: Record<string, unknown>;
  originalTypes?: Record<string, MongoValueTypeHint>;
}

export type ApplyResult = ApplyResultPayload;

interface PreparedMutationPlan {
  connectionId: string;
  database: string;
  schema: string;
  table: string;
  sqliteAttachmentTarget?: SQLiteAttachmentTarget;
  mode?: "sql" | "driver";
}

export interface PreparedInsertPlan extends PreparedMutationPlan {
  values?: Record<string, unknown>;
  operation: TransactionOperation;
  previewStatements: string[];
  verificationCriteria: Record<string, unknown> | null;
  verification?: TransactionVerification;
}

export interface PreparedDeletePlan extends PreparedMutationPlan {
  executionMode: "sequential" | "transaction";
  primaryKeyValuesList?: Record<string, unknown>[];
  observedDelete?: { driver: IDBDriver; plan: PreparedObservedDelete };
  rowIdentities?: Record<string, unknown>[];
  operations: TransactionOperation[];
  previewStatements: string[];
  verificationCriteriaList: Record<string, unknown>[];
  sqlTableReference?: string;
}

export interface VerificationTarget {
  rowIndex: number;
  primaryKeys: Record<string, unknown>;
  keyEdited?: true;
  writtenKeyComparisons?: Record<string, MutationSqlExpression>;
  capturedIdentity?: {
    columns: ColumnTypeMeta[];
    operationIndex: number;
    sqlite: boolean;
    sqliteNullKeyColumns?: string[];
    oracle?: boolean;
    /** Also compared with the written value: the captured text uses no index. */
    writtenColumns?: string[];
    /** NULL is returned for a key that is not the requested one. */
    onlyRequested?: true;
  };
  /** The key before the edit. A row that still has it was not the one renamed. */
  replacedKey?: Record<string, unknown>;
  values: Array<{
    column: ColumnTypeMeta;
    expectedValue: unknown;
    originalValue?: unknown;
  }>;
}

export interface PreparedApplyPlan extends PreparedMutationPlan {
  cols: ColumnTypeMeta[];
  updates: RowUpdate[];
  operations: TransactionOperation[];
  previewStatements: string[];
  skippedRows: number[];
  verificationTargets: VerificationTarget[];
}

export type PreparedApplyPlanResult =
  | {
      executable: false;
      result: ApplyResult;
    }
  | {
      executable: true;
      plan: PreparedApplyPlan;
    };

export interface TableColumnsProvider {
  getColumns(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]>;
}
