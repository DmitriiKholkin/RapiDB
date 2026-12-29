import oracledb from "oracledb";
import type { DdlOnlyDbObjectKind } from "../../shared/dbObjectKinds";
import {
  isOracleSignedTemporalText,
  isOracleTemporalPrimaryKeyValue,
} from "../../shared/oracleTemporalRowIdentity";
import type { OperationCancellationContext } from "../../shared/safetyContracts";
import { TEMPORARY_TABLE_WRITE_REASON } from "../../shared/tableTypes";
import type { QueryResultSet } from "../../shared/webviewContracts";
import type { ConnectionConfig } from "../connectionManager";
import { getSshTcpForwardTransport } from "../driverRuntimeConfig";
import {
  classifyConnectionLoss,
  isOracleListenerBusy,
} from "../utils/connectionLoss";
import { isValidDateOnly } from "../utils/dateUtils";
import { normalizeUnknownError } from "../utils/errorHandling";
import {
  canonicalizeJsonNumericValues,
  isRawNumberToken,
  parseJsonPreservingRawNumbers,
} from "../utils/jsonCanonical";
import {
  bindOracleRead,
  OracleReadBindingError,
  type OracleReadQuery,
  quoteOracleReadName,
} from "../utils/oracleReadBinding";
import { singleReadOnlySelect } from "../utils/singleReadOnlySelect";
import {
  oracleAlternativeQuoteEnd,
  type SqlCapToken,
  scanSqlForCap,
} from "../utils/sqlStatementScan";
import {
  assertFilterBetweenOrder,
  BaseDBDriver,
  DATETIME_FILTER_FORMAT,
  formatDatetimeForDisplay,
  invalidTypedFilterValueError,
  isComparisonFilterOperator,
  isHexLike,
  isTemporalCategory,
  normalizeSqlDatetimeOffsetSpacing,
} from "./BaseDBDriver";
import { BoundedQueryRows, queryCollectionLimit } from "./boundedQueryRows";
import { type ErdRelationRow, groupErdRelations } from "./erdRelations";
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
  MutationNotExecutedError,
  mutationNotSent,
} from "./mutationExecutionState";
import { exactOracleDateText, plainOracleValue } from "./oracleExactDates";
import { exactOracleJsonText } from "./oracleExactJson";
import {
  oracleTemporalIdentityComparison,
  oracleTemporalIdentityKind,
  oracleTemporalIdentityProjection,
} from "./oracleTemporalIdentity";
import {
  isServerReportedQueryError,
  markQueryNoEffect,
  markQueryNotSent,
  withReportedQueryError,
} from "./queryErrorOutcome";
import { markRequestRefusal } from "./requestRefusal";
import { splitSqlFilterList } from "./sqlFilterPrelude";
import {
  indexedPlaceholderOffsets,
  replaceIndexedPlaceholders,
} from "./sqlPlaceholders";
import {
  escapeSqlPreviewStringLiteral,
  formatHexSqlPreviewLiteral,
  formatSqlPreviewStringLiteral,
} from "./sqlPreviewLiterals";
import {
  type DriverTimeoutSettingsProvider,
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
  ForeignKeyMeta,
  IndexMeta,
  MutationSqlExpression,
  PaginationResult,
  PersistedEditCheckOptions,
  PersistedEditCheckResult,
  QueryColumnMeta,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableInfo,
  TableSource,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  assertTransactionAffectedRows,
  DATETIME_SQL_RE,
  GENERATED_TABLE_READ,
  GuardedDeleteConflictError,
  groupCatalogRows,
  REUSABLE_TABLE_COLUMN,
  resolveFilterOperators,
  TABLE_PROJECTION,
  TABLE_SOURCE,
} from "./types";

const ORACLE_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: [
    "table",
    "view",
    "materializedView",
    "function",
    "procedure",
    "sequence",
    "type",
  ],
  tableSections: {
    columns: "supported",
    constraints: "supported",
    indexes: "supported",
    triggers: "supported",
  },
  tableSectionOverridesByObjectKind: {
    view: {
      constraints: "not_applicable",
      indexes: "not_applicable",
    },
    materializedView: {
      constraints: "not_applicable",
      triggers: "not_applicable",
    },
  },
};

function oracleFullType(
  dataType: string,
  dataPrecision: number | null,
  dataScale: number | null,
  dataLength: number,
  charLength: number | null = null,
  charUsed: string | null = null,
): string {
  const trimmedType = dataType.trim();
  const normalizedType = trimmedType.toUpperCase();
  if (["NCHAR", "NVARCHAR2"].includes(normalizedType)) {
    return `${trimmedType}(${charLength ?? dataLength})`;
  }
  if (["CHAR", "VARCHAR2"].includes(normalizedType)) {
    const usesCharacterLength = charUsed === "C";
    const length = usesCharacterLength
      ? (charLength ?? dataLength)
      : dataLength;
    const lengthSemantics = usesCharacterLength
      ? " CHAR"
      : charUsed === "B"
        ? " BYTE"
        : "";
    return `${trimmedType}(${length}${lengthSemantics})`;
  }
  if (normalizedType === "NUMBER") {
    if (dataPrecision !== null && dataScale !== null) {
      return `NUMBER(${dataPrecision},${dataScale})`;
    }
    if (dataPrecision !== null) {
      return `NUMBER(${dataPrecision})`;
    }
    if (dataScale !== null) {
      return `NUMBER(*,${dataScale})`;
    }
    return "NUMBER";
  }
  if (normalizedType === "FLOAT") {
    return dataPrecision !== null ? `FLOAT(${dataPrecision})` : "FLOAT";
  }
  if (normalizedType === "RAW") {
    return `${trimmedType}(${dataLength})`;
  }
  return trimmedType;
}
oracledb.fetchAsString = [oracledb.CLOB];
oracledb.fetchAsBuffer = [oracledb.BLOB];
const pad2 = (n: number) => String(n).padStart(2, "0");
const ORACLE_DDL_TRANSFORM_BLOCK = `
BEGIN
  DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'PRETTY', TRUE);
  DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'SQLTERMINATOR', TRUE);
  DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'STORAGE', FALSE);
  DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'TABLESPACE', FALSE);
  DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'SEGMENT_ATTRIBUTES', FALSE);
  DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'CONSTRAINTS_AS_ALTER', FALSE);
END;`;
const ORACLE_DDL_TRANSFORM_RESET =
  "BEGIN DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'DEFAULT', TRUE); END;";
const ORACLE_SESSION_SETUP =
  "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6' " +
  "NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM' NLS_NUMERIC_CHARACTERS = '.,'";
// The same setup, which also reads in its round trip which plain table a name
// stands for (NULL: not plain, or no proof). Cached columns do not show that a
// table has become a view or got a virtual column or a policy, which can run
// user code. The same answer before and after a read proves that no DDL came in
// between: RENAME and FLASHBACK TABLE keep the OBJECT_ID but set LAST_DDL_TIME,
// which has whole seconds, so a table changed just now gives no proof. The
// margin above one second is for clocks of RAC nodes.
// User code may also have left the session in DBMS_FLASHBACK mode, where the
// dictionary shows the past: SET TRANSACTION then fails with ORA-08182. Not
// seen: a policy (DBMS_RLS) added and dropped again between two checks.
const ORACLE_CHECKED_SESSION_SETUP = `
DECLARE
  FUNCTION plain_table(p_owner VARCHAR2, p_name VARCHAR2) RETURN VARCHAR2 IS
    found VARCHAR2(100);
  BEGIN
    SELECT object_id || ':' || TO_CHAR(last_ddl_time, 'YYYYMMDDHH24MISS')
      INTO found FROM SYS.ALL_OBJECTS
     WHERE owner = p_owner AND object_name = p_name AND object_type = 'TABLE'
       AND last_ddl_time < SYSDATE - 2 / 86400
       AND EXISTS (SELECT 1 FROM SYS.ALL_TABLES
                    WHERE owner = p_owner AND table_name = p_name)
       AND NOT EXISTS (SELECT 1 FROM SYS.ALL_TAB_COLS
                        WHERE owner = p_owner AND table_name = p_name
                          AND (virtual_column = 'YES' OR data_type_owner IS NOT NULL))
       AND NOT EXISTS (SELECT 1 FROM SYS.ALL_POLICIES
                        WHERE object_owner = p_owner AND object_name = p_name);
    RETURN found;
  EXCEPTION WHEN OTHERS THEN RETURN NULL;
  END;
BEGIN
  BEGIN
    SET TRANSACTION READ WRITE;
    ROLLBACK;
  EXCEPTION WHEN OTHERS THEN IF SQLCODE = -8182 THEN RAISE; END IF;
  END;
  EXECUTE IMMEDIATE '${ORACLE_SESSION_SETUP.replace(/'/g, "''")}';
  IF :lastName IS NOT NULL THEN :last := plain_table(:lastOwner, :lastName); END IF;
  IF :name IS NOT NULL THEN :plain := plain_table(:owner, :name); END IF;
  IF :writeName IS NOT NULL THEN
    BEGIN
      SELECT MAX(temporary) INTO :temporary FROM SYS.ALL_TABLES
       WHERE owner = :writeOwner AND table_name = :writeName;
    EXCEPTION WHEN OTHERS THEN NULL;
    END;
  END IF;
END;`;
// As the pool's poolTimeout: a session opened ahead closes unused after it.
const ORACLE_IDLE_SESSION_SECONDS = 120;
const ORACLE_INTERVAL_DS_NANOS_PER_SECOND = 1000000000n;
const ORACLE_MAX_RETAINED_RESULT_SETS = 100;
const ORACLE_MAX_RETAINED_RESULT_COLUMNS = 4096;
const ORACLE_INTERVAL_DS_NANOS_PER_MINUTE =
  60n * ORACLE_INTERVAL_DS_NANOS_PER_SECOND;
const ORACLE_INTERVAL_DS_NANOS_PER_HOUR =
  60n * ORACLE_INTERVAL_DS_NANOS_PER_MINUTE;
const ORACLE_INTERVAL_DS_NANOS_PER_DAY =
  24n * ORACLE_INTERVAL_DS_NANOS_PER_HOUR;
const ORACLE_MAX_SAFE_INTEGER = BigInt(Number.MAX_SAFE_INTEGER);
const ORACLE_MIN_SAFE_INTEGER = BigInt(Number.MIN_SAFE_INTEGER);
const ORACLE_PREVIEW_LITERAL_CHUNK_SIZE = 500;
type OracleScriptWork = "none" | "maybe" | "some";
function moreOracleScriptWork(
  a: OracleScriptWork,
  b: OracleScriptWork,
): OracleScriptWork {
  return a === "some" || b === "some"
    ? "some"
    : a === "maybe" || b === "maybe"
      ? "maybe"
      : "none";
}
function isOracleConditionalDdl(tokens: readonly SqlCapToken[]): boolean {
  const words = tokens
    .slice(0, 10)
    .map((token) =>
      token.kind === "word" && token.depth === 0
        ? token.text.toUpperCase()
        : "",
    );
  return words.some(
    (word, index) =>
      word === "IF" &&
      (words[index + 1] === "EXISTS" ||
        (words[index + 1] === "NOT" && words[index + 2] === "EXISTS")),
  );
}
// Not ORA-00902: Oracle 23ai raises it before the commit for `(X 123)`, after it for `(X NOSUCHTYPE)`.
const ORACLE_DDL_PARSE_ERRORS = new Set([
  900, 901, 905, 906, 907, 911, 922, 933, 936, 940, 950, 1735, 3049, 3050,
]);
const ORACLE_DDL_RUN_ERRORS = new Set([
  942, 955, 1031, 1408, 1418, 1430, 1442, 1451, 1918, 2260, 2261, 2264, 2289,
  2443, 4043,
]);
function oracleSavepointName(tokens: SqlCapToken[]): string | undefined {
  const [first, second] = tokens;
  const token =
    first?.kind === "word" &&
    first.text.toUpperCase() === "SAVEPOINT" &&
    second !== undefined
      ? second
      : first;
  if (token?.kind === "quoted") return token.text.slice(1, -1);
  return token?.kind === "word" ? token.text.toUpperCase() : undefined;
}
/** Makes the pool close this session when it is released. */
function refuseOracleSessionReuse(connection: oracledb.Connection): void {
  // node-oracledb 6.10 ThinConnectionImpl.close ignores options.drop.
  // Fail its pool retention check so release still accounts for the lease
  // and schedules the physical logoff instead of recycling session state.
  const impl = (
    connection as unknown as {
      _impl?: { isHealthy(): boolean };
    }
  )._impl;
  if (connection.thin && impl?.isHealthy) impl.isHealthy = () => false;
}
/** The physical session, the same object at each checkout from the pool. */
function oracleSession(connection: oracledb.Connection): object | undefined {
  return (connection as unknown as { _impl?: object })._impl;
}
function dropOracleConnection(connection: oracledb.Connection): Promise<void> {
  refuseOracleSessionReuse(connection);
  return connection.close({ drop: true });
}

function isOracleInvalidIdentifierError(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }
  const message = error.message.toUpperCase();
  return (
    message.includes("ORA-00904") || message.includes("INVALID IDENTIFIER")
  );
}
function normalizeOracleNumberValue(
  value: unknown,
  metaData: Pick<oracledb.Metadata<unknown>, "scale">,
): string | number | null {
  if (value === null) {
    return null;
  }
  if (typeof value !== "string") {
    return typeof value === "number" && Number.isFinite(value) ? value : null;
  }
  const trimmed = value.trim();
  if (trimmed === "") {
    return value;
  }
  if (metaData.scale === 0 && /^[+-]?\d+$/.test(trimmed)) {
    try {
      const parsed = BigInt(trimmed);
      if (
        parsed >= ORACLE_MIN_SAFE_INTEGER &&
        parsed <= ORACLE_MAX_SAFE_INTEGER
      ) {
        return Number(trimmed);
      }
    } catch {
      return trimmed;
    }
  }
  if (typeof metaData.scale === "number" && metaData.scale > 0) {
    if (!/[eE]/.test(trimmed)) {
      const sign = /^[+-]/.test(trimmed) ? trimmed[0] : "";
      const unsigned = sign ? trimmed.slice(1) : trimmed;
      const [integerPart, fractionPart = ""] = unsigned.split(".");
      return `${sign}${integerPart === "" ? "0" : integerPart}.${fractionPart.padEnd(metaData.scale, "0")}`;
    }
  }
  return trimmed.replace(/^([+-]?)\./, (_match, sign: string) => `${sign}0.`);
}
const ORACLE_MAX_SQL_STRING_BIND_BYTES = 4000;
const ORACLE_MAX_SQL_RAW_BIND_BYTES = 2000;
const ORACLE_TYPED_BIND_TYPES = new Set<unknown>([
  oracledb.DB_TYPE_CLOB,
  oracledb.DB_TYPE_NCLOB,
  oracledb.DB_TYPE_BLOB,
  oracledb.DB_TYPE_CHAR,
  oracledb.DB_TYPE_NCHAR,
  oracledb.DB_TYPE_NVARCHAR,
]);
interface OracleTypedBind {
  type: oracledb.DbType;
  val: unknown;
}
function isOracleTypedBind(value: unknown): value is OracleTypedBind {
  return (
    !!value &&
    typeof value === "object" &&
    "val" in value &&
    ORACLE_TYPED_BIND_TYPES.has((value as { type?: unknown }).type)
  );
}
function unwrapOracleTypedBind(value: unknown): unknown {
  return isOracleTypedBind(value) ? value.val : value;
}
function isOracleNationalCharacterType(nativeType: string): boolean {
  return ["NCHAR", "NVARCHAR2", "NCLOB"].includes(oracleTypeName(nativeType));
}
function oracleBindValue(value: unknown, nativeType: string): unknown {
  const raw = unwrapOracleTypedBind(value);
  const type = oracleTypeName(nativeType);
  if (Buffer.isBuffer(raw)) {
    return type === "BLOB" && raw.length > ORACLE_MAX_SQL_RAW_BIND_BYTES
      ? { type: oracledb.DB_TYPE_BLOB, val: raw }
      : raw;
  }
  if (typeof raw !== "string") {
    return raw;
  }
  if (type === "NCHAR") {
    return { type: oracledb.DB_TYPE_NCHAR, val: raw };
  }
  if (type === "NVARCHAR2" || type === "NCLOB") {
    return {
      type:
        type === "NCLOB" &&
        Buffer.byteLength(raw, "utf16le") > ORACLE_MAX_SQL_STRING_BIND_BYTES
          ? oracledb.DB_TYPE_NCLOB
          : oracledb.DB_TYPE_NVARCHAR,
      val: raw,
    };
  }
  return raw.length * 3 > ORACLE_MAX_SQL_STRING_BIND_BYTES
    ? { type: oracledb.DB_TYPE_CLOB, val: raw }
    : raw;
}

function oracleQueryColumnMeta<T>(
  metadata: oracledb.Metadata<T>,
): QueryColumnMeta {
  if (metadata.dbType === oracledb.DB_TYPE_NUMBER) {
    return { category: "decimal" };
  }
  if (
    metadata.dbType === oracledb.DB_TYPE_BINARY_FLOAT ||
    metadata.dbType === oracledb.DB_TYPE_BINARY_DOUBLE
  ) {
    return { category: "float" };
  }
  // As the projection of the same types marks them.
  if (
    metadata.dbType === oracledb.DB_TYPE_DATE ||
    metadata.dbType === oracledb.DB_TYPE_TIMESTAMP ||
    metadata.dbType === oracledb.DB_TYPE_TIMESTAMP_LTZ
  ) {
    return { category: "datetime" };
  }
  return { category: null };
}
function oracleFloatPrecision(nativeType?: string): number | null {
  if (!nativeType) return null;
  const normalized = nativeType.toUpperCase().trim();
  if (normalized === "BINARY_FLOAT") return 7;
  if (normalized === "BINARY_DOUBLE") return 15;
  const match = /^FLOAT(?:\((\d+)\))?$/.exec(normalized);
  if (!match?.[1]) return null;
  const precision = Number.parseInt(match[1], 10);
  if (precision <= 24) return 7;
  if (precision <= 53) return 15;
  if (precision < 126) return Math.ceil(precision * 0.30103);
  return null;
}
/** NaN or ±Infinity, as the grid shows them, for BINARY_FLOAT/BINARY_DOUBLE; else null. */
function oracleBinaryFloatNonFiniteInput(
  value: unknown,
  nativeType: string,
): number | null {
  const type = oracleTypeName(nativeType);
  if (type !== "BINARY_DOUBLE" && type !== "BINARY_FLOAT") return null;
  if (typeof value === "number") return Number.isFinite(value) ? null : value;
  if (typeof value !== "string") return null;
  const match = /^\s*(?:NaN|([+-]?)Infinity)\s*$/.exec(value);
  if (!match) return null;
  if (match[1] === undefined) return Number.NaN;
  return match[1] === "-" ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
}
function normalizeOracleFloatValue(value: unknown): string | null {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return null;
  }
  return value.toString();
}
/**
 * A filter number as the column would store it, so that every operator agrees
 * with the value shown. FLOAT(p) is a decimal NUMBER that Oracle rounds to p
 * binary digits; a number beyond NUMBER's range is compared as a double.
 */
function oracleFloatFilterOperand(
  raw: string,
  nativeType: string,
  paramIndex: number,
): { sql: string; param: unknown } {
  const number = Number(raw);
  const type = oracleTypeName(nativeType);
  const magnitude = Math.abs(number);
  if (
    type === "FLOAT" &&
    (magnitude === 0 || (magnitude >= 1e-130 && magnitude < 1e126))
  ) {
    const precision = /\(\s*\d+\s*\)/.exec(nativeType)?.[0] ?? "";
    return { sql: `CAST(:${paramIndex} AS FLOAT${precision})`, param: raw };
  }
  let stored = number;
  if (type === "BINARY_FLOAT") {
    const single = Math.fround(number);
    // A number that BINARY_FLOAT cannot hold equals no stored value.
    if (Number.isFinite(single) && (single !== 0 || number === 0))
      stored = single;
  }
  return {
    sql: `:${paramIndex}`,
    // Oracle orders a negative zero below zero, so none is sent.
    param: { type: oracledb.DB_TYPE_BINARY_DOUBLE, val: stored + 0 },
  };
}
function toOracleDdlText(value: string | Buffer | null): string | null {
  if (typeof value === "string") {
    const text = value.trim();
    return text ? text : null;
  }
  if (Buffer.isBuffer(value)) {
    const text = value.toString("utf8").trim();
    return text ? text : null;
  }
  return null;
}
function oracleTimestampPreviewLiteral(value: Date): string {
  const year = value.getUTCFullYear();
  const month = pad2(value.getUTCMonth() + 1);
  const day = pad2(value.getUTCDate());
  const hours = pad2(value.getUTCHours());
  const minutes = pad2(value.getUTCMinutes());
  const seconds = pad2(value.getUTCSeconds());
  const milliseconds = value.getUTCMilliseconds();
  const fraction =
    milliseconds > 0
      ? `.${String(milliseconds).padStart(3, "0").replace(/0+$/, "")}`
      : "";
  return `TIMESTAMP '${year}-${month}-${day} ${hours}:${minutes}:${seconds}${fraction}'`;
}
function oracleTimestampPreviewText(value: Date, useUtc: boolean): string {
  const year = useUtc ? value.getUTCFullYear() : value.getFullYear();
  const month = pad2((useUtc ? value.getUTCMonth() : value.getMonth()) + 1);
  const day = pad2(useUtc ? value.getUTCDate() : value.getDate());
  const hours = pad2(useUtc ? value.getUTCHours() : value.getHours());
  const minutes = pad2(useUtc ? value.getUTCMinutes() : value.getMinutes());
  const seconds = pad2(useUtc ? value.getUTCSeconds() : value.getSeconds());
  const milliseconds = useUtc
    ? value.getUTCMilliseconds()
    : value.getMilliseconds();
  const fraction =
    milliseconds > 0
      ? `.${String(milliseconds).padStart(3, "0").replace(/0+$/, "")}`
      : "";
  return `${year}-${month}-${day} ${hours}:${minutes}:${seconds}${fraction}`;
}
function splitOraclePreviewLiteral(value: string): string[] {
  const characters = Array.from(value);
  if (characters.length === 0) {
    return [""];
  }
  const chunks: string[] = [];
  for (
    let index = 0;
    index < characters.length;
    index += ORACLE_PREVIEW_LITERAL_CHUNK_SIZE
  ) {
    chunks.push(
      characters
        .slice(index, index + ORACLE_PREVIEW_LITERAL_CHUNK_SIZE)
        .join(""),
    );
  }
  return chunks;
}
function formatOracleLobPreviewExpression(
  value: string,
  options: {
    converter: "TO_CLOB" | "TO_NCLOB";
    useNationalCharacterSet?: boolean;
  },
): string {
  return splitOraclePreviewLiteral(value)
    .map(
      (chunk) =>
        `${options.converter}(${formatSqlPreviewStringLiteral(chunk, options.useNationalCharacterSet ? "N" : "")})`,
    )
    .join(" || ");
}
function formatOracleXmlPreviewExpression(value: string): string {
  return `XMLTYPE(${formatOracleLobPreviewExpression(value, { converter: "TO_CLOB" })})`;
}
function isUnavailableOracleDdl(ddl: string): boolean {
  return ddl.startsWith("-- ");
}
function readOracleIntervalPart(value: unknown, key: string): number | null {
  if (!value || typeof value !== "object") return null;
  const part = (value as Record<string, unknown>)[key];
  return typeof part === "number" && Number.isInteger(part) ? part : null;
}
function normalizeOracleIntervalYMValue(value: unknown): string | null {
  const years = readOracleIntervalPart(value, "years");
  const months = readOracleIntervalPart(value, "months");
  if (years === null || months === null) return null;
  const totalMonths = years * 12 + months;
  const negative = totalMonths < 0;
  const absMonths = Math.abs(totalMonths);
  const normalizedYears = Math.floor(absMonths / 12);
  const normalizedMonths = absMonths % 12;
  return `${negative ? "-" : ""}${normalizedYears}-${pad2(normalizedMonths)}`;
}
function normalizeOracleIntervalDSValue(value: unknown): string | null {
  const days = readOracleIntervalPart(value, "days");
  const hours = readOracleIntervalPart(value, "hours");
  const minutes = readOracleIntervalPart(value, "minutes");
  const seconds = readOracleIntervalPart(value, "seconds");
  const fseconds = readOracleIntervalPart(value, "fseconds");
  if (
    days === null ||
    hours === null ||
    minutes === null ||
    seconds === null ||
    fseconds === null
  ) {
    return null;
  }
  const totalNanos =
    BigInt(days) * ORACLE_INTERVAL_DS_NANOS_PER_DAY +
    BigInt(hours) * ORACLE_INTERVAL_DS_NANOS_PER_HOUR +
    BigInt(minutes) * ORACLE_INTERVAL_DS_NANOS_PER_MINUTE +
    BigInt(seconds) * ORACLE_INTERVAL_DS_NANOS_PER_SECOND +
    BigInt(fseconds);
  const negative = totalNanos < 0n;
  let remaining = negative ? -totalNanos : totalNanos;
  const normalizedDays = remaining / ORACLE_INTERVAL_DS_NANOS_PER_DAY;
  remaining %= ORACLE_INTERVAL_DS_NANOS_PER_DAY;
  const normalizedHours = remaining / ORACLE_INTERVAL_DS_NANOS_PER_HOUR;
  remaining %= ORACLE_INTERVAL_DS_NANOS_PER_HOUR;
  const normalizedMinutes = remaining / ORACLE_INTERVAL_DS_NANOS_PER_MINUTE;
  remaining %= ORACLE_INTERVAL_DS_NANOS_PER_MINUTE;
  const normalizedSeconds = remaining / ORACLE_INTERVAL_DS_NANOS_PER_SECOND;
  const normalizedFseconds = remaining % ORACLE_INTERVAL_DS_NANOS_PER_SECOND;
  const frac =
    normalizedFseconds > 0n
      ? `.${normalizedFseconds.toString().padStart(9, "0").replace(/0+$/, "")}`
      : "";
  return (
    `${negative ? "-" : ""}${normalizedDays.toString()} ` +
    `${pad2(Number(normalizedHours))}:${pad2(Number(normalizedMinutes))}:` +
    `${pad2(Number(normalizedSeconds))}${frac}`
  );
}
function normalizeOracleIntervalValue(value: unknown): string | null {
  return (
    normalizeOracleIntervalYMValue(value) ??
    normalizeOracleIntervalDSValue(value)
  );
}
function normalizeOracleXmlValue(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  return trimmed.replace(/>\s+</g, "><");
}
function oracleXmlFilterExpr(column: ColumnTypeMeta): string {
  const col = `"${column.name.replace(/"/g, '""')}"`;
  return `REGEXP_REPLACE(XMLSERIALIZE(CONTENT ${col} AS CLOB), '>\\s+<', '><')`;
}
type OracleLobLike = {
  getData?: () => Promise<string | Buffer | null>;
  destroy?: () => void;
  close?: () => Promise<void>;
  once?: (event: "error", listener: () => void) => unknown;
};
function isOracleLobLike(value: unknown): value is OracleLobLike {
  return !!value && typeof value === "object";
}
const ORACLE_BFILE_PLACEHOLDER = "(BFILE)";
function releaseOracleBfile(value: unknown): unknown {
  if (value === null || value === undefined) return value;
  if (isOracleLobLike(value)) {
    try {
      if (typeof value.once === "function") value.once("error", () => {});
      if (typeof value.destroy === "function") {
        value.destroy();
      } else if (typeof value.close === "function") {
        value.close().catch(() => {});
      }
    } catch {}
  }
  return ORACLE_BFILE_PLACEHOLDER;
}
function oracleErrorMessage(error: unknown): string {
  if (error instanceof Error && error.message) {
    return error.message;
  }
  return String(error);
}
// A trigger or PL/SQL frame: its code may have committed an autonomous transaction.
function hasOraclePlsqlErrorStack(error: unknown): boolean {
  return /^ORA-(?:04088|06512):/m.test(oracleErrorMessage(error));
}
// A trigger that completed before the error leaves no frame in the error
// stack, yet it may have committed an autonomous transaction. Read after the
// rollback, in the transaction's own session.
async function oracleTransactionTriggerRisk(
  conn: oracledb.Connection,
  targets: readonly import("./types").TableMutationTarget[] | undefined,
  rowTriggersMayHaveFired: boolean,
): Promise<{
  risk: string | null;
  readFailed: false | "answered" | "unknown";
}> {
  const possibleWork = `may have run${rowTriggersMayHaveFired ? " before the error" : ""} and committed work in an autonomous transaction, which the rollback does not undo.`;
  if (!targets?.length) {
    return {
      risk: `RapiDB cannot tell which tables this transaction wrote, so a trigger ${possibleWork}`,
      readFailed: false,
    };
  }
  const checked = new Set<string>();
  for (const { schema, table, event } of targets) {
    const key = JSON.stringify([schema, table, event]);
    if (checked.has(key)) continue;
    checked.add(key);
    const name = `${schema}.${table}`;
    try {
      const result = await conn.execute(
        `SELECT 1 FROM all_triggers
         WHERE table_owner = :1 AND table_name = :2 AND status = 'ENABLED'
           AND INSTR(triggering_event, :3) > 0${
             rowTriggersMayHaveFired
               ? ""
               : " AND trigger_type NOT LIKE '%EACH ROW'"
} AND ROWNUM = 1`,
        [schema, table, event],
        { maxRows: 1 },
      );
      if (result.rows?.length) {
        return {
          risk: `Table ${name} has an enabled ${event} trigger, which ${possibleWork}`,
          readFailed: false,
        };
      }
    } catch (error) {
      return {
        risk: `RapiDB could not list the triggers of ${name} (${oracleErrorMessage(error)}); a trigger ${possibleWork}`,
        readFailed: isServerReportedQueryError(error) ? "answered" : "unknown",
      };
    }
  }
  return { risk: null, readFailed: false };
}

type OracleStructuredConstraintKind = "json" | "xml";

function parseOracleStructuredConstraintKind(
  expression: string | null | undefined,
): OracleStructuredConstraintKind | null {
  if (!expression) {
    return null;
  }
  const normalized = expression.toUpperCase();
  if (/\bIS\s+JSON\b/.test(normalized)) {
    return "json";
  }
  if (/\bIS\s+XML\b/.test(normalized)) {
    return "xml";
  }
  return null;
}

function parseOracleRoutineIdentity(value: string | undefined): {
  kind: "procedure" | "package";
} | null {
  if (!value) {
    return null;
  }

  const match = /^oracle:(procedure|package)$/i.exec(value.trim());
  if (!match) {
    return null;
  }

  return {
    kind: match[1].toLowerCase() as "procedure" | "package",
  };
}
function oracleNumberBind(value: unknown): unknown {
  // A plain bind refuses NaN and stores Infinity as NaN.
  if (typeof value === "number" && !Number.isFinite(value)) {
    return { type: oracledb.DB_TYPE_BINARY_DOUBLE, val: value };
  }
  if (typeof value !== "number" || value === 0) {
    return value;
  }
  const magnitude = Math.abs(value);
  return magnitude >= 1e126 || magnitude < 1e-130
    ? { type: oracledb.DB_TYPE_BINARY_DOUBLE, val: value }
    : value;
}

/** End of the comment that starts at `start`, or undefined when no comment starts there. */
function oracleCommentEnd(sql: string, start: number): number | undefined {
  const terminator = sql.startsWith("/*", start)
    ? "*/"
    : sql.startsWith("--", start)
      ? "\n"
      : undefined;
  if (terminator === undefined) return undefined;
  const end = sql.indexOf(terminator, start + 2);
  return end === -1 ? sql.length : end + terminator.length;
}

function replacePositionalParams(
  sql: string,
  params: unknown[],
): {
  sql: string;
  binds: unknown[];
} {
  let resultSql = "";
  let idx = 0;
  let i = 0;
  const len = sql.length;
  while (i < len) {
    const char = sql[i];
    const alternativeEnd = oracleAlternativeQuoteEnd(sql, i);
    if (alternativeEnd !== undefined) {
      resultSql += sql.slice(i, alternativeEnd);
      i = alternativeEnd;
      continue;
    }
    if (char === '"') {
      let end = i + 1;
      while (end < len) {
        if (sql[end++] === '"') {
          if (sql[end] !== '"') break;
          end++;
        }
      }
      resultSql += sql.slice(i, end);
      i = end;
      continue;
    }
    if (char === "'") {
      resultSql += char;
      i++;
      while (i < len) {
        if (sql[i] === "'" && sql[i + 1] === "'") {
          resultSql += "''";
          i += 2;
        } else if (sql[i] === "'") {
          resultSql += "'";
          i++;
          break;
        } else {
          resultSql += sql[i];
          i++;
        }
      }
      continue;
    }
    const commentEnd = oracleCommentEnd(sql, i);
    if (commentEnd !== undefined) {
      resultSql += sql.slice(i, commentEnd);
      i = commentEnd;
      continue;
    }
    if (char === "?") {
      idx++;
      resultSql += `:${idx}`;
      i++;
      continue;
    }
    resultSql += char;
    i++;
  }
  if (idx === 0) {
    return { sql, binds: params.map(oracleNumberBind) };
  }
  if (idx !== params.length) {
    throw new Error(
      `[RapiDB] Oracle parameter mismatch: SQL has ${idx} placeholder(s) but ${params.length} value(s) were supplied.`,
    );
  }
  return { sql: resultSql, binds: params.map(oracleNumberBind) };
}
function parseOracleNumberScale(nativeType: string): number | null {
  const match = /^NUMBER\s*\(\s*(?:\d+|\*)\s*,\s*(-?\d+)\s*\)$/i.exec(
    nativeType.trim(),
  );
  if (!match) return null;
  return Number(match[1]);
}
const ORACLE_ROWID_RE =
  /^(?:[A-Za-z0-9+/]{18}|[0-9A-Fa-f]{8}\.[0-9A-Fa-f]{4}\.[0-9A-Fa-f]{4})$/;
const ORACLE_LOGICAL_ROWID_RE = /^\*[A-Za-z0-9+/]+$/;
function oracleTypeName(nativeType: string): string {
  return nativeType
    .toUpperCase()
    .replace(/\s+IS\s+(?:JSON|XML)\s*$/, "")
    .replace(/\(\s*(?:\d+|\*)(?:\s*,\s*-?\d+|\s+(?:BYTE|CHAR))?\s*\)/g, "")
    .replace(/\s+/g, " ")
    .trim();
}
function usesOracleJsonTextValues(nativeType: string): boolean {
  const type = oracleTypeName(nativeType);
  return (
    type === "JSON" || (type !== "BLOB" && /\bIS\s+JSON\s*$/i.test(nativeType))
  );
}
const ORACLE_OBJECT_NUMERIC_TYPES = [
  "NUMBER",
  "INTEGER",
  "SMALLINT",
  "PLS_INTEGER",
  "BINARY_INTEGER",
  "FLOAT",
  "BINARY_FLOAT",
  "BINARY_DOUBLE",
];
function oracleObjectJsonReturnType(nativeType: string): string {
  const type = oracleTypeName(nativeType);
  if (ORACLE_OBJECT_NUMERIC_TYPES.includes(type)) {
    return "NUMBER";
  }
  if (["CHAR", "NCHAR", "VARCHAR2", "NVARCHAR2"].includes(type)) {
    return "VARCHAR2(4000)";
  }
  throw new TypeError(
    `Oracle object attribute type "${nativeType}" is not supported for editing yet.`,
  );
}
function oracleObjectJsonPath(attributeName: string): string {
  const escapedName = attributeName.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
  return `'$."${escapedName.replace(/'/g, "''")}"'`;
}
function oracleObjectJsonAttributeExpr(
  paramIndex: number,
  attribute: NonNullable<ColumnMeta["objectAttributes"]>[number],
): string {
  const returnType = oracleObjectJsonReturnType(attribute.nativeType);
  return `JSON_VALUE(:${paramIndex}, ${oracleObjectJsonPath(attribute.name)} RETURNING ${returnType})`;
}
function parseOracleObjectRecord(
  value: unknown,
  attributes: NonNullable<ColumnMeta["objectAttributes"]>,
  columnName: string,
): Record<string, unknown> {
  let parsed: unknown = value;
  if (typeof parsed === "string") {
    try {
      JSON.parse(parsed);
      parsed = parseJsonPreservingRawNumbers(parsed);
    } catch {
      throw new TypeError(
        `Column "${columnName}" expects a valid JSON object value.`,
      );
    }
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new TypeError(
      `Column "${columnName}" expects a JSON object with its declared Oracle attributes.`,
    );
  }
  const record = parsed as Record<string, unknown>;
  const expectedNames = attributes.map((attribute) => attribute.name);
  const actualNames = Object.keys(record);
  if (
    expectedNames.length === 0 ||
    actualNames.length !== expectedNames.length ||
    expectedNames.some((name) => !Object.hasOwn(record, name))
  ) {
    throw new TypeError(
      `Column "${columnName}" requires exactly these Oracle object attributes: ${expectedNames.join(", ")}.`,
    );
  }
  const normalized: Record<string, unknown> = Object.create(null);
  for (const attribute of attributes) {
    const rawEntry = record[attribute.name];
    const entry = isRawNumberToken(rawEntry) ? rawEntry.raw : rawEntry;
    const type = oracleTypeName(attribute.nativeType);
    oracleObjectJsonReturnType(attribute.nativeType);
    if (entry !== null) {
      const isNumeric = ORACLE_OBJECT_NUMERIC_TYPES.includes(type);
      const valid = isNumeric
        ? (typeof entry === "number" &&
            Number.isFinite(entry) &&
            (!Number.isInteger(entry) || Number.isSafeInteger(entry))) ||
          (typeof entry === "string" &&
            /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(
              entry.trim(),
            ) &&
            Number.isFinite(Number(entry)))
        : typeof entry === "string";
      if (!valid) {
        throw new TypeError(
          `Attribute "${attribute.name}" in column "${columnName}" has an invalid ${attribute.nativeType} value.`,
        );
      }
    }
    normalized[attribute.name] = entry;
  }
  return normalized;
}
function canonicalOracleObjectNumber(value: number | string): string {
  const text = String(value).trim();
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (!match) throw new TypeError("Invalid Oracle object NUMBER value.");
  const sign = match[1] === "-" ? "-" : "";
  const integer = match[2] || "0";
  const fraction = match[3] ?? "";
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) {
    throw new TypeError("Oracle object NUMBER exponent is out of range.");
  }
  let digits = `${integer}${fraction}`.replace(/^0+/, "");
  if (digits === "") return "0e0";
  let scale = fraction.length - exponent;
  while (digits.endsWith("0")) {
    digits = digits.slice(0, -1);
    scale--;
  }
  return `${sign}${digits}e${-scale}`;
}
function canonicalOracleObjectValue(
  value: unknown,
  column: ColumnTypeMeta,
): string {
  const record = parseOracleObjectRecord(
    value,
    column.objectAttributes ?? [],
    column.name,
  );
  return JSON.stringify(
    (column.objectAttributes ?? []).map((attribute) => {
      const entry = record[attribute.name];
      if (entry === null) return [attribute.name, null];
      const type = oracleTypeName(attribute.nativeType);
      const isNumeric = ORACLE_OBJECT_NUMERIC_TYPES.includes(type);
      return [
        attribute.name,
        isNumeric
          ? `NUMBER:${canonicalOracleObjectNumber(entry as number | string)}`
          : `STRING:${String(entry)}`,
      ];
    }),
  );
}
const ORACLE_TEXT_ELEMENT_TYPES = ["CHAR", "NCHAR", "VARCHAR2", "NVARCHAR2"];
function parseOracleVarrayTextValues(
  value: unknown,
  column: ColumnTypeMeta,
): Array<string | null> {
  let parsed: unknown = value;
  if (typeof parsed === "string") {
    try {
      parsed = JSON.parse(parsed);
    } catch {
      throw new TypeError(
        `Column "${column.name}" expects a valid JSON array value.`,
      );
    }
  }
  if (!Array.isArray(parsed)) {
    throw new TypeError(
      `Column "${column.name}" expects a JSON array for its Oracle VARRAY value.`,
    );
  }
  if (
    !ORACLE_TEXT_ELEMENT_TYPES.includes(
      oracleTypeName(column.collectionElementType ?? ""),
    )
  ) {
    throw new TypeError(
      `Oracle VARRAY editing currently supports character elements only; "${column.collectionElementType ?? "unknown"}" is not supported.`,
    );
  }
  return parsed.map((entry) => {
    if (entry === null || entry === "") return null;
    if (typeof entry !== "string") {
      throw new TypeError(
        `Every element in Oracle VARRAY column "${column.name}" must be a string or null.`,
      );
    }
    return entry;
  });
}
function canonicalOracleVarrayTextValue(
  value: unknown,
  column: ColumnTypeMeta,
): string {
  return JSON.stringify(parseOracleVarrayTextValues(value, column));
}
function canonicalOracleJsonObject(value: unknown): string | null {
  try {
    const parsed =
      typeof value === "string"
        ? JSON.parse(value)
        : JSON.parse(JSON.stringify(value));
    if (
      parsed === null ||
      typeof parsed !== "object" ||
      Array.isArray(parsed)
    ) {
      return null;
    }
    const sortKeys = (entry: unknown): unknown => {
      if (Array.isArray(entry)) return entry.map(sortKeys);
      if (entry === null || typeof entry !== "object") return entry;
      return Object.fromEntries(
        Object.keys(entry)
          .sort()
          .map((key) => [
            key,
            sortKeys((entry as Record<string, unknown>)[key]),
          ]),
      );
    };
    return JSON.stringify(sortKeys(parsed));
  } catch {
    return null;
  }
}
function oracleObjectJsonValue(value: unknown, column: ColumnTypeMeta): string {
  if (value === null) {
    return JSON.stringify(null);
  }
  const normalized = parseOracleObjectRecord(
    value,
    column.objectAttributes ?? [],
    column.name,
  );
  return JSON.stringify(normalized);
}
function isOracleIntervalType(nativeType: string): boolean {
  return oracleTypeName(nativeType).startsWith("INTERVAL ");
}
function isTimezoneAwareOracleTemporal(nativeType: string): boolean {
  const typeName = oracleTypeName(nativeType);
  return (
    typeName === "TIMESTAMP WITH TIME ZONE" ||
    typeName === "TIMESTAMP WITH LOCAL TIME ZONE"
  );
}
/** A date as YYYY-MM-DD, with a minus sign before a BC year (-4712 to -0001). */
function isOracleDateOnly(value: string): boolean {
  // Oracle has no year 0.
  if (!value.startsWith("-"))
    return isValidDateOnly(value) && !value.startsWith("0000");
  const [year, month, day] = value.slice(1).split("-").map(Number);
  return (
    /^-\d{4}-\d{2}-\d{2}$/.test(value) &&
    year >= 1 &&
    year <= 4712 &&
    // Every fourth BC year has a February 29th that JavaScript may not have.
    isValidDateOnly(
      `${month === 2 && day === 29 && year % 4 === 0 ? "2000" : "2001"}${value.slice(5)}`,
    )
  );
}
/** ISO text to the second, with the year as Oracle spells it. */
function oracleInstantText(value: Date): string {
  return value
    .toISOString()
    .replace(/^-00/, "-")
    .replace(/\.\d{3}Z$/, "");
}
function parseOracleTemporalInput(
  value: string,
  options: {
    assumeUtcWhenMissingTimezone?: boolean;
  } = {},
): Date | null {
  const trimmed = normalizeSqlDatetimeOffsetSpacing(value.trim());
  const match =
    /^(-?\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2}(?:\.\d+)?)(?: ?(Z|[+-]\d{2}(?::\d{2})?))?$/i.exec(
      trimmed,
    );
  if (!match) return null;
  const [, date, time, rawTz] = match;
  if (!isOracleDateOnly(date) || !isValidTimeValue(time)) {
    return null;
  }
  const tz = !rawTz
    ? options.assumeUtcWhenMissingTimezone === false
      ? ""
      : "Z"
    : rawTz.toUpperCase() === "Z"
      ? "Z"
      : rawTz.includes(":")
        ? rawTz
        : `${rawTz}:00`;
  const parsed = new Date(`${date.replace(/^-/, "-00")}T${time}${tz}`);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}
function normalizeOracleTemporalText(value: string): {
  text: string;
  hasExplicitTimezone: boolean;
  timezone: string | null;
} | null {
  const trimmed = normalizeSqlDatetimeOffsetSpacing(value.trim());
  const match =
    /^(-?\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?(?: ?(Z|[+-]\d{2}(?::\d{2})?))?$/i.exec(
      trimmed,
    );
  if (!match) return null;
  const [, date, time, rawFrac, rawTimezone] = match;
  if (!rawFrac || rawFrac.length <= 1) {
    return {
      text: `${date} ${time}`,
      hasExplicitTimezone: !!rawTimezone,
      timezone: rawTimezone ?? null,
    };
  }
  const digits = rawFrac.slice(1).replace(/0+$/, "");
  const frac = digits.length > 0 ? `.${digits}` : "";
  return {
    text: `${date} ${time}${frac}`,
    hasExplicitTimezone: !!rawTimezone,
    timezone: rawTimezone ?? null,
  };
}
function stripOracleTemporalTimezone(value: string): string {
  return value.replace(/[ ]?(Z|[+-]\d{2}(?::\d{2})?)$/i, "").trim();
}
function trimOracleTemporalFraction(value: string): string {
  return value.replace(/(\.\d*?[1-9])0+$/, "$1").replace(/\.0+$/, "");
}
function formatOracleWallClockDate(value: unknown): string | null {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) return null;
  const ms = value.getMilliseconds();
  const frac =
    ms > 0 ? `.${String(ms).padStart(3, "0").replace(/0+$/, "")}` : "";
  return (
    `${value.getFullYear()}-${pad2(value.getMonth() + 1)}-${pad2(value.getDate())} ` +
    `${pad2(value.getHours())}:${pad2(value.getMinutes())}:${pad2(value.getSeconds())}${frac}`
  );
}
function isValidTimeValue(value: string): boolean {
  const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?$/.exec(value);
  if (!match) return false;
  const [, rawHours, rawMinutes, rawSeconds] = match;
  const hours = Number(rawHours);
  const minutes = Number(rawMinutes);
  const seconds = Number(rawSeconds);
  return hours < 24 && minutes < 60 && seconds < 60;
}
function normalizeOracleTemporalValue(
  value: unknown,
  options: {
    preserveExplicitTimezoneText?: boolean;
    includeExplicitTimezone?: boolean;
  } = {},
): string | null {
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) return null;
    return trimOracleTemporalFraction(
      stripOracleTemporalTimezone(formatDatetimeForDisplay(value) ?? ""),
    );
  }
  if (typeof value === "string") {
    const normalizedText = normalizeOracleTemporalText(value);
    if (
      normalizedText &&
      (!normalizedText.hasExplicitTimezone ||
        options.preserveExplicitTimezoneText)
    ) {
      const timezone =
        options.includeExplicitTimezone && normalizedText.timezone
          ? ` ${normalizedText.timezone}`
          : "";
      return `${normalizedText.text}${timezone}`;
    }
    if (normalizedText?.hasExplicitTimezone) {
      const [date, time] = normalizedText.text.split(" ");
      const [seconds, fraction] = time.split(".");
      const instant = parseOracleTemporalInput(
        `${date} ${seconds} ${normalizedText.timezone}`,
      );
      if (instant) {
        return `${oracleInstantText(instant).replace("T", " ")}${fraction ? `.${fraction}` : ""}`;
      }
    }
    const parsed = parseOracleTemporalInput(value);
    if (parsed) {
      const formatted = formatDatetimeForDisplay(parsed);
      return formatted
        ? trimOracleTemporalFraction(stripOracleTemporalTimezone(formatted))
        : null;
    }
    const formatted = formatDatetimeForDisplay(value);
    if (formatted)
      return trimOracleTemporalFraction(stripOracleTemporalTimezone(formatted));
    if (DATETIME_SQL_RE.test(value.trim())) {
      return trimOracleTemporalFraction(
        stripOracleTemporalTimezone(value.trim()),
      );
    }
  }
  return null;
}
interface OracleTemporalQueryProjection {
  sql: string;
  columnNames: Map<string, string>;
  datetimeColumns: Set<string>;
  visibleColumns: number;
  emptyLobFlags: Map<number, { flagIndex: number; binary: boolean }>;
}
function isOracleLobDbType(dbType: unknown): boolean {
  return (
    dbType === oracledb.DB_TYPE_CLOB ||
    dbType === oracledb.DB_TYPE_NCLOB ||
    dbType === oracledb.DB_TYPE_BLOB
  );
}
export function applyOracleEmptyLobFlags(
  row: readonly unknown[],
  projection: Pick<
    OracleTemporalQueryProjection,
    "visibleColumns" | "emptyLobFlags"
  >,
): unknown[] {
  const values = row.slice(0, projection.visibleColumns);
  for (const [index, flag] of projection.emptyLobFlags) {
    if (values[index] == null && Number(row[flag.flagIndex]) === 1) {
      values[index] = flag.binary ? Buffer.alloc(0) : "";
    }
  }
  return values;
}
function oracleSelectCandidateKeyword(sql: string): "SELECT" | "WITH" | null {
  const keyword =
    /^(?:\uFEFF?\s+|--[^\r\n]*(?:\r\n|\r|\n|$)|\/\*[\s\S]*?\*\/)*(SELECT|WITH)\b/i
      .exec(sql)?.[1]
      ?.toUpperCase();
  return keyword === "SELECT" || keyword === "WITH" ? keyword : null;
}
/**
 * TO_CHAR text of a temporal value. SYYYY gives a BC year its minus sign and
 * every other year a leading space, which LTRIM takes away.
 */
function oracleTemporalText(
  value: string,
  format: "" | ".FF9" | ".FF9 TZH:TZM",
): string {
  return `LTRIM(TO_CHAR(${value}, 'SYYYY-MM-DD HH24:MI:SS${format}'))`;
}
function oracleTemporalProjectionExpression(
  column: Pick<oracledb.Metadata<unknown>, "name" | "dbType"> & {
    opaque?: boolean;
  },
  value: string,
): string | null {
  if (column.dbType === oracledb.DB_TYPE_OBJECT) {
    if (column.opaque) return null;
    return `CASE WHEN ${value} IS NULL THEN NULL ELSE JSON_OBJECT(${value} RETURNING CLOB) END`;
  }
  if (column.dbType === oracledb.DB_TYPE_DATE) {
    return oracleTemporalText(value, "");
  }
  if (column.dbType === oracledb.DB_TYPE_TIMESTAMP) {
    return oracleTemporalText(value, ".FF9");
  }
  if (column.dbType === oracledb.DB_TYPE_TIMESTAMP_TZ) {
    return oracleTemporalText(value, ".FF9 TZH:TZM");
  }
  if (column.dbType === oracledb.DB_TYPE_TIMESTAMP_LTZ) {
    return `CASE WHEN ${value} IS NULL THEN NULL ELSE ${oracleTemporalText(`${value} AT TIME ZONE 'UTC'`, ".FF9")} || 'Z' END`;
  }
  return null;
}
/** The text that Contains searches; zoned values are searched in UTC. */
function oracleTemporalFilterExpr(column: ColumnTypeMeta): string {
  const col = `"${column.name.replace(/"/g, '""')}"`;
  if (oracleTypeName(column.nativeType) === "DATE") {
    return oracleTemporalText(col, "");
  }
  const trimmed = (value: string) =>
    `RTRIM(RTRIM(${oracleTemporalText(value, ".FF9")}, '0'), '.')`;
  if (!isTimezoneAwareOracleTemporal(column.nativeType)) return trimmed(col);
  // SYS_EXTRACT_UTC fails (ORA-01877) for the last hours of year 9999 with a
  // negative offset, and one such value would fail the read of every row.
  return (
    `CASE WHEN ${col} <= TIMESTAMP '9999-12-31 23:59:59.999999999 +00:00' ` +
    `THEN ${trimmed(`SYS_EXTRACT_UTC(CAST(${col} AS TIMESTAMP(9) WITH TIME ZONE))`)} ` +
    `ELSE ${trimmed(col)} END`
  );
}
/** Compares with a bound text of oracleTemporalSqlBindText in the column's own order. */
function oracleTemporalBindExpr(
  column: ColumnTypeMeta,
  paramIndex: number,
): string {
  if (oracleTypeName(column.nativeType) === "DATE")
    return `TO_DATE(:${paramIndex}, 'SYYYY-MM-DD HH24:MI:SS')`;
  return isTimezoneAwareOracleTemporal(column.nativeType)
    ? `TO_TIMESTAMP_TZ(:${paramIndex}, 'SYYYY-MM-DD HH24:MI:SS.FF TZH:TZM')`
    : `TO_TIMESTAMP(:${paramIndex}, 'SYYYY-MM-DD HH24:MI:SS.FF')`;
}

function oracleTemporalBindText(
  value: unknown,
  column: ColumnTypeMeta,
): string | null {
  const timezoneAware = isTimezoneAwareOracleTemporal(column.nativeType);
  let text =
    typeof value === "string"
      ? value.trim()
      : value instanceof Date && !Number.isNaN(value.getTime())
        ? `${oracleTimestampPreviewText(value, timezoneAware)}${timezoneAware ? " +00:00" : ""}`
        : "";
  if (isOracleDateOnly(text)) text += " 00:00:00";
  const normalized = normalizeOracleTemporalText(text);
  if (!normalized || !parseOracleTemporalInput(text)) return null;
  if (!timezoneAware) return normalized.text;
  let timezone = normalized.timezone ?? "+00:00";
  if (timezone.toUpperCase() === "Z") timezone = "+00:00";
  else if (!timezone.includes(":")) timezone += ":00";
  return `${normalized.text} ${timezone}`;
}

// The TZ mask 'HH24:MI:SS.FF TZH:TZM' reads the "-" of a negative offset as
// the separator of a missing .FF and drops the sign, so always bind a fraction.
function oracleTemporalSqlBindText(
  value: unknown,
  column: ColumnTypeMeta,
): string | null {
  const text = oracleTemporalBindText(value, column);
  return text && isTimezoneAwareOracleTemporal(column.nativeType)
    ? text.replace(/^(\S+ \d{2}:\d{2}:\d{2}) /, "$1.0 ")
    : text;
}

function normalizeOracleTemporalFilterValue(
  value: string,
  column: ColumnTypeMeta,
): string {
  const normalized = oracleTemporalBindText(value, column);
  if (normalized === null || /\.\d{10}/.test(normalized)) {
    throw markRequestRefusal(
      new TypeError(
        `[RapiDB Filter] Column ${column.name} expects a valid Oracle temporal value, ${DATETIME_FILTER_FORMAT}; ${JSON.stringify(value.length > 80 ? `${value.slice(0, 80)}…` : value)} is not one.`,
      ),
    );
  }
  return normalized;
}

function canonicalOracleTemporalEdit(
  value: unknown,
  column: ColumnTypeMeta,
): string | null {
  if (value === null || value === "") return "__rapidb_oracle_temporal_null__";
  const text = oracleTemporalBindText(value, column);
  if (text === null) return null;
  const normalized = normalizeOracleTemporalText(text);
  if (!normalized) return null;
  if (!isTimezoneAwareOracleTemporal(column.nativeType)) return normalized.text;
  const [date, time] = normalized.text.split(" ");
  const [seconds, fraction = ""] = time.split(".");
  const instant = parseOracleTemporalInput(
    `${date} ${seconds} ${normalized.timezone}`,
  );
  if (!instant) return null;
  return `${oracleInstantText(instant)}${fraction ? `.${fraction}` : ""}Z`;
}
interface OracleUnreadColumn {
  /** Says what the row does not show; may replace a value in it. */
  read(row: unknown[]): string | undefined;
}
/** Columns whose values cannot be shown exactly when the SQL runs as written. */
function oracleUnreadColumns<T>(
  metadata: readonly oracledb.Metadata<T>[],
  names: WeakMap<object, string>,
  knowsEmptyLobs: boolean,
): OracleUnreadColumn[] {
  const columns: OracleUnreadColumn[] = [];
  metadata.forEach((column, index) => {
    const label = JSON.stringify(names.get(column) ?? column.name);
    if (isOracleLobDbType(column.dbType)) {
      if (knowsEmptyLobs) return;
      const note = `Column ${label}: an empty CLOB or BLOB is also shown as NULL here, because this kind of statement does not let RapiDB tell them apart. Check with DBMS_LOB.GETLENGTH, which is 0 for an empty one.`;
      columns.push({ read: (row) => (row[index] == null ? note : undefined) });
    } else if (column.dbTypeName === "SYS.ANYDATA") {
      const note = `Column ${label}: RapiDB cannot read ANYDATA values and shows them as {}. Read them with SYS.ANYDATA functions such as ACCESSVARCHAR2.`;
      columns.push({ read: (row) => (row[index] == null ? undefined : note) });
    } else if (column.dbType === oracledb.DB_TYPE_CURSOR) {
      const note = `Column ${label}: RapiDB does not read the rows of a CURSOR column. Run its query on its own.`;
      columns.push({
        read: (row) => {
          const cursor = row[index] as oracledb.ResultSet<unknown> | null;
          if (!cursor) return undefined;
          row[index] = "(CURSOR)";
          void cursor.close().catch(() => undefined);
          return note;
        },
      });
    }
  });
  return columns;
}
function formatOracleQueryValue(
  value: unknown,
  meta: Pick<oracledb.Metadata<unknown>, "dbType">,
): unknown {
  if (value === null || value === undefined) return value;
  if (meta.dbType === oracledb.DB_TYPE_BINARY_FLOAT) {
    return normalizeOracleFloatValue(value) ?? value;
  }
  if (meta.dbType === oracledb.DB_TYPE_BINARY_DOUBLE) {
    return normalizeOracleFloatValue(value) ?? value;
  }
  if (meta.dbType === oracledb.DB_TYPE_INTERVAL_YM) {
    return normalizeOracleIntervalYMValue(value) ?? value;
  }
  if (meta.dbType === oracledb.DB_TYPE_INTERVAL_DS) {
    return normalizeOracleIntervalDSValue(value) ?? value;
  }
  if (!(value instanceof Date))
    return (
      (meta.dbType === oracledb.DB_TYPE_JSON ||
      meta.dbType === oracledb.DB_TYPE_OBJECT
        ? exactOracleJsonText(value, plainOracleValue)
        : undefined) ?? plainOracleValue(value)
    );
  const exact = exactOracleDateText(
    value,
    meta.dbType !== oracledb.DB_TYPE_DATE,
  );
  if (exact !== undefined) return exact;
  if (Number.isNaN(value.getTime())) return value;
  if (meta.dbType === oracledb.DB_TYPE_DATE) {
    return formatOracleWallClockDate(value) ?? value;
  }
  if (meta.dbType === oracledb.DB_TYPE_TIMESTAMP) {
    return formatOracleWallClockDate(value) ?? value;
  }
  if (
    meta.dbType === oracledb.DB_TYPE_TIMESTAMP_TZ ||
    meta.dbType === oracledb.DB_TYPE_TIMESTAMP_LTZ
  ) {
    const formatted = normalizeOracleTemporalValue(value);
    return typeof formatted === "string"
      ? `${formatted}Z`
      : (formatted ?? value);
  }
  return value;
}
const ORACLE_STATEMENT_HEAD_LENGTH = 1000;
function oracleStatementCode(stmt: string, limit = Infinity): string {
  let code = "";
  let i = 0;
  const len = stmt.length;
  while (i < len && code.length < limit) {
    const commentEnd = oracleCommentEnd(stmt, i);
    if (commentEnd !== undefined) {
      i = commentEnd;
      if (code) code += " ";
      continue;
    }
    let alternativeEnd: number | undefined;
    try {
      alternativeEnd = oracleAlternativeQuoteEnd(stmt, i);
    } catch {
      alternativeEnd = len;
    }
    if (alternativeEnd !== undefined) {
      code += "''";
      i = alternativeEnd;
      continue;
    }
    if (stmt[i] === "'" || stmt[i] === '"') {
      const quote = stmt[i];
      let j = i + 1;
      while (j < len) {
        if (stmt[j] === quote && stmt[j + 1] === quote) {
          j += 2;
        } else if (stmt[j] === quote) {
          j++;
          break;
        } else {
          j++;
        }
      }
      code += quote === "'" ? "''" : stmt.slice(i, j);
      i = j;
      continue;
    }
    if (code || !/\s/.test(stmt[i])) code += stmt[i];
    i++;
  }
  return code;
}
function stripOracleStatementNoise(stmt: string, limit = Infinity): string {
  return oracleStatementCode(stmt, limit).toUpperCase();
}
function isOracleWithPlsqlStatement(stmt: string): boolean {
  return /^WITH\s+(FUNCTION|PROCEDURE)\s+(?!AS\b)/.test(
    stripOracleStatementNoise(stmt, ORACLE_STATEMENT_HEAD_LENGTH),
  );
}
function isPLSQLBlock(stmt: string): boolean {
  const s = stripOracleStatementNoise(stmt, ORACLE_STATEMENT_HEAD_LENGTH);
  return (
    /^CREATE\s+(OR\s+REPLACE\s+)?(EDITIONABLE\s+|NONEDITIONABLE\s+)?(FUNCTION|PROCEDURE|PACKAGE|TRIGGER|TYPE)\b/.test(
      s,
    ) ||
    /^(?:<<[^>]*>>\s*)*(?:DECLARE|BEGIN)\b/.test(s) ||
    isOracleWithPlsqlStatement(s)
  );
}
const ORACLE_IDENTIFIER_PATTERN = String.raw`(?:"(?:[^"]|"")+"|[A-Za-z][\w$#]*)`;
const ORACLE_COMPILED_OBJECT_RE = new RegExp(
  String.raw`^(CREATE(?:\s+OR\s+REPLACE)?|ALTER)(?:\s+(?:NO\s+FORCE|FORCE|EDITIONABLE|NONEDITIONABLE|EDITIONING|NONEDITIONING))*\s+(FUNCTION|PROCEDURE|PACKAGE(?:\s+BODY\b)?|TRIGGER|TYPE(?:\s+BODY\b)?|(?:MATERIALIZED\s+)?VIEW)\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?(?:(${ORACLE_IDENTIFIER_PATTERN})\s*\.\s*)?(${ORACLE_IDENTIFIER_PATTERN})(?=[\s(;]|$)`,
  "i",
);
const ORACLE_COMPILE_CLAUSE_RE =
  /^\s+(?:(?:NON)?EDITIONABLE\s+)?COMPILE(?:\s+DEBUG)?\s+(SPECIFICATION|BODY)(?=[\s;]|$)/i;
function oracleIdentifierName(identifier: string): string {
  return identifier.startsWith('"')
    ? identifier.slice(1, -1).replace(/""/g, '"')
    : identifier.toUpperCase();
}
function oracleCompiledObject(
  sql: string,
): { owner: string | null; name: string; types: string[] } | undefined {
  const code = oracleStatementCode(sql, ORACLE_STATEMENT_HEAD_LENGTH);
  const match = ORACLE_COMPILED_OBJECT_RE.exec(code);
  if (!match) return undefined;
  const kind = match[2].toUpperCase().replace(/\s+/g, " ");
  const compiled = ORACLE_COMPILE_CLAUSE_RE.exec(
    code.slice(match[0].length),
  )?.[1].toUpperCase();
  return {
    owner: match[3] ? oracleIdentifierName(match[3]) : null,
    name: oracleIdentifierName(match[4]),
    types:
      kind === "MATERIALIZED VIEW"
        ? [kind, "VIEW"]
        : /^ALTER$/i.test(match[1]) && (kind === "PACKAGE" || kind === "TYPE")
          ? compiled === "SPECIFICATION"
            ? [kind]
            : compiled === "BODY"
              ? [`${kind} BODY`]
              : [kind, `${kind} BODY`]
          : [kind],
  };
}
/** Errors for objects Oracle saved in an invalid state (ORA-24344). */
const oracleCompilationFailures = new WeakSet<object>();
/** Whether a CREATE in the error's chain saved its object invalid (ORA-24344). */
export function isOracleCompilationFailure(error: unknown): boolean {
  const seen = new Set<unknown>();
  for (
    let current = error;
    current !== null && typeof current === "object" && !seen.has(current);
    current = (current as { cause?: unknown }).cause
  ) {
    seen.add(current);
    if (oracleCompilationFailures.has(current)) return true;
  }
  return false;
}
function isOracleCompilationWarning(warning: unknown): boolean {
  if (!warning || typeof warning !== "object") return false;
  const { code, errorNum, message } = warning as {
    code?: unknown;
    errorNum?: unknown;
    message?: unknown;
  };
  return (
    code === "NJS-700" ||
    errorNum === 24344 ||
    /\b(?:NJS-700|ORA-24344)\b/.test(String(message))
  );
}
function endsOracleWithPlsqlQuery(stmt: string, segment: string): boolean {
  const query = stripOracleStatementNoise(segment);
  const unquoted = query.replace(/"(?:[^"]|"")*"/g, '""');
  return (
    isOracleWithPlsqlStatement(stmt) &&
    (/^SELECT\b/.test(query) ||
      (/^(?:"(?:[^"]|"")+"|\w+)\s+AS\s*\(/.test(query) &&
        /\bSELECT\b/.test(unquoted))) &&
    !/\bINTO\b/.test(unquoted)
  );
}
export function splitOracleStatements(src: string): string[] {
  const stmts: string[] = [];
  let cur = "";
  // Oracle refuses a statement of comments only (ORA-00900), so none is sent.
  let hasCode = false;
  let segmentStart = 0;
  let i = 0;
  const len = src.length;
  const endStatement = () => {
    if (hasCode) stmts.push(cur.trim());
    cur = "";
    hasCode = false;
    segmentStart = 0;
  };
  while (i < len) {
    const commentEnd = oracleCommentEnd(src, i);
    if (commentEnd !== undefined) {
      // An unclosed comment may hide statements: let Oracle report it.
      if (src.startsWith("/*", i) && src.indexOf("*/", i + 2) === -1)
        hasCode = true;
      cur += src.slice(i, commentEnd);
      i = commentEnd;
      continue;
    }
    const alternativeEnd = oracleAlternativeQuoteEnd(src, i);
    if (alternativeEnd !== undefined) {
      cur += src.slice(i, alternativeEnd);
      hasCode = true;
      i = alternativeEnd;
      continue;
    }
    if (src[i] === "'" || src[i] === '"') {
      const quote = src[i];
      let j = i + 1;
      while (j < len) {
        if (src[j] === quote && src[j + 1] === quote) {
          j += 2;
        } else if (src[j] === quote) {
          j++;
          break;
        } else {
          j++;
        }
      }
      cur += src.slice(i, j);
      hasCode = true;
      i = j;
      continue;
    }
    if (src[i] === ";") {
      if (
        isPLSQLBlock(cur) &&
        !endsOracleWithPlsqlQuery(cur, cur.slice(segmentStart))
      ) {
        cur += src[i];
        segmentStart = cur.length;
      } else {
        endStatement();
      }
      i++;
      continue;
    }
    if (src[i] === "/") {
      const lineStart = src.lastIndexOf("\n", i - 1) + 1;
      const beforeSlash = src.slice(lineStart, i);
      const afterSlash = src.slice(i + 1).match(/^[ \t]*([\r\n]|$)/);
      if (beforeSlash.trim() === "" && afterSlash) {
        endStatement();
        i++;
        while (i < len && src[i] !== "\n") i++;
        if (i < len) i++;
        continue;
      }
    }
    cur += src[i];
    hasCode ||= src[i].trim() !== "";
    i++;
  }
  endStatement();
  return stmts;
}
const ORACLE_FILTER_DENYLIST = new Set([
  "clob",
  "nclob",
  "bfile",
  "long raw",
  "long",
  "anydata",
  "anytype",
]);
/** The socket of a Thin session; internal to node-oracledb 6.10. */
interface OracleTransport {
  connected?: boolean;
  forceDisconnect?(reason?: Error): void;
}
/**
 * node-oracledb 6.10 makes one logon at a time per Thin pool, and one that gets
 * no answer while it authenticates never ends: the pool opens no session again.
 */
interface OracleSessionOpener {
  pool: oracledb.Pool;
  /** Logons that have not ended, and when the pool began the current one. */
  logons: number;
  logonSince: number;
  /** Takes over once a logon has hung. */
  next?: Promise<oracledb.Pool>;
}
interface OracleLogon {
  opener: OracleSessionOpener;
  opening: Promise<oracledb.Connection>;
}
interface OracleLease {
  pool: oracledb.Pool;
  connection: oracledb.Connection;
  /** The connection check of connect(): there is no statement to break. */
  probe: boolean;
  transport?: OracleTransport;
  ended: Promise<void>;
}
// How long disconnect() lets running statements answer a break, how long it
// waits for the operations whose socket it closed, and how long for the pool to
// log its sessions off. The connection manager gives disconnect() 1.5 s.
const ORACLE_DISCONNECT_BREAK_MS = 700;
const ORACLE_FORCED_END_MS = 300;
const ORACLE_POOL_CLOSE_MS = 400;
// How long an operation waits for one logon before it also tries a new pool,
// unless the last logon took more than a third of it. The first one goes on, so
// a server that is only slow costs a second logon but no time.
const ORACLE_LOGON_PATIENCE_MS = 1000;
// How long that first logon may still succeed once the second one has failed.
const ORACLE_SLOW_LOGON_MS = 3000;
// Every user query takes a new session, and a listener refuses new ones for a
// moment when many came at once: it counts them until the database's next report.
const ORACLE_LISTENER_BUSY_MS = 3000;
const ORACLE_LISTENER_RETRY_MS = 100;
// Nothing can close the socket of a hung logon, so this bounds how many there
// are. A replaced pool counts until its logon and its last session have ended.
const ORACLE_MAX_REPLACED_POOLS = 3;
// Longer than any operation: close() ends the sessions still in use after it.
const ORACLE_REPLACED_POOL_DRAIN_SECONDS = 86_400;
const oracleClosedError = (cause?: unknown) =>
  new Error("[RapiDB] The Oracle connection was closed by a disconnect.", {
    cause,
  });
const oracleConnectCancelled = () =>
  new DOMException("Oracle connection attempt was cancelled.", "AbortError");

async function settlesWithin(
  work: Promise<unknown>,
  ms: number,
): Promise<boolean> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const settled = await Promise.race([
    work.then(() => true),
    new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), ms);
    }),
  ]);
  clearTimeout(timer);
  return settled;
}
function forceOracleDisconnect(transport: OracleTransport | undefined): void {
  try {
    if (transport?.connected) transport.forceDisconnect?.(oracleClosedError());
  } catch {}
}

interface OracleQueryOperation {
  /** The table of a generated read, checked when its session is set up. */
  table?: TableSource;
  /** Which plain table that was; undefined when it is not proven plain. */
  plainTable?: string;
  /** The table a transaction is about to write, looked up at the same time. */
  writes?: TableSource;
  writesTemporaryTable?: boolean;
  projection?: QueryExecutionOptions[typeof TABLE_PROJECTION];
  requestToken?: number;
  signal?: AbortSignal;
  deadline?: number;
  connection?: oracledb.Connection;
  cancelled: boolean;
  /** Set by disconnect(): nothing more may be sent. */
  disconnected?: boolean;
}

function checkOracleQueryOperation(operation: OracleQueryOperation): void {
  operation.signal?.throwIfAborted();
  if (operation.cancelled) throw new Error("Oracle query cancelled.");
  if (operation.disconnected) throw oracleClosedError();
  if (operation.deadline !== undefined && Date.now() >= operation.deadline)
    throw new Error("Oracle query deadline exceeded.");
}

interface OracleTableColumnRow {
  /** 0: not a table, 1: a table, 2: a global temporary table. */
  BASE_TABLE?: number;
  COLUMN_NAME: string;
  DATA_TYPE: string;
  DATA_TYPE_OWNER: string | null;
  DATA_PRECISION: number | null;
  DATA_SCALE: number | null;
  DATA_LENGTH: number;
  CHAR_LENGTH: number | null;
  CHAR_USED: string | null;
  NULLABLE: string;
  DATA_DEFAULT: string | null;
  VIRTUAL_COLUMN: string;
  COLUMN_ID: number;
}

interface OracleCollection {
  kind: "varray" | "nestedTable";
  elementType: string;
  owner: string;
  name: string;
}
interface OracleObjectType {
  owner: string;
  name: string;
  attributes: Array<{ name: string; nativeType: string }>;
}

interface OracleSelectDescription {
  statementType?: number;
  metaData?: Array<
    Pick<oracledb.Metadata<unknown>, "name" | "dbType"> & {
      /** node-oracledb gives repeated names a suffix; this is Oracle's own. */
      dbColumnName?: string;
      /** A collection, XMLTYPE or ANYDATA: JSON_OBJECT does not take it. */
      opaque?: boolean;
    }
  >;
}

const ORACLE_READ_SCALAR_TYPES = new Set<oracledb.DbType>([
  oracledb.DB_TYPE_CHAR,
  oracledb.DB_TYPE_NCHAR,
  oracledb.DB_TYPE_VARCHAR,
  oracledb.DB_TYPE_NVARCHAR,
  oracledb.DB_TYPE_NUMBER,
  oracledb.DB_TYPE_BINARY_FLOAT,
  oracledb.DB_TYPE_BINARY_DOUBLE,
  oracledb.DB_TYPE_BOOLEAN,
  oracledb.DB_TYPE_DATE,
  oracledb.DB_TYPE_TIMESTAMP,
  oracledb.DB_TYPE_TIMESTAMP_TZ,
  oracledb.DB_TYPE_TIMESTAMP_LTZ,
  oracledb.DB_TYPE_INTERVAL_DS,
  oracledb.DB_TYPE_INTERVAL_YM,
  oracledb.DB_TYPE_RAW,
  oracledb.DB_TYPE_LONG,
  oracledb.DB_TYPE_LONG_NVARCHAR,
  oracledb.DB_TYPE_LONG_RAW,
  oracledb.DB_TYPE_ROWID,
  oracledb.DB_TYPE_UROWID,
  oracledb.DB_TYPE_CLOB,
  oracledb.DB_TYPE_NCLOB,
  oracledb.DB_TYPE_BLOB,
]);

function oracleReadColumn({
  name,
  dbType,
}: NonNullable<OracleSelectDescription["metaData"]>[number]) {
  return {
    name,
    safeScalar: dbType !== undefined && ORACLE_READ_SCALAR_TYPES.has(dbType),
  };
}

const ORACLE_PLAIN_SCAN = /^\s*select\s+\*\s+from\s+([a-z]\w{0,127})\s*;?\s*$/i;

interface OracleSampling {
  batchSize: number;
  /** Asked once, after the overflow row; false keeps reading everything. */
  confirm?: () => Promise<boolean>;
}

// Asked only when the read has more rows than the cap, so a small result pays
// nothing. Views and virtual columns can run autonomous PL/SQL per row.
async function plainOracleTable(
  conn: oracledb.Connection,
  sql: string,
): Promise<boolean> {
  const table = ORACLE_PLAIN_SCAN.exec(sql)?.[1];
  if (!table) return false;
  return plainOracleSource(conn, table.toUpperCase());
}

async function plainOracleSource(
  conn: oracledb.Connection,
  table: string,
  owner?: string,
): Promise<boolean> {
  // A generated read must name our own schema explicitly. USER_* gives
  // complete policy visibility only for the owner. Keep the unqualified
  // editor sampling query independent of these additional dictionaries.
  const reuseChecks =
    owner === undefined
      ? ""
      : `
         AND USER = :2
         AND NOT EXISTS (SELECT 1 FROM SYS.USER_INDEXES i WHERE i.table_name = t.table_name AND i.index_type = 'DOMAIN')
         AND NOT EXISTS (SELECT 1 FROM SYS.USER_MVIEWS m WHERE m.mview_name = t.table_name)`;
  try {
    const result = await conn.execute(
      `SELECT 1 FROM SYS.USER_TABLES t
       WHERE t.table_name = :1 AND SYS_CONTEXT('USERENV','CURRENT_SCHEMA') = USER
         AND t.temporary = 'N' AND t.nested = 'NO'
         AND NOT EXISTS (SELECT 1 FROM SYS.USER_EXTERNAL_TABLES e WHERE e.table_name = t.table_name)
         AND NOT EXISTS (SELECT 1 FROM SYS.USER_POLICIES p WHERE p.object_name = t.table_name)
         AND NOT EXISTS (SELECT 1 FROM SYS.USER_TAB_COLS c WHERE c.table_name = t.table_name
                         AND (c.virtual_column = 'YES' OR c.data_type_owner IS NOT NULL))${reuseChecks}`,
      owner === undefined ? [table] : [table, owner],
      { autoCommit: false },
    );
    return result.rows?.length === 1;
  } catch {
    // No proof: drain the scan or discard the read-only session.
    return false;
  }
}

// Check the actual source after the read-only transaction ends: inside it the
// dictionary is read as of its start and misses a policy installed before the
// read itself ran. Cached column metadata cannot see policies added later.
async function reusableOracleRead(
  conn: oracledb.Connection,
  query: OracleReadQuery,
): Promise<boolean> {
  const [block] = query.blocks;
  const name = block?.sources[0]?.name;
  if (
    query.ctes.length ||
    query.blocks.length !== 1 ||
    query.order.subqueries.length ||
    block.subqueries.length ||
    block.sources.length !== 1 ||
    name?.length !== 2
  )
    return false;
  return plainOracleSource(conn, name[1], name[0]);
}

// Literal LEVEL ranges over the system table (including Cartesian products).
function isOracleNumberSeries(sql: string): boolean {
  if (/\P{ASCII}/u.test(sql)) return false;
  const text = sql.trim().replace(/\s+/g, " ").toUpperCase();
  const range =
    /^SELECT LEVEL(?: (?:AS )?[A-Z]\w*)? FROM SYS\.DUAL CONNECT BY LEVEL <=? \d+$/;
  if (range.test(text)) return true;
  const product = /^SELECT (\*|([A-Z]\w*)\.([A-Z]\w*)) FROM (.+)$/.exec(text);
  if (!product) return false;
  return product[4].split(" CROSS JOIN ").every((term, index) => {
    const source = /^\(([^()]+)\) ([A-Z]\w*)$/.exec(term);
    return (
      !!source &&
      range.test(source[1]) &&
      (index !== 0 ||
        product[1] === "*" ||
        (source[2] === product[2] &&
          source[1].startsWith(`SELECT LEVEL ${product[3]} FROM `)))
    );
  });
}

export class OracleDriver extends BaseDBDriver {
  protected override getQueryEditorSqlDialect() {
    return "plsql" as const;
  }

  // The pool connect() made. It stands for the connection even after another
  // pool has taken over opening its sessions (see opener).
  private pool: oracledb.Pool | null = null;
  private readonly openers = new WeakMap<oracledb.Pool, OracleSessionOpener>();
  // An idle pool can be empty indefinitely. Track loss on actual I/O.
  private connectionLost = false;
  // Bumped on every loss; a reply clears the loss only if none came after it.
  private lossMark = 0;
  // A session being opened for the next operation (see openReplacement).
  private replacement: (OracleLogon & { pool: oracledb.Pool }) | null = null;
  private logonPatienceMs = ORACLE_LOGON_PATIENCE_MS;
  private replacedPools = 0;
  private lastUserCodeAt = Number.NEGATIVE_INFINITY;
  // Pooled sessions whose last read is not yet proven to have run no user code
  // (see setUpSession): the table it was meant to read.
  private readonly unprovenReads = new WeakMap<
    object,
    TableSource & { plainTable: string }
  >();
  private connectionEpoch = 0;
  private connectionAttempt: Promise<void> | null = null;
  private publishedConnectionAttempt: Promise<void> | null = null;
  private readonly pendingPools = new Set<oracledb.Pool>();
  private readonly closingPools = new WeakMap<oracledb.Pool, Promise<void>>();
  private readonly leases = new Set<OracleLease>();
  private readonly waitingCheckouts = new Set<{
    pool: oracledb.Pool;
    close: () => void;
  }>();
  private readonly transports = new WeakMap<
    oracledb.Pool,
    Set<OracleTransport>
  >();
  private readonly config: ConnectionConfig;
  private readonly activeQueryOperations = new Set<OracleQueryOperation>();
  constructor(
    config: ConnectionConfig,
    timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
  ) {
    super(timeoutSettingsProvider);
    this.config = config;
  }
  connect(): Promise<void> {
    if (this.connectionAttempt) return this.connectionAttempt;
    const epoch = ++this.connectionEpoch;
    this.publishedConnectionAttempt = null;
    const cleanup = this.closeOwnedPools();
    const attempt: Promise<void> = cleanup
      .then(() => this.openConnection(epoch, attempt))
      .finally(() => {
        if (this.connectionAttempt === attempt) this.connectionAttempt = null;
      });
    this.connectionAttempt = attempt;
    return attempt;
  }

  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw oracleConnectCancelled();
    }
  }

  private async createPool(): Promise<oracledb.Pool> {
    const serviceName = this.config.serviceName || this.config.database;
    const forwardedTransport = getSshTcpForwardTransport(this.config);
    const host =
      forwardedTransport?.localHost ?? this.config.host ?? "localhost";
    const port = forwardedTransport?.localPort ?? this.config.port ?? 1521;
    const connectString = serviceName
      ? `${host}:${port}/${serviceName}`
      : `${host}:${port}`;
    return (await oracledb.createPool({
      user: this.config.username ?? "",
      password: this.config.password ?? "",
      connectString,
      connectTimeout: this.getTimeoutSettings().connectionTimeoutSeconds,
      transportConnectTimeout:
        this.getTimeoutSettings().connectionTimeoutSeconds,
      // Thin 6.10 retries failed refills without backoff below poolMin.
      poolMin: 0,
      poolMax: 5,
      poolIncrement: 1,
      poolTimeout: ORACLE_IDLE_SESSION_SECONDS,
      poolPingInterval: 60,
    })) as unknown as oracledb.Pool;
  }

  private async openConnection(
    epoch: number,
    attempt: Promise<void>,
  ): Promise<void> {
    this.assertConnectionEpoch(epoch);
    const pool = await this.createPool();
    this.pendingPools.add(pool);
    try {
      this.assertConnectionEpoch(epoch);
      const conn = await this.checkout(pool, true);
      let probeFailed = false;
      let probeError: unknown;
      try {
        this.assertConnectionEpoch(epoch);
        conn.callTimeout = this.getDbOperationTimeoutMs();
        await conn.ping();
      } catch (error) {
        probeFailed = true;
        probeError = error;
      }
      try {
        await conn.close();
      } catch (closeError) {
        if (!probeFailed) throw closeError;
      }
      if (probeFailed) throw probeError;
      this.assertConnectionEpoch(epoch);
    } catch (error) {
      await this.closePool(pool);
      throw error;
    } finally {
      this.pendingPools.delete(pool);
    }
    this.pool = pool;
    this.publishedConnectionAttempt = attempt;
  }

  private closePool(pool: oracledb.Pool): Promise<void> {
    let closing = this.closingPools.get(pool);
    if (!closing) {
      closing = this.endLeases(pool).then(async () => {
        // On a dead network each logoff would wait for its call timeout.
        const closed = await settlesWithin(
          Promise.resolve()
            .then(() => this.opener(pool).pool.close(0))
            .catch(() => undefined),
          ORACLE_POOL_CLOSE_MS,
        );
        // Nobody waits here for the logoffs of a replaced pool.
        if (!closed || this.replacedPools > 0)
          this.transports.get(pool)?.forEach(forceOracleDisconnect);
      });
      this.closingPools.set(pool, closing);
    }
    return closing;
  }

  /**
   * Settles every operation of a pool before it is closed: Thin sends its
   * logoff over a socket that may still wait for a reply, and that reply is
   * then never delivered, so the operation would hang for good. A break gives
   * the server a chance to stop the statement and say so; it does not reach a
   * row-lock wait or DBMS_SESSION.SLEEP, and after the wait only closing the
   * socket is left.
   */
  private async endLeases(pool: oracledb.Pool): Promise<void> {
    for (const waiting of this.waitingCheckouts) {
      if (waiting.pool !== pool) continue;
      this.waitingCheckouts.delete(waiting);
      waiting.close();
    }
    const leases = [...this.leases].filter((lease) => lease.pool === pool);
    const running = leases.filter((lease) => !lease.probe);
    if (running.length > 0) {
      for (const { connection } of running)
        void Promise.resolve()
          .then(() => connection.break())
          .catch(() => undefined);
      await settlesWithin(
        Promise.all(running.map((lease) => lease.ended)),
        ORACLE_DISCONNECT_BREAK_MS,
      );
    }
    const silent = leases.filter(
      (lease) => this.leases.has(lease) && lease.transport?.connected,
    );
    if (silent.length === 0) return;
    for (const lease of silent) forceOracleDisconnect(lease.transport);
    // The closed socket wakes its operation on a later tick. The pool must not
    // use that session first, or the operation is never woken.
    await settlesWithin(
      Promise.all(silent.map((lease) => lease.ended)),
      ORACLE_FORCED_END_MS,
    );
  }

  private async closeOwnedPools(): Promise<void> {
    for (const operation of this.activeQueryOperations)
      operation.disconnected = true;
    const pools = new Set(this.pendingPools);
    if (this.pool) pools.add(this.pool);
    this.pool = null;
    this.connectionLost = false;
    this.replacement = null;
    this.pendingPools.clear();
    await Promise.all([...pools].map((pool) => this.closePool(pool)));
  }

  async cancelConnectionAttempt(attempt: Promise<unknown>): Promise<void> {
    if (
      attempt === this.connectionAttempt ||
      attempt === this.publishedConnectionAttempt
    ) {
      await this.disconnect();
    }
  }

  async disconnect(): Promise<void> {
    ++this.connectionEpoch;
    this.connectionAttempt = null;
    this.publishedConnectionAttempt = null;
    await this.closeOwnedPools();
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
    await Promise.all(
      [...this.activeQueryOperations].map(async (operation) => {
        if (operation.requestToken !== context.requestToken) {
          return;
        }
        operation.cancelled = true;
        await operation.connection?.break().catch(() => undefined);
      }),
    );
  }
  isConnected(): boolean {
    return this.pool !== null && !this.connectionLost;
  }

  private markLost(pool: oracledb.Pool): void {
    if (pool !== this.pool) return;
    this.connectionLost = true;
    this.lossMark += 1;
  }

  private markAnswered(pool: oracledb.Pool, mark: number): void {
    if (pool === this.pool && mark === this.lossMark) {
      this.connectionLost = false;
    }
  }

  /**
   * Drops a session that must not be reused. `answered`: the database answered
   * this session's last round trip (a server error or a successful rollback),
   * so the drop is not a loss. Otherwise the driver reports a loss until one
   * replacement session answers a ping: a single attempt, never a retry loop.
   */
  private async dropSession(
    pool: oracledb.Pool | null,
    connection: oracledb.Connection,
    answered: boolean,
  ): Promise<void> {
    if (answered || !pool || pool !== this.pool) {
      return dropOracleConnection(connection);
    }
    this.markLost(pool);
    const mark = this.lossMark;
    try {
      await dropOracleConnection(connection);
    } finally {
      void this.checkReplacement(pool, mark);
    }
  }

  /**
   * Opens a session while one that will be dropped is still in use, so that
   * the next operation need not wait for a logon. One attempt; a failure
   * changes nothing, and the next operation makes its own.
   */
  private openReplacement(pool: oracledb.Pool | null): void {
    if (!pool || pool !== this.pool || this.replacement) return;
    const { connectionsOpen, connectionsInUse, poolMax } =
      this.opener(pool).pool;
    if (connectionsOpen !== connectionsInUse || !(connectionsInUse < poolMax))
      return;
    const replacement = { pool, ...this.logOn(pool) };
    this.replacement = replacement;
    const settle = () => {
      const unclaimed = this.replacement === replacement;
      if (unclaimed) this.replacement = null;
      return unclaimed;
    };
    void replacement.opening
      .then((connection) => (settle() ? connection.close() : undefined))
      .catch(settle);
  }

  private opener(pool: oracledb.Pool): OracleSessionOpener {
    let opener = this.openers.get(pool);
    if (!opener) {
      opener = { pool, logons: 0, logonSince: 0 };
      this.openers.set(pool, opener);
    }
    return opener;
  }

  private logOn(pool: oracledb.Pool): OracleLogon {
    const opener = this.opener(pool);
    if (opener.logons++ === 0) opener.logonSince = Date.now();
    const ended = () => {
      const took = Date.now() - opener.logonSince;
      opener.logons--;
      opener.logonSince = Date.now();
      return took;
    };
    const opening = opener.pool.getConnection().then(
      (connection) => {
        const took = ended();
        // Nobody asks a replaced pool for a session again.
        if (this.opener(pool) !== opener) refuseOracleSessionReuse(connection);
        else
          this.logonPatienceMs = Math.max(ORACLE_LOGON_PATIENCE_MS, 3 * took);
        return connection;
      },
      (error) => {
        ended();
        throw error;
      },
    );
    return { opener, opening };
  }

  /** Whether a logon ended before its pool made no progress for too long. */
  private async endsInTime({ opener, opening }: OracleLogon): Promise<boolean> {
    const ended = opening.then(
      () => undefined,
      () => undefined,
    );
    for (;;) {
      const left = opener.logonSince + this.logonPatienceMs - Date.now();
      if (await settlesWithin(ended, Math.max(0, left))) return true;
      if (Date.now() - opener.logonSince >= this.logonPatienceMs) return false;
    }
  }

  private async openWhenAccepted(
    pool: oracledb.Pool,
    joined?: OracleLogon,
    check?: () => void,
  ): Promise<oracledb.Connection> {
    const until = Date.now() + ORACLE_LISTENER_BUSY_MS;
    for (let first = joined; ; first = undefined) {
      try {
        return await this.openSession(pool, first);
      } catch (error) {
        if (!isOracleListenerBusy(error) || Date.now() >= until) throw error;
      }
      await new Promise((resolve) =>
        setTimeout(resolve, ORACLE_LISTENER_RETRY_MS),
      );
      check?.();
      if (pool !== this.pool) throw oracleClosedError();
    }
  }

  /** Opens a session for an operation, which has sent nothing yet. */
  private async openSession(
    pool: oracledb.Pool,
    joined?: OracleLogon,
  ): Promise<oracledb.Connection> {
    const opener = this.opener(pool);
    const { connectionsOpen, connectionsInUse, poolMax } = opener.pool;
    // With all sessions in use, no logon is on its way.
    if (
      !joined &&
      (connectionsOpen > connectionsInUse ||
        connectionsInUse + opener.logons >= poolMax)
    )
      return opener.pool.getConnection();
    const first = joined ?? this.logOn(pool);
    if (
      (await this.endsInTime(first)) ||
      (first.opener === this.opener(pool) &&
        this.replacedPools >= ORACLE_MAX_REPLACED_POOLS)
    ) {
      if (!joined) return first.opening;
      // Its failure may be older than this operation.
      return first.opening.catch(() => {
        if (pool !== this.pool) throw oracleClosedError();
        return this.logOn(pool).opening;
      });
    }
    await this.replaceOpener(pool, first.opener);
    const second = this.logOn(pool).opening;
    const openings = [
      first.opening.catch(() => second),
      second.catch(async (error) => {
        // A busy listener is asked again at once, see openWhenAccepted.
        if (
          !isOracleListenerBusy(error) &&
          (await settlesWithin(first.opening, ORACLE_SLOW_LOGON_MS))
        )
          return first.opening;
        throw error;
      }),
    ];
    let taken: oracledb.Connection | undefined;
    try {
      taken = await Promise.race(openings);
      return taken;
    } finally {
      for (const opening of openings)
        void opening
          .then((other) => (other === taken ? undefined : other.close()))
          .catch(() => undefined);
    }
  }

  /** Sessions in use stay with the old pool, which closes them on release. */
  private async replaceOpener(
    pool: oracledb.Pool,
    hung: OracleSessionOpener,
  ): Promise<void> {
    if (pool !== this.pool) throw oracleClosedError();
    hung.next ??= this.createPool().catch((error) => {
      hung.next = undefined;
      throw error;
    });
    const next = await hung.next;
    if (pool !== this.pool) {
      void next.close(0).catch(() => undefined);
      throw oracleClosedError();
    }
    if (this.opener(pool) !== hung) return;
    this.openers.set(pool, { pool: next, logons: 0, logonSince: 0 });
    for (const lease of this.leases)
      if (lease.pool === pool) refuseOracleSessionReuse(lease.connection);
    // close() waits for the hung logon before it logs off a free session.
    const { connectionsOpen, connectionsInUse } = hung.pool;
    for (let free = connectionsOpen - connectionsInUse; free > 0; free--)
      void hung.pool
        .getConnection()
        .then(dropOracleConnection)
        .catch(() => undefined);
    this.replacedPools++;
    void hung.pool
      .close(ORACLE_REPLACED_POOL_DRAIN_SECONDS)
      .catch(() => undefined)
      .finally(() => {
        this.replacedPools--;
      });
  }

  private checkout(
    pool: oracledb.Pool,
    probe = false,
    check?: () => void,
  ): Promise<oracledb.Connection> {
    // The Thin pool opens sessions one by one and does not hand a released one
    // to a waiting request, so join a replacement that is still opening.
    const { connectionsOpen, connectionsInUse } = this.opener(pool).pool;
    let joined: OracleLogon | undefined;
    if (
      this.replacement?.pool === pool &&
      connectionsOpen <= connectionsInUse
    ) {
      joined = this.replacement;
      this.replacement = null;
    }
    // A check makes one attempt; only an operation is worth a second one.
    const opening = probe
      ? (joined ?? this.logOn(pool)).opening
      : this.openWhenAccepted(pool, joined, check);
    return new Promise((resolve, reject) => {
      const waiting = {
        pool,
        close: () =>
          reject(probe ? oracleConnectCancelled() : oracleClosedError()),
      };
      this.waitingCheckouts.add(waiting);
      opening.then(
        (connection) => {
          if (this.waitingCheckouts.delete(waiting))
            resolve(this.lease(pool, connection, probe));
          else void dropOracleConnection(connection).catch(() => undefined);
        },
        (error) => {
          this.waitingCheckouts.delete(waiting);
          reject(error);
        },
      );
    });
  }

  /** Tracks a session from its checkout until its close() has finished. */
  private lease(
    pool: oracledb.Pool,
    connection: oracledb.Connection,
    probe: boolean,
  ): oracledb.Connection {
    const transport = (
      connection as unknown as { _impl?: { nscon?: OracleTransport } }
    )._impl?.nscon;
    let end!: () => void;
    const lease: OracleLease = {
      pool,
      connection,
      probe,
      transport,
      ended: new Promise<void>((resolve) => {
        end = resolve;
      }),
    };
    this.leases.add(lease);
    if (transport) {
      const known = this.transports.get(pool) ?? new Set();
      for (const old of known) if (!old.connected) known.delete(old);
      known.add(transport);
      this.transports.set(pool, known);
    }
    const { close } = connection;
    const own = Object.hasOwn(connection, "close");
    connection.close = (async (...args: Parameters<typeof close>) => {
      if (own) connection.close = close;
      else Reflect.deleteProperty(connection, "close");
      try {
        await Reflect.apply(close, connection, args);
      } finally {
        this.leases.delete(lease);
        end();
      }
    }) as typeof close;
    return connection;
  }

  // The loss may have killed the pool's free sessions too: try each of them
  // before one new session, and never open a second one.
  private async checkReplacement(
    pool: oracledb.Pool,
    mark: number,
  ): Promise<void> {
    let opened = false;
    const { pool: current } = this.opener(pool);
    let free = current.connectionsOpen - current.connectionsInUse;
    for (; !opened && free >= 0; free--) {
      opened = current.connectionsOpen <= current.connectionsInUse;
      try {
        const conn = await this.checkout(pool, true);
        try {
          conn.callTimeout = this.getDbOperationTimeoutMs();
          await conn.ping();
        } catch (error) {
          refuseOracleSessionReuse(conn);
          throw error;
        } finally {
          await conn.close();
        }
        this.markAnswered(pool, mark);
        return;
      } catch {
        // Still lost; the next operation or the connection manager decides.
      }
    }
  }

  getEntityManifest(): DriverEntityManifest {
    return ORACLE_ENTITY_MANIFEST;
  }

  private async getConnection(
    operation?: OracleQueryOperation,
  ): Promise<oracledb.Connection> {
    for (;;) {
      const connection = await this.getProvenConnection(operation);
      if (connection) return connection;
    }
  }

  /** Undefined when the session may have run user code, and was dropped. */
  private async getProvenConnection(
    operation?: OracleQueryOperation,
  ): Promise<oracledb.Connection | undefined> {
    const check = () => {
      if (operation) checkOracleQueryOperation(operation);
    };
    check();
    const metadata = getMetadataContext();
    if (!this.pool) {
      throw new Error("[RapiDB] Oracle connection pool is not initialized.");
    }
    const pool = this.pool;
    let connection: oracledb.Connection;
    try {
      connection = await this.checkout(pool, false, check);
    } catch (error) {
      // As in PostgreSQL: only a confirmed loss (refused, unreachable, DNS)
      // marks the driver; the connection manager's check decides the rest.
      if (classifyConnectionLoss(error)?.confirmed) this.markLost(pool);
      throw error;
    }
    if (metadata) {
      if (metadata.signal.aborted) {
        await connection.close().catch(() => undefined);
        metadata.signal.throwIfAborted();
      }
      connection = new Proxy(connection, {
        get(target, property) {
          if (property === "execute")
            return (...args: unknown[]) =>
              withMetadataResource(
                () => target.break(),
                () => Reflect.apply(target.execute, target, args),
              );
          const value = Reflect.get(target, property, target);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });
    }
    if (operation) operation.connection = connection;
    // Cancellation before dispatch does not invalidate a successful checkout.
    let setupAnswered = true;
    try {
      check();
      connection.callTimeout = this.getDbOperationTimeoutMs();
      // Taken after the checkout: a reply to this round trip proves the
      // database answers now, even if the checkout waited out a loss.
      const mark = this.lossMark;
      let proven = true;
      try {
        proven = await this.setUpSession(connection, operation);
        // A checkout from the free list may involve no round trip; this does.
        this.markAnswered(pool, mark);
      } catch (setupError) {
        setupAnswered = isServerReportedQueryError(setupError);
        check();
        // A dead session: fail here, while nothing of the caller's was sent.
        if (!setupAnswered)
          throw pool === this.pool ? setupError : oracleClosedError(setupError);
        const session = oracleSession(connection);
        if (session && this.unprovenReads.has(session)) {
          if (pool !== this.pool) throw oracleClosedError(setupError);
          proven = false;
        }
      }
      check();
      if (proven) return connection;
    } catch (error) {
      if (operation) operation.connection = undefined;
      await this.dropSession(pool, connection, setupAnswered).catch(
        () => undefined,
      );
      throw error;
    }
    if (operation) operation.connection = undefined;
    await this.dropSession(pool, connection, true).catch(() => undefined);
    if (pool !== this.pool) throw oracleClosedError();
    return undefined;
  }

  /**
   * Sets a session up in one round trip. The same round trip checks the table
   * of a generated read, and proves that the session's previous read ran no
   * user code: a table can be replaced by a view after its check, so nobody
   * gets that session before its table has been compared again. False: no
   * proof, drop the session.
   */
  private async setUpSession(
    connection: oracledb.Connection,
    operation?: OracleQueryOperation,
  ): Promise<boolean> {
    const table = operation?.table;
    const session = oracleSession(connection);
    const last = session && this.unprovenReads.get(session);
    const writes = operation?.writes;
    if (!table && !last && !writes) {
      await connection.execute(ORACLE_SESSION_SETUP);
      return true;
    }
    // While paging, one check ends the previous read and starts the next.
    const sameTable =
      last && last.schema === table?.schema && last.table === table.table;
    const id = { dir: oracledb.BIND_OUT, type: oracledb.STRING };
    let answer:
      | { last?: string | null; plain?: string | null; temporary?: string }
      | undefined;
    try {
      const { outBinds } = await connection.execute<NonNullable<typeof answer>>(
        ORACLE_CHECKED_SESSION_SETUP,
        {
          lastOwner: sameTable ? null : (last?.schema ?? null),
          lastName: sameTable ? null : (last?.table ?? null),
          owner: table?.schema ?? null,
          name: table?.table ?? null,
          writeOwner: writes?.schema ?? null,
          writeName: writes?.table ?? null,
          last: id,
          plain: id,
          temporary: id,
        },
      );
      answer = outBinds;
    } catch (error) {
      if (last) throw error;
      await connection.execute(ORACLE_SESSION_SETUP);
      return true;
    }
    if (operation) {
      operation.plainTable = answer?.plain ?? undefined;
      operation.writesTemporaryTable = answer?.temporary === "Y";
    }
    if (!session || !last) return true;
    if ((sameTable ? answer?.plain : answer?.last) !== last.plainTable)
      return false;
    this.unprovenReads.delete(session);
    return true;
  }

  /** Whether a session may go back to the pool, to be proven at its next use. */
  private keepUnprovenRead(
    connection: oracledb.Connection,
    { table, plainTable }: OracleQueryOperation,
  ): boolean {
    const session = oracleSession(connection);
    if (!session || !table || !plainTable) return false;
    this.unprovenReads.set(session, { ...table, plainTable });
    return true;
  }

  private async withConnection<T>(
    run: (conn: oracledb.Connection) => Promise<T>,
  ): Promise<T> {
    const conn = await this.getConnection();
    try {
      return await run(conn);
    } finally {
      await conn.close();
    }
  }

  private async readStructuredConstraintKinds(
    conn: oracledb.Connection,
    schema: string,
    table: string,
  ): Promise<Map<string, OracleStructuredConstraintKind>> {
    const result = new Map<string, OracleStructuredConstraintKind>();
    try {
      const res = await conn.execute<{
        COLUMN_NAME: string;
        SEARCH_CONDITION_VC: string | null;
      }>(
        `SELECT cols.column_name, cons.search_condition_vc
         FROM all_constraints cons
         JOIN all_cons_columns cols
           ON cons.constraint_name = cols.constraint_name
          AND cons.owner = cols.owner
         WHERE cons.owner = :1
           AND cons.table_name = :2
           AND cons.constraint_type = 'C'
           AND cons.search_condition_vc IS NOT NULL`,
        [schema, table],
        { outFormat: oracledb.OUT_FORMAT_OBJECT, prefetchRows: 32 },
      );

      for (const row of res.rows ?? []) {
        const kind = parseOracleStructuredConstraintKind(
          row.SEARCH_CONDITION_VC,
        );
        if (!kind) {
          continue;
        }
        const existing = result.get(row.COLUMN_NAME);
        if (existing === "json") {
          continue;
        }
        result.set(row.COLUMN_NAME, kind);
      }
    } catch {}
    return result;
  }
  async listDatabases(): Promise<DatabaseInfo[]> {
    const conn = await this.getConnection();
    try {
      const res = await conn.execute<{
        ORA_DATABASE_NAME: string;
      }>(
        `SELECT ora_database_name FROM dual`,
        {},
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const name =
        res.rows?.[0]?.ORA_DATABASE_NAME ??
        this.config.serviceName ??
        this.config.database ??
        "ORACLE";
      return [{ name, schemas: [] }];
    } catch {
      return [
        {
          name: this.config.serviceName ?? this.config.database ?? "ORACLE",
          schemas: [],
        },
      ];
    } finally {
      await conn.close();
    }
  }
  async listSchemas(_database: string): Promise<SchemaInfo[]> {
    const conn = await this.getConnection();
    try {
      const res = await conn.execute<{
        OWNER: string;
      }>(
        `SELECT username AS owner
        FROM all_users
        WHERE username = sys_context('USERENV','SESSION_USER')
           OR oracle_maintained = 'N'
        ORDER BY CASE
                   WHEN username = sys_context('USERENV','SESSION_USER') THEN 0
                   ELSE 1
                 END,
                 username`,
        {},
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      return (res.rows ?? []).map((r) => ({ name: r.OWNER }));
    } catch {
      const res2 = await conn.execute<{
        USERNAME: string;
      }>(
        `SELECT sys_context('USERENV','SESSION_USER') AS username FROM dual`,
        {},
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const owner = res2.rows?.[0]?.USERNAME ?? this.config.username ?? "";
      return owner ? [{ name: owner }] : [];
    } finally {
      await conn.close();
    }
  }
  async listObjects(
    _database: string,
    schema: string,
    { exactName }: { exactName?: string } = {},
  ): Promise<TableInfo[]> {
    const binds = exactName === undefined ? [schema] : [schema, exactName];
    return this.withConnection(async (conn) => {
      const objects: TableInfo[] = [];
      const materializedViewRes = await conn.execute<{
        MVIEW_NAME: string;
        COMPILE_STATE: string | null;
      }>(
        `SELECT mview_name, compile_state
         FROM all_mviews
         WHERE owner = :1 ${exactName === undefined ? "" : "AND mview_name=:2"}`,
        binds,
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const materializedViews = materializedViewRes.rows ?? [];
      const materializedViewNames = new Set(
        materializedViews.map((row) => row.MVIEW_NAME),
      );
      const tableRes = await conn.execute<{
        OBJECT_NAME: string;
        OBJECT_TYPE: string;
      }>(
        `SELECT object_name, object_type
         FROM all_objects
         WHERE owner = :1
           AND object_type IN ('TABLE','VIEW','MATERIALIZED VIEW','FUNCTION','PROCEDURE','PACKAGE','SEQUENCE','TYPE')
           ${exactName === undefined ? "" : "AND object_name=:2"}
         ORDER BY object_type, object_name`,
        binds,
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      for (const r of tableRes.rows ?? []) {
        const rawType = r.OBJECT_TYPE.trim();
        if (
          rawType === "MATERIALIZED VIEW" ||
          (rawType === "TABLE" && materializedViewNames.has(r.OBJECT_NAME))
        ) {
          continue;
        }
        let type: TableInfo["type"];
        let routineIdentity: string | undefined;
        if (rawType === "TABLE") {
          type = "table";
        } else if (rawType === "VIEW") {
          type = "view";
        } else if (rawType === "FUNCTION") {
          type = "function";
        } else if (rawType === "PROCEDURE") {
          type = "procedure";
          routineIdentity = "oracle:procedure";
        } else if (rawType === "PACKAGE") {
          type = "procedure";
          routineIdentity = "oracle:package";
        } else if (rawType === "SEQUENCE") {
          type = "sequence";
        } else if (rawType === "TYPE") {
          type = "type";
        } else {
          continue;
        }
        objects.push({
          schema,
          name: r.OBJECT_NAME,
          type,
          ...(routineIdentity ? { routineIdentity } : {}),
        });
      }
      for (const row of materializedViews) {
        objects.push({
          schema,
          name: row.MVIEW_NAME,
          type: "materializedView",
        });
      }
      return objects;
    });
  }
  async describeTables(
    _database: string,
    schema: string,
    tables: readonly string[],
  ) {
    return this.withConnection(async (conn) => {
      // One collection bind keeps each SQL text constant. An IN list of N
      // binds is a new statement for every batch size, and hard parsing the
      // dictionary views took 0.3-1.8 s per call (cold 26ai, 10-1000 tables).
      const binds = [
        schema,
        { type: "SYS.ODCIVARCHAR2LIST", val: [...tables] },
      ];
      const options = {
        outFormat: oracledb.OUT_FORMAT_OBJECT,
        fetchArraySize: 512,
        prefetchRows: 512,
      };
      const inTables = "IN (SELECT column_value FROM TABLE(:2))";
      const columns = await conn.execute<
        OracleTableColumnRow & { TABLE_NAME: string }
      >(
        `SELECT c.table_name, c.column_name, c.data_type, c.data_type_owner, c.data_precision, c.data_scale,
                c.data_length, c.char_length, c.char_used, c.nullable, c.data_default, c.virtual_column, c.column_id,
                NVL((
                  SELECT DECODE(t.temporary, 'Y', 2, 1) FROM SYS.ALL_TABLES t
                  WHERE t.owner = c.owner AND t.table_name = c.table_name
                ), 0) AS base_table
         FROM all_tab_cols c
         WHERE c.owner = :1 AND c.hidden_column = 'NO' AND c.table_name ${inTables}
         ORDER BY c.table_name, c.column_id`,
        binds,
        options,
      );
      const identities = await conn.execute<{
        TABLE_NAME: string;
        COLUMN_NAME: string;
        GENERATION_TYPE: string | null;
      }>(
        `SELECT table_name, column_name, generation_type
         FROM all_tab_identity_cols
         WHERE owner = :1 AND table_name ${inTables}`,
        binds,
        options,
      );
      const constraints = await conn.execute<{
        TABLE_NAME: string;
        COLUMN_NAME: string;
        POSITION: number;
        CONSTRAINT_TYPE: "P" | "R" | "C";
        SEARCH_CONDITION_VC: string | null;
      }>(
        `SELECT cons.table_name, cols.column_name, cols.position, cons.constraint_type, cons.search_condition_vc
         FROM all_constraints cons
         JOIN all_cons_columns cols
           ON cons.constraint_name = cols.constraint_name AND cons.owner = cols.owner
         WHERE cons.owner = :1 AND cons.constraint_type IN ('P', 'R', 'C')
           AND cons.table_name ${inTables}`,
        binds,
        options,
      );
      const columnKey = (table: string, column: string) =>
        `${table}\u0000${column}`;
      const identityByColumn = new Map(
        (identities.rows ?? []).map((row) => [
          columnKey(row.TABLE_NAME, row.COLUMN_NAME),
          row.GENERATION_TYPE ?? "ALWAYS",
        ]),
      );
      const pkOrdinalByColumn = new Map<string, number>();
      const fkColumns = new Set<string>();
      const structuredKinds = new Map<string, OracleStructuredConstraintKind>();
      for (const row of constraints.rows ?? []) {
        const key = columnKey(row.TABLE_NAME, row.COLUMN_NAME);
        if (row.CONSTRAINT_TYPE === "P")
          pkOrdinalByColumn.set(key, row.POSITION);
        else if (row.CONSTRAINT_TYPE === "R") fkColumns.add(key);
        else {
          const kind = parseOracleStructuredConstraintKind(
            row.SEARCH_CONDITION_VC,
          );
          if (kind && structuredKinds.get(key) !== "json")
            structuredKinds.set(key, kind);
        }
      }
      const result = new Map<string, ColumnMeta[]>();
      for (const [table, rows] of groupCatalogRows(columns.rows ?? [])) {
        // Object, collection and XMLTYPE columns need the per-table type
        // lookups: leave such tables out so the caller describes them alone.
        if (rows.some((row) => row.DATA_TYPE_OWNER !== null)) continue;
        const source = { schema, table };
        result.set(
          table,
          rows.map((row) => {
            const key = columnKey(table, row.COLUMN_NAME);
            return this.catalogColumn(
              row,
              identityByColumn.get(key),
              pkOrdinalByColumn.get(key),
              fkColumns.has(key),
              structuredKinds.get(key),
              undefined,
              undefined,
              source,
            );
          }),
        );
      }
      return result;
    });
  }
  /** Oracle hides the columns of such a table and refuses every read of it. */
  async getUnreadableTableReason(
    _database: string,
    schema: string,
    table: string,
  ): Promise<string | undefined> {
    return this.withConnection(async (conn) => {
      const { rows } = await conn.execute<{
        PARENT_TABLE_NAME: string;
        PARENT_TABLE_COLUMN: string;
      }>(
        `SELECT parent_table_name, parent_table_column
         FROM SYS.ALL_NESTED_TABLES WHERE owner = :1 AND table_name = :2`,
        [schema, table],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const parent = rows?.[0];
      return parent
        ? `Oracle does not allow reading ${JSON.stringify(table)} directly: it stores the rows of the nested table column ${JSON.stringify(parent.PARENT_TABLE_COLUMN)} of ${JSON.stringify(parent.PARENT_TABLE_NAME)}. Open ${JSON.stringify(parent.PARENT_TABLE_NAME)} to see them.`
        : undefined;
    });
  }
  async describeTable(
    _database: string,
    schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    return this.withConnection(async (conn) => {
      const colRows = await this._readTableColumnsWithVirtualFallback(
        conn,
        schema,
        table,
      );
      const collectionByColumn = new Map<string, OracleCollection>();
      // Both joins below require a non-null DATA_TYPE_OWNER.
      const hasNamedTypes = colRows.some((row) => row.DATA_TYPE_OWNER !== null);
      if (hasNamedTypes)
        try {
          const collectionRes = await conn.execute<{
            COLUMN_NAME: string;
            COLL_TYPE: string;
            ELEM_TYPE_NAME: string;
            TYPE_OWNER: string;
            TYPE_NAME: string;
          }>(
            `SELECT tab.column_name,
                  coll.coll_type,
                  coll.elem_type_name,
                  tab.data_type_owner AS type_owner,
                  tab.data_type AS type_name
           FROM all_tab_columns tab
           JOIN all_coll_types coll
             ON coll.owner = tab.data_type_owner
            AND coll.type_name = tab.data_type
           WHERE tab.owner = :1 AND tab.table_name = :2`,
            [schema, table],
            { outFormat: oracledb.OUT_FORMAT_OBJECT },
          );
          for (const row of collectionRes.rows ?? []) {
            const kind = row.COLL_TYPE.trim().toUpperCase();
            if (kind !== "VARYING ARRAY" && kind !== "TABLE") continue;
            collectionByColumn.set(row.COLUMN_NAME, {
              kind: kind === "VARYING ARRAY" ? "varray" : "nestedTable",
              elementType: row.ELEM_TYPE_NAME.trim().toUpperCase(),
              owner: row.TYPE_OWNER,
              name: row.TYPE_NAME,
            });
          }
        } catch {}
      const objectByColumn = new Map<string, OracleObjectType>();
      if (hasNamedTypes)
        try {
          const objectRes = await conn.execute<{
            COLUMN_NAME: string;
            TYPE_OWNER: string;
            TYPE_NAME: string;
            ATTR_NAME: string;
            ATTR_TYPE_NAME: string;
            ATTR_NO: number;
          }>(
            `SELECT tab.column_name,
                  tab.data_type_owner AS type_owner,
                  tab.data_type AS type_name,
                  attr.attr_name,
                  attr.attr_type_name,
                  attr.attr_no
           FROM all_tab_columns tab
           JOIN all_type_attrs attr
             ON attr.owner = tab.data_type_owner
            AND attr.type_name = tab.data_type
           WHERE tab.owner = :1 AND tab.table_name = :2
           ORDER BY tab.column_id, attr.attr_no`,
            [schema, table],
            { outFormat: oracledb.OUT_FORMAT_OBJECT },
          );
          for (const row of objectRes.rows ?? []) {
            let objectType = objectByColumn.get(row.COLUMN_NAME);
            if (!objectType) {
              objectType = {
                owner: row.TYPE_OWNER,
                name: row.TYPE_NAME,
                attributes: [],
              };
              objectByColumn.set(row.COLUMN_NAME, objectType);
            }
            objectType.attributes.push({
              name: row.ATTR_NAME,
              nativeType: row.ATTR_TYPE_NAME.trim().toUpperCase(),
            });
          }
        } catch {}
      const keys = await conn.execute<{
        COLUMN_NAME: string;
        POSITION: number;
        CONSTRAINT_TYPE: "P" | "R";
      }>(
        `SELECT cols.column_name, cols.position, cons.constraint_type
         FROM all_constraints cons
         JOIN all_cons_columns cols
           ON cons.constraint_name = cols.constraint_name
           AND cons.owner = cols.owner
         WHERE cons.constraint_type IN ('P', 'R')
           AND cons.owner = :1
           AND cons.table_name = :2
         ORDER BY cols.position`,
        [schema, table],
        { outFormat: oracledb.OUT_FORMAT_OBJECT, prefetchRows: 32 },
      );
      const pkOrdinalByColumn = new Map<string, number>();
      const fkCols = new Set<string>();
      for (const key of keys.rows ?? []) {
        if (key.CONSTRAINT_TYPE === "P")
          pkOrdinalByColumn.set(key.COLUMN_NAME, key.POSITION);
        else fkCols.add(key.COLUMN_NAME);
      }
      const structuredConstraintKinds =
        await this.readStructuredConstraintKinds(conn, schema, table);
      const identityMap = new Map<
        string,
        "ALWAYS" | "BY DEFAULT" | "BY DEFAULT ON NULL"
      >();
      try {
        const idRes = await conn.execute<{
          COLUMN_NAME: string;
          GENERATION_TYPE: string;
        }>(
          `SELECT column_name, generation_type
           FROM all_tab_identity_cols
           WHERE owner = :1 AND table_name = :2`,
          [schema, table],
          { outFormat: oracledb.OUT_FORMAT_OBJECT },
        );
        for (const r of idRes.rows ?? []) {
          identityMap.set(
            r.COLUMN_NAME,
            (r.GENERATION_TYPE ?? "ALWAYS") as
              | "ALWAYS"
              | "BY DEFAULT"
              | "BY DEFAULT ON NULL",
          );
        }
      } catch {}
      const source = { schema, table };
      return colRows.map((r) =>
        this.catalogColumn(
          r,
          identityMap.get(r.COLUMN_NAME),
          pkOrdinalByColumn.get(r.COLUMN_NAME),
          fkCols.has(r.COLUMN_NAME),
          structuredConstraintKinds.get(r.COLUMN_NAME),
          collectionByColumn.get(r.COLUMN_NAME),
          objectByColumn.get(r.COLUMN_NAME),
          source,
        ),
      );
    });
  }
  private catalogColumn(
    r: OracleTableColumnRow,
    genType: string | undefined,
    primaryKeyOrdinal: number | undefined,
    isForeignKey: boolean,
    structuredKind: OracleStructuredConstraintKind | undefined,
    collection: OracleCollection | undefined,
    objectType: OracleObjectType | undefined,
    source: TableSource,
  ): ColumnMeta {
    const isComputed = r.VIRTUAL_COLUMN === "YES";
    const rawDefault = r.DATA_DEFAULT?.trim() ?? undefined;
    const computedExpression = isComputed ? rawDefault : undefined;
    const defaultValue =
      !isComputed && genType === undefined ? rawDefault : undefined;
    const baseType = oracleFullType(
      r.DATA_TYPE,
      r.DATA_PRECISION,
      r.DATA_SCALE,
      r.DATA_LENGTH,
      r.CHAR_LENGTH,
      r.CHAR_USED,
    );
    const displayType =
      structuredKind === "json"
        ? `${baseType} IS JSON`
        : structuredKind === "xml"
          ? `${baseType} IS XML`
          : baseType;
    return {
      ...(r.BASE_TABLE === 1 &&
      r.VIRTUAL_COLUMN === "NO" &&
      r.DATA_TYPE_OWNER === null
        ? { [REUSABLE_TABLE_COLUMN]: true, [TABLE_SOURCE]: source }
        : {}),
      ...(r.BASE_TABLE === 2 ? { sessionTemporaryTable: true } : {}),
      name: r.COLUMN_NAME,
      type: displayType,
      ...(collection
        ? {
            collectionKind: collection.kind,
            collectionElementType: collection.elementType,
            collectionTypeOwner: collection.owner,
            collectionTypeName: collection.name,
          }
        : {}),
      ...(objectType
        ? {
            objectTypeOwner: objectType.owner,
            objectTypeName: objectType.name,
            objectAttributes: objectType.attributes,
          }
        : {}),
      nullable: r.NULLABLE === "Y",
      defaultValue,
      identityGeneration:
        genType === undefined
          ? undefined
          : genType === "ALWAYS"
            ? "always"
            : "by_default",
      ...(genType === "ALWAYS" ? { isReadOnly: true } : {}),
      isComputed,
      computedExpression,
      generatedKind: isComputed ? "virtual" : undefined,
      isPersisted: isComputed ? false : undefined,
      isPrimaryKey: primaryKeyOrdinal !== undefined,
      primaryKeyOrdinal,
      isForeignKey,
    };
  }
  readonly rowIdentityOrderIsUnique = true;
  async getTableRowIdentityOrderExpressions(
    _database: string,
    schema: string,
    table: string,
  ): Promise<string[]> {
    return this.withConnection(async (conn) => {
      const res = await conn.execute<{ CNT: number }>(
        `SELECT COUNT(*) AS cnt
         FROM all_tables t
         WHERE t.owner = :1
           AND t.table_name = :2
           AND t.iot_type IS NULL
           AND NOT EXISTS (
             SELECT 1 FROM all_external_tables e
             WHERE e.owner = t.owner AND e.table_name = t.table_name
           )`,
        [schema, table],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      return Number(res.rows?.[0]?.CNT ?? 0) > 0 ? ["ROWID"] : [];
    });
  }
  async getErdRelations(
    _database: string,
    schema: string,
    tables: readonly string[],
  ) {
    return this.withConnection(async (conn) => {
      const result = await conn.execute<ErdRelationRow>(
        `WITH targets AS (SELECT column_value AS tbl FROM TABLE(:1))
         SELECT table_name AS "tbl",'T' AS "kind",NULL AS "key_name",NULL AS "col",
                NULL AS "ref_schema",NULL AS "ref_table",NULL AS "ref_col",0 AS pos
         FROM all_tables WHERE owner=:2 AND table_name IN (SELECT tbl FROM targets)
         UNION ALL
         SELECT i.table_name,'I',LENGTH(i.owner)||':'||i.owner||i.index_name,c.column_name,
                NULL,NULL,NULL,c.column_position
         FROM all_indexes i JOIN all_ind_columns c
           ON c.index_owner=i.owner AND c.index_name=i.index_name
         WHERE i.table_owner=:3 AND i.table_name IN (SELECT tbl FROM targets)
           AND (i.uniqueness='UNIQUE' OR EXISTS (
             SELECT 1 FROM all_constraints pk WHERE pk.owner=i.table_owner AND pk.table_name=i.table_name
               AND pk.constraint_type='P' AND pk.index_name=i.index_name
               AND (pk.index_owner IS NULL OR pk.index_owner=i.owner)))
         UNION ALL
         SELECT f.table_name,'F',f.constraint_name,a.column_name,p.owner,p.table_name,b.column_name,a.position
         FROM all_constraints f
         JOIN all_cons_columns a ON a.owner=f.owner AND a.constraint_name=f.constraint_name
         JOIN all_constraints p ON p.owner=f.r_owner AND p.constraint_name=f.r_constraint_name
         JOIN all_cons_columns b ON b.owner=p.owner AND b.constraint_name=p.constraint_name AND b.position=a.position
         WHERE f.constraint_type='R' AND f.owner=:4 AND f.table_name IN (SELECT tbl FROM targets)
         ORDER BY 1,2,3,8`,
        [
          { type: "SYS.ODCIVARCHAR2LIST", val: [...tables] },
          schema,
          schema,
          schema,
        ],
        {
          outFormat: oracledb.OUT_FORMAT_OBJECT,
          fetchArraySize: 512,
          prefetchRows: 512,
        },
      );
      return groupErdRelations(result.rows ?? []);
    });
  }
  async getIndexes(
    _database: string,
    schema: string,
    table: string,
  ): Promise<IndexMeta[]> {
    return this.withConnection(async (conn) =>
      (await this._readIndexes(conn, schema, table)).map(
        (entry) => entry.index,
      ),
    );
  }
  override async getIndexDDL(
    _database: string,
    schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    return this.withConnection(async (conn) => {
      const entry = (await this._readIndexes(conn, schema, table)).find(
        (candidate) => candidate.index.name === indexName,
      );
      if (!entry) {
        throw new Error(`Index "${indexName}" not found`);
      }
      const metadataDdl = await this._getMetadataDDL(
        conn,
        "INDEX",
        entry.owner,
        entry.indexName,
      );
      if (metadataDdl) {
        return metadataDdl;
      }
      const { index } = entry;
      const qualifiedTableName = this.qualifiedTableName("", schema, table);
      const columns = index.columns
        .map((column) => this.quoteIdentifier(column))
        .join(", ");
      if (index.primary) {
        return `ALTER TABLE ${qualifiedTableName} ADD PRIMARY KEY (${columns});`;
      }
      return `CREATE ${index.unique ? "UNIQUE " : ""}INDEX ${this.quoteIdentifier(entry.owner)}.${this.quoteIdentifier(entry.indexName)} ON ${qualifiedTableName} (${columns});`;
    });
  }
  private async _readIndexes(
    conn: oracledb.Connection,
    schema: string,
    table: string,
  ): Promise<Array<{ owner: string; indexName: string; index: IndexMeta }>> {
    const res = await conn.execute<{
      INDEX_OWNER: string;
      INDEX_NAME: string;
      COLUMN_NAME: string;
      UNIQUENESS: string;
      INDEX_TYPE: string;
    }>(
      `SELECT i.owner AS index_owner, i.index_name, c.column_name, i.uniqueness,
                CASE WHEN EXISTS (
                  SELECT 1 FROM all_constraints pk
                  WHERE pk.owner = i.table_owner AND pk.table_name = i.table_name
                    AND pk.constraint_type = 'P'
                    AND pk.index_name = i.index_name
                    AND (pk.index_owner IS NULL OR pk.index_owner = i.owner)
                ) THEN 'PRIMARY' ELSE 'NORMAL' END AS index_type
         FROM all_indexes i
         JOIN all_ind_columns c
           ON c.index_name = i.index_name AND c.index_owner = i.owner
         WHERE i.table_owner = :1 AND i.table_name = :2
         ORDER BY i.owner, i.index_name, c.column_position`,
      [schema, table],
      { outFormat: oracledb.OUT_FORMAT_OBJECT },
    );
    const map = new Map<
      string,
      { owner: string; indexName: string; index: IndexMeta }
    >();
    for (const r of res.rows ?? []) {
      const key = JSON.stringify([r.INDEX_OWNER, r.INDEX_NAME]);
      if (!map.has(key)) {
        map.set(key, {
          owner: r.INDEX_OWNER,
          indexName: r.INDEX_NAME,
          index: {
            name:
              r.INDEX_OWNER === schema
                ? r.INDEX_NAME
                : `${r.INDEX_OWNER}.${r.INDEX_NAME}`,
            columns: [],
            unique: r.UNIQUENESS === "UNIQUE",
            primary: r.INDEX_TYPE === "PRIMARY",
          },
        });
      }
      map.get(key)?.index.columns.push(r.COLUMN_NAME);
    }
    return [...map.values()];
  }
  async getForeignKeys(
    _database: string,
    schema: string,
    table: string,
  ): Promise<ForeignKeyMeta[]> {
    return this.withConnection((conn) =>
      this._readForeignKeys(conn, schema, table),
    );
  }
  private async _readForeignKeys(
    conn: oracledb.Connection,
    schema: string,
    table: string,
  ): Promise<ForeignKeyMeta[]> {
    const res = await conn.execute<{
      CONSTRAINT_NAME: string;
      COLUMN_NAME: string;
      R_OWNER: string;
      R_TABLE_NAME: string;
      R_COLUMN_NAME: string;
    }>(
      `SELECT fk.constraint_name,
              fkcol.column_name,
              pk.owner       AS r_owner,
              pk.table_name  AS r_table_name,
              pkcol.column_name AS r_column_name
       FROM all_constraints fk
       JOIN all_cons_columns fkcol
         ON fkcol.constraint_name = fk.constraint_name AND fkcol.owner = fk.owner
       JOIN all_constraints pk
         ON pk.constraint_name = fk.r_constraint_name AND pk.owner = fk.r_owner
       JOIN all_cons_columns pkcol
         ON pkcol.constraint_name = pk.constraint_name AND pkcol.owner = pk.owner
            AND pkcol.position = fkcol.position
       WHERE fk.constraint_type = 'R'
         AND fk.owner = :1 AND fk.table_name = :2
       ORDER BY fk.constraint_name, fkcol.position`,
      [schema, table],
      { outFormat: oracledb.OUT_FORMAT_OBJECT },
    );
    return (res.rows ?? []).map((r) => ({
      constraintName: r.CONSTRAINT_NAME,
      column: r.COLUMN_NAME,
      referencedSchema: r.R_OWNER,
      referencedTable: r.R_TABLE_NAME,
      referencedColumn: r.R_COLUMN_NAME,
    }));
  }
  async getConstraints(
    _database: string,
    schema: string,
    table: string,
    inputs?: import("./types").ConstraintInputs,
  ): Promise<import("./types").TableConstraintMeta[]> {
    // Await outside the pool: the pending read may need a session itself.
    const knownForeignKeys = await inputs?.foreignKeys;
    return this.withConnection(async (conn) => {
      const keyRes = await conn.execute<{
        CONSTRAINT_NAME: string;
        CONSTRAINT_TYPE: string;
        COLUMN_NAME: string;
      }>(
        `SELECT cons.constraint_name, cons.constraint_type, cols.column_name
         FROM all_constraints cons
         JOIN all_cons_columns cols
           ON cols.constraint_name = cons.constraint_name
          AND cols.owner = cons.owner
         WHERE cons.owner = :1
           AND cons.table_name = :2
           AND cons.constraint_type IN ('P', 'U')
         ORDER BY cons.constraint_name, cols.position`,
        [schema, table],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const constraints = new Map<
        string,
        import("./types").TableConstraintMeta
      >();
      for (const row of keyRes.rows ?? []) {
        const existing = constraints.get(row.CONSTRAINT_NAME);
        if (existing) {
          existing.columns.push(row.COLUMN_NAME);
          continue;
        }

        constraints.set(row.CONSTRAINT_NAME, {
          name: row.CONSTRAINT_NAME,
          kind: row.CONSTRAINT_TYPE === "P" ? "primary_key" : "unique",
          columns: [row.COLUMN_NAME],
          source: "catalog",
        });
      }

      const foreignKeys =
        knownForeignKeys ?? (await this._readForeignKeys(conn, schema, table));
      for (const foreignKey of foreignKeys) {
        const existing = constraints.get(foreignKey.constraintName);
        if (existing) {
          existing.columns.push(foreignKey.column);
          existing.referencedColumns = [
            ...(existing.referencedColumns ?? []),
            foreignKey.referencedColumn,
          ];
          continue;
        }

        constraints.set(foreignKey.constraintName, {
          name: foreignKey.constraintName,
          kind: "foreign_key",
          columns: [foreignKey.column],
          referencedSchema: foreignKey.referencedSchema,
          referencedTable: foreignKey.referencedTable,
          referencedColumns: [foreignKey.referencedColumn],
          source: "catalog",
        });
      }

      const readCheckConstraints = (conditionColumn: string) =>
        conn.execute<{
          CONSTRAINT_NAME: string;
          GENERATED: string | null;
          SEARCH_CONDITION: string | null;
        }>(
          `SELECT constraint_name, generated, ${conditionColumn} AS search_condition
           FROM all_constraints
           WHERE owner = :1
             AND table_name = :2
             AND constraint_type = 'C'
           ORDER BY constraint_name`,
          [schema, table],
          { outFormat: oracledb.OUT_FORMAT_OBJECT },
        );
      let res: Awaited<ReturnType<typeof readCheckConstraints>>;
      try {
        res = await readCheckConstraints("search_condition_vc");
      } catch (error) {
        if (!isOracleInvalidIdentifierError(error)) {
          throw error;
        }
        res = await readCheckConstraints("search_condition");
      }
      const checkConstraints = (res.rows ?? [])
        .filter(
          (row) =>
            row.GENERATED !== "GENERATED NAME" ||
            !/^\s*"(?:[^"]|"")+"\s+IS\s+NOT\s+NULL\s*$/i.test(
              row.SEARCH_CONDITION ?? "",
            ),
        )
        .map((row) => ({
          name: row.CONSTRAINT_NAME,
          kind: "check" as const,
          columns: [],
          checkExpression: row.SEARCH_CONDITION ?? undefined,
          source: "catalog" as const,
        }));
      return [...constraints.values(), ...checkConstraints];
    });
  }
  async getTriggers(
    _database: string,
    schema: string,
    table: string,
  ): Promise<import("./types").TriggerMeta[] | null> {
    return this.withConnection(async (conn) => {
      const res = await conn.execute<{
        TRIGGER_NAME: string;
        TRIGGER_TYPE: string;
        TRIGGERING_EVENT: string;
        STATUS: string;
        TRIGGER_BODY: string | null;
      }>(
        `SELECT trigger_name, trigger_type, triggering_event, status, trigger_body
         FROM all_triggers
         WHERE table_owner = :1
           AND table_name = :2
         ORDER BY trigger_name`,
        [schema, table],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      return (res.rows ?? []).map((row) => {
        const triggerType = row.TRIGGER_TYPE.toUpperCase();
        const triggeringEvent = row.TRIGGERING_EVENT.toUpperCase();
        const events: import("./types").TriggerMeta["events"] = [];
        if (triggeringEvent.includes("INSERT")) {
          events.push("insert");
        }
        if (triggeringEvent.includes("UPDATE")) {
          events.push("update");
        }
        if (triggeringEvent.includes("DELETE")) {
          events.push("delete");
        }
        if (events.length === 0) {
          events.push("unknown");
        }

        return {
          name: row.TRIGGER_NAME,
          timing: triggerType.includes("BEFORE")
            ? "before"
            : triggerType.includes("INSTEAD OF")
              ? "instead_of"
              : triggerType.includes("AFTER")
                ? "after"
                : "unknown",
          events,
          orientation: triggerType.includes("EACH ROW") ? "row" : "statement",
          enabled: row.STATUS === "ENABLED",
          definition: row.TRIGGER_BODY ?? undefined,
        };
      });
    });
  }
  override async getTriggerDDL(
    _database: string,
    schema: string,
    table: string,
    triggerName: string,
  ): Promise<string> {
    return this.withConnection(async (conn) => {
      const res = await conn.execute<{
        OWNER: string;
        DESCRIPTION: string | null;
        WHEN_CLAUSE: string | null;
        TRIGGER_BODY: string | null;
      }>(
        `SELECT owner, description, when_clause, trigger_body
         FROM all_triggers
         WHERE table_owner = :1
           AND table_name = :2
           AND trigger_name = :3`,
        [schema, table, triggerName],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const row = res.rows?.[0];
      if (!row) {
        throw new Error(`Trigger "${triggerName}" not found`);
      }

      const metadataDdl = await this._getMetadataDDL(
        conn,
        "TRIGGER",
        row.OWNER,
        triggerName,
      );
      if (metadataDdl) {
        return metadataDdl;
      }
      const qualifiedName = `${this.quoteIdentifier(row.OWNER)}.${this.quoteIdentifier(triggerName)}`;
      const description = (row.DESCRIPTION ?? "")
        .trim()
        .replace(
          /^(?:"(?:[^"]|"")+"|[\w$#]+)(?:\s*\.\s*(?:"(?:[^"]|"")+"|[\w$#]+))?/,
          () => qualifiedName,
        );
      const whenClause = row.WHEN_CLAUSE?.trim();
      const body = row.TRIGGER_BODY?.trim() || "BEGIN\n  NULL;\nEND;";
      return [
        `CREATE OR REPLACE TRIGGER ${description || qualifiedName}`,
        ...(whenClause ? [`WHEN (${whenClause})`] : []),
        body,
      ].join("\n");
    });
  }
  async getCreateTableDDL(
    _database: string,
    schema: string,
    table: string,
  ): Promise<string> {
    const conn = await this.getConnection();
    try {
      const objectType = await this._resolveDdlObjectType(conn, schema, table);
      if (objectType) {
        const metadataObjectType =
          objectType === "MATERIALIZED VIEW" ? "MATERIALIZED_VIEW" : objectType;
        const ddl = await this._getMetadataDDL(
          conn,
          metadataObjectType,
          schema,
          table,
        );
        if (ddl) {
          return ddl;
        }
      }
      if (objectType === "VIEW") {
        return await this._fallbackViewDDL(conn, schema, table);
      }
      if (objectType === "TABLE") {
        return await this._fallbackDDL(conn, schema, table);
      }
      if (objectType === "MATERIALIZED VIEW") {
        return `-- Materialized view DDL not available for "${schema}"."${table}"`;
      }
      try {
        const viewDdl = await this._fallbackViewDDL(conn, schema, table);
        if (!isUnavailableOracleDdl(viewDdl)) {
          return viewDdl;
        }
      } catch {}
      try {
        const tableDdl = await this._fallbackDDL(conn, schema, table);
        if (!isUnavailableOracleDdl(tableDdl)) {
          return tableDdl;
        }
      } catch {}
      return `-- DDL not available for "${schema}"."${table}"`;
    } catch {
      return `-- DDL not available for "${schema}"."${table}"`;
    } finally {
      await conn.close();
    }
  }
  async getObjectDefinition(
    _database: string,
    schema: string,
    name: string,
    kind: DdlOnlyDbObjectKind,
  ): Promise<string | null> {
    return this.withConnection(async (conn) => {
      if (kind === "sequence") {
        const metadataDdl = await this._getMetadataDDL(
          conn,
          "SEQUENCE",
          schema,
          name,
        );
        if (metadataDdl) {
          return metadataDdl;
        }

        return await this._fallbackSequenceDDL(conn, schema, name);
      }

      return await this._getMetadataDDL(conn, "TYPE", schema, name);
    });
  }
  private async _resolveDdlObjectType(
    conn: oracledb.Connection,
    schema: string,
    objectName: string,
  ): Promise<"TABLE" | "VIEW" | "MATERIALIZED VIEW" | null> {
    const owner = schema;
    const name = objectName;
    const obj = oracledb.OUT_FORMAT_OBJECT;
    const materializedViewRes = await conn.execute<{
      MVIEW_NAME: string;
    }>(
      `SELECT mview_name FROM all_mviews
       WHERE owner = :1 AND mview_name = :2 AND ROWNUM = 1`,
      [owner, name],
      { outFormat: obj },
    );
    if (materializedViewRes.rows?.[0]?.MVIEW_NAME) {
      return "MATERIALIZED VIEW";
    }
    try {
      const objRes = await conn.execute<{
        OBJECT_TYPE: string;
      }>(
        `SELECT object_type FROM all_objects
         WHERE owner = :1 AND object_name = :2
           AND object_type IN ('TABLE','VIEW') AND ROWNUM = 1`,
        [owner, name],
        { outFormat: obj },
      );
      const objectType = objRes.rows?.[0]?.OBJECT_TYPE;
      if (objectType === "TABLE" || objectType === "VIEW") {
        return objectType;
      }
    } catch {}
    try {
      const viewRes = await conn.execute<{
        VIEW_NAME: string;
      }>(
        `SELECT view_name FROM all_views
         WHERE owner = :1 AND view_name = :2 AND ROWNUM = 1`,
        [owner, name],
        { outFormat: obj },
      );
      if (viewRes.rows?.[0]?.VIEW_NAME) {
        return "VIEW";
      }
    } catch {}
    try {
      const tableRes = await conn.execute<{
        TABLE_NAME: string;
      }>(
        `SELECT table_name FROM all_tables
         WHERE owner = :1 AND table_name = :2 AND ROWNUM = 1`,
        [owner, name],
        { outFormat: obj },
      );
      if (tableRes.rows?.[0]?.TABLE_NAME) {
        return "TABLE";
      }
    } catch {}
    return null;
  }
  private async _fallbackViewDDL(
    conn: oracledb.Connection,
    schema: string,
    view: string,
  ): Promise<string> {
    const res = await conn.execute<{
      TEXT: unknown;
    }>(
      `SELECT text FROM all_views WHERE owner = :1 AND view_name = :2`,
      [schema, view],
      { outFormat: oracledb.OUT_FORMAT_OBJECT },
    );
    const row = res.rows?.[0];
    if (!row?.TEXT) {
      return `-- View source not available for "${schema}"."${view}"`;
    }
    const text = await this._consumeLob(row.TEXT);
    const cleanText = toOracleDdlText(text);
    return cleanText
      ? `CREATE OR REPLACE VIEW ${this.qualifiedTableName("", schema, view)} AS\n${cleanText}`
      : `-- View source not available for "${schema}"."${view}"`;
  }
  private async _getMetadataDDL(
    conn: oracledb.Connection,
    objectType:
      | "TABLE"
      | "VIEW"
      | "MATERIALIZED_VIEW"
      | "SEQUENCE"
      | "TYPE"
      | "PACKAGE"
      | "TRIGGER"
      | "INDEX",
    schema: string,
    objectName: string,
  ): Promise<string | null> {
    try {
      await conn.execute(ORACLE_DDL_TRANSFORM_BLOCK);
    } catch {}
    try {
      const res = await conn.execute<{
        DDL: unknown;
      }>(
        `SELECT DBMS_METADATA.GET_DDL('${objectType}', :1, :2) AS ddl FROM dual`,
        [objectName, schema],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const ddl = await this._consumeLob(res.rows?.[0]?.DDL);
      return toOracleDdlText(ddl);
    } catch {
      return null;
    } finally {
      // The transform is session state that a user's own GET_DDL would show.
      await conn
        .execute(ORACLE_DDL_TRANSFORM_RESET)
        .catch(() => refuseOracleSessionReuse(conn));
    }
  }
  private async _fallbackSequenceDDL(
    conn: oracledb.Connection,
    schema: string,
    sequenceName: string,
  ): Promise<string> {
    try {
      const res = await conn.execute<{
        MIN_VALUE: string | number | null;
        MAX_VALUE: string | number | null;
        INCREMENT_BY: string | number;
        CYCLE_FLAG: string | null;
        ORDER_FLAG: string | null;
        CACHE_SIZE: string | number | null;
        LAST_NUMBER: string | number | null;
      }>(
        `SELECT min_value,
                max_value,
                increment_by,
                cycle_flag,
                order_flag,
                cache_size,
                last_number
         FROM all_sequences
         WHERE sequence_owner = :1
           AND sequence_name = :2`,
        [schema, sequenceName],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );

      const row = res.rows?.[0];
      if (!row) {
        return `-- Sequence DDL unavailable for "${schema}"."${sequenceName}": sequence metadata not found or not accessible.`;
      }

      const minValue =
        row.MIN_VALUE !== null && row.MIN_VALUE !== undefined
          ? `MINVALUE ${String(row.MIN_VALUE)}`
          : "NOMINVALUE";
      const maxValue =
        row.MAX_VALUE !== null && row.MAX_VALUE !== undefined
          ? `MAXVALUE ${String(row.MAX_VALUE)}`
          : "NOMAXVALUE";
      const cacheValue =
        row.CACHE_SIZE !== null && row.CACHE_SIZE !== undefined
          ? Number(row.CACHE_SIZE) > 0
            ? `CACHE ${String(row.CACHE_SIZE)}`
            : "NOCACHE"
          : "NOCACHE";
      const startWith =
        row.LAST_NUMBER !== null && row.LAST_NUMBER !== undefined
          ? `START WITH ${String(row.LAST_NUMBER)}`
          : undefined;

      const parts = [
        `CREATE SEQUENCE ${this.quoteIdentifier(schema)}.${this.quoteIdentifier(sequenceName)}`,
        `INCREMENT BY ${String(row.INCREMENT_BY)}`,
        minValue,
        maxValue,
        startWith,
        cacheValue,
        row.CYCLE_FLAG === "Y" ? "CYCLE" : "NOCYCLE",
        row.ORDER_FLAG === "Y" ? "ORDER" : "NOORDER",
      ].filter((part): part is string => Boolean(part));

      return `${parts.join(" ")};`;
    } catch (error: unknown) {
      return `-- Sequence DDL unavailable for "${schema}"."${sequenceName}": ${oracleErrorMessage(error)}`;
    }
  }
  private async _consumeLob(
    lob: unknown,
    checkCancellation?: () => void,
  ): Promise<string | Buffer | null> {
    if (!lob) return null;
    if (!isOracleLobLike(lob)) {
      return typeof lob === "string" || Buffer.isBuffer(lob) ? lob : null;
    }
    try {
      checkCancellation?.();
      if (typeof lob.getData === "function") {
        const data = await lob.getData();
        return data;
      }
      return null;
    } finally {
      if (typeof lob.destroy === "function") {
        lob.destroy();
      } else if (typeof lob.close === "function") {
        await lob.close().catch(() => {});
      }
    }
  }
  private async _fallbackDDL(
    conn: oracledb.Connection,
    schema: string,
    table: string,
  ): Promise<string> {
    const OBJ = oracledb.OUT_FORMAT_OBJECT;
    const colRows = await this._readTableColumnsWithVirtualFallback(
      conn,
      schema,
      table,
    );
    const identityMap = new Map<
      string,
      "ALWAYS" | "BY DEFAULT" | "BY DEFAULT ON NULL"
    >();
    try {
      const idRes = await conn.execute<{
        COLUMN_NAME: string;
        GENERATION_TYPE: string;
      }>(
        `SELECT column_name, generation_type
         FROM all_tab_identity_cols
         WHERE owner = :1 AND table_name = :2`,
        [schema, table],
        { outFormat: OBJ },
      );
      for (const r of idRes.rows ?? []) {
        identityMap.set(
          r.COLUMN_NAME,
          (r.GENERATION_TYPE ?? "ALWAYS") as
            | "ALWAYS"
            | "BY DEFAULT"
            | "BY DEFAULT ON NULL",
        );
      }
    } catch {}
    const pkCols: string[] = [];
    let pkConstraintName = "";
    try {
      const pkRes = await conn.execute<{
        COLUMN_NAME: string;
        CONSTRAINT_NAME: string;
      }>(
        `SELECT cols.column_name, cons.constraint_name
         FROM all_constraints cons
         JOIN all_cons_columns cols
           ON cons.constraint_name = cols.constraint_name
           AND cons.owner = cols.owner
         WHERE cons.constraint_type = 'P'
           AND cons.owner = :1 AND cons.table_name = :2
         ORDER BY cols.position`,
        [schema, table],
        { outFormat: OBJ },
      );
      for (const r of pkRes.rows ?? []) {
        pkCols.push(r.COLUMN_NAME);
        pkConstraintName = pkConstraintName || r.CONSTRAINT_NAME;
      }
    } catch {}
    const colLines = colRows.map((r) => {
      const typ = oracleFullType(
        r.DATA_TYPE,
        r.DATA_PRECISION,
        r.DATA_SCALE,
        r.DATA_LENGTH,
        r.CHAR_LENGTH,
        r.CHAR_USED,
      );
      const nullable = r.NULLABLE === "Y" ? "" : " NOT NULL";
      if (r.VIRTUAL_COLUMN === "YES") {
        const expression = r.DATA_DEFAULT?.trim() ?? "";
        return `  ${this.quoteIdentifier(r.COLUMN_NAME)} ${typ} GENERATED ALWAYS AS (${expression}) VIRTUAL${nullable}`;
      }
      const genType = identityMap.get(r.COLUMN_NAME);
      if (genType !== undefined) {
        const genClause =
          genType === "ALWAYS"
            ? "GENERATED ALWAYS AS IDENTITY"
            : genType === "BY DEFAULT ON NULL"
              ? "GENERATED BY DEFAULT ON NULL AS IDENTITY"
              : "GENERATED BY DEFAULT AS IDENTITY";
        return `  ${this.quoteIdentifier(r.COLUMN_NAME)} ${typ} ${genClause}${nullable}`;
      }
      let defClause = "";
      if (r.DATA_DEFAULT) {
        const raw = r.DATA_DEFAULT.trim();
        if (!raw.toLowerCase().includes(".nextval")) {
          defClause = ` DEFAULT ${raw}`;
        }
      }
      return `  ${this.quoteIdentifier(r.COLUMN_NAME)} ${typ}${nullable}${defClause}`;
    });
    if (pkCols.length > 0) {
      const pkColList = pkCols.map((c) => this.quoteIdentifier(c)).join(", ");
      const constraintClause = pkConstraintName
        ? `CONSTRAINT ${this.quoteIdentifier(pkConstraintName)} PRIMARY KEY (${pkColList})`
        : `PRIMARY KEY (${pkColList})`;
      colLines.push(`  ${constraintClause}`);
    }
    return `CREATE TABLE ${this.qualifiedTableName("", schema, table)} (\n${colLines.join(",\n")}\n);`;
  }
  private async _readTableColumnsWithVirtualFallback(
    conn: oracledb.Connection,
    schema: string,
    table: string,
  ): Promise<OracleTableColumnRow[]> {
    const owner = schema;
    const tableName = table;
    try {
      const res = await conn.execute<OracleTableColumnRow>(
        `SELECT column_name, data_type, data_type_owner, data_precision, data_scale,
                data_length, char_length, char_used, nullable, data_default, virtual_column, column_id,
                NVL((
                  SELECT DECODE(t.temporary, 'Y', 2, 1) FROM SYS.ALL_TABLES t
                  WHERE t.owner = c.owner AND t.table_name = c.table_name
                ), 0) AS base_table
         FROM all_tab_cols c
         WHERE owner = :1 AND table_name = :2 AND hidden_column = 'NO'
         ORDER BY column_id`,
        [owner, tableName],
        { outFormat: oracledb.OUT_FORMAT_OBJECT, prefetchRows: 64 },
      );
      return (res.rows ?? []).map((row) => ({
        ...row,
        VIRTUAL_COLUMN:
          row.DATA_TYPE?.toUpperCase() === "XMLTYPE" &&
          !row.DATA_DEFAULT?.trim()
            ? "NO"
            : row.VIRTUAL_COLUMN,
      }));
    } catch (error) {
      if (!isOracleInvalidIdentifierError(error)) {
        throw error;
      }
      const res = await conn.execute<
        Omit<OracleTableColumnRow, "VIRTUAL_COLUMN">
      >(
        `SELECT column_name, data_type, data_type_owner, data_precision, data_scale,
                data_length, char_length, char_used, nullable, data_default, column_id
         FROM all_tab_columns
         WHERE owner = :1 AND table_name = :2
         ORDER BY column_id`,
        [owner, tableName],
        { outFormat: oracledb.OUT_FORMAT_OBJECT, prefetchRows: 64 },
      );
      return (res.rows ?? []).map((row) => ({
        ...row,
        VIRTUAL_COLUMN: "NO",
      }));
    }
  }
  async getRoutineDefinition(
    _database: string,
    schema: string,
    name: string,
    kind: "function" | "procedure",
    routineIdentity?: string,
  ): Promise<string> {
    return this.withConnection(async (conn) => {
      const parsedIdentity = parseOracleRoutineIdentity(routineIdentity);
      if (kind === "procedure" && parsedIdentity?.kind === "package") {
        const metadataDdl = await this._getMetadataDDL(
          conn,
          "PACKAGE",
          schema,
          name,
        );
        if (metadataDdl) {
          return metadataDdl;
        }

        const packageSource = await conn.execute<{
          TEXT: string;
        }>(
          `SELECT text FROM all_source
           WHERE owner = :1 AND name = :2
             AND type = 'PACKAGE'
           ORDER BY line`,
          [schema, name],
          { outFormat: oracledb.OUT_FORMAT_OBJECT },
        );
        const packageLines = (packageSource.rows ?? []).map((r) => r.TEXT);
        if (packageLines.length > 0) {
          return `CREATE OR REPLACE ${packageLines.join("")}`;
        }

        return `-- Source not available for package ${schema}.${name}`;
      }

      const sourceType =
        kind === "function"
          ? "FUNCTION"
          : parsedIdentity?.kind === "procedure"
            ? "PROCEDURE"
            : "PROCEDURE";
      const res = await conn.execute<{
        TEXT: string;
      }>(
        `SELECT text FROM all_source
         WHERE owner = :1 AND name = :2
           AND type = :3
         ORDER BY line`,
        [schema, name, sourceType],
        { outFormat: oracledb.OUT_FORMAT_OBJECT },
      );
      const lines = (res.rows ?? []).map((r) => r.TEXT);
      if (lines.length === 0) {
        return `-- Source not available for ${kind} ${schema}.${name}`;
      }
      return `CREATE OR REPLACE ${lines.join("")}`;
    });
  }

  private async prepareReadOnlySelect(
    conn: oracledb.Connection,
    sql: string,
    plan: NonNullable<
      Extract<
        ReturnType<typeof singleReadOnlySelect>,
        { sql: string }
      >["oracle"]
    >,
    operation: OracleQueryOperation,
  ): ReturnType<typeof bindOracleRead> {
    const check = () => checkOracleQueryOperation(operation);
    try {
      return await bindOracleRead(
        sql,
        plan.range,
        plan.query,
        async (table) => {
          const source = table.map(quoteOracleReadName).join(".");
          const info = await this.describeSelect(
            conn,
            `SELECT * FROM ${source} WHERE 1 = 0`,
            check,
          );
          if (!info.metaData?.length) throw new OracleReadBindingError();
          return info.metaData.map(oracleReadColumn);
        },
        async (table, column, correlation) => {
          const source = table.map(quoteOracleReadName).join(".");
          const alias = quoteOracleReadName(correlation);
          const field = quoteOracleReadName(column);
          try {
            const info = await this.describeSelect(
              conn,
              `SELECT ${alias}.${field} FROM ${source} ${alias} WHERE 1 = 0`,
              check,
            );
            if (info.metaData?.length === 1 && info.metaData[0].name === column)
              return oracleReadColumn(info.metaData[0]);
            throw new OracleReadBindingError();
          } catch (error) {
            check();
            if (
              error instanceof Error &&
              (error as oracledb.DBError).errorNum === 904 &&
              error.message.includes(`${alias}.${field}`)
            ) {
              return undefined;
            }
            throw error;
          }
        },
      );
    } catch (error) {
      if (error instanceof OracleReadBindingError)
        throw markRequestRefusal(error);
      throw error;
    }
  }

  async query(
    sql: string,
    params?: unknown[],
    operationContext?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    const read = operationContext?.readOnly
      ? singleReadOnlySelect(
          sql,
          "oracle",
          operationContext[TABLE_PROJECTION] ? params?.length : 0,
        )
      : undefined;
    if (read && "reason" in read)
      throw markQueryNotSent(new Error(read.reason));
    const signal = operationContext?.signal;
    signal?.throwIfAborted();
    const limit = queryCollectionLimit(operationContext?.hardCap);
    const start = Date.now();
    let script: string[] | undefined;
    if (!read && !params?.length) {
      try {
        script = splitOracleStatements(sql.trim());
      } catch (error) {
        throw markQueryNotSent(error);
      }
      if (script.length === 0)
        return { columns: [], rows: [], rowCount: 0, executionTimeMs: 0 };
    }
    const operation: OracleQueryOperation = {
      requestToken: operationContext?.requestToken,
      signal,
      deadline: operationContext?.deadline,
      cancelled: false,
    };
    const generatedRead = operationContext?.[GENERATED_TABLE_READ] === true;
    // Read-only mode never keeps the session of another schema's table.
    if (
      generatedRead &&
      !(read?.oracle && this.isForeignOracleSchema(read.oracle.query))
    )
      operation.table = operationContext[TABLE_SOURCE];
    const abort = () => {
      operation.cancelled = true;
      void operation.connection?.break().catch(() => undefined);
    };
    signal?.addEventListener("abort", abort, { once: true });
    this.activeQueryOperations.add(operation);
    const pool = this.pool;
    let conn: oracledb.Connection | undefined;
    let failed = false;
    // The database answered the session's last round trip (see dropSession).
    let sessionAnswered = true;
    const resultSets: QueryResultSet[] = [];
    const budget = {
      rows: limit ?? Infinity,
      columns: ORACLE_MAX_RETAINED_RESULT_COLUMNS,
      sets: ORACLE_MAX_RETAINED_RESULT_SETS,
    };
    let resultSetsTruncated = false;
    const warnings = new Set<string>();
    const retainedResults = (rowCountWithoutSets = 0): QueryResult => ({
      columns: resultSets[0]?.columns ?? [],
      columnMeta: resultSets[0]?.columnMeta ?? [],
      rows: resultSets[0]?.rows ?? [],
      rowCount: resultSets.length
        ? resultSets.reduce((total, set) => total + set.rowCount, 0)
        : rowCountWithoutSets,
      executionTimeMs: Date.now() - start,
      ...(resultSets.length ? { resultSets } : {}),
      ...(resultSets.some((set) => set.truncated) ? { truncated: true } : {}),
      ...(resultSetsTruncated ? { resultSetsTruncated: true } : {}),
      ...(warnings.size ? { warnings: [...warnings] } : {}),
    });
    let totalAffected = 0;
    let dispatched = false;
    let statementCount = 0;
    let completedStatements = 0;
    let pendingWork: OracleScriptWork = "none";
    let committedWork: OracleScriptWork = "none";
    const savepoints = new Map<string, OracleScriptWork>();
    let lastCommit:
      | {
          number: number;
          head: string;
          afterRollback: boolean;
          failed?: boolean;
        }
      | undefined;
    let possibleCommit:
      | { number: number; head: string; failed?: boolean }
      | undefined;
    let failingDdlMayHaveCommitted = false;
    let rolledBackWork = false;
    let independentCommit = false;
    let conditionalDdl: { number: number; head: string } | undefined;
    let failingMayCommit = false;
    let failingDdl = false;
    let failingHead: string | undefined;
    let closingCommit = false;
    let countedDml = false;
    let controlsTransactions = false;
    let editorEarlierMayCommit = false;
    let editorFailingMayCommit = false;
    let mayKeepSession = false;
    let keepReadSession = false;
    try {
      conn = await this.getConnection(operation);
      checkOracleQueryOperation(operation);
      mayKeepSession =
        operation.plainTable !== undefined &&
        !operationContext?.ownSession &&
        !(read && operationContext?.allowShortRead);
      if (!mayKeepSession) {
        // Not for a single query, which would only pay for a second logon.
        const now = Date.now();
        if (now - this.lastUserCodeAt < ORACLE_IDLE_SESSION_SECONDS * 1000)
          this.openReplacement(pool);
        this.lastUserCodeAt = now;
      }
      let preparedRead: Awaited<ReturnType<typeof bindOracleRead>> | undefined;
      if (read) {
        if (!read.oracle) throw new OracleReadBindingError();
        await conn.execute("SET TRANSACTION READ ONLY", [], {
          autoCommit: false,
        });
        checkOracleQueryOperation(operation);
        preparedRead = await this.prepareReadOnlySelect(
          conn,
          sql,
          read.oracle,
          operation,
        );
      }
      const statements =
        preparedRead !== undefined ? [preparedRead.sql] : (script ?? [sql]);
      statementCount = statements.length;
      if (statementCount === 1)
        operation.projection = operationContext?.[TABLE_PROJECTION];
      for (const stmt of statements) {
        checkOracleQueryOperation(operation);
        let tokens: SqlCapToken[] = [];
        try {
          tokens = scanSqlForCap(stmt, "oracle");
        } catch {}
        const head = tokens[0]?.text.toUpperCase();
        const second = tokens[1]?.text.toUpperCase() ?? "";
        const sessionControl =
          (head === "ALTER" && second === "SESSION") ||
          (head === "SET" && /^(ROLE|TRANSACTION|CONSTRAINTS?)$/.test(second));
        const ddl =
          !sessionControl &&
          /^(CREATE|ALTER|DROP|TRUNCATE|RENAME|GRANT|REVOKE|COMMENT)$/.test(
            head ?? "",
          );
        failingHead = head;
        editorFailingMayCommit =
          ddl ||
          !(
            sessionControl ||
            /^(SELECT|WITH|INSERT|UPDATE|DELETE|MERGE|ROLLBACK|SAVEPOINT)$/.test(
              head ?? "",
            )
          );
        failingDdl = operationContext?.ownSession === true && ddl;
        failingMayCommit =
          !ddl &&
          !sessionControl &&
          !/^(SELECT|WITH|INSERT|UPDATE|DELETE|MERGE|COMMIT|ROLLBACK|SAVEPOINT)$/.test(
            head ?? "",
          );
        const readConnection = conn;
        const sample =
          operationContext?.allowShortRead !== true ||
          statementCount !== 1 ||
          params?.length ||
          limit === undefined
            ? undefined
            : isOracleNumberSeries(stmt)
              ? { batchSize: 512 }
              : preparedRead !== undefined && ORACLE_PLAIN_SCAN.test(sql)
                ? {
                    batchSize: 100,
                    confirm: () => plainOracleTable(readConnection, sql),
                  }
                : undefined;
        const result = await this._execOne(
          conn,
          stmt,
          params,
          start,
          limit,
          operation,
          budget,
          () => {
            dispatched = true;
          },
          preparedRead?.displayNames,
          sample,
        );
        completedStatements++;
        editorEarlierMayCommit ||= editorFailingMayCommit;
        if (!read) {
          controlsTransactions ||=
            /^(SET|SAVEPOINT|COMMIT|ROLLBACK)$/.test(head ?? "") &&
            (head !== "SET" || /^\s*SET\s+TRANSACTION\b/i.test(stmt));
          if ((result.affectedRows ?? 0) > 0) pendingWork = "some";
          if (failingMayCommit) {
            rolledBackWork ||= pendingWork !== "none";
            pendingWork = "maybe";
            committedWork = moreOracleScriptWork(committedWork, "maybe");
            savepoints.clear();
            independentCommit = true;
          }
          if (head === "SAVEPOINT") {
            const name = oracleSavepointName(tokens.slice(1));
            if (name !== undefined) {
              savepoints.delete(name);
              savepoints.set(name, pendingWork);
            }
          }
          if (head === "ROLLBACK") {
            rolledBackWork ||= pendingWork !== "none";
            const to = tokens.findIndex(
              (token, index) => index > 0 && token.text.toUpperCase() === "TO",
            );
            const name =
              to < 0 ? undefined : oracleSavepointName(tokens.slice(to + 1));
            if (to < 0) {
              pendingWork = "none";
              savepoints.clear();
            } else {
              const kept =
                name === undefined ? undefined : savepoints.get(name);
              pendingWork = kept ?? (pendingWork === "none" ? "none" : "maybe");
              const names = [...savepoints.keys()];
              for (const later of names.slice(names.indexOf(name ?? "") + 1))
                savepoints.delete(later);
            }
          }
          if (head === "COMMIT" || ddl) {
            const conditional = ddl && isOracleConditionalDdl(tokens);
            const contributed = ddl && !conditional ? "some" : pendingWork;
            if (conditional) {
              committedWork = moreOracleScriptWork(committedWork, "maybe");
              conditionalDdl = {
                number: completedStatements,
                head: head ?? "",
              };
            }
            committedWork = moreOracleScriptWork(committedWork, contributed);
            pendingWork = "none";
            savepoints.clear();
            if (contributed === "some") {
              lastCommit = {
                number: completedStatements,
                head: head ?? "",
                afterRollback: rolledBackWork,
              };
              possibleCommit = undefined;
              independentCommit = false;
            } else if (contributed === "maybe") {
              possibleCommit = {
                number: completedStatements,
                head: head ?? "",
              };
              independentCommit = false;
            }
          }
        }
        countedDml ||=
          result.affectedRows !== undefined &&
          /^(INSERT|UPDATE|DELETE|MERGE)$/.test(head ?? "");
        totalAffected += result.affectedRows ?? 0;
        resultSetsTruncated ||= result.resultSetsTruncated === true;
        for (const warning of result.warnings ?? []) warnings.add(warning);
        for (const set of result.resultSets ?? []) {
          resultSets.push({ ...set, id: `result-${resultSets.length + 1}` });
        }
      }
      checkOracleQueryOperation(operation);
      if (read) {
        await conn.rollback();
        checkOracleQueryOperation(operation);
        keepReadSession =
          mayKeepSession &&
          operation.projection !== undefined &&
          read.oracle !== undefined &&
          conn.transactionInProgress === false &&
          (await reusableOracleRead(conn, read.oracle.query)) &&
          conn.transactionInProgress === false;
        checkOracleQueryOperation(operation);
      }
      // A view/function can start work even in a generated SELECT. Only
      // omit the final commit when Oracle explicitly reports no transaction.
      else if (!operation.projection || conn.transactionInProgress !== false) {
        closingCommit = true;
        failingHead = undefined;
        failingDdl = false;
        failingMayCommit = false;
        editorFailingMayCommit = false;
        await conn.commit();
      }
      const committedOpenTransaction =
        operationContext?.ownSession === true &&
        controlsTransactions &&
        pendingWork === "some";
      if (committedOpenTransaction)
        warnings.add(
          "The script left a transaction open (its last changes were not followed by COMMIT or ROLLBACK). Oracle scripts are committed at the end, so RapiDB committed them.",
        );
      return {
        ...retainedResults(totalAffected),
        ...((resultSets.length === 0 ||
          operationContext?.ownSession === true) &&
        (totalAffected > 0 || countedDml)
          ? { affectedRows: totalAffected }
          : {}),
      };
    } catch (error) {
      failed = true;
      // The editor treats ORA-24344 as a finished statement with an error.
      // MCP's own session keeps it unknown: its "failed" would understate a
      // DDL that committed the invalid object.
      if (
        operationContext?.ownSession !== true &&
        error !== null &&
        typeof error === "object" &&
        oracleCompilationFailures.has(error)
      ) {
        Object.assign(error, { errorNum: 24344, code: "ORA-24344" });
      }
      let rollbackError: unknown;
      await conn?.rollback().catch((rollbackFailure: unknown) => {
        rollbackError = rollbackFailure;
      });
      sessionAnswered = rollbackError === undefined;
      const answered =
        operationContext?.ownSession === true &&
        (completedStatements < statementCount || closingCommit) &&
        !operation.cancelled &&
        rollbackError === undefined &&
        isServerReportedQueryError(error);
      const compileError =
        (error as { errorNum?: unknown } | null)?.errorNum === 6550 &&
        !/^ORA-06512:/m.test(
          String((error as { message?: unknown } | null)?.message ?? ""),
        );
      const plsqlStack = hasOraclePlsqlErrorStack(error);
      const blockMayHaveCommitted =
        (failingMayCommit || plsqlStack) && !compileError;
      if (failingDdl) {
        const errorNum = (error as { errorNum?: unknown } | null)?.errorNum;
        if (
          ORACLE_DDL_RUN_ERRORS.has(errorNum as number) &&
          pendingWork !== "none"
        ) {
          committedWork = moreOracleScriptWork(committedWork, pendingWork);
          const commit = {
            number: completedStatements + 1,
            head: failingHead ?? "",
            failed: true,
          };
          if (pendingWork === "some") {
            lastCommit = { ...commit, afterRollback: rolledBackWork };
            possibleCommit = undefined;
          } else {
            possibleCommit = commit;
          }
          pendingWork = "none";
          independentCommit = false;
        } else if (
          !ORACLE_DDL_PARSE_ERRORS.has(errorNum as number) &&
          pendingWork !== "none"
        ) {
          committedWork = moreOracleScriptWork(committedWork, "maybe");
          failingDdlMayHaveCommitted = true;
        }
      }
      if (answered && (completedStatements > 0 || blockMayHaveCommitted)) {
        const status =
          committedWork === "some"
            ? "partial"
            : committedWork === "maybe" || blockMayHaveCommitted
              ? "unknown"
              : "failed";
        const failed = `statement ${completedStatements + 1}${failingHead ? ` (${failingHead})` : ""}`;
        const commitFailed = closingCommit || failingHead === "COMMIT";
        const committed =
          lastCommit !== undefined
            ? `${
                lastCommit.failed
                  ? `Oracle committed the work before statement ${lastCommit.number} (${lastCommit.head}) as it began to run that DDL statement, which then failed`
                  : `Statement ${lastCommit.number} (${lastCommit.head}) was the last to commit${
                      lastCommit.head === "COMMIT"
                        ? ""
                        : " (DDL commits on its own)"
                    }`
              }: the work committed up to it stays${
                lastCommit.afterRollback
                  ? ", except work that a ROLLBACK in the script undid first"
                  : ""
              }.${
                lastCommit.failed || possibleCommit
                  ? ""
                  : commitFailed
                    ? ` The failed COMMIT committed nothing: the work after statement ${lastCommit.number} was rolled back.`
                    : " RapiDB rolled back the uncommitted work after it."
              }`
            : undefined;
        const possible = possibleCommit
          ? `Statement ${possibleCommit.number} (${possibleCommit.head}) may ${committed ? "also " : ""}have committed work of the PL/SQL blocks or procedure calls before it${
              possibleCommit.failed
                ? " (Oracle commits before it runs a DDL statement, also one that then fails)"
                : ""
            }; RapiDB cannot tell what they changed, and any such work stays.${
              possibleCommit.failed
                ? ""
                : " RapiDB rolled back the uncommitted work after it."
            }`
          : undefined;
        const independent = independentCommit
          ? committed || possible
            ? "Work that committed independently after it may also have taken effect."
            : "Work that committed independently may have taken effect."
          : undefined;
        const ddlCommit = failingDdlMayHaveCommitted
          ? `Oracle commits the work before a DDL statement once it has parsed it, and the error of statement ${completedStatements + 1} does not show whether it came before or after that commit: the uncommitted work before it may have been committed.`
          : undefined;
        const conditional =
          conditionalDdl && committedWork !== "some"
            ? `Statement ${conditionalDdl.number} (${conditionalDdl.head}) has IF [NOT] EXISTS: Oracle answers it alike whether it changed the schema or found nothing to do, so RapiDB cannot tell whether it changed anything; any such change stays.`
            : undefined;
        const note = [committed, possible, independent, ddlCommit, conditional]
          .filter(Boolean)
          .join(" ");
        return withReportedQueryError(
          {
            columns: [],
            rows: [],
            rowCount: 0,
            executionTimeMs: Date.now() - start,
            error: normalizeUnknownError(error, this.config).message,
            serverReportedError: true,
            ...(closingCommit
              ? { closingCommitFailed: true }
              : {
                  failedStatement: {
                    number: completedStatements + 1,
                    of: statementCount,
                  },
                }),
            writeReport: {
              status,
              summary: `${
                closingCommit
                  ? `Oracle completed ${statementCount === 1 ? "the statement" : `all ${statementCount} statements`}, but RapiDB's closing COMMIT failed.`
                  : `Oracle stopped after ${completedStatements} of ${statementCount} statements completed: ${failed} failed.`
              } ${
                note ||
                (blockMayHaveCommitted
                  ? ""
                  : "Oracle rolled back the transaction.")
              }${
                blockMayHaveCommitted
                  ? `${note ? " " : ""}${
                      failingMayCommit
                        ? "The failing PL/SQL block or procedure call may have committed work of its own before its error (COMMIT, DDL through EXECUTE IMMEDIATE, autonomous transactions)"
                        : "The error stack shows that the failing statement ran a trigger or PL/SQL code, which may have committed work in an autonomous transaction before its error"
                    }; that work stays. RapiDB rolled back the rest.`
                  : ""
              }`,
              counts: { completedStatements },
            },
          },
          error,
        );
      }
      if (
        !answered &&
        operationContext?.ownSession === true &&
        committedWork === "some" &&
        (!isServerReportedQueryError(error) ||
          operation.cancelled ||
          rollbackError !== undefined)
      ) {
        const closing = completedStatements >= statementCount;
        return {
          ...retainedResults(),
          error: normalizeUnknownError(error, this.config).message,
          ...(closingCommit ? { closingCommitFailed: true } : {}),
          ...interruptedAfterCommitFields(
            interruptedAfterCommitReport({
              engine: "Oracle",
              unit: "statement",
              completed: completedStatements,
              total: statementCount,
              ...(closing ? { interrupted: "RapiDB's closing COMMIT" } : {}),
              committed: lastCommit
                ? `Statement ${lastCommit.number} (${lastCommit.head}) committed the work before it${lastCommit.head === "COMMIT" ? "" : " (DDL commits on its own)"}, and that work stays${lastCommit.afterRollback ? ", except work that a ROLLBACK in the script undid first" : ""}.`
                : "Oracle confirmed a commit of earlier work, which stays.",
            }),
            closing
              ? undefined
              : { number: completedStatements + 1, of: statementCount },
          ),
        };
      }
      if (signal?.aborted) throw signal.reason;
      if (
        completedStatements === 0 &&
        rollbackError === undefined &&
        (error as { code?: unknown } | null)?.code === "NJS-098"
      ) {
        throw markRequestRefusal(
          markQueryNotSent(
            new Error(
              "it has bind placeholders (such as :name), and RapiDB binds no values. Write the values as literals; for RETURNING … INTO, use a PL/SQL block with variables of its own.",
            ),
          ) as Error,
        );
      }
      if (answered && completedStatements === 0) {
        markQueryNoEffect(
          error,
          compileError
            ? "Oracle could not compile the PL/SQL block, so it did not run."
            : "Oracle rolled the statement back, and nothing ran before it.",
        );
      }
      const editorAnswered =
        !operation.cancelled &&
        rollbackError === undefined &&
        isServerReportedQueryError(error);
      if (
        operationContext?.ownSession !== true &&
        editorAnswered &&
        completedStatements === 0 &&
        statementCount > 1
      ) {
        return withReportedQueryError(
          {
            ...retainedResults(),
            error: normalizeUnknownError(error, this.config).message,
            serverReportedError: true,
            failedStatement: { number: 1, of: statementCount },
            ...(operationContext?.retainScriptFailure
              ? {
                  writeReport: {
                    status: editorFailingMayCommit ? "unknown" : "failed",
                    summary: "Later statements were not sent.",
                  },
                }
              : {}),
          },
          error,
        );
      }
      if (
        operationContext?.ownSession !== true &&
        completedStatements > 0 &&
        (closingCommit ||
          (completedStatements < statementCount && editorAnswered))
      ) {
        const mayHaveCommitted =
          editorEarlierMayCommit || editorFailingMayCommit;
        // ORA-24344: the CREATE ran, so its commit covers all earlier work.
        const savedInvalid =
          error !== null &&
          typeof error === "object" &&
          oracleCompilationFailures.has(error);
        const outcome = savedInvalid
          ? `Statement ${completedStatements + 1} (${failingHead}) ran, so Oracle committed any earlier changes in the script, and saved the object in an invalid state.`
          : !editorAnswered
            ? "The outcome of that COMMIT is unknown."
            : closingCommit &&
                (error as { errorNum?: unknown } | null)?.errorNum === 2091
              ? "Oracle rolled back the transaction."
              : "RapiDB rolled back the uncommitted work.";
        const committed = savedInvalid
          ? ""
          : lastCommit
            ? ` A ${lastCommit.head === "COMMIT" ? "COMMIT" : "DDL statement"} in the script committed earlier changes; those changes stay.`
            : mayHaveCommitted
              ? " A COMMIT, DDL statement or PL/SQL code in the script may have committed earlier work."
              : "";
        return withReportedQueryError(
          {
            ...retainedResults(),
            error: normalizeUnknownError(error, this.config).message,
            ...(editorAnswered ? { serverReportedError: true } : {}),
            ...(closingCommit
              ? { closingCommitFailed: true }
              : {
                  failedStatement: {
                    number: completedStatements + 1,
                    of: statementCount,
                  },
                }),
            writeReport: {
              status: lastCommit
                ? "partial"
                : mayHaveCommitted || !editorAnswered
                  ? "unknown"
                  : "failed",
              summary: `${
                closingCommit
                  ? ""
                  : `Oracle stopped at statement ${completedStatements + 1} of ${statementCount}. `
              }${outcome}${committed}${editorAnswered && !savedInvalid ? " A rollback does not undo autonomous transactions or sequence increments." : ""}${!closingCommit && completedStatements + 1 < statementCount ? " Later statements were not sent." : ""}`,
              counts: { completedStatements },
            },
          },
          editorAnswered ? error : undefined,
        );
      }
      if (resultSets.length > 0 && !operation.cancelled) {
        if (rollbackError !== undefined) {
          const queryErrorMessage = normalizeUnknownError(
            error,
            this.config,
          ).message;
          const rollbackErrorMessage = normalizeUnknownError(
            rollbackError,
            this.config,
          ).message;
          throw new AggregateError(
            [error, rollbackError],
            `Oracle query failed: ${queryErrorMessage}; rollback failed: ${rollbackErrorMessage}`,
          );
        }
        return {
          ...retainedResults(),
          error: normalizeUnknownError(error, this.config).message,
          ...(isServerReportedQueryError(error)
            ? { serverReportedError: true }
            : {}),
        };
      }
      const failure =
        operation.disconnected && classifyConnectionLoss(error)
          ? oracleClosedError(error)
          : error;
      throw dispatched ? failure : markQueryNotSent(failure);
    } finally {
      signal?.removeEventListener("abort", abort);
      this.activeQueryOperations.delete(operation);
      // Oracle has no complete session reset: user SQL can change NLS, roles,
      // contexts or package state through procedures, functions in a SELECT
      // or triggers, so only a read of a plain table returns its session.
      const keepSession =
        !failed &&
        mayKeepSession &&
        (!read || keepReadSession) &&
        conn !== undefined &&
        this.keepUnprovenRead(conn, operation);
      const closing =
        conn && !keepSession
          ? this.dropSession(pool, conn, sessionAnswered)
          : conn?.close();
      await closing?.catch((error: unknown) => {
        if (!failed) throw error;
      });
    }
  }
  /** Saves the reuse check, which only our own schema can pass, a round trip. */
  private isForeignOracleSchema(query: OracleReadQuery): boolean {
    const username = this.config.username ?? "";
    const owner = query.blocks[0]?.sources[0]?.name?.[0];
    // A quoted, proxy or external user name does not tell the schema.
    return /^\w+$/.test(username) && owner !== username.toUpperCase();
  }
  private _fetchTypeHandler(
    metaData: oracledb.Metadata<unknown>,
  ): oracledb.FetchTypeResponse | undefined {
    if (metaData.dbType === oracledb.DB_TYPE_NUMBER) {
      return {
        type: oracledb.STRING,
        converter: (value) => normalizeOracleNumberValue(value, metaData),
      };
    }
    if (metaData.dbType === oracledb.DB_TYPE_INTERVAL_YM) {
      return {
        converter: (value) => normalizeOracleIntervalYMValue(value) ?? value,
      };
    }
    if (metaData.dbType === oracledb.DB_TYPE_INTERVAL_DS) {
      return {
        converter: (value) => normalizeOracleIntervalDSValue(value) ?? value,
      };
    }
    if (metaData.dbType === oracledb.DB_TYPE_BFILE) {
      return { converter: releaseOracleBfile };
    }
    return undefined;
  }
  private async describeSelect(
    conn: oracledb.Connection,
    sql: string,
    checkCancellation?: () => void,
  ): Promise<OracleSelectDescription> {
    checkCancellation?.();
    try {
      const info = await conn.getStatementInfo(sql);
      checkCancellation?.();
      return info;
    } catch (error) {
      checkCancellation?.();
      if (
        !(error instanceof TypeError) ||
        !error.message.includes("_getDbObjectClass")
      )
        throw error;
    }
    const result = await conn.execute<{ columns: oracledb.Lob }>(
      `
DECLARE
  cursor_id INTEGER;
  column_count INTEGER;
  descriptors SYS.DBMS_SQL.DESC_TAB3;
  entries SYS.JSON_ARRAY_T := SYS.JSON_ARRAY_T();
  entry SYS.JSON_OBJECT_T;
  object_types INTEGER;
BEGIN
  cursor_id := SYS.DBMS_SQL.OPEN_CURSOR;
  SYS.DBMS_SQL.PARSE(cursor_id, :sql_text, SYS.DBMS_SQL.NATIVE);
  SYS.DBMS_SQL.DESCRIBE_COLUMNS3(cursor_id, column_count, descriptors);
  FOR i IN 1..column_count LOOP
    entry := SYS.JSON_OBJECT_T();
    entry.put('name', descriptors(i).col_name);
    entry.put('type', descriptors(i).col_type);
    IF descriptors(i).col_type = 109 THEN
      SELECT COUNT(*) INTO object_types FROM SYS.ALL_TYPES
       WHERE owner = descriptors(i).col_schema_name
         AND type_name = descriptors(i).col_type_name AND typecode = 'OBJECT';
      entry.put('opaque', object_types = 0);
    END IF;
    entries.append(entry);
  END LOOP;
  :columns := entries.to_clob();
  SYS.DBMS_SQL.CLOSE_CURSOR(cursor_id);
EXCEPTION WHEN OTHERS THEN
  IF SYS.DBMS_SQL.IS_OPEN(cursor_id) THEN SYS.DBMS_SQL.CLOSE_CURSOR(cursor_id); END IF;
  RAISE;
END;`,
      {
        sql_text: { dir: oracledb.BIND_IN, type: oracledb.CLOB, val: sql },
        columns: { dir: oracledb.BIND_OUT, type: oracledb.CLOB },
      },
    );
    const text = await this._consumeLob(
      result.outBinds?.columns,
      checkCancellation,
    );
    checkCancellation?.();
    if (typeof text !== "string") return {};
    const described = JSON.parse(text) as Array<{
      name: string;
      type: number;
      opaque?: boolean;
    }>;
    const types = new Map<number, oracledb.DbType>([
      [1, oracledb.DB_TYPE_VARCHAR],
      [2, oracledb.DB_TYPE_NUMBER],
      [8, oracledb.DB_TYPE_LONG],
      [11, oracledb.DB_TYPE_ROWID],
      [12, oracledb.DB_TYPE_DATE],
      [23, oracledb.DB_TYPE_RAW],
      [24, oracledb.DB_TYPE_LONG_RAW],
      [96, oracledb.DB_TYPE_CHAR],
      [100, oracledb.DB_TYPE_BINARY_FLOAT],
      [101, oracledb.DB_TYPE_BINARY_DOUBLE],
      [180, oracledb.DB_TYPE_TIMESTAMP],
      [181, oracledb.DB_TYPE_TIMESTAMP_TZ],
      [182, oracledb.DB_TYPE_INTERVAL_YM],
      [183, oracledb.DB_TYPE_INTERVAL_DS],
      [208, oracledb.DB_TYPE_UROWID],
      [231, oracledb.DB_TYPE_TIMESTAMP_LTZ],
      [109, oracledb.DB_TYPE_OBJECT],
      [112, oracledb.DB_TYPE_CLOB],
      [113, oracledb.DB_TYPE_BLOB],
    ]);
    return {
      statementType: oracledb.STMT_TYPE_SELECT,
      metaData: described.map(({ name, type, opaque }) => ({
        name,
        dbType: types.get(type),
        opaque,
      })),
    };
  }

  private async _buildTemporalQueryProjection(
    conn: oracledb.Connection,
    sql: string,
    checkCancellation?: () => void,
  ): Promise<OracleTemporalQueryProjection | undefined> {
    const candidateKeyword = oracleSelectCandidateKeyword(sql);
    if (!candidateKeyword) return undefined;

    let columns: NonNullable<OracleSelectDescription["metaData"]>;
    try {
      const statementInfo = await this.describeSelect(
        conn,
        sql,
        checkCancellation,
      );
      columns = statementInfo.metaData ?? [];
      if (
        (statementInfo.statementType !== oracledb.STMT_TYPE_SELECT &&
          !(candidateKeyword === "WITH" && !statementInfo.statementType)) ||
        columns.length === 0 ||
        !columns.some(
          (column) =>
            isOracleLobDbType(column.dbType) ||
            oracleTemporalProjectionExpression(column, "value"),
        )
      ) {
        return undefined;
      }
    } catch {
      checkCancellation?.();
      return undefined;
    }
    const projection = await this._projectTemporalColumns(
      conn,
      sql,
      columns,
      checkCancellation,
    );
    if (
      projection ||
      !columns.some(
        (column) => column.dbType === oracledb.DB_TYPE_OBJECT && !column.opaque,
      )
    )
      return projection;
    // JSON_OBJECT does not take every object: read the objects as they are.
    return this._projectTemporalColumns(
      conn,
      sql,
      columns.map((column) => ({ ...column, opaque: true })),
      checkCancellation,
    );
  }

  private async _projectTemporalColumns(
    conn: oracledb.Connection,
    sql: string,
    columns: NonNullable<OracleSelectDescription["metaData"]>,
    checkCancellation?: () => void,
  ): Promise<OracleTemporalQueryProjection | undefined> {
    try {
      const names = columns.map((column) => column.dbColumnName ?? column.name);
      // An inline view cannot be read by a repeated name, so its columns get
      // names of their own there.
      const repeated = new Set(names).size !== names.length;

      const outputNames = new Map<string, string>();
      const datetimeColumns = new Set<string>();
      const innerAlias = '"__RAPIDB_TEMPORAL_INNER"';
      const outerAlias = '"__RAPIDB_TEMPORAL_OUTER"';
      const innerNames = names.map((name, index) =>
        repeated ? `"__RAPIDB_COL_${index}"` : `"${name.replace(/"/g, '""')}"`,
      );
      const columnLabels = new Set(names);
      let rowOrderName = "__RAPIDB_TEMPORAL_ORDER";
      let rowOrderSuffix = 0;
      while (columnLabels.has(rowOrderName)) {
        rowOrderName = `__RAPIDB_TEMPORAL_ORDER_${rowOrderSuffix++}`;
      }
      const rowOrderAlias = `"${rowOrderName}"`;
      const selectList = columns.map((column, index) => {
        const outputAlias = `"__RAPIDB_Q_COL_${index}"`;
        const value = `${outerAlias}.${innerNames[index]}`;
        const expression =
          oracleTemporalProjectionExpression(column, value) ?? value;
        outputNames.set(outputAlias.slice(1, -1), names[index]);
        if (
          column.dbType === oracledb.DB_TYPE_DATE ||
          column.dbType === oracledb.DB_TYPE_TIMESTAMP ||
          column.dbType === oracledb.DB_TYPE_TIMESTAMP_LTZ
        ) {
          datetimeColumns.add(outputAlias.slice(1, -1));
        }
        return `${expression} AS ${outputAlias}`;
      });
      const emptyLobFlags = new Map<
        number,
        { flagIndex: number; binary: boolean }
      >();
      columns.forEach((column, index) => {
        if (!isOracleLobDbType(column.dbType)) return;
        const value = `${outerAlias}.${innerNames[index]}`;
        const flagIndex = selectList.length;
        selectList.push(
          `CASE WHEN ${value} IS NOT NULL AND SYS.DBMS_LOB.GETLENGTH(${value}) = 0 THEN 1 END AS "__RAPIDB_Q_COL_${flagIndex}"`,
        );
        emptyLobFlags.set(index, {
          flagIndex,
          binary: column.dbType === oracledb.DB_TYPE_BLOB,
        });
      });
      const projectedSql =
        (repeated
          ? `WITH ${innerAlias} (${innerNames.join(", ")}) AS (${sql}\n) `
          : "") +
        `SELECT ${selectList.join(", ")} ` +
        `FROM (SELECT ${innerAlias}.*, ROWNUM AS ${rowOrderAlias} ` +
        `FROM ${repeated ? "" : `(${sql}\n) `}${innerAlias}) ${outerAlias} ` +
        `ORDER BY ${outerAlias}.${rowOrderAlias}`;

      const projectedInfo = await this.describeSelect(
        conn,
        projectedSql,
        checkCancellation,
      );
      const projectedColumns = projectedInfo.metaData ?? [];
      if (
        // node-oracledb gives a statement that starts with WITH no type.
        (projectedInfo.statementType !== oracledb.STMT_TYPE_SELECT &&
          !(repeated && !projectedInfo.statementType)) ||
        projectedColumns.length !== selectList.length ||
        projectedColumns.some(
          (column, index) => column.name !== `__RAPIDB_Q_COL_${index}`,
        )
      ) {
        return undefined;
      }
      return {
        sql: projectedSql,
        columnNames: outputNames,
        datetimeColumns,
        visibleColumns: columns.length,
        emptyLobFlags,
      };
    } catch {
      checkCancellation?.();
      return undefined;
    }
  }
  private async _execOne(
    conn: oracledb.Connection,
    sql: string,
    params: unknown[] | undefined,
    start: number,
    limit: number | undefined,
    operation: OracleQueryOperation,
    budget = {
      rows: limit ?? Infinity,
      columns: ORACLE_MAX_RETAINED_RESULT_COLUMNS,
      sets: ORACLE_MAX_RETAINED_RESULT_SETS,
    },
    onDispatch?: () => void,
    displayNames?: readonly (string | undefined)[],
    sampling?: OracleSampling,
  ): Promise<QueryResult> {
    const checkCancellation = () => checkOracleQueryOperation(operation);
    checkCancellation();
    let finalSql = sql;
    let binds: unknown[] = [];
    if (params && params.length > 0) {
      const replaced = replacePositionalParams(sql, params);
      finalSql = replaced.sql;
      binds = replaced.binds;
    }
    const temporalProjection =
      operation.projection === "number"
        ? undefined
        : await this._buildTemporalQueryProjection(
            conn,
            finalSql,
            checkCancellation,
          );
    const columnNames = new WeakMap<object, string>();
    const options: oracledb.ExecuteOptions = {
      outFormat: oracledb.OUT_FORMAT_ARRAY,
      dbObjectAsPojo: true,
      fetchArraySize: sampling?.batchSize ?? 100,
      // The first fetch of a cursor that PL/SQL returns takes this many rows
      // when it has a LOB, JSON or VECTOR column: 0 would look like its end.
      prefetchRows:
        operation.projection === "number"
          ? 2
          : operation.projection || !oracleSelectCandidateKeyword(finalSql)
            ? 100
            : 0,
      resultSet: true,
      autoCommit: false,
      // Oracle runs DDL when it parses it, and node-oracledb 6.10 parses a
      // cached RENAME only once: a repeated one would silently do nothing.
      keepInStmtCache: operation.projection !== undefined,
      fetchTypeHandler: (metadata) => {
        columnNames.set(
          metadata,
          temporalProjection?.columnNames.get(metadata.name) ??
            // Set again after a LOB is defined, when repeated names already
            // have the suffix of node-oracledb.
            (metadata as { dbColumnName?: string }).dbColumnName ??
            metadata.name,
        );
        return this._fetchTypeHandler(metadata);
      },
    };
    checkCancellation();
    onDispatch?.();
    const res = await conn.execute(
      temporalProjection?.sql ?? finalSql,
      binds,
      options,
    );
    const cursors = new Set<oracledb.ResultSet<unknown[]>>();
    const register = (value: unknown): void => {
      if (
        value &&
        typeof value === "object" &&
        "getRows" in value &&
        "close" in value
      ) {
        cursors.add(value as oracledb.ResultSet<unknown[]>);
      } else if (Array.isArray(value)) {
        value.forEach(register);
      }
    };
    register(res.resultSet);
    register(res.implicitResults);
    Object.values(res.outBinds ?? {}).forEach(register);
    const resultSets: QueryResultSet[] = [];
    const warnings = new Set<string>();
    let resultSetsTruncated = false;
    let closeError: unknown;
    try {
      checkCancellation();
      for (const cursor of cursors) {
        const lobProjection =
          temporalProjection &&
          cursor === res.resultSet &&
          temporalProjection.visibleColumns < cursor.metaData.length
            ? temporalProjection
            : undefined;
        const metadata = lobProjection
          ? cursor.metaData.slice(0, lobProjection.visibleColumns)
          : cursor.metaData;
        const retain = budget.sets > 0 && metadata.length <= budget.columns;
        const unread = oracleUnreadColumns(
          metadata,
          columnNames,
          lobProjection !== undefined,
        );
        if (retain) {
          budget.sets--;
          budget.columns -= metadata.length;
        } else {
          resultSetsTruncated = true;
        }
        const collected = new BoundedQueryRows<Record<string, unknown>>(
          retain ? budget.rows : 0,
        );
        let sample = retain && cursor === res.resultSet ? sampling : undefined;
        let stopped = false;
        while (true) {
          checkCancellation();
          const batch = await cursor.getRows(
            sample
              ? Math.min(
                  sample.batchSize,
                  collected.limit + 1 - collected.rowCount,
                )
              : 100,
          );
          checkCancellation();
          if (batch.length === 0) break;
          for (const row of batch) {
            for (const column of unread) {
              const note = column.read(row);
              if (note && collected.rows.length < collected.limit)
                warnings.add(note);
            }
            if (collected.rows.length < collected.limit) {
              const values = lobProjection
                ? applyOracleEmptyLobFlags(row, lobProjection)
                : row;
              collected.add(
                Object.fromEntries(
                  values.map((value, index) => [
                    `__col_${index}`,
                    formatOracleQueryValue(value, metadata[index]),
                  ]),
                ),
              );
            } else {
              collected.rowCount++;
            }
          }
          if (sample && collected.truncated) {
            stopped = !sample.confirm || (await sample.confirm());
            checkCancellation();
            if (stopped) break;
            sample = undefined;
          }
        }
        if (!retain) continue;
        budget.rows -= collected.rows.length;
        resultSets.push({
          id: `result-${resultSets.length + 1}`,
          columns: metadata.map(
            (column, index) =>
              (cursor === res.resultSet &&
              displayNames?.length === metadata.length
                ? displayNames[index]
                : undefined) ??
              columnNames.get(column) ??
              column.name,
          ),
          columnMeta: metadata.map((column) =>
            temporalProjection?.datetimeColumns.has(column.name)
              ? { category: "datetime" }
              : oracleQueryColumnMeta(column),
          ),
          rows: collected.rows,
          rowCount: stopped ? collected.rows.length : collected.rowCount,
          truncated: collected.truncated,
        });
      }
    } finally {
      for (const cursor of cursors) {
        try {
          await cursor.close();
        } catch (error) {
          closeError ??= error;
        }
      }
    }
    if (closeError) throw closeError;
    checkCancellation();
    if (isOracleCompilationWarning(res.warning)) {
      await this._assertCompiledWithoutErrors(
        conn,
        finalSql,
        res.warning as oracledb.DBError,
      );
    }
    if (cursors.size > 0)
      return {
        columns: resultSets[0]?.columns ?? [],
        columnMeta: resultSets[0]?.columnMeta ?? [],
        rows: resultSets[0]?.rows ?? [],
        rowCount: resultSets.reduce((total, set) => total + set.rowCount, 0),
        executionTimeMs: Date.now() - start,
        ...(resultSets.length ? { resultSets } : {}),
        ...(resultSets.some((set) => set.truncated) ? { truncated: true } : {}),
        ...(resultSetsTruncated ? { resultSetsTruncated: true } : {}),
        ...(warnings.size ? { warnings: [...warnings] } : {}),
        ...(res.rowsAffected !== undefined
          ? { affectedRows: res.rowsAffected }
          : {}),
      };
    const executionTimeMs = Date.now() - start;
    const affectedRows = res.rowsAffected ?? 0;
    return {
      columns: [],
      rows: [],
      rowCount: affectedRows,
      executionTimeMs,
      affectedRows,
    };
  }
  private async _assertCompiledWithoutErrors(
    conn: oracledb.Connection,
    sql: string,
    warning: oracledb.DBError,
  ): Promise<void> {
    const object = oracleCompiledObject(sql);
    let rows: Array<{
      TYPE: string;
      LINE: number;
      POSITION: number;
      TEXT: string | null;
      ATTRIBUTE: string | null;
    }> = [];
    if (object) {
      try {
        const res = await conn.execute<(typeof rows)[number]>(
          `SELECT type, line, position, text, attribute
           FROM all_errors
           WHERE owner = COALESCE(:1, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'))
             AND name = :2
             AND type IN (${object.types.map((_, index) => `:${index + 3}`).join(", ")})
           ORDER BY CASE attribute WHEN 'WARNING' THEN 1 ELSE 0 END, type, sequence
           FETCH FIRST 20 ROWS ONLY`,
          [object.owner, object.name, ...object.types],
          { outFormat: oracledb.OUT_FORMAT_OBJECT },
        );
        rows = res.rows ?? [];
      } catch {}
    }
    if (rows.length > 0 && rows.every((row) => row.ATTRIBUTE === "WARNING")) {
      return;
    }
    const details = rows
      .filter((row) => row.ATTRIBUTE !== "WARNING")
      .map(
        (row) =>
          `${row.TYPE} line ${row.LINE}, column ${row.POSITION}: ${String(row.TEXT ?? "").trim()}`,
      );
    const error = new Error(
      [
        `Oracle compilation failed${object ? ` for ${object.name}` : ""}; the object was saved in an invalid state. ${warning.message}`,
        ...details,
      ].join("\n"),
    );
    oracleCompilationFailures.add(error);
    throw error;
  }
  async runTransaction(
    operations: import("./types").TransactionOperation[],
    context?: import("./types").TransactionContext,
    scope?: import("./types").TransactionOptions,
  ): Promise<void> {
    const pool = this.pool;
    let conn: oracledb.Connection;
    try {
      throwIfTransactionCancelled(context);
      const operation: OracleQueryOperation = {
        cancelled: false,
        writes: scope?.mutationTargets?.[0],
      };
      conn = await this.getConnection(operation);
      // The table can have been replaced since its columns were described.
      if (operation.writesTemporaryTable) {
        await conn.close().catch(() => undefined);
        throw new Error(TEMPORARY_TABLE_WRITE_REASON);
      }
    } catch (error) {
      throw mutationNotSent(error);
    }
    let dropConnection = false;
    // The database answered the session's last round trip (see dropSession).
    let sessionAnswered = true;
    const cancel = () => {
      dropConnection = true;
      void conn.break().catch(() => undefined);
    };
    const assertOpen = () => {
      throwIfTransactionCancelled(context);
      if (pool !== this.pool) throw oracleClosedError();
    };
    let commitAttempted = false;
    let affectedRowsError: unknown;
    // A trigger can only have fired once a DML statement was sent, and a row
    // trigger only once a statement failed or touched a row.
    let dmlSent = false;
    // Triggers, and views or policies under a row lock, can run user code.
    const willRunUserCode = () => {
      if (dropConnection) return;
      dropConnection = true;
      // The table is read again right after an edit.
      this.openReplacement(pool);
    };
    let rowTriggersMayHaveFired = false;
    context?.signal.addEventListener("abort", cancel, { once: true });
    try {
      if (operations.some((op) => op.oracleDeleteRowLock)) {
        await conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
      }
      const identities = new TransactionIdentityStore();
      for (const [index, op] of operations.entries()) {
        assertOpen();
        willRunUserCode();
        if (op.oracleDeleteRowLock) {
          const lock = replacePositionalParams(
            op.oracleDeleteRowLock.sql,
            op.oracleDeleteRowLock.params,
          );
          const result = await conn.execute(
            lock.sql,
            lock.binds as oracledb.BindParameters,
            { autoCommit: false, maxRows: 2 },
          );
          throwIfTransactionCancelled(context);
          if (result.rows?.length !== 1) throw new GuardedDeleteConflictError();
        }
        let finalSql = op.sql;
        let binds: Record<string, unknown> | unknown[] = {};
        if (op.params && op.params.length > 0) {
          const replaced = replacePositionalParams(op.sql, op.params);
          finalSql = replaced.sql;
          binds = replaced.binds;
        }
        const outTypes = op.captureIdentity?.oracleOutTypes;
        if (outTypes) {
          binds = [
            ...(Array.isArray(binds) ? binds : []),
            ...outTypes.map((type) => ({
              dir: oracledb.BIND_OUT,
              type: type === "buffer" ? oracledb.BUFFER : oracledb.STRING,
              maxSize: 32767,
            })),
          ];
        }
        dmlSent = true;
        const res = await conn
          .execute(finalSql, binds as oracledb.BindParameters, {
            outFormat: oracledb.OUT_FORMAT_OBJECT,
            autoCommit: false,
          })
          .catch((error: unknown) => {
            rowTriggersMayHaveFired = true;
            throw error;
          });
        if ((res.rowsAffected ?? 0) > 0) rowTriggersMayHaveFired = true;
        try {
          assertTransactionAffectedRows(op, res.rowsAffected ?? 0);
        } catch (error) {
          affectedRowsError = error;
          throw error;
        }
        if (outTypes) {
          const outputs = res.outBinds as unknown[][] | undefined;
          const returnedKeys =
            outputs?.length === outTypes.length &&
            outputs.every(
              (values) => Array.isArray(values) && values.length === 1,
            )
              ? [
                  Object.fromEntries(
                    outputs.map((values, keyIndex) => [
                      `__col_${keyIndex}`,
                      values[0],
                    ]),
                  ),
                ]
              : [];
          await identities.capture(index, op, returnedKeys, async () => {
            throw new Error(
              "Oracle identity must come from RETURNING OUT binds.",
            );
          });
        }
      }
      await verifyTransaction(
        this,
        identities.resolve(scope?.verifications),
        async (verification) => {
          const result = await this._execOne(
            conn,
            verification.sql,
            verification.params,
            Date.now(),
            (verification.batch?.length ?? 1) + 1,
            {
              get cancelled() {
                return (
                  context?.signal.aborted === true ||
                  (context?.deadline !== undefined &&
                    Date.now() >= context.deadline)
                );
              },
            },
          );
          return result.rows;
        },
        context,
      );
      assertOpen();
      commitAttempted = true;
      await conn.commit();
    } catch (e) {
      try {
        await conn.rollback();
        if (e instanceof TransactionVerificationError) {
          // A row trigger fired before verification failed; it may have
          // committed work in an autonomous transaction.
          const { risk, readFailed } = await oracleTransactionTriggerRisk(
            conn,
            scope?.mutationTargets,
            true,
          );
          if (readFailed) {
            dropConnection = true;
            sessionAnswered = readFailed === "answered";
          }
          if (risk) e.message = `${e.message} ${risk}`;
          else e.rollbackConfirmed = true;
        }
      } catch (rollbackError) {
        sessionAnswered = isServerReportedQueryError(rollbackError);
        if (!dmlSent) throw mutationNotSent(e);
        throw new AggregateError(
          [e, rollbackError],
          `Oracle transaction and rollback failed; the outcome may be unknown. ${normalizeUnknownError(e).message}; rollback: ${normalizeUnknownError(rollbackError).message}`,
        );
      }
      if (
        e instanceof GuardedDeleteConflictError ||
        e === affectedRowsError ||
        (!commitAttempted &&
          !context?.signal.aborted &&
          isServerReportedQueryError(e) &&
          !hasOraclePlsqlErrorStack(e))
      ) {
        const { risk: triggerRisk, readFailed } = dmlSent
          ? await oracleTransactionTriggerRisk(
              conn,
              scope?.mutationTargets,
              rowTriggersMayHaveFired,
            )
          : { risk: null, readFailed: false };
        if (readFailed) {
          dropConnection = true;
          sessionAnswered = readFailed === "answered";
        }
        if (triggerRisk) {
          throw Object.assign(
            new Error(`${oracleErrorMessage(e)} ${triggerRisk}`, { cause: e }),
            { executionState: "unknown" },
          );
        }
        throw new MutationNotExecutedError(oracleErrorMessage(e), e);
      }
      throw dmlSent ? e : mutationNotSent(e);
    } finally {
      context?.signal.removeEventListener("abort", cancel);
      try {
        await (dropConnection
          ? this.dropSession(pool, conn, sessionAnswered)
          : conn.close());
      } catch {}
    }
  }
  mapTypeCategory(nativeType: string): TypeCategory {
    const normalizedType = nativeType.toUpperCase().trim();
    const ct = oracleTypeName(normalizedType);
    if (
      [
        "NUMBER",
        "INTEGER",
        "SMALLINT",
        "PLS_INTEGER",
        "BINARY_INTEGER",
      ].includes(ct)
    ) {
      if (ct === "NUMBER" && !normalizedType.includes("(")) {
        return "decimal";
      }
      const scale = parseOracleNumberScale(normalizedType);
      if (ct === "NUMBER" && scale !== null && scale > 0) {
        return "decimal";
      }
      return "integer";
    }
    if (ct === "FLOAT" || ct === "BINARY_FLOAT" || ct === "BINARY_DOUBLE")
      return "float";
    if (ct === "DATE") return "datetime";
    if (ct.startsWith("TIMESTAMP")) return "datetime";
    if (ct.startsWith("INTERVAL")) return "interval";
    if (["BLOB", "RAW", "LONG RAW"].includes(ct)) return "binary";
    if (["CLOB", "NCLOB", "LONG"].includes(ct)) return "text";
    if (ct === "JSON") return "json";
    if (ct === "XMLTYPE") return "text";
    if (ct === "SDO_GEOMETRY") return "spatial";
    if (ct === "ROWID" || ct === "UROWID") return "text";
    if (ct.includes("CHAR") || ct.includes("VARCHAR")) return "text";
    return "other";
  }
  protected getValueSemantics(
    _nativeType: string,
    _category: TypeCategory,
  ): ValueSemantics {
    return "plain";
  }
  protected override enrichColumn(col: ColumnMeta): ColumnTypeMeta {
    const enriched = super.enrichColumn(col);
    if (enriched.category === "spatial") {
      return {
        ...enriched,
        objectTypeOwner: undefined,
        objectTypeName: undefined,
        objectAttributes: undefined,
      };
    }
    const typeName = oracleTypeName(enriched.nativeType);
    if (["CLOB", "NCLOB", "BLOB"].includes(typeName)) {
      enriched.sortUnsupportedReason = `Oracle ${typeName} columns cannot be sorted.`;
    }
    if (
      enriched.isPrimaryKey &&
      oracleTemporalIdentityKind(enriched.nativeType)
    ) {
      enriched.oracleTemporalPrimaryKey = true;
    }
    if (typeName === "BFILE") {
      return { ...enriched, isReadOnly: true };
    }
    const baseOperators: FilterOperator[] = enriched.filterOperators.filter(
      (operator) => operator !== "is_null" && operator !== "is_not_null",
    );
    const withNullableOperators = (
      operators: FilterOperator[],
    ): FilterOperator[] => {
      if (!enriched.nullable) {
        return operators;
      }
      const nextOperators = operators.slice();
      nextOperators.push("is_null", "is_not_null");
      return nextOperators;
    };

    if (col.collectionKind === "varray") {
      const elementType = col.collectionElementType ?? "";
      const supportsTextContains = [
        "CHAR",
        "NCHAR",
        "VARCHAR2",
        "NVARCHAR2",
      ].includes(oracleTypeName(elementType));
      return {
        ...enriched,
        category: "array",
        filterable: supportsTextContains,
        filterOperators: withNullableOperators(
          supportsTextContains ? ["like"] : [],
        ),
      };
    }

    if (col.collectionKind === "nestedTable") {
      return {
        ...enriched,
        category: "array",
        isReadOnly: true,
        filterable: false,
        filterOperators: withNullableOperators([]),
      };
    }

    if (
      col.objectTypeOwner ||
      col.objectTypeName ||
      col.objectAttributes?.length
    ) {
      const filterable = this.isFilterable(enriched.nativeType, "json");
      return {
        ...enriched,
        category: "json",
        filterable,
        filterOperators: resolveFilterOperators("json", {
          filterable,
          nullable: enriched.nullable,
        }),
      };
    }

    if (typeName === "JSON" || /\bIS\s+JSON\s*$/i.test(enriched.nativeType)) {
      return {
        ...enriched,
        category: typeName === "BLOB" ? "binary" : "json",
        filterable: true,
        filterOperators: withNullableOperators(["like"]),
      };
    }

    if (this.isDatetimeWithTime(enriched.nativeType)) {
      return {
        ...enriched,
        filterable: true,
        filterOperators: withNullableOperators([...baseOperators, "like"]),
      };
    }

    if (isOracleIntervalType(enriched.nativeType)) {
      const operators: FilterOperator[] = ["eq", "neq", "like"];
      return {
        ...enriched,
        filterable: true,
        filterOperators: withNullableOperators(operators),
      };
    }

    if (typeName === "CLOB" || typeName === "NCLOB") {
      const operators: FilterOperator[] = [...baseOperators];
      if (!operators.includes("eq")) {
        operators.unshift("eq");
      }
      if (!operators.includes("neq")) {
        operators.splice(1, 0, "neq");
      }
      return {
        ...enriched,
        filterable: true,
        filterOperators: withNullableOperators(operators),
      };
    }

    return enriched;
  }
  protected override parseExactNumericConstraint(nativeType: string): {
    precision: number | null;
    scale: number | null;
  } {
    if (/^NUMBER\s*\(\s*\*/i.test(nativeType.trim())) {
      return { precision: null, scale: parseOracleNumberScale(nativeType) };
    }
    return super.parseExactNumericConstraint(nativeType);
  }
  isDatetimeWithTime(nativeType: string): boolean {
    const ct = nativeType.toUpperCase().split("(")[0].trim();
    return ct === "DATE" || ct.startsWith("TIMESTAMP");
  }
  protected override isFilterable(
    nativeType: string,
    category: TypeCategory,
  ): boolean {
    if (category === "spatial") {
      return true;
    }
    return (
      super.isFilterable(nativeType, category) &&
      !ORACLE_FILTER_DENYLIST.has(oracleTypeName(nativeType).toLowerCase())
    );
  }
  protected override supportsExactTextFilter(nativeType: string): boolean {
    return oracleTypeName(nativeType.toUpperCase().trim()) !== "XMLTYPE";
  }
  buildTableDataOrderExpression(
    columnName: string,
    tableReference: string,
  ): string {
    return `${tableReference}.${this.quoteIdentifier(columnName)}`;
  }
  buildTableDataProjection(columns: readonly ColumnTypeMeta[]): string {
    // No columns: the table is gone. Let Oracle say so (ORA-00942).
    if (columns.length === 0) return "*";
    return columns
      .map(
        (column) =>
          `${this.buildTableDisplayValueExpr(column)} AS ${this.quoteIdentifier(column.name)}`,
      )
      .join(", ");
  }
  buildTablePrimaryKeyExpr(column: ColumnTypeMeta): string | null {
    const kind =
      column.isPrimaryKey && oracleTemporalIdentityKind(column.nativeType);
    return kind && kind !== "timeZone"
      ? oracleTemporalIdentityProjection(
          kind,
          this.quoteIdentifier(column.name),
        )
      : null;
  }
  coercePrimaryKeyValue(value: unknown, column: ColumnTypeMeta): unknown {
    const kind =
      column.isPrimaryKey && oracleTemporalIdentityKind(column.nativeType);
    if (!kind) return this.coerceInputValue(value, column);
    if (
      kind === "timeZone" ||
      !isOracleTemporalPrimaryKeyValue(value) ||
      (kind === "date") !== (value.$rapidbOracleTemporalKey.length === 20)
    ) {
      throw new Error(
        `Refresh the table to load the exact stored identity for Oracle primary key "${column.name}". Displayed temporal values cannot safely target a row.`,
      );
    }
    return value;
  }
  buildPrimaryKeyComparison(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
  ): MutationSqlExpression | null {
    const kind =
      column.isPrimaryKey && oracleTemporalIdentityKind(column.nativeType);
    if (!kind) return null;
    const key = this.coercePrimaryKeyValue(value, column);
    if (!isOracleTemporalPrimaryKeyValue(key)) return null;
    return {
      sql: oracleTemporalIdentityComparison(
        kind,
        this.quoteIdentifier(column.name),
        "=",
        paramIndex,
      ),
      params: [key.$rapidbOracleTemporalKey],
    };
  }
  buildVerificationValueExpr(column: ColumnTypeMeta): string {
    return (
      this.buildTablePrimaryKeyExpr(column) ??
      this.buildTableDisplayValueExpr(column)
    );
  }
  private buildTableDisplayValueExpr(column: ColumnTypeMeta): string {
    const identifier = this.quoteIdentifier(column.name);
    if (oracleTypeName(column.nativeType) === "XMLTYPE") {
      return `XMLSERIALIZE(CONTENT ${identifier} AS CLOB NO INDENT)`;
    }
    if (oracleTypeName(column.nativeType) === "JSON") {
      return `JSON_SERIALIZE(${identifier} RETURNING CLOB)`;
    }
    if (column.objectAttributes?.length) {
      return `CASE WHEN ${identifier} IS NULL THEN NULL ELSE JSON_OBJECT(${identifier} RETURNING CLOB) END`;
    }
    const typeName = oracleTypeName(column.nativeType);
    if (typeName === "DATE") return oracleTemporalText(identifier, "");
    if (typeName === "TIMESTAMP WITH LOCAL TIME ZONE") {
      return `CASE WHEN ${identifier} IS NULL THEN NULL ELSE ${oracleTemporalText(`${identifier} AT TIME ZONE 'UTC'`, ".FF9")} || 'Z' END`;
    }
    if (!typeName.startsWith("TIMESTAMP")) return identifier;
    return oracleTemporalText(
      identifier,
      isTimezoneAwareOracleTemporal(column.nativeType)
        ? ".FF9 TZH:TZM"
        : ".FF9",
    );
  }
  override qualifiedTableName(
    _database: string,
    schema: string,
    table: string,
  ): string {
    return `${this.quoteIdentifier(schema)}.${this.quoteIdentifier(table)}`;
  }
  override buildPagination(
    offset: number,
    limit: number,
    paramIndex: number,
  ): PaginationResult {
    return {
      sql: `OFFSET :${paramIndex} ROWS FETCH NEXT :${paramIndex + 1} ROWS ONLY`,
      params: [offset, limit],
    };
  }
  override buildInsertDefaultValuesSql(
    qualifiedTableName: string,
    columns?: readonly ColumnTypeMeta[],
  ): string {
    if (!columns || columns.length === 0) {
      throw new Error(
        "Oracle insert failed: the table has no insertable columns to provide default values for.",
      );
    }
    const columnNames = columns.map((column) =>
      this.quoteIdentifier(column.name),
    );
    const defaults = columns.map(() => "DEFAULT");
    return `INSERT INTO ${qualifiedTableName} (${columnNames.join(", ")}) VALUES (${defaults.join(", ")})`;
  }
  override buildInsertValueExpr(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    if (this.isDatetimeWithTime(column.nativeType))
      return oracleTemporalBindExpr(column, paramIndex);
    return `:${paramIndex}`;
  }
  buildMutationValueExpr(
    column: ColumnTypeMeta,
    value: unknown,
    _operation: "insert" | "update",
    _originalValue?: unknown,
    paramIndex?: number,
  ): MutationSqlExpression | null {
    if (oracleTypeName(column.nativeType) === "XMLTYPE") {
      if (value === null) return { sql: "NULL", params: [] };
      if (paramIndex === undefined)
        throw new Error("Oracle XML mutation requires a bind parameter index.");
      return {
        sql: `XMLTYPE(:${paramIndex})`,
        params: [oracleBindValue(value, "CLOB")],
        previewColumns: [{ ...column, nativeType: "CLOB" }],
      };
    }
    if (column.collectionKind === "varray") {
      if (value === null) {
        return { sql: "NULL", params: [] };
      }
      if (paramIndex === undefined) {
        throw new Error(
          "Oracle VARRAY mutation requires a bind parameter index.",
        );
      }
      if (!column.collectionTypeOwner || !column.collectionTypeName) {
        throw new TypeError(
          `Oracle VARRAY type metadata for column "${column.name}" is unavailable. Refresh the table schema and retry.`,
        );
      }
      const values = parseOracleVarrayTextValues(value, column);
      const typeName = `${this.quoteIdentifier(column.collectionTypeOwner)}.${this.quoteIdentifier(column.collectionTypeName)}`;
      return {
        sql: `${typeName}(${values
          .map(
            (_entry, index) =>
              `JSON_VALUE(:${paramIndex + index}, '$' RETURNING VARCHAR2(4000))`,
          )
          .join(", ")})`,
        params: values.map((entry) => JSON.stringify(entry)),
      };
    }
    if (
      !column.objectTypeOwner ||
      !column.objectTypeName ||
      !column.objectAttributes
    ) {
      return null;
    }
    if (paramIndex === undefined) {
      throw new Error(
        "Oracle object mutation requires a bind parameter index.",
      );
    }
    if (value === null) return { sql: "NULL", params: [] };
    const normalized = parseOracleObjectRecord(
      value,
      column.objectAttributes,
      column.name,
    );
    const typeName = `${this.quoteIdentifier(column.objectTypeOwner)}.${this.quoteIdentifier(column.objectTypeName)}`;
    const argumentsSql = column.objectAttributes
      .map((attribute, index) =>
        oracleObjectJsonAttributeExpr(paramIndex + index, attribute),
      )
      .join(", ");
    return {
      sql: `${typeName}(${argumentsSql})`,
      params: column.objectAttributes.map(() => JSON.stringify(normalized)),
    };
  }
  buildCursorValueExpr(column: ColumnTypeMeta): string | undefined {
    const kind = oracleTemporalIdentityKind(column.nativeType);
    return kind
      ? oracleTemporalIdentityProjection(
          kind,
          this.quoteIdentifier(column.name),
        )
      : undefined;
  }
  override buildCursorComparison(
    column: ColumnTypeMeta,
    operator: "eq" | "gt" | "lt",
    rawValue: unknown,
    paramIndex: number,
  ): FilterConditionResult {
    const kind = oracleTemporalIdentityKind(column.nativeType);
    if (!kind) {
      return super.buildCursorComparison(
        column,
        operator,
        rawValue,
        paramIndex,
      );
    }
    if (
      !isOracleSignedTemporalText(rawValue) ||
      (kind === "date") !== (rawValue.length === 20)
    ) {
      throw new Error(
        `Missing exact Oracle temporal export cursor for ${column.name}.`,
      );
    }
    return {
      sql: oracleTemporalIdentityComparison(
        kind,
        this.quoteIdentifier(column.name),
        operator === "eq" ? "=" : operator === "gt" ? ">" : "<",
        paramIndex,
      ),
      params: [rawValue],
    };
  }
  override buildOriginalValueComparison(
    column: ColumnTypeMeta,
    paramIndex: number,
  ): string {
    const name = this.quoteIdentifier(column.name);
    if (column.objectAttributes?.length) {
      return column.objectAttributes
        .map(
          (attribute) =>
            `DECODE(${name}.${this.quoteIdentifier(attribute.name)}, ${oracleObjectJsonAttributeExpr(paramIndex, attribute)}, 1, 0) = 1`,
        )
        .join(" AND ");
    }
    const type = oracleTypeName(column.nativeType);
    if (type === "JSON") {
      return `JSON_EQUAL(${name}, :${paramIndex} ERROR ON ERROR)`;
    }
    if (this.isDatetimeWithTime(column.nativeType)) {
      return `${name} = ${this.buildInsertValueExpr(column, paramIndex)}`;
    }
    if (type === "BLOB") {
      return `DBMS_LOB.COMPARE(${name}, :${paramIndex}) = 0`;
    }
    if (type === "CLOB" || type === "NCLOB") {
      return `DBMS_LOB.COMPARE(${name}, TO_${type}(:${paramIndex})) = 0`;
    }
    if (type === "XMLTYPE") {
      return `DBMS_LOB.COMPARE(XMLSERIALIZE(CONTENT ${name} AS CLOB NO INDENT), XMLSERIALIZE(CONTENT XMLTYPE(:${paramIndex}) AS CLOB NO INDENT)) = 0`;
    }
    if (type === "SDO_GEOMETRY") {
      return `DBMS_LOB.COMPARE(SDO_UTIL.TO_WKTGEOMETRY(${name}), TO_CLOB(:${paramIndex})) = 0`;
    }
    if (type === "LONG" || type === "LONG RAW") {
      throw new Error(
        `Optimistic conflict detection is not supported for Oracle ${type} columns. Convert ${column.name} to a LOB before editing.`,
      );
    }
    return super.buildOriginalValueComparison(column, paramIndex);
  }
  buildOriginalValueComparisonWithParams(
    column: ColumnTypeMeta,
    value: unknown,
    paramIndex: number,
    tableAlias?: string,
  ): MutationSqlExpression | null {
    if (usesOracleJsonTextValues(column.nativeType)) {
      const jsonColumn = tableAlias
        ? `${this.quoteIdentifier(tableAlias)}.${this.quoteIdentifier(column.name)}`
        : this.quoteIdentifier(column.name);
      return {
        sql: `JSON_EQUAL(${jsonColumn}, :${paramIndex} ERROR ON ERROR)`,
        params: [oracleBindValue(value, "CLOB")],
      };
    }
    const type = oracleTypeName(column.nativeType);
    if (type === "XMLTYPE") {
      return {
        sql: this.buildOriginalValueComparison(column, paramIndex),
        params: [oracleBindValue(value, "CLOB")],
        previewColumns: [{ ...column, nativeType: "CLOB" }],
      };
    }
    if (["CLOB", "NCLOB", "BLOB"].includes(type) && value === "") {
      const name = this.quoteIdentifier(column.name);
      return {
        sql: `(${name} IS NULL OR DBMS_LOB.GETLENGTH(${name}) = 0)`,
        params: [],
      };
    }
    if (["CLOB", "NCLOB", "BLOB", "SDO_GEOMETRY"].includes(type)) {
      return {
        sql: this.buildOriginalValueComparison(column, paramIndex),
        params: [
          oracleBindValue(
            value,
            type === "SDO_GEOMETRY" ? "CLOB" : column.nativeType,
          ),
        ],
      };
    }
    if (column.collectionKind === "varray") {
      const values = parseOracleVarrayTextValues(value, column);
      const objectColumn = tableAlias
        ? `${this.quoteIdentifier(tableAlias)}.${this.quoteIdentifier(column.name)}`
        : this.quoteIdentifier(column.name);
      const expectedJson = `JSON_TABLE(:${paramIndex}, '$[*]' COLUMNS (ORDINALITY FOR ORDINALITY, ITEM_VALUE VARCHAR2(4000) PATH '$' NULL ON ERROR)) RAPIDB_EXPECTED`;
      return {
        sql: `${objectColumn} IS NOT NULL AND DBMS_LOB.COMPARE(NVL((SELECT JSON_ARRAYAGG(RAPIDB_ELEMENT.COLUMN_VALUE ORDER BY ROWNUM NULL ON NULL RETURNING CLOB) FROM TABLE(${objectColumn}) RAPIDB_ELEMENT), TO_CLOB('[]')), NVL((SELECT JSON_ARRAYAGG(RAPIDB_EXPECTED.ITEM_VALUE ORDER BY RAPIDB_EXPECTED.ORDINALITY NULL ON NULL RETURNING CLOB) FROM ${expectedJson}), TO_CLOB('[]'))) = 0`,
        params: [JSON.stringify(values)],
      };
    }
    if (!column.objectAttributes?.length) return null;
    const objectColumn = tableAlias
      ? `${this.quoteIdentifier(tableAlias)}.${this.quoteIdentifier(column.name)}`
      : this.quoteIdentifier(column.name);
    const expressions = column.objectAttributes.map(
      (attribute, index) =>
        `DECODE(${objectColumn}.${this.quoteIdentifier(attribute.name)}, ${oracleObjectJsonAttributeExpr(paramIndex + index, attribute)}, 1, 0) = 1`,
    );
    return {
      sql: `${objectColumn} IS NOT NULL AND ${expressions.join(" AND ")}`,
      params: column.objectAttributes.map(() => value),
    };
  }
  getUpdateTableAlias(): string {
    return "RAPIDB_UPDATE_ROW";
  }
  protected override getQuestionMarkPlaceholderOptions() {
    return { dialect: "oracle" } as const;
  }
  materializePreviewInsertSql(
    sql: string,
    params: readonly unknown[] | undefined,
    columns: readonly ColumnTypeMeta[],
  ): string {
    if (!params || params.length === 0 || columns.length === 0) {
      return this.materializePreviewSql(sql, params);
    }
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
    const offsets = indexedPlaceholderOffsets(
      sql,
      ":",
      this.getQuestionMarkPlaceholderOptions(),
    );
    return replaceIndexedPlaceholders(sql, offsets, ({ index, text }) => {
      if (index < 0 || index >= params.length) {
        return text;
      }
      return this.formatOracleColumnAwarePreviewLiteral(
        params[index],
        columns[index],
      );
    });
  }
  private formatOracleColumnAwarePreviewLiteral(
    value: unknown,
    column: ColumnTypeMeta | undefined,
  ): string {
    if (column !== undefined && isOracleTypedBind(value)) {
      return this.formatOracleColumnAwarePreviewLiteral(value.val, column);
    }
    if (column !== undefined) {
      if (value instanceof Date && !Number.isNaN(value.getTime())) {
        const typeName = oracleTypeName(column.nativeType);
        if (typeName === "DATE") {
          const temporalText = oracleTimestampPreviewText(value, true).slice(
            0,
            19,
          );
          return `TO_DATE('${escapeSqlPreviewStringLiteral(temporalText)}', 'YYYY-MM-DD HH24:MI:SS')`;
        }
        if (isTimezoneAwareOracleTemporal(column.nativeType)) {
          const temporalText = oracleTimestampPreviewText(value, true);
          return `TO_TIMESTAMP_TZ('${escapeSqlPreviewStringLiteral(temporalText)} +00:00', 'YYYY-MM-DD HH24:MI:SS.FF3 TZH:TZM')`;
        }
        if (typeName.startsWith("TIMESTAMP")) {
          const temporalText = oracleTimestampPreviewText(value, false);
          return `TO_TIMESTAMP('${escapeSqlPreviewStringLiteral(temporalText)}', 'YYYY-MM-DD HH24:MI:SS.FF3')`;
        }
      }
      if (typeof value === "string") {
        const typeName = oracleTypeName(column.nativeType);
        if (typeName === "XMLTYPE") {
          return formatOracleXmlPreviewExpression(value);
        }
        if (typeName === "CLOB") {
          return formatOracleLobPreviewExpression(value, {
            converter: "TO_CLOB",
          });
        }
        if (typeName === "NCLOB") {
          return formatOracleLobPreviewExpression(value, {
            converter: "TO_NCLOB",
            useNationalCharacterSet: true,
          });
        }
        if (typeName === "NCHAR" || typeName === "NVARCHAR2") {
          return formatSqlPreviewStringLiteral(value, "N");
        }
      }
    }
    return this.formatPreviewSqlLiteral(value);
  }
  protected override formatPreviewSqlLiteral(value: unknown): string {
    if (isOracleTypedBind(value)) {
      const text = value.val;
      if (typeof text !== "string") {
        return this.formatPreviewSqlLiteral(text);
      }
      if (value.type === oracledb.DB_TYPE_CLOB) {
        return formatOracleLobPreviewExpression(text, { converter: "TO_CLOB" });
      }
      return value.type === oracledb.DB_TYPE_NCLOB
        ? formatOracleLobPreviewExpression(text, {
            converter: "TO_NCLOB",
            useNationalCharacterSet: true,
          })
        : formatSqlPreviewStringLiteral(
            text,
            value.type === oracledb.DB_TYPE_CHAR ? "" : "N",
          );
    }
    if (value instanceof Date && !Number.isNaN(value.getTime())) {
      return oracleTimestampPreviewLiteral(value);
    }
    if (typeof value === "number" && !Number.isFinite(value)) {
      return Number.isNaN(value)
        ? "BINARY_DOUBLE_NAN"
        : `${value < 0 ? "-" : ""}BINARY_DOUBLE_INFINITY`;
    }
    if (Buffer.isBuffer(value)) {
      return `HEXTORAW('${formatHexSqlPreviewLiteral(value)}')`;
    }
    if (value instanceof ArrayBuffer) {
      return `HEXTORAW('${formatHexSqlPreviewLiteral(Buffer.from(new Uint8Array(value)))}')`;
    }
    if (ArrayBuffer.isView(value)) {
      return `HEXTORAW('${formatHexSqlPreviewLiteral(Buffer.from(value.buffer, value.byteOffset, value.byteLength))}')`;
    }
    return super.formatPreviewSqlLiteral(value);
  }
  override coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === "") {
      return column.category === "text" || column.category === "binary"
        ? null
        : value;
    }
    if (value === null || value === undefined) return value;
    if (value instanceof Date && this.isDatetimeWithTime(column.nativeType)) {
      const text = oracleTemporalSqlBindText(value, column);
      if (text === null)
        throw new TypeError(
          `Column "${column.name}" expects a valid Oracle temporal value.`,
        );
      return text;
    }
    if (typeof value !== "string") return value;
    if (column.category === "float") {
      const nonFinite = oracleBinaryFloatNonFiniteInput(
        value,
        column.nativeType,
      );
      if (nonFinite !== null) return nonFinite;
      const trimmed = value.trim();
      if (trimmed !== "") {
        if (oracleTypeName(column.nativeType) === "FLOAT") {
          if (/^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(trimmed)) {
            return trimmed;
          }
          throw new TypeError(
            `Column "${column.name}" expects a numeric value.`,
          );
        }
        const parsed = Number(trimmed);
        if (Number.isFinite(parsed)) return parsed;
      }
    }
    if (column.category === "binary")
      return super.coerceInputValue(value, column);
    if (this.isDatetimeWithTime(column.nativeType)) {
      const text = oracleTemporalSqlBindText(value, column);
      if (text === null)
        throw new TypeError(
          `Column "${column.name}" expects a valid Oracle temporal value.`,
        );
      return text;
    }
    return isOracleNationalCharacterType(column.nativeType)
      ? oracleBindValue(value, column.nativeType)
      : value;
  }
  coerceOriginalValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (column.objectTypeOwner && column.objectAttributes && value !== null) {
      return oracleObjectJsonValue(value, column);
    }
    const lobType = oracleTypeName(column.nativeType);
    if (
      ["CLOB", "NCLOB", "BLOB"].includes(lobType) &&
      !usesOracleJsonTextValues(column.nativeType) &&
      (value === "" ||
        (lobType === "BLOB" &&
          ((typeof value === "string" && /^(?:0x|\\x)$/i.test(value.trim())) ||
            (Buffer.isBuffer(value) && value.length === 0))))
    ) {
      return "";
    }
    return this.coerceInputValue(value, column);
  }
  override normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ): string | [string, string] | undefined {
    if (this.isDatetimeWithTime(column.nativeType)) {
      if (operator === "like" || operator === "ilike") {
        return super.normalizeFilterValue(
          { ...column, category: "text" },
          operator,
          value,
        );
      }
      if (
        value === undefined ||
        operator === "is_null" ||
        operator === "is_not_null"
      ) {
        return super.normalizeFilterValue(column, operator, value);
      }

      const normalizeTemporalValue = (rawValue: string) => {
        return normalizeOracleTemporalFilterValue(rawValue, column);
      };
      if (operator === "between" && Array.isArray(value)) {
        const bounds: [string, string] = [
          normalizeTemporalValue(value[0]),
          normalizeTemporalValue(value[1]),
        ];
        assertFilterBetweenOrder(
          { name: column.name, category: "datetime" },
          bounds,
          [value[0].trim(), value[1].trim()],
        );
        return bounds;
      }
      if (operator === "in" && typeof value === "string") {
        return splitSqlFilterList(value).map(normalizeTemporalValue).join(", ");
      }
      if (typeof value === "string") {
        return normalizeTemporalValue(value);
      }
      return value;
    }
    const binaryType = oracleTypeName(column.nativeType);
    if (
      (binaryType === "BLOB" || binaryType === "RAW") &&
      (operator === "eq" || operator === "neq") &&
      typeof value === "string" &&
      !isHexLike(value.trim()) &&
      !(binaryType === "RAW" && /^(?:[0-9a-fA-F]{2})*$/.test(value.trim()))
    ) {
      throw invalidTypedFilterValueError(
        column.name,
        operator,
        value.trim(),
        "bytes as 0x followed by hexadecimal digits, two per byte (such as 0x48656c6c6f)",
      );
    }
    const normalized = super.normalizeFilterValue(column, operator, value);
    const rowidType = oracleTypeName(column.nativeType);
    if (
      (rowidType === "ROWID" || rowidType === "UROWID") &&
      (operator === "eq" || operator === "neq" || operator === "in") &&
      typeof normalized === "string"
    ) {
      const rowids =
        operator === "in"
          ? splitSqlFilterList(normalized)
          : [normalized.trim()];
      const invalid = rowids.find(
        (rowid) =>
          !ORACLE_ROWID_RE.test(rowid) &&
          !(rowidType === "UROWID" && ORACLE_LOGICAL_ROWID_RE.test(rowid)),
      );
      if (invalid !== undefined) {
        throw markRequestRefusal(
          new TypeError(
            `[RapiDB Filter] Column ${column.name} expects ${operator === "in" ? "Oracle rowids separated by commas" : "an Oracle rowid"}, such as AAAR3sAAEAAAACXAAA; ${JSON.stringify(invalid)} is not one.`,
          ),
        );
      }
      return rowids.join(", ");
    }
    if (
      isOracleIntervalType(column.nativeType) &&
      (operator === "eq" || operator === "neq") &&
      typeof normalized === "string"
    ) {
      const valid = oracleTypeName(column.nativeType).includes("YEAR")
        ? /^[+-]?\d+-\d{1,2}$/.test(normalized) ||
          /^-?P(?=\d)(?:\d+Y)?(?:\d+M)?$/i.test(normalized)
        : /^[+-]?\d+ \d{1,2}:\d{1,2}:\d{1,2}(?:\.\d+)?$/.test(normalized) ||
          /^-?P(?=\d|T\d)(?:\d+D)?(?:T(?=\d)(?:\d+H)?(?:\d+M)?(?:\d+(?:\.\d+)?S)?)?$/i.test(
            normalized,
          );
      if (!valid) {
        throw markRequestRefusal(
          new TypeError(
            `[RapiDB Filter] Column ${column.name} expects a valid Oracle interval value.`,
          ),
        );
      }
    }
    if (oracleTypeName(column.nativeType) !== "XMLTYPE") {
      return normalized;
    }
    if (typeof normalized === "string") {
      return normalizeOracleXmlValue(normalized) ?? normalized;
    }
    return normalized;
  }
  override formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (isOracleTypedBind(value))
      return this.formatOutputValue(value.val, column);
    if (value === null || value === undefined) return value;
    if (Buffer.isBuffer(value)) return super.formatOutputValue(value, column);
    if (typeof value === "bigint") return value.toString();
    if (oracleTypeName(column.nativeType) === "DATE") {
      if (typeof value === "string") {
        const match =
          /^(-?\d{4}-\d{2}-\d{2})(?:[ T](\d{2}:\d{2}:\d{2}))?$/.exec(
            value.trim(),
          );
        if (match?.[1] && isOracleDateOnly(match[1])) {
          return match[2] ? `${match[1]} ${match[2]}` : match[1];
        }
      }
      const formatted = formatOracleWallClockDate(value);
      if (formatted !== null) return formatted;
    }
    if (column.category === "float") {
      const normalizedFloat = normalizeOracleFloatValue(value);
      if (normalizedFloat !== null) return normalizedFloat;
    }
    if (isOracleIntervalType(column.nativeType)) {
      const intervalText = normalizeOracleIntervalValue(value);
      if (intervalText !== null) return intervalText;
    }
    if (oracleTypeName(column.nativeType) === "XMLTYPE") {
      const xmlText = normalizeOracleXmlValue(value);
      if (xmlText !== null) return xmlText;
    }
    if (this.isDatetimeWithTime(column.nativeType)) {
      if (
        value instanceof Date &&
        isTimezoneAwareOracleTemporal(column.nativeType)
      ) {
        return oracleTemporalBindText(value, column) ?? value;
      }
      if (
        value instanceof Date &&
        !isTimezoneAwareOracleTemporal(column.nativeType)
      ) {
        const formatted = formatOracleWallClockDate(value);
        if (formatted !== null) return formatted;
      }
      const timezoneAware = isTimezoneAwareOracleTemporal(column.nativeType);
      const formatted = normalizeOracleTemporalValue(value, {
        preserveExplicitTimezoneText: timezoneAware,
        includeExplicitTimezone: timezoneAware,
      });
      if (formatted !== null) return formatted;
    }
    return super.formatOutputValue(value, column);
  }
  override checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    options?: PersistedEditCheckOptions,
  ): PersistedEditCheckResult | null {
    if (isOracleTypedBind(expectedValue)) {
      return this.checkPersistedEdit(column, expectedValue.val, options);
    }
    if (column.collectionKind === "varray") {
      if (expectedValue === null) {
        if (options === undefined) return { ok: true, shouldVerify: true };
        return options.persistedValue === null
          ? { ok: true, shouldVerify: true }
          : {
              ok: false,
              shouldVerify: true,
              message: `Oracle VARRAY column "${column.name}" did not match the requested NULL value after it was read back.`,
            };
      }
      const canonicalize = (value: unknown): string | null => {
        try {
          return canonicalOracleVarrayTextValue(value, column);
        } catch {
          return null;
        }
      };
      const expected = canonicalize(expectedValue);
      if (expected === null) {
        return {
          ok: false,
          shouldVerify: false,
          message: `Column "${column.name}" expects a valid Oracle VARRAY value.`,
        };
      }
      if (options === undefined) return { ok: true, shouldVerify: true };
      if (canonicalize(options.persistedValue) === expected) {
        return { ok: true, shouldVerify: true };
      }
      return {
        ok: false,
        shouldVerify: true,
        message: `Oracle VARRAY column "${column.name}" did not match the requested value after it was read back.`,
      };
    }
    if (usesOracleJsonTextValues(column.nativeType)) {
      const isNull = expectedValue === null;
      if (isNull) {
        return options === undefined || options.persistedValue === null
          ? { ok: true, shouldVerify: true }
          : {
              ok: false,
              shouldVerify: true,
              message: `Oracle JSON column "${column.name}" did not preserve SQL NULL.`,
            };
      }
      const canonicalize = (value: unknown): string | null => {
        try {
          const jsonText =
            typeof value === "string"
              ? value
              : value !== null && typeof value === "object"
                ? JSON.stringify(value)
                : null;
          return jsonText === undefined || jsonText === null
            ? null
            : canonicalizeJsonNumericValues(jsonText, {
                requireUniqueKeys: true,
              });
        } catch {
          return null;
        }
      };
      const expected = canonicalize(expectedValue);
      if (expected === null) {
        return {
          ok: false,
          shouldVerify: false,
          message: `Column "${column.name}" expects a valid Oracle JSON value.`,
        };
      }
      if (options === undefined) return { ok: true, shouldVerify: true };
      if (canonicalize(options.persistedValue) === expected) {
        return { ok: true, shouldVerify: true };
      }
      return {
        ok: false,
        shouldVerify: true,
        message: `Oracle JSON column "${column.name}" did not match the requested value after it was read back.`,
      };
    }
    const isNamedObject =
      Boolean(column.objectTypeOwner || column.objectTypeName) ||
      (column.category === "other" &&
        canonicalOracleJsonObject(expectedValue) !== null);
    if (isNamedObject) {
      if (expectedValue === null) {
        return options === undefined || options.persistedValue === null
          ? { ok: true, shouldVerify: true }
          : {
              ok: false,
              shouldVerify: true,
              message: `Oracle object column "${column.name}" did not preserve SQL NULL.`,
            };
      }
      const canonicalize = (value: unknown): string | null => {
        try {
          return column.objectAttributes?.length
            ? canonicalOracleObjectValue(value, column)
            : canonicalOracleJsonObject(value);
        } catch {
          return null;
        }
      };
      const expected = canonicalize(expectedValue);
      if (expected === null) {
        return {
          ok: false,
          shouldVerify: false,
          message: `Column "${column.name}" expects a valid Oracle object value.`,
        };
      }
      if (options === undefined) return { ok: true, shouldVerify: true };
      const actual = canonicalize(options.persistedValue);
      if (actual === expected) return { ok: true, shouldVerify: true };
      return {
        ok: false,
        shouldVerify: true,
        message: `Oracle object value did not match the requested value after it was read back.`,
      };
    }
    const baseType = column.nativeType.toUpperCase().split("(")[0].trim();
    if (column.category === "integer") {
      const constraint =
        baseType === "NUMBER"
          ? (() => {
              const parsed = this.parseExactNumericConstraint(
                column.nativeType,
              );
              return {
                precision: parsed.precision,
                scale: parsed.scale ?? 0,
              };
            })()
          : { precision: null, scale: 0 };
      return this.checkExactNumericPersistedEdit(
        column,
        expectedValue,
        constraint,
        options,
      );
    }
    if (column.category === "decimal") {
      if (baseType !== "NUMBER") {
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
        oracleBinaryFloatNonFiniteInput(expectedValue, column.nativeType) !==
        null
      ) {
        return this.checkNormalizedPersistedEdit(
          column,
          expectedValue,
          options,
          (value) => {
            const nonFinite = oracleBinaryFloatNonFiniteInput(
              value,
              column.nativeType,
            );
            return nonFinite === null ? null : { canonical: String(nonFinite) };
          },
        );
      }
      // BINARY_DOUBLE is an 8-byte double: 17 digits accept every value that
      // round-trips through a double, such as 0.30000000000000004.
      const significantDigits =
        oracleTypeName(column.nativeType) === "BINARY_DOUBLE"
          ? 17
          : oracleFloatPrecision(column.nativeType);
      if (significantDigits !== null) {
        return this.checkApproximateNumericPersistedEdit(
          column,
          expectedValue,
          significantDigits,
          options,
        );
      }
      return this.checkNormalizedPersistedEdit(
        column,
        expectedValue,
        options,
        (value) => {
          if (value === null || value === "") {
            return { canonical: "\u0000__RAPIDB_ORACLE_FLOAT_NULL__\u0000" };
          }
          if (
            (typeof value !== "string" && typeof value !== "number") ||
            !/\d/.test(String(value))
          ) {
            return null;
          }
          try {
            return { canonical: canonicalOracleObjectNumber(value) };
          } catch {
            return null;
          }
        },
        `Column "${column.name}" expects a numeric value.`,
      );
    }
    if (column.category === "binary") {
      return this.checkBinaryPersistedEdit(
        column,
        expectedValue === "" ? null : expectedValue,
        options,
      );
    }
    if (isTemporalCategory(column.category)) {
      const type = oracleTypeName(column.nativeType);
      const precision =
        type === "DATE"
          ? 0
          : Number(
              /TIMESTAMP(?:\((\d+)\))?/i.exec(column.nativeType)?.[1] ?? 6,
            );
      const text =
        expectedValue === null || expectedValue === ""
          ? null
          : oracleTemporalBindText(expectedValue, column);
      const fraction = text
        ? (normalizeOracleTemporalText(text)?.text.split(".")[1] ?? "")
        : "";
      if (fraction.length > precision) {
        return {
          ok: false,
          shouldVerify: false,
          message: `Column "${column.name}" supports at most ${precision} fractional second digits.`,
        };
      }
      return this.checkNormalizedPersistedEdit(
        column,
        expectedValue,
        options,
        (value) => {
          if (this.buildTablePrimaryKeyExpr(column)) {
            if (isOracleSignedTemporalText(value)) {
              return { canonical: trimOracleTemporalFraction(value) };
            }
            const input = canonicalOracleTemporalEdit(value, column);
            if (input !== null) {
              return {
                canonical:
                  value === null || value === ""
                    ? input
                    : input
                        .replace("T", " ")
                        .replace(/Z$/, "")
                        .replace(/^(?!-)/, " "),
              };
            }
            return null;
          }
          const canonical = canonicalOracleTemporalEdit(value, column);
          return canonical === null ? null : { canonical };
        },
        `Column "${column.name}" expects a valid Oracle temporal value.`,
      );
    }
    if (column.category === "text") {
      const expectedText = expectedValue === "" ? null : expectedValue;
      if (oracleTypeName(column.nativeType) === "XMLTYPE") {
        return this.checkNormalizedPersistedEdit(
          column,
          expectedText,
          options,
          (value) => {
            if (value === null) {
              return { canonical: "\u0000__RAPIDB_ORACLE_XML_NULL__\u0000" };
            }
            if (typeof value !== "string") {
              return null;
            }
            return {
              canonical: normalizeOracleXmlValue(value) ?? value.trim(),
            };
          },
          `Column "${column.name}" expects XML text.`,
        );
      }
      if (["CHAR", "NCHAR"].includes(baseType)) {
        return this.checkFixedWidthCharPersistedEdit(
          column,
          expectedText,
          options,
        );
      }
      return this.checkTextPersistedEdit(column, expectedText, options);
    }
    return null;
  }
  protected override buildPreparedFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    col: string,
    val: string | [string, string],
    paramIndex: number,
  ): FilterConditionResult | null {
    const buildInSql = (
      expression: string,
      count: number,
      placeholder = (index: number) => `:${index}`,
    ): string => {
      const groups: string[] = [];
      const groupSize = 1000;
      for (let offset = 0; offset < count; offset += groupSize) {
        const placeholders = Array.from(
          { length: Math.min(groupSize, count - offset) },
          (_, index) => placeholder(paramIndex + offset + index),
        );
        groups.push(`${expression} IN (${placeholders.join(", ")})`);
      }
      return groups.length === 1 ? groups[0] : `(${groups.join(" OR ")})`;
    };
    if (column.collectionKind === "varray") {
      if (
        !["CHAR", "NCHAR", "VARCHAR2", "NVARCHAR2"].includes(
          oracleTypeName(column.collectionElementType ?? ""),
        ) ||
        (operator !== "like" && operator !== "ilike")
      ) {
        return null;
      }
      const searchValue = typeof val === "string" ? val : val[0];
      return {
        sql: `EXISTS (SELECT 1 FROM TABLE(${col}) rapidb_element WHERE UPPER(rapidb_element.COLUMN_VALUE) LIKE UPPER(:${paramIndex}) ESCAPE '!')`,
        params: [literalContainsPattern(searchValue)],
      };
    }
    if (
      column.objectAttributes?.length &&
      (operator === "like" || operator === "ilike")
    ) {
      const searchValue = typeof val === "string" ? val : val[0];
      if (!searchValue.trim()) {
        return null;
      }
      const jsonObject = `JSON_OBJECT(${col} RETURNING CLOB)`;
      return {
        sql: `DBMS_LOB.INSTR(UPPER(${jsonObject}), UPPER(:${paramIndex})) > 0`,
        params: [searchValue.trim()],
      };
    }
    if (
      (oracleTypeName(column.nativeType) === "JSON" ||
        /\bIS\s+JSON\s*$/i.test(column.nativeType)) &&
      (operator === "like" || operator === "ilike")
    ) {
      const searchValue = typeof val === "string" ? val : val[0];
      if (!searchValue.trim()) {
        return null;
      }
      const jsonValue = ["JSON", "BLOB"].includes(
        oracleTypeName(column.nativeType),
      )
        ? `JSON_SERIALIZE(${col} RETURNING CLOB)`
        : col;
      return {
        sql: `DBMS_LOB.INSTR(UPPER(${jsonValue}), UPPER(:${paramIndex})) > 0`,
        params: [searchValue.trim()],
      };
    }
    if (
      column.category === "binary" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const bind = `:${paramIndex}`;
      const typeName = oracleTypeName(column.nativeType);
      const coerced = this.coerceInputValue(val, column);
      if (Buffer.isBuffer(coerced) && coerced.length === 0) {
        return {
          sql:
            typeName === "BLOB"
              ? `DBMS_LOB.GETLENGTH(${col}) ${operator === "neq" ? ">" : "="} 0`
              : operator === "neq"
                ? `${col} IS NOT NULL`
                : "1 = 0",
          params: [],
        };
      }
      if (typeName === "BLOB") {
        const param = oracleBindValue(coerced, column.nativeType);
        const operand = isOracleTypedBind(param)
          ? `NVL(${bind}, EMPTY_BLOB())`
          : `TO_BLOB(${bind})`;
        return {
          sql:
            operator === "neq"
              ? `(${col} IS NOT NULL AND NVL(DBMS_LOB.COMPARE(${col}, ${operand}), 1) != 0)`
              : `NVL(DBMS_LOB.COMPARE(${col}, ${operand}), 1) = 0`,
          params: [param],
        };
      }
      const sqlOp = operator === "neq" ? "!=" : "=";
      return {
        sql: `${col} ${sqlOp} ${bind}`,
        params: [coerced],
      };
    }
    if (column.category === "spatial" && typeof val === "string") {
      if (operator !== "eq" && operator !== "neq") {
        return null;
      }
      const searchValue = val.trim();
      if (!searchValue) {
        return null;
      }
      const spatialExpr = `SDO_UTIL.TO_WKTGEOMETRY(${col})`;
      const compareExpr = `NVL(DBMS_LOB.COMPARE(${spatialExpr}, TO_CLOB(:${paramIndex})), 1)`;
      return {
        sql:
          operator === "neq"
            ? `(${col} IS NOT NULL AND ${compareExpr} != 0)`
            : `${compareExpr} = 0`,
        params: [oracleBindValue(searchValue, "CLOB")],
      };
    }
    if (oracleTypeName(column.nativeType) === "XMLTYPE") {
      if (
        operator !== "like" &&
        operator !== "ilike" &&
        operator !== "eq" &&
        operator !== "neq"
      ) {
        return null;
      }
      const xmlValue =
        typeof val === "string"
          ? (normalizeOracleXmlValue(val) ?? val)
          : val[0];
      const xmlExpr = oracleXmlFilterExpr(column);
      const sqlOp = operator === "neq" ? "NOT LIKE" : "LIKE";
      if (operator === "like" || operator === "ilike") {
        return {
          sql: `UPPER(${xmlExpr}) LIKE UPPER(:${paramIndex}) ESCAPE '!'`,
          params: [literalContainsPattern(xmlValue)],
        };
      }
      return {
        sql: `UPPER(${xmlExpr}) ${sqlOp} UPPER(:${paramIndex})`,
        params: [`%${xmlValue}%`],
      };
    }
    if (column.category === "array") {
      if (operator !== "like" && operator !== "ilike") {
        return null;
      }
      const arrayValue = typeof val === "string" ? val : val[0];
      return {
        sql: `UPPER(${col}) LIKE UPPER(:${paramIndex}) ESCAPE '!'`,
        params: [literalContainsPattern(arrayValue)],
      };
    }
    if (
      isOracleIntervalType(column.nativeType) &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      const sqlOp = operator === "neq" ? "<>" : "=";
      const converter = oracleTypeName(column.nativeType).includes("YEAR")
        ? "TO_YMINTERVAL"
        : "TO_DSINTERVAL";
      return {
        sql: `${col} ${sqlOp} ${converter}(:${paramIndex})`,
        params: [val.trim()],
      };
    }
    if (typeof val === "string" && (operator === "eq" || operator === "neq")) {
      const typeName = oracleTypeName(column.nativeType);
      if (typeName === "CLOB" || typeName === "NCLOB") {
        if (val === "") {
          return {
            sql: `DBMS_LOB.GETLENGTH(${col}) ${operator === "neq" ? ">" : "="} 0`,
            params: [],
          };
        }
        const converter = typeName === "NCLOB" ? "TO_NCLOB" : "TO_CLOB";
        return {
          sql:
            operator === "neq"
              ? `(${col} IS NOT NULL AND NVL(DBMS_LOB.COMPARE(${col}, ${converter}(:${paramIndex})), 1) != 0)`
              : `NVL(DBMS_LOB.COMPARE(${col}, ${converter}(:${paramIndex})), 1) = 0`,
          params: [oracleBindValue(val, column.nativeType)],
        };
      }
    }
    if (column.category === "float") {
      const operands = Array.isArray(val)
        ? val
        : operator === "in"
          ? splitSqlFilterList(val)
          : [val];
      if (operands.every((raw) => raw.trim() && !Number.isNaN(Number(raw)))) {
        const bound = operands.map((raw, index) =>
          oracleFloatFilterOperand(raw, column.nativeType, paramIndex + index),
        );
        const params = bound.map(({ param }) => param);
        // A program can store a negative zero, which is shown as 0.
        const target =
          oracleTypeName(column.nativeType) === "BINARY_DOUBLE" &&
          operands.some((raw) => Number(raw) === 0)
            ? `(${col} + 0d)`
            : col;
        if (operator === "between" && bound.length === 2)
          return {
            sql: `${target} BETWEEN ${bound[0].sql} AND ${bound[1].sql}`,
            params,
          };
        if (operator === "in")
          return {
            sql: buildInSql(
              target,
              bound.length,
              (index) => bound[index - paramIndex].sql,
            ),
            params,
          };
        if (isComparisonFilterOperator(operator))
          return {
            sql: `${target} ${this.sqlOperator(operator)} ${bound[0].sql}`,
            params,
          };
      }
    }
    if (
      this.isNumericCategory(column.category) &&
      typeof val === "string" &&
      !Number.isNaN(Number(val)) &&
      val !== ""
    ) {
      const sqlOp = this.sqlOperator(operator);
      return {
        sql: `${col} ${sqlOp} :${paramIndex}`,
        params: [val],
      };
    }
    if (this.isDatetimeWithTime(column.nativeType)) {
      const v = typeof val === "string" ? val : val[0];
      const temporalExpr = oracleTemporalFilterExpr(column);
      if (operator === "like" || operator === "ilike") {
        return {
          sql: `${temporalExpr} LIKE :${paramIndex} ESCAPE '!'`,
          params: [literalContainsPattern(v.trim())],
        };
      }
      // Compared as dates, not as text: BC years would sort backwards.
      const bind = (rawValue: string) => {
        normalizeOracleTemporalFilterValue(rawValue, column);
        const text = oracleTemporalSqlBindText(rawValue, column);
        return oracleTypeName(column.nativeType) === "DATE"
          ? text?.replace(/\.\d+$/, "")
          : text;
      };
      if (operator === "between" && Array.isArray(val)) {
        return {
          sql: `${col} BETWEEN ${oracleTemporalBindExpr(column, paramIndex)} AND ${oracleTemporalBindExpr(column, paramIndex + 1)}`,
          params: [bind(val[0]), bind(val[1])],
        };
      }
      if (operator === "in") {
        const parts = splitSqlFilterList(v);
        return {
          sql: buildInSql(col, parts.length, (index) =>
            oracleTemporalBindExpr(column, index),
          ),
          params: parts.map(bind),
        };
      }
      return {
        sql: `${col} ${operator === "neq" ? "<>" : this.sqlOperator(operator)} ${oracleTemporalBindExpr(column, paramIndex)}`,
        params: [bind(v)],
      };
    }
    const textBind = (text: string): unknown =>
      ["NCHAR", "NVARCHAR2"].includes(oracleTypeName(column.nativeType))
        ? oracleBindValue(text, "NVARCHAR2")
        : text;
    if (operator === "between" && Array.isArray(val)) {
      return {
        sql: `${col} BETWEEN :${paramIndex} AND :${paramIndex + 1}`,
        params: [textBind(val[0]), textBind(val[1])],
      };
    }
    if (
      column.category === "text" &&
      typeof val === "string" &&
      (operator === "eq" || operator === "neq" || operator === "in")
    ) {
      const typeName = oracleTypeName(column.nativeType);
      const exactBind = (text: string): unknown =>
        typeName === "CHAR"
          ? { type: oracledb.DB_TYPE_CHAR, val: text }
          : typeName === "NCHAR"
            ? { type: oracledb.DB_TYPE_NCHAR, val: text }
            : textBind(text);
      if (operator !== "in") {
        if (val === "") {
          return {
            sql: operator === "neq" ? `${col} IS NOT NULL` : "1 = 0",
            params: [],
          };
        }
        return {
          sql: `${col} ${operator === "neq" ? "<>" : "="} :${paramIndex}`,
          params: [exactBind(val)],
        };
      }
      const parts = splitSqlFilterList(val);
      return {
        sql: buildInSql(col, parts.length),
        params: parts.map(exactBind),
      };
    }
    if (operator === "in" && typeof val === "string") {
      const parts = splitSqlFilterList(val);
      return {
        sql: buildInSql(col, parts.length),
        params: parts.map(textBind),
      };
    }
    const v = typeof val === "string" ? val : val[0];
    if (operator === "like" || operator === "ilike") {
      return {
        sql: `UPPER(${col}) LIKE UPPER(:${paramIndex}) ESCAPE '!'`,
        params: [textBind(literalContainsPattern(v))],
      };
    }
    return {
      sql: `UPPER(${col}) LIKE UPPER(:${paramIndex})`,
      params: [textBind(`%${v}%`)],
    };
  }
}
