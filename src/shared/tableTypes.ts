/** Former NULL marker, retained for old insert drafts. Not a database null value. */
export const NULL_SENTINEL = "\x00__NULL__\x00";

export type TypeCategory =
  | "text"
  | "integer"
  | "float"
  | "decimal"
  | "boolean"
  | "date"
  | "time"
  | "datetime"
  | "binary"
  | "json"
  | "uuid"
  | "spatial"
  | "interval"
  | "array"
  | "enum"
  | "lob"
  | "other";

export type ValueSemantics = "plain" | "boolean" | "bit";

export type GeneratedKind = "virtual" | "stored";

export type IdentityGenerationKind = "always" | "by_default" | "auto_increment";

export type ConstraintKind = "primary_key" | "foreign_key" | "unique" | "check";

export type TriggerTiming = "before" | "after" | "instead_of" | "unknown";

export type TriggerEvent =
  | "insert"
  | "update"
  | "delete"
  | "truncate"
  | "unknown";

export type TriggerOrientation = "row" | "statement" | "unknown";

export interface QueryColumnMeta {
  category: TypeCategory | null;
  nativeType?: string;
}

export interface QueryMissingCell {
  rowIndex: number;
  columnIndex: number;
}

const UUID_VALUE_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const INTEGER_VALUE_RE = /^[+-]?\d+$/;
const DECIMAL_VALUE_RE =
  /^[+-]?(?:(?:\d+\.\d*|\.\d+)(?:[eE][+-]?\d+)?|\d+[eE][+-]?\d+)$/;
const DATE_VALUE_RE = /^(\d{4})-(\d{2})-(\d{2})$/;
// ISO end-of-day 24:00 is allowed only with zero minutes, seconds and fraction.
const TIME_VALUE_RE =
  /^(?:(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d+)?)?|24:00(?::00(?:\.0+)?)?)$/;
const DATETIME_VALUE_RE =
  /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(?: ?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d))?$/i;
const HEX_BINARY_DIGITS_RE = /^[0-9a-f]+$/i;
const SPATIAL_VALUE_RE =
  /^(?:srid=\d+;)?\s*(?:point|linestring|polygon|multipoint|multilinestring|multipolygon|geometrycollection|circularstring|compoundcurve|curvepolygon|multicurve|multisurface|polyhedralsurface|tin|triangle)\s*\(/i;

function isCalendarDate(value: string): boolean {
  const match = DATE_VALUE_RE.exec(value);
  if (!match) return false;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (month < 1 || month > 12 || day < 1) return false;

  if (month === 2) {
    const leapYear = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
    return day <= (leapYear ? 29 : 28);
  }
  return day <= ([4, 6, 9, 11].includes(month) ? 30 : 31);
}

export function normalizeBinaryHexDisplayPrefix(value: string): string {
  if (
    value.startsWith("\\x") ||
    value.startsWith("\\X") ||
    value.startsWith("0x") ||
    value.startsWith("0X")
  ) {
    return `0x${value.slice(2)}`;
  }
  return value;
}

function isPrefixedHexBinaryValue(value: string): boolean {
  if (
    value.startsWith("\\x") ||
    value.startsWith("\\X") ||
    value.startsWith("0x") ||
    value.startsWith("0X")
  ) {
    return value.length > 2 && HEX_BINARY_DIGITS_RE.test(value.slice(2));
  }
  return false;
}

export function inferValueCategory(value: unknown): TypeCategory | null {
  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value === "boolean") {
    return "boolean";
  }

  if (typeof value === "bigint") {
    return "integer";
  }

  if (typeof value === "number") {
    return Number.isInteger(value) ? "integer" : "float";
  }

  if (value instanceof Date) {
    return "datetime";
  }

  if (Array.isArray(value)) {
    return "array";
  }

  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    return "binary";
  }

  if (typeof value === "object") {
    return "json";
  }

  if (typeof value !== "string") {
    return null;
  }

  const trimmed = value.trim();
  if (!trimmed) {
    return null;
  }

  if (isPrefixedHexBinaryValue(trimmed)) {
    return "binary";
  }

  if (UUID_VALUE_RE.test(trimmed)) {
    return "uuid";
  }

  if (SPATIAL_VALUE_RE.test(trimmed)) {
    return "spatial";
  }

  const datetime = DATETIME_VALUE_RE.exec(trimmed);
  if (
    datetime &&
    isCalendarDate(datetime[1]) &&
    TIME_VALUE_RE.test(datetime[2])
  ) {
    return "datetime";
  }

  if (isCalendarDate(trimmed)) {
    return "date";
  }

  if (TIME_VALUE_RE.test(trimmed)) {
    return "time";
  }

  if (INTEGER_VALUE_RE.test(trimmed)) {
    return "integer";
  }

  if (DECIMAL_VALUE_RE.test(trimmed)) {
    return "decimal";
  }

  if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
    try {
      const parsed = JSON.parse(trimmed) as unknown;
      return Array.isArray(parsed) ? "array" : "json";
    } catch {
      return null;
    }
  }

  return null;
}

export type FilterOperator =
  | "eq"
  | "neq"
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "between"
  | "like"
  | "ilike"
  | "in"
  | "is_null"
  | "is_not_null";

export type ScalarFilterOperator = Exclude<
  FilterOperator,
  "between" | "is_null" | "is_not_null"
>;

const SCALAR_FILTER_OPERATORS = new Set<ScalarFilterOperator>([
  "eq",
  "neq",
  "gt",
  "gte",
  "lt",
  "lte",
  "like",
  "ilike",
  "in",
]);

export type FilterExpression =
  | {
      column: string;
      operator: ScalarFilterOperator;
      value: string;
    }
  | {
      column: string;
      operator: "between";
      value: [string, string];
    }
  | {
      column: string;
      operator: "is_null" | "is_not_null";
    };

export type FilterDraft =
  | {
      operator: ScalarFilterOperator;
      value: string;
    }
  | {
      operator: "between";
      value: [string, string];
    }
  | {
      operator: "is_null" | "is_not_null";
    };

export type FilterDraftMap = Partial<Record<string, FilterDraft>>;

type FilterDraftColumn = Pick<
  ColumnTypeMeta,
  "name" | "filterable" | "filterOperators"
> &
  Partial<Pick<ColumnTypeMeta, "category" | "exactText">>;

export type PrimaryKeyRole = "partition" | "sort";

export interface ColumnMeta {
  name: string;
  type: string;
  exportCategory?: TypeCategory;
  rangeSubtype?: string;
  collectionKind?: "varray" | "nestedTable";
  collectionElementType?: string;
  collectionTypeOwner?: string;
  collectionTypeName?: string;
  objectTypeOwner?: string;
  objectTypeName?: string;
  objectAttributes?: Array<{ name: string; nativeType: string }>;
  baseType?: string;
  characterSet?: string;
  collation?: string;
  nullable: boolean;
  defaultValue?: string;
  identityGeneration?: IdentityGenerationKind;
  isReadOnly?: boolean;
  sortUnsupportedReason?: string;
  onUpdateExpression?: string;
  isComputed?: boolean;
  computedExpression?: string;
  generatedKind?: GeneratedKind;
  isPersisted?: boolean;
  isPrimaryKey: boolean;
  primaryKeyOrdinal?: number;
  primaryKeyRole?: PrimaryKeyRole;
  /** PostgreSQL array key whose native text must travel outside display cells. */
  postgresArrayPrimaryKey?: boolean;
  /** PostgreSQL interval key whose stored identity must travel outside display cells. */
  postgresIntervalPrimaryKey?: "scalar" | "array";
  /** PostgreSQL enum type, which only the catalog can tell from other named types. */
  postgresEnum?: boolean;
  /** PostgreSQL array element delimiter (pg_type.typdelim) where it is not ",": ";" for box. */
  postgresArrayDelimiter?: string;
  /** Schema of the citext extension whose type (or a domain over it) the column has. */
  postgresCitextSchema?: string;
  /** Schema-qualified enum under the column's domain, compared as that enum. */
  postgresDomainEnumBase?: string;
  /** MySQL TIMESTAMP key whose stored instant must travel outside display cells. */
  mysqlTimestampPrimaryKey?: boolean;
  /** SQL Server sql_variant key whose typed identity must travel outside display cells. */
  mssqlSqlVariantPrimaryKey?: boolean;
  /** Oracle temporal key whose era and precision must travel outside display cells. */
  oracleTemporalPrimaryKey?: boolean;
  isForeignKey: boolean;
}

export interface ColumnTypeMeta extends ColumnMeta {
  category: TypeCategory;
  nativeType: string;
  bsonSubtype?: number;
  /** SQLite rowid alias: stored values are non-null and unique, even if INSERT accepts NULL. */
  sqliteRowidAlias?: true;
  /** SQLite column without a declared type: no affinity, so numbers stay numbers. */
  sqliteUntyped?: true;
  /** Redis value column: category describes comparisons, not stored or editable values. */
  redisValue?: true;
  /** Equality uses the text as entered regardless of the sampled category. */
  exactText?: true;
  /** MongoDB field sampled with strings and numbers: an unquoted number matches numbers, a quoted value strings. */
  mongoMixedNumericText?: true;
  /** MongoDB field sampled with text of several BSON types (string, objectId, symbol): the types seen. */
  mongoTextNativeTypes?: string[];
  filterable: boolean;
  filterOperators: FilterOperator[];
  valueSemantics: ValueSemantics;
}

export interface MongoValueTypeHint {
  category: TypeCategory;
  nativeType: string;
  bsonSubtype?: number;
  /** Distinguishes lossless DBRef baseline text from older display-only text. */
  dbRefTextVersion?: 1;
}

export function isServerGeneratedColumn(
  column: Pick<ColumnMeta, "isComputed" | "generatedKind"> | null | undefined,
): boolean {
  return Boolean(column && (column.isComputed || column.generatedKind));
}

export function isColumnReadOnly(
  column:
    | Pick<ColumnMeta, "isComputed" | "generatedKind" | "isReadOnly">
    | null
    | undefined,
): boolean {
  return Boolean(
    column && (column.isReadOnly || isServerGeneratedColumn(column)),
  );
}

export type IndexDdlSupport = "supported" | "unsupported";

export interface IndexMeta {
  name: string;
  columns: string[];
  unique: boolean;
  primary: boolean;
  partial?: boolean;
  /** At least one key is an expression; its `columns` entry is SQL text, not a column name. */
  expression?: boolean;
  /** The WHERE condition of a partial (filtered) index, where it is known. */
  predicate?: string;
  /**
   * The index's kind, as the engine names it, where it is not an ordinary
   * one (SQL Server: XML, SPATIAL, CLUSTERED COLUMNSTORE and the like).
   */
  kind?: string;
  /**
   * False for a unique index that no UNIQUE or PRIMARY KEY constraint owns,
   * where the engine tells the two apart (SQL Server).
   */
  uniqueConstraint?: boolean;
  /**
   * Further options the engine stores for the index, as JSON values
   * (MongoDB: expireAfterSeconds, sparse, collation and the like, as typed
   * Extended JSON).
   */
  options?: Record<string, unknown>;
  ddlSupport?: IndexDdlSupport;
}

export interface ForeignKeyMeta {
  column: string;
  referencedSchema: string;
  referencedTable: string;
  referencedColumn: string;
  constraintName: string;
  /** The database stores no name: constraintName is RapiDB's own label. */
  generatedName?: boolean;
}

export interface TableConstraintMeta {
  name: string;
  kind: ConstraintKind;
  columns: string[];
  referencedSchema?: string;
  referencedTable?: string;
  referencedColumns?: string[];
  checkExpression?: string;
  source: "catalog" | "derived";
  /** The database stores no name: `name` is RapiDB's own label. */
  generatedName?: boolean;
}

export interface TriggerMeta {
  name: string;
  timing: TriggerTiming;
  events: TriggerEvent[];
  orientation?: TriggerOrientation;
  enabled?: boolean;
  definition?: string;
}

function formatGeneratedColumnDetail(
  column: Pick<
    ColumnMeta,
    | "isComputed"
    | "generatedKind"
    | "computedExpression"
    | "isPersisted"
    | "onUpdateExpression"
  >,
): string | undefined {
  if (!column.isComputed && !column.generatedKind) {
    return undefined;
  }

  const parts = [
    column.generatedKind ? `generated ${column.generatedKind}` : "generated",
    column.computedExpression,
    column.isPersisted ? "persisted" : undefined,
    column.onUpdateExpression
      ? `on update: ${column.onUpdateExpression}`
      : undefined,
  ].filter((value): value is string => Boolean(value));

  return parts.join(", ");
}

function stripOuterDetailParens(value: string): string {
  let current = value.trim();
  while (current.startsWith("(") && current.endsWith(")")) {
    let depth = 0;
    let wrapsWholeValue = true;
    for (let index = 0; index < current.length; index++) {
      const char = current[index];
      if (char === "(") {
        depth++;
        continue;
      }
      if (char === ")") {
        depth--;
        if (depth === 0 && index < current.length - 1) {
          wrapsWholeValue = false;
          break;
        }
      }
    }
    if (!wrapsWholeValue || depth !== 0) {
      break;
    }
    current = current.slice(1, -1).trim();
  }
  return current;
}

export function formatPrimaryKeyRoleLabel(
  role?: PrimaryKeyRole,
): string | undefined {
  const labels: Partial<Record<PrimaryKeyRole, string>> = {
    partition: "Partition key",
    sort: "Sort key",
  };
  return role ? labels[role] : undefined;
}

export function formatPrimaryKeyBadgeLabel(role?: PrimaryKeyRole): "PK" | "SK" {
  return role === "sort" ? "SK" : "PK";
}

export function isColumnAutoIncrement(
  column: Pick<ColumnMeta, "defaultValue" | "identityGeneration">,
): boolean {
  if (column.identityGeneration !== undefined) {
    return true;
  }

  const defaultValue = column.defaultValue?.trim();
  if (!defaultValue) {
    return false;
  }

  const normalizedDefault = stripOuterDetailParens(defaultValue);
  return /^(?:nextval\s*\(|next value for\b)/i.test(normalizedDefault);
}

export function formatColumnDetailDescription(
  column: Pick<
    ColumnMeta,
    | "type"
    | "nullable"
    | "defaultValue"
    | "identityGeneration"
    | "isReadOnly"
    | "isComputed"
    | "generatedKind"
    | "computedExpression"
    | "isPersisted"
    | "onUpdateExpression"
  >,
): string {
  const generated = formatGeneratedColumnDetail(column);
  const autoIncrement = isColumnAutoIncrement(column);
  const extras = [
    autoIncrement
      ? "auto increment"
      : column.defaultValue
        ? `default: ${column.defaultValue}`
        : undefined,
    column.isReadOnly ? "read-only" : undefined,
    generated,
  ].filter((value): value is string => Boolean(value));

  return `${column.type}${column.nullable ? "?" : ""}${extras.length > 0 ? `, ${extras.join(", ")}` : ""}`;
}

export function formatColumnDetailTooltip(
  column: Pick<
    ColumnMeta,
    | "name"
    | "type"
    | "nullable"
    | "defaultValue"
    | "identityGeneration"
    | "isReadOnly"
    | "isComputed"
    | "generatedKind"
    | "computedExpression"
    | "isPersisted"
    | "onUpdateExpression"
    | "isPrimaryKey"
    | "primaryKeyRole"
    | "isForeignKey"
  >,
): string {
  return [
    `${column.name} ${formatColumnDetailDescription(column)}`,
    column.isPrimaryKey
      ? (formatPrimaryKeyRoleLabel(column.primaryKeyRole) ?? "Primary key")
      : undefined,
    column.isForeignKey ? "Foreign key" : undefined,
  ]
    .filter((value): value is string => Boolean(value))
    .join("\n");
}

export function isNumericCategory(category: TypeCategory): boolean {
  return (
    category === "integer" || category === "float" || category === "decimal"
  );
}

const EQ_FILTER_CATEGORIES = new Set<TypeCategory>([
  "integer",
  "float",
  "decimal",
  "date",
  "time",
  "datetime",
  "boolean",
  "binary",
]);

export function defaultFilterOperator(
  column: Pick<ColumnTypeMeta, "category">,
): "eq" | "like" {
  return EQ_FILTER_CATEGORIES.has(column.category) ? "eq" : "like";
}

function hasFilterOperator(
  column: Pick<ColumnTypeMeta, "filterOperators">,
  operator: FilterOperator,
): boolean {
  return column.filterOperators.includes(operator);
}

/** Exact text and enum comparisons use the value as entered, spaces included. */
export function keepsFilterValueAsEntered(
  category: TypeCategory | undefined,
  operator: FilterOperator,
): boolean {
  return (
    (category === "text" || category === "enum") &&
    (operator === "eq" || operator === "neq")
  );
}

function normalizeFilterValue(
  rawValue: string,
  keepAsEntered = false,
): string | null {
  const value = rawValue.trim();
  return value === "" ? null : keepAsEntered ? rawValue : value;
}

function normalizeBetweenFilterValues(
  rawValues: readonly [string, string],
): [string, string] | null {
  const start = normalizeFilterValue(rawValues[0]);
  const end = normalizeFilterValue(rawValues[1]);
  return start && end ? [start, end] : null;
}

export function buildFilterExpressionFromDraft(
  column: FilterDraftColumn,
  draft: FilterDraft | null | undefined,
): FilterExpression | null {
  if (!draft) return null;

  switch (draft.operator) {
    case "is_null":
    case "is_not_null":
      return hasFilterOperator(column, draft.operator)
        ? { column: column.name, operator: draft.operator }
        : null;
    case "between": {
      if (!column.filterable || !hasFilterOperator(column, "between")) {
        return null;
      }

      const value = normalizeBetweenFilterValues(draft.value);
      if (!value) return null;

      return {
        column: column.name,
        operator: "between",
        value,
      };
    }
    default: {
      if (!column.filterable || !hasFilterOperator(column, draft.operator)) {
        return null;
      }

      const exactText =
        column.exactText &&
        (draft.operator === "eq" || draft.operator === "neq");
      const value = exactText
        ? draft.value
        : normalizeFilterValue(
            draft.value,
            keepsFilterValueAsEntered(column.category, draft.operator),
          );
      if (value === null) return null;
      if (
        draft.operator === "in" &&
        !value.split(",").some((entry) => entry.trim().length > 0)
      ) {
        return null;
      }

      return {
        column: column.name,
        operator: draft.operator,
        value,
      };
    }
  }
}

export function serializeFilterDrafts(
  columns: readonly FilterDraftColumn[],
  drafts: FilterDraftMap | null | undefined,
): FilterExpression[] {
  if (!drafts) return [];

  return columns.flatMap<FilterExpression>((column) => {
    const filter = buildFilterExpressionFromDraft(column, drafts[column.name]);
    return filter ? [filter] : [];
  });
}

export function deriveApplicableFilterDrafts(
  columns: readonly FilterDraftColumn[],
  drafts: FilterDraftMap | null | undefined,
): FilterDraftMap {
  if (!drafts) return {};

  return columns.reduce<FilterDraftMap>((activeDrafts, column) => {
    const draft = drafts[column.name];
    if (!draft || !buildFilterExpressionFromDraft(column, draft)) {
      return activeDrafts;
    }

    activeDrafts[column.name] = draft;
    return activeDrafts;
  }, {});
}

export function coerceFilterExpressions(
  rawFilters: unknown,
): FilterExpression[] {
  if (!Array.isArray(rawFilters)) return [];

  return rawFilters.flatMap<FilterExpression>(
    (rawFilter): FilterExpression[] => {
      if (!rawFilter || typeof rawFilter !== "object") {
        return [];
      }

      const filter = rawFilter as Record<string, unknown>;
      const columnName =
        typeof filter.column === "string" ? filter.column : null;
      if (!columnName) return [];

      const operator = filter.operator;

      if (operator === "is_null" || operator === "is_not_null") {
        return [{ column: columnName, operator }];
      }

      if (operator === "between") {
        const value = filter.value;
        if (
          Array.isArray(value) &&
          value.length === 2 &&
          typeof value[0] === "string" &&
          typeof value[1] === "string"
        ) {
          const normalized = normalizeBetweenFilterValues([value[0], value[1]]);
          return normalized
            ? [
                {
                  column: columnName,
                  operator,
                  value: normalized,
                },
              ]
            : [];
        }

        return [];
      }

      if (
        typeof operator === "string" &&
        SCALAR_FILTER_OPERATORS.has(operator as ScalarFilterOperator) &&
        typeof filter.value === "string"
      ) {
        // The column is not known here: the driver trims eq/neq where its
        // column type does not keep the value as entered.
        const value = normalizeFilterValue(
          filter.value,
          operator === "eq" || operator === "neq",
        );
        return value
          ? [
              {
                column: columnName,
                operator: operator as ScalarFilterOperator,
                value,
              },
            ]
          : [];
      }

      return [];
    },
  );
}
