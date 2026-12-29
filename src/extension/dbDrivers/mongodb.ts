import { AsyncLocalStorage } from "node:async_hooks";
import { isIP, isIPv6 } from "node:net";
import { checkServerIdentity } from "node:tls";
import vm from "node:vm";
import {
  assertMongoUriOptionNameEncoding,
  buildMongoFieldsUri,
  decodeMongoUriDatabasePath,
  getMongoConnectionUri,
  normalizeMongoConnectionConfig,
  parseMongoUriPathAndQuery,
  resolveMongoConnectionMode,
  stripMongoUriTlsOptions,
} from "../../shared/mongoConnection";
import { resolveMongoDatabaseName } from "../../shared/mongoDatabase";
import { noSqlDeleteObservationError } from "../../shared/noSqlDeleteObservation";
import { compareNumericTokens } from "../../shared/numericNormalization";
import { QUERY_LIMIT_POLICY } from "../../shared/safetyContracts";
import type { ConnectionConfig } from "../connectionManager";
import {
  getSshTcpForwardTransport,
  getTlsServername,
} from "../driverRuntimeConfig";
import { resolveConnectionTlsSettings } from "../services/connectionTls";
import {
  ConnectionLossError,
  connectionLossDetail,
  lostTopology,
} from "../utils/connectionLoss";
import { errorMessage } from "../utils/errorHandling";
import {
  JsonNumericPrecisionError,
  parseJsonForWrite,
} from "../utils/jsonWriteSafety";
import { allowReadOnlyQuery, denyReadOnlyQuery } from "../utils/readOnlyGuards";
import {
  formatDatetimeForDisplay,
  hexFromBuffer,
  isHexLike,
  parseHexToBuffer,
} from "./BaseDBDriver";
import {
  Binary,
  BSON,
  BSONRegExp,
  BSONSymbol,
  Code,
  type Collection,
  DBRef,
  Decimal128,
  type Document,
  Double,
  type FindOptions,
  Int32,
  Long,
  MaxKey,
  MinKey,
  MongoBulkWriteError,
  MongoClient,
  MongoNetworkError,
  MongoOperationTimeoutError,
  MongoServerError,
  MongoServerSelectionError,
  MongoTopologyClosedError,
  MongoWriteConcernError,
  ObjectId,
  Timestamp,
  UUID,
} from "./clients/mongodb";
import { ConnectionLossSignal } from "./connectionLossSignal";
import { deleteRowsSequentially, prepareDeleteBatch } from "./deleteOutcomes";
import {
  assertFilterBetweenOrder,
  invalidTypedFilterValueError,
} from "./filterOperands";
import { getMetadataSdkOptions } from "./metadataCancellation";
import {
  buildMongoObservedDeleteFilter,
  type MongoDeleteState,
  observeMongoDeleteState,
} from "./mongodbDeleteObservation";
import {
  decodeMongoExportCommand,
  iterateMongoTableCursor,
  MONGO_EXPORT_BSON_OPTIONS,
  MONGO_NATIVE_BSON_OPTIONS,
  MONGO_TABLE_BSON_OPTIONS,
  mongoExportDbPointerNamespace,
  mongoOutOfRangeDateMs,
  mongoWireIsDbPointer,
  readMongoExportCursor,
} from "./mongodbExportBson";
import {
  canLoseKeyOrder,
  editInStoredOrder,
  originalInStoredOrder,
  withStoredKeyOrder,
} from "./mongodbKeyOrder";
import {
  MONGO_TABLE_COLUMN_LIMIT,
  MongoTableReadBudget,
  throwMongoTableColumnLimit,
} from "./mongodbTableReadBudget";
import {
  MONGO_EJSON_RESERVED_DOCUMENT_KEYS,
  toMongoTypedJson,
} from "./mongodbTypedJson";
import { assertMongoshSupportedSyntax } from "./mongoshSyntax";
import { MutationNotExecutedError } from "./mutationExecutionState";
import {
  applyFilters,
  applySort,
  createNoSqlUnsupportedMetadataHandlers,
  inferColumnsFromRows,
  isPlainRecord,
  mapRecordValues,
  mapRowToQueryRow,
  pageRows,
  setOwnField,
  splitInFilterValues,
  splitPlainInFilterValues,
  sumWriteReportCounts,
} from "./nosqlUtils";
import {
  findServerReportedQueryError,
  isQueryNotSent,
  isServerReportedQueryError,
  markQueryNoEffect,
  markQueryNotSent,
  mongoErrorCode,
  queryNoEffectReason,
  reportedQueryErrorOf,
  withReportedQueryError,
} from "./queryErrorOutcome";
import { isRequestRefusal, markRequestRefusal } from "./requestRefusal";
import {
  type DriverTimeoutSettingsProvider,
  getDefaultDriverTimeoutSettings,
  getQueryRemainingTimeoutMs,
  isQueryAbort,
  throwIfQueryCancelled,
} from "./timeout";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  ConnectionLossListener,
  DatabaseInfoList,
  DriverDeleteRowsRequest,
  DriverEntityManifest,
  DriverInsertRowRequest,
  DriverMutationResult,
  DriverOperationContext,
  DriverSubscription,
  DriverTableExportChunk,
  DriverTableExportFormat,
  DriverTablePageRequest,
  DriverTablePageResult,
  DriverUpdateRowOutcome,
  DriverUpdateRowsRequest,
  FilterExpression,
  FilterOperator,
  IDBDriver,
  IndexMeta,
  MongoValueTypeHint,
  MutationPreviewData,
  NoSqlDeleteObservation,
  PreparedObservedDelete,
  QueryColumnMeta,
  QueryExecutionOptions,
  QueryResult,
  QueryWriteItemError,
  QueryWriteReport,
  SchemaInfo,
  TableInfo,
  TransactionOperation,
  TypeCategory,
} from "./types";
import {
  colKey,
  filterOperatorsForCategory,
  resolveFilterOperators,
  withoutExactTextFilterOperators,
} from "./types";
import {
  completeDriverUpdateRowsResult,
  failedDriverUpdateRows,
} from "./updateRowOutcomes";

const MONGODB_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table", "view"],
  tableSections: {
    columns: "supported",
    constraints: "not_applicable",
    indexes: "supported",
    triggers: "not_applicable",
  },
  tableSectionOverridesByObjectKind: {
    view: {
      indexes: "not_applicable",
    },
  },
};

type MongoSchemaType = MongoValueTypeHint;

export { BSON, Timestamp };

export type MongoshChainOperation = {
  op: string;
  args: unknown[];
};

const MONGO_CLOSE_ANSWER_MS = 1_000;
type MongoSdkOptions = { signal?: AbortSignal; timeoutMS?: number };

const MONGO_ROW_MUTATION_ROUTER =
  "MongoDB Table Viewer cannot edit or delete rows through a router, load-balanced endpoint, or direct shard/config server. It does not support shard-key routing, and _id alone may not identify the selected document. Use the Query Editor with the full document key (including the shard key) on a sharded collection.";
const MONGO_ROW_MUTATION_UNVERIFIED =
  "MongoDB Table Viewer cannot edit or delete rows because it could not verify a standalone or non-sharded replica set. Check the connection topology and permissions (older replica sets require collStats), or use the Query Editor with an explicit, unique document key.";
const MONGO_MIN_SUPPORTED_WIRE_VERSION = 8;

const MONGO_AUTHORIZED_COLLECTION_NAMES = {
  authorizedCollections: true,
  nameOnly: true,
} as const;

function toMongoTableTotalCount(value: unknown): number {
  let count = value;
  if (value instanceof Int32 || value instanceof Double) {
    count = value.valueOf();
  } else if (value instanceof Long && !(value instanceof Timestamp)) {
    count = value.toBigInt();
  }
  if (typeof count === "number" && Number.isSafeInteger(count) && count >= 0) {
    return count;
  }
  if (
    typeof count === "bigint" &&
    count >= 0n &&
    count <= BigInt(Number.MAX_SAFE_INTEGER)
  ) {
    return Number(count);
  }
  throw new Error(
    "MongoDB returned a document count that is not a non-negative safe integer. The Table Viewer cannot paginate this result; try a narrower filter or the Query Editor.",
  );
}

const MONGO_DB_POINTER_TYPE: MongoSchemaType = {
  category: "other",
  nativeType: "dbPointer",
};

export type MongoshOperation = {
  dbName?: string;
  collName?: string;
  op: string;
  args: unknown[];
  chainOps: MongoshChainOperation[];
};

const MONGO_SCALAR_MISS = Symbol("mongo-scalar-miss");
const MONGO_NUMERIC_LITERAL_RE =
  /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i;
const MONGO_TYPED_NUMERIC_NATIVE_TYPES = new Set([
  "int",
  "int32",
  "long",
  "int64",
  "double",
  "number",
  "decimal",
  "decimal128",
]);
const MONGO_CLIENT_SIDE_LIKE_NATIVE_TYPES = new Set([
  "objectId",
  "javascript",
  "javascriptWithScope",
  "regex",
  "dbPointer",
  "dbRef",
  "minKey",
  "maxKey",
]);
const MONGO_TYPED_EDIT_NATIVE_TYPES = new Set([
  "objectId",
  "uuid",
  "date",
  "timestamp",
  "decimal",
  "decimal128",
  "double",
  "number",
  "int",
  "int32",
  "long",
  "int64",
  "bool",
  "javascriptWithScope",
  "dbPointer",
  "dbRef",
  "regex",
]);
const MONGO_NULL_LIKE_BSON_TYPES = ["null", "missing", "undefined"];
const MONGO_BSON_EMBEDDED_NATIVE_TYPES = new Set(["bsonDocument", "bsonArray"]);
const MONGO_SPECIAL_DOUBLE_LITERALS = new Set([
  "NaN",
  "Infinity",
  "-Infinity",
  "-0",
]);
const MONGO_READ_HELPER_OPTION_KEYS = new Map([
  ["find", new Set(["allowDiskUse", "comment", "maxTimeMS"])],
  ["findOne", new Set(["allowDiskUse", "comment", "maxTimeMS"])],
  ["aggregate", new Set(["allowDiskUse", "comment", "maxTimeMS"])],
  ["countDocuments", new Set(["comment", "maxTimeMS"])],
]);
const UUID_VALUE_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const BASE64_VALUE_RE =
  /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
export const MONGO_CODE_SCOPE_ERROR =
  'MongoDB Code scope must be a document: BSON sends any other scope as a document with other contents (an array [1, 2] as {"0": 1, "1": 2}, a date as {}). Nothing was sent: write the scope as {name: value, …}.';
const MONGO_BINDATA_ARGUMENTS_ERROR =
  "BinData requires an integer subtype from 0 to 255 and a canonical base64 string.";
const DISPLAY_DATETIME_RE =
  /^(\d{4}|[+-]\d{6})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(?: ?(Z|[+-]\d{2}(?::?\d{2})?))?$/i;
const MONGO_EXACT_TEXT_NATIVE_TYPES = new Set([
  "string",
  "symbol",
  "javascript",
]);
const TIMESTAMP_LITERAL_RE = /^Timestamp\((\d+),\s*(\d+)\)$/i;
const MONGOSH_ISODATE_RE =
  /^(\d{4})-?(\d{2})-?(\d{2})(?:[T ](\d{2})(?::?(\d{2})(?::?(\d{2})(?:\.(\d+))?)?)?(Z|[+-]\d{2}(?::?\d{2})?)?)?$/;
const MONGOSH_ISODATE_MIN_MS = -62167219200000;
const MONGOSH_ISODATE_MAX_MS = 253402300799999;

const MONGO_DESCRIBED_INDEX_FIELDS = new Set([
  "v",
  "key",
  "name",
  "ns",
  "unique",
  "partialFilterExpression",
]);

const MONGODB_READ_ONLY_QUERY_REASON =
  "[RapiDB] Read-only MongoDB connections allow only find, findOne, countDocuments, getCollectionNames, and aggregate queries without $out or $merge (read-only cursor modifiers only), and db.runCommand with ping, buildInfo, find, aggregate (without $out or $merge), count, distinct, listCollections, listIndexes, collStats or dbStats.";
const MONGODB_QUERY_HARD_CAP = QUERY_LIMIT_POLICY.hardCap;
const MONGODB_DEFAULT_SAMPLE_ROWS = 100;
const MONGODB_SCHEMA_SAMPLE_LIMIT = 50;
const MONGODB_MUTATION_ARGUMENT_COUNTS = new Map([
  ["insertOne", 1],
  ["insertMany", 1],
  ["updateOne", 2],
  ["updateMany", 2],
  ["deleteOne", 1],
  ["deleteMany", 1],
]);
const MONGO_DRIVER_COMMAND_FIELDS = [
  "$db",
  "lsid",
  "txnNumber",
  "autocommit",
  "startTransaction",
  "$clusterTime",
  "$readPreference",
];
const MONGO_CREATE_INDEX_OPTIONS = new Set([
  "background",
  "unique",
  "name",
  "partialFilterExpression",
  "sparse",
  "hidden",
  "expireAfterSeconds",
  "storageEngine",
  "collation",
  "weights",
  "default_language",
  "language_override",
  "textIndexVersion",
  "2dsphereIndexVersion",
  "bits",
  "min",
  "max",
  "bucketSize",
  "wildcardProjection",
  "commitQuorum",
]);
const MONGOSH_VM_TIMEOUT_MS = 5000;
const MONGODB_UNSUPPORTED_METADATA =
  createNoSqlUnsupportedMetadataHandlers("MongoDB");
const MONGOSH_UNSAFE_TOKENS = [
  "process",
  "globalThis",
  "Function",
  "eval",
  "require",
  "import",
  "module",
  "constructor",
  "prototype",
] as const;
const MONGOSH_UNSAFE_TOKEN_RE = new RegExp(
  `(^|[^\\w$])(${MONGOSH_UNSAFE_TOKENS.join("|")})(?=$|[^\\w$])`,
);
const MONGOSH_UNSAFE_PATTERN_RULES: Array<{
  re: RegExp;
  reason: string;
}> = [
  { re: /(^|[^\w$])(__\w+__)(?=$|[^\w$])/, reason: "double-underscore key" },
  {
    re: /(^|[^\w$])(while|for|try|catch)(?=$|[^\w$])/,
    reason: "control-flow statement",
  },
  { re: /=>/, reason: "arrow function" },
];
const MONGOSH_UNSAFE_OBJECT_KEY_RE = /^(?:constructor|prototype|__\w+__)$/;
const MONGOSH_IDENTIFIER_START_RE = /[$_\p{ID_Start}]/u;
const MONGOSH_IDENTIFIER_RE = /^[$\p{ID_Continue}\u200C\u200D]+/u;

function isMongoshObjectKeyPosition(
  previous: string,
  following: string | undefined,
  computedBrackets: number,
): boolean {
  return (
    computedBrackets === 0 &&
    following === ":" &&
    (previous === "{" || previous === ",")
  );
}

function mongoshStringKeyValue(literal: string): string | undefined {
  if (!literal.includes("\\")) return literal.slice(1, -1);
  try {
    return decodeJavaScriptStringLiteral(literal);
  } catch {
    return undefined;
  }
}

function ensureMongoshObjectKeyIsSafe(key: string | undefined): void {
  if (key === undefined) {
    throw new Error(
      "[RapiDB] Unsafe mongosh query blocked: object key escape sequences cannot be verified.",
    );
  }
  if (MONGOSH_UNSAFE_OBJECT_KEY_RE.test(key)) {
    throw new Error(
      `[RapiDB] Unsafe mongosh query blocked: disallowed object key "${key}".`,
    );
  }
}

function normalizeMongoshQueryText(queryText: string): string {
  const trimmed = queryText.trim();
  if (
    trimmed
      .split(/[\r\n\u2028\u2029]/)
      .every((line) => !line.trim() || line.trim().startsWith("//"))
  ) {
    return "";
  }
  return trimmed.replace(/;+\s*$/, "").trim();
}

const MONGOSH_REGEX_PREFIX_CHARS = new Set([
  "",
  "(",
  ",",
  "=",
  ":",
  "[",
  "!",
  "&",
  "|",
  "?",
  "{",
  ";",
  "~",
  "^",
  "<",
  ">",
  "*",
  "%",
]);
const MONGOSH_LINE_TERMINATOR_RE = /[\n\r\u2028\u2029]/;

function nextMongoshCodeChar(
  queryText: string,
  start: number,
): string | undefined {
  let index = start;
  while (index < queryText.length) {
    if (/\s/.test(queryText[index])) {
      index++;
    } else if (queryText.startsWith("//", index)) {
      while (
        index < queryText.length &&
        !MONGOSH_LINE_TERMINATOR_RE.test(queryText[index])
      ) {
        index++;
      }
    } else if (queryText.startsWith("/*", index)) {
      const end = queryText.indexOf("*/", index + 2);
      if (end < 0) return undefined;
      index = end + 2;
    } else if (
      queryText.startsWith("<!--", index) ||
      queryText.startsWith("-->", index)
    ) {
      return undefined;
    } else {
      return queryText[index];
    }
  }
  return "";
}

function rawMongoshCode(code: string, afterAmbiguousSlash = false): string {
  if (code.includes("\\")) {
    throw new Error(
      afterAmbiguousSlash
        ? "[RapiDB] Unsafe mongosh query blocked: escape sequences cannot be verified after an ambiguous '/'; rewrite the division or remove escapes."
        : "[RapiDB] Unsafe mongosh query blocked: disallowed escape sequence outside a string literal.",
    );
  }
  return code;
}

function maskMongoshLiterals(queryText: string): string {
  if (queryText.startsWith("#!")) return rawMongoshCode(queryText);
  let output = "";
  let previous = "";
  let depth = 0;
  let template: { keep: boolean } | undefined;
  const templates: Array<{ depth: number; keep: boolean }> = [];
  const brackets: boolean[] = [];
  let computedBrackets = 0;
  let index = 0;
  while (index < queryText.length) {
    const char = queryText[index];
    if (template) {
      if (char === "\\") {
        if (template.keep) output += queryText.slice(index, index + 2);
        index += 2;
      } else if (char === "`") {
        output += char;
        previous = char;
        template = undefined;
        index++;
      } else if (char === "$" && queryText[index + 1] === "{") {
        output += "${";
        templates.push({ depth, keep: template.keep });
        depth++;
        previous = "{";
        template = undefined;
        index += 2;
      } else {
        if (template.keep) output += char;
        index++;
      }
      continue;
    }
    if (/\s/.test(char)) {
      output += char;
      index++;
      continue;
    }
    if (
      char === "\\" ||
      queryText.startsWith("<!--", index) ||
      queryText.startsWith("-->", index)
    ) {
      return output + rawMongoshCode(queryText.slice(index));
    }
    if (queryText.startsWith("//", index)) {
      let end = index + 2;
      while (
        end < queryText.length &&
        !MONGOSH_LINE_TERMINATOR_RE.test(queryText[end])
      ) {
        end++;
      }
      output += " ";
      index = end;
      continue;
    }
    if (queryText.startsWith("/*", index)) {
      const end = queryText.indexOf("*/", index + 2);
      if (end < 0) return output + rawMongoshCode(queryText.slice(index));
      output += " ";
      index = end + 2;
      continue;
    }
    if (char === '"' || char === "'") {
      let end = index + 1;
      while (
        end < queryText.length &&
        queryText[end] !== char &&
        !/[\n\r]/.test(queryText[end])
      ) {
        end += queryText[end] === "\\" ? 2 : 1;
      }
      if (end >= queryText.length || queryText[end] !== char) {
        return output + rawMongoshCode(queryText.slice(index));
      }
      end++;
      const following = nextMongoshCodeChar(queryText, end);
      const literal = queryText.slice(index, end);
      if (isMongoshObjectKeyPosition(previous, following, computedBrackets)) {
        ensureMongoshObjectKeyIsSafe(mongoshStringKeyValue(literal));
        output += char + char;
      } else {
        output +=
          computedBrackets > 0 || following === undefined || following === ":"
            ? literal
            : char + char;
      }
      previous = char;
      index = end;
      continue;
    }
    if (char === "`") {
      output += char;
      template = { keep: computedBrackets > 0 };
      index++;
      continue;
    }
    if (char === "/") {
      if (!MONGOSH_REGEX_PREFIX_CHARS.has(previous)) {
        return output + rawMongoshCode(queryText.slice(index), true);
      }
      let end = index + 1;
      let inClass = false;
      while (
        end < queryText.length &&
        !MONGOSH_LINE_TERMINATOR_RE.test(queryText[end]) &&
        (inClass || queryText[end] !== "/")
      ) {
        if (queryText[end] === "\\") end++;
        else if (queryText[end] === "[") inClass = true;
        else if (queryText[end] === "]") inClass = false;
        end++;
      }
      if (end >= queryText.length || queryText[end] !== "/") {
        return output + rawMongoshCode(queryText.slice(index));
      }
      output += computedBrackets > 0 ? queryText.slice(index, end + 1) : "//";
      previous = "/";
      index = end + 1;
      continue;
    }
    if (char === "[") {
      const computed = !MONGOSH_REGEX_PREFIX_CHARS.has(previous);
      brackets.push(computed);
      if (computed) computedBrackets++;
    }
    if (
      (previous === "{" || previous === ",") &&
      MONGOSH_IDENTIFIER_START_RE.test(char)
    ) {
      const identifier =
        MONGOSH_IDENTIFIER_RE.exec(queryText.slice(index))?.[0] ?? char;
      const following = nextMongoshCodeChar(
        queryText,
        index + identifier.length,
      );
      if (isMongoshObjectKeyPosition(previous, following, computedBrackets)) {
        ensureMongoshObjectKeyIsSafe(identifier);
        output += "k";
        previous = "k";
        index += identifier.length;
        continue;
      }
    }
    if (char === "]" && brackets.pop()) computedBrackets--;
    if (char === "{") depth++;
    if (char === "}") {
      depth--;
      const open = templates.at(-1);
      if (open && open.depth === depth) {
        templates.pop();
        output += char;
        template = { keep: open.keep };
        index++;
        continue;
      }
    }
    output += char;
    previous = char;
    index++;
  }
  return output;
}

function ensureMongoshQueryIsSafe(rawQueryText: string): void {
  const queryText = maskMongoshLiterals(rawQueryText);
  const tokenMatch = MONGOSH_UNSAFE_TOKEN_RE.exec(queryText);
  if (tokenMatch) {
    throw new Error(
      `[RapiDB] Unsafe mongosh query blocked: disallowed token "${tokenMatch[2]}".`,
    );
  }

  for (const rule of MONGOSH_UNSAFE_PATTERN_RULES) {
    if (rule.re.test(queryText)) {
      throw new Error(
        `[RapiDB] Unsafe mongosh query blocked: disallowed ${rule.reason}.`,
      );
    }
  }
}

const MONGOSH_SANDBOX_SETUP = `
  const operations = [];
  const nativeRegExp = globalThis.RegExp;
  const safeApply = Reflect.apply;
  const nativeWeakSetAdd = WeakSet.prototype.add;
  const nativeWeakSetHas = WeakSet.prototype.has;
  const { marker, isMarker } = (() => {
    const markers = new WeakSet();
    return {
      marker: (type, args) => {
        const value = { type, args };
        safeApply(nativeWeakSetAdd, markers, [value]);
        return value;
      },
      isMarker: (value) => safeApply(nativeWeakSetHas, markers, [value]),
    };
  })();
  const { trackProxy, isProxy } = (() => {
    const proxies = new WeakSet();
    return {
      trackProxy: (value) => {
        safeApply(nativeWeakSetAdd, proxies, [value]);
        return value;
      },
      isProxy: (value) => safeApply(nativeWeakSetHas, proxies, [value]),
    };
  })();
  const serializeOperations = (() => {
    const entries = Object.entries;
    const stringify = JSON.stringify;
    const create = Object.create;
    const setPrototype = Object.setPrototypeOf;
    const getPrototype = Object.getPrototypeOf;
    const regexPrototype = nativeRegExp.prototype;
    const regexSource = Object.getOwnPropertyDescriptor(regexPrototype, 'source').get;
    const flagNames = ['hasIndices', 'global', 'ignoreCase', 'multiline', 'dotAll', 'unicode', 'unicodeSets', 'sticky'];
    const flagLetters = 'dgimsuvy';
    const flagGetters = flagNames.map(
      (name) => Object.getOwnPropertyDescriptor(regexPrototype, name)?.get,
    );
    const isArray = Array.isArray;
    const isFiniteNumber = Number.isFinite;
    const bigintToString = BigInt.prototype.toString;
    const nativeWeakSetDelete = WeakSet.prototype.delete;
    const safeArray = () => {
      const result = [];
      safeApply(setPrototype, Object, [result, null]);
      return result;
    };
    const node = (kind, value, args) => {
      const result = safeApply(create, Object, [null]);
      result.kind = kind;
      if (value !== undefined) result.value = value;
      if (args !== undefined) result.args = args;
      return result;
    };
    return () => {
      const active = new WeakSet();
      const encodeList = (values) => {
        const result = safeArray();
        for (let i = 0; i < values.length; i++) result[i] = encode(values[i]);
        return result;
      };
      const encode = (value) => {
        if (value === undefined) return node('undefined');
        if (typeof value === 'bigint')
          return node('bigint', safeApply(bigintToString, value, []));
        if (typeof value === 'function' || typeof value === 'symbol')
          throw new Error('Functions and symbols are not supported in mongosh queries.');
        if (typeof value === 'number' && !isFiniteNumber(value))
          throw new Error('Non-finite numbers are not supported in mongosh queries.');
        // JSON.stringify writes -0 as 0; mongosh stores a JS -0 as Double -0.
        if (value === 0 && 1 / value < 0) return node('negativeZero');
        if (value === null || typeof value !== 'object') return value;
        if (isProxy(value))
          throw new Error('MongoDB operation results and db/collection handles cannot be used as values in mongosh queries; run each operation as a separate statement.');
        if (safeApply(nativeWeakSetHas, active, [value]))
          throw new Error('Cyclic mongosh values are not supported.');
        safeApply(nativeWeakSetAdd, active, [value]);
        let regexpSource;
        try {
          regexpSource = safeApply(regexSource, value, []);
        } catch {
          if (safeApply(getPrototype, Object, [value]) === regexPrototype) {
            throw new Error('Proxy-wrapped RegExp values are not supported in mongosh queries.');
          }
          regexpSource = undefined;
        }
        let result;
        if (isMarker(value)) {
          result = node('marker', value.type, encodeList(value.args));
        } else if (regexpSource !== undefined) {
          const args = safeArray();
          args[0] = regexpSource;
          let flags = '';
          for (let i = 0; i < flagGetters.length; i++) {
            if (flagGetters[i] && safeApply(flagGetters[i], value, [])) {
              flags += flagLetters[i];
            }
          }
          args[1] = flags;
          result = node('marker', 'RegExp', args);
        } else if (isArray(value)) {
          result = node('array', encodeList(value));
        } else {
          const pairs = safeApply(entries, Object, [value]);
          const encoded = safeArray();
          for (let i = 0; i < pairs.length; i++) {
            const pair = safeArray();
            pair[0] = pairs[i][0];
            pair[1] = encode(pairs[i][1]);
            encoded[i] = pair;
          }
          result = node('object', encoded);
        }
        safeApply(nativeWeakSetDelete, active, [value]);
        return result;
      };
      return safeApply(stringify, JSON, [encode(operations)]);
    };
  })();
  const db = (() => {
  const InternalProxy = Proxy;
  const requireNamespaceName = (name) => {
    if (typeof name !== 'string' || name.length === 0) {
      throw new Error('MongoDB database/collection name must be a non-empty string.');
    }
    return name;
  };
  const rejectProxyAsValue = () => {
    throw new Error('MongoDB operation results and db/collection handles cannot be used as values in mongosh queries; run each operation as a separate statement.');
  };
  const createChainProxy = (operation) => trackProxy(new InternalProxy({}, {
    ownKeys: rejectProxyAsValue,
    get(_target, method) {
      if (typeof method !== 'string') return undefined;
      return (...args) => {
        operation.chainOps.push({ op: method, args });
        return createChainProxy(operation);
      };
    },
  }));
  // Every recorded operation must return an opaque result, including DB helpers.
  // Returning undefined here would let spreads/assign silently erase a nested
  // operation and turn a destructive filter into an explicit empty document.
  // The AST boundary forbids results in data expressions; proxies are defense
  // in depth, not an attempt to emulate or validate arbitrary JS dataflow.
  const recordOperation = (dbName, collName, op, args) => {
    const operation = { dbName, collName, op, args, chainOps: [] };
    operations.push(operation);
    return createChainProxy(operation);
  };
  const createCollProxy = (dbName, collName) => trackProxy(new InternalProxy({}, {
    ownKeys: rejectProxyAsValue,
    get(_target, method) {
      if (typeof method !== 'string' || method === 'then') return undefined;
      return (...args) => recordOperation(dbName, collName, method, args);
    },
  }));
  const createDbProxy = (dbName) => trackProxy(new InternalProxy({}, {
    ownKeys: rejectProxyAsValue,
    get(_target, prop) {
      if (typeof prop !== 'string') return undefined;
      if (prop === 'getSiblingDB') return (name) => createDbProxy(requireNamespaceName(name));
      if (prop === 'getCollection') return (name) => createCollProxy(dbName, requireNamespaceName(name));
      if (prop === 'runCommand' || prop === 'adminCommand') return (cmd) =>
        recordOperation(prop === 'adminCommand' ? 'admin' : dbName, undefined, 'runCommand', [cmd]);
      if (prop === 'getCollectionNames' || prop === 'createCollection' || prop === 'createView')
        return (...args) => recordOperation(dbName, undefined, prop, args);
      return createCollProxy(dbName, prop);
    },
  }));
  return createDbProxy();
  })();
  globalThis.Proxy = undefined;
  const Date = function mongoDate(...args) { return marker('Date', args); };
  const ISODate = function mongoISODate(...args) { return marker('ISODate', args); };
  const RegExp = function mongoRegExp(...args) { return marker('RegExp', args); };
  const BSONRegExp = function mongoBSONRegExp(...args) { return marker('BSONRegExp', args); };
  const ObjectId = function mongoObjectId(hex) { return marker('ObjectId', [hex]); };
  const BinData = function mongoBinData(...args) { return marker('BinData', args); };
  const DBRef = function mongoDBRef(collection, oid, database) { return marker('DBRef', [collection, oid, database]); };
  const BSONSymbol = function mongoBSONSymbol(value) { return marker('BSONSymbol', [value]); };
  const NumberLong = function mongoNumberLong(...args) { return marker('NumberLong', args); };
  const NumberInt = function mongoNumberInt(...args) { return marker('NumberInt', args); };
  const NumberDecimal = function mongoNumberDecimal(...args) { return marker('NumberDecimal', args); };
  const Timestamp = function mongoTimestamp(...args) { return marker('Timestamp', args); };
  const Code = function mongoCode(source, scope) { return marker('Code', [source, scope]); };
  const MinKey = function mongoMinKey() { return marker('MinKey', []); };
  const MaxKey = function mongoMaxKey() { return marker('MaxKey', []); };
  const Double = function mongoDouble(...args) { return marker('Double', args.length === 1 && args[0] === 0 && 1 / args[0] < 0 ? ['-0'] : args); };
`;

function reviveMongoshInteger(
  kind: "NumberInt" | "NumberLong",
  args: unknown[],
): Int32 | Long {
  const value = args[0];
  if (
    args.length !== 1 ||
    !["string", "number", "bigint"].includes(typeof value)
  ) {
    throw new Error(`${kind} requires one integer argument.`);
  }
  if (typeof value === "number" && !Number.isSafeInteger(value)) {
    throw new Error(
      `${kind} requires a safe integer number; use a string or bigint for exact large integers.`,
    );
  }
  const text = String(value).trim();
  if (!/^[+-]?\d+$/.test(text)) {
    throw new Error(`${kind} requires an integer without fractional digits.`);
  }
  const integer = BigInt(text);
  const int32 = kind === "NumberInt";
  const min = int32 ? -2147483648n : -9223372036854775808n;
  const max = int32 ? 2147483647n : 9223372036854775807n;
  if (integer < min || integer > max) {
    throw new Error(`${kind} integer is out of range (${min} to ${max}).`);
  }
  return int32
    ? new Int32(Number(integer))
    : Long.fromString(integer.toString());
}

const mongoshExecutionTimeValues = new WeakSet<object>();

function executionTimeValue<T extends object>(value: T, generated: boolean): T {
  if (generated) mongoshExecutionTimeValues.add(value);
  return value;
}

export function mongoshExecutionTimeKind(
  value: unknown,
): "date" | "objectId" | undefined {
  if (
    value === null ||
    typeof value !== "object" ||
    !mongoshExecutionTimeValues.has(value)
  ) {
    return undefined;
  }
  return value instanceof ObjectId ? "objectId" : "date";
}

function reviveMongoshDate(args: unknown[]): Date {
  return executionTimeValue(
    reviveMongoshFixedDate(args),
    args.length === 0 ||
      (args[0] instanceof Date && mongoshExecutionTimeValues.has(args[0])),
  );
}

function reviveMongoshFixedDate(args: unknown[]): Date {
  if (
    args.length > 7 ||
    args.some(
      (value) =>
        !(
          args.length === 1 &&
          (typeof value === "string" || value instanceof Date)
        ) && !(typeof value === "number" && Number.isSafeInteger(value)),
    )
  ) {
    throw new Error(
      "Date requires no arguments, one date string or Date, or one to seven safe integer arguments.",
    );
  }
  const date = Reflect.construct(Date, args) as Date;
  if (!Number.isFinite(date.getTime())) {
    throw new Error("Date requires a valid date within the supported range.");
  }
  return date;
}

function reviveMongoshISODate(args: unknown[]): Date {
  if (args.length === 0) return reviveMongoshDate(args);
  const [input] = args;
  if (args.length === 1 && input instanceof Date) {
    return reviveMongoshDate(args);
  }
  if (args.length !== 1 || typeof input !== "string") {
    throw new Error(
      "ISODate requires no arguments or one ISO-8601 date string argument.",
    );
  }
  const match = MONGOSH_ISODATE_RE.exec(input);
  if (match) {
    const [, year, month, day, hour, minute, second, fraction, zone] = match;
    const fields = [month, day, hour, minute, second].map((part) =>
      Number(part ?? 0),
    );
    const yearNumber = Number(year);
    const leapYear =
      (yearNumber % 4 === 0 && yearNumber % 100 !== 0) ||
      yearNumber % 400 === 0;
    const daysInMonth =
      fields[0] === 2
        ? leapYear
          ? 29
          : 28
        : [4, 6, 9, 11].includes(fields[0])
          ? 30
          : 31;
    const offset =
      !zone || zone === "Z"
        ? "Z"
        : `${zone.slice(0, 3)}:${zone.slice(3).replace(":", "") || "00"}`;
    const date = new Date(
      `${year}-${month}-${day}T${hour ?? "00"}:${minute ?? "00"}:${second ?? "00"}.${`${fraction ?? ""}000`.slice(0, 3)}${offset}`,
    );
    if (
      fields[0] >= 1 &&
      fields[0] <= 12 &&
      fields[1] >= 1 &&
      fields[1] <= daysInMonth &&
      fields[2] <= 23 &&
      fields[3] <= 59 &&
      fields[4] <= 59 &&
      Number(zone?.slice(1, 3) ?? 0) <= 23 &&
      Number(zone?.slice(3).replace(":", "") || 0) <= 59 &&
      date.getTime() >= MONGOSH_ISODATE_MIN_MS &&
      date.getTime() <= MONGOSH_ISODATE_MAX_MS
    ) {
      return date;
    }
  }
  throw new Error(
    `ISODate requires a valid ISO-8601 date string from 0000-01-01 to 9999-12-31; ${JSON.stringify(input)} is not a valid ISODate.`,
  );
}

function reviveMongoshRegExp(args: unknown[]): BSONRegExp {
  if (args.length > 2) {
    throw new Error(
      "MongoDB RegExp accepts a pattern and optional flags only.",
    );
  }
  const original = args[0] instanceof BSONRegExp ? args[0] : undefined;
  const regex = new RegExp(
    original?.pattern ?? (args[0] === undefined ? "" : String(args[0])),
    args[1] === undefined ? original?.options : String(args[1]),
  );
  if (/[^imsu]/.test(regex.flags)) {
    throw new Error(
      "MongoDB regex flags must be limited to i, m, s, and u. JavaScript-only flags d, g, v, and y are not supported.",
    );
  }
  if (regex.source.includes("\u0000")) {
    throw new Error("MongoDB regex patterns cannot contain null bytes.");
  }
  return new BSONRegExp(regex.source, regex.flags);
}

function reviveMongoshValue(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  const record = value as { kind: string; value?: unknown; args?: unknown[] };
  if (record.kind === "array") {
    return (record.value as unknown[]).map(reviveMongoshValue);
  }
  if (record.kind === "object") {
    return Object.fromEntries(
      (record.value as [string, unknown][]).map(([key, entry]) => [
        key,
        reviveMongoshValue(entry),
      ]),
    );
  }
  if (record.kind === "undefined") return undefined;
  if (record.kind === "negativeZero") return -0;
  if (record.kind === "bigint") {
    const integer = BigInt(record.value as string);
    if (integer < -9223372036854775808n || integer > 9223372036854775807n) {
      throw new Error(
        'MongoDB bigint is outside the signed BSON int64 range. Use NumberDecimal("...") or a string for larger exact values.',
      );
    }
    return integer;
  }
  if (record.kind === "marker") {
    const args = (record.args ?? []).map(reviveMongoshValue);
    switch (record.value) {
      case "Date":
        return reviveMongoshDate(args);
      case "ISODate":
        return reviveMongoshISODate(args);
      case "RegExp":
        return reviveMongoshRegExp(args);
      case "BSONRegExp": {
        if (
          args.length < 1 ||
          args.length > 2 ||
          typeof args[0] !== "string" ||
          (args[1] !== undefined && typeof args[1] !== "string")
        ) {
          throw new Error(
            "BSONRegExp requires a string pattern and optional string options.",
          );
        }
        return new BSONRegExp(args[0], args[1]);
      }
      case "ObjectId":
        return executionTimeValue(
          args[0] === undefined
            ? new ObjectId()
            : new ObjectId(String(args[0])),
          args[0] === undefined ||
            (args[0] instanceof ObjectId &&
              mongoshExecutionTimeValues.has(args[0])),
        );
      case "BinData":
        if (args.length !== 2) throw new Error(MONGO_BINDATA_ARGUMENTS_ERROR);
        return createMongoBinData(args[0], args[1]);
      case "DBRef":
        return new DBRef(
          String(args[0]),
          args[1] as ObjectId,
          args[2] ? String(args[2]) : undefined,
        );
      case "BSONSymbol":
        return new BSONSymbol(String(args[0]));
      case "NumberLong":
      case "NumberInt":
        return reviveMongoshInteger(record.value, args);
      case "NumberDecimal":
        if (args.length !== 1 || typeof args[0] !== "string") {
          throw new Error(
            'NumberDecimal requires one string argument, for example NumberDecimal("0.123456789012345678901").',
          );
        }
        return Decimal128.fromString(args[0]);
      case "Timestamp": {
        const spec = args[0];
        const objectForm = isPlainRecord(spec);
        const t = objectForm ? (spec as { t?: unknown }).t : spec;
        const i = objectForm
          ? (spec as { i?: unknown }).i
          : args.length === 1
            ? 0
            : args[1];
        const uint32 = (part: unknown): part is number =>
          typeof part === "number" &&
          Number.isInteger(part) &&
          part >= 0 &&
          part <= 0xffffffff;
        if (
          (objectForm
            ? args.length !== 1
            : args.length < 1 || args.length > 2) ||
          !uint32(t) ||
          !uint32(i)
        ) {
          throw new Error(
            "Timestamp requires unsigned 32-bit integer arguments: Timestamp(t, i) or Timestamp({t, i}).",
          );
        }
        return new Timestamp({ t, i });
      }
      case "Code":
        if (args[1] == null) return new Code(String(args[0]));
        if (
          typeof args[1] !== "object" ||
          Object.getPrototypeOf(args[1]) !== Object.prototype
        ) {
          throw new Error(MONGO_CODE_SCOPE_ERROR);
        }
        return new Code(String(args[0]), args[1] as Record<string, unknown>);
      case "MinKey":
        return new MinKey();
      case "MaxKey":
        return new MaxKey();
      case "Double":
        if (
          args.length !== 1 ||
          !(
            (typeof args[0] === "number" && Number.isFinite(args[0])) ||
            MONGO_SPECIAL_DOUBLE_LITERALS.has(args[0] as string)
          )
        ) {
          throw new Error(
            'Double requires one finite number argument or one of "NaN", "Infinity", "-Infinity" or "-0".',
          );
        }
        return new Double(Number(args[0]));
      default:
        throw new Error("Unsupported BSON literal in mongosh query.");
    }
  }
  throw new Error("Invalid mongosh value.");
}

function parseMongoshOperations(queryText: string): MongoshOperation[] {
  let operations: MongoshOperation[];
  try {
    ensureMongoshQueryIsSafe(queryText);
    assertMongoshSupportedSyntax(queryText);
    const context = vm.createContext(Object.create(null), {
      codeGeneration: { strings: false, wasm: false },
      microtaskMode: "afterEvaluate",
    });
    vm.runInContext(MONGOSH_SANDBOX_SETUP, context, {
      timeout: MONGOSH_VM_TIMEOUT_MS,
    });
    vm.runInContext(queryText, context, { timeout: MONGOSH_VM_TIMEOUT_MS });
    const serialized = vm.runInContext("serializeOperations()", context, {
      timeout: MONGOSH_VM_TIMEOUT_MS,
    }) as string;
    operations = reviveMongoshValue(
      JSON.parse(serialized),
    ) as MongoshOperation[];
    if (
      !Array.isArray(operations) ||
      operations.some(
        (operation) =>
          !operation ||
          typeof operation !== "object" ||
          typeof operation.op !== "string" ||
          !Array.isArray(operation.args) ||
          !Array.isArray(operation.chainOps),
      )
    ) {
      throw new Error("Invalid mongosh operation.");
    }
  } catch (error: unknown) {
    const message = errorMessage(error);
    if (message.includes(".then") || message.includes(".catch")) {
      throw new Error(
        `[RapiDB] Promise chaining is not allowed in mongosh queries. Use basic operations only.\n\nExamples:\n  db.users.find({})\n  db.users.find({ name: "Alice" }).limit(10)\n  db.users.insertOne({ name: "Alice" })\n  db.users.updateMany({ status: "active" }, { $set: { updated: true } })\n  db.users.deleteMany({ _id: ObjectId("507f1f77bcf86cd799439011") })\n  db.runCommand({ ping: 1 })\n  db.getSiblingDB("mydb").users.find({})`,
      );
    }
    throw new Error(
      `mongosh error: ${message}\n\nExamples:\n  db.users.find({})\n  db.users.find({ name: "Alice" }).limit(10)\n  db.users.insertOne({ name: "Alice" })\n  db.users.updateMany({ status: "active" }, { $set: { updated: true } })\n  db.users.deleteMany({ _id: ObjectId("507f1f77bcf86cd799439011") })\n  db.runCommand({ ping: 1 })\n  db.getSiblingDB("mydb").users.find({})`,
    );
  }

  if (operations.length === 0) {
    throw new Error(
      'No operation found in mongosh expression.\n\nExamples:\n  db.users.find({})\n  db.users.insertOne({ name: "Alice" })\n  db.runCommand({ ping: 1 })',
    );
  }

  return operations;
}

export function parseMongoQueryOperations(
  queryText: string,
): MongoshOperation[] {
  const operations = parseMongoshOperations(
    normalizeMongoshQueryText(queryText),
  );
  for (const operation of operations) validateMongoshOperation(operation);
  return operations;
}

const MONGOSH_SUPPORTED_OPERATIONS = new Set([
  "find",
  "findOne",
  "countDocuments",
  "insertOne",
  "insertMany",
  "updateOne",
  "updateMany",
  "deleteOne",
  "deleteMany",
  "aggregate",
  "runCommand",
  "getCollectionNames",
  "createCollection",
  "createView",
  "createIndex",
  "drop",
]);

function findMongoshUndefined(
  value: unknown,
  path: string,
): string | undefined {
  if (value === undefined) return path;
  if (Array.isArray(value)) {
    for (const [index, entry] of value.entries()) {
      const found = findMongoshUndefined(entry, `${path}[${index}]`);
      if (found !== undefined) return found;
    }
    return undefined;
  }
  if (value instanceof Code) {
    return value.scope == null
      ? undefined
      : findMongoshUndefined(value.scope, `${path}.scope`);
  }
  if (value instanceof DBRef) {
    return (
      findMongoshUndefined(value.oid, `${path}.$id`) ??
      findMongoshUndefined(value.fields, path)
    );
  }
  if (isPlainRecord(value)) {
    for (const [key, entry] of Object.entries(value)) {
      const found = findMongoshUndefined(entry, `${path}.${key}`);
      if (found !== undefined) return found;
    }
  }
  return undefined;
}

function assertNoMongoshUndefined({
  op,
  args,
  chainOps,
}: MongoshOperation): void {
  const inside = (values: readonly unknown[], name: string) =>
    values
      .map((value, index) =>
        value === undefined
          ? undefined
          : findMongoshUndefined(value, `${name} argument ${index + 1}`),
      )
      .find((path) => path !== undefined);
  const found =
    inside(args, op) ??
    chainOps
      .map((chain) => inside(chain.args, `${chain.op}()`))
      .find((path) => path !== undefined);
  if (found === undefined) return;
  throw markRequestRefusal(
    new Error(
      `MongoDB ${op} has the value undefined at ${found}. Depending on the connection's ignoreUndefined option MongoDB's driver sends it as null or leaves the field out, which can widen a filter to every document. Write null to match or store null, or {$exists: false} for a field that is missing. No operations were submitted.`,
    ),
  );
}

function validateMongoshOperation(operation: MongoshOperation): void {
  const { op, args, chainOps } = operation;
  if (!MONGOSH_SUPPORTED_OPERATIONS.has(op)) {
    throw new Error(
      `Unsupported mongosh operation: "${op}". No operations were submitted.`,
    );
  }
  assertNoMongoshUndefined(operation);
  const argumentCount = MONGODB_MUTATION_ARGUMENT_COUNTS.get(op);
  if (argumentCount !== undefined && args.length > argumentCount) {
    throw new Error(
      `[RapiDB] MongoDB ${op} options are not supported by this helper. Use db.runCommand with explicit command options instead. No operations were submitted.`,
    );
  }
  const optionKeys = MONGO_READ_HELPER_OPTION_KEYS.get(op);
  if (optionKeys) {
    const optionIndex = mongoReadHelperOptionIndex(op);
    const options = args[optionIndex] as Record<string, unknown> | undefined;
    if (
      args.length > optionIndex + 1 ||
      (options !== undefined &&
        (options === null ||
          typeof options !== "object" ||
          Object.getPrototypeOf(options) !== Object.prototype ||
          Object.keys(options).some((key) => !optionKeys.has(key)) ||
          (options.maxTimeMS !== undefined &&
            !(
              Number.isSafeInteger(options.maxTimeMS) &&
              (options.maxTimeMS as number) >= 0
            )) ||
          (options.allowDiskUse !== undefined &&
            typeof options.allowDiskUse !== "boolean")))
    ) {
      throw new Error(
        `[RapiDB] MongoDB ${op} supports only these options in this helper: ${[...optionKeys].join(", ")}. Use db.runCommand with explicit command options instead. No operations were submitted.`,
      );
    }
  }
  if (chainOps.length > 0 && !["find", "findOne", "aggregate"].includes(op)) {
    throw new Error(
      `[RapiDB] MongoDB ${op} does not support cursor modifiers. No operations were submitted.`,
    );
  }
  for (const chain of chainOps) {
    if (
      !["limit", "skip", "toArray", "pretty"].includes(chain.op) &&
      !(chain.op === "sort" && (op === "find" || op === "findOne"))
    ) {
      throw new Error(
        `MongoDB ${op} cursor modifier "${chain.op}" is not supported. No operations were submitted.`,
      );
    }
    if (
      (chain.op === "toArray" || chain.op === "pretty") &&
      chain.args.length
    ) {
      throw new Error(`MongoDB ${chain.op}() does not accept arguments.`);
    }
    if (
      chain.op === "skip" &&
      (chain.args.length !== 1 ||
        !Number.isSafeInteger(chain.args[0]) ||
        (chain.args[0] as number) < 0)
    ) {
      throw new Error("MongoDB skip() requires a non-negative safe integer.");
    }
    if (chain.op === "sort" && chain.args.length !== 1) {
      throw new Error("MongoDB find().sort() expects one object argument.");
    }
  }
  if (op === "createView") {
    if (!Array.isArray(args[2])) {
      throw new Error(
        "MongoDB createView requires an explicit pipeline array; use [] explicitly for an unfiltered view.",
      );
    }
    if (
      args.length < 3 ||
      args.length > 4 ||
      args
        .slice(0, 2)
        .some((name) => typeof name !== "string" || name.length === 0)
    ) {
      throw new Error(
        "MongoDB createView requires non-empty view and source collection names, a pipeline, and optional options.",
      );
    }
    const viewOptions = args[3];
    if (
      viewOptions !== undefined &&
      (viewOptions === null ||
        typeof viewOptions !== "object" ||
        Object.getPrototypeOf(viewOptions) !== Object.prototype ||
        Object.hasOwn(viewOptions, "viewOn") ||
        Object.hasOwn(viewOptions, "pipeline"))
    ) {
      throw new Error(
        "MongoDB createView options must be a document and cannot override viewOn or pipeline.",
      );
    }
  }
  if (op === "createCollection") {
    const [name, collectionOptions] = args;
    if (
      args.length > 2 ||
      typeof name !== "string" ||
      name.length === 0 ||
      (collectionOptions !== undefined && !isPlainRecord(collectionOptions))
    ) {
      throw new Error(
        "MongoDB createCollection requires a non-empty collection name and an optional options document. No operations were submitted.",
      );
    }
  }
  if (op === "createCollection" || op === "createView") {
    assertMongoCreateOptions(
      op,
      (op === "createView" ? args[3] : args[1]) as
        | Record<string, unknown>
        | undefined,
    );
  }
  if (op === "createIndex") {
    assertMongoCreateIndexArguments(args);
  }
  if (op === "runCommand" && isPlainRecord(args[0])) {
    assertNoMongoDriverCommandFields(args[0], "the command");
  }
  if (["deleteOne", "deleteMany", "updateOne", "updateMany"].includes(op)) {
    const filter = args[0];
    if (
      filter === null ||
      typeof filter !== "object" ||
      Object.getPrototypeOf(filter) !== Object.prototype
    ) {
      throw new Error(
        `[RapiDB] MongoDB ${op} filter must be an explicit document. Use {} explicitly to target all documents.`,
      );
    }
  }

  const limitOp = chainOps.filter((chain) => chain.op === "limit").at(-1);
  const requestedLimit = limitOp?.args[0];
  if (
    limitOp &&
    (limitOp.args.length !== 1 ||
      typeof requestedLimit !== "number" ||
      !Number.isSafeInteger(requestedLimit) ||
      requestedLimit < 0)
  ) {
    throw new Error(
      "[RapiDB] MongoDB limit() requires a non-negative safe integer. Negative and fractional limits are not supported.",
    );
  }
  if (op === "aggregate") {
    if (
      buildAggregateChainStages(chainOps).some(
        (stage) =>
          "$limit" in stage &&
          !(Number.isSafeInteger(stage.$limit) && (stage.$limit as number) > 0),
      )
    ) {
      throw new Error(
        "[RapiDB] MongoDB aggregate().limit() requires a positive safe integer.",
      );
    }
    if (!Array.isArray(args[0])) {
      throw new Error(
        "MongoDB aggregate expects a pipeline array as the first argument.",
      );
    }
    if (
      pipelineEndsWithWriteStage(args[0]) &&
      chainOps.some((chain) => chain.op === "limit" || chain.op === "skip")
    ) {
      throw new Error(
        "[RapiDB] MongoDB aggregate() with a final $out or $merge stage cannot use limit() or skip(). Add $limit or $skip stages before the final stage instead.",
      );
    }
  }
  if (op === "find" || op === "findOne") {
    const projection = args[1];
    if (
      projection !== undefined &&
      projection !== null &&
      (typeof projection !== "object" || Array.isArray(projection))
    ) {
      throw new Error("MongoDB find projection must be an object.");
    }
    for (const chain of chainOps) {
      if (chain.op === "sort") {
        const sort = chain.args[0];
        if (sort === null || typeof sort !== "object" || Array.isArray(sort)) {
          throw new Error("MongoDB find().sort() expects an object.");
        }
      }
    }
  }
  if ((op === "drop" || op === "getCollectionNames") && args.length > 0) {
    throw new Error(
      op === "drop"
        ? "Collection drop() does not accept arguments."
        : "db.getCollectionNames() does not accept arguments.",
    );
  }
}

function assertNoMongoDriverCommandFields(
  command: Record<string, unknown>,
  where: string,
): void {
  const field = MONGO_DRIVER_COMMAND_FIELDS.find((name) =>
    Object.hasOwn(command, name),
  );
  if (field === undefined) return;
  throw new Error(
    `MongoDB's driver sets ${field} itself on every command it sends, so ${field} in ${where} would be replaced or sent beside the driver's own session, and the review could not show what runs. Nothing was sent: remove ${field}${field === "$db" ? ', and pick the database with db.getSiblingDB("name")' : ""}.`,
  );
}

function assertMongoCreateOptions(
  op: string,
  options: Record<string, unknown> | undefined,
): void {
  if (options === undefined) return;
  if (Object.hasOwn(options, "create")) {
    throw new Error(
      `MongoDB ${op} cannot take an option named "create": it would be sent as the collection name, in place of the name given first. Nothing was sent: give the collection name only as the first argument.`,
    );
  }
  if (Object.hasOwn(options, "encryptedFields")) {
    throw new Error(
      `MongoDB ${op} with encryptedFields (Queryable Encryption) is not supported: mongosh and MongoDB's driver also create the collections enxcol_.<name>.esc and enxcol_.<name>.ecoc and a __safeContent__ index, which the review would not show. Nothing was sent: run each as its own command, db.runCommand({create: …}) for each collection and db.runCommand({createIndexes: …}) for the index.`,
    );
  }
  assertNoMongoDriverCommandFields(options, `the ${op} options`);
}

function assertMongoCreateIndexArguments(args: readonly unknown[]): void {
  const [key, options] = args;
  if (
    args.length > 2 ||
    !isPlainRecord(key) ||
    (options !== undefined && !isPlainRecord(options))
  ) {
    throw new Error(
      "MongoDB createIndex requires an index key document and an optional options document. No operations were submitted.",
    );
  }
  if (options === undefined) return;
  const unsent = Object.keys(options).find(
    (option) => !MONGO_CREATE_INDEX_OPTIONS.has(option),
  );
  const reason =
    unsent !== undefined
      ? `MongoDB's driver would leave out (or rename) the option ${JSON.stringify(unsent)}`
      : options.name === null
        ? "MongoDB's driver would replace a name of null with a generated one"
        : options.commitQuorum === null
          ? "MongoDB's driver would leave out a commitQuorum of null, and the server would use its default"
          : undefined;
  if (reason === undefined) return;
  throw new Error(
    `MongoDB createIndex sends only these options as written: ${[...MONGO_CREATE_INDEX_OPTIONS].join(", ")}; ${reason}, so the review could not show what runs. Nothing was sent: use db.runCommand({createIndexes: "<collection>", indexes: [{key: …, name: …, …}]}) for other options.`,
  );
}

function mongoReadHelperOptionIndex(op: string): number {
  return op === "find" || op === "findOne" ? 2 : 1;
}

function buildAggregateChainStages(
  chainOps: readonly MongoshChainOperation[],
): Array<{ $limit: unknown } | { $skip: unknown }> {
  const stages: Array<{ $limit: unknown } | { $skip: unknown }> = [];
  for (const chain of chainOps) {
    if (chain.op === "skip" && chain.args[0] !== 0) {
      stages.push({ $skip: chain.args[0] });
    } else if (chain.op === "limit") {
      stages.push({ $limit: chain.args[0] });
    }
  }
  return stages;
}

function pipelineEndsWithWriteStage(pipeline: unknown[]): boolean {
  const stage = pipeline.at(-1);
  return (
    stage !== null &&
    typeof stage === "object" &&
    !Array.isArray(stage) &&
    (Object.hasOwn(stage, "$out") || Object.hasOwn(stage, "$merge"))
  );
}

function pipelineContainsWriteStage(pipeline: unknown[]): boolean {
  return pipeline.some((stage) => {
    if (stage === null || typeof stage !== "object" || Array.isArray(stage)) {
      return true;
    }
    const entries = Object.entries(stage as Record<string, unknown>);
    if (entries.some(([key]) => key === "$out" || key === "$merge")) {
      return true;
    }
    return entries.some(([key, options]) => {
      if (key === "$facet" && options && typeof options === "object") {
        return Object.values(options).some(
          (nested) =>
            !Array.isArray(nested) || pipelineContainsWriteStage(nested),
        );
      }
      if (
        (key === "$lookup" || key === "$unionWith") &&
        options &&
        typeof options === "object" &&
        Object.hasOwn(options, "pipeline")
      ) {
        const nested = (options as { pipeline?: unknown }).pipeline;
        return !Array.isArray(nested) || pipelineContainsWriteStage(nested);
      }
      return false;
    });
  });
}

const MONGODB_READ_ONLY_CHAIN_OPS = new Set([
  "limit",
  "skip",
  "sort",
  "toArray",
  "batchSize",
  "maxTimeMS",
  "hint",
  "collation",
  "explain",
  "pretty",
  "comment",
  "count",
  "size",
  "max",
  "min",
  "readConcern",
  "readPref",
  "noCursorTimeout",
  "close",
]);

const MONGO_PARSE_REFUSAL_CODES = new Set([
  9, 13, 26, 27, 40, 59, 72, 73, 115, 166, 168,
]);
/** The server refused the request before it ran any part of it. */
function isMongoParseRefusal(error: MongoServerError): boolean {
  return (
    MONGO_PARSE_REFUSAL_CODES.has(mongoErrorCode(error) ?? -1) ||
    /^(?:BSON field '|Enumeration value '|Unrecognized pipeline stage name: ')/.test(
      error.message,
    )
  );
}
const MONGO_MULTI_DOCUMENT_OPERATIONS = new Set([
  "adminCommand",
  "aggregate",
  "bulkWrite",
  "runCommand",
  "deleteMany",
  "insertMany",
  "updateMany",
]);
const MONGO_REFUSED_BEFORE_RUNNING_CODES = new Set([
  2, 9, 13, 14, 26, 27, 40, 59, 72, 73, 85, 86, 115, 166, 168, 197,
]);
const MONGO_SINGLE_TARGET_OPERATIONS = new Set([
  "insertOne",
  "updateOne",
  "deleteOne",
  "createIndex",
  "createCollection",
  "createView",
  "drop",
]);
const MONGO_SINGLE_DOCUMENT_COMMANDS = new Set([
  "findAndModify",
  "findandmodify",
]);

function isMongoSingleTargetOperation(operation: MongoshOperation): boolean {
  if (MONGO_SINGLE_TARGET_OPERATIONS.has(operation.op)) return true;
  const command = operation.args[0];
  return (
    operation.op === "runCommand" &&
    command !== null &&
    typeof command === "object" &&
    MONGO_SINGLE_DOCUMENT_COMMANDS.has(Object.keys(command)[0] ?? "")
  );
}

function isMongoOutOnlyAggregate(operation: MongoshOperation): boolean {
  const command = operation.args[0];
  const pipeline =
    operation.op === "aggregate"
      ? command
      : operation.op === "runCommand" &&
          command !== null &&
          typeof command === "object" &&
          Object.keys(command)[0] === "aggregate"
        ? (command as { pipeline?: unknown }).pipeline
        : undefined;
  if (!Array.isArray(pipeline) || pipeline.length === 0) return false;
  const last = pipeline.at(-1);
  return (
    last !== null &&
    typeof last === "object" &&
    !Array.isArray(last) &&
    Object.keys(last).length === 1 &&
    Object.hasOwn(last, "$out") &&
    !pipelineContainsWriteStage(pipeline.slice(0, -1))
  );
}

function markMongoNoEffect(error: unknown, operation: MongoshOperation): void {
  if (!isServerReportedQueryError(error)) return;
  if (hasNoWritesLabel(error)) {
    markQueryNoEffect(error, "MongoDB reports that it wrote nothing.");
  } else if (
    isMongoSingleTargetOperation(operation) ||
    isReadOnlyMongoOperation(operation)
  ) {
    markQueryNoEffect(
      error,
      "MongoDB rejected the operation, which changes a single document, index or collection as a whole.",
    );
  } else if (
    error instanceof MongoServerError &&
    (MONGO_MULTI_DOCUMENT_OPERATIONS.has(operation.op)
      ? isMongoParseRefusal(error)
      : MONGO_REFUSED_BEFORE_RUNNING_CODES.has(mongoErrorCode(error) ?? -1))
  ) {
    markQueryNoEffect(
      error,
      "MongoDB refused the request before running it (it could not parse it, or a name or option in it is not valid or not there).",
    );
  } else if (
    error instanceof MongoServerError &&
    !(error instanceof MongoWriteConcernError) &&
    findServerReportedQueryError(error) === error &&
    isMongoOutOnlyAggregate(operation)
  ) {
    markQueryNoEffect(
      error,
      "MongoDB writes $out to a temporary collection and replaces the target only when the aggregate completes, so the target is as it was.",
    );
  }
}

function mongoUnknownAfterServerError(
  error: unknown,
  operation: MongoshOperation,
  startedAt: number,
  summary = `MongoDB stopped ${operation.op} at an error. What it wrote before the error, if anything, stays; the server's error does not say whether it wrote anything.`,
): QueryResult {
  const reported = findServerReportedQueryError(error);
  const code =
    reported instanceof MongoServerError ? mongoErrorCode(reported) : undefined;
  return withReportedQueryError(
    {
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: Date.now() - startedAt,
      affectedRowsUnknown: true,
      error: `The server reported an error (code ${code ?? "unknown"}): ${errorMessage(reported ?? error)}`,
      serverReportedError: true,
      writeReport: {
        status: "unknown",
        summary,
      },
    },
    error,
  );
}

function isReadOnlyMongoOperation(operation: MongoshOperation): boolean {
  if (
    operation.chainOps.some(
      (chain) => !MONGODB_READ_ONLY_CHAIN_OPS.has(chain.op),
    )
  ) {
    return false;
  }
  switch (operation.op) {
    case "find":
    case "findOne":
    case "countDocuments":
    case "getCollectionNames":
      return true;
    case "aggregate":
      return (
        Array.isArray(operation.args[0]) &&
        !pipelineContainsWriteStage(operation.args[0])
      );
    case "runCommand":
      return isReadOnlyMongoCommand(operation.args[0]);
    default:
      return false;
  }
}

const MONGO_READ_ONLY_COMMANDS = new Set([
  "ping",
  "buildInfo",
  "buildinfo",
  "find",
  "aggregate",
  "count",
  "distinct",
  "listCollections",
  "listIndexes",
  "collStats",
  "dbStats",
]);
const MONGO_CURSOR_COMMANDS = new Set([
  "find",
  "aggregate",
  "listCollections",
  "listIndexes",
]);

function mongoExplainRequested(value: unknown): boolean {
  if (value === undefined || value === null || typeof value === "boolean")
    return value === true;
  if (typeof value === "number") return value !== 0;
  if (value instanceof Int32 || value instanceof Double)
    return value.valueOf() !== 0;
  if (value instanceof Long) return !value.isZero();
  return true;
}

function opensMongoCursor(command: Document): boolean {
  const name = Object.keys(command)[0];
  return (
    name !== undefined &&
    MONGO_CURSOR_COMMANDS.has(name) &&
    !mongoExplainRequested(command.explain)
  );
}

const MONGO_CURSOR_CLEANUP_TIMEOUT_MS = 1_000;

interface MongoCursorInternals {
  cursorInit(): Promise<void>;
  documents: { toObject(options: Document): Document } | null;
  cursorOptions: { signal?: AbortSignal };
}

const MONGO_TRANSACTION_COMMAND_FIELDS = [
  "lsid",
  "txnNumber",
  "startTransaction",
  "autocommit",
];

function isReadOnlyMongoCommand(command: unknown): boolean {
  if (
    command === null ||
    typeof command !== "object" ||
    Array.isArray(command)
  ) {
    return false;
  }
  const name = Object.keys(command)[0];
  if (name === undefined || !MONGO_READ_ONLY_COMMANDS.has(name)) return false;
  if (
    MONGO_TRANSACTION_COMMAND_FIELDS.some((field) =>
      Object.hasOwn(command, field),
    )
  ) {
    return false;
  }
  if (name === "aggregate") {
    const pipeline = (command as { pipeline?: unknown }).pipeline;
    return Array.isArray(pipeline) && !pipelineContainsWriteStage(pipeline);
  }
  return true;
}

function decideMongoReadOnlyQuery(queryText: string) {
  const normalizedQuery = normalizeMongoshQueryText(queryText);
  if (!normalizedQuery) {
    return denyReadOnlyQuery(MONGODB_READ_ONLY_QUERY_REASON);
  }

  try {
    const operations = parseMongoshOperations(normalizedQuery);
    return operations.every(isReadOnlyMongoOperation)
      ? allowReadOnlyQuery()
      : denyReadOnlyQuery(MONGODB_READ_ONLY_QUERY_REASON);
  } catch (error: unknown) {
    return denyReadOnlyQuery(errorMessage(error));
  }
}

function isMongoIntegerType(nativeType: string): boolean {
  return ["int", "int32", "long", "int64"].includes(nativeType);
}

function coerceMongoIntegerValue(
  value: string,
  column: ColumnTypeMeta,
  strict: boolean,
): unknown {
  if (!/^[+-]?\d+$/.test(value)) return value;
  const integer = BigInt(value);
  const int32 = column.nativeType === "int" || column.nativeType === "int32";
  const min = int32 ? -2147483648n : -9223372036854775808n;
  const max = int32 ? 2147483647n : 9223372036854775807n;
  if (integer < min || integer > max) {
    if (!strict) return value;
    throw new Error(
      `MongoDB ${column.nativeType} value is out of range (${min} to ${max}).`,
    );
  }
  return int32
    ? new Int32(Number(integer))
    : Long.fromString(integer.toString());
}

function coerceMongoNumericInput(
  value: string,
  column: ColumnTypeMeta,
): unknown {
  if (!MONGO_NUMERIC_LITERAL_RE.test(value)) {
    return value;
  }

  if (isMongoIntegerType(column.nativeType)) {
    if (!/^[+-]?\d+$/.test(value)) {
      return Decimal128.fromString(value);
    }
    try {
      return coerceMongoIntegerValue(value, column, true);
    } catch {
      return Decimal128.fromString(value);
    }
  }

  if (column.nativeType === "double" || column.nativeType === "number") {
    const numeric = Number(value);
    if (
      Number.isFinite(numeric) &&
      compareNumericTokens(value, String(numeric)) === 0
    ) {
      return column.nativeType === "double" ? new Double(numeric) : numeric;
    }
    return Decimal128.fromString(value);
  }

  return value;
}

function withMongoFilterRefusal<T>(
  filter: FilterExpression,
  build: () => T,
): T {
  try {
    return build();
  } catch (error) {
    if (isRequestRefusal(error)) throw error;
    throw markRequestRefusal(
      new Error(
        `[RapiDB Filter] Column ${filter.column} cannot compare ${"value" in filter ? JSON.stringify(filter.value) : "the value"} for ${filter.operator} filters: it is not a valid value of the field's type. Quote a string value, for example "100".`,
      ),
    );
  }
}

function isMongoDisplayTextColumn(column: ColumnTypeMeta): boolean {
  return (
    column.category === "text" &&
    !column.mongoMixedNumericText &&
    (column.mongoTextNativeTypes ?? [column.nativeType]).every(
      (type) => type === "string" || type === "objectId" || type === "symbol",
    )
  );
}

function assertMongoFilterSemanticsUnchanged(
  filters: readonly FilterExpression[],
  validatedColumns: readonly ColumnTypeMeta[] | undefined,
  columns: readonly ColumnTypeMeta[],
): void {
  if (!validatedColumns) return;
  for (const filter of filters) {
    if (filter.operator === "is_null" || filter.operator === "is_not_null")
      continue;
    const before = validatedColumns.find(({ name }) => name === filter.column);
    const now = columns.find(({ name }) => name === filter.column);
    if (!before || !now) continue;
    const textContains =
      (filter.operator === "like" || filter.operator === "ilike") &&
      isMongoDisplayTextColumn(before) &&
      isMongoDisplayTextColumn(now);
    if (
      !now.filterOperators.includes(filter.operator) ||
      (!textContains &&
        !(before.mongoMixedNumericText && now.mongoMixedNumericText) &&
        (before.category !== now.category ||
          before.nativeType !== now.nativeType ||
          before.bsonSubtype !== now.bsonSubtype ||
          !before.mongoMixedNumericText !== !now.mongoMixedNumericText ||
          String(before.mongoTextNativeTypes) !==
            String(now.mongoTextNativeTypes)))
    ) {
      throw markRequestRefusal(
        new Error(
          `[RapiDB Filter] MongoDB field ${filter.column} now holds other value types than the table metadata the filter was checked against, so the filter would compare differently. Refresh the table and set the filter again.`,
        ),
      );
    }
  }
}

function unwrapQuotedMongoDisplay(value: string): string {
  const trimmed = value.trim();
  if (isQuotedMongoString(trimmed)) {
    return trimmed.slice(1, -1);
  }
  return trimmed;
}

function isQuotedMongoString(value: string): boolean {
  const trimmed = value.trim();
  if (trimmed.length < 2) return false;
  const first = trimmed[0];
  const last = trimmed[trimmed.length - 1];
  return (first === '"' && last === '"') || (first === "'" && last === "'");
}

function parseExplicitMongoFilterString(value: string): string | undefined {
  const trimmed = value.trim();
  if (!isQuotedMongoString(trimmed)) return undefined;

  const quote = trimmed[0];
  if (quote === '"') {
    try {
      const parsed: unknown = JSON.parse(trimmed);
      if (typeof parsed === "string") return parsed;
    } catch {}
    throw new Error("Invalid quoted MongoDB filter string.");
  }
  return decodeJavaScriptStringLiteral(trimmed);
}

function decodeJavaScriptStringLiteral(trimmed: string): string {
  const quote = trimmed[0];
  let result = "";
  for (let index = 1; index < trimmed.length - 1; index++) {
    const char = trimmed[index];
    if (char === quote) {
      throw new Error("Invalid quoted MongoDB filter string.");
    }
    if (char !== "\\") {
      result += char;
      continue;
    }

    index++;
    if (index >= trimmed.length - 1) {
      throw new Error("Invalid quoted MongoDB filter string.");
    }
    const escaped = trimmed[index];
    if (escaped === "\n") continue;
    if (escaped === "\r") {
      if (trimmed[index + 1] === "\n") index++;
      continue;
    }
    if (escaped === "\u2028" || escaped === "\u2029") continue;
    const simpleEscapes: Record<string, string> = {
      "\\": "\\",
      "'": "'",
      '"': '"',
      "/": "/",
      b: "\b",
      f: "\f",
      n: "\n",
      r: "\r",
      t: "\t",
      v: "\v",
    };
    if (Object.hasOwn(simpleEscapes, escaped)) {
      result += simpleEscapes[escaped];
      continue;
    }
    if (escaped === "0") {
      if (/\d/.test(trimmed[index + 1] ?? "")) {
        throw new Error("Invalid quoted MongoDB filter string.");
      }
      result += "\0";
      continue;
    }
    if (escaped === "u" && trimmed[index + 1] === "{") {
      const end = trimmed.indexOf("}", index + 2);
      const hex = end < 0 ? "" : trimmed.slice(index + 2, end);
      const codePoint = Number.parseInt(hex, 16);
      if (
        end < 0 ||
        end >= trimmed.length - 1 ||
        !/^[0-9a-fA-F]+$/.test(hex) ||
        !Number.isSafeInteger(codePoint) ||
        codePoint > 0x10ffff
      ) {
        throw new Error("Invalid quoted MongoDB filter string.");
      }
      result += String.fromCodePoint(codePoint);
      index = end;
      continue;
    }
    const hexLength = escaped === "u" ? 4 : escaped === "x" ? 2 : 0;
    if (hexLength > 0) {
      const hex = trimmed.slice(index + 1, index + 1 + hexLength);
      if (!new RegExp(`^[0-9a-fA-F]{${hexLength}}$`).test(hex)) {
        throw new Error("Invalid quoted MongoDB filter string.");
      }
      result += String.fromCharCode(Number.parseInt(hex, 16));
      index += hexLength;
      continue;
    }
    throw new Error("Invalid quoted MongoDB filter string.");
  }
  return result;
}

function binarySubtypeFromNativeType(nativeType: string): number {
  const match = /^binData\((\d+)\)$/i.exec(nativeType.trim());
  return match ? Number.parseInt(match[1], 10) : 0;
}

function binarySubtypeFromColumn(
  column: Pick<ColumnTypeMeta, "nativeType"> & {
    bsonSubtype?: number;
  },
): number {
  return typeof column.bsonSubtype === "number"
    ? column.bsonSubtype
    : binarySubtypeFromNativeType(column.nativeType);
}

function createMongoBinData(subtype: unknown, base64: unknown): Binary {
  if (
    typeof subtype !== "number" ||
    !Number.isInteger(subtype) ||
    subtype < 0 ||
    subtype > 255 ||
    typeof base64 !== "string" ||
    !BASE64_VALUE_RE.test(base64)
  ) {
    throw new Error(MONGO_BINDATA_ARGUMENTS_ERROR);
  }
  const bytes = Buffer.from(base64, "base64");
  if (bytes.toString("base64") !== base64) {
    throw new Error("BinData requires a canonical base64 string.");
  }
  return new Binary(bytes, subtype);
}

function parseMongoDisplayBinData(value: string): Binary | null {
  const trimmed = value.trim();
  if (!/^(?:new\s+)?BinData\s*\(/i.test(trimmed)) return null;
  const match =
    /^(?:new\s+)?BinData\s*\(\s*(\d+)\s*,\s*(["'])([^"']*)\2\s*\)$/i.exec(
      trimmed,
    );
  if (!match) throw new Error(MONGO_BINDATA_ARGUMENTS_ERROR);
  return createMongoBinData(Number.parseInt(match[1], 10), match[3]);
}

/** The form in which MCP returns binary values. */
function parseExtendedJsonBinary(value: string): Binary | undefined {
  if (!/^\{\s*"\$binary"/.test(value)) return undefined;
  try {
    const { $binary: binary } = JSON.parse(value) as {
      $binary: { base64: unknown; subType: unknown };
    };
    // EJSON.parse would read any other subtype as 0.
    if (/^[0-9a-f]{1,2}$/i.test(String(binary.subType)))
      return createMongoBinData(
        Number.parseInt(String(binary.subType), 16),
        binary.base64,
      );
  } catch {}
  throw markRequestRefusal(
    new Error(
      `Invalid MongoDB binary filter value ${JSON.stringify(value)}. Use {"$binary":{"base64":"<canonical base64>","subType":"<hex 00 to ff>"}}, BinData(subtype, "<base64>") or 0x hex.`,
    ),
  );
}

function coerceMongoBinaryValue(
  value: string,
  column: ColumnTypeMeta,
  strict: boolean,
): Binary | string {
  if (/^(?:0x|\\x)/i.test(value)) {
    if (!strict && !isHexLike(value)) return value;
    const bytes = parseHexToBuffer(value);
    const subtype = binarySubtypeFromColumn(column);
    if (strict && (subtype === 3 || subtype === 4) && bytes.length !== 16) {
      throw new Error(
        `MongoDB field ${column.name} holds UUIDs (BinData subtype ${subtype}), which must be exactly 16 bytes; ${value} has ${bytes.length} bytes. Enter 32 hex digits, or BinData(0, "<base64>") for other binary data.`,
      );
    }
    return new Binary(bytes, subtype);
  }
  try {
    return parseMongoDisplayBinData(value) ?? value;
  } catch (error) {
    if (!strict) return value;
    throw error;
  }
}

function parseMongoDisplayJavascriptWithScope(value: string): Code | null {
  try {
    const parsed = JSON.parse(value) as {
      code?: unknown;
      scope?: unknown;
    };
    if (
      !parsed ||
      typeof parsed !== "object" ||
      typeof parsed.code !== "string"
    ) {
      return null;
    }
    const scope = parsed.scope;
    return scope !== null && typeof scope === "object" && !Array.isArray(scope)
      ? new Code(parsed.code, scope as Record<string, unknown>)
      : new Code(parsed.code);
  } catch {
    return null;
  }
}

function parseLegacyMongoDisplayDbRef(value: string): DBRef | null {
  try {
    const parsed = JSON.parse(value) as {
      $ref?: unknown;
      $id?: unknown;
      $db?: unknown;
    };
    if (
      !parsed ||
      typeof parsed !== "object" ||
      typeof parsed.$ref !== "string"
    ) {
      return null;
    }
    const rawId = parsed.$id;
    const oid =
      typeof rawId === "string" &&
      ObjectId.isValid(rawId) &&
      rawId.length === 24
        ? new ObjectId(rawId)
        : rawId;
    return new DBRef(
      parsed.$ref,
      oid as ObjectId,
      typeof parsed.$db === "string" ? parsed.$db : undefined,
    );
  } catch {
    return null;
  }
}

function parseMongoTableDbRef(value: string): DBRef | null {
  let parsed: unknown;
  try {
    parsed = parseJsonForWrite(value);
  } catch (error) {
    if (error instanceof JsonNumericPrecisionError) throw error;
    return null;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return null;
  }
  const { $ref, $id, $db } = parsed as Record<string, unknown>;
  if (typeof $ref !== "string") return null;
  if (
    $id == null ||
    (Object.hasOwn(parsed, "$db") && typeof $db !== "string")
  ) {
    throw new Error(
      "A MongoDB DBRef requires a non-null $id and an optional string $db.",
    );
  }
  if (typeof $id === "string" && /^[0-9a-f]{24}$/i.test($id)) {
    throw new Error(
      'A bare 24-hex MongoDB DBRef $id is ambiguous in older table drafts. Refresh and re-enter the edit with {"$oid":"..."} for ObjectId or {"$string":"..."} for a string ID.',
    );
  }
  if (Object.hasOwn(parsed, "__proto__")) {
    throw new Error(
      "A MongoDB DBRef cannot preserve a __proto__ custom field.",
    );
  }
  if (typeof $id === "object" && Object.hasOwn($id, "$oid")) {
    const { $oid } = $id as { $oid?: unknown };
    if (
      Object.keys($id).length !== 1 ||
      typeof $oid !== "string" ||
      !/^[0-9a-f]{24}$/i.test($oid)
    ) {
      throw new Error(
        "MongoDB DBRef $oid requires one 24-hex ObjectId string.",
      );
    }
  }
  const ref: unknown = BSON.EJSON.parse(value, { relaxed: false });
  if (!(ref instanceof DBRef)) {
    throw new Error(
      "Enter a MongoDB DBRef with $ref, $id, optional $db, and any custom fields as Extended JSON.",
    );
  }
  if (typeof $id === "object" && Object.hasOwn($id, "$string")) {
    const { $string } = $id as { $string?: unknown };
    if (Object.keys($id).length !== 1 || typeof $string !== "string") {
      throw new Error(
        "MongoDB DBRef $string requires exactly one string value.",
      );
    }
    ref.oid = $string as unknown as ObjectId;
  }
  return ref;
}

function mongoDbRefDocument(value: DBRef): Record<string, unknown> {
  return {
    $ref: value.collection,
    $id: value.oid,
    ...(value.db !== undefined ? { $db: value.db } : {}),
    ...value.fields,
  };
}

function formatMongoTableDbRef(value: DBRef): string | null {
  try {
    const document = mongoDbRefDocument(value);
    if (typeof document.$id === "string") {
      document.$id = { $string: document.$id };
    }
    const text = BSON.EJSON.stringify(document, { relaxed: false });
    const restored = parseMongoTableDbRef(text);
    if (
      restored &&
      Buffer.from(BSON.serialize({ value })).equals(
        BSON.serialize({ value: restored }),
      )
    ) {
      return text;
    }
  } catch {}
  return null;
}

function parseMongoDisplayDate(value: string): Date | null {
  const match = DISPLAY_DATETIME_RE.exec(unwrapQuotedMongoDisplay(value));
  if (!match) return null;
  const [year, month, day, hour, minute, second] = match
    .slice(1, 7)
    .map((part) => Number(part ?? 0));
  const offset = /^([+-])(\d{2}):?(\d{2})?$/.exec(match[8] ?? "");
  const offsetHours = Number(offset?.[2] ?? 0);
  const offsetMinutes = Number(offset?.[3] ?? 0);
  if (
    hour > 23 ||
    minute > 59 ||
    second > 59 ||
    offsetHours > 23 ||
    offsetMinutes > 59
  ) {
    return null;
  }
  const parsed = new Date(0);
  parsed.setUTCFullYear(year, month - 1, day);
  if (
    parsed.getUTCFullYear() !== year ||
    parsed.getUTCMonth() !== month - 1 ||
    parsed.getUTCDate() !== day
  ) {
    return null;
  }
  parsed.setUTCHours(
    hour,
    minute,
    second,
    Number((match[7] ?? "").padEnd(3, "0").slice(0, 3)),
  );
  const offsetMs =
    (offset?.[1] === "-" ? -1 : 1) *
    (offsetHours * 60 + offsetMinutes) *
    60_000;
  return new Date(parsed.getTime() - offsetMs);
}

function formatMongoDisplayDate(value: Date): string {
  const formatted = formatDatetimeForDisplay(value) ?? value.toISOString();
  const year = value.getUTCFullYear();
  if (year >= 1000 && year <= 9999) return formatted;
  const yearText =
    year >= 0 && year <= 9999
      ? String(year).padStart(4, "0")
      : `${year < 0 ? "-" : "+"}${String(Math.abs(year)).padStart(6, "0")}`;
  return formatted.replace(/^-?\d+/, yearText);
}

function parseMongoTemporalInput(
  value: string,
  nativeType: string,
): Date | Timestamp | null {
  return nativeType === "timestamp"
    ? parseMongoTimestampInput(value)
    : parseMongoDisplayDate(value);
}

function formatMongoTimestampDisplay(
  seconds: number,
  increment: number,
): string {
  return `Timestamp(${seconds}, ${increment})`;
}

function parseMongoTimestampInput(value: string): Timestamp | null {
  const trimmed = unwrapQuotedMongoDisplay(value);
  const literalMatch = TIMESTAMP_LITERAL_RE.exec(trimmed);
  if (literalMatch) {
    const t = Number(literalMatch[1]);
    const i = Number(literalMatch[2]);
    if (
      ![t, i].every(
        (part) => Number.isInteger(part) && part >= 0 && part <= 0xffffffff,
      )
    )
      return null;
    return new Timestamp({
      t,
      i,
    });
  }

  const parsedDate = parseMongoDisplayDate(trimmed);
  if (!parsedDate) {
    return null;
  }

  return new Timestamp({
    t: Math.floor(parsedDate.getTime() / 1000),
    i: 1,
  });
}

function parseMongoRegexInput(value: string): BSONRegExp | null {
  const trimmed = unwrapQuotedMongoDisplay(value);
  if (!trimmed.startsWith("/")) {
    return null;
  }

  const lastSlash = trimmed.lastIndexOf("/");
  if (lastSlash <= 0) {
    throw new Error("MongoDB regex literals must use /pattern/options syntax.");
  }

  try {
    return new BSONRegExp(
      trimmed.slice(1, lastSlash),
      trimmed.slice(lastSlash + 1),
    );
  } catch (error) {
    throw new Error(
      `Invalid MongoDB regex literal. Valid BSON flags are i, m, x, l, s and u. ${error instanceof Error ? error.message : "Invalid BSON regex value."}`,
      { cause: error },
    );
  }
}

function bsonCodeScope(value: unknown): Record<string, unknown> | null {
  if (!value || typeof value !== "object") {
    return null;
  }
  const scope = (value as { scope?: unknown }).scope;
  return scope !== null && typeof scope === "object" && !Array.isArray(scope)
    ? (scope as Record<string, unknown>)
    : null;
}

function bsonDbRefValue(value: unknown): {
  collection: string;
  oid: unknown;
  database?: string;
} | null {
  if (!value || typeof value !== "object") {
    return null;
  }
  const collection = (value as { collection?: unknown }).collection;
  if (typeof collection !== "string") {
    return null;
  }
  const oid = (value as { oid?: unknown }).oid;
  const database = (value as { db?: unknown }).db;
  return {
    collection,
    oid,
    database: typeof database === "string" ? database : undefined,
  };
}

function bsonTypeTag(value: unknown): string | undefined {
  return value instanceof BSON.BSONValue ? value._bsontype : undefined;
}

function bsonBinarySubtype(value: unknown): number | undefined {
  if (!value || typeof value !== "object") {
    return undefined;
  }
  const subtype = (value as { sub_type?: unknown }).sub_type;
  return typeof subtype === "number" ? subtype : undefined;
}

function mongoExtendedJsonWrapperKey(value: object): string | undefined {
  return Object.keys(value).find(
    (key) =>
      MONGO_EJSON_RESERVED_DOCUMENT_KEYS.has(key) ||
      (key === "$ref" && Object.hasOwn(value, "$id")),
  );
}

/** Finds an Extended JSON wrapper key at any depth of plain JSON input. */
function findMongoExtendedJsonWrapperKey(value: unknown): string | undefined {
  if (Array.isArray(value)) {
    for (const entry of value) {
      const key = findMongoExtendedJsonWrapperKey(entry);
      if (key !== undefined) return key;
    }
    return undefined;
  }
  if (
    value === null ||
    typeof value !== "object" ||
    Object.getPrototypeOf(value) !== Object.prototype
  ) {
    return undefined;
  }
  const key = mongoExtendedJsonWrapperKey(value);
  if (key !== undefined) return key;
  for (const entry of Object.values(value)) {
    const nested = findMongoExtendedJsonWrapperKey(entry);
    if (nested !== undefined) return nested;
  }
  return undefined;
}

// The table editor parses plain JSON, so a wrapper such as {"$date":...}
// would be stored as a literal sub-document instead of a BSON value.
function assertNoMongoExtendedJsonWrapper(value: unknown, field: string) {
  const key = findMongoExtendedJsonWrapperKey(value);
  if (key !== undefined) {
    throw new Error(
      `MongoDB Table Viewer cannot store the key ${JSON.stringify(key)} in field ${JSON.stringify(field)}: Extended JSON wrappers are not converted to BSON types here and would be saved as a literal sub-document. Use the Query Editor with an explicit update or insert for typed values.`,
    );
  }
}

function serializeMongoExportValue(
  value: unknown,
  preserveDbPointer = true,
  ancestors = new Set<object>(),
): unknown {
  if (value === undefined) {
    return { $undefined: true };
  }
  const outOfRange =
    value instanceof Date ? mongoOutOfRangeDateJson(value) : undefined;
  if (outOfRange) return outOfRange;
  if (
    value === null ||
    typeof value !== "object" ||
    value instanceof Date ||
    value instanceof RegExp
  ) {
    return BSON.EJSON.serialize(value, { relaxed: false });
  }
  if (ancestors.has(value)) {
    throw new TypeError(
      "MongoDB export cannot serialize circular BSON values.",
    );
  }
  ancestors.add(value);
  try {
    const serialize = (entry: unknown) =>
      serializeMongoExportValue(entry, preserveDbPointer, ancestors);
    if (Array.isArray(value)) {
      return value.map(serialize);
    }
    if (value instanceof Code) {
      return {
        $code: value.code,
        ...(value.scope ? { $scope: serialize(value.scope) } : {}),
      };
    }
    if (value instanceof DBRef) {
      if (preserveDbPointer) {
        const namespace = mongoExportDbPointerNamespace(value);
        if (namespace !== undefined) {
          return { $dbPointer: { $ref: namespace, $id: serialize(value.oid) } };
        }
      }
      const result: Record<string, unknown> = {
        $ref: value.collection,
        $id: serialize(value.oid),
        ...(value.db ? { $db: value.db } : {}),
      };
      for (const [name, entry] of Object.entries(value.fields)) {
        setOwnField(result, name, serialize(entry));
      }
      return result;
    }
    if (value instanceof BSON.BSONValue) {
      return BSON.EJSON.serialize(value, { relaxed: false });
    }
    const reservedKey = mongoExtendedJsonWrapperKey(value);
    if (reservedKey) {
      throw new Error(
        `MongoDB export cannot preserve the literal document key ${JSON.stringify(reservedKey)} in Extended JSON. Use a BSON backup to preserve this document's types.`,
      );
    }
    const result: Record<string, unknown> = {};
    for (const [name, entry] of Object.entries(value)) {
      setOwnField(result, name, serialize(entry));
    }
    return result;
  } finally {
    ancestors.delete(value);
  }
}

function serializeMongoJsonExportRow(
  entries: readonly [string, unknown][],
): string {
  const row = serializeMongoExportValue(Object.fromEntries(entries)) as Record<
    string,
    unknown
  >;
  return `{${entries
    .map(([key]) => `${JSON.stringify(key)}:${JSON.stringify(row[key])}`)
    .join(",")}}`;
}

const MONGO_REPORTED_WRITE_ERRORS = 20;

function mongoReplyInteger(value: unknown): number | undefined {
  const number =
    value instanceof Int32 || value instanceof Double
      ? value.valueOf()
      : value instanceof Long
        ? value.toNumber()
        : value;
  return typeof number === "number" && Number.isSafeInteger(number)
    ? number
    : undefined;
}

function mongoWriteItemErrors(
  errors: readonly unknown[],
): QueryWriteItemError[] {
  return errors.slice(0, MONGO_REPORTED_WRITE_ERRORS).map((error) => {
    const item = (error ?? {}) as Record<string, unknown>;
    const index = mongoReplyInteger(item.index);
    const code = mongoReplyInteger(item.code);
    const message = item.errmsg ?? item.message;
    return {
      engine: "mongodb",
      ...(index !== undefined ? { index } : {}),
      ...(code !== undefined ? { code } : {}),
      ...(typeof item.codeName === "string" ? { codeName: item.codeName } : {}),
      ...(typeof message === "string" ? { message } : {}),
    };
  });
}

function mongoWriteEffect(
  changes: readonly (number | undefined)[],
): "failed" | "partial" | "unknown" {
  if (changes.some((count) => count !== undefined && count > 0))
    return "partial";
  return changes.length > 0 && changes.every((count) => count === 0)
    ? "failed"
    : "unknown";
}

function mongoWriteReport(
  writeErrors: readonly unknown[],
  errorCount: number,
  counts: Record<string, number | undefined>,
  changes: readonly (number | undefined)[],
): QueryWriteReport {
  const known = Object.fromEntries(
    Object.entries(counts).filter(
      (entry): entry is [string, number] => entry[1] !== undefined,
    ),
  );
  const status = mongoWriteEffect(changes);
  return {
    status,
    summary: `MongoDB reported ${errorCount} write error(s) for this request: ${
      status === "failed"
        ? "its counts say that nothing of it took effect."
        : status === "partial"
          ? "the items before or beside the failing ones took effect, as its counts say."
          : "its reply does not count what it changed, so whether any of it took effect is not known."
    } An ordered write stops at its first error; an unordered one goes on with the other items.`,
    counts: { ...known, writeErrors: errorCount },
    itemErrors: mongoWriteItemErrors(writeErrors),
    ...(errorCount > MONGO_REPORTED_WRITE_ERRORS
      ? { diagnosticsTruncated: true }
      : {}),
  };
}

function mongoCommandWriteReport(
  commandName: string | undefined,
  reply: Document,
  errorCount: number,
): QueryWriteReport {
  const writeErrors = Array.isArray(reply.writeErrors) ? reply.writeErrors : [];
  if (reply.nErrors !== undefined) {
    const counts = Object.fromEntries(
      ["nInserted", "nMatched", "nModified", "nUpserted", "nDeleted"].map(
        (key) => [key, mongoReplyInteger(reply[key])],
      ),
    );
    return mongoWriteReport(writeErrors, errorCount, counts, [
      counts.nInserted,
      counts.nModified,
      counts.nUpserted,
      counts.nDeleted,
    ]);
  }
  const n = mongoReplyInteger(reply.n);
  const nModified = mongoReplyInteger(reply.nModified);
  const upserted = Array.isArray(reply.upserted)
    ? reply.upserted.length
    : undefined;
  return mongoWriteReport(
    writeErrors,
    errorCount,
    { n, nModified, upserted },
    commandName === "insert" || commandName === "delete"
      ? [n]
      : nModified !== undefined
        ? [nModified, upserted ?? 0]
        : upserted
          ? [upserted]
          : [],
  );
}

function mongoRawWriteCount(
  commandName: string | undefined,
  reply: Document,
): number | undefined {
  const n = mongoReplyInteger(reply.n);
  if (commandName === "insert" || commandName === "delete") return n;
  if (commandName !== "update") return undefined;
  const modified = mongoReplyInteger(reply.nModified);
  const upserted = Array.isArray(reply.upserted) ? reply.upserted.length : 0;
  return modified === undefined ? undefined : modified + upserted;
}

type MongoWriteEffect = "changed" | "unchanged";
const mongoReplyWriteEffects = new WeakMap<QueryResult, MongoWriteEffect>();

function mongoCommandWriteEffect(
  commandName: string | undefined,
  reply: Document,
): MongoWriteEffect | undefined {
  switch (commandName) {
    case "drop":
      return reply.ns !== undefined || reply.nIndexesWas !== undefined
        ? "changed"
        : "unchanged";
    case "createindexes": {
      const before = mongoReplyInteger(reply.numIndexesBefore);
      const after = mongoReplyInteger(reply.numIndexesAfter);
      if (before === undefined || after === undefined) return undefined;
      return after > before || reply.createdCollectionAutomatically === true
        ? "changed"
        : "unchanged";
    }
    case "findandmodify": {
      const last = reply.lastErrorObject as Document | undefined;
      if (last === null || typeof last !== "object") return undefined;
      if (last.upserted !== undefined) return "changed";
      const n = mongoReplyInteger(last.n);
      if (n === 0) return "unchanged";
      return n !== undefined && n > 0 && last.updatedExisting === undefined
        ? "changed"
        : undefined;
    }
    case "bulkwrite": {
      const counts = ["nInserted", "nModified", "nUpserted", "nDeleted"].map(
        (key) => mongoReplyInteger(reply[key]),
      );
      if (counts.some((count) => count === undefined)) return undefined;
      return counts.some((count) => (count as number) > 0)
        ? "changed"
        : "unchanged";
    }
    default:
      return undefined;
  }
}

function mongoUnacknowledgedWrite(startedAt: number): QueryResult {
  return {
    columns: [],
    rows: [],
    rowCount: 0,
    executionTimeMs: Date.now() - startedAt,
    affectedRowsUnknown: true,
    writeReport: {
      status: "unknown",
      summary:
        "MongoDB did not acknowledge the write (write concern w=0). It may have taken effect; no counts are available.",
    },
  };
}

function promoteMongoCommandDisplayDocument(
  document: Record<string, unknown>,
): Record<string, unknown> {
  return mapRecordValues(document, promoteMongoCommandDisplayValue);
}

function promoteMongoCommandDisplayValue(value: unknown): unknown {
  if (value instanceof Int32 || value instanceof Double) return value.valueOf();
  if (value instanceof Long && !(value instanceof Timestamp)) {
    const integer = value.toBigInt();
    const max = 2n ** 53n;
    return integer >= -max && integer <= max ? Number(integer) : value;
  }
  if (value instanceof BSONSymbol) return value.valueOf();
  if (value instanceof Code && value.scope) {
    return new Code(
      value.code,
      promoteMongoCommandDisplayDocument(value.scope),
    );
  }
  if (value instanceof DBRef) {
    return new DBRef(
      value.collection,
      promoteMongoCommandDisplayValue(value.oid) as ObjectId,
      value.db,
      promoteMongoCommandDisplayDocument(value.fields),
    );
  }
  if (Array.isArray(value)) return value.map(promoteMongoCommandDisplayValue);
  if (
    value &&
    typeof value === "object" &&
    !(value instanceof BSON.BSONValue) &&
    !(value instanceof Date) &&
    !(value instanceof RegExp)
  ) {
    return promoteMongoCommandDisplayDocument(value as Record<string, unknown>);
  }
  return value;
}

function bsonBinaryBytes(value: unknown): Buffer | null {
  if (!value || typeof value !== "object") {
    return null;
  }
  const buffer = (value as { buffer?: unknown }).buffer;
  if (!Buffer.isBuffer(buffer)) {
    return null;
  }
  const position = (value as { position?: unknown }).position;
  const end =
    typeof position === "number" && Number.isFinite(position)
      ? Math.max(0, Math.min(buffer.length, position))
      : buffer.length;
  return buffer.subarray(0, end);
}

function formatMongoScalarValue(
  value: unknown,
): unknown | typeof MONGO_SCALAR_MISS {
  if (
    value === null ||
    value === undefined ||
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "boolean"
  ) {
    return value;
  }

  if (typeof value === "bigint") {
    return value.toString();
  }

  if (value instanceof Date) {
    const outOfRange = mongoOutOfRangeDateJson(value);
    return outOfRange
      ? JSON.stringify(outOfRange)
      : Number.isNaN(value.getTime())
        ? String(value)
        : formatMongoDisplayDate(value);
  }

  if (value instanceof RegExp) {
    return value.toString();
  }

  if (value instanceof ObjectId) {
    return value.toHexString();
  }

  const tag = bsonTypeTag(value);

  switch (tag) {
    case "Binary": {
      const bytes = bsonBinaryBytes(value);
      return bytes ? hexFromBuffer(bytes) : String(value);
    }
    case "Code": {
      const code = (value as { code?: unknown }).code;
      const scope = bsonCodeScope(value);
      if (typeof code === "string" && scope) {
        return JSON.stringify({ code, scope }, (_key, entry: unknown) =>
          entry instanceof BSONRegExp ? formatMongoScalarValue(entry) : entry,
        );
      }
      return typeof code === "string" ? code : String(value);
    }
    case "DBRef": {
      const dbRef = bsonDbRefValue(value);
      return dbRef
        ? JSON.stringify({
            $ref: dbRef.collection,
            $id: toMongoJsonValue(dbRef.oid),
            ...(dbRef.database ? { $db: dbRef.database } : {}),
          })
        : String(value);
    }
    case "Decimal128":
    case "Long":
      return String(value);
    case "Double":
    case "Int32": {
      const numeric = Number(value);
      return Number.isFinite(numeric) ? numeric : String(value);
    }
    case "BSONSymbol":
      return String(value);
    case "Timestamp": {
      const increment = (value as { low?: unknown }).low;
      const seconds = (value as { high?: unknown }).high;
      return typeof seconds === "number" && typeof increment === "number"
        ? formatMongoTimestampDisplay(seconds >>> 0, increment >>> 0)
        : String(value);
    }
    case "BSONRegExp": {
      const pattern = (value as { pattern?: unknown }).pattern;
      const options = (value as { options?: unknown }).options;
      if (typeof pattern === "string") {
        return `/${pattern}/${typeof options === "string" ? options : ""}`;
      }
      return String(value);
    }
    case "MinKey":
      return "MinKey()";
    case "MaxKey":
      return "MaxKey()";
    default:
      return MONGO_SCALAR_MISS;
  }
}

function toMongoJsonValue(value: unknown): unknown {
  const scalar = formatMongoScalarValue(value);
  if (scalar !== MONGO_SCALAR_MISS) {
    return scalar;
  }

  if (Array.isArray(value)) {
    return value.map((entry) => toMongoJsonValue(entry));
  }

  if (value && typeof value === "object") {
    return mapRecordValues(value as Record<string, unknown>, toMongoJsonValue);
  }

  return String(value);
}

function formatMongoDisplayValue(value: unknown): unknown {
  const scalar = formatMongoScalarValue(value);
  if (scalar !== MONGO_SCALAR_MISS) {
    return scalar;
  }

  if (Array.isArray(value) || (value !== null && typeof value === "object")) {
    try {
      return JSON.stringify(toMongoJsonValue(value));
    } catch {
      return String(value);
    }
  }

  return value;
}

function mongoOutOfRangeDateJson(
  value: Date,
): { $date: { $numberLong: string } } | undefined {
  const milliseconds = mongoOutOfRangeDateMs(value);
  return milliseconds === undefined
    ? undefined
    : { $date: { $numberLong: milliseconds.toString() } };
}

function toMongoQueryJsonValue(value: unknown): unknown {
  const tag = bsonTypeTag(value);
  if (tag === "Long" || tag === "Decimal128" || tag === "Binary") {
    return BSON.EJSON.serialize(value as BSON.Document, { relaxed: false });
  }
  if (value instanceof Date) {
    return mongoOutOfRangeDateJson(value) ?? toMongoJsonValue(value);
  }
  if (formatMongoScalarValue(value) !== MONGO_SCALAR_MISS) {
    return toMongoJsonValue(value);
  }
  if (Array.isArray(value)) return value.map(toMongoQueryJsonValue);
  if (value && typeof value === "object") {
    return mapRecordValues(
      value as Record<string, unknown>,
      toMongoQueryJsonValue,
    );
  }
  return toMongoJsonValue(value);
}

function formatMongoQueryValue(value: unknown): unknown {
  // JSON would turn -0 into 0 before the grid can save the original value.
  if (value instanceof Double && Object.is(value.value, -0)) return "-0";
  if (
    Array.isArray(value) ||
    (value !== null &&
      typeof value === "object" &&
      formatMongoScalarValue(value) === MONGO_SCALAR_MISS)
  ) {
    try {
      return JSON.stringify(toMongoQueryJsonValue(value));
    } catch {
      return String(value);
    }
  }
  return formatMongoDisplayValue(value);
}

function formatMongoQueryRow(
  document: Record<string, unknown>,
): Record<string, unknown> {
  return mapRecordValues(document, formatMongoQueryValue);
}

function inferMongoSchemaType(value: unknown): MongoSchemaType {
  if (value === null) {
    return { category: "other", nativeType: "null" };
  }

  if (value === undefined) {
    return { category: "other", nativeType: "undefined" };
  }

  if (typeof value === "string") {
    return { category: "text", nativeType: "string" };
  }

  if (typeof value === "boolean") {
    return { category: "boolean", nativeType: "bool" };
  }

  if (typeof value === "number") {
    const isInt32 =
      Number.isInteger(value) && value >= -2147483648 && value <= 2147483647;
    return {
      category: Number.isInteger(value) ? "integer" : "float",
      nativeType: Number.isInteger(value) && isInt32 ? "int" : "double",
    };
  }

  if (typeof value === "bigint") {
    return { category: "integer", nativeType: "long" };
  }

  if (value instanceof Date) {
    return { category: "datetime", nativeType: "date" };
  }

  if (Array.isArray(value)) {
    return { category: "array", nativeType: "array" };
  }

  if (value instanceof RegExp) {
    return { category: "other", nativeType: "regex" };
  }

  if (value instanceof ObjectId) {
    return { category: "text", nativeType: "objectId" };
  }

  const tag = bsonTypeTag(value);

  switch (tag) {
    case "Binary": {
      const subtype = bsonBinarySubtype(value);
      return {
        category: "binary",
        nativeType: "binData",
        bsonSubtype: typeof subtype === "number" ? subtype : 0,
      };
    }
    case "Code":
      return {
        category: "other",
        nativeType: bsonCodeScope(value) ? "javascriptWithScope" : "javascript",
      };
    case "DBRef":
      return { category: "other", nativeType: "dbRef" };
    case "Decimal128":
      return { category: "decimal", nativeType: "decimal" };
    case "Double":
      return { category: "float", nativeType: "double" };
    case "Int32":
      return { category: "integer", nativeType: "int" };
    case "Long":
      return { category: "integer", nativeType: "long" };
    case "MaxKey":
      return { category: "other", nativeType: "maxKey" };
    case "MinKey":
      return { category: "other", nativeType: "minKey" };
    case "BSONRegExp":
      return { category: "other", nativeType: "regex" };
    case "BSONSymbol":
      return { category: "text", nativeType: "symbol" };
    case "Timestamp":
      return { category: "datetime", nativeType: "timestamp" };
    default:
      return { category: "json", nativeType: "object" };
  }
}

function isJsonEditableMongoValue(value: unknown): boolean {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    value instanceof Int32
  ) {
    return true;
  }
  if (value instanceof Double) {
    return Number.isFinite(value.value) && !Number.isInteger(value.value);
  }
  if (Array.isArray(value)) {
    return value.every(isJsonEditableMongoValue);
  }
  return (
    typeof value === "object" &&
    Object.getPrototypeOf(value) === Object.prototype &&
    Object.values(value).every(isJsonEditableMongoValue)
  );
}

function inferMongoRowValueType(value: unknown): MongoSchemaType {
  const schema = inferMongoSchemaType(value);
  if (
    (schema.category === "json" || schema.category === "array") &&
    !isJsonEditableMongoValue(value)
  ) {
    return {
      ...schema,
      nativeType: schema.category === "array" ? "bsonArray" : "bsonDocument",
    };
  }
  return schema;
}

function mongoQueryColumnMeta(values: readonly unknown[]): QueryColumnMeta {
  const categories = values
    .filter((value) => value !== null && value !== undefined)
    .map((value) => inferMongoSchemaType(value).category);
  return mongoQueryColumnMetaFromCategories(categories);
}

function mongoQueryColumnMetaFromCategories(
  categories: readonly (TypeCategory | null)[],
): QueryColumnMeta {
  const numericCategories = new Set<TypeCategory>([
    "integer",
    "decimal",
    "float",
  ]);

  return {
    category:
      categories.length > 0 &&
      categories.every(
        (category) => category !== null && numericCategories.has(category),
      )
        ? categories.every((category) => category === categories[0])
          ? (categories[0] ?? null)
          : "decimal"
        : null,
  };
}

function isUnsupportedMongoTableField(name: string): boolean {
  return name.length === 0 || name.includes(".") || name.startsWith("$");
}

function isAmbiguousMongoDbRef(value: unknown): boolean {
  return value instanceof DBRef && mongoWireIsDbPointer(value) === undefined;
}

function addMongoTableColumnNames(
  names: Set<string>,
  document: Record<string, unknown>,
): void {
  for (const name of Object.keys(document)) {
    names.add(name);
    if (names.size > MONGO_TABLE_COLUMN_LIMIT) throwMongoTableColumnLimit();
  }
}

function unsupportedMongoTableFieldMessage(name: string): string {
  return `MongoDB Table Viewer cannot safely edit literal field ${JSON.stringify(name)}: empty names, names containing a dot or starting with "$" are read-only. Use the Query Editor with explicit literal-field operations instead.`;
}

function assertSupportedMongoTableUpdate(update: {
  changes?: Record<string, unknown>;
  originalValues?: Record<string, unknown>;
  originalTypes?: Record<string, MongoValueTypeHint>;
}): void {
  for (const record of [
    update.changes,
    update.originalValues,
    update.originalTypes,
  ]) {
    for (const name of Object.keys(record ?? {})) {
      if (isUnsupportedMongoTableField(name)) {
        throw new Error(unsupportedMongoTableFieldMessage(name));
      }
    }
  }
  for (const [name, hint] of Object.entries(update.originalTypes ?? {})) {
    if (
      Object.hasOwn(update.changes ?? {}, name) &&
      MONGO_BSON_EMBEDDED_NATIVE_TYPES.has(hint.nativeType)
    ) {
      throw new Error(
        `MongoDB Table Viewer cannot safely edit field ${JSON.stringify(name)}: its embedded value contains BSON types (such as ObjectId, Date, Long, Decimal128, Binary or whole-number Double) that the JSON editor cannot preserve. Use the Query Editor with an explicit update instead.`,
      );
    }
    if (
      Object.hasOwn(update.changes ?? {}, name) &&
      hint.nativeType === "dbPointer"
    ) {
      throw new Error(dbPointerMongoTableFieldMessage(name));
    }
    if (
      Object.hasOwn(update.changes ?? {}, name) &&
      hint.nativeType === "bsonDbRef"
    ) {
      throw new Error(unsupportedDbRefMongoTableFieldMessage(name));
    }
    if (
      Object.hasOwn(update.originalValues ?? {}, name) &&
      hint.nativeType === "dbRef" &&
      hint.dbRefTextVersion !== 1
    ) {
      throw new Error(
        `MongoDB DBRef field ${JSON.stringify(name)} has a legacy table baseline whose BSON type cannot be verified. Refresh and re-enter the edit.`,
      );
    }
  }
}

function dbPointerMongoTableFieldMessage(name: string): string {
  return `MongoDB Table Viewer cannot safely edit field ${JSON.stringify(name)}: it contains deprecated DBPointer values, which the MongoDB driver reads as DBRef and cannot write back as DBPointer. Use the Query Editor with an explicit update instead.`;
}

function unsupportedDbRefMongoTableFieldMessage(name: string): string {
  return `MongoDB Table Viewer cannot safely edit field ${JSON.stringify(name)}: its DBRef cannot be represented losslessly as Extended JSON. Use the Query Editor with an explicit update instead.`;
}

function isMongoInterruption(error: unknown, signal?: AbortSignal): boolean {
  return (
    signal?.aborted === true ||
    error instanceof MongoOperationTimeoutError ||
    (error instanceof MongoServerError && mongoErrorCode(error) === 50) ||
    (error instanceof Error &&
      (error.name === "AbortError" || error.name === "DriverTimeoutError"))
  );
}

function isMongoBulkTransportFailure(
  error: unknown,
  seen = new Set<Error>(),
): boolean {
  if (!(error instanceof Error) || seen.has(error)) return false;
  seen.add(error);
  return (
    error instanceof MongoNetworkError ||
    error instanceof MongoServerSelectionError ||
    (isMongoInterruption(error) &&
      (!(error instanceof MongoBulkWriteError) ||
        (mongoErrorCode(error) === 50 &&
          error.err === undefined &&
          (error.result?.getWriteConcernError?.()?.code ?? 50) === 50))) ||
    isMongoBulkTransportFailure(error.cause, seen) ||
    (error instanceof MongoBulkWriteError &&
      isMongoBulkTransportFailure(error.errorResponse, seen))
  );
}

function mongoConfirmedBulkInserts(error: MongoBulkWriteError): number {
  if (
    error.err !== undefined ||
    error.result?.getWriteConcernError?.() !== undefined
  ) {
    return 0;
  }
  const accumulated = mongoReplyInteger(error.result?.insertedCount) ?? 0;
  const timeout = error.errorResponse;
  const reply =
    timeout instanceof MongoOperationTimeoutError &&
    timeout.cause instanceof MongoServerError
      ? timeout.cause.errorResponse
      : undefined;
  const unmerged =
    reply && mongoReplyInteger(reply.ok) === 1 && !reply.writeConcernError
      ? (mongoReplyInteger(reply.n) ?? 0)
      : 0;
  return accumulated + unmerged;
}

/**
 * How many batches the SDK completed before the one with this document, found
 * by splitting the documents again. Every one of them was sent at least once.
 */
function mongoBatchesBefore(
  collection: Collection,
  documents: readonly Document[],
  index: number,
): number {
  try {
    const bulk = collection.initializeOrderedBulkOp();
    for (const document of documents) bulk.insert(document);
    let end = 0;
    return bulk.batches.filter((batch) => {
      end += batch.operations.length;
      return end <= index;
    }).length;
  } catch {
    // For example without a connection: the outcome then stays unknown.
    return 0;
  }
}

function mongoIdKey(id: unknown): string {
  return Buffer.from(BSON.serialize({ id })).toString("hex");
}

// Table edits match _id and original values exactly, whatever the collection's default collation.
const MONGO_EXACT_COLLATION = { locale: "simple" };

// $eq treats int, long, double and decimal of the same value as equal, so numeric baselines also check the $type name.
const MONGO_NUMERIC_TYPE_NAMES: Readonly<Record<string, string>> = {
  int: "int",
  int32: "int",
  long: "long",
  int64: "long",
  double: "double",
  decimal: "decimal",
  decimal128: "decimal",
};

function buildMongoTableUpdateCriteria(update: {
  primaryKeys?: Record<string, unknown>;
  originalValues?: Record<string, unknown>;
  originalTypes?: Record<string, MongoValueTypeHint>;
}): Record<string, unknown> {
  const criteria: Record<string, unknown> = {};
  const exactChecks = new Map<string, unknown>();
  for (const [field, value] of Object.entries(update.originalValues ?? {})) {
    setOwnField(
      criteria,
      field,
      value !== null && typeof value === "object" ? { $eq: value } : value,
    );
    exactChecks.set(field, { $eq: [`$${field}`, { $literal: value }] });
  }
  for (const [field, hint] of Object.entries(update.originalTypes ?? {})) {
    if (hint.nativeType === "null") {
      setOwnField(criteria, field, { $eq: null, $type: 10 });
    } else if (hint.nativeType === "undefined") {
      setOwnField(criteria, field, { $type: 6 });
    } else if (hint.nativeType === "missing") {
      setOwnField(criteria, field, { $exists: false });
    }
    const numericType = Object.hasOwn(MONGO_NUMERIC_TYPE_NAMES, hint.nativeType)
      ? MONGO_NUMERIC_TYPE_NAMES[hint.nativeType]
      : undefined;
    if (!numericType && !MONGO_NULL_LIKE_BSON_TYPES.includes(hint.nativeType)) {
      continue;
    }
    const typeCheck = {
      $eq: [
        { $type: `$${field}` },
        { $literal: numericType ?? hint.nativeType },
      ],
    };
    const valueCheck = exactChecks.get(field);
    if (!numericType || !valueCheck) {
      exactChecks.set(field, typeCheck);
      continue;
    }
    const checks = [valueCheck, typeCheck];
    // Numeric equality ignores Decimal128 scale and the sign of double zero.
    // A concurrent change to a non-convertible type must conflict, not throw.
    const original = update.originalValues?.[field];
    const numericValue = original instanceof Double ? original.value : original;
    const doubleZero = numericType === "double" && numericValue === 0;
    if (numericType === "decimal" || doubleZero) {
      const baseline = doubleZero ? new Double(numericValue) : original;
      checks.push({
        $eq: [
          { $convert: { input: `$${field}`, to: "string", onError: null } },
          { $toString: { $literal: baseline } },
        ],
      });
    }
    exactChecks.set(field, { $and: checks });
  }
  criteria._id = { $eq: update.primaryKeys?._id };
  if (exactChecks.size > 0) {
    criteria.$expr = { $and: [...exactChecks.values()] };
  }
  return criteria;
}

function isMongoWithoutConnection(error: unknown): boolean {
  return (
    error instanceof MongoServerSelectionError ||
    error instanceof MongoTopologyClosedError
  );
}

function unsentReason(error: unknown): string {
  return isMongoWithoutConnection(error)
    ? `There was no connection to the MongoDB server: ${errorMessage(error)}`
    : errorMessage(error);
}

interface MongoRequestCount {
  /** All attempts that got a connection. */
  sent: number;
  /** Whether the last attempt got a connection. */
  connected: boolean;
}

/** The SDK throws an error with this label only if no attempt wrote anything. */
function hasNoWritesLabel(error: unknown): boolean {
  const reported = findServerReportedQueryError(error);
  return (
    reported instanceof MongoServerError &&
    reported.hasErrorLabel("NoWritesPerformed")
  );
}

export class MongoDBDriver implements IDBDriver {
  private readonly tableRowRawDocuments = new WeakMap<
    Record<string, unknown>,
    Record<string, unknown>
  >();
  private readonly tableRowSchemas = new WeakMap<
    Record<string, unknown>,
    Map<string, ReturnType<typeof inferMongoSchemaType>>
  >();
  private readonly rowValueCategory = (
    row: Record<string, unknown>,
    column: string,
  ): TypeCategory =>
    this.tableRowSchemas.get(row)?.get(column)?.category ??
    inferMongoSchemaType(row[column]).category;
  private readonly tableRowIdTypes = new WeakMap<
    Record<string, unknown>,
    "objectId" | "string" | null
  >();
  private client: MongoClient | null = null;
  private connected = false;
  private readonly connectionLoss = new ConnectionLossSignal();
  private timeoutRecoveryInFlight: Promise<void> | null = null;
  private connectionEpoch = 0;
  private connectionAbortController?: AbortController;

  private readonly config: ConnectionConfig;

  constructor(
    config: ConnectionConfig,
    private readonly timeoutSettingsProvider: DriverTimeoutSettingsProvider = getDefaultDriverTimeoutSettings,
  ) {
    const normalized = normalizeMongoConnectionConfig(config);
    this.config = getSshTcpForwardTransport(config)
      ? { ...normalized, directConnection: config.directConnection }
      : normalized;
  }

  private connectionTimeoutOptions(uri: string): {
    serverSelectionTimeoutMS?: number;
    connectTimeoutMS?: number;
  } {
    const timeoutMs = this.timeoutSettingsProvider().connectionTimeoutMs;
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) return {};
    const budget = Math.max(
      1,
      Math.floor(timeoutMs - Math.min(250, timeoutMs / 10)),
    );
    const queryIndex = uri.indexOf("?");
    const options = new URLSearchParams(
      queryIndex < 0 ? "" : uri.slice(queryIndex + 1),
    );
    const bounded = (name: string) => {
      const entry = [...options].find(
        ([key]) => key.toLowerCase() === name.toLowerCase(),
      );
      if (!entry) return budget;
      const value = Number(entry[1]);
      if (!Number.isFinite(value) || !Number.isInteger(value) || value < 0) {
        throw new Error(`MongoDB ${name} must be a non-negative integer.`);
      }
      return value === 0 ? budget : Math.min(value, budget);
    };
    return {
      serverSelectionTimeoutMS: bounded("serverSelectionTimeoutMS"),
      connectTimeoutMS: bounded("connectTimeoutMS"),
    };
  }

  async connect(): Promise<void> {
    if (this.connected) {
      return;
    }
    const epoch = ++this.connectionEpoch;
    this.connectionAbortController?.abort();
    const abortController = new AbortController();
    this.connectionAbortController = abortController;
    let client: MongoClient | undefined;
    try {
      const uriMode = resolveMongoConnectionMode(this.config) === "uri";
      const configuredUri = uriMode
        ? (getMongoConnectionUri(this.config) ?? "")
        : this.buildUri();
      if (uriMode && configuredUri) {
        decodeMongoUriDatabasePath(
          parseMongoUriPathAndQuery(configuredUri).pathname,
        );
        if (this.config.tls === undefined) {
          assertMongoUriOptionNameEncoding(configuredUri);
        }
      }
      const uri =
        this.config.tls !== undefined
          ? stripMongoUriTlsOptions(
              configuredUri,
              this.config.tls.mode !== "disabled",
            )
          : configuredUri;
      const tlsSettings = await resolveConnectionTlsSettings(
        this.config,
        abortController.signal,
      );
      this.assertConnectionEpoch(epoch);
      const tlsHostname = (
        tlsSettings?.servername ?? getTlsServername(this.config)
      )?.replace(/^\[|\]$/g, "");
      const tlsIpIdentity = tlsHostname && isIP(tlsHostname) !== 0;
      this.assertConnectionEpoch(epoch);
      client = new MongoClient(uri, {
        ...this.connectionTimeoutOptions(uri),
        ...(this.config.tls !== undefined
          ? { tls: tlsSettings !== undefined }
          : {}),
        ...(tlsSettings
          ? {
              tlsAllowInvalidCertificates: !tlsSettings.rejectUnauthorized,
              tlsAllowInvalidHostnames:
                tlsSettings.skipHostnameVerification === true,
            }
          : {}),
        ca: tlsSettings?.ca,
        cert: tlsSettings?.cert,
        key: tlsSettings?.key,
        passphrase: tlsSettings?.passphrase,
        servername: tlsIpIdentity ? undefined : tlsHostname,
        checkServerIdentity:
          tlsIpIdentity && !tlsSettings?.skipHostnameVerification
            ? (_hostname, certificate) =>
                checkServerIdentity(tlsHostname, certificate)
            : tlsSettings?.checkServerIdentity,
        authMechanism: this.config.authMechanism,
        authSource: this.config.authSource,
        replicaSet: this.config.replicaSet,
        directConnection: this.config.directConnection,
      });
      this.client = client;
      this.watchTopology(client);
      this.assertConnectionEpoch(epoch);
      await client.connect();
      this.assertConnectionEpoch(epoch);
      const catalog = client.db(this.defaultDatabaseName()).listCollections(
        {},
        {
          ...MONGO_AUTHORIZED_COLLECTION_NAMES,
          batchSize: 1,
          signal: abortController.signal,
        },
      );
      try {
        await catalog.hasNext();
      } finally {
        await catalog.close();
      }
      this.assertConnectionEpoch(epoch);
      this.connected = true;
    } catch (error) {
      if (this.client === client) {
        this.client = null;
        this.connected = false;
        await client?.close().catch(() => undefined);
      }
      if (error && typeof error === "object" && "code" in error) {
        if (error.code === 18)
          throw new Error(
            "MongoDB authentication failed. Check username, password and Authentication database (authSource).",
            { cause: error },
          );
        if (error.code === 13)
          throw new Error(
            "MongoDB server reached, but access to the selected database was denied. Check authentication and database permissions.",
            { cause: error },
          );
      }
      throw error;
    } finally {
      if (this.connectionAbortController === abortController) {
        this.connectionAbortController = undefined;
      }
    }
  }

  /** The clients whose requests are counted. */
  private readonly countedClients = new WeakSet<MongoClient>();

  /** The operation that runs in this asynchronous context. */
  private readonly requests = new AsyncLocalStorage<MongoRequestCount>();

  /**
   * Counts what one operation sends, whatever other operations do. With
   * retryable writes the driver sends a write again after a lost answer and
   * shows only the last error, which says nothing about the first attempt.
   */
  private countRequests() {
    const client = this.client;
    const counted = client !== null && this.countedClients.has(client);
    const own: MongoRequestCount = { sent: 0, connected: true };
    return {
      run: <T>(operation: () => Promise<T>) =>
        this.requests.run(own, operation),
      nothingSent: () => counted && own.sent === 0,
      /**
       * Whether the server's refusal covers all attempts: only one was sent and
       * this is its answer (not, for example, a refused login for the second
       * one), or none of them wrote. The SDK gives the connection back before it
       * reports an error, so the count is complete. For a later batch of
       * insertMany, `earlier` batches were sent before it.
       */
      coveredBy: (refusal: unknown, earlier = 0) =>
        own.sent <= earlier ||
        (own.sent === earlier + 1 && own.connected) ||
        hasNoWritesLabel(refusal),
      onlyOneSent: () => own.sent <= 1 && own.connected,
      sentAfter: (earlier: number) => own.sent > earlier,
    };
  }

  private async sendWrite<T>(notSent: string, write: () => Promise<T>) {
    const requests = this.countRequests();
    try {
      return await requests.run(write);
    } catch (error) {
      if (requests.nothingSent())
        throw new MutationNotExecutedError(
          `${notSent} ${unsentReason(error)}`,
          error,
        );
      if (!isServerReportedQueryError(error)) throw error;
      if (!requests.coveredBy(error))
        throw Object.assign(
          new Error(
            `The first attempt got no clear answer and may have been applied. Refresh and check before you repeat the change. The next attempt failed: ${errorMessage(error)}`,
            { cause: error },
          ),
          { executionState: "unknown" as const },
        );
      throw new MutationNotExecutedError(errorMessage(error), error);
    }
  }

  private watchTopology(client: MongoClient): void {
    this.countedClients.add(client);
    // Both events come in the context of the operation that sends the request.
    // One that got no connection sends nothing and gives none back.
    client.on("connectionCheckOutStarted", () => {
      const own = this.requests.getStore();
      if (own) own.connected = false;
    });
    client.on("connectionCheckedIn", () => {
      const own = this.requests.getStore();
      if (!own) return;
      own.sent += 1;
      own.connected = true;
    });
    client.on("topologyDescriptionChanged", (event) => {
      if (this.client !== client || !this.connected) return;
      const topology = lostTopology(event.newDescription.servers);
      if (topology === undefined) return;
      this.connectionLoss.report(
        new ConnectionLossError(
          topology.loss.summary,
          connectionLossDetail(topology.error),
          { cause: topology.error, confirmed: topology.loss.confirmed },
        ),
      );
    });
  }

  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw new DOMException(
        "MongoDB connection attempt cancelled",
        "AbortError",
      );
    }
  }

  async disconnect(): Promise<void> {
    this.connectionEpoch += 1;
    this.connectionAbortController?.abort();
    this.connectionAbortController = undefined;
    const client = this.client;
    this.client = null;
    this.connected = false;
    if (!client) return;
    // Running operations are interrupted at once, but close() also ends the
    // server's sessions, which on a dead network takes until the SDK's connect
    // timeout (30 s). It finishes that in the background.
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        client.close(),
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, MONGO_CLOSE_ANSWER_MS);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  async recycleConnectionAfterTimeout(_context?: {
    timeoutKind?: "connection" | "dbOperation";
    operationName?: string;
  }): Promise<void> {
    if (this.timeoutRecoveryInFlight) {
      await this.timeoutRecoveryInFlight;
      return;
    }

    const recover = async () => {
      const wasConnected = this.isConnected();
      try {
        await this.disconnect();
      } catch {}

      if (wasConnected) {
        try {
          await this.connect();
        } catch {}
      }
    };

    this.timeoutRecoveryInFlight = recover().finally(() => {
      this.timeoutRecoveryInFlight = null;
    });

    await this.timeoutRecoveryInFlight;
  }

  isConnected(): boolean {
    return this.connected;
  }

  onDidLoseConnection(listener: ConnectionLossListener): DriverSubscription {
    return this.connectionLoss.subscribe(listener);
  }

  getEntityManifest(): DriverEntityManifest {
    return MONGODB_ENTITY_MANIFEST;
  }

  getCapabilities() {
    return {
      tabularRead: "nosql" as const,
      queryMode: "text" as const,
      supportsMutations: true,
      rejectsUnknownMutationColumn: (name: string) =>
        !isUnsupportedMongoTableField(name),
      unsupportedMutationColumnMessage: (name: string) =>
        isUnsupportedMongoTableField(name)
          ? unsupportedMongoTableFieldMessage(name)
          : undefined,
      readOnlyQueryGuard: decideMongoReadOnlyQuery,
      schemaMutationGuard: (_queryText: string) => true,
      editorPresentation: {
        formatOnOpen: false,
        editorLanguage: "javascript" as const,
      },
    };
  }

  async listDatabases(): Promise<DatabaseInfoList> {
    try {
      const admin = this.requireClient().db().admin();
      const dbs = await admin.listDatabases(getMetadataSdkOptions());
      return dbs.databases.map((database) => ({
        name: database.name,
        schemas: [],
      }));
    } catch {
      return Object.assign(
        [{ name: this.defaultDatabaseName(), schemas: [] }],
        { truncated: true },
      );
    }
  }

  async listSchemas(database: string): Promise<SchemaInfo[]> {
    return [{ name: database || this.defaultDatabaseName() }];
  }

  async listObjects(database: string): Promise<TableInfo[]> {
    const db = this.requireDb(database);
    const collections = await db
      .listCollections(
        {},
        { ...MONGO_AUTHORIZED_COLLECTION_NAMES, ...getMetadataSdkOptions() },
      )
      .toArray();
    return collections
      .filter((collection) => !this.isSystemNamespace(collection.name))
      .map((collection) => ({
        schema: database || this.defaultDatabaseName(),
        name: collection.name,
        type: collection.type === "view" ? "view" : "table",
      }));
  }

  async describeTable(
    database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    // The bulk schema (autocomplete, tree) lists a collection whose sample
    // the read budget refuses without its fields; describeColumns still fails.
    const columns = await this.describeSchemaColumns(
      database,
      table,
      MONGODB_SCHEMA_SAMPLE_LIMIT,
    ).catch((error: unknown) => {
      if (isRequestRefusal(error)) return [];
      throw error;
    });
    return columns.map((column) => ({
      name: column.name,
      type: column.type,
      nullable: column.nullable,
      defaultValue:
        column.isPrimaryKey && column.nativeType === "objectId"
          ? "ObjectId()"
          : undefined,
      isPrimaryKey: column.isPrimaryKey,
      primaryKeyOrdinal: column.primaryKeyOrdinal,
      isForeignKey: false,
    }));
  }

  async describeColumns(
    database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    const columns = await this.describeSchemaColumns(
      database,
      table,
      MONGODB_SCHEMA_SAMPLE_LIMIT,
    );
    return columns.map((column) => ({
      ...column,
      defaultValue:
        column.isPrimaryKey && column.nativeType === "objectId"
          ? "ObjectId()"
          : undefined,
    }));
  }

  async getIndexes(
    database: string,
    _schema: string,
    table: string,
  ): Promise<IndexMeta[]> {
    const indexes = await this.requireDb(database)
      .collection(table)
      .indexes({ ...getMetadataSdkOptions(), ...MONGO_NATIVE_BSON_OPTIONS });
    return indexes.map((index) => {
      const options = Object.fromEntries(
        Object.entries(index)
          .filter(
            ([key, value]) =>
              !MONGO_DESCRIBED_INDEX_FIELDS.has(key) && value !== undefined,
          )
          .map(([key, value]) => [key, toMongoTypedJson(value)]),
      );
      return {
        name: index.name ?? "index",
        columns: Object.keys(index.key),
        unique: Boolean(index.unique) || index.name === "_id_",
        primary: index.name === "_id_",
        ...(index.partialFilterExpression
          ? {
              partial: true,
              predicate: JSON.stringify(
                toMongoTypedJson(index.partialFilterExpression),
              ),
            }
          : {}),
        ...(Object.keys(options).length > 0 ? { options } : {}),
      };
    });
  }

  getForeignKeys = MONGODB_UNSUPPORTED_METADATA.getForeignKeys;

  getConstraints = MONGODB_UNSUPPORTED_METADATA.getConstraints;

  getTriggers = MONGODB_UNSUPPORTED_METADATA.getTriggers;

  getConstraintDDL = MONGODB_UNSUPPORTED_METADATA.getConstraintDDL;

  async getIndexDDL(
    database: string,
    _schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    const [indexes, definition] = await Promise.all([
      this.requireDb(database)
        .collection(table)
        .indexes(getMetadataSdkOptions()),
      this.getCollectionDefinition(database, table).catch(() => undefined),
    ]);
    const index = indexes.find((entry) => entry.name === indexName);
    if (!index) {
      throw new Error(`Index "${indexName}" not found`);
    }
    return this.formatIndexDDL(
      database,
      table,
      index,
      definition?.options.collation !== undefined,
    );
  }

  private formatIndexDDL(
    database: string,
    table: string,
    index: Document,
    collectionHasCollation: boolean,
  ): string {
    const rawKey =
      index.key && typeof index.key === "object" && !Array.isArray(index.key)
        ? index.key
        : {};
    const weights: unknown = index.weights;
    const key =
      rawKey._fts === "text" && weights && typeof weights === "object"
        ? Object.fromEntries(
            Object.entries(rawKey).flatMap(([field, direction]) =>
              field === "_fts"
                ? Object.keys(weights).map((name) => [name, "text"])
                : field === "_ftsx"
                  ? []
                  : [[field, direction]],
            ),
          )
        : rawKey;
    const options = Object.fromEntries(
      Object.entries(index as Record<string, unknown>).filter(
        ([keyName, value]) => {
          if (
            keyName === "key" ||
            keyName === "v" ||
            keyName === "ns" ||
            keyName === "background"
          ) {
            return false;
          }

          return value !== undefined && value !== false;
        },
      ),
    );
    // The server lists no collation for a simple one, but a new index without
    // one takes the collection's.
    if (
      collectionHasCollation &&
      options.collation === undefined &&
      index.clustered !== true
    ) {
      options.collation = { locale: "simple" };
    }
    const collectionRef = `${this.buildDbRef(database)}.getCollection(${JSON.stringify(table)})`;

    return `${collectionRef}.createIndex(\n  ${this.serializeMongosh(key)},\n  ${this.serializeMongosh(options)}\n);`;
  }

  getTriggerDDL = MONGODB_UNSUPPORTED_METADATA.getTriggerDDL;

  async getCreateTableDDL(
    database: string,
    _schema: string,
    table: string,
  ): Promise<string> {
    const collection = await this.getCollectionDefinition(database, table);
    const dbRef = this.buildDbRef(database);

    if (collection.type === "view") {
      const viewOn =
        typeof collection.options.viewOn === "string"
          ? collection.options.viewOn
          : table;
      const pipeline = Array.isArray(collection.options.pipeline)
        ? collection.options.pipeline
        : [];
      const viewOptions = Object.fromEntries(
        Object.entries(collection.options).filter(
          ([key]) => key !== "viewOn" && key !== "pipeline",
        ),
      );
      const args = [
        JSON.stringify(table),
        JSON.stringify(viewOn),
        this.serializeMongosh(pipeline),
      ];
      if (Object.keys(viewOptions).length > 0) {
        args.push(this.serializeMongosh(viewOptions));
      }

      return `${dbRef}.createView(\n  ${args.join(",\n  ")}\n);`;
    }

    const create =
      Object.keys(collection.options).length === 0
        ? `${dbRef}.createCollection(${JSON.stringify(table)});`
        : `${dbRef}.createCollection(\n  ${JSON.stringify(table)},\n  ${this.serializeMongosh(collection.options)}\n);`;
    try {
      const indexes = await this.requireDb(database)
        .collection(table)
        .indexes(getMetadataSdkOptions());
      return [
        create,
        ...indexes
          .filter(({ name }) => name !== "_id_")
          .map((index) =>
            this.formatIndexDDL(
              database,
              table,
              index,
              collection.options.collation !== undefined,
            ),
          ),
      ].join("\n\n");
    } catch (error) {
      if (!(error instanceof MongoServerError) || mongoErrorCode(error) !== 13)
        throw error;
      return `${create}\n\n// Index definitions unavailable: permission to list indexes is required.`;
    }
  }

  getObjectDefinition = MONGODB_UNSUPPORTED_METADATA.getObjectDefinition;

  getRoutineDefinition = MONGODB_UNSUPPORTED_METADATA.getRoutineDefinition;

  async query(
    sql: string,
    _params?: unknown[],
    options?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    throwIfQueryCancelled(options);
    const trimmed = normalizeMongoshQueryText(sql);

    if (trimmed.length === 0) {
      return { columns: [], rows: [], rowCount: 0, executionTimeMs: 0 };
    }

    const startedAt = Date.now();
    const readOnlyQuery =
      options?.readOnly === true || this.config.readOnly === true;
    let operations: ReturnType<typeof parseMongoshOperations>;
    try {
      operations = parseMongoshOperations(trimmed);
      for (const operation of operations) {
        try {
          validateMongoshOperation(operation);
        } catch (error) {
          // Our own text about the request, so MCP may show it.
          throw error instanceof Error ? markRequestRefusal(error) : error;
        }
      }
      if (readOnlyQuery && !operations.every(isReadOnlyMongoOperation)) {
        throw new Error(MONGODB_READ_ONLY_QUERY_REASON);
      }
    } catch (error) {
      throw markQueryNotSent(error);
    }

    const counts: ReturnType<typeof this.countRequests>[] = [];
    const nothingSent = () => counts.every((count) => count.nothingSent());
    const executeOperation = async (
      operation: MongoshOperation,
      requests: ReturnType<typeof this.countRequests>,
      rowBudget = MONGODB_QUERY_HARD_CAP,
    ): Promise<QueryResult> => {
      throwIfQueryCancelled(options);
      const timeoutMS = getQueryRemainingTimeoutMs(options);
      const sdkOptions = {
        ...(options?.signal ? { signal: options.signal } : {}),
        ...(timeoutMS !== undefined ? { timeoutMS } : {}),
      };
      const sdkArgs =
        Object.keys(sdkOptions).length > 0
          ? ([sdkOptions] as const)
          : ([] as const);
      const { dbName, collName, op, args: opArgs, chainOps } = operation;
      const withOwnMaxTimeMS = async <T>(
        run: (sdk: MongoSdkOptions) => Promise<T>,
      ): Promise<T> => {
        const connectionTimeoutMS = this.requireDb(dbName).timeoutMS;
        const limit = Math.min(
          timeoutMS ?? Infinity,
          connectionTimeoutMS !== undefined && connectionTimeoutMS > 0
            ? connectionTimeoutMS
            : Infinity,
        );
        if (!Number.isFinite(limit)) return run(sdkOptions);
        const expiry = new AbortController();
        const timer = setTimeout(
          () =>
            expiry.abort(
              new MongoOperationTimeoutError(`Timed out after ${limit}ms`),
            ),
          limit,
        );
        try {
          return await run({
            signal: options?.signal
              ? AbortSignal.any([options.signal, expiry.signal])
              : expiry.signal,
            timeoutMS: 0,
          });
        } finally {
          clearTimeout(timer);
        }
      };
      const runRawCommand = async (command: Document) => {
        const commandName = Object.keys(command)[0]?.toLowerCase();
        const send = (sdk: MongoSdkOptions) =>
          readOnlyQuery && opensMongoCursor(command)
            ? this.readFirstCursorBatch(dbName, command, sdk.timeoutMS, {
                signal: sdk.signal,
              })
            : this.requireDb(dbName).command(command, {
                ...sdk,
                ...MONGO_EXPORT_BSON_OPTIONS,
              });
        let reply: Document;
        try {
          reply = Object.hasOwn(command, "maxTimeMS")
            ? await withOwnMaxTimeMS(send)
            : await send(sdkOptions);
        } catch (error) {
          const response =
            error instanceof MongoWriteConcernError
              ? error.result
              : error instanceof MongoOperationTimeoutError &&
                  error.cause instanceof MongoServerError
                ? error.cause.errorResponse
                : undefined;
          if (!response) throw error;
          const failure = this.buildMongoCommandQueryResult(
            commandName,
            response,
            startedAt,
            false,
            options?.omitRawWriteDiagnostics,
          );
          if (failure.error === undefined) throw error;
          return failure;
        }
        if (
          ["insert", "update", "delete", "bulkwrite"].includes(commandName) &&
          mongoReplyInteger(command.writeConcern?.w) === 0
        ) {
          return mongoUnacknowledgedWrite(startedAt);
        }
        const result = this.buildMongoCommandQueryResult(
          commandName,
          decodeMongoExportCommand(reply),
          startedAt,
          true,
          options?.omitRawWriteDiagnostics,
        );
        const written =
          result.error === undefined || result.writeReport !== undefined
            ? mongoRawWriteCount(commandName, reply)
            : undefined;
        const completed =
          written === undefined ? result : { ...result, affectedRows: written };
        const effect =
          result.error === undefined
            ? mongoCommandWriteEffect(commandName, reply)
            : undefined;
        if (effect) mongoReplyWriteEffects.set(completed, effect);
        return completed;
      };

      const limitOp = chainOps.filter((chain) => chain.op === "limit").at(-1);
      const explicitLimit = limitOp?.args[0] as number | undefined;
      const resultLimit = Math.min(
        rowBudget,
        op === "findOne"
          ? 1
          : explicitLimit === 0
            ? MONGODB_QUERY_HARD_CAP
            : (explicitLimit ??
              options?.sampleRows ??
              MONGODB_DEFAULT_SAMPLE_ROWS),
      );
      const defaultSampleLimit =
        op !== "findOne" &&
        explicitLimit === undefined &&
        options?.sampleRows === undefined &&
        rowBudget > MONGODB_DEFAULT_SAMPLE_ROWS;
      const markDefaultCut = (result: QueryResult): QueryResult =>
        defaultSampleLimit && result.truncated === true
          ? { ...result, truncatedAtDefaultLimit: true }
          : result;
      const fetchLimit = Math.min(
        resultLimit + 1,
        op === "findOne"
          ? 1
          : explicitLimit === undefined || explicitLimit === 0
            ? Infinity
            : explicitLimit,
      );
      const skipOp = chainOps.filter((c) => c.op === "skip").at(-1);
      const skip =
        typeof skipOp?.args[0] === "number" && Number.isFinite(skipOp.args[0])
          ? Math.max(0, Math.floor(skipOp.args[0]))
          : 0;

      const dbHandlers: Record<string, () => Promise<QueryResult>> = {
        getCollectionNames: async () => {
          const limit = Math.min(
            rowBudget,
            options?.sampleRows ?? MONGODB_QUERY_HARD_CAP,
          );
          const cursor = this.requireDb(dbName).listCollections(
            {},
            {
              ...MONGO_AUTHORIZED_COLLECTION_NAMES,
              ...sdkOptions,
              batchSize: Math.min(limit + 1, 1000),
            },
          );
          const collections: { name: string }[] = [];
          // The SDK async iterator closes the cursor on break.
          for await (const { name } of cursor) {
            collections.push({ name });
            if (collections.length > limit) break;
          }
          return this.buildMongoDocumentRowsQueryResult(
            collections,
            startedAt,
            limit,
          );
        },
        runCommand: async () => {
          const cmd = this.normalizeFilterCriteria(
            opArgs[0] as Record<string, unknown>,
          );
          return runRawCommand(cmd);
        },
        createCollection: async () => {
          const name = String(opArgs[0]);
          const result = await runRawCommand({
            create: name,
            ...(opArgs[1] as Record<string, unknown> | undefined),
          });
          if (result.error !== undefined) return result;
          return this.buildMongoSingleRowQueryResult(
            { ok: 1, name, type: "collection" },
            startedAt,
          );
        },
        createView: async () => {
          const name = String(opArgs[0]);
          const viewOn = String(opArgs[1]);
          const pipeline = opArgs[2] as Record<string, unknown>[];
          const result = await runRawCommand({
            create: name,
            viewOn,
            pipeline,
            ...(opArgs[3] as Record<string, unknown> | undefined),
          });
          if (result.error !== undefined) return result;
          return this.buildMongoSingleRowQueryResult(
            { ok: 1, name, type: "view", viewOn },
            startedAt,
          );
        },
      };

      const dbHandler = dbHandlers[op];
      if (dbHandler) {
        return dbHandler();
      }

      if (!collName) {
        throw new Error(`Collection name is required for operation "${op}"`);
      }

      const mongoCollection = this.requireDb(dbName).collection(collName);
      const normalizeCriteria = (index = 0): Record<string, unknown> =>
        this.normalizeFilterCriteria(
          (opArgs[index] as Record<string, unknown>) ?? {},
        );
      const requestedHelperOptions = MONGO_READ_HELPER_OPTION_KEYS.has(op)
        ? ((opArgs[mongoReadHelperOptionIndex(op)] as
            | Record<string, unknown>
            | undefined) ?? {})
        : {};
      const helperOptions = requestedHelperOptions;
      const withHelperSdkOptions = <T>(
        run: (sdk: MongoSdkOptions) => Promise<T>,
      ): Promise<T> =>
        Object.hasOwn(helperOptions, "maxTimeMS")
          ? withOwnMaxTimeMS(run)
          : run(sdkOptions);
      const findDocuments = (limitValue: number) =>
        withHelperSdkOptions((sdk) => {
          const projectionArg = opArgs[1];
          const projection = projectionArg
            ? this.normalizeCriteria(projectionArg as Record<string, unknown>)
            : undefined;
          const findOptions: FindOptions = {
            ...(projection !== undefined ? { projection } : {}),
            ...sdk,
            ...helperOptions,
            ...MONGO_EXPORT_BSON_OPTIONS,
          };
          let cursor = mongoCollection.find(normalizeCriteria(), findOptions);
          for (const chain of chainOps) {
            if (chain.op === "sort") {
              const sort = chain.args[0];
              cursor = cursor.sort(sort as NonNullable<FindOptions["sort"]>);
            }
          }
          return readMongoExportCursor(
            cursor.skip(skip).limit(limitValue),
            mongoCollection.bsonOptions?.enableUtf8Validation,
            sdk.signal,
          );
        });
      const runUpdate = async (single: boolean) => {
        const update = opArgs[1] as Record<string, unknown>;
        return single
          ? mongoCollection.updateOne(normalizeCriteria(), update, ...sdkArgs)
          : mongoCollection.updateMany(normalizeCriteria(), update, ...sdkArgs);
      };
      const runDelete = async (single: boolean) =>
        single
          ? mongoCollection.deleteOne(normalizeCriteria(), ...sdkArgs)
          : mongoCollection.deleteMany(normalizeCriteria(), ...sdkArgs);
      const stoppedAtWriteError = (error: unknown): QueryResult | undefined => {
        if (
          !(error instanceof MongoServerError) ||
          error instanceof MongoWriteConcernError ||
          typeof (error as { index?: unknown }).index !== "number" ||
          !isServerReportedQueryError(error)
        )
          return undefined;
        const response = (error.errorResponse ?? error) as Document;
        const nModified = mongoReplyInteger(response.nModified);
        const status = mongoWriteEffect(
          op === "deleteMany"
            ? [mongoReplyInteger(response.n)]
            : nModified === undefined
              ? []
              : [
                  nModified,
                  Array.isArray(response.upserted)
                    ? response.upserted.length
                    : 0,
                ],
        );
        return withReportedQueryError(
          {
            columns: [],
            rows: [],
            rowCount: 0,
            executionTimeMs: Date.now() - startedAt,
            affectedRowsUnknown: true,
            error: `The server reported a write error (code ${mongoErrorCode(error) ?? "unknown"}): ${errorMessage(error)}`,
            serverReportedError: true,
            writeReport: {
              status,
              summary:
                status === "unknown"
                  ? `MongoDB stopped ${op} at a write error. Documents it changed before the error, if any, stay changed; the server's error does not say whether there were any.`
                  : status === "failed"
                    ? `MongoDB stopped ${op} at a write error; its counts say that nothing of it took effect.`
                    : `MongoDB stopped ${op} at a write error. Documents it changed before the error stay changed, as its counts say.`,
              itemErrors: mongoWriteItemErrors([error.errorResponse ?? error]),
            },
          },
          error,
        );
      };

      const collectionHandlers: Record<string, () => Promise<QueryResult>> = {
        drop: async () => {
          const result = await runRawCommand({ drop: collName });
          if (mongoReplyWriteEffects.get(result) !== "unchanged") return result;
          const missing: QueryResult = {
            ...result,
            warnings: [
              ...(result.warnings ?? []),
              `MongoDB answered ok without dropping anything: collection "${collName}" did not exist.`,
            ],
          };
          mongoReplyWriteEffects.set(missing, "unchanged");
          return missing;
        },
        find: async () =>
          markDefaultCut(
            this.buildMongoDocumentRowsQueryResult(
              await findDocuments(fetchLimit),
              startedAt,
              resultLimit,
            ),
          ),
        findOne: async () =>
          this.buildMongoDocumentRowsQueryResult(
            await findDocuments(1),
            startedAt,
            resultLimit,
          ),
        countDocuments: async () => {
          const count = await withHelperSdkOptions((sdk) => {
            const countOptions = { ...sdk, ...helperOptions };
            return Object.keys(countOptions).length > 0
              ? mongoCollection.countDocuments(
                  normalizeCriteria(),
                  countOptions,
                )
              : mongoCollection.countDocuments(normalizeCriteria());
          });
          return this.buildMongoSingleRowQueryResult({ count }, startedAt);
        },
        insertOne: async () => {
          const doc = opArgs[0] as Record<string, unknown>;
          const result = await mongoCollection.insertOne(doc, ...sdkArgs);
          const row = this.buildMongoSingleRowQueryResult(
            {
              acknowledged: result.acknowledged,
              insertedId: String(result.insertedId),
            },
            startedAt,
            result.acknowledged === false ? undefined : 1,
          );
          if (result.acknowledged !== false) return row;
          const { affectedRowsUnknown, writeReport } =
            mongoUnacknowledgedWrite(startedAt);
          return { ...row, affectedRowsUnknown, writeReport };
        },
        insertMany: async () => {
          const docs = opArgs[0] as Record<string, unknown>[];
          let result: Awaited<ReturnType<typeof mongoCollection.insertMany>>;
          try {
            result = await mongoCollection.insertMany(docs, ...sdkArgs);
          } catch (error) {
            if (nothingSent()) throw error;
            if (isMongoBulkTransportFailure(error)) {
              const inserted =
                error instanceof MongoBulkWriteError
                  ? mongoConfirmedBulkInserts(error)
                  : 0;
              const confirmed = inserted > 0;
              const summary = `MongoDB could not confirm the bulk insert outcome.${confirmed ? ` Server replies confirmed ${inserted} inserted document(s); the total is unknown.` : ""}`;
              return {
                columns: [],
                rows: [],
                rowCount: 0,
                executionTimeMs: Date.now() - startedAt,
                affectedRowsUnknown: true,
                error: summary,
                writeReport: {
                  status: confirmed ? "partial" : "unknown",
                  summary,
                  ...(confirmed
                    ? { counts: { confirmedInsertedCount: inserted } }
                    : {}),
                },
              };
            }
            const writeErrors =
              error instanceof MongoBulkWriteError
                ? [error.writeErrors].flat()
                : [];
            if (
              !(error instanceof MongoBulkWriteError) ||
              error.err !== undefined ||
              error.result?.getWriteConcernError?.() !== undefined
            ) {
              throw error;
            }
            // The error is about the last batch only. Earlier ones are counted.
            const earlier = requests.onlyOneSent()
              ? 0
              : mongoBatchesBefore(
                  mongoCollection,
                  docs,
                  mongoReplyInteger(writeErrors[0]?.index) ??
                    mongoConfirmedBulkInserts(error),
                );
            const covered = requests.coveredBy(error, earlier);
            if (writeErrors.length === 0 || !covered) {
              const confirmed = mongoConfirmedBulkInserts(error);
              if (confirmed === 0 && writeErrors.length === 0) throw error;
              const exact =
                covered &&
                (!requests.sentAfter(earlier) ||
                  hasNoWritesLabel(error) ||
                  isMongoParseRefusal(error));
              const inserted = exact
                ? ` It inserted ${confirmed} document(s) before that.`
                : confirmed > 0
                  ? ` Its replies confirmed ${confirmed} inserted document(s); the total is unknown.`
                  : " The number of inserted documents is unknown.";
              const code = writeErrors[0]?.code ?? mongoErrorCode(error);
              return withReportedQueryError<QueryResult>(
                {
                  columns: [],
                  rows: [],
                  rowCount: 0,
                  executionTimeMs: Date.now() - startedAt,
                  ...(exact
                    ? { affectedRows: confirmed }
                    : { affectedRowsUnknown: true }),
                  error: `The server reported an error (code ${mongoReplyInteger(code) ?? "unknown"}): ${writeErrors[0]?.errmsg ?? errorMessage(error)}.${inserted}`,
                  serverReportedError: true,
                  writeReport: {
                    status: confirmed > 0 ? "partial" : "unknown",
                    summary: `${
                      exact
                        ? "MongoDB refused a later request of insertMany as a whole."
                        : covered
                          ? "MongoDB stopped insertMany at an error that does not say whether the last request wrote anything."
                          : "The first attempt of a request of insertMany got no clear answer, and the next one failed. The first one may have taken effect."
                    }${inserted}`,
                    ...(exact
                      ? { counts: { insertedCount: confirmed } }
                      : confirmed > 0
                        ? { counts: { confirmedInsertedCount: confirmed } }
                        : {}),
                    ...(writeErrors.length > 0
                      ? { itemErrors: mongoWriteItemErrors(writeErrors) }
                      : {}),
                  },
                },
                error,
              );
            }
            const inserted = error.result?.insertedCount;
            return {
              ...this.buildMongoSingleRowQueryResult(
                {
                  acknowledged: true,
                  insertedCount: inserted,
                  writeErrors: writeErrors.length,
                },
                startedAt,
                inserted,
              ),
              error: `The server reported ${writeErrors.length} write error(s) (code ${mongoReplyInteger(writeErrors[0]?.code) ?? "unknown"}): ${writeErrors[0]?.errmsg ?? errorMessage(error)}. It inserted ${inserted ?? "an unknown number of"} document(s).`,
              serverReportedError: true,
              writeReport: mongoWriteReport(
                writeErrors,
                writeErrors.length,
                { insertedCount: mongoReplyInteger(inserted) },
                [mongoReplyInteger(inserted)],
              ),
            };
          }
          if (result.acknowledged === false)
            return mongoUnacknowledgedWrite(startedAt);
          return this.buildMongoSingleRowQueryResult(
            {
              acknowledged: result.acknowledged,
              insertedCount: result.insertedCount,
            },
            startedAt,
            result.insertedCount,
          );
        },
        updateOne: async () => {
          const result = await runUpdate(true);
          if (result.acknowledged === false)
            return mongoUnacknowledgedWrite(startedAt);
          return this.buildMongoSingleRowQueryResult(
            {
              matchedCount: result.matchedCount,
              modifiedCount: result.modifiedCount,
            },
            startedAt,
            result.modifiedCount,
          );
        },
        updateMany: async () => {
          let result: Awaited<ReturnType<typeof runUpdate>>;
          try {
            result = await runUpdate(false);
          } catch (error) {
            const stopped = stoppedAtWriteError(error);
            if (stopped) return stopped;
            throw error;
          }
          if (result.acknowledged === false)
            return mongoUnacknowledgedWrite(startedAt);
          return this.buildMongoSingleRowQueryResult(
            {
              matchedCount: result.matchedCount,
              modifiedCount: result.modifiedCount,
            },
            startedAt,
            result.modifiedCount,
          );
        },
        deleteOne: async () => {
          const result = await runDelete(true);
          if (result.acknowledged === false)
            return mongoUnacknowledgedWrite(startedAt);
          return this.buildMongoSingleRowQueryResult(
            { deletedCount: result.deletedCount },
            startedAt,
            result.deletedCount,
          );
        },
        deleteMany: async () => {
          let result: Awaited<ReturnType<typeof runDelete>>;
          try {
            result = await runDelete(false);
          } catch (error) {
            const stopped = stoppedAtWriteError(error);
            if (stopped) return stopped;
            throw error;
          }
          if (result.acknowledged === false)
            return mongoUnacknowledgedWrite(startedAt);
          return this.buildMongoSingleRowQueryResult(
            { deletedCount: result.deletedCount },
            startedAt,
            result.deletedCount,
          );
        },
        aggregate: async () => {
          const pipeline = opArgs[0] as Record<string, unknown>[];
          const boundedPipeline = [...pipeline];
          if (!pipelineEndsWithWriteStage(pipeline)) {
            boundedPipeline.push(...buildAggregateChainStages(chainOps), {
              $limit: fetchLimit,
            });
          }
          const docs = await withHelperSdkOptions((sdk) =>
            readMongoExportCursor(
              mongoCollection.aggregate(boundedPipeline, {
                ...sdk,
                ...helperOptions,
                ...MONGO_EXPORT_BSON_OPTIONS,
              }),
              mongoCollection.bsonOptions?.enableUtf8Validation,
              sdk.signal,
            ),
          );
          const result = this.buildMongoDocumentRowsQueryResult(
            docs,
            startedAt,
            resultLimit,
          );
          // MongoDB does not report how many documents $out or $merge wrote.
          return markDefaultCut(
            pipelineEndsWithWriteStage(pipeline)
              ? { ...result, affectedRowsUnknown: true }
              : result,
          );
        },
        createIndex: async () => {
          const key =
            opArgs[0] &&
            typeof opArgs[0] === "object" &&
            !Array.isArray(opArgs[0])
              ? (opArgs[0] as Record<string, unknown>)
              : {};
          const options =
            opArgs[1] &&
            typeof opArgs[1] === "object" &&
            !Array.isArray(opArgs[1])
              ? (opArgs[1] as Record<string, unknown>)
              : undefined;
          const name = await mongoCollection.createIndex(
            key as Parameters<typeof mongoCollection.createIndex>[0],
            (sdkArgs.length > 0
              ? { ...options, ...sdkOptions }
              : options) as Parameters<typeof mongoCollection.createIndex>[1],
          );
          return this.buildMongoSingleRowQueryResult(
            { ok: 1, name },
            startedAt,
          );
        },
      };

      const collectionHandler = collectionHandlers[op];
      if (collectionHandler) {
        return collectionHandler();
      }

      throw new Error(
        `Unsupported mongosh operation: "${op}".\n\nSupported: find, findOne, countDocuments, insertOne, insertMany, updateOne, updateMany, deleteOne, deleteMany, aggregate, runCommand, adminCommand, createCollection, createView, createIndex, drop`,
      );
    };

    const runOperation = async (
      operation: MongoshOperation,
      availableSlots?: number,
    ): Promise<QueryResult> => {
      const requests = this.countRequests();
      counts.push(requests);
      try {
        return await requests.run(() =>
          executeOperation(operation, requests, availableSlots),
        );
      } catch (error) {
        if (nothingSent())
          throw markQueryNotSent(
            isMongoWithoutConnection(error)
              ? new Error(
                  `The statement was not sent. ${unsentReason(error)}`,
                  {
                    cause: error,
                  },
                )
              : error,
          );
        if (
          !isReadOnlyMongoOperation(operation) &&
          isServerReportedQueryError(error) &&
          !requests.coveredBy(error)
        )
          return mongoUnknownAfterServerError(
            error,
            operation,
            startedAt,
            `The first attempt of ${operation.op} got no clear answer, and the next one failed. The first one may have taken effect.`,
          );
        markMongoNoEffect(error, operation);
        if (
          isServerReportedQueryError(error) &&
          queryNoEffectReason(error) === undefined
        ) {
          return mongoUnknownAfterServerError(error, operation, startedAt);
        }
        throw error;
      }
    };

    const readOnlyScript = operations.every(isReadOnlyMongoOperation);
    if (operations.length === 1) {
      // These cursors request their own overflow document. Keep the default
      // sample of 100 for unsized find/aggregate and never cap a write pipeline.
      const result = await runOperation(
        operations[0],
        readOnlyScript
          ? Math.min(
              MONGODB_QUERY_HARD_CAP,
              options?.hardCap ?? MONGODB_QUERY_HARD_CAP,
              options?.sampleRows ?? MONGODB_QUERY_HARD_CAP,
            )
          : undefined,
      );
      if (result.error === undefined || result.affectedRowsUnknown !== true)
        throwIfQueryCancelled(options);
      else options?.signal?.throwIfAborted();
      // A cut read does not know how many rows the query would return.
      return readOnlyScript && result.truncated !== true
        ? { ...result, rowCountKind: "returned" }
        : result;
    }

    const rawRows: Record<string, unknown>[] = [];
    const exportDocuments: (Record<string, unknown> | undefined)[] = [];
    const categoriesByColumn = new Map<string, (TypeCategory | null)[]>();
    let affectedRows = 0;
    let sawAffectedRows = false;
    let affectedRowsUnknown = false;
    let totalRowCount = 0;
    let truncated = false;
    let onlyDefaultCuts = true;
    let partialError: string | undefined;
    let partialErrorReportedByServer = false;
    let failedStatement: number | undefined;
    let completedWrite = false;
    let definiteWrite = false;
    let unknownWrite = false;
    let uncountedWrite = false;
    const unknownEffects: number[] = [];
    let scriptError: unknown;
    const reports: QueryWriteReport[] = [];
    const statementRows: number[] = [];
    const statementTruncated: boolean[] = [];
    const statementReports: NonNullable<QueryWriteReport["statements"]> = [];
    const recordReport = (number: number, report: QueryWriteReport) => {
      statementReports.push({
        statement: number,
        status: report.status,
        ...(report.counts ? { counts: report.counts } : {}),
      });
      reports.push({
        ...report,
        summary: `Statement ${number}: ${report.summary}`,
        itemErrors: report.itemErrors?.map((item) => ({
          ...item,
          statement: number,
        })),
      });
      unknownWrite ||= report.status === "unknown";
      definiteWrite ||= report.status === "partial";
    };
    const total = operations.length;

    for (const [index, operation] of operations.entries()) {
      const availableSlots = MONGODB_QUERY_HARD_CAP - rawRows.length;
      const statement = `statement ${index + 1} of ${total}`;
      let result: QueryResult;
      try {
        result = await runOperation(operation, availableSlots);
      } catch (error: unknown) {
        if (isQueryNotSent(error)) throw error;
        const aborted = isQueryAbort(error, options?.signal);
        if (
          !completedWrite &&
          !isServerReportedQueryError(error) &&
          (index === 0 || aborted || !isReadOnlyMongoOperation(operation))
        )
          throw error;
        scriptError = error;
        partialErrorReportedByServer =
          !aborted && isServerReportedQueryError(error);
        failedStatement = index + 1;
        const failure = aborted
          ? "was cancelled"
          : `failed: ${errorMessage(error)}`;
        const effect = isReadOnlyMongoOperation(operation)
          ? ""
          : queryNoEffectReason(error) !== undefined && !aborted
            ? ` Nothing of statement ${index + 1} took effect.`
            : ` The outcome of statement ${index + 1} is unknown.`;
        partialError = `MongoDB ${statement} ${failure}.${index > 0 ? " Earlier statements completed." : ""}${effect}${!options?.retainScriptFailure && index + 1 < total ? " Later statements were not run." : ""}`;
        recordReport(index + 1, {
          status:
            (partialErrorReportedByServer &&
              queryNoEffectReason(error) !== undefined) ||
            isReadOnlyMongoOperation(operation)
              ? "failed"
              : "unknown",
          summary: `MongoDB ${partialErrorReportedByServer ? "reported a server error" : "did not confirm completion"}.`,
        });
        break;
      }
      completedWrite ||= !isReadOnlyMongoOperation(operation);
      affectedRowsUnknown ||= result.affectedRowsUnknown === true;
      if (result.writeReport) {
        recordReport(index + 1, result.writeReport);
        uncountedWrite ||=
          result.writeReport.status === "partial" &&
          result.affectedRows === undefined;
      } else if (result.error !== undefined) {
        recordReport(index + 1, {
          status: result.serverReportedError ? "failed" : "unknown",
          summary: result.serverReportedError
            ? "MongoDB reported a server error."
            : "MongoDB did not confirm what took effect.",
        });
      } else if (!isReadOnlyMongoOperation(operation)) {
        const effect =
          typeof result.affectedRows === "number"
            ? result.affectedRows > 0
              ? "changed"
              : "unchanged"
            : mongoReplyWriteEffects.get(result);
        definiteWrite ||= effect === "changed";
        if (effect === undefined) unknownEffects.push(index + 1);
        uncountedWrite ||= result.affectedRows === undefined;
        statementReports.push({
          statement: index + 1,
          status: "applied",
          ...(result.affectedRows !== undefined
            ? { counts: { affectedRows: result.affectedRows } }
            : {}),
        });
      }
      try {
        throwIfQueryCancelled(options);
      } catch (error: unknown) {
        if (!completedWrite) throw error;
        partialError = `MongoDB script was cancelled after ${statement}. Statements 1 to ${index + 1} completed${index + 1 < total ? "; later statements were not run" : ""}.`;
      }
      const mappedRows = this.mapQueryResultRowsToObjects(result);
      totalRowCount += mappedRows.length;
      const statementCut =
        result.truncated === true || mappedRows.length > availableSlots;
      truncated ||= statementCut;
      if (statementCut)
        onlyDefaultCuts &&=
          result.truncatedAtDefaultLimit === true &&
          mappedRows.length <= availableSlots;
      statementRows.push(Math.min(mappedRows.length, availableSlots));
      statementTruncated.push(statementCut);
      if (availableSlots > 0) {
        const retainedRows = mappedRows.slice(0, availableSlots);
        rawRows.push(...retainedRows);
        retainedRows.forEach((_row, rowIndex) => {
          const exportRow = result.exportRows?.[rowIndex];
          exportDocuments.push(
            exportRow
              ? Object.fromEntries(
                  result.columns.flatMap((column, index) =>
                    Object.hasOwn(exportRow, colKey(index))
                      ? [[column, exportRow[colKey(index)]]]
                      : [],
                  ),
                )
              : undefined,
          );
        });
        result.columns.forEach((column, index) => {
          if (
            !retainedRows.some(
              (row) => Object.hasOwn(row, column) && row[column] != null,
            )
          )
            return;
          const categories = categoriesByColumn.get(column) ?? [];
          categories.push(result.columnMeta?.[index]?.category ?? null);
          categoriesByColumn.set(column, categories);
        });
      }
      if (typeof result.affectedRows === "number") {
        affectedRows += result.affectedRows;
        sawAffectedRows = true;
      }
      if (result.error !== undefined) {
        partialError = `MongoDB ${statement} failed: ${result.error}${!options?.retainScriptFailure && index + 1 < total ? " Later statements were not run." : ""}`;
        partialErrorReportedByServer = result.serverReportedError === true;
        failedStatement = index + 1;
        scriptError = reportedQueryErrorOf(result);
      }
      if (partialError !== undefined) break;
    }

    const columns = inferColumnsFromRows(rawRows, "_id").map((c) => c.name);
    const missingCells = this.queryMissingCells(rawRows, columns);
    const scriptResult: QueryResult = {
      columns,
      columnMeta: columns.map((column) =>
        mongoQueryColumnMetaFromCategories(
          categoriesByColumn.get(column) ?? [],
        ),
      ),
      rows: rawRows.map((row) => mapRowToQueryRow(row, columns)),
      ...(exportDocuments.some((document) => document !== undefined)
        ? {
            exportRows: exportDocuments.map((document) =>
              document
                ? this.mapBsonQueryExportRow(document, columns)
                : undefined,
            ),
            serializeJsonExportRow: serializeMongoJsonExportRow,
          }
        : {}),
      ...(missingCells.length ? { missingCells } : {}),
      statementRows,
      statementTruncated,
      rowCount: totalRowCount,
      affectedRows:
        sawAffectedRows && !unknownWrite && !uncountedWrite
          ? affectedRows
          : undefined,
      ...(affectedRowsUnknown ? { affectedRowsUnknown: true } : {}),
      executionTimeMs: Date.now() - startedAt,
      ...(readOnlyScript && !truncated
        ? { rowCountKind: "returned" as const }
        : {}),
      ...(truncated ? { truncated: true } : {}),
      ...(truncated && onlyDefaultCuts
        ? { truncatedAtDefaultLimit: true as const }
        : {}),
      ...(partialError !== undefined ? { error: partialError } : {}),
      ...(partialError !== undefined && partialErrorReportedByServer
        ? { serverReportedError: true }
        : {}),
      ...(failedStatement !== undefined
        ? { failedStatement: { number: failedStatement, of: total } }
        : {}),
      ...(reports.length > 0
        ? {
            writeReport: {
              status: definiteWrite
                ? "partial"
                : unknownWrite || unknownEffects.length > 0
                  ? "unknown"
                  : "failed",
              summary: `${reports.map(({ summary }) => summary).join(" ")}${failedStatement !== undefined && failedStatement < total ? " Later statements were not run." : ""}${
                !definiteWrite && unknownEffects.length > 0
                  ? unknownEffects.length === 1
                    ? ` Statement ${unknownEffects[0]} completed, but MongoDB's reply does not say whether it changed anything.`
                    : ` Statements ${unknownEffects.join(", ")} completed, but MongoDB's replies do not say whether they changed anything.`
                  : ""
              }`,
              ...(reports.some(({ counts }) => counts !== undefined)
                ? { counts: sumWriteReportCounts(reports) }
                : {}),
              itemErrors: reports
                .flatMap(({ itemErrors }) => itemErrors ?? [])
                .slice(0, MONGO_REPORTED_WRITE_ERRORS),
              statements: statementReports,
              diagnosticsTruncated: reports.some(
                ({ diagnosticsTruncated }) => diagnosticsTruncated,
              ),
            },
          }
        : {}),
    };
    return withReportedQueryError(scriptResult, scriptError);
  }

  async readTablePage(
    request: DriverTablePageRequest,
  ): Promise<DriverTablePageResult> {
    const startTime = performance.now();
    const client = this.client;
    const mongoRowMutationBlockReason = request.omitRowIdentity
      ? undefined
      : client && this.connected
        ? await this.getTableRowIdentityBlockReason(
            client,
            request.database,
            request.table,
            () => this.tablePageSdkOptions(request),
          ).catch(() => {
            // Rows can still be read; only editing them needs the check.
            this.tablePageSdkOptions(request).signal?.throwIfAborted();
            return MONGO_ROW_MUTATION_UNVERIFIED;
          })
        : MONGO_ROW_MUTATION_UNVERIFIED;
    const rowIdentity = (rows: readonly Record<string, unknown>[]) => {
      if (request.omitRowIdentity) return {};
      const reason =
        mongoRowMutationBlockReason ??
        (client !== this.client ? MONGO_ROW_MUTATION_UNVERIFIED : undefined);
      return reason
        ? { mongoRowMutationBlockReason: reason }
        : {
            mongoIdTypes: rows.map(
              (row) => this.tableRowIdTypes.get(row) ?? null,
            ),
          };
    };
    const deleteWires =
      request.observeNoSqlDelete &&
      !request.omitRowIdentity &&
      !mongoRowMutationBlockReason
        ? new WeakMap<Document, Uint8Array>()
        : undefined;
    const deleteObservations = (rows: readonly Record<string, unknown>[]) => {
      if (!deleteWires || !client || client !== this.client) return {};
      let remaining = 4 * 1024 * 1024;
      return {
        noSqlDeleteObservations: rows.map((row) => {
          const document = this.tableRowRawDocuments.get(row);
          const wire = document && deleteWires.get(document);
          const state =
            document &&
            wire &&
            observeMongoDeleteState(
              document,
              wire,
              collectionType === "timeseries",
            );
          if (!state || state.retainedBytes > remaining) return null;
          remaining -= state.retainedBytes;
          const observation = { backend: "mongodb" } as const;
          this.deleteObservationStates.set(observation, {
            state,
            client,
            database: request.database || this.defaultDatabaseName(),
            table: request.table,
          });
          return observation;
        }),
      };
    };
    let collectionType: string | undefined;
    const schemaSampleLimit = Math.max(
      100,
      Math.min(500, request.pageSize * 2),
    );
    const schemaColumns = await this.describeSchemaColumns(
      request.database,
      request.table,
      schemaSampleLimit,
      () => this.tablePageSdkOptions(request),
      MONGODB_SCHEMA_SAMPLE_LIMIT,
      (type) => {
        collectionType = type;
      },
    );
    const sampledColumns = schemaColumns.filter(
      (column) => !this.mongoExtendedSampleColumns.has(column),
    );
    assertMongoFilterSemanticsUnchanged(
      request.filters,
      request.filterColumns,
      sampledColumns,
    );
    const predicateColumns = new Map(
      schemaColumns.map((column) => [column.name, column]),
    );
    for (const column of request.filterColumns ?? []) {
      const fresh = predicateColumns.get(column.name);
      if (!fresh || this.mongoExtendedSampleColumns.has(fresh)) {
        predicateColumns.set(column.name, column);
      }
    }
    const filterColumns = [...predicateColumns.values()];
    const normalizedFilters = this.normalizeInlineFilters(
      request.filters,
      filterColumns,
    );
    const offset = Math.max(0, (request.page - 1) * request.pageSize);
    const { criteria, localFilters, requiresClientSideSort } =
      this.planMongoTableRead(normalizedFilters, filterColumns, request.sort);
    const clientEquality = this.buildClientScalarEquality(
      localFilters,
      filterColumns,
    );
    const clientInValues = new Map<string, readonly string[]>();
    for (const filter of localFilters) {
      if (filter.operator !== "in") continue;
      const column = predicateColumns.get(filter.column);
      clientInValues.set(
        `${filter.column}\u0000${filter.value}`,
        withMongoFilterRefusal(filter, () =>
          this.splitMongoInValues(filter.value, column).map((entry) =>
            column ? this.normalizeInlineFilterScalar(column, entry) : entry,
          ),
        ),
      );
    }

    if (localFilters.length === 0 && !requiresClientSideSort) {
      const sort = request.sort
        ? ([
            [request.sort.column, request.sort.direction === "desc" ? -1 : 1],
            ...(request.sort.column === "_id" ? [] : [["_id", 1] as const]),
          ] as Array<[string, 1 | -1]>)
        : ([["_id", 1]] as Array<[string, 1 | -1]>);
      const collection = this.requireDb(request.database).collection(
        request.table,
      );
      const budget = new MongoTableReadBudget("page");
      const rows: Record<string, unknown>[] = [];
      const docs: Document[] = [];
      const names = new Set(schemaColumns.map(({ name }) => name));
      for await (const { document, wire } of iterateMongoTableCursor(
        collection
          .find(criteria, {
            ...this.tablePageSdkOptions(request),
            ...MONGO_TABLE_BSON_OPTIONS,
          })
          .sort(sort)
          .skip(offset)
          .limit(request.pageSize),
        budget.acceptBson,
        collection.bsonOptions?.enableUtf8Validation,
        request.signal,
      )) {
        addMongoTableColumnNames(names, document);
        if (wire) deleteWires?.set(document, wire);
        docs.push(document);
        const row = this.toRow(document);
        budget.acceptDisplay(row);
        rows.push(row);
      }
      await this.prepareTableDbRefCells(
        request,
        rows,
        new MongoTableReadBudget("page"),
      );
      let totalCount = 0;
      let countFailed = false;
      if (!request.skipCount) {
        let rawCount = 0;
        try {
          const countOptions = this.tablePageSdkOptions(request);
          rawCount =
            Object.keys(countOptions).length > 0
              ? await collection.countDocuments(criteria, countOptions)
              : await collection.countDocuments(criteria);
          throwIfQueryCancelled(request);
        } catch (error: unknown) {
          throwIfQueryCancelled(request);
          if (error instanceof Error && error.name === "AbortError")
            throw error;
          countFailed = true;
        }
        totalCount = countFailed
          ? rows.length > 0
            ? offset + rows.length
            : 0
          : toMongoTableTotalCount(rawCount);
      }

      return {
        columns:
          schemaColumns.length > 0
            ? this.withDocumentColumns(
                schemaColumns,
                docs as Record<string, unknown>[],
              )
            : inferColumnsFromRows(rows, "_id", {
                nullableMode: "schemaLess",
              }).map((column) => ({
                ...column,
                ...(isUnsupportedMongoTableField(column.name)
                  ? { isReadOnly: true }
                  : {}),
              })),
        rows,
        ...rowIdentity(rows),
        ...deleteObservations(rows),
        mongoValueTypes: rows.map((row) => this.getTableRowValueTypes(row)),
        totalCount,
        ...(countFailed ? { totalCountIsLowerBound: true } : {}),
        executionTimeMs: Math.round(performance.now() - startTime),
      };
    }

    const sizes = new WeakMap<Record<string, unknown>, number>();
    const rows = await this.readRows(
      request.database,
      request.table,
      MONGODB_QUERY_HARD_CAP + 1,
      this.tablePageSdkOptions(request),
      criteria,
      sizes,
      deleteWires,
      schemaColumns,
    );
    if (rows.length > MONGODB_QUERY_HARD_CAP) {
      throw markRequestRefusal(
        new Error(
          `MongoDB evaluates this filter or sort in the extension, which is limited to ${MONGODB_QUERY_HARD_CAP} candidate documents. Narrow the filter or use run_query with a native find or aggregate.`,
        ),
      );
    }
    const comparisonColumns =
      schemaColumns.length > 0
        ? this.withDocumentColumns(
            schemaColumns,
            rows.flatMap((row) => {
              const document = this.tableRowRawDocuments.get(row);
              return document ? [document] : [];
            }),
          )
        : inferColumnsFromRows(rows, "_id", { nullableMode: "schemaLess" }).map(
            (column) => {
              const categories = new Set(
                rows
                  .filter((row) => row[column.name] != null)
                  .map((row) => this.rowValueCategory(row, column.name)),
              );
              const category: TypeCategory =
                categories.size === 1
                  ? [...categories][0]
                  : categories.size > 0 &&
                      [...categories].every(
                        (category) =>
                          category === "integer" ||
                          category === "decimal" ||
                          category === "float",
                      )
                    ? "decimal"
                    : "other";
              return {
                ...column,
                category,
                type: category,
                nativeType: category,
                ...(isUnsupportedMongoTableField(column.name)
                  ? { isReadOnly: true }
                  : {}),
                filterOperators: resolveFilterOperators(category, {
                  filterable: column.filterable,
                  nullable: column.nullable,
                }),
              };
            },
          );
    const filtered =
      localFilters.length === 0
        ? rows
        : applyFilters(
            rows,
            localFilters,
            filterColumns.length > 0 ? filterColumns : comparisonColumns,
            this.rowValueCategory,
            (value, name) => clientInValues.get(`${name}\u0000${value}`) ?? [],
            clientEquality,
          );
    const sorted = applySort(
      filtered,
      request.sort,
      comparisonColumns,
      this.rowValueCategory,
    );
    const paged = pageRows(sorted, request.page, request.pageSize);
    const budget = new MongoTableReadBudget("page");
    for (const row of paged) {
      const bytes = sizes.get(row);
      if (bytes !== undefined) budget.acceptBson(bytes);
    }
    await this.prepareTableDbRefCells(request, paged, budget);
    return {
      columns: comparisonColumns,
      rows: paged,
      ...rowIdentity(paged),
      ...deleteObservations(paged),
      mongoValueTypes: paged.map((row) => this.getTableRowValueTypes(row)),
      totalCount: request.skipCount ? 0 : sorted.length,
      executionTimeMs: Math.round(performance.now() - startTime),
    };
  }

  formatTableExportChunk(
    chunk: DriverTableExportChunk,
    selectedColumns?: readonly string[],
    format: DriverTableExportFormat = "json",
  ): DriverTableExportChunk {
    const sourceFields = new Set<string>();
    const documents = chunk.rows.map((row) => {
      const document = this.tableRowRawDocuments.get(row);
      if (!document) {
        throw new Error(
          "MongoDB export could not access the original BSON values. Refresh the table and retry.",
        );
      }
      if (selectedColumns)
        for (const name of Object.keys(document)) sourceFields.add(name);

      return selectedColumns
        ? Object.fromEntries(
            selectedColumns
              .filter((name) => Object.hasOwn(document, name))
              .map((name) => [name, document[name]]),
          )
        : document;
    });
    const source = selectedColumns
      ? { sourceFieldNames: [...sourceFields] }
      : {};
    if (format === "csv") {
      // CSV keeps the grid's display values (as query CSV does); only JSON
      // export writes canonical Extended JSON.
      return {
        ...chunk,
        ...source,
        columns: this.withDocumentColumns(
          chunk.columns,
          documents,
          selectedColumns,
        ),
        rows: documents.map(formatMongoQueryRow),
      };
    }
    return {
      ...chunk,
      ...source,
      columns: this.withDocumentColumns(
        chunk.columns,
        documents,
        selectedColumns,
      ).map((column) => ({
        ...column,
        exportCategory: "other",
      })),
      rows: documents.map(
        (document) =>
          serializeMongoExportValue(document, format === "json") as Record<
            string,
            unknown
          >,
      ),
    };
  }

  private planMongoTableRead(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
    sort: DriverTablePageRequest["sort"],
  ) {
    const localFilters = filters.filter((filter) =>
      this.shouldUseClientSideFiltering([filter], columns),
    );
    return {
      localFilters,
      criteria: this.buildMongoFilterCriteria(
        filters.filter((filter) => !localFilters.includes(filter)),
        columns,
      ),
      requiresClientSideSort:
        sort !== null && isUnsupportedMongoTableField(sort.column),
    };
  }

  private buildMongoFilterCriteria(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): Record<string, unknown> {
    if (filters.length === 0) {
      return {};
    }

    const columnMap = new Map(columns.map((column) => [column.name, column]));
    const andClauses: Array<Record<string, unknown>> = [];

    for (const filter of filters) {
      const column = columnMap.get(filter.column);
      this.assertTypedFilterOperands(filter, column);
      withMongoFilterRefusal(filter, () => {
        switch (filter.operator) {
          case "is_null":
          case "is_not_null": {
            const nullTypeCheck = {
              $in: [
                { $type: `$${filter.column}` },
                [...MONGO_NULL_LIKE_BSON_TYPES],
              ],
            };
            andClauses.push({
              $expr:
                filter.operator === "is_null"
                  ? nullTypeCheck
                  : { $not: [nullTypeCheck] },
            });
            break;
          }
          case "between": {
            const start = this.coerceFilterInput(filter.value[0], column);
            const end = this.coerceFilterInput(filter.value[1], column);
            andClauses.push({
              [filter.column]: {
                $gte: start,
                $lte: end,
              },
            });
            break;
          }
          case "eq": {
            const candidates = this.getFilterInputCandidates(
              filter.value,
              column,
            );
            if (candidates.length === 1) {
              const [candidate] = candidates;
              const prototype =
                candidate !== null && typeof candidate === "object"
                  ? Object.getPrototypeOf(candidate)
                  : undefined;
              andClauses.push({
                [filter.column]:
                  prototype === Object.prototype || prototype === null
                    ? { $eq: candidate }
                    : candidate,
              });
            } else {
              andClauses.push({
                $or: candidates.map((candidate) => ({
                  [filter.column]: { $eq: candidate },
                })),
              });
            }
            break;
          }
          case "neq": {
            const candidates = this.getFilterInputCandidates(
              filter.value,
              column,
            );
            andClauses.push({
              $and: candidates.map((candidate) => ({
                [filter.column]: { $ne: candidate },
              })),
            });
            break;
          }
          case "gt":
          case "gte":
          case "lt":
          case "lte": {
            const operatorMap = {
              gt: "$gt",
              gte: "$gte",
              lt: "$lt",
              lte: "$lte",
            } as const;
            andClauses.push({
              [filter.column]: {
                [operatorMap[filter.operator]]: this.coerceFilterInput(
                  filter.value,
                  column,
                ),
              },
            });
            break;
          }
          case "in": {
            const entries = this.splitMongoInValues(
              filter.value,
              column,
            ).flatMap((entry) => this.getFilterInputCandidates(entry, column));
            if (entries.length > 0) {
              andClauses.push({ [filter.column]: { $in: entries } });
            }
            break;
          }
          case "like":
          case "ilike": {
            const regex = this.buildContainsRegex(filter.value);
            const options = filter.operator === "ilike" ? "i" : "";
            const native = {
              [filter.column]: {
                $regex: regex,
                ...(options ? { $options: options } : {}),
              },
            };
            if (
              (column?.category === "text" || column?.mongoMixedNumericText) &&
              /^[a-f0-9]{0,24}$/i.test(filter.value.trim())
            ) {
              const field = `$${filter.column}`;
              andClauses.push({
                $or: [
                  native,
                  {
                    $expr: {
                      $anyElementTrue: [
                        {
                          $map: {
                            input: {
                              $cond: [{ $isArray: field }, field, [field]],
                            },
                            as: "value",
                            in: {
                              $cond: [
                                { $eq: [{ $type: "$$value" }, "objectId"] },
                                {
                                  $regexMatch: {
                                    input: { $toString: "$$value" },
                                    regex,
                                    options,
                                  },
                                },
                                false,
                              ],
                            },
                          },
                        },
                      ],
                    },
                  },
                ],
              });
            } else {
              andClauses.push(native);
            }
            break;
          }
        }
      });
    }

    if (andClauses.length === 0) {
      return {};
    }

    const criteria =
      andClauses.length === 1 ? andClauses[0] : { $and: andClauses };
    return this.normalizeFilterCriteria(criteria);
  }

  private coerceFilterInput(
    value: string,
    column: ColumnTypeMeta | undefined,
  ): unknown {
    if (!column) {
      return value;
    }
    const normalized = unwrapQuotedMongoDisplay(value);
    if (column.nativeType === "dbRef") {
      return parseLegacyMongoDisplayDbRef(normalized) ?? normalized;
    }
    let coerced: unknown;
    try {
      coerced = this.coerceInputValue(value, column);
    } catch (error) {
      if (column.category === "binary") return normalized;
      if (
        isMongoIntegerType(column.nativeType) &&
        /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(normalized)
      )
        return Decimal128.fromString(normalized);
      throw error;
    }
    if (
      (column.nativeType === "double" || column.nativeType === "number") &&
      /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(normalized) &&
      (typeof coerced === "string" ||
        (typeof coerced === "number" &&
          (!Number.isFinite(coerced) ||
            compareNumericTokens(normalized, String(coerced)) !== 0)))
    )
      return Decimal128.fromString(normalized);
    if (
      typeof coerced === "string" &&
      isMongoIntegerType(column.nativeType) &&
      !/^[+-]?\d+$/.test(normalized) &&
      /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(normalized)
    ) {
      return Decimal128.fromString(normalized);
    }
    return coerced;
  }

  private getFilterInputCandidates(
    value: string,
    column: ColumnTypeMeta | undefined,
  ): unknown[] {
    const normalized = unwrapQuotedMongoDisplay(value);
    if (this.isExactTextColumn(column)) {
      return [column?.nativeType === "symbol" ? new BSONSymbol(value) : value];
    }
    const explicitString = parseExplicitMongoFilterString(value);
    if (explicitString !== undefined) {
      return [explicitString];
    }
    if (column?.mongoMixedNumericText) {
      if (!MONGO_NUMERIC_LITERAL_RE.test(normalized)) return [value];
      const decimal = Decimal128.fromString(normalized);
      const double = Number(normalized);
      return Number.isFinite(double) &&
        !Number.isSafeInteger(double) &&
        String(double) === normalized
        ? [decimal, new Double(double)]
        : [decimal];
    }
    if (
      !MONGO_NUMERIC_LITERAL_RE.test(normalized) ||
      (column &&
        column.nativeType !== "string" &&
        !["integer", "decimal", "float"].includes(column.category))
    ) {
      return [this.coerceFilterInput(value, column)];
    }

    if (column && ["integer", "decimal", "float"].includes(column.category)) {
      if (
        column.nativeType === "decimal" ||
        column.nativeType === "decimal128"
      ) {
        return [Decimal128.fromString(normalized)];
      }
      return [this.coerceFilterInput(value, column)];
    }

    return [Decimal128.fromString(normalized)];
  }

  private isExactTextColumn(column: ColumnTypeMeta | undefined): boolean {
    return (
      column?.category === "text" &&
      (column.nativeType === "string" || column.nativeType === "symbol") &&
      !column.mongoMixedNumericText &&
      !column.mongoTextNativeTypes
    );
  }

  private assertTypedFilterOperands(
    filter: FilterExpression,
    column: ColumnTypeMeta | undefined,
  ): void {
    if (!column || !("value" in filter)) return;
    const numeric =
      (column.category === "integer" ||
        column.category === "float" ||
        column.category === "decimal") &&
      !column.mongoMixedNumericText &&
      MONGO_TYPED_NUMERIC_NATIVE_TYPES.has(column.nativeType);
    const objectId = column.nativeType === "objectId";
    if (!numeric && !objectId) return;
    if (
      !["eq", "neq", "gt", "gte", "lt", "lte", "between", "in"].includes(
        filter.operator,
      )
    ) {
      return;
    }
    const operands =
      filter.operator === "between"
        ? [...filter.value]
        : filter.operator === "in"
          ? this.splitMongoInValues(filter.value, column)
          : [filter.value];
    const quotedAllowed =
      filter.operator === "eq" ||
      filter.operator === "neq" ||
      filter.operator === "in";
    const invalid = operands.find((operand) => {
      const text = operand.trim();
      if (quotedAllowed && isQuotedMongoString(text)) return false;
      return numeric
        ? !MONGO_NUMERIC_LITERAL_RE.test(text)
        : !/^[0-9a-f]{24}$/i.test(text);
    });
    if (invalid !== undefined) {
      const expected = numeric
        ? "a number, such as 42 or -1.5"
        : "an ObjectId as 24 hexadecimal digits";
      const error = invalidTypedFilterValueError(
        column.name,
        filter.operator,
        invalid.trim(),
        filter.operator === "in"
          ? `values separated by commas, each ${expected}`
          : expected,
      );
      if (quotedAllowed) {
        error.message = `${error.message.slice(0, -1)}. To compare with a string stored in this field, quote it: ${JSON.stringify(JSON.stringify(invalid.trim()))}.`;
      }
      throw error;
    }
    if (filter.operator === "between" && numeric) {
      assertFilterBetweenOrder({ name: column.name, category: "decimal" }, [
        filter.value[0].trim(),
        filter.value[1].trim(),
      ]);
    }
  }

  private splitMongoInValues(
    value: string,
    column: ColumnTypeMeta | undefined,
  ): string[] {
    return this.isExactTextColumn(column)
      ? splitPlainInFilterValues(value)
      : splitInFilterValues(value);
  }

  private buildClientScalarEquality(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ) {
    const predicates = new Map<
      FilterExpression,
      (row: Record<string, unknown>) => boolean | undefined
    >();
    const numeric = (category: TypeCategory) =>
      category === "integer" || category === "decimal" || category === "float";
    for (const filter of filters) {
      const column = columns.find((column) => column.name === filter.column);
      if (
        (filter.operator === "like" || filter.operator === "ilike") &&
        column &&
        isMongoDisplayTextColumn(column)
      ) {
        const needle =
          filter.operator === "ilike"
            ? filter.value.trim().toLowerCase()
            : filter.value.trim();
        predicates.set(filter, (row) => {
          const document = this.tableRowRawDocuments.get(row);
          if (!document) return undefined;
          const raw = document[filter.column];
          return (Array.isArray(raw) ? raw : [raw]).some((value) => {
            const text =
              typeof value === "string"
                ? value
                : value instanceof BSONSymbol
                  ? value.valueOf()
                  : value instanceof ObjectId
                    ? value.toHexString()
                    : undefined;
            return (
              text !== undefined &&
              (filter.operator === "ilike"
                ? text.toLowerCase()
                : text
              ).includes(needle)
            );
          });
        });
        continue;
      }
      if (
        !["eq", "neq", "in"].includes(filter.operator) ||
        !("value" in filter) ||
        typeof filter.value !== "string"
      )
        continue;
      if (!column || ["json", "array", "other"].includes(column.category))
        continue;
      const value = filter.value;
      const candidates = withMongoFilterRefusal(filter, () =>
        (filter.operator === "in"
          ? this.splitMongoInValues(value, column)
          : [value]
        ).flatMap((input) =>
          this.getFilterInputCandidates(input, column).map((value) => ({
            value,
            schema: inferMongoSchemaType(value),
            display: formatMongoDisplayValue(value),
          })),
        ),
      );
      predicates.set(filter, (row) => {
        const schema = this.tableRowSchemas.get(row);
        if (!schema) return undefined;
        const raw = this.tableRowRawDocuments.get(row)?.[filter.column];
        const values = Array.isArray(raw) ? raw : [raw];
        const match = values.some((rawValue) =>
          candidates.some((candidate) => {
            if (candidate.value == null) return rawValue == null;
            if (rawValue == null) return false;
            const actual = inferMongoSchemaType(rawValue);
            const value = formatMongoDisplayValue(rawValue);
            if (numeric(actual.category) && numeric(candidate.schema.category))
              return (
                compareNumericTokens(
                  String(value),
                  String(candidate.display),
                ) === 0
              );
            if (
              actual.nativeType !== candidate.schema.nativeType ||
              actual.bsonSubtype !== candidate.schema.bsonSubtype
            )
              return false;
            return String(value) === String(candidate.display);
          }),
        );
        return filter.operator === "neq" ? !match : match;
      });
    }
    return (row: Record<string, unknown>, filter: FilterExpression) =>
      predicates.get(filter)?.(row);
  }

  private buildContainsRegex(value: string): string {
    const escaped = value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const normalized = escaped.trim();
    return normalized.length > 0 ? normalized : ".*";
  }

  validateTableUpdates(
    updates: readonly Pick<
      DriverUpdateRowsRequest["updates"][number],
      "changes" | "originalValues" | "originalTypes"
    >[],
  ): void {
    for (const update of updates) {
      assertSupportedMongoTableUpdate(update);
    }
  }

  /** Throws when the server gave no answer, which says nothing about its topology. */
  private async getTableRowIdentityBlockReason(
    client: MongoClient,
    database: string,
    table: string,
    sdkOptions: () => MongoSdkOptions,
  ): Promise<string | undefined> {
    if (client.options?.loadBalanced) return MONGO_ROW_MUTATION_ROUTER;
    const probeOptions = () => {
      const options = sdkOptions();
      options.signal?.throwIfAborted();
      return {
        ...options,
        timeoutMS: Math.min(options.timeoutMS ?? 2_000, 2_000),
        readPreference: "primary" as const,
        promoteValues: true,
        promoteLongs: true,
        useBigInt64: false,
        raw: false,
      };
    };
    try {
      const admin = client.db("admin");
      let hello: Document;
      try {
        hello = await admin.command({ hello: 1 }, probeOptions());
      } catch (error) {
        if (!(error instanceof MongoServerError) || error.code !== 59)
          throw error;
        hello = await admin.command({ isMaster: 1 }, probeOptions());
      }
      if (
        hello.msg === "isdbgrid" ||
        Object.hasOwn(hello, "serviceId") ||
        Object.hasOwn(hello, "configsvr")
      ) {
        return MONGO_ROW_MUTATION_ROUTER;
      }
      if (
        hello.ok !== 1 ||
        (hello.isWritablePrimary ?? hello.ismaster) !== true ||
        !Number.isInteger(hello.maxWireVersion) ||
        hello.maxWireVersion < MONGO_MIN_SUPPORTED_WIRE_VERSION ||
        Object.hasOwn(hello, "msg")
      ) {
        return MONGO_ROW_MUTATION_UNVERIFIED;
      }
      if (!Object.hasOwn(hello, "setName")) {
        return hello.isreplicaset === true
          ? MONGO_ROW_MUTATION_UNVERIFIED
          : undefined;
      }
      if (typeof hello.setName !== "string" || !hello.setName) {
        return MONGO_ROW_MUTATION_UNVERIFIED;
      }
      const db = client.db(database || this.defaultDatabaseName());
      const stats = await db
        .collection(table)
        .aggregate([{ $collStats: {} }], probeOptions())
        .toArray();
      if (stats.some((entry) => Object.hasOwn(entry, "shard"))) {
        return MONGO_ROW_MUTATION_ROUTER;
      }
      if (
        stats.length !== 1 ||
        stats[0].ns !== `${db.databaseName}.${table}` ||
        typeof stats[0].host !== "string" ||
        !stats[0].host
      ) {
        return MONGO_ROW_MUTATION_UNVERIFIED;
      }
      return undefined;
    } catch (error) {
      sdkOptions().signal?.throwIfAborted();
      if (error instanceof MongoServerError) {
        return MONGO_ROW_MUTATION_UNVERIFIED;
      }
      throw error;
    }
  }

  async assertTableRowMutationIdentity(
    database: string,
    _schema: string,
    table: string,
    context?: DriverOperationContext,
  ): Promise<void> {
    const client = this.requireClient();
    const sdkOptions = () =>
      context
        ? {
            ...this.getMutationTimeoutOptions(context),
            signal: context.signal,
          }
        : getMetadataSdkOptions();
    let reason: string | undefined;
    try {
      reason = await this.getTableRowIdentityBlockReason(
        client,
        database,
        table,
        sdkOptions,
      );
    } catch (error) {
      sdkOptions().signal?.throwIfAborted();
      throw new MutationNotExecutedError(
        `No changes were written: the check of the MongoDB server before the write failed (${errorMessage(error)}).`,
        error,
      );
    }
    if (reason) throw new MutationNotExecutedError(reason);
    if (client !== this.client) {
      throw new MutationNotExecutedError(
        "No changes were written: the MongoDB connection was closed or replaced during the check before the write.",
      );
    }
  }

  /** Without a connection nothing can have been written. */
  private requireWriteCollection(request: { database: string; table: string }) {
    try {
      return this.requireDb(request.database).collection(request.table);
    } catch (error) {
      throw new MutationNotExecutedError(errorMessage(error), error);
    }
  }

  async updateRows(
    request: DriverUpdateRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    this.validateTableUpdates(request.updates);
    if (
      request.updates.some(
        ({ primaryKeys }) =>
          Object.keys(primaryKeys).length !== 1 ||
          !Object.hasOwn(primaryKeys, "_id") ||
          primaryKeys._id === undefined ||
          primaryKeys._id === null,
      )
    ) {
      throw new Error("MongoDB update requires a complete _id for every row.");
    }
    const collection = this.requireWriteCollection(request);
    if (request.updates.length > 0) {
      try {
        await this.assertTableRowMutationIdentity(
          request.database,
          request.schema,
          request.table,
          context,
        );
      } catch (error) {
        if (error instanceof MutationNotExecutedError) throw error;
        throw new MutationNotExecutedError(errorMessage(error), error);
      }
    }
    let affectedRows = 0;
    const updateRowOutcomes: DriverUpdateRowOutcome[] = [];
    for (const [rowIndex, update] of request.updates.entries()) {
      let writeMayHaveApplied = false;
      try {
        context?.signal.throwIfAborted();
        if (
          Object.hasOwn(update.changes, "_id") &&
          update.changes._id !== update.primaryKeys._id
        ) {
          throw new Error("MongoDB does not support updating the _id field.");
        }
        const send = async (
          sent: Pick<typeof update, "changes" | "originalValues">,
        ) => {
          const criteria = buildMongoTableUpdateCriteria({
            ...update,
            ...sent,
          });
          writeMayHaveApplied = true;
          const result = await this.sendWrite("The update was not sent.", () =>
            collection.updateOne(
              criteria,
              { $set: sent.changes },
              {
                ...this.getMutationTimeoutOptions(context),
                collation: MONGO_EXACT_COLLATION,
              },
            ),
          );
          writeMayHaveApplied = false;
          return result;
        };
        let result = await send(update);
        if (result.acknowledged !== false && result.matchedCount === 0) {
          const ordered = await this.inStoredKeyOrder(
            collection,
            update,
            context,
          );
          if (ordered) result = await send(ordered);
        }
        const knownMatchCount =
          result.acknowledged !== false &&
          Number.isInteger(result.matchedCount) &&
          (result.matchedCount === 0 || result.matchedCount === 1);
        const status = !knownMatchCount
          ? "unknown"
          : result.matchedCount === 1
            ? "applied"
            : "not_applied";
        if (status === "applied") affectedRows++;
        updateRowOutcomes.push({
          rowIndex,
          status,
          ...(status === "not_applied" && { conflict: true }),
        });
      } catch (error: unknown) {
        throw failedDriverUpdateRows(
          error,
          request.updates.length,
          updateRowOutcomes,
          rowIndex,
          affectedRows,
          writeMayHaveApplied,
        );
      }
    }
    return completeDriverUpdateRowsResult(affectedRows, updateRowOutcomes);
  }

  /**
   * JavaScript lists number-like keys such as "2024" first and ascending, so the
   * grid cannot show their stored order, but MongoDB compares it. Returns the
   * update with that order, or undefined if it makes no difference. The write
   * still matches only the exact values the grid showed.
   */
  private async inStoredKeyOrder(
    collection: Collection,
    update: DriverUpdateRowsRequest["updates"][number],
    context?: DriverOperationContext,
  ): Promise<
    | {
        changes: Record<string, unknown>;
        originalValues: Record<string, unknown>;
      }
    | undefined
  > {
    const fields = Object.entries(update.originalValues ?? {}).filter(
      ([, value]) => canLoseKeyOrder(value),
    );
    if (fields.length === 0) return undefined;
    context?.signal.throwIfAborted();
    const changes = { ...update.changes };
    const originalValues = { ...update.originalValues };
    let reordered = false;
    for await (const { document, wire } of iterateMongoTableCursor(
      collection
        .find({ _id: { $eq: update.primaryKeys._id } } as Document, {
          ...MONGO_TABLE_BSON_OPTIONS,
          ...this.getMutationTimeoutOptions(context),
          projection: Object.fromEntries(fields.map(([name]) => [name, 1])),
          collation: MONGO_EXACT_COLLATION,
          readPreference: "primary",
        })
        .limit(1),
      () => undefined,
      collection.bsonOptions?.enableUtf8Validation,
      context?.signal,
    )) {
      const stored = wire && withStoredKeyOrder(document, wire);
      for (const [name, original] of fields) {
        const value =
          stored instanceof Map
            ? stored.get(name)
            : (stored as Record<string, unknown> | undefined)?.[name];
        const ordered = originalInStoredOrder(original, value);
        if (
          Buffer.from(BSON.serialize({ value: ordered })).equals(
            BSON.serialize({ value: original }),
          )
        )
          continue;
        reordered = true;
        originalValues[name] = ordered;
        if (Object.hasOwn(changes, name)) {
          changes[name] = editInStoredOrder(changes[name], original, value);
        }
      }
    }
    return reordered ? { changes, originalValues } : undefined;
  }

  async insertRow(
    request: DriverInsertRowRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    context?.signal.throwIfAborted();
    const collection = this.requireWriteCollection(request);
    const options = this.getMutationTimeoutOptions(context);
    const result = await this.sendWrite("The insert was not sent.", () =>
      options
        ? collection.insertOne(request.values, options)
        : collection.insertOne(request.values),
    );
    return { affectedRows: result.acknowledged ? 1 : 0 };
  }

  async deleteRows(
    request: DriverDeleteRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    if (request.observed) return request.observed.execute(context);
    const collection = await prepareDeleteBatch(
      request.primaryKeyValuesList,
      context,
      async () => {
        if (
          request.primaryKeyValuesList.some(
            (entry) =>
              Object.keys(entry).length !== 1 ||
              !Object.hasOwn(entry, "_id") ||
              entry._id === undefined ||
              entry._id === null,
          )
        ) {
          throw new Error(
            "MongoDB delete requires a complete _id for every row.",
          );
        }
        const collection = this.requireDb(request.database).collection(
          request.table,
        );
        if (request.primaryKeyValuesList.length > 0) {
          await this.assertTableRowMutationIdentity(
            request.database,
            request.schema,
            request.table,
            context,
          );
        }
        return collection;
      },
    );
    return deleteRowsSequentially(
      request.primaryKeyValuesList,
      context,
      (entry) => {
        const filter = { _id: { $eq: entry._id } } as Parameters<
          typeof collection.deleteOne
        >[0];
        return async () => {
          const options = this.getMutationTimeoutOptions(context);
          const result = await this.sendWrite("The delete was not sent.", () =>
            options
              ? collection.deleteOne(filter, options)
              : collection.deleteOne(filter),
          );
          return result.acknowledged !== true
            ? "unknown"
            : result.deletedCount > 0
              ? "deleted"
              : "notfound";
        };
      },
    );
  }

  private readonly deleteObservationStates = new WeakMap<
    NoSqlDeleteObservation,
    {
      state: MongoDeleteState;
      client: MongoClient;
      database: string;
      table: string;
    }
  >();

  prepareObservedDelete(
    request: DriverDeleteRowsRequest,
    observations: readonly NoSqlDeleteObservation[],
  ): PreparedObservedDelete {
    const client = this.requireClient();
    const database = request.database || this.defaultDatabaseName();
    const reject = () =>
      new MutationNotExecutedError(noSqlDeleteObservationError.mongodb);
    if (observations.length !== request.primaryKeyValuesList.length)
      throw reject();
    const filters = request.primaryKeyValuesList.map((keys, index) => {
      const observed = this.deleteObservationStates.get(observations[index]);
      const id = keys._id;
      if (
        !observed ||
        observed.client !== client ||
        observed.database !== database ||
        observed.table !== request.table ||
        Object.keys(keys).length !== 1 ||
        !(observed.state.id instanceof ObjectId
          ? id instanceof ObjectId && observed.state.id.equals(id)
          : observed.state.id === id)
      )
        throw reject();
      return buildMongoObservedDeleteFilter(observed.state);
    });
    const collation = MONGO_EXACT_COLLATION;
    return {
      previewStatements: filters.map(
        (filter) =>
          `db.getSiblingDB(${JSON.stringify(database)}).runCommand(${this.serializeMongosh(
            {
              delete: request.table,
              deletes: [{ q: filter, limit: 1, collation }],
            },
          )})`,
      ),
      execute: async (context) => {
        const collection = await prepareDeleteBatch(
          request.primaryKeyValuesList,
          context,
          async () => {
            if (client !== this.client) throw reject();
            await this.assertTableRowMutationIdentity(
              request.database,
              request.schema,
              request.table,
              context,
            );
            return client.db(database).collection(request.table);
          },
        );
        return deleteRowsSequentially(
          request.primaryKeyValuesList,
          context,
          (_identity, index) => {
            if (client !== this.client) throw reject();
            return async () => {
              const result = await this.sendWrite(
                "The delete was not sent.",
                () =>
                  collection.deleteOne(filters[index], {
                    ...this.getMutationTimeoutOptions(context),
                    collation,
                  }),
              );
              return result.acknowledged !== true ||
                ![0, 1].includes(result.deletedCount)
                ? "unknown"
                : result.deletedCount === 1
                  ? "deleted"
                  : "conflict";
            };
          },
        );
      },
    };
  }

  private getMutationTimeoutOptions(
    context?: DriverOperationContext,
  ): { timeoutMS: number } | undefined {
    if (!context || !Number.isFinite(context.deadline)) {
      return undefined;
    }
    return { timeoutMS: Math.max(1, Math.ceil(context.deadline - Date.now())) };
  }

  buildMutationPreviewStatement(
    operation: "insert" | "update" | "delete",
    database: string,
    _schema: string,
    table: string,
    data: MutationPreviewData,
  ): string {
    const dbRef = database
      ? `db.getSiblingDB(${JSON.stringify(database)})`
      : "db";
    const collectionRef = this.buildCollectionRef(dbRef, table);

    if (operation === "insert") {
      const doc = this.serializeMongosh(data.values ?? {});
      return `${collectionRef}.insertOne(${doc})`;
    }
    if (operation === "update") {
      assertSupportedMongoTableUpdate(data);
      const command = this.serializeMongosh({
        update: table,
        updates: [
          {
            q: buildMongoTableUpdateCriteria(data),
            u: { $set: data.changes ?? {} },
            collation: MONGO_EXACT_COLLATION,
          },
        ],
      });
      return `${dbRef}.runCommand(${command})`;
    }
    return (data.primaryKeyValuesList ?? [data.primaryKeys ?? {}])
      .map(
        (entry) =>
          `${collectionRef}.deleteOne(${this.serializeMongosh({ _id: { $eq: entry._id } })})`,
      )
      .join(";\n");
  }

  async runTransaction(operations: TransactionOperation[]): Promise<void> {
    if (operations.length > 1) {
      throw new Error(
        "[RapiDB] MongoDB driver does not support atomic multi-operation transactions. Apply one row at a time.",
      );
    }
    for (const operation of operations) {
      if (
        parseMongoshOperations(normalizeMongoshQueryText(operation.sql))
          .length !== 1
      ) {
        throw new Error(
          "[RapiDB] MongoDB driver does not support atomic multi-operation transactions. Apply one row at a time.",
        );
      }
      await this.query(operation.sql, operation.params);
    }
  }

  qualifiedTableName(database: string, _schema: string, table: string): string {
    const db = database || this.defaultDatabaseName();
    return `${db}.${table}`;
  }

  buildOrderByDefault(_cols: ColumnTypeMeta[]): string {
    return "ORDER BY _id";
  }

  coerceOriginalValue(value: unknown, column: ColumnTypeMeta): unknown {
    // Non-finite BSON doubles travel through the grid as display strings.
    if (
      column.nativeType === "double" &&
      typeof value === "string" &&
      MONGO_SPECIAL_DOUBLE_LITERALS.has(value)
    ) {
      return new Double(Number(value));
    }
    if (typeof value === "string" && column.nativeType === "dbRef") {
      const ref = parseMongoTableDbRef(value);
      if (!ref) {
        throw new Error(
          "MongoDB DBRef table baseline is not valid. Refresh the table before editing.",
        );
      }
      return ref;
    }
    if (
      typeof value === "string" &&
      /^binData(?:\(\d+\))?$/i.test(column.nativeType)
    ) {
      return coerceMongoBinaryValue(
        unwrapQuotedMongoDisplay(value),
        column,
        false,
      );
    }
    if (typeof value === "string" && isMongoIntegerType(column.nativeType)) {
      return coerceMongoNumericInput(unwrapQuotedMongoDisplay(value), column);
    }
    if (column.nativeType === "string") return value;
    try {
      return this.coerceInputValue(value, column);
    } catch (error) {
      if (
        error instanceof JsonNumericPrecisionError &&
        typeof value === "string"
      ) {
        return JSON.parse(unwrapQuotedMongoDisplay(value)) as unknown;
      }
      throw error;
    }
  }

  coercePrimaryKeyValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (
      column.name !== "_id" ||
      value === null ||
      typeof value !== "object" ||
      Array.isArray(value) ||
      Object.keys(value).length !== 1 ||
      !Object.hasOwn(value, "$rapidbMongoId")
    ) {
      throw new Error(
        "MongoDB row identity requires an explicit supported _id type hint.",
      );
    }
    return this.coerceInputValue(value, column);
  }

  coerceTableEditValue(
    value: unknown,
    column: ColumnTypeMeta,
    options?: { preserveNativeType?: boolean },
  ): unknown {
    const jsonColumn =
      column.category === "json" || column.category === "array";
    if (MONGO_EXACT_TEXT_NATIVE_TYPES.has(column.nativeType)) {
      return this.coerceInputValue(value, column);
    }
    if (typeof value === "string" && isQuotedMongoString(value)) {
      const quoted = value.trim();
      return jsonColumn && quoted.startsWith('"')
        ? (JSON.parse(quoted) as string)
        : unwrapQuotedMongoDisplay(quoted);
    }
    if (options?.preserveNativeType && isMongoIntegerType(column.nativeType)) {
      if (value === null || value === undefined) {
        return this.coerceInputValue(value, column);
      }
      const normalized =
        typeof value === "string"
          ? unwrapQuotedMongoDisplay(value)
          : typeof value === "number" || typeof value === "bigint"
            ? String(value)
            : null;
      if (normalized === null) return this.coerceInputValue(value, column);
      if (!/^[+-]?\d+$/.test(normalized)) {
        throw new Error(
          `MongoDB ${column.nativeType} value must be an integer.`,
        );
      }
      return coerceMongoIntegerValue(normalized, column, true);
    }
    const coerced = this.coerceInputValue(value, column);
    if (
      typeof value === "string" &&
      value !== "" &&
      typeof coerced === "string" &&
      (MONGO_TYPED_EDIT_NATIVE_TYPES.has(column.nativeType) ||
        /^binData(?:\(\d+\))?$/i.test(column.nativeType) ||
        jsonColumn)
    ) {
      throw new Error(
        `Invalid MongoDB ${jsonColumn ? "JSON" : column.nativeType} value ${JSON.stringify(value)}. Quote the value to store it as a string.`,
      );
    }
    assertNoMongoExtendedJsonWrapper(coerced, column.name);
    return coerced;
  }

  coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (
      column.name === "_id" &&
      value !== null &&
      typeof value === "object" &&
      !Array.isArray(value) &&
      Object.keys(value).length === 1 &&
      Object.hasOwn(value, "$rapidbMongoId")
    ) {
      const hint = (value as { $rapidbMongoId?: unknown }).$rapidbMongoId;
      if (
        hint !== null &&
        typeof hint === "object" &&
        !Array.isArray(hint) &&
        Object.keys(hint).length === 2 &&
        Object.hasOwn(hint, "type") &&
        Object.hasOwn(hint, "value")
      ) {
        const { type, value: id } = hint as {
          type?: unknown;
          value?: unknown;
        };
        if (typeof id === "string" && type === "string") return id;
        if (
          typeof id === "string" &&
          type === "objectId" &&
          /^[0-9a-f]{24}$/i.test(id)
        ) {
          return new ObjectId(id);
        }
      }
      throw new Error("Invalid MongoDB _id type hint.");
    }
    if (value === null || value === undefined || value === "") {
      return value;
    }

    if (typeof value !== "string") {
      return value;
    }

    if (column.nativeType === "string") return value;
    if (column.nativeType === "symbol") return new BSONSymbol(value);
    if (column.nativeType === "javascript") return new Code(value);

    const rawValue = value.trim();
    if (
      !isQuotedMongoString(rawValue) &&
      (column.nativeType === "minKey" || column.nativeType === "maxKey")
    ) {
      if (/^MinKey\(\)$/i.test(rawValue)) return new MinKey();
      if (/^MaxKey\(\)$/i.test(rawValue)) return new MaxKey();
    }

    const normalized = unwrapQuotedMongoDisplay(value);

    if (column.nativeType === "objectId") {
      return ObjectId.isValid(normalized) && normalized.length === 24
        ? new ObjectId(normalized)
        : normalized;
    }

    if (column.nativeType === "null") {
      return /^null$/i.test(normalized) ? null : normalized;
    }

    if (column.nativeType === "undefined") {
      return /^undefined$/i.test(normalized) ? undefined : normalized;
    }

    if (column.nativeType === "uuid") {
      return UUID_VALUE_RE.test(normalized)
        ? UUID.createFromHexString(normalized.replace(/-/g, ""))
        : normalized;
    }

    if (column.nativeType === "date" || column.nativeType === "timestamp") {
      if (!normalized || isQuotedMongoString(rawValue)) return normalized;
      const parsed = parseMongoTemporalInput(normalized, column.nativeType);
      if (parsed) return parsed;
      throw new Error(
        `Invalid MongoDB ${column.nativeType} value ${JSON.stringify(value)}. Quote the value to store it as a string.`,
      );
    }

    if (column.nativeType === "decimal" || column.nativeType === "decimal128") {
      try {
        return Decimal128.fromString(normalized);
      } catch {
        return normalized;
      }
    }

    if (isMongoIntegerType(column.nativeType)) {
      return coerceMongoNumericInput(normalized, column);
    }

    if (column.nativeType === "double" || column.nativeType === "number") {
      return coerceMongoNumericInput(normalized, column);
    }

    if (column.nativeType === "bool") {
      const lower = normalized.toLowerCase();
      if (lower === "true" || lower === "1") return true;
      if (lower === "false" || lower === "0") return false;
      return normalized;
    }

    if (column.nativeType === "javascriptWithScope") {
      return parseMongoDisplayJavascriptWithScope(normalized) ?? normalized;
    }

    if (column.nativeType === "dbRef") {
      return parseMongoTableDbRef(normalized) ?? normalized;
    }
    if (column.nativeType === "dbPointer") {
      return parseLegacyMongoDisplayDbRef(normalized) ?? normalized;
    }

    if (column.nativeType === "regex") {
      return parseMongoRegexInput(normalized) ?? normalized;
    }

    if (/^binData(?:\(\d+\))?$/i.test(column.nativeType)) {
      return coerceMongoBinaryValue(normalized, column, true);
    }

    if (column.category === "array" || column.category === "json") {
      try {
        return parseJsonForWrite(normalized);
      } catch (error) {
        if (error instanceof JsonNumericPrecisionError) throw error;
        return normalized;
      }
    }

    return normalized;
  }

  formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (typeof value === "string" && column.nativeType === "dbRef") {
      const normalized = unwrapQuotedMongoDisplay(value);
      return formatMongoDisplayValue(
        parseLegacyMongoDisplayDbRef(normalized) ?? normalized,
      );
    }
    if (
      typeof value === "string" &&
      (column.category === "json" || column.category === "array")
    ) {
      try {
        return formatMongoDisplayValue(this.coerceInputValue(value, column));
      } catch (error) {
        if (error instanceof JsonNumericPrecisionError) return value;
        throw error;
      }
    }
    if (
      typeof value === "string" &&
      (column.nativeType === "date" || column.nativeType === "timestamp")
    ) {
      return formatMongoDisplayValue(
        parseMongoTemporalInput(value, column.nativeType) ?? value,
      );
    }
    if (typeof value === "string") {
      const coerced = /^binData(?:\(\d+\))?$/i.test(column.nativeType)
        ? coerceMongoBinaryValue(unwrapQuotedMongoDisplay(value), column, false)
        : isMongoIntegerType(column.nativeType)
          ? coerceMongoIntegerValue(
              unwrapQuotedMongoDisplay(value),
              column,
              false,
            )
          : this.coerceInputValue(value, column);
      if (coerced !== value) {
        return formatMongoDisplayValue(coerced);
      }
    }
    return formatMongoDisplayValue(value);
  }

  checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    _options?: { persistedValue: unknown },
  ) {
    if (isUnsupportedMongoTableField(column.name)) {
      return {
        ok: false,
        shouldVerify: false,
        message: unsupportedMongoTableFieldMessage(column.name),
      };
    }
    if (column.nativeType === "dbPointer") {
      return {
        ok: false,
        shouldVerify: false,
        message: dbPointerMongoTableFieldMessage(column.name),
      };
    }
    if (column.nativeType === "bsonDbRef") {
      return {
        ok: false,
        shouldVerify: false,
        message: unsupportedDbRefMongoTableFieldMessage(column.name),
      };
    }
    if (
      typeof expectedValue === "string" &&
      expectedValue !== "" &&
      column.nativeType === "dbRef" &&
      !isQuotedMongoString(expectedValue)
    ) {
      try {
        this.coerceTableEditValue(expectedValue, column);
      } catch (error) {
        return {
          ok: false,
          shouldVerify: false,
          message: errorMessage(error),
        };
      }
    }
    if (
      typeof expectedValue === "string" &&
      (column.category === "json" || column.category === "array")
    ) {
      try {
        assertNoMongoExtendedJsonWrapper(
          this.coerceInputValue(expectedValue, column),
          column.name,
        );
      } catch (error) {
        return {
          ok: false,
          shouldVerify: false,
          message: errorMessage(error),
        };
      }
    }
    if (
      typeof expectedValue === "string" &&
      ((/^binData(?:\(\d+\))?$/i.test(column.nativeType) &&
        !isQuotedMongoString(expectedValue)) ||
        isMongoIntegerType(column.nativeType))
    ) {
      try {
        const normalized = unwrapQuotedMongoDisplay(expectedValue);
        if (isMongoIntegerType(column.nativeType)) {
          coerceMongoNumericInput(normalized, column);
        } else if (
          typeof coerceMongoBinaryValue(normalized, column, true) ===
            "string" &&
          expectedValue !== ""
        ) {
          throw new Error(
            `Invalid MongoDB ${column.nativeType} value ${JSON.stringify(expectedValue)}. Quote the value to store it as a string.`,
          );
        }
      } catch (error: unknown) {
        return {
          ok: false,
          shouldVerify: false,
          message: errorMessage(error),
        };
      }
    }
    return null;
  }

  normalizeFilterValue(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ) {
    if (value === undefined) {
      return undefined;
    }
    if (
      (operator === "like" || operator === "ilike") &&
      typeof value === "string" &&
      column.category === "text" &&
      (column.nativeType === "objectId" || column.mongoTextNativeTypes)
    ) {
      return unwrapQuotedMongoDisplay(value);
    }
    if (operator === "in" && typeof value === "string") {
      return column.nativeType === "timestamp"
        ? splitInFilterValues(value)
            .map((entry) => this.normalizeInlineFilterScalar(column, entry))
            .join(", ")
        : value;
    }
    if (
      typeof value === "string" &&
      (operator === "eq" || operator === "neq")
    ) {
      if (this.isExactTextColumn(column)) return value;
      if (isQuotedMongoString(value)) return value.trim();
      if (
        column.mongoMixedNumericText &&
        !MONGO_NUMERIC_LITERAL_RE.test(value.trim())
      )
        return value;
    }
    if (Array.isArray(value)) {
      return value.map((entry) =>
        this.normalizeInlineFilterScalar(column, entry),
      ) as [string, string];
    }
    return this.normalizeInlineFilterScalar(column, value);
  }

  buildInsertDefaultValuesSql(qualifiedTableName: string): string {
    const dotIdx = qualifiedTableName.indexOf(".");
    const db = dotIdx !== -1 ? qualifiedTableName.slice(0, dotIdx) : "";
    const coll =
      dotIdx !== -1 ? qualifiedTableName.slice(dotIdx + 1) : qualifiedTableName;
    const dbRef = db ? `db.getSiblingDB(${JSON.stringify(db)})` : "db";
    return `${this.buildCollectionRef(dbRef, coll)}.insertOne({ })`;
  }

  private buildUri(): string {
    if (this.config.mongoConnectionMode === "fields")
      return buildMongoFieldsUri(this.config);
    const rawHost = this.config.host?.trim() || "localhost";
    const host = isIPv6(rawHost) ? `[${rawHost}]` : rawHost;
    const port = this.config.port ?? 27017;
    const auth = this.config.username
      ? `${encodeURIComponent(this.config.username)}:${encodeURIComponent(this.config.password ?? "")}@`
      : "";
    const database = encodeURIComponent(this.defaultDatabaseName());
    const params = new URLSearchParams();
    if (this.config.authMechanism)
      params.set("authMechanism", this.config.authMechanism);
    if (this.config.authSource)
      params.set("authSource", this.config.authSource);
    if (this.config.replicaSet)
      params.set("replicaSet", this.config.replicaSet);
    if (this.config.directConnection !== undefined)
      params.set("directConnection", String(this.config.directConnection));
    return `mongodb://${auth}${host}:${port}/${database}${params.size ? `?${params}` : ""}`;
  }

  private requireClient(): MongoClient {
    if (!this.client || !this.connected) {
      throw new Error("MongoDB is not connected.");
    }
    return this.client;
  }

  private defaultDatabaseName(): string {
    return resolveMongoDatabaseName(this.config);
  }

  private requireDb(database?: string) {
    return this.requireClient().db(database || this.defaultDatabaseName());
  }

  private async readFirstCursorBatch(
    dbName: string | undefined,
    command: Document,
    timeoutMS: number | undefined,
    { signal }: { signal?: AbortSignal },
  ): Promise<Document> {
    signal?.throwIfAborted();
    const cursor = this.requireDb(dbName).runCursorCommand(command, {
      ...(timeoutMS !== undefined ? { timeoutMS } : {}),
      ...MONGO_EXPORT_BSON_OPTIONS,
    });
    const internals = cursor as unknown as MongoCursorInternals;
    if (signal) internals.cursorOptions.signal = signal;
    const close = () =>
      cursor
        .close({
          timeoutMS: Math.max(
            1,
            Math.min(MONGO_CURSOR_CLEANUP_TIMEOUT_MS, timeoutMS || Infinity),
          ),
        })
        .catch(() => undefined);
    let settled = false;
    const init = internals.cursorInit().finally(() => {
      settled = true;
    });
    let onAbort: (() => void) | undefined;
    try {
      await (signal
        ? Promise.race([
            init,
            new Promise<never>((_resolve, reject) => {
              onAbort = () => reject(signal.reason);
              signal.addEventListener("abort", onAbort, { once: true });
            }),
          ])
        : init);
      const response = internals.documents;
      if (!response) {
        throw new Error("MongoDB returned no reply for the cursor command.");
      }
      return response.toObject(MONGO_EXPORT_BSON_OPTIONS);
    } finally {
      if (onAbort) signal?.removeEventListener("abort", onAbort);
      if (settled) await close();
      else void init.then(close, () => undefined);
    }
  }

  private buildDbRef(database?: string): string {
    return `db.getSiblingDB(${JSON.stringify(database || this.defaultDatabaseName())})`;
  }

  private buildCollectionRef(dbRef: string, collectionName: string): string {
    return /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(collectionName)
      ? `${dbRef}.${collectionName}`
      : `${dbRef}.getCollection(${JSON.stringify(collectionName)})`;
  }

  private async getCollectionDefinition(
    database: string,
    table: string,
  ): Promise<{
    type: "collection" | "view";
    options: Record<string, unknown>;
  }> {
    const collection = (
      await this.requireDb(database)
        .listCollections(
          { name: table },
          { nameOnly: false, ...getMetadataSdkOptions() },
        )
        .toArray()
    ).find((entry) => entry.name === table);

    if (!collection) {
      throw new Error(`Collection "${table}" not found`);
    }

    const options =
      collection.options &&
      typeof collection.options === "object" &&
      !Array.isArray(collection.options)
        ? { ...(collection.options as Record<string, unknown>) }
        : {};
    delete options.uuid;

    return {
      type: collection.type === "view" ? "view" : "collection",
      options,
    };
  }

  tableRowDocument(
    row: Record<string, unknown>,
  ): Record<string, unknown> | undefined {
    return this.tableRowRawDocuments.get(row);
  }

  private toRow(document: Record<string, unknown>): Record<string, unknown> {
    const row = formatMongoQueryRow(document);
    this.tableRowRawDocuments.set(row, document);
    this.tableRowSchemas.set(
      row,
      new Map(
        Object.entries(document).map(([key, value]) => [
          key,
          inferMongoRowValueType(value),
        ]),
      ),
    );
    this.tableRowIdTypes.set(
      row,
      document._id instanceof ObjectId
        ? "objectId"
        : typeof document._id === "string"
          ? "string"
          : null,
    );
    return row;
  }

  private getTableRowValueTypes(
    row: Record<string, unknown>,
  ): Record<string, MongoValueTypeHint> {
    const schemas = this.tableRowSchemas.get(row);
    if (!schemas) return {};
    return Object.fromEntries(
      [...schemas].map(([name, schema]) => [name, { ...schema }]),
    );
  }

  private tablePageSdkOptions(
    request: DriverTablePageRequest,
  ): MongoSdkOptions {
    const timeoutMS = getQueryRemainingTimeoutMs({
      signal: request.signal,
      deadline: request.deadline,
    });
    return {
      ...(request.signal ? { signal: request.signal } : {}),
      ...(timeoutMS !== undefined ? { timeoutMS } : {}),
    };
  }

  private withDocumentColumns(
    columns: readonly ColumnTypeMeta[],
    documents: readonly Record<string, unknown>[],
    names: readonly string[] = [],
  ): ColumnTypeMeta[] {
    const extraNames = new Set(names);
    for (const document of documents) {
      for (const name of Object.keys(document)) extraNames.add(name);
    }
    for (const column of columns) extraNames.delete(column.name);
    return [
      ...columns,
      ...[...extraNames].map(
        (name): ColumnTypeMeta => ({
          name,
          type: "mixed",
          nativeType: "mixed",
          category: "other",
          nullable: true,
          defaultValue: undefined,
          isPrimaryKey: false,
          isForeignKey: false,
          filterable: false,
          filterOperators: [],
          valueSemantics: "plain",
          isReadOnly: true,
        }),
      ),
    ];
  }

  private readonly mongoExtendedSampleColumns = new WeakSet<ColumnTypeMeta>();

  private async describeSchemaColumns(
    database: string,
    table: string,
    limit: number,
    sdkOptions: () => MongoSdkOptions = getMetadataSdkOptions,
    writableSampleLimit = limit,
    onCollectionType?: (type: string | undefined) => void,
  ): Promise<ColumnTypeMeta[]> {
    const pointersByName = new Set<string>();
    const unknownPointers: Document[] = [];
    type Observation = {
      first: MongoSchemaType;
      firstNonNull?: MongoSchemaType;
      categories: Set<TypeCategory>;
      textNativeTypes: Set<string>;
    };
    const observe = (observation: Observation, value: unknown) => {
      const type = inferMongoSchemaType(value);
      if (observation.first.nativeType === "undefined")
        observation.first = type;
      if (value != null) {
        observation.firstNonNull ??= type;
        observation.categories.add(type.category);
        if (type.category === "text")
          observation.textNativeTypes.add(type.nativeType);
      }
    };
    const emptyObservation = (): Observation => ({
      first: { category: "other", nativeType: "undefined" },
      categories: new Set(),
      textNativeTypes: new Set(),
    });
    const fields = new Map<
      string,
      { sample: Observation; all: Observation; writable: boolean }
    >();
    let index = 0;
    for await (const document of await this.readSchemaDocuments(
      database,
      table,
      limit,
      sdkOptions,
    )) {
      let unknown = false;
      for (const [name, value] of Object.entries(document)) {
        let field = fields.get(name);
        if (!field) {
          if (fields.size >= MONGO_TABLE_COLUMN_LIMIT) {
            throwMongoTableColumnLimit();
          }
          field = {
            sample: emptyObservation(),
            all: emptyObservation(),
            writable: false,
          };
          fields.set(name, field);
        }
        if (index < writableSampleLimit) {
          field.writable = true;
          observe(field.sample, value);
        }
        observe(field.all, value);
        if (value instanceof DBRef) {
          const pointer = mongoWireIsDbPointer(value);
          if (pointer) pointersByName.add(name);
          else if (pointer === undefined) unknown = true;
        }
      }
      if (unknown) unknownPointers.push(document);
      index++;
    }
    const type = await this.collectionType(database, table, sdkOptions);
    onCollectionType?.(type);
    const isView = type === "view";
    if (unknownPointers.length) {
      const pointers = await this.findDbPointerFields(
        database,
        table,
        unknownPointers,
        sdkOptions,
      );
      for (const names of pointers.values()) {
        for (const name of names) pointersByName.add(name);
      }
    }
    const entries = [...fields];
    const idIndex = entries.findIndex(([name]) => name === "_id");
    if (!isView && idIndex > 0) entries.unshift(...entries.splice(idIndex, 1));
    return entries.map(([name, field]) => {
      const isPrimaryKey = !isView && name === "_id";
      const observation = field.writable ? field.sample : field.all;
      const { category, nativeType, bsonSubtype } = pointersByName.has(name)
        ? MONGO_DB_POINTER_TYPE
        : (observation.firstNonNull ?? observation.first);
      const filterable = category !== "spatial";
      const nullable = !isPrimaryKey;
      const observedCategories = observation.categories;
      const observedTextNativeTypes = observation.textNativeTypes;
      const filterOperators = new Set<FilterOperator>();
      let mixedNumericText = false;
      if (filterable) {
        const categories =
          observedCategories.size > 0 ? [...observedCategories] : [category];
        const isNumericCategory = (candidate: TypeCategory) =>
          candidate === "integer" ||
          candidate === "decimal" ||
          candidate === "float";
        const allNumeric = categories.every(isNumericCategory);
        const mixedTextAndNumeric =
          categories.includes("text") &&
          categories.some(isNumericCategory) &&
          observedTextNativeTypes.size === 1 &&
          observedTextNativeTypes.has("string") &&
          categories.every(
            (candidate) => candidate === "text" || isNumericCategory(candidate),
          );
        const operators =
          categories.length === 1
            ? categories[0] === "text" && observedTextNativeTypes.size > 1
              ? withoutExactTextFilterOperators(
                  filterOperatorsForCategory("text"),
                )
              : filterOperatorsForCategory(categories[0])
            : allNumeric
              ? filterOperatorsForCategory("decimal")
              : mixedTextAndNumeric
                ? (["like", "eq", "neq", "in"] as FilterOperator[])
                : [];
        mixedNumericText = mixedTextAndNumeric;
        for (const operator of operators) {
          filterOperators.add(operator);
        }
      }
      if (nullable) {
        for (const operator of resolveFilterOperators(category, {
          filterable: false,
          nullable: true,
        })) {
          filterOperators.add(operator);
        }
      }

      const column = {
        name,
        type: nativeType,
        nativeType,
        bsonSubtype,
        category,
        nullable,
        defaultValue: undefined,
        isPrimaryKey,
        primaryKeyOrdinal: isPrimaryKey ? 1 : undefined,
        // MongoDB refuses to change _id; a new document may still set it.
        ...(isPrimaryKey ? { insertOnly: true as const } : {}),
        isForeignKey: false,
        filterable,
        filterOperators: [...filterOperators],
        valueSemantics: "plain",
        ...(isUnsupportedMongoTableField(name) ||
        nativeType === "dbPointer" ||
        !field.writable
          ? { isReadOnly: true }
          : {}),
        ...(mixedNumericText ? { mongoMixedNumericText: true } : {}),
        ...(mixedNumericText ? { exactText: true as const } : {}),
        ...(filterable && observedTextNativeTypes.size > 1
          ? { mongoTextNativeTypes: [...observedTextNativeTypes].sort() }
          : {}),
      } satisfies ColumnTypeMeta;
      if (!field.writable) this.mongoExtendedSampleColumns.add(column);
      return column;
    });
  }

  /** Undefined when it cannot be read. */
  private async collectionType(
    database: string,
    table: string,
    sdkOptions: () => MongoSdkOptions = getMetadataSdkOptions,
  ): Promise<string | undefined> {
    const options = sdkOptions();
    try {
      const collections = await this.requireDb(database)
        .listCollections(
          { name: table },
          { ...MONGO_AUTHORIZED_COLLECTION_NAMES, ...options },
        )
        .toArray();
      return collections.find(({ name }) => name === table)?.type;
    } catch (error) {
      if (isMongoInterruption(error, options.signal)) throw error;
      return undefined;
    }
  }

  private async findDbPointerFields(
    database: string,
    table: string,
    documents: readonly Record<string, unknown>[],
    sdkOptions: () => MongoSdkOptions,
  ): Promise<Map<Record<string, unknown>, Set<string>>> {
    const pointers = new Map<Record<string, unknown>, Set<string>>();
    for (const document of documents) {
      const names = Object.keys(document).filter(
        (name) =>
          !isUnsupportedMongoTableField(name) &&
          isAmbiguousMongoDbRef(document[name]),
      );
      if (names.length > 0) pointers.set(document, new Set(names));
    }
    const candidates = [...pointers.keys()].filter((document) =>
      Object.hasOwn(document, "_id"),
    );
    if (candidates.length === 0) return pointers;
    const names = [
      ...new Set([...pointers.values()].flatMap((set) => [...set])),
    ];
    const options = sdkOptions();
    const typesById = new Map<string, Document>();
    try {
      const collection = this.requireDb(database).collection(table);
      const budget = new MongoTableReadBudget("schema sample");
      const cursor = collection.aggregate(
        [
          {
            $match: {
              _id: { $in: candidates.map((document) => document._id) },
            },
          },
          {
            $project: Object.fromEntries(
              names.map((name, index) => [`t${index}`, { $type: `$${name}` }]),
            ),
          },
        ],
        { ...options, ...MONGO_TABLE_BSON_OPTIONS },
      );
      for await (const { document } of iterateMongoTableCursor(
        cursor,
        budget.acceptBson,
        collection.bsonOptions?.enableUtf8Validation,
        options.signal,
      )) {
        typesById.set(mongoIdKey(document._id), document);
      }
    } catch (error) {
      if (isMongoInterruption(error, options.signal)) throw error;
      return pointers;
    }
    for (const document of candidates) {
      const types = typesById.get(mongoIdKey(document._id));
      const fields = pointers.get(document);
      if (!types || !fields) continue;
      for (const name of fields) {
        if (types[`t${names.indexOf(name)}`] === "object") fields.delete(name);
      }
    }
    return pointers;
  }

  private async prepareTableDbRefCells(
    request: DriverTablePageRequest,
    rows: readonly Record<string, unknown>[],
    budget: MongoTableReadBudget,
  ): Promise<void> {
    const documents = rows.flatMap((row) => {
      const document = this.tableRowRawDocuments.get(row);
      return document ? [document] : [];
    });
    const pointers = await this.findDbPointerFields(
      request.database,
      request.table,
      documents,
      () => this.tablePageSdkOptions(request),
    );
    for (const row of rows) {
      const document = this.tableRowRawDocuments.get(row);
      const schema = this.tableRowSchemas.get(row);
      for (const [name, value] of Object.entries(document ?? {})) {
        if (!(value instanceof DBRef)) continue;
        if (
          mongoWireIsDbPointer(value) ??
          (document && pointers.get(document)?.has(name))
        ) {
          schema?.set(name, MONGO_DB_POINTER_TYPE);
          continue;
        }
        const text = formatMongoTableDbRef(value);
        if (text === null) {
          schema?.set(name, { category: "other", nativeType: "bsonDbRef" });
        } else {
          row[name] = text;
          schema?.set(name, {
            category: "other",
            nativeType: "dbRef",
            dbRefTextVersion: 1,
          });
        }
      }
      budget.acceptDisplay(row);
    }
  }

  private async *readSchemaDocuments(
    database: string,
    table: string,
    limit: number,
    sdkOptions: () => MongoSdkOptions = getMetadataSdkOptions,
  ): AsyncGenerator<Document> {
    const collection = this.requireDb(database).collection(table);
    const options = sdkOptions();
    const budget = new MongoTableReadBudget("schema sample");
    let sampled = 0;
    try {
      for await (const { document } of iterateMongoTableCursor(
        collection
          .find({}, { ...options, ...MONGO_TABLE_BSON_OPTIONS })
          .limit(limit),
        budget.acceptBson,
        collection.bsonOptions?.enableUtf8Validation,
        options.signal,
      )) {
        yield document;
        sampled++;
      }
    } catch (error) {
      // The documents before the size limit are a sample too.
      if (sampled === 0 || !isRequestRefusal(error)) throw error;
    }
  }

  private async readRows(
    database: string,
    table: string,
    limit: number,
    sdkOptions: MongoSdkOptions = {},
    criteria: Record<string, unknown> = {},
    sizes?: WeakMap<Record<string, unknown>, number>,
    deleteWires?: WeakMap<Document, Uint8Array>,
    schemaColumns: readonly ColumnTypeMeta[] = [],
  ): Promise<Record<string, unknown>[]> {
    const collection = this.requireDb(database).collection(table);
    const budget = new MongoTableReadBudget("client-side filter or sort");
    const rows: Record<string, unknown>[] = [];
    const names = new Set(schemaColumns.map(({ name }) => name));
    for await (const { document, bsonBytes, wire } of iterateMongoTableCursor(
      collection
        .find(criteria, {
          ...sdkOptions,
          ...MONGO_TABLE_BSON_OPTIONS,
        })
        .limit(limit),
      budget.acceptBson,
      collection.bsonOptions?.enableUtf8Validation,
      sdkOptions.signal,
    )) {
      addMongoTableColumnNames(names, document);
      const row = this.toRow(document);
      budget.acceptDisplay(row);
      sizes?.set(row, bsonBytes);
      if (wire) deleteWires?.set(document, wire);
      rows.push(row);
    }
    return rows;
  }

  private normalizeCriteria(
    criteria: Record<string, unknown>,
  ): Record<string, unknown> {
    return { ...criteria };
  }

  private normalizeFilterCriteria(
    filter: Record<string, unknown>,
  ): Record<string, unknown> {
    const normalized = this.normalizeCriteria(filter);
    if (Array.isArray(normalized.$or)) {
      normalized.$or = normalized.$or.map((item) =>
        item !== null && typeof item === "object"
          ? this.normalizeCriteria(item as Record<string, unknown>)
          : item,
      );
    }
    if (Array.isArray(normalized.$and)) {
      normalized.$and = normalized.$and.map((item) =>
        item !== null && typeof item === "object"
          ? this.normalizeCriteria(item as Record<string, unknown>)
          : item,
      );
    }
    return normalized;
  }

  private shouldUseClientSideFiltering(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): boolean {
    if (filters.length === 0 || columns.length === 0) {
      return false;
    }

    const columnMap = new Map(columns.map((column) => [column.name, column]));
    return filters.some((filter) => {
      if (isUnsupportedMongoTableField(filter.column)) {
        return true;
      }
      if (filter.operator !== "like" && filter.operator !== "ilike") {
        return false;
      }

      const column = columnMap.get(filter.column);
      if (!column) {
        return false;
      }

      return (
        column.category === "json" ||
        column.category === "array" ||
        MONGO_CLIENT_SIDE_LIKE_NATIVE_TYPES.has(column.nativeType) ||
        (column.mongoTextNativeTypes ?? []).some((type) =>
          MONGO_CLIENT_SIDE_LIKE_NATIVE_TYPES.has(type),
        )
      );
    });
  }

  private serializeMongosh(value: unknown): string {
    if (value === null) return "null";
    if (value === undefined) return "undefined";
    if (typeof value === "boolean") return String(value);
    if (typeof value === "number") return String(value);
    if (typeof value === "bigint") return `${value}n`;
    if (typeof value === "string") {
      return JSON.stringify(value);
    }
    if (value instanceof Date) {
      return `new Date(${JSON.stringify(value.toISOString())})`;
    }
    if (value instanceof ObjectId) {
      return `ObjectId(${JSON.stringify(value.toHexString())})`;
    }
    if (value instanceof RegExp) {
      return `new RegExp(${JSON.stringify(value.source)}, ${JSON.stringify(value.flags)})`;
    }
    if (value instanceof UUID) {
      const bytes = bsonBinaryBytes(value);
      return `new BinData(4, ${JSON.stringify(bytes?.toString("base64") ?? "")})`;
    }
    if (value instanceof Binary) {
      const bytes = bsonBinaryBytes(value);
      return `new BinData(${bsonBinarySubtype(value) ?? 0}, ${JSON.stringify(bytes?.toString("base64") ?? "")})`;
    }
    if (value instanceof DBRef) {
      if (Object.keys(value.fields).length > 0 || value.db === "") {
        return this.serializeMongosh(mongoDbRefDocument(value));
      }
      return `new DBRef(${JSON.stringify(value.collection)}, ${this.serializeMongosh(value.oid)}${value.db ? `, ${JSON.stringify(value.db)}` : ""})`;
    }
    if (value instanceof BSONSymbol) {
      return `new BSONSymbol(${JSON.stringify(String(value))})`;
    }
    if (value instanceof Decimal128) {
      return `new NumberDecimal(${JSON.stringify(value.toString())})`;
    }
    if (value instanceof Int32) {
      return `new NumberInt(${JSON.stringify(value.toString())})`;
    }
    if (value instanceof Double) {
      return Number.isFinite(value.value) && !Object.is(value.value, -0)
        ? `Double(${String(value.value)})`
        : `Double(${JSON.stringify(Object.is(value.value, -0) ? "-0" : String(value.value))})`;
    }
    if (value instanceof Timestamp) {
      return `new Timestamp(${value.high >>> 0}, ${value.low >>> 0})`;
    }
    if (value instanceof Long) {
      return `new NumberLong(${JSON.stringify(value.toString())})`;
    }
    if (value instanceof Code) {
      const scope = bsonCodeScope(value);
      return scope
        ? `new Code(${JSON.stringify(value.code)}, ${this.serializeMongosh(scope)})`
        : `new Code(${JSON.stringify(value.code)})`;
    }
    if (value instanceof BSONRegExp) {
      return `new BSONRegExp(${JSON.stringify(value.pattern)}, ${JSON.stringify(value.options)})`;
    }
    if (value instanceof MinKey) {
      return "MinKey()";
    }
    if (value instanceof MaxKey) {
      return "MaxKey()";
    }
    if (Array.isArray(value)) {
      return `[${value.map((v) => this.serializeMongosh(v)).join(", ")}]`;
    }
    if (typeof value === "object") {
      const entries = Object.entries(value as Record<string, unknown>).map(
        ([k, v]) => {
          const serializedKey =
            k === "__proto__" ? `[${JSON.stringify(k)}]` : JSON.stringify(k);
          return `${serializedKey}: ${this.serializeMongosh(v)}`;
        },
      );
      if (entries.length === 0) return "{}";
      return `{ ${entries.join(", ")} }`;
    }
    return JSON.stringify(value);
  }

  private normalizeInlineFilters(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): FilterExpression[] {
    if (filters.length === 0 || columns.length === 0) {
      return [...filters];
    }

    const columnMap = new Map(columns.map((column) => [column.name, column]));
    return filters.map((filter) => {
      const column = columnMap.get(filter.column);
      if (!column || !("value" in filter)) {
        return filter;
      }

      const normalized = this.normalizeFilterValue(
        column,
        filter.operator,
        filter.value,
      );
      if (normalized === undefined) {
        return filter;
      }
      if (
        filter.operator === "between" &&
        column.nativeType === "date" &&
        Array.isArray(normalized)
      ) {
        assertFilterBetweenOrder(
          { name: column.name, category: "datetime" },
          normalized,
          filter.value,
        );
      }

      return {
        ...filter,
        value: normalized,
      } as FilterExpression;
    });
  }

  private normalizeInlineFilterScalar(
    column: ColumnTypeMeta,
    value: string,
  ): string {
    const trimmed = unwrapQuotedMongoDisplay(value);
    if (
      trimmed &&
      (column.nativeType === "date" || column.nativeType === "timestamp")
    ) {
      const parsed = parseMongoTemporalInput(trimmed, column.nativeType);
      if (!parsed) {
        throw markRequestRefusal(
          new Error(
            `Invalid MongoDB ${column.nativeType} filter value ${JSON.stringify(trimmed)}. Use YYYY-MM-DD or YYYY-MM-DD HH:MM[:SS[.fff]] with an optional Z or ±HH:MM offset${column.nativeType === "timestamp" ? ", or Timestamp(seconds, increment)" : ""}.`,
          ),
        );
      }
      return String(formatMongoDisplayValue(parsed));
    }
    if (
      column.category === "binary" ||
      column.category === "datetime" ||
      column.nativeType === "objectId"
    ) {
      const binary =
        column.category === "binary"
          ? parseExtendedJsonBinary(trimmed)
          : undefined;
      let coerced: unknown;
      try {
        coerced = binary ?? this.coerceInputValue(trimmed, column);
      } catch (error) {
        if (column.category !== "binary") throw error;
        return trimmed;
      }
      if (
        column.category === "binary" &&
        coerced instanceof Binary &&
        coerced.sub_type !== binarySubtypeFromColumn(column)
      ) {
        // 0x text stands for the column's subtype only.
        return `BinData(${coerced.sub_type}, ${JSON.stringify(coerced.toString("base64"))})`;
      }
      const formatted = this.formatOutputValue(coerced, column);
      return typeof formatted === "string" ? formatted : String(formatted);
    }

    return trimmed;
  }

  private buildMongoSingleRowQueryResult(
    row: Record<string, unknown>,
    startedAt: number,
    affectedRows?: number,
  ): QueryResult {
    const columns = Object.keys(row);
    return {
      columns,
      columnMeta: columns.map((column) => mongoQueryColumnMeta([row[column]])),
      rows: [mapRowToQueryRow(row, columns)],
      rowCount: 1,
      affectedRows,
      executionTimeMs: Date.now() - startedAt,
    };
  }

  private buildMongoCommandQueryResult(
    commandName: string | undefined,
    document: Record<string, unknown>,
    startedAt: number,
    preserveBson = true,
    omitRawWriteDiagnostics = false,
  ): QueryResult {
    const display = promoteMongoCommandDisplayDocument(document);
    const writeErrors: unknown[] = Array.isArray(display.writeErrors)
      ? display.writeErrors
      : [];
    const writeErrorCount = Math.max(
      writeErrors.length,
      typeof display.nErrors === "number" &&
        Number.isSafeInteger(display.nErrors)
        ? display.nErrors
        : 0,
    );
    const describeCode = (value: unknown): string => {
      const code =
        value && typeof value === "object" && "code" in value
          ? value.code
          : undefined;
      return typeof code === "number" && Number.isSafeInteger(code)
        ? ` (code ${code})`
        : "";
    };
    const writeConcernError = display.writeConcernError;
    const result = this.buildMongoSingleRowQueryResult(
      formatMongoQueryRow(
        omitRawWriteDiagnostics
          ? Object.fromEntries(
              Object.entries(display).filter(
                ([key]) =>
                  key !== "writeErrors" &&
                  key !== "writeConcernError" &&
                  key !== "writeConcernErrors" &&
                  !(key === "cursor" && writeErrorCount > 0),
              ),
            )
          : display,
      ),
      startedAt,
    );
    const replyCount =
      typeof display.n === "number" && Number.isSafeInteger(display.n)
        ? ` The server reported n=${display.n}.`
        : "";
    const writeReport =
      preserveBson &&
      writeErrorCount > 0 &&
      !(writeConcernError && typeof writeConcernError === "object")
        ? mongoCommandWriteReport(commandName, document, writeErrorCount)
        : undefined;
    const failure = [
      ...(writeErrorCount > 0
        ? [
            `The server reported ${writeErrorCount} write error(s)${describeCode(writeErrors[0])}.`,
          ]
        : []),
      ...(writeConcernError && typeof writeConcernError === "object"
        ? [
            `The server reported a write concern error${describeCode(writeConcernError)}.`,
          ]
        : []),
    ].join(" ");
    return {
      ...result,
      ...(preserveBson && !omitRawWriteDiagnostics
        ? {
            exportRows: [this.mapBsonQueryExportRow(document, result.columns)],
            serializeJsonExportRow: serializeMongoJsonExportRow,
          }
        : {}),
      ...(failure
        ? {
            error: `${failure}${replyCount} Some writes may already have been applied.`,
          }
        : {}),
      ...(writeReport ? { writeReport, serverReportedError: true } : {}),
    };
  }

  private buildMongoDocumentRowsQueryResult(
    docs: readonly Record<string, unknown>[],
    startedAt: number,
    rowLimit = MONGODB_QUERY_HARD_CAP,
  ): QueryResult {
    const truncated = docs.length > rowLimit;
    const retainedDocs = truncated ? docs.slice(0, rowLimit) : docs;
    const rows = retainedDocs.map(formatMongoQueryRow);
    const columns = inferColumnsFromRows(rows, "_id").map(
      (column) => column.name,
    );
    const missingCells = this.queryMissingCells(rows, columns);
    return {
      columns,
      columnMeta: columns.map((column) =>
        mongoQueryColumnMeta(retainedDocs.map((doc) => doc[column])),
      ),
      rows: rows.map((row) => mapRowToQueryRow(row, columns)),
      exportRows: retainedDocs.map((document) =>
        this.mapBsonQueryExportRow(document, columns),
      ),
      serializeJsonExportRow: serializeMongoJsonExportRow,
      ...(missingCells.length ? { missingCells } : {}),
      rowCount: rows.length,
      executionTimeMs: Date.now() - startedAt,
      ...(truncated ? { truncated: true } : {}),
    };
  }

  private mapQueryResultRowsToObjects(
    result: QueryResult,
  ): Record<string, unknown>[] {
    const missing = new Set(
      result.missingCells?.map(
        ({ rowIndex, columnIndex }) => `${rowIndex}:${columnIndex}`,
      ),
    );
    return result.rows.map((row, rowIndex) =>
      Object.fromEntries(
        result.columns.flatMap((column, index) =>
          missing.has(`${rowIndex}:${index}`)
            ? []
            : [[column, row[colKey(index)]]],
        ),
      ),
    );
  }

  private queryMissingCells(
    rows: readonly Record<string, unknown>[],
    columns: readonly string[],
  ): NonNullable<QueryResult["missingCells"]> {
    const missing: NonNullable<QueryResult["missingCells"]> = [];
    rows.forEach((row, rowIndex) => {
      columns.forEach((column, columnIndex) => {
        if (!Object.hasOwn(row, column))
          missing.push({ rowIndex, columnIndex });
      });
    });
    return missing;
  }

  private mapBsonQueryExportRow(
    document: Record<string, unknown>,
    columns: string[],
  ): Record<string, unknown> {
    const mapped: Record<string, unknown> = {};
    columns.forEach((column, index) => {
      if (Object.hasOwn(document, column))
        mapped[colKey(index)] = document[column];
    });
    return mapped;
  }

  private isSystemNamespace(name: string): boolean {
    return /^system\./i.test(name);
  }
}
