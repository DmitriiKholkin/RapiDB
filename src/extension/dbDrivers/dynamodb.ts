import * as https from "node:https";
import { setTimeout as delay } from "node:timers/promises";
import {
  type AttributeValue,
  BatchGetItemCommand,
  type BatchGetItemCommandOutput,
  BatchGetItemInput$,
  BatchWriteItemCommand,
  type BatchWriteItemCommandOutput,
  BatchWriteItemInput$,
  DeleteItemCommand,
  type DeleteItemCommandInput,
  type DeleteItemCommandOutput,
  DeleteItemInput$,
  DescribeTableCommand,
  DynamoDBClient,
  GetItemCommand,
  type GetItemCommandOutput,
  GetItemInput$,
  type GlobalSecondaryIndexDescription,
  ListTablesCommand,
  type LocalSecondaryIndexDescription,
  type Projection,
  type ProvisionedThroughputDescription,
  PutItemCommand,
  type PutItemCommandInput,
  type PutItemCommandOutput,
  PutItemInput$,
  QueryCommand,
  type QueryCommandInput,
  type QueryCommandOutput,
  QueryInput$,
  ScanCommand,
  type ScanCommandInput,
  type ScanCommandOutput,
  ScanInput$,
  type TableDescription,
  TransactGetItemsCommand,
  type TransactGetItemsCommandOutput,
  TransactGetItemsInput$,
  TransactWriteItemsCommand,
  TransactWriteItemsInput$,
  UpdateItemCommand,
  type UpdateItemCommandInput,
  type UpdateItemCommandOutput,
  UpdateItemInput$,
} from "@aws-sdk/client-dynamodb";
import { marshall, NumberValueImpl, unmarshall } from "@aws-sdk/util-dynamodb";
import { NormalizedSchema } from "@smithy/core/schema";
import { NodeHttpHandler } from "@smithy/node-http-handler";
import {
  DYNAMODB_NATIVE_CELL_VALUE_PREFIX,
  getDynamoDbNativeCellValidationError,
  parseDynamoDbBinarySetEntries,
  parseDynamoDbBinarySetInput,
  parseDynamoDbNumberSetEntries,
  parseDynamoDbNumberSetInput,
  parseDynamoDbStringSetInput,
  validateDynamoDbNumberPrecision,
} from "../../shared/dynamodbCellInput";
import {
  type DynamoDbNativeOperationName,
  inferDynamoDbNativeOperationName,
  parseDynamoDbNativeQueryInputs,
} from "../../shared/dynamodbNative";
import { compareNumericTokens } from "../../shared/numericNormalization";
import type { PrimaryKeyRole } from "../../shared/tableTypes";
import type { ConnectionConfig } from "../connectionManager";
import {
  getRuntimeOverrides,
  getSshHttpAgentTransport,
  getSshTcpForwardTransport,
  getTlsServername,
} from "../driverRuntimeConfig";
import {
  isRawNumberToken,
  parseJsonPreservingRawNumbers,
} from "../utils/jsonCanonical";
import { allowReadOnlyQuery, denyReadOnlyQuery } from "../utils/readOnlyGuards";
import { deleteRowsSequentially, prepareDeleteBatch } from "./deleteOutcomes";
import {
  DynamoDBSshRequestHandler,
  resolveDynamoDBEndpoint,
  routeDynamoDBStsThroughSsh,
} from "./dynamodbConnection";
import {
  type DynamoDBTarget,
  DynamoDBTargetChangedError,
} from "./dynamodbTarget";
import { assertFilterBetweenOrder } from "./filterOperands";
import { getMetadataContext } from "./metadataCancellation";
import { MutationNotExecutedError } from "./mutationExecutionState";
import {
  applyFilters,
  applySort,
  createNoSqlUnsupportedMetadataHandlers,
  inferColumnsFromRows,
  ownField,
  pageRows,
  splitInFilterValues,
} from "./nosqlUtils";
import {
  firstScriptRequestFailure,
  isServerReportedQueryError,
  markQueryNoEffect,
  markQueryNotSent,
  withReportedQueryError,
} from "./queryErrorOutcome";
import { markRequestRefusal } from "./requestRefusal";
import { isQueryAbort, throwIfQueryCancelled } from "./timeout";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  DatabaseInfo,
  DriverDeleteRowsRequest,
  DriverEntityManifest,
  DriverInsertRowRequest,
  DriverMutationResult,
  DriverOperationContext,
  DriverSortConfig,
  DriverTableExportChunk,
  DriverTablePageRequest,
  DriverTablePageResult,
  DriverUpdateRowOutcome,
  DriverUpdateRowsRequest,
  FilterConditionResult,
  FilterExpression,
  FilterOperator,
  IDBDriver,
  IndexMeta,
  MongoValueTypeHint,
  PaginationResult,
  QueryExecutionOptions,
  QueryResult,
  SchemaInfo,
  TableInfo,
  TransactionOperation,
  TypeCategory,
  ValueSemantics,
} from "./types";
import {
  completeDriverUpdateRowsResult,
  DriverUpdateRowsError,
  failedDriverUpdateRows,
} from "./updateRowOutcomes";

const DYNAMODB_READ_ONLY_QUERY_REASON =
  "[RapiDB] Read-only DynamoDB connections allow only GetItem, BatchGetItem, Query, Scan, and TransactGetItems requests.";

const READ_ONLY_DYNAMODB_OPERATIONS = new Set<DynamoDbNativeOperationName>([
  "BatchGetItem",
  "GetItem",
  "Query",
  "Scan",
  "TransactGetItems",
]);

const DYNAMODB_CREATE_TABLE_REQUEST_FIELDS = [
  "AttributeDefinitions",
  "BillingMode",
  "DeletionProtectionEnabled",
  "GlobalSecondaryIndexes",
  "KeySchema",
  "LocalSecondaryIndexes",
  "OnDemandThroughput",
  "ProvisionedThroughput",
  "SSESpecification",
  "StreamSpecification",
  "TableClass",
  "Tags",
  "WarmThroughput",
] as const;

// The members of each request in the DynamoDB API. The SDK sends only
// these and drops any other without a word: RapiDB refuses them instead.
const DYNAMODB_REQUEST_MEMBERS: Record<
  DynamoDbNativeOperationName,
  readonly string[]
> = {
  PutItem: [
    "TableName",
    "Item",
    "ConditionExpression",
    "ConditionalOperator",
    "Expected",
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "ReturnConsumedCapacity",
    "ReturnItemCollectionMetrics",
    "ReturnValues",
    "ReturnValuesOnConditionCheckFailure",
  ],
  UpdateItem: [
    "TableName",
    "Key",
    "UpdateExpression",
    "AttributeUpdates",
    "ConditionExpression",
    "ConditionalOperator",
    "Expected",
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "ReturnConsumedCapacity",
    "ReturnItemCollectionMetrics",
    "ReturnValues",
    "ReturnValuesOnConditionCheckFailure",
  ],
  DeleteItem: [
    "TableName",
    "Key",
    "ConditionExpression",
    "ConditionalOperator",
    "Expected",
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "ReturnConsumedCapacity",
    "ReturnItemCollectionMetrics",
    "ReturnValues",
    "ReturnValuesOnConditionCheckFailure",
  ],
  GetItem: [
    "TableName",
    "Key",
    "AttributesToGet",
    "ConsistentRead",
    "ExpressionAttributeNames",
    "ProjectionExpression",
    "ReturnConsumedCapacity",
  ],
  Query: [
    "TableName",
    "IndexName",
    "KeyConditionExpression",
    "KeyConditions",
    "FilterExpression",
    "QueryFilter",
    "ConditionalOperator",
    "ProjectionExpression",
    "AttributesToGet",
    "Select",
    "ConsistentRead",
    "ScanIndexForward",
    "Limit",
    "ExclusiveStartKey",
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "ReturnConsumedCapacity",
  ],
  Scan: [
    "TableName",
    "IndexName",
    "FilterExpression",
    "ScanFilter",
    "ConditionalOperator",
    "ProjectionExpression",
    "AttributesToGet",
    "Select",
    "ConsistentRead",
    "Limit",
    "ExclusiveStartKey",
    "Segment",
    "TotalSegments",
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "ReturnConsumedCapacity",
  ],
  BatchGetItem: ["RequestItems", "ReturnConsumedCapacity"],
  BatchWriteItem: [
    "RequestItems",
    "ReturnConsumedCapacity",
    "ReturnItemCollectionMetrics",
  ],
  TransactGetItems: ["TransactItems", "ReturnConsumedCapacity"],
  TransactWriteItems: [
    "TransactItems",
    "ClientRequestToken",
    "ReturnConsumedCapacity",
    "ReturnItemCollectionMetrics",
  ],
};

// The input shape of each action, as the installed SDK serializes it.
const DYNAMODB_REQUEST_SHAPES: Record<
  DynamoDbNativeOperationName,
  typeof PutItemInput$
> = {
  PutItem: PutItemInput$,
  UpdateItem: UpdateItemInput$,
  DeleteItem: DeleteItemInput$,
  GetItem: GetItemInput$,
  Query: QueryInput$,
  Scan: ScanInput$,
  BatchGetItem: BatchGetItemInput$,
  BatchWriteItem: BatchWriteItemInput$,
  TransactGetItems: TransactGetItemsInput$,
  TransactWriteItems: TransactWriteItemsInput$,
};

function describeJsonKind(value: unknown): string {
  if (Array.isArray(value)) return "an array";
  if (typeof value === "object") return "an object";
  if (typeof value === "boolean") return String(value);
  return `a ${typeof value}`;
}

/**
 * Checks a request against its action's input shape at every depth. The SDK
 * serializes only the members of each structure and drops a null member, map
 * value or list entry without a word, so the request it sends would differ
 * from the one shown: RapiDB refuses it instead, naming where.
 */
function assertDynamoRequestShape(
  operation: DynamoDbNativeOperationName,
  input: Record<string, unknown>,
): void {
  // `owner` is the structure the value is in, as the AWS API names it.
  function refuse(path: string, owner: string, problem: string): never {
    throw new Error(
      `"${path}" (in ${owner}) in this ${operation} request ${problem} RapiDB sends nothing.`,
    );
  }
  function visit(
    shape: NormalizedSchema,
    value: unknown,
    path: string,
    owner: string,
  ): void {
    if (value === null || value === undefined) {
      refuse(
        path,
        owner,
        "is null: the AWS SDK would drop it without a word, so the request would run without it. Remove it or give it a value.",
      );
    }
    if (shape.isStructSchema()) {
      const name = shape.getName() ?? owner;
      if (!isRecord(value)) {
        refuse(
          path,
          owner,
          `must be an object (${name}), not ${describeJsonKind(value)}.`,
        );
      }
      const members = new Map(shape.structIterator());
      const taken = [...members.keys()].join(", ");
      const given = Object.keys(value);
      for (const member of given) {
        if (!members.has(member)) {
          refuse(
            path ? `${path}.${member}` : member,
            name,
            `is a member ${name} does not take: the AWS SDK would drop it without a word. ${name} takes: ${taken}.`,
          );
        }
      }
      if (shape.isUnionSchema() && given.length !== 1) {
        refuse(
          path,
          owner,
          `must have exactly one ${name} member (${taken}); it has ${given.length > 0 ? given.join(", ") : "none"}.`,
        );
      }
      for (const member of given) {
        visit(
          members.get(member) as NormalizedSchema,
          value[member],
          path ? `${path}.${member}` : member,
          name,
        );
      }
      return;
    }
    if (shape.isListSchema()) {
      if (!Array.isArray(value)) {
        refuse(
          path,
          owner,
          `must be an array, not ${describeJsonKind(value)}.`,
        );
      }
      value.forEach((entry, index) => {
        visit(shape.getValueSchema(), entry, `${path}[${index}]`, owner);
      });
      return;
    }
    if (shape.isMapSchema()) {
      if (!isRecord(value)) {
        refuse(
          path,
          owner,
          `must be an object, not ${describeJsonKind(value)}.`,
        );
      }
      for (const [key, entry] of Object.entries(value)) {
        // The SDK builds a map by assignment: this key would set the map's
        // prototype, so the entry would not be sent.
        if (key === "__proto__") {
          refuse(
            `${path}[${JSON.stringify(key)}]`,
            owner,
            "is a key the AWS SDK cannot send: it would drop the entry without a word, so the request would run without it. Rename it, or write it with another tool.",
          );
        }
        visit(
          shape.getValueSchema(),
          entry,
          `${path}[${JSON.stringify(key)}]`,
          owner,
        );
      }
      return;
    }
    // A blob is a base64 string in the request text; decoding checks it.
    const expected = shape.isBlobSchema()
      ? typeof value === "string" || "a base64 string"
      : shape.isStringSchema()
        ? typeof value === "string" || "a string"
        : shape.isBooleanSchema()
          ? typeof value === "boolean" || "true or false"
          : shape.isNumericSchema()
            ? (typeof value === "number" && Number.isFinite(value)) ||
              "a finite number"
            : "a value RapiDB can check";
    if (expected !== true) {
      refuse(
        path,
        owner,
        `must be ${expected}, not ${describeJsonKind(value)}.`,
      );
    }
  }
  const root = NormalizedSchema.of(DYNAMODB_REQUEST_SHAPES[operation]);
  visit(root, input, "", root.getName() ?? operation);
}

import { resolveFilterOperators } from "./types";

const DYNAMODB_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table"],
  tableSections: {
    columns: "supported",
    constraints: "not_applicable",
    indexes: "supported",
    triggers: "not_applicable",
  },
};

const DYNAMODB_CURSOR_FETCH_LIMIT = 200;
const DYNAMODB_MAX_MATERIALIZED_ROWS = 5000;
const DYNAMODB_MAX_TRANSACT_ITEMS = 100;
const DYNAMODB_CURSOR_CACHE_MAX_SESSIONS = 100;
const DYNAMODB_CURSOR_SESSION_MAX_PAGE_STARTS = 100;
const DYNAMODB_CURSOR_HISTORY_LIMIT = 256;
const DYNAMODB_EMPTY_BINARY_CELL_MARKER = "0x (empty binary)";
const DYNAMODB_EMPTY_BINARY_TEXT_PATTERN = /^\\*0x \(empty binary\)$/;
const DYNAMODB_ESCAPED_EMPTY_BINARY_TEXT_PATTERN = /^\\+0x \(empty binary\)$/;
const DYNAMODB_NATIVE_CELL_TEXT_PATTERN =
  /^\\*DynamoDB native value \(nested sets\/binary\): /;
const DYNAMODB_ESCAPED_NATIVE_CELL_TEXT_PATTERN =
  /^\\+DynamoDB native value \(nested sets\/binary\): /;
const DYNAMODB_NUMBER_RE = /^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$/;
const DYNAMODB_TABLE_FILTER_ERROR_PREFIX = "Invalid DynamoDB table filter:";
export const DYNAMODB_KEY_REQUEST_RULE =
  'A body of only TableName and Key, such as {"TableName":"T","Key":{"PK":{"S":"a"}}}, is a GetItem in run_query and the Query Editor and a DeleteItem in execute_write; a Key with ReturnValues, ConditionExpression or Expected is always a DeleteItem.';
function isBareDynamoKeyRequest(input: Record<string, unknown>): boolean {
  const keys = Object.keys(input);
  return (
    keys.length === 2 && keys.includes("TableName") && keys.includes("Key")
  );
}
// The IN comparator of a condition expression takes at most 100 operands.
const DYNAMODB_MAX_IN_OPERANDS = 100;
// No expression string may be longer than 4 KB.
const DYNAMODB_MAX_EXPRESSION_BYTES = 4096;
const DYNAMODB_READ_MAX_ATTEMPTS = 8;
const DYNAMODB_READ_RETRY_BASE_DELAY_MS = 50;
const DYNAMODB_READ_RETRY_MAX_DELAY_MS = 600;
const DYNAMODB_READ_RETRY_BUDGET_MS = 1800;
const DYNAMODB_RETRYABLE_READ_ERRORS = new Set([
  "ProvisionedThroughputExceededException",
  "RequestLimitExceeded",
  "ThrottlingException",
  "TooManyRequestsException",
  "InternalServerError",
  "ServiceUnavailable",
]);
const DYNAMODB_THROTTLED_WRITE_ERRORS = new Set([
  "ProvisionedThroughputExceededException",
  "RequestLimitExceeded",
  "ThrottlingException",
]);

function canonicalDynamoNumber(value: unknown): string | null {
  const text =
    value instanceof NumberValueImpl
      ? value.value
      : typeof value === "number" && Number.isFinite(value)
        ? String(value)
        : typeof value === "bigint"
          ? value.toString()
          : typeof value === "string"
            ? value.trim()
            : null;
  if (!text || !DYNAMODB_NUMBER_RE.test(text)) return null;

  const match = text.match(
    /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/,
  );
  if (!match) return null;
  const sign = match[1] === "-" ? "-" : "";
  const integerDigits = match[2] ?? "0";
  const fractionDigits = match[3] ?? match[4] ?? "";
  const exponent = Number(match[5] ?? "0");
  if (!Number.isSafeInteger(exponent)) return null;

  let digits = `${integerDigits}${fractionDigits}`.replace(/^0+/, "");
  if (!digits) return "0";
  let power = exponent - fractionDigits.length;
  while (digits.endsWith("0")) {
    digits = digits.slice(0, -1);
    power += 1;
  }
  return `${sign}${digits}e${power}`;
}

function parseDynamoContainsNeedle(
  value: string,
  nativeType?: string,
):
  | { kind: "string"; value: string }
  | { kind: "number"; value: string }
  | { kind: "binary"; value: string }
  | { kind: "boolean"; value: boolean } {
  if (nativeType === "string") return { kind: "string", value };
  const trimmed = value.trim();
  const boolean = /^BOOL\((true|false)\)$/i.exec(trimmed);
  if (boolean) {
    return { kind: "boolean", value: boolean[1].toLowerCase() === "true" };
  }
  try {
    const parsed = JSON.parse(trimmed) as unknown;
    if (typeof parsed === "string") return { kind: "string", value: parsed };
  } catch {}
  const binary = /^B\((0x[0-9a-f]*)\)$/i.exec(trimmed);
  if (binary) return { kind: "binary", value: binary[1] };
  const numeric = /^N\((.*)\)$/i.exec(trimmed);
  if (numeric && DYNAMODB_NUMBER_RE.test(numeric[1]))
    return { kind: "number", value: numeric[1] };
  if (nativeType === "binary set" && /^0x[0-9a-f]*$/i.test(trimmed))
    return { kind: "binary", value: trimmed };
  if (nativeType === "number set" && DYNAMODB_NUMBER_RE.test(trimmed))
    return { kind: "number", value: trimmed };
  return { kind: "string", value };
}

function decodeDynamoCellInput(value: string, binaryContext = false) {
  if (
    DYNAMODB_ESCAPED_EMPTY_BINARY_TEXT_PATTERN.test(value) ||
    DYNAMODB_ESCAPED_NATIVE_CELL_TEXT_PATTERN.test(value)
  ) {
    return value.slice(1);
  }
  return binaryContext && value === DYNAMODB_EMPTY_BINARY_CELL_MARKER
    ? Buffer.alloc(0)
    : value;
}
const DYNAMODB_UNSUPPORTED_METADATA =
  createNoSqlUnsupportedMetadataHandlers("DynamoDB");

type IndexedFilter = {
  index: number;
  filter: FilterExpression;
};

type ExpressionState = {
  names: Record<string, string>;
  values: Record<string, AttributeValue>;
  nameCounter: number;
  valueCounter: number;
  nameByColumn: Map<string, string>;
};

type DynamoSecondaryIndexSchema = {
  name: string;
  partitionKey: string;
  sortKey?: string;
  projectionType?: string;
  indexStatus?: string;
  type: "global" | "local";
};

type DynamoTableSchema = {
  keys: string[];
  keyRoles: Map<string, PrimaryKeyRole>;
  attrTypes: Map<string, string>;
  partitionKey?: string;
  sortKey?: string;
  secondaryIndexes: DynamoSecondaryIndexSchema[];
};

type GetItemReadPlan = {
  kind: "getItem";
  table: string;
  schema: DynamoTableSchema;
  key: Record<string, unknown>;
  requestSignature: string;
};

type QueryReadPlan = {
  kind: "query";
  table: string;
  schema: DynamoTableSchema;
  baseInput: Omit<QueryCommandInput, "ExclusiveStartKey" | "Limit">;
  requestSignature: string;
  sortKeyName?: string;
};

type ScanReadPlan = {
  kind: "scan";
  table: string;
  schema: DynamoTableSchema;
  baseInput: Omit<ScanCommandInput, "ExclusiveStartKey" | "Limit">;
  requestSignature: string;
};

type DynamoReadPlan = GetItemReadPlan | QueryReadPlan | ScanReadPlan;

type ReadStepResult = {
  rows: Record<string, unknown>[];
  nextCursor?: Record<string, AttributeValue>;
};

type MaterializedReadResult = {
  rows: Record<string, unknown>[];
  truncated: boolean;
};

type DynamoCursorCycle = {
  checkpoint?: string;
  interval: number;
  distance: number;
};

type DynamoCursorHistory = {
  recent: Map<string, true>;
  cycle: DynamoCursorCycle;
};

type DynamoCursorSession = {
  pageStarts: Map<number, Record<string, AttributeValue> | undefined>;
  cursorPages: Map<string, number>;
  cursorCycle: DynamoCursorCycle & { nextPage: number };
  terminalPage: number | null;
  totalCount?: number;
};

type QueryDispatchResult = {
  rows: Record<string, unknown>[];
  responseMetadata?: Record<string, unknown>;
  affectedRows?: number;
  /**
   * What a write request's reply shows about the data: it changed an item,
   * it changed none, or it does not say. A successful request is not proof
   * of a change: a PutItem of an identical item or an UpdateItem that sets
   * the values an item already has changes nothing, with the same reply.
   */
  writeEffect?: "changed" | "unchanged" | "unknown";
  /**
   * BatchWriteItem: the requests sent and those DynamoDB left unprocessed.
   */
  batchWrites?: {
    requested: number;
    unprocessed: unknown[];
  };
};

/**
 * One AttributeValue (as the SDK takes or returns it) in a form where values
 * DynamoDB stores alike compare equal: numbers normalized, sets and map keys
 * sorted, binary as hex. undefined for a shape it does not know.
 */
function canonicalDynamoAttribute(value: unknown): unknown {
  if (!isRecord(value)) return undefined;
  const keys = Object.keys(value).filter((key) => value[key] !== undefined);
  if (keys.length !== 1) return undefined;
  const [type] = keys;
  const entry = value[type];
  const hex = (bytes: unknown) =>
    bytes instanceof Uint8Array ? Buffer.from(bytes).toString("hex") : null;
  const sortedSet = (members: unknown, map: (m: unknown) => string | null) => {
    if (!Array.isArray(members)) return undefined;
    const mapped = members.map(map);
    return mapped.every((member) => member !== null)
      ? (mapped as string[]).sort()
      : undefined;
  };
  let canonical: unknown;
  switch (type) {
    case "S":
      canonical = typeof entry === "string" ? entry : undefined;
      break;
    case "N":
      canonical =
        typeof entry === "string"
          ? (canonicalDynamoNumber(entry) ?? undefined)
          : undefined;
      break;
    case "B":
      canonical = hex(entry) ?? undefined;
      break;
    case "BOOL":
    case "NULL":
      canonical = typeof entry === "boolean" ? entry : undefined;
      break;
    case "SS":
      canonical = sortedSet(entry, (m) => (typeof m === "string" ? m : null));
      break;
    case "NS":
      canonical = sortedSet(entry, (m) =>
        typeof m === "string" ? canonicalDynamoNumber(m) : null,
      );
      break;
    case "BS":
      canonical = sortedSet(entry, hex);
      break;
    case "L": {
      if (!Array.isArray(entry)) return undefined;
      const items = entry.map(canonicalDynamoAttribute);
      canonical = items.includes(undefined) ? undefined : items;
      break;
    }
    case "M":
      canonical = canonicalDynamoItem(entry);
      break;
    default:
      return undefined;
  }
  return canonical === undefined ? undefined : [type, canonical];
}

/** An item's attributes in canonical form, as a string; see above. */
function canonicalDynamoItem(item: unknown): string | undefined {
  if (!isRecord(item)) return undefined;
  const entries: [string, unknown][] = [];
  for (const name of Object.keys(item).sort()) {
    const canonical = canonicalDynamoAttribute(item[name]);
    if (canonical === undefined) return undefined;
    entries.push([name, canonical]);
  }
  return JSON.stringify(entries);
}

/**
 * Whether an UpdateItem creates the item when none exists: a SET or ADD
 * does (an update of only REMOVE or DELETE leaves no item), as does a
 * legacy AttributeUpdates PUT or ADD.
 */
function dynamoUpdateCreatesItem(input: Record<string, unknown>): boolean {
  if (typeof input.UpdateExpression === "string") {
    // SET and ADD are reserved words: no attribute is named that bare.
    return /(?:^|[^\w#:])(?:SET|ADD)\s/i.test(input.UpdateExpression);
  }
  return (
    isRecord(input.AttributeUpdates) &&
    Object.values(input.AttributeUpdates).some(
      (update) =>
        isRecord(update) &&
        update.Action !== "DELETE" &&
        update.Value !== undefined,
    )
  );
}

// Keys of unprocessed BatchWriteItem requests listed in a write report; the
// count covers all of them.
const DYNAMODB_REPORTED_UNPROCESSED_KEYS = 20;

type DynamoReadContext = Pick<DriverTablePageRequest, "signal" | "deadline">;

function throwIfReadCancelled(context: DynamoReadContext): void {
  context.signal?.throwIfAborted();
  if (context.deadline !== undefined && Date.now() >= context.deadline) {
    throw new Error("DynamoDB read deadline exceeded.");
  }
}

function createReadCursorHistory(): DynamoCursorHistory {
  return {
    recent: new Map(),
    cycle: { interval: 1, distance: 0 },
  };
}

function rememberReadCursor<T>(
  recent: Map<string, T>,
  signature: string,
  value: T,
): void {
  recent.set(signature, value);
  if (recent.size > DYNAMODB_CURSOR_HISTORY_LIMIT) {
    const oldest = recent.keys().next().value;
    if (oldest !== undefined) recent.delete(oldest);
  }
}

function advanceReadCursorCycle(
  cycle: DynamoCursorCycle,
  signature: string,
): void {
  if (cycle.checkpoint === signature) {
    throw new Error(
      "DynamoDB read cursor repeated; stopped to avoid repeating rows.",
    );
  }
  cycle.distance += 1;
  if (cycle.distance >= cycle.interval) {
    cycle.checkpoint = signature;
    cycle.interval *= 2;
    cycle.distance = 0;
  }
}

type DynamoNativeCommandCtor = new (input: never) => object;

type DynamoNativeDispatchSpec = {
  readonly ctor: DynamoNativeCommandCtor;
  readonly invalidation: "none" | "table" | "requestItems" | "transactItems";
  readonly includeInputInResult: boolean;
};

const DYNAMO_SCALAR_FILTER_OPERATORS: Readonly<
  Partial<Record<FilterOperator, string>>
> = {
  eq: "=",
  neq: "<>",
  gt: ">",
  gte: ">=",
  lt: "<",
  lte: "<=",
};

const DYNAMO_NATIVE_DISPATCH_MAP: Readonly<
  Record<DynamoDbNativeOperationName, DynamoNativeDispatchSpec>
> = {
  GetItem: {
    ctor: GetItemCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "none",
    includeInputInResult: false,
  },
  Query: {
    ctor: QueryCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "none",
    includeInputInResult: true,
  },
  Scan: {
    ctor: ScanCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "none",
    includeInputInResult: true,
  },
  PutItem: {
    ctor: PutItemCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "table",
    includeInputInResult: true,
  },
  UpdateItem: {
    ctor: UpdateItemCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "table",
    includeInputInResult: true,
  },
  DeleteItem: {
    ctor: DeleteItemCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "table",
    includeInputInResult: true,
  },
  BatchGetItem: {
    ctor: BatchGetItemCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "none",
    includeInputInResult: false,
  },
  BatchWriteItem: {
    ctor: BatchWriteItemCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "requestItems",
    includeInputInResult: true,
  },
  TransactGetItems: {
    ctor: TransactGetItemsCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "none",
    includeInputInResult: false,
  },
  TransactWriteItems: {
    ctor: TransactWriteItemsCommand as unknown as DynamoNativeCommandCtor,
    invalidation: "transactItems",
    includeInputInResult: true,
  },
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isUnsupportedDynamoDbCreateTableInput(
  input: Record<string, unknown>,
): boolean {
  return (
    Object.hasOwn(input, "CreateTable") ||
    DYNAMODB_CREATE_TABLE_REQUEST_FIELDS.some((field) =>
      Object.hasOwn(input, field),
    )
  );
}

function stableStringify(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map((entry) => stableStringify(entry)).join(",")}]`;
  }
  if (isRecord(value)) {
    return `{${Object.keys(value)
      .sort((left, right) => left.localeCompare(right))
      .map((key) => `${JSON.stringify(key)}:${stableStringify(value[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value);
}

export class DynamoDBDriver implements IDBDriver {
  readonly supportsAtomicUpdateRows = true;
  private client: DynamoDBClient | null = null;
  private connected = false;
  private connectionEpoch = 0;
  private connectionAttempt: Promise<void> | null = null;
  private publishedConnectionAttempt: Promise<void> | null = null;
  private connectionAbortController?: AbortController;
  private pendingClient: DynamoDBClient | null = null;
  private target?: DynamoDBTarget;
  private pendingTarget?: DynamoDBTarget;
  private readonly destroyedClients = new WeakSet<DynamoDBClient>();
  private readonly cursorCache = new Map<string, DynamoCursorSession>();
  private readonly describedColumnsCache = new Map<string, ColumnTypeMeta[]>();
  private describedColumnsGeneration = 0;

  constructor(private readonly config: ConnectionConfig) {}

  connect(): Promise<void> {
    if (this.connected) {
      return this.isConnected()
        ? Promise.resolve()
        : Promise.reject(new DynamoDBTargetChangedError());
    }
    if (this.connectionAttempt) return this.connectionAttempt;
    const epoch = ++this.connectionEpoch;
    const abortController = new AbortController();
    this.connectionAbortController = abortController;
    const attempt: Promise<void> = Promise.resolve()
      .then(() => this.openConnection(epoch, attempt, abortController.signal))
      .finally(() => {
        if (this.connectionAttempt === attempt) this.connectionAttempt = null;
        if (this.connectionAbortController === abortController) {
          this.connectionAbortController = undefined;
        }
      });
    this.connectionAttempt = attempt;
    return attempt;
  }

  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw new DOMException(
        "DynamoDB connection attempt was cancelled.",
        "AbortError",
      );
    }
  }

  private async openConnection(
    epoch: number,
    attempt: Promise<void>,
    signal: AbortSignal,
  ): Promise<void> {
    this.assertConnectionEpoch(epoch);

    const sshAgentTransport = getSshHttpAgentTransport(this.config);
    const sshTcpTransport = getSshTcpForwardTransport(this.config);
    const sshEndpoint = getRuntimeOverrides(this.config)?.dynamoDBSshEndpoint;
    const tlsServername = getTlsServername(this.config);
    if (Boolean(sshTcpTransport) !== Boolean(sshEndpoint)) {
      throw new Error(
        "[RapiDB] DynamoDB SSH requires a fixed TCP forward and endpoint.",
      );
    }

    const resolved =
      sshEndpoint ?? (await resolveDynamoDBEndpoint(this.config, signal));
    this.assertConnectionEpoch(epoch);
    const { target } = resolved;
    this.pendingTarget = target;
    let client: DynamoDBClient | undefined;
    try {
      if (sshEndpoint && sshTcpTransport) {
        routeDynamoDBStsThroughSsh(sshEndpoint, sshTcpTransport);
      }
      await target.initialize();
      this.assertConnectionEpoch(epoch);
      client = new DynamoDBClient({
        maxAttempts: 1,
        ...resolved.clientConfig,
        credentials: target.credentials,
        requestHandler:
          sshEndpoint && sshTcpTransport
            ? new DynamoDBSshRequestHandler(
                sshEndpoint,
                sshTcpTransport,
                tlsServername,
              )
            : sshAgentTransport
              ? new NodeHttpHandler({
                  httpAgent: sshAgentTransport.httpAgent,
                  httpsAgent: sshAgentTransport.httpsAgent,
                })
              : tlsServername || target.isAws
                ? new NodeHttpHandler({
                    httpsAgent: new https.Agent({
                      keepAlive: true,
                      servername: tlsServername,
                      ...(target.isAws ? { rejectUnauthorized: true } : {}),
                    }),
                  })
                : undefined,
      });

      this.pendingClient = client;
      await client.send(new ListTablesCommand({ Limit: 1 }), {
        abortSignal: signal,
      });
      this.assertConnectionEpoch(epoch);
    } catch (error) {
      target.dispose();
      if (client) this.destroyClient(client);
      throw error;
    } finally {
      if (this.pendingClient === client) this.pendingClient = null;
      if (this.pendingTarget === target) this.pendingTarget = undefined;
    }

    this.client = client;
    this.target = target;
    this.publishedConnectionAttempt = attempt;
    this.connected = true;
    this.cursorCache.clear();
    this.clearDescribedColumnsCache();
  }

  private destroyClient(client: DynamoDBClient): void {
    if (this.destroyedClients.has(client)) return;
    this.destroyedClients.add(client);
    client.destroy();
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
    this.connectionAbortController?.abort();
    this.connectionAbortController = undefined;
    this.connectionAttempt = null;
    this.publishedConnectionAttempt = null;
    this.pendingTarget?.dispose();
    this.target?.dispose();
    this.pendingTarget = undefined;
    this.target = undefined;
    const client = this.client;
    const pendingClient = this.pendingClient;
    this.client = null;
    this.pendingClient = null;
    this.connected = false;
    this.cursorCache.clear();
    this.clearDescribedColumnsCache();
    if (client) this.destroyClient(client);
    if (pendingClient) this.destroyClient(pendingClient);
  }

  isConnected(): boolean {
    return this.connected && this.target?.fingerprint !== undefined;
  }

  getDynamoDBTargetFingerprint(): string | undefined {
    return this.target?.fingerprint;
  }

  async verifyDynamoDBTarget(): Promise<void> {
    if (!this.target)
      throw new Error("[RapiDB] DynamoDB target is unavailable.");
    await this.target.verify();
  }

  getEntityManifest(): DriverEntityManifest {
    return DYNAMODB_ENTITY_MANIFEST;
  }

  getCapabilities() {
    return {
      tabularRead: "nosql" as const,
      queryMode: "text" as const,
      supportsMutations: true,
      rejectsUnknownMutationColumn: () => true,
      isTableFilterError: (message: string) =>
        message.startsWith(DYNAMODB_TABLE_FILTER_ERROR_PREFIX) ||
        /^(?:ValidationException:\s*)?Invalid FilterExpression:/i.test(
          message,
        ) ||
        /Condition parameter type does not match schema type/i.test(message),
      readOnlyQueryGuard: (queryText: string) =>
        this.decideReadOnlyQuery(queryText),
      editorPresentation: {
        queryMode: "text" as const,
        formatOnOpen: false,
        editorLanguage: "json" as const,
        allowFormatting: false,
      },
    };
  }

  private databaseName(): string {
    return this.config.awsRegion || "default";
  }

  async listDatabases(): Promise<DatabaseInfo[]> {
    return [
      {
        name: this.databaseName(),
        schemas: [],
      },
    ];
  }

  async listSchemas(database: string): Promise<SchemaInfo[]> {
    return [{ name: database || this.databaseName() }];
  }

  async listObjects(database: string): Promise<TableInfo[]> {
    const client = this.requireClient();
    const tableNames = new Set<string>();
    const seenContinuations = new Set<string>();
    let continuation: string | undefined;
    do {
      const result = await this.retryRead(
        () =>
          client.send(
            new ListTablesCommand(
              continuation ? { ExclusiveStartTableName: continuation } : {},
            ),
          ),
        getMetadataContext()?.signal,
      );
      for (const name of result.TableNames ?? []) tableNames.add(name);
      continuation = result.LastEvaluatedTableName;
      if (continuation) {
        if (seenContinuations.has(continuation)) {
          throw new Error(
            "DynamoDB catalog pagination made no progress: repeated continuation.",
          );
        }
        seenContinuations.add(continuation);
      }
    } while (continuation);
    const schemaName = database || this.databaseName();
    return [...tableNames]
      .sort((left, right) => left.localeCompare(right))
      .map((tableName) => ({
        schema: schemaName,
        name: tableName,
        type: "table" as const,
      }));
  }

  async describeTable(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    const [rows, schema] = await Promise.all([
      this.readRowsForDescription(table, 1000),
      this.getTableSchema(table),
    ]);
    const columns = this.buildDynamoColumns(rows, schema);
    return columns.map((column) => ({
      name: column.name,
      type: column.type,
      nullable: column.nullable,
      defaultValue: undefined,
      isPrimaryKey: column.isPrimaryKey,
      primaryKeyOrdinal: column.primaryKeyOrdinal,
      primaryKeyRole: column.primaryKeyRole,
      isForeignKey: false,
    }));
  }

  async describeColumns(
    _database: string,
    _schema: string,
    table: string,
    context: DynamoReadContext = {},
  ): Promise<ColumnTypeMeta[]> {
    const cached = this.describedColumnsCache.get(table);
    if (cached) {
      return cached;
    }
    const generation = this.describedColumnsGeneration;
    const [rows, schema] = await Promise.all([
      this.readRowsForDescription(table, 1000, context),
      this.getTableSchema(table, context),
    ]);
    const columns = this.buildDynamoColumns(rows, schema);
    if (generation === this.describedColumnsGeneration) {
      this.describedColumnsCache.set(table, columns);
    }
    return columns;
  }

  private clearDescribedColumnsCache(table?: string): void {
    this.describedColumnsGeneration += 1;
    if (table === undefined) {
      this.describedColumnsCache.clear();
    } else {
      this.describedColumnsCache.delete(table);
    }
  }

  async getIndexes(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<IndexMeta[]> {
    try {
      const description = await this.retryRead(
        () =>
          this.requireClient().send(
            new DescribeTableCommand({ TableName: table }),
          ),
        getMetadataContext()?.signal,
      );
      const globalIndexes = (
        description.Table?.GlobalSecondaryIndexes ?? []
      ).map((index) => ({
        name: index.IndexName ?? "index",
        columns: (index.KeySchema ?? [])
          .map((entry) => entry.AttributeName)
          .filter((name): name is string => Boolean(name)),
        unique: false,
        primary: false,
        ddlSupport: "supported" as const,
      }));
      const localIndexes = (description.Table?.LocalSecondaryIndexes ?? []).map(
        (index) => ({
          name: index.IndexName ?? "index",
          columns: (index.KeySchema ?? [])
            .map((entry) => entry.AttributeName)
            .filter((name): name is string => Boolean(name)),
          unique: false,
          primary: false,
          ddlSupport: "unsupported" as const,
        }),
      );
      return [...globalIndexes, ...localIndexes];
    } catch {
      return [];
    }
  }

  getForeignKeys = DYNAMODB_UNSUPPORTED_METADATA.getForeignKeys;

  getConstraints = DYNAMODB_UNSUPPORTED_METADATA.getConstraints;

  getTriggers = DYNAMODB_UNSUPPORTED_METADATA.getTriggers;

  getConstraintDDL = DYNAMODB_UNSUPPORTED_METADATA.getConstraintDDL;

  async getIndexDDL(
    _database: string,
    _schema: string,
    table: string,
    indexName: string,
  ): Promise<string> {
    const description = await this.describeTableDefinition(table);
    const globalIndex = (description.GlobalSecondaryIndexes ?? []).find(
      (index) => index.IndexName === indexName,
    );
    if (!globalIndex) {
      const localIndex = (description.LocalSecondaryIndexes ?? []).find(
        (index) => index.IndexName === indexName,
      );
      if (localIndex) {
        throw new Error(
          `DynamoDB Open DDL currently supports only global secondary indexes. "${indexName}" is a local secondary index.`,
        );
      }

      throw new Error(`Index "${indexName}" not found`);
    }

    const createPayload: Record<string, unknown> = {
      IndexName: globalIndex.IndexName,
      KeySchema: globalIndex.KeySchema ?? [],
      Projection: this.normalizeProjection(globalIndex.Projection),
    };
    const throughput = this.normalizeProvisionedThroughput(
      globalIndex.ProvisionedThroughput,
    );
    if (this.resolveBillingMode(description) === "PROVISIONED" && throughput) {
      createPayload.ProvisionedThroughput = throughput;
    }

    return this.buildAwsCliCommand("aws dynamodb update-table", [
      ["--table-name", JSON.stringify(table)],
      [
        "--attribute-definitions",
        this.formatCliJson(description.AttributeDefinitions ?? []),
      ],
      [
        "--global-secondary-index-updates",
        this.formatCliJson([{ Create: createPayload }]),
      ],
    ]);
  }

  getTriggerDDL = DYNAMODB_UNSUPPORTED_METADATA.getTriggerDDL;

  async getCreateTableDDL(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<string> {
    const description = await this.describeTableDefinition(table);
    const billingMode = this.resolveBillingMode(description);
    const globalSecondaryIndexes = (
      description.GlobalSecondaryIndexes ?? []
    ).map((index) => this.serializeCreateIndex(index, billingMode));
    const localSecondaryIndexes = (description.LocalSecondaryIndexes ?? []).map(
      (index) => this.serializeCreateIndex(index),
    );

    return this.buildAwsCliCommand("aws dynamodb create-table", [
      ["--table-name", JSON.stringify(description.TableName ?? table)],
      [
        "--attribute-definitions",
        this.formatCliJson(description.AttributeDefinitions ?? []),
      ],
      ["--key-schema", this.formatCliJson(description.KeySchema ?? [])],
      ["--billing-mode", billingMode],
      [
        "--provisioned-throughput",
        billingMode === "PROVISIONED"
          ? this.formatCliJson(
              this.normalizeProvisionedThroughput(
                description.ProvisionedThroughput,
              ) ?? {
                ReadCapacityUnits: 5,
                WriteCapacityUnits: 5,
              },
            )
          : undefined,
      ],
      [
        "--local-secondary-indexes",
        localSecondaryIndexes.length > 0
          ? this.formatCliJson(localSecondaryIndexes)
          : undefined,
      ],
      [
        "--global-secondary-indexes",
        globalSecondaryIndexes.length > 0
          ? this.formatCliJson(globalSecondaryIndexes)
          : undefined,
      ],
      [
        "--stream-specification",
        description.StreamSpecification?.StreamEnabled
          ? this.formatCliJson(description.StreamSpecification)
          : undefined,
      ],
      [
        "--sse-specification",
        description.SSEDescription?.Status
          ? this.formatCliJson({
              Enabled: description.SSEDescription.Status === "ENABLED",
              SSEType: description.SSEDescription.SSEType,
              KMSMasterKeyId: description.SSEDescription.KMSMasterKeyArn,
            })
          : undefined,
      ],
      ["--table-class", description.TableClassSummary?.TableClass ?? undefined],
      // AWS CLI booleans are bare flags; "--flag false" is an unknown option.
      ...(description.DeletionProtectionEnabled === undefined
        ? []
        : [
            [
              description.DeletionProtectionEnabled
                ? "--deletion-protection-enabled"
                : "--no-deletion-protection-enabled",
            ] as const,
          ]),
    ]);
  }

  getObjectDefinition = DYNAMODB_UNSUPPORTED_METADATA.getObjectDefinition;

  getRoutineDefinition = DYNAMODB_UNSUPPORTED_METADATA.getRoutineDefinition;

  async query(
    queryText: string,
    _params?: unknown[],
    options?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    throwIfQueryCancelled(options);
    let operation: DynamoDbNativeOperationName;
    let preparedInputs: Record<string, unknown>[];
    try {
      const inputs = parseDynamoDbNativeQueryInputs(queryText);
      operation = this.resolveNativeOperation(
        inputs,
        options?.nativeWriteIntent === true,
      );
      preparedInputs = inputs.map((input) => this.requireInputRecord(input));
    } catch (error: unknown) {
      // RapiDB's own words about the request text.
      throw markQueryNotSent(
        error instanceof Error ? markRequestRefusal(error) : error,
      );
    }
    const startedAt = Date.now();
    const rawRows: Record<string, unknown>[] = [];
    const responseMetadata: Record<string, unknown>[] = [];
    let affectedRows = 0;
    let sawMutation = false;
    let affectedRowsUnknown = false;
    // Whether a completed request reported no count, so even the count of
    // the completed requests is unknown (not only the failing request's).
    let completedCountUnknown = false;
    // What the requests that returned are known to have done: at least one
    // changed an item, or some may have (their responses do not say).
    let appliedRequests = 0;
    let effectUnknown = false;
    const requestReports: NonNullable<
      NonNullable<QueryResult["writeReport"]>["statements"]
    > = [];
    let partialError: string | undefined;
    let serverReportedError = false;
    let batchRequested = 0;
    let failedRequest: number | undefined;
    let completedRequests = 0;
    let scriptError: unknown;
    const unprocessed: Record<string, unknown>[] = [];
    const batchReports: NonNullable<
      NonNullable<QueryResult["writeReport"]>["statements"]
    > = [];

    const isMutation = !READ_ONLY_DYNAMODB_OPERATIONS.has(operation);
    const countItemChanges =
      options?.ownSession &&
      (operation === "PutItem" ||
        operation === "UpdateItem" ||
        operation === "DeleteItem");
    const total = preparedInputs.length;
    const completedText = (count: number) =>
      operation === "BatchWriteItem"
        ? `${count} of ${total} batch request${total === 1 ? "" : "s"} returned a response`
        : isMutation
          ? // "succeeded", not "applied": a write can succeed without
            // changing an item, which the write report then tells.
            `${count} of ${total} request${total === 1 ? "" : "s"} succeeded`
          : `${count} of ${total} request${total === 1 ? "" : "s"} returned a response`;
    for (const [index, input] of preparedInputs.entries()) {
      try {
        throwIfQueryCancelled(options);
      } catch (error: unknown) {
        if (index === 0 || !isMutation) throw error;
        partialError = `DynamoDB ${operation} script was cancelled after ${completedText(index)}. The remaining requests were not sent.`;
        break;
      }
      let result: QueryDispatchResult;
      try {
        result = await this.dispatchNativeCommand(operation, input, options);
      } catch (error: unknown) {
        const aborted = isQueryAbort(error, options?.signal);
        if (
          index === 0 &&
          total > 1 &&
          options?.retainScriptFailure &&
          !aborted
        ) {
          return firstScriptRequestFailure(
            error,
            total,
            startedAt,
            isServerReportedQueryError(error),
            "requests",
          );
        }
        if (index === 0 || (!isMutation && aborted)) {
          // DynamoDB applies each request whole or rejects it, and nothing
          // before it wrote.
          if (!aborted && isServerReportedQueryError(error)) {
            markQueryNoEffect(
              error,
              "DynamoDB rejected the request as a whole.",
            );
          }
          throw error;
        }
        scriptError = error;
        const message = error instanceof Error ? error.message : String(error);
        const request = `request ${index + 1} of ${total}`;
        serverReportedError = !aborted && isServerReportedQueryError(error);
        failedRequest = index + 1;
        // A write whose outcome is unknown may have changed an item.
        if (isMutation && !serverReportedError) affectedRowsUnknown = true;
        // A read script keeps the results of the requests before it.
        const remaining = index + 1 < total;
        partialError = !isMutation
          ? `DynamoDB ${operation} ${request} failed after ${completedText(index)}${remaining ? "; the remaining requests were not sent" : ""}. ${message}`
          : aborted
            ? `DynamoDB ${operation} script was cancelled during ${request} after ${completedText(index)}. The outcome of ${request} is unknown${remaining ? " and the remaining requests were not sent" : ""}.`
            : serverReportedError
              ? `DynamoDB ${operation} ${request} failed after ${completedText(index)}. It was not applied${remaining ? " and the remaining requests were not sent" : ""}. ${message}`
              : `DynamoDB ${operation} ${request} failed after ${completedText(index)}. Its outcome is unknown${remaining ? " and the remaining requests were not sent" : ""}. ${message}`;
        break;
      }
      completedRequests = index + 1;
      rawRows.push(...result.rows);
      if (result.batchWrites) {
        const { requested, unprocessed: pending } = result.batchWrites;
        batchRequested += requested;
        unprocessed.push(
          ...pending.map((entry) => ({
            ...(entry as Record<string, unknown>),
            statement: index + 1,
          })),
        );
        batchReports.push({
          statement: index + 1,
          // Same evidence as the script's status below: a processed request
          // does not say whether it changed an item (a DeleteRequest may
          // find none, a PutRequest an identical item).
          status:
            pending.length === 0
              ? "processed"
              : pending.length === requested
                ? "failed"
                : "unknown",
          counts: {
            writeRequests: requested,
            processedWriteRequests: requested - pending.length,
            unprocessedWriteRequests: pending.length,
          },
        });
      }
      if (result.responseMetadata) {
        responseMetadata.push({
          ...result.responseMetadata,
          ...(!isMutation && total > 1 ? { request: index + 1 } : {}),
        });
      }
      // MCP's total is of confirmed item changes. Batch and transaction
      // requests keep their separate processed-write count.
      const count = countItemChanges
        ? result.writeEffect === "changed"
          ? 1
          : result.writeEffect === "unchanged"
            ? 0
            : undefined
        : result.affectedRows;
      if (count !== undefined) {
        sawMutation = true;
        affectedRows += count;
      } else if (isMutation) {
        affectedRowsUnknown = true;
        completedCountUnknown = true;
      }
      if (isMutation) {
        // A successful request is not proof of a change; see writeEffect.
        if (result.writeEffect === "changed") {
          appliedRequests++;
          requestReports.push({ statement: index + 1, status: "applied" });
        } else if (result.writeEffect !== "unchanged") {
          effectUnknown = true;
          if (!result.batchWrites) {
            requestReports.push({ statement: index + 1, status: "unknown" });
          }
        }
      }
      try {
        throwIfQueryCancelled(options);
      } catch (error: unknown) {
        if (!isMutation) throw error;
        partialError = `DynamoDB ${operation} script was cancelled after ${completedText(index + 1)}.${index + 1 < total ? " The remaining requests were not sent." : ""}`;
        break;
      }
    }
    const unprocessedWarnings = responseMetadata.flatMap((metadata) =>
      typeof metadata.warning === "string" ? [metadata.warning] : [],
    );
    if (partialError !== undefined && unprocessedWarnings.length > 0) {
      partialError = `${partialError} Completed responses also reported: ${unprocessedWarnings.join(" ")}`;
    }

    const processed = batchRequested - unprocessed.length;
    const requestsNotSent =
      (failedRequest ?? completedRequests) < total
        ? " The remaining requests were not sent."
        : "";
    const writeReport: QueryResult["writeReport"] =
      batchReports.length > 0 &&
      (partialError !== undefined || unprocessed.length > 0)
        ? {
            // A request that failed without a server rejection (first
            // attempt) may have been applied; a rejected one was not.
            status:
              failedRequest !== undefined && !serverReportedError
                ? "unknown"
                : appliedRequests > 0
                  ? "partial"
                  : effectUnknown
                    ? "unknown"
                    : "failed",
            summary: `${failedRequest === undefined ? "" : serverReportedError ? `DynamoDB rejected request ${failedRequest} of ${total} without applying it. ` : `DynamoDB request ${failedRequest} of ${total} failed; the overall outcome is unknown. `}DynamoDB did not process ${unprocessed.length} of the ${batchRequested} write request(s) in the replies it returned: they were not applied. It processed the other ${processed}; a processed request does not say whether it changed an item (a DeleteRequest may find none, a PutRequest an identical item).${options?.retainScriptFailure ? "" : requestsNotSent}`,
            counts: {
              writeRequests: batchRequested,
              processedWriteRequests: processed,
              unprocessedWriteRequests: unprocessed.length,
            },
            statements:
              failedRequest === undefined
                ? batchReports
                : [
                    ...batchReports,
                    {
                      statement: failedRequest,
                      status: serverReportedError ? "failed" : "unknown",
                    },
                  ],
            unprocessed: unprocessed.slice(
              0,
              DYNAMODB_REPORTED_UNPROCESSED_KEYS,
            ),
          }
        : appliedRequests > 0 && partialError !== undefined
          ? {
              status: "partial",
              summary: `DynamoDB ${operation}: ${completedText(completedRequests)}. ${appliedRequests === 1 ? "1 reply confirmed an item changed" : `${appliedRequests} replies confirmed an item changed`}.${failedRequest === undefined ? " The script was cancelled." : serverReportedError ? ` Request ${failedRequest} was rejected without being applied.` : ` The outcome of request ${failedRequest} is unknown.`}${options?.retainScriptFailure ? "" : requestsNotSent}`,
              counts: { succeededRequests: completedRequests, appliedRequests },
              statements: [
                ...requestReports,
                ...(failedRequest === undefined
                  ? []
                  : [
                      {
                        statement: failedRequest,
                        status: serverReportedError
                          ? ("failed" as const)
                          : ("unknown" as const),
                      },
                    ]),
              ],
            }
          : isMutation &&
              failedRequest !== undefined &&
              !serverReportedError &&
              this.isWriteThrottled(scriptError)
            ? {
                status: "unknown",
                summary: `DynamoDB ${operation}: ${completedText(completedRequests)}.${effectUnknown ? " The successful replies do not say whether they changed items." : ""} Request ${failedRequest} of ${total} may have applied; its outcome is unknown.${options?.retainScriptFailure ? "" : requestsNotSent}`,
                counts: { succeededRequests: completedRequests },
                statements: [
                  ...requestReports,
                  { statement: failedRequest, status: "unknown" },
                ],
              }
            : failedRequest !== undefined && serverReportedError
              ? // DynamoDB applies each request whole and reported that the one
                // that failed was not applied. Those before it succeeded, which
                // for a write says it changed an item only when the response
                // shows it (a DeleteItem of an absent key, or an UpdateItem
                // that sets the values an item has, changes nothing).
                isMutation
                ? effectUnknown
                  ? {
                      status: "unknown",
                      summary: `DynamoDB ${operation} request ${failedRequest} of ${total} failed and was not applied. The ${failedRequest - 1} request(s) before it succeeded, but their responses do not say whether they changed an item: a request can succeed without a change (an UpdateItem or PutItem that writes the values the item already has, a DeleteItem of a missing key). Only a DeleteItem or PutItem with ReturnValues ALL_OLD, or an UpdateItem with ALL_OLD that created the item, shows it.${options?.retainScriptFailure ? "" : requestsNotSent}`,
                    }
                  : {
                      status: "failed",
                      summary: `DynamoDB ${operation} request ${failedRequest} of ${total} failed and was not applied. The ${failedRequest - 1} request(s) before it succeeded without changing an item.${options?.retainScriptFailure ? "" : requestsNotSent}`,
                    }
                : {
                    status: "failed",
                    summary: `DynamoDB ${operation} request ${failedRequest} of ${total} failed after read requests; nothing was written.`,
                  }
              : undefined;

    const columns = inferColumnsFromRows(rawRows, "id").map(
      (column) => column.name,
    );
    const missingCells = rawRows.flatMap((row, rowIndex) =>
      columns.flatMap((columnName, columnIndex) =>
        Object.hasOwn(row, columnName) ? [] : [{ rowIndex, columnIndex }],
      ),
    );

    const queryResult: QueryResult = {
      columns,
      columnMeta: columns.map((name) => ({
        category:
          this.describeSampleValues(rawRows.map((row) => ownField(row, name)))
            ?.category ?? null,
      })),
      rows: rawRows.map((row) => this.mapRowToQueryRow(row, columns)),
      ...(READ_ONLY_DYNAMODB_OPERATIONS.has(operation)
        ? {
            exportRows: rawRows.map((row) =>
              this.mapRowToQueryExportRow(row, columns),
            ),
          }
        : {}),
      ...(responseMetadata.length > 0 ? { responseMetadata } : {}),
      ...(missingCells.length > 0 ? { missingCells } : {}),
      rowCount: rawRows.length,
      rowCountKind: "returned",
      ...(affectedRowsUnknown ? { affectedRowsUnknown: true } : {}),
      // The completed requests' count stays exact when only the failing
      // request's outcome is unknown: the Query Editor shows it as the count
      // "in completed requests"; MCP leaves the total out (affectedRowsUnknown).
      ...(sawMutation &&
      (!affectedRowsUnknown ||
        (partialError !== undefined && !completedCountUnknown))
        ? {
            affectedRows,
            ...(operation === "BatchWriteItem" ||
            operation === "TransactWriteItems"
              ? { affectedRowsKind: "processed-writes" as const }
              : {}),
          }
        : {}),
      executionTimeMs: Date.now() - startedAt,
      ...(partialError !== undefined ? { error: partialError } : {}),
      ...(partialError !== undefined && serverReportedError
        ? { serverReportedError: true }
        : {}),
      ...(failedRequest !== undefined
        ? { failedStatement: { number: failedRequest, of: total } }
        : {}),
      ...(writeReport ? { writeReport } : {}),
    };
    return withReportedQueryError(queryResult, scriptError);
  }

  private decideReadOnlyQuery(queryText: string) {
    try {
      const inputs = parseDynamoDbNativeQueryInputs(queryText);
      const operation = this.resolveNativeOperation(inputs);
      return READ_ONLY_DYNAMODB_OPERATIONS.has(operation)
        ? allowReadOnlyQuery()
        : denyReadOnlyQuery(DYNAMODB_READ_ONLY_QUERY_REASON);
    } catch (error: unknown) {
      return denyReadOnlyQuery(
        error instanceof Error ? error.message : String(error),
      );
    }
  }

  async readTablePage(
    request: DriverTablePageRequest,
  ): Promise<DriverTablePageResult> {
    const startTime = performance.now();
    throwIfReadCancelled(request);
    if (request.conflictRefresh)
      this.invalidateCursorCacheForTable(request.table);
    const schema = await this.getTableSchema(request.table, request);
    throwIfReadCancelled(request);
    const describedColumns = await this.describeColumns(
      request.database,
      request.schema,
      request.table,
      request,
    );
    throwIfReadCancelled(request);
    this.validateNumericTableFilters(request.filters, describedColumns);
    this.validateBooleanTableFilters(request.filters, describedColumns);
    const describedByName = new Map(
      describedColumns.map((column) => [column.name, column]),
    );
    const plan = this.buildReadPlan(request, schema, describedColumns);
    this.validateNativeExpressionLimits(plan);
    const requiresMaterializedFiltering = this.requiresClientSideFiltering(
      request.filters,
      describedColumns,
    );
    const requiresMaterializedSort =
      request.sort !== null && !this.supportsServerSort(plan, request.sort);

    if (
      requiresMaterializedFiltering &&
      !requiresMaterializedSort &&
      request.skipCount
    ) {
      const filteredPage =
        await this.readClientFilteredPageWithoutMaterialization(
          plan,
          request.page,
          request.pageSize,
          request.sort,
          request.filters,
          describedByName,
          request,
        );
      return {
        columns: this.resolveReadTablePageColumns(
          filteredPage.rawRows,
          schema,
          describedColumns,
        ),
        rows: filteredPage.formattedRows,
        rowValueTypes: filteredPage.formattedRows.map((row) =>
          this.getTableRowValueTypes(row),
        ),
        totalCount: 0,
        executionTimeMs: Math.round(performance.now() - startTime),
      };
    }

    if (requiresMaterializedSort || requiresMaterializedFiltering) {
      const materialized = await this.materializeReadPlanRows(
        plan,
        DYNAMODB_MAX_MATERIALIZED_ROWS,
        request,
        true,
        requiresMaterializedSort ? null : request.sort,
      );
      if (materialized.truncated) {
        const reason = requiresMaterializedSort ? "Sorting" : "Filtering";
        throw markRequestRefusal(
          new Error(
            `${reason} DynamoDB data with the current request was refused: it would read more than ${DYNAMODB_MAX_MATERIALIZED_ROWS} candidate items into RapiDB. Narrow the filters or sort by the key-compatible order instead.`,
          ),
        );
      }

      const formattedRows = materialized.rows.map((row) =>
        this.formatDynamoRowForDisplay(row),
      );
      const filteredRows = this.applyDynamoFilters(
        formattedRows,
        request.filters,
        describedColumns,
      );
      const sortedRows = applySort(
        filteredRows,
        requiresMaterializedSort ? request.sort : null,
        describedColumns,
        this.rowValueCategory,
      );
      const page = pageRows(sortedRows, request.page, request.pageSize);
      return {
        columns: this.resolveReadTablePageColumns(
          sortedRows.length > 0 ? materialized.rows : [],
          schema,
          describedColumns,
        ),
        rows: page,
        rowValueTypes: page.map((row) => this.getTableRowValueTypes(row)),
        totalCount: request.skipCount ? 0 : sortedRows.length,
        executionTimeMs: Math.round(performance.now() - startTime),
      };
    }

    const pageResult = await this.readCursorBackedPage(
      plan,
      request.page,
      request.pageSize,
      request.sort,
      request,
    );
    const formattedRows = pageResult.rows.map((row) =>
      this.formatDynamoRowForDisplay(row),
    );
    const count = request.skipCount
      ? { totalCount: 0 }
      : await this.countReadPlan(plan, request).catch((error: unknown) => {
          throwIfReadCancelled(request);
          if (error instanceof Error && error.name === "AbortError")
            throw error;
          return {
            // A cached cursor is a position, not proof that earlier rows still exist.
            totalCount: formattedRows.length,
            totalCountIsLowerBound: true,
          };
        });

    return {
      columns: this.resolveReadTablePageColumns(
        pageResult.rows,
        schema,
        describedColumns,
      ),
      rows: formattedRows,
      rowValueTypes: formattedRows.map((row) =>
        this.getTableRowValueTypes(row),
      ),
      ...count,
      executionTimeMs: Math.round(performance.now() - startTime),
    };
  }

  async updateRows(
    request: DriverUpdateRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    context?.signal.throwIfAborted();
    const schema = await this.getTableSchema(request.table, context);
    const keys = schema.keys;
    const partitionKey = schema.partitionKey;
    if (!partitionKey) {
      throw new Error("DynamoDB update requires a table partition key.");
    }

    const inputs = request.updates.flatMap((update, rowIndex) => {
      const input = this.buildUpdateItemInput(request.table, keys, update);
      return input ? [{ input, rowIndex }] : [];
    });
    const inputRowIndexes = new Set(inputs.map(({ rowIndex }) => rowIndex));
    if (inputs.length > DYNAMODB_MAX_TRANSACT_ITEMS) {
      throw new DriverUpdateRowsError(
        `DynamoDB applies multi-row edits in a single transaction, which is limited to ${DYNAMODB_MAX_TRANSACT_ITEMS} items. ${inputs.length} edited rows were not applied; apply at most ${DYNAMODB_MAX_TRANSACT_ITEMS} rows at a time.`,
        {
          affectedRows: 0,
          updateRowOutcomes: request.updates.map((_, rowIndex) => ({
            rowIndex,
            status: "not_applied" as const,
          })),
        },
      );
    }
    if (inputs.length > 1) {
      try {
        await this.requireClient().send(
          new TransactWriteItemsCommand({
            TransactItems: inputs.map(({ input }) => ({
              Update: {
                TableName: input.TableName,
                Key: input.Key,
                UpdateExpression: input.UpdateExpression,
                ConditionExpression: input.ConditionExpression,
                ExpressionAttributeNames: input.ExpressionAttributeNames,
                ExpressionAttributeValues: input.ExpressionAttributeValues,
              },
            })),
          }),
          context ? { abortSignal: context.signal } : undefined,
        );
      } catch (error: unknown) {
        if (this.isConditionalCheckFailure(error)) {
          const reasons = (
            error as { CancellationReasons?: { Code?: string }[] }
          ).CancellationReasons;
          const conflictedRows = new Set(
            inputs
              .filter(
                (_, index) =>
                  reasons?.[index]?.Code === "ConditionalCheckFailed",
              )
              .map(({ rowIndex }) => rowIndex),
          );
          return completeDriverUpdateRowsResult(
            0,
            request.updates.map((_, rowIndex) => ({
              rowIndex,
              status: "not_applied" as const,
              ...(conflictedRows.has(rowIndex) && { conflict: true }),
            })),
          );
        }
        const notApplied =
          this.isTransactionCanceled(error) ||
          this.isValidationException(error) ||
          this.isWriteThrottled(error);
        if (!notApplied) {
          this.invalidateCursorCacheForTable(request.table);
        }
        throw new DriverUpdateRowsError(
          error instanceof Error ? error.message : String(error),
          {
            affectedRows: 0,
            updateRowOutcomes: request.updates.map((_, rowIndex) => ({
              rowIndex,
              status:
                inputRowIndexes.has(rowIndex) && !notApplied
                  ? ("unknown" as const)
                  : ("not_applied" as const),
            })),
          },
          error,
        );
      }
      this.invalidateCursorCacheForTable(request.table);
      return completeDriverUpdateRowsResult(
        inputs.length,
        request.updates.map((_, rowIndex) => ({
          rowIndex,
          status: inputRowIndexes.has(rowIndex)
            ? ("applied" as const)
            : ("not_applied" as const),
        })),
      );
    }

    let affectedRows = 0;
    const completedOutcomes: DriverUpdateRowOutcome[] = request.updates.flatMap(
      (_, rowIndex) =>
        inputRowIndexes.has(rowIndex)
          ? []
          : [{ rowIndex, status: "not_applied" as const }],
    );
    let tableMayHaveChanged = false;
    try {
      for (const { input, rowIndex } of inputs) {
        context?.signal.throwIfAborted();
        try {
          const response = await this.requireClient().send(
            new UpdateItemCommand(input),
            context ? { abortSignal: context.signal } : undefined,
          );
          tableMayHaveChanged = true;
          if (response.Attributes) {
            affectedRows++;
            completedOutcomes.push({ rowIndex, status: "applied" });
          } else {
            completedOutcomes.push({ rowIndex, status: "unknown" });
          }
        } catch (error: unknown) {
          if (this.isConditionalCheckFailure(error)) {
            completedOutcomes.push({
              rowIndex,
              status: "not_applied",
              conflict: true,
            });
            continue;
          }
          if (
            this.isValidationException(error) ||
            this.isWriteThrottled(error)
          ) {
            throw failedDriverUpdateRows(
              error,
              request.updates.length,
              completedOutcomes,
              rowIndex,
              affectedRows,
              false,
            );
          }
          tableMayHaveChanged = true;
          throw failedDriverUpdateRows(
            error,
            request.updates.length,
            completedOutcomes,
            rowIndex,
            affectedRows,
            true,
          );
        }
      }
    } finally {
      if (tableMayHaveChanged) {
        this.invalidateCursorCacheForTable(request.table);
      }
    }

    return completeDriverUpdateRowsResult(affectedRows, completedOutcomes);
  }

  async insertRow(
    request: DriverInsertRowRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    context?.signal.throwIfAborted();
    const schema = await this.getTableSchema(request.table, context);
    if (schema.keys.length === 0) {
      throw new MutationNotExecutedError(
        "DynamoDB key schema is unavailable (DescribeTable denied or table missing); insert was not sent.",
      );
    }
    const input = this.buildPutItemInput(
      request.table,
      schema.keys,
      request.values,
    );

    try {
      await this.requireClient().send(
        new PutItemCommand(input),
        context ? { abortSignal: context.signal } : undefined,
      );
      this.invalidateCursorCacheForTable(request.table);
      return { affectedRows: 1 };
    } catch (error: unknown) {
      if (this.isConditionalCheckFailure(error)) {
        throw new MutationNotExecutedError(
          "Insert rejected because an item with the same primary key already exists. No item was written.",
          error,
        );
      }
      if (this.isWriteThrottled(error)) {
        throw new MutationNotExecutedError(
          `Insert was throttled by DynamoDB and was not written: ${error instanceof Error ? error.message : String(error)}`,
          error,
        );
      }
      if (!this.isValidationException(error)) {
        this.invalidateCursorCacheForTable(request.table);
      }
      throw error;
    }
  }

  async deleteRows(
    request: DriverDeleteRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    const schema = await prepareDeleteBatch(
      request.primaryKeyValuesList,
      context,
      () => this.getTableSchema(request.table, context),
    );
    const keys = schema.keys;
    try {
      return await deleteRowsSequentially(
        request.primaryKeyValuesList,
        context,
        (criteria) => {
          const input = this.buildDeleteItemInput(
            request.table,
            keys,
            criteria,
          );
          return async () => {
            try {
              const response = await this.requireClient().send(
                new DeleteItemCommand(input),
                context ? { abortSignal: context.signal } : undefined,
              );
              return response.Attributes ? "deleted" : "notfound";
            } catch (error) {
              if (this.isConditionalCheckFailure(error)) return "notfound";
              if (this.isWriteThrottled(error)) {
                throw new MutationNotExecutedError(
                  `Delete was throttled by DynamoDB and was not applied: ${error instanceof Error ? error.message : String(error)}`,
                  error,
                );
              }
              throw error;
            }
          };
        },
      );
    } finally {
      this.invalidateCursorCacheForTable(request.table);
    }
  }

  buildMutationPreviewStatement(
    operation: "insert" | "update" | "delete",
    _database: string,
    _schema: string,
    table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      originalValues?: Record<string, unknown>;
      originalTypes?: Record<string, MongoValueTypeHint>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
  ): string {
    return this.buildMutationPreviewDocuments(operation, table, data)
      .map((document) => this.formatNativePreviewEnvelope(document))
      .join("\n\n");
  }

  async buildMutationPreviewStatements(
    operation: "insert" | "update" | "delete",
    _database: string,
    _schema: string,
    table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
  ): Promise<string[]> {
    const keyNames =
      operation === "insert"
        ? (await this.getTableSchema(table)).keys
        : undefined;
    return this.buildMutationPreviewDocuments(
      operation,
      table,
      data,
      keyNames,
    ).map((document) => this.formatNativePreviewEnvelope(document));
  }

  async runTransaction(operations: TransactionOperation[]): Promise<void> {
    if (operations.length > 1) {
      throw new Error(
        "[RapiDB] DynamoDB driver does not support atomic multi-operation transactions. Apply one row at a time.",
      );
    }
    for (const operation of operations) {
      await this.query(operation.sql, operation.params);
    }
  }

  quoteIdentifier(name: string): string {
    return `"${name.replace(/"/g, '""')}"`;
  }

  qualifiedTableName(
    _database: string,
    _schema: string,
    table: string,
  ): string {
    return this.quoteIdentifier(table);
  }

  buildPagination(
    _offset: number,
    limit: number,
    _paramIndex: number,
  ): PaginationResult {
    return {
      sql: "LIMIT ?",
      params: [limit],
    };
  }

  buildOrderByDefault(_cols: ColumnTypeMeta[]): string {
    return "";
  }

  coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (value === null || value === undefined) {
      return value;
    }
    if (typeof value !== "string") {
      return value;
    }

    const nativeType = column.nativeType.toLowerCase();
    const decoded =
      nativeType === "binary set" ? value : decodeDynamoCellInput(value, true);
    if (decoded !== value) {
      return decoded;
    }

    const trimmed = value.trim();
    if (
      value.startsWith(DYNAMODB_NATIVE_CELL_VALUE_PREFIX) ||
      (nativeType !== "string" &&
        trimmed.startsWith(DYNAMODB_NATIVE_CELL_VALUE_PREFIX))
    ) {
      const error = getDynamoDbNativeCellValidationError(trimmed, nativeType);
      if (error) throw new Error(error);
      return this.parseNativeCellAttributeValue(
        trimmed.slice(DYNAMODB_NATIVE_CELL_VALUE_PREFIX.length),
      );
    }

    switch (nativeType) {
      case "null":
        return /^null$/i.test(trimmed) ? null : value;
      case "boolean":
        if (/^(true|1)$/i.test(trimmed)) {
          return true;
        }
        if (/^(false|0)$/i.test(trimmed)) {
          return false;
        }
        throw new Error(
          `DynamoDB Boolean value for "${column.name}" must be true, false, 1, or 0.`,
        );
      case "number": {
        if (!DYNAMODB_NUMBER_RE.test(trimmed)) {
          throw new Error(
            `DynamoDB Number value for "${column.name}" must be a valid number.`,
          );
        }
        validateDynamoDbNumberPrecision(trimmed);
        return NumberValueImpl.from(trimmed);
      }
      case "binary": {
        if (trimmed === "") return value;
        const parsed = this.parseBinaryInput(trimmed);
        if (parsed !== null) return parsed;
        throw new Error(
          `DynamoDB Binary value for "${column.name}" must be 0x-prefixed hex or base64.`,
        );
      }
      case "string set": {
        const entries = parseDynamoDbStringSetInput(trimmed);
        if (entries !== null) return new Set(entries);
        throw new Error(
          `DynamoDB String Set value for "${column.name}" must be a <<'...'>> literal or a non-empty JSON array of strings.`,
        );
      }
      case "number set": {
        const entries = parseDynamoDbNumberSetInput(trimmed);
        return new Set(entries.map((entry) => NumberValueImpl.from(entry)));
      }
      case "binary set": {
        const entries = parseDynamoDbBinarySetInput(trimmed);
        return new Set(entries.map((entry) => Buffer.from(entry, "base64")));
      }
      case "list": {
        const parsed = this.parseExactJsonValue(trimmed);
        if (Array.isArray(parsed)) return parsed;
        throw new Error(
          "Enter a JSON array before applying this DynamoDB List value.",
        );
      }
      case "map": {
        const parsed = this.parseExactJsonValue(trimmed);
        if (this.isPlainObject(parsed)) return parsed;
        throw new Error(
          "Enter a JSON object before applying this DynamoDB Map value.",
        );
      }
      default:
        if (column.category === "array") {
          const parsed = this.parseJsonValue(trimmed);
          return Array.isArray(parsed) ? parsed : value;
        }
        if (column.category === "json") {
          return this.parseJsonValue(trimmed) ?? value;
        }
        return value;
    }
  }

  formatOutputValue(value: unknown, _column: ColumnTypeMeta): unknown {
    return this.formatDynamoCellValue(value);
  }

  formatTableExportChunk(
    chunk: DriverTableExportChunk,
  ): DriverTableExportChunk {
    const missingCells: NonNullable<DriverTableExportChunk["missingCells"]> =
      [];
    const rows = chunk.rows.map((displayRow, rowIndex) => {
      const rawRow = this.tableRawRows.get(displayRow) ?? displayRow;
      chunk.columns.forEach((column, columnIndex) => {
        if (!Object.hasOwn(rawRow, column.name)) {
          missingCells.push({ rowIndex, columnIndex });
        }
      });
      return this.mapDynamoItemToExportRow(rawRow);
    });
    return {
      columns: chunk.columns,
      rows,
      ...(missingCells.length > 0 ? { missingCells } : {}),
    };
  }

  checkPersistedEdit(
    _column: ColumnTypeMeta,
    _expectedValue: unknown,
    _options?: { persistedValue: unknown },
  ) {
    return null;
  }

  normalizeFilterValue(
    _column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
  ) {
    if (operator === "is_null" || operator === "is_not_null") {
      return undefined;
    }
    return value;
  }

  buildFilterCondition(
    column: ColumnTypeMeta,
    operator: FilterOperator,
    value: string | [string, string] | undefined,
    _paramIndex: number,
  ): FilterConditionResult | null {
    const identifier = this.quoteIdentifier(column.name);
    if (operator === "is_null") {
      return {
        sql: `(${identifier} IS NULL OR ${identifier} IS MISSING)`,
        params: [],
      };
    }
    if (operator === "is_not_null") {
      return {
        sql: `${identifier} IS NOT NULL`,
        params: [],
      };
    }
    if (value === undefined) {
      return null;
    }
    if (operator === "between") {
      if (!Array.isArray(value)) {
        return null;
      }
      return {
        sql: `${identifier} BETWEEN ? AND ?`,
        params: value.map((entry) => this.coerceFilterParameter(column, entry)),
      };
    }
    if (operator === "in") {
      if (typeof value !== "string") {
        return null;
      }
      const parts = this.splitFilterList(value);
      if (parts.length === 0) {
        return null;
      }
      return {
        sql: `${identifier} IN (${parts.map(() => "?").join(", ")})`,
        params: parts.map((entry) => this.coerceFilterParameter(column, entry)),
      };
    }
    if (operator === "like" || operator === "ilike") {
      if (typeof value !== "string") {
        return null;
      }
      return {
        sql: `contains(${identifier}, ?)`,
        params: [decodeDynamoCellInput(value)],
      };
    }
    if (typeof value !== "string") {
      return null;
    }
    const param = this.coerceFilterParameter(column, value);
    const scalarOperator = this.resolveScalarFilterOperator(operator);
    return scalarOperator
      ? { sql: `${identifier} ${scalarOperator} ?`, params: [param] }
      : null;
  }

  buildInsertDefaultValuesSql(qualifiedTableName: string): string {
    return this.formatNativePreviewEnvelope({
      operation: "PutItem",
      input: {
        TableName: qualifiedTableName,
        Item: {},
      },
    });
  }

  buildInsertValueExpr(_column: ColumnTypeMeta, _paramIndex: number): string {
    return "?";
  }

  buildSetExpr(column: ColumnTypeMeta): string {
    return `${this.quoteIdentifier(column.name)} = ?`;
  }

  materializePreviewSql(sql: string, _params?: readonly unknown[]): string {
    return sql;
  }

  private requireClient(): DynamoDBClient {
    const metadata = getMetadataContext();
    if (!this.client || !this.connected) {
      throw new Error("DynamoDB is not connected.");
    }
    if (!metadata) return this.client;
    return new Proxy(this.client, {
      get(target, property) {
        if (property === "send")
          return (
            command: unknown,
            options?: { abortSignal?: AbortSignal },
          ) => {
            metadata.signal.throwIfAborted();
            return Reflect.apply(target.send, target, [
              command,
              {
                ...options,
                abortSignal: options?.abortSignal
                  ? AbortSignal.any([options.abortSignal, metadata.signal])
                  : metadata.signal,
              },
            ]);
          };
        const value = Reflect.get(target, property, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
  }

  private async retryRead<T>(
    read: () => Promise<T>,
    signal?: AbortSignal,
    deadline?: number,
  ): Promise<T> {
    const retryUntil = Math.min(
      Date.now() + DYNAMODB_READ_RETRY_BUDGET_MS,
      deadline ?? Number.POSITIVE_INFINITY,
    );
    for (let attempt = 1; ; attempt++) {
      try {
        return await read();
      } catch (error: unknown) {
        const ceiling = Math.min(
          DYNAMODB_READ_RETRY_MAX_DELAY_MS,
          DYNAMODB_READ_RETRY_BASE_DELAY_MS * 2 ** (attempt - 1),
        );
        const wait = Math.round(ceiling / 2 + (Math.random() * ceiling) / 2);
        if (
          attempt >= DYNAMODB_READ_MAX_ATTEMPTS ||
          signal?.aborted ||
          !this.isRetryableReadError(error) ||
          Date.now() + wait >= retryUntil
        ) {
          throw error;
        }
        await delay(wait, undefined, signal ? { signal } : undefined);
      }
    }
  }

  private isRetryableReadError(error: unknown): boolean {
    if (!isRecord(error)) {
      return false;
    }
    const statusCode = isRecord(error.$metadata)
      ? error.$metadata.httpStatusCode
      : undefined;
    return (
      (typeof error.name === "string" &&
        DYNAMODB_RETRYABLE_READ_ERRORS.has(error.name)) ||
      isRecord(error.$retryable) ||
      statusCode === 429 ||
      (typeof statusCode === "number" && statusCode >= 500)
    );
  }

  private invalidateCursorCacheForTable(table: string): void {
    if (!table) {
      return;
    }
    this.clearDescribedColumnsCache(table);
    const serializedTable = JSON.stringify(table).slice(1, -1);
    for (const key of [...this.cursorCache.keys()]) {
      if (key.includes(`"table":"${serializedTable}"`)) {
        this.cursorCache.delete(key);
      }
    }
  }

  clearTableReadCache(): void {
    this.cursorCache.clear();
    this.clearDescribedColumnsCache();
  }

  private async describeTableDefinition(
    table: string,
  ): Promise<TableDescription> {
    const response = await this.retryRead(
      () =>
        this.requireClient().send(
          new DescribeTableCommand({ TableName: table }),
        ),
      getMetadataContext()?.signal,
    );
    if (!response.Table) {
      throw new Error(`Table "${table}" not found`);
    }

    return response.Table;
  }

  private buildAwsCliCommand(
    baseCommand: string,
    // A one-element entry is a bare boolean flag.
    args: Array<readonly [string, string | undefined] | readonly [string]>,
  ): string {
    const definedArgs = args.filter(
      (arg) => arg.length === 1 || arg[1] !== undefined,
    );
    return [
      `${baseCommand} \\`,
      ...definedArgs.map(
        (arg, index) =>
          `  ${arg.join(" ")}${index === definedArgs.length - 1 ? "" : " \\"}`,
      ),
    ].join("\n");
  }

  private formatCliJson(value: unknown): string {
    return `'${JSON.stringify(value).replaceAll("'", "'\\''")}'`;
  }

  private resolveBillingMode(
    table: TableDescription,
  ): "PAY_PER_REQUEST" | "PROVISIONED" {
    const summaryMode = table.BillingModeSummary?.BillingMode;
    if (summaryMode === "PAY_PER_REQUEST" || summaryMode === "PROVISIONED") {
      return summaryMode;
    }

    const throughput = table.ProvisionedThroughput;
    return throughput?.ReadCapacityUnits !== undefined ||
      throughput?.WriteCapacityUnits !== undefined
      ? "PROVISIONED"
      : "PAY_PER_REQUEST";
  }

  private normalizeProvisionedThroughput(
    throughput: ProvisionedThroughputDescription | undefined,
  ): { ReadCapacityUnits: number; WriteCapacityUnits: number } | undefined {
    const readCapacityUnits = throughput?.ReadCapacityUnits;
    const writeCapacityUnits = throughput?.WriteCapacityUnits;
    if (readCapacityUnits === undefined || writeCapacityUnits === undefined) {
      return undefined;
    }

    return {
      ReadCapacityUnits: Number(readCapacityUnits),
      WriteCapacityUnits: Number(writeCapacityUnits),
    };
  }

  private normalizeProjection(projection: Projection | undefined): Projection {
    return {
      ProjectionType: projection?.ProjectionType ?? "ALL",
      NonKeyAttributes: projection?.NonKeyAttributes,
    };
  }

  private serializeCreateIndex(
    index: GlobalSecondaryIndexDescription | LocalSecondaryIndexDescription,
    billingMode?: "PAY_PER_REQUEST" | "PROVISIONED",
  ): Record<string, unknown> {
    const payload: Record<string, unknown> = {
      IndexName: index.IndexName,
      KeySchema: index.KeySchema ?? [],
      Projection: this.normalizeProjection(index.Projection),
    };

    if (
      billingMode === "PROVISIONED" &&
      "ProvisionedThroughput" in index &&
      index.ProvisionedThroughput
    ) {
      const throughput = this.normalizeProvisionedThroughput(
        index.ProvisionedThroughput,
      );
      if (throughput) {
        payload.ProvisionedThroughput = throughput;
      }
    }

    return payload;
  }

  private async getTableSchema(
    table: string,
    context: DynamoReadContext = {},
  ): Promise<DynamoTableSchema> {
    throwIfReadCancelled(context);
    try {
      const description = await this.retryRead(
        () =>
          this.requireClient().send(
            new DescribeTableCommand({ TableName: table }),
            context.signal ? { abortSignal: context.signal } : undefined,
          ),
        context.signal,
        context.deadline,
      );
      throwIfReadCancelled(context);
      const keyRoles = new Map<string, PrimaryKeyRole>();
      const keys = (description.Table?.KeySchema ?? []).flatMap((entry) => {
        const name = entry.AttributeName;
        if (!name) {
          return [];
        }

        if (entry.KeyType === "HASH") {
          keyRoles.set(name, "partition");
        } else if (entry.KeyType === "RANGE") {
          keyRoles.set(name, "sort");
        }

        return [name];
      });
      const attrTypes = new Map(
        (description.Table?.AttributeDefinitions ?? []).map((attr) => [
          attr.AttributeName ?? "",
          attr.AttributeType ?? "S",
        ]),
      );
      return {
        keys,
        keyRoles,
        attrTypes,
        partitionKey: keys[0],
        sortKey: keys[1],
        secondaryIndexes: [
          ...this.extractSecondaryIndexes(
            description.Table?.GlobalSecondaryIndexes ?? [],
            "global",
          ),
          ...this.extractSecondaryIndexes(
            description.Table?.LocalSecondaryIndexes ?? [],
            "local",
          ),
        ],
      };
    } catch (error: unknown) {
      throwIfReadCancelled(context);
      if (
        !(error instanceof Error) ||
        (error.name !== "ResourceNotFoundException" &&
          error.name !== "AccessDeniedException")
      ) {
        throw error;
      }
      return {
        keys: [],
        keyRoles: new Map(),
        attrTypes: new Map(),
        secondaryIndexes: [],
      };
    }
  }

  private extractSecondaryIndexes(
    indexes: ReadonlyArray<
      GlobalSecondaryIndexDescription | LocalSecondaryIndexDescription
    >,
    type: "global" | "local",
  ): DynamoSecondaryIndexSchema[] {
    return indexes
      .map((index): DynamoSecondaryIndexSchema | null => {
        const keyNames = (index.KeySchema ?? [])
          .map((entry) => entry.AttributeName)
          .filter((name): name is string => Boolean(name));
        const partitionKey = keyNames[0];
        if (!partitionKey || !index.IndexName) {
          return null;
        }
        const sortKey = keyNames[1];
        return {
          name: index.IndexName,
          partitionKey,
          ...(sortKey ? { sortKey } : {}),
          projectionType: index.Projection?.ProjectionType,
          ...("IndexStatus" in index && index.IndexStatus
            ? { indexStatus: index.IndexStatus }
            : {}),
          type,
        } satisfies DynamoSecondaryIndexSchema;
      })
      .filter((index): index is DynamoSecondaryIndexSchema => index !== null);
  }

  private buildReadPlan(
    request: DriverTablePageRequest,
    schema: DynamoTableSchema,
    columns: readonly ColumnTypeMeta[],
  ): DynamoReadPlan {
    const indexedFilters = request.filters.map((filter, index) => ({
      filter,
      index,
    }));
    const columnsByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    const fullPrimaryKey = this.resolveFullPrimaryKeyEquality(
      indexedFilters,
      schema.keys,
      columnsByName,
    );
    const onlyFullPrimaryKeyEqualities =
      fullPrimaryKey !== null && indexedFilters.length === schema.keys.length;
    if (
      fullPrimaryKey &&
      (onlyFullPrimaryKeyEqualities ||
        this.requiresClientSideFiltering(request.filters, columns) ||
        request.sort !== null)
    ) {
      return {
        kind: "getItem",
        table: request.table,
        schema,
        key: fullPrimaryKey,
        requestSignature: stableStringify({
          kind: "getItem",
          table: request.table,
          key: fullPrimaryKey,
        }),
      };
    }

    const queryCandidates = [
      {
        indexName: undefined,
        partitionKey: schema.partitionKey,
        sortKey: schema.sortKey,
        requireSortKeyCondition: false,
      },
      ...schema.secondaryIndexes
        .filter(
          (index) =>
            index.projectionType === "ALL" &&
            (index.indexStatus === undefined || index.indexStatus === "ACTIVE"),
        )
        .map((index) => ({
          indexName: index.name,
          partitionKey: index.partitionKey,
          sortKey: index.sortKey,
          requireSortKeyCondition:
            index.sortKey !== undefined && !schema.keys.includes(index.sortKey),
        })),
    ];

    for (const candidate of queryCandidates) {
      const plan = this.buildQueryReadPlan(
        request.table,
        schema,
        candidate.indexName,
        candidate.partitionKey,
        candidate.sortKey,
        indexedFilters,
        columnsByName,
        candidate.requireSortKeyCondition,
      );
      if (plan) {
        return plan;
      }
    }

    return this.buildScanReadPlan(
      request.table,
      schema,
      indexedFilters,
      columnsByName,
    );
  }

  private resolveFullPrimaryKeyEquality(
    indexedFilters: readonly IndexedFilter[],
    keyNames: readonly string[],
    columnsByName: ReadonlyMap<string, ColumnTypeMeta>,
  ): Record<string, unknown> | null {
    if (keyNames.length === 0) {
      return null;
    }

    const entries: Array<[string, unknown]> = [];
    for (const keyName of keyNames) {
      const keyFilters = indexedFilters.filter(
        ({ filter }) => filter.column === keyName,
      );
      if (
        keyFilters.length !== 1 ||
        keyFilters[0].filter.operator !== "eq" ||
        !("value" in keyFilters[0].filter)
      ) {
        return null;
      }
      const value = this.coerceFilterValueForColumn(
        columnsByName.get(keyName),
        keyFilters[0].filter.value,
      );
      if (this.isEmptyKeyValue(value)) {
        return null;
      }
      entries.push([keyName, value]);
    }
    return Object.fromEntries(entries);
  }

  private isEmptyKeyValue(value: unknown): boolean {
    if (Array.isArray(value)) {
      return value.some((entry) => this.isEmptyKeyValue(entry));
    }
    return value === "" || this.toBinaryBuffer(value)?.length === 0;
  }

  private buildQueryReadPlan(
    table: string,
    schema: DynamoTableSchema,
    indexName: string | undefined,
    partitionKey: string | undefined,
    sortKey: string | undefined,
    indexedFilters: readonly IndexedFilter[],
    columnsByName: ReadonlyMap<string, ColumnTypeMeta>,
    requireSortKeyCondition: boolean,
  ): QueryReadPlan | null {
    if (!partitionKey) {
      return null;
    }

    const state = this.createExpressionState();
    const consumed = new Set<number>();
    const partitionFilter = indexedFilters.find(
      ({ filter }) =>
        filter.column === partitionKey && filter.operator === "eq",
    );
    if (!partitionFilter || !("value" in partitionFilter.filter)) {
      return null;
    }
    consumed.add(partitionFilter.index);

    const partitionKeyValue = this.coerceFilterValueForColumn(
      columnsByName.get(partitionKey),
      partitionFilter.filter.value,
    );
    if (this.isEmptyKeyValue(partitionKeyValue)) {
      return null;
    }
    const partitionName = this.addNamePlaceholder(state, partitionKey);
    const partitionValue = this.addValuePlaceholder(state, partitionKeyValue);
    let keyConditionExpression = `${partitionName} = ${partitionValue}`;

    if (sortKey) {
      const sortCondition = this.buildSortKeyCondition(
        sortKey,
        indexedFilters,
        columnsByName.get(sortKey),
        state,
      );
      if (sortCondition) {
        keyConditionExpression += ` AND ${sortCondition.expression}`;
        sortCondition.consumedIndexes.forEach((index) => {
          consumed.add(index);
        });
      } else if (requireSortKeyCondition) {
        return null;
      }
    }

    const remainingFilters = indexedFilters.filter(
      ({ index }) => !consumed.has(index),
    );
    if (
      remainingFilters.some(
        ({ filter }) =>
          (filter.column === partitionKey || filter.column === sortKey) &&
          !this.requiresClientSideFilter(
            filter,
            columnsByName.get(filter.column),
          ),
      )
    ) {
      return null;
    }
    const filterExpression = this.buildNativeFilterExpression(
      remainingFilters,
      columnsByName,
      state,
    );

    const baseInput: Omit<QueryCommandInput, "ExclusiveStartKey" | "Limit"> = {
      TableName: table,
      KeyConditionExpression: keyConditionExpression,
      ...(indexName ? { IndexName: indexName } : {}),
      ...(filterExpression ? { FilterExpression: filterExpression } : {}),
      ...(Object.keys(state.names).length > 0
        ? { ExpressionAttributeNames: state.names }
        : {}),
      ...(Object.keys(state.values).length > 0
        ? { ExpressionAttributeValues: state.values }
        : {}),
    };

    return {
      kind: "query",
      table,
      schema,
      baseInput,
      sortKeyName: sortKey,
      requestSignature: stableStringify({
        kind: "query",
        table,
        indexName,
        keyConditionExpression,
        filterExpression,
        names: state.names,
        values: state.values,
      }),
    };
  }

  private buildScanReadPlan(
    table: string,
    schema: DynamoTableSchema,
    indexedFilters: readonly IndexedFilter[],
    columnsByName: ReadonlyMap<string, ColumnTypeMeta>,
  ): ScanReadPlan {
    const state = this.createExpressionState();
    const filterExpression = this.buildNativeFilterExpression(
      indexedFilters,
      columnsByName,
      state,
    );

    return {
      kind: "scan",
      table,
      schema,
      baseInput: {
        TableName: table,
        ...(filterExpression ? { FilterExpression: filterExpression } : {}),
        ...(Object.keys(state.names).length > 0
          ? { ExpressionAttributeNames: state.names }
          : {}),
        ...(Object.keys(state.values).length > 0
          ? { ExpressionAttributeValues: state.values }
          : {}),
      },
      requestSignature: stableStringify({
        kind: "scan",
        table,
        filterExpression,
        names: state.names,
        values: state.values,
      }),
    };
  }

  private buildSortKeyCondition(
    sortKey: string,
    indexedFilters: readonly IndexedFilter[],
    column: ColumnTypeMeta | undefined,
    state: ExpressionState,
  ): { expression: string; consumedIndexes: number[] } | null {
    const keyFilters = indexedFilters.filter(
      ({ filter }) => filter.column === sortKey,
    );
    if (keyFilters.length === 0) {
      return null;
    }

    const eqFilter = keyFilters.find(({ filter }) => filter.operator === "eq");
    if (eqFilter && "value" in eqFilter.filter) {
      const keyValue = this.coerceFilterValueForColumn(
        column,
        eqFilter.filter.value,
      );
      if (this.isEmptyKeyValue(keyValue)) {
        return null;
      }
      const name = this.addNamePlaceholder(state, sortKey);
      const value = this.addValuePlaceholder(state, keyValue);
      return {
        expression: `${name} = ${value}`,
        consumedIndexes: [eqFilter.index],
      };
    }

    const betweenFilter = keyFilters.find(
      ({ filter }) => filter.operator === "between",
    );
    if (
      betweenFilter &&
      "value" in betweenFilter.filter &&
      Array.isArray(betweenFilter.filter.value)
    ) {
      const [leftRaw, rightRaw] = betweenFilter.filter.value;
      const leftValue = this.coerceFilterValueForColumn(column, leftRaw);
      const rightValue = this.coerceFilterValueForColumn(column, rightRaw);
      if (this.isEmptyKeyValue(leftValue) || this.isEmptyKeyValue(rightValue)) {
        return null;
      }
      const name = this.addNamePlaceholder(state, sortKey);
      const left = this.addValuePlaceholder(state, leftValue);
      const right = this.addValuePlaceholder(state, rightValue);
      return {
        expression: `${name} BETWEEN ${left} AND ${right}`,
        consumedIndexes: [betweenFilter.index],
      };
    }

    const comparator = keyFilters.find(({ filter }) =>
      ["gte", "gt", "lte", "lt"].includes(filter.operator),
    );
    if (comparator && "value" in comparator.filter) {
      const keyValue = this.coerceFilterValueForColumn(
        column,
        comparator.filter.value,
      );
      if (this.isEmptyKeyValue(keyValue)) {
        return null;
      }
      const name = this.addNamePlaceholder(state, sortKey);
      const value = this.addValuePlaceholder(state, keyValue);
      const operator = this.resolveScalarFilterOperator(
        comparator.filter.operator,
      );
      if (!operator) {
        return null;
      }
      return {
        expression: `${name} ${operator} ${value}`,
        consumedIndexes: [comparator.index],
      };
    }

    return null;
  }

  private createExpressionState(): ExpressionState {
    return {
      names: {},
      values: {},
      nameCounter: 0,
      valueCounter: 0,
      nameByColumn: new Map(),
    };
  }

  private addNamePlaceholder(
    state: ExpressionState,
    columnName: string,
  ): string {
    const existing = state.nameByColumn.get(columnName);
    if (existing) {
      return existing;
    }
    const placeholder = `#n${state.nameCounter}`;
    state.nameCounter += 1;
    state.nameByColumn.set(columnName, placeholder);
    state.names[placeholder] = columnName;
    return placeholder;
  }

  private addValuePlaceholder(state: ExpressionState, value: unknown): string {
    const placeholder = `:v${state.valueCounter}`;
    state.valueCounter += 1;
    state.values[placeholder] = this.toAttributeValue(value);
    return placeholder;
  }

  private buildNativeFilterExpression(
    indexedFilters: readonly IndexedFilter[],
    columnsByName: ReadonlyMap<string, ColumnTypeMeta>,
    state: ExpressionState,
  ): string | undefined {
    const parts = indexedFilters.flatMap(({ filter }) => {
      const column = columnsByName.get(filter.column);
      if (this.requiresClientSideFilter(filter, column)) {
        return [];
      }
      const expression = this.buildNativeFilterExpressionPart(
        filter,
        column,
        state,
      );
      return expression ? [expression] : [];
    });
    return parts.length > 0 ? parts.join(" AND ") : undefined;
  }

  private buildNativeFilterExpressionPart(
    filter: FilterExpression,
    column: ColumnTypeMeta | undefined,
    state: ExpressionState,
  ): string | null {
    const name = this.addNamePlaceholder(state, filter.column);
    switch (filter.operator) {
      case "is_null": {
        const nullType = this.addValuePlaceholder(state, "NULL");
        return `(attribute_not_exists(${name}) OR attribute_type(${name}, ${nullType}))`;
      }
      case "is_not_null": {
        const nullType = this.addValuePlaceholder(state, "NULL");
        return `(attribute_exists(${name}) AND NOT attribute_type(${name}, ${nullType}))`;
      }
      case "between": {
        if (!("value" in filter) || !Array.isArray(filter.value)) {
          return null;
        }
        const left = this.addValuePlaceholder(
          state,
          this.coerceFilterValueForColumn(column, filter.value[0]),
        );
        const right = this.addValuePlaceholder(
          state,
          this.coerceFilterValueForColumn(column, filter.value[1]),
        );
        return `${name} BETWEEN ${left} AND ${right}`;
      }
      case "in": {
        if (!("value" in filter) || typeof filter.value !== "string") {
          return null;
        }
        const values = this.splitFilterList(filter.value);
        if (values.length > DYNAMODB_MAX_IN_OPERANDS) {
          throw markRequestRefusal(
            new Error(
              `${DYNAMODB_TABLE_FILTER_ERROR_PREFIX} column ${JSON.stringify(filter.column)} lists ${values.length} values for in; DynamoDB accepts at most ${DYNAMODB_MAX_IN_OPERANDS}.`,
            ),
          );
        }
        if (values.length === 0) {
          return null;
        }
        const placeholders = values.map((entry) =>
          this.addValuePlaceholder(
            state,
            this.coerceFilterValueForColumn(column, entry),
          ),
        );
        return `${name} IN (${placeholders.join(", ")})`;
      }
      case "like":
      case "ilike": {
        if (!("value" in filter) || typeof filter.value !== "string") {
          return null;
        }
        const value = this.addValuePlaceholder(
          state,
          decodeDynamoCellInput(filter.value),
        );
        return `contains(${name}, ${value})`;
      }
      case "eq":
      case "neq":
      case "gt":
      case "gte":
      case "lt":
      case "lte": {
        if (!("value" in filter)) {
          return null;
        }
        const value = this.addValuePlaceholder(
          state,
          this.coerceFilterValueForColumn(column, filter.value),
        );
        const operator = this.resolveScalarFilterOperator(filter.operator);
        return operator ? `${name} ${operator} ${value}` : null;
      }
      default:
        return null;
    }
  }

  private resolveScalarFilterOperator(
    operator: FilterOperator,
  ): string | undefined {
    return DYNAMO_SCALAR_FILTER_OPERATORS[operator];
  }

  private supportsServerSort(
    plan: DynamoReadPlan,
    sort: DriverSortConfig,
  ): boolean {
    return plan.kind === "query" && plan.sortKeyName === sort.column;
  }

  private requiresClientSideFiltering(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): boolean {
    if (filters.length === 0) {
      return false;
    }
    const columnsByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    return filters.some((filter) =>
      this.requiresClientSideFilter(filter, columnsByName.get(filter.column)),
    );
  }

  private requiresClientSideFilter(
    filter: FilterExpression,
    column: ColumnTypeMeta | undefined,
  ): boolean {
    if (!column) {
      return false;
    }
    if (filter.operator === "ilike") {
      return true;
    }
    const nativeType = column.nativeType.toLowerCase();
    return (
      column.category === "json" ||
      column.category === "array" ||
      column.category === "binary" ||
      nativeType === "map" ||
      nativeType === "list" ||
      nativeType.endsWith(" set")
    );
  }

  private async readCursorBackedPage(
    plan: DynamoReadPlan,
    page: number,
    pageSize: number,
    sort: DriverSortConfig | null,
    context: DynamoReadContext,
  ): Promise<{ rows: Record<string, unknown>[] }> {
    if (plan.kind === "getItem") {
      if (page > 1) return { rows: [] };
      const response = await this.retryRead(
        () =>
          this.requireClient().send(
            new GetItemCommand({
              TableName: plan.table,
              Key: this.marshallKey(plan.key),
            }),
            context.signal ? { abortSignal: context.signal } : undefined,
          ),
        context.signal,
        context.deadline,
      );
      throwIfReadCancelled(context);
      return {
        rows: response.Item ? [this.unmarshallItem(response.Item)] : [],
      };
    }

    const order =
      plan.kind === "query" ? this.resolveScanIndexForward(plan, sort) : "scan";
    const cacheKey = `${plan.requestSignature}::${pageSize}::${order}`;
    const session = this.getCursorSession(cacheKey);
    if (session.terminalPage !== null && page >= session.terminalPage) {
      return { rows: [] };
    }

    let currentPage = 1;
    let cursor = session.pageStarts.get(1);
    for (const candidatePage of [...session.pageStarts.keys()].sort(
      (a, b) => a - b,
    )) {
      if (candidatePage <= page) {
        currentPage = candidatePage;
        cursor = session.pageStarts.get(candidatePage);
      }
    }

    const cycle =
      session.cursorCycle.nextPage === currentPage
        ? { ...session.cursorCycle }
        : {
            interval: 1,
            distance: 0,
            nextPage: currentPage,
            checkpoint: undefined,
          };

    while (currentPage <= page) {
      session.cursorCycle.nextPage = 0;
      for (const [signature, cursorPage] of session.cursorPages) {
        if (cursorPage > currentPage) session.cursorPages.delete(signature);
      }
      const step = await this.executeReadPlanStep(
        plan,
        cursor,
        pageSize,
        sort,
        context,
        {
          onCursor: (signature) => {
            const previousPage = session.cursorPages.get(signature);
            if (previousPage !== undefined && previousPage !== currentPage) {
              throw new Error(
                "DynamoDB read cursor repeated; stopped to avoid repeating rows.",
              );
            }
            advanceReadCursorCycle(cycle, signature);
            rememberReadCursor(session.cursorPages, signature, currentPage);
          },
        },
      );
      const nextPage = currentPage + 1;
      cycle.nextPage = nextPage;
      session.cursorCycle = { ...cycle };
      const recordedNextStart = session.pageStarts.get(nextPage);
      if (step.nextCursor === undefined) {
        if (recordedNextStart !== undefined) {
          this.discardCursorPagesAfter(plan, session, currentPage);
        }
        session.terminalPage = step.rows.length === 0 ? currentPage : nextPage;
      } else {
        if (
          (recordedNextStart !== undefined &&
            stableStringify(recordedNextStart) !==
              stableStringify(step.nextCursor)) ||
          (session.terminalPage !== null && session.terminalPage <= nextPage)
        ) {
          this.discardCursorPagesAfter(plan, session, nextPage);
        }
        this.setCursorPageStart(session, nextPage, step.nextCursor);
      }

      if (currentPage === page) {
        return { rows: step.rows };
      }
      if (step.nextCursor === undefined) {
        return { rows: [] };
      }

      cursor = step.nextCursor;
      currentPage = nextPage;
    }

    return { rows: [] };
  }

  private discardCursorPagesAfter(
    plan: QueryReadPlan | ScanReadPlan,
    session: DynamoCursorSession,
    page: number,
  ): void {
    for (const startPage of [...session.pageStarts.keys()]) {
      if (startPage > page) session.pageStarts.delete(startPage);
    }
    for (const [signature, cursorPage] of session.cursorPages) {
      if (cursorPage > page) session.cursorPages.delete(signature);
    }
    session.terminalPage = null;
    this.cursorCache.delete(`${plan.requestSignature}::count`);
  }

  private getCursorSession(cacheKey: string): DynamoCursorSession {
    const existing = this.cursorCache.get(cacheKey);
    if (existing) {
      this.cursorCache.delete(cacheKey);
      this.cursorCache.set(cacheKey, existing);
      return existing;
    }
    const session: DynamoCursorSession = {
      pageStarts: new Map([[1, undefined]]),
      cursorPages: new Map(),
      cursorCycle: { interval: 1, distance: 0, nextPage: 1 },
      terminalPage: null,
    };
    if (this.cursorCache.size >= DYNAMODB_CURSOR_CACHE_MAX_SESSIONS) {
      const oldestKey = this.cursorCache.keys().next().value;
      if (oldestKey !== undefined) this.cursorCache.delete(oldestKey);
    }
    this.cursorCache.set(cacheKey, session);
    return session;
  }

  private setCursorPageStart(
    session: DynamoCursorSession,
    page: number,
    cursor: Record<string, AttributeValue>,
  ): void {
    session.pageStarts.set(page, cursor);
    if (session.pageStarts.size <= DYNAMODB_CURSOR_SESSION_MAX_PAGE_STARTS) {
      return;
    }
    const oldestPage = [...session.pageStarts.keys()]
      .filter((candidate) => candidate !== 1)
      .sort((left, right) => left - right)[0];
    if (oldestPage !== undefined) {
      session.pageStarts.delete(oldestPage);
      for (const [signature, cursorPage] of session.cursorPages) {
        if (cursorPage === oldestPage) session.cursorPages.delete(signature);
      }
    }
  }

  private async executeReadPlanStep(
    plan: QueryReadPlan | ScanReadPlan,
    cursor: Record<string, AttributeValue> | undefined,
    pageSize: number,
    sort: DriverSortConfig | null,
    context: DynamoReadContext,
    options: {
      cursorHistory?: DynamoCursorHistory;
      onCursor?: (signature: string) => void;
      fillPage?: boolean;
    } = {},
  ): Promise<ReadStepResult> {
    const rows: Record<string, unknown>[] = [];
    const cursorHistory = options.cursorHistory ?? createReadCursorHistory();
    let nextCursor = cursor;
    if (cursor && !options.cursorHistory) {
      rememberReadCursor(cursorHistory.recent, stableStringify(cursor), true);
    }
    do {
      throwIfReadCancelled(context);
      const limit = pageSize - rows.length;
      if (plan.kind === "query") {
        const input: QueryCommandInput = {
          ...plan.baseInput,
          ScanIndexForward: this.resolveScanIndexForward(plan, sort),
          Limit: limit,
          ...(nextCursor ? { ExclusiveStartKey: nextCursor } : {}),
        };
        const response = await this.retryRead(
          () =>
            this.requireClient().send(
              new QueryCommand(input),
              context.signal ? { abortSignal: context.signal } : undefined,
            ),
          context.signal,
          context.deadline,
        );
        throwIfReadCancelled(context);
        rows.push(
          ...(response.Items ?? []).map((item) => this.unmarshallItem(item)),
        );
        nextCursor = response.LastEvaluatedKey;
      } else {
        const input: ScanCommandInput = {
          ...plan.baseInput,
          Limit: limit,
          ...(nextCursor ? { ExclusiveStartKey: nextCursor } : {}),
        };
        const response = await this.retryRead(
          () =>
            this.requireClient().send(
              new ScanCommand(input),
              context.signal ? { abortSignal: context.signal } : undefined,
            ),
          context.signal,
          context.deadline,
        );
        throwIfReadCancelled(context);
        rows.push(
          ...(response.Items ?? []).map((item) => this.unmarshallItem(item)),
        );
        nextCursor = response.LastEvaluatedKey;
      }
      nextCursor = this.trackReadCursor(
        nextCursor,
        cursorHistory,
        options.onCursor,
      );
    } while (
      rows.length < pageSize &&
      nextCursor !== undefined &&
      options.fillPage !== false
    );

    return { rows, nextCursor };
  }

  private trackReadCursor(
    cursor: Record<string, AttributeValue> | undefined,
    history: DynamoCursorHistory,
    onCursor?: (signature: string) => void,
  ): Record<string, AttributeValue> | undefined {
    if (!cursor || Object.keys(cursor).length === 0) return undefined;
    const signature = stableStringify(cursor);
    if (history.recent.has(signature)) {
      throw new Error(
        "DynamoDB read cursor repeated; stopped to avoid repeating rows.",
      );
    }
    advanceReadCursorCycle(history.cycle, signature);
    onCursor?.(signature);
    rememberReadCursor(history.recent, signature, true);
    return cursor;
  }

  private resolveScanIndexForward(
    plan: QueryReadPlan,
    sort: DriverSortConfig | null,
  ): boolean {
    return sort && plan.sortKeyName === sort.column
      ? sort.direction !== "desc"
      : plan.baseInput.ScanIndexForward !== false;
  }

  private async countReadPlan(
    plan: DynamoReadPlan,
    context: DynamoReadContext,
  ): Promise<{ totalCount: number; totalCountFromCache?: boolean }> {
    throwIfReadCancelled(context);
    if (plan.kind === "getItem") {
      const response = await this.retryRead(
        () =>
          this.requireClient().send(
            new GetItemCommand({
              TableName: plan.table,
              Key: this.marshallKey(plan.key),
            }),
            context.signal ? { abortSignal: context.signal } : undefined,
          ),
        context.signal,
        context.deadline,
      );
      throwIfReadCancelled(context);
      return { totalCount: response.Item ? 1 : 0 };
    }

    const cacheKey = `${plan.requestSignature}::count`;
    const session = this.getCursorSession(cacheKey);
    if (session.totalCount !== undefined) {
      return { totalCount: session.totalCount, totalCountFromCache: true };
    }

    let totalCount = 0;
    let cursor: Record<string, AttributeValue> | undefined;
    const cursorHistory = createReadCursorHistory();
    do {
      throwIfReadCancelled(context);
      if (plan.kind === "query") {
        const response = await this.retryRead(
          () =>
            this.requireClient().send(
              new QueryCommand({
                ...plan.baseInput,
                Select: "COUNT",
                ...(cursor ? { ExclusiveStartKey: cursor } : {}),
              }),
              context.signal ? { abortSignal: context.signal } : undefined,
            ),
          context.signal,
          context.deadline,
        );
        throwIfReadCancelled(context);
        totalCount += response.Count ?? 0;
        cursor = response.LastEvaluatedKey;
      } else {
        const response = await this.retryRead(
          () =>
            this.requireClient().send(
              new ScanCommand({
                ...plan.baseInput,
                Select: "COUNT",
                ...(cursor ? { ExclusiveStartKey: cursor } : {}),
              }),
              context.signal ? { abortSignal: context.signal } : undefined,
            ),
          context.signal,
          context.deadline,
        );
        throwIfReadCancelled(context);
        totalCount += response.Count ?? 0;
        cursor = response.LastEvaluatedKey;
      }
      cursor = this.trackReadCursor(cursor, cursorHistory);
    } while (cursor !== undefined);

    session.totalCount = totalCount;
    return { totalCount };
  }

  private async materializeReadPlanRows(
    plan: DynamoReadPlan,
    maxRows: number,
    context: DynamoReadContext = {},
    // Call it truncated only once a matching item past maxRows turns up: a
    // read can end with an empty page after exactly maxRows.
    confirmTruncation = false,
    sort: DriverSortConfig | null = null,
  ): Promise<MaterializedReadResult> {
    if (plan.kind === "getItem") {
      const response = await this.retryRead(
        () =>
          this.requireClient().send(
            new GetItemCommand({
              TableName: plan.table,
              Key: this.marshallKey(plan.key),
            }),
            context.signal ? { abortSignal: context.signal } : undefined,
          ),
        context.signal,
        context.deadline,
      );
      throwIfReadCancelled(context);
      return {
        rows: response.Item ? [this.unmarshallItem(response.Item)] : [],
        truncated: false,
      };
    }

    const rows: Record<string, unknown>[] = [];
    let cursor: Record<string, AttributeValue> | undefined;
    let truncated = false;
    const cursorHistory = createReadCursorHistory();
    do {
      const step = await this.executeReadPlanStep(
        plan,
        cursor,
        Math.min(maxRows - rows.length, DYNAMODB_CURSOR_FETCH_LIMIT),
        sort,
        context,
        { cursorHistory },
      );
      rows.push(...step.rows);
      cursor = step.nextCursor;
      if (rows.length >= maxRows && cursor !== undefined) {
        truncated = true;
        break;
      }
    } while (cursor !== undefined && rows.length < maxRows);
    while (truncated && confirmTruncation && cursor !== undefined) {
      const input = {
        ...plan.baseInput,
        Limit: plan.baseInput.FilterExpression
          ? DYNAMODB_CURSOR_FETCH_LIMIT
          : 1,
        Select: "COUNT" as const,
        ExclusiveStartKey: cursor,
      };
      const client = this.requireClient();
      const options = context.signal
        ? { abortSignal: context.signal }
        : undefined;
      const probe = await this.retryRead<
        QueryCommandOutput | ScanCommandOutput
      >(
        () =>
          plan.kind === "query"
            ? client.send(
                new QueryCommand({
                  ...input,
                  ScanIndexForward: this.resolveScanIndexForward(plan, sort),
                }),
                options,
              )
            : client.send(new ScanCommand(input), options),
        context.signal,
        context.deadline,
      );
      throwIfReadCancelled(context);
      if ((probe.Count ?? 0) > 0) break;
      cursor = this.trackReadCursor(probe.LastEvaluatedKey, cursorHistory);
      truncated = cursor !== undefined;
    }

    return { rows, truncated };
  }

  private async readClientFilteredPageWithoutMaterialization(
    plan: DynamoReadPlan,
    page: number,
    pageSize: number,
    sort: DriverSortConfig | null,
    filters: readonly FilterExpression[],
    describedByName: ReadonlyMap<string, ColumnTypeMeta>,
    context: DynamoReadContext,
  ): Promise<{
    rawRows: Record<string, unknown>[];
    formattedRows: Record<string, unknown>[];
  }> {
    const offset = Math.max(0, (page - 1) * pageSize);
    const requiredMatches = offset + pageSize;

    if (plan.kind === "getItem") {
      const response = await this.retryRead(
        () =>
          this.requireClient().send(
            new GetItemCommand({
              TableName: plan.table,
              Key: this.marshallKey(plan.key),
            }),
            context.signal ? { abortSignal: context.signal } : undefined,
          ),
        context.signal,
        context.deadline,
      );
      throwIfReadCancelled(context);
      const rawRows = response.Item ? [this.unmarshallItem(response.Item)] : [];
      const formattedRows = rawRows.map((row) =>
        this.formatDynamoRowForDisplay(row),
      );
      const filteredRows = this.applyDynamoFilters(formattedRows, filters, [
        ...describedByName.values(),
      ]);
      return {
        rawRows: filteredRows.length > 0 ? rawRows.slice(0, 1) : [],
        formattedRows: filteredRows.slice(offset, offset + pageSize),
      };
    }

    let cursor: Record<string, AttributeValue> | undefined;
    let matchedCount = 0;
    const pageRawRows: Record<string, unknown>[] = [];
    const pageFormattedRows: Record<string, unknown>[] = [];
    const cursorHistory = createReadCursorHistory();

    do {
      const step = await this.executeReadPlanStep(
        plan,
        cursor,
        DYNAMODB_CURSOR_FETCH_LIMIT,
        sort,
        context,
        { cursorHistory, fillPage: false },
      );
      for (const rawRow of step.rows) {
        const formattedRow = this.formatDynamoRowForDisplay(rawRow);
        if (
          this.applyDynamoFilters([formattedRow], filters, [
            ...describedByName.values(),
          ]).length === 0
        ) {
          continue;
        }

        matchedCount += 1;
        if (matchedCount <= offset) {
          continue;
        }

        if (pageFormattedRows.length < pageSize) {
          pageRawRows.push(rawRow);
          pageFormattedRows.push(formattedRow);
        }

        if (matchedCount >= requiredMatches) {
          return {
            rawRows: pageRawRows,
            formattedRows: pageFormattedRows,
          };
        }
      }

      cursor = step.nextCursor;
    } while (cursor !== undefined);

    return {
      rawRows: pageRawRows,
      formattedRows: pageFormattedRows,
    };
  }

  private buildPutItemInput(
    table: string,
    keyNames: readonly string[],
    values: Record<string, unknown>,
  ): PutItemCommandInput {
    const condition = this.buildMissingItemConditionExpression(keyNames);
    return {
      TableName: table,
      Item: this.marshallItem(values),
      ConditionExpression: condition.expression,
      ExpressionAttributeNames: condition.names,
    };
  }

  private buildUpdateItemInput(
    table: string,
    keyNames: readonly string[],
    update: DriverUpdateRowsRequest["updates"][number],
  ): UpdateItemCommandInput | null {
    const key = this.extractCompleteKey(keyNames, update.primaryKeys);
    const entries = Object.entries(update.changes).filter(
      ([name, value]) => !keyNames.includes(name) && value !== undefined,
    );
    for (const keyName of keyNames) {
      if (
        Object.hasOwn(update.changes, keyName) &&
        !(
          Object.hasOwn(update.primaryKeys, keyName) &&
          this.sameDynamoValue(
            update.changes[keyName],
            update.primaryKeys[keyName],
          )
        )
      ) {
        throw new Error(
          `DynamoDB does not support updating key attribute '${keyName}'.`,
        );
      }
    }
    if (!key || entries.length === 0) {
      return null;
    }

    const names: Record<string, string> = {};
    const values: Record<string, AttributeValue> = {};
    const assignments = entries.map(([name, value], index) => {
      const namePlaceholder = `#u${index}`;
      const valuePlaceholder = `:u${index}`;
      names[namePlaceholder] = name;
      values[valuePlaceholder] = this.toAttributeValue(value);
      return `${namePlaceholder} = ${valuePlaceholder}`;
    });
    const condition = this.buildExistingItemConditionExpression(keyNames);
    Object.assign(names, condition.names);
    const originalConditions: string[] = [];
    const originalNames = new Set([
      ...Object.keys(update.originalValues ?? {}),
      ...Object.keys(update.originalTypes ?? {}),
    ]);
    for (const name of originalNames) {
      const value = ownField(update.originalValues ?? {}, name);
      const missing =
        (update.originalTypes && Object.hasOwn(update.originalTypes, name)
          ? update.originalTypes[name]?.nativeType
          : undefined) === "missing" &&
        (value === undefined || value === null);
      if (keyNames.includes(name) || (value === undefined && !missing)) {
        continue;
      }
      const index = originalConditions.length;
      const namePlaceholder = `#o${index}`;
      names[namePlaceholder] = name;
      if (missing) {
        originalConditions.push(`attribute_not_exists(${namePlaceholder})`);
      } else if (value === null) {
        originalConditions.push(`${namePlaceholder} = :o${index}`);
        values[`:o${index}`] = { NULL: true };
      } else {
        originalConditions.push(`${namePlaceholder} = :o${index}`);
        values[`:o${index}`] = this.toAttributeValue(value);
      }
    }

    return {
      TableName: table,
      Key: this.marshallKey(key),
      UpdateExpression: `SET ${assignments.join(", ")}`,
      ConditionExpression: [condition.expression, ...originalConditions].join(
        " AND ",
      ),
      ExpressionAttributeNames: names,
      ExpressionAttributeValues: values,
      ReturnValues: "ALL_NEW",
    };
  }

  private buildDeleteItemInput(
    table: string,
    keyNames: readonly string[],
    criteria: Record<string, unknown>,
  ): DeleteItemCommandInput {
    const key = this.extractCompleteKey(keyNames, criteria);
    if (!key) {
      throw new Error("DynamoDB delete requires the full primary key.");
    }
    const condition = this.buildExistingItemConditionExpression(keyNames);
    return {
      TableName: table,
      Key: this.marshallKey(key),
      ConditionExpression: condition.expression,
      ExpressionAttributeNames: condition.names,
      ReturnValues: "ALL_OLD",
    };
  }

  private extractCompleteKey(
    keyNames: readonly string[],
    source: Record<string, unknown>,
  ): Record<string, unknown> | null {
    if (keyNames.length === 0) {
      return null;
    }
    const entries: Array<[string, unknown]> = [];
    for (const keyName of keyNames) {
      const value = Object.hasOwn(source, keyName)
        ? source[keyName]
        : undefined;
      if (value === undefined) {
        return null;
      }
      entries.push([keyName, value]);
    }
    return Object.fromEntries(entries);
  }

  private sameDynamoValue(left: unknown, right: unknown): boolean {
    let a: AttributeValue;
    let b: AttributeValue;
    try {
      a = this.toAttributeValue(left);
      b = this.toAttributeValue(right);
    } catch {
      return left === right;
    }
    if (a.N !== undefined && b.N !== undefined) {
      return canonicalDynamoNumber(a.N) === canonicalDynamoNumber(b.N);
    }
    if (a.B !== undefined && b.B !== undefined) {
      return Buffer.from(a.B).equals(Buffer.from(b.B));
    }
    return stableStringify(a) === stableStringify(b);
  }

  private buildExistingItemConditionExpression(keyNames: readonly string[]): {
    expression: string;
    names: Record<string, string>;
  } {
    return this.buildKeyConditionExpression(keyNames, "attribute_exists");
  }

  private buildMissingItemConditionExpression(keyNames: readonly string[]): {
    expression: string;
    names: Record<string, string>;
  } {
    return this.buildKeyConditionExpression(keyNames, "attribute_not_exists");
  }

  private buildKeyConditionExpression(
    keyNames: readonly string[],
    condition: "attribute_exists" | "attribute_not_exists",
  ): {
    expression: string;
    names: Record<string, string>;
  } {
    const names: Record<string, string> = {};
    const clauses = keyNames.map((keyName, index) => {
      const placeholder = `#k${index}`;
      names[placeholder] = keyName;
      return `${condition}(${placeholder})`;
    });
    return {
      expression: clauses.join(" AND "),
      names,
    };
  }

  private marshallItem(
    item: Record<string, unknown>,
  ): Record<string, AttributeValue> {
    return Object.fromEntries(
      Object.entries(item)
        .filter(([, value]) => value !== undefined)
        .map(([name, value]) => [name, this.toAttributeValue(value)]),
    );
  }

  private marshallKey(
    key: Record<string, unknown>,
  ): Record<string, AttributeValue> {
    return Object.fromEntries(
      Object.entries(key).map(([name, value]) => [
        name,
        this.toAttributeValue(value),
      ]),
    );
  }

  private toAttributeValue(value: unknown): AttributeValue {
    if (Array.isArray(value))
      return {
        L: value
          .filter((entry) => entry !== undefined)
          .map((entry) => this.toAttributeValue(entry)),
      };
    if (this.isPlainObject(value)) {
      return {
        M: Object.fromEntries(
          Object.entries(value)
            .filter(([, entry]) => entry !== undefined)
            .map(([name, entry]) => [name, this.toAttributeValue(entry)]),
        ),
      };
    }
    return marshall({ value }, { removeUndefinedValues: true })
      .value as AttributeValue;
  }

  private toDynamoExportValue(value: unknown): Record<string, unknown> {
    return this.serializeDynamoAttributeValue(this.toAttributeValue(value));
  }

  private serializeDynamoAttributeValue(
    value: AttributeValue,
  ): Record<string, unknown> {
    if (value.S !== undefined) return { S: value.S };
    if (value.N !== undefined) return { N: value.N };
    if (value.BOOL !== undefined) return { BOOL: value.BOOL };
    if (value.NULL !== undefined) return { NULL: value.NULL };
    if (value.B !== undefined) {
      return { B: Buffer.from(value.B).toString("base64") };
    }
    if (value.SS !== undefined) return { SS: [...value.SS] };
    if (value.NS !== undefined) return { NS: [...value.NS] };
    if (value.BS !== undefined) {
      return {
        BS: [...value.BS].map((entry) => Buffer.from(entry).toString("base64")),
      };
    }
    if (value.M !== undefined) {
      return {
        M: Object.fromEntries(
          Object.entries(value.M).map(([name, entry]) => [
            name,
            this.serializeDynamoAttributeValue(entry),
          ]),
        ),
      };
    }
    if (value.L !== undefined) {
      return {
        L: value.L.map((entry) => this.serializeDynamoAttributeValue(entry)),
      };
    }
    throw new Error("Unsupported DynamoDB AttributeValue in export.");
  }

  private mapDynamoItemToExportRow(
    row: Record<string, unknown>,
  ): Record<string, unknown> {
    return Object.fromEntries(
      Object.entries(row).map(([name, value]) => [
        name,
        this.toDynamoExportValue(value),
      ]),
    );
  }

  private unmarshallItem(
    item: Record<string, AttributeValue>,
  ): Record<string, unknown> {
    return Object.fromEntries(
      Object.entries(item).map(([name, value]) => [
        name,
        this.fromAttributeValue(value),
      ]),
    );
  }

  private fromAttributeValue(value: AttributeValue): unknown {
    if (value.M) return this.unmarshallItem(value.M);
    if (value.L) return value.L.map((entry) => this.fromAttributeValue(entry));
    return unmarshall(
      { value },
      {
        wrapNumbers: (value) => NumberValueImpl.from(value),
      },
    ).value;
  }

  private async dispatchNativeCommand(
    operation: DynamoDbNativeOperationName,
    input: Record<string, unknown>,
    options?: QueryExecutionOptions,
  ): Promise<QueryDispatchResult> {
    const spec = DYNAMO_NATIVE_DISPATCH_MAP[operation];
    const send = () =>
      this.requireClient().send(
        new spec.ctor(input as never) as never,
        ...(options?.signal
          ? ([{ abortSignal: options.signal }] as const)
          : []),
      );
    let output: Awaited<ReturnType<typeof send>>;
    try {
      output = READ_ONLY_DYNAMODB_OPERATIONS.has(operation)
        ? await this.retryRead(send, options?.signal)
        : await send();
    } catch (error: unknown) {
      if (
        !this.isConditionalCheckFailure(error) &&
        !this.isValidationException(error) &&
        !this.isTransactionCanceled(error)
      ) {
        this.applyNativeDispatchInvalidation(spec.invalidation, input);
      }
      throw error;
    }

    this.applyNativeDispatchInvalidation(spec.invalidation, input);

    return spec.includeInputInResult
      ? this.toQueryDispatchResult(
          operation,
          output as unknown as Record<string, unknown>,
          input,
        )
      : this.toQueryDispatchResult(
          operation,
          output as unknown as Record<string, unknown>,
        );
  }

  private applyNativeDispatchInvalidation(
    invalidation: DynamoNativeDispatchSpec["invalidation"],
    input: Record<string, unknown>,
  ): void {
    switch (invalidation) {
      case "table":
        this.invalidateCursorCacheForTable(String(input.TableName ?? ""));
        return;
      case "requestItems":
        this.invalidateAllTablesInRequest(input);
        return;
      case "transactItems":
        this.invalidateTablesInTransaction(input);
        return;
      default:
        return;
    }
  }

  private invalidateAllTablesInRequest(input: Record<string, unknown>): void {
    if (!isRecord(input.RequestItems)) {
      return;
    }
    for (const tableName of Object.keys(input.RequestItems)) {
      this.invalidateCursorCacheForTable(tableName);
    }
  }

  private invalidateTablesInTransaction(input: Record<string, unknown>): void {
    const transactItems = Array.isArray(input.TransactItems)
      ? input.TransactItems
      : [];
    for (const transactItem of transactItems) {
      if (!isRecord(transactItem)) {
        continue;
      }
      for (const value of Object.values(transactItem)) {
        if (isRecord(value) && typeof value.TableName === "string") {
          this.invalidateCursorCacheForTable(value.TableName);
        }
      }
    }
  }

  /**
   * The action and the requests query() sends for this text, parsed and
   * checked as query() does. Throws what query() throws for a text it
   * refuses before sending.
   */
  static describeQueryRequests(
    queryText: string,
    options: { writeIntent?: boolean } = {},
  ): {
    operation: DynamoDbNativeOperationName;
    inputs: Record<string, unknown>[];
  } {
    // Parsing uses no connection state.
    const parser = Object.create(DynamoDBDriver.prototype) as DynamoDBDriver;
    const inputs = parseDynamoDbNativeQueryInputs(queryText);
    const operation = parser.resolveNativeOperation(
      inputs,
      options.writeIntent === true,
    );
    for (const input of inputs) parser.requireInputRecord(input);
    return { operation, inputs };
  }

  private requireInputRecord(input: unknown): Record<string, unknown> {
    if (input === undefined) {
      return {};
    }
    if (!isRecord(input)) {
      throw new Error("DynamoDB native command input must be a JSON object.");
    }
    return this.normalizeNativeInputValue(input) as Record<string, unknown>;
  }

  private resolveNativeOperation(
    inputs: readonly Record<string, unknown>[],
    writeIntent = false,
  ): DynamoDbNativeOperationName {
    if (inputs.some(isUnsupportedDynamoDbCreateTableInput)) {
      throw new Error(
        "DynamoDB Query Editor does not support table administration requests (CreateTable, UpdateTable, DeleteTable). Manage tables with AWS administration tooling.",
      );
    }

    const inferredOperations = new Set<DynamoDbNativeOperationName>();
    for (const input of inputs) {
      const inferred = inferDynamoDbNativeOperationName(input);
      if (inferred) {
        inferredOperations.add(inferred);
      }
    }

    if (inferredOperations.size > 1) {
      const actions = [...inferredOperations];
      throw new Error(
        `DynamoDB native query text contains request bodies for multiple different actions: a script runs one action for all of its requests (here ${actions.slice(0, -1).join(", ")} and ${actions.at(-1)}). Send the requests of each action as a script of their own, one after the other.`,
      );
    }

    let inferredOperation = inferredOperations.values().next().value as
      | DynamoDbNativeOperationName
      | undefined;
    // TableName and Key alone fit both GetItem and DeleteItem. Text sent to
    // be written (execute_write) means DeleteItem; anywhere else GetItem.
    if (
      writeIntent &&
      inferredOperation === "GetItem" &&
      inputs.every(isBareDynamoKeyRequest)
    ) {
      inferredOperation = "DeleteItem";
    }

    if (inferredOperation) {
      const allowed = DYNAMODB_REQUEST_MEMBERS[inferredOperation];
      const unknown = [
        ...new Set(
          inputs.flatMap((input) =>
            Object.keys(input).filter((key) => !allowed.includes(key)),
          ),
        ),
      ];
      if (unknown.length > 0) {
        throw new Error(
          `This ${inferredOperation} request has member(s) ${inferredOperation} does not take: ${unknown
            .slice(0, 5)
            .map((key) => JSON.stringify(key))
            .join(
              ", ",
            )}${unknown.length > 5 ? ", …" : ""}. The AWS SDK would drop them without a word, so RapiDB sends nothing. ${inferredOperation} takes: ${allowed.join(", ")}.`,
        );
      }
      for (const input of inputs) {
        assertDynamoRequestShape(inferredOperation, input);
      }
      return inferredOperation;
    }

    throw new Error(
      `DynamoDB request type could not be determined. Send a bare AWS JSON request body, not an operation wrapper: TableName + Item for PutItem, Key + UpdateExpression for UpdateItem, RequestItems for BatchWriteItem or BatchGetItem, TransactItems for TransactWriteItems or TransactGetItems, TableName with KeyConditionExpression for Query, or TableName alone (or with FilterExpression) for Scan. ${DYNAMODB_KEY_REQUEST_RULE}`,
    );
  }

  private normalizeNativeInputValue(value: unknown): unknown {
    if (!isRecord(value)) return value;
    const result = { ...value };
    for (const key of [
      "Key",
      "Item",
      "ExpressionAttributeValues",
      "ExclusiveStartKey",
    ]) {
      if (isRecord(value[key]))
        result[key] = this.normalizeNativeAttributeMap(value[key]);
    }
    if (Array.isArray(value.Keys)) {
      result.Keys = value.Keys.map((key) =>
        isRecord(key) ? this.normalizeNativeAttributeMap(key) : key,
      );
    }
    for (const key of [
      "AttributeUpdates",
      "Expected",
      "KeyConditions",
      "QueryFilter",
      "ScanFilter",
    ]) {
      const conditions = value[key];
      if (!isRecord(conditions)) continue;
      result[key] = Object.fromEntries(
        Object.entries(conditions).map(([name, condition]) => {
          if (!isRecord(condition)) return [name, condition];
          return [
            name,
            {
              ...condition,
              ...(condition.Value !== undefined
                ? { Value: this.normalizeNativeAttribute(condition.Value) }
                : {}),
              ...(Array.isArray(condition.AttributeValueList)
                ? {
                    AttributeValueList: condition.AttributeValueList.map(
                      (entry) => this.normalizeNativeAttribute(entry),
                    ),
                  }
                : {}),
            },
          ];
        }),
      );
    }
    const normalizeActions = (actions: unknown) =>
      !isRecord(actions)
        ? actions
        : Object.fromEntries(
            Object.entries(actions).map(([action, input]) => [
              action,
              this.normalizeNativeInputValue(input),
            ]),
          );
    if (Array.isArray(value.TransactItems)) {
      result.TransactItems = value.TransactItems.map(normalizeActions);
    }
    if (isRecord(value.RequestItems)) {
      result.RequestItems = Object.fromEntries(
        Object.entries(value.RequestItems).map(([table, requests]) => [
          table,
          Array.isArray(requests)
            ? requests.map(normalizeActions)
            : this.normalizeNativeInputValue(requests),
        ]),
      );
    }
    return result;
  }

  private normalizeNativeAttributeMap(
    value: Record<string, unknown>,
  ): Record<string, unknown> {
    return Object.fromEntries(
      Object.entries(value).map(([name, entry]) => [
        name,
        this.normalizeNativeAttribute(entry),
      ]),
    );
  }

  private normalizeNativeAttribute(value: unknown): unknown {
    const normalized = isRecord(value)
      ? this.normalizeAttributeValueEnvelope(value)
      : null;
    if (normalized === null) {
      throw new Error(
        "DynamoDB native AttributeValue must contain exactly one supported type with a valid JSON value.",
      );
    }
    return normalized;
  }

  private decodeNativeBinary(value: unknown): Buffer {
    if (
      typeof value === "string" &&
      /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(
        value,
      )
    ) {
      const bytes = Buffer.from(value, "base64");
      if (bytes.toString("base64") === value) return bytes;
    }
    throw new Error(
      "DynamoDB native B/BS values must be canonical base64 strings.",
    );
  }

  private normalizeAttributeValueEnvelope(
    value: Record<string, unknown>,
  ): AttributeValue | null {
    const keys = Object.keys(value);
    if (keys.length !== 1) {
      return null;
    }

    const [key] = keys;
    switch (key) {
      case "B": {
        return { B: this.decodeNativeBinary(value.B) };
      }
      case "BS": {
        if (!Array.isArray(value.BS)) {
          throw new Error(
            "DynamoDB native BS values must be an array of base64 strings.",
          );
        }
        return {
          BS: value.BS.map((entry) => this.decodeNativeBinary(entry)),
        };
      }
      case "L": {
        if (!Array.isArray(value.L)) {
          return null;
        }
        return {
          L: value.L.map(
            (entry) => this.normalizeNativeAttribute(entry) as AttributeValue,
          ),
        };
      }
      case "M": {
        if (!isRecord(value.M)) {
          return null;
        }
        return {
          M: Object.fromEntries(
            Object.entries(value.M).map(([entryKey, entryValue]) => [
              entryKey,
              this.normalizeNativeAttribute(entryValue) as AttributeValue,
            ]),
          ),
        };
      }
      case "S":
      case "N":
        return typeof value[key] === "string"
          ? (value as unknown as AttributeValue)
          : null;
      case "BOOL":
      case "NULL":
        return typeof value[key] === "boolean"
          ? (value as unknown as AttributeValue)
          : null;
      case "SS":
      case "NS":
        return Array.isArray(value[key]) &&
          value[key].every((entry) => typeof entry === "string")
          ? (value as unknown as AttributeValue)
          : null;
      default:
        return null;
    }
  }

  private dynamoPageMetadata(
    output: Pick<
      QueryCommandOutput | ScanCommandOutput,
      "Count" | "ScannedCount" | "LastEvaluatedKey"
    >,
    input?: Record<string, unknown>,
  ): Record<string, unknown> {
    const lastEvaluatedKey = output.LastEvaluatedKey;
    const hasMoreResults =
      lastEvaluatedKey !== undefined &&
      Object.keys(lastEvaluatedKey).length > 0;
    return {
      // Count is a result only for a COUNT request; elsewhere it counts the
      // items of this page, so each request says which one it was.
      ...(input?.Select === "COUNT" ? { Select: "COUNT" } : {}),
      ...(output.Count !== undefined ? { Count: output.Count } : {}),
      ...(output.ScannedCount !== undefined
        ? { ScannedCount: output.ScannedCount }
        : {}),
      hasMoreResults,
      ...(hasMoreResults
        ? {
            LastEvaluatedKey:
              this.serializeNativePreviewValue(lastEvaluatedKey),
          }
        : {}),
    };
  }

  private toQueryDispatchResult(
    operation: DynamoDbNativeOperationName,
    output:
      | GetItemCommandOutput
      | QueryCommandOutput
      | ScanCommandOutput
      | PutItemCommandOutput
      | UpdateItemCommandOutput
      | DeleteItemCommandOutput
      | BatchGetItemCommandOutput
      | TransactGetItemsCommandOutput
      | Record<string, unknown>,
    input?: Record<string, unknown>,
  ): QueryDispatchResult {
    switch (operation) {
      case "GetItem": {
        const typedOutput = output as GetItemCommandOutput;
        return {
          rows: typedOutput.Item ? [this.unmarshallItem(typedOutput.Item)] : [],
        };
      }
      case "Query": {
        const typedOutput = output as QueryCommandOutput;
        return {
          rows: (typedOutput.Items ?? []).map(
            (item: Record<string, AttributeValue>) => this.unmarshallItem(item),
          ),
          responseMetadata: this.dynamoPageMetadata(typedOutput, input),
        };
      }
      case "Scan": {
        const typedOutput = output as ScanCommandOutput;
        return {
          rows: (typedOutput.Items ?? []).map(
            (item: Record<string, AttributeValue>) => this.unmarshallItem(item),
          ),
          responseMetadata: this.dynamoPageMetadata(typedOutput, input),
        };
      }
      case "BatchGetItem": {
        const typedOutput = output as BatchGetItemCommandOutput;
        const responses = isRecord(typedOutput.Responses)
          ? typedOutput.Responses
          : {};
        const tableNames = Object.keys(responses);
        return {
          rows: tableNames.flatMap((tableName) => {
            const items = Array.isArray(responses[tableName])
              ? (responses[tableName] as Array<Record<string, AttributeValue>>)
              : [];
            return items.map((item) => {
              const row = this.unmarshallItem(item);
              return tableNames.length > 1
                ? { __tableName: tableName, ...row }
                : row;
            });
          }),
          ...this.unprocessedBatchMetadata(
            "UnprocessedKeys",
            typedOutput.UnprocessedKeys,
          ),
        };
      }
      case "TransactGetItems": {
        const typedOutput = output as TransactGetItemsCommandOutput;
        const responses = Array.isArray(typedOutput.Responses)
          ? typedOutput.Responses
          : [];
        return {
          rows: responses.flatMap(
            (response: { Item?: Record<string, AttributeValue> }) =>
              response.Item ? [this.unmarshallItem(response.Item)] : [],
          ),
        };
      }
      case "PutItem":
      case "UpdateItem":
      case "DeleteItem": {
        const typedOutput = output as
          | PutItemCommandOutput
          | UpdateItemCommandOutput
          | DeleteItemCommandOutput;
        const attributes = typedOutput.Attributes;
        const returnedRows =
          attributes && Object.keys(attributes).length > 0
            ? [this.unmarshallItem(attributes)]
            : [];
        const askedOldItem = input?.ReturnValues === "ALL_OLD";
        // The count is of requests applied (an UpdateItem counts 1 even when
        // it changed nothing); writeEffect says what the reply shows.
        const affectedRows =
          operation !== "DeleteItem" || returnedRows.length > 0
            ? 1
            : askedOldItem
              ? 0
              : undefined;
        let writeEffect: QueryDispatchResult["writeEffect"] = "unknown";
        if (operation === "DeleteItem") {
          writeEffect =
            returnedRows.length > 0
              ? "changed"
              : askedOldItem
                ? "unchanged"
                : "unknown";
        } else if (askedOldItem && returnedRows.length === 0) {
          // No old item: a PutItem created one, and so did an UpdateItem
          // that sets or adds a value.
          writeEffect =
            operation === "PutItem" || dynamoUpdateCreatesItem(input ?? {})
              ? "changed"
              : "unknown";
        } else if (askedOldItem && operation === "PutItem") {
          // The old item against the one that replaced it.
          const before = canonicalDynamoItem(attributes);
          const after = canonicalDynamoItem(input?.Item);
          writeEffect =
            before === undefined || after === undefined
              ? "unknown"
              : before === after
                ? "unchanged"
                : "changed";
        }
        // An UpdateItem's old or new values alone do not show what changed.
        return {
          rows: returnedRows,
          ...(affectedRows !== undefined ? { affectedRows } : {}),
          writeEffect,
        };
      }
      case "BatchWriteItem": {
        const typedOutput = output as BatchWriteItemCommandOutput;
        const requestedCount = this.countBatchWriteRequests(
          input?.RequestItems,
        );
        const unprocessedCount = this.countBatchWriteRequests(
          typedOutput.UnprocessedItems,
        );
        const processedCount = Math.max(0, requestedCount - unprocessedCount);
        return {
          rows: [],
          affectedRows: processedCount,
          // A processed request does not say whether it changed an item (a
          // DeleteRequest may find none, a PutRequest an identical one).
          writeEffect: processedCount > 0 ? "unknown" : "unchanged",
          batchWrites: {
            requested: requestedCount,
            unprocessed: this.unprocessedWriteKeys(
              typedOutput.UnprocessedItems,
            ),
          },
          ...this.unprocessedBatchMetadata(
            "UnprocessedItems",
            typedOutput.UnprocessedItems,
          ),
        };
      }
      case "TransactWriteItems": {
        const writes = Array.isArray(input?.TransactItems)
          ? input.TransactItems.filter(
              (item) => !isRecord(item) || item.ConditionCheck === undefined,
            ).length
          : 0;
        return {
          rows: [],
          affectedRows: writes,
          // Its reply never says whether a write changed an item.
          writeEffect: writes > 0 ? "unknown" : "unchanged",
        };
      }
      default:
        return { rows: [] };
    }
  }

  private buildMutationPreviewDocuments(
    operation: "insert" | "update" | "delete",
    table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      originalValues?: Record<string, unknown>;
      originalTypes?: Record<string, MongoValueTypeHint>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
    keyNames?: readonly string[],
  ): Record<string, unknown>[] {
    if (operation === "insert") {
      return [
        this.buildPutItemInput(
          table,
          keyNames ?? Object.keys(data.values ?? {}),
          data.values ?? {},
        ) as unknown as Record<string, unknown>,
      ];
    }

    if (operation === "update") {
      const input = this.buildUpdateItemInput(
        table,
        Object.keys(data.primaryKeys ?? {}),
        {
          primaryKeys: data.primaryKeys ?? {},
          changes: data.changes ?? {},
          ...(data.originalValues
            ? { originalValues: data.originalValues }
            : {}),
          ...(data.originalTypes ? { originalTypes: data.originalTypes } : {}),
        },
      );
      return input ? [input as unknown as Record<string, unknown>] : [];
    }

    const criteriaList =
      data.primaryKeyValuesList && data.primaryKeyValuesList.length > 0
        ? data.primaryKeyValuesList
        : [data.primaryKeys ?? {}];
    return criteriaList.map(
      (criteria) =>
        this.buildDeleteItemInput(
          table,
          Object.keys(criteria),
          criteria,
        ) as unknown as Record<string, unknown>,
    );
  }

  private formatNativePreviewEnvelope(
    document: Record<string, unknown>,
  ): string {
    return JSON.stringify(this.serializeNativePreviewValue(document), null, 2);
  }

  private unprocessedBatchMetadata(
    field: "UnprocessedKeys" | "UnprocessedItems",
    unprocessed: unknown,
  ): Pick<QueryDispatchResult, "responseMetadata"> {
    const count =
      field === "UnprocessedKeys"
        ? this.countBatchGetKeys(unprocessed)
        : this.countBatchWriteRequests(unprocessed);
    if (count === 0) {
      return {};
    }
    const subject = field === "UnprocessedKeys" ? "key" : "write request";
    return {
      responseMetadata: {
        warning: `DynamoDB did not process ${count} ${subject}${count === 1 ? "" : "s"}. Resend ${field} as RequestItems to complete the batch.`,
        [field]: this.serializeNativePreviewValue(unprocessed),
      },
    };
  }

  // Each unprocessed request as its table, kind and key: a PutRequest names
  // the item's key attributes only, which DynamoDB does not say, so its
  // whole item is given there.
  private unprocessedWriteKeys(unprocessed: unknown): unknown[] {
    if (!isRecord(unprocessed)) return [];
    return Object.entries(unprocessed).flatMap(([table, requests]) =>
      Array.isArray(requests)
        ? requests.map((request) => {
            const kind = isRecord(request)
              ? isRecord(request.DeleteRequest)
                ? "DeleteRequest"
                : "PutRequest"
              : "PutRequest";
            const body = isRecord(request) ? request[kind] : undefined;
            const key = isRecord(body)
              ? kind === "DeleteRequest"
                ? body.Key
                : body.Item
              : undefined;
            return {
              table,
              request: kind,
              [kind === "DeleteRequest" ? "key" : "item"]:
                this.serializeNativePreviewValue(key),
            };
          })
        : [],
    );
  }

  private countBatchGetKeys(requestItems: unknown): number {
    if (!isRecord(requestItems)) {
      return 0;
    }

    return Object.values(requestItems).reduce<number>(
      (total, value) =>
        total +
        (isRecord(value) && Array.isArray(value.Keys) ? value.Keys.length : 0),
      0,
    );
  }

  private countBatchWriteRequests(requestItems: unknown): number {
    if (!isRecord(requestItems)) {
      return 0;
    }

    return Object.values(requestItems).reduce<number>(
      (total, value) => total + (Array.isArray(value) ? value.length : 0),
      0,
    );
  }

  private serializeNativePreviewValue(value: unknown): unknown {
    if (value === null || value === undefined) {
      return value;
    }
    if (this.isBinaryValue(value)) {
      const buffer = this.toBinaryBuffer(value);
      return buffer ? buffer.toString("base64") : value;
    }
    if (Array.isArray(value)) {
      return value.map((entry) => this.serializeNativePreviewValue(entry));
    }
    if (value instanceof Set) {
      return [...value].map((entry) => this.serializeNativePreviewValue(entry));
    }
    if (this.isPlainObject(value)) {
      return Object.fromEntries(
        Object.entries(value).map(([key, entry]) => [
          key,
          this.serializeNativePreviewValue(entry),
        ]),
      );
    }
    return value;
  }

  private async readRowsForDescription(
    table: string,
    limit: number,
    context: DynamoReadContext = {},
  ): Promise<Record<string, unknown>[]> {
    const result = await this.materializeReadPlanRows(
      {
        kind: "scan",
        table,
        schema: {
          keys: [],
          keyRoles: new Map(),
          attrTypes: new Map(),
          secondaryIndexes: [],
        },
        baseInput: { TableName: table },
        requestSignature: stableStringify({ kind: "scan", table }),
      },
      limit,
      context,
    );
    return result.rows;
  }

  private mapRowToQueryRow(
    row: Record<string, unknown>,
    columns: string[],
  ): Record<string, unknown> {
    const mapped: Record<string, unknown> = {};
    columns.forEach((columnName, index) => {
      mapped[`__col_${index}`] = this.formatDynamoCellValue(
        ownField(row, columnName),
      );
    });
    return mapped;
  }

  private mapRowToQueryExportRow(
    row: Record<string, unknown>,
    columns: string[],
  ): Record<string, unknown> {
    const mapped: Record<string, unknown> = {};
    columns.forEach((columnName, index) => {
      if (Object.hasOwn(row, columnName)) {
        mapped[`__col_${index}`] = this.toDynamoExportValue(row[columnName]);
      }
    });
    return mapped;
  }

  private isConditionalCheckFailure(error: unknown): boolean {
    if (typeof error !== "object" || error === null || !("name" in error)) {
      return false;
    }
    const name = (error as { name?: unknown }).name;
    if (name === "ConditionalCheckFailedException") return true;
    if (!this.isTransactionCanceled(error)) return false;
    const reasons = (error as { CancellationReasons?: { Code?: string }[] })
      .CancellationReasons;
    return (
      Array.isArray(reasons) &&
      reasons.some((reason) => reason?.Code === "ConditionalCheckFailed") &&
      reasons.every(
        (reason) =>
          reason?.Code === "None" || reason?.Code === "ConditionalCheckFailed",
      )
    );
  }

  private isValidationException(error: unknown): boolean {
    return (
      typeof error === "object" &&
      error !== null &&
      "name" in error &&
      error.name === "ValidationException"
    );
  }

  private isWriteThrottled(error: unknown): boolean {
    return (
      isRecord(error) &&
      typeof error.name === "string" &&
      DYNAMODB_THROTTLED_WRITE_ERRORS.has(error.name)
    );
  }

  private isTransactionCanceled(error: unknown): boolean {
    return (
      typeof error === "object" &&
      error !== null &&
      "name" in error &&
      error.name === "TransactionCanceledException"
    );
  }

  private resolveReadTablePageColumns(
    rows: readonly Record<string, unknown>[],
    schema: DynamoTableSchema,
    describedColumns: readonly ColumnTypeMeta[],
  ): ColumnTypeMeta[] {
    const sourceColumns =
      rows.length > 0
        ? this.buildDynamoColumns(rows, schema).filter((column) =>
            rows.some((row) => ownField(row, column.name) !== undefined),
          )
        : describedColumns;
    return this.mergeDescribedColumns(sourceColumns, describedColumns, schema);
  }

  private mergeDescribedColumns(
    sourceColumns: readonly ColumnTypeMeta[],
    describedColumns: readonly ColumnTypeMeta[],
    schema: DynamoTableSchema,
  ): ColumnTypeMeta[] {
    const columnsByName = new Map(
      describedColumns.map((column) => [column.name, column]),
    );
    for (const column of sourceColumns) {
      if (!columnsByName.has(column.name) || column.nativeType !== "null") {
        columnsByName.set(column.name, column);
      }
    }
    const keyOrder = new Map(schema.keys.map((key, index) => [key, index]));
    return [...columnsByName.values()]
      .sort((left, right) => {
        const leftKey = keyOrder.get(left.name);
        const rightKey = keyOrder.get(right.name);
        if (leftKey !== undefined || rightKey !== undefined) {
          return (
            (leftKey ?? Number.MAX_SAFE_INTEGER) -
            (rightKey ?? Number.MAX_SAFE_INTEGER)
          );
        }
        return left.name.localeCompare(right.name);
      })
      .map((column) => ({
        ...column,
        isPrimaryKey: schema.keys.includes(column.name),
        primaryKeyOrdinal: schema.keys.includes(column.name)
          ? schema.keys.indexOf(column.name) + 1
          : undefined,
        primaryKeyRole: schema.keyRoles.get(column.name),
      }));
  }

  private splitFilterList(value: string): string[] {
    return splitInFilterValues(value).map((entry) => {
      if (/^"(?:[^"\\]|\\.)*"$/s.test(entry)) {
        try {
          return JSON.parse(entry) as string;
        } catch {
          return entry;
        }
      }
      return /^'(?:[^'\\]|\\.)*'$/s.test(entry)
        ? entry.slice(1, -1).replace(/\\(['\\])/g, "$1")
        : entry;
    });
  }

  private validateNumericTableFilters(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): void {
    const numericColumns = new Set(
      columns
        .filter(
          (column) =>
            column.category === "integer" ||
            column.category === "float" ||
            column.category === "decimal",
        )
        .map((column) => column.name),
    );

    for (const filter of filters) {
      if (
        !numericColumns.has(filter.column) ||
        filter.operator === "is_null" ||
        filter.operator === "is_not_null" ||
        filter.operator === "like" ||
        filter.operator === "ilike"
      ) {
        continue;
      }

      const values =
        filter.operator === "between"
          ? [...filter.value]
          : filter.operator === "in"
            ? this.splitFilterList(filter.value)
            : "value" in filter
              ? [filter.value]
              : [];
      const invalidValue = values.find(
        (value) => !DYNAMODB_NUMBER_RE.test(value.trim()),
      );
      if (invalidValue !== undefined) {
        throw markRequestRefusal(
          new Error(
            `${DYNAMODB_TABLE_FILTER_ERROR_PREFIX} column ${JSON.stringify(filter.column)} requires a numeric value; received ${JSON.stringify(invalidValue.trim())}.`,
          ),
        );
      }
      // DynamoDB rejects BETWEEN with the bounds reversed, in its own words.
      if (filter.operator === "between") {
        assertFilterBetweenOrder({ name: filter.column, category: "decimal" }, [
          values[0].trim(),
          values[1].trim(),
        ]);
      }
    }
  }

  private validateNativeExpressionLimits(plan: DynamoReadPlan): void {
    if (plan.kind === "getItem") return;
    const input = plan.baseInput as {
      KeyConditionExpression?: string;
      FilterExpression?: string;
    };
    for (const expression of [
      input.KeyConditionExpression,
      input.FilterExpression,
    ]) {
      const bytes = expression ? Buffer.byteLength(expression) : 0;
      if (bytes > DYNAMODB_MAX_EXPRESSION_BYTES) {
        throw markRequestRefusal(
          new Error(
            `${DYNAMODB_TABLE_FILTER_ERROR_PREFIX} the filters make a DynamoDB expression of ${bytes} bytes; DynamoDB accepts at most ${DYNAMODB_MAX_EXPRESSION_BYTES}. Use fewer in values or fewer filters.`,
          ),
        );
      }
    }
  }

  private validateBooleanTableFilters(
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): void {
    const booleanColumns = new Set(
      columns
        .filter(
          (column) =>
            column.category === "boolean" ||
            column.valueSemantics === "boolean" ||
            column.nativeType.toLowerCase() === "boolean",
        )
        .map((column) => column.name),
    );

    for (const filter of filters) {
      if (
        !booleanColumns.has(filter.column) ||
        filter.operator === "is_null" ||
        filter.operator === "is_not_null"
      ) {
        continue;
      }
      if (!("value" in filter)) {
        continue;
      }

      const values =
        filter.operator === "between"
          ? [...filter.value]
          : filter.operator === "in"
            ? this.splitFilterList(filter.value)
            : [filter.value];
      const invalidValue = values.find(
        (value) => !/^(?:true|false|1|0)$/i.test(value.trim()),
      );
      if (invalidValue !== undefined) {
        throw markRequestRefusal(
          new Error(
            `${DYNAMODB_TABLE_FILTER_ERROR_PREFIX} column ${JSON.stringify(filter.column)} requires true, false, 1, or 0; received ${JSON.stringify(invalidValue.trim())}.`,
          ),
        );
      }
    }
  }

  private coerceFilterValueForColumn(
    column: ColumnTypeMeta | undefined,
    rawValue: string | [string, string] | undefined,
  ): unknown {
    if (rawValue === undefined) {
      return undefined;
    }
    if (Array.isArray(rawValue)) {
      return rawValue.map((entry) => this.coerceFilterParameter(column, entry));
    }
    return this.coerceFilterParameter(column, rawValue);
  }

  private coerceFilterParameter(
    column: ColumnTypeMeta | undefined,
    rawValue: string,
  ): unknown {
    const trimmed = rawValue.trim();
    if (column?.nativeType.toLowerCase() === "binary") {
      const decoded = decodeDynamoCellInput(trimmed, true);
      if (this.isBinaryValue(decoded)) {
        return this.toBinaryBuffer(decoded);
      }
      return this.parseBinaryInput(String(decoded)) ?? decoded;
    }
    const value = rawValue;
    const decoded = decodeDynamoCellInput(rawValue);
    if (decoded !== value) {
      return decoded;
    }
    if (!column) {
      return value;
    }
    if (
      column.category === "integer" ||
      column.category === "float" ||
      column.category === "decimal"
    ) {
      return DYNAMODB_NUMBER_RE.test(trimmed)
        ? NumberValueImpl.from(trimmed)
        : value;
    }
    if (column.category === "boolean" || column.valueSemantics === "boolean") {
      if (/^(true|1)$/i.test(trimmed)) {
        return true;
      }
      if (/^(false|0)$/i.test(trimmed)) {
        return false;
      }
    }
    if (column.category === "json" || column.category === "array") {
      try {
        return JSON.parse(value) as unknown;
      } catch {
        return value;
      }
    }
    return value;
  }

  private buildDynamoColumns(
    rows: readonly Record<string, unknown>[],
    schema: DynamoTableSchema,
  ): ColumnTypeMeta[] {
    const columnNames = new Set<string>(schema.attrTypes.keys());
    for (const row of rows) {
      for (const key of Object.keys(row)) {
        columnNames.add(key);
      }
    }

    const keyOrder = new Map(
      schema.keys.map((key, index) => [key, index] as const),
    );

    return [...columnNames]
      .sort((left, right) => {
        const leftKeyOrder = keyOrder.get(left);
        const rightKeyOrder = keyOrder.get(right);
        if (leftKeyOrder !== undefined || rightKeyOrder !== undefined) {
          if (leftKeyOrder === undefined) {
            return 1;
          }
          if (rightKeyOrder === undefined) {
            return -1;
          }
          return leftKeyOrder - rightKeyOrder;
        }
        return left.localeCompare(right);
      })
      .map((name) => {
        const samples = rows.map((row) =>
          Object.hasOwn(row, name) ? row[name] : undefined,
        );
        const descriptor = this.resolveDynamoColumnDescriptor(
          samples,
          schema.attrTypes.get(name),
        );
        const isPrimaryKey = schema.keys.includes(name);
        const primaryKeyRole = schema.keyRoles.get(name);
        const nullable = !isPrimaryKey;
        const filterable = descriptor.category !== "spatial";
        let filterOperators = resolveFilterOperators(descriptor.category, {
          filterable,
          nullable,
        });
        const nativeType = descriptor.nativeType.toLowerCase();
        if (nativeType === "map") {
          filterOperators = filterOperators.filter(
            (operator) => operator === "is_null" || operator === "is_not_null",
          );
        } else if (nativeType === "list" || nativeType.endsWith(" set")) {
          filterOperators = filterOperators.filter(
            (operator) =>
              operator === "like" ||
              operator === "is_null" ||
              operator === "is_not_null",
          );
          if (
            nativeType === "string set" ||
            (nativeType === "list" && this.hasStringContainsMember(samples))
          ) {
            filterOperators.push("ilike");
          }
        }
        const keyOperators: FilterOperator[] =
          primaryKeyRole === "partition"
            ? ["eq"]
            : primaryKeyRole === "sort"
              ? ["eq", "gt", "gte", "lt", "lte", "between"]
              : [];
        for (const operator of keyOperators) {
          if (!filterOperators.includes(operator)) {
            filterOperators.push(operator);
          }
        }
        return {
          name,
          type: descriptor.nativeType,
          nativeType: descriptor.nativeType,
          category: descriptor.category,
          nullable,
          defaultValue: undefined,
          isPrimaryKey,
          primaryKeyOrdinal: isPrimaryKey
            ? schema.keys.indexOf(name) + 1
            : undefined,
          primaryKeyRole,
          isForeignKey: false,
          filterable,
          filterOperators,
          valueSemantics: descriptor.valueSemantics,
        } satisfies ColumnTypeMeta;
      });
  }

  private resolveDynamoColumnDescriptor(
    samples: readonly unknown[],
    attrType?: string,
  ): {
    nativeType: string;
    category: TypeCategory;
    valueSemantics: ValueSemantics;
  } {
    const schemaDescriptor = attrType
      ? this.dynamoAttrTypeToDescriptor(attrType)
      : null;
    const sampleDescriptor = this.describeSampleValues(samples);

    if (schemaDescriptor) {
      return {
        nativeType: schemaDescriptor.nativeType,
        category: sampleDescriptor?.category ?? schemaDescriptor.category,
        valueSemantics:
          sampleDescriptor?.valueSemantics ?? schemaDescriptor.valueSemantics,
      };
    }

    return (
      sampleDescriptor ?? {
        nativeType: "other",
        category: "other",
        valueSemantics: "plain",
      }
    );
  }

  private dynamoAttrTypeToDescriptor(attributeType: string): {
    nativeType: string;
    category: TypeCategory;
    valueSemantics: ValueSemantics;
  } {
    switch (attributeType) {
      case "S":
        return {
          nativeType: "string",
          category: "text",
          valueSemantics: "plain",
        };
      case "N":
        return {
          nativeType: "number",
          category: "decimal",
          valueSemantics: "plain",
        };
      case "B":
        return {
          nativeType: "binary",
          category: "binary",
          valueSemantics: "plain",
        };
      default:
        return {
          nativeType: "string",
          category: "text",
          valueSemantics: "plain",
        };
    }
  }

  private describeSampleValues(samples: readonly unknown[]): {
    nativeType: string;
    category: TypeCategory;
    valueSemantics: ValueSemantics;
  } | null {
    let nullDescriptor: {
      nativeType: string;
      category: TypeCategory;
      valueSemantics: ValueSemantics;
    } | null = null;

    for (const sample of samples) {
      if (sample === undefined) {
        continue;
      }
      const descriptor = this.describeDynamoValue(sample);
      if (descriptor.nativeType !== "null") {
        return descriptor;
      }
      nullDescriptor = descriptor;
    }

    return nullDescriptor;
  }

  private describeDynamoValue(value: unknown): {
    nativeType: string;
    category: TypeCategory;
    valueSemantics: ValueSemantics;
  } {
    if (value === null || value === undefined) {
      return {
        nativeType: "null",
        category: "other",
        valueSemantics: "plain",
      };
    }
    if (typeof value === "string") {
      return {
        nativeType: "string",
        category: "text",
        valueSemantics: "plain",
      };
    }
    if (value instanceof NumberValueImpl) {
      return {
        nativeType: "number",
        category: /^-?\d+$/.test(value.value) ? "integer" : "decimal",
        valueSemantics: "plain",
      };
    }
    if (typeof value === "number") {
      return {
        nativeType: "number",
        category: Number.isInteger(value) ? "integer" : "float",
        valueSemantics: "plain",
      };
    }
    if (typeof value === "bigint") {
      return {
        nativeType: "number",
        category: "integer",
        valueSemantics: "plain",
      };
    }
    if (typeof value === "boolean") {
      return {
        nativeType: "boolean",
        category: "boolean",
        valueSemantics: "boolean",
      };
    }
    if (this.isBinaryValue(value)) {
      return {
        nativeType: "binary",
        category: "binary",
        valueSemantics: "plain",
      };
    }
    if (value instanceof Set) {
      return {
        nativeType: this.describeSetType(value),
        category: "array",
        valueSemantics: "plain",
      };
    }
    if (Array.isArray(value)) {
      return {
        nativeType: "list",
        category: "array",
        valueSemantics: "plain",
      };
    }
    return {
      nativeType: "map",
      category: "json",
      valueSemantics: "plain",
    };
  }

  private describeSetType(value: Set<unknown>): string {
    const entries = [...value];
    if (entries.length === 0) {
      return "string set";
    }
    if (entries.every((entry) => typeof entry === "string")) {
      return "string set";
    }
    if (
      entries.every(
        (entry) =>
          typeof entry === "number" ||
          typeof entry === "bigint" ||
          entry instanceof NumberValueImpl,
      )
    ) {
      return "number set";
    }
    if (entries.every((entry) => this.isBinaryValue(entry))) {
      return "binary set";
    }
    return "string set";
  }

  private hasStringContainsMember(samples: readonly unknown[]): boolean {
    return samples.some((value) => {
      const members =
        value instanceof Set ? [...value] : Array.isArray(value) ? value : [];
      return members.some((member) => typeof member === "string");
    });
  }

  private readonly tableRowCategories = new WeakMap<
    Record<string, unknown>,
    Map<string, TypeCategory>
  >();
  private readonly tableRawRows = new WeakMap<
    Record<string, unknown>,
    Record<string, unknown>
  >();
  private readonly rowValueCategory = (
    row: Record<string, unknown>,
    column: string,
  ): TypeCategory | undefined => this.tableRowCategories.get(row)?.get(column);

  private dynamoScalarKind(
    value: unknown,
  ): "S" | "N" | "B" | "BOOL" | undefined {
    if (typeof value === "string") return "S";
    if (typeof value === "boolean") return "BOOL";
    if (
      value instanceof NumberValueImpl ||
      typeof value === "number" ||
      typeof value === "bigint"
    ) {
      return "N";
    }
    return this.isBinaryValue(value) ? "B" : undefined;
  }

  private matchDynamoScalarEquality(
    actual: unknown,
    expected: readonly unknown[],
  ): boolean | undefined {
    const actualKind = actual === null ? "NULL" : this.dynamoScalarKind(actual);
    if (
      !actualKind ||
      expected.some((value) => this.dynamoScalarKind(value) === undefined)
    ) {
      return undefined;
    }
    return expected.some(
      (value) =>
        this.dynamoScalarKind(value) === actualKind &&
        (actualKind === "N"
          ? canonicalDynamoNumber(actual) === canonicalDynamoNumber(value)
          : actualKind === "B"
            ? (this.toBinaryBuffer(actual)?.equals(
                this.toBinaryBuffer(value) ?? Buffer.alloc(0),
              ) ?? false)
            : actual === value),
    );
  }

  private matchDynamoRange(
    actual: unknown,
    operator: FilterOperator,
    bounds: readonly unknown[],
  ): boolean {
    const actualKind = this.dynamoScalarKind(actual);
    if (actualKind !== "S" && actualKind !== "N" && actualKind !== "B") {
      return false;
    }
    if (bounds.some((bound) => this.dynamoScalarKind(bound) !== actualKind)) {
      return false;
    }
    const numberText = (value: unknown) =>
      value instanceof NumberValueImpl ? value.value : String(value);
    const bytes = (value: unknown) =>
      typeof value === "string"
        ? Buffer.from(value, "utf8")
        : (this.toBinaryBuffer(value) ?? Buffer.alloc(0));
    const compare = (bound: unknown): number | null =>
      actualKind === "N"
        ? compareNumericTokens(numberText(actual), numberText(bound))
        : Buffer.compare(bytes(actual), bytes(bound));
    const lower = compare(bounds[0]);
    if (lower === null) return false;
    switch (operator) {
      case "between": {
        const upper = compare(bounds[1]);
        return upper !== null && lower >= 0 && upper <= 0;
      }
      case "gt":
        return lower > 0;
      case "gte":
        return lower >= 0;
      case "lt":
        return lower < 0;
      case "lte":
        return lower <= 0;
      default:
        return false;
    }
  }

  private applyDynamoFilters(
    rows: readonly Record<string, unknown>[],
    filters: readonly FilterExpression[],
    columns: readonly ColumnTypeMeta[],
  ): Record<string, unknown>[] {
    if (filters.length === 0) return [...rows];
    const columnsByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    return rows.filter((row) => {
      const logicalRow = Object.fromEntries(
        Object.entries(row).map(([name, value]) => [
          name,
          this.rowValueCategory(row, name) === "text" &&
          typeof value === "string"
            ? decodeDynamoCellInput(value)
            : value,
        ]),
      );
      const categories = this.tableRowCategories.get(row);
      if (categories) this.tableRowCategories.set(logicalRow, categories);
      return filters.every((filter) => {
        if (!("value" in filter)) {
          return applyFilters([logicalRow], [filter], columns).length > 0;
        }
        const column = columnsByName.get(filter.column);
        const actualCategory = this.rowValueCategory(row, filter.column);
        const contains =
          filter.operator === "like" || filter.operator === "ilike";
        const values = Array.isArray(filter.value)
          ? filter.value
          : filter.operator === "in"
            ? this.splitFilterList(filter.value)
            : [filter.value];
        if (
          (column?.category === "binary" ||
            column?.nativeType.toLowerCase() === "binary") &&
          (filter.operator === "eq" ||
            filter.operator === "neq" ||
            filter.operator === "in")
        ) {
          const rawValue = ownField(
            this.tableRawRows.get(row) ?? {},
            filter.column,
          );
          if (this.isBinaryValue(rawValue)) {
            const actual = this.toBinaryBuffer(rawValue);
            if (actual !== null) {
              const expected = values.map((value) => {
                const decoded = decodeDynamoCellInput(value, true);
                return this.isBinaryValue(decoded)
                  ? this.toBinaryBuffer(decoded)
                  : this.parseBinaryInput(value);
              });
              if (filter.operator === "eq") {
                return expected[0] !== null && actual.equals(expected[0]);
              }
              if (filter.operator === "neq") {
                return expected[0] !== null && !actual.equals(expected[0]);
              }
              return expected.some(
                (candidate) => candidate !== null && actual.equals(candidate),
              );
            }
          }
        }
        if (contains) {
          const rawValue = ownField(
            this.tableRawRows.get(row) ?? {},
            filter.column,
          );
          const needle = String(decodeDynamoCellInput(values[0]));
          if (rawValue instanceof Set || Array.isArray(rawValue)) {
            const parsedNeedle = parseDynamoContainsNeedle(
              needle,
              column?.nativeType.toLowerCase(),
            );
            const typedNeedle = parsedNeedle;
            return [...rawValue].some((member) => {
              if (typeof member === "string") {
                return (
                  typedNeedle.kind === "string" &&
                  (filter.operator === "ilike"
                    ? member.toLowerCase() === typedNeedle.value.toLowerCase()
                    : member === typedNeedle.value)
                );
              }
              if (typeof member === "boolean") {
                return (
                  typedNeedle.kind === "boolean" && member === typedNeedle.value
                );
              }
              if (filter.operator !== "like" || typedNeedle.kind !== "number") {
                if (
                  filter.operator === "like" &&
                  typedNeedle.kind === "binary" &&
                  this.isBinaryValue(member)
                ) {
                  const actual = this.toBinaryBuffer(member);
                  const expected = this.parseBinaryInput(typedNeedle.value);
                  return (
                    actual !== null &&
                    expected !== null &&
                    actual.equals(expected)
                  );
                }
                return false;
              }
              const actualNumber = canonicalDynamoNumber(member);
              const expectedNumber = canonicalDynamoNumber(typedNeedle.value);
              return actualNumber !== null && actualNumber === expectedNumber;
            });
          }
          const text =
            typeof rawValue === "string"
              ? rawValue
              : actualCategory === "text"
                ? ownField(logicalRow, filter.column)
                : undefined;
          if (typeof text !== "string") return false;
          return filter.operator === "ilike"
            ? text.toLowerCase().includes(needle.toLowerCase())
            : text.includes(needle);
        }
        if (
          (filter.operator === "eq" ||
            filter.operator === "neq" ||
            filter.operator === "in") &&
          values.every(
            (value) => !DYNAMODB_EMPTY_BINARY_TEXT_PATTERN.test(value),
          )
        ) {
          const rawRow = this.tableRawRows.get(row);
          const typed = this.matchDynamoScalarEquality(
            rawRow && Object.hasOwn(rawRow, filter.column)
              ? ownField(rawRow, filter.column)
              : undefined,
            values.map((value) => this.coerceFilterParameter(column, value)),
          );
          if (typed !== undefined) {
            return filter.operator === "neq" ? !typed : typed;
          }
        }
        const matches = (value: string): boolean => {
          if (!DYNAMODB_EMPTY_BINARY_TEXT_PATTERN.test(value)) return true;
          const expectsBinary =
            !contains &&
            value === DYNAMODB_EMPTY_BINARY_CELL_MARKER &&
            column?.nativeType.toLowerCase() === "binary";
          return actualCategory === (expectsBinary ? "binary" : "text");
        };
        const eligible = values.filter(matches);
        if (eligible.length !== values.length && filter.operator !== "in") {
          return (
            filter.operator === "neq" &&
            ownField(logicalRow, filter.column) != null
          );
        }
        if (filter.operator === "in" && eligible.length === 0) return false;
        const logicalFilter = {
          ...filter,
          value: Array.isArray(filter.value)
            ? values.map((value) => decodeDynamoCellInput(value))
            : (filter.operator === "in" ? eligible : values)
                .map((value) => decodeDynamoCellInput(value))
                .join(","),
        } as FilterExpression;
        const isRange = ["gt", "gte", "lt", "lte", "between"].includes(
          filter.operator,
        );
        const rangeRawRow = isRange ? this.tableRawRows.get(row) : undefined;
        if (rangeRawRow) {
          return this.matchDynamoRange(
            ownField(rangeRawRow, filter.column),
            filter.operator,
            values.map((value) => this.coerceFilterParameter(column, value)),
          );
        }
        return (
          applyFilters(
            [logicalRow],
            [logicalFilter],
            columns,
            this.rowValueCategory,
            () => eligible.map((value) => String(decodeDynamoCellInput(value))),
          ).length > 0
        );
      });
    });
  }

  private formatDynamoRowForDisplay(
    row: Record<string, unknown>,
  ): Record<string, unknown> {
    const formatted = Object.fromEntries(
      Object.entries(row).map(([name, value]) => [
        name,
        this.formatDynamoCellValue(value),
      ]),
    );
    this.tableRawRows.set(formatted, row);
    this.tableRowCategories.set(
      formatted,
      new Map(
        Object.entries(row).map(([name, value]) => [
          name,
          this.describeDynamoValue(value).category,
        ]),
      ),
    );
    return formatted;
  }

  private getTableRowValueTypes(
    row: Record<string, unknown>,
  ): Record<string, MongoValueTypeHint> {
    const rawRow = this.tableRawRows.get(row) ?? row;
    return Object.fromEntries(
      Object.entries(rawRow).map(([name, value]) => {
        const { category, nativeType } = this.describeDynamoValue(value);
        return [name, { category, nativeType }];
      }),
    );
  }

  private formatDynamoCellValue(value: unknown): unknown {
    if (typeof value === "string") {
      return DYNAMODB_EMPTY_BINARY_TEXT_PATTERN.test(value) ||
        DYNAMODB_NATIVE_CELL_TEXT_PATTERN.test(value)
        ? `\\${value}`
        : value;
    }
    if (this.isBinaryValue(value)) {
      const bytes = this.toBinaryBuffer(value);
      if (bytes?.length === 0) {
        return DYNAMODB_EMPTY_BINARY_CELL_MARKER;
      }
    }
    return this.formatGenericDisplayValue(value);
  }

  private formatGenericDisplayValue(value: unknown): unknown {
    if (value === null || value === undefined) {
      return null;
    }
    if (this.isBinaryValue(value)) {
      return this.formatBinaryForDisplay(value);
    }
    if (value instanceof Set) {
      return this.formatSetForDisplay(value);
    }
    if (Array.isArray(value) || this.isPlainObject(value)) {
      return this.formatStructuredDynamoValue(value);
    }
    const normalized = this.normalizeValueForDisplay(value);
    return typeof normalized === "string" ||
      typeof normalized === "number" ||
      typeof normalized === "boolean" ||
      normalized === null
      ? normalized
      : JSON.stringify(normalized);
  }

  private normalizeValueForDisplay(value: unknown): unknown {
    if (value === null || value === undefined) {
      return null;
    }
    if (
      typeof value === "string" ||
      typeof value === "number" ||
      typeof value === "boolean"
    ) {
      return value;
    }
    if (value instanceof NumberValueImpl) {
      return value.value;
    }
    if (typeof value === "bigint") {
      return value.toString();
    }
    if (value instanceof Date) {
      return value.toISOString();
    }
    if (this.isBinaryValue(value)) {
      return this.formatBinaryForDisplay(value);
    }
    if (value instanceof Set) {
      return this.formatSetForDisplay(value);
    }
    if (Array.isArray(value)) {
      return value.map((entry) => this.normalizeValueForDisplay(entry));
    }
    if (this.isPlainObject(value)) {
      return Object.fromEntries(
        Object.entries(value).map(([key, entry]) => [
          key,
          this.normalizeValueForDisplay(entry),
        ]),
      );
    }
    return String(value);
  }

  private formatSetForDisplay(value: unknown): string {
    if (typeof value === "string") {
      return value;
    }
    if (value instanceof Set) {
      return `<<${[...value]
        .map((entry) => this.formatSetEntryForDisplay(entry))
        .join(", ")}>>`;
    }
    if (Array.isArray(value)) {
      return `<<${value.map((entry) => this.formatSetEntryForDisplay(entry)).join(", ")}>>`;
    }
    return String(value);
  }

  private formatSetEntryForDisplay(value: unknown): string {
    if (value instanceof NumberValueImpl) {
      return value.value;
    }
    if (typeof value === "string") {
      return `'${value.replace(/'/g, "''")}'`;
    }
    if (typeof value === "number" || typeof value === "bigint") {
      return String(value);
    }
    if (typeof value === "boolean") {
      return value ? "true" : "false";
    }
    if (value === null) {
      return "NULL";
    }
    if (this.isBinaryValue(value)) {
      return this.formatBinaryForDisplay(value);
    }
    return JSON.stringify(this.normalizeValueForDisplay(value));
  }

  private formatBinaryForDisplay(value: unknown): string {
    const bytes = this.toBinaryBuffer(value);
    return bytes ? `0x${bytes.toString("hex")}` : String(value);
  }

  private parseBinaryInput(value: string): Buffer | null {
    const normalized = value.trim();
    const hex = this.extractBinaryHex(normalized);
    if (hex !== null) {
      return Buffer.from(hex, "hex");
    }
    if (/^(?:0x|\\x)/i.test(normalized)) return null;
    if (
      normalized.length > 0 &&
      normalized.length % 4 === 0 &&
      /^[A-Za-z0-9+/]+={0,2}$/.test(normalized)
    ) {
      try {
        return Buffer.from(normalized, "base64");
      } catch {
        return null;
      }
    }
    return null;
  }

  private parseJsonValue(value: string): unknown {
    try {
      return JSON.parse(value) as unknown;
    } catch {
      return null;
    }
  }

  private parseExactJsonValue(value: string): unknown {
    const parsed = parseJsonPreservingRawNumbers(value);
    return this.replaceRawNumberTokens(parsed);
  }

  private replaceRawNumberTokens(value: unknown): unknown {
    if (isRawNumberToken(value)) {
      return NumberValueImpl.from(value.raw);
    }
    if (Array.isArray(value))
      return value.map((entry) => this.replaceRawNumberTokens(entry));
    if (this.isPlainObject(value)) {
      return Object.fromEntries(
        Object.entries(value).map(([key, entry]) => [
          key,
          this.replaceRawNumberTokens(entry),
        ]),
      );
    }
    return value;
  }

  private parseNativeCellAttributeValue(text: string): unknown {
    let parsed: unknown;
    try {
      parsed = JSON.parse(text) as unknown;
    } catch {
      throw new Error(
        "DynamoDB native cell value must contain a valid AttributeValue JSON envelope.",
      );
    }

    if (!isRecord(parsed) || Object.keys(parsed).length !== 1) {
      throw new Error(
        "DynamoDB native cell value must contain one AttributeValue type tag.",
      );
    }

    const [type] = Object.keys(parsed);
    const value = parsed[type];
    switch (type) {
      case "S":
        if (typeof value !== "string") break;
        return value;
      case "N":
        if (typeof value !== "string" || !DYNAMODB_NUMBER_RE.test(value)) break;
        return NumberValueImpl.from(value);
      case "B":
        if (typeof value !== "string") break;
        {
          const binary = this.parseCanonicalBase64(value);
          if (!binary) break;
          return binary;
        }
      case "BOOL":
        if (typeof value !== "boolean") break;
        return value;
      case "NULL":
        if (value !== true) break;
        return null;
      case "SS":
        if (
          !Array.isArray(value) ||
          !value.every((entry) => typeof entry === "string")
        )
          break;
        return new Set(value);
      case "NS":
        return new Set(
          parseDynamoDbNumberSetEntries(value).map((entry) =>
            NumberValueImpl.from(entry),
          ),
        );
      case "BS":
        return new Set(
          parseDynamoDbBinarySetEntries(value, "envelope").map((entry) =>
            Buffer.from(entry, "base64"),
          ),
        );
      case "L":
        if (!Array.isArray(value)) break;
        return value.map((entry) =>
          this.parseNativeCellAttributeValue(JSON.stringify(entry)),
        );
      case "M":
        if (!isRecord(value)) break;
        return Object.fromEntries(
          Object.entries(value).map(([key, entry]) => [
            key,
            this.parseNativeCellAttributeValue(JSON.stringify(entry)),
          ]),
        );
      default:
        break;
    }

    throw new Error(
      `DynamoDB native cell value has an invalid ${JSON.stringify(type)} AttributeValue.`,
    );
  }

  private formatStructuredDynamoValue(value: unknown): string {
    const hasSpecialValue = (entry: unknown): boolean => {
      if (entry instanceof Set || this.isBinaryValue(entry)) return true;
      if (Array.isArray(entry)) return entry.some(hasSpecialValue);
      return (
        this.isPlainObject(entry) && Object.values(entry).some(hasSpecialValue)
      );
    };
    if (hasSpecialValue(value)) {
      return (
        DYNAMODB_NATIVE_CELL_VALUE_PREFIX +
        JSON.stringify(
          this.serializeNativePreviewValue(this.toAttributeValue(value)),
        )
      );
    }
    return this.stringifyExactDynamoValue(value);
  }

  private parseCanonicalBase64(value: string): Buffer | null {
    if (value === "") return Buffer.alloc(0);
    if (
      value.length % 4 !== 0 ||
      !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(
        value,
      )
    ) {
      return null;
    }
    const decoded = Buffer.from(value, "base64");
    return decoded.toString("base64") === value ? decoded : null;
  }

  private stringifyExactDynamoValue(value: unknown): string {
    if (value instanceof NumberValueImpl) return value.value;
    if (Array.isArray(value)) {
      return `[${value.map((entry) => this.stringifyExactDynamoValue(entry)).join(",")}]`;
    }
    if (this.isPlainObject(value)) {
      return `{${Object.entries(value)
        .map(
          ([key, entry]) =>
            `${JSON.stringify(key)}:${this.stringifyExactDynamoValue(entry)}`,
        )
        .join(",")}}`;
    }
    return JSON.stringify(this.normalizeValueForDisplay(value));
  }

  private extractBinaryHex(value: string): string | null {
    if (!/^(?:0x|\\x)/i.test(value)) {
      return null;
    }
    const hex = value.slice(2);
    if (hex.length % 2 !== 0 || !/^[0-9a-f]*$/i.test(hex)) {
      return null;
    }
    return hex;
  }

  private isBinaryValue(value: unknown): boolean {
    return this.toBinaryBuffer(value) !== null;
  }

  private toBinaryBuffer(value: unknown): Buffer | null {
    if (Buffer.isBuffer(value)) {
      return value;
    }
    if (value instanceof Uint8Array) {
      return Buffer.from(value);
    }
    if (ArrayBuffer.isView(value)) {
      return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
    }
    if (value instanceof ArrayBuffer) {
      return Buffer.from(value);
    }
    return null;
  }

  private isPlainObject(value: unknown): value is Record<string, unknown> {
    return (
      value !== null &&
      typeof value === "object" &&
      (Object.getPrototypeOf(value) === Object.prototype ||
        Object.getPrototypeOf(value) === null)
    );
  }
}
