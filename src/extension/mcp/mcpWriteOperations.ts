import { randomUUID } from "node:crypto";
import { BSON, Timestamp } from "mongodb";
import type { ConnectionType } from "../../shared/connectionTypes";
import { DynamoDBDriver } from "../dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../dbDrivers/elasticsearch";
import {
  MONGO_CODE_SCOPE_ERROR,
  type MongoshOperation,
  mongoshExecutionTimeKind,
  parseMongoQueryOperations,
} from "../dbDrivers/mongodb";
import {
  MONGO_TYPED_VALUE_KEYS,
  toMongoTypedJson,
} from "../dbDrivers/mongodbTypedJson";
import {
  redisCommandMayWrite,
  splitRedisStatements,
  tokenizeRedisCommand,
} from "../dbDrivers/redis";
import type { McpWriteOperations } from "./mcpWriteConfirmation";

const MONGO_SCHEMA_OPERATIONS = new Set([
  "createCollection",
  "createView",
  "createIndex",
  "drop",
]);
export interface McpParsedWrite {
  operations: McpWriteOperations;
  mayChangeSchema?: boolean;
}

export function parseNonSqlWrite(
  engine: ConnectionType,
  statement: string,
): McpParsedWrite | undefined {
  switch (engine) {
    case "redis": {
      const commands = splitRedisStatements(statement.trim()).map(
        tokenizeRedisCommand,
      );
      for (const [name] of commands) {
        if (!/^[\x21-\x7e]+$/.test(String(name ?? ""))) {
          throw new Error(
            "Redis command names must contain only printable ASCII.",
          );
        }
      }
      return {
        operations: {
          noun: "Redis command",
          items: commands.map((command) =>
            command.map(formatRedisArgument).join(" "),
          ),
        },
        mayChangeSchema: commands.some(redisCommandMayWrite),
      };
    }
    case "mongodb": {
      const operations = parseMongoQueryOperations(statement);
      operations.forEach(assertMongoTextAsReviewed);
      operations.forEach(assertMongoSerializable);
      return {
        operations: {
          noun: "MongoDB operation",
          items: operations.map(formatMongoOperation),
        },
        mayChangeSchema: operations.some(changesMongoSchema),
      };
    }
    case "elasticsearch": {
      const { items, mayChangeSchema, bodies } =
        ElasticsearchDriver.describeQueryRequests(statement);
      assertNoEscapedLoneSurrogate(bodies);
      return {
        operations: {
          noun: "Elasticsearch request",
          items,
        },
        mayChangeSchema,
      };
    }
    case "dynamodb": {
      const { operation, inputs } = DynamoDBDriver.describeQueryRequests(
        statement,
        { writeIntent: true },
      );
      assertNoEscapedLoneSurrogate(inputs);
      return {
        operations: {
          noun: `DynamoDB ${operation} request`,
          items: inputs.map((input) => JSON.stringify(input, undefined, 2)),
        },
      };
    }
    default:
      return undefined;
  }
}

export function loneSurrogateRefusal(code: number, escaped: boolean): string {
  return `"statement" contains U+${code.toString(16).toUpperCase()}${escaped ? " (written as an escape)" : ""}, half of a UTF-16 surrogate pair without its other half. It is no character: a database stores it as U+FFFD, keeps it or refuses it, so RapiDB could not show the statement as it would run. Nothing ran: remove it, or write the whole character.`;
}

const LONE_SURROGATE = /\p{Cs}/u;

function assertNoEscapedLoneSurrogate(value: unknown): void {
  const check = (text: string | undefined): void => {
    const found = text === undefined ? null : LONE_SURROGATE.exec(text);
    if (found) {
      throw new Error(loneSurrogateRefusal(found[0].codePointAt(0) ?? 0, true));
    }
  };
  const pending = [value];
  while (pending.length > 0) {
    const entry = pending.pop();
    if (typeof entry === "string") check(entry);
    else if (
      entry !== null &&
      typeof entry === "object" &&
      !ArrayBuffer.isView(entry)
    ) {
      for (const [key, field] of Object.entries(entry)) {
        check(key);
        pending.push(field);
      }
    }
  }
}

function formatRedisArgument(argument: string | Buffer): string {
  if (typeof argument !== "string") {
    return `"${Array.from(argument, (byte) =>
      byte >= 0x20 && byte < 0x7f && byte !== 0x22 && byte !== 0x5c
        ? String.fromCharCode(byte)
        : `\\x${byte.toString(16).padStart(2, "0")}`,
    ).join("")}"`;
  }
  if (/^[\x21-\x7e]+$/.test(argument) && !/["'\\;]/.test(argument)) {
    return argument;
  }
  return `"${Array.from(argument, (character) => {
    if (character === '"' || character === "\\") return `\\${character}`;
    if (/^[\x20-\x7e]$/.test(character)) return character;
    const code = character.codePointAt(0) ?? 0;
    return `\\u{${code.toString(16).toUpperCase().padStart(4, "0")}}`;
  }).join("")}"`;
}

const EXECUTION_TIME_LABELS = {
  date: "<current time at execution>",
  objectId: "<new ObjectId at execution>",
  timestamp: "<server timestamp at execution>",
  maybeTimestamp:
    "<Timestamp(0, 0) or server timestamp, depending on stage and server>",
} as const;

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    Object.prototype.toString.call(value) === "[object Object]" &&
    !(value instanceof BSON.BSONValue)
  );
}

function assertMongoSerializable({ args, chainOps }: MongoshOperation): void {
  try {
    BSON.serialize({ args, chain: chainOps.map((chain) => chain.args) });
  } catch (error) {
    if (!BSON.BSONError.isBSONError(error)) return;
    throw new Error(
      error instanceof BSON.BSONVersionError ||
        error.message.includes("_bsontype")
        ? "MongoDB cannot send this statement: a document in it has a field named _bsontype, which MongoDB's BSON library takes for the type tag of a BSON value and refuses to write. Nothing was sent."
        : `MongoDB cannot send this statement: MongoDB's BSON library refuses a value in it (${error.message}). Nothing was sent.`,
    );
  }
}

function mongoTextAndValues(value: unknown): {
  texts: Array<string | undefined>;
  values: unknown[];
} {
  if (typeof value === "string") return { texts: [value], values: [] };
  if (Array.isArray(value)) return { texts: [], values: value };
  if (value instanceof BSON.Code) {
    if (value.scope != null && !isPlainRecord(value.scope)) {
      throw new Error(MONGO_CODE_SCOPE_ERROR);
    }
    return { texts: [value.code], values: [value.scope] };
  }
  if (value instanceof BSON.BSONSymbol) {
    return { texts: [value.valueOf()], values: [] };
  }
  if (value instanceof BSON.BSONRegExp) {
    return { texts: [value.pattern, value.options], values: [] };
  }
  if (value instanceof RegExp) {
    return { texts: [value.source, value.flags], values: [] };
  }
  if (value instanceof BSON.DBRef) {
    return {
      texts: [value.collection, value.db],
      values: [value.oid, value.fields],
    };
  }
  if (!isPlainRecord(value)) return { texts: [], values: [] };
  return { texts: Object.keys(value), values: Object.values(value) };
}

function assertMongoTextAsReviewed(operation: MongoshOperation): void {
  const pending: unknown[] = [
    operation.dbName,
    operation.collName,
    operation.args,
    ...operation.chainOps.map((chain) => chain.args),
  ];
  const seen = new Set<unknown>();
  while (pending.length > 0) {
    const value = pending.pop();
    if (seen.has(value)) continue;
    if (value !== null && typeof value === "object") seen.add(value);
    const { texts, values } = mongoTextAndValues(value);
    for (const text of texts) {
      const found = text === undefined ? null : LONE_SURROGATE.exec(text);
      if (!found) continue;
      throw new Error(loneSurrogateRefusal(found[0].codePointAt(0) ?? 0, true));
    }
    pending.push(...values);
  }
}

function isReplacement(value: unknown): value is Record<string, unknown> {
  return (
    isPlainRecord(value) && !Object.keys(value).some((key) => key[0] === "$")
  );
}

function isEmptyTimestamp(value: unknown): value is Timestamp {
  return value instanceof Timestamp && value.t === 0 && value.i === 0;
}

function collectEmptyTimestamps(value: unknown, into: Set<unknown>): void {
  if (isEmptyTimestamp(value)) into.add(value);
  else if (Array.isArray(value)) {
    for (const entry of value) collectEmptyTimestamps(entry, into);
  } else if (isPlainRecord(value)) {
    for (const entry of Object.values(value)) {
      collectEmptyTimestamps(entry, into);
    }
  }
}

function storedDocuments({ op, args }: MongoshOperation): unknown[] {
  const [first] = args;
  if (op === "insertOne") return [first];
  if (op === "insertMany") return Array.isArray(first) ? [...first] : [];
  if (op !== "runCommand" || !isPlainRecord(first)) return [];
  const command = Object.keys(first)[0];
  const documents: unknown[] = [];
  if (command === "insert" && Array.isArray(first.documents)) {
    documents.push(...first.documents);
  }
  if (command === "update" && Array.isArray(first.updates)) {
    for (const update of first.updates) {
      if (isPlainRecord(update) && isReplacement(update.u)) {
        documents.push(update.u);
      }
    }
  }
  if (
    (command === "findAndModify" || command === "findandmodify") &&
    isReplacement(first.update)
  ) {
    documents.push(first.update);
  }
  if (command === "bulkWrite" && Array.isArray(first.ops)) {
    for (const operation of first.ops) {
      if (!isPlainRecord(operation)) continue;
      const kind = Object.keys(operation)[0];
      if (kind === "insert") documents.push(operation.document);
      if (kind === "update" && isReplacement(operation.updateMods)) {
        documents.push(operation.updateMods);
      }
    }
  }
  return documents;
}

type ServerTimestampKind = "timestamp" | "maybeTimestamp";

function serverSetTimestamps(
  operation: MongoshOperation,
): Map<unknown, ServerTimestampKind> {
  const {
    op,
    args: [first],
  } = operation;
  const command = op === "runCommand" && isPlainRecord(first) ? first : {};
  const documents =
    command.bypassEmptyTsReplacement === true ? [] : storedDocuments(operation);
  const uncertain = new Set<unknown>();
  if (op === "aggregate" && writesCollection(first)) {
    collectEmptyTimestamps(first, uncertain);
  }
  if (
    Object.keys(command)[0] === "aggregate" &&
    writesCollection(command.pipeline)
  ) {
    collectEmptyTimestamps(command.pipeline, uncertain);
  }
  const kinds = new Map<unknown, ServerTimestampKind>();
  for (const value of uncertain) kinds.set(value, "maybeTimestamp");
  for (const document of documents) {
    if (!isPlainRecord(document)) continue;
    for (const [key, value] of Object.entries(document)) {
      if (key !== "_id" && isEmptyTimestamp(value)) {
        kinds.set(value, "timestamp");
      }
    }
  }
  return kinds;
}

const MONGO_OPERATOR_KEYS: ReadonlySet<string> = new Set([
  "$literal",
  "$regex",
]);

function updateArguments({ op, args }: MongoshOperation): unknown[] {
  const [first, second] = args;
  if (op === "updateOne" || op === "updateMany") return [second];
  if (op !== "runCommand" || !isPlainRecord(first)) return [];
  const command = Object.keys(first)[0];
  if (command === "update" && Array.isArray(first.updates)) {
    return first.updates.filter(isPlainRecord).map((update) => update.u);
  }
  if (command === "findAndModify" || command === "findandmodify") {
    return [first.update];
  }
  if (command === "bulkWrite" && Array.isArray(first.ops)) {
    return first.ops
      .filter(
        (operation) =>
          isPlainRecord(operation) && Object.keys(operation)[0] === "update",
      )
      .map((operation) => (operation as Record<string, unknown>).updateMods);
  }
  return [];
}

const MONGO_DATA_UPDATE_OPERATORS: ReadonlySet<string> = new Set([
  "$set",
  "$setOnInsert",
  "$min",
  "$max",
  "$inc",
  "$mul",
  "$unset",
  "$pullAll",
]);

function updateOperandValues(update: unknown): unknown[] {
  if (!isPlainRecord(update) || isReplacement(update)) return [];
  const values: unknown[] = [];
  for (const [operator, fields] of Object.entries(update)) {
    if (!isPlainRecord(fields)) continue;
    for (const value of Object.values(fields)) {
      if (MONGO_DATA_UPDATE_OPERATORS.has(operator)) values.push(value);
      else if (operator === "$push" || operator === "$addToSet") {
        const modifiers =
          isPlainRecord(value) &&
          (operator === "$push"
            ? Object.hasOwn(value, "$each")
            : Object.keys(value)[0] === "$each");
        values.push(modifiers ? value.$each : value);
      }
    }
  }
  return values;
}

function mongoDataValues(operation: MongoshOperation): Set<unknown> {
  const data = new Set<unknown>();
  const addData = (value: unknown): void => {
    if (data.has(value) || !(Array.isArray(value) || isPlainRecord(value))) {
      return;
    }
    data.add(value);
    for (const entry of Object.values(value)) addData(entry);
  };
  const findLiterals = (value: unknown): void => {
    if (data.has(value)) return;
    if (Array.isArray(value)) value.forEach(findLiterals);
    else if (isPlainRecord(value)) {
      for (const [key, entry] of Object.entries(value)) {
        if (key === "$literal") addData(entry);
        else findLiterals(entry);
      }
    }
  };
  storedDocuments(operation).forEach(addData);
  for (const update of updateArguments(operation)) {
    updateOperandValues(update).forEach(addData);
  }
  findLiterals(operation.args);
  for (const chain of operation.chainOps) findLiterals(chain.args);
  return data;
}

function formatMongoValue(
  value: unknown,
  serverTimestamps: ReadonlyMap<unknown, ServerTimestampKind>,
  data: ReadonlySet<unknown>,
): string {
  if (value === undefined) return "undefined";
  const token = `rapidb-execution-${randomUUID()}`;
  const markDocument = (
    document: Record<string, unknown>,
    source: object,
  ): unknown =>
    Object.keys(document).some(
      (key) =>
        MONGO_TYPED_VALUE_KEYS.has(key) &&
        (!MONGO_OPERATOR_KEYS.has(key) || data.has(source)),
    )
      ? [`${token}-open`, document, `${token}-close`]
      : document;
  try {
    return JSON.stringify(
      toMongoTypedJson(
        value,
        (entry) => {
          if (entry === undefined) return null;
          const kind =
            mongoshExecutionTimeKind(entry) ?? serverTimestamps.get(entry);
          return kind ? `${token}-${kind}` : undefined;
        },
        markDocument,
      ),
    )
      .replace(
        new RegExp(`"${token}-(date|objectId|timestamp|maybeTimestamp)"`, "g"),
        (_match, kind: keyof typeof EXECUTION_TIME_LABELS) =>
          EXECUTION_TIME_LABELS[kind],
      )
      .replaceAll(`["${token}-open",`, "<document ")
      .replaceAll(`,"${token}-close"]`, ">");
  } catch {
    return String(value);
  }
}

function formatMongoOperation(operation: MongoshOperation): string {
  const serverTimestamps = serverSetTimestamps(operation);
  const data = mongoDataValues(operation);
  const call = (name: string, args: readonly unknown[]) =>
    `.${name}(${args.map((arg) => formatMongoValue(arg, serverTimestamps, data)).join(", ")})`;
  const database =
    operation.dbName === undefined
      ? "db"
      : `db.getSiblingDB(${JSON.stringify(operation.dbName)})`;
  const collection =
    operation.collName === undefined
      ? ""
      : /^[A-Za-z_$][\w$]*$/.test(operation.collName)
        ? `.${operation.collName}`
        : `.getCollection(${JSON.stringify(operation.collName)})`;
  return `${database}${collection}${call(operation.op, operation.args)}${operation.chainOps
    .map((chain) => call(chain.op, chain.args))
    .join("")}`;
}

function writesCollection(pipeline: unknown): boolean {
  return (
    Array.isArray(pipeline) &&
    pipeline.some(
      (stage) =>
        stage !== null &&
        typeof stage === "object" &&
        ("$out" in stage || "$merge" in stage),
    )
  );
}

function changesMongoSchema({ op, args }: MongoshOperation): boolean {
  if (MONGO_SCHEMA_OPERATIONS.has(op)) return true;
  const [first] = args;
  if (op === "runCommand" || op === "adminCommand") {
    const command =
      first !== null && typeof first === "object"
        ? Object.keys(first)[0]
        : typeof first === "string"
          ? first
          : undefined;
    if (command === "aggregate") {
      return writesCollection((first as { pipeline?: unknown }).pipeline);
    }
    return command !== undefined;
  }
  return (
    (op === "aggregate" && writesCollection(first)) ||
    ["insertOne", "insertMany", "updateOne", "updateMany"].includes(op)
  );
}
