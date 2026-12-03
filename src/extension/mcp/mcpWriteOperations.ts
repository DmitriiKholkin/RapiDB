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

// Operations that create, drop, rename or index collections or views.
const MONGO_SCHEMA_OPERATIONS = new Set([
  "createCollection",
  "createView",
  "createIndex",
  "drop",
]);
export interface McpParsedWrite {
  operations: McpWriteOperations;
  /** Set where the parsed operations decide it better than the text. */
  mayChangeSchema?: boolean;
}

/**
 * What a statement for a non-SQL engine runs, read by the parser its driver
 * uses. Throws that parser's error for a text the driver would refuse.
 */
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

/**
 * Why a statement holding half of a UTF-16 surrogate pair is refused: in its
 * text, or written as an escape that its parser decodes.
 */
export function loneSurrogateRefusal(code: number, escaped: boolean): string {
  return `"statement" contains U+${code.toString(16).toUpperCase()}${escaped ? " (written as an escape)" : ""}, half of a UTF-16 surrogate pair without its other half. It is no character: a database stores it as U+FFFD, keeps it or refuses it, so RapiDB could not show the statement as it would run. Nothing ran: remove it, or write the whole character.`;
}

const LONE_SURROGATE = /\p{Cs}/u;

// A raw lone surrogate is refused in the statement text (see mcpTools), so
// one in a value its parser decoded was written as an escape: in JSON, the
// review shows it as that escape.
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
  // Only printable ASCII is shown as itself, so that an argument holding a
  // character that looks like a space, or like another letter, stands out.
  return `"${Array.from(argument, (character) => {
    if (character === '"' || character === "\\") return `\\${character}`;
    if (/^[\x20-\x7e]$/.test(character)) return character;
    const code = character.codePointAt(0) ?? 0;
    return `\\u{${code.toString(16).toUpperCase().padStart(4, "0")}}`;
  }).join("")}"`;
}

// The driver parses the statement again when it runs it: new Date(),
// ObjectId() and the like take their value then, not the one parsed here.
// The server sets an empty timestamp it is to store (see
// serverSetTimestamps) to its clock.
const EXECUTION_TIME_LABELS = {
  date: "<current time at execution>",
  objectId: "<new ObjectId at execution>",
  timestamp: "<server timestamp at execution>",
  maybeTimestamp:
    "<Timestamp(0, 0) or server timestamp, depending on stage and server>",
} as const;

// A user document may have a field named _bsontype: only the BSON classes
// are BSON values.
function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    Object.prototype.toString.call(value) === "[object Object]" &&
    !(value instanceof BSON.BSONValue)
  );
}

// The driver's BSON refuses some values before it sends anything: a field
// named _bsontype other than null is taken for the type tag of a BSON value
// (of another BSON version when it is text). Such a statement is refused
// here, before the review shows it as a document.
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

// The text a value sends (strings, field names, regexes, symbols, code,
// DBRef names) and the values it holds.
function mongoTextAndValues(value: unknown): {
  texts: Array<string | undefined>;
  values: unknown[];
} {
  if (typeof value === "string") return { texts: [value], values: [] };
  if (Array.isArray(value)) return { texts: [], values: value };
  if (value instanceof BSON.Code) {
    // BSON writes a scope as a document whatever it is.
    // The parser refuses such a scope already (and one it would drop).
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

// BSON stores text as UTF-8, where a lone UTF-16 surrogate becomes U+FFFD: the
// review would show text other than the one sent, and two field names that
// differ only there would reach the server as one name twice. A Code scope
// that is not a document would be sent as another document. Such a
// statement is refused before review.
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

// A replacement document, unlike an update, has no operator keys.
function isReplacement(value: unknown): value is Record<string, unknown> {
  return (
    isPlainRecord(value) && !Object.keys(value).some((key) => key[0] === "$")
  );
}

function isEmptyTimestamp(value: unknown): value is Timestamp {
  return value instanceof Timestamp && value.t === 0 && value.i === 0;
}

// Every empty timestamp in a pipeline's documents and arrays.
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

// The documents an operation stores as they are written: those it inserts
// and its replacements, an upsert's included.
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
  // The server takes an operation's kind from its first field.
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

// What the server stores for each Timestamp(0, 0) of the operation, where
// that is not the value itself. MongoDB (checked against 7.0, and the code
// of 8.0) sets it to the current time in a top-level field, other than _id,
// of a document it inserts or of a replacement: an upsert of one, too, but
// not one made by update operators or a pipeline. A command with
// bypassEmptyTsReplacement: true (the server refuses any value that is not
// a boolean) keeps them all. $out and $merge store what their pipeline
// computes: there it depends on the stage, its options and the server.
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

// Wrapper keys that MongoDB also reads as operators: $regex in a query,
// $literal in an expression. The review shows no typed value with them.
const MONGO_OPERATOR_KEYS: ReadonlySet<string> = new Set([
  "$literal",
  "$regex",
]);

// The update arguments of an operation: operator documents, replacements or
// pipelines.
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
  // The server takes an operation's kind from its first field.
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

// Update operators whose operands are stored, or compared, as written: a
// document {$regex: "a"} under $set is stored as a document (MongoDB 7).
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

// The values a classic update document stores or compares as written. $pull
// takes a query condition; $push reads a value with an $each field as
// modifiers, $addToSet one whose first field is $each (checked on MongoDB 7):
// then only the elements of $each are data.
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

// The documents and arrays of an operation that are data, at every depth:
// those it stores as written, the operands of update operators that store
// or compare them as written, and the value of each $literal. Their keys
// are field names, not operators.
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

// Each value as the driver writes it (see toMongoTypedJson): every number
// with its BSON type, text as UTF-8 stores it. Values taken at execution
// show as such, wherever they are. Operators show as written; a document an
// Extended JSON reader would take for a typed value ({"$date": …} as a
// document) shows as <document {…}>, which no MongoDB text is. In data,
// one with $literal or $regex is marked too.
function formatMongoValue(
  value: unknown,
  serverTimestamps: ReadonlyMap<unknown, ServerTimestampKind>,
  data: ReadonlySet<unknown>,
): string {
  if (value === undefined) return "undefined";
  // No text of the statement holds a random token.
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
          // Not reached: parseMongoQueryOperations refuses undefined, which
          // the driver sends as null or leaves out by ignoreUndefined.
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

// $out and $merge create the collection they write to.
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
    // Raw commands can create collections implicitly or invoke server code.
    return command !== undefined;
  }
  return (
    (op === "aggregate" && writesCollection(first)) ||
    ["insertOne", "insertMany", "updateOne", "updateMany"].includes(op)
  );
}
