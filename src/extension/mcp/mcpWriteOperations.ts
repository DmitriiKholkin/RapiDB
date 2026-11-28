import { BSON } from "mongodb";
import type { ConnectionType } from "../../shared/connectionTypes";
import { DynamoDBDriver } from "../dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../dbDrivers/elasticsearch";
import {
  type MongoshOperation,
  parseMongoQueryOperations,
} from "../dbDrivers/mongodb";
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
      return {
        operations: {
          noun: "MongoDB operation",
          items: operations.map(formatMongoOperation),
        },
        mayChangeSchema: operations.some(changesMongoSchema),
      };
    }
    case "elasticsearch": {
      const { items, mayChangeSchema } =
        ElasticsearchDriver.describeQueryRequests(statement);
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

// Relaxed EJSON shows NumberLong(1), NumberInt(1) and Double(1) all as 1;
// these keep their canonical form, so the type that is written shows.
function withTypedNumbers(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(withTypedNumbers);
  if (value === null || typeof value !== "object") return value;
  const type = (value as { _bsontype?: unknown })._bsontype;
  if (type === "Long" || type === "Int32" || type === "Double") {
    return BSON.EJSON.serialize(value as BSON.Document, { relaxed: false });
  }
  if (
    type !== undefined ||
    Object.prototype.toString.call(value) !== "[object Object]"
  ) {
    return value;
  }
  return Object.fromEntries(
    Object.entries(value).map(([key, entry]) => [key, withTypedNumbers(entry)]),
  );
}

function formatMongoValue(value: unknown): string {
  if (value === undefined) return "undefined";
  try {
    return BSON.EJSON.stringify(withTypedNumbers(value), { relaxed: true });
  } catch {
    return String(value);
  }
}

function formatMongoOperation(operation: MongoshOperation): string {
  const call = (name: string, args: readonly unknown[]) =>
    `.${name}(${args.map(formatMongoValue).join(", ")})`;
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
