import { isUtf8 } from "node:buffer";
import { randomUUID } from "node:crypto";
import { createClient, ErrorReply, RESP_TYPES } from "redis";
import { noSqlDeleteObservationError } from "../../shared/noSqlDeleteObservation";
import {
  isRedisBinaryCollectionValueSnapshot,
  isRedisBinaryValueSnapshot,
  isRedisNotLoadedValueSnapshot,
  isRedisOversizedValueSnapshot,
  isRedisUnavailableValueSnapshot,
  type RedisBinaryCollectionValueSnapshot,
  type RedisBinaryValueSnapshot,
  type RedisOversizedValueSnapshot,
  redisOversizedValueSnapshot,
  redisUnavailableValueSnapshot,
} from "../../shared/redisValueSnapshot";
import {
  type OperationCancellationContext,
  REDIS_READ_BUDGET,
} from "../../shared/safetyContracts";
import type { ConnectionConfig } from "../connectionManager";
import {
  getSshTcpForwardTransport,
  getTlsServername,
} from "../driverRuntimeConfig";
import {
  type ResolvedConnectionTlsSettings,
  resolveConnectionTlsSettings,
} from "../services/connectionTls";
import { pMapWithLimit } from "../utils/concurrency";
import {
  isRoundTripJsonNumberToken,
  parseJsonForWrite,
} from "../utils/jsonWriteSafety";
import { logger } from "../utils/logger";
import { allowReadOnlyQuery, denyReadOnlyQuery } from "../utils/readOnlyGuards";
import { deleteRowsSequentially, prepareDeleteBatch } from "./deleteOutcomes";
import {
  assertFilterBetweenOrder,
  invalidTypedFilterValueError,
} from "./filterOperands";
import { getMetadataContext } from "./metadataCancellation";
import { MutationNotExecutedError } from "./mutationExecutionState";
import {
  applyFilters,
  applySort,
  flattenRootRecord,
  inferColumnsFromRows,
  isComparableAs,
  isRangeCategory,
  pageRows,
  stringifyCommandPayload,
  unsupported,
} from "./nosqlUtils";
import { markQueryNotSent, withReportedQueryError } from "./queryErrorOutcome";
import {
  REDIS_COMPARE_DELETE,
  REDIS_DELETE_EVIDENCE_BYTES,
  REDIS_OBSERVE_DELETE,
} from "./redisDeleteObservation";
import {
  isRedisUnprefixedKeysTable,
  REDIS_ALL_KEYS_TABLE,
  REDIS_EMPTY_PREFIX_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
  redisKeyLookupCandidates,
  redisKeyspacePattern,
} from "./redisKeyspace";
import { markRequestRefusal } from "./requestRefusal";
import {
  DriverTimeoutError,
  type DriverTimeoutSettingsProvider,
  getDefaultDriverTimeoutSettings,
  throwIfQueryCancelled,
  throwIfTransactionCancelled,
} from "./timeout";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  ColumnTypeMetaList,
  DatabaseExecutionScope,
  DatabaseInfoList,
  DriverDeleteRowsRequest,
  DriverEntityManifest,
  DriverInsertRowRequest,
  DriverMutationResult,
  DriverOperationContext,
  DriverQueryResultSet,
  DriverTableExportChunk,
  DriverTableExportRequest,
  DriverTablePageRequest,
  DriverTablePageResult,
  DriverUpdateRowOutcome,
  DriverUpdateRowsRequest,
  FilterExpression,
  ForeignKeyMeta,
  IDBDriver,
  IndexMeta,
  NoSqlDeleteObservation,
  PaginationResult,
  PreparedObservedDelete,
  QueryExecutionOptions,
  QueryResult,
  QueryWriteReport,
  SchemaInfo,
  TableConstraintMeta,
  TableInfoList,
  TransactionContext,
  TransactionOperation,
  TriggerMeta,
  TypeCategory,
} from "./types";
import { colKey, resolveFilterOperators } from "./types";
import {
  completeDriverUpdateRowsResult,
  failedDriverUpdateRows,
} from "./updateRowOutcomes";

const REDIS_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table"],
  tableSections: {
    columns: "supported",
    constraints: "not_applicable",
    indexes: "not_applicable",
    triggers: "not_applicable",
  },
};

const REDIS_VALUE_TYPE_ORDER = [
  "string",
  "hash",
  "list",
  "set",
  "zset",
  "stream",
] as const;

const REDIS_READ_ONLY_QUERY_REASON =
  "[RapiDB] Read-only Redis connections allow only read commands.";

const REDIS_MAX_TTL_SECONDS = Math.floor(Number.MAX_SAFE_INTEGER / 1000);

const REDIS_SCAN_COUNT = 1000;

// List members read per LRANGE inside a script; one LINDEX per index would
// unpack a compressed quicklist node again for every member.
const REDIS_LIST_SCRIPT_BATCH = 16;
export const REDIS_PAGED_COLLECTION_BYTES = 256 * 1024;

const REDIS_EDIT_NOT_APPLIED_REPLY = /^(?:ERR )?RAPIDB_NOT_APPLIED (.*)$/s;

export const REDIS_ATOMIC_EDIT_SCRIPT = `
local source = KEYS[1]
local target = KEYS[2]
local staging = KEYS[3]
local denied = nil
local function aclDenied(err)
  return string.match(err, '^NOPERM%s') or
    string.match(err, "^ERR The user executing the script can't run this command") or
    string.match(err, "^@user_script: %d+: The user executing the script can't run this command") or
    string.match(err, "^ERR ACL failure in script")
end
local function requirePermission(command, ...)
  if not denied and not redis.acl_check_cmd(command, ...) then
    denied = 'RAPIDB_NOT_APPLIED Redis edit requires ' .. command .. ' permission on its keys.'
  end
end
-- Commands checked before the first write; a denied one must not look like a failed write.
local function requireIfCheckable(command, ...)
  if redis.acl_check_cmd then requirePermission(command, ...) end
  return denied
end
if requireIfCheckable('EXISTS', source) or (source ~= target and requireIfCheckable('EXISTS', target)) or requireIfCheckable('TYPE', source) then return redis.error_reply(denied) end
if redis.call('EXISTS', source) == 0 then return 0 end
if source ~= target and redis.call('EXISTS', target) ~= 0 then return -1 end
local kind = redis.call('TYPE', source)['ok']
if ARGV[8] and ARGV[8] ~= '' and kind ~= ARGV[8] then return -3 end
if ARGV[1] ~= '' and kind ~= ARGV[1] then return -2 end
-- A list is compared with LRANGE, or member by member with LINDEX when only that is allowed.
local listByIndex = false
if ARGV[7] == '1' then
  if kind == 'string' then requireIfCheckable('GET', source)
  elseif kind == 'hash' then requireIfCheckable('HGET', source, 'field'); requireIfCheckable('HLEN', source)
  elseif kind == 'list' then
    requireIfCheckable('LLEN', source)
    if redis.acl_check_cmd and not redis.acl_check_cmd('LRANGE', source, '0', '-1') then
      listByIndex = true
      if not redis.acl_check_cmd('LINDEX', source, '0') then requirePermission('LRANGE', source, '0', '-1') end
    end
  elseif kind == 'set' then requireIfCheckable('SCARD', source); requireIfCheckable('SISMEMBER', source, 'member')
  elseif kind == 'zset' then requireIfCheckable('ZCARD', source); requireIfCheckable('ZSCORE', source, 'member')
  end
  if denied then return redis.error_reply(denied) end
  if kind == 'string' then
    if redis.call('GET', source) ~= ARGV[2] then return -3 end
  elseif kind == 'hash' then
    local expected = cjson.decode(ARGV[2])
    local count = 0
    for field, entry in pairs(expected) do
      count = count + 1
      if redis.call('HGET', source, field) ~= tostring(entry) then return -3 end
    end
    if redis.call('HLEN', source) ~= count then return -3 end
  elseif kind == 'list' then
    local expected = cjson.decode(ARGV[2])
    if type(expected) ~= 'table' then return -3 end
    if redis.call('LLEN', source) ~= #expected then return -3 end
    -- Redis has no list-member length command and quicklist MEMORY USAGE can
    -- be compressed. Check only one member at a time: at most the matching
    -- byte budget plus one possibly oversized mismatch is materialized.
    local bytes = 0
    for index = 0, #expected - 1 do
      bytes = bytes + #tostring(expected[index + 1])
      if bytes > ${REDIS_PAGED_COLLECTION_BYTES} then
        return redis.error_reply('RAPIDB_NOT_APPLIED Redis list comparison exceeds the table viewer byte limit.')
      end
      local member
      if not listByIndex then
        local batch
        if redis.acl_check_cmd then
          batch = redis.call('LRANGE', source, index, index)
        else
          batch = redis.pcall('LRANGE', source, index, index)
          if batch.err then
            if not aclDenied(batch.err) then return batch end
            listByIndex = true
          end
        end
        member = batch[1]
      end
      if listByIndex then
        member = redis.pcall('LINDEX', source, index)
        if type(member) == 'table' and member.err then
          if aclDenied(member.err) then
            return redis.error_reply('RAPIDB_NOT_APPLIED Redis edit requires LRANGE or LINDEX permission on its keys.')
          end
          return member
        end
      end
      if member ~= tostring(expected[index + 1]) then return -3 end
    end
  elseif kind == 'set' then
    local expected = cjson.decode(ARGV[2])
    if redis.call('SCARD', source) ~= #expected then return -3 end
    for _, entry in ipairs(expected) do
      if redis.call('SISMEMBER', source, tostring(entry)) ~= 1 then return -3 end
    end
  elseif kind == 'zset' then
    local expected = cjson.decode(ARGV[2])
    if redis.call('ZCARD', source) ~= #expected then return -3 end
    for _, entry in ipairs(expected) do
      local score = redis.call('ZSCORE', source, tostring(entry.value))
      if score == false or tonumber(score) ~= tonumber(entry.score) then return -3 end
    end
  end
end
if requireIfCheckable('PTTL', source) then return redis.error_reply(denied) end
local ttl = redis.call('PTTL', source)
local expiry = nil
if ARGV[5] == 'set' then
  local seconds = tonumber(ARGV[6])
  if not string.match(ARGV[6], '^%d+$') or not seconds or seconds < 1 or seconds > ${REDIS_MAX_TTL_SECONDS} or seconds ~= math.floor(seconds) then
    return redis.error_reply('RAPIDB_NOT_APPLIED Redis edit TTL is outside the supported integer range.')
  end
  expiry = string.format('%.0f', seconds * 1000)
elseif ARGV[5] ~= 'keep' and ARGV[5] ~= 'persist' then
  return redis.error_reply('RAPIDB_NOT_APPLIED Redis edit TTL mode is invalid.')
end
if ARGV[3] == '1' then
  local value = cjson.decode(ARGV[4])
  if kind ~= 'string' and kind ~= 'hash' and kind ~= 'list' and kind ~= 'set' and kind ~= 'zset' then return -2 end
  if requireIfCheckable('EXISTS', staging) then return redis.error_reply(denied) end
  if staging == source or staging == target or redis.call('EXISTS', staging) ~= 0 then
    return redis.error_reply('RAPIDB_NOT_APPLIED Redis edit staging key already exists.')
  end
  if kind ~= 'string' and next(value) == nil then
    if source ~= target then
      return redis.error_reply('RAPIDB_NOT_APPLIED An empty Redis value deletes the key, so it cannot be renamed in the same edit.')
    end
    if requireIfCheckable('DEL', source) then return redis.error_reply(denied) end
    if redis.acl_check_cmd then
      redis.call('DEL', source)
    else
      local removed = redis.pcall('DEL', source)
      if type(removed) == 'table' and removed.err then
        if aclDenied(removed.err) then
          return redis.error_reply('RAPIDB_NOT_APPLIED Redis edit requires DEL permission on its keys.')
        end
        return removed
      end
    end
    return 1
  end
  if not redis.acl_check_cmd then
    return redis.error_reply('RAPIDB_NOT_APPLIED Redis value replacements require Redis 7 or newer for ACL-safe edits.')
  end
  if ARGV[5] == 'keep' and ttl >= 0 then
    if ttl > 9007199254740991 then
      return redis.error_reply('RAPIDB_NOT_APPLIED Redis edit TTL is too large to preserve safely.')
    end
    expiry = string.format('%.0f', ttl)
  end
  local fieldExpiries = {}
  if kind == 'hash' then
    local supported, allowed = pcall(redis.acl_check_cmd, 'HPEXPIRETIME', source, 'FIELDS', '1', 'field')
    if supported then
      if not allowed then
        return redis.error_reply('RAPIDB_NOT_APPLIED Redis hash edits require HPEXPIRETIME permission to preserve field TTLs.')
      end
      for field in pairs(value) do
        local at = redis.call('HPEXPIRETIME', source, 'FIELDS', 1, field)[1]
        if at > 0 then table.insert(fieldExpiries, { field, string.format('%.0f', at) }) end
      end
    elseif pcall(redis.acl_check_cmd, 'HPEXPIRE', source, '1', 'FIELDS', '1', 'field') then
      return redis.error_reply('RAPIDB_NOT_APPLIED Redis hash edits cannot preserve field TTLs because HPEXPIRETIME is unavailable.')
    end
  end
  local function buildReplacement(call)
    if kind == 'string' then call('SET', staging, value)
    elseif kind == 'hash' then for field, entry in pairs(value) do call('HSET', staging, field, entry) end
    elseif kind == 'list' then for _, entry in ipairs(value) do call('RPUSH', staging, entry) end
    elseif kind == 'set' then for _, entry in ipairs(value) do call('SADD', staging, entry) end
    elseif kind == 'zset' then for _, entry in ipairs(value) do call('ZADD', staging, entry.score, entry.value) end
    end
    for _, entry in ipairs(fieldExpiries) do call('HPEXPIREAT', staging, entry[2], 'FIELDS', '1', entry[1]) end
  end
  requirePermission('DEL', staging)
  if source ~= target then requirePermission('DEL', source) end
  requirePermission('RENAME', staging, target)
  buildReplacement(requirePermission)
  if expiry then requirePermission('PEXPIRE', staging, expiry) end
  if denied then return redis.error_reply(denied) end
  local ok, err = pcall(function()
    buildReplacement(redis.call)
    if expiry then redis.call('PEXPIRE', staging, expiry) end
    redis.call('RENAME', staging, target)
  end)
  if not ok then
    redis.call('DEL', staging)
    return redis.error_reply(tostring(err))
  end
  if source ~= target then redis.call('DEL', source) end
  return 1
end
if source ~= target and ARGV[5] ~= 'keep' and not redis.acl_check_cmd then
  return redis.error_reply('RAPIDB_NOT_APPLIED Combined Redis rename and TTL edits require Redis 7 or newer for ACL-safe edits.')
end
if redis.acl_check_cmd then
  if source ~= target then requirePermission('RENAME', source, target) end
  if expiry then requirePermission('PEXPIRE', target, expiry)
  elseif ARGV[5] == 'persist' then requirePermission('PERSIST', target) end
  if denied then return redis.error_reply(denied) end
end
if source ~= target then redis.call('RENAME', source, target) end
if ARGV[5] == 'set' then
  redis.call('PEXPIRE', target, expiry)
elseif ARGV[5] == 'persist' then
  redis.call('PERSIST', target)
end
return 1
`;

// Commands Redis flags as read-only that do not block: they read keys or
// return values, and change none. EVAL_RO and FCALL_RO run scripts that
// Redis itself stops from writing.
const READ_ONLY_REDIS_COMMANDS = new Set([
  "BITCOUNT",
  "BITPOS",
  "DBSIZE",
  "EVAL_RO",
  "EVALSHA_RO",
  "EXISTS",
  "EXPIRETIME",
  "FCALL_RO",
  "GEODIST",
  "GEOHASH",
  "GEOPOS",
  "GEORADIUSBYMEMBER_RO",
  "GEORADIUS_RO",
  "GEOSEARCH",
  "GET",
  "GETBIT",
  "GETRANGE",
  "HEXISTS",
  "HGET",
  "HGETALL",
  "HKEYS",
  "HLEN",
  "HMGET",
  "HRANDFIELD",
  "HSCAN",
  "HSTRLEN",
  "HVALS",
  "KEYS",
  "LCS",
  "LINDEX",
  "LLEN",
  "LPOS",
  "LRANGE",
  "MGET",
  "PEXPIRETIME",
  "PING",
  "PTTL",
  "SCAN",
  "SCARD",
  "SDIFF",
  "SINTER",
  "SINTERCARD",
  "SISMEMBER",
  "SMEMBERS",
  "SMISMEMBER",
  "SRANDMEMBER",
  "SSCAN",
  "STRLEN",
  "SUBSTR",
  "SUNION",
  "OBJECT",
  "TTL",
  "TYPE",
  "XLEN",
  "XRANGE",
  "XREVRANGE",
  "ZCARD",
  "ZCOUNT",
  "ZDIFF",
  "ZINTER",
  "ZINTERCARD",
  "ZLEXCOUNT",
  "ZMSCORE",
  "ZRANDMEMBER",
  "ZRANGE",
  "ZRANGEBYLEX",
  "ZRANGEBYSCORE",
  "ZRANK",
  "ZREVRANGE",
  "ZREVRANGEBYLEX",
  "ZREVRANGEBYSCORE",
  "ZREVRANK",
  "ZSCAN",
  "ZSCORE",
  "ZUNION",
]);

interface RedisKeyMetadata {
  type: string;
  size: number | undefined;
  ttl: number;
}

interface RedisSampleRow {
  redisType: string;
  row: Record<string, unknown>;
}

interface RedisLoadedValue {
  value:
    | string
    | RedisOversizedValueSnapshot
    | RedisBinaryValueSnapshot
    | RedisBinaryCollectionValueSnapshot;
  /**
   * The value with run_query's reversible labels, for MCP, where it differs
   * from the grid's `value`: text of the form RedisBinary(0x…) is labelled
   * with its own bytes.
   */
  labelled?: string;
  ttl?: number;
  deleteState?: RedisDeleteState;
}

const REDIS_TABLE_VALUE_COMMANDS = 4;
// Paged fallback for collections that the atomic compact read cannot bound
// (Redis < 7, non-compact encodings, ACLs without EVAL_RO). Before any member
// is transferred, MEMORY USAGE ... SAMPLES 0 must bound the whole value: it
// walks every element and counts the allocations, which are never smaller
// than the uncompressed member bytes (except in compressed quicklist nodes,
// see REDIS_QUICKLIST_READ). Each page reply is then counted and the read
// stops (no partial value) once the members exceed the raw limit.
export const REDIS_PAGED_PREFLIGHT_BYTES = 1024 * 1024;
// A quicklist the script accepts holds at most 256 KiB of members; with node
// and allocator overhead its MEMORY USAGE stays below this (at most 352 KiB
// measured on Redis 7.4, for 1,000 one-member nodes; 323 KiB with the default
// node size). The bound limits how much compressed data the script can unpack
// before it stops.
export const REDIS_QUICKLIST_PREFLIGHT_BYTES = 384 * 1024;
export const REDIS_PAGED_COUNT = 64;
const REDIS_PAGED_MAX_COMMANDS = 1024;
// A compact collection has <=64 KiB backing storage and <=1000 entries; a
// paged one is refused past 256 KiB of members, and one reply is bounded by
// the 1 MiB preflight. At most two bulk strings per entry; adding 32 bytes per
// string for integer/score rendering gives <320 KiB raw. Sixfold JSON
// escaping plus labels/structure stays under 2 MiB. Leave room for the
// in-flight reply, DUMP (64 KiB) and the visible hash proof.
const REDIS_COLLECTION_READ_RESERVATION = 3 * 1024 * 1024;
// MEMORY USAGE does not bound a quicklist: its nodes stay compressed with the
// list-compress-depth in force when the list was created, whatever the
// server's setting is now. The members are read in LRANGE batches, summed
// one at a time and returned only while the sum is within the limit, so the
// script holds at most the limit plus one batch and nothing past the limit
// is sent.
// Replies: false (no list), {length} (too many entries), {length, bytes}
// (too many bytes) or {length, bytes, members}.
export const REDIS_QUICKLIST_READ = `local key = KEYS[1]
if redis.call('TYPE', key).ok ~= 'list' then return false end
local length = redis.call('LLEN', key)
if length > ${REDIS_READ_BUDGET.maxValueEntries} then return {length} end
local members, bytes = {}, 0
for start = 0, length - 1, ${REDIS_LIST_SCRIPT_BATCH} do
  local batch = redis.call('LRANGE', key, start, start + ${REDIS_LIST_SCRIPT_BATCH - 1})
  for _, member in ipairs(batch) do
    bytes = bytes + #member
    if bytes > ${REDIS_PAGED_COLLECTION_BYTES} then return {length, bytes} end
    members[#members + 1] = member
  end
end
return {length, bytes, members}`;

interface RedisDeleteState {
  client: RedisClient;
  database: number;
  table: string;
  key: string;
  type: string;
  expiry: number;
  bytes: Buffer;
  visibleHash?: Buffer;
}

type RedisDeleteReadScope = Pick<
  RedisDeleteState,
  "client" | "database" | "table"
>;

type RedisHashEntries = Record<string, string>;

type RedisClient = ReturnType<typeof createClient>;

type RedisKeyLimitPurpose = "paging" | "filtering";

type RedisInsertPlan = {
  command: "set";
  args: [key: string, value: string];
  options: { NX: true; EX?: number };
};
interface RedisClientEntry {
  client: RedisClient;
  promise: Promise<RedisClient>;
  cancelled: boolean;
  openingSettled: boolean;
  abort: AbortController;
}

interface RedisConnectionAttempt {
  abort: AbortController;
  entry?: RedisClientEntry;
}

type RedisSortedSetEntry = {
  score: number | string;
  value: string;
};

function assertRedisLosslessUtf8Value(value: unknown): void {
  if (typeof value === "string") {
    if (Buffer.from(value, "utf8").toString("utf8") !== value) {
      throw new Error(
        "Redis value must be losslessly UTF-8 encodable text; it contains an unpaired UTF-16 surrogate.",
      );
    }
    return;
  }
  if (Array.isArray(value)) {
    for (const entry of value) assertRedisLosslessUtf8Value(entry);
    return;
  }
  if (value !== null && typeof value === "object") {
    for (const [field, entry] of Object.entries(value)) {
      assertRedisLosslessUtf8Value(field);
      assertRedisLosslessUtf8Value(entry);
    }
  }
}

function isDisplayableRedisText(bytes: Buffer): boolean {
  if (!isUtf8(bytes)) return false;
  // Each disallowed code point is ASCII and cannot occur inside a valid
  // UTF-8 multibyte sequence. No decoded/re-encoded scratch buffers needed.
  for (const byte of bytes) {
    if (
      byte <= 0x08 ||
      byte === 0x0b ||
      byte === 0x0c ||
      (byte >= 0x0e && byte <= 0x1f) ||
      byte === 0x7f
    ) {
      return false;
    }
  }
  return true;
}

// The form of the label a query reply gives bytes that are not text.
const REDIS_BINARY_LABEL_FORM = /^RedisBinary\(0x[0-9a-f]*\)$/;

// A query reply's text, or the label of its bytes. Text that has the form of
// the label is labelled too, so that RedisBinary(0x…) always names exactly
// the bytes stored and a binary name never looks like a text one.
function formatRedisBlobString(bytes: Buffer): string {
  if (isDisplayableRedisText(bytes)) {
    const text = bytes.toString("utf8");
    if (!REDIS_BINARY_LABEL_FORM.test(text)) return text;
  }
  return `RedisBinary(0x${bytes.toString("hex")})`;
}

function formatRedisSortedSetScore(score: unknown): number | string {
  const text = String(score).trim();
  const parsed = /^[+-]?inf(?:inity)?$/i.test(text)
    ? text.startsWith("-")
      ? Number.NEGATIVE_INFINITY
      : Number.POSITIVE_INFINITY
    : Number(text);
  return parsed === Number.POSITIVE_INFINITY
    ? "+inf"
    : parsed === Number.NEGATIVE_INFINITY
      ? "-inf"
      : parsed;
}

// The grid's text for a collection member: text as written, the label for
// bytes that are not text (the grid keeps the hex apart for its edits).
class RedisCollectionDecoder {
  binary = false;
  // Text with the form of the label: the grid shows it like the bytes it
  // names, so MCP gets the reversible labels instead (labelledRedisValue).
  labelFormText = false;

  text(value: Buffer): string {
    if (isDisplayableRedisText(value)) {
      const text = value.toString("utf8");
      if (REDIS_BINARY_LABEL_FORM.test(text)) this.labelFormText = true;
      return text;
    }
    this.binary = true;
    return `RedisBinary(0x${value.toString("hex")})`;
  }
}

function redisStringValue(bytes: Buffer): RedisLoadedValue {
  if (isDisplayableRedisText(bytes)) {
    const value = bytes.toString("utf8");
    return REDIS_BINARY_LABEL_FORM.test(value)
      ? { value, labelled: formatRedisBlobString(bytes) }
      : { value };
  }
  const binaryHex = bytes.toString("hex");
  return {
    value: {
      __rapidbRedisBinary: 1,
      displayValue: `RedisBinary(0x${binaryHex})`,
      binaryHex,
    },
  };
}

// A collection's members as one JSON value, each member's text by `text`.
function redisCollectionValue(
  type: string,
  rawValue: Buffer[],
  text: (value: Buffer) => string,
): unknown {
  if (type === "hash") {
    const record: Record<string, string> = Object.create(null);
    for (let i = 0; i < rawValue.length; i += 2) {
      record[text(rawValue[i])] = text(rawValue[i + 1]);
    }
    return record;
  }
  if (type === "zset") {
    return rawValue.flatMap((entry, index) =>
      index % 2 === 0
        ? [
            {
              value: text(entry),
              score: formatRedisSortedSetScore(
                rawValue[index + 1].toString("ascii"),
              ),
            },
          ]
        : [],
    );
  }
  return rawValue.map(text);
}

function formatRedisCollection(
  type: string,
  rawValue: unknown,
): (RedisLoadedValue & { collided?: true }) | undefined {
  const paired = type === "hash" || type === "zset";
  if (
    !Array.isArray(rawValue) ||
    rawValue.length > REDIS_READ_BUDGET.maxValueEntries * (paired ? 2 : 1) ||
    (paired && rawValue.length % 2 !== 0) ||
    !rawValue.every(Buffer.isBuffer) ||
    !["hash", "zset", "list", "set"].includes(type)
  )
    return undefined;
  const decoder = new RedisCollectionDecoder();
  const value = redisCollectionValue(type, rawValue, (entry) =>
    decoder.text(entry),
  );
  // MCP's reversible form (run_query's), where it differs from the grid's.
  const labelled = decoder.labelFormText
    ? JSON.stringify(
        redisCollectionValue(type, rawValue, formatRedisBlobString),
      )
    : undefined;
  if (
    type === "hash" &&
    Object.keys(value as object).length * 2 !== rawValue.length
  ) {
    // A literal "RedisBinary(0x...)" field can share the display label of a
    // binary field. The grid would display only one of them; the reversible
    // labels of MCP keep both.
    return labelled === undefined
      ? undefined
      : {
          value: redisUnavailableValueSnapshot(
            type,
            "bounded read denied or unsupported",
          ),
          labelled,
          collided: true,
        };
  }
  const displayValue = JSON.stringify(value);
  return {
    value: decoder.binary
      ? { __rapidbRedisBinaryCollection: 1, displayValue }
      : displayValue,
    ...(labelled !== undefined ? { labelled } : {}),
  };
}

// ZSCAN order is arbitrary. Present members in Redis rank order: by score,
// then by member bytes.
function sortRedisSortedSetPairs(pairs: Buffer[]): void {
  const score = (value: Buffer) => {
    const parsed = formatRedisSortedSetScore(value.toString("ascii"));
    return parsed === "+inf"
      ? Number.POSITIVE_INFINITY
      : parsed === "-inf"
        ? Number.NEGATIVE_INFINITY
        : Number(parsed);
  };
  const entries: Array<[Buffer, Buffer]> = [];
  for (let i = 0; i < pairs.length; i += 2)
    entries.push([pairs[i], pairs[i + 1]]);
  entries.sort(
    ([a, as], [b, bs]) => score(as) - score(bs) || Buffer.compare(a, b),
  );
  pairs.splice(0, pairs.length, ...entries.flat());
}

function redisRowValueBytes(value: unknown): number {
  if (typeof value === "string") return Buffer.byteLength(value);
  if (isRedisBinaryCollectionValueSnapshot(value))
    return Buffer.byteLength(value.displayValue);
  return isRedisBinaryValueSnapshot(value)
    ? Buffer.byteLength(value.displayValue) * 2
    : 0;
}

function redisComparisonRow(
  row: Record<string, unknown>,
): Record<string, unknown> {
  return isRedisBinaryValueSnapshot(row.value) ||
    isRedisBinaryCollectionValueSnapshot(row.value) ||
    isRedisOversizedValueSnapshot(row.value)
    ? { ...row, value: row.value.displayValue }
    : row;
}

function formatRedisReplyValue(value: unknown): unknown {
  if (Buffer.isBuffer(value)) return formatRedisBlobString(value);
  if (value instanceof ErrorReply) return `(error) ${value.message}`;
  // Wire strings arrive as buffers; raw numeric tokens arrive as strings.
  // Only promote canonical safe integers, never padded text.
  if (typeof value === "string" && /^-?(?:0|[1-9]\d*)$/.test(value)) {
    const integer = Number(value);
    return Number.isSafeInteger(integer) ? integer : value;
  }
  if (Array.isArray(value)) return value.map(formatRedisReplyValue);
  if (value instanceof Map) {
    return Object.fromEntries(
      [...value].map(([key, entry]) => [
        Buffer.isBuffer(key)
          ? formatRedisBlobString(key)
          : REDIS_BINARY_LABEL_FORM.test(String(key))
            ? formatRedisBlobString(Buffer.from(String(key)))
            : String(key),
        formatRedisReplyValue(entry),
      ]),
    );
  }
  if (
    value !== null &&
    typeof value === "object" &&
    Object.getPrototypeOf(value) === Object.prototype
  ) {
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [
        key,
        formatRedisReplyValue(entry),
      ]),
    );
  }
  return value;
}

// node-redis always decodes RESP3 map keys as UTF-8 strings, so bytes that
// are not valid UTF-8 are lost. These commands key their top-level map by
// user data (hash fields, stream key names): read their maps as flat lists
// and label the keys like HSCAN and read_table do.
const REDIS_USER_KEYED_MAP_COMMANDS = new Set([
  "HGETALL",
  "XREAD",
  "XREADGROUP",
]);

function formatRedisUserKeyedMapReply(value: unknown): unknown {
  const formatted = formatRedisReplyValue(value);
  if (!Array.isArray(value) || value.length % 2 !== 0) return formatted;
  const entries = (formatted as unknown[]).flatMap((entry, index) =>
    index % 2 === 0
      ? [[String(entry), (formatted as unknown[])[index + 1]] as const]
      : [],
  );
  const record = Object.fromEntries(entries);
  // Labels name distinct bytes (see formatRedisBlobString); keep the flat
  // list anyway rather than ever drop a field.
  return Object.keys(record).length === entries.length ? record : formatted;
}

/** One statement's reply as MCP returns it: rows, not one JSON cell. */
export interface RedisStatementReply {
  set: DriverQueryResultSet;
  /**
   * SCAN, SSCAN, HSCAN or ZSCAN: the cursor its reply returned and the
   * columns of the set that hold names (key, member, field).
   */
  scan?: {
    command: string;
    cursor: string;
    nameColumns: number[];
    /**
     * SSCAN, HSCAN or ZSCAN from cursor 0 that returned the whole collection
     * with more elements than its COUNT (10 when not given): Redis ignores
     * COUNT for a collection in a compact encoding, so a smaller one does
     * not shrink the page.
     */
    countIgnored?: { elements: number; count: number };
  };
}

function redisScanCountIgnored(
  command: readonly (string | Buffer)[],
  cursor: string,
  elements: number,
): { elements: number; count: number } | undefined {
  const name = String(command[0] ?? "").toUpperCase();
  if (name === "SCAN" || String(command[2]) !== "0" || cursor !== "0") {
    return undefined;
  }
  let count = 10;
  for (let index = 3; index < command.length; index += 1) {
    const option = String(command[index]).toUpperCase();
    if (option === "COUNT") count = Number(String(command[index + 1]));
    if (option === "MATCH" || option === "COUNT") index += 1;
  }
  return Number.isSafeInteger(count) && elements > count
    ? { elements, count }
    : undefined;
}

const REDIS_STATEMENT_REPLIES = Symbol("rapidb.redisStatementReplies");

const REDIS_SCAN_COLUMNS: Readonly<Record<string, readonly string[]>> = {
  SCAN: ["key"],
  SSCAN: ["member"],
  HSCAN: ["field", "value"],
  ZSCAN: ["member", "score"],
};

function redisScanColumns(
  command: readonly (string | Buffer)[],
): readonly string[] | undefined {
  const name = String(command[0] ?? "").toUpperCase();
  if (!Object.hasOwn(REDIS_SCAN_COLUMNS, name)) return undefined;
  if (name === "HSCAN") {
    // HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]
    for (let index = 3; index < command.length; index += 1) {
      const option = String(command[index]).toUpperCase();
      if (option === "NOVALUES") return ["field"];
      if (option === "MATCH" || option === "COUNT") index += 1;
    }
  }
  return REDIS_SCAN_COLUMNS[name];
}

function redisReplySet(
  statement: number,
  columns: readonly string[],
  rows: readonly (readonly unknown[])[],
): DriverQueryResultSet {
  return {
    id: `redis-statement-${statement}`,
    columns: [...columns],
    // A nested array or map stays one JSON cell, as in the Query Editor.
    rows: rows.map((row) =>
      Object.fromEntries(
        row.map((cell, index) => [
          colKey(index),
          cell !== null && typeof cell === "object"
            ? JSON.stringify(cell)
            : cell,
        ]),
      ),
    ),
    rowCount: rows.length,
  };
}

function redisStatementReply(
  statement: number,
  command: readonly (string | Buffer)[],
  reply: unknown,
): RedisStatementReply {
  const scanColumns = redisScanColumns(command);
  const [cursor, elements] = Array.isArray(reply) ? reply : [];
  if (
    scanColumns &&
    Array.isArray(reply) &&
    reply.length === 2 &&
    typeof cursor === "string" &&
    Array.isArray(elements) &&
    elements.length % scanColumns.length === 0
  ) {
    const rows: unknown[][] = [];
    for (let index = 0; index < elements.length; index += scanColumns.length) {
      const row = elements.slice(index, index + scanColumns.length);
      if (scanColumns[1] === "score")
        row[1] = formatRedisSortedSetScore(row[1]);
      rows.push(row);
    }
    const countIgnored = redisScanCountIgnored(command, cursor, rows.length);
    return {
      set: redisReplySet(statement, scanColumns, rows),
      scan: {
        command: String(command[0]).toUpperCase(),
        cursor,
        nameColumns: [0],
        ...(countIgnored ? { countIgnored } : {}),
      },
    };
  }
  if (Array.isArray(reply)) {
    return {
      set: redisReplySet(
        statement,
        ["value"],
        reply.map((element) => [element]),
      ),
    };
  }
  if (reply !== null && typeof reply === "object") {
    const name = String(command[0]).toUpperCase();
    return {
      set: redisReplySet(
        statement,
        [name === "HGETALL" ? "field" : "key", "value"],
        Object.entries(reply),
      ),
    };
  }
  return { set: redisReplySet(statement, ["result"], [[reply]]) };
}

/**
 * Attaches each statement's reply as rows: one per element of an array
 * reply, so that MCP cuts and counts elements, not a whole reply. Built
 * only when asked for, and not enumerable: the Query Editor shows each
 * reply as one JSON cell.
 */
export function withRedisStatementReplies<T extends QueryResult>(
  result: T,
  statements: readonly {
    command: readonly (string | Buffer)[];
    reply: unknown;
  }[],
): T {
  let replies: RedisStatementReply[] | undefined;
  Object.defineProperty(result, REDIS_STATEMENT_REPLIES, {
    value: () =>
      (replies ??= statements.map(({ command, reply }, index) =>
        redisStatementReply(index + 1, command, reply),
      )),
    enumerable: false,
  });
  return result;
}

export function redisStatementRepliesOf(
  result: QueryResult,
): RedisStatementReply[] | undefined {
  return (
    result as { [REDIS_STATEMENT_REPLIES]?: () => RedisStatementReply[] }
  )[REDIS_STATEMENT_REPLIES]?.();
}

// U+FFFD in a decoded map key usually means the key bytes were not UTF-8.
function hasLossyRedisMapKey(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(hasLossyRedisMapKey);
  if (!(value instanceof Map)) return false;
  for (const [key, entry] of value) {
    if (
      (typeof key === "string" && key.includes("�")) ||
      hasLossyRedisMapKey(entry)
    )
      return true;
  }
  return false;
}

function compareRedisValueTypes(left: string, right: string): number {
  const leftIndex = REDIS_VALUE_TYPE_ORDER.indexOf(
    left as (typeof REDIS_VALUE_TYPE_ORDER)[number],
  );
  const rightIndex = REDIS_VALUE_TYPE_ORDER.indexOf(
    right as (typeof REDIS_VALUE_TYPE_ORDER)[number],
  );
  if (leftIndex === -1 && rightIndex === -1) {
    return left.localeCompare(right);
  }
  if (leftIndex === -1) {
    return 1;
  }
  if (rightIndex === -1) {
    return -1;
  }
  return leftIndex - rightIndex;
}

// TYPE answers from a fixed set of names (string, hash, list, set, zset,
// stream, and module types such as ReJSON-RL), so equality on the type
// column trims the value and ignores case.
function redisTypeColumnMatches(
  row: Record<string, unknown>,
  filter: FilterExpression,
): boolean | undefined {
  if (
    filter.column !== "type" ||
    (filter.operator !== "eq" &&
      filter.operator !== "neq" &&
      filter.operator !== "in" &&
      filter.operator !== "like" &&
      filter.operator !== "ilike")
  ) {
    return undefined;
  }
  if (typeof row.type !== "string") return false;
  // Contains ignores case and surrounding spaces, as the other operators do.
  if (filter.operator === "like" || filter.operator === "ilike") {
    return row.type.toLowerCase().includes(filter.value.trim().toLowerCase());
  }
  const wanted = (
    filter.operator === "in" ? filter.value.split(",") : [filter.value]
  ).map((entry) => entry.trim().toLowerCase());
  const matches = wanted.includes(row.type.toLowerCase());
  return filter.operator === "neq" ? !matches : matches;
}

function isRedisValueRange(filter: FilterExpression): boolean {
  return (
    filter.column === "value" &&
    ["gt", "gte", "lt", "lte", "between"].includes(filter.operator)
  );
}

// TTL is a whole number of seconds: any other operand would only match
// nothing.
function assertRedisTtlOperands(filters: readonly FilterExpression[]): void {
  for (const filter of filters) {
    if (filter.column !== "ttl" || !("value" in filter)) continue;
    const operands =
      filter.operator === "between"
        ? Array.isArray(filter.value)
          ? filter.value
          : [String(filter.value)]
        : filter.operator === "in"
          ? String(filter.value).split(",")
          : [String(filter.value)];
    const invalid = operands.find(
      (operand) => !/^[+-]?\d+$/.test(String(operand).trim()),
    );
    if (invalid !== undefined) {
      throw invalidTypedFilterValueError(
        "ttl",
        filter.operator,
        String(invalid).trim(),
        filter.operator === "in"
          ? "whole numbers of seconds separated by commas"
          : "a whole number of seconds, such as 3600",
      );
    }
    if (filter.operator === "between" && Array.isArray(filter.value)) {
      assertFilterBetweenOrder({ name: "ttl", category: "integer" }, [
        filter.value[0].trim(),
        filter.value[1].trim(),
      ]);
    }
  }
}

function assertRedisValueRangeOperands(
  filters: readonly FilterExpression[],
  category?: TypeCategory,
): void {
  assertRedisTtlOperands(filters);
  for (const filter of filters.filter(isRedisValueRange)) {
    const operands =
      filter.operator === "between"
        ? filter.value
        : ["value" in filter ? filter.value : undefined];
    if (
      !Array.isArray(operands) ||
      operands.length !== (filter.operator === "between" ? 2 : 1) ||
      operands.some(
        (value) =>
          typeof value !== "string" ||
          !(category && isRangeCategory(category)
            ? isComparableAs(category, value)
            : (["integer", "date", "datetime", "time"] as const).some(
                (candidate) => isComparableAs(candidate, value),
              )),
      )
    ) {
      throw markRequestRefusal(
        new Error(
          `[RapiDB Filter] Column value expects ${category && isRangeCategory(category) ? category : "numeric or temporal"} operands for ${filter.operator}.`,
        ),
      );
    }
  }
}

function compareRedisKeys(left: string, right: string): number {
  return (
    left.localeCompare(right) || (left < right ? -1 : left > right ? 1 : 0)
  );
}

function formatRedisValueTypeLabel(
  entries: readonly RedisSampleRow[],
): string | null {
  const valueTypes = [
    ...new Set(
      entries
        .map((entry) => entry.redisType)
        .filter(
          (value): value is string =>
            typeof value === "string" && value.length > 0 && value !== "none",
        ),
    ),
  ].sort(compareRedisValueTypes);
  if (valueTypes.length === 0) {
    return null;
  }
  if (valueTypes.length === 1) {
    return valueTypes[0];
  }
  return `mixed(${valueTypes.join(", ")})`;
}

function redisKeyspaceColumn(
  name: string,
  type: string,
  nativeType: string,
  category: TypeCategory,
  {
    nullable = false,
    filterable = true,
    isReadOnly = false,
    isPrimaryKey = false,
  }: {
    nullable?: boolean;
    filterable?: boolean;
    isReadOnly?: boolean;
    isPrimaryKey?: boolean;
  } = {},
): ColumnTypeMeta {
  return {
    name,
    type,
    nativeType,
    category,
    nullable,
    isPrimaryKey,
    ...(isPrimaryKey ? { primaryKeyOrdinal: 1 } : {}),
    ...(isReadOnly ? { isReadOnly: true } : {}),
    isForeignKey: false,
    filterable,
    filterOperators: resolveFilterOperators(category, { filterable, nullable }),
    valueSemantics: "plain",
  };
}

export function splitRedisStatements(input: string): string[] {
  const statements: string[] = [];
  let current = "";
  let quote: '"' | "'" | null = null;

  const pushCurrent = () => {
    const trimmed = current.trim();
    if (trimmed.length > 0) {
      statements.push(trimmed);
    }
    current = "";
  };

  for (let index = 0; index < input.length; index += 1) {
    const char = input[index];
    if (
      char === "\\" &&
      index + 1 < input.length &&
      (quote === '"' || (quote === "'" && input[index + 1] === "'"))
    ) {
      current += char + input[index + 1];
      index += 1;
      continue;
    }

    if (quote) {
      current += char;
      if (char === quote) {
        quote = null;
      }
      continue;
    }

    if (char === '"' || char === "'") {
      current += char;
      quote = char;
      continue;
    }

    if (char === ";" || char === "\n" || char === "\r") {
      pushCurrent();
      continue;
    }

    current += char;
  }

  if (quote) {
    throw new Error("Redis query has an unterminated quoted argument.");
  }

  pushCurrent();
  return statements;
}

function stripTrailingPeriod(message: string): string {
  return message.trimEnd().replace(/\.+$/, "");
}

interface RedisClosedTransaction {
  multiIndex: number;
  closeIndex: number;
  outcome:
    | "applied"
    | "partial"
    | "watchAborted"
    | "discarded"
    | "reset"
    | "quit"
    // The script ended inside MULTI: the client's DISCARD, or the end of
    // its own connection, discards what was queued.
    | "unclosed";
}

// RESET de-authenticates the connection and QUIT closes it, so scripts using
// them never run on the shared client.
const REDIS_CONNECTION_RESETTING_COMMANDS = new Set(["QUIT", "RESET"]);

function capitalize(text: string): string {
  return `${text[0].toUpperCase()}${text.slice(1)}`;
}

function describeClosedTransaction({
  multiIndex,
  closeIndex,
  outcome,
}: RedisClosedTransaction): string | undefined {
  const queued = `the commands queued after MULTI at statement ${multiIndex + 1}`;
  switch (outcome) {
    case "watchAborted":
      return `${queued} were not applied because EXEC at statement ${closeIndex + 1} returned nil (a WATCHed key changed)`;
    case "discarded":
      return `${queued} were not applied because DISCARD at statement ${closeIndex + 1} discarded them`;
    case "reset":
      return `${queued} were not applied because RESET at statement ${closeIndex + 1} discarded them`;
    case "quit":
      return `${queued} were not applied because QUIT at statement ${closeIndex + 1} closed the connection`;
    case "unclosed":
      return `${queued} were not applied because the script ended without EXEC`;
    case "partial":
      return `some of ${queued} returned errors in the EXEC result at statement ${closeIndex + 1}`;
    default:
      return undefined;
  }
}

// Commands that open, close or guard a transaction, or that only change
// the session; none of them writes a key.
const REDIS_SESSION_COMMANDS = new Set([
  "MULTI",
  "EXEC",
  "DISCARD",
  "WATCH",
  "UNWATCH",
  "SELECT",
  "ECHO",
  "PING",
  "AUTH",
  "HELLO",
  "RESET",
  "QUIT",
  "READONLY",
  "READWRITE",
  "ASKING",
]);

const REDIS_SESSION_CLIENT_SUBCOMMANDS = new Set([
  "CACHING",
  "GETNAME",
  "ID",
  "INFO",
  "NO-EVICT",
  "NO-TOUCH",
  "REPLY",
  "SETINFO",
  "SETNAME",
  "TRACKING",
  "TRACKINGINFO",
]);
// Redis's own write commands check their arguments and the types of the
// keys they touch before they change anything: an error reply from one of
// them means it wrote nothing. Scripts, functions and module commands can
// write before they return an error, and are not listed.
const REDIS_ATOMIC_ON_ERROR = new Set([
  // strings and keys
  "APPEND",
  "COPY",
  "DECR",
  "DECRBY",
  "DEL",
  "EXPIRE",
  "EXPIREAT",
  "GETDEL",
  "GETEX",
  "GETSET",
  "INCR",
  "INCRBY",
  "INCRBYFLOAT",
  "MOVE",
  "MSET",
  "MSETNX",
  "PERSIST",
  "PEXPIRE",
  "PEXPIREAT",
  "PSETEX",
  "RENAME",
  "RENAMENX",
  "RESTORE",
  "SET",
  "SETBIT",
  "SETEX",
  "SETNX",
  "SETRANGE",
  "UNLINK",
  // hashes
  "HDEL",
  "HEXPIRE",
  "HEXPIREAT",
  "HGETDEL",
  "HGETEX",
  "HINCRBY",
  "HINCRBYFLOAT",
  "HMSET",
  "HPERSIST",
  "HPEXPIRE",
  "HPEXPIREAT",
  "HSET",
  "HSETEX",
  "HSETNX",
  // lists
  "LINSERT",
  "LMOVE",
  "LMPOP",
  "LPOP",
  "LPUSH",
  "LPUSHX",
  "LREM",
  "LSET",
  "LTRIM",
  "RPOP",
  "RPOPLPUSH",
  "RPUSH",
  "RPUSHX",
  // sets
  "SADD",
  "SDIFFSTORE",
  "SINTERSTORE",
  "SMOVE",
  "SPOP",
  "SREM",
  "SUNIONSTORE",
  // sorted sets
  "ZADD",
  "ZDIFFSTORE",
  "ZINCRBY",
  "ZINTERSTORE",
  "ZMPOP",
  "ZPOPMAX",
  "ZPOPMIN",
  "ZRANGESTORE",
  "ZREM",
  "ZREMRANGEBYLEX",
  "ZREMRANGEBYRANK",
  "ZREMRANGEBYSCORE",
  "ZUNIONSTORE",
  // streams, bitmaps, HyperLogLog, geo
  "XACK",
  "XADD",
  "XDEL",
  "XSETID",
  "XTRIM",
  "BITOP",
  "PFADD",
  "PFMERGE",
  "GEOADD",
  "GEOSEARCHSTORE",
]);
function redisRefusedBeforeRunning(
  name: string,
  mayWrite: boolean,
  message: string,
): boolean {
  if (/^ERR unknown command\b/.test(message)) return true;
  if (
    (name === "EVALSHA" || name === "EVALSHA_RO") &&
    /^NOSCRIPT\b/.test(message)
  )
    return true;
  // Opaque commands can return these errors after running some of their code.
  // The _RO variants cannot write, but their code may still have run.
  return (
    name !== "EVAL_RO" &&
    name !== "EVALSHA_RO" &&
    name !== "FCALL_RO" &&
    (!mayWrite || REDIS_ATOMIC_ON_ERROR.has(name)) &&
    /^(?:ERR wrong number of arguments|NOPERM|OOM|READONLY)\b/.test(message)
  );
}

// Unknown/module commands and opaque scripts remain conservative.
export function redisCommandMayWrite([command, subcommand]: readonly (
  | string
  | Buffer
)[]): boolean {
  const name = String(command ?? "").toUpperCase();
  return (
    !REDIS_SESSION_COMMANDS.has(name) &&
    !READ_ONLY_REDIS_COMMANDS.has(name) &&
    !(
      name === "CLIENT" &&
      REDIS_SESSION_CLIENT_SUBCOMMANDS.has(
        String(subcommand ?? "").toUpperCase(),
      )
    )
  );
}

/**
 * What a command that ran did, as its reply shows: it changed data, it
 * changed nothing, or the reply does not say. A command that can write is
 * not proof of a change: DEL of a missing key removes nothing, and a SET may
 * store the value the key already holds.
 */
type RedisWriteEffect = "changed" | "none" | "possible";

function redisReplyInteger(reply: unknown): number | undefined {
  if (typeof reply === "number" && Number.isInteger(reply)) return reply;
  if (typeof reply === "bigint") return Number(reply);
  const text = Buffer.isBuffer(reply) ? reply.toString() : reply;
  return typeof text === "string" && /^-?\d+$/.test(text)
    ? Number(text)
    : undefined;
}

function redisNonZeroArgument(value: string | Buffer | undefined): boolean {
  const number = Number(String(value ?? ""));
  return Number.isFinite(number) && number !== 0;
}

function redisSameBytes(
  left: unknown,
  right: string | Buffer | undefined,
): boolean {
  const bytes = (value: unknown) =>
    Buffer.isBuffer(value)
      ? value
      : typeof value === "string"
        ? Buffer.from(value)
        : undefined;
  const a = bytes(left);
  const b = bytes(right);
  return a !== undefined && b !== undefined && a.equals(b);
}

// The options between a key and the first score of ZADD or longitude of
// GEOADD (NX, XX, GT, LT, CH, INCR); a member named like one comes after a
// number, so it is not read as one.
function redisLeadingOptions(
  parts: ReadonlyArray<string | Buffer>,
): Set<string> {
  const options = new Set<string>();
  for (const part of parts.slice(2)) {
    const name = String(part).toUpperCase();
    if (!["NX", "XX", "GT", "LT", "CH", "INCR"].includes(name)) break;
    options.add(name);
  }
  return options;
}

// Integer replies that count what the command changed: 0 means nothing.
const REDIS_EXACT_COUNT_REPLIES = new Set([
  "COPY",
  "DEL",
  "HDEL",
  "HSETNX",
  "LINSERT",
  "LPUSHX",
  "LREM",
  "MOVE",
  "MSETNX",
  "PERSIST",
  "PFADD",
  "RENAMENX",
  "RPUSHX",
  "SADD",
  "SETNX",
  "SREM",
  "UNLINK",
  "XACK",
  "XDEL",
  "XTRIM",
  "ZREM",
  "ZREMRANGEBYLEX",
  "ZREMRANGEBYRANK",
  "ZREMRANGEBYSCORE",
]);
// Replies that are nil (or an empty array) when there was nothing to take.
const REDIS_POP_REPLIES = new Set([
  "GETDEL",
  "LMPOP",
  "LPOP",
  "RPOP",
  "SPOP",
  "ZMPOP",
  "ZPOPMAX",
  "ZPOPMIN",
]);
// The argument a command adds to an integer: a non-zero one changes it (an
// overflow is an error). Adding to a float (INCRBYFLOAT, HINCRBYFLOAT,
// ZINCRBY) can round to the same value, or leave an infinity, so those only
// possibly wrote.
const REDIS_INCREMENT_ARGUMENT: Readonly<Record<string, number>> = {
  DECRBY: 2,
  HINCRBY: 3,
  INCRBY: 2,
};

// What a set expiry (EXPIRE, PEXPIREAT, HEXPIRE…, reply 1) proves it changed.
// Redis stores the deadline without comparing it with the one the key or field
// had, so re-applying a deadline changes nothing, unless NX (only where there
// was none), GT or LT (strictly later or earlier) ruled that out. A time not
// above 0 is never ahead of now: Redis deleted the key or field instead.
function redisExpiryEffect(
  parts: ReadonlyArray<string | Buffer>,
): RedisWriteEffect {
  const time = String(parts[2] ?? "");
  if (/^-?\d+$/.test(time) && BigInt(time) <= 0n) return "changed";
  const options = new Set<string>();
  for (const part of parts.slice(3)) {
    const name = String(part).toUpperCase();
    if (name === "FIELDS") break;
    options.add(name);
  }
  return ["NX", "GT", "LT"].some((option) => options.has(option))
    ? "changed"
    : "possible";
}

// The options of HSETEX and HGETEX, between the key and FIELDS (after which
// come field names that may read like options), with the time that EX, PX,
// EXAT or PXAT takes.
function redisHashFieldOptions(parts: ReadonlyArray<string | Buffer>): {
  options: Set<string>;
  time?: string;
} {
  const options = new Set<string>();
  let time: string | undefined;
  for (let index = 2; index < parts.length; index++) {
    const name = String(parts[index]).toUpperCase();
    if (name === "FIELDS") break;
    options.add(name);
    if (["EX", "PX", "EXAT", "PXAT"].includes(name)) {
      index++;
      time = String(parts[index] ?? "");
    }
  }
  return { options, ...(time !== undefined ? { time } : {}) };
}

function redisReplyEffect(
  parts: ReadonlyArray<string | Buffer>,
  reply: unknown,
): RedisWriteEffect {
  if (!redisCommandMayWrite(parts)) return "none";
  const name = String(parts[0] ?? "").toUpperCase();
  const count = redisReplyInteger(reply);
  const countEffect = (orZero: RedisWriteEffect): RedisWriteEffect =>
    count === undefined ? "possible" : count > 0 ? "changed" : orZero;
  if (REDIS_EXACT_COUNT_REPLIES.has(name)) return countEffect("none");
  if (REDIS_POP_REPLIES.has(name))
    return reply === null || (Array.isArray(reply) && reply.length === 0)
      ? "none"
      : "changed";
  if (name in REDIS_INCREMENT_ARGUMENT)
    return redisNonZeroArgument(parts[REDIS_INCREMENT_ARGUMENT[name]])
      ? "changed"
      : "possible";
  switch (name) {
    case "INCR":
    case "DECR":
    case "LPUSH":
    case "RPUSH":
      return "changed";
    case "XADD":
      return reply === null ? "none" : "changed";
    // A count of new fields or members: 0 can still have updated some.
    case "HSET":
      return countEffect("possible");
    case "ZADD":
    case "GEOADD": {
      const options = redisLeadingOptions(parts);
      if (options.has("INCR")) return reply === null ? "none" : "possible";
      return countEffect(options.has("CH") ? "none" : "possible");
    }
    // 1 when it set every field, also to the value and deadline a field
    // already had (KEEPTTL, or the same values): only with FNX, where none
    // of them existed, does it prove a change. 0: FNX or FXX was not met.
    case "HSETEX":
      return count === undefined
        ? "possible"
        : count === 0
          ? "none"
          : redisHashFieldOptions(parts).options.has("FNX")
            ? "changed"
            : "possible";
    // The values of the fields, nil for a missing one. Without EX, PX, EXAT,
    // PXAT or PERSIST it only reads; with one it sets (or removes) the
    // deadline of the fields it found, which may be the one they had. A
    // time not above 0 deletes them.
    case "HGETEX": {
      const { options, time } = redisHashFieldOptions(parts);
      if (
        !["EX", "PX", "EXAT", "PXAT", "PERSIST"].some((option) =>
          options.has(option),
        )
      )
        return "none";
      if (!Array.isArray(reply)) return "possible";
      if (reply.every((value) => value === null)) return "none";
      return time !== undefined && /^-?\d+$/.test(time) && BigInt(time) <= 0n
        ? "changed"
        : "possible";
    }
    case "HGETDEL":
      return Array.isArray(reply)
        ? reply.some((value) => value !== null)
          ? "changed"
          : "none"
        : "possible";
    case "EXPIRE":
    case "EXPIREAT":
    case "PEXPIRE":
    case "PEXPIREAT":
      return count === undefined
        ? "possible"
        : count === 0
          ? "none"
          : redisExpiryEffect(parts);
    // One code per field: 2 when it deleted the field, 1 when it set an
    // expiry (or HPERSIST removed one).
    case "HEXPIRE":
    case "HEXPIREAT":
    case "HPEXPIRE":
    case "HPEXPIREAT":
    case "HPERSIST": {
      if (!Array.isArray(reply)) return "possible";
      const codes = reply.map(redisReplyInteger);
      if (codes.includes(2)) return "changed";
      if (codes.includes(1))
        return name === "HPERSIST" ? "changed" : redisExpiryEffect(parts);
      return codes.every((code) => code !== undefined) ? "none" : "possible";
    }
    case "RPOPLPUSH":
    case "BRPOPLPUSH":
    case "LMOVE":
    case "BLMOVE":
    case "SMOVE":
      // A list move replies with the moved element (which may read "0") or
      // nil; SMOVE replies 1 or 0. Within one key a move can leave it as it
      // was.
      if (reply === null || (name === "SMOVE" && count === 0)) return "none";
      return redisSameBytes(parts[1], parts[2]) ? "possible" : "changed";
    case "RENAME":
      return redisSameBytes(parts[1], parts[2]) ? "possible" : "changed";
    case "APPEND":
      return String(parts[2] ?? "").length > 0 ? "changed" : "possible";
    case "SETBIT":
      return count === undefined
        ? "possible"
        : String(count) === String(parts[3] ?? "")
          ? "possible"
          : "changed";
    case "SETEX":
    case "PSETEX":
      // A new expiry from now.
      return "changed";
    case "GETSET":
      return reply === null || !redisSameBytes(reply, parts[2])
        ? "changed"
        : "possible";
    case "SET": {
      const options = new Set(
        parts.slice(3).map((part) => String(part).toUpperCase()),
      );
      if (options.has("GET")) {
        // nil: there was no value, so the key was set, unless XX needed one.
        if (reply === null) return options.has("XX") ? "none" : "changed";
        // A value: with NX the key existed and was left alone.
        if (options.has("NX")) return "none";
        if (!redisSameBytes(reply, parts[2])) return "changed";
      } else if (reply === null) {
        // NX or XX was not met.
        return "none";
      } else if (options.has("NX")) {
        // OK: the key did not exist and was created.
        return "changed";
      }
      return options.has("EX") || options.has("PX") ? "changed" : "possible";
    }
    default:
      // Overwrites that may store what is there (MSET, LSET, HMSET, …),
      // scripts, functions and module commands.
      return "possible";
  }
}

/**
 * What the commands before `end` did, by their replies. A transaction that
 * ran nothing is skipped; the commands of one whose EXEC ran are read from
 * the EXEC reply (their own reply was QUEUED).
 */
function redisCompletedEffects(
  commands: ReadonlyArray<ReadonlyArray<string | Buffer>>,
  replies: readonly unknown[],
  closedTransactions: readonly RedisClosedTransaction[],
  end: number,
): { changed: boolean; possible: boolean } {
  const effects = { changed: false, possible: false };
  const add = (effect: RedisWriteEffect) => {
    if (effect === "changed") effects.changed = true;
    else if (effect === "possible") effects.possible = true;
  };
  let span = 0;
  for (let index = 0; index < end; index++) {
    const transaction = closedTransactions[span];
    if (transaction && index === transaction.multiIndex) {
      span++;
      if (
        transaction.outcome === "applied" ||
        transaction.outcome === "partial"
      ) {
        const execReply = replies[transaction.closeIndex];
        for (let queued = index + 1; queued < transaction.closeIndex; queued++)
          add(
            Array.isArray(execReply) && queued - index - 1 < execReply.length
              ? redisCompletedReplyEffect(
                  commands[queued],
                  execReply[queued - index - 1],
                )
              : redisCommandMayWrite(commands[queued])
                ? "possible"
                : "none",
          );
      }
      index = transaction.closeIndex;
    } else {
      add(redisCompletedReplyEffect(commands[index], replies[index]));
    }
  }
  return effects;
}

// The effect of a command whose reply came back, an error reply included.
function redisCompletedReplyEffect(
  parts: ReadonlyArray<string | Buffer>,
  reply: unknown,
): RedisWriteEffect {
  if (reply instanceof ErrorReply) {
    // Redis's own write commands write nothing before an error.
    const name = String(parts[0] ?? "").toUpperCase();
    return REDIS_ATOMIC_ON_ERROR.has(name) ||
      !redisCommandMayWrite(parts) ||
      redisRefusedBeforeRunning(name, true, reply.message)
      ? "none"
      : "possible";
  }
  return redisReplyEffect(parts, reply);
}

// What a script's transactions did where the replies say more than that it
// ran: a discarded or aborted transaction ran none of its commands, one
// whose EXEC returned errors ran only some. Only for a script that ran to
// its end.
function describeRedisWriteReport(
  commands: ReadonlyArray<ReadonlyArray<string | Buffer>>,
  replies: readonly unknown[],
  closedTransactions: readonly RedisClosedTransaction[],
): QueryWriteReport | undefined {
  const notApplied = closedTransactions.filter(
    ({ outcome }) => outcome !== "applied" && outcome !== "partial",
  );
  const partial = closedTransactions.some(
    ({ outcome }) => outcome === "partial",
  );
  if (notApplied.length === 0 && !partial) return undefined;
  // What the commands that ran did, those of applied transactions included.
  const { changed, possible } = redisCompletedEffects(
    commands,
    replies,
    closedTransactions,
    commands.length,
  );
  const described = closedTransactions
    .filter(({ outcome }) => outcome !== "applied")
    .flatMap((transaction) => describeClosedTransaction(transaction) ?? []);
  return {
    status: changed ? "partial" : possible ? "unknown" : "failed",
    summary: `${capitalize(described.join("; "))}.${
      partial
        ? " Redis does not roll back successful commands or writes a failing command made before returning its error."
        : ""
    }${
      changed
        ? " Commands that ran changed data, as their replies show."
        : possible
          ? " Commands that ran may have written: their replies do not show whether they changed data."
          : " No command that ran changed anything."
    }`,
  };
}

function describeRedisRejectedCommand(
  commands: ReadonlyArray<ReadonlyArray<string | Buffer>>,
  replies: readonly unknown[],
  closedTransactions: readonly RedisClosedTransaction[],
  index: number,
  multiIndex: number | undefined,
  error: ErrorReply,
  includeStatement = true,
): QueryWriteReport {
  const earlier = redisCompletedEffects(
    commands,
    replies,
    closedTransactions,
    multiIndex ?? index,
  );
  const earlierWrites = earlier.changed || earlier.possible;
  // A script/module can return an arbitrary error (including one that looks
  // like an arity or ACL error) after writing.
  const name = String(commands[index][0] ?? "").toUpperCase();
  const mayWrite = redisCommandMayWrite(commands[index]);
  const refusedBeforeRunning = redisRefusedBeforeRunning(
    name,
    mayWrite,
    error.message,
  );
  const failingMayWrite =
    multiIndex === undefined &&
    !REDIS_ATOMIC_ON_ERROR.has(name) &&
    !refusedBeforeRunning &&
    mayWrite;
  const unfinished = multiIndex !== undefined;
  return {
    // A change the replies show stays; a write they cannot rule out, by an
    // earlier statement or the failing one, leaves the outcome unknown.
    status: earlier.changed
      ? "partial"
      : earlierWrites || failingMayWrite
        ? "unknown"
        : "failed",
    summary: [
      ...(includeStatement
        ? [`Redis statement ${index + 1} of ${commands.length} failed.`]
        : []),
      ...(unfinished ? ["Nothing in the unfinished transaction ran."] : []),
      ...(earlier.changed
        ? ["Earlier statements changed data, as their replies show."]
        : earlier.possible
          ? [
              "Earlier statements may have written: their replies do not show whether they changed data.",
            ]
          : []),
      ...(failingMayWrite
        ? [
            "The failing statement itself may have written before returning the error.",
          ]
        : earlierWrites || unfinished
          ? []
          : [
              refusedBeforeRunning
                ? "Nothing took effect: Redis refused the command before running it, and no earlier statement changed anything."
                : "Nothing took effect: the command wrote nothing before its error, and no earlier statement changed anything.",
            ]),
      ...(name === "EXEC" && error.message.startsWith("EXECABORT")
        ? ["Redis aborted EXEC without applying its queued commands."]
        : []),
      ...(index + 1 < commands.length
        ? ["Later statements were not run."]
        : []),
    ].join(" "),
  };
}

// A script stopped by a cancellation or a lost reply. A change an earlier
// reply shows stays whatever became of the interrupted statement (its outcome
// is unknown when `interrupted` was sent); without one there is no report and
// the outcome is unknown.
function describeRedisInterruptedScript(
  commands: ReadonlyArray<ReadonlyArray<string | Buffer>>,
  replies: readonly unknown[],
  closedTransactions: readonly RedisClosedTransaction[],
  index: number,
  multiIndex: number | undefined,
  interrupted: boolean,
): QueryWriteReport | undefined {
  const earlier = redisCompletedEffects(
    commands,
    replies,
    closedTransactions,
    multiIndex ?? index,
  );
  if (!earlier.changed) return undefined;
  return {
    status: "partial",
    summary: [
      interrupted
        ? `The outcome of Redis statement ${index + 1} of ${commands.length} is unknown.`
        : `The Redis script was cancelled before statement ${index + 1} of ${commands.length}.`,
      ...(multiIndex !== undefined
        ? [
            `The transaction started by MULTI at statement ${multiIndex + 1} ${interrupted && String(commands[index][0] ?? "").toUpperCase() === "EXEC" ? "has an unknown outcome" : "did not run"}.`,
          ]
        : []),
      "Earlier statements changed data, as their replies show.",
      ...(index + 1 < commands.length || !interrupted
        ? ["Later statements were not run."]
        : []),
    ].join(" "),
    ...(interrupted
      ? { statements: [{ statement: index + 1, status: "unknown" as const }] }
      : {}),
  };
}

function describeRedisTransactionWarning(
  transaction: RedisClosedTransaction,
): string | undefined {
  const { multiIndex, closeIndex, outcome } = transaction;
  if (outcome === "partial") {
    return `EXEC at statement ${closeIndex + 1} returned errors for one or more commands queued after MULTI at statement ${multiIndex + 1}. Redis does not roll back successful sibling commands.`;
  }
  if (outcome === "watchAborted" || outcome === "unclosed") {
    const description = describeClosedTransaction(transaction);
    if (description) return `${capitalize(description)}.`;
  }
  return undefined;
}

function describeRedisScriptProgress(
  statement: string,
  index: number,
  total: number,
  multiIndex: number | undefined,
  closedTransactions: readonly RedisClosedTransaction[],
  failure: "notRun" | "rejected" | "unknown",
  isExec: boolean,
  earlierMayWrite: boolean,
): string {
  const completedCount = multiIndex ?? index;
  const notes = closedTransactions.flatMap(
    (transaction) => describeClosedTransaction(transaction) ?? [],
  );
  const subject =
    completedCount === 1 ? "Statement 1" : `Statements 1 to ${completedCount}`;
  const writes = earlierMayWrite
    ? completedCount === 1
      ? "any writes it made"
      : "any writes they made"
    : "";
  const completed =
    completedCount === 0
      ? ""
      : notes.length === 0
        ? `${subject} completed${writes ? ` and ${writes} were applied` : ""}`
        : `${subject} completed. ${notes.map(capitalize).join(". ")}${writes ? `. ${capitalize(writes.replace("any", "any other"))} were applied` : ""}`;
  const later = index + 1 < total;
  if (multiIndex === undefined) {
    if (!completed) return later ? "Later statements were not run." : "";
    return failure === "unknown"
      ? `${completed}; the outcome of ${statement} is unknown${later ? " and later statements were not run" : ""}.`
      : `${completed}${later ? "; later statements were not run" : ""}.`;
  }
  const transaction = `the transaction started by MULTI at statement ${multiIndex + 1}`;
  const outcome =
    isExec && failure === "unknown"
      ? `the outcome of ${transaction} is unknown`
      : isExec && failure === "rejected"
        ? `${transaction} was discarded and its queued commands were not applied`
        : `the commands queued after MULTI at statement ${multiIndex + 1} were not applied because EXEC did not run`;
  const sentence = `${capitalize(outcome)}${later ? "; later statements were not run" : ""}.`;
  return completed ? `${completed}. ${sentence}` : sentence;
}

function formatRedisPreviewCommand(
  command: string,
  args: ReadonlyArray<string | number>,
): string {
  return [command, ...args.map((arg) => JSON.stringify(String(arg)))].join(" ");
}

export function tokenizeRedisCommand(input: string): Array<string | Buffer> {
  const tokens: Array<string | Buffer> = [];
  let current = "";
  let bytes: Buffer[] | null = null;
  let quote: '"' | "'" | null = null;
  let tokenStarted = false;

  const encodeCurrent = () => {
    const encoded = Buffer.from(current, "utf8");
    if (encoded.toString("utf8") !== current) {
      throw new Error(
        "Redis query has invalid Unicode that cannot be encoded as UTF-8 without data loss.",
      );
    }
    current = "";
    return encoded;
  };

  const pushCurrent = () => {
    if (tokenStarted) {
      if (bytes) {
        bytes.push(encodeCurrent());
        tokens.push(Buffer.concat(bytes));
      } else {
        const text = current;
        encodeCurrent();
        tokens.push(text);
      }
    }
    current = "";
    bytes = null;
    tokenStarted = false;
  };

  for (let index = 0; index < input.length; index += 1) {
    const char = input[index];
    const next = input[index + 1];
    if (char === "\\" && quote === "'" && next === "'") {
      current += "'";
      index += 1;
      continue;
    }

    if (char === "\\" && quote === '"' && next !== undefined) {
      index += 1;
      if (next === "u") {
        const hex = input.slice(index + 1, index + 5);
        if (!/^[\da-fA-F]{4}$/.test(hex)) {
          throw new Error("Redis query has an invalid Unicode escape.");
        }
        current += String.fromCharCode(Number.parseInt(hex, 16));
        index += 4;
        continue;
      }
      const hex = input.slice(index + 1, index + 3);
      if (next === "x" && /^[\da-fA-F]{2}$/.test(hex)) {
        const byte = Number.parseInt(hex, 16);
        if (byte < 0x80) {
          current += String.fromCharCode(byte);
        } else {
          bytes ??= [];
          bytes.push(encodeCurrent(), Buffer.from([byte]));
        }
        index += 2;
        continue;
      }
      switch (next) {
        case "n":
          current += "\n";
          break;
        case "r":
          current += "\r";
          break;
        case "t":
          current += "\t";
          break;
        case "b":
          current += "\b";
          break;
        case "a":
          current += "\x07";
          break;
        case "f":
          current += "\f";
          break;
        default:
          current += next;
      }
      continue;
    }

    if (quote) {
      if (char === quote) {
        quote = null;
        tokenStarted = true;
        continue;
      }
      current += char;
      tokenStarted = true;
      continue;
    }

    if (char === '"' || char === "'") {
      quote = char;
      tokenStarted = true;
      continue;
    }

    if (/\s/.test(char)) {
      pushCurrent();
      continue;
    }

    current += char;
    tokenStarted = true;
  }

  if (quote) {
    throw new Error("Redis query has an unterminated quoted argument.");
  }

  pushCurrent();
  return tokens;
}

function decideRedisReadOnlyQuery(queryText: string) {
  const trimmed = queryText.trim();
  if (!trimmed) {
    return denyReadOnlyQuery(REDIS_READ_ONLY_QUERY_REASON);
  }

  try {
    const statements = splitRedisStatements(trimmed);
    if (statements.length === 0) {
      return denyReadOnlyQuery(REDIS_READ_ONLY_QUERY_REASON);
    }

    for (const statement of statements) {
      const command = tokenizeRedisCommand(statement)[0];
      const name = typeof command === "string" ? command.toUpperCase() : "";
      if (!READ_ONLY_REDIS_COMMANDS.has(name)) {
        return denyReadOnlyQuery(
          name === "PFCOUNT"
            ? "Redis PFCOUNT is refused in read-only queries because it can update cached cardinality inside the HyperLogLog key. Nothing ran."
            : REDIS_READ_ONLY_QUERY_REASON,
        );
      }
    }
    return allowReadOnlyQuery();
  } catch (error: unknown) {
    return denyReadOnlyQuery(
      error instanceof Error ? error.message : String(error),
    );
  }
}

export class RedisDriver implements IDBDriver {
  private client: RedisClient | null = null;
  private connected = false;
  private tlsSettings: ResolvedConnectionTlsSettings | undefined;
  private epoch = 0;
  private connecting?: Promise<void>;
  private connectionAbortController?: AbortController;
  private readonly connectionAttempts = new WeakMap<
    Promise<unknown>,
    RedisConnectionAttempt
  >();
  private readonly databaseClients = new Map<number, RedisClientEntry>();
  private readonly clients = new Set<RedisClientEntry>();
  private readonly queries = new Map<number, AbortController>();

  constructor(
    private readonly config: ConnectionConfig,
    private readonly timeoutSettingsProvider: DriverTimeoutSettingsProvider = getDefaultDriverTimeoutSettings,
  ) {}

  connect(): Promise<void> {
    if (this.connected) {
      return Promise.resolve();
    }
    if (this.connecting) return this.connecting;
    const epoch = this.epoch;
    const state: RedisConnectionAttempt = { abort: new AbortController() };
    this.connectionAbortController = state.abort;
    let attempt: Promise<void>;
    attempt = Promise.resolve()
      .then(async () => {
        const tlsSettings = await resolveConnectionTlsSettings(
          this.config,
          state.abort.signal,
        );
        if (epoch !== this.epoch) {
          throw new DOMException(
            "Redis connection attempt was cancelled.",
            "AbortError",
          );
        }
        this.tlsSettings = tlsSettings;
        const entry = this.openClient(this.resolveDbIndex());
        state.entry = entry;
        const client = await entry.promise;
        if (epoch !== this.epoch || entry.cancelled) {
          this.cancelClientEntry(entry);
          throw new Error("Redis connection attempt was cancelled.");
        }
        this.client = client;
        this.connected = true;
      })
      .finally(() => {
        if (this.connecting === attempt) this.connecting = undefined;
        if (this.connectionAbortController === state.abort) {
          this.connectionAbortController = undefined;
        }
      });
    this.connectionAttempts.set(attempt, state);
    this.connecting = attempt;
    return attempt;
  }

  cancelConnectionAttempt(attempt: Promise<unknown>): void {
    const state = this.connectionAttempts.get(attempt);
    if (!state) return;
    state.abort.abort();
    if (state.entry) this.cancelClientEntry(state.entry);
    if (this.connecting === attempt) {
      this.epoch += 1;
      this.connecting = undefined;
      this.tlsSettings = undefined;
    }
    if (this.connectionAbortController === state.abort) {
      this.connectionAbortController = undefined;
    }
    if (state.entry && this.client === state.entry.client) {
      this.client = null;
      this.connected = false;
    }
  }

  private createDatabaseClient(
    database: number,
    signal: AbortSignal,
    singleSocket = false,
  ): RedisClient {
    const forwardedTransport = getSshTcpForwardTransport(this.config);
    const tlsSettings = this.tlsSettings;
    const tlsServername =
      tlsSettings?.servername ??
      (forwardedTransport ? getTlsServername(this.config) : undefined);
    const uri = this.config.connectionUri
      ? new URL(this.config.connectionUri)
      : undefined;
    if (uri) {
      if (uri.protocol !== "redis:" && uri.protocol !== "rediss:") {
        throw new Error("Redis connection URI must use redis:// or rediss://.");
      }
      uri.pathname = `/${database}`;
      if (forwardedTransport) {
        uri.hostname = forwardedTransport.localHost;
        uri.port = String(forwardedTransport.localPort);
      }
      if (tlsSettings) uri.protocol = "rediss:";
    }
    const socket = tlsSettings
      ? {
          host:
            (forwardedTransport?.localHost ?? this.config.host) || "127.0.0.1",
          port: forwardedTransport?.localPort ?? this.config.port ?? 6379,
          tls: true as const,
          rejectUnauthorized: tlsSettings.rejectUnauthorized,
          servername: tlsSettings.servername,
          ca: tlsSettings.ca,
          cert: tlsSettings.cert,
          key: tlsSettings.key,
          passphrase: tlsSettings.passphrase,
          checkServerIdentity: tlsSettings.checkServerIdentity,
        }
      : {
          host:
            (forwardedTransport?.localHost ?? this.config.host) || "127.0.0.1",
          port: forwardedTransport?.localPort ?? this.config.port ?? 6379,
          ...(uri?.protocol === "rediss:" && forwardedTransport && tlsServername
            ? { servername: tlsServername }
            : {}),
        };
    let hasBeenReady = false;
    const socketOptions = {
      ...socket,
      signal,
      reconnectStrategy: (retries: number) =>
        singleSocket || signal.aborted || !hasBeenReady
          ? false
          : Math.min(2 ** retries * 50, 2000) + Math.floor(Math.random() * 200),
    };
    const username = this.config.username?.trim();
    const client: RedisClient = createClient({
      ...(singleSocket ? { disableOfflineQueue: true } : {}),
      url: uri?.toString(),
      socket: socketOptions,
      database,
      username: username || undefined,
      password: this.config.password,
    });
    client.on("ready", () => {
      hasBeenReady = true;
    });
    client.on("error", (error: unknown) => {
      // Aborting the socket during normal owned-session cleanup emits this
      // event. Real socket errors still matter, even on a closing client.
      if (
        signal.aborted &&
        error instanceof Error &&
        error.name === "AbortError"
      )
        return;
      logger.error("Redis client error", error);
    });
    return client;
  }

  private destroyClient(client: RedisClient): unknown {
    try {
      if (client.isOpen) client.destroy();
    } catch (error) {
      logger.error("Redis client cleanup error", error);
      return error;
    }
  }

  private releaseClientEntry(entry: RedisClientEntry): void {
    if (
      entry.cancelled &&
      entry.openingSettled &&
      !entry.client.isOpen &&
      !entry.client.isReady
    ) {
      this.clients.delete(entry);
    }
  }

  private cancelClientEntry(
    entry: RedisClientEntry,
    reason: unknown = new Error("Redis connection attempt was cancelled."),
  ): unknown {
    entry.cancelled = true;
    entry.abort.abort(reason);
    const error = this.destroyClient(entry.client);
    this.releaseClientEntry(entry);
    return error;
  }

  private openClient(database: number, singleSocket = false): RedisClientEntry {
    const abort = new AbortController();
    const client = this.createDatabaseClient(
      database,
      abort.signal,
      singleSocket,
    );
    const entry: RedisClientEntry = {
      client,
      cancelled: false,
      openingSettled: false,
      abort,
      promise: Promise.resolve(client),
    };
    this.clients.add(entry);
    client.on("end", () => {
      if (this.client === client) {
        this.client = null;
        this.connected = false;
      }
      this.releaseClientEntry(entry);
    });
    client.on("error", () => {
      queueMicrotask(() => this.releaseClientEntry(entry));
    });
    const epoch = this.epoch;
    entry.promise = (async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const opening = client
          .connect()
          .then(() => {
            if (entry.cancelled || epoch !== this.epoch) {
              this.cancelClientEntry(entry);
              throw new Error("Redis connection attempt was cancelled.");
            }
            return client;
          })
          .finally(() => {
            entry.openingSettled = true;
            this.releaseClientEntry(entry);
          });
        const timeoutMs = this.timeoutSettingsProvider().connectionTimeoutMs;
        if (timeoutMs > 0) {
          timer = setTimeout(() => {
            this.cancelClientEntry(
              entry,
              new DriverTimeoutError("connection", "connect", timeoutMs),
            );
          }, timeoutMs);
        }
        await this.waitForResult(opening, entry.abort.signal);
        if (entry.cancelled || epoch !== this.epoch) {
          throw new Error("Redis connection attempt was cancelled.");
        }
        return client;
      } catch (error) {
        this.cancelClientEntry(entry, error);
        throw error;
      } finally {
        if (timer) clearTimeout(timer);
      }
    })();
    return entry;
  }

  async disconnect(): Promise<void> {
    const client = this.client;
    this.epoch += 1;
    this.connectionAbortController?.abort();
    this.connectionAbortController = undefined;
    this.client = null;
    this.connected = false;
    this.connecting = undefined;
    this.tlsSettings = undefined;
    this.databaseClients.clear();
    for (const abort of this.queries.values()) abort.abort();
    this.queries.clear();
    const entries = [...this.clients];
    const errors: unknown[] = [];
    for (const entry of entries) {
      const error = this.cancelClientEntry(entry);
      if (error !== undefined) errors.push(error);
    }
    if (client && !entries.some((entry) => entry.client === client)) {
      const error = this.destroyClient(client);
      if (error !== undefined) errors.push(error);
    }
    if (errors.length) throw errors[0];
  }

  isConnected(): boolean {
    return this.connected && this.client?.isReady === true;
  }

  getEntityManifest(): DriverEntityManifest {
    return REDIS_ENTITY_MANIFEST;
  }

  getCapabilities() {
    return {
      tabularRead: "nosql" as const,
      schemaNamespaces: "none" as const,
      queryMode: "text" as const,
      supportsMutations: true,
      readOnlyQueryGuard: decideRedisReadOnlyQuery,
      editorPresentation: {
        formatOnOpen: false,
        editorLanguage: "plaintext" as const,
      },
    };
  }

  async listDatabases(): Promise<DatabaseInfoList> {
    try {
      const client = getMetadataContext()
        ? await this.getDatabaseClient()
        : this.requireClient();
      const info = await client.info("keyspace");
      const names = info
        .split("\n")
        .map((line) => line.trim())
        .filter((line) => /^db\d+:/.test(line))
        .map((line) => line.split(":")[0]);
      if (names.length === 0) {
        names.push(`db${this.resolveDbIndex()}`);
      }
      return names.map((name) => ({ name, schemas: [] }));
    } catch {
      return Object.assign(
        [{ name: `db${this.resolveDbIndex()}`, schemas: [] }],
        { truncated: true },
      );
    }
  }

  async listSchemas(): Promise<SchemaInfo[]> {
    return [];
  }

  async listObjects(
    database?: string,
    _schema?: string,
  ): Promise<TableInfoList> {
    const client = await this.getDatabaseClient(database);
    let truncated = false;
    let omittedBinaryKeys = false;
    const keys = await this.scanKeys(
      client,
      "*",
      REDIS_READ_BUDGET.maxScanKeys,
      false,
      undefined,
      {
        skipBinaryKeys: true,
        onBinaryKey: () => {
          omittedBinaryKeys = true;
        },
        onTruncated: () => {
          truncated = true;
          logger.warn(
            `Redis key prefix discovery stopped after ${REDIS_READ_BUDGET.maxScanKeys} keys; some prefixes may be missing from the object list. Open "All keys" to browse the full keyspace.`,
          );
        },
      },
    );
    const prefixedNames = new Set<string>();
    let hasUnprefixedKeys = false;
    for (const key of keys) {
      const separator = key.indexOf(":");
      if (separator < 0) {
        hasUnprefixedKeys = true;
      } else if (separator === 0) {
        prefixedNames.add(REDIS_EMPTY_PREFIX_TABLE);
      } else {
        const prefix = key.slice(0, separator);
        prefixedNames.add(prefix === "default" ? "default:" : prefix);
      }
    }
    const names = [
      REDIS_ALL_KEYS_TABLE,
      ...(hasUnprefixedKeys ? [REDIS_UNPREFIXED_KEYS_TABLE] : []),
      ...[...prefixedNames].sort((left, right) => left.localeCompare(right)),
    ];
    const objects: TableInfoList = names.map((name) => ({
      schema: "",
      name,
      type: "table",
    }));
    if (truncated) objects.truncated = true;
    if (omittedBinaryKeys) objects.omittedBinaryKeys = true;
    return objects;
  }

  async describeTable(
    database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    const sampled = await this.describeSampledColumns(database, table);
    const columns: ColumnMeta[] & { omittedBinaryKeys?: boolean } = sampled.map(
      (column) => ({
        name: column.name,
        type: column.nativeType,
        nullable: column.nullable,
        defaultValue: undefined,
        ...(column.isReadOnly ? { isReadOnly: true } : {}),
        isPrimaryKey: column.isPrimaryKey,
        primaryKeyOrdinal: column.primaryKeyOrdinal,
        isForeignKey: false,
      }),
    );
    if (sampled.omittedBinaryKeys) columns.omittedBinaryKeys = true;
    return columns;
  }

  /**
   * Sampled from the keys whose names are valid UTF-8; `omittedBinaryKeys`
   * says the sample left others out.
   */
  async describeColumns(
    database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnTypeMetaList> {
    return this.describeSampledColumns(database, table);
  }

  // Only the value column's category and type label come from the sample.
  async describeColumnsWithoutSamples(
    database: string,
  ): Promise<ColumnTypeMeta[]> {
    await this.getDatabaseClient(database);
    return this.inferRedisColumns([]);
  }

  async describeFilterColumns(
    database: string,
    _schema: string,
    table: string,
    filters: readonly FilterExpression[],
    hasCachedSample: boolean,
  ): Promise<ColumnTypeMeta[] | undefined> {
    assertRedisValueRangeOperands(filters);
    const keys = redisKeyLookupCandidates(
      table,
      filters,
      REDIS_READ_BUDGET.maxValueReads,
    );
    if (
      !keys &&
      (hasCachedSample || filters.every(({ column }) => column === "value"))
    ) {
      return undefined;
    }
    const context = getMetadataContext();
    const baseClient = await this.getDatabaseClient(database, context?.signal);
    const client = context?.signal
      ? baseClient.withAbortSignal(context.signal)
      : baseClient;
    const sampleKeys = keys ?? [];
    if (!keys) {
      const sampleLimit = 200;
      // SCAN's COUNT is only a hint. Pipeline bounded windows of TYPE/TTL
      // from each reply, stopping as soon as the eligible sample is full.
      await this.scanTableKeys(
        client,
        table,
        REDIS_READ_BUDGET.maxValueReads,
        false,
        context,
        async (batch) => {
          for (let offset = 0; offset < batch.length; offset += sampleLimit) {
            const eligible = this.rowsStillMatching(
              await this.readRowMetadata(
                baseClient,
                batch.slice(offset, offset + sampleLimit),
                context,
                true,
              ),
              filters,
            );
            for (const { row } of eligible) {
              sampleKeys.push(String(row.key));
              if (sampleKeys.length === sampleLimit) return true;
            }
          }
          return false;
        },
        // A sample for the column metadata: the page read reports them.
        () => undefined,
      );
    }
    const rows = this.rowsStillMatching(
      await this.readRowsForKeys(client, sampleKeys, context, { filters }),
      filters,
    );
    const columns = this.inferRedisColumns(rows);
    const ranges = filters.filter(isRedisValueRange);
    if (
      ranges.length > 0 &&
      !rows.some(
        ({ row }) =>
          row.value != null && !isRedisOversizedValueSnapshot(row.value),
      )
    ) {
      // There is no comparison category to validate yet. Let the page read
      // decide from its loaded values, or return an empty page.
      return columns.map((column) =>
        column.name === "value"
          ? {
              ...column,
              category: "other",
              filterOperators: [
                ...new Set([
                  ...column.filterOperators,
                  ...ranges.map(({ operator }) => operator),
                ]),
              ],
            }
          : column,
      );
    }
    return columns;
  }

  async getIndexes(): Promise<IndexMeta[]> {
    return [];
  }

  async getForeignKeys(): Promise<ForeignKeyMeta[]> {
    return [];
  }

  async getConstraints(): Promise<TableConstraintMeta[]> {
    return [];
  }

  async getTriggers(): Promise<TriggerMeta[] | null> {
    return null;
  }

  async getConstraintDDL(): Promise<string> {
    unsupported("Redis constraints DDL");
  }

  async getIndexDDL(): Promise<string> {
    unsupported("Redis index DDL");
  }

  async getTriggerDDL(): Promise<string> {
    unsupported("Redis trigger DDL");
  }

  async getCreateTableDDL(): Promise<string> {
    unsupported("Redis DDL");
  }

  async getObjectDefinition(): Promise<string | null> {
    return null;
  }

  async getRoutineDefinition(
    _database?: string,
    _schema?: string,
    _name?: string,
    _kind?: "function" | "procedure",
    _routineIdentity?: string,
  ): Promise<string> {
    unsupported("Redis routine definition");
  }

  query(
    sql: string,
    _params?: unknown[],
    options?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    return this.executeQuery(sql, options, options?.signal);
  }

  private async executeQuery(
    sql: string,
    options?: QueryExecutionOptions,
    signal?: AbortSignal,
  ): Promise<QueryResult> {
    // The script is split and tokenized before its first command is sent:
    // an error here sent nothing, so the run's outcome is known.
    let statements: ReturnType<typeof splitRedisStatements>;
    let commands: ReturnType<typeof tokenizeRedisCommand>[];
    try {
      statements = splitRedisStatements(sql.trim());
      commands = statements.map(tokenizeRedisCommand);
    } catch (error) {
      throw markQueryNotSent(error);
    }
    if (statements.length === 0) {
      return {
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
      };
    }

    const startedAt = Date.now();
    const results: unknown[] = [];
    // The replies as received, for what a write report can tell from them.
    const rawReplies: unknown[] = [];
    const abort = new AbortController();
    const externalSignal = signal ?? options?.signal;
    const querySignal = externalSignal
      ? AbortSignal.any([externalSignal, abort.signal])
      : abort.signal;
    const epoch = this.epoch;
    if (options?.requestToken !== undefined)
      this.queries.set(options.requestToken, abort);
    let entry: RedisClientEntry | undefined;
    let onAbort: (() => void) | undefined;
    let dispatched = false;
    try {
      querySignal.throwIfAborted();
      this.requireClient();
      if (
        options?.database ||
        options?.ownSession === true ||
        options?.requestToken !== undefined ||
        externalSignal !== undefined ||
        commands.some(([command]) =>
          REDIS_CONNECTION_RESETTING_COMMANDS.has(
            String(command ?? "").toUpperCase(),
          ),
        )
      ) {
        // Confirmed scripts must never resume on a new socket: SELECT,
        // MULTI and other session state would have been lost.
        entry = this.openClient(
          this.resolveDbIndex(options?.database),
          options?.ownSession === true,
        );
        const owned = entry;
        onAbort = () => {
          this.cancelClientEntry(owned, querySignal.reason);
        };
        querySignal.addEventListener("abort", onAbort, { once: true });
      }
      const baseClient = entry
        ? await this.waitForResult(entry.promise, querySignal)
        : this.requireClient();
      const client =
        options?.requestToken !== undefined || externalSignal
          ? baseClient.withAbortSignal(querySignal)
          : baseClient;
      let partialError: string | undefined;
      let partialErrorReportedByServer = false;
      let cancelledRead = false;
      let failedStatement: number | undefined;
      let rejectedWriteReport: QueryWriteReport | undefined;
      let rejectedError: ErrorReply | undefined;
      let multiIndex: number | undefined;
      let lossyMapKeys = false;
      const closedTransactions: RedisClosedTransaction[] = [];
      for (const [index, parts] of commands.entries()) {
        const statement = `statement ${index + 1} of ${commands.length}`;
        const [command, ...args] = parts;
        const commandName = String(command ?? "").toUpperCase();
        const closesTransaction =
          commandName === "EXEC" || commandName === "DISCARD";
        const progress = (failure: "notRun" | "rejected" | "unknown") => {
          const earlier = redisCompletedEffects(
            commands,
            rawReplies,
            closedTransactions,
            multiIndex ?? index,
          );
          return describeRedisScriptProgress(
            statement,
            index,
            commands.length,
            multiIndex,
            closedTransactions,
            failure,
            commandName === "EXEC",
            earlier.changed || earlier.possible,
          );
        };
        try {
          querySignal.throwIfAborted();
          if (epoch !== this.epoch)
            throw new Error("Redis query was cancelled by disconnect.");
        } catch (error) {
          if (results.length === 0) throw error;
          cancelledRead = !commands.slice(0, index).some(redisCommandMayWrite);
          rejectedWriteReport = describeRedisInterruptedScript(
            commands,
            rawReplies,
            closedTransactions,
            index,
            multiIndex,
            false,
          );
          partialError = cancelledRead
            ? `Redis script was cancelled before ${statement}. It only read data, so it changed nothing.${index + 1 < commands.length ? " This and later statements were not run." : ""}`
            : `Redis script was cancelled before ${statement}.${options?.retainScriptFailure && rejectedWriteReport ? "" : ` ${progress("notRun")}`}`.trimEnd();
          break;
        }
        const userKeyedMap = REDIS_USER_KEYED_MAP_COMMANDS.has(commandName);
        let result: unknown;
        try {
          dispatched = true;
          result = await this.waitForResult(
            client.sendCommand(
              [
                typeof command === "string" ? command.toUpperCase() : command,
                ...args,
              ],
              {
                typeMapping: {
                  [RESP_TYPES.SIMPLE_STRING]: Buffer,
                  [RESP_TYPES.BLOB_STRING]: Buffer,
                  [RESP_TYPES.VERBATIM_STRING]: Buffer,
                  [RESP_TYPES.DOUBLE]: String,
                  // node-redis supports String, but not BigInt, for RESP NUMBER.
                  [RESP_TYPES.NUMBER]: String,
                  [RESP_TYPES.BIG_NUMBER]: String,
                  [RESP_TYPES.MAP]: userKeyedMap ? Array : Map,
                },
              },
            ),
            querySignal,
          );
        } catch (error) {
          if (
            results.length === 0 &&
            !(
              (options?.ownSession ||
                (options?.retainScriptFailure && commands.length > 1)) &&
              error instanceof ErrorReply
            )
          ) {
            throw error;
          }
          if (error instanceof ErrorReply) {
            rejectedError = error;
            rejectedWriteReport = describeRedisRejectedCommand(
              commands,
              rawReplies,
              closedTransactions,
              index,
              multiIndex,
              error,
              !options?.retainScriptFailure,
            );
            partialError = `Redis ${statement} failed: ${stripTrailingPeriod(error.message)}.${options?.retainScriptFailure ? "" : ` ${progress("rejected")}`}`;
            partialError = partialError.trimEnd();
            partialErrorReportedByServer = true;
            failedStatement = index + 1;
            results.push(formatRedisReplyValue(error));
            // Only EXECABORT ends MULTI; other rejected EXEC/DISCARD calls
            // (arity errors) leave it open, so the cleanup DISCARD must run.
            if (commandName === "EXEC" && error.message.startsWith("EXECABORT"))
              multiIndex = undefined;
          } else {
            const cancelled = querySignal.aborted || epoch !== this.epoch;
            const failure = cancelled
              ? "was cancelled"
              : `failed: ${stripTrailingPeriod(error instanceof Error ? error.message : String(error))}`;
            cancelledRead =
              cancelled &&
              !commands.slice(0, index + 1).some(redisCommandMayWrite);
            rejectedWriteReport = describeRedisInterruptedScript(
              commands,
              rawReplies,
              closedTransactions,
              index,
              multiIndex,
              true,
            );
            partialError = cancelledRead
              ? `Redis ${statement} was cancelled. It only read data, so it changed nothing.${index + 1 < commands.length ? " Later statements were not run." : ""}`
              : `Redis ${statement} ${failure}.${options?.retainScriptFailure && rejectedWriteReport ? "" : ` ${progress("unknown")}`}`.trimEnd();
          }
          break;
        }
        lossyMapKeys ||= hasLossyRedisMapKey(result);
        rawReplies.push(result);
        results.push(
          userKeyedMap
            ? formatRedisUserKeyedMapReply(result)
            : formatRedisReplyValue(result),
        );
        if (closesTransaction && multiIndex !== undefined) {
          closedTransactions.push({
            multiIndex,
            closeIndex: index,
            outcome:
              commandName === "DISCARD"
                ? "discarded"
                : result === null
                  ? "watchAborted"
                  : Array.isArray(result) &&
                      result.some((reply) => reply instanceof ErrorReply)
                    ? "partial"
                    : "applied",
          });
          multiIndex = undefined;
        } else if (commandName === "RESET" || commandName === "QUIT") {
          // Neither is queued inside MULTI; both end the transaction at once.
          if (multiIndex !== undefined)
            closedTransactions.push({
              multiIndex,
              closeIndex: index,
              outcome: commandName === "RESET" ? "reset" : "quit",
            });
          multiIndex = undefined;
        } else if (commandName === "MULTI" && multiIndex === undefined)
          multiIndex = index;
      }
      if (!partialError && multiIndex !== undefined) {
        closedTransactions.push({
          multiIndex,
          closeIndex: commands.length - 1,
          outcome: "unclosed",
        });
      }
      if (!entry && multiIndex !== undefined && epoch === this.epoch) {
        void baseClient.sendCommand(["DISCARD"]).catch((error: unknown) => {
          logger.error("Redis DISCARD after interrupted script failed", error);
        });
      }
      const queryValue = statements.length === 1 ? results[0] : results;
      const row = flattenRootRecord(
        statements.length === 1
          ? { result: queryValue }
          : { results: queryValue },
      );
      const columns = Object.keys(row);
      // If execution stopped early, partialError already includes the
      // completed transaction outcomes. Otherwise all replies are available.
      const warnings = [
        ...(partialError
          ? []
          : closedTransactions.flatMap(
              (transaction) =>
                describeRedisTransactionWarning(transaction) ?? [],
            )),
        ...(lossyMapKeys
          ? [
              "A map reply has field names that are not valid UTF-8; they are shown with U+FFFD replacement characters and do not match the stored bytes. Run HGETALL or HSCAN as its own statement to see them as RedisBinary(0x...).",
            ]
          : []),
      ];
      const writeReport = partialError
        ? rejectedWriteReport
        : describeRedisWriteReport(commands, rawReplies, closedTransactions);
      const queryResult: QueryResult = {
        columns,
        columnMeta: [
          {
            category:
              queryValue !== null && typeof queryValue === "object"
                ? "json"
                : null,
          },
        ],
        rows: [this.mapRowToQueryRow(row, columns)],
        rowCount: 1,
        executionTimeMs: Date.now() - startedAt,
        ...(partialError ? { error: partialError } : {}),
        ...(cancelledRead ? { cancelledRead: true } : {}),
        ...(partialError && partialErrorReportedByServer
          ? {
              serverReportedError: true,
              ...(failedStatement !== undefined
                ? {
                    failedStatement: {
                      number: failedStatement,
                      of: commands.length,
                    },
                  }
                : {}),
            }
          : {}),
        ...(warnings.length > 0 ? { warnings } : {}),
        ...(writeReport ? { writeReport } : {}),
      };
      // The replies of the commands that completed: a script that stopped
      // part-way keeps those before the failure, never the error reply.
      withRedisStatementReplies(
        queryResult,
        results
          .slice(0, rawReplies.length)
          .map((reply, index) => ({ command: commands[index], reply })),
      );
      return withReportedQueryError(queryResult, rejectedError);
    } catch (error) {
      throw dispatched ? error : markQueryNotSent(error);
    } finally {
      if (onAbort) querySignal.removeEventListener("abort", onAbort);
      if (
        options?.requestToken !== undefined &&
        this.queries.get(options.requestToken) === abort
      ) {
        this.queries.delete(options.requestToken);
      }
      if (entry) {
        this.cancelClientEntry(entry);
      }
    }
  }

  cancelCurrentOperation(context?: OperationCancellationContext): void {
    if (context?.requestToken !== undefined)
      this.queries.get(context.requestToken)?.abort();
  }

  async readTablePage(
    request: DriverTablePageRequest,
  ): Promise<DriverTablePageResult> {
    const startTime = performance.now();
    const scope =
      request.observeNoSqlDelete && !request.omitRowIdentity
        ? {
            client: this.requireClient(),
            database: this.resolveDbIndex(request.database),
            table: request.table,
          }
        : undefined;
    const observations = (rows: Record<string, unknown>[]) => {
      if (!scope || scope.client !== this.client) return {};
      let remaining = 4 * 1024 * 1024;
      return {
        noSqlDeleteObservations: rows.map((row) => {
          const observation = this.observedDeleteRows.get(row);
          const state =
            observation && this.deleteObservationStates.get(observation);
          if (!state) return null;
          const cost =
            4 * (state.bytes.length + (state.visibleHash?.length ?? 0)) +
            Buffer.byteLength(state.key) +
            REDIS_COMPARE_DELETE.length;
          if (cost > remaining) return null;
          remaining -= cost;
          return observation;
        }),
      };
    };
    const plan = await this.planTablePage(request, scope);
    if ("rows" in plan) {
      return {
        columns: plan.columns,
        rows: plan.rows,
        ...observations(plan.rows),
        totalCount: request.skipCount ? 0 : plan.totalCount,
        ...(plan.omittedBinaryKeys ? { omittedBinaryKeys: true } : {}),
        executionTimeMs: Math.round(performance.now() - startTime),
      };
    }
    const read = await this.readRowsForKeys(plan.client, plan.keys, request, {
      deleteReadScope: scope,
    });
    throwIfQueryCancelled(request);
    const rows = this.rowsStillMatching(read, request.filters);
    const pageRows = rows.map((entry) => entry.row);
    return {
      columns: this.inferRedisColumns(rows),
      rows: pageRows,
      ...observations(pageRows),
      totalCount: request.skipCount
        ? 0
        : plan.totalCount - (read.length - rows.length),
      ...(plan.omittedBinaryKeys ? { omittedBinaryKeys: true } : {}),
      executionTimeMs: Math.round(performance.now() - startTime),
    };
  }

  async *readTablePageChunks(
    request: DriverTablePageRequest,
  ): AsyncGenerator<DriverTableExportChunk> {
    const plan = await this.planTablePage(request);
    if ("rows" in plan) {
      yield { columns: plan.columns, rows: plan.rows };
      return;
    }
    yield* this.readPlannedKeyChunks(plan.client, plan.keys, request);
  }

  async *exportTableChunks(
    request: DriverTableExportRequest,
    signal?: AbortSignal,
  ): AsyncGenerator<DriverTableExportChunk> {
    const pageRequest: DriverTablePageRequest = {
      ...request,
      filters: request.filters ?? [],
      sort: request.sort ?? null,
      page: 1,
      pageSize: REDIS_READ_BUDGET.maxScanKeys,
      skipCount: true,
      signal,
    };
    const plan = await this.planTablePage(pageRequest);
    const size = Math.max(1, request.chunkSize);
    // A short or empty emitted chunk says nothing about how many planned
    // keys remain. Traverse this plan once, independently of emitted rows.
    if ("rows" in plan) {
      if (plan.rows.length === 0) {
        yield { columns: plan.columns, rows: [] };
      }
      for (let i = 0; i < plan.rows.length; i += size) {
        throwIfQueryCancelled(pageRequest);
        yield { columns: plan.columns, rows: plan.rows.slice(i, i + size) };
      }
    } else if (plan.keys.length === 0) {
      yield { columns: this.inferRedisColumns([]), rows: [] };
    } else {
      let emitted = false;
      for (let i = 0; i < plan.keys.length; i += size) {
        for await (const chunk of this.readPlannedKeyChunks(
          plan.client,
          plan.keys.slice(i, i + size),
          pageRequest,
        )) {
          if (chunk.rows.length === 0) continue;
          emitted = true;
          yield chunk;
        }
      }
      if (!emitted) yield { columns: this.inferRedisColumns([]), rows: [] };
    }
  }

  private async *readPlannedKeyChunks(
    client: RedisClient,
    keys: readonly string[],
    request: DriverTablePageRequest,
  ): AsyncGenerator<DriverTableExportChunk> {
    if (keys.length === 0) {
      yield { columns: this.inferRedisColumns([]), rows: [] };
      return;
    }
    const metadata = new Map<string, RedisKeyMetadata>();
    const held = new Map<string, RedisSampleRow>();
    let heldBytes = 0;
    let columns: ColumnTypeMeta[] | undefined;
    let start = 0;
    while (start < keys.length) {
      const pending = keys.slice(start).filter((key) => !held.has(key));
      const rows = await this.readRowsForKeys(client, pending, request, {
        metadata,
        initialBytes: heldBytes,
        stopWhenBudgetSpent: true,
      });
      throwIfQueryCancelled(request);
      columns ??= this.inferRedisColumns(rows);
      rows.forEach((entry, index) => {
        if (isRedisNotLoadedValueSnapshot(entry.row.value)) return;
        held.set(pending[index], entry);
        heldBytes += redisRowValueBytes(entry.row.value);
      });
      let end = start;
      while (end < keys.length && held.has(keys[end])) end += 1;
      if (end === start) {
        held.clear();
        const [single] = await this.readRowsForKeys(
          client,
          [keys[start]],
          request,
          { metadata },
        );
        throwIfQueryCancelled(request);
        held.set(keys[start], single);
        heldBytes = redisRowValueBytes(single.row.value);
        end = start + 1;
      }
      const ready = keys.slice(start, end).map((key) => {
        const entry = held.get(key) as RedisSampleRow;
        held.delete(key);
        heldBytes -= redisRowValueBytes(entry.row.value);
        return entry;
      });
      yield {
        columns,
        rows: this.rowsStillMatching(ready, request.filters).map(
          (entry) => entry.row,
        ),
      };
      start = end;
    }
  }

  private async planTablePage(
    request: DriverTablePageRequest,
    deleteReadScope?: RedisDeleteReadScope,
  ): Promise<
    (
      | { client: RedisClient; keys: string[]; totalCount: number }
      | {
          columns: ColumnTypeMeta[];
          rows: Record<string, unknown>[];
          totalCount: number;
        }
    ) & { omittedBinaryKeys?: boolean }
  > {
    throwIfQueryCancelled(request);
    assertRedisValueRangeOperands(
      request.filters,
      request.filterColumns?.find((column) => column.name === "value")
        ?.category,
    );
    const baseClient = await this.getDatabaseClient(
      request.database,
      request.signal,
    );
    throwIfQueryCancelled(request);
    const client = request.signal
      ? baseClient.withAbortSignal(request.signal)
      : baseClient;
    // A read without row identities (MCP) is never edited: it leaves out
    // keys whose names are not valid UTF-8 and says so. The Table Viewer
    // refuses the keyspace instead.
    let omittedBinaryKeys = false;
    const onBinaryKey = request.omitRowIdentity
      ? () => {
          omittedBinaryKeys = true;
        }
      : undefined;
    const omitted = () => (omittedBinaryKeys ? { omittedBinaryKeys } : {});
    if (this.canUseKeyOnlyPaging(request)) {
      const offset = Math.max(0, (request.page - 1) * request.pageSize);
      const keys = (
        await this.scanTableKeys(
          client,
          request.table,
          REDIS_READ_BUDGET.maxScanKeys,
          "paging",
          request,
          undefined,
          onBinaryKey,
        )
      ).sort(compareRedisKeys);
      if (request.sort?.direction === "desc") keys.reverse();
      return {
        client,
        keys: keys.slice(offset, offset + request.pageSize),
        totalCount: keys.length,
        ...omitted(),
      };
    }

    const boundedReadLimit = REDIS_READ_BUDGET.maxValueReads;
    const valueQuery =
      request.sort?.column === "value" ||
      request.filters.some((filter) => filter.column === "value");
    const directKeys = redisKeyLookupCandidates(
      request.table,
      request.filters,
      boundedReadLimit,
    );
    if (!valueQuery) {
      const keys = (
        directKeys ??
        (await this.scanTableKeys(
          client,
          request.table,
          boundedReadLimit,
          "filtering",
          request,
          undefined,
          onBinaryKey,
        ))
      ).sort(compareRedisKeys);
      // A key that expired or was deleted after SCAN or that was never there.
      const metadata = (
        await this.readRowMetadata(client, keys, request)
      ).filter((entry) => entry.redisType !== "none");
      const metadataRows = metadata.map((entry) => entry.row);
      const filtered = applyFilters(
        metadataRows,
        request.filters,
        this.inferRedisColumns(metadata),
        undefined,
        undefined,
        redisTypeColumnMatches,
      );
      const sorted = applySort(
        filtered,
        request.sort,
        this.inferRedisColumns(metadata),
      );
      return {
        client,
        keys: pageRows(sorted, request.page, request.pageSize).map((row) =>
          String(row.key),
        ),
        totalCount: sorted.length,
        ...omitted(),
      };
    }
    // eq or in on key names the only keys a row can have: their values
    // decide the comparison, as the scanned keys' values do otherwise.
    const keys = (
      directKeys ??
      (await this.scanTableKeys(
        client,
        request.table,
        boundedReadLimit,
        "filtering",
        request,
        undefined,
        onBinaryKey,
      ))
    ).sort(compareRedisKeys);
    const rows = this.rowsStillMatching(
      await this.readRowsForKeys(client, keys, request, {
        deleteReadScope,
        filters: request.filters,
      }),
      request.filters,
    );
    const displayToOriginal = new Map(
      rows.map((entry) => [redisComparisonRow(entry.row), entry.row]),
    );
    const omittedValueRow = rows.find((entry) =>
      isRedisOversizedValueSnapshot(entry.row.value),
    );
    if (omittedValueRow) {
      const reason = isRedisUnavailableValueSnapshot(omittedValueRow.row.value)
        ? "could not be loaded safely"
        : `has a value beyond the table viewer read limit (${REDIS_READ_BUDGET.maxValueEntries} entries or ${REDIS_READ_BUDGET.maxValueBytes} bytes per value, ${REDIS_READ_BUDGET.maxTotalValueBytes} bytes per read)`;
      // The key is stored data: an MCP client gets the text without it.
      throw markRequestRefusal(
        new Error(
          `Redis key '${String(omittedValueRow.row.key)}' ${reason}, so filtering or sorting by value is unavailable. Exclude the key with a key, type, or TTL filter, narrow the keyspace, or remove value filters and sorting.`,
        ),
        "A value in this keyspace cannot be loaded for filtering or sorting by value. Exclude its key with a key, type, or TTL filter, narrow the table, or remove value filters and sorting.",
      );
    }
    const rowRecords = [...displayToOriginal.keys()];
    const columns = this.inferRedisColumns(rows);
    const comparisonColumns = this.redisValueRangeColumns(
      columns,
      rowRecords,
      request,
    );
    const filtered = applyFilters(
      rowRecords,
      request.filters,
      comparisonColumns,
      undefined,
      undefined,
      redisTypeColumnMatches,
    );
    const sorted = applySort(filtered, request.sort, comparisonColumns);
    const paged = pageRows(sorted, request.page, request.pageSize);
    return {
      columns,
      rows: paged.map((row) => displayToOriginal.get(row) ?? row),
      totalCount: sorted.length,
      ...omitted(),
    };
  }

  // A range filter on value compares as the type the value column had when
  // the filter was validated (else as the values read have), and only when
  // every row the other filters leave has a value of that type: a number
  // range never becomes a text comparison.
  private redisValueRangeColumns(
    columns: ColumnTypeMeta[],
    rows: readonly Record<string, unknown>[],
    request: DriverTablePageRequest,
  ): ColumnTypeMeta[] {
    const ranges = request.filters.filter(isRedisValueRange);
    const validatedCategory = request.filterColumns?.find(
      (column) => column.name === "value",
    )?.category;
    if (ranges.length === 0 || rows.length === 0) return columns;
    const category =
      validatedCategory && validatedCategory !== "other"
        ? validatedCategory
        : columns.find((column) => column.name === "value")?.category;
    const candidates = applyFilters(
      rows,
      request.filters.filter((filter) => !isRedisValueRange(filter)),
      columns,
      undefined,
      undefined,
      redisTypeColumnMatches,
    );
    if (
      !category ||
      !isRangeCategory(category) ||
      candidates.some(
        (row) => row.value != null && !isComparableAs(category, row.value),
      )
    ) {
      throw markRequestRefusal(
        new Error(
          category && isRangeCategory(category)
            ? `[RapiDB Filter] Column value compares ${ranges.map((filter) => filter.operator).join(" and ")} as ${category} values, and a value in this keyspace is not one (the column's type comes from a sample of values). Filter by key, type or TTL, or narrow the table.`
            : `[RapiDB Filter] Column value holds values that are not all numbers or dates, so it cannot compare ${ranges.map((filter) => filter.operator).join(" and ")}. Filter by key, type or TTL, or narrow the table.`,
        ),
      );
    }
    assertRedisValueRangeOperands(ranges, category);
    return columns.map((column) =>
      column.name === "value" ? { ...column, category } : column,
    );
  }

  // A key read after planning can have expired, been deleted or changed:
  // only rows that still exist and still pass the key, type and TTL filters.
  private rowsStillMatching(
    rows: readonly RedisSampleRow[],
    filters: readonly FilterExpression[],
  ): RedisSampleRow[] {
    const live = rows.filter((entry) => entry.redisType !== "none");
    const checks = filters.filter((filter) => filter.column !== "value");
    if (checks.length === 0) return live;
    const matching = new Set(
      applyFilters(
        live.map((entry) => entry.row),
        checks,
        this.inferRedisColumns(live),
        undefined,
        undefined,
        redisTypeColumnMatches,
      ),
    );
    return live.filter((entry) => matching.has(entry.row));
  }

  private canUseKeyOnlyPaging(request: DriverTablePageRequest): boolean {
    if (request.filters.length > 0) {
      return false;
    }

    if (!request.sort) {
      return true;
    }

    return request.sort.column === "key";
  }

  async updateRows(
    request: DriverUpdateRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    context?.signal.throwIfAborted();
    const baseClient = await this.getDatabaseClient(
      request.database,
      context?.signal,
    );
    const client = context
      ? baseClient.withAbortSignal(context.signal)
      : baseClient;
    let affectedRows = 0;
    const updateRowOutcomes: DriverUpdateRowOutcome[] = [];
    for (const [rowIndex, update] of request.updates.entries()) {
      let writeMayHaveApplied = false;
      try {
        context?.signal.throwIfAborted();
        const sourceKey = this.resolveStoredKey(update.primaryKeys.key);
        if (sourceKey === null) {
          updateRowOutcomes.push({ rowIndex, status: "not_applied" });
          continue;
        }

        const hasKeyChange = Object.hasOwn(update.changes, "key");
        const targetKey = hasKeyChange
          ? this.resolveStoredKey(update.changes.key)
          : sourceKey;
        if (targetKey === null) {
          throw new Error("Redis key updates require a string 'key' value.");
        }

        const keyChanged = sourceKey !== targetKey;

        const hasValueChange =
          Object.hasOwn(update.changes, "value") ||
          Object.hasOwn(update.changes, "json") ||
          Object.hasOwn(update.changes, "text");
        const hasTtlChange = Object.hasOwn(update.changes, "ttl");
        if (!keyChanged && !hasValueChange && !hasTtlChange) {
          updateRowOutcomes.push({ rowIndex, status: "not_applied" });
          continue;
        }

        const observedType =
          typeof update.originalValues?.type === "string"
            ? update.originalValues.type
            : undefined;
        const liveType = await client.type(sourceKey);
        const currentType = observedType ?? liveType;
        if (currentType === "stream" && hasValueChange) {
          throw new Error(
            "Redis stream values are read-only in the table viewer.",
          );
        }
        const originalSnapshot = update.originalValues?.value;
        if (
          hasValueChange &&
          isRedisBinaryCollectionValueSnapshot(originalSnapshot)
        ) {
          throw new Error(
            `Redis ${currentType} values with binary members are read-only in the table viewer. Rename, TTL changes, and deletion remain available.`,
          );
        }
        if (hasValueChange && isRedisNotLoadedValueSnapshot(originalSnapshot)) {
          throw new Error(
            "This Redis value was not loaded because the page reached its total read limit. Reload with a smaller page size or a narrower filter before editing it.",
          );
        }
        if (
          hasValueChange &&
          isRedisUnavailableValueSnapshot(originalSnapshot)
        ) {
          throw new Error(
            "This Redis value was not safely loaded and is read-only in the table viewer. Rename and TTL changes remain available.",
          );
        }
        if (
          hasValueChange &&
          (isRedisOversizedValueSnapshot(originalSnapshot) ||
            (currentType === liveType &&
              this.exceedsRedisValueLimit(
                currentType,
                await this.readRedisValueSize(client, sourceKey, currentType),
              )))
        ) {
          throw new Error(
            "Redis values larger than the table viewer read limit are read-only. Rename, TTL changes, and deletion remain available.",
          );
        }
        if (
          currentType === "string" &&
          currentType === liveType &&
          hasValueChange
        ) {
          const currentBytes = await client
            .withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer })
            .get(sourceKey);
          if (
            Buffer.isBuffer(currentBytes) &&
            !isDisplayableRedisText(currentBytes)
          ) {
            throw new Error(
              "Binary-backed Redis string values are read-only in the table viewer.",
            );
          }
        }
        const value =
          update.changes.value ?? update.changes.json ?? update.changes.text;
        const encodedValue = hasValueChange
          ? this.encodeRedisLuaValue(currentType, value)
          : "null";
        if (hasValueChange) {
          this.assertRedisEditKeepsRenamedKey(
            currentType,
            encodedValue,
            keyChanged,
          );
        }
        const ttlSeconds = hasTtlChange
          ? this.parseRedisTtlInput(update.changes.ttl, "Redis TTL updates")
          : undefined;
        const hasOriginalValue =
          Object.hasOwn(update.originalValues ?? {}, "value") &&
          !isRedisOversizedValueSnapshot(update.originalValues?.value);
        const originalValue = hasOriginalValue
          ? currentType === "string"
            ? isRedisBinaryValueSnapshot(update.originalValues?.value)
              ? Buffer.from(update.originalValues.value.binaryHex, "hex")
              : this.normalizeStoredValue(update.originalValues?.value)
            : this.encodeRedisLuaValue(
                currentType,
                update.originalValues?.value,
                false,
              )
          : "";
        writeMayHaveApplied = true;
        const result = Number(
          await this.sendRedisEdit(client, [
            "EVAL",
            REDIS_ATOMIC_EDIT_SCRIPT,
            "3",
            sourceKey,
            targetKey,
            `${sourceKey}:rapidb-edit:${randomUUID()}`,
            currentType,
            originalValue,
            hasValueChange ? "1" : "0",
            encodedValue,
            ttlSeconds === undefined
              ? "keep"
              : ttlSeconds === null
                ? "persist"
                : "set",
            ttlSeconds === undefined || ttlSeconds === null
              ? "0"
              : String(ttlSeconds),
            hasOriginalValue ? "1" : "0",
            ...(observedType ? [observedType] : []),
          ]),
        );
        if (result === -1) {
          writeMayHaveApplied = false;
          throw new Error(`Redis key '${targetKey}' already exists.`);
        }
        if (result === -2) {
          writeMayHaveApplied = false;
          updateRowOutcomes.push({
            rowIndex,
            status: "not_applied",
            conflict: true,
          });
          throw new Error("Redis key type changed after the row was loaded.");
        }
        if (result === -3) {
          writeMayHaveApplied = false;
          updateRowOutcomes.push({
            rowIndex,
            status: "not_applied",
            conflict: true,
          });
          throw new Error(
            observedType
              ? "Redis value or type changed after the row was loaded."
              : "Redis value changed after the row was loaded.",
          );
        }
        if (result === 1) {
          writeMayHaveApplied = false;
          affectedRows++;
          updateRowOutcomes.push({ rowIndex, status: "applied" });
        } else if (result === 0) {
          writeMayHaveApplied = false;
          updateRowOutcomes.push({
            rowIndex,
            status: "not_applied",
            conflict: true,
          });
        } else {
          updateRowOutcomes.push({ rowIndex, status: "unknown" });
        }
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

  private async sendRedisEdit(
    client: RedisClient,
    args: Array<string | Buffer>,
  ): Promise<unknown> {
    try {
      return await client.sendCommand(args);
    } catch (error) {
      const notApplied =
        error instanceof ErrorReply
          ? REDIS_EDIT_NOT_APPLIED_REPLY.exec(error.message)
          : null;
      if (notApplied) throw new MutationNotExecutedError(notApplied[1], error);
      throw error;
    }
  }

  async insertRow(
    request: DriverInsertRowRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    context?.signal.throwIfAborted();
    const plan = this.buildRedisInsertPlan(request.values);
    const baseClient = await this.getDatabaseClient(
      request.database,
      context?.signal,
    );
    const client = context
      ? baseClient.withAbortSignal(context.signal)
      : baseClient;
    let result: string | null;
    try {
      result = await client[plan.command](...plan.args, plan.options);
    } catch (error) {
      if (error instanceof ErrorReply) {
        throw new MutationNotExecutedError(error.message, error);
      }
      throw error;
    }
    // SET … NX answers nil for a key that exists, and writes nothing.
    if (result === null) {
      throw new MutationNotExecutedError(
        "Redis did not insert the key: it already exists (SET … NX wrote nothing).",
      );
    }

    return { affectedRows: result === "OK" ? 1 : 0 };
  }

  async deleteRows(
    request: DriverDeleteRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    const { keys, baseClient } = await prepareDeleteBatch(
      request.primaryKeyValuesList,
      context,
      async () => ({
        keys: this.resolveDeleteKeys(request.primaryKeyValuesList),
        baseClient: await this.getDatabaseClient(
          request.database,
          context?.signal,
        ),
      }),
    );
    const client = context
      ? baseClient.withAbortSignal(context.signal)
      : baseClient;
    return deleteRowsSequentially(
      request.primaryKeyValuesList,
      context,
      (_entry, index) => async () =>
        (await client.del(keys[index])) > 0 ? "deleted" : "notfound",
    );
  }

  private resolveDeleteKeys(
    identities: readonly Record<string, unknown>[],
  ): string[] {
    return identities.map(({ key }) => {
      const resolved = this.resolveStoredKey(key);
      if (resolved === null)
        throw new Error("Redis delete requires a string key.");
      return resolved;
    });
  }

  private buildRedisDeletePreview(data: {
    primaryKeys?: Record<string, unknown>;
    primaryKeyValuesList?: Array<Record<string, unknown>>;
  }): string[] {
    return this.resolveDeleteKeys(
      data.primaryKeyValuesList ?? (data.primaryKeys ? [data.primaryKeys] : []),
    ).map((key) => formatRedisPreviewCommand("DEL", [key]));
  }

  // The value of a table row with run_query's reversible labels, where it
  // differs from the grid's (see RedisLoadedValue.labelled).
  private readonly tableRowLabelledValues = new WeakMap<
    Record<string, unknown>,
    string
  >();

  /**
   * The value of a row of readTablePage as MCP returns it: with run_query's
   * reversible labels, so that text of the form RedisBinary(0x…) does not
   * look like the bytes it names. Undefined where the row's value already
   * is that (the grid keeps its own representation for its edits).
   */
  tableRowLabelledValue(row: Record<string, unknown>): string | undefined {
    return this.tableRowLabelledValues.get(row);
  }

  private readonly observedDeleteRows = new WeakMap<
    Record<string, unknown>,
    NoSqlDeleteObservation
  >();
  private readonly deleteObservationStates = new WeakMap<
    NoSqlDeleteObservation,
    RedisDeleteState
  >();

  prepareObservedDelete(
    request: DriverDeleteRowsRequest,
    observations: readonly NoSqlDeleteObservation[],
  ): PreparedObservedDelete {
    const owner = this.requireClient();
    const database = this.resolveDbIndex(request.database);
    const reject = () =>
      new MutationNotExecutedError(noSqlDeleteObservationError.redis);
    if (observations.length !== request.primaryKeyValuesList.length)
      throw reject();
    const states = request.primaryKeyValuesList.map((keys, index) => {
      const state = this.deleteObservationStates.get(observations[index]);
      if (
        !state ||
        state.client !== owner ||
        state.database !== database ||
        state.table !== request.table ||
        Object.keys(keys).length !== 1 ||
        state.key !== this.resolveStoredKey(keys.key)
      )
        throw reject();
      return state;
    });
    return {
      previewStatements: states.map(
        ({ key, type, expiry, bytes, visibleHash }) => {
          const binaryArg = (value: Buffer) =>
            `"${value.toString("hex").replace(/../g, "\\x$&")}"`;
          return [
            formatRedisPreviewCommand("EVAL", [
              REDIS_COMPARE_DELETE,
              1,
              key,
              type,
              expiry,
            ]),
            binaryArg(bytes),
            ...(visibleHash ? [binaryArg(visibleHash)] : []),
          ].join(" ");
        },
      ),
      execute: async (context) => {
        const baseClient = await prepareDeleteBatch(
          request.primaryKeyValuesList,
          context,
          async () => {
            if (owner !== this.requireClient()) throw reject();
            const client = await this.getDatabaseClient(
              request.database,
              context?.signal,
            );
            if (owner !== this.requireClient()) throw reject();
            return client;
          },
        );
        const client = context
          ? baseClient.withAbortSignal(context.signal)
          : baseClient;
        return deleteRowsSequentially(
          request.primaryKeyValuesList,
          context,
          (_identity, index) => {
            if (owner !== this.requireClient()) throw reject();
            const { key, type, expiry, bytes, visibleHash } = states[index];
            return async () => {
              try {
                const result = await client.sendCommand<unknown>([
                  "EVAL",
                  REDIS_COMPARE_DELETE,
                  "1",
                  key,
                  type,
                  String(expiry),
                  bytes,
                  ...(visibleHash ? [visibleHash] : []),
                ]);
                return result === 1
                  ? "deleted"
                  : result === 0
                    ? "conflict"
                    : "unknown";
              } catch (error) {
                // DEL is the script's only write and its final operation.
                if (error instanceof ErrorReply) {
                  throw new MutationNotExecutedError(error.message, error);
                }
                throw error;
              }
            };
          },
        );
      },
    };
  }

  buildMutationPreviewStatement(
    operation: "insert" | "update" | "delete",
    _database: string,
    _schema: string,
    _table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      originalValues?: Record<string, unknown>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
  ): string {
    if (operation === "insert") {
      return this.buildRedisInsertPreview(
        this.buildRedisInsertPlan(data.values),
      );
    }
    if (operation === "update") {
      return this.buildRedisUpdatePreview(data);
    }
    return this.buildRedisDeletePreview(data).join("\n");
  }

  async buildMutationPreviewStatements(
    operation: "insert" | "update" | "delete",
    database: string,
    _schema: string,
    _table: string,
    data: {
      primaryKeys?: Record<string, unknown>;
      changes?: Record<string, unknown>;
      originalValues?: Record<string, unknown>;
      values?: Record<string, unknown>;
      primaryKeyValuesList?: Array<Record<string, unknown>>;
    },
  ): Promise<string[]> {
    if (operation === "delete") {
      return this.buildRedisDeletePreview(data);
    }

    if (operation === "insert") {
      return [
        this.buildRedisInsertPreview(this.buildRedisInsertPlan(data.values)),
      ];
    }

    const changes = data.changes ?? {};
    const hasValueChange = ["value", "json", "text"].some((key) =>
      Object.hasOwn(changes, key),
    );
    const sourceKey = this.resolveStoredKey(data.primaryKeys?.key);
    if (sourceKey !== null && hasValueChange) {
      const redisType =
        typeof data.originalValues?.type === "string"
          ? data.originalValues.type
          : await (await this.getDatabaseClient(database)).type(sourceKey);
      if (redisType === "stream") {
        throw new Error(
          "Redis stream values are read-only in the table viewer.",
        );
      }
      this.assertRedisEditKeepsRenamedKey(
        redisType,
        this.encodeRedisLuaValue(
          redisType,
          changes.value ?? changes.json ?? changes.text,
        ),
        typeof changes.key === "string" && changes.key !== sourceKey,
      );
    }
    return [this.buildRedisUpdatePreview(data)];
  }

  // An empty hash, list, set or sorted set deletes the key, so the edit
  // script would delete the source and never create the new name.
  private assertRedisEditKeepsRenamedKey(
    redisType: string,
    encodedValue: string,
    keyChanged: boolean,
  ): void {
    if (
      keyChanged &&
      ["hash", "list", "set", "zset"].includes(redisType) &&
      (encodedValue === "[]" || encodedValue === "{}")
    ) {
      throw new Error(
        "An empty Redis value deletes the key, so it cannot be renamed in the same edit. Delete the row, or rename the key on its own and keep a non-empty value.",
      );
    }
  }

  async runTransaction(
    operations: TransactionOperation[],
    context?: TransactionContext,
    scope?: DatabaseExecutionScope,
  ): Promise<void> {
    if (operations.length > 1) {
      throw new Error(
        "[RapiDB] Redis driver does not support atomic multi-operation transactions. Apply one row at a time.",
      );
    }
    for (const operation of operations) {
      throwIfTransactionCancelled(context);
      if (context)
        await this.executeQuery(operation.sql, scope, context.signal);
      else if (scope) await this.query(operation.sql, operation.params, scope);
      else await this.query(operation.sql, operation.params);
    }
  }

  quoteIdentifier(name: string): string {
    return name;
  }

  qualifiedTableName(
    _database: string,
    _schema: string,
    table: string,
  ): string {
    return table;
  }

  buildPagination(
    offset: number,
    limit: number,
    _paramIndex: number,
  ): PaginationResult {
    return {
      sql: "LIMIT ? OFFSET ?",
      params: [limit, offset],
    };
  }

  buildOrderByDefault(_cols: ColumnTypeMeta[]): string {
    return "ORDER BY key";
  }

  coerceInputValue(value: unknown, _column: ColumnTypeMeta): unknown {
    return value;
  }

  coerceOriginalValue(value: unknown, _column: ColumnTypeMeta): unknown {
    return value;
  }

  formatOutputValue(value: unknown, _column: ColumnTypeMeta): unknown {
    return value;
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
    _operator: never,
    value: string | [string, string] | undefined,
  ) {
    return value;
  }

  buildFilterCondition(
    column: ColumnTypeMeta,
    operator: never,
    value: string | [string, string] | undefined,
    _paramIndex: number,
  ) {
    return {
      sql: `${column.name}:${String(operator)}`,
      params: value === undefined ? [] : Array.isArray(value) ? value : [value],
    };
  }

  buildInsertDefaultValuesSql(qualifiedTableName: string): string {
    return stringifyCommandPayload("redis_insert", {
      table: qualifiedTableName,
    });
  }

  buildInsertValueExpr(_column: ColumnTypeMeta, _paramIndex: number): string {
    return "?";
  }

  buildSetExpr(column: ColumnTypeMeta): string {
    return `${column.name} = ?`;
  }

  materializePreviewSql(sql: string): string {
    return sql;
  }

  private requireClient(): ReturnType<typeof createClient> {
    if (!this.client || !this.connected) {
      throw new Error("Redis is not connected.");
    }
    return this.client;
  }

  private resolveDbIndex(database?: string): number {
    let selected = database?.trim() || this.config.database?.trim();
    if (!selected && this.config.connectionUri) {
      selected = new URL(this.config.connectionUri).pathname.slice(1);
    }
    if (!selected) return 0;
    const match = /^(?:db)?(\d+)$/.exec(selected);
    const index = match ? Number(match[1]) : NaN;
    if (!Number.isSafeInteger(index)) {
      throw new Error(
        `Invalid Redis logical database '${selected}': expected a numeric index or dbN.`,
      );
    }
    return index;
  }

  private readonly metadataClients = new WeakMap<
    object,
    Map<number, RedisClientEntry>
  >();

  private async getDatabaseClient(
    database?: string,
    signal?: AbortSignal,
  ): Promise<RedisClient> {
    this.requireClient();
    const metadata = getMetadataContext();
    if (metadata) {
      const index = this.resolveDbIndex(database);
      let clients = this.metadataClients.get(metadata);
      if (!clients) {
        clients = new Map();
        this.metadataClients.set(metadata, clients);
      }
      let entry = clients.get(index);
      if (!entry) {
        entry = this.openClient(index);
        clients.set(index, entry);
        const owned = entry;
        metadata.cleanups.add(() => {
          this.cancelClientEntry(owned);
        });
      }
      const client = await this.waitForResult(entry.promise, metadata.signal);
      metadata.signal.throwIfAborted();
      return client;
    }
    signal?.throwIfAborted();
    const index = this.resolveDbIndex(database);
    let entry = this.databaseClients.get(index);
    if (!entry) {
      entry = this.openClient(index);
      this.databaseClients.set(index, entry);
      const pending = entry;
      void entry.promise.catch(() => {
        if (this.databaseClients.get(index) === pending)
          this.databaseClients.delete(index);
      });
    }
    return this.waitForResult(entry.promise, signal);
  }

  private async waitForResult<T>(
    promise: Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    if (!signal) return promise;
    signal.throwIfAborted();
    let onAbort: () => void = () => undefined;
    try {
      return await Promise.race([
        promise,
        new Promise<never>((_resolve, reject) => {
          onAbort = () => reject(signal.reason);
          signal.addEventListener("abort", onAbort, { once: true });
        }),
      ]);
    } finally {
      signal.removeEventListener("abort", onAbort);
    }
  }

  private normalizeStoredValue(value: unknown): string {
    if (typeof value === "string") {
      return value;
    }
    if (value === null || value === undefined) {
      return "";
    }
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }

  /** A sample of the table's rows; keys that are not valid UTF-8 are left out. */
  private async readSampleRows(
    client: RedisClient,
    table: string,
    maxRows: number,
  ): Promise<{ rows: RedisSampleRow[]; omittedBinaryKeys: boolean }> {
    const readLimit = Math.min(maxRows, REDIS_READ_BUDGET.maxValueReads);
    let omittedBinaryKeys = false;
    const keys = (
      await this.scanTableKeys(
        client,
        table,
        readLimit,
        false,
        undefined,
        undefined,
        () => {
          omittedBinaryKeys = true;
        },
      )
    ).sort(compareRedisKeys);
    return {
      rows: await this.readRowsForKeys(client, keys),
      omittedBinaryKeys,
    };
  }

  private async describeSampledColumns(
    database: string,
    table: string,
  ): Promise<ColumnTypeMetaList> {
    const { rows, omittedBinaryKeys } = await this.readSampleRows(
      await this.getDatabaseClient(database),
      table,
      200,
    );
    const columns: ColumnTypeMetaList = this.inferRedisColumns(rows);
    if (omittedBinaryKeys) columns.omittedBinaryKeys = true;
    return columns;
  }

  /**
   * With `onBinaryKey`, keys whose names are not valid UTF-8 are left out
   * and reported to it; without it, such a key fails the whole scan.
   */
  private async scanTableKeys(
    client: RedisClient,
    table: string,
    limit: number,
    failOnTruncation: RedisKeyLimitPurpose | false = false,
    context?: QueryExecutionOptions,
    stopAfterBatch?: (keys: readonly string[]) => Promise<boolean>,
    onBinaryKey?: () => void,
  ): Promise<string[]> {
    return this.scanKeys(
      client,
      redisKeyspacePattern(table),
      limit,
      failOnTruncation,
      context,
      {
        ...(isRedisUnprefixedKeysTable(table)
          ? { matches: (bytes: Buffer) => !bytes.includes(0x3a) }
          : {}),
        stopAfterBatch,
        ...(onBinaryKey ? { skipBinaryKeys: true, onBinaryKey } : {}),
      },
    );
  }

  private async readRowsForKeys(
    client: RedisClient,
    keys: readonly string[],
    context?: QueryExecutionOptions,
    options: {
      metadata?: Map<string, RedisKeyMetadata>;
      initialBytes?: number;
      stopWhenBudgetSpent?: boolean;
      deleteReadScope?: RedisDeleteReadScope;
      filters?: readonly FilterExpression[];
    } = {},
  ): Promise<RedisSampleRow[]> {
    const read = async <T>(operation: () => Promise<T>): Promise<T> => {
      throwIfQueryCancelled(context);
      const result = await this.waitForResult(operation(), context?.signal);
      throwIfQueryCancelled(context);
      return result;
    };
    const { maxTotalValueBytes } = REDIS_READ_BUDGET;
    let spentBytes = options.initialBytes ?? 0;
    let inFlightReads = 0;
    let budgetSpent = false;
    const budgetWaiters: Array<() => void> = [];
    const metadataFilters =
      options.filters?.filter((filter) => filter.column !== "value") ?? [];
    const metadataColumns = this.inferRedisColumns([]);
    return pMapWithLimit(
      [...keys],
      REDIS_READ_BUDGET.parallelValueReads,
      async (key) => {
        let metadata = options.metadata?.get(key);
        if (!metadata) {
          const observedType = await read(() => client.type(key));
          const ttl =
            typeof client.ttl === "function"
              ? await read(() => client.ttl(key))
              : -1;
          const type = ttl === -2 ? "none" : observedType;
          const row = { key, value: null, ttl: ttl >= 0 ? ttl : null, type };
          if (
            type === "none" ||
            (metadataFilters.length > 0 &&
              applyFilters(
                [row],
                metadataFilters,
                metadataColumns,
                undefined,
                undefined,
                redisTypeColumnMatches,
              ).length === 0)
          ) {
            return { redisType: type, row };
          }
          const size = await read(() =>
            this.readRedisValueSize(client, key, type).catch(
              (error: unknown) => {
                if (error instanceof ErrorReply) return undefined;
                throw error;
              },
            ),
          );
          metadata = { type, size, ttl };
          options.metadata?.set(key, metadata);
        }
        const { type, size, ttl } = metadata;
        const loadedRow = (
          value: unknown,
          currentTtl = ttl,
        ): RedisSampleRow => {
          const currentType = currentTtl === -2 ? "none" : type;
          return {
            redisType: currentType,
            row: {
              key,
              value,
              ttl: currentTtl >= 0 ? currentTtl : null,
              type: currentType,
            },
          };
        };
        if (type === "none") return loadedRow(null);
        const isString = type === "string";
        const canReadCompact = ["hash", "list", "set", "zset"].includes(type);
        if (size !== undefined && this.exceedsRedisValueLimit(type, size)) {
          return loadedRow(redisOversizedValueSnapshot(type, size));
        }
        if (!isString && !canReadCompact) {
          return loadedRow(
            redisUnavailableValueSnapshot(type, "no byte-bounded read"),
          );
        }
        if (size === undefined || !Number.isSafeInteger(size) || size < 0) {
          return loadedRow(
            redisUnavailableValueSnapshot(
              type,
              "bounded read denied or unsupported",
            ),
          );
        }

        // GETRANGE's inclusive end allows exactly size+1 bytes, not a guess
        // about the size when Redis runs the command. Reserve raw bytes and
        // worst-case display + hex before dispatch; include any retained proof.
        const reserved = isString
          ? 5 * size + 2 * "RedisBinary(0x)".length + 1
          : REDIS_COLLECTION_READ_RESERVATION;
        const stopped = () => options.stopWhenBudgetSpent && budgetSpent;
        while (
          !stopped() &&
          spentBytes + reserved > maxTotalValueBytes &&
          inFlightReads > 0
        ) {
          await new Promise<void>((resolve) => budgetWaiters.push(resolve));
          throwIfQueryCancelled(context);
        }
        if (stopped() || spentBytes + reserved > maxTotalValueBytes) {
          budgetSpent = true;
          return loadedRow(
            redisOversizedValueSnapshot(type, size, undefined, true),
          );
        }

        spentBytes += reserved;
        inFlightReads += 1;
        try {
          const {
            value,
            labelled,
            ttl: currentTtl,
            deleteState,
          } = await this.readBoundedRedisValue(
            client,
            key,
            type,
            size,
            ttl,
            options.deleteReadScope,
            context,
          );
          throwIfQueryCancelled(context);
          const result = loadedRow(value, currentTtl);
          spentBytes += redisRowValueBytes(value);
          if (labelled !== undefined) {
            this.tableRowLabelledValues.set(result.row, labelled);
            spentBytes += Buffer.byteLength(labelled);
          }
          if (deleteState && deleteState.client === this.client) {
            const observation = { backend: "redis" } as const;
            this.observedDeleteRows.set(result.row, observation);
            this.deleteObservationStates.set(observation, deleteState);
            spentBytes +=
              deleteState.bytes.length + (deleteState.visibleHash?.length ?? 0);
          }
          return result;
        } finally {
          spentBytes -= reserved;
          inFlightReads -= 1;
          for (const resolve of budgetWaiters.splice(0)) resolve();
        }
      },
      context?.signal,
    );
  }

  // Keep the slot until node-redis settles the command, not just until the
  // caller stops waiting. An already sent reply can arrive after cancellation.
  private tableValueCommands = 0;
  private readonly tableValueWaiters = new Set<() => void>();

  private async runTableValueCommand<T>(
    operation: () => Promise<T>,
    context?: QueryExecutionOptions,
  ): Promise<T> {
    while (this.tableValueCommands >= REDIS_TABLE_VALUE_COMMANDS) {
      throwIfQueryCancelled(context);
      let notify!: () => void;
      const ready = new Promise<void>((resolve) => {
        notify = resolve;
        this.tableValueWaiters.add(notify);
      });
      try {
        await this.waitForResult(ready, context?.signal);
      } finally {
        this.tableValueWaiters.delete(notify);
      }
    }
    throwIfQueryCancelled(context);
    this.tableValueCommands += 1;
    const pending = (async () => {
      try {
        return await operation();
      } finally {
        this.tableValueCommands -= 1;
        for (const notify of this.tableValueWaiters) notify();
        this.tableValueWaiters.clear();
      }
    })();
    const result = await this.waitForResult(pending, context?.signal);
    throwIfQueryCancelled(context);
    return result;
  }

  private async readRedisCompactValue(
    client: RedisClient,
    key: string,
    type: string,
    size: number,
    scope?: RedisDeleteReadScope,
    context?: QueryExecutionOptions,
  ): Promise<RedisLoadedValue | false | undefined> {
    const reader = client.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer });
    if (typeof reader.sendCommand !== "function") return undefined;
    let result: unknown;
    try {
      result = await this.runTableValueCommand(
        () =>
          reader.sendCommand([
            "EVAL_RO",
            REDIS_OBSERVE_DELETE,
            "1",
            key,
            type,
            scope ? "1" : "0",
            String(size),
          ]),
        context,
      );
    } catch (error) {
      // Redis < 7 or ACLs rejecting the observation must not prevent browsing.
      if (error instanceof ErrorReply) return undefined;
      throw error;
    }
    if (result === null || result === false) return false;
    if (!Array.isArray(result) || result.length !== 6) return undefined;
    const [rawType, expiry, ttl, dump, rawValue, visibleHash] = result;
    if (
      !Buffer.isBuffer(rawType) ||
      rawType.toString("ascii") !== type ||
      !Number.isSafeInteger(ttl) ||
      ttl < -1
    )
      return undefined;
    const bytes = type === "string" ? rawValue : dump;
    const deleteState =
      scope &&
      Number.isSafeInteger(expiry) &&
      expiry >= -1 &&
      Buffer.isBuffer(bytes) &&
      bytes.length <= REDIS_DELETE_EVIDENCE_BYTES &&
      (type !== "hash" || Buffer.isBuffer(visibleHash))
        ? {
            ...scope,
            key,
            type,
            expiry,
            bytes,
            ...(type === "hash" ? { visibleHash } : {}),
          }
        : undefined;
    if (type === "string") {
      if (!Buffer.isBuffer(rawValue) || rawValue.length > size)
        return undefined;
      return { deleteState, ttl, ...redisStringValue(rawValue) };
    }
    const formatted = formatRedisCollection(type, rawValue);
    if (formatted === undefined) return undefined;
    const { collided, ...loaded } = formatted;
    // A value the grid cannot show carries no delete evidence, as when the
    // paged read does not show it either.
    return { ...(collided ? {} : { deleteState }), ttl, ...loaded };
  }

  // Reads a collection in pages without an atomic snapshot (a quicklist list
  // in one bounded script). The result never carries delete evidence.
  private async readPagedRedisCollection(
    client: RedisClient,
    key: string,
    type: string,
    context?: QueryExecutionOptions,
  ): Promise<RedisLoadedValue> {
    const unavailable = (
      reason:
        | "no byte-bounded read"
        | "bounded read denied or unsupported"
        | "value changed during read"
        | "collection scan budget exhausted",
    ) => ({ value: redisUnavailableValueSnapshot(type, reason) });
    if (!["hash", "list", "set", "zset"].includes(type)) {
      return unavailable("no byte-bounded read");
    }
    const reader = client.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer });
    if (typeof reader.sendCommand !== "function") {
      return unavailable("bounded read denied or unsupported");
    }
    const send = (args: string[]) =>
      this.runTableValueCommand(() => reader.sendCommand(args), context);
    const text = (value: unknown) =>
      Buffer.isBuffer(value) ? value.toString("latin1") : value;
    let quicklist = false;
    try {
      if (type === "list") {
        const encoding = text(await send(["OBJECT", "ENCODING", key]));
        if (encoding === null) return unavailable("value changed during read");
        quicklist = encoding === "quicklist";
        if (
          !quicklist &&
          !["listpack", "ziplist", "linkedlist"].includes(String(encoding))
        ) {
          return unavailable("no byte-bounded read");
        }
      }
      const usage: unknown = await send([
        "MEMORY",
        "USAGE",
        key,
        "SAMPLES",
        "0",
      ]);
      if (usage === null) return unavailable("value changed during read");
      if (!Number.isSafeInteger(usage) || (usage as number) < 0) {
        return unavailable("bounded read denied or unsupported");
      }
      if (
        (usage as number) >
        (quicklist
          ? REDIS_QUICKLIST_PREFLIGHT_BYTES
          : REDIS_PAGED_PREFLIGHT_BYTES)
      ) {
        return {
          value: redisOversizedValueSnapshot(type, usage as number, "bytes"),
        };
      }
      const { maxValueEntries } = REDIS_READ_BUDGET;
      const paired = type === "hash" || type === "zset";
      const collected: Buffer[] = [];
      const seen = new Set<string>();
      let bytes = 0;
      let transferredBytes = 0;
      const scanBudgetExhausted = () =>
        unavailable("collection scan budget exhausted");
      // The read stops at a limit, so the value is larger than that limit.
      const tooLarge = () => ({
        value:
          bytes > REDIS_PAGED_COLLECTION_BYTES
            ? redisOversizedValueSnapshot(
                type,
                REDIS_PAGED_COLLECTION_BYTES,
                "bytes",
                false,
                true,
              )
            : redisOversizedValueSnapshot(
                type,
                Math.min(collected.length / (paired ? 2 : 1), maxValueEntries),
                "entries",
                false,
                true,
              ),
      });
      const accept = (reply: unknown[]): boolean => {
        if (type === "list") {
          for (const item of reply) bytes += (item as Buffer).length;
          collected.push(...(reply as Buffer[]));
        } else {
          const step = paired ? 2 : 1;
          for (let i = 0; i < reply.length; i += step) {
            const member = (reply[i] as Buffer).toString("latin1");
            if (seen.has(member)) continue;
            seen.add(member);
            for (const item of reply.slice(i, i + step) as Buffer[]) {
              bytes += item.length;
              collected.push(item);
            }
          }
        }
        return (
          bytes <= REDIS_PAGED_COLLECTION_BYTES &&
          collected.length <= maxValueEntries * (paired ? 2 : 1)
        );
      };
      const isBuffers = (value: unknown): value is Buffer[] =>
        Array.isArray(value) && value.every(Buffer.isBuffer);
      if (quicklist) {
        let reply: unknown;
        try {
          reply = await send(["EVAL_RO", REDIS_QUICKLIST_READ, "1", key]);
        } catch (error) {
          // Before Redis 7 (no EVAL_RO), or an ACL without it: the same
          // read-only script with EVAL, if the ACL allows that.
          if (
            !(error instanceof ErrorReply) ||
            !/unknown command|eval_ro/i.test(error.message)
          )
            throw error;
          reply = await send(["EVAL", REDIS_QUICKLIST_READ, "1", key]);
        }
        if (reply === null) return unavailable("value changed during read");
        const parts: unknown[] = Array.isArray(reply) ? reply : [];
        const [length, sum, members] = parts;
        if (typeof length !== "number" || !Number.isSafeInteger(length)) {
          return unavailable("bounded read denied or unsupported");
        }
        if (parts.length === 1) {
          return { value: redisOversizedValueSnapshot(type, length) };
        }
        if (typeof sum !== "number" || !Number.isSafeInteger(sum)) {
          return unavailable("bounded read denied or unsupported");
        }
        if (parts.length === 2) {
          // The script stopped once the members passed the limit.
          return {
            value: redisOversizedValueSnapshot(
              type,
              REDIS_PAGED_COLLECTION_BYTES,
              "bytes",
              false,
              true,
            ),
          };
        }
        if (
          parts.length !== 3 ||
          !isBuffers(members) ||
          members.length !== length
        ) {
          return unavailable("bounded read denied or unsupported");
        }
        if (!accept(members)) return tooLarge();
      } else if (type === "list") {
        for (let start = 0, commands = 0; ; start += REDIS_PAGED_COUNT) {
          if (++commands > REDIS_PAGED_MAX_COMMANDS)
            return scanBudgetExhausted();
          const reply = await send([
            "LRANGE",
            key,
            String(start),
            String(start + REDIS_PAGED_COUNT - 1),
          ]);
          if (!isBuffers(reply) || reply.length > REDIS_PAGED_COUNT) {
            return unavailable("bounded read denied or unsupported");
          }
          if (!accept(reply)) return tooLarge();
          if (reply.length < REDIS_PAGED_COUNT) break;
        }
      } else {
        const command = { hash: "HSCAN", set: "SSCAN", zset: "ZSCAN" }[
          type as "hash" | "set" | "zset"
        ];
        const cursors = new Set<string>();
        let cursor = "0";
        do {
          if (cursors.size >= REDIS_PAGED_MAX_COMMANDS)
            return scanBudgetExhausted();
          cursors.add(cursor);
          const reply = await send([
            command,
            key,
            cursor,
            "COUNT",
            String(REDIS_PAGED_COUNT),
          ]);
          if (
            !Array.isArray(reply) ||
            reply.length !== 2 ||
            !Buffer.isBuffer(reply[0]) ||
            !isBuffers(reply[1]) ||
            (paired && reply[1].length % 2 !== 0)
          ) {
            return unavailable("bounded read denied or unsupported");
          }
          if (!accept(reply[1])) return tooLarge();
          for (const item of reply[1]) transferredBytes += item.length;
          if (transferredBytes > REDIS_PAGED_PREFLIGHT_BYTES) {
            return scanBudgetExhausted();
          }
          cursor = reply[0].toString("latin1");
          if (cursor !== "0" && cursors.has(cursor)) {
            return unavailable("value changed during read");
          }
        } while (cursor !== "0");
      }
      if (type === "zset") sortRedisSortedSetPairs(collected);
      const formatted = formatRedisCollection(type, collected);
      if (formatted === undefined) {
        return unavailable("bounded read denied or unsupported");
      }
      const { collided: _collided, ...loaded } = formatted;
      return loaded;
    } catch (error) {
      if (!(error instanceof ErrorReply)) throw error;
      return error.message.startsWith("WRONGTYPE")
        ? unavailable("value changed during read")
        : unavailable("bounded read denied or unsupported");
    }
  }

  private async readBoundedRedisValue(
    client: RedisClient,
    key: string,
    type: string,
    size: number,
    ttl: number,
    scope?: RedisDeleteReadScope,
    context?: QueryExecutionOptions,
  ): Promise<RedisLoadedValue> {
    if (type !== "string" || (scope && size <= REDIS_DELETE_EVIDENCE_BYTES)) {
      const checked = await this.readRedisCompactValue(
        client,
        key,
        type,
        size,
        scope,
        context,
      );
      if (checked) return checked;
    }
    // Never fall back to an unbounded collection read (even for one member):
    // the paged reader requires a byte preflight and counts every reply.
    if (type !== "string") {
      return this.readPagedRedisCollection(client, key, type, context);
    }
    const unavailable = {
      value: redisUnavailableValueSnapshot(
        type,
        "bounded read denied or unsupported",
      ),
    };
    const reader = client.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer });
    if (typeof reader.getRange !== "function") return unavailable;
    const changed = {
      value: redisUnavailableValueSnapshot(type, "value changed during read"),
    };
    try {
      const bytes = await this.runTableValueCommand(
        () => reader.getRange(key, 0, size),
        context,
      );
      if (!Buffer.isBuffer(bytes)) return unavailable;
      if (bytes.length > REDIS_READ_BUDGET.maxValueBytes) {
        return { value: redisOversizedValueSnapshot(type, bytes.length) };
      }
      if (
        bytes.length > size ||
        (bytes.length === 0 && (size > 0 || ttl === -2))
      ) {
        return changed;
      }
      return redisStringValue(bytes);
    } catch (error) {
      if (!(error instanceof ErrorReply)) throw error;
      return error.message.startsWith("WRONGTYPE") ? changed : unavailable;
    }
  }

  private async readRowMetadata(
    client: RedisClient,
    keys: readonly string[],
    context?: QueryExecutionOptions,
    pipeline = false,
  ): Promise<RedisSampleRow[]> {
    const read = async (key: string) => {
      throwIfQueryCancelled(context);
      const pending = Promise.all([
        client.type(key),
        typeof client.ttl === "function"
          ? client.ttl(key)
          : Promise.resolve(-1),
      ]);
      const [observedType, ttl] = pipeline
        ? await pending
        : await this.waitForResult(pending, context?.signal);
      throwIfQueryCancelled(context);
      const type = ttl === -2 ? "none" : observedType;
      return {
        redisType: type,
        row: { key, value: null, ttl: ttl >= 0 ? ttl : null, type },
      };
    };
    if (pipeline) {
      // The client auto-pipelines commands queued in the same tick.
      // Cancel the window as a unit rather than adding a listener per command.
      return this.waitForResult(Promise.all(keys.map(read)), context?.signal);
    }
    return pMapWithLimit(
      [...keys],
      REDIS_READ_BUDGET.parallelValueReads,
      read,
      context?.signal,
    );
  }

  private inferRedisColumns(rows: readonly RedisSampleRow[]): ColumnTypeMeta[] {
    // The grid schema exists even without keys. Only value comparisons and
    // the native value label are inferred from samples; inserts still use SET.
    const valueTypeLabel = formatRedisValueTypeLabel(rows);
    const [sampledValue] = inferColumnsFromRows(
      rows.map(({ row }) => ({
        value: isRedisOversizedValueSnapshot(row.value)
          ? null
          : redisComparisonRow(row).value,
      })),
      "key",
      { nullableMode: "schemaLess", consistentCategories: true },
    );
    const valueType = valueTypeLabel ?? sampledValue?.nativeType ?? "string";
    const valueColumn =
      sampledValue ??
      redisKeyspaceColumn("value", "string", "string", "text", {
        nullable: true,
      });
    return [
      redisKeyspaceColumn("key", "string", "string", "text", {
        isPrimaryKey: true,
      }),
      {
        ...valueColumn,
        type: valueType,
        nativeType: valueType,
        redisValue: true,
        exactText: true,
        filterOperators: [
          ...new Set([...valueColumn.filterOperators, "eq", "neq"] as const),
        ],
      },
      redisKeyspaceColumn("ttl", "integer", "ttl_seconds", "integer", {
        nullable: true,
      }),
      redisKeyspaceColumn("type", "string", "redis_type", "text", {
        isReadOnly: true,
      }),
    ];
  }

  private parseRedisTtlInput(
    value: unknown,
    source: "Redis TTL inserts" | "Redis TTL updates",
  ): number | null {
    if (value === null || value === undefined) {
      return null;
    }
    if (typeof value === "number") {
      if (!Number.isInteger(value)) {
        throw new Error(`${source} require an integer TTL in seconds.`);
      }
      if (!Number.isSafeInteger(value)) {
        throw new Error(`${source} require a safe integer TTL value.`);
      }
      if (value === -1) {
        return null;
      }
      if (value >= 1) {
        if (value > REDIS_MAX_TTL_SECONDS) {
          throw new Error(
            `${source} require a TTL no greater than ${REDIS_MAX_TTL_SECONDS} seconds.`,
          );
        }
        return value;
      }
      throw new Error(`${source} require a positive TTL or -1 to persist.`);
    }
    if (typeof value === "string") {
      const trimmed = value.trim();
      if (trimmed.length === 0) {
        return null;
      }
      if (!/^-?\d+$/.test(trimmed)) {
        throw new Error(`${source} require an integer TTL in seconds.`);
      }
      const parsed = Number(trimmed);
      if (!Number.isSafeInteger(parsed)) {
        throw new Error(`${source} require a safe integer TTL value.`);
      }
      if (parsed === -1) {
        return null;
      }
      if (parsed >= 1) {
        if (parsed > REDIS_MAX_TTL_SECONDS) {
          throw new Error(
            `${source} require a TTL no greater than ${REDIS_MAX_TTL_SECONDS} seconds.`,
          );
        }
        return parsed;
      }
      throw new Error(`${source} require a positive TTL or -1 to persist.`);
    }

    throw new Error(`${source} require an integer TTL in seconds.`);
  }

  private buildRedisUpdatePreview(data: {
    primaryKeys?: Record<string, unknown>;
    changes?: Record<string, unknown>;
    originalValues?: Record<string, unknown>;
  }): string {
    const changes = data.changes ?? {};
    const source = this.resolveStoredKey(data.primaryKeys?.key);
    const target = Object.hasOwn(changes, "key")
      ? this.resolveStoredKey(changes.key)
      : source;
    if (source !== null && target === null) {
      throw new Error("Redis key updates require a string 'key' value.");
    }
    const hasValue = ["value", "json", "text"].some((key) =>
      Object.hasOwn(changes, key),
    );
    const ttl = Object.hasOwn(changes, "ttl")
      ? this.parseRedisTtlInput(changes.ttl, "Redis TTL updates")
      : undefined;
    return JSON.stringify({
      ...(typeof data.originalValues?.type === "string"
        ? { expectedType: data.originalValues.type }
        : {}),
      preview: "Redis update description only; not an executable command",
      source: source ?? "<missing key>",
      target: target ?? "<missing key>",
      conditions:
        "Source must exist; a different target must not exist; the type must match the type read during execution. When an eligible original value is supplied, string, hash, list, set and zset values are checked for changes. Stream contents are not checked for changes. Other safety checks may reject the edit.",
      value: hasValue
        ? {
            action:
              "replace using the existing Redis type (empty collections delete the source)",
            input: changes.value ?? changes.json ?? changes.text ?? null,
          }
        : { action: "unchanged" },
      ttl:
        ttl === undefined
          ? "keep existing TTL"
          : ttl === null
            ? "persist"
            : `set to ${ttl} seconds`,
      execution:
        "The application executes a conditional Lua script, not this description.",
    });
  }

  private buildRedisInsertPlan(
    values: Record<string, unknown> = {},
  ): RedisInsertPlan {
    const key = this.resolveStoredKey(values.key);
    if (key === null) {
      throw new Error("Redis insert requires a 'key' field.");
    }
    const ttlSeconds = Object.hasOwn(values, "ttl")
      ? this.parseRedisTtlInput(values.ttl, "Redis TTL inserts")
      : undefined;
    const value = this.normalizeStoredValue(
      values.value ?? values.json ?? values.text,
    );
    assertRedisLosslessUtf8Value(value);
    return {
      command: "set",
      args: [key, value],
      options:
        ttlSeconds !== undefined && ttlSeconds !== null
          ? { NX: true, EX: ttlSeconds }
          : { NX: true },
    };
  }

  private buildRedisInsertPreview(plan: RedisInsertPlan): string {
    const args: Array<string | number> = [...plan.args];
    if (plan.options.EX !== undefined) {
      args.push("EX", plan.options.EX);
    }
    if (plan.options.NX) {
      args.push("NX");
    }
    return formatRedisPreviewCommand(plan.command.toUpperCase(), args);
  }

  private encodeRedisLuaValue(
    redisType: string,
    value: unknown,
    validatePrecision = true,
  ): string {
    if (["hash", "list", "set", "zset"].includes(redisType)) {
      value = this.parseRedisJsonValue(
        value,
        `${redisType} value`,
        validatePrecision,
      );
    }
    const encoded =
      redisType === "hash"
        ? this.parseRedisHashEntries(value)
        : redisType === "list" || redisType === "set"
          ? this.parseRedisSequenceElements(value, redisType)
          : redisType === "zset"
            ? this.parseRedisSortedSetEntries(value)
            : this.normalizeStoredValue(value);
    assertRedisLosslessUtf8Value(encoded);
    return JSON.stringify(encoded);
  }

  private parseRedisSequenceElements(
    value: unknown,
    redisType: "list" | "set",
  ): string[] {
    const parsed = this.parseRedisJsonValue(value, `${redisType} value`);
    if (!Array.isArray(parsed)) {
      throw new Error(
        `Redis ${redisType} values must be edited as a JSON array.`,
      );
    }
    return parsed.map((entry) => this.stringifyRedisNestedValue(entry));
  }

  private parseRedisHashEntries(value: unknown): RedisHashEntries {
    const parsed = this.parseRedisJsonValue(value, "hash value");
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("Redis hash values must be edited as a JSON object.");
    }
    return Object.fromEntries(
      Object.entries(parsed).map(([field, fieldValue]) => [
        field,
        this.stringifyRedisNestedValue(fieldValue),
      ]),
    );
  }

  private parseRedisSortedSetEntries(value: unknown): RedisSortedSetEntry[] {
    const parsed = this.parseRedisJsonValue(value, "sorted set value");
    if (!Array.isArray(parsed)) {
      throw new Error(
        "Redis sorted set values must be edited as a JSON array of { value, score } objects.",
      );
    }
    return parsed.map((entry) => {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
        throw new Error(
          "Redis sorted set values must be edited as a JSON array of { value, score } objects.",
        );
      }
      const rawScore = (entry as { score?: unknown }).score;
      const score =
        typeof rawScore === "number"
          ? rawScore
          : typeof rawScore === "string"
            ? /^[+-]?inf$/i.test(rawScore.trim())
              ? formatRedisSortedSetScore(rawScore)
              : Number(rawScore)
            : Number.NaN;
      if (typeof score === "number" && !Number.isFinite(score)) {
        throw new Error(
          'Redis sorted set scores must be finite numbers, "+inf", or "-inf".',
        );
      }
      if (!("value" in entry)) {
        throw new Error(
          "Redis sorted set entries must include both value and score fields.",
        );
      }
      return {
        score,
        value: this.stringifyRedisNestedValue(
          (entry as { value: unknown }).value,
        ),
      };
    });
  }

  private parseRedisJsonValue(
    value: unknown,
    label: string,
    validatePrecision = true,
  ): unknown {
    if (typeof value !== "string") {
      return value;
    }
    try {
      return validatePrecision
        ? parseJsonForWrite(value, isRoundTripJsonNumberToken)
        : JSON.parse(value);
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
      throw new Error(`Redis ${label} must be valid JSON.`);
    }
  }

  private stringifyRedisNestedValue(value: unknown): string {
    if (typeof value === "string") {
      return value;
    }
    if (value === undefined) {
      return "";
    }
    return JSON.stringify(value);
  }

  private async readRedisValueSize(
    client: RedisClient,
    key: string,
    type: string,
  ): Promise<number> {
    switch (type) {
      case "string":
        return client.strLen(key);
      case "hash":
        return client.hLen(key);
      case "list":
        return client.lLen(key);
      case "set":
        return client.sCard(key);
      case "zset":
        return client.zCard(key);
      case "stream":
        return client.xLen(key);
      default:
        return 0;
    }
  }

  private exceedsRedisValueLimit(type: string, size: number): boolean {
    return type === "string"
      ? size > REDIS_READ_BUDGET.maxValueBytes
      : size > REDIS_READ_BUDGET.maxValueEntries;
  }

  private resolveStoredKey(rawKey: unknown): string | null {
    if (typeof rawKey !== "string") return null;
    if (Buffer.from(rawKey, "utf8").toString("utf8") !== rawKey) {
      throw new Error("Redis key must be a losslessly UTF-8 encodable string.");
    }
    return rawKey;
  }

  private async scanKeys(
    client: RedisClient,
    pattern: string,
    limit = Number.POSITIVE_INFINITY,
    failOnTruncation: RedisKeyLimitPurpose | false = false,
    context?: QueryExecutionOptions,
    options: {
      matches?: (bytes: Buffer) => boolean;
      skipBinaryKeys?: boolean;
      onBinaryKey?: () => void;
      onTruncated?: () => void;
      stopAfterBatch?: (keys: readonly string[]) => Promise<boolean>;
    } = {},
  ): Promise<string[]> {
    const keys = new Set<string>();
    const seenCursors = new Set<string>();
    let cursor = "0";
    const canScan = () =>
      !seenCursors.has(cursor) &&
      seenCursors.size < REDIS_READ_BUDGET.maxScanIterations;
    const scanBatch = async () => {
      throwIfQueryCancelled(context);
      if (!canScan()) {
        throw markRequestRefusal(
          new Error(
            `Redis SCAN did not complete within its safety budget of ${REDIS_READ_BUDGET.maxScanIterations} iterations (about ${REDIS_READ_BUDGET.maxScanIterations * REDIS_SCAN_COUNT} keys examined). The keyspace may be very large or changing; narrow the keyspace and retry. To read particular keys of a table, filter with eq or in on key: those keys are read directly, without a scan.`,
          ),
        );
      }
      seenCursors.add(cursor);
      const response = await this.waitForResult(
        client
          .withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer })
          .scan(cursor, {
            MATCH: pattern,
            COUNT: REDIS_SCAN_COUNT,
          }),
        context?.signal,
      );
      throwIfQueryCancelled(context);
      cursor = response.cursor.toString();
      const added: string[] = [];
      for (const bytes of response.keys) {
        if (options.matches && !options.matches(bytes)) continue;
        const key = bytes.toString("utf8");
        if (!Buffer.from(key, "utf8").equals(bytes)) {
          if (options.skipBinaryKeys) {
            options.onBinaryKey?.();
            continue;
          }
          throw new Error(
            "Redis keyspace contains a non-UTF-8 key. The table viewer cannot safely display or edit binary keys. Use a binary-safe Redis client or narrow the keyspace.",
          );
        }
        if (options.stopAfterBatch && keys.size < limit && !keys.has(key)) {
          added.push(key);
        }
        keys.add(key);
      }
      return added.length > 0 && (await options.stopAfterBatch?.(added));
    };
    do {
      if (await scanBatch()) break;
    } while (
      cursor !== "0" &&
      (failOnTruncation ? keys.size <= limit : keys.size < limit)
    );
    if (failOnTruncation && keys.size > limit) {
      throw markRequestRefusal(
        new Error(
          failOnTruncation === "filtering"
            ? `Redis filtering and non-key sorting read at most ${limit} keys (the ${limit}-key safety limit), and this keyspace has more. Open a narrower key prefix, or clear filters and non-key sorting to page through all keys. eq or in on key (up to ${REDIS_READ_BUDGET.maxValueReads} values) reads those keys directly, without this limit.`
            : `Redis key paging reads at most ${limit} keys (the ${limit}-key safety limit), and this keyspace has more. Open a narrower key prefix before continuing or exporting. eq or in on key (up to ${REDIS_READ_BUDGET.maxValueReads} values) reads those keys directly, without this limit.`,
        ),
      );
    }
    if (
      options.onTruncated &&
      keys.size === limit &&
      cursor !== "0" &&
      canScan()
    ) {
      await scanBatch();
    }
    if (keys.size > limit || (cursor !== "0" && keys.size >= limit))
      options.onTruncated?.();
    return Number.isFinite(limit) ? [...keys].slice(0, limit) : [...keys];
  }

  private mapRowToQueryRow(
    row: Record<string, unknown>,
    columns: string[],
  ): Record<string, unknown> {
    const mapped: Record<string, unknown> = {};
    columns.forEach((columnName, index) => {
      mapped[`__col_${index}`] = row[columnName];
    });
    return mapped;
  }
}
