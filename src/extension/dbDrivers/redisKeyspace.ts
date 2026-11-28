import { exactFilterValues } from "./nosqlUtils";
import type { FilterExpression } from "./types";

export const REDIS_ALL_KEYS_TABLE = "__rapidb:all-keys";
export const REDIS_UNPREFIXED_KEYS_TABLE = "__rapidb:unprefixed-keys";
export const REDIS_EMPTY_PREFIX_TABLE = "__rapidb:empty-prefix";

export function redisKeyspacePattern(table: string): string {
  if (table === REDIS_ALL_KEYS_TABLE || table === "default") return "*";
  if (table === REDIS_UNPREFIXED_KEYS_TABLE) return "*";
  if (table === REDIS_EMPTY_PREFIX_TABLE) return ":*";
  if (table === "default:") return "default:*";
  return `${table.replace(/[\\*?[\]]/g, "\\$&")}:*`;
}

export function isRedisUnprefixedKeysTable(table: string): boolean {
  return table === REDIS_UNPREFIXED_KEYS_TABLE;
}

// Whether SCAN MATCH redisKeyspacePattern(table) (and the unprefixed-keys
// check) would return this key: every pattern is a literal prefix and "*".
export function isRedisKeyInKeyspace(table: string, key: Buffer): boolean {
  if (isRedisUnprefixedKeysTable(table)) return !key.includes(0x3a);
  const prefix = Buffer.from(
    redisKeyspacePattern(table).slice(0, -1).replace(/\\(.)/g, "$1"),
  );
  return key.subarray(0, prefix.length).equals(prefix);
}

// The keys an eq or in filter on key can match, for reading them directly
// instead of scanning the keyspace: only keys SCAN could return for the table
// (lossless UTF-8, inside its prefix). Undefined (scan) without such a filter
// or past the limit.
export function redisKeyLookupCandidates(
  table: string,
  filters: readonly FilterExpression[],
  limit: number,
): string[] | undefined {
  const keys = exactFilterValues(filters, "key");
  if (!keys) return undefined;
  const candidates = keys.filter((key) => {
    const bytes = Buffer.from(key, "utf8");
    return bytes.toString("utf8") === key && isRedisKeyInKeyspace(table, bytes);
  });
  return candidates.length <= limit ? candidates : undefined;
}

export function redisKeyspaceDisplayName(table: string): string {
  if (table === REDIS_ALL_KEYS_TABLE || table === "default") return "All keys";
  if (table === REDIS_UNPREFIXED_KEYS_TABLE) return "Unprefixed keys";
  if (table === REDIS_EMPTY_PREFIX_TABLE) return ":*";
  if (table === "default:") return "default:*";
  return redisKeyspacePattern(table);
}

export function redisKeyspaceFileName(table: string): string {
  if (table === REDIS_ALL_KEYS_TABLE || table === "default") return "all-keys";
  if (table === REDIS_UNPREFIXED_KEYS_TABLE) return "unprefixed-keys";
  if (table === REDIS_EMPTY_PREFIX_TABLE) return "empty-prefix";
  if (table === "default:") return "default";
  return table;
}
