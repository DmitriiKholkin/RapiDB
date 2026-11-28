import { describe, expect, it } from "vitest";
import {
  isRedisKeyInKeyspace,
  isRedisUnprefixedKeysTable,
  REDIS_ALL_KEYS_TABLE,
  REDIS_EMPTY_PREFIX_TABLE,
  REDIS_UNPREFIXED_KEYS_TABLE,
  redisKeyLookupCandidates,
  redisKeyspaceDisplayName,
  redisKeyspacePattern,
} from "../../src/extension/dbDrivers/redisKeyspace";

describe("Redis keyspace identities", () => {
  it("keeps virtual scopes distinct from real key prefixes", () => {
    expect(redisKeyspaceDisplayName(REDIS_ALL_KEYS_TABLE)).toBe("All keys");
    expect(redisKeyspaceDisplayName(REDIS_UNPREFIXED_KEYS_TABLE)).toBe(
      "Unprefixed keys",
    );
    expect(redisKeyspaceDisplayName("default:")).toBe("default:*");
    expect(redisKeyspaceDisplayName("users")).toBe("users:*");

    expect(redisKeyspacePattern(REDIS_ALL_KEYS_TABLE)).toBe("*");
    expect(redisKeyspacePattern(REDIS_UNPREFIXED_KEYS_TABLE)).toBe("*");
    expect(redisKeyspacePattern("default:")).toBe("default:*");
    expect(redisKeyspacePattern("users")).toBe("users:*");
    expect(isRedisUnprefixedKeysTable(REDIS_UNPREFIXED_KEYS_TABLE)).toBe(true);
    expect(isRedisUnprefixedKeysTable(REDIS_ALL_KEYS_TABLE)).toBe(false);
  });

  it("retains the legacy all-keys alias and supports keys starting with a colon", () => {
    expect(redisKeyspacePattern("default")).toBe("*");
    expect(redisKeyspaceDisplayName("default")).toBe("All keys");
    expect(redisKeyspacePattern(REDIS_EMPTY_PREFIX_TABLE)).toBe(":*");
    expect(redisKeyspaceDisplayName(REDIS_EMPTY_PREFIX_TABLE)).toBe(":*");
  });

  it.each([
    ["tenant*", "tenant\\*:*"],
    ["tenant?", "tenant\\?:*"],
    ["tenant[ab]", "tenant\\[ab\\]:*"],
    ["tenant[^a]", "tenant\\[^a\\]:*"],
    ["tenant\\x", "tenant\\\\x:*"],
    ["tenant\\*?[]", "tenant\\\\\\*\\?\\[\\]:*"],
  ])("treats the stored prefix %s literally, not as a Redis glob", (prefix, pattern) => {
    expect(redisKeyspacePattern(prefix)).toBe(pattern);
    expect(redisKeyspaceDisplayName(prefix)).toBe(pattern);
  });
});

describe("Redis keys read directly for eq and in on key", () => {
  it("caps only the distinct losslessly encoded candidates inside the prefix", () => {
    const value = [
      "users:1",
      "users:\ud800",
      ...Array.from({ length: 2000 }, (_, index) => `outside:${index}`),
    ].join(",");
    expect(
      redisKeyLookupCandidates(
        "users",
        [{ column: "key", operator: "in", value }],
        1,
      ),
    ).toEqual(["users:1"]);
  });

  it.each([
    [REDIS_ALL_KEYS_TABLE, ["a", "a:b", ":a", ""], []],
    ["default", ["a", "a:b"], []],
    ["default:", ["default:", "default:a"], ["default", "a", "xdefault:a"]],
    [REDIS_EMPTY_PREFIX_TABLE, [":", ":a", "::b"], ["a", "a:", ""]],
    [REDIS_UNPREFIXED_KEYS_TABLE, ["a", "", "a b"], ["a:", ":a", "a:b"]],
    [
      "users",
      ["users:", "users:1", "users:1:2"],
      ["users", "users1", "xusers:1", "USERS:1"],
    ],
    ["tenant*", ["tenant*:a"], ["tenantX:a", "tenant:a"]],
    ["tenant[ab]", ["tenant[ab]:a"], ["tenanta:a"]],
    ["tenant\\x", ["tenant\\x:1"], ["tenantx:1", "tenant\\\\x:1"]],
  ])("keeps only the keys SCAN would return for %s", (table, inside, outside) => {
    for (const key of inside)
      expect(isRedisKeyInKeyspace(table, Buffer.from(key))).toBe(true);
    for (const key of outside)
      expect(isRedisKeyInKeyspace(table, Buffer.from(key))).toBe(false);
  });

  it("compares the key bytes, not their text", () => {
    const binary = Buffer.concat([Buffer.from("users:"), Buffer.from([0xff])]);
    expect(isRedisKeyInKeyspace("users", binary)).toBe(true);
    expect(
      isRedisKeyInKeyspace("users\ufffd", Buffer.from("users\ufffd:1")),
    ).toBe(true);
    expect(isRedisKeyInKeyspace(REDIS_UNPREFIXED_KEYS_TABLE, binary)).toBe(
      false,
    );
  });

  it("reads the keys an eq or in filter names, and scans otherwise", () => {
    const eq = (value: string) => ({
      column: "key",
      operator: "eq" as const,
      value,
    });
    const inList = (value: string) => ({
      column: "key",
      operator: "in" as const,
      value,
    });
    expect(redisKeyLookupCandidates("users", [], 10)).toBeUndefined();
    expect(
      redisKeyLookupCandidates(
        "users",
        [{ column: "key", operator: "like", value: "users:1" }],
        10,
      ),
    ).toBeUndefined();
    expect(
      redisKeyLookupCandidates(
        "users",
        [{ column: "value", operator: "eq", value: "users:1" }],
        10,
      ),
    ).toBeUndefined();
    expect(redisKeyLookupCandidates("users", [eq(" users:1 ")], 10)).toEqual(
      [],
    );
    expect(redisKeyLookupCandidates("users", [eq("users:1 ")], 10)).toEqual([
      "users:1 ",
    ]);
    expect(
      redisKeyLookupCandidates(
        "users",
        [inList(" users:1 ,,users:2, users:1,other:3,users:\ud800")],
        10,
      ),
    ).toEqual(["users:1", "users:2"]);
    expect(redisKeyLookupCandidates("users", [inList(" , ")], 10)).toEqual([]);
    expect(
      redisKeyLookupCandidates(
        "users",
        [inList("users:1,users:2"), eq("users:3")],
        10,
      ),
    ).toEqual([]);
    // Only keys every exact filter allows, counted after duplicates go.
    expect(
      redisKeyLookupCandidates(
        "users",
        [inList("users:1,users:2,users:3"), inList("users:3,users:2,users:4")],
        2,
      ),
    ).toEqual(["users:2", "users:3"]);
    expect(
      redisKeyLookupCandidates("users", [inList("users:1,users:2,users:1")], 2),
    ).toEqual(["users:1", "users:2"]);
    expect(
      redisKeyLookupCandidates("users", [inList("users:1,users:2,users:3")], 2),
    ).toBeUndefined();
  });
});
