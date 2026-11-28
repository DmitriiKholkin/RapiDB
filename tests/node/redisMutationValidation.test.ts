import { ErrorReply } from "redis";
import { describe, expect, it, vi } from "vitest";
import { RedisDriver } from "../../src/extension/dbDrivers/redis";

function fixture() {
  const driver = new RedisDriver({
    id: "redis-edit-validation",
    name: "Redis edit validation",
    type: "redis",
    host: "localhost",
  });
  const client = {
    type: vi.fn().mockResolvedValue("string"),
    sendCommand: vi.fn().mockResolvedValue(1),
  };
  Object.assign(driver, {
    client,
    connected: true,
    getDatabaseClient: async () => client,
  });
  return { driver, client };
}

describe("Redis atomic edit writer outcomes", () => {
  it.each([
    [
      "RAPIDB_NOT_APPLIED Redis edit requires DEL permission on its keys.",
      "not_applied",
    ],
    [
      "RAPIDB_NOT_APPLIED Redis list comparison exceeds the table viewer byte limit.",
      "not_applied",
    ],
    ["ERR unexpected LRANGE error", "unknown"],
  ])("preserves the distinction between a marked refusal and a raw error (%s)", async (message, status) => {
    const { driver, client } = fixture();
    client.type.mockResolvedValue("list");
    client.sendCommand.mockRejectedValue(new ErrorReply(message));
    await expect(
      driver.updateRows({
        database: "db0",
        schema: "",
        table: "audit",
        updates: [
          {
            primaryKeys: { key: "audit:list" },
            changes: { ttl: 60 },
            originalValues: { type: "list", value: '["a"]' },
          },
        ],
      }),
    ).rejects.toMatchObject({
      result: { updateRowOutcomes: [{ rowIndex: 0, status }] },
    });
  });
});

describe("Redis mutation TTL validation", () => {
  it.each([
    Number.MAX_SAFE_INTEGER,
    Number.MAX_SAFE_INTEGER + 1,
    1e20,
    Number.POSITIVE_INFINITY,
    Number.NaN,
    9007199254741,
    "9007199254741",
    "9223372036854776",
  ])("rejects unsafe TTL %s in update execution and previews before writes", async (ttl) => {
    const { driver, client } = fixture();
    const edit = {
      primaryKeys: { key: "audit:source" },
      changes: { key: "audit:target", ttl },
    };
    await expect(
      driver.updateRows({
        database: "db0",
        schema: "",
        table: "audit",
        updates: [edit],
      }),
    ).rejects.toThrow("TTL");
    expect(client.sendCommand).not.toHaveBeenCalled();
    expect(() =>
      driver.buildMutationPreviewStatement("update", "db0", "", "audit", edit),
    ).toThrow("TTL");
    expect(() =>
      driver.buildMutationPreviewStatement("insert", "db0", "", "audit", {
        values: { key: "audit:new", ttl },
      }),
    ).toThrow("TTL");
  });

  it.each([
    9007199254740,
    "9007199254740",
  ])("accepts the largest supported TTL %s without rounding", async (ttl) => {
    const { driver, client } = fixture();
    await driver.updateRows({
      database: "db0",
      schema: "",
      table: "audit",
      updates: [{ primaryKeys: { key: "audit:source" }, changes: { ttl } }],
    });
    expect(client.sendCommand.mock.calls[0]?.[0].at(-2)).toBe("9007199254740");
    expect(
      JSON.parse(
        driver.buildMutationPreviewStatement("update", "db0", "", "audit", {
          primaryKeys: { key: "audit:source" },
          changes: { ttl },
        }),
      ),
    ).toMatchObject({
      source: "audit:source",
      target: "audit:source",
      ttl: "set to 9007199254740 seconds",
    });
  });
});

describe("Redis empty collection value with a rename", () => {
  const refusal =
    "An empty Redis value deletes the key, so it cannot be renamed in the same edit. Delete the row, or rename the key on its own and keep a non-empty value.";
  const sizeCommands = {
    string: "strLen",
    hash: "hLen",
    list: "lLen",
    set: "sCard",
    zset: "zCard",
  } as const;
  function typed(type: keyof typeof sizeCommands) {
    const { driver, client } = fixture();
    client.type.mockResolvedValue(type);
    Object.assign(client, {
      [sizeCommands[type]]: vi.fn().mockResolvedValue(1),
      withTypeMapping: () => ({
        get: vi.fn().mockResolvedValue(Buffer.from("v")),
      }),
    });
    return { driver, client };
  }
  const edit = (changes: Record<string, unknown>) => ({
    primaryKeys: { key: "audit:source" },
    changes,
  });
  const update = (driver: RedisDriver, changes: Record<string, unknown>) =>
    driver.updateRows({
      database: "db0",
      schema: "",
      table: "audit",
      updates: [edit(changes)],
    });

  it.each([
    ["hash", "{}"],
    ["hash", {}],
    ["list", "[]"],
    ["set", " [ ] "],
    ["zset", []],
  ] as const)("refuses an empty %s value %j with a rename before any write, in the edit and its preview", async (type, value) => {
    const { driver, client } = typed(type);
    for (const ttl of [{}, { ttl: 60 }, { ttl: null }]) {
      const changes = { key: "audit:target", value, ...ttl };
      const error = await update(driver, changes).catch(
        (caught: unknown) => caught,
      );
      expect((error as Error).message).toBe(refusal);
      expect((error as { result?: unknown }).result).toEqual({
        affectedRows: 0,
        updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
      });
      await expect(
        driver.buildMutationPreviewStatements(
          "update",
          "db0",
          "",
          "audit",
          edit(changes),
        ),
      ).rejects.toThrow(refusal);
    }
    expect(client.sendCommand).not.toHaveBeenCalled();
  });

  it.each([
    ["an empty hash in place", "hash", { value: "{}" }, "{}"],
    [
      "an empty list renamed to its own key",
      "list",
      { key: "audit:source", value: "[]" },
      "[]",
    ],
    [
      "a non-empty set with a rename",
      "set",
      { key: "audit:target", value: '["a"]' },
      '["a"]',
    ],
    [
      "an empty string with a rename",
      "string",
      { key: "audit:target", value: "" },
      '""',
    ],
  ] as const)("still sends %s to the edit script", async (_label, type, edited, encoded) => {
    const changes: { key?: string; value: string } = edited;
    const { driver, client } = typed(type);
    await expect(update(driver, changes)).resolves.toEqual({ affectedRows: 1 });
    const args = client.sendCommand.mock.calls[0]?.[0];
    expect(args?.[0]).toBe("EVAL");
    expect(args?.[4]).toBe(changes.key ?? "audit:source");
    expect(args?.[9]).toBe(encoded);
    const preview = await driver.buildMutationPreviewStatements(
      "update",
      "db0",
      "",
      "audit",
      edit(changes),
    );
    expect(JSON.parse(preview[0])).toMatchObject({
      target: changes.key ?? "audit:source",
    });
  });
});
