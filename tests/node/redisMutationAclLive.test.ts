import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { createClient } from "redis";
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import {
  REDIS_ATOMIC_EDIT_SCRIPT,
  REDIS_PAGED_COLLECTION_BYTES,
  RedisDriver,
} from "../../src/extension/dbDrivers/redis";
import { logger } from "../../src/extension/utils/logger";

const exec = promisify(execFile);
const live = process.env.RAPIDB_REDIS_ACL_LIVE === "1";

describe.runIf(live).each(["redis:7", "redis:6-alpine"])(
  "Redis mutation ACL safety (%s)",
  (image) => {
    const container = `rapidb-redis-acl-${randomUUID()}`;
    const drivers: RedisDriver[] = [];
    let port: number;
    let client: ReturnType<typeof createClient>;

    beforeAll(async () => {
      await exec(
        "docker",
        [
          "run",
          "--detach",
          "--pull=never",
          "--name",
          container,
          "--publish",
          "127.0.0.1::6379",
          image,
          "redis-server",
          "--save",
          "",
          "--appendonly",
          "no",
        ],
        { timeout: 20_000 },
      );
      const mapping = await exec("docker", ["port", container, "6379/tcp"]);
      port = Number(mapping.stdout.trim().split(":").at(-1));
      client = createClient({
        url: `redis://127.0.0.1:${port}`,
        socket: { reconnectStrategy: false },
      });
      client.on("error", () => undefined);
      for (let attempt = 0; ; attempt++) {
        try {
          await client.connect();
          break;
        } catch (error) {
          if (attempt >= 50) throw error;
          await delay(100);
        }
      }
    }, 30000);

    afterEach(async () => {
      vi.spyOn(logger, "error").mockReturnValue(new Error("logged"));
      for (const driver of drivers.splice(0)) await driver.disconnect();
      await delay(0);
    });

    async function removeContainer() {
      try {
        await exec("docker", ["rm", "--force", "--volumes", container]);
      } catch (error) {
        if (!String(error).includes("No such container")) throw error;
      }
    }

    afterAll(async () => {
      try {
        if (client?.isOpen) await client.close();
      } finally {
        await removeContainer();
      }
    }, 30000);

    async function restricted(...rules: string[]) {
      const username = `edit-${randomUUID()}`;
      await client.sendCommand([
        "ACL",
        "SETUSER",
        username,
        "on",
        ">test-password",
        "~*",
        "+@all",
        ...rules,
      ]);
      const driver = new RedisDriver({
        id: username,
        name: username,
        type: "redis",
        connectionUri: `redis://${username}:test-password@127.0.0.1:${port}/0`,
      });
      drivers.push(driver);
      await driver.connect();
      return driver;
    }

    function update(
      driver: RedisDriver,
      source: string,
      changes: Record<string, unknown>,
    ) {
      return driver.updateRows({
        database: "db0",
        schema: "",
        table: "audit",
        updates: [
          {
            primaryKeys: { key: source },
            changes,
            originalValues: { key: source, ttl: null },
          },
        ],
      });
    }

    async function unchanged(source: string, target: string, expiring = false) {
      expect(await client.get(source)).toBe("data");
      expect(await client.exists(target)).toBe(0);
      const ttl = await client.pTTL(source);
      if (expiring) {
        expect(ttl).toBeGreaterThan(110000);
        expect(ttl).toBeLessThanOrEqual(120000);
      } else {
        expect(ttl).toBe(-1);
      }
      expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
    }

    it("rejects rename + denied PEXPIRE without moving the persistent source", async () => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data");
      const driver = await restricted("-pexpire");
      await expect(
        update(driver, source, { key: target, ttl: 60 }),
      ).rejects.toThrow();
      await unchanged(source, target);
    });

    it("rejects rename + denied PERSIST without changing the source TTL", async () => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data", { PX: 120000 });
      const driver = await restricted("-persist");
      await expect(
        update(driver, source, { key: target, ttl: null }),
      ).rejects.toThrow();
      await unchanged(source, target, true);
    });

    it("rejects a denied RENAME before applying TTL changes", async () => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data");
      const driver = await restricted("-rename");
      await expect(
        update(driver, source, { key: target, ttl: 60 }),
      ).rejects.toThrow();
      await unchanged(source, target);
    });

    it.each([
      false,
      true,
    ])("rename-only preserves expiration without PEXPIRE/PERSIST (expiring=%s)", async (expiring) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      if (expiring) await client.set(source, "data", { PX: 120000 });
      else await client.set(source, "data");
      const driver = await restricted("-pexpire", "-persist");
      expect(await update(driver, source, { key: target })).toEqual({
        affectedRows: 1,
      });
      expect(await client.exists(source)).toBe(0);
      expect(await client.get(target)).toBe("data");
      if (expiring) {
        expect(await client.pTTL(target)).toBeGreaterThan(110000);
        expect(await client.pTTL(target)).toBeLessThanOrEqual(120000);
      } else expect(await client.pTTL(target)).toBe(-1);
    });

    it("supports single-command TTL set and persist on both server versions", async () => {
      const source = `audit:${randomUUID()}:source`;
      await client.set(source, "data");
      const driver = await restricted();
      expect(await update(driver, source, { ttl: 60 })).toEqual({
        affectedRows: 1,
      });
      expect(await client.pTTL(source)).toBeGreaterThan(59000);
      expect(await update(driver, source, { ttl: null })).toEqual({
        affectedRows: 1,
      });
      expect(await client.pTTL(source)).toBe(-1);
      expect(await client.get(source)).toBe("data");
    });

    it.each([
      60,
      null,
    ])("combined rename and TTL %s succeeds on Redis 7 and fails closed on Redis 6", async (ttl) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data", { PX: 120000 });
      const driver = await restricted();
      const result = update(driver, source, { key: target, ttl });
      if (image === "redis:6-alpine") {
        await expect(result).rejects.toThrow("require Redis 7 or newer");
        await unchanged(source, target, true);
      } else {
        expect(await result).toEqual({ affectedRows: 1 });
        expect(await client.exists(source)).toBe(0);
        expect(await client.get(target)).toBe("data");
        if (ttl === null) expect(await client.pTTL(target)).toBe(-1);
        else expect(await client.pTTL(target)).toBeGreaterThan(59000);
      }
    });

    it.each([
      Number.MAX_SAFE_INTEGER,
      Number.MAX_SAFE_INTEGER + 1,
      1e20,
      "9223372036854776",
      9007199254741,
      "9007199254741",
    ])("rejects out-of-range TTL %s before any writes", async (ttl) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data");
      const driver = await restricted();
      await expect(
        update(driver, source, { key: target, ttl }),
      ).rejects.toThrow("TTL");
      await unchanged(source, target);
      await expect(
        update(driver, source, { key: target, value: "new", ttl }),
      ).rejects.toThrow("TTL");
      await unchanged(source, target);
    });

    it("accepts the largest supported TTL using an exact decimal PEXPIRE argument", async () => {
      const source = `audit:${randomUUID()}:source`;
      await client.set(source, "data");
      const driver = await restricted();
      expect(await update(driver, source, { ttl: 9007199254740 })).toEqual({
        affectedRows: 1,
      });
      expect(await client.pTTL(source)).toBeGreaterThan(
        9007199254740000 - 10000,
      );
    });

    it.each([
      ["SET", "string", "new"],
      ["HSET", "hash", { field: "new" }],
      ["RPUSH", "list", ["new"]],
      ["SADD", "set", ["new"]],
      ["ZADD", "zset", [{ score: 1, value: "new" }]],
    ] as const)("preflights %s replacement and its final commit", async (command, kind, value) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      if (kind === "string") await client.set(source, "data");
      else if (kind === "hash") await client.hSet(source, "field", "data");
      else if (kind === "list") await client.rPush(source, "data");
      else if (kind === "set") await client.sAdd(source, "data");
      else await client.zAdd(source, { score: 1, value: "data" });
      const before = await client.dump(source);
      const driver = await restricted(`-${command.toLowerCase()}`);
      await expect(
        update(driver, source, { key: target, value, ttl: 60 }),
      ).rejects.toThrow();
      expect(await client.dump(source)).toEqual(before);
      expect(await client.exists(target)).toBe(0);
      expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
    });

    it.each([
      "pexpire",
      "rename",
      "del",
    ])("preflights replacement final %s permission before writes", async (command) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data");
      const driver = await restricted(`-${command}`);
      await expect(
        update(driver, source, { key: target, value: "new", ttl: 60 }),
      ).rejects.toThrow();
      await unchanged(source, target);
    });

    it.each([
      undefined,
      null,
      60,
    ])("staged value + rename with TTL %s succeeds or safely rejects unsupported Redis 6", async (ttl) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data", { PX: 120000 });
      const driver = await restricted("-persist");
      const result = update(driver, source, {
        key: target,
        value: "new",
        ...(ttl === undefined ? {} : { ttl }),
      });
      if (image === "redis:6-alpine") {
        await expect(result).rejects.toThrow("require Redis 7 or newer");
        await unchanged(source, target, true);
      } else {
        expect(await result).toEqual({ affectedRows: 1 });
        expect(await client.exists(source)).toBe(0);
        expect(await client.get(target)).toBe("new");
        if (ttl === null) expect(await client.pTTL(target)).toBe(-1);
        else if (ttl === undefined)
          expect(await client.pTTL(target)).toBeGreaterThan(110000);
        else expect(await client.pTTL(target)).toBeGreaterThan(59000);
        expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
      }
    });

    it.each([
      ["hash", { field: "new" }],
      ["list", ["new"]],
      ["set", ["new"]],
      ["zset", [{ score: 2, value: "new" }]],
    ] as const)("builds a valid %s replacement or rejects unsupported Redis 6", async (kind, value) => {
      const source = `audit:${randomUUID()}:source`;
      if (kind === "hash") await client.hSet(source, "field", "data");
      else if (kind === "list") await client.rPush(source, "data");
      else if (kind === "set") await client.sAdd(source, "data");
      else await client.zAdd(source, { score: 1, value: "data" });
      const before = await client.dump(source);
      const driver = await restricted();
      const result = update(driver, source, { value, ttl: 60 });
      if (image === "redis:6-alpine") {
        await expect(result).rejects.toThrow("require Redis 7 or newer");
        expect(await client.dump(source)).toEqual(before);
      } else {
        expect(await result).toEqual({ affectedRows: 1 });
        if (kind === "hash")
          expect(await client.hGetAll(source)).toEqual(value);
        else if (kind === "list")
          expect(await client.lRange(source, 0, -1)).toEqual(value);
        else if (kind === "set")
          expect(await client.sMembers(source)).toEqual(value);
        else
          expect(await client.zRangeWithScores(source, 0, -1)).toEqual(value);
        expect(await client.pTTL(source)).toBeGreaterThan(59000);
      }
      expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
    });

    it.each([
      "hash",
      "list",
      "set",
      "zset",
    ])("empty %s replacements remain single-command deletions, and are not combined with a rename", async (kind) => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      if (kind === "hash") await client.hSet(source, "field", "data");
      else if (kind === "list") await client.rPush(source, "data");
      else if (kind === "set") await client.sAdd(source, "data");
      else await client.zAdd(source, { score: 1, value: "data" });
      const driver = await restricted("-rename", "-pexpire");
      const value = kind === "hash" ? {} : [];
      const original = await client.sendCommand(["DUMP", source]);
      await expect(
        update(driver, source, { key: target, value, ttl: 60 }),
      ).rejects.toThrow(
        "Delete the row, or rename the key on its own and keep a non-empty value.",
      );
      expect(await client.sendCommand(["DUMP", source])).toEqual(original);
      expect(await client.exists(target)).toBe(0);
      expect(await update(driver, source, { value, ttl: 60 })).toEqual({
        affectedRows: 1,
      });
      expect(await client.exists(source)).toBe(0);
      expect(await client.exists(target)).toBe(0);
      expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
    });

    it.each([
      "hash",
      "list",
      "set",
      "zset",
    ])("does not apply an empty %s replacement when DEL is denied", async (kind) => {
      const source = `audit:${randomUUID()}:source`;
      if (kind === "hash") await client.hSet(source, "field", "data");
      else if (kind === "list") await client.rPush(source, "data");
      else if (kind === "set") await client.sAdd(source, "data");
      else await client.zAdd(source, { score: 1, value: "data" });
      const before = await client.dump(source);
      const driver = await restricted("-del");
      const result = update(driver, source, {
        value: kind === "hash" ? {} : [],
      });
      await expect(result).rejects.toMatchObject({
        message: expect.stringContaining("requires DEL permission"),
        result: { updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }] },
      });
      expect(await client.dump(source)).toEqual(before);
      expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
    });

    // A list edit compares one member at a time via LRANGE or LINDEX.
    const listMembers = Array.from({ length: 40 }, (_, n) => `member ${n}`);
    function updateList(
      driver: RedisDriver,
      source: string,
      changes: Record<string, unknown>,
      shown: readonly string[],
    ) {
      return driver.updateRows({
        database: "db0",
        schema: "",
        table: "audit",
        updates: [
          {
            primaryKeys: { key: source },
            changes,
            originalValues: {
              key: source,
              ttl: null,
              value: JSON.stringify(shown),
            },
          },
        ],
      });
    }

    it("compares a list with LINDEX when LRANGE is denied", async () => {
      const source = `audit:${randomUUID()}:source`;
      await client.rPush(source, listMembers);
      const driver = await restricted("-lrange");
      expect(
        await updateList(driver, source, { ttl: 60 }, listMembers),
      ).toEqual({ affectedRows: 1 });
      expect(await client.pTTL(source)).toBeGreaterThan(59000);
      const stale = [...listMembers];
      stale[20] = "changed";
      await expect(
        updateList(driver, source, { ttl: null }, stale),
      ).rejects.toThrow("Redis value changed after the row was loaded.");
      expect(await client.pTTL(source)).toBeGreaterThan(59000);
      expect(await client.lRange(source, 0, -1)).toEqual(listMembers);
    });

    it("does not apply a list edit when LRANGE and LINDEX are both denied", async () => {
      const source = `audit:${randomUUID()}:source`;
      await client.rPush(source, listMembers);
      const before = await client.dump(source);
      const driver = await restricted("-lrange", "-lindex");
      await expect(
        updateList(driver, source, { ttl: 60 }, listMembers),
      ).rejects.toThrow(
        image === "redis:7"
          ? "requires LRANGE permission"
          : "requires LRANGE or LINDEX permission",
      );
      expect(await client.dump(source)).toEqual(before);
      expect(await client.pTTL(source)).toBe(-1);
    });

    it("keeps a recreated list intact when the preview showed a string value", async () => {
      const source = `audit:${randomUUID()}:source`;
      const driver = await restricted();
      await client.set(source, '["a"]');
      const update = {
        primaryKeys: { key: source },
        changes: { value: "[]" },
        originalValues: { type: "string", value: '["a"]' },
      };
      const preview = await driver.buildMutationPreviewStatements(
        "update",
        "db0",
        "",
        "audit",
        update,
      );
      expect(JSON.parse(preview[0]).expectedType).toBe("string");
      await client.del(source);
      await client.rPush(source, "a");
      await expect(
        client.eval(REDIS_ATOMIC_EDIT_SCRIPT, {
          keys: [source, source, `${source}:staging`],
          arguments: ["list", '["a"]', "1", "[]", "keep", "0", "1", "string"],
        }),
      ).resolves.toBe(-3);
      await expect(
        driver.updateRows({
          database: "db0",
          schema: "",
          table: "audit",
          updates: [update],
        }),
      ).rejects.toMatchObject({
        result: {
          updateRowOutcomes: [
            { rowIndex: 0, status: "not_applied", conflict: true },
          ],
        },
      });
      expect(await client.lRange(source, 0, -1)).toEqual(["a"]);
    });

    it("does not ignore non-ACL LRANGE errors before changing TTL", async () => {
      const source = `audit:${randomUUID()}:source`;
      await client.rPush(source, ["a", "b"]);
      const script = REDIS_ATOMIC_EDIT_SCRIPT.replace(
        "redis.call('LRANGE', source, index, index)",
        "error('test: non-ACL LRANGE error')",
      ).replace(
        "redis.pcall('LRANGE', source, index, index)",
        "{err = 'ERR test: non-ACL LRANGE error'}",
      );
      expect(script).not.toBe(REDIS_ATOMIC_EDIT_SCRIPT);
      await expect(
        client.eval(script, {
          keys: [source, source, `${source}:staging`],
          arguments: ["list", '["a","b"]', "0", "null", "set", "60", "1"],
        }),
      ).rejects.toThrow("non-ACL LRANGE error");
      expect(await client.pTTL(source)).toBe(-1);
    });

    it("bounds the total matched list bytes before writing", async () => {
      const source = `audit:${randomUUID()}:source`;
      const driver = await restricted();
      const member = "é".repeat(REDIS_PAGED_COLLECTION_BYTES / 4);
      await client.rPush(source, [member, member]);
      await expect(
        updateList(driver, source, { ttl: 60 }, [member, member]),
      ).resolves.toEqual({ affectedRows: 1 });
      await client.persist(source);
      await client.lSet(source, 1, `${member}x`);
      await expect(
        updateList(driver, source, { ttl: 60 }, [member, `${member}x`]),
      ).rejects.toThrow("list comparison exceeds the table viewer byte limit");
      expect(await client.pTTL(source)).toBe(-1);
    });

    it("refuses an empty replacement with a rename in the script itself", async () => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.rPush(source, "data");
      const before = await client.dump(source);
      const { REDIS_ATOMIC_EDIT_SCRIPT } = await import(
        "../../src/extension/dbDrivers/redis"
      );
      await expect(
        client.sendCommand([
          "EVAL",
          REDIS_ATOMIC_EDIT_SCRIPT,
          "3",
          source,
          target,
          `${source}:rapidb-edit:${randomUUID()}`,
          "list",
          "",
          "1",
          "[]",
          "keep",
          "0",
          "0",
        ]),
      ).rejects.toThrow(
        "RAPIDB_NOT_APPLIED An empty Redis value deletes the key, so it cannot be renamed in the same edit.",
      );
      expect(await client.dump(source)).toEqual(before);
      expect(await client.exists(target)).toBe(0);
    });

    it("keeps an oversized existing TTL on rename-only edits without re-expiring", async () => {
      const source = `audit:${randomUUID()}:source`;
      const target = `${source}:target`;
      await client.set(source, "data");
      await client.sendCommand(["PEXPIRE", source, "10000000000000000"]);
      const driver = await restricted("-pexpire");
      expect(await update(driver, source, { key: target })).toEqual({
        affectedRows: 1,
      });
      expect(await client.get(target)).toBe("data");
      expect(await client.pTTL(target)).toBeGreaterThan(9e15);
      expect(await client.exists(source)).toBe(0);
    });

    it.runIf(image === "redis:7")(
      "rejects an existing TTL too large to copy to staging before writes",
      async () => {
        const source = `audit:${randomUUID()}:source`;
        const target = `${source}:target`;
        await client.set(source, "data");
        await client.sendCommand(["PEXPIRE", source, "10000000000000000"]);
        const driver = await restricted();
        await expect(
          update(driver, source, { key: target, value: "new" }),
        ).rejects.toThrow("too large to preserve");
        expect(await client.get(source)).toBe("data");
        expect(await client.pTTL(source)).toBeGreaterThan(9e15);
        expect(await client.exists(target)).toBe(0);
        expect(await client.keys(`${source}:rapidb-edit:*`)).toEqual([]);
      },
    );

    it.runIf(image === "redis:7")(
      "preflights selector-restricted source deletion before replacement commit",
      async () => {
        const source = `audit:${randomUUID()}:source`;
        const target = `${source}:target`;
        await client.set(source, "data");
        const driver = await restricted(
          "resetkeys",
          "-@all",
          "(+@all -del ~*)",
          `(+del ~${source}:rapidb-edit:*)`,
        );
        await expect(
          update(driver, source, { key: target, value: "new" }),
        ).rejects.toThrow("DEL permission");
        await unchanged(source, target);
      },
    );

    it.runIf(image === "redis:7")(
      "checks the target key's TTL permission with Redis 7 ACL selectors",
      async () => {
        const source = `audit:${randomUUID()}:source`;
        const target = `${source}:target`;
        await client.set(source, "data");
        const driver = await restricted(
          "resetkeys",
          "-@all",
          "(+@all -pexpire ~*)",
          "(+pexpire ~other:*)",
        );
        await expect(
          update(driver, source, { key: target, ttl: 60 }),
        ).rejects.toThrow("PEXPIRE permission");
        await unchanged(source, target);
      },
    );
  },
);
