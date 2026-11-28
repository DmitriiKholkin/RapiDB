import { randomUUID } from "node:crypto";
import { createClient, RESP_TYPES } from "redis";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  REDIS_PAGED_COLLECTION_BYTES,
  REDIS_QUICKLIST_PREFLIGHT_BYTES,
  REDIS_QUICKLIST_READ,
  RedisDriver,
} from "../../src/extension/dbDrivers/redis";
import { logger } from "../../src/extension/utils/logger";

// Lists in the quicklist encoding are read whole by one read-only script:
// with EVAL_RO, or with EVAL where EVAL_RO is unknown or denied. A list the
// script accepts (1,000 members, 256 KiB of member bytes) passes the
// MEMORY USAGE bound before it, whatever the node size.
const live = process.env.RAPIDB_LIVE_NOSQL === "1";
const url =
  process.env.RAPIDB_DATA_SAFETY_REDIS_URI ??
  "redis://:redis_pass123@127.0.0.1:6379/0";

describe.runIf(live)("Redis quicklist reads (live)", () => {
  const prefix = `rapidb_quicklist_${randomUUID()}`;
  const admin = createClient({ url });
  const drivers: RedisDriver[] = [];
  const users: string[] = [];
  let settings: Record<string, string>;

  beforeAll(async () => {
    await admin.connect();
    settings = {
      ...(await admin.configGet("list-max-listpack-size")),
      ...(await admin.configGet("list-compress-depth")),
    };
  });

  afterAll(async () => {
    vi.spyOn(logger, "error").mockReturnValue(new Error("teardown"));
    for (const driver of drivers) await driver.disconnect();
    await admin.configSet(settings);
    const keys = await admin.keys(`${prefix}:*`);
    if (keys.length) await admin.del(keys);
    for (const user of users) await admin.sendCommand(["ACL", "DELUSER", user]);
    await admin.close();
  });

  async function connect(...rules: string[]) {
    const target = new URL(url);
    if (rules.length) {
      const user = `rapidb_quicklist_${randomUUID()}`;
      users.push(user);
      await admin.sendCommand([
        "ACL",
        "SETUSER",
        user,
        "on",
        ">quicklist-pass",
        `~${prefix}:*`,
        "+@all",
        ...rules,
      ]);
      target.username = user;
      target.password = "quicklist-pass";
    }
    const driver = new RedisDriver({
      id: "quicklist",
      name: "quicklist",
      type: "redis",
      connectionUri: target.toString(),
    });
    drivers.push(driver);
    await driver.connect();
    return driver;
  }

  async function value(driver: RedisDriver, key: string) {
    const page = await driver.readTablePage({
      database: "db0",
      schema: "",
      table: prefix,
      page: 1,
      pageSize: 10,
      filters: [{ column: "key", operator: "eq", value: key }],
      sort: null,
      skipCount: false,
    });
    return page.rows[0]?.value;
  }

  const display = (cell: unknown) =>
    typeof cell === "string"
      ? cell
      : (cell as { displayValue: string }).displayValue;

  async function pushList(key: string, members: string[]) {
    for (let start = 0; start < members.length; start += 200)
      await admin.rPush(key, members.slice(start, start + 200));
    expect(await admin.sendCommand(["OBJECT", "ENCODING", key])).toBe(
      "quicklist",
    );
  }

  it("returns exactly 256 KiB of multibyte members on the wire, but none one byte over", async () => {
    const exactly = `${prefix}:wire-exact`;
    const over = `${prefix}:wire-over`;
    const members = Array.from({ length: 32 }, () => "é".repeat(4096));
    await pushList(exactly, members);
    await pushList(over, [...members.slice(0, -1), `${members.at(-1)}x`]);
    const reader = admin.withTypeMapping({ [RESP_TYPES.BLOB_STRING]: Buffer });
    const run = (key: string) =>
      reader.sendCommand(["EVAL_RO", REDIS_QUICKLIST_READ, "1", key]);
    expect(await run(exactly)).toEqual([
      32,
      REDIS_PAGED_COLLECTION_BYTES,
      members.map((entry) => Buffer.from(entry)),
    ]);
    expect(await run(over)).toEqual([32, REDIS_PAGED_COLLECTION_BYTES + 1]);
  });

  it("reads a quicklist with EVAL when the ACL denies EVAL_RO", async () => {
    const key = `${prefix}:list`;
    const members = Array.from({ length: 200 }, (_, n) =>
      `item ${n}`.padEnd(300, "-"),
    );
    await pushList(key, members);
    expect(await value(await connect("-eval_ro"), key)).toBe(
      JSON.stringify(members),
    );
    expect(display(await value(await connect("-eval_ro", "-eval"), key))).toBe(
      "RedisValueUnavailable(list, bounded read denied or unsupported)",
    );
  });

  it("reads the largest lists the script accepts, and refuses one byte more", async () => {
    // One member per node: the most MEMORY USAGE for 256 KiB of members.
    await admin.configSet({
      "list-max-listpack-size": "1",
      "list-compress-depth": "0",
    });
    const driver = await connect();
    const size = Math.floor(REDIS_PAGED_COLLECTION_BYTES / 1000);
    const at = `${prefix}:at`;
    // 1,000 members of exactly 256 KiB together.
    const atMembers = Array.from({ length: 1000 }, (_, n) =>
      `${n}`.padEnd(
        n === 999 ? REDIS_PAGED_COLLECTION_BYTES - 999 * size : size,
        "x",
      ),
    );
    await pushList(at, atMembers);
    const usage = Number(
      await admin.sendCommand(["MEMORY", "USAGE", at, "SAMPLES", "0"]),
    );
    expect(usage).toBeGreaterThan(320 * 1024);
    expect(usage).toBeLessThanOrEqual(REDIS_QUICKLIST_PREFLIGHT_BYTES);
    expect(await value(driver, at)).toBe(JSON.stringify(atMembers));
    const whole = `${prefix}:whole`;
    await admin.configSet({ "list-max-listpack-size": "-2" });
    await pushList(whole, ["w".repeat(REDIS_PAGED_COLLECTION_BYTES)]);
    expect(await value(driver, whole)).toBe(
      JSON.stringify(["w".repeat(REDIS_PAGED_COLLECTION_BYTES)]),
    );
    const over = `${prefix}:over`;
    await pushList(over, [...atMembers.slice(0, -1), `${atMembers[999]}y`]);
    expect(display(await value(driver, over))).toBe(
      `RedisValueTooLarge(list, more than ${REDIS_PAGED_COLLECTION_BYTES} bytes)`,
    );
  });

  it("refuses a compressed list over the MEMORY USAGE bound before reading it", async () => {
    await admin.configSet({
      "list-max-listpack-size": "-2",
      "list-compress-depth": "1",
    });
    const key = `${prefix}:compressed`;
    await admin.rPush(key, ["head"]);
    await admin.rPush(
      key,
      Array.from({ length: 4 }, () => "a".repeat(9 * 1024 * 1024)),
    );
    await admin.rPush(key, ["tail"]);
    const usage = Number(
      await admin.sendCommand(["MEMORY", "USAGE", key, "SAMPLES", "0"]),
    );
    expect(usage).toBeGreaterThan(REDIS_QUICKLIST_PREFLIGHT_BYTES);
    expect(usage).toBeLessThan(1024 * 1024);
    await admin.configSet({
      "list-compress-depth": settings["list-compress-depth"],
    });
    expect(display(await value(await connect(), key))).toBe(
      `RedisValueTooLarge(list, ${usage} bytes)`,
    );
  });
});
