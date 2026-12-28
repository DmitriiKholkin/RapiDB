import { type AddressInfo, Socket } from "node:net";
import { createServer, type Query } from "mysql2";
import * as mysql from "mysql2/promise";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { isQueryNotSent } from "../../src/extension/dbDrivers/queryOutcomeMarks";
import {
  createTimeoutAwareDriver,
  getDefaultDriverTimeoutSettings,
} from "../../src/extension/dbDrivers/timeout";
import { GENERATED_TABLE_READ } from "../../src/extension/dbDrivers/types";
import { MYSQL_EXECUTABLE_COMMENT_MESSAGE } from "../../src/extension/utils/sqlStatementScan";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const detector = vi.hoisted(() => ({ misses: false }));
vi.mock("mysql2/promise", { spy: true });
vi.mock(
  "../../src/extension/utils/sqlStatementScan",
  async (importOriginal) => {
    const actual =
      await importOriginal<
        typeof import("../../src/extension/utils/sqlStatementScan")
      >();
    return {
      ...actual,
      hasExecutableMysqlComment: (sql: string) =>
        !detector.misses && actual.hasExecutableMysqlComment(sql),
    };
  },
);

function harness(status: unknown = { serverStatus: 2 }, timeoutMs = 1000) {
  const sql: string[] = [];
  const connection = {
    connection: {
      config: {},
      query: vi.fn((command: Query) => {
        sql.push(Reflect.get(command, "sql"));
        queueMicrotask(() => command.emit("end"));
        return command;
      }),
    },
    query: vi.fn(
      async (
        options: { sql: string } | string,
      ): Promise<[unknown, unknown[]]> => {
        const text = typeof options === "string" ? options : options.sql;
        sql.push(text);
        return [text === "DO 0" ? status : [], []];
      },
    ),
    destroy: vi.fn(),
    release: vi.fn(),
  };
  const driver = new MySQLDriver(
    { id: "isolation", name: "MySQL", type: "mysql", host: "localhost" },
    () => ({
      connectionTimeoutMs: 1000,
      connectionTimeoutSeconds: 1,
      dbOperationTimeoutMs: timeoutMs,
      dbOperationTimeoutSeconds: timeoutMs / 1000,
    }),
  );
  const tracked = driver as unknown as {
    pool: unknown;
    activeQueryOperations: Set<unknown>;
    activeQueryConnections: Set<unknown>;
    activeQueryConnectionSlots: number;
  };
  tracked.pool = { getConnection: vi.fn(async () => connection) };
  return { driver, connection, sql, tracked };
}

afterEach(() => vi.useRealTimers());

it.each([
  false,
  true,
])("sends a small scan unchanged without extra probes (readOnly %s)", async (readOnly) => {
  const { driver, connection, sql } = harness();
  await driver.query("SELECT * FROM t", [], {
    hardCap: 2,
    allowShortRead: true,
    readOnly,
  });
  expect(sql).toEqual([
    ...(readOnly ? ["START TRANSACTION READ ONLY"] : []),
    "SELECT * FROM t",
    ...(readOnly ? ["ROLLBACK"] : []),
    "DO 0",
  ]);
  expect(connection.destroy).toHaveBeenCalledOnce();
  expect(connection.release).not.toHaveBeenCalled();
});

it.each([
  ["committed", 1],
  ["rolled back", 0],
])("drops the session of a %s edit: a trigger may have changed it", async (outcome, affectedRows) => {
  const { driver, connection, tracked } = harness();
  const replacement = { release: vi.fn() };
  const getConnection = vi
    .fn(async () => replacement as unknown)
    .mockResolvedValueOnce(connection);
  tracked.pool = { getConnection };
  Object.assign(connection, {
    beginTransaction: vi.fn(async () => {
      // The whole edit is time to log in for the refresh that follows it.
      expect(getConnection).toHaveBeenCalledTimes(2);
    }),
    commit: vi.fn(async () => undefined),
  });
  connection.query.mockResolvedValue([{ affectedRows, warningStatus: 0 }, []]);
  const edit = driver.runTransaction([
    { sql: "UPDATE t SET a = 1", expectedAffectedRows: 1 },
  ]);
  if (outcome === "committed") await edit;
  else await expect(edit).rejects.toThrow("affected 0");
  expect(connection.destroy).toHaveBeenCalledOnce();
  expect(connection.release).not.toHaveBeenCalled();
  expect(replacement.release).toHaveBeenCalledOnce();
});

it("keeps a session warm for table reads but never hands it to user SQL", async () => {
  const { driver, tracked } = harness();
  const used: string[] = [];
  const idle: ReturnType<typeof session>[] = [];
  let opened = 0;
  const session = () => {
    const name = `s${++opened}`;
    const connection = {
      connection: {},
      query: vi.fn(async (options: { sql: string } | string) => {
        const text = typeof options === "string" ? options : options.sql;
        used.push(`${name}: ${text}`);
        return [text === "DO 0" ? { serverStatus: 2 } : [], []];
      }),
      destroy: vi.fn(),
      release: vi.fn(() => idle.push(connection)),
    };
    (
      driver as unknown as { autocommitSessions: WeakSet<object> }
    ).autocommitSessions.add(connection.connection);
    return connection;
  };
  const first = session();
  idle.push(first);
  tracked.pool = { getConnection: async () => idle.pop() ?? session() };
  const read = () =>
    driver.query("SELECT COUNT(*) FROM t", [], {
      [GENERATED_TABLE_READ]: true,
    });
  await read();
  await read();
  expect(first.destroy).not.toHaveBeenCalled();
  // FOUND_ROWS() and SHOW WARNINGS of the read would be visible on s1.
  await driver.query("SELECT FOUND_ROWS()");
  expect(first.destroy).toHaveBeenCalledOnce();
  expect(used).toEqual([
    "s1: SELECT COUNT(*) FROM t",
    "s1: SELECT COUNT(*) FROM t",
    "s2: SELECT FOUND_ROWS()",
    "s2: DO 0",
  ]);
});

// A read paused at its first overflow row while the kill connection checks it.
function pausedScan(
  check: (sql: string) => Promise<unknown[]>,
  onResume: (command: Query) => void,
  timeoutMs = 1000,
) {
  const h = harness({ serverStatus: 2 }, timeoutMs);
  const native = h.connection.connection;
  const pause = vi.fn();
  let command: Query;
  const resume = vi.fn(() => onResume(command));
  Object.assign(native, { pause, resume });
  Object.assign(h.connection, { threadId: 42 });
  Object.assign(h.driver, {
    killQueryConnectionOptions: {},
    killTargets: new WeakMap([
      [
        native,
        { threadId: 42, identitySql: "SELECT identity", identity: "local" },
      ],
    ]),
    autocommitSessions: new WeakSet([native]),
  });
  const side = {
    query: vi.fn(async ({ sql: text }: { sql: string }) => [await check(text)]),
    destroy: vi.fn(),
  };
  const open = vi
    .spyOn(mysql, "createConnection")
    .mockResolvedValue(side as never);
  native.query.mockImplementation((cmd) => {
    command = cmd;
    cmd.emit("fields", [
      {
        name: "n",
        orgName: "n",
        schema: "app",
        table: "t",
        orgTable: "t",
        columnType: 3,
      },
    ]);
    cmd.emit("result", [1]);
    expect(open).not.toHaveBeenCalled();
    cmd.emit("result", [2]);
    if (!pause.mock.calls.length) cmd.emit("end");
    return cmd;
  });
  const verified = [{ connection_id: 43, server_identity: "local" }];
  const kills = () =>
    side.query.mock.calls.filter(([q]) => q.sql === "KILL QUERY 42").length;
  const run = () =>
    h.driver.query("SELECT * FROM app.t", [], {
      hardCap: 1,
      allowShortRead: true,
      readOnly: true,
      requestToken: 7,
    });
  return { ...h, pause, resume, side, open, verified, kills, run };
}

it.each([
  "kill",
  "view with late error",
  "catalog error",
  "late error",
])("resumes a paused scan and preserves diagnostics: %s", async (mode) => {
  const scan = pausedScan(
    async (text) => {
      if (mode === "catalog error") throw new Error("catalog unavailable");
      return text.includes("information_schema.tables") &&
        mode !== "view with late error"
        ? scan.verified
        : [];
    },
    (command) => {
      if (mode !== "catalog error") {
        command.emit(
          "error",
          Object.assign(new Error("late failure"), {
            errno: mode === "kill" ? 1317 : 1264,
            sqlState: mode === "kill" ? "70100" : "22003",
          }),
        );
      } else command.emit("result", [3]);
      command.emit("end");
    },
  );
  try {
    const result = await scan.run();
    expect(scan.pause).toHaveBeenCalledOnce();
    expect(scan.resume).toHaveBeenCalledOnce();
    expect(scan.kills()).toBe(mode === "kill" || mode === "late error" ? 1 : 0);
    expect(scan.side.destroy).toHaveBeenCalledOnce();
    expect(result.truncated).toBe(true);
    if (mode.endsWith("late error"))
      expect(result.error).toContain("late failure");
    else {
      expect(result.error).toBeUndefined();
      expect(result.rowCount).toBe(mode === "kill" ? 1 : 3);
    }
    expect(scan.sql).toEqual([
      "START TRANSACTION READ ONLY",
      "ROLLBACK",
      "DO 0",
    ]);
    expect(scan.connection.destroy).toHaveBeenCalledOnce();
    expect(scan.connection.release).not.toHaveBeenCalled();
  } finally {
    scan.open.mockRestore();
  }
});

it("never resumes a scan whose KILL got no answer, and never KILLs after a late check", async () => {
  // A KILL that may still arrive must not meet the connection's next statement.
  const unanswered = pausedScan(async (text) => {
    if (text.startsWith("KILL"))
      throw Object.assign(new Error("Query inactivity timeout"), {
        code: "PROTOCOL_SEQUENCE_TIMEOUT",
        fatal: true,
      });
    return text.includes("information_schema.tables")
      ? unanswered.verified
      : [];
  }, vi.fn());
  try {
    await expect(unanswered.run()).rejects.toThrow(/did not confirm/);
    expect(unanswered.resume).not.toHaveBeenCalled();
    expect(unanswered.kills()).toBe(1);
  } finally {
    unanswered.open.mockRestore();
  }

  vi.useFakeTimers();
  let answer!: (rows: unknown[]) => void;
  const late = pausedScan(
    (text) =>
      text.includes("information_schema.tables")
        ? new Promise((resolve) => {
            answer = resolve;
          })
        : Promise.resolve([]),
    (command) => {
      command.emit("result", [3]);
      command.emit("end");
    },
    10_000,
  );
  try {
    const result = late.run();
    await vi.advanceTimersByTimeAsync(2000);
    answer(late.verified);
    await expect(result).resolves.toMatchObject({ rowCount: 3 });
    expect(late.kills()).toBe(0);
  } finally {
    late.open.mockRestore();
  }
});

it.each([
  ["cancel", "SQL query cancelled."],
  ["time limit", "timed out"],
  ["unanswered KILL", "did not confirm"],
])("answers at once and frees a scan that ends while paused: %s", async (end, message) => {
  vi.useFakeTimers();
  const scan = pausedScan((text) => {
    if (!text.includes("information_schema.tables")) {
      return text.startsWith("KILL") && end === "unanswered KILL"
        ? Promise.reject(new Error("Query inactivity timeout"))
        : Promise.resolve(scan.verified);
    }
    return end === "unanswered KILL"
      ? Promise.resolve(scan.verified)
      : new Promise(() => undefined);
  }, vi.fn());
  const stream = { destroy: vi.fn() };
  const native = Object.assign(scan.connection.connection, { stream });
  const opened = new Set([native]);
  (
    scan.driver as unknown as { poolConnections: Map<unknown, unknown> }
  ).poolConnections.set(scan.tracked.pool, opened);
  const answer = scan.connection.query.getMockImplementation();
  // Nothing sent behind a paused read is ever answered.
  scan.connection.query.mockImplementation((options) =>
    scan.pause.mock.calls.length
      ? new Promise(() => undefined)
      : (answer?.(options) ?? Promise.reject(new Error("no answer"))),
  );
  try {
    const failure = scan.run().then(
      () => "",
      (error: Error) => error.message,
    );
    await vi.waitFor(() => expect(scan.pause).toHaveBeenCalledOnce());
    if (end === "cancel")
      await scan.driver.cancelCurrentOperation({
        operationName: "query",
        requestToken: 7,
        reason: "cancel",
      } as never);
    await vi.advanceTimersByTimeAsync(end === "time limit" ? 1000 : 0);
    expect(await Promise.race([failure, Promise.resolve("pending")])).toContain(
      message,
    );
    expect(scan.tracked.activeQueryConnectionSlots).toBe(0);
    expect(scan.connection.query).toHaveBeenCalledTimes(1);
    expect(scan.resume).not.toHaveBeenCalled();
    expect(scan.connection.destroy).toHaveBeenCalledOnce();
    expect(stream.destroy).toHaveBeenCalledOnce();
    expect(opened.size).toBe(0);
  } finally {
    scan.open.mockRestore();
  }
});

function failedTransactionHarness(failCleanup?: "DO 0" | "ROLLBACK") {
  const h = harness({ serverStatus: 3 });
  const nativeError = Object.assign(
    new Error("Table 'qa.missing' doesn't exist"),
    {
      code: "ER_NO_SUCH_TABLE",
      errno: 1146,
      sqlState: "42S02",
    },
  );
  h.connection.connection.query.mockImplementation((command) => {
    const text = Reflect.get(command, "sql") as string;
    h.sql.push(text);
    queueMicrotask(() => {
      if (text.includes("missing")) {
        command.emit("error", nativeError);
        return;
      }
      if (text.startsWith("SELECT")) {
        command.emit("fields", [{ name: "first_result", columnType: 3 }]);
        command.emit("result", [1]);
      } else command.emit("result", { affectedRows: 0 });
      command.emit("end");
    });
    return command;
  });
  h.connection.query.mockImplementation(async (input) => {
    const text = typeof input === "string" ? input : input.sql;
    h.sql.push(text);
    if (text === failCleanup) throw new Error(`failed ${failCleanup}`);
    if (text.includes("missing")) throw nativeError;
    if (text.startsWith("SELECT"))
      return [[[1]], [{ name: "first_result", columnType: 3 }]];
    return [
      { serverStatus: text === "ROLLBACK" ? 2 : 3, warningStatus: 0 },
      [],
    ];
  });
  return { ...h, nativeError };
}

describe("idle MySQL connections (real pool, fake server)", () => {
  async function idlePool(tls?: ConnectionConfig["tls"]) {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    let logins = 0;
    const open = new Set<unknown>();
    const sent: string[] = [];
    // Connections whose network died without a word, and logins in progress.
    const dead = new Set<unknown>();
    let heldLogins: Array<() => void> | undefined;
    const answer = {
      connection_id: 1,
      autocommit: 1,
      server_identity: "fake",
      sql_mode: "NO_BACKSLASH_ESCAPES",
    };
    const server = createServer((client) => {
      logins += 1;
      const socket = Reflect.get(client, "stream") as Socket;
      open.add(socket);
      socket.once("close", () => open.delete(socket));
      client.on("error", () => undefined);
      const login = () =>
        Reflect.get(client, "serverHandshake").call(client, {
          protocolVersion: 10,
          serverVersion: "8.0.0",
          connectionId: 1,
          statusFlags: 2,
          characterSet: 45,
          capabilityFlags: 0x00088201,
          authCallback: (_: unknown, done: (error: null) => void) => {
            done(null);
            Reflect.set(client, "sequenceId", 0);
          },
        });
      if (heldLogins) heldLogins.push(login);
      else login();
      client.on("ping", () => {
        sent.push("PING");
        if (dead.has(socket)) return;
        Reflect.set(client, "sequenceId", 1);
        Reflect.get(client, "writeOk").call(client);
        Reflect.set(client, "sequenceId", 0);
      });
      client.on("query", (sql: string) => {
        sent.push(dead.has(socket) ? `LOST ${sql}` : sql);
        if (dead.has(socket)) return;
        Reflect.set(client, "sequenceId", 1);
        if (sql === "DO 0") Reflect.get(client, "writeOk").call(client);
        else
          Reflect.get(client, "writeTextResult").call(
            client,
            [answer],
            Object.keys(answer).map((name) => ({
              catalog: "def",
              schema: "",
              table: "",
              orgTable: "",
              name,
              orgName: name,
              characterSet: 45,
              columnLength: 100,
              columnType: 253,
              flags: 0,
              decimals: 0,
            })),
          );
        Reflect.set(client, "sequenceId", 0);
      });
    });
    await new Promise<void>((resolve) => {
      (
        server as unknown as {
          listen(port: number, host: string, done: () => void): void;
        }
      ).listen(0, "127.0.0.1", resolve);
    });
    const { port } = (
      Reflect.get(server, "_server") as { address(): AddressInfo }
    ).address();
    const driver = new MySQLDriver({
      id: "idle",
      name: "MySQL",
      type: "mysql",
      host: "127.0.0.1",
      port,
      username: "test",
      ...(tls ? { tls } : {}),
    });
    // Socket data needs real time; performance.now() is not faked.
    const turns = async (done: () => boolean) => {
      const until = performance.now() + 2_000;
      while (!done() && performance.now() < until)
        await new Promise((resolve) => setImmediate(resolve));
    };
    return {
      driver,
      open,
      sent,
      turns,
      logins: () => logins,
      pings: () => sent.filter((sql) => sql === "PING").length,
      cutNetwork() {
        for (const socket of open) dead.add(socket);
      },
      holdLogins() {
        const held: Array<() => void> = [];
        heldLogins = held;
        return () => {
          for (const login of held) login();
        };
      },
      read: () =>
        driver.query("SELECT 1", [], { [GENERATED_TABLE_READ]: true }),
      natives: () =>
        [
          ...(
            driver as unknown as {
              poolConnections: Map<unknown, Set<{ stream: Socket }>>;
            }
          ).poolConnections.values(),
        ].flatMap((connections) => [...connections]),
      async close() {
        const disconnected = driver.disconnect();
        await vi.advanceTimersByTimeAsync(1_000);
        await disconnected;
        // Left by a failed check, they would hide it behind a timeout.
        for (const socket of open) (socket as Socket).destroy();
        await new Promise<void>((resolve) => {
          (server as unknown as { close(done: () => void): void }).close(
            resolve,
          );
        });
      },
    };
  }

  it("closes a connection idle for 2 minutes, and the next page logs in again", async () => {
    const { driver, open, turns, logins, read, close } = await idlePool();
    const preview = () => driver.materializePreviewSql("SELECT 'a\\', ?", [7]);
    try {
      await driver.connect();
      await read();
      // The cleanup compares wall-clock times once a second.
      vi.setSystemTime(Date.now() + 118_000);
      await vi.advanceTimersByTimeAsync(1_000);
      await read();
      expect(logins()).toBe(1);
      expect(preview()).toBe("SELECT 'a\\', 7");
      vi.setSystemTime(Date.now() + 121_000);
      await vi.advanceTimersByTimeAsync(1_000);
      await turns(() => open.size === 0);
      expect(open.size).toBe(0);
      // The mode of the server outlives its connections.
      expect(preview()).toBe("SELECT 'a\\', 7");
      await expect(read()).resolves.toMatchObject({ rowCount: 1 });
      expect(logins()).toBe(2);
    } finally {
      await close();
    }
    expect(vi.getTimerCount()).toBe(0);
  });

  it("pings a connection once after a pause, and never without one", async () => {
    const { driver, sent, logins, read, close } = await idlePool();
    try {
      await driver.connect();
      await read();
      sent.length = 0;
      await vi.advanceTimersByTimeAsync(4_900);
      await read();
      await vi.advanceTimersByTimeAsync(6_000);
      await read();
      await read();
      expect(sent).toEqual(["SELECT 1", "PING", "SELECT 1", "SELECT 1"]);
      await vi.advanceTimersByTimeAsync(6_000);
      await driver.listDatabases();
      expect(sent.filter((sql) => sql === "PING")).toHaveLength(2);
      expect(logins()).toBe(1);
    } finally {
      await close();
    }
  });

  it.each([
    "page",
    "user SQL",
    "catalog",
    "catalog without a deadline",
  ])("replaces dead idle connections within one ping limit (%s)", async (action) => {
    const pool = await idlePool();
    const { driver, sent, logins, turns, cutNetwork, close } = pool;
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    const timed = createTimeoutAwareDriver(
      driver,
      getDefaultDriverTimeoutSettings,
    );
    try {
      await driver.connect();
      // Three idle connections that no table read has marked as its own.
      await Promise.all([1, 2, 3].map(() => driver.listDatabases()));
      expect(logins()).toBe(3);
      await vi.advanceTimersByTimeAsync(6_000);
      cutNetwork();
      // The other side does not even close its half of a dead connection.
      const silent = [...pool.open] as Socket[];
      for (const socket of silent) socket.allowHalfOpen = true;
      const streams = pool.natives().map(({ stream }) => stream);
      sent.length = 0;
      const outcome = (
        action === "page"
          ? pool.read()
          : action === "user SQL"
            ? driver.query("SELECT 1")
            : (action === "catalog" ? timed : driver).listDatabases()
      ).then(
        () => "done",
        (error: Error) => error.message,
      );
      let settled = false;
      void outcome.then(() => {
        settled = true;
      });
      await turns(() => sent.length > 0);
      await vi.advanceTimersByTimeAsync(3_000);
      await turns(() => settled);
      expect(settled).toBe(true);
      expect(await outcome).toBe("done");
      expect(sent.filter((sql) => sql === "PING")).toHaveLength(1);
      expect(sent.filter((sql) => sql.startsWith("LOST"))).toEqual([]);
      expect(logins()).toBe(4);
      const closed = streams.map(({ destroyed }) => destroyed);
      for (const socket of silent) socket.destroy();
      expect(closed).toEqual([true, true, true]);
      expect(pool.natives()).toHaveLength(1);
      expect(lost).not.toHaveBeenCalled();
    } finally {
      await close();
    }
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each([
    0, 3_600_000,
  ])("uses a new connection however long its login took (clock set back by %i ms)", async (back) => {
    const pool = await idlePool();
    try {
      await pool.driver.connect();
      await vi.advanceTimersByTimeAsync(6_000);
      pool.cutNetwork();
      const release = pool.holdLogins();
      const page = pool.read();
      await pool.turns(() => pool.pings() > 0);
      vi.setSystemTime(Date.now() - back);
      await vi.advanceTimersByTimeAsync(3_000);
      await pool.turns(() => pool.logins() === 2);
      await vi.advanceTimersByTimeAsync(8_000);
      release();
      await expect(page).resolves.toMatchObject({ rowCount: 1 });
      expect(pool.pings()).toBe(1);
      expect(pool.logins()).toBe(2);
    } finally {
      await pool.close();
    }
  });

  it.each([
    ["cancel", "SQL query cancelled before execution."],
    ["disconnect", "Pool is closed."],
  ])("sends nothing after a %s during the ping", async (how, message) => {
    const pool = await idlePool();
    try {
      await pool.driver.connect();
      await vi.advanceTimersByTimeAsync(6_000);
      pool.cutNetwork();
      pool.sent.length = 0;
      const query = pool.driver.query("DELETE FROM t", [], { requestToken: 7 });
      const failed = expect(query).rejects.toThrow(message);
      await pool.turns(() => pool.pings() > 0);
      if (how === "cancel") {
        await pool.driver.cancelCurrentOperation({
          reason: "user",
          operationName: "query",
          requestToken: 7,
        } as never);
      } else {
        const disconnected = pool.driver.disconnect();
        await vi.advanceTimersByTimeAsync(1_000);
        await disconnected;
      }
      await failed;
      expect(isQueryNotSent(await query.catch((error) => error))).toBe(true);
      expect(pool.sent).toEqual(["PING"]);
      expect(pool.logins()).toBe(1);
    } finally {
      await pool.close();
    }
    expect(vi.getTimerCount()).toBe(0);
  });

  it("ends a login that gets no answer when it disconnects", async () => {
    const pool = await idlePool();
    try {
      await pool.driver.connect();
      await vi.advanceTimersByTimeAsync(6_000);
      pool.cutNetwork();
      pool.holdLogins();
      let outcome = "";
      void pool.read().catch((error: Error) => {
        outcome = error.message;
      });
      await pool.turns(() => pool.pings() > 0);
      await vi.advanceTimersByTimeAsync(3_000);
      await pool.turns(() => pool.logins() === 2);
      const disconnected = pool.driver.disconnect();
      await vi.advanceTimersByTimeAsync(1_000);
      await disconnected;
      await pool.turns(() => outcome !== "");
      expect(outcome).toBe("Pool is closed.");
    } finally {
      await pool.close();
    }
    expect(vi.getTimerCount()).toBe(0);
  });

  it("reports the loss of an idle connection, but not of one it has closed", async () => {
    const { driver, read, natives, close } = await idlePool();
    const lost = vi.fn();
    driver.onDidLoseConnection(lost);
    const unreachable = () =>
      Object.assign(new Error("read EHOSTUNREACH"), { code: "EHOSTUNREACH" });
    try {
      await driver.connect();
      const [closed] = natives();
      vi.advanceTimersByTime(122_000);
      closed.stream.destroy(unreachable());
      await read();
      expect(lost).not.toHaveBeenCalled();
      const [idle] = natives();
      expect(idle).not.toBe(closed);
      idle.stream.destroy(unreachable());
      await new Promise((resolve) => setImmediate(resolve));
      expect(lost).toHaveBeenCalledOnce();
    } finally {
      await close();
    }
  });

  it.each([
    undefined,
    {
      mode: "requireTrustServerCertificate" as const,
      serverNameOverride: "db.internal",
    },
  ])("probes a silent connection after 30 s (TLS %o)", async (tls) => {
    const keepAlive = vi.spyOn(Socket.prototype, "setKeepAlive");
    const { driver, close } = await idlePool(tls);
    try {
      // The fake server has no TLS: only the TCP connection matters here.
      await driver.connect().catch(() => undefined);
      expect(keepAlive).toHaveBeenCalledWith(true, 30_000);
    } finally {
      keepAlive.mockRestore();
      await close();
    }
  });
});

const UNFINISHED_SCRIPT = "START TRANSACTION; UPDATE accounts SET balance=0";

describe("MySQL arbitrary-query transaction and session isolation", () => {
  it("refuses a script of several statements without a hardCap before sending any of them", async () => {
    const { driver, connection, sql } = harness();
    await expect(driver.query("SELECT 1; SELECT 2")).rejects.toThrow(
      "[RapiDB] A MySQL script of several statements requires a query hardCap.",
    );
    expect(sql).toEqual([]);
    expect(connection.query).not.toHaveBeenCalled();
    expect(connection.connection.query).not.toHaveBeenCalled();
  });

  it.each([
    ["SET sql_mode = ''; SELECT 'it\\'s; one'", "changes sql_mode"],
    ["SELECT 1; /* open", "Unterminated MySQL block comment"],
  ])("marks the refusal of %j as not sent", async (script, message) => {
    const { driver, connection } = harness();
    const error = await driver
      .query(script, undefined, { hardCap: 10 })
      .catch((reason: unknown) => reason);
    expect(String(error)).toContain(message);
    expect(isQueryNotSent(error)).toBe(true);
    expect(connection.query).not.toHaveBeenCalled();
    expect(connection.connection.query).not.toHaveBeenCalled();
  });

  it("marks a script as not sent when the session's sql_mode cannot be read", async () => {
    const { driver, connection } = harness();
    connection.query.mockRejectedValue(new Error("read ECONNRESET"));
    const error = await driver
      .query("SELECT 'it\\'s; one'; SELECT 2", undefined, { hardCap: 10 })
      .catch((reason: unknown) => reason);
    expect(String(error)).toContain("ECONNRESET");
    expect(isQueryNotSent(error)).toBe(true);
    expect(connection.connection.query).not.toHaveBeenCalled();
  });

  it("does not turn cancellation during cleanup of a capped script into a recovered result", async () => {
    vi.useFakeTimers();
    const h = failedTransactionHarness();
    const query = h.connection.query.getMockImplementation();
    if (!query) throw new Error("Expected transaction query fixture");
    h.connection.query.mockImplementation(async (input) =>
      (typeof input === "string" ? input : input.sql) === "ROLLBACK"
        ? new Promise(() => {})
        : query(input),
    );
    const outcome = h.driver
      .query(
        "BEGIN; SELECT 1 AS first_result; SELECT * FROM missing",
        undefined,
        {
          hardCap: 1,
          requestToken: 9,
        },
      )
      .catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(0);
    await h.driver.cancelCurrentOperation({
      operationName: "query",
      requestToken: 9,
      reason: "manual",
    });
    expect(String(await outcome)).toMatch(/cancelled/);
    expect(h.connection.destroy).toHaveBeenCalledOnce();
    expect(h.tracked.activeQueryOperations.size).toBe(0);
    expect(h.tracked.activeQueryConnectionSlots).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("retains the native error alongside a cleanup timeout and closes its lease", async () => {
    vi.useFakeTimers();
    const h = failedTransactionHarness();
    const query = h.connection.query.getMockImplementation();
    if (!query) throw new Error("Expected transaction query fixture");
    h.connection.query.mockImplementation(async (input) =>
      (typeof input === "string" ? input : input.sql) === "ROLLBACK"
        ? new Promise(() => {})
        : query(input),
    );
    const pending = h.driver.query(
      "BEGIN; SELECT 1 AS first_result; SELECT * FROM missing",
      undefined,
      { hardCap: 1 },
    );
    await vi.advanceTimersByTimeAsync(1000);
    const result = await pending;
    expect(result.rows).toEqual([{ __col_0: 1 }]);
    expect(result.error).toContain(h.nativeError.message);
    expect(result.error).toMatch(/Query cleanup:.*timed out/);
    expect(h.connection.destroy).toHaveBeenCalledOnce();
    expect(h.tracked.activeQueryConnectionSlots).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("retains the native error and completed SELECT when cleanup rolls back an unfinished transaction of a capped script", async () => {
    const h = failedTransactionHarness();
    const result = await h.driver.query(
      "BEGIN; SELECT 1 AS first_result; SELECT * FROM missing; COMMIT",
      undefined,
      { hardCap: 1 },
    );
    expect(result.resultSets).toMatchObject([
      { rows: [{ __col_0: 1 }], rowCount: 1, truncated: false },
    ]);
    expect(result.resultSets?.[0]).not.toHaveProperty("partial", true);
    expect(result.error).toContain(h.nativeError.message);
    expect(result.error).toContain(
      "Unfinished MySQL transaction was rolled back",
    );
    expect(h.sql).toEqual([
      "BEGIN",
      "SELECT 1 AS first_result",
      "SELECT * FROM missing",
      "DO 0",
      "ROLLBACK",
    ]);
    expect(h.connection.destroy).toHaveBeenCalledOnce();
    expect(h.connection.release).not.toHaveBeenCalled();
    expect(h.tracked.activeQueryConnectionSlots).toBe(0);
    expect(h.tracked.activeQueryOperations.size).toBe(0);
  });

  it.each([
    "DO 0",
    "ROLLBACK",
  ] as const)("retains both diagnostics and rows when capped query cleanup fails at %s", async (failCleanup) => {
    const h = failedTransactionHarness(failCleanup);
    const result = await h.driver.query(
      "BEGIN; SELECT 1 AS first_result; SELECT * FROM missing",
      undefined,
      { hardCap: 1 },
    );
    expect(result.rows).toEqual([{ __col_0: 1 }]);
    expect(result.error).toContain(h.nativeError.message);
    expect(result.error).toContain(`Query cleanup: failed ${failCleanup}`);
    expect(h.connection.destroy).toHaveBeenCalledOnce();
    expect(h.connection.release).not.toHaveBeenCalled();
    expect(h.tracked.activeQueryConnectionSlots).toBe(0);
  });

  it("keeps multi-result rows when read-only rollback fails", async () => {
    const { driver, connection, sql } = harness();
    connection.connection.query.mockImplementation((command) => {
      const text = Reflect.get(command, "sql") as string;
      sql.push(text);
      queueMicrotask(() => {
        const first = text.startsWith("SELECT 1 AS first_result");
        command.emit("fields", [
          { name: first ? "first_result" : "second_result", columnType: 3 },
        ]);
        command.emit("result", [first ? 1 : 2]);
        command.emit("end");
      });
      return command;
    });
    connection.query.mockImplementation(async (input) => {
      const text = typeof input === "string" ? input : input.sql;
      sql.push(text);
      if (text === "ROLLBACK") throw new Error("rollback refused");
      return [[], []];
    });

    const result = await driver.query(
      "SELECT 1 AS first_result; SELECT 2 AS second_result",
      undefined,
      { readOnly: true, hardCap: 10 },
    );

    expect(result.resultSets?.map((set) => set.rows)).toEqual([
      [{ __col_0: 1 }],
      [{ __col_0: 2 }],
    ]);
    expect(result.error).toContain("Query returned results");
    expect(result.error).toContain("rollback refused");
    expect(result.error).toContain("connection was discarded");
    expect(result.error).not.toContain("MySQL");
    expect(sql).toEqual([
      "START TRANSACTION READ ONLY",
      "SELECT 1 AS first_result",
      "SELECT 2 AS second_result",
      "ROLLBACK",
    ]);
    expect(connection.destroy).toHaveBeenCalledOnce();
  });

  it.each([
    false,
    true,
  ])("fails a read-only table page if its %s skipCount lease fails cleanup, then the editor uses a fresh lease", async (skipCount) => {
    const { driver, connection, sql, tracked } = harness();
    const next = harness();
    tracked.pool = {
      getConnection: vi
        .fn()
        .mockResolvedValueOnce(connection)
        .mockResolvedValueOnce(next.connection),
    };
    vi.spyOn(driver, "describeColumns").mockResolvedValue([
      {
        name: "id",
        type: "int",
        nativeType: "int",
        category: "integer",
        nullable: false,
        isPrimaryKey: true,
        isForeignKey: false,
        filterable: true,
        filterOperators: [],
        valueSemantics: "plain",
      },
    ]);
    connection.query.mockImplementation(async (input) => {
      const text = typeof input === "string" ? input : input.sql;
      sql.push(text);
      if (text === "ROLLBACK") throw new Error("rollback refused");
      if (text.startsWith("SELECT"))
        return [[[1]], [{ name: "id", columnType: 3 }]];
      return [[], []];
    });
    await expect(
      driver.readTablePage({
        database: "db",
        schema: "db",
        table: "t",
        page: 1,
        pageSize: 10,
        filters: [],
        sort: null,
        skipCount,
        readOnly: true,
        omitRowIdentity: true,
      }),
    ).rejects.toThrow(
      /Read-only transaction rollback failed: rollback refused; the connection was discarded/,
    );
    expect(connection.destroy).toHaveBeenCalledOnce();
    expect(connection.release).not.toHaveBeenCalled();
    expect(sql.filter((text) => text.startsWith("SELECT"))).toHaveLength(1);
    await expect(driver.query("SELECT 2")).resolves.not.toHaveProperty("error");
    expect(next.sql).toEqual(["SELECT 2", "DO 0"]);
  });

  it.each([
    0, 1,
  ])("reads a 4096-column table page whose TIMESTAMP key adds a 4097th result column (server adds %i unrequested columns)", async (unrequested) => {
    const { driver, connection, sql } = harness();
    const column = (
      name: string,
      nativeType: string,
      isPrimaryKey = false,
    ) => ({
      name,
      type: nativeType,
      nativeType,
      category: "integer" as const,
      nullable: false,
      isPrimaryKey,
      isForeignKey: false,
      filterable: true,
      filterOperators: [],
      valueSemantics: "plain" as const,
    });
    vi.spyOn(driver, "describeColumns").mockResolvedValue([
      { ...column("ts", "timestamp", true), primaryKeyOrdinal: 1 },
      ...Array.from({ length: 4095 }, (_, n) => column(`c${n}`, "tinyint")),
    ]);
    connection.query.mockImplementation(async (input) => {
      const text = typeof input === "string" ? input : input.sql;
      sql.push(text);
      if (!text.startsWith("SELECT")) return [{ serverStatus: 2 }, []];
      if (text.startsWith("SELECT COUNT"))
        return [[[1]], [{ name: "cnt", columnType: 8 }]];
      const width =
        (text.match(/ AS `__rapidb_col_\d+`/g)?.length ?? 0) + unrequested;
      return [
        [Array.from({ length: width }, (_, n) => n)],
        Array.from({ length: width }, (_, n) => ({
          name: `__rapidb_col_${n}`,
          columnType: 3,
        })),
      ];
    });
    const page = driver.readTablePage({
      database: "db",
      schema: "db",
      table: "wide",
      page: 1,
      pageSize: 10,
      filters: [],
      sort: null,
      skipCount: false,
    });
    if (unrequested > 0) {
      await expect(page).rejects.toThrow(
        "[RapiDB] The MySQL table page result was dropped by the result size limit.",
      );
      return;
    }
    expect(await page).toMatchObject({
      totalCount: 1,
      rows: [{ c4094: 4095 }],
    });
  });

  it("still drops an arbitrary query result wider than 4096 columns and reports it", async () => {
    const { driver, connection } = harness();
    connection.query.mockImplementation(async (input) =>
      (typeof input === "string" ? input : input.sql) === "SELECT wide"
        ? [
            [Array(4097).fill(1)],
            Array.from({ length: 4097 }, (_, n) => ({
              name: `c${n}`,
              columnType: 3,
            })),
          ]
        : [{ serverStatus: 2 }, []],
    );
    expect(await driver.query("SELECT wide")).toMatchObject({
      columns: [],
      rows: [],
      resultSetsTruncated: true,
    });
  });

  async function expectRefusedBeforeConnection(
    script: string,
    params: unknown[] | undefined,
    hardCap: number | undefined,
  ) {
    const { driver, connection, sql, tracked } = harness();
    const pool = tracked.pool as { getConnection: ReturnType<typeof vi.fn> };
    const error = await driver
      .query(script, params, { hardCap })
      .catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).toBe(MYSQL_EXECUTABLE_COMMENT_MESSAGE);
    expect(isQueryNotSent(error)).toBe(true);
    expect(sql).toEqual([]);
    expect(pool.getConnection).not.toHaveBeenCalled();
    expect(connection.destroy).not.toHaveBeenCalled();
    expect(tracked.activeQueryConnectionSlots).toBe(0);
  }

  it.each([
    ["SELECT 1; /*!50000 DROP TABLE x */", undefined, 10],
    ["SELECT 1 -- \r/*M!100100 , 2 */\n", undefined, undefined],
    ["SELECT ? /*!50000 , 1 */", [1], undefined],
    ["SELECT 'a\\'; /*!50000 DROP TABLE x */ -- '", undefined, 10],
  ])(
    "refuses an executable comment before taking a connection: %j",
    expectRefusedBeforeConnection,
  );

  it("refuses an executable comment with its own statement scanner when the pre-flight detector misses it", async () => {
    detector.misses = true;
    try {
      await expectRefusedBeforeConnection(
        "SELECT 1; /*!50000 DROP TABLE x */",
        undefined,
        10,
      );
    } finally {
      detector.misses = false;
    }
  });

  it("sends executable-comment characters inside a string and a quoted identifier", async () => {
    const { driver, sql } = harness();
    const text = `SELECT '/*!50000 x */' FROM ${driver.quoteIdentifier("a`/*!50000 x */b")}`;
    await driver.query(text);
    expect(sql).toEqual([text, "DO 0"]);
  });

  it("keeps the native query error when read-only rollback also fails", async () => {
    const { driver, connection, sql } = harness();
    connection.query.mockImplementation(async (input) => {
      const text = typeof input === "string" ? input : input.sql;
      sql.push(text);
      if (text === "ROLLBACK") throw new Error("rollback refused");
      if (text === "SELECT FROM")
        throw new Error("ER_PARSE_ERROR: SELECT FROM");
      return [[], []];
    });

    await expect(
      driver.query("SELECT FROM", undefined, { readOnly: true }),
    ).rejects.toMatchObject({
      name: "AggregateError",
      message: expect.stringContaining(
        "ER_PARSE_ERROR: SELECT FROM; Read-only transaction rollback failed: rollback refused",
      ),
    });
    expect(sql).toEqual([
      "START TRANSACTION READ ONLY",
      "SELECT FROM",
      "ROLLBACK",
    ]);
    expect(connection.destroy).toHaveBeenCalledOnce();
  });

  it.each([
    ["START TRANSACTION", undefined, undefined],
    [UNFINISHED_SCRIPT, 1, undefined],
    [UNFINISHED_SCRIPT, undefined, [1]],
    [UNFINISHED_SCRIPT, 1, [1]],
  ])("rejects unfinished transactions in all query paths (%s, cap=%s, params=%s)", async (script, hardCap, params) => {
    const { driver, connection, sql, tracked } = harness({ serverStatus: 3 });
    await expect(driver.query(script, params, { hardCap })).rejects.toThrow(
      /Unfinished.*rolled back/,
    );
    expect(sql.slice(-2)).toEqual(["DO 0", "ROLLBACK"]);
    expect(connection.destroy).toHaveBeenCalledOnce();
    expect(connection.release).not.toHaveBeenCalled();
    expect(tracked.activeQueryConnectionSlots).toBe(0);
    expect(tracked.activeQueryOperations.size).toBe(0);
  });

  it.each([
    "SELECT 1",
    "START TRANSACTION; UPDATE accounts SET balance=0; COMMIT",
    "START TRANSACTION; UPDATE accounts SET balance=0; ROLLBACK",
    "USE other_db; SET autocommit=0; SET sql_mode=''",
  ])("discards session state even after success: %s", async (script) => {
    const { driver, connection, sql } = harness();
    await driver.query(script, undefined, {
      hardCap: script.includes(";") ? 1 : undefined,
    });
    expect(sql.at(-1)).toBe("DO 0");
    expect(connection.release).not.toHaveBeenCalled();
    expect(connection.destroy).toHaveBeenCalledOnce();
  });

  it.each([
    {},
    [],
    { serverStatus: -1 },
    { serverStatus: 1.5 },
    { serverStatus: 65536 },
  ])("fails closed on invalid status %j", async (status) => {
    const { driver, connection } = harness(status);
    await expect(driver.query("SELECT 1")).rejects.toThrow(/Cannot verify/);
    expect(connection.destroy).toHaveBeenCalledOnce();
  });

  it.each([
    "SELECT 1",
    "DO 0",
    "ROLLBACK",
  ])("preserves failures and discards connection when %s fails", async (failAt) => {
    const { driver, connection } = harness({ serverStatus: 3 });
    connection.query.mockImplementation(async (options) => {
      const sql = typeof options === "string" ? options : options.sql;
      if (sql === failAt) throw new Error(`failed ${failAt}`);
      return [{ serverStatus: 3 }, []];
    });
    await expect(driver.query("SELECT 1")).rejects.toThrow(`failed ${failAt}`);
    expect(connection.destroy).toHaveBeenCalledOnce();
    expect(connection.release).not.toHaveBeenCalled();
  });

  it.each([
    "DO 0",
    "ROLLBACK",
  ])("settles cancellation/timeout while %s is hung", async (hangAt) => {
    for (const cancel of [true, false]) {
      vi.useFakeTimers();
      const { driver, connection, tracked } = harness({ serverStatus: 3 });
      connection.query.mockImplementation(async (options) => {
        const sql = typeof options === "string" ? options : options.sql;
        if (sql === hangAt) return new Promise(() => {});
        return [{ serverStatus: 3 }, []];
      });
      const outcome = driver
        .query("SELECT 1", undefined, { requestToken: 9 })
        .catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(0);
      if (cancel)
        await driver.cancelCurrentOperation({
          operationName: "query",
          requestToken: 9,
          reason: "manual",
        });
      else await vi.advanceTimersByTimeAsync(1000);
      expect(String(await outcome)).toMatch(cancel ? /cancelled/ : /timed out/);
      expect(connection.destroy).toHaveBeenCalledOnce();
      expect(connection.release).not.toHaveBeenCalled();
      expect(tracked.activeQueryConnectionSlots).toBe(0);
      expect(vi.getTimerCount()).toBe(0);
      vi.useRealTimers();
    }
  });
});
