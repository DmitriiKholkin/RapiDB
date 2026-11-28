import { beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionReleaseParticipant } from "../../src/extension/connectionManager";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";
import { MockEventEmitter } from "../support/mockVscode";

const events: string[] = [];
const drivers: FakeDriver[] = [];
// How long a connection's driver takes to close, in milliseconds.
const closeDelays = new Map<string, number>();
const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

class FakeDriver {
  connected = false;
  disconnectCalls = 0;

  constructor(readonly config: { id: string }) {
    drivers.push(this);
  }

  async connect(): Promise<void> {
    this.connected = true;
  }

  async disconnect(): Promise<void> {
    this.disconnectCalls += 1;
    events.push(`driver ${this.config.id} closing`);
    const delay = closeDelays.get(this.config.id);
    await (delay === undefined ? Promise.resolve() : wait(delay));
    this.connected = false;
    events.push(`driver ${this.config.id} closed`);
  }

  isConnected(): boolean {
    return this.connected;
  }

  getCapabilities() {
    return { tabularRead: "sql" };
  }
}

function driverFactory() {
  return {
    DynamoDBDriver: FakeDriver,
    ElasticsearchDriver: FakeDriver,
    MSSQLDriver: FakeDriver,
    MongoDBDriver: FakeDriver,
    MySQLDriver: FakeDriver,
    OracleDriver: FakeDriver,
    PostgresDriver: FakeDriver,
    RedisDriver: FakeDriver,
    SQLiteDriver: FakeDriver,
  };
}

vi.mock("vscode", () => ({
  EventEmitter: MockEventEmitter,
  ProgressLocation: { Window: 10 },
  window: {},
}));
vi.mock("../../src/extension/dbDrivers/dynamodb", driverFactory);
vi.mock("../../src/extension/dbDrivers/elasticsearch", driverFactory);
vi.mock("../../src/extension/dbDrivers/mssql", driverFactory);
vi.mock("../../src/extension/dbDrivers/mongodb", driverFactory);
vi.mock("../../src/extension/dbDrivers/mysql", driverFactory);
vi.mock("../../src/extension/dbDrivers/oracle", driverFactory);
vi.mock("../../src/extension/dbDrivers/postgres", driverFactory);
vi.mock("../../src/extension/dbDrivers/redis", driverFactory);
vi.mock("../../src/extension/dbDrivers/sqlite", driverFactory);

function redis(id: string): ConnectionConfig {
  return { id, name: id, type: "redis", host: "localhost", port: 6379 };
}

type Manager = Awaited<ReturnType<typeof createManager>>;

async function createManager(...configs: ConnectionConfig[]) {
  const { ConnectionManager } = await import(
    "../../src/extension/connectionManager"
  );
  const store = new FakeConnectionManagerStore();
  store.setConnections(configs);
  const manager = new ConnectionManager(
    createExtensionContextStub() as never,
    store,
  );
  for (const config of configs) await manager.connectTo(config.id);
  return manager;
}

beforeEach(() => {
  events.splice(0);
  drivers.splice(0);
  closeDelays.clear();
});

describe("ConnectionManager release participants", () => {
  it("asks a participant to let go before the driver is closed, and tells it when that is done", async () => {
    const manager = await createManager(redis("one"));
    let driverClosed = false;
    manager.registerConnectionReleaseParticipant(async (id, closed) => {
      events.push(`participant asked for ${id}`);
      void closed.then(() => {
        driverClosed = true;
        events.push("participant told");
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      events.push("participant let go");
    });
    const disconnected = vi.fn();
    manager.onDidDisconnect(disconnected);

    await manager.disconnectFrom("one");

    expect(events).toEqual([
      "participant asked for one",
      "participant let go",
      "driver one closing",
      "driver one closed",
      "participant told",
    ]);
    expect(driverClosed).toBe(true);
    expect(disconnected.mock.calls).toEqual([["one"]]);
    await manager.dispose();
  });

  it.each([
    [
      "throws",
      (() => {
        throw new Error("participant threw");
      }) as unknown as ConnectionReleaseParticipant,
      100,
    ],
    [
      "rejects",
      (async () => {
        throw new Error("participant rejected");
      }) as ConnectionReleaseParticipant,
      100,
    ],
    // Given up on after the cleanup budget of 1.5 seconds.
    [
      "never answers",
      (() => new Promise<void>(() => {})) as ConnectionReleaseParticipant,
      2_500,
    ],
  ])("completes the disconnect when a participant %s", async (label, participant, withinMs) => {
    const manager = await createManager(redis("one"));
    const registration =
      manager.registerConnectionReleaseParticipant(participant);
    // A second, well-behaved participant is still asked.
    const other = vi.fn(async () => undefined);
    manager.registerConnectionReleaseParticipant(other);
    const disconnected = vi.fn();
    manager.onDidDisconnect(disconnected);
    const startedAt = performance.now();

    await expect(manager.disconnectFrom("one")).resolves.toBeUndefined();

    const took = performance.now() - startedAt;
    expect(took).toBeLessThan(withinMs);
    if (label === "never answers") expect(took).toBeGreaterThan(1_400);
    expect(other).toHaveBeenCalledOnce();
    expect(drivers[0].disconnectCalls).toBe(1);
    expect(manager.isConnected("one")).toBe(false);
    expect(manager.getDriver("one")).toBeUndefined();
    expect(disconnected.mock.calls).toEqual([["one"]]);

    // The connection can be used again afterwards.
    registration.dispose();
    await manager.connectTo("one");
    expect(manager.isConnected("one")).toBe(true);
    await manager.dispose();
  });

  it.each([
    ["Disconnect All", (manager: Manager) => manager.disconnectAll()],
    ["dispose", (manager: Manager) => manager.dispose()],
  ])("asks once for all connections on %s, before any driver is closed", async (_label, close) => {
    const manager = await createManager(redis("one"), redis("two"));
    const asked: Array<string | undefined> = [];
    let driversClosed = false;
    manager.registerConnectionReleaseParticipant(async (id, closed) => {
      asked.push(id);
      events.push(`participant asked for ${id ?? "all"}`);
      void closed.then(() => {
        driversClosed = drivers.every((driver) => !driver.connected);
      });
    });

    await close(manager);

    // Once, for every connection together: not again per connection.
    expect(asked).toEqual([undefined]);
    expect(events[0]).toBe("participant asked for all");
    expect(drivers.map((driver) => driver.disconnectCalls)).toEqual([1, 1]);
    // Told that it may open handles again only when both drivers are closed.
    expect(driversClosed).toBe(true);
    await manager.dispose();
  });

  it.each([
    ["Disconnect All", (manager: Manager) => manager.disconnectAll()],
    ["dispose", (manager: Manager) => manager.dispose()],
  ])("gives up on a participant that never answers once, not once per connection, on %s", async (_label, close) => {
    const manager = await createManager(redis("one"), redis("two"));
    manager.registerConnectionReleaseParticipant(
      () => new Promise<void>(() => {}),
    );
    const startedAt = performance.now();

    await close(manager);

    // The cleanup budget of 1.5 seconds, spent a single time.
    const took = performance.now() - startedAt;
    expect(took).toBeGreaterThan(1_400);
    expect(took).toBeLessThan(2_500);
    expect(drivers.map((driver) => driver.disconnectCalls)).toEqual([1, 1]);
    await manager.dispose();
  });

  it("asks per connection again after Disconnect All has finished", async () => {
    const manager = await createManager(redis("one"), redis("two"));
    const asked: Array<string | undefined> = [];
    manager.registerConnectionReleaseParticipant(async (id) => {
      asked.push(id);
    });
    await manager.disconnectAll();
    await manager.connectTo("one");

    await manager.disconnectFrom("one");

    expect(asked).toEqual([undefined, "one"]);
    await manager.dispose();
  });

  it("asks for a connection that is connected and disconnected while Disconnect All is under way", async () => {
    const manager = await createManager(redis("one"), redis("late"));
    await manager.disconnectFrom("late");
    events.splice(0);
    closeDelays.set("one", 150);
    closeDelays.set("late", 400);
    const asked: Array<string | undefined> = [];
    manager.registerConnectionReleaseParticipant(async (id, closed) => {
      asked.push(id);
      events.push(`participant asked for ${id ?? "all"}`);
      void closed.then(() => {
        events.push(`participant told for ${id ?? "all"}`);
      });
    });

    const all = manager.disconnectAll();
    await wait(20);
    await manager.connectTo("late");
    const late = manager.disconnectFrom("late");
    await all;
    await late;

    // Disconnect All did not ask for "late", so its own disconnect does, and
    // holds the participant until the late driver is closed.
    expect(asked).toEqual([undefined, "late"]);
    expect(events).toEqual([
      "participant asked for all",
      "driver one closing",
      "participant asked for late",
      "driver late closing",
      "driver one closed",
      "participant told for all",
      "driver late closed",
      "participant told for late",
    ]);
    await manager.dispose();
  });

  it("asks again for a connection that Disconnect All has already closed and that is reconnected meanwhile", async () => {
    const manager = await createManager(redis("one"), redis("two"));
    closeDelays.set("two", 300);
    const asked: Array<string | undefined> = [];
    manager.registerConnectionReleaseParticipant(async (id, closed) => {
      asked.push(id);
      events.push(`participant asked for ${id ?? "all"}`);
      void closed.then(() => {
        events.push(`participant told for ${id ?? "all"}`);
      });
    });

    const all = manager.disconnectAll();
    await wait(20);
    // "one" is closed by now; "two" keeps Disconnect All going.
    await manager.connectTo("one");
    closeDelays.set("one", 500);
    const again = manager.disconnectFrom("one");
    await all;
    await again;

    expect(asked).toEqual([undefined, "one"]);
    expect(events).toEqual([
      "participant asked for all",
      "driver one closing",
      "driver two closing",
      "driver one closed",
      "participant asked for one",
      "driver one closing",
      "driver two closed",
      "participant told for all",
      "driver one closed",
      "participant told for one",
    ]);
    await manager.dispose();
  });

  it("reports the failure of every participant, not only the first", async () => {
    const manager = await createManager(redis("one"));
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    try {
      manager.registerConnectionReleaseParticipant(async () => {
        throw new Error("failure A");
      });
      manager.registerConnectionReleaseParticipant(() => {
        throw new Error("failure B");
      });
      manager.registerConnectionReleaseParticipant(async () => undefined);

      await manager.disconnectFrom("one");

      const failures = logs
        .filter((record) => record.level === "error")
        .map((record) => `${record.context} ${record.message}`);
      expect(failures).toHaveLength(2);
      expect(failures[0]).toContain(
        "Release of other database handles for one failed during cleanup",
      );
      expect(failures.join("\n")).toContain("failure A");
      expect(failures.join("\n")).toContain("failure B");
      expect(drivers[0].disconnectCalls).toBe(1);
    } finally {
      restore();
      await manager.dispose();
    }
  });

  it("asks for a connection that has no driver here, and not at all once the registration is disposed", async () => {
    const manager = await createManager();
    const participant = vi.fn<ConnectionReleaseParticipant>(
      async () => undefined,
    );
    const registration =
      manager.registerConnectionReleaseParticipant(participant);

    await manager.disconnectFrom("never-opened");
    expect(participant).toHaveBeenCalledOnce();
    expect(participant.mock.calls[0][0]).toBe("never-opened");

    registration.dispose();
    await manager.disconnectFrom("never-opened");
    expect(participant).toHaveBeenCalledOnce();
    await manager.dispose();
  });
});
