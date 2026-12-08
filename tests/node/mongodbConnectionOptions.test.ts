import { beforeEach, describe, expect, it, vi } from "vitest";

const mongoClientMocks = vi.hoisted(() => ({
  connect: vi.fn().mockResolvedValue(undefined),
  close: vi.fn().mockResolvedValue(undefined),
  db: vi.fn(),
  constructorCalls: [] as Array<{
    uri: string;
    options: Record<string, unknown>;
  }>,
}));

vi.mock("mongodb", async (importOriginal) => {
  const actual = await importOriginal<typeof import("mongodb")>();

  class MockMongoClient {
    constructor(uri: string, options: Record<string, unknown> = {}) {
      mongoClientMocks.constructorCalls.push({ uri, options });
    }

    connect = mongoClientMocks.connect;
    close = mongoClientMocks.close;
    db = mongoClientMocks.db;
    on = vi.fn(() => this);
  }

  return {
    ...actual,
    MongoClient: MockMongoClient,
  };
});

import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";

describe("MongoDBDriver — connect()", () => {
  beforeEach(() => {
    mongoClientMocks.constructorCalls.length = 0;
    mongoClientMocks.connect.mockClear().mockResolvedValue(undefined);
    mongoClientMocks.close.mockClear().mockResolvedValue(undefined);
    mongoClientMocks.db.mockClear().mockReturnValue({
      listCollections: vi.fn(() => ({
        hasNext: vi.fn().mockResolvedValue(false),
        close: vi.fn().mockResolvedValue(undefined),
      })),
    });
  });

  it("builds a URI with the selected database and authSource", async () => {
    const driver = new MongoDBDriver({
      id: "mongodb-connect-auth-database",
      name: "Mongo Connect Auth Database",
      type: "mongodb",
      host: "mongo.internal",
      port: 27018,
      username: "app user",
      password: "p@ss word",
      database: "appdb",
      authSource: "admin-auth",
    });

    await driver.connect();

    expect(mongoClientMocks.connect).toHaveBeenCalledTimes(1);
    expect(driver.isConnected()).toBe(true);
    expect(mongoClientMocks.constructorCalls).toEqual([
      expect.objectContaining({
        uri: "mongodb://app%20user:p%40ss%20word@mongo.internal:27018/appdb?authSource=admin-auth",
        options: expect.objectContaining({
          authSource: "admin-auth",
        }),
      }),
    ]);
  });

  it("uses authorized names only for connection and catalog discovery", async () => {
    const visible = [
      { name: "items", type: "collection" },
      { name: "items_view", type: "view" },
    ];
    const close = vi.fn().mockResolvedValue(undefined);
    const listCollections = vi.fn(
      (
        _filter: unknown,
        options: { nameOnly?: boolean; authorizedCollections?: boolean },
      ) => {
        const checkPermission = () => {
          if (!options.nameOnly || !options.authorizedCollections) {
            throw Object.assign(new Error("not authorized"), { code: 13 });
          }
        };
        return {
          hasNext: async () => {
            checkPermission();
            return true;
          },
          toArray: async () => {
            checkPermission();
            return visible;
          },
          close,
        };
      },
    );
    mongoClientMocks.db.mockReturnValue({ listCollections });
    const driver = new MongoDBDriver({
      id: "scoped",
      name: "Scoped MongoDB",
      type: "mongodb",
      connectionUri: "mongodb://localhost/app",
    });

    try {
      await driver.connect();
      expect(mongoClientMocks.db).toHaveBeenCalledWith("app");
      expect(listCollections).toHaveBeenCalledWith(
        {},
        {
          nameOnly: true,
          authorizedCollections: true,
          batchSize: 1,
          signal: expect.any(AbortSignal),
        },
      );
      expect(close).toHaveBeenCalledOnce();
      expect(await driver.listObjects("")).toEqual([
        { schema: "app", name: "items", type: "table" },
        { schema: "app", name: "items_view", type: "view" },
      ]);
    } finally {
      await driver.disconnect();
    }
  });

  it.each([
    ["", 900, 900],
    ["?serverSelectionTimeoutMS=600&connectTimeoutMS=500", 600, 500],
    ["?serverSelectionTimeoutMS=30000&connectTimeoutMS=0", 900, 900],
  ])("bounds native connection timeouts while retaining shorter URI values: %s", async (query, selection, connect) => {
    const driver = new MongoDBDriver(
      {
        id: "timeouts",
        name: "Timeouts",
        type: "mongodb",
        connectionUri: `mongodb://localhost/app${query}`,
      },
      () => ({
        connectionTimeoutSeconds: 1,
        connectionTimeoutMs: 1000,
        dbOperationTimeoutSeconds: 10,
        dbOperationTimeoutMs: 10000,
      }),
    );
    await driver.connect();
    expect(mongoClientMocks.constructorCalls.at(-1)?.options).toMatchObject({
      serverSelectionTimeoutMS: selection,
      connectTimeoutMS: connect,
    });
    await driver.disconnect();
  });

  it("defaults the database name to admin while preserving authSource in the URI and options", async () => {
    const driver = new MongoDBDriver({
      id: "mongodb-connect-default-database",
      name: "Mongo Connect Default Database",
      type: "mongodb",
      host: "localhost",
      authSource: "admin",
    });

    await driver.connect();

    expect(mongoClientMocks.constructorCalls).toEqual([
      expect.objectContaining({
        uri: "mongodb://localhost:27017/admin?authSource=admin",
        options: expect.objectContaining({
          authSource: "admin",
        }),
      }),
    ]);
  });

  it.each([
    "mongodb://cluster.example:27017/customdb?retryWrites=true",
    "mongodb://u%40:p%25@[::1]:27018/a%3Fb?retryWrites=true",
    "mongodb+srv://u%40:p%25@cluster.example/a%3Fb?retryWrites=true",
  ])("uses explicit connectionUri unchanged: %s", async (connectionUri) => {
    const driver = new MongoDBDriver({
      id: "mongodb-connect-explicit-uri",
      name: "Mongo Connect Explicit URI",
      type: "mongodb",
      connectionUri,
      uri: "mongodb://ignored.example/ignored",
      host: "::1",
      database: "ignored-db",
      authSource: "admin",
    });

    await driver.connect();

    expect(mongoClientMocks.constructorCalls).toEqual([
      expect.objectContaining({
        uri: connectionUri,
        options: expect.objectContaining({
          authSource: "admin",
        }),
      }),
    ]);
  });

  it("uses legacy uri when connectionUri is absent and still applies authSource", async () => {
    const driver = new MongoDBDriver({
      id: "mongodb-connect-legacy-uri",
      name: "Mongo Connect Legacy URI",
      type: "mongodb",
      uri: "mongodb://legacy.example:27017/legacydb",
      authSource: "admin-auth",
    });

    await driver.connect();

    expect(mongoClientMocks.constructorCalls).toEqual([
      expect.objectContaining({
        uri: "mongodb://legacy.example:27017/legacydb",
        options: expect.objectContaining({
          authSource: "admin-auth",
        }),
      }),
    ]);
  });
});
