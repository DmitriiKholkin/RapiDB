import { Int32, MongoServerError } from "mongodb";
import { describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";

// The metadata reads that tolerate a failure (is it a view?) must not
// swallow an interruption: MaxTimeMSExpired, whose code arrives as a number
// or, from a read with lossless BSON options, as an Int32.
function driverWhoseCatalogFailsWith(error: unknown) {
  const driver = new MongoDBDriver({
    id: "mongo-interruption",
    name: "Mongo interruption",
    type: "mongodb",
    database: "test",
  });
  Object.assign(driver, {
    connected: true,
    client: {
      db: () => ({
        listCollections: () => ({
          toArray: async () => {
            throw error;
          },
        }),
      }),
    },
  });
  return driver as unknown as {
    isView(
      database: string,
      table: string,
      sdkOptions: () => object,
    ): Promise<boolean>;
  };
}

const serverError = (code: unknown, codeName: string) =>
  new MongoServerError({ errmsg: codeName, code, codeName });

describe("MongoDB interruptions in tolerant metadata reads", () => {
  it.each([
    ["a number", 50],
    ["an Int32", new Int32(50)],
  ])("lets a time limit through when its code is %s", async (_label, code) => {
    const error = serverError(code, "MaxTimeMSExpired");

    await expect(
      driverWhoseCatalogFailsWith(error).isView("test", "items", () => ({})),
    ).rejects.toBe(error);
  });

  it.each([
    ["a number", 13],
    ["an Int32", new Int32(13)],
  ])("still tolerates another server error whose code is %s", async (_label, code) => {
    await expect(
      driverWhoseCatalogFailsWith(serverError(code, "Unauthorized")).isView(
        "test",
        "items",
        () => ({}),
      ),
    ).resolves.toBe(false);
  });
});
