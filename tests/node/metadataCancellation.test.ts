import { afterEach, describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import {
  createTimeoutAwareDriver,
  DriverTimeoutError,
} from "../../src/extension/dbDrivers/timeout";

const settings = () => ({
  connectionTimeoutSeconds: 1,
  dbOperationTimeoutSeconds: 1,
  connectionTimeoutMs: 1000,
  dbOperationTimeoutMs: 25,
});
const config = { id: "metadata", name: "Metadata" };
function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}
async function expire(operation: Promise<unknown>) {
  const assertion =
    expect(operation).rejects.toBeInstanceOf(DriverTimeoutError);
  await vi.advanceTimersByTimeAsync(25);
  await assertion;
}
afterEach(() => vi.useRealTimers());

describe("request-scoped metadata timeout cancellation", () => {
  it("force-closes the owned MySQL socket even when destroy() does not settle its command", async () => {
    vi.useFakeTimers();
    const driver = new MySQLDriver({ ...config, type: "mysql" }, settings);
    const destroy = vi.fn();
    const stream = { destroy: vi.fn() };
    const release = vi.fn();
    Object.assign(driver, {
      pool: {
        pool: {
          _freeConnections: { length: 1 },
          _allConnections: { length: 1 },
          _connectionQueue: { length: 0 },
          config: { connectionLimit: 5 },
        },
        getConnection: async () => ({
          query: () => new Promise(() => undefined),
          destroy,
          release,
          connection: { stream },
        }),
      },
    });
    await expire(createTimeoutAwareDriver(driver, settings).listDatabases());
    expect(destroy).toHaveBeenCalledOnce();
    expect(stream.destroy).toHaveBeenCalledOnce();
    expect(release).not.toHaveBeenCalled();
  });

  it("cancels a MySQL metadata handshake and discards a late checkout without running SQL", async () => {
    vi.useFakeTimers();
    const driver = new MySQLDriver({ ...config, type: "mysql" }, settings);
    const native = { destroy: vi.fn(), stream: { destroy: vi.fn() } };
    const query = vi.fn();
    const release = vi.fn();
    const connection = {
      connection: native,
      destroy: native.destroy,
      query,
      release,
    };
    const checkout = deferred<typeof connection>();
    const allConnections = { length: 0, get: () => native };
    const getConnection = vi.fn(() => {
      allConnections.length++;
      return checkout.promise;
    });
    Object.assign(driver, {
      pool: {
        pool: {
          _freeConnections: { length: 0 },
          _allConnections: allConnections,
          _connectionQueue: { length: 0 },
          config: { connectionLimit: 5 },
        },
        getConnection,
      },
    });
    await expire(createTimeoutAwareDriver(driver, settings).listDatabases());
    expect(native.destroy).toHaveBeenCalledOnce();
    expect(native.stream.destroy).toHaveBeenCalledOnce();
    checkout.resolve(connection);
    await vi.advanceTimersByTimeAsync(0);
    expect(native.destroy).toHaveBeenCalledOnce();
    expect(query).not.toHaveBeenCalled();
    expect(release).not.toHaveBeenCalled();
  });
});
