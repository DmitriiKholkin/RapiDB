import { vi } from "vitest";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import type { BoundedPostgresQuery } from "../../src/extension/dbDrivers/postgresBoundedQuery";

export const PRIVATE_HOST = "db.internal.example";

type WireQuery = BoundedPostgresQuery & {
  handleCommandComplete(message: { text: string }, connection: object): void;
  handleError(error: Error, connection: object): void;
  handleReadyForQuery(connection: object): void;
};

const postgresConnectionLost = () =>
  new Error(`Connection terminated unexpectedly (${PRIVATE_HOST}:5432)`);

export function postgresInterruptedHarness(
  tags: readonly string[],
  error: () => Error = postgresConnectionLost,
  ready = false,
) {
  const client = {
    query: vi.fn((query: WireQuery | string) => {
      if (typeof query === "string") {
        return Promise.reject(postgresConnectionLost());
      }
      queueMicrotask(() => {
        for (const tag of tags) query.handleCommandComplete({ text: tag }, {});
        query.handleError(error(), {});
        if (ready) query.handleReadyForQuery({});
      });
      return query;
    }),
    release: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
  };
  const driver = new PostgresDriver({
    id: "pg-interrupted",
    name: "PG",
    type: "pg",
    host: "localhost",
  });
  Reflect.set(driver, "pool", {
    connect: vi.fn(async () => client),
    totalCount: 0,
    idleCount: 1,
    waitingCount: 0,
  });
  return { driver, client };
}
