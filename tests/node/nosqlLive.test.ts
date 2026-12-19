import { describe, expect, it, vi } from "vitest";
import {
  createMongoDriverSession,
  runNoSqlLiveCheck,
} from "../scripts/nosql-live-check";

class MockEventEmitter<T> {
  private listeners: Array<(value: T) => unknown> = [];

  readonly event = (listener: (value: T) => unknown) => {
    this.listeners.push(listener);
    return {
      dispose: () => {
        this.listeners = this.listeners.filter(
          (candidate) => candidate !== listener,
        );
      },
    };
  };

  fire(value: T): void {
    for (const listener of this.listeners) {
      listener(value);
    }
  }

  dispose(): void {
    this.listeners = [];
  }
}

vi.mock("vscode", () => ({
  EventEmitter: MockEventEmitter,
}));

const liveIt = process.env.RAPIDB_LIVE_NOSQL === "1" ? it : it.skip;

describe("NoSQL live driver verification", () => {
  liveIt(
    "samples the MongoDB collection catalog without exhausting it",
    async () => {
      const { driver, dispose } = await createMongoDriverSession("direct");
      try {
        const result = await driver.query(
          'db.getSiblingDB("admin").getCollectionNames()',
          [],
          { readOnly: true, sampleRows: 1 },
        );
        expect(result).toMatchObject({ rowCount: 1, truncated: true });
        expect(
          (await driver.query("db.runCommand({ping:1})")).rows,
        ).toHaveLength(1);
      } finally {
        await dispose();
      }
    },
  );
  liveIt(
    "verifies Redis, MongoDB, Elasticsearch, and DynamoDB against live services",
    async () => {
      await runNoSqlLiveCheck();
    },
    600_000,
  );
});
