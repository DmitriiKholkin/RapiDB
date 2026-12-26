import { describe, expect, it } from "vitest";
import { pMapWithLimit } from "../../src/extension/utils/concurrency";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";

describe("pMapWithLimit", () => {
  it("preserves input order across concurrent workers", async () => {
    const values = [1, 2, 3, 4, 5];

    const results = await pMapWithLimit(values, 2, async (value) => {
      await Promise.resolve();
      return value * 10;
    });

    expect(results).toEqual([10, 20, 30, 40, 50]);
  });

  it("fails with the first underlying error and logs how many failed", async () => {
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    try {
      const failure = await pMapWithLimit([1, 2, 3], 2, async (value) => {
        if (value > 1) throw new TypeError(`Disconnects client ${value}`);
      }).catch((error: unknown) => error);
      expect(failure).toMatchObject({
        name: "TypeError",
        message: "Disconnects client 2",
        cause: expect.any(TypeError),
      });
      expect(logs).toEqual([
        {
          level: "warn",
          message:
            "2 of 3 parallel operations failed; the first at index 1 (TypeError).",
        },
      ]);
    } finally {
      restore();
    }
  });
});
