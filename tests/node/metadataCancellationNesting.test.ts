import { describe, expect, it } from "vitest";
import {
  getMetadataContext,
  runWithMetadataCancellation,
} from "../../src/extension/dbDrivers/metadataCancellation";
import { createTimeoutAwareDriver } from "../../src/extension/dbDrivers/timeout";

describe("nested metadata cancellation", () => {
  it("lets an inner operation inherit the caller's signal and earlier deadline", async () => {
    const outer = new AbortController();
    const inner = new AbortController();
    const outerDeadline = Date.now() + 1_000;

    const seen = await runWithMetadataCancellation(
      outer.signal,
      outerDeadline,
      () =>
        runWithMetadataCancellation(
          inner.signal,
          Date.now() + 60_000,
          async () => {
            const context = getMetadataContext();
            const before = context?.signal.aborted;
            outer.abort();
            return { before, after: context?.signal.aborted, context };
          },
        ),
    );

    expect(seen.before).toBe(false);
    expect(seen.after).toBe(true);
    expect(seen.context?.deadline).toBe(outerDeadline);
    expect(inner.signal.aborted).toBe(false);
  });

  it("keeps the inner deadline when it is the earlier one, and its own signal", async () => {
    const outer = new AbortController();
    const inner = new AbortController();
    const innerDeadline = Date.now() + 500;

    const context = await runWithMetadataCancellation(
      outer.signal,
      Date.now() + 60_000,
      () =>
        runWithMetadataCancellation(inner.signal, innerDeadline, async () => {
          const current = getMetadataContext();
          inner.abort();
          return current;
        }),
    );

    expect(context?.deadline).toBe(innerDeadline);
    expect(context?.signal.aborted).toBe(true);
    expect(outer.signal.aborted).toBe(false);
  });

  it("is unchanged when nothing encloses it", async () => {
    const signal = new AbortController().signal;
    const deadline = Date.now() + 5_000;

    const context = await runWithMetadataCancellation(
      signal,
      deadline,
      async () => getMetadataContext(),
    );

    expect(context?.signal).toBe(signal);
    expect(context?.deadline).toBe(deadline);
    expect(getMetadataContext()).toBeUndefined();
  });

  it("reaches a driver's metadata call through the timeout wrapper", async () => {
    const caller = new AbortController();
    let seenByDriver: AbortSignal | undefined;
    const driver = createTimeoutAwareDriver(
      {
        listSchemas: (_database: string) =>
          new Promise<never>((_resolve, reject) => {
            const context = getMetadataContext();
            seenByDriver = context?.signal;
            context?.signal.addEventListener("abort", () =>
              reject(new Error("catalog query cancelled")),
            );
          }),
      },
      () => ({
        connectionTimeoutSeconds: 15,
        dbOperationTimeoutSeconds: 180,
        connectionTimeoutMs: 15_000,
        dbOperationTimeoutMs: 180_000,
      }),
    );

    const pending = runWithMetadataCancellation(
      caller.signal,
      Date.now() + 30_000,
      () => driver.listSchemas("app"),
    );
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(seenByDriver?.aborted).toBe(false);
    caller.abort();

    await expect(pending).rejects.toThrow("catalog query cancelled");
    expect(seenByDriver?.aborted).toBe(true);
  });
});
