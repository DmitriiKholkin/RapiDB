const DRIVER_CLOSE_BUDGET_MS = 1_000;

interface RecyclableConnection {
  isConnected(): boolean;
  disconnect(): Promise<void>;
  connect(): Promise<void>;
}

/**
 * Returns the timeout recovery of one driver instance. Concurrent calls share
 * one in-flight recovery; it reconnects only if the driver was connected, and
 * connection errors are swallowed.
 */
export function createTimeoutRecycler(
  driver: RecyclableConnection,
): () => Promise<void> {
  let inFlight: Promise<void> | null = null;
  const recover = async () => {
    const wasConnected = driver.isConnected();
    await driver.disconnect().catch(() => undefined);
    if (wasConnected) {
      await driver.connect().catch(() => undefined);
    }
  };
  return () =>
    (inFlight ??= recover().finally(() => {
      inFlight = null;
    }));
}

export async function closeDriverResource(
  close: () => Promise<void>,
  discard: () => void,
): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let closed = false;
  try {
    closed = await Promise.race([
      Promise.resolve()
        .then(close)
        .then(() => true),
      new Promise<false>((resolve) => {
        timer = setTimeout(() => resolve(false), DRIVER_CLOSE_BUDGET_MS);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    if (!closed) discard();
  }
}
