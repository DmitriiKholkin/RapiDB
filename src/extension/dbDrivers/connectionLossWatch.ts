import {
  ConnectionLossError,
  classifyConnectionLoss,
  confirmLossByCheck,
} from "../utils/connectionLoss";
import { logger } from "../utils/logger";
import { isCancellableMutationMethod, isDbOperationMethod } from "./timeout";

export interface ConnectionLossWatchOptions {
  onLost(error: unknown): void;
  checkReachable(): Promise<ConnectionLossError | undefined>;
  checkEveryMs: number;
}

const QUERY_OUTCOME_UNKNOWN =
  "Mutation outcome may be unknown. Refresh and verify the data before retrying.";
const WATCHED_READS = new Set(["tableExists"]);
const WATCHED_ITERATORS = new Set(["readTablePageChunks", "exportTableChunks"]);

function stoppedByCheck(
  property: string,
  unreachable: ConnectionLossError,
): ConnectionLossError {
  return property === "query"
    ? new ConnectionLossError(unreachable.summary, unreachable.detail, {
        cause: unreachable,
        note: QUERY_OUTCOME_UNKNOWN,
      })
    : unreachable;
}

export function watchConnectionLoss<T extends object>(
  driver: T,
  options: ConnectionLossWatchOptions,
): T {
  const wrappedMethods = new Map<string, unknown>();
  const reportLost = (error: unknown) => {
    try {
      options.onLost(error);
    } catch (listenerError) {
      logger.error("Connection loss handler failed", listenerError);
    }
  };
  const checkReachable = () => options.checkReachable().catch(() => undefined);
  const checks = new Map<NodeJS.Timeout, (loss: ConnectionLossError) => void>();
  const checkPending = () => {
    // The first operation due checks this driver for all current waiters.
    // Restart their deadlines together; later arrivals need their own check.
    const waiting = [...checks.values()];
    for (const timer of checks.keys()) timer.refresh();
    void checkReachable().then((loss) => {
      if (loss) for (const stop of waiting) stop(loss);
    });
  };

  const watch = (
    property: string,
    stoppable: boolean,
    start: () => unknown,
  ): Promise<unknown> =>
    new Promise((resolve, reject) => {
      let settled = false;
      let timer: NodeJS.Timeout | undefined;
      const settle = () => {
        if (settled) return false;
        settled = true;
        if (timer) {
          clearTimeout(timer);
          checks.delete(timer);
        }
        return true;
      };

      let pending: unknown;
      try {
        pending = start();
      } catch (error) {
        reject(error);
        return;
      }
      if (stoppable) {
        timer = setTimeout(checkPending, options.checkEveryMs).unref();
        checks.set(timer, (unreachable) => {
          if (!settle()) return;
          reject(stoppedByCheck(property, unreachable));
          reportLost(unreachable);
        });
      }
      Promise.resolve(pending).then(
        (result) => {
          if (settle()) resolve(result);
        },
        (error: unknown) => {
          if (!settle()) return;
          const loss = classifyConnectionLoss(error);
          if (loss === undefined) {
            reject(error);
          } else if (loss.explained) {
            reject(error);
            reportLost(error);
          } else {
            void checkReachable().then((unreachable) => {
              const confirmed =
                unreachable && confirmLossByCheck(unreachable, error);
              reject(confirmed ?? error);
              if (confirmed) reportLost(confirmed);
            });
          }
        },
      );
    });

  const watchIterator = (
    property: string,
    source: AsyncIterable<unknown>,
  ): AsyncIterable<unknown> => ({
    [Symbol.asyncIterator]() {
      const iterator = source[Symbol.asyncIterator]();
      return {
        next: (...args: [] | [unknown]) =>
          watch(property, true, () => iterator.next(...args)) as Promise<
            IteratorResult<unknown>
          >,
        return: (value?: unknown) =>
          iterator.return
            ? iterator.return(value)
            : Promise.resolve({ done: true as const, value }),
        throw: (error?: unknown) =>
          iterator.throw ? iterator.throw(error) : Promise.reject(error),
      };
    },
  });

  return new Proxy(driver, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver);
      if (typeof property !== "string" || typeof value !== "function") {
        return value;
      }
      const iterates = WATCHED_ITERATORS.has(property);
      if (
        !iterates &&
        !isDbOperationMethod(property) &&
        !WATCHED_READS.has(property)
      ) {
        return value;
      }
      const cached = wrappedMethods.get(property);
      if (cached) return cached;
      const wrapped = iterates
        ? (...args: unknown[]) =>
            watchIterator(
              property,
              Reflect.apply(value, target, args) as AsyncIterable<unknown>,
            )
        : (...args: unknown[]) =>
            watch(property, !isCancellableMutationMethod(property), () =>
              Reflect.apply(value, target, args),
            );
      wrappedMethods.set(property, wrapped);
      return wrapped;
    },
  });
}
