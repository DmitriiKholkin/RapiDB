import type { ClientConfig, PoolClient } from "pg";
import { normalizeUnknownError } from "../utils/errorHandling";
import { logger } from "../utils/logger";
import { Connection } from "./clients/pg";

const CANCEL_REQUEST_TIMEOUT_MS = 2_000;
// Pauses after each CancelRequest before it is sent again. With requests that
// time out, all of it ends within CANCEL_WINDOW_MS.
const CANCEL_RETRY_DELAYS_MS = [25, 50, 100, 250, 500, 1_000, 2_000, 2_000];
const CANCEL_WINDOW_MS = 10_000;

export type PostgresTransportOptions = Pick<
  ClientConfig,
  "host" | "stream" | "ssl"
> & { port: number };

interface CancelTarget {
  processID: number;
  secretKey: number;
}

type CancelConnection = Connection & {
  connect(port: number | string, host?: string): void;
  cancel(processID: number, secretKey: number): void;
  requestSsl(): void;
};

interface CancellableClient {
  processID?: unknown;
  secretKey?: unknown;
  /** Not public in pg: false from sending a query until ReadyForQuery. */
  readyForQuery?: unknown;
  /** What the session really uses: pg also reads PGSSLMODE. */
  ssl?: PostgresTransportOptions["ssl"];
  end?: (callback?: () => void) => unknown;
}

interface CancelRequest {
  /** The caller has waited long enough for this request. */
  answered: Promise<void>;
  done: Promise<void>;
  abort: () => void;
}

/**
 * Sends one CancelRequest, over TLS if the session uses it: it carries the
 * session's secret key, and a TLS gateway refuses anything else. The handshake
 * costs two round trips more, which `answered` leaves out.
 */
function sendCancelRequest(
  transport: PostgresTransportOptions,
  target: CancelTarget,
): CancelRequest {
  const startedAt = Date.now();
  let abort = () => {};
  let answer!: () => void;
  const answered = new Promise<void>((resolve) => {
    answer = resolve;
  });
  const done = new Promise<void>((resolve) => {
    let connection: CancelConnection | undefined;
    let settled = false;
    let answerTimer: ReturnType<typeof setTimeout> | undefined;
    const finish = (error?: unknown) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(answerTimer);
      if (error !== undefined) {
        logger.warn(
          `PostgreSQL backend cancel failed: ${normalizeUnknownError(error).message}`,
        );
      }
      connection?.stream.destroy();
      answer();
      resolve();
    };
    abort = () => finish();
    const timer = setTimeout(
      () => finish(new Error("cancel request timed out")),
      CANCEL_REQUEST_TIMEOUT_MS,
    );
    try {
      const cancelConnection = new Connection({
        stream: transport.stream,
        ssl: transport.ssl,
      }) as CancelConnection;
      connection = cancelConnection;
      // Stays attached: a destroyed socket may still report an error.
      cancelConnection.on("error", finish);
      cancelConnection.on("end", () => finish());
      const send = () => {
        if (settled) return;
        cancelConnection.cancel(target.processID, target.secretKey);
        cancelConnection.stream.end();
      };
      cancelConnection.once("sslconnect", send);
      cancelConnection.once("connect", () => {
        if (!transport.ssl) {
          send();
          return;
        }
        // One more round trip, as long as the connect took.
        answerTimer = setTimeout(answer, Date.now() - startedAt);
        cancelConnection.requestSsl();
      });
      const host = transport.host || "localhost";
      const port = transport.port;
      if (host.startsWith("/")) {
        cancelConnection.connect(`${host}/.s.PGSQL.${port}`);
      } else {
        cancelConnection.connect(port, host);
      }
    } catch (error) {
      finish(error);
    }
  });
  return { answered, done, abort };
}

export interface PostgresSessionCancel {
  /** The client has left its pool; its caller has been or can be answered. */
  released: Promise<void>;
  /** The session is closed: its statement ended or the retries ran out. */
  closed: Promise<void>;
  /** Stops retrying and closes the session now. */
  close: () => void;
}

/**
 * Cancels what a checked-out client runs and discards the client.
 *
 * A CancelRequest that reaches the server before the statement does, or not at
 * all, leaves the statement running, so it is repeated until the server says
 * the statement ended. The session's own socket stays open meanwhile: while it
 * is open the backend (or the PgBouncer client) exists, so its PID and secret
 * key cannot name another session, and the repeated request can only hit the
 * statement it is meant for. `release` runs after the first request, so
 * neither the caller nor the pool waits for the repeats.
 */
export function cancelPostgresSession(
  poolClient: PoolClient,
  options: PostgresTransportOptions | undefined,
  onReleased: () => void,
): PostgresSessionCancel {
  const client = poolClient as PoolClient & CancellableClient;
  const { processID, secretKey } = client;
  if (
    !options ||
    typeof processID !== "number" ||
    typeof secretKey !== "number" ||
    client.readyForQuery === true
  ) {
    client.release(true);
    const closed = Promise.resolve();
    return { released: closed, closed, close: () => {} };
  }
  const transport = { ...options, ssl: client.ssl ?? options.ssl };
  const target = { processID, secretKey };
  const { end } = client;
  if (client.readyForQuery !== false || typeof end !== "function") {
    // This pg does not tell whether the statement still runs: ask once.
    const request = sendCancelRequest(transport, target);
    const closed = request.done.then(() => client.release(true));
    return { released: closed, closed, close: request.abort };
  }

  let request: CancelRequest | undefined;
  let over = false;
  let detached = false;
  let resolveOver!: () => void;
  const ended = new Promise<void>((resolve) => {
    resolveOver = resolve;
  });
  const ignoreError = () => {};
  // Closes the session in the same tick as the server's ReadyForQuery, before
  // any code that awaited the statement can send another one.
  const finish = () => {
    if (over) return;
    over = true;
    client.off("drain", finish);
    client.off("end", finish);
    request?.abort();
    if (detached) {
      Reflect.deleteProperty(client, "end");
      void Promise.resolve(end.call(client)).catch(ignoreError);
    } else {
      client.release(true);
    }
    resolveOver();
  };
  // The pool gives up the client at once, but its socket stays open: pg-pool
  // closes a discarded client only through end(), which finish() calls later.
  const detach = () => {
    detached = true;
    Object.defineProperty(client, "end", {
      configurable: true,
      value: (callback?: () => void) => {
        callback?.();
        return Promise.resolve();
      },
    });
    client.release(true);
    // Not a loss of the pool: the session is already discarded.
    client.removeAllListeners("error");
    client.on("error", ignoreError);
  };
  client.on("drain", finish);
  client.on("end", finish);
  client.on("error", ignoreError);

  let resolveReleased!: () => void;
  const released = new Promise<void>((resolve) => {
    resolveReleased = resolve;
  });
  const repeat = async () => {
    const deadline = Date.now() + CANCEL_WINDOW_MS;
    for (const delay of CANCEL_RETRY_DELAYS_MS) {
      request = sendCancelRequest(transport, target);
      await request.answered;
      if (!over && !detached) {
        detach();
        onReleased();
      }
      resolveReleased();
      await request.done;
      if (over) return;
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        ended,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, delay);
        }),
      ]);
      clearTimeout(timer);
      if (over) return;
      if (Date.now() >= deadline) break;
    }
    logger.warn(
      "PostgreSQL did not confirm that a cancelled statement stopped; it may still be running on the server.",
    );
    finish();
  };
  return { released, closed: repeat(), close: finish };
}
