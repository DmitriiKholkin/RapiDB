export type NetworkFailureKind =
  | "unreachable"
  | "timedOut"
  | "closed"
  | "refused"
  | "dns";

type LossKind = NetworkFailureKind | "lost";

const SUMMARIES: Record<LossKind, string> = {
  unreachable:
    "The database server is unreachable: the network path to it is unavailable.",
  timedOut:
    "The database server did not respond: the network connection timed out.",
  closed: "The connection to the database server was closed unexpectedly.",
  refused: "The database server refused the connection.",
  dns: "The database server's hostname could not be resolved.",
  lost: "The connection to the database server was lost.",
};

export const CONNECTION_LOST_SUMMARY = SUMMARIES.lost;
export const CONNECTION_CHECK_TIMEOUT_SECONDS = 10;

const SERVER_GONE_KINDS: ReadonlySet<LossKind> = new Set([
  "unreachable",
  "refused",
  "dns",
]);

const SOCKET_CODES: Record<string, NetworkFailureKind> = {
  EADDRNOTAVAIL: "unreachable",
  ENETDOWN: "unreachable",
  ENETUNREACH: "unreachable",
  EHOSTUNREACH: "unreachable",
  EHOSTDOWN: "unreachable",
  ETIMEDOUT: "timedOut",
  UND_ERR_CONNECT_TIMEOUT: "timedOut",
  ECONNRESET: "closed",
  EPIPE: "closed",
  ECONNABORTED: "closed",
  UND_ERR_SOCKET: "closed",
  ECONNREFUSED: "refused",
  ENOTFOUND: "dns",
  EAI_AGAIN: "dns",
};

const TEMPORARY_SOCKET_CODES: ReadonlySet<string> = new Set(["EAI_AGAIN"]);

const POSTGRES_SERVER_CODES: Record<string, LossKind> = {
  "57P03": "refused",
};

const POSTGRES_SESSION_CODES: Record<string, LossKind> = {
  "57P01": "closed",
  "57P02": "closed",
  "08000": "lost",
  "08001": "unreachable",
  "08003": "lost",
  "08006": "lost",
};

const DRIVER_CODES: Record<string, LossKind> = {
  PROTOCOL_CONNECTION_LOST: "closed",
  PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR: "lost",
  CR_SERVER_GONE_ERROR: "closed",
  CR_SERVER_LOST: "closed",
  ER_SERVER_SHUTDOWN: "closed",
  ESOCKET: "lost",
  ECONNCLOSED: "lost",
  "ORA-03113": "closed",
  "ORA-12537": "closed",
  "ORA-12547": "closed",
  "DPI-1080": "closed",
  "ORA-03114": "lost",
  "ORA-03135": "lost",
  "ORA-12571": "lost",
  "NJS-003": "lost",
  "NJS-500": "lost",
  "DPI-1010": "lost",
  "ORA-12543": "unreachable",
  "NJS-503": "unreachable",
  "ORA-12170": "timedOut",
  "NJS-510": "timedOut",
  "ORA-12541": "refused",
  "NJS-511": "refused",
};

const MYSQL_ERRNOS: Record<number, LossKind> = {
  2006: "closed",
  2013: "closed",
};
const MYSQL_COMMUNICATION_FAILURE = "08S01";

const ERROR_NAMES: Record<string, LossKind> = {
  MongoNetworkError: "lost",
  MongoNetworkTimeoutError: "timedOut",
  MongoPoolClearedError: "lost",
  MongoPoolClearedOnNetworkError: "lost",
  SocketClosedUnexpectedlyError: "closed",
  ClientOfflineError: "lost",
  ConnectionTimeoutError: "timedOut",
  NoLivingConnectionsError: "unreachable",
};

const MESSAGES: ReadonlyArray<readonly [RegExp, LossKind]> = [
  [/^Connection terminated unexpectedly/, "closed"],
  // @elastic/transport keeps only the text of undici's UND_ERR_SOCKET, with
  // the addresses when the reply had not begun.
  [/^other side closed(?: - Local: |$)/, "closed"],
  [/^Connection terminated due to connection timeout/, "timedOut"],
  [/^Client has encountered a connection error and is not queryable/, "lost"],
  [/^Can't add new command when connection is in closed state/, "lost"],
];

const SOCKET_CODE_IN_MESSAGE =
  /(?:^|\s-\s)(?:Error:\s)?(?:(?:read|write|connect|getaddrinfo|send|recv)\s)?(E[A-Z_]{3,})\b/m;
const ORACLE_CODE_IN_MESSAGE = /^((?:ORA|NJS|DPI)-\d{3,5})\b/;
const WRAPPER_CODES = new Set(["ESOCKET", "ECONNCLOSED", "NJS-500", "NJS-503"]);
const CLIENT_ERROR_NAMES = new Set(["ConnectionError"]);
const MAX_DEPTH = 8;

export interface ConnectionLossClassification {
  summary: string;
  explained: boolean;
  confirmed: boolean;
}

/** A connect asked for while the old session is still being closed. */
export class DisconnectInProgressError extends Error {
  constructor(connectionId: string) {
    super(
      `[RapiDB] Disconnect in progress: ${connectionId}. Retry Connect after it finishes.`,
    );
    this.name = "DisconnectInProgressError";
  }
}

export interface ConnectionLossErrorOptions extends ErrorOptions {
  note?: string;
  confirmed?: boolean;
}

export class ConnectionLossError extends Error {
  readonly summary: string;
  readonly detail: string | undefined;
  readonly note: string | undefined;
  readonly confirmed: boolean;

  constructor(
    summary: string,
    detail?: string,
    options?: ConnectionLossErrorOptions,
  ) {
    super(
      [summary, detail ? `Details: ${detail}` : undefined, options?.note]
        .filter((part) => part !== undefined)
        .join(" "),
      options,
    );
    this.name = "ConnectionLossError";
    this.summary = summary;
    this.detail = detail;
    this.note = options?.note;
    this.confirmed = options?.confirmed ?? true;
  }

  withoutNote(): ConnectionLossError {
    return this.note === undefined
      ? this
      : new ConnectionLossError(this.summary, this.detail, {
          cause: this.cause,
          confirmed: this.confirmed,
        });
  }
}

export function networkFailureKind(
  code: unknown,
): NetworkFailureKind | undefined {
  return typeof code === "string" && Object.hasOwn(SOCKET_CODES, code)
    ? SOCKET_CODES[code]
    : undefined;
}

function field(error: unknown, key: string): unknown {
  if (!error || typeof error !== "object") return undefined;
  try {
    return (error as Record<string, unknown>)[key];
  } catch {
    return undefined;
  }
}

function asConnectionLossError(error: object): ConnectionLossError | undefined {
  try {
    return error instanceof ConnectionLossError ? error : undefined;
  } catch {
    return undefined;
  }
}

function isPlainError(error: object): boolean {
  try {
    return (
      !(error instanceof Error) ||
      Object.getPrototypeOf(error) === Error.prototype
    );
  } catch {
    return false;
  }
}

function readableText(error: object, code: unknown, name: unknown): string {
  const message = field(error, "message");
  if (typeof message !== "string") return "";
  if (typeof code === "string" && WRAPPER_CODES.has(code)) return message;
  if (code !== undefined && code !== null) return "";
  return isPlainError(error) ||
    (typeof name === "string" && CLIENT_ERROR_NAMES.has(name))
    ? message
    : "";
}

function serverList(servers: unknown): unknown[] | undefined {
  if (Array.isArray(servers)) return servers;
  const values = field(servers, "values");
  if (typeof values !== "function") return undefined;
  try {
    return [...(values.call(servers) as Iterable<unknown>)];
  } catch {
    return undefined;
  }
}

function lossOf(
  kind: LossKind | undefined,
  { canConfirm = true, explained = true } = {},
): ConnectionLossClassification | undefined {
  return kind === undefined
    ? undefined
    : {
        summary: SUMMARIES[kind],
        explained,
        confirmed: explained && canConfirm && SERVER_GONE_KINDS.has(kind),
      };
}

function lookup<K extends string | number>(
  table: Record<K, LossKind>,
  key: unknown,
): LossKind | undefined {
  return (typeof key === "string" || typeof key === "number") &&
    Object.hasOwn(table, key)
    ? table[key as K]
    : undefined;
}

export interface TopologyLoss {
  loss: ConnectionLossClassification;
  error: unknown;
}

export function lostTopology(servers: unknown): TopologyLoss | undefined {
  const list = serverList(servers);
  if (
    !list ||
    list.length === 0 ||
    list.some((server) => field(server, "type") !== "Unknown")
  ) {
    return undefined;
  }
  let best: TopologyLoss | undefined;
  for (const server of list) {
    const error = field(server, "error");
    const loss = classifyConnectionLoss(error);
    if (loss?.explained && (!best || strength(loss) > strength(best.loss))) {
      best = { loss, error };
    }
  }
  return best;
}

function classifyServerSelection(
  error: object,
): ConnectionLossClassification | undefined {
  const servers = field(field(error, "reason"), "servers");
  const list = serverList(servers);
  if (list === undefined) {
    return lossOf("unreachable", { explained: false });
  }
  const topology = lostTopology(list);
  if (topology) return topology.loss;
  return list.length > 0 &&
    list.every((server) => field(server, "type") === "Unknown")
    ? lossOf("unreachable", { canConfirm: false })
    : undefined;
}

function socketCode(code: unknown, text: string): string | undefined {
  if (networkFailureKind(code)) return code as string;
  const fromText = SOCKET_CODE_IN_MESSAGE.exec(text)?.[1];
  return networkFailureKind(fromText) ? fromText : undefined;
}

/** The listener answered that it cannot take one more session right now. */
export function isOracleListenerBusy(error: unknown): boolean {
  const message = field(error, "message");
  return (
    typeof message === "string" &&
    message.startsWith("NJS-511:") &&
    /\bORA-125(?:16|18|19|20)\b/.test(message)
  );
}

function classifyOne(error: object): ConnectionLossClassification | undefined {
  if (isOracleListenerBusy(error)) return undefined;
  const name = field(error, "name");
  if (name === "MongoServerSelectionError") {
    return classifyServerSelection(error);
  }
  const code = field(error, "code");
  const text = readableText(error, code, name);
  const socket = socketCode(code, text);
  if (socket) {
    return lossOf(SOCKET_CODES[socket], {
      canConfirm: !TEMPORARY_SOCKET_CODES.has(socket),
    });
  }
  if (
    (code === "ETIMEOUT" && name === "ConnectionError") ||
    (name === "DriverTimeoutError" &&
      field(error, "timeoutKind") === "connection")
  ) {
    return lossOf("timedOut");
  }
  const postgresServer = lookup(POSTGRES_SERVER_CODES, code);
  if (postgresServer) return lossOf(postgresServer);
  const postgres = lookup(POSTGRES_SESSION_CODES, code);
  if (postgres) return lossOf(postgres, { explained: false });
  const driver = lookup(
    DRIVER_CODES,
    typeof code === "string" ? code : ORACLE_CODE_IN_MESSAGE.exec(text)?.[1],
  );
  if (driver) return lossOf(driver);
  const mysql = lookup(MYSQL_ERRNOS, field(error, "errno"));
  if (mysql) return lossOf(mysql);
  if (field(error, "sqlState") === MYSQL_COMMUNICATION_FAILURE) {
    return lossOf("lost");
  }
  return lossOf(
    lookup(ERROR_NAMES, name) ??
      MESSAGES.find(([pattern]) => pattern.test(text))?.[1],
  );
}

function strength(found: ConnectionLossClassification): number {
  return found.confirmed ? 2 : found.explained ? 1 : 0;
}

function findConnectionLoss(error: unknown): {
  found: ConnectionLossClassification | undefined;
  wrapped: boolean;
} {
  const seen = new Set<object>();
  let best: ConnectionLossClassification | undefined;
  let wrapped = false;
  let level: unknown[] = [error];
  for (let depth = 0; depth < MAX_DEPTH && level.length > 0; depth += 1) {
    const next: unknown[] = [];
    for (const current of level) {
      if (!current || typeof current !== "object" || seen.has(current)) {
        continue;
      }
      seen.add(current);
      const known = asConnectionLossError(current);
      if (known) wrapped = true;
      const found = known
        ? {
            summary: known.summary,
            explained: true,
            confirmed: known.confirmed,
          }
        : classifyOne(current);
      if (found && (!best || strength(found) > strength(best))) best = found;
      if (best?.confirmed) return { found: best, wrapped };
      next.push(field(current, "cause"), field(current, "originalError"));
      const nested = field(current, "errors");
      if (Array.isArray(nested)) next.push(...nested);
    }
    level = next;
  }
  return { found: best, wrapped };
}

export function classifyConnectionLoss(
  error: unknown,
): ConnectionLossClassification | undefined {
  return findConnectionLoss(error).found;
}

export function connectionLossSummary(error: unknown): string | undefined {
  const found = classifyConnectionLoss(error);
  return found?.explained ? found.summary : undefined;
}

export function toConnectionLossError(
  error: unknown,
  detail: string,
): ConnectionLossError | undefined {
  const { found, wrapped } = findConnectionLoss(error);
  return found?.explained && !wrapped
    ? new ConnectionLossError(found.summary, detail, {
        cause: error,
        confirmed: found.confirmed,
      })
    : undefined;
}

const CERTIFICATE_REFUSALS: ReadonlySet<unknown> = new Set([
  "CERT_HAS_EXPIRED",
  "CERT_NOT_YET_VALID",
  "CERT_REVOKED",
  "CERT_SIGNATURE_FAILURE",
  "CERT_UNTRUSTED",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "ERR_TLS_CERT_ALTNAME_INVALID",
  "INVALID_PURPOSE",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
]);

function connectFailure(error: unknown): string | undefined {
  const nested = field(error, "errors");
  if (Array.isArray(nested) && nested.length > 0) {
    // A host with several addresses: every one of them must have failed.
    const reasons = nested.map(connectFailure);
    return reasons.includes(undefined) ? undefined : reasons.join("; ");
  }
  const code = field(error, "code");
  const syscall = field(error, "syscall");
  const kind = networkFailureKind(code);
  return ((syscall === "connect" || syscall === "getaddrinfo") &&
    kind !== undefined &&
    kind !== "closed") ||
    code === "UND_ERR_CONNECT_TIMEOUT" ||
    CERTIFICATE_REFUSALS.has(code)
    ? connectionLossDetail(error)
    : undefined;
}

/**
 * Why the connection for a request was never opened, so that no byte of the
 * request left. Undefined when that is not proven: a reset, a closed socket or
 * a request timeout says nothing. Valid only for a client that never retries.
 */
export function unopenedConnectionReason(error: unknown): string | undefined {
  let current = error;
  for (let depth = 0; depth < MAX_DEPTH && current; depth += 1) {
    const reason = connectFailure(current);
    if (reason !== undefined) return reason;
    current = field(current, "cause");
  }
  return undefined;
}

export function connectionLossDetail(error: unknown): string {
  const loss =
    typeof error === "object" && error !== null
      ? asConnectionLossError(error)
      : undefined;
  if (loss) return loss.detail ?? loss.summary;
  const message = field(error, "message");
  return typeof message === "string" && message.trim().length > 0
    ? message
    : String(error);
}

export function confirmLossByCheck(
  check: ConnectionLossError,
  error: unknown,
): ConnectionLossError {
  return new ConnectionLossError(check.summary, connectionLossDetail(error), {
    cause: error,
  });
}
