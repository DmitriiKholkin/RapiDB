import { describe, expect, it } from "vitest";
import {
  ConnectionLossError,
  classifyConnectionLoss,
  connectionLossSummary,
  unopenedConnectionReason,
} from "../../src/extension/utils/connectionLoss";
import { normalizeUnknownError } from "../../src/extension/utils/errorHandling";

function codeError(message: string, fields: Record<string, unknown>): Error {
  return Object.assign(new Error(message), fields);
}

function namedError(name: string, message: string): Error {
  const error = new Error(message);
  error.name = name;
  return error;
}

function serverSelectionError(
  types: string[],
  errors: Array<Error | undefined> = [],
): Error {
  return Object.assign(
    namedError(
      "MongoServerSelectionError",
      "Server selection timed out after 15000 ms",
    ),
    {
      reason: {
        servers: new Map(
          types.map((type, index) => [
            `10.0.0.${index}:27017`,
            { type, error: errors[index] },
          ]),
        ),
      },
    },
  );
}

const UNREACHABLE =
  "The database server is unreachable: the network path to it is unavailable.";
const TIMED_OUT =
  "The database server did not respond: the network connection timed out.";
const CLOSED = "The connection to the database server was closed unexpectedly.";
const REFUSED = "The database server refused the connection.";
const DNS = "The database server's hostname could not be resolved.";
const LOST = "The connection to the database server was lost.";

describe("connection loss messages", () => {
  it.each([
    [
      "socket EADDRNOTAVAIL (VPN dropped)",
      codeError("read EADDRNOTAVAIL", {
        code: "EADDRNOTAVAIL",
        syscall: "read",
      }),
      UNREACHABLE,
    ],
    [
      "socket ENETDOWN",
      codeError("write ENETDOWN", { code: "ENETDOWN" }),
      UNREACHABLE,
    ],
    [
      "socket EHOSTUNREACH",
      codeError("connect EHOSTUNREACH 10.0.0.5:5432", { code: "EHOSTUNREACH" }),
      UNREACHABLE,
    ],
    [
      "socket ETIMEDOUT",
      codeError("read ETIMEDOUT", { code: "ETIMEDOUT" }),
      TIMED_OUT,
    ],
    [
      "socket ECONNRESET",
      codeError("read ECONNRESET", { code: "ECONNRESET" }),
      CLOSED,
    ],
    ["socket EPIPE", codeError("write EPIPE", { code: "EPIPE" }), CLOSED],
    [
      "socket ECONNREFUSED",
      codeError("connect ECONNREFUSED 127.0.0.1:5432", {
        code: "ECONNREFUSED",
      }),
      REFUSED,
    ],
    [
      "DNS ENOTFOUND",
      codeError("getaddrinfo ENOTFOUND db.internal", { code: "ENOTFOUND" }),
      DNS,
    ],
    ["code only in the message", new Error("read EADDRNOTAVAIL"), UNREACHABLE],
    [
      "code on a nested cause",
      new Error("Query failed", {
        cause: codeError("read EADDRNOTAVAIL", { code: "EADDRNOTAVAIL" }),
      }),
      UNREACHABLE,
    ],
    [
      "Elasticsearch reply cut in the middle",
      Object.assign(new Error("other side closed"), {
        name: "ConnectionError",
      }),
      CLOSED,
    ],
    [
      "Elasticsearch socket closed by the server",
      Object.assign(
        new Error(
          "other side closed - Local: 127.0.0.1:50063, Remote: 127.0.0.1:9200",
        ),
        { name: "ConnectionError" },
      ),
      CLOSED,
    ],
    [
      "PostgreSQL client terminated unexpectedly",
      new Error("Connection terminated unexpectedly"),
      CLOSED,
    ],
    [
      "PostgreSQL client not queryable",
      new Error(
        "Client has encountered a connection error and is not queryable",
      ),
      LOST,
    ],
    [
      "MySQL PROTOCOL_CONNECTION_LOST",
      codeError("Connection lost: The server closed the connection.", {
        code: "PROTOCOL_CONNECTION_LOST",
        fatal: true,
      }),
      CLOSED,
    ],
    [
      "MySQL server gone away (2006)",
      codeError("MySQL server has gone away", {
        code: "CR_SERVER_GONE_ERROR",
        errno: 2006,
      }),
      CLOSED,
    ],
    [
      "MySQL closed-state command",
      new Error("Can't add new command when connection is in closed state"),
      LOST,
    ],
    [
      "MySQL communication link failure (08S01)",
      codeError("Communication link failure", {
        errno: 1158,
        sqlState: "08S01",
      }),
      LOST,
    ],
    [
      "SQL Server ESOCKET without a socket code",
      codeError("Connection lost - socket hang up", {
        name: "ConnectionError",
        code: "ESOCKET",
      }),
      LOST,
    ],
    [
      "SQL Server ESOCKET carrying a socket code",
      codeError("Connection lost - read ECONNRESET", {
        name: "ConnectionError",
        code: "ESOCKET",
      }),
      CLOSED,
    ],
    [
      "SQL Server ECONNCLOSED",
      codeError("Connection is closed.", {
        name: "ConnectionError",
        code: "ECONNCLOSED",
      }),
      LOST,
    ],
    [
      "SQL Server connection ETIMEOUT",
      codeError("Failed to connect to db:1433 in 15000ms", {
        name: "ConnectionError",
        code: "ETIMEOUT",
      }),
      TIMED_OUT,
    ],
    [
      "Oracle ORA-03113",
      codeError("ORA-03113: end-of-file on communication channel", {
        code: "ORA-03113",
        errorNum: 3113,
      }),
      CLOSED,
    ],
    [
      "Oracle ORA-03114",
      codeError("ORA-03114: not connected to ORACLE", {
        code: "ORA-03114",
        errorNum: 3114,
      }),
      LOST,
    ],
    [
      "Oracle NJS-003",
      codeError("NJS-003: invalid or closed connection", { code: "NJS-003" }),
      LOST,
    ],
    [
      "Oracle thick mode DPI-1080",
      new Error("DPI-1080: connection was closed by ORA-3113"),
      CLOSED,
    ],
    [
      "Oracle NJS-500",
      codeError("NJS-500: connection to the Oracle Database was broken", {
        code: "NJS-500",
      }),
      LOST,
    ],
    [
      "Oracle NJS-503 with a socket code",
      codeError(
        "NJS-503: connection to host db port 1521 could not be established. (CONNECTION_ID=x)\nError: connect EHOSTUNREACH 10.0.0.5:1521",
        { code: "NJS-503" },
      ),
      UNREACHABLE,
    ],
    [
      "MongoDB network error",
      namedError("MongoNetworkError", "connection 3 to 10.0.0.5:27017 closed"),
      LOST,
    ],
    [
      "MongoDB server selection with every server unknown",
      serverSelectionError(["Unknown", "Unknown"]),
      UNREACHABLE,
    ],
    [
      "Redis socket closed",
      namedError("SocketClosedUnexpectedlyError", "Socket closed unexpectedly"),
      CLOSED,
    ],
    [
      "Redis offline client",
      namedError("ClientOfflineError", "The client is offline"),
      LOST,
    ],
    [
      "Elasticsearch connection error with a socket code",
      namedError("ConnectionError", "connect ECONNREFUSED 127.0.0.1:9200"),
      REFUSED,
    ],
    [
      "Elasticsearch no living connections",
      namedError("NoLivingConnectionsError", "There are no living connections"),
      UNREACHABLE,
    ],
  ])("explains %s", (_label, error, summary) => {
    expect(connectionLossSummary(error)).toBe(summary);
    expect(normalizeUnknownError(error).message).toBe(
      `${summary} Details: ${error.message}`,
    );
  });

  it.each([
    [
      "a SQL error",
      codeError('relation "x" does not exist', { code: "42P01" }),
    ],
    [
      "an authentication failure",
      codeError("password authentication failed", { code: "28P01" }),
    ],
    [
      "SQL Server login failure",
      codeError("Login failed for user", {
        name: "ConnectionError",
        code: "ELOGIN",
      }),
    ],
    [
      "SQL Server request timeout",
      codeError("Timeout: Request failed to complete in 15000ms", {
        name: "RequestError",
        code: "ETIMEOUT",
      }),
    ],
    [
      "an Elasticsearch connection error without a network cause",
      namedError("ConnectionError", "self-signed certificate in chain"),
    ],
    [
      "a PostgreSQL foreign server failure reported through postgres_fdw",
      codeError('could not connect to server "remote"', {
        code: "08001",
        severity: "ERROR",
      }),
    ],
    [
      "a PostgreSQL dblink connection failure",
      codeError("could not establish connection", {
        code: "08006",
        severity: "ERROR",
      }),
    ],
    [
      "MySQL too many connections (08004)",
      codeError("Too many connections", {
        code: "ER_CON_COUNT_ERROR",
        errno: 1040,
        sqlState: "08004",
      }),
    ],
    [
      "an Oracle listener without a free handler",
      codeError(
        "NJS-511: connection to listener at host db port 1521 was refused. (CONNECTION_ID=x)\nCause: ORA-12516",
        { code: "NJS-511" },
      ),
    ],
    [
      "a network code quoted inside another message",
      new Error(
        "[RapiDB Filter] Column value failed: getaddrinfo ENOTFOUND db.internal",
      ),
    ],
    [
      "a MongoDB server selection during a replica set election",
      serverSelectionError(["Unknown", "RSSecondary"]),
    ],
    [
      "a PL/pgSQL exception whose text starts with a socket code",
      codeError("ECONNRESET while calling the payment service", {
        code: "P0001",
        severity: "ERROR",
      }),
    ],
    [
      "a MySQL SIGNAL whose text starts with a socket code",
      codeError("ETIMEDOUT reported by the upstream", {
        code: "ER_SIGNAL_EXCEPTION",
        errno: 1644,
        sqlState: "45000",
      }),
    ],
    [
      "a PostgreSQL error whose text matches a client message",
      codeError("Connection terminated unexpectedly", {
        code: "P0001",
        severity: "ERROR",
      }),
    ],
    ["a plain error", new Error("Something else went wrong")],
  ])("leaves %s unchanged", (_label, error) => {
    expect(connectionLossSummary(error)).toBeUndefined();
    expect(normalizeUnknownError(error).message).toBe(error.message);
  });

  it.each([
    [
      "PostgreSQL terminated by administrator (57P01, FATAL)",
      codeError("terminating connection due to administrator command", {
        code: "57P01",
        severity: "FATAL",
      }),
      CLOSED,
    ],
    [
      "PostgreSQL terminated by administrator on a Russian server",
      codeError("завершение подключения по команде администратора", {
        code: "57P01",
        severity: "ВАЖНО",
      }),
      CLOSED,
    ],
    [
      "PostgreSQL connection failure (08006)",
      codeError("connection failure", { code: "08006", severity: "FATAL" }),
      LOST,
    ],
    [
      "a postgres_fdw foreign server failure (08001, ERROR)",
      codeError('could not connect to server "remote"', {
        code: "08001",
        severity: "ERROR",
      }),
      UNREACHABLE,
    ],
    [
      "a MongoDB server selection error without topology",
      namedError(
        "MongoServerSelectionError",
        "Server selection timed out after 15000 ms",
      ),
      UNREACHABLE,
    ],
  ])("only suspects %s until a connection check fails", (_label, error, summary) => {
    expect(classifyConnectionLoss(error)).toEqual({
      summary,
      explained: false,
      confirmed: false,
    });
    expect(connectionLossSummary(error)).toBeUndefined();
    expect(normalizeUnknownError(error).message).toBe(error.message);
  });

  it("prefers an explained loss found deeper over a suspected one", () => {
    const error = codeError("connection failure", {
      code: "08006",
      severity: "FATAL",
      cause: codeError("read ECONNRESET", { code: "ECONNRESET" }),
    });

    expect(classifyConnectionLoss(error)).toEqual({
      summary: CLOSED,
      explained: true,
      confirmed: false,
    });
  });

  it.each([
    ["EADDRNOTAVAIL", "read EADDRNOTAVAIL", true],
    ["ENETUNREACH", "connect ENETUNREACH 10.0.0.5:5432", true],
    ["ECONNREFUSED", "connect ECONNREFUSED 10.0.0.5:5432", true],
    ["ENOTFOUND", "getaddrinfo ENOTFOUND db.internal", true],
    ["EAI_AGAIN", "getaddrinfo EAI_AGAIN db.internal", false],
    ["57P03", "the database system is shutting down", true],
    ["ECONNRESET", "read ECONNRESET", false],
    ["ETIMEDOUT", "read ETIMEDOUT", false],
    ["PROTOCOL_CONNECTION_LOST", "Connection lost", false],
  ])("treats %s as proof that the server itself cannot be reached: %s", (code, message, confirmed) => {
    expect(classifyConnectionLoss(codeError(message, { code }))).toMatchObject({
      explained: true,
      confirmed,
    });
    const normalized = normalizeUnknownError(codeError(message, { code }));
    expect(normalized).toBeInstanceOf(ConnectionLossError);
    expect((normalized as ConnectionLossError).confirmed).toBe(confirmed);
  });

  it.each([
    ["no server error", [undefined, undefined], UNREACHABLE, false],
    [
      "only closed sessions",
      [
        namedError("MongoNetworkError", "connection 3 to 10.0.0.0 closed"),
        undefined,
      ],
      LOST,
      false,
    ],
    [
      "a refused server",
      [
        namedError("MongoNetworkError", "connection 3 to 10.0.0.0 closed"),
        codeError("connect ECONNREFUSED 10.0.0.1:27017", {
          code: "ECONNREFUSED",
        }),
      ],
      REFUSED,
      true,
    ],
  ])("decides whether a MongoDB server selection with every server unknown proves the server is gone: %s", (_label, errors, summary, confirmed) => {
    expect(
      classifyConnectionLoss(
        serverSelectionError(["Unknown", "Unknown"], errors),
      ),
    ).toEqual({ summary, explained: true, confirmed });
  });

  it("explains a connection that could not be opened in time during an operation, and leaves the check to decide", () => {
    const opening = namedError(
      "DriverTimeoutError",
      "Database connection timed out after 15 second(s) while running connect.",
    );
    const running = namedError(
      "DriverTimeoutError",
      "Database operation timed out after 180 second(s) while running query.",
    );

    expect(
      classifyConnectionLoss(
        Object.assign(opening, { timeoutKind: "connection" }),
      ),
    ).toEqual({ summary: TIMED_OUT, explained: true, confirmed: false });
    expect(
      classifyConnectionLoss(
        Object.assign(running, { timeoutKind: "dbOperation" }),
      ),
    ).toBeUndefined();
  });

  it("does not read a network code from the text of a reply the server sent", () => {
    class ErrorReply extends Error {}
    const reply = new ErrorReply("ECONNRESET reported by a Lua script");

    expect(classifyConnectionLoss(reply)).toBeUndefined();
    expect(
      classifyConnectionLoss(new Error("ECONNRESET reported by a Lua script")),
    ).toMatchObject({ summary: CLOSED });
  });

  it("drops a note without losing the summary, detail or cause", () => {
    const cause = new Error("read ETIMEDOUT");
    const noted = new ConnectionLossError(TIMED_OUT, "read ETIMEDOUT", {
      cause,
      note: "Mutation outcome may be unknown.",
    });

    expect(noted.message).toBe(
      `${TIMED_OUT} Details: read ETIMEDOUT Mutation outcome may be unknown.`,
    );
    expect(noted.withoutNote()).toMatchObject({
      message: `${TIMED_OUT} Details: read ETIMEDOUT`,
      summary: TIMED_OUT,
      detail: "read ETIMEDOUT",
      cause,
    });
  });

  it("explains a lost connection once even when normalized repeatedly", () => {
    const once = normalizeUnknownError(
      codeError("read EADDRNOTAVAIL", { code: "EADDRNOTAVAIL" }),
    );
    const twice = normalizeUnknownError(once);
    const wrapped = normalizeUnknownError(
      new Error("Cannot load columns", { cause: once }),
    );

    expect(twice.message).toBe(`${UNREACHABLE} Details: read EADDRNOTAVAIL`);
    expect(connectionLossSummary(once)).toBe(UNREACHABLE);
    expect(wrapped.message).toBe("Cannot load columns");
  });

  it("keeps the original error reachable for code-based classification", () => {
    const original = codeError("read EADDRNOTAVAIL", { code: "EADDRNOTAVAIL" });

    const normalized = normalizeUnknownError(original);

    expect(normalized.cause).toMatchObject({ code: "EADDRNOTAVAIL" });
  });
});

it("calls a request unsent only when its connection was never opened", () => {
  const failure = (code: string, syscall?: string) =>
    Object.assign(new Error(`${syscall} ${code}`), { code, syscall });
  const wrapped = new Error("connection failed", {
    cause: new AggregateError(
      [failure("ECONNREFUSED", "connect"), failure("ETIMEDOUT", "connect")],
      "",
    ),
  });
  expect(unopenedConnectionReason(wrapped)).toBe(
    "connect ECONNREFUSED; connect ETIMEDOUT",
  );
  for (const code of [
    "ERR_TLS_CERT_ALTNAME_INVALID",
    "UND_ERR_CONNECT_TIMEOUT",
  ])
    expect(unopenedConnectionReason(failure(code))).toBeDefined();
  for (const unproven of [
    failure("ECONNRESET", "read"),
    failure("ETIMEDOUT", "read"),
    new AggregateError([
      failure("ECONNREFUSED", "connect"),
      failure("ECONNRESET", "read"),
    ]),
    new Error("other side closed"),
  ])
    expect(unopenedConnectionReason(unproven)).toBeUndefined();
});
