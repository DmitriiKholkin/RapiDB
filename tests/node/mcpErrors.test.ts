import { DynamoDBServiceException } from "@aws-sdk/client-dynamodb";
import { errors } from "@elastic/elasticsearch";
import { Int32, MongoNetworkError, MongoServerError } from "mongodb";
import { DatabaseError } from "pg";
import { ErrorReply } from "redis";
import { describe, expect, it } from "vitest";
import { markQueryNotSent } from "../../src/extension/dbDrivers/queryErrorOutcome";
import { markRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import {
  boundErrorText,
  describeDatabaseReportedError,
  MCP_ERROR_TEXT_CHARS,
  withoutMongoCommandEcho,
} from "../../src/extension/mcp/mcpErrors";

function pg(message: string, code: string, severity = "ERROR"): DatabaseError {
  return Object.assign(new DatabaseError(message, message.length, "error"), {
    code,
    severity,
  });
}

function mysql(message: string, errno: number, extra: object = {}): Error {
  return Object.assign(new Error(message), {
    errno,
    sqlState: "HY000",
    code: "ER_SOMETHING",
    ...extra,
  });
}

function mssql(message: string, number: number, severity: number): Error {
  return Object.assign(new Error(message), {
    name: "RequestError",
    code: "EREQUEST",
    number,
    class: severity,
  });
}

function oracle(message: string, errorNum: number): Error {
  return Object.assign(new Error(message), {
    errorNum,
    code: `ORA-${String(errorNum).padStart(5, "0")}`,
  });
}

function mongo(
  errmsg: string,
  code: number | undefined,
  codeName: string | undefined,
): MongoServerError {
  return new MongoServerError({ errmsg, code, codeName });
}

// What the Elasticsearch client raises for a response with an error status.
function elastic(statusCode: number, body: unknown): errors.ResponseError {
  return new errors.ResponseError({
    statusCode,
    body,
    headers: {},
    warnings: null,
    meta: {
      attempts: 0,
      aborted: false,
      request: { params: { method: "POST", path: "/orders/_search" } },
    },
  } as never);
}

function dynamo(name: string, message: string): DynamoDBServiceException {
  return new DynamoDBServiceException({
    name,
    message,
    $fault: "client",
    $metadata: { httpStatusCode: 400, attempts: 1 },
  });
}

describe("describeDatabaseReportedError", () => {
  it.each([
    ["PostgreSQL", pg('relation "t" does not exist', "42P01"), "42P01"],
    [
      "PostgreSQL behind a wrapper",
      new Error("line 3: failed", { cause: pg("division by zero", "22012") }),
      "22012",
    ],
    ["MySQL", mysql("Table 'a.t' doesn't exist", 1146), "ER_SOMETHING"],
    [
      "SQL Server",
      Object.assign(new Error("Invalid object name 't'."), {
        name: "RequestError",
        code: "EREQUEST",
        number: 208,
        class: 16,
      }),
      "208",
    ],
    [
      "SQL Server permission",
      mssql(
        'The server principal "svc" is not able to access the database "payroll" under the current security context.',
        916,
        14,
      ),
      "916",
    ],
    [
      "PostgreSQL read-only transaction",
      pg("cannot execute DELETE in a read-only transaction", "25006"),
      "25006",
    ],
    [
      "MySQL permission",
      mysql("SELECT command denied to user 'svc'@'%' for table 'user'", 1142, {
        sqlState: "42000",
      }),
      "ER_SOMETHING",
    ],
    [
      "MySQL error raised by stored code",
      mysql("Order total must not be negative", 1644, { sqlState: "45000" }),
      "ER_SOMETHING",
    ],
    [
      "Oracle privilege",
      oracle("ORA-01031: insufficient privileges", 1031),
      "ORA-01031",
    ],
    [
      "MongoDB permission",
      mongo(
        "not authorized on payroll to execute command { find: 1 }",
        13,
        "Unauthorized",
      ),
      "13",
    ],
    [
      "MongoDB JavaScript error",
      mongo(
        "SyntaxError: unexpected token: identifier",
        139,
        "JSInterpreterFailure",
      ),
      "139",
    ],
    [
      "MongoDB memory limit of a stage",
      mongo("$lookup exceeded the memory limit", 146, "ExceededMemoryLimit"),
      "146",
    ],
    [
      "Elasticsearch parse error",
      elastic(400, {
        error: {
          type: "parsing_exception",
          reason: "unknown query [mtch]",
          root_cause: [
            { type: "parsing_exception", reason: "unknown query [mtch]" },
          ],
        },
        status: 400,
      }),
      "HTTP 400",
    ],
    [
      "Elasticsearch unknown index",
      elastic(404, {
        error: {
          type: "index_not_found_exception",
          reason: "no such index [ordrs]",
        },
        status: 404,
      }),
      "HTTP 404",
    ],
    [
      "MongoDB assertion without a name",
      mongo("Unrecognized pipeline stage name: '$foo'", 40324, "Location40324"),
      "40324",
    ],
    [
      "Redis permission",
      new ErrorReply(
        "NOPERM User svc has no permissions to access the 'k' key",
      ),
      "NOPERM",
    ],
    [
      "Oracle",
      Object.assign(new Error("ORA-00942: table or view does not exist"), {
        errorNum: 942,
        code: "ORA-00942",
      }),
      "ORA-00942",
    ],
    [
      "MongoDB",
      new MongoServerError({ errmsg: "unknown operator: $foo", code: 2 }),
      "2",
    ],
    ["Redis", new ErrorReply("WRONGTYPE Operation against a key"), "WRONGTYPE"],
    [
      "DynamoDB",
      dynamo("ResourceNotFoundException", "Requested resource not found"),
      "ResourceNotFoundException",
    ],
    [
      "SQLite",
      Object.assign(new Error("no such table: t"), { name: "SqliteError" }),
      "no code",
    ],
    [
      "SQLite, wrapped on its way out of the worker",
      Object.assign(new Error("no such table: t"), {
        name: "MutationNotExecutedError",
        code: "NOT_EXECUTED",
        sqliteEngineReported: true,
      }),
      "NOT_EXECUTED",
    ],
  ])("returns the text of a %s error with its code", (_engine, error, code) => {
    const described = describeDatabaseReportedError(error);

    expect(described?.code).toBe(code);
    const message =
      error instanceof Error && error.cause instanceof Error
        ? error.cause.message
        : (error as Error).message;
    expect(described?.message).toBe(
      error instanceof MongoServerError
        ? withoutMongoCommandEcho(message)
        : message,
    );
  });

  it("names only the command MongoDB refused, not the command it echoes with its session id", () => {
    const echoed = mongo(
      'not authorized on zz_agent_other to execute command { insert: "zz_agent_probe", documents: [ { a: 1 } ], ordered: true, lsid: { id: UUID("0f9e1c7a-0000-4000-8000-000000000000") }, maxTimeMS: 179998, $db: "zz_agent_other" }',
      13,
      "Unauthorized",
    );
    expect(describeDatabaseReportedError(echoed)?.message).toBe(
      "not authorized on zz_agent_other to execute command insert",
    );
    expect(withoutMongoCommandEcho("E11000 duplicate key error")).toBe(
      "E11000 duplicate key error",
    );
  });

  it("returns the database's own message, not a wrapper's", () => {
    const wrapped = new Error(
      'failed against db.internal.example as "app_user"',
      { cause: pg("division by zero", "22012") },
    );

    expect(describeDatabaseReportedError(wrapped)?.message).toBe(
      "division by zero",
    );
  });

  it("returns RapiDB's own answer about a request it never sent", () => {
    const refused = markQueryNotSent(
      markRequestRefusal(new Error("Invalid JSON in request")),
    );

    expect(describeDatabaseReportedError(refused)).toEqual({
      message: "Invalid JSON in request",
      code: "no code",
    });
  });

  // A connection that could not be opened, or was lost before the request
  // was sent, is "not sent" too: its outcome is known, its text is not the
  // request's (it names hosts and ports).
  it.each([
    [
      "a SQL Server connect timeout",
      Object.assign(
        new Error("Failed to connect to localhost:1433 in 15000ms"),
        {
          name: "ConnectionError",
          code: "ETIMEOUT",
        },
      ),
    ],
    [
      "a SQL Server connection loss",
      Object.assign(new Error("Connection lost - socket hang up"), {
        name: "ConnectionError",
        code: "ESOCKET",
      }),
    ],
    ["a plain error", new Error("Connection lost - read ECONNRESET")],
    [
      "a PostgreSQL login refusal",
      pg('password authentication failed for user "app"', "28P01", "FATAL"),
    ],
    [
      "a MySQL login refusal",
      Object.assign(new Error("Access denied for user 'app'@'10.0.0.2'"), {
        errno: 1045,
        sqlState: "28000",
        code: "ER_ACCESS_DENIED_ERROR",
      }),
    ],
  ])("hides %s that left the request unsent", (_label, error) => {
    expect(describeDatabaseReportedError(markQueryNotSent(error))).toBe(
      undefined,
    );
  });

  it("judges a database error raised before the request was sent by its class", () => {
    expect(
      describeDatabaseReportedError(
        markQueryNotSent(pg('database "nope" does not exist', "3D000")),
      ),
    ).toBe(undefined);
    expect(
      describeDatabaseReportedError(
        markQueryNotSent(pg('relation "t" does not exist', "42P01")),
      )?.message,
    ).toBe('relation "t" does not exist');
  });

  it.each([
    ["nothing", undefined],
    ["a string", "connect ECONNREFUSED 10.0.0.1:5432"],
    ["a plain error", new Error("connect ECONNREFUSED 10.0.0.1:5432")],
    [
      "a network error",
      Object.assign(new Error("getaddrinfo ENOTFOUND db.internal"), {
        code: "ENOTFOUND",
      }),
    ],
    ["a MongoDB network error", new MongoNetworkError("connection closed")],
    [
      "a PostgreSQL connection loss",
      pg("terminating connection", "57P01", "FATAL"),
    ],
    ["a PostgreSQL cancel", pg("canceling statement", "57014")],
    [
      "a PostgreSQL pg_hba refusal",
      pg(
        'no pg_hba.conf entry for host "10.0.0.1", user "u"',
        "28000",
        "FATAL",
      ),
    ],
    [
      "a PostgreSQL role failure reported as an error",
      pg('role "u" is not permitted to log in', "28000"),
    ],
    [
      "a PostgreSQL connection limit",
      pg("too many connections", "53300", "FATAL"),
    ],
    [
      "a PostgreSQL unknown database at connect",
      pg('database "x" does not exist', "3D000", "FATAL"),
    ],
    [
      "a fatal error with an ordinary code",
      pg("the database system is shutting down", "42000", "FATAL"),
    ],
    ["a MySQL login failure", mysql("Access denied for user 'u'@'h'", 1045)],
    ["a MySQL host refusal", mysql("Host 'h' is not allowed to connect", 1130)],
    ["a fatal MySQL error", mysql("Connection lost", 1146, { fatal: true })],
    ["a MySQL client error", mysql("Can't connect to server on 'h'", 2003)],
    [
      "an Oracle logon failure",
      Object.assign(new Error("ORA-01017: invalid username/password"), {
        errorNum: 1017,
        code: "ORA-01017",
      }),
    ],
    [
      "an Oracle account problem",
      Object.assign(new Error("ORA-28000: the account is locked"), {
        errorNum: 28000,
        code: "ORA-28000",
      }),
    ],
    [
      "an Oracle listener error",
      Object.assign(new Error("ORA-12514: TNS:listener does not know h:1521"), {
        errorNum: 12514,
        code: "ORA-12514",
      }),
    ],
    [
      "a MongoDB authentication failure",
      new MongoServerError({ errmsg: "Authentication failed.", code: 18 }),
    ],
    ["a Redis cluster redirect", new ErrorReply("MOVED 3999 10.0.0.7:6381")],
    [
      "a Redis authentication failure",
      new ErrorReply("WRONGPASS invalid pair"),
    ],
    [
      "a DynamoDB authorization failure",
      dynamo(
        "AccessDeniedException",
        "User: arn:aws:iam::123456789012:user/app is not authorized",
      ),
    ],
    [
      "a DynamoDB credential failure",
      dynamo("UnrecognizedClientException", "The security token is invalid"),
    ],
    // Errors a server reports on a working session that are about the
    // server, the session or other servers, not about the request.
    [
      "a mongos that cannot reach a shard",
      mongo(
        "Error connecting to shard-02.internal.example:27018 (10.2.3.4:27018) :: caused by :: Connection refused",
        6,
        "HostUnreachable",
      ),
    ],
    [
      "a MongoDB host that is not found",
      mongo("no such host shard-03", 7, "HostNotFound"),
    ],
    [
      "a MongoDB network timeout",
      mongo("timed out to 10.2.3.4:27018", 89, "NetworkTimeout"),
    ],
    [
      "a MongoDB socket error",
      mongo(
        "socket exception [SEND_ERROR] for 10.2.3.4",
        9001,
        "SocketException",
      ),
    ],
    [
      "a MongoDB read preference that no host satisfies",
      mongo(
        "Could not find host matching read preference for set rs0",
        133,
        "FailedToSatisfyReadPreference",
      ),
    ],
    [
      "a MongoDB shard that is not found",
      mongo("shard shard-02 not found", 70, "ShardNotFound"),
    ],
    [
      "a MongoDB node that is not found",
      mongo("node db3.internal:27017 not found", 74, "NodeNotFound"),
    ],
    [
      "a MongoDB code this version does not know",
      mongo("something about db9.internal", 987, "SomethingNew"),
    ],
    [
      "a MongoDB error without a code",
      mongo("something", undefined, undefined),
    ],
    [
      "a page of a reverse proxy in front of Elasticsearch",
      elastic(
        403,
        "<html><head><title>403 Forbidden</title></head><body>nginx on es-gw-01.internal.example</body></html>",
      ),
    ],
    [
      "a gateway's JSON that is no Elasticsearch error",
      elastic(404, {
        message: "no route to cluster es-prod-7 at 10.2.3.4:9200",
      }),
    ],
    [
      "an Elasticsearch error given as plain text",
      elastic(400, { error: "no handler found for uri at es-gw-01.internal" }),
    ],
    [
      "the MySQL catch-all a proxy fills with its own text",
      mysql(
        "target: app.0.primary: vttablet: rpc error: tablet zone1-0000000101 (10.2.3.4:15991)",
        1105,
      ),
    ],
    [
      "a SQL Server MSDTC message",
      mssql("MSDTC on server 'SQLPROD01' is unavailable.", 8501, 16),
    ],
    [
      "a SQL Server Windows account lookup",
      mssql(
        "Could not obtain information about Windows NT group/user 'CORP\\jsmith', error code 0x5.",
        15404,
        16,
      ),
    ],
    [
      "a SQL Server login failure",
      mssql("Login failed for user 'svc'.", 18456, 14),
    ],
    [
      "an Azure SQL firewall refusal",
      mssql(
        "Cannot open server 'x' requested by the login. Client with IP address '10.2.3.4' is not allowed to access the server.",
        40615,
        14,
      ),
    ],
    [
      "a SQL Server linked server error",
      mssql("Could not find server 'REPORTS02' in sys.servers.", 7202, 11),
    ],
    [
      "a SQL Server resource error",
      mssql("Could not allocate space", 1105, 17),
    ],
    [
      "a SQL Server error without a severity",
      Object.assign(new Error("Invalid object name 't'."), {
        name: "RequestError",
        code: "EREQUEST",
        number: 208,
      }),
    ],
    [
      "a Redis server that is loading",
      new ErrorReply("LOADING Redis is loading the dataset in memory"),
    ],
    [
      "a Redis replica without its master",
      new ErrorReply("MASTERDOWN Link with MASTER is down"),
    ],
    [
      "a Redis reply of a kind this version does not know",
      new ErrorReply("NEWKIND node 10.0.0.7 says no"),
    ],
    [
      "a PostgreSQL connection limit reported as an error",
      pg('too many connections for role "u"', "53300"),
    ],
    // Carries no host, but class 57 is a cancel to the outcome classifier,
    // so such an error is not taken as reported for the request at all.
    [
      "a PostgreSQL statement timeout",
      pg("canceling statement due to statement timeout", "57014"),
    ],
    [
      "a PostgreSQL internal error",
      pg('could not open file "base/16384/2613"', "XX000"),
    ],
    [
      "a PostgreSQL foreign server error",
      pg('could not connect to server "reports_srv"', "HV00N"),
    ],
    [
      "a PostgreSQL configuration error",
      pg("configuration file error", "F0000"),
    ],
    [
      "a PostgreSQL error of a class this version does not know",
      pg("custom", "ZZ001"),
    ],
    [
      "a PostgreSQL unknown database",
      pg('database "x" does not exist', "3D000"),
    ],
    [
      "a MySQL federated table error",
      mysql(
        "Unable to connect to foreign data source: Can't connect to MySQL server on '10.2.3.4'",
        1429,
      ),
    ],
    [
      "a MySQL network error",
      mysql("Got an error reading communication packets", 1158, {
        sqlState: "08S01",
      }),
    ],
    [
      "a MySQL error of a class this version does not know",
      mysql("custom", 1644, { sqlState: "99001" }),
    ],
    [
      "a MySQL error without a state",
      Object.assign(new Error("x"), {
        errno: 1146,
        sqlState: undefined,
        code: "ER_NO_SUCH_TABLE",
      }),
    ],
    [
      "an Oracle database link error",
      oracle(
        "ORA-02019: connection description for remote database not found",
        2019,
      ),
    ],
    [
      "an Oracle instance that is starting",
      oracle("ORA-01033: ORACLE initialization or shutdown in progress", 1033),
    ],
    [
      "an Oracle internal error",
      oracle("ORA-00600: internal error code, arguments: [x]", 600),
    ],
    [
      "a DynamoDB error of a kind this version does not know",
      dynamo("SomeNewException", "arn:aws:iam::123456789012:user/app"),
    ],
    [
      "an interrupted SQLite statement",
      Object.assign(new Error("interrupted"), { name: "SqliteError" }),
    ],
    [
      "an error that only claims the SQLite flag without being one",
      { sqliteEngineReported: true, message: "/home/user/data.db" },
    ],
  ])("says nothing about %s", (_label, error) => {
    expect(describeDatabaseReportedError(error)).toBeUndefined();
  });

  // RapiDB reads with BSON options that leave every value as the server
  // sent it, so the error reply of a find or aggregate is not decoded
  // either: its code is an Int32 object where the native client has a number.
  it("reads the code of a MongoDB error whose reply was left undecoded", () => {
    const undecoded = (code: unknown, codeName: string, errmsg: string) =>
      new MongoServerError({ errmsg, code, codeName });
    const badValue = undecoded(
      new Int32(2),
      "BadValue",
      "unknown top level operator: $bogus. If you have a field name that starts with a '$' symbol, consider using $getField or $setField.",
    );

    expect(describeDatabaseReportedError(badValue)).toEqual({
      message: badValue.message,
      code: "2",
    });
    expect(
      describeDatabaseReportedError(
        undecoded(
          new Int32(40324),
          "Location40324",
          "Unrecognized pipeline stage name: '$foo'",
        ),
      )?.code,
    ).toBe("40324");
    // The same classes stay out, however the code is carried.
    for (const error of [
      undecoded(
        new Int32(6),
        "HostUnreachable",
        "Error connecting to shard-02.internal.example:27018",
      ),
      undecoded(
        new Int32(18),
        "AuthenticationFailed",
        "Authentication failed.",
      ),
      undecoded(
        new Int32(133),
        "FailedToSatisfyReadPreference",
        "no host for set rs0",
      ),
      // Not a code at all.
      undecoded({ value: 2 }, "BadValue", "looks like one"),
      undecoded("2", "BadValue", "a string"),
    ]) {
      expect(describeDatabaseReportedError(error)).toBeUndefined();
    }
  });

  it("keeps original database text until the response bounds it", () => {
    const secret = "hunter2";
    const long = pg(`near "${secret}${"x".repeat(10_000)}"`, "42601");

    const described = describeDatabaseReportedError(long);

    expect(described?.message.startsWith(`near "${secret}xxx`)).toBe(true);
    expect(described?.message).toHaveLength(10014);
    const bounded = boundErrorText(described?.message ?? "");
    expect(bounded).toMatch(
      /…\[truncated: 10014 UTF-16 code units in total\]$/,
    );
    expect(bounded).toHaveLength(MCP_ERROR_TEXT_CHARS);
  });

  it("keeps an unusual code out of the log label", () => {
    const odd = Object.assign(new Error("boom"), {
      errno: 1146,
      sqlState: "42S02",
      code: "line one\nline two with spaces",
    });

    expect(describeDatabaseReportedError(odd)?.code).toBe("1146");
  });
});
