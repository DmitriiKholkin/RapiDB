import { describe, expect, it } from "vitest";
import { DynamoDBServiceException } from "../../src/extension/dbDrivers/clients/dynamodb";
import { errors } from "../../src/extension/dbDrivers/clients/elasticsearch";
import {
  Int32,
  MongoNetworkError,
  MongoServerError,
} from "../../src/extension/dbDrivers/clients/mongodb";
import { DatabaseError } from "../../src/extension/dbDrivers/clients/pg";
import { ErrorReply } from "../../src/extension/dbDrivers/clients/redis";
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

function mongo(
  errmsg: string,
  code: number | undefined,
  codeName: string | undefined,
): MongoServerError {
  return new MongoServerError({ errmsg, code, codeName });
}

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
      "MongoDB permission",
      mongo(
        "not authorized on payroll to execute command { find: 1 }",
        13,
        "Unauthorized",
      ),
      "13",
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
      "Oracle",
      Object.assign(new Error("ORA-00942: table or view does not exist"), {
        errorNum: 942,
        code: "ORA-00942",
      }),
      "ORA-00942",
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
      "a PostgreSQL login refusal",
      pg('password authentication failed for user "app"', "28P01", "FATAL"),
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
    ["a plain error", new Error("connect ECONNREFUSED 10.0.0.1:5432")],
    ["a MongoDB network error", new MongoNetworkError("connection closed")],
    [
      "a PostgreSQL pg_hba refusal",
      pg(
        'no pg_hba.conf entry for host "10.0.0.1", user "u"',
        "28000",
        "FATAL",
      ),
    ],
    [
      "a fatal error with an ordinary code",
      pg("the database system is shutting down", "42000", "FATAL"),
    ],
    ["a MySQL login failure", mysql("Access denied for user 'u'@'h'", 1045)],
    [
      "an Oracle logon failure",
      Object.assign(new Error("ORA-01017: invalid username/password"), {
        errorNum: 1017,
        code: "ORA-01017",
      }),
    ],
    [
      "a MongoDB authentication failure",
      new MongoServerError({ errmsg: "Authentication failed.", code: 18 }),
    ],
    ["a Redis cluster redirect", new ErrorReply("MOVED 3999 10.0.0.7:6381")],
    [
      "a DynamoDB authorization failure",
      dynamo(
        "AccessDeniedException",
        "User: arn:aws:iam::123456789012:user/app is not authorized",
      ),
    ],
    [
      "a mongos that cannot reach a shard",
      mongo(
        "Error connecting to shard-02.internal.example:27018 (10.2.3.4:27018) :: caused by :: Connection refused",
        6,
        "HostUnreachable",
      ),
    ],
    [
      "a page of a reverse proxy in front of Elasticsearch",
      elastic(
        403,
        "<html><head><title>403 Forbidden</title></head><body>nginx on es-gw-01.internal.example</body></html>",
      ),
    ],
    [
      "the MySQL catch-all a proxy fills with its own text",
      mysql(
        "target: app.0.primary: vttablet: rpc error: tablet zone1-0000000101 (10.2.3.4:15991)",
        1105,
      ),
    ],
    [
      "a SQL Server login failure",
      mssql("Login failed for user 'svc'.", 18456, 14),
    ],
    [
      "an error that only claims the SQLite flag without being one",
      { sqliteEngineReported: true, message: "/home/user/data.db" },
    ],
  ])("says nothing about %s", (_label, error) => {
    expect(describeDatabaseReportedError(error)).toBeUndefined();
  });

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
