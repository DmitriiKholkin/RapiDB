import {
  ConditionalCheckFailedException,
  DynamoDBServiceException,
  InternalServerError,
  ProvisionedThroughputExceededException,
  ResourceNotFoundException,
} from "@aws-sdk/client-dynamodb";
import { marshall, NumberValueImpl, unmarshall } from "@aws-sdk/util-dynamodb";
import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import { isServerReportedQueryError } from "../../src/extension/dbDrivers/queryErrorOutcome";
import type {
  ColumnTypeMeta,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";
import { prepareApplyChangesPlan } from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { parseDynamoDbNativeQueryInputs } from "../../src/shared/dynamodbNative";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { applyChangesTransactional } from "../support/tableMutations";

const emptyBinaryCellMarker = "0x (empty binary)";

const config: ConnectionConfig = {
  id: "conn-ddb",
  name: "Dynamo",
  type: "dynamodb",
  awsRegion: "us-east-1",
};

function createColumns(): ColumnTypeMeta[] {
  return [
    {
      name: "tenant_id",
      type: "string",
      nativeType: "string",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      primaryKeyOrdinal: 1,
      primaryKeyRole: "partition",
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq", "neq", "like", "in"],
      valueSemantics: "plain",
    },
    {
      name: "user_id",
      type: "string",
      nativeType: "string",
      category: "text",
      nullable: false,
      isPrimaryKey: true,
      primaryKeyOrdinal: 2,
      primaryKeyRole: "sort",
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq", "neq", "like", "in", "gte", "lte"],
      valueSemantics: "plain",
    },
    {
      name: "email",
      type: "string",
      nativeType: "string",
      category: "text",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq", "neq", "like", "in", "is_null", "is_not_null"],
      valueSemantics: "plain",
    },
    {
      name: "age",
      type: "number",
      nativeType: "number",
      category: "float",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      filterable: true,
      filterOperators: [
        "eq",
        "neq",
        "gt",
        "gte",
        "lt",
        "lte",
        "between",
        "in",
        "is_null",
        "is_not_null",
      ],
      valueSemantics: "plain",
    },
  ];
}

function createMapColumn(): ColumnTypeMeta {
  return {
    name: "address",
    type: "map",
    nativeType: "map",
    category: "json",
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    filterOperators: ["eq", "neq", "like", "is_null", "is_not_null"],
    valueSemantics: "plain",
  };
}

type CreateDriverOptions = {
  columns?: ColumnTypeMeta[];
  describeTable?: {
    KeySchema: Array<{
      AttributeName: string;
      KeyType: "HASH" | "RANGE";
    }>;
    AttributeDefinitions: Array<{
      AttributeName: string;
      AttributeType: "S" | "N" | "B";
    }>;
    GlobalSecondaryIndexes?: Array<{
      IndexName: string;
      KeySchema: Array<{
        AttributeName: string;
        KeyType: "HASH" | "RANGE";
      }>;
      Projection?: {
        ProjectionType: "ALL" | "KEYS_ONLY" | "INCLUDE";
        NonKeyAttributes?: string[];
      };
      IndexStatus?: "CREATING" | "UPDATING" | "DELETING" | "ACTIVE";
    }>;
  };
};

function createDriver(options: CreateDriverOptions = {}) {
  const columns = options.columns ?? createColumns();
  const describeTable = options.describeTable ?? {
    KeySchema: [
      { AttributeName: "tenant_id", KeyType: "HASH" },
      { AttributeName: "user_id", KeyType: "RANGE" },
    ],
    AttributeDefinitions: [
      { AttributeName: "tenant_id", AttributeType: "S" },
      { AttributeName: "user_id", AttributeType: "S" },
      { AttributeName: "email", AttributeType: "S" },
    ],
    GlobalSecondaryIndexes: [
      {
        IndexName: "email-index",
        KeySchema: [
          { AttributeName: "email", KeyType: "HASH" },
          { AttributeName: "user_id", KeyType: "RANGE" },
        ],
        Projection: { ProjectionType: "ALL" },
      },
    ],
  };

  const queuedResponses: unknown[] = [];
  const driver = new DynamoDBDriver(config);
  const clientSend = vi.fn(
    async (command: {
      constructor: { name: string };
      input?: Record<string, unknown>;
    }) => {
      if (command.constructor.name === "ListTablesCommand") {
        return { TableNames: ["users"] };
      }
      if (command.constructor.name === "DescribeTableCommand") {
        return { Table: describeTable };
      }
      return queuedResponses.shift() ?? {};
    },
  );

  const driverState = driver as unknown as {
    client: { send: typeof clientSend } | null;
    connected: boolean;
    describeColumns: ReturnType<typeof vi.fn>;
  };
  driverState.connected = true;
  driverState.client = { send: clientSend };
  driverState.describeColumns = vi.fn(async () => columns);

  return {
    driver,
    clientSend,
    queueResponses: (...responses: unknown[]) => {
      queuedResponses.push(...responses);
    },
  };
}

function applyRowUpdate(
  driver: DynamoDBDriver,
  columns: ColumnTypeMeta[],
  primaryKeys: Record<string, unknown>,
  changes: Record<string, unknown>,
) {
  return applyChangesTransactional(
    createFakeConnectionManager({
      getConnection: () => ({ id: "conn-ddb" }),
      getDriver: () => driver,
    }),
    "conn-ddb",
    "us-east-1",
    "us-east-1",
    "users",
    [{ primaryKeys, changes }],
    columns,
  );
}

function toJsonSafeValue(value: unknown): unknown {
  if (Buffer.isBuffer(value)) {
    return value.toString("base64");
  }
  if (Array.isArray(value)) {
    return value.map((entry) => toJsonSafeValue(entry));
  }
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [
        key,
        toJsonSafeValue(entry),
      ]),
    );
  }
  return value;
}

function commandInputs(
  clientSend: ReturnType<typeof vi.fn>,
  commandName: string,
): Array<Record<string, unknown>> {
  return clientSend.mock.calls
    .map(([command]) => command)
    .filter((command) => command.constructor.name === commandName)
    .map((command) => command.input as Record<string, unknown>);
}

describe("DynamoDB lossless marker filter inputs (R9)", () => {
  const literal = emptyBinaryCellMarker;
  const escapedLiteral = `\\${literal}`;
  const nextLiteral = `\\${literal}`;
  const escapedNextLiteral = `\\\\${literal}`;
  const request = {
    database: "us-east-1",
    schema: "us-east-1",
    table: "users",
    page: 1,
    pageSize: 25,
    sort: null,
    skipCount: true,
  };

  function createMarkerDriver(
    extraItems: Array<{
      tenant_id: string;
      user_id: string;
      email: unknown;
    }> = [],
  ) {
    const fixture = createDriver();
    const items = [
      { tenant_id: "tenant", user_id: literal, email: literal },
      { tenant_id: "tenant", user_id: nextLiteral, email: nextLiteral },
      { tenant_id: "tenant", user_id: "binary", email: Buffer.alloc(0) },
      { tenant_id: "tenant", user_id: "partial", email: `prefix\\0x suffix` },
      { tenant_id: "tenant", user_id: "slashes", email: "path\\\\leaf" },
      ...extraItems,
    ];
    const originalSend = fixture.clientSend.getMockImplementation();
    fixture.clientSend.mockImplementation(async (command) => {
      const input = command.input as Record<string, unknown>;
      if (command.constructor.name === "GetItemCommand") {
        const key = unmarshall(input.Key as Parameters<typeof unmarshall>[0]);
        const item = items.find(
          (candidate) =>
            candidate.tenant_id === key.tenant_id &&
            candidate.user_id === key.user_id,
        );
        return item ? { Item: marshall(item) } : {};
      }
      if (
        command.constructor.name === "ScanCommand" ||
        command.constructor.name === "QueryCommand"
      ) {
        const expression = String(input.FilterExpression ?? "");
        const contains = /^contains\((#n\d+), (:v\d+)\)$/.exec(expression);
        const between = /^(#n\d+) BETWEEN (:v\d+) AND (:v\d+)$/.exec(
          expression,
        );
        const range = /^(#n\d+) (>=|>|<=|<) (:v\d+)$/.exec(expression);
        const names = (input.ExpressionAttributeNames ?? {}) as Record<
          string,
          string
        >;
        const values = unmarshall(
          (input.ExpressionAttributeValues ?? {}) as Parameters<
            typeof unmarshall
          >[0],
        );
        const matches = items.filter((item) => {
          if (contains) {
            const haystack = item[names[contains[1]] as keyof typeof item];
            const needle = values[contains[2]];
            if (typeof haystack === "string")
              return haystack.includes(String(needle));
            if (haystack instanceof Set || Array.isArray(haystack)) {
              return [...haystack].some(
                (member) => typeof member === "string" && member === needle,
              );
            }
            return false;
          }
          if (between || range) {
            const condition = between ?? range;
            if (!condition) return false;
            const actual = item[names[condition[1]] as keyof typeof item];
            if (typeof actual !== "string") return false;
            const compare = (bound: unknown) =>
              Buffer.compare(
                Buffer.from(actual, "utf8"),
                Buffer.from(String(bound), "utf8"),
              );
            if (between)
              return (
                compare(values[between[2]]) >= 0 &&
                compare(values[between[3]]) <= 0
              );
            const cmp = compare(values[condition[3]]);
            return condition[2] === ">"
              ? cmp > 0
              : condition[2] === ">="
                ? cmp >= 0
                : condition[2] === "<"
                  ? cmp < 0
                  : cmp <= 0;
          }
          return true;
        });
        return { Items: matches.map((item) => marshall(item)) };
      }
      return originalSend?.(command) ?? {};
    });
    return fixture;
  }

  it("gets each adjacent escaped S key from the actual request", async () => {
    const { driver, clientSend } = createMarkerDriver();
    for (const [raw, display] of [
      [literal, escapedLiteral],
      [nextLiteral, escapedNextLiteral],
    ]) {
      const page = await driver.readTablePage({
        ...request,
        filters: [
          { column: "tenant_id", operator: "eq", value: "tenant" },
          { column: "user_id", operator: "eq", value: display },
        ],
      });
      expect(page.rows).toEqual([
        expect.objectContaining({ user_id: display, email: display }),
      ]);
      expect(commandInputs(clientSend, "GetItemCommand").at(-1)?.Key).toEqual(
        marshall({ tenant_id: "tenant", user_id: raw }),
      );
      expect(driver.coerceInputValue(display, createColumns()[1])).toBe(raw);
    }
  });

  it.each([
    [escapedLiteral, [escapedLiteral, escapedNextLiteral]],
    ["0x", [escapedLiteral, escapedNextLiteral, "partial"]],
  ] as const)("keeps native Contains / streaming / materialized parity for %s", async (needle, expectedKeys) => {
    const results: string[][] = [];
    for (const mode of [
      "native",
      "streaming",
      "materialized",
      "materialized-like",
    ] as const) {
      const { driver, clientSend } = createMarkerDriver();
      const operator =
        mode === "native" || mode === "materialized-like" ? "like" : "ilike";
      const page = await driver.readTablePage({
        ...request,
        skipCount: mode !== "materialized" && mode !== "materialized-like",
        sort:
          mode === "materialized-like"
            ? { column: "email", direction: "asc" }
            : null,
        filters: [{ column: "email", operator, value: needle }],
      });
      results.push(page.rows.map((row) => String(row.user_id)).sort());
      if (mode === "native") {
        const input = commandInputs(clientSend, "ScanCommand")[0];
        const expectedNeedle = needle === escapedLiteral ? literal : needle;
        expect(input.ExpressionAttributeValues).toEqual({
          ":v0": { S: expectedNeedle },
        });
      }
    }
    expect(results).toEqual(
      Array.from({ length: 4 }, () => [...expectedKeys].sort()),
    );
  });

  it.each([
    false,
    true,
  ])("compares scalar Binary Equals, Not equal, and In by bytes, including empty 0x (skipCount=%s)", async (skipCount) => {
    const binaryColumn = {
      ...createColumns()[2],
      nativeType: "binary",
      category: "binary" as const,
    };
    const items = [
      { user_id: "empty", email: Buffer.alloc(0) },
      { user_id: "zero", email: Buffer.from([0]) },
      { user_id: "data", email: Buffer.from([0, 255, 100, 1]) },
      { user_id: "null", email: null },
      { user_id: "missing" },
    ];
    const { driver, queueResponses } = createDriver({
      columns: [...createColumns().slice(0, 2), binaryColumn],
    });
    queueResponses(
      ...Array.from({ length: 5 }, () => ({
        Items: items.map((item) => marshall(item)),
      })),
    );

    const read = (operator: "eq" | "neq" | "in", value: string) =>
      driver.readTablePage({
        ...request,
        skipCount,
        filters: [{ column: "email", operator, value }],
      });

    expect((await read("eq", "0x")).rows.map((row) => row.user_id)).toEqual([
      "empty",
    ]);
    expect(
      (await read("eq", emptyBinaryCellMarker)).rows.map((row) => row.user_id),
    ).toEqual(["empty"]);
    // Not equal keeps a NULL or missing attribute, as DynamoDB's own <> does
    // for every attribute type.
    expect(
      (await read("neq", "0x")).rows.map((row) => row.user_id).sort(),
    ).toEqual(["data", "missing", "null", "zero"]);
    expect(
      (await read("neq", "0x00ff6401")).rows.map((row) => row.user_id).sort(),
    ).toEqual(["empty", "missing", "null", "zero"]);
    expect(
      (await read("in", "0x,0x00")).rows.map((row) => row.user_id).sort(),
    ).toEqual(["empty", "zero"]);
  });
});

describe("parseDynamoDbNativeQueryInputs", () => {
  it("renders native query numbers as exact scalars with numeric metadata", async () => {
    const { driver, queueResponses } = createDriver();
    queueResponses({
      Items: [
        {
          amount: { N: "9007199254740993.1250" },
          count: { N: "9007199254740993" },
        },
      ],
    });
    const result = await driver.query(JSON.stringify({ TableName: "users" }));
    expect(result.rows).toEqual([
      { __col_0: "9007199254740993.1250", __col_1: "9007199254740993" },
    ]);
    expect(result.columnMeta).toEqual([
      { category: "decimal" },
      { category: "integer" },
    ]);
  });

  it("parses the empty-binary marker independently of sampled metadata", () => {
    const { driver } = createDriver();
    const binaryColumn: ColumnTypeMeta = {
      ...createMapColumn(),
      name: "payload",
      type: "binary",
      nativeType: "binary",
      category: "binary",
    };
    const textColumn: ColumnTypeMeta = {
      ...binaryColumn,
      name: "note",
      type: "string",
      nativeType: "string",
      category: "text",
    };

    expect(driver.coerceInputValue("0x", binaryColumn)).toEqual(
      Buffer.alloc(0),
    );
    expect(driver.coerceInputValue(emptyBinaryCellMarker, textColumn)).toEqual(
      Buffer.alloc(0),
    );
    expect(driver.coerceInputValue("", binaryColumn)).toBe("");
    expect(() => driver.coerceInputValue("0xA", binaryColumn)).toThrow(
      'DynamoDB Binary value for "payload" must be 0x-prefixed hex or base64.',
    );
    expect(driver.coerceInputValue("0x", textColumn)).toBe("0x");

    const escapedMarker = `\\${emptyBinaryCellMarker}`;
    expect(driver.formatOutputValue(emptyBinaryCellMarker, textColumn)).toBe(
      escapedMarker,
    );
    expect(driver.coerceInputValue(escapedMarker, binaryColumn)).toBe(
      emptyBinaryCellMarker,
    );
    expect(
      driver.coerceInputValue(`\\\\${emptyBinaryCellMarker}`, textColumn),
    ).toBe(escapedMarker);
  });

  it.each([
    {
      sampleType: "map",
      actual: "JSON-looking string",
      value: '{"n":9007199254740993}',
      expected: '{"n":9007199254740993}',
    },
    {
      sampleType: "string",
      actual: "exact number",
      value: NumberValueImpl.from("9007199254740993.1250"),
      expected: "9007199254740993.1250",
    },
    {
      sampleType: "number",
      actual: "string set",
      value: new Set(["a", "b"]),
      expected: "<<'a', 'b'>>",
    },
    {
      sampleType: "string",
      actual: "binary",
      value: Uint8Array.from([0xde, 0xad]),
      expected: "0xdead",
    },
  ])("formats actual $actual independently of sampled $sampleType metadata", ({
    sampleType,
    value,
    expected,
  }) => {
    const { driver } = createDriver();
    const category =
      sampleType === "map"
        ? "json"
        : sampleType === "list" || sampleType.endsWith(" set")
          ? "array"
          : sampleType === "binary"
            ? "binary"
            : sampleType === "number"
              ? "decimal"
              : "text";
    expect(
      driver.formatOutputValue(value, {
        ...createMapColumn(),
        type: sampleType,
        nativeType: sampleType,
        category,
      }),
    ).toEqual(expected);
  });

  it.each([
    new Set(["a"]),
    new Set([Buffer.from([0]), Buffer.from([255])]),
  ])("preserves nested set/binary AttributeValue types through editing (%s)", (special) => {
    const { driver } = createDriver();
    const column = createMapColumn();
    const original = { nested: [special] };
    const displayed = driver.formatOutputValue(original, column);
    expect(displayed).toMatch(/^DynamoDB native value/);
    const edited = driver.coerceInputValue(displayed, column);
    expect(toJsonSafeValue(marshall({ value: edited }))).toEqual(
      toJsonSafeValue(marshall({ value: original })),
    );
    expect(driver.formatOutputValue(edited, column)).toBe(displayed);
  });

  it("parses a single raw AWS request body", () => {
    expect(
      parseDynamoDbNativeQueryInputs(
        JSON.stringify({ TableName: "users", ConsistentRead: true }),
      ),
    ).toEqual([{ TableName: "users", ConsistentRead: true }]);
  });

  it("parses multiple consecutive raw AWS request bodies", () => {
    expect(
      parseDynamoDbNativeQueryInputs(
        [
          JSON.stringify({ TableName: "users", Limit: 1 }, null, 2),
          JSON.stringify({ TableName: "users", Limit: 2 }, null, 2),
        ].join("\n\n"),
      ),
    ).toEqual([
      { TableName: "users", Limit: 1 },
      { TableName: "users", Limit: 2 },
    ]);
  });

  it("rejects empty, malformed, and legacy envelope payloads", () => {
    expect(() => parseDynamoDbNativeQueryInputs("   ")).toThrow(
      /cannot be empty/i,
    );
    expect(() => parseDynamoDbNativeQueryInputs("{")).toThrow(
      /must be valid JSON/i,
    );
    expect(() =>
      parseDynamoDbNativeQueryInputs(
        JSON.stringify({ operation: "Scan", input: { TableName: "users" } }),
      ),
    ).toThrow(/remove the legacy operation wrapper/i);
  });
});

describe("DynamoDBDriver native API", () => {
  it.each([
    "ValidationException: Invalid FilterExpression: The filter expression is invalid",
    'Invalid DynamoDB table filter: column "age" requires a numeric value',
  ])("classifies table filter errors for stale-row handling: %s", (message) => {
    const { driver } = createDriver();

    expect(driver.getCapabilities().isTableFilterError?.(message)).toBe(true);
  });

  it("does not classify unrelated backend failures as table filter errors", () => {
    const { driver } = createDriver();

    expect(
      driver
        .getCapabilities()
        .isTableFilterError?.("NetworkingError: socket hang up"),
    ).toBe(false);
  });

  it.each([
    { operator: "in" as const, value: "true, not-a-bool" },
  ])("rejects invalid Boolean table filter operands before applying them: %s", async (filter) => {
    const booleanColumn: ColumnTypeMeta = {
      ...createColumns()[2],
      name: "active",
      type: "boolean",
      nativeType: "boolean",
      category: "boolean",
      valueSemantics: "boolean",
    };
    const { driver, clientSend, queueResponses } = createDriver({
      columns: [...createColumns(), booleanColumn],
    });
    const driverState = driver as unknown as {
      describeColumns: DynamoDBDriver["describeColumns"];
    };
    driverState.describeColumns =
      DynamoDBDriver.prototype.describeColumns.bind(driver);
    queueResponses({
      Items: [
        marshall({ tenant_id: "tenant", user_id: "bool-row", active: true }),
      ],
    });

    await expect(
      driver.readTablePage({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        page: 1,
        pageSize: 25,
        sort: null,
        skipCount: true,
        filters: [{ column: "active", ...filter }],
      }),
    ).rejects.toThrow(
      'Invalid DynamoDB table filter: column "active" requires true, false, 1, or 0; received "not-a-bool".',
    );

    const scans = commandInputs(clientSend, "ScanCommand");
    expect(scans).toHaveLength(1);
    expect(scans[0].FilterExpression).toBeUndefined();
    expect(commandInputs(clientSend, "QueryCommand")).toHaveLength(0);
  });

  it.each([
    { operator: "neq" as const, value: "hello", invalid: "hello" },
    { operator: "in" as const, value: "0x01, 0xZZ", invalid: "0xZZ" },
  ])("rejects invalid Binary table filter operands before applying them: $operator", async ({
    invalid,
    ...filter
  }) => {
    const binaryColumn: ColumnTypeMeta = {
      ...createColumns()[2],
      name: "blob",
      type: "binary",
      nativeType: "binary",
      category: "binary",
    };
    const { driver } = createDriver({
      columns: [...createColumns(), binaryColumn],
    });

    await expect(
      driver.readTablePage({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        page: 1,
        pageSize: 25,
        sort: null,
        skipCount: true,
        filters: [{ column: "blob", ...filter }],
      }),
    ).rejects.toThrow(
      `Invalid DynamoDB table filter: column "blob" requires 0x-prefixed hex or canonical base64 binary; received "${invalid}".`,
    );
  });

  it("keeps valid Boolean Equals and In table filters native", async () => {
    const booleanColumn: ColumnTypeMeta = {
      ...createColumns()[2],
      name: "active",
      type: "boolean",
      nativeType: "boolean",
      category: "boolean",
      valueSemantics: "boolean",
    };
    const { driver, clientSend, queueResponses } = createDriver({
      columns: [...createColumns(), booleanColumn],
    });
    queueResponses(
      {
        Items: [
          marshall({ tenant_id: "tenant", user_id: "yes", active: true }),
        ],
      },
      {
        Items: [
          marshall({ tenant_id: "tenant", user_id: "no", active: false }),
        ],
      },
    );

    await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      sort: null,
      skipCount: true,
      filters: [{ column: "active", operator: "eq", value: "true" }],
    });
    await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      sort: null,
      skipCount: true,
      filters: [{ column: "active", operator: "in", value: "0,1" }],
    });

    const scanInputs = commandInputs(clientSend, "ScanCommand");
    expect(scanInputs).toHaveLength(2);
    expect(scanInputs[0].ExpressionAttributeValues).toEqual({
      ":v0": { BOOL: true },
    });
    expect(scanInputs[1].ExpressionAttributeValues).toEqual({
      ":v0": { BOOL: false },
      ":v1": { BOOL: true },
    });
  });

  it("encodes Binary partition-key Equals operands as DynamoDB B values", async () => {
    const binaryPartitionKey: ColumnTypeMeta = {
      ...createColumns()[0],
      name: "pk",
      type: "binary",
      nativeType: "binary",
      category: "binary",
      primaryKeyRole: "partition",
    };
    const sortKey: ColumnTypeMeta = {
      ...createColumns()[1],
      name: "sk",
      primaryKeyRole: "sort",
    };
    const describeTable = {
      KeySchema: [
        { AttributeName: "pk", KeyType: "HASH" as const },
        { AttributeName: "sk", KeyType: "RANGE" as const },
      ],
      AttributeDefinitions: [
        { AttributeName: "pk", AttributeType: "B" as const },
        { AttributeName: "sk", AttributeType: "S" as const },
      ],
    };
    const bytes = Buffer.from("00ff6401", "hex");
    const { driver, clientSend, queueResponses } = createDriver({
      columns: [binaryPartitionKey, sortKey],
      describeTable,
    });
    queueResponses(
      { Items: [marshall({ pk: bytes, sk: "one" })] },
      { Items: [marshall({ pk: bytes, sk: "one" })] },
      { Items: [marshall({ pk: Buffer.from([1]), sk: "other" })] },
      { Items: [marshall({ pk: Buffer.from([1]), sk: "other" })] },
    );

    for (const value of ["0x00ff6401", "AP9kAQ==", "0x (empty binary)"]) {
      await driver.readTablePage({
        database: "us-east-1",
        schema: "us-east-1",
        table: "binary-key-items",
        page: 1,
        pageSize: 25,
        sort: null,
        skipCount: true,
        filters: [{ column: "pk", operator: "eq", value }],
      });
    }

    await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "binary-key-items",
      page: 1,
      pageSize: 25,
      sort: null,
      skipCount: true,
      filters: [
        { column: "pk", operator: "eq", value: "0x (empty binary)" },
        { column: "sk", operator: "eq", value: "empty" },
      ],
    });

    const queryInputs = commandInputs(clientSend, "QueryCommand");
    expect(queryInputs).toHaveLength(2);
    for (const input of queryInputs) {
      expect(input.KeyConditionExpression).toBe("#n0 = :v0");
      expect(input.ExpressionAttributeNames).toEqual({ "#n0": "pk" });
      expect(input.ExpressionAttributeValues).toEqual({
        ":v0": { B: bytes },
      });
    }
    expect(commandInputs(clientSend, "GetItemCommand")).toHaveLength(0);
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(2);
  });

  it("returns each row's native AttributeValue type for mixed-type columns", async () => {
    const { driver, queueResponses } = createDriver();
    queueResponses({
      Items: [
        marshall({
          tenant_id: "tenant-1",
          user_id: "string-row",
          age: "not-a-number",
        }),
        marshall({
          tenant_id: "tenant-1",
          user_id: "number-row",
          age: NumberValueImpl.from("9007199254740993.1250"),
        }),
      ],
    });

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      filters: [],
      sort: null,
      skipCount: true,
    });

    expect(page.rows.map((row) => row.user_id)).toEqual([
      "string-row",
      "number-row",
    ]);
    expect(page.rowValueTypes).toEqual([
      expect.objectContaining({
        age: { category: "text", nativeType: "string" },
      }),
      expect.objectContaining({
        age: { category: "decimal", nativeType: "number" },
      }),
    ]);
  });

  it.each([
    '{"TableName":}',
    '{"TableName":"users"}{"TableName":}',
  ])("wraps malformed JSON and executes no part of %s", async (text) => {
    const { driver, clientSend } = createDriver();
    expect(() => parseDynamoDbNativeQueryInputs(text)).toThrow(
      /^DynamoDB native query text must be valid JSON\./,
    );
    await expect(driver.query(text)).rejects.toThrow(
      /^DynamoDB native query text must be valid JSON\./,
    );
    expect(clientSend).not.toHaveBeenCalled();
  });

  it.each([
    "Users",
  ])("rejects CreateTable-shaped input for %s instead of dispatching Scan", async (tableName) => {
    const { driver, clientSend } = createDriver();
    const createTableRequest = {
      TableName: tableName,
      AttributeDefinitions: [{ AttributeName: "userId", AttributeType: "S" }],
      KeySchema: [{ AttributeName: "userId", KeyType: "HASH" }],
      BillingMode: "PAY_PER_REQUEST",
    };

    await expect(
      driver.query(JSON.stringify(createTableRequest)),
    ).rejects.toThrow(
      /does not support table administration requests \(CreateTable, UpdateTable, DeleteTable\)/i,
    );
    expect(clientSend).not.toHaveBeenCalled();
  });

  it("executes native JSON queries from the editor", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({
      Items: [
        marshall({
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "person@example.com",
        }),
      ],
    });

    const result = await driver.query(JSON.stringify({ TableName: "users" }), [
      "Scan",
    ]);

    const scanInputs = commandInputs(clientSend, "ScanCommand");
    expect(scanInputs).toHaveLength(1);
    expect(scanInputs[0]).toMatchObject({ TableName: "users" });
    expect(result.rowCount).toBe(1);
    expect(result.columns).toEqual(
      expect.arrayContaining(["email", "tenant_id", "user_id"]),
    );
  });

  it("retains native AttributeValue envelopes for Table and Query exports", async () => {
    const { driver, queueResponses } = createDriver();
    const items = [
      {
        tenant_id: "tenant-1",
        user_id: "user-1",
        exact: NumberValueImpl.from("9007199254740993.1250"),
        binary: Buffer.from([1, 2, 3]),
        stringSet: new Set(["alpha", "beta"]),
        numberSet: new Set([
          NumberValueImpl.from("2.00"),
          NumberValueImpl.from("9007199254740993"),
        ]),
        binarySet: new Set([Buffer.from([1, 2, 3]), Buffer.from([4, 5, 6])]),
        nested: {
          map: { amount: NumberValueImpl.from("9007199254740993") },
          list: ["entry", true, null],
        },
      },
      {
        tenant_id: "tenant-1",
        user_id: "user-2",
        nullable: null,
      },
    ];
    const scanResponse = { Items: items.map((item) => marshall(item)) };
    queueResponses(scanResponse);

    const queryResult = await driver.query(
      JSON.stringify({ TableName: "users" }),
      ["Scan"],
    );
    const queryRow = queryResult.exportRows?.[0];
    const queryValue = (column: string) =>
      queryRow?.[`__col_${queryResult.columns.indexOf(column)}`];
    expect(queryValue("exact")).toEqual({ N: "9007199254740993.1250" });
    expect(queryValue("binary")).toEqual({ B: "AQID" });
    expect(queryValue("stringSet")).toEqual({ SS: ["alpha", "beta"] });
    expect(queryValue("numberSet")).toEqual({
      NS: ["2.00", "9007199254740993"],
    });
    expect(queryValue("binarySet")).toEqual({ BS: ["AQID", "BAUG"] });
    expect(queryValue("nested")).toEqual({
      M: {
        map: { M: { amount: { N: "9007199254740993" } } },
        list: {
          L: [{ S: "entry" }, { BOOL: true }, { NULL: true }],
        },
      },
    });
    const nullableIndex = queryResult.columns.indexOf("nullable");
    expect(queryResult.exportRows?.[1]).toHaveProperty(
      `__col_${nullableIndex}`,
      { NULL: true },
    );
    expect(queryResult.missingCells).toContainEqual({
      rowIndex: 0,
      columnIndex: nullableIndex,
    });

    queueResponses(scanResponse);
    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      filters: [],
      sort: null,
      skipCount: true,
    });
    const chunk = driver.formatTableExportChunk({
      columns: page.columns,
      rows: page.rows,
    });
    const tableRow = chunk.rows[0];
    expect(tableRow.exact).toEqual({ N: "9007199254740993.1250" });
    expect(tableRow.binary).toEqual({ B: "AQID" });
    expect(tableRow.stringSet).toEqual({ SS: ["alpha", "beta"] });
    expect(tableRow.numberSet).toEqual({
      NS: ["2.00", "9007199254740993"],
    });
    expect(tableRow.binarySet).toEqual({ BS: ["AQID", "BAUG"] });
    expect(chunk.missingCells).toContainEqual({
      rowIndex: 0,
      columnIndex: page.columns.findIndex(
        (column) => column.name === "nullable",
      ),
    });
  });

  it("infers UpdateItem when the editor action is still the generic default", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Attributes: marshall({ tenant_id: "tenant-1" }) });

    const result = await driver.query(
      JSON.stringify({
        TableName: "users",
        Key: marshall({ tenant_id: "tenant-1", user_id: "user-1" }),
        UpdateExpression: "SET #email = :email",
        ExpressionAttributeNames: { "#email": "email" },
        ExpressionAttributeValues: {
          ":email": marshall({ value: "updated@example.com" }).value,
        },
        ReturnValues: "ALL_NEW",
      }),
      ["Query"],
    );

    expect(commandInputs(clientSend, "UpdateItemCommand")).toHaveLength(1);
    expect(result.rowCount).toBe(1);
    expect(result.affectedRows).toBe(1);
  });

  it("executes multiple consecutive request bodies with the selected action", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses(
      {
        Items: [
          marshall({
            tenant_id: "tenant-1",
            user_id: "user-1",
            email: "one@example.com",
          }),
        ],
      },
      {
        Items: [
          marshall({
            tenant_id: "tenant-2",
            user_id: "user-2",
            email: "two@example.com",
          }),
        ],
      },
    );

    const result = await driver.query(
      [
        JSON.stringify({ TableName: "users", Limit: 1 }, null, 2),
        JSON.stringify({ TableName: "users", Limit: 2 }, null, 2),
      ].join("\n\n"),
      ["Scan"],
    );

    const scanInputs = commandInputs(clientSend, "ScanCommand");
    expect(scanInputs).toHaveLength(2);
    expect(scanInputs[0]).toMatchObject({ TableName: "users", Limit: 1 });
    expect(scanInputs[1]).toMatchObject({ TableName: "users", Limit: 2 });
    expect(result.rowCount).toBe(2);
    expect(result.rows.flatMap((row) => Object.values(row))).toEqual(
      expect.arrayContaining([
        "tenant-1",
        "user-1",
        "one@example.com",
        "tenant-2",
        "user-2",
        "two@example.com",
      ]),
    );
  });

  it("dispatches batch and transaction native commands from selected actions", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses(
      {
        Responses: {
          users: [marshall({ tenant_id: "tenant-1", user_id: "user-1" })],
          audit: [marshall({ id: "event-1" })],
        },
      },
      {
        Responses: [
          {
            Item: marshall({ tenant_id: "tenant-2", user_id: "user-2" }),
          },
        ],
      },
      {
        UnprocessedItems: {
          users: [
            {
              DeleteRequest: {
                Key: marshall({ tenant_id: "tenant-4", user_id: "user-4" }),
              },
            },
          ],
        },
      },
      {},
    );

    const batchGetResult = await driver.query(
      JSON.stringify({
        RequestItems: {
          users: {
            Keys: [marshall({ tenant_id: "tenant-1", user_id: "user-1" })],
          },
          audit: {
            Keys: [marshall({ id: "event-1" })],
          },
        },
      }),
      ["batchGetItemCommand"],
    );

    const transactGetResult = await driver.query(
      JSON.stringify({
        TransactItems: [
          {
            Get: {
              TableName: "users",
              Key: marshall({ tenant_id: "tenant-2", user_id: "user-2" }),
            },
          },
        ],
      }),
      ["transactgetitems"],
    );

    const batchWriteResult = await driver.query(
      JSON.stringify({
        RequestItems: {
          users: [
            {
              PutRequest: {
                Item: marshall({ tenant_id: "tenant-3", user_id: "user-3" }),
              },
            },
            {
              DeleteRequest: {
                Key: marshall({ tenant_id: "tenant-4", user_id: "user-4" }),
              },
            },
          ],
        },
      }),
      ["BatchWriteItemCommand"],
    );

    const transactWriteResult = await driver.query(
      JSON.stringify({
        TransactItems: [
          {
            Put: {
              TableName: "users",
              Item: marshall({ tenant_id: "tenant-5", user_id: "user-5" }),
            },
          },
          {
            Delete: {
              TableName: "users",
              Key: marshall({ tenant_id: "tenant-6", user_id: "user-6" }),
            },
          },
        ],
      }),
      ["TransactWriteItems"],
    );

    expect(commandInputs(clientSend, "BatchGetItemCommand")).toHaveLength(1);
    expect(commandInputs(clientSend, "TransactGetItemsCommand")).toHaveLength(
      1,
    );
    expect(commandInputs(clientSend, "BatchWriteItemCommand")).toHaveLength(1);
    expect(commandInputs(clientSend, "TransactWriteItemsCommand")).toHaveLength(
      1,
    );
    expect(batchGetResult.rowCount).toBe(2);
    expect(transactGetResult.rowCount).toBe(1);
    expect(batchWriteResult.affectedRows).toBe(1);
    expect(batchWriteResult.writeReport).toEqual({
      status: "unknown",
      summary: expect.stringMatching(
        /^DynamoDB did not process 1 of the 2 write request\(s\) in the replies it returned: they were not applied\./,
      ),
      counts: {
        writeRequests: 2,
        processedWriteRequests: 1,
        unprocessedWriteRequests: 1,
      },
      statements: [
        {
          statement: 1,
          status: "unknown",
          counts: {
            writeRequests: 2,
            processedWriteRequests: 1,
            unprocessedWriteRequests: 1,
          },
        },
      ],
      unprocessed: [
        {
          statement: 1,
          table: "users",
          request: "DeleteRequest",
          key: marshall({ tenant_id: "tenant-4", user_id: "user-4" }),
        },
      ],
    });
    expect(transactWriteResult.affectedRows).toBe(2);
    expect(transactWriteResult.writeReport).toBeUndefined();
    expect(
      [...batchGetResult.rows, ...transactGetResult.rows].flatMap((row) =>
        Object.values(row),
      ),
    ).toEqual(
      expect.arrayContaining([
        "users",
        "audit",
        "event-1",
        "tenant-1",
        "user-1",
        "tenant-2",
        "user-2",
      ]),
    );
  });

  it("rejects saved legacy PartiQL queries", async () => {
    const { driver } = createDriver();

    await expect(
      driver.query('SELECT * FROM "users" WHERE "tenant_id" = \'tenant-1\''),
    ).rejects.toThrow(/PartiQL is no longer supported/i);
  });

  it("builds native JSON previews for insert, update, and delete mutations", () => {
    const { driver } = createDriver();

    const insertPreview = JSON.parse(
      driver.buildMutationPreviewStatement(
        "insert",
        "us-east-1",
        "us-east-1",
        "users",
        {
          values: {
            tenant_id: "tenant-1",
            user_id: "user-1",
            email: "person@example.com",
          },
        },
      ),
    ) as Record<string, unknown>;
    expect(insertPreview).toMatchObject({ TableName: "users" });
    expect(insertPreview).not.toHaveProperty("operation");

    const updatePreview = JSON.parse(
      driver.buildMutationPreviewStatement(
        "update",
        "us-east-1",
        "us-east-1",
        "users",
        {
          primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
          changes: { email: "next@example.com" },
        },
      ),
    ) as Record<string, unknown>;
    expect(updatePreview).toMatchObject({
      TableName: "users",
      UpdateExpression: "SET #u0 = :u0",
    });

    const deletePreviews = driver
      .buildMutationPreviewStatement(
        "delete",
        "us-east-1",
        "us-east-1",
        "users",
        {
          primaryKeyValuesList: [
            { tenant_id: "tenant-1", user_id: "user-1" },
            { tenant_id: "tenant-2", user_id: "user-2" },
          ],
        },
      )
      .split("\n\n")
      .map((entry) => JSON.parse(entry) as Record<string, unknown>);
    expect(deletePreviews).toHaveLength(2);
    expect(deletePreviews[0]).toMatchObject({ TableName: "users" });
    expect(deletePreviews[1]).toMatchObject({ TableName: "users" });
    expect(deletePreviews[0]).not.toHaveProperty("operation");
    expect(deletePreviews[1]).not.toHaveProperty("operation");
  });

  it("rejects invalid numeric edits before creating or sending an UpdateItem", async () => {
    const { driver, clientSend } = createDriver();
    const ageColumn = createColumns().find((column) => column.name === "age");
    expect(ageColumn).toBeDefined();
    expect(
      driver.coerceInputValue(
        "9007199254740993.1250",
        ageColumn as ColumnTypeMeta,
      ),
    ).toEqual(NumberValueImpl.from("9007199254740993.1250"));

    await expect(
      applyRowUpdate(
        driver,
        createColumns(),
        { tenant_id: "tenant-1", user_id: "user-1" },
        { age: "not-a-number" },
      ),
    ).rejects.toThrow(
      'DynamoDB Number value for "age" must be a valid number.',
    );
    expect(commandInputs(clientSend, "UpdateItemCommand")).toHaveLength(0);
  });

  it("preserves string-encoded decimal tokens when editing a DynamoDB Number Set", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    const numberSetColumn: ColumnTypeMeta = {
      ...createColumns()[2],
      name: "numberSet",
      type: "number set",
      nativeType: "number set",
      category: "array",
    };
    const columns = [...createColumns(), numberSetColumn];
    const input = '["1.25","9007199254740993","7.50"]';
    const expected = new Set([
      NumberValueImpl.from("1.25"),
      NumberValueImpl.from("9007199254740993"),
      NumberValueImpl.from("7.50"),
    ]);
    queueResponses({
      Attributes: marshall({
        tenant_id: "tenant-1",
        user_id: "user-1",
        numberSet: expected,
      }),
    });

    expect(driver.coerceInputValue(input, numberSetColumn)).toEqual(expected);

    expect(
      await applyRowUpdate(
        driver,
        columns,
        { tenant_id: "tenant-1", user_id: "user-1" },
        { numberSet: input },
      ),
    ).toMatchObject({ success: true });

    expect(
      commandInputs(clientSend, "UpdateItemCommand")[0]
        ?.ExpressionAttributeValues,
    ).toEqual({
      ":u0": { NS: ["1.25", "9007199254740993", "7.50"] },
    });
  });

  it("validates Binary Set edits and rejects repeated bytes", async () => {
    const { driver, clientSend } = createDriver();
    const binarySetColumn: ColumnTypeMeta = {
      ...createColumns()[2],
      name: "binarySet",
      type: "binary set",
      nativeType: "binary set",
      category: "array",
    };
    const columns = [...createColumns(), binarySetColumn];
    const expected = new Set([Buffer.from([1, 2, 3]), Buffer.from([4, 5, 6])]);

    expect(
      driver.coerceInputValue("<<0x010203, 0x040506>>", binarySetColumn),
    ).toEqual(expected);
    expect(
      driver.coerceInputValue('["0x010203","BAUG"]', binarySetColumn),
    ).toEqual(expected);
    for (const malformed of [
      "<<0x01GG, 0x040506>>",
      '["0x01GG"]',
      "<<>>",
      emptyBinaryCellMarker,
      `\\${emptyBinaryCellMarker}`,
      '\\DynamoDB native value (nested sets/binary): {"BS":["AQID"]}',
    ]) {
      expect(() => driver.coerceInputValue(malformed, binarySetColumn)).toThrow(
        /DynamoDB binary set/,
      );
    }

    await expect(
      applyRowUpdate(
        driver,
        columns,
        { tenant_id: "tenant-1", user_id: "user-1" },
        { binarySet: "<<0x01GG, 0x040506>>" },
      ),
    ).rejects.toThrow(/DynamoDB binary set/);

    await expect(
      applyRowUpdate(
        driver,
        columns,
        { tenant_id: "tenant-1", user_id: "user-1" },
        { binarySet: "<<0x010203, AQID>>" },
      ),
    ).rejects.toThrow(/DynamoDB binary set values must be unique/);
    expect(clientSend).not.toHaveBeenCalled();
  });

  it("uses each DynamoDB row's original type when preparing edit previews", () => {
    const { driver } = createDriver();
    const manager = createFakeConnectionManager({
      getConnection: () => ({ id: "conn-ddb", readOnly: false }),
      getDriver: () => driver,
    });
    const ageColumn = createColumns().find((column) => column.name === "age");
    expect(ageColumn).toBeDefined();
    const preview = vi.spyOn(driver, "buildMutationPreviewStatement");

    const stringRowPlan = prepareApplyChangesPlan(
      manager,
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      [
        {
          primaryKeys: { tenant_id: "tenant-1", user_id: "string-row" },
          changes: { age: "not-a-number" },
          originalTypes: {
            age: { category: "text", nativeType: "string" },
          },
        },
      ],
      createColumns(),
    );
    expect(stringRowPlan.executable).toBe(true);
    if (!stringRowPlan.executable)
      throw new Error("Expected a string-row preview");
    expect(stringRowPlan.plan.updates[0].changes.age).toBe("not-a-number");
    expect(preview).toHaveBeenCalledOnce();

    preview.mockClear();
    const stringSampleColumn = {
      ...(ageColumn as ColumnTypeMeta),
      type: "string",
      nativeType: "string",
      category: "text" as const,
    };
    const stringSampleColumns = createColumns().map((column) =>
      column.name === "age" ? stringSampleColumn : column,
    );
    expect(() =>
      prepareApplyChangesPlan(
        manager,
        "conn-ddb",
        "us-east-1",
        "us-east-1",
        "users",
        [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "number-row" },
            changes: { age: "not-a-number" },
            originalTypes: {
              age: { category: "decimal", nativeType: "number" },
            },
          },
        ],
        stringSampleColumns,
      ),
    ).toThrow('DynamoDB Number value for "age" must be a valid number.');
    expect(preview).not.toHaveBeenCalled();
  });

  it("coerces edited DynamoDB values into native types before building previews", async () => {
    const { driver } = createDriver();
    const mutationService = new TableMutationService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      }),
      {
        getColumns: async () => [
          ...createColumns(),
          {
            name: "active",
            type: "boolean",
            nativeType: "boolean",
            category: "boolean",
            nullable: true,
            isPrimaryKey: false,
            isForeignKey: false,
            filterable: true,
            filterOperators: ["eq", "neq", "is_null", "is_not_null"],
            valueSemantics: "boolean",
          },
          {
            name: "profile",
            type: "map",
            nativeType: "map",
            category: "json",
            nullable: true,
            isPrimaryKey: false,
            isForeignKey: false,
            filterable: true,
            filterOperators: ["like", "is_null", "is_not_null"],
            valueSemantics: "plain",
          },
          {
            name: "tags",
            type: "string set",
            nativeType: "string set",
            category: "array",
            nullable: true,
            isPrimaryKey: false,
            isForeignKey: false,
            filterable: true,
            filterOperators: ["like", "is_null", "is_not_null"],
            valueSemantics: "plain",
          },
          {
            name: "history",
            type: "list",
            nativeType: "list",
            category: "array",
            nullable: true,
            isPrimaryKey: false,
            isForeignKey: false,
            filterable: true,
            filterOperators: ["like", "is_null", "is_not_null"],
            valueSemantics: "plain",
          },
          {
            name: "payload",
            type: "binary",
            nativeType: "binary",
            category: "binary",
            nullable: true,
            isPrimaryKey: false,
            isForeignKey: false,
            filterable: false,
            filterOperators: ["is_null", "is_not_null"],
            valueSemantics: "plain",
          },
        ],
      },
    );

    const plan = await mutationService.prepareInsertRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      {
        tenant_id: "tenant-1",
        user_id: "user-1",
        age: "31",
        active: "true",
        profile: '{"tier":"pro","visits":3}',
        tags: '["alpha","beta"]',
        history: '[1,"two",true]',
        payload: "0xdeadbeef",
      },
    );

    expect(plan.mode).toBe("driver");
    expect(plan.values).toEqual({
      tenant_id: "tenant-1",
      user_id: "user-1",
      age: NumberValueImpl.from("31"),
      active: true,
      profile: { tier: "pro", visits: NumberValueImpl.from("3") },
      tags: new Set(["alpha", "beta"]),
      history: [NumberValueImpl.from("1"), "two", true],
      payload: Buffer.from([0xde, 0xad, 0xbe, 0xef]),
    });

    const preview = JSON.parse(plan.previewStatements[0] ?? "{}") as {
      ConditionExpression?: string;
      ExpressionAttributeNames?: Record<string, unknown>;
      Item?: Record<string, unknown>;
    };
    expect(preview.ConditionExpression).toBe(
      "attribute_not_exists(#k0) AND attribute_not_exists(#k1)",
    );
    expect(preview.ExpressionAttributeNames).toEqual({
      "#k0": "tenant_id",
      "#k1": "user_id",
    });
    expect(preview.Item).toEqual(
      toJsonSafeValue(
        marshall(
          {
            tenant_id: "tenant-1",
            user_id: "user-1",
            age: 31,
            active: true,
            profile: { tier: "pro", visits: 3 },
            tags: new Set(["alpha", "beta"]),
            history: [1, "two", true],
            payload: Buffer.from([0xde, 0xad, 0xbe, 0xef]),
          },
          { removeUndefinedValues: true },
        ),
      ),
    );
  });

  it("edits, marshals, and reloads empty binary without changing text or NULL", async () => {
    const payloadColumn: ColumnTypeMeta = {
      ...createMapColumn(),
      name: "payload",
      type: "binary",
      nativeType: "binary",
      category: "binary",
      filterable: false,
      filterOperators: ["is_null", "is_not_null"],
    };
    const columns = [...createColumns(), payloadColumn];
    const { driver, clientSend, queueResponses } = createDriver({ columns });
    queueResponses(
      { Attributes: marshall({ payload: Buffer.alloc(0) }) },
      { Attributes: marshall({ payload: "" }) },
      { Attributes: marshall({ email: "0x" }) },
      { Attributes: marshall({ email: emptyBinaryCellMarker }) },
      { Attributes: marshall({ email: null }) },
    );
    const keys = { tenant_id: "tenant-1", user_id: "user-1" };
    const emptyBinaryDisplay = driver.formatOutputValue(
      Buffer.alloc(0),
      payloadColumn,
    );
    expect(emptyBinaryDisplay).toBe(emptyBinaryCellMarker);

    const update = async (changes: Record<string, unknown>) =>
      expect(
        await applyRowUpdate(driver, columns, keys, changes),
      ).toMatchObject({ success: true });
    await update({ payload: String(emptyBinaryDisplay) });
    await update({ payload: "" });
    await update({ email: "0x" });
    const literalMarkerDisplay = driver.formatOutputValue(
      emptyBinaryCellMarker,
      columns.find((column) => column.name === "email") as ColumnTypeMeta,
    );
    expect(literalMarkerDisplay).toBe(`\\${emptyBinaryCellMarker}`);
    await update({ email: String(literalMarkerDisplay) });
    await update({ email: null });

    const updates = commandInputs(clientSend, "UpdateItemCommand");
    expect(updates).toHaveLength(5);
    const updateValues = updates.map(
      (update) => update.ExpressionAttributeValues as Record<string, unknown>,
    );
    const binaryAttribute = updateValues[0][":u0"] as never;
    expect(binaryAttribute).toEqual({ B: Buffer.alloc(0) });
    const reloadedBinary = unmarshall({ payload: binaryAttribute }).payload;
    expect(driver.formatOutputValue(reloadedBinary, payloadColumn)).toBe(
      emptyBinaryCellMarker,
    );
    expect(updateValues[1][":u0"]).toEqual({ S: "" });
    expect(updateValues[2][":u0"]).toEqual({ S: "0x" });
    expect(updateValues[3][":u0"]).toEqual({ S: emptyBinaryCellMarker });
    expect(updateValues[4][":u0"]).toEqual({ NULL: true });
  });

  it("executes native item operations for insert, update, and delete", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses(
      {},
      { Attributes: marshall({ tenant_id: "tenant-1" }) },
      { Attributes: marshall({ tenant_id: "tenant-1" }) },
      {},
    );

    await expect(
      driver.insertRow({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        values: {
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "person@example.com",
        },
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
            changes: { email: "next@example.com" },
          },
        ],
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    await expect(
      driver.deleteRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        primaryKeyValuesList: [
          { tenant_id: "tenant-1", user_id: "user-1" },
          { tenant_id: "tenant-2", user_id: "user-2" },
        ],
      }),
    ).resolves.toMatchObject({
      affectedRows: 1,
      rowOutcomes: [{ status: "deleted" }, { status: "notfound" }],
    });

    const putInputs = commandInputs(clientSend, "PutItemCommand");
    expect(putInputs[0]).toMatchObject({
      TableName: "users",
      ConditionExpression:
        "attribute_not_exists(#k0) AND attribute_not_exists(#k1)",
      ExpressionAttributeNames: {
        "#k0": "tenant_id",
        "#k1": "user_id",
      },
      Item: marshall(
        {
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "person@example.com",
        },
        { removeUndefinedValues: true },
      ),
    });

    const updateInputs = commandInputs(clientSend, "UpdateItemCommand");
    expect(updateInputs[0]).toMatchObject({
      TableName: "users",
      Key: marshall(
        { tenant_id: "tenant-1", user_id: "user-1" },
        { removeUndefinedValues: true },
      ),
      UpdateExpression: "SET #u0 = :u0",
      ConditionExpression: "attribute_exists(#k0) AND attribute_exists(#k1)",
      ReturnValues: "ALL_NEW",
      ExpressionAttributeNames: {
        "#u0": "email",
        "#k0": "tenant_id",
        "#k1": "user_id",
      },
      ExpressionAttributeValues: {
        ":u0": marshall(
          { value: "next@example.com" },
          { removeUndefinedValues: true },
        ).value,
      },
    });

    const deleteInputs = commandInputs(clientSend, "DeleteItemCommand");
    expect(deleteInputs).toHaveLength(2);
    expect(deleteInputs[0]).toMatchObject({
      TableName: "users",
      Key: marshall(
        { tenant_id: "tenant-1", user_id: "user-1" },
        { removeUndefinedValues: true },
      ),
      ConditionExpression: "attribute_exists(#k0) AND attribute_exists(#k1)",
      ReturnValues: "ALL_OLD",
      ExpressionAttributeNames: {
        "#k0": "tenant_id",
        "#k1": "user_id",
      },
    });
  });

  it("reports a conditional duplicate PutItem as a definite no-write failure", async () => {
    const { driver, clientSend } = createDriver();
    const conditionalFailure = Object.assign(
      new Error("The conditional request failed"),
      { name: "ConditionalCheckFailedException" },
    );
    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "PutItemCommand") {
        throw conditionalFailure;
      }
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "tenant_id", KeyType: "HASH" },
              { AttributeName: "user_id", KeyType: "RANGE" },
            ],
            AttributeDefinitions: [
              { AttributeName: "tenant_id", AttributeType: "S" },
              { AttributeName: "user_id", AttributeType: "S" },
            ],
          },
        };
      }
      return {};
    });

    await expect(
      driver.insertRow({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        values: { tenant_id: "tenant-1", user_id: "user-1" },
      }),
    ).rejects.toMatchObject({
      name: "MutationNotExecutedError",
      executionState: "not-executed",
      message:
        "Insert rejected because an item with the same primary key already exists. No item was written.",
    });

    expect(commandInputs(clientSend, "PutItemCommand")[0]).toMatchObject({
      ConditionExpression:
        "attribute_not_exists(#k0) AND attribute_not_exists(#k1)",
    });
  });

  it("reports a PutItem ValidationException or missing key as a definite no-write failure", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "PutItemCommand") {
        throw Object.assign(
          new Error("Hash primary key values must be under 2048 bytes"),
          { name: "ValidationException", $fault: "client" },
        );
      }
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "pk", KeyType: "HASH" },
              { AttributeName: "sk", KeyType: "RANGE" },
            ],
            AttributeDefinitions: [
              { AttributeName: "pk", AttributeType: "S" },
              { AttributeName: "sk", AttributeType: "N" },
            ],
          },
        };
      }
      return {};
    });
    const insert = (values: Record<string, unknown>) =>
      driver.insertRow({
        database: "us-east-1",
        schema: "us-east-1",
        table: "events",
        values,
      });

    await expect(insert({ pk: "x".repeat(2100), sk: 1 })).rejects.toMatchObject(
      {
        name: "MutationNotExecutedError",
        executionState: "not-executed",
        message:
          "Insert rejected by DynamoDB. No item was written: Hash primary key values must be under 2048 bytes",
      },
    );
    await expect(insert({ pk: "only-pk" })).rejects.toMatchObject({
      name: "MutationNotExecutedError",
      executionState: "not-executed",
      message:
        "Insert was not sent: key attribute 'sk' needs a value. No item was written.",
    });
    expect(commandInputs(clientSend, "PutItemCommand")).toHaveLength(1);
  });

  it("uses TransactWriteItems for multi-row table updates", async () => {
    const { driver, clientSend } = createDriver();

    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
            changes: { email: "one@example.com" },
            originalValues: { email: "old-one@example.com" },
          },
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-2" },
            changes: { email: "two@example.com" },
            originalValues: { email: "old-two@example.com" },
          },
        ],
      }),
    ).resolves.toEqual({ affectedRows: 2 });

    const transaction = commandInputs(clientSend, "TransactWriteItemsCommand");
    expect(transaction).toHaveLength(1);
    expect(transaction[0]?.TransactItems).toHaveLength(2);
    expect(transaction[0]).toEqual(
      expect.objectContaining({
        TransactItems: expect.arrayContaining([
          expect.objectContaining({
            Update: expect.objectContaining({
              ConditionExpression: expect.stringContaining("#o0 = :o0"),
            }),
          }),
        ]),
      }),
    );
  });

  it("reports an atomic DynamoDB conditional failure for every transaction row", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "tenant_id", KeyType: "HASH" },
              { AttributeName: "user_id", KeyType: "RANGE" },
            ],
            AttributeDefinitions: [
              { AttributeName: "tenant_id", AttributeType: "S" },
              { AttributeName: "user_id", AttributeType: "S" },
            ],
          },
        };
      }
      throw Object.assign(new Error("Conditional check failed"), {
        name: "TransactionCanceledException",
        CancellationReasons: [
          { Code: "ConditionalCheckFailed" },
          { Code: "None" },
        ],
      });
    });

    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
            changes: { email: "one@example.com" },
          },
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-2" },
            changes: { email: "two@example.com" },
          },
        ],
      }),
    ).resolves.toEqual({
      affectedRows: 0,
      updateRowOutcomes: [
        { rowIndex: 0, status: "not_applied", conflict: true },
        { rowIndex: 1, status: "not_applied" },
      ],
    });
    expect(commandInputs(clientSend, "TransactWriteItemsCommand")).toHaveLength(
      1,
    );
  });

  it("reports a rejected DynamoDB ValidationException as definitely not applied", async () => {
    const { driver, clientSend } = createDriver();
    const error = Object.assign(new Error("Invalid attribute value type"), {
      name: "ValidationException",
    });
    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "tenant_id", KeyType: "HASH" },
              { AttributeName: "user_id", KeyType: "RANGE" },
            ],
            AttributeDefinitions: [
              { AttributeName: "tenant_id", AttributeType: "S" },
              { AttributeName: "user_id", AttributeType: "S" },
            ],
          },
        };
      }
      throw error;
    });

    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
            changes: { email: null },
            originalValues: { email: "alice@example.com" },
          },
        ],
      }),
    ).rejects.toMatchObject({
      name: "DriverUpdateRowsError",
      message: error.message,
      cause: error,
      result: {
        affectedRows: 0,
        updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
      },
    });
    expect(commandInputs(clientSend, "UpdateItemCommand")[0]).toMatchObject({
      ExpressionAttributeValues: { ":u0": { NULL: true } },
    });
  });

  it.each([
    "MixedConditionalValidation",
  ])("preserves %s cancellation diagnostics without claiming any write committed", async (reason) => {
    const { driver, clientSend } = createDriver();
    const error = Object.assign(new Error(`Transaction cancelled: ${reason}`), {
      name: "TransactionCanceledException",
      ...(reason === "MissingReasons"
        ? {}
        : {
            CancellationReasons:
              reason === "MixedConditionalValidation"
                ? [
                    { Code: "ConditionalCheckFailed" },
                    { Code: "ValidationError" },
                  ]
                : [{ Code: reason }, { Code: "None" }],
          }),
    });
    const originalSend = clientSend.getMockImplementation();
    if (!originalSend)
      throw new Error("Expected DynamoDB fixture implementation");
    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "TransactWriteItemsCommand") throw error;
      return originalSend(command);
    });
    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
            changes: { email: "one@example.com" },
          },
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-2" },
            changes: { email: "two@example.com" },
          },
        ],
      }),
    ).rejects.toMatchObject({
      message: error.message,
      cause: error,
      result: {
        affectedRows: 0,
        updateRowOutcomes: [
          { rowIndex: 0, status: "not_applied" },
          { rowIndex: 1, status: "not_applied" },
        ],
      },
    });
  });

  it("does not invent partial successes for an uncertain DynamoDB transaction", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "tenant_id", KeyType: "HASH" },
              { AttributeName: "user_id", KeyType: "RANGE" },
            ],
            AttributeDefinitions: [
              { AttributeName: "tenant_id", AttributeType: "S" },
              { AttributeName: "user_id", AttributeType: "S" },
            ],
          },
        };
      }
      throw new Error("Connection lost");
    });

    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-1" },
            changes: { email: "one@example.com" },
          },
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-2" },
            changes: { email: "two@example.com" },
          },
        ],
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 0,
        updateRowOutcomes: [
          { rowIndex: 0, status: "unknown" },
          { rowIndex: 1, status: "unknown" },
        ],
      },
    });
  });

  it("aliases reserved key names in mutation conditions", async () => {
    const { driver, clientSend, queueResponses } = createDriver({
      columns: [
        {
          name: "namespace",
          type: "string",
          nativeType: "string",
          category: "text",
          nullable: false,
          isPrimaryKey: true,
          primaryKeyOrdinal: 1,
          primaryKeyRole: "partition",
          isForeignKey: false,
          filterable: true,
          filterOperators: ["eq", "neq", "like", "in"],
          valueSemantics: "plain",
        },
        {
          name: "key",
          type: "string",
          nativeType: "string",
          category: "text",
          nullable: false,
          isPrimaryKey: true,
          primaryKeyOrdinal: 2,
          primaryKeyRole: "sort",
          isForeignKey: false,
          filterable: true,
          filterOperators: ["eq", "neq", "like", "in"],
          valueSemantics: "plain",
        },
        {
          name: "value",
          type: "string",
          nativeType: "string",
          category: "text",
          nullable: true,
          isPrimaryKey: false,
          isForeignKey: false,
          filterable: true,
          filterOperators: [
            "eq",
            "neq",
            "like",
            "in",
            "is_null",
            "is_not_null",
          ],
          valueSemantics: "plain",
        },
      ],
      describeTable: {
        KeySchema: [
          { AttributeName: "namespace", KeyType: "HASH" },
          { AttributeName: "key", KeyType: "RANGE" },
        ],
        AttributeDefinitions: [
          { AttributeName: "namespace", AttributeType: "S" },
          { AttributeName: "key", AttributeType: "S" },
          { AttributeName: "value", AttributeType: "S" },
        ],
      },
    });

    queueResponses(
      {},
      {
        Attributes: marshall({
          namespace: "limits",
          key: "max_login_attempts",
        }),
      },
      {
        Attributes: marshall({
          namespace: "limits",
          key: "max_login_attempts",
        }),
      },
      {},
    );

    await expect(
      driver.insertRow({
        database: "us-east-1",
        schema: "us-east-1",
        table: "ConfigStore",
        values: {
          namespace: "limits",
          key: "max_login_attempts",
          value: "111",
        },
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "ConfigStore",
        updates: [
          {
            primaryKeys: {
              namespace: "limits",
              key: "max_login_attempts",
            },
            changes: { value: "111" },
          },
        ],
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    await expect(
      driver.deleteRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "ConfigStore",
        primaryKeyValuesList: [
          { namespace: "limits", key: "max_login_attempts" },
        ],
      }),
    ).resolves.toMatchObject({
      affectedRows: 1,
      rowOutcomes: [{ status: "deleted" }],
    });

    const putInputs = commandInputs(clientSend, "PutItemCommand");
    expect(putInputs[0]).toMatchObject({
      TableName: "ConfigStore",
      ConditionExpression:
        "attribute_not_exists(#k0) AND attribute_not_exists(#k1)",
      ExpressionAttributeNames: {
        "#k0": "namespace",
        "#k1": "key",
      },
    });

    const updateInputs = commandInputs(clientSend, "UpdateItemCommand");
    expect(updateInputs[0]).toMatchObject({
      TableName: "ConfigStore",
      ConditionExpression: "attribute_exists(#k0) AND attribute_exists(#k1)",
      ExpressionAttributeNames: {
        "#u0": "value",
        "#k0": "namespace",
        "#k1": "key",
      },
    });

    const deleteInputs = commandInputs(clientSend, "DeleteItemCommand");
    expect(deleteInputs[0]).toMatchObject({
      TableName: "ConfigStore",
      ConditionExpression: "attribute_exists(#k0) AND attribute_exists(#k1)",
      ExpressionAttributeNames: {
        "#k0": "namespace",
        "#k1": "key",
      },
    });
  });

  it("uses GetItem planning when the full primary key is provided", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses(
      {
        Item: marshall({
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "person@example.com",
        }),
      },
      {
        Item: marshall({
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "person@example.com",
        }),
      },
    );

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      filters: [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "user_id", operator: "eq", value: "user-1" },
      ],
      sort: null,
      skipCount: false,
    });

    const getItemInputs = commandInputs(clientSend, "GetItemCommand");
    expect(getItemInputs).toHaveLength(2);
    expect(getItemInputs[0]).toMatchObject({
      TableName: "users",
      Key: marshall(
        { tenant_id: "tenant-1", user_id: "user-1" },
        { removeUndefinedValues: true },
      ),
    });
    expect(page.totalCount).toBe(1);
    expect(page.rows).toEqual([
      expect.objectContaining({
        tenant_id: "tenant-1",
        user_id: "user-1",
      }),
    ]);
  });

  it("uses Query planning for partition-key filters and reuses cursor state across pages", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses(
      {
        Items: [
          marshall({
            tenant_id: "tenant-1",
            user_id: "user-1",
            email: "one@example.com",
          }),
        ],
        LastEvaluatedKey: marshall(
          { tenant_id: "tenant-1", user_id: "user-1" },
          { removeUndefinedValues: true },
        ),
      },
      { Count: 2 },
      {
        Items: [
          marshall({
            tenant_id: "tenant-1",
            user_id: "user-2",
            email: "two@example.com",
          }),
        ],
      },
    );

    const request = {
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      pageSize: 1,
      filters: [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "email", operator: "like", value: "example" },
      ] satisfies FilterExpression[],
      sort: { column: "user_id", direction: "asc" } as const,
      skipCount: false,
    };

    const page1 = await driver.readTablePage({ ...request, page: 1 });
    const page2 = await driver.readTablePage({ ...request, page: 2 });

    const queryInputs = commandInputs(clientSend, "QueryCommand");
    expect(queryInputs).toHaveLength(3);
    expect(queryInputs[0]).toMatchObject({
      TableName: "users",
      Limit: 1,
      ScanIndexForward: true,
      KeyConditionExpression: "#n0 = :v0",
      FilterExpression: "contains(#n1, :v1)",
      ExpressionAttributeNames: {
        "#n0": "tenant_id",
        "#n1": "email",
      },
    });
    expect(queryInputs[1]).toMatchObject({
      TableName: "users",
      Select: "COUNT",
    });
    expect(queryInputs[2]).toMatchObject({
      TableName: "users",
      Limit: 1,
      ExclusiveStartKey: marshall(
        { tenant_id: "tenant-1", user_id: "user-1" },
        { removeUndefinedValues: true },
      ),
    });
    expect(page1.totalCount).toBe(2);
    expect(page2.totalCount).toBe(2);
    expect(page1.rows[0]).toEqual(
      expect.objectContaining({ user_id: "user-1" }),
    );
    expect(page2.rows[0]).toEqual(
      expect.objectContaining({ user_id: "user-2" }),
    );
  });

  it("fills a logical page when DynamoDB filters out evaluated items", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    const skippedCursor = marshall(
      { tenant_id: "tenant-1", user_id: "skipped" },
      { removeUndefinedValues: true },
    );
    queueResponses(
      { Items: [], LastEvaluatedKey: skippedCursor },
      {
        Items: [
          marshall({
            tenant_id: "tenant-1",
            user_id: "matched",
            email: "matched@example.com",
          }),
        ],
      },
    );

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 1,
      filters: [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "email", operator: "like", value: "example.com" },
      ],
      sort: { column: "user_id", direction: "asc" },
      skipCount: true,
    });

    const queryInputs = commandInputs(clientSend, "QueryCommand");
    expect(queryInputs).toHaveLength(2);
    expect(queryInputs[1]).toMatchObject({
      Limit: 2,
      ExclusiveStartKey: skippedCursor,
    });
    expect(page.rows).toEqual([
      expect.objectContaining({ user_id: "matched" }),
    ]);
  });

  it("bounds cursor sessions and saved page starts", () => {
    const { driver } = createDriver();
    const state = driver as unknown as {
      cursorCache: Map<
        string,
        {
          pageStarts: Map<number, Record<string, unknown> | undefined>;
          terminalPage: number | null;
        }
      >;
      getCursorSession: (key: string) => {
        pageStarts: Map<number, Record<string, unknown> | undefined>;
        terminalPage: number | null;
      };
      setCursorPageStart: (
        session: {
          pageStarts: Map<number, Record<string, unknown> | undefined>;
          terminalPage: number | null;
        },
        page: number,
        cursor: Record<string, unknown>,
      ) => void;
    };

    for (let index = 0; index < 101; index += 1) {
      state.getCursorSession(`session-${index}`);
    }
    expect(state.cursorCache.size).toBe(100);
    expect(state.cursorCache.has("session-0")).toBe(false);

    const session = state.getCursorSession("session-100");
    for (let page = 2; page <= 102; page += 1) {
      state.setCursorPageStart(session, page, { id: { S: String(page) } });
    }
    expect(session.pageStarts.size).toBe(100);
    expect(session.pageStarts.has(1)).toBe(true);
    expect(session.pageStarts.has(2)).toBe(false);
    expect(session.pageStarts.has(102)).toBe(true);
  });

  it("avoids full materialization for client-side filters when skipCount is enabled", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    const driverState = driver as unknown as {
      materializeReadPlanRows: ReturnType<typeof vi.fn>;
    };
    driverState.materializeReadPlanRows = vi.fn(async () => {
      throw new Error("materialization should not be used");
    });

    queueResponses({
      Items: [
        marshall({
          tenant_id: "tenant-1",
          user_id: "user-1",
          email: "alice@example.com",
        }),
        marshall({
          tenant_id: "tenant-1",
          user_id: "user-2",
          email: "bob@sample.org",
        }),
      ],
      LastEvaluatedKey: marshall(
        { tenant_id: "tenant-1", user_id: "user-2" },
        { removeUndefinedValues: true },
      ),
    });

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 1,
      filters: [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "email", operator: "ilike", value: "example.com" },
      ],
      sort: { column: "user_id", direction: "asc" },
      skipCount: true,
    });

    expect(driverState.materializeReadPlanRows).not.toHaveBeenCalled();
    const queryInputs = commandInputs(clientSend, "QueryCommand");
    expect(queryInputs).toHaveLength(1);
    expect(queryInputs[0]).toMatchObject({
      TableName: "users",
      Limit: 200,
      ScanIndexForward: true,
      KeyConditionExpression: "#n0 = :v0",
      ExpressionAttributeNames: {
        "#n0": "tenant_id",
      },
    });
    expect(page.totalCount).toBe(0);
    expect(page.rows).toEqual([
      expect.objectContaining({
        tenant_id: "tenant-1",
        user_id: "user-1",
        email: "alice@example.com",
      }),
    ]);
  });
});

describe("DynamoDB secondary index read plan selection", () => {
  const baseRequest = {
    database: "us-east-1",
    schema: "us-east-1",
    table: "users",
    page: 1,
    pageSize: 25,
    sort: null,
    skipCount: true,
  };
  const emailFilter: FilterExpression = {
    column: "email",
    operator: "eq",
    value: "a@example.com",
  };

  function createIndexedDriver(
    options: {
      projection?: { ProjectionType: "ALL" | "KEYS_ONLY" | "INCLUDE" };
      indexSortKey?: string;
      indexStatus?: "CREATING" | "ACTIVE";
    } = {},
  ) {
    return createDriver({
      describeTable: {
        KeySchema: [
          { AttributeName: "tenant_id", KeyType: "HASH" },
          { AttributeName: "user_id", KeyType: "RANGE" },
        ],
        AttributeDefinitions: [
          { AttributeName: "tenant_id", AttributeType: "S" },
          { AttributeName: "user_id", AttributeType: "S" },
          { AttributeName: "email", AttributeType: "S" },
          { AttributeName: "age", AttributeType: "N" },
        ],
        GlobalSecondaryIndexes: [
          {
            IndexName: "email-index",
            KeySchema: [
              { AttributeName: "email", KeyType: "HASH" },
              ...(options.indexSortKey
                ? [
                    {
                      AttributeName: options.indexSortKey,
                      KeyType: "RANGE" as const,
                    },
                  ]
                : []),
            ],
            ...(options.projection ? { Projection: options.projection } : {}),
            ...(options.indexStatus
              ? { IndexStatus: options.indexStatus }
              : {}),
          },
        ],
      },
    });
  }

  async function expectEmailScan(
    options: Parameters<typeof createIndexedDriver>[0],
  ) {
    const { driver, clientSend, queueResponses } = createIndexedDriver(options);
    queueResponses({ Items: [] });

    await driver.readTablePage({ ...baseRequest, filters: [emailFilter] });

    expect(commandInputs(clientSend, "QueryCommand")).toHaveLength(0);
    const scanInputs = commandInputs(clientSend, "ScanCommand");
    expect(scanInputs).toHaveLength(1);
    expect(scanInputs[0].IndexName).toBeUndefined();
    expect(scanInputs[0]).toMatchObject({
      FilterExpression: "#n0 = :v0",
      ExpressionAttributeNames: { "#n0": "email" },
      ExpressionAttributeValues: { ":v0": { S: "a@example.com" } },
    });
  }

  it.each([
    "INCLUDE",
  ] as const)("scans the base table instead of querying a %s projected GSI", async (projectionType) => {
    await expectEmailScan({ projection: { ProjectionType: projectionType } });
  });

  it("scans the base table when the GSI is not active", async () => {
    await expectEmailScan({
      projection: { ProjectionType: "ALL" },
      indexStatus: "CREATING",
    });
  });

  it("queries a fully projected GSI when its sort key is constrained", async () => {
    const { driver, clientSend, queueResponses } = createIndexedDriver({
      projection: { ProjectionType: "ALL" },
      indexSortKey: "age",
    });
    queueResponses({ Items: [] });

    await driver.readTablePage({
      ...baseRequest,
      filters: [emailFilter, { column: "age", operator: "gte", value: "18" }],
    });

    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(0);
    const queryInputs = commandInputs(clientSend, "QueryCommand");
    expect(queryInputs).toHaveLength(1);
    expect(queryInputs[0]).toMatchObject({
      IndexName: "email-index",
      KeyConditionExpression: "#n0 = :v0 AND #n1 >= :v1",
    });
    expect(queryInputs[0].FilterExpression).toBeUndefined();
  });
});

describe("DynamoDB driver review regressions", () => {
  const pageRequest = {
    database: "us-east-1",
    schema: "us-east-1",
    table: "users",
    page: 1,
    pageSize: 25,
    sort: null,
    skipCount: true,
  };

  it.each([
    [
      [
        { column: "email", operator: "eq", value: "a@example.com" },
        { column: "user_id", operator: "neq", value: "user-1" },
      ],
    ],
  ] as Array<
    [FilterExpression[]]
  >)("scans instead of filtering a Query on its own key attributes (%j)", async (filters) => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Items: [] });

    await driver.readTablePage({ ...pageRequest, filters });

    expect(commandInputs(clientSend, "QueryCommand")).toHaveLength(0);
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(1);
  });

  it.each([
    [
      [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "user_id", operator: "eq", value: "" },
      ],
    ],
  ] as Array<
    [FilterExpression[]]
  >)("never sends an empty key value in a Query or GetItem (%j)", async (filters) => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Items: [] });

    await driver.readTablePage({ ...pageRequest, filters });

    expect(commandInputs(clientSend, "QueryCommand")).toHaveLength(0);
    expect(commandInputs(clientSend, "GetItemCommand")).toHaveLength(0);
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(1);
  });

  it("surfaces unprocessed batch keys and items and ignores ConditionCheck rows", async () => {
    const { driver, queueResponses } = createDriver();
    const unprocessedKey = marshall({ tenant_id: "t", user_id: "2" });
    queueResponses(
      {
        Responses: { users: [marshall({ tenant_id: "t", user_id: "1" })] },
        UnprocessedKeys: { users: { Keys: [unprocessedKey] } },
      },
      {
        UnprocessedItems: {
          users: [{ DeleteRequest: { Key: unprocessedKey } }],
        },
      },
      {},
    );

    const batchGet = await driver.query(
      JSON.stringify({
        RequestItems: {
          users: {
            Keys: [marshall({ tenant_id: "t", user_id: "1" }), unprocessedKey],
          },
        },
      }),
    );
    const batchWrite = await driver.query(
      JSON.stringify({
        RequestItems: {
          users: [
            {
              PutRequest: { Item: marshall({ tenant_id: "t", user_id: "3" }) },
            },
            { DeleteRequest: { Key: unprocessedKey } },
          ],
        },
      }),
    );
    const transactWrite = await driver.query(
      JSON.stringify({
        TransactItems: [
          {
            ConditionCheck: {
              TableName: "users",
              Key: unprocessedKey,
              ConditionExpression: "attribute_exists(tenant_id)",
            },
          },
          {
            Put: {
              TableName: "users",
              Item: marshall({ tenant_id: "t", user_id: "4" }),
            },
          },
        ],
      }),
    );

    expect(batchGet.rowCount).toBe(1);
    expect(batchGet.responseMetadata).toEqual([
      {
        warning: expect.stringContaining("did not process 1 key"),
        UnprocessedKeys: { users: { Keys: [unprocessedKey] } },
      },
    ]);
    expect(batchWrite.affectedRows).toBe(1);
    expect(batchWrite.responseMetadata).toEqual([
      {
        warning: expect.stringContaining("did not process 1 write request"),
        UnprocessedItems: {
          users: [{ DeleteRequest: { Key: unprocessedKey } }],
        },
      },
    ]);
    expect(transactWrite.affectedRows).toBe(1);
  });

  it("reports processed requests before a rejected batch as unknown: a batch reply never shows a change", async () => {
    const { driver, clientSend } = createDriver();
    const item = (id: string) => marshall({ tenant_id: "t", user_id: id });
    const put = (id: string) => ({ PutRequest: { Item: item(id) } });
    const del = (id: string) => ({ DeleteRequest: { Key: item(id) } });
    const batch = (...requests: unknown[]) =>
      JSON.stringify({ RequestItems: { users: requests } });
    const rejected = () =>
      new DynamoDBServiceException({
        name: "ValidationException",
        $fault: "client",
        $metadata: { httpStatusCode: 400, attempts: 1 },
        message: "Item size has exceeded the maximum allowed size",
      });

    clientSend
      .mockResolvedValueOnce({ UnprocessedItems: {} })
      .mockRejectedValueOnce(rejected());
    const putThenRejected = await driver.query(
      [batch(put("1")), batch(put("2"))].join("\n"),
    );
    expect(putThenRejected.writeReport).toMatchObject({
      status: "unknown",
      statements: [
        { statement: 1, status: "processed" },
        { statement: 2, status: "failed" },
      ],
    });
    expect(putThenRejected.writeReport?.summary).toMatch(
      /DynamoDB rejected request 2 of 2 without applying it/,
    );

    clientSend.mockResolvedValueOnce({
      UnprocessedItems: { users: [put("3")] },
    });
    const deletesOnly = await driver.query(batch(del("1"), put("3")));
    expect(deletesOnly.writeReport).toMatchObject({
      status: "unknown",
      statements: [{ statement: 1, status: "unknown" }],
    });

    clientSend
      .mockResolvedValueOnce({ UnprocessedItems: { users: [put("3")] } })
      .mockRejectedValueOnce(rejected());
    const deletesThenRejected = await driver.query(
      [batch(del("1"), put("3")), batch(put("4"))].join("\n"),
    );
    expect(deletesThenRejected.writeReport).toMatchObject({
      status: "unknown",
      statements: [
        { statement: 1, status: "unknown" },
        { statement: 2, status: "failed" },
      ],
    });

    clientSend.mockResolvedValueOnce({
      UnprocessedItems: { users: [del("2")] },
    });
    const putProcessed = await driver.query(batch(put("5"), del("2")));
    expect(putProcessed.writeReport).toMatchObject({
      status: "unknown",
      statements: [{ statement: 1, status: "unknown" }],
    });

    clientSend
      .mockResolvedValueOnce({ UnprocessedItems: { users: [put("6")] } })
      .mockRejectedValueOnce(rejected());
    const nothingProcessed = await driver.query(
      [batch(put("6")), batch(put("7"))].join("\n"),
    );
    expect(nothingProcessed.writeReport).toMatchObject({
      status: "failed",
      statements: [
        { statement: 1, status: "failed" },
        { statement: 2, status: "failed" },
      ],
    });
  });

  it("keeps a read script's earlier results when a later request fails", async () => {
    const { driver, clientSend } = createDriver();
    clientSend
      .mockResolvedValueOnce({
        Item: marshall({ tenant_id: "t", user_id: "1" }),
      })
      .mockRejectedValueOnce(
        new ResourceNotFoundException({
          message: "Cannot do operations on a non-existent table",
          $metadata: { httpStatusCode: 400, attempts: 1 },
        }),
      );
    const get = (table: string) =>
      JSON.stringify({
        TableName: table,
        Key: marshall({ tenant_id: "t", user_id: "1" }),
      });

    const result = await driver.query(
      [get("users"), get("missing"), get("users")].join("\n"),
    );

    expect(commandInputs(clientSend, "GetItemCommand")).toHaveLength(2);
    expect(result.rowCount).toBe(1);
    expect(result.failedStatement).toEqual({ number: 2, of: 3 });
    expect(result.serverReportedError).toBe(true);
    expect(result.error).toMatch(
      /^DynamoDB GetItem request 2 of 3 failed after 1 of 3 requests returned a response; the remaining requests were not sent\. Cannot do operations on a non-existent table$/,
    );
    expect(result.writeReport?.status).toBe("failed");
  });

  it("says how to proceed when a script mixes actions", async () => {
    const { driver, clientSend } = createDriver();
    const error = await driver
      .query(
        [
          JSON.stringify({
            TableName: "users",
            Key: marshall({ tenant_id: "t", user_id: "1" }),
          }),
          JSON.stringify({
            TableName: "users",
            Limit: 1,
            FilterExpression: "email = :e",
            ExpressionAttributeValues: { ":e": { S: "a" } },
          }),
        ].join("\n"),
      )
      .catch((caught: unknown) => caught);
    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).toMatch(
      /one action for all of its requests \(here GetItem and Scan\)\. Send the requests of each action as a script of their own/,
    );
    expect(clientSend).not.toHaveBeenCalled();
  });

  it.each([
    new ProvisionedThroughputExceededException({
      message: "ProvisionedThroughputExceededException",
      $metadata: { httpStatusCode: 400, attempts: 1 },
    }),
  ])("keeps a throttled write outcome unknown (%s)", async (error) => {
    const { driver, clientSend } = createDriver();
    clientSend.mockResolvedValueOnce({}).mockRejectedValueOnce(error);
    const put = (id: string) =>
      JSON.stringify({
        TableName: "users",
        Item: marshall({ tenant_id: "t", user_id: id }),
      });

    const result = await driver.query(
      [put("1"), put("2"), put("3")].join("\n"),
    );

    expect(commandInputs(clientSend, "PutItemCommand")).toHaveLength(2);
    expect(result.affectedRows).toBe(1);
    expect(result.affectedRowsUnknown).toBe(true);
    expect(result.error).toMatch(
      /PutItem request 2 of 3 failed after 1 of 3 requests succeeded\. Its outcome is unknown and the remaining requests were not sent\. ProvisionedThroughputExceededException/,
    );
    expect(result.serverReportedError).toBeUndefined();
  });

  it.each([
    true,
  ])("reports a rejected later write request as not applied (Stop pending: %s)", async (stopped) => {
    const { driver, clientSend } = createDriver();
    const controller = new AbortController();
    clientSend.mockResolvedValueOnce({}).mockImplementationOnce(async () => {
      if (stopped) controller.abort();
      throw new ConditionalCheckFailedException({
        message: "The conditional request failed",
        $metadata: { httpStatusCode: 400, attempts: 1 },
      });
    });
    const put = (id: string) =>
      JSON.stringify({
        TableName: "users",
        Item: marshall({ tenant_id: "t", user_id: id }),
      });

    const result = await driver.query(
      [put("1"), put("2")].join("\n"),
      undefined,
      { signal: controller.signal },
    );

    expect(result.affectedRows).toBe(1);
    expect(result.error).toMatch(
      /request 2 of 2 failed after 1 of 2 requests succeeded\. It was not applied\. The conditional request failed/,
    );
    expect(result.serverReportedError).toBe(true);
    expect(result.writeReport).toMatchObject({ status: "unknown" });
  });

  describe("a later rejected request after requests with known or unknown effects", () => {
    const rejected = () =>
      new ResourceNotFoundException({
        message: "Requested resource not found",
        $metadata: { httpStatusCode: 400, attempts: 1 },
      });
    const del = (id: string, returnValues?: string) =>
      JSON.stringify({
        TableName: "users",
        Key: marshall({ tenant_id: "t", user_id: id }),
        ...(returnValues ? { ReturnValues: returnValues } : {}),
      });

    it("reports failed when the earlier delete returned no old item", async () => {
      const { driver, clientSend } = createDriver();
      clientSend
        .mockResolvedValueOnce({ ConsumedCapacity: { CapacityUnits: 1 } })
        .mockRejectedValueOnce(rejected());

      const result = await driver.query(
        [del("absent", "ALL_OLD"), del("2", "ALL_OLD")].join("\n"),
        [],
        { nativeWriteIntent: true },
      );

      expect(result.affectedRows).toBe(0);
      expect(result.writeReport).toMatchObject({ status: "failed" });
      expect(result.writeReport?.counts).toBeUndefined();
    });

    it("reports partial when the earlier delete returned the old item", async () => {
      const { driver, clientSend } = createDriver();
      clientSend
        .mockResolvedValueOnce({
          Attributes: marshall({ tenant_id: "t", user_id: "1" }),
        })
        .mockRejectedValueOnce(rejected());

      const result = await driver.query(
        [del("1", "ALL_OLD"), del("2", "ALL_OLD")].join("\n"),
        [],
        { nativeWriteIntent: true },
      );

      expect(result.writeReport).toMatchObject({
        status: "partial",
        counts: { succeededRequests: 1, appliedRequests: 1 },
      });
    });

    it("leaves a transport error unknown when no earlier change is confirmed", async () => {
      const { driver, clientSend } = createDriver();
      clientSend
        .mockResolvedValueOnce({})
        .mockRejectedValueOnce(new Error("socket hang up"));

      const result = await driver.query(
        [del("absent", "ALL_OLD"), del("2", "ALL_OLD")].join("\n"),
        [],
        { nativeWriteIntent: true },
      );

      expect(result.writeReport).toBeUndefined();
      expect(result.affectedRowsUnknown).toBe(true);
    });

    const put = (
      item: Record<string, unknown>,
      returnValues?: string,
    ): string =>
      JSON.stringify({
        TableName: "users",
        Item: item,
        ...(returnValues ? { ReturnValues: returnValues } : {}),
      });
    const outcomeAfter = async (
      script: string[],
      firstReply: Record<string, unknown>,
    ) => {
      const { driver, clientSend } = createDriver();
      clientSend
        .mockResolvedValueOnce(firstReply)
        .mockRejectedValueOnce(rejected());
      return driver.query(script.join("\n"), [], { nativeWriteIntent: true });
    };

    it("decides a PutItem by the old item ALL_OLD returns", async () => {
      const item = {
        tenant_id: { S: "t" },
        user_id: { S: "1" },
        score: { N: "1.50" },
        tags: { SS: ["b", "a"] },
        blob: { B: Buffer.from([1, 2]).toString("base64") },
        nested: { M: { n: { N: "1e2" }, l: { L: [{ NULL: true }] } } },
      };
      const second = put(marshall({ tenant_id: "t", user_id: "2" }), "ALL_OLD");

      const identical = await outcomeAfter([put(item, "ALL_OLD"), second], {
        Attributes: {
          user_id: { S: "1" },
          tenant_id: { S: "t" },
          score: { N: "1.5" },
          tags: { SS: ["a", "b"] },
          blob: { B: new Uint8Array([1, 2]) },
          nested: { M: { l: { L: [{ NULL: true }] }, n: { N: "100" } } },
        },
      });
      expect(identical.writeReport).toMatchObject({ status: "failed" });
      expect(identical.writeReport?.summary).toMatch(
        /succeeded without changing an item/,
      );

      const replaced = await outcomeAfter([put(item, "ALL_OLD"), second], {
        Attributes: {
          tenant_id: { S: "t" },
          user_id: { S: "1" },
          score: { N: "2" },
        },
      });
      expect(replaced.writeReport).toMatchObject({ status: "partial" });
      const created = await outcomeAfter([put(item, "ALL_OLD"), second], {});
      expect(created.writeReport).toMatchObject({
        status: "partial",
        counts: { succeededRequests: 1, appliedRequests: 1 },
      });

      const plain = await outcomeAfter([put(item), put(item)], {});
      expect(plain.writeReport).toMatchObject({ status: "unknown" });
    });
  });

  it("marks a later server fault as unknown and a malformed script as not sent", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockResolvedValueOnce({}).mockRejectedValueOnce(
      new InternalServerError({
        message: "Internal server error",
        $metadata: { httpStatusCode: 500, attempts: 1 },
      }),
    );
    const put = (id: string) =>
      JSON.stringify({
        TableName: "users",
        Item: marshall({ tenant_id: "t", user_id: id }),
      });
    const result = await driver.query([put("1"), put("2")].join("\n"));
    expect(result.error).toMatch(/Its outcome is unknown/);
    expect(result.serverReportedError).toBeUndefined();

    clientSend.mockClear();
    const malformed = await driver
      .query('{"TableName":"users","Item":')
      .catch((caught: unknown) => caught);
    expect(malformed).toBeInstanceOf(Error);
    expect(isServerReportedQueryError(malformed)).toBe(true);
    expect(clientSend).not.toHaveBeenCalled();
  });

  it("returns applied requests when a write script is cancelled midway", async () => {
    const { driver, clientSend } = createDriver();
    const controller = new AbortController();
    clientSend.mockImplementationOnce(async () => {
      controller.abort();
      return {};
    });
    const put = (id: string) =>
      JSON.stringify({
        TableName: "users",
        Item: marshall({ tenant_id: "t", user_id: id }),
      });

    const result = await driver.query([put("1"), put("2")].join("\n"), [], {
      signal: controller.signal,
    });

    expect(commandInputs(clientSend, "PutItemCommand")).toHaveLength(1);
    expect(result.affectedRows).toBe(1);
    expect(result.error).toBe(
      "DynamoDB PutItem script was cancelled after 1 of 2 requests succeeded. The remaining requests were not sent.",
    );
  });

  it("invalidates cached columns when a write outcome is unknown", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    delete (driver as unknown as { describeColumns?: unknown }).describeColumns;
    queueResponses({ Items: [] }, { Items: [] });
    await driver.readTablePage({ ...pageRequest, filters: [] });
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(2);

    clientSend.mockRejectedValueOnce(new Error("socket hang up"));
    await expect(
      driver.query(
        JSON.stringify({
          TableName: "users",
          Item: marshall({ tenant_id: "t", user_id: "1" }),
        }),
      ),
    ).rejects.toThrow("socket hang up");

    queueResponses({ Items: [] }, { Items: [] });
    await driver.readTablePage({ ...pageRequest, filters: [] });
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(4);
  });

  it("still throws when the first write request fails", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockRejectedValueOnce(new Error("denied"));

    await expect(
      driver.query(
        JSON.stringify({
          TableName: "users",
          Item: marshall({ tenant_id: "t", user_id: "1" }),
        }),
      ),
    ).rejects.toThrow("denied");
  });

  it("guards updates of originally missing attributes against lost updates", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Attributes: marshall({ tenant_id: "t" }) });

    await driver.updateRows({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      updates: [
        {
          primaryKeys: { tenant_id: "t", user_id: "1" },
          changes: { email: "new@example.com", age: 3 },
          originalValues: { age: 2 },
          originalTypes: {
            email: { category: "other", nativeType: "missing" },
            age: { category: "float", nativeType: "number" },
          },
        },
      ],
    });

    const [input] = commandInputs(clientSend, "UpdateItemCommand");
    expect(input.ConditionExpression).toBe(
      "attribute_exists(#k0) AND attribute_exists(#k1) AND #o0 = :o0 AND attribute_not_exists(#o1)",
    );
    expect(input.ExpressionAttributeNames).toMatchObject({
      "#o0": "age",
      "#o1": "email",
    });
  });

  it("keeps an equality guard for an original NULL attribute", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Attributes: marshall({ tenant_id: "t" }) });

    await driver.updateRows({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      updates: [
        {
          primaryKeys: { tenant_id: "t", user_id: "1" },
          changes: { email: "new@example.com" },
          originalValues: { email: null },
          originalTypes: { email: { category: "other", nativeType: "null" } },
        },
      ],
    });

    const [input] = commandInputs(clientSend, "UpdateItemCommand");
    expect(input.ConditionExpression).toBe(
      "attribute_exists(#k0) AND attribute_exists(#k1) AND #o0 = :o0",
    );
    expect(input.ExpressionAttributeNames).toMatchObject({ "#o0": "email" });
    expect(input.ExpressionAttributeValues).toMatchObject({
      ":o0": { NULL: true },
    });
  });

  it.each([
    ["boolean", "maybe", /Boolean value for "field"/],
    ["binary", "0xZZ", /Binary value for "field"/],
  ])("rejects invalid %s cell input instead of storing a string", (nativeType, input, error) => {
    const { driver } = createDriver();
    const column: ColumnTypeMeta = {
      ...createMapColumn(),
      name: "field",
      type: nativeType,
      nativeType,
    };

    expect(() => driver.coerceInputValue(input, column)).toThrow(error);
  });

  it("caches described columns until the table read cache is cleared", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    delete (driver as unknown as { describeColumns?: unknown }).describeColumns;
    queueResponses({ Items: [] }, { Items: [] });

    await driver.readTablePage({ ...pageRequest, filters: [] });
    await driver.readTablePage({ ...pageRequest, filters: [] });
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(2);
    expect(commandInputs(clientSend, "DescribeTableCommand")).toHaveLength(3);

    driver.clearTableReadCache();
    queueResponses({ Items: [] }, { Items: [] });
    await driver.readTablePage({ ...pageRequest, filters: [] });
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(4);
    expect(commandInputs(clientSend, "DescribeTableCommand")).toHaveLength(5);
  });

  it("retries throttled reads but never retries writes", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    const throttled = () =>
      Object.assign(new Error("Rate exceeded"), {
        name: "ProvisionedThroughputExceededException",
      });
    clientSend.mockRejectedValueOnce(throttled());
    queueResponses({ Items: [marshall({ tenant_id: "t", user_id: "1" })] });

    const result = await driver.query(JSON.stringify({ TableName: "users" }));
    expect(result.rowCount).toBe(1);
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(2);

    clientSend.mockRejectedValueOnce(throttled());
    await expect(
      driver.query(
        JSON.stringify({
          TableName: "users",
          Item: marshall({ tenant_id: "t", user_id: "1" }),
        }),
      ),
    ).rejects.toThrow("Rate exceeded");
    expect(commandInputs(clientSend, "PutItemCommand")).toHaveLength(1);
  });

  it("says that nothing was written when a table write fails before it is sent", async () => {
    const { driver, clientSend } = createDriver();
    const target = {
      database: "us-east-1",
      schema: "us-east-1",
      table: "gone",
    };
    const key = { tenant_id: "t", user_id: "1" };
    const update = () =>
      driver.updateRows({
        ...target,
        updates: [{ primaryKeys: key, changes: { email: "a" } }],
      });
    const insert = () => driver.insertRow({ ...target, values: key });
    const failWith = (error: Error) =>
      clientSend.mockImplementation(async () => {
        throw error;
      });

    failWith(
      new ResourceNotFoundException({
        message: "Requested resource not found: Table: gone not found",
        $metadata: { httpStatusCode: 400, attempts: 1 },
      }),
    );
    for (const write of [update, insert]) {
      await expect(write()).rejects.toMatchObject({
        executionState: "not-executed",
        message: expect.stringMatching(/not sent.*Table: gone not found/),
      });
    }
    failWith(new Error("connect ECONNREFUSED"));
    await expect(update()).rejects.toMatchObject({
      executionState: "not-executed",
    });
    Object.assign(driver, { connected: false });
    for (const write of [update, insert]) {
      await expect(write()).rejects.toMatchObject({
        executionState: "not-executed",
        message: expect.stringMatching(/not connected/),
      });
    }
    expect(commandInputs(clientSend, "UpdateItemCommand")).toEqual([]);
    expect(commandInputs(clientSend, "PutItemCommand")).toEqual([]);
  });

  it("reports a table deleted elsewhere instead of an empty page and remembered columns", async () => {
    const { driver, clientSend } = createDriver();
    // The fixture replaces it; its cache is under test here.
    Reflect.deleteProperty(driver, "describeColumns");
    const page = {
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 2,
      pageSize: 100,
      filters: [],
      sort: null,
      skipCount: true,
    };
    clientSend.mockImplementation(async (command: object) =>
      command.constructor.name === "DescribeTableCommand"
        ? {
            Table: {
              KeySchema: [{ AttributeName: "id", KeyType: "HASH" }],
              AttributeDefinitions: [
                { AttributeName: "id", AttributeType: "S" },
              ],
            },
          }
        : { Items: [marshall({ id: "1" })] },
    );
    // Reads to the end, so the second page is known to be empty.
    expect((await driver.readTablePage(page)).rows).toEqual([]);
    await expect(
      driver.tableExists("us-east-1", "us-east-1", "users"),
    ).resolves.toBe(true);

    clientSend.mockImplementation(async () => {
      throw new ResourceNotFoundException({
        message: "Requested resource not found",
        $metadata: { httpStatusCode: 400, attempts: 1 },
      });
    });
    clientSend.mockClear();
    await expect(driver.readTablePage(page)).rejects.toThrow(/not found/);
    expect(clientSend).toHaveBeenCalledOnce();
    await expect(
      driver.tableExists("us-east-1", "us-east-1", "users"),
    ).resolves.toBe(false);
    await expect(
      driver.describeColumns("us-east-1", "us-east-1", "users"),
    ).rejects.toThrow(/not found/);
  });

  it("does not send an insert when the key schema is unavailable", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockRejectedValueOnce(
      Object.assign(new Error("not authorized"), {
        name: "AccessDeniedException",
      }),
    );

    await expect(
      driver.insertRow({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        values: { tenant_id: "t", user_id: "1" },
      }),
    ).rejects.toMatchObject({
      name: "MutationNotExecutedError",
      message:
        "DynamoDB key schema is unavailable (DescribeTable denied); insert was not sent.",
    });
    expect(commandInputs(clientSend, "PutItemCommand")).toHaveLength(0);
  });

  it.each([
    ["AccessDeniedException", "client", 400, false],
    ["ExpiredTokenException", "client", 400, false],
    ["InternalServerError", "server", 500, true],
    ["TransactionInProgressException", "client", 400, true],
  ] as const)("reports table edits refused with %s as not written, unless they may have been", async (name, $fault, httpStatusCode, unknown) => {
    const { driver, clientSend } = createDriver();
    const answer = clientSend.getMockImplementation();
    clientSend.mockImplementation(async (command) => {
      if (!/^(?:Put|Update|Delete|Transact)/.test(command.constructor.name))
        return answer?.(command) ?? {};
      throw new DynamoDBServiceException({
        name,
        $fault,
        message: "refused",
        $metadata: { httpStatusCode, attempts: 1 },
      });
    });
    const target = { database: "", schema: "", table: "users" };
    const key = { tenant_id: "t", user_id: "1" };
    const other = { tenant_id: "t", user_id: "2" };
    const failure = (operation: Promise<unknown>) =>
      operation.then(
        () => undefined,
        (error: unknown) => error,
      );
    const insert = await failure(driver.insertRow({ ...target, values: key }));
    expect(isMutationNotExecutedError(insert)).toBe(!unknown);
    const status = unknown ? "unknown" : "not_applied";
    for (const keys of [[key], [key, other]])
      expect(
        await failure(
          driver.updateRows({
            ...target,
            updates: keys.map((primaryKeys) => ({
              primaryKeys,
              changes: { email: "a" },
            })),
          }),
        ),
      ).toMatchObject({
        result: { updateRowOutcomes: keys.map(() => ({ status })) },
      });
    expect(
      await failure(
        driver.deleteRows({ ...target, primaryKeyValuesList: [key] }),
      ),
    ).toMatchObject({
      deleteResult: {
        rowOutcomes: [{ status: unknown ? "unknown" : "failed" }],
      },
    });
  });

  it.each([
    ["like", "3", ["string", "number"]],
    ["like", "N(3)", ["number"]],
    ["like", "1".repeat(39), []],
  ] as const)("finds a plain number in a list as text and as a number (%s %s)", async (operator, value, expected) => {
    const listColumn = {
      ...createColumns()[2],
      nativeType: "list",
      category: "array" as const,
    };
    const { driver, queueResponses } = createDriver({
      columns: [...createColumns().slice(0, 2), listColumn],
    });
    queueResponses({
      Items: [
        { user_id: "string", email: ["3"] },
        { user_id: "number", email: [3] },
        { user_id: "other", email: ["33", 33, "a3"] },
      ].map((item) => marshall({ tenant_id: "t", ...item })),
    });
    const page = await driver.readTablePage({
      database: "",
      schema: "",
      table: "users",
      page: 1,
      pageSize: 25,
      sort: null,
      skipCount: false,
      filters: [{ column: "email", operator, value }],
    });
    expect(page.rows.map((row) => row.user_id)).toEqual(expected);
    expect(page.totalCount).toBe(expected.length);
  });

  it("asks DynamoDB for a plain number too when the column was not sampled as a list", async () => {
    const sent = async (value: string, nativeType: string) => {
      const { driver, clientSend } = createDriver({
        columns: [
          ...createColumns().slice(0, 2),
          { ...createColumns()[2], nativeType },
        ],
      });
      await driver.readTablePage({
        database: "",
        schema: "",
        table: "users",
        page: 1,
        pageSize: 25,
        sort: null,
        skipCount: true,
        filters: [{ column: "email", operator: "like", value }],
      });
      return commandInputs(clientSend, "ScanCommand")[0];
    };
    expect(await sent("3", "other")).toMatchObject({
      FilterExpression: "(contains(#n0, :v0) OR contains(#n0, :v1))",
      ExpressionAttributeValues: { ":v0": { S: "3" }, ":v1": { N: "3" } },
    });
    for (const [value, nativeType] of [
      ["3", "string"],
      ["abc", "other"],
      ["1".repeat(39), "other"],
    ])
      expect((await sent(value, nativeType)).FilterExpression).toBe(
        "contains(#n0, :v0)",
      );
  });
});
