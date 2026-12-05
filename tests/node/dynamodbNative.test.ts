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
import { isServerReportedQueryError } from "../../src/extension/dbDrivers/queryErrorOutcome";
import type {
  ColumnTypeMeta,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";
import { prepareApplyChangesPlan } from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { parseDynamoDbNativeQueryInputs } from "../../src/shared/dynamodbNative";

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

  it.each([
    "native",
    "streaming",
    "materialized",
  ] as const)("gets each adjacent escaped S key from the actual request (%s)", async (mode) => {
    const { driver, clientSend } = createMarkerDriver();
    for (const [raw, display] of [
      [literal, escapedLiteral],
      [nextLiteral, escapedNextLiteral],
    ]) {
      const page = await driver.readTablePage({
        ...request,
        sort:
          mode === "materialized"
            ? { column: "email", direction: "asc" }
            : null,
        filters: [
          { column: "tenant_id", operator: "eq", value: "tenant" },
          { column: "user_id", operator: "eq", value: display },
          ...(mode === "streaming"
            ? [
                {
                  column: "email",
                  operator: "ilike",
                  value: display,
                } satisfies FilterExpression,
              ]
            : []),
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
    [escapedNextLiteral, [escapedNextLiteral]],
    [literal, [escapedLiteral, escapedNextLiteral]],
    ["empty binary", [escapedLiteral, escapedNextLiteral]],
    ["0x", [escapedLiteral, escapedNextLiteral, "partial"]],
    ["\\0x", [escapedNextLiteral, "partial"]],
    ["\\\\0x", []],
    ["path\\\\", ["slashes"]],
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
        const expectedNeedle =
          needle === escapedLiteral
            ? literal
            : needle === escapedNextLiteral
              ? nextLiteral
              : needle;
        expect(input.ExpressionAttributeValues).toEqual({
          ":v0": { S: expectedNeedle },
        });
        expect(
          driver.buildFilterCondition(createColumns()[2], "like", needle, 1)
            ?.params,
        ).toEqual([expectedNeedle]);
      }
    }
    expect(results).toEqual(
      Array.from({ length: 4 }, () => [...expectedKeys].sort()),
    );
  });

  it.each([
    { operator: "eq", value: escapedLiteral, expected: [escapedLiteral] },
    {
      operator: "eq",
      value: escapedNextLiteral,
      expected: [escapedNextLiteral],
    },
    { operator: "eq", value: literal, expected: [escapedLiteral] },
    {
      operator: "neq",
      value: escapedLiteral,
      expected: [escapedNextLiteral, "binary", "partial", "slashes"],
    },
    {
      operator: "in",
      value: `${escapedLiteral},${escapedNextLiteral}`,
      expected: [escapedLiteral, escapedNextLiteral],
    },
    {
      operator: "between",
      value: [escapedNextLiteral, escapedNextLiteral],
      expected: [escapedNextLiteral],
    },
    {
      operator: "gte",
      value: escapedNextLiteral,
      expected: [escapedNextLiteral, "partial", "slashes"],
    },
  ] satisfies Array<{
    operator: FilterExpression["operator"];
    value: string | [string, string];
    expected: string[];
  }>)("uses logical inputs in client $operator without S/B collisions", async ({
    operator,
    value,
    expected,
  }) => {
    for (const skipCount of [false, true]) {
      const { driver } = createMarkerDriver();
      const page = await driver.readTablePage({
        ...request,
        skipCount,
        filters: [
          { column: "email", operator, value } as FilterExpression,
          { column: "user_id", operator: "ilike", value: "" },
        ],
      });
      expect(page.rows.map((row) => row.user_id).sort()).toEqual(
        [...expected].sort(),
      );
    }
  });

  it("decodes native range/list parameters, with binary decoding only in native binary context", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Items: [] }, { Items: [] });
    await driver.readTablePage({
      ...request,
      filters: [
        { column: "tenant_id", operator: "eq", value: "tenant" },
        {
          column: "user_id",
          operator: "between",
          value: [escapedLiteral, escapedNextLiteral],
        },
        {
          column: "email",
          operator: "in",
          value: `${escapedLiteral},${escapedNextLiteral}`,
        },
      ],
    });
    expect(
      commandInputs(clientSend, "QueryCommand")[0].ExpressionAttributeValues,
    ).toEqual({
      ":v0": { S: "tenant" },
      ":v1": { S: literal },
      ":v2": { S: nextLiteral },
      ":v3": { S: literal },
      ":v4": { S: nextLiteral },
    });
    const textColumn = createColumns()[2];
    const binaryColumn = {
      ...textColumn,
      nativeType: "binary",
      category: "binary" as const,
    };
    for (const column of [textColumn, binaryColumn]) {
      expect(
        driver.buildFilterCondition(column, "eq", escapedLiteral, 1)?.params,
      ).toEqual([literal]);
      expect(
        driver.buildFilterCondition(
          column,
          "between",
          [escapedLiteral, escapedNextLiteral],
          1,
        )?.params,
      ).toEqual([literal, nextLiteral]);
      expect(
        driver.buildFilterCondition(
          column,
          "in",
          `${escapedLiteral},${escapedNextLiteral}`,
          1,
        )?.params,
      ).toEqual([literal, nextLiteral]);
    }
    expect(
      driver.buildFilterCondition(textColumn, "eq", literal, 1)?.params,
    ).toEqual([literal]);
    expect(
      driver.buildFilterCondition(binaryColumn, "eq", literal, 1)?.params,
    ).toEqual([Buffer.alloc(0)]);
    const state = driver as unknown as {
      coerceFilterParameter: (
        column: ColumnTypeMeta | undefined,
        value: string,
      ) => unknown;
    };
    expect(state.coerceFilterParameter(undefined, literal)).toBe(literal);
    expect(state.coerceFilterParameter(undefined, escapedLiteral)).toBe(
      literal,
    );
  });

  it.each([
    {
      operator: "between",
      value: [escapedLiteral, escapedNextLiteral],
      expected: [escapedLiteral, escapedNextLiteral],
    },
    {
      operator: "gt",
      value: escapedLiteral,
      expected: [escapedNextLiteral, "partial", "slashes"],
    },
    {
      operator: "gte",
      value: escapedNextLiteral,
      expected: [escapedNextLiteral, "partial", "slashes"],
    },
    { operator: "lt", value: escapedNextLiteral, expected: [escapedLiteral] },
    { operator: "lte", value: escapedLiteral, expected: [escapedLiteral] },
    {
      operator: "between",
      value: ["\ue000", "😀"],
      expected: ["bmp", "astral"],
    },
  ] satisfies Array<{
    operator: FilterExpression["operator"];
    value: string | [string, string];
    expected: string[];
  }>)("matches native UTF-8 string $operator results, not locale order", async ({
    operator,
    value,
    expected,
  }) => {
    for (const mode of [
      "native",
      "materialized",
      "streaming-client",
      "materialized-client",
    ] as const) {
      const { driver } = createMarkerDriver(
        value[0] === "\ue000"
          ? [
              { tenant_id: "tenant", user_id: "bmp", email: "\ue000" },
              { tenant_id: "tenant", user_id: "astral", email: "😀" },
            ]
          : [],
      );
      if (mode.endsWith("client")) {
        vi.spyOn(driver, "describeColumns").mockResolvedValue(
          createColumns().map((column) =>
            column.name === "email"
              ? { ...column, nativeType: "binary", category: "binary" }
              : column,
          ),
        );
      }
      const page = await driver.readTablePage({
        ...request,
        skipCount: mode !== "materialized-client",
        sort:
          mode === "materialized"
            ? { column: "email", direction: "asc" }
            : null,
        filters: [{ column: "email", operator, value } as FilterExpression],
      });
      expect(page.rows.map((row) => row.user_id).sort()).toEqual(
        [...expected].sort(),
      );
    }
  });

  it.each([
    [
      escapedLiteral,
      [
        escapedLiteral,
        escapedNextLiteral,
        "ss-marker",
        "list-marker",
        "list-mixed",
      ],
    ],
    [escapedNextLiteral, [escapedNextLiteral, "ss-next", "list-next"]],
    ["member", ["ss-member", "list-member", "string-member"]],
    ["0x", [escapedLiteral, escapedNextLiteral, "partial"]],
  ] as const)("retains native SS/L string-member Contains matches with S sampling for %s", async (needle, expected) => {
    for (const mode of [
      "native",
      "materialized-like",
      "streaming-ilike",
      "materialized-ilike",
    ] as const) {
      const { driver } = createMarkerDriver([
        {
          tenant_id: "tenant",
          user_id: "ss-marker",
          email: new Set([literal]),
        },
        {
          tenant_id: "tenant",
          user_id: "ss-next",
          email: new Set([nextLiteral]),
        },
        { tenant_id: "tenant", user_id: "list-marker", email: [literal] },
        { tenant_id: "tenant", user_id: "list-next", email: [nextLiteral] },
        {
          tenant_id: "tenant",
          user_id: "list-mixed",
          email: [Buffer.alloc(0), literal],
        },
        {
          tenant_id: "tenant",
          user_id: "list-binary",
          email: [Buffer.from(literal)],
        },
        {
          tenant_id: "tenant",
          user_id: "ss-member",
          email: new Set(["member"]),
        },
        { tenant_id: "tenant", user_id: "list-member", email: ["member", 1] },
        {
          tenant_id: "tenant",
          user_id: "string-member",
          email: "prefix member suffix",
        },
        {
          tenant_id: "tenant",
          user_id: "list-substring",
          email: ["prefix member suffix"],
        },
        { tenant_id: "tenant", user_id: "number-set", email: new Set([1]) },
      ]);
      const page = await driver.readTablePage({
        ...request,
        skipCount: mode !== "materialized-ilike",
        sort:
          mode === "materialized-like"
            ? { column: "user_id", direction: "asc" }
            : null,
        filters: [
          {
            column: "email",
            operator: mode.endsWith("ilike") ? "ilike" : "like",
            value: needle,
          },
        ],
      });
      expect(page.rows.map((row) => row.user_id).sort()).toEqual(
        [...expected].sort(),
      );
    }
  });

  it.each([
    "string",
    "string set",
    "list",
  ] as const)("uses raw SS/L Contains membership independently of %s sampled metadata", async (nativeType) => {
    for (const [needle, expected] of [
      [
        literal,
        [
          escapedLiteral,
          escapedNextLiteral,
          "ss-marker",
          "list-marker",
          "list-mixed",
        ],
      ],
      [
        escapedLiteral,
        [
          escapedLiteral,
          escapedNextLiteral,
          "ss-marker",
          "list-marker",
          "list-mixed",
        ],
      ],
      [escapedNextLiteral, [escapedNextLiteral, "ss-next", "list-next"]],
      ["0x", [escapedLiteral, escapedNextLiteral, "partial"]],
      ["empty binary", [escapedLiteral, escapedNextLiteral]],
    ] as const) {
      for (const operator of ["like", "ilike"] as const) {
        for (const materialized of [false, true]) {
          const { driver, clientSend } = createMarkerDriver([
            {
              tenant_id: "tenant",
              user_id: "ss-marker",
              email: new Set([literal]),
            },
            {
              tenant_id: "tenant",
              user_id: "ss-next",
              email: new Set([nextLiteral]),
            },
            { tenant_id: "tenant", user_id: "list-marker", email: [literal] },
            { tenant_id: "tenant", user_id: "list-next", email: [nextLiteral] },
            {
              tenant_id: "tenant",
              user_id: "list-mixed",
              email: [Buffer.alloc(0), literal, 1],
            },
            {
              tenant_id: "tenant",
              user_id: "list-binary",
              email: [Buffer.alloc(0), Buffer.from(literal)],
            },
            {
              tenant_id: "tenant",
              user_id: "binary-set",
              email: new Set([Buffer.from(literal)]),
            },
            { tenant_id: "tenant", user_id: "number-set", email: new Set([1]) },
          ]);
          vi.spyOn(driver, "describeColumns").mockResolvedValue(
            createColumns().map((column) =>
              column.name === "email"
                ? {
                    ...column,
                    type: nativeType,
                    nativeType,
                    category: nativeType === "string" ? "text" : "array",
                  }
                : column,
            ),
          );
          const page = await driver.readTablePage({
            ...request,
            skipCount: !materialized,
            sort: materialized ? { column: "user_id", direction: "asc" } : null,
            filters: [{ column: "email", operator, value: needle }],
          });
          expect(page.rows.map((row) => row.user_id).sort()).toEqual(
            [...expected].sort(),
          );
          if (nativeType !== "string") {
            expect(
              commandInputs(clientSend, "ScanCommand")[0].FilterExpression,
            ).toBeUndefined();
          }
        }
      }
    }
  });

  it.each([
    false,
    true,
  ])("keeps empty B separate from escaped S with binary metadata (skipCount=%s)", async (skipCount) => {
    const binaryColumn = {
      ...createColumns()[2],
      nativeType: "binary",
      category: "binary" as const,
    };
    for (const [input, expected] of [
      [literal, "binary"],
      ["0x", "binary"],
      [escapedLiteral, escapedLiteral],
      [escapedNextLiteral, escapedNextLiteral],
    ]) {
      const { driver, queueResponses } = createDriver({
        columns: [...createColumns().slice(0, 2), binaryColumn],
      });
      queueResponses({
        Items: [
          marshall({ user_id: literal, email: literal }),
          marshall({ user_id: nextLiteral, email: nextLiteral }),
          marshall({ user_id: "binary", email: Buffer.alloc(0) }),
        ],
      });
      const page = await driver.readTablePage({
        ...request,
        skipCount,
        filters: [{ column: "email", operator: "eq", value: input }],
      });
      expect(page.rows.map((row) => row.user_id)).toEqual([expected]);
    }
    const { driver, queueResponses } = createDriver({
      columns: [...createColumns().slice(0, 2), binaryColumn],
    });
    queueResponses({
      Items: [
        marshall({ user_id: literal, email: literal }),
        marshall({ user_id: nextLiteral, email: nextLiteral }),
        marshall({ user_id: "binary", email: Buffer.alloc(0) }),
      ],
    });
    const page = await driver.readTablePage({
      ...request,
      skipCount,
      filters: [
        {
          column: "email",
          operator: "in",
          value: `${literal},${escapedLiteral}`,
        },
      ],
    });
    expect(page.rows.map((row) => row.user_id).sort()).toEqual(
      ["binary", escapedLiteral].sort(),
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
    ];
    const { driver, queueResponses } = createDriver({
      columns: [...createColumns().slice(0, 2), binaryColumn],
    });
    queueResponses(
      ...Array.from({ length: 4 }, () => ({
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
    expect(
      (await read("neq", "0x")).rows.map((row) => row.user_id).sort(),
    ).toEqual(["data", "zero"]);
    expect(
      (await read("in", "0x,0x00")).rows.map((row) => row.user_id).sort(),
    ).toEqual(["empty", "zero"]);
  });

  it.each([
    "string",
    "string set",
    "list",
    "binary",
    "map",
  ] as const)("uses only actual S substrings and SS/L string members with %s metadata", async (nativeType) => {
    const items = [
      { tenant_id: "tenant", user_id: "s-hex", email: "0xdead" },
      {
        tenant_id: "tenant",
        user_id: "b-hex",
        email: Buffer.from("dead", "hex"),
      },
      {
        tenant_id: "tenant",
        user_id: "map",
        email: { payload: "0xdead", text: "needle", count: 123, flag: true },
      },
      { tenant_id: "tenant", user_id: "number", email: 123 },
      { tenant_id: "tenant", user_id: "boolean", email: true },
      { tenant_id: "tenant", user_id: "null", email: null },
      { tenant_id: "tenant", user_id: "s-number", email: "123" },
      { tenant_id: "tenant", user_id: "s-boolean", email: "true" },
      { tenant_id: "tenant", user_id: "s-null", email: "null" },
      { tenant_id: "tenant", user_id: "s-needle", email: "has needle" },
      {
        tenant_id: "tenant",
        user_id: "ss-needle",
        email: new Set(["0x", "0xdead", "needle", "1", "true", "null"]),
      },
      {
        tenant_id: "tenant",
        user_id: "l-needle",
        email: ["0x", "0xdead", "needle", "1", "true", "null"],
      },
      {
        tenant_id: "tenant",
        user_id: "l-mixed",
        email: [Buffer.from("dead", "hex"), 123, true, null, "0x", "needle"],
      },
      {
        tenant_id: "tenant",
        user_id: "binary-set",
        email: new Set([Buffer.from("dead", "hex")]),
      },
      { tenant_id: "tenant", user_id: "number-set", email: new Set([123]) },
      {
        tenant_id: "tenant",
        user_id: "l-non-strings",
        email: [
          Buffer.from("dead", "hex"),
          123,
          true,
          null,
          { text: "needle" },
        ],
      },
    ];
    for (const [needle, expected] of [
      [
        "0x",
        [
          escapedLiteral,
          escapedNextLiteral,
          "partial",
          "s-hex",
          "ss-needle",
          "l-needle",
          "l-mixed",
        ],
      ],
      ["0xdead", ["s-hex", "ss-needle", "l-needle"]],
      ["dead", ["s-hex"]],
      ["needle", ["s-needle", "ss-needle", "l-needle", "l-mixed"]],
      ["1", ["s-number", "ss-needle", "l-needle"]],
      ["null", ["s-null", "ss-needle", "l-needle"]],
    ] as const) {
      const native = createMarkerDriver(items);
      const nativePage = await native.driver.readTablePage({
        ...request,
        filters: [{ column: "email", operator: "like", value: needle }],
      });
      expect(commandInputs(native.clientSend, "ScanCommand")[0]).toMatchObject({
        FilterExpression: "contains(#n0, :v0)",
        ExpressionAttributeNames: { "#n0": "email" },
        ExpressionAttributeValues: { ":v0": { S: needle } },
      });
      const expectedKeys = [...expected].sort();
      expect(nativePage.rows.map((row) => row.user_id).sort()).toEqual(
        expectedKeys,
      );
      for (const operator of ["like", "ilike"] as const) {
        for (const materialized of [false, true]) {
          const { driver } = createMarkerDriver(items);
          vi.spyOn(driver, "describeColumns").mockResolvedValue(
            createColumns().map((column) =>
              column.name === "email"
                ? {
                    ...column,
                    type: nativeType,
                    nativeType,
                    category:
                      nativeType === "string"
                        ? "text"
                        : nativeType === "binary"
                          ? "binary"
                          : nativeType === "map"
                            ? "json"
                            : "array",
                  }
                : column,
            ),
          );
          const page = await driver.readTablePage({
            ...request,
            skipCount: !materialized,
            filters: [
              { column: "email", operator, value: needle },
              { column: "user_id", operator: "ilike", value: "" },
            ],
          });
          expect(page.rows.map((row) => row.user_id).sort()).toEqual(
            expectedKeys,
          );
        }
      }
    }
  });

  it.each([
    "like",
    "ilike",
  ] as const)("matches DynamoDB List Boolean members type-safely for %s in streaming and materialized reads", async (operator) => {
    const items = [
      {
        tenant_id: "tenant",
        user_id: "list-mixed",
        email: ["true", true, false, 3],
      },
      {
        tenant_id: "tenant",
        user_id: "list-string",
        email: ["true"],
      },
      {
        tenant_id: "tenant",
        user_id: "set-string",
        email: new Set(["true"]),
      },
      {
        tenant_id: "tenant",
        user_id: "list-false",
        email: [false],
      },
    ];
    const cases = [
      ["true", ["list-mixed", "list-string", "set-string"]],
      ["BOOL(true)", ["list-mixed"]],
      ["false", []],
      ["BOOL(false)", ["list-false", "list-mixed"]],
      ["N(3)", ["list-mixed"]],
      ['"true"', ["list-mixed", "list-string", "set-string"]],
    ] as const;

    for (const [needle, expected] of cases) {
      for (const skipCount of [true, false]) {
        const { driver, clientSend } = createMarkerDriver(items);
        vi.spyOn(driver, "describeColumns").mockResolvedValue(
          createColumns().map((column) =>
            column.name === "email"
              ? {
                  ...column,
                  type: "list",
                  nativeType: "list",
                  category: "array",
                }
              : column,
          ),
        );
        const page = await driver.readTablePage({
          ...request,
          skipCount,
          filters: [{ column: "email", operator, value: needle }],
        });

        const expectedForOperator =
          operator === "ilike" && needle === "N(3)" ? [] : expected;
        expect(
          page.rows.map((row) => row.user_id).sort(),
          `operator=${operator}, needle=${needle}, skipCount=${skipCount}`,
        ).toEqual([...expectedForOperator].sort());
        expect(
          commandInputs(clientSend, "ScanCommand")[0].FilterExpression,
        ).toBeUndefined();
      }
    }
  });

  it("uses known raw S when categories are absent, never an untyped display string", () => {
    const { driver } = createMarkerDriver();
    const state = driver as unknown as {
      formatDynamoRowForDisplay: (
        row: Record<string, unknown>,
      ) => Record<string, unknown>;
      tableRowCategories: WeakMap<
        Record<string, unknown>,
        Map<string, unknown>
      >;
      applyDynamoFilters: (
        rows: Record<string, unknown>[],
        filters: FilterExpression[],
        columns: ColumnTypeMeta[],
      ) => Record<string, unknown>[];
    };
    const rows = [
      "0xdead",
      Buffer.from("dead", "hex"),
      { text: "0xdead" },
      123,
      true,
      null,
      literal,
      new Set([literal]),
      [Buffer.alloc(0), literal],
    ].map((email) => state.formatDynamoRowForDisplay({ email }));
    for (const row of rows) state.tableRowCategories.delete(row);
    expect(
      state.applyDynamoFilters(
        rows,
        [{ column: "email", operator: "like", value: "0x" }],
        createColumns(),
      ),
    ).toEqual([rows[0], rows[6]]);
    expect(
      state.applyDynamoFilters(
        rows,
        [{ column: "email", operator: "like", value: escapedLiteral }],
        createColumns(),
      ),
    ).toEqual(rows.slice(6));
    expect(
      state.applyDynamoFilters(
        [{ email: "0xdead" }],
        [{ column: "email", operator: "like", value: "0x" }],
        createColumns(),
      ),
    ).toEqual([]);
  });

  it.each([
    false,
    true,
  ])("never searches the empty B display token as a Contains haystack (skipCount=%s)", async (skipCount) => {
    const binaryColumn = {
      ...createColumns()[2],
      nativeType: "binary",
      category: "binary" as const,
    };
    for (const needle of ["0x", "empty binary", literal, escapedLiteral]) {
      const { driver, queueResponses } = createDriver({
        columns: [...createColumns().slice(0, 2), binaryColumn],
      });
      queueResponses({
        Items: [
          marshall({ user_id: "string", email: literal }),
          marshall({ user_id: "binary", email: Buffer.alloc(0) }),
        ],
      });
      const page = await driver.readTablePage({
        ...request,
        skipCount,
        filters: [{ column: "email", operator: "like", value: needle }],
      });
      expect(page.rows.map((row) => row.user_id)).toEqual(["string"]);
    }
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

  it("preserves prototype-like keys and user objects resembling raw numeric tokens", () => {
    const { driver } = createDriver();
    const text =
      '{"__proto__":{"n":9007199254740993},"nested":{"__rapidbRawNumber":true,"raw":"123","keep":"data"}}';
    const value = driver.coerceInputValue(text, createMapColumn());
    expect(Object.hasOwn(value as object, "__proto__")).toBe(true);
    expect(driver.formatOutputValue(value, createMapColumn())).toBe(text);
  });

  it("round-trips nested sets even when another row supplied string metadata", () => {
    const { driver } = createDriver();
    const column = {
      ...createMapColumn(),
      nativeType: "string",
      category: "text" as const,
    };
    const displayed = driver.formatOutputValue(
      { nested: new Set(["a"]) },
      column,
    );
    expect(displayed).toMatch(/^DynamoDB native value/);
    expect(driver.coerceInputValue(displayed, column)).toEqual({
      nested: new Set(["a"]),
    });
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

  it.each(
    ["map", "list", "binary", "string set", "number", "string"].flatMap(
      (sampleType) =>
        [
          { actual: "string", value: "hello", expected: "hello" },
          {
            actual: "JSON-looking string",
            value: '{"n":9007199254740993}',
            expected: '{"n":9007199254740993}',
          },
          {
            actual: "set-looking string",
            value: "<<'literal'>>",
            expected: "<<'literal'>>",
          },
          {
            actual: "binary-looking string",
            value: "0xdeadbeef",
            expected: "0xdeadbeef",
          },
          {
            actual: "exact number",
            value: NumberValueImpl.from("9007199254740993.1250"),
            expected: "9007199254740993.1250",
          },
          { actual: "boolean", value: true, expected: true },
          { actual: "null", value: null, expected: null },
          { actual: "missing", value: undefined, expected: null },
          {
            actual: "string set",
            value: new Set(["a", "b"]),
            expected: "<<'a', 'b'>>",
          },
          {
            actual: "number set",
            value: new Set([NumberValueImpl.from("9007199254740993.1250")]),
            expected: "<<9007199254740993.1250>>",
          },
          {
            actual: "binary set",
            value: new Set([Uint8Array.from([0xde, 0xad])]),
            expected: "<<0xdead>>",
          },
          {
            actual: "binary",
            value: Uint8Array.from([0xde, 0xad]),
            expected: "0xdead",
          },
          {
            actual: "map",
            value: { n: NumberValueImpl.from("9007199254740993.1250") },
            expected: '{"n":9007199254740993.1250}',
          },
          {
            actual: "list",
            value: ["hello", NumberValueImpl.from("9007199254740993.1250")],
            expected: '["hello",9007199254740993.1250]',
          },
        ].map((testCase) => ({ sampleType, ...testCase })),
    ),
  )("formats actual $actual independently of sampled $sampleType metadata", ({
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
    Buffer.from([1, 2]),
    new Set([NumberValueImpl.from("9007199254740993")]),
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
    "Invalid FilterExpression: The BETWEEN operator requires upper bound to be greater than or equal to lower bound",
    "ValidationException: Invalid FilterExpression: The filter expression is invalid",
    'Invalid DynamoDB table filter: column "age" requires a numeric value',
    'Invalid DynamoDB table filter: column "active" requires true, false, 1, or 0; received "not-a-bool".',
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

  it("classifies DynamoDB key type mismatches as table filter errors", () => {
    const { driver } = createDriver();

    expect(
      driver
        .getCapabilities()
        .isTableFilterError?.(
          "One or more parameter values were invalid: Condition parameter type does not match schema type",
        ),
    ).toBe(true);
  });

  it.each([
    { operator: "eq" as const, value: "not-a-bool" },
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
    '{"TableName":}{"TableName":"users"}',
    '{"TableName":"users"}{"TableName":}',
    '{"TableName":"users"}{"TableName":',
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
    "manual_create_table_probe",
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

  it("rejects an explicit CreateTable envelope before SDK dispatch", async () => {
    const { driver, clientSend } = createDriver();

    await expect(
      driver.query(JSON.stringify({ CreateTable: { TableName: "Users" } })),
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
    // What DynamoDB left unprocessed, by key, for the write's outcome.
    // A processed PutRequest may have rewritten an identical item.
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

  it("treats a bare table request body as Scan", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Items: [] });

    await expect(
      driver.query(JSON.stringify({ TableName: "users" })),
    ).resolves.toMatchObject({ rowCount: 0 });
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(1);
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

    const mutationService = new TableMutationService(
      {
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => createColumns() },
    );

    await expect(
      mutationService.updateRow(
        "conn-ddb",
        "us-east-1",
        "us-east-1",
        "users",
        { tenant_id: "tenant-1", user_id: "user-1" },
        { age: "not-a-number" },
      ),
    ).rejects.toThrow(
      'DynamoDB Number value for "age" must be a valid number.',
    );
    expect(commandInputs(clientSend, "UpdateItemCommand")).toHaveLength(0);
  });

  it.each([
    "number",
    "number set",
  ] as const)("names the precision limit for a %s cell", (type) => {
    const digits = "1234567890123456789012345678901234567890";
    const { driver, clientSend } = createDriver();
    expect(() =>
      driver.coerceInputValue(type === "number" ? digits : `<<1, ${digits}>>`, {
        ...createColumns()[2],
        name: "amount",
        type,
        nativeType: type,
      }),
    ).toThrow(/38 significant digits/);
    expect(clientSend).not.toHaveBeenCalled();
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

    const mutationService = new TableMutationService(
      {
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => columns },
    );

    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      { tenant_id: "tenant-1", user_id: "user-1" },
      { numberSet: input },
    );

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

    const mutationService = new TableMutationService(
      {
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => columns },
    );

    await expect(
      mutationService.updateRow(
        "conn-ddb",
        "us-east-1",
        "us-east-1",
        "users",
        { tenant_id: "tenant-1", user_id: "user-1" },
        { binarySet: "<<0x01GG, 0x040506>>" },
      ),
    ).rejects.toThrow(/DynamoDB binary set/);

    await expect(
      mutationService.updateRow(
        "conn-ddb",
        "us-east-1",
        "us-east-1",
        "users",
        { tenant_id: "tenant-1", user_id: "user-1" },
        { binarySet: "<<0x010203, AQID>>" },
      ),
    ).rejects.toThrow(/DynamoDB binary set values must be unique/);
    expect(clientSend).not.toHaveBeenCalled();
  });

  it("uses each DynamoDB row's original type when preparing edit previews", () => {
    const { driver } = createDriver();
    const manager = {
      getConnection: () => ({ id: "conn-ddb", readOnly: false }),
      getDriver: () => driver,
    } as never;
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
      {
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      } as never,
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
    const mutationService = new TableMutationService(
      {
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => columns },
    );
    const keys = { tenant_id: "tenant-1", user_id: "user-1" };
    const emptyBinaryDisplay = driver.formatOutputValue(
      Buffer.alloc(0),
      payloadColumn,
    );
    expect(emptyBinaryDisplay).toBe(emptyBinaryCellMarker);

    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      keys,
      { payload: String(emptyBinaryDisplay) },
    );
    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      keys,
      { payload: "" },
    );
    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      keys,
      { email: "0x" },
    );
    const literalMarkerDisplay = driver.formatOutputValue(
      emptyBinaryCellMarker,
      columns.find((column) => column.name === "email") as ColumnTypeMeta,
    );
    expect(literalMarkerDisplay).toBe(`\\${emptyBinaryCellMarker}`);
    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      keys,
      { email: String(literalMarkerDisplay) },
    );
    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      keys,
      { email: null },
    );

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

  it("saves an empty binary cell when the first sampled row is string-typed", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    const request = {
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      filters: [],
      sort: null,
      skipCount: true,
    };
    const firstRow = {
      tenant_id: "tenant-1",
      user_id: "user-1",
      payload: "ordinary text",
    };
    const binaryRow = {
      tenant_id: "tenant-1",
      user_id: "user-2",
      payload: Buffer.alloc(0),
    };
    queueResponses(
      { Items: [marshall(firstRow), marshall(binaryRow)] },
      { Attributes: marshall(binaryRow) },
      { Items: [marshall(firstRow), marshall(binaryRow)] },
    );

    const page = await driver.readTablePage(request);
    const payloadColumn = page.columns.find(
      (column) => column.name === "payload",
    );
    expect(payloadColumn?.nativeType).toBe("string");
    expect(page.rows[1]?.payload).toBe(emptyBinaryCellMarker);

    const mutationService = new TableMutationService(
      {
        getConnection: () => ({ id: "conn-ddb" }),
        getDriver: () => driver,
      } as never,
      { getColumns: async () => page.columns },
    );
    await mutationService.updateRow(
      "conn-ddb",
      "us-east-1",
      "us-east-1",
      "users",
      { tenant_id: binaryRow.tenant_id, user_id: binaryRow.user_id },
      { payload: String(page.rows[1]?.payload) },
    );

    const update = commandInputs(clientSend, "UpdateItemCommand")[0];
    const updateValues = update?.ExpressionAttributeValues as
      | Record<string, unknown>
      | undefined;
    expect(updateValues?.[":u0"]).toEqual({ B: Buffer.alloc(0) });

    const reloadedPage = await driver.readTablePage(request);
    expect(reloadedPage.rows[1]?.payload).toBe(emptyBinaryCellMarker);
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

  it("reports a rejected DynamoDB transaction ValidationException as not applied for every row", async () => {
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
          },
          {
            primaryKeys: { tenant_id: "tenant-1", user_id: "user-2" },
            changes: { email: null },
          },
        ],
      }),
    ).rejects.toMatchObject({
      name: "DriverUpdateRowsError",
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

  it.each([
    "ValidationError",
    "ProvisionedThroughputExceeded",
    "TransactionConflict",
    "MixedConditionalValidation",
    "MissingReasons",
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
      Limit: 1,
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

  it("uses Scan for non-key map Contains without searching display serialization", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    const driverState = driver as unknown as {
      describeColumns: ReturnType<typeof vi.fn>;
    };
    driverState.describeColumns = vi.fn(async () => [
      ...createColumns(),
      createMapColumn(),
    ]);
    queueResponses(
      {
        Items: [
          marshall({
            tenant_id: "tenant-1",
            user_id: "user-1",
            address: {
              country: "RU",
              lon: 37.6173,
              city: "Moscow",
              lat: 55.7558,
            },
          }),
          marshall({
            tenant_id: "tenant-1",
            user_id: "user-2",
            address: {
              country: "DE",
              lon: 13.405,
              city: "Berlin",
              lat: 52.52,
            },
          }),
        ],
      },
      { Count: 2 },
    );

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      filters: [
        {
          column: "address",
          operator: "like",
          value: '{"country":"RU","lon":37.6173,"city":"Moscow","lat":55.7558}',
        },
      ],
      sort: null,
      skipCount: false,
    });

    const scanInputs = commandInputs(clientSend, "ScanCommand");
    expect(scanInputs).toHaveLength(1);
    expect(scanInputs[0]).toMatchObject({
      TableName: "users",
    });
    expect(page.rows).toEqual([]);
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

  async function expectEmailIndexQuery(
    options: Parameters<typeof createIndexedDriver>[0],
  ) {
    const { driver, clientSend, queueResponses } = createIndexedDriver(options);
    queueResponses({ Items: [] });

    await driver.readTablePage({ ...baseRequest, filters: [emailFilter] });

    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(0);
    const queryInputs = commandInputs(clientSend, "QueryCommand");
    expect(queryInputs).toHaveLength(1);
    expect(queryInputs[0]).toMatchObject({
      IndexName: "email-index",
      KeyConditionExpression: "#n0 = :v0",
      ExpressionAttributeNames: { "#n0": "email" },
    });
    expect(queryInputs[0].FilterExpression).toBeUndefined();
  }

  it.each([
    "KEYS_ONLY",
    "INCLUDE",
  ] as const)("scans the base table instead of querying a %s projected GSI", async (projectionType) => {
    await expectEmailScan({ projection: { ProjectionType: projectionType } });
  });

  it("scans the base table when the GSI projection is unknown", async () => {
    await expectEmailScan({});
  });

  it("scans the base table when the GSI is not active", async () => {
    await expectEmailScan({
      projection: { ProjectionType: "ALL" },
      indexStatus: "CREATING",
    });
  });

  it("scans the base table when a sparse GSI sort key is not constrained", async () => {
    await expectEmailScan({
      projection: { ProjectionType: "ALL" },
      indexSortKey: "age",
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

  it.each([
    undefined,
    "user_id",
    "tenant_id",
  ])("queries a fully projected GSI whose sort key is %s", async (indexSortKey) => {
    await expectEmailIndexQuery({
      projection: { ProjectionType: "ALL" },
      indexSortKey,
    });
  });

  it("queries a fully projected GSI with an ACTIVE status", async () => {
    await expectEmailIndexQuery({
      projection: { ProjectionType: "ALL" },
      indexStatus: "ACTIVE",
    });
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

  function binaryColumn(name: string, nativeType = "binary"): ColumnTypeMeta {
    return {
      ...createMapColumn(),
      name,
      type: nativeType,
      nativeType,
      category: nativeType === "binary" ? "binary" : "array",
    };
  }

  it.each([
    [
      [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "user_id", operator: "like", value: "user" },
      ],
    ],
    [
      [
        { column: "tenant_id", operator: "eq", value: "tenant-1" },
        { column: "user_id", operator: "gte", value: "a" },
        { column: "user_id", operator: "lte", value: "m" },
      ],
    ],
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
    [[{ column: "tenant_id", operator: "eq", value: "" }]],
    [[{ column: "email", operator: "eq", value: "" }]],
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

  it.each([
    {
      TableName: "users",
      KeyConditions: {
        tenant_id: {
          ComparisonOperator: "EQ",
          AttributeValueList: [{ S: "tenant-1" }],
        },
      },
    },
    {
      TableName: "users",
      QueryFilter: {
        email: {
          ComparisonOperator: "EQ",
          AttributeValueList: [{ S: "a@example.com" }],
        },
      },
    },
  ])("runs a legacy Query request as Query (%j)", async (input) => {
    const { driver, clientSend, queueResponses } = createDriver();
    queueResponses({ Items: [] });

    await driver.query(JSON.stringify(input));

    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(0);
    expect(commandInputs(clientSend, "QueryCommand")).toHaveLength(1);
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

  it("marks each COUNT request in a script's response metadata", async () => {
    const { driver, queueResponses } = createDriver();
    const lastKey = marshall({ tenant_id: "t", user_id: "1" });
    queueResponses(
      { Count: 1, ScannedCount: 1, LastEvaluatedKey: lastKey },
      {
        Items: [],
        Count: 0,
        ScannedCount: 1,
        LastEvaluatedKey: lastKey,
      },
    );
    const keyCondition = {
      TableName: "users",
      KeyConditionExpression: "tenant_id = :t",
      ExpressionAttributeValues: { ":t": { S: "t" } },
      Limit: 1,
    };

    const result = await driver.query(
      [
        JSON.stringify({ ...keyCondition, Select: "COUNT" }),
        JSON.stringify({
          ...keyCondition,
          FilterExpression: "#c = :t",
          ExpressionAttributeNames: { "#c": "category" },
        }),
      ].join("\n"),
    );

    expect(result.responseMetadata).toEqual([
      expect.objectContaining({ request: 1, Select: "COUNT", Count: 1 }),
      expect.not.objectContaining({ Select: expect.anything() }),
    ]);
    expect(result.responseMetadata?.[1]).toMatchObject({
      request: 2,
      Count: 0,
    });
  });

  it("decodes unprefixed binary input only as base64", () => {
    const { driver } = createDriver();
    const payload = binaryColumn("payload");
    const binarySet = binaryColumn("payloads", "binary set");

    expect(driver.coerceInputValue("AAAA", payload)).toEqual(
      Buffer.from("AAAA", "base64"),
    );
    expect(driver.coerceInputValue("0xAAAA", payload)).toEqual(
      Buffer.from([0xaa, 0xaa]),
    );
    expect(driver.coerceInputValue('["AAAA"]', binarySet)).toEqual(
      new Set([Buffer.from("AAAA", "base64")]),
    );
    expect(driver.coerceInputValue("<<AAAA, 0xAAAA>>", binarySet)).toEqual(
      new Set([Buffer.from("AAAA", "base64"), Buffer.from([0xaa, 0xaa])]),
    );
    expect(() => driver.coerceInputValue("<<abcd12>>", binarySet)).toThrow(
      /binary set/,
    );
    const original = Buffer.from([0, 0xaa, 0xff]);
    const displayed = driver.formatOutputValue(original, payload);
    expect(driver.coerceInputValue(displayed, payload)).toEqual(original);
  });

  it("classifies all-unprocessed batch writes and retains known requests after a later error", async () => {
    const { driver, clientSend } = createDriver();
    const pending = {
      PutRequest: { Item: marshall({ tenant_id: "t", user_id: "1" }) },
    };
    const first = JSON.stringify({ RequestItems: { users: [pending] } });
    const later = JSON.stringify({
      RequestItems: {
        users: [
          { PutRequest: { Item: marshall({ tenant_id: "t", user_id: "2" }) } },
        ],
      },
    });
    const counts = {
      writeRequests: 1,
      processedWriteRequests: 0,
      unprocessedWriteRequests: 1,
    };
    clientSend
      .mockResolvedValueOnce({ UnprocessedItems: { users: [pending] } })
      .mockResolvedValueOnce({ UnprocessedItems: { users: [pending] } })
      .mockRejectedValueOnce(new Error("socket hang up"));

    expect((await driver.query(first)).writeReport).toMatchObject({
      status: "failed",
      counts,
    });
    const mixed = await driver.query([first, later, later].join("\n"));
    expect(mixed.failedStatement).toEqual({ number: 2, of: 3 });
    expect(mixed.writeReport).toMatchObject({
      status: "unknown",
      counts,
      statements: [
        { statement: 1, status: "failed", counts },
        { statement: 2, status: "unknown" },
      ],
      unprocessed: [
        {
          statement: 1,
          table: "users",
          request: "PutRequest",
          item: pending.PutRequest.Item,
        },
      ],
    });
    expect(commandInputs(clientSend, "BatchWriteItemCommand")).toHaveLength(3);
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

    // A processed Put, then a first-attempt rejection: the rejected batch
    // did nothing, and the processed Put may have rewritten an identical
    // item (a batch reply does not say).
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

    // Only deletes processed in a partly processed batch: each may have
    // removed nothing, so the batch and the script are both unknown.
    clientSend.mockResolvedValueOnce({
      UnprocessedItems: { users: [put("3")] },
    });
    const deletesOnly = await driver.query(batch(del("1"), put("3")));
    expect(deletesOnly.writeReport).toMatchObject({
      status: "unknown",
      statements: [{ statement: 1, status: "unknown" }],
    });

    // The same batch followed by a rejected one: still unknown, and the
    // rejected batch is reported as not applied.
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

    // A partly processed batch with a processed Put is unknown too.
    clientSend.mockResolvedValueOnce({
      UnprocessedItems: { users: [del("2")] },
    });
    const putProcessed = await driver.query(batch(put("5"), del("2")));
    expect(putProcessed.writeReport).toMatchObject({
      status: "unknown",
      statements: [{ statement: 1, status: "unknown" }],
    });

    // Nothing processed in the batch before the rejection: failed.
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
    ); // Reads wrote nothing.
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
    new Error("ProvisionedThroughputExceededException"),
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
    // Request 2 may have been applied: the total is not verified
    // (affectedRowsUnknown, so MCP leaves it out), while the completed
    // request's count stays exact for the Query Editor's "in completed
    // requests" line.
    expect(result.affectedRows).toBe(1);
    expect(result.affectedRowsUnknown).toBe(true);
    expect(result.error).toMatch(
      /PutItem request 2 of 3 failed after 1 of 3 requests succeeded\. Its outcome is unknown and the remaining requests were not sent\. ProvisionedThroughputExceededException/,
    );
    expect(result.serverReportedError).toBeUndefined();
  });

  it.each([
    false,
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
    // The completed response is a known outcome for the query run.
    expect(result.serverReportedError).toBe(true);
    // The applied PutItem stays, but its empty reply does not say whether it
    // replaced an identical item.
    expect(result.writeReport).toMatchObject({ status: "unknown" });
  });

  it("names a rejected first request in an editor script without sending the second", async () => {
    const { driver, clientSend } = createDriver();
    clientSend.mockRejectedValueOnce(
      new ConditionalCheckFailedException({
        message: "The conditional request failed",
        $metadata: { httpStatusCode: 400, attempts: 1 },
      }),
    );
    const result = await driver.query(
      '{"TableName":"users","Item":{"id":{"S":"a"}}}\n{"TableName":"users","Item":{"id":{"S":"b"}}}',
      undefined,
      { retainScriptFailure: true },
    );
    expect(result).toMatchObject({
      error: expect.stringContaining("The conditional request failed"),
      failedStatement: { number: 1, of: 2 },
      serverReportedError: true,
      writeReport: {
        summary: expect.stringMatching(/remaining requests were not sent/i),
      },
    });
    expect(clientSend).toHaveBeenCalledTimes(1);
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

    it.each([
      "rejected",
      "interrupted",
    ] as const)("counts changes separately from successes when the next request is %s", async (ending) => {
      const { driver, clientSend } = createDriver();
      clientSend
        .mockResolvedValueOnce({
          Attributes: marshall({ tenant_id: "t", user_id: "1" }),
        })
        .mockResolvedValueOnce({})
        .mockResolvedValueOnce({})
        .mockRejectedValueOnce(
          ending === "rejected" ? rejected() : new Error("socket hang up"),
        );
      const result = await driver.query(
        [
          del("1", "ALL_OLD"),
          del("absent", "ALL_OLD"),
          del("unverified", "NONE"),
          del("4", "ALL_OLD"),
          del("5", "ALL_OLD"),
        ].join("\n"),
        [],
        { nativeWriteIntent: true },
      );
      expect(result.error).toMatch(/3 of 5 requests succeeded/);
      expect(result.writeReport).toMatchObject({
        status: "partial",
        counts: { succeededRequests: 3, appliedRequests: 1 },
        statements: [
          { statement: 1, status: "applied" },
          { statement: 3, status: "unknown" },
          {
            statement: 4,
            status: ending === "rejected" ? "failed" : "unknown",
          },
        ],
      });
      expect(result.writeReport?.summary).toMatch(
        /3 of 5 requests succeeded\. 1 reply confirmed an item changed/,
      );
    });

    it.each([
      "connection",
      "cancel",
    ] as const)("keeps a confirmed earlier delete as partial when the next request ends by %s", async (ending) => {
      const { driver, clientSend } = createDriver();
      const controller = new AbortController();
      clientSend
        .mockResolvedValueOnce({
          Attributes: marshall({ tenant_id: "t", user_id: "1" }),
        })
        .mockImplementationOnce(async () => {
          if (ending === "cancel") {
            controller.abort();
            throw new Error("Request aborted");
          }
          throw new Error("socket hang up");
        });

      const result = await driver.query(
        [del("1", "ALL_OLD"), del("2", "ALL_OLD"), del("3", "ALL_OLD")].join(
          "\n",
        ),
        [],
        { nativeWriteIntent: true, signal: controller.signal },
      );

      expect(result.error).toBeDefined();
      // The completed request's count stays exact; the total is unknown.
      expect(result.affectedRows).toBe(1);
      expect(result.affectedRowsUnknown).toBe(true);
      expect(result.writeReport).toMatchObject({
        status: "partial",
        counts: { succeededRequests: 1, appliedRequests: 1 },
        statements: [
          { statement: 1, status: "applied" },
          { statement: 2, status: "unknown" },
        ],
      });
    });

    it("keeps a confirmed earlier delete as partial when cancelled between requests", async () => {
      const { driver, clientSend } = createDriver();
      const controller = new AbortController();
      clientSend.mockImplementationOnce(async () => {
        controller.abort();
        return { Attributes: marshall({ tenant_id: "t", user_id: "1" }) };
      });

      const result = await driver.query(
        [del("1", "ALL_OLD"), del("2", "ALL_OLD")].join("\n"),
        [],
        { nativeWriteIntent: true, signal: controller.signal },
      );

      expect(result.affectedRows).toBe(1);
      expect(result.writeReport).toMatchObject({
        status: "partial",
        counts: { succeededRequests: 1, appliedRequests: 1 },
        statements: [{ statement: 1, status: "applied" }],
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

    it("reports unknown when the earlier delete did not ask for the old item", async () => {
      const { driver, clientSend } = createDriver();
      clientSend.mockResolvedValueOnce({}).mockRejectedValueOnce(rejected());

      const result = await driver.query([del("1"), del("2")].join("\n"), [], {
        nativeWriteIntent: true,
      });

      expect(result.affectedRowsUnknown).toBe(true);
      expect(result.writeReport).toMatchObject({ status: "unknown" });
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
    const update = (
      expression: string,
      returnValues?: string,
      id = "1",
    ): string =>
      JSON.stringify({
        TableName: "users",
        Key: marshall({ tenant_id: "t", user_id: id }),
        UpdateExpression: expression,
        ...(expression.includes(":v")
          ? { ExpressionAttributeValues: { ":v": { S: "same" } } }
          : {}),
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

    it("reports unknown after an UpdateItem whose reply cannot show a change", async () => {
      // Setting an attribute to the value it already has succeeds with the
      // same empty reply as a real change.
      const plain = await outcomeAfter(
        [update("SET email = :v"), update("SET email = :v", undefined, "2")],
        {},
      );
      expect(plain.affectedRows).toBe(1);
      expect(plain.writeReport).toMatchObject({ status: "unknown" });
      expect(plain.writeReport?.summary).toMatch(
        /do not say whether they changed an item/,
      );

      // The old item, or new values, do not say what the update changed.
      for (const returnValues of [
        "ALL_OLD",
        "UPDATED_OLD",
        "ALL_NEW",
        "UPDATED_NEW",
      ]) {
        const result = await outcomeAfter(
          [
            update("SET email = :v", returnValues),
            update("SET email = :v", returnValues, "2"),
          ],
          { Attributes: marshall({ tenant_id: "t", user_id: "1" }) },
        );
        expect(result.writeReport, returnValues).toMatchObject({
          status: "unknown",
        });
      }

      // No old item and only REMOVE: DynamoDB does not create the item.
      const removeOnly = await outcomeAfter(
        [update("REMOVE email", "ALL_OLD"), update("REMOVE email", "ALL_OLD")],
        {},
      );
      expect(removeOnly.writeReport).toMatchObject({ status: "unknown" });
    });

    it("reports partial after an UpdateItem that created the item", async () => {
      const result = await outcomeAfter(
        [
          update("SET email = :v", "ALL_OLD"),
          update("SET email = :v", "ALL_OLD", "2"),
        ],
        {},
      );
      expect(result.writeReport).toMatchObject({
        status: "partial",
        counts: { succeededRequests: 1, appliedRequests: 1 },
      });
    });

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

      // The same item as stored (DynamoDB normalizes numbers, sets have no
      // order): the replacement changed nothing.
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

      // A different old item, or none (the put created it), is a change.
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

      // Without the old item the reply cannot say.
      const plain = await outcomeAfter([put(item), put(item)], {});
      expect(plain.writeReport).toMatchObject({ status: "unknown" });
    });

    it("reports unknown after a TransactWriteItems with writes", async () => {
      const transact = JSON.stringify({
        TransactItems: [
          {
            Update: {
              TableName: "users",
              Key: marshall({ tenant_id: "t", user_id: "1" }),
              UpdateExpression: "SET email = :v",
              ExpressionAttributeValues: { ":v": { S: "same" } },
            },
          },
        ],
      });
      const result = await outcomeAfter([transact, transact], {});
      expect(result.affectedRows).toBe(1);
      expect(result.writeReport).toMatchObject({ status: "unknown" });
    });

    it("reports a batch whose only processed requests are deletes as unknown", async () => {
      const { driver, clientSend } = createDriver();
      const deleteRequest = (id: string) => ({
        DeleteRequest: { Key: marshall({ tenant_id: "t", user_id: id }) },
      });
      clientSend.mockResolvedValueOnce({
        UnprocessedItems: { users: [deleteRequest("2")] },
      });

      const result = await driver.query(
        JSON.stringify({
          RequestItems: { users: [deleteRequest("1"), deleteRequest("2")] },
        }),
      );

      expect(result.writeReport).toMatchObject({
        status: "unknown",
        counts: { processedWriteRequests: 1, unprocessedWriteRequests: 1 },
      });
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

  it("keeps unprocessed batch warnings when a later batch fails", async () => {
    const { driver, clientSend } = createDriver();
    const unprocessedKey = marshall({ tenant_id: "t", user_id: "2" });
    clientSend
      .mockResolvedValueOnce({
        UnprocessedItems: {
          users: [{ DeleteRequest: { Key: unprocessedKey } }],
        },
      })
      .mockRejectedValueOnce(new Error("socket hang up"));
    const batch = JSON.stringify({
      RequestItems: {
        users: [
          { PutRequest: { Item: marshall({ tenant_id: "t", user_id: "1" }) } },
          { DeleteRequest: { Key: unprocessedKey } },
        ],
      },
    });

    const result = await driver.query([batch, batch].join("\n"));

    expect(result.error).toMatch(/socket hang up/);
    expect(result.error).toMatch(/did not process 1 write request/);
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

  it("keeps cached columns when a write is definitely not applied", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    delete (driver as unknown as { describeColumns?: unknown }).describeColumns;
    queueResponses({ Items: [] }, { Items: [] });
    await driver.readTablePage({ ...pageRequest, filters: [] });

    clientSend.mockImplementation(async (command) => {
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "tenant_id", KeyType: "HASH" },
              { AttributeName: "user_id", KeyType: "RANGE" },
            ],
          },
        };
      }
      if (command.constructor.name === "UpdateItemCommand") {
        throw Object.assign(new Error("conditional"), {
          name: "ConditionalCheckFailedException",
        });
      }
      return { Items: [] };
    });
    const update = await driver.updateRows({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      updates: [
        {
          primaryKeys: { tenant_id: "t", user_id: "1" },
          changes: { email: "x" },
        },
      ],
    });
    expect(update.updateRowOutcomes).toEqual([
      { rowIndex: 0, status: "not_applied", conflict: true },
    ]);
    await driver.readTablePage({ ...pageRequest, filters: [] });
    expect(commandInputs(clientSend, "ScanCommand")).toHaveLength(2);
    await driver.readTablePage({
      ...pageRequest,
      filters: [],
      conflictRefresh: true,
    });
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
    ["map", '{"a":1', /JSON object/],
    ["string set", "abc", /String Set value for "field"/],
    ["string set", '["tag", 9007199254740993]', /String Set value for "field"/],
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
        "DynamoDB key schema is unavailable (DescribeTable denied or table missing); insert was not sent.",
    });
    expect(commandInputs(clientSend, "PutItemCommand")).toHaveLength(0);
  });

  it("does not hide DescribeTable failures other than a missing or denied table", async () => {
    const { driver, clientSend, queueResponses } = createDriver();
    clientSend.mockRejectedValueOnce(
      Object.assign(new Error("bad credentials"), {
        name: "UnrecognizedClientException",
      }),
    );

    await expect(
      driver.readTablePage({ ...pageRequest, filters: [] }),
    ).rejects.toThrow("bad credentials");

    clientSend.mockRejectedValueOnce(
      Object.assign(new Error("not authorized"), {
        name: "AccessDeniedException",
      }),
    );
    queueResponses({ Items: [marshall({ tenant_id: "t", user_id: "1" })] });
    await expect(
      driver.readTablePage({ ...pageRequest, filters: [] }),
    ).resolves.toMatchObject({ rows: [expect.any(Object)] });

    clientSend.mockRejectedValueOnce(
      Object.assign(new Error("missing"), {
        name: "ResourceNotFoundException",
      }),
    );
    await expect(
      driver.updateRows({
        database: "us-east-1",
        schema: "us-east-1",
        table: "users",
        updates: [
          {
            primaryKeys: { tenant_id: "t", user_id: "1" },
            changes: { email: "x" },
          },
        ],
      }),
    ).rejects.toThrow("DynamoDB update requires a table partition key.");
  });
});
