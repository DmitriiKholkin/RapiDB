import { marshall, NumberValueImpl } from "@aws-sdk/util-dynamodb";
import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";

const config: ConnectionConfig = {
  id: "conn-ddb",
  name: "Dynamo",
  type: "dynamodb",
  awsRegion: "us-east-1",
};

function createDriver() {
  const driver = new DynamoDBDriver(config);
  const driverState = driver as unknown as {
    client: { send: ReturnType<typeof vi.fn> } | null;
    connected: boolean;
  };

  driverState.connected = true;
  driverState.client = {
    send: vi.fn(async (command: { input?: Record<string, unknown> }) => {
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

      if (command.constructor.name === "ScanCommand") {
        return command.input?.Select === "COUNT"
          ? { Count: 1 }
          : {
              Items: [
                marshall({
                  tenant_id: "tenant-1",
                  user_id: "user-1",
                  email: "person@example.com",
                  age: 31,
                  active: true,
                  profile: { tier: "pro", visits: 3 },
                  tags: new Set(["alpha", "beta"]),
                  scores: new Set([1, 2.5]),
                  exact: NumberValueImpl.from("9007199254740993.1250"),
                  history: [1, "two", true],
                  payload: Uint8Array.from([0xde, 0xad, 0xbe, 0xef]),
                  deleted_at: null,
                }),
              ],
            };
      }

      return {
        TableNames: ["users", "orders"],
      };
    }),
  };

  return driver;
}

describe("DynamoDBDriver metadata", () => {
  it("paginates the catalog by API continuation, including an empty intermediate page", async () => {
    const driver = createDriver();
    const send = vi.fn(
      async (command: { input: { ExclusiveStartTableName?: string } }) => {
        switch (command.input.ExclusiveStartTableName) {
          case undefined:
            return {
              TableNames: ["zeta", "alpha"],
              LastEvaluatedTableName: "alpha",
            };
          case "alpha":
            return { TableNames: [], LastEvaluatedTableName: "middle" };
          case "middle":
            return {
              TableNames: ["beta", "alpha"],
              LastEvaluatedTableName: undefined,
            };
          default:
            throw new Error("Unexpected catalog cursor");
        }
      },
    );
    Object.assign(driver, { client: { send } });
    await expect(driver.listObjects("audit")).resolves.toEqual(
      ["alpha", "beta", "zeta"].map((name) => ({
        name,
        schema: "audit",
        type: "table",
      })),
    );
    expect(send.mock.calls.map(([command]) => command.input)).toEqual([
      {},
      { ExclusiveStartTableName: "alpha" },
      { ExclusiveStartTableName: "middle" },
    ]);
  });

  it("propagates a later catalog failure instead of returning a partial catalog", async () => {
    const driver = createDriver();
    const send = vi.fn(
      async (command: { input: { ExclusiveStartTableName?: string } }) => {
        if (command.input.ExclusiveStartTableName === undefined) {
          return { TableNames: ["first"], LastEvaluatedTableName: "first" };
        }
        throw new Error("catalog unavailable");
      },
    );
    Object.assign(driver, { client: { send } });
    await expect(driver.listObjects("audit")).rejects.toThrow(
      "catalog unavailable",
    );
  });

  it("rejects a cyclic catalog continuation rather than looping forever", async () => {
    const driver = createDriver();
    const send = vi.fn(
      async (command: { input: { ExclusiveStartTableName?: string } }) => ({
        TableNames: [],
        LastEvaluatedTableName:
          command.input.ExclusiveStartTableName === "a" ? "b" : "a",
      }),
    );
    Object.assign(driver, { client: { send } });
    await expect(driver.listObjects("audit")).rejects.toThrow(
      /catalog.*(progress|continuation)/i,
    );
    expect(send).toHaveBeenCalledTimes(3);
  });

  it("unions described and current-page columns in key/name order while retaining page type evidence", async () => {
    const driver = createDriver();
    const send = vi.fn(async (command: { input: Record<string, unknown> }) => {
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [
              { AttributeName: "pk", KeyType: "HASH" },
              { AttributeName: "sk", KeyType: "RANGE" },
            ],
            AttributeDefinitions: [
              { AttributeName: "pk", AttributeType: "S" },
              { AttributeName: "sk", AttributeType: "S" },
            ],
          },
        };
      }
      if (command.constructor.name === "ScanCommand") {
        return {
          Items: [
            marshall({
              pk: "audit",
              sk: "0000",
              x: "X",
              y: "Y",
              amount: "text",
            }),
          ],
        };
      }
      return {
        Items: [
          marshall(
            command.input.ExclusiveStartKey
              ? {
                  pk: "audit",
                  sk: "0002",
                  y: "Y2",
                  z: "new",
                  amount: NumberValueImpl.from("9007199254740993.1250"),
                }
              : { pk: "audit", sk: "0001", x: "X1", amount: "text" },
          ),
        ],
        ...(command.input.ExclusiveStartKey
          ? {}
          : { LastEvaluatedKey: marshall({ pk: "audit", sk: "0001" }) }),
      };
    });
    Object.assign(driver, { client: { send } });
    const request = {
      database: "audit",
      schema: "audit",
      table: "sparse",
      page: 1,
      pageSize: 1,
      filters: [{ column: "pk", operator: "eq" as const, value: "audit" }],
      sort: { column: "sk", direction: "asc" as const },
      skipCount: true,
    };
    const first = await driver.readTablePage(request);
    const second = await driver.readTablePage({ ...request, page: 2 });
    expect(first.columns.map((column) => column.name)).toEqual([
      "pk",
      "sk",
      "amount",
      "x",
      "y",
    ]);
    expect(second.columns.map((column) => column.name)).toEqual([
      "pk",
      "sk",
      "amount",
      "x",
      "y",
      "z",
    ]);
    expect(second.columns.find((column) => column.name === "x")).toMatchObject({
      category: "text",
      nativeType: "string",
    });
    expect(
      second.columns.find((column) => column.name === "amount"),
    ).toMatchObject({ category: "decimal", nativeType: "number" });
    expect(second.columns.slice(0, 2)).toMatchObject([
      { primaryKeyRole: "partition", primaryKeyOrdinal: 1 },
      { primaryKeyRole: "sort", primaryKeyOrdinal: 2 },
    ]);
    expect(
      second.columns.filter((column) => column.insertOnly).map((c) => c.name),
    ).toEqual(["pk", "sk"]);
    expect(second.rows[0]?.amount).toBe("9007199254740993.1250");
  });

  it("uses a single logical database and collapses the schema name to match it", async () => {
    const driver = createDriver();

    await expect(driver.listDatabases()).resolves.toEqual([
      {
        name: "us-east-1",
        schemas: [],
      },
    ]);
    await expect(driver.listSchemas("us-east-1")).resolves.toEqual([
      { name: "us-east-1" },
    ]);
    await expect(driver.listObjects("us-east-1")).resolves.toEqual([
      { schema: "us-east-1", name: "orders", type: "table" },
      { schema: "us-east-1", name: "users", type: "table" },
    ]);
  });

  it.each([
    [true, "--deletion-protection-enabled"],
    [false, "--no-deletion-protection-enabled"],
  ])("writes deletion protection %s as an AWS CLI boolean flag", async (enabled, flag) => {
    const driver = createDriver();
    (
      driver as unknown as { client: { send: ReturnType<typeof vi.fn> } }
    ).client.send = vi.fn(async () => ({
      Table: {
        TableName: "users",
        KeySchema: [{ AttributeName: "id", KeyType: "HASH" }],
        AttributeDefinitions: [{ AttributeName: "id", AttributeType: "S" }],
        DeletionProtectionEnabled: enabled,
      },
    }));

    const ddl = await driver.getCreateTableDDL("us-east-1", "", "users");

    const lines = ddl.split("\n");
    expect(lines.at(-1)).toBe(`  ${flag}`);
    expect(lines.at(-2)).toMatch(/ \\$/);
    expect(ddl).not.toMatch(/\b(?:true|false)\b/);
  });

  it("distinguishes partition and sort keys in described and paged columns", async () => {
    const driver = createDriver();

    const described = await driver.describeColumns(
      "us-east-1",
      "us-east-1",
      "users",
    );

    expect(described).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "tenant_id",
          type: "string",
          nativeType: "string",
          isPrimaryKey: true,
          primaryKeyOrdinal: 1,
          primaryKeyRole: "partition",
        }),
        expect.objectContaining({
          name: "user_id",
          type: "string",
          nativeType: "string",
          isPrimaryKey: true,
          primaryKeyOrdinal: 2,
          primaryKeyRole: "sort",
        }),
        expect.objectContaining({
          name: "email",
          type: "string",
          nativeType: "string",
          category: "text",
        }),
        expect.objectContaining({
          name: "age",
          type: "number",
          nativeType: "number",
          category: "integer",
        }),
        expect.objectContaining({
          name: "active",
          type: "boolean",
          nativeType: "boolean",
          category: "boolean",
        }),
        expect.objectContaining({
          name: "profile",
          type: "map",
          nativeType: "map",
          category: "json",
        }),
        expect.objectContaining({
          name: "history",
          type: "list",
          nativeType: "list",
          category: "array",
        }),
        expect.objectContaining({
          name: "tags",
          type: "string set",
          nativeType: "string set",
          category: "array",
        }),
        expect.objectContaining({
          name: "scores",
          type: "number set",
          nativeType: "number set",
          category: "array",
        }),
        expect.objectContaining({
          name: "exact",
          nativeType: "number",
          category: "decimal",
        }),
        expect.objectContaining({
          name: "payload",
          type: "binary",
          nativeType: "binary",
          category: "binary",
          filterable: true,
          filterOperators: ["eq", "neq", "is_null", "is_not_null"],
        }),
        expect.objectContaining({
          name: "deleted_at",
          type: "null",
          nativeType: "null",
          category: "other",
        }),
      ]),
    );
    expect(described.slice(0, 2).map((column) => column.name)).toEqual([
      "tenant_id",
      "user_id",
    ]);
    expect(
      described.find((column) => column.name === "tenant_id")?.filterOperators,
    ).toEqual(["like", "eq", "neq", "in"]);
    expect(
      described.find((column) => column.name === "user_id")?.filterOperators,
    ).toEqual(["like", "eq", "neq", "in", "gt", "gte", "lt", "lte", "between"]);
    expect(
      described.find((column) => column.name === "email")?.filterOperators,
    ).toEqual(["like", "eq", "neq", "in", "is_null", "is_not_null"]);

    const page = await driver.readTablePage({
      database: "us-east-1",
      schema: "us-east-1",
      table: "users",
      page: 1,
      pageSize: 25,
      filters: [],
      sort: null,
      skipCount: false,
    });

    expect(page.columns).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "tenant_id",
          isPrimaryKey: true,
          primaryKeyOrdinal: 1,
          primaryKeyRole: "partition",
        }),
        expect.objectContaining({
          name: "user_id",
          isPrimaryKey: true,
          primaryKeyOrdinal: 2,
          primaryKeyRole: "sort",
        }),
      ]),
    );
    expect(page.columns.slice(0, 2).map((column) => column.name)).toEqual([
      "tenant_id",
      "user_id",
    ]);
    expect(page.rows).toEqual([
      expect.objectContaining({
        tenant_id: "tenant-1",
        user_id: "user-1",
        email: "person@example.com",
        age: "31",
        active: true,
        profile: '{"tier":"pro","visits":3}',
        history: '[1,"two",true]',
        tags: "<<'alpha', 'beta'>>",
        scores: "<<1, 2.5>>",
        exact: "9007199254740993.1250",
        payload: "0xdeadbeef",
        deleted_at: null,
      }),
    ]);
  });

  it("destroys the client and clears driver state on disconnect", async () => {
    const driver = new DynamoDBDriver(config);
    const destroy = vi.fn();
    const driverState = driver as unknown as {
      client: { destroy: typeof destroy } | null;
      connected: boolean;
    };

    driverState.client = { destroy };
    driverState.connected = true;

    await driver.disconnect();

    expect(destroy).toHaveBeenCalledTimes(1);
    expect(driverState.client).toBeNull();
    expect(driver.isConnected()).toBe(false);
  });

  it("coerces exact scalar numbers and number sets without using JS Number", () => {
    const driver = createDriver();
    const numberColumn = {
      name: "amount",
      type: "number",
      nativeType: "number",
      category: "decimal",
      nullable: false,
      isPrimaryKey: false,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    } as import("../../src/shared/tableTypes").ColumnTypeMeta;
    const setColumn = {
      ...numberColumn,
      name: "amounts",
      type: "number set",
      nativeType: "number set",
      category: "array",
    } as import("../../src/shared/tableTypes").ColumnTypeMeta;

    expect(
      driver.coerceInputValue("9007199254740993.1250", numberColumn),
    ).toEqual(expect.objectContaining({ value: "9007199254740993.1250" }));
    expect(
      [
        ...(driver.coerceInputValue(
          "<<9007199254740993, 0.10000000000000001>>",
          setColumn,
        ) as Set<NumberValueImpl>),
      ].map((value) => value.value),
    ).toEqual(["9007199254740993", "0.10000000000000001"]);
  });
});
