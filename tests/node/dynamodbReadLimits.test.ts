import type { AttributeValue } from "@aws-sdk/client-dynamodb";
import { marshall } from "@aws-sdk/util-dynamodb";
import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import type {
  ColumnTypeMeta,
  DriverTablePageRequest,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";

type Command = {
  constructor: { name: string };
  input: Record<string, unknown>;
};

function column(
  name: string,
  category: ColumnTypeMeta["category"],
  nativeType: string,
  primaryKeyOrdinal?: number,
): ColumnTypeMeta {
  return {
    name,
    type: nativeType,
    nativeType,
    category,
    nullable: primaryKeyOrdinal === undefined,
    isPrimaryKey: primaryKeyOrdinal !== undefined,
    ...(primaryKeyOrdinal !== undefined ? { primaryKeyOrdinal } : {}),
    isForeignKey: false,
    filterable: true,
    filterOperators: ["eq", "neq", "in", "like"],
    valueSemantics: "plain",
  } as ColumnTypeMeta;
}

const columns = [
  column("pk", "text", "string", 1),
  column("status", "text", "string"),
  column("tags", "array", "list"),
];

// Reads answer from `pages`, one per Scan; DescribeTable names pk as the key.
function harness(pages: Array<Record<string, unknown>[]>, countError?: Error) {
  const driver = new DynamoDBDriver({
    id: "ddb",
    name: "DynamoDB",
    type: "dynamodb",
    awsRegion: "us-east-1",
  });
  const send = vi.fn(async (command: Command): Promise<unknown> => {
    if (command.constructor.name === "DescribeTableCommand") {
      return {
        Table: {
          KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
          AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
        },
      };
    }
    const start = command.input.ExclusiveStartKey as
      | Record<string, AttributeValue>
      | undefined;
    const [index, offset] = start
      ? (start.pk.S ?? "").split(":").map(Number)
      : [0, 0];
    const items = pages[index];
    if (!items) throw new Error("Unexpected SDK read");
    const limit = Number(command.input.Limit ?? items.length);
    const found = items.slice(offset, offset + limit);
    const next =
      offset + limit < items.length
        ? `${index}:${offset + limit}`
        : index < pages.length - 1
          ? `${index + 1}:0`
          : undefined;
    const count = command.input.Select === "COUNT";
    if (count && countError) throw countError;
    return {
      ...(count
        ? { Count: found.length }
        : { Items: found.map((item) => marshall(item)) }),
      ...(next !== undefined ? { LastEvaluatedKey: { pk: { S: next } } } : {}),
    };
  });
  Object.assign(driver, { connected: true, client: { send } });
  const describe = vi
    .spyOn(driver, "describeColumns")
    .mockResolvedValue(columns);
  const reads = () =>
    send.mock.calls
      .map(([command]) => command)
      .filter((command) =>
        ["ScanCommand", "QueryCommand"].includes(command.constructor.name),
      );
  return { driver, send, describe, reads };
}

function request(
  filters: FilterExpression[],
  sort: DriverTablePageRequest["sort"] = null,
): DriverTablePageRequest {
  return {
    database: "us-east-1",
    schema: "us-east-1",
    table: "t",
    page: 1,
    pageSize: 10,
    filters,
    sort,
    skipCount: false,
  };
}

const items = (from: number, count: number) =>
  Array.from({ length: count }, (_, offset) => ({
    pk: `item-${from + offset}`,
    status: "s",
    tags: ["x"],
  }));

describe("DynamoDB materialized reads", () => {
  it("reads exactly 5,000 candidates when the page after them is empty", async () => {
    const pages = [
      ...Array.from({ length: 5 }, (_, page) => items(page * 1000, 1000)),
      [],
    ];
    const { driver, reads } = harness(pages);
    const page = await driver.readTablePage(
      request([], { column: "status", direction: "asc" }),
    );
    expect(page.totalCount).toBe(5000);
    expect(reads()).toHaveLength(26);
    expect(reads().at(-1)?.input).toMatchObject({ Limit: 1, Select: "COUNT" });
  });

  it("refuses once one more candidate turns up past 5,000", async () => {
    const pages = [
      ...Array.from({ length: 5 }, (_, page) => items(page * 1000, 1000)),
      [],
      items(5000, 500),
      items(5500, 200),
    ];
    const { driver, reads } = harness(pages);
    const error = await driver
      .readTablePage(request([], { column: "status", direction: "asc" }))
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toContain(
      "Sorting DynamoDB data with the current request was refused: it would read more than 5000 candidate items",
    );
    expect(
      reads()
        .slice(25)
        .map(({ input }) => [input.Limit, input.Select]),
    ).toEqual([
      [1, "COUNT"],
      [1, "COUNT"],
    ]);
  });

  it("streams past 5,000 candidates for a local filter without a count", async () => {
    const candidates = items(0, 5001).map((item, index) => ({
      ...item,
      tags: index < 5000 ? ["other"] : ["x"],
    }));
    const { driver, reads } = harness([candidates]);
    const req = request([{ column: "tags", operator: "like", value: "x" }]);
    const result = await driver.readTablePage({
      ...req,
      skipCount: true,
      pageSize: 1,
    });
    expect(result.rows.map((row) => row.pk)).toEqual(["item-5000"]);
    expect(reads().every(({ input }) => input.Select !== "COUNT")).toBe(true);
  });

  it.each([
    "asc",
    "desc",
  ] as const)("preserves DynamoDB byte order with a local filter and %s key order", async (direction) => {
    const expected = direction === "asc" ? ["B", "a", "b"] : ["b", "a", "B"];
    const plan = () => {
      const { driver, send, describe } = harness([[]]);
      describe.mockResolvedValue([
        columns[0],
        column("sk", "text", "string", 2),
        columns[2],
      ]);
      send.mockImplementation(async (command: Command) => {
        if (command.constructor.name === "DescribeTableCommand")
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
        expect(command.constructor.name).toBe("QueryCommand");
        expect(command.input.ScanIndexForward).toBe(direction === "asc");
        return {
          Items: expected.map((sk) =>
            marshall({ pk: "key", sk, tags: ["needle"] }),
          ),
        };
      });
      return driver;
    };
    const req = request(
      [
        { column: "pk", operator: "eq", value: "key" },
        { column: "tags", operator: "like", value: "needle" },
      ],
      { column: "sk", direction },
    );
    for (const skipCount of [false, true]) {
      expect(
        (await plan().readTablePage({ ...req, skipCount })).rows.map(
          (row) => row.sk,
        ),
      ).toEqual(expected);
    }
  });

  it("keeps a page when count fails but propagates an abort", async () => {
    const failure = harness([items(0, 2)], new Error("count failed"));
    expect(await failure.driver.readTablePage(request([]))).toMatchObject({
      totalCount: 2,
      totalCountIsLowerBound: true,
      rows: [{ pk: "item-0" }, { pk: "item-1" }],
    });
    const aborted = new Error("cancelled");
    aborted.name = "AbortError";
    const cancellation = harness([items(0, 2)], aborted);
    await expect(cancellation.driver.readTablePage(request([]))).rejects.toBe(
      aborted,
    );
  });
});

describe("DynamoDB in lists", () => {
  const list = (count: number) =>
    Array.from({ length: count }, (_, n) => `v${n}`).join(", ");

  it("refuses more than 100 values for a key attribute sent in the scan", async () => {
    const { driver, describe, reads } = harness([[]]);
    const error = await driver
      .readTablePage(
        request([{ column: "pk", operator: "in", value: list(101) }]),
      )
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toContain('column "pk" lists 101 values for in');
    expect(describe).toHaveBeenCalledOnce();
    expect(reads()).toEqual([]);
  });

  it("refuses more than 100 values sent as IN, before any read", async () => {
    const { driver, reads } = harness([[]]);
    const error = await driver
      .readTablePage(
        request([{ column: "status", operator: "in", value: list(101) }]),
      )
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(reads()).toEqual([]);
  });

  it("takes any number of values for a list RapiDB compares itself", async () => {
    const { driver, reads } = harness([items(0, 3)]);
    const page = await driver.readTablePage(
      request([{ column: "tags", operator: "in", value: list(150) }]),
    );
    expect(page.rows).toEqual([]);
    for (const command of reads())
      expect(String(command.input.FilterExpression ?? "")).not.toContain("IN");
  });

  it("sends a rendered DynamoDB filter expression of exactly 4096 bytes", async () => {
    const { driver, reads } = harness([[]]);
    const filters: FilterExpression[] = [100, 100, 100, 100, 100, 82].map(
      (count) => ({ column: "status", operator: "in", value: list(count) }),
    );
    filters.push(
      { column: "status", operator: "neq", value: "v" },
      ...Array.from({ length: 3 }, () => ({
        column: "status",
        operator: "eq" as const,
        value: "v",
      })),
    );
    await driver.readTablePage(request(filters));
    expect(reads().length).toBeGreaterThan(0);
    for (const { input } of reads()) {
      expect(Buffer.byteLength(String(input.FilterExpression))).toBe(4096);
    }
  });

  it("refuses filters whose expression passes DynamoDB's 4 KB limit", async () => {
    const { driver, reads } = harness([[]]);
    const filters = Array.from({ length: 6 }, () => ({
      column: "status",
      operator: "in" as const,
      value: list(100),
    }));
    const error = await driver
      .readTablePage(request(filters))
      .catch((caught: unknown) => caught);
    expect(isRequestRefusal(error)).toBe(true);
    expect(String(error)).toMatch(
      /the filters make a DynamoDB expression of \d+ bytes; DynamoDB accepts at most 4096/,
    );
    expect(reads()).toEqual([]);
  });

  it("does not apply the native IN limit to a secondary key filtered after GetItem", async () => {
    const { driver, send, describe } = harness([[]]);
    send.mockImplementation(async (command: Command) => {
      if (command.constructor.name === "DescribeTableCommand") {
        return {
          Table: {
            KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
            AttributeDefinitions: [
              { AttributeName: "pk", AttributeType: "S" },
              { AttributeName: "gsi", AttributeType: "S" },
            ],
            GlobalSecondaryIndexes: [
              {
                IndexName: "gsi-index",
                KeySchema: [{ AttributeName: "gsi", KeyType: "HASH" }],
              },
            ],
          },
        };
      }
      expect(command.constructor.name).toBe("GetItemCommand");
      expect(command.input).not.toHaveProperty("FilterExpression");
      return { Item: marshall({ pk: "key", gsi: "v100" }) };
    });
    describe.mockResolvedValue([columns[0], column("gsi", "text", "string")]);
    const result = await driver.readTablePage({
      ...request(
        [
          { column: "pk", operator: "eq", value: "key" },
          { column: "gsi", operator: "in", value: list(101) },
        ],
        { column: "gsi", direction: "desc" },
      ),
      skipCount: true,
    });
    expect(result.rows).toEqual([{ pk: "key", gsi: "v100" }]);
  });
});
