import { Readable } from "node:stream";
import { DynamoDBClient, PutItemCommand } from "@aws-sdk/client-dynamodb";
import { describe, expect, it, vi } from "vitest";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";

// The AWS SDK serializes a request from the action's input shape: a member
// the shape does not have, or a null, is dropped without a word. So a request
// that does not fit the shape at every depth is refused before review and
// before dispatch, and the body sent is the body the review shows.

function fixture() {
  const bodies: unknown[] = [];
  const handle = vi.fn(async (request: { body?: unknown }) => {
    bodies.push(JSON.parse(String(request.body)));
    return {
      response: {
        statusCode: 200,
        headers: { "content-type": "application/x-amz-json-1.0" },
        body: Readable.from([Buffer.from("{}")]),
      },
    };
  });
  const client = new DynamoDBClient({
    region: "us-east-1",
    endpoint: "http://localhost:1",
    maxAttempts: 1,
    credentials: { accessKeyId: "fake", secretAccessKey: "fake" },
    requestHandler: { handle, destroy: vi.fn() },
  });
  const driver = new DynamoDBDriver({
    id: "request-shape",
    name: "Request shape",
    type: "dynamodb",
    awsRegion: "us-east-1",
  });
  Object.assign(driver, { client, connected: true });
  return { driver, handle, bodies };
}

const item = { pk: { S: "a" }, n: { N: "1" } };
const key = { pk: { S: "a" } };

const misspelled: [string, string, Record<string, unknown>][] = [
  [
    "TransactWriteItems Put",
    "TransactItems[0].Put.ConditionExpresion",
    {
      TransactItems: [
        {
          Put: {
            TableName: "t",
            Item: item,
            ConditionExpresion: "attribute_not_exists(pk)",
          },
        },
      ],
    },
  ],
  [
    "TransactWriteItems Update",
    "TransactItems[1].Update.ConditionExpresion",
    {
      TransactItems: [
        { Put: { TableName: "t", Item: item } },
        {
          Update: {
            TableName: "t",
            Key: key,
            UpdateExpression: "SET n = :n",
            ExpressionAttributeValues: { ":n": { N: "2" } },
            ConditionExpresion: "attribute_exists(pk)",
          },
        },
      ],
    },
  ],
  [
    "TransactWriteItems Delete",
    "TransactItems[0].Delete.ConditionExpresion",
    {
      TransactItems: [
        {
          Delete: {
            TableName: "t",
            Key: key,
            ConditionExpresion: "attribute_exists(pk)",
          },
        },
      ],
    },
  ],
  [
    "TransactWriteItems ConditionCheck",
    "TransactItems[1].ConditionCheck.ReturnValues",
    {
      TransactItems: [
        { Put: { TableName: "t", Item: item } },
        {
          ConditionCheck: {
            TableName: "t",
            Key: { pk: { S: "b" } },
            ConditionExpression: "attribute_exists(pk)",
            ReturnValues: "ALL_OLD",
          },
        },
      ],
    },
  ],
  [
    "TransactWriteItems item action",
    "TransactItems[0].Puts",
    {
      TransactItems: [
        {
          Put: { TableName: "t", Item: item },
          Puts: { TableName: "t", Item: item },
        },
      ],
    },
  ],
  [
    "TransactGetItems Get",
    "TransactItems[0].Get.ProjectionExpresion",
    {
      TransactItems: [
        { Get: { TableName: "t", Key: key, ProjectionExpresion: "pk" } },
      ],
    },
  ],
  [
    "BatchWriteItem PutRequest",
    'RequestItems["t"][0].PutRequest.ConditionExpression',
    {
      RequestItems: {
        t: [
          {
            PutRequest: {
              Item: item,
              ConditionExpression: "attribute_not_exists(pk)",
            },
          },
        ],
      },
    },
  ],
  [
    "BatchWriteItem DeleteRequest",
    'RequestItems["t"][0].DeleteRequest.Keys',
    {
      RequestItems: { t: [{ DeleteRequest: { Keys: key } }] },
    },
  ],
  [
    "BatchGetItem KeysAndAttributes",
    'RequestItems["t"].ProjectionExpresion',
    {
      RequestItems: { t: { Keys: [key], ProjectionExpresion: "pk" } },
    },
  ],
  [
    "PutItem Expected",
    'Expected["pk"].Exsts',
    {
      TableName: "t",
      Item: item,
      Expected: { pk: { Exsts: false } },
    },
  ],
  [
    "UpdateItem AttributeUpdates",
    'AttributeUpdates["n"].Acton',
    {
      TableName: "t",
      Key: key,
      AttributeUpdates: { n: { Acton: "DELETE" } },
    },
  ],
  [
    "DeleteItem Expected",
    'Expected["pk"].Valu',
    {
      TableName: "t",
      Key: key,
      Expected: { pk: { Valu: { S: "a" } } },
    },
  ],
  [
    "GetItem AttributeValue",
    'Key["pk"].Str',
    { TableName: "t", Key: { pk: { Str: "a" } }, ProjectionExpression: "pk" },
  ],
  [
    "Query KeyConditions",
    'KeyConditions["pk"].AttributeValueLst',
    {
      TableName: "t",
      KeyConditions: {
        pk: { ComparisonOperator: "EQ", AttributeValueLst: [{ S: "a" }] },
      },
    },
  ],
  [
    "Scan ScanFilter",
    'ScanFilter["n"].ComparisonOperatr',
    {
      TableName: "t",
      ScanFilter: {
        n: { ComparisonOperatr: "EQ", AttributeValueList: [{ N: "1" }] },
      },
    },
  ],
  [
    "nested AttributeValue",
    'Item["m"].M["inner"].L[0].Bool',
    {
      TableName: "t",
      Item: { pk: { S: "a" }, m: { M: { inner: { L: [{ Bool: true }] } } } },
    },
  ],
];

describe("DynamoDB request shape", () => {
  it.each(
    misspelled,
  )("refuses a misspelled member in %s before review and sends nothing", async (_title, path, input) => {
    const text = JSON.stringify(input);
    const pattern = new RegExp(
      `"${path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}".*would drop`,
    );
    expect(() => DynamoDBDriver.describeQueryRequests(text)).toThrow(pattern);
    expect(() => parseNonSqlWrite("dynamodb", text)).toThrow(pattern);
    const { driver, handle } = fixture();
    await expect(driver.query(text)).rejects.toThrow(pattern);
    await expect(
      driver.query(text, undefined, { nativeWriteIntent: true }),
    ).rejects.toThrow(pattern);
    expect(handle).not.toHaveBeenCalled();
  });

  it.each([
    [
      "a null member",
      "TransactItems[0].Put.ConditionExpression",
      /is null/,
      {
        TransactItems: [
          { Put: { TableName: "t", Item: item, ConditionExpression: null } },
        ],
      },
    ],
    [
      "a null map value",
      'ExpressionAttributeNames["#n"]',
      /is null/,
      {
        TableName: "t",
        Item: item,
        ConditionExpression: "attribute_not_exists(#n)",
        ExpressionAttributeNames: { "#n": null },
      },
    ],
    [
      "a null list entry",
      'RequestItems["t"].Keys[1]',
      /is null/,
      { RequestItems: { t: { Keys: [key, null] } } },
    ],
    [
      "an array for a structure",
      "TransactItems[0].Put",
      /must be an object/,
      { TransactItems: [{ Put: [{ TableName: "t", Item: item }] }] },
    ],
    [
      "a string for a list",
      'Item["s"].SS',
      /must be an array/,
      { TableName: "t", Item: { pk: { S: "a" }, s: { SS: "x" } } },
    ],
    [
      "a string for a number",
      "Limit",
      /must be a finite number/,
      { TableName: "t", Limit: "5" },
    ],
    [
      "an empty union",
      'Item["n"]',
      /exactly one AttributeValue member \(S, N, B,/,
      { TableName: "t", Item: { pk: { S: "a" }, n: {} } },
    ],
    [
      "two AttributeValue types",
      'Item["n"]',
      /exactly one AttributeValue member \(S, N, B,/,
      { TableName: "t", Item: { pk: { S: "a" }, n: { S: "1", N: "1" } } },
    ],
    [
      "a number for a string",
      "TableName",
      /must be a string/,
      { TableName: 5, Item: item },
    ],
    [
      "a string for a boolean",
      "ConsistentRead",
      /must be true or false/,
      { TableName: "t", Key: key, ConsistentRead: "true" },
    ],
  ])("refuses %s before review and sends nothing", async (_title, path, reason, input) => {
    const text = JSON.stringify(input);
    const escaped = path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const pattern = new RegExp(`"${escaped}"`);
    expect(() => DynamoDBDriver.describeQueryRequests(text)).toThrow(pattern);
    expect(() => DynamoDBDriver.describeQueryRequests(text)).toThrow(reason);
    const { driver, handle } = fixture();
    await expect(
      driver.query(text, undefined, { nativeWriteIntent: true }),
    ).rejects.toThrow(pattern);
    expect(handle).not.toHaveBeenCalled();
  });

  it.each([
    [
      "TransactWriteItems",
      {
        TransactItems: [
          {
            Put: {
              TableName: "t",
              Item: {
                ...item,
                b: { B: "AAE=" },
                m: { M: { l: { L: [{ BOOL: true }, { NULL: true }] } } },
                ss: { SS: ["x", "y"] },
                bs: { BS: ["AQ=="] },
              },
              ConditionExpression: "attribute_not_exists(#pk)",
              ExpressionAttributeNames: { "#pk": "pk" },
              ReturnValuesOnConditionCheckFailure: "ALL_OLD",
            },
          },
          {
            Update: {
              TableName: "t",
              Key: { pk: { S: "b" } },
              UpdateExpression: "SET n = :n",
              ExpressionAttributeValues: { ":n": { N: "2" } },
            },
          },
          { Delete: { TableName: "t", Key: { pk: { S: "c" } } } },
          {
            ConditionCheck: {
              TableName: "t",
              Key: { pk: { S: "d" } },
              ConditionExpression: "attribute_exists(pk)",
            },
          },
        ],
        ReturnConsumedCapacity: "TOTAL",
        ClientRequestToken: "token-1",
      },
    ],
    [
      "BatchWriteItem",
      {
        RequestItems: {
          t: [
            { PutRequest: { Item: item } },
            { DeleteRequest: { Key: { pk: { S: "b" } } } },
          ],
        },
        ReturnItemCollectionMetrics: "SIZE",
      },
    ],
    [
      "PutItem",
      {
        TableName: "t",
        Item: item,
        Expected: { pk: { Exists: false } },
        ReturnValues: "ALL_OLD",
      },
    ],
    [
      "UpdateItem",
      {
        TableName: "t",
        Key: key,
        AttributeUpdates: { n: { Action: "PUT", Value: { N: "3" } } },
        ReturnValues: "ALL_NEW",
      },
    ],
    [
      "DeleteItem",
      {
        TableName: "t",
        Key: key,
        ConditionExpression: "n = :n",
        ExpressionAttributeValues: { ":n": { N: "1" } },
        ReturnValues: "ALL_OLD",
      },
    ],
  ])("sends the reviewed %s body exactly", async (_title, input) => {
    const text = JSON.stringify(input);
    const parsed = parseNonSqlWrite("dynamodb", text);
    const reviewed = parsed?.operations.items.map((entry) => JSON.parse(entry));
    const { driver, bodies } = fixture();
    await driver.query(text, undefined, { nativeWriteIntent: true });
    expect(bodies).toEqual(reviewed);
  });

  it("adds only the SDK's idempotency token to a TransactWriteItems review without one", async () => {
    const input = {
      TransactItems: [{ Put: { TableName: "t", Item: item } }],
    };
    const text = JSON.stringify(input);
    const reviewed = parseNonSqlWrite("dynamodb", text)?.operations.items.map(
      (entry) => JSON.parse(entry),
    );
    const { driver, bodies } = fixture();
    await driver.query(text, undefined, { nativeWriteIntent: true });
    expect(bodies).toEqual([
      { ...reviewed?.[0], ClientRequestToken: expect.any(String) },
    ]);
  });

  // The SDK builds each map by assignment, so a key named __proto__ sets the
  // map's prototype instead of a member and is not sent: at the top of Item,
  // a PutItem would replace the item without it.
  it("drops a __proto__ map key in the installed SDK (why it is refused)", async () => {
    const { driver, bodies } = fixture();
    const client = (driver as unknown as { client: DynamoDBClient }).client;
    await client.send(
      new PutItemCommand(
        JSON.parse(
          '{"TableName":"t","Item":{"pk":{"S":"a"},"__proto__":{"S":"x"},"m":{"M":{"__proto__":{"S":"y"}}}}}',
        ),
      ),
    );
    expect(bodies).toEqual([
      { TableName: "t", Item: { pk: { S: "a" }, m: { M: {} } } },
    ]);
  });

  it.each([
    [
      "an Item attribute",
      'Item["__proto__"]',
      '{"TableName":"t","Item":{"pk":{"S":"a"},"__proto__":{"S":"kept?"}}}',
    ],
    [
      "a nested M key",
      'Item["m"].M["__proto__"]',
      '{"TableName":"t","Item":{"pk":{"S":"a"},"m":{"M":{"x":{"N":"1"},"__proto__":{"S":"kept?"}}}}}',
    ],
    [
      "an ExpressionAttributeNames key",
      'ExpressionAttributeNames["__proto__"]',
      '{"TableName":"t","Item":{"pk":{"S":"a"}},"ConditionExpression":"attribute_not_exists(pk)","ExpressionAttributeNames":{"__proto__":"pk"}}',
    ],
    [
      "an ExpressionAttributeValues key",
      'ExpressionAttributeValues["__proto__"]',
      '{"TableName":"t","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET n = :n","ExpressionAttributeValues":{":n":{"N":"1"},"__proto__":{"N":"2"}}}',
    ],
    [
      "a Key attribute",
      'Key["__proto__"]',
      '{"TableName":"t","Key":{"pk":{"S":"a"},"__proto__":{"S":"b"}},"ReturnValues":"ALL_OLD"}',
    ],
    [
      "a RequestItems table",
      'RequestItems["__proto__"]',
      '{"RequestItems":{"__proto__":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}',
    ],
    [
      "a structure member",
      "TransactItems[0].Put.__proto__",
      '{"TransactItems":[{"Put":{"TableName":"t","Item":{"pk":{"S":"a"}},"__proto__":{"ConditionExpression":"attribute_not_exists(pk)"}}}]}',
    ],
  ])("refuses a key named __proto__ in %s before review and sends nothing", async (_title, path, text) => {
    const escaped = path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const pattern = new RegExp(`"${escaped}"`);
    expect(() => DynamoDBDriver.describeQueryRequests(text)).toThrow(pattern);
    expect(() => parseNonSqlWrite("dynamodb", text)).toThrow(pattern);
    const { driver, handle } = fixture();
    await expect(
      driver.query(text, undefined, { nativeWriteIntent: true }),
    ).rejects.toThrow(pattern);
    await expect(driver.query(text)).rejects.toThrow(pattern);
    expect(handle).not.toHaveBeenCalled();
  });

  it.each([
    [
      "GetItem",
      {
        TableName: "t",
        Key: key,
        ProjectionExpression: "#p",
        ExpressionAttributeNames: { "#p": "pk" },
        ConsistentRead: true,
      },
    ],
    [
      "BatchGetItem",
      {
        RequestItems: {
          t: { Keys: [key], ProjectionExpression: "pk", ConsistentRead: true },
        },
      },
    ],
    [
      "TransactGetItems",
      {
        TransactItems: [{ Get: { TableName: "t", Key: key } }],
        ReturnConsumedCapacity: "NONE",
      },
    ],
    [
      "Query",
      {
        TableName: "t",
        KeyConditionExpression: "pk = :pk",
        ExpressionAttributeValues: { ":pk": { S: "a" } },
        ScanIndexForward: false,
        Limit: 5,
      },
    ],
    [
      "Scan",
      {
        TableName: "t",
        ScanFilter: {
          n: { ComparisonOperator: "EQ", AttributeValueList: [{ N: "1" }] },
        },
        Limit: 5,
      },
    ],
  ])("sends the described %s body exactly", async (_title, input) => {
    const text = JSON.stringify(input);
    const { inputs } = DynamoDBDriver.describeQueryRequests(text);
    const { driver, bodies } = fixture();
    await driver.query(text);
    expect(bodies).toEqual(inputs);
  });
});
