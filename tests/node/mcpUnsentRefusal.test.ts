import { describe, expect, it } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import { DynamoDBDriver } from "../../src/extension/dbDrivers/dynamodb";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { isQueryNotSent } from "../../src/extension/dbDrivers/queryErrorOutcome";
import { describeDatabaseReportedError } from "../../src/extension/mcp/mcpErrors";

const config = (type: ConnectionConfig["type"]): ConnectionConfig => ({
  id: `${type}-1`,
  name: type,
  type,
  host: "db.internal.example",
  port: 1,
  awsRegion: "eu-west-1",
});

describe("requests a NoSQL driver refuses before sending", () => {
  it.each([
    [
      "DynamoDB",
      () => new DynamoDBDriver(config("dynamodb")),
      '{"TableName": ',
    ],
    [
      "Elasticsearch",
      () => new ElasticsearchDriver(config("elasticsearch")),
      "FROB /index",
    ],
  ])("%s says what is wrong with the request", async (_engine, create, text) => {
    const error = await create()
      .query(text)
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );

    expect(isQueryNotSent(error)).toBe(true);
    expect(describeDatabaseReportedError(error)?.message).toBe(
      (error as Error).message,
    );
  });
});
