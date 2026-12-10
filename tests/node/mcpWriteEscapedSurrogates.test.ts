import { describe, expect, it } from "vitest";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";

const REFUSAL =
  /"statement" contains U\+(D[89A-F][0-9A-F]{2}) \(written as an escape\), half of a UTF-16 surrogate pair without its other half\..*Nothing ran/s;

const refusal = (
  engine: "elasticsearch" | "dynamodb" | "mongodb",
  text: string,
) => {
  try {
    parseNonSqlWrite(engine, text);
  } catch (error) {
    return (error as Error).message;
  }
  return undefined;
};

describe("escaped lone surrogates in execute_write", () => {
  it.each([
    [
      "an attribute value",
      '{"TableName":"T","Item":{"pk":{"S":"\\ud800"}}}',
      "D800",
    ],
    [
      "an attribute name",
      '{"TableName":"T","Item":{"pk":{"S":"a"},"\\udc00":{"S":"y"}}}',
      "DC00",
    ],
    [
      "an expression value",
      '{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET v = :v","ExpressionAttributeValues":{":v":{"L":[{"S":"\\ud83d"}]}}}',
      "D83D",
    ],
    [
      "a later request of a script",
      '{"TableName":"T","Item":{"pk":{"S":"a"}}}\n{"TableName":"T","Item":{"pk":{"S":"\\udfff"}}}',
      "DFFF",
    ],
  ])("refuses DynamoDB %s", (_label, statement, code) => {
    const message = refusal("dynamodb", statement);
    expect(message).toMatch(REFUSAL);
    expect(message).toContain(`U+${code}`);
  });

  it("refuses MongoDB shell string escapes the same way", () => {
    expect(refusal("mongodb", 'db.c.insertOne({a: "\\ud800"})')).toMatch(
      REFUSAL,
    );
    expect(refusal("mongodb", "db.c.insertOne({'\\uDC00': 1})")).toMatch(
      REFUSAL,
    );
  });

  it("refuses Redis escapes in its own parser", () => {
    expect(() => parseNonSqlWrite("redis", 'SET k "\\ud800"')).toThrow(
      /invalid Unicode/,
    );
    expect(() =>
      parseNonSqlWrite("redis", 'SET k "\\ud83d\\ude00"'),
    ).not.toThrow();
  });
});
