import { describe, expect, it } from "vitest";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";

// Half of a UTF-16 surrogate pair written as an escape is no character: the
// review would show the escape while the database stores U+FFFD, keeps it or
// refuses it. execute_write refuses it before the review, as it does when the
// statement text itself holds one.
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
    ["a document value", 'PUT /idx/_doc/1\n{"a":"x\\ud800"}', "D800"],
    ["a field name", 'PUT /idx/_doc/1\n{"\\udc00":1}', "DC00"],
    [
      "a nested value",
      'POST /idx/_update/1\n{"doc":{"a":["\\uDBFF"]}}',
      "DBFF",
    ],
    [
      "a search body",
      'POST /idx/_search\n{"query":{"term":{"a":"\\ud800"}}}',
      "D800",
    ],
    [
      "a later request of a script",
      'PUT /idx/_doc/1\n{"a":1}\nPUT /idx/_doc/2\n{"a":"\\ude00"}',
      "DE00",
    ],
  ])("refuses Elasticsearch %s", (_label, statement, code) => {
    const message = refusal("elasticsearch", statement);
    expect(message).toMatch(REFUSAL);
    expect(message).toContain(`U+${code}`);
  });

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

  it.each([
    ["elasticsearch", 'PUT /idx/_doc/1\n{"\\ud83d\\ude00":"\\ud83d\\ude00"}'],
    ["dynamodb", '{"TableName":"T","Item":{"pk":{"S":"\\ud83d\\ude00"}}}'],
    // A backslash followed by "ud800" is text, not an escape.
    ["elasticsearch", 'PUT /idx/_doc/1\n{"a":"\\\\ud800"}'],
    ["dynamodb", '{"TableName":"T","Item":{"pk":{"S":"\\\\ud800"}}}'],
  ] as const)("keeps a whole character or a backslash on %s", (engine, statement) => {
    expect(refusal(engine, statement)).toBeUndefined();
  });
});
