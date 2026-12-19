import type { DynamoDBServiceException } from "@aws-sdk/client-dynamodb";

// Import clients through ./clients/* so the classifier sees the exact
// constructors used by the driver, without loading unrelated clients.
export const clients: Partial<{
  aws: typeof import("@aws-sdk/client-dynamodb");
  elastic: typeof import("@elastic/elasticsearch");
  mongo: typeof import("mongodb");
  pg: typeof import("pg");
  redisClient: typeof import("redis");
}> = {};

export function isInstance<T>(
  value: unknown,
  ctor: (abstract new (...args: never[]) => T) | undefined,
): value is T {
  return ctor !== undefined && value instanceof ctor;
}

export function isDynamoDBError(
  value: object,
): value is DynamoDBServiceException {
  // Smithy's Symbol.hasInstance also accepts foreign exceptions with $fault
  // and $metadata. Let the SDK decide those even before our first AWS client.
  if (!clients.aws && "$fault" in value) {
    clients.aws = require("@aws-sdk/client-dynamodb");
  }
  return isInstance(value, clients.aws?.DynamoDBServiceException);
}
