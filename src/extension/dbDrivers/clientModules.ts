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

// Stable service names, not constructor names (esbuild renames those).
// Includes unmodeled request errors used by MCP. The bundle test checks
// coverage of the SDK's exported subclasses on upgrades.
const dynamoErrorNames = new Set([
  "DynamoDBServiceException",
  "BackupInUseException",
  "BackupNotFoundException",
  "ConditionalCheckFailedException",
  "ContinuousBackupsUnavailableException",
  "DuplicateItemException",
  "ExportConflictException",
  "ExportNotFoundException",
  "GlobalTableAlreadyExistsException",
  "GlobalTableNotFoundException",
  "IdempotentParameterMismatchException",
  "ImportConflictException",
  "ImportNotFoundException",
  "IndexNotFoundException",
  "InternalServerError",
  "InvalidEndpointException",
  "InvalidExportTimeException",
  "InvalidRestoreTimeException",
  "ItemCollectionSizeLimitExceededException",
  "LimitExceededException",
  "PointInTimeRecoveryUnavailableException",
  "PolicyNotFoundException",
  "ProvisionedThroughputExceededException",
  "ReplicaAlreadyExistsException",
  "ReplicaNotFoundException",
  "ReplicatedWriteConflictException",
  "RequestLimitExceeded",
  "ResourceInUseException",
  "ResourceNotFoundException",
  "SerializationException",
  "TableAlreadyExistsException",
  "TableInUseException",
  "TableNotFoundException",
  "ThrottlingException",
  "TransactionCanceledException",
  "TransactionConflictException",
  "TransactionInProgressException",
  "ValidationException",
]);

export function isDynamoDBError(
  value: object,
): value is DynamoDBServiceException {
  // Bypass Smithy's Symbol.hasInstance: its name comparison can even
  // accept an unrelated error named like the minified constructor.
  const prototype = clients.aws?.DynamoDBServiceException.prototype;
  // No DynamoDB query runs before the driver loads our client. Errors that
  // exist before it come from other clients of our SDK (MongoDB's AWS
  // credential providers: SSO, STS, Cognito), which the check below can only
  // tell apart once the client is loaded.
  if (!prototype) return false;
  if (Object.prototype.isPrototypeOf.call(prototype, value)) return true;
  // Other clients of our SDK (SSO and Signin in the credential providers)
  // reuse names such as ResourceNotFoundException.
  const serviceException = Object.getPrototypeOf(prototype) as object;
  if (Object.prototype.isPrototypeOf.call(serviceException, value))
    return false;
  const candidate = value as Partial<DynamoDBServiceException>;
  return (
    (candidate.$fault === "client" || candidate.$fault === "server") &&
    Boolean(candidate.$metadata) &&
    typeof candidate.name === "string" &&
    dynamoErrorNames.has(candidate.name)
  );
}
