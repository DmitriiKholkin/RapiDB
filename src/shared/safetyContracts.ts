export interface QueryLimitPolicy {
  hardCap: number;
}

export const QUERY_LIMIT_POLICY: QueryLimitPolicy = Object.freeze({
  hardCap: 10000,
});

export type OperationCancellationReason =
  | "timeout"
  | "superseded"
  | "manual"
  | "lifecycle_shutdown"
  | "late_settlement_after_timeout";

export interface OperationCancellationContext {
  reason: OperationCancellationReason;
  operationName: string;
  connectionId?: string;
  requestToken?: number;
  supersededByRequestToken?: number;
  timeoutKind?: "connection" | "dbOperation";
}

export interface QueryExecutionCancellationHandle {
  requestToken: number;
  connectionId: string;
  operationName: string;
  supportsCancellation: boolean;
  cancel(context: OperationCancellationContext): Promise<void>;
}

export interface ElasticsearchReadBudget {
  hardCap: number;
}

export const ELASTICSEARCH_READ_BUDGET: ElasticsearchReadBudget = Object.freeze(
  {
    hardCap: 10000,
  },
);

export interface RedisReadBudget {
  maxScanKeys: number;
  maxScanIterations: number;
  maxValueReads: number;
  parallelValueReads: number;
  maxValueEntries: number;
  maxValueBytes: number;
  maxTotalValueBytes: number;
}

export const REDIS_PAGED_COLLECTION_BYTES = 256 * 1024;

export const REDIS_READ_BUDGET: RedisReadBudget = Object.freeze({
  maxScanKeys: 5000,
  maxScanIterations: 5000,
  maxValueReads: 2000,
  parallelValueReads: 24,
  maxValueEntries: 1000,
  maxValueBytes: 4 * 1024 * 1024,
  maxTotalValueBytes: 64 * 1024 * 1024,
});
