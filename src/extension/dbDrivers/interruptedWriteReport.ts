import type { QueryResult, QueryWriteReport } from "./types";

export function interruptedAfterCommitReport(options: {
  engine: string;
  unit: "statement" | "batch";
  completed: number;
  total?: number;
  interrupted?: string;
  committed: string;
  remark?: string;
}): QueryWriteReport {
  const { engine, unit, completed, total } = options;
  const number = completed + 1;
  const interrupted = options.interrupted ?? `${unit} ${number}`;
  const units = unit === "batch" ? "batches" : "statements";
  return {
    status: "partial",
    summary: `${engine} stopped after ${completed}${total === undefined ? "" : ` of ${total}`} ${units} completed, without an answer for ${interrupted}: the connection was lost, or the request timed out or was cancelled. ${options.committed} Whether ${interrupted} took effect is unknown, and so is the number of rows the script changed; work that was not committed when the session ended is rolled back.${options.remark ? ` ${options.remark}` : ""}`,
    counts:
      unit === "statement"
        ? { completedStatements: completed }
        : { completedBatches: completed },
    ...(unit === "statement" && options.interrupted === undefined
      ? { statements: [{ statement: number, status: "unknown" as const }] }
      : {}),
  };
}

const interruptedResults = new WeakSet<object>();

export function markInterruptedAfterCommit<T extends object>(result: T): T {
  interruptedResults.add(result);
  return result;
}

export function isInterruptedAfterCommit(result: unknown): boolean {
  return (
    typeof result === "object" &&
    result !== null &&
    interruptedResults.has(result)
  );
}

export function interruptedAfterCommitFields(
  report: QueryWriteReport,
  failedStatement?: { number: number; of: number },
): Pick<
  QueryResult,
  "affectedRows" | "affectedRowsUnknown" | "writeReport" | "failedStatement"
> {
  return {
    affectedRows: undefined,
    affectedRowsUnknown: true,
    writeReport: report,
    ...(failedStatement ? { failedStatement } : {}),
  };
}
