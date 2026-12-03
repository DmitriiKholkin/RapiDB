import type { QueryResult, QueryWriteReport } from "./types";

/**
 * What a write did when its run stopped without the database's answer for a
 * request (the connection was lost, the request timed out or was cancelled,
 * the server ended the session) after the engine had confirmed that earlier
 * work was committed: that work stays, so some of the write took effect
 * ("partial"). What the interrupted request did is not known, nor is the
 * total of rows changed. Kept free of driver imports, and quotes no error
 * text: the error of a lost connection can describe the server.
 */
export function interruptedAfterCommitReport(options: {
  /** The engine as named to the user ("Oracle"). */
  engine: string;
  /** The parts the script was sent in, each a request of its own. */
  unit: "statement" | "batch";
  /** The parts the engine completed before the interruption. */
  completed: number;
  /** How many parts the script has, where known. */
  total?: number;
  /**
   * The request that got no answer, where it is not part `completed + 1`
   * (Oracle's closing COMMIT, after every statement).
   */
  interrupted?: string;
  /** Which commit the engine confirmed: one sentence. */
  committed: string;
  /** Engine-specific remark, appended. */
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

/**
 * Marks a result that reports such an interruption, for a driver whose
 * later checks would otherwise replace it with the cancellation's error.
 */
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

/**
 * The fields of a result that reports such an interruption: no total of
 * rows (the interrupted request's rows are not known), the report, and the
 * statement that got no answer. The caller adds the error text, and must
 * not mark it as one the database reported.
 */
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
