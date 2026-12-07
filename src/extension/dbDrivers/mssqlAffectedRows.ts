export interface MssqlCompletionCount {
  count: number;
  closesRecordset: boolean;
  command: "dml" | "nonDml" | "unknown";
}

export class MssqlAffectedRows {
  private total = 0;
  private ambiguous = false;
  private unresolvedInProcCount = false;

  complete(
    event: "done" | "doneInProc" | "doneProc",
    pending?: MssqlCompletionCount,
  ): void {
    if (pending && pending.command === "unknown" && pending.count > 0) {
      this.ambiguous = true;
    }
    if (event === "doneProc") {
      this.ambiguous = true;
      this.unresolvedInProcCount = false;
    } else if (event === "doneInProc") {
      if (pending && pending.command === "dml")
        this.unresolvedInProcCount = true;
    } else {
      if (pending && pending.command === "dml") this.total += pending.count;
      if (pending) this.unresolvedInProcCount = false;
      else if (this.unresolvedInProcCount) this.ambiguous = true;
    }
  }

  get value(): number | undefined {
    return this.ambiguous || this.unresolvedInProcCount
      ? undefined
      : this.total;
  }
}
