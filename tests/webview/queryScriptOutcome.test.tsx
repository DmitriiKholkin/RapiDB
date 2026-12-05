import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { QueryModeTableGrid } from "../../src/webview/components/table/grid/QueryModeTableGrid";
import { type QueryResult, useQueryStore } from "../../src/webview/store";
import { oracleInterruptedHarness } from "../helpers/sqlInterruptedWriteHarness";

const committedSummary =
  "MySQL/MariaDB stopped after 1 of 2 statements completed. Earlier work was committed.";

function failedScript(extra: Partial<QueryResult> = {}): QueryResult {
  return {
    columns: [],
    columnMeta: [],
    rows: [],
    rowCount: 1,
    affectedRows: 1,
    executionTimeMs: 4,
    error: "Duplicate entry '1' for key 'hk.PRIMARY'",
    failedStatement: { number: 2, of: 2 },
    writeReport: { status: "partial", summary: committedSummary },
    ...extra,
  };
}

describe("Query Editor script outcome after a failed statement", () => {
  it("says what earlier statements of the script did", () => {
    // Store normalization must keep the driver's outcome fields.
    useQueryStore.getState().setResult(failedScript());
    render(
      <QueryModeTableGrid
        status="error"
        result={useQueryStore.getState().result}
      />,
    );
    expect(screen.getByText(/Duplicate entry/)).toBeTruthy();
    expect(screen.getByText(committedSummary)).toBeTruthy();
  });

  it("keeps the outcome beside result sets received before the error", () => {
    const set = {
      id: "result-1",
      columns: ["n"],
      columnMeta: [],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
    };
    useQueryStore.getState().setResult(
      failedScript({
        columns: set.columns,
        rows: set.rows,
        resultSets: [set],
      }),
    );
    render(
      <QueryModeTableGrid
        status="error"
        result={useQueryStore.getState().result}
      />,
    );
    expect(screen.getByRole("alert").textContent).toContain(committedSummary);
    expect(screen.getByRole("alert").textContent).not.toContain(
      "Remaining statements may not have run",
    );
  });

  it("uses a neutral heading for a cancelled read with a known outcome", () => {
    const message =
      "[RapiDB] Query cancelled. It only read data, so it changed nothing.";
    useQueryStore.getState().setError(message, { cancelledRead: true });
    render(
      <QueryModeTableGrid
        status="error"
        result={useQueryStore.getState().result}
      />,
    );
    expect(screen.getByRole("status").textContent).toContain(message);
    expect(screen.getByText("Cancelled")).toBeTruthy();
    expect(screen.queryByText("Error")).toBeNull();
  });

  it("shows the Oracle closing COMMIT failure once and says all statements ran", async () => {
    const { driver, connection } = oracleInterruptedHarness();
    connection.commit.mockRejectedValueOnce(
      Object.assign(new Error("ORA-02091: transaction rolled back"), {
        code: "ORA-02091",
        errorNum: 2091,
      }),
    );
    const reply = await driver.query("INSERT INTO hk_t VALUES (1)");
    const set = {
      id: "result-1",
      columns: ["n"],
      columnMeta: [],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
    };
    useQueryStore.getState().setResult(
      failedScript({
        columns: set.columns,
        rows: set.rows,
        resultSets: [set],
        failedStatement: undefined,
        closingCommitFailed: reply.closingCommitFailed,
        error: reply.error,
        writeReport: reply.writeReport,
      }),
    );
    render(
      <QueryModeTableGrid
        status="error"
        result={useQueryStore.getState().result}
      />,
    );
    const alert = screen.getByRole("alert").textContent;
    expect(alert).toContain("Closing COMMIT failed");
    expect(alert?.match(/closing COMMIT failed/gi)).toHaveLength(1);
    expect(alert).toContain("All statements ran.");
    expect(alert).not.toContain("Remaining statements may not have run");
    expect(screen.getByRole("table")).toBeTruthy();
  });

  it("keeps rows and identifies a failed closing SQLite savepoint release", () => {
    const set = {
      id: "result-1",
      columns: ["parent_id"],
      columnMeta: [],
      rows: [{ __col_0: 1 }],
      rowCount: 1,
    };
    useQueryStore.getState().setResult(
      failedScript({
        columns: set.columns,
        rows: set.rows,
        resultSets: [set],
        failedStatement: undefined,
        closingReleaseFailed: true,
        batchRolledBack: true,
        error:
          "FOREIGN KEY constraint failed SQLite rolled back the whole script: none of its statements were kept.",
        writeReport: undefined,
      }),
    );
    render(
      <QueryModeTableGrid
        status="error"
        result={useQueryStore.getState().result}
      />,
    );
    const alert = screen.getByRole("alert");
    expect(alert.textContent).toContain("Closing SAVEPOINT release failed");
    expect(alert.textContent).toContain("All statements ran.");
    expect(alert.textContent).not.toMatch(
      /statement error|remaining statements may not have run/i,
    );
    expect(screen.getByRole("table")).toBeTruthy();
  });

  it("ignores malformed outcome fields on a reply with rows", () => {
    useQueryStore.getState().setResult({
      ...failedScript({ columns: ["n"], rows: [{ __col_0: 1 }] }),
      failedStatement: { number: 5, of: 2 },
      writeReport: { status: "partial" },
      batchRolledBack: "true",
      closingCommitFailed: "true",
      closingReleaseFailed: "true",
    } as unknown as QueryResult);
    const { result } = useQueryStore.getState();
    render(<QueryModeTableGrid status="error" result={result} />);
    expect(screen.getByRole("alert").textContent).toContain("Duplicate entry");
    expect(screen.queryByText(/Statement 5 of 2/)).toBeNull();
    expect(result?.writeReport).toBeUndefined();
    expect(result?.batchRolledBack).toBeUndefined();
    expect(result).not.toHaveProperty("closingCommitFailed");
    expect(result).not.toHaveProperty("closingReleaseFailed");
  });

  it("names the failing statement when the driver has no write report", () => {
    render(
      <QueryModeTableGrid
        status="error"
        result={failedScript({
          writeReport: undefined,
          failedStatement: { number: 3, of: 4 },
        })}
      />,
    );
    expect(
      screen.getByText(
        "Statement 3 of 4 failed. Statements 1–2 ran before it; changes they made may already be committed.",
      ),
    ).toBeTruthy();
  });

  it("says when only one statement ran before the failure", () => {
    render(
      <QueryModeTableGrid
        status="error"
        result={failedScript({ writeReport: undefined })}
      />,
    );
    expect(
      screen.getByText(
        "Statement 2 of 2 failed. Statement 1 ran before it; changes it made may already be committed.",
      ),
    ).toBeTruthy();
  });

  it("does not suggest commits when the database rolled the script back", () => {
    useQueryStore.getState().setError("relation does not exist", {
      failedStatement: { number: 3, of: 3 },
      batchRolledBack: true,
    });
    render(
      <QueryModeTableGrid
        status="error"
        result={useQueryStore.getState().result}
      />,
    );
    expect(screen.getByText("Statement 3 of 3 failed.")).toBeTruthy();
    expect(screen.queryByText(/may already be committed/)).toBeNull();
  });

  it("names a failing first statement without claiming earlier work", () => {
    render(
      <QueryModeTableGrid
        status="error"
        result={failedScript({
          writeReport: undefined,
          failedStatement: { number: 1, of: 3 },
        })}
      />,
    );
    expect(screen.getByText("Statement 1 of 3 failed.")).toBeTruthy();
  });

  it("suggests a row limit in any engine's words when the display is cut", () => {
    render(
      <QueryModeTableGrid
        status="success"
        result={{
          columns: ["n"],
          columnMeta: [],
          rows: [{ __col_0: 1 }],
          rowCount: 1,
          truncated: true,
          truncatedAt: 1,
          executionTimeMs: 1,
        }}
      />,
    );
    const hint = screen.getByText(/returned more data/).textContent ?? "";
    // MongoDB, Redis and the SQL dialects limit rows differently.
    expect(hint).toContain("Add a row limit to your query");
    expect(hint).not.toMatch(/\bLIMIT\b|\bTOP\b|FETCH FIRST/);
  });

  it("adds nothing for a single statement", () => {
    render(
      <QueryModeTableGrid
        status="error"
        result={failedScript({
          writeReport: undefined,
          failedStatement: { number: 1, of: 1 },
        })}
      />,
    );
    expect(screen.queryByText(/Statement 1 of 1/)).toBeNull();
  });
});
