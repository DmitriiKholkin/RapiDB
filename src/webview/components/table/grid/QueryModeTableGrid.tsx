import type { SortingState } from "@tanstack/react-table";
import { useEffect, useMemo, useState } from "react";
import { QUERY_LIMIT_POLICY } from "../../../../shared/safetyContracts";
import type { QueryResultExportPayload } from "../../../../shared/webviewContracts";
import {
  hasQueryResultDetails,
  type QueryResult,
  type QueryStatus,
} from "../../../store";
import { QUERY_RESULTS_TOOLBAR_HEIGHT } from "../../../utils/layout";
import { postMessage } from "../../../utils/messaging";
import { queryRunShortcutLabel } from "../../../utils/platform";
import { Icon } from "../../Icon";
import { TableExportActions } from "../TableExportActions";
import { tableButtonStyle } from "../tableViewHelpers";
import {
  QueryEmptyState,
  QueryResultsGrid,
  QuerySpinner,
} from "./QueryResultsGrid";

function formatRowCount(count: number): string {
  return `${count.toLocaleString()} row${count === 1 ? "" : "s"}`;
}

function formatAffectedRows(result: QueryResult): string | undefined {
  const completedOnly =
    result.error !== undefined &&
    result.rowCountKind === "returned" &&
    result.affectedRows !== undefined;
  if (result.affectedRowsUnknown && !completedOnly)
    return "Affected row count unavailable";
  const count = result.affectedRows;
  if (count === undefined) return undefined;
  const inCompleted =
    result.error && result.rowCountKind === "returned"
      ? " in completed requests"
      : "";
  if (result.affectedRowsKind === "processed-writes") {
    return `${count.toLocaleString()} write request${count === 1 ? "" : "s"} processed${inCompleted}`;
  }
  return `${formatRowCount(count)} affected${inCompleted}`;
}

function scriptOutcomeNote(result: QueryResult | null): string | undefined {
  if (!result?.error) return undefined;
  const summary = result.writeReport?.summary;
  if (typeof summary === "string" && summary.trim()) return summary;
  const failed = result.failedStatement;
  if (!failed || failed.of <= 1) return undefined;
  const head = `Statement ${failed.number} of ${failed.of} failed.`;
  const ran = failed.number - 1;
  if (ran < 1 || result.batchRolledBack === true) return head;
  return ran === 1
    ? `${head} Statement 1 ran before it; changes it made may already be committed.`
    : `${head} Statements 1–${ran} ran before it; changes they made may already be committed.`;
}

export function QueryModeTableGrid({
  status,
  result,
}: {
  status: QueryStatus;
  result: QueryResult | null;
}) {
  const [columnOrder, setColumnOrder] = useState<string[]>([]);
  const [sorting, setSorting] = useState<SortingState>([]);
  const [columnSizing, setColumnSizing] = useState<Record<string, number>>({});
  const [activeSetSelection, setActiveSetSelection] = useState<{
    result: QueryResult | null;
    index: number;
  }>({ result, index: 0 });
  const activeResultSetIndex =
    activeSetSelection.result === result ? activeSetSelection.index : 0;
  const resultSets = result?.resultSets ?? [];
  const selectedResultSet = resultSets[activeResultSetIndex] ?? resultSets[0];
  const selectedResultSetIndex = selectedResultSet
    ? resultSets.indexOf(selectedResultSet)
    : 0;
  const displayedColumns = selectedResultSet?.columns ?? result?.columns;
  const displayedResult = useMemo(
    () =>
      selectedResultSet && result
        ? {
            ...result,
            ...selectedResultSet,
            columnMeta: selectedResultSet.columnMeta ?? [],
            resultSets: undefined,
          }
        : result,
    [result, selectedResultSet],
  );

  useEffect(() => {
    if (displayedColumns) {
      setColumnOrder(displayedColumns.map((_, i) => `__col_${i}`));
      setSorting([]);
      setColumnSizing({});
    }
  }, [displayedColumns]);

  if (status === "idle") {
    return (
      <QueryEmptyState
        icon="run"
        primary="Run a query to see results"
        secondary={`${queryRunShortcutLabel()} or F5`}
      />
    );
  }

  if (status === "running") {
    return (
      <div
        style={{
          display: "flex",
          alignItems: "center",
          gap: 8,
          padding: "12px 16px",
          opacity: 0.7,
          fontSize: 13,
        }}
      >
        <QuerySpinner /> Executing…
      </div>
    );
  }

  const hasPartialResult = result && hasQueryResultDetails(result);
  const outcomeNote = scriptOutcomeNote(result);
  const failure = result?.failedStatement;
  const statementNumber =
    failure && failure.of > 1 && result?.writeReport?.summary
      ? `Statement ${failure.number} of ${failure.of}`
      : undefined;
  const statementNote =
    statementNumber &&
    !`${result?.error} ${outcomeNote}`
      .toLowerCase()
      .includes(statementNumber.toLowerCase())
      ? `${statementNumber} failed.`
      : undefined;
  const cancelledRead = result?.cancelledRead === true;
  const errorStyle = cancelledRead
    ? {
        background: "var(--vscode-editor-background)",
        border: "1px solid var(--vscode-panel-border)",
        color: "var(--vscode-editor-foreground)",
      }
    : {
        background:
          "var(--vscode-inputValidation-errorBackground, rgba(200,50,50,0.15))",
        border:
          "1px solid var(--vscode-inputValidation-errorBorder, rgba(200,50,50,0.5))",
        color: "var(--vscode-errorForeground)",
      };
  const closingError = result?.closingCommitFailed
    ? "Closing COMMIT failed"
    : result?.closingReleaseFailed
      ? "Closing SAVEPOINT release failed"
      : undefined;
  if ((status === "error" || result?.error) && !hasPartialResult) {
    return (
      <div
        role={cancelledRead ? "status" : undefined}
        style={{
          margin: 10,
          padding: "10px 14px",
          borderRadius: 3,
          fontSize: 13,
          ...errorStyle,
          fontFamily: "var(--vscode-editor-font-family, monospace)",
          whiteSpace: "pre-wrap",
          wordBreak: "break-word",
        }}
      >
        <div style={{ fontWeight: 600, marginBottom: 4 }}>
          {cancelledRead ? "Cancelled" : (closingError ?? "Error")}
        </div>
        {closingError && <div>All statements ran.</div>}
        <div style={{ opacity: 0.9 }}>{result?.error}</div>
        {statementNote && <div>{statementNote}</div>}
        {outcomeNote && (
          <div style={{ marginTop: 6, opacity: 0.9 }}>{outcomeNote}</div>
        )}
      </div>
    );
  }

  const responseMetadata = result?.responseMetadata ?? [];
  const hasResponseMetadata = responseMetadata.length > 0;
  const responseWarnings = responseMetadata.flatMap(({ warning }) =>
    typeof warning === "string" ? [warning] : [],
  );
  const warnings = [...(result?.warnings ?? []), ...responseWarnings];
  const rowCountIsReturned = result?.rowCountKind === "returned";
  const affectedRowsText = result ? formatAffectedRows(result) : undefined;
  if (
    !result ||
    !displayedResult ||
    (displayedResult?.columns.length === 0 &&
      !hasResponseMetadata &&
      warnings.length === 0 &&
      resultSets.length === 0 &&
      !result.resultSetsTruncated &&
      !result.error)
  ) {
    return (
      <QueryEmptyState
        icon="pass"
        primary="Query executed successfully"
        secondary={`${affectedRowsText ?? `${formatRowCount(result?.rowCount ?? 0)} ${rowCountIsReturned ? "returned" : "affected"}`} · ${result?.executionTimeMs ?? 0} ms`}
      />
    );
  }

  const { rowCount, executionTimeMs, truncated, truncatedAt } = displayedResult;
  const truncatedCount = truncatedAt ?? rowCount;
  const cutAtHardCap = truncatedCount >= QUERY_LIMIT_POLICY.hardCap;
  const returnedRowsText = rowCountIsReturned
    ? truncated
      ? `${truncatedCount.toLocaleString()} of ${formatRowCount(rowCount)} returned (display truncated)`
      : `${formatRowCount(rowCount)} returned`
    : truncated
      ? `${truncatedCount.toLocaleString()} rows (truncated — query returned more)`
      : formatRowCount(rowCount);

  return (
    <div
      style={{
        display: "flex",
        flexDirection: "column",
        height: "100%",
        overflow: "auto",
        position: "relative",
      }}
    >
      {resultSets.length > 1 && (
        <div
          role="tablist"
          aria-label="Query result sets"
          style={{
            display: "flex",
            flexShrink: 0,
            overflowX: "auto",
            gap: 4,
            padding: "6px 10px",
            borderBottom: "1px solid var(--vscode-panel-border)",
          }}
        >
          {resultSets.map((resultSet, index) => (
            <button
              key={resultSet.id}
              type="button"
              role="tab"
              aria-selected={selectedResultSetIndex === index}
              onClick={() => setActiveSetSelection({ result, index })}
              style={{
                ...tableButtonStyle(
                  selectedResultSetIndex === index ? "primary" : "ghost",
                ),
                height: 24,
                flexShrink: 0,
                padding: "0 8px",
                fontSize: 11,
              }}
            >
              {`Result ${index + 1} (${resultSet.partial ? "partial, " : ""}${resultSet.rowCount.toLocaleString()})`}
            </button>
          ))}
        </div>
      )}
      <section
        tabIndex={
          result.error ||
          warnings.length ||
          result.resultSetsTruncated ||
          truncated ||
          hasResponseMetadata
            ? 0
            : undefined
        }
        aria-label="Query result notices"
        style={{
          flexShrink: 1,
          minHeight: result.error ? 24 : 0,
          overflow: "auto",
        }}
      >
        {result.error && (
          <div
            role={cancelledRead ? "status" : "alert"}
            style={{
              margin: "8px 10px",
              padding: "8px 12px",
              borderRadius: 3,
              fontSize: 12,
              ...errorStyle,
              fontFamily: "var(--vscode-editor-font-family, monospace)",
              whiteSpace: "pre-wrap",
              wordBreak: "break-word",
            }}
          >
            <div style={{ fontWeight: 600, marginBottom: 4 }}>
              {cancelledRead
                ? "Cancelled"
                : (closingError ?? "Statement error")}
            </div>
            <div>{result.error}</div>
            {statementNote && <div>{statementNote}</div>}
            {outcomeNote && <div style={{ marginTop: 4 }}>{outcomeNote}</div>}
            {(closingError || resultSets.length > 0) && (
              <div style={{ marginTop: 4, opacity: 0.8 }}>
                {closingError
                  ? `All statements ran.${resultSets.length > 0 ? " The result sets are shown below." : ""}`
                  : "Result sets are shown below."}
                {resultSets.some((resultSet) => resultSet.partial) && (
                  <>
                    {" "}
                    Result sets marked partial may contain only rows received
                    before the error.
                  </>
                )}
              </div>
            )}
          </div>
        )}
        {!result.error && warnings.length > 0 && (
          <div
            role="status"
            style={{
              padding: "6px 12px",
              fontSize: 12,
              color: "var(--vscode-editorWarning-foreground, #CCA700)",
            }}
          >
            {result.warnings?.length ? <strong>Query warning: </strong> : null}
            {warnings.join(" ")}
          </div>
        )}
        {result.resultSetsTruncated && (
          <div
            role="status"
            style={{
              margin: "8px 10px",
              padding: "8px 12px",
              borderRadius: 3,
              fontSize: 12,
              background:
                "var(--vscode-editorInfo-background, rgba(50,100,180,0.12))",
              border:
                "1px solid var(--vscode-editorInfo-border, rgba(50,100,180,0.4))",
              color: "var(--vscode-editor-foreground)",
            }}
          >
            Some result sets were omitted because the query exceeded a result
            display limit.
          </div>
        )}
        {truncated && (
          <div
            style={{
              display: "flex",
              alignItems: "center",
              gap: 8,
              padding: "6px 12px",
              fontSize: 12,
              background:
                "var(--vscode-inputValidation-warningBackground, rgba(180,120,0,0.15))",
              borderBottom:
                "1px solid var(--vscode-inputValidation-warningBorder, rgba(180,120,0,0.4))",
              color: "var(--vscode-editorWarning-foreground, #CCA700)",
            }}
          >
            <Icon
              name="warning"
              size={12}
              style={{ opacity: 0.8, flexShrink: 0 }}
            />
            {displayedResult.truncatedBySize ? (
              <span>
                Display stopped at{" "}
                <strong>{formatRowCount(truncatedCount)}</strong> because a
                value or the combined result exceeded RapiDB&apos;s result-size
                budget. Select fewer columns or smaller values. Exporting this
                result set only exports displayed rows.
              </span>
            ) : result?.truncatedAtDefaultLimit ? (
              <span>
                Result limited to{" "}
                <strong>{formatRowCount(truncatedCount)}</strong>: a query
                without .limit(n) shows only its first documents. Add .limit(n)
                to the query to show more, up to{" "}
                <em>RapiDB: Query Row Limit</em>.
              </span>
            ) : rowCountIsReturned && cutAtHardCap ? (
              <span>
                Result limited to{" "}
                <strong>{formatRowCount(truncatedCount)}</strong>, the most the
                query editor shows. Narrow the query to see other rows.
              </span>
            ) : rowCountIsReturned ? (
              <span>
                Result limited to{" "}
                <strong>{formatRowCount(truncatedCount)}</strong>. Increase{" "}
                <em>RapiDB: Query Row Limit</em> in settings to show more.
              </span>
            ) : cutAtHardCap ? (
              <span>
                Result limited to{" "}
                <strong>{truncatedCount.toLocaleString()}</strong> rows, the
                most the query editor shows. The query returned more data. Add a
                row limit to your query.
              </span>
            ) : (
              <span>
                Result limited to{" "}
                <strong>{truncatedCount.toLocaleString()}</strong> rows. The
                query returned more data. Add a row limit to your query or
                increase <em>RapiDB: Query Row Limit</em> in settings.
              </span>
            )}
          </div>
        )}

        {hasResponseMetadata && (
          <section
            aria-label="Response metadata"
            style={{
              maxHeight: 180,
              overflow: "auto",
              padding: "6px 12px",
              borderBottom: "1px solid var(--vscode-panel-border)",
              background: "var(--vscode-editor-background)",
            }}
          >
            <div style={{ fontSize: 11, fontWeight: 600, opacity: 0.8 }}>
              Response metadata
            </div>
            <pre
              style={{
                margin: "4px 0 0",
                fontFamily: "var(--vscode-editor-font-family, monospace)",
                fontSize: 11,
                whiteSpace: "pre-wrap",
                userSelect: "text",
              }}
            >
              {JSON.stringify(responseMetadata, null, 2)}
            </pre>
            {responseMetadata.some((entry) => entry.LastEvaluatedKey) && (
              <div style={{ fontSize: 10, opacity: 0.65 }}>
                Use LastEvaluatedKey as ExclusiveStartKey to continue a page.
              </div>
            )}
          </section>
        )}
      </section>

      <div
        style={{
          height: QUERY_RESULTS_TOOLBAR_HEIGHT,
          flexShrink: 0,
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          padding: "0 10px",
          gap: 8,
          borderBottom: "1px solid var(--vscode-panel-border)",
          background: "var(--vscode-editorGroupHeader-tabsBackground)",
          fontSize: 11,
        }}
      >
        <TableExportActions
          onExport={(format) => {
            const hiddenColIds = new Set(
              Object.entries(columnSizing)
                .filter(([, size]) => size <= 1)
                .map(([id]) => id),
            );
            const payload: QueryResultExportPayload = {};
            if (resultSets.length > 0) {
              payload.resultSetIndex = selectedResultSetIndex;
            }
            if (columnOrder.length > 0) {
              payload.columnOrder = columnOrder.filter(
                (id) => !hiddenColIds.has(id),
              );
            }
            if (sorting.length > 0) {
              payload.sort = sorting;
            }
            postMessage(
              format === "csv" ? "exportResultsCSV" : "exportResultsJSON",
              payload,
            );
          }}
          titleByFormat={{
            csv: "Export results as CSV file",
            json: "Export results as JSON file",
          }}
          buttonStyle={() => ({
            ...tableButtonStyle("ghost"),
            height: 22,
            padding: "0 8px",
            fontSize: 11,
          })}
          iconSize={12}
          iconMarginRight={3}
        />
        <span style={{ opacity: 0.7 }}>
          {returnedRowsText}
          {affectedRowsText &&
            (rowCountIsReturned || result.affectedRowsUnknown) &&
            ` · ${affectedRowsText}`}
          <span style={{ opacity: 0.5, marginLeft: 6 }}>
            {executionTimeMs} ms
          </span>
        </span>
      </div>

      {displayedResult.columns.length === 0 ? (
        <QueryEmptyState
          icon={result.error || warnings.length > 0 ? "warning" : "pass"}
          primary={
            result.resultSetsTruncated
              ? "No result set available to display"
              : "No rows in this response"
          }
          secondary={
            rowCountIsReturned
              ? undefined
              : `${rowCount} rows · ${executionTimeMs} ms`
          }
        />
      ) : (
        <QueryResultsGrid
          result={displayedResult}
          columnOrder={columnOrder}
          onColumnOrderChange={setColumnOrder}
          sorting={sorting}
          onSortingChange={setSorting}
          columnSizing={columnSizing}
          onColumnSizingChange={setColumnSizing}
        />
      )}
    </div>
  );
}
