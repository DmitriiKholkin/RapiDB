import { useEffect, useMemo, useRef, useState } from "react";
import type { McpWriteReviewContent } from "../../shared/webviewContracts/mcpWriteReview";
import { buildButtonStyle } from "../utils/buttonStyles";
import { onMessage, postMessage } from "../utils/messaging";
import { formatStatementForReview } from "../utils/reviewFormatting";
import { LargeMonacoDialog } from "./LargeMonacoDialog";

/** A layout for reading only; Run Once always sends the original text. */
function formatForReview(review: McpWriteReviewContent): string | undefined {
  return formatStatementForReview(review.statement, review);
}

const reviewDetailsStyle = {
  margin: "0 16px 12px",
  overflowWrap: "anywhere",
  whiteSpace: "pre-wrap",
} as const;

export function McpWriteReviewView() {
  const [review, setReview] = useState<McpWriteReviewContent>();
  const [editorReady, setEditorReady] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  const [showOriginal, setShowOriginal] = useState(false);
  const sent = useRef(false);
  const formatted = useMemo(
    () => (review ? formatForReview(review) : undefined),
    [review],
  );
  const showFormatted = formatted !== undefined && !showOriginal;

  useEffect(() => {
    const offContent = onMessage<McpWriteReviewContent>(
      "mcpWriteReviewContent",
      setReview,
    );
    const offUnavailable = onMessage("mcpWriteReviewRunUnavailable", () => {
      sent.current = false;
      setSubmitting(false);
      setError("Bring this review tab to the front and choose Run again.");
    });
    postMessage("mcpWriteReviewReady");
    return () => {
      offContent();
      offUnavailable();
    };
  }, []);

  const cancel = () => postMessage("cancelMcpWrite");
  const run = () => {
    if (!editorReady || sent.current) return;
    sent.current = true;
    setSubmitting(true);
    postMessage("runMcpWrite");
  };

  return (
    <LargeMonacoDialog
      title="Review MCP Write"
      description={
        review && (
          <>
            <strong>
              {review.connectionName} · {review.engine}
            </strong>
            <div>Target: {review.target}</div>
            {review.operations && (
              // For DynamoDB the same JSON can mean a read or a delete: say
              // what RapiDB will send, not only in the collapsed list.
              <div>
                Will run:{" "}
                {review.operations.items.length.toLocaleString("en-US")} ×{" "}
                {review.operations.noun}
              </div>
            )}
            <div>
              {showFormatted
                ? "Formatted for reading. Run Once sends the original text."
                : "Review the complete statement before running it."}
            </div>
            {review.mayChangeSchema && (
              <div style={{ color: "var(--vscode-editorWarning-foreground)" }}>
                This statement may change the database schema.
              </div>
            )}
            {review.crlfLineBreaks && (
              <div>
                Line breaks are CRLF: a line break inside a value is stored as
                CR LF.
              </div>
            )}
            {review.hiddenStatementCharacters > 0 && (
              <div style={{ color: "var(--vscode-editorWarning-foreground)" }}>
                Invisible characters, and the brackets ⟨ ⟩ themselves, are shown
                as ⟨U+…⟩ markers. Execution uses the original characters.
              </div>
            )}
          </>
        )
      }
      value={(showFormatted ? formatted : review?.statement) ?? ""}
      language={review?.language ?? "plaintext"}
      ariaLabel="MCP write statement"
      readOnly
      fillPanel
      unavailableMessage={review ? undefined : "Loading statement…"}
      onEditorReady={() => setEditorReady(true)}
      belowEditor={
        <>
          {review?.operations && (
            <details style={reviewDetailsStyle}>
              <summary>
                Operations as interpreted by RapiDB:{" "}
                {review.operations.items.length.toLocaleString("en-US")} ×{" "}
                {review.operations.noun}
              </summary>
              <ol
                aria-label={review.operations.noun}
                style={{ paddingInlineStart: 24 }}
              >
                {review.operations.items.map((item, index) => (
                  // The parsed list is fixed and can contain duplicate commands.
                  // biome-ignore lint/suspicious/noArrayIndexKey: immutable list
                  <li key={index}>
                    <code>{item}</code>
                  </li>
                ))}
              </ol>
            </details>
          )}
          {review?.reason && (
            <details style={reviewDetailsStyle}>
              <summary>Reason from the agent (not verified)</summary>
              {Boolean(review.hiddenReasonCharacters) && (
                <p>
                  Invisible characters, and the brackets ⟨ ⟩ themselves, are
                  shown as ⟨U+…⟩ markers.
                </p>
              )}
              <p>{review.reason}</p>
            </details>
          )}
        </>
      }
      validationMessage={error}
      extraActions={
        formatted !== undefined && (
          <button
            type="button"
            style={{
              ...buildButtonStyle("ghost", { size: "sm" }),
              marginRight: "auto",
            }}
            aria-pressed={showOriginal}
            onClick={() => setShowOriginal((value) => !value)}
          >
            {showOriginal ? "Show Formatted" : "Show Original"}
          </button>
        )
      }
      confirmLabel="Run Once"
      confirmDisabled={!editorReady || submitting}
      onCancel={cancel}
      onConfirm={run}
    />
  );
}
