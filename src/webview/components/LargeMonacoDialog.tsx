import { type ReactNode, useEffect, useId, useRef } from "react";
import { createPortal } from "react-dom";
import { buildButtonStyle } from "../utils/buttonStyles";
import { Icon } from "./Icon";
import { MonacoEditor, type MonacoEditorHandle } from "./MonacoEditor";
import { useDialogFocusTrap } from "./useDialogFocusTrap";

interface LargeMonacoDialogProps {
  title: string;
  description: ReactNode;
  value: string;
  language: string;
  ariaLabel: string;
  readOnly?: boolean;
  confirmLabel: string;
  closeAriaLabel?: string;
  onChange?: (value: string) => void;
  onCancel: () => void;
  onConfirm: () => void;
  onEditorReady?: () => void;
  belowEditor?: ReactNode;
  extraActions?: ReactNode;
  validationMessage?: string | null;
  confirmDisabled?: boolean;
  focusEditorOnOpen?: boolean;
  hideCancelAction?: boolean;
  fullWindow?: boolean;
  fillPanel?: boolean;
  /** Show an explanation instead of a copyable editor when no value exists. */
  unavailableMessage?: string;
}

export function LargeMonacoDialog({
  title,
  description,
  value,
  language,
  ariaLabel,
  readOnly = false,
  confirmLabel,
  closeAriaLabel = "Close dialog",
  onChange,
  onCancel,
  onConfirm,
  onEditorReady,
  belowEditor,
  extraActions,
  validationMessage,
  confirmDisabled = false,
  focusEditorOnOpen = false,
  hideCancelAction = false,
  fullWindow = false,
  fillPanel = false,
  unavailableMessage,
}: LargeMonacoDialogProps) {
  const titleId = useId();
  const descriptionId = useId();
  const dialogRef = useRef<HTMLDivElement>(null);
  const closeButtonRef = useRef<HTMLButtonElement>(null);
  const editorRef = useRef<MonacoEditorHandle>(null);
  const shouldFocusEditor = focusEditorOnOpen && !unavailableMessage;
  const handleDialogKeyDown = useDialogFocusTrap({
    dialogRef,
    initialFocusRef: fillPanel
      ? dialogRef
      : shouldFocusEditor
        ? undefined
        : closeButtonRef,
    onEscape: onCancel,
  });

  useEffect(() => {
    if (!shouldFocusEditor) return;
    const frameId = requestAnimationFrame(() => {
      editorRef.current?.selectAllKeepCursorEndScrollTop();
    });
    return () => cancelAnimationFrame(frameId);
  }, [shouldFocusEditor]);

  const header = (
    <div
      style={{
        display: "flex",
        alignItems: "flex-start",
        justifyContent: "space-between",
        flexShrink: 0,
        gap: 12,
        padding: "14px 16px 12px",
        borderBottom: "1px solid var(--vscode-panel-border)",
        background: "var(--vscode-editorGroupHeader-tabsBackground)",
      }}
    >
      <div style={{ minWidth: 0, overflowWrap: "anywhere" }}>
        <div id={titleId} style={{ fontSize: 13, fontWeight: 600 }}>
          {title}
        </div>
        <div
          id={descriptionId}
          style={{ marginTop: 4, fontSize: 11, opacity: 0.75 }}
        >
          {description}
        </div>
      </div>
      {/* In a tab, Cancel and the tab's own close button are enough. */}
      {!fillPanel && (
        <button
          type="button"
          ref={closeButtonRef}
          onClick={onCancel}
          aria-label={closeAriaLabel}
          style={{
            background: "transparent",
            border: "none",
            color: "var(--vscode-foreground)",
            cursor: "pointer",
            padding: 0,
            opacity: 0.8,
          }}
        >
          <Icon name="close" size={14} />
        </button>
      )}
    </div>
  );
  const controls = (
    <div
      style={{
        display: "flex",
        justifyContent: "flex-end",
        flexWrap: "wrap",
        gap: 8,
        ...(fillPanel && {
          flexShrink: 0,
          padding: "12px 16px 16px",
          borderTop: "1px solid var(--vscode-panel-border)",
        }),
      }}
    >
      {extraActions}
      {!hideCancelAction && (
        <button
          type="button"
          style={buildButtonStyle("ghost", { size: "sm" })}
          onClick={onCancel}
        >
          Cancel
        </button>
      )}
      <button
        type="button"
        style={buildButtonStyle("primary", {
          size: "sm",
          disabled: confirmDisabled,
        })}
        disabled={confirmDisabled}
        onClick={onConfirm}
      >
        {confirmLabel}
      </button>
    </div>
  );
  const dialog = (
    <div
      role="dialog"
      aria-modal="true"
      aria-labelledby={titleId}
      aria-describedby={descriptionId}
      tabIndex={-1}
      ref={dialogRef}
      onKeyDown={handleDialogKeyDown}
      style={{
        width:
          fullWindow || fillPanel ? "100%" : "min(920px, calc(100vw - 48px))",
        minWidth: 0,
        height: fillPanel ? "100%" : undefined,
        // The tab itself holds focus here; the container is not a control.
        outline: fillPanel ? "none" : undefined,
        maxHeight: fillPanel ? undefined : "calc(100vh - 48px)",
        display: "flex",
        flexDirection: "column",
        overflow: "hidden",
        borderRadius: fillPanel ? undefined : 6,
        border: fillPanel ? undefined : "1px solid var(--vscode-panel-border)",
        background: "var(--vscode-editor-background)",
        boxShadow: fillPanel ? undefined : "0 18px 48px rgba(0, 0, 0, 0.42)",
      }}
    >
      {!fillPanel && header}
      <div
        style={{
          padding: "12px 16px 16px",
          display: "flex",
          flexDirection: "column",
          gap: 12,
          flex: fillPanel ? 1 : undefined,
          minHeight: fullWindow || fillPanel ? 0 : undefined,
          overflow: fullWindow || fillPanel ? "auto" : undefined,
          ...(fillPanel && { padding: 0 }),
        }}
      >
        {fillPanel && header}
        <div
          style={
            fillPanel
              ? { margin: "0 16px", flex: "1 0 180px", minHeight: 0 }
              : fullWindow
                ? { flexShrink: 0 }
                : undefined
          }
        >
          {unavailableMessage ? (
            <p style={{ margin: 0, fontSize: 13, lineHeight: 1.5 }}>
              {unavailableMessage}
            </p>
          ) : (
            <div
              style={{
                height: fillPanel
                  ? "100%"
                  : fullWindow
                    ? "60vh"
                    : "min(42vh, 360px)",
                border: "1px solid var(--vscode-panel-border)",
                borderRadius: 4,
                overflow: "hidden",
              }}
            >
              <MonacoEditor
                ref={editorRef}
                initialValue={value}
                height="100%"
                readOnly={readOnly}
                language={language}
                ariaLabel={ariaLabel}
                onChange={onChange}
                onReady={onEditorReady}
              />
            </div>
          )}
        </div>
        {belowEditor}
        {validationMessage && (
          <div
            role="alert"
            aria-live="polite"
            style={{
              color: "var(--vscode-errorForeground)",
              fontSize: 12,
              ...(fillPanel && { margin: "0 16px 12px" }),
            }}
          >
            {validationMessage}
          </div>
        )}
        {!fillPanel && controls}
      </div>
      {fillPanel && controls}
    </div>
  );
  if (fillPanel) return dialog;
  const overlay = (
    <div
      style={{
        position: fullWindow ? "fixed" : "absolute",
        inset: 0,
        zIndex: 30,
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        padding: 24,
        background: "rgba(0, 0, 0, 0.36)",
        backdropFilter: "blur(2px)",
      }}
    >
      {dialog}
    </div>
  );
  return fullWindow ? createPortal(overlay, document.body) : overlay;
}
