import {
  type CSSProperties,
  type ReactNode,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { createPortal, flushSync } from "react-dom";
import { buildButtonStyle } from "../utils/buttonStyles";
import { useChunk } from "../utils/lazyChunk";
import { trackLineBreaks } from "../utils/lineBreaks";
import { Icon } from "./Icon";
import type {
  MonacoEditor as MonacoEditorComponent,
  MonacoEditorHandle,
} from "./MonacoEditor";
import { monacoEditorChunk } from "./monacoEditorChunk";
import { useDialogFocusTrap } from "./useDialogFocusTrap";

interface LargeMonacoDialogProps {
  title: string;
  description: ReactNode;
  /** See MonacoEditor: never pass text that came from onChange. */
  initialValue: string;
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
  unavailableMessage?: string;
}

export const dialogCloseButtonStyle: CSSProperties = {
  background: "transparent",
  border: "none",
  color: "var(--vscode-foreground)",
  cursor: "pointer",
  padding: 0,
  opacity: 0.8,
};

// The dialog opens at once; until the editor chunk has loaded (at once after
// the first time) it shows a loading or failure state in the same frame. A
// dialog that shows a message instead of the editor does not load it.
export function LargeMonacoDialog(props: LargeMonacoDialogProps) {
  const { module, retry } = useChunk(
    monacoEditorChunk,
    !props.unavailableMessage,
  );
  return (
    <LargeMonacoDialogContent
      {...props}
      MonacoEditor={module?.MonacoEditor}
      retry={retry}
    />
  );
}

function LargeMonacoDialogContent({
  MonacoEditor,
  retry,
  title,
  description,
  initialValue,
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
}: LargeMonacoDialogProps & {
  MonacoEditor?: typeof MonacoEditorComponent;
  retry?: () => void;
}) {
  const titleId = useId();
  const descriptionId = useId();
  const dialogRef = useRef<HTMLDivElement>(null);
  const closeButtonRef = useRef<HTMLButtonElement>(null);
  const editorRef = useRef<MonacoEditorHandle>(null);
  // Creating the first editor takes a while after its chunk arrives. With the
  // chunk already loaded this starts true, so nothing renders twice.
  const [textVisible, setTextVisible] = useState(MonacoEditor !== undefined);
  const editorState = unavailableMessage
    ? "unused"
    : MonacoEditor
      ? "ready"
      : retry
        ? "failed"
        : "loading";
  // Never confirm a value the user could not see. The confirm button is there
  // but disabled until then, so it cannot appear under a click aimed at Cancel
  // or Retry. With hideCancelAction it only closes the dialog and stays usable.
  const waiting = editorState !== "unused" && !textVisible;
  const confirmBlocked = waiting ? !hideCancelAction : confirmDisabled;
  const typedRef = useRef<string>(undefined);
  const lineBreaks = useMemo(
    () => trackLineBreaks(initialValue),
    [initialValue],
  );
  const waitingForClipboardRef = useRef(false);
  const [clipboardNotice, setClipboardNotice] = useState<{
    role: "status" | "alert";
    text: string;
  } | null>(null);
  const confirmRef = useRef({ confirmBlocked, onChange, onConfirm });
  useLayoutEffect(() => {
    confirmRef.current = { confirmBlocked, onChange, onConfirm };
  });
  const confirm = () => {
    if (waitingForClipboardRef.current) return;
    setClipboardNotice(null);
    // A paste or cut asked for before the click belongs to the text. If it
    // fails, the dialog stays open and says so.
    const clipboard = editorRef.current?.finishClipboard(() =>
      setClipboardNotice({
        role: "status",
        text: "Waiting for the clipboard…",
      }),
    );
    if (clipboard) {
      waitingForClipboardRef.current = true;
      void clipboard.then((problem) => {
        waitingForClipboardRef.current = false;
        setClipboardNotice(
          problem
            ? {
                role: "alert",
                text: `${problem} Check the text, then select ${confirmLabel} again.`,
              }
            : null,
        );
        if (!problem) confirm();
      });
      return;
    }
    // The click can overtake the render of the last keys: render them first,
    // or the owner would confirm (and validate) the text without them. The line
    // breaks Monaco changed come back here.
    const typed = typedRef.current;
    if (typed !== undefined)
      flushSync(() => confirmRef.current.onChange?.(lineBreaks.restore(typed)));
    if (!confirmRef.current.confirmBlocked) confirmRef.current.onConfirm();
  };
  const shouldFocusEditor = focusEditorOnOpen && !unavailableMessage;
  const handleDialogKeyDown = useDialogFocusTrap({
    dialogRef,
    // The dialog holds focus (and keys) until the editor takes it.
    initialFocusRef:
      fillPanel || shouldFocusEditor ? dialogRef : closeButtonRef,
    onEscape: onCancel,
  });

  useEffect(() => {
    if (!shouldFocusEditor || !MonacoEditor) return;
    const focusEditor = () => {
      const dialog = dialogRef.current;
      const active = document.activeElement;
      // Keep a control the user moved to while the editor loaded.
      if (active !== dialog && dialog?.contains(active)) return;
      editorRef.current?.selectAllKeepCursorEndScrollTop();
    };
    const frameId = requestAnimationFrame(() => {
      // Focusing the editor would pull the user back from another part of
      // VS Code: wait until they return to this panel.
      if (document.hasFocus()) focusEditor();
      else window.addEventListener("focus", focusEditor, { once: true });
    });
    return () => {
      cancelAnimationFrame(frameId);
      window.removeEventListener("focus", focusEditor);
    };
  }, [shouldFocusEditor, MonacoEditor]);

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
      {!fillPanel && (
        <button
          type="button"
          ref={closeButtonRef}
          onClick={onCancel}
          aria-label={closeAriaLabel}
          style={dialogCloseButtonStyle}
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
      {clipboardNotice && (
        <div
          role={clipboardNotice.role}
          style={{
            flex: "1 1 200px",
            fontSize: 12,
            ...(clipboardNotice.role === "alert" && {
              color: "var(--vscode-errorForeground)",
            }),
          }}
        >
          {clipboardNotice.text}
        </div>
      )}
      {!waiting && extraActions}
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
          disabled: confirmBlocked,
        })}
        disabled={confirmBlocked}
        onClick={waiting ? onCancel : confirm}
      >
        {confirmLabel}
      </button>
    </div>
  );
  const editorHeight = fillPanel
    ? "100%"
    : fullWindow
      ? "60vh"
      : "min(42vh, 360px)";
  const editorFrameStyle: CSSProperties = {
    height: editorHeight,
    border: "1px solid var(--vscode-panel-border)",
    borderRadius: 4,
    overflow: "hidden",
  };
  // The editor's frame, so the dialog keeps its size when the editor loads.
  const placeholderStyle: CSSProperties = {
    ...editorFrameStyle,
    display: "flex",
    flexDirection: "column",
    alignItems: "center",
    justifyContent: "center",
    gap: 12,
  };
  const messageStyle: CSSProperties = {
    margin: 0,
    fontSize: 13,
    lineHeight: 1.5,
  };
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
        // Focus only rests here until a control or the editor takes it.
        outline: "none",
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
          {editorState === "unused" ? (
            <p style={messageStyle}>{unavailableMessage}</p>
          ) : editorState === "failed" ? (
            <div style={placeholderStyle}>
              <p role="alert" style={messageStyle}>
                Failed to load the editor.
              </p>
              <button
                type="button"
                style={buildButtonStyle("primary", { size: "sm" })}
                onClick={() => {
                  // This button unmounts: keep focus and keys in the dialog.
                  dialogRef.current?.focus();
                  retry?.();
                }}
              >
                Retry
              </button>
            </div>
          ) : MonacoEditor ? (
            <div style={editorFrameStyle}>
              <MonacoEditor
                ref={editorRef}
                initialValue={initialValue}
                height="100%"
                readOnly={readOnly}
                language={language}
                ariaLabel={ariaLabel}
                onChange={(text, edit) => {
                  typedRef.current = text;
                  lineBreaks.follow(edit);
                  onChange?.(text);
                }}
                onReady={() => {
                  setTextVisible(true);
                  onEditorReady?.();
                }}
              />
            </div>
          ) : (
            <div style={placeholderStyle}>
              <p role="status" style={{ ...messageStyle, opacity: 0.75 }}>
                Loading editor…
              </p>
            </div>
          )}
        </div>
        {!waiting && belowEditor}
        {!waiting && validationMessage && (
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
