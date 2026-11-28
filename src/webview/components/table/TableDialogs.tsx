import type React from "react";
import { useCallback, useEffect, useId, useRef } from "react";
import { createPortal } from "react-dom";
import type { TableMutationPreviewPayload } from "../../../shared/webviewContracts";
import { isImeComposing } from "../../utils/ime";
import { Icon } from "../Icon";
import { MonacoEditor, type MonacoEditorHandle } from "../MonacoEditor";
import {
  getStructuredCellDraftValidationError,
  type StructuredCellDialogState,
} from "./structuredCellDialog";
import { PREVIEW_DIALOG_EDITOR_H, tableButtonStyle } from "./tableViewHelpers";

const DIALOG_FOCUSABLE_SELECTOR =
  'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

function getFocusableElements(dialog: HTMLDivElement | null): HTMLElement[] {
  if (!dialog) {
    return [];
  }

  return Array.from(
    dialog.querySelectorAll<HTMLElement>(DIALOG_FOCUSABLE_SELECTOR),
  );
}

function useDialogFocusTrap(options: {
  dialogRef: React.RefObject<HTMLDivElement | null>;
  initialFocusRef?: React.RefObject<HTMLElement | null>;
  onEscape?: () => void;
}) {
  const { dialogRef, initialFocusRef, onEscape } = options;

  useEffect(() => {
    const previousActiveElement =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;

    initialFocusRef?.current?.focus();

    return () => {
      previousActiveElement?.focus();
    };
  }, [initialFocusRef]);

  return useCallback(
    (event: React.KeyboardEvent<HTMLDivElement>) => {
      if (isImeComposing(event)) return;
      if (event.key === "Escape") {
        onEscape?.();
        return;
      }

      if (event.key !== "Tab") {
        return;
      }

      const dialog = dialogRef.current;
      const focusableElements = getFocusableElements(dialog);

      if (focusableElements.length === 0) {
        event.preventDefault();
        dialog?.focus();
        return;
      }

      const firstElement = focusableElements[0];
      const lastElement = focusableElements[focusableElements.length - 1];
      const activeElement =
        document.activeElement instanceof HTMLElement
          ? document.activeElement
          : null;

      if (!activeElement || !dialog?.contains(activeElement)) {
        event.preventDefault();
        firstElement.focus();
        return;
      }

      if (event.shiftKey && activeElement === firstElement) {
        event.preventDefault();
        lastElement.focus();
        return;
      }

      if (!event.shiftKey && activeElement === lastElement) {
        event.preventDefault();
        firstElement.focus();
      }
    },
    [dialogRef, onEscape],
  );
}

interface ExportChoiceDialogProps {
  format: "csv" | "json";
  visibleCount: number;
  totalCount: number;
  totalCountIsLowerBound: boolean;
  onCancel: () => void;
  onExportAll: () => void;
  onExportVisible: () => void;
}

function ExportChoiceDialog({
  format,
  visibleCount,
  totalCount,
  totalCountIsLowerBound,
  onCancel,
  onExportAll,
  onExportVisible,
}: ExportChoiceDialogProps) {
  const titleId = useId();
  const descriptionId = useId();
  const dialogRef = useRef<HTMLDivElement>(null);
  const cancelButtonRef = useRef<HTMLButtonElement>(null);
  const handleKeyDown = useDialogFocusTrap({
    dialogRef,
    initialFocusRef: cancelButtonRef,
    onEscape: onCancel,
  });
  const extension = format.toUpperCase();

  return (
    <div
      style={{
        position: "absolute",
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
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        aria-describedby={descriptionId}
        tabIndex={-1}
        ref={dialogRef}
        onKeyDown={handleKeyDown}
        style={{
          width: "min(480px, calc(100vw - 48px))",
          display: "flex",
          flexDirection: "column",
          overflow: "hidden",
          borderRadius: 6,
          border: "1px solid var(--vscode-panel-border)",
          background: "var(--vscode-editor-background)",
          boxShadow: "0 18px 48px rgba(0, 0, 0, 0.42)",
        }}
      >
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 12,
            padding: "14px 16px 12px",
            borderBottom: "1px solid var(--vscode-panel-border)",
            background: "var(--vscode-editorGroupHeader-tabsBackground)",
          }}
        >
          <div id={titleId} style={{ fontSize: 13, fontWeight: 600 }}>
            Export {extension}
          </div>
          <button
            type="button"
            ref={cancelButtonRef}
            onClick={onCancel}
            aria-label="Close export dialog"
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
        </div>

        <div
          style={{
            padding: "16px",
            display: "flex",
            flexDirection: "column",
            gap: 16,
          }}
        >
          <p
            id={descriptionId}
            style={{ margin: 0, fontSize: 13, lineHeight: 1.5 }}
          >
            {totalCountIsLowerBound ? (
              totalCount > 0 ? (
                <>
                  The table has{" "}
                  <strong>at least {totalCount.toLocaleString()} rows</strong>.{" "}
                </>
              ) : (
                "Total row count unavailable. "
              )
            ) : (
              <>
                The table has{" "}
                <strong>{totalCount.toLocaleString()} rows</strong> in total.{" "}
              </>
            )}
            <strong>{visibleCount.toLocaleString()} rows</strong> are currently
            visible on this page. Choose what to export:
          </p>
          <div
            style={{
              display: "flex",
              flexDirection: "column",
              gap: 8,
            }}
          >
            <button
              type="button"
              style={{
                ...tableButtonStyle("ghost"),
                justifyContent: "flex-start",
              }}
              onClick={onExportVisible}
            >
              Export visible ({visibleCount.toLocaleString()} rows)
            </button>
            <button
              type="button"
              style={{
                ...tableButtonStyle("ghost"),
                justifyContent: "flex-start",
              }}
              onClick={onExportAll}
            >
              Export full table
              {totalCountIsLowerBound
                ? ""
                : ` (${totalCount.toLocaleString()} rows)`}
              <span style={{ opacity: 0.65, fontSize: 11, marginLeft: 6 }}>
                ⚠ may be a heavy operation
              </span>
            </button>
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end" }}>
            <button
              type="button"
              style={tableButtonStyle("ghost")}
              onClick={onCancel}
            >
              Cancel
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}

interface MutationPreviewDialogProps {
  preview: TableMutationPreviewPayload;
  onCancel: () => void;
  onConfirm: () => void;
}

export interface LargeMonacoDialogProps {
  title: string;
  description: React.ReactNode;
  value: string;
  language: "json" | "sql" | "xml" | "plaintext";
  ariaLabel: string;
  readOnly?: boolean;
  confirmLabel: string;
  closeAriaLabel?: string;
  onChange?: (value: string) => void;
  onCancel: () => void;
  onConfirm: () => void;
  extraActions?: React.ReactNode;
  validationMessage?: string | null;
  confirmDisabled?: boolean;
  focusEditorOnOpen?: boolean;
  hideCancelAction?: boolean;
  fullWindow?: boolean;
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
  extraActions,
  validationMessage,
  confirmDisabled = false,
  focusEditorOnOpen = false,
  hideCancelAction = false,
  fullWindow = false,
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
    initialFocusRef: shouldFocusEditor ? undefined : closeButtonRef,
    onEscape: onCancel,
  });

  useEffect(() => {
    if (!shouldFocusEditor) {
      return;
    }

    const frameId = requestAnimationFrame(() => {
      editorRef.current?.selectAllKeepCursorEndScrollTop();
    });

    return () => {
      cancelAnimationFrame(frameId);
    };
  }, [shouldFocusEditor]);

  const dialog = (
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
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        aria-describedby={descriptionId}
        tabIndex={-1}
        ref={dialogRef}
        onKeyDown={handleDialogKeyDown}
        style={{
          width: fullWindow ? "100%" : "min(920px, calc(100vw - 48px))",
          minWidth: 0,
          maxHeight: "calc(100vh - 48px)",
          display: "flex",
          flexDirection: "column",
          overflow: "hidden",
          borderRadius: 6,
          border: "1px solid var(--vscode-panel-border)",
          background: "var(--vscode-editor-background)",
          boxShadow: "0 18px 48px rgba(0, 0, 0, 0.42)",
        }}
      >
        <div
          style={{
            display: "flex",
            alignItems: "flex-start",
            justifyContent: "space-between",
            gap: 12,
            padding: "14px 16px 12px",
            borderBottom: "1px solid var(--vscode-panel-border)",
            background: "var(--vscode-editorGroupHeader-tabsBackground)",
          }}
        >
          <div style={{ minWidth: 0 }}>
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
        </div>

        <div
          style={{
            padding: "12px 16px 16px",
            display: "flex",
            flexDirection: "column",
            gap: 12,
            minHeight: fullWindow ? 0 : undefined,
            overflow: fullWindow ? "auto" : undefined,
          }}
        >
          {unavailableMessage ? (
            <p style={{ margin: 0, fontSize: 13, lineHeight: 1.5 }}>
              {unavailableMessage}
            </p>
          ) : (
            <div
              style={{
                height: fullWindow ? "60vh" : PREVIEW_DIALOG_EDITOR_H,
                flexShrink: fullWindow ? 0 : undefined,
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
              />
            </div>
          )}

          {validationMessage && (
            <div
              role="alert"
              aria-live="polite"
              style={{
                color: "var(--vscode-errorForeground)",
                fontSize: 12,
              }}
            >
              {validationMessage}
            </div>
          )}

          <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
            {extraActions}
            {!hideCancelAction && (
              <button
                type="button"
                style={tableButtonStyle("ghost")}
                onClick={onCancel}
              >
                Cancel
              </button>
            )}
            <button
              type="button"
              style={{
                ...tableButtonStyle("primary"),
                ...(confirmDisabled
                  ? { opacity: 0.55, cursor: "not-allowed" }
                  : {}),
              }}
              disabled={confirmDisabled}
              onClick={onConfirm}
            >
              {confirmLabel}
            </button>
          </div>
        </div>
      </div>
    </div>
  );

  return fullWindow ? createPortal(dialog, document.body) : dialog;
}

function MutationPreviewDialog({
  preview,
  onCancel,
  onConfirm,
}: MutationPreviewDialogProps) {
  const confirmLabel =
    preview.kind === "insertRow"
      ? "Insert Row"
      : preview.kind === "deleteRows" && preview.confirmationWarning
        ? "Delete Keys"
        : "Apply Changes";

  return (
    <LargeMonacoDialog
      title={preview.title}
      description={
        <>
          {preview.statementCount} planned operation
          {preview.statementCount === 1 ? "" : "s"}.
          {!preview.confirmationOnly &&
            " The preview below is read only; descriptions marked non-executable are not commands to run."}
          {preview.confirmationWarning && (
            <div
              style={{
                marginTop: 6,
                fontSize: 13,
                fontWeight: 600,
                color: "var(--vscode-editorWarning-foreground)",
              }}
            >
              {preview.confirmationWarning}
            </div>
          )}
        </>
      }
      value={preview.text ?? preview.sql}
      language={
        preview.contentType === "application/json"
          ? "json"
          : preview.contentType === "application/sql"
            ? "sql"
            : "plaintext"
      }
      ariaLabel="Mutation preview"
      readOnly
      unavailableMessage={
        preview.confirmationOnly
          ? "Command preview is disabled in settings."
          : undefined
      }
      confirmLabel={confirmLabel}
      closeAriaLabel="Close mutation preview"
      onCancel={onCancel}
      onConfirm={onConfirm}
    />
  );
}

interface StructuredCellDialogProps {
  dialog: StructuredCellDialogState;
  onCancel: () => void;
  onConfirm: () => void;
  onChange: (value: string) => void;
  onSetDefault: () => void;
  onSetNull: () => void;
}

function StructuredCellDialog({
  dialog,
  onCancel,
  onConfirm,
  onChange,
  onSetDefault,
  onSetNull,
}: StructuredCellDialogProps) {
  const validationMessage = dialog.readOnly
    ? null
    : getStructuredCellDraftValidationError(
        dialog.draftText,
        dialog.column,
        dialog.isNull,
      );

  return (
    <LargeMonacoDialog
      title={dialog.title}
      description={dialog.description}
      value={dialog.isNull ? "" : dialog.draftText}
      language={dialog.language}
      ariaLabel="Cell data"
      readOnly={dialog.readOnly}
      confirmLabel="Apply"
      closeAriaLabel="Close cell data"
      onChange={onChange}
      onCancel={onCancel}
      onConfirm={onConfirm}
      validationMessage={validationMessage}
      confirmDisabled={validationMessage !== null}
      focusEditorOnOpen
      extraActions={
        !dialog.readOnly ? (
          <>
            {dialog.rowKind === "draft" && (
              <button
                type="button"
                style={tableButtonStyle("ghost")}
                onClick={onSetDefault}
              >
                DEF
              </button>
            )}
            {dialog.nullable && (
              <button
                type="button"
                style={tableButtonStyle("ghost")}
                onClick={onSetNull}
              >
                NULL
              </button>
            )}
          </>
        ) : undefined
      }
    />
  );
}

interface TableDialogsProps {
  exportChoice: {
    format: "csv" | "json";
  } | null;
  mutationPreview: TableMutationPreviewPayload | null;
  structuredCellDialog: StructuredCellDialogState | null;
  rowsLength: number;
  totalCount: number;
  totalCountIsLowerBound?: boolean;
  onCancelExport: () => void;
  onCancelMutationPreview: () => void;
  onCancelStructuredCellDialog: () => void;
  onChangeStructuredCellDialog: (value: string) => void;
  onConfirmMutationPreview: () => void;
  onConfirmStructuredCellDialog: () => void;
  onExportAll: () => void;
  onExportVisible: () => void;
  onSetStructuredCellDialogNull: () => void;
  onSetStructuredCellDialogDefault: () => void;
}

export function TableDialogs({
  exportChoice,
  mutationPreview,
  structuredCellDialog,
  rowsLength,
  totalCount,
  totalCountIsLowerBound = false,
  onCancelExport,
  onCancelMutationPreview,
  onCancelStructuredCellDialog,
  onChangeStructuredCellDialog,
  onConfirmMutationPreview,
  onConfirmStructuredCellDialog,
  onExportAll,
  onExportVisible,
  onSetStructuredCellDialogNull,
  onSetStructuredCellDialogDefault,
}: TableDialogsProps) {
  return (
    <>
      {mutationPreview && (
        <MutationPreviewDialog
          preview={mutationPreview}
          onCancel={onCancelMutationPreview}
          onConfirm={onConfirmMutationPreview}
        />
      )}
      {structuredCellDialog && (
        <StructuredCellDialog
          dialog={structuredCellDialog}
          onCancel={onCancelStructuredCellDialog}
          onConfirm={onConfirmStructuredCellDialog}
          onChange={onChangeStructuredCellDialog}
          onSetDefault={onSetStructuredCellDialogDefault}
          onSetNull={onSetStructuredCellDialogNull}
        />
      )}
      {exportChoice && (
        <ExportChoiceDialog
          format={exportChoice.format}
          visibleCount={rowsLength}
          totalCount={totalCount}
          totalCountIsLowerBound={totalCountIsLowerBound}
          onExportVisible={onExportVisible}
          onExportAll={onExportAll}
          onCancel={onCancelExport}
        />
      )}
    </>
  );
}
