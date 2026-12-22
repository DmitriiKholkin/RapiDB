import { useId, useRef } from "react";
import type { TableMutationPreviewPayload } from "../../../shared/webviewContracts";
import { Icon } from "../Icon";
import {
  dialogCloseButtonStyle,
  LargeMonacoDialog,
} from "../LargeMonacoDialog";
import { useDialogFocusTrap } from "../useDialogFocusTrap";
import {
  getStructuredCellDraftValidationError,
  type StructuredCellDialogState,
} from "./structuredCellDialog";
import { tableButtonStyle } from "./tableViewHelpers";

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
            style={dialogCloseButtonStyle}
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
      initialValue={preview.text ?? preview.sql}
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
      // The text the cell opened with, never the draft: the editor owns what the
      // user types, and a draft that comes back late would overwrite newer keys.
      initialValue={dialog.initialIsNull ? "" : dialog.initialText}
      language={dialog.language}
      ariaLabel="Cell data"
      readOnly={dialog.readOnly}
      confirmLabel={dialog.readOnly ? "Close" : "Apply"}
      closeAriaLabel="Close cell data"
      hideCancelAction={dialog.readOnly}
      onChange={onChange}
      onCancel={onCancel}
      onConfirm={dialog.readOnly ? onCancel : onConfirm}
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
          // Another cell gets a new editor, even when its text is the same.
          key={`${structuredCellDialog.rowKind}:${structuredCellDialog.rowIdx}:${structuredCellDialog.column.name}`}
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
