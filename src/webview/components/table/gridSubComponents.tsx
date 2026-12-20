import type React from "react";
import { Icon } from "../Icon";

export const RESIZE_HANDLE_WIDTH = 12;
export const RESIZE_HANDLE_OVERHANG = 6;

export function isCollapsedWidth(width: number): boolean {
  return width <= 1;
}

export function getDisplaySize(width: number): number {
  return isCollapsedWidth(width) ? 0 : width;
}

export function getBaseTableStyle(width: number): React.CSSProperties {
  return {
    width,
    borderCollapse: "collapse",
    tableLayout: "fixed",
    fontSize: 12,
    fontFamily: "var(--vscode-editor-font-family, monospace)",
  };
}

export function HeaderContent({
  isCollapsed,
  justifyContent,
  children,
}: {
  isCollapsed: boolean;
  justifyContent: "flex-start" | "center";
  children: React.ReactNode;
}) {
  return (
    <div
      style={{
        display: "flex",
        alignItems: "center",
        justifyContent,
        gap: 4,
        width: "100%",
        overflow: "hidden",
        opacity: isCollapsed ? 0 : 1,
        pointerEvents: isCollapsed ? "none" : "auto",
      }}
    >
      {children}
    </div>
  );
}

export function ColumnResizeHandle({
  ariaLabel,
  onMouseDown,
  onTouchStart,
  onClick,
  isResizing,
  tabIndex,
}: {
  ariaLabel: string;
  onMouseDown: React.MouseEventHandler<HTMLButtonElement>;
  onTouchStart?: React.TouchEventHandler<HTMLButtonElement>;
  onClick?: React.MouseEventHandler<HTMLButtonElement>;
  isResizing: boolean;
  tabIndex?: number;
}) {
  return (
    <button
      type="button"
      aria-label={ariaLabel}
      tabIndex={tabIndex}
      onMouseDown={onMouseDown}
      onTouchStart={onTouchStart}
      onClick={onClick}
      style={{
        position: "absolute",
        right: -RESIZE_HANDLE_OVERHANG,
        top: 0,
        height: "100%",
        width: RESIZE_HANDLE_WIDTH,
        padding: 0,
        border: "none",
        cursor: "col-resize",
        userSelect: "none",
        touchAction: "none",
        zIndex: 3,
        background: isResizing ? "var(--vscode-focusBorder)" : "transparent",
      }}
    />
  );
}

const COLUMN_GAP_STYLE: React.CSSProperties = { padding: 0 };

// Stands in for body columns outside the horizontal window (useGridColumns);
// the always-mounted header row keeps their widths.
export function ColumnGapCell({ span }: { span: number }) {
  return <td colSpan={span} aria-hidden="true" style={COLUMN_GAP_STYLE} />;
}

export function TopSpacerRow({
  height,
  colSpan,
}: {
  height: number;
  colSpan: number;
}) {
  if (height <= 0) {
    return null;
  }

  return (
    <tr>
      <td
        colSpan={colSpan}
        style={{
          height,
          padding: 0,
          border: "none",
        }}
      />
    </tr>
  );
}

export function GridErrorAlert({
  zIndex,
  dismissAriaLabel,
  dismissTitle,
  onDismiss,
  children,
}: {
  zIndex: number;
  dismissAriaLabel?: string;
  dismissTitle?: string;
  onDismiss: () => void;
  children: React.ReactNode;
}) {
  return (
    <div
      role="alert"
      style={{
        position: "absolute",
        bottom: 0,
        left: 0,
        right: 0,
        padding: "8px 12px",
        background:
          "var(--vscode-inputValidation-errorBackground, rgba(200,50,50,0.15))",
        borderTop:
          "1px solid var(--vscode-inputValidation-errorBorder, rgba(200,50,50,0.5))",
        color: "var(--vscode-errorForeground)",
        fontSize: 12,
        zIndex,
        display: "flex",
        alignItems: "flex-start",
        gap: 8,
      }}
    >
      <Icon name="error" size={14} style={{ flexShrink: 0, marginTop: 2 }} />
      <div style={{ flex: 1 }}>{children}</div>
      <button
        type="button"
        aria-label={dismissAriaLabel}
        onClick={onDismiss}
        style={{
          background: "transparent",
          border: "none",
          color: "var(--vscode-errorForeground)",
          cursor: "pointer",
          padding: "2px 6px",
          fontSize: 14,
          opacity: 0.7,
        }}
        title={dismissTitle}
      >
        ×
      </button>
    </div>
  );
}

export function BottomSpacerRow({
  virtualItems,
  totalVirtualHeight,
  colSpan,
}: {
  virtualItems: readonly { end: number }[];
  totalVirtualHeight: number;
  colSpan: number;
}) {
  if (virtualItems.length === 0) {
    return null;
  }

  const lastVirtualRow = virtualItems[virtualItems.length - 1];
  const remainingHeight = totalVirtualHeight - lastVirtualRow.end;
  if (remainingHeight <= 0) {
    return null;
  }

  return (
    <tr>
      <td
        colSpan={colSpan}
        style={{
          height: remainingHeight,
          padding: 0,
          border: "none",
        }}
      />
    </tr>
  );
}
