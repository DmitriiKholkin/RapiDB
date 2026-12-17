import type React from "react";
import { useEffect } from "react";
import { cssVar } from "../utils/cssVar";

export function useContextMenuDismiss(
  open: unknown,
  menuRef: React.RefObject<HTMLElement | null>,
  close: () => void,
  closeOnWindowBlur: boolean,
): void {
  useEffect(() => {
    if (!open) {
      return;
    }

    const handlePointerDown = (event: PointerEvent) => {
      if (menuRef.current?.contains(event.target as Node)) {
        return;
      }
      close();
    };

    const handleEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        close();
      }
    };

    window.addEventListener("pointerdown", handlePointerDown);
    window.addEventListener("keydown", handleEscape);
    if (closeOnWindowBlur) {
      window.addEventListener("blur", close);
    }

    return () => {
      window.removeEventListener("pointerdown", handlePointerDown);
      window.removeEventListener("keydown", handleEscape);
      if (closeOnWindowBlur) {
        window.removeEventListener("blur", close);
      }
    };
  }, [open, menuRef, close, closeOnWindowBlur]);
}

export function contextMenuSurfaceStyle(
  position: "absolute" | "fixed",
  menu: { x: number; y: number },
  minWidth: number,
  borderRadius: number,
): React.CSSProperties {
  return {
    position,
    top: menu.y,
    left: menu.x,
    minWidth,
    padding: 3,
    display: "flex",
    flexDirection: "column",
    gap: 0,
    background:
      cssVar("--vscode-menu-background") ||
      cssVar("--vscode-editorWidget-background") ||
      cssVar("--vscode-editor-background") ||
      "#252526",
    border: `1px solid ${
      cssVar("--vscode-menu-border") ||
      cssVar("--vscode-contrastBorder") ||
      "rgba(255, 255, 255, 0.12)"
    }`,
    borderRadius,
    boxShadow: "0 10px 30px rgba(0, 0, 0, 0.24), 0 2px 8px rgba(0, 0, 0, 0.18)",
    zIndex: 20,
  };
}

export function contextMenuItemBaseStyle(
  disabled: boolean,
  hovered = false,
  hoveredFallback = "#cccccc",
): React.CSSProperties {
  const foreground =
    cssVar("--vscode-menu-foreground") || cssVar("--vscode-foreground");
  return {
    appearance: "none",
    border: "none",
    background:
      hovered && !disabled
        ? cssVar("--vscode-menu-selectionBackground") ||
          "rgba(255, 255, 255, 0.10)"
        : "transparent",
    color: disabled
      ? cssVar("--vscode-disabledForeground") || "rgba(255, 255, 255, 0.4)"
      : hovered
        ? cssVar("--vscode-menu-selectionForeground") ||
          foreground ||
          hoveredFallback
        : foreground || "#cccccc",
  };
}
