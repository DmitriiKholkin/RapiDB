import type React from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import {
  contextMenuItemBaseStyle,
  contextMenuSurfaceStyle,
  useContextMenuDismiss,
} from "../contextMenu";

interface GridContextMenuState {
  x: number;
  y: number;
}

interface GridContextMenuProps {
  containerRef: React.RefObject<HTMLDivElement | null>;
  onCopy: () => void;
  onPaste?: () => void;
  onOpen?: (target: HTMLElement) => void;
  onClose?: () => void;
  canPaste?: boolean;
}

const MENU_WIDTH = 80;
const MENU_HEIGHT = 28;

export function GridContextMenu({
  containerRef,
  onCopy,
  onPaste,
  onOpen,
  onClose,
  canPaste = false,
}: GridContextMenuProps) {
  const [menuState, setMenuState] = useState<GridContextMenuState | null>(null);
  const [hoveredItem, setHoveredItem] = useState<string | null>(null);
  const menuRef = useRef<HTMLDivElement>(null);

  const closeMenu = useCallback(() => {
    onClose?.();
    setMenuState(null);
    setHoveredItem(null);
  }, [onClose]);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) {
      return;
    }

    const handleContextMenu = (event: MouseEvent) => {
      const target = event.target as HTMLElement;
      if (
        target.tagName === "INPUT" ||
        target.tagName === "TEXTAREA" ||
        target.isContentEditable
      ) {
        return;
      }

      event.preventDefault();
      onOpen?.(target);

      const bounds = container.getBoundingClientRect();
      const x = Math.min(
        Math.max(event.clientX - bounds.left, 4),
        Math.max(bounds.width - MENU_WIDTH, 4),
      );
      const y = Math.min(
        Math.max(event.clientY - bounds.top, 4),
        Math.max(bounds.height - MENU_HEIGHT, 4),
      );

      setMenuState({ x, y });
    };

    container.addEventListener("contextmenu", handleContextMenu);

    return () => {
      container.removeEventListener("contextmenu", handleContextMenu);
    };
  }, [containerRef, onOpen]);

  useContextMenuDismiss(menuState, menuRef, closeMenu, true);

  const runAction = useCallback(
    (action: () => void) => {
      action();
      closeMenu();
    },
    [closeMenu],
  );

  return (
    <>
      {menuState ? (
        <div
          ref={menuRef}
          role="menu"
          aria-label="Grid context menu"
          style={contextMenuSurfaceStyle("absolute", menuState, MENU_WIDTH, 6)}
        >
          <button
            type="button"
            role="menuitem"
            onClick={() => runAction(onCopy)}
            onMouseEnter={() => setHoveredItem("copy")}
            onMouseLeave={() => setHoveredItem(null)}
            style={menuButtonStyle(false, hoveredItem === "copy")}
          >
            Copy
          </button>
          {onPaste && (
            <button
              type="button"
              role="menuitem"
              disabled={!canPaste}
              onClick={() => runAction(onPaste)}
              onMouseEnter={() => setHoveredItem("paste")}
              onMouseLeave={() => setHoveredItem(null)}
              style={menuButtonStyle(!canPaste, hoveredItem === "paste")}
            >
              Paste
            </button>
          )}
        </div>
      ) : null}
    </>
  );
}

function menuButtonStyle(
  disabled: boolean,
  hovered = false,
): React.CSSProperties {
  return {
    ...contextMenuItemBaseStyle(disabled, hovered),
    padding: "4px 10px",
    fontSize: 12,
    lineHeight: "18px",
    textAlign: "left",
    cursor: disabled ? "default" : "pointer",
    borderRadius: 4,
    width: "100%",
  };
}
