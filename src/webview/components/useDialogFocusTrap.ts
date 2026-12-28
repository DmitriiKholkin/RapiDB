import {
  type KeyboardEvent,
  type RefObject,
  useCallback,
  useEffect,
} from "react";
import { isImeComposing } from "../utils/ime";
import "../utils/clickSeries";
import { focusWhenPresent, nothingHasFocus } from "../utils/lateFocus";

const FOCUSABLE_SELECTOR =
  'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), summary, [tabindex]:not([tabindex="-1"])';

export function useDialogFocusTrap({
  dialogRef,
  initialFocusRef,
  onEscape,
}: {
  dialogRef: RefObject<HTMLDivElement | null>;
  initialFocusRef?: RefObject<HTMLElement | null>;
  onEscape?: () => void;
}) {
  useEffect(() => {
    const previousActiveElement =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;
    // A preview opens when the host answers, and a dialog can close by itself:
    // the user may be in another part of VS Code by then.
    const cancel = focusWhenPresent(() => initialFocusRef?.current?.focus());
    return () => {
      cancel();
      if (document.hasFocus()) previousActiveElement?.focus();
      else
        focusWhenPresent(() => {
          if (nothingHasFocus()) previousActiveElement?.focus();
        });
    };
  }, [initialFocusRef]);

  return useCallback(
    (event: KeyboardEvent<HTMLDivElement>) => {
      if (isImeComposing(event)) return;
      if (event.key === "Escape") {
        onEscape?.();
        return;
      }
      if (event.key !== "Tab") return;

      const dialog = dialogRef.current;
      const focusable =
        dialog?.querySelectorAll<HTMLElement>(FOCUSABLE_SELECTOR);
      if (!focusable?.length) {
        event.preventDefault();
        dialog?.focus();
        return;
      }

      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      const active = document.activeElement;
      if (!active || active === dialog || !dialog?.contains(active)) {
        event.preventDefault();
        (event.shiftKey ? last : first).focus();
      } else if (event.shiftKey && active === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && active === last) {
        event.preventDefault();
        first.focus();
      }
    },
    [dialogRef, onEscape],
  );
}
