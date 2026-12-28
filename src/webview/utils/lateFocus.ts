/**
 * For focus that can come after the user has moved on. In a webview without
 * the focus, `element.focus()` pulls it out of the rest of VS Code: `focus`
 * then runs when the user is back in this panel. Returns a cancel function.
 */
export function focusWhenPresent(focus: () => void): () => void {
  if (document.hasFocus()) {
    focus();
    return () => {};
  }
  window.addEventListener("focus", focus, { once: true });
  return () => window.removeEventListener("focus", focus);
}

export function nothingHasFocus(): boolean {
  const { activeElement } = document;
  return activeElement === null || activeElement === document.body;
}
