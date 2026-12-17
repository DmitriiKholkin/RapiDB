export function cssVar(name: string): string {
  return getComputedStyle(document.body).getPropertyValue(name).trim();
}

export function injectStyleOnce(id: string, css: string): void {
  if (typeof document === "undefined" || document.getElementById(id)) return;
  const styleElement = document.createElement("style");
  styleElement.id = id;
  styleElement.textContent = css;
  document.head.appendChild(styleElement);
}
