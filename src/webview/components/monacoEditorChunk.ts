import { lazyChunk } from "../utils/lazyChunk";

/**
 * The editor (Monaco and sql-formatter, most of the webview code). The build
 * emits it as dist/webview/MonacoEditor.js; it loads when an editor is shown.
 * The Table Viewer defers MonacoEditor.css (an inert link, see
 * webviewShell.ts): the first load activates it in its cascade position and
 * resolves once both are in.
 */
export const monacoEditorChunk = lazyChunk(() => {
  const editor = import("./MonacoEditor");
  const link = document.head.querySelector<HTMLLinkElement>(
    "link[data-monaco-href]",
  );
  const href = link?.dataset.monacoHref;
  if (!link || !href) return editor;

  // A failed stylesheet leaves the editor unstyled, as a failed eager link
  // did. Rejecting would be cached by lazyChunk and replace the whole Table
  // Viewer (with its unsaved edits) by the error boundary.
  const styles = new Promise<void>((resolve) => {
    link.onload = () => resolve();
    link.onerror = () => {
      console.error("[RapiDB] Failed to load Monaco editor styles:", href);
      resolve();
    };
    link.rel = "stylesheet";
    link.href = href;
  });
  return Promise.all([editor, styles]).then(([module]) => module);
});
