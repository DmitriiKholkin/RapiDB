import { type LazyChunk, lazyChunk } from "../utils/lazyChunk";

type MonacoEditorModule = typeof import("./MonacoEditor");

/**
 * The editor (Monaco and sql-formatter, most of the webview code). The build
 * emits it as dist/webview/MonacoEditor.js; it loads when an editor is shown.
 * The Table Viewer defers MonacoEditor.css (an inert link, see
 * webviewShell.ts): the first load activates it in its cascade position and
 * resolves once both are in.
 */
export function createMonacoEditorChunk(
  importEditor: () => Promise<MonacoEditorModule>,
): LazyChunk<MonacoEditorModule> {
  // Kept while pending or loaded, dropped on a failure: the next load() (a
  // Retry or the next dialog) then fetches the stylesheet again, even when the
  // editor itself is already in.
  let styles: Promise<void> | undefined;
  const chunk = lazyChunk(() => {
    const editor = importEditor();
    return styles
      ? Promise.all([editor, styles]).then(([module]) => module)
      : editor;
  });
  return {
    load() {
      styles ??= activateStyles(() => {
        styles = undefined;
      });
      return chunk.load();
    },
    loaded: chunk.loaded,
  };
}

export const monacoEditorChunk = createMonacoEditorChunk(
  () => import("./MonacoEditor"),
);

function activateStyles(onError: () => void) {
  const link = document.head.querySelector<HTMLLinkElement>(
    "link[data-monaco-href]",
  );
  const href = link?.dataset.monacoHref;
  if (!link || !href) return;

  // A failed stylesheet still resolves: an unstyled editor, as a failed eager
  // link gave, rather than no editor. A failed link never loads again, so a
  // fresh inert one keeps its cascade place for the next attempt.
  return new Promise<void>((resolve) => {
    link.onload = () => resolve();
    link.onerror = () => {
      console.error("[RapiDB] Failed to load Monaco editor styles:", href);
      const fresh = document.createElement("link");
      fresh.dataset.monacoHref = href;
      link.replaceWith(fresh);
      onError();
      resolve();
    };
    link.rel = "stylesheet";
    link.href = href;
  });
}
