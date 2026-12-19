import { lazyChunk } from "../utils/lazyChunk";

/**
 * The editor (Monaco and sql-formatter, most of the webview code). The build
 * emits it as dist/webview/MonacoEditor.js; it loads when an editor is shown.
 */
export const monacoEditorChunk = lazyChunk(() => import("./MonacoEditor"));
