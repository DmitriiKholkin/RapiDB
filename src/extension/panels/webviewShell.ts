import { randomUUID } from "node:crypto";
import * as vscode from "vscode";
import type { WebviewInitialState } from "../../shared/webviewContracts";
import { webviewContentOptions } from "./webviewContentOptions";

interface WebviewShellOptions {
  context: vscode.ExtensionContext;
  webview: vscode.Webview;
  title: string;
  initialState: WebviewInitialState;
  includeMediaRoot?: boolean;
  extraLocalResourceRoots?: vscode.Uri[];
  extraCspDirectives?: string[];
  htmlStyles?: string;
  bodyStyles?: string;
  rootStyles?: string;
  extraStyles?: string;
}

export const FULLSCREEN_WEBVIEW_SHELL_LAYOUT = Object.freeze({
  htmlStyles: "height: 100%; overflow: hidden;",
  bodyStyles: "height: 100%; overflow: hidden;",
  rootStyles: "height: 100vh; overflow: hidden;",
});

export const APP_WEBVIEW_SHELL_LAYOUT = Object.freeze({
  htmlStyles: "height: 100%; overflow: hidden;",
  bodyStyles: "height: 100%; overflow: hidden;",
  rootStyles: "height: 100vh;",
});

export const WEBVIEW_SCROLLBAR_STYLES = `
  ::-webkit-scrollbar { width: 8px; height: 8px; }
  ::-webkit-scrollbar-track { background: transparent; }
  ::-webkit-scrollbar-thumb { background: var(--vscode-scrollbarSlider-background); border-radius: 4px; }
  ::-webkit-scrollbar-thumb:hover { background: var(--vscode-scrollbarSlider-hoverBackground); }
`;

export const MONACO_SCROLLBAR_STYLES = `
  .monaco-editor .scrollbar .slider { background: var(--vscode-scrollbarSlider-background) !important; border-radius: 4px; }
  .monaco-editor .scrollbar .slider:hover { background: var(--vscode-scrollbarSlider-hoverBackground) !important; }
`;

// Stylesheets of the split webview build (see webviewConfig in
// esbuild.config.mjs). Keep view styles before main.css (codicons).
const VIEW_STYLESHEETS: Readonly<
  Record<WebviewInitialState["view"], readonly string[]>
> = {
  query: ["MonacoEditor.css", "main.css"],
  table: ["main.css"],
  mcpWriteReview: ["MonacoEditor.css", "main.css"],
  erd: ["xyflow.css", "main.css"],
  connection: ["main.css"],
};

function escapeHtml(value: string): string {
  return value
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function serializeInitialState(initialState: WebviewInitialState): string {
  return JSON.stringify(initialState)
    .replace(/&/g, "\\u0026")
    .replace(/</g, "\\u003c")
    .replace(/>/g, "\\u003e")
    .replace(/\u2028/g, "\\u2028")
    .replace(/\u2029/g, "\\u2029");
}

export function createWebviewShell({
  context,
  webview,
  title,
  initialState,
  includeMediaRoot = false,
  extraLocalResourceRoots = [],
  extraCspDirectives = [],
  htmlStyles = "",
  bodyStyles = "",
  rootStyles = "height: 100vh; overflow: auto;",
  extraStyles = "",
}: WebviewShellOptions): string {
  webview.options = webviewContentOptions({
    extensionUri: context.extensionUri,
    includeMediaRoot,
    extraLocalResourceRoots,
  });

  const webviewAsset = (file: string) =>
    webview.asWebviewUri(
      vscode.Uri.joinPath(context.extensionUri, "dist", "webview", file),
    );
  // Reserve Monaco's place in the cascade without fetching it until a table
  // dialog opens. Query and MCP review both mount an editor immediately.
  const deferredEditor =
    initialState.view === "table"
      ? `<link data-monaco-href="${escapeHtml(String(webviewAsset("MonacoEditor.css")))}" />`
      : "";
  const stylesheets = VIEW_STYLESHEETS[initialState.view]
    .map((file) => `<link rel="stylesheet" href="${webviewAsset(file)}" />`)
    .join("\n  ");
  const nonce = randomUUID();
  const csp = [
    "default-src 'none'",
    ...extraCspDirectives,
    `script-src 'nonce-${nonce}' ${webview.cspSource}`,
    `style-src ${webview.cspSource} 'unsafe-inline'`,
    `font-src ${webview.cspSource} data:`,
    `img-src ${webview.cspSource} https: data:`,
  ].join("; ");

  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <meta http-equiv="Content-Security-Policy" content="${csp}" />
  <title>${escapeHtml(title)}</title>
  ${deferredEditor}
  ${stylesheets}
  <style nonce="${nonce}">
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
    html { ${htmlStyles} }
    body {
      background: var(--vscode-editor-background);
      color: var(--vscode-foreground);
      font-family: var(--vscode-font-family, system-ui, sans-serif);
      font-size: var(--vscode-font-size, 13px);
      ${bodyStyles}
    }
    #root { ${rootStyles} }
    ${extraStyles}
  </style>
</head>
<body>
  <div id="root"></div>
  <script nonce="${nonce}">
    window.__RAPIDB_INITIAL_STATE__ = ${serializeInitialState(initialState)};
  </script>
  <script type="module" nonce="${nonce}" src="${webviewAsset("main.js")}"></script>
</body>
</html>`;
}
