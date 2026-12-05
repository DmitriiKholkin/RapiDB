import * as vscode from "vscode";

export interface WebviewContentResources {
  extensionUri: vscode.Uri;
  includeMediaRoot?: boolean;
  extraLocalResourceRoots?: vscode.Uri[];
}

// Changing these after panel creation can re-render its initial HTML without a CSP.
export function webviewContentOptions({
  extensionUri,
  includeMediaRoot = false,
  extraLocalResourceRoots = [],
}: WebviewContentResources): vscode.WebviewOptions {
  return {
    enableScripts: true,
    localResourceRoots: [
      vscode.Uri.joinPath(extensionUri, "dist"),
      ...(includeMediaRoot ? [vscode.Uri.joinPath(extensionUri, "media")] : []),
      ...extraLocalResourceRoots,
    ],
  };
}
