import type * as vscode from "vscode";
import type { PanelRetentionMode } from "../../shared/webviewContracts";
import {
  type WebviewContentResources,
  webviewContentOptions,
} from "./webviewContentOptions";

export function shouldRetainContextWhenHidden(
  mode: PanelRetentionMode,
): boolean {
  return mode === "retain";
}

export function createPanelWebviewOptions(
  mode: PanelRetentionMode,
  resources: WebviewContentResources,
): vscode.WebviewOptions & vscode.WebviewPanelOptions {
  return {
    ...webviewContentOptions(resources),
    retainContextWhenHidden: shouldRetainContextWhenHidden(mode),
  };
}
