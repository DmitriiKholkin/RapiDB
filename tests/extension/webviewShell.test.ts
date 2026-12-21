import { describe, expect, it, vi } from "vitest";
import { createPanelWebviewOptions } from "../../src/extension/panels/panelRetentionPolicy";
import { createWebviewShell } from "../../src/extension/panels/webviewShell";
import type { WebviewInitialState } from "../../src/shared/webviewContracts";

const vscodeMock = vi.hoisted(() => ({
  module: {
    Uri: {
      joinPath: vi.fn((_base: unknown, ...segments: string[]) => ({
        segments,
      })),
    },
  },
}));

vi.mock("vscode", () => vscodeMock.module);

function buildShell(
  extraCspDirectives: string[] = [],
  view: WebviewInitialState["view"] = "table",
): string {
  const webview = {
    cspSource: "vscode-webview-resource:",
    asWebviewUri: vi.fn(
      ({ segments }: { segments: string[] }) =>
        `vscode-webview-resource:/${segments.join("/")}`,
    ),
  };

  return createWebviewShell({
    context: { extensionUri: {} } as never,
    webview: webview as never,
    title: "CSP test",
    initialState: { view } as never,
    extraCspDirectives,
  });
}

function readCsp(html: string): string {
  const match = html.match(
    /<meta http-equiv="Content-Security-Policy" content="([^"]+)" \/>/,
  );
  if (!match) {
    throw new Error("Webview shell did not include a CSP meta tag");
  }
  return match[1];
}

describe("webview CSP", () => {
  it("allows blob workers only when requested and keeps scripts nonce-only", () => {
    const defaultCsp = readCsp(buildShell());
    expect(defaultCsp).toContain("default-src 'none'");
    expect(defaultCsp).not.toContain("worker-src");

    const tableHtml = buildShell(["worker-src blob:"]);
    const tableCsp = readCsp(tableHtml);
    expect(tableCsp.split("; ")).toContain("worker-src blob:");
    const scriptPolicy = tableCsp
      .split("; ")
      .find((directive) => directive.startsWith("script-src "));
    expect(scriptPolicy).toMatch(
      /^script-src 'nonce-([^']+)' vscode-webview-resource:$/,
    );
    const nonce = scriptPolicy?.match(/^script-src 'nonce-([^']+)'/)?.[1];
    expect(tableCsp).not.toContain("'unsafe-eval'");
    expect(tableHtml).toContain(`<script nonce="${nonce}">`);
    expect(tableHtml).toContain(
      `<script type="module" nonce="${nonce}" src="vscode-webview-resource:/dist/webview/main.js">`,
    );
  });

  it.each([
    ["table", ["main.css"]],
    ["query", ["MonacoEditor.css", "main.css"]],
    ["mcpWriteReview", ["MonacoEditor.css", "main.css"]],
    ["erd", ["xyflow.css", "main.css"]],
  ] as const)("links the stylesheets the %s view needs", (view, files) => {
    const html = buildShell([], view);
    const links = [
      ...html.matchAll(/<link rel="stylesheet" href="([^"]+)"/g),
    ].map(([, href]) => href);
    expect(links).toEqual(
      files.map((file) => `vscode-webview-resource:/dist/webview/${file}`),
    );
    if (view === "table") {
      expect(html).toMatch(
        /data-monaco-href="vscode-webview-resource:\/dist\/webview\/MonacoEditor\.css".*main\.css/s,
      );
    } else {
      expect(html).not.toContain("data-monaco-href");
    }
  });
});

describe("webview content options", () => {
  it.each([
    false,
    true,
  ])("creates panels with the options the shell sets (media root: %s)", (includeMediaRoot) => {
    const context = { extensionUri: { path: "/ext" } } as never;
    const webview = {
      cspSource: "vscode-webview-resource:",
      asWebviewUri: vi.fn(() => "vscode-webview-resource:/asset"),
      options: undefined as unknown,
    };
    const created = createPanelWebviewOptions("retain", {
      extensionUri: { path: "/ext" } as never,
      includeMediaRoot,
    });
    createWebviewShell({
      context,
      webview: webview as never,
      title: "Options test",
      initialState: { view: "table" } as never,
      includeMediaRoot,
    });
    const { retainContextWhenHidden, ...contentOptions } = created;
    expect(retainContextWhenHidden).toBe(true);
    expect(contentOptions.localResourceRoots).toHaveLength(
      includeMediaRoot ? 2 : 1,
    );
    expect(webview.options).toEqual(contentOptions);
  });
});
