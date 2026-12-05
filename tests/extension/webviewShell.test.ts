import { describe, expect, it, vi } from "vitest";
import { createPanelWebviewOptions } from "../../src/extension/panels/panelRetentionPolicy";
import { createWebviewShell } from "../../src/extension/panels/webviewShell";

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

function buildShell(extraCspDirectives: string[] = []): string {
  const webview = {
    cspSource: "vscode-webview-resource:",
    asWebviewUri: vi.fn(() => "vscode-webview-resource:/asset"),
  };

  return createWebviewShell({
    context: { extensionUri: {} } as never,
    webview: webview as never,
    title: "CSP test",
    initialState: { view: "table" } as never,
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
      `<script nonce="${nonce}" src="vscode-webview-resource:/asset">`,
    );
  });
});

// VS Code re-renders a webview's current HTML when its content options
// change. A panel created with other options than the shell then sets had its
// empty initial HTML rendered first, and VS Code logged "created a webview
// without a content security policy" for each such panel.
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
