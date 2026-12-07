import { beforeEach, describe, expect, it, vi } from "vitest";
import type { McpServiceStatus } from "../../src/extension/mcp/mcpService";
import type {
  McpExposureSource,
  McpStatusSource,
} from "../../src/extension/mcp/mcpStatusBar";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import {
  createMockVscodeModule,
  MockEventEmitter,
  type MockStatusBarItem,
  type MockVscodeState,
} from "../support/mockVscode";

let vscode: { state: MockVscodeState; module: Record<string, unknown> };

beforeEach(() => {
  vi.resetModules();
  vscode = createMockVscodeModule();
  vi.doMock("vscode", () => vscode.module);
});

function connection(
  id: string,
  access: Pick<ConnectionConfig, "mcpAccess" | "readOnly"> = {},
): ConnectionConfig {
  return { id, name: id, type: "pg", ...access };
}

function setup(
  initial: McpServiceStatus,
  connections: ConnectionConfig[] = [],
) {
  const statusChanged = new MockEventEmitter<void>();
  const connectionsChanged = new MockEventEmitter<void>();
  let status = initial;
  let list = connections;
  const service: McpStatusSource = {
    getStatus: () => status,
    onDidChangeStatus: statusChanged.event,
  };
  const manager: McpExposureSource = {
    getConnections: () => list,
    isConnectionExposedToMcp: (c) =>
      c.mcpAccess === "readOnly" || c.mcpAccess === "readWrite",
    isConnectionWritableByMcp: (c) =>
      c.mcpAccess === "readWrite" && c.readOnly !== true,
    onDidChangeConnections: connectionsChanged.event,
  };
  return {
    service,
    manager,
    setStatus(next: McpServiceStatus) {
      status = next;
      statusChanged.fire();
    },
    setConnections(next: ConnectionConfig[]) {
      list = next;
      connectionsChanged.fire();
    },
  };
}

function tooltipOf(item: MockStatusBarItem): string {
  return item.tooltip ?? "";
}

const RUNNING: McpServiceStatus = {
  state: "running",
  url: "http://127.0.0.1:43123/mcp",
  port: 43123,
};

describe("MCP status bar item", () => {
  async function create(fixture: ReturnType<typeof setup>) {
    const { createMcpStatusBarItem } = await import(
      "../../src/extension/mcp/mcpStatusBar"
    );
    const disposable = createMcpStatusBarItem(fixture.service, fixture.manager);
    const [item] = vscode.state.statusBarItems;
    return { item, disposable };
  }

  it("stays out of the status bar while the server is turned off", async () => {
    const { item } = await create(setup({ state: "disabled" }));

    expect(item.visible).toBe(false);
  });

  it("shows the running server with its address and what it exposes", async () => {
    const fixture = setup({ state: "disabled" }, [
      connection("a", { mcpAccess: "readOnly" }),
      connection("b", { mcpAccess: "readWrite" }),
      connection("c", { mcpAccess: "readWrite", readOnly: true }),
      connection("d"),
    ]);
    const { item } = await create(fixture);

    fixture.setStatus(RUNNING);

    const alignment = vscode.module.StatusBarAlignment as { Right: number };
    expect(item.visible).toBe(true);
    expect(item.alignment).toBe(alignment.Right);
    expect(item.name).toBe("RapiDB MCP Server");
    expect(item.text).toBe("$(radio-tower) RapiDB MCP");
    expect(item.accessibilityInformation?.label).toBe("RapiDB MCP: running");
    expect(item.backgroundColor).toBeUndefined();
    expect(item.command).toBe("rapidb.showMcpActions");
    const tooltip = tooltipOf(item);
    expect(tooltip).toContain("running at http://127.0.0.1:43123/mcp");
    expect(tooltip).toContain(
      "3 connections open to MCP, 1 of them read-write",
    );
  });

  it("keeps the count of exposed connections current", async () => {
    const fixture = setup(RUNNING, []);
    const { item } = await create(fixture);
    expect(tooltipOf(item)).toContain("No connection is open to MCP.");

    fixture.setConnections([connection("a", { mcpAccess: "readOnly" })]);

    expect(tooltipOf(item)).toContain(
      "1 connection open to MCP, all read-only.",
    );
  });

  it.each([
    [
      { state: "starting" },
      "$(loading~spin) RapiDB MCP",
      undefined,
      "is starting",
      "starting",
    ],
    [
      {
        state: "servedElsewhere",
        port: 3000,
        url: "http://127.0.0.1:3000/mcp",
      },
      "$(radio-tower) RapiDB MCP",
      "statusBarItem.warningBackground",
      "Another VS Code window serves RapiDB MCP on port 3000",
      "served by another window",
    ],
    [
      { state: "portInUse", port: 3000 },
      "$(error) RapiDB MCP",
      "statusBarItem.errorBackground",
      "port 3000, set in rapidb.mcp.port, is already in use",
      "port in use",
    ],
    [
      { state: "portDenied", port: 23 },
      "$(error) RapiDB MCP",
      "statusBarItem.errorBackground",
      "port 23, set in rapidb.mcp.port, is not allowed by the system",
      "port not allowed",
    ],
    [
      { state: "untrusted" },
      "$(shield) RapiDB MCP",
      undefined,
      "untrusted workspace",
      "untrusted workspace",
    ],
    [
      { state: "stopped" },
      "$(warning) RapiDB MCP",
      "statusBarItem.warningBackground",
      "could not be started",
      "not started",
    ],
  ] as const)("shows %o", async (status, text, background, reason, label) => {
    const fixture = setup(RUNNING);
    const { item } = await create(fixture);

    fixture.setStatus(status);

    expect(item.visible).toBe(true);
    expect(item.text).toBe(text);
    expect(item.backgroundColor?.id).toBe(background);
    expect(tooltipOf(item)).toContain(reason);
    expect(item.accessibilityInformation?.label).toBe(`RapiDB MCP: ${label}`);
  });

  it("hides again when the server is turned off and goes away on dispose", async () => {
    const fixture = setup(RUNNING);
    const { item, disposable } = await create(fixture);

    fixture.setStatus({ state: "disabled" });
    expect(item.visible).toBe(false);

    disposable.dispose();
    fixture.setStatus(RUNNING);
    expect(item.disposed).toBe(true);
    expect(item.visible).toBe(false);
  });
});

describe("MCP actions", () => {
  async function showActions(status: McpServiceStatus) {
    const { showMcpActions } = await import(
      "../../src/extension/mcp/mcpStatusBar"
    );
    await showMcpActions(setup(status).service);
    const [items, options] = vscode.state.showQuickPick.mock.calls[0] as [
      Array<{ label: string }>,
      { title: string },
    ];
    return { labels: items.map((item) => item.label), options };
  }

  it.each([
    RUNNING,
    {
      state: "servedElsewhere",
      port: 3000,
      url: "http://127.0.0.1:3000/mcp",
    },
  ] as const)("offers the config, the token and the settings while %o", async (status) => {
    const { labels } = await showActions(status);

    expect(labels).toEqual([
      "$(copy) Copy MCP Config",
      "$(key) Reset MCP Token",
      "$(gear) Open MCP Settings",
    ]);
  });

  it.each([
    "disabled",
    "starting",
    "untrusted",
    "stopped",
  ] as const)("offers no config to copy while %s", async (state) => {
    const { labels } = await showActions({ state });

    expect(labels).toEqual([
      "$(key) Reset MCP Token",
      "$(gear) Open MCP Settings",
    ]);
  });

  it.each([
    ["$(copy) Copy MCP Config", ["rapidb.copyMcpConfig"]],
    ["$(key) Reset MCP Token", ["rapidb.resetMcpToken"]],
    [
      "$(gear) Open MCP Settings",
      ["workbench.action.openSettings", "rapidb.mcp"],
    ],
  ])("runs %s when it is chosen", async (label, command) => {
    vscode.state.showQuickPick.mockImplementation(
      async (items: Array<{ label: string }>) =>
        items.find((item) => item.label === label),
    );

    await showActions(RUNNING);

    expect(vscode.state.executeCommand.mock.calls).toEqual([command]);
  });

  it("does nothing when dismissed", async () => {
    await showActions(RUNNING);

    expect(vscode.state.executeCommand).not.toHaveBeenCalled();
  });

  it.each([
    [RUNNING, "RapiDB MCP: running"],
    [{ state: "portDenied", port: 23 }, "RapiDB MCP: port not allowed"],
    [{ state: "disabled" }, "RapiDB MCP: turned off"],
  ] as const)("names the state %o in the title", async (status, title) => {
    const { options } = await showActions(status);

    expect(options.title).toBe(title);
  });
});
