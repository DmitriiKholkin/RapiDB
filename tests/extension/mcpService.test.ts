import { createServer, Server, type Socket } from "node:net";
import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  onTestFinished,
  vi,
} from "vitest";
import type { McpService } from "../../src/extension/mcp/mcpService";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";

const host = vi.hoisted(() => {
  type Listener<T> = (value: T) => void;
  const state = {
    settings: { enabled: false, port: 0 } as {
      enabled: unknown;
      port: unknown;
    },
    trusted: true,
    hasLanguageModelApi: true,
    configurationListeners: new Set<
      Listener<{ affectsConfiguration(section: string): boolean }>
    >(),
    trustListeners: new Set<Listener<void>>(),
    secretListeners: new Set<Listener<{ key: string }>>(),
    secrets: new Map<string, string>(),
    // Each read of Secret Storage takes the value of the moment it was
    // asked for, and answers once the next gate here (if any) opens.
    secretReadGates: [] as Promise<void>[],
    secretReads: 0,
    failSecretRead: false,
    // A store takes effect at once, and answers once its gate opens.
    secretStoreGates: [] as Promise<void>[],
    failSecretStore: false,
    providers: [] as Array<{
      id: string;
      provider: {
        onDidChangeMcpServerDefinitions?: (listener: () => void) => unknown;
        provideMcpServerDefinitions(): unknown;
      };
      disposed: boolean;
    }>,
    clipboard: [] as string[],
    warnings: [] as string[],
    warningOptions: [] as unknown[],
    errors: [] as string[],
    information: [] as string[],
    commands: [] as unknown[][],
    warningChoice: undefined as string | undefined,
  };
  const subscribe =
    <T>(listeners: Set<Listener<T>>) =>
    (listener: Listener<T>) => {
      listeners.add(listener);
      return { dispose: () => listeners.delete(listener) };
    };
  return { state, subscribe };
});

vi.mock("vscode", async () => {
  const { MockEventEmitter } = await import("../support/mockVscode");
  const { state, subscribe } = host;
  class McpHttpServerDefinition {
    constructor(
      readonly label: string,
      readonly uri: { toString(): string },
      readonly headers: Record<string, string>,
      readonly version?: string,
    ) {}
  }
  return {
    EventEmitter: MockEventEmitter,
    McpHttpServerDefinition,
    Uri: { parse: (value: string) => ({ toString: () => value }) },
    workspace: {
      get isTrusted() {
        return state.trusted;
      },
      getConfiguration: () => ({
        get: (key: string, fallback: unknown) =>
          key === "mcp.enabled"
            ? state.settings.enabled
            : key === "mcp.port"
              ? state.settings.port
              : fallback,
      }),
      onDidChangeConfiguration: subscribe(state.configurationListeners),
      onDidGrantWorkspaceTrust: subscribe(state.trustListeners),
    },
    window: {
      showWarningMessage: async (message: string, ...rest: unknown[]) => {
        state.warnings.push(message);
        state.warningOptions.push(rest);
        return state.warningChoice;
      },
      showErrorMessage: async (message: string) => {
        state.errors.push(message);
      },
      showInformationMessage: async (message: string) => {
        state.information.push(message);
      },
    },
    commands: {
      executeCommand: async (...args: unknown[]) => {
        state.commands.push(args);
      },
    },
    env: {
      clipboard: {
        writeText: async (text: string) => {
          state.clipboard.push(text);
        },
      },
    },
    get lm() {
      return state.hasLanguageModelApi
        ? {
            registerMcpServerDefinitionProvider: (
              id: string,
              provider: (typeof state.providers)[number]["provider"],
            ) => {
              const entry = { id, provider, disposed: false };
              state.providers.push(entry);
              return {
                dispose: () => {
                  entry.disposed = true;
                },
              };
            },
          }
        : undefined;
    },
  };
});

const INITIALIZE = JSON.stringify({
  jsonrpc: "2.0",
  id: 1,
  method: "initialize",
  params: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "service-test", version: "1.0.0" },
  },
});

function createContext() {
  const { state } = host;
  return {
    subscriptions: [],
    extension: { packageJSON: { version: "9.9.9" } },
    secrets: {
      get: async (key: string) => {
        if (state.failSecretRead) throw new Error("keychain is locked");
        const value = state.secrets.get(key);
        state.secretReads += 1;
        const gate = state.secretReadGates.shift();
        if (gate) await gate;
        return value;
      },
      store: async (key: string, value: string) => {
        if (state.failSecretStore) throw new Error("keychain is locked");
        state.secrets.set(key, value);
        for (const listener of state.secretListeners) listener({ key });
        const gate = state.secretStoreGates.shift();
        if (gate) await gate;
      },
      delete: async (key: string) => {
        state.secrets.delete(key);
      },
      onDidChange: host.subscribe(state.secretListeners),
    },
  };
}

function post(url: string, token: string | undefined): Promise<Response> {
  return fetch(url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
      ...(token ? { authorization: `Bearer ${token}` } : {}),
    },
    body: INITIALIZE,
  });
}

// How often a test service tries a taken port again.
const RETRY_MS = 20;

// That nothing happened can only be waited for: long enough for ten retries.
function afterRetries(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, RETRY_MS * 10));
}

function fireConfigurationChange(section = "rapidb.mcp"): void {
  for (const listener of host.state.configurationListeners) {
    listener({
      affectsConfiguration: (candidate) =>
        candidate === section || section.startsWith(`${candidate}.`),
    });
  }
}

describe("McpService", () => {
  const services: McpService[] = [];
  const blockers: Server[] = [];
  let logs: LogRecord[];
  let restoreLogger: () => void;

  async function createService({
    awaitStart = true,
    portRetryMs = 60_000,
  } = {}): Promise<McpService> {
    const { McpService: Service } = await import(
      "../../src/extension/mcp/mcpService"
    );
    const service = new Service(
      createContext() as never,
      { getConnections: () => [] } as never,
      { portRetryMs },
    );
    services.push(service);
    if (awaitStart) await service.refresh();
    return service;
  }

  function runningUrl(service: McpService): string {
    const status = service.getStatus();
    if (status.state !== "running") {
      throw new Error(`expected a running server, got ${status.state}`);
    }
    return status.url;
  }

  beforeEach(() => {
    const { state } = host;
    state.settings = { enabled: false, port: 0 };
    state.trusted = true;
    state.hasLanguageModelApi = true;
    state.failSecretRead = false;
    state.failSecretStore = false;
    state.warningChoice = undefined;
    state.secrets.clear();
    state.secretReadGates.length = 0;
    state.secretReads = 0;
    state.secretStoreGates.length = 0;
    state.configurationListeners.clear();
    state.trustListeners.clear();
    state.secretListeners.clear();
    for (const list of [
      state.providers,
      state.clipboard,
      state.warnings,
      state.warningOptions,
      state.errors,
      state.information,
      state.commands,
    ]) {
      list.length = 0;
    }
    logs = [];
    restoreLogger = installLoggerSink((record) => logs.push(record));
  });

  afterEach(async () => {
    restoreLogger();
    await Promise.all(services.splice(0).map((service) => service.stop()));
    await Promise.all(
      blockers
        .splice(0)
        .map(
          (blocker) =>
            new Promise<void>((resolve) => blocker.close(() => resolve())),
        ),
    );
  });

  it("does not listen, create a token or announce a server while disabled", async () => {
    const service = await createService();

    expect(service.getStatus()).toEqual({ state: "disabled" });
    expect(host.state.secrets.size).toBe(0);
    expect(host.state.providers).toHaveLength(1);
    expect(host.state.providers[0].id).toBe("rapidb.mcpServer");
    expect(
      host.state.providers[0].provider.provideMcpServerDefinitions(),
    ).toEqual([]);
  });

  it("serves on the loopback address with a persisted random token once enabled", async () => {
    host.state.settings.enabled = true;
    const service = await createService();
    const url = runningUrl(service);
    const token = host.state.secrets.get("rapidb.mcp.token");

    expect(url).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/mcp$/);
    expect(token).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(Buffer.from(token ?? "", "base64url")).toHaveLength(32);
    expect((await post(url, token)).status).toBe(200);
    expect((await post(url, undefined)).status).toBe(401);
    expect((await post(url, "wrong")).status).toBe(401);
    expect(JSON.stringify(logs)).not.toContain(token);

    const [definition] =
      host.state.providers[0].provider.provideMcpServerDefinitions() as Array<{
        label: string;
        uri: { toString(): string };
        headers: Record<string, string>;
        version: string;
      }>;
    expect(definition.label).toBe("RapiDB");
    expect(definition.uri.toString()).toBe(url);
    expect(definition.headers).toEqual({ Authorization: `Bearer ${token}` });
    expect(definition.version).toBe("9.9.9");
  });

  it("keeps the token across restarts so a configured client keeps working", async () => {
    host.state.settings.enabled = true;
    const first = await createService();
    const token = host.state.secrets.get("rapidb.mcp.token");
    await first.stop();

    const second = await createService();

    expect(host.state.secrets.get("rapidb.mcp.token")).toBe(token);
    expect((await post(runningUrl(second), token)).status).toBe(200);
  });

  it("replaces a stored token that is too weak to be one of its own", async () => {
    host.state.settings.enabled = true;
    host.state.secrets.set("rapidb.mcp.token", "short");

    const service = await createService();

    const token = host.state.secrets.get("rapidb.mcp.token");
    expect(token).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect((await post(runningUrl(service), "short")).status).toBe(401);
  });

  it("still starts with a session-only token when Secret Storage cannot be written", async () => {
    host.state.settings.enabled = true;
    host.state.failSecretStore = true;

    const service = await createService();

    expect(service.getStatus().state).toBe("running");
    expect(host.state.secrets.size).toBe(0);
    expect(logs.some((record) => record.level === "warn")).toBe(true);
  });

  it("starts and stops with the setting and tells the editor each time", async () => {
    const service = await createService();
    let changes = 0;
    host.state.providers[0].provider.onDidChangeMcpServerDefinitions?.(() => {
      changes += 1;
    });

    host.state.settings.enabled = true;
    fireConfigurationChange("rapidb.mcp.enabled");
    await service.refresh();
    const url = runningUrl(service);
    expect(changes).toBe(1);

    host.state.settings.enabled = false;
    fireConfigurationChange("rapidb.mcp.enabled");
    await service.refresh();

    expect(service.getStatus()).toEqual({ state: "disabled" });
    expect(changes).toBe(2);
    await expect(
      post(url, host.state.secrets.get("rapidb.mcp.token")),
    ).rejects.toThrow();
    expect(
      host.state.providers[0].provider.provideMcpServerDefinitions(),
    ).toEqual([]);
  });

  it("tells status listeners about every state it moves to", async () => {
    const blocker = createServer((socket) => socket.resume());
    blockers.push(blocker);
    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", () => resolve()),
    );
    const taken = (blocker.address() as { port: number }).port;
    host.state.trusted = false;
    const service = await createService();
    const seen: string[] = [];
    service.onDidChangeStatus(() => {
      const { state } = service.getStatus();
      if (seen.at(-1) !== state) seen.push(state);
    });
    // A taken port is asked who holds it, which a silent holder answers
    // only by the question's time limit.
    const settle = (state: string) =>
      vi.waitFor(() => expect(seen.at(-1)).toBe(state), { timeout: 5_000 });

    // Only the editor's own events; nothing here calls refresh().
    host.state.settings.enabled = true;
    fireConfigurationChange("rapidb.mcp.enabled");
    await settle("untrusted");
    host.state.trusted = true;
    for (const listener of host.state.trustListeners) listener();
    await settle("running");
    host.state.settings.port = taken;
    fireConfigurationChange("rapidb.mcp.port");
    await settle("portInUse");
    host.state.settings.enabled = false;
    fireConfigurationChange("rapidb.mcp.enabled");
    await settle("disabled");

    expect(seen).toEqual([
      "untrusted",
      "starting",
      "running",
      // The old server is closed before the new port is tried.
      "starting",
      "portInUse",
      "disabled",
    ]);
  });

  it.each([
    [
      "turned off",
      "disabled",
      () => {
        host.state.settings.enabled = false;
      },
    ],
    [
      "moved to another port",
      "starting",
      () => {
        host.state.settings.port = 0;
      },
    ],
  ])("stops saying it runs as soon as it is %s, not once the old server closed", async (_label, next, change) => {
    host.state.settings = { enabled: true, port: 0 };
    const service = await createService();
    // A fixed port, so that setting 0 again is a move.
    host.state.settings.port = Number(new URL(runningUrl(service)).port);
    fireConfigurationChange("rapidb.mcp.port");
    await service.refresh();
    logs.length = 0;
    const seen: Array<{ state: string; closed: boolean }> = [];
    service.onDidChangeStatus(() =>
      seen.push({
        state: service.getStatus().state,
        closed: logs.some((r) => r.message === "RapiDB MCP server stopped"),
      }),
    );

    change();
    fireConfigurationChange("rapidb.mcp");
    await service.refresh();

    expect(seen).toContainEqual({ state: next, closed: false });
  });

  it("says it is starting, not that it failed, until the first start ends", async () => {
    let open!: () => void;
    host.state.secretReadGates.push(
      new Promise<void>((resolve) => {
        open = resolve;
      }),
    );
    host.state.settings.enabled = true;
    const service = await createService({ awaitStart: false });

    expect(service.getStatus()).toEqual({ state: "starting" });

    open();
    await service.refresh();
    expect(service.getStatus().state).toBe("running");
  });

  it("does not report an old port problem again while it retries", async () => {
    const blocker = createServer((socket) => socket.resume());
    blockers.push(blocker);
    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", () => resolve()),
    );
    const taken = (blocker.address() as { port: number }).port;
    host.state.settings = { enabled: true, port: taken };
    const service = await createService();
    expect(service.getStatus().state).toBe("portInUse");
    host.state.settings.enabled = false;
    fireConfigurationChange("rapidb.mcp.enabled");
    await service.refresh();
    await new Promise<void>((resolve) => blocker.close(() => resolve()));
    blockers.splice(blockers.indexOf(blocker), 1);
    const seen: string[] = [];
    service.onDidChangeStatus(() => seen.push(service.getStatus().state));

    host.state.settings.enabled = true;
    fireConfigurationChange("rapidb.mcp.enabled");
    await service.refresh();

    expect(seen).not.toContain("portInUse");
    expect(seen.at(-1)).toBe("running");
  });

  it("ignores unrelated setting changes", async () => {
    host.state.settings.enabled = true;
    const service = await createService();
    const url = runningUrl(service);

    fireConfigurationChange("rapidb.queryRowLimit");
    await service.refresh();

    expect(runningUrl(service)).toBe(url);
  });

  it("never runs in an untrusted workspace and starts when trust is granted", async () => {
    host.state.settings.enabled = true;
    host.state.trusted = false;
    const service = await createService();

    expect(service.getStatus()).toEqual({ state: "untrusted" });
    expect(host.state.secrets.size).toBe(0);
    await service.copyClientConfig();
    expect(host.state.clipboard).toEqual([]);
    expect(host.state.warnings).toEqual([
      "The RapiDB MCP server does not run in an untrusted workspace.",
    ]);

    host.state.trusted = true;
    for (const listener of host.state.trustListeners) listener();
    await service.refresh();

    expect(service.getStatus().state).toBe("running");
  });

  it("restarts on the configured port when it changes", async () => {
    host.state.settings.enabled = true;
    const service = await createService();
    const randomUrl = runningUrl(service);
    const probe = createServer();
    await new Promise<void>((resolve) =>
      probe.listen(0, "127.0.0.1", () => resolve()),
    );
    const free = (probe.address() as { port: number }).port;
    await new Promise<void>((resolve) => probe.close(() => resolve()));

    host.state.settings.port = free;
    fireConfigurationChange("rapidb.mcp.port");
    await service.refresh();

    expect(runningUrl(service)).toBe(`http://127.0.0.1:${free}/mcp`);
    expect(runningUrl(service)).not.toBe(randomUrl);
  });

  it("does not start on another port when the configured one is taken, and says so", async () => {
    const blocker = createServer((socket) => socket.resume());
    blockers.push(blocker);
    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", () => resolve()),
    );
    const taken = (blocker.address() as { port: number }).port;
    host.state.settings = { enabled: true, port: taken };
    let changes = 0;

    const service = await createService();
    host.state.providers[0].provider.onDidChangeMcpServerDefinitions?.(() => {
      changes += 1;
    });

    expect(service.getStatus()).toEqual({ state: "portInUse", port: taken });
    expect(
      host.state.providers[0].provider.provideMcpServerDefinitions(),
    ).toEqual([]);
    expect(
      logs.some(
        (record) =>
          record.level === "warn" &&
          record.message.includes(
            `port ${taken} (rapidb.mcp.port) is already in use`,
          ),
      ),
    ).toBe(true);
    // Said where the user sees it, naming the setting.
    expect(host.state.errors).toEqual([
      expect.stringContaining(
        `port ${taken}, set in rapidb.mcp.port, is already in use`,
      ),
    ]);
    expect(host.state.errors[0]).toContain("does not listen on another port");

    await service.copyClientConfig();
    expect(host.state.clipboard).toEqual([]);
    expect(host.state.warnings).toEqual([
      expect.stringContaining(`port ${taken}, set in rapidb.mcp.port`),
    ]);

    // Once per port, however often the server tries again.
    host.state.settings.enabled = false;
    fireConfigurationChange("rapidb.mcp.enabled");
    await service.refresh();
    host.state.settings.enabled = true;
    fireConfigurationChange("rapidb.mcp.enabled");
    await service.refresh();
    expect(service.getStatus().state).toBe("portInUse");
    expect(host.state.errors).toHaveLength(1);
    expect(changes).toBe(0);

    // Starts once the port is free and the setting is applied again.
    await new Promise<void>((resolve) => blocker.close(() => resolve()));
    blockers.splice(blockers.indexOf(blocker), 1);
    fireConfigurationChange("rapidb.mcp.port");
    await service.refresh();
    expect(runningUrl(service)).toBe(`http://127.0.0.1:${taken}/mcp`);
  });

  describe("a fixed port held by something else", () => {
    // Takes the port; `answer` decides what each connection gets.
    async function holdPort(
      answer: (socket: Socket, nth: number) => void,
    ): Promise<{ port: number; connections: () => number }> {
      let connections = 0;
      const blocker = createServer((socket) => {
        connections += 1;
        answer(socket, connections);
      });
      blockers.push(blocker);
      await new Promise<void>((resolve) =>
        blocker.listen(0, "127.0.0.1", () => resolve()),
      );
      return {
        port: (blocker.address() as { port: number }).port,
        connections: () => connections,
      };
    }

    async function release(port: number): Promise<void> {
      const index = blockers.findIndex(
        (blocker) => (blocker.address() as { port: number }).port === port,
      );
      const [blocker] = blockers.splice(index, 1);
      await new Promise<void>((resolve) => blocker.close(() => resolve()));
    }

    it("starts by itself once the port is free, saying the problem once", async () => {
      const { port, connections } = await holdPort((socket) =>
        socket.destroy(),
      );
      host.state.settings = { enabled: true, port };
      const service = await createService({ portRetryMs: RETRY_MS });
      const seen: string[] = [];
      service.onDidChangeStatus(() => seen.push(service.getStatus().state));
      expect(service.getStatus().state).toBe("portInUse");

      await vi.waitFor(() => expect(connections()).toBeGreaterThan(3));
      await release(port);

      await vi.waitFor(() => expect(service.getStatus().state).toBe("running"));
      expect(runningUrl(service)).toBe(`http://127.0.0.1:${port}/mcp`);
      expect(seen).not.toContain("starting");
      expect(host.state.errors).toHaveLength(1);
      expect(
        logs.filter((record) => record.message.includes("already in use")),
      ).toHaveLength(1);
    });

    it("tells status listeners nothing while its retries change nothing", async () => {
      const { port, connections } = await holdPort((socket) =>
        socket.destroy(),
      );
      host.state.settings = { enabled: true, port };
      const service = await createService({ portRetryMs: RETRY_MS });
      let changes = 0;
      service.onDidChangeStatus(() => {
        changes += 1;
      });
      const before = connections();

      await vi.waitFor(() => expect(connections()).toBeGreaterThan(before + 3));

      expect(service.getStatus().state).toBe("portInUse");
      expect(changes).toBe(0);
    });

    it("does not try again after being turned off while asking who holds the port", async () => {
      let asked!: () => void;
      const asking = new Promise<void>((resolve) => {
        asked = resolve;
      });
      // Answers the first question at once; the retry's question then
      // waits for its time limit, long enough to turn MCP off meanwhile.
      const { port } = await holdPort((socket, nth) => {
        if (nth === 1) return socket.destroy();
        socket.resume();
        asked();
      });
      host.state.settings = { enabled: true, port };
      const service = await createService({
        awaitStart: false,
        portRetryMs: RETRY_MS,
      });
      await asking;

      host.state.settings.enabled = false;
      fireConfigurationChange("rapidb.mcp.enabled");
      await service.refresh();
      await release(port);
      // Turned on again behind its back: only a stray retry would see it.
      host.state.settings.enabled = true;
      await afterRetries();

      await expect(
        post(`http://127.0.0.1:${port}/mcp`, undefined),
      ).rejects.toThrow();
    });
  });

  describe("a fixed port served by another window", () => {
    async function freePort(): Promise<number> {
      const probe = createServer();
      await new Promise<void>((resolve) =>
        probe.listen(0, "127.0.0.1", () => resolve()),
      );
      const { port } = probe.address() as { port: number };
      await new Promise<void>((resolve) => probe.close(() => resolve()));
      return port;
    }

    it("leaves the port to that window and says so softly", async () => {
      const port = await freePort();
      host.state.settings = { enabled: true, port };
      const first = await createService();

      const second = await createService();

      expect(second.getStatus()).toEqual({
        state: "servedElsewhere",
        port,
        url: `http://127.0.0.1:${port}/mcp`,
      });
      expect(host.state.errors).toEqual([]);
      // This window announces no server of its own to the editor.
      expect(
        host.state.providers[1].provider.provideMcpServerDefinitions(),
      ).toEqual([]);
      expect(runningUrl(first)).toBe(`http://127.0.0.1:${port}/mcp`);
    });

    it("copies a config that reaches the other window's server", async () => {
      const port = await freePort();
      host.state.settings = { enabled: true, port };
      await createService();
      const second = await createService();

      await second.copyClientConfig();

      const config = JSON.parse(host.state.clipboard[0]);
      const { url, headers } = config.mcpServers.rapidb;
      expect(url).toBe(`http://127.0.0.1:${port}/mcp`);
      expect((await post(url, headers.Authorization.slice(7))).status).toBe(
        200,
      );
      expect(host.state.information[0]).toContain("another VS Code window");
    });

    it("takes the port over, without a spinner, once that window lets it go", async () => {
      const port = await freePort();
      host.state.settings = { enabled: true, port };
      const first = await createService();
      const second = await createService({ portRetryMs: RETRY_MS });
      const seen: string[] = [];
      second.onDidChangeStatus(() => seen.push(second.getStatus().state));

      await first.stop();

      await vi.waitFor(() => expect(second.getStatus().state).toBe("running"));
      expect(runningUrl(second)).toBe(`http://127.0.0.1:${port}/mcp`);
      expect(seen).not.toContain("starting");
      expect(seen.at(-1)).toBe("running");
      expect(
        host.state.providers[1].provider.provideMcpServerDefinitions(),
      ).toHaveLength(1);
    });

    it("recognizes that window once both hold the same token", async () => {
      const port = await freePort();
      host.state.settings = { enabled: true, port };
      const first = await createService();
      // Stored by a third window; the first has not heard of it yet.
      host.state.secrets.set(
        "rapidb.mcp.token",
        Buffer.alloc(32, 7).toString("base64url"),
      );
      const second = await createService({ portRetryMs: RETRY_MS });
      expect(second.getStatus().state).toBe("portInUse");

      for (const listener of host.state.secretListeners) {
        listener({ key: "rapidb.mcp.token" });
      }

      await vi.waitFor(() =>
        expect(second.getStatus().state).toBe("servedElsewhere"),
      );
      expect(runningUrl(first)).toBe(`http://127.0.0.1:${port}/mcp`);
    });

    it("stops trying once it is turned off", async () => {
      const port = await freePort();
      host.state.settings = { enabled: true, port };
      const first = await createService();
      const second = await createService({ portRetryMs: RETRY_MS });
      host.state.settings.enabled = false;
      fireConfigurationChange("rapidb.mcp.enabled");
      await second.refresh();

      await first.stop();
      host.state.settings.enabled = true;
      await afterRetries();

      // Nothing applied the settings again, so nothing listened.
      await expect(
        post(`http://127.0.0.1:${port}/mcp`, undefined),
      ).rejects.toThrow();
    });
  });

  it("says the configured port is not allowed when the system refuses it", async () => {
    // As macOS answers for a port below 1024 without administrator rights.
    const listen = vi.spyOn(Server.prototype, "listen");
    onTestFinished(() => listen.mockRestore());
    listen.mockImplementationOnce(function (this: Server) {
      process.nextTick(() =>
        this.emit(
          "error",
          Object.assign(
            new Error("listen EACCES: permission denied 127.0.0.1:23"),
            { code: "EACCES" },
          ),
        ),
      );
      return this;
    });
    host.state.settings = { enabled: true, port: 23 };

    const service = await createService();

    expect(service.getStatus()).toEqual({ state: "portDenied", port: 23 });
    expect(host.state.errors).toEqual([
      expect.stringContaining(
        "port 23, set in rapidb.mcp.port, is not allowed by the system",
      ),
    ]);
    expect(host.state.errors[0]).toContain("below 1024");
    expect(
      logs.some(
        (record) =>
          record.level === "warn" &&
          record.message.includes("port 23 (rapidb.mcp.port) is not allowed"),
      ),
    ).toBe(true);
    await service.copyClientConfig();
    expect(host.state.clipboard).toEqual([]);
    expect(host.state.warnings).toEqual([host.state.errors[0]]);
  });

  it("says it again when the same port fails for another reason", async () => {
    const blocker = createServer((socket) => socket.resume());
    blockers.push(blocker);
    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", () => resolve()),
    );
    const taken = (blocker.address() as { port: number }).port;
    host.state.settings = { enabled: true, port: taken };
    const service = await createService();
    const listen = vi.spyOn(Server.prototype, "listen");
    onTestFinished(() => listen.mockRestore());
    listen.mockImplementationOnce(function (this: Server) {
      process.nextTick(() =>
        this.emit(
          "error",
          Object.assign(new Error("listen EACCES"), { code: "EACCES" }),
        ),
      );
      return this;
    });

    await service.refresh();

    expect(service.getStatus()).toEqual({ state: "portDenied", port: taken });
    expect(host.state.errors).toEqual([
      expect.stringContaining("is already in use"),
      expect.stringContaining("is not allowed by the system"),
    ]);
  });

  it("says nothing about ports when the configured one is free or random", async () => {
    host.state.settings.enabled = true;
    const service = await createService();

    await service.copyClientConfig();

    expect(host.state.warnings).toEqual([]);
    expect(host.state.information[0]).toContain(
      "The port changes on every start; set rapidb.mcp.port",
    );
    expect(host.state.information[0]).not.toContain("is in use");
  });

  it.each([
    -1,
    70_000,
    1.5,
    "8080",
    null,
  ])("treats the invalid port setting %s as a random port", async (port) => {
    host.state.settings = { enabled: true, port };

    const service = await createService();

    expect(service.getStatus().state).toBe("running");
  });

  it("works in an editor without the MCP definition provider API", async () => {
    host.state.hasLanguageModelApi = false;
    host.state.settings.enabled = true;

    const service = await createService();

    expect(host.state.providers).toEqual([]);
    expect(
      (
        await post(
          runningUrl(service),
          host.state.secrets.get("rapidb.mcp.token"),
        )
      ).status,
    ).toBe(200);
  });

  it("copies a client config and warns that it contains a secret", async () => {
    host.state.settings.enabled = true;
    const service = await createService();

    await service.copyClientConfig();

    expect(host.state.clipboard).toHaveLength(1);
    expect(JSON.parse(host.state.clipboard[0])).toEqual({
      mcpServers: {
        rapidb: {
          type: "http",
          url: runningUrl(service),
          headers: {
            Authorization: `Bearer ${host.state.secrets.get("rapidb.mcp.token")}`,
          },
        },
      },
    });
    expect(host.state.information).toHaveLength(1);
    expect(host.state.information[0]).toContain("secret token");
    expect(host.state.information[0]).toContain("rapidb.mcp.port");
    expect(host.state.information[0]).not.toContain(
      host.state.secrets.get("rapidb.mcp.token"),
    );
  });

  it("explains how to enable the server instead of copying a config", async () => {
    host.state.warningChoice = "Open Settings";
    const service = await createService();

    await service.copyClientConfig();

    expect(host.state.clipboard).toEqual([]);
    expect(host.state.warnings[0]).toContain("rapidb.mcp.enabled");
    expect(host.state.commands).toEqual([
      ["workbench.action.openSettings", "rapidb.mcp"],
    ]);
  });

  it("adopts a token another window stored", async () => {
    host.state.settings.enabled = true;
    const service = await createService();
    const url = runningUrl(service);
    const original = host.state.secrets.get("rapidb.mcp.token");
    const other = "other-window-token-0123456789abcdefghijklmnopqrstuv";

    host.state.secrets.set("rapidb.mcp.token", other);
    for (const listener of host.state.secretListeners) {
      listener({ key: "rapidb.mcp.token" });
    }
    await vi.waitFor(async () => {
      expect((await post(url, other)).status).toBe(200);
    });

    expect((await post(url, original)).status).toBe(401);
  });

  describe("windows starting together", () => {
    const TOKEN_KEY = "rapidb.mcp.token";

    function gate() {
      let open!: () => void;
      const promise = new Promise<void>((resolve) => {
        open = resolve;
      });
      host.state.secretReadGates.push(promise);
      return open;
    }

    it("end up with the token stored last when both create one", async () => {
      host.state.settings.enabled = true;
      const openFirst = gate();
      const openSecond = gate();
      const starting = [createService(), createService()];
      // Both read an empty Secret Storage before either stores a token.
      await vi.waitFor(() => expect(host.state.secretReads).toBe(2));
      openFirst();
      openSecond();
      const [first, second] = await Promise.all(starting);

      const stored = host.state.secrets.get(TOKEN_KEY);
      for (const service of [first, second]) {
        await vi.waitFor(async () => {
          expect((await post(runningUrl(service), stored)).status).toBe(200);
        });
        const [definition] = host.state.providers[
          services.indexOf(service)
        ].provider.provideMcpServerDefinitions() as Array<{
          headers: Record<string, string>;
        }>;
        expect(definition.headers).toEqual({
          Authorization: `Bearer ${stored}`,
        });
      }
    });

    it("keep the token stored last when their own stores are confirmed late", async () => {
      host.state.settings.enabled = true;
      const openReads = [gate(), gate()];
      const storeGates = [0, 1].map(() => {
        let open!: () => void;
        host.state.secretStoreGates.push(
          new Promise<void>((resolve) => {
            open = resolve;
          }),
        );
        return () => open();
      });
      const starting = [createService(), createService()];
      await vi.waitFor(() => expect(host.state.secretReads).toBe(2));
      for (const open of openReads) open();
      // Both stores took effect; the events about them came first.
      await vi.waitFor(() => expect(host.state.secretReads).toBe(6));
      const stored = host.state.secrets.get(TOKEN_KEY);
      for (const open of storeGates) open();
      const [first, second] = await Promise.all(starting);

      expect(host.state.secrets.get(TOKEN_KEY)).toBe(stored);
      for (const service of [first, second]) {
        expect((await post(runningUrl(service), stored)).status).toBe(200);
      }
    });

    it("take a token reset during start-up, not the one read before it", async () => {
      host.state.settings.enabled = true;
      const running = await createService();
      const oldToken = host.state.secrets.get(TOKEN_KEY);
      const readsBefore = host.state.secretReads;
      const openLoad = gate();
      const starting = createService();
      await vi.waitFor(() =>
        expect(host.state.secretReads).toBe(readsBefore + 1),
      );

      host.state.warningChoice = "Reset Token";
      await running.resetToken();
      const newToken = host.state.secrets.get(TOKEN_KEY);
      // The read that began before the reset answers last, with the old one.
      openLoad();
      const late = await starting;

      await vi.waitFor(async () => {
        expect((await post(runningUrl(late), newToken)).status).toBe(200);
      });
      expect((await post(runningUrl(late), oldToken)).status).toBe(401);
    });
  });

  describe("token reset", () => {
    const TOKEN_KEY = "rapidb.mcp.token";

    it.each([
      [0, 1],
      [1, 0],
    ] as const)("keeps the latest stored token in both windows when stores finish in order %s, %s", async (firstDone, secondDone) => {
      host.state.settings.enabled = true;
      const windows = [await createService(), await createService()];
      const original = host.state.secrets.get(TOKEN_KEY);
      host.state.warningChoice = "Reset Token";
      const gates = [0, 1].map(() => {
        let release!: () => void;
        const promise = new Promise<void>((resolve) => {
          release = resolve;
        });
        host.state.secretStoreGates.push(promise);
        return release;
      });
      const resets = [windows[0].resetToken()];
      try {
        await vi.waitFor(() =>
          expect(host.state.secretStoreGates).toHaveLength(1),
        );
        const superseded = host.state.secrets.get(TOKEN_KEY);
        resets.push(windows[1].resetToken());
        await vi.waitFor(() =>
          expect(host.state.secretStoreGates).toHaveLength(0),
        );
        const current = host.state.secrets.get(TOKEN_KEY);
        expect(current).not.toBe(original);
        expect(current).not.toBe(superseded);
        for (const index of [firstDone, secondDone]) {
          gates[index]();
          await resets[index];
          for (const service of windows) {
            const url = runningUrl(service);
            expect((await post(url, current)).status).toBe(200);
            expect((await post(url, superseded)).status).toBe(401);
            expect((await post(url, original)).status).toBe(401);
          }
        }
      } finally {
        for (const release of gates) release();
        await Promise.all(resets);
      }
    });

    it("asks first, in a modal that says copied configs stop working", async () => {
      host.state.settings.enabled = true;
      const service = await createService();
      const url = runningUrl(service);
      const token = host.state.secrets.get(TOKEN_KEY);

      await service.resetToken();

      expect(host.state.warnings).toEqual(["Reset the RapiDB MCP token?"]);
      const [options, action] = host.state.warningOptions[0] as [
        { modal: boolean; detail: string },
        string,
      ];
      expect(options.modal).toBe(true);
      expect(options.detail).toContain(
        "requests with the current token are refused, in this window at once",
      );
      expect(options.detail).toContain("a request already accepted finishes");
      expect(options.detail).toContain("Copy MCP Config");
      expect(action).toBe("Reset Token");
      // Dismissed: nothing changed.
      expect(host.state.secrets.get(TOKEN_KEY)).toBe(token);
      expect((await post(url, token)).status).toBe(200);
      expect(host.state.information).toEqual([]);
    });

    it("rejects the old token at once and serves the new one without a restart", async () => {
      host.state.settings.enabled = true;
      const service = await createService();
      const url = runningUrl(service);
      const oldToken = host.state.secrets.get(TOKEN_KEY);
      let changes = 0;
      host.state.providers[0].provider.onDidChangeMcpServerDefinitions?.(() => {
        changes += 1;
      });
      expect((await post(url, oldToken)).status).toBe(200);

      host.state.warningChoice = "Reset Token";
      await service.resetToken();

      const newToken = host.state.secrets.get(TOKEN_KEY);
      expect(newToken).toMatch(/^[A-Za-z0-9_-]{43}$/);
      expect(newToken).not.toBe(oldToken);
      expect((await post(url, oldToken)).status).toBe(401);
      expect((await post(url, newToken)).status).toBe(200);
      expect(runningUrl(service)).toBe(url);
      expect(changes).toBeGreaterThan(0);
      const [definition] =
        host.state.providers[0].provider.provideMcpServerDefinitions() as Array<{
          headers: Record<string, string>;
        }>;
      expect(definition.headers).toEqual({
        Authorization: `Bearer ${newToken}`,
      });
      expect(host.state.information).toEqual([
        expect.stringContaining("was reset"),
      ]);
      expect(JSON.stringify([logs, host.state.information])).not.toContain(
        newToken,
      );

      await service.copyClientConfig();
      expect(host.state.clipboard.at(-1)).toContain(`Bearer ${newToken}`);
      expect(host.state.clipboard.at(-1)).not.toContain(oldToken);
    });

    it("refuses both tokens while a stored reset cannot be verified", async () => {
      host.state.settings.enabled = true;
      const service = await createService();
      const url = runningUrl(service);
      const oldToken = host.state.secrets.get(TOKEN_KEY);
      expect((await post(url, oldToken)).status).toBe(200);

      host.state.warningChoice = "Reset Token";
      host.state.failSecretRead = true;
      await service.resetToken();

      const newToken = host.state.secrets.get(TOKEN_KEY);
      expect(newToken).not.toBe(oldToken);
      expect((await post(url, oldToken)).status).toBe(401);
      expect((await post(url, newToken)).status).toBe(401);
      expect(host.state.information).toEqual([]);
      expect(host.state.errors).toEqual([expect.stringContaining("pending")]);
      expect(
        host.state.providers[0].provider.provideMcpServerDefinitions(),
      ).toEqual([]);
      await service.copyClientConfig();
      expect(host.state.clipboard).toEqual([]);

      host.state.failSecretRead = false;
      await service.refresh();
      expect((await post(url, newToken)).status).toBe(200);
      expect((await post(url, oldToken)).status).toBe(401);
    });

    it("stays reset after a restart", async () => {
      host.state.settings.enabled = true;
      const first = await createService();
      const oldToken = host.state.secrets.get(TOKEN_KEY);
      host.state.warningChoice = "Reset Token";
      await first.resetToken();
      const newToken = host.state.secrets.get(TOKEN_KEY);
      await first.stop();

      const second = await createService();

      expect((await post(runningUrl(second), oldToken)).status).toBe(401);
      expect((await post(runningUrl(second), newToken)).status).toBe(200);
    });

    it("makes other windows reject the old token too", async () => {
      host.state.settings.enabled = true;
      const here = await createService();
      const other = await createService();
      const otherUrl = runningUrl(other);
      const oldToken = host.state.secrets.get(TOKEN_KEY);
      expect((await post(otherUrl, oldToken)).status).toBe(200);

      host.state.warningChoice = "Reset Token";
      await here.resetToken();
      const newToken = host.state.secrets.get(TOKEN_KEY);

      await vi.waitFor(async () => {
        expect((await post(otherUrl, newToken)).status).toBe(200);
      });
      expect((await post(otherUrl, oldToken)).status).toBe(401);
    });

    it("replaces the stored token while the server is off", async () => {
      host.state.settings.enabled = true;
      const service = await createService();
      const oldToken = host.state.secrets.get(TOKEN_KEY);
      host.state.settings.enabled = false;
      fireConfigurationChange("rapidb.mcp.enabled");
      await service.refresh();

      host.state.warningChoice = "Reset Token";
      await service.resetToken();

      const newToken = host.state.secrets.get(TOKEN_KEY);
      expect(newToken).not.toBe(oldToken);
      expect(service.getStatus()).toEqual({ state: "disabled" });

      host.state.settings.enabled = true;
      fireConfigurationChange("rapidb.mcp.enabled");
      await service.refresh();
      expect((await post(runningUrl(service), oldToken)).status).toBe(401);
      expect((await post(runningUrl(service), newToken)).status).toBe(200);
    });

    it("changes nothing when the new token cannot be saved", async () => {
      host.state.settings.enabled = true;
      const service = await createService();
      const url = runningUrl(service);
      const token = host.state.secrets.get(TOKEN_KEY);
      host.state.failSecretStore = true;
      host.state.warningChoice = "Reset Token";

      await service.resetToken();

      expect(host.state.secrets.get(TOKEN_KEY)).toBe(token);
      expect((await post(url, token)).status).toBe(200);
      expect(host.state.errors).toEqual([
        expect.stringContaining("was not reset"),
      ]);
      expect(host.state.information).toEqual([]);
    });
  });

  it("lets a running call see that it was aborted before stop returns", async () => {
    host.state.settings.enabled = true;
    const exposed = {
      id: "pg-1",
      name: "Orders",
      type: "pg",
      mcpAccess: "readOnly",
    };
    let seen: AbortSignal | undefined;
    let ended = false;
    const driver = {
      // Reacts to the abort a moment later, as real work does.
      query: (
        _sql: string,
        _params: unknown,
        options: { signal: AbortSignal },
      ) =>
        new Promise((_resolve, reject) => {
          seen = options.signal;
          options.signal.addEventListener("abort", () =>
            setTimeout(() => {
              ended = true;
              reject(new Error("aborted"));
            }, 30),
          );
        }),
    };
    const { McpService: Service } = await import(
      "../../src/extension/mcp/mcpService"
    );
    const service = new Service(
      createContext() as never,
      {
        getConnections: () => [exposed],
        getConnection: () => exposed,
        isConnectionExposedToMcp: () => true,
        isConnected: () => true,
        getDriver: () => driver,
        getDriverForQuery: async () => driver,
        getQueryTargetSessionKey: () => "key",
        getAutomaticReconnectBlockReason: () => undefined,
        getDriverCapabilities: () => ({
          tabularRead: "sql",
          boundedQueryResults: true,
        }),
        getConnectionDiagnosticContext: () => exposed,
      } as never,
    );
    services.push(service);
    await service.refresh();
    const reply = fetch(runningUrl(service), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        authorization: `Bearer ${host.state.secrets.get("rapidb.mcp.token")}`,
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: {
          name: "run_query",
          arguments: { connectionId: "pg-1", query: "SELECT 1" },
        },
      }),
    }).then(
      () => "answered",
      () => "connection closed",
    );
    await vi.waitFor(() => expect(seen).toBeDefined());

    await service.stop();

    expect(seen?.aborted).toBe(true);
    expect(await reply).toBe("connection closed");
    // The slot of the call is only given back when its work has ended.
    await vi.waitFor(() => expect(ended).toBe(true));
  });

  describe("MCP writes", () => {
    const writable = {
      id: "pg-1",
      name: "Orders",
      type: "pg",
      mcpAccess: "readWrite",
    };

    async function createWriteService() {
      const driver = {
        query: vi.fn(async () => ({
          columns: [],
          rows: [],
          rowCount: 0,
          affectedRows: 1,
          executionTimeMs: 1,
        })),
        isConnected: () => true,
      };
      const { McpService: Service } = await import(
        "../../src/extension/mcp/mcpService"
      );
      const service = new Service(
        createContext() as never,
        {
          getConnections: () => [writable],
          getConnection: () => writable,
          isConnectionExposedToMcp: () => true,
          isConnectionWritableByMcp: () => true,
          isConnected: () => true,
          getDriver: () => driver,
          getDriverForQuery: async () => driver,
          getQueryTargetSessionKey: () => "key",
          getAutomaticReconnectBlockReason: () => undefined,
          getDriverCapabilities: () => ({
            tabularRead: "sql",
            boundedQueryResults: true,
          }),
          getConnectionDiagnosticContext: () => writable,
          addToHistory: vi.fn(async () => undefined),
          refreshSchemaCache: vi.fn(),
        } as never,
      );
      services.push(service);
      await service.refresh();
      return { service, driver };
    }

    async function executeWrite(url: string): Promise<string> {
      try {
        const response = await fetch(url, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            accept: "application/json, text/event-stream",
            authorization: `Bearer ${host.state.secrets.get("rapidb.mcp.token")}`,
          },
          body: JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: {
              name: "execute_write",
              arguments: {
                connectionId: "pg-1",
                statement: "DELETE FROM accounts WHERE id = 7",
              },
            },
          }),
        });
        return await response.text();
      } catch {
        return "connection closed";
      }
    }

    afterEach(async () => {
      const { setMcpWriteConfirmation } = await import(
        "../../src/extension/mcp/mcpWriteConfirmation"
      );
      setMcpWriteConfirmation(undefined);
    });

    async function confirmAfter(change: () => Promise<void> | void) {
      const { setMcpWriteConfirmation } = await import(
        "../../src/extension/mcp/mcpWriteConfirmation"
      );
      setMcpWriteConfirmation(async () => {
        await change();
        return true;
      });
    }

    it("runs a confirmed write when nothing changed meanwhile", async () => {
      host.state.settings.enabled = true;
      const { service, driver } = await createWriteService();
      await confirmAfter(() => undefined);

      const reply = await executeWrite(runningUrl(service));

      expect(reply).toContain('\\"outcome\\":\\"applied\\"');
      expect(driver.query).toHaveBeenCalledOnce();
    });

    it("runs nothing when workspace trust is gone by the time Run is clicked", async () => {
      host.state.settings.enabled = true;
      const { service, driver } = await createWriteService();
      await confirmAfter(() => {
        host.state.trusted = false;
      });

      const reply = await executeWrite(runningUrl(service));

      expect(reply).toContain("The write did not run");
      expect(driver.query).not.toHaveBeenCalled();
    });

    it("runs nothing when the token was reset while the dialog was open", async () => {
      host.state.settings.enabled = true;
      const { service, driver } = await createWriteService();
      await confirmAfter(async () => {
        host.state.warningChoice = "Reset Token";
        await service.resetToken();
      });

      const reply = await executeWrite(runningUrl(service));

      expect(reply).toContain("The write did not run");
      expect(driver.query).not.toHaveBeenCalled();
    });

    it("runs nothing when the server was turned off while the dialog was open", async () => {
      host.state.settings.enabled = true;
      const { service, driver } = await createWriteService();
      let resume!: () => void;
      const clicked = new Promise<void>((resolve) => {
        resume = resolve;
      });
      await confirmAfter(() => clicked);

      const reply = executeWrite(runningUrl(service));
      await new Promise((resolve) => setTimeout(resolve, 50));
      host.state.settings.enabled = false;
      fireConfigurationChange("rapidb.mcp.enabled");
      await service.refresh();
      resume();

      expect(await reply).not.toContain('"applied"');
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(driver.query).not.toHaveBeenCalled();
    });
  });

  it("stops the server and withdraws the definition provider", async () => {
    host.state.settings.enabled = true;
    const service = await createService();
    const url = runningUrl(service);
    const token = host.state.secrets.get("rapidb.mcp.token");

    await service.stop();
    await service.stop();

    expect(host.state.providers[0].disposed).toBe(true);
    await expect(post(url, token)).rejects.toThrow();
    host.state.settings.enabled = true;
    await service.refresh();
    expect(service.getStatus().state).not.toBe("running");
  });
});
