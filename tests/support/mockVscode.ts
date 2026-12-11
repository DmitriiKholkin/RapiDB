import { vi } from "vitest";

export class MockEventEmitter<T> {
  private readonly listeners = new Set<(value: T) => void>();

  readonly event = (listener: (value: T) => void) => {
    this.listeners.add(listener);
    return {
      dispose: () => {
        this.listeners.delete(listener);
      },
    };
  };

  fire(value: T): void {
    for (const listener of this.listeners) {
      listener(value);
    }
  }

  dispose(): void {
    this.listeners.clear();
  }
}

export interface MockWebview {
  html: string;
  postMessage: ReturnType<typeof vi.fn>;
  onDidReceiveMessage(listener: (message: unknown) => void): {
    dispose(): void;
  };
  dispatchMessage(message: unknown): Promise<void>;
}

export interface MockWebviewPanel {
  active: boolean;
  visible: boolean;
  readonly webview: MockWebview;
  readonly onDidDispose: (listener: () => void) => { dispose(): void };
  readonly dispose: () => void;
}

export interface MockTreeView<T = unknown> {
  id: string;
  badge: unknown;
  dispose: ReturnType<typeof vi.fn>;
  onDidExpandElement(listener: (event: { element: T }) => void): {
    dispose(): void;
  };
  onDidCollapseElement(listener: (event: { element: T }) => void): {
    dispose(): void;
  };
  fireDidExpandElement(element: T): void;
  fireDidCollapseElement(element: T): void;
}

export interface MockVscodeState {
  registerCommand: ReturnType<typeof vi.fn>;
  createTreeView: ReturnType<typeof vi.fn>;
  getConfiguration: ReturnType<typeof vi.fn>;
  showInputBox: ReturnType<typeof vi.fn>;
  showInformationMessage: ReturnType<typeof vi.fn>;
  showWarningMessage: ReturnType<typeof vi.fn>;
  showErrorMessage: ReturnType<typeof vi.fn>;
  withProgress: ReturnType<typeof vi.fn>;
  writeClipboard: ReturnType<typeof vi.fn>;
  createWebviewPanel: ReturnType<typeof vi.fn>;
  registerWebviewPanelSerializer: ReturnType<typeof vi.fn>;
  registerTextDocumentContentProvider: ReturnType<typeof vi.fn>;
  openTextDocument: ReturnType<typeof vi.fn>;
  setTextDocumentLanguage: ReturnType<typeof vi.fn>;
  showTextDocument: ReturnType<typeof vi.fn>;
  createQuickPick: ReturnType<typeof vi.fn>;
  showQuickPick: ReturnType<typeof vi.fn>;
  executeCommand: ReturnType<typeof vi.fn>;
  closeTabs: ReturnType<typeof vi.fn>;
  statusBarItems: MockStatusBarItem[];
  outputChannels: MockLogOutputChannel[];
  panels: MockWebviewPanel[];
  treeViews: MockTreeView[];
  quickPicks: MockQuickPick[];
  tabs: { input: unknown; hidden?: boolean; isActive?: boolean }[];
  extraVisibleTextDocuments: MockUri[];
  fireTabsChanged(): void;
}

export interface MockLogOutputChannel {
  name: string;
  options: unknown;
  lines: Array<[level: string, message: string]>;
  disposed: boolean;
}

export interface MockStatusBarItem {
  id: string;
  alignment: number;
  name?: string;
  text: string;
  tooltip?: string;
  command?: string;
  backgroundColor?: { id: string };
  accessibilityInformation?: { label: string };
  visible: boolean;
  disposed: boolean;
  show(): void;
  hide(): void;
  dispose(): void;
}

export interface MockQuickPickItem {
  label: string;
  description?: string;
  alwaysShow?: boolean;
}

export interface MockQuickPick {
  title?: string;
  placeholder?: string;
  ignoreFocusOut: boolean;
  value: string;
  items: MockQuickPickItem[];
  activeItems: MockQuickPickItem[];
  selectedItems: MockQuickPickItem[];
  visible: boolean;
  disposed: boolean;
  show(): void;
  hide(): void;
  dispose(): void;
  onDidAccept(listener: () => void): { dispose(): void };
  onDidHide(listener: () => void): { dispose(): void };
  onDidChangeValue(listener: (value: string) => void): { dispose(): void };
  onDidChangeActive(listener: (items: readonly MockQuickPickItem[]) => void): {
    dispose(): void;
  };
  activate(item: MockQuickPickItem): void;
  type(text: string): void;
  accept(): void;
}

export interface MockUri {
  scheme: string;
  path: string;
  toString(): string;
}

export const mockVscodeUriModule = {
  Uri: {
    from: ({ scheme, path }: { scheme: string; path: string }): MockUri => ({
      scheme,
      path,
      toString: () => `${scheme}:${path}`,
    }),
    joinPath: (
      base: { scheme?: string; path?: string } | undefined,
      ...segments: string[]
    ): MockUri => {
      const scheme = base?.scheme ?? "file";
      const path = [base?.path ?? "", ...segments].join("/");
      return { scheme, path, toString: () => `${scheme}:${path}` };
    },
  },
};

interface MockTextDocumentContentProvider {
  provideTextDocumentContent(uri: MockUri): string | Promise<string>;
}

class MockTabInputText {
  constructor(readonly uri: MockUri) {}
}

export class MockTabInputTextDiff {
  constructor(
    readonly original: MockUri,
    readonly modified: MockUri,
  ) {}
}

function createMockQuickPick(): MockQuickPick {
  const accept = new MockEventEmitter<void>();
  const hide = new MockEventEmitter<void>();
  const changeValue = new MockEventEmitter<string>();
  const changeActive = new MockEventEmitter<readonly MockQuickPickItem[]>();
  const pick: MockQuickPick = {
    ignoreFocusOut: false,
    value: "",
    items: [],
    activeItems: [],
    selectedItems: [],
    visible: false,
    disposed: false,
    show() {
      pick.visible = true;
    },
    hide() {
      if (!pick.visible) return;
      pick.visible = false;
      hide.fire();
    },
    dispose() {
      pick.hide();
      pick.disposed = true;
      accept.dispose();
      hide.dispose();
      changeValue.dispose();
      changeActive.dispose();
    },
    onDidAccept: (listener) => accept.event(listener),
    onDidHide: (listener) => hide.event(listener),
    onDidChangeValue: (listener) => changeValue.event(listener),
    onDidChangeActive: (listener) => changeActive.event(listener),
    activate(item) {
      pick.activeItems = [item];
      changeActive.fire(pick.activeItems);
    },
    type(text) {
      pick.value += text;
      const match = pick.items.find((item) =>
        item.label.toLowerCase().includes(pick.value.toLowerCase()),
      );
      if (match) pick.activate(match);
      changeValue.fire(pick.value);
    },
    accept() {
      pick.selectedItems = pick.activeItems;
      accept.fire();
    },
  };
  return pick;
}

function createMockWebview(): MockWebview {
  const messageListeners = new Set<(message: unknown) => void>();

  return {
    html: "",
    postMessage: vi.fn(),
    onDidReceiveMessage(listener) {
      messageListeners.add(listener);
      return {
        dispose: () => {
          messageListeners.delete(listener);
        },
      };
    },
    async dispatchMessage(message) {
      for (const listener of messageListeners) {
        await listener(message);
      }
    },
  };
}

function createMockPanel(): MockWebviewPanel {
  const disposeListeners = new Set<() => void>();
  const webview = createMockWebview();

  return {
    webview,
    active: true,
    visible: true,
    onDidDispose(listener) {
      disposeListeners.add(listener);
      return {
        dispose: () => {
          disposeListeners.delete(listener);
        },
      };
    },
    dispose() {
      for (const listener of disposeListeners) {
        listener();
      }
    },
  };
}

export function createMockVscodeModule(): {
  module: Record<string, unknown>;
  state: MockVscodeState;
} {
  const panels: MockWebviewPanel[] = [];
  const treeViews: MockTreeView[] = [];
  const contentProviders = new Map<string, MockTextDocumentContentProvider>();
  const quickPicks: MockQuickPick[] = [];
  const statusBarItems: MockStatusBarItem[] = [];
  const outputChannels: MockLogOutputChannel[] = [];
  const tabs: MockVscodeState["tabs"] = [];
  const extraVisibleTextDocuments: MockUri[] = [];
  const tabsChanged = new MockEventEmitter<void>();

  const state: MockVscodeState = {
    registerCommand: vi.fn(
      (command: string, callback: (...args: unknown[]) => unknown) => ({
        command,
        callback,
        dispose: vi.fn(),
      }),
    ),
    createTreeView: vi.fn((id: string) => {
      const expandListeners = new Set<(event: { element: unknown }) => void>();
      const collapseListeners = new Set<
        (event: { element: unknown }) => void
      >();
      const treeView: MockTreeView = {
        id,
        badge: undefined,
        dispose: vi.fn(),
        onDidExpandElement(listener) {
          expandListeners.add(
            listener as (event: { element: unknown }) => void,
          );
          return {
            dispose: () => {
              expandListeners.delete(
                listener as (event: { element: unknown }) => void,
              );
            },
          };
        },
        onDidCollapseElement(listener) {
          collapseListeners.add(
            listener as (event: { element: unknown }) => void,
          );
          return {
            dispose: () => {
              collapseListeners.delete(
                listener as (event: { element: unknown }) => void,
              );
            },
          };
        },
        fireDidExpandElement(element) {
          for (const listener of expandListeners) {
            listener({ element });
          }
        },
        fireDidCollapseElement(element) {
          for (const listener of collapseListeners) {
            listener({ element });
          }
        },
      };
      treeViews.push(treeView);
      return treeView;
    }),
    getConfiguration: vi.fn(() => ({
      get: vi.fn(),
      update: vi.fn(),
    })),
    showInputBox: vi.fn(),
    showInformationMessage: vi.fn(),
    showWarningMessage: vi.fn(),
    showErrorMessage: vi.fn(),
    withProgress: vi.fn(async (_options, task: () => Promise<unknown>) =>
      task(),
    ),
    writeClipboard: vi.fn(),
    createWebviewPanel: vi.fn(() => {
      const panel = createMockPanel();
      panels.push(panel);
      return panel;
    }),
    registerWebviewPanelSerializer: vi.fn(() => ({ dispose: vi.fn() })),
    registerTextDocumentContentProvider: vi.fn(
      (scheme: string, provider: MockTextDocumentContentProvider) => {
        contentProviders.set(scheme, provider);
        return {
          dispose: vi.fn(() => {
            if (contentProviders.get(scheme) === provider) {
              contentProviders.delete(scheme);
            }
          }),
        };
      },
    ),
    openTextDocument: vi.fn(async (uri: MockUri) => {
      const provider = contentProviders.get(uri.scheme);
      if (!provider) throw new Error(`no content provider for ${uri.scheme}`);
      const text = await provider.provideTextDocumentContent(uri);
      return { uri, languageId: "plaintext", getText: () => text };
    }),
    setTextDocumentLanguage: vi.fn(
      async (document: object, languageId: string) => ({
        ...document,
        languageId,
      }),
    ),
    showTextDocument: vi.fn(async (document: { uri?: MockUri }) => {
      if (document?.uri) {
        tabs.push({
          input: new MockTabInputText(document.uri),
          isActive: true,
        });
        tabsChanged.fire();
      }
      return document;
    }),
    createQuickPick: vi.fn(() => {
      const pick = createMockQuickPick();
      quickPicks.push(pick);
      return pick;
    }),
    showQuickPick: vi.fn(),
    executeCommand: vi.fn(),
    closeTabs: vi.fn(async (closing: { input: unknown }[]) => {
      for (const tab of closing) {
        const index = tabs.indexOf(tab);
        if (index >= 0) tabs.splice(index, 1);
      }
      tabsChanged.fire();
      return true;
    }),
    statusBarItems,
    outputChannels,
    panels,
    treeViews,
    quickPicks,
    tabs,
    extraVisibleTextDocuments,
    fireTabsChanged: () => tabsChanged.fire(),
  };

  return {
    module: {
      EventEmitter: MockEventEmitter,
      ProgressLocation: { Window: 10, Notification: 15 },
      ExtensionMode: { Production: 1, Development: 2, Test: 3 },
      ViewColumn: { Active: -1, One: 1, Beside: -2 },
      ConfigurationTarget: { Global: 1 },
      UIKind: { Desktop: 1, Web: 2 },
      StatusBarAlignment: { Left: 1, Right: 2 },
      window: {
        createOutputChannel: (name: string, options?: unknown) => {
          const channel: MockLogOutputChannel = {
            name,
            options,
            lines: [],
            disposed: false,
          };
          outputChannels.push(channel);
          const write = (level: string) => (message: string) => {
            channel.lines.push([level, message]);
          };
          return {
            name,
            trace: write("trace"),
            debug: write("debug"),
            info: write("info"),
            warn: write("warn"),
            error: write("error"),
            dispose: () => {
              channel.disposed = true;
            },
          };
        },
        createStatusBarItem: (id: string, alignment: number) => {
          const item: MockStatusBarItem = {
            id,
            alignment,
            text: "",
            visible: false,
            disposed: false,
            show: () => {
              item.visible = true;
            },
            hide: () => {
              item.visible = false;
            },
            dispose: () => {
              item.visible = false;
              item.disposed = true;
            },
          };
          statusBarItems.push(item);
          return item;
        },
        createTreeView: state.createTreeView,
        createWebviewPanel: state.createWebviewPanel,
        registerWebviewPanelSerializer: state.registerWebviewPanelSerializer,
        showInputBox: state.showInputBox,
        showInformationMessage: state.showInformationMessage,
        showWarningMessage: state.showWarningMessage,
        showErrorMessage: state.showErrorMessage,
        withProgress: state.withProgress,
        showTextDocument: state.showTextDocument,
        createQuickPick: state.createQuickPick,
        showQuickPick: state.showQuickPick,
        tabGroups: {
          get all() {
            return [{ tabs: [...tabs] }];
          },
          close: state.closeTabs,
          onDidChangeTabs: tabsChanged.event,
        },
        get visibleTextEditors() {
          return [
            ...tabs.flatMap((tab) =>
              tab.input instanceof MockTabInputText && !tab.hidden
                ? [{ document: { uri: tab.input.uri } }]
                : [],
            ),
            ...extraVisibleTextDocuments.map((uri) => ({ document: { uri } })),
          ];
        },
      },
      TabInputText: MockTabInputText,
      TabInputTextDiff: MockTabInputTextDiff,
      languages: {
        setTextDocumentLanguage: state.setTextDocumentLanguage,
      },
      commands: {
        registerCommand: state.registerCommand,
        executeCommand: state.executeCommand,
      },
      env: {
        clipboard: {
          writeText: state.writeClipboard,
        },
      },
      workspace: {
        isTrusted: true,
        onDidChangeConfiguration: vi.fn(() => ({ dispose: vi.fn() })),
        onDidGrantWorkspaceTrust: vi.fn(() => ({ dispose: vi.fn() })),
        getConfiguration: state.getConfiguration,
        registerTextDocumentContentProvider:
          state.registerTextDocumentContentProvider,
        openTextDocument: state.openTextDocument,
      },
      ...mockVscodeUriModule,
      lm: undefined,
      ThemeIcon: class ThemeIcon {
        constructor(
          readonly id: string,
          readonly color?: { id: string },
        ) {}
      },
      ThemeColor: class ThemeColor {
        constructor(readonly id: string) {}
      },
      TreeItem: class TreeItem {
        constructor(
          readonly label: string,
          readonly collapsibleState?: number,
        ) {}
      },
      TreeItemCollapsibleState: {
        None: 0,
        Collapsed: 1,
        Expanded: 2,
      },
    },
    state,
  };
}
