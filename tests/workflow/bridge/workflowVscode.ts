import { vi } from "vitest";
import { BridgeEmitter } from "./bridgeEmitter";
import {
  createFakeWebviewPanel,
  type FakeWebviewPanelHandle,
} from "./fakeWebviewPanel";

export interface WorkflowVscodeState {
  panels: FakeWebviewPanelHandle[];
  showSaveDialog: ReturnType<typeof vi.fn>;
  showOpenDialog: ReturnType<typeof vi.fn>;
  showInformationMessage: ReturnType<typeof vi.fn>;
  showWarningMessage: ReturnType<typeof vi.fn>;
  showErrorMessage: ReturnType<typeof vi.fn>;
  showInputBox: ReturnType<typeof vi.fn>;
  withProgress: ReturnType<typeof vi.fn>;
  writeClipboard: ReturnType<typeof vi.fn>;
  readClipboard: ReturnType<typeof vi.fn>;
  createWebviewPanel: ReturnType<typeof vi.fn>;
  createTreeView: ReturnType<typeof vi.fn>;
  registerCommand: ReturnType<typeof vi.fn>;
  fireConfigurationChange: (...sections: string[]) => void;
  configurationListeners: Set<
    (event: { affectsConfiguration: (section: string) => boolean }) => void
  >;
  lastExportFile: { path: string; content: string } | null;
  exportDirectory: string;
}

class ProgressToken {
  private cancellationListeners = new BridgeEmitter<void>();
  readonly onCancellationRequested = this.cancellationListeners.event;
  cancel(): void {
    this.cancellationListeners.fire();
  }
}

class BridgeUri {
  constructor(
    readonly scheme: string,
    readonly path: string,
    readonly fsPath: string,
  ) {}
  toString(): string {
    return `${this.scheme}://${this.path}`;
  }
  with(change: { scheme?: string; path?: string; fsPath?: string }): BridgeUri {
    const nextPath = change.path ?? this.path;
    const nextScheme = change.scheme ?? this.scheme;
    const nextFsPath = change.fsPath ?? this.fsPath ?? nextPath;
    return new BridgeUri(nextScheme, nextPath, nextFsPath);
  }
  static joinPath(base: BridgeUri, ...paths: string[]): BridgeUri {
    return new BridgeUri(
      base.scheme,
      [...paths].join("/"),
      `${base.fsPath}/${[...paths].join("/")}`,
    );
  }
  static file(fsPath: string): BridgeUri {
    return new BridgeUri("file", fsPath, fsPath);
  }
  static parse(value: string): BridgeUri {
    const match = /^([a-z0-9+\-.]+):\/\/(.*)$/i.exec(value);
    if (!match) {
      return new BridgeUri("file", value, value);
    }
    return new BridgeUri(match[1], match[2], value);
  }
}

export function createWorkflowVscodeState(): WorkflowVscodeState {
  const panels: FakeWebviewPanelHandle[] = [];
  const configurationListeners = new Set<
    (event: { affectsConfiguration: (section: string) => boolean }) => void
  >();

  const state: WorkflowVscodeState = {
    panels,
    showSaveDialog: vi.fn(async (options: { defaultUri?: BridgeUri }) => {
      const fsPath =
        options?.defaultUri?.fsPath ?? `${state.exportDirectory}/export.csv`;
      return new BridgeUri("file", fsPath, fsPath);
    }),
    showOpenDialog: vi.fn(),
    showInformationMessage: vi.fn(),
    showWarningMessage: vi.fn(),
    showErrorMessage: vi.fn(),
    showInputBox: vi.fn(),
    withProgress: vi.fn(
      async (
        _options: unknown,
        task: (progress: unknown, token: ProgressToken) => Promise<unknown>,
      ) => {
        return task({}, new ProgressToken());
      },
    ),
    writeClipboard: vi.fn(async (text: string) => text),
    readClipboard: vi.fn(async () => ""),
    createWebviewPanel: vi.fn((viewType: string, title: string) => {
      const panel = createFakeWebviewPanel({ viewType, title });
      panels.push(panel);
      return panel.panel;
    }),
    createTreeView: vi.fn((id: string) => ({
      id,
      badge: undefined,
      dispose: vi.fn(),
      onDidExpandElement: () => ({ dispose: vi.fn() }),
      onDidCollapseElement: () => ({ dispose: vi.fn() }),
    })),
    registerCommand: vi.fn(
      (command: string, callback: (...args: unknown[]) => unknown) => ({
        command,
        callback,
        dispose: vi.fn(),
      }),
    ),
    fireConfigurationChange: (...sections: string[]) => {
      const affected = new Set(sections);
      for (const listener of Array.from(configurationListeners)) {
        listener({
          affectsConfiguration: (section: string) => affected.has(section),
        });
      }
    },
    configurationListeners,
    lastExportFile: null,
    exportDirectory: "",
  };

  return state;
}
