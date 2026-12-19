import { defineProject } from "vitest/config";
import type { TestProjectId } from "../contracts/testingContracts";

interface CreateVitestProjectOptions {
  projectId: TestProjectId;
  include: string[];
  environment: "node" | "jsdom";
  setupFiles?: string[];
  testTimeout?: number;
  hookTimeout?: number;
  fileParallelism?: boolean;
  resolveAlias?: Record<string, string>;
}

export function createVitestProject({
  projectId,
  include,
  environment,
  setupFiles = [],
  testTimeout,
  hookTimeout,
  fileParallelism,
  resolveAlias,
}: CreateVitestProjectOptions) {
  return defineProject({
    plugins: [
      {
        // Vitest's ESM runner cannot require local TS modules or apply vi.mock
        // to them. The bundled host path is exercised in esbuildConfig.test.
        name: "rapidb-test-host-modules",
        transform(code, id) {
          if (!/\/src\/extension\/(lazyModules|mcp\/mcpService)\.ts$/.test(id))
            return;
          const imports: string[] = [];
          const body = code.replace(/require\("(\.\/[^"]+)"\)/g, (_, path) => {
            const name = `dependency${imports.length}`;
            imports.push(`import * as ${name} from "${path}";`);
            return name;
          });
          return `${imports.join("\n")}\n${body}`;
        },
      },
      {
        // Webview views and the editor load with import() (separate chunks in
        // the build). Tests import them statically and resolve the import()
        // with a synchronous thenable, so lazyChunk has the module on the
        // first render, as before the split. esbuildConfig.test checks the split.
        name: "rapidb-test-webview-chunks",
        transform(code, id) {
          if (!/\/src\/webview\/.+\.tsx?$/.test(id)) return;
          const imports: string[] = [];
          const body = code.replace(
            /(?<!typeof )\bimport\(("[^"]+")\)/g,
            (_, path: string) => {
              const name = `webviewChunk${imports.length}`;
              imports.push(`import * as ${name} from ${path};`);
              return `loadedWebviewChunk(${name})`;
            },
          );
          if (imports.length === 0) return;
          const loaded = `const loadedWebviewChunk = (value) => ({
  then(onFulfilled) {
    const next = onFulfilled ? onFulfilled(value) : value;
    return typeof next?.then === "function" ? next : loadedWebviewChunk(next);
  },
});`;
          return `${imports.join("\n")}\n${loaded}\n${body}`;
        },
      },
    ],
    resolve: resolveAlias
      ? {
          alias: resolveAlias,
        }
      : undefined,
    test: {
      name: projectId,
      include,
      environment,
      setupFiles,
      testTimeout,
      hookTimeout,
      fileParallelism,
    },
  });
}
