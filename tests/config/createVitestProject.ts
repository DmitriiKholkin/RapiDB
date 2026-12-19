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
