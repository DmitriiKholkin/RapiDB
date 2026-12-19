import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { runInNewContext } from "node:vm";
import { build } from "esbuild";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import { extensionConfig, webviewConfig } from "../../esbuild.config.mjs";

function readEsbuildConfigSource(): string {
  return readFileSync(
    new URL("../../esbuild.config.mjs", import.meta.url),
    "utf8",
  );
}

describe("esbuild config", () => {
  it("loads clients only for the requested driver and reuses their modules", async () => {
    const result = await build({
      ...extensionConfig,
      stdin: {
        contents: `
          import "./src/extension/extension";
          export { ConnectionManager } from "./src/extension/connectionManager";
          export { isServerReportedQueryError } from "./src/extension/dbDrivers/queryErrorOutcome";
          export { isPostgresStatementRejection } from "./src/extension/dbDrivers/postgresStatementRejection";
          export { describeDatabaseReportedError, describeConnectionFailure, isDatabaseTimeLimit } from "./src/extension/mcp/mcpErrors";
        `,
        resolveDir: process.cwd(),
      },
      entryPoints: [],
      packages: "external",
      sourcemap: false,
      write: false,
      logLevel: "silent",
    });
    const loaded: string[] = [];
    const load = createRequire(import.meta.url);
    const target = { exports: {} };
    runInNewContext(result.outputFiles[0].text, {
      module: target,
      Error,
      Buffer,
      URL,
      TextEncoder,
      TextDecoder,
      process,
      AbortController,
      require: (name: string) => {
        loaded.push(name);
        return name === "vscode"
          ? Object.create(new Proxy({}, { get: () => class {} }))
          : load(name);
      },
    });
    const host =
      target.exports as typeof import("../../src/extension/connectionManager") &
        typeof import("../../src/extension/dbDrivers/queryErrorOutcome") &
        typeof import("../../src/extension/dbDrivers/postgresStatementRejection") &
        typeof import("../../src/extension/mcp/mcpErrors");
    const { ConnectionManager } = host;
    const manager = Object.create(ConnectionManager.prototype);
    const heavy =
      /^(?:pg|mysql2|mssql|oracledb|mongodb|mongodb-connection-string-url|redis|typescript|sql-formatter|zod|@elastic|@aws-sdk|@modelcontextprotocol|@tanstack)(?:\/|$)/;
    expect(loaded.filter((name) => heavy.test(name))).toEqual([]);
    const plain = new Error("x");
    const mysql = Object.assign(new Error("syntax"), {
      errno: 1064,
      sqlState: "42000",
      code: "ER_PARSE_ERROR",
    });
    expect(host.isServerReportedQueryError(plain)).toBe(false);
    expect(host.isServerReportedQueryError(mysql)).toBe(true);
    expect(host.describeDatabaseReportedError(plain)).toBeUndefined();
    expect(host.describeDatabaseReportedError(mysql)?.message).toBe("syntax");
    for (const error of [plain, mysql]) {
      host.describeConnectionFailure("mysql", error);
      expect(host.isDatabaseTimeLimit(error)).toBe(false);
      expect(host.isPostgresStatementRejection(error)).toBe(false);
    }
    expect(loaded.filter((name) => heavy.test(name))).toEqual([]);
    manager.createDriver({ type: "pg" });
    expect(loaded).toContain("pg");
    const { DatabaseError } = load("pg") as typeof import("pg");
    const rejected = Object.assign(new DatabaseError("syntax", 6, "error"), {
      code: "42601",
      severity: "ERROR",
    });
    expect(host.isServerReportedQueryError(rejected)).toBe(true);
    expect(host.isPostgresStatementRejection(rejected)).toBe(true);
    expect(host.describeDatabaseReportedError(rejected)?.code).toBe("42601");
    expect(
      loaded.filter((name) => heavy.test(name) && !name.startsWith("pg")),
    ).toEqual([]);
    const firstLoad = loaded.length;
    manager.createDriver({ type: "pg" });
    expect(loaded).toHaveLength(firstLoad);
    expect(loaded).not.toContain("oracledb");
    // Smithy accepts compatible service exceptions from another SDK copy.
    expect(
      host.isServerReportedQueryError({
        name: "DynamoDBServiceException",
        $fault: "client",
        $metadata: { httpStatusCode: 400 },
      }),
    ).toBe(true);
  });

  it("keeps the extension bundle configured for the VS Code host runtime", () => {
    const source = readEsbuildConfigSource();

    expect(source).toContain('entryPoints: ["src/extension/extension.ts"]');
    expect(source).toContain('platform: "node"');
    expect(source).toContain('target: "node20"');
    expect(source).toContain('format: "cjs"');
    expect(extensionConfig.external).toEqual([
      "vscode",
      "oracledb",
      "better-sqlite3",
      "ssh2",
    ]);
  });

  it("keeps the webview bundle isolated and the build script side-effect free on import", () => {
    const source = readEsbuildConfigSource();

    expect(source).toContain('entryPoints: ["src/webview/main.tsx"]');
    expect(source).toContain('target: ["chrome120"]');
    expect(source).toContain('format: "iife"');
    expect(source).toContain("const isDirectRun =");
    expect(source).toContain("if (isDirectRun) {");
  });

  it.each([
    false,
    true,
  ])("renders bundled TableView without global React (minify: %s)", async (minify) => {
    const result = await build({
      ...webviewConfig,
      entryPoints: ["src/webview/components/TableView.tsx"],
      format: "cjs",
      external: ["react", "react/*", "react-dom", "react-dom/*"],
      alias: { "monaco-editor": "./tests/mocks/monaco-editor.ts" },
      minify,
      define: {
        "process.env.NODE_ENV": minify ? '"production"' : '"development"',
      },
      sourcemap: false,
      write: false,
      logLevel: "silent",
    });
    const bundledModule = {
      exports: {} as typeof import("../../src/webview/components/TableView"),
    };
    runInNewContext(result.outputFiles[0].text, {
      module: bundledModule,
      exports: bundledModule.exports,
      require: createRequire(import.meta.url),
      window: new EventTarget(),
      self: {},
    });

    const markup = renderToStaticMarkup(
      createElement(bundledModule.exports.TableView, {
        connectionId: "test",
        database: "test",
        schema: "public",
        table: "users",
      }),
    );

    expect(markup).toContain('aria-label="Table data for users"');
    expect(markup).toContain("Loading data...");
  });
});
