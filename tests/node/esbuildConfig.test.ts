import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { posix } from "node:path";
import { runInNewContext } from "node:vm";
import { build } from "esbuild";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import {
  extensionConfig,
  vendorSiblings,
  webviewConfig,
} from "../../esbuild.config.mjs";

function readEsbuildConfigSource(): string {
  return readFileSync(
    new URL("../../esbuild.config.mjs", import.meta.url),
    "utf8",
  );
}

function evaluateHost(
  source: string,
  load: (name: string) => unknown,
  loaded: string[],
  vscode: object = {},
) {
  const target = { exports: {} };
  runInNewContext(source, {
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
        ? Object.assign(
            Object.create(new Proxy({}, { get: () => class {} })),
            vscode,
          )
        : load(name);
    },
  });
  return target.exports;
}

describe("esbuild config", () => {
  it("keeps lazy dependencies out of the file parsed on activation", async () => {
    const { metafile, outputFiles } = await build({
      ...extensionConfig,
      minify: true,
      sourcemap: false,
      write: false,
      metafile: true,
      logLevel: "silent",
    });
    const host = metafile.outputs["dist/extension.js"];
    expect(host.bytes).toBeLessThan(2_000_000);
    const entry = outputFiles.find((file) =>
      file.path.endsWith("extension.js"),
    );
    const loaded: string[] = [];
    evaluateHost(entry?.text ?? "", createRequire(import.meta.url), loaded);
    expect(loaded).toContain("vscode");
    expect(loaded.filter((name) => name.startsWith("."))).toEqual([]);
    expect(
      Object.keys(host.inputs).filter(
        (file) =>
          file.startsWith("node_modules/") &&
          !file.startsWith("node_modules/agent-base/") &&
          !file.endsWith("/package.json"),
      ),
    ).toEqual([]);
    // A module bundled into two outputs runs twice: separate classes break
    // instanceof and separate registries lose shared state. Only packages
    // without state RapiDB relies on may be copied (OpenTelemetry keeps its
    // state on a global Symbol).
    const copyable = new Set([
      "@opentelemetry/api",
      "debug",
      "inherits",
      "ms",
      "safe-buffer",
      "tslib",
    ]);
    const owners = new Map<string, string>();
    const copied = new Set<string>();
    for (const [file, output] of Object.entries(metafile.outputs)) {
      for (const edge of output.imports) {
        if (edge.path.startsWith(".") || posix.isAbsolute(edge.path)) {
          expect(
            metafile.outputs[posix.join(posix.dirname(file), edge.path)],
            edge.path,
          ).toBeDefined();
        }
      }
      for (const input of Object.keys(output.inputs)) {
        if (input.includes(":") || input.endsWith("/package.json")) continue;
        const name = /.*node_modules\/((?:@[^/]+\/)?[^/]+)\//.exec(input)?.[1];
        if (owners.has(input) && !copyable.has(name ?? "")) copied.add(input);
        owners.set(input, file);
      }
    }
    expect([...copied]).toEqual([]);
  });

  it("installs one copy of each package shared by bare name", () => {
    // A nested copy (another version) would be silently replaced by ours.
    const { packages } = JSON.parse(
      readFileSync(new URL("../../package-lock.json", import.meta.url), "utf8"),
    ) as { packages: Record<string, unknown> };
    for (const name of vendorSiblings.keys()) {
      expect(
        Object.keys(packages).filter((path) =>
          `/${path}`.endsWith(`/node_modules/${name}`),
        ),
        name,
      ).toEqual([`node_modules/${name}`]);
    }
  });

  it("recognizes foreign DynamoDB errors with a minified SDK", async () => {
    const result = await build({
      ...extensionConfig,
      stdin: {
        contents: `
          export { isServerReportedQueryError } from "./src/extension/dbDrivers/queryErrorOutcome";
          export { isDynamoDBError } from "./src/extension/dbDrivers/clientModules";
          export { ResourceNotFoundException as SsoNotFound } from "@aws-sdk/nested-clients/sso";
          export const loadDynamo = () => require("./src/extension/dbDrivers/clients/dynamodb");
        `,
        resolveDir: process.cwd(),
      },
      entryPoints: [],
      plugins: [],
      minify: true,
      sourcemap: false,
      write: false,
      logLevel: "silent",
    });
    const load = createRequire(import.meta.url);
    const host = evaluateHost(
      result.outputFiles[0].text,
      load,
      [],
    ) as typeof import("../../src/extension/dbDrivers/queryErrorOutcome") &
      typeof import("../../src/extension/dbDrivers/clientModules") & {
        SsoNotFound: typeof import("@aws-sdk/nested-clients/sso").ResourceNotFoundException;
        loadDynamo: () => typeof import("@aws-sdk/client-dynamodb");
      };
    const foreign = load(
      "@aws-sdk/client-dynamodb",
    ) as typeof import("@aws-sdk/client-dynamodb");
    const options = { $metadata: { httpStatusCode: 400 }, message: "missing" };
    const shape = {
      ...options,
      $fault: "client",
      name: "ResourceNotFoundException",
    };
    // MongoDB's MONGODB-AWS loads our credential providers (SSO, STS, Cognito
    // clients) without the DynamoDB client: no DynamoDB error exists yet.
    const sso = new host.SsoNotFound(options);
    for (const error of [sso, shape]) {
      expect(host.isDynamoDBError(error)).toBe(false);
      expect(host.isServerReportedQueryError({ cause: error })).toBe(false);
    }
    const ours = host.loadDynamo();
    expect(
      host.isServerReportedQueryError(
        new ours.ResourceNotFoundException(options),
      ),
    ).toBe(true);
    for (const error of [
      // Same name from our own SSO client (credential providers).
      sso,
      Object.assign(new Error(), { name: shape.name }),
      { ...shape, $metadata: undefined },
      { ...shape, $fault: "unknown" },
      { ...shape, name: "OtherServiceException" },
    ])
      expect(host.isDynamoDBError(error)).toBe(false);
    expect(
      host.isServerReportedQueryError(
        new foreign.ResourceNotFoundException(options),
      ),
    ).toBe(true);
    expect(
      host.isServerReportedQueryError({
        ...options,
        name: "DynamoDBServiceException",
        $fault: "client",
      }),
    ).toBe(true);
    // Catch new modeled exceptions on SDK upgrades, including non-Exception names.
    const modeled = Object.values(foreign).filter(
      (ctor): ctor is typeof foreign.ResourceNotFoundException =>
        typeof ctor === "function" &&
        Object.prototype.isPrototypeOf.call(
          foreign.DynamoDBServiceException.prototype,
          ctor.prototype,
        ),
    );
    expect(modeled.length).toBeGreaterThan(0);
    for (const Exception of modeled) {
      // The wire name, not the export key.
      const { name } = new Exception(options);
      expect(host.isDynamoDBError({ ...shape, name }), name).toBe(true);
    }
  });

  it("loads clients only for the requested driver and reuses their modules", async () => {
    // Leave package names intact to observe individual imports and inject
    // errors constructed by the same client that the driver received.
    const result = await build({
      ...extensionConfig,
      stdin: {
        contents: `
          import "./src/extension/extension";
          export { ConnectionManager } from "./src/extension/connectionManager";
          export { isServerReportedQueryError } from "./src/extension/dbDrivers/queryErrorOutcome";
          export { isPostgresStatementRejection } from "./src/extension/dbDrivers/postgresStatementRejection";
          export { describeDatabaseReportedError, describeConnectionFailure, isDatabaseTimeLimit } from "./src/extension/mcp/mcpErrors";
          export { McpService } from "./src/extension/mcp/mcpService";
        `,
        resolveDir: process.cwd(),
      },
      entryPoints: [],
      plugins: [],
      packages: "external",
      sourcemap: false,
      write: false,
      logLevel: "silent",
    });
    const loaded: string[] = [];
    const load = createRequire(import.meta.url);
    let clipboard = "";
    const host = evaluateHost(result.outputFiles[0].text, load, loaded, {
      env: {
        clipboard: {
          writeText: async (text: string) => {
            clipboard = text;
          },
        },
      },
      window: { showInformationMessage: async () => undefined },
    }) as typeof import("../../src/extension/connectionManager") &
      typeof import("../../src/extension/dbDrivers/queryErrorOutcome") &
      typeof import("../../src/extension/dbDrivers/postgresStatementRejection") &
      typeof import("../../src/extension/mcp/mcpErrors") &
      typeof import("../../src/extension/mcp/mcpService");
    const { ConnectionManager } = host;
    const manager = Object.create(ConnectionManager.prototype);
    const heavy =
      /^(?:pg|mysql2|mssql|tedious|oracledb|mongodb|mongodb-connection-string-url|redis|typescript|sql-formatter|zod|@elastic|@aws-sdk|@modelcontextprotocol|@tanstack)(?:\/|$)/;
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
    // Another window may serve MCP: copying its config needs no MCP SDK here.
    await Object.assign(Object.create(host.McpService.prototype), {
      token: "token",
      refresh: async () => {},
      getStatus: () => ({ state: "servedElsewhere", port: 1, url: "url" }),
    }).copyClientConfig();
    expect(JSON.parse(clipboard).mcpServers.rapidb.url).toBe("url");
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
    // Before the DynamoDB driver loads, no DynamoDB error exists: a
    // compatible shape is not one and must not trigger the first SDK load.
    expect(
      host.isServerReportedQueryError({
        name: "DynamoDBServiceException",
        $fault: "client",
        $metadata: { httpStatusCode: 400 },
      }),
    ).toBe(false);
    expect(loaded).not.toContain("@aws-sdk/client-dynamodb");
  });

  it("does not blame or block the user when a lazy module is missing", async () => {
    const result = await build({
      ...extensionConfig,
      stdin: {
        contents: `
          export { buildMongoConnectionValidationIssues } from "./src/shared/connectionValidation";
          export { formatMutationPreviewSql } from "./src/extension/utils/mutationPreview";
          export { installLoggerSink } from "./src/extension/utils/logger";
        `,
        resolveDir: process.cwd(),
      },
      entryPoints: [],
      plugins: [],
      packages: "external",
      sourcemap: false,
      write: false,
      logLevel: "silent",
    });
    const host = evaluateHost(
      result.outputFiles[0].text,
      (name) => {
        throw new Error(`Cannot find module ${name}`);
      },
      [],
    ) as typeof import("../../src/shared/connectionValidation") &
      typeof import("../../src/extension/utils/mutationPreview") &
      typeof import("../../src/extension/utils/logger");
    const logged = vi.fn();
    host.installLoggerSink(logged);
    expect(() =>
      host.buildMongoConnectionValidationIssues({
        type: "mongodb",
        connectionUri: "mongodb://127.0.0.1/db",
      }),
    ).toThrow("Cannot find module mongodb-connection-string-url");
    // Formatting is cosmetic: the raw SQL still lets the user apply edits.
    expect(host.formatMutationPreviewSql(["select 1"], undefined)).toBe(
      "select 1;",
    );
    expect(logged).toHaveBeenCalledWith(
      expect.objectContaining({
        message: expect.stringContaining("Cannot find module sql-formatter"),
      }),
    );
  });

  it("keeps the extension bundle configured for the VS Code host runtime", () => {
    const source = readEsbuildConfigSource();

    expect(extensionConfig.entryPoints).toMatchObject({
      extension: "src/extension/extension.ts",
    });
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

    expect(source).toContain('target: ["chrome120"]');
    expect(source).toContain('format: "esm"');
    expect(source).toContain("const isDirectRun =");
    expect(source).toContain("if (isDirectRun) {");
  });

  // Only a real build shows what each panel loads (see the metafile).
  it("loads Monaco only with the editor chunk and each view's libraries only with that view", async () => {
    const result = await build({
      ...webviewConfig,
      sourcemap: false,
      write: false,
      metafile: true,
      logLevel: "silent",
    });
    const outputs = result.metafile.outputs;
    const named = (file: string) =>
      Object.keys(outputs).find((path) => path.endsWith(`/${file}`)) ?? file;
    const chunkOf = (source: string) =>
      Object.keys(outputs).find((path) =>
        outputs[path].entryPoint?.endsWith(source),
      ) ?? source;
    const staticClosure = (start: string) => {
      const seen = new Set<string>();
      const visit = (path: string) => {
        if (seen.has(path) || !outputs[path]) return;
        seen.add(path);
        for (const edge of outputs[path].imports) {
          if (edge.kind === "import-statement") visit(edge.path);
        }
      };
      visit(start);
      return [...seen].flatMap((path) => Object.keys(outputs[path].inputs));
    };
    const loads = (chunk: string, pkg: string) =>
      staticClosure(chunk).some((input) =>
        input.includes(`node_modules/${pkg}/`),
      );
    expect(outputs[named("MonacoEditor.js")].entryPoint).toBe(
      "src/webview/components/MonacoEditor.tsx",
    );
    expect(
      Object.values(outputs).flatMap((output) =>
        output.imports.filter((edge) => edge.path === "./MonacoEditor.js"),
      ),
    ).toEqual([
      { path: "./MonacoEditor.js", kind: "dynamic-import", external: true },
    ]);
    for (const view of [
      named("main.js"),
      chunkOf("QueryView.tsx"),
      chunkOf("TableView.tsx"),
      chunkOf("ErdView.tsx"),
      chunkOf("ConnectionFormView.tsx"),
      chunkOf("McpWriteReviewView.tsx"),
    ]) {
      expect(loads(view, "monaco-editor"), view).toBe(false);
    }
    expect(loads(named("main.js"), "react-dom")).toBe(true);
    for (const [pkg, owner] of [
      ["@xyflow/react", "ErdView.tsx"],
      ["mongodb-connection-string-url", "ConnectionFormView.tsx"],
      ["@tanstack/table-core", "QueryView.tsx"],
    ] as const) {
      expect(loads(named("main.js"), pkg), pkg).toBe(false);
      expect(loads(chunkOf(owner), pkg), pkg).toBe(true);
    }
    expect(loads(chunkOf("TableView.tsx"), "sql-formatter")).toBe(false);
    expect(loads(named("MonacoEditor.js"), "monaco-editor")).toBe(true);
    // Only the languages RapiDB editors use, loaded when a model needs them.
    const languages = Object.keys(outputs)
      .map((path) => outputs[path].entryPoint)
      .filter((entry) => entry?.includes("/basic-languages/"))
      .map((entry) => entry?.split("/").at(-2))
      .sort();
    expect(languages).toEqual(["javascript", "sql", "xml"]);

    const css = (file: string) => Object.keys(outputs[named(file)].inputs);
    expect(css("main.css").some((input) => input.includes("monaco"))).toBe(
      false,
    );
    expect(css("main.css")).toEqual([
      "node_modules/@vscode/codicons/dist/codicon.css",
    ]);
    expect(css("xyflow.css")).toContain(
      "node_modules/@xyflow/react/dist/style.css",
    );
    // The build discards hashed language stylesheets. A new CSS dependency
    // unique to a language would otherwise silently disappear.
    const editorStyles = new Set(css("MonacoEditor.css"));
    for (const path of Object.keys(outputs)) {
      if (/\/[^/]+-[A-Z0-9]+\.css$/.test(path)) {
        expect(
          Object.keys(outputs[path].inputs).filter(
            (input) => !editorStyles.has(input),
          ),
          path,
        ).toEqual([]);
      }
    }
    expect(
      result.outputFiles?.find((file) =>
        file.path.endsWith("/MonacoEditor.css"),
      )?.text,
    ).not.toContain("@font-face");
  });

  it.each([
    false,
    true,
  ])("renders bundled TableView without global React (minify: %s)", async (minify) => {
    const result = await build({
      ...webviewConfig,
      entryPoints: ["src/webview/components/TableView.tsx"],
      format: "cjs",
      splitting: false,
      external: ["react", "react/*", "react-dom", "react-dom/*"],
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
