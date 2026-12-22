import { readdir, readFile, rm } from "node:fs/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import * as esbuild from "esbuild";

const isWatch = process.argv.includes("--watch");
const isProduction = process.argv.includes("--production");

const defineNodeEnv = {
  "process.env.NODE_ENV": isProduction ? '"production"' : '"development"',
};

const baseConfig = {
  bundle: true,
  sourcesContent: true,
  minify: isProduction,
  logLevel: "info",
};

const webviewBaseConfig = {
  ...baseConfig,
  tsconfig: "tsconfig.webview.json",
  platform: "browser",
  target: ["chrome120"],
  define: defineNodeEnv,
};

const nodeConfig = {
  ...baseConfig,
  external: ["vscode", "oracledb", "better-sqlite3", "ssh2"],
  format: "cjs",
  platform: "node",
  target: "node20",
  sourcemap: isProduction ? false : "inline",
};

// Split only third-party modules. All drivers, Symbols and client registrations
// stay in one host graph. Group subpaths that must share constructors or patches
// (notably tedious's value parser) in the same CommonJS file.
const vendors = {
  pg: ["pg"],
  mysql: ["mysql2", "mysql2/promise"],
  mssql: [
    "mssql",
    "tedious",
    "tedious/lib/value-parser",
    "tedious/lib/token/helpers",
  ],
  iconv: ["iconv-lite"],
  mongo: ["mongodb"],
  mongoUrl: ["mongodb-connection-string-url"],
  redis: ["redis"],
  elastic: ["@elastic/elasticsearch", "@elastic/transport"],
  dynamo: [
    "@aws-sdk/client-dynamodb",
    "@aws-sdk/core/client",
    "@aws-sdk/xml-builder",
    "@aws-sdk/credential-providers",
    "@aws-sdk/util-dynamodb",
    "@smithy/core/endpoints",
    "@smithy/core/protocols",
    "@smithy/core/schema",
    "@smithy/core/serde",
    "@smithy/node-http-handler",
    "@smithy/signature-v4",
  ],
  mcp: ["@modelcontextprotocol/node", "@modelcontextprotocol/server", "zod"],
  typescript: ["typescript"],
  formatter: ["sql-formatter"],
  export: ["@tanstack/react-table"],
  archive: ["tar-stream"],
};

// Packages that other packages import too, mapped to the importers that share
// our vendor copy: iconv between SQL clients, and Mongo's URL and AWS
// providers with the standalone validator and DynamoDB respectively. They are
// matched by bare name, so each must have one installed copy
// (esbuildConfig.test checks package-lock.json).
export const vendorSiblings = new Map([
  ["iconv-lite", /./],
  ["mongodb-connection-string-url", /./],
  ["@aws-sdk/credential-providers", /[/\\]mongodb[/\\]/],
]);

const vendorPlugin = {
  name: "rapidb-vendors",
  setup(build) {
    const files = new Map();
    for (const [name, packages] of Object.entries(vendors)) {
      for (const pkg of packages) files.set(pkg, name);
    }
    build.onResolve({ filter: /^vendor:/ }, ({ path }) => ({
      path: path.slice(7),
      namespace: "vendor",
    }));
    build.onLoad({ filter: /.*/, namespace: "vendor" }, ({ path }) => ({
      resolveDir: process.cwd(),
      // Preserve import conditions for dual packages (especially Elastic).
      // CJS getters keep optional paths like Mongo's AWS credentials lazy.
      contents: vendors[path]
        .map((pkg, i) =>
          /^(pg|@elastic\/|@modelcontextprotocol\/|zod|@smithy\/core\/|@aws-sdk\/core\/)/.test(
            pkg,
          )
            ? `import * as m${i} from "${pkg}"; exports["${pkg}"] = m${i};`
            : `Object.defineProperty(exports, "${pkg}", {get: () => require("${pkg}")});`,
        )
        .join("\n"),
    }));
    const filter = new RegExp(`^(${[...files.keys()].join("|")})$`);
    build.onResolve({ filter, namespace: "file" }, ({ path, importer }) => {
      const sibling = /[/\\]node_modules[/\\]/.test(importer);
      if (sibling && !vendorSiblings.get(path)?.test(importer)) return;
      return { path, namespace: sibling ? "vendor-sibling" : "vendor-ref" };
    });
    for (const [namespace, prefix] of [
      ["vendor-ref", "./vendor/"],
      ["vendor-sibling", "./"],
    ]) {
      build.onLoad({ filter: /.*/, namespace }, ({ path }) => ({
        contents: `module.exports = require("${prefix}${files.get(path)}.js")["${path}"];`,
      }));
      build.onResolve({ filter: /^\.\//, namespace }, ({ path }) => ({
        path,
        external: true,
      }));
    }
  },
};

export const extensionConfig = {
  ...nodeConfig,
  entryPoints: {
    extension: "src/extension/extension.ts",
    ...Object.fromEntries(
      Object.keys(vendors).map((name) => [`vendor/${name}`, `vendor:${name}`]),
    ),
  },
  outdir: "dist",
  plugins: [vendorPlugin],
};

const webviewOutdir = "dist/webview";

// esbuild also emits CSS for Monaco's dynamic language imports. Native ESM
// never links it; esbuildConfig.test checks MonacoEditor.css covers it all.
const discardLanguageStyles = {
  name: "discard-language-styles",
  setup(build) {
    const { outdir, write } = build.initialOptions;
    if (!outdir || write === false) return;
    build.onEnd(async ({ errors }) => {
      if (errors.length) return;
      const files = await readdir(outdir);
      await Promise.all(
        files
          .filter((file) =>
            /^(javascript|jsonMode|tsMode|xml)-[A-Z0-9]+\.css(\.map)?$/.test(
              file,
            ),
          )
          .map((file) => rm(`${outdir}/${file}`)),
      );
    });
  },
};

const monacoCodiconCss =
  /[\\/]monaco-editor[\\/]esm[\\/]vs[\\/]base[\\/]browser[\\/]ui[\\/]codicons[\\/]codicon[\\/]codicon\.css$/;

// Monaco loads only where an editor is shown (monacoEditorChunk.ts), from its
// own entry point dist/webview/MonacoEditor.js with MonacoEditor.css. The
// import() stays external because esbuild copies the CSS of dynamically
// imported files into the importer's CSS, which would put Monaco's CSS into
// main.css. The entry is part of this build, so shared modules stay shared.
//
// `import "monaco-editor"` loads all 83 languages and four language services;
// here it resolves to monacoEditorSubset.ts, which keeps every editor feature
// and only the languages RapiDB editors use. Monaco's own codicon font is
// dropped: @vscode/codicons (main.css) declares the same family later in the
// cascade, so Monaco's copy was never used.
const monacoEditorPlugin = {
  name: "rapidb-monaco-editor",
  setup(build) {
    build.onResolve({ filter: /^\.\/MonacoEditor$/ }, (args) =>
      args.kind === "dynamic-import"
        ? { path: "./MonacoEditor.js", external: true }
        : undefined,
    );
    build.onResolve({ filter: /^monaco-editor$/ }, () => ({
      path: fileURLToPath(
        new URL("./src/webview/monacoEditorSubset.ts", import.meta.url),
      ),
    }));
    build.onLoad({ filter: monacoCodiconCss }, async (args) => {
      const css = await readFile(args.path, "utf8");
      const withoutFont = css.replace(/@font-face\s*\{[^}]*\}/, "");
      if (withoutFont === css) {
        throw new Error(`No @font-face to drop in ${args.path}`);
      }
      return { contents: withoutFont, loader: "css" };
    });
  },
};

// ES modules with code splitting: each view is a chunk that App loads with
// import(), so a panel evaluates only its own view. createWebviewShell links
// main.css (codicons) and the view's own styles. Keep React Flow a standalone
// CSS entry: importing it from the lazy ErdView would copy it into main.css.
export const webviewConfig = {
  ...webviewBaseConfig,
  entryPoints: [
    "src/webview/main.tsx",
    "src/webview/xyflow.css",
    "src/webview/components/MonacoEditor.tsx",
  ],
  outdir: webviewOutdir,
  entryNames: "[name]",
  chunkNames: "[name]-[hash]",
  splitting: true,
  external: [],
  format: "esm",
  plugins: [monacoEditorPlugin, discardLanguageStyles],
  sourcemap: isProduction ? false : "external",
  loader: {
    ".tsx": "tsx",
    ".ts": "ts",
    ".svg": "dataurl",
    ".png": "dataurl",
    ".css": "css",
    ".ttf": "dataurl",
    ".woff": "dataurl",
    ".woff2": "dataurl",
    ".eot": "dataurl",
  },
};

export const sqliteWorkerConfig = {
  ...nodeConfig,
  entryPoints: ["src/extension/dbDrivers/sqliteWorker.ts"],
  outfile: "dist/sqliteWorker.js",
};

export async function build() {
  // Chunk names carry a content hash: drop chunks of earlier builds so they
  // are not packaged.
  await rm(webviewOutdir, { recursive: true, force: true });
  await rm("dist/vendor", { recursive: true, force: true });
  if (isWatch) {
    console.log("⚡ RapiDB — watch mode (extension + webview)");
    const [extCtx, wvCtx, sqliteCtx] = await Promise.all([
      esbuild.context(extensionConfig),
      esbuild.context(webviewConfig),
      esbuild.context(sqliteWorkerConfig),
    ]);
    await Promise.all([extCtx.watch(), wvCtx.watch(), sqliteCtx.watch()]);
    console.log("👀 Watching for changes...");
  } else {
    console.log(
      `🔨 RapiDB — building (${isProduction ? "production" : "development"})`,
    );
    await Promise.all([
      esbuild.build(extensionConfig),
      esbuild.build(webviewConfig),
      esbuild.build(sqliteWorkerConfig),
    ]);
    console.log("✅ Build complete → dist/");
  }
}

const isDirectRun =
  typeof process.argv[1] === "string" &&
  import.meta.url === pathToFileURL(process.argv[1]).href;

if (isDirectRun) {
  build().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
