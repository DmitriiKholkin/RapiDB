import { readFile, rm } from "node:fs/promises";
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

export const extensionConfig = {
  ...baseConfig,
  entryPoints: ["src/extension/extension.ts"],
  outfile: "dist/extension.js",
  external: ["vscode", "oracledb", "better-sqlite3", "ssh2"],
  format: "cjs",
  platform: "node",
  target: "node20",
  sourcemap: isProduction ? false : "inline",
};

const webviewOutdir = "dist/webview";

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
// main.css (codicons, React Flow) and, for views with editors, MonacoEditor.css.
export const webviewConfig = {
  ...webviewBaseConfig,
  entryPoints: [
    "src/webview/main.tsx",
    "src/webview/components/MonacoEditor.tsx",
  ],
  outdir: webviewOutdir,
  entryNames: "[name]",
  chunkNames: "[name]-[hash]",
  splitting: true,
  external: [],
  format: "esm",
  plugins: [monacoEditorPlugin],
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
  ...extensionConfig,
  entryPoints: ["src/extension/dbDrivers/sqliteWorker.ts"],
  outfile: "dist/sqliteWorker.js",
};

export async function build() {
  // Chunk names carry a content hash: drop chunks of earlier builds so they
  // are not packaged.
  await rm(webviewOutdir, { recursive: true, force: true });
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
