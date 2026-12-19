// The webview build resolves `import "monaco-editor"` to this file (see
// monacoSubsetPlugin in esbuild.config.mjs). It loads what monaco-editor's
// editor.main.js loads, in the same order, minus the languages no RapiDB
// editor uses. Editor languages: sql, javascript (MongoDB), json, xml and
// plaintext (QueryEditorLanguage, McpWriteReviewContent, structuredCellDialog).
// Add a language here before an editor uses it.
import "monaco-editor/esm/vs/editor/edcore.main.js";
import "monaco-editor/esm/vs/basic-languages/javascript/javascript.contribution.js";
import "monaco-editor/esm/vs/basic-languages/sql/sql.contribution.js";
import "monaco-editor/esm/vs/basic-languages/xml/xml.contribution.js";
import "monaco-editor/esm/vs/language/json/monaco.contribution.js";
import "monaco-editor/esm/vs/language/typescript/monaco.contribution.js";

export * from "monaco-editor/esm/vs/editor/editor.api.js";
