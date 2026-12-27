import { act, fireEvent, render, screen } from "@testing-library/react";
import { createRef } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../../src/webview/components/App";
import {
  formatSQLOrError,
  MonacoEditor,
  type MonacoEditorHandle,
} from "../../src/webview/components/MonacoEditor";
import { resolveQueryEditorState } from "../../src/webview/components/query/queryViewHelpers";
import {
  useConnectionStore,
  useQueryStore,
  useSchemaStore,
} from "../../src/webview/store";
import { editor as mockMonaco, mockShowMessage } from "../mocks/monaco-editor";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  getLastPostedMessage,
} from "./testUtils";

describe("PostgreSQL query formatting", () => {
  it.each([
    ["plain literals", "select 'a'\n 'b';"],
    ["CRLF and escape strings", "select E'it\\'s\\t'\r\n 'fine';"],
    ["CR", "select 'a'\r 'b';"],
    ["line comments", "select 'a' -- join 'quotes'\n -- another\n 'b';"],
    ["doubled quotes", "select 'it''s'\n ' fine';"],
    ["Unicode strings", "select U&'d\\0061'\n 'ta';"],
    ["national strings", "select N'a'\n 'b';"],
    ["bit and hex strings", "select B'10'\n '11', X'fa'\n 'ce';"],
    [
      "multiple literals and statements",
      "select 'a'\n 'b'\n 'c', 'd';\nselect E'e'\n 'f';",
    ],
    ["legacy backslash escapes", "select 'it\\'s'\n ' fine' as value;"],
    [
      "continuation after dollar-quoted text and nested comments",
      "select $$ note's $$, /* outer /* inner */ note's */ 'a'\n 'b';",
    ],
  ])("leaves %s unchanged when a literal is continued", (_label, source) => {
    expect(formatSQLOrError(source, "postgresql")).toEqual({ result: source });
  });

  it.each([
    ["ordinary SELECT", "select 'a', 'b';", "SELECT\n  'a',\n  'b';"],
    [
      "newlines inside a string, including doubled quotes",
      "select 'a''\r\n''b' as value;",
      "SELECT\n  'a''\r\n''b' AS value;",
    ],
    [
      "escape string with quote and newline in its body",
      "select E'a\\'\n ' as value;",
      "SELECT\n  E'a\\'\n ' AS value;",
    ],
    [
      "quote-like text in dollar-quoted strings and quoted identifiers",
      `select $tag$'a'\n 'b'$tag$ as "'c'\n 'd'";`,
      `SELECT\n  $tag$'a'\n 'b'$tag$ AS "'c'\n 'd'";`,
    ],
    [
      "ordinary comments",
      "select /* 'a'\n 'b' */ 'c', -- 'd'\n 'e';",
      "SELECT\n  /* 'a'\n  'b' */\n  'c', -- 'd'\n  'e';",
    ],
    [
      "a line comment with a quote after a newline following a literal",
      "select 'a'\n -- 'b'\n as value;",
      "SELECT\n  'a'\n  -- 'b'\n  AS value;",
    ],
  ])("still formats %s and stays stable", (_label, source, expected) => {
    expect(formatSQLOrError(source, "postgresql")).toEqual({
      result: expected,
    });
    expect(formatSQLOrError(expected, "postgresql")).toEqual({
      result: expected,
    });
  });

  it("keeps the Monaco model unchanged through both manual format entry points", () => {
    const create = mockMonaco.create;
    const addAction = vi.fn<ReturnType<typeof create>["addAction"]>();
    const executeEdits = vi.fn();
    vi.spyOn(mockMonaco, "create").mockImplementation((...args) => ({
      ...create(...args),
      addAction,
      executeEdits,
    }));
    addAction.mockReturnValue({ dispose: () => {} });

    const ref = createRef<MonacoEditorHandle>();
    const source = "select 'a'\n 'b';";
    render(
      <MonacoEditor ref={ref} initialValue={source} dialect="postgresql" />,
    );

    expect(ref.current?.format()).toBeNull();
    const shortcut = addAction.mock.calls
      .map(([action]) => action)
      .find((action) => action.id === "rapidb.format");
    expect(shortcut).toBeDefined();
    shortcut?.run();
    expect(executeEdits).not.toHaveBeenCalled();
    expect(ref.current?.getValue()).toBe(source);
  });
});

describe("Oracle query formatting", () => {
  it.each([
    [
      "a package spec and body",
      "CREATE OR REPLACE PACKAGE p AS\n  FUNCTION f RETURN NUMBER;\nEND p;\n/\nCREATE OR REPLACE PACKAGE BODY p AS\n  FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nEND p;\n/\n",
      2,
    ],
    [
      "a trigger followed by ALTER TRIGGER, with CRLF and a spaced slash",
      "CREATE OR REPLACE TRIGGER t BEFORE UPDATE ON x FOR EACH ROW\r\nBEGIN :NEW.n := 1; END;\r\n  /  \r\nALTER TRIGGER t ENABLE",
      1,
    ],
  ])("keeps the slash after %s on a line of its own", (_label, source, slashes) => {
    const formatted = formatSQLOrError(source, "plsql");
    if (!("result" in formatted)) throw new Error(formatted.error);
    const lines = formatted.result.split("\n").map((line) => line.trim());
    expect(lines.filter((line) => line === "/")).toHaveLength(slashes);
    expect(lines.some((line) => line.startsWith("/") && line !== "/")).toBe(
      false,
    );
    expect(formatSQLOrError(formatted.result, "plsql")).toEqual(formatted);
  });

  it.each([
    [
      "a block comment",
      "/* old\n/\nend */ SELECT 1 FROM dual",
      "/* old\n/\nend */",
    ],
    ["a string literal", "SELECT 'a\n/\nb' FROM dual", "'a\n/\nb'"],
  ])("does not split at a slash line inside %s", (_label, source, kept) => {
    const formatted = formatSQLOrError(source, "plsql");
    expect(formatted).toEqual({ result: expect.stringContaining(kept) });
  });

  it.each([
    ["a multi-line q'[...]'", "q'[it's\n  /\n]'"],
    ["a single-line q'{...}'", "q'{a  }  b}'"],
    ["a multi-line nq'!...!'", "nq'!a\nb!'"],
  ])("keeps %s literal byte-identical", (_label, literal) => {
    const source = `select ${literal} as v, 1 from dual where x = ${literal}`;
    const formatted = formatSQLOrError(source, "plsql");
    if (!("result" in formatted)) throw new Error(formatted.error);
    expect(formatted.result.split(literal)).toHaveLength(3);
    expect(formatted.result).toMatch(/^SELECT\n/);
  });

  it("refuses to format an unterminated q-quoted literal", () => {
    expect(formatSQLOrError("SELECT q'[a\nb FROM dual", "plsql")).toEqual({
      error: expect.stringContaining("q'"),
    });
  });
});

describe("formatting a big text", () => {
  const list = (length: number) => Array(length).fill("1").join(", ");

  // sql-formatter's memory grows with the square of the longest list.
  it.each([
    ["a long IN list", `select * from t where a in (${list(9000)})`],
    [
      "many rows of VALUES",
      `insert into t values ${Array(4500).fill("(1)").join(", ")}`,
    ],
    ["deep nesting", `select ${"(".repeat(300)}1`],
  ])("refuses %s instead of using up the memory", (_label, source) => {
    for (const dialect of ["postgresql", "plsql"]) {
      expect(formatSQLOrError(source, dialect)).toEqual({
        error: expect.stringContaining("left as it is"),
      });
    }
  });

  it.each([
    ["a long literal", `select '${"word ".repeat(50_000)}'`, "SELECT\n  '"],
    [
      "many short statements",
      Array(300).fill("insert into t (a) values (1);").join("\n"),
      "INSERT INTO\n  t (a)\nVALUES\n  (1);\n\nINSERT",
    ],
    [
      "a CASE with many branches",
      `select case a ${"when 1 then 2 ".repeat(1500)}end`,
      "SELECT\n  CASE a\n    WHEN 1 THEN 2\n    WHEN",
    ],
  ])("still formats %s", (_label, source, start) => {
    const formatted = formatSQLOrError(source, "mysql");
    if (!("result" in formatted)) throw new Error(formatted.error);
    expect(formatted.result.startsWith(start)).toBe(true);
  });

  it("reports a syntax error in one line", () => {
    expect(formatSQLOrError("select (1", "sqlite")).toEqual({
      error: expect.stringMatching(/^Parse error at token: .{1,60}$/),
    });
  });

  it("explains it at the cursor after the shortcut and keeps the text", () => {
    const create = mockMonaco.create;
    const addAction = vi.fn<ReturnType<typeof create>["addAction"]>(() => ({
      dispose: () => {},
    }));
    const spy = vi
      .spyOn(mockMonaco, "create")
      .mockImplementation((...args) => ({ ...create(...args), addAction }));
    const ref = createRef<MonacoEditorHandle>();
    const source = `select ${list(9000)}`;
    render(<MonacoEditor ref={ref} initialValue={source} dialect="sqlite" />);
    spy.mockRestore();
    mockShowMessage.mockClear();

    addAction.mock.calls
      .find(([action]) => action.id === "rapidb.format")?.[0]
      .run();
    expect(mockShowMessage).toHaveBeenCalledExactlyOnceWith(
      expect.stringContaining("too large"),
      expect.anything(),
    );
    expect(ref.current?.getValue()).toBe(source);
  });
});

describe("query panel formatting on open", () => {
  const targetSessionKey = "a".repeat(64);
  beforeEach(() => {
    clearPostedMessages();
    useConnectionStore.setState({ connections: [], activeConnectionId: "" });
    useQueryStore.setState({
      status: "idle",
      result: null,
      activeOperation: null,
    });
    useSchemaStore.setState({ schemaByConnection: {} });
  });

  afterEach(() => {
    delete window.__RAPIDB_INITIAL_STATE__;
  });

  it.each([
    { label: "ordinary query", source: "select 1;", expected: "SELECT\n  1;" },
    {
      label: "query too big to format",
      source: `select ${Array(9000).fill("1").join(",")};`,
      expected: `select ${Array(9000).fill("1").join(",")};`,
    },
    {
      label: "query with a continued literal",
      source: "select 'a'\n 'b';",
      expected: "select 'a'\n 'b';",
    },
    {
      label: "bookmark",
      source: "select 1;",
      expected: "select 1;",
      bookmark: true,
    },
    {
      label: "pinned bookmark",
      source: "select 1;",
      expected: "select 1;",
      bookmark: true,
      postgresDatabase: "app_db",
    },
    {
      label: "SQL Server pinned bookmark",
      source: "select DB_NAME();",
      expected: "select DB_NAME();",
      bookmark: true,
      mssqlDatabase: "  Case]Δ  ",
    },
    {
      label: "ordinary pinned query",
      source: "select 1;",
      expected: "SELECT\n  1;",
      postgresDatabase: "app_db",
    },
    {
      label: "query with an explicit opt-in",
      source: "select 1;",
      expected: "SELECT\n  1;",
      optIn: true,
    },
  ])("opens and runs a $label without unwanted formatting", async ({
    source,
    expected,
    bookmark,
    postgresDatabase,
    mssqlDatabase,
    optIn,
  }) => {
    const type = mssqlDatabase === undefined ? "pg" : "mssql";
    const pinnedDatabase = postgresDatabase ?? mssqlDatabase;
    window.__RAPIDB_INITIAL_STATE__ = {
      view: "query",
      connectionId: "conn-1",
      connectionType: type,
      targetBinding: { connectionId: "conn-1", sessionKey: targetSessionKey },
      postgresDatabase,
      mssqlDatabase,
      queryText: source,
      formatOnOpen: bookmark ? false : optIn,
      isBookmarked: bookmark,
      ...(bookmark && pinnedDatabase
        ? { editorPresentation: { formatOnOpen: false } }
        : {}),
    };
    render(<App />);
    act(() =>
      dispatchIncomingMessage("connections", [
        {
          id: "conn-1",
          name: "Primary",
          type,
          targetSessionKey,
          editorPresentation: {
            formatOnOpen: !optIn,
            editorLanguage: "sql",
            sqlDialect: type === "pg" ? "postgresql" : "transactsql",
          },
        },
      ]),
    );
    await act(
      () =>
        new Promise<void>((resolve) => {
          requestAnimationFrame(() => requestAnimationFrame(() => resolve()));
        }),
    );

    if (pinnedDatabase !== undefined) {
      expect(
        screen.getByText(
          `Pinned target: Primary / ${JSON.stringify(pinnedDatabase)}`,
          {
            normalizer: (text) => text,
          },
        ),
      ).toBeTruthy();
      expect(
        screen.queryByRole("combobox", { name: "Active connection" }),
      ).toBeNull();
    }
    if (bookmark) {
      expect(screen.getByRole("button", { name: "Bookmark" }).title).toBe(
        "Already bookmarked",
      );
    }
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    expect(getLastPostedMessage()).toEqual({
      type: "executeQuery",
      payload: expect.objectContaining({
        queryText: expected,
        connectionId: "conn-1",
        targetSessionKey,
      }),
    });
  });

  it("does not carry the original panel preference to another connection", () => {
    const state = resolveQueryEditorState({
      initialConnectionId: "conn-1",
      editorPresentation: { formatOnOpen: false, sqlDialect: "postgresql" },
      formatOnOpen: false,
      resolvedConnectionId: "conn-2",
      activeConnection: {
        id: "conn-2",
        name: "MySQL",
        type: "mysql",
        editorPresentation: {
          formatOnOpen: true,
          editorLanguage: "sql",
          sqlDialect: "mysql",
        },
      },
    });
    expect(state.shouldFormatOnOpen).toBe(true);
    expect(state.sqlDialect).toBe("mysql");
  });

  it.each([
    ["javascript", true, false, "Formatting is not available for this editor"],
    ["json", false, false, "Formatting is not available for this editor"],
    ["json", true, true, "Format JSON (Shift+Alt+F)"],
  ] as const)("titles the format button for a %s editor (allowFormatting %s)", (editorLanguage, allowFormatting, canFormat, title) => {
    const state = resolveQueryEditorState({
      activeConnection: undefined,
      initialConnectionId: "conn-1",
      formatOnOpen: false,
      resolvedConnectionId: "conn-1",
      editorPresentation: { editorLanguage, allowFormatting },
    });
    expect(state.canFormat).toBe(canFormat);
    expect(state.formatButtonTitle).toBe(title);
  });
});
