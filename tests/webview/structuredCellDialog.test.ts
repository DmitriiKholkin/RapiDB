import { describe, expect, it } from "vitest";
import type { ColumnTypeMeta } from "../../src/shared/tableTypes";
import {
  getStructuredCellDialogValue,
  getStructuredCellDraftValidationError,
  serializeStructuredCellDialogDraft,
} from "../../src/webview/components/table/structuredCellDialog";
import { formatJsonPreservingTokens } from "../../src/webview/utils/jsonFormatting";

const textColumn: Pick<ColumnTypeMeta, "category" | "nativeType"> = {
  category: "text",
  nativeType: "TEXT",
};

const xmlColumn: Pick<ColumnTypeMeta, "category" | "nativeType"> = {
  category: "text",
  nativeType: "XML",
};

describe("DynamoDB native structured drafts", () => {
  it.each([
    ["[]", "A DynamoDB binary set cannot be empty. Enter at least one value."],
    [
      '["not-base64!"]',
      '"not-base64!" in the DynamoDB binary set is not hex (0x...) or canonical base64.',
    ],
  ])("rejects invalid Binary Set JSON %s", (text, message) => {
    expect(
      getStructuredCellDraftValidationError(text, {
        category: "array",
        nativeType: "binary set",
      }),
    ).toBe(message);
  });
  it.each([
    '["0x01", "Ag=="]',
    '[""]',
  ])("accepts Binary Set JSON %s", (text) => {
    expect(
      getStructuredCellDraftValidationError(text, {
        category: "array",
        nativeType: "binary set",
      }),
    ).toBeNull();
  });
  it.each([
    ["string set", '["tag", false]', /JSON array of strings/],
    ["number set", "[1e10000]", /overflow/],
  ])("rejects invalid %s drafts: %s", (nativeType, text, message) => {
    expect(
      getStructuredCellDraftValidationError(text, {
        category: "array",
        nativeType,
      }),
    ).toMatch(message);
  });
  it.each(["{}"])("rejects a non-array DynamoDB List draft: %s", (draft) => {
    expect(
      getStructuredCellDraftValidationError(draft, {
        category: "array",
        nativeType: "list",
      }),
    ).toMatch(/JSON array/);
  });
  it.each([
    ["string set", "array", "<<'a', 'O''Brien', 'a,b'>>"],
    [
      "map",
      "json",
      'DynamoDB native value (nested sets/binary): {"M":{"bytes":{"B":"Ag=="},"n":{"N":"9007199254740993"}}}',
    ],
  ] as const)("accepts native %s text without rewriting it", (nativeType, category, text) => {
    const column = { nativeType, category };
    expect(getStructuredCellDraftValidationError(text, column)).toBeNull();
    expect(serializeStructuredCellDialogDraft(text, column)).toBe(text);
  });

  it.each([
    ["number set", "array", "<<1, invalid>>"],
    [
      "map",
      "json",
      'DynamoDB native value (nested sets/binary): {"M":{"bad":{"N":"oops"}}}',
    ],
  ] as const)("blocks malformed native %s input %s", (nativeType, category, text) => {
    expect(
      getStructuredCellDraftValidationError(text, { nativeType, category }),
    ).toBeTruthy();
  });
});

describe("getStructuredCellDialogValue", () => {
  it("formats a long JSON array without rewriting duplicate keys, escapes or numbers", () => {
    const column = { category: "json", nativeType: "JSON" } as const;
    const item = String.raw`{"a":1.00e+3,"a":["\u0061",{},[]]}`;
    const pretty =
      '  {\n    "a": 1.00e+3,\n    "a": [\n      "\\u0061",\n      {},\n      []\n    ]\n  }';
    const text = `[${Array(2000).fill(item).join(",")}]`;
    expect(getStructuredCellDialogValue(text, column)?.formattedText).toBe(
      `[\n${Array(2000).fill(pretty).join(",\n")}\n]`,
    );
    const invalid = `${text.slice(0, -1)},]`;
    expect(getStructuredCellDialogValue(invalid, column)?.formattedText).toBe(
      invalid,
    );
  });

  // Lexical errors win over earlier syntax errors, and syntax errors over the
  // output size limit, even though formatting now streams one token at a time.
  const deep = `${"[".repeat(3000)}1${"]".repeat(3000)}`;
  it.each([
    [String.raw`[1 2, "\q"]`, "Invalid escape at position 8"],
    [deep, "Formatted JSON exceeds the safe output size limit"],
    [`${deep},`, "Unexpected token , at position 6001"],
  ])("keeps JSON diagnostic priority for %#", (input, error) => {
    expect(formatJsonPreservingTokens(input)).toEqual({ error });
  });

  it("returns empty editors for nullable structured null values", () => {
    expect(
      getStructuredCellDialogValue(null, {
        category: "json",
        nativeType: "JSON",
      }),
    ).toEqual({
      kind: "json",
      language: "json",
      formattedText: "",
    });

    expect(
      getStructuredCellDialogValue(undefined, {
        category: "array",
        nativeType: "TEXT[]",
      }),
    ).toEqual({
      kind: "array",
      language: "json",
      formattedText: "",
    });

    expect(
      getStructuredCellDialogValue(null, {
        category: "text",
        nativeType: "XML",
      }),
    ).toEqual({
      kind: "xml",
      language: "xml",
      formattedText: "",
    });

    expect(getStructuredCellDialogValue(null, textColumn)).toBeNull();
  });

  it("formats array and object runtime values only for structured column types", () => {
    expect(
      getStructuredCellDialogValue(["alpha", "beta"], {
        category: "array",
        nativeType: "TEXT[]",
      }),
    ).toEqual({
      kind: "array",
      language: "json",
      formattedText: '[\n  "alpha",\n  "beta"\n]',
    });

    expect(
      getStructuredCellDialogValue(
        { nested: { ok: true } },
        {
          category: "json",
          nativeType: "JSONB",
        },
      ),
    ).toEqual({
      kind: "json",
      language: "json",
      formattedText: '{\n  "nested": {\n    "ok": true\n  }\n}',
    });

    expect(
      getStructuredCellDialogValue(
        { nested: [1, 2] },
        {
          category: "array",
          nativeType: "JSONB",
        },
      ),
    ).toEqual({
      kind: "array",
      language: "json",
      formattedText: '{\n  "nested": [\n    1,\n    2\n  ]\n}',
    });

    expect(
      getStructuredCellDialogValue({ nested: { ok: true } }, textColumn),
    ).toEqual({
      kind: "text",
      language: "plaintext",
      formattedText: '{"nested":{"ok":true}}',
    });
  });

  it("uses the real column type instead of string content when choosing the dialog", () => {
    expect(
      getStructuredCellDialogValue('{"nested":{"ok":true}}', {
        category: "json",
        nativeType: "JSON",
      }),
    ).toEqual({
      kind: "json",
      language: "json",
      formattedText: '{\n  "nested": {\n    "ok": true\n  }\n}',
    });

    expect(
      getStructuredCellDialogValue('["alpha","beta"]', {
        category: "array",
        nativeType: "TEXT[]",
      }),
    ).toEqual({
      kind: "array",
      language: "json",
      formattedText: '[\n  "alpha",\n  "beta"\n]',
    });

    expect(
      getStructuredCellDialogValue("42", {
        category: "json",
        nativeType: "JSON",
      }),
    ).toEqual({
      kind: "json",
      language: "json",
      formattedText: "42",
    });

    expect(
      getStructuredCellDialogValue('{"nested":{"ok":true}}', textColumn),
    ).toEqual({
      kind: "text",
      language: "plaintext",
      formattedText: '{"nested":{"ok":true}}',
    });
    expect(
      getStructuredCellDialogValue('["alpha","beta"]', textColumn),
    ).toEqual({
      kind: "text",
      language: "plaintext",
      formattedText: '["alpha","beta"]',
    });
  });

  it("opens multiline plain text without changing its contents", () => {
    const multilineText = "\nfirst line\r\nsecond line\n";

    expect(getStructuredCellDialogValue(multilineText, textColumn)).toEqual({
      kind: "text",
      language: "plaintext",
      formattedText: multilineText,
    });
    expect(serializeStructuredCellDialogDraft(multilineText, textColumn)).toBe(
      multilineText,
    );
  });

  it("uses xml native types for xml columns instead of xml-looking content", () => {
    expect(
      getStructuredCellDialogValue(
        '<root><item id="1">Alice</item><item id="2"/></root>',
        xmlColumn,
      ),
    ).toEqual({
      kind: "xml",
      language: "xml",
      formattedText: '<root><item id="1">Alice</item><item id="2"/></root>',
    });

    expect(
      getStructuredCellDialogValue("   ", {
        category: "text",
        nativeType: "XML",
      }),
    ).toBeNull();

    expect(
      getStructuredCellDialogValue("not-xml-but-typed-xml", xmlColumn),
    ).toEqual({
      kind: "xml",
      language: "xml",
      formattedText: "not-xml-but-typed-xml",
    });

    expect(
      getStructuredCellDialogValue(
        '<root><item id="1">Alice</item></root>',
        textColumn,
      ),
    ).toEqual({
      kind: "text",
      language: "plaintext",
      formattedText: '<root><item id="1">Alice</item></root>',
    });

    expect(getStructuredCellDialogValue("hello world", textColumn)).toEqual({
      kind: "text",
      language: "plaintext",
      formattedText: "hello world",
    });
  });

  it("returns the JSON/array draft text verbatim so trailing zeros survive", () => {
    expect(
      serializeStructuredCellDialogDraft(
        '{"amt_estimated_loan":13000.0,"rate_interest_annual":0.95}',
        {
          category: "json",
          nativeType: "JSON",
        },
      ),
    ).toBe('{"amt_estimated_loan":13000.0,"rate_interest_annual":0.95}');

    expect(
      serializeStructuredCellDialogDraft("[13000.0,42.5]", {
        category: "array",
        nativeType: "NUMERIC[]",
      }),
    ).toBe("[13000.0,42.5]");

    expect(
      serializeStructuredCellDialogDraft("[1, 2, 3]", {
        category: "array",
        nativeType: "TEXT[]",
      }),
    ).toBe("[1, 2, 3]");
  });

  it("preserves whitespace between XML elements when opening and saving", () => {
    const xml = "<p><b>Hello</b> <i>world</i>\n  <pre>  a\n  b </pre></p>";
    const dialogValue = getStructuredCellDialogValue(xml, xmlColumn);
    expect(dialogValue?.formattedText).toBe(xml);
    expect(
      serializeStructuredCellDialogDraft(
        dialogValue?.formattedText ?? "",
        xmlColumn,
      ),
    ).toBe(xml);
    expect(
      serializeStructuredCellDialogDraft(
        '<root>\n  <item id="1">Alice</item> <item id="2"/></root>\n',
        xmlColumn,
      ),
    ).toBe('<root>\n  <item id="1">Alice</item> <item id="2"/></root>');
  });

  it("pretty-prints JSON text without losing trailing zeros", () => {
    const result = getStructuredCellDialogValue(
      '{"amt_estimated_loan":13000.0,"rate_interest_annual":0.95}',
      {
        category: "json",
        nativeType: "JSONB",
      },
    );
    expect(result).toEqual({
      kind: "json",
      language: "json",
      formattedText:
        '{\n  "amt_estimated_loan": 13000.0,\n  "rate_interest_annual": 0.95\n}',
    });
  });
});

describe("getStructuredCellDraftValidationError", () => {
  it.each([
    '{"a,b","NULL",NULL,"a\\\\b"}',
    " {9007199254740993,9007199254740992} ",
  ])("accepts supported PostgreSQL array text without rewriting %s", (input) => {
    const column = { category: "array", nativeType: "integer[]" } as const;
    expect(getStructuredCellDraftValidationError(input, column)).toBeNull();
    expect(serializeStructuredCellDialogDraft(input, column)).toBe(
      input.trim(),
    );
  });

  it.each([
    "{1,}",
    '{"unterminated}',
  ])("rejects malformed PostgreSQL native literals %s", (input) => {
    expect(
      getStructuredCellDraftValidationError(input, {
        category: "array",
        nativeType: "integer[]",
      }),
    ).toBe(
      "Enter a valid PostgreSQL array literal before applying this value.",
    );
  });

  it("accepts valid JSON after a BOM, which is trimmed before it is stored", () => {
    const column = { category: "json", nativeType: "json" } as const;
    expect(
      getStructuredCellDraftValidationError('\uFEFF{"a": 1}', column),
    ).toBeNull();
    expect(serializeStructuredCellDialogDraft('\uFEFF{"a": 1}', column)).toBe(
      '{"a": 1}',
    );
  });
  it("blocks invalid JSON drafts while preserving valid raw JSON tokens", () => {
    const mongoObject = { category: "json", nativeType: "object" } as const;

    expect(getStructuredCellDraftValidationError('{"k":}', mongoObject)).toBe(
      "Enter valid JSON before applying this value.",
    );
    expect(
      getStructuredCellDraftValidationError('{"amount":13000.0}', mongoObject),
    ).toBeNull();
    expect(
      getStructuredCellDraftValidationError("", mongoObject, true),
    ).toBeNull();
  });

  it("does not impose JSON validation on plain text and XML columns", () => {
    expect(
      getStructuredCellDraftValidationError("not JSON", textColumn),
    ).toBeNull();
    expect(
      getStructuredCellDraftValidationError("<root>", xmlColumn),
    ).toBeNull();
  });
});

it("accepts a PostgreSQL array literal for a domain over an array", () => {
  const column = {
    category: "array",
    nativeType: "public.scores",
    postgresDomainBase: "integer[]",
  } as const;
  expect(getStructuredCellDraftValidationError("{1,2}", column)).toBeNull();
  expect(getStructuredCellDraftValidationError("{1,2", column)).toMatch(
    /valid PostgreSQL array literal/,
  );
});
