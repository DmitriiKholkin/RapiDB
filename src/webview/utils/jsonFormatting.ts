const JSON_NUMBER_RE = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
const JSON_KEYWORDS = ["true", "false", "null"] as const;

type JsonTokenKind = "value" | "{" | "}" | "[" | "]" | "," | ":";

interface JsonToken {
  kind: JsonTokenKind;
  text: string;
  offset: number;
  isString: boolean;
}

class JsonFormatError extends Error {}

function describeToken(token: JsonToken | undefined): string {
  return token
    ? `Unexpected token ${token.text.slice(0, 20)} at position ${token.offset}`
    : "Unexpected end of JSON input";
}

function readTokenAt(
  input: string,
  pos: number,
  re: RegExp,
): string | undefined {
  re.lastIndex = pos;
  return re.exec(input)?.[0];
}

function readStringAt(input: string, start: number): string {
  for (let pos = start + 1; pos < input.length; pos++) {
    const code = input.charCodeAt(pos);
    if (code === 0x22) return input.slice(start, pos + 1);
    if (code < 0x20) {
      throw new JsonFormatError(`Invalid control character at position ${pos}`);
    }
    if (code !== 0x5c) continue;
    const escapeCode = input[++pos];
    if (escapeCode === "u") {
      for (let digit = 0; digit < 4; digit++) {
        const hex = input.charCodeAt(++pos);
        if (
          !(
            (hex >= 0x30 && hex <= 0x39) ||
            (hex >= 0x41 && hex <= 0x46) ||
            (hex >= 0x61 && hex <= 0x66)
          )
        ) {
          throw new JsonFormatError(
            `Invalid Unicode escape at position ${pos}`,
          );
        }
      }
    } else if (escapeCode === undefined || !'"\\/bfnrt'.includes(escapeCode)) {
      throw new JsonFormatError(`Invalid escape at position ${pos}`);
    }
  }
  throw new JsonFormatError("Unexpected end of JSON string");
}

function nextToken(input: string, pos: number): JsonToken | undefined {
  while (pos < input.length) {
    const ch = input[pos];
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r") {
      pos++;
      continue;
    }
    if (
      ch === "{" ||
      ch === "}" ||
      ch === "[" ||
      ch === "]" ||
      ch === "," ||
      ch === ":"
    ) {
      return { kind: ch, text: ch, offset: pos, isString: false };
    }
    let text: string | undefined;
    if (ch === '"') {
      text = readStringAt(input, pos);
    } else if (ch === "-" || (ch >= "0" && ch <= "9")) {
      text = readTokenAt(input, pos, JSON_NUMBER_RE);
    } else {
      text = JSON_KEYWORDS.find((keyword) => input.startsWith(keyword, pos));
    }
    if (!text) {
      throw new JsonFormatError(`Unexpected token ${ch} at position ${pos}`);
    }
    return { kind: "value", text, offset: pos, isString: ch === '"' };
  }
}

// One token of lookahead is enough for both validation and empty containers.
// Do not retain an object per punctuation mark in large cell values.
function visitTokens(
  input: string,
  visit: (token: JsonToken, next: JsonTokenKind | undefined) => void,
): void {
  const stack: ("{" | "[")[] = [];
  let current = nextToken(input, 0);
  const unexpected = (): never => {
    // The original tokenizer reported lexical errors before syntax errors,
    // even when the bad escape or character occurred later in the input.
    let remaining = current;
    while (remaining) {
      remaining = nextToken(input, remaining.offset + remaining.text.length);
    }
    throw new JsonFormatError(describeToken(current));
  };
  const consume = (predicate: (token: JsonToken) => boolean): JsonToken => {
    const token = current;
    if (!token || !predicate(token)) {
      return unexpected();
    }
    current = nextToken(input, token.offset + token.text.length);
    visit(token, current?.kind);
    return token;
  };
  const expectKey = () => {
    consume((token) => token.isString);
    consume((token) => token.kind === ":");
  };

  let needValue = true;
  while (true) {
    if (needValue) {
      const token = consume(
        (t) => t.kind === "value" || t.kind === "{" || t.kind === "[",
      );
      if (token.kind !== "{" && token.kind !== "[") {
        needValue = false;
      } else {
        stack.push(token.kind);
        const close = token.kind === "{" ? "}" : "]";
        if (current?.kind === close) {
          consume((t) => t.kind === close);
          stack.pop();
          needValue = false;
        } else if (token.kind === "{") {
          expectKey();
        }
      }
      continue;
    }
    const container = stack[stack.length - 1];
    if (!container) {
      break;
    }
    const close = container === "{" ? "}" : "]";
    const token = consume((t) => t.kind === "," || t.kind === close);
    if (token.kind === ",") {
      if (container === "{") {
        expectKey();
      }
      needValue = true;
    } else {
      stack.pop();
    }
  }
  if (current) unexpected();
}

export function jsonTokenSpans(
  input: string,
): { text: string; start: number }[] | null {
  try {
    const spans: { text: string; start: number }[] = [];
    visitTokens(input, ({ text, offset }) =>
      spans.push({ text, start: offset }),
    );
    return spans;
  } catch {
    return null;
  }
}

export function formatJsonPreservingTokens(
  input: string,
): { result: string } | { error: string } {
  if (!input.trim()) {
    return { result: input };
  }
  try {
    const maxLength = Math.max(16 * 1024 * 1024, input.length * 4);
    const parts: string[] = [];
    const chunks: string[] = [];
    let length = 0;
    let indent = 0;
    const append = (text: string) => {
      length += text.length;
      if (length <= maxLength) parts.push(text);
    };
    const indentation: string[] = [];
    const indentAfter = (text: string) => {
      length += text.length + indent * 2;
      if (length > maxLength) return;
      // Reuse common widths without retaining quadratic space for deep input.
      if (indent < 32) indentation[indent] ??= "  ".repeat(indent);
      parts.push(text, indentation[indent] ?? "  ".repeat(indent));
    };
    let empty = false;
    visitTokens(input, ({ kind, text }, next) => {
      if (length > maxLength) return;
      if (parts.length >= 8192) {
        chunks.push(parts.join(""));
        parts.length = 0;
      }
      if (kind === "{" || kind === "[") {
        if (next === "}" || next === "]") {
          append(text);
          empty = true;
          return;
        }
        indent++;
        indentAfter(`${text}\n`);
      } else if (kind === "}" || kind === "]") {
        if (!empty) {
          indent--;
          indentAfter("\n");
        }
        empty = false;
        append(text);
      } else if (kind === ",") {
        indentAfter(",\n");
      } else if (kind === ":") {
        append(": ");
      } else {
        append(text);
      }
    });
    if (length > maxLength) {
      return { error: "Formatted JSON exceeds the safe output size limit" };
    }
    chunks.push(parts.join(""));
    return { result: chunks.join("") };
  } catch (err: unknown) {
    return { error: err instanceof Error ? err.message : String(err) };
  }
}
