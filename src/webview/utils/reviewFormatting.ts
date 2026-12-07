import { format } from "sql-formatter";
import {
  MSSQL_GO_LINE_SOURCE,
  MYSQL_DELIMITER_LINE_SOURCE,
  ORACLE_SLASH_LINE_SOURCE,
} from "../../shared/sqlScriptSeparators";
import type { QueryEditorSqlDialect } from "../../shared/webviewContracts/query";
import { formatJsonPreservingTokens, jsonTokenSpans } from "./jsonFormatting";
import { hasPostgresStringContinuation } from "./postgresStringContinuation";

type SqlLanguage = NonNullable<
  NonNullable<Parameters<typeof format>[1]>["language"]
>;

const PAIRS: Record<string, string> = {
  "[": "]",
  "(": ")",
  "{": "}",
  "<": ">",
};

const LINE_SEPARATORS: Partial<Record<QueryEditorSqlDialect, RegExp>> = {
  transactsql: new RegExp(MSSQL_GO_LINE_SOURCE, "im"),
  plsql: new RegExp(ORACLE_SLASH_LINE_SOURCE, "m"),
  mysql: new RegExp(MYSQL_DELIMITER_LINE_SOURCE, "im"),
};

function isWordChar(char: string, dialect: QueryEditorSqlDialect): boolean {
  if (char === "#") return dialect !== "mysql";
  return /[\p{L}\p{N}\p{M}_$@.]/u.test(char);
}

function quotedEnd(
  text: string,
  start: number,
  quote: string,
  backslashEscapes: boolean,
): number | null {
  for (let index = start + 1; index < text.length; index += 1) {
    const char = text[index];
    if (backslashEscapes && char === "\\") {
      index += 1;
      continue;
    }
    if (char === quote) {
      if (text[index + 1] === quote) {
        index += 1;
        continue;
      }
      return index + 1;
    }
  }
  return null;
}

function backslashSettingDecides(
  text: string,
  start: number,
  end: number,
  dialect: QueryEditorSqlDialect,
): boolean {
  return (
    (dialect === "mysql" || dialect === "postgresql") &&
    text.slice(start, end).includes("\\")
  );
}

interface ReviewToken {
  text: string;
  start: number;
}

function lexSql(
  text: string,
  dialect: QueryEditorSqlDialect,
): ReviewToken[] | null {
  const tokens: ReviewToken[] = [];
  let index = 0;
  const push = (end: number) => {
    tokens.push({ text: text.slice(index, end), start: index });
    index = end;
  };
  while (index < text.length) {
    const char = text[index];
    const next = text[index + 1] ?? "";
    if (/[ \t\r\n]/.test(char)) {
      index += 1;
      continue;
    }
    if (/\s/u.test(char)) return null;
    if (
      (char === "-" && next === "-") ||
      (char === "#" && dialect === "mysql")
    ) {
      const end = text.slice(index).search(/[\r\n]/);
      const stop = end === -1 ? text.length : index + end;
      push(stop);
      continue;
    }
    if (char === "/" && next === "*") {
      let depth = 0;
      let end = -1;
      for (let at = index; at < text.length - 1; at += 1) {
        if (text[at] === "/" && text[at + 1] === "*") {
          depth += 1;
          at += 1;
          if (
            dialect !== "postgresql" &&
            dialect !== "transactsql" &&
            depth > 1
          )
            depth = 1;
        } else if (text[at] === "*" && text[at + 1] === "/") {
          depth -= 1;
          at += 1;
          if (depth === 0) {
            end = at + 1;
            break;
          }
        }
      }
      if (end === -1) return null;
      push(end);
      continue;
    }
    if (dialect === "postgresql" && char === "$") {
      const tag = /^\$(?:[\p{L}_][\p{L}\p{N}_]*)?\$/u.exec(text.slice(index));
      const before = text[index - 1] ?? "";
      if (tag && !isWordChar(before, dialect)) {
        const close = text.indexOf(tag[0], index + tag[0].length);
        if (close === -1) return null;
        const end = close + tag[0].length;
        push(end);
        continue;
      }
    }
    if (isWordChar(char, dialect)) {
      let end = index + 1;
      while (end < text.length && isWordChar(text[end], dialect)) end += 1;
      const word = text.slice(index, end);
      const amp = text[end] === "&" && /['"]/.test(text[end + 1] ?? "") ? 1 : 0;
      const quote = text[end + amp];
      if (quote === "'" && dialect === "plsql" && /^n?q$/i.test(word)) {
        const open = text[end + 1];
        if (open === undefined || /\s/u.test(open)) return null;
        const close = `${PAIRS[open] ?? open}'`;
        const at = text.indexOf(close, end + 2);
        if (at === -1) return null;
        push(at + 2);
        continue;
      }
      if (quote === "'" || (amp === 1 && quote === '"')) {
        const escapeString = dialect === "postgresql" && /e$/i.test(word);
        const backslash = dialect === "mysql" || escapeString;
        const stop = quotedEnd(text, end + amp, quote, backslash);
        if (stop === null) return null;
        if (
          !escapeString &&
          backslashSettingDecides(text, index, stop, dialect)
        )
          return null;
        push(stop);
        continue;
      }
      push(end);
      continue;
    }
    if (char === "'" || char === '"' || char === "`") {
      const backslash = dialect === "mysql" && char !== "`";
      const stop = quotedEnd(text, index, char, backslash);
      if (stop === null) return null;
      if (char !== "`" && backslashSettingDecides(text, index, stop, dialect))
        return null;
      push(stop);
      continue;
    }
    if (char === "[" && (dialect === "transactsql" || dialect === "sqlite")) {
      const stop = quotedEnd(text, index, "]", false);
      if (stop === null) return null;
      push(stop);
      continue;
    }
    if ("(),;[]{}".includes(char)) {
      push(index + 1);
      continue;
    }
    let end = index + 1;
    while (end < text.length) {
      const at = text[end];
      const after = text[end + 1] ?? "";
      if (
        /\s/u.test(at) ||
        isWordChar(at, dialect) ||
        "'\"`(),;[]{}".includes(at) ||
        (at === "-" && after === "-") ||
        (at === "/" && after === "*") ||
        (at === "#" && dialect === "mysql") ||
        (at === "$" && dialect === "postgresql")
      ) {
        break;
      }
      end += 1;
    }
    if (text.slice(index, end).includes("\\")) return null;
    push(end);
  }
  return tokens;
}

export function sqlReviewTokens(
  text: string,
  dialect: QueryEditorSqlDialect,
): string[] | null {
  return lexSql(text, dialect)?.map((token) => token.text) ?? null;
}

const spacedBefore = (tokens: ReviewToken[], index: number) =>
  index > 0 &&
  tokens[index].start > tokens[index - 1].start + tokens[index - 1].text.length;

export function sameSqlReviewTokens(
  original: string,
  layout: string,
  dialect: QueryEditorSqlDialect,
): boolean {
  const a = lexSql(original, dialect);
  const b = lexSql(layout, dialect);
  return (
    a !== null &&
    b !== null &&
    a.length === b.length &&
    a.every(
      (token, index) =>
        token.text === b[index].text &&
        spacedBefore(a, index) === spacedBefore(b, index),
    )
  );
}

function keepTokenSpacing(
  original: string,
  layout: string,
  lex: (text: string) => ReviewToken[] | null,
): string | undefined {
  const a = lex(original);
  const b = lex(layout);
  if (a === null || b === null || a.length !== b.length) return undefined;
  let result = "";
  for (const [index, token] of a.entries()) {
    if (token.text !== b[index].text) return undefined;
    if (spacedBefore(a, index)) {
      const previous = b[index - 1];
      const gap = layout.slice(
        previous.start + previous.text.length,
        b[index].start,
      );
      result += gap || " ";
    }
    result += token.text;
  }
  return result;
}

function lineBreaksMatter(
  text: string,
  dialect: QueryEditorSqlDialect,
): boolean {
  return (
    LINE_SEPARATORS[dialect]?.test(text) === true ||
    (dialect === "postgresql" && hasPostgresStringContinuation(text))
  );
}

export function formatStatementForReview(
  statement: string,
  options: { sqlDialect?: QueryEditorSqlDialect; language: string },
): string | undefined {
  let formatted: string | undefined;
  const { sqlDialect, language } = options;
  if (sqlDialect && sqlDialect !== "sql") {
    if (lineBreaksMatter(statement, sqlDialect)) return undefined;
    try {
      formatted = format(statement, {
        language: sqlDialect as SqlLanguage,
        tabWidth: 2,
        keywordCase: "preserve",
        linesBetweenQueries: 1,
        indentStyle: "standard",
      });
    } catch {
      return undefined;
    }
    formatted = keepTokenSpacing(statement, formatted, (text) =>
      lexSql(text, sqlDialect),
    );
    if (
      formatted === undefined ||
      lineBreaksMatter(formatted, sqlDialect) ||
      !sameSqlReviewTokens(statement, formatted, sqlDialect)
    ) {
      return undefined;
    }
  } else if (language === "json") {
    const result = formatJsonPreservingTokens(statement);
    if (!("result" in result)) return undefined;
    formatted = keepTokenSpacing(statement, result.result, jsonTokenSpans);
  }
  return formatted === undefined || formatted === statement
    ? undefined
    : formatted;
}
