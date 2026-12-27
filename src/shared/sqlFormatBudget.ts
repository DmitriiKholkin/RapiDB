import type { DialectOptions, FormatOptions } from "sql-formatter";
import type { QueryEditorSqlDialect } from "./webviewContracts/query";

/** The parts of sql-formatter used here. The caller loads the library. */
type SqlFormatter = Pick<
  typeof import("sql-formatter"),
  "formatDialect" | QueryEditorSqlDialect
>;
type TokenPostProcess = NonNullable<
  DialectOptions["tokenizerOptions"]["postProcess"]
>;
type Token = Parameters<TokenPostProcess>[0][number];

// sql-formatter 15.8 copies a list for each element it adds and keeps every
// copy until the end, so its memory grows with the square of the longest list
// (rows of VALUES, elements of IN, statements of a script). In Node a list of
// 8000 elements takes about 350 MB and 0.3 s, one of 20,000 about 1.8 GB. This
// is the sum of the squares, plus a share for each token.
const MAX_FORMAT_COST = 64_000_000;
const TOKEN_COST = 500;
// Indentation and the text of a syntax error grow with the depth.
const MAX_FORMAT_DEPTH = 200;

const CLAUSE_STARTS: ReadonlySet<string> = new Set([
  "RESERVED_CLAUSE",
  "RESERVED_SELECT",
  "RESERVED_SET_OPERATION",
  "LIMIT",
]);

interface NestingLevel {
  opener: string;
  clauses: number;
  /** Elements of the clause being read. */
  elements: number;
}

function isSafeToFormat(tokens: readonly Token[]): boolean {
  let cost = tokens.length * TOKEN_COST;
  let statements = 1;
  let level: NestingLevel = { opener: "", clauses: 0, elements: 0 };
  let outer: NestingLevel[] = [];
  const startClause = () => {
    cost += level.elements ** 2;
    level.clauses++;
    level.elements = 0;
  };
  const closeLevel = () => {
    cost += level.elements ** 2 + level.clauses ** 2;
    const parent = outer.pop();
    if (parent) level = parent;
  };
  for (const token of tokens) {
    const type: string = token.type;
    if (type === "DELIMITER") {
      while (outer.length > 0) closeLevel();
      closeLevel();
      level = { opener: "", clauses: 0, elements: 0 };
      outer = [];
      statements++;
    } else if (type === "OPEN_PAREN" || type === "CASE") {
      level.elements++;
      outer.push(level);
      if (outer.length > MAX_FORMAT_DEPTH) return false;
      level = { opener: type, clauses: 0, elements: 0 };
    } else if (type === "CLOSE_PAREN") {
      // A column named "case" opens a level that nothing closes.
      while (level.opener === "CASE") closeLevel();
      if (outer.length > 0) closeLevel();
    } else if (type === "END" && level.opener === "CASE") {
      closeLevel();
    } else {
      if (
        CLAUSE_STARTS.has(type) ||
        (type === "WHEN" && level.opener === "CASE")
      )
        startClause();
      level.elements++;
    }
  }
  while (outer.length > 0) closeLevel();
  closeLevel();
  return cost + statements ** 2 <= MAX_FORMAT_COST;
}

const boundedDialects = new WeakMap<DialectOptions, DialectOptions>();

/** The dialect with a check between reading the tokens and the costly part. */
function boundedDialect(dialect: DialectOptions): DialectOptions {
  let bounded = boundedDialects.get(dialect);
  if (!bounded) {
    const { postProcess } = dialect.tokenizerOptions;
    bounded = {
      ...dialect,
      tokenizerOptions: {
        ...dialect.tokenizerOptions,
        postProcess: (tokens) => {
          if (!isSafeToFormat(tokens)) {
            throw new Error(
              "The SQL is too large or too deeply nested to format safely, so it was left as it is.",
            );
          }
          return postProcess ? postProcess(tokens) : tokens;
        },
      },
    };
    boundedDialects.set(dialect, bounded);
  }
  return bounded;
}

/**
 * Formats like sql-formatter, but throws before a text can use up the memory
 * of the process, which every RapiDB tab (or the extension host) shares.
 */
export function formatSqlWithinBudget(
  formatter: SqlFormatter,
  sql: string,
  {
    language,
    ...options
  }: Partial<FormatOptions> & { language: QueryEditorSqlDialect },
): string {
  return formatter.formatDialect(sql, {
    ...options,
    dialect: boundedDialect(formatter[language]),
  });
}
