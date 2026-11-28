// Statement boundaries follow SQLite's sqlite3_complete() state machine:
// a CREATE [TEMP] TRIGGER statement only ends at a `;` that directly follows
// `; END` (whitespace and comments aside), so `;` inside the trigger body,
// CASE ... END and columns named END/BEGIN do not split it.
type SQLiteScanState =
  | "start"
  | "normal"
  | "explain"
  | "create"
  | "trigger"
  | "semi"
  | "end";
type SQLiteScanToken =
  | "semi"
  | "other"
  | "explain"
  | "create"
  | "temp"
  | "trigger"
  | "end";
// Mirrors trans[][] in SQLite's complete.c (whitespace/comments: no change).
function nextSQLiteScanState(
  state: SQLiteScanState,
  token: SQLiteScanToken,
): SQLiteScanState {
  if (token === "semi") {
    return state === "trigger" || state === "semi" ? "semi" : "start";
  }
  switch (state) {
    case "start":
      return token === "explain" || token === "create" ? token : "normal";
    case "explain":
      if (token === "other") return "explain";
      return token === "create" ? "create" : "normal";
    case "create":
      if (token === "temp") return "create";
      return token === "trigger" ? "trigger" : "normal";
    case "normal":
      return "normal";
    case "semi":
      return token === "end" ? "end" : "trigger";
    case "trigger":
    case "end":
      return "trigger";
  }
}
const SQLITE_WORD_CHAR_RE = /[A-Za-z0-9_$\u0080-\uffff]/;
// tokenize.c's CC_SPACE, not JavaScript whitespace (e.g. NBSP is an ID char).
const SQLITE_SPACE_RE = /[\t\n\f\r ]/;
// Trim leading BOM trivia for keyword checks, but never a BOM ending an ID.
const SQLITE_TRIM_TRIVIA_RE = /^[\t\n\f\r \uFEFF]+|[\t\n\f\r ]+$/g;
function sqliteScanKeywordToken(word: string): SQLiteScanToken {
  switch (word.toUpperCase()) {
    case "EXPLAIN":
      return "explain";
    case "CREATE":
      return "create";
    case "TEMP":
    case "TEMPORARY":
      return "temp";
    case "TRIGGER":
      return "trigger";
    case "END":
      return "end";
    default:
      return "other";
  }
}
export function splitSQLiteScript(sql: string): string[] {
  const stmts: string[] = [];
  let buf = "";
  let i = 0;
  const n = sql.length;
  let state: SQLiteScanState = "start";
  const advance = (token: SQLiteScanToken) => {
    state = nextSQLiteScanState(state, token);
  };
  const keepsComments = () =>
    state === "trigger" || state === "semi" || state === "end";
  while (i < n) {
    if (sql[i] === "-" && sql[i + 1] === "-") {
      const commentStart = i;
      while (i < n && sql[i] !== "\n") i++;
      buf += keepsComments() ? sql.slice(commentStart, i) : " ";
      continue;
    }
    if (sql[i] === "/" && sql[i + 1] === "*") {
      const commentStart = i;
      i += 2;
      while (i < n) {
        if (sql[i] === "*" && sql[i + 1] === "/") {
          i += 2;
          break;
        }
        i++;
      }
      buf += keepsComments() ? sql.slice(commentStart, i) : " ";
      continue;
    }
    if (sql[i] === "'" || sql[i] === '"' || sql[i] === "`" || sql[i] === "[") {
      const q = sql[i];
      const closing = q === "[" ? "]" : q;
      buf += sql[i++];
      while (i < n) {
        const c = sql[i];
        buf += c;
        i++;
        if (c === closing) {
          if (closing !== "]" && sql[i] === closing) {
            buf += sql[i++];
          } else {
            break;
          }
        }
      }
      advance("other");
      continue;
    }
    if (sql[i] === ";") {
      i++;
      advance("semi");
      if (state !== "start") {
        buf += ";";
        continue;
      }
      const stmt = buf.replace(SQLITE_TRIM_TRIVIA_RE, "");
      if (stmt) stmts.push(stmt);
      buf = "";
      continue;
    }
    // tokenize.c's CC_BOM is TK_SPACE only at the start of a token.
    // Keep FEFF in the word loop below: IdChar consumes it inside identifiers.
    if (sql[i] === "\uFEFF") {
      buf += sql[i++];
      continue;
    }
    if (SQLITE_WORD_CHAR_RE.test(sql[i])) {
      const wordStart = i;
      while (i < n && SQLITE_WORD_CHAR_RE.test(sql[i])) i++;
      const word = sql.slice(wordStart, i);
      buf += word;
      advance(sqliteScanKeywordToken(word));
      continue;
    }
    const current = sql[i++];
    buf += current;
    if (!SQLITE_SPACE_RE.test(current)) advance("other");
  }
  const tail = buf.replace(SQLITE_TRIM_TRIVIA_RE, "");
  if (tail) stmts.push(tail);
  return stmts;
}
