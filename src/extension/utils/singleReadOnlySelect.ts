import {
  type OracleReadBlock,
  type OracleReadQuery,
  oracleReadBlock,
  type SqlRange,
} from "./oracleReadBinding";
import { type SqlCapToken, scanSqlForCap } from "./sqlStatementScan";

type Dialect = "mssql" | "oracle";

export interface MssqlReadSource extends SqlRange {
  name: string[];
  visibleCtes?: string[];
}

const COMMON_BUILT_INS = `
  abs acos asin atan avg coalesce concat cos count dense_rank exp first_value floor
  greatest lag last_value lead least lower ltrim max min ntile nullif power rank
  replace round row_number rtrim sign sin sqrt sum tan translate trim upper`;

const BUILT_INS: Record<Dialect, ReadonlySet<string>> = {
  mssql: new Set(
    `${COMMON_BUILT_INS} ceiling char charindex concat_ws count_big dateadd datediff
     datediff_big datefromparts datename datepart db_id db_name eomonth format getdate
     getutcdate isnull left len log newid patindex replicate reverse right schema_name
     space stdev string_agg stuff substring sysdatetime sysdatetimeoffset sysutcdatetime
     user_name var`
      .trim()
      .split(/\s+/),
  ),
  oracle: new Set(
    `${COMMON_BUILT_INS} add_months ceil chr decode initcap instr length lengthb listagg
     ln log lpad mod months_between next_day nvl nvl2 regexp_count regexp_instr
     regexp_like regexp_replace regexp_substr rpad stddev substr sys_context sys_guid
     to_char to_date to_number to_timestamp trunc variance`
      .trim()
      .split(/\s+/),
  ),
};

const CAST_TYPES: Record<Dialect, ReadonlySet<string>> = {
  mssql: new Set(
    `bigint binary bit char date datetime datetime2 datetimeoffset dec decimal float
     int integer money nchar numeric nvarchar real smalldatetime smallint time timestamp
     tinyint uniqueidentifier varbinary varchar`.split(/\s+/),
  ),
  oracle: new Set(
    `binary_float binary_double char date dec decimal float int integer nchar number
     numeric nvarchar2 raw real smallint timestamp varchar varchar2`.split(
      /\s+/,
    ),
  ),
};

// Clause boundaries cannot be consumed as implicit aliases or expressions.
// Quoted identifiers are kept separate by the lexer.
const RESERVED = new Set(
  `all alter and any apply as asc backup begin between break browse bulk by call case
   checkpoint close commit connect continue create cross dbcc deallocate declare delete
   deny desc disable distinct drop dump else enable end escape except exec execute
   exists fetch first following for from full go goto grant group having if inner in
   insert intersect into is join kill lateral left like load lock merge minus move next
   nextval not null nulls offset on only open
   opendatasource openquery openrowset option or order outer over partition percent
   preceding print procedure purge raiserror range readtext receive reconfigure recursive
   release rename restore return returning revert revoke right rollback row rows save
   savepoint select send set shutdown some start table then throw ties top truncate
   unbounded union unique update updatetext use using values waitfor when where while
   window with within writetext`.split(/\s+/),
);

// Additional reserved T-SQL words, per Microsoft's reserved keyword list.
// In particular SETUSER must never be swallowed as a trailing implicit alias.
const MSSQL_RESERVED = new Set(
  `add authorization cascade check clustered coalesce collate column compute constraint
   contains containstable convert current current_date current_time current_timestamp current_user
   cursor database default disk distributed double errlvl exit external file fillfactor foreign
   freetext freetexttable function holdlock identity identity_insert identitycol index key label
   lineno national nocheck nonclustered nullif of off offsets openxml pivot plan precision primary
   proc public read references replication restrict rowcount rowguidcol rule schema securityaudit
   semantickeyphrasetable semanticsimilaritydetailstable semanticsimilaritytable session_user
   setuser statistics system_user tablesample textsize to tran transaction trigger try_convert
   tsequal unpivot user varying view`.split(/\s+/),
);

const ORACLE_BARE_VALUES = new Set([
  "current_date",
  "current_timestamp",
  "localtimestamp",
  "rownum",
  "sysdate",
  "systimestamp",
  "user",
]);
const MSSQL_BARE_VALUES = new Set([
  "current_timestamp",
  "current_user",
  "session_user",
  "system_user",
  "user",
]);

const INFIX = new Map<string, number>([
  ["or", 1],
  ["and", 2],
  ...["=", "<>", "!=", "<", ">", "<=", ">="].map((word) => [word, 3] as const),
  ...["+", "-", "||", "&", "|", "^"].map((word) => [word, 4] as const),
  ...["*", "/", "%"].map((word) => [word, 5] as const),
]);

const BARE_NAME: Record<Dialect, RegExp> = {
  mssql: /^[\p{L}\p{Nl}_#][\p{L}\p{Nl}\p{N}\p{M}_$#]*$/u,
  oracle: /^[\p{L}\p{Nl}_][\p{L}\p{Nl}\p{N}\p{M}_$#]*$/u,
};
const MSSQL_COLUMN_KEYWORDS = new Set(["close", "open", "start"]);
const NUMBER: Record<Dialect, RegExp> = {
  mssql: /(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?/iy,
  oracle: /(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?[df]?/iy,
};
const PAIRED_OPERATORS = new Set(["<>", "!=", "<=", ">=", "||"]);
const ASCII_TOKEN = /^[\x20-\x7e]+$/;

/** Scan once and keep the original text/offsets; only combine adjacent tokens. */
function selectTokens(sql: string, dialect: Dialect): SqlCapToken[] {
  const tokens = scanSqlForCap(sql, dialect);
  const result: SqlCapToken[] = [];
  const numericLiteral = NUMBER[dialect];
  for (let index = 0; index < tokens.length; index++) {
    const token = tokens[index];
    const next = tokens[index + 1];
    const adjacent = next?.start === token.end;
    numericLiteral.lastIndex = token.start;
    const number = token.kind === "symbol" && numericLiteral.exec(sql);
    if (number) {
      const end = numericLiteral.lastIndex;
      while (tokens[index].end < end) index++;
      if (tokens[index].end !== end) throw new Error();
      // Oracle's D/F suffix belongs to the literal, not to its output name.
      // Don't infer an alias from any unrecognized adjoining word either.
      const following = tokens[index + 1];
      if (
        dialect === "oracle" &&
        following?.start === end &&
        following.kind === "word"
      )
        throw new Error();
      result.push({ ...token, kind: "literal", text: number[0], end });
    } else if (adjacent && PAIRED_OPERATORS.has(token.text + next.text)) {
      result.push({ ...token, text: token.text + next.text, end: next.end });
      index++;
    } else if (
      adjacent &&
      token.kind === "word" &&
      token.text.toLowerCase() === "n" &&
      next.kind === "literal" &&
      next.text.startsWith("'")
    ) {
      result.push({ ...next, start: token.start });
      index++;
    } else {
      result.push(token);
    }
  }
  return result;
}

// This is a positive grammar for common SELECTs, not an interpreter for either
// dialect. In particular it never treats a prefix of a batch as a whole query.
class SelectParser {
  private index = 0;
  private oracleBlock?: OracleReadBlock;
  private mssqlCtes = new Set<string>();
  private readonly mssqlSources: MssqlReadSource[] = [];

  constructor(
    private readonly tokens: readonly SqlCapToken[],
    private readonly dialect: Dialect,
  ) {}

  parse(): SqlRange & {
    oracle?: OracleReadQuery;
    mssqlSources?: MssqlReadSource[];
  } {
    if (this.dialect === "mssql" && this.word(1) === "with") this.eat(";");
    const start = this.tokens[this.index]?.start;
    const oracle = this.query();
    const end = this.tokens[this.index - 1]?.end;
    this.eat(";");
    if (start === undefined || end === undefined || this.tokens[this.index]) {
      throw new Error();
    }
    return {
      start,
      end,
      ...(oracle ? { oracle } : {}),
      ...(this.mssqlSources.length ? { mssqlSources: this.mssqlSources } : {}),
    };
  }

  private word(offset = 0): string | undefined {
    const token = this.tokens[this.index + offset];
    // SQL keywords and trusted routine names must actually be ASCII in
    // the text sent to the database, not just after JS Unicode folding.
    return token &&
      (token.kind === "word" || token.kind === "symbol") &&
      ASCII_TOKEN.test(token.text)
      ? token.text.toLowerCase()
      : undefined;
  }

  private eat(...words: string[]): string | undefined {
    const word = this.word();
    if (word === undefined || !words.includes(word)) return undefined;
    this.index++;
    return word;
  }

  private need(...words: string[]): void {
    if (!this.eat(...words)) throw new Error();
  }

  private identifier(columnPosition = false): boolean {
    const token = this.tokens[this.index];
    const word = this.word() ?? "";
    return (
      token?.kind === "quoted" ||
      (token?.kind === "word" &&
        BARE_NAME[this.dialect].test(token.text) &&
        ((!RESERVED.has(word) &&
          (this.dialect !== "mssql" || !MSSQL_RESERVED.has(word))) ||
          (columnPosition &&
            this.dialect === "mssql" &&
            MSSQL_COLUMN_KEYWORDS.has(word))))
    );
  }

  private name(columnPosition = false): SqlCapToken {
    if (!this.identifier(columnPosition)) throw new Error();
    return this.tokens[this.index++];
  }

  private oracleName(token: SqlCapToken): string {
    if (token.kind === "quoted") {
      const name = token.text.slice(1, -1);
      if (name === "" || name.includes('"')) throw new Error();
      return name;
    }
    // Only fold ASCII here. Other letters that can change case need quoting;
    // their name resolution depends on the database character set.
    if (
      [...token.text].some(
        (c) => c > "\u007f" && c.toLowerCase() !== c.toUpperCase(),
      )
    )
      throw new Error();
    return token.text.toUpperCase();
  }

  private mssqlName(token: SqlCapToken): string {
    const text = token.text;
    if (token.kind !== "quoted") return text;
    return text.startsWith("[")
      ? text.slice(1, -1).replaceAll("]]", "]")
      : text.slice(1, -1).replaceAll('""', '"');
  }

  private list(part: () => void): void {
    do part();
    while (this.eat(","));
  }

  private alias(): SqlCapToken | undefined {
    if (this.eat("as") || this.identifier()) return this.name();
    return undefined;
  }

  private queryStart(): boolean {
    return this.word() === "select" || this.word() === "with";
  }

  private query(): OracleReadQuery | undefined {
    const parent = this.oracleBlock;
    const parentCtes = this.mssqlCtes;
    if (this.dialect === "mssql" && this.word() === "with")
      this.mssqlCtes = new Set(parentCtes);
    const oracle: OracleReadQuery | undefined =
      this.dialect === "oracle"
        ? { ctes: [], blocks: [], order: oracleReadBlock() }
        : undefined;
    if (this.eat("with")) {
      this.list(() => {
        const name = this.name();
        if (!oracle) this.mssqlCtes.add(this.mssqlName(name));
        const columns: string[] = [];
        let hasColumns = false;
        if (this.eat("(")) {
          hasColumns = true;
          this.list(() => {
            const column = this.name();
            if (oracle) columns.push(this.oracleName(column));
          });
          this.need(")");
        }
        this.need("as");
        this.need("(");
        const query = this.query();
        this.need(")");
        if (oracle && query)
          oracle.ctes.push({
            name: this.oracleName(name),
            ...(hasColumns ? { columns } : {}),
            query,
          });
      });
    }
    const select = () => {
      this.oracleBlock = oracle ? oracleReadBlock() : undefined;
      this.select();
      if (oracle && this.oracleBlock) oracle.blocks.push(this.oracleBlock);
    };
    select();
    while (this.eat("union", "intersect", "except", "minus")) {
      this.eat("all", "distinct");
      select();
    }
    this.oracleBlock = oracle?.order;
    this.orderBy(true);
    if (this.eat("offset")) {
      this.expression();
      this.need("row", "rows");
    }
    if (this.eat("fetch")) {
      this.need("first", "next");
      if (this.word() !== "row" && this.word() !== "rows") this.expression();
      this.need("row", "rows");
      if (!this.eat("only")) {
        this.need("with");
        this.need("ties");
      }
    }
    this.oracleBlock = parent;
    this.mssqlCtes = parentCtes;
    return oracle;
  }

  private nestedQuery(): void {
    const parent = this.oracleBlock;
    const query = this.query();
    if (query) parent?.subqueries.push(query);
  }

  private select(): void {
    this.need("select");
    this.eat("all", "distinct");
    if (this.dialect === "mssql" && this.eat("top")) {
      this.primary(false);
      this.eat("percent");
      if (this.eat("with")) this.need("ties");
    }
    this.list(() => {
      const startIndex = this.index;
      this.expression(1, true);
      const endIndex = this.index;
      const alias = this.alias();
      if (this.oracleBlock) {
        const start = this.tokens[startIndex].start;
        const end = this.tokens[endIndex - 1].end;
        const direct = this.oracleBlock.references.at(-1);
        this.oracleBlock.items.push({
          start,
          end,
          ...(alias ? { alias: this.oracleName(alias) } : {}),
          ...(direct?.start === start && direct.end === end ? { direct } : {}),
          ...(endIndex === startIndex + 1 &&
          this.tokens[startIndex].kind === "symbol" &&
          this.tokens[startIndex].text === "*"
            ? { star: true }
            : {}),
        });
      }
    });
    if (this.eat("from")) {
      this.list(() => {
        this.source();
        for (;;) {
          const kind = this.eat("left", "right", "full", "inner", "cross");
          if (kind || this.word() === "join") {
            if (kind === "left" || kind === "right" || kind === "full") {
              this.eat("outer");
            }
            this.need("join");
            this.source();
            if (kind !== "cross") {
              this.need("on");
              this.expression();
            }
          } else break;
        }
      });
    }
    if (this.eat("where")) this.expression();
    if (this.eat("group")) {
      this.need("by");
      this.list(() => this.expression());
    }
    if (this.eat("having")) this.expression();
  }

  private source(): void {
    const start = this.tokens[this.index]?.start;
    const name: string[] = [];
    let query: OracleReadQuery | undefined;
    const part = () => {
      const token = this.name();
      name.push(
        this.oracleBlock ? this.oracleName(token) : this.mssqlName(token),
      );
    };
    if (this.eat("(")) {
      query = this.query();
      this.need(")");
    } else {
      part();
      const maxParts = this.dialect === "mssql" ? 3 : 2;
      for (let parts = 1; this.eat("."); parts++) {
        if (parts >= maxParts) throw new Error();
        part();
      }
    }
    const endOfSource = this.tokens[this.index - 1].end;
    if (this.oracleBlock && this.word() === "as") throw new Error();
    const alias = this.alias();
    if (this.oracleBlock)
      this.oracleBlock.sources.push({
        ...(query ? { query } : { name }),
        ...(alias ? { alias: this.oracleName(alias) } : {}),
        aliasRange: {
          start: alias?.start ?? endOfSource,
          end: alias?.end ?? endOfSource,
        },
      });
    else if (
      name.length > 0 &&
      !(name.length === 1 && this.mssqlCtes.has(name[0]))
    ) {
      this.mssqlSources.push({
        name,
        start,
        end: endOfSource,
        ...(name.length === 1 && this.mssqlCtes.size > 0
          ? { visibleCtes: [...this.mssqlCtes] }
          : {}),
      });
    }
  }

  private orderBy(outputLabels = false): void {
    if (!this.eat("order")) return;
    this.need("by");
    this.list(() => {
      const start = this.tokens[this.index]?.start;
      this.expression();
      const ref = this.oracleBlock?.references.at(-1);
      if (
        outputLabels &&
        ref &&
        ref.start === start &&
        ref.end === this.tokens[this.index - 1]?.end
      )
        ref.orderLabel = true;
      this.eat("asc", "desc");
      if (this.eat("nulls")) this.need("first", "last");
    });
  }

  private expression(min = 1, star = false): void {
    while (this.eat("not", "+", "-", "~")) {
      star = false;
    }
    this.primary(star);
    for (;;) {
      if (min <= 3 && this.eat("is")) {
        this.eat("not");
        this.need("null", "true", "false", "unknown");
        continue;
      }
      if (
        min <= 3 &&
        (this.word(1) === "between" ||
          this.word(1) === "in" ||
          this.word(1) === "like")
      ) {
        this.eat("not");
      }
      if (min <= 3 && this.eat("between")) {
        this.expression(4);
        this.need("and");
        this.expression(4);
      } else if (min <= 3 && this.eat("in")) {
        this.need("(");
        if (this.queryStart()) this.nestedQuery();
        else this.list(() => this.expression());
        this.need(")");
      } else if (min <= 3 && this.eat("like")) {
        this.expression(4);
        if (this.eat("escape")) this.expression(4);
      } else {
        const precedence = INFIX.get(this.word() ?? "");
        if (precedence === undefined || precedence < min) return;
        this.index++;
        this.expression(precedence + 1);
      }
    }
  }

  private primary(star: boolean): void {
    if (this.eat("(")) {
      if (this.queryStart()) this.nestedQuery();
      else this.expression();
      this.need(")");
    } else if (this.eat("exists")) {
      this.need("(");
      this.nestedQuery();
      this.need(")");
    } else if (this.eat("case")) {
      if (this.word() !== "when") this.expression();
      do {
        this.need("when");
        this.expression();
        this.need("then");
        this.expression();
      } while (this.word() === "when");
      if (this.eat("else")) this.expression();
      this.need("end");
    } else if (
      this.tokens[this.index]?.kind === "literal" ||
      this.word() === "null" ||
      (star && this.word() === "*")
    ) {
      this.index++;
    } else if (
      this.dialect === "oracle" &&
      (this.word() === "date" || this.word() === "timestamp") &&
      this.tokens[this.index + 1]?.kind === "literal"
    ) {
      this.index += 2;
    } else {
      const word = this.word();
      if (
        word &&
        this.word(1) === "(" &&
        (BUILT_INS[this.dialect].has(word) ||
          word === "cast" ||
          (this.dialect === "mssql"
            ? ["try_cast", "convert", "try_convert"].includes(word)
            : word === "extract"))
      ) {
        this.index += 2;
        this.call(word);
      } else if (
        this.word(1) !== "." &&
        this.word(1) !== "(" &&
        (this.dialect === "oracle"
          ? ORACLE_BARE_VALUES
          : MSSQL_BARE_VALUES
        ).has(word ?? "")
      ) {
        this.index++;
      } else {
        const first = this.name(true);
        let last = first;
        const names = this.oracleBlock ? [this.oracleName(first)] : [];
        let wildcard = false;
        while (this.eat(".")) {
          if (star && this.eat("*")) {
            wildcard = true;
            break;
          }
          // NEXTVAL is not an ordinary Oracle field lookup. Treat quoted
          // spellings conservatively too.
          if (
            this.dialect === "oracle" &&
            /^"?nextval"?$/i.test(this.tokens[this.index]?.text ?? "")
          ) {
            throw new Error();
          }
          const part = this.name(true);
          last = part;
          if (this.oracleBlock) names.push(this.oracleName(part));
        }
        this.oracleBlock?.references.push({
          names,
          start: first.start,
          end: this.tokens[this.index - 1].end,
          ...(wildcard ? { star: true } : {}),
          ...(last.kind === "quoted" ? { quoted: true } : {}),
        });
      }
    }
  }

  private castType(): void {
    if (!CAST_TYPES[this.dialect].has(this.word() ?? "")) throw new Error();
    this.index++;
    if (!this.eat("(")) return;
    this.list(() => {
      if (this.eat("max")) return;
      const size = this.tokens[this.index++];
      if (size?.kind !== "literal" || !/^\d+$/.test(size.text))
        throw new Error();
    });
    this.need(")");
  }

  private call(word: string): void {
    if (word === "cast" || word === "try_cast") {
      this.expression();
      this.need("as");
      this.castType();
      this.need(")");
    } else if (word === "convert" || word === "try_convert") {
      if (this.dialect !== "mssql") throw new Error();
      this.castType();
      this.need(",");
      this.expression();
      if (this.eat(",")) this.expression();
      this.need(")");
    } else if (word === "extract") {
      this.name();
      this.need("from");
      this.expression();
      this.need(")");
    } else if (!this.eat(")")) {
      this.eat("distinct", "all");
      if (!((word === "count" || word === "count_big") && this.eat("*"))) {
        this.list(() => this.expression());
      }
      this.need(")");
    }
    if (this.eat("within")) {
      this.need("group");
      this.need("(");
      this.orderBy();
      this.need(")");
    }
    if (this.eat("over")) {
      this.need("(");
      if (this.eat("partition")) {
        this.need("by");
        this.list(() => this.expression());
      }
      this.orderBy();
      this.need(")");
    }
  }
}

export function singleReadOnlySelect(
  sql: string,
  dialect: Dialect,
):
  | {
      sql: string;
      oracle?: { range: SqlRange; query: OracleReadQuery };
      mssqlSources?: MssqlReadSource[];
    }
  | { reason: string } {
  const reason = `[RapiDB] Read-only ${dialect === "mssql" ? "SQL Server" : "Oracle"} connections allow only one supported SELECT (including CTEs, joins and common built-in functions).`;
  // Refuse unusual control characters and ambiguous line-comment boundaries.
  if (Array.from(sql).some((char) => char < " " && !"\t\n\r".includes(char)))
    return { reason };
  if (/\r(?!\n)/.test(sql)) return { reason };
  try {
    const { start, end, oracle, mssqlSources } = new SelectParser(
      selectTokens(sql, dialect),
      dialect,
    ).parse();
    // Do not pass client batch separators or a trailing SQL*Plus semicolon to
    // the driver, and do not split/reinterpret the validated statement later.
    return {
      sql: sql.slice(start, end),
      ...(oracle ? { oracle: { range: { start, end }, query: oracle } } : {}),
      ...(mssqlSources
        ? {
            mssqlSources: mssqlSources.map((source) => ({
              ...source,
              start: source.start - start,
              end: source.end - start,
            })),
          }
        : {}),
    };
  } catch {
    return { reason };
  }
}
