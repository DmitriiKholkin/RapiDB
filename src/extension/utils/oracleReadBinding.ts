import { randomBytes } from "node:crypto";

export interface SqlRange {
  start: number;
  end: number;
}

export interface OracleReadReference extends SqlRange {
  names: string[];
  quoted?: true;
  star?: true;
  // Oracle permits an unqualified output alias as a whole ORDER BY item.
  orderLabel?: true;
}

export interface OracleReadItem extends SqlRange {
  alias?: string;
  direct?: OracleReadReference;
  star?: true;
}

export interface OracleReadSource {
  name?: string[];
  query?: OracleReadQuery;
  alias?: string;
  aliasRange: SqlRange;
}

export interface OracleReadBlock {
  items: OracleReadItem[];
  sources: OracleReadSource[];
  references: OracleReadReference[];
  subqueries: OracleReadQuery[];
}

export interface OracleReadQuery {
  ctes: {
    name: string;
    columns?: string[];
    query: OracleReadQuery;
  }[];
  blocks: OracleReadBlock[];
  order: OracleReadBlock;
}

export function oracleReadBlock(): OracleReadBlock {
  return { items: [], sources: [], references: [], subqueries: [] };
}

/** These SELECTs may need live metadata to distinguish a column from a call. */
export function oracleReadHasReferences(query: OracleReadQuery): boolean {
  return (
    query.ctes.some((cte) => oracleReadHasReferences(cte.query)) ||
    [...query.blocks, query.order].some(
      (block) =>
        block.references.some((ref) => !ref.star) ||
        block.subqueries.some(oracleReadHasReferences) ||
        block.sources.some(
          (source) => source.query && oracleReadHasReferences(source.query),
        ),
    )
  );
}

export const ORACLE_COLUMN_BINDING_REFUSAL =
  "[RapiDB] Oracle read-only SQL requires expressions to reference unambiguous columns. Check column names and table aliases; use explicit aliases for computed columns in subqueries. Nothing ran.";

export class OracleReadBindingError extends Error {
  constructor(message = ORACLE_COLUMN_BINDING_REFUSAL) {
    super(message);
  }
}

export interface OracleReadColumn {
  name: string;
  safeScalar: boolean;
}

type Columns = ReadonlyArray<string | undefined>;
type ReadColumns = (
  table: readonly string[],
) => Promise<readonly OracleReadColumn[]>;
type CheckColumn = (
  table: readonly string[],
  column: string,
  correlation: string,
) => Promise<OracleReadColumn | undefined>;
type Shape = {
  wildcard(): Promise<Columns>;
  count(column: string, quoted?: true): Promise<number>;
};
type Source = {
  name: readonly string[];
  shape: Shape;
  /** Use a fresh correlation name, not an identifier supplied by the caller. */
  qualify(): string;
};
type Scope = {
  sources: Source[];
  outer?: Scope;
};
type Ctes = Map<string, Shape | null>;

export function quoteOracleReadName(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

function failBinding(): never {
  throw new OracleReadBindingError();
}

function assertSafeScalar(column: OracleReadColumn): void {
  if (!column.safeScalar) {
    throw new OracleReadBindingError(
      "[RapiDB] Oracle read-only queries do not allow selecting or using columns with object or unverified types. Select verified scalar columns explicitly instead of using *. Nothing ran.",
    );
  }
}

function sameName(left: readonly string[], right: readonly string[]): boolean {
  return (
    left.length === right.length && left.every((part, i) => part === right[i])
  );
}

function once<T>(fn: () => Promise<T>): () => Promise<T> {
  let result: Promise<T> | undefined;
  return () => (result ??= fn());
}

function countColumn(columns: Columns, name: string, quoted?: true): number {
  // A computed projection without AS may have a database-generated label.
  // Only a delimited identifier can refer to such an expression's spelling.
  // If one could match, do not silently bind to another column or scope.
  if (quoted && columns.includes(undefined)) failBinding();
  return columns.filter((column) => column === name).length;
}

function projectedShape(wildcard: () => Promise<Columns>): Shape {
  return {
    wildcard,
    count: async (name, quoted) => countColumn(await wildcard(), name, quoted),
  };
}

/**
 * Resolve against the sources of each SELECT, not against a global list of
 * names or by asking Oracle to parse the user's expressions. Oracle can
 * interpret a bare name, or even a dotted name, as a call without parentheses.
 */
export async function bindOracleRead(
  sql: string,
  range: SqlRange,
  root: OracleReadQuery,
  readColumns: ReadColumns,
  checkColumn: CheckColumn,
): Promise<{ sql: string; displayNames?: (string | undefined)[] }> {
  const patches: (SqlRange & { text: string })[] = [];
  const catalog = new Map<string, Shape>();
  // Aliases can't be mistaken for an existing package/schema chosen by the
  // caller. If a column disappears between describe and parse, it cannot
  // fall back to the original (bare or qualified) function name.
  const nonce = randomBytes(12).toString("hex");
  let nextAlias = 0;
  const freshAlias = () => `R${nonce}${(nextAlias++).toString(36)}`;
  const add = (where: SqlRange, text: string) =>
    patches.push({ ...where, text });

  function catalogShape(name: string[]): Shape {
    const key = JSON.stringify(name);
    let shape = catalog.get(key);
    if (!shape) {
      const described = once(() => readColumns(name));
      const checks = new Map<string, Promise<OracleReadColumn | undefined>>();
      shape = {
        wildcard: once(async () =>
          (await described()).map((entry) => {
            assertSafeScalar(entry);
            return entry.name;
          }),
        ),
        async count(column) {
          const matches = (await described()).filter(
            (entry) => entry.name === column,
          );
          if (matches.length) {
            matches.forEach(assertSafeScalar);
            return matches.length;
          }
          // SELECT * omits invisible columns. Confirm absence with an
          // explicit, locally qualified column describe before falling back
          // to another source or to an enclosing scope.
          let check = checks.get(column);
          if (!check) {
            check = checkColumn(name, column, freshAlias());
            checks.set(column, check);
          }
          const entry = await check;
          if (!entry) return 0;
          assertSafeScalar(entry);
          return 1;
        },
      };
      catalog.set(key, shape);
    }
    return shape;
  }

  async function findSource(
    ref: OracleReadReference,
    scope?: Scope,
  ): Promise<Source> {
    const selectors = ref.star ? ref.names : ref.names.slice(0, -1);
    const column = ref.names.at(-1) ?? "";
    for (let visible = scope; visible; visible = visible.outer) {
      if (selectors.length) {
        const matches = visible.sources.filter(
          (source) =>
            sameName(source.name, selectors) ||
            (selectors.length === 1 && source.name.at(-1) === selectors[0]),
        );
        if (matches.length === 0) continue;
        const [source] = matches;
        if (matches.length !== 1) failBinding();
        if (ref.star) return source;
        const count = await source.shape.count(column, ref.quoted);
        if (count !== 1) failBinding();
        return source;
      }
      let selected: Source | undefined;
      for (const source of visible.sources) {
        const count = await source.shape.count(column, ref.quoted);
        if (count > 1 || (count === 1 && selected)) failBinding();
        if (count === 1) selected = source;
      }
      if (selected) return selected;
    }
    return failBinding();
  }

  async function bindReference(
    ref: OracleReadReference,
    scope?: Scope,
  ): Promise<Source> {
    const source = await findSource(ref, scope);
    const field = ref.star ? "*" : quoteOracleReadName(ref.names.at(-1) ?? "");
    add(ref, `${source.qualify()}.${field}`);
    return source;
  }

  async function bindBlock(block: OracleReadBlock, ctes: Ctes, outer?: Scope) {
    const scope: Scope = { sources: [], outer };
    for (const source of block.sources) {
      let shape: Shape;
      if (source.query) {
        // FROM subqueries are not lateral in the supported grammar.
        shape = (await bindQuery(source.query, ctes, outer)).shape;
      } else if (source.name) {
        const cte =
          source.name.length === 1 ? ctes.get(source.name[0]) : undefined;
        if (cte === null) failBinding(); // recursive or forward CTE reference
        shape = cte ?? catalogShape(source.name);
      } else {
        return failBinding();
      }
      let alias: string | undefined;
      scope.sources.push({
        name: source.alias !== undefined ? [source.alias] : (source.name ?? []),
        shape,
        qualify() {
          if (alias === undefined) {
            alias = quoteOracleReadName(freshAlias());
            add(source.aliasRange, ` ${alias}`);
          }
          return alias;
        },
      });
    }

    const rewritten = new Map<OracleReadReference, Source>();
    for (const ref of block.references) {
      rewritten.set(ref, await bindReference(ref, scope));
    }
    for (const subquery of block.subqueries)
      await bindQuery(subquery, ctes, scope);

    // Validate every wildcard even when nobody asks for its output labels.
    // DISTINCT, set operations and positional ORDER BY can consume these
    // values without any named reference reaching findSource().
    for (const item of block.items) {
      if (item.star) {
        for (const source of scope.sources) await source.shape.wildcard();
      } else if (item.direct?.star) {
        const source = rewritten.get(item.direct);
        if (!source) failBinding();
        await source.shape.wildcard();
      }
    }

    return {
      scope,
      async displayNames(): Promise<(string | undefined)[] | undefined> {
        // Restore the user's projection text only for affected computed
        // columns, by position. Never add a label to the SQL itself.
        const labels = block.items.map((item) =>
          item.alias === undefined &&
          !item.direct &&
          !item.star &&
          patches.some((p) => p.start >= item.start && p.end <= item.end)
            ? Array.from(sql.slice(item.start, item.end).trim())
                .slice(0, 128)
                .join("")
            : undefined,
        );
        if (!labels.some((name) => name !== undefined)) return undefined;
        const result: (string | undefined)[] = [];
        for (const [index, item] of block.items.entries()) {
          if (item.star) {
            for (const source of scope.sources)
              for (const _ of await source.shape.wildcard())
                result.push(undefined);
          } else if (item.direct?.star) {
            const resolved = rewritten.get(item.direct);
            if (!resolved) failBinding();
            for (const _ of await resolved.shape.wildcard())
              result.push(undefined);
          } else {
            result.push(labels[index]);
          }
        }
        return result;
      },
      // Only labels guaranteed by the projection text may stay unqualified
      // in ORDER BY. A column supplied by * could disappear after describe.
      namedOutputs: new Set(
        block.items.flatMap((item) => {
          const name =
            item.alias ??
            (item.direct?.star ? undefined : item.direct?.names.at(-1));
          return name === undefined ? [] : [name];
        }),
      ),
      shape: projectedShape(
        once(async () => {
          const names: (string | undefined)[] = [];
          for (const item of block.items) {
            if (item.star) {
              for (const source of scope.sources)
                names.push(...(await source.shape.wildcard()));
            } else if (item.direct?.star) {
              const resolved = rewritten.get(item.direct);
              if (!resolved) failBinding();
              names.push(...(await resolved.shape.wildcard()));
            } else {
              // Unknown labels are never invented in the SQL itself: doing so
              // could shadow an input column in ORDER BY or an enclosing SELECT.
              names.push(item.alias ?? item.direct?.names.at(-1));
            }
          }
          return names;
        }),
      ),
    };
  }

  async function bindQuery(
    query: OracleReadQuery,
    inherited: Ctes,
    outer?: Scope,
  ): Promise<{
    shape: Shape;
    displayNames(): Promise<(string | undefined)[] | undefined>;
  }> {
    const ctes = new Map(inherited);
    const local = new Set<string>();
    for (const cte of query.ctes) {
      if (local.has(cte.name)) failBinding();
      local.add(cte.name);
      ctes.set(cte.name, null);
    }
    for (const cte of query.ctes) {
      const { shape } = await bindQuery(cte.query, ctes, undefined);
      const declared = cte.columns;
      ctes.set(
        cte.name,
        declared
          ? projectedShape(
              once(async () => {
                if (declared.length !== (await shape.wildcard()).length)
                  failBinding();
                return declared;
              }),
            )
          : shape,
      );
    }
    const [first, ...others] = query.blocks;
    if (!first) failBinding();
    const result = await bindBlock(first, ctes, outer);
    for (const block of others) await bindBlock(block, ctes, outer);
    for (const ref of query.order.references) {
      if (
        ref.orderLabel &&
        ref.names.length === 1 &&
        result.namedOutputs.has(ref.names[0])
      ) {
        const count = await result.shape.count(ref.names[0], ref.quoted);
        if (count > 1) failBinding();
        if (count === 1) continue;
      }
      if (others.length) failBinding();
      await bindReference(ref, result.scope);
    }
    for (const subquery of query.order.subqueries) {
      if (others.length) failBinding();
      await bindQuery(subquery, ctes, result.scope);
    }
    return result;
  }

  const plan = await bindQuery(root, new Map());
  const displayNames = await plan.displayNames();
  let offset = range.start;
  let rewritten = "";
  for (const patch of patches.sort((a, b) => a.start - b.start)) {
    if (offset > patch.start || patch.end > range.end) failBinding();
    rewritten += sql.slice(offset, patch.start) + patch.text;
    offset = patch.end;
  }
  return {
    sql: rewritten + sql.slice(offset, range.end),
    ...(displayNames ? { displayNames } : {}),
  };
}
