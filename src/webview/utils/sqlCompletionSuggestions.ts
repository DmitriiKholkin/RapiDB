import type { SchemaObject } from "../store";

export type SqlCompletionSuggestionKind =
  | "class"
  | "field"
  | "function"
  | "keyword"
  | "module"
  | "value";

export interface SqlCompletionSuggestion {
  label: string;
  detail?: string;
  kind: SqlCompletionSuggestionKind;
  insertText: string;
  sortText: string;
}

const SQL_KEYWORDS = [
  "SELECT",
  "FROM",
  "WHERE",
  "JOIN",
  "LEFT",
  "RIGHT",
  "INNER",
  "OUTER",
  "FULL",
  "CROSS",
  "ON",
  "AS",
  "AND",
  "OR",
  "NOT",
  "IN",
  "IS",
  "NULL",
  "LIKE",
  "BETWEEN",
  "EXISTS",
  "INSERT",
  "INTO",
  "VALUES",
  "UPDATE",
  "SET",
  "DELETE",
  "TRUNCATE",
  "CREATE",
  "ALTER",
  "DROP",
  "TABLE",
  "VIEW",
  "INDEX",
  "DATABASE",
  "SCHEMA",
  "GROUP BY",
  "ORDER BY",
  "HAVING",
  "LIMIT",
  "OFFSET",
  "DISTINCT",
  "ALL",
  "UNION",
  "WITH",
  "CASE",
  "WHEN",
  "THEN",
  "ELSE",
  "END",
  "CAST",
  "COALESCE",
  "NULLIF",
  "COUNT",
  "SUM",
  "AVG",
  "MIN",
  "MAX",
  "NOW",
  "CURRENT_TIMESTAMP",
  "CURRENT_DATE",
  "PRIMARY KEY",
  "FOREIGN KEY",
  "REFERENCES",
  "UNIQUE",
  "NOT NULL",
  "DEFAULT",
  "BEGIN",
  "COMMIT",
  "ROLLBACK",
  "TRANSACTION",
  "EXPLAIN",
  "ANALYZE",
  "ASC",
  "DESC",
  "TRUE",
  "FALSE",
  "RETURNING",
  "ILIKE",
  "SIMILAR TO",
  "CALL",
] as const;

function normalizeName(value: string): string {
  return value.toLowerCase();
}

function isRoutine(entry: SchemaObject): boolean {
  return entry.type === "function" || entry.type === "procedure";
}

const CLASS_OBJECT_TYPES = new Set<SchemaObject["type"]>([
  "table",
  "view",
  "materializedView",
  "sequence",
  "type",
]);

function sortIndex(index: number, prefix?: string): string {
  const normalizedIndex = String(index).padStart(5, "0");
  return prefix ? `${prefix}_${normalizedIndex}` : normalizedIndex;
}

function objectKindFor(
  type: SchemaObject["type"],
): SqlCompletionSuggestionKind {
  if (CLASS_OBJECT_TYPES.has(type)) {
    return "class";
  }

  return type === "procedure" || type === "function" ? "function" : "value";
}

function countedDetail(label: string, columnCount: number): string {
  return columnCount > 0 ? `${label} (${columnCount} cols)` : label;
}

function objectDetailLabel(
  type: SchemaObject["type"],
  columnCount: number,
): string {
  if (type === "function" || type === "procedure") {
    return type;
  }

  if (type === "view") {
    return countedDetail("view", columnCount);
  }

  if (type === "materializedView") {
    return countedDetail("materialized view", columnCount);
  }

  if (type === "table") {
    return countedDetail("table", columnCount);
  }

  if (columnCount > 0) {
    return countedDetail("table", columnCount);
  }

  return type ?? "table";
}

function uniqueValues(values: readonly string[]): string[] {
  return [...new Set(values)];
}

function databaseSchemaMap(
  schema: readonly SchemaObject[],
): Map<string, string[]> {
  const byDatabase = new Map<string, Set<string>>();
  for (const entry of schema) {
    const existing = byDatabase.get(entry.database) ?? new Set<string>();
    existing.add(entry.schema);
    byDatabase.set(entry.database, existing);
  }
  return new Map(
    Array.from(byDatabase, ([name, schemas]) => [name, [...schemas]]),
  );
}

function isCollapsedSchemaDatabase(
  database: string,
  byDatabase: ReadonlyMap<string, string[]>,
): boolean {
  const schemaNames = byDatabase.get(database) ?? [];
  return (
    schemaNames.length === 1 &&
    normalizeName(schemaNames[0]) === normalizeName(database)
  );
}

function locationLabel(
  entry: SchemaObject,
  byDatabase: ReadonlyMap<string, string[]>,
): string {
  if (isCollapsedSchemaDatabase(entry.database, byDatabase)) {
    return entry.database;
  }
  return `${entry.database}.${entry.schema}`;
}

function schemaQualifiedObjectLabel(
  entry: SchemaObject,
  byDatabase: ReadonlyMap<string, string[]>,
): string {
  if (isCollapsedSchemaDatabase(entry.database, byDatabase)) {
    return `${entry.database}.${entry.object}`;
  }
  return `${entry.schema}.${entry.object}`;
}

function fullyQualifiedObjectLabel(
  entry: SchemaObject,
  byDatabase: ReadonlyMap<string, string[]>,
): string {
  if (isCollapsedSchemaDatabase(entry.database, byDatabase)) {
    return `${entry.database}.${entry.object}`;
  }
  return `${entry.database}.${entry.schema}.${entry.object}`;
}

function preferredEntry(
  entries: readonly SchemaObject[],
  primaryDatabase: string,
): SchemaObject | undefined {
  const normalizedPrimary = normalizeName(primaryDatabase);
  const withColumns = entries.filter((entry) => entry.columns.length > 0);
  return (
    withColumns.find(
      (entry) => normalizeName(entry.database) === normalizedPrimary,
    ) ??
    withColumns[0] ??
    entries.find(
      (entry) => normalizeName(entry.database) === normalizedPrimary,
    ) ??
    entries[0]
  );
}

function buildColumnSuggestions(
  entry: SchemaObject,
  objectPath: string,
): SqlCompletionSuggestion[] {
  return entry.columns.map((column, index) => ({
    label: column.name,
    detail: `${objectPath}.${column.name}  ${column.type}`,
    kind: "field",
    insertText: column.name,
    sortText: sortIndex(index),
  }));
}

function buildObjectSuggestions(
  entries: readonly SchemaObject[],
  byDatabase: ReadonlyMap<string, string[]>,
  primaryDatabase: string,
): SqlCompletionSuggestion[] {
  const normalizedPrimary = normalizeName(primaryDatabase);
  return entries.map((entry, index) => ({
    label: entry.object,
    detail: `${objectDetailLabel(entry.type, entry.columns.length)} in ${locationLabel(entry, byDatabase)}`,
    kind: objectKindFor(entry.type),
    insertText: entry.object,
    sortText: sortIndex(
      index,
      normalizeName(entry.database) === normalizedPrimary ? "0" : "1",
    ),
  }));
}

function buildSchemaSuggestions(
  databaseName: string,
  schemaNames: readonly string[],
): SqlCompletionSuggestion[] {
  return schemaNames.map((schemaName, index) => ({
    label: schemaName,
    detail: `schema in ${databaseName}`,
    kind: "module",
    insertText: schemaName,
    sortText: sortIndex(index, "0"),
  }));
}

const SQL_KEYWORD_SUGGESTIONS: SqlCompletionSuggestion[] = SQL_KEYWORDS.map(
  (keyword, index) => ({
    label: keyword,
    detail: undefined,
    kind: "keyword",
    insertText: keyword,
    sortText: sortIndex(index, "3"),
  }),
);

function createIndex(schema: readonly SchemaObject[]) {
  const byDatabase = databaseSchemaMap(schema);
  const primaryDatabase =
    schema.find((entry) => entry.columns.length > 0)?.database ??
    schema[0]?.database ??
    "";

  return {
    byDatabase,
    primaryDatabase,
    results: new Map<string, SqlCompletionSuggestion[]>(),
    paths: undefined as ReturnType<typeof indexPaths> | undefined,
  };
}

const indexes = new WeakMap<
  readonly SchemaObject[],
  ReturnType<typeof createIndex>
>();

function indexPaths(
  schema: readonly SchemaObject[],
  byDatabase: ReadonlyMap<string, string[]>,
) {
  const databases = new Map<string, SchemaObject[]>();
  const schemas = new Map<string, SchemaObject[]>();
  const objects = new Map<string, SchemaObject[]>();
  const collapsed = new Map<string, SchemaObject[]>();
  function add(
    map: Map<string, SchemaObject[]>,
    key: string,
    entry: SchemaObject,
  ) {
    const group = map.get(key);
    if (group) group.push(entry);
    else map.set(key, [entry]);
  }
  for (const entry of schema) {
    const db = normalizeName(entry.database);
    const namespace = normalizeName(entry.schema);
    const name = normalizeName(entry.object);
    add(databases, db, entry);
    add(schemas, namespace, entry);
    add(schemas, `${db}\0${namespace}`, entry);
    add(objects, name, entry);
    add(objects, `${namespace}\0${name}`, entry);
    add(objects, `${db}\0${namespace}\0${name}`, entry);
    if (isCollapsedSchemaDatabase(entry.database, byDatabase))
      add(collapsed, `${db}\0${name}`, entry);
  }
  return { databases, schemas, objects, collapsed };
}

// The store replaces an entire schema on update. Materialize only contexts
// actually used and never retain arbitrary unmatched editor input.
export function buildSqlCompletionSuggestions(
  schema: readonly SchemaObject[],
  lineUpToCursor: string,
): readonly SqlCompletionSuggestion[] {
  let index = indexes.get(schema);
  if (!index) {
    index = createIndex(schema);
    indexes.set(schema, index);
  }
  const { byDatabase, primaryDatabase, results } = index;
  const match =
    lineUpToCursor.match(/(\w+)\.(\w+)\.(\w+)\.\s*\w*$/) ??
    lineUpToCursor.match(/(\w+)\.(\w+)\.\s*\w*$/) ??
    lineUpToCursor.match(/(\w+)\.\w*$/);
  const key = match ? normalizeName(match.slice(1).join("\0")) : "";
  const cached = results.get(key);
  if (cached) return cached;
  let suggestions: SqlCompletionSuggestion[];
  if (!match) {
    suggestions = buildGlobalSuggestions(schema, byDatabase, primaryDatabase);
  } else {
    index.paths ??= indexPaths(schema, byDatabase);
    const paths = index.paths;
    const database = paths.databases.get(key);
    const collapsed = paths.collapsed.get(key);
    const namespace = paths.schemas.get(key);
    // A database wins over a schema, and db.object in a collapsed
    // database wins over db.schema. Otherwise prefer schemas to objects.
    if (
      database &&
      !isCollapsedSchemaDatabase(database[0].database, byDatabase)
    ) {
      suggestions = buildSchemaSuggestions(
        database[0].database,
        uniqueValues(database.map((entry) => entry.schema)),
      );
    } else if (database || (namespace && !collapsed)) {
      suggestions = buildObjectSuggestions(
        database ?? namespace ?? [],
        byDatabase,
        primaryDatabase,
      );
    } else {
      const entry = preferredEntry(
        collapsed ?? paths.objects.get(key) ?? [],
        primaryDatabase,
      );
      if (!entry) return [];
      suggestions = buildColumnSuggestions(
        entry,
        fullyQualifiedObjectLabel(entry, byDatabase),
      );
    }
  }
  results.set(key, suggestions);
  return suggestions;
}

function buildGlobalSuggestions(
  schema: readonly SchemaObject[],
  byDatabase: ReadonlyMap<string, string[]>,
  primaryDatabase: string,
) {
  const suggestions: SqlCompletionSuggestion[] = [...SQL_KEYWORD_SUGGESTIONS];

  [...byDatabase.keys()].forEach((databaseName, index) => {
    suggestions.push({
      label: databaseName,
      detail: "database",
      kind: "module",
      insertText: databaseName,
      sortText: sortIndex(index, "0"),
    });
  });

  const schemaUsage = new Map<string, Set<string>>();
  schema.forEach((entry) => {
    if (isCollapsedSchemaDatabase(entry.database, byDatabase)) {
      return;
    }
    const existing = schemaUsage.get(entry.schema) ?? new Set<string>();
    existing.add(entry.database);
    schemaUsage.set(entry.schema, existing);
  });
  [...schemaUsage.entries()].forEach(([schemaName, databases], index) => {
    suggestions.push({
      label: schemaName,
      detail: `schema in ${[...databases].join(", ")}`,
      kind: "module",
      insertText: schemaName,
      sortText: `1_${String(index).padStart(5, "0")}_schema`,
    });
  });

  schema.forEach((entry, index) => {
    const isPrimary =
      normalizeName(entry.database) === normalizeName(primaryDatabase);
    const prefix = `2_${isPrimary ? "0" : "1"}_${sortIndex(index)}`;
    const isRoutineEntry = isRoutine(entry);
    const detailLabel = objectDetailLabel(entry.type, entry.columns.length);
    const schemaQualifiedLabel = schemaQualifiedObjectLabel(entry, byDatabase);
    const fullyQualifiedLabel = fullyQualifiedObjectLabel(entry, byDatabase);
    const location = locationLabel(entry, byDatabase);

    suggestions.push({
      label: entry.object,
      detail: `${detailLabel} in ${location}`,
      kind: objectKindFor(entry.type),
      insertText: entry.object,
      sortText: `${prefix}_obj`,
    });

    suggestions.push({
      label: schemaQualifiedLabel,
      detail: `qualified ${detailLabel} in ${location}`,
      kind: objectKindFor(entry.type),
      insertText: schemaQualifiedLabel,
      sortText: `${prefix}_schema`,
    });

    if (fullyQualifiedLabel !== schemaQualifiedLabel) {
      suggestions.push({
        label: fullyQualifiedLabel,
        detail: `fully qualified ${detailLabel}`,
        kind: objectKindFor(entry.type),
        insertText: fullyQualifiedLabel,
        sortText: `${prefix}_db`,
      });
    }

    if (entry.columns.length > 0 && !isRoutineEntry) {
      const columnPrefix = `${prefix}_col_`;
      const path = `${fullyQualifiedLabel}.`;
      entry.columns.forEach((column, columnIndex) => {
        suggestions.push({
          label: column.name,
          detail: `${path}${column.name}  ${column.type}`,
          kind: "field",
          insertText: column.name,
          sortText: `${columnPrefix}${sortIndex(columnIndex)}`,
        });
      });
    }
  });

  return suggestions;
}
