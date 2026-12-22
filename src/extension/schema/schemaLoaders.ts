import { isDataDbObjectKind } from "../../shared/dbObjectKinds";
import type {
  ConnectionConfig,
  SchemaSnapshotSchemaEntry,
  TableDetailRequest,
  TableDetailSectionKind,
  TableDetailState,
} from "../connectionManagerModels";
import {
  type ColumnMeta,
  type DriverEntityAvailability,
  type ErdColumn,
  type IDBDriver,
  resolveDriverTableSectionAvailability,
} from "../dbDrivers/types";
import { pMapWithLimit } from "../utils/concurrency";
import { normalizeUnknownError } from "../utils/errorHandling";
import {
  getConfiguredDefaultDatabaseName,
  resolveDriverEntityManifest,
} from "./schemaHelpers";

// Host-only projection: don't serialize key flags or driver metadata to completion.
// `readMark` orders the catalog read against later consumers: a mark above
// `currentSchemaReadMark()` taken by a consumer means the read started after it.
export const snapshotErdColumns = new WeakMap<
  object,
  { columns: ErdColumn[]; readMark: number }
>();
let schemaReadMark = 0;

export function currentSchemaReadMark(): number {
  return schemaReadMark;
}

export function toErdColumns(
  driver: IDBDriver,
  columns: readonly ColumnMeta[],
): ErdColumn[] {
  return columns.map((column) => ({
    name: column.name,
    nativeType: driver.columnNativeType?.(column) ?? column.type,
    nullable: column.nullable,
    isPrimaryKey: column.isPrimaryKey,
    primaryKeyRole: column.primaryKeyRole,
    isForeignKey: column.isForeignKey,
  }));
}

export interface DatabaseScopeLoadResult {
  database: {
    name: string;
    schemas: SchemaSnapshotSchemaEntry[];
  };
  failedSchemas?: Array<{ name: string; error: unknown }>;
}

export class PartialSchemaLoadError extends Error {
  constructor(
    readonly schema: SchemaSnapshotSchemaEntry,
    readonly failedObjects: Set<string>,
    errors: string[],
  ) {
    super(errors.join("; "));
  }

  withCachedColumns(
    cached?: SchemaSnapshotSchemaEntry,
  ): SchemaSnapshotSchemaEntry {
    return {
      ...this.schema,
      objects: this.schema.objects.map((object) => ({
        ...object,
        // Keep completion names but detach the failed table's ERD projection.
        columns: this.failedObjects.has(object.name)
          ? (
              cached?.objects.find(
                (previous) =>
                  previous.name === object.name &&
                  previous.type === object.type,
              )?.columns ?? object.columns
            ).slice()
          : object.columns,
      })),
    };
  }
}

export type DatabaseLoadMode = "baseline" | "expanded" | "catalog";

export async function loadConnectionRootCatalog(
  driver: IDBDriver,
  config: ConnectionConfig,
): Promise<{
  catalogSnapshot: { databases: Array<{ name: string; schemas: never[] }> };
  defaultDatabaseName: string;
  databasesTruncated?: boolean;
}> {
  const configuredDb = getConfiguredDefaultDatabaseName(config);
  const allDbs = await driver.listDatabases();
  const databaseNames = [
    ...new Set(
      [configuredDb, ...allDbs.map((database) => database.name)].filter(
        (name): name is string => typeof name === "string" && name.length > 0,
      ),
    ),
  ];

  return {
    catalogSnapshot: {
      databases: databaseNames.map((databaseName) => ({
        name: databaseName,
        schemas: [],
      })),
    },
    defaultDatabaseName: configuredDb || databaseNames[0] || "",
    ...(allDbs.truncated ? { databasesTruncated: true } : {}),
  };
}

export async function loadDatabaseScope(
  driver: IDBDriver,
  databaseName: string,
  loadMode: DatabaseLoadMode,
  loadSchema: (name: string) => Promise<SchemaSnapshotSchemaEntry>,
  cachedSchemas?: readonly { name: string }[],
  publishCatalog?: (schemas: SchemaSnapshotSchemaEntry[]) => void,
): Promise<DatabaseScopeLoadResult> {
  const schemas = cachedSchemas ?? (await driver.listSchemas(databaseName));
  const scopes =
    schemas.length === 0 &&
    driver.getCapabilities?.().schemaNamespaces === "none"
      ? [{ name: databaseName }]
      : schemas;
  const schemaNames = [
    ...new Set(
      scopes
        .map((schema) => schema.name)
        .filter(
          (name): name is string => typeof name === "string" && name.length > 0,
        ),
    ),
  ];

  const catalog = schemaNames.map((name) => ({ name, objects: [] }));
  if (
    loadMode === "catalog" ||
    (loadMode === "expanded" && schemaNames.length > 1)
  ) {
    return {
      database: {
        name: databaseName,
        schemas: catalog,
      },
    };
  }
  publishCatalog?.(catalog);

  const results = await pMapWithLimit(schemaNames, 4, async (name) => {
    try {
      return {
        name,
        schema: await loadSchema(name),
      };
    } catch (error) {
      return { name, error };
    }
  });
  const failedSchemas = results.flatMap((result) =>
    result.schema ? [] : [{ name: result.name, error: result.error }],
  );

  return {
    database: {
      name: databaseName,
      schemas: results.map(
        (result) => result.schema ?? { name: result.name, objects: [] },
      ),
    },
    failedSchemas,
  };
}

export async function loadSchemaScope(
  driver: IDBDriver,
  databaseName: string,
  schemaName: string,
  publishNames?: (schema: SchemaSnapshotSchemaEntry) => void,
): Promise<SchemaSnapshotSchemaEntry> {
  const manifest = resolveDriverEntityManifest(driver);
  const supportedKinds = new Set(manifest.dbObjectKinds);
  const objects = await driver.listObjects(databaseName, schemaName);
  const objectsForSchema = objects.filter((object) =>
    supportedKinds.has(object.type),
  );
  const schema: SchemaSnapshotSchemaEntry = {
    name: schemaName,
    objects: objectsForSchema.map((object) => ({
      name: object.name,
      type: object.type,
      ...(object.routineIdentity
        ? { routineIdentity: object.routineIdentity }
        : {}),
      columns: [],
    })),
    ...(objects.truncated ? { objectsTruncated: true } : {}),
  };
  publishNames?.(schema);
  const failedObjects = new Set<string>();
  const errors: string[] = [];
  const tables = schema.objects.filter(
    (object) =>
      isDataDbObjectKind(object.type) &&
      resolveDriverTableSectionAvailability(
        manifest,
        object.type,
        "columns",
      ) !== "not_applicable",
  );
  // Bound result memory, bind counts and worker messages even for very large schemas.
  const batchSize = 1000;
  for (let offset = 0; offset < tables.length; offset += batchSize) {
    const batch = tables.slice(offset, offset + batchSize);
    const readMark = ++schemaReadMark;
    let bulk: Map<string, ColumnMeta[]> | undefined;
    if (driver.describeTables && batch.length > 1) {
      try {
        bulk = await driver.describeTables(
          databaseName,
          schemaName,
          batch.map((t) => t.name),
        );
      } catch {
        // Older or restricted catalogs may lack a join. Retry individually
        // so one inaccessible object still yields the usual partial error.
      }
    }
    await pMapWithLimit(batch, 10, async (object) => {
      try {
        const columns =
          bulk?.get(object.name) ??
          (await driver.describeTable(databaseName, schemaName, object.name));
        object.columns = columns.map(({ name, type }) => ({ name, type }));
        if (
          driver.getErdRelations &&
          object.type === "table" &&
          columns.length
        ) {
          snapshotErdColumns.set(object.columns, {
            columns: toErdColumns(driver, columns),
            readMark,
          });
        }
      } catch (error) {
        failedObjects.add(object.name);
        errors.push(`${object.name}: ${normalizeUnknownError(error).message}`);
      }
    });
  }
  if (errors.length > 0) {
    throw new PartialSchemaLoadError(schema, failedObjects, errors);
  }
  return schema;
}

export async function loadTableDetail(
  driver: IDBDriver,
  request: TableDetailRequest,
): Promise<
  Pick<TableDetailState, "snapshot" | "status" | "isPartial" | "error">
> {
  const manifest = resolveDriverEntityManifest(driver);

  const loadSection = async <T>(
    availability: DriverEntityAvailability,
    loader: () => Promise<T[] | null>,
  ): Promise<{
    status: "idle" | "loading" | "loaded" | "error";
    items: T[];
    error?: string;
  }> => {
    if (availability === "not_applicable") {
      return {
        status: "loaded",
        items: [],
      };
    }

    try {
      const items = await loader();
      if (items === null) {
        return {
          status: "loaded",
          items: [],
        };
      }
      return {
        status: "loaded",
        items,
      };
    } catch (error: unknown) {
      return {
        status: "error",
        items: [],
        error: normalizeUnknownError(error).message,
      };
    }
  };

  const availability = (section: TableDetailSectionKind) =>
    resolveDriverTableSectionAvailability(
      manifest,
      request.objectKind,
      section,
    );
  const { database, schema, table } = request;
  const columnRead = loadSection(availability("columns"), async () =>
    driver.describeColumns(database, schema, table),
  );
  const indexRead = loadSection(availability("indexes"), async () =>
    driver.getIndexes(database, schema, table),
  );
  const [columns, constraints, indexes, triggers] = await Promise.all([
    columnRead,
    loadSection(availability("constraints"), async () => {
      // Pending reads, so a driver that does not use them does not wait.
      const reuse = <T>(
        read: Promise<{ status: string; items: T[] }>,
        section: TableDetailSectionKind,
      ) =>
        read.then(({ status, items }) =>
          status === "loaded" && availability(section) !== "not_applicable"
            ? items
            : undefined,
        );
      return driver.getConstraints(database, schema, table, {
        columns: reuse(columnRead, "columns"),
        indexes: reuse(indexRead, "indexes"),
      });
    }),
    indexRead,
    loadSection(availability("triggers"), async () =>
      driver.getTriggers(database, schema, table),
    ),
  ]);

  const snapshot = {
    columns,
    constraints,
    indexes,
    triggers,
  };

  const sectionStates = [
    snapshot.columns,
    snapshot.constraints,
    snapshot.indexes,
    snapshot.triggers,
  ];
  const allErrored = sectionStates.every((state) => state.status === "error");
  const hasError = sectionStates.some((state) => state.status === "error");

  return {
    snapshot,
    status: allErrored ? "error" : "loaded",
    isPartial: hasError,
    error: allErrored
      ? sectionStates.find((state) => state.error)?.error
      : undefined,
  };
}
