import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import type { DriverTimeoutSettingsProvider } from "../../src/extension/dbDrivers/timeout";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  DatabaseInfo,
  DriverCapabilities,
  DriverEntityManifest,
  IDBDriver,
  IndexMeta,
  SchemaInfo,
  TableConstraintMeta,
  TableInfo,
  TriggerMeta,
} from "../../src/extension/dbDrivers/types";
import { DEFAULT_DRIVER_ENTITY_MANIFEST } from "../../src/extension/dbDrivers/types";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";
import { MockEventEmitter } from "../support/mockVscode";
import {
  MONGO_ERROR_SECRET,
  MONGO_ERROR_URI,
  mongoCredentialError,
} from "../support/mongoCredentialError";
import {
  OTHER_SSH_HOST_FINGERPRINT_SHA256,
  SSH_HOST_FINGERPRINT_SHA256,
} from "../support/sshFingerprints";

interface DriverBehavior {
  constructorError?: Error;
  connectError?: unknown;
  connectImpl?: () => Promise<void>;
  listDatabases?: DatabaseInfo[];
  listDatabasesImpl?: () => DatabaseInfo[] | Promise<DatabaseInfo[]>;
  listSchemasByDatabase?: Record<string, SchemaInfo[]>;
  listSchemasImpl?: (database: string) => SchemaInfo[] | Promise<SchemaInfo[]>;
  listObjectsByScope?: Record<string, TableInfo[]>;
  listObjectsImpl?: (
    database: string,
    schema: string,
  ) => TableInfo[] | Promise<TableInfo[]>;
  describeTableByScope?: Record<string, ColumnMeta[]>;
  describeTableImpl?: (
    database: string,
    schema: string,
    table: string,
  ) => ColumnMeta[] | Promise<ColumnMeta[]>;
  getConstraintsByScope?: Record<string, TableConstraintMeta[]>;
  getIndexesByScope?: Record<string, IndexMeta[]>;
  getConstraintsImpl?: (
    database: string,
    schema: string,
    table: string,
  ) => TableConstraintMeta[] | Promise<TableConstraintMeta[]>;
  getIndexesImpl?: (
    database: string,
    schema: string,
    table: string,
  ) => IndexMeta[] | Promise<IndexMeta[]>;
  getTriggersByScope?: Record<string, TriggerMeta[] | null>;
  getTriggersImpl?: (
    database: string,
    schema: string,
    table: string,
  ) => TriggerMeta[] | null | Promise<TriggerMeta[] | null>;
  capabilities?: DriverCapabilities;
  getCapabilitiesImpl?: (driver: FakeDriver) => DriverCapabilities;
  entityManifest?: DriverEntityManifest;
  getEntityManifestImpl?: (driver: FakeDriver) => DriverEntityManifest;
  disconnectImpl?: () => Promise<void>;
}

const driverBehaviors = new Map<string, DriverBehavior>();
const driverInstances: FakeDriver[] = [];

interface Deferred<T> {
  promise: Promise<T>;
  resolve(value: T | PromiseLike<T>): void;
  reject(reason?: unknown): void;
}

function createSshPgConfig(id: string): ConnectionConfig {
  return {
    id,
    name: `SSH ${id}`,
    type: "pg",
    host: "db.internal",
    port: 5432,
    database: "app",
    username: "postgres",
    ssh: {
      host: "bastion.example.com",
      port: 22,
      username: "tunnel",
      authMethod: "password",
      hostVerificationMode: "manual",
      password: "ssh-secret",
      hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
    },
  };
}

function createDeferred<T>(): Deferred<T> {
  let resolve!: Deferred<T>["resolve"];
  let reject!: Deferred<T>["reject"];
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });

  return {
    promise,
    resolve,
    reject,
  };
}

async function waitForSchemaCondition(
  manager: {
    onDidSchemaLoad(listener: (connectionId: string) => void): {
      dispose(): void;
    };
  },
  connectionId: string,
  predicate: () => boolean,
): Promise<void> {
  if (predicate()) {
    return;
  }

  await new Promise<void>((resolve) => {
    const subscription = manager.onDidSchemaLoad((loadedConnectionId) => {
      if (loadedConnectionId !== connectionId || !predicate()) {
        return;
      }

      subscription.dispose();
      resolve();
    });
  });
}

async function waitForTableDetailCondition(
  manager: {
    onDidChangeSchemaState(listener: (connectionId: string) => void): {
      dispose(): void;
    };
  },
  connectionId: string,
  predicate: () => boolean,
): Promise<void> {
  if (predicate()) {
    return;
  }

  await new Promise<void>((resolve) => {
    const subscription = manager.onDidChangeSchemaState(
      (changedConnectionId) => {
        if (changedConnectionId !== connectionId || !predicate()) {
          return;
        }

        subscription.dispose();
        resolve();
      },
    );
  });
}

class FakeDriver implements IDBDriver {
  connectCalls = 0;
  disconnectCalls = 0;
  describeTableCalls: string[] = [];
  describeColumnsCalls: string[] = [];
  getConstraintsCalls: string[] = [];
  getIndexesCalls: string[] = [];
  getTriggersCalls: string[] = [];
  private connected = false;

  constructor(
    readonly config: { id: string },
    readonly timeoutSettingsProvider?: DriverTimeoutSettingsProvider,
  ) {
    const constructorError = driverBehaviors.get(config.id)?.constructorError;
    if (constructorError) throw constructorError;
    driverInstances.push(this);
  }

  async connect(): Promise<void> {
    this.connectCalls += 1;
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.connectImpl) {
      await behavior.connectImpl();
    }
    if (behavior?.connectError) {
      throw behavior.connectError;
    }
    this.connected = true;
  }

  async disconnect(): Promise<void> {
    this.disconnectCalls += 1;
    const disconnectImpl = driverBehaviors.get(this.config.id)?.disconnectImpl;
    if (disconnectImpl) await disconnectImpl();
    this.connected = false;
  }

  isConnected(): boolean {
    return this.connected;
  }

  getEntityManifest(): DriverEntityManifest {
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.getEntityManifestImpl) {
      return behavior.getEntityManifestImpl(this);
    }

    return behavior?.entityManifest ?? DEFAULT_DRIVER_ENTITY_MANIFEST;
  }

  getCapabilities(): DriverCapabilities {
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.getCapabilitiesImpl) {
      return behavior.getCapabilitiesImpl(this);
    }

    return (
      behavior?.capabilities ?? {
        tabularRead: "sql",
      }
    );
  }

  async listDatabases() {
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.listDatabasesImpl) {
      return behavior.listDatabasesImpl();
    }

    return behavior?.listDatabases ?? [{ name: "main", schemas: [] }];
  }

  async listSchemas(database = "") {
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.listSchemasImpl) {
      return behavior.listSchemasImpl(database);
    }

    return behavior?.listSchemasByDatabase?.[database] ?? [{ name: "public" }];
  }

  async listObjects(database = "", schema = "") {
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.listObjectsImpl) {
      return behavior.listObjectsImpl(database, schema);
    }

    return behavior?.listObjectsByScope?.[`${database}.${schema}`] ?? [];
  }

  async describeTable(
    database = "",
    schema = "",
    table = "",
  ): Promise<ColumnMeta[]> {
    this.describeTableCalls.push(`${database}.${schema}.${table}`);
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.describeTableImpl) {
      return behavior.describeTableImpl(database, schema, table);
    }

    return (
      behavior?.describeTableByScope?.[`${database}.${schema}.${table}`] ?? []
    );
  }

  async describeColumns(
    database = "",
    schema = "",
    table = "",
  ): Promise<ColumnTypeMeta[]> {
    this.describeColumnsCalls.push(`${database}.${schema}.${table}`);
    const columns = await this.describeTable(database, schema, table);
    return columns.map((column) => ({
      ...column,
      category: "other",
      nativeType: column.type,
      filterable: true,
      filterOperators: [],
      valueSemantics: "plain",
    }));
  }

  async getIndexes(database = "", schema = "", table = "") {
    this.getIndexesCalls.push(`${database}.${schema}.${table}`);
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.getIndexesImpl) {
      return behavior.getIndexesImpl(database, schema, table);
    }

    return (
      behavior?.getIndexesByScope?.[`${database}.${schema}.${table}`] ?? []
    );
  }

  async getForeignKeys() {
    return [];
  }

  async getConstraints(
    database = "",
    schema = "",
    table = "",
  ): Promise<TableConstraintMeta[]> {
    this.getConstraintsCalls.push(`${database}.${schema}.${table}`);
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.getConstraintsImpl) {
      return behavior.getConstraintsImpl(database, schema, table);
    }

    return (
      behavior?.getConstraintsByScope?.[`${database}.${schema}.${table}`] ?? []
    );
  }

  async getTriggers(
    database = "",
    schema = "",
    table = "",
  ): Promise<TriggerMeta[] | null> {
    this.getTriggersCalls.push(`${database}.${schema}.${table}`);
    const behavior = driverBehaviors.get(this.config.id);
    if (behavior?.getTriggersImpl) {
      return behavior.getTriggersImpl(database, schema, table);
    }

    return (
      behavior?.getTriggersByScope?.[`${database}.${schema}.${table}`] ?? []
    );
  }

  async getConstraintDDL(): Promise<string> {
    return "";
  }

  async getIndexDDL(): Promise<string> {
    return "";
  }

  async getTriggerDDL(): Promise<string> {
    return "";
  }

  async getCreateTableDDL(): Promise<string> {
    return "";
  }

  async getObjectDefinition(): Promise<string | null> {
    return null;
  }

  async getRoutineDefinition(): Promise<string> {
    return "";
  }

  async query() {
    return {
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 0,
    };
  }

  async runTransaction(): Promise<void> {}

  quoteIdentifier(name: string): string {
    return `"${name}"`;
  }

  qualifiedTableName(_database: string, schema: string, table: string): string {
    return `${schema}.${table}`;
  }

  buildPagination(offset: number, limit: number) {
    return {
      sql: `LIMIT ${limit} OFFSET ${offset}`,
      params: [],
    };
  }

  buildOrderByDefault(): string {
    return "ORDER BY 1";
  }

  coerceInputValue(value: unknown): unknown {
    return value;
  }

  formatOutputValue(value: unknown): unknown {
    return value;
  }

  checkPersistedEdit() {
    return null;
  }

  normalizeFilterValue(
    _column: ColumnTypeMeta,
    _operator: never,
    value: string | [string, string] | undefined,
  ) {
    return value;
  }

  buildFilterCondition(
    column: ColumnTypeMeta,
    operator: never,
    value: string | [string, string] | undefined,
  ) {
    return {
      sql: `${column.name}:${String(operator)}`,
      params: value === undefined ? [] : Array.isArray(value) ? value : [value],
    };
  }

  buildInsertValueExpr(_column: ColumnTypeMeta, paramIndex: number): string {
    return `$${paramIndex}`;
  }

  buildInsertDefaultValuesSql(qualifiedTableName: string): string {
    return `INSERT INTO ${qualifiedTableName} DEFAULT VALUES`;
  }

  buildSetExpr(column: ColumnTypeMeta, paramIndex: number): string {
    return `${this.quoteIdentifier(column.name)} = $${paramIndex}`;
  }

  materializePreviewSql(sql: string): string {
    return sql;
  }
}

function driverFactory() {
  return {
    DynamoDBDriver: FakeDriver,
    ElasticsearchDriver: FakeDriver,
    MSSQLDriver: FakeDriver,
    MongoDBDriver: FakeDriver,
    MySQLDriver: FakeDriver,
    OracleDriver: FakeDriver,
    PostgresDriver: FakeDriver,
    RedisDriver: FakeDriver,
    SQLiteDriver: FakeDriver,
  };
}

vi.mock("vscode", () => ({
  EventEmitter: MockEventEmitter,
  ProgressLocation: { Window: 10 },
  window: {},
}));

vi.mock("../../src/extension/dbDrivers/dynamodb", driverFactory);
vi.mock("../../src/extension/dbDrivers/elasticsearch", driverFactory);
vi.mock("../../src/extension/dbDrivers/mssql", driverFactory);
vi.mock("../../src/extension/dbDrivers/mongodb", driverFactory);
vi.mock("../../src/extension/dbDrivers/mysql", driverFactory);
vi.mock("../../src/extension/dbDrivers/oracle", driverFactory);
vi.mock("../../src/extension/dbDrivers/postgres", driverFactory);
vi.mock("../../src/extension/dbDrivers/redis", driverFactory);
vi.mock("../../src/extension/dbDrivers/sqlite", driverFactory);

beforeEach(() => {
  driverBehaviors.clear();
  driverInstances.splice(0, driverInstances.length);
  vi.resetModules();
});

describe("ConnectionManager", () => {
  it("keeps the live session for metadata saves but disconnects for a changed stored password", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const config: ConnectionConfig = {
      id: "save-metadata",
      name: "Primary",
      type: "pg",
      host: "db.internal",
      database: "app",
      username: "admin",
      useSecretStorage: true,
    };
    const store = new FakeConnectionManagerStore();
    store.setConnections([config]);
    await store.storeSecret(config.id, JSON.stringify({ password: "old" }));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    try {
      await manager.connectTo(config.id);
      const driver = manager.getDriver(config.id);
      await manager.saveConnection({
        ...config,
        name: "Renamed",
        color: "red",
        folder: "Prod",
      });
      expect(manager.getDriver(config.id)).toBe(driver);
      expect(manager.isConnected(config.id)).toBe(true);
      await manager.saveConnection({ ...config, password: "new" });
      expect(manager.getDriver(config.id)).toBeUndefined();
    } finally {
      await manager.dispose();
    }
  });

  it("tests a SQLite file through a read-only driver without changing the saved profile", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "rapidb-sqlite-test-"));
    const sqliteFile = path.join(dir, "existing.sqlite");
    fs.writeFileSync(sqliteFile, "fixture");
    const config: ConnectionConfig = {
      id: "sqlite-test",
      name: "SQLite",
      type: "sqlite",
      filePath: sqliteFile,
    };
    const store = new FakeConnectionManagerStore();
    store.setConnections([config]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    try {
      expect(await manager.testConnection(config)).toMatchObject({
        success: true,
        message: expect.stringMatching(/write permissions/),
      });
      expect(driverInstances.at(-1)?.config).toMatchObject({
        readOnly: true,
      });
      expect(manager.getConnection(config.id)?.readOnly).toBeUndefined();
      expect(fs.readFileSync(sqliteFile, "utf8")).toBe("fixture");
      expect(fs.readdirSync(dir)).toEqual(["existing.sqlite"]);
    } finally {
      await manager.dispose();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
  it("tests creation without creating the requested SQLite file", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "rapidb-sqlite-test-"));
    const target = path.join(dir, "new.sqlite");
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );
    try {
      const config = {
        name: "SQLite",
        type: "sqlite" as const,
        filePath: target,
      };
      expect(await manager.testConnection(config)).toMatchObject({
        success: true,
        message: expect.stringMatching(/created when connecting/),
      });
      expect(driverInstances.at(-1)?.config).toMatchObject({
        filePath: ":memory:",
        readOnly: false,
      });
      expect(fs.existsSync(target)).toBe(false);
      expect(fs.readdirSync(dir)).toEqual([]);
    } finally {
      await manager.dispose();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("does not disconnect for presentation-only, reordered or unrelated settings changes", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const config: ConnectionConfig = {
      id: "external-metadata",
      name: "Primary",
      type: "pg",
      host: "db.internal",
      database: "app",
      username: "admin",
    };
    const store = new FakeConnectionManagerStore();
    store.setConnections([config]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo(config.id);
    const driver = manager.getDriver(config.id);
    store.fireConfigurationChange("rapidb.queryRowLimit");
    store.setConnections([
      {
        color: "blue",
        folder: "Production",
        ...Object.fromEntries(Object.entries(config).reverse()),
        name: "Renamed",
      } as ConnectionConfig,
      { id: "other", name: "Other", type: "mysql", host: "other.internal" },
    ]);
    store.fireConfigurationChange("rapidb.connections");
    expect(manager.getDriver(config.id)).toBe(driver);
    expect(manager.isConnected(config.id)).toBe(true);
    store.setConnections([{ ...config, host: "changed.internal" }]);
    store.fireConfigurationChange("rapidb.connections");
    expect(manager.getDriver(config.id)).toBeUndefined();
    await manager.dispose();
  });

  it.each([
    "host",
    "removed",
  ] as const)("invalidates an active session immediately after an external %s change", async (field) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const config: ConnectionConfig = {
      id: "external-change",
      name: "Production",
      type: "pg",
      host: "production.internal",
      database: "app",
      username: "admin",
    };
    const store = new FakeConnectionManagerStore();
    store.setConnections([config]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo(config.id);
    const oldDriver = manager.getDriver(config.id);
    const invalidated = vi.fn();
    manager.onDidInvalidateConnectionMetadata(invalidated);
    const cleanup = createDeferred<void>();
    driverBehaviors.set(config.id, { disconnectImpl: () => cleanup.promise });
    const next = { ...config };
    if (field === "host") next.host = "staging.internal";
    store.setConnections(field === "removed" ? [] : [next]);
    store.fireConfigurationChange("rapidb.connections");
    expect(manager.getDriver(config.id)).toBeUndefined();
    expect(manager.isConnected(config.id)).toBe(false);
    expect(invalidated).toHaveBeenCalledWith(config.id);
    cleanup.resolve();
    await manager.disconnectFrom(config.id);
    if (field !== "removed") {
      await manager.connectTo(config.id, "explicit");
      expect(manager.getDriver(config.id)).not.toBe(oldDriver);
    }
    await manager.dispose();
  });

  it.each([
    MONGO_ERROR_URI,
  ])("rejects malformed credential URIs without echoing them in testConnection: %s", async (uri) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const { MongoDBDriver } = await vi.importActual<
      typeof import("../../src/extension/dbDrivers/mongodb")
    >("../../src/extension/dbDrivers/mongodb");
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );
    const createDriver = vi
      .spyOn(
        manager as unknown as {
          createDriver(config: ConnectionConfig): IDBDriver;
        },
        "createDriver",
      )
      .mockImplementation((config) => new MongoDBDriver(config));
    const result = await manager.testConnection({
      name: "Real Mongo parse error",
      type: "mongodb",
      connectionUri: uri,
    });
    expect(result).toMatchObject({
      success: false,
      error: expect.stringContaining("Enter a valid MongoDB URI"),
      validation: { valid: false },
    });
    expect(result.error).not.toContain(uri);
    expect(result.error).not.toContain("H10_");
    expect(createDriver).not.toHaveBeenCalled();
    await manager.dispose();
  });

  it("redacts actual upstream credential URI errors returned by testConnection", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const upstream = mongoCredentialError();
    const connectionUri = MONGO_ERROR_URI.replace("@/db", "@mongo.example/db");
    driverBehaviors.set("__test__", { connectError: upstream });
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );
    const result = await manager.testConnection({
      name: "Mongo parser failure",
      type: "mongodb",
      connectionUri,
    });
    expect(result.success).toBe(false);
    expect(result.error).toContain("Protocol and host list are required");
    expect(result.error).toContain("mongodb://[REDACTED]@/db");
    expect(result.error).not.toContain(MONGO_ERROR_SECRET);
    expect((driverInstances[0]?.config as ConnectionConfig).connectionUri).toBe(
      connectionUri,
    );
    expect(upstream.message).toContain(MONGO_ERROR_SECRET);
    await manager.dispose();
  });

  it("redacts raw known config secrets in test-connection errors", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    driverBehaviors.set("__test__", {
      connectError: new Error("auth failed RAW_H10_PASSWORD: ECONNREFUSED"),
    });
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );
    const result = await manager.testConnection({
      name: "Raw password",
      type: "mysql",
      host: "localhost",
      username: "root",
      database: "app",
      password: "RAW_H10_PASSWORD",
    });
    expect(result.error).toBe("auth failed [REDACTED]: ECONNREFUSED");
    expect((driverInstances[0]?.config as ConnectionConfig).password).toBe(
      "RAW_H10_PASSWORD",
    );
    await manager.dispose();
  });

  it("connects successfully across all supported driver types with minimal valid configs", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    const scenarios: ConnectionConfig[] = [
      {
        id: "conn-pg",
        name: "Postgres",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
      {
        id: "conn-mysql",
        name: "MySQL",
        type: "mysql",
        host: "localhost",
        database: "app",
        username: "root",
      },
      {
        id: "conn-sqlite",
        name: "SQLite",
        type: "sqlite",
        filePath: "/tmp/app.db",
      },
      {
        id: "conn-mssql",
        name: "MSSQL",
        type: "mssql",
        host: "localhost",
        database: "app",
      },
      {
        id: "conn-oracle",
        name: "Oracle",
        type: "oracle",
        database: "FREEPDB1",
      },
      {
        id: "conn-mongodb",
        name: "MongoDB",
        type: "mongodb",
        uri: "mongodb://localhost:27017/app",
        database: "admin",
        authSource: "legacy-admin",
      },
      {
        id: "conn-redis",
        name: "Redis",
        type: "redis",
        connectionUri: "redis://localhost:6379",
      },
      {
        id: "conn-elasticsearch",
        name: "Elasticsearch",
        type: "elasticsearch",
        cloudId: "deployment:ZXhhbXBsZS50ZXN0JGVz",
      },
      {
        id: "conn-dynamodb",
        name: "DynamoDB",
        type: "dynamodb",
        awsRegion: "us-east-1",
      },
    ];
    store.setConnections(scenarios);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    for (const scenario of scenarios) {
      await manager.connectTo(scenario.id);
    }

    expect(driverInstances).toHaveLength(9);
    for (const scenario of scenarios) {
      expect(manager.isConnected(scenario.id)).toBe(true);
    }
  });

  it("returns validation errors for invalid testConnection requests across all drivers", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );

    const scenarios: Array<{
      config: Omit<ConnectionConfig, "id">;
      expected: string;
    }> = [
      {
        config: {
          name: "Broken PG",
          type: "pg",
          host: "localhost",
          database: "app",
        },
        expected: "username",
      },
      {
        config: {
          name: "Broken MySQL",
          type: "mysql",
          host: "localhost",
          database: "app",
        },
        expected: "username",
      },
      {
        config: {
          name: "Broken SQLite",
          type: "sqlite",
        },
        expected: "filePath",
      },
      {
        config: {
          name: "Broken MSSQL",
          type: "mssql",
          database: "app",
        },
        expected: "host",
      },
      {
        config: {
          name: "Broken Oracle",
          type: "oracle",
        },
        expected: "serviceName",
      },
      {
        config: {
          name: "Broken MongoDB",
          type: "mongodb",
        },
        expected: "connectionUri",
      },
      {
        config: {
          name: "Broken Redis",
          type: "redis",
        },
        expected: "connectionUri",
      },
      {
        config: {
          name: "Broken Elasticsearch",
          type: "elasticsearch",
        },
        expected: "endpoint",
      },
      {
        config: {
          name: "Broken DynamoDB",
          type: "dynamodb",
        },
        expected: "awsRegion",
      },
    ];

    for (const scenario of scenarios) {
      driverInstances.splice(0, driverInstances.length);
      const result = await manager.testConnection(scenario.config);

      expect(result.success).toBe(false);
      expect(result.error).toContain(scenario.expected);
      expect(result.validation).toEqual(
        expect.objectContaining({
          valid: false,
          issues: expect.any(Array),
        }),
      );
      expect(driverInstances).toHaveLength(0);
    }
  });

  it("rejects connectTo for invalid stored configs and does not create a driver", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-invalid-pg",
        name: "Broken PG",
        type: "pg",
        host: "localhost",
        database: "app",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await expect(manager.connectTo("conn-invalid-pg")).rejects.toThrow(
      /username/i,
    );
    expect(manager.isConnected("conn-invalid-pg")).toBe(false);
    expect(driverInstances).toHaveLength(0);
  });

  it("deduplicates concurrent connect attempts for the same connection", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    const first = manager.beginConnect("conn-1");
    const second = manager.beginConnect("conn-1");

    expect(first.isNew).toBe(true);
    expect(second.isNew).toBe(false);

    await Promise.all([first.promise, second.promise]);

    expect(driverInstances).toHaveLength(1);
    expect(driverInstances[0]?.connectCalls).toBe(1);
    expect(manager.isConnected("conn-1")).toBe(true);
  });

  it("fences stale in-flight connect completion after disconnect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const connectDeferred = createDeferred<void>();
    driverBehaviors.set("conn-1", {
      connectImpl: () => connectDeferred.promise,
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    const connectPromise = manager.connectTo("conn-1");
    await vi.waitFor(() => expect(driverInstances[0]?.connectCalls).toBe(1));

    await manager.disconnectFrom("conn-1");
    connectDeferred.resolve();
    await connectPromise;

    expect(manager.isConnected("conn-1")).toBe(false);
    expect(driverInstances).toHaveLength(1);
    expect(driverInstances[0]?.disconnectCalls).toBeGreaterThanOrEqual(1);
  });

  it("cleans per-connection runtime maps on disconnect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    const managerState = manager as unknown as {
      _driverStaticMetadataCache: Map<string, unknown>;
      _schemaCacheMap: Map<string, unknown>;
      _schemaGenerationMap: Map<string, number>;
      _schemaExpandedScopeKeyMap: Map<string, Set<string>>;
      _connectionEpochMap: Map<string, number>;
    };
    managerState._driverStaticMetadataCache.set("conn-1", {
      manifest: { dbObjectKinds: ["table"] },
    });
    managerState._schemaCacheMap.set("conn-1", { status: "loaded" });
    managerState._schemaGenerationMap.set("conn-1", 2);
    managerState._schemaExpandedScopeKeyMap.set(
      "conn-1",
      new Set(["connectionRoot"]),
    );
    managerState._connectionEpochMap.set("conn-1", 5);

    await manager.disconnectFrom("conn-1");

    expect(managerState._driverStaticMetadataCache.has("conn-1")).toBe(false);
    expect(managerState._schemaCacheMap.has("conn-1")).toBe(false);
    expect(managerState._schemaGenerationMap.has("conn-1")).toBe(false);
    expect(managerState._schemaExpandedScopeKeyMap.has("conn-1")).toBe(false);
    expect(managerState._connectionEpochMap.get("conn-1")).toBe(6);
  });

  it("resolves disconnected static metadata from stored config without connecting", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const manifest: DriverEntityManifest = {
      dbObjectKinds: ["table"],
      tableSections: {
        columns: "supported",
        constraints: "not_applicable",
        indexes: "not_applicable",
        triggers: "not_applicable",
      },
    };
    const capabilities: DriverCapabilities = {
      tabularRead: "nosql",
      queryMode: "text",
      editorPresentation: {
        queryMode: "text",
        editorLanguage: "javascript",
        allowFormatting: false,
      },
    };

    driverBehaviors.set("conn-static", {
      entityManifest: manifest,
      capabilities,
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-static",
        name: "Static metadata",
        type: "redis",
        database: "app_db",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    expect(manager.isConnected("conn-static")).toBe(false);
    expect(manager.getDriverEntityManifest("conn-static")).toEqual(manifest);
    expect(manager.getDriverCapabilities("conn-static")).toEqual(capabilities);
    expect(manager.getQueryEditorPresentation("conn-static")).toEqual(
      capabilities.editorPresentation,
    );
    expect(manager.getDriverEntityManifest("conn-static")).toEqual(manifest);
    expect(driverInstances).toHaveLength(1);
    expect(driverInstances.every((driver) => driver.connectCalls === 0)).toBe(
      true,
    );
    expect(
      driverInstances.every((driver) => driver.isConnected() === false),
    ).toBe(true);
  });

  it("resolves connected static metadata from the live driver instance", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const disconnectedManifest: DriverEntityManifest = {
      dbObjectKinds: ["table"],
      tableSections: {
        columns: "supported",
        constraints: "not_applicable",
        indexes: "not_applicable",
        triggers: "not_applicable",
      },
    };
    const liveManifest: DriverEntityManifest = {
      dbObjectKinds: ["table", "view"],
      tableSections: {
        columns: "supported",
        constraints: "supported",
        indexes: "supported",
        triggers: "not_applicable",
      },
    };
    const disconnectedCapabilities: DriverCapabilities = {
      tabularRead: "nosql",
      queryMode: "text",
      editorPresentation: {
        queryMode: "text",
        editorLanguage: "javascript",
        allowFormatting: false,
      },
    };
    const liveCapabilities: DriverCapabilities = {
      tabularRead: "sql",
      queryMode: "sql",
      editorPresentation: {
        queryMode: "sql",
        editorLanguage: "sql",
        allowFormatting: true,
      },
    };

    driverBehaviors.set("conn-live-static", {
      getEntityManifestImpl: (driver) =>
        driver.isConnected() ? liveManifest : disconnectedManifest,
      getCapabilitiesImpl: (driver) =>
        driver.isConnected() ? liveCapabilities : disconnectedCapabilities,
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-live-static",
        name: "Live metadata",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.connectTo("conn-live-static");

    expect(driverInstances).toHaveLength(1);
    expect(manager.getDriverEntityManifest("conn-live-static")).toEqual(
      liveManifest,
    );
    expect(manager.getDriverCapabilities("conn-live-static")).toEqual(
      liveCapabilities,
    );
    expect(manager.getQueryEditorPresentation("conn-live-static")).toEqual(
      liveCapabilities.editorPresentation,
    );
    expect(driverInstances).toHaveLength(1);
  });

  it("disconnects an edited connection after saving updated settings", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    const connectedDriver = driverInstances[0];
    expect(connectedDriver?.isConnected()).toBe(true);

    await manager.saveConnection({
      id: "conn-1",
      name: "Primary Updated",
      type: "pg",
      host: "localhost",
      database: "next_db",
      username: "postgres",
    });

    expect(connectedDriver?.disconnectCalls).toBe(1);
    expect(manager.isConnected("conn-1")).toBe(false);
    expect(store.getConnections()[0]?.name).toBe("Primary Updated");
  });

  it("cancels an in-flight connection when its settings are edited", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-connecting",
        name: "Connecting",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    vi.spyOn(manager, "isConnected").mockReturnValue(false);
    vi.spyOn(manager, "isConnecting").mockReturnValue(true);
    const disconnect = vi
      .spyOn(manager, "disconnectFrom")
      .mockResolvedValue(undefined);

    await manager.saveConnection({
      id: "conn-connecting",
      name: "Connecting Updated",
      type: "pg",
      host: "localhost",
      database: "next_db",
      username: "postgres",
    });

    expect(disconnect).toHaveBeenCalledWith("conn-connecting");
  });

  it("renames a connection folder without disconnecting matching connections", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        folder: "Team",
      },
      {
        id: "conn-2",
        name: "Analytics",
        type: "sqlite",
        folder: "Other",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    const connectedDriver = driverInstances[0];
    expect(connectedDriver?.isConnected()).toBe(true);

    await expect(manager.renameFolder("Team", "Platform")).resolves.toBe(1);

    expect(store.getConnections()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: "conn-1",
          folder: "Platform",
        }),
        expect.objectContaining({
          id: "conn-2",
          folder: "Other",
        }),
      ]),
    );
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(connectedDriver?.disconnectCalls).toBe(0);
  });

  it("deletes a connection folder by moving matching connections to the root level", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        folder: "Team",
      },
      {
        id: "conn-2",
        name: "Analytics",
        type: "sqlite",
        folder: "Other",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    const connectedDriver = driverInstances[0];
    expect(connectedDriver?.isConnected()).toBe(true);

    await expect(manager.removeFolder("Team")).resolves.toBe(1);

    expect(store.getConnections()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: "conn-1",
          folder: undefined,
        }),
        expect.objectContaining({
          id: "conn-2",
          folder: "Other",
        }),
      ]),
    );
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(connectedDriver?.disconnectCalls).toBe(0);
  });

  it("moves selected connections between folders and the root level without disconnecting them", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        folder: "Team",
      },
      {
        id: "conn-2",
        name: "Analytics",
        type: "sqlite",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    const connectedDriver = driverInstances[0];
    expect(connectedDriver?.isConnected()).toBe(true);

    await expect(
      manager.moveConnectionsToFolder(["conn-2"], "Team"),
    ).resolves.toBe(1);
    await expect(
      manager.moveConnectionsToFolder(["conn-1"], undefined),
    ).resolves.toBe(1);

    expect(store.getConnections()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          id: "conn-1",
          folder: undefined,
        }),
        expect.objectContaining({
          id: "conn-2",
          folder: "Team",
        }),
      ]),
    );
    expect(manager.isConnected("conn-1")).toBe(true);
    expect(connectedDriver?.disconnectCalls).toBe(0);
  });

  it("rejects invalid saveConnection payloads and keeps persisted settings unchanged", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await expect(
      manager.saveConnection({
        id: "conn-1",
        name: "Primary Updated",
        type: "pg",
        database: "next_db",
      }),
    ).rejects.toThrow(/username|host/i);

    expect(store.getConnections()[0]).toEqual(
      expect.objectContaining({
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      }),
    );
  });

  it("serializes concurrent saves without losing either connection", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await Promise.all([
      manager.saveConnection({
        id: "a",
        name: "A",
        type: "sqlite",
        filePath: "/tmp/a.db",
      }),
      manager.saveConnection({
        id: "b",
        name: "B",
        type: "sqlite",
        filePath: "/tmp/b.db",
      }),
    ]);

    expect(store.getConnections().map(({ id }) => id)).toEqual(["a", "b"]);
  });

  it("restores the exact previous secret when the config write fails", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const previous = '{ "password": "old", "futureCredential": {"keep":true} }';
    store.setConnections([
      {
        id: "conn-rollback",
        name: "Rollback",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        useSecretStorage: true,
      },
    ]);
    store.setSecret("conn-rollback", previous);
    store.failNextConnectionWrite(new Error("config write failed"));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await expect(
      manager.saveConnection({
        id: "conn-rollback",
        name: "Rollback",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        password: "new",
        useSecretStorage: true,
      }),
    ).rejects.toThrow("config write failed");

    await expect(store.getSecret("conn-rollback")).resolves.toBe(previous);
    expect(store.getConnections()[0]?.name).toBe("Rollback");
  });

  it("hydrates a stored credential-bearing URI only while it matches the settings target", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const secretUri = "redis://user:old-secret@old.example.com:6379/0";
    store.setSecret("redis-uri", JSON.stringify({ connectionUri: secretUri }));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    const config: ConnectionConfig = {
      id: "redis-uri",
      name: "Redis",
      type: "redis",
      useSecretStorage: true,
      connectionUri: "redis://old.example.com:6379/0",
    };

    await expect(manager._hydratePassword(config)).resolves.toMatchObject({
      connectionUri: secretUri,
    });
    await expect(
      manager._hydratePassword({
        ...config,
        connectionUri: "redis://new.example.com:6379/0",
      }),
    ).resolves.toMatchObject({
      connectionUri: "redis://new.example.com:6379/0",
    });
  });

  it("retains credentials when an existing secret-backed connection becomes nonsecret", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const config: ConnectionConfig = {
      id: "pg-existing",
      name: "Postgres",
      type: "pg",
      host: "localhost",
      database: "app",
      username: "postgres",
      useSecretStorage: true,
    };
    store.setConnections([config]);
    store.setSecret(config.id, "old-secret");
    const reads = vi
      .spyOn(store, "getSecret")
      .mockRejectedValueOnce(new Error("keychain unavailable"));
    const deletes = vi.spyOn(store, "deleteSecret");
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    const next = { ...config, useSecretStorage: false };

    await expect(manager.saveConnection(next)).rejects.toThrow(
      "keychain unavailable",
    );
    expect(reads).toHaveBeenCalledWith(config.id);
    expect(store.getConnections()).toEqual([config]);
    await expect(store.getSecret(config.id)).resolves.toBe("old-secret");
    expect(deletes).not.toHaveBeenCalled();

    await manager.saveConnection(next);
    expect(deletes).not.toHaveBeenCalled();
    await expect(store.getSecret(config.id)).resolves.toBe("old-secret");
    expect(store.getConnections()).toEqual([next]);
  });

  it("removes a connection and purges history and bookmarks without deleting secrets", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "sqlite",
        useSecretStorage: true,
      },
      {
        id: "conn-2",
        name: "Secondary",
        type: "sqlite",
      },
    ]);
    store.setHistory([
      {
        id: "h1",
        connectionId: "conn-1",
        sql: "select 1",
        executedAt: "2026-04-21T00:00:00.000Z",
      },
      {
        id: "h2",
        connectionId: "conn-2",
        sql: "select 2",
        executedAt: "2026-04-21T00:00:01.000Z",
      },
    ]);
    store.setBookmarks([
      {
        id: "b1",
        connectionId: "conn-1",
        sql: "select 1",
        savedAt: "2026-04-21T00:00:00.000Z",
      },
      {
        id: "b2",
        connectionId: "conn-2",
        sql: "select 2",
        savedAt: "2026-04-21T00:00:01.000Z",
      },
    ]);
    store.setSecret("conn-1", "shh");

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    const managerState = manager as unknown as {
      _driverStaticMetadataCache: Map<string, unknown>;
      _schemaCacheMap: Map<string, unknown>;
      _schemaGenerationMap: Map<string, number>;
      _schemaExpandedScopeKeyMap: Map<string, Set<string>>;
      _connectionEpochMap: Map<string, number>;
    };
    managerState._driverStaticMetadataCache.set("conn-1", {
      manifest: { dbObjectKinds: ["table"] },
    });
    managerState._schemaCacheMap.set("conn-1", { status: "loaded" });
    managerState._schemaGenerationMap.set("conn-1", 7);
    managerState._schemaExpandedScopeKeyMap.set(
      "conn-1",
      new Set(["connectionRoot"]),
    );
    managerState._connectionEpochMap.set("conn-1", 3);

    await expect(manager.removeConnection("conn-1")).resolves.toBe(true);

    expect(store.getConnections().map((connection) => connection.id)).toEqual([
      "conn-2",
    ]);
    expect(store.readHistory().map((entry) => entry.connectionId)).toEqual([
      "conn-2",
    ]);
    expect(store.readBookmarks().map((entry) => entry.connectionId)).toEqual([
      "conn-2",
    ]);
    await expect(store.getSecret("conn-1")).resolves.toBe("shh");
    expect(managerState._driverStaticMetadataCache.has("conn-1")).toBe(false);
    expect(managerState._schemaCacheMap.has("conn-1")).toBe(false);
    expect(managerState._schemaGenerationMap.has("conn-1")).toBe(false);
    expect(managerState._schemaExpandedScopeKeyMap.has("conn-1")).toBe(false);
    expect(managerState._connectionEpochMap.get("conn-1")).toBe(4);
  });

  it("disconnects a failed test connection and returns a normalized error", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    driverBehaviors.set("__test__", {
      connectError: {
        message: "",
        code: "ECONNREFUSED",
        errno: -61,
        name: "Error",
      },
    });

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );

    const result = await manager.testConnection({
      name: "Broken",
      type: "mysql",
      host: "localhost",
      database: "app",
      username: "root",
    });

    expect(result.success).toBe(false);
    expect(result.error).toContain("ECONNREFUSED");
    expect(driverInstances).toHaveLength(1);
    expect(driverInstances[0]?.disconnectCalls).toBe(1);
  });

  it.each([
    "resolve",
  ] as const)("cleans up a cancelled test connection after late %s", async (settlement) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const connectDeferred = createDeferred<void>();
    driverBehaviors.set("__test__", {
      connectImpl: () => connectDeferred.promise,
    });
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
    );
    const controller = new AbortController();

    const pending = manager.testConnection(
      {
        name: "Pending",
        type: "mysql",
        host: "localhost",
        database: "app",
        username: "root",
      },
      controller.signal,
    );
    await vi.waitFor(() => expect(driverInstances[0]?.connectCalls).toBe(1));

    controller.abort();

    await expect(pending).resolves.toEqual({
      success: false,
      error: "Aborted",
    });
    expect(driverInstances[0]?.disconnectCalls).toBeGreaterThanOrEqual(1);
    const disconnectCalls = driverInstances[0].disconnectCalls;
    if (settlement === "resolve") {
      connectDeferred.resolve();
    } else {
      connectDeferred.reject(new Error("Late connection failure"));
    }
    await vi.waitFor(() => {
      expect(driverInstances[0].disconnectCalls).toBeGreaterThan(
        disconnectCalls,
      );
      expect(driverInstances[0].isConnected()).toBe(false);
    });
  });

  it.each([
    true,
  ])("connects without a password when the secret is absent (useSecretStorage: %s)", async (useSecretStorage) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const config: ConnectionConfig = {
      id: "no-password",
      name: "No password",
      type: "pg",
      host: "localhost",
      database: "app",
      username: "postgres",
      useSecretStorage,
    };
    store.setConnections([config]);
    const reads = vi.spyOn(store, "getSecret");
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.connectTo(config.id);

    expect(manager.isConnected(config.id)).toBe(true);
    expect((driverInstances[0]?.config as ConnectionConfig).password).toBe(
      useSecretStorage ? "" : undefined,
    );
    if (useSecretStorage === false) expect(reads).not.toHaveBeenCalled();
    else expect(reads).toHaveBeenCalledWith(config.id);
    expect(config.password).toBeUndefined();
    await manager.dispose();
  });

  it("migrates legacy plaintext password alongside useSecretStorage true to Secret Storage on connect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-legacy",
        name: "Legacy",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        password: "legacy-password",
        useSecretStorage: true,
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.connectTo("conn-legacy");

    const persisted = store
      .getConnections()
      .find((connection) => connection.id === "conn-legacy");
    expect(persisted).toMatchObject({
      id: "conn-legacy",
      useSecretStorage: true,
    });
    expect(persisted?.password).toBeUndefined();

    await expect(store.getSecret("conn-legacy")).resolves.toContain(
      "legacy-password",
    );
  });

  it.each([
    {
      name: "password",
      config: {
        id: "hand-pg",
        name: "Hand pg",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        password: "hand-password",
      } as ConnectionConfig,
      expected: { password: "hand-password" },
    },
    {
      name: "API key",
      config: {
        id: "hand-es",
        name: "Hand es",
        type: "elasticsearch",
        endpoint: "https://cluster.example.com",
        apiKey: "hand-api-key",
      } as ConnectionConfig,
      expected: { apiKey: "hand-api-key" },
    },
    {
      name: "AWS credentials",
      config: {
        id: "hand-ddb",
        name: "Hand ddb",
        type: "dynamodb",
        awsRegion: "us-east-1",
        awsAccessKeyId: "hand-access",
        awsSecretAccessKey: "hand-secret",
        awsSessionToken: "hand-session",
      } as ConnectionConfig,
      expected: {
        awsAccessKeyId: "hand-access",
        awsSecretAccessKey: "hand-secret",
        awsSessionToken: "hand-session",
      },
    },
    {
      name: "credential URI",
      config: {
        id: "hand-redis",
        name: "Hand redis",
        type: "redis",
        connectionUri: "redis://user:hand-pass@localhost:6379",
      } as ConnectionConfig,
      expected: { connectionUri: "redis://user:hand-pass@localhost:6379" },
    },
    {
      name: "SSH password",
      config: {
        ...createSshPgConfig("hand-ssh"),
        password: "hand-password",
      } as ConnectionConfig,
      expected: {
        password: "hand-password",
        ssh: { password: "ssh-secret" },
      },
    },
  ])("connects with hand-written plaintext $name without moving it to Secret Storage", async ({
    config,
    expected,
  }) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    for (const useSecretStorage of [undefined, false]) {
      driverInstances.length = 0;
      const store = new FakeConnectionManagerStore();
      const stored: ConnectionConfig = { ...config, useSecretStorage };
      store.setConnections([structuredClone(stored)]);
      const writes = vi.spyOn(store, "storeSecret");
      const deletes = vi.spyOn(store, "deleteSecret");
      const createSshRuntime = vi.fn(async () => ({
        transport: {
          kind: "tcpForward" as const,
          localHost: "127.0.0.1" as const,
          localPort: 15432,
          remoteHost: "db.internal",
          remotePort: 5432,
        },
        verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
        dispose: vi.fn(async () => undefined),
      }));
      const manager = new ConnectionManager(
        createExtensionContextStub() as never,
        store,
        { createSshRuntime },
      );

      manager.getConnections();
      await (
        manager as unknown as {
          _migrateAllStoredConnectionSecrets(): Promise<void>;
        }
      )._migrateAllStoredConnectionSecrets();
      await manager.connectTo(config.id);

      expect(manager.isConnected(config.id)).toBe(true);
      expect(driverInstances[0]?.config).toMatchObject(expected);
      if (config.ssh) {
        expect(createSshRuntime).toHaveBeenCalledWith(
          expect.objectContaining({
            auth: { kind: "password", password: "ssh-secret" },
          }),
          expect.any(Object),
          { signal: expect.any(AbortSignal) },
        );
      }
      expect(store.getConnections()).toEqual([stored]);
      expect(writes).not.toHaveBeenCalled();
      expect(deletes).not.toHaveBeenCalled();
      await expect(store.getSecret(config.id)).resolves.toBeUndefined();
      await manager.dispose();
    }
  });

  it.each([
    {
      name: "pg password",
      config: {
        type: "pg",
        host: "db",
        database: "app",
        username: "u",
        password: "pg-secret",
      },
      expected: { password: "pg-secret" },
    },
    {
      name: "mongodb URI",
      config: {
        type: "mongodb",
        mongoConnectionMode: "uri",
        connectionUri: "mongodb://u:mongo-secret@db:27017/app",
      },
      expected: { connectionUri: "mongodb://u:mongo-secret@db:27017/app" },
    },
  ] as Array<{
    name: string;
    config: Partial<ConnectionConfig>;
    expected: Partial<ConnectionConfig>;
  }>)("uses settings or Secret Storage according to the $name storage flag", async ({
    config: partial,
    expected,
  }) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const { hasConnectionConfigSecrets } = await import(
      "../../src/extension/connectionSecrets"
    );
    const config = {
      ...partial,
      id: "toggle",
      name: "Toggle",
      useSecretStorage: false,
    } as ConnectionConfig;
    const store = new FakeConnectionManagerStore();
    store.setConnections([structuredClone(config)]);
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15432,
        remoteHost: "db.internal",
        remotePort: 5432,
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose: vi.fn(async () => undefined),
    }));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      { createSshRuntime },
    );
    const connectAndExpectSecrets = async () => {
      await manager.connectTo(config.id);
      expect(driverInstances.at(-1)?.config).toMatchObject(expected);
      if (config.ssh) {
        expect(createSshRuntime).toHaveBeenLastCalledWith(
          expect.objectContaining({
            auth: { kind: "password", password: "ssh-secret" },
          }),
          expect.any(Object),
          { signal: expect.any(AbortSignal) },
        );
      }
      await manager.disconnectFrom(config.id);
    };

    await connectAndExpectSecrets();
    await expect(store.getSecret(config.id)).resolves.toBeUndefined();

    await manager.saveConnection({ ...config, useSecretStorage: true });
    expect(store.getConnections()[0].useSecretStorage).toBe(true);
    expect(hasConnectionConfigSecrets(store.getConnections()[0])).toBe(false);
    expect(await store.getSecret(config.id)).toBeDefined();
    await connectAndExpectSecrets();

    await manager.saveConnection(config);
    expect(store.getConnections()).toEqual([
      config.type === "dynamodb"
        ? {
            ...config,
            awsCredentialMode: "static",
            awsSessionTokenRequired: true,
          }
        : config,
    ]);
    await expect(store.getSecret(config.id)).resolves.toBeDefined();
    await connectAndExpectSecrets();
    await manager.dispose();
  });

  it("connects a flagless profile without secrets when Secret Storage is unavailable", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const config: ConnectionConfig = {
      id: "flagless-locked",
      name: "Flagless",
      type: "pg",
      host: "localhost",
      database: "app",
      username: "postgres",
    };
    const store = new FakeConnectionManagerStore();
    store.setConnections([structuredClone(config)]);
    vi.spyOn(store, "getSecret").mockRejectedValue(new Error("locked"));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.connectTo(config.id);

    expect(manager.isConnected(config.id)).toBe(true);
    expect(
      (driverInstances.at(-1)?.config as ConnectionConfig).password,
    ).toBeUndefined();
    await manager.dispose();
  });

  it("keeps hand-written plaintext secrets when another connection is saved", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const handWritten: ConnectionConfig[] = [
      {
        id: "hand-tls",
        name: "Hand TLS",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        tls: {
          mode: "mutualTls",
          certFilePath: "/tmp/client.crt",
          keyFilePath: "/tmp/client.key",
          keyPassphrase: "hand-tls-passphrase",
        },
        useSecretStorage: false,
      } as ConnectionConfig,
      {
        ...createSshPgConfig("hand-ssh-key"),
        ssh: {
          host: "bastion.example.com",
          port: 22,
          username: "tunnel",
          authMethod: "privateKey",
          hostVerificationMode: "manual",
          privateKey: "hand-private-key",
          passphrase: "hand-passphrase",
          hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
        },
      },
    ];
    const store = new FakeConnectionManagerStore();
    store.setConnections(structuredClone(handWritten));
    const writes = vi.spyOn(store, "storeSecret");
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    manager.getConnections();
    await (
      manager as unknown as {
        _migrateAllStoredConnectionSecrets(): Promise<void>;
      }
    )._migrateAllStoredConnectionSecrets();
    await manager.saveConnection({
      id: "other",
      name: "Other",
      type: "pg",
      host: "localhost",
      database: "app",
      username: "postgres",
      password: "other-password",
      useSecretStorage: true,
    });

    expect(store.getConnections().slice(0, 2)).toEqual(handWritten);
    expect(writes).toHaveBeenCalledOnce();
    expect(writes).toHaveBeenCalledWith("other", expect.any(String));
    expect(JSON.parse((await store.getSecret("other")) ?? "{}")).toMatchObject({
      password: "other-password",
    });
    await expect(store.getSecret("hand-tls")).resolves.toBeUndefined();
    await expect(store.getSecret("hand-ssh-key")).resolves.toBeUndefined();
    await manager.dispose();
  });

  it.each([
    "/",
  ])("rejects ambiguous URI credentials with %j before saving", async (delimiter) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    for (const useSecretStorage of [undefined, false, true]) {
      for (const field of [
        "connectionUri",
        "uri",
        "endpoint",
        "awsEndpoint",
      ] as const) {
        await expect(
          manager.saveConnection({
            id: "ambiguous",
            name: "Ambiguous",
            type: "mongodb",
            host: "host",
            [field]: `mongodb://user:pa${delimiter}ss@host/db`,
            useSecretStorage,
          }),
        ).rejects.toThrow("Ambiguous URI credentials");
      }
    }
    expect(store.getConnections()).toEqual([]);
    await expect(store.getSecret("ambiguous")).resolves.toBeUndefined();
  });

  it("saves complete Redis URI credentials only in Secret Storage and preserves them on resave", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    const connectionUri = "redis://user:p@ss@host:6379/0";
    await manager.saveConnection({
      id: "redis-uri",
      name: "Redis",
      type: "redis",
      connectionUri,
      useSecretStorage: true,
    });
    const persisted = store.getConnections()[0];
    expect(persisted.connectionUri).toBe("redis://host:6379/0");
    expect(persisted.useSecretStorage).toBe(true);
    await manager.saveConnection(persisted);
    expect(
      JSON.parse((await store.getSecret("redis-uri")) ?? "{}"),
    ).toMatchObject({
      connectionUri,
    });
    await manager.connectTo("redis-uri");
    expect(driverInstances[0]?.config).toMatchObject({ connectionUri });
  });

  it("redacts plaintext API key from persisted config when saving to Secret Storage", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.saveConnection({
      id: "conn-es-legacy",
      name: "Legacy Elasticsearch",
      type: "elasticsearch",
      endpoint: "https://cluster.example.com",
      apiKey: "plaintext-key",
      useSecretStorage: true,
    });

    const persisted = store
      .getConnections()
      .find((connection) => connection.id === "conn-es-legacy");
    expect(persisted).toMatchObject({
      id: "conn-es-legacy",
      useSecretStorage: true,
    });
    expect(persisted?.apiKey).toBeUndefined();

    await expect(store.getSecret("conn-es-legacy")).resolves.toContain(
      "plaintext-key",
    );
  });

  it("redacts credential-bearing Elasticsearch endpoint in persisted config and hydrates it before connect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.saveConnection({
      id: "conn-es-endpoint-uri",
      name: "Elastic With Endpoint Secret",
      type: "elasticsearch",
      endpoint: "https://elastic-user:elastic-pass@cluster.example.com",
      useSecretStorage: true,
    });

    const persisted = store
      .getConnections()
      .find((connection) => connection.id === "conn-es-endpoint-uri");
    expect(persisted).toMatchObject({
      id: "conn-es-endpoint-uri",
      useSecretStorage: true,
      endpoint: "https://cluster.example.com",
    });

    const secret = await store.getSecret("conn-es-endpoint-uri");
    expect(secret).toContain(
      "https://elastic-user:elastic-pass@cluster.example.com",
    );

    await manager.connectTo("conn-es-endpoint-uri");
    expect(driverInstances[0]?.config).toMatchObject({
      id: "conn-es-endpoint-uri",
      endpoint: "https://elastic-user:elastic-pass@cluster.example.com",
    });
  });

  it("redacts credential-bearing Mongo URI in persisted config and hydrates before connect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.saveConnection({
      id: "conn-mongo-uri",
      name: "Mongo With URI Secret",
      type: "mongodb",
      uri: "mongodb://db-user:db-pass@localhost:27017/app",
      useSecretStorage: true,
    });

    const persisted = store
      .getConnections()
      .find((connection) => connection.id === "conn-mongo-uri");
    expect(persisted).toMatchObject({
      id: "conn-mongo-uri",
      useSecretStorage: true,
      uri: "mongodb://localhost:27017/app",
    });

    const secret = await store.getSecret("conn-mongo-uri");
    expect(secret).toContain("mongodb://db-user:db-pass@localhost:27017/app");

    await manager.connectTo("conn-mongo-uri");
    expect(driverInstances[0]?.config).toMatchObject({
      id: "conn-mongo-uri",
      uri: "mongodb://db-user:db-pass@localhost:27017/app",
    });
  });

  it("stores SSH private key credentials in Secret Storage and hydrates them before connect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15435,
        remoteHost: "db.internal",
        remotePort: 5432,
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose: vi.fn(async () => undefined),
    }));

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      { createSshRuntime },
    );

    await manager.saveConnection({
      id: "conn-ssh-pg",
      name: "PG over SSH",
      type: "pg",
      host: "db.internal",
      database: "app",
      username: "postgres",
      ssh: {
        host: "bastion.example.com",
        port: 22,
        username: "tunnel",
        authMethod: "privateKey",
        privateKey:
          "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
        passphrase: "key-passphrase",
        hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      },
      useSecretStorage: true,
    });

    const persisted = store
      .getConnections()
      .find((connection) => connection.id === "conn-ssh-pg");
    expect(persisted).toMatchObject({
      id: "conn-ssh-pg",
      ssh: {
        host: "bastion.example.com",
        port: 22,
        username: "tunnel",
        authMethod: "privateKey",
        hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      },
      useSecretStorage: true,
    });
    expect(persisted?.ssh?.privateKey).toBeUndefined();
    expect(persisted?.ssh?.passphrase).toBeUndefined();

    expect(
      JSON.parse((await store.getSecret("conn-ssh-pg")) ?? "{}"),
    ).toMatchObject({
      sshPrivateKey:
        "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
      sshPassphrase: "key-passphrase",
    });

    await manager.connectTo("conn-ssh-pg");
    expect(createSshRuntime).toHaveBeenCalledTimes(1);
    expect(driverInstances[0]?.config).toMatchObject({
      id: "conn-ssh-pg",
      ssh: {
        privateKey:
          "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
        passphrase: "key-passphrase",
      },
    });
  });

  it.each([
    ["host", "db.internal"],
    ["connectionUri", "2001:db8::12"],
  ] as const)("keeps Mongo TLS identity transient during connectTo: %s %s", async (source, hostname) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const authority = hostname.includes(":") ? `[${hostname}]` : hostname;
    const config: ConnectionConfig = {
      ...createSshPgConfig("mongo-ssh-identity"),
      type: "mongodb",
      port: 27018,
      host: source === "host" ? hostname : "ignored.internal",
      ...(source === "host"
        ? {}
        : { [source]: `mongodb://${authority}:27018/app?retryWrites=true` }),
      tls: {
        mode: "requireVerifyFull",
        serverNameOverride: "certificate.internal",
      },
    };
    const dispose = vi.fn(async () => undefined);
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15432,
        remoteHost: hostname,
        remotePort: 27018,
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose,
    }));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      { createSshRuntime },
    );
    try {
      await manager.saveConnection(config);
      const persisted = store.getConnections();
      await manager.connectTo(config.id);
      expect(createSshRuntime).toHaveBeenCalledWith(
        expect.anything(),
        {
          kind: "tcpForward",
          remoteHost: hostname,
          remotePort: 27018,
        },
        { signal: expect.any(AbortSignal) },
      );
      expect(driverInstances[0]?.config).toMatchObject({
        host: "127.0.0.1",
        port: 15432,
        directConnection: true,
        tls: config.tls,
        runtimeOverrides: { tlsServername: hostname },
        ...(source === "host"
          ? {}
          : { [source]: "mongodb://127.0.0.1:15432/app?retryWrites=true" }),
      });
      expect(store.getConnections()).toEqual(persisted);
    } finally {
      await manager.dispose();
      expect(dispose).toHaveBeenCalledTimes(1);
    }
  });

  it.each([
    { type: "elasticsearch", endpoint: "https://db.internal", remotePort: 443 },
    {
      type: "dynamodb",
      endpoint: "http://[2001:db8::12]:8080",
      remotePort: 8080,
    },
  ] as const)("routes $type SSH to the URL port for $endpoint", async ({
    type,
    endpoint,
    remotePort,
  }) => {
    const remoteHost = endpoint.includes("[") ? "2001:db8::12" : "db.internal";
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const dispose = vi.fn(async () => undefined);
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15432,
        remoteHost,
        remotePort: Number(remotePort),
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose,
    }));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
      { createSshRuntime },
    );
    try {
      const result = await manager.testConnection({
        ...createSshPgConfig("ssh-http-routing"),
        type,
        endpoint,
        awsRegion: "us-east-1",
        ...(type === "dynamodb"
          ? { awsAccessKeyId: "test-access", awsSecretAccessKey: "test-secret" }
          : {}),
        tls: {
          mode:
            type === "elasticsearch" && endpoint.startsWith("https:")
              ? "requireVerifyFull"
              : "disabled",
        },
      });
      expect(result).toEqual({ success: true });
      expect(createSshRuntime).toHaveBeenCalledWith(
        expect.anything(),
        {
          kind: "tcpForward",
          remoteHost,
          remotePort,
        },
        { signal: expect.any(AbortSignal) },
      );
      expect(driverInstances[0]?.config).toMatchObject({
        ...(type === "dynamodb"
          ? {
              endpoint,
              runtimeOverrides: {
                dynamoDBSshEndpoint: {
                  request: { remoteHost, remotePort },
                },
                transport: { localHost: "127.0.0.1", localPort: 15432 },
              },
            }
          : {
              endpoint: `${endpoint.startsWith("https:") ? "https" : "http"}://127.0.0.1:15432/`,
              runtimeOverrides: { tlsServername: remoteHost },
            }),
      });
      expect(dispose).toHaveBeenCalledOnce();
    } finally {
      await manager.dispose();
    }
  });

  it.each([
    ["elasticsearch", "endpoint"],
    ["dynamodb", "awsEndpoint"],
  ] as const)("keeps IPv6 URL and TLS identity transient during connectTo: %s %s", async (type, source) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const endpoint = "https://[2001:db8::12]:8443/service?keep=true";
    const config: ConnectionConfig = {
      ...createSshPgConfig("http-ipv6-identity"),
      type,
      [source]: endpoint,
      awsRegion: "us-east-1",
      ...(type === "dynamodb"
        ? { awsAccessKeyId: "test-access", awsSecretAccessKey: "test-secret" }
        : {}),
      tls: {
        mode: type === "elasticsearch" ? "requireVerifyFull" : "disabled",
      },
    };
    const dispose = vi.fn(async () => undefined);
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15432,
        remoteHost: "2001:db8::12",
        remotePort: 8443,
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose,
    }));
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      { createSshRuntime },
    );
    try {
      await manager.saveConnection(config);
      const persisted = store.getConnections();
      await manager.connectTo(config.id);
      expect(createSshRuntime).toHaveBeenCalledWith(
        expect.anything(),
        { kind: "tcpForward", remoteHost: "2001:db8::12", remotePort: 8443 },
        { signal: expect.any(AbortSignal) },
      );
      expect(driverInstances[0]?.config).toMatchObject({
        tls: config.tls,
        ...(type === "dynamodb"
          ? {
              [source]: endpoint,
              runtimeOverrides: {
                dynamoDBSshEndpoint: {
                  request: { remoteHost: "2001:db8::12", remotePort: 8443 },
                },
              },
            }
          : {
              [source]: "https://127.0.0.1:15432/service?keep=true",
              runtimeOverrides: { tlsServername: "2001:db8::12" },
            }),
      });
      expect(config[source]).toBe(endpoint);
      expect(store.getConnections()).toEqual(persisted);
    } finally {
      await manager.dispose();
      expect(dispose).toHaveBeenCalledOnce();
    }
  });

  it.each([
    22,
  ])("rewrites SSH-enabled test connections with port %s to a local forward and disposes the runtime in finally", async (port) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const dispose = vi.fn(async () => undefined);
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15432,
        remoteHost: "db.internal",
        remotePort: 5432,
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose,
    }));

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
      { createSshRuntime },
    );

    const { id: _connectionId, ...connectionToTest } =
      createSshPgConfig("conn-test-ssh");
    connectionToTest.ssh = { ...connectionToTest.ssh, port };

    const result = await manager.testConnection(connectionToTest);

    expect(result).toEqual({ success: true });
    expect(createSshRuntime).toHaveBeenCalledTimes(1);
    expect(createSshRuntime).toHaveBeenCalledWith(
      expect.objectContaining({ port: port ?? 22 }),
      expect.objectContaining({ remoteHost: "db.internal", remotePort: 5432 }),
      { signal: expect.any(AbortSignal) },
    );
    expect(driverInstances[0]?.config).toMatchObject({
      host: "127.0.0.1",
      port: 15432,
      runtimeOverrides: {
        transport: {
          kind: "tcpForward",
          localHost: "127.0.0.1",
          localPort: 15432,
          remoteHost: "db.internal",
          remotePort: 5432,
        },
        tlsServername: "db.internal",
      },
    });
    expect(driverInstances[0]?.disconnectCalls).toBe(1);
    expect(dispose).toHaveBeenCalledTimes(1);
  });

  it("keeps SSH runtime alive for active connections and disposes it on disconnect", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([createSshPgConfig("conn-ssh-active")]);

    const dispose = vi.fn(async () => undefined);
    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15433,
        remoteHost: "db.internal",
        remotePort: 5432,
      },
      verifiedFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      dispose,
    }));

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      { createSshRuntime },
    );

    await manager.connectTo("conn-ssh-active");

    expect(createSshRuntime).toHaveBeenCalledTimes(1);
    expect(driverInstances[0]?.config).toMatchObject({
      id: "conn-ssh-active",
      host: "127.0.0.1",
      port: 15433,
      runtimeOverrides: {
        tlsServername: "db.internal",
      },
    });
    expect(dispose).not.toHaveBeenCalled();

    await manager.disconnectFrom("conn-ssh-active");

    expect(driverInstances[0]?.disconnectCalls).toBeGreaterThanOrEqual(1);
    expect(dispose).toHaveBeenCalledTimes(1);
  });

  it("pins the learned SSH fingerprint after the first successful trust-on-first-use connection", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        ...createSshPgConfig("conn-ssh-tofu"),
        ssh: {
          ...createSshPgConfig("conn-ssh-tofu").ssh,
          hostVerificationMode: "trustOnFirstUse",
          hostFingerprintSha256: undefined,
        },
      },
    ]);

    const createSshRuntime = vi.fn(async () => ({
      transport: {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 15436,
        remoteHost: "db.internal",
        remotePort: 5432,
      },
      verifiedFingerprintSha256: `${SSH_HOST_FINGERPRINT_SHA256}=`,
      dispose: vi.fn(async () => undefined),
    }));

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      { createSshRuntime },
    );

    await manager.connectTo("conn-ssh-tofu");

    expect(createSshRuntime).toHaveBeenCalledWith(
      {
        host: "bastion.example.com",
        port: 22,
        username: "tunnel",
        hostVerificationMode: "trustOnFirstUse",
        fingerprintSha256: undefined,
        readyTimeoutMs: 15_000,
        auth: {
          kind: "password",
          password: "ssh-secret",
        },
      },
      {
        kind: "tcpForward",
        remoteHost: "db.internal",
        remotePort: 5432,
      },
      { signal: expect.any(AbortSignal) },
    );

    expect(
      store
        .getConnections()
        .find((connection) => connection.id === "conn-ssh-tofu")?.ssh
        ?.hostFingerprintSha256,
    ).toBe(`${SSH_HOST_FINGERPRINT_SHA256}=`);
  });

  describe("SSH TOFU pin lifecycle", () => {
    function setup() {
      const config = createSshPgConfig("ssh-tofu-lifecycle");
      config.ssh = {
        ...config.ssh,
        hostVerificationMode: "trustOnFirstUse",
        hostFingerprintSha256: undefined,
      };
      const store = new FakeConnectionManagerStore();
      store.setConnections([config]);
      const fingerprint = `${SSH_HOST_FINGERPRINT_SHA256}=`;
      const dispose = vi.fn(async () => undefined);
      const runtime = () => ({
        transport: {
          kind: "tcpForward" as const,
          localHost: "127.0.0.1" as const,
          localPort: 15436,
          remoteHost: "db.internal",
          remotePort: 5432,
        },
        verifiedFingerprintSha256: fingerprint,
        dispose,
      });
      const createSshRuntime = vi.fn(async () => runtime());
      return { config, store, fingerprint, dispose, runtime, createSshRuntime };
    }

    it.each([
      true,
    ])("reconnects with a legacy padded pin and rejects a changed key during setup (changed: %s)", async (changedKey) => {
      const { ConnectionManager } = await import(
        "../../src/extension/connectionManager"
      );
      const { config, store, fingerprint, dispose, createSshRuntime } = setup();
      config.ssh = { ...config.ssh, hostFingerprintSha256: fingerprint };
      store.setConnections([config]);
      let changeDuringSetup = changedKey;
      createSshRuntime.mockImplementation(async () => {
        if (changeDuringSetup) {
          changeDuringSetup = false;
          const current = store.getConnections()[0];
          store.setConnections([
            {
              ...current,
              ssh: {
                ...current.ssh,
                hostFingerprintSha256: `${OTHER_SSH_HOST_FINGERPRINT_SHA256}=`,
              },
            },
          ]);
        }
        return {
          transport: {
            kind: "tcpForward" as const,
            localHost: "127.0.0.1" as const,
            localPort: 15436,
            remoteHost: "db.internal",
            remotePort: 5432,
          },
          verifiedFingerprintSha256: fingerprint.replace(/=+$/, ""),
          dispose,
        };
      });
      const manager = new ConnectionManager(
        createExtensionContextStub() as never,
        store,
        { createSshRuntime },
      );
      try {
        if (changedKey) {
          await expect(manager.connectTo(config.id)).rejects.toThrow(
            /SSH.*changed/,
          );
          expect(manager.isConnected(config.id)).toBe(false);
          expect(dispose).toHaveBeenCalledOnce();
        } else {
          await manager.connectTo(config.id);
          expect(manager.isConnected(config.id)).toBe(true);
          await manager.disconnectFrom(config.id);
          await manager.connectTo(config.id);
          expect(manager.isConnected(config.id)).toBe(true);
          expect(store.getConnections()[0].ssh?.hostFingerprintSha256).toBe(
            fingerprint,
          );
        }
      } finally {
        await manager.dispose();
      }
    });

    it("does not pin test connections or mutate the submitted config", async () => {
      const { ConnectionManager } = await import(
        "../../src/extension/connectionManager"
      );
      const { config, store, dispose, createSshRuntime } = setup();
      const manager = new ConnectionManager(
        createExtensionContextStub() as never,
        store,
        { createSshRuntime },
      );
      const mutate = vi.spyOn(store, "mutateConnections");
      try {
        await expect(manager.testConnection(config)).resolves.toEqual({
          success: true,
        });
        expect(mutate).not.toHaveBeenCalled();
        expect(
          store.getConnections()[0].ssh?.hostFingerprintSha256,
        ).toBeUndefined();
        expect(config.ssh?.hostFingerprintSha256).toBeUndefined();
        expect(dispose).toHaveBeenCalledOnce();
      } finally {
        await manager.dispose();
      }
    });

    it("does not pin when the SSH handshake fails", async () => {
      const { ConnectionManager } = await import(
        "../../src/extension/connectionManager"
      );
      const { config, store, createSshRuntime } = setup();
      const failure = new Error("SSH authentication failed");
      createSshRuntime.mockRejectedValueOnce(failure);
      const manager = new ConnectionManager(
        createExtensionContextStub() as never,
        store,
        { createSshRuntime },
      );
      try {
        await expect(manager.connectTo(config.id)).rejects.toBe(failure);
        expect(
          store.getConnections()[0].ssh?.hostFingerprintSha256,
        ).toBeUndefined();
        expect(driverInstances).toHaveLength(0);
      } finally {
        await manager.dispose();
      }
    });
  });

  it("does not overwrite a newer saveConnection while background secret migration is in-flight", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-race-save",
        name: "Legacy",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
        password: "legacy-password",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    manager.getConnections();
    await Promise.resolve();

    await manager.saveConnection({
      id: "conn-race-save",
      name: "Updated",
      type: "pg",
      host: "localhost",
      database: "app",
      username: "postgres",
      password: "new-password",
      useSecretStorage: true,
    });

    await (
      manager as unknown as {
        _pendingSecretMigration: Promise<void> | null;
      }
    )._pendingSecretMigration;

    const persisted = store
      .getConnections()
      .find((connection) => connection.id === "conn-race-save");
    expect(persisted?.name).toBe("Updated");
    expect(persisted?.useSecretStorage).toBe(true);
    await expect(store.getSecret("conn-race-save")).resolves.toContain(
      "new-password",
    );
  });

  it("disposes active drivers and rejects future manager operations", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        host: "localhost",
        database: "app",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.connectTo("conn-1");
    await manager.dispose();

    expect(manager.isConnected("conn-1")).toBe(false);
    await expect(manager.connectTo("conn-1")).rejects.toThrow(/disposed/i);
    expect(driverInstances[0]?.disconnectCalls).toBe(1);
  });

  it("loads the baseline database and leaves other databases catalog-only until expanded", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    driverBehaviors.set("conn-1", {
      listDatabases: [
        { name: "app_db", schemas: [] },
        { name: "archive_db", schemas: [] },
      ],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }, { name: "audit" }],
        archive_db: [{ name: "public" }],
      },
      listObjectsByScope: {
        "app_db.public": [
          { schema: "public", name: "users", type: "table" },
          { schema: "public", name: "active_users", type: "view" },
          {
            schema: "public",
            name: "daily_users",
            type: "materializedView",
          },
          { schema: "public", name: "rebuild_cache", type: "procedure" },
          { schema: "public", name: "users_id_seq", type: "sequence" },
          { schema: "public", name: "user_status", type: "type" },
        ],
        "app_db.audit": [
          { schema: "audit", name: "event_feed", type: "table" },
        ],
        "archive_db.public": [
          { schema: "public", name: "users_archive", type: "table" },
          { schema: "public", name: "summarize_archive", type: "function" },
        ],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "app_db.public.active_users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "app_db.public.daily_users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "app_db.audit.event_feed": [
          {
            name: "event_id",
            type: "bigint",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "archive_db.public.users_archive": [
          {
            name: "archived_id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    const snapshot = await manager.getSchemaSnapshotAsync("conn-1");
    const schema = await manager.getSchemaAsync("conn-1");

    expect(snapshot).toEqual(
      expect.objectContaining({
        databases: expect.arrayContaining([
          expect.objectContaining({
            name: "app_db",
            schemas: expect.arrayContaining([
              expect.objectContaining({
                name: "public",
                objects: expect.arrayContaining([
                  expect.objectContaining({
                    name: "users",
                    type: "table",
                    columns: [{ name: "id", type: "int" }],
                  }),
                ]),
              }),
            ]),
          }),
          expect.objectContaining({
            name: "archive_db",
            schemas: [],
          }),
        ]),
      }),
    );

    expect(schema).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          database: "app_db",
          schema: "public",
          object: "users",
          columns: [{ name: "id", type: "int" }],
        }),
        expect.objectContaining({
          database: "app_db",
          schema: "public",
          object: "daily_users",
          type: "materializedView",
          columns: [{ name: "id", type: "int" }],
        }),
        expect.objectContaining({
          database: "app_db",
          schema: "public",
          object: "users_id_seq",
          type: "sequence",
          columns: [],
        }),
        expect.objectContaining({
          database: "app_db",
          schema: "public",
          object: "user_status",
          type: "type",
          columns: [],
        }),
      ]),
    );
    expect(schema).toHaveLength(7);

    expect(driverInstances[0]?.describeTableCalls.slice().sort()).toEqual([
      "app_db.audit.event_feed",
      "app_db.public.active_users",
      "app_db.public.daily_users",
      "app_db.public.users",
    ]);
  });

  it("filters schema objects by driver entity manifest kinds", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    driverBehaviors.set("conn-manifest", {
      entityManifest: {
        dbObjectKinds: ["table", "view", "function", "procedure"],
        tableSections: {
          columns: "supported",
          constraints: "supported",
          indexes: "supported",
          triggers: "supported",
        },
      },
      listDatabases: [{ name: "app_db", schemas: [] }],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }],
      },
      listObjectsByScope: {
        "app_db.public": [
          { schema: "public", name: "users", type: "table" },
          { schema: "public", name: "active_users", type: "view" },
          {
            schema: "public",
            name: "daily_users",
            type: "materializedView",
          },
          { schema: "public", name: "users_id_seq", type: "sequence" },
          { schema: "public", name: "user_status", type: "type" },
        ],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "app_db.public.active_users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-manifest",
        name: "Manifested",
        type: "mysql",
        database: "app_db",
        host: "localhost",
        username: "root",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-manifest");

    const schema = await manager.getSchemaAsync("conn-manifest");
    expect(schema.map((entry) => entry.type)).toEqual(["table", "view"]);
    expect(schema.find((entry) => entry.object === "daily_users")).toBeFalsy();
    expect(schema.find((entry) => entry.object === "users_id_seq")).toBeFalsy();
    expect(schema.find((entry) => entry.object === "user_status")).toBeFalsy();
  });

  describe("schema discovery failures", () => {
    const databaseScope = { kind: "database", database: "app_db" } as const;
    const schemaScope = {
      kind: "schema",
      database: "app_db",
      schema: "public",
    } as const;
    const column: ColumnMeta = {
      name: "id",
      type: "int",
      nullable: false,
      isPrimaryKey: true,
      isForeignKey: false,
    };

    async function createManager(
      behavior: DriverBehavior,
      config?: ConnectionConfig,
      preload = true,
    ) {
      const { ConnectionManager } = await import(
        "../../src/extension/connectionManager"
      );
      driverBehaviors.set("discovery", behavior);
      const store = new FakeConnectionManagerStore();
      store.setConnections([
        config ?? {
          id: "discovery",
          name: "Discovery",
          type: "pg",
          database: "app_db",
          host: "localhost",
          username: "postgres",
        },
      ]);
      const manager = new ConnectionManager(
        createExtensionContextStub() as never,
        store,
      );
      await manager.connectTo("discovery");
      if (preload) await manager.getSchemaSnapshotAsync("discovery");
      return manager;
    }

    function discoveryBehavior(
      fails: (method: string) => boolean,
    ): DriverBehavior {
      const check = (method: string) => {
        if (fails(method)) throw new Error(`permission denied: ${method}`);
      };
      return {
        listDatabasesImpl: vi.fn(() => {
          check("listDatabases");
          return [{ name: "app_db", schemas: [] }];
        }),
        listSchemasImpl: vi.fn(() => {
          check("listSchemas");
          return [{ name: "public" }];
        }),
        listObjectsImpl: vi.fn(() => {
          check("listObjects");
          return [{ name: "users", schema: "public", type: "table" as const }];
        }),
        describeTableImpl: vi.fn(() => {
          check("describeTable");
          return [column];
        }),
      };
    }

    it("publishes names to the tree while completion waits for shared column discovery", async () => {
      const behavior = discoveryBehavior(() => false);
      const started = createDeferred<void>();
      const columns = createDeferred<ColumnMeta[]>();
      behavior.describeTableImpl = vi.fn(() => {
        started.resolve();
        return columns.promise;
      });
      const manager = await createManager(behavior, undefined, false);
      manager.ensureSchemaSnapshotLoading("discovery");
      await waitForSchemaCondition(
        manager,
        "discovery",
        () =>
          manager.getSchemaSnapshotState("discovery", databaseScope).status ===
          "loaded",
      );
      expect(behavior.listObjectsImpl).not.toHaveBeenCalled();
      manager.ensureSchemaScopeLoading("discovery", schemaScope);
      await started.promise;
      const completion = manager.getSchemaAsync("discovery");
      expect(
        manager.getSchemaSnapshotState("discovery", schemaScope),
      ).toMatchObject({
        status: "loading",
        isPartial: true,
        snapshot: {
          databases: [{ schemas: [{ objects: [{ name: "users" }] }] }],
        },
      });
      expect(manager.getSchema("discovery")).toEqual([]);
      columns.resolve([column]);
      expect(await completion).toMatchObject([
        { object: "users", columns: [{ name: "id" }] },
      ]);
      const snapshot = manager.getSchemaSnapshot("discovery");
      const scoped = manager.getSchemaSnapshotState("discovery", schemaScope);
      const columnsInTree =
        scoped.snapshot.databases[0].schemas[0].objects[0].columns;
      expect(manager.getSchemaSnapshot("discovery")).toBe(snapshot);
      expect(manager.getSchema("discovery")[0].columns).toBe(columnsInTree);
      expect(() => {
        columnsInTree[0].name = "changed";
      }).toThrow();
      expect(() => snapshot.databases.pop()).toThrow();
      expect(behavior.describeTableImpl).toHaveBeenCalledTimes(1);
      await manager.dispose();
    });

    it("keeps the previous columns through refresh and ignores a late preview from a superseded generation", async () => {
      const behavior = discoveryBehavior(() => false);
      const manager = await createManager(behavior);
      const stale = createDeferred<TableInfo[]>();
      const started = createDeferred<void>();
      behavior.listObjectsImpl = () => {
        started.resolve();
        return stale.promise;
      };
      manager.refreshSchemaCache("discovery");
      const old = manager.getSchemaAsync("discovery");
      await started.promise;
      const describe = createDeferred<ColumnMeta[]>();
      const describing = createDeferred<void>();
      behavior.listObjectsImpl = () => [
        { name: "accounts", type: "table", schema: "public" },
      ];
      behavior.describeTableImpl = () => {
        describing.resolve();
        return describe.promise;
      };
      manager.refreshSchemaCache("discovery");
      const current = manager.getSchemaAsync("discovery");
      await describing.promise;
      stale.resolve([{ name: "stale", type: "view", schema: "public" }]);
      describe.resolve([{ ...column, name: "account_id" }]);
      expect(manager.getSchema("discovery")).toMatchObject([
        { object: "users", columns: [{ name: "id" }] },
      ]);
      await old;
      expect(await current).toMatchObject([
        { object: "accounts", columns: [{ name: "account_id" }] },
      ]);
      await manager.dispose();
    });

    it.each([
      "listDatabases",
      "describeTable",
    ])("surfaces initial %s rejection at its scope and explicitly retries to recovery", async (method) => {
      let denied = true;
      const behavior = discoveryBehavior((name) => denied && name === method);
      const manager = await createManager(behavior);
      const scope =
        method === "listDatabases"
          ? ({ kind: "connectionRoot" } as const)
          : method === "listSchemas"
            ? databaseScope
            : schemaScope;
      expect(manager.getSchemaSnapshotState("discovery", scope)).toMatchObject({
        status: "error",
        error: expect.stringContaining(`permission denied: ${method}`),
      });
      expect(manager.getSchemaSnapshotState("discovery").status).toBe("error");
      const listDatabases = behavior.listDatabasesImpl;
      if (!listDatabases) throw new Error("The behavior has no listDatabases.");
      const calls = vi.mocked(listDatabases).mock.calls.length;
      manager.ensureSchemaSnapshotLoading("discovery");
      manager.ensureSchemaScopeLoading("discovery", scope);
      await Promise.resolve();
      expect(vi.mocked(listDatabases).mock.calls).toHaveLength(calls);
      expect(manager.getSchemaSnapshotState("discovery", scope).status).toBe(
        "error",
      );

      denied = false;
      await manager.getSchemaSnapshotAsync("discovery");
      expect(manager.getSchemaSnapshotState("discovery")).toMatchObject({
        status: "loaded",
        isPartial: false,
      });
      expect(manager.getSchemaSnapshotState("discovery").error).toBeUndefined();
      expect(manager.getSchema("discovery")[0]?.columns).toEqual([
        { name: "id", type: "int" },
      ]);
      await manager.dispose();
    });

    it.each([
      "listObjects",
    ])("retains usable cached data across a %s refresh rejection and removes it on genuine empty recovery", async (method) => {
      let denied = false;
      const behavior = discoveryBehavior((name) => denied && name === method);
      const manager = await createManager(behavior);
      const cached = manager.getSchema("discovery");
      denied = true;
      manager.refreshSchemaCache("discovery");
      await vi.waitFor(() =>
        expect(manager.getSchemaSnapshotState("discovery").status).toBe(
          "error",
        ),
      );
      expect(manager.getSchemaSnapshotState("discovery").isPartial).toBe(true);
      expect(manager.getSchema("discovery")).toEqual(cached);

      denied = false;
      behavior.listObjectsImpl = vi.fn(() => []);
      manager.refreshSchemaCache("discovery");
      await manager.getSchemaSnapshotAsync("discovery");
      expect(manager.getSchemaSnapshotState("discovery")).toMatchObject({
        status: "loaded",
        isPartial: false,
      });
      expect(
        manager.getSchemaSnapshotState("discovery", schemaScope).status,
      ).toBe("loaded");
      expect(manager.getSchema("discovery")).toEqual([]);
      await manager.dispose();
    });

    it.each([
      "listSchemas",
    ])("reports lazy %s rejection without losing the baseline and recovers on refresh", async (method) => {
      let denied = true;
      const lazyDatabase = { kind: "database", database: "archive" } as const;
      const lazySchema = {
        kind: "schema",
        database: "archive",
        schema: "audit",
      } as const;
      const behavior = discoveryBehavior(() => false);
      behavior.listDatabases = [
        { name: "app_db", schemas: [] },
        { name: "archive", schemas: [] },
      ];
      delete behavior.listDatabasesImpl;
      behavior.listSchemasImpl = (database) => {
        if (database === "archive" && denied && method === "listSchemas")
          throw new Error("permission denied");
        return database === "archive"
          ? [{ name: "audit" }, { name: "other" }]
          : [{ name: "public" }];
      };
      behavior.listObjectsImpl = (database, schema) => {
        if (database === "archive" && denied && method === "listObjects")
          throw new Error("permission denied");
        return [{ name: "users", schema, type: "table" }];
      };
      behavior.describeTableImpl = (database) => {
        if (database === "archive" && denied && method === "describeTable")
          throw new Error("permission denied");
        return [column];
      };
      const manager = await createManager(behavior);
      manager.ensureSchemaScopeLoading("discovery", lazyDatabase);
      await vi.waitFor(() =>
        expect(
          manager.getSchemaSnapshotState("discovery", lazyDatabase).status,
        ).toBe(method === "listSchemas" ? "error" : "loaded"),
      );
      if (method !== "listSchemas") {
        manager.ensureSchemaScopeLoading("discovery", lazySchema);
        await vi.waitFor(() =>
          expect(
            manager.getSchemaSnapshotState("discovery", lazySchema).status,
          ).toBe("error"),
        );
      }
      expect(manager.getSchemaSnapshotState("discovery")).toMatchObject({
        status: "error",
        isPartial: true,
      });
      expect(
        manager.getSchemaSnapshotState("discovery", schemaScope).status,
      ).toBe("loaded");
      denied = false;
      manager.refreshSchemaCache("discovery");
      await vi.waitFor(() =>
        expect(
          manager.getSchemaSnapshotState(
            "discovery",
            method === "listSchemas" ? lazyDatabase : lazySchema,
          ).status,
        ).toBe("loaded"),
      );
      expect(manager.getSchemaSnapshotState("discovery").error).toBeUndefined();
      await manager.dispose();
    });
  });

  it("refreshes cached schema metadata after a manual refresh request", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    driverBehaviors.set("conn-1", {
      listDatabases: [{ name: "app_db", schemas: [] }],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }],
      },
      listObjectsByScope: {
        "app_db.public": [{ schema: "public", name: "users", type: "table" }],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "mysql",
        database: "app_db",
        host: "localhost",
        username: "root",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    const initialSchema = await manager.getSchemaAsync("conn-1");
    expect(initialSchema).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          database: "app_db",
          schema: "public",
          object: "users",
          columns: [{ name: "id", type: "int" }],
        }),
      ]),
    );

    driverBehaviors.set("conn-1", {
      listDatabases: [{ name: "app_db", schemas: [] }],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }, { name: "audit" }],
      },
      listObjectsByScope: {
        "app_db.public": [{ schema: "public", name: "users", type: "table" }],
        "app_db.audit": [
          { schema: "audit", name: "event_feed", type: "table" },
        ],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "app_db.audit.event_feed": [
          {
            name: "event_id",
            type: "bigint",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    manager.refreshSchemaCache("conn-1");

    const refreshedSnapshot = await manager.getSchemaSnapshotAsync("conn-1");
    const refreshedSchema = await manager.getSchemaAsync("conn-1");
    expect(refreshedSnapshot).toEqual(
      expect.objectContaining({
        databases: expect.arrayContaining([
          expect.objectContaining({
            name: "app_db",
            schemas: expect.arrayContaining([
              expect.objectContaining({
                name: "audit",
                objects: expect.arrayContaining([
                  expect.objectContaining({
                    name: "event_feed",
                    columns: [{ name: "event_id", type: "bigint" }],
                  }),
                ]),
              }),
            ]),
          }),
        ]),
      }),
    );
    expect(refreshedSchema).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          database: "app_db",
          schema: "audit",
          object: "event_feed",
          columns: [{ name: "event_id", type: "bigint" }],
        }),
      ]),
    );
    expect(refreshedSchema).toHaveLength(2);
  });

  it("awaits only the baseline root/default load in getSchemaSnapshotAsync", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const archiveSchemas = vi.fn(
      async (): Promise<SchemaInfo[]> => [{ name: "public" }],
    );

    driverBehaviors.set("conn-1", {
      listDatabases: [
        { name: "app_db", schemas: [] },
        { name: "archive_db", schemas: [] },
      ],
      listSchemasImpl: (database) => {
        if (database === "archive_db") {
          return archiveSchemas();
        }

        return [{ name: "public" }];
      },
      listObjectsByScope: {
        "app_db.public": [{ schema: "public", name: "users", type: "table" }],
        "archive_db.public": [
          { schema: "public", name: "users_archive", type: "table" },
        ],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "archive_db.public.users_archive": [
          {
            name: "archived_id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");

    await expect(manager.getSchemaSnapshotAsync("conn-1")).resolves.toEqual({
      databases: [
        {
          name: "app_db",
          schemas: [
            {
              name: "public",
              objects: [
                {
                  name: "users",
                  type: "table",
                  columns: [{ name: "id", type: "int" }],
                },
              ],
            },
          ],
        },
        {
          name: "archive_db",
          schemas: [],
        },
      ],
    });
    expect(manager.getSchema("conn-1")).toEqual([
      {
        database: "app_db",
        schema: "public",
        object: "users",
        type: "table",
        columns: [{ name: "id", type: "int" }],
      },
    ]);
    expect(archiveSchemas).not.toHaveBeenCalled();
  });

  it("deduplicates expanded database and schema scope loads", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const listSchemasCalls: string[] = [];
    const listObjectsCalls: string[] = [];

    driverBehaviors.set("conn-1", {
      listDatabases: [
        { name: "app_db", schemas: [] },
        { name: "archive_db", schemas: [] },
      ],
      listSchemasImpl: (database) => {
        listSchemasCalls.push(database);
        if (database === "archive_db") {
          return [{ name: "public" }, { name: "audit" }];
        }

        return [{ name: "public" }];
      },
      listObjectsImpl: (database, schema) => {
        listObjectsCalls.push(`${database}.${schema}`);
        if (database === "archive_db" && schema === "audit") {
          return [{ schema: "audit", name: "audit_log", type: "table" }];
        }

        if (database === "app_db" && schema === "public") {
          return [{ schema: "public", name: "users", type: "table" }];
        }

        return [];
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "archive_db.audit.audit_log": [
          {
            name: "event_id",
            type: "bigint",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");
    await manager.getSchemaSnapshotAsync("conn-1");

    listSchemasCalls.length = 0;
    listObjectsCalls.length = 0;

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "database",
      database: "archive_db",
    });
    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "database",
      database: "archive_db",
    });

    await waitForSchemaCondition(
      manager,
      "conn-1",
      () =>
        manager.getSchemaSnapshotState("conn-1", {
          kind: "database",
          database: "archive_db",
        }).status === "loaded",
    );

    expect(listSchemasCalls).toEqual(["archive_db"]);
    expect(listObjectsCalls).toEqual([]);

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });
    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });

    await waitForSchemaCondition(manager, "conn-1", () =>
      manager
        .getSchema("conn-1")
        .some((entry) => entry.database === "archive_db"),
    );

    expect(listObjectsCalls).toEqual(["archive_db.audit"]);
    expect(manager.getSchema("conn-1")).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          database: "archive_db",
          schema: "audit",
          object: "audit_log",
          columns: [{ name: "event_id", type: "bigint" }],
        }),
      ]),
    );
  });

  it("reuses loaded non-baseline scopes from cache after collapse and re-expand", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const listSchemasCalls: string[] = [];
    const listObjectsCalls: string[] = [];

    driverBehaviors.set("conn-1", {
      listDatabases: [
        { name: "app_db", schemas: [] },
        { name: "archive_db", schemas: [] },
      ],
      listSchemasImpl: (database) => {
        listSchemasCalls.push(database);
        if (database === "archive_db") {
          return [{ name: "public" }, { name: "audit" }];
        }

        return [{ name: "public" }];
      },
      listObjectsImpl: (database, schema) => {
        listObjectsCalls.push(`${database}.${schema}`);
        if (database === "app_db" && schema === "public") {
          return [{ schema: "public", name: "users", type: "table" }];
        }

        if (database === "archive_db" && schema === "audit") {
          return [{ schema: "audit", name: "audit_log", type: "table" }];
        }

        return [];
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
        "archive_db.audit.audit_log": [
          {
            name: "event_id",
            type: "bigint",
            nullable: false,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");
    await manager.getSchemaSnapshotAsync("conn-1");

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "database",
      database: "archive_db",
    });
    await waitForSchemaCondition(
      manager,
      "conn-1",
      () =>
        manager.getSchemaSnapshotState("conn-1", {
          kind: "database",
          database: "archive_db",
        }).status === "loaded",
    );

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });
    await waitForSchemaCondition(manager, "conn-1", () =>
      manager
        .getSchema("conn-1")
        .some((entry) => entry.database === "archive_db"),
    );

    expect(listSchemasCalls).toEqual(["app_db", "archive_db"]);
    expect(listObjectsCalls).toEqual(["app_db.public", "archive_db.audit"]);

    manager.markSchemaScopeCollapsed("conn-1", {
      kind: "database",
      database: "archive_db",
    });

    expect(manager.getSchema("conn-1")).toEqual(
      expect.arrayContaining([
        {
          database: "app_db",
          schema: "public",
          object: "users",
          type: "table",
          columns: [{ name: "id", type: "int" }],
        },
        {
          database: "archive_db",
          schema: "audit",
          object: "audit_log",
          type: "table",
          columns: [{ name: "event_id", type: "bigint" }],
        },
      ]),
    );
    expect(
      manager.getSchemaSnapshotState("conn-1", {
        kind: "database",
        database: "archive_db",
      }),
    ).toMatchObject({
      status: "loaded",
      snapshot: {
        databases: [
          {
            name: "archive_db",
            schemas: [
              { name: "public", objects: [] },
              {
                name: "audit",
                objects: [],
              },
            ],
          },
        ],
      },
    });
    expect(
      manager.getSchemaSnapshotState("conn-1", {
        kind: "schema",
        database: "archive_db",
        schema: "audit",
      }),
    ).toMatchObject({
      status: "loaded",
      snapshot: {
        databases: [
          {
            name: "archive_db",
            schemas: [
              {
                name: "audit",
                objects: [
                  {
                    name: "audit_log",
                    type: "table",
                    columns: [{ name: "event_id", type: "bigint" }],
                  },
                ],
              },
            ],
          },
        ],
      },
    });

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "database",
      database: "archive_db",
    });
    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });

    expect(listSchemasCalls).toEqual(["app_db", "archive_db"]);
    expect(listObjectsCalls).toEqual(["app_db.public", "archive_db.audit"]);

    manager.markSchemaScopeCollapsed("conn-1", {
      kind: "database",
      database: "archive_db",
    });

    manager.refreshSchemaCache({
      connectionId: "conn-1",
      reason: "manual",
    });

    await waitForSchemaCondition(
      manager,
      "conn-1",
      () =>
        manager.getSchemaSnapshotState("conn-1").status === "loaded" &&
        manager
          .getSchema("conn-1")
          .every((entry) => entry.database === "app_db"),
    );

    expect(manager.getSchema("conn-1")).toEqual([
      {
        database: "app_db",
        schema: "public",
        object: "users",
        type: "table",
        columns: [{ name: "id", type: "int" }],
      },
    ]);

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "database",
      database: "archive_db",
    });
    await waitForSchemaCondition(
      manager,
      "conn-1",
      () =>
        manager.getSchemaSnapshotState("conn-1", {
          kind: "database",
          database: "archive_db",
        }).status === "loaded",
    );

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });
    await waitForSchemaCondition(manager, "conn-1", () =>
      manager
        .getSchema("conn-1")
        .some((entry) => entry.database === "archive_db"),
    );

    expect(listSchemasCalls).toEqual([
      "app_db",
      "archive_db",
      "app_db",
      "archive_db",
    ]);
    expect(listObjectsCalls).toEqual([
      "app_db.public",
      "archive_db.audit",
      "app_db.public",
      "archive_db.audit",
    ]);
  });

  it("reloads only the baseline and expanded scopes during a manual refresh", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const listSchemasCalls: string[] = [];
    const listObjectsCalls: string[] = [];
    let phase = 1;

    driverBehaviors.set("conn-1", {
      listDatabases: [
        { name: "app_db", schemas: [] },
        { name: "archive_db", schemas: [] },
        { name: "hidden_db", schemas: [] },
      ],
      listSchemasImpl: (database) => {
        listSchemasCalls.push(database);
        if (database === "archive_db") {
          return [{ name: "public" }, { name: "audit" }];
        }

        return [{ name: "public" }];
      },
      listObjectsImpl: (database, schema) => {
        listObjectsCalls.push(`${database}.${schema}`);
        if (database === "app_db" && schema === "public") {
          return phase === 1
            ? [{ schema: "public", name: "users", type: "table" }]
            : [
                { schema: "public", name: "users", type: "table" },
                { schema: "public", name: "profiles", type: "table" },
              ];
        }

        if (database === "archive_db" && schema === "audit") {
          return phase === 1
            ? [{ schema: "audit", name: "audit_log", type: "table" }]
            : [{ schema: "audit", name: "audit_log_v2", type: "table" }];
        }

        if (database === "hidden_db" && schema === "public") {
          return [{ schema: "public", name: "shadow", type: "table" }];
        }

        return [];
      },
      describeTableImpl: (database, schema, table) => [
        {
          name: `${database}_${schema}_${table}_id`,
          type: "int",
          nullable: false,
          isPrimaryKey: false,
          isForeignKey: false,
        },
      ],
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");
    await manager.getSchemaSnapshotAsync("conn-1");

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "database",
      database: "archive_db",
    });
    await waitForSchemaCondition(
      manager,
      "conn-1",
      () =>
        manager.getSchemaSnapshotState("conn-1", {
          kind: "database",
          database: "archive_db",
        }).status === "loaded",
    );

    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "archive_db",
      schema: "audit",
    });
    await waitForSchemaCondition(manager, "conn-1", () =>
      manager.getSchema("conn-1").some((entry) => entry.object === "audit_log"),
    );

    listSchemasCalls.length = 0;
    listObjectsCalls.length = 0;
    phase = 2;

    manager.refreshSchemaCache({
      connectionId: "conn-1",
      reason: "manual",
    });

    await waitForSchemaCondition(
      manager,
      "conn-1",
      () =>
        manager
          .getSchema("conn-1")
          .some((entry) => entry.object === "profiles") &&
        manager
          .getSchema("conn-1")
          .some((entry) => entry.object === "audit_log_v2"),
    );

    expect(listSchemasCalls).toEqual(
      expect.arrayContaining(["app_db", "archive_db"]),
    );
    expect(listSchemasCalls).not.toContain("hidden_db");
    expect(listObjectsCalls).toEqual(
      expect.arrayContaining(["app_db.public", "archive_db.audit"]),
    );
    expect(listObjectsCalls).not.toContain("hidden_db.public");
  });

  it("deduplicates identical trailing history entries and trims to the configured limit", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    const store = new FakeConnectionManagerStore();
    store.setHistoryLimit(2);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    await manager.addToHistory("conn-1", "  select 1  ");
    await manager.addToHistory("conn-1", "select 1");
    await manager.addToHistory("conn-1", "select 2");
    await manager.addToHistory("conn-1", "select 3");

    expect(store.readHistory().map((entry) => entry.sql)).toEqual([
      "select 3",
      "select 2",
    ]);
  });

  it("serializes concurrent history additions without losing entries", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const originalWrite = store.writeHistory.bind(store);
    const gate = createDeferred<void>();
    let writes = 0;
    vi.spyOn(store, "writeHistory").mockImplementation(async (entries) => {
      writes += 1;
      if (writes === 1) await gate.promise;
      await originalWrite(entries);
    });
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );

    const first = manager.addToHistory("conn-1", "select 1");
    await vi.waitFor(() => expect(writes).toBe(1));
    const second = manager.addToHistory("conn-1", "select 2");
    gate.resolve();
    await Promise.all([first, second]);

    expect(store.readHistory().map((entry) => entry.sql)).toEqual([
      "select 2",
      "select 1",
    ]);
  });

  it.each([
    "history",
    "bookmarks",
  ] as const)("runs the next queued write to %s after a storage failure", async (list) => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );
    const store = new FakeConnectionManagerStore();
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    const history = list === "history";
    const changed = vi.fn();
    if (history) manager.onDidChangeHistory(changed);
    else manager.onDidChangeBookmarks(changed);
    vi.spyOn(
      store,
      history ? "writeHistory" : "writeBookmarks",
    ).mockRejectedValueOnce(new Error("Storage failed"));
    const add = (sql: string) =>
      history
        ? manager.addToHistory("conn-1", sql)
        : manager.addBookmark("conn-1", sql);

    const first = add("select 1");
    const next = add("select 2");
    await expect(first).rejects.toThrow("Storage failed");
    await next;
    const entries = history ? manager.getHistory() : manager.getBookmarks();
    expect(entries.map((entry) => entry.sql)).toEqual(["select 2"]);
    expect(changed).toHaveBeenCalledOnce();
  });

  it("reuses loaded table detail metadata after schema collapse and re-expand", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    driverBehaviors.set("conn-1", {
      listDatabases: [{ name: "app_db", schemas: [] }],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }],
      },
      listObjectsByScope: {
        "app_db.public": [{ schema: "public", name: "users", type: "table" }],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: true,
            primaryKeyOrdinal: 1,
            isForeignKey: false,
          },
        ],
      },
      getConstraintsByScope: {
        "app_db.public.users": [
          {
            name: "pk_users",
            kind: "primary_key",
            columns: ["id"],
            source: "catalog",
          },
        ],
      },
      getTriggersByScope: {
        "app_db.public.users": [
          {
            name: "users_audit_trigger",
            timing: "after",
            events: ["insert"],
            orientation: "row",
            enabled: true,
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");
    await manager.getSchemaSnapshotAsync("conn-1");

    const request = {
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      table: "users",
      objectKind: "table",
    } as const;

    manager.ensureTableDetailLoading(request);
    await waitForTableDetailCondition(
      manager,
      "conn-1",
      () => manager.getTableDetailState(request).status === "loaded",
    );

    expect(
      manager.getTableDetailState(request).snapshot.triggers.items,
    ).toEqual([expect.objectContaining({ name: "users_audit_trigger" })]);

    manager.markSchemaScopeCollapsed("conn-1", {
      kind: "schema",
      database: "app_db",
      schema: "public",
    });
    manager.ensureSchemaScopeLoading("conn-1", {
      kind: "schema",
      database: "app_db",
      schema: "public",
    });
    manager.ensureTableDetailLoading(request);

    expect(driverInstances[0]?.describeColumnsCalls).toEqual([
      "app_db.public.users",
    ]);
    expect(driverInstances[0]?.getConstraintsCalls).toEqual([
      "app_db.public.users",
    ]);
    expect(driverInstances[0]?.getTriggersCalls).toEqual([
      "app_db.public.users",
    ]);
  });

  it("invalidates table detail metadata on manual refresh and reloads it on demand", async () => {
    const { ConnectionManager } = await import(
      "../../src/extension/connectionManager"
    );

    driverBehaviors.set("conn-1", {
      listDatabases: [{ name: "app_db", schemas: [] }],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }],
      },
      listObjectsByScope: {
        "app_db.public": [{ schema: "public", name: "users", type: "table" }],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: true,
            primaryKeyOrdinal: 1,
            isForeignKey: false,
          },
        ],
      },
      getTriggersByScope: {
        "app_db.public.users": [
          {
            name: "users_trigger_v1",
            timing: "after",
            events: ["insert"],
            orientation: "row",
          },
        ],
      },
    });

    const store = new FakeConnectionManagerStore();
    store.setConnections([
      {
        id: "conn-1",
        name: "Primary",
        type: "pg",
        database: "app_db",
        host: "localhost",
        username: "postgres",
      },
    ]);

    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    await manager.connectTo("conn-1");
    await manager.getSchemaSnapshotAsync("conn-1");

    const request = {
      connectionId: "conn-1",
      database: "app_db",
      schema: "public",
      table: "users",
      objectKind: "table",
    } as const;

    manager.ensureTableDetailLoading(request);
    await waitForTableDetailCondition(
      manager,
      "conn-1",
      () => manager.getTableDetailState(request).status === "loaded",
    );

    expect(
      manager.getTableDetailState(request).snapshot.triggers.items,
    ).toEqual([expect.objectContaining({ name: "users_trigger_v1" })]);

    driverBehaviors.set("conn-1", {
      listDatabases: [{ name: "app_db", schemas: [] }],
      listSchemasByDatabase: {
        app_db: [{ name: "public" }],
      },
      listObjectsByScope: {
        "app_db.public": [{ schema: "public", name: "users", type: "table" }],
      },
      describeTableByScope: {
        "app_db.public.users": [
          {
            name: "id",
            type: "int",
            nullable: false,
            isPrimaryKey: true,
            primaryKeyOrdinal: 1,
            isForeignKey: false,
          },
          {
            name: "added",
            type: "int",
            nullable: true,
            isPrimaryKey: false,
            isForeignKey: false,
          },
        ],
      },
      getTriggersByScope: {
        "app_db.public.users": [
          {
            name: "users_trigger_v2",
            timing: "after",
            events: ["update"],
            orientation: "row",
          },
        ],
      },
    });

    manager.refreshSchemaCache({
      connectionId: "conn-1",
      reason: "manual",
    });
    manager.ensureTableDetailLoading(request);
    await manager.getSchemaSnapshotAsync("conn-1");
    manager.ensureTableDetailLoading(request);
    await waitForTableDetailCondition(
      manager,
      "conn-1",
      () => manager.getTableDetailState(request).status === "loaded",
    );

    const detail = manager.getTableDetailState(request).snapshot;
    expect(detail.columns.items.map((column) => column.name)).toEqual([
      "id",
      "added",
    ]);
    expect(detail.triggers.items).toEqual([
      expect.objectContaining({ name: "users_trigger_v2" }),
    ]);
    expect(driverInstances[0]?.getTriggersCalls).toEqual([
      "app_db.public.users",
      "app_db.public.users",
    ]);
  });
});
