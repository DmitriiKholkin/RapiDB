import assert from "node:assert/strict";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import type { DriverTimeoutSettingsProvider } from "../../src/extension/dbDrivers/timeout";
import {
  isSqlDriver,
  type QueryResult,
  type SqlDriver,
} from "../../src/extension/dbDrivers/types";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import {
  type DbEngineId,
  ENGINE_CAPABILITY_PROFILES,
} from "../contracts/testingContracts";
import {
  CANONICAL_FIXTURE_DATASET,
  FIXTURE_ROUTINE_NAMES,
  FIXTURE_TABLE_NAMES,
  physicalizeFixtureIdentifier,
  resolveFixtureNamespace,
} from "../fixtures/canonicalDataset";
import {
  materializeSqliteFixture,
  resetEngineFixtures,
  seedEngineFixtures,
} from "../runtime/liveDbOrchestration";
import { resolveConnectionSeed } from "../runtime/testRuntimeConfig";

// For live scenarios where no step should time out: 500 ms failed reads (and
// made Oracle drop sessions it could not prove clean) on a busy database.
// node-oracledb accepts only whole seconds for connectTimeout.
export const steadyLiveTimeouts: DriverTimeoutSettingsProvider = () => ({
  connectionTimeoutSeconds: 5,
  dbOperationTimeoutSeconds: 5,
  connectionTimeoutMs: 5000,
  dbOperationTimeoutMs: 5000,
});

export interface LiveDriverHarnessOptions {
  transport?: "direct" | "ssh";
}

export const shortLiveTimeouts: DriverTimeoutSettingsProvider = () => ({
  connectionTimeoutSeconds: 0.5,
  dbOperationTimeoutSeconds: 0.5,
  connectionTimeoutMs: 500,
  dbOperationTimeoutMs: 500,
});

export interface LiveDriverHarness {
  engineId: DbEngineId;
  connection: ConnectionConfig;
  driver: SqlDriver;
  databaseName: string;
  schemaName: string;
  dispose: () => Promise<void>;
}

export async function createLiveDriverHarness(
  engineId: DbEngineId,
  options: LiveDriverHarnessOptions = {},
): Promise<LiveDriverHarness> {
  const transport = options.transport ?? "direct";
  let connection: ConnectionConfig;

  if (engineId === "sqlite") {
    const result = await materializeSqliteFixture();
    connection = result.connection;
  } else {
    await resetEngineFixtures(engineId);
    await seedEngineFixtures(engineId);
    connection = await resolveConnectionSeed(engineId);
  }

  let driver: SqlDriver;
  let dispose: () => Promise<void>;

  if (transport === "ssh") {
    if (engineId === "sqlite") {
      throw new Error("SQLite live SSH transport is not supported.");
    }

    const {
      connectLiveDriverViaManager,
      disposeManagedLiveDriverSession,
      withTrustOnFirstUseSsh,
    } = await import("./liveSshManagerHarness");

    const sshConnection = withTrustOnFirstUseSsh({
      ...connection,
      host:
        ENGINE_CAPABILITY_PROFILES[engineId].dockerServiceName ??
        connection.host,
    });
    const session = await connectLiveDriverViaManager(sshConnection);
    connection = sshConnection;
    assert(isSqlDriver(session.driver));
    driver = session.driver;
    dispose = async () => {
      await disposeManagedLiveDriverSession(session);
    };
  } else {
    driver = createDriver(engineId, connection);
    await driver.connect();
    dispose = async () => {
      await driver.disconnect();
    };
  }

  const namespace = resolveFixtureNamespace(engineId);
  return {
    engineId,
    connection,
    driver,
    dispose,
    databaseName:
      namespace.physicalDatabaseName ?? connection.database ?? "main",
    schemaName: namespace.physicalSchemaName,
  };
}

export async function disposeLiveDriverHarness(
  harness: LiveDriverHarness | undefined,
): Promise<void> {
  await harness?.dispose();
}

export function createDriver(
  engineId: DbEngineId,
  connection: ConnectionConfig,
  timeouts?: DriverTimeoutSettingsProvider,
): SqlDriver {
  switch (engineId) {
    case "sqlite":
      return new SQLiteDriver(connection, timeouts);
    case "postgres":
      return new PostgresDriver(connection, timeouts);
    case "mysql":
      return new MySQLDriver(connection, timeouts);
    case "mssql":
      return new MSSQLDriver(connection, timeouts);
    case "oracle":
      return new OracleDriver(connection, timeouts);
  }
}

export function fixtureTableName(
  engineId: DbEngineId,
  key: keyof typeof FIXTURE_TABLE_NAMES,
): string {
  return physicalizeFixtureIdentifier(engineId, FIXTURE_TABLE_NAMES[key]);
}

export function fixtureRoutineName(
  engineId: DbEngineId,
  key: keyof typeof FIXTURE_ROUTINE_NAMES,
): string {
  return physicalizeFixtureIdentifier(engineId, FIXTURE_ROUTINE_NAMES[key]);
}

export function rowsFromQuery(
  result: QueryResult,
): Array<Record<string, unknown>> {
  return result.rows.map((row) =>
    Object.fromEntries(
      result.columns.map((columnName, index) => [
        columnName,
        row[`__col_${index}`],
      ]),
    ),
  );
}

export function truthyBoolean(value: unknown): boolean {
  if (typeof value === "boolean") {
    return value;
  }

  if (typeof value === "number") {
    return value === 1;
  }

  return ["1", "true", "t", "y", "yes"].includes(String(value).toLowerCase());
}

export function fixtureSupportSummary(engineId: DbEngineId): {
  routines: boolean;
} {
  return {
    routines: CANONICAL_FIXTURE_DATASET.routines.some((routine) =>
      routine.supportedEngines.some(
        (supportedEngine) => supportedEngine === engineId,
      ),
    ),
  };
}
