import type { ConnectionManager } from "../../src/extension/connectionManager";
import { getDefaultDriverTimeoutSettings } from "../../src/extension/dbDrivers/timeout";
import { DEFAULT_DRIVER_ENTITY_MANIFEST } from "../../src/extension/dbDrivers/types";

const subscribe = () => ({ dispose() {} });

/**
 * A connection manager for tests that says "nothing known, nothing happening"
 * for every member the extension calls unconditionally. Pass the members a
 * test cares about; they replace the defaults.
 */
export function createFakeConnectionManager<T extends object>(
  overrides?: T,
): ConnectionManager & T {
  return {
    getConnection: () => undefined,
    getConnectionsSource: () => "workspace",
    getConnectionDiagnosticContext: () => undefined,
    getConnectionSessionGeneration: () => 0,
    getConnectionSessionNonce: () => undefined,
    initializeConnectionCredentialRevision: () => undefined,
    isConnected: () => true,
    isConnecting: () => false,
    beginConnect: () => ({
      promise: new Promise<void>(() => {}),
      isNew: false,
    }),
    getAutomaticReconnectBlockReason: () => undefined,
    getDriver: () => undefined,
    getDriverCapabilities: () => undefined,
    getDriverEntityManifest: () => DEFAULT_DRIVER_ENTITY_MANIFEST,
    getDriverTimeoutSettings: getDefaultDriverTimeoutSettings,
    isConnectionExposedToMcp: () => false,
    isConnectionWritableByMcp: () => false,
    refreshSchemaCache: () => {},
    registerConnectionReleaseParticipant: subscribe,
    onDidConnect: subscribe,
    onDidChangeConnections: subscribe,
    onDidChangeConnectionSession: subscribe,
    onDidChangeBookmarks: subscribe,
    onDidInvalidateConnectionMetadata: subscribe,
    onDidRefreshSchemas: subscribe,
    ...overrides,
  } as unknown as ConnectionManager & T;
}
