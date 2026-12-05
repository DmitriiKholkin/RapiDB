import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type {
  ConnectionConfig,
  StoredConnectionConfig,
} from "./connectionManagerModels";
import {
  assertConnectionSecretBinding,
  ConnectionSecretBindingError,
} from "./connectionSecretBinding";
import {
  hasConnectionConfigSecrets,
  omitAmbiguousCredentialBearingUris,
  sanitizePersistedConnectionConfig,
  serializeConnectionSecretsForStoredConfig,
  shouldKeepHandWrittenSecretsInSettings,
} from "./connectionSecrets";
import {
  parseStoredConnectionSecrets,
  readConnectionCredentialRevision,
  type StoredConnectionSecrets,
} from "./connectionSecretsData";

export type ConnectionSavePrecondition =
  | { kind: "create" }
  | { kind: "edit"; id: string; state: ConnectionEditState | undefined };

export interface ConnectionEditState {
  config: ConnectionConfig;
  secrets: StoredConnectionSecrets;
  credentialRevision?: string;
  inlineMigration?: boolean;
  mismatchedSecret?: string;
}

export function usesStoredCredentials(
  config: ConnectionConfig | undefined,
): boolean {
  return (
    config !== undefined &&
    config.type !== "sqlite" &&
    config.useSecretStorage !== false &&
    !shouldKeepHandWrittenSecretsInSettings(config)
  );
}

export function inspectConnectionEditState(
  config: ConnectionConfig,
  raw: string | undefined,
) {
  const storedSecrets = parseStoredConnectionSecrets(raw);
  if (usesStoredCredentials(config)) {
    try {
      assertConnectionSecretBinding(config, raw);
    } catch (error) {
      if (!(error instanceof ConnectionSecretBindingError)) throw error;
      const state = connectionEditState(config, {});
      // Fence the exact entry we intend to replace. Its values are only used
      // for presence hints, never hydrated into the edit state.
      state.mismatchedSecret =
        raw === undefined
          ? "missing"
          : createHash("sha256").update(raw).digest("hex");
      return { state, storedSecrets };
    }
  }
  return {
    state: connectionEditState(
      config,
      storedSecrets,
      readConnectionCredentialRevision(raw),
    ),
    storedSecrets,
  };
}

export function connectionEditState(
  config: StoredConnectionConfig,
  secrets: StoredConnectionSecrets,
  credentialRevision?: string,
): ConnectionEditState {
  const normalized = omitAmbiguousCredentialBearingUris({
    ...config,
    username: config.username ?? config.user,
  });
  delete normalized.user;
  if (normalized.type === "oracle") {
    normalized.serviceName =
      normalized.serviceName?.trim() ||
      normalized.database?.trim() ||
      undefined;
    delete normalized.database;
  }
  return JSON.parse(
    JSON.stringify({
      config: sanitizePersistedConnectionConfig(normalized),
      credentialRevision,
      inlineMigration:
        config.useSecretStorage !== false &&
        config.type !== "sqlite" &&
        hasConnectionConfigSecrets(normalized)
          ? true
          : undefined,
      secrets: parseStoredConnectionSecrets(
        serializeConnectionSecretsForStoredConfig(
          normalized,
          JSON.stringify(
            config.useSecretStorage === false || config.type === "sqlite"
              ? {}
              : secrets,
          ),
        ),
      ),
    }),
  );
}

function addsTrustedSshFingerprint(
  expected: ConnectionConfig["ssh"],
  current: ConnectionConfig["ssh"],
): boolean {
  return (
    expected !== undefined &&
    current?.hostVerificationMode === "trustOnFirstUse" &&
    !expected.hostFingerprintSha256?.trim() &&
    Boolean(current.hostFingerprintSha256?.trim())
  );
}

export function connectionEditStatesMatch(
  expected: ConnectionEditState,
  current: ConnectionEditState,
): boolean {
  const config = { ...expected.config };
  // Inline migration can introduce a profile link without changing the
  // credential material represented by the edit state.
  if (
    expected.inlineMigration &&
    !config.secretStorageProfile &&
    current.config.secretStorageProfile
  ) {
    config.secretStorageProfile = current.config.secretStorageProfile;
  }
  if (
    config.useSecretStorage === undefined &&
    current.config.useSecretStorage === true
  ) {
    config.useSecretStorage = true;
  }
  if (config.ssh && addsTrustedSshFingerprint(config.ssh, current.config.ssh)) {
    config.ssh = {
      ...config.ssh,
      hostFingerprintSha256: current.config.ssh?.hostFingerprintSha256,
    };
  }
  const { inlineMigration: _expectedMigration, ...before } = expected;
  const { inlineMigration: _currentMigration, ...after } = current;
  return isDeepStrictEqual({ ...before, config }, after);
}

export function preserveTrustedSshFingerprint(
  config: ConnectionConfig,
  expected: ConnectionEditState,
  previous: StoredConnectionConfig,
): ConnectionConfig {
  const ssh = config.ssh;
  const stored = previous.ssh;
  if (!ssh || !stored || ssh.hostVerificationMode !== "trustOnFirstUse") {
    return config;
  }
  const pin = ssh.hostFingerprintSha256?.trim();
  if (
    ssh.host?.trim() !== stored.host?.trim() ||
    (ssh.port ?? 22) !== (stored.port ?? 22)
  ) {
    if (!pin || pin !== stored.hostFingerprintSha256?.trim()) {
      return config;
    }
    const { hostFingerprintSha256: _stalePin, ...unpinned } = ssh;
    return { ...config, ssh: unpinned };
  }
  if (pin || !addsTrustedSshFingerprint(expected.config.ssh, stored)) {
    return config;
  }
  return {
    ...config,
    ssh: { ...ssh, hostFingerprintSha256: stored.hostFingerprintSha256 },
  };
}
