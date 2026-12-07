import { createHash } from "node:crypto";
import { DEFAULT_PORT_BY_CONNECTION_TYPE } from "../shared/connectionTypes";
import type { StoredConnectionConfig } from "./connectionManagerModels";
import {
  hasConnectionConfigSecrets,
  sanitizeCredentialBearingUri,
} from "./connectionSecrets";
import {
  parseStoredConnectionSecretDocument,
  type StoredConnectionSecrets,
} from "./connectionSecretsData";
import { resolvePostgresPort } from "./services/postgresPort";

const TARGET_FIELD = "rapidbSecretTargetV1";
const PROFILE_FIELD = "rapidbSecretProfile";
export class ConnectionSecretBindingError extends Error {
  constructor(config: StoredConnectionConfig) {
    super(
      `${
        config.type === "dynamodb" && config.awsCredentialMode === "static"
          ? "Saved static AWS credentials"
          : "Saved credentials"
      } are missing or do not match this connection profile. Refresh the connection settings and reopen Edit Connection.`,
    );
  }
}

export function connectionSecretTarget(config: StoredConnectionConfig): string {
  const ssh = config.ssh;
  const tls = config.tls;
  const target = [
    config.type,
    config.host || undefined,
    config.type === "pg"
      ? resolvePostgresPort(config.port)
      : (config.port ?? DEFAULT_PORT_BY_CONNECTION_TYPE[config.type]),
    config.type === "oracle"
      ? config.serviceName?.trim() || config.database?.trim()
      : config.database || undefined,
    (config.username ?? config.user) || undefined,
    config.filePath,
    sanitizeCredentialBearingUri(config.connectionUri),
    sanitizeCredentialBearingUri(config.uri),
    sanitizeCredentialBearingUri(config.endpoint),
    sanitizeCredentialBearingUri(config.awsEndpoint),
    config.cloudId,
    config.awsRegion,
    config.awsCredentialMode,
    config.awsProfile,
    config.mongoConnectionMode,
    config.mongoScheme,
    config.mongoAuthMethod,
    config.authSource,
    config.authMechanism,
    config.replicaSet,
    config.directConnection,
    tls
      ? [
          tls.mode,
          tls.caFilePath,
          tls.certFilePath,
          tls.keyFilePath,
          tls.serverNameOverride,
        ]
      : undefined,
    ssh
      ? [
          ssh.host?.trim(),
          ssh.port ?? 22,
          ssh.username?.trim(),
          ssh.authMethod,
          ssh.hostVerificationMode ?? "manual",
          ssh.hostVerificationMode !== "trustOnFirstUse"
            ? ssh.hostFingerprintSha256?.trim()
            : undefined,
        ]
      : undefined,
    ...(config.awsStsEndpoint?.trim()
      ? [["awsStsEndpoint", config.awsStsEndpoint.trim()]]
      : []),
  ];
  return createHash("sha256").update(JSON.stringify(target)).digest("hex");
}

export function assertConnectionSecretBinding(
  config: StoredConnectionConfig,
  raw: string | undefined,
): void {
  const { record } = parseStoredConnectionSecretDocument(raw);
  if (
    record[PROFILE_FIELD] !== config.secretStorageProfile ||
    ((config.secretStorageProfile !== undefined || TARGET_FIELD in record) &&
      (record[TARGET_FIELD] !== connectionSecretTarget(config) ||
        hasConnectionConfigSecrets(config)))
  ) {
    throw new ConnectionSecretBindingError(config);
  }
}

export function isUnboundLegacyConnectionSecret(
  config: StoredConnectionConfig,
  raw: string | undefined,
): boolean {
  if (
    raw === undefined ||
    config.secretStorageProfile !== undefined ||
    hasConnectionConfigSecrets(config)
  ) {
    return false;
  }
  const { record } = parseStoredConnectionSecretDocument(raw);
  return record[PROFILE_FIELD] === undefined && !(TARGET_FIELD in record);
}

export function bindConnectionSecret(
  config: StoredConnectionConfig,
  raw: string | undefined,
): string {
  const { record, known, isLegacy } = parseStoredConnectionSecretDocument(raw);
  return JSON.stringify({
    ...(isLegacy ? known : record),
    [PROFILE_FIELD]: config.secretStorageProfile,
    [TARGET_FIELD]: connectionSecretTarget(config),
  });
}

export function credentialBearingUriChanged(
  previous: StoredConnectionSecrets,
  next: StoredConnectionSecrets,
): boolean {
  return (["connectionUri", "uri", "endpoint", "awsEndpoint"] as const).some(
    (key) => previous[key] !== next[key],
  );
}

export function sameConnectionTofuPin(
  before: StoredConnectionConfig,
  after: StoredConnectionConfig,
): boolean {
  return (
    before.ssh?.hostVerificationMode !== "trustOnFirstUse" ||
    before.ssh.hostFingerprintSha256?.trim() ===
      after.ssh?.hostFingerprintSha256?.trim()
  );
}
