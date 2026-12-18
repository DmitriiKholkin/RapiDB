import {
  CONNECTION_MCP_ACCESS_MODES,
  CONNECTION_TLS_MODES,
  type ConnectionConfig,
  type ConnectionSshConfig,
  type ConnectionTlsConfig,
} from "../connectionConfig";
import type { PanelRetentionState, WebviewMessageEnvelope } from "./shared";
import {
  isRecord,
  parseEnvelope,
  parseRequiredPayloadRecord,
  readConnectionType,
  readOneOf,
  readOptionalBoolean,
  readOptionalNumber,
  readOptionalString,
  readRequiredString,
} from "./shared";

export type SanitizedSshConfig = Omit<
  ConnectionSshConfig,
  "password" | "privateKey" | "passphrase"
>;

export type SanitizedConnectionConfig = Omit<
  ConnectionConfig,
  "password" | "ssh"
> & {
  ssh?: SanitizedSshConfig;
};

export interface ConnectionFormExistingState extends SanitizedConnectionConfig {
  hasStoredSecret?: boolean;
  hasStoredMongoUriCredentials?: boolean;
  hasStoredConnectionUriCredentials?: boolean;
  keepConnectionUriCredentials?: boolean;
  keepMongoUriCredentials?: boolean;
  clearPassword?: boolean;
  hasStoredApiKey?: boolean;
  hasStoredAwsCredentials?: boolean;
  hasStoredAwsKeyPair?: boolean;
  hasStoredSshPassword?: boolean;
  hasStoredSshPrivateKey?: boolean;
  hasStoredSshPassphrase?: boolean;
  hasStoredTlsKeyPassphrase?: boolean;
  hasAmbiguousStoredUri?: boolean;
  credentialBindingMismatch?: boolean;
}

export interface ConnectionFormSubmission extends SanitizedConnectionConfig {
  clearAmbiguousStoredUri?: boolean;
  clearSshPassphrase?: boolean;
  clearTlsKeyPassphrase?: boolean;
  password?: string;
  hasStoredMongoUriCredentials?: boolean;
  hasStoredConnectionUriCredentials?: boolean;
  keepConnectionUriCredentials?: boolean;
  keepMongoUriCredentials?: boolean;
  clearPassword?: boolean;
  clearApiKey?: boolean;
  clearAwsCredentials?: boolean;
  hasStoredApiKey?: boolean;
  hasStoredAwsCredentials?: boolean;
  ssh?: ConnectionSshConfig;
  hasStoredSecret?: boolean;
  hasStoredSshPassword?: boolean;
  hasStoredSshPrivateKey?: boolean;
  hasStoredSshPassphrase?: boolean;
  hasStoredTlsKeyPassphrase?: boolean;
}

export type ConnectionFormBrowseTarget =
  | "filePath"
  | "tlsCaFile"
  | "tlsCertFile"
  | "tlsKeyFile";

export interface ConnectionFormInitialState extends PanelRetentionState {
  view: "connection";
  existing: ConnectionFormExistingState | null;
  mcpAccessUnavailable?: boolean;
}

const CONNECTION_FORM_BROWSE_TARGETS: readonly ConnectionFormBrowseTarget[] = [
  "filePath",
  "tlsCaFile",
  "tlsCertFile",
  "tlsKeyFile",
];

const SSH_AUTH_METHODS: readonly NonNullable<
  ConnectionSshConfig["authMethod"]
>[] = ["password", "privateKey"];

const SSH_HOST_VERIFICATION_MODES: readonly NonNullable<
  ConnectionSshConfig["hostVerificationMode"]
>[] = ["manual", "trustOnFirstUse"];

function readConnectionTlsConfig(
  value: unknown,
): ConnectionConfig["tls"] | null {
  if (value === undefined) {
    return undefined;
  }
  if (!isRecord(value)) {
    return null;
  }
  const mode = readOneOf(value.mode, CONNECTION_TLS_MODES);
  if (mode === undefined) {
    return null;
  }
  const tls: ConnectionTlsConfig = { mode };
  for (const field of [
    "caFilePath",
    "certFilePath",
    "keyFilePath",
    "keyPassphrase",
    "serverNameOverride",
  ] as const) {
    const fieldValue = value[field];
    if (fieldValue !== undefined && typeof fieldValue !== "string") {
      return null;
    }
    tls[field] = fieldValue;
  }
  return tls;
}

function parseConnectionSshConfig(
  value: unknown,
): ConnectionSshConfig | undefined {
  if (!isRecord(value)) {
    return undefined;
  }
  return {
    host: readOptionalString(value, "host"),
    port: readOptionalNumber(value, "port"),
    username: readOptionalString(value, "username"),
    authMethod: readOneOf(value.authMethod, SSH_AUTH_METHODS),
    hostVerificationMode: readOneOf(
      value.hostVerificationMode,
      SSH_HOST_VERIFICATION_MODES,
    ),
    password: readOptionalString(value, "password"),
    privateKey: readOptionalString(value, "privateKey"),
    passphrase: readOptionalString(value, "passphrase"),
    hostFingerprintSha256: readOptionalString(value, "hostFingerprintSha256"),
  };
}

function parseConnectionBase(input: unknown): SanitizedConnectionConfig | null {
  if (!isRecord(input)) {
    return null;
  }

  const id = readRequiredString(input, "id");
  const name = readOptionalString(input, "name");
  const type = readConnectionType(input.type);
  const tls = readConnectionTlsConfig(input.tls);
  const awsCredentialMode = input.awsCredentialMode;
  if (
    awsCredentialMode !== undefined &&
    awsCredentialMode !== "static" &&
    awsCredentialMode !== "profile" &&
    awsCredentialMode !== "default"
  ) {
    return null;
  }
  if (tls === null) {
    return null;
  }
  if (!id || name === undefined || type === undefined || type === "") {
    return null;
  }

  for (const source of [input, ...(isRecord(input.ssh) ? [input.ssh] : [])]) {
    if (
      source.port !== undefined &&
      readOptionalNumber(source, "port") === undefined
    ) {
      return null;
    }
  }

  const database = readOptionalString(input, "database");
  const serviceName = readOptionalString(input, "serviceName");
  const normalizedOracleServiceName =
    type === "oracle"
      ? serviceName?.trim() || database?.trim() || undefined
      : serviceName;

  return {
    id,
    name,
    type,
    readOnly: readOptionalBoolean(input, "readOnly"),
    mcpAccess: readOneOf(input.mcpAccess, CONNECTION_MCP_ACCESS_MODES),
    host: readOptionalString(input, "host"),
    port: readOptionalNumber(input, "port"),
    database: type === "oracle" ? undefined : database,
    username: readOptionalString(input, "username"),
    filePath: readOptionalString(input, "filePath"),
    tls,
    folder: readOptionalString(input, "folder"),
    serviceName: normalizedOracleServiceName,
    connectionUri:
      readOptionalString(input, "connectionUri") ??
      readOptionalString(input, "uri"),
    replicaSet: readOptionalString(input, "replicaSet"),
    directConnection: readOptionalBoolean(input, "directConnection"),
    awsCredentialMode,
    awsProfile: readOptionalString(input, "awsProfile"),
    endpoint:
      readOptionalString(input, "endpoint") ??
      readOptionalString(input, "awsEndpoint"),
    apiKey: readOptionalString(input, "apiKey"),
    cloudId: readOptionalString(input, "cloudId"),
    uri: readOptionalString(input, "uri"),
    mongoUriHasCredentials: readOptionalBoolean(
      input,
      "mongoUriHasCredentials",
    ),
    mongoScheme: readOneOf(input.mongoScheme, ["mongodb+srv", "mongodb"]),
    mongoConnectionMode: readOneOf(input.mongoConnectionMode, [
      "uri",
      "fields",
    ]),
    mongoAuthMethod: readOneOf(input.mongoAuthMethod, ["none", "password"]),
    authMechanism: readOneOf(input.authMechanism, [
      "SCRAM-SHA-1",
      "SCRAM-SHA-256",
    ]),
    authSource: readOptionalString(input, "authSource"),
    awsRegion: readOptionalString(input, "awsRegion"),
    awsAccessKeyId: readOptionalString(input, "awsAccessKeyId"),
    awsSecretAccessKey: readOptionalString(input, "awsSecretAccessKey"),
    awsSessionToken: readOptionalString(input, "awsSessionToken"),
    awsSessionTokenRequired: readOptionalBoolean(
      input,
      "awsSessionTokenRequired",
    ),
    awsEndpoint: readOptionalString(input, "awsEndpoint"),
    awsStsEndpoint: readOptionalString(input, "awsStsEndpoint"),
    ssh: parseConnectionSshConfig(input.ssh),
    useSecretStorage: readOptionalBoolean(input, "useSecretStorage"),
    color: readOptionalString(input, "color"),
  };
}

const STORED_SECRET_FLAGS = [
  "hasStoredSecret",
  "hasStoredConnectionUriCredentials",
  "keepConnectionUriCredentials",
  "hasStoredMongoUriCredentials",
  "keepMongoUriCredentials",
  "clearPassword",
  "clearApiKey",
  "clearAwsCredentials",
  "clearSshPassphrase",
  "clearTlsKeyPassphrase",
  "hasStoredApiKey",
  "hasStoredAwsCredentials",
  "hasStoredSshPassword",
  "hasStoredSshPrivateKey",
  "hasStoredSshPassphrase",
  "hasStoredTlsKeyPassphrase",
] as const;

function readBooleanFlags<const K extends string>(
  input: Record<string, unknown>,
  keys: readonly K[],
): Record<K, boolean | undefined> {
  const flags = {} as Record<K, boolean | undefined>;
  for (const key of keys) {
    flags[key] = readOptionalBoolean(input, key);
  }
  return flags;
}

export function parseConnectionFormExistingState(
  input: unknown,
): ConnectionFormExistingState | null {
  const base = parseConnectionBase(input);
  if (!base || !isRecord(input)) {
    return null;
  }
  return {
    ...base,
    ...readBooleanFlags(input, [
      ...STORED_SECRET_FLAGS,
      "hasStoredAwsKeyPair",
      "hasAmbiguousStoredUri",
      "credentialBindingMismatch",
    ]),
  };
}

export function parseConnectionFormSubmission(
  input: unknown,
): ConnectionFormSubmission | null {
  const base = parseConnectionBase(input);
  if (!base || !isRecord(input)) {
    return null;
  }
  return {
    ...base,
    password: readOptionalString(input, "password"),
    clearAmbiguousStoredUri: readOptionalBoolean(
      input,
      "clearAmbiguousStoredUri",
    ),
    ssh: parseConnectionSshConfig(input.ssh),
    ...readBooleanFlags(input, STORED_SECRET_FLAGS),
  };
}

export function parseConnectionFormInitialState(
  input: Record<string, unknown>,
): ConnectionFormInitialState | null {
  const mcpAccess =
    input.mcpAccessUnavailable === true ? { mcpAccessUnavailable: true } : {};
  const existing = input.existing;
  if (existing !== null && existing !== undefined) {
    const parsed = parseConnectionFormExistingState(existing);
    if (!parsed) {
      return null;
    }
    return { view: "connection", existing: parsed, ...mcpAccess };
  }
  return { view: "connection", existing: null, ...mcpAccess };
}

export interface ConnectionFormTestRequest extends ConnectionFormSubmission {
  requestId?: string;
}

export type ConnectionFormPanelMessage =
  | WebviewMessageEnvelope<"saveConnection", ConnectionFormSubmission>
  | WebviewMessageEnvelope<"testConnection", ConnectionFormTestRequest>
  | WebviewMessageEnvelope<"cancelTestConnection">
  | WebviewMessageEnvelope<"cancel">
  | WebviewMessageEnvelope<
      "browseFile",
      { target: ConnectionFormBrowseTarget }
    >;

export function parseConnectionFormPanelMessage(
  input: unknown,
): ConnectionFormPanelMessage | null {
  const envelope = parseEnvelope(input);
  if (!envelope) {
    return null;
  }

  switch (envelope.type) {
    case "cancel":
    case "cancelTestConnection":
      return { type: envelope.type };

    case "saveConnection": {
      const payload = parseConnectionFormSubmission(envelope.payload);
      return payload ? { type: envelope.type, payload } : null;
    }

    case "testConnection": {
      const payload = parseConnectionFormSubmission(envelope.payload);
      if (!payload || !isRecord(envelope.payload)) {
        return null;
      }
      const requestId = readOptionalString(envelope.payload, "requestId");
      return {
        type: envelope.type,
        payload: requestId ? { ...payload, requestId } : payload,
      };
    }

    case "browseFile": {
      const payload = parseRequiredPayloadRecord(envelope);
      if (!payload) {
        return null;
      }
      const target = readOneOf(payload.target, CONNECTION_FORM_BROWSE_TARGETS);
      return target ? { type: envelope.type, payload: { target } } : null;
    }

    default:
      return null;
  }
}
