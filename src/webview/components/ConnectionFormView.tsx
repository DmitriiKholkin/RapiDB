import {
  type CSSProperties,
  type InputHTMLAttributes,
  type ReactElement,
  type ReactNode,
  type SelectHTMLAttributes,
  type TextareaHTMLAttributes,
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
} from "react";
import type {
  AwsCredentialMode,
  ConnectionMcpAccess,
  ConnectionSshAuthMethod,
  ConnectionSshHostVerificationMode,
  ConnectionTlsMode,
} from "../../shared/connectionConfig";
import {
  getConnectionTlsSupport,
  hasAwsCredentialMaterial,
  isConnectionTlsEnabled,
  resolveConnectionTlsMode,
} from "../../shared/connectionConfig";
import {
  type ConnectionType,
  DEFAULT_PORT_BY_CONNECTION_TYPE,
} from "../../shared/connectionTypes";
import {
  isConnectionPortRelevant,
  validateConnectionConfig,
} from "../../shared/connectionValidation";
import {
  buildMongoFieldsUri,
  getMongoFormHost,
  getMongoFormUri,
  normalizeMongoConnectionConfig,
  resolveMongoConnectionMode,
} from "../../shared/mongoConnection";
import type {
  ConnectionFormBrowseTarget,
  ConnectionFormExistingState,
  ConnectionFormSubmission,
} from "../../shared/webviewContracts";
import { buildButtonStyle } from "../utils/buttonStyles";
import {
  buildSelectControlStyle,
  buildTextInputStyle,
} from "../utils/controlStyles";
import { onMessage, postMessage } from "../utils/messaging";
import { Icon } from "./Icon";

interface Props {
  existing?: ConnectionFormExistingState | null;
  mcpAccessUnavailable?: boolean;
}

const MCP_ACCESS_HINT =
  "Lets MCP clients such as AI agents browse and read while rapidb.mcp.enabled is on. RapiDB blocks known direct write operations; PostgreSQL and MySQL/MariaDB read-only transactions block ordinary writes in that transaction. SQL Server and Oracle allow table reads without enforced read-only mode. Database-defined views, routines or separate sessions can still have effects. Use a least-privilege database role for this connection. Database content returned to an agent is untrusted input.";

const MCP_WRITE_HINT =
  "An MCP client can also ask to run a statement that changes data. RapiDB asks you in two steps, Review Request and then the full statement in a review tab, and runs it once on this connection only after you choose Run Once; session handling varies by engine. An agent that read malicious content can ask for harmful writes: read every statement before you run it, and use a database account with only the rights the agent needs.";

const MCP_WRITE_READ_ONLY_HINT =
  "Writes from MCP are refused while this connection is opened as read-only.";

const MCP_ACCESS_UNAVAILABLE_HINT =
  "Not available here: this window could not identify the connections as coming from user settings. Only connections saved in your user settings can be exposed to MCP clients.";

const DB_TYPES: Array<{
  type: ConnectionType;
  label: string;
  short: string;
  color: string;
}> = [
  { type: "pg", label: "PostgreSQL", short: "PG", color: "#336791" },
  {
    type: "mysql",
    label: "MySQL / MariaDB",
    short: "MY",
    color: "#c47900",
  },
  { type: "mssql", label: "SQL Server", short: "MS", color: "#cc2927" },
  { type: "oracle", label: "Oracle", short: "OR", color: "#c74634" },
  { type: "sqlite", label: "SQLite", short: "SQ", color: "#0a7bc4" },
  { type: "mongodb", label: "MongoDB", short: "MO", color: "#00a35c" },
  { type: "redis", label: "Redis", short: "RE", color: "#dc382d" },
  {
    type: "elasticsearch",
    label: "Elasticsearch",
    short: "ES",
    color: "#005571",
  },
  { type: "dynamodb", label: "DynamoDB", short: "DY", color: "#4053d6" },
];

const TLS_MODE_LABELS: Record<ConnectionTlsMode, string> = {
  disabled: "Disabled",
  requireTrustServerCertificate: "Required, trust server certificate",
  requireVerifyCa: "Required, verify CA only",
  requireVerifyFull: "Required, verify full",
  mutualTls: "Mutual TLS",
};

const TLS_MODE_COLORS: Record<ConnectionTlsMode, string> = {
  disabled: "#6b7280",
  requireTrustServerCertificate: "#f59e0b",
  requireVerifyCa: "#3b82f6",
  requireVerifyFull: "#10b981",
  mutualTls: "#8b5cf6",
};

interface TypeDraft {
  port: string;
  portTouched: boolean;
  password: string;
  clearPassword: boolean;
  tlsMode: ConnectionTlsMode;
  tlsCaFilePath: string;
  tlsCertFilePath: string;
  tlsKeyFilePath: string;
  tlsKeyPassphrase: string;
  tlsServerNameOverride: string;
  pgTlsInherit: boolean;
  clearTlsKeyPassphrase: boolean;
  tlsTouched: boolean;
}

function FocusInput(props: InputHTMLAttributes<HTMLInputElement>) {
  const [focused, setFocused] = useState(false);
  return (
    <input
      {...props}
      style={{
        ...buildTextInputStyle("md", focused),
        ...(props.style ?? {}),
      }}
      onFocus={(e) => {
        setFocused(true);
        props.onFocus?.(e);
      }}
      onBlur={(e) => {
        setFocused(false);
        props.onBlur?.(e);
      }}
    />
  );
}

function FocusSelect(props: SelectHTMLAttributes<HTMLSelectElement>) {
  const [focused, setFocused] = useState(false);

  return (
    <select
      {...props}
      style={{
        ...buildSelectControlStyle("md", focused),
        paddingRight: 28,
        ...(props.style ?? {}),
      }}
      onFocus={(e) => {
        setFocused(true);
        props.onFocus?.(e);
      }}
      onBlur={(e) => {
        setFocused(false);
        props.onBlur?.(e);
      }}
    >
      {props.children}
    </select>
  );
}

function FocusTextArea(props: TextareaHTMLAttributes<HTMLTextAreaElement>) {
  const [focused, setFocused] = useState(false);

  return (
    <textarea
      {...props}
      style={{
        ...buildTextInputStyle("md", focused),
        height: "auto",
        minHeight: 96,
        padding: "6px 8px",
        resize: "vertical",
        lineHeight: 1.45,
        fontFamily: "var(--vscode-editor-font-family, monospace)",
        ...(props.style ?? {}),
      }}
      onFocus={(e) => {
        setFocused(true);
        props.onFocus?.(e);
      }}
      onBlur={(e) => {
        setFocused(false);
        props.onBlur?.(e);
      }}
    />
  );
}

function FieldLabel({ children }: { children: ReactNode }) {
  return (
    <div
      style={{
        fontSize: 11,
        fontWeight: 600,
        marginBottom: 5,
        opacity: 0.65,
        letterSpacing: 0.2,
      }}
    >
      {children}
    </div>
  );
}

function Field({
  label,
  hint,
  error,
  children,
  style,
}: {
  label?: string;
  hint?: string;
  error?: string;
  children: ReactNode;
  style?: CSSProperties;
}) {
  return (
    <div style={{ marginBottom: 14, ...style }}>
      {label && <FieldLabel>{label}</FieldLabel>}
      {children}
      {error && (
        <div
          style={{
            fontSize: 11,
            color: "var(--vscode-errorForeground)",
            marginTop: 4,
          }}
        >
          {error}
        </div>
      )}
      {hint && !error && (
        <div
          style={{ fontSize: 11, opacity: 0.5, marginTop: 4, lineHeight: 1.4 }}
        >
          {hint}
        </div>
      )}
    </div>
  );
}

function Card({
  children,
  style,
}: {
  children: ReactNode;
  style?: CSSProperties;
}) {
  return (
    <div
      style={{
        border: "1px solid var(--vscode-panel-border)",
        borderRadius: 6,
        padding: "14px 16px 4px",
        marginBottom: 10,
        ...style,
      }}
    >
      {children}
    </div>
  );
}

function CardHeader({ icon, label }: { icon: string; label: string }) {
  return (
    <div
      style={{
        display: "flex",
        alignItems: "center",
        gap: 6,
        marginBottom: 14,
        paddingBottom: 10,
        borderBottom: "1px solid var(--vscode-panel-border)",
      }}
    >
      <Icon name={icon} size={12} style={{ opacity: 0.5 }} />
      <span
        style={{
          fontSize: 11,
          fontWeight: 700,
          textTransform: "uppercase",
          letterSpacing: 0.7,
          opacity: 0.5,
        }}
      >
        {label}
      </span>
    </div>
  );
}

function ToggleSwitch({
  checked,
  disabled,
  label,
  descriptionId,
  onKeyToggle,
}: {
  checked: boolean;
  disabled?: boolean;
  label: string;
  descriptionId?: string;
  onKeyToggle: () => void;
}) {
  const [focused, setFocused] = useState(false);

  return (
    <div
      role="switch"
      aria-label={label}
      aria-checked={checked}
      aria-disabled={disabled}
      aria-describedby={descriptionId}
      tabIndex={disabled ? -1 : 0}
      onFocus={() => setFocused(true)}
      onBlur={() => setFocused(false)}
      onKeyDown={(e) => {
        if ((e.key === " " || e.key === "Enter") && !disabled) {
          e.preventDefault();
          onKeyToggle();
        }
      }}
      style={{
        width: 34,
        height: 18,
        borderRadius: 9,
        background: checked
          ? "var(--vscode-button-background)"
          : "var(--vscode-input-border, var(--vscode-widget-border, #555))",
        position: "relative",
        flexShrink: 0,
        opacity: disabled ? 0.45 : 1,
        outline: focused
          ? "2px solid var(--vscode-focusBorder, var(--vscode-button-background))"
          : "none",
        outlineOffset: 2,
        transition: "background 0.15s",
      }}
    >
      <div
        style={{
          position: "absolute",
          top: 2,
          left: checked ? 18 : 2,
          width: 14,
          height: 14,
          borderRadius: "50%",
          background: "var(--vscode-button-foreground, #fff)",
          boxShadow: "0 1px 3px rgba(0,0,0,0.25)",
          transition: "left 0.15s",
        }}
      />
    </div>
  );
}

function Toggle({
  label,
  hint,
  checked,
  onChange,
  disabled,
}: {
  label: string;
  hint?: string;
  checked: boolean;
  onChange: (v: boolean) => void;
  disabled?: boolean;
}) {
  const hintId = useId();

  return (
    <label
      style={{
        display: "flex",
        alignItems: "flex-start",
        gap: 10,
        cursor: disabled ? "default" : "pointer",
        userSelect: "none",
        marginBottom: 12,
      }}
    >
      <input
        type="checkbox"
        checked={checked}
        disabled={disabled}
        onChange={(e) => onChange(e.target.checked)}
        style={{ display: "none" }}
      />
      <ToggleSwitch
        checked={checked}
        disabled={disabled}
        label={label}
        descriptionId={hint ? hintId : undefined}
        onKeyToggle={() => onChange(!checked)}
      />
      <div style={{ paddingTop: 1 }}>
        <div style={{ fontSize: 13, lineHeight: 1.3 }}>{label}</div>
        {hint && (
          <div
            id={hintId}
            style={{
              fontSize: 11,
              opacity: 0.55,
              marginTop: 2,
              lineHeight: 1.4,
            }}
          >
            {hint}
          </div>
        )}
      </div>
    </label>
  );
}

function DBTypeSelector({
  value,
  onChange,
}: {
  value: ConnectionType;
  onChange: (t: ConnectionType) => void;
}) {
  return (
    <div
      style={{
        display: "grid",
        gridTemplateColumns: "repeat(auto-fit, minmax(138px, 1fr))",
        gap: 10,
        marginBottom: 4,
      }}
    >
      {DB_TYPES.map(({ type, label, short, color }) => {
        const selected = value === type;
        return (
          <button
            key={type}
            type="button"
            title={label}
            aria-label={label}
            aria-pressed={selected}
            onClick={() => onChange(type)}
            style={{
              padding: "11px 12px 12px",
              minHeight: 92,
              borderRadius: 12,
              border: selected
                ? `1px solid ${color}`
                : "1px solid var(--vscode-panel-border)",
              background: selected
                ? `linear-gradient(180deg, ${color}2e 0%, ${color}18 100%)`
                : `linear-gradient(180deg, var(--vscode-editorWidget-background, var(--vscode-input-background)) 0%, ${color}10 100%)`,
              boxShadow: selected
                ? `0 0 0 1px ${color}22 inset`
                : "0 1px 0 rgba(255,255,255,0.04) inset",
              cursor: "pointer",
              display: "flex",
              flexDirection: "column",
              alignItems: "flex-start",
              justifyContent: "space-between",
              gap: 10,
              textAlign: "left",
              transition: "background 0.15s ease, border-color 0.15s ease",
            }}
          >
            <div
              style={{
                width: 36,
                height: 36,
                borderRadius: 10,
                background: selected ? color : `${color}24`,
                border: selected ? "none" : `1px solid ${color}55`,
                display: "flex",
                alignItems: "center",
                justifyContent: "center",
                fontSize: 11,
                fontWeight: 800,
                letterSpacing: 0.5,
                color: selected ? "#fff" : color,
                flexShrink: 0,
              }}
            >
              {short}
            </div>
            <div style={{ display: "grid", gap: 3, width: "100%" }}>
              <span
                style={{
                  fontSize: 12,
                  fontWeight: selected ? 700 : 600,
                  lineHeight: 1.25,
                  color: "var(--vscode-foreground)",
                }}
              >
                {label}
              </span>
            </div>
          </button>
        );
      })}
    </div>
  );
}

function getDefaultColor(): string {
  if (document.body.classList.contains("vscode-light")) {
    return "#000000";
  }
  return "#ffffff";
}

export function ConnectionFormView({
  existing,
  mcpAccessUnavailable = false,
}: Props): ReactElement {
  const isEdit = !!existing;
  const existingMongo = existing?.type === "mongodb" ? existing : undefined;
  const existingHasStoredSecret = existing?.hasStoredSecret ?? false;
  const hasStoredApiKey = existing?.hasStoredApiKey ?? false;
  const hasStoredSshPassword = existing?.hasStoredSshPassword ?? false;
  const hasStoredSshPrivateKey = existing?.hasStoredSshPrivateKey ?? false;
  const hasStoredSshPassphrase = existing?.hasStoredSshPassphrase ?? false;
  const hasStoredTlsKeyPassphrase =
    existing?.hasStoredTlsKeyPassphrase ?? false;
  const initialTlsMode = resolveConnectionTlsMode(existing ?? {});
  const initialPort =
    existing?.type === "pg" && existing.port === undefined
      ? ""
      : String(
          existing?.port ??
            DEFAULT_PORT_BY_CONNECTION_TYPE[existing?.type ?? "pg"],
        );
  const [connectionId] = useState(() => existing?.id ?? crypto.randomUUID());

  const [name, setName] = useState(existing?.name ?? "");
  // Empty means the tree icon follows the theme's icon color.
  const [color, setColor] = useState(existing?.color ?? "");
  const [type, setType] = useState<ConnectionType>(existing?.type ?? "pg");
  const [host, setHost] = useState(
    (existingMongo ? getMongoFormHost(existingMongo) : existing?.host) ??
      "localhost",
  );
  const [port, setPort] = useState(initialPort);
  const [portTouched, setPortTouched] = useState(false);
  const [database, setDatabase] = useState(existing?.database ?? "");
  const [username, setUsername] = useState(existing?.username ?? "");
  const [password, setPassword] = useState("");
  const [filePath, setFilePath] = useState(existing?.filePath ?? "");
  const [folder, setFolder] = useState(existing?.folder ?? "");
  const [connectionReadOnly, setConnectionReadOnly] = useState(
    existing?.readOnly ?? false,
  );
  const [mcpAccess, setMcpAccess] = useState(existing?.mcpAccess);

  const [oracleServiceName, setOracleServiceName] = useState(
    existing?.serviceName ?? existing?.database ?? "",
  );
  const [mongoConnectionUri, setMongoConnectionUri] = useState(
    getMongoFormUri(existingMongo ?? {}) ?? "",
  );
  const [mongoConnectionMode, setMongoConnectionMode] = useState<
    "uri" | "fields"
  >(resolveMongoConnectionMode(existingMongo ?? {}));
  const [mongoUriDatabase, setMongoUriDatabase] = useState(
    resolveMongoConnectionMode(existingMongo ?? {}) === "uri"
      ? (existingMongo?.database ?? "")
      : "",
  );
  const [redisConnectionMode, setRedisConnectionMode] = useState<
    "uri" | "fields"
  >(existing?.type === "redis" && existing.connectionUri ? "uri" : "fields");
  const [redisConnectionUri, setRedisConnectionUri] = useState(
    existing?.type === "redis" ? (existing.connectionUri ?? "") : "",
  );
  const [mongoScheme, setMongoScheme] = useState<"mongodb" | "mongodb+srv">(
    existingMongo?.mongoScheme ?? "mongodb",
  );
  const [mongoAuthMethod, setMongoAuthMethod] = useState<"none" | "password">(
    existingMongo?.mongoAuthMethod ??
      (existingMongo?.username ? "password" : "none"),
  );
  const [mongoAuthSource, setMongoAuthSource] = useState(
    existingMongo?.authSource ?? "",
  );
  const [mongoAuthMechanism, setMongoAuthMechanism] = useState(
    existingMongo?.authMechanism ?? "",
  );
  const [mongoReplicaSet, setMongoReplicaSet] = useState(
    existingMongo?.replicaSet ?? "",
  );
  const [mongoDirectConnection, setMongoDirectConnection] = useState(
    existingMongo?.directConnection === undefined
      ? "auto"
      : String(existingMongo.directConnection),
  );
  const [mongoTlsInherit, setMongoTlsInherit] = useState(
    existingMongo?.tls === undefined,
  );
  const [keepMongoUriCredentials, setKeepMongoUriCredentials] = useState(
    existingMongo?.hasStoredMongoUriCredentials ?? false,
  );
  const [clearPassword, setClearPassword] = useState(false);
  const [clearApiKey, setClearApiKey] = useState(false);
  const [clearAwsCredentials, setClearAwsCredentials] = useState(false);
  const [clearSshPassphrase, setClearSshPassphrase] = useState(false);
  const [clearTlsKeyPassphrase, setClearTlsKeyPassphrase] = useState(false);
  const [clearAmbiguousStoredUri, setClearAmbiguousStoredUri] = useState(false);
  const [pgTlsInherit, setPgTlsInherit] = useState(
    existing?.type === "pg" && existing.tls === undefined,
  );
  const [elasticAddressMode, setElasticAddressMode] = useState<
    "server" | "endpoint" | "cloud"
  >(
    existing?.cloudId
      ? "cloud"
      : existing?.type === "elasticsearch" &&
          !existing.endpoint &&
          !existing.connectionUri &&
          existing.host
        ? "server"
        : "endpoint",
  );
  const initialElasticAuthMode =
    existing?.type === "elasticsearch" && existing.username
      ? "password"
      : existing?.hasStoredApiKey || existing?.apiKey
        ? "apiKey"
        : "none";
  const [elasticAuthMode, setElasticAuthMode] = useState<
    "none" | "password" | "apiKey"
  >(initialElasticAuthMode);
  const [awsCredentialMode, setAwsCredentialMode] = useState<
    AwsCredentialMode | ""
  >(
    existing?.awsCredentialMode ??
      (existing?.type !== "dynamodb"
        ? "default"
        : existing.hasStoredAwsCredentials ||
            existing.hasStoredAwsKeyPair ||
            hasAwsCredentialMaterial(existing)
          ? "static"
          : ""),
  );
  const [keepConnectionUriCredentials, setKeepConnectionUriCredentials] =
    useState(existing?.hasStoredConnectionUriCredentials ?? false);
  const [elasticsearchEndpoint, setElasticsearchEndpoint] = useState(
    existing?.connectionUri ?? existing?.endpoint ?? "",
  );
  const [elasticsearchApiKey, setElasticsearchApiKey] = useState("");
  const [elasticsearchCloudId, setElasticsearchCloudId] = useState(
    existing?.cloudId ?? "",
  );
  const [awsRegion, setAwsRegion] = useState(existing?.awsRegion ?? "");
  const [awsAccessKeyId, setAwsAccessKeyId] = useState("");
  const [awsSecretAccessKey, setAwsSecretAccessKey] = useState("");
  const [awsSessionToken, setAwsSessionToken] = useState("");
  const [awsProfile, setAwsProfile] = useState(existing?.awsProfile ?? "");
  const [dynamoEndpoint, setDynamoEndpoint] = useState(
    existing?.endpoint ?? existing?.awsEndpoint ?? "",
  );
  const [awsStsEndpoint, setAwsStsEndpoint] = useState(
    existing?.awsStsEndpoint ?? "",
  );
  const [sshEnabled, setSshEnabled] = useState(!!existing?.ssh);
  const [sshHost, setSshHost] = useState(existing?.ssh?.host ?? "");
  const [sshPort, setSshPort] = useState(String(existing?.ssh?.port ?? 22));
  const [sshUsername, setSshUsername] = useState(existing?.ssh?.username ?? "");
  const [sshAuthMethod, setSshAuthMethod] = useState<ConnectionSshAuthMethod>(
    existing?.ssh?.authMethod ?? "privateKey",
  );
  const [sshHostVerificationMode, setSshHostVerificationMode] =
    useState<ConnectionSshHostVerificationMode>(
      existing?.ssh?.hostVerificationMode ?? "manual",
    );
  const [sshPassword, setSshPassword] = useState("");
  const [sshPrivateKey, setSshPrivateKey] = useState("");
  const [sshPassphrase, setSshPassphrase] = useState("");
  const [sshHostFingerprintSha256, setSshHostFingerprintSha256] = useState(
    existing?.ssh?.hostFingerprintSha256 ?? "",
  );

  const [tlsMode, setTlsMode] = useState<ConnectionTlsMode>(initialTlsMode);
  const [tlsTouched, setTlsTouched] = useState(false);
  const [tlsCaFilePath, setTlsCaFilePath] = useState(
    existing?.tls?.caFilePath ?? "",
  );
  const [tlsCertFilePath, setTlsCertFilePath] = useState(
    existing?.tls?.certFilePath ?? "",
  );
  const [tlsKeyFilePath, setTlsKeyFilePath] = useState(
    existing?.tls?.keyFilePath ?? "",
  );
  const [tlsKeyPassphrase, setTlsKeyPassphrase] = useState("");
  const [tlsServerNameOverride, setTlsServerNameOverride] = useState(
    existing?.tls?.serverNameOverride ?? "",
  );
  const typeDraftsRef = useRef<Partial<Record<ConnectionType, TypeDraft>>>({});

  const [useSecretStorage, setUseSecretStorage] = useState(
    isEdit ? (existing?.useSecretStorage ?? true) : true,
  );

  const [testState, setTestState] = useState<
    "idle" | "testing" | "ok" | "fail"
  >("idle");
  const [testError, setTestError] = useState("");
  const testStateRef = useRef(testState);
  testStateRef.current = testState;
  const testRequestIdRef = useRef<string | null>(null);
  const [nameError, setNameError] = useState("");
  const [saving, setSaving] = useState(false);
  const savingRef = useRef(false);

  const isSQLite = type === "sqlite";
  const isOracle = type === "oracle";
  const isMongo = type === "mongodb";
  const mongoUriMode = isMongo && mongoConnectionMode === "uri";
  const isRedis = type === "redis";
  const redisUriMode = isRedis && redisConnectionMode === "uri";
  const redisUriUsesTls =
    redisUriMode && /^rediss:\/\//i.test(redisConnectionUri.trim());
  const isElasticsearch = type === "elasticsearch";
  const isDynamo = type === "dynamodb";
  const hasStoredSecret = existingHasStoredSecret && existing?.type === type;
  const hasAnyAwsCredentialInput =
    awsAccessKeyId.trim().length > 0 ||
    awsSecretAccessKey.trim().length > 0 ||
    awsSessionToken.trim().length > 0;
  const hasStoredAwsKeyPair = existing?.hasStoredAwsKeyPair ?? false;
  const awsProfileSelected = isDynamo && awsCredentialMode === "profile";
  const tlsSupport = getConnectionTlsSupport(type);
  const supportsTls = tlsSupport !== undefined;
  const tlsEnabled = supportsTls && isConnectionTlsEnabled(tlsMode);
  const tlsUsesClientAuth = tlsEnabled && tlsMode === "mutualTls";
  const tlsUsesCaFile =
    tlsEnabled &&
    tlsSupport?.supportsCaFile === true &&
    tlsMode !== "requireTrustServerCertificate";
  const tlsShowsServerNameOverride =
    tlsEnabled &&
    tlsSupport?.supportsServerNameOverride === true &&
    tlsMode !== "requireTrustServerCertificate";
  const tlsShouldShowConfigFields =
    tlsUsesCaFile || tlsUsesClientAuth || tlsShowsServerNameOverride;
  const effectiveSshEnabled = !isSQLite && sshEnabled;
  const secretStorageLabel = "Store secrets in VS Code Secret Storage";
  const secretStorageHint = useSecretStorage
    ? "Secrets are saved in your OS keychain and will not appear in settings.json."
    : "Secrets will be saved in plaintext in settings.json. Enable to store them securely.";
  const secretStorageTarget = useSecretStorage
    ? "Will be stored securely in VS Code Secret Storage (OS keychain)."
    : "Will be stored in plaintext in settings.json.";
  const tlsServerNameOverrideHint =
    tlsMode === "requireVerifyFull"
      ? "Optional hostname used for TLS SNI and certificate hostname validation."
      : tlsMode === "requireVerifyCa"
        ? "Optional hostname used for TLS SNI when certificate host matching is relaxed."
        : "Optional hostname used for TLS SNI.";
  const sshTargetChanged =
    sshHost.trim() !== (existing?.ssh?.host?.trim() ?? "") ||
    (sshPort.trim() === "" ? 22 : Number(sshPort)) !==
      (existing?.ssh?.port ?? 22);
  const pinnedSshFingerprint =
    sshHostVerificationMode === "trustOnFirstUse" && sshTargetChanged
      ? ""
      : sshHostFingerprintSha256.trim();
  const sshFingerprintHint =
    sshHostVerificationMode === "trustOnFirstUse"
      ? pinnedSshFingerprint.length > 0
        ? `The first accepted SSH fingerprint is pinned automatically. Current pinned fingerprint: ${pinnedSshFingerprint}`
        : "The first successful SSH handshake when you connect will pin the discovered SHA256 fingerprint automatically, even if the database login then fails, and enforce it on future connections. Test Connection does not save a pin."
      : "Required. Paste the SHA256 fingerprint reported by OpenSSH.";
  const readOnlyHint =
    (type === "oracle"
      ? "Blocks table edits. The query editor allows one supported SELECT at a time and runs it in a read-only transaction. Autonomous transactions can still commit writes."
      : type === "mssql"
        ? "Blocks table edits. The query editor allows one supported SELECT at a time. SQL Server does not enforce a read-only transaction for these queries."
        : "Blocks table edits and limits query editor execution to read operations. Table data and schema browsing remain available.") +
    " This application safeguard does not replace database permissions; database-defined views, policies, and routines may have side effects even during reads.";
  const standardTlsModeHint =
    tlsMode === "disabled"
      ? "Connection encryption is disabled."
      : tlsMode === "requireVerifyFull"
        ? "Encrypt the connection and verify both the certificate chain and server hostname."
        : tlsMode === "requireVerifyCa"
          ? "Encrypt the connection and verify the certificate chain without strict hostname verification."
          : tlsMode === "requireTrustServerCertificate"
            ? "Encrypt the connection but accept self-signed or otherwise untrusted server certificates."
            : "Encrypt the connection and present a client certificate and private key to the server.";
  const tlsModeHint =
    type === "pg" && pgTlsInherit
      ? "Uses PostgreSQL client defaults, including PGSSLMODE from the VS Code environment. Select an explicit mode to override them."
      : isElasticsearch &&
          (elasticAddressMode === "cloud" ||
            (elasticAddressMode === "endpoint" &&
              /^https:\/\//i.test(elasticsearchEndpoint.trim())))
        ? tlsMode === "disabled"
          ? "HTTPS enables TLS with the client defaults. Select a TLS mode to configure certificate verification or client certificates."
          : standardTlsModeHint
        : isRedis && redisUriUsesTls
          ? tlsMode === "disabled"
            ? "The rediss:// URI enables TLS. This mode leaves certificate handling to Redis client defaults; choose a TLS mode to configure verification or client certificates."
            : `${standardTlsModeHint} The rediss:// URI already enables TLS; this mode applies its certificate settings.`
          : standardTlsModeHint;

  useEffect(
    () =>
      onMessage<{
        target: ConnectionFormBrowseTarget;
        filePath: string | null;
      }>("browseFileResult", (p) => {
        if (savingRef.current) return;
        if (p.filePath !== null) {
          switch (p.target) {
            case "filePath":
              setFilePath(p.filePath);
              break;
            case "tlsCaFile":
              setTlsCaFilePath(p.filePath);
              break;
            case "tlsCertFile":
              setTlsCertFilePath(p.filePath);
              break;
            case "tlsKeyFile":
              setTlsKeyFilePath(p.filePath);
              break;
          }
        }
      }),
    [],
  );

  useEffect(
    () =>
      onMessage<{
        requestId?: string;
        success: boolean;
        error?: string;
        message?: string;
      }>("testResult", (p) => {
        if (
          testStateRef.current !== "testing" ||
          !p.requestId ||
          p.requestId !== testRequestIdRef.current
        )
          return;
        testRequestIdRef.current = null;
        setTestState(p.success ? "ok" : "fail");
        setTestError(
          p.success
            ? (p.message ?? "Connection successful")
            : (p.error ?? "Connection failed"),
        );
      }),
    [],
  );

  useEffect(
    () =>
      onMessage<{ success: boolean; error?: string }>("saveResult", (p) => {
        savingRef.current = false;
        setSaving(false);
        if (p.success) {
          return;
        }
        setTestState("fail");
        setTestError(p.error ?? "Connection failed");
      }),
    [],
  );

  const handleTypeChange = (nextType: ConnectionType) => {
    if (nextType === type) return;
    typeDraftsRef.current[type] = {
      port,
      portTouched,
      password,
      clearPassword,
      tlsMode,
      tlsCaFilePath,
      tlsCertFilePath,
      tlsKeyFilePath,
      tlsKeyPassphrase,
      tlsServerNameOverride,
      pgTlsInherit,
      clearTlsKeyPassphrase,
      tlsTouched,
    };
    const original = existing?.type === nextType ? existing : undefined;
    const draft: TypeDraft = typeDraftsRef.current[nextType] ?? {
      port: original
        ? initialPort
        : String(DEFAULT_PORT_BY_CONNECTION_TYPE[nextType] || ""),
      portTouched: false,
      password: "",
      clearPassword: false,
      tlsMode: original ? initialTlsMode : "disabled",
      tlsCaFilePath: original?.tls?.caFilePath ?? "",
      tlsCertFilePath: original?.tls?.certFilePath ?? "",
      tlsKeyFilePath: original?.tls?.keyFilePath ?? "",
      tlsKeyPassphrase: "",
      tlsServerNameOverride: original?.tls?.serverNameOverride ?? "",
      pgTlsInherit: original?.type === "pg" && original.tls === undefined,
      clearTlsKeyPassphrase: false,
      tlsTouched: false,
    };
    setType(nextType);
    setPort(draft.port);
    setPortTouched(draft.portTouched);
    setPassword(draft.password);
    setClearPassword(draft.clearPassword);
    setTestState("idle");
    setTlsMode(draft.tlsMode);
    setTlsCaFilePath(draft.tlsCaFilePath);
    setTlsCertFilePath(draft.tlsCertFilePath);
    setTlsKeyFilePath(draft.tlsKeyFilePath);
    setTlsKeyPassphrase(draft.tlsKeyPassphrase);
    setTlsServerNameOverride(draft.tlsServerNameOverride);
    setPgTlsInherit(draft.pgTlsInherit);
    setClearTlsKeyPassphrase(draft.clearTlsKeyPassphrase);
    setTlsTouched(draft.tlsTouched);
  };

  const buildPayload = useCallback((): ConnectionFormSubmission => {
    const parsedSshPort = sshPort.trim() === "" ? 22 : Number(sshPort);
    const usesDatabasePort = isConnectionPortRelevant({
      type,
      mongoScheme: isMongo && !mongoUriMode ? mongoScheme : undefined,
      connectionUri: mongoUriMode
        ? mongoConnectionUri
        : redisUriMode
          ? redisConnectionUri
          : undefined,
      endpoint:
        isElasticsearch && elasticAddressMode === "endpoint"
          ? elasticsearchEndpoint
          : undefined,
      cloudId:
        isElasticsearch && elasticAddressMode === "cloud"
          ? elasticsearchCloudId
          : undefined,
    });
    const tlsConfig = supportsTls
      ? {
          mode: tlsMode,
          caFilePath:
            tlsUsesCaFile && tlsSupport.supportsCaFile
              ? tlsCaFilePath.trim() || undefined
              : undefined,
          certFilePath:
            tlsUsesClientAuth && tlsSupport.supportsClientCertificate
              ? tlsCertFilePath.trim() || undefined
              : undefined,
          keyFilePath:
            tlsUsesClientAuth && tlsSupport.supportsClientKey
              ? tlsKeyFilePath.trim() || undefined
              : undefined,
          keyPassphrase:
            tlsUsesClientAuth && tlsSupport.supportsClientKeyPassphrase
              ? tlsKeyPassphrase
              : undefined,
          serverNameOverride:
            tlsEnabled && tlsSupport.supportsServerNameOverride
              ? tlsServerNameOverride.trim() || undefined
              : undefined,
        }
      : undefined;

    return normalizeMongoConnectionConfig({
      id: connectionId,
      name: name.trim(),
      type,
      readOnly: connectionReadOnly,
      mcpAccess,
      folder: folder.trim() || undefined,
      color: color.trim() || undefined,
      useSecretStorage,
      hasStoredSecret: hasStoredSecret || undefined,
      hasStoredApiKey: hasStoredApiKey || undefined,
      clearPassword:
        isElasticsearch &&
        elasticAuthMode !== "password" &&
        elasticAuthMode !== initialElasticAuthMode
          ? true
          : hasStoredSecret
            ? clearPassword
            : undefined,
      clearApiKey:
        isElasticsearch &&
        (clearApiKey ||
          (elasticAuthMode !== "apiKey" &&
            elasticAuthMode !== initialElasticAuthMode)),
      clearSshPassphrase,
      clearTlsKeyPassphrase,
      clearAmbiguousStoredUri: clearAmbiguousStoredUri || undefined,
      clearAwsCredentials:
        isDynamo && awsCredentialMode !== "static" && awsCredentialMode !== "",
      ssh: effectiveSshEnabled
        ? {
            host: sshHost.trim() || undefined,
            port: parsedSshPort,
            username: sshUsername.trim() || undefined,
            authMethod: sshAuthMethod,
            hostVerificationMode: sshHostVerificationMode,
            password: sshAuthMethod === "password" ? sshPassword : undefined,
            privateKey:
              sshAuthMethod === "privateKey" ? sshPrivateKey : undefined,
            passphrase:
              sshAuthMethod === "privateKey" ? sshPassphrase : undefined,
            hostFingerprintSha256: pinnedSshFingerprint || undefined,
          }
        : undefined,
      hasStoredSshPassword: hasStoredSshPassword || undefined,
      hasStoredSshPrivateKey: hasStoredSshPrivateKey || undefined,
      hasStoredSshPassphrase: hasStoredSshPassphrase || undefined,
      hasStoredTlsKeyPassphrase: hasStoredTlsKeyPassphrase || undefined,
      ...(isSQLite
        ? {
            filePath: filePath.trim(),
          }
        : isDynamo
          ? {
              awsRegion: awsRegion.trim() || undefined,
              awsCredentialMode: awsCredentialMode || undefined,
              awsAccessKeyId:
                awsCredentialMode !== "static"
                  ? undefined
                  : awsAccessKeyId.trim() || undefined,
              awsSecretAccessKey:
                awsCredentialMode !== "static"
                  ? undefined
                  : awsSecretAccessKey.trim() || undefined,
              awsSessionToken:
                awsCredentialMode !== "static"
                  ? undefined
                  : awsSessionToken.trim() || undefined,
              awsProfile: awsProfileSelected
                ? awsProfile.trim() || undefined
                : undefined,
              endpoint: dynamoEndpoint.trim() || undefined,
              awsStsEndpoint: awsStsEndpoint.trim() || undefined,
            }
          : {
              host:
                redisUriMode ||
                (isElasticsearch && elasticAddressMode !== "server")
                  ? undefined
                  : host.trim(),
              port: usesDatabasePort
                ? (type === "pg" && port.trim() === "") ||
                  (existing?.type === type &&
                    existing.port === undefined &&
                    isConnectionPortRelevant(existing) &&
                    !portTouched)
                  ? undefined
                  : port.trim() === ""
                    ? DEFAULT_PORT_BY_CONNECTION_TYPE[type]
                    : Number(port)
                : undefined,
              database:
                redisUriMode || isElasticsearch ? undefined : database.trim(),
              username:
                redisUriMode ||
                (isElasticsearch && elasticAuthMode !== "password")
                  ? undefined
                  : username.trim(),
              password: redisUriMode
                ? undefined
                : isElasticsearch && elasticAuthMode !== "password"
                  ? ""
                  : password,
              tls:
                (isMongo && mongoTlsInherit) ||
                (type === "pg" && pgTlsInherit) ||
                (type !== "mongodb" &&
                  type !== "pg" &&
                  existing?.type === type &&
                  existing.tls === undefined &&
                  !tlsTouched &&
                  tlsMode === "disabled")
                  ? undefined
                  : tlsConfig,
              ...(isRedis
                ? {
                    connectionUri: redisUriMode
                      ? redisConnectionUri.trim() || undefined
                      : undefined,
                    keepConnectionUriCredentials:
                      redisUriMode && keepConnectionUriCredentials,
                  }
                : {}),
              ...(isMongo
                ? {
                    connectionUri: mongoUriMode
                      ? mongoConnectionUri.trim() || undefined
                      : undefined,
                    mongoConnectionMode,
                    database: mongoUriMode
                      ? mongoUriDatabase.trim() || undefined
                      : database.trim(),
                    mongoScheme: mongoUriMode ? undefined : mongoScheme,
                    mongoAuthMethod,
                    authSource:
                      mongoAuthMethod === "password"
                        ? mongoAuthSource.trim() || undefined
                        : undefined,
                    authMechanism:
                      mongoAuthMethod === "password"
                        ? (mongoAuthMechanism as
                            | "SCRAM-SHA-1"
                            | "SCRAM-SHA-256") || undefined
                        : undefined,
                    replicaSet: mongoReplicaSet.trim() || undefined,
                    directConnection:
                      mongoDirectConnection === "auto"
                        ? undefined
                        : mongoDirectConnection === "true",
                    keepMongoUriCredentials:
                      mongoUriMode && keepMongoUriCredentials,
                    keepConnectionUriCredentials: false,
                  }
                : {}),
              ...(isElasticsearch
                ? {
                    endpoint:
                      elasticAddressMode === "endpoint"
                        ? elasticsearchEndpoint.trim() || undefined
                        : undefined,
                    apiKey:
                      elasticAuthMode === "apiKey"
                        ? elasticsearchApiKey.trim() || undefined
                        : undefined,
                    cloudId:
                      elasticAddressMode === "cloud"
                        ? elasticsearchCloudId.trim() || undefined
                        : undefined,
                    keepConnectionUriCredentials,
                  }
                : {}),
              ...(isOracle
                ? {
                    serviceName: oracleServiceName.trim() || undefined,
                  }
                : {}),
            }),
    });
  }, [
    existing,
    connectionId,
    name,
    type,
    connectionReadOnly,
    mcpAccess,
    folder,
    color,
    useSecretStorage,
    hasStoredSecret,
    hasStoredApiKey,
    effectiveSshEnabled,
    hasStoredSshPassword,
    hasStoredSshPrivateKey,
    hasStoredSshPassphrase,
    hasStoredTlsKeyPassphrase,
    isSQLite,
    filePath,
    host,
    port,
    portTouched,
    database,
    awsProfile,
    awsRegion,
    awsAccessKeyId,
    awsSecretAccessKey,
    awsSessionToken,
    dynamoEndpoint,
    awsStsEndpoint,
    sshHost,
    sshPort,
    sshUsername,
    sshAuthMethod,
    sshHostVerificationMode,
    sshPassword,
    sshPrivateKey,
    sshPassphrase,
    pinnedSshFingerprint,
    username,
    password,
    supportsTls,
    tlsMode,
    tlsEnabled,
    tlsUsesClientAuth,
    tlsUsesCaFile,
    tlsSupport,
    tlsCaFilePath,
    tlsCertFilePath,
    tlsKeyFilePath,
    tlsKeyPassphrase,
    tlsServerNameOverride,
    isOracle,
    oracleServiceName,
    mongoConnectionUri,
    mongoUriDatabase,
    mongoUriMode,
    mongoConnectionMode,
    isRedis,
    redisUriMode,
    redisConnectionUri,
    mongoScheme,
    mongoAuthMethod,
    mongoAuthSource,
    mongoAuthMechanism,
    mongoReplicaSet,
    mongoDirectConnection,
    mongoTlsInherit,
    keepMongoUriCredentials,
    keepConnectionUriCredentials,
    clearPassword,
    clearApiKey,
    awsProfileSelected,
    awsCredentialMode,
    elasticAddressMode,
    elasticAuthMode,
    initialElasticAuthMode,
    pgTlsInherit,
    clearSshPassphrase,
    clearTlsKeyPassphrase,
    clearAmbiguousStoredUri,
    tlsTouched,
    elasticsearchEndpoint,
    elasticsearchApiKey,
    elasticsearchCloudId,
    isMongo,
    isElasticsearch,
    isDynamo,
  ]);

  const draftConfig = buildPayload();
  const targetKey = JSON.stringify([
    draftConfig.type,
    draftConfig.host,
    draftConfig.port,
    draftConfig.database,
    draftConfig.serviceName,
    draftConfig.username,
    draftConfig.connectionUri,
    draftConfig.endpoint,
    draftConfig.cloudId,
    draftConfig.awsRegion,
    draftConfig.awsCredentialMode,
    draftConfig.awsProfile,
    draftConfig.awsStsEndpoint,
    draftConfig.mongoConnectionMode,
    draftConfig.mongoScheme,
    draftConfig.mongoAuthMethod,
    draftConfig.authSource,
    draftConfig.authMechanism,
    draftConfig.replicaSet,
    draftConfig.directConnection,
    draftConfig.ssh && [
      draftConfig.ssh.host,
      draftConfig.ssh.port,
      draftConfig.ssh.username,
      draftConfig.ssh.authMethod,
      draftConfig.ssh.hostVerificationMode,
      draftConfig.ssh.hostFingerprintSha256,
    ],
    draftConfig.tls && [
      draftConfig.tls.mode,
      draftConfig.tls.caFilePath,
      draftConfig.tls.certFilePath,
      draftConfig.tls.keyFilePath,
      draftConfig.tls.serverNameOverride,
    ],
  ]);
  const initialTargetKey = useRef(targetKey);
  const keepsSavedCredentialTarget =
    !existing?.credentialBindingMismatch &&
    targetKey === initialTargetKey.current;
  const savedSecretHint = (label: string) =>
    keepsSavedCredentialTarget
      ? `Leave blank to keep the stored ${label} unchanged.`
      : `The saved ${label} will not be reused for the new target. Enter it again.`;
  const elasticsearchApiKeyHint =
    hasStoredApiKey && elasticsearchApiKey.length === 0
      ? clearApiKey
        ? "The saved API key will be removed unless you enter a replacement."
        : savedSecretHint("API key")
      : secretStorageTarget;
  const sshPasswordHint =
    hasStoredSshPassword && sshPassword.length === 0
      ? savedSecretHint("SSH password")
      : secretStorageTarget;
  const sshPrivateKeyHint =
    hasStoredSshPrivateKey && sshPrivateKey.length === 0
      ? savedSecretHint("SSH private key")
      : `Paste the OpenSSH or PEM private key. ${secretStorageTarget}`;
  const sshPassphraseHint =
    hasStoredSshPassphrase && sshPassphrase.length === 0
      ? savedSecretHint("SSH passphrase")
      : `Optional. ${secretStorageTarget}`;
  const tlsKeyPassphraseHint =
    hasStoredTlsKeyPassphrase && tlsKeyPassphrase.length === 0
      ? savedSecretHint("TLS client key passphrase")
      : `Optional. ${secretStorageTarget}`;
  const payloadKey = JSON.stringify(draftConfig, (key, value) =>
    key === "id" ? undefined : value,
  );
  const previousPayloadKey = useRef(payloadKey);
  useEffect(() => {
    if (previousPayloadKey.current !== payloadKey) {
      previousPayloadKey.current = payloadKey;
      if (testRequestIdRef.current) {
        testRequestIdRef.current = null;
        postMessage("cancelTestConnection");
      }
      setTestState("idle");
      setTestError("");
    }
  }, [payloadKey]);

  const validateSubmission = () => {
    const config = buildPayload();
    const formRequirements: Array<[boolean, string]> = [
      [
        (isOracle ||
          type === "mssql" ||
          (isElasticsearch && elasticAuthMode === "password")) &&
          !username.trim(),
        "Username is required for username/password authentication.",
      ],
      [isOracle && !host.trim(), "Host is required."],
      [
        isElasticsearch &&
          elasticAddressMode === "endpoint" &&
          !elasticsearchEndpoint.trim(),
        "Endpoint is required.",
      ],
      [
        isElasticsearch &&
          elasticAddressMode === "cloud" &&
          !elasticsearchCloudId.trim(),
        "Cloud ID is required.",
      ],
      [
        isElasticsearch &&
          elasticAuthMode === "apiKey" &&
          !elasticsearchApiKey.trim() &&
          (!hasStoredApiKey || clearApiKey),
        "API key is required for API key authentication.",
      ],
      [
        isDynamo && awsCredentialMode === "",
        "Choose an AWS credential source. The source for this older connection could not be determined.",
      ],
      [
        isDynamo && awsCredentialMode === "profile" && !awsProfile.trim(),
        "AWS profile is required.",
      ],
      [
        isDynamo &&
          awsCredentialMode === "static" &&
          !hasAnyAwsCredentialInput &&
          (!hasStoredAwsKeyPair || clearAwsCredentials),
        "Enter an AWS access key ID and secret access key.",
      ],
    ];
    const formError = formRequirements.find(([missing]) => missing)?.[1];
    if (formError) {
      setTestState("fail");
      setTestError(formError);
      return false;
    }
    const validation = validateConnectionConfig(config, {
      hasStoredAwsKeyPair:
        existing?.hasStoredAwsKeyPair === true && !clearAwsCredentials,
      hasStoredSshPassword:
        sshAuthMethod === "password" && existing?.hasStoredSshPassword === true,
      hasStoredSshPrivateKey:
        sshAuthMethod === "privateKey" &&
        existing?.hasStoredSshPrivateKey === true,
    });
    if (!validation.valid) {
      setTestState("fail");
      setTestError(validation.message ?? "Connection settings are invalid.");
      return false;
    }
    return true;
  };

  const handleTest = () => {
    if (savingRef.current) return;
    if (testState === "testing") {
      testRequestIdRef.current = null;
      setTestState("idle");
      setTestError("");
      postMessage("cancelTestConnection");
      return;
    }
    if (!name.trim()) {
      setNameError("Name is required");
      return;
    }
    if (!validateSubmission()) {
      return;
    }
    const requestId = crypto.randomUUID();
    testRequestIdRef.current = requestId;
    setTestState("testing");
    setTestError("");
    postMessage("testConnection", { ...buildPayload(), requestId });
  };

  const handleSave = () => {
    if (savingRef.current || testState === "testing") return;
    if (!name.trim()) {
      setNameError("Name is required");
      return;
    }
    if (!validateSubmission()) {
      return;
    }
    savingRef.current = true;
    setSaving(true);
    postMessage("saveConnection", buildPayload());
  };

  return (
    <fieldset
      aria-label="Connection settings"
      aria-busy={saving}
      disabled={saving}
      style={{
        maxWidth: 520,
        minWidth: 0,
        margin: "0 auto",
        padding: "20px 20px 40px",
        border: 0,
      }}
    >
      <Card>
        <CardHeader icon="tag" label="Identity" />
        <Field label="Connection Name" error={nameError}>
          <div
            style={{
              display: "flex",
              gap: 8,
              alignItems: "center",
              width: "100%",
            }}
          >
            <FocusInput
              aria-label="Connection name"
              value={name}
              onChange={(e) => {
                setName(e.target.value);
                setNameError("");
              }}
              placeholder="My Database"
              autoFocus
              style={{ flex: 1 }}
            />
            <div
              style={{
                display: "flex",
                alignItems: "center",
                justifyContent: "flex-end",
                gap: 8,
                flexShrink: 0,
                minWidth: 0,
              }}
            >
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  gap: 8,
                  flexShrink: 0,
                }}
              >
                <label
                  aria-label="Connection icon color"
                  style={{
                    display: "inline-flex",
                    alignItems: "center",
                    justifyContent: "center",
                    width: 28,
                    height: 28,
                    borderRadius: 8,
                    border:
                      "1px solid var(--vscode-input-border, var(--vscode-widget-border, #555))",
                    background: "var(--vscode-input-background)",
                    cursor: "pointer",
                    position: "relative",
                    flexShrink: 0,
                    overflow: "hidden",
                  }}
                >
                  <Icon
                    name="server"
                    size={16}
                    color={color || "var(--vscode-icon-foreground)"}
                  />
                  <input
                    type="color"
                    aria-label="Connection color"
                    value={color || getDefaultColor()}
                    onChange={(e) => setColor(e.target.value)}
                    style={{
                      opacity: 0,
                      position: "absolute",
                      inset: 0,
                      width: "100%",
                      height: "100%",
                      cursor: "pointer",
                      border: "none",
                      padding: 0,
                    }}
                  />
                </label>
                {color ? (
                  <button
                    type="button"
                    aria-label="Use theme color"
                    title="Use theme color"
                    onClick={() => setColor("")}
                    style={{
                      ...buildButtonStyle("ghost", { disabled: saving }),
                      width: 28,
                      height: 28,
                      padding: 0,
                      borderRadius: 8,
                    }}
                  >
                    <Icon name="discard" size={14} />
                  </button>
                ) : null}
              </div>
            </div>
          </div>
        </Field>
        <Field
          label="Folder"
          hint="Group this connection in the explorer. Leave empty to show at the root."
        >
          <FocusInput
            aria-label="Connection folder"
            value={folder}
            onChange={(e) => setFolder(e.target.value)}
            placeholder="Production"
          />
        </Field>
      </Card>

      <Card>
        <CardHeader icon="database" label="Database Type" />
        <DBTypeSelector value={type} onChange={handleTypeChange} />
      </Card>

      <Card>
        <CardHeader icon="shield" label="Access" />
        <Toggle
          label="Open connection as read-only"
          hint={readOnlyHint}
          checked={connectionReadOnly}
          disabled={saving}
          onChange={setConnectionReadOnly}
        />
        <Field
          label="MCP access"
          hint={
            mcpAccessUnavailable
              ? MCP_ACCESS_UNAVAILABLE_HINT
              : mcpAccess === "readWrite"
                ? `${MCP_ACCESS_HINT} ${connectionReadOnly ? MCP_WRITE_READ_ONLY_HINT : MCP_WRITE_HINT}`
                : MCP_ACCESS_HINT
          }
        >
          <FocusSelect
            aria-label="MCP access"
            // The stored value has no effect here, so it is not shown.
            value={mcpAccessUnavailable ? "none" : (mcpAccess ?? "none")}
            disabled={saving || mcpAccessUnavailable}
            onChange={(e) =>
              setMcpAccess(e.target.value as ConnectionMcpAccess)
            }
          >
            <option value="none">Not available to MCP clients</option>
            <option value="readOnly">Read-only: browse and read data</option>
            <option value="readWrite">
              Read and write: each write needs your confirmation
            </option>
          </FocusSelect>
        </Field>
      </Card>

      {existing?.credentialBindingMismatch && (
        <Card>
          <CardHeader icon="warning" label="Saved Credentials" />
          <p role="status">
            Saved credentials do not match this connection's target. Re-enter
            them or explicitly remove them before testing or saving.
          </p>
        </Card>
      )}

      {existing?.hasAmbiguousStoredUri && (
        <Card>
          <CardHeader icon="warning" label="Saved Connection URL" />
          <Toggle
            label="Remove saved connection URL"
            hint="The saved connection URL has ambiguous credentials and is not shown. Enter it again with percent-encoded credentials, or turn this on to remove it."
            checked={clearAmbiguousStoredUri}
            disabled={saving}
            onChange={setClearAmbiguousStoredUri}
          />
        </Card>
      )}

      <Card>
        <CardHeader icon="plug" label="Connection" />
        {isSQLite ? (
          <Field
            label="Database File Path"
            hint="Test Connection opens existing files read-only and checks write permissions; SQLite may use WAL sidecars. A database needing recovery may require Connect. For a new file it checks the runtime and directory; creation happens on Connect."
          >
            <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
              <FocusInput
                aria-label="Database file path"
                value={filePath}
                onChange={(e) => setFilePath(e.target.value)}
                placeholder="/absolute/path/to/database.db"
                style={{ flex: 1 }}
              />
              <button
                type="button"
                style={buildButtonStyle("secondary", { size: "sm" })}
                onClick={() =>
                  postMessage("browseFile", { target: "filePath" })
                }
              >
                Browse…
              </button>
            </div>
          </Field>
        ) : isDynamo ? (
          <>
            <Field label="Region" hint="AWS region, for example us-east-1.">
              <FocusInput
                aria-label="AWS region"
                value={awsRegion}
                onChange={(e) => setAwsRegion(e.target.value)}
                placeholder="us-east-1"
              />
            </Field>
            <Field
              label="Credentials"
              hint="Choose one source. Credentials from inactive methods are not used."
            >
              <FocusSelect
                aria-label="AWS credential source"
                value={awsCredentialMode}
                onChange={(e) =>
                  setAwsCredentialMode(e.target.value as AwsCredentialMode | "")
                }
              >
                {awsCredentialMode === "" && (
                  <option value="" disabled>
                    Choose a credential source
                  </option>
                )}
                <option value="default">Default AWS credential chain</option>
                <option value="profile">AWS profile</option>
                <option value="static">Access keys</option>
              </FocusSelect>
            </Field>
            <Toggle
              label={secretStorageLabel}
              hint={secretStorageHint}
              checked={useSecretStorage}
              onChange={setUseSecretStorage}
              disabled={saving}
            />
            {awsCredentialMode === "profile" && (
              <Field
                label="AWS Profile"
                hint="Uses a configured AWS profile. Saved static keys are removed when this method is saved."
              >
                <FocusInput
                  aria-label="AWS profile"
                  value={awsProfile}
                  onChange={(e) => setAwsProfile(e.target.value)}
                  placeholder="default"
                />
              </Field>
            )}
            <Field
              label="Endpoint"
              hint="Optional custom endpoint for DynamoDB Local or AWS-compatible services."
            >
              <FocusInput
                aria-label="DynamoDB endpoint"
                value={dynamoEndpoint}
                onChange={(e) => setDynamoEndpoint(e.target.value)}
                placeholder="http://localhost:8000"
              />
            </Field>
            <Field
              label="STS endpoint"
              hint="Optional. RapiDB verifies the AWS account of AWS endpoints through regional STS. If it is unreachable (for example a private subnet with an STS VPC endpoint without private DNS), enter that endpoint's HTTPS DNS name."
            >
              <FocusInput
                aria-label="AWS STS endpoint"
                value={awsStsEndpoint}
                onChange={(e) => setAwsStsEndpoint(e.target.value)}
                placeholder="https://vpce-….sts.us-east-1.vpce.amazonaws.com"
              />
            </Field>
            {awsCredentialMode === "static" && (
              <>
                <Field
                  label="Access Key ID"
                  hint={
                    hasStoredAwsKeyPair
                      ? keepsSavedCredentialTarget
                        ? "Leave both key fields blank to keep the saved pair, or enter both to replace it."
                        : "The saved AWS key pair will not be reused for the new target. Enter both keys again."
                      : undefined
                  }
                >
                  <FocusInput
                    aria-label="AWS access key id"
                    value={awsAccessKeyId}
                    onChange={(e) => setAwsAccessKeyId(e.target.value)}
                    placeholder="AKIA..."
                  />
                </Field>
                <Field label="Secret Access Key">
                  <FocusInput
                    aria-label="AWS secret access key"
                    value={awsSecretAccessKey}
                    onChange={(e) => setAwsSecretAccessKey(e.target.value)}
                    type="password"
                    placeholder="••••••••"
                  />
                </Field>
                <Field label="Session Token (optional)">
                  <FocusInput
                    aria-label="AWS session token"
                    value={awsSessionToken}
                    onChange={(e) => setAwsSessionToken(e.target.value)}
                    type="password"
                    placeholder="IQoJ..."
                  />
                </Field>
                {existing?.hasStoredAwsCredentials && (
                  <Toggle
                    label="Remove saved AWS credentials"
                    hint={
                      "Switch to the default AWS credential chain and remove the saved access keys when this connection is saved."
                    }
                    checked={clearAwsCredentials || awsProfileSelected}
                    disabled={saving || awsProfileSelected}
                    onChange={(value) => {
                      setClearAwsCredentials(value);
                      if (value) setAwsCredentialMode("default");
                    }}
                  />
                )}
              </>
            )}
          </>
        ) : (
          <>
            {isElasticsearch && (
              <Field label="Connection method">
                <FocusSelect
                  aria-label="Elasticsearch connection method"
                  value={elasticAddressMode}
                  onChange={(e) =>
                    setElasticAddressMode(
                      e.target.value as "server" | "endpoint" | "cloud",
                    )
                  }
                >
                  <option value="endpoint">Endpoint URL</option>
                  <option value="server">Host / Port</option>
                  <option value="cloud">Elastic Cloud ID</option>
                </FocusSelect>
              </Field>
            )}
            {isMongo && (
              <Field
                label="Connection method"
                hint="Each method keeps its draft while this form is open. Only the selected method is saved."
              >
                <FocusSelect
                  aria-label="MongoDB connection method"
                  value={mongoConnectionMode}
                  onChange={(e) =>
                    setMongoConnectionMode(e.target.value as "uri" | "fields")
                  }
                >
                  <option value="fields">Parameters</option>
                  <option value="uri">Connection string (URI)</option>
                </FocusSelect>
              </Field>
            )}
            {isRedis && (
              <Field
                label="Connection method"
                hint="Only the selected method is saved. URI mode uses credentials from the URI and clears separate username and password values. Saved URI credentials remain hidden while editing."
              >
                <FocusSelect
                  aria-label="Redis connection method"
                  value={redisConnectionMode}
                  onChange={(e) =>
                    setRedisConnectionMode(e.target.value as "uri" | "fields")
                  }
                >
                  <option value="fields">Parameters</option>
                  <option value="uri">Connection string (URI)</option>
                </FocusSelect>
              </Field>
            )}
            {!mongoUriMode &&
              !redisUriMode &&
              (!isElasticsearch || elasticAddressMode === "server") && (
                <>
                  {isMongo && (
                    <Field label="Connection scheme">
                      <FocusSelect
                        aria-label="MongoDB scheme"
                        value={mongoScheme}
                        onChange={(e) =>
                          setMongoScheme(
                            e.target.value as "mongodb" | "mongodb+srv",
                          )
                        }
                      >
                        <option value="mongodb">Standard (mongodb://)</option>
                        <option value="mongodb+srv">
                          DNS seed list (mongodb+srv://)
                        </option>
                      </FocusSelect>
                    </Field>
                  )}
                  <div style={{ display: "flex", gap: 8, marginBottom: 14 }}>
                    <div style={{ flex: 1 }}>
                      <FieldLabel>Host</FieldLabel>
                      <FocusInput
                        aria-label="Host"
                        value={host}
                        onChange={(e) => setHost(e.target.value)}
                        placeholder="localhost"
                      />
                    </div>
                    {!(isMongo && mongoScheme === "mongodb+srv") && (
                      <div style={{ width: 90 }}>
                        <FieldLabel>Port</FieldLabel>
                        <FocusInput
                          aria-label="Port"
                          value={port}
                          placeholder={
                            type === "pg"
                              ? "Default"
                              : String(DEFAULT_PORT_BY_CONNECTION_TYPE[type])
                          }
                          onChange={(e) => {
                            setPortTouched(true);
                            setPort(e.target.value);
                          }}
                          type="text"
                          inputMode="numeric"
                          pattern="[0-9]*"
                          style={
                            {
                              fontFamily:
                                "var(--vscode-editor-font-family, monospace)",
                              MozAppearance: "textfield",
                            } as CSSProperties
                          }
                        />
                      </div>
                    )}
                  </div>
                  {type === "pg" && (
                    <div
                      style={{
                        fontSize: 11,
                        opacity: 0.6,
                        marginTop: -8,
                        marginBottom: 14,
                      }}
                    >
                      Leave Port blank to keep PostgreSQL client defaults,
                      including PGPORT. Enter a port to override them.
                    </div>
                  )}
                  {isOracle && (
                    <Field
                      label="Service Name"
                      hint="Oracle service or PDB service name, for example XEPDB1. This field is not a SID."
                    >
                      <FocusInput
                        aria-label="Oracle service name"
                        value={oracleServiceName}
                        onChange={(e) => setOracleServiceName(e.target.value)}
                        placeholder="XEPDB1"
                      />
                    </Field>
                  )}
                  {!isElasticsearch && !isOracle && (
                    <Field
                      label="Database"
                      hint={
                        type === "mysql"
                          ? "Optional. Leave empty to browse the server without selecting a default database."
                          : type === "mssql"
                            ? "Optional. Leave empty to use the login's default database."
                            : type === "pg"
                              ? "Required initial database, for example postgres."
                              : isRedis
                                ? "Logical database number, for example 0."
                                : undefined
                      }
                    >
                      <FocusInput
                        aria-label="Database"
                        value={database}
                        onChange={(e) => setDatabase(e.target.value)}
                        placeholder={isRedis ? "0" : "mydb"}
                      />
                    </Field>
                  )}
                  {isMongo && (
                    <Field label="Authentication">
                      <FocusSelect
                        aria-label="MongoDB authentication"
                        value={mongoAuthMethod}
                        onChange={(e) =>
                          setMongoAuthMethod(
                            e.target.value as "none" | "password",
                          )
                        }
                      >
                        <option value="none">No authentication</option>
                        <option value="password">Username / Password</option>
                      </FocusSelect>
                    </Field>
                  )}
                  {!isElasticsearch &&
                    (!isMongo || mongoAuthMethod === "password") && (
                      <Field label="Username">
                        <FocusInput
                          aria-label="Username"
                          value={username}
                          onChange={(e) => setUsername(e.target.value)}
                          placeholder="admin"
                        />
                      </Field>
                    )}
                  {isMongo && (
                    <>
                      {mongoAuthMethod === "password" && (
                        <>
                          <Field
                            label="Authentication database"
                            hint={`Where the user was created. Automatic uses ${database.trim() || "admin"}. Set this to admin if the user was created in admin.`}
                          >
                            <FocusInput
                              aria-label="MongoDB authentication database"
                              value={mongoAuthSource}
                              onChange={(e) =>
                                setMongoAuthSource(e.target.value)
                              }
                              placeholder="Automatic"
                            />
                          </Field>
                          <Field label="Authentication mechanism">
                            <FocusSelect
                              aria-label="MongoDB authentication mechanism"
                              value={mongoAuthMechanism}
                              onChange={(e) =>
                                setMongoAuthMechanism(e.target.value)
                              }
                            >
                              <option value="">Automatic</option>
                              <option value="SCRAM-SHA-256">
                                SCRAM-SHA-256
                              </option>
                              <option value="SCRAM-SHA-1">SCRAM-SHA-1</option>
                            </FocusSelect>
                          </Field>
                        </>
                      )}
                      <Field label="Replica set">
                        <FocusInput
                          aria-label="MongoDB replica set"
                          value={mongoReplicaSet}
                          onChange={(e) => setMongoReplicaSet(e.target.value)}
                          placeholder="Optional"
                        />
                      </Field>
                      <Field label="Direct connection">
                        <FocusSelect
                          aria-label="MongoDB direct connection"
                          value={mongoDirectConnection}
                          onChange={(e) =>
                            setMongoDirectConnection(e.target.value)
                          }
                        >
                          <option value="auto">Automatic</option>
                          <option value="true">Enabled — single host</option>
                          <option value="false">
                            Disabled — discover topology
                          </option>
                        </FocusSelect>
                      </Field>
                      <Field
                        label="Connection string preview"
                        hint="Password is hidden."
                      >
                        <FocusInput
                          aria-label="MongoDB URI preview"
                          readOnly
                          value={buildMongoFieldsUri({
                            ...buildPayload(),
                            password: "********",
                          })}
                        />
                      </Field>
                    </>
                  )}
                </>
              )}
            {mongoUriMode && (
              <>
                <Field
                  label="Connection URI"
                  hint="The URI defines MongoDB hosts, credentials, authentication database and options. Supports mongodb:// and mongodb+srv://. Saved credentials are hidden when editing."
                >
                  <FocusInput
                    aria-label="MongoDB connection URI"
                    value={mongoConnectionUri}
                    onChange={(e) => setMongoConnectionUri(e.target.value)}
                    placeholder="mongodb://user:pass@localhost:27017/mydb"
                  />
                </Field>
                <Field
                  label="Working database override"
                  hint="Optional database for browsing and queries. Leaves the URI authentication database unchanged. Leave empty to use the URI database, or admin if none is specified."
                >
                  <FocusInput
                    aria-label="MongoDB working database override"
                    value={mongoUriDatabase}
                    onChange={(e) => setMongoUriDatabase(e.target.value)}
                    placeholder="Use URI database"
                  />
                </Field>
              </>
            )}
            {redisUriMode && (
              <Field
                label="Connection URI"
                hint="redis:// uses plain TCP unless a TLS mode is selected; rediss:// always enables TLS. TLS modes configure certificate handling. Saved credentials are hidden when editing."
              >
                <FocusInput
                  aria-label="Redis connection URI"
                  value={redisConnectionUri}
                  onChange={(e) => setRedisConnectionUri(e.target.value)}
                  placeholder="redis://user:pass@localhost:6379/0"
                />
              </Field>
            )}
            {redisUriMode && existing?.hasStoredConnectionUriCredentials && (
              <Toggle
                label="Keep saved URI credentials"
                hint="Reuse saved credentials only for the same connection target. Enter a complete URI to connect to a new target."
                checked={keepConnectionUriCredentials}
                disabled={saving}
                onChange={setKeepConnectionUriCredentials}
              />
            )}
            {mongoUriMode && existing?.hasStoredMongoUriCredentials && (
              <Toggle
                label="Keep saved URI credentials"
                hint="Reuse saved credentials only for the same connection target. Enter a complete URI to connect to a new target."
                checked={keepMongoUriCredentials}
                disabled={saving}
                onChange={setKeepMongoUriCredentials}
              />
            )}
            {isElasticsearch && (
              <>
                {elasticAddressMode === "endpoint" && (
                  <>
                    <Field
                      label="Endpoint"
                      hint="Full HTTP or HTTPS URL, including the port when needed. HTTPS always enables TLS."
                    >
                      <FocusInput
                        aria-label="Elasticsearch endpoint"
                        value={elasticsearchEndpoint}
                        onChange={(e) =>
                          setElasticsearchEndpoint(e.target.value)
                        }
                        placeholder="http://localhost:9200"
                      />
                    </Field>
                    {existing?.hasStoredConnectionUriCredentials && (
                      <Toggle
                        label="Keep saved endpoint credentials"
                        hint="Reuse saved credentials only for the same connection target. Enter a complete endpoint to connect to a new target."
                        checked={keepConnectionUriCredentials}
                        disabled={saving}
                        onChange={setKeepConnectionUriCredentials}
                      />
                    )}
                  </>
                )}
                {elasticAddressMode === "cloud" && (
                  <Field
                    label="Cloud ID"
                    hint="Elastic Cloud deployment identifier. HTTPS is configured by the client."
                  >
                    <FocusInput
                      aria-label="Elasticsearch cloud id"
                      value={elasticsearchCloudId}
                      onChange={(e) => setElasticsearchCloudId(e.target.value)}
                      placeholder="deployment-name:base64..."
                    />
                  </Field>
                )}
                <Field
                  label="Authentication"
                  hint={
                    elasticAuthMode === "none"
                      ? "No separate credentials are sent. Credentials embedded in the endpoint, if any, are used."
                      : undefined
                  }
                >
                  <FocusSelect
                    aria-label="Elasticsearch authentication"
                    value={elasticAuthMode}
                    onChange={(e) =>
                      setElasticAuthMode(
                        e.target.value as "none" | "password" | "apiKey",
                      )
                    }
                  >
                    <option value="none">None / endpoint credentials</option>
                    <option value="password">Username / Password</option>
                    <option value="apiKey">API key</option>
                  </FocusSelect>
                </Field>
                {elasticAuthMode === "password" && (
                  <Field label="Username">
                    <FocusInput
                      aria-label="Username"
                      value={username}
                      onChange={(e) => setUsername(e.target.value)}
                      placeholder="elastic"
                    />
                  </Field>
                )}
                {elasticAuthMode === "apiKey" && (
                  <>
                    <Field label="API Key" hint={elasticsearchApiKeyHint}>
                      <FocusInput
                        aria-label="Elasticsearch API key"
                        value={elasticsearchApiKey}
                        type="password"
                        onChange={(e) => setElasticsearchApiKey(e.target.value)}
                        placeholder="base64ApiKey"
                      />
                    </Field>
                    {hasStoredApiKey && (
                      <Toggle
                        label="Remove saved API key"
                        hint="The saved API key is removed unless you enter a replacement."
                        checked={clearApiKey}
                        disabled={saving}
                        onChange={(value) => {
                          setClearApiKey(value);
                          if (value) setElasticAuthMode("none");
                        }}
                      />
                    )}
                  </>
                )}
              </>
            )}
          </>
        )}
      </Card>

      {!isSQLite && !isDynamo && (
        <Card>
          <CardHeader
            icon="shield"
            label={
              isElasticsearch ? "Credentials & Security" : "Password & Security"
            }
          />

          <Toggle
            label={secretStorageLabel}
            hint={secretStorageHint}
            checked={useSecretStorage}
            onChange={setUseSecretStorage}
            disabled={saving}
          />

          {(!isMongo || (!mongoUriMode && mongoAuthMethod === "password")) &&
            !redisUriMode &&
            (!isElasticsearch || elasticAuthMode === "password") && (
              <>
                <Field
                  label="Password"
                  hint={
                    hasStoredSecret && password.length === 0
                      ? clearPassword
                        ? "The saved password will be removed unless you enter a replacement."
                        : savedSecretHint("password")
                      : useSecretStorage
                        ? "Will be stored securely in VS Code Secret Storage (OS keychain)"
                        : "Will be stored in plaintext in settings.json"
                  }
                >
                  <div style={{ position: "relative" }}>
                    <FocusInput
                      aria-label="Password"
                      value={password}
                      onChange={(e) => {
                        setPassword(e.target.value);
                        if (e.target.value) setClearPassword(false);
                      }}
                      type="password"
                      placeholder="••••••••"
                      style={{
                        fontFamily:
                          "var(--vscode-editor-font-family, monospace)",
                        paddingRight: 34,
                        borderColor: useSecretStorage
                          ? "var(--vscode-testing-iconPassed, #4ec94e)"
                          : "var(--vscode-inputValidation-warningBorder, #b89500)",
                      }}
                    />
                    <span
                      title={
                        useSecretStorage
                          ? "Stored in OS keychain"
                          : "Stored in plaintext"
                      }
                      style={{
                        position: "absolute",
                        right: 8,
                        top: "50%",
                        transform: "translateY(-50%)",
                        fontSize: 14,
                        pointerEvents: "none",
                        opacity: 0.75,
                      }}
                    >
                      {useSecretStorage ? "🔒" : "⚠️"}
                    </span>
                  </div>
                </Field>
                {hasStoredSecret && (
                  <Toggle
                    label="Remove saved password"
                    hint="Leave the password field blank to remove it; a new password replaces it."
                    checked={clearPassword}
                    disabled={saving}
                    onChange={setClearPassword}
                  />
                )}
              </>
            )}

          {isMongo && (
            <Toggle
              label="Use MongoDB TLS defaults / URI settings"
              hint="Preserves tls/ssl URI options and the secure default of mongodb+srv. Turn off to set TLS mode and verification below. URI certificate files remain fallbacks while TLS is enabled."
              checked={mongoTlsInherit}
              disabled={saving}
              onChange={setMongoTlsInherit}
            />
          )}
          <div
            style={{
              borderTop: "1px solid var(--vscode-panel-border)",
              paddingTop: 14,
              marginTop: 4,
            }}
          >
            {supportsTls && tlsSupport && !(isMongo && mongoTlsInherit) ? (
              <>
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 6,
                    marginBottom: 10,
                  }}
                >
                  <Icon name="lock" size={11} style={{ opacity: 0.45 }} />
                  <span
                    style={{
                      fontSize: 11,
                      fontWeight: 700,
                      textTransform: "uppercase",
                      letterSpacing: 0.5,
                      opacity: 0.45,
                    }}
                  >
                    Encryption
                  </span>
                </div>

                <Field
                  hint={tlsModeHint}
                  style={{ marginBottom: tlsEnabled ? 8 : 14 }}
                >
                  <div style={{ position: "relative" }}>
                    <FocusSelect
                      aria-label="TLS mode"
                      value={
                        type === "pg" && pgTlsInherit ? "inherit" : tlsMode
                      }
                      onChange={(e) => {
                        setTlsTouched(true);
                        setPgTlsInherit(e.target.value === "inherit");
                        setTlsMode(
                          e.target.value === "inherit"
                            ? "disabled"
                            : (e.target.value as ConnectionTlsMode),
                        );
                      }}
                      style={{ paddingLeft: 28 }}
                    >
                      {type === "pg" && (
                        <option value="inherit">
                          Client defaults (environment)
                        </option>
                      )}
                      {tlsSupport.modes.map((mode) => (
                        <option key={mode} value={mode}>
                          {mode === "disabled" &&
                          (redisUriUsesTls ||
                            (isElasticsearch &&
                              (elasticAddressMode === "cloud" ||
                                (elasticAddressMode === "endpoint" &&
                                  /^https:\/\//i.test(
                                    elasticsearchEndpoint.trim(),
                                  )))))
                            ? "URI defaults (TLS enabled)"
                            : TLS_MODE_LABELS[mode]}
                        </option>
                      ))}
                    </FocusSelect>
                    <span
                      style={{
                        position: "absolute",
                        left: 9,
                        top: "50%",
                        transform: "translateY(-50%)",
                        width: 7,
                        height: 7,
                        borderRadius: "50%",
                        background: TLS_MODE_COLORS[tlsMode],
                        pointerEvents: "none",
                        boxShadow: `0 0 0 2px ${TLS_MODE_COLORS[tlsMode]}44`,
                      }}
                    />
                  </div>
                </Field>

                {tlsShouldShowConfigFields && (
                  <div
                    style={{
                      border: "1px solid var(--vscode-panel-border)",
                      borderRadius: 6,
                      padding: "10px 12px 0",
                      marginBottom: 14,
                      background:
                        "var(--vscode-editorWidget-background, var(--vscode-input-background))",
                    }}
                  >
                    {tlsUsesCaFile && (
                      <Field
                        label="CA Certificate"
                        hint="Optional PEM/CRT bundle used to validate the server certificate chain."
                      >
                        <div
                          style={{
                            display: "flex",
                            gap: 8,
                            alignItems: "center",
                          }}
                        >
                          <FocusInput
                            aria-label="TLS CA certificate file"
                            value={tlsCaFilePath}
                            onChange={(e) => setTlsCaFilePath(e.target.value)}
                            placeholder="/path/to/ca.pem"
                            style={{
                              flex: 1,
                              fontFamily:
                                "var(--vscode-editor-font-family, monospace)",
                              fontSize: 12,
                            }}
                          />
                          <button
                            type="button"
                            style={buildButtonStyle("secondary", {
                              size: "sm",
                            })}
                            onClick={() =>
                              postMessage("browseFile", { target: "tlsCaFile" })
                            }
                          >
                            Browse…
                          </button>
                        </div>
                      </Field>
                    )}

                    {tlsUsesClientAuth &&
                      tlsSupport.supportsClientCertificate && (
                        <Field
                          label="Client Certificate"
                          hint="PEM or CRT file presented to the server for mutual TLS."
                        >
                          <div
                            style={{
                              display: "flex",
                              gap: 8,
                              alignItems: "center",
                            }}
                          >
                            <FocusInput
                              aria-label="TLS client certificate file"
                              value={tlsCertFilePath}
                              onChange={(e) =>
                                setTlsCertFilePath(e.target.value)
                              }
                              placeholder="/path/to/client.crt"
                              style={{
                                flex: 1,
                                fontFamily:
                                  "var(--vscode-editor-font-family, monospace)",
                                fontSize: 12,
                              }}
                            />
                            <button
                              type="button"
                              style={buildButtonStyle("secondary", {
                                size: "sm",
                              })}
                              onClick={() =>
                                postMessage("browseFile", {
                                  target: "tlsCertFile",
                                })
                              }
                            >
                              Browse…
                            </button>
                          </div>
                        </Field>
                      )}
                    {tlsUsesClientAuth && hasStoredTlsKeyPassphrase && (
                      <Toggle
                        label="Remove saved TLS key passphrase"
                        hint="Leave the passphrase blank to remove it; a replacement takes priority."
                        checked={clearTlsKeyPassphrase}
                        disabled={saving}
                        onChange={setClearTlsKeyPassphrase}
                      />
                    )}

                    {tlsUsesClientAuth && tlsSupport.supportsClientKey && (
                      <Field
                        label="Client Key"
                        hint="Private key file for mutual TLS."
                      >
                        <div
                          style={{
                            display: "flex",
                            gap: 8,
                            alignItems: "center",
                          }}
                        >
                          <FocusInput
                            aria-label="TLS client key file"
                            value={tlsKeyFilePath}
                            onChange={(e) => setTlsKeyFilePath(e.target.value)}
                            placeholder="/path/to/client.key"
                            style={{
                              flex: 1,
                              fontFamily:
                                "var(--vscode-editor-font-family, monospace)",
                              fontSize: 12,
                            }}
                          />
                          <button
                            type="button"
                            style={buildButtonStyle("secondary", {
                              size: "sm",
                            })}
                            onClick={() =>
                              postMessage("browseFile", {
                                target: "tlsKeyFile",
                              })
                            }
                          >
                            Browse…
                          </button>
                        </div>
                      </Field>
                    )}

                    {tlsUsesClientAuth &&
                      tlsSupport.supportsClientKeyPassphrase && (
                        <Field
                          label="Key Passphrase"
                          hint={tlsKeyPassphraseHint}
                        >
                          <FocusInput
                            aria-label="TLS client key passphrase"
                            value={tlsKeyPassphrase}
                            onChange={(e) =>
                              setTlsKeyPassphrase(e.target.value)
                            }
                            type="password"
                            placeholder="Optional"
                            style={{
                              fontFamily:
                                "var(--vscode-editor-font-family, monospace)",
                            }}
                          />
                        </Field>
                      )}

                    {tlsShowsServerNameOverride && (
                      <Field
                        label="Server Name Override"
                        hint={tlsServerNameOverrideHint}
                      >
                        <FocusInput
                          aria-label="TLS server name override"
                          value={tlsServerNameOverride}
                          onChange={(e) =>
                            setTlsServerNameOverride(e.target.value)
                          }
                          placeholder="db.example.com"
                        />
                      </Field>
                    )}
                  </div>
                )}
              </>
            ) : null}
          </div>
        </Card>
      )}

      {!isSQLite && (
        <Card>
          <CardHeader icon="server-process" label="SSH Tunnel" />
          <Toggle
            label="Connect through SSH bastion"
            hint="Tunnel the database connection through a bastion host. SSH credentials follow the Secret Storage setting."
            checked={effectiveSshEnabled}
            disabled={saving}
            onChange={setSshEnabled}
          />

          {isMongo && (
            <div
              style={{
                fontSize: 11,
                opacity: 0.58,
                marginTop: -2,
                marginBottom: 12,
                lineHeight: 1.4,
              }}
            >
              MongoDB over SSH supports only single-host direct connections in
              v1.
            </div>
          )}

          {effectiveSshEnabled && (
            <>
              <div style={{ display: "flex", gap: 8, marginBottom: 14 }}>
                <div style={{ flex: 1 }}>
                  <FieldLabel>SSH Host</FieldLabel>
                  <FocusInput
                    aria-label="SSH host"
                    value={sshHost}
                    onChange={(e) => setSshHost(e.target.value)}
                    placeholder="bastion.example.com"
                  />
                </div>
                <div style={{ width: 90 }}>
                  <FieldLabel>SSH Port</FieldLabel>
                  <FocusInput
                    aria-label="SSH port"
                    value={sshPort}
                    onChange={(e) => setSshPort(e.target.value)}
                    type="text"
                    inputMode="numeric"
                    pattern="[0-9]*"
                    style={
                      {
                        fontFamily:
                          "var(--vscode-editor-font-family, monospace)",
                        MozAppearance: "textfield",
                      } as CSSProperties
                    }
                  />
                </div>
              </div>

              <Field label="SSH Username">
                <FocusInput
                  aria-label="SSH username"
                  value={sshUsername}
                  onChange={(e) => setSshUsername(e.target.value)}
                  placeholder="tunnel"
                />
              </Field>

              <Field label="SSH Authentication">
                <FocusSelect
                  aria-label="SSH auth method"
                  value={sshAuthMethod}
                  onChange={(e) =>
                    setSshAuthMethod(e.target.value as ConnectionSshAuthMethod)
                  }
                >
                  <option value="privateKey">Private key</option>
                  <option value="password">Password</option>
                </FocusSelect>
              </Field>

              <Field label="SSH Host Verification">
                <FocusSelect
                  aria-label="SSH host verification mode"
                  value={sshHostVerificationMode}
                  onChange={(e) =>
                    setSshHostVerificationMode(
                      e.target.value as ConnectionSshHostVerificationMode,
                    )
                  }
                >
                  <option value="manual">Enter fingerprint manually</option>
                  <option value="trustOnFirstUse">Trust on first use</option>
                </FocusSelect>
              </Field>

              {sshAuthMethod === "password" ? (
                <Field label="SSH Password" hint={sshPasswordHint}>
                  <FocusInput
                    aria-label="SSH password"
                    value={sshPassword}
                    onChange={(e) => setSshPassword(e.target.value)}
                    type="password"
                    placeholder="••••••••"
                    style={{
                      fontFamily: "var(--vscode-editor-font-family, monospace)",
                    }}
                  />
                </Field>
              ) : (
                <>
                  <Field label="SSH Private Key" hint={sshPrivateKeyHint}>
                    <FocusTextArea
                      aria-label="SSH private key"
                      value={sshPrivateKey}
                      onChange={(e) => setSshPrivateKey(e.target.value)}
                      placeholder="-----BEGIN OPENSSH PRIVATE KEY-----\n..."
                      spellCheck={false}
                    />
                  </Field>
                  <Field label="SSH Passphrase" hint={sshPassphraseHint}>
                    <FocusInput
                      aria-label="SSH passphrase"
                      value={sshPassphrase}
                      onChange={(e) => setSshPassphrase(e.target.value)}
                      type="password"
                      placeholder="Optional"
                      style={{
                        fontFamily:
                          "var(--vscode-editor-font-family, monospace)",
                      }}
                    />
                  </Field>
                  {hasStoredSshPassphrase && (
                    <Toggle
                      label="Remove saved SSH passphrase"
                      hint="Leave the passphrase blank to remove it; a replacement takes priority."
                      checked={clearSshPassphrase}
                      disabled={saving}
                      onChange={setClearSshPassphrase}
                    />
                  )}
                </>
              )}

              {sshHostVerificationMode === "manual" ? (
                <Field label="SSH Host Fingerprint" hint={sshFingerprintHint}>
                  <FocusInput
                    aria-label="SSH host fingerprint SHA256"
                    value={sshHostFingerprintSha256}
                    onChange={(e) =>
                      setSshHostFingerprintSha256(e.target.value)
                    }
                    placeholder="SHA256:7lN2WRjpaHWna/5VrB0IlGDQRNZz4EA2TB76MLsK+X8"
                    style={{
                      fontFamily: "var(--vscode-editor-font-family, monospace)",
                    }}
                  />
                </Field>
              ) : (
                <Field label="SSH Host Fingerprint" hint={sshFingerprintHint}>
                  {pinnedSshFingerprint ? (
                    <button
                      type="button"
                      style={buildButtonStyle("secondary", { size: "sm" })}
                      disabled={saving}
                      onClick={() => setSshHostFingerprintSha256("")}
                    >
                      Reset pinned fingerprint
                    </button>
                  ) : null}
                </Field>
              )}
            </>
          )}
        </Card>
      )}

      {testState !== "idle" && (
        <div
          style={{
            marginBottom: 10,
            padding: "8px 12px",
            borderRadius: 5,
            fontSize: 12,
            display: "flex",
            alignItems: "center",
            gap: 7,
            ...(testState === "ok"
              ? {
                  background: "rgba(50,180,50,0.1)",
                  color: "var(--vscode-testing-iconPassed, #4ec94e)",
                  border: "1px solid rgba(50,180,50,0.25)",
                }
              : testState === "fail"
                ? {
                    background: "var(--vscode-inputValidation-errorBackground)",
                    color: "var(--vscode-errorForeground)",
                    border:
                      "1px solid var(--vscode-inputValidation-errorBorder)",
                  }
                : { opacity: 0.6 }),
          }}
        >
          {testState === "testing" && (
            <>
              <Icon name="sync" size={13} spin /> Testing connection…
            </>
          )}
          {testState === "ok" && (
            <>
              <Icon
                name="check"
                size={13}
                color="var(--vscode-testing-iconPassed)"
              />
              {testError}
            </>
          )}
          {testState === "fail" && <>✗ {testError}</>}
        </div>
      )}

      <div style={{ display: "flex", gap: 6, alignItems: "center" }}>
        <button
          type="button"
          style={buildButtonStyle("primary", {
            disabled: !name.trim() || saving || testState === "testing",
            size: "md",
          })}
          disabled={!name.trim() || saving || testState === "testing"}
          onClick={handleSave}
        >
          {saving ? "Saving…" : isEdit ? "Save Changes" : "Create Connection"}
        </button>
        <button
          type="button"
          style={buildButtonStyle(
            testState === "testing" ? "danger" : "secondary",
            { size: "md", disabled: saving },
          )}
          disabled={saving}
          onClick={handleTest}
        >
          {testState === "testing" ? "Cancel Testing" : "Test Connection"}
        </button>
        <button
          type="button"
          style={buildButtonStyle("ghost", {
            disabled: saving || testState === "testing",
            size: "md",
          })}
          disabled={saving || testState === "testing"}
          onClick={() => {
            if (!saving) postMessage("cancel");
          }}
        >
          Cancel
        </button>
      </div>
    </fieldset>
  );
}
