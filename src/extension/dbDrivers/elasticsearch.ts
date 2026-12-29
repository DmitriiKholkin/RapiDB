import { createHmac, randomBytes } from "node:crypto";
import type { ConnectionOptions as TlsConnectionOptions } from "node:tls";
import { HttpConnection, UndiciConnection } from "@elastic/transport";
import {
  getElasticsearchTlsEndpointError,
  isConnectionTlsEnabled,
  resolveConnectionTlsMode,
} from "../../shared/connectionConfig";
import { ELASTICSEARCH_READ_BUDGET } from "../../shared/safetyContracts";
import { isRecord } from "../../shared/webviewContracts/shared";
import type { ConnectionConfig } from "../connectionManager";
import {
  getRuntimeOverrides,
  getSshHttpAgentTransport,
  getTlsServername,
} from "../driverRuntimeConfig";
import { resolveConnectionTlsSettings } from "../services/connectionTls";
import { createOwnedSshConnectionAgentFactory } from "../services/sshConnectionAgent";
import {
  connectionLossSummary,
  toConnectionLossError,
  unopenedConnectionReason,
} from "../utils/connectionLoss";
import { asSentence, errorMessage } from "../utils/errorHandling";
import { JsonNumericPrecisionError } from "../utils/jsonWriteSafety";
import { allowReadOnlyQuery, denyReadOnlyQuery } from "../utils/readOnlyGuards";
import {
  formatDatetimeForDisplay,
  normalizeSqlDatetimeOffsetSpacing,
} from "./BaseDBDriver";
import { Client, errors } from "./clients/elasticsearch";
import { deleteRowsSequentially } from "./deleteOutcomes";
import {
  drainElasticsearchCleanup,
  ElasticsearchBrowsingSnapshotExpiredError,
  ElasticsearchPitSession,
} from "./elasticsearchPitSession";
import {
  ElasticsearchSerializer,
  JsonDuplicateKeyError,
  parseElasticsearchDocument,
  parseElasticsearchRequestBody,
  parseOriginalElasticsearchDocument,
  stringifyElasticsearchJson,
} from "./elasticsearchSerializer";
import { getMetadataContext } from "./metadataCancellation";
import {
  MutationNotExecutedError,
  prepareWrite,
  writeNeverSent,
} from "./mutationExecutionState";
import {
  applyFilters,
  applySort,
  createNoSqlUnsupportedMetadataHandlers,
  exactFilterValues,
  flattenRootRecord,
  inferColumnsFromRows,
  mapRowToQueryRow,
  pageRows,
  stringifyCommandPayload,
  sumWriteReportCounts,
  unsupported,
} from "./nosqlUtils";
import {
  firstScriptRequestFailure,
  isQueryNotSent,
  isServerReportedQueryError,
  markQueryNoEffect,
  markQueryNotSent,
  withReportedQueryError,
} from "./queryErrorOutcome";
import {
  markRequestRefusal,
  markRetryableRequestRefusal,
} from "./requestRefusal";
import {
  DriverTimeoutError,
  type DriverTimeoutSettingsProvider,
  getDefaultDriverTimeoutSettings,
  getQueryRemainingTimeoutMs,
  isQueryAbort,
  throwIfQueryCancelled,
  throwIfTransactionCancelled,
} from "./timeout";
import type {
  ColumnMeta,
  ColumnTypeMeta,
  DatabaseInfo,
  DriverDeleteRowsRequest,
  DriverEntityManifest,
  DriverInsertRowRequest,
  DriverMutationResult,
  DriverOperationContext,
  DriverQueryResultSet,
  DriverTableExportChunk,
  DriverTableExportRequest,
  DriverTablePageRequest,
  DriverTablePageResult,
  DriverUpdateRowOutcome,
  DriverUpdateRowsRequest,
  FilterExpression,
  IDBDriver,
  IndexMeta,
  MutationPreviewData,
  QueryExecutionOptions,
  QueryResult,
  QueryWriteReport,
  SchemaInfo,
  TableInfo,
  TransactionOperation,
  TypeCategory,
} from "./types";
import { resolveFilterOperators, withStatementResultSets } from "./types";
import {
  completeDriverUpdateRowsResult,
  failedDriverUpdateRows,
} from "./updateRowOutcomes";

const ELASTICSEARCH_UNSUPPORTED_METADATA =
  createNoSqlUnsupportedMetadataHandlers("Elasticsearch");

const ELASTICSEARCH_ENTITY_MANIFEST: DriverEntityManifest = {
  dbObjectKinds: ["table"],
  tableSections: {
    columns: "supported",
    constraints: "not_applicable",
    indexes: "not_applicable",
    triggers: "not_applicable",
  },
};

type ElasticsearchRestMethod = "GET" | "POST" | "PUT" | "DELETE";

/** The client keeps only the text of a failed connect; this keeps the error itself as the cause. */
class DirectConnection extends UndiciConnection {
  override async request(params: never, options: never): Promise<never> {
    let failure: unknown;
    const { pool } = this;
    const traced = Object.create(this, {
      pool: {
        value: {
          request: async (...sent: Parameters<typeof pool.request>) => {
            try {
              return await pool.request(...sent);
            } catch (error) {
              failure = error;
              throw error;
            }
          },
        },
      },
    }) as this;
    try {
      return (await super.request.apply(traced, [params, options])) as never;
    } catch (error) {
      const reason = unopenedConnectionReason(failure);
      if (reason !== undefined && error instanceof Error) {
        error.message = reason;
        error.cause = failure;
      }
      throw error;
    }
  }
}

class SshTlsHttpConnection extends HttpConnection {
  override buildRequestObject(
    ...args: Parameters<HttpConnection["buildRequestObject"]>
  ): ReturnType<HttpConnection["buildRequestObject"]> {
    const request = super.buildRequestObject(...args);
    return this.url.protocol === "https:"
      ? { ...request, ...this.tls }
      : request;
  }
}

const ELASTICSEARCH_REPORTED_ITEM_ERRORS = 20;
const ELASTICSEARCH_READ_ONLY_QUERY_REASON =
  '[RapiDB] Read-only Elasticsearch connections allow only GET requests, POST _search requests, and opening or closing a point in time (POST /<index>/_pit without a body, DELETE /_pit with a body of only its "id").';
const MAX_ELASTICSEARCH_BROWSING_SNAPSHOTS = 8;
const READ_ONLY_PIT_MAX_KEEP_ALIVE_MS = 10 * 60_000;
const READ_ONLY_PIT_DEFAULT_KEEP_ALIVE = "1m";
const MAX_READ_ONLY_PITS = 20;
const ELASTICSEARCH_TIME_UNIT_MS: Readonly<Record<string, number>> = {
  d: 86_400_000,
  h: 3_600_000,
  m: 60_000,
  s: 1000,
  ms: 1,
  micros: 1e-3,
  nanos: 1e-6,
};

function elasticsearchDurationMs(value: string): number | undefined {
  const match = /^(\d+)(d|h|m|s|ms|micros|nanos)$/.exec(value);
  return match
    ? Number(match[1]) * ELASTICSEARCH_TIME_UNIT_MS[match[2]]
    : undefined;
}

function readOnlyRefusal(message: string): Error {
  return markQueryNotSent(markRequestRefusal(new Error(message))) as Error;
}

function readOnlyParameterRefusal(
  command: Pick<ElasticsearchRestCommand, "method" | "path" | "queryParams">,
): string | undefined {
  return command.queryParams.has("refresh")
    ? `[RapiDB] Read-only Elasticsearch queries do not send the refresh query parameter (${command.method} ${command.path}): Elasticsearch refreshes the shards for it, which changes what searches see. Send the request without it.`
    : undefined;
}

const READ_ONLY_PIT_DISCONNECT_CLOSE_MS = 1000;

const READ_ONLY_PIT_ANSWERED_IDS = 3;

type ReadOnlyPitLease = {
  openedId: string;
  ids: Set<string>;
  expiresAt: number;
  pinned: number;
  forgotten: boolean;
};
type ReadOnlyPitRegistry = {
  pits: Map<string, ReadOnlyPitLease>;
  opening: number;
};

const readOnlyPitRegistries = new Map<string, ReadOnlyPitRegistry>();

function readOnlyPitRegistryFor(connectionId: string): ReadOnlyPitRegistry {
  let registry = readOnlyPitRegistries.get(connectionId);
  if (!registry) {
    registry = { pits: new Map(), opening: 0 };
    readOnlyPitRegistries.set(connectionId, registry);
  }
  return registry;
}

function releaseReadOnlyPitRegistry(connectionId: string): void {
  const registry = readOnlyPitRegistries.get(connectionId);
  if (registry && registry.pits.size === 0 && registry.opening === 0) {
    readOnlyPitRegistries.delete(connectionId);
  }
}

function sweepReadOnlyPitRegistries(): void {
  const now = Date.now();
  for (const [connectionId, registry] of readOnlyPitRegistries) {
    for (const [id, pit] of registry.pits) {
      if (pit.expiresAt <= now && pit.pinned === 0) {
        registry.pits.delete(id);
        pit.forgotten = true;
      }
    }
    releaseReadOnlyPitRegistry(connectionId);
  }
}

function closedPitReply(
  error: unknown,
): { succeeded?: unknown; num_freed?: unknown } | undefined {
  if (!(error instanceof errors.ResponseError) || error.statusCode !== 404)
    return undefined;
  const body = error.body as
    | { succeeded?: unknown; num_freed?: unknown; error?: unknown }
    | undefined;
  return body?.succeeded === false && body.error === undefined
    ? body
    : undefined;
}
const ELASTICSEARCH_COMPATIBILITY_HEADERS = {
  accept: "application/vnd.elasticsearch+json; compatible-with=8",
  "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
} as const;

interface ElasticsearchRestCommand {
  method: ElasticsearchRestMethod;
  path: string;
  pathSegments: string[];
  queryParams: URLSearchParams;
  body?: unknown;
}

export const ELASTICSEARCH_SORT_VALUES_TYPE = "search_after";

export const ELASTICSEARCH_SUPPORTED_REQUESTS =
  'Supported requests: PUT /<index> (create), DELETE /<index>, GET or PUT /<index>/_mapping or /_settings, GET or POST /<index>/_search or /_search, GET /<index>/_doc/<id>, PUT or POST /<index>/_doc/<id>, POST /<index>/_doc, POST /<index>/_update/<id>, DELETE /<index>/_doc/<id>, POST /_aliases, POST /<index>/_pit?keep_alive=<time> (open a point in time) and DELETE /_pit with {"id": "<pit id>"} (close it). Send several as a script, one request after another.';

type ElasticsearchVersionTokens = {
  _version?: unknown;
  _seq_no?: unknown;
  _primary_term?: unknown;
};

function versionTokensOf(
  document: ElasticsearchVersionTokens,
): ElasticsearchVersionTokens {
  return Object.fromEntries(
    (["_version", "_seq_no", "_primary_term"] as const)
      .filter((key) => document[key] !== undefined)
      .map((key) => [key, document[key]]),
  );
}

const ELASTICSEARCH_GET_COLUMNS: ReadonlySet<string> = new Set([
  "_id",
  "_index",
  "_version",
  "_seq_no",
  "_primary_term",
  "found",
  "_source",
  "fields",
]);

function describeUnsupportedRestCommand(
  command: Pick<ElasticsearchRestCommand, "method" | "path" | "pathSegments">,
): string {
  const endpoint = command.pathSegments.find((segment) =>
    segment.startsWith("_"),
  );
  const why =
    endpoint === "_bulk"
      ? " _bulk is not supported: its items run one by one and its reply does not settle what took effect as a whole."
      : endpoint === "_update_by_query" ||
          endpoint === "_delete_by_query" ||
          endpoint === "_reindex"
        ? ` ${endpoint} is not supported: it changes documents one by one and can stop part-way.`
        : endpoint === "_refresh"
          ? " To make a write visible to searches at once, add ?refresh=wait_for (or ?refresh=true) to the write request itself."
          : endpoint === "_create"
            ? " To create a document only if it does not exist, use PUT /<index>/_doc/<id>?op_type=create."
            : "";
  return `Unsupported Elasticsearch REST command: ${command.method} ${command.path}.${why} ${ELASTICSEARCH_SUPPORTED_REQUESTS}`;
}

interface ElasticsearchDocumentTarget {
  index: string;
  id: string;
  routing?: string;
  if_seq_no: number;
  if_primary_term: number;
}

interface ElasticsearchMutationIdentity {
  target: ElasticsearchDocumentTarget;
  indexUuid: string;
  epoch: number;
  completeSource: boolean;
}

interface ElasticsearchReadIdentity {
  table: string;
  indexUuids: ReadonlyMap<string, string>;
  completeSourceIndexes: ReadonlySet<string>;
}

type ElasticsearchIndexSettings = Awaited<
  ReturnType<Client["indices"]["getSettings"]>
>;

type ElasticsearchPitMetadata = {
  window: number;
  unknownWindow: boolean;
  identity: ElasticsearchReadIdentity;
};

type ElasticsearchBrowsingSnapshot = {
  key: string;
  matchAllCount?: number;
  reader?: ElasticsearchPitSession;
  metadata?: ElasticsearchPitMetadata;
};

function isElasticsearchIndexUuid(value: unknown): value is string {
  return typeof value === "string" && /^[A-Za-z0-9_-]{22}$/.test(value);
}

function elasticsearchIdsQuery(
  filters: readonly FilterExpression[],
): { ids: { values: string[] } } | undefined {
  const ids = exactFilterValues(filters, "_id");
  return ids && ids.length <= ELASTICSEARCH_READ_BUDGET.hardCap
    ? { ids: { values: ids.filter(Boolean) } }
    : undefined;
}

const ELASTICSEARCH_DOCUMENT_DROPPED =
  'The document was not saved: Elasticsearch accepted the request but answered "noop" and stored nothing. Most likely an ingest pipeline of the index dropped the document.';

/** Unlike a noop update, a dropped document has a negative version. */
function wasDocumentDropped(response: {
  result?: unknown;
  _version?: unknown;
}): boolean {
  return response.result === "noop" && Number(response._version) < 0;
}

interface ElasticsearchInsertTargets {
  [index: string]:
    | {
        aliases?: Record<string, unknown>;
        settings?: { index?: { uuid?: unknown } };
      }
    | undefined;
}

function writtenDocument({
  index,
  id,
  routing,
}: ElasticsearchDocumentTarget): ElasticsearchWrittenDocument {
  return {
    _index: index,
    _id: id,
    ...(routing === undefined ? {} : { routing }),
  };
}

function isIndexMissing(error: unknown): boolean {
  return (
    error instanceof errors.ResponseError &&
    error.statusCode === 404 &&
    elasticsearchErrorType(error) === "index_not_found_exception"
  );
}

function elasticsearchErrorType(error: errors.ResponseError): unknown {
  return (error.body as { error?: { type?: unknown } } | undefined)?.error
    ?.type;
}

/** Missing rights, as opposed to a cluster or proxy that could not answer. */
function isMetadataRefusal(error: unknown): boolean {
  return (
    error instanceof errors.ResponseError &&
    error.statusCode === 403 &&
    elasticsearchErrorType(error) !== undefined
  );
}

/** The client puts the whole body of a proxy's error page into the message. */
function responseReason(error: unknown): string {
  if (!(error instanceof errors.ResponseError)) return errorMessage(error);
  return elasticsearchErrorType(error) !== undefined
    ? `Elasticsearch answered with HTTP ${error.statusCode}: ${error.message}`
    : `The server answered with HTTP ${error.statusCode}, not with an Elasticsearch reply. A proxy in front of it may be the cause.`;
}

function mutationCheckFailure(error: unknown): string {
  if (isIndexMissing(error)) return "The index no longer exists.";
  return (
    unopenedConnectionReason(error) ??
    connectionLossSummary(error) ??
    responseReason(error)
  );
}

function explainConnectionLoss(error: unknown): unknown {
  return toConnectionLossError(error, errorMessage(error)) ?? error;
}

const ELASTICSEARCH_SOURCE_UPDATE_BLOCK_REASON =
  "Elasticsearch updates require a complete stored _source. Refresh the table and check the concrete index's source configuration and metadata permissions.";

/** How long a finished write waits for its index to be refreshed. */
const REFRESH_WAIT_MS = 5_000;
/** The driver has to answer before the operation's own time limit does. */
const REFRESH_DEADLINE_MARGIN_MS = 250;
/** Elasticsearch refuses a request line over 4096 bytes. */
const MAX_REFRESH_TARGET_BYTES = 3_000;

interface ElasticsearchWrittenDocument {
  _index: string;
  _id: string;
  routing?: string;
  /** Absent when the answer to the write was lost. */
  confirmed?: true;
}

const SOURCE_INDEX_SETTINGS = {
  include_defaults: true,
  flat_settings: true,
  local: false,
} as const;

function sourceIndexMetadata(response: unknown, index: string) {
  if (!isRecord(response) || !Object.hasOwn(response, index)) return undefined;
  const entry = response[index];
  return isRecord(entry) ? entry : undefined;
}

function sourceIndexUuid(entry: ReturnType<typeof sourceIndexMetadata>) {
  return isRecord(entry?.settings) ? entry.settings["index.uuid"] : undefined;
}

function hasCompleteStoredSource(
  entry: ReturnType<typeof sourceIndexMetadata>,
): boolean {
  if (!entry || !isRecord(entry.settings) || !isRecord(entry.mappings))
    return false;
  const { settings, mappings, defaults } = entry;
  if (defaults !== undefined && !isRecord(defaults)) return false;
  if (Object.hasOwn(mappings, "_doc")) return false;
  const source = Object.hasOwn(mappings, "_source") ? mappings._source : {};
  if (!isRecord(source)) return false;
  for (const [key, value] of Object.entries(source)) {
    switch (key) {
      case "enabled":
        if (value !== true) return false;
        break;
      case "mode":
        if (value !== "stored") return false;
        break;
      case "includes":
      case "excludes":
        if (!Array.isArray(value) || value.length !== 0) return false;
        break;
      default:
        return false;
    }
  }
  const setting = (name: string) =>
    Object.hasOwn(settings, name) ? settings[name] : defaults?.[name];
  const mode = setting("index.mapping.source.mode");
  return (
    (typeof mode === "string" && mode.toLowerCase() === "stored") ||
    (mode === undefined && setting("index.mode") === "standard")
  );
}

// Never leaves the extension host, so a webview cannot forge a row identity.
const ROW_IDENTITY_SECRET = randomBytes(32);

/**
 * The key is the same for every driver of one connection to one target, so an
 * unchanged document keeps its `_identity` after a reconnect and staged edits
 * find their row again. Another connection or an edited target gets another key.
 */
function rowIdentityKey(config: ConnectionConfig): Buffer {
  // Over SSH the config names a local port that changes with every tunnel.
  const target = getRuntimeOverrides(config)?.configuredTarget ?? config;
  return createHmac("sha256", ROW_IDENTITY_SECRET)
    .update(
      JSON.stringify([
        config.id,
        config.cloudId ?? null,
        target.connectionUri ?? null,
        target.endpoint ?? null,
        target.host ?? null,
        target.port ?? null,
        isConnectionTlsEnabled(resolveConnectionTlsMode(config)),
        // A proxy can choose the cluster by this name.
        config.tls?.serverNameOverride ?? null,
        config.ssh
          ? [config.ssh.host, config.ssh.port, config.ssh.username]
          : null,
        config.username ?? null,
        config.apiKey ?? null,
      ]),
    )
    .digest();
}

/** The rows on screen are of another index: a conflict, resolved by Refresh. */
class IndexGenerationChangedError extends MutationNotExecutedError {}

export class ElasticsearchDriver implements IDBDriver {
  private client: Client | null = null;
  private connected = false;
  private readonly pitReaders = new Set<ElasticsearchPitSession>();
  private readonly readOnlyPitOpens = new Set<Promise<void>>();
  private readonly browsingSnapshots = new WeakMap<
    AbortSignal,
    ElasticsearchBrowsingSnapshot
  >();
  private readonly activeBrowsingReaders = new Set<ElasticsearchPitSession>();
  /** The index generations behind each table when it was last read. */
  private readonly readGenerations = new Map<
    string,
    ReadonlyMap<string, string>
  >();
  private connectionEpoch = 0;
  private connectionAbortController?: AbortController;
  private readonly identityKey: Buffer;
  /** The registry is shared by connection id, also with the driver of a connection check. */
  private usedReadOnlyPits = false;
  private readonly rowsWithCompleteSource = new WeakSet<
    Record<string, unknown>
  >();

  constructor(
    private readonly config: ConnectionConfig,
    private readonly timeoutSettingsProvider: DriverTimeoutSettingsProvider = getDefaultDriverTimeoutSettings,
  ) {
    this.identityKey = rowIdentityKey(config);
  }

  private get readOnlyPitRegistry(): ReadOnlyPitRegistry {
    return readOnlyPitRegistryFor(this.config.id);
  }

  private get readOnlyPits(): Map<string, ReadOnlyPitLease> {
    return readOnlyPitRegistries.get(this.config.id)?.pits ?? new Map();
  }

  async connect(): Promise<void> {
    if (this.connected) {
      return;
    }
    const endpointError = getElasticsearchTlsEndpointError(this.config);
    if (endpointError) throw new Error(endpointError);
    const epoch = ++this.connectionEpoch;
    this.connectionAbortController?.abort();
    const abortController = new AbortController();
    this.connectionAbortController = abortController;
    let client: Client | undefined;
    try {
      const protocol = isConnectionTlsEnabled(
        resolveConnectionTlsMode(this.config),
      )
        ? "https"
        : "http";
      const node =
        this.config.connectionUri ??
        this.config.endpoint ??
        `${protocol}://${this.formatUrlHost(this.config.host || "localhost")}:${this.config.port ?? 9200}`;
      const sshAgentTransport = getSshHttpAgentTransport(this.config);
      const tlsSettings = await resolveConnectionTlsSettings(
        this.config,
        abortController.signal,
      );
      this.assertConnectionEpoch(epoch);
      const createOwnedAgent = sshAgentTransport
        ? await createOwnedSshConnectionAgentFactory()
        : undefined;
      this.assertConnectionEpoch(epoch);
      client = new Client({
        Serializer: ElasticsearchSerializer,
        maxRetries: 0,
        Connection: sshAgentTransport ? SshTlsHttpConnection : DirectConnection,
        node: this.config.cloudId ? undefined : node,
        headers: ELASTICSEARCH_COMPATIBILITY_HEADERS,
        cloud: this.config.cloudId
          ? {
              id: this.config.cloudId,
            }
          : undefined,
        agent:
          sshAgentTransport && createOwnedAgent
            ? (options: { url: URL; tls?: TlsConnectionOptions | null }) =>
                createOwnedAgent(
                  options.url.protocol === "https:"
                    ? sshAgentTransport.httpsAgent
                    : sshAgentTransport.httpAgent,
                  options.url.protocol === "https:",
                  options.tls,
                )
            : undefined,
        auth: this.config.username
          ? {
              username: this.config.username,
              password: this.config.password ?? "",
            }
          : this.config.apiKey
            ? {
                apiKey: this.config.apiKey,
              }
            : undefined,
        tls: tlsSettings
          ? {
              rejectUnauthorized: tlsSettings.rejectUnauthorized,
              ca: tlsSettings.ca,
              cert: tlsSettings.cert,
              key: tlsSettings.key,
              passphrase: tlsSettings.passphrase,
              servername: tlsSettings.servername,
              checkServerIdentity: tlsSettings.checkServerIdentity,
            }
          : getTlsServername(this.config)
            ? { servername: getTlsServername(this.config) }
            : undefined,
      });
      this.client = client;
      this.assertConnectionEpoch(epoch);
      if (!(await client.ping())) {
        throw new Error(
          "Elasticsearch ping failed: the endpoint did not respond as an Elasticsearch cluster.",
        );
      }
      this.assertConnectionEpoch(epoch);
      this.connected = true;
    } catch (error) {
      if (client) {
        if (this.client === client) {
          this.client = null;
          this.connected = false;
        }
        await client.close().catch(() => undefined);
      }
      throw error;
    } finally {
      if (this.connectionAbortController === abortController) {
        this.connectionAbortController = undefined;
      }
    }
  }

  private formatUrlHost(host: string): string {
    return host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
  }

  private assertConnectionEpoch(epoch: number): void {
    if (epoch !== this.connectionEpoch) {
      throw new DOMException(
        "Elasticsearch connection attempt cancelled",
        "AbortError",
      );
    }
  }

  async disconnect(): Promise<void> {
    this.connectionEpoch += 1;
    this.connectionAbortController?.abort();
    this.connectionAbortController = undefined;
    const client = this.client;
    this.client = null;
    this.connected = false;
    this.readGenerations.clear();
    await Promise.all([
      drainElasticsearchCleanup(
        Promise.allSettled(
          [...this.pitReaders].map((reader) => reader.close()),
        ),
        100,
      ),
      client && this.usedReadOnlyPits
        ? this.closeReadOnlyPits(client)
        : undefined,
    ]);
    if (client) {
      // close() waits for running requests and gives no way to end them.
      const connections = [
        ...(client.connectionPool?.connections ?? []),
      ] as unknown as {
        pool?: { destroy?: () => unknown };
        agent?: { destroy?: () => unknown };
      }[];
      await drainElasticsearchCleanup(
        Promise.resolve().then(() => client.close()),
        1000,
      );
      for (const { pool, agent } of connections)
        void Promise.resolve((pool ?? agent)?.destroy?.()).catch(
          () => undefined,
        );
    }
  }

  private async closeReadOnlyPits(client: Client): Promise<void> {
    if (this.readOnlyPitOpens.size > 0) {
      await drainElasticsearchCleanup(
        Promise.allSettled([...this.readOnlyPitOpens]),
        READ_ONLY_PIT_DISCONNECT_CLOSE_MS,
      );
    }
    this.pruneReadOnlyPits();
    const leases = [...new Set(this.readOnlyPits.values())];
    if (leases.length === 0) return;
    const controller = new AbortController();
    const timer = setTimeout(
      () => controller.abort(),
      READ_ONLY_PIT_DISCONNECT_CLOSE_MS,
    );
    try {
      await Promise.allSettled(
        leases.map(async (lease) => {
          const id = [...lease.ids].at(-1);
          if (id === undefined) return;
          try {
            await client.closePointInTime(
              { id },
              { signal: controller.signal },
            );
          } catch (error) {
            if (!closedPitReply(error)) return;
          }
          if (this.readOnlyPits.get(id) === lease) this.forgetReadOnlyPit(id);
        }),
      );
    } finally {
      clearTimeout(timer);
    }
  }

  isConnected(): boolean {
    return this.connected;
  }

  getEntityManifest(): DriverEntityManifest {
    return ELASTICSEARCH_ENTITY_MANIFEST;
  }

  getCapabilities() {
    return {
      tabularRead: "nosql" as const,
      queryMode: "text" as const,
      supportsMutations: true,
      readOnlyQueryGuard: (queryText: string) =>
        this.decideReadOnlyQuery(queryText),
      schemaMutationGuard: (queryText: string) =>
        this.mayChangeDiscoverableIndices(queryText),
      editorPresentation: {
        formatOnOpen: false,
        editorLanguage: "plaintext" as const,
      },
    };
  }

  private mayChangeDiscoverableIndices(queryText: string): boolean {
    try {
      return this.parseRestCommands(queryText).some((command) => {
        const [index, endpoint] = command.pathSegments;
        if (
          command.pathSegments.length === 1 &&
          (command.method === "PUT" || command.method === "DELETE") &&
          !(command.method === "DELETE" && index === "_pit")
        ) {
          return true;
        }

        if (command.method === "POST" && index === "_aliases") {
          return true;
        }

        if (
          index &&
          (command.method === "PUT" || command.method === "POST") &&
          endpoint === "_doc" &&
          (command.pathSegments.length === 2 ||
            command.pathSegments.length === 3)
        ) {
          return true;
        }

        if (
          index &&
          command.method === "POST" &&
          endpoint === "_update" &&
          command.pathSegments.length === 3
        ) {
          return true;
        }

        return (
          command.method === "PUT" &&
          command.pathSegments.length === 2 &&
          (endpoint === "_mapping" || endpoint === "_settings")
        );
      });
    } catch {
      return false;
    }
  }

  private decideReadOnlyQuery(queryText: string) {
    const trimmed = queryText.trim().replace(/;+$/, "");
    if (!trimmed) {
      return denyReadOnlyQuery(ELASTICSEARCH_READ_ONLY_QUERY_REASON);
    }

    try {
      const statements = this.splitRestStatements(trimmed);
      if (statements.length === 0) {
        return denyReadOnlyQuery(ELASTICSEARCH_READ_ONLY_QUERY_REASON);
      }

      let refusal: string | undefined;
      for (const statement of statements) {
        const command = this.parseRestCommand(statement);
        if (!command || !this.isReadOnlyRestCommand(command)) {
          return denyReadOnlyQuery(ELASTICSEARCH_READ_ONLY_QUERY_REASON);
        }
        refusal ??= readOnlyParameterRefusal(command);
      }
      return refusal === undefined
        ? allowReadOnlyQuery()
        : denyReadOnlyQuery(refusal);
    } catch (error: unknown) {
      return denyReadOnlyQuery(errorMessage(error));
    }
  }

  private isReadOnlyRestCommand(command: ElasticsearchRestCommand): boolean {
    const [firstSegment, secondSegment, thirdSegment] = command.pathSegments;
    if (command.method === "GET") {
      return true;
    }

    if (
      command.method === "POST" &&
      command.pathSegments.length === 2 &&
      secondSegment === "_pit"
    )
      return command.body === undefined;
    if (command.method === "DELETE")
      return this.pitIdToClose(command) !== undefined;

    return (
      command.method === "POST" &&
      ((command.pathSegments.length === 1 && firstSegment === "_search") ||
        (secondSegment === "_search" && thirdSegment === undefined))
    );
  }

  private pitIdToClose(command: ElasticsearchRestCommand): string | undefined {
    const body = this.commandBodyAsObject(command.body);
    return command.method === "DELETE" &&
      command.pathSegments.length === 1 &&
      command.pathSegments[0] === "_pit" &&
      body !== undefined &&
      Object.keys(body).length === 1 &&
      typeof body.id === "string" &&
      body.id.length > 0
      ? body.id
      : undefined;
  }

  private assertReadOnlyPitKeepAlive(command: ElasticsearchRestCommand): void {
    const kind = this.resolveRestCommandKind(command);
    const label = `${command.method} ${command.path}`;
    if (kind === "openPit") {
      const values = command.queryParams.getAll("keep_alive");
      if (values.length > 0)
        this.readOnlyKeepAliveMs(
          values.length === 1 ? values[0] : undefined,
          label,
        );
    } else if (
      kind === "search" &&
      isRecord(command.body) &&
      isRecord(command.body.pit) &&
      command.body.pit.keep_alive !== undefined
    ) {
      this.readOnlyKeepAliveMs(command.body.pit.keep_alive, label);
    }
  }

  private readOnlyKeepAliveMs(value: unknown, label: string): number {
    const ms =
      typeof value === "string" ? elasticsearchDurationMs(value) : undefined;
    if (ms === undefined || ms > READ_ONLY_PIT_MAX_KEEP_ALIVE_MS) {
      throw readOnlyRefusal(
        `${label}: a read-only query keeps a point in time alive for at most 10 minutes: give one keep_alive of at most 10m, such as 1m or 30s.`,
      );
    }
    return ms;
  }

  private async openReadOnlyPit<T extends { id: string }>(
    command: ElasticsearchRestCommand,
    queryParams: Record<string, unknown>,
    open: (querystring: Record<string, unknown>) => Promise<T>,
  ): Promise<T> {
    const label = `${command.method} ${command.path}`;
    this.pruneReadOnlyPits();
    const counted = readOnlyPitRegistries.get(this.config.id);
    if (
      counted &&
      new Set(counted.pits.values()).size + counted.opening >=
        MAX_READ_ONLY_PITS
    ) {
      throw readOnlyRefusal(
        `${label}: read-only queries keep at most ${MAX_READ_ONLY_PITS} points in time open on a connection. Close one they opened with DELETE /_pit, or wait until its keep_alive has passed.`,
      );
    }
    const keepAlive =
      command.queryParams.get("keep_alive") ?? READ_ONLY_PIT_DEFAULT_KEEP_ALIVE;
    const keepAliveMs = this.readOnlyKeepAliveMs(keepAlive, label);
    const registry = this.readOnlyPitRegistry;
    this.usedReadOnlyPits = true;
    registry.opening += 1;
    const opened = (async () => {
      let response: T;
      try {
        response = await open({ ...queryParams, keep_alive: keepAlive });
      } finally {
        registry.opening -= 1;
      }
      if (typeof response.id === "string") {
        registry.pits.set(response.id, {
          openedId: response.id,
          ids: new Set([response.id]),
          expiresAt: Date.now() + keepAliveMs,
          pinned: 0,
          forgotten: false,
        });
      }
      return response;
    })();
    const recorded = opened.then(
      () => undefined,
      () => releaseReadOnlyPitRegistry(this.config.id),
    );
    this.readOnlyPitOpens.add(recorded);
    void recorded.then(() => this.readOnlyPitOpens.delete(recorded));
    return opened;
  }

  private pruneReadOnlyPits(): void {
    sweepReadOnlyPitRegistries();
  }

  private forgetReadOnlyPit(id: string): void {
    const pit = this.readOnlyPits.get(id);
    if (pit) pit.forgotten = true;
    for (const alias of pit?.ids ?? []) {
      this.readOnlyPits.delete(alias);
    }
    releaseReadOnlyPitRegistry(this.config.id);
  }

  private async searchOnReadOnlyPit<T extends { pit_id?: unknown }>(
    body: unknown,
    search: () => Promise<T>,
  ): Promise<T> {
    this.pruneReadOnlyPits();
    const id = isRecord(body) && isRecord(body.pit) ? body.pit.id : undefined;
    const pit = typeof id === "string" ? this.readOnlyPits.get(id) : undefined;
    if (pit) {
      pit.pinned += 1;
      this.usedReadOnlyPits = true;
    }
    try {
      const response = await search();
      if (pit) this.followReadOnlyPit(pit, body, response);
      return response;
    } finally {
      if (pit) pit.pinned -= 1;
      this.pruneReadOnlyPits();
    }
  }

  private followReadOnlyPit(
    pit: ReadOnlyPitLease,
    body: unknown,
    response: { pit_id?: unknown },
  ) {
    if (pit.forgotten || !isRecord(body) || !isRecord(body.pit)) return;
    const { keep_alive: keepAlive } = body.pit;
    const ms =
      typeof keepAlive === "string"
        ? elasticsearchDurationMs(keepAlive)
        : undefined;
    if (ms !== undefined)
      pit.expiresAt = Math.max(pit.expiresAt, Date.now() + ms);
    const answered = response.pit_id;
    if (typeof answered !== "string" || answered.length === 0) return;
    pit.ids.delete(answered);
    pit.ids.add(answered);
    this.readOnlyPits.set(answered, pit);
    const older = [...pit.ids].filter(
      (alias) => alias !== pit.openedId && alias !== answered,
    );
    for (const alias of older.slice(
      0,
      Math.max(0, older.length - (READ_ONLY_PIT_ANSWERED_IDS - 1)),
    )) {
      pit.ids.delete(alias);
      if (this.readOnlyPits.get(alias) === pit) this.readOnlyPits.delete(alias);
    }
  }

  private metadataTransportOptions(): [] | [{ signal: AbortSignal }] {
    const metadata = getMetadataContext();
    return metadata ? [{ signal: metadata.signal }] : [];
  }

  async listDatabases(): Promise<DatabaseInfo[]> {
    return [{ name: "default", schemas: [] }];
  }

  async listSchemas(): Promise<SchemaInfo[]> {
    return [{ name: "indices" }];
  }

  async listObjects(
    _database?: string,
    _schema?: string,
    options?: { includeAliases?: boolean },
  ): Promise<TableInfo[]> {
    const response = await this.requireClient().indices.resolveIndex(
      {
        name: "*",
        expand_wildcards: ["open", "closed", "hidden"],
        allow_no_indices: true,
        ignore_unavailable: true,
      },
      ...this.metadataTransportOptions(),
    );
    const backingIndexNames = new Set(
      response.data_streams.flatMap((stream) => stream.backing_indices),
    );
    const indices = response.indices
      .filter((entry) => {
        const attributes = new Set(entry.attributes ?? []);
        return (
          !attributes.has("hidden") &&
          !attributes.has("system") &&
          !entry.data_stream &&
          !backingIndexNames.has(entry.name)
        );
      })
      .map((entry) => entry.name)
      .filter((name): name is string => Boolean(name))
      .sort((left, right) => left.localeCompare(right))
      .map(
        (name): TableInfo => ({
          schema: "indices",
          name,
          type: "table",
        }),
      );
    if (!options?.includeAliases) return indices;
    const visibleIndices = new Set(indices.map(({ name }) => name));
    return indices.concat(
      response.aliases
        .filter((alias) =>
          (Array.isArray(alias.indices) ? alias.indices : [alias.indices]).some(
            (index) => visibleIndices.has(index),
          ),
        )
        .map(
          ({ name }): TableInfo => ({ schema: "indices", name, type: "view" }),
        ),
    );
  }

  async tableExists(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<boolean> {
    return this.requireClient().indices.exists(
      { index: table },
      ...this.metadataTransportOptions(),
    );
  }

  async describeTable(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnMeta[]> {
    const columns = await this.describeIndexColumns(table);
    return columns.map(
      ({
        category: _category,
        nativeType: _nativeType,
        filterable: _filterable,
        filterOperators: _filterOperators,
        valueSemantics: _valueSemantics,
        ...column
      }) => column,
    );
  }

  async describeColumns(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    return this.describeIndexColumns(table);
  }

  async getIndexes(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<IndexMeta[]> {
    try {
      await this.requireClient().indices.get(
        { index: table },
        ...this.metadataTransportOptions(),
      );
      return [
        {
          name: `${table}_id_idx`,
          columns: ["_id", "_identity"],
          unique: true,
          primary: true,
        },
      ];
    } catch (error: unknown) {
      const detail = (
        error as {
          meta?: { body?: { error?: { type?: unknown } } };
        } | null
      )?.meta?.body?.error;
      if (
        this.elasticsearchStatus(error) === 404 &&
        detail?.type === "index_not_found_exception"
      ) {
        return [];
      }
      throw error;
    }
  }

  getForeignKeys = ELASTICSEARCH_UNSUPPORTED_METADATA.getForeignKeys;

  getConstraints = ELASTICSEARCH_UNSUPPORTED_METADATA.getConstraints;

  getTriggers = ELASTICSEARCH_UNSUPPORTED_METADATA.getTriggers;

  getConstraintDDL = ELASTICSEARCH_UNSUPPORTED_METADATA.getConstraintDDL;

  async getIndexDDL(): Promise<string> {
    unsupported("Elasticsearch index DDL");
  }

  getTriggerDDL = ELASTICSEARCH_UNSUPPORTED_METADATA.getTriggerDDL;

  async getCreateTableDDL(
    _database: string,
    _schema: string,
    table: string,
  ): Promise<string> {
    const response = await this.requireClient().indices.get(
      { index: table },
      ...this.metadataTransportOptions(),
    );
    const definition = this.extractIndexDefinition(response, table);
    if (!definition) {
      throw new Error(`Index "${table}" not found`);
    }

    const payload: Record<string, unknown> = {};
    const settings = this.filterCreateIndexSettings(definition.settings?.index);
    if (settings && Object.keys(settings).length > 0) {
      payload.settings = settings;
    }
    if (definition.mappings && Object.keys(definition.mappings).length > 0) {
      payload.mappings = definition.mappings;
    }
    if (definition.aliases && Object.keys(definition.aliases).length > 0) {
      payload.aliases = definition.aliases;
    }

    const body =
      Object.keys(payload).length > 0
        ? `\n${JSON.stringify(payload, null, 2)}`
        : "";
    return `PUT /${table}${body}`;
  }

  getObjectDefinition = ELASTICSEARCH_UNSUPPORTED_METADATA.getObjectDefinition;

  getRoutineDefinition =
    ELASTICSEARCH_UNSUPPORTED_METADATA.getRoutineDefinition;

  async query(
    sql: string,
    _params?: unknown[],
    options?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    throwIfQueryCancelled(options);
    const trimmed = sql.trim().replace(/;+$/, "");
    if (!trimmed) {
      return {
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
      };
    }
    const startedAt = Date.now();
    let commands: ElasticsearchRestCommand[];
    try {
      commands = this.parseRestCommands(trimmed);
    } catch (error: unknown) {
      throw markQueryNotSent(
        error instanceof Error ? markRequestRefusal(error) : error,
      );
    }
    if (commands.length === 0) {
      return {
        columns: [],
        rows: [],
        rowCount: 0,
        executionTimeMs: 0,
      };
    }

    return this.executeRestCommands(commands, startedAt, options);
  }

  static describeQueryRequests(sql: string): {
    items: string[];
    mayChangeSchema: boolean;
    changesSearchContext: boolean;
    bodies: unknown[];
  } {
    const parser = Object.create(
      ElasticsearchDriver.prototype,
    ) as ElasticsearchDriver;
    const trimmed = sql.trim().replace(/;+$/, "");
    const commands = trimmed ? parser.parseRestCommands(trimmed) : [];
    return {
      items: commands.map((command) => parser.formatParsedRestCommand(command)),
      mayChangeSchema: commands.some(
        (command) => !parser.isReadOnlyRestCommand(command),
      ),
      changesSearchContext: commands.some((command) => {
        const kind = parser.resolveRestCommandKind(command);
        return kind === "openPit" || kind === "closePit";
      }),
      bodies: commands.map((command) => command.body),
    };
  }

  private parseRestCommands(input: string): ElasticsearchRestCommand[] {
    let statements: string[];
    try {
      statements = this.splitRestStatements(input);
    } catch (error) {
      const bulk = /^\s*(POST|PUT)\s+(\/[^\s?]*_bulk)(?=[\s?]|$)/im.exec(input);
      if (!bulk) throw error;
      throw new Error(
        describeUnsupportedRestCommand({
          method: bulk[1].toUpperCase() as ElasticsearchRestMethod,
          path: bulk[2],
          pathSegments: bulk[2].split("/").filter(Boolean),
        }),
      );
    }
    return statements.map((statement) => {
      const command = this.parseRestCommand(statement);
      if (!command) {
        throw this.buildInvalidRestCommandError();
      }
      this.validateRestCommand(command);
      return command;
    });
  }

  private async executeRestCommands(
    commands: readonly ElasticsearchRestCommand[],
    startedAt: number,
    options?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    if (options?.readOnly) {
      for (const command of commands) {
        const refusal = readOnlyParameterRefusal(command);
        if (refusal !== undefined) throw readOnlyRefusal(refusal);
        this.assertReadOnlyPitKeepAlive(command);
      }
    }
    if (commands.length === 1) {
      const [command] = commands;
      let result: QueryResult;
      try {
        result = await this.executeRestCommand(command, startedAt, options);
      } catch (error) {
        this.markNeverSentWrite(command, error);
        this.markRejectedAsWhole(command, error);
        throw error;
      }
      throwIfQueryCancelled(options);
      return result;
    }

    const results: Array<Record<string, unknown>> = [];
    const statementSets: DriverQueryResultSet[] = [];
    const responseMetadata: Record<string, unknown>[] = [];
    const reports: QueryWriteReport[] = [];
    const warnings: string[] = [];
    const statements: NonNullable<QueryWriteReport["statements"]> = [];
    let affectedRows = 0;
    let counted = false;
    let mutated = false;
    let definiteWrite = false;
    let possibleWrite = false;
    let partialError: string | undefined;
    let serverReportedError = false;
    let failedStatement: number | undefined;
    let scriptError: unknown;
    const total = commands.length;
    const completedText = (count: number) =>
      `${count} of ${total} statements ${count === 1 ? "was" : "were"} completed${definiteWrite ? " and earlier writes were applied" : possibleWrite ? " and earlier requests may have changed data" : ""}`;
    for (const [index, command] of commands.entries()) {
      let result: QueryResult;
      try {
        result = await this.executeRestCommand(command, startedAt, options);
      } catch (error: unknown) {
        const aborted = isQueryAbort(error, options?.signal);
        if (index === 0 && this.markNeverSentWrite(command, error)) throw error;
        if (
          index === 0 &&
          total > 1 &&
          options?.retainScriptFailure &&
          !aborted
        ) {
          return firstScriptRequestFailure(
            error,
            total,
            startedAt,
            isServerReportedQueryError(error),
            "statements",
          );
        }
        if (
          !mutated &&
          (index === 0 ||
            aborted ||
            (!options?.retainScriptFailure &&
              !this.isReadOnlyRestCommand(command)))
        ) {
          this.markRejectedAsWhole(command, error);
          throw error;
        }
        scriptError = error;
        if (!mutated && this.isReadOnlyRestCommand(command)) {
          const message = errorMessage(error);
          serverReportedError = isServerReportedQueryError(error);
          failedStatement = index + 1;
          partialError = `Elasticsearch statement ${index + 1} of ${total} failed after ${index} of ${total} statement${total === 1 ? "" : "s"} returned results${index + 1 < total ? "; the remaining statements were not sent" : ""}. ${message}`;
          reports.push({
            status: "failed",
            summary: "Earlier statements only read data; nothing was written.",
          });
          statements.push({ statement: index + 1, status: "failed" });
          break;
        }
        const message = errorMessage(error);
        const statement = `statement ${index + 1} of ${total}`;
        serverReportedError = !aborted && isServerReportedQueryError(error);
        failedStatement = index + 1;
        const status = serverReportedError ? "failed" : "unknown";
        reports.push({
          status,
          summary: `Elasticsearch ${statement} ${serverReportedError ? "was rejected" : "has an unknown outcome"}.`,
        });
        statements.push({ statement: index + 1, status });
        const remaining =
          index + 1 < total
            ? " and the remaining statements were not sent"
            : "";
        partialError = aborted
          ? `Elasticsearch script was cancelled during ${statement} after ${completedText(index)}. The outcome of ${statement} is unknown${remaining}.`
          : serverReportedError
            ? `Elasticsearch ${statement} failed after ${completedText(index)}. It was not applied${remaining}. ${message}`
            : `Elasticsearch ${statement} failed after ${completedText(index)}. Its outcome is unknown${remaining}. ${message}`;
        break;
      }
      mutated ||= !this.isReadOnlyRestCommand(command);
      for (const metadata of result.responseMetadata ?? []) {
        responseMetadata.push({ ...metadata, request: index + 1 });
      }
      for (const warning of result.warnings ?? [])
        warnings.push(`Statement ${index + 1}: ${warning}`);
      affectedRows += result.affectedRows ?? 0;
      counted ||= result.affectedRows !== undefined;
      if (result.writeReport) {
        reports.push({
          ...result.writeReport,
          summary: `Statement ${index + 1}: ${result.writeReport.summary}`,
          itemErrors: result.writeReport.itemErrors?.map((item) => ({
            ...item,
            statement: index + 1,
          })),
        });
        statements.push({
          statement: index + 1,
          status: result.writeReport.status,
          ...(result.writeReport.counts
            ? { counts: result.writeReport.counts }
            : {}),
        });
        definiteWrite ||= result.writeReport.status === "partial";
      } else if (!this.isReadOnlyRestCommand(command)) {
        const evidence = this.restWriteEvidence(command, result);
        definiteWrite ||= evidence === "changed";
        possibleWrite ||= evidence === "possible";
        statements.push({
          statement: index + 1,
          status: "applied",
          ...(result.affectedRows !== undefined
            ? { counts: { affectedRows: result.affectedRows } }
            : {}),
        });
      }
      if (result.resultSets?.length) {
        for (const set of result.resultSets) {
          statementSets.push({
            ...set,
            id: `statement-${index + 1}-${set.id}`,
          });
        }
      } else {
        statementSets.push({
          id: `statement-${index + 1}`,
          columns: result.columns,
          ...(result.columnMeta ? { columnMeta: result.columnMeta } : {}),
          rows: result.rows,
          rowCount: result.rowCount,
          ...(result.truncated ? { truncated: true } : {}),
        });
      }
      results.push({
        statement: this.formatParsedRestCommand(command),
        rowCount: result.rowCount,
        affectedRows: result.affectedRows,
        ...(result.resultSets
          ? {
              resultSets: result.resultSets.map((resultSet) => ({
                id: resultSet.id,
                rows: this.toPlainRows(resultSet),
              })),
            }
          : { rows: this.toPlainRows(result) }),
      });
      try {
        throwIfQueryCancelled(options);
      } catch (error: unknown) {
        if (!mutated) throw error;
        partialError = `Elasticsearch script was cancelled after ${completedText(index + 1)}.${index + 1 < total ? " The remaining statements were not sent." : ""}`;
        break;
      }
    }
    const scriptResult: QueryResult = {
      ...this.buildMultiStatementQueryResult(
        results,
        startedAt,
        counted ? affectedRows : undefined,
      ),
      ...(responseMetadata.length > 0 ? { responseMetadata } : {}),
      ...(warnings.length > 0 ? { warnings } : {}),
      ...(partialError !== undefined ? { error: partialError } : {}),
      ...(partialError !== undefined && serverReportedError
        ? { serverReportedError: true }
        : {}),
      ...(partialError !== undefined &&
      failedStatement !== undefined &&
      (serverReportedError || !mutated)
        ? { failedStatement: { number: failedStatement, of: total } }
        : {}),
      ...(reports.some(({ status }) => status === "unknown")
        ? { affectedRowsUnknown: true }
        : {}),
      ...(reports.length > 0
        ? {
            writeReport: {
              status: definiteWrite
                ? ("partial" as const)
                : reports.some(({ status }) => status === "unknown")
                  ? ("unknown" as const)
                  : possibleWrite
                    ? ("unknown" as const)
                    : ("failed" as const),
              summary: reports.map((report) => report.summary).join(" "),
              ...(reports.some(({ counts }) => counts !== undefined)
                ? { counts: sumWriteReportCounts(reports) }
                : {}),
              statements,
              diagnosticsTruncated: reports.some(
                ({ diagnosticsTruncated }) => diagnosticsTruncated,
              ),
              itemErrors: reports
                .flatMap((report) => report.itemErrors ?? [])
                .slice(0, ELASTICSEARCH_REPORTED_ITEM_ERRORS),
            },
          }
        : {}),
    };
    return withReportedQueryError(
      withStatementResultSets(scriptResult, statementSets),
      scriptError,
    );
  }

  private restWriteEvidence(
    command: ElasticsearchRestCommand,
    result: QueryResult,
  ): "changed" | "unchanged" | "possible" {
    const kind = this.resolveRestCommandKind(command);
    if (["indexDocument", "updateDocument", "deleteDocument"].includes(kind))
      return result.affectedRows === 0 ? "unchanged" : "changed";
    if (kind === "createIndex") return "changed";
    if (
      kind === "deleteIndex" &&
      !/[,*]/.test(command.pathSegments[0] ?? "") &&
      ["ignore_unavailable", "allow_no_indices", "expand_wildcards"].every(
        (name) => !command.queryParams.has(name),
      )
    )
      return "changed";
    return "possible";
  }

  private markNeverSentWrite(
    command: ElasticsearchRestCommand,
    error: unknown,
  ): boolean {
    if (
      this.isReadOnlyRestCommand(command) ||
      unopenedConnectionReason(error) === undefined
    )
      return false;
    markQueryNotSent(error);
    return true;
  }

  private markRejectedAsWhole(
    command: ElasticsearchRestCommand,
    error: unknown,
  ): void {
    if (isQueryNotSent(error) || !isServerReportedQueryError(error)) return;
    const kind = this.resolveRestCommandKind(command);
    const singleTarget = !/[,*]/.test(command.pathSegments[0] ?? "");
    if (
      [
        "indexDocument",
        "updateDocument",
        "deleteDocument",
        "createIndex",
      ].includes(kind) ||
      this.isReadOnlyRestCommand(command)
    ) {
      markQueryNoEffect(
        error,
        "Elasticsearch rejected the request, which changes a single document or creates a single index as a whole.",
      );
    } else if (
      kind === "updateAliases" ||
      (singleTarget &&
        ["putMapping", "putSettings", "deleteIndex"].includes(kind))
    ) {
      markQueryNoEffect(
        error,
        kind === "updateAliases"
          ? "Elasticsearch applies the actions of an _aliases request together or not at all, and rejected them."
          : "Elasticsearch checks a mapping, settings or index deletion request on one index before applying it, and rejected it.",
      );
    }
  }

  private buildMultiStatementQueryResult(
    results: Array<Record<string, unknown>>,
    startedAt: number,
    affectedRows: number | undefined,
  ): QueryResult {
    const row = flattenRootRecord({ results }, stringifyElasticsearchJson);
    return {
      columns: ["results"],
      rows: [mapRowToQueryRow(row, ["results"])],
      rowCount: 1,
      affectedRows,
      executionTimeMs: Date.now() - startedAt,
    };
  }

  private splitRestStatements(input: string): string[] {
    const statements: string[] = [];
    let cursor = 0;

    while (cursor < input.length) {
      cursor = this.skipRestStatementSeparators(input, cursor);
      if (cursor >= input.length) {
        break;
      }

      const headerMatch = /^(GET|POST|PUT|DELETE)\s+\S+/i.exec(
        input.slice(cursor),
      );
      if (!headerMatch) {
        throw new Error(
          `Invalid Elasticsearch REST command near: ${input.slice(cursor, cursor + 80)}`,
        );
      }

      const statementStart = cursor;
      cursor += headerMatch[0].length;
      const bodyStart = this.skipWhitespace(input, cursor);
      if (bodyStart >= input.length) {
        statements.push(input.slice(statementStart, cursor).trim());
        break;
      }

      const remainder = input.slice(bodyStart);
      const nextHeader = /^(GET|POST|PUT|DELETE)\s+\S+/i.exec(remainder);
      if (nextHeader) {
        const statementEnd = input[cursor - 1] === ";" ? cursor - 1 : cursor;
        statements.push(input.slice(statementStart, statementEnd).trim());
        cursor = bodyStart;
        continue;
      }

      const jsonEnd = this.findJsonValueEnd(input, bodyStart);
      statements.push(input.slice(statementStart, jsonEnd).trim());
      cursor = jsonEnd;
    }

    return statements;
  }

  private skipRestStatementSeparators(input: string, cursor: number): number {
    let next = cursor;
    while (next < input.length) {
      const char = input[next];
      if (char === ";" || /\s/.test(char)) {
        next += 1;
        continue;
      }
      break;
    }
    return next;
  }

  private skipWhitespace(input: string, cursor: number): number {
    let next = cursor;
    while (next < input.length && /\s/.test(input[next])) {
      next += 1;
    }
    return next;
  }

  private findJsonValueEnd(input: string, cursor: number): number {
    const opening = input[cursor];
    if (opening !== "{" && opening !== "[") {
      throw new Error(
        `Elasticsearch REST command body must be valid JSON near: ${input.slice(cursor, cursor + 80)}`,
      );
    }

    const stack: string[] = [opening];
    let inString = false;
    let escaping = false;

    for (let index = cursor + 1; index < input.length; index += 1) {
      const char = input[index];

      if (escaping) {
        escaping = false;
        continue;
      }

      if (char === "\\") {
        escaping = true;
        continue;
      }

      if (char === '"') {
        inString = !inString;
        continue;
      }

      if (inString) {
        continue;
      }

      if (char === "{" || char === "[") {
        stack.push(char);
        continue;
      }

      if (char === "}" || char === "]") {
        const expected = char === "}" ? "{" : "[";
        const actual = stack.pop();
        if (actual !== expected) {
          throw new Error(
            "Elasticsearch REST command contains malformed JSON.",
          );
        }
        if (stack.length === 0) {
          return index + 1;
        }
      }
    }

    throw new Error(
      "Elasticsearch REST command has an unterminated JSON body.",
    );
  }

  private buildInvalidRestCommandError(): Error {
    return new Error(
      'Elasticsearch query mode expects REST-like commands:\n  PUT /my-index\n  {"settings":{...},"mappings":{...}}\n  POST /my-index/_search\n  {"query":{"match_all":{}}}\n  PUT /my-index/_doc/my-id\n  {"field":"value"}\n  POST /my-index/_update/my-id\n  {"doc":{"field":"value"}}\n  DELETE /my-index/_doc/my-id',
    );
  }

  private parseRestCommand(
    commandText: string,
  ): ElasticsearchRestCommand | null {
    const match = /^(GET|POST|PUT|DELETE)\s+(\S+)/i.exec(commandText);
    if (!match) {
      return null;
    }

    const method = match[1].toUpperCase() as ElasticsearchRestMethod;
    const rawPath = match[2];
    const bodyText = commandText.slice(match[0].length).trim();
    const rawSegments = rawPath.split("?", 1)[0].split("/");
    if (
      !rawPath.startsWith("/") ||
      rawPath.startsWith("//") ||
      /[\\#\p{Cc}]/u.test(rawPath) ||
      Buffer.from(rawPath, "utf8").toString("utf8") !== rawPath ||
      rawSegments.some((segment) => {
        const decoded = decodeURIComponent(segment);
        return decoded === "." || decoded === "..";
      })
    ) {
      throw new Error(
        "Elasticsearch REST path must be an absolute path on the current connection, without dot segments, backslashes, fragments, or invalid Unicode. Encode literal document ID delimiters in the path.",
      );
    }
    const parsedUrl = new URL(rawPath, "http://rapidb.local");
    const pathSegments = parsedUrl.pathname
      .split("/")
      .filter((segment) => segment.length > 0)
      .map((segment) => decodeURIComponent(segment));

    return {
      method,
      path: parsedUrl.pathname,
      pathSegments,
      queryParams: parsedUrl.searchParams,
      body:
        bodyText.length > 0
          ? parseElasticsearchRequestBody(
              bodyText,
              (method === "GET" || method === "POST") &&
                pathSegments.length <= 2 &&
                pathSegments.at(-1) === "_search",
            )
          : undefined,
    };
  }

  private resolveRestCommandKind(command: ElasticsearchRestCommand) {
    const [first, second] = command.pathSegments;
    const length = command.pathSegments.length;
    const method = command.method;
    if (
      method === "GET" &&
      length === 2 &&
      (second === "_mapping" || second === "_settings")
    )
      return "metadata";
    if (method === "PUT" && length === 1) return "createIndex";
    if (method === "DELETE" && length === 1 && first === "_pit")
      return "closePit";
    if (method === "DELETE" && length === 1) return "deleteIndex";
    if (method === "POST" && length === 2 && second === "_pit")
      return "openPit";
    if (
      (method === "GET" || method === "POST") &&
      ((length === 2 && second === "_search") ||
        (length === 1 && first === "_search"))
    )
      return "search";
    if (method === "GET" && length === 3 && second === "_doc")
      return "getDocument";
    if (
      ((method === "PUT" && length === 3) ||
        (method === "POST" && (length === 2 || length === 3))) &&
      second === "_doc"
    )
      return "indexDocument";
    if (method === "POST" && length === 3 && second === "_update")
      return "updateDocument";
    if (method === "DELETE" && length === 3 && second === "_doc")
      return "deleteDocument";
    if (method === "PUT" && length === 2 && second === "_mapping")
      return "putMapping";
    if (method === "PUT" && length === 2 && second === "_settings")
      return "putSettings";
    if (method === "POST" && length === 1 && first === "_aliases")
      return "updateAliases";
    throw new Error(describeUnsupportedRestCommand(command));
  }

  private validateRestCommand(command: ElasticsearchRestCommand): void {
    const kind = this.resolveRestCommandKind(command);
    const label = `${command.method} ${command.path}`;
    const refused = [
      "filter_path",
      ...(kind === "search" ? ["scroll"] : []),
    ].find((name) => command.queryParams.has(name));
    if (refused !== undefined) {
      throw new Error(
        `${label}: RapiDB does not support the ${refused} query parameter (refused here: filter_path on any request, scroll on a search). ${
          refused === "scroll"
            ? 'Page with "sort" and "search_after": each hit has its sort values in the sort column.'
            : "Send the request without it; select document fields with _source in the search body."
        }`,
      );
    }
    const formats = command.queryParams.getAll("format");
    if (formats.some((format) => format.toLowerCase() !== "json")) {
      throw new Error(
        `${label}: RapiDB reads Elasticsearch replies as JSON only: send the request without the format parameter (or with format=json).`,
      );
    }
    if (
      kind === "search" &&
      isRecord(command.body) &&
      command.body.profile !== undefined &&
      command.body.profile !== false
    ) {
      throw new Error(
        `${label}: RapiDB does not return a search profile, so "profile" is refused. Send the search without it.`,
      );
    }
    if (kind === "closePit") {
      if (this.pitIdToClose(command) === undefined) {
        throw new Error(
          `${label} takes a JSON body with only the "id" of the point in time to close, such as {"id": "<pit id>"}.`,
        );
      }
      return;
    }
    if (
      [
        "metadata",
        "deleteIndex",
        "getDocument",
        "deleteDocument",
        "openPit",
      ].includes(kind)
    ) {
      if (command.body !== undefined) {
        throw new Error(
          `${label} does not accept a JSON body; refusing to silently ignore it.`,
        );
      }
      return;
    }
    const body = this.readObjectBody(command, label, {
      allowEmpty: kind === "search",
    });
    if (kind === "indexDocument" && Object.hasOwn(body, "_id")) {
      throw new Error(
        `${label} cannot set the "_id" metadata field in the document body. Put the document ID in the path instead.`,
      );
    }
    if (kind === "search") {
      this.enforceSearchRequestHardCap(body);
      this.enforceSearchQueryParamsHardCap(
        this.queryParamsToObject(command.queryParams),
      );
    }
  }

  private async executeRestCommand(
    command: ElasticsearchRestCommand,
    startedAt: number,
    options?: QueryExecutionOptions,
  ): Promise<QueryResult> {
    throwIfQueryCancelled(options);
    const requestTimeout = getQueryRemainingTimeoutMs(options);
    const transportOptions = {
      ...(options?.signal ? { signal: options.signal } : {}),
      ...(requestTimeout !== undefined ? { requestTimeout } : {}),
    };
    const transportArgs =
      Object.keys(transportOptions).length > 0
        ? ([transportOptions] as const)
        : ([] as const);
    const client = this.requireClient();
    const queryParams = this.queryParamsToObject(command.queryParams);
    const [firstSegment, secondSegment, thirdSegment] = command.pathSegments;
    const kind = this.resolveRestCommandKind(command);

    if (kind === "metadata") {
      const params = { index: firstSegment, querystring: queryParams };
      const response =
        secondSegment === "_mapping"
          ? await client.indices.getMapping(params, ...transportArgs)
          : await client.indices.getSettings(params, ...transportArgs);
      return this.buildRowsQueryResult(
        Object.entries(response).map(([index, metadata]) => ({
          index,
          ...metadata,
        })),
        startedAt,
      );
    }

    if (kind === "createIndex") {
      const response = await client.indices.create(
        {
          index: firstSegment,
          querystring: queryParams,
          body: this.readObjectBody(command, `PUT ${command.path}`),
        },
        ...transportArgs,
      );
      return this.buildMetadataWriteResult(
        {
          acknowledged: response.acknowledged,
          shards_acknowledged: response.shards_acknowledged,
          index: response.index,
        },
        startedAt,
      );
    }

    if (kind === "deleteIndex") {
      const response = await client.indices.delete(
        {
          index: firstSegment,
          querystring: queryParams,
        },
        ...transportArgs,
      );
      return this.buildMetadataWriteResult(
        {
          acknowledged: response.acknowledged,
          index: firstSegment,
        },
        startedAt,
      );
    }

    if (kind === "openPit") {
      const response = options?.readOnly
        ? await this.openReadOnlyPit(command, queryParams, (querystring) =>
            client.openPointInTime(
              { index: firstSegment, querystring } as never,
              ...transportArgs,
            ),
          )
        : await client.openPointInTime(
            { index: firstSegment, querystring: queryParams } as never,
            ...transportArgs,
          );
      return {
        ...this.buildSingleRowQueryResult({ pit_id: response.id }, startedAt),
        responseMetadata: [{ pit_id: response.id }],
      };
    }

    if (kind === "closePit") {
      const id = this.pitIdToClose(command) ?? "";
      if (options?.readOnly) {
        this.pruneReadOnlyPits();
        if (!this.readOnlyPits.has(id)) {
          throw readOnlyRefusal(
            `DELETE ${command.path}: a read-only query closes only a point in time that a read-only query opened on this connection, before its keep_alive has passed. Closing another one would end the paging of whoever uses it.`,
          );
        }
      }
      let response: { succeeded?: unknown; num_freed?: unknown };
      try {
        response = await client.closePointInTime(
          { id, querystring: queryParams },
          ...transportArgs,
        );
      } catch (error) {
        const gone = closedPitReply(error);
        if (!gone) throw error;
        response = gone;
      }
      this.forgetReadOnlyPit(id);
      return this.buildSingleRowQueryResult(
        { succeeded: response.succeeded, num_freed: response.num_freed },
        startedAt,
      );
    }

    if (kind === "search" && command.pathSegments.length === 2) {
      const body = this.enforceSearchRequestHardCap(
        this.readObjectBody(command, `${command.method} ${command.path}`, {
          allowEmpty: true,
        }),
      );
      const response = await this.searchOnReadOnlyPit(body, () =>
        client.search(
          {
            index: firstSegment,
            querystring: this.enforceSearchQueryParamsHardCap(queryParams),
            body,
          } as never,
          ...transportArgs,
        ),
      );
      this.assertCompleteSearch(response);
      return this.buildSearchQueryResult(response, firstSegment, startedAt);
    }

    if (kind === "search") {
      const body = this.enforceSearchRequestHardCap(
        this.readObjectBody(command, `${command.method} ${command.path}`, {
          allowEmpty: true,
        }),
      );
      const response = await this.searchOnReadOnlyPit(body, () =>
        client.search(
          {
            querystring: this.enforceSearchQueryParamsHardCap(queryParams),
            body,
          } as never,
          ...transportArgs,
        ),
      );
      this.assertCompleteSearch(response);
      return this.buildSearchQueryResult(response, undefined, startedAt);
    }

    if (kind === "getDocument") {
      let response: Awaited<ReturnType<typeof client.get>>;
      try {
        response = await client.get(
          {
            index: firstSegment,
            id: thirdSegment,
            querystring: queryParams,
          },
          ...transportArgs,
        );
      } catch (error) {
        const body =
          error instanceof errors.ResponseError
            ? (error.body as { found?: unknown; error?: unknown } | undefined)
            : undefined;
        if (
          error instanceof errors.ResponseError &&
          error.statusCode === 404 &&
          body?.found === false &&
          body.error === undefined
        ) {
          return this.buildSingleRowQueryResult(
            { _id: thirdSegment, _index: firstSegment, found: false },
            startedAt,
          );
        }
        throw error;
      }
      const { _source: source, fields } = response as {
        _source?: unknown;
        fields?: unknown;
      };
      const metadata = {
        _id: response._id,
        _index: response._index,
        ...versionTokensOf(response),
        found: response.found,
        ...(fields !== undefined
          ? { fields: stringifyElasticsearchJson(fields) }
          : {}),
      };
      const isRawJson = (JSON as { isRawJSON?: (value: unknown) => boolean })
        .isRawJSON;
      const row = !isRecord(source)
        ? metadata
        : Object.entries(source).some(
              ([key, value]) =>
                ELASTICSEARCH_GET_COLUMNS.has(key) ||
                isRawJson?.(value) === true ||
                Object.is(value, -0),
            )
          ? { ...metadata, _source: stringifyElasticsearchJson(source) }
          : flattenRootRecord(
              { ...metadata, ...source },
              stringifyElasticsearchJson,
            );
      return this.buildRowsQueryResult([row], startedAt);
    }

    if (kind === "indexDocument") {
      const response = await client.index(
        {
          index: firstSegment,
          ...(thirdSegment ? { id: thirdSegment } : {}),
          document: this.readObjectBody(
            command,
            `${command.method} ${command.path}`,
          ),
          querystring: queryParams,
        },
        ...transportArgs,
      );
      return this.buildDocumentWriteResult(
        {
          result: response.result,
          index: response._index,
          id: response._id,
        },
        response.result === "noop",
        startedAt,
      );
    }

    if (kind === "updateDocument") {
      const body = this.readObjectBody(command, `POST ${command.path}`);
      const response = await client.update(
        {
          index: firstSegment,
          id: thirdSegment,
          querystring: queryParams,
          body,
        } as never,
        ...transportArgs,
      );
      return this.buildDocumentWriteResult(
        {
          result: response.result,
          index: firstSegment,
          id: thirdSegment,
        },
        wasDocumentDropped(response),
        startedAt,
      );
    }

    if (kind === "deleteDocument") {
      let response: { result?: unknown };
      try {
        response = await client.delete(
          {
            index: firstSegment,
            id: thirdSegment,
            querystring: queryParams,
          },
          ...transportArgs,
        );
      } catch (error) {
        const body =
          error instanceof errors.ResponseError
            ? (error.body as { result?: unknown; error?: unknown } | undefined)
            : undefined;
        if (
          error instanceof errors.ResponseError &&
          error.statusCode === 404 &&
          body?.result === "not_found" &&
          body.error === undefined &&
          isServerReportedQueryError(error)
        ) {
          return this.buildSingleRowQueryResult(
            { result: "not_found", index: firstSegment, id: thirdSegment },
            startedAt,
            0,
          );
        }
        throw error;
      }
      return this.buildSingleRowQueryResult(
        {
          result: response.result,
          index: firstSegment,
          id: thirdSegment,
        },
        startedAt,
        response.result === "not_found" ? 0 : 1,
      );
    }

    if (kind === "putMapping") {
      const response = await client.indices.putMapping(
        {
          index: firstSegment,
          querystring: queryParams,
          body: this.readObjectBody(command, `PUT ${command.path}`),
        },
        ...transportArgs,
      );
      return this.buildMetadataWriteResult(
        {
          acknowledged: response.acknowledged,
          index: firstSegment,
        },
        startedAt,
      );
    }

    if (kind === "putSettings") {
      const response = await client.indices.putSettings(
        {
          index: firstSegment,
          querystring: queryParams,
          body: this.readObjectBody(command, `PUT ${command.path}`),
        },
        ...transportArgs,
      );
      return this.buildMetadataWriteResult(
        {
          acknowledged: response.acknowledged,
          index: firstSegment,
        },
        startedAt,
      );
    }

    if (kind === "updateAliases") {
      const response = await client.indices.updateAliases(
        {
          querystring: queryParams,
          body: this.readObjectBody(command, `POST ${command.path}`),
        },
        ...transportArgs,
      );
      const reply = response as {
        acknowledged?: unknown;
        errors?: unknown;
        action_results?: unknown;
      };
      const actions = Array.isArray(reply.action_results)
        ? (reply.action_results as Array<Record<string, unknown>>)
        : [];
      const failed = actions.flatMap((action, index) => {
        const status =
          typeof action.status === "number" ? action.status : undefined;
        const error = (action.error ?? undefined) as
          | { type?: unknown; reason?: unknown }
          | undefined;
        return error !== undefined || (status !== undefined && status >= 300)
          ? [
              {
                engine: "elasticsearch" as const,
                index,
                ...(status !== undefined ? { code: status } : {}),
                ...(typeof error?.type === "string"
                  ? { codeName: error.type }
                  : {}),
                ...(typeof error?.reason === "string"
                  ? { message: error.reason }
                  : {}),
              },
            ]
          : [];
      });
      const result = this.buildMetadataWriteResult(
        {
          acknowledged: reply.acknowledged,
          ...(reply.errors !== undefined ? { errors: reply.errors } : {}),
        },
        startedAt,
      );
      return reply.errors === true || failed.length > 0
        ? {
            ...result,
            writeReport: {
              status:
                failed.length > 0 && failed.length === actions.length
                  ? "failed"
                  : "unknown",
              summary:
                failed.length > 0
                  ? `Elasticsearch reported that ${failed.length} of the ${actions.length} listed alias action(s) failed${failed.length < actions.length && reply.acknowledged === true ? "; the others were acknowledged, which does not show that they changed anything (an alias that is already there is acknowledged too)" : reply.acknowledged === false ? "; the request was not acknowledged" : ""}.`
                  : "Elasticsearch reported alias action errors without details. It is unknown what took effect.",
              ...(failed.length > 0
                ? {
                    counts: {
                      actions: actions.length,
                      failedActions: failed.length,
                    },
                  }
                : {}),
              itemErrors: failed.slice(0, ELASTICSEARCH_REPORTED_ITEM_ERRORS),
              ...(failed.length > ELASTICSEARCH_REPORTED_ITEM_ERRORS
                ? { diagnosticsTruncated: true }
                : {}),
            },
          }
        : result;
    }

    throw new Error(
      `Unsupported Elasticsearch REST command: ${command.method} ${command.path}`,
    );
  }

  private buildDocumentWriteResult(
    row: { result: unknown; index: unknown; id: unknown },
    dropped: boolean,
    startedAt: number,
  ): QueryResult {
    const result = this.buildSingleRowQueryResult(
      row,
      startedAt,
      row.result === "noop" ? 0 : 1,
    );
    return dropped
      ? {
          ...result,
          warnings: [ELASTICSEARCH_DOCUMENT_DROPPED],
          writeReport: {
            status: "failed",
            summary: ELASTICSEARCH_DOCUMENT_DROPPED,
          },
        }
      : result;
  }

  private buildMetadataWriteResult(
    row: Record<string, unknown>,
    startedAt: number,
  ): QueryResult {
    const result = this.buildSingleRowQueryResult(row, startedAt);
    return row.acknowledged === false
      ? {
          ...result,
          writeReport: {
            status: "unknown",
            summary:
              "Elasticsearch did not acknowledge the metadata change. It may still have taken effect.",
          },
        }
      : result;
  }

  private readObjectBody(
    command: ElasticsearchRestCommand,
    label: string,
    options?: { allowEmpty?: boolean },
  ): Record<string, unknown> {
    if (command.body === undefined) {
      if (options?.allowEmpty) {
        return {};
      }
      throw new Error(`${label} expects a JSON object body.`);
    }
    if (
      !command.body ||
      typeof command.body !== "object" ||
      Array.isArray(command.body)
    ) {
      throw new Error(`${label} expects a JSON object body.`);
    }
    return command.body as Record<string, unknown>;
  }

  private commandBodyAsObject(
    body: unknown,
  ): Record<string, unknown> | undefined {
    return body && typeof body === "object" && !Array.isArray(body)
      ? (body as Record<string, unknown>)
      : undefined;
  }

  private formatParsedRestCommand(command: ElasticsearchRestCommand): string {
    const queryString = command.queryParams.toString();
    const path =
      queryString.length > 0 ? `${command.path}?${queryString}` : command.path;
    return this.formatRestCommand(
      command.method,
      path,
      this.commandBodyAsObject(command.body),
    );
  }

  private queryParamsToObject(
    queryParams: URLSearchParams,
  ): Record<string, unknown> {
    const result: Record<string, unknown> = Object.create(null);
    for (const key of new Set(queryParams.keys())) {
      const values = queryParams.getAll(key);
      if (values.length === 1) {
        result[key] = values[0];
      } else if (values.length > 1) {
        result[key] = values;
      }
    }
    return result;
  }

  private buildRowsQueryResult(
    rows: readonly Record<string, unknown>[],
    startedAt: number,
    affectedRows?: number,
  ): QueryResult {
    const columns = inferColumnsFromRows(rows, "_id").map(
      (column) => column.name,
    );
    return {
      columns,
      rows: rows.map((row) => mapRowToQueryRow(row, columns)),
      rowCount: rows.length,
      affectedRows,
      executionTimeMs: Date.now() - startedAt,
    };
  }

  private buildSearchQueryResult(
    response: {
      hits: {
        total?: unknown;
        hits: ReadonlyArray<
          ElasticsearchVersionTokens & {
            _index?: unknown;
            _source?: unknown;
            _explanation?: unknown;
            fields?: unknown;
            highlight?: unknown;
            sort?: unknown;
          }
        >;
      };
      aggregations?: unknown;
      suggest?: unknown;
      pit_id?: unknown;
      terminated_early?: unknown;
    },
    target: string | undefined,
    startedAt: number,
  ): QueryResult {
    const hits = response.hits.hits;
    const reportedTotal = response.hits.total;
    const total =
      reportedTotal === undefined || reportedTotal === -1
        ? null
        : reportedTotal;
    const includeIndex =
      target === undefined ||
      /[*,]/.test(target) ||
      hits.some(
        (hit) => typeof hit._index === "string" && hit._index !== target,
      );
    const rows = this.hitsToRows(hits).map((row, index) => {
      const hit = hits[index];
      return {
        _id: row._id,
        ...(includeIndex ? { _index: hit._index } : {}),
        ...versionTokensOf(hit),
        ...(hit._source !== undefined ? { _source: row._source } : {}),
        ...(hit._explanation !== undefined
          ? { _explanation: stringifyElasticsearchJson(hit._explanation) }
          : {}),
        ...(hit.fields !== undefined
          ? { fields: stringifyElasticsearchJson(hit.fields) }
          : {}),
        ...(hit.highlight !== undefined
          ? { highlight: stringifyElasticsearchJson(hit.highlight) }
          : {}),
        ...(hit.sort !== undefined
          ? { sort: stringifyElasticsearchJson(hit.sort) }
          : {}),
      };
    });
    const rowsResult = this.buildRowsQueryResult(rows, startedAt);
    const hitsResult = rowsResult.columns.includes("sort")
      ? {
          ...rowsResult,
          columnMeta: rowsResult.columns.map((column) =>
            column === "sort"
              ? { category: null, nativeType: ELASTICSEARCH_SORT_VALUES_TYPE }
              : { category: null },
          ),
        }
      : rowsResult;
    const pitId = typeof response.pit_id === "string" ? response.pit_id : "";
    const responseMetadata = {
      responseMetadata: [
        {
          hits: {
            total:
              typeof total === "number"
                ? { value: total, relation: "eq" }
                : total,
          },
          ...(pitId ? { pit_id: pitId } : {}),
          ...(response.terminated_early === true
            ? { terminated_early: true }
            : {}),
        },
      ],
    };
    const hasSummary =
      response.aggregations !== undefined ||
      response.suggest !== undefined ||
      (hits.length === 0 && reportedTotal !== undefined);
    if (!hasSummary) return { ...hitsResult, ...responseMetadata };
    const summaryResult = this.buildSingleRowQueryResult(
      flattenRootRecord(
        {
          ...(reportedTotal !== undefined ? { total } : {}),
          ...(response.aggregations !== undefined
            ? { aggregations: response.aggregations }
            : {}),
          ...(response.suggest !== undefined
            ? { suggest: response.suggest }
            : {}),
        },
        stringifyElasticsearchJson,
      ),
      startedAt,
    );
    if (hits.length === 0) return { ...summaryResult, ...responseMetadata };
    return {
      ...summaryResult,
      ...responseMetadata,
      rowCount: summaryResult.rowCount + hitsResult.rowCount,
      resultSets: [
        {
          id: "summary",
          columns: summaryResult.columns,
          rows: summaryResult.rows,
          rowCount: summaryResult.rowCount,
        },
        {
          id: "hits",
          columns: hitsResult.columns,
          ...(hitsResult.columnMeta
            ? { columnMeta: hitsResult.columnMeta }
            : {}),
          rows: hitsResult.rows,
          rowCount: hitsResult.rowCount,
        },
      ],
    };
  }

  private buildSingleRowQueryResult(
    row: Record<string, unknown>,
    startedAt: number,
    affectedRows?: number,
  ): QueryResult {
    const columns = Object.keys(row);
    return {
      columns,
      rows: [mapRowToQueryRow(row, columns)],
      rowCount: 1,
      affectedRows,
      executionTimeMs: Date.now() - startedAt,
    };
  }

  async readTablePage(
    request: DriverTablePageRequest,
  ): Promise<DriverTablePageResult> {
    request.signal?.throwIfAborted();
    const timeoutMs = this.timeoutSettingsProvider().dbOperationTimeoutMs;
    const deadline = Math.min(
      request.deadline ?? Infinity,
      Date.now() + timeoutMs,
    );
    const scope = request.browsingSnapshot;
    if (!scope) return this.readPageWithinPit(request, deadline, timeoutMs);
    scope.throwIfAborted();
    const { snapshot, reader } = this.getBrowsingSnapshot(
      scope,
      request,
      timeoutMs,
    );
    return reader.runPage(deadline, request.signal, () =>
      this.readPageWithinPit(request, deadline, timeoutMs, snapshot),
    );
  }

  private getBrowsingSnapshot(
    scope: AbortSignal,
    request: DriverTablePageRequest,
    timeoutMs: number,
  ): {
    snapshot: ElasticsearchBrowsingSnapshot;
    reader: ElasticsearchPitSession;
  } {
    const key = JSON.stringify([
      request.database,
      request.schema,
      request.table,
      request.pageSize,
      request.filters,
      request.sort,
    ]);
    const previous = this.browsingSnapshots.get(scope);
    if (previous) {
      const reader = previous.reader;
      if (!reader || reader.signal.aborted || previous.key !== key) {
        reader?.expireBrowsingSnapshot();
        throw new ElasticsearchBrowsingSnapshotExpiredError();
      }
      this.activeBrowsingReaders.delete(reader);
      this.activeBrowsingReaders.add(reader);
      return { snapshot: previous, reader };
    }

    const client = this.requireClient();
    const oldest = this.activeBrowsingReaders.values().next().value;
    if (
      oldest &&
      this.activeBrowsingReaders.size >= MAX_ELASTICSEARCH_BROWSING_SNAPSHOTS
    ) {
      this.activeBrowsingReaders.delete(oldest);
      oldest.expireBrowsingSnapshot();
    }
    const snapshot: ElasticsearchBrowsingSnapshot = { key };
    const reader = new ElasticsearchPitSession(
      client,
      timeoutMs,
      "readTablePage",
      scope,
      Infinity,
      () => {
        snapshot.reader = undefined;
        snapshot.metadata = undefined;
        this.activeBrowsingReaders.delete(reader);
        this.pitReaders.delete(reader);
      },
    );
    snapshot.reader = reader;
    this.browsingSnapshots.set(scope, snapshot);
    this.activeBrowsingReaders.add(reader);
    this.pitReaders.add(reader);
    return { snapshot, reader };
  }

  private async readPageWithinPit(
    request: DriverTablePageRequest,
    deadline: number,
    timeoutMs: number,
    snapshot?: ElasticsearchBrowsingSnapshot,
  ): Promise<DriverTablePageResult> {
    const startTime = performance.now();
    const columns = this.describeIndexColumnsSync();
    const columnMetaByName = new Map(
      columns.map((column) => [column.name, column]),
    );
    const canDelegateToServer =
      request.filters.length === 0 && request.sort === null;

    if (canDelegateToServer) {
      const offset = Math.max(0, (request.page - 1) * request.pageSize);
      const size = this.clampSearchSize(request.pageSize);
      const rows: Record<string, unknown>[] = [];
      let totalCount = 0;
      let seen = 0;
      for await (const batch of this.readPitBatches(
        request.table,
        Math.min(size, 500),
        !request.skipCount,
        request.signal,
        deadline,
        undefined,
        snapshot,
      )) {
        totalCount = batch.totalCount;
        const start = Math.max(0, offset - seen);
        rows.push(...batch.rows.slice(start, start + size - rows.length));
        seen += batch.rows.length;
        if (rows.length === size) break;
      }
      return {
        columns,
        rows,
        rowUpdateBlockReasons: this.sourceUpdateBlockReasons(rows),
        totalCount,
        uniqueOrder: false,
        executionTimeMs: Math.round(performance.now() - startTime),
      };
    }

    const rows: Record<string, unknown>[] = [];
    for await (const batch of this.readPitBatches(
      request.table,
      500,
      true,
      request.signal,
      deadline,
      ELASTICSEARCH_READ_BUDGET.hardCap,
      snapshot,
      elasticsearchIdsQuery(request.filters),
    )) {
      rows.push(...batch.rows);
    }
    const filtered = applyFilters(rows, request.filters, columns);
    const sorted = applySort(filtered, request.sort, columns);
    const paged = pageRows(sorted, request.page, request.pageSize);
    const formatted = paged.map((row) =>
      Object.fromEntries(
        Object.entries(row).map(([columnName, value]) => {
          const column = columnMetaByName.get(columnName);
          return [
            columnName,
            column ? this.formatOutputValue(value, column) : value,
          ];
        }),
      ),
    );
    request.signal?.throwIfAborted();
    if (Date.now() >= deadline)
      throw new DriverTimeoutError("dbOperation", "readTablePage", timeoutMs);
    return {
      columns,
      rows: formatted,
      rowUpdateBlockReasons: this.sourceUpdateBlockReasons(paged),
      totalCount: request.skipCount ? 0 : sorted.length,
      uniqueOrder: false,
      executionTimeMs: Math.round(performance.now() - startTime),
    };
  }

  async *exportTableChunks(
    request: DriverTableExportRequest,
    signal?: AbortSignal,
  ): AsyncGenerator<DriverTableExportChunk> {
    const columns = this.describeIndexColumnsSync();
    const filters = request.filters ?? [];
    const sort = request.sort ?? null;
    if (filters.length === 0 && sort === null) {
      for await (const batch of this.readPitBatches(
        request.table,
        request.chunkSize,
        false,
        signal,
      )) {
        yield { columns, rows: batch.rows };
      }
      return;
    }
    const rows: Record<string, unknown>[] = [];
    for await (const batch of this.readPitBatches(
      request.table,
      500,
      true,
      signal,
      Infinity,
      ELASTICSEARCH_READ_BUDGET.hardCap,
      undefined,
      elasticsearchIdsQuery(filters),
    )) {
      rows.push(...batch.rows);
    }
    const sorted = applySort(
      applyFilters(rows, filters, columns),
      sort,
      columns,
    );
    const chunkSize = Math.max(1, request.chunkSize);
    if (sorted.length === 0) yield { columns, rows: [] };
    for (let offset = 0; offset < sorted.length; offset += chunkSize) {
      signal?.throwIfAborted();
      yield { columns, rows: sorted.slice(offset, offset + chunkSize) };
    }
  }

  private async *readPitBatches(
    table: string,
    requestedSize: number,
    trackCount: boolean,
    signal?: AbortSignal,
    pageDeadline = Infinity,
    fullIndexSafetyCap?: number,
    snapshot?: ElasticsearchBrowsingSnapshot,
    query: { ids: { values: string[] } } | { match_all: object } = {
      match_all: {},
    },
  ): AsyncGenerator<{ rows: Record<string, unknown>[]; totalCount: number }> {
    signal?.throwIfAborted();
    const client = this.requireClient();
    const scopedReader = snapshot?.reader;
    if (snapshot && !scopedReader)
      throw new ElasticsearchBrowsingSnapshotExpiredError();
    const reader =
      scopedReader ??
      new ElasticsearchPitSession(
        client,
        this.timeoutSettingsProvider().dbOperationTimeoutMs,
        pageDeadline === Infinity ? "exportTableChunks" : "readTablePage",
        signal,
        pageDeadline,
        () => this.pitReaders.delete(reader),
      );
    if (!snapshot) this.pitReaders.add(reader);
    let failed = false;
    try {
      let size = this.clampSearchSize(requestedSize);
      let metadata = snapshot?.metadata;
      let cursor: number | undefined;
      // Only an unfiltered page can reuse the count. Materialized reads
      // still verify their exact candidate count against the safety cap.
      const countScope =
        trackCount && fullIndexSafetyCap === undefined && "match_all" in query
          ? snapshot
          : undefined;
      const cachedCount = countScope?.matchAllCount;
      let totalCount = cachedCount ?? 0;
      let readCount = 0;
      let first = true;
      while (true) {
        const { response, identity } = await reader.advance(async () => {
          metadata ??= await this.openPit(
            client,
            reader,
            table,
            pageDeadline !== Infinity,
          );
          if (snapshot) snapshot.metadata = metadata;
          size = Math.min(size, metadata.window);
          while (true) {
            reader.check();
            const pitId = reader.pitId;
            if (!pitId)
              throw new Error("Elasticsearch returned an invalid PIT ID.");
            try {
              const response = await reader.request(
                (options) =>
                  client.search(
                    {
                      pit: { id: pitId, keep_alive: "1m" },
                      query,
                      sort: [{ _shard_doc: "asc" }],
                      size,
                      search_after: cursor === undefined ? undefined : [cursor],
                      track_total_hits:
                        trackCount && first && cachedCount === undefined,
                      allow_partial_search_results: false,
                      seq_no_primary_term: true,
                    },
                    options,
                  ),
                (result) => {
                  if (result.pit_id) reader.recordPitId(result.pit_id);
                },
              );
              return { response, identity: metadata.identity };
            } catch (error) {
              if (snapshot && this.elasticsearchStatus(error) === 404)
                throw new ElasticsearchBrowsingSnapshotExpiredError();
              if (
                !metadata.unknownWindow ||
                size === 1 ||
                !this.isResultWindowError(error)
              )
                throw error;
              size = Math.max(1, Math.floor(size / 2));
            }
          }
        });
        reader.check();
        this.assertCompleteSearch(response);
        if (first && trackCount && cachedCount === undefined) {
          totalCount = this.resolveElasticsearchTotalCount(response.hits.total);
          if (fullIndexSafetyCap !== undefined || countScope) {
            const total = response.hits.total;
            if (
              total === undefined ||
              (typeof total === "object" && total.relation !== "eq") ||
              !Number.isSafeInteger(totalCount) ||
              totalCount < 0
            ) {
              throw markRequestRefusal(
                new Error(
                  `Elasticsearch ${"ids" in query ? "exact ID lookup" : "full-index read"} requires an exact total hit count.`,
                ),
              );
            }
            if (countScope) countScope.matchAllCount = totalCount;
          }
        }
        const hits = response.hits.hits;
        readCount += hits.length;
        if (fullIndexSafetyCap !== undefined) {
          if (
            totalCount > fullIndexSafetyCap ||
            readCount > fullIndexSafetyCap
          ) {
            throw markRequestRefusal(
              new Error(
                "ids" in query
                  ? `Elasticsearch exact ID lookup exceeded the ${fullIndexSafetyCap}-candidate-hit safety limit. The same ID can match documents in multiple indices or with different routing. Narrow the set of IDs or target a concrete index or routing in a native _search via run_query.`
                  : `Elasticsearch filtering or sorting requires reading the entire index and exceeded the ${fullIndexSafetyCap}-row safety limit. Read or export without filters and sorting, or filter with eq or in on _id (up to ${fullIndexSafetyCap} values), which reads only those documents.`,
              ),
            );
          }
          if (hits.length < size && readCount !== totalCount) {
            throw new Error(
              "Elasticsearch full-index read returned incomplete results (hit count mismatch).",
            );
          }
        }
        for (const hit of hits) {
          const next = hit.sort?.[0];
          if (
            hit.sort?.length !== 1 ||
            typeof next !== "number" ||
            !Number.isSafeInteger(next) ||
            next < 0 ||
            (cursor !== undefined && next <= cursor)
          ) {
            throw new Error(
              "Elasticsearch PIT cursor is malformed or made no progress.",
            );
          }
          cursor = next;
        }
        if (hits.length > size) {
          throw new Error(
            "Elasticsearch PIT search exceeded the requested batch size.",
          );
        }
        if (hits.length > 0 || first) {
          yield {
            rows: this.hitsToRows(hits, identity),
            totalCount,
          };
          reader.check();
        }
        first = false;
        if (hits.length < size) break;
      }
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      if (!snapshot) {
        if (failed && reader.signal.aborted)
          void reader.close().catch(() => undefined);
        // Every row has been read, or the read has failed for its own reason.
        // A snapshot that could not be closed expires within a minute.
        else await reader.waitForClose().catch(() => undefined);
      }
    }
  }

  private async openPit(
    client: Client,
    reader: ElasticsearchPitSession,
    table: string,
    checkSource: boolean,
  ): Promise<ElasticsearchPitMetadata> {
    let window = ELASTICSEARCH_READ_BUDGET.hardCap;
    let unknownWindow = false;
    const indexUuids = new Map<string, string>();
    try {
      const settings = await reader.request((options) =>
        client.indices.getSettings(
          {
            index: table,
            name: ["index.max_result_window", "index.uuid"],
            include_defaults: true,
          },
          options,
        ),
      );
      for (const [index, entry] of Object.entries(settings)) {
        const uuid = entry?.settings?.index?.uuid;
        if (isElasticsearchIndexUuid(uuid)) indexUuids.set(index, uuid);
        const indexWindow = Number(
          entry?.settings?.index?.max_result_window ??
            entry?.defaults?.index?.max_result_window ??
            ELASTICSEARCH_READ_BUDGET.hardCap,
        );
        if (!Number.isSafeInteger(indexWindow) || indexWindow < 1)
          throw new Error("Invalid Elasticsearch max_result_window setting.");
        window = Math.min(window, indexWindow);
      }
    } catch (error) {
      if (this.elasticsearchStatus(error) !== 403) throw error;
      unknownWindow = true;
    }
    await reader.request(
      (options) =>
        client.openPointInTime({ index: table, keep_alive: "1m" }, options),
      (result) => reader.recordPitId(result.id),
    );
    if (indexUuids.size) {
      try {
        const settings = await reader.request((options) =>
          client.indices.getSettings(
            { index: table, name: "index.uuid" },
            options,
          ),
        );
        for (const [index, uuid] of indexUuids) {
          if (
            !Object.hasOwn(settings, index) ||
            settings[index]?.settings?.index?.uuid !== uuid
          )
            indexUuids.delete(index);
        }
      } catch {
        reader.check();
        indexUuids.clear();
      }
    }
    if (checkSource) this.readGenerations.set(table, indexUuids);
    const completeSourceIndexes = new Set<string>();
    if (checkSource && indexUuids.size) {
      try {
        const metadata = await reader.request(({ signal, requestTimeout }) =>
          client.indices.get(
            { index: table, ...SOURCE_INDEX_SETTINGS },
            {
              signal,
              requestTimeout: Math.max(1, Math.floor(requestTimeout / 3)),
              maxRetries: 0,
            },
          ),
        );
        for (const [index, uuid] of indexUuids) {
          const entry = sourceIndexMetadata(metadata, index);
          if (sourceIndexUuid(entry) === uuid && hasCompleteStoredSource(entry))
            completeSourceIndexes.add(index);
        }
      } catch {
        reader.check();
      }
    }
    return {
      window,
      unknownWindow,
      identity: { table, indexUuids, completeSourceIndexes },
    };
  }

  private assertCompleteSearch(response: {
    timed_out?: boolean;
    _shards?: { failed?: number };
  }): void {
    if (response.timed_out || (response._shards?.failed ?? 0) > 0) {
      throw markRetryableRequestRefusal(
        new Error(
          "Elasticsearch search returned incomplete results (server timeout or shard failure). Retry after resolving the cluster error.",
        ),
      );
    }
  }

  private elasticsearchStatus(error: unknown): number | undefined {
    return (error as { meta?: { statusCode?: number } } | null)?.meta
      ?.statusCode;
  }

  private isResultWindowError(error: unknown): boolean {
    const detail = (
      error as {
        meta?: {
          body?: {
            error?: {
              reason?: unknown;
              root_cause?: Array<{ reason?: unknown }>;
            };
          };
        };
      } | null
    )?.meta?.body?.error;
    const reasons = [
      detail?.reason,
      ...(detail?.root_cause ?? []).map((cause) => cause.reason),
    ];
    return (
      this.elasticsearchStatus(error) === 400 &&
      reasons.some(
        (reason) =>
          typeof reason === "string" &&
          /result window is too large/i.test(reason),
      )
    );
  }

  private resolveElasticsearchTotalCount(totalHits: unknown): number {
    if (typeof totalHits === "number") {
      return totalHits;
    }

    if (
      totalHits &&
      typeof totalHits === "object" &&
      typeof (totalHits as { value?: unknown }).value === "number"
    ) {
      return (totalHits as { value: number }).value;
    }

    return 0;
  }

  async updateRows(
    request: DriverUpdateRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    for (const [rowIndex, update] of request.updates.entries()) {
      try {
        this.assertConditionalSourceReplacement(
          update.originalValues,
          update.changes,
        );
      } catch (error) {
        throw failedDriverUpdateRows(
          error,
          request.updates.length,
          [],
          rowIndex,
          0,
          false,
        );
      }
    }
    return this.withRefresh(request.table, context, (written) =>
      this.writeUpdates(request, written, context),
    );
  }

  private async writeUpdates(
    request: DriverUpdateRowsRequest,
    written: ElasticsearchWrittenDocument[],
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    let affectedRows = 0;
    const updateRowOutcomes: DriverUpdateRowOutcome[] = [];
    for (const [rowIndex, update] of request.updates.entries()) {
      let writeMayHaveApplied = false;
      let document: ElasticsearchWrittenDocument | undefined;
      try {
        context?.signal.throwIfAborted();
        if (
          Object.hasOwn(update.changes, "_id") &&
          update.changes._id !== update.primaryKeys._id
        ) {
          throw new Error(
            "Elasticsearch does not support updating the _id field.",
          );
        }
        const identity = this.resolveMutationIdentity(
          request.table,
          update.primaryKeys,
        );
        if (Object.hasOwn(update.changes, "_identity")) {
          throw new Error(
            "Elasticsearch does not support updating the _identity field.",
          );
        }
        const source = this.resolveDocumentForMutation(
          {
            ...update.primaryKeys,
            ...update.changes,
          },
          update.changes,
        );
        const client = this.requireClient();
        const conditional = Object.hasOwn(
          update.originalValues ?? {},
          "_source",
        );
        const script = conditional
          ? this.originalSourceScript(update.originalValues, source)
          : undefined;
        const replace = Object.hasOwn(update.changes, "_source");
        await this.checkMutationSource(client, identity, context);
        this.checkMutationDispatch(client, identity, context);
        document = writtenDocument(identity.target);
        writeMayHaveApplied = true;
        const response = conditional
          ? await client.update(
              {
                ...identity.target,
                script,
              },
              context ? { signal: context.signal } : undefined,
            )
          : replace
            ? await client.index(
                {
                  ...identity.target,
                  document: source,
                },
                context ? { signal: context.signal } : undefined,
              )
            : await client.update(
                {
                  ...identity.target,
                  doc: source,
                },
                context ? { signal: context.signal } : undefined,
              );
        writeMayHaveApplied = false;
        if (response.result === "updated" || response.result === "created")
          written.push({ ...document, confirmed: true });
        else if (response.result !== "noop") written.push(document);
        if (
          wasDocumentDropped(response) ||
          (response.result === "noop" && replace && !conditional)
        )
          throw new MutationNotExecutedError(ELASTICSEARCH_DOCUMENT_DROPPED);
        if (response.result === "noop" && conditional) {
          updateRowOutcomes.push({
            rowIndex,
            status: "not_applied",
            conflict: true,
          });
        } else if (
          response.result === "updated" ||
          response.result === "created" ||
          (response.result === "noop" && !replace)
        ) {
          affectedRows++;
          updateRowOutcomes.push({ rowIndex, status: "applied" });
        } else {
          updateRowOutcomes.push({ rowIndex, status: "unknown" });
        }
      } catch (error: unknown) {
        const versionConflict = this.isVersionConflict(error);
        const serverRejected =
          writeMayHaveApplied && isServerReportedQueryError(error);
        const neverSent =
          writeMayHaveApplied && rowIndex === 0
            ? writeNeverSent("The update was not sent.", error)
            : undefined;
        if (
          (writeMayHaveApplied &&
            (versionConflict || this.isDocumentMissing(error))) ||
          error instanceof IndexGenerationChangedError
        ) {
          updateRowOutcomes.push({
            rowIndex,
            status: "not_applied",
            conflict: true,
          });
        }
        const outcomeUnknown =
          writeMayHaveApplied && !versionConflict && !serverRejected;
        if (document && outcomeUnknown && !neverSent) written.push(document);
        throw failedDriverUpdateRows(
          serverRejected
            ? new MutationNotExecutedError(
                // With nothing written yet, the apply result already says "No changes were written."
                updateRowOutcomes.some(({ status }) => status !== "not_applied")
                  ? `The rejected document was not written. ${errorMessage(error)}`
                  : errorMessage(error),
                error,
              )
            : (neverSent ?? explainConnectionLoss(error)),
          request.updates.length,
          updateRowOutcomes,
          rowIndex,
          affectedRows,
          outcomeUnknown,
        );
      }
    }
    return completeDriverUpdateRowsResult(affectedRows, updateRowOutcomes);
  }

  private isVersionConflict(error: unknown): boolean {
    return (
      this.elasticsearchStatus(error) === 409 &&
      this.elasticsearchErrorType(error) === "version_conflict_engine_exception"
    );
  }

  private isDocumentMissing(error: unknown): boolean {
    return (
      this.elasticsearchStatus(error) === 404 &&
      this.elasticsearchErrorType(error) === "document_missing_exception"
    );
  }

  private elasticsearchErrorType(error: unknown): unknown {
    return (
      error as { meta?: { body?: { error?: { type?: unknown } } } } | null
    )?.meta?.body?.error?.type;
  }

  async insertRow(
    request: DriverInsertRowRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    return this.withRefresh(request.table, context, (written) =>
      this.writeInsert(request, written, context),
    );
  }

  private async writeInsert(
    request: DriverInsertRowRequest,
    written: ElasticsearchWrittenDocument[],
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    const id =
      typeof request.values._id === "string" ||
      typeof request.values._id === "number"
        ? String(request.values._id)
        : undefined;
    const { client, document, isAlias } = await prepareWrite(
      "The insert was not sent.",
      async () => {
        context?.signal.throwIfAborted();
        const client = this.requireClient();
        const epoch = this.connectionEpoch;
        const document = this.resolveDocumentForMutation(request.values);
        const isAlias = await this.checkInsertTarget(
          client,
          request.table,
          context,
        );
        this.checkMutationDispatch(client, { epoch }, context);
        return { client, document, isAlias };
      },
    );
    let response: { result?: unknown; _index?: string; _id?: string };
    try {
      response = await client.index(
        {
          index: request.table,
          id,
          document,
          op_type: id === undefined ? undefined : "create",
          // Elasticsearch then refuses to create an index under this name.
          ...(isAlias ? { require_alias: true } : {}),
        },
        context ? { signal: context.signal } : undefined,
      );
    } catch (error) {
      if (isServerReportedQueryError(error)) {
        throw new MutationNotExecutedError(errorMessage(error), error);
      }
      const neverSent = writeNeverSent("The insert was not sent.", error);
      if (neverSent) throw neverSent;
      written.push({ _index: request.table, _id: id ?? "" });
      throw error;
    }
    const { result } = response;
    if (result === "noop")
      throw new MutationNotExecutedError(ELASTICSEARCH_DOCUMENT_DROPPED);
    const saved = result === "created" || result === "updated";
    written.push({
      _index: response._index ?? request.table,
      _id: response._id ?? id ?? "",
      ...(saved ? { confirmed: true } : {}),
    });
    if (!saved)
      throw new Error(
        "Elasticsearch did not confirm that the document was saved.",
      );
    return { affectedRows: 1 };
  }

  /**
   * Elasticsearch creates a missing index, with a guessed mapping, when a
   * document is written to its name. Only for an alias can the write itself
   * forbid that (`require_alias`), so this returns whether the table is one.
   */
  private async checkInsertTarget(
    client: Client,
    table: string,
    context?: DriverOperationContext,
  ): Promise<boolean> {
    const options = context ? { signal: context.signal } : undefined;
    const refuse = (reason: string, error?: unknown) =>
      new MutationNotExecutedError(
        `The row was not added. ${reason}`,
        explainConnectionLoss(error),
      );
    const missing = `There is no index, alias or data stream named ${JSON.stringify(table)} any more.`;
    let targets: ElasticsearchInsertTargets;
    try {
      targets = (await client.indices.get(
        {
          index: table,
          local: false,
          filter_path: ["*.aliases", "*.settings.index.uuid"],
        },
        options,
      )) as ElasticsearchInsertTargets;
    } catch (error) {
      if (isIndexMissing(error)) throw refuse(missing);
      if (this.elasticsearchStatus(error) !== 403)
        throw refuse(mutationCheckFailure(error), error);
      // Without the right to read metadata, a search still tells whether it exists.
      try {
        await client.search(
          { index: table, size: 0, query: { match_none: {} } },
          options,
        );
      } catch (searchError) {
        throw refuse(
          isIndexMissing(searchError)
            ? missing
            : mutationCheckFailure(searchError),
          searchError,
        );
      }
      return false;
    }
    const names = Object.keys(targets);
    if (names.length === 0) throw refuse(missing);
    const isIndex = Object.hasOwn(targets, table);
    const known = this.readGenerations.get(table);
    if (
      known?.size &&
      (isIndex !== known.has(table) ||
        names.some(
          (name) =>
            known.has(name) &&
            known.get(name) !== targets[name]?.settings?.index?.uuid,
        ))
    )
      throw refuse(
        `${JSON.stringify(table)} was deleted or replaced after this table was loaded, so its fields may be different now. Refresh the table and add the row again.`,
      );
    return (
      !isIndex &&
      names.some((name) => Object.hasOwn(targets[name]?.aliases ?? {}, table))
    );
  }

  async deleteRows(
    request: DriverDeleteRowsRequest,
    context?: DriverOperationContext,
  ): Promise<DriverMutationResult> {
    return this.withRefresh(request.table, context, (written) =>
      deleteRowsSequentially(
        request.primaryKeyValuesList,
        context,
        async (entry, index) => {
          const identity = this.resolveMutationIdentity(request.table, entry);
          const client = this.requireClient();
          await this.checkMutationIndexGeneration(client, identity, context);
          return async () => {
            this.checkMutationDispatch(client, identity, context);
            const document = writtenDocument(identity.target);
            try {
              const result = await client.delete(
                identity.target,
                context ? { signal: context.signal } : undefined,
              );
              if (result.result === "deleted") {
                written.push({ ...document, confirmed: true });
                return "deleted";
              }
              return result.result === "not_found" ? "notfound" : "unknown";
            } catch (error) {
              const body = (error as { meta?: { body?: { result?: string } } })
                ?.meta?.body;
              if (body?.result === "not_found") return "notfound";
              if (this.isVersionConflict(error)) return "conflict";
              if (isServerReportedQueryError(error)) {
                throw new MutationNotExecutedError(
                  `This document was not deleted. ${errorMessage(error)}`,
                  error,
                );
              }
              const neverSent =
                index === 0
                  ? writeNeverSent("The delete was not sent.", error)
                  : undefined;
              if (neverSent) throw neverSent;
              written.push(document);
              throw explainConnectionLoss(error);
            }
          };
        },
      ),
    );
  }

  /**
   * Writes do not wait for a refresh: that takes up to the refresh interval of
   * the index for each document, and forever when it is -1. The written indices
   * are refreshed once instead, also after a failure in the middle.
   */
  private async withRefresh(
    table: string,
    context: DriverOperationContext | undefined,
    write: (
      written: ElasticsearchWrittenDocument[],
    ) => Promise<DriverMutationResult>,
  ): Promise<DriverMutationResult> {
    const written: ElasticsearchWrittenDocument[] = [];
    try {
      const result = await write(written);
      const warning = await this.refreshWritten(table, written, context);
      return warning === undefined ? result : { ...result, warning };
    } catch (error) {
      const warning = await this.refreshWritten(table, written, context);
      if (
        warning !== undefined &&
        error instanceof Error &&
        written.some(({ confirmed }) => confirmed)
      )
        error.message = `${asSentence(error.message)} ${warning}`;
      throw error;
    }
  }

  /** Never rejects, because the writes before it stand. Returns what to tell the user. */
  private async refreshWritten(
    table: string,
    written: readonly ElasticsearchWrittenDocument[],
    context?: DriverOperationContext,
  ): Promise<string | undefined> {
    if (written.length === 0) return undefined;
    const waitMs = Math.max(
      0,
      Math.min(
        REFRESH_WAIT_MS,
        (context?.deadline ?? Infinity) -
          Date.now() -
          REFRESH_DEADLINE_MARGIN_MS,
      ),
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    const reason = await Promise.race([
      this.refreshIndices(table, written).catch(
        (error: unknown) =>
          connectionLossSummary(error) ?? asSentence(responseReason(error)),
      ),
      new Promise<string>((resolve) => {
        timer = setTimeout(
          () => resolve("Elasticsearch has not refreshed the index in time."),
          waitMs,
        );
      }),
    ]);
    clearTimeout(timer);
    return reason === undefined
      ? undefined
      : `The table may show old values for a while, although the confirmed changes are saved. ${reason} Refresh the table later.`;
  }

  private async refreshIndices(
    table: string,
    written: readonly ElasticsearchWrittenDocument[],
  ): Promise<string | undefined> {
    const client = this.requireClient();
    // Not the signal of the operation: a write that ran into its time limit
    // still has to become visible.
    const options = { requestTimeout: 2 * REFRESH_WAIT_MS };
    const names = [...new Set(written.map(({ _index }) => _index))].join(",");
    try {
      const { _shards } = await client.indices.refresh(
        {
          index:
            encodeURIComponent(names).length > MAX_REFRESH_TARGET_BYTES
              ? table
              : names,
          ignore_unavailable: true,
        },
        options,
      );
      return _shards?.failed
        ? "Elasticsearch could not refresh all shards of the index."
        : undefined;
    } catch (error) {
      if (this.elasticsearchStatus(error) !== 403) throw error;
      // Reading a document this way refreshes its shard and needs only the
      // right to read, but it reaches one copy of a replicated shard.
      await client
        .mget(
          {
            docs: written
              .filter(({ _id }) => _id)
              .map(({ _index, _id, routing }) => ({ _index, _id, routing })),
            _source: false,
            realtime: false,
            refresh: true,
          },
          options,
        )
        .catch(() => undefined);
      return "This user has no right to refresh the index.";
    }
  }

  async buildMutationPreviewStatements(
    operation: "insert" | "update" | "delete",
    _database: string,
    _schema: string,
    table: string,
    data: MutationPreviewData,
  ): Promise<string[]> {
    if (operation === "insert") {
      return [
        this.buildInsertMutationPreviewStatement(table, data.values ?? {}),
      ];
    }
    if (operation === "update") {
      return [
        await this.buildUpdateMutationPreviewStatement(
          table,
          data.primaryKeys ?? {},
          data.changes ?? {},
          data.originalValues,
        ),
      ];
    }
    return (data.primaryKeyValuesList ?? [data.primaryKeys ?? {}]).map(
      (primaryKeys) =>
        this.buildDeleteMutationPreviewStatement(table, primaryKeys),
    );
  }

  private buildInsertMutationPreviewStatement(
    table: string,
    values: Record<string, unknown>,
  ): string {
    const id = values._id;
    return this.formatRestCommand(
      id !== undefined ? "PUT" : "POST",
      `/${encodeURIComponent(table)}/_doc${
        id !== undefined ? `/${encodeURIComponent(String(id))}` : ""
      }${id !== undefined ? "?op_type=create" : ""}`,
      this.resolveDocumentForMutation(values),
    );
  }

  private async buildUpdateMutationPreviewStatement(
    table: string,
    primaryKeys: Record<string, unknown>,
    changes: Record<string, unknown>,
    originalValues?: Record<string, unknown>,
  ): Promise<string> {
    const identity = this.resolveMutationIdentity(table, primaryKeys);
    if (
      Object.hasOwn(changes, "_identity") ||
      (Object.hasOwn(changes, "_id") && changes._id !== primaryKeys._id)
    ) {
      throw new Error("Elasticsearch document identity is read-only.");
    }
    this.assertConditionalSourceReplacement(originalValues, changes);
    const document = this.resolveDocumentForMutation(
      { ...primaryKeys, ...changes },
      changes,
    );
    const conditional = Object.hasOwn(originalValues ?? {}, "_source");
    const replace = Object.hasOwn(changes, "_source") && !conditional;
    const client = this.requireClient();
    await this.checkMutationSource(client, identity);
    this.checkMutationDispatch(client, identity);
    return this.formatRestCommand(
      replace ? "PUT" : "POST",
      this.mutationIdentityPath(identity.target, replace ? "_doc" : "_update"),
      conditional
        ? { script: this.originalSourceScript(originalValues, document) }
        : replace
          ? document
          : { doc: document },
    );
  }

  private assertConditionalSourceReplacement(
    originalValues: Record<string, unknown> | undefined,
    changes: Record<string, unknown>,
  ): void {
    if (
      Object.hasOwn(originalValues ?? {}, "_source") &&
      !Object.hasOwn(changes, "_source")
    ) {
      throw new Error(
        "Elasticsearch conditional _source updates require a complete replacement _source; partial changes are not supported.",
      );
    }
  }

  private originalSourceScript(
    originalValues: Record<string, unknown> | undefined,
    next: Record<string, unknown>,
  ) {
    return {
      lang: "painless",
      source: `boolean same(def a, def b, int[] budget) {
  if (--budget[0] < 0) throw new IllegalArgumentException('JSON comparison exceeds the 2000000-node safety limit');
  if (a == null || b == null) return a == null && b == null;
  if (a instanceof Number && b instanceof Number) {
    boolean af = a instanceof Double || a instanceof Float;
    boolean bf = b instanceof Double || b instanceof Float;
    if (af && bf) return ((Number)a).doubleValue() == ((Number)b).doubleValue();
    if (!af && !bf) return new BigDecimal(a.toString()).compareTo(new BigDecimal(b.toString())) == 0;
    double d = ((Number)(af ? a : b)).doubleValue();
    def n = af ? b : a;
    if (d - d != 0.0) return false;
    int k = 0;
    while (d >= 9007199254740992.0 || d <= -9007199254740992.0) { d /= 2; k++; }
    long m = (long) d;
    if (m != d) return false;
    if (k == 0 && (n instanceof Integer || n instanceof Long)) return m == ((Number)n).longValue();
    BigDecimal exact = new BigDecimal('' + m).multiply(new BigDecimal('2').pow(k));
    return exact.compareTo(new BigDecimal(n.toString())) == 0;
  }
  if (a instanceof Map && b instanceof Map) {
    if (a.size() != b.size()) return false;
    return a.entrySet().stream().allMatch(e -> b.containsKey(e.getKey()) && same(e.getValue(), b.get(e.getKey()), budget));
  }
  if (a instanceof List && b instanceof List) {
    if (a.size() != b.size()) return false;
    def it = b.iterator();
    return a.stream().allMatch(x -> same(x, it.next(), budget));
  }
  return a.equals(b);
}
if (!same(ctx._source, params.original, new int[] {2000000})) { ctx.op = 'none' } else { ctx._source = params.next }`,
      params: {
        original: this.resolveDocumentForMutation({
          _source: originalValues?._source,
        }),
        next,
      },
    };
  }

  private buildDeleteMutationPreviewStatement(
    table: string,
    primaryKeys: Record<string, unknown>,
  ): string {
    const identity = this.resolveMutationIdentity(table, primaryKeys);
    return this.formatRestCommand(
      "DELETE",
      this.mutationIdentityPath(identity.target, "_doc"),
    );
  }

  async runTransaction(operations: TransactionOperation[]): Promise<void> {
    if (operations.length > 1) {
      throw new Error(
        "[RapiDB] Elasticsearch driver does not support atomic multi-operation transactions. Apply one row at a time.",
      );
    }
    for (const operation of operations) {
      await this.query(operation.sql, operation.params);
    }
  }

  qualifiedTableName(
    _database: string,
    _schema: string,
    table: string,
  ): string {
    return table;
  }

  buildOrderByDefault(_cols: ColumnTypeMeta[]): string {
    return "ORDER BY _id";
  }

  coerceOriginalValue(value: unknown, column: ColumnTypeMeta): unknown {
    try {
      return this.coerceInputValue(value, column);
    } catch (error) {
      if (
        error instanceof JsonNumericPrecisionError &&
        typeof value === "string"
      ) {
        return parseOriginalElasticsearchDocument(value.trim());
      }
      throw error;
    }
  }

  coerceInputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (column.name === "_source") {
      if (typeof value === "string") {
        const trimmed = value.trim();
        if (!trimmed) {
          return {};
        }
        try {
          const parsed = parseElasticsearchDocument(trimmed);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            throw new Error();
          }
          return parsed;
        } catch (error) {
          if (
            error instanceof JsonNumericPrecisionError ||
            error instanceof JsonDuplicateKeyError
          )
            throw error;
          throw new Error(
            'Elasticsearch field "_source" must be a valid JSON object.',
          );
        }
      }

      if (!value || typeof value !== "object" || Array.isArray(value)) {
        throw new Error(
          'Elasticsearch field "_source" must be a valid JSON object.',
        );
      }

      return value;
    }

    if (typeof value === "string" && column.category === "datetime") {
      const trimmed = normalizeSqlDatetimeOffsetSpacing(value.trim());
      const match =
        /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?([+-]\d{2}:\d{2}|Z)?$/i.exec(
          trimmed,
        );
      if (match) {
        const [, date, time, fraction, timezone] = match;
        return `${date}T${time}${fraction ?? ""}${timezone ?? ""}`;
      }
    }
    return value;
  }

  coerceTableEditValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (column.name === "_source") this.assertSourceUpdateValue(value);
    return this.coerceInputValue(value, column);
  }

  private assertSourceUpdateValue(value: unknown): void {
    if (
      value === null ||
      value === undefined ||
      (typeof value === "string" && !value.trim())
    ) {
      throw new Error(
        'Elasticsearch field "_source" must be a JSON object. Enter {} explicitly to replace the document with an empty one.',
      );
    }
  }

  formatOutputValue(value: unknown, column: ColumnTypeMeta): unknown {
    if (column.category === "datetime") {
      const formatted = formatDatetimeForDisplay(value);
      if (formatted !== null) {
        return formatted;
      }
    }
    return value;
  }

  checkPersistedEdit(
    column: ColumnTypeMeta,
    expectedValue: unknown,
    _options?: { persistedValue: unknown },
  ) {
    if (column.name === "_source") {
      try {
        this.coerceInputValue(expectedValue, column);
      } catch (error) {
        return {
          ok: false,
          shouldVerify: false,
          message: errorMessage(error),
        };
      }
    }
    return null;
  }

  normalizeFilterValue(
    _column: ColumnTypeMeta,
    _operator: never,
    value: string | [string, string] | undefined,
  ) {
    return value;
  }

  buildInsertDefaultValuesSql(qualifiedTableName: string): string {
    return stringifyCommandPayload("es_insert", { table: qualifiedTableName });
  }

  private requireClient(): Client {
    if (!this.client || !this.connected) {
      throw new Error("Elasticsearch is not connected.");
    }
    return this.client;
  }

  private extractIndexDefinition(
    response: unknown,
    index: string,
  ):
    | {
        settings?: { index?: Record<string, unknown> };
        mappings?: Record<string, unknown>;
        aliases?: Record<string, unknown>;
      }
    | undefined {
    if (!response || typeof response !== "object" || Array.isArray(response)) {
      return undefined;
    }

    const entry = (response as Record<string, unknown>)[index];
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      return undefined;
    }

    const typedEntry = entry as {
      settings?: { index?: Record<string, unknown> };
      mappings?: Record<string, unknown>;
      aliases?: Record<string, unknown>;
    };

    return {
      settings: typedEntry.settings,
      mappings: typedEntry.mappings,
      aliases: typedEntry.aliases,
    };
  }

  private filterCreateIndexSettings(
    settings: Record<string, unknown> | undefined,
    path: readonly string[] = [],
  ): Record<string, unknown> | undefined {
    if (!settings) {
      return undefined;
    }

    const filteredSettings = Object.entries(settings).reduce<
      Record<string, unknown>
    >((result, [key, value]) => {
      const nextPath = [...path, key];
      const pathKey = nextPath.join(".");
      if (
        key === "creation_date" ||
        key === "provided_name" ||
        key === "uuid" ||
        key === "version" ||
        pathKey === "routing.allocation.initial_recovery._id"
      ) {
        return result;
      }

      if (value && typeof value === "object" && !Array.isArray(value)) {
        const nested = this.filterCreateIndexSettings(
          value as Record<string, unknown>,
          nextPath,
        );
        if (nested && Object.keys(nested).length > 0) {
          result[key] = nested;
        }
        return result;
      }

      if (value !== undefined) {
        result[key] = value;
      }
      return result;
    }, {});

    return Object.keys(filteredSettings).length > 0
      ? filteredSettings
      : undefined;
  }

  private async describeIndexColumns(
    _table: string,
  ): Promise<ColumnTypeMeta[]> {
    return this.describeIndexColumnsSync();
  }

  private describeIndexColumnsSync(): ColumnTypeMeta[] {
    const idCategory: TypeCategory = "text";
    const sourceCategory: TypeCategory = "json";
    return [
      {
        name: "_id",
        type: "text",
        nativeType: "text",
        category: idCategory,
        nullable: false,
        defaultValue: undefined,
        isPrimaryKey: true,
        primaryKeyOrdinal: 1,
        // Elasticsearch cannot change a document's _id; Add Row may set it.
        insertOnly: true,
        isForeignKey: false,
        filterable: true,
        filterOperators: resolveFilterOperators(idCategory, {
          filterable: true,
          nullable: false,
        }),
        valueSemantics: "plain",
      },
      {
        name: "_identity",
        type: "text",
        nativeType: "text",
        category: "text",
        nullable: false,
        isReadOnly: true,
        isPrimaryKey: true,
        primaryKeyOrdinal: 2,
        isForeignKey: false,
        filterable: false,
        filterOperators: [],
        valueSemantics: "plain",
      },
      {
        name: "_source",
        type: "json",
        nativeType: "json",
        category: sourceCategory,
        nullable: false,
        defaultValue: undefined,
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
        isForeignKey: false,
        filterable: true,
        filterOperators: resolveFilterOperators(sourceCategory, {
          filterable: true,
          nullable: false,
        }),
        valueSemantics: "plain",
      },
    ];
  }

  private hitsToRows(
    hits: ReadonlyArray<{
      _id?: unknown;
      _source?: unknown;
      _index?: unknown;
      _routing?: unknown;
      _seq_no?: unknown;
      _primary_term?: unknown;
    }>,
    identity?: ElasticsearchReadIdentity,
  ): Record<string, unknown>[] {
    return hits.map((hit) => {
      const source = this.normalizeSourceDocument(hit._source);
      const completeSource =
        typeof hit._index === "string" &&
        identity?.completeSourceIndexes.has(hit._index) === true &&
        isRecord(hit._source);
      const row = {
        _id: hit._id,
        ...(identity === undefined
          ? {}
          : {
              _identity: this.encodeRowIdentity(identity, hit, completeSource),
            }),
        _source: stringifyElasticsearchJson(source),
      };
      if (completeSource) this.rowsWithCompleteSource.add(row);
      return row;
    });
  }

  private sourceUpdateBlockReasons(rows: Record<string, unknown>[]) {
    return rows.map((row) =>
      this.rowsWithCompleteSource.has(row)
        ? null
        : ELASTICSEARCH_SOURCE_UPDATE_BLOCK_REASON,
    );
  }

  private encodeRowIdentity(
    identity: ElasticsearchReadIdentity,
    hit: {
      _index?: unknown;
      _id?: unknown;
      _routing?: unknown;
      _seq_no?: unknown;
      _primary_term?: unknown;
    },
    completeSource: boolean,
  ): string | null {
    if (
      typeof hit._index !== "string" ||
      !hit._index ||
      typeof hit._id !== "string" ||
      !hit._id ||
      (hit._routing !== undefined && typeof hit._routing !== "string") ||
      !Number.isSafeInteger(hit._seq_no) ||
      Number(hit._seq_no) < 0 ||
      !Number.isSafeInteger(hit._primary_term) ||
      Number(hit._primary_term) < 1
    )
      return null;
    const indexUuid = identity.indexUuids.get(hit._index);
    if (!isElasticsearchIndexUuid(indexUuid)) return null;
    const payload = Buffer.from(
      JSON.stringify([
        4,
        identity.table,
        hit._index,
        hit._id,
        hit._routing ?? null,
        hit._seq_no,
        hit._primary_term,
        indexUuid,
        completeSource,
      ]),
    ).toString("base64url");
    return `${payload}.${this.signRowIdentity(payload)}`;
  }

  private signRowIdentity(payload: string): string {
    return createHmac("sha256", this.identityKey)
      .update(payload)
      .digest("base64url");
  }

  private resolveMutationIdentity(
    table: string,
    primaryKeys: Record<string, unknown>,
  ): ElasticsearchMutationIdentity {
    const invalid = () =>
      new Error(
        "Elasticsearch mutation requires a complete, unchanged _id/_identity from the current table read, including the index generation. Refresh the table and check index metadata permissions if the problem persists.",
      );
    const token = primaryKeys._identity;
    if (typeof token !== "string") throw invalid();
    const [payload, signature, extra] = token.split(".");
    if (
      !payload ||
      !signature ||
      extra !== undefined ||
      signature !== this.signRowIdentity(payload)
    )
      throw invalid();
    let identity: unknown;
    try {
      identity = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    } catch {
      throw invalid();
    }
    if (!Array.isArray(identity) || identity.length !== 9) throw invalid();
    const [
      version,
      readTable,
      index,
      id,
      routing,
      seqNo,
      primaryTerm,
      indexUuid,
      completeSource,
    ] = identity as unknown[];
    if (
      version !== 4 ||
      readTable !== table ||
      typeof index !== "string" ||
      !index ||
      typeof id !== "string" ||
      !id ||
      primaryKeys._id !== id ||
      (routing !== null && typeof routing !== "string") ||
      typeof seqNo !== "number" ||
      !Number.isSafeInteger(seqNo) ||
      seqNo < 0 ||
      typeof primaryTerm !== "number" ||
      !Number.isSafeInteger(primaryTerm) ||
      primaryTerm < 1 ||
      !isElasticsearchIndexUuid(indexUuid) ||
      typeof completeSource !== "boolean"
    )
      throw invalid();
    return {
      indexUuid,
      completeSource,
      epoch: this.connectionEpoch,
      target: {
        index,
        id,
        ...(routing === null ? {} : { routing }),
        if_seq_no: seqNo,
        if_primary_term: primaryTerm,
      },
    };
  }

  private checkMutationDispatch(
    client: Client,
    { epoch }: Pick<ElasticsearchMutationIdentity, "epoch">,
    context?: DriverOperationContext,
  ): void {
    try {
      throwIfTransactionCancelled(context);
    } catch (error) {
      throw new MutationNotExecutedError(
        "Elasticsearch mutation cancelled before sending the document request.",
        error,
      );
    }
    if (
      epoch !== this.connectionEpoch ||
      !this.connected ||
      this.client !== client
    )
      throw new MutationNotExecutedError(
        "Elasticsearch connection changed. Refresh the table and retry.",
      );
  }

  private async checkMutationIndexGeneration(
    client: Client,
    { target: { index }, indexUuid }: ElasticsearchMutationIdentity,
    context?: DriverOperationContext,
  ): Promise<void> {
    let settings: ElasticsearchIndexSettings;
    try {
      throwIfTransactionCancelled(context);
      settings = await client.indices.getSettings(
        { index, name: "index.uuid", local: false },
        context ? { signal: context.signal } : undefined,
      );
    } catch (error) {
      throw new MutationNotExecutedError(
        context?.signal.aborted
          ? "Elasticsearch mutation cancelled before sending the document request."
          : isMetadataRefusal(error)
            ? "Elasticsearch could not verify the concrete index generation. Refresh the table and check index metadata permissions."
            : `The write was not sent. ${mutationCheckFailure(error)}`,
        error,
      );
    }
    if (
      !settings ||
      Object.keys(settings).length !== 1 ||
      !Object.hasOwn(settings, index) ||
      settings[index]?.settings?.index?.uuid !== indexUuid
    )
      throw new MutationNotExecutedError(
        "Elasticsearch concrete index generation changed or could not be verified. Refresh the table before editing or deleting.",
      );
  }

  private async checkMutationSource(
    client: Client,
    {
      target: { index },
      indexUuid,
      completeSource,
    }: ElasticsearchMutationIdentity,
    context?: DriverOperationContext,
  ): Promise<void> {
    if (!completeSource)
      throw new MutationNotExecutedError(
        ELASTICSEARCH_SOURCE_UPDATE_BLOCK_REASON,
      );
    let metadata: unknown;
    try {
      throwIfTransactionCancelled(context);
      metadata = await client.indices.get(
        { index, ...SOURCE_INDEX_SETTINGS },
        context ? { signal: context.signal } : undefined,
      );
    } catch (error) {
      throw new MutationNotExecutedError(
        context?.signal.aborted
          ? "Elasticsearch mutation cancelled before sending the document request."
          : isMetadataRefusal(error)
            ? ELASTICSEARCH_SOURCE_UPDATE_BLOCK_REASON
            : `The update was not sent. ${mutationCheckFailure(error)}`,
        error,
      );
    }
    const entry = sourceIndexMetadata(metadata, index);
    if (
      !isRecord(metadata) ||
      Object.keys(metadata).length !== 1 ||
      sourceIndexUuid(entry) !== indexUuid
    )
      throw new IndexGenerationChangedError(
        "Elasticsearch concrete index generation changed or could not be verified. Refresh the table before editing.",
      );
    if (!hasCompleteStoredSource(entry))
      throw new MutationNotExecutedError(
        ELASTICSEARCH_SOURCE_UPDATE_BLOCK_REASON,
      );
  }

  private mutationIdentityPath(
    identity: ElasticsearchDocumentTarget,
    endpoint: "_doc" | "_update",
  ): string {
    const params = new URLSearchParams({
      ...(identity.routing === undefined ? {} : { routing: identity.routing }),
      if_seq_no: String(identity.if_seq_no),
      if_primary_term: String(identity.if_primary_term),
    });
    return `/${encodeURIComponent(identity.index)}/${endpoint}/${encodeURIComponent(identity.id)}?${params}`;
  }

  private stripDocumentId(
    document: Record<string, unknown>,
  ): Record<string, unknown> {
    const { _id: _ignored, ...rest } = document;
    return rest;
  }

  private resolveDocumentForMutation(
    record: Record<string, unknown>,
    changes?: Record<string, unknown>,
  ): Record<string, unknown> {
    if (
      changes &&
      Object.hasOwn(changes, "_source") &&
      Object.keys(changes).some((key) => key !== "_source")
    ) {
      throw new Error(
        'Elasticsearch updates cannot mix "_source" with other changed fields.',
      );
    }

    if (changes && Object.hasOwn(changes, "_source")) {
      this.assertSourceUpdateValue(changes._source);
    }

    if (Object.hasOwn(record, "_source")) {
      return this.normalizeSourceDocument(record._source);
    }

    const { _identity: _ignoredIdentity, ...document } = record;
    return this.stripDocumentId(document);
  }

  private normalizeSourceDocument(source: unknown): Record<string, unknown> {
    if (typeof source === "string") {
      const trimmed = source.trim();
      if (!trimmed) {
        return {};
      }
      const parsed = parseElasticsearchDocument(trimmed);
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new Error(
          'Elasticsearch field "_source" must be a valid JSON object.',
        );
      }
      return parsed as Record<string, unknown>;
    }

    if (!source) {
      return {};
    }

    if (typeof source !== "object" || Array.isArray(source)) {
      throw new Error(
        'Elasticsearch field "_source" must be a valid JSON object.',
      );
    }

    return source as Record<string, unknown>;
  }

  private formatRestCommand(
    method: ElasticsearchRestMethod,
    path: string,
    body?: Record<string, unknown>,
  ): string {
    if (!body) {
      return `${method} ${path}`;
    }
    return `${method} ${path}\n${stringifyElasticsearchJson(body, 2)}`;
  }

  private toPlainRows(
    result: Pick<QueryResult, "columns" | "rows">,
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

  private enforceSearchQueryParamsHardCap(
    queryParams: Record<string, unknown>,
  ): Record<string, unknown> {
    if (Object.hasOwn(queryParams, "source")) {
      throw new Error(
        "Elasticsearch REST search does not support the source query parameter. Put the JSON search body after the request path so its size limit can be checked.",
      );
    }
    if (!Object.hasOwn(queryParams, "size")) {
      return queryParams;
    }

    return {
      ...queryParams,
      size: this.clampSearchSize(Number(queryParams.size)),
    };
  }

  private enforceSearchRequestHardCap(
    body: Record<string, unknown>,
  ): Record<string, unknown> {
    if (!Object.hasOwn(body, "size")) {
      return body;
    }

    return {
      ...body,
      size: this.clampSearchSize(body.size),
    };
  }

  private clampSearchSize(value: unknown): number {
    const fallback = ELASTICSEARCH_READ_BUDGET.hardCap;
    if (typeof value !== "number" || !Number.isFinite(value)) {
      return fallback;
    }

    if (value < 0) {
      return value;
    }

    const normalized = Math.trunc(value);
    return Math.min(normalized, ELASTICSEARCH_READ_BUDGET.hardCap);
  }
}
