import { errors } from "@elastic/elasticsearch";
import { describe, expect, it, vi } from "vitest";
import { ConnectionManager } from "../../src/extension/connectionManager";
import {
  buildDeleteResult,
  getDeleteEvidence,
} from "../../src/extension/dbDrivers/deleteOutcomes";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { ElasticsearchSerializer } from "../../src/extension/dbDrivers/elasticsearchSerializer";
import { MutationConflictError } from "../../src/extension/dbDrivers/mutationExecutionState";
import type { DriverTablePageRequest } from "../../src/extension/dbDrivers/types";
import { prepareApplyChangesPlan } from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import {
  elasticsearchIndexSettings,
  elasticsearchKeys,
  elasticsearchSourceMetadata,
} from "../support/elasticsearchIdentity";
import {
  deferred,
  elasticsearchResponseError,
} from "../support/elasticsearchPitMock";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";
import {
  applyChangesTransactional,
  insertTableRow,
} from "../support/tableMutations";

vi.mock("vscode", async () => {
  const { MockEventEmitter } = await import("../support/mockVscode");
  return { EventEmitter: MockEventEmitter, window: {} };
});

const request: DriverTablePageRequest = {
  database: "default",
  schema: "indices",
  table: "current",
  page: 1,
  pageSize: 10,
  filters: [],
  sort: null,
  skipCount: false,
};
const hits = [
  {
    _index: "records-1",
    _id: "same-id",
    _seq_no: 0,
    _primary_term: 1,
    _source: { tenant: "default" },
    sort: [0],
  },
  {
    _index: "records-1",
    _id: "same-id",
    _routing: "tenant /+?&0",
    _seq_no: 3,
    _primary_term: 1,
    _source: { tenant: "selected" },
    sort: [1],
  },
];
const rebuiltUuid = "w2MS3cbPTM6-pYMgj5ds-A";

function fixture(config: Partial<ConnectionConfig> = {}) {
  const driver = new ElasticsearchDriver({
    id: "es-identity",
    name: "ES",
    type: "elasticsearch",
    host: "localhost",
    ...config,
  });
  const client = {
    search: vi.fn().mockResolvedValue({
      hits: { total: { value: 2, relation: "eq" }, hits },
    }),
    openPointInTime: vi.fn().mockResolvedValue({ id: "pit" }),
    closePointInTime: vi.fn().mockResolvedValue({ succeeded: true }),
    indices: {
      getSettings: vi
        .fn()
        .mockResolvedValue(elasticsearchIndexSettings("records-1")),
      get: vi.fn().mockResolvedValue(elasticsearchSourceMetadata("records-1")),
      refresh: vi.fn().mockResolvedValue({ _shards: { failed: 0 } }),
    },
    delete: vi.fn().mockResolvedValue({ result: "deleted" }),
    update: vi.fn().mockResolvedValue({ result: "updated" }),
    index: vi.fn().mockResolvedValue({ result: "updated" }),
  };
  Object.assign(driver, { client, connected: true });
  return { driver, client };
}

function primaryKeys(
  page: Awaited<ReturnType<ElasticsearchDriver["readTablePage"]>>,
  rowIndex = 1,
) {
  return Object.fromEntries(
    page.columns
      .filter((column) => column.isPrimaryKey)
      .map((column) => [column.name, page.rows[rowIndex][column.name]]),
  );
}

const failedDelete = {
  deleteResult: { affectedRows: 0, rowOutcomes: [{ status: "failed" }] },
};
const failedUpdate = {
  result: { affectedRows: 0, updateRowOutcomes: [{ status: "not_applied" }] },
};

describe("Elasticsearch read-to-mutation identity", () => {
  it.each([
    "delete",
    "partial",
    "replace",
    "conditional",
  ] as const)("blocks stale %s after a same-name rebuild with identical document metadata and values", async (operation) => {
    const { driver, client } = fixture();
    const stale = primaryKeys(await driver.readTablePage(request));
    client.indices.getSettings.mockResolvedValue(
      elasticsearchIndexSettings("records-1", rebuiltUuid),
    );
    client.indices.get.mockResolvedValue(
      elasticsearchSourceMetadata("records-1", rebuiltUuid),
    );
    const fresh = primaryKeys(await driver.readTablePage(request));
    expect(fresh._identity).not.toEqual(stale._identity);
    const mutate = (primaryKeys: Record<string, unknown>) =>
      operation === "delete"
        ? driver.deleteRows({ ...request, primaryKeyValuesList: [primaryKeys] })
        : driver.updateRows({
            ...request,
            updates: [
              {
                primaryKeys,
                changes:
                  operation === "partial"
                    ? { tenant: "edited" }
                    : { _source: '{"tenant":"edited"}' },
                ...(operation === "conditional"
                  ? { originalValues: { _source: '{"tenant":"selected"}' } }
                  : {}),
              },
            ],
          });
    await expect(mutate(stale)).rejects.toMatchObject({
      message: expect.stringContaining("generation changed"),
      // A conflict lets the user Refresh with the draft kept.
      ...(operation === "delete"
        ? failedDelete
        : {
            result: {
              affectedRows: 0,
              updateRowOutcomes: [{ status: "not_applied", conflict: true }],
            },
          }),
    });
    expect(client.delete).not.toHaveBeenCalled();
    expect(client.update).not.toHaveBeenCalled();
    expect(client.index).not.toHaveBeenCalled();
    await expect(mutate(fresh)).resolves.toMatchObject({ affectedRows: 1 });
    if (operation === "delete") {
      expect(client.indices.getSettings).toHaveBeenLastCalledWith(
        { index: "records-1", name: "index.uuid", local: false },
        undefined,
      );
    } else {
      expect(client.indices.get).toHaveBeenLastCalledWith(
        {
          index: "records-1",
          include_defaults: true,
          flat_settings: true,
          local: false,
        },
        undefined,
      );
    }
  });

  it("keeps the identity of an unchanged document across a reconnect and still writes conditionally", async () => {
    const stale = primaryKeys(await fixture().driver.readTablePage(request));
    // A reconnect creates a new driver; a new name is not a new target.
    const { driver, client } = fixture({ name: "Renamed" });
    expect(primaryKeys(await driver.readTablePage(request))).toEqual(stale);
    const other = fixture({
      tls: { mode: "disabled", serverNameOverride: "other.example" },
    });
    expect(
      primaryKeys(await other.driver.readTablePage(request))._identity,
    ).not.toEqual(stale._identity);
    const update = { primaryKeys: stale, changes: { tenant: "edited" } };
    await driver.updateRows({ ...request, updates: [update] });
    expect(client.update.mock.calls[0][0]).toMatchObject({
      index: "records-1",
      if_seq_no: 3,
      if_primary_term: 1,
    });

    client.search.mockResolvedValueOnce({
      hits: {
        total: { value: 2 },
        hits: [hits[0], { ...hits[1], _seq_no: 4 }],
      },
    });
    const changed = primaryKeys(await driver.readTablePage(request));
    expect(changed._identity).not.toEqual(stale._identity);

    client.indices.get.mockResolvedValue(
      elasticsearchSourceMetadata("records-1", rebuiltUuid),
    );
    await expect(
      driver.updateRows({ ...request, updates: [update] }),
    ).rejects.toThrow(/generation changed/);
    await expect(
      driver.buildMutationPreviewStatements(
        "update",
        "default",
        "indices",
        "current",
        update,
      ),
    ).rejects.toBeInstanceOf(MutationConflictError);
    expect(client.update).toHaveBeenCalledOnce();
  });

  it.each([
    ["host", { host: "es-a.internal" }, { host: "es-b.internal" }],
    [
      "endpoint",
      { endpoint: "http://es-a.internal:9200" },
      { endpoint: "http://es-b.internal:9200" },
    ],
  ])("ties the identity over SSH to the configured %s, not to the tunnel's local port", async (_, target, otherTarget) => {
    let localPort = 40_000;
    const manager = new ConnectionManager(
      createExtensionContextStub() as never,
      new FakeConnectionManagerStore(),
      {
        createSshRuntime: vi.fn(async () => ({
          transport: {
            kind: "tcpForward" as const,
            localHost: "127.0.0.1" as const,
            localPort: localPort++,
            remoteHost: "es-a.internal",
            remotePort: 9200,
          },
          verifiedFingerprintSha256: "SHA256:test",
          dispose: vi.fn(async () => undefined),
        })),
      },
    );
    const identity = async (
      overrides: Partial<ConnectionConfig> = {},
      sshHost = "bastion",
    ) => {
      const { config } = await (
        manager as unknown as {
          prepareDriverConfig(
            config: ConnectionConfig,
          ): Promise<{ config: ConnectionConfig }>;
        }
      ).prepareDriverConfig({
        id: "es-identity",
        name: "ES",
        type: "elasticsearch",
        ...target,
        ...overrides,
        ssh: {
          host: sshHost,
          port: 22,
          username: "user",
          authMethod: "password",
          password: "secret",
          hostVerificationMode: "manual",
          hostFingerprintSha256: `SHA256:${"A".repeat(43)}`,
        },
      });
      const { driver } = fixture(config);
      return primaryKeys(await driver.readTablePage(request))._identity;
    };
    try {
      const first = await identity();
      expect(await identity()).toBe(first);
      expect(await identity(otherTarget)).not.toBe(first);
      expect(await identity({}, "other-bastion")).not.toBe(first);
      expect(
        primaryKeys(await fixture(target).driver.readTablePage(request))
          ._identity,
      ).not.toBe(first);
    } finally {
      await manager.dispose();
    }
  });

  it.each([
    "missing",
    "invalid",
    "changed",
    "denied",
    "different target",
  ])("keeps reads available without write identities when PIT generation is %s", async (mode) => {
    const { driver, client } = fixture();
    if (mode === "missing")
      client.indices.getSettings.mockResolvedValueOnce({});
    else if (mode === "invalid")
      client.indices.getSettings.mockResolvedValueOnce(
        elasticsearchIndexSettings("records-1", "_na_"),
      );
    else {
      client.indices.getSettings.mockResolvedValueOnce(
        elasticsearchIndexSettings("records-1"),
      );
      if (mode === "denied")
        client.indices.getSettings.mockRejectedValueOnce(
          elasticsearchResponseError(403, "metadata denied"),
        );
      else
        client.indices.getSettings.mockResolvedValueOnce(
          elasticsearchIndexSettings(
            mode === "changed" ? "records-1" : "records-2",
            rebuiltUuid,
          ),
        );
    }
    const page = await driver.readTablePage(request);
    expect(page.rows[1]).toMatchObject({ _id: "same-id", _identity: null });
    await expect(
      driver.deleteRows({
        ...request,
        primaryKeyValuesList: [primaryKeys(page)],
      }),
    ).rejects.toThrow(/index generation/);
    expect(client.delete).not.toHaveBeenCalled();
  });

  it.each([
    "ambiguous",
    "denied",
    "missing index",
  ])("fails closed when mutation metadata is %s", async (mode) => {
    const { driver, client } = fixture();
    const keys = primaryKeys(await driver.readTablePage(request));
    if (mode === "ambiguous")
      client.indices.getSettings.mockResolvedValue({
        ...elasticsearchIndexSettings("records-1"),
        ...elasticsearchIndexSettings("records-2"),
      });
    else
      client.indices.getSettings.mockRejectedValue(
        elasticsearchResponseError(mode === "denied" ? 403 : 404, mode),
      );
    await expect(
      driver.deleteRows({ ...request, primaryKeyValuesList: [keys] }),
    ).rejects.toMatchObject({
      message: expect.stringMatching(/generation|missing index/),
      ...failedDelete,
    });
    expect(client.delete).not.toHaveBeenCalled();
  });

  it.each([
    "delete",
    "update",
  ] as const)("does not dispatch a %s if cancelled during the UUID check", async (operation) => {
    const { driver, client } = fixture();
    const keys = primaryKeys(await driver.readTablePage(request));
    const checked = deferred<unknown>();
    (operation === "delete"
      ? client.indices.getSettings
      : client.indices.get
    ).mockReturnValueOnce(checked.promise);
    const abort = new AbortController();
    const context = { signal: abort.signal, deadline: Infinity };
    const mutation =
      operation === "delete"
        ? driver.deleteRows(
            { ...request, primaryKeyValuesList: [keys] },
            context,
          )
        : driver.updateRows(
            {
              ...request,
              updates: [{ primaryKeys: keys, changes: { tenant: "edited" } }],
            },
            context,
          );
    expect(
      operation === "delete" ? client.indices.getSettings : client.indices.get,
    ).toHaveBeenLastCalledWith(
      expect.objectContaining({ index: "records-1", local: false }),
      { signal: abort.signal },
    );
    abort.abort();
    checked.resolve(
      operation === "delete"
        ? elasticsearchIndexSettings("records-1")
        : elasticsearchSourceMetadata("records-1"),
    );
    await expect(mutation).rejects.toMatchObject(
      operation === "delete" ? failedDelete : failedUpdate,
    );
    expect(client.delete).not.toHaveBeenCalled();
    expect(client.update).not.toHaveBeenCalled();
  });

  it("uses the same numeric-aware script in execution and preview after JSON number normalization", async () => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    const source = new ElasticsearchSerializer().deserialize(
      '{"nested":[1.0,1e3]}',
    );
    const originalValues = { _source: JSON.stringify(source) };
    expect(originalValues._source).toBe('{"nested":[1,1000]}');
    const update = {
      primaryKeys: primaryKeys(page),
      changes: { _source: '{"nested":[2]}' },
      originalValues,
    };
    const [preview] = await driver.buildMutationPreviewStatements(
      "update",
      "default",
      "indices",
      "current",
      update,
    );
    await driver.updateRows({ ...request, updates: [update] });
    const script = client.update.mock.calls[0][0].script;
    expect(script.source).toContain("exact.compareTo(new BigDecimal(");
    expect(JSON.parse(preview.slice(preview.indexOf("\n") + 1)).script).toEqual(
      script,
    );
  });

  it("reports an ordinary doc noop as a satisfied viewer update", async () => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    client.update.mockResolvedValueOnce({ result: "noop" });
    const manager = createFakeConnectionManager({
      getConnection: () => ({ type: "elasticsearch", readOnly: false }),
      getDriver: () => driver,
    });
    const columns = [
      ...page.columns,
      {
        ...page.columns[0],
        name: "tenant",
        isPrimaryKey: false,
        primaryKeyOrdinal: undefined,
      },
    ];
    const result = await applyChangesTransactional(
      manager,
      "es-identity",
      "default",
      "indices",
      "current",
      [{ primaryKeys: primaryKeys(page), changes: { tenant: "selected" } }],
      columns,
    );
    expect(result).toMatchObject({
      success: true,
      rowOutcomes: [{ rowIndex: 0, status: "applied" }],
    });
  });

  it.each([
    "script noop",
    "version conflict",
    "network error",
    "document rejection",
  ])("reports %s through the viewer apply result", async (mode) => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    if (mode === "script noop")
      client.update.mockResolvedValueOnce({ result: "noop" });
    else if (mode === "version conflict")
      client.update.mockRejectedValueOnce({
        meta: {
          statusCode: 409,
          body: { error: { type: "version_conflict_engine_exception" } },
        },
      });
    else if (mode === "document rejection") {
      const { errors } = await import("@elastic/elasticsearch");
      client.update.mockRejectedValueOnce(
        new errors.ResponseError({
          body: { error: { type: "document_parsing_exception" } },
          statusCode: 400,
          headers: {},
          warnings: null,
          meta: {
            context: null,
            name: "test",
            request: {
              params: { method: "POST", path: "/records/_update/1" },
              options: {},
              id: 1,
            },
            connection: null,
            attempts: 0,
            aborted: false,
          },
        }),
      );
    } else client.update.mockRejectedValueOnce(new Error("Connection lost"));
    const manager = createFakeConnectionManager({
      getConnection: () => ({ type: "elasticsearch", readOnly: false }),
      getDriver: () => driver,
    });
    const result = await applyChangesTransactional(
      manager,
      "es-identity",
      "default",
      "indices",
      "current",
      [
        {
          primaryKeys: primaryKeys(page),
          changes: { _source: '{"tenant":"edited"}' },
          originalValues: { _source: '{"tenant":"selected"}' },
        },
      ],
      page.columns,
    );
    const unknown = mode === "network error";
    expect(result).toMatchObject({
      success: false,
      changesPossible: unknown,
      outcomeUnknown: unknown,
      rowOutcomes: [
        { rowIndex: 0, status: unknown ? "unknown" : "not_applied" },
      ],
    });
    if (mode === "document rejection") {
      expect(result.error).toMatch(
        /^No changes were written\. [^.]*document_parsing_exception/,
      );
    }
  });

  it("preflights conditional partial changes across the entire batch", async () => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    const keys = primaryKeys(page);
    await expect(
      driver.updateRows({
        ...request,
        updates: [
          { primaryKeys: keys, changes: { tenant: "valid" } },
          {
            primaryKeys: keys,
            changes: { tenant: "invalid" },
            originalValues: { _source: '{"tenant":"selected","keep":1}' },
          },
        ],
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 0,
        updateRowOutcomes: [
          { rowIndex: 0, status: "not_applied" },
          { rowIndex: 1, status: "not_applied" },
        ],
      },
    });
    expect(client.update).not.toHaveBeenCalled();
    expect(client.index).not.toHaveBeenCalled();
  });

  it("reports an invalid original source as not applied before calling the client", async () => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    await expect(
      driver.updateRows({
        ...request,
        updates: [
          {
            primaryKeys: primaryKeys(page),
            changes: { _source: '{"tenant":"edited"}' },
            originalValues: { _source: "not json" },
          },
        ],
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 0,
        updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }],
      },
    });
    expect(client.update).not.toHaveBeenCalled();
    expect(client.index).not.toHaveBeenCalled();
  });

  it("rejects conditional partial changes before writing or generating a preview", async () => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    const update = {
      primaryKeys: primaryKeys(page),
      originalValues: {
        _source: '{"tenant":"selected","keep":{"nested":1}}',
      },
      changes: { tenant: "edited" },
    };
    const message =
      /conditional _source updates require a complete replacement/;
    await expect(
      driver.buildMutationPreviewStatements(
        "update",
        "default",
        "indices",
        "current",
        update,
      ),
    ).rejects.toThrow(message);
    await expect(
      driver.updateRows({ ...request, updates: [update] }),
    ).rejects.toThrow(message);
    expect(client.update).not.toHaveBeenCalled();
    expect(client.index).not.toHaveBeenCalled();
  });

  it("preserves the read-only identity through Viewer apply and delete preflight", async () => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    const manager = createFakeConnectionManager({
      getConnection: () => ({ type: "elasticsearch", readOnly: false }),
      getDriver: () => driver,
    });
    const updates = [
      {
        primaryKeys: primaryKeys(page),
        changes: { _source: '{"tenant":"edited"}' },
        originalValues: { _source: '{"tenant":"selected"}' },
      },
    ];
    const prepared = prepareApplyChangesPlan(
      manager,
      "es-identity",
      "default",
      "indices",
      "current",
      updates,
      page.columns,
    );
    expect(prepared.executable).toBe(true);
    const applied = await applyChangesTransactional(
      manager,
      "es-identity",
      "default",
      "indices",
      "current",
      updates,
      page.columns,
    );
    expect(applied.success).toBe(true);
    expect(client.update.mock.calls[0][0]).toMatchObject({
      index: "records-1",
      routing: "tenant /+?&0",
      if_seq_no: 3,
      if_primary_term: 1,
    });
    const service = new TableMutationService(manager, {
      getColumns: async () => page.columns,
    });
    const plan = await service.prepareDeleteRowsPlan(
      "es-identity",
      "default",
      "indices",
      "current",
      [primaryKeys(page)],
    );
    expect(plan?.primaryKeyValuesList).toEqual([primaryKeys(page)]);
    if (!plan) throw new Error("Expected a delete plan");
    await service.executePreparedDeletePlan(plan);
    expect(client.delete.mock.calls[0][0]).toMatchObject({
      index: "records-1",
      routing: "tenant /+?&0",
      if_seq_no: 3,
    });
  });

  it("does not require a read identity when inserting a new non-routing row", async () => {
    const { driver, client } = fixture();
    const columns = await driver.describeColumns(
      "default",
      "indices",
      "current",
    );
    const manager = createFakeConnectionManager({
      getConnection: () => ({ type: "elasticsearch", readOnly: false }),
      getDriver: () => driver,
    });
    const service = new TableMutationService(manager, {
      getColumns: async () => columns,
    });
    await insertTableRow(
      service,
      "es-identity",
      "default",
      "indices",
      "current",
      {
        _id: "new",
        _source: '{"tenant":"new"}',
      },
    );
    expect(client.index).toHaveBeenCalledWith(
      {
        index: "current",
        id: "new",
        document: { tenant: "new" },
        op_type: "create",
      },
      undefined,
    );
  });

  it.each([
    "PUT",
    "POST",
  ])("preserves an application _identity in raw %s document bodies", async (method) => {
    const { driver, client } = fixture();
    const document = { _identity: "business-value", value: 1 };
    await driver.query(
      `${method} /records-1/_doc/example\n${JSON.stringify(document)}`,
    );
    expect(client.index.mock.calls[0][0].document).toEqual(document);
  });

  it.each([
    "insert",
    "replace",
  ] as const)("preserves an application _source._identity when executing %s previews", async (operation) => {
    const { driver, client } = fixture();
    const document = { _identity: "business-value", value: 1 };
    let preview: string;
    if (operation === "insert") {
      const values = { _id: "new", _source: JSON.stringify(document) };
      [preview] = await driver.buildMutationPreviewStatements(
        "insert",
        "default",
        "indices",
        "records-1",
        { values },
      );
      await driver.insertRow({
        database: "default",
        schema: "indices",
        table: "records-1",
        values,
      });
    } else {
      const page = await driver.readTablePage(request);
      const update = {
        primaryKeys: primaryKeys(page),
        changes: { _source: JSON.stringify(document) },
      };
      [preview] = await driver.buildMutationPreviewStatements(
        "update",
        "default",
        "indices",
        "current",
        update,
      );
      await driver.updateRows({
        database: "default",
        schema: "indices",
        table: "current",
        updates: [update],
      });
    }
    expect(client.index.mock.calls[0][0].document).toEqual(document);
    await driver.query(preview);
    expect(client.index).toHaveBeenCalledTimes(2);
    expect(client.index.mock.calls[1][0].document).toEqual(document);
  });

  it("allows a safe repair with imprecise display originals and a complete read identity", async () => {
    const { driver } = fixture();
    const columns = await driver.describeColumns(
      "default",
      "indices",
      "current",
    );
    const manager = createFakeConnectionManager({
      getConnection: () => ({ readOnly: false }),
      getDriver: () => driver,
    });
    const prepared = prepareApplyChangesPlan(
      manager,
      "es-identity",
      "default",
      "indices",
      "current",
      [
        {
          primaryKeys: elasticsearchKeys(
            driver,
            "same-id",
            "records-1",
            "current",
          ),
          changes: { _source: '{"amount":42}' },
          originalValues: { _source: '{"amount":9007199254740993}' },
        },
      ],
      columns,
    );
    expect(prepared.executable).toBe(true);
  });

  it.each([
    null,
    { column: "_id", direction: "asc" as const },
  ])("keeps routed twins distinct through page/PK/delete/preview (sort=%j)", async (sort) => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage({ ...request, sort });
    const keys = primaryKeys(page);
    expect(keys._identity).toEqual(expect.any(String));
    expect(keys).not.toEqual(primaryKeys(page, 0));
    expect(page.columns.filter((column) => column.isPrimaryKey)).toMatchObject([
      { name: "_id", nullable: false },
      { name: "_identity", nullable: false, isReadOnly: true },
    ]);
    expect(
      page.columns.filter((column) => column.insertOnly).map((c) => c.name),
    ).toEqual(["_id"]);
    expect(
      await driver.getIndexes("default", "indices", "current"),
    ).toMatchObject([
      { columns: ["_id", "_identity"], unique: true, primary: true },
    ]);
    expect(client.search.mock.calls[0][0]).toMatchObject({
      seq_no_primary_term: true,
    });
    await driver.deleteRows({ ...request, primaryKeyValuesList: [keys] });
    const expected = {
      index: "records-1",
      id: "same-id",
      routing: "tenant /+?&0",
      if_seq_no: 3,
      if_primary_term: 1,
    };
    expect(client.delete).toHaveBeenLastCalledWith(expected, undefined);
    const [preview] = await driver.buildMutationPreviewStatements(
      "delete",
      "default",
      "indices",
      "current",
      { primaryKeys: keys },
    );
    await driver.query(preview);
    expect(client.delete).toHaveBeenLastCalledWith({
      index: expected.index,
      id: expected.id,
      querystring: {
        routing: expected.routing,
        if_seq_no: String(expected.if_seq_no),
        if_primary_term: String(expected.if_primary_term),
      },
    });
  });

  it("preserves identity in exported rows, including no-routing rows", async () => {
    const { driver, client } = fixture();
    const chunks = driver.exportTableChunks({ ...request, chunkSize: 10 });
    const chunk = await chunks.next();
    if (chunk.done) throw new Error("Expected an export chunk");
    expect(chunk.value?.rows.map((row) => row._identity)).toEqual([
      expect.any(String),
      expect.any(String),
    ]);
    const keys = {
      _id: chunk.value.rows[0]._id,
      _identity: chunk.value.rows[0]._identity,
    };
    await driver.deleteRows({ ...request, primaryKeyValuesList: [keys] });
    expect(client.delete).toHaveBeenCalledWith(
      {
        index: "records-1",
        id: "same-id",
        if_seq_no: 0,
        if_primary_term: 1,
      },
      undefined,
    );
    await chunks.return(undefined);
  });

  it.each([
    "partial",
    "replace",
    "conditional",
  ])("keeps update preview and actual write identical: %s", async (mode) => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    const keys = primaryKeys(page);
    const changes =
      mode === "partial"
        ? { tenant: "edited" }
        : { _source: '{"tenant":"edited"}' };
    const originalValues =
      mode === "conditional" ? { _source: '{"tenant":"selected"}' } : undefined;
    await driver.updateRows({
      ...request,
      updates: [{ primaryKeys: keys, changes, originalValues }],
    });
    const method = mode === "replace" ? client.index : client.update;
    const actual = method.mock.calls[0][0];
    expect(actual).toMatchObject({
      index: "records-1",
      routing: "tenant /+?&0",
      if_seq_no: 3,
      if_primary_term: 1,
    });
    expect(JSON.stringify(actual)).not.toContain("_identity");
    const [preview] = await driver.buildMutationPreviewStatements(
      "update",
      "default",
      "indices",
      "current",
      { primaryKeys: keys, changes, originalValues },
    );
    await driver.query(preview);
    const { index, id, routing, if_seq_no, if_primary_term, refresh, ...body } =
      actual;
    expect(method.mock.calls[1][0]).toEqual({
      index,
      id,
      querystring: {
        routing,
        if_seq_no: String(if_seq_no),
        if_primary_term: String(if_primary_term),
        refresh,
      },
      ...(mode === "replace" ? body : { body }),
    });
  });

  it.each([
    "001",
    "true",
    "false",
    "-12",
  ])("preserves literal routing %s when executing previews", async (routing) => {
    const { driver, client } = fixture();
    const keys = elasticsearchKeys(
      driver,
      "same-id",
      "records-1",
      "current",
      routing,
    );
    const [preview] = await driver.buildMutationPreviewStatements(
      "delete",
      "default",
      "indices",
      "current",
      { primaryKeys: keys },
    );
    await driver.query(preview);
    expect(client.delete.mock.calls[0][0]).toMatchObject({
      querystring: { routing },
    });
  });

  const invalidCases = [
    "missing",
    "null",
    "number",
    "malformed",
    "truncated",
    "routing removed",
    "id mismatch",
    "foreign connection",
    "edited target",
    "wrong table",
  ];
  it.each(
    invalidCases,
  )("rejects %s identity before preview, update, or delete can write", async (kind) => {
    const { driver, client } = fixture();
    let keys: Record<string, unknown> = elasticsearchKeys(
      driver,
      "same-id",
      "records-1",
      "current",
      "tenant-0",
    );
    let table = "current";
    if (kind === "missing") keys = { _id: "same-id" };
    if (kind === "null") keys._identity = null;
    if (kind === "number") keys._identity = 42;
    if (kind === "malformed") keys._identity = "broken";
    if (kind === "truncated")
      keys._identity = String(keys._identity).split(".")[0];
    if (kind === "routing removed") {
      const [payload, signature] = String(keys._identity).split(".");
      const parsed = JSON.parse(Buffer.from(payload, "base64url").toString());
      parsed[4] = null;
      keys._identity = `${Buffer.from(JSON.stringify(parsed)).toString("base64url")}.${signature}`;
    }
    if (kind === "id mismatch") keys._id = "other-id";
    if (kind === "foreign connection" || kind === "edited target")
      keys = elasticsearchKeys(
        fixture(
          kind === "edited target" ? { host: "other" } : { id: "es-other" },
        ).driver,
        "same-id",
        "records-1",
        "current",
      );
    if (kind === "wrong table") table = "other";
    for (const operation of ["delete", "update"] as const) {
      await expect(
        driver.buildMutationPreviewStatements(
          operation,
          "default",
          "indices",
          table,
          { primaryKeys: keys, changes: { _source: "{}" } },
        ),
      ).rejects.toThrow(/Refresh the table/);
    }
    await expect(
      driver.buildMutationPreviewStatements(
        "delete",
        "default",
        "indices",
        table,
        { primaryKeyValuesList: [keys] },
      ),
    ).rejects.toThrow(/Refresh the table/);
    await expect(
      driver.deleteRows({ ...request, table, primaryKeyValuesList: [keys] }),
    ).rejects.toMatchObject({
      deleteResult: { affectedRows: 0, rowOutcomes: [{ status: "failed" }] },
    });
    await expect(
      driver.updateRows({
        ...request,
        table,
        updates: [{ primaryKeys: keys, changes: { _source: "{}" } }],
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 0,
        updateRowOutcomes: [{ status: "not_applied" }],
      },
    });
    expect(client.delete).not.toHaveBeenCalled();
    expect(client.update).not.toHaveBeenCalled();
    expect(client.index).not.toHaveBeenCalled();
  });

  it.each([
    "_index",
    "_seq_no",
    "_primary_term",
  ])("makes incomplete %s metadata read-only", async (field) => {
    const { driver, client } = fixture();
    const incomplete: Record<string, unknown> = { ...hits[1] };
    delete incomplete[field];
    client.search.mockResolvedValue({
      hits: { total: { value: 1 }, hits: [incomplete] },
    });
    const page = await driver.readTablePage(request);
    expect(page.rows[0]._identity).toBeNull();
    await expect(
      driver.deleteRows({
        ...request,
        primaryKeyValuesList: [primaryKeys(page, 0)],
      }),
    ).rejects.toThrow(/Refresh/);
    expect(client.delete).not.toHaveBeenCalled();
  });

  it.each([
    ["version conflict", "notfound", false],
    ["document rejection", "failed", false],
    ["network error", "unknown", true],
  ] as const)("reports a delete %s through the viewer delete result", async (mode, status, unknown) => {
    const { driver, client } = fixture();
    const page = await driver.readTablePage(request);
    const keys = primaryKeys(page);
    client.delete.mockRejectedValueOnce(
      mode === "version conflict"
        ? {
            meta: {
              statusCode: 409,
              body: { error: { type: "version_conflict_engine_exception" } },
            },
          }
        : mode === "document rejection"
          ? new errors.ResponseError({
              body: { error: { type: "security_exception" } },
              statusCode: 403,
              headers: {},
              warnings: null,
              meta: {
                context: null,
                name: "test",
                request: {
                  params: { method: "DELETE", path: "/records-1/_doc/same-id" },
                  options: {},
                  id: 1,
                },
                connection: null,
                attempts: 0,
                aborted: false,
              },
            })
          : new Error("Connection lost"),
    );

    const evidence = await driver
      .deleteRows({ ...request, primaryKeyValuesList: [keys] })
      .catch((error: unknown) => getDeleteEvidence(error));
    const result = buildDeleteResult([keys], evidence ?? { affectedRows: 0 });

    expect(result).toMatchObject({
      success: false,
      outcomeUnknown: unknown,
      rowOutcomes: [{ status }],
    });
  });

  it.each([
    "_id",
    "_identity",
  ])("does not permit changing %s", async (field) => {
    const { driver, client } = fixture();
    const keys = elasticsearchKeys(driver, "same-id", "records-1", "current");
    const changes = { [field]: "different" };
    await expect(
      driver.buildMutationPreviewStatements(
        "update",
        "default",
        "indices",
        "current",
        { primaryKeys: keys, changes },
      ),
    ).rejects.toThrow(/read-only/);
    await expect(
      driver.updateRows({
        ...request,
        updates: [{ primaryKeys: keys, changes }],
      }),
    ).rejects.toThrow(/does not support updating/);
    expect(client.update).not.toHaveBeenCalled();
    expect(client.index).not.toHaveBeenCalled();
  });
});
