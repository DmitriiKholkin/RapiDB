import { describe, expect, it, vi } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { formatQueryResult } from "../../src/extension/utils/queryResultFormatting";
import { ELASTICSEARCH_READ_BUDGET } from "../../src/shared/safetyContracts";
import {
  elasticsearchIndexSettings,
  elasticsearchKeys,
  elasticsearchSourceMetadata,
} from "../support/elasticsearchIdentity";

const elasticDatetimeColumn: ColumnTypeMeta = {
  name: "created_at",
  type: "date",
  nativeType: "date",
  category: "datetime",
  nullable: true,
  defaultValue: undefined,
  isPrimaryKey: false,
  primaryKeyOrdinal: undefined,
  isForeignKey: false,
  filterable: true,
  filterOperators: ["eq", "like", "is_null", "is_not_null"],
  valueSemantics: "plain",
};

function createDriver() {
  const driver = new ElasticsearchDriver({
    id: "elasticsearch-data-test",
    name: "Elasticsearch Data Test",
    type: "elasticsearch",
    host: "localhost",
  });

  const search = vi.fn();
  const getMapping = vi.fn();
  const getSettings = vi.fn(
    async (request: { index: string }): Promise<unknown> =>
      elasticsearchIndexSettings(request.index),
  );
  const openPointInTime = vi.fn().mockResolvedValue({ id: "page-pit" });
  const closePointInTime = vi.fn().mockResolvedValue({ succeeded: true });
  const resolveIndex = vi.fn();
  const createIndex = vi.fn();
  const update = vi.fn().mockResolvedValue({ result: "updated" });
  const remove = vi.fn().mockResolvedValue({ result: "deleted" });
  const get = vi.fn();
  const index = vi.fn().mockResolvedValue({ result: "created", _id: "doc-3" });

  (
    driver as unknown as {
      client: {
        get: typeof get;
        search: typeof search;
        openPointInTime: typeof openPointInTime;
        closePointInTime: typeof closePointInTime;
        update: typeof update;
        delete: typeof remove;
        index: typeof index;
        indices: {
          resolveIndex: typeof resolveIndex;
          getMapping: typeof getMapping;
          getSettings: typeof getSettings;
          create: typeof createIndex;
          get: typeof get;
          delete: ReturnType<typeof vi.fn>;
          putMapping: ReturnType<typeof vi.fn>;
          putSettings: ReturnType<typeof vi.fn>;
          updateAliases: ReturnType<typeof vi.fn>;
        };
      } | null;
      connected: boolean;
    }
  ).client = {
    get,
    search,
    openPointInTime,
    closePointInTime,
    update,
    delete: remove,
    index,
    indices: {
      resolveIndex,
      getMapping,
      getSettings,
      create: createIndex,
      get: vi.fn(async ({ index }: { index: string }) =>
        elasticsearchSourceMetadata(index),
      ),
      delete: vi.fn().mockResolvedValue({ acknowledged: true }),
      putMapping: vi.fn().mockResolvedValue({ acknowledged: true }),
      putSettings: vi.fn().mockResolvedValue({ acknowledged: true }),
      updateAliases: vi.fn().mockResolvedValue({ acknowledged: true }),
    },
  };
  (driver as unknown as { connected: boolean }).connected = true;

  return {
    driver,
    search,
    getMapping,
    getSettings,
    resolveIndex,
    createIndex,
    update,
    remove,
    get,
    index,
  };
}

describe("ElasticsearchDriver — metadata and pages", () => {
  it("treats a semicolon after a REST path as a statement separator", async () => {
    const { driver, getMapping, getSettings } = createDriver();
    getMapping.mockResolvedValue({ notes: { mappings: {} } });
    getSettings.mockResolvedValue({ notes: { settings: {} } });

    await driver.query("GET /notes/_mapping;\nGET /notes/_settings");

    expect(getMapping).toHaveBeenCalledWith({
      index: "notes",
      querystring: {},
    });
    expect(getSettings).toHaveBeenCalledWith({
      index: "notes",
      querystring: {},
    });
  });

  it("lists sorted visible concrete indices via resolveIndex", async () => {
    const { driver, resolveIndex } = createDriver();
    resolveIndex.mockResolvedValue({
      indices: [
        { name: "orders", attributes: ["open"] },
        { name: ".internal", attributes: ["open", "hidden"] },
        { name: ".security", attributes: ["open", "system"] },
        { name: "logs-000001", attributes: ["open"], data_stream: "logs" },
        { name: "users", attributes: ["open"] },
      ],
      aliases: [{ name: "users-current", indices: ["users"] }],
      data_streams: [
        {
          name: "logs",
          timestamp_field: "@timestamp",
          backing_indices: ["logs-000001"],
        },
      ],
    });

    await expect(driver.listObjects()).resolves.toEqual([
      { schema: "indices", name: "orders", type: "table" },
      { schema: "indices", name: "users", type: "table" },
    ]);
    expect(resolveIndex).toHaveBeenCalledWith({
      name: "*",
      expand_wildcards: ["open", "closed", "hidden"],
      allow_no_indices: true,
      ignore_unavailable: true,
    });
  });

  it("returns fixed identity/source columns and JSON row payloads for page reads", async () => {
    const { driver, search, getMapping } = createDriver();
    search.mockResolvedValue({
      hits: {
        total: { value: 2, relation: "eq" },
        hits: [
          {
            _id: "doc-2",
            sort: [0],
            _source: {
              created_at: "2026-04-02T10:30:00Z",
              email: "bravo@example.com",
              profile: { tier: "pro" },
              active: false,
              dynamic_seen: "yes",
            },
          },
          {
            _id: "doc-1",
            sort: [1],
            _source: {
              created_at: "2026-04-01T09:00:00Z",
              email: "alpha@example.com",
              profile: { tier: "free" },
              active: true,
              status: null,
              dynamic_seen: "no",
            },
          },
        ],
      },
    });
    getMapping.mockResolvedValue({});

    const described = await driver.describeColumns(
      "default",
      "indices",
      "users",
    );
    const page = await driver.readTablePage({
      database: "default",
      schema: "indices",
      table: "users",
      page: 1,
      pageSize: 10,
      filters: [],
      sort: { column: "_id", direction: "asc" },
      skipCount: false,
    });

    expect(described[0]).toEqual(
      expect.objectContaining({
        name: "_id",
        isPrimaryKey: true,
        primaryKeyOrdinal: 1,
      }),
    );
    expect(described).toEqual([
      expect.objectContaining({
        name: "_id",
        isPrimaryKey: true,
        primaryKeyOrdinal: 1,
      }),
      expect.objectContaining({
        name: "_identity",
        isPrimaryKey: true,
        isReadOnly: true,
      }),
      expect.objectContaining({
        name: "_source",
        category: "json",
      }),
    ]);
    expect(page.totalCount).toBe(2);
    expect(page.rows).toEqual([
      {
        _id: "doc-1",
        _identity: null,
        _source:
          '{"created_at":"2026-04-01T09:00:00Z","email":"alpha@example.com","profile":{"tier":"free"},"active":true,"status":null,"dynamic_seen":"no"}',
      },
      {
        _id: "doc-2",
        _identity: null,
        _source:
          '{"created_at":"2026-04-02T10:30:00Z","email":"bravo@example.com","profile":{"tier":"pro"},"active":false,"dynamic_seen":"yes"}',
      },
    ]);
    expect(search).toHaveBeenCalledTimes(1);
    expect(search).toHaveBeenCalledWith(
      {
        pit: { id: "page-pit", keep_alive: "1m" },
        query: { match_all: {} },
        sort: [{ _shard_doc: "asc" }],
        size: 500,
        search_after: undefined,
        track_total_hits: true,
        allow_partial_search_results: false,
        seq_no_primary_term: true,
      },
      {
        signal: expect.any(AbortSignal),
        requestTimeout: expect.any(Number),
      },
    );
    expect(getMapping).not.toHaveBeenCalled();
  });

  it("keeps fixed _id/_source columns regardless mapping richness", async () => {
    const { driver, search, getMapping } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });
    getMapping.mockResolvedValue({
      users: {
        mappings: {
          properties: {
            binary_value: { type: "binary" },
            boolean_flag: { type: "boolean" },
            keyword_value: { type: "keyword" },
            constant_keyword_value: { type: "constant_keyword" },
            wildcard_value: { type: "wildcard" },
            long_value: { type: "long" },
            scaled_value: { type: "scaled_float" },
            nanos_value: { type: "date_nanos" },
            alias_value: { type: "alias", path: "keyword_value" },
            object_value: {
              properties: {
                inner: { type: "integer" },
              },
            },
            flattened_value: { type: "flattened" },
            nested_value: {
              type: "nested",
              properties: {
                sku: { type: "keyword" },
              },
            },
            join_value: { type: "join" },
            passthrough_value: { type: "passthrough" },
            range_value: { type: "integer_range" },
            ip_value: { type: "ip" },
            version_value: { type: "version" },
            murmur3_value: { type: "murmur3" },
            aggregate_metric_value: { type: "aggregate_metric_double" },
            histogram_value: { type: "histogram" },
            exponential_histogram_value: { type: "exponential_histogram" },
            tdigest_value: { type: "tdigest" },
            text_value: { type: "text" },
            match_only_text_value: { type: "match_only_text" },
            search_as_you_type_value: { type: "search_as_you_type" },
            semantic_text_value: { type: "semantic_text" },
            token_count_value: { type: "token_count" },
            dense_vector_value: { type: "dense_vector" },
            sparse_vector_value: { type: "sparse_vector" },
            rank_feature_value: { type: "rank_feature" },
            rank_features_value: { type: "rank_features" },
            geo_point_value: { type: "geo_point" },
            point_value: { type: "point" },
            percolator_value: { type: "percolator" },
            completion_value: { type: "completion" },
          },
          runtime: {
            runtime_score: { type: "double" },
          },
        },
      },
    });

    const described = await driver.describeColumns(
      "default",
      "indices",
      "users",
    );

    expect(described).toEqual([
      expect.objectContaining({ name: "_id", isPrimaryKey: true }),
      expect.objectContaining({
        name: "_identity",
        isPrimaryKey: true,
        isReadOnly: true,
      }),
      expect.objectContaining({ name: "_source", category: "json" }),
    ]);
  });

  it("returns flattened rows from REST-style search queries", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({
      hits: {
        total: { value: 10_000, relation: "gte" },
        hits: [
          {
            _id: "doc-9",
            _source: {
              title: "Release note",
              tags: ["product", "beta"],
            },
          },
        ],
      },
    });

    const result = await driver.query(
      'POST /notes/_search\n{\n  "query": {\n    "match": {\n      "title": "Release"\n    }\n  },\n  "size": 1\n}',
    );

    expect(search).toHaveBeenCalledWith({
      index: "notes",
      querystring: {},
      body: { size: 1, query: { match: { title: "Release" } } },
    });
    expect(result.columns).toEqual(["_id", "_source"]);
    expect(result.rowCount).toBe(1);
    expect(result.responseMetadata).toEqual([
      { hits: { total: { value: 10_000, relation: "gte" } } },
    ]);
    expect(result.truncated).toBeUndefined();
    expect(result.rows).toEqual([
      {
        __col_0: "doc-9",
        __col_1: '{"title":"Release note","tags":["product","beta"]}',
      },
    ]);
  });

  it("returns aggregations, suggestions and totals from REST-style searches", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValueOnce({
      hits: { total: { value: 42, relation: "eq" }, hits: [] },
      aggregations: { by_tag: { buckets: [{ key: "beta", doc_count: 42 }] } },
    });

    const aggregationsOnly = await driver.query(
      'POST /notes/_search\n{"size":0,"aggs":{"by_tag":{"terms":{"field":"tag"}}}}',
    );

    expect(aggregationsOnly.columns).toEqual(["total", "aggregations"]);
    expect(aggregationsOnly.rows).toEqual([
      {
        __col_0: '{"value":42,"relation":"eq"}',
        __col_1: '{"by_tag":{"buckets":[{"key":"beta","doc_count":42}]}}',
      },
    ]);

    search.mockResolvedValueOnce({
      hits: {
        total: { value: 1, relation: "eq" },
        hits: [{ _index: "notes", _id: "doc-1", _source: { tag: "beta" } }],
      },
      suggest: { fix: [{ text: "bta", options: [{ text: "beta" }] }] },
    });

    const withHits = await driver.query(
      'POST /notes/_search\n{"suggest":{"fix":{"text":"bta","term":{"field":"tag"}}}}',
    );

    expect(withHits.resultSets?.map((resultSet) => resultSet.id)).toEqual([
      "summary",
      "hits",
    ]);
    expect(withHits.resultSets?.[0].columns).toEqual(["total", "suggest"]);
    expect(withHits.resultSets?.[1].columns).toEqual(["_id", "_source"]);
  });

  it("keeps the aggregation summary when hits reach the query row limit", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({
      hits: {
        total: { value: 3, relation: "eq" },
        hits: ["a", "b", "c"].map((id) => ({
          _index: "notes",
          _id: id,
          _source: {},
        })),
      },
      aggregations: { count: { value: 3 } },
    });

    const formatted = formatQueryResult(
      await driver.query(
        'POST /notes/_search\n{"size":3,"aggs":{"count":{"value_count":{"field":"_id"}}}}',
      ),
      2,
    );

    expect(formatted.resultSets?.[0]).toMatchObject({
      id: "summary",
      rows: [{ __col_1: '{"count":{"value":3}}' }],
      truncated: false,
    });
    expect(formatted.resultSets?.[1]).toMatchObject({
      id: "hits",
      truncated: true,
    });
    expect(formatted.resultSets?.[1].rows).toHaveLength(1);
  });

  it("reports multi-statement search result sets without duplicating hits", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({
      hits: {
        total: { value: 1, relation: "eq" },
        hits: [{ _index: "notes", _id: "doc-1", _source: { n: 1 } }],
      },
      aggregations: { count: { value: 1 } },
    });

    const result = await driver.query(
      'POST /notes/_search\n{"aggs":{"count":{"value_count":{"field":"_id"}}}}\nPOST /notes/_search\n{}',
    );
    const [statement] = JSON.parse(String(result.rows[0].__col_0));

    expect(statement).not.toHaveProperty("rows");
    expect(statement.resultSets).toEqual([
      {
        id: "summary",
        rows: [
          {
            total: '{"value":1,"relation":"eq"}',
            aggregations: '{"count":{"value":1}}',
          },
        ],
      },
      { id: "hits", rows: [{ _id: "doc-1", _source: '{"n":1}' }] },
    ]);
  });

  it.each([
    "POST /notes,archive/_search",
    "POST /notes-*/_search",
    "POST /notes-alias/_search",
    "POST /_search",
  ])("includes _index in multi-index search results: %s", async (path) => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({
      hits: {
        hits: [
          { _index: "notes", _id: "same", _source: { n: 1 } },
          { _index: "archive", _id: "same", _source: { n: 2 } },
        ],
      },
    });

    const result = await driver.query(`${path}\n{}`);

    expect(result.columns).toEqual(["_id", "_index", "_source"]);
    expect(result.rows).toEqual([
      { __col_0: "same", __col_1: "notes", __col_2: '{"n":1}' },
      { __col_0: "same", __col_1: "archive", __col_2: '{"n":2}' },
    ]);
  });

  it("preserves size zero in REST-style search bodies", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });

    const result = await driver.query(
      'POST /notes/_search\n{"query":{"match_all":{}},"size":0}',
    );

    expect(search).toHaveBeenCalledWith(
      expect.objectContaining({
        body: { query: { match_all: {} }, size: 0 },
      }),
    );
    expect(result.rowCount).toBe(0);
    expect(result.rows).toEqual([]);
  });

  it("preserves size zero in REST-style search query parameters", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });

    const result = await driver.query("GET /notes/_search?size=0");

    expect(search).toHaveBeenCalledWith(
      expect.objectContaining({ querystring: { size: 0 } }),
    );
    expect(result.rowCount).toBe(0);
    expect(result.rows).toEqual([]);
  });

  it("leaves negative REST search sizes for Elasticsearch to reject", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });

    await driver.query('POST /notes/_search\n{"size":-1}');

    expect(search).toHaveBeenCalledWith(
      expect.objectContaining({ body: { size: -1 } }),
    );
  });

  it("does not truncate fractional negative REST search sizes to zero", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });

    await driver.query('POST /notes/_search\n{"size":-0.5}');

    expect(search).toHaveBeenCalledWith(
      expect.objectContaining({ body: { size: -0.5 } }),
    );
  });

  it("clamps REST-style search body size to hard cap", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });

    await driver.query(
      `POST /notes/_search\n{\n  "query": {\n    "match_all": {}\n  },\n  "size": ${ELASTICSEARCH_READ_BUDGET.hardCap + 5000}\n}`,
    );

    expect(search).toHaveBeenCalledWith(
      expect.objectContaining({
        index: "notes",
        body: expect.objectContaining({
          size: ELASTICSEARCH_READ_BUDGET.hardCap,
        }),
      }),
    );
  });

  it("clamps REST-style search query param size to hard cap", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({ hits: { hits: [] } });

    await driver.query(
      `POST /_search?size=${ELASTICSEARCH_READ_BUDGET.hardCap + 3000}\n{\n  "query": {\n    "match_all": {}\n  }\n}`,
    );

    expect(search).toHaveBeenCalledWith(
      expect.objectContaining({
        querystring: { size: ELASTICSEARCH_READ_BUDGET.hardCap },
      }),
    );
  });

  it("executes REST-style update and delete document commands", async () => {
    const { driver, update, remove } = createDriver();

    await expect(
      driver.query(
        'POST /users/_update/doc-3?refresh=wait_for\n{\n  "doc": {\n    "email": "charlie+updated@example.com"\n  }\n}',
      ),
    ).resolves.toEqual(
      expect.objectContaining({
        columns: ["result", "index", "id"],
        rowCount: 1,
        affectedRows: 1,
      }),
    );
    expect(update).toHaveBeenCalledWith({
      index: "users",
      id: "doc-3",
      querystring: { refresh: "wait_for" },
      body: {
        doc: { email: "charlie+updated@example.com" },
      },
    });

    await expect(
      driver.query("DELETE /users/_doc/doc-3?refresh=wait_for"),
    ).resolves.toEqual(
      expect.objectContaining({
        columns: ["result", "index", "id"],
        rowCount: 1,
        affectedRows: 1,
      }),
    );
    expect(remove).toHaveBeenCalledWith({
      index: "users",
      id: "doc-3",
      querystring: { refresh: "wait_for" },
    });
  });

  it("counts an update that changed nothing as 0 rows, also in a script", async () => {
    const { driver, update } = createDriver();
    update.mockResolvedValue({ result: "noop" });

    await expect(
      driver.query('POST /users/_update/doc-3\n{"doc":{"email":"same"}}'),
    ).resolves.toEqual(expect.objectContaining({ affectedRows: 0 }));
    const script = await driver.query(
      'POST /users/_update/doc-3\n{"doc":{"email":"same"}}\n\nPOST /users/_update/doc-4\n{"doc":{"email":"same"}}',
    );
    expect(script.affectedRows).toBe(0);
  });

  it("reports no row count for an alias change, and the actions an alias reply lists as failed", async () => {
    const { driver } = createDriver();
    const updateAliases = (
      driver as unknown as {
        client: { indices: { updateAliases: ReturnType<typeof vi.fn> } };
      }
    ).client.indices.updateAliases;
    const body =
      'POST /_aliases\n{"actions":[{"add":{"index":"a","alias":"x"}},{"remove":{"index":"a","alias":"gone","must_exist":false}}]}';

    const plain = await driver.query(body);
    expect(plain.affectedRows).toBeUndefined();
    expect(plain.writeReport).toBeUndefined();

    updateAliases.mockResolvedValueOnce({
      acknowledged: true,
      errors: true,
      action_results: [
        { action: { type: "add" }, status: 200 },
        {
          action: { type: "remove" },
          status: 404,
          error: {
            type: "aliases_not_found_exception",
            reason: "aliases [gone] missing",
          },
        },
      ],
    });
    const partial = await driver.query(body);
    expect(partial.affectedRows).toBeUndefined();
    expect(partial.writeReport).toEqual({
      status: "partial",
      summary:
        "Elasticsearch reported that 1 of the 2 listed alias action(s) failed; the others were applied.",
      counts: { actions: 2, failedActions: 1 },
      itemErrors: [
        {
          engine: "elasticsearch",
          index: 1,
          code: 404,
          codeName: "aliases_not_found_exception",
          message: "aliases [gone] missing",
        },
      ],
    });
  });

  it("does not invent document counts for metadata acknowledgements", async () => {
    const { driver } = createDriver();
    const indices = (
      driver as unknown as {
        client: {
          indices: {
            putMapping: ReturnType<typeof vi.fn>;
            putSettings: ReturnType<typeof vi.fn>;
          };
        };
      }
    ).client.indices;
    indices.putMapping.mockResolvedValueOnce({ acknowledged: false });
    const mapping = await driver.query(
      'PUT /notes/_mapping\n{"properties":{"tag":{"type":"keyword"}}}',
    );
    expect(mapping.affectedRows).toBeUndefined();
    expect(mapping.writeReport).toMatchObject({
      status: "unknown",
      summary: expect.stringContaining("did not acknowledge"),
    });
    const settings = await driver.query(
      'PUT /notes/_settings\n{"index":{"number_of_replicas":0}}',
    );
    expect(settings.affectedRows).toBeUndefined();
    expect(settings.writeReport).toBeUndefined();
  });

  it("does not convert missing alias diagnostics or an earlier read into applied work", async () => {
    const { driver } = createDriver();
    const updateAliases = (
      driver as unknown as {
        client: { indices: { updateAliases: ReturnType<typeof vi.fn> } };
      }
    ).client.indices.updateAliases;
    const aliases =
      'POST /_aliases\n{"actions":[{"add":{"index":"notes","alias":"x"}}]}';
    updateAliases.mockResolvedValueOnce({ acknowledged: true, errors: true });
    const incomplete = await driver.query(aliases);
    expect(incomplete.writeReport).toMatchObject({
      status: "unknown",
      summary: expect.stringContaining("without details"),
    });
    expect(incomplete.writeReport?.counts).toBeUndefined();
    const failed = Array.from({ length: 25 }, () => ({
      status: 404,
      error: { type: "alias_missing" },
    }));
    updateAliases.mockResolvedValueOnce({
      acknowledged: true,
      errors: true,
      action_results: failed,
    });
    const script = await driver.query(`GET /notes/_settings;\n${aliases}`);
    expect(script.affectedRows).toBeUndefined();
    expect(script.writeReport).toMatchObject({
      status: "failed",
      counts: { actions: 25, failedActions: 25 },
      statements: [
        {
          statement: 2,
          status: "failed",
          counts: { actions: 25, failedActions: 25 },
        },
      ],
      diagnosticsTruncated: true,
    });
    expect(script.writeReport?.itemErrors?.[0]).toMatchObject({
      statement: 2,
      index: 0,
    });
  });

  it("executes multiple REST-style mutation statements from one editor buffer", async () => {
    const { driver, update } = createDriver();

    const result = await driver.query(
      'POST /app_logs/_update/acQgPZ4BXTUBdY62RrjQ?refresh=wait_for\n{\n  "doc": {\n    "host": "server-11.example.com"\n  }\n}\n\nPOST /app_logs/_update/asQgPZ4BXTUBdY62RrjQ?refresh=wait_for\n{\n  "doc": {\n    "message": "Database connection pool exhausted - all 111 connections in use"\n  }\n}',
    );

    expect(update).toHaveBeenNthCalledWith(1, {
      index: "app_logs",
      id: "acQgPZ4BXTUBdY62RrjQ",
      querystring: { refresh: "wait_for" },
      body: {
        doc: { host: "server-11.example.com" },
      },
    });
    expect(update).toHaveBeenNthCalledWith(2, {
      index: "app_logs",
      id: "asQgPZ4BXTUBdY62RrjQ",
      querystring: { refresh: "wait_for" },
      body: {
        doc: {
          message:
            "Database connection pool exhausted - all 111 connections in use",
        },
      },
    });
    expect(result.columns).toEqual(["results"]);
    expect(result.rowCount).toBe(1);
    expect(result.affectedRows).toBe(2);
    expect(result.rows[0]?.__col_0).toContain('"affectedRows":1');
    expect(result.rows[0]?.__col_0).toContain(
      "POST /app_logs/_update/acQgPZ4BXTUBdY62RrjQ?refresh=wait_for",
    );
  });

  it("executes REST-style PUT index DDL produced by Show DDL", async () => {
    const { driver, createIndex } = createDriver();
    createIndex.mockResolvedValue({
      acknowledged: true,
      shards_acknowledged: true,
      index: "app_logs_clone",
    });

    const result = await driver.query(
      'PUT /app_logs_clone\n{\n  "settings": {\n    "number_of_shards": "1",\n    "number_of_replicas": "0"\n  },\n  "mappings": {\n    "properties": {\n      "message": {\n        "type": "text"\n      },\n      "level": {\n        "type": "keyword"\n      }\n    }\n  }\n}',
    );

    expect(createIndex).toHaveBeenCalledWith({
      index: "app_logs_clone",
      querystring: {},
      body: {
        settings: {
          number_of_shards: "1",
          number_of_replicas: "0",
        },
        mappings: {
          properties: {
            message: { type: "text" },
            level: { type: "keyword" },
          },
        },
      },
    });
    expect(result.columns).toEqual([
      "acknowledged",
      "shards_acknowledged",
      "index",
    ]);
    expect(result.rows).toEqual([
      {
        __col_0: true,
        __col_1: true,
        __col_2: "app_logs_clone",
      },
    ]);
  });

  it("keeps fixed columns available when _source filters eliminate every row", async () => {
    const { driver, search, getMapping } = createDriver();
    search.mockResolvedValueOnce({
      hits: {
        total: { value: 0, relation: "eq" },
        hits: [],
      },
    });
    getMapping.mockResolvedValue({});

    const page = await driver.readTablePage({
      database: "default",
      schema: "indices",
      table: "users",
      page: 1,
      pageSize: 10,
      filters: [
        {
          column: "_source",
          operator: "like",
          value: "%missing@example.com%",
        },
      ],
      sort: { column: "_id", direction: "asc" },
      skipCount: false,
    });

    expect(page.rows).toEqual([]);
    expect(page.totalCount).toBe(0);
    expect(page.columns).toEqual([
      expect.objectContaining({ name: "_id", isPrimaryKey: true }),
      expect.objectContaining({
        name: "_identity",
        isPrimaryKey: true,
        isReadOnly: true,
      }),
      expect.objectContaining({ name: "_source", category: "json" }),
    ]);
  });

  it("uses _id as request metadata instead of indexing it inside the document body", async () => {
    const { driver, index } = createDriver();

    await expect(
      driver.insertRow({
        database: "default",
        schema: "indices",
        table: "users",
        values: {
          _id: "doc-3",
          email: "charlie@example.com",
          active: true,
        },
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    expect(index).toHaveBeenCalledWith(
      {
        index: "users",
        id: "doc-3",
        document: {
          email: "charlie@example.com",
          active: true,
        },
        op_type: "create",
        refresh: "wait_for",
      },
      undefined,
    );
    expect(
      (
        await driver.buildMutationPreviewStatements(
          "insert",
          "default",
          "indices",
          "users",
          {
            values: {
              _id: "doc-3",
              email: "charlie@example.com",
              active: true,
            },
          },
        )
      )[0],
    ).toBe(
      'PUT /users/_doc/doc-3?op_type=create&refresh=wait_for\n{\n  "email": "charlie@example.com",\n  "active": true\n}',
    );
    expect(
      (
        await driver.buildMutationPreviewStatements(
          "update",
          "default",
          "indices",
          "users",
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: { active: false },
          },
        )
      )[0],
    ).toBe(
      'POST /users/_update/doc-3?if_seq_no=3&if_primary_term=1&refresh=wait_for\n{\n  "doc": {\n    "active": false\n  }\n}',
    );
    expect(
      (
        await driver.buildMutationPreviewStatements(
          "delete",
          "default",
          "indices",
          "users",
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
          },
        )
      )[0],
    ).toBe(
      "DELETE /users/_doc/doc-3?if_seq_no=3&if_primary_term=1&refresh=wait_for",
    );
  });

  it("normalizes viewer-formatted datetime edits back to REST payload syntax", async () => {
    const { driver } = createDriver();

    const coerced = driver.coerceInputValue(
      "2026-04-01 09:00:00.123+0000",
      elasticDatetimeColumn,
    );

    expect(coerced).toBe("2026-04-01T09:00:00.123+00:00");
    expect(
      (
        await driver.buildMutationPreviewStatements(
          "update",
          "default",
          "indices",
          "users",
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: { created_at: coerced },
          },
        )
      )[0],
    ).toBe(
      'POST /users/_update/doc-3?if_seq_no=3&if_primary_term=1&refresh=wait_for\n{\n  "doc": {\n    "created_at": "2026-04-01T09:00:00.123+00:00"\n  }\n}',
    );
  });

  it("uses an atomic original-source condition for table updates", async () => {
    const { driver, update } = createDriver();

    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: { _source: '{"active":false}' },
            originalValues: { _source: '{"active":true}' },
          },
        ],
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    expect(update).toHaveBeenCalledWith(
      expect.objectContaining({
        id: "doc-3",
        script: expect.objectContaining({
          params: {
            original: { active: true },
            next: { active: false },
          },
        }),
      }),
      undefined,
    );
  });

  it.each([
    "",
    "   ",
    null,
  ])("rejects an empty _source update instead of wiping the document: %j", async (source) => {
    const { driver, update, index } = createDriver();
    const sourceColumn = {
      ...elasticDatetimeColumn,
      name: "_source",
      type: "object",
      nativeType: "object",
      category: "json",
    } as ColumnTypeMeta;

    expect(() => driver.coerceTableEditValue(source, sourceColumn)).toThrow(
      /must be a JSON object/,
    );
    expect(driver.coerceTableEditValue("{}", sourceColumn)).toEqual({});
    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: { _source: source },
          },
        ],
      }),
    ).rejects.toThrow(/must be a JSON object/);
    expect(index).not.toHaveBeenCalled();
    expect(update).not.toHaveBeenCalled();
  });

  it("supports updates without an original snapshot when a read identity is supplied", async () => {
    const { driver, update, index } = createDriver();

    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: {
              _source: '{"active":false}',
            },
          },
        ],
      }),
    ).resolves.toEqual({ affectedRows: 1 });

    expect(index).toHaveBeenCalledWith(
      {
        index: "users",
        id: "doc-3",
        if_seq_no: 3,
        if_primary_term: 1,
        document: { active: false },
        refresh: "wait_for",
      },
      undefined,
    );
    expect(update).not.toHaveBeenCalled();
  });

  it("reports per-document results for partial Elasticsearch updates", async () => {
    const { driver, update } = createDriver();
    update
      .mockResolvedValueOnce({ result: "updated" })
      .mockResolvedValueOnce({ result: "noop" });

    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-1"),
            changes: { active: false },
          },
          {
            primaryKeys: elasticsearchKeys(driver, "doc-2"),
            changes: { active: false },
          },
        ],
      }),
    ).resolves.toEqual({ affectedRows: 2 });
  });

  it("treats a conditional script noop as a rejected snapshot", async () => {
    const { driver, update } = createDriver();
    update.mockResolvedValueOnce({ result: "noop" });
    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-1"),
            changes: { _source: '{"active":false}' },
            originalValues: { _source: '{"active":true}' },
          },
        ],
      }),
    ).resolves.toEqual({
      affectedRows: 0,
      updateRowOutcomes: [
        { rowIndex: 0, status: "not_applied", conflict: true },
      ],
    });
  });

  it.each([
    [
      {
        meta: {
          statusCode: 409,
          body: { error: { type: "version_conflict_engine_exception" } },
        },
      },
      "not_applied",
    ],
    [
      {
        meta: { statusCode: 409, body: { error: { type: "other_exception" } } },
      },
      "unknown",
    ],
    [
      {
        meta: {
          statusCode: 500,
          body: { error: { type: "version_conflict_engine_exception" } },
        },
      },
      "unknown",
    ],
  ])("classifies only a confirmed version conflict as not applied", async (error, status) => {
    const { driver, update } = createDriver();
    update
      .mockResolvedValueOnce({ result: "updated" })
      .mockRejectedValueOnce(error);
    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: ["doc-1", "doc-2", "doc-3"].map((id) => ({
          primaryKeys: elasticsearchKeys(driver, id),
          changes: { active: false },
        })),
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 1,
        updateRowOutcomes: [
          { rowIndex: 0, status: "applied" },
          { rowIndex: 1, status },
          { rowIndex: 2, status: "not_applied" },
        ],
      },
    });
    expect(update).toHaveBeenCalledTimes(2);
  });

  it("retains successful Elasticsearch documents when a later update errors", async () => {
    const { driver, update } = createDriver();
    update
      .mockResolvedValueOnce({ result: "updated" })
      .mockRejectedValueOnce(new Error("Connection lost"));

    await expect(
      driver.updateRows({
        database: "default",
        schema: "indices",
        table: "users",
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-1"),
            changes: { active: false },
          },
          {
            primaryKeys: elasticsearchKeys(driver, "doc-2"),
            changes: { active: false },
          },
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: { active: false },
          },
        ],
      }),
    ).rejects.toMatchObject({
      result: {
        affectedRows: 1,
        updateRowOutcomes: [
          { rowIndex: 0, status: "applied" },
          { rowIndex: 1, status: "unknown" },
          { rowIndex: 2, status: "not_applied" },
        ],
      },
    });
  });
});
