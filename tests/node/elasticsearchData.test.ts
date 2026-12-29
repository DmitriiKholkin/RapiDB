import { errors } from "@elastic/elasticsearch";
import { describe, expect, it, vi } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";
import {
  isRequestRefusal,
  isRetryableRequestRefusal,
} from "../../src/extension/dbDrivers/requestRefusal";
import {
  type ColumnTypeMeta,
  statementResultSetsOf,
} from "../../src/extension/dbDrivers/types";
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

function rejectedUpdate() {
  return responseError(404, {
    error: { type: "document_missing_exception", reason: "missing" },
  });
}

function responseError(statusCode: number, body: unknown) {
  return new errors.ResponseError({
    body,
    statusCode,
    headers: {},
    warnings: null,
    meta: {
      context: null,
      name: "elasticsearch-js",
      request: {
        params: { method: "POST", path: "/notes/_update/missing" },
        options: {},
        id: 1,
      },
      connection: null,
      attempts: 0,
      aborted: false,
    },
  } as never);
}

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
  const mget = vi.fn().mockResolvedValue({ docs: [] });
  const refresh = vi.fn().mockResolvedValue({ _shards: { failed: 0 } });
  const getIndex = vi.fn(
    async ({ index }: { index: string }): Promise<unknown> =>
      elasticsearchSourceMetadata(index),
  );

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
        mget: typeof mget;
        indices: {
          refresh: typeof refresh;
          resolveIndex: typeof resolveIndex;
          getMapping: typeof getMapping;
          getSettings: typeof getSettings;
          create: typeof createIndex;
          get: typeof getIndex;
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
    mget,
    indices: {
      refresh,
      resolveIndex,
      getMapping,
      getSettings,
      create: createIndex,
      get: getIndex,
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
    mget,
    refresh,
    getIndex,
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

  it("returns each hit's sort values for search_after paging", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({
      hits: {
        total: { value: 2, relation: "eq" },
        hits: [
          { _id: "a", _source: {}, sort: ["SKU-00001", "9007199254740993"] },
          { _id: "b", _source: {}, sort: ["SKU-00002", 7] },
        ],
      },
    });

    const result = await driver.query(
      'POST /products/_search\n{"size":2,"sort":[{"sku":"asc"},{"n":"asc"}],"_source":false}',
    );

    expect(result.columns).toEqual(["_id", "_source", "sort"]);
    expect(result.rows).toEqual([
      {
        __col_0: "a",
        __col_1: "{}",
        __col_2: '["SKU-00001","9007199254740993"]',
      },
      { __col_0: "b", __col_1: "{}", __col_2: '["SKU-00002",7]' },
    ]);
  });

  it("reports the point-in-time id a PIT search returns", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValue({
      pit_id: "next-pit",
      hits: {
        total: { value: 1, relation: "eq" },
        hits: [{ _index: "products", _id: "a", _source: {}, sort: [1, 5] }],
      },
    });

    const result = await driver.query(
      'POST /_search\n{"size":1,"pit":{"id":"old-pit","keep_alive":"1m"},"sort":["_shard_doc"]}',
    );

    expect(result.responseMetadata).toEqual([
      { hits: { total: { value: 1, relation: "eq" } }, pit_id: "next-pit" },
    ]);
    expect(result.columns).toEqual(["_id", "_index", "_source", "sort"]);
  });

  it.each([
    "POST /products/_search?filter_path=aggregations.total\n{}",
    "GET /products/_doc/a?filter_path=_source",
    "GET /products/_mapping?filter_path=*.mappings",
    'PUT /products/_doc/a?filter_path=_id\n{"n":1}',
    "POST /products/_search?scroll=1m\n{}",
  ])("refuses response-shaping or scroll parameters it cannot follow: %s", async (query) => {
    const { driver, search, get, getMapping, index } = createDriver();

    await expect(driver.query(query)).rejects.toThrow(
      /does not support the (filter_path|scroll) query parameter/,
    );
    for (const call of [search, get, getMapping, index]) {
      expect(call).not.toHaveBeenCalled();
    }
  });

  it.each([
    "GET /products/_search?format=yaml",
    "POST /products/_search?format=cbor\n{}",
    "POST /_search?format=smile\n{}",
    "GET /products/_doc/a?format=yaml",
    "GET /products/_mapping?format=yaml",
    'POST /products/_update/a?format=yaml\n{"doc":{"n":1}}',
    'PUT /products/_doc/a?format=yaml\n{"n":1}',
  ])("refuses a reply format other than JSON before sending: %s", async (query) => {
    const { driver, search, get, getMapping, index, update } = createDriver();

    await expect(driver.query(query)).rejects.toThrow(
      /RapiDB reads Elasticsearch replies as JSON only: send the request without the format parameter \(or with format=json\)\./,
    );
    for (const call of [search, get, getMapping, index, update]) {
      expect(call).not.toHaveBeenCalled();
    }
  });

  it("accepts format=json", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValueOnce({
      hits: { total: { value: 0, relation: "eq" }, hits: [] },
    });
    await driver.query("GET /products/_search?format=JSON");
    expect(search).toHaveBeenCalledOnce();
  });

  it("marks a search that terminate_after stopped early", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValueOnce({
      terminated_early: true,
      hits: {
        total: { value: 1, relation: "eq" },
        hits: [{ _id: "a", _source: { n: 1 } }],
      },
    });
    const result = await driver.query(
      'POST /products/_search\n{"terminate_after":1}',
    );
    expect(result.responseMetadata).toEqual([
      {
        hits: { total: { value: 1, relation: "eq" } },
        terminated_early: true,
      },
    ]);
  });

  it("refuses with its own words a search that timed out or lost a shard", async () => {
    const { driver, search } = createDriver();
    for (const reply of [
      { timed_out: true },
      { _shards: { total: 2, successful: 1, failed: 1 } },
    ]) {
      search.mockResolvedValueOnce({
        ...reply,
        hits: { total: { value: 1, relation: "eq" }, hits: [] },
      });
      const error = await driver
        .query("POST /products/_search\n{}")
        .catch((caught: unknown) => caught);
      expect(isRequestRefusal(error)).toBe(true);
      expect(isRetryableRequestRefusal(error)).toBe(true);
      expect((error as Error).message).toMatch(
        /^Elasticsearch search returned incomplete results/,
      );
    }
  });

  it("gives an untracked hit total as null, not -1", async () => {
    const { driver, search } = createDriver();
    search.mockResolvedValueOnce({ hits: { total: -1, hits: [] } });
    const legacy = await driver.query(
      'POST /products/_search?rest_total_hits_as_int=true\n{"size":0,"track_total_hits":false}',
    );
    expect(legacy.responseMetadata).toEqual([{ hits: { total: null } }]);
    expect(legacy.rows).toEqual([{ __col_0: null }]);

    search.mockResolvedValueOnce({ hits: { hits: [] } });
    const current = await driver.query(
      'POST /products/_search\n{"size":0,"track_total_hits":false}',
    );
    expect(current.responseMetadata).toEqual([{ hits: { total: null } }]);
  });

  it("returns each hit's explanation, refuses profile and leaves out a _source Elasticsearch omitted", async () => {
    const { driver, search } = createDriver();
    const explanation = { value: 1, description: "ConstantScore", details: [] };
    search.mockResolvedValueOnce({
      hits: {
        total: { value: 1, relation: "eq" },
        hits: [{ _id: "a", _explanation: explanation }],
      },
    });
    const explained = await driver.query(
      'POST /products/_search?explain=true\n{"_source":false}',
    );
    expect(explained.columns).toEqual(["_id", "_explanation"]);
    expect(JSON.parse(String(explained.rows[0].__col_1))).toEqual(explanation);

    await expect(
      driver.query('POST /products/_search\n{"profile":true}'),
    ).rejects.toThrow(/does not return a search profile/);
    expect(search).toHaveBeenCalledOnce();
  });

  it("keeps a read script's earlier results when a later request fails", async () => {
    const { driver, search, get } = createDriver();
    get.mockResolvedValue({
      _index: "products",
      _id: "a",
      found: true,
      _seq_no: 0,
      _primary_term: 1,
      _source: { n: 1 },
    });
    search.mockRejectedValueOnce(new Error("illegal_argument_exception"));
    const result = await driver.query(
      [
        "GET /products/_doc/a",
        "GET /products/_search?made_up=yes",
        "GET /products/_doc/b",
      ].join("\n"),
    );
    expect(get).toHaveBeenCalledOnce();
    expect(result.failedStatement).toEqual({ number: 2, of: 3 });
    expect(result.error).toMatch(
      /^Elasticsearch statement 2 of 3 failed after 1 of 3 statements returned results; the remaining statements were not sent\. illegal_argument_exception$/,
    );
    expect(result.writeReport).toMatchObject({
      status: "failed",
      statements: [{ statement: 2, status: "failed" }],
    });
    expect(result.writeReport?.summary).toMatch(/nothing was written/);
    expect(statementResultSetsOf(result)).toHaveLength(1);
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
      status: "unknown",
      summary:
        "Elasticsearch reported that 1 of the 2 listed alias action(s) failed; the others were acknowledged, which does not show that they changed anything (an alias that is already there is acknowledged too).",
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

  it.each([
    ['PUT /notes/_settings\n{"index":{"refresh_interval":"1s"}}', "unknown"],
    [
      'PUT /notes/_mapping\n{"properties":{"tag":{"type":"keyword"}}}',
      "unknown",
    ],
    [
      'POST /_aliases\n{"actions":[{"add":{"index":"notes","alias":"x"}}]}',
      "unknown",
    ],
    ["DELETE /notes-*", "unknown"],
    ["DELETE /notes?ignore_unavailable=true", "unknown"],
    ["DELETE /notes", "partial"],
    ['PUT /fresh\n{"settings":{}}', "partial"],
    ['PUT /notes/_doc/1\n{"x":1}', "partial"],
    ['POST /notes/_update/1\n{"doc":{"x":1}}', "partial"],
    ["DELETE /notes/_doc/1", "partial"],
  ] as const)("classifies a later failure after %j as %s: an acknowledgement does not prove a change", async (first, expected) => {
    const { driver, update, createIndex } = createDriver();
    createIndex.mockResolvedValue({ acknowledged: true, index: "fresh" });
    update.mockImplementation(async ({ id }: { id: string }) => {
      if (id === "missing") throw rejectedUpdate();
      return { result: "updated" };
    });
    const script = await driver.query(
      `${first}\nPOST /notes/_update/missing\n{"doc":{"x":1}}`,
    );
    expect(script.writeReport).toMatchObject({
      status: expected,
      statements: [
        expect.objectContaining({ statement: 1, status: "applied" }),
        { statement: 2, status: "failed" },
      ],
    });
  });

  it("leaves a script unknown when a later request fails after alias actions some of which failed", async () => {
    const { driver, update } = createDriver();
    const updateAliases = (
      driver as unknown as {
        client: { indices: { updateAliases: ReturnType<typeof vi.fn> } };
      }
    ).client.indices.updateAliases;
    updateAliases.mockResolvedValueOnce({
      acknowledged: true,
      errors: true,
      action_results: [
        { action: { type: "add" }, status: 200 },
        {
          action: { type: "remove" },
          status: 404,
          error: { type: "aliases_not_found_exception" },
        },
      ],
    });
    update.mockRejectedValue(rejectedUpdate());
    const script = await driver.query(
      'POST /_aliases\n{"actions":[{"add":{"index":"notes","alias":"x"}},{"remove":{"index":"notes","alias":"gone","must_exist":false}}]}\nPOST /notes/_update/missing\n{"doc":{"x":1}}',
    );
    expect(script.writeReport).toMatchObject({
      status: "unknown",
      statements: [
        expect.objectContaining({ statement: 1, status: "unknown" }),
        { statement: 2, status: "failed" },
      ],
    });
  });

  it("counts a noop update or a delete of a missing document before a failure as no work", async () => {
    const { driver, update } = createDriver();
    update.mockImplementation(async ({ id }: { id: string }) => {
      if (id === "missing") throw rejectedUpdate();
      return { result: "noop" };
    });
    const script = await driver.query(
      'POST /notes/_update/1\n{"doc":{"x":1}}\nPOST /notes/_update/missing\n{"doc":{"x":1}}',
    );
    expect(script.writeReport?.status).toBe("failed");
  });

  it.each([
    ['PUT /fresh\n{"settings":{}}', "connection"],
    ['PUT /notes/_doc/1\n{"x":1}', "connection"],
    ['PUT /fresh\n{"settings":{}}', "cancel"],
    ['PUT /notes/_doc/1\n{"x":1}', "cancel"],
  ] as const)("keeps confirmed work after %j as partial when a later request ends by %s", async (first, ending) => {
    const { driver, update, createIndex } = createDriver();
    createIndex.mockResolvedValue({ acknowledged: true, index: "fresh" });
    const controller = new AbortController();
    update.mockImplementation(async () => {
      if (ending === "cancel") {
        controller.abort();
        throw new Error("Request aborted");
      }
      throw new errors.ConnectionError("socket hang up");
    });
    const script = await driver.query(
      `${first}\nPOST /notes/_update/2\n{"doc":{"x":1}}`,
      undefined,
      { signal: controller.signal },
    );
    expect(script.error).toBeDefined();
    expect(script.writeReport).toMatchObject({
      status: "partial",
      statements: [
        expect.objectContaining({ statement: 1, status: "applied" }),
        { statement: 2, status: "unknown" },
      ],
    });
    expect(script.affectedRowsUnknown).toBe(true);
  });

  it("leaves a later transport error unknown when no earlier change is confirmed", async () => {
    const { driver, update } = createDriver();
    update.mockRejectedValue(new errors.ConnectionError("socket hang up"));
    const script = await driver.query(
      'PUT /notes/_settings\n{"index":{"refresh_interval":"1s"}}\nPOST /notes/_update/2\n{"doc":{"x":1}}',
    );
    expect(script.writeReport).toMatchObject({
      status: "unknown",
      statements: [
        { statement: 1, status: "applied" },
        { statement: 2, status: "unknown" },
      ],
    });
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
      'PUT /users/_doc/doc-3?op_type=create\n{\n  "email": "charlie@example.com",\n  "active": true\n}',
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
      'POST /users/_update/doc-3?if_seq_no=3&if_primary_term=1\n{\n  "doc": {\n    "active": false\n  }\n}',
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
    ).toBe("DELETE /users/_doc/doc-3?if_seq_no=3&if_primary_term=1");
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
      'POST /users/_update/doc-3?if_seq_no=3&if_primary_term=1\n{\n  "doc": {\n    "created_at": "2026-04-01T09:00:00.123+00:00"\n  }\n}',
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

  it("leaves the point in time of a live connection open when a connection check of it ends", async () => {
    const fixtureOf = () => {
      const { driver } = createDriver();
      const { client } = driver as unknown as {
        client: Record<"closePointInTime" | "close", ReturnType<typeof vi.fn>>;
      };
      client.close = vi.fn(async () => undefined);
      return { driver, client };
    };
    const live = fixtureOf();
    await live.driver.query("POST /users/_pit?keep_alive=1m", undefined, {
      readOnly: true,
    });
    const check = fixtureOf();
    await check.driver.disconnect();
    expect(check.client.closePointInTime).not.toHaveBeenCalled();
    await live.driver.disconnect();
    expect(live.client.closePointInTime).toHaveBeenCalledOnce();
  });

  // Replies of Elasticsearch 8.13 when an ingest pipeline drops the document.
  const dropped = { _id: "doc-1", _version: -3, result: "noop" };

  it("does not report a table insert or edit as saved when an ingest pipeline dropped it", async () => {
    const { driver, update, index } = createDriver();
    const target = { database: "default", schema: "indices", table: "users" };
    const insert = () =>
      driver.insertRow({ ...target, values: { _source: '{"a":1}' } });
    index.mockResolvedValueOnce({ ...dropped, _version: -4 });
    await expect(insert()).rejects.toMatchObject({
      executionState: "not-executed",
      message: expect.stringMatching(/not saved.*ingest pipeline/),
    });
    // A failure before the request is sent is not an unknown outcome either.
    Object.assign(driver, { connected: false });
    await expect(insert()).rejects.toMatchObject({
      executionState: "not-executed",
    });
    Object.assign(driver, { connected: true });
    index.mockResolvedValueOnce("<html>login</html>");
    const unconfirmed = await insert().catch((error: unknown) => error);
    expect(unconfirmed).toMatchObject({
      message: expect.stringMatching(/did not confirm/),
    });
    expect(isMutationNotExecutedError(unconfirmed)).toBe(false);

    for (const changes of [{ _source: '{"a":2}' }, { a: 2 }]) {
      update
        .mockResolvedValueOnce({ result: "updated" })
        .mockResolvedValueOnce(dropped);
      await expect(
        driver.updateRows({
          ...target,
          updates: ["doc-0", "doc-1", "doc-2"].map((id) => ({
            primaryKeys: elasticsearchKeys(driver, id),
            changes,
            ...("_source" in changes
              ? { originalValues: { _source: '{"a":1}' } }
              : {}),
          })),
        }),
      ).rejects.toMatchObject({
        message: expect.stringMatching(/not saved.*ingest pipeline/),
        result: {
          affectedRows: 1,
          updateRowOutcomes: [
            { rowIndex: 0, status: "applied" },
            { rowIndex: 1, status: "not_applied" },
            { rowIndex: 2, status: "not_applied" },
          ],
        },
      });
    }
  });

  it("says in the query result that an ingest pipeline dropped a document", async () => {
    const { driver, update, index } = createDriver();
    const warning = expect.stringMatching(/not saved.*ingest pipeline/);
    index.mockResolvedValue({ ...dropped, _version: -4 });
    await expect(
      driver.query('PUT /users/_doc/doc-1\n{"a":1}'),
    ).resolves.toMatchObject({
      affectedRows: 0,
      warnings: [warning],
      writeReport: { status: "failed", summary: warning },
    });
    update.mockResolvedValueOnce(dropped);
    await expect(
      driver.query(
        'POST /users/_update/doc-2\n{"doc":{"a":1}}\nPOST /users/_update/doc-1\n{"doc":{"a":1}}',
      ),
    ).resolves.toMatchObject({
      affectedRows: 1,
      warnings: [expect.stringMatching(/^Statement 1: .*ingest pipeline/)],
      writeReport: { status: "partial" },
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
    [rejectedUpdate(), "not_applied"],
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
  ])("classifies only a changed or missing document as a conflict", async (error, status) => {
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
          {
            rowIndex: 1,
            status,
            ...(status === "not_applied" ? { conflict: true } : {}),
          },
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

  const users = { database: "default", schema: "indices", table: "users" };
  const readUsers = (driver: ElasticsearchDriver) =>
    driver.readTablePage({
      ...users,
      page: 1,
      pageSize: 10,
      filters: [],
      sort: null,
      skipCount: true,
    });

  it("refreshes the written index once at the end, also after a failure in the middle", async () => {
    const { driver, remove, refresh } = createDriver();
    const keys = ["doc-1", "doc-2", "doc-3"].map((id) =>
      elasticsearchKeys(driver, id),
    );
    await expect(
      driver.deleteRows({ ...users, primaryKeyValuesList: keys }),
    ).resolves.toMatchObject({ affectedRows: 3 });
    expect(remove.mock.calls.every(([call]) => !("refresh" in call))).toBe(
      true,
    );
    expect(refresh).toHaveBeenCalledTimes(1);

    // The time limit that ended the operation must not stop the refresh.
    const controller = new AbortController();
    remove
      .mockResolvedValueOnce({ result: "deleted" })
      .mockImplementationOnce(async () => {
        controller.abort();
        throw Object.assign(new Error("read ECONNRESET"), {
          code: "ECONNRESET",
        });
      });
    refresh.mockImplementationOnce(async (_request, options) => {
      expect(options).not.toHaveProperty("signal");
      return { _shards: { failed: 0 } };
    });
    await expect(
      driver.deleteRows(
        { ...users, primaryKeyValuesList: keys },
        { signal: controller.signal, deadline: Infinity },
      ),
    ).rejects.toMatchObject({
      message: expect.stringMatching(
        /^The connection to the database server was closed unexpectedly\./,
      ),
      deleteResult: {
        affectedRows: 1,
        rowOutcomes: [
          { status: "deleted" },
          { status: "unknown" },
          { status: "skipped" },
        ],
      },
    });
    expect(refresh).toHaveBeenCalledTimes(2);
  });

  it.each([
    [
      "refused",
      () => Promise.reject(responseError(403, { error: { type: "security" } })),
      /no right to refresh/,
    ],
    ["incomplete", async () => ({ _shards: { failed: 1 } }), /all shards/],
    [
      "silent",
      () => new Promise(() => undefined),
      /has not refreshed.*in time/,
    ],
  ])("keeps a write confirmed when its refresh is %s", async (_kind, answer, reason) => {
    const { driver, refresh, mget } = createDriver();
    refresh.mockImplementation(answer);
    const context = () => ({
      signal: new AbortController().signal,
      deadline: Date.now() + 260,
    });
    const warning = expect.stringMatching(reason);
    await expect(
      driver.insertRow({ ...users, values: { _id: "doc-3", a: 1 } }, context()),
    ).resolves.toEqual({ affectedRows: 1, warning });
    await expect(
      driver.updateRows(
        {
          ...users,
          updates: [
            {
              primaryKeys: elasticsearchKeys(driver, "doc-3"),
              changes: { a: 2 },
            },
          ],
        },
        context(),
      ),
    ).resolves.toMatchObject({ affectedRows: 1, warning });
    // Reading the documents refreshes their shards without that right.
    expect(mget).toHaveBeenCalledTimes(_kind === "refused" ? 2 : 0);
  });

  const missing = responseError(404, {
    error: { type: "index_not_found_exception" },
  });
  it.each([
    ["deleted", async () => Promise.reject(missing), /no index.*any more/],
    [
      "created again",
      async () => ({
        users: { settings: { index: { uuid: "w2MS3cbPTM6-pYMgj5ds-A" } } },
      }),
      /deleted or replaced after this table was loaded.*reconnect.*new row is kept/,
    ],
    [
      "behind a failing proxy",
      async () => Promise.reject(responseError(502, "<html>Bad</html>")),
      /HTTP 502/,
    ],
  ])("does not add a row to an index that is %s", async (_kind, answer, message) => {
    const { driver, search, index, getIndex } = createDriver();
    search.mockResolvedValue({ hits: { total: 0, hits: [] } });
    await readUsers(driver);
    getIndex.mockImplementation(answer);
    await expect(
      driver.insertRow({ ...users, values: { a: 1 } }),
    ).rejects.toMatchObject({
      executionState: "not-executed",
      message: expect.stringMatching(message),
    });
    expect(index).not.toHaveBeenCalled();
  });

  it("adds a row to an alias or data stream that rolled over, and without the right to read metadata", async () => {
    const { driver, search, index, getIndex, getSettings } = createDriver();
    search.mockResolvedValue({ hits: { total: 0, hits: [] } });
    getSettings.mockResolvedValue(elasticsearchIndexSettings("users-1"));
    await readUsers(driver);
    const insert = () => driver.insertRow({ ...users, values: { a: 1 } });
    getIndex.mockResolvedValueOnce({
      "users-2": { aliases: { users: {} } },
    });
    await insert();
    expect(index.mock.lastCall?.[0]).toMatchObject({ require_alias: true });
    getIndex.mockResolvedValueOnce({ ".ds-users-2": { aliases: {} } });
    await insert();
    expect(index.mock.lastCall?.[0]).not.toHaveProperty("require_alias");

    const denied = responseError(403, { error: { type: "security" } });
    getIndex.mockRejectedValue(denied);
    await insert();
    expect(index).toHaveBeenCalledTimes(3);
    search.mockRejectedValueOnce(missing);
    await expect(insert()).rejects.toThrow(/no index.*any more/);
    expect(index).toHaveBeenCalledTimes(3);
  });

  it.each([
    [
      responseError(503, { error: { type: "unavailable_shards_exception" } }),
      /HTTP 503: unavailable_shards_exception/,
    ],
    [responseError(502, "<html>Bad Gateway</html>"), /HTTP 502, not with/],
    [
      Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" }),
      /not sent\. The connection to the database server was closed/,
    ],
    [
      responseError(403, { error: { type: "security_exception" } }),
      /complete stored _source/,
    ],
  ])("gives the real reason when the check before an update fails: %s", async (error, message) => {
    const { driver, getIndex, update } = createDriver();
    getIndex.mockRejectedValue(error);
    await expect(
      driver.updateRows({
        ...users,
        updates: [
          {
            primaryKeys: elasticsearchKeys(driver, "doc-3"),
            changes: { a: 2 },
          },
        ],
      }),
    ).rejects.toMatchObject({
      message: expect.stringMatching(message),
      result: { updateRowOutcomes: [{ status: "not_applied" }] },
    });
    expect(update).not.toHaveBeenCalled();
  });
});
