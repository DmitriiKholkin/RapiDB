import { createServer } from "node:http";
import { describe, expect, it, vi } from "vitest";
import {
  ElasticsearchDriver,
  readOnlyPitRegistryStateForTests,
} from "../../src/extension/dbDrivers/elasticsearch";
import {
  ElasticsearchSerializer,
  stringifyElasticsearchJson,
} from "../../src/extension/dbDrivers/elasticsearchSerializer";
import { statementResultSetsOf } from "../../src/extension/dbDrivers/types";

type Reply = {
  status?: number;
  body: string;
  hang?: boolean;
  // Answers once this settles.
  after?: Promise<unknown>;
};
type Request = { method: string; path: string; body: string };

async function fixture(
  reply: (request: Request) => Reply,
  connectionId = "es-read-fidelity",
) {
  const requests: Request[] = [];
  const server = createServer(async (incoming, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
    const request = {
      method: incoming.method ?? "",
      path: incoming.url ?? "",
      body: Buffer.concat(chunks).toString(),
    };
    response.setHeader("x-elastic-product", "Elasticsearch");
    response.setHeader("content-type", "application/json");
    if (request.method === "HEAD") {
      response.end();
      return;
    }
    requests.push(request);
    const { status, body, hang, after } = reply(request);
    if (hang) return;
    if (after) await after;
    response.statusCode = status ?? 200;
    response.end(body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing port");
  const newDriver = () =>
    new ElasticsearchDriver({
      id: connectionId,
      name: "ES read fidelity",
      type: "elasticsearch",
      endpoint: `http://127.0.0.1:${address.port}`,
    });
  const driver = newDriver();
  await driver.connect();
  return {
    driver,
    newDriver,
    requests,
    async close() {
      await driver.disconnect();
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
    },
  };
}

function plainRows(result: { columns: string[]; rows: unknown[] }) {
  return (result.rows as Record<string, unknown>[]).map((row) =>
    Object.fromEntries(
      result.columns.map((column, index) => [column, row[`__col_${index}`]]),
    ),
  );
}

function readOnlyGuard(driver: ElasticsearchDriver) {
  const guard = driver.getCapabilities().readOnlyQueryGuard;
  if (!guard) throw new Error("Missing read-only guard");
  return guard;
}

const searchReply = (hit: string) =>
  `{"timed_out":false,"_shards":{"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[${hit}]}}`;

describe("Elasticsearch document numbers beyond 2^53", () => {
  const serializer = new ElasticsearchSerializer();

  it.each([
    '{"hits":{"hits":[{"_id":"a","_source":{"serial":9007199254740993}}]}}',
    '{"hits":{"hits":[{"_id":"a","fields":{"serial":[9007199254740993]}}]}}',
    '{"_id":"a","found":true,"_source":{"nested":[{"serial":-9223372036854775808,"f":0.123456789012345678901}]}}',
    '{"aggregations":{"top":{"hits":{"hits":[{"_source":{"sort":[1e400]}}]}}}}',
  ])("keeps their exact text in document data: %s", (json) => {
    expect(stringifyElasticsearchJson(serializer.deserialize(json))).toBe(json);
  });

  it("keeps a document's safe numbers as numbers", () => {
    const parsed = serializer.deserialize<{ _source: Record<string, unknown> }>(
      '{"_source":{"a":9007199254740994,"b":0.1,"c":9007199254740993}}',
    );
    expect(parsed._source.a).toBe(9007199254740994);
    expect(parsed._source.b).toBe(0.1);
  });

  it.each([
    "POST /records/_search\n" +
      '{"size":1,"_source":["serial"],"query":{"ids":{"values":["e00000"]}}}',
    "GET /records/_search",
  ])("returns a search over such a document: %s", async (command) => {
    const f = await fixture(() => ({
      body: searchReply(
        '{"_index":"records","_id":"e00000","_source":{"serial":9007199254740993},"fields":{"serial":[9007199254740993]}}',
      ),
    }));
    try {
      const result = await f.driver.query(command);
      expect(plainRows(result)).toEqual([
        {
          _id: "e00000",
          _source: '{"serial":9007199254740993}',
          fields: '{"serial":[9007199254740993]}',
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it("returns a GET of such a document", async () => {
    const f = await fixture(() => ({
      body: '{"_index":"records","_id":"e00000","_version":1,"_seq_no":0,"_primary_term":1,"found":true,"_source":{"serial":9007199254740993,"nested":{"v":9007199254740993}}}',
    }));
    try {
      const result = await f.driver.query("GET /records/_doc/e00000");
      // A field cannot be a number cell: its source stays exact JSON, as
      // in a search hit.
      expect(plainRows(result)).toEqual([
        expect.objectContaining({
          _id: "e00000",
          _source:
            '{"serial":9007199254740993,"nested":{"v":9007199254740993}}',
        }),
      ]);
      expect(result.columns).not.toContain("serial");
    } finally {
      await f.close();
    }
  });

  it("tells such a number from a string of its digits in a GET", async () => {
    const get = async (source: string) => {
      const f = await fixture(() => ({
        body: `{"_index":"records","_id":"a","_version":1,"_seq_no":0,"_primary_term":1,"found":true,"_source":${source}}`,
      }));
      try {
        return plainRows(await f.driver.query("GET /records/_doc/a"))[0];
      } finally {
        await f.close();
      }
    };
    const number = await get('{"serial":9007199254740993}');
    const text = await get('{"serial":"9007199254740993"}');
    expect(number).not.toEqual(text);
    expect(number._source).toBe('{"serial":9007199254740993}');
    expect(text.serial).toBe("9007199254740993");
    expect(text._source).toBeUndefined();
    // Safe numbers stay columns of their own.
    expect(await get('{"serial":42,"f":0.5}')).toEqual(
      expect.objectContaining({ serial: 42, f: 0.5 }),
    );
  });
});

describe("Elasticsearch optimistic concurrency tokens", () => {
  it("adds _version, _seq_no and _primary_term of search hits as columns", async () => {
    const f = await fixture(() => ({
      body: searchReply(
        '{"_index":"records","_id":"a","_version":3,"_seq_no":7,"_primary_term":2,"_source":{"v":1},"sort":[1]}',
      ),
    }));
    try {
      const result = await f.driver.query(
        'POST /records/_search\n{"version":true,"seq_no_primary_term":true,"sort":["v"]}',
      );
      expect(result.columns).toEqual([
        "_id",
        "_version",
        "_seq_no",
        "_primary_term",
        "_source",
        "sort",
      ]);
      expect(plainRows(result)).toEqual([
        {
          _id: "a",
          _version: 3,
          _seq_no: 7,
          _primary_term: 2,
          _source: '{"v":1}',
          sort: "[1]",
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it("keeps hit tokens beyond 2^53 as exact text", async () => {
    const f = await fixture(() => ({
      body: searchReply(
        '{"_index":"records","_id":"a","_seq_no":9007199254740993,"_primary_term":1,"_source":{}}',
      ),
    }));
    try {
      const result = await f.driver.query(
        'POST /records/_search\n{"seq_no_primary_term":true}',
      );
      expect(plainRows(result)).toEqual([
        {
          _id: "a",
          _seq_no: "9007199254740993",
          _primary_term: 1,
          _source: "{}",
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it("keeps the plain hit shape when hits carry no tokens", async () => {
    const f = await fixture(() => ({
      body: searchReply('{"_index":"records","_id":"a","_source":{}}'),
    }));
    try {
      const result = await f.driver.query("POST /records/_search\n{}");
      expect(result.columns).toEqual(["_id", "_source"]);
    } finally {
      await f.close();
    }
  });

  it("adds the tokens of a document GET as columns", async () => {
    const f = await fixture(() => ({
      body: '{"_index":"records","_id":"a","_version":4,"_seq_no":12,"_primary_term":3,"found":true,"_source":{"v":1}}',
    }));
    try {
      const result = await f.driver.query("GET /records/_doc/a");
      expect(result.columns).toEqual([
        "_id",
        "_index",
        "_version",
        "_seq_no",
        "_primary_term",
        "found",
        "v",
      ]);
      expect(plainRows(result)).toEqual([
        {
          _id: "a",
          _index: "records",
          _version: 4,
          _seq_no: 12,
          _primary_term: 3,
          found: true,
          v: 1,
        },
      ]);
    } finally {
      await f.close();
    }
  });
});

describe("Elasticsearch sort values column", () => {
  const sortMeta = { category: null, nativeType: "search_after" };

  it("marks the sort column of hits, with or without a summary set", async () => {
    const hit = '{"_index":"records","_id":"a","_source":{},"sort":[1]}';
    const f = await fixture(({ body }) => ({
      body: body.includes("aggs")
        ? `{"timed_out":false,"_shards":{"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[${hit}]},"aggregations":{"m":{"value":1}}}`
        : searchReply(hit),
    }));
    const meta = [{ category: null }, { category: null }, sortMeta];
    const search = 'POST /records/_search\n{"sort":["v"]}';
    const summarized =
      'POST /records/_search\n{"sort":["v"],"aggs":{"m":{"max":{"field":"v"}}}}';
    try {
      expect((await f.driver.query(search)).columnMeta).toEqual(meta);
      const withSummary = await f.driver.query(summarized);
      expect(withSummary.columnMeta).toBeUndefined();
      expect(withSummary.resultSets?.map((set) => set.columnMeta)).toEqual([
        undefined,
        meta,
      ]);
      const script = await f.driver.query(`${search}\n${summarized}`);
      expect(
        statementResultSetsOf(script)?.map((set) => [set.id, set.columnMeta]),
      ).toEqual([
        ["statement-1", meta],
        ["statement-2-summary", undefined],
        ["statement-2-hits", meta],
      ]);
    } finally {
      await f.close();
    }
  });

  it("adds no column types to hits without sort values", async () => {
    const f = await fixture(() => ({
      body: searchReply('{"_index":"records","_id":"a","_source":{}}'),
    }));
    try {
      const result = await f.driver.query("POST /records/_search\n{}");
      expect(result.columnMeta).toBeUndefined();
    } finally {
      await f.close();
    }
  });
});

describe("Elasticsearch point in time lifecycle", () => {
  const pitId = "cGl0LWlkLTE=";

  it("classifies opening and closing a point in time as reads", async () => {
    const f = await fixture(() => ({ body: "{}" }));
    try {
      const guard = readOnlyGuard(f.driver);
      for (const query of [
        "POST /records/_pit?keep_alive=1m",
        "POST /records,logs-*/_pit?keep_alive=30s",
        `DELETE /_pit\n{"id":"${pitId}"}`,
        `POST /records/_pit?keep_alive=1m\nPOST /_search\n{"pit":{"id":"${pitId}"}}\nDELETE /_pit\n{"id":"${pitId}"}`,
      ])
        expect(guard(query)).toEqual({ allowed: true });
      expect(f.requests).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it.each([
    "DELETE /_pit",
    'DELETE /_pit\n{"id":""}',
    'DELETE /_pit\n{"id":["a"]}',
    'DELETE /_pit\n{"id":"a","extra":1}',
    'DELETE /_pit\n{"query":{"match_all":{}}}',
    'DELETE /_pit/x\n{"id":"a"}',
    'DELETE /records/_pit\n{"id":"a"}',
    'DELETE /records\n{"id":"a"}',
    'DELETE /records/_doc/_pit\n{"id":"a"}',
    'DELETE /_pit,records\n{"id":"a"}',
    'POST /_pit\n{"id":"a"}',
    'PUT /records/_pit\n{"id":"a"}',
    'POST /records/_pit?keep_alive=1m\n{"index_filter":{"match_all":{}}}',
    "POST /records/_pit/x?keep_alive=1m",
  ])("does not treat %j as a point in time request that only reads", async (query) => {
    const f = await fixture(() => ({ body: "{}" }));
    try {
      expect(readOnlyGuard(f.driver)(query)).toMatchObject({ allowed: false });
      expect(f.requests).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("opens a point in time and returns its id", async () => {
    const f = await fixture(() => ({ body: `{"id":"${pitId}"}` }));
    try {
      const result = await f.driver.query("POST /records/_pit?keep_alive=1m");
      expect(f.requests).toEqual([
        { method: "POST", path: "/records/_pit?keep_alive=1m", body: "" },
      ]);
      expect(plainRows(result)).toEqual([{ pit_id: pitId }]);
      expect(result.responseMetadata).toEqual([{ pit_id: pitId }]);
      expect(result.affectedRows).toBeUndefined();
    } finally {
      await f.close();
    }
  });

  it("closes a point in time by its id", async () => {
    const f = await fixture(() => ({
      body: '{"succeeded":true,"num_freed":1}',
    }));
    try {
      const result = await f.driver.query(`DELETE /_pit\n{"id":"${pitId}"}`);
      expect(f.requests).toEqual([
        { method: "DELETE", path: "/_pit", body: `{"id":"${pitId}"}` },
      ]);
      expect(plainRows(result)).toEqual([{ succeeded: true, num_freed: 1 }]);
      expect(result.affectedRows).toBeUndefined();
    } finally {
      await f.close();
    }
  });

  it("answers the close of a point in time that is gone, as Elasticsearch does", async () => {
    const f = await fixture(() => ({
      status: 404,
      body: '{"succeeded":false,"num_freed":0}',
    }));
    try {
      const result = await f.driver.query(`DELETE /_pit\n{"id":"${pitId}"}`);
      expect(plainRows(result)).toEqual([{ succeeded: false, num_freed: 0 }]);
    } finally {
      await f.close();
    }
  });

  it("refuses a malformed close before sending anything", async () => {
    const f = await fixture(() => ({ body: "{}" }));
    try {
      await expect(f.driver.query("DELETE /_pit")).rejects.toThrow(
        /DELETE \/_pit takes a JSON body with only the "id" of the point in time/,
      );
      await expect(
        f.driver.query('DELETE /_pit\n{"id":"a","extra":1}'),
      ).rejects.toThrow(/only the "id"/);
      expect(f.requests).toEqual([]);
    } finally {
      await f.close();
    }
  });
});

describe("Elasticsearch points in time on a read-only query", () => {
  const readOnly = { readOnly: true } as const;
  // Each open answers a new id; a close answers success.
  async function pitFixture() {
    let opened = 0;
    return fixture((request) =>
      request.method === "POST" && request.path.includes("/_pit")
        ? { body: `{"id":"pit-${++opened}"}` }
        : request.method === "DELETE"
          ? { body: '{"succeeded":true,"num_freed":1}' }
          : {
              body: `{"timed_out":false,"_shards":{"failed":0},"pit_id":"pit-1-next","hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`,
            },
    );
  }
  const close = (id: string) => `DELETE /_pit\n{"id":"${id}"}`;

  it("refuses to close a point in time it did not open, before sending anything", async () => {
    const f = await pitFixture();
    try {
      await expect(
        f.driver.query(close("someone-elses"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
      expect(f.requests).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("closes a point in time it opened, once", async () => {
    const f = await pitFixture();
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      const closed = await f.driver.query(close("pit-1"), undefined, readOnly);
      expect(plainRows(closed)).toEqual([{ succeeded: true, num_freed: 1 }]);
      await expect(
        f.driver.query(close("pit-1"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
      expect(f.requests.map(({ method }) => method)).toEqual([
        "POST",
        "DELETE",
      ]);
    } finally {
      await f.close();
    }
  });

  it("opens and closes in one script", async () => {
    const f = await pitFixture();
    try {
      const result = await f.driver.query(
        `POST /records/_pit?keep_alive=1m\n${close("pit-1")}`,
        undefined,
        readOnly,
      );
      expect(result.error).toBeUndefined();
      expect(f.requests.map(({ method }) => method)).toEqual([
        "POST",
        "DELETE",
      ]);
    } finally {
      await f.close();
    }
  });

  it("closes the id a search answered for a point in time it opened", async () => {
    const f = await pitFixture();
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      await f.driver.query(
        'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"1m"}}',
        undefined,
        readOnly,
      );
      await f.driver.query(close("pit-1-next"), undefined, readOnly);
      // Closed: neither id is RapiDB's any more.
      await expect(
        f.driver.query(close("pit-1"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
    } finally {
      await f.close();
    }
  });

  it("closes the id it opened after a search answered another, and then neither", async () => {
    const f = await pitFixture();
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      await f.driver.query(
        'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"1m"}}',
        undefined,
        readOnly,
      );
      await f.driver.query(close("pit-1"), undefined, readOnly);
      await expect(
        f.driver.query(close("pit-1-next"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
      expect(
        f.requests.filter(({ method }) => method === "DELETE"),
      ).toHaveLength(1);
    } finally {
      await f.close();
    }
  });

  describe("across a disconnect", () => {
    async function leaseFixture(connectionId: string) {
      let opened = 0;
      const state = { closeFails: false, closeHangs: false };
      const f = await fixture(
        (request) =>
          request.method === "POST" && request.path.includes("/_pit")
            ? { body: `{"id":"pit-${++opened}"}` }
            : request.method === "DELETE"
              ? state.closeHangs
                ? { body: "", hang: true }
                : state.closeFails
                  ? {
                      status: 500,
                      body: '{"error":{"type":"node_closed_exception","reason":"down"},"status":500}',
                    }
                  : { body: '{"succeeded":true,"num_freed":1}' }
              : {
                  body: `{"timed_out":false,"_shards":{"failed":0},"pit_id":"pit-1-next","hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`,
                },
        connectionId,
      );
      return { ...f, state };
    }
    const open = "POST /records/_pit?keep_alive=1m";
    const deletedIds = (requests: Request[]) =>
      requests
        .filter(({ method }) => method === "DELETE")
        .map(({ body }) => (JSON.parse(body) as { id: string }).id);

    it("closes the points in time it opened, under their latest id", async () => {
      const f = await leaseFixture("es-pit-disconnect-closes");
      let next: ElasticsearchDriver | undefined;
      try {
        await f.driver.query(open, undefined, readOnly);
        await f.driver.query(open, undefined, readOnly);
        await f.driver.query(
          'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"1m"}}',
          undefined,
          readOnly,
        );
        await f.driver.disconnect();
        expect(deletedIds(f.requests).sort()).toEqual(["pit-1-next", "pit-2"]);

        next = f.newDriver();
        await next.connect();
        await expect(
          next.query(close("pit-2"), undefined, readOnly),
        ).rejects.toThrow(/opened on this connection/);
        for (let n = 0; n < 20; n++)
          await next.query(open, undefined, readOnly);
      } finally {
        await next?.disconnect();
        await f.close();
      }
    });

    it("keeps counting those it could not close, and lets the reconnected connection close them", async () => {
      const f = await leaseFixture("es-pit-disconnect-kept");
      let next: ElasticsearchDriver | undefined;
      try {
        for (let n = 0; n < 20; n++)
          await f.driver.query(open, undefined, readOnly);
        f.state.closeFails = true;
        await f.driver.disconnect();
        expect(deletedIds(f.requests)).toHaveLength(20);

        next = f.newDriver();
        await next.connect();
        await expect(next.query(open, undefined, readOnly)).rejects.toThrow(
          /20 points in time/,
        );
        f.state.closeFails = false;
        const closed = await next.query(close("pit-3"), undefined, readOnly);
        expect(plainRows(closed)).toEqual([{ succeeded: true, num_freed: 1 }]);
        await next.query(open, undefined, readOnly);
      } finally {
        f.state.closeFails = false;
        await next?.disconnect();
        await f.close();
      }
    });

    it("waits a bounded time for the closes, and keeps those unanswered", async () => {
      const f = await leaseFixture("es-pit-disconnect-unanswered");
      let next: ElasticsearchDriver | undefined;
      try {
        await f.driver.query(open, undefined, readOnly);
        f.state.closeHangs = true;
        const started = Date.now();
        await f.driver.disconnect();
        expect(Date.now() - started).toBeLessThan(3000);
        expect(deletedIds(f.requests)).toEqual(["pit-1"]);

        f.state.closeHangs = false;
        next = f.newDriver();
        await next.connect();
        await next.query(close("pit-1"), undefined, readOnly);
      } finally {
        f.state.closeHangs = false;
        await next?.disconnect();
        await f.close();
      }
    });
  });

  it("keeps closing any id on a query that is not read-only", async () => {
    const f = await pitFixture();
    try {
      await f.driver.query(close("someone-elses"));
      expect(f.requests).toHaveLength(1);
    } finally {
      await f.close();
    }
  });

  it.each([
    "POST /records/_pit?keep_alive=11m",
    "POST /records/_pit?keep_alive=1h",
    "POST /records/_pit?keep_alive=1d",
    "POST /records/_pit?keep_alive=-1",
    "POST /records/_pit?keep_alive=soon",
    "POST /records/_pit?keep_alive=1m&keep_alive=2m",
    'POST /_search\n{"pit":{"id":"x","keep_alive":"1h"}}',
    `POST /records/_pit?keep_alive=1m\nPOST /records/_pit?keep_alive=2h`,
  ])("refuses a keep_alive over 10 minutes before sending anything: %j", async (query) => {
    const f = await pitFixture();
    try {
      await expect(f.driver.query(query, undefined, readOnly)).rejects.toThrow(
        /keep_alive/,
      );
      expect(f.requests).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("accepts a keep_alive of up to 10 minutes and gives a missing one 1m", async () => {
    const f = await pitFixture();
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=10m",
        undefined,
        readOnly,
      );
      await f.driver.query(
        "POST /records/_pit?keep_alive=600000ms",
        undefined,
        readOnly,
      );
      await f.driver.query("POST /records/_pit", undefined, readOnly);
      expect(f.requests.map(({ path }) => path)).toEqual([
        "/records/_pit?keep_alive=10m",
        "/records/_pit?keep_alive=600000ms",
        "/records/_pit?keep_alive=1m",
      ]);
    } finally {
      await f.close();
    }
  });

  it("keeps at most 20 open, until one is closed", async () => {
    const f = await pitFixture();
    try {
      for (let n = 0; n < 20; n++)
        await f.driver.query(
          "POST /records/_pit?keep_alive=1m",
          undefined,
          readOnly,
        );
      await expect(
        f.driver.query("POST /records/_pit?keep_alive=1m", undefined, readOnly),
      ).rejects.toThrow(/20 points in time/);
      expect(f.requests).toHaveLength(20);
      await f.driver.query(close("pit-7"), undefined, readOnly);
      await f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      expect(f.requests).toHaveLength(22);
    } finally {
      await f.close();
    }
  });

  it("forgets a point in time once its keep_alive has passed", async () => {
    const f = await pitFixture();
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=30s",
        undefined,
        readOnly,
      );
      clock.mockReturnValue(now + 31_000);
      await expect(
        f.driver.query(close("pit-1"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
    } finally {
      clock.mockRestore();
      await f.close();
    }
  });

  it("extends a point in time a search keeps alive", async () => {
    const f = await pitFixture();
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=30s",
        undefined,
        readOnly,
      );
      clock.mockReturnValue(now + 20_000);
      await f.driver.query(
        'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"5m"}}',
        undefined,
        readOnly,
      );
      clock.mockReturnValue(now + 60_000);
      await f.driver.query(close("pit-1-next"), undefined, readOnly);
    } finally {
      clock.mockRestore();
      await f.close();
    }
  });

  it("closes a point in time whose open answers while it disconnects", async () => {
    let answerOpen = () => {};
    const openAnswered = new Promise<void>((resolve) => {
      answerOpen = resolve;
    });
    const f = await fixture(
      (request) =>
        request.method === "POST" && request.path.includes("/_pit")
          ? { body: '{"id":"late-pit"}', after: openAnswered }
          : { body: '{"succeeded":true,"num_freed":1}' },
      "es-pit-late-open",
    );
    try {
      const opening = f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      while (f.requests.length === 0)
        await new Promise((resolve) => setTimeout(resolve, 5));
      const disconnecting = f.driver.disconnect();
      setTimeout(answerOpen, 50);
      await disconnecting;
      await opening.catch(() => undefined);
      expect(
        f.requests
          .filter(({ method }) => method === "DELETE")
          .map(({ body }) => JSON.parse(body).id),
      ).toEqual(["late-pit"]);
      expect(readOnlyPitRegistryStateForTests("es-pit-late-open")).toBe(
        undefined,
      );
    } finally {
      answerOpen();
      await f.close();
    }
  });

  it.each([
    ['"timed_out":true,"_shards":{"failed":0}'],
    ['"timed_out":false,"_shards":{"failed":1}'],
  ])("records the id and renewal an incomplete search answered (%s)", async (state) => {
    let opened = 0;
    const f = await fixture((request) =>
      request.method === "POST" && request.path.includes("/_pit")
        ? { body: `{"id":"pit-${++opened}"}` }
        : request.method === "DELETE"
          ? { body: '{"succeeded":true,"num_freed":1}' }
          : {
              body: `{${state},"pit_id":"pit-1-next","hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`,
            },
    );
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=30s",
        undefined,
        readOnly,
      );
      clock.mockReturnValue(now + 20_000);
      await expect(
        f.driver.query(
          'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"5m"}}',
          undefined,
          readOnly,
        ),
      ).rejects.toThrow(/incomplete results/);
      clock.mockReturnValue(now + 60_000);
      await f.driver.query(close("pit-1-next"), undefined, readOnly);
    } finally {
      clock.mockRestore();
      await f.close();
    }
  });

  it("keeps the opened id and the latest few a search answered, and drops an empty registry", async () => {
    const connectionId = "es-pit-alias-bound";
    let searches = 0;
    const f = await fixture(
      (request) =>
        request.method === "POST" && request.path.includes("/_pit")
          ? { body: '{"id":"pit-1"}' }
          : request.method === "DELETE"
            ? { body: '{"succeeded":true,"num_freed":1}' }
            : {
                body: `{"timed_out":false,"_shards":{"failed":0},"pit_id":"pit-1-r${++searches}","hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`,
              },
      connectionId,
    );
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      for (let n = 0; n < 10; n++)
        await f.driver.query(
          `POST /_search\n{"pit":{"id":"${n === 0 ? "pit-1" : `pit-1-r${n}`}","keep_alive":"1m"}}`,
          undefined,
          readOnly,
        );
      expect(readOnlyPitRegistryStateForTests(connectionId)).toEqual({
        leases: 1,
        ids: 4,
      });
      // An evicted alias is no longer RapiDB's to close.
      await expect(
        f.driver.query(close("pit-1-r2"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
      await f.driver.query(close("pit-1"), undefined, readOnly);
      expect(readOnlyPitRegistryStateForTests(connectionId)).toBe(undefined);
    } finally {
      await f.close();
    }
  });

  it("closes and forgets its points in time when it disconnects", async () => {
    const f = await pitFixture();
    try {
      await f.driver.query(
        "POST /records/_pit?keep_alive=1m",
        undefined,
        readOnly,
      );
      await f.driver.disconnect();
      expect(f.requests.map(({ method }) => method)).toEqual([
        "POST",
        "DELETE",
      ]);
      await f.driver.connect();
      await expect(
        f.driver.query(close("pit-1"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
    } finally {
      await f.close();
    }
  });

  describe("with a search in flight across the expiry", () => {
    // A search that answers once released: dispatched before the opened
    // keep_alive passes, answering a renewed id after it.
    async function inFlightFixture(connectionId: string) {
      let release = () => {};
      const released = new Promise<void>((resolve) => {
        release = resolve;
      });
      const f = await fixture(
        (request) =>
          request.method === "POST" && request.path.includes("/_pit")
            ? { body: '{"id":"pit-1"}' }
            : request.method === "DELETE"
              ? { body: '{"succeeded":true,"num_freed":1}' }
              : {
                  body: `{"timed_out":false,"_shards":{"failed":0},"pit_id":"pit-1-renewed","hits":{"total":{"value":0,"relation":"eq"},"hits":[]}}`,
                  after: released,
                },
        connectionId,
      );
      return { ...f, release };
    }
    const waitForRequests = async (requests: Request[], count: number) => {
      while (requests.length < count)
        await new Promise((resolve) => setTimeout(resolve, 5));
    };

    it("keeps the point in time and records the renewed id it answers", async () => {
      const connectionId = "es-pit-inflight-renewal";
      const f = await inFlightFixture(connectionId);
      const now = Date.now();
      const clock = vi.spyOn(Date, "now").mockReturnValue(now);
      try {
        await f.driver.query(
          "POST /records/_pit?keep_alive=1s",
          undefined,
          readOnly,
        );
        clock.mockReturnValue(now + 500);
        const searching = f.driver.query(
          'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"1m"}}',
          undefined,
          readOnly,
        );
        await waitForRequests(f.requests, 2);
        clock.mockReturnValue(now + 2000);
        // Still counted while the search is in flight.
        await expect(
          f.driver.query(close("someone-elses"), undefined, readOnly),
        ).rejects.toThrow(/opened on this connection/);
        expect(readOnlyPitRegistryStateForTests(connectionId)).toEqual({
          leases: 1,
          ids: 1,
        });
        f.release();
        await searching;
        expect(readOnlyPitRegistryStateForTests(connectionId)).toEqual({
          leases: 1,
          ids: 2,
        });
        clock.mockReturnValue(now + 30_000);
        await f.driver.query(close("pit-1-renewed"), undefined, readOnly);
        expect(readOnlyPitRegistryStateForTests(connectionId)).toBe(undefined);
      } finally {
        f.release();
        clock.mockRestore();
        await f.close();
      }
    });

    it("forgets it once the search answers if it was not renewed", async () => {
      const connectionId = "es-pit-inflight-no-renewal";
      const f = await inFlightFixture(connectionId);
      const now = Date.now();
      const clock = vi.spyOn(Date, "now").mockReturnValue(now);
      try {
        await f.driver.query(
          "POST /records/_pit?keep_alive=1s",
          undefined,
          readOnly,
        );
        clock.mockReturnValue(now + 500);
        const searching = f.driver.query(
          'POST /_search\n{"pit":{"id":"pit-1"}}',
          undefined,
          readOnly,
        );
        await waitForRequests(f.requests, 2);
        clock.mockReturnValue(now + 2000);
        f.release();
        await searching;
        expect(readOnlyPitRegistryStateForTests(connectionId)).toBe(undefined);
      } finally {
        f.release();
        clock.mockRestore();
        await f.close();
      }
    });

    it("does not record again a point in time closed while the search was in flight", async () => {
      const connectionId = "es-pit-inflight-closed";
      const f = await inFlightFixture(connectionId);
      try {
        await f.driver.query(
          "POST /records/_pit?keep_alive=1m",
          undefined,
          readOnly,
        );
        const searching = f.driver.query(
          'POST /_search\n{"pit":{"id":"pit-1","keep_alive":"1m"}}',
          undefined,
          readOnly,
        );
        await waitForRequests(f.requests, 2);
        await f.driver.query(close("pit-1"), undefined, readOnly);
        f.release();
        await searching;
        expect(readOnlyPitRegistryStateForTests(connectionId)).toBe(undefined);
        await expect(
          f.driver.query(close("pit-1-renewed"), undefined, readOnly),
        ).rejects.toThrow(/opened on this connection/);
      } finally {
        f.release();
        await f.close();
      }
    });
  });

  it("forgets the expired points in time of a connection never used again", async () => {
    const retiredId = "es-pit-retired-connection";
    let opened = 0;
    const state = { closeFails: false };
    const retired = await fixture(
      (request) =>
        request.method === "POST" && request.path.includes("/_pit")
          ? { body: `{"id":"pit-${++opened}"}` }
          : state.closeFails
            ? {
                status: 500,
                body: '{"error":{"type":"node_closed_exception","reason":"down"},"status":500}',
              }
            : { body: '{"succeeded":true,"num_freed":1}' },
      retiredId,
    );
    const other = await pitFixture();
    const now = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(now);
    try {
      await retired.driver.query(
        "POST /records/_pit?keep_alive=30s",
        undefined,
        readOnly,
      );
      state.closeFails = true;
      await retired.driver.disconnect();
      expect(readOnlyPitRegistryStateForTests(retiredId)).toEqual({
        leases: 1,
        ids: 1,
      });
      clock.mockReturnValue(now + 31_000);
      // Any use of the registries, here by another connection.
      await expect(
        other.driver.query(close("someone-elses"), undefined, readOnly),
      ).rejects.toThrow(/opened on this connection/);
      expect(readOnlyPitRegistryStateForTests(retiredId)).toBe(undefined);
    } finally {
      clock.mockRestore();
      await other.close();
      await retired.close();
    }
  });
});

describe("Elasticsearch document GET with source fields named like metadata", () => {
  const collisions =
    '{"_id":"fake","_index":"fake","_version":999,"_seq_no":999,"_primary_term":999,"found":false,"v":1}';

  it("keeps the real metadata and returns the whole source as a search hit does", async () => {
    const f = await fixture(() => ({
      body: `{"_index":"records","_id":"a","_version":4,"_seq_no":12,"_primary_term":3,"found":true,"_source":${collisions}}`,
    }));
    try {
      const result = await f.driver.query("GET /records/_doc/a");
      expect(result.columns).toEqual([
        "_id",
        "_index",
        "_version",
        "_seq_no",
        "_primary_term",
        "found",
        "_source",
      ]);
      expect(plainRows(result)).toEqual([
        {
          _id: "a",
          _index: "records",
          _version: 4,
          _seq_no: 12,
          _primary_term: 3,
          found: true,
          _source: collisions,
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it.each([
    "_id",
    "_index",
    "_version",
    "_seq_no",
    "_primary_term",
    "found",
    "_source",
    "fields",
  ])("does so for a source field named %s alone", async (name) => {
    const source = `{"${name}":"x","v":1}`;
    const f = await fixture(() => ({
      body: `{"_index":"records","_id":"a","_version":4,"_seq_no":12,"_primary_term":3,"found":true,"_source":${source}}`,
    }));
    try {
      expect(plainRows(await f.driver.query("GET /records/_doc/a"))).toEqual([
        {
          _id: "a",
          _index: "records",
          _version: 4,
          _seq_no: 12,
          _primary_term: 3,
          found: true,
          _source: source,
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it("returns a source with a top-level -0.0 as exact JSON, keeping its sign", async () => {
    const source = '{"reading":-0.0,"v":1}';
    const f = await fixture(() => ({
      body: `{"_index":"records","_id":"a","_version":4,"_seq_no":12,"_primary_term":3,"found":true,"_source":${source}}`,
    }));
    try {
      expect(plainRows(await f.driver.query("GET /records/_doc/a"))).toEqual([
        {
          _id: "a",
          _index: "records",
          _version: 4,
          _seq_no: 12,
          _primary_term: 3,
          found: true,
          _source: source,
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it("returns the stored fields a GET asked for, with its own metadata", async () => {
    const f = await fixture(() => ({
      body: '{"_index":"records","_id":"a","_version":4,"_seq_no":12,"_primary_term":3,"found":true,"fields":{"title":["x"],"serial":[9007199254740993]}}',
    }));
    try {
      const result = await f.driver.query(
        "GET /records/_doc/a?stored_fields=title,serial",
      );
      expect(plainRows(result)).toEqual([
        {
          _id: "a",
          _index: "records",
          _version: 4,
          _seq_no: 12,
          _primary_term: 3,
          found: true,
          fields: '{"title":["x"],"serial":[9007199254740993]}',
        },
      ]);
    } finally {
      await f.close();
    }
  });

  it("returns the same document's hit with the real metadata too", async () => {
    const f = await fixture(() => ({
      body: searchReply(
        `{"_index":"records","_id":"a","_version":4,"_seq_no":12,"_primary_term":3,"_source":${collisions}}`,
      ),
    }));
    try {
      const result = await f.driver.query(
        'POST /records/_search\n{"version":true,"seq_no_primary_term":true}',
      );
      expect(plainRows(result)).toEqual([
        {
          _id: "a",
          _version: 4,
          _seq_no: 12,
          _primary_term: 3,
          _source: collisions,
        },
      ]);
    } finally {
      await f.close();
    }
  });
});

describe("Elasticsearch concurrency tokens beyond 2^53 in a document GET", () => {
  const serializer = new ElasticsearchSerializer();
  const document =
    '{"_index":"records","_id":"a","_version":9007199254740993,"_seq_no":9007199254740995,"_primary_term":9007199254740997,"found":true,"_source":{"v":1}}';

  it("decodes them as exact strings", () => {
    expect(serializer.deserialize(document)).toEqual({
      _index: "records",
      _id: "a",
      _version: "9007199254740993",
      _seq_no: "9007199254740995",
      _primary_term: "9007199254740997",
      found: true,
      _source: { v: 1 },
    });
  });

  it.each([
    '{"_seq_no":9007199254740993,"found":true,"_shards":{"total":9007199254740993}}',
    '{"_index":"r","found":true,"_routing_number":9007199254740993}',
    '{"_version":9007199254740993,"found":"yes"}',
    '{"_version":9007199254740993,"result":"updated"}',
  ])("stays strict for other metadata and other replies: %s", (json) => {
    expect(() => serializer.deserialize(json)).toThrow(/numeric precision/i);
  });

  it("returns the same token through GET and search", async () => {
    const f = await fixture(({ path }) => ({
      body: path.includes("_search")
        ? searchReply(
            '{"_index":"records","_id":"a","_version":9007199254740993,"_source":{"v":1}}',
          )
        : document,
    }));
    try {
      const got = plainRows(await f.driver.query("GET /records/_doc/a"));
      const searched = plainRows(
        await f.driver.query('POST /records/_search\n{"version":true}'),
      );
      expect(got[0]._version).toBe("9007199254740993");
      expect(searched[0]._version).toBe(got[0]._version);
    } finally {
      await f.close();
    }
  });
});

describe("Elasticsearch sort values beyond 2^53 sent back as search_after", () => {
  it("keeps a hit's sort values as exact JSON numbers", () => {
    const json =
      '{"hits":{"hits":[{"_id":"a","sort":[1704067200000000001,9223372036854775807,-0.0,"k",null]}]}}';
    expect(
      stringifyElasticsearchJson(
        new ElasticsearchSerializer().deserialize(json),
      ),
    ).toBe(json);
  });

  it("returns them in the sort column and sends them back as the same numbers", async () => {
    const f = await fixture(() => ({
      body: searchReply(
        '{"_index":"records","_id":"a","_source":{},"sort":[1704067200000000001,-0.0,"k"]}',
      ),
    }));
    try {
      const first = plainRows(
        await f.driver.query('POST /records/_search\n{"sort":["t","d","k"]}'),
      );
      expect(first[0].sort).toBe('[1704067200000000001,-0.0,"k"]');
      await f.driver.query(
        `POST /records/_search\n{"sort":["t","d","k"],"search_after":${first[0].sort}}`,
        undefined,
        { readOnly: true },
      );
      expect(JSON.parse(f.requests[1].body).search_after).toHaveLength(3);
      expect(f.requests[1].body).toContain(
        '"search_after":[1704067200000000001,-0.0,"k"]',
      );
    } finally {
      await f.close();
    }
  });

  it.each([
    'POST /records/_search\n{"query":{"term":{"l":9007199254740993}}}',
    'POST /records/_search\n{"search_after":[1.00000000000000001]}',
    'POST /records/_search\n{"search_after":[[9007199254740993]]}',
    'POST /records/_search\n{"query":{"search_after":[9007199254740993]}}',
    'PUT /records/_doc/a\n{"search_after":[9007199254740993]}',
    'POST /records/_update/a\n{"doc":{"search_after":[9007199254740993]}}',
  ])("refuses other numbers that would not round-trip: %s", async (query) => {
    const f = await fixture(() => ({ body: "{}" }));
    try {
      await expect(f.driver.query(query)).rejects.toThrow(/numeric precision/);
      expect(f.requests).toEqual([]);
    } finally {
      await f.close();
    }
  });
});
