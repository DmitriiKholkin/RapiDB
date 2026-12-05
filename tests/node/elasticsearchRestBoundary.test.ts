import { createServer, type ServerResponse } from "node:http";
import { Client } from "@elastic/elasticsearch";
import { describe, expect, it, vi } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { ELASTICSEARCH_READ_BUDGET } from "../../src/shared/safetyContracts";

async function fixture() {
  const requests: Array<{ method?: string; url: URL; body: string }> = [];
  const server = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(Buffer.from(chunk));
    const url = new URL(request.url ?? "/", "http://localhost");
    requests.push({
      method: request.method,
      url,
      body: Buffer.concat(chunks).toString(),
    });
    response.setHeader("x-elastic-product", "Elasticsearch");
    response.setHeader("content-type", "application/json");
    if (url.pathname.startsWith("/missing/")) {
      response.statusCode = 404;
      response.end(
        JSON.stringify({
          error: { type: "index_not_found_exception", reason: "no such index" },
          status: 404,
        }),
      );
      return;
    }
    response.end(
      request.method === "HEAD"
        ? undefined
        : JSON.stringify({
            acknowledged: true,
            result: url.pathname.endsWith("/noop") ? "noop" : "updated",
            _index: "records",
            _id: "selected",
            hits: { hits: [], total: { value: 0, relation: "eq" } },
          }),
    );
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing port");
  const driver = new ElasticsearchDriver({
    id: "rest-boundary",
    name: "REST boundary",
    type: "elasticsearch",
    endpoint: `http://127.0.0.1:${address.port}`,
  });
  return {
    driver,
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

describe("Elasticsearch REST request boundaries (real SDK + HTTP)", () => {
  it("keeps a rejected write's server reply if Stop is pending", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      const controller = new AbortController();
      const { client } = f.driver as unknown as { client: Client };
      const update = client.update.bind(client);
      vi.spyOn(client, "update").mockImplementation(async (...args) => {
        try {
          return await update(...args);
        } catch (error) {
          controller.abort();
          throw error;
        }
      });
      const result = await f.driver.query(
        'POST /records/_update/selected\n{"doc":{"active":true}}\nPOST /missing/_update/selected\n{"doc":{"active":false}}\nGET /unsent/_search',
        undefined,
        { signal: controller.signal, retainScriptFailure: true },
      );
      expect(result).toMatchObject({
        error: expect.stringMatching(
          /It was not applied.*index_not_found_exception/i,
        ),
        serverReportedError: true,
        failedStatement: { number: 2, of: 3 },
        writeReport: { status: "partial" },
      });
      expect(
        f.requests.some(({ url }) => url.pathname === "/unsent/_search"),
      ).toBe(false);
    } finally {
      await f.close();
    }
  });

  it("names the failing request and says whether any further requests were sent", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      const first = await f.driver.query(
        "GET /missing/_search\nGET /records/_search",
        undefined,
        { retainScriptFailure: true },
      );
      expect(first).toMatchObject({
        failedStatement: { number: 1, of: 2 },
        serverReportedError: true,
        writeReport: {
          summary: expect.stringMatching(/remaining statements were not sent/i),
        },
      });
      expect(
        f.requests.filter(({ url }) => url.pathname.endsWith("/_search")),
      ).toHaveLength(1);
      const last = await f.driver.query(
        "GET /records/_search\nGET /missing/_search",
      );
      expect(`${last.error} ${last.writeReport?.summary}`).not.toMatch(
        /(?:later|remaining) statements/i,
      );
    } finally {
      await f.close();
    }
  });

  it.each([
    "GET /records/_search",
    'POST /records/_update/noop\n{"doc":{"active":true}}',
  ])("retains editor results and reports the rejected write without claiming earlier writes after %s", async (first) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      const result = await f.driver.query(
        `${first}\nPOST /missing/_update/selected\n{"doc":{"active":false}}\nGET /unsent/_search`,
        undefined,
        { retainScriptFailure: true },
      );
      expect(result).toMatchObject({
        failedStatement: { number: 2, of: 3 },
        serverReportedError: true,
        rows: [
          expect.objectContaining({
            __col_0: expect.stringContaining("records"),
          }),
        ],
        writeReport: { status: "failed" },
      });
      expect(result.error).toContain("1 of 3 statements was completed");
      expect(result.error).toMatch(
        /not applied.*remaining statements were not sent/i,
      );
      expect(result.error).not.toMatch(/earlier writes were applied/i);
      expect(
        f.requests.some(({ url }) => url.pathname === "/unsent/_search"),
      ).toBe(false);
    } finally {
      await f.close();
    }
  });
  it.each([
    "/records/_doc/..",
    "/records/_doc/%2e%2e",
    "/records/_doc/.%2E",
    "/records/_doc/%2e.",
    "/records/_doc/.",
    "/records/_doc\\..",
    "/records/_doc/selected#ignored",
    "https://other-cluster/records/_doc/selected",
    "//other-cluster/records/_doc/selected",
  ])("rejects paths that can silently change the selected resource: %s", async (path) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await expect(
        f.driver.query(`DELETE /records/_doc/first\nDELETE ${path}`),
      ).rejects.toThrow(/path/i);
      expect(f.requests.filter((entry) => entry.method !== "HEAD")).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("preserves encoded document ID delimiters without treating them as URL syntax", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await f.driver.query("DELETE /records/_doc/id%2Fpart%23tag%3Fvalue");
      const request = f.requests.find((entry) => entry.method === "DELETE");
      expect(request?.url.pathname).toBe(
        "/records/_doc/id%2Fpart%23tag%3Fvalue",
      );
    } finally {
      await f.close();
    }
  });

  it.each([
    "_mapping",
    "_settings",
  ])("reads index %s using the named REST resource", async (endpoint) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await f.driver.query(`GET /records/${endpoint}?index=production`);
      const request = f.requests.find((entry) => entry.method === "GET");
      expect(request?.url.pathname).toBe(`/records/${endpoint}`);
      expect(request?.url.searchParams.get("index")).toBe("production");
    } finally {
      await f.close();
    }
  });
  it.each([
    ["DELETE /records?index=production", "/records"],
    [
      "DELETE /records/_doc/selected?index=production&id=other",
      "/records/_doc/selected",
    ],
    [
      'POST /records/_update/selected\n{"index":"production","id":"other","doc":{"active":false}}',
      "/records/_update/selected",
    ],
    [
      'PUT /records\n{"index":"production","settings":{"number_of_shards":1}}',
      "/records",
    ],
    [
      'PUT /records/_settings\n{"index":{"number_of_replicas":0}}',
      "/records/_settings",
    ],
    [
      'PUT /records/_mapping\n{"index":"production","properties":{}}',
      "/records/_mapping",
    ],
    [
      'POST /records/_search\n{"index":"production","query":{"match_all":{}}}',
      "/records/_search",
    ],
  ])("never lets query/body fields retarget %s", async (command, pathname) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await f.driver.query(command);
      const request = f.requests.find((entry) => entry.method !== "HEAD");
      expect(request?.url.pathname).toBe(pathname);
      if (command.includes("\n")) {
        const input = JSON.parse(command.slice(command.indexOf("\n") + 1));
        expect(JSON.parse(request?.body ?? "")).toMatchObject(input);
      } else {
        expect(request?.url.searchParams.get("index")).toBe("production");
      }
    } finally {
      await f.close();
    }
  });

  it("keeps query options out of the document and preserves exact string values", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await f.driver.query(
        'PUT /records/_doc/selected?routing=00042&pipeline=001&if_seq_no=9007199254740993&if_primary_term=1\n{"body":{"value":1},"index":"document-field"}',
      );
      const request = f.requests.find((entry) => entry.method === "PUT");
      expect(request?.url.pathname).toBe("/records/_doc/selected");
      expect(request?.url.searchParams.get("routing")).toBe("00042");
      expect(request?.url.searchParams.get("pipeline")).toBe("001");
      expect(request?.url.searchParams.get("if_seq_no")).toBe(
        "9007199254740993",
      );
      expect(JSON.parse(request?.body ?? "")).toEqual({
        body: { value: 1 },
        index: "document-field",
      });
    } finally {
      await f.close();
    }
  });

  it.each([
    ["POST /records/_search?size=25000", {}, 10000],
    ["POST /records/_search?size=2", {}, 2],
    ["POST /records/_search", { size: 25000 }, undefined],
    ["POST /_search?size=25000", { size: 25000 }, 10000],
  ])("retains search size checks across query/body boundaries: %s", async (path, body, querySize) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await f.driver.query(`${path}\n${JSON.stringify(body)}`);
      const request = f.requests.find((entry) => entry.method !== "HEAD");
      expect(request?.url.searchParams.get("size")).toBe(
        querySize === undefined ? null : String(querySize),
      );
      expect(JSON.parse(request?.body ?? "").size).toBe(
        "size" in body ? ELASTICSEARCH_READ_BUDGET.hardCap : undefined,
      );
    } finally {
      await f.close();
    }
  });

  it("does not expose an unchecked alternate search body through source", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await expect(
        f.driver.query(
          `GET /records/_search?source=${encodeURIComponent('{"size":1000000}')}&source_content_type=application/json`,
        ),
      ).rejects.toThrow(/source query parameter/i);
      expect(f.requests.filter((entry) => entry.method !== "HEAD")).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it.each([
    "DELETE /records",
    "DELETE /records/_doc/selected",
    "GET /records/_doc/selected",
    "GET /records/_mapping",
    "GET /records/_settings",
  ])("rejects an ignored body instead of executing %s with different semantics", async (path) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await expect(
        f.driver.query(`${path}\n{"query":{"term":{"expired":true}}}`),
      ).rejects.toThrow(/does not accept.*body/i);
      expect(f.requests.filter((entry) => entry.method !== "HEAD")).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it.each([
    ["GET /records/_unsupported", /unsupported/i],
    ["POST /records/_update/selected\n[]", /JSON object body/i],
    ["PUT /other", /JSON object body/i],
    ["DELETE /other\n{}", /does not accept.*body/i],
    ["GET /records/_search?source=%7B%7D", /source query parameter/i],
  ])("validates the entire script before the first mutation: %s", async (invalid, reason) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await expect(
        f.driver.query(`DELETE /records/_doc/selected\n${invalid}`),
      ).rejects.toThrow(reason);
      expect(f.requests.filter((entry) => entry.method !== "HEAD")).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it.each([
    'PUT /records/_doc\n{"active":true}',
    'POST /records/_doc\n{"_id":"other","active":true}',
    'PUT /records/_doc/selected\n{"_id":"other","active":true}',
  ])("rejects REST document writes Elasticsearch would reject: %s", async (command) => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await expect(f.driver.query(command)).rejects.toThrow(/unsupported|_id/i);
      expect(f.requests.filter((entry) => entry.method !== "HEAD")).toEqual([]);
    } finally {
      await f.close();
    }
  });

  it("still indexes POST /index/_doc with an auto-generated ID", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await f.driver.query('POST /records/_doc\n{"active":true}');
      const request = f.requests.find((entry) => entry.method === "POST");
      expect(request?.url.pathname).toBe("/records/_doc");
      expect(JSON.parse(request?.body ?? "")).toEqual({ active: true });
    } finally {
      await f.close();
    }
  });

  it("sends no request of a read-only query that asks for a refresh", async () => {
    const f = await fixture();
    try {
      await f.driver.connect();
      await expect(
        f.driver.query(
          "GET /records/_doc/first\nGET /records/_doc/selected?realtime=false&refresh=true",
          undefined,
          { readOnly: true },
        ),
      ).rejects.toThrow(
        /^\[RapiDB\] Read-only Elasticsearch queries do not send the refresh query parameter \(GET \/records\/_doc\/selected\)/,
      );
      expect(f.requests.filter((entry) => entry.method !== "HEAD")).toEqual([]);
      // A write-enabled query still sends it as written.
      await f.driver.query("GET /records/_doc/selected?refresh=true");
      expect(
        f.requests.find((entry) => entry.method === "GET")?.url.search,
      ).toBe("?refresh=true");
    } finally {
      await f.close();
    }
  });
});

async function connectFixture(
  onHead: (response: ServerResponse, count: number) => void,
  listenHost = "127.0.0.1",
) {
  let heads = 0;
  const server = createServer((request, response) => {
    response.setHeader("x-elastic-product", "Elasticsearch");
    if (request.method === "HEAD") onHead(response, ++heads);
    else response.end("{}");
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, listenHost, resolve);
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing port");
  return {
    port: address.port,
    heads: () => heads,
    async close() {
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
    },
  };
}

describe("Elasticsearch connect()", () => {
  it("fails and closes the client when ping reports a missing cluster", async () => {
    const f = await connectFixture((response) => {
      response.statusCode = 404;
      response.end();
    });
    const close = vi.spyOn(Client.prototype, "close");
    const driver = new ElasticsearchDriver({
      id: "ping-404",
      name: "Ping 404",
      type: "elasticsearch",
      endpoint: `http://127.0.0.1:${f.port}`,
    });
    try {
      await expect(driver.connect()).rejects.toThrow(/ping failed/i);
      expect(driver.isConnected()).toBe(false);
      expect(close).toHaveBeenCalledOnce();
    } finally {
      close.mockRestore();
      await driver.disconnect();
      await f.close();
    }
  });

  it("closes the client of a superseded concurrent connect", async () => {
    const pending: ServerResponse[] = [];
    const f = await connectFixture((response, count) => {
      if (count === 1) pending.push(response);
      else response.end();
    });
    const close = vi.spyOn(Client.prototype, "close");
    const driver = new ElasticsearchDriver({
      id: "superseded",
      name: "Superseded",
      type: "elasticsearch",
      endpoint: `http://127.0.0.1:${f.port}`,
    });
    try {
      const first = driver.connect();
      const firstRejected = expect(first).rejects.toMatchObject({
        name: "AbortError",
      });
      await vi.waitFor(() => expect(pending).toHaveLength(1));
      await driver.connect();
      pending[0].end();
      await firstRejected;
      expect(driver.isConnected()).toBe(true);
      expect(close).toHaveBeenCalledOnce();
    } finally {
      close.mockRestore();
      await driver.disconnect();
      await f.close();
    }
  });

  it("brackets an IPv6 host when building the node URL", async (context) => {
    const f = await connectFixture((response) => response.end(), "::1").catch(
      (error: NodeJS.ErrnoException) => {
        if (error.code === "EADDRNOTAVAIL" || error.code === "EAFNOSUPPORT")
          return undefined;
        throw error;
      },
    );
    if (!f) return context.skip();
    const driver = new ElasticsearchDriver({
      id: "ipv6",
      name: "IPv6",
      type: "elasticsearch",
      host: "::1",
      port: f.port,
    });
    try {
      await driver.connect();
      expect(driver.isConnected()).toBe(true);
      expect(f.heads()).toBe(1);
    } finally {
      await driver.disconnect();
      await f.close();
    }
  });
});
