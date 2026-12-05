import { randomUUID } from "node:crypto";
import { Client } from "@elastic/elasticsearch";
import { afterAll, describe, expect, it } from "vitest";
import { ElasticsearchDriver } from "../../src/extension/dbDrivers/elasticsearch";
import { isMutationNotExecutedError } from "../../src/extension/dbDrivers/mutationExecutionState";

// A grid write Elasticsearch rejects on its first attempt with a 4xx (here a
// date it cannot parse: HTTP 400) changed nothing: a single-document index or
// update is all or nothing. Its outcome is known, not "unknown".
const endpoint = process.env.RAPIDB_ES_IDENTITY_TEST_URL;
describe.skipIf(!endpoint)("Elasticsearch write rejected with 4xx", () => {
  const index = `rejected-write-${randomUUID()}`;
  const client = new Client({
    node: endpoint ?? "http://localhost:9200",
    headers: {
      accept: "application/vnd.elasticsearch+json; compatible-with=8",
      "content-type": "application/vnd.elasticsearch+json; compatible-with=8",
    },
  });
  const driver = new ElasticsearchDriver({
    id: "es-rejected-write",
    name: "ES rejected write",
    type: "elasticsearch",
    endpoint,
  });

  afterAll(async () => {
    await driver.disconnect().catch(() => undefined);
    await client.indices.delete({ index }).catch(() => undefined);
    await client.close();
  });

  it("reports a rejected insert and update as not applied", async () => {
    await client.indices.create({
      index,
      mappings: { properties: { dt: { type: "date" } } },
    });
    await client.index({
      index,
      id: "1",
      document: { dt: "2026-01-01" },
      refresh: "wait_for",
    });
    await driver.connect();

    const insert = await driver
      .insertRow({
        database: "default",
        schema: "indices",
        table: index,
        values: { _id: "2", _source: '{"dt":"2026-13-45"}' },
      })
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );
    expect(isMutationNotExecutedError(insert)).toBe(true);
    expect(
      (await client.exists({ index, id: "2" })) as unknown as boolean,
    ).toBe(false);

    const page = await driver.readTablePage({
      database: "default",
      schema: "indices",
      table: index,
      page: 1,
      pageSize: 10,
      filters: [],
      sort: null,
      skipCount: false,
    });
    const row = page.rows[0];
    const update = await driver
      .updateRows({
        database: "default",
        schema: "indices",
        table: index,
        updates: [
          {
            primaryKeys: { _id: row._id, _identity: row._identity },
            changes: { _source: '{"dt":"2026-13-45"}' },
            originalValues: { _source: row._source },
          },
        ],
      })
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );
    expect(update).toMatchObject({
      message: expect.stringMatching(/No document was written\./),
      result: { updateRowOutcomes: [{ rowIndex: 0, status: "not_applied" }] },
    });
    expect((await client.get({ index, id: "1" }))._source).toEqual({
      dt: "2026-01-01",
    });
  });
});
