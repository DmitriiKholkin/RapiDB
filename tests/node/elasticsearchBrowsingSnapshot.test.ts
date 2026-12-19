import { describe, expect, it, vi } from "vitest";
import type { DriverTablePageRequest } from "../../src/extension/dbDrivers/types";
import {
  createElasticsearchPitMock,
  deferred,
  elasticsearchResponseError,
  required,
} from "../support/elasticsearchPitMock";

const request = {
  database: "default",
  schema: "indices",
  table: "records",
  page: 1,
  pageSize: 2,
  filters: [],
  sort: null,
  skipCount: false,
} satisfies DriverTablePageRequest;

function fixture() {
  const mock = createElasticsearchPitMock(6);
  const ids = mock.documents.map((hit) => hit._id);
  const changeShardOrder = () => {
    mock.documents.unshift(...mock.documents.splice(-2));
    mock.documents.forEach((hit, index) => {
      hit.sort = [index + 100];
    });
  };
  return { ...mock, ids, changeShardOrder };
}

describe("Elasticsearch browsing snapshot", () => {
  it("counts hits once per unfiltered PIT while reading fresh pages", async () => {
    const { driver, client } = fixture();
    const scope = new AbortController();
    try {
      for (const page of [1, 2]) {
        const result = await driver.readTablePage({
          ...request,
          page,
          browsingSnapshot: scope.signal,
        });
        expect(result.totalCount).toBe(6);
      }
      expect(
        client.search.mock.calls.filter(([args]) => args.track_total_hits),
      ).toHaveLength(1);
    } finally {
      await driver.disconnect();
    }
  });
  it.each([
    "cancel",
    "server expiry",
    "bad reply",
  ] as const)("closes a failed browsing PIT on %s and never silently reopens it", async (kind) => {
    const { driver, client, snapshots } = fixture();
    const scope = new AbortController();
    const requestCancel = new AbortController();
    const read = (page: number) =>
      driver.readTablePage({
        ...request,
        page,
        browsingSnapshot: scope.signal,
        signal: requestCancel.signal,
      });
    try {
      await read(1);
      const started = deferred<void>();
      if (kind === "cancel") {
        client.search.mockImplementationOnce(() => {
          started.resolve();
          return new Promise(() => undefined);
        });
      } else if (kind === "server expiry") {
        client.search.mockRejectedValueOnce(
          elasticsearchResponseError(404, "Missing search context"),
        );
      } else {
        const search = required(client.search.getMockImplementation());
        client.search.mockImplementationOnce(async (...args) => ({
          ...(await search(...args)),
          timed_out: true,
        }));
      }
      const next = read(2);
      const rejected =
        kind === "cancel"
          ? expect(next).rejects.toMatchObject({ name: "AbortError" })
          : expect(next).rejects.toThrow(
              kind === "server expiry" ? /Refresh the table/ : /incomplete/,
            );
      if (kind === "cancel") {
        await started.promise;
        requestCancel.abort();
      }
      await rejected;
      await vi.waitFor(() => expect(snapshots.size).toBe(0));
      await expect(
        driver.readTablePage({
          ...request,
          page: 2,
          browsingSnapshot: scope.signal,
        }),
      ).rejects.toThrow(/Refresh the table/);
      expect(client.openPointInTime).toHaveBeenCalledTimes(1);
    } finally {
      await driver.disconnect();
    }
  });

  it("evicts old viewing scopes rather than retaining unbounded PITs", async () => {
    const { driver, client, snapshots } = fixture();
    const scopes = Array.from({ length: 9 }, () => new AbortController());
    try {
      for (const scope of scopes)
        await driver.readTablePage({
          ...request,
          browsingSnapshot: scope.signal,
        });
      expect(snapshots.size).toBe(8);
      await expect(
        driver.readTablePage({
          ...request,
          browsingSnapshot: scopes[0].signal,
        }),
      ).rejects.toThrow(/Refresh the table/);
      expect(client.openPointInTime).toHaveBeenCalledTimes(9);
    } finally {
      await driver.disconnect();
    }
    expect(snapshots.size).toBe(0);
  });
});
