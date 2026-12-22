import { DatabaseError } from "pg";
import { describe, expect, it, vi } from "vitest";
import {
  BoundedPostgresQuery,
  CheckedPostgresTableRead,
  PostgresSessionReset,
  postgresProtocolIncompatibility,
} from "../../src/extension/dbDrivers/postgresBoundedQuery";
import { PostgresQueryResultBudget } from "../../src/extension/dbDrivers/postgresQueryResultBudget";
import {
  jsonStringByteSize,
  queryResultJsonFits,
} from "../../src/extension/utils/queryResultSize";

function startQuery(cellBytes: number, totalBytes: number) {
  const done = vi.fn();
  const query = new BoundedPostgresQuery(
    "mock query",
    [],
    10,
    done,
    new PostgresQueryResultBudget({ cellBytes, totalBytes }),
  );
  return {
    query,
    done,
    fields: (...names: string[]) =>
      query.handleRowDescription({
        fields: names.map((name) => ({ name, dataTypeID: 25, format: "text" })),
      }),
    row: (...fields: string[]) => query.handleDataRow({ fields }),
    complete: (text: string) => query.handleCommandComplete({ text }, {}),
  };
}

describe("PostgreSQL Query Editor byte limits", () => {
  const portalConnection = () => ({
    parse: vi.fn(),
    bind: vi.fn(),
    execute: vi.fn(),
    close: vi.fn(),
    flush: vi.fn(),
    sync: vi.fn(),
  });

  it.each([
    ["t", true],
    ["f", false],
  ] as const)("checks a generated read's table before the same Sync (plain %s)", (answer, plain) => {
    const done = vi.fn();
    const read = new CheckedPostgresTableRead(
      "SELECT id FROM t",
      [],
      { schema: "s", table: "t" },
      done,
    );
    const connection = portalConnection();
    read._getRows(connection);
    expect(connection.bind).toHaveBeenCalledWith({
      portal: "",
      statement: "",
      values: ["s", "t"],
    });
    // Read and check are one transaction: the read keeps its table lock.
    expect(connection.execute).toHaveBeenCalledTimes(2);
    expect(connection.sync).toHaveBeenCalledOnce();
    expect(connection.sync.mock.invocationCallOrder[0]).toBeGreaterThan(
      connection.execute.mock.invocationCallOrder[1],
    );
    read.handleRowDescription({
      fields: [{ name: "id", dataTypeID: 23, format: "text" }],
    });
    read.handleDataRow({ fields: ["7"] });
    read.handleCommandComplete({ text: "SELECT 1" }, connection);
    read.handleDataRow({ fields: [answer] });
    read.handleCommandComplete({ text: "SELECT 1" }, connection);
    expect(done).not.toHaveBeenCalled();
    read.handleReadyForQuery(connection);
    expect(done).toHaveBeenCalledOnce();
    expect(done.mock.calls[0][1]).toMatchObject({ rows: [[7]], rowCount: 1 });
    expect(read.plainTable).toBe(plain);
  });

  it("works on the installed pg and keeps a reset sent ahead out of its time limit", () => {
    expect(postgresProtocolIncompatibility()).toBeUndefined();
    const reset = new PostgresSessionReset("SET a = 1", vi.fn());
    const connection = {
      ...portalConnection(),
      describe: vi.fn(),
      stream: {},
      parsedStatements: {},
    };
    // pg would drop the query from its queue, and the next one would get the
    // answer that is already on its way.
    expect(reset.query_timeout).toBeUndefined();
    reset.sendAhead(connection);
    expect(reset.query_timeout).toBeGreaterThan(24 * 60 * 60 * 1000);
    expect(reset.submit(connection)).toBeNull();
    expect(connection.sync).toHaveBeenCalledOnce();
  });

  it("closes a pure sampled portal and waits for ReadyForQuery instead of fetching another page", () => {
    const { query, done, fields, row } = startQuery(160, 2000);
    query.limitPortal("stop");
    const connection = portalConnection();
    query._getRows(connection, 11);
    expect(connection.execute).toHaveBeenCalledWith({ portal: "", rows: 11 });
    expect(connection.close).toHaveBeenCalledWith({ type: "P", name: "" });
    expect(connection.sync).toHaveBeenCalledOnce();
    fields("n");
    for (let i = 0; i < 11; i++) row(String(i));
    query.handlePortalSuspended(connection);
    expect(connection.execute).toHaveBeenCalledOnce();
    expect(done).not.toHaveBeenCalled();
    query.handleReadyForQuery(connection);
    expect(done).toHaveBeenCalledOnce();
    expect(query.resultSets[0]).toMatchObject({
      completed: true,
      truncated: true,
      rowCount: 10,
    });
  });

  it.each([
    ["t", true],
    ["f", false],
  ] as const)("checks the resolved table after the overflow row (plain %s) and stops only a plain one", (answer, stops) => {
    const { query, row } = startQuery(160, 2000);
    query.limitPortal("verify-table");
    const connection = portalConnection();
    query._getRows(connection, 11);
    expect(connection.flush).toHaveBeenCalledOnce();
    expect(connection.sync).not.toHaveBeenCalled();
    query.handleRowDescription({
      fields: [{ name: "n", dataTypeID: 25, tableID: 4242, columnID: 1 }],
    });
    for (let i = 0; i < 11; i++) row(String(i));
    query.handlePortalSuspended(connection);
    expect(connection.parse.mock.calls[0][0].text).toMatch(/c\.oid = 4242$/);
    // PostgreSQL before 12 has no table access methods: relam is 0 there.
    expect(connection.parse.mock.calls[0][0].text).toContain(
      "c.relam IN (0, 2)",
    );
    expect(connection.execute).toHaveBeenLastCalledWith({
      portal: "rapidb_sample_check",
      rows: 0,
    });
    query.handleDataRow({ fields: [answer] });
    query.handleCommandComplete({ text: "SELECT 1" }, connection);
    expect(connection.close).toHaveBeenCalledWith({
      type: "P",
      name: "rapidb_sample_check",
    });
    expect(connection.sync).toHaveBeenCalledOnce();
    if (!stops) {
      expect(connection.execute).toHaveBeenLastCalledWith({
        portal: "",
        rows: 0,
      });
      row("11");
      query.handleCommandComplete({ text: "SELECT 12" }, connection);
      expect(connection.sync).toHaveBeenCalledOnce();
    }
    expect(query.stoppedEarly).toBe(stops);
    expect(query.resultSets[0]).toMatchObject({
      rows: expect.any(Array),
      rowCount: stops ? 10 : 12,
      truncated: true,
    });
    expect(query.resultSets[0].rows).toHaveLength(10);
  });

  it("sends the single Sync of a verified portal after a short result or a server error", () => {
    for (const end of ["complete", "error"] as const) {
      const { query, fields, row } = startQuery(160, 2000);
      query.limitPortal("verify-table");
      const connection = portalConnection();
      query._getRows(connection, 11);
      fields("n");
      row("1");
      if (end === "complete")
        query.handleCommandComplete({ text: "SELECT 1" }, connection);
      else
        query.handleError(
          new DatabaseError("relation does not exist", 0, "error"),
          connection,
        );
      expect(connection.sync).toHaveBeenCalledOnce();
      expect(connection.parse).not.toHaveBeenCalled();
    }
  });
  it.each([
    ["PREPARE", false],
    ["PREPARE TRANSACTION", true],
    ["COMMIT PREPARED", true],
  ] as const)("classifies the complete PostgreSQL tag %s", (tag, transactionControl) => {
    const { query, complete } = startQuery(160, 2000);
    complete(tag);
    complete("INSERT 0 1");
    expect(query.transactionControl).toBe(transactionControl);
    expect(query.affectedRows).toBe(1);
  });

  it("keeps a prefix, skips type decoding after a large wire cell, and drains later statements", () => {
    const { query, done, fields, row, complete } = startQuery(160, 2000);
    fields("text");
    const parse = vi.spyOn(query.currentResult, "parseRow");
    row("first");
    row("文".repeat(40));
    row("not part of the prefix");
    complete("SELECT 3");
    fields("returning");
    row("second set");
    complete("UPDATE 1");
    expect(done).not.toHaveBeenCalled();
    query.handleReadyForQuery({});
    expect(done).toHaveBeenCalledWith(null, expect.anything());
    expect(parse).toHaveBeenCalledExactlyOnceWith(["first"]);
    expect(query.affectedRows).toBe(1);
    expect(query.resultSets).toMatchObject([
      {
        rows: [["first"]],
        rowCount: 3,
        completed: true,
        truncatedBySize: true,
      },
      {
        rows: [["second set"]],
        rowCount: 1,
        completed: true,
        truncated: false,
      },
    ]);
    expect(query.resultSets[0].partial).toBeUndefined();
  });

  it.each([
    { decoded: "\u0001".repeat(24) },
    { decoded: Buffer.alloc(60) },
    { decoded: [[`mixed"\\${"\u0001".repeat(18)}`]] },
    { decoded: Array.from({ length: 4 }, () => null) },
  ])("checks decoded cell representation without formatting it", ({
    decoded,
  }) => {
    const { query, fields, row, complete } = startQuery(160, 2000);
    fields("value");
    const parse = vi
      .spyOn(query.currentResult, "parseRow")
      .mockReturnValue([decoded]);
    row("fits as wire text");
    complete("SELECT 1");
    expect(parse).toHaveBeenCalledOnce();
    expect(query.resultSets[0]).toMatchObject({
      rows: [],
      rowCount: 1,
      completed: true,
      truncated: true,
      truncatedBySize: true,
    });
  });

  it("charges metadata and complete rows against the shared budget across statements", () => {
    const { query, fields, row, complete } = startQuery(160, 1000);
    fields("one");
    row("a");
    row("b");
    complete("SELECT 2");
    fields("two");
    row("c");
    const parse = vi.spyOn(query.currentResult, "parseRow");
    row("d");
    complete("SELECT 2");
    fields("three");
    row("e");
    complete("SELECT 1");
    expect(parse).not.toHaveBeenCalled();
    expect(query.resultSetsTruncated).toBe(true);
    expect(query.resultSets).toMatchObject([
      { rows: [["a"], ["b"]], rowCount: 2, truncated: false },
      { rows: [], rowCount: 2, truncatedBySize: true },
    ]);
  });

  it("does not install pg parsers or retain metadata for an omitted set", () => {
    const { query, fields, row, complete } = startQuery(160, 1000);
    fields("文".repeat(60));
    expect(query.currentResult.fields).toEqual([]);
    row("ignored");
    complete("SELECT 1");
    fields("smaller");
    row("retained");
    complete("SELECT 1");
    expect(query.resultSetsTruncated).toBe(true);
    expect(query.resultSets[0].rows).toEqual([["retained"]]);
  });

  it.each([
    "",
    `"\\`,
    "\u0000\b\t\n\f\r",
    "😀я文",
    "\ud800",
    "\udfff",
    "plain text".repeat(100),
    `${"a".repeat(1024)}"\\\n😀`,
  ])("counts UTF-8 JSON string bytes, including nested escaping", (value) => {
    const json = JSON.stringify(value);
    for (const [embedded, text] of [
      [false, json],
      [true, JSON.stringify(json)],
    ] as const) {
      const bytes = Buffer.byteLength(text);
      expect(jsonStringByteSize(value, bytes, embedded)).toBe(bytes);
      expect(jsonStringByteSize(value, bytes - 1, embedded)).toBe(Infinity);
    }
  });

  it("does not fit a complete message if escaped content alone exceeds its budget", () => {
    const envelope = {
      type: "queryResult",
      payload: { rows: [{ text: "\u0000".repeat(20) }] },
    };
    expect(queryResultJsonFits(envelope, 100)).toBe(false);
    expect(queryResultJsonFits(envelope, 256)).toBe(true);
  });
});
