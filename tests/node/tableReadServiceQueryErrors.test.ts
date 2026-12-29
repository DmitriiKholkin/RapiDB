import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { MYSQL_TABLE_FINGERPRINT } from "../../src/extension/dbDrivers/mysqlColumnFingerprint";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";
import { normalizeUnknownError } from "../../src/extension/utils/errorHandling";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";

describe("TableReadService query errors", () => {
  it("names the parent of an Oracle nested table's storage table instead of an empty page", async () => {
    const driver = new OracleDriver({ id: "o", type: "oracle", name: "o" });
    vi.spyOn(driver, "describeColumns").mockResolvedValue([]);
    const query = vi.spyOn(driver, "query");
    const connection = {
      execute: vi.fn(async () => ({
        rows: [{ PARENT_TABLE_NAME: "ORDERS", PARENT_TABLE_COLUMN: "LINES" }],
      })),
    };
    vi.spyOn(
      driver as unknown as {
        withConnection(run: (conn: unknown) => unknown): Promise<unknown>;
      },
      "withConnection",
    ).mockImplementation(async (run) => run(connection));
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "o", type: "oracle" }),
        getDriver: () => driver,
      }),
    );
    await expect(
      service.getPage("o", "", "APP", "LINES_ST", 1, 25, []),
    ).rejects.toThrow(/"LINES_ST" directly.*"LINES" of "ORDERS"/);
    expect(query).not.toHaveBeenCalled();
  });

  it("shares MySQL page metadata with schema reads until invalidation", async () => {
    const driver = new MySQLDriver({
      id: "mysql",
      type: "mysql",
      name: "db",
      host: "localhost",
    });
    const describe = vi.spyOn(driver, "describeTable").mockResolvedValue([
      {
        name: "id",
        type: "int",
        nullable: false,
        isForeignKey: false,
        isPrimaryKey: true,
      },
    ]);
    vi.spyOn(driver, "query").mockResolvedValue({
      rows: [],
      columns: [],
      rowCount: 0,
      executionTimeMs: 1,
    });
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "mysql", type: "mysql" }),
        getDriver: () => driver,
      }),
    );
    const page = () => service.getPage("mysql", "db", "db", "items", 1, 25, []);
    await service.getColumns("mysql", "db", "db", "items");
    await page();
    expect(describe).toHaveBeenCalledTimes(1);
    service.clearForConnection("mysql");
    await page();
    await page();
    expect(describe).toHaveBeenCalledTimes(2);
  });
  it.each([
    ["other columns", undefined],
    [
      "a missing column",
      Object.assign(new Error("Unknown column 'label' in 'field list'"), {
        code: "ER_BAD_FIELD_ERROR",
        errno: 1054,
        sqlState: "42S22",
      }),
    ],
  ])("reads a MySQL page again after the server reports %s", async (_label, refusal) => {
    const driver = new MySQLDriver({
      id: "mysql",
      type: "mysql",
      name: "db",
      host: "localhost",
    });
    const table = (fingerprint: string, names: string[]) =>
      names.map((name) => ({
        [MYSQL_TABLE_FINGERPRINT]: fingerprint,
        name,
        type: "varchar(30)",
        nullable: name !== "id",
        isForeignKey: false,
        isPrimaryKey: name === "id",
      }));
    const describe = vi
      .spyOn(driver, "describeTable")
      .mockResolvedValueOnce(table("11", ["id", "label"]))
      .mockResolvedValue(table("22", ["id", "title", "extra"]));
    const reply = (...values: unknown[]) => ({
      rows: [
        Object.fromEntries(values.map((value, i) => [`__col_${i}`, value])),
      ],
      columns: values.map((_, i) => `__rapidb_col_${i}`),
      rowCount: 1,
      executionTimeMs: 1,
    });
    const query = vi
      .spyOn(driver, "query")
      .mockResolvedValueOnce(reply("1", "one", "11"))
      .mockResolvedValue(reply("2", "two", "new", "22"));
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "mysql", type: "mysql" }),
        getDriver: () => driver,
      }),
    );
    const page = (number: number) =>
      service.getPage("mysql", "db", "db", "items", number, 1, [], null, {
        skipCount: true,
      });
    await expect(page(1)).resolves.toMatchObject({
      rows: [{ id: "1", label: "one" }],
    });
    if (refusal) query.mockRejectedValueOnce(refusal);
    else query.mockResolvedValueOnce(reply("2", "new", "22"));

    await expect(page(2)).resolves.toMatchObject({
      rows: [{ id: "2", title: "two", extra: "new" }],
    });
    expect(describe).toHaveBeenCalledTimes(2);
    expect(query).toHaveBeenCalledTimes(3);
    await page(3);
    expect(describe).toHaveBeenCalledTimes(2);
    expect(query).toHaveBeenCalledTimes(4);

    // An export writes values by type, so it never starts from cached columns.
    const chunks = service.exportAll("mysql", "db", "db", "items", 1);
    await chunks.next();
    await chunks.next();
    expect(describe).toHaveBeenCalledTimes(3);
  });
  it.each([
    ["the count", { skipCount: false }, 1],
    ["a request of its own, without a count", { skipCount: true }, 2],
  ])("builds a MySQL filter again when an empty page has other columns, told by %s", async (_label, options, reads) => {
    const driver = new MySQLDriver({
      id: "mysql",
      type: "mysql",
      name: "db",
      host: "localhost",
    });
    const table = (type: string, fingerprint: string) => [
      {
        [MYSQL_TABLE_FINGERPRINT]: fingerprint,
        name: "v",
        type,
        nullable: true,
        isForeignKey: false,
        isPrimaryKey: true,
      },
    ];
    const describe = vi
      .spyOn(driver, "describeTable")
      .mockResolvedValueOnce(table("int", "11"))
      .mockResolvedValue(table("varchar(10)", "22"));
    let pageReads = 0;
    let current = "11";
    const query = vi.spyOn(driver, "query").mockImplementation(async (sql) => {
      const isPage = sql.includes("LIMIT");
      const isCount = sql.includes("COUNT(*)");
      if (isPage) pageReads++;
      const matches = describe.mock.calls.length > 1;
      const values = isPage
        ? ["1", current]
        : isCount
          ? [matches ? 1 : 0, current]
          : [current];
      const rows =
        isPage && !matches
          ? []
          : [Object.fromEntries(values.map((v, i) => [`__col_${i}`, v]))];
      return {
        rows,
        columns: values.map((_, i) => `c${i}`),
        rowCount: rows.length,
        executionTimeMs: 1,
      };
    });
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "mysql", type: "mysql" }),
        getDriver: () => driver,
      }),
    );
    const scope = ["mysql", "db", "db", "items"] as const;
    const page = () =>
      service.getPage(
        ...scope,
        1,
        5,
        [{ column: "v", operator: "eq", value: "1" }],
        null,
        options,
      );
    await service.getColumns(...scope);
    await expect(page()).resolves.toMatchObject({ rows: [] });
    expect(describe).toHaveBeenCalledTimes(1);
    expect(query).toHaveBeenCalledTimes(2);

    current = "22";
    pageReads = 0;
    await expect(page()).resolves.toMatchObject({
      rows: [{ v: "1" }],
      totalCount: options.skipCount ? 0 : 1,
    });
    expect(pageReads).toBe(reads);
  });
  it("redacts row-identity and count diagnostics while retaining the fallback read", async () => {
    const password = "synthetic-fallback-password-11";
    const query = vi
      .fn()
      .mockRejectedValueOnce(new Error(`Count denied for ${password}`))
      .mockResolvedValueOnce({ rows: [], columns: [] });
    const driver = {
      describeColumns: vi.fn().mockResolvedValue([]),
      getTableRowIdentityOrderExpressions: vi
        .fn()
        .mockRejectedValue(new Error(`Identity denied for ${password}`)),
      qualifiedTableName: vi.fn(() => "events"),
      buildOrderByDefault: vi.fn(() => ""),
      buildPagination: vi.fn(() => ({ sql: "LIMIT 26", params: [] })),
      query,
    };
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "conn-1" }),
        getDriver: () => driver,
        getConnectionDiagnosticContext: () => ({ password }),
      }),
    );
    const logs: LogRecord[] = [];
    const restore = installLoggerSink((record) => logs.push(record));
    try {
      await expect(
        service.getPage("conn-1", "db", "public", "events", 1, 25, []),
      ).resolves.toMatchObject({ rows: [], totalCount: 0 });
      expect(query).toHaveBeenCalledTimes(2);
      expect(logs).toEqual([
        {
          level: "warn",
          message: expect.stringMatching(
            /^Row identity lookup failed.*: Identity denied for \[REDACTED\]$/,
          ),
        },
        {
          level: "warn",
          message: expect.stringMatching(
            /^COUNT query failed.*: Count denied for \[REDACTED\]$/,
          ),
        },
      ]);
    } finally {
      restore();
    }
  });

  it.each([
    [
      "Disconnect",
      undefined,
      Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }),
      "The connection was disconnected before the export finished.",
    ],
    [
      "a lost connection",
      {
        at: 1,
        summary: "The network is gone.",
        detail: "Lost it - read ETIMEDOUT",
      },
      new DOMException("Elasticsearch read cancelled", "AbortError"),
      "The network is gone. Details: Lost it - read ETIMEDOUT.",
    ],
  ])("says that an export ended by %s, not what the client library said", async (_label, loss, raw, message) => {
    let live = true;
    const chunk = { columns: [], rows: [] };
    async function* chunks() {
      yield chunk;
      live = false;
      throw raw;
    }
    const driver = { exportTableChunks: chunks, readTablePageChunks: chunks };
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: () => ({ id: "conn-1" }),
        getDriver: () => (live ? driver : undefined),
        getConnectionLoss: () => loss,
      }),
    );
    const scope = ["conn-1", "db", "public", "events"] as const;
    for (const read of [
      () => service.exportAll(...scope),
      () => service.getPageChunks(...scope, 1, 25, []),
    ]) {
      live = true;
      const collected: unknown[] = [];
      const failure = await (async () => {
        for await (const part of read()) collected.push(part);
      })().catch((error: unknown) => error);
      // As the export shows it: the raw error must not explain it again.
      expect(normalizeUnknownError(failure).message).toBe(message);
      expect(collected).toEqual([chunk]);
    }
  });

  it("throws driver errors returned in QueryResult instead of showing an empty page", async () => {
    const dateColumn: ColumnTypeMeta = {
      name: "event_date",
      type: "date",
      nativeType: "date",
      category: "date",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const query = vi.fn().mockResolvedValue({
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 1,
      error:
        "Conversion failed when converting date and/or time from character string.",
    });
    const driver = {
      describeColumns: vi.fn().mockResolvedValue([dateColumn]),
      qualifiedTableName: vi.fn(() => "[db].[dbo].[events]"),
      buildOrderByDefault: vi.fn(() => "ORDER BY [event_date] ASC"),
      buildPagination: vi.fn(() => ({
        sql: "OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
        params: [0, 25],
      })),
      normalizeFilterValue: vi.fn((_column, _operator, value) => value),
      buildFilterCondition: vi.fn(() => ({
        sql: "[event_date] = CAST(? AS date)",
        params: ["not-a-date"],
      })),
      query,
    };
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: vi.fn(() => ({ id: "mssql-qa" })),
        getDriver: vi.fn(() => driver),
      }),
    );

    await expect(
      service.getPage("mssql-qa", "db", "dbo", "events", 1, 25, [
        { column: "event_date", operator: "eq", value: "not-a-date" },
      ]),
    ).rejects.toThrow(
      "Conversion failed when converting date and/or time from character string.",
    );
    expect(query).toHaveBeenCalledTimes(2);
  });

  it("rejects invalid Oracle DATE filters before dispatching count or page SQL", async () => {
    const dateColumn: ColumnTypeMeta = {
      name: "DATE_COL",
      type: "DATE",
      nativeType: "DATE",
      category: "date",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq"],
      valueSemantics: "plain",
    };
    const driver = new OracleDriver({
      id: "oracle-filter-validation",
      name: "Oracle Filter Validation",
      type: "oracle",
      host: "127.0.0.1",
      port: 1521,
      serviceName: "FREEPDB1",
      username: "qa",
      password: "qa",
    } as never);
    vi.spyOn(driver, "describeColumns").mockResolvedValue([dateColumn]);
    const query = vi.spyOn(driver, "query").mockResolvedValue({
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 1,
    });
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: vi.fn(() => ({ id: "oracle-filter-validation" })),
        getDriver: vi.fn(() => driver),
      }),
    );

    await expect(
      service.getPage(
        "oracle-filter-validation",
        "FREEPDB1",
        "ORACLE_TEST_USER",
        "ORACLE_MASTER",
        1,
        25,
        [{ column: "DATE_COL", operator: "eq", value: "not-a-date" }],
      ),
    ).rejects.toThrow(
      "[RapiDB Filter] Column DATE_COL expects a valid Oracle temporal value",
    );
    expect(driver.describeColumns).toHaveBeenCalledOnce();
    expect(query).not.toHaveBeenCalled();
  });

  it.each([
    {
      label: "BETWEEN with an invalid upper bound",
      filter: {
        column: "DATE_COL",
        operator: "between" as const,
        value: ["2024-02-29", "not-a-date"] as [string, string],
      },
    },
    {
      label: "IN with an invalid member",
      filter: {
        column: "DATE_COL",
        operator: "in" as const,
        value: "2024-02-29,not-a-date",
      },
    },
    {
      label: "IN with an invalid timezone offset",
      filter: {
        column: "DATE_COL",
        operator: "in" as const,
        value: "2024-02-29 00:00:00 +99:99",
      },
    },
  ])("rejects invalid Oracle DATE $label before dispatching SQL", async ({
    filter,
  }) => {
    const dateColumn: ColumnTypeMeta = {
      name: "DATE_COL",
      type: "DATE",
      nativeType: "DATE",
      category: "date",
      nullable: true,
      isPrimaryKey: false,
      isForeignKey: false,
      filterable: true,
      filterOperators: ["eq", "between", "in"],
      valueSemantics: "plain",
    };
    const driver = new OracleDriver({
      id: "oracle-filter-validation",
      name: "Oracle Filter Validation",
      type: "oracle",
      host: "127.0.0.1",
      port: 1521,
      serviceName: "FREEPDB1",
      username: "qa",
      password: "qa",
    } as never);
    vi.spyOn(driver, "describeColumns").mockResolvedValue([dateColumn]);
    const query = vi.spyOn(driver, "query").mockResolvedValue({
      columns: [],
      rows: [],
      rowCount: 0,
      executionTimeMs: 1,
    });
    const service = new TableReadService(
      createFakeConnectionManager({
        getConnection: vi.fn(() => ({ id: "oracle-filter-validation" })),
        getDriver: vi.fn(() => driver),
      }),
    );

    await expect(
      service.getPage(
        "oracle-filter-validation",
        "FREEPDB1",
        "ORACLE_TEST_USER",
        "ORACLE_MASTER",
        1,
        25,
        [filter],
      ),
    ).rejects.toThrow(
      "[RapiDB Filter] Column DATE_COL expects a valid Oracle temporal value",
    );
    expect(driver.describeColumns).toHaveBeenCalledOnce();
    expect(query).not.toHaveBeenCalled();
  });
});
