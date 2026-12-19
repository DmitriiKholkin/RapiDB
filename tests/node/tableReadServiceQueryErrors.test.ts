import { describe, expect, it, vi } from "vitest";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { OracleDriver } from "../../src/extension/dbDrivers/oracle";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";
import {
  installLoggerSink,
  type LogRecord,
} from "../../src/extension/utils/logger";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";

describe("TableReadService query errors", () => {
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
