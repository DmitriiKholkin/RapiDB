import { describe, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import type {
  ColumnTypeMeta,
  FilterExpression,
} from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";

function column(
  name: string,
  overrides: Partial<ColumnTypeMeta> = {},
): ColumnTypeMeta {
  return {
    name,
    type: "text",
    nativeType: "text",
    category: "text",
    nullable: false,
    isPrimaryKey: name === "key",
    isForeignKey: false,
    filterable: true,
    filterOperators: ["like", "eq", "neq", "in"],
    valueSemantics: "plain",
    ...overrides,
  };
}

// Redis-like: the value column's operators come from the sampled values.
const fixed = [
  column("key"),
  column("ttl", { category: "integer", filterOperators: ["eq", "gt"] }),
];
const sampled = [
  ...fixed,
  column("value", {
    category: "integer",
    nativeType: "string",
    filterOperators: ["eq", "gt", "in"],
    redisValue: true,
  }),
];
const unsampled = [
  ...fixed,
  column("value", {
    nullable: true,
    filterOperators: ["like"],
    redisValue: true,
  }),
];

function setup(withoutSamples = true) {
  const driver = {
    describeColumns: vi.fn(async () => sampled),
    ...(withoutSamples
      ? { describeColumnsWithoutSamples: vi.fn(async () => unsampled) }
      : {}),
    readTablePage: vi.fn(async () => ({
      columns: sampled,
      rows: [],
      totalCount: 0,
    })),
  };
  const service = new TableReadService({
    getDriver: () => driver,
    getConnection: () => ({ id: "c", type: "redis" }),
  } as unknown as ConnectionManager);
  const page = (filters: FilterExpression[]) =>
    service.getPage("c", "db0", "", "t", 1, 10, filters);
  return { driver, service, page };
}

describe("TableReadService samples values only for filters that need them", () => {
  it("validates key and TTL filters without reading values", async () => {
    const { driver, page } = setup();
    await page([{ column: "key", operator: "eq", value: "k" }]);
    await page([{ column: "ttl", operator: "eq", value: "1" }]);
    expect(driver.describeColumns).not.toHaveBeenCalled();
    expect(driver.describeColumnsWithoutSamples).toHaveBeenCalledOnce();
    expect(driver.readTablePage).toHaveBeenCalledTimes(2);
  });

  it("samples values for a filter on the value column, with its own operators", async () => {
    const { driver, page } = setup();
    await page([{ column: "value", operator: "gt", value: "1" }]);
    expect(driver.describeColumns).toHaveBeenCalledOnce();
    await expect(
      page([{ column: "value", operator: "like", value: "1" }]),
    ).rejects.toThrow(/does not support like/);
    expect(driver.describeColumns).toHaveBeenCalledOnce();
  });

  it("uses columns already sampled, and samples after an unsampled read", async () => {
    const { driver, service, page } = setup();
    await page([{ column: "key", operator: "eq", value: "k" }]);
    expect(await service.getColumns("c", "db0", "", "t")).toBe(sampled);
    expect(driver.describeColumns).toHaveBeenCalledOnce();
    await page([{ column: "key", operator: "like", value: "k" }]);
    expect(driver.describeColumnsWithoutSamples).toHaveBeenCalledOnce();
    expect(driver.describeColumns).toHaveBeenCalledOnce();
  });

  it("forgets unsampled columns with the connection's cache", async () => {
    const { driver, service, page } = setup();
    await page([{ column: "key", operator: "eq", value: "k" }]);
    service.clearForConnection("c");
    await page([{ column: "key", operator: "eq", value: "k" }]);
    expect(driver.describeColumnsWithoutSamples).toHaveBeenCalledTimes(2);
  });

  it("describes a driver without the unsampled read once, as before", async () => {
    const { driver, service, page } = setup(false);
    await page([{ column: "key", operator: "eq", value: "k" }]);
    expect(driver.describeColumns).toHaveBeenCalledExactlyOnceWith(
      "db0",
      "",
      "t",
    );
    await service.getColumns("c", "db0", "", "t");
    await page([{ column: "value", operator: "gt", value: "1" }]);
    expect(driver.describeColumns).toHaveBeenCalledOnce();
  });

  it("refuses the same filters with and without sampled values", async () => {
    for (const filter of [
      { column: "key", operator: "gt", value: "k" },
      { column: "missing", operator: "eq", value: "k" },
      { column: "ttl", operator: "like", value: "1" },
    ] as FilterExpression[]) {
      const errors = [];
      for (const withoutSamples of [true, false]) {
        const { page } = setup(withoutSamples);
        errors.push(
          await page([filter]).catch((error: Error) => error.message),
        );
      }
      expect(errors[0]).toBe(errors[1]);
      expect(errors[0]).toMatch(/RapiDB Filter/);
    }
  });
});
