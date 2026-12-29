import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { MSSQLDriver } from "../../src/extension/dbDrivers/mssql";
import { MySQLDriver } from "../../src/extension/dbDrivers/mysql";
import { PostgresDriver } from "../../src/extension/dbDrivers/postgres";
import { SQLiteDriver } from "../../src/extension/dbDrivers/sqlite";
import { SQLiteCoreDriver } from "../../src/extension/dbDrivers/sqliteCore";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { TableReadService } from "../../src/extension/table/tableReadService";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import type {
  FilterExpression,
  FilterOperator,
} from "../../src/shared/tableTypes";

const floatColumn: ColumnTypeMeta = {
  name: "col_real",
  type: "real",
  nativeType: "real",
  category: "float",
  nullable: true,
  isPrimaryKey: false,
  isForeignKey: false,
  filterable: true,
  filterOperators: [
    "eq",
    "neq",
    "gt",
    "gte",
    "lt",
    "lte",
    "between",
    "in",
    "is_null",
    "is_not_null",
  ],
  valueSemantics: "plain",
};

describe("float filters", () => {
  const connection = { id: "f", name: "f", host: "h", username: "u" };
  const drivers = {
    pg: new PostgresDriver({ ...connection, type: "pg" } as ConnectionConfig),
    mysql: new MySQLDriver({
      ...connection,
      type: "mysql",
    } as ConnectionConfig),
    mssql: new MSSQLDriver({
      ...connection,
      type: "mssql",
    } as ConnectionConfig),
  };
  const singleTypes = { pg: "real", mysql: "float", mssql: "real" };
  const doubleTypes = {
    pg: "double precision",
    mysql: "double",
    mssql: "float",
  };
  const engines = ["pg", "mysql", "mssql"] as const;

  function matching(
    engine: (typeof engines)[number],
    nativeType: string,
    stored: readonly number[],
    operator: FilterOperator,
    value: string | [string, string],
  ): number[] {
    const condition = drivers[engine].buildFilterCondition(
      { ...floatColumn, name: "v", type: nativeType, nativeType },
      operator,
      value,
      1,
    );
    if (!condition) throw new Error("no filter");
    const database = new DatabaseSync(":memory:");
    try {
      database.function("single", (operand) => Math.fround(Number(operand)));
      database.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v REAL)");
      const insert = database.prepare("INSERT INTO t (v) VALUES (?)");
      for (const entry of stored) insert.run(entry);
      return database
        .prepare(
          `SELECT v FROM t WHERE ${condition.sql
            .replaceAll("::double precision", "")
            .replaceAll("CAST(? AS real)", "single(?)")
            .replace(/\$\d+/g, "?")} ORDER BY id`,
        )
        .all(...(condition.params as number[]))
        .map((row) => row.v as number);
    } finally {
      database.close();
    }
  }

  it.each(engines)("compares %s doubles exactly", (engine) => {
    const stored = [1735430000, 1735430001, 0.3, 0.1 + 0.2, 1e-7, -0];
    const match = (operator: FilterOperator, value: string) =>
      matching(engine, doubleTypes[engine], stored, operator, value);

    expect(match("eq", "1735430000")).toEqual([1735430000]);
    expect(match("eq", "0.3")).toEqual([0.3]);
    expect(match("eq", "3e-1")).toEqual([0.3]);
    expect(match("eq", "0")).toEqual([-0]);
    expect(match("neq", "1735430000")).toEqual(stored.slice(1));
  });

  it.each(
    engines,
  )("compares a %s single-precision column in single precision with every operator", (engine) => {
    const shown = Math.fround(19.99);
    const stored = [Math.fround(19.98), shown, Math.fround(20)];
    const match = (
      operator: FilterOperator,
      value: string | [string, string] = "19.99",
    ) => matching(engine, singleTypes[engine], stored, operator, value);

    expect(match("eq")).toEqual([shown]);
    expect(match("in", "19.99, 5")).toEqual([shown]);
    expect(match("between", ["19.99", "19.99"])).toEqual([shown]);
    expect(match("neq")).toEqual([stored[0], stored[2]]);
    expect(match("gt")).toEqual([stored[2]]);
    expect(match("gte")).toEqual([shown, stored[2]]);
    expect(match("lt")).toEqual([stored[0]]);
    expect(match("lte")).toEqual([stored[0], shown]);
    expect(match("lt", "1e39")).toEqual(stored);
  });

  it("finds a MySQL FLOAT by the six digits the server shows", () => {
    // Shown as 1234560, 1234570, 1234570 and 1234580: a tie rounds to even.
    const stored = [1234565, 1234567.75, 1234574, 1234575];
    const match = (
      operator: FilterOperator,
      value: string,
      nativeType = "float",
    ) => matching("mysql", nativeType, stored, operator, value);

    expect(match("eq", "1234570")).toEqual([1234567.75, 1234574]);
    expect(match("in", "1234560, 1234580")).toEqual([1234565, 1234575]);
    expect(match("neq", "1234570")).toEqual([1234565, 1234575]);
    expect(match("gt", "1234570")).toEqual([1234575]);
    expect(match("lt", "1234570")).toEqual([1234565]);
    expect(match("eq", "1234567.75")).toEqual([1234567.75]);
    // FLOAT(M,D) shows its decimals, so nothing is rounded away.
    expect(match("eq", "1234570", "float(9,2)")).toEqual([]);
  });

  it("matches SQLite REAL eq and neq only against values stored as numbers", async () => {
    const config = {
      id: "float-filter-sqlite-stored-types",
      name: "Float Filter SQLite stored types",
      type: "sqlite" as const,
      filePath: ":memory:",
    };
    const driver = new SQLiteCoreDriver(config);
    await driver.connect();
    try {
      await driver.query("CREATE TABLE t (id INTEGER PRIMARY KEY, r REAL)");
      await driver.query(
        "INSERT INTO t VALUES (1, 0), (2, 'abc'), (3, '1.5abc'), (4, x'3130'), (5, 1.5), (6, 10), (7, NULL), (8, 0.1 + 0.2), (9, 0.3)",
      );
      const service = new TableReadService({
        getConnection: () => config,
        getDriver: () => driver,
      } as never);
      const ids = async (operator: FilterOperator, value: string) =>
        (
          await service.getPage(
            config.id,
            "",
            "main",
            "t",
            1,
            20,
            [{ column: "r", operator, value } as FilterExpression],
            { column: "id", direction: "asc" },
          )
        ).rows.map((row) => row.id);

      expect(await ids("eq", "0")).toEqual([1]);
      expect(await ids("eq", "1.5")).toEqual([5]);
      expect(await ids("eq", "10")).toEqual([6]);
      expect(await ids("eq", "0.3")).toEqual([9]);
      expect(await ids("neq", "0")).toEqual([2, 3, 4, 5, 6, 8, 9]);
    } finally {
      await driver.disconnect();
    }
  });

  it("uses direct equality for SQLite REAL Infinity filters", () => {
    const driver = new SQLiteDriver({
      id: "float-filter-sqlite-infinity",
      name: "Float Filter SQLite Infinity",
      type: "sqlite",
      filePath: ":memory:",
    } as ConnectionConfig);

    const condition = driver.buildFilterCondition(
      floatColumn,
      "eq",
      "Infinity",
      1,
    );

    expect(condition).toEqual({
      sql: '"col_real" = ?',
      params: [Number.POSITIVE_INFINITY],
    });
  });
});
