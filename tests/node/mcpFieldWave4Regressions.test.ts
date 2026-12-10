import { describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import { isRequestRefusal } from "../../src/extension/dbDrivers/requestRefusal";
import {
  type ColumnTypeMeta,
  type FilterExpression,
  resolveFilterOperators,
} from "../../src/extension/dbDrivers/types";
import { callsSqlRoutine } from "../../src/extension/utils/readOnlyGuards";
import type { TypeCategory } from "../../src/shared/tableTypes";

function column(
  name: string,
  nativeType: string,
  category: TypeCategory,
  extra: Partial<ColumnTypeMeta> = {},
): ColumnTypeMeta {
  return {
    name,
    type: nativeType,
    nativeType,
    category,
    nullable: true,
    isPrimaryKey: false,
    isForeignKey: false,
    filterable: true,
    valueSemantics: "plain",
    filterOperators: resolveFilterOperators(category, {
      filterable: true,
      nullable: true,
    }),
    ...extra,
  };
}

function refusal(run: () => unknown): string {
  try {
    run();
  } catch (error) {
    expect(isRequestRefusal(error)).toBe(true);
    return (error as Error).message;
  }
  throw new Error("expected a refusal");
}

const config = (type: string): never =>
  ({ id: `${type}-1`, name: type, type }) as never;

describe("typed filter operands are refused before sending (findings 2 and 6)", () => {
  it("refuses a MongoDB operand of another type on a number or ObjectId field, and says how to quote a string", () => {
    const mongo = new MongoDBDriver(config("mongodb"));
    const criteria = (filter: FilterExpression, meta: ColumnTypeMeta) =>
      (
        mongo as unknown as {
          buildMongoFilterCriteria(
            filters: FilterExpression[],
            columns: ColumnTypeMeta[],
          ): Record<string, unknown>;
        }
      ).buildMongoFilterCriteria([filter], [meta]);
    const customerNo = column("customerNo", "int", "integer");
    expect(
      refusal(() =>
        criteria(
          { column: "customerNo", operator: "eq", value: "abc" },
          customerNo,
        ),
      ),
    ).toBe(
      '[RapiDB Filter] Column customerNo cannot compare "abc" with eq: it expects a number, such as 42 or -1.5. To compare with a string stored in this field, quote it: "\\"abc\\"".',
    );
    expect(
      refusal(() =>
        criteria(
          { column: "_id", operator: "eq", value: "zzz" },
          column("_id", "objectId", "text"),
        ),
      ),
    ).toContain("it expects an ObjectId as 24 hexadecimal digits");
    expect(
      refusal(() =>
        criteria(
          { column: "customerNo", operator: "between", value: ["12", "10"] },
          customerNo,
        ),
      ),
    ).toContain("between needs the lower bound first");
    expect(
      criteria(
        { column: "customerNo", operator: "eq", value: '"abc"' },
        customerNo,
      ),
    ).toBeDefined();
    expect(
      criteria(
        { column: "customerNo", operator: "gt", value: "10" },
        customerNo,
      ),
    ).toBeDefined();
    expect(
      criteria(
        { column: "customerNo", operator: "eq", value: "abc" },
        column("customerNo", "int", "integer", { mongoMixedNumericText: true }),
      ),
    ).toBeDefined();
  });
});

describe("execute_write's read refusal and run_query's wording (findings 4 and 5)", () => {
  it("does not take the column list of a CTE for a routine call", () => {
    for (const dialect of ["sqlite", "postgresql", "mysql"] as const) {
      for (const text of [
        "WITH qa3_read(value) AS (SELECT 1) SELECT value FROM qa3_read",
        "with recursive n(i) as (select 1 union all select i + 1 from n where i < 3) select i from n",
        "WITH a(x, y) AS (SELECT 1, 2), b(z) AS (SELECT x FROM a) SELECT z FROM b",
        "SELECT * FROM (WITH a(x) AS (SELECT 1) SELECT x FROM a) t",
      ]) {
        expect(callsSqlRoutine(text, dialect), `${dialect}: ${text}`).toBe(
          false,
        );
      }
    }
    expect(
      callsSqlRoutine(
        "WITH m(x) AS MATERIALIZED (SELECT 1), n(y) AS NOT MATERIALIZED (SELECT 2) SELECT x, y FROM m, n",
        "postgresql",
      ),
    ).toBe(false);
    for (const [text, dialect] of [
      ["WITH a(x) AS (SELECT bump()) SELECT x FROM a", "postgresql"],
      ["WITH a(x) AS (SELECT 1) SELECT bump(x) FROM a", "postgresql"],
      [
        "WITH a(x) AS (SELECT 1), b(y) AS (SELECT s.f(x) FROM a) SELECT y FROM b",
        "mysql",
      ],
      ["WITH a AS (SELECT 1) SELECT * FROM a, f(1) AS (x int)", "postgresql"],
      ["SELECT * FROM t, f(1) AS (x int)", "postgresql"],
      ["WITH a(f(x)) AS (SELECT 1) SELECT 1", "sqlite"],
      ["WITH a(x) AS (SELECT 1) SELECT 1 FROM a WHERE g(x)", "sqlite"],
    ] as const) {
      expect(callsSqlRoutine(text, dialect), `${dialect}: ${text}`).toBe(true);
    }
  });
});
