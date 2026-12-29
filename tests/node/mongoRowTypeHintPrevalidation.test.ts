import { BSON, type Document } from "mongodb";
import { describe, expect, it, vi } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import { prepareApplyChangesPlan } from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { createFakeConnectionManager } from "../support/fakeConnectionManager";
import { mockStandaloneMongoClient } from "../support/mockStandaloneMongoClient";
import {
  applyChangesTransactional,
  insertTableRow,
} from "../support/tableMutations";

const sampledBinaryColumn: ColumnTypeMeta = {
  name: "payload",
  type: "binData",
  nativeType: "binData",
  category: "binary",
  nullable: true,
  isPrimaryKey: false,
  isForeignKey: false,
  filterable: true,
  filterOperators: [],
  valueSemantics: "plain",
};
const idColumn: ColumnTypeMeta = {
  ...sampledBinaryColumn,
  name: "_id",
  type: "string",
  nativeType: "string",
  category: "text",
  nullable: false,
  isPrimaryKey: true,
};
const primaryKeys = {
  _id: { $rapidbMongoId: { type: "string", value: "row-1" } },
};

function setup() {
  const config = {
    id: "mongo-row-hints",
    name: "Mongo Row Hints",
    type: "mongodb",
  } as const;
  const driver = new MongoDBDriver(config);
  const updateOne = vi
    .fn()
    .mockResolvedValue({ acknowledged: true, matchedCount: 1 });
  Object.assign(driver, {
    connected: true,
    client: mockStandaloneMongoClient({ updateOne }),
  });
  const manager = {
    getDriver: () => driver,
    getConnection: () => config,
  };
  return { manager, updateOne, columns: [idColumn, sampledBinaryColumn] };
}

describe("Mongo edits of objects with number-like keys", () => {
  const ordered = (...entries: Array<[string, unknown]>) => new Map(entries);
  const bytes = (value: unknown) =>
    Buffer.from(BSON.serialize({ value })).toString("hex");

  /** Applies `payload` over the JSON of `shown`, with `stored` on the server. */
  async function edit(stored: unknown, shown: unknown, payload: unknown) {
    const s = setup();
    const row = BSON.serialize({ _id: "row-1", payload: stored });
    let saved: string | undefined;
    s.updateOne.mockImplementation(
      async (filter: Document, { $set }: Document) => {
        const matched = bytes(filter.payload.$eq) === bytes(stored);
        if (matched) saved = bytes($set.payload);
        return { acknowledged: true, matchedCount: matched ? 1 : 0 };
      },
    );
    const cursor = {
      limit: () => cursor,
      async *[Symbol.asyncIterator]() {
        yield row;
      },
    };
    const find = vi.fn(() => cursor);
    Object.assign(s.manager.getDriver(), {
      client: mockStandaloneMongoClient({ updateOne: s.updateOne, find }),
    });
    const result = await applyChangesTransactional(
      s.manager as never,
      "mongo-row-hints",
      "db",
      "",
      "items",
      [
        {
          primaryKeys,
          changes: { payload: JSON.stringify(payload) },
          originalValues: { payload: JSON.stringify(shown) },
          originalTypes: {
            payload: { category: "json" as const, nativeType: "object" },
          },
        },
      ],
      [
        idColumn,
        { ...sampledBinaryColumn, nativeType: "object", category: "json" },
      ],
    );
    return { result, saved, find };
  }

  it.each([
    [
      "an edited, a removed and an added key",
      ordered(["b", 1], ["2024", ordered(["9", 1], ["1", 2])], ["2023", 2]),
      { 2023: 2, 2024: { 1: 2, 9: 1 }, b: 1 },
      { 2023: 5, 2024: { 1: 2, 9: 1 }, c: 3 },
      ordered(["2024", ordered(["9", 1], ["1", 2])], ["2023", 5], ["c", 3]),
    ],
    [
      "a removed array element",
      [ordered(["9", 1], ["1", 2]), ordered(["9", 3], ["1", 4])],
      [
        { 1: 2, 9: 1 },
        { 1: 4, 9: 3 },
      ],
      [{ 1: 4, 9: 3 }],
      [ordered(["9", 3], ["1", 4])],
    ],
  ])("keeps the stored key order: %s", async (_name, stored, shown, edited, expected) => {
    const { result, saved } = await edit(stored, shown, edited);
    expect(result).toMatchObject({ success: true });
    expect(saved).toBe(bytes(expected));
  });

  it("still reports a changed value or a changed order of visible keys", async () => {
    for (const stored of [
      ordered(["2024", 1], ["2023", 3], ["a", 1], ["b", 1]),
      ordered(["2024", 1], ["2023", 2], ["b", 1], ["a", 1]),
    ]) {
      const shown = { 2023: 2, 2024: 1, a: 1, b: 1 };
      const { result, saved } = await edit(stored, shown, { ...shown, a: 5 });
      expect(result).toMatchObject({ success: false, conflictRows: [0] });
      expect(saved).toBeUndefined();
    }
  });

  it("refuses an edit after which the order cannot be told, and reads nothing extra for ordinary objects", async () => {
    const unclear = await edit(
      [ordered(["9", 1], ["1", 2]), { 1: 3, 9: 4 }],
      [
        { 1: 2, 9: 1 },
        { 1: 3, 9: 4 },
      ],
      [{ 1: 8, 9: 4 }],
    );
    expect(unclear.result).toMatchObject({
      success: false,
      changesPossible: false,
      error: expect.stringMatching(/cannot tell which order/),
    });
    expect(unclear.saved).toBeUndefined();

    const ordinary = await edit({ b: 1, a: 3 }, { b: 1, a: 2 }, { b: 2, a: 2 });
    expect(ordinary.result).toMatchObject({ conflictRows: [0] });
    expect(ordinary.find).not.toHaveBeenCalled();
  });
});

describe("AUD-028 Mongo per-row type hints during prevalidation", () => {
  it("accepts a non-hex string for a row whose field is a plain string", async () => {
    const s = setup();
    const updates = [
      {
        primaryKeys,
        changes: { payload: "0xnothex" },
        originalTypes: {
          payload: { category: "text" as const, nativeType: "string" },
        },
      },
    ];
    expect(
      prepareApplyChangesPlan(
        s.manager as never,
        "mongo-row-hints",
        "db",
        "",
        "items",
        updates,
        s.columns,
      ),
    ).toMatchObject({ executable: true });

    const result = await applyChangesTransactional(
      s.manager as never,
      "mongo-row-hints",
      "db",
      "",
      "items",
      updates,
      s.columns,
    );
    expect(result).toMatchObject({ success: true });
    expect(s.updateOne).toHaveBeenCalledOnce();
    expect(JSON.stringify(s.updateOne.mock.calls[0])).toContain(
      '"payload":"0xnothex"',
    );
  });

  it("still rejects malformed hex for rows without a string hint", () => {
    const s = setup();
    for (const originalTypes of [
      undefined,
      { payload: { category: "binary" as const, nativeType: "binData" } },
      { payload: { category: "other" as const, nativeType: "null" } },
    ]) {
      expect(
        prepareApplyChangesPlan(
          s.manager as never,
          "mongo-row-hints",
          "db",
          "",
          "items",
          [{ primaryKeys, changes: { payload: "0xnothex" }, originalTypes }],
          s.columns,
        ),
      ).toMatchObject({
        executable: false,
        result: {
          success: false,
          rowOutcomes: [
            {
              rowIndex: 0,
              status: "prevalidation_failed",
              columns: ["payload"],
            },
          ],
        },
      });
    }
    expect(s.updateOne).not.toHaveBeenCalled();
  });

  function prepare(
    s: ReturnType<typeof setup>,
    update: Record<string, unknown>,
    columns = s.columns,
  ) {
    return prepareApplyChangesPlan(
      s.manager as never,
      "mongo-row-hints",
      "db",
      "",
      "items",
      [{ primaryKeys, ...update } as never],
      columns,
    );
  }

  const prevalidationFailed = {
    executable: false,
    result: {
      success: false,
      rowOutcomes: [
        { rowIndex: 0, status: "prevalidation_failed", columns: ["payload"] },
      ],
    },
  };

  it("rejects malformed hex when the sample is a string but the row hint is binData", () => {
    const s = setup();
    const stringColumn: ColumnTypeMeta = {
      ...sampledBinaryColumn,
      type: "string",
      nativeType: "string",
      category: "text",
    };
    expect(
      prepare(
        s,
        {
          changes: { payload: "0xnothex" },
          originalValues: { payload: "0x00" },
          originalTypes: {
            payload: { category: "binary", nativeType: "binData" },
          },
        },
        [idColumn, stringColumn],
      ),
    ).toMatchObject(prevalidationFailed);
    expect(s.updateOne).not.toHaveBeenCalled();
  });

  it("does not let extra hint keys lift read-only or DBPointer protection", () => {
    const s = setup();
    const readOnlyPointer: ColumnTypeMeta = {
      ...sampledBinaryColumn,
      type: "dbPointer",
      nativeType: "dbPointer",
      category: "other",
      isReadOnly: true,
    };
    expect(
      prepare(
        s,
        {
          changes: { payload: "plain" },
          originalTypes: {
            payload: {
              category: "text",
              nativeType: "string",
              isReadOnly: false,
            },
          },
        },
        [idColumn, readOnlyPointer],
      ),
    ).toMatchObject(prevalidationFailed);

    const stringColumn: ColumnTypeMeta = {
      ...sampledBinaryColumn,
      type: "string",
      nativeType: "string",
      category: "text",
    };
    expect(
      prepare(
        s,
        {
          changes: { payload: "plain" },
          originalTypes: {
            payload: { category: "other", nativeType: "dbPointer" },
          },
        },
        [idColumn, stringColumn],
      ),
    ).toMatchObject(prevalidationFailed);
    expect(s.updateOne).not.toHaveBeenCalled();
  });

  it("refuses Extended JSON wrapper keys in nested JSON edits and Add Row before writing", async () => {
    const s = setup();
    const insertOne = vi.fn();
    const insertDriver = new MongoDBDriver({
      id: "mongo-row-hints",
      name: "Mongo Row Hints",
      type: "mongodb",
    });
    Object.assign(insertDriver, {
      connected: true,
      client: mockStandaloneMongoClient({ insertOne }),
    });
    const profileColumn: ColumnTypeMeta = {
      ...sampledBinaryColumn,
      name: "profile",
      type: "object",
      nativeType: "object",
      category: "json",
    };
    const columns = [idColumn, profileColumn];
    const typed =
      '{"name":"Ann","tags":[{"big":{"$numberLong":"9007199254740993"}}]}';
    const plan = prepareApplyChangesPlan(
      s.manager as never,
      "mongo-row-hints",
      "db",
      "",
      "items",
      [{ primaryKeys, changes: { profile: typed } }],
      columns,
    );
    expect(plan).toMatchObject({
      executable: false,
      result: {
        rowOutcomes: [{ status: "prevalidation_failed", columns: ["profile"] }],
      },
    });
    expect(JSON.stringify(plan)).toMatch(/\$numberLong.*Query Editor/);

    const service = new TableMutationService(
      createFakeConnectionManager({
        getDriver: () => insertDriver,
        getConnection: () => ({ id: "mongo-row-hints", type: "mongodb" }),
      }),
      { getColumns: async () => columns },
    );
    await expect(
      insertTableRow(service, "mongo-row-hints", "db", "", "items", {
        profile: '{"when":{"$date":"2020-01-01T00:00:00Z"}}',
      }),
    ).rejects.toThrow(/"\$date".*Query Editor/);
    expect(insertOne).not.toHaveBeenCalled();

    const plain = '{"name":"Ann","price":"$5","nested":{"$custom":1}}';
    await applyChangesTransactional(
      s.manager as never,
      "mongo-row-hints",
      "db",
      "",
      "items",
      [{ primaryKeys, changes: { profile: plain } }],
      columns,
    );
    expect(s.updateOne.mock.calls[0][1]).toEqual({
      $set: { profile: JSON.parse(plain) },
    });
  });

  it("applies a string-hinted edit that carries originalValues", async () => {
    const s = setup();
    const updates = [
      {
        primaryKeys,
        changes: { payload: "0xnothex" },
        originalValues: { payload: "old text" },
        originalTypes: {
          payload: { category: "text" as const, nativeType: "string" },
        },
      },
    ];
    expect(prepare(s, updates[0])).toMatchObject({ executable: true });
    const result = await applyChangesTransactional(
      s.manager as never,
      "mongo-row-hints",
      "db",
      "",
      "items",
      updates,
      s.columns,
    );
    expect(result).toMatchObject({ success: true });
    expect(s.updateOne).toHaveBeenCalledOnce();
    const [filter, update] = s.updateOne.mock.calls[0];
    expect(JSON.stringify(filter)).toContain('"old text"');
    expect(JSON.stringify(update)).toContain('"payload":"0xnothex"');
  });
});
