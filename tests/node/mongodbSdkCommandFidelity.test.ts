import { type Document, Long, MongoClient } from "mongodb";
import { describe, expect, it } from "vitest";
import { MongoDBDriver } from "../../src/extension/dbDrivers/mongodb";
import type { QueryExecutionOptions } from "../../src/extension/dbDrivers/types";
import { parseNonSqlWrite } from "../../src/extension/mcp/mcpWriteOperations";
import { startMongoWireFixture } from "../support/mongodbWireFixture";

// The write review shows each MongoDB operation as written. These tests
// capture, with a mock server, the BSON MongoDB's SDK sends: where the SDK
// would change a command's target or send more commands than the one
// shown, RapiDB refuses the statement before review.

type Respond = (command: Document) => Document | undefined;

// The fields the SDK adds to each command, not part of what was written.
function written(command: Document): Document {
  const { lsid: _lsid, $clusterTime: _clusterTime, ...rest } = command;
  return rest;
}

async function withServer<T>(
  run: (port: number, sent: Document[]) => Promise<T>,
  respond: Respond = () => ({ ok: 1 }),
): Promise<T> {
  const sent: Document[] = [];
  const server = await startMongoWireFixture((command) => {
    if (command.listCollections) {
      return {
        ok: 1,
        cursor: { id: Long.ZERO, ns: `${command.$db}.$cmd`, firstBatch: [] },
      };
    }
    sent.push(written(command));
    return respond(command);
  });
  try {
    return await run(server.port, sent);
  } finally {
    await server.close();
  }
}

// What MongoDB's SDK itself sends, without RapiDB.
async function sdkSends(
  call: (client: MongoClient) => Promise<unknown>,
  respond?: Respond,
  uriOptions = "",
): Promise<Document[]> {
  return withServer(async (port, sent) => {
    const client = new MongoClient(
      `mongodb://127.0.0.1:${port}/?directConnection=true${uriOptions}`,
    );
    try {
      await call(client).catch(() => undefined);
    } finally {
      await client.close();
    }
    return sent;
  }, respond);
}

// What RapiDB sends for a statement, on a connection to database "review".
async function rapidbSends(
  statement: string,
  respond?: Respond,
  {
    uriOptions = "",
    queryOptions,
  }: { uriOptions?: string; queryOptions?: QueryExecutionOptions } = {},
): Promise<{ sent: Document[]; error?: unknown }> {
  return withServer(async (port, sent) => {
    const driver = new MongoDBDriver({
      id: "mongo-sdk-fidelity",
      name: "MongoDB SDK fidelity",
      type: "mongodb",
      mongoConnectionMode: "uri",
      connectionUri: `mongodb://127.0.0.1:${port}/review?directConnection=true${uriOptions}`,
    });
    try {
      await driver.connect();
      sent.length = 0;
      try {
        await driver.query(statement, undefined, queryOptions);
        return { sent: [...sent] };
      } catch (error) {
        return { sent: [...sent], error };
      }
    } finally {
      await driver.disconnect().catch(() => undefined);
    }
  }, respond);
}

describe("MongoDB raw commands with fields the SDK sets itself", () => {
  it("the SDK replaces $db and sends txnNumber and $readPreference with its own session", async () => {
    const sent = await sdkSends((client) =>
      client.db("review").command({
        create: "notes",
        $db: "elsewhere",
        txnNumber: 5,
        $readPreference: { mode: "secondary" },
      }),
    );
    expect(sent).toEqual([
      {
        create: "notes",
        $db: "review",
        txnNumber: 5,
        $readPreference: { mode: "secondary" },
      },
    ]);
  });

  it.each([
    'db.runCommand({create: "notes", $db: "elsewhere"})',
    'db.adminCommand({create: "notes", $db: "elsewhere"})',
    'db.getSiblingDB("other").runCommand({create: "notes", $db: "elsewhere"})',
    'db.runCommand({insert: "notes", documents: [{_id: 1}], lsid: {id: BinData(4, "j3x7Xl0rT0+djhorPE1ebw==")}})',
    'db.runCommand({insert: "notes", documents: [{_id: 1}], txnNumber: NumberLong(1)})',
    'db.runCommand({insert: "notes", documents: [{_id: 1}], autocommit: false})',
    'db.runCommand({insert: "notes", documents: [{_id: 1}], startTransaction: true})',
    'db.runCommand({create: "notes", $clusterTime: {clusterTime: Timestamp(1, 1)}})',
    'db.runCommand({create: "notes", $readPreference: {mode: "secondary"}})',
  ])("refuses %s before review, and sends nothing", async (statement) => {
    const refusal = /MongoDB's driver sets .* itself.*Nothing was sent/s;
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(refusal);
    const { sent, error } = await rapidbSends(statement);
    expect(String(error)).toMatch(refusal);
    expect(sent).toEqual([]);
  });

  it("refuses $db in a read-only command too", async () => {
    const { sent, error } = await rapidbSends(
      'db.runCommand({find: "notes", $db: "elsewhere"})',
    );
    expect(String(error)).toMatch(/\$db/);
    expect(sent).toEqual([]);
  });

  it("sends a command to the database getSiblingDB names, as reviewed", async () => {
    const statement = 'db.getSiblingDB("other").runCommand({create: "notes"})';
    expect(parseNonSqlWrite("mongodb", statement)?.operations.items).toEqual([
      'db.getSiblingDB("other").runCommand({"create":"notes"})',
    ]);
    const { sent, error } = await rapidbSends(statement);
    expect(error).toBeUndefined();
    expect(sent).toEqual([{ create: "notes", $db: "other" }]);
  });
});

describe("MongoDB createCollection and createView options", () => {
  it("the SDK's helper takes some options for itself", async () => {
    expect(
      await sdkSends((client) =>
        client
          .db("review")
          .createCollection("reviewed", { create: "sent" } as never),
      ),
    ).toEqual([{ create: "sent", $db: "review" }]);
    expect(
      await sdkSends((client) =>
        client
          .db("review")
          .createCollection("reviewed", { dbName: "elsewhere" } as never),
      ),
    ).toEqual([{ create: "reviewed", dbName: "elsewhere", $db: "elsewhere" }]);
    // Driver settings and null values are left out of the command.
    expect(
      await sdkSends((client) =>
        client.db("review").createCollection("reviewed", {
          w: 1,
          capped: null,
        } as never),
      ),
    ).toEqual([{ create: "reviewed", $db: "review" }]);
  });

  it.each([
    'db.createCollection("reviewed", {create: "sent"})',
    'db.createView("reviewed", "source", [], {create: "sent"})',
  ])("refuses %s, whose create option would replace the name", async (statement) => {
    const refusal = /"create".*collection name.*Nothing was sent/s;
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(refusal);
    const { sent, error } = await rapidbSends(statement);
    expect(String(error)).toMatch(refusal);
    expect(sent).toEqual([]);
  });

  it.each([
    'db.createCollection("reviewed", {$db: "elsewhere"})',
    'db.createView("reviewed", "source", [], {$db: "elsewhere"})',
    'db.createCollection("reviewed", {lsid: {id: 1}})',
  ])("refuses %s, a field the SDK sets itself", (statement) => {
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(
      /MongoDB's driver sets .* itself.*Nothing was sent/s,
    );
  });

  it.each([
    'db.createCollection("reviewed", "capped")',
    'db.createCollection("reviewed", {}, {})',
    'db.createCollection("")',
    "db.createCollection(42)",
  ])("refuses %s, which would not send what it shows", (statement) => {
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(
      /createCollection requires a non-empty collection name and an optional options document/,
    );
  });

  it.each([
    [
      'db.createCollection("reviewed", {capped: true, size: 4096})',
      { create: "reviewed", capped: true, size: 4096, $db: "review" },
    ],
    [
      'db.createCollection("reviewed", {dbName: "elsewhere", w: 1, capped: null})',
      {
        create: "reviewed",
        dbName: "elsewhere",
        w: 1,
        capped: null,
        $db: "review",
      },
    ],
    [
      'db.createCollection("ts", {timeseries: {timeField: "t"}, expireAfterSeconds: 60})',
      {
        create: "ts",
        timeseries: { timeField: "t" },
        expireAfterSeconds: 60,
        $db: "review",
      },
    ],
    [
      'db.createCollection("clustered", {clusteredIndex: {key: {_id: 1}, unique: true}})',
      {
        create: "clustered",
        clusteredIndex: { key: { _id: 1 }, unique: true },
        $db: "review",
      },
    ],
    [
      'db.getSiblingDB("other").createView("v", "source", [{$match: {a: 1}}], {collation: {locale: "fr"}})',
      {
        create: "v",
        viewOn: "source",
        pipeline: [{ $match: { a: 1 } }],
        collation: { locale: "fr" },
        $db: "other",
      },
    ],
  ])("sends %s as one create command with its options as written", async (statement, command) => {
    const { sent, error } = await rapidbSends(statement);
    expect(error).toBeUndefined();
    expect(sent).toEqual([command]);
  });

  it("reports the collection created, by the name reviewed", async () => {
    await withServer(async (port) => {
      const driver = new MongoDBDriver({
        id: "mongo-sdk-fidelity-row",
        name: "MongoDB SDK fidelity row",
        type: "mongodb",
        mongoConnectionMode: "uri",
        connectionUri: `mongodb://127.0.0.1:${port}/review?directConnection=true`,
      });
      try {
        await driver.connect();
        const result = await driver.query(
          'db.createCollection("reviewed", {capped: true, size: 4096})',
        );
        expect(result.error).toBeUndefined();
        expect(result.columns).toEqual(["ok", "name", "type"]);
        expect(Object.values(result.rows[0] ?? {})).toEqual([
          1,
          "reviewed",
          "collection",
        ]);
      } finally {
        await driver.disconnect().catch(() => undefined);
      }
    });
  });

  it("passes on the server's refusal of a create command", async () => {
    const { sent, error } = await rapidbSends(
      'db.createCollection("reviewed", {w: 1})',
      () => ({
        ok: 0,
        code: 40415,
        codeName: "Location40415",
        errmsg: "BSON field 'create.w' is an unknown field.",
      }),
    );
    expect(sent).toEqual([{ create: "reviewed", w: 1, $db: "review" }]);
    expect(String(error)).toMatch(/create\.w/);
  });
});

describe("MongoDB Queryable Encryption collections", () => {
  it("the SDK's createCollection with encryptedFields sends four commands", async () => {
    const sent = await sdkSends((client) =>
      client
        .db("review")
        .createCollection("enc", { encryptedFields: { fields: [] } }),
    );
    expect(
      sent.map((command) => [
        Object.keys(command)[0],
        command.create ?? command.createIndexes,
      ]),
    ).toEqual([
      ["create", "enxcol_.enc.esc"],
      ["create", "enxcol_.enc.ecoc"],
      ["create", "enc"],
      ["createIndexes", "enc"],
    ]);
  });

  it.each([
    'db.createCollection("enc", {encryptedFields: {fields: []}})',
    'db.createView("enc", "source", [], {encryptedFields: {fields: []}})',
  ])("refuses %s before review, and sends nothing", async (statement) => {
    const refusal =
      /encryptedFields.*enxcol_\.<name>\.esc.*__safeContent__.*Nothing was sent.*db\.runCommand\(\{create/s;
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(refusal);
    const { sent, error } = await rapidbSends(statement);
    expect(String(error)).toMatch(refusal);
    expect(sent).toEqual([]);
  });

  it("sends the explicit raw create command alone", async () => {
    const { sent, error } = await rapidbSends(
      'db.runCommand({create: "enc", encryptedFields: {fields: []}})',
    );
    expect(error).toBeUndefined();
    expect(sent).toEqual([
      { create: "enc", encryptedFields: { fields: [] }, $db: "review" },
    ]);
  });

  it("drops only the collection named, even when it is encrypted", async () => {
    const encrypted: Respond = (command) =>
      command.drop ? { ok: 1, ns: "review.enc", nIndexesWas: 1 } : { ok: 1 };
    const { sent, error } = await rapidbSends("db.enc.drop()", encrypted);
    expect(error).toBeUndefined();
    expect(sent).toEqual([{ drop: "enc", $db: "review" }]);
  });
});

describe("MongoDB createIndex options", () => {
  it("the SDK's helper leaves out a commitQuorum of null, and sends other null options", async () => {
    const sent = await sdkSends((client) =>
      client
        .db("review")
        .collection("c")
        .createIndex({ a: 1 }, {
          commitQuorum: null,
          unique: null,
          sparse: null,
        } as never),
    );
    expect(sent).toEqual([
      {
        createIndexes: "c",
        indexes: [{ unique: null, sparse: null, name: "a_1", key: { a: 1 } }],
        $db: "review",
      },
    ]);
  });

  it("sends a null option the SDK keeps as written", async () => {
    const statement = "db.c.createIndex({a: 1}, {unique: null, sparse: null})";
    expect(parseNonSqlWrite("mongodb", statement)?.operations.items).toEqual([
      'db.c.createIndex({"a":1}, {"unique":null,"sparse":null})',
    ]);
    const { sent } = await rapidbSends(statement, () => ({
      ok: 0,
      code: 2,
      codeName: "BadValue",
      errmsg: "The field 'unique' must be a boolean",
    }));
    expect(sent).toEqual([
      {
        createIndexes: "c",
        indexes: [{ unique: null, sparse: null, name: "a_1", key: { a: 1 } }],
        $db: "review",
      },
    ]);
  });

  it("the SDK's helper leaves out options it does not know", async () => {
    const sent = await sdkSends((client) =>
      client
        .db("review")
        .collection("c")
        .createIndex({ a: 1 }, {
          prepareUnique: true,
          dbName: "elsewhere",
          comment: "x",
        } as never),
    );
    expect(sent).toEqual([
      {
        createIndexes: "c",
        indexes: [{ name: "a_1", key: { a: 1 } }],
        $db: "review",
      },
    ]);
  });

  it.each([
    "db.c.createIndex({a: 1}, {prepareUnique: true})",
    'db.c.createIndex({a: 1}, {dbName: "elsewhere"})',
    'db.c.createIndex({a: 1}, {comment: "x"})',
    "db.c.createIndex({a: 1}, {maxTimeMS: 5})",
    "db.c.createIndex({a: 1}, {version: 2})",
    "db.c.createIndex({a: 1}, {name: null})",
    "db.c.createIndex({a: 1}, {commitQuorum: null})",
    'db.c.createIndex({a: 1}, {name: "a_1", unique: true, commitQuorum: null})',
    'db.c.createIndex({a: 1}, {writeConcern: {w: "majority"}})',
  ])("refuses %s before review, and sends nothing", async (statement) => {
    const refusal =
      /createIndex.*options.*Nothing was sent.*db\.runCommand\(\{createIndexes/s;
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(refusal);
    const { sent, error } = await rapidbSends(statement);
    expect(String(error)).toMatch(refusal);
    expect(sent).toEqual([]);
  });

  it.each([
    'db.c.createIndex("a")',
    "db.c.createIndex([['a', 1]])",
    "db.c.createIndex({a: 1}, {}, {})",
    'db.c.createIndex({a: 1}, "a_idx")',
  ])("refuses %s, which would not send what it shows", (statement) => {
    expect(() => parseNonSqlWrite("mongodb", statement)).toThrow(
      /createIndex requires an index key document and an optional options document/,
    );
  });

  it("sends the options it takes as written", async () => {
    const { sent, error } = await rapidbSends(
      'db.c.createIndex({a: 1, b: -1}, {name: "a_b", unique: true, partialFilterExpression: {a: {$gt: 1}}, collation: {locale: "fr"}, commitQuorum: "majority"})',
      () => ({ ok: 1, numIndexesBefore: 1, numIndexesAfter: 2 }),
    );
    expect(error).toBeUndefined();
    expect(sent).toEqual([
      {
        createIndexes: "c",
        indexes: [
          {
            unique: true,
            partialFilterExpression: { a: { $gt: 1 } },
            collation: { locale: "fr" },
            name: "a_b",
            key: { a: 1, b: -1 },
          },
        ],
        commitQuorum: "majority",
        $db: "review",
      },
    ]);
  });
});

describe("MongoDB maxTimeMS written in a statement", () => {
  // With a timeoutMS (RapiDB's query deadline, or the connection's own), the
  // SDK replaces a command's maxTimeMS with the time it has left.
  const cursorReply: Respond = (command) =>
    command.find || command.aggregate
      ? {
          ok: 1,
          cursor: {
            id: Long.ZERO,
            ns: `${command.$db}.${command.find ?? command.aggregate}`,
            firstBatch: [],
          },
        }
      : { ok: 1, n: 1 };

  it("the SDK replaces it when a timeoutMS applies", async () => {
    const sent = await sdkSends(
      (client) =>
        client.db("review").command({ create: "notes", maxTimeMS: 50 }),
      undefined,
      "&timeoutMS=3000",
    );
    expect(sent).toHaveLength(1);
    expect(sent[0]?.maxTimeMS).toBeGreaterThan(50);
  });

  const statements: Array<[string, Document]> = [
    [
      'db.runCommand({insert: "c", documents: [{_id: 1}], maxTimeMS: 50})',
      { insert: "c", documents: [{ _id: 1 }], maxTimeMS: 50 },
    ],
    [
      "db.adminCommand({ping: 1, maxTimeMS: 50})",
      { ping: 1, maxTimeMS: 50, $db: "admin" },
    ],
    [
      'db.createCollection("reviewed", {capped: true, size: 4096, maxTimeMS: 50})',
      { create: "reviewed", capped: true, size: 4096, maxTimeMS: 50 },
    ],
    [
      'db.createView("v", "source", [], {maxTimeMS: 50})',
      { create: "v", viewOn: "source", pipeline: [], maxTimeMS: 50 },
    ],
    [
      'db.c.aggregate([{$match: {}}, {$out: "archive"}], {maxTimeMS: 50})',
      {
        aggregate: "c",
        pipeline: [{ $match: {} }, { $out: "archive" }],
        maxTimeMS: 50,
      },
    ],
    ["db.c.aggregate([], {maxTimeMS: 0})", { aggregate: "c", maxTimeMS: 0 }],
    ["db.c.find({}, {}, {maxTimeMS: 50})", { find: "c", maxTimeMS: 50 }],
    ["db.c.findOne({}, {}, {maxTimeMS: 50})", { find: "c", maxTimeMS: 50 }],
    [
      "db.c.countDocuments({}, {maxTimeMS: 50})",
      { aggregate: "c", maxTimeMS: 50 },
    ],
  ];
  const timeouts: Array<[string, { uriOptions?: string; deadline?: number }]> =
    [
      ["no timeout", {}],
      ["the connection's timeoutMS", { uriOptions: "&timeoutMS=3000" }],
      ["RapiDB's query deadline", { deadline: 60_000 }],
      ["both", { uriOptions: "&timeoutMS=3000", deadline: 60_000 }],
    ];

  describe.each(timeouts)("with %s", (_name, { uriOptions, deadline }) => {
    it.each(
      statements,
    )("sends %s with its maxTimeMS as written", async (statement, command) => {
      const { sent, error } = await rapidbSends(statement, cursorReply, {
        uriOptions,
        queryOptions:
          deadline === undefined
            ? undefined
            : { deadline: Date.now() + deadline },
      });
      expect(error).toBeUndefined();
      expect(sent).toHaveLength(1);
      expect(sent[0]).toMatchObject(command);
    });

    it("sends a read-only command's maxTimeMS as written", async () => {
      const { sent, error } = await rapidbSends(
        'db.runCommand({find: "c", filter: {}, maxTimeMS: 50})',
        cursorReply,
        {
          uriOptions,
          queryOptions: {
            readOnly: true,
            ...(deadline === undefined
              ? {}
              : { deadline: Date.now() + deadline }),
          },
        },
      );
      expect(error).toBeUndefined();
      expect(sent[0]).toMatchObject({ find: "c", maxTimeMS: 50 });
    });
  });

  it.each<[string, { uriOptions?: string; deadline?: number }]>([
    ["the connection's timeoutMS", { uriOptions: "&timeoutMS=300" }],
    ["RapiDB's query deadline", { deadline: 300 }],
  ])("still ends the request at %s", async (_name, {
    uriOptions,
    deadline,
  }) => {
    for (const statement of [
      'db.runCommand({insert: "c", documents: [{_id: 1}], maxTimeMS: 60000})',
      'db.createCollection("reviewed", {maxTimeMS: 60000})',
      "db.c.find({}, {}, {maxTimeMS: 60000})",
      'db.c.aggregate([{$out: "archive"}], {maxTimeMS: 60000})',
    ]) {
      const startedAt = Date.now();
      // The server never answers.
      const { sent, error } = await rapidbSends(statement, () => undefined, {
        uriOptions,
        queryOptions:
          deadline === undefined
            ? undefined
            : { deadline: Date.now() + deadline },
      });
      expect(sent, statement).toHaveLength(1);
      expect(sent[0]?.maxTimeMS, statement).toBe(60000);
      expect(error, statement).toBeInstanceOf(Error);
      expect(Date.now() - startedAt, statement).toBeLessThan(5_000);
    }
  });
});
