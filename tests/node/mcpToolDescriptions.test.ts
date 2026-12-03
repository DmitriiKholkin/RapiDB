import { Client, InMemoryTransport } from "@modelcontextprotocol/client";
import { describe, expect, it } from "vitest";
import { createRapiDbMcpServer } from "../../src/extension/mcp/mcpServer";
import type { McpToolService } from "../../src/extension/mcp/mcpTools";

// What an agent reads when it picks a tool: the descriptions as clients get them.
async function listRegisteredTools() {
  const [clientTransport, serverTransport] =
    InMemoryTransport.createLinkedPair();
  const server = createRapiDbMcpServer({} as McpToolService, "0.0.0-test");
  const client = new Client({ name: "tool-descriptions", version: "1.0.0" });
  await server.connect(serverTransport);
  await client.connect(clientTransport);
  try {
    const { tools } = await client.listTools();
    return new Map(tools.map((tool) => [tool.name, tool]));
  } finally {
    await client.close();
    await server.close();
  }
}

// The per-engine line of a description: "- <engine>: …".
function engineLine(description: string, engine: string): string {
  return (
    description.split("\n").find((line) => line.startsWith(`- ${engine}: `)) ??
    ""
  );
}

describe("MCP tool descriptions", () => {
  it("gives the navigation order from list_connections on", async () => {
    const tools = await listRegisteredTools();

    const description = tools.get("list_connections")?.description ?? "";
    expect(description).toContain("Call it first");
    expect(description).toContain(
      "connected is only the editor's state; MCP opens connections as needed, even when connected is false.",
    );
    expect(description).toContain(
      "list_databases, list_schemas, list_objects and describe_table",
    );
  });

  it("says how the list tools page and filter, and what the driver's own limit leaves out", async () => {
    const tools = await listRegisteredTools();

    const paging = (entries: string, filters: string) =>
      `The answer has totalCount (the ${entries} that match), offset, hasMore, and nextOffset when hasMore. Each answer stays under 48 KiB: a list that does not fit returns the leading ${entries}, says so in truncationReasons, and continues at nextOffset; pass it as offset with the same ${filters} to read the rest if the list has not changed.`;
    const listObjects = tools.get("list_objects");
    expect(listObjects?.description).toContain(
      "sorted by type, then name; on Redis the tables RapiDB lists for the whole keyspace (__rapidb:all-keys and the like) come first. Only the object types the engine supports are listed.",
    );
    expect(listObjects?.description).toContain(
      "On a schema with many objects, narrow the list with nameContains and type.",
    );
    expect(listObjects?.description).toContain(
      paging("objects", "nameContains and type"),
    );
    expect(listObjects?.description).toContain(
      "The filters and paging work on the list the driver returned: on Redis the objects are key prefixes, taken only from the first 5,000 keys scanned, so on a larger keyspace prefixes can be missing that no offset or nameContains reaches; truncationReasons then says so.",
    );
    const objectsInput = listObjects?.inputSchema as {
      properties: Record<string, { description?: string; enum?: string[] }>;
    };
    // The schema's enum is every engine's; the connection may list fewer.
    expect(objectsInput.properties.type?.description).toContain(
      "A value outside this list fails input validation; a listed type the connection does not have is refused with the connection's own types.",
    );
    expect(objectsInput.properties.type?.enum).toEqual([
      "table",
      "view",
      "materializedView",
      "function",
      "procedure",
      "sequence",
      "type",
    ]);
    for (const [name, entries] of [
      ["list_databases", "databases"],
      ["list_schemas", "schemas"],
    ] as const) {
      expect(tools.get(name)?.description).toContain(
        paging(entries, "nameContains"),
      );
    }
    for (const name of ["list_databases", "list_schemas", "list_objects"]) {
      const input = tools.get(name)?.inputSchema as {
        properties: Record<string, { description?: string }>;
      };
      expect(input.properties.nameContains?.description).toBe(
        "Keep only the names that contain this text, ignoring case (also outside ASCII). Literal characters: %, _ and * are not wildcards. At most 256 UTF-16 code units (an emoji is two).",
      );
      expect(input.properties.offset?.description).toBe(
        "Entries to skip before the first one returned. Default 0. Pass nextOffset with the same filters to continue if the list has not changed.",
      );
    }
    expect(
      Object.keys(
        (
          tools.get("list_connections")?.inputSchema as {
            properties?: Record<string, unknown>;
          }
        ).properties ?? {},
      ),
    ).toEqual([]);
  });

  it("says how read_table pages, and that DynamoDB keeps where a read ended", async () => {
    const tools = await listRegisteredTools();

    const description = tools.get("read_table")?.description ?? "";
    expect(description).toContain(
      "Paging: pass nextOffset as offset with the same pageSize, filters and sort; after a page cut for size, never the next page number.",
    );
    expect(description).toContain(
      "Without includeTotalCount a full page reports hasMore true, so the last page can too; with it the count decides hasMore",
    );
    expect(description).toContain(
      "totalCount counts all rows matching the filters before pagination.",
    );
    expect(description).toContain("totalCount is 12 and rowCount is 2.");
    expect(description).toContain(
      "SQL reads add primary-key tie-breakers; a note says when uniqueness is not confirmed",
    );
    expect(engineLine(description, "DynamoDB")).toContain(
      "A cursor-backed read keeps where it ended: a page past that end is empty with hasMore false until the page before it is read again, RapiDB writes to the table, or a reconnect.",
    );
    // The schema's page maximum alone does not say that the row offset is
    // bounded too.
    const input = tools.get("read_table")?.inputSchema as {
      properties: Record<string, { description?: string }>;
    };
    expect(input.properties.page?.description).toBe(
      "1-based page number. Default 1. Not with offset. (page - 1) × pageSize can be at most 9007199254738991.",
    );
    expect(engineLine(description, "DynamoDB")).toContain(
      "A note marks a totalCount kept from an earlier read; hasMore ignores it.",
    );
  });
  it("describes like as literal matching, with % and _ not wildcards", async () => {
    const tools = await listRegisteredTools();
    const description = tools.get("read_table")?.description ?? "";

    expect(description).toContain(
      "like matches the value as literal text anywhere (%, _ and * are not wildcards; for a prefix use run_query with LIKE 'x%' where it exists)",
    );
    expect(engineLine(description, "DynamoDB")).toContain(
      "like on list and set columns matches a whole element, ilike the same ignoring case",
    );
    expect(engineLine(description, "PostgreSQL")).toContain(
      "On range columns like tests whether the range contains the value.",
    );
    expect(JSON.stringify(tools.get("read_table")?.inputSchema)).toContain(
      "treat whitespace-only text as empty and reject it",
    );
  });
  it("gives DynamoDB callers a concrete bare PutItem request", async () => {
    const tools = await listRegisteredTools();
    expect(tools.get("execute_write")?.description).toContain(
      '{"TableName":"People","Item":{"id":{"S":"123"}}}',
    );
  });

  it("lists the operators by kind of column and how each engine compares text", async () => {
    const tools = await listRegisteredTools();
    const schema = JSON.stringify(tools.get("read_table")?.inputSchema);
    const description = tools.get("read_table")?.description ?? "";

    expect(schema).toContain(
      "text, uuid and enum take like, eq, neq and in; json, array and other take like;",
    );
    // SQLite offers them on a rowid alias, which describe_table reports as
    // nullable: false.
    expect(schema).toContain(
      "is_null and is_not_null need a column not declared NOT NULL (on SQLite also a rowid alias); ilike is offered only on some DynamoDB list and set columns.",
    );
    // A refused operator names the allowed ones: said once, in the description.
    expect(description).toContain(
      "a refused operator names the operators the column allows.",
    );
    expect(schema).not.toContain("names the ones its column allows");
    expect(schema).not.toContain("names the operators its column allows");
    expect(engineLine(description, "SQLite")).toContain(
      "eq, neq and in compare text that is not a number (or date) with the stored text (a note says so).",
    );
    expect(engineLine(description, "Oracle")).toContain(
      'NUMBER values the driver gives without decimals come back as JSON numbers, others as exact decimal text (NUMBER(18,2) gives 12 as "12.00");',
    );
    expect(description).toContain(
      "eq and neq compare whole values as the database's = does",
    );
    expect(engineLine(description, "PostgreSQL")).toContain(
      "like ignores case; eq is exact.",
    );
    expect(engineLine(description, "Oracle")).toContain(
      "like ignores case; eq is exact. CLOB and NCLOB take eq and neq, not like;",
    );
    expect(engineLine(description, "SQL Server")).toContain(
      "like and eq follow the collation (usually case and trailing spaces do not count). bit takes eq and neq; text, ntext and xml take only like.",
    );
    expect(engineLine(description, "MySQL/MariaDB")).toContain(
      "like, eq and in follow the column's collation",
    );
    expect(engineLine(description, "SQLite")).toContain(
      "like ignores ASCII case; eq is exact.",
    );
    expect(engineLine(description, "MongoDB")).toContain(
      "neq also matches null or missing fields.",
    );
    expect(engineLine(description, "Elasticsearch")).toContain(
      "Text eq, neq and in apply to _id, matched exactly; _source cannot be sorted.",
    );
  });
  it("says where a long value can be read in parts, in UTF-16 code units, and what sampled columns sort and filter on", async () => {
    const tools = await listRegisteredTools();

    const readTable = tools.get("read_table");
    expect(readTable?.description).toContain(
      'Values longer than 500 UTF-16 code units (most characters are one, an emoji two) are cut with a "…[truncated: N UTF-16 code units in total]" marker; read one in parts with valueOffset, that column alone in columns and a filter that matches one row (eq on its key).',
    );
    expect(engineLine(readTable?.description ?? "", "MongoDB")).toContain(
      "columns come from a sample of documents: filters and sort take names describe_table shows; a column not in the sample returns null.",
    );
    expect(engineLine(readTable?.description ?? "", "MongoDB")).toContain(
      "A page holds at most 8 MiB of documents; a document over 2 MiB needs run_query with $substrCP.",
    );
    expect(JSON.stringify(readTable?.inputSchema)).toContain(
      "On MongoDB and DynamoDB a name not in the sampled column list is not refused: rows without that field return null.",
    );
    expect(tools.get("run_query")?.description).toContain(
      "Values longer than 500 UTF-16 code units are cut and marked: read a stored value in parts with read_table and valueOffset, or select a part (SUBSTRING on PostgreSQL, MySQL and SQLite; $substrCP on MongoDB, counting code points: 250 are never cut; GETRANGE or LRANGE on Redis); a computed value on Elasticsearch or DynamoDB stays cut.",
    );
  });
  it("takes valueOffset as a whole number from 0, apart from the row offset", async () => {
    const tools = await listRegisteredTools();

    const input = tools.get("read_table")?.inputSchema as {
      properties: Record<string, Record<string, unknown>>;
    };
    expect(input.properties.valueOffset).toMatchObject({
      type: "integer",
      minimum: 0,
      maximum: Number.MAX_SAFE_INTEGER,
    });
    expect(input.properties.valueOffset?.description).toContain(
      "Unrelated to offset, which skips rows.",
    );
    expect(input.properties.valueOffset?.description).toContain(
      "On a binary value the offsets count the characters of its 0x hex, the 0x included: byte n at 2 + 2n (on Redis RedisBinary(0x…), byte n at 14 + 2n).",
    );
    expect(input.properties.valueOffset?.description).toContain(
      "(totalLength in UTF-16 code units)",
    );
    expect(tools.get("read_table")?.description).not.toContain(
      "cannot read the rest",
    );
  });
  it("refuses a valueOffset that is negative, fractional or too large before the tool runs", async () => {
    const [clientTransport, serverTransport] =
      InMemoryTransport.createLinkedPair();
    const calls: unknown[] = [];
    const server = createRapiDbMcpServer(
      {
        readTable: async (input: unknown) => {
          calls.push(input);
          return { isError: false, text: "{}" };
        },
      } as unknown as McpToolService,
      "0.0.0-test",
    );
    const client = new Client({ name: "value-offset", version: "1.0.0" });
    await server.connect(serverTransport);
    await client.connect(clientTransport);
    try {
      const call = (valueOffset: number) =>
        client.callTool({
          name: "read_table",
          arguments: {
            connectionId: "c",
            database: "d",
            schema: "s",
            table: "t",
            valueOffset,
          },
        });
      for (const valueOffset of [-1, 1.5, 2 ** 53]) {
        const result = await call(valueOffset);
        expect(result.isError, String(valueOffset)).toBe(true);
      }
      expect(calls).toEqual([]);
      expect((await call(Number.MAX_SAFE_INTEGER)).isError).toBeFalsy();
      expect(calls).toEqual([
        expect.objectContaining({ valueOffset: Number.MAX_SAFE_INTEGER }),
      ]);
    } finally {
      await client.close();
      await server.close();
    }
  });

  it("says execute_write waits for confirmation and what unknown means", async () => {
    const tools = await listRegisteredTools();

    const description = tools.get("execute_write")?.description ?? "";
    expect(description).toContain("asks the user in two steps");
    expect(description).toContain(
      'Pending confirmation on any connection: "code": "WRITE_CONFIRMATION_BUSY" and "statementSent": false.',
    );
    expect(description).toContain(
      '"unknown": the statement may have been sent',
    );
    expect(description).toContain("never assume it did not run");
  });

  it("says which statements execute_write refuses, what the 5 minutes are, and what its counts and notes mean", async () => {
    const tools = await listRegisteredTools();
    const description = tools.get("execute_write")?.description ?? "";
    expect(description).toContain(
      "A statement that only reads, one run_query would accept and that calls no function other than common built-ins, is refused before the user is asked: use run_query, or read_table where run_query is not available.",
    );
    expect(description).toContain(
      "RapiDB waits up to 5 minutes for the user's confirmation, and only one write can wait at a time; once confirmed, the statement runs under the driver's and database's own time limits.",
    );
    expect(description).not.toContain("The call waits up to");
    expect(engineLine(description, "SQL Server")).toContain(
      "Writes run with XACT_ABORT ON: a run-time error ends the batch and rolls back its open transaction, a syntax error stops it before it runs, RAISERROR does not stop it (THROW does); a script that sets XACT_ABORT OFF goes on after errors.",
    );
    expect(engineLine(description, "MySQL/MariaDB")).toContain(
      "affectedRows counts rows matched (found), not only changed.",
    );
    expect(description).toContain(
      'The note says "Nothing took effect" where the engine\'s own rules settle that',
    );
    expect(engineLine(description, "Elasticsearch")).toContain(
      "(no _bulk, _refresh or *_by_query;",
    );
    expect(engineLine(description, "PostgreSQL")).toContain(
      "needs standard_conforming_strings on",
    );
    expect(engineLine(description, "Redis")).toContain(
      "KEYS only reads and is refused: use SCAN with run_query.",
    );
    expect(
      tools.get("execute_write")?.inputSchema.properties?.reason,
    ).toMatchObject({
      description: expect.stringContaining(
        "(at most 500 UTF-16 code units). Shown to the user as your claim; an empty or blank reason counts as none",
      ),
    });
  });
  it("says where run_query refuses writes, where it is not available, and the shapes of its answers", async () => {
    const tools = await listRegisteredTools();

    const description = tools.get("run_query")?.description ?? "";
    expect(description).toContain(
      "Pass the optional database argument only on PostgreSQL; omit it on every other engine.",
    );
    expect(description).toContain("scanner refuses recognized direct writes");
    expect(description).toContain("use a least-privilege database role");
    expect(description).toContain("Not available on in-memory SQLite");
    expect(description).toContain("maxRows is shared across all result sets");
    expect(description).toContain(
      "Empty or unreadable text is refused with the reason.",
    );
    expect(description).toContain(
      'A statement that fails after results came back makes the answer an error (isError) that keeps those results; "error" names the failed statement where RapiDB knows it.',
    );
    expect(engineLine(description, "MongoDB")).toContain(
      "each statement of a script has its own result set. A read of a missing collection answers no documents (countDocuments 0), as the shell does; a note names it.",
    );
    // Final QA findings 1, 4, 7 and 8.
    expect(engineLine(description, "PostgreSQL")).toContain(
      'an array with a lower bound other than 1, here and in read_table, is PostgreSQL\'s text, such as "[0:2]={10,20,30}"; other arrays are JSON text, such as "[10,20,30]" (a string); box[], and in run_query enum and other user-defined arrays, are PostgreSQL\'s text, such as "{a,b}".',
    );
    expect(engineLine(description, "MongoDB")).toContain(
      'code with its "$scope", MinKey and a DBRef (stored as $ref, $id, then $db and its extra fields) are their wrappers',
    );
    expect(engineLine(description, "MongoDB")).toContain(
      "which EJSON.parse does not unwrap",
    );
    expect(engineLine(description, "MongoDB")).toContain(
      "db.runCommand reads with ping, buildInfo, find, aggregate (without $out or $merge), count, distinct, listCollections, listIndexes, collStats or dbStats; a cursor it leaves open is closed.",
    );
    expect(engineLine(description, "Elasticsearch")).toContain(
      '"size": 0 without aggregations returns no rows: a note and responseMetadata give the hit total. A sorted search returns each hit\'s sort values as a JSON array in a "sort" column, or as its JSON text when it holds -0.0 or a number beyond 2^53: pass the last one, as it is (text unquoted), as search_after for the next page (with a point in time, its pitId is in responseMetadata). POST /<index>/_pit?keep_alive=1m opens a point in time (its id is the pit_id column and pitId in responseMetadata; keep_alive at most 10m, 1m if left out; at most 20 open); DELETE /_pit with {"id": "<pit id>"} closes one that run_query opened, and no other. scroll, filter_path, refresh, "profile" and a format other than JSON are refused. A search stopped by terminate_after is truncated; an untracked hit total is null. "seq_no_primary_term": true adds _seq_no and _primary_term columns ("version": true adds _version), as a GET of a document always does: pass them as if_seq_no and if_primary_term to a write. A GET returns _id, _index, the three tokens and found, then the document\'s fields as columns, or its whole source as a _source column of exact JSON if a field is named _id, _index, _version, _seq_no, _primary_term, found, _source or fields, or holds -0.0 or a number beyond 2^53 (or another a JavaScript number cannot hold exactly); stored_fields come back as JSON in a fields column. A GET of a missing document answers found false.',
    );
    expect(engineLine(description, "DynamoDB")).toContain(
      '"Select": "COUNT" counts that page only (truncated while a lastEvaluatedKey comes back): add up the pages.',
    );
    expect(engineLine(description, "DynamoDB")).toContain(
      "A script runs one action for all of its requests: send the requests of another action (such as a GetItem and a Scan) in a call of their own.",
    );
    expect(engineLine(description, "Redis")).toContain("KEYS is refused");
    expect(engineLine(description, "Redis")).toContain(
      "a small hash, set or sorted set comes whole whatever COUNT says: split it with narrower MATCH patterns",
    );
    expect(engineLine(description, "Redis")).toContain(
      "PFCOUNT is refused because it can update cached cardinality",
    );
    expect(engineLine(description, "Redis")).toContain(
      "Bytes that are not text come back as RedisBinary(0x<hex>), and so does text that has that form: it always names the exact bytes.",
    );
    expect(engineLine(description, "SQL Server and Oracle")).toContain(
      "SQL Server checks every column of each lockable base table, even columns not selected",
    );
    expect(
      tools.get("run_query")?.inputSchema.properties?.maxRows,
    ).toMatchObject({
      description: expect.stringContaining("total across all result sets"),
    });
  });

  it("says how MongoDB values keep their type in read_table and run_query (QA w2-mongodb)", async () => {
    const tools = await listRegisteredTools();

    const readTable = engineLine(
      tools.get("read_table")?.description ?? "",
      "MongoDB",
    );
    expect(readTable).toContain(
      "Values are typed Extended JSON, as in run_query.",
    );
    expect(
      engineLine(tools.get("run_query")?.description ?? "", "MongoDB"),
    ).toContain(
      'Values here and in read_table are typed Extended JSON v2 at every depth: a string is itself; a JSON number is an Int32 when whole, a Double otherwise; a whole Double, -0, NaN and Infinity are {"$numberDouble":"4.0"}, every Int64 {"$numberLong":"4"}, every Decimal128 {"$numberDecimal":"4"}; ObjectId, date, binary, regex, timestamp, code with its "$scope", MinKey and a DBRef (stored as $ref, $id, then $db and its extra fields) are their wrappers ({"$oid":…}, {"$date":…}, {"$binary":…}); a stored document with such a $ key (a DBRef-like one in another order too) comes inside {"$literal":…}, which EJSON.parse does not unwrap. read_table filters take plain values (an ObjectId as 24 hex digits).',
    );
  });

  it("gives read_table and execute_write a short generic part and one line per engine, no longer than before", async () => {
    const tools = await listRegisteredTools();
    const engines = [
      "PostgreSQL",
      "MySQL/MariaDB",
      "SQLite",
      "SQL Server",
      "Oracle",
      "MongoDB",
      "DynamoDB",
      "Redis",
      "Elasticsearch",
    ];
    for (const name of ["read_table", "execute_write"]) {
      const description = tools.get(name)?.description ?? "";
      const lines = description.split("\n");
      const start = lines.findIndex((line) => line.startsWith("Per engine"));
      expect(start, name).toBeGreaterThan(0);
      expect(
        lines
          .slice(start + 1)
          .map((line) => line.split(":")[0].slice(2))
          .sort(),
        name,
      ).toEqual(
        (name === "execute_write"
          ? engines.map((engine) =>
              engine === "SQLite" ? "SQLite file" : engine,
            )
          : engines
        ).sort(),
      );
    }
    // Round M sizes (description plus input schema) did not grow: before,
    // read_table had 4205 + 5927 characters and execute_write 4671 + 907.
    const size = (name: string) =>
      (tools.get(name)?.description ?? "").length +
      JSON.stringify(tools.get(name)?.inputSchema).length;
    expect(size("read_table")).toBeLessThanOrEqual(4205 + 5927);
    expect(size("execute_write")).toBeLessThanOrEqual(4671 + 907);
  });

  it("states SQL NULL semantics, the in separator, time zones and the Redis limits", async () => {
    const tools = await listRegisteredTools();
    const description = tools.get("read_table")?.description ?? "";
    expect(description).toContain(
      "On SQL engines neq and in never match NULL, as in SQL: use is_null and is_not_null.",
    );
    expect(description).toContain(
      "in takes values separated by commas, each trimmed, with no escape (match a value containing a comma with eq)",
    );
    expect(description).toContain(
      "A value the column's type cannot read, or a between with low above high, is refused before anything runs, naming the expected form",
    );
    expect(engineLine(description, "PostgreSQL")).toContain(
      "A date-time without an offset is read in the session's TimeZone.",
    );
    expect(engineLine(description, "MySQL/MariaDB")).toContain(
      "TIMESTAMP values without an offset are read as UTC.",
    );
    expect(engineLine(description, "SQL Server")).toContain(
      "datetimeoffset values without an offset are read as UTC.",
    );
    expect(engineLine(description, "Oracle")).toContain(
      "WITH TIME ZONE values without an offset are read as UTC.",
    );
    expect(engineLine(description, "Redis")).toContain(
      "Paging reads at most 5,000 keys of a prefix; filters other than eq or in on key, and sorts other than by key, read at most 2,000: a larger prefix is refused, so read a narrower one.",
    );
    expect(engineLine(description, "Redis")).toContain(
      "a stream in the prefix blocks value filters (add type neq stream)",
    );
    expect(engineLine(description, "Redis")).toContain(
      "keys with spaces or colons as listed",
    );
  });

  it("says what happens to a transaction a script leaves open, per engine, and how DynamoDB reads TableName and Key", async () => {
    const tools = await listRegisteredTools();
    const description = tools.get("execute_write")?.description ?? "";
    for (const engine of [
      "PostgreSQL",
      "MySQL/MariaDB",
      "SQLite file",
      "SQL Server",
    ]) {
      expect(engineLine(description, engine), engine).toContain(
        "Left open: rolled back.",
      );
    }
    expect(engineLine(description, "Oracle")).toContain(
      "Left open: committed, as RapiDB commits every Oracle script at its end (a note says so)",
    );
    expect(engineLine(description, "DynamoDB")).toContain(
      'or TableName and Key alone, such as {"TableName":"People","Key":{"id":{"S":"123"}}} (in run_query that body is a GetItem)',
    );
    expect(tools.get("run_query")?.description).toContain(
      "TableName and Key alone is a GetItem.",
    );
  });

  it("says in list_connections which engines have run_query and which connections take writes", async () => {
    const tools = await listRegisteredTools();
    expect(tools.get("list_connections")?.description).toContain(
      "runQuery (whether run_query is available: not on in-memory SQLite) and writes (whether execute_write may run on it; it still checks for itself)",
    );
  });

  it("says a Redis table description does not prove a prefix exists", async () => {
    const tools = await listRegisteredTools();
    expect(tools.get("describe_table")?.description).toContain(
      "Redis prefixes are virtual and are not checked for existence",
    );
  });

  it("names the main parameters in the server instructions, for clients that hide tool schemas", async () => {
    const [clientTransport, serverTransport] =
      InMemoryTransport.createLinkedPair();
    const server = createRapiDbMcpServer({} as McpToolService, "0.0.0-test");
    const client = new Client({ name: "instructions", version: "1.0.0" });
    await server.connect(serverTransport);
    await client.connect(clientTransport);
    try {
      const instructions = client.getInstructions() ?? "";
      expect(instructions).toContain(
        "read_table takes columns, filters [{column, operator, value}], sort {column, direction}, pageSize and offset; run_query takes query and maxRows; unknown parameters that reach tool validation are refused.",
      );
      expect(instructions).toContain(
        "Across the server, at most 4 calls use databases at once and 32 calls may run or queue in total.",
      );
      expect(instructions).toContain(
        "Tool result text is limited to 48 KiB, excluding protocol framing; an HTTP request body to 1 MiB as sent (JSON-RPC envelope and escaping included).",
      );
      expect(instructions.length).toBeLessThan(1500);
    } finally {
      await client.close();
      await server.close();
    }
  });
});

const TOOL_METHODS: Record<string, keyof McpToolService> = {
  list_connections: "listConnections",
  list_databases: "listDatabases",
  list_schemas: "listSchemas",
  list_objects: "listObjects",
  describe_table: "describeTable",
  read_table: "readTable",
  run_query: "runQuery",
  execute_write: "executeWrite",
};

// A server whose tools record what reached them.
async function recordingClient() {
  const [clientTransport, serverTransport] =
    InMemoryTransport.createLinkedPair();
  const calls: Array<{ method: string; input: unknown }> = [];
  const service = Object.fromEntries(
    Object.values(TOOL_METHODS).map((method) => [
      method,
      async (input: unknown) => {
        // list_connections passes only the signal.
        calls.push({
          method,
          input: input instanceof AbortSignal ? undefined : input,
        });
        return { isError: false, text: "{}" };
      },
    ]),
  ) as unknown as McpToolService;
  const server = createRapiDbMcpServer(service, "0.0.0-test");
  const client = new Client({ name: "strict-input", version: "1.0.0" });
  await server.connect(serverTransport);
  await client.connect(clientTransport);
  return {
    calls,
    async call(name: string, args: Record<string, unknown>) {
      const result = (await client.callTool({ name, arguments: args })) as {
        isError?: boolean;
        content: Array<{ text?: string }>;
      };
      return {
        isError: result.isError === true,
        text: result.content.map((part) => part.text ?? "").join(""),
      };
    },
    async close() {
      await client.close();
      await server.close();
    },
  };
}

const target = { connectionId: "c", database: "d", schema: "s", table: "t" };
const VALID_CALLS: Record<string, Record<string, unknown>> = {
  list_connections: {},
  list_databases: { connectionId: "c", nameContains: "a", offset: 1 },
  list_schemas: {
    connectionId: "c",
    database: "d",
    nameContains: "a",
    offset: 1,
  },
  list_objects: {
    connectionId: "c",
    database: "d",
    schema: "s",
    nameContains: "a",
    type: "view",
    offset: 1,
  },
  describe_table: { ...target, includeDdl: true },
  read_table: {
    ...target,
    columns: ["a", "b"],
    offset: 3,
    pageSize: 10,
    sort: { column: "a", direction: "desc" },
    filters: [
      { column: "a", operator: "like", value: "%x%" },
      { column: "b", operator: "between", value: ["1", "2"] },
      { column: "b", operator: "is_null" },
    ],
    includeTotalCount: true,
    valueOffset: 500,
  },
  run_query: {
    connectionId: "c",
    query: "SELECT 1",
    database: "d",
    maxRows: 5,
  },
  execute_write: {
    connectionId: "c",
    statement: "DELETE FROM t",
    database: "d",
    reason: "why",
  },
};

describe("MCP tool input", () => {
  it("lists every object of every input schema with additionalProperties false", async () => {
    const tools = await listRegisteredTools();
    expect([...tools.keys()].sort()).toEqual(Object.keys(TOOL_METHODS).sort());

    const objectPaths = (node: unknown, path: string): string[] => {
      if (node === null || typeof node !== "object") return [];
      const entries = Object.entries(node as Record<string, unknown>);
      const own =
        (node as { type?: unknown }).type === "object"
          ? [
              `${path}:${String((node as { additionalProperties?: unknown }).additionalProperties)}`,
            ]
          : [];
      return [
        ...own,
        ...entries.flatMap(([key, child]) =>
          objectPaths(child, `${path}/${key}`),
        ),
      ];
    };
    for (const [name, tool] of tools) {
      const paths = objectPaths(tool.inputSchema, name);
      expect(paths.length, name).toBeGreaterThan(0);
      for (const path of paths) expect(path).toMatch(/:false$/);
    }
    expect(objectPaths(tools.get("read_table")?.inputSchema, "")).toEqual([
      ":false",
      "/properties/sort:false",
      "/properties/filters/items:false",
    ]);
  });

  it("passes every valid call on unchanged", async () => {
    const client = await recordingClient();
    try {
      for (const [name, args] of Object.entries(VALID_CALLS)) {
        const result = await client.call(name, args);
        expect(result, name).toEqual({ isError: false, text: "{}" });
      }
      expect(client.calls).toEqual(
        Object.entries(VALID_CALLS).map(([name, args]) => ({
          method: TOOL_METHODS[name],
          input: name === "list_connections" ? undefined : args,
        })),
      );
    } finally {
      await client.close();
    }
  });

  it("refuses an unknown parameter with the name it may have meant, and runs nothing", async () => {
    const client = await recordingClient();
    try {
      const refusal = async (name: string, args: Record<string, unknown>) => {
        const result = await client.call(name, args);
        expect(result.isError, `${name} ${JSON.stringify(args)}`).toBe(true);
        return result.text;
      };
      const readTable = (extra: Record<string, unknown>) =>
        refusal("read_table", { ...target, ...extra });

      expect(await readTable({ limit: 10 })).toBe(
        'Input validation error: Invalid arguments for tool read_table: Unknown parameter "limit" (use "pageSize"), refused rather than ignored. Accepted here: connectionId, database, schema, table, columns, page, offset, pageSize, sort, filters, includeTotalCount, valueOffset.',
      );
      const cases: Array<[string, Record<string, unknown>, string]> = [
        ["read_table", { ...target, top: 5 }, '"top" (use "pageSize")'],
        ["read_table", { ...target, rows: 5 }, '"rows" (use "pageSize")'],
        ["read_table", { ...target, maxRows: 5 }, '"maxRows" (use "pageSize")'],
        ["read_table", { ...target, skip: 5 }, '"skip" (use "offset")'],
        ...(["filter", "where", "conditions"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "read_table",
            { ...target, [key]: [] },
            `"${key}" (use "filters" [{column, operator, value}])`,
          ],
        ),
        ...(["orderBy", "order", "sortBy", "direction"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "read_table",
            { ...target, [key]: "a" },
            `"${key}" (use "sort" {column, direction})`,
          ],
        ),
        ...(["fields", "select", "column"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "read_table",
            { ...target, [key]: ["a"] },
            `"${key}" (use "columns")`,
          ],
        ),
        ...(["tableName", "collection", "name"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "describe_table",
            { ...target, [key]: "t" },
            `"${key}" (use "table")`,
          ],
        ),
        [
          "list_schemas",
          { connectionId: "c", db: "d" },
          '"db" (use "database")',
        ],
        ...(["connection", "id", "connection_id"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "list_databases",
            { [key]: "c" },
            `"${key}" (use "connectionId")`,
          ],
        ),
        ...(["types", "kind", "objectType"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "list_objects",
            { connectionId: "c", database: "d", schema: "s", [key]: "view" },
            `"${key}" (use "type" with one type)`,
          ],
        ),
        ...(["sql", "statement", "text"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "run_query",
            { connectionId: "c", [key]: "SELECT 1" },
            `"${key}" (use "query")`,
          ],
        ),
        ...(["limit", "top", "rows"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "run_query",
            { connectionId: "c", query: "SELECT 1", [key]: 5 },
            `"${key}" (use "maxRows")`,
          ],
        ),
        ...(["query", "sql"] as const).map(
          (key): [string, Record<string, unknown>, string] => [
            "execute_write",
            { connectionId: "c", [key]: "DELETE FROM t" },
            `"${key}" (use "statement")`,
          ],
        ),
      ];
      for (const [name, args, hint] of cases) {
        const text = await refusal(name, args);
        expect(text, `${name} ${JSON.stringify(args)}`).toContain(
          `Unknown parameter ${hint}, refused rather than ignored.`,
        );
      }

      // Inside filters and sort, with the path to the object.
      const nested: Array<[Record<string, unknown>, string]> = [
        [
          { filters: [{ column: "a", op: "eq", value: "1" }] },
          'filters.0: Unknown parameter "op" (use "operator")',
        ],
        [
          { filters: [{ column: "a", operation: "eq", value: "1" }] },
          'filters.0: Unknown parameter "operation" (use "operator")',
        ],
        [
          { filters: [{ field: "a", operator: "eq", value: "1" }] },
          'filters.0: Unknown parameter "field" (use "column")',
        ],
        [
          { filters: [{ name: "a", operator: "eq", value: "1" }] },
          'filters.0: Unknown parameter "name" (use "column")',
        ],
        [
          {
            filters: [
              { column: "a", operator: "eq", value: "1" },
              { column: "a", operator: "in", values: ["1", "2"] },
            ],
          },
          'filters.1: Unknown parameter "values" (use "value"), refused rather than ignored. Accepted here: column, operator, value.',
        ],
        [
          { sort: { column: "a", dir: "desc" } },
          'sort: Unknown parameter "dir" (use "direction"), refused rather than ignored. Accepted here: column, direction.',
        ],
        [
          { sort: { column: "a", order: "desc" } },
          'sort: Unknown parameter "order" (use "direction")',
        ],
        [
          { sort: { field: "a" } },
          'sort: Unknown parameter "field" (use "column")',
        ],
      ];
      for (const [extra, expected] of nested) {
        expect(await readTable(extra), JSON.stringify(extra)).toContain(
          expected,
        );
      }

      // No hint for a name that is not a known guess; the list of names
      // still says what to use.
      expect(
        await refusal("list_schemas", {
          connectionId: "c",
          database: "d",
          foo: 1,
        }),
      ).toBe(
        'Input validation error: Invalid arguments for tool list_schemas: Unknown parameter "foo", refused rather than ignored. Accepted here: connectionId, database, nameContains, offset.',
      );
      expect(await refusal("list_connections", { connectionId: "c" })).toBe(
        'Input validation error: Invalid arguments for tool list_connections: Unknown parameter "connectionId", refused rather than ignored. No parameters are accepted here.',
      );
      // Several at once, bounded, and quoted as JSON.
      const many = await readTable({
        limit: 1,
        where: [],
        a: 1,
        b: 2,
        c: 3,
        d: 4,
        [`x"${"y".repeat(100)}`]: 5,
      });
      expect(many).toContain(
        'Unknown parameters "limit" (use "pageSize"), "where" (use "filters" [{column, operator, value}]), "a", "b", "c" and 2 more, refused rather than ignored.',
      );
      const long = await readTable({ [`x"${"y".repeat(100)}`]: 5 });
      expect(long).toContain(`Unknown parameter "x\\"${"y".repeat(34)}…",`);
      expect(long).not.toContain("y".repeat(35));
      expect(client.calls).toEqual([]);
    } finally {
      await client.close();
    }
  });

  it("names the refused alias first, without the missing key it explains", async () => {
    const client = await recordingClient();
    const prefix = (tool: string) =>
      `Input validation error: Invalid arguments for tool ${tool}: `;
    try {
      const refusal = async (name: string, args: Record<string, unknown>) => {
        const result = await client.call(name, args);
        expect(result.isError, `${name} ${JSON.stringify(args)}`).toBe(true);
        return result.text;
      };

      expect(
        await refusal("run_query", { connectionId: "c", sql: "SELECT 1" }),
      ).toBe(
        `${prefix("run_query")}Unknown parameter "sql" (use "query"), refused rather than ignored. Accepted here: connectionId, query, database, maxRows.`,
      );
      const write = await refusal("execute_write", {
        connectionId: "c",
        sql: "DELETE FROM t",
      });
      expect(write).toMatch(
        /^Input validation error: Invalid arguments for tool execute_write: Unknown parameter "sql" \(use "statement"\), refused rather than ignored\. Accepted here: /,
      );
      expect(write).not.toContain("statement: ");
      // Inside filters and sort, with the other refusals after it.
      expect(
        await refusal("read_table", {
          ...target,
          limit: 10,
          filters: [{ column: "a", op: "eq", value: "1" }],
        }),
      ).toBe(
        `${prefix("read_table")}filters.0: Unknown parameter "op" (use "operator"), refused rather than ignored. Accepted here: column, operator, value., Unknown parameter "limit" (use "pageSize"), refused rather than ignored. Accepted here: connectionId, database, schema, table, columns, page, offset, pageSize, sort, filters, includeTotalCount, valueOffset.`,
      );
      // Before the errors it does not explain, wherever the SDK put them.
      expect(
        await refusal("read_table", {
          connectionId: "c",
          database: "d",
          schema: "s",
          filters: [{ column: "a", op: "eq", value: "1" }],
        }),
      ).toBe(
        `${prefix("read_table")}filters.0: Unknown parameter "op" (use "operator"), refused rather than ignored. Accepted here: column, operator, value., table: Invalid input: expected string, received undefined`,
      );
      expect(
        await refusal("read_table", { ...target, sort: { field: "a" } }),
      ).toBe(
        `${prefix("read_table")}sort: Unknown parameter "field" (use "column"), refused rather than ignored. Accepted here: column, direction.`,
      );

      // Without an alias that explains it, as the SDK reports it.
      expect(await refusal("run_query", { connectionId: "c" })).toBe(
        `${prefix("run_query")}query: Invalid input: expected string, received undefined`,
      );
      // The key is there, with a wrong value: the alias explains nothing.
      expect(
        await refusal("run_query", { connectionId: "c", query: 5, sql: "x" }),
      ).toBe(
        `${prefix("run_query")}query: Invalid input: expected string, received number, Unknown parameter "sql" (use "query"), refused rather than ignored. Accepted here: connectionId, query, database, maxRows.`,
      );
      // An alias of an optional key, beside another missing key.
      expect(
        await refusal("read_table", {
          connectionId: "c",
          database: "d",
          schema: "s",
          limit: 1,
        }),
      ).toBe(
        `${prefix("read_table")}table: Invalid input: expected string, received undefined, Unknown parameter "limit" (use "pageSize"), refused rather than ignored. Accepted here: connectionId, database, schema, table, columns, page, offset, pageSize, sort, filters, includeTotalCount, valueOffset.`,
      );
      expect(client.calls).toEqual([]);
    } finally {
      await client.close();
    }
  });

  it("shows recognized aliases before unrelated unknown keys", async () => {
    const client = await recordingClient();
    try {
      const list = await client.call("list_objects", {
        connectionId: "c",
        a: 1,
        b: 1,
        c: 1,
        d: 1,
        e: 1,
        database_name: "d",
        schemaName: "s",
        pattern: "t",
      });
      expect(list.text).toContain(
        'Unknown parameters "database_name" (use "database"), "schemaName" (use "schema"), "pattern" (use "nameContains"), "a", "b" and 3 more',
      );
      expect(list.text).not.toContain("expected string");
      const query = await client.call("run_query", {
        connectionId: "c",
        query: "SELECT 1",
        offset: 1,
        skip: 2,
      });
      expect(query.text).toContain(
        '"offset" (use OFFSET in the query, if the engine supports it), "skip" (use OFFSET in the query, if the engine supports it)',
      );
      expect(client.calls).toEqual([]);
    } finally {
      await client.close();
    }
  });

  it("fits complete alias hints and an omission count despite JSON-escaped unknown names", async () => {
    const client = await recordingClient();
    try {
      const filters = Array.from({ length: 12 }, () => ({
        op: "eq",
        column: "id",
        value: "1",
        ...Object.fromEntries(
          Array.from({ length: 3 }, (_, index) => [
            `${index}${"\x00".repeat(160)}`,
            1,
          ]),
        ),
      }));
      const refusal = await client.call("read_table", { ...target, filters });
      expect(refusal.text).toContain(
        'filters.5: Unknown parameters "op" (use "operator")',
      );
      expect(refusal.text).toContain("and 12 more issues");
      expect(client.calls).toEqual([]);
    } finally {
      await client.close();
    }
  });

  it("explains filter value and paging input types without coercing null", async () => {
    const client = await recordingClient();
    try {
      for (const value of [["1", "2", "2", "99999"], ["1", "2"], 5, null]) {
        const refusal = await client.call("read_table", {
          ...target,
          filters: [{ column: "a", operator: "in", value }],
        });
        expect(refusal.isError).toBe(true);
        expect(refusal.text, JSON.stringify(value)).toContain(
          'filters.0.value: "value" must be a string; arrays are only for "between" (exactly two strings); "in" takes one comma-separated string; "is_null" and "is_not_null" take no value.',
        );
      }
      for (const pageSize of ["10", null]) {
        const refusal = await client.call("read_table", {
          ...target,
          pageSize,
        });
        expect(refusal.text).toContain(
          '"pageSize" must be a number (a whole number).',
        );
      }
      expect(client.calls).toEqual([]);
      expect(
        (
          await client.call("read_table", {
            ...target,
            filters: [{ column: "a", operator: "in", value: "1,2,2,99999" }],
          })
        ).isError,
      ).toBe(false);
    } finally {
      await client.close();
    }
  });

  it("names the range of a whole-number parameter that is out of range", async () => {
    const client = await recordingClient();
    const listOffset =
      '"offset" has to be a whole number from 0 to 9007199254740991.';
    const cases: Array<[string, Record<string, unknown>, string]> = [
      [
        "read_table",
        { ...target, pageSize: 1001 },
        '"pageSize" has to be a whole number from 1 to 1000.',
      ],
      [
        "read_table",
        { ...target, pageSize: 0 },
        '"pageSize" has to be a whole number from 1 to 1000.',
      ],
      [
        "run_query",
        { connectionId: "c", query: "SELECT 1", maxRows: 1001 },
        '"maxRows" has to be a whole number from 1 to 1000.',
      ],
      [
        "run_query",
        { connectionId: "c", query: "SELECT 1", maxRows: 0 },
        '"maxRows" has to be a whole number from 1 to 1000.',
      ],
      [
        "read_table",
        { ...target, offset: 9007199254738992 },
        '"offset" has to be a whole number from 0 to 9007199254738991.',
      ],
      [
        "read_table",
        { ...target, offset: -1 },
        '"offset" has to be a whole number from 0 to 9007199254738991.',
      ],
      [
        "read_table",
        { ...target, page: 0 },
        '"page" has to be a whole number from 1; the row offset it starts at, (page - 1) × pageSize, can be at most 9007199254738991.',
      ],
      [
        "read_table",
        { ...target, valueOffset: -1 },
        '"valueOffset" has to be a whole number from 0 to 9007199254740991.',
      ],
      ["list_databases", { connectionId: "c", offset: -1 }, listOffset],
      [
        "list_schemas",
        { connectionId: "c", database: "d", offset: 2 ** 53 },
        listOffset,
      ],
      [
        "list_objects",
        { connectionId: "c", database: "d", schema: "s", offset: -1 },
        listOffset,
      ],
    ];
    try {
      for (const [tool, args, message] of cases) {
        const refusal = await client.call(tool, args);
        expect(refusal.isError, JSON.stringify(args)).toBe(true);
        expect(refusal.text, JSON.stringify(args)).toContain(message);
        expect(refusal.text, JSON.stringify(args)).not.toContain(
          "(a whole number)",
        );
      }
      expect(client.calls).toEqual([]);
    } finally {
      await client.close();
    }
  });
});
