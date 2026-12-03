import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import { createProjectTempDir } from "../../runtime/tempDirectories";
import type { NativeSql } from "../shared/mcpNativeSql";
import { buildProfile } from "../shared/mcpSqlMatrix";
import { type McpStack, startMcpStack } from "../shared/mcpStack";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

// Final QA findings on SQLite (filters on NUMERIC columns holding text, a
// CTE with a VALUES body, the stored-text note of neq), through MCP.
describe("MCP final QA on SQLite", () => {
  let native: NativeSql;
  let stack: McpStack;
  let exposed: StoredConnectionConfig;

  beforeAll(async () => {
    const built = await buildProfile(
      "sqlite",
      join(await createProjectTempDir("db-sqlite", "mcp-final-qa-"), "fq.db"),
    );
    native = built.native;
    exposed = { ...built.profile.exposed, id: "live-sqlite-fq" };
    await native.exec(
      "CREATE TABLE fq_types(id INTEGER PRIMARY KEY, amount NUMERIC, price DECIMAL(10,2), d DATE)",
    );
    await native.exec(
      "INSERT INTO fq_types VALUES (1,'0042','0042','2024-02-29'),(2,'forty-two','forty-two','unknown'),(3,NULL,NULL,NULL),(4,1.25,1.25,'2024-03-01'),(5,'other','other','unrecorded'),(6,42,42,'2024-02-29')",
    );
    stack = await startMcpStack([exposed]);
  }, 300_000);

  afterAll(async () => {
    await stack?.dispose();
    await native?.close();
  });

  const read = (filters: unknown[]) =>
    stack.call("read_table", {
      connectionId: exposed.id,
      database: "main",
      schema: "main",
      table: "fq_types",
      columns: ["id"],
      sort: { column: "id", direction: "asc" },
      filters,
    });
  const ids = (reply: { data: Record<string, unknown> }) =>
    (reply.data.rows as unknown[][]).map(([id]) => id);

  it.each([
    "amount",
    "price",
  ])("compares text on the NUMERIC-affinity column %s with the stored text, as for dates (finding 9)", async (column) => {
    for (const [operator, value, expected] of [
      ["eq", "forty-two", [2]],
      ["neq", "forty-two", [1, 4, 5, 6]],
      ["in", "42, forty-two", [1, 2, 6]],
      ["in", "forty-two, other", [2, 5]],
      ["eq", "42", [1, 6]],
    ] as const) {
      const reply = await read([{ column, operator, value }]);
      expect(reply.isError, `${operator} ${value}: ${reply.text}`).toBe(false);
      expect(ids(reply), `${operator} ${value}`).toEqual(expected);
    }
    const eq = await read([{ column, operator: "eq", value: "forty-two" }]);
    expect(eq.data.notes).toEqual([
      expect.stringContaining(
        '["forty-two"] was compared as stored text, not as a number, so only rows holding exactly that text match.',
      ),
    ]);
    for (const filter of [
      { column, operator: "gt", value: "forty-two" },
      { column, operator: "between", value: ["1", "forty-two"] },
    ]) {
      const refused = await read([filter]);
      expect(refused.isError, JSON.stringify(filter)).toBe(true);
    }
  });

  it("says per operator which rows a stored-text operand matches (finding 11)", async () => {
    const neq = await read([
      { column: "d", operator: "neq", value: "unknown" },
    ]);
    expect(neq.isError, neq.text).toBe(false);
    expect(ids(neq)).toEqual([1, 4, 5, 6]);
    expect(neq.data.notes).toEqual([
      'Column d is date, but SQLite stores any type in a column that is not STRICT: ["unknown"] was compared as stored text, not as a date, so every row that does not hold exactly that text matches (a NULL never does).',
    ]);
    const eq = await read([{ column: "d", operator: "eq", value: "unknown" }]);
    expect(eq.data.notes).toEqual([
      'Column d is date, but SQLite stores any type in a column that is not STRICT: ["unknown"] was compared as stored text, not as a date, so only rows holding exactly that text match.',
    ]);
  });

  it("runs a CTE whose body is VALUES as a read (finding 10)", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      query: "WITH f3_x(n) AS (VALUES (1),(2)) SELECT n FROM f3_x ORDER BY n",
    });
    expect(reply.isError, reply.text).toBe(false);
    expect(reply.data.rows).toEqual([[1], [2]]);
  });
});
