import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import type { NativeSql } from "../shared/mcpNativeSql";
import { buildProfile, type Profile } from "../shared/mcpSqlMatrix";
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

// Final QA findings on PostgreSQL, through the real MCP stack.
describe("MCP final QA on PostgreSQL", () => {
  let profile: Profile;
  let native: NativeSql;
  let stack: McpStack;
  let exposed: StoredConnectionConfig;
  const table = "mcp_fq_bounds";
  const qualified = () => profile.qualified(table);

  beforeAll(async () => {
    const built = await buildProfile("postgres");
    profile = built.profile;
    native = built.native;
    exposed = { ...profile.exposed, id: `${profile.exposed.id}-fq` };
    await native.exec(`DROP TABLE IF EXISTS ${qualified()}`);
    await native.exec(
      `CREATE TABLE ${qualified()} (id int PRIMARY KEY, a int[], t text[], amount int, CONSTRAINT mcp_fq_amount_range CHECK (amount > 0 AND amount < id * 100), CONSTRAINT mcp_fq_row_check CHECK (id > 0))`,
    );
    await native.exec(
      `INSERT INTO ${qualified()} VALUES (1, '[0:2]={10,20,30}', '[-1:0][2:3]={{a,b},{c,"d e"}}', 5), (2, '{10,20,30}', '{{a,b},{c,"d e"}}', 5)`,
    );
    stack = await startMcpStack([exposed]);
  }, 300_000);

  afterAll(async () => {
    await stack?.dispose();
    if (native) {
      await native.exec(`DROP TABLE IF EXISTS ${qualified()}`).catch(() => {});
      await native.close();
    }
  });

  it("keeps non-default array bounds in run_query so different arrays never look identical (finding 1)", async () => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      database: profile.database,
      query:
        "SELECT '[0:2]={10,20,30}'::int[] AS zero_based, '{10,20,30}'::int[] AS one_based, '[1:2][1:1]={{1},{2}}'::int[] AS default_2d",
    });
    expect(reply.data.rows).toEqual([
      ["[0:2]={10,20,30}", "[10,20,30]", "[[1],[2]]"],
    ]);
  });

  it("keeps non-default array bounds in read_table (finding 1)", async () => {
    const reply = await stack.call("read_table", {
      connectionId: exposed.id,
      database: profile.database,
      schema: profile.schema,
      table,
      columns: ["id", "a", "t"],
      sort: { column: "id", direction: "asc" },
    });
    expect(reply.data.rows).toEqual([
      [1, "[0:2]={10,20,30}", '[-1:0][2:3]={{a,b},{c,"d e"}}'],
      [2, "[10,20,30]", '[["a","b"],["c","d e"]]'],
    ]);
  });

  it("names the columns of CHECK constraints in describe_table (finding 2)", async () => {
    const reply = await stack.call("describe_table", {
      connectionId: exposed.id,
      database: profile.database,
      schema: profile.schema,
      table,
    });
    const checks = (
      reply.data.constraints as Array<{
        name: string;
        kind: string;
        columns: string[];
      }>
    ).filter((entry) => entry.kind === "check");
    expect(
      Object.fromEntries(checks.map((entry) => [entry.name, entry.columns])),
    ).toEqual({
      mcp_fq_amount_range: ["id", "amount"],
      mcp_fq_row_check: ["id"],
    });
  });

  // A statement that streams rows and then fails is the one that failed,
  // not the statement after its result set.
  it.each([
    [
      "SELECT 1/(n-3) AS v FROM generate_series(1,5) n",
      /^The query failed while it returned its results: what is shown was read before the error and is incomplete\. The database reported: .*division by zero/,
    ],
    [
      "SELECT 1 AS one; SELECT 1/(n-3) AS v FROM generate_series(1,5) n; SELECT 2 AS two",
      /^The script stopped part-way: statement 2 of 3 failed; the 2 result set\(s\) shown came before the error\./,
    ],
  ])("names the failing statement of %s", async (query, message) => {
    const reply = await stack.call("run_query", {
      connectionId: exposed.id,
      database: profile.database,
      query,
    });
    expect(reply.isError).toBe(true);
    expect(String(reply.data.error)).toMatch(message);
  });
});
