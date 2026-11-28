import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { ConnectionManager } from "../../src/extension/connectionManager";
import type { ConnectionConfig } from "../../src/extension/connectionManagerModels";
import type {
  McpToolOutcome,
  McpToolService,
} from "../../src/extension/mcp/mcpTools";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

const memory: ConnectionConfig = {
  id: "sqlite-memory",
  name: "Scratch",
  type: "sqlite",
  filePath: ":memory:",
  mcpAccess: "readOnly",
};
const typo: ConnectionConfig = {
  id: "sqlite-typo",
  name: "Typo",
  type: "sqlite",
  filePath: ":memory:",
  mcpAccess: "readWriteAll" as never,
};

function data(outcome: McpToolOutcome): Record<string, unknown> {
  return JSON.parse(outcome.text) as Record<string, unknown>;
}

describe("MCP and in-memory SQLite", () => {
  let manager: ConnectionManager;
  let tools: McpToolService;

  beforeAll(async () => {
    const { ConnectionManager: Manager } = await import(
      "../../src/extension/connectionManager"
    );
    const { McpToolService: Tools } = await import(
      "../../src/extension/mcp/mcpTools"
    );
    const store = new FakeConnectionManagerStore();
    store.setConnections([memory, typo]);
    manager = new Manager(createExtensionContextStub() as never, store);
    tools = new Tools({ connectionManager: manager });

    await manager.connectTo(memory.id, "explicit");
    const driver = manager.getDriver(memory.id);
    if (!driver) throw new Error("expected an in-memory SQLite session");
    await driver.query(
      "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'kept'), (2, 'also kept');",
    );
  });

  afterAll(async () => {
    await manager?.dispose();
  });

  it("refuses run_query, however harmless the statement", async () => {
    for (const query of [
      "SELECT 1",
      "SELECT body FROM notes",
      "WITH RECURSIVE counter(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM counter) SELECT count(*) FROM counter",
    ]) {
      const outcome = await tools.runQuery({ connectionId: memory.id, query });

      expect(outcome.isError, query).toBe(true);
      expect(data(outcome).error).toContain("in-memory SQLite");
      expect(data(outcome).error).toContain("read_table");
    }
  });

  it("still browses the schema and reads table pages", async () => {
    const databases = data(
      await tools.listDatabases({ connectionId: memory.id }),
    );
    const database = (databases.databases as string[])[0];
    const schemas = data(
      await tools.listSchemas({ connectionId: memory.id, database }),
    );
    const schema = (schemas.schemas as string[])[0];
    const target = { connectionId: memory.id, database, schema };

    const objects = data(await tools.listObjects(target));
    expect(objects.objects).toEqual([{ name: "notes", type: "table" }]);

    const described = await tools.describeTable({ ...target, table: "notes" });
    expect(described.isError).toBe(false);

    const page = data(await tools.readTable({ ...target, table: "notes" }));
    expect(page.rows).toEqual([
      [1, "kept"],
      [2, "also kept"],
    ]);
  });

  it("leaves the database and its session untouched", async () => {
    const driver = manager.getDriver(memory.id);

    expect(driver?.isConnected()).toBe(true);
    expect(manager.getAutomaticReconnectBlockReason(memory.id)).toBeUndefined();
    const count = await driver?.query("SELECT count(*) FROM notes");
    expect(count?.rows).toEqual([{ __col_0: 2 }]);
  });

  it("lets the user connect a profile with an unknown mcpAccess value and keeps it hidden", async () => {
    await manager.connectTo(typo.id, "explicit");

    expect(manager.isConnected(typo.id)).toBe(true);
    const listed = data(await tools.listConnections());
    expect(listed.connections).toEqual([
      expect.objectContaining({ id: memory.id }),
    ]);
    const outcome = await tools.listDatabases({ connectionId: typo.id });
    expect(data(outcome)).toEqual({
      error:
        'Connection "sqlite-typo" was not found or is not enabled for MCP.',
    });
  });
});
