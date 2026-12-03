import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import type { IDBDriver } from "../../../src/extension/dbDrivers/types";
import { TEST_CONNECTION_SEEDS } from "../../contracts/testingContracts";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";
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

interface Described {
  indexes?: Array<{ name: string; kind?: string; unique: boolean }>;
  constraints?: Array<{ name: string | null; kind: string }>;
  ddl?: string;
  errors?: unknown;
}

// describe_table names every index SQL Server has, with its kind where it is
// not an ordinary one, and only real constraints as constraints.
describe("describe_table on SQL Server index kinds (live)", () => {
  const exposed: StoredConnectionConfig = {
    ...(TEST_CONNECTION_SEEDS.mssql.connection as StoredConnectionConfig),
    id: "live-mssql-index-kinds",
    name: "Live mssql index kinds",
    mcpAccess: "readOnly",
  };
  // Spatial indexes need CLR on this server: XML indexes stand in for the
  // kinds an ordinary index definition cannot describe.
  const xmlTable = `qa_xml_${randomUUID().replaceAll("-", "").slice(0, 12)}`;
  let stack: McpStack;
  let external: IDBDriver;

  const describeTable = async (table: string) => {
    const outcome = await stack.tools.describeTable({
      connectionId: exposed.id,
      database: "rapidb_mssql_db",
      schema: "dbo",
      table,
      includeDdl: true,
    });
    expect(outcome.isError).toBe(false);
    return JSON.parse(outcome.text) as Described;
  };

  beforeAll(async () => {
    external = createDriver("mssql", await resolveConnectionSeed("mssql"));
    await external.connect();
    const created = await external.query(
      `CREATE TABLE dbo.${xmlTable} (id INT NOT NULL CONSTRAINT pk_${xmlTable} PRIMARY KEY CLUSTERED, doc XML NULL);
       CREATE PRIMARY XML INDEX px_${xmlTable} ON dbo.${xmlTable}(doc);
       CREATE XML INDEX sxp_${xmlTable} ON dbo.${xmlTable}(doc) USING XML INDEX px_${xmlTable} FOR PATH;`,
    );
    expect(created.error).toBeUndefined();
    stack = await startMcpStack([exposed]);
  }, 120_000);

  afterAll(async () => {
    await stack?.dispose();
    await external
      ?.query(`DROP TABLE IF EXISTS dbo.${xmlTable};`)
      .catch(() => undefined);
    await external?.disconnect();
  });

  it("lists a standalone unique index as an index, not as a unique constraint", async () => {
    const described = await describeTable("mssql_master");
    const constraintNames = described.constraints?.map(({ name }) => name);

    expect(described.indexes).toContainEqual(
      expect.objectContaining({ name: "idx_mssql_guid", unique: true }),
    );
    expect(constraintNames).not.toContain("idx_mssql_guid");
    expect(constraintNames).toEqual(
      expect.arrayContaining(["uq_mssql_guid", "uq_mssql_code"]),
    );
  });

  it("lists an XML index with its kind and its definition", async () => {
    const described = await describeTable("mssql_master");

    expect(described.indexes).toContainEqual(
      expect.objectContaining({ name: "idx_mssql_xml", kind: "XML" }),
    );
    expect(described.ddl).toContain(
      "CREATE PRIMARY XML INDEX [idx_mssql_xml] ON [dbo].[mssql_master] ([col_xml]);",
    );
  });

  it("lists a secondary XML index after the primary one it uses", async () => {
    const described = await describeTable(xmlTable);

    expect(described.indexes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ name: `px_${xmlTable}`, kind: "XML" }),
        expect.objectContaining({ name: `sxp_${xmlTable}`, kind: "XML" }),
      ]),
    );
    const ddl = described.ddl ?? "";
    expect(ddl).toContain(
      `CREATE PRIMARY XML INDEX [px_${xmlTable}] ON [dbo].[${xmlTable}] ([doc]);`,
    );
    expect(ddl).toContain(
      `CREATE XML INDEX [sxp_${xmlTable}] ON [dbo].[${xmlTable}] ([doc]) USING XML INDEX [px_${xmlTable}] FOR PATH;`,
    );
    expect(ddl.indexOf(`[px_${xmlTable}] ON`)).toBeLessThan(
      ddl.indexOf(`[sxp_${xmlTable}] ON`),
    );
  });
});
