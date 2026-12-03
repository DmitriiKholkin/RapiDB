import { request } from "node:http";
import {
  Client,
  StreamableHTTPClientTransport,
} from "@modelcontextprotocol/client";
import * as mssql from "mssql";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import {
  TEST_ADMIN_CONNECTION_SEEDS,
  TEST_CONNECTION_SEEDS,
} from "../../contracts/testingContracts";
import { NATIVE_TARGETS } from "../shared/mcpNativeSql";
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

const TABLE = "mcp_cancel_probe";
const QUALIFIED = `[${NATIVE_TARGETS.mssql.schema}].[${TABLE}]`;

// A read blocked by another session's uncommitted write waits on SQL Server
// until something cancels it. Once the MCP client has given up, that has to
// be RapiDB, at once, not its own time limit 30 s later.
describe("MCP cancellation reaches SQL Server", () => {
  const exposed: StoredConnectionConfig = {
    ...(TEST_CONNECTION_SEEDS.mssql.connection as StoredConnectionConfig),
    id: "live-mssql-cancel",
    name: "Live mssql cancel",
    mcpAccess: "readOnly",
  };
  let app: mssql.ConnectionPool;
  let admin: mssql.ConnectionPool;
  let holder: mssql.Transaction;
  let holderSession: number;
  let stack: McpStack;
  const clients: Client[] = [];

  // Requests of any session that wait for a lock of the session holding it.
  // Read as sa: a login without VIEW SERVER STATE sees only its own sessions.
  async function blockedRequests(): Promise<number> {
    const result = await admin
      .request()
      .input("holder", mssql.Int, holderSession)
      .query<{ n: number }>(
        "SELECT COUNT(*) AS n FROM sys.dm_exec_requests WHERE blocking_session_id = @holder AND wait_type LIKE N'LCK[_]%'",
      );
    return result.recordset[0]?.n ?? -1;
  }

  async function expectNoBlockedRequestSoon(): Promise<void> {
    // Far below the 30 s MCP time limit, which would also end it.
    await vi.waitFor(async () => expect(await blockedRequests()).toBe(0), {
      timeout: 3_000,
      interval: 100,
    });
  }

  beforeAll(async () => {
    const target = NATIVE_TARGETS.mssql;
    app = await new mssql.ConnectionPool({
      server: target.host,
      port: target.port,
      user: target.user,
      password: target.password,
      database: target.database,
      options: { encrypt: true, trustServerCertificate: true },
    }).connect();
    const adminSeed = TEST_ADMIN_CONNECTION_SEEDS.mssql?.connection;
    admin = await new mssql.ConnectionPool({
      server: "127.0.0.1",
      port: adminSeed?.port ?? 1433,
      user: adminSeed?.username ?? "sa",
      password: adminSeed?.password ?? "",
      database: "master",
      options: { encrypt: true, trustServerCertificate: true },
    }).connect();
    await app
      .request()
      .batch(
        `IF OBJECT_ID(N'${QUALIFIED}', N'U') IS NOT NULL DROP TABLE ${QUALIFIED}; CREATE TABLE ${QUALIFIED} (id int PRIMARY KEY, v int NOT NULL); INSERT INTO ${QUALIFIED} VALUES (1, 1);`,
      );
    holder = new mssql.Transaction(app);
    await holder.begin();
    const locked = await new mssql.Request(holder).query<{ spid: number }>(
      `UPDATE ${QUALIFIED} SET v = 2 WHERE id = 1; SELECT @@SPID AS spid;`,
    );
    holderSession = locked.recordset[0].spid;
    stack = await startMcpStack([exposed]);
  }, 120_000);

  afterAll(async () => {
    for (const client of clients) await client.close().catch(() => undefined);
    await stack?.dispose();
    await holder?.rollback().catch(() => undefined);
    await app
      ?.request()
      .batch(
        `IF OBJECT_ID(N'${QUALIFIED}', N'U') IS NOT NULL DROP TABLE ${QUALIFIED};`,
      )
      .catch(() => undefined);
    await app?.close().catch(() => undefined);
    await admin?.close().catch(() => undefined);
  });

  it("cancels run_query when a 2025-era client times out", async () => {
    // The SDK's default era: a timeout sends notifications/cancelled in a
    // request of its own and leaves the call's HTTP request open.
    const client = new Client({ name: "rapidb-live-cancel", version: "1.0.0" });
    await client.connect(
      new StreamableHTTPClientTransport(new URL(stack.server.url), {
        requestInit: { headers: { Authorization: `Bearer ${stack.token}` } },
      }),
    );
    clients.push(client);
    const pending = client.callTool(
      {
        name: "run_query",
        arguments: {
          connectionId: exposed.id,
          query: `SELECT v FROM ${QUALIFIED} WHERE id = 1`,
        },
      },
      { timeout: 2_000 },
    );
    void pending.catch(() => undefined);
    await vi.waitFor(async () => expect(await blockedRequests()).toBe(1), {
      timeout: 2_000,
      interval: 50,
    });

    await expect(pending).rejects.toThrow();
    await expectNoBlockedRequestSoon();
    expect(stack.logs.map((record) => record.message)).toContainEqual(
      expect.stringMatching(
        /^MCP run_query on "Live mssql cancel": failed after \d+ ms: cancelled by the client$/,
      ),
    );
  });

  it("cancels read_table when the client closes the HTTP request", async () => {
    const body = JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: {
        name: "read_table",
        arguments: {
          connectionId: exposed.id,
          database: NATIVE_TARGETS.mssql.database,
          schema: NATIVE_TARGETS.mssql.schema,
          table: TABLE,
        },
      },
    });
    const outgoing = request({
      host: "127.0.0.1",
      port: stack.server.port,
      method: "POST",
      path: "/mcp",
      headers: {
        authorization: `Bearer ${stack.token}`,
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        "content-length": String(Buffer.byteLength(body)),
      },
    });
    outgoing.on("error", () => undefined);
    outgoing.end(body);
    await vi.waitFor(async () => expect(await blockedRequests()).toBe(1), {
      timeout: 5_000,
      interval: 50,
    });

    outgoing.destroy();

    await expectNoBlockedRequestSoon();
    expect(stack.logs.map((record) => record.message)).toContainEqual(
      expect.stringMatching(
        /^MCP read_table on "Live mssql cancel": failed after \d+ ms: cancelled by the client$/,
      ),
    );
  });

  // The client destroys the socket and sends nothing else. Each round runs
  // after a successful call, as a client that goes on working would.
  it("cancels run_query every time the client destroys the socket", async () => {
    const call = (id: number, query: string) => {
      const body = JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: "tools/call",
        params: {
          name: "run_query",
          arguments: { connectionId: exposed.id, query },
        },
      });
      let outgoing: ReturnType<typeof request> | undefined;
      const response = new Promise<string>((resolve) => {
        outgoing = request(
          {
            host: "127.0.0.1",
            port: stack.server.port,
            method: "POST",
            path: "/mcp",
            agent: false,
            headers: {
              authorization: `Bearer ${stack.token}`,
              "content-type": "application/json",
              accept: "application/json, text/event-stream",
              "mcp-protocol-version": "2025-06-18",
              "content-length": String(Buffer.byteLength(body)),
            },
          },
          (incoming) => {
            let text = "";
            incoming.on("data", (chunk) => {
              text += chunk;
            });
            incoming.on("end", () => resolve(text));
            incoming.on("error", () => resolve(text));
          },
        );
        outgoing.on("error", () => resolve(""));
        outgoing.end(body);
      });
      return { response, destroy: () => outgoing?.destroy() };
    };

    for (let round = 1; round <= 4; round++) {
      const blocked = call(
        1000 + round,
        `SELECT COUNT(*) AS n FROM ${QUALIFIED}`,
      );
      try {
        // Without a blocked request there is nothing to cancel: fail.
        await vi.waitFor(async () => expect(await blockedRequests()).toBe(1), {
          timeout: 5_000,
          interval: 50,
        });
      } finally {
        blocked.destroy();
      }
      await blocked.response;
      await expectNoBlockedRequestSoon();
      expect(await call(2000 + round, "SELECT 1 AS alive").response).toContain(
        "alive",
      );
    }
  }, 60_000);
});
