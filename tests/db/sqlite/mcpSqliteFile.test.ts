import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { copyFile, link, rename, rm, stat } from "node:fs/promises";
import { createRequire } from "node:module";
import { join } from "node:path";
import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { SQLiteDriver } from "../../../src/extension/dbDrivers/sqlite";
import { sqliteFileIdentity } from "../../../src/extension/dbDrivers/sqliteFileIdentity";
import { MCP_LIMITS } from "../../../src/extension/mcp/mcpLimits";
import { setMcpWriteConfirmation } from "../../../src/extension/mcp/mcpWriteConfirmation";
import { materializeSqliteFixture } from "../../runtime/liveDbOrchestration";
import { createProjectTempDir } from "../../runtime/tempDirectories";
import { type McpStack, startMcpStack } from "../shared/mcpStack";

// better-sqlite3 has no type declarations in this repo.
const SqliteDatabase = createRequire(import.meta.url)("better-sqlite3") as new (
  filePath: string,
  options?: { readonly?: boolean; timeout?: number },
) => {
  pragma(statement: string): unknown;
  prepare(sql: string): { get(): unknown; all(): unknown[] };
  exec(sql: string): void;
  close(): void;
};

vi.mock("vscode", async () => {
  const { createMockVscodeModule } = await import("../../support/mockVscode");
  return createMockVscodeModule().module;
});
vi.mock("../../../src/extension/panels/webviewShell", () => ({
  APP_WEBVIEW_SHELL_LAYOUT: {},
  MONACO_SCROLLBAR_STYLES: "",
  WEBVIEW_SCROLLBAR_STYLES: "",
}));

async function fileSize(path: string): Promise<number | "absent"> {
  if (!existsSync(path)) return "absent";
  return (await stat(path)).size;
}

async function waitForReadLock(filePath: string): Promise<void> {
  const probe = new SqliteDatabase(filePath, { timeout: 0 });
  try {
    await vi.waitFor(
      () => {
        let locked = false;
        try {
          probe.exec("BEGIN EXCLUSIVE");
          probe.exec("ROLLBACK");
        } catch (error) {
          if ((error as { code?: string }).code !== "SQLITE_BUSY") throw error;
          locked = true;
        }
        expect(locked).toBe(true);
      },
      { interval: 10, timeout: 5000 },
    );
  } finally {
    probe.close();
  }
}

function workerChildren(): number[] {
  const listing = execFileSync("ps", ["-axo", "pid=,ppid=,command="], {
    encoding: "utf8",
  });
  return listing
    .split("\n")
    .map((line) => line.trim().split(/\s+/))
    .filter(
      (parts) =>
        parts.length > 2 &&
        Number(parts[1]) === process.pid &&
        /sqliteWorker/.test(parts.slice(2).join(" ")),
    )
    .map((parts) => Number(parts[0]));
}

describe("SQLite file database through MCP", () => {
  let stack: McpStack | undefined;
  let copied: string | undefined;

  afterAll(async () => {
    await stack?.dispose();
    if (copied) await rm(copied, { force: true });
  });

  it("reads through MCP while the owner writes in WAL mode, and the file alone keeps every row", async () => {
    const fixture = await materializeSqliteFixture();
    const filePath = fixture.filePath;
    const walPath = `${filePath}-wal`;
    const shmPath = `${filePath}-shm`;

    const seed = new SqliteDatabase(filePath);
    seed.pragma("journal_mode = WAL");
    const before = Number(
      (
        seed.prepare("SELECT COUNT(*) AS n FROM pagination_rows").get() as {
          n: number;
        }
      ).n,
    );
    seed.close();

    const id = "live-sqlite-wal";
    const sibling = "live-sqlite-wal-sibling";
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        name: "Live SQLite WAL",
        mcpAccess: "readOnly",
      } as never,
      {
        ...fixture.connection,
        id: sibling,
        name: "Live SQLite WAL sibling",
        mcpAccess: "readOnly",
      } as never,
    ]);

    const mcpBefore = await stack.call("run_query", {
      connectionId: id,
      query: "SELECT COUNT(*) AS n FROM pagination_rows",
    });
    expect(mcpBefore.isError).toBe(false);
    expect(mcpBefore.data.rows).toEqual([[before]]);
    const sizesAfterRead = {
      wal: await fileSize(walPath),
      shm: await fileSize(shmPath),
    };

    // The owner's own handle, opened by the user the way the explorer does.
    await stack.manager.connectTo(id, "explicit");
    const owner = stack.manager.getDriver(id);
    if (!owner) throw new Error("expected the owner's SQLite session");
    const written = await owner.query(
      "INSERT INTO pagination_rows (id, page_group, title, created_at) VALUES (9001, 9, 'owner row', '2026-02-01 00:00:00')",
    );
    expect(written.error).toBeUndefined();
    const sizesAfterWrite = {
      wal: await fileSize(walPath),
      shm: await fileSize(shmPath),
    };

    // MCP reads through its own process and sees what the owner committed.
    const mcpAfter = await stack.call("run_query", {
      connectionId: id,
      query: "SELECT COUNT(*) AS n FROM pagination_rows",
    });
    expect(mcpAfter.data.rows).toEqual([[before + 1]]);

    // The owner's handle stays open; MCP's session is closed now.
    await stack.tools.closeSessions();
    expect(stack.tools.sqliteSessionCount).toBe(0);
    const sizesWithOwnerOpen = {
      wal: await fileSize(walPath),
      shm: await fileSize(shmPath),
    };

    // Once the last handle closes, SQLite checkpoints the WAL into the file.
    for (const connectionId of [id, sibling]) {
      const reply = await stack.call("run_query", {
        connectionId,
        query: "SELECT COUNT(*) AS n FROM pagination_rows",
      });
      expect(reply.data.rows).toEqual([[before + 1]]);
    }
    expect(stack.tools.sqliteSessionCount).toBe(2);
    await stack.manager.disconnectFrom(id);
    expect(stack.tools.sqliteSessionCount).toBe(0);
    const sizesAfterClose = {
      wal: await fileSize(walPath),
      shm: await fileSize(shmPath),
    };
    expect(sizesAfterClose.wal === "absent" || sizesAfterClose.wal === 0).toBe(
      true,
    );

    // The main file on its own, copied away from its -wal, holds every row.
    copied = join(filePath, "..", "main-only.db");
    await copyFile(filePath, copied);
    const alone = new SqliteDatabase(copied, { readonly: true });
    const aloneCount = Number(
      (
        alone.prepare("SELECT COUNT(*) AS n FROM pagination_rows").get() as {
          n: number;
        }
      ).n,
    );
    alone.close();
    expect(aloneCount).toBe(before + 1);

    console.log(
      `[mcp-matrix:sqlite-wal] sizes after first read ${JSON.stringify(sizesAfterRead)}; ` +
        `after owner write ${JSON.stringify(sizesAfterWrite)}; ` +
        `after MCP close with owner open ${JSON.stringify(sizesWithOwnerOpen)}; ` +
        `after owner disconnect ${JSON.stringify(sizesAfterClose)}`,
    );
    await stack.dispose();
    stack = undefined;
  }, 120_000);

  it("keeps a write through the owner's handle working while MCP reads the same file", async () => {
    const fixture = await materializeSqliteFixture();
    const id = "live-sqlite-rollback";
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        name: "Live SQLite rollback",
        mcpAccess: "readOnly",
      } as never,
    ]);
    await stack.manager.connectTo(id, "explicit");
    const owner = stack.manager.getDriver(id);
    if (!owner) throw new Error("expected the owner's SQLite session");

    // A read still running when the owner writes: started first, then the write.
    let readDone = false;
    const slowRead = stack
      .call("run_query", {
        connectionId: id,
        query:
          "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 12000000) SELECT COUNT(*) AS n FROM c WHERE EXISTS (SELECT 1 FROM pagination_rows)",
      })
      .then((reply) => {
        readDone = true;
        return reply;
      });
    await waitForReadLock(fixture.filePath);
    const readRunningAtWrite = !readDone;
    const startedAt = Date.now();
    const write = await owner.query(
      "INSERT INTO pagination_rows (id, page_group, title, created_at) VALUES (9002, 9, 'owner during read', '2026-02-01 00:00:00')",
    );
    const writeMs = Date.now() - startedAt;
    const read = await slowRead;

    expect(readRunningAtWrite).toBe(true);
    expect(write.error).toBeUndefined();
    expect(read.isError).toBe(false);
    expect(read.data.rows).toEqual([[12000000]]);
    console.log(
      `[mcp-matrix:sqlite-rollback] owner write took ${writeMs} ms while MCP read ran (still running: ${readRunningAtWrite}); MCP read reply ${read.elapsedMs} ms; MCP read limit ${MCP_LIMITS.sqliteRollbackJournalMs} ms`,
    );
  }, 120_000);

  it("refuses run_query on an in-memory database and answers the schema tools", async () => {
    const id = "live-sqlite-memory";
    stack = await startMcpStack([
      {
        id,
        name: "Live SQLite memory",
        type: "sqlite",
        filePath: ":memory:",
        mcpAccess: "readOnly",
      } as never,
    ]);

    const refused = await stack.call("run_query", {
      connectionId: id,
      query: "SELECT 1 AS one",
    });
    expect(refused.isError).toBe(true);
    expect(String(refused.data.error)).toMatch(
      /run_query is not available for in-memory SQLite databases/,
    );

    const databases = await stack.call("list_databases", { connectionId: id });
    expect(databases.isError).toBe(false);
    expect(databases.data.databases).toEqual(["main"]);
    const schemas = await stack.call("list_schemas", {
      connectionId: id,
      database: "main",
    });
    expect(schemas.data.schemas).toEqual(["main"]);

    // The owner creates a table and two rows in the in-memory database.
    await stack.manager.connectTo(id, "explicit");
    const owner = stack.manager.getDriver(id);
    if (!owner) throw new Error("expected the owner's SQLite session");
    await owner.query(
      "CREATE TABLE mem_t (id INTEGER PRIMARY KEY, label TEXT)",
    );
    await owner.query("INSERT INTO mem_t VALUES (1, 'a'), (2, 'b')");
    const truth = (
      (await owner.query("SELECT COUNT(*) AS n FROM mem_t")).rows[0] as Record<
        string,
        unknown
      >
    ).__col_0;

    const objects = await stack.call("list_objects", {
      connectionId: id,
      database: "main",
      schema: "main",
    });
    expect(objects.data.objects).toContainEqual({
      name: "mem_t",
      type: "table",
    });

    const page = await stack.call("read_table", {
      connectionId: id,
      database: "main",
      schema: "main",
      table: "mem_t",
      includeTotalCount: true,
    });
    console.log(
      `[mcp-matrix:sqlite-memory] owner count ${String(truth)}; read_table reply ${page.text.slice(0, 200)}`,
    );
    expect(page.isError).toBe(false);
    expect(Number(page.data.totalCount)).toBe(Number(truth));
  }, 120_000);

  it("refuses an HTTP request without a valid token, a foreign Host, a foreign Origin, and an oversized body", async () => {
    const id = "live-sqlite-http";
    const fixture = await materializeSqliteFixture();
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        mcpAccess: "readOnly",
      } as never,
    ]);
    const body = JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/list",
      params: {},
    });
    const withToken = { authorization: `Bearer ${stack.token}` };

    const noToken = await stack.rawPost({ body });
    expect(noToken.status).toBe(401);
    expect(noToken.body).toContain("A valid bearer token is required.");

    const wrongToken = await stack.rawPost({
      body,
      headers: { authorization: "Bearer not-the-token" },
    });
    expect(wrongToken.status).toBe(401);

    const badHost = await stack.rawPost({
      body,
      headers: withToken,
      host: "evil.example:1",
    });
    expect(badHost.status).toBe(403);
    expect(badHost.body).toContain("Host is not allowed.");

    const badOrigin = await stack.rawPost({
      body,
      headers: { ...withToken, origin: "https://evil.example" },
    });
    expect(badOrigin.status).toBe(403);
    expect(badOrigin.body).toContain("Origin is not allowed.");

    const loopbackOrigin = await stack.rawPost({
      body,
      headers: { ...withToken, origin: "http://localhost:5173" },
    });
    expect(loopbackOrigin.status).not.toBe(403);

    const oversized = await stack.rawPost({
      body: `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"pad":"${"a".repeat(
        MCP_LIMITS.requestBodyBytes,
      )}"}}`,
      headers: withToken,
    });
    console.log(
      `[mcp-matrix:sqlite-http] oversized body (${MCP_LIMITS.requestBodyBytes + 100} bytes) answered with status ${oversized.status}: ${oversized.body.slice(0, 120)}`,
    );
    expect(oversized.status).not.toBe(200);
    expect(oversized.body).not.toContain("tools");
  }, 120_000);

  it("ends the SQLite worker processes it started when the server stops", async () => {
    const fixture = await materializeSqliteFixture();
    const id = "live-sqlite-workers";
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        mcpAccess: "readOnly",
      } as never,
    ]);
    const before = workerChildren().length;
    const reply = await stack.call("run_query", {
      connectionId: id,
      query: "SELECT COUNT(*) AS n FROM pagination_rows",
    });
    expect(reply.isError).toBe(false);
    const running = workerChildren().length;
    expect(running).toBeGreaterThan(before);

    await stack.dispose();
    stack = undefined;
    const deadline = Date.now() + 10_000;
    while (workerChildren().length > before && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    expect(workerChildren().length).toBe(before);
  }, 120_000);
});

describe("SQLite file writes through MCP", () => {
  let stack: McpStack | undefined;

  afterEach(async () => {
    setMcpWriteConfirmation(undefined);
    await stack?.dispose();
    stack = undefined;
  });

  // A file of the test's own, with a table of its own: the shared seed file
  // is never written to.
  async function privateDatabase(journal: "wal" | "delete") {
    const directory = await createProjectTempDir("db-sqlite", "mcp-write-");
    const fixture = await materializeSqliteFixture(join(directory, "w.db"));
    const handle = new SqliteDatabase(fixture.filePath);
    handle.pragma(`journal_mode = ${journal}`);
    handle.exec(
      "CREATE TABLE mcp_write_probe (id INTEGER PRIMARY KEY, note TEXT NOT NULL)",
    );
    handle.close();
    return fixture;
  }

  function probeRows(filePath: string): unknown[] {
    const reader = new SqliteDatabase(filePath, { readonly: true });
    try {
      return reader
        .prepare("SELECT id, note FROM mcp_write_probe ORDER BY id")
        .all();
    } finally {
      reader.close();
    }
  }

  it("returns the raw database error and one rollback note for a failed SQLite script", async () => {
    const fixture = await privateDatabase("delete");
    const config = {
      ...fixture.connection,
      id: "sqlite-script-rollback",
      mcpAccess: "readWrite" as const,
    };
    const seed = new SqliteDatabase(fixture.filePath);
    try {
      seed.exec(
        "CREATE TABLE hk_rollback (id INTEGER PRIMARY KEY); INSERT INTO hk_rollback VALUES (1)",
      );
      stack = await startMcpStack([config]);
      setMcpWriteConfirmation(async () => true);
      const reply = await stack.call("execute_write", {
        connectionId: config.id,
        statement:
          "INSERT INTO hk_rollback VALUES (2); INSERT INTO hk_rollback VALUES (1);",
      });
      expect(reply.isError).toBe(true);
      expect(reply.data).toEqual({
        outcome: "failed",
        error: "UNIQUE constraint failed: hk_rollback.id",
        note: "The database reported this error. Nothing took effect: SQLite rolled the statement back, with the statements before it in the same script.",
      });
      expect(seed.prepare("SELECT id FROM hk_rollback").all()).toEqual([
        { id: 1 },
      ]);
    } finally {
      seed.exec("DROP TABLE IF EXISTS hk_rollback");
      seed.close();
    }
  });

  it("writes only to the file even when an editor TEMP table shadows the target", async () => {
    const fixture = await privateDatabase("delete");
    const config = {
      ...fixture.connection,
      id: "isolated-write",
      mcpAccess: "readWrite" as const,
    };
    stack = await startMcpStack([config]);
    await stack.manager.connectTo(config.id, "explicit");
    const editor = stack.manager.getDriver(config.id);
    if (!editor) throw new Error("expected an editor session");
    await editor.query("CREATE TEMP TABLE mcp_write_probe (id, note)");
    setMcpWriteConfirmation(async () => true);
    const result = await stack.call("execute_write", {
      connectionId: config.id,
      statement: "INSERT INTO mcp_write_probe VALUES (1, 'file')",
    });
    expect(result.data).toMatchObject({ outcome: "applied", affectedRows: 1 });
    expect(probeRows(fixture.filePath)).toEqual([{ id: 1, note: "file" }]);
    expect(
      (await editor.query("SELECT id FROM temp.mcp_write_probe")).rows,
    ).toEqual([]);
  }, 120_000);

  it("recognizes hard links and refuses a replacement at lazy open", async () => {
    const fixture = await privateDatabase("delete");
    const original = `${fixture.filePath}.original`;
    const originalIdentity = sqliteFileIdentity(fixture.filePath);
    expect(originalIdentity).toMatch(/^stat:/);
    await link(fixture.filePath, original);
    expect(sqliteFileIdentity(original)).toBe(originalIdentity);

    const writer = new SQLiteDriver({
      ...fixture.connection,
      expectedFileIdentity: originalIdentity,
    });
    const replacement = `${fixture.filePath}.replacement`;
    await copyFile(fixture.filePath, replacement);
    await rename(replacement, fixture.filePath);
    expect(sqliteFileIdentity(fixture.filePath)).not.toBe(originalIdentity);
    try {
      await expect(writer.connect()).rejects.toThrow(
        /file changed before it was opened/i,
      );
      expect(writer.isConnected()).toBe(false);
    } finally {
      await writer.disconnect();
    }
  }, 120_000);

  it("writes without 'database is locked' while MCP's own process reads a rollback-journal file", async () => {
    const fixture = await privateDatabase("delete");
    const id = "live-sqlite-write-rollback";
    const sibling = `${id}-ro`;
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        name: "Writes",
        mcpAccess: "readWrite",
      } as never,
      {
        ...fixture.connection,
        id: sibling,
        name: "Same file, read only",
        mcpAccess: "readOnly",
      } as never,
    ]);
    setMcpWriteConfirmation(async () => true);
    // A read of MCP's own process is still running on the file.
    const slowRead = stack.call("run_query", {
      connectionId: sibling,
      query:
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 12000000) SELECT COUNT(*) AS n FROM c WHERE NOT EXISTS (SELECT 1 FROM mcp_write_probe)",
    });
    await waitForReadLock(fixture.filePath);
    expect(stack.tools.sqliteSessionCount).toBe(1);

    const startedAt = Date.now();
    const reply = await stack.call("execute_write", {
      connectionId: id,
      statement: "INSERT INTO mcp_write_probe (id, note) VALUES (1, 'written')",
    });
    const writeMs = Date.now() - startedAt;
    const read = await slowRead;

    expect(reply.isError, reply.text).toBe(false);
    expect(reply.data).toMatchObject({ outcome: "applied", affectedRows: 1 });
    expect(reply.text).not.toMatch(/locked/i);
    expect(read.isError, read.text).toBe(false);
    expect(read.data.rows).toEqual([[12000000]]);
    expect(probeRows(fixture.filePath)).toEqual([{ id: 1, note: "written" }]);
    console.log(
      `[mcp-matrix:sqlite-write-rollback] write took ${writeMs} ms while MCP's read ran; read answered ${read.text.slice(0, 120)}`,
    );
  }, 120_000);

  it("leaves a WAL-mode file complete on disconnect after a confirmed write", async () => {
    const fixture = await privateDatabase("wal");
    const id = "live-sqlite-write-wal";
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        name: "Writes",
        mcpAccess: "readWrite",
      } as never,
    ]);
    setMcpWriteConfirmation(async () => true);
    expect(
      (await stack.call("run_query", { connectionId: id, query: "SELECT 1" }))
        .isError,
    ).toBe(false);

    const reply = await stack.call("execute_write", {
      connectionId: id,
      statement: "INSERT INTO mcp_write_probe (id, note) VALUES (1, 'wal')",
    });
    expect(reply.data).toMatchObject({ outcome: "applied", affectedRows: 1 });
    // MCP reads again next to the user's session.
    const after = await stack.call("run_query", {
      connectionId: id,
      query: "SELECT COUNT(*) FROM mcp_write_probe",
    });
    expect(after.data.rows).toEqual([[1]]);
    expect(stack.tools.sqliteSessionCount).toBe(1);

    await stack.manager.disconnectFrom(id);
    const wal = await fileSize(`${fixture.filePath}-wal`);
    expect(wal === "absent" || wal === 0).toBe(true);
    const alone = join(fixture.filePath, "..", "alone.db");
    await copyFile(fixture.filePath, alone);
    expect(probeRows(alone)).toEqual([{ id: 1, note: "wal" }]);
  }, 120_000);

  it("reports a write that ran into the operation timeout as outcome unknown", async () => {
    const fixture = await privateDatabase("wal");
    const id = "live-sqlite-write-timeout";
    stack = await startMcpStack([
      {
        ...fixture.connection,
        id,
        name: "Writes",
        mcpAccess: "readWrite",
      } as never,
    ]);
    stack.store.setTimeoutSettings({ dbOperationTimeoutSeconds: 1 });
    setMcpWriteConfirmation(async () => true);

    const reply = await stack.call("execute_write", {
      connectionId: id,
      statement:
        "INSERT INTO mcp_write_probe (id, note) SELECT 7, 'slow' FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200000000) SELECT COUNT(*) FROM c)",
    });

    expect(reply.isError).toBe(true);
    expect(reply.data).toEqual({
      outcome: "unknown",
      error: expect.stringMatching(/^Outcome unknown: check the database\./),
    });
    expect(reply.elapsedMs).toBeLessThan(15_000);
  }, 120_000);

  it("refuses execute_write on an in-memory database and keeps its data", async () => {
    const id = "live-sqlite-write-memory";
    stack = await startMcpStack([
      {
        id,
        name: "Memory",
        type: "sqlite",
        filePath: ":memory:",
        mcpAccess: "readWrite",
      } as never,
    ]);
    const asked: string[] = [];
    setMcpWriteConfirmation(async (request) => {
      asked.push(request.statement);
      return true;
    });
    await stack.manager.connectTo(id, "explicit");
    const owner = stack.manager.getDriver(id);
    if (!owner) throw new Error("expected the owner's SQLite session");
    await owner.query("CREATE TABLE kept (id INTEGER)");
    await owner.query("INSERT INTO kept VALUES (1)");

    const reply = await stack.call("execute_write", {
      connectionId: id,
      statement: "DELETE FROM kept",
    });

    expect(String(reply.data.error)).toMatch(
      /execute_write is not available for in-memory SQLite databases/,
    );
    expect(asked).toEqual([]);
    expect((await owner.query("SELECT COUNT(*) FROM kept")).rows[0]).toEqual({
      __col_0: 1,
    });
  }, 120_000);
});
