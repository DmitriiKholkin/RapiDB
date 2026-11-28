import "./harness";
import { randomUUID } from "node:crypto";
import net from "node:net";
import { fireEvent, screen, waitFor, within } from "@testing-library/react";
import { createClient, RESP_TYPES } from "redis";
import { describe, expect, it, vi } from "vitest";
import { REDIS_ALL_KEYS_TABLE } from "../../src/extension/dbDrivers/redisKeyspace";
import { TablePanel } from "../../src/extension/panels/tablePanel";
import {
  executePreparedApplyPlan,
  prepareApplyChangesPlan,
} from "../../src/extension/table/tableMutationExecution";
import { TableMutationService } from "../../src/extension/table/tableMutationService";
import { logger } from "../../src/extension/utils/logger";
import { NULL_SENTINEL } from "../../src/shared/tableTypes";
import type {
  ApplyResultPayload,
  TableMutationPreviewPayload,
} from "../../src/shared/webviewContracts";
import type { WorkflowMessageEnvelope } from "./bridge/fakeWebviewPanel";
import type { BridgeSession } from "./bridge/hostWebviewBridge";
import { workflowState } from "./harness";
import redisScenario from "./scenarios/redisScenario";
import { getBodyCell } from "./tableUi";
import type { WorkflowContext } from "./workflowContext";

vi.doUnmock("../../src/webview/components/table/TableGrid");
vi.doMock("../../src/webview/components/MonacoEditor", () => ({
  MonacoEditor: ({
    initialValue,
    ariaLabel,
    readOnly,
    onChange,
  }: {
    initialValue?: string;
    ariaLabel?: string;
    readOnly?: boolean;
    onChange?: (value: string) => void;
  }) => (
    <textarea
      aria-label={ariaLabel}
      defaultValue={initialValue}
      readOnly={readOnly}
      onChange={(event) => onChange?.(event.target.value)}
    />
  ),
}));

const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`;
const array = (values: string[]) =>
  `*${values.length}\r\n${values.map(bulk).join("")}`;

class InsertRespServer {
  readonly commands: string[][] = [];
  readonly sockets = new Set<net.Socket>();
  readonly rows = new Map<string, { value: string | string[]; ttl: number }>();
  rejectNextSet = false;
  readonly server = net.createServer((socket) => {
    this.sockets.add(socket);
    socket.on("close", () => this.sockets.delete(socket));
    socket.on("error", () => undefined);
    let input = Buffer.alloc(0);
    socket.on("data", (data) => {
      input = Buffer.concat([input, Buffer.from(data)]);
      while (input.length) {
        const parsed = this.parse(input);
        if (!parsed) break;
        input = input.subarray(parsed.consumed);
        this.commands.push(parsed.args);
        socket.write(this.reply(parsed.args));
      }
    });
  });

  private parse(input: Buffer) {
    const firstEnd = input.indexOf("\r\n");
    if (firstEnd === -1) return undefined;
    const count = Number(input.subarray(1, firstEnd).toString());
    let offset = firstEnd + 2;
    const args: string[] = [];
    for (let index = 0; index < count; index++) {
      const end = input.indexOf("\r\n", offset);
      if (end === -1) return undefined;
      const length = Number(input.subarray(offset + 1, end).toString());
      offset = end + 2;
      if (input.length < offset + length + 2) return undefined;
      args.push(input.subarray(offset, offset + length).toString());
      offset += length + 2;
    }
    return { args, consumed: offset };
  }

  private reply(args: string[]) {
    const row = this.rows.get(args[1]);
    switch (args[0]) {
      case "HELLO":
        return "%1\r\n+server\r\n+redis\r\n";
      case "SCAN":
        return `*2\r\n${bulk("0")}${array([...this.rows.keys()])}`;
      case "TYPE":
        return `+${Array.isArray(row?.value) ? "list" : "string"}\r\n`;
      case "GET":
        return row ? bulk(String(row.value)) : "$-1\r\n";
      case "GETRANGE":
        return bulk(
          Buffer.from(row ? String(row.value) : "")
            .subarray(Number(args[2]), Number(args[3]) + 1)
            .toString(),
        );
      case "STRLEN":
        return `:${row ? Buffer.byteLength(String(row.value)) : 0}\r\n`;
      case "LLEN":
        return `:${Array.isArray(row?.value) ? row.value.length : 0}\r\n`;
      case "EVAL_RO":
        // The fixture supports the bounded listpack fallback, not Lua reads.
        return "-NOPERM this user has no permissions to run the 'eval_ro' command\r\n";
      case "OBJECT":
        return Array.isArray(this.rows.get(args[2])?.value)
          ? bulk("listpack")
          : "$-1\r\n";
      case "MEMORY":
        return this.rows.has(args[2]) ? ":128\r\n" : "$-1\r\n";
      case "LRANGE":
        return array(row?.value as string[]);
      case "TTL":
        return `:${row?.ttl ?? -2}\r\n`;
      case "EVAL": {
        const keyCount = Number(args[2]);
        const source = args[3];
        const target = args[4];
        const arg = (index: number) => args[2 + keyCount + index];
        const stored = this.rows.get(source);
        if (!stored) return ":0\r\n";
        if (source !== target && this.rows.has(target)) return ":-1\r\n";
        if (Array.isArray(stored.value) || arg(1) !== "string")
          return ":-2\r\n";
        if (arg(7) === "1" && stored.value !== arg(2)) return ":-3\r\n";
        if (arg(3) === "1") stored.value = JSON.parse(arg(4));
        if (arg(5) === "persist") stored.ttl = -1;
        if (arg(5) === "set") stored.ttl = Number(arg(6));
        this.rows.delete(source);
        this.rows.set(target, stored);
        return ":1\r\n";
      }
      case "SET": {
        if (this.rejectNextSet) {
          this.rejectNextSet = false;
          return "-ERR injected insert failure\r\n";
        }
        if (args.includes("NX") && row) return "$-1\r\n";
        const ex = args.indexOf("EX");
        this.rows.set(args[1], {
          value: args[2],
          ttl: ex < 0 ? -1 : Number(args[ex + 1]),
        });
        return "+OK\r\n";
      }
      default:
        return "+OK\r\n";
    }
  }

  async listen() {
    await new Promise<void>((resolve) =>
      this.server.listen(0, "127.0.0.1", resolve),
    );
    return (this.server.address() as net.AddressInfo).port;
  }

  async close() {
    for (const socket of this.sockets) socket.destroy();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}

async function withTable(
  structured: boolean,
  run: (
    server: InsertRespServer,
    context: WorkflowContext,
    session: BridgeSession,
  ) => Promise<void>,
  withInsertDraft = true,
  seedValues: Array<string | string[]> = [structured ? ["seed"] : "seed"],
) {
  vi.spyOn(logger, "error").mockReturnValue(new Error("logged"));
  const server = new InsertRespServer();
  seedValues.forEach((value, index) => {
    const key = index === 0 ? "drafts:seed" : `drafts:seed-${index}`;
    server.rows.set(key, { value, ttl: -1 });
  });
  try {
    await withRedisGrid(
      await server.listen(),
      withInsertDraft,
      (context, session) => run(server, context, session),
    );
  } finally {
    await server.close();
  }
}

async function withRedisGrid(
  port: number,
  withInsertDraft: boolean,
  run: (context: WorkflowContext, session: BridgeSession) => Promise<void>,
  table = "drafts",
  seedKey: string | null = `${table}:seed`,
) {
  const scenario = redisScenario();
  scenario.buildConnection = () => ({
    id: "redis-null-draft",
    name: "Redis NULL draft",
    type: "redis",
    host: "127.0.0.1",
    port,
  });
  scenario.tableFixture.table = table;
  const { bootstrapWorkflowContext } = await import("./workflowContext");
  delete window.__vscode;
  TablePanel.disposeAll();
  const context = await bootstrapWorkflowContext({
    scenario,
    state: workflowState as unknown as Parameters<
      typeof bootstrapWorkflowContext
    >[0]["state"],
  });
  let session: BridgeSession | undefined;
  try {
    await context.connect();
    context.store.setSkipTableMutationPreview(false);
    session = (await context.openTableViewer()).session;
    if (seedKey === null) {
      await screen.findByText("No rows found");
    } else {
      await waitFor(() => expect(getBodyCell("key").textContent).toBe(seedKey));
    }
    await waitFor(() =>
      expect(
        (screen.getByRole("button", { name: "Add Row" }) as HTMLButtonElement)
          .disabled,
      ).toBe(false),
    );
    if (withInsertDraft) {
      await session.user.click(screen.getByRole("button", { name: "Add Row" }));
      await waitFor(() =>
        expect(getBodyCell("key").textContent).toBe("DEFAULT"),
      );
      await editCell(session, "key", "drafts:new");
    }
    await run(context, session);
  } finally {
    session?.unmount();
    TablePanel.disposeAll();
    await context.dispose();
  }
}

async function editCell(
  session: BridgeSession,
  column: string,
  value: string | null,
) {
  fireEvent.doubleClick(getBodyCell(column));
  if (value === null) {
    await session.user.click(screen.getByRole("button", { name: "NULL" }));
    return;
  }
  const inline = screen.queryByLabelText("Cell value");
  const editor = inline ?? screen.getByLabelText("Cell data");
  if ((editor as HTMLInputElement | HTMLTextAreaElement).value === value)
    fireEvent.change(editor, { target: { value: `${value}x` } });
  fireEvent.change(editor, { target: { value } });
  if (inline) fireEvent.keyDown(editor, { key: "Enter" });
  else await session.user.click(screen.getByRole("button", { name: "Apply" }));
}

async function pasteValues(session: BridgeSession, text: string) {
  const clipboard = vi
    .spyOn(workflowState, "readClipboard")
    .mockResolvedValue(text);
  try {
    fireEvent.mouseDown(getBodyCell("value"), { button: 0 });
    fireEvent.mouseUp(document);
    fireEvent.paste(document.activeElement as HTMLElement);
    await waitFor(() =>
      expect(
        session.hostMessages().find(({ type }) => type === "clipboardText"),
      ).toMatchObject({ payload: { text } }),
    );
  } finally {
    clipboard.mockRestore();
  }
}

async function applyValueUpdate(session: BridgeSession) {
  await session.user.click(
    screen.getByRole("button", { name: "Apply Changes" }),
  );
  await session.user.click(
    within(await screen.findByRole("dialog")).getByRole("button", {
      name: "Apply Changes",
    }),
  );
  await waitFor(() =>
    expect(
      session.hostMessages().find(({ type }) => type === "applyResult")
        ?.payload,
    ).toMatchObject({ success: true }),
  );
}

async function apply(session: BridgeSession, expectedValues: object) {
  const postMessage = vi.spyOn(
    window.__vscode as NonNullable<Window["__vscode"]>,
    "postMessage",
  );
  const previousResults = session
    .hostMessages()
    .filter((message) => message.type === "applyResult").length;
  await session.user.click(
    screen.getByRole("button", { name: "Apply Changes" }),
  );
  await screen.findByRole("dialog");
  const request = postMessage.mock.calls
    .map(([message]) => message as WorkflowMessageEnvelope)
    .find((message) => message.type === "applyChanges");
  const requestPayload = request?.payload as {
    updates: unknown[];
    insertValues: unknown[];
  };
  expect(requestPayload.updates).toEqual([]);
  expect(requestPayload.insertValues).toEqual([expectedValues]);
  expect(JSON.stringify(request?.payload)).not.toContain("__NULL__");
  const preview = session
    .hostMessages()
    .filter((message) => message.type === "tableMutationPreview")
    .at(-1);
  expect(preview?.payload).toMatchObject({ statementCount: 1 });
  expect(JSON.stringify(preview?.payload)).not.toContain("__NULL__");
  await session.user.click(
    screen.getByRole("button", { name: "Apply Changes" }),
  );
  await waitFor(() =>
    expect(
      session
        .hostMessages()
        .filter((message) => message.type === "applyResult"),
    ).toHaveLength(previousResults + 1),
  );
  postMessage.mockRestore();
  return session
    .hostMessages()
    .filter((message) => message.type === "applyResult")
    .at(-1)?.payload as ApplyResultPayload;
}

describe("Redis first-key Table Viewer workflow", () => {
  const key = "first:key";
  const value = "first value";
  const ttl = 120;

  async function insertFirstKey(port: number) {
    vi.spyOn(logger, "error").mockReturnValue(new Error("logged"));
    await withRedisGrid(
      port,
      false,
      async (context, session) => {
        const driver = context.connectionManager.getDriver("redis-null-draft");
        expect(await driver?.listObjects("db0", "")).toEqual([
          { name: REDIS_ALL_KEYS_TABLE, schema: "", type: "table" },
        ]);
        await session.user.click(
          screen.getByRole("button", { name: "Add Row" }),
        );
        await waitFor(() =>
          expect(getBodyCell("key").textContent).toBe("DEFAULT"),
        );
        fireEvent.doubleClick(getBodyCell("type"));
        expect(screen.queryByLabelText("Cell value")).toBeNull();
        expect(screen.queryByLabelText("Cell data")).toBeNull();
        await editCell(session, "key", key);
        await editCell(session, "value", value);
        await editCell(session, "ttl", String(ttl));
        expect(
          await apply(session, { key, value, ttl: String(ttl) }),
        ).toMatchObject({
          success: true,
          insertApplied: true,
        });
        expect(
          session
            .hostMessages()
            .find(({ type }) => type === "tableMutationPreview")?.payload,
        ).toMatchObject({ sql: `SET "${key}" "${value}" "EX" "${ttl}" "NX"` });
        await waitFor(() => {
          expect(document.querySelector('td[data-row="-1"]')).toBeNull();
          expect(getBodyCell("key").textContent).toBe(key);
          expect(getBodyCell("value").textContent).toBe(value);
          expect(getBodyCell("type").textContent).toBe("string");
        });
      },
      REDIS_ALL_KEYS_TABLE,
      null,
    );
  }

  it("adds, previews, applies and reloads the first key in All keys over RESP", async () => {
    const server = new InsertRespServer();
    try {
      await insertFirstKey(await server.listen());
      expect(server.commands.filter(([command]) => command === "SET")).toEqual([
        ["SET", key, value, "EX", String(ttl), "NX"],
      ]);
      expect(server.rows.get(key)).toEqual({ value, ttl });
    } finally {
      await server.close();
    }
  });

  const livePort = process.env.RAPIDB_REDIS_EMPTY_GRID_AUDIT_PORT;
  it.skipIf(!livePort)(
    "adds the first key on a disposable Redis server",
    async () => {
      const port = Number(livePort);
      const client = createClient({
        socket: { host: "127.0.0.1", port, reconnectStrategy: false },
      });
      await client.connect();
      try {
        expect(await client.dbSize()).toBe(0);
        await insertFirstKey(port);
        expect(await client.dbSize()).toBe(1);
        expect(await client.get(key)).toBe(value);
        expect(await client.ttl(key)).toBeGreaterThan(0);
      } finally {
        await client.close();
      }
    },
  );
});

describe("B07 Redis draft NULL UI → host → real node-redis RESP wire", () => {
  it.each([
    { name: "DEFAULT", value: undefined, ttl: undefined, stored: "", ex: [] },
    { name: "explicit NULL", value: null, ttl: null, stored: "", ex: [] },
    { name: "empty", value: "", ttl: "", stored: "", ex: [] },
    { name: "-1", value: null, ttl: "-1", stored: "", ex: [] },
    {
      name: "positive TTL",
      value: null,
      ttl: "60",
      stored: "",
      ex: ["EX", "60"],
    },
    {
      name: "literal NULL text",
      value: "NULL",
      ttl: null,
      stored: "NULL",
      ex: [],
    },
  ])("previews and inserts $name without leaking markers", async ({
    value,
    ttl,
    stored,
    ex,
  }) => {
    await withTable(false, async (server, context, session) => {
      if (value !== undefined) await editCell(session, "value", value);
      if (ttl !== undefined) await editCell(session, "ttl", ttl);
      const values = {
        key: "drafts:new",
        ...(value === undefined ? {} : { value }),
        ...(ttl === undefined ? {} : { ttl }),
      };
      const result = await apply(session, values);
      expect(result).toMatchObject({ success: true, insertApplied: true });
      const expected = ["SET", "drafts:new", stored, ...ex, "NX"];
      expect(server.commands.filter((args) => args[0] === "SET")).toEqual([
        expected,
      ]);
      expect(server.rows.get("drafts:new")).toEqual({
        value: stored,
        ttl: ex.length ? 60 : -1,
      });
      await waitFor(() =>
        expect(document.querySelector('td[data-row="-1"]')).toBeNull(),
      );
      const preview = session
        .hostMessages()
        .find((message) => message.type === "tableMutationPreview");
      const payload = preview?.payload as TableMutationPreviewPayload;
      const driver = context.connectionManager.getDriver("redis-null-draft");
      await driver?.query(payload.sql, [], { database: "db0" });
      expect(server.commands.filter((args) => args[0] === "SET")).toEqual([
        expected,
        expected,
      ]);
      expect(server.commands.flat()).not.toContain(NULL_SENTINEL);
    });
  });

  it("serializes cell-dialog NULL and retains it after a host error for retry", async () => {
    await withTable(true, async (server, _context, session) => {
      await editCell(session, "value", "new string draft");
      fireEvent.doubleClick(getBodyCell("value"));
      expect(screen.getByLabelText("Cell data")).toBeTruthy();
      await session.user.click(screen.getByRole("button", { name: "NULL" }));
      await editCell(session, "ttl", null);
      server.rejectNextSet = true;
      const values = { key: "drafts:new", value: null, ttl: null };
      const failed = await apply(session, values);
      expect(failed).toMatchObject({ success: false });
      expect(failed.error).toContain("injected insert failure");
      expect(server.rows.has("drafts:new")).toBe(false);
      expect(getBodyCell("value").textContent).toBe("NULL");
      expect(getBodyCell("ttl").textContent).toBe("NULL");
      fireEvent.doubleClick(getBodyCell("value"));
      expect(
        (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
      ).toBe("");
      await session.user.click(screen.getByRole("button", { name: "NULL" }));
      expect(await apply(session, values)).toMatchObject({
        success: true,
        insertApplied: true,
      });
      expect(server.commands.filter((args) => args[0] === "SET")).toEqual([
        ["SET", "drafts:new", "", "NX"],
        ["SET", "drafts:new", "", "NX"],
      ]);
      expect(server.commands.flat()).not.toContain(NULL_SENTINEL);
      await waitFor(() =>
        expect(document.querySelector('td[data-row="-1"]')).toBeNull(),
      );
    });
  });

  it("defensively normalizes direct host sentinel inputs before preview and execution", async () => {
    await withTable(false, async (server, context) => {
      const driver = context.connectionManager.getDriver("redis-null-draft");
      if (!driver) throw new Error("Missing Redis driver");
      const service = new TableMutationService(context.connectionManager, {
        getColumns: (_id, database, schema, table) =>
          driver.describeColumns(database, schema, table),
      });
      const plan = await service.prepareInsertRow(
        "redis-null-draft",
        "db0",
        "",
        "drafts",
        { key: "drafts:direct", value: null, ttl: null },
      );
      expect(plan.values).toEqual({
        key: "drafts:direct",
        value: null,
        ttl: null,
      });
      expect(plan.previewStatements).toEqual(['SET "drafts:direct" "" "NX"']);
      await service.executePreparedInsertPlan(plan);
      expect(server.commands.filter((args) => args[0] === "SET")).toEqual([
        ["SET", "drafts:direct", "", "NX"],
      ]);
      expect(server.commands.flat()).not.toContain(NULL_SENTINEL);
    });
  });

  it.each([
    { change: "value", concurrent: false },
    { change: "value", concurrent: true },
    { change: "ttl", concurrent: false },
    { change: "ttl", concurrent: true },
  ] as const)("preserves literal sentinel originals for a $change NULL edit (concurrent empty: $concurrent)", async ({
    change,
    concurrent,
  }) => {
    await withTable(false, async (server, context) => {
      const connectionId = "redis-null-draft";
      const driver = context.connectionManager.getDriver(connectionId);
      if (!driver) throw new Error("Missing Redis driver");
      const key = "drafts:seed";
      server.rows.set(key, { value: NULL_SENTINEL, ttl: 60 });
      const page = await driver.readTablePage?.({
        database: "db0",
        schema: "",
        table: "drafts",
        page: 1,
        pageSize: 25,
        filters: [],
        sort: null,
        skipCount: false,
      });
      const original = page?.rows.find((row) => row.key === key);
      const snapshot = {
        __rapidbRedisBinary: 1,
        binaryHex: Buffer.from(NULL_SENTINEL).toString("hex"),
        displayValue: `RedisBinary(0x${Buffer.from(NULL_SENTINEL).toString("hex")})`,
      };
      expect(original?.value).toEqual(snapshot);
      const columns = await driver.describeColumns("db0", "", "drafts");
      const prepared = prepareApplyChangesPlan(
        context.connectionManager,
        connectionId,
        "db0",
        "",
        "drafts",
        [
          {
            primaryKeys: { key },
            changes: { [change]: null },
            originalValues: { value: original?.value },
          },
        ],
        columns,
      );
      if (!prepared.executable) throw new Error("Missing executable edit plan");
      expect(prepared.plan.updates).toEqual([
        {
          primaryKeys: { key },
          changes: { [change]: null },
          originalValues: { value: snapshot },
        },
      ]);
      if (concurrent) server.rows.set(key, { value: "", ttl: 60 });
      const result = await executePreparedApplyPlan(
        context.connectionManager,
        prepared.plan,
      );
      const evals = server.commands.filter((args) => args[0] === "EVAL");
      if (change === "value" && !concurrent) {
        expect(result.success).toBe(false);
        expect(result.error).toMatch(
          /Binary-backed Redis string values are read-only/,
        );
        expect(evals).toHaveLength(0);
        expect(server.rows.get(key)).toEqual({ value: NULL_SENTINEL, ttl: 60 });
        return;
      }
      expect(evals).toHaveLength(1);
      expect(evals[0][1]).toContain("redis.call('GET', source) ~= ARGV[2]");
      expect(evals[0].slice(2)).toEqual([
        "3",
        key,
        key,
        expect.stringMatching(/^drafts:seed:rapidb-edit:/),
        "string",
        NULL_SENTINEL,
        change === "value" ? "1" : "0",
        change === "value" ? '""' : "null",
        change === "ttl" ? "persist" : "keep",
        "0",
        "1",
      ]);
      if (concurrent) {
        expect(result.success).toBe(false);
        expect(result.error).toContain(
          "Redis value changed after the row was loaded",
        );
        expect(server.rows.get(key)).toEqual({ value: "", ttl: 60 });
      } else {
        expect(result.success).toBe(true);
        expect(server.rows.get(key)).toEqual({
          value: NULL_SENTINEL,
          ttl: -1,
        });
      }
    });
  });
});

describe("Redis value storage types in grid editing", () => {
  it.each([
    { input: "1,234", stored: "1,234", mixed: false },
    { input: " +0007 ", stored: " +0007 ", mixed: false },
    { input: "\n", stored: "", mixed: false },
    { input: '"NULL"', stored: "NULL", mixed: false },
    { input: "1,234", stored: "1,234", mixed: true },
  ])("applies pasted $input as a literal Redis string (mixed=$mixed)", async ({
    input,
    stored,
    mixed,
  }) => {
    await withTable(
      false,
      async (server, _context, session) => {
        await pasteValues(session, input);
        expect(getBodyCell("value").textContent).toBe(stored);
        await applyValueUpdate(session);
        expect(server.rows.get("drafts:seed")?.value).toBe(stored);
        if (mixed)
          expect(server.rows.get("drafts:seed-1")?.value).toEqual(["member"]);
        expect(
          server.commands
            .filter(([command]) => command === "EVAL")
            .map((args) => args[9]),
        ).toEqual([JSON.stringify(stored)]);
      },
      false,
      mixed ? ["2", ["member"]] : ["2"],
    );
  });

  it("pastes a new Redis string without using the sampled decimal category", async () => {
    await withTable(
      false,
      async (server, _context, session) => {
        const value = " +01.20e+3 ";
        await pasteValues(session, value);
        expect(getBodyCell("value").textContent).toBe(value);
        expect(
          await apply(session, { key: "drafts:new", value }),
        ).toMatchObject({ success: true, insertApplied: true });
        expect(server.rows.get("drafts:new")?.value).toBe(value);
      },
      true,
      ["1.25"],
    );
  });

  it("edits JSON-looking Redis strings as text and keeps collections structured in a mixed sample", async () => {
    await withTable(
      false,
      async (server, _context, session) => {
        expect(getBodyCell("value", 1).textContent).toContain("member");
        fireEvent.doubleClick(getBodyCell("value", 1));
        expect(screen.getByText(/Structured array data in value/)).toBeTruthy();
        expect(
          (screen.getByLabelText("Cell data") as HTMLTextAreaElement).value,
        ).toBe('[\n  "member"\n]');
        await session.user.click(
          screen.getByRole("button", { name: "Cancel" }),
        );

        const value = "  [not JSON]  ";
        await editCell(session, "value", value);
        expect(getBodyCell("value").textContent).toBe(value);
        await applyValueUpdate(session);
        expect(server.rows.get("drafts:seed")?.value).toBe(value);
        expect(server.rows.get("drafts:seed-1")?.value).toEqual(["member"]);
      },
      false,
      ['  ["looks structured"]  ', ["member"]],
    );
  });

  const livePort = process.env.RAPIDB_REDIS_VALUE_PASTE_AUDIT_PORT;
  it.skipIf(!livePort)(
    "preserves exact Redis bytes after a real grid Paste and Apply",
    async () => {
      const port = Number(livePort);
      const client = createClient({
        socket: {
          host: "127.0.0.1",
          port,
          reconnectStrategy: false,
        },
      });
      await client.connect();
      const table = `rapidb-value-paste-${randomUUID()}`;
      const key = `${table}:seed`;
      try {
        await client.set(key, "2", { EX: 120 });
        await withRedisGrid(
          port,
          false,
          async (_context, session) => {
            const text = " 1,234 ";
            await pasteValues(session, text);
            await applyValueUpdate(session);
            const reader = client.withTypeMapping({
              [RESP_TYPES.BLOB_STRING]: Buffer,
            });
            expect(await reader.get(key)).toEqual(Buffer.from(text));
          },
          table,
        );
      } finally {
        await client.del(key).finally(() => client.close());
      }
    },
  );
});

it.each([
  "changed",
  "deleted",
] as const)("refreshes the Redis table after a confirmed conflict without writing again (%s)", async (conflict) => {
  await withTable(
    false,
    async (server, _context, session) => {
      await editCell(session, "value", "my draft");
      await session.user.click(
        screen.getByRole("button", { name: "Apply Changes" }),
      );
      const dialog = await screen.findByRole("dialog");
      if (conflict === "changed") {
        server.rows.set("drafts:seed", { value: "external edit", ttl: -1 });
      } else {
        server.rows.delete("drafts:seed");
        server.rows.set("drafts:replacement", {
          value: "different key",
          ttl: -1,
        });
      }
      await session.user.click(
        within(dialog).getByRole("button", { name: "Apply Changes" }),
      );
      await waitFor(() =>
        expect(
          session.hostMessages().find(({ type }) => type === "applyResult")
            ?.payload,
        ).toMatchObject({
          success: false,
          changesPossible: false,
          outcomeUnknown: false,
          conflictRows: [0],
          error: expect.stringMatching(
            conflict === "changed"
              ? /Redis value (or type )?changed after the row was loaded/
              : /changed after they were loaded/,
          ),
        }),
      );

      await session.user.click(
        screen.getByRole("button", { name: /^Refresh/ }),
      );
      const current =
        conflict === "changed" ? "external edit" : "different key";
      await waitFor(() =>
        expect(getBodyCell("value").textContent).toBe(current),
      );
      expect(screen.getByText("Review conflicting drafts")).toBeTruthy();
      expect(screen.getByText('"my draft"')).toBeTruthy();
      expect(
        server.commands.filter(([command]) => command === "EVAL"),
      ).toHaveLength(1);
      expect(server.rows.get("drafts:seed")?.value).toBe(
        conflict === "changed" ? current : undefined,
      );
      if (conflict === "changed") {
        await session.user.click(
          screen.getByRole("button", { name: "Discard Unmatched" }),
        );
        await editCell(session, "value", "reviewed draft");
        await session.user.click(
          screen.getByRole("button", { name: "Apply Changes" }),
        );
        await session.user.click(
          within(await screen.findByRole("dialog")).getByRole("button", {
            name: "Apply Changes",
          }),
        );
        await waitFor(() =>
          expect(server.rows.get("drafts:seed")?.value).toBe("reviewed draft"),
        );
        const [, retry] = server.commands.filter(
          ([command]) => command === "EVAL",
        );
        expect(retry[3]).toBe("drafts:seed");
        expect(retry[7]).toBe("external edit");
      }
    },
    false,
  );
});
