import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { ConnectionFormSubmission } from "../../src/shared/webviewContracts/connection";
import { ConnectionFormView } from "../../src/webview/components/ConnectionFormView";
import { SSH_HOST_FINGERPRINT_SHA256 } from "../support/sshFingerprints";
import {
  clearPostedMessages,
  dispatchIncomingMessage,
  expectNoAxeViolations,
  getLastPostedMessage,
  getPostedMessages,
} from "./testUtils";

function lastTestRequestId(): string | undefined {
  return (
    getPostedMessages()
      .filter((message) => message.type === "testConnection")
      .at(-1)?.payload as { requestId?: string } | undefined
  )?.requestId;
}

function dispatchTestResult(payload: Record<string, unknown>) {
  dispatchIncomingMessage("testResult", {
    requestId: lastTestRequestId(),
    ...payload,
  });
}

const warehouseConnection = {
  name: "Warehouse",
  type: "pg",
  host: "db.local",
  database: "app_db",
  username: "admin",
} as const;

function mcpAccessSelect(description: RegExp): HTMLSelectElement {
  return screen.getByRole("combobox", {
    name: "MCP access",
    description,
  }) as HTMLSelectElement;
}

async function submitCreateConnection(
  user: ReturnType<typeof userEvent.setup>,
) {
  await user.click(screen.getByRole("button", { name: "Create Connection" }));
}

async function fillRequiredPostgresFields(
  user: ReturnType<typeof userEvent.setup>,
) {
  await user.type(screen.getByLabelText("Database"), "app");
  await user.type(screen.getByLabelText("Username"), "reader");
}

describe("ConnectionFormView", () => {
  it.each([
    true,
  ])("blocks Cancel until a delayed Save finishes (edit=%s)", async (edit) => {
    const user = userEvent.setup({ delay: null });
    render(
      <ConnectionFormView
        existing={
          edit
            ? {
                id: "saving",
                name: "Saving",
                type: "pg",
                host: "localhost",
                database: "app",
                username: "reader",
              }
            : null
        }
      />,
    );
    if (!edit) {
      await user.type(screen.getByLabelText("Connection name"), "Saving");
      await fillRequiredPostgresFields(user);
    }
    await user.click(
      screen.getByRole("button", {
        name: edit ? "Save Changes" : "Create Connection",
      }),
    );
    expect(getLastPostedMessage()?.type).toBe("saveConnection");
    clearPostedMessages();

    const cancel = screen.getByRole("button", { name: "Cancel" });
    expect((cancel as HTMLButtonElement).disabled).toBe(true);
    await user.click(cancel);
    expect(getLastPostedMessage()).toBeUndefined();

    dispatchIncomingMessage("saveResult", {
      success: false,
      error: "Delayed save failed",
    });
    await waitFor(() =>
      expect((cancel as HTMLButtonElement).disabled).toBe(false),
    );
    await user.click(cancel);
    expect(getLastPostedMessage()).toEqual({ type: "cancel" });
  });

  it("requires a name: Test Connection says so and Create Connection stays disabled, and neither sends anything", async () => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await fillRequiredPostgresFields(user);
    const create = screen.getByRole("button", { name: "Create Connection" });

    expect(screen.queryByText("Name is required")).toBeNull();
    await user.click(screen.getByRole("button", { name: "Test Connection" }));
    expect(screen.getByText("Name is required")).toBeTruthy();
    expect((create as HTMLButtonElement).disabled).toBe(true);
    await user.click(create);

    expect(
      getPostedMessages().filter(({ type }) =>
        ["testConnection", "saveConnection"].includes(type),
      ),
    ).toEqual([]);
  });

  it("ignores uncorrelated test results and cancels a running test when the form changes", async () => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await user.type(screen.getByLabelText("Connection name"), "SQLite");
    await user.click(screen.getByRole("button", { name: /sqlite/i }));
    await user.type(screen.getByLabelText("Database file path"), "/tmp/a.db");
    await user.click(screen.getByRole("button", { name: "Test Connection" }));
    const firstRequestId = lastTestRequestId();
    expect(firstRequestId).toEqual(expect.any(String));

    dispatchIncomingMessage("testResult", { success: false, error: "boom" });
    dispatchIncomingMessage("testResult", {
      requestId: "other",
      success: false,
      error: "boom",
    });
    expect(screen.queryByText(/boom/)).toBeNull();
    expect(screen.getByRole("button", { name: "Cancel Testing" })).toBeTruthy();

    clearPostedMessages();
    await user.type(screen.getByLabelText("Database file path"), "x");
    expect(getPostedMessages()).toEqual([
      { type: "cancelTestConnection", payload: undefined },
    ]);
    dispatchIncomingMessage("testResult", {
      requestId: firstRequestId,
      success: false,
      error: "stale",
    });
    expect(screen.queryByText(/stale/)).toBeNull();

    await user.click(screen.getByRole("button", { name: "Test Connection" }));
    expect(lastTestRequestId()).not.toBe(firstRequestId);
    dispatchTestResult({ success: true });
    await waitFor(() =>
      expect(screen.getByText(/Connection successful/)).toBeTruthy(),
    );
  });

  it("blocks invalid Port on both Test and Save, and allows correction", async () => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await user.type(screen.getByLabelText("Connection name"), "Ports");
    await fillRequiredPostgresFields(user);
    const input = screen.getByLabelText("Port");
    for (const value of ["abc", "65536"]) {
      await user.clear(input);
      await user.type(input, value);
      for (const name of [/test connection/i, /create connection/i]) {
        clearPostedMessages();
        await user.click(screen.getByRole("button", { name }));
        expect(getLastPostedMessage()).toBeUndefined();
        expect(
          screen.getByText(
            "Database port must be an integer between 1 and 65535.",
            { exact: false },
          ),
        ).toBeTruthy();
        expect((input as HTMLInputElement).value).toBe(value);
      }
    }
    await user.clear(input);
    await user.type(input, "65535");
    await user.click(screen.getByRole("button", { name: /test connection/i }));
    expect(getLastPostedMessage()).toMatchObject({
      type: "testConnection",
      payload: { port: 65535 },
    });
  });

  it("shows TLS modes only for supported drivers and reveals mutual TLS fields", async () => {
    const user = userEvent.setup({ delay: null });

    render(<ConnectionFormView existing={null} />);

    expect(screen.getByLabelText("TLS mode")).toBeTruthy();
    expect(
      screen.getByRole("option", { name: /required, verify ca only/i }),
    ).toBeTruthy();
    expect(screen.getByRole("option", { name: /mutual tls/i })).toBeTruthy();

    await user.selectOptions(screen.getByLabelText("TLS mode"), ["mutualTls"]);

    expect(screen.getByLabelText("TLS client certificate file")).toBeTruthy();
    expect(screen.getByLabelText("TLS client key file")).toBeTruthy();
    expect(screen.getByLabelText("TLS client key passphrase")).toBeTruthy();
    expect(screen.getByLabelText("TLS server name override")).toBeTruthy();

    await user.selectOptions(screen.getByLabelText("TLS mode"), [
      "requireVerifyCa",
    ]);
    expect(screen.getByLabelText("TLS CA certificate file")).toBeTruthy();
    expect(screen.getByLabelText("TLS server name override")).toBeTruthy();

    await user.selectOptions(screen.getByLabelText("TLS mode"), [
      "requireTrustServerCertificate",
    ]);
    expect(screen.queryByLabelText("TLS CA certificate file")).toBeNull();
    expect(screen.queryByLabelText("TLS server name override")).toBeNull();

    await user.click(screen.getByRole("button", { name: /sql server/i }));

    expect(screen.getByLabelText("TLS mode")).toBeTruthy();
    expect(
      screen.queryByRole("option", { name: /required, verify ca only/i }),
    ).toBeNull();
    expect(screen.queryByRole("option", { name: /mutual tls/i })).toBeNull();

    await user.click(screen.getByRole("button", { name: /oracle/i }));

    expect(screen.queryByLabelText("TLS mode")).toBeNull();
  });

  it("shows connection-type-specific fields", async () => {
    const user = userEvent.setup({ delay: null });

    render(<ConnectionFormView existing={null} />);

    expect(
      screen.getByRole("button", { name: /mysql \/ mariadb/i }),
    ).toBeTruthy();
    expect(screen.getByLabelText("Host")).toBeTruthy();
    expect(screen.queryByLabelText("Database file path")).toBeNull();

    await user.click(screen.getByRole("button", { name: /sqlite/i }));

    expect(screen.getByLabelText("Database file path")).toBeTruthy();
    expect(screen.queryByLabelText("SQLite WAL mode")).toBeNull();
    expect(screen.queryByLabelText("Host")).toBeNull();

    await user.click(screen.getByRole("button", { name: /oracle/i }));

    expect(screen.getByLabelText("Oracle service name")).toBeTruthy();
    expect(screen.queryByLabelText("Oracle Instant Client path")).toBeNull();

    await user.click(screen.getByRole("button", { name: /mongodb/i }));

    expect(screen.getByLabelText("MongoDB connection method")).toBeTruthy();
    expect(screen.getByLabelText("MongoDB URI preview")).toBeTruthy();
    expect(screen.getByLabelText("Database")).toBeTruthy();

    await user.click(screen.getByRole("button", { name: /redis/i }));

    expect(screen.getByLabelText("Username")).toBeTruthy();
    expect(screen.getByLabelText("Database")).toBeTruthy();

    await user.click(screen.getByRole("button", { name: /elasticsearch/i }));

    expect(screen.getByLabelText("Elasticsearch endpoint")).toBeTruthy();
    expect(screen.queryByLabelText("Elasticsearch API key")).toBeNull();
    expect(screen.queryByLabelText("Elasticsearch cloud id")).toBeNull();
    expect(screen.getByLabelText("Elasticsearch authentication")).toBeTruthy();
    expect(
      screen
        .getByRole("switch", {
          name: /store secrets in vs code secret storage/i,
        })
        .getAttribute("aria-disabled"),
    ).toBe("false");

    await user.click(screen.getByRole("button", { name: /dynamodb/i }));

    expect(
      screen
        .getByRole("switch", {
          name: /store secrets in vs code secret storage/i,
        })
        .getAttribute("aria-disabled"),
    ).toBe("false");
    expect(screen.getByLabelText("AWS region")).toBeTruthy();
    expect(screen.getByLabelText("AWS credential source")).toBeTruthy();
    expect(screen.queryByLabelText("AWS profile")).toBeNull();
    expect(screen.getByLabelText("DynamoDB endpoint")).toBeTruthy();
  });

  it.each([
    ["mysql", /mysql \/ mariadb/i, 3306],
  ] as const)("submits the network fields and default port for %s", async (type, label, defaultPort) => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await user.click(screen.getByRole("button", { name: label }));
    await user.type(screen.getByLabelText("Connection name"), `${type} QA`);
    await user.clear(screen.getByLabelText("Host"));
    await user.type(screen.getByLabelText("Host"), `${type}.db.local`);
    await user.type(screen.getByLabelText("Database"), "app_db");
    await user.type(screen.getByLabelText("Username"), "app_user");
    await user.type(screen.getByLabelText("Password"), "secret");

    await submitCreateConnection(user);

    expect(getLastPostedMessage()).toMatchObject({
      type: "saveConnection",
      payload: {
        type,
        host: `${type}.db.local`,
        port: defaultPort,
        database: "app_db",
        username: "app_user",
        password: "secret",
      },
    });
  });

  it("submits Oracle service name as its database target", async () => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await user.click(screen.getByRole("button", { name: /oracle/i }));
    await user.type(screen.getByLabelText("Connection name"), "Oracle QA");
    await user.clear(screen.getByLabelText("Host"));
    await user.type(screen.getByLabelText("Host"), "oracle.db.local");
    await user.type(screen.getByLabelText("Oracle service name"), "FREEPDB1");
    await user.type(screen.getByLabelText("Username"), "qa_user");

    await submitCreateConnection(user);

    expect(getLastPostedMessage()).toMatchObject({
      type: "saveConnection",
      payload: {
        type: "oracle",
        host: "oracle.db.local",
        port: 1521,
        serviceName: "FREEPDB1",
      },
    });
    expect(getLastPostedMessage()?.payload).toHaveProperty("database", "");
  });

  it("routes SQLite Browse results back into the path field and save payload", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={null} />);
    await user.click(screen.getByRole("button", { name: /sqlite/i }));
    await user.type(screen.getByLabelText("Connection name"), "SQLite QA");
    await user.click(screen.getByRole("button", { name: /browse/i }));

    expect(getLastPostedMessage()).toEqual({
      type: "browseFile",
      payload: { target: "filePath" },
    });

    dispatchIncomingMessage("browseFileResult", {
      target: "filePath",
      filePath: "/tmp/rapidb-form-check.sqlite",
    });
    await submitCreateConnection(user);

    expect(getLastPostedMessage()).toMatchObject({
      type: "saveConnection",
      payload: {
        type: "sqlite",
        filePath: "/tmp/rapidb-form-check.sqlite",
      },
    });
    expect(
      (getLastPostedMessage() as { payload?: unknown } | undefined)?.payload,
    ).not.toHaveProperty("sqliteWalMode");
  });

  it("renders SSH controls conditionally, keeps Secret Storage optional, and hides SSH for SQLite", async () => {
    const user = userEvent.setup({ delay: null });

    const { container } = render(<ConnectionFormView existing={null} />);

    const sshToggle = screen.getByRole("switch", {
      name: /connect through ssh bastion/i,
    });

    expect(sshToggle.getAttribute("aria-checked")).toBe("false");
    expect(screen.queryByLabelText("SSH host")).toBeNull();

    await user.click(sshToggle);

    expect(sshToggle.getAttribute("aria-checked")).toBe("true");
    expect(screen.getByLabelText("SSH host")).toBeTruthy();
    expect(screen.getByLabelText("SSH port")).toBeTruthy();
    expect(screen.getByLabelText("SSH username")).toBeTruthy();
    expect(screen.getByLabelText("SSH auth method")).toBeTruthy();
    expect(screen.getByLabelText("SSH host verification mode")).toBeTruthy();
    expect(
      (screen.getByLabelText("SSH host verification mode") as HTMLSelectElement)
        .value,
    ).toBe("manual");
    expect(screen.getByLabelText("SSH private key")).toBeTruthy();
    expect(screen.getByLabelText("SSH passphrase")).toBeTruthy();
    expect(screen.getByLabelText("SSH host fingerprint SHA256")).toBeTruthy();

    await user.selectOptions(
      screen.getByLabelText("SSH host verification mode"),
      ["trustOnFirstUse"],
    );

    expect(screen.queryByLabelText("SSH host fingerprint SHA256")).toBeNull();
    expect(
      screen.getByText(
        /first successful ssh handshake when you connect will pin the discovered sha256 fingerprint automatically.*test connection does not save a pin/i,
      ),
    ).toBeTruthy();

    await user.selectOptions(
      screen.getByLabelText("SSH host verification mode"),
      ["manual"],
    );

    await user.selectOptions(screen.getByLabelText("SSH auth method"), [
      "password",
    ]);

    expect(screen.getByLabelText("SSH password")).toBeTruthy();
    expect(screen.queryByLabelText("SSH private key")).toBeNull();
    expect(screen.queryByLabelText("SSH passphrase")).toBeNull();

    const secretStorageToggle = screen.getByRole("switch", {
      name: /store secrets in vs code secret storage/i,
    });
    expect(secretStorageToggle.getAttribute("aria-disabled")).toBe("false");
    expect(secretStorageToggle.getAttribute("aria-checked")).toBe("true");
    await user.click(secretStorageToggle);
    expect(secretStorageToggle.getAttribute("aria-checked")).toBe("false");
    await user.click(secretStorageToggle);

    await user.click(screen.getByRole("button", { name: /sqlite/i }));

    expect(
      screen.queryByRole("switch", {
        name: /connect through ssh bastion/i,
      }),
    ).toBeNull();
    expect(screen.queryByLabelText("SSH host")).toBeNull();

    await user.click(screen.getByRole("button", { name: /mongodb/i }));

    expect(
      screen.getByText(/single-host direct connections in v1/i),
    ).toBeTruthy();

    await expectNoAxeViolations(container);
  });

  it("posts TLS configuration and legacy compatibility flags in save payloads", async () => {
    const user = userEvent.setup({ delay: null });

    render(<ConnectionFormView existing={null} />);

    await user.clear(screen.getByLabelText("Connection name"));
    await user.type(screen.getByLabelText("Connection name"), "Postgres TLS");
    await fillRequiredPostgresFields(user);
    await user.selectOptions(screen.getByLabelText("TLS mode"), ["mutualTls"]);
    await user.type(
      screen.getByLabelText("TLS CA certificate file"),
      "/tmp/ca.pem",
    );
    await user.type(
      screen.getByLabelText("TLS client certificate file"),
      "/tmp/client.crt",
    );
    await user.type(
      screen.getByLabelText("TLS client key file"),
      "/tmp/client.key",
    );
    await user.type(
      screen.getByLabelText("TLS client key passphrase"),
      "key-passphrase",
    );
    await user.type(
      screen.getByLabelText("TLS server name override"),
      "db.example.com",
    );

    clearPostedMessages();
    await submitCreateConnection(user);

    expect(getLastPostedMessage()).toEqual({
      type: "saveConnection",
      payload: expect.objectContaining({
        type: "pg",
        tls: {
          mode: "mutualTls",
          caFilePath: "/tmp/ca.pem",
          certFilePath: "/tmp/client.crt",
          keyFilePath: "/tmp/client.key",
          keyPassphrase: "key-passphrase",
          serverNameOverride: "db.example.com",
        },
      }),
    });
  });

  it("posts SSH password payloads with the default Secret Storage choice", async () => {
    const user = userEvent.setup({ delay: null });

    render(<ConnectionFormView existing={null} />);

    await user.clear(screen.getByLabelText("Connection name"));
    await user.type(screen.getByLabelText("Connection name"), "PG SSH");
    await fillRequiredPostgresFields(user);
    await user.click(
      screen.getByRole("switch", { name: /connect through ssh bastion/i }),
    );
    await user.type(screen.getByLabelText("SSH host"), "bastion.example.com");
    await user.clear(screen.getByLabelText("SSH port"));
    await user.type(screen.getByLabelText("SSH port"), "22");
    await user.type(screen.getByLabelText("SSH username"), "tunnel");
    await user.selectOptions(screen.getByLabelText("SSH auth method"), [
      "password",
    ]);
    await user.selectOptions(
      screen.getByLabelText("SSH host verification mode"),
      ["manual"],
    );
    await user.type(screen.getByLabelText("SSH password"), "ssh-secret");
    await user.type(
      screen.getByLabelText("SSH host fingerprint SHA256"),
      SSH_HOST_FINGERPRINT_SHA256,
    );

    clearPostedMessages();
    await submitCreateConnection(user);

    expect(getLastPostedMessage()).toEqual({
      type: "saveConnection",
      payload: expect.objectContaining({
        type: "pg",
        useSecretStorage: true,
        ssh: {
          host: "bastion.example.com",
          port: 22,
          username: "tunnel",
          authMethod: "password",
          hostVerificationMode: "manual",
          password: "ssh-secret",
          privateKey: undefined,
          passphrase: undefined,
          hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
        },
      }),
    });
  });

  it("ticks Secret Storage when editing a profile without a storage flag", () => {
    render(
      <ConnectionFormView
        existing={{
          id: "flagless",
          name: "Flagless",
          type: "pg",
          host: "localhost",
          database: "app",
          username: "reader",
        }}
      />,
    );

    expect(
      screen
        .getByRole("switch", {
          name: /store secrets in vs code secret storage/i,
        })
        .getAttribute("aria-checked"),
    ).toBe("true");
  });

  it("keeps stored SSH private-key flags when edit fields stay blank", async () => {
    const user = userEvent.setup({ delay: null });
    const existing = {
      id: "conn-ssh",
      name: "PG SSH",
      type: "pg" as const,
      host: "db.internal",
      port: 5432,
      database: "app",
      username: "postgres",
      ssh: {
        host: "bastion.example.com",
        port: 22,
        username: "tunnel",
        authMethod: "privateKey" as const,
        hostVerificationMode: "manual" as const,
        hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
      },
      useSecretStorage: true,
      hasStoredSshPrivateKey: true,
      hasStoredSshPassphrase: true,
    };

    render(<ConnectionFormView existing={existing} />);

    expect(
      screen.getByText(/keep the stored SSH private key unchanged/i),
    ).toBeTruthy();
    expect(
      screen.getByText(/keep the stored SSH passphrase unchanged/i),
    ).toBeTruthy();

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Save Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "saveConnection",
      payload: expect.objectContaining({
        id: "conn-ssh",
        useSecretStorage: true,
        ssh: {
          host: "bastion.example.com",
          port: 22,
          username: "tunnel",
          authMethod: "privateKey",
          hostVerificationMode: "manual",
          password: undefined,
          privateKey: "",
          passphrase: "",
          hostFingerprintSha256: SSH_HOST_FINGERPRINT_SHA256,
        },
        hasStoredSshPrivateKey: true,
        hasStoredSshPassphrase: true,
      }),
    });
  });

  it("rejects invalid Redis database input instead of falling back to DB 0", async () => {
    const user = userEvent.setup({ delay: null });

    render(<ConnectionFormView existing={null} />);

    await user.clear(screen.getByLabelText("Connection name"));
    await user.type(screen.getByLabelText("Connection name"), "Redis Cache");
    await user.click(screen.getByRole("button", { name: /redis/i }));
    await user.clear(screen.getByLabelText("Database"));
    await user.type(screen.getByLabelText("Database"), "abc");

    clearPostedMessages();
    await submitCreateConnection(user);

    expect(getLastPostedMessage()).toBeUndefined();
    await waitFor(() => {
      expect(
        screen.getByText(
          /Redis database must be a non-negative safe integer or dbN\./i,
        ),
      ).toBeTruthy();
    });
  });

  it("posts test, save, and cancel messages and reacts to result messages", async () => {
    const user = userEvent.setup({ delay: null });
    const existing = {
      id: "conn-1",
      name: "Warehouse",
      type: "pg" as const,
      host: "db.local",
      port: 5432,
      database: "app_db",
      username: "admin",
      folder: "Reporting",
      useSecretStorage: true,
      hasStoredSecret: true,
    };

    const { container } = render(<ConnectionFormView existing={existing} />);

    await expectNoAxeViolations(container);

    await user.clear(screen.getByLabelText("Connection name"));
    await user.type(
      screen.getByLabelText("Connection name"),
      "  Warehouse Copy  ",
    );
    await user.clear(screen.getByLabelText("Connection folder"));
    await user.type(
      screen.getByLabelText("Connection folder"),
      "  Reporting  ",
    );

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Test Connection" }));

    expect(getLastPostedMessage()).toEqual({
      type: "testConnection",
      payload: expect.objectContaining({
        id: "conn-1",
        name: "Warehouse Copy",
        type: "pg",
        host: "db.local",
        port: 5432,
        database: "app_db",
        username: "admin",
        folder: "Reporting",
        useSecretStorage: true,
        hasStoredSecret: true,
      }),
    });

    dispatchTestResult({ success: true });

    await waitFor(() => {
      expect(screen.getByText(/Connection successful/)).toBeTruthy();
    });

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Save Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "saveConnection",
      payload: expect.objectContaining({
        id: "conn-1",
        name: "Warehouse Copy",
        folder: "Reporting",
      }),
    });

    dispatchIncomingMessage("saveResult", {
      success: false,
      error: "Duplicate connection",
    });

    await waitFor(() => {
      expect(screen.getByText(/Duplicate connection/)).toBeTruthy();
    });

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Cancel" }));

    expect(getLastPostedMessage()).toEqual({ type: "cancel" });
  });

  it.each([
    "pg",
  ] as const)("tracks the %s read-only toggle through edit state, test, and save payloads", async (type) => {
    const user = userEvent.setup({ delay: null });
    const existing = {
      id: "conn-1",
      name: "Warehouse",
      type,
      host: "db.local",
      port: 5432,
      database: "app_db",
      username: "admin",
      readOnly: true,
      useSecretStorage: true,
      hasStoredSecret: true,
    };

    render(<ConnectionFormView existing={existing} />);

    const toggle = screen.getByRole("switch", {
      name: /open connection as read-only/i,
    });
    expect(toggle.getAttribute("aria-checked")).toBe("true");

    await user.click(toggle);

    expect(toggle.getAttribute("aria-checked")).toBe("false");

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Test Connection" }));

    expect(getLastPostedMessage()).toEqual({
      type: "testConnection",
      payload: expect.objectContaining({
        id: "conn-1",
        readOnly: false,
      }),
    });

    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: "Cancel Testing" }));

    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Save Changes" }));

    expect(getLastPostedMessage()).toEqual({
      type: "saveConnection",
      payload: expect.objectContaining({
        id: "conn-1",
        readOnly: false,
      }),
    });
  });

  it("does not offer MCP writes while the connection is read-only", async () => {
    const user = userEvent.setup({ delay: null });
    render(
      <ConnectionFormView
        existing={{
          ...warehouseConnection,
          id: "conn-mcp",
          port: 5432,
          mcpAccess: "readWrite",
          useSecretStorage: true,
          hasStoredSecret: true,
        }}
      />,
    );
    const select = mcpAccessSelect(
      /open Review Request, check the full statement and choose Run Once/,
    );
    const readWrite = screen.getByRole("option", {
      name: /read and write/i,
    }) as HTMLOptionElement;
    const toggle = screen.getByRole("switch", {
      name: /open connection as read-only/i,
    });
    expect(select.value).toBe("readWrite");

    await user.click(toggle);

    expect(select.value).toBe("readOnly");
    expect(readWrite.disabled).toBe(true);
    expect(mcpAccessSelect(/Turn off read-only to allow MCP writes\./)).toBe(
      select,
    );

    await user.click(toggle);

    expect(readWrite.disabled).toBe(false);
    expect(select.value).toBe("readWrite");

    await user.click(toggle);
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: "Save Changes" }));
    expect(getLastPostedMessage()).toEqual({
      type: "saveConnection",
      payload: expect.objectContaining({
        readOnly: true,
        mcpAccess: "readOnly",
      }),
    });
  });

  it("does not suggest turning read-only off when MCP writes were not chosen", () => {
    render(
      <ConnectionFormView
        existing={{
          ...warehouseConnection,
          id: "conn-mcp-ro",
          readOnly: true,
          mcpAccess: "readOnly",
        }}
      />,
    );

    expect(mcpAccessSelect(/only the rights agents need/)).toBeTruthy();
    expect(
      screen.queryByRole("combobox", {
        name: "MCP access",
        description: /Turn off read-only/,
      }),
    ).toBeNull();
  });

  it("does not prefill secret edit fields from existing state", async () => {
    const user = userEvent.setup({ delay: null });

    const elasticView = render(
      <ConnectionFormView
        existing={{
          id: "conn-es",
          name: "Elastic",
          type: "elasticsearch",
          endpoint: "https://cluster.example.com",
          apiKey: "inline-api-key",
          useSecretStorage: true,
          hasStoredSecret: true,
        }}
      />,
    );

    expect(
      (screen.getByLabelText("Elasticsearch API key") as HTMLInputElement)
        .value,
    ).toBe("");

    elasticView.unmount();

    render(
      <ConnectionFormView
        existing={{
          id: "conn-ddb",
          name: "Dynamo",
          type: "dynamodb",
          awsRegion: "us-east-1",
          awsAccessKeyId: "AKIA123",
          awsSecretAccessKey: "secret-key",
          awsSessionToken: "session-token",
          endpoint: "http://localhost:8000",
          useSecretStorage: true,
        }}
      />,
    );

    await user.click(screen.getByRole("button", { name: /dynamodb/i }));

    expect(
      (screen.getByLabelText("AWS access key id") as HTMLInputElement).value,
    ).toBe("");
    expect(
      (screen.getByLabelText("AWS secret access key") as HTMLInputElement)
        .value,
    ).toBe("");
    expect(
      (screen.getByLabelText("AWS session token") as HTMLInputElement).value,
    ).toBe("");
  });
});

describe("MongoDB connection editor", () => {
  it("submits the same authSource and credentials for Test and Save, while keeping editor drafts", async () => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await user.type(screen.getByLabelText("Connection name"), "Mongo fields");
    await user.click(screen.getByRole("button", { name: /mongodb/i }));
    await user.selectOptions(
      screen.getByLabelText("MongoDB authentication"),
      "password",
    );
    await user.type(screen.getByLabelText("Database"), "app");
    await user.type(screen.getByLabelText("Username"), "root");
    await user.type(screen.getByLabelText("Password"), "p@ss");
    await user.type(
      screen.getByLabelText("MongoDB authentication database"),
      "admin",
    );
    expect(
      (screen.getByLabelText("MongoDB URI preview") as HTMLInputElement).value,
    ).not.toContain("p%40ss");
    await user.selectOptions(
      screen.getByLabelText("MongoDB connection method"),
      "uri",
    );
    await user.type(
      screen.getByLabelText("MongoDB connection URI"),
      "mongodb://other/uri-db?authSource=admin&retryWrites=false",
    );
    expect(screen.queryByLabelText("Host")).toBeNull();
    expect(screen.queryByLabelText("Password")).toBeNull();
    await user.selectOptions(
      screen.getByLabelText("MongoDB connection method"),
      "fields",
    );
    expect(
      (
        screen.getByLabelText(
          "MongoDB authentication database",
        ) as HTMLInputElement
      ).value,
    ).toBe("admin");
    await user.click(screen.getByRole("button", { name: /test connection/i }));
    const tested = getLastPostedMessage()?.payload as ConnectionFormSubmission;
    expect(tested).toMatchObject({
      mongoConnectionMode: "fields",
      database: "app",
      authSource: "admin",
      username: "root",
      password: "p@ss",
    });
    expect(tested?.connectionUri).toBeUndefined();
    dispatchTestResult({ success: true });
    await waitFor(() =>
      expect(
        screen
          .getByRole("button", { name: /create connection/i })
          .hasAttribute("disabled"),
      ).toBe(false),
    );
    await submitCreateConnection(user);
    const { requestId: _requestId, ...testedConfig } =
      tested as ConnectionFormSubmission & { requestId?: string };
    expect(getLastPostedMessage()?.payload).toMatchObject({
      ...testedConfig,
      id: expect.any(String),
    });
  });

  it("opens a stored URI with TLS inheritance and explicit credential retention", async () => {
    const user = userEvent.setup({ delay: null });
    render(
      <ConnectionFormView
        existing={{
          id: "saved",
          type: "mongodb",
          name: "Saved",
          mongoConnectionMode: "uri",
          connectionUri: "mongodb+srv://cluster.example/app",
          hasStoredMongoUriCredentials: true,
        }}
      />,
    );
    expect(screen.queryByLabelText("Host")).toBeNull();
    expect(screen.queryByLabelText("TLS mode")).toBeNull();
    expect(
      screen
        .getByRole("switch", { name: /keep saved uri credentials/i })
        .getAttribute("aria-checked"),
    ).toBe("true");
    await user.click(screen.getByRole("button", { name: /save changes/i }));
    expect(getLastPostedMessage()?.payload).toMatchObject({
      mongoConnectionMode: "uri",
      keepMongoUriCredentials: true,
    });
    expect(
      (getLastPostedMessage()?.payload as ConnectionFormSubmission)?.tls,
    ).toBeUndefined();
  });
});

describe("Redis URI connection editor", () => {
  it("rejects a non-Redis URI before sending Test or Save", async () => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={null} />);
    await user.type(screen.getByLabelText("Connection name"), "Invalid Redis");
    await user.click(screen.getByRole("button", { name: /redis/i }));
    await user.selectOptions(
      screen.getByLabelText("Redis connection method"),
      "uri",
    );
    await user.type(
      screen.getByLabelText("Redis connection URI"),
      "http://redis.local:6379/0",
    );
    clearPostedMessages();

    await user.click(screen.getByRole("button", { name: /test connection/i }));

    expect(getLastPostedMessage()).toBeUndefined();
    expect(
      screen.getByText(/valid redis uri starting with redis:\/\//i),
    ).toBeTruthy();
  });

  it("edits and tests URI connections while keeping stored credentials opt-in", async () => {
    const user = userEvent.setup({ delay: null });
    render(
      <ConnectionFormView
        existing={{
          id: "redis-uri",
          name: "Redis URI",
          type: "redis",
          connectionUri: "redis://cache.local:6380/4",
          useSecretStorage: true,
          hasStoredConnectionUriCredentials: true,
        }}
      />,
    );

    expect(
      (screen.getByLabelText("Redis connection method") as HTMLSelectElement)
        .value,
    ).toBe("uri");
    expect(screen.queryByLabelText("Host")).toBeNull();
    expect(screen.queryByLabelText("Password")).toBeNull();
    expect(
      (
        screen.getByRole("switch", { name: "Keep saved URI credentials" }) as
          | HTMLInputElement
          | HTMLElement
      ).getAttribute("aria-checked"),
    ).toBe("true");

    await user.clear(screen.getByLabelText("Redis connection URI"));
    await user.type(
      screen.getByLabelText("Redis connection URI"),
      "redis://cache.local:6380/5",
    );
    clearPostedMessages();
    await user.click(screen.getByRole("button", { name: /test connection/i }));

    expect(getLastPostedMessage()).toMatchObject({
      type: "testConnection",
      payload: {
        type: "redis",
        connectionUri: "redis://cache.local:6380/5",
        keepConnectionUriCredentials: true,
        host: undefined,
        port: undefined,
        database: undefined,
      },
    });
  });
});

describe("Elasticsearch endpoint editor", () => {
  it("offers explicit retention for credentials saved in a URI alias", async () => {
    const user = userEvent.setup({ delay: null });
    render(
      <ConnectionFormView
        existing={{
          id: "elastic-uri",
          name: "Elastic URI",
          type: "elasticsearch",
          connectionUri: "https://elastic.local/base",
          useSecretStorage: true,
          hasStoredConnectionUriCredentials: true,
        }}
      />,
    );
    expect(
      (screen.getByLabelText("Elasticsearch endpoint") as HTMLInputElement)
        .value,
    ).toBe("https://elastic.local/base");
    expect(
      screen
        .getByRole("switch", {
          name: "Keep saved endpoint credentials",
        })
        .getAttribute("aria-checked"),
    ).toBe("true");

    await user.clear(screen.getByLabelText("Elasticsearch endpoint"));
    await user.type(
      screen.getByLabelText("Elasticsearch endpoint"),
      "https://elastic.local/edited",
    );
    await user.type(screen.getByLabelText("Connection name"), " edited");
    await user.click(screen.getByRole("button", { name: /save changes/i }));

    expect(getLastPostedMessage()).toMatchObject({
      type: "saveConnection",
      payload: {
        type: "elasticsearch",
        endpoint: "https://elastic.local/edited",
        keepConnectionUriCredentials: true,
      },
    });
    expect(getLastPostedMessage()?.payload).not.toHaveProperty("connectionUri");
  });
});

describe("saved credential removal controls", () => {
  it.each([
    {
      label: "Remove saved password",
      existing: {
        id: "pg-password",
        name: "Postgres",
        type: "pg" as const,
        host: "localhost",
        database: "app",
        username: "user",
        hasStoredSecret: true,
        useSecretStorage: true,
      },
      payloadFlag: "clearPassword",
    },
    {
      label: "Remove saved AWS credentials",
      existing: {
        id: "dynamo-keys",
        name: "DynamoDB",
        type: "dynamodb" as const,
        awsRegion: "us-east-1",
        hasStoredAwsCredentials: true,
        useSecretStorage: true,
      },
      payloadFlag: "clearAwsCredentials",
    },
  ])("sends $payloadFlag when the user removes a saved secret", async ({
    label,
    existing,
    payloadFlag,
  }) => {
    const user = userEvent.setup({ delay: null });
    render(<ConnectionFormView existing={existing} />);
    await user.click(screen.getByRole("switch", { name: label }));
    await user.click(screen.getByRole("button", { name: /save changes/i }));
    expect(getLastPostedMessage()?.payload).toMatchObject({
      [payloadFlag]: true,
    });
  });
});
