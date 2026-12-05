import { act, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { ConnectionFormSubmission } from "../../src/shared/webviewContracts/connection";
import { App } from "../../src/webview/components/App";
import { ConnectionFormView } from "../../src/webview/components/ConnectionFormView";
import { SSH_HOST_FINGERPRINT_SHA256 as PIN } from "../support/sshFingerprints";
import { dispatchIncomingMessage, getLastPostedMessage } from "./testUtils";

const pinnedProfile = {
  id: "tunnelled",
  name: "Tunnelled",
  type: "pg" as const,
  host: "db.internal",
  port: 5432,
  database: "app",
  username: "qa",
  password: undefined,
  ssh: {
    host: "bastion.example.com",
    port: 22,
    username: "tunnel",
    authMethod: "privateKey" as const,
    hostVerificationMode: "trustOnFirstUse" as const,
    hostFingerprintSha256: PIN,
  },
  hasStoredSshPrivateKey: true,
};

async function save(user: ReturnType<typeof userEvent.setup>) {
  await user.click(screen.getByRole("button", { name: "Save Changes" }));
  act(() => dispatchIncomingMessage("saveResult", { success: true }));
}

const payload = () =>
  getLastPostedMessage()?.payload as ConnectionFormSubmission;

it("shows the credential repair message when opening a mismatched profile", () => {
  const initial = window.__RAPIDB_INITIAL_STATE__;
  try {
    window.__RAPIDB_INITIAL_STATE__ = {
      view: "connection",
      existing: {
        ...pinnedProfile,
        hasStoredSecret: true,
        credentialBindingMismatch: true,
      },
    };
    render(<App />);
    expect(screen.getByRole("status").textContent).toMatch(
      /Saved credentials do not match.*Re-enter/,
    );
    expect(
      screen.queryByText(/Leave blank to keep the stored password/),
    ).toBeNull();
  } finally {
    window.__RAPIDB_INITIAL_STATE__ = initial;
  }
});

describe("trust-on-first-use SSH fingerprint pin", () => {
  it("keeps the pin while the SSH target is unchanged", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={pinnedProfile} />);

    await save(user);

    expect(payload().ssh?.hostFingerprintSha256).toBe(PIN);
  });

  it.each([
    ["SSH host", "new-bastion.example.com"],
    ["SSH port", "2222"],
  ])("drops the pin when the %s changes", async (label, value) => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={pinnedProfile} />);

    await user.clear(screen.getByLabelText(label));
    await user.type(screen.getByLabelText(label), value);
    await save(user);

    expect(payload().ssh?.hostFingerprintSha256).toBeUndefined();
    expect(
      screen.queryByRole("button", { name: "Reset pinned fingerprint" }),
    ).toBeNull();
  });

  it("keeps the host:port pin on Save when only the SSH username changes", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={pinnedProfile} />);

    await user.clear(screen.getByLabelText("SSH username"));
    await user.type(screen.getByLabelText("SSH username"), "other");
    await save(user);

    expect(payload().ssh).toMatchObject({
      username: "other",
      hostFingerprintSha256: PIN,
    });
    expect(
      screen.getByRole("button", { name: "Reset pinned fingerprint" }),
    ).toBeTruthy();
  });

  it("sends the host:port pin to Test Connection when only the SSH username changes", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={pinnedProfile} />);

    await user.clear(screen.getByLabelText("SSH username"));
    await user.type(screen.getByLabelText("SSH username"), "other");
    await user.click(screen.getByRole("button", { name: "Test Connection" }));

    expect(getLastPostedMessage()?.type).toBe("testConnection");
    expect(payload().ssh).toMatchObject({
      username: "other",
      hostFingerprintSha256: PIN,
    });
  });

  it("sends no pin to Test Connection after the SSH host changes", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={pinnedProfile} />);

    await user.clear(screen.getByLabelText("SSH host"));
    await user.type(
      screen.getByLabelText("SSH host"),
      "new-bastion.example.com",
    );
    await user.click(screen.getByRole("button", { name: "Test Connection" }));

    expect(getLastPostedMessage()?.type).toBe("testConnection");
    expect(payload().ssh?.hostFingerprintSha256).toBeUndefined();
  });

  it("resets the pin from the form", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={pinnedProfile} />);

    expect(
      screen.getByText(`Current pinned fingerprint: ${PIN}`, { exact: false }),
    ).toBeTruthy();
    await user.click(
      screen.getByRole("button", { name: "Reset pinned fingerprint" }),
    );
    await save(user);

    expect(payload().ssh?.hostFingerprintSha256).toBeUndefined();
    expect(
      screen.queryByRole("button", { name: "Reset pinned fingerprint" }),
    ).toBeNull();
  });
});

describe("stored password across a type change", () => {
  it("does not offer to keep the old stored password after switching type", async () => {
    const user = userEvent.setup();
    render(
      <ConnectionFormView
        existing={{
          id: "pg",
          name: "Warehouse",
          type: "pg",
          host: "db.local",
          port: 5432,
          database: "app",
          username: "qa",
          hasStoredSecret: true,
        }}
      />,
    );
    expect(
      screen.getByText("Leave blank to keep the stored password unchanged."),
    ).toBeTruthy();
    const database = screen.getByLabelText("Database");
    await user.clear(database);
    await user.type(database, "other");
    expect(
      screen.getByText(/saved password will not be reused for the new target/i),
    ).toBeTruthy();

    await user.click(screen.getByRole("button", { name: "MySQL / MariaDB" }));

    expect(
      screen.queryByText("Leave blank to keep the stored password unchanged."),
    ).toBeNull();
    expect(
      screen.queryByRole("switch", { name: "Remove saved password" }),
    ).toBeNull();
    await save(user);
    expect(payload().hasStoredSecret).toBeUndefined();
  });
});
