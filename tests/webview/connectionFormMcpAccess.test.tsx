import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { ConnectionFormExistingState } from "../../src/shared/webviewContracts";
import { ConnectionFormView } from "../../src/webview/components/ConnectionFormView";
import { expectNoAxeViolations, getLastPostedMessage } from "./testUtils";

const existing: ConnectionFormExistingState = {
  id: "mcp-form",
  name: "Orders",
  type: "pg",
  host: "localhost",
  database: "orders",
  username: "reader",
};

function mcpAccess(): HTMLSelectElement {
  return screen.getByRole("combobox", {
    name: "MCP access",
  }) as HTMLSelectElement;
}

async function save(user: ReturnType<typeof userEvent.setup>) {
  await user.click(screen.getByRole("button", { name: "Save Changes" }));
  const message = getLastPostedMessage() as {
    type: string;
    payload: Record<string, unknown>;
  };
  expect(message.type).toBe("saveConnection");
  return message.payload;
}

describe("ConnectionFormView MCP access", () => {
  it("is off by default and leaves an untouched profile without the field", async () => {
    const user = userEvent.setup();
    const { container } = render(<ConnectionFormView existing={existing} />);

    expect(mcpAccess().value).toBe("none");
    expect(
      [...mcpAccess().options].map((option) => [option.value, option.text]),
    ).toEqual([
      ["none", "Not available to MCP clients"],
      ["readOnly", "Read-only: browse and read data"],
      ["readWrite", "Read and write: each write needs your confirmation"],
    ]);
    expect(
      screen.getByText(
        /SQL Server and Oracle allow table reads without enforced read-only mode\./,
      ),
    ).toBeTruthy();
    expect(
      screen.getByText(/Use a least-privilege database role/i),
    ).toBeTruthy();
    expect(screen.getByText(/untrusted input/i)).toBeTruthy();
    await expectNoAxeViolations(container);

    const payload = await save(user);
    expect(payload.mcpAccess).toBeUndefined();
  });

  it("opts a connection in and out", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={existing} />);

    await user.selectOptions(mcpAccess(), "readOnly");
    expect(mcpAccess().value).toBe("readOnly");
    expect((await save(user)).mcpAccess).toBe("readOnly");
  });

  it("opts a connection in for writes and explains the confirmation", async () => {
    const user = userEvent.setup();
    const { container } = render(<ConnectionFormView existing={existing} />);

    expect(screen.queryByText(/choose Run/)).toBeNull();
    await user.selectOptions(mcpAccess(), "readWrite");

    expect(screen.getByText(/the full statement in a review tab/)).toBeTruthy();
    expect(screen.getByText(/can ask for harmful writes/)).toBeTruthy();
    await expectNoAxeViolations(container);
    expect((await save(user)).mcpAccess).toBe("readWrite");
  });

  it("says that a read-only connection refuses MCP writes", async () => {
    const user = userEvent.setup();
    render(
      <ConnectionFormView
        existing={{ ...existing, readOnly: true, mcpAccess: "readWrite" }}
      />,
    );

    expect(mcpAccess().value).toBe("readWrite");
    expect(
      screen.getByText(/Writes from MCP are refused while this connection/),
    ).toBeTruthy();
    expect((await save(user)).mcpAccess).toBe("readWrite");
  });

  it("shows a saved opt-in and saves its withdrawal explicitly", async () => {
    const user = userEvent.setup();
    render(
      <ConnectionFormView existing={{ ...existing, mcpAccess: "readWrite" }} />,
    );

    expect(mcpAccess().value).toBe("readWrite");
    await user.selectOptions(mcpAccess(), "none");
    expect(mcpAccess().value).toBe("none");
    expect((await save(user)).mcpAccess).toBe("none");
  });

  it.each([
    "readOnly",
    "readWrite",
  ] as const)("is switched off and says why when connections are not stored in user settings (%s)", async (stored) => {
    const user = userEvent.setup();
    const { container } = render(
      <ConnectionFormView
        existing={{ ...existing, mcpAccess: stored }}
        mcpAccessUnavailable
      />,
    );

    // Not shown as on: the stored value has no effect here.
    expect(mcpAccess().value).toBe("none");
    expect(mcpAccess().disabled).toBe(true);
    expect(
      screen.getByText(/only connections saved in your user settings/i),
    ).toBeTruthy();
    expect(
      screen.queryByText(
        /SQL Server, Oracle and in-memory SQLite use read_table instead\./,
      ),
    ).toBeNull();
    await expectNoAxeViolations(container);

    // Saving for another reason leaves the stored value as it was.
    expect((await save(user)).mcpAccess).toBe(stored);
  });

  it("is independent of the read-only toggle", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={existing} />);

    await user.selectOptions(mcpAccess(), "readOnly");
    const payload = await save(user);

    expect(payload.readOnly).toBe(false);
    expect(payload.mcpAccess).toBe("readOnly");
  });
});
