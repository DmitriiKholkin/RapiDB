import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { ConnectionFormExistingState } from "../../src/shared/webviewContracts";
import { ConnectionFormView } from "../../src/webview/components/ConnectionFormView";
import { expectNoAxeViolations, getLastPostedMessage } from "./testUtils";

const existing: ConnectionFormExistingState = {
  id: "colored",
  name: "Colored",
  type: "pg",
  host: "localhost",
  database: "app",
  username: "reader",
  color: "#336791",
};

function postedColor() {
  const message = getLastPostedMessage() as {
    type: string;
    payload: Record<string, unknown>;
  };
  expect(message.type).toBe("saveConnection");
  return message.payload.color;
}

describe("ConnectionFormView icon color", () => {
  it("creates a connection that follows the theme color unless a color is picked", async () => {
    const user = userEvent.setup();
    const { container } = render(<ConnectionFormView existing={null} />);
    await user.type(screen.getByLabelText("Connection name"), "Themed");
    await user.type(screen.getByLabelText("Database"), "app");
    await user.type(screen.getByLabelText("Username"), "reader");

    expect(
      screen.queryByRole("button", { name: "Use theme color" }),
    ).toBeNull();
    await expectNoAxeViolations(container);
    await user.click(screen.getByRole("button", { name: "Create Connection" }));

    expect(postedColor()).toBeUndefined();
  });

  it("saves a picked color", async () => {
    const user = userEvent.setup();
    render(<ConnectionFormView existing={existing} />);

    fireEvent.change(screen.getByLabelText("Connection color"), {
      target: { value: "#00a35c" },
    });
    await user.click(screen.getByRole("button", { name: "Save Changes" }));

    expect(postedColor()).toBe("#00a35c");
  });

  it("goes back to the theme color from a picked color", async () => {
    const user = userEvent.setup();
    const { container } = render(<ConnectionFormView existing={existing} />);

    await expectNoAxeViolations(container);
    await user.click(screen.getByRole("button", { name: "Use theme color" }));
    expect(
      screen.queryByRole("button", { name: "Use theme color" }),
    ).toBeNull();
    await user.click(screen.getByRole("button", { name: "Save Changes" }));

    expect(postedColor()).toBeUndefined();
  });
});
