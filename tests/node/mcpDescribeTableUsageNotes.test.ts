import { readFileSync } from "node:fs";
import { expect, it } from "vitest";

it("documents supplementary describe_table errors separately from column-discovery failures", () => {
  const text = readFileSync(
    new URL("../../docs/usage-notes.md", import.meta.url),
    "utf8",
  );
  const guide = text
    .split("\n")
    .find((line) => line.includes("In `describe_table`,"));
  expect(guide).toMatch(
    /supplementary sections? \(indexes, foreign keys, constraints, triggers, and the optional engine definition\).*`errors`/,
  );
  expect(guide).toMatch(/If column discovery fails, the whole call fails/);
});
