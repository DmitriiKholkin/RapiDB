import { afterEach, beforeAll, vi } from "vitest";
import { ensureRunTempRoot } from "../runtime/tempDirectories";

(globalThis as Record<symbol, unknown>)[
  Symbol.for("rapidb.sqlite.allowDevelopmentRuntime")
] = true;

beforeAll(async () => {
  process.env.TZ = "UTC";
  await ensureRunTempRoot();
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});
