import { spawnSync } from "node:child_process";
import { spawnNpm } from "./npm-command.mjs";

for (const image of ["redis:7", "redis:6-alpine"]) {
  const pull = spawnSync("docker", ["pull", image], { stdio: "inherit" });
  if (pull.error) throw pull.error;
  if (pull.status !== 0) process.exit(pull.status ?? 1);
}

const child = spawnNpm(
  [
    "exec",
    "--",
    "vitest",
    "run",
    "--project",
    "unit-node",
    "tests/node/redisMutationAclLive.test.ts",
  ],
  {
    stdio: "inherit",
    env: { ...process.env, RAPIDB_REDIS_ACL_LIVE: "1" },
  },
);
child.on("error", (error) => {
  console.error(error);
  process.exitCode = 1;
});
child.on("close", (code) => {
  process.exitCode = code ?? 1;
});
