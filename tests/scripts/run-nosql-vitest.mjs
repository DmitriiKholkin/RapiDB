import { spawnNpm } from "./npm-command.mjs";

const runs = [
  { files: ["tests/node/mcpLiveNoSql.test.ts"] },
  { files: ["tests/node/nosqlLive.test.ts"] },
];

function runVitest(files, env = {}) {
  return new Promise((resolve) => {
    const child = spawnNpm(
      [
        "exec",
        "--",
        "vitest",
        "run",
        "--project",
        "unit-node",
        "--no-file-parallelism",
        ...files,
      ],
      {
        stdio: "inherit",
        env: {
          ...env,
          ...process.env,
          RAPIDB_LIVE_NOSQL: "1",
        },
      },
    );

    child.on("close", (code) => {
      resolve(code ?? 1);
    });

    child.on("error", (error) => {
      console.error(error instanceof Error ? error.message : String(error));
      resolve(1);
    });
  });
}

let exitCode = 0;
for (const { files, env } of runs) {
  const code = await runVitest(files, env);
  if (exitCode === 0) exitCode = code;
}
process.exit(exitCode);
