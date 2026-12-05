import { spawnNpm } from "./npm-command.mjs";

const REDIS_URL = "redis://:redis_pass123@127.0.0.1:6379/0";
const MONGO_URL = "mongodb://mongo_admin:mongo_pass123@127.0.0.1:27017/admin";
const ELASTICSEARCH_URL = "http://127.0.0.1:9200";

// The MCP matrix brings its own fixtures and does not read the seed. The
// checks after it drop and rewrite parts of the seed. The last ones bring
// their own keys, documents and indexes; their files name no server, so the
// services of this stack are named here, unless the environment does.
const runs = [
  { files: ["tests/node/mcpLiveNoSql.test.ts"] },
  {
    files: [
      "tests/node/nosqlLive.test.ts",
      "tests/node/mutationDataSafetyLive.test.ts",
      "tests/node/dynamodbNativeSafety.test.ts",
      "tests/node/queryTargetSafetyLive.test.ts",
      "tests/node/mongodbMongoshRegexSafety.test.ts",
      "tests/node/exactKeyLookupLive.test.ts",
      "tests/node/emptyExactFiltersLive.test.ts",
      "tests/node/redisQuicklistReadLive.test.ts",
      "tests/node/mongodbInsertRejectedLive.test.ts",
    ],
  },
  {
    files: [
      "tests/node/redisJsonWritePrecision.test.ts",
      "tests/node/redisMutationPreviewSafety.test.ts",
      "tests/node/redisQueryInputSafetyLive.test.ts",
      "tests/node/redisBinaryKeyIdentityAudit.test.ts",
      "tests/node/redisPrefixScopeLive.test.ts",
      "tests/node/elasticsearchIdentityLive.test.ts",
      "tests/node/elasticsearchRejectedWriteLive.test.ts",
      "tests/node/elasticsearchFilteredPagingLive.test.ts",
      "tests/node/elasticsearchSourceComparisonLive.test.ts",
      "tests/node/mongodbScriptPreflight.test.ts",
      "tests/node/mongodbHelperSemanticsSafety.test.ts",
      "tests/node/mongodbMongoshDateSafety.test.ts",
      "tests/node/mongodbDbRefTableLive.test.ts",
      "tests/node/mongodbMutationArgumentsSafety.test.ts",
      "tests/node/mongodbScopedCatalogLive.test.ts",
      "tests/node/mongodbMcpTypedValuesLive.test.ts",
      "tests/node/mongodbFinalQaLive.test.ts",
    ],
    env: {
      RAPIDB_REDIS_QUERY_AUDIT_URL: REDIS_URL,
      RAPIDB_REDIS_BINARY_KEY_AUDIT_URL: REDIS_URL,
      RAPIDB_REDIS_PREFIX_AUDIT_URL: REDIS_URL,
      RAPIDB_ES_IDENTITY_TEST_URL: ELASTICSEARCH_URL,
      RAPIDB_ES_SCRIPT_TEST_URL: ELASTICSEARCH_URL,
      RAPIDB_MONGO_PREFLIGHT_AUDIT_URL: MONGO_URL,
      RAPIDB_MONGO_DATE_AUDIT_URL: MONGO_URL,
      RAPIDB_MONGO_DBREF_TEST_URL: MONGO_URL,
      RAPIDB_MONGO_ARGUMENTS_AUDIT_URI: MONGO_URL,
      RAPIDB_MONGO_SCOPED_TEST_ADMIN_URL: MONGO_URL,
    },
  },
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
