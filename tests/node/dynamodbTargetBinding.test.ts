import { rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { NodeHttpHandler } from "@smithy/node-http-handler";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ConnectionManager } from "../../src/extension/connectionManager";
import { connectionSessionKey } from "../../src/extension/connectionManagerStore";
import { DynamoDBTarget } from "../../src/extension/dbDrivers/dynamodbTarget";
import type { ConnectionConfig } from "../../src/shared/connectionConfig";
import { createProjectTempDir } from "../runtime/tempDirectories";
import { awsIdentityResponse } from "../support/awsIdentityResponse";
import {
  createExtensionContextStub,
  FakeConnectionManagerStore,
} from "../support/fakeConnectionManagerStore";

vi.mock("vscode", async () => {
  const { MockEventEmitter } = await import("../support/mockVscode");
  return { EventEmitter: MockEventEmitter, window: {} };
});

const firstAccount = "012345678901";
const secondAccount = "109876543210";
const config = {
  id: "dynamo-target",
  name: "DynamoDB",
  type: "dynamodb",
  awsRegion: "us-east-1",
  useSecretStorage: true,
} satisfies ConnectionConfig;

describe("DynamoDB target binding", () => {
  let awsDir: string;
  let store: FakeConnectionManagerStore;
  let manager: ConnectionManager;
  let send: ReturnType<typeof mockHttp>;

  function mockHttp() {
    return vi
      .spyOn(NodeHttpHandler.prototype, "handle")
      .mockImplementation(async (request) => {
        if (request.hostname.startsWith("sts.")) {
          expect(request.hostname).toBe("sts.us-east-1.amazonaws.com");
          expect(request.protocol).toBe("https:");
          expect(request.body).toBe(
            "Action=GetCallerIdentity&Version=2011-06-15",
          );
          const auth = request.headers.authorization;
          expect(auth).toContain("/us-east-1/sts/aws4_request");
          return awsIdentityResponse(
            auth.includes("key-b/") ? secondAccount : firstAccount,
          );
        }
        expect(request.headers["x-amz-target"]).toMatch(/^DynamoDB_20120810\./);
        return {
          response: {
            statusCode: 200,
            headers: {},
            body: Buffer.from('{"TableNames":[]}'),
          },
        };
      });
  }

  beforeEach(async () => {
    awsDir = await createProjectTempDir("dynamodb-target", "aws-config-");
    vi.stubEnv("AWS_CONFIG_FILE", join(awsDir, "config"));
    vi.stubEnv("AWS_SHARED_CREDENTIALS_FILE", join(awsDir, "credentials"));
    vi.stubEnv("AWS_PROFILE", undefined);
    vi.stubEnv("AWS_ENDPOINT_URL", undefined);
    vi.stubEnv("AWS_ENDPOINT_URL_DYNAMODB", undefined);
    vi.stubEnv("AWS_ENDPOINT_URL_STS", "https://must-not-receive.test");
    vi.stubEnv("AWS_USE_DUALSTACK_ENDPOINT", "false");
    vi.stubEnv("AWS_USE_FIPS_ENDPOINT", "false");
    vi.stubEnv("AWS_ACCOUNT_ID_ENDPOINT_MODE", "preferred");
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    vi.stubEnv("AWS_ACCESS_KEY_ID", undefined);
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", undefined);
    vi.stubEnv("AWS_SESSION_TOKEN", undefined);
    send = mockHttp();
    store = new FakeConnectionManagerStore();
    manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
  });

  afterEach(async () => {
    await manager.dispose();
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    await rm(awsDir, { recursive: true, force: true });
  });

  it.each([
    "profile",
    "default",
  ] as const)("revalidates the %s source, allows same-account rotation, and fences changed accounts and saved bindings", async (awsCredentialMode) => {
    async function install(key: string, token: string) {
      if (awsCredentialMode === "profile") {
        await writeFile(
          join(awsDir, "credentials"),
          `[stable-name]\naws_access_key_id = ${key}\naws_secret_access_key = dummy\naws_session_token = ${token}\n`,
        );
      } else {
        vi.stubEnv("AWS_ACCESS_KEY_ID", key);
        vi.stubEnv("AWS_SECRET_ACCESS_KEY", "dummy");
        vi.stubEnv("AWS_SESSION_TOKEN", token);
      }
    }

    await install("key-a", "token-a");
    await manager.saveConnection({
      ...config,
      awsCredentialMode,
      awsProfile: awsCredentialMode === "profile" ? "stable-name" : undefined,
    });
    await manager.connectTo(config.id);
    const oldKey = manager.getQueryTargetSessionKey(config.id);
    if (!oldKey) throw new Error("Expected a verified target");
    expect(oldKey).not.toBe(connectionSessionKey(store.getConnections()[0]));
    await manager.addBookmark(
      config.id,
      '{"TableName":"Example"}',
      undefined,
      oldKey,
    );
    await manager.addToHistory(
      config.id,
      '{"TableName":"Example"}',
      undefined,
      oldKey,
    );
    const driver = manager.getDriver(config.id);
    await install("key-c", "token-rotated");
    await expect(manager.getDriverForQuery(config.id, oldKey)).resolves.toBe(
      driver,
    );
    await driver?.query('{"TableName":"Example","Key":{"id":{"S":"fixture"}}}');
    expect(send.mock.lastCall?.[0].headers).toMatchObject({
      authorization: expect.stringContaining("Credential=key-c/"),
      "x-amz-security-token": "token-rotated",
    });
    const beforeChange = send.mock.calls.length;
    await install("key-b", "token-b");
    await expect(manager.getDriverForQuery(config.id, oldKey)).rejects.toThrow(
      /different target/i,
    );
    expect(
      send.mock.calls.slice(beforeChange).map(([request]) => request.hostname),
    ).toEqual(["sts.us-east-1.amazonaws.com"]);
    expect(manager.getDriver(config.id)).toBeUndefined();
    expect(manager.getQueryTargetSessionKey(config.id)).toBeNull();

    await install("key-a", "token-a");
    await manager.connectTo(config.id, "explicit");
    expect(manager.getQueryTargetSessionKey(config.id)).toBe(oldKey);
    await manager.dispose();
    manager = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
    );
    const saved = store.readBookmarks()[0].targetSessionKey;
    expect(saved).toBe(oldKey);
    expect(store.readHistory()[0].targetSessionKey).toBe(oldKey);
    expect(manager.getQueryTargetSessionKey(config.id)).toBe(oldKey);
    await install("key-b", "token-b");
    await expect(
      manager.getDriverForQuery(config.id, oldKey),
    ).resolves.toBeUndefined();
    expect(manager.getQueryTargetSessionKey(config.id)).not.toBe(oldKey);
    expect(
      send.mock.calls
        .slice(-2)
        .map(([request]) => [
          request.hostname,
          request.headers["x-amz-target"],
        ]),
    ).toEqual([
      ["sts.us-east-1.amazonaws.com", undefined],
      ["dynamodb.us-east-1.amazonaws.com", "DynamoDB_20120810.ListTables"],
    ]);
  });

  it("does not call STS for an SDK-configured custom endpoint and fences endpoint changes", async () => {
    vi.stubEnv("AWS_ENDPOINT_URL_DYNAMODB", "http://localhost:8000/dynamo");
    await manager.saveConnection({
      ...config,
      awsCredentialMode: "static",
      awsAccessKeyId: "key-a",
      awsSecretAccessKey: "dummy",
    });
    await manager.connectTo(config.id);
    const key = manager.getQueryTargetSessionKey(config.id);
    if (!key) throw new Error("Expected a verified local endpoint");
    await expect(
      manager.getDriverForQuery(config.id, key),
    ).resolves.toBeDefined();
    vi.stubEnv("AWS_ENDPOINT_URL_DYNAMODB", "http://localhost:8001/dynamo");
    await expect(manager.getDriverForQuery(config.id, key)).rejects.toThrow(
      /different target/i,
    );
    expect(
      send.mock.calls.map(([request]) => [request.hostname, request.port]),
    ).toEqual([["localhost", 8000]]);
  });

  it("explains an STS endpoint that the SSH host cannot reach", async () => {
    const credentials = { accessKeyId: "key-a", secretAccessKey: "dummy" };
    const target = new DynamoDBTarget(
      new URL("https://dynamodb.us-east-1.amazonaws.com"),
      "us-east-1",
      credentials,
      async () => credentials,
    );
    send.mockRejectedValue(new Error("connect ECONNREFUSED"));
    try {
      target.routeStsThrough({ localHost: "127.0.0.1", localPort: 4567 });
      await expect(target.initialize()).rejects.toThrow(
        /sts\.us-east-1\.amazonaws\.com.*via the SSH host.*VPC endpoint/,
      );
    } finally {
      target.dispose();
    }
  });

  const vpceSts = "vpce-0abc123-def456.sts.us-east-1.vpce.amazonaws.com";

  it("forwards account verification over SSH to the explicit STS endpoint", async () => {
    const { resolveDynamoDBSshEndpoint, routeDynamoDBStsThroughSsh } =
      await import("../../src/extension/dbDrivers/dynamodbConnection");
    const endpoint = await resolveDynamoDBSshEndpoint({
      ...config,
      awsCredentialMode: "static",
      awsAccessKeyId: "key-a",
      awsSecretAccessKey: "dummy",
      awsStsEndpoint: `https://${vpceSts}`,
    } as ConnectionConfig);
    const handlers: NodeHttpHandler[] = [];
    try {
      expect(endpoint.request.extraForwards).toEqual([
        { remoteHost: vpceSts, remotePort: 443 },
      ]);
      const transport = {
        kind: "tcpForward" as const,
        localHost: "127.0.0.1" as const,
        localPort: 1111,
        remoteHost: "dynamodb.us-east-1.amazonaws.com",
        remotePort: 443,
      };
      expect(() =>
        routeDynamoDBStsThroughSsh(endpoint, {
          ...transport,
          extraForwards: [
            {
              localHost: "127.0.0.1",
              localPort: 2222,
              remoteHost: "sts.us-east-1.amazonaws.com",
              remotePort: 443,
            },
          ],
        }),
      ).toThrow(/needs a forward to vpce-0abc123/);
      routeDynamoDBStsThroughSsh(endpoint, {
        ...transport,
        extraForwards: [
          {
            localHost: "127.0.0.1",
            localPort: 3333,
            remoteHost: vpceSts,
            remotePort: 443,
          },
        ],
      });
      send.mockImplementation(async function (this: NodeHttpHandler, request) {
        handlers.push(this);
        expect(request.headers.host).toBe(vpceSts);
        expect(request.headers.authorization).toContain(
          "/us-east-1/sts/aws4_request",
        );
        return awsIdentityResponse(firstAccount);
      });
      await endpoint.target.initialize();
      expect(send.mock.calls.at(-1)?.[0]).toMatchObject({
        hostname: "127.0.0.1",
        port: 3333,
      });
      const resolved = await (
        handlers[0] as unknown as {
          configProvider: Promise<
            { httpsAgent?: { options?: Record<string, unknown> } } | undefined
          >;
        }
      ).configProvider;
      expect(resolved?.httpsAgent?.options).toMatchObject({
        servername: vpceSts,
        rejectUnauthorized: true,
      });
    } finally {
      endpoint.target.dispose();
    }
  });

  it.each([
    ["AWS", undefined],
    ["a custom endpoint", "http://dynamo.internal:8000"],
  ])("checks a connection to %s over SSH without touching the live driver", async (_, endpoint) => {
    const remoteHost = endpoint
      ? "dynamo.internal"
      : "dynamodb.us-east-1.amazonaws.com";
    const dispose = vi.fn(async () => undefined);
    const ssh = new ConnectionManager(
      createExtensionContextStub() as never,
      store,
      {
        createSshRuntime: vi.fn(async () => ({
          transport: {
            kind: "tcpForward" as const,
            localHost: "127.0.0.1" as const,
            localPort: 1111,
            remoteHost,
            remotePort: endpoint ? 8000 : 443,
            extraForwards: [
              {
                localHost: "127.0.0.1" as const,
                localPort: 2222,
                remoteHost: "sts.us-east-1.amazonaws.com",
                remotePort: 443,
              },
            ],
          },
          verifiedFingerprintSha256: `SHA256:${"A".repeat(43)}`,
          dispose,
        })),
      },
    );
    let tunnelDown = false;
    send.mockImplementation(async (request) => {
      if (tunnelDown)
        throw Object.assign(new Error("connect ECONNREFUSED 127.0.0.1:1111"), {
          code: "ECONNREFUSED",
        });
      return request.port === 2222
        ? awsIdentityResponse(firstAccount)
        : {
            response: {
              statusCode: 200,
              headers: {},
              body: Buffer.from('{"TableNames":[]}'),
            },
          };
    });
    try {
      await ssh.saveConnection({
        ...config,
        ...(endpoint ? { endpoint } : {}),
        awsCredentialMode: "static",
        awsAccessKeyId: "key-a",
        awsSecretAccessKey: "dummy",
        ssh: {
          host: "bastion",
          port: 22,
          username: "user",
          authMethod: "password",
          password: "secret",
          hostVerificationMode: "manual",
          hostFingerprintSha256: `SHA256:${"A".repeat(43)}`,
        },
      });
      await ssh.connectTo(config.id);
      const key = ssh.getQueryTargetSessionKey(config.id);
      const live = ssh.getDriver(config.id);
      if (!key || !live) throw new Error("Expected a verified connection");
      const ports = endpoint ? [1111] : [2222, 1111];
      for (let check = 0; check < 2; check++) {
        send.mockClear();
        await expect(ssh.checkConnection(config.id)).resolves.toBeUndefined();
        expect(send.mock.calls.map(([request]) => request.port)).toEqual(ports);
        expect(live.isConnected()).toBe(true);
        await expect(ssh.getDriverForQuery(config.id, key)).resolves.toBe(live);
      }
      await expect(live.listObjects("us-east-1", "")).resolves.toEqual([]);

      if (!endpoint) return;
      tunnelDown = true;
      await expect(ssh.checkConnection(config.id)).resolves.toMatchObject({
        summary: expect.stringMatching(/refused/),
      });
    } finally {
      await ssh.dispose();
      expect(dispose).toHaveBeenCalledOnce();
    }
  });
});
