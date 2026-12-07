import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { request } from "node:http";
import { MCP_LOOPBACK_ADDRESS } from "./mcpEndpoint";

/**
 * Lets a window whose fixed MCP port is taken learn whether another RapiDB
 * window of this editor holds it, without sending the token anywhere.
 *
 * The asking window sends a random nonce. A RapiDB server answers with an
 * HMAC of the nonce under the token that every window of this editor shares
 * through Secret Storage. Whatever else holds the port cannot compute it,
 * and learns nothing it could use: neither the token nor a bearer header
 * ever goes out. The proof is bound to the port that answers, so a process
 * holding the port cannot pass the question on to a RapiDB server listening
 * on another port and return that server's answer.
 */
export const MCP_IDENTIFY_PATH = "/rapidb/identify";

const PURPOSE = "rapidb-mcp-identify-v1";
const NONCE_PATTERN = /^[A-Za-z0-9_-]{43}$/;
const MAX_ANSWER_BYTES = 1_024;
export const MCP_IDENTIFY_MAX_QUESTION_BYTES = 256;

function proof(port: number, token: string, nonce: string): Buffer {
  return createHmac("sha256", token)
    .update(`${PURPOSE}\n${port}\n${nonce}`, "utf8")
    .digest();
}

/**
 * The server's answer to a parsed question: 400 when it is not one, 503
 * without a token to prove with, else the proof.
 */
export function answerMcpIdentityQuestion(
  question: unknown,
  port: number,
  token: string,
): { status: 200; proof: string } | { status: 400 | 503; error: string } {
  const nonce = (question as { nonce?: unknown } | null)?.nonce;
  if (typeof nonce !== "string" || !NONCE_PATTERN.test(nonce)) {
    return { status: 400, error: "A nonce is required." };
  }
  if (!token) {
    return { status: 503, error: "No token to prove with." };
  }
  return {
    status: 200,
    proof: proof(port, token, nonce).toString("base64url"),
  };
}

/**
 * Whether the server listening on 127.0.0.1 at `port` is a RapiDB MCP server
 * that holds `token`. Anything else, including no answer within
 * `timeoutMs`, counts as no.
 */
export function isRapiDbMcpServerOn(
  port: number,
  token: string,
  timeoutMs = 1_500,
): Promise<boolean> {
  if (!token) return Promise.resolve(false);
  const nonce = randomBytes(32).toString("base64url");
  const expected = proof(port, token, nonce);
  const body = JSON.stringify({ nonce });
  return new Promise((resolve) => {
    let settled = false;
    const finish = (answer: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      outgoing.destroy();
      resolve(answer);
    };
    const outgoing = request(
      {
        host: MCP_LOOPBACK_ADDRESS,
        port,
        method: "POST",
        path: MCP_IDENTIFY_PATH,
        agent: false,
        headers: {
          "content-type": "application/json",
          "content-length": String(Buffer.byteLength(body)),
        },
      },
      (response) => {
        const chunks: Buffer[] = [];
        let received = 0;
        response.on("data", (chunk: Buffer) => {
          received += chunk.byteLength;
          if (received > MAX_ANSWER_BYTES) return finish(false);
          chunks.push(chunk);
        });
        response.on("end", () => {
          if (response.statusCode !== 200) return finish(false);
          try {
            const presented = (
              JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
                proof?: unknown;
              }
            ).proof;
            const bytes =
              typeof presented === "string"
                ? Buffer.from(presented, "base64url")
                : Buffer.alloc(0);
            finish(
              bytes.byteLength === expected.byteLength &&
                timingSafeEqual(bytes, expected),
            );
          } catch {
            finish(false);
          }
        });
        response.on("error", () => finish(false));
      },
    );
    const timer = setTimeout(() => finish(false), timeoutMs);
    outgoing.on("error", () => finish(false));
    outgoing.end(body);
  });
}
