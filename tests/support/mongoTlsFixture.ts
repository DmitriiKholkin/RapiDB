import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createProjectTempDir } from "../runtime/tempDirectories";

export async function createMongoTlsCertificates() {
  const directory = await createProjectTempDir("unit-node", "mongo-tls-");
  const path = (name: string) => join(directory, name);
  const openssl = (...args: string[]) =>
    execFileSync("openssl", args, { cwd: directory, stdio: "pipe" });
  openssl(
    "req",
    "-x509",
    "-newkey",
    "rsa:2048",
    "-nodes",
    "-days",
    "2",
    "-subj",
    "/CN=RapiDB test CA",
    "-keyout",
    "ca.key",
    "-out",
    "ca.pem",
  );
  for (const [name, extensions] of [
    ["server", "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:db.internal"],
    [
      "ip",
      "extendedKeyUsage=serverAuth\nsubjectAltName=IP:192.0.2.12,IP:2001:db8::12",
    ],
    ["client", "extendedKeyUsage=clientAuth"],
  ]) {
    writeFileSync(path(`${name}.ext`), extensions);
    openssl(
      "req",
      "-new",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-subj",
      `/CN=${name}`,
      "-keyout",
      `${name}.key`,
      "-out",
      `${name}.csr`,
    );
    openssl(
      "x509",
      "-req",
      "-in",
      `${name}.csr`,
      "-CA",
      "ca.pem",
      "-CAkey",
      "ca.key",
      "-CAcreateserial",
      "-days",
      "2",
      "-extfile",
      `${name}.ext`,
      "-out",
      `${name}.pem`,
    );
  }
  return {
    caFilePath: path("ca.pem"),
    certFilePath: path("client.pem"),
    keyFilePath: path("client.key"),
    ca: readFileSync(path("ca.pem")),
    serverCert: readFileSync(path("server.pem")),
    serverKey: readFileSync(path("server.key")),
    ipCert: readFileSync(path("ip.pem")),
    ipKey: readFileSync(path("ip.key")),
  };
}
