import { beforeEach } from "vitest";
import { createProjectTempDir } from "../runtime/tempDirectories";
import { createExtensionContextStub } from "./fakeConnectionManagerStore";

export function registerConnectionStorageFixture() {
  let storagePath: string;
  beforeEach(async () => {
    storagePath = await createProjectTempDir("extension-host", "connections-");
  });
  return () => ({
    ...createExtensionContextStub(),
    globalStorageUri: { scheme: "file", fsPath: storagePath },
  });
}
