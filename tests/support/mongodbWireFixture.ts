import { createServer, type Socket } from "node:net";
import { types } from "node:util";
import { BSON, type Document } from "mongodb";

function readOpMsg(message: Buffer): Document {
  let command: Document = {};
  const sequences: [string, Document[]][] = [];
  const end = message.readInt32LE(16) & 1 ? message.length - 4 : message.length;
  let offset = 20;
  while (offset < end) {
    const kind = message[offset++];
    const size = message.readInt32LE(offset);
    if (kind === 0) {
      command = BSON.deserialize(message.subarray(offset, offset + size));
    } else {
      const nameEnd = message.indexOf(0, offset + 4);
      const documents: Document[] = [];
      for (let at = nameEnd + 1; at < offset + size; ) {
        const length = message.readInt32LE(at);
        documents.push(BSON.deserialize(message.subarray(at, at + length)));
        at += length;
      }
      sequences.push([
        message.toString("utf8", offset + 4, nameEnd),
        documents,
      ]);
    }
    offset += size;
  }
  for (const [name, documents] of sequences) command[name] = documents;
  return command;
}

export async function startMongoWireFixture(
  respond: (
    command: Document,
    socket: Socket,
  ) => Document | Uint8Array | undefined,
  /** Added to the answer to hello, for example the name of a replica set. */
  hello: Document = {},
) {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => undefined);
    socket.on("close", () => sockets.delete(socket));
    let pending = Buffer.alloc(0);
    socket.on("data", (chunk: Buffer) => {
      pending = Buffer.concat([pending, chunk]);
      while (pending.length >= 4 && pending.length >= pending.readInt32LE(0)) {
        const length = pending.readInt32LE(0);
        const message = pending.subarray(0, length);
        pending = pending.subarray(length);
        const legacy = message.readInt32LE(12) === 2004;
        const command = legacy ? { ismaster: true } : readOpMsg(message);
        const reply =
          command.ismaster || command.hello
            ? {
                ok: 1,
                ismaster: true,
                isWritablePrimary: true,
                helloOk: true,
                minWireVersion: 0,
                maxWireVersion: 21,
                ...hello,
              }
            : respond(command, socket);
        if (!reply) continue;
        const document = types.isUint8Array(reply)
          ? reply
          : BSON.serialize(reply);
        const prefix = Buffer.alloc(legacy ? 36 : 21);
        prefix.writeInt32LE(prefix.length + document.length, 0);
        prefix.writeInt32LE(message.readInt32LE(4), 8);
        prefix.writeInt32LE(legacy ? 1 : 2013, 12);
        if (legacy) prefix.writeInt32LE(1, 32);
        socket.write(Buffer.concat([prefix, document]));
      }
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  if (!address || typeof address === "string")
    throw new Error("No MongoDB port");
  return {
    port: address.port,
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
    },
  };
}
