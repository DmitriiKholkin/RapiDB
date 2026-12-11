import { BSON, Code, type Document, Long } from "mongodb";
import { describe, expect, it } from "vitest";
import {
  iterateMongoTableCursor,
  readMongoExportCursor,
} from "../../src/extension/dbDrivers/mongodbExportBson";
import { toMongoTypedJson } from "../../src/extension/dbDrivers/mongodbTypedJson";

describe("MongoDB Code scope that reads as a DBRef (review 2, finding 4)", () => {
  async function bothReaders(bytes: Uint8Array): Promise<unknown[]> {
    const cursor = {
      map: (fn: (value: Document) => Document) => ({
        toArray: async () => [fn(bytes as unknown as Document)],
      }),
    };
    const [found] = await readMongoExportCursor(cursor as never);
    const read: Document[] = [];
    for await (const { document } of iterateMongoTableCursor(
      (async function* () {
        yield Buffer.from(bytes) as unknown as Document;
      })(),
      () => undefined,
    )) {
      read.push(document);
    }
    return [found, read[0]].map((document) =>
      JSON.parse(JSON.stringify(toMongoTypedJson(document?.v))),
    );
  }

  it("returns the extreme date stored as a scope's $id exactly", async () => {
    const bytes = Buffer.from(
      BSON.serialize({
        v: new Code("a", { $ref: "c", $id: Long.MAX_VALUE }),
      }),
    );
    const element = Buffer.concat([
      Buffer.from([0x12]),
      Buffer.from("$id"),
      Buffer.from([0]),
    ]);
    bytes[bytes.indexOf(element)] = 0x09;
    for (const value of await bothReaders(bytes)) {
      expect(value).toEqual({
        $code: "a",
        $scope: {
          $literal: {
            $ref: "c",
            $id: { $date: { $numberLong: "9223372036854775807" } },
          },
        },
      });
    }
  });
});
