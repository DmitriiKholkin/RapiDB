import { describe, expect, it } from "vitest";
import { MCP_LIMITS } from "../../src/extension/mcp/mcpLimits";
import {
  ENVELOPE_RESERVE_BYTES,
  encodeResponse,
  fitItems,
  jsonByteLength,
  McpByteBudget,
  McpResponseTooLargeError,
  shapeCell,
  shapeRows,
  sliceCell,
  sliceText,
  truncateText,
} from "../../src/extension/mcp/mcpResultShaping";

const limits = { cellChars: 10, responseBytes: 8 * 1024 };

describe("MCP result shaping", () => {
  it("keeps the documented limits sized for a model context", () => {
    expect(MCP_LIMITS.defaultRows).toBe(50);
    expect(MCP_LIMITS.maxRows).toBe(1000);
    expect(MCP_LIMITS.responseBytes).toBe(48 * 1024);
    expect(MCP_LIMITS.cellChars).toBe(500);
    expect(MCP_LIMITS.operationTimeoutMs).toBe(30_000);
    expect(Object.isFrozen(MCP_LIMITS)).toBe(true);
  });

  it("marks cut text with its original length and never splits a surrogate pair", () => {
    expect(truncateText("short", 10)).toBe("short");
    expect(truncateText("abcdefghijklmno", 10)).toBe(
      "abcdefghij…[truncated: 15 UTF-16 code units in total]",
    );
    const emoji = `${"a".repeat(9)}😀tail`;
    const cut = truncateText(emoji, 10);
    expect(cut.startsWith("aaaaaaaaa…[truncated")).toBe(true);
    expect(() => encodeURIComponent(cut)).not.toThrow();
  });

  it("turns every cell into bounded JSON-safe data", () => {
    let truncated = 0;
    const shape = (value: unknown) =>
      shapeCell(value, limits, () => {
        truncated += 1;
      });

    expect(shape(null)).toBeNull();
    expect(shape(undefined)).toBeNull();
    expect(shape(42)).toBe(42);
    expect(shape(Number.NaN)).toBe("NaN");
    expect(shape(Number.POSITIVE_INFINITY)).toBe("Infinity");
    expect(shape(true)).toBe(true);
    expect(shape(9007199254740993n)).toBe("9007199254740993");
    expect(shape(new Date("2026-01-02T03:04:05.000Z"))).toBe(
      "2026-01-02T03:04:05.000Z",
    );
    expect(shape(new Date(Number.NaN))).toBeNull();
    expect(shape(Buffer.from([0xde, 0xad]))).toBe("0xdead");
    expect(shape({ a: 1 })).toEqual({ a: 1 });
    expect(shape({ n: 1n, b: Buffer.from([1]) })).toBe(
      '{"n":"1","…[truncated: 20 UTF-16 code units in total]',
    );
    expect(truncated).toBe(1);

    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(typeof shape(circular)).toBe("string");
    expect(shape(Buffer.alloc(64, 0xff))).toMatch(
      /^0xffffffff…\[truncated: 130 UTF-16 code units in total\]$/,
    );
  });

  it("stops adding rows when the byte budget is spent", () => {
    const rows = Array.from({ length: 2000 }, (_, index) => [
      index,
      "0123456789",
    ]);
    const shaped = shapeRows(rows, limits, new McpByteBudget(limits));

    expect(shaped.rows.length).toBeGreaterThan(0);
    expect(shaped.rows.length).toBeLessThan(rows.length);
    expect(shaped.droppedRows).toBe(rows.length - shaped.rows.length);
    expect(shaped.truncatedCells).toBe(0);
    expect(() => encodeResponse({ rows: shaped.rows }, limits)).not.toThrow();
  });

  it("preserves objects shaped like Buffer JSON, including in value parts", () => {
    const fake = { type: "Buffer", data: [65, 66] };
    const mixed = {
      fake,
      real: Buffer.from([65, 66]),
      typed: Uint8Array.of(67),
    };
    const expected = { fake, real: "0x4142", typed: "0x43" };
    const roomy = { cellChars: 500 };
    expect(shapeCell(mixed, roomy)).toEqual(expected);
    expect(sliceCell(mixed, 2, roomy)).toMatchObject({
      part: JSON.stringify(expected).slice(2),
      ended: true,
    });
  });

  it("counts cut cells only in the rows it returns", () => {
    const shaped = shapeRows(
      [
        ["a long value that is cut", 1],
        ["ok", "another long value that is cut"],
      ],
      limits,
      new McpByteBudget(limits),
    );
    expect(shaped.truncatedCells).toBe(2);
    expect(shaped.droppedRows).toBe(0);
  });

  it("charges fixed parts of the response to the same budget", () => {
    const fixed = { columns: ["x".repeat(3900)] };
    const roomy = fitItems(["a", "b", "c"], new McpByteBudget(limits));
    const tight = fitItems(
      ["y".repeat(100), "z".repeat(100)],
      new McpByteBudget(limits, fixed),
    );
    expect(roomy).toEqual({ items: ["a", "b", "c"], dropped: 0 });
    expect(tight.items).toEqual(["y".repeat(100)]);
    expect(tight.dropped).toBe(1);
  });

  it("counts the fixed part and one separator per item, to the byte", () => {
    // '"ab"' is 4 bytes; each one-digit item is 1 byte and its separator.
    const budget = new McpByteBudget(
      { responseBytes: ENVELOPE_RESERVE_BYTES + 4 + 3 * 2 },
      "ab",
    );

    expect(fitItems([1, 2, 3, 4], budget)).toEqual({
      items: [1, 2, 3],
      dropped: 1,
    });
  });

  it("takes as much of a text as the budget has room for, with the marker", () => {
    const text = "t".repeat(10_000);
    const budget = new McpByteBudget(limits);
    const kept = budget.takeText(text, 20_000);

    expect(kept).toMatch(
      /^t+…\[truncated: 10000 UTF-16 code units in total\]$/,
    );
    expect(jsonByteLength(kept)).toBeLessThanOrEqual(
      limits.responseBytes - 4 * 1024,
    );
    expect(budget.takeText("more", 20_000)).toBeUndefined();
    expect(new McpByteBudget(limits).takeText("short", 3)).toBe(
      "sho…[truncated: 5 UTF-16 code units in total]",
    );
  });

  it("does not charge any of a group when a tentative reservation fails", () => {
    const budget = new McpByteBudget({
      responseBytes: ENVELOPE_RESERVE_BYTES + 4,
    });
    expect(budget.take(1, "x")).toBe(false);
    expect(budget.take(1, 2)).toBe(true);
    expect(budget.take(3)).toBe(false);
  });

  it("returns the part of a value's text from valueOffset on, with where it ends", () => {
    const text = "abcdefghijklmnopqrstuvwxy";
    const read = (valueOffset: number) => sliceCell(text, valueOffset, limits);

    expect(read(0)).toEqual({
      part: "abcdefghij",
      start: 0,
      end: 10,
      totalLength: 25,
      ended: false,
    });
    expect(read(10)).toEqual({
      part: "klmnopqrst",
      start: 10,
      end: 20,
      totalLength: 25,
      ended: false,
    });
    expect(read(20)).toEqual({
      part: "uvwxy",
      start: 20,
      end: 25,
      totalLength: 25,
      ended: true,
    });
    // Exactly at the end, past it, and far past it: an empty, ended part.
    for (const valueOffset of [25, 26, Number.MAX_SAFE_INTEGER]) {
      expect(read(valueOffset)).toEqual({
        part: "",
        start: 25,
        end: 25,
        totalLength: 25,
        ended: true,
      });
    }
    // One unit short of the end is not the end.
    expect(sliceText(text, 14, 10)).toMatchObject({ end: 24, ended: false });
    // Following "end" reads the text exactly once.
    let whole = "";
    for (let offset = 0, ended = false; !ended; ) {
      const part = sliceText(text, offset, 7);
      whole += part.part;
      ({ ended } = part);
      offset = part.end;
    }
    expect(whole).toBe(text);
  });

  it("slices the same text the cut works on: hex for binary, JSON for objects", () => {
    const bytes = Buffer.from(Array.from({ length: 12 }, (_, index) => index));
    const hex = `0x${bytes.toString("hex")}`;
    expect(shapeCell(bytes, limits)).toBe(truncateText(hex, limits.cellChars));
    expect(sliceCell(bytes, 10, limits)).toEqual({
      part: hex.slice(10, 20),
      start: 10,
      end: 20,
      totalLength: hex.length,
      ended: false,
    });

    const object = { n: 1n, b: Buffer.from([1]), text: "ok" };
    const json = '{"n":"1","b":"0x01","text":"ok"}';
    expect(shapeCell(object, limits)).toBe(truncateText(json, 10));
    expect(sliceCell(object, 0, limits)).toMatchObject({
      part: json.slice(0, 10),
      totalLength: json.length,
    });
    // An object short enough not to be cut is still returned as text.
    expect(sliceCell({ a: 1 }, 0, limits)).toEqual({
      part: '{"a":1}',
      start: 0,
      end: 7,
      totalLength: 7,
      ended: true,
    });
    expect(sliceCell([1, 2], 3, limits)).toMatchObject({
      part: "2]",
      ended: true,
    });

    // What is never cut comes back as shapeCell returns it.
    expect(sliceCell(null, 10, limits)).toBeNull();
    expect(sliceCell(undefined, 10, limits)).toBeNull();
    expect(sliceCell(42, 10, limits)).toBe(42);
    expect(sliceCell(false, 10, limits)).toBe(false);
    expect(sliceCell(new Date(Number.NaN), 0, limits)).toBeNull();
    expect(
      sliceCell(new Date("2026-01-02T03:04:05.000Z"), 10, limits),
    ).toMatchObject({ part: "T03:04:05.", totalLength: 24 });
  });

  it("never splits a character of two UTF-16 units at either edge of a part", () => {
    // The emoji takes units 9 and 10.
    const text = `${"a".repeat(9)}😀${"b".repeat(10)}`;

    const first = sliceText(text, 0, 10);
    expect(first).toEqual({
      part: "a".repeat(9),
      start: 0,
      end: 9,
      totalLength: 21,
      ended: false,
    });
    const second = sliceText(text, first.end, 10);
    expect(second.part).toBe(`😀${"b".repeat(8)}`);
    expect(second.start).toBe(9);
    // A valueOffset inside the emoji starts the part one unit earlier.
    expect(sliceText(text, 10, 10)).toMatchObject({
      part: `😀${"b".repeat(8)}`,
      start: 9,
      end: 19,
    });
    for (const part of [first, second, sliceText(text, 10, 10)]) {
      expect(() => encodeURIComponent(part.part)).not.toThrow();
    }
    // A part of one unit that would split it takes the whole character.
    expect(sliceText("😀😀", 0, 1)).toMatchObject({ part: "😀", end: 2 });
    expect(sliceText("😀😀", 1, 1)).toMatchObject({
      part: "😀",
      start: 0,
      end: 2,
    });
  });

  it("keeps a lone high surrogate at the cut, so valueOffset continues right after it", () => {
    const cellChars = MCP_LIMITS.cellChars;
    const text = `${"a".repeat(cellChars - 1)}\ud83d${"b".repeat(20)}`;
    const cut = truncateText(text, cellChars);
    expect(cut.slice(0, cut.indexOf("…[truncated"))).toBe(
      text.slice(0, cellChars),
    );
    expect(sliceText(text, cellChars, cellChars)).toMatchObject({
      part: "b".repeat(20),
      start: cellChars,
      ended: true,
    });
    // A lone surrogate at either edge of a part does not move it.
    expect(sliceText("ab\ud83dcd", 0, 3)).toMatchObject({ part: "ab\ud83d" });
    expect(sliceText("ab\ude00cd", 3, 3)).toMatchObject({ start: 3 });
  });

  it("reassembles any text, well-formed or not, from offset 0 and from the cut", () => {
    // A fixed seed: the same strings on every run.
    let seed = 0x5eed;
    const random = (below: number) => {
      seed = (Math.imul(seed, 1103515245) + 12345) >>> 0;
      return (seed >>> 8) % below;
    };
    // Well-formed pieces first, then lone high and low surrogates.
    const pieces = ["a", "é", "😀", "􏿿", "\ud83d", "\ude00"];
    const walk = (text: string, from: number, maxChars: number) => {
      let whole = "";
      for (let offset = from, steps = 0; ; steps++) {
        expect(steps).toBeLessThanOrEqual(text.length);
        const part = sliceText(text, offset, maxChars);
        expect(part.start).toBe(Math.min(offset, text.length));
        whole += part.part;
        if (part.ended) return whole;
        expect(part.end).toBeGreaterThan(part.start);
        offset = part.end;
      }
    };
    for (let round = 0; round < 3000; round++) {
      const maxChars = 1 + random(12);
      const wellFormed = round % 2 === 0;
      let text = "";
      for (let count = random(40); count > 0; count--) {
        text += pieces[random(wellFormed ? 4 : pieces.length)];
      }
      expect(walk(text, 0, maxChars)).toBe(text);
      if (text.length <= maxChars) continue;
      const cut = truncateText(text, maxChars);
      const kept = cut.slice(0, cut.indexOf("…[truncated"));
      expect(text.startsWith(kept)).toBe(true);
      // The advice continues at maxChars; the part may start one unit
      // earlier, exactly where the kept text ends.
      const first = sliceText(text, maxChars, maxChars);
      expect(first.start).toBe(kept.length);
      expect(kept + walk(text, first.start, maxChars)).toBe(text);
    }
  });

  it("slices every text cell of every row, counts moved starts, and keeps the budget", () => {
    const text = `${"a".repeat(9)}😀tail`;
    const shaped = shapeRows(
      [
        [1, text, "short"],
        [2, "x".repeat(30), null],
      ],
      limits,
      new McpByteBudget(limits),
      10,
    );
    expect(shaped.rows).toEqual([
      [
        1,
        { part: "😀tail", start: 9, end: 15, totalLength: 15, ended: true },
        { part: "", start: 5, end: 5, totalLength: 5, ended: true },
      ],
      [
        2,
        {
          part: "x".repeat(10),
          start: 10,
          end: 20,
          totalLength: 30,
          ended: false,
        },
        null,
      ],
    ]);
    expect(shaped.truncatedCells).toBe(0);
    expect(shaped.movedPartStarts).toBe(1);

    const many = Array.from({ length: 2000 }, (_, index) => [
      index,
      "€".repeat(40),
    ]);
    const tight = shapeRows(many, limits, new McpByteBudget(limits), 10);
    expect(tight.rows.length).toBeGreaterThan(0);
    expect(tight.droppedRows).toBe(many.length - tight.rows.length);
    expect(() => encodeResponse({ rows: tight.rows }, limits)).not.toThrow();
    expect(
      shapeRows(many, limits, new McpByteBudget(limits)),
    ).not.toHaveProperty("movedPartStarts");
  });

  it("refuses to encode a response above the byte cap", () => {
    expect(() =>
      encodeResponse({ blob: "€".repeat(limits.responseBytes) }, limits),
    ).toThrow(McpResponseTooLargeError);
    expect(encodeResponse({ ok: true }, limits)).toBe('{"ok":true}');
  });

  it("keeps the sign of a negative zero, in a cell and inside a JSON value", () => {
    const roomy = { cellChars: 500, responseBytes: 8 * 1024 };
    const shaped = shapeRows(
      [[-0, 0, { a: -0, b: [0, -0] }, "-0"]],
      roomy,
      new McpByteBudget(roomy),
    );
    const text = encodeResponse({ rows: shaped.rows }, roomy);
    expect(text).toBe('{"rows":[[-0.0,0,{"a":-0.0,"b":[0,-0.0]},"-0"]]}');
    const parsed = JSON.parse(text) as { rows: unknown[][] };
    expect(Object.is(parsed.rows[0][0], -0)).toBe(true);
    expect(jsonByteLength(-0)).toBe(4);
    expect(jsonByteLength({ a: -0 })).toBe(Buffer.byteLength('{"a":-0.0}'));
    expect(shapeCell({ a: -0 }, { cellChars: 8 })).toBe(
      '{"a":-0.…[truncated: 10 UTF-16 code units in total]',
    );
    expect(sliceCell({ a: -0 }, 5, roomy)).toMatchObject({ part: "-0.0}" });
  });
});
