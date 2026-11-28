import type { McpLimits } from "./mcpLimits";

// Left for the JSON envelope around the rows: keys, counters and notes.
export const ENVELOPE_RESERVE_BYTES = 4 * 1024;

export class McpResponseTooLargeError extends Error {
  constructor(limitBytes: number) {
    super(
      `The result does not fit the MCP response limit of ${formatBytes(limitBytes)} even without rows. Narrow the request.`,
    );
    this.name = "McpResponseTooLargeError";
  }
}

export function formatBytes(bytes: number): string {
  return bytes % 1024 === 0 ? `${bytes / 1024} KiB` : `${bytes} bytes`;
}

export function jsonByteLength(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value) ?? "null", "utf8");
}

/** Counts down the bytes one tool response may still spend. */
export class McpByteBudget {
  private remaining: number;

  constructor(limits: Pick<McpLimits, "responseBytes">, fixed?: unknown) {
    this.remaining =
      limits.responseBytes -
      ENVELOPE_RESERVE_BYTES -
      (fixed === undefined ? 0 : jsonByteLength(fixed));
  }

  take(...values: unknown[]): boolean {
    // One more byte per separator that joins items to their siblings.
    const bytes = values.reduce<number>(
      (sum, value) => sum + jsonByteLength(value) + 1,
      0,
    );
    if (bytes > this.remaining) return false;
    this.remaining -= bytes;
    return true;
  }

  /**
   * Takes as much of the start of `text` as fits, up to `maxChars` and cut
   * with the usual marker, or nothing when not even the marker fits.
   */
  takeText(text: string, maxChars: number): string | undefined {
    const bounded = truncateText(text, maxChars);
    if (this.take(bounded)) return bounded;
    let low = 0;
    let high = Math.min(maxChars, text.length) - 1;
    let best: string | undefined;
    while (low <= high) {
      const middle = Math.floor((low + high) / 2);
      const candidate = truncateText(text, middle);
      if (jsonByteLength(candidate) + 1 <= this.remaining) {
        best = candidate;
        low = middle + 1;
      } else {
        high = middle - 1;
      }
    }
    if (best !== undefined) this.take(best);
    return best;
  }
}

export function truncateText(
  text: string,
  maxChars: number,
  onTruncated?: () => void,
): string {
  if (text.length <= maxChars) return text;
  onTruncated?.();
  // Do not leave half of a surrogate pair at the cut. A lone high surrogate
  // is kept, since a valueOffset of maxChars continues right after it.
  const end = splitsSurrogatePair(text, maxChars) ? maxChars - 1 : maxChars;
  return `${text.slice(0, end)}…[truncated: ${text.length} UTF-16 code units in total]`;
}

function binaryToHex(value: Uint8Array): string {
  return `0x${Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("hex")}`;
}

function jsonSafe(
  this: Record<string, unknown>,
  key: string,
  value: unknown,
): unknown {
  // Buffer.toJSON has already run; the holder still has the original cell.
  const original = Object.getOwnPropertyDescriptor(this, key)?.value;
  if (original instanceof Uint8Array) return binaryToHex(original);
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Uint8Array) return binaryToHex(value);
  return value;
}

function serializeObject(value: object): {
  text: string;
  /** False when the text is not JSON, as for a circular object. */
  json: boolean;
} {
  let serialized: string | undefined;
  try {
    serialized = JSON.stringify(value, jsonSafe);
  } catch {
    serialized = undefined;
  }
  return serialized === undefined
    ? { text: String(value), json: false }
    : { text: serialized, json: true };
}

/** Makes one cell JSON-safe and bounded, marking what was cut explicitly. */
export function shapeCell(
  value: unknown,
  limits: Pick<McpLimits, "cellChars">,
  onTruncated?: () => void,
): unknown {
  if (value === null || value === undefined) return null;
  if (typeof value === "string") {
    return truncateText(value, limits.cellChars, onTruncated);
  }
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : String(value);
  }
  if (typeof value === "boolean") return value;
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? null : value.toISOString();
  }
  if (value instanceof Uint8Array) {
    return truncateText(binaryToHex(value), limits.cellChars, onTruncated);
  }
  if (typeof value !== "object") return String(value);
  const serialized = serializeObject(value);
  return serialized.json && serialized.text.length <= limits.cellChars
    ? (JSON.parse(serialized.text) as unknown)
    : truncateText(serialized.text, limits.cellChars, onTruncated);
}

/** One part of a value's text, as read_table returns it with valueOffset. */
export interface McpValuePart {
  part: string;
  /** UTF-16 code units of the text before the part. */
  start: number;
  /** Where the part ends: the valueOffset that reads the next part. */
  end: number;
  totalLength: number;
  ended: boolean;
}

function isHighSurrogate(code: number): boolean {
  return code >= 0xd800 && code <= 0xdbff;
}

function isLowSurrogate(code: number): boolean {
  return code >= 0xdc00 && code <= 0xdfff;
}

/**
 * Whether `index` falls between the two units of a surrogate pair. A lone
 * surrogate is not a pair: an edge next to it stays where it is.
 */
function splitsSurrogatePair(text: string, index: number): boolean {
  return (
    index > 0 &&
    index < text.length &&
    isHighSurrogate(text.charCodeAt(index - 1)) &&
    isLowSurrogate(text.charCodeAt(index))
  );
}

/**
 * The part of `text` from `valueOffset` on, at most `maxChars` long. Neither
 * edge splits a surrogate pair: a start inside one moves back to include it,
 * and an end inside one moves back to leave it for the next part.
 */
export function sliceText(
  text: string,
  valueOffset: number,
  maxChars: number,
): McpValuePart {
  const totalLength = text.length;
  let start = Math.min(valueOffset, totalLength);
  if (splitsSurrogatePair(text, start)) start -= 1;
  let end = Math.min(totalLength, start + maxChars);
  if (splitsSurrogatePair(text, end)) {
    // A part of one unit would otherwise be empty and never move on.
    end = end - 1 > start ? end - 1 : end + 1;
  }
  return {
    part: text.slice(start, end),
    start,
    end,
    totalLength,
    ended: end === totalLength,
  };
}

/**
 * One cell as the part of its text from `valueOffset` on: the text the cut
 * of shapeCell works on (hex for binary, JSON for objects and arrays).
 * Numbers, booleans and null are returned as shapeCell returns them.
 */
export function sliceCell(
  value: unknown,
  valueOffset: number,
  limits: Pick<McpLimits, "cellChars">,
): McpValuePart | number | string | boolean | null {
  if (
    value === null ||
    value === undefined ||
    typeof value === "number" ||
    typeof value === "boolean"
  ) {
    return shapeCell(value, limits) as number | string | boolean | null;
  }
  let text: string;
  if (typeof value === "string") text = value;
  else if (typeof value === "bigint") text = value.toString();
  else if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) return null;
    text = value.toISOString();
  } else if (value instanceof Uint8Array) text = binaryToHex(value);
  else if (typeof value !== "object") text = String(value);
  else text = serializeObject(value).text;
  return sliceText(text, valueOffset, limits.cellChars);
}

export interface ShapedRows {
  rows: unknown[][];
  truncatedCells: number;
  /** Rows that were available but left out to respect the byte budget. */
  droppedRows: number;
  /**
   * With a valueOffset: parts that start before it, because it falls inside
   * a character of two UTF-16 code units.
   */
  movedPartStarts?: number;
}

export function shapeRows(
  rows: readonly (readonly unknown[])[],
  limits: Pick<McpLimits, "cellChars">,
  budget: McpByteBudget,
  valueOffset?: number,
): ShapedRows {
  const shaped: unknown[][] = [];
  let truncatedCells = 0;
  let movedPartStarts = 0;
  for (const row of rows) {
    let truncatedInRow = 0;
    let movedInRow = 0;
    const cells = row.map((cell) => {
      if (valueOffset === undefined) {
        return shapeCell(cell, limits, () => {
          truncatedInRow += 1;
        });
      }
      const sliced = sliceCell(cell, valueOffset, limits);
      if (
        typeof sliced === "object" &&
        sliced !== null &&
        sliced.start < Math.min(valueOffset, sliced.totalLength)
      ) {
        movedInRow += 1;
      }
      return sliced;
    });
    if (!budget.take(cells)) break;
    truncatedCells += truncatedInRow;
    movedPartStarts += movedInRow;
    shaped.push(cells);
  }
  return {
    rows: shaped,
    truncatedCells,
    droppedRows: rows.length - shaped.length,
    ...(valueOffset !== undefined ? { movedPartStarts } : {}),
  };
}

/** Keeps the leading items of a metadata list that fit the byte budget. */
export function fitItems<T>(
  items: readonly T[],
  budget: McpByteBudget,
): { items: T[]; dropped: number } {
  const kept: T[] = [];
  for (const item of items) {
    if (!budget.take(item)) break;
    kept.push(item);
  }
  return { items: kept, dropped: items.length - kept.length };
}

/** The JSON text of one tool response, never above the byte cap. */
export function encodeResponse(
  payload: unknown,
  limits: Pick<McpLimits, "responseBytes">,
): string {
  const text = JSON.stringify(payload);
  if (Buffer.byteLength(text, "utf8") > limits.responseBytes) {
    throw new McpResponseTooLargeError(limits.responseBytes);
  }
  return text;
}
