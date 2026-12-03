import { randomUUID } from "node:crypto";
import { errors, Serializer } from "@elastic/elasticsearch";
import {
  isRoundTripJsonNumberToken,
  JsonNumericPrecisionError,
  parseJsonForWrite,
} from "../utils/jsonWriteSafety";

export function stringifyElasticsearchJson(
  value: unknown,
  space?: number,
): string {
  const marker = `rapidb-negative-zero-${randomUUID()}`;
  let hasNegativeZero = false;
  const json = JSON.stringify(
    value,
    (_key, entry: unknown) => {
      if (Object.is(entry, -0)) {
        hasNegativeZero = true;
        return marker;
      }
      return entry;
    },
    space,
  );
  return hasNegativeZero ? json.replaceAll(`"${marker}"`, "-0.0") : json;
}

/**
 * A request body. Its numbers must round-trip, except the integers of a
 * search's top-level search_after: sort values Elasticsearch returned beyond
 * 2^53 (a long, or a date_nanos it reads only as a number), sent back as the
 * same JSON number.
 */
export function parseElasticsearchRequestBody(
  text: string,
  search: boolean,
): unknown {
  const rawJson = (JSON as { rawJSON?: (text: string) => unknown }).rawJSON;
  if (!search || rawJson === undefined)
    return parseJsonForWrite(text, isRoundTripJsonNumberToken);
  JSON.parse(text);
  const tokens = /"(?:\\.|[^"\\])*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|[{}[\],]/g;
  const frames: Array<{ object: boolean; key?: string; expectsKey: boolean }> =
    [];
  const exact: Array<[number, number]> = [];
  for (const match of text.matchAll(tokens)) {
    const token = match[0];
    const frame = frames.at(-1);
    if (token === "{" || token === "[") {
      frames.push({ object: token === "{", expectsKey: token === "{" });
    } else if (token === "}" || token === "]") {
      frames.pop();
    } else if (token === ",") {
      if (frame?.object) frame.expectsKey = true;
    } else if (token.startsWith('"')) {
      if (frame?.object && frame.expectsKey) {
        frame.key = JSON.parse(token) as string;
        frame.expectsKey = false;
      }
    } else if (!isRoundTripJsonNumberToken(token)) {
      const inSearchAfter =
        frames.length === 2 &&
        frames[0].key === "search_after" &&
        frame?.object === false;
      if (!inSearchAfter || !/^-?\d+$/.test(token))
        throw new JsonNumericPrecisionError(token);
      exact.push([match.index, match.index + token.length]);
    }
  }
  if (exact.length === 0) return JSON.parse(text);
  const marker = `rapidb-exact-number-${randomUUID()}:`;
  let marked = "";
  let cursor = 0;
  for (const [start, end] of exact) {
    marked += `${text.slice(cursor, start)}"${marker}${text.slice(start, end)}"`;
    cursor = end;
  }
  const body = JSON.parse(marked + text.slice(cursor)) as {
    search_after: unknown;
  };
  if (!Array.isArray(body.search_after)) return body;
  body.search_after = body.search_after.map((value) =>
    typeof value === "string" && value.startsWith(marker)
      ? rawJson(value.slice(marker.length))
      : value,
  );
  return body;
}

export class ElasticsearchSerializer extends Serializer {
  override serialize(object: Record<string, unknown>): string {
    try {
      return stringifyElasticsearchJson(object);
    } catch (error) {
      throw new errors.SerializationError(
        error instanceof Error ? error.message : String(error),
        object,
      );
    }
  }

  override deserialize<T = unknown>(json: string): T {
    const parsed = super.deserialize<T>(json);
    // A document GET (or the not-found reply to one) has a boolean found.
    const documentGet =
      parsed !== null &&
      typeof parsed === "object" &&
      !Array.isArray(parsed) &&
      typeof (parsed as { found?: unknown }).found === "boolean";
    const tokens =
      /"(?:\\.|[^"\\])*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|[{}[\]:,]|[^"{}[\]:,\d-]+/y;
    const frames: Frame[] = [];
    // Unsafe numbers of document data keep their text: marked as strings
    // here, then made raw JSON again, which JSON.stringify writes verbatim.
    const rawJson = (JSON as { rawJSON?: (text: string) => unknown }).rawJSON;
    const rawMarker = `rapidb-raw-number-${randomUUID()}:`;
    let rawTokens = false;
    const lenientTokens: Array<[number, number, string]> = [];
    const reject = () =>
      new errors.DeserializationError(
        "Elasticsearch response rejected to avoid losing numeric precision. A JSON number cannot round-trip safely through this client's numeric representation.",
        json,
      );
    let match = tokens.exec(json);
    let scanned = 0;
    while (match !== null) {
      const token = match[0];
      scanned = tokens.lastIndex;
      const frame = frames[frames.length - 1];
      const mode =
        frame === undefined
          ? "strict"
          : frame.object
            ? childNumericMode(frames, frame.key, documentGet)
            : frame.mode;
      if (token === "{" || token === "[") {
        frames.push({
          object: token === "{",
          mode,
          slot: frame?.object ? frame.key : undefined,
          key: undefined,
          expectsKey: token === "{",
        });
      } else if (token === "}" || token === "]") {
        frames.pop();
      } else if (token === ",") {
        if (frame?.object) frame.expectsKey = true;
      } else if (token.startsWith('"')) {
        if (frame?.object && frame.expectsKey) {
          frame.key = token.includes("\\")
            ? (JSON.parse(token) as string)
            : token.slice(1, -1);
          frame.expectsKey = false;
        }
      } else if (/^-?\d/.test(token) && !isRoundTripJsonNumberToken(token)) {
        if (mode === "lenient" || (mode === "exact" && rawJson === undefined))
          lenientTokens.push([match.index, scanned, ""]);
        else if (
          (mode === "source" || mode === "exact") &&
          rawJson !== undefined
        ) {
          lenientTokens.push([match.index, scanned, rawMarker]);
          rawTokens = true;
        } else throw reject();
      }
      match = tokens.exec(json);
    }
    if (scanned !== json.length) throw reject();
    if (lenientTokens.length === 0) return parsed;
    let text = "";
    let cursor = 0;
    for (const [start, end, prefix] of lenientTokens) {
      text += `${json.slice(cursor, start)}"${prefix}${json.slice(start, end)}"`;
      cursor = end;
    }
    const result = super.deserialize<T>(text + json.slice(cursor));
    if (!rawTokens || rawJson === undefined) return result;
    const restore = (value: unknown): unknown => {
      if (typeof value === "string" && value.startsWith(rawMarker))
        return rawJson(value.slice(rawMarker.length));
      if (value !== null && typeof value === "object") {
        const entries = value as Record<string, unknown>;
        for (const key of Object.keys(entries))
          entries[key] = restore(entries[key]);
      }
      return value;
    };
    return restore(result) as T;
  }
}

// strict: refused; source: the exact number (document data); lenient: the
// exact text as a string; exact: the exact number where the runtime has
// JSON.rawJSON, else its text as a string.
type NumericMode = "strict" | "source" | "lenient" | "exact";

type Frame = {
  object: boolean;
  mode: NumericMode;
  slot: string | undefined;
  key: string | undefined;
  expectsKey: boolean;
};

function childNumericMode(
  frames: Frame[],
  key: string | undefined,
  documentGet: boolean,
): NumericMode {
  const depth = frames.length - 1;
  const parent = frames[depth];
  const inHit =
    parent.slot === undefined &&
    frames[depth - 1]?.object === false &&
    frames[depth - 1]?.slot === "hits" &&
    frames[depth - 2]?.slot === "hits";
  // Document data: the stored source, and fields of a hit or document GET.
  if (
    parent.mode === "source" ||
    key === "_source" ||
    (key === "fields" && (inHit || depth === 0))
  )
    return "source";
  if (key === "aggregations" && depth === 0) return "lenient";
  // The values search_after takes back: a date_nanos sort value is a number
  // beyond 2^53, which Elasticsearch reads as a date when sent as a string.
  // Aggregations (top_hits included) keep the exact text as strings.
  if (inHit && key === "sort" && parent.mode !== "lenient") return "exact";
  // The concurrency tokens of a hit or a document GET.
  const token =
    key === "_version" || key === "_seq_no" || key === "_primary_term";
  if ((inHit || (documentGet && depth === 0)) && token) return "lenient";
  return parent.mode;
}
