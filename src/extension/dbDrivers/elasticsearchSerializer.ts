import { randomUUID } from "node:crypto";
import { errorMessage } from "../utils/errorHandling";
import {
  isRoundTripJsonNumberToken,
  JsonNumericPrecisionError,
  parseJsonForWrite,
} from "../utils/jsonWriteSafety";
import { errors, Serializer } from "./clients/elasticsearch";

/**
 * How the numbers of a parsed JSON text were spelled, by the object or array
 * that holds them. JSON.parse keeps only the value, so 10.0 would be sent as
 * 10 and a new index would map the field as a whole number. The values stay
 * plain numbers: checks and classification see what they always saw.
 */
const numberSpellings = new WeakMap<object, Map<string, string>>();

function setNumberSpelling(holder: object, key: string, token: string): void {
  const value = Number(token);
  const spellings = numberSpellings.get(holder);
  // Elasticsearch reads -0 as the integer 0; it is always sent as -0.0.
  if (String(value) === token || token === "-0") spellings?.delete(key);
  else if (spellings) spellings.set(key, token);
  else numberSpellings.set(holder, new Map([[key, token]]));
}

export class JsonDuplicateKeyError extends Error {
  constructor(key: string) {
    super(
      `The JSON has the key ${JSON.stringify(key.slice(0, 100))} more than once in one object. Elasticsearch refuses such JSON. Keep one of them.`,
    );
    this.name = "JsonDuplicateKeyError";
  }
}

/** `value` must be what JSON.parse returned for `text`. */
function rememberNumberSpellings(
  text: string,
  value: unknown,
  allowDuplicateKeys = false,
): void {
  const tokens = /"(?:\\.|[^"\\])*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|[{}[\],]/g;
  const frames: Array<{
    holder: unknown;
    keys?: Set<string>;
    key: string;
    index: number;
    expectsKey: boolean;
  }> = [];
  for (const [token] of text.matchAll(tokens)) {
    const frame = frames.at(-1);
    if (token === "{" || token === "[") {
      const object = token === "{";
      frames.push({
        holder: frame ? heldValue(frame.holder, frame.key) : value,
        ...(object ? { keys: new Set<string>() } : {}),
        key: object ? "" : "0",
        index: 0,
        expectsKey: object,
      });
    } else if (token === "}" || token === "]") {
      frames.pop();
    } else if (!frame) {
      return;
    } else if (token === ",") {
      if (frame.keys) frame.expectsKey = true;
      else frame.key = String(++frame.index);
    } else if (token.startsWith('"')) {
      if (!frame.keys || !frame.expectsKey) continue;
      frame.key = JSON.parse(token) as string;
      frame.expectsKey = false;
      if (frame.keys.has(frame.key) && !allowDuplicateKeys)
        throw new JsonDuplicateKeyError(frame.key);
      frame.keys.add(frame.key);
    } else if (frame.holder !== null && typeof frame.holder === "object") {
      setNumberSpelling(frame.holder, frame.key, token);
    }
  }
}

function heldValue(holder: unknown, key: string): unknown {
  return holder !== null &&
    typeof holder === "object" &&
    Object.hasOwn(holder, key)
    ? (holder as Record<string, unknown>)[key]
    : undefined;
}

export function parseElasticsearchDocument(text: string): unknown {
  const parsed = parseJsonForWrite(text, isRoundTripJsonNumberToken);
  rememberNumberSpellings(text, parsed);
  return parsed;
}

/** Only for the document a condition compares with, never for one to write. */
export function parseOriginalElasticsearchDocument(text: string): unknown {
  const parsed: unknown = JSON.parse(text);
  rememberNumberSpellings(text, parsed, true);
  return parsed;
}

const NUMBER_MARKER = `rapidb-number-${randomUUID()}:`;
const MARKED_NUMBERS = new RegExp(`"${NUMBER_MARKER}([^"]*)"`, "g");

export function stringifyElasticsearchJson(
  value: unknown,
  space?: number,
): string {
  let marked = false;
  const json = JSON.stringify(
    value,
    function (this: object, key: string, entry: unknown) {
      if (typeof entry !== "number") return entry;
      const spelling = numberSpellings.get(this)?.get(key);
      const text =
        spelling !== undefined && Object.is(Number(spelling), entry)
          ? spelling
          : Object.is(entry, -0)
            ? "-0.0"
            : undefined;
      if (text === undefined) return entry;
      marked = true;
      return `${NUMBER_MARKER}${text}`;
    },
    space,
  );
  return marked ? json.replace(MARKED_NUMBERS, "$1") : json;
}

export function parseElasticsearchRequestBody(
  text: string,
  search: boolean,
): unknown {
  const body = parseRequestBodyValues(text, search);
  rememberNumberSpellings(text, body);
  return body;
}

function parseRequestBodyValues(text: string, search: boolean): unknown {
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
      throw new errors.SerializationError(errorMessage(error), object);
    }
  }

  override deserialize<T = unknown>(json: string): T {
    const parsed = super.deserialize<T>(json);
    const documentGet =
      parsed !== null &&
      typeof parsed === "object" &&
      !Array.isArray(parsed) &&
      typeof (parsed as { found?: unknown }).found === "boolean";
    const tokens =
      /"(?:\\.|[^"\\])*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|[{}[\]:,]|[^"{}[\]:,\d-]+/y;
    const frames: Frame[] = [];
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
      const slot = frame?.object ? frame.key : String(frame?.index);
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
          holder: frame ? heldValue(frame.holder, slot ?? "") : parsed,
          index: 0,
          slot: frame?.object ? frame.key : undefined,
          key: undefined,
          expectsKey: token === "{",
        });
      } else if (token === "}" || token === "]") {
        frames.pop();
      } else if (token === ",") {
        if (frame?.object) frame.expectsKey = true;
        else if (frame) frame.index += 1;
      } else if (token.startsWith('"')) {
        if (frame?.object && frame.expectsKey) {
          frame.key = token.includes("\\")
            ? (JSON.parse(token) as string)
            : token.slice(1, -1);
          frame.expectsKey = false;
        }
      } else if (/^-?\d/.test(token) && isRoundTripJsonNumberToken(token)) {
        if (
          mode === "source" &&
          slot !== undefined &&
          frame?.holder !== null &&
          typeof frame?.holder === "object"
        )
          setNumberSpelling(frame.holder, slot, token);
      } else if (/^-?\d/.test(token)) {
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
    const restore = (value: unknown, first: unknown): unknown => {
      if (rawTokens && typeof value === "string" && value.startsWith(rawMarker))
        return rawJson?.(value.slice(rawMarker.length));
      if (value !== null && typeof value === "object") {
        const spellings =
          first !== null && typeof first === "object"
            ? numberSpellings.get(first)
            : undefined;
        if (spellings) numberSpellings.set(value, spellings);
        const entries = value as Record<string, unknown>;
        for (const key of Object.keys(entries))
          entries[key] = restore(entries[key], heldValue(first, key));
      }
      return value;
    };
    return restore(result, parsed) as T;
  }
}

type NumericMode = "strict" | "source" | "lenient" | "exact";

type Frame = {
  object: boolean;
  mode: NumericMode;
  holder: unknown;
  index: number;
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
  if (
    parent.mode === "source" ||
    key === "_source" ||
    (key === "fields" && (inHit || depth === 0))
  )
    return "source";
  if (key === "aggregations" && depth === 0) return "lenient";
  if (inHit && key === "sort" && parent.mode !== "lenient") return "exact";
  const token =
    key === "_version" || key === "_seq_no" || key === "_primary_term";
  if ((inHit || (documentGet && depth === 0)) && token) return "lenient";
  return parent.mode;
}
