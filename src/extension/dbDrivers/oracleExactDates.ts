import { createRequire } from "node:module";
import oracledb from "oracledb";

/**
 * node-oracledb turns every date into a JavaScript Date, which has no
 * microseconds, no time zone offset, no years below 100 and no wall-clock hour
 * that the local time zone skips. The bytes that Oracle sent have all of them,
 * so they are kept beside the Date.
 */
interface ReceivedOracleDate {
  bytes: Uint8Array;
  /** DATE and TIMESTAMP carry wall-clock time, the zoned types carry UTC. */
  wallClock: boolean;
}

const received = new WeakMap<Date, ReceivedOracleDate>();

interface OracleBufferPrototype {
  parseOracleDate?(bytes: Uint8Array, useLocalTime?: boolean): Date;
}

/** Without this internal method (oracledb 6.10) the values stay plain Dates. */
function keepOracleDateBytes(
  prototype: OracleBufferPrototype | undefined,
): void {
  const parse = prototype?.parseOracleDate;
  if (!prototype || typeof parse !== "function") return;
  prototype.parseOracleDate = function (bytes, useLocalTime = true) {
    const date = parse.call(this, bytes, useLocalTime);
    // The buffer is reused for the next packet.
    received.set(date, {
      bytes: Uint8Array.from(bytes),
      wallClock: useLocalTime,
    });
    return date;
  };
}

try {
  keepOracleDateBytes(
    createRequire(__filename)("oracledb/lib/impl/datahandlers/buffer.js")
      .BaseBuffer?.prototype,
  );
} catch {}

const pad = (value: number, length = 2) => String(value).padStart(length, "0");

interface OracleDateParts {
  day: string;
  time: string;
  nanoseconds: string;
  /** Empty for DATE and TIMESTAMP. */
  zone: string;
}

function oracleDateParts(value: Date): OracleDateParts | undefined {
  const source = received.get(value);
  if (!source || source.bytes.length < 7) return undefined;
  const { bytes, wallClock } = source;
  let year = (bytes[0] - 100) * 100 + bytes[1] - 100;
  let [month, day] = [bytes[2], bytes[3]];
  let [hours, minutes] = [bytes[4] - 1, bytes[5] - 1];
  let zone = "";
  if (bytes.length >= 13) {
    // A region has an id here instead of its offset, so such a value stays in
    // UTC. So do the years in which Oracle's calendar differs from Date's.
    const offset =
      bytes[11] & 0x80 || year < 1583
        ? 0
        : (bytes[11] - 20) * 60 + bytes[12] - 60;
    if (offset !== 0) {
      const shifted = new Date(
        Date.UTC(year, month - 1, day, hours, minutes + offset),
      );
      year = shifted.getUTCFullYear();
      month = shifted.getUTCMonth() + 1;
      day = shifted.getUTCDate();
      hours = shifted.getUTCHours();
      minutes = shifted.getUTCMinutes();
    }
    const size = Math.abs(offset);
    zone = `${offset < 0 ? "-" : "+"}${pad(Math.floor(size / 60))}:${pad(size % 60)}`;
  } else if (!wallClock) {
    zone = "Z";
  }
  const nanoseconds =
    bytes.length >= 11
      ? ((bytes[7] << 24) | (bytes[8] << 16) | (bytes[9] << 8) | bytes[10]) >>>
        0
      : 0;
  return {
    day: `${year < 0 ? "-" : ""}${pad(Math.abs(year), 4)}-${pad(month)}-${pad(day)}`,
    time: `${pad(hours)}:${pad(minutes)}:${pad(bytes[6] - 1)}`,
    nanoseconds: pad(nanoseconds, 9),
    zone,
  };
}

/** The text that the TO_CHAR projection of the same value gives. */
export function exactOracleDateText(
  value: Date,
  withFraction: boolean,
): string | undefined {
  const parts = oracleDateParts(value);
  if (!parts) return undefined;
  const zone =
    parts.zone === "" || parts.zone === "Z" ? parts.zone : ` ${parts.zone}`;
  return `${parts.day} ${parts.time}${withFraction ? `.${parts.nanoseconds}${zone}` : ""}`;
}

/** Dates inside objects, collections and JSON as JSON_OBJECT writes them. */
function oracleJsonDateText(value: Date): string | undefined {
  const parts = oracleDateParts(value);
  if (!parts) return undefined;
  const fraction = parts.nanoseconds.replace(/0+$/, "");
  return `${parts.day}T${parts.time}${fraction ? `.${fraction}` : ""}${parts.zone}`;
}

/** Nested dates as exact text, and the typed arrays of a VECTOR as arrays. */
export function plainOracleValue(value: unknown): unknown {
  if (value === null || typeof value !== "object" || Buffer.isBuffer(value))
    return value;
  if (value instanceof Date) return oracleJsonDateText(value) ?? value;
  if (Array.isArray(value)) return value.map(plainOracleValue);
  if (ArrayBuffer.isView(value))
    return value instanceof DataView
      ? value
      : Array.from(value as unknown as ArrayLike<number>);
  if (value instanceof oracledb.SparseVector) {
    const { numDimensions, indices, values } = value;
    return {
      numDimensions,
      indices: Array.from(indices ?? []),
      values: Array.from(values ?? []),
    };
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== null && prototype !== Object.prototype) return value;
  return Object.fromEntries(
    Object.entries(value).map(([key, entry]) => [key, plainOracleValue(entry)]),
  );
}
