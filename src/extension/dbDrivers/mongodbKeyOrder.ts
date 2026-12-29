import { isDeepStrictEqual } from "node:util";
import { BSON } from "./clients/mongodb";
import { forEachBsonElement } from "./mongodbExportBson";

type Fields = Record<string, unknown>;

function isPlainObject(value: unknown): value is Fields {
  return (
    value !== null &&
    typeof value === "object" &&
    Object.getPrototypeOf(value) === Object.prototype
  );
}

/** JavaScript lists these keys first and in ascending order. */
function isNumberLikeKey(key: string): boolean {
  return /^(?:0|[1-9]\d{0,9})$/.test(key) && Number(key) < 0xffffffff;
}

function canLoseOwnOrder(names: readonly string[]): boolean {
  return names.length > 1 && names.some(isNumberLikeKey);
}

/** Whether JavaScript can list an object's keys in another order than stored. */
export function canLoseKeyOrder(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(canLoseKeyOrder);
  if (!isPlainObject(value)) return false;
  return (
    canLoseOwnOrder(Object.keys(value)) ||
    Object.values(value).some(canLoseKeyOrder)
  );
}

function sameOrder(left: readonly string[], right: readonly string[]): boolean {
  return (
    left.length === right.length &&
    left.every((key, index) => key === right[index])
  );
}

/** A Map where JavaScript would list the keys of `entries` in another order. */
function orderedObject(entries: ReadonlyArray<[string, unknown]>): unknown {
  // fromEntries defines own properties, also one named __proto__.
  const object = Object.fromEntries(entries);
  return sameOrder(
    Object.keys(object),
    entries.map(([key]) => key),
  )
    ? object
    : new Map(entries);
}

/**
 * `value` with a Map, which BSON writes in its own order, for every object whose
 * keys JavaScript lists in another order than the BSON it was read from.
 */
export function withStoredKeyOrder(value: unknown, wire: Uint8Array): unknown {
  if (!Array.isArray(value) && !isPlainObject(value)) return value;
  const members = value as Fields;
  const entries: Array<[string, unknown]> = [];
  forEachBsonElement(wire, (type, name, offset, size) => {
    const member = Object.hasOwn(members, name) ? members[name] : undefined;
    entries.push([
      name,
      type === 0x03 || type === 0x04
        ? withStoredKeyOrder(member, wire.subarray(offset, offset + size))
        : member,
    ]);
  });
  return Array.isArray(value)
    ? entries.map(([, member]) => member)
    : orderedObject(entries);
}

function storedEntries(stored: unknown): Array<[string, unknown]> | undefined {
  if (stored instanceof Map) return [...stored] as Array<[string, unknown]>;
  return isPlainObject(stored) ? Object.entries(stored) : undefined;
}

/**
 * The value the grid showed, with number-like keys as `stored` has them. The
 * order of the other keys was visible, so a change of it stays a conflict.
 */
export function originalInStoredOrder(
  original: unknown,
  stored: unknown,
): unknown {
  if (Array.isArray(original)) {
    return Array.isArray(stored)
      ? original.map((entry, index) =>
          originalInStoredOrder(entry, stored[index]),
        )
      : original;
  }
  const entries = storedEntries(stored);
  if (!isPlainObject(original) || !entries) return original;
  const names = entries.map(([name]) => name);
  const named = (keys: readonly string[]) =>
    keys.filter((key) => !isNumberLikeKey(key));
  if (
    names.length !== Object.keys(original).length ||
    !sameOrder(named(names), named(Object.keys(original))) ||
    !names.every((name) => Object.hasOwn(original, name))
  )
    return original;
  return orderedObject(
    entries.map(([name, member]) => [
      name,
      originalInStoredOrder(original[name], member),
    ]),
  );
}

function storedBytes(value: unknown): string {
  return Buffer.from(BSON.serialize({ value })).toString("hex");
}

/** For each edited array element, the index of the element it came from. */
function sourceIndexes(
  edited: readonly unknown[],
  original: readonly unknown[],
  stored: readonly unknown[],
): Array<number | undefined> {
  const free = new Set(original.keys());
  const sources = edited.map((entry, index) => {
    if (free.has(index) && isDeepStrictEqual(entry, original[index])) {
      free.delete(index);
      return index;
    }
    return undefined;
  });
  for (const [index, entry] of edited.entries()) {
    if (sources[index] !== undefined) continue;
    const source = [...free].find((candidate) =>
      isDeepStrictEqual(entry, original[candidate]),
    );
    if (source === undefined) continue;
    free.delete(source);
    sources[index] = source;
  }
  const changed = sources.flatMap((source, index) =>
    source === undefined ? [index] : [],
  );
  const left = [...free];
  if (changed.length === left.length) {
    for (const [position, index] of changed.entries())
      sources[index] = left[position];
    return sources;
  }
  const uncertain = left.some(
    (index) =>
      canLoseKeyOrder(original[index]) &&
      // An edited element, or a copy of one that is still there, came from it.
      (changed.length > 0 ||
        original.some(
          (entry, other) =>
            other !== index &&
            isDeepStrictEqual(entry, original[index]) &&
            storedBytes(stored[other]) !== storedBytes(stored[index]),
        )),
  );
  if (uncertain) {
    throw new Error(
      "MongoDB stores the order of an object's keys, and RapiDB cannot tell which order belongs to which array element after this edit. Change elements in one edit, and add or remove elements in another.",
    );
  }
  return sources;
}

/** An edited value in which every key that was there keeps its stored place. */
export function editInStoredOrder(
  edited: unknown,
  original: unknown,
  stored: unknown,
): unknown {
  if (Array.isArray(edited)) {
    if (!Array.isArray(original) || !Array.isArray(stored)) return edited;
    const sources = sourceIndexes(edited, original, stored);
    return edited.map((entry, index) => {
      const source = sources[index];
      return source === undefined
        ? entry
        : editInStoredOrder(entry, original[source], stored[source]);
    });
  }
  const entries = storedEntries(stored);
  if (!isPlainObject(edited) || !isPlainObject(original) || !entries)
    return edited;
  const storedMembers = new Map(entries);
  const member = (name: string): [string, unknown] => [
    name,
    storedMembers.has(name) && Object.hasOwn(original, name)
      ? editInStoredOrder(edited[name], original[name], storedMembers.get(name))
      : edited[name],
  ];
  const names = Object.keys(edited);
  // The order of ordinary keys is the user's own.
  if (!canLoseOwnOrder(names) && !canLoseOwnOrder([...storedMembers.keys()]))
    return orderedObject(names.map(member));
  return orderedObject([
    ...entries.flatMap(([name]) =>
      Object.hasOwn(edited, name) ? [member(name)] : [],
    ),
    ...names.filter((name) => !storedMembers.has(name)).map(member),
  ]);
}
