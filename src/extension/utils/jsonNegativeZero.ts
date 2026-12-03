import { randomUUID } from "node:crypto";

// Stands for a -0 while JSON.stringify runs, which writes it as 0.
const NEGATIVE_ZERO_MARKER = `rapidb-negative-zero-${randomUUID()}`;

/**
 * JSON.stringify that keeps the sign of a negative zero, written -0.0: a value
 * a database returned as -0 (a float column, a JSON document) reads back as -0.
 */
export function stringifyJsonKeepingNegativeZero(
  value: unknown,
  replacer?: (
    this: Record<string, unknown>,
    key: string,
    value: unknown,
  ) => unknown,
): string | undefined {
  let negativeZero = false;
  const text = JSON.stringify(
    value,
    function (this: Record<string, unknown>, key: string, entry: unknown) {
      const replaced = replacer ? replacer.call(this, key, entry) : entry;
      if (!Object.is(replaced, -0)) return replaced;
      negativeZero = true;
      return NEGATIVE_ZERO_MARKER;
    },
  );
  return negativeZero && text !== undefined
    ? text.replaceAll(`"${NEGATIVE_ZERO_MARKER}"`, "-0.0")
    : text;
}
