import { randomUUID } from "node:crypto";

const NEGATIVE_ZERO_MARKER = `rapidb-negative-zero-${randomUUID()}`;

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
