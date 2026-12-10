import { describe, expect, it } from "vitest";
import { normalizeNumericToken } from "../../src/shared/numericNormalization";

describe("normalizeNumericToken", () => {
  it.each([
    "9223372036854775807",
    "1e999",
  ])("preserves exact numeric text %s when JS range is not required", (value) => {
    expect(normalizeNumericToken(value, false)).toBe(value);
  });

  it.each([
    "abc123",
    "Infinity",
  ])("still rejects invalid exact numeric text %s", (value) =>
    expect(normalizeNumericToken(value, false)).toBeNull());

  describe("plain numeric values", () => {
    it.each([
      ["42", "42"],
      ["-2.5", "-2.5"],
      [".5", ".5"],
      ["1.5e-3", "1.5e-3"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("currency-prefixed money values", () => {
    it.each([
      ["$99.99", "99.99"],
      ["-$1.00", "-1.00"],
      ["€50.00", "50.00"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("currency-suffixed money values", () => {
    it.each([
      ["99.99$", "99.99"],
      ["1,234.56 ₽", "1234.56"],
      ["99.99\u{1ECB0} €\t", "99.99"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("accounting parentheses (negative money)", () => {
    it.each([
      ["(99.99)", "-99.99"],
      ["(€1,234.56)", "-1234.56"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("grouped thousands", () => {
    it.each([
      ["$1,234,567.89", "1234567.89"],
      ["1 000.50", "1000.50"],
      ["-$ 1 234.56", "-1234.56"],
      ["+1 234 567.89e-2", "+1234567.89e-2"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("ISO currency code prefix", () => {
    it.each([
      ["USD 99.99", "99.99"],
      ["10CHF", "10"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("apostrophe-grouped numbers (Swiss style)", () => {
    it.each([
      ["1'234'567.89", "1234567.89"],
    ])("normalizes %s -> %s", (input, expected) => {
      expect(normalizeNumericToken(input)).toBe(expected);
    });
  });

  describe("invalid input rejected", () => {
    it.each([
      [""],
      ["10xyz"],
      ["99.99.99"],
      ["$"],
      ["NaN"],
      ["1e999"],
      ["1.234,56"],
      ["$1,234.56 USD"],
      ["99.99\ud83b"],
    ])("rejects %s", (input) => {
      expect(normalizeNumericToken(input)).toBeNull();
    });
  });

  it.each([
    "1 2",
    "1\t234",
    "1 234,567.89",
    "- 123",
    "1 $234",
  ])("rejects non-grouping whitespace in %j in both numeric modes", (input) => {
    expect(normalizeNumericToken(input)).toBeNull();
    expect(normalizeNumericToken(input, false)).toBeNull();
  });
});
