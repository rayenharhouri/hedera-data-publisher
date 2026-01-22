import { describe, expect, it } from "vitest";
import { canonicalizeJson } from "../src/utils/canonicalize";

describe("canonicalizeJson", () => {
  it("sorts object keys recursively", () => {
    const input = { b: 2, a: { d: 4, c: 3 } };
    const output = canonicalizeJson(input);
    expect(output).toBe("{\"a\":{\"c\":3,\"d\":4},\"b\":2}");
  });
});
