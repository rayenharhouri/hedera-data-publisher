import { describe, expect, it } from "vitest";
import { sha256String } from "../src/utils/hash";
import { hashSchema } from "../src/utils/schema";


describe("sha256String", () => {
  it("produces stable hashes", () => {
    const hash = sha256String("hello");
    expect(hash).toBe(
      "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    );
  });
});

describe("hashSchema", () => {
  it("stabilizes key ordering", () => {
    const schemaA = {
      columns: [{ name: "id", type: "number" }]
    };
    const schemaB = {
      columns: [{ type: "number", name: "id" }]
    };

    expect(hashSchema(schemaA)).toBe(hashSchema(schemaB));
  });
});
