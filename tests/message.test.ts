import { describe, expect, it } from "vitest";
import { validateDatasetPublishedMessage } from "../src/message";

describe("DatasetPublishedMessage validation", () => {
  it("accepts a valid payload", () => {
    const payload = {
      v: 1,
      event: "DATASET_PUBLISHED",
      datasetId: "550e8400-e29b-41d4-a716-446655440000",
      version: "2024-01-01T00:00:00.000Z",
      source: {
        type: "CSV",
        name: "sample.csv"
      },
      hash: {
        algo: "SHA-256",
        value: "abc123"
      },
      schemaHash: "def456",
      storageRef: "file:///tmp/sample.csv",
      rows: 10,
      columns: 2,
      publisher: "0.0.123",
      ts: 1704067200
    };

    const parsed = validateDatasetPublishedMessage(payload);
    expect(parsed.datasetId).toBe(payload.datasetId);
  });

  it("rejects invalid payloads", () => {
    expect(() => validateDatasetPublishedMessage({})).toThrowError();
  });
});
