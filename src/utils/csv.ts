import fs from "fs";
import { pipeline } from "stream/promises";
import { createHash } from "crypto";
import { parse } from "csv-parse";
import type { DatasetSchema } from "../types";
import { inferSchemaFromRows } from "./schema";

export interface CsvAnalysisResult {
  datasetHash: string;
  schema: DatasetSchema;
  rows: number;
  columns: number;
}

export async function analyzeCsvFile(
  filePath: string,
  sampleRows = 200
): Promise<CsvAnalysisResult> {
  const hash = createHash("sha256");
  const rowsSample: Array<Record<string, unknown>> = [];
  let rowCount = 0;
  let columnNames: string[] = [];

  const readStream = fs.createReadStream(filePath);
  readStream.on("data", (chunk) => {
    hash.update(chunk as Buffer);
  });

  const parser = parse({
    columns: true,
    skip_empty_lines: true,
    relax_column_count: true
  });

  parser.on("data", (row: Record<string, unknown>) => {
    rowCount += 1;
    if (rowCount === 1) {
      columnNames = Object.keys(row);
    }
    if (rowCount <= sampleRows) {
      rowsSample.push(row);
    }
  });

  await pipeline(readStream, parser);

  const schema = inferSchemaFromRows(rowsSample, columnNames);
  const datasetHash = hash.digest("hex");

  return {
    datasetHash,
    schema,
    rows: rowCount,
    columns: columnNames.length
  };
}
