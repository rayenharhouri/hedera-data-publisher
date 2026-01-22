import type { ColumnSchema, ColumnType, DatasetSchema } from "../types";
import { canonicalizeJson } from "./canonicalize";
import { sha256String } from "./hash";

const numberRegex = /^-?\d+(\.\d+)?$/;
const booleanRegex = /^(true|false)$/i;
const isoDateRegex = /^\d{4}-\d{2}-\d{2}/;

function inferValueType(value: unknown): ColumnType {
  if (value === null || value === undefined) {
    return "null";
  }

  if (typeof value === "number") {
    return Number.isFinite(value) ? "number" : "string";
  }

  if (typeof value === "boolean") {
    return "boolean";
  }

  if (value instanceof Date) {
    return "date";
  }

  if (Array.isArray(value) || typeof value === "object") {
    return "json";
  }

  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed.length === 0) {
      return "null";
    }

    if (booleanRegex.test(trimmed)) {
      return "boolean";
    }

    if (numberRegex.test(trimmed)) {
      return "number";
    }

    if (isoDateRegex.test(trimmed) && !Number.isNaN(Date.parse(trimmed))) {
      return "date";
    }

    return "string";
  }

  return "unknown";
}

function mergeTypes(current: ColumnType, next: ColumnType): ColumnType {
  if (current === "unknown") {
    return next;
  }

  if (next === "unknown") {
    return current;
  }

  if (current === "null") {
    return next;
  }

  if (next === "null") {
    return current;
  }

  if (current === next) {
    return current;
  }

  if (current === "json" || next === "json") {
    return "json";
  }

  if (current === "string" || next === "string") {
    return "string";
  }

  return "string";
}

export function inferSchemaFromRows(
  rows: Array<Record<string, unknown>>,
  columns: string[]
): DatasetSchema {
  const columnTypes: Record<string, ColumnType> = {};

  for (const name of columns) {
    columnTypes[name] = "unknown";
  }

  for (const row of rows) {
    for (const name of columns) {
      const value = row[name];
      const inferred = inferValueType(value);
      columnTypes[name] = mergeTypes(columnTypes[name], inferred);
    }
  }

  const columnSchemas: ColumnSchema[] = columns.map((name) => ({
    name,
    type: columnTypes[name] ?? "unknown"
  }));

  return { columns: columnSchemas };
}

export function hashSchema(schema: DatasetSchema): string {
  return sha256String(canonicalizeJson(schema));
}

export function inferSchemaFromPgFields(
  fields: Array<{ name: string; dataTypeID: number }>
): DatasetSchema {
  const columnSchemas: ColumnSchema[] = fields.map((field) => ({
    name: field.name,
    type: mapPgType(field.dataTypeID)
  }));

  return { columns: columnSchemas };
}

function mapPgType(dataTypeId: number): ColumnType {
  switch (dataTypeId) {
    case 16: // bool
      return "boolean";
    case 20: // int8
    case 21: // int2
    case 23: // int4
    case 700: // float4
    case 701: // float8
    case 1700: // numeric
      return "number";
    case 1082: // date
    case 1114: // timestamp
    case 1184: // timestamptz
      return "date";
    case 114: // json
    case 3802: // jsonb
      return "json";
    default:
      return "unknown";
  }
}
