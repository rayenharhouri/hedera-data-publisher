import fs from "fs";
import path from "path";
import { createHash } from "crypto";
import { once } from "events";
import pg from "pg";
import QueryStream from "pg-query-stream";
import { v4 as uuidv4 } from "uuid";
import type {
  PublishOptions,
  PublishResult,
  SQLInput,
  StorageOptions,
  DatasetSchema
} from "./types";
import { analyzeCsvFile } from "./utils/csv";
import { canonicalizeJson } from "./utils/canonicalize";
import { hashSchema, inferSchemaFromPgFields, inferSchemaFromRows } from "./utils/schema";
import { sha256String } from "./utils/hash";
import { validateDatasetPublishedMessage } from "./message";
import { LocalStorageProvider } from "./storage/local";
import { S3StorageProvider } from "./storage/s3";
import type { StorageProvider } from "./storage/types";
import { submitTopicMessage } from "./hedera/submit";
import { pathToFileURL } from "url";
import type { Network } from "./types";

type PgClientCtor = new (config: { connectionString?: string }) => {
  connect(): Promise<void>;
  end(): Promise<void>;
  query(queryStream: QueryStream): QueryStream;
};

const PgClient = (pg as unknown as { Client: PgClientCtor }).Client;

const DEFAULT_SAMPLE_ROWS = 200;
const DEFAULT_NETWORK: Network = "testnet";

function resolveStorageProvider(
  storage?: StorageOptions
): { provider: StorageProvider | null; type: StorageOptions["type"]; baseDir?: string } {
  if (!storage || storage.type === "local") {
    const baseDir = storage?.type === "local" && storage.baseDir
      ? storage.baseDir
      : path.join(process.cwd(), ".hedera-data-publisher", "snapshots");
    return {
      provider: new LocalStorageProvider({ baseDir }),
      type: "local",
      baseDir
    };
  }

  if (storage.type === "none") {
    return { provider: null, type: "none" };
  }

  return {
    provider: new S3StorageProvider({
      bucket: storage.bucket,
      prefix: storage.prefix,
      region: storage.region
    }),
    type: "s3"
  };
}

function resolveOperatorKey(options: PublishOptions): string {
  return (
    options.hedera.operatorKey ||
    process.env.HEDERA_OPERATOR_KEY ||
    ""
  );
}

function resolveNetwork(options: PublishOptions): Network {
  return options.hedera.network ?? DEFAULT_NETWORK;
}

function sanitizeVersionForPath(version: string): string {
  return version.replace(/[:/\\]/g, "-");
}

function buildMessage(params: {
  datasetId: string;
  version: string;
  datasetHash: string;
  schemaHash: string;
  storageRef: string;
  rows: number;
  columns: number;
  source: {
    type: "CSV" | "SQL";
    name?: string;
    queryHash?: string;
    db?: string;
  };
  publisher: string;
}): { message: string; payload: unknown } {
  const payload = {
    v: 1,
    event: "DATASET_PUBLISHED",
    datasetId: params.datasetId,
    version: params.version,
    source: params.source,
    hash: {
      algo: "SHA-256",
      value: params.datasetHash
    },
    schemaHash: params.schemaHash,
    storageRef: params.storageRef,
    rows: params.rows,
    columns: params.columns,
    publisher: params.publisher,
    ts: Math.floor(Date.now() / 1000)
  };

  const validated = validateDatasetPublishedMessage(payload);
  const message = canonicalizeJson(validated);

  return { message, payload: validated };
}

export async function publishCSV(
  filePath: string,
  options: PublishOptions
): Promise<PublishResult> {
  if (!options.hedera?.topicId) {
    throw new Error("Missing topicId for publishCSV.");
  }

  const operatorKey = resolveOperatorKey(options);
  const mock = options.hedera.mock ?? false;
  const operatorId = options.hedera.operatorId ?? (mock ? "0.0.0" : "");

  if (!mock && (!operatorId || !operatorKey)) {
    throw new Error("operatorId and operatorKey are required to publish to Hedera.");
  }

  const stats = await fs.promises.stat(filePath).catch(() => null);
  if (!stats || !stats.isFile()) {
    throw new Error(`CSV file not found: ${filePath}`);
  }

  const datasetId = options.datasetId ?? uuidv4();
  const version = options.version ?? new Date().toISOString();
  const sampleRows = options.sampleRows ?? DEFAULT_SAMPLE_ROWS;

  const analysis = await analyzeCsvFile(filePath, sampleRows);
  const schemaHash = hashSchema(analysis.schema);

  const storage = resolveStorageProvider(options.storage);
  let storageRef: string;

  if (storage.provider) {
    const stored = await storage.provider.put(filePath, datasetId, version);
    storageRef = stored.storageRef;
  } else {
    storageRef = pathToFileURL(path.resolve(filePath)).toString();
  }

  const { message } = buildMessage({
    datasetId,
    version,
    datasetHash: analysis.datasetHash,
    schemaHash,
    storageRef,
    rows: analysis.rows,
    columns: analysis.columns,
    source: {
      type: "CSV",
      name: options.sourceName ?? path.basename(filePath)
    },
    publisher: operatorId
  });

  const network = resolveNetwork(options);

  let consensusTimestamp: string | undefined;
  let sequenceNumber: number | undefined;

  if (!mock) {
    const submitResult = await submitTopicMessage(message, {
      topicId: options.hedera.topicId,
      network,
      operatorId,
      operatorKey
    });
    consensusTimestamp = submitResult.consensusTimestamp;
    sequenceNumber = submitResult.sequenceNumber;
  }

  return {
    datasetId,
    version,
    datasetHash: analysis.datasetHash,
    schemaHash,
    storageRef,
    rows: analysis.rows,
    columns: analysis.columns,
    topicId: options.hedera.topicId,
    message,
    consensusTimestamp,
    sequenceNumber
  };
}

function formatCsvValue(value: unknown): string {
  if (value === null || value === undefined) {
    return "";
  }

  if (value instanceof Date) {
    return value.toISOString();
  }

  if (typeof value === "object") {
    return JSON.stringify(value);
  }

  return String(value);
}

function escapeCsvValue(value: string): string {
  if (value.includes('"')) {
    value = value.replace(/"/g, '""');
  }

  if (value.includes(",") || value.includes("\n") || value.includes("\r") || value.includes('"')) {
    return `"${value}"`;
  }

  return value;
}

async function writeCsvLine(
  writeStream: fs.WriteStream,
  hash: ReturnType<typeof createHash>,
  line: string
): Promise<void> {
  hash.update(line, "utf8");
  if (!writeStream.write(line, "utf8")) {
    await once(writeStream, "drain");
  }
}

export async function publishSQL(
  input: SQLInput,
  options: PublishOptions
): Promise<PublishResult> {
  if (!options.hedera?.topicId) {
    throw new Error("Missing topicId for publishSQL.");
  }

  const operatorKey = resolveOperatorKey(options);
  const mock = options.hedera.mock ?? false;
  const operatorId = options.hedera.operatorId ?? (mock ? "0.0.0" : "");

  if (!mock && (!operatorId || !operatorKey)) {
    throw new Error("operatorId and operatorKey are required to publish to Hedera.");
  }

  if ((input.query && input.table) || (!input.query && !input.table)) {
    throw new Error("Provide exactly one of query or table for publishSQL.");
  }

  const datasetId = options.datasetId ?? uuidv4();
  const version = options.version ?? new Date().toISOString();
  const sampleRows = options.sampleRows ?? DEFAULT_SAMPLE_ROWS;

  const queryText = input.query ?? `SELECT * FROM ${input.table}`;

  const tmpDir = path.join(process.cwd(), ".hedera-data-publisher", "tmp");
  await fs.promises.mkdir(tmpDir, { recursive: true });
  const snapshotPath = path.join(
    tmpDir,
    `${datasetId}-${sanitizeVersionForPath(version)}.csv`
  );

  const client = new PgClient({ connectionString: input.connectionString });
  await client.connect();

  const writeStream = fs.createWriteStream(snapshotPath);
  const hash = createHash("sha256");

  let columns: string[] = [];
  let rowCount = 0;
  let fields: Array<{ name: string; dataTypeID: number }> | undefined;
  const sampleRowsBuffer: Array<Record<string, unknown>> = [];

  try {
    const queryStream = new QueryStream(queryText, [], { rowMode: "array" });
    const stream = client.query(queryStream);

    stream.on("fields", (f: Array<{ name: string; dataTypeID: number }>) => {
      fields = f;
    });

    for await (const row of stream) {
      if (columns.length === 0) {
        if (fields && fields.length > 0) {
          columns = fields.map((field) => field.name);
        } else if (Array.isArray(row)) {
          columns = row.map((_, index) => `col_${index + 1}`);
        }

        if (columns.length > 0) {
          const headerLine = `${columns.map((name) => escapeCsvValue(name)).join(",")}\n`;
          await writeCsvLine(writeStream, hash, headerLine);
        }
      }

      rowCount += 1;

      const rowArray = row as unknown[];
      const rowObj: Record<string, unknown> = {};

      columns.forEach((name, index) => {
        rowObj[name] = rowArray[index];
      });

      if (rowCount <= sampleRows) {
        sampleRowsBuffer.push(rowObj);
      }

      const values = columns.map((name) => escapeCsvValue(formatCsvValue(rowObj[name])));
      const line = `${values.join(",")}\n`;
      await writeCsvLine(writeStream, hash, line);
    }

    if (columns.length === 0 && fields && fields.length > 0) {
      columns = fields.map((field) => field.name);
      const headerLine = `${columns.map((name) => escapeCsvValue(name)).join(",")}\n`;
      await writeCsvLine(writeStream, hash, headerLine);
    }
  } finally {
    await new Promise<void>((resolve, reject) => {
      writeStream.end(() => resolve());
      writeStream.on("error", reject);
    });
    await client.end().catch(() => undefined);
  }

  let schema: DatasetSchema;
  if (fields && fields.length > 0) {
    const schemaFromFields = inferSchemaFromPgFields(fields);
    if (sampleRowsBuffer.length > 0) {
      const inferred = inferSchemaFromRows(sampleRowsBuffer, columns);
      schema = {
        columns: schemaFromFields.columns.map((column, index) => ({
          name: column.name,
          type:
            column.type === "unknown"
              ? inferred.columns[index]?.type ?? "unknown"
              : column.type
        }))
      };
    } else {
      schema = schemaFromFields;
    }
  } else {
    schema = inferSchemaFromRows(sampleRowsBuffer, columns);
  }

  const datasetHash = hash.digest("hex");
  const schemaHash = hashSchema(schema);

  const storage = resolveStorageProvider(options.storage);
  let storageRef: string;

  if (storage.provider) {
    const stored = await storage.provider.put(snapshotPath, datasetId, version);
    storageRef = stored.storageRef;
  } else {
    storageRef = pathToFileURL(path.resolve(snapshotPath)).toString();
  }

  const dbName = (() => {
    try {
      const url = new URL(input.connectionString);
      return url.pathname?.replace("/", "") || undefined;
    } catch {
      return undefined;
    }
  })();

  const { message } = buildMessage({
    datasetId,
    version,
    datasetHash,
    schemaHash,
    storageRef,
    rows: rowCount,
    columns: columns.length,
    source: {
      type: "SQL",
      name: input.table ?? options.sourceName,
      queryHash: sha256String(queryText),
      db: dbName
    },
    publisher: operatorId
  });

  const network = resolveNetwork(options);

  let consensusTimestamp: string | undefined;
  let sequenceNumber: number | undefined;

  if (!mock) {
    const submitResult = await submitTopicMessage(message, {
      topicId: options.hedera.topicId,
      network,
      operatorId,
      operatorKey
    });
    consensusTimestamp = submitResult.consensusTimestamp;
    sequenceNumber = submitResult.sequenceNumber;
  }

  return {
    datasetId,
    version,
    datasetHash,
    schemaHash,
    storageRef,
    rows: rowCount,
    columns: columns.length,
    topicId: options.hedera.topicId,
    message,
    consensusTimestamp,
    sequenceNumber
  };
}
