#!/usr/bin/env node
"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// src/cli.ts
var import_fs5 = __toESM(require("fs"), 1);
var import_os = __toESM(require("os"), 1);
var import_path3 = __toESM(require("path"), 1);
var import_commander = require("commander");

// src/publish.ts
var import_fs3 = __toESM(require("fs"), 1);
var import_path2 = __toESM(require("path"), 1);
var import_crypto3 = require("crypto");
var import_events = require("events");
var import_pg = __toESM(require("pg"), 1);
var import_pg_query_stream = __toESM(require("pg-query-stream"), 1);
var import_uuid = require("uuid");

// src/utils/csv.ts
var import_fs = __toESM(require("fs"), 1);
var import_promises2 = require("stream/promises");
var import_crypto2 = require("crypto");
var import_csv_parse = require("csv-parse");

// src/utils/canonicalize.ts
function sortValue(value) {
  if (Array.isArray(value)) {
    return value.map(sortValue);
  }
  if (value && typeof value === "object") {
    const obj = value;
    const sortedKeys = Object.keys(obj).sort();
    const result = {};
    for (const key of sortedKeys) {
      result[key] = sortValue(obj[key]);
    }
    return result;
  }
  return value;
}
function canonicalizeJson(value) {
  return JSON.stringify(sortValue(value));
}

// src/utils/hash.ts
var import_crypto = require("crypto");
var import_promises = require("stream/promises");
async function sha256Stream(readable) {
  const hash = (0, import_crypto.createHash)("sha256");
  readable.on("data", (chunk) => {
    hash.update(chunk);
  });
  await (0, import_promises.finished)(readable);
  return hash.digest("hex");
}
function sha256String(value) {
  return (0, import_crypto.createHash)("sha256").update(value, "utf8").digest("hex");
}

// src/utils/schema.ts
var numberRegex = /^-?\d+(\.\d+)?$/;
var booleanRegex = /^(true|false)$/i;
var isoDateRegex = /^\d{4}-\d{2}-\d{2}/;
function inferValueType(value) {
  if (value === null || value === void 0) {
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
function mergeTypes(current, next) {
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
function inferSchemaFromRows(rows, columns) {
  const columnTypes = {};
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
  const columnSchemas = columns.map((name) => ({
    name,
    type: columnTypes[name] ?? "unknown"
  }));
  return { columns: columnSchemas };
}
function hashSchema(schema) {
  return sha256String(canonicalizeJson(schema));
}
function inferSchemaFromPgFields(fields) {
  const columnSchemas = fields.map((field) => ({
    name: field.name,
    type: mapPgType(field.dataTypeID)
  }));
  return { columns: columnSchemas };
}
function mapPgType(dataTypeId) {
  switch (dataTypeId) {
    case 16:
      return "boolean";
    case 20:
    // int8
    case 21:
    // int2
    case 23:
    // int4
    case 700:
    // float4
    case 701:
    // float8
    case 1700:
      return "number";
    case 1082:
    // date
    case 1114:
    // timestamp
    case 1184:
      return "date";
    case 114:
    // json
    case 3802:
      return "json";
    default:
      return "unknown";
  }
}

// src/utils/csv.ts
async function analyzeCsvFile(filePath, sampleRows = 200) {
  const hash = (0, import_crypto2.createHash)("sha256");
  const rowsSample = [];
  let rowCount = 0;
  let columnNames = [];
  const readStream = import_fs.default.createReadStream(filePath);
  readStream.on("data", (chunk) => {
    hash.update(chunk);
  });
  const parser = (0, import_csv_parse.parse)({
    columns: true,
    skip_empty_lines: true,
    relax_column_count: true
  });
  parser.on("data", (row) => {
    rowCount += 1;
    if (rowCount === 1) {
      columnNames = Object.keys(row);
    }
    if (rowCount <= sampleRows) {
      rowsSample.push(row);
    }
  });
  await (0, import_promises2.pipeline)(readStream, parser);
  const schema = inferSchemaFromRows(rowsSample, columnNames);
  const datasetHash = hash.digest("hex");
  return {
    datasetHash,
    schema,
    rows: rowCount,
    columns: columnNames.length
  };
}

// src/message.ts
var import_zod = require("zod");
var DatasetPublishedMessageSchema = import_zod.z.object({
  v: import_zod.z.literal(1),
  event: import_zod.z.literal("DATASET_PUBLISHED"),
  datasetId: import_zod.z.string().uuid(),
  version: import_zod.z.string(),
  source: import_zod.z.object({
    type: import_zod.z.enum(["CSV", "SQL"]),
    name: import_zod.z.string().optional(),
    queryHash: import_zod.z.string().optional(),
    db: import_zod.z.string().optional()
  }),
  hash: import_zod.z.object({
    algo: import_zod.z.literal("SHA-256"),
    value: import_zod.z.string()
  }),
  schemaHash: import_zod.z.string(),
  storageRef: import_zod.z.string(),
  rows: import_zod.z.number().int().nonnegative(),
  columns: import_zod.z.number().int().nonnegative(),
  publisher: import_zod.z.string(),
  ts: import_zod.z.number().int().nonnegative()
});
function validateDatasetPublishedMessage(message) {
  const parsed = DatasetPublishedMessageSchema.safeParse(message);
  if (!parsed.success) {
    const details = parsed.error.errors.map((issue) => `${issue.path.join(".")}: ${issue.message}`).join("; ");
    throw new Error(`Invalid dataset message: ${details}`);
  }
  return parsed.data;
}

// src/storage/local.ts
var import_fs2 = __toESM(require("fs"), 1);
var import_path = __toESM(require("path"), 1);
var import_promises3 = require("stream/promises");
var import_url = require("url");
function sanitizeVersion(version) {
  return version.replace(/[:/\\]/g, "-");
}
var LocalStorageProvider = class {
  constructor(options) {
    this.baseDir = options.baseDir;
  }
  async put(localPath, datasetId, version) {
    const ext = import_path.default.extname(localPath) || ".csv";
    const safeVersion = sanitizeVersion(version);
    const targetDir = import_path.default.join(this.baseDir, datasetId);
    const targetPath = import_path.default.join(targetDir, `${safeVersion}${ext}`);
    await import_fs2.default.promises.mkdir(targetDir, { recursive: true });
    await (0, import_promises3.pipeline)(import_fs2.default.createReadStream(localPath), import_fs2.default.createWriteStream(targetPath));
    return {
      storageRef: (0, import_url.pathToFileURL)(import_path.default.resolve(targetPath)).toString()
    };
  }
};

// src/storage/s3.ts
var S3StorageProvider = class {
  constructor(options) {
    this.bucket = options.bucket;
    this.prefix = options.prefix;
    this.region = options.region;
  }
  async put(_localPath, _datasetId, _version) {
    throw new Error(
      "S3StorageProvider is a stub. Implement upload logic and return an s3:// storageRef."
    );
  }
};

// src/hedera/submit.ts
var import_sdk2 = require("@hashgraph/sdk");

// src/hedera/client.ts
var import_sdk = require("@hashgraph/sdk");
function createHederaClient(options) {
  const client = createClientForNetwork(options.network);
  client.setOperator(
    import_sdk.AccountId.fromString(options.operatorId),
    import_sdk.PrivateKey.fromString(options.operatorKey)
  );
  return client;
}
function createClientForNetwork(network) {
  switch (network) {
    case "mainnet":
      return import_sdk.Client.forMainnet();
    case "previewnet":
      return import_sdk.Client.forPreviewnet();
    case "testnet":
    default:
      return import_sdk.Client.forTestnet();
  }
}

// src/hedera/submit.ts
async function submitTopicMessage(message, options) {
  const client = createHederaClient(options);
  try {
    const tx = await new import_sdk2.TopicMessageSubmitTransaction({
      topicId: options.topicId,
      message
    }).execute(client);
    const receipt = await tx.getReceipt(client);
    let consensusTimestamp;
    let sequenceNumber;
    if (receipt.topicSequenceNumber) {
      sequenceNumber = Number(receipt.topicSequenceNumber.toString());
    }
    try {
      const record = await tx.getRecord(client);
      if (record.consensusTimestamp) {
        consensusTimestamp = record.consensusTimestamp.toString();
      }
    } catch {
      consensusTimestamp = void 0;
    }
    return {
      consensusTimestamp,
      sequenceNumber
    };
  } finally {
    client.close();
  }
}

// src/publish.ts
var import_url2 = require("url");
var PgClient = import_pg.default.Client;
var DEFAULT_SAMPLE_ROWS = 200;
var DEFAULT_NETWORK = "testnet";
function resolveStorageProvider(storage) {
  if (!storage || storage.type === "local") {
    const baseDir = storage?.type === "local" && storage.baseDir ? storage.baseDir : import_path2.default.join(process.cwd(), ".hedera-data-publisher", "snapshots");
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
function resolveOperatorKey(options) {
  return options.hedera.operatorKey || process.env.HEDERA_OPERATOR_KEY || "";
}
function resolveNetwork(options) {
  return options.hedera.network ?? DEFAULT_NETWORK;
}
function sanitizeVersionForPath(version) {
  return version.replace(/[:/\\]/g, "-");
}
function buildMessage(params) {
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
    ts: Math.floor(Date.now() / 1e3)
  };
  const validated = validateDatasetPublishedMessage(payload);
  const message = canonicalizeJson(validated);
  return { message, payload: validated };
}
async function publishCSV(filePath, options) {
  if (!options.hedera?.topicId) {
    throw new Error("Missing topicId for publishCSV.");
  }
  const operatorKey = resolveOperatorKey(options);
  const mock = options.hedera.mock ?? false;
  const operatorId = options.hedera.operatorId ?? (mock ? "0.0.0" : "");
  if (!mock && (!operatorId || !operatorKey)) {
    throw new Error("operatorId and operatorKey are required to publish to Hedera.");
  }
  const stats = await import_fs3.default.promises.stat(filePath).catch(() => null);
  if (!stats || !stats.isFile()) {
    throw new Error(`CSV file not found: ${filePath}`);
  }
  const datasetId = options.datasetId ?? (0, import_uuid.v4)();
  const version = options.version ?? (/* @__PURE__ */ new Date()).toISOString();
  const sampleRows = options.sampleRows ?? DEFAULT_SAMPLE_ROWS;
  const analysis = await analyzeCsvFile(filePath, sampleRows);
  const schemaHash = hashSchema(analysis.schema);
  const storage = resolveStorageProvider(options.storage);
  let storageRef;
  if (storage.provider) {
    const stored = await storage.provider.put(filePath, datasetId, version);
    storageRef = stored.storageRef;
  } else {
    storageRef = (0, import_url2.pathToFileURL)(import_path2.default.resolve(filePath)).toString();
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
      name: options.sourceName ?? import_path2.default.basename(filePath)
    },
    publisher: operatorId
  });
  const network = resolveNetwork(options);
  let consensusTimestamp;
  let sequenceNumber;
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
function formatCsvValue(value) {
  if (value === null || value === void 0) {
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
function escapeCsvValue(value) {
  if (value.includes('"')) {
    value = value.replace(/"/g, '""');
  }
  if (value.includes(",") || value.includes("\n") || value.includes("\r") || value.includes('"')) {
    return `"${value}"`;
  }
  return value;
}
async function writeCsvLine(writeStream, hash, line) {
  hash.update(line, "utf8");
  if (!writeStream.write(line, "utf8")) {
    await (0, import_events.once)(writeStream, "drain");
  }
}
async function publishSQL(input, options) {
  if (!options.hedera?.topicId) {
    throw new Error("Missing topicId for publishSQL.");
  }
  const operatorKey = resolveOperatorKey(options);
  const mock = options.hedera.mock ?? false;
  const operatorId = options.hedera.operatorId ?? (mock ? "0.0.0" : "");
  if (!mock && (!operatorId || !operatorKey)) {
    throw new Error("operatorId and operatorKey are required to publish to Hedera.");
  }
  if (input.query && input.table || !input.query && !input.table) {
    throw new Error("Provide exactly one of query or table for publishSQL.");
  }
  const datasetId = options.datasetId ?? (0, import_uuid.v4)();
  const version = options.version ?? (/* @__PURE__ */ new Date()).toISOString();
  const sampleRows = options.sampleRows ?? DEFAULT_SAMPLE_ROWS;
  const queryText = input.query ?? `SELECT * FROM ${input.table}`;
  const tmpDir = import_path2.default.join(process.cwd(), ".hedera-data-publisher", "tmp");
  await import_fs3.default.promises.mkdir(tmpDir, { recursive: true });
  const snapshotPath = import_path2.default.join(
    tmpDir,
    `${datasetId}-${sanitizeVersionForPath(version)}.csv`
  );
  const client = new PgClient({ connectionString: input.connectionString });
  await client.connect();
  const writeStream = import_fs3.default.createWriteStream(snapshotPath);
  const hash = (0, import_crypto3.createHash)("sha256");
  let columns = [];
  let rowCount = 0;
  let fields;
  const sampleRowsBuffer = [];
  try {
    const queryStream = new import_pg_query_stream.default(queryText, [], { rowMode: "array" });
    const stream = client.query(queryStream);
    stream.on("fields", (f) => {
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
          const headerLine = `${columns.map((name) => escapeCsvValue(name)).join(",")}
`;
          await writeCsvLine(writeStream, hash, headerLine);
        }
      }
      rowCount += 1;
      const rowArray = row;
      const rowObj = {};
      columns.forEach((name, index) => {
        rowObj[name] = rowArray[index];
      });
      if (rowCount <= sampleRows) {
        sampleRowsBuffer.push(rowObj);
      }
      const values = columns.map((name) => escapeCsvValue(formatCsvValue(rowObj[name])));
      const line = `${values.join(",")}
`;
      await writeCsvLine(writeStream, hash, line);
    }
    if (columns.length === 0 && fields && fields.length > 0) {
      columns = fields.map((field) => field.name);
      const headerLine = `${columns.map((name) => escapeCsvValue(name)).join(",")}
`;
      await writeCsvLine(writeStream, hash, headerLine);
    }
  } finally {
    await new Promise((resolve, reject) => {
      writeStream.end(() => resolve());
      writeStream.on("error", reject);
    });
    await client.end().catch(() => void 0);
  }
  let schema;
  if (fields && fields.length > 0) {
    const schemaFromFields = inferSchemaFromPgFields(fields);
    if (sampleRowsBuffer.length > 0) {
      const inferred = inferSchemaFromRows(sampleRowsBuffer, columns);
      schema = {
        columns: schemaFromFields.columns.map((column, index) => ({
          name: column.name,
          type: column.type === "unknown" ? inferred.columns[index]?.type ?? "unknown" : column.type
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
  let storageRef;
  if (storage.provider) {
    const stored = await storage.provider.put(snapshotPath, datasetId, version);
    storageRef = stored.storageRef;
  } else {
    storageRef = (0, import_url2.pathToFileURL)(import_path2.default.resolve(snapshotPath)).toString();
  }
  const dbName = (() => {
    try {
      const url = new URL(input.connectionString);
      return url.pathname?.replace("/", "") || void 0;
    } catch {
      return void 0;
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
  let consensusTimestamp;
  let sequenceNumber;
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

// src/verify.ts
var import_fs4 = __toESM(require("fs"), 1);
var import_stream = require("stream");
var import_url3 = require("url");

// src/mirror/index.ts
function getMirrorBaseUrl(network, mirrorUrl) {
  if (mirrorUrl) {
    return mirrorUrl.replace(/\/$/, "");
  }
  switch (network) {
    case "mainnet":
      return "https://mainnet-public.mirrornode.hedera.com/api/v1";
    case "previewnet":
      return "https://previewnet.mirrornode.hedera.com/api/v1";
    case "testnet":
    default:
      return "https://testnet.mirrornode.hedera.com/api/v1";
  }
}
function resolveNextUrl(baseUrl, next) {
  if (!next) {
    return null;
  }
  if (next.startsWith("http")) {
    return next;
  }
  return `${baseUrl}${next}`;
}
async function fetchAllTopicMessages(topicId, baseUrl, limit = 100, order = "asc") {
  const messages = [];
  let url = `${baseUrl}/topics/${topicId}/messages?limit=${limit}&order=${order}`;
  while (url) {
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Mirror node error ${response.status}: ${response.statusText}`);
    }
    const payload = await response.json();
    if (payload.messages) {
      messages.push(...payload.messages);
    }
    url = resolveNextUrl(baseUrl, payload.links?.next ?? null);
  }
  return messages;
}

// src/verify.ts
function resolveNetwork2(options) {
  return options?.network ?? "testnet";
}
function decodeMirrorMessage(message) {
  const decoded = Buffer.from(message, "base64").toString("utf8");
  return JSON.parse(decoded);
}
function parseConsensusToBigInt(consensusTimestamp) {
  const [seconds, nanos = "0"] = consensusTimestamp.split(".");
  const paddedNanos = nanos.padEnd(9, "0").slice(0, 9);
  return BigInt(seconds) * 1000000000n + BigInt(paddedNanos);
}
async function openStorageRef(storageRef) {
  if (storageRef.startsWith("file://")) {
    const path4 = (0, import_url3.fileURLToPath)(storageRef);
    return import_fs4.default.createReadStream(path4);
  }
  if (storageRef.startsWith("http://") || storageRef.startsWith("https://")) {
    const response = await fetch(storageRef);
    if (!response.ok || !response.body) {
      throw new Error(
        `Failed to download snapshot (${response.status} ${response.statusText})`
      );
    }
    return import_stream.Readable.fromWeb(response.body);
  }
  if (storageRef.startsWith("s3://")) {
    throw new Error("s3:// storageRef is not supported in this MVP build.");
  }
  return import_fs4.default.createReadStream(storageRef);
}
async function verifyPublishedSnapshot(input, options) {
  const network = resolveNetwork2(options);
  const mirrorUrl = getMirrorBaseUrl(network, options.mirrorUrl);
  const messages = await fetchAllTopicMessages(input.topicId, mirrorUrl, 100, "desc");
  let matched = null;
  for (const message of messages) {
    try {
      const payload = validateDatasetPublishedMessage(
        decodeMirrorMessage(message.message)
      );
      if (payload.datasetId !== input.datasetId) {
        continue;
      }
      if (input.version && payload.version !== input.version) {
        continue;
      }
      matched = {
        payload,
        consensusTimestamp: message.consensus_timestamp,
        sequenceNumber: message.sequence_number
      };
      break;
    } catch {
      continue;
    }
  }
  if (!matched) {
    throw new Error("No matching dataset message found on mirror node.");
  }
  const snapshotStream = await openStorageRef(matched.payload.storageRef);
  const actualHash = await sha256Stream(snapshotStream);
  return {
    ok: actualHash === matched.payload.hash.value,
    datasetId: matched.payload.datasetId,
    version: matched.payload.version,
    expectedHash: matched.payload.hash.value,
    actualHash,
    storageRef: matched.payload.storageRef,
    consensusTimestamp: matched.consensusTimestamp,
    sequenceNumber: matched.sequenceNumber
  };
}
async function listDatasetHistory(input, options) {
  const network = resolveNetwork2(options);
  const mirrorUrl = getMirrorBaseUrl(network, options.mirrorUrl);
  const messages = await fetchAllTopicMessages(input.topicId, mirrorUrl, 100, "asc");
  const versions = messages.map((message) => {
    try {
      const payload = validateDatasetPublishedMessage(
        decodeMirrorMessage(message.message)
      );
      if (payload.datasetId !== input.datasetId) {
        return null;
      }
      return {
        version: payload.version,
        consensusTimestamp: message.consensus_timestamp,
        sequenceNumber: message.sequence_number
      };
    } catch {
      return null;
    }
  }).filter((item) => Boolean(item)).sort((a, b) => {
    const aTs = parseConsensusToBigInt(a.consensusTimestamp);
    const bTs = parseConsensusToBigInt(b.consensusTimestamp);
    return aTs > bTs ? 1 : aTs < bTs ? -1 : 0;
  });
  return {
    datasetId: input.datasetId,
    versions
  };
}

// src/hedera/topic.ts
var import_sdk3 = require("@hashgraph/sdk");
async function createTopic(options) {
  const client = createHederaClient(options);
  try {
    const tx = await new import_sdk3.TopicCreateTransaction().execute(client);
    const receipt = await tx.getReceipt(client);
    const topicId = receipt.topicId?.toString();
    if (!topicId) {
      throw new Error("Topic creation failed: missing topicId in receipt.");
    }
    return topicId;
  } finally {
    client.close();
  }
}

// src/cli.ts
var DEFAULT_CONFIG_DIR = import_path3.default.join(import_os.default.homedir(), ".hedera-data-publisher");
var DEFAULT_CONFIG_PATH = import_path3.default.join(DEFAULT_CONFIG_DIR, "config.json");
function loadConfig() {
  if (!import_fs5.default.existsSync(DEFAULT_CONFIG_PATH)) {
    return {};
  }
  try {
    const raw = import_fs5.default.readFileSync(DEFAULT_CONFIG_PATH, "utf8");
    return JSON.parse(raw);
  } catch {
    return {};
  }
}
function saveConfig(config) {
  import_fs5.default.mkdirSync(DEFAULT_CONFIG_DIR, { recursive: true });
  import_fs5.default.writeFileSync(DEFAULT_CONFIG_PATH, JSON.stringify(config, null, 2));
}
function resolveNetwork3(input, fallback) {
  const value = input || fallback || "testnet";
  if (!value || !["mainnet", "testnet", "previewnet"].includes(value)) {
    return "testnet";
  }
  return value;
}
function resolveStorageOptions(storageType, storageDir, fallback) {
  if (!storageType) {
    return fallback;
  }
  if (storageType === "none") {
    return { type: "none" };
  }
  if (storageType === "local") {
    return {
      type: "local",
      baseDir: storageDir || (fallback && fallback.type === "local" ? fallback.baseDir : void 0)
    };
  }
  if (storageType === "s3") {
    return {
      type: "s3",
      bucket: "",
      prefix: void 0
    };
  }
  return fallback;
}
function buildPublishOptions(config, overrides) {
  const network = resolveNetwork3(overrides.network, config.network);
  return {
    datasetId: overrides.datasetId,
    version: overrides.version,
    sampleRows: overrides.sampleRows,
    storage: overrides.storage ?? config.storage,
    hedera: {
      topicId: overrides.topicId || config.topicId || "",
      operatorId: overrides.operatorId || config.operatorId,
      operatorKey: overrides.operatorKey || config.operatorKey,
      network,
      mock: overrides.mock
    }
  };
}
function printPublishResult(result) {
  console.log("Publish complete.");
  console.log(JSON.stringify(result, null, 2));
}
var program = new import_commander.Command();
program.name("hedera-data-publisher").description("Publish dataset provenance to Hedera HCS.");
program.command("init").description("Initialize local configuration.").option("--network <network>").option("--operator-id <id>").option("--operator-key <key>").option("--topic <topicId>").option("--create-topic", "Create a new topic if credentials provided").option("--storage <type>", "local|none|s3", "local").option("--storage-dir <dir>").option("--mirror-url <url>").action(async (opts) => {
  const config = loadConfig();
  const network = resolveNetwork3(opts.network, config.network);
  let topicId = opts.topic || config.topicId;
  const operatorId = opts.operatorId || config.operatorId;
  const operatorKey = opts.operatorKey || config.operatorKey || process.env.HEDERA_OPERATOR_KEY;
  if (!topicId && opts.createTopic && operatorId && operatorKey) {
    topicId = await createTopic({
      network,
      operatorId,
      operatorKey
    });
    console.log(`Created topic ${topicId}`);
  } else if (!topicId) {
    console.log("No topicId set. Provide --topic or --create-topic with credentials.");
  }
  const storage = resolveStorageOptions(opts.storage, opts.storageDir, config.storage);
  const updated = {
    network,
    operatorId,
    operatorKey: opts.operatorKey ? operatorKey : config.operatorKey,
    topicId,
    mirrorUrl: opts.mirrorUrl || config.mirrorUrl,
    storage
  };
  saveConfig(updated);
  console.log(`Config saved to ${DEFAULT_CONFIG_PATH}`);
});
var publish = program.command("publish").description("Publish datasets.");
publish.command("csv").argument("<path>", "Path to CSV file").option("--topic <topicId>").option("--network <network>").option("--operator-id <id>").option("--operator-key <key>").option("--dataset-id <id>").option("--version <version>").option("--sample-rows <rows>").option("--storage <type>", "local|none|s3").option("--storage-dir <dir>").option("--mock", "Skip Hedera submission").action(async (filePath, opts) => {
  const config = loadConfig();
  const storage = resolveStorageOptions(opts.storage, opts.storageDir, config.storage);
  const publishOptions = buildPublishOptions(config, {
    topicId: opts.topic,
    operatorId: opts.operatorId,
    operatorKey: opts.operatorKey,
    network: opts.network,
    datasetId: opts.datasetId,
    version: opts.version,
    sampleRows: opts.sampleRows ? Number(opts.sampleRows) : void 0,
    storage,
    mock: opts.mock
  });
  const result = await publishCSV(filePath, publishOptions);
  printPublishResult(result);
});
publish.command("sql").description("Publish from a SQL query or table").option("--conn <connection>", "Postgres connection string").option("--query <query>").option("--table <table>").option("--topic <topicId>").option("--network <network>").option("--operator-id <id>").option("--operator-key <key>").option("--dataset-id <id>").option("--version <version>").option("--sample-rows <rows>").option("--storage <type>", "local|none|s3").option("--storage-dir <dir>").option("--mock", "Skip Hedera submission").action(async (opts) => {
  if (!opts.conn) {
    throw new Error("--conn is required for publish sql");
  }
  const config = loadConfig();
  const storage = resolveStorageOptions(opts.storage, opts.storageDir, config.storage);
  const publishOptions = buildPublishOptions(config, {
    topicId: opts.topic,
    operatorId: opts.operatorId,
    operatorKey: opts.operatorKey,
    network: opts.network,
    datasetId: opts.datasetId,
    version: opts.version,
    sampleRows: opts.sampleRows ? Number(opts.sampleRows) : void 0,
    storage,
    mock: opts.mock
  });
  const result = await publishSQL(
    {
      connectionString: opts.conn,
      query: opts.query,
      table: opts.table
    },
    publishOptions
  );
  printPublishResult(result);
});
program.command("verify").description("Verify a published dataset snapshot").requiredOption("--dataset-id <id>").option("--version <version>").option("--topic <topicId>").option("--network <network>").option("--mirror-url <url>").action(async (opts) => {
  const config = loadConfig();
  try {
    const result = await verifyPublishedSnapshot(
      {
        datasetId: opts.datasetId,
        version: opts.version,
        topicId: opts.topic || config.topicId || ""
      },
      {
        network: resolveNetwork3(opts.network, config.network),
        mirrorUrl: opts.mirrorUrl || config.mirrorUrl
      }
    );
    console.log(JSON.stringify(result, null, 2));
    process.exitCode = result.ok ? 0 : 1;
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
});
program.command("history").description("List dataset history by version").requiredOption("--dataset-id <id>").option("--topic <topicId>").option("--network <network>").option("--mirror-url <url>").action(async (opts) => {
  const config = loadConfig();
  const result = await listDatasetHistory(
    {
      datasetId: opts.datasetId,
      topicId: opts.topic || config.topicId || ""
    },
    {
      network: resolveNetwork3(opts.network, config.network),
      mirrorUrl: opts.mirrorUrl || config.mirrorUrl
    }
  );
  console.log(JSON.stringify(result, null, 2));
});
program.parseAsync(process.argv).catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exit(1);
});
//# sourceMappingURL=cli.cjs.map