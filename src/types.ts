export type Network = "mainnet" | "testnet" | "previewnet";

export type ColumnType =
  | "string"
  | "number"
  | "boolean"
  | "date"
  | "json"
  | "null"
  | "unknown";

export interface ColumnSchema {
  name: string;
  type: ColumnType;
}

export interface DatasetSchema {
  columns: ColumnSchema[];
}

export interface StorageOptionsLocal {
  type: "local";
  baseDir?: string;
}

export interface StorageOptionsNone {
  type: "none";
}

export interface StorageOptionsS3 {
  type: "s3";
  bucket: string;
  prefix?: string;
  region?: string;
}

export type StorageOptions =
  | StorageOptionsLocal
  | StorageOptionsNone
  | StorageOptionsS3;

export interface HederaOptions {
  topicId: string;
  operatorId?: string;
  operatorKey?: string;
  network?: Network;
  mock?: boolean;
}

export interface PublishOptions {
  datasetId?: string;
  version?: string;
  sampleRows?: number;
  storage?: StorageOptions;
  hedera: HederaOptions;
  sourceName?: string;
}

export interface PublishResult {
  datasetId: string;
  version: string;
  datasetHash: string;
  schemaHash: string;
  storageRef: string;
  rows: number;
  columns: number;
  topicId: string;
  message: string;
  consensusTimestamp?: string;
  sequenceNumber?: number;
}

export interface SQLInput {
  connectionString: string;
  query?: string;
  table?: string;
}

export interface VerifyInput {
  datasetId: string;
  version?: string;
  topicId: string;
}

export interface VerifyOptions {
  network?: Network;
  mirrorUrl?: string;
}

export interface VerifyResult {
  ok: boolean;
  datasetId: string;
  version: string;
  expectedHash: string;
  actualHash: string;
  storageRef: string;
  consensusTimestamp?: string;
  sequenceNumber?: number;
}

export interface ListInput {
  datasetId: string;
  topicId: string;
}

export interface ListOptions {
  network?: Network;
  mirrorUrl?: string;
}

export interface ListResult {
  datasetId: string;
  versions: Array<{
    version: string;
    consensusTimestamp: string;
    sequenceNumber?: number;
  }>;
}
