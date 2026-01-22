type Network = "mainnet" | "testnet" | "previewnet";
type ColumnType = "string" | "number" | "boolean" | "date" | "json" | "null" | "unknown";
interface ColumnSchema {
    name: string;
    type: ColumnType;
}
interface DatasetSchema {
    columns: ColumnSchema[];
}
interface StorageOptionsLocal {
    type: "local";
    baseDir?: string;
}
interface StorageOptionsNone {
    type: "none";
}
interface StorageOptionsS3 {
    type: "s3";
    bucket: string;
    prefix?: string;
    region?: string;
}
type StorageOptions = StorageOptionsLocal | StorageOptionsNone | StorageOptionsS3;
interface HederaOptions {
    topicId: string;
    operatorId?: string;
    operatorKey?: string;
    network?: Network;
    mock?: boolean;
}
interface PublishOptions {
    datasetId?: string;
    version?: string;
    sampleRows?: number;
    storage?: StorageOptions;
    hedera: HederaOptions;
    sourceName?: string;
}
interface PublishResult {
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
interface SQLInput {
    connectionString: string;
    query?: string;
    table?: string;
}
interface VerifyInput {
    datasetId: string;
    version?: string;
    topicId: string;
}
interface VerifyOptions {
    network?: Network;
    mirrorUrl?: string;
}
interface VerifyResult {
    ok: boolean;
    datasetId: string;
    version: string;
    expectedHash: string;
    actualHash: string;
    storageRef: string;
    consensusTimestamp?: string;
    sequenceNumber?: number;
}
interface ListInput {
    datasetId: string;
    topicId: string;
}
interface ListOptions {
    network?: Network;
    mirrorUrl?: string;
}
interface ListResult {
    datasetId: string;
    versions: Array<{
        version: string;
        consensusTimestamp: string;
        sequenceNumber?: number;
    }>;
}

declare function publishCSV(filePath: string, options: PublishOptions): Promise<PublishResult>;
declare function publishSQL(input: SQLInput, options: PublishOptions): Promise<PublishResult>;

declare function verifyPublishedSnapshot(input: VerifyInput, options: VerifyOptions): Promise<VerifyResult>;
declare function listDatasetHistory(input: ListInput, options: ListOptions): Promise<ListResult>;

export { type ColumnSchema, type ColumnType, type DatasetSchema, type HederaOptions, type ListInput, type ListOptions, type ListResult, type Network, type PublishOptions, type PublishResult, type SQLInput, type StorageOptions, type StorageOptionsLocal, type StorageOptionsNone, type StorageOptionsS3, type VerifyInput, type VerifyOptions, type VerifyResult, listDatasetHistory, publishCSV, publishSQL, verifyPublishedSnapshot };
