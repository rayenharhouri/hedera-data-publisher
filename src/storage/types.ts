export interface StoragePutResult {
  storageRef: string;
}

export interface StorageProvider {
  put(localPath: string, datasetId: string, version: string): Promise<StoragePutResult>;
}
