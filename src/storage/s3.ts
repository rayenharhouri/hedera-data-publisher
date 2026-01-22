import type { StorageProvider, StoragePutResult } from "./types";

export interface S3StorageProviderOptions {
  bucket: string;
  prefix?: string;
  region?: string;
}

export class S3StorageProvider implements StorageProvider {
  private bucket: string;
  private prefix?: string;
  private region?: string;

  constructor(options: S3StorageProviderOptions) {
    this.bucket = options.bucket;
    this.prefix = options.prefix;
    this.region = options.region;
  }

  async put(
    _localPath: string,
    _datasetId: string,
    _version: string
  ): Promise<StoragePutResult> {
    throw new Error(
      "S3StorageProvider is a stub. Implement upload logic and return an s3:// storageRef."
    );
  }
}
