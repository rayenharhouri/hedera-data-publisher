import fs from "fs";
import path from "path";
import { pipeline } from "stream/promises";
import { pathToFileURL } from "url";
import type { StorageProvider, StoragePutResult } from "./types";

export interface LocalStorageProviderOptions {
  baseDir: string;
}

function sanitizeVersion(version: string): string {
  return version.replace(/[:/\\]/g, "-");
}

export class LocalStorageProvider implements StorageProvider {
  private baseDir: string;

  constructor(options: LocalStorageProviderOptions) {
    this.baseDir = options.baseDir;
  }

  async put(
    localPath: string,
    datasetId: string,
    version: string
  ): Promise<StoragePutResult> {
    const ext = path.extname(localPath) || ".csv";
    const safeVersion = sanitizeVersion(version);
    const targetDir = path.join(this.baseDir, datasetId);
    const targetPath = path.join(targetDir, `${safeVersion}${ext}`);

    await fs.promises.mkdir(targetDir, { recursive: true });

    await pipeline(fs.createReadStream(localPath), fs.createWriteStream(targetPath));

    return {
      storageRef: pathToFileURL(path.resolve(targetPath)).toString()
    };
  }
}
