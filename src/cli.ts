#!/usr/bin/env node
import fs from "fs";
import os from "os";
import path from "path";
import { Command } from "commander";
import type {
  Network,
  PublishOptions,
  StorageOptions
} from "./types";
import {
  publishCSV,
  publishSQL,
  verifyPublishedSnapshot,
  listDatasetHistory
} from "./index";
import { createTopic } from "./hedera/topic";

interface ConfigFile {
  network?: Network;
  operatorId?: string;
  operatorKey?: string;
  topicId?: string;
  mirrorUrl?: string;
  storage?: StorageOptions;
}

const DEFAULT_CONFIG_DIR = path.join(os.homedir(), ".hedera-data-publisher");
const DEFAULT_CONFIG_PATH = path.join(DEFAULT_CONFIG_DIR, "config.json");

function loadConfig(): ConfigFile {
  if (!fs.existsSync(DEFAULT_CONFIG_PATH)) {
    return {};
  }

  try {
    const raw = fs.readFileSync(DEFAULT_CONFIG_PATH, "utf8");
    return JSON.parse(raw) as ConfigFile;
  } catch {
    return {};
  }
}

function saveConfig(config: ConfigFile): void {
  fs.mkdirSync(DEFAULT_CONFIG_DIR, { recursive: true });
  fs.writeFileSync(DEFAULT_CONFIG_PATH, JSON.stringify(config, null, 2));
}

function resolveNetwork(input?: string, fallback?: Network): Network {
  const value = (input || fallback || "testnet") as Network;
  if (!value || !["mainnet", "testnet", "previewnet"].includes(value)) {
    return "testnet";
  }
  return value;
}

function resolveStorageOptions(
  storageType?: string,
  storageDir?: string,
  fallback?: StorageOptions
): StorageOptions | undefined {
  if (!storageType) {
    return fallback;
  }

  if (storageType === "none") {
    return { type: "none" };
  }

  if (storageType === "local") {
    return {
      type: "local",
      baseDir: storageDir || (fallback && fallback.type === "local" ? fallback.baseDir : undefined)
    };
  }

  if (storageType === "s3") {
    return {
      type: "s3",
      bucket: "",
      prefix: undefined
    };
  }

  return fallback;
}

function buildPublishOptions(
  config: ConfigFile,
  overrides: {
    topicId?: string;
    operatorId?: string;
    operatorKey?: string;
    network?: string;
    datasetId?: string;
    version?: string;
    sampleRows?: number;
    storage?: StorageOptions;
    mock?: boolean;
  }
): PublishOptions {
  const network = resolveNetwork(overrides.network, config.network);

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

function printPublishResult(result: unknown): void {
  console.log("Publish complete.");
  console.log(JSON.stringify(result, null, 2));
}

const program = new Command();
program.name("hedera-data-publisher").description("Publish dataset provenance to Hedera HCS.");

program
  .command("init")
  .description("Initialize local configuration.")
  .option("--network <network>")
  .option("--operator-id <id>")
  .option("--operator-key <key>")
  .option("--topic <topicId>")
  .option("--create-topic", "Create a new topic if credentials provided")
  .option("--storage <type>", "local|none|s3", "local")
  .option("--storage-dir <dir>")
  .option("--mirror-url <url>")
  .action(async (opts) => {
    const config = loadConfig();
    const network = resolveNetwork(opts.network, config.network);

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

    const updated: ConfigFile = {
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

const publish = program.command("publish").description("Publish datasets.");

publish
  .command("csv")
  .argument("<path>", "Path to CSV file")
  .option("--topic <topicId>")
  .option("--network <network>")
  .option("--operator-id <id>")
  .option("--operator-key <key>")
  .option("--dataset-id <id>")
  .option("--version <version>")
  .option("--sample-rows <rows>")
  .option("--storage <type>", "local|none|s3")
  .option("--storage-dir <dir>")
  .option("--mock", "Skip Hedera submission")
  .action(async (filePath, opts) => {
    const config = loadConfig();
    const storage = resolveStorageOptions(opts.storage, opts.storageDir, config.storage);

    const publishOptions = buildPublishOptions(config, {
      topicId: opts.topic,
      operatorId: opts.operatorId,
      operatorKey: opts.operatorKey,
      network: opts.network,
      datasetId: opts.datasetId,
      version: opts.version,
      sampleRows: opts.sampleRows ? Number(opts.sampleRows) : undefined,
      storage,
      mock: opts.mock
    });

    const result = await publishCSV(filePath, publishOptions);
    printPublishResult(result);
  });

publish
  .command("sql")
  .description("Publish from a SQL query or table")
  .option("--conn <connection>", "Postgres connection string")
  .option("--query <query>")
  .option("--table <table>")
  .option("--topic <topicId>")
  .option("--network <network>")
  .option("--operator-id <id>")
  .option("--operator-key <key>")
  .option("--dataset-id <id>")
  .option("--version <version>")
  .option("--sample-rows <rows>")
  .option("--storage <type>", "local|none|s3")
  .option("--storage-dir <dir>")
  .option("--mock", "Skip Hedera submission")
  .action(async (opts) => {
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
      sampleRows: opts.sampleRows ? Number(opts.sampleRows) : undefined,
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

program
  .command("verify")
  .description("Verify a published dataset snapshot")
  .requiredOption("--dataset-id <id>")
  .option("--version <version>")
  .option("--topic <topicId>")
  .option("--network <network>")
  .option("--mirror-url <url>")
  .action(async (opts) => {
    const config = loadConfig();

    try {
      const result = await verifyPublishedSnapshot(
        {
          datasetId: opts.datasetId,
          version: opts.version,
          topicId: opts.topic || config.topicId || ""
        },
        {
          network: resolveNetwork(opts.network, config.network),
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

program
  .command("history")
  .description("List dataset history by version")
  .requiredOption("--dataset-id <id>")
  .option("--topic <topicId>")
  .option("--network <network>")
  .option("--mirror-url <url>")
  .action(async (opts) => {
    const config = loadConfig();

    const result = await listDatasetHistory(
      {
        datasetId: opts.datasetId,
        topicId: opts.topic || config.topicId || ""
      },
      {
        network: resolveNetwork(opts.network, config.network),
        mirrorUrl: opts.mirrorUrl || config.mirrorUrl
      }
    );

    console.log(JSON.stringify(result, null, 2));
  });

program.parseAsync(process.argv).catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exit(1);
});
