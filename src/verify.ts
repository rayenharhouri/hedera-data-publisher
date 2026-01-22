import fs from "fs";
import { Readable } from "stream";
import type { ReadableStream as WebReadableStream } from "stream/web";
import { fileURLToPath } from "url";
import type {
  ListInput,
  ListOptions,
  ListResult,
  VerifyInput,
  VerifyOptions,
  VerifyResult
} from "./types";
import { getMirrorBaseUrl, fetchAllTopicMessages } from "./mirror";
import { validateDatasetPublishedMessage } from "./message";
import { sha256Stream } from "./utils/hash";
import type { Network } from "./types";

function resolveNetwork(options?: { network?: Network }): Network {
  return options?.network ?? "testnet";
}

function decodeMirrorMessage(message: string): unknown {
  const decoded = Buffer.from(message, "base64").toString("utf8");
  return JSON.parse(decoded);
}

function parseConsensusToBigInt(consensusTimestamp: string): bigint {
  const [seconds, nanos = "0"] = consensusTimestamp.split(".");
  const paddedNanos = nanos.padEnd(9, "0").slice(0, 9);
  return BigInt(seconds) * 1_000_000_000n + BigInt(paddedNanos);
}

async function openStorageRef(storageRef: string): Promise<Readable> {
  if (storageRef.startsWith("file://")) {
    const path = fileURLToPath(storageRef);
    return fs.createReadStream(path);
  }

  if (storageRef.startsWith("http://") || storageRef.startsWith("https://")) {
    const response = await fetch(storageRef);
    if (!response.ok || !response.body) {
      throw new Error(
        `Failed to download snapshot (${response.status} ${response.statusText})`
      );
    }
    return Readable.fromWeb(response.body as unknown as WebReadableStream);
  }

  if (storageRef.startsWith("s3://")) {
    throw new Error("s3:// storageRef is not supported in this MVP build.");
  }

  return fs.createReadStream(storageRef);
}

export async function verifyPublishedSnapshot(
  input: VerifyInput,
  options: VerifyOptions
): Promise<VerifyResult> {
  const network = resolveNetwork(options);
  const mirrorUrl = getMirrorBaseUrl(network, options.mirrorUrl);

  const messages = await fetchAllTopicMessages(input.topicId, mirrorUrl, 100, "desc");

  let matched: {
    payload: ReturnType<typeof validateDatasetPublishedMessage>;
    consensusTimestamp: string;
    sequenceNumber?: number;
  } | null = null;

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

export async function listDatasetHistory(
  input: ListInput,
  options: ListOptions
): Promise<ListResult> {
  const network = resolveNetwork(options);
  const mirrorUrl = getMirrorBaseUrl(network, options.mirrorUrl);

  const messages = await fetchAllTopicMessages(input.topicId, mirrorUrl, 100, "asc");

  const versions = messages
    .map((message) => {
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
    })
    .filter((item): item is NonNullable<typeof item> => Boolean(item))
    .sort((a, b) => {
      const aTs = parseConsensusToBigInt(a.consensusTimestamp);
      const bTs = parseConsensusToBigInt(b.consensusTimestamp);
      return aTs > bTs ? 1 : aTs < bTs ? -1 : 0;
    });

  return {
    datasetId: input.datasetId,
    versions
  };
}
