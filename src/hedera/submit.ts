import { TopicMessageSubmitTransaction } from "@hashgraph/sdk";
import type { HederaClientOptions } from "./client";
import { createHederaClient } from "./client";

export interface SubmitMessageOptions extends HederaClientOptions {
  topicId: string;
}

export interface SubmitMessageResult {
  consensusTimestamp?: string;
  sequenceNumber?: number;
}

export async function submitTopicMessage(
  message: string,
  options: SubmitMessageOptions
): Promise<SubmitMessageResult> {
  const client = createHederaClient(options);

  try {
    const tx = await new TopicMessageSubmitTransaction({
      topicId: options.topicId,
      message
    }).execute(client);

    const receipt = await tx.getReceipt(client);

    let consensusTimestamp: string | undefined;
    let sequenceNumber: number | undefined;

    if (receipt.topicSequenceNumber) {
      sequenceNumber = Number(receipt.topicSequenceNumber.toString());
    }

    try {
      const record = await tx.getRecord(client);
      if (record.consensusTimestamp) {
        consensusTimestamp = record.consensusTimestamp.toString();
      }
    } catch {
      consensusTimestamp = undefined;
    }

    return {
      consensusTimestamp,
      sequenceNumber
    };
  } finally {
    client.close();
  }
}
