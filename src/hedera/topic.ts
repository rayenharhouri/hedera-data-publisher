import { TopicCreateTransaction } from "@hashgraph/sdk";
import type { HederaClientOptions } from "./client";
import { createHederaClient } from "./client";

export async function createTopic(options: HederaClientOptions): Promise<string> {
  const client = createHederaClient(options);

  try {
    const tx = await new TopicCreateTransaction().execute(client);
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
