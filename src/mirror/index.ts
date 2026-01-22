import type { Network } from "../types";

export interface MirrorMessage {
  consensus_timestamp: string;
  sequence_number: number;
  message: string;
}

export interface MirrorMessagesResponse {
  messages: MirrorMessage[];
  links?: {
    next?: string | null;
  };
}

export function getMirrorBaseUrl(
  network: Network,
  mirrorUrl?: string
): string {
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

function resolveNextUrl(baseUrl: string, next?: string | null): string | null {
  if (!next) {
    return null;
  }

  if (next.startsWith("http")) {
    return next;
  }

  return `${baseUrl}${next}`;
}

export async function fetchAllTopicMessages(
  topicId: string,
  baseUrl: string,
  limit = 100,
  order: "asc" | "desc" = "asc"
): Promise<MirrorMessage[]> {
  const messages: MirrorMessage[] = [];
  let url: string | null = `${baseUrl}/topics/${topicId}/messages?limit=${limit}&order=${order}`;

  while (url) {
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Mirror node error ${response.status}: ${response.statusText}`);
    }

    const payload = (await response.json()) as MirrorMessagesResponse;
    if (payload.messages) {
      messages.push(...payload.messages);
    }

    url = resolveNextUrl(baseUrl, payload.links?.next ?? null);
  }

  return messages;
}
