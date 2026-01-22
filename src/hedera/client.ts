import { AccountId, Client, PrivateKey } from "@hashgraph/sdk";
import type { Network } from "../types";

export interface HederaClientOptions {
  network: Network;
  operatorId: string;
  operatorKey: string;
}

export function createHederaClient(options: HederaClientOptions): Client {
  const client = createClientForNetwork(options.network);
  client.setOperator(
    AccountId.fromString(options.operatorId),
    PrivateKey.fromString(options.operatorKey)
  );
  return client;
}

export function createClientForNetwork(network: Network): Client {
  switch (network) {
    case "mainnet":
      return Client.forMainnet();
    case "previewnet":
      return Client.forPreviewnet();
    case "testnet":
    default:
      return Client.forTestnet();
  }
}
