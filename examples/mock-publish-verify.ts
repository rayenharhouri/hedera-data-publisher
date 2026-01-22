import { publishCSV, verifyPublishedSnapshot } from "../src/index";
import { fileURLToPath } from "url";

const sampleUrl = new URL("./sample.csv", import.meta.url);
const samplePath = fileURLToPath(sampleUrl);

async function run(): Promise<void> {
  const publishResult = await publishCSV(samplePath, {
    hedera: {
      topicId: "0.0.9999",
      operatorId: "0.0.1234",
      operatorKey: "302e020100300506032b6570",
      network: "testnet",
      mock: true
    },
    storage: {
      type: "none"
    }
  });

  globalThis.fetch = async () => {
    const payload = {
      messages: [
        {
          message: Buffer.from(publishResult.message, "utf8").toString("base64"),
          consensus_timestamp: "123.456",
          sequence_number: 1
        }
      ],
      links: {
        next: null
      }
    };

    return new Response(JSON.stringify(payload), {
      status: 200,
      headers: {
        "content-type": "application/json"
      }
    });
  };

  const verifyResult = await verifyPublishedSnapshot(
    {
      datasetId: publishResult.datasetId,
      version: publishResult.version,
      topicId: publishResult.topicId
    },
    {
      mirrorUrl: "https://mock.mirror",
      network: "testnet"
    }
  );

  console.log(verifyResult);
}

run().catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exit(1);
});
