# hedera-data-publisher

Publish verifiable dataset provenance to Hedera Consensus Service (HCS) without putting raw data on-chain. The package supports CSV files or SQL queries, computes deterministic hashes, stores snapshots off-chain, and publishes compact metadata to a Hedera topic.

## Quickstart

### Install

```bash
npm install hedera-data-publisher
```

### CLI

```bash
hedera-data-publisher init --network testnet --topic 0.0.1234
hedera-data-publisher publish csv ./data/example.csv --topic 0.0.1234
hedera-data-publisher verify --dataset-id <datasetId> --topic 0.0.1234
```

### Library

```ts
import { publishCSV, verifyPublishedSnapshot } from "hedera-data-publisher";

const result = await publishCSV("./data/example.csv", {
  hedera: {
    topicId: "0.0.1234",
    operatorId: "0.0.5678",
    operatorKey: process.env.HEDERA_OPERATOR_KEY
  },
  storage: {
    type: "local"
  }
});

const verified = await verifyPublishedSnapshot(
  {
    datasetId: result.datasetId,
    version: result.version,
    topicId: result.topicId
  },
  {
    network: "testnet"
  }
);
```

## What gets published

Only metadata and hashes are submitted to HCS. Raw dataset bytes are never published on-chain.

Message fields include:

- datasetId (UUID v4)
- version (ISO timestamp)
- dataset hash (SHA-256 of snapshot bytes)
- schema hash (SHA-256 of canonicalized schema JSON)
- storageRef (file://... for local MVP)
- row/column counts
- publisher (operator account ID)

## Configuration

The CLI stores defaults in `~/.hedera-data-publisher/config.json`.

Example config:

```json
{
  "network": "testnet",
  "operatorId": "0.0.5678",
  "topicId": "0.0.1234",
  "storage": {
    "type": "local",
    "baseDir": ".hedera-data-publisher/snapshots"
  }
}
```

Set the operator key via environment variable instead of storing it:

```bash
export HEDERA_OPERATOR_KEY=302e020100300506032b6570...
```

## Storage

- `local` (default): snapshots copied to `.hedera-data-publisher/snapshots/<datasetId>/<version>.csv`
- `none`: no copy, uses the original CSV path as `storageRef`
- `s3`: provider stub; not implemented in this MVP

## CLI commands

### init

```bash
hedera-data-publisher init --network testnet --topic 0.0.1234
```

Optionally create a topic (requires operator credentials):

```bash
hedera-data-publisher init --network testnet --create-topic --operator-id 0.0.5678 --operator-key <KEY>
```

### publish csv

```bash
hedera-data-publisher publish csv ./data/example.csv --topic 0.0.1234
```

### publish sql

```bash
hedera-data-publisher publish sql --conn "postgres://user:pass@localhost:5432/db" --query "select * from users" --topic 0.0.1234
```

### verify

```bash
hedera-data-publisher verify --dataset-id <datasetId> --topic 0.0.1234
```

### history

```bash
hedera-data-publisher history --dataset-id <datasetId> --topic 0.0.1234
```

## API

### publishCSV(filePath, opts)

Streams a CSV, computes hash, infers schema from the first N rows (default 200), stores a snapshot, and publishes a provenance message.

### publishSQL(input, opts)

Streams a Postgres query to CSV, computes hash, infers schema, stores a snapshot, and publishes a provenance message.

### verifyPublishedSnapshot(input, opts)

Fetches HCS messages via mirror node, finds the matching dataset version, re-hashes the snapshot, and returns a verification result.

### listDatasetHistory(input, opts)

Returns all versions for a dataset ID sorted by consensus timestamp.

## Security and privacy

- Raw data is never published to Hedera; only hashes and metadata.
- Avoid committing operator keys. Prefer env vars.
- This library does not log secrets.

## Development

### How to run locally

1. Install dependencies: `npm install`
2. Run tests: `npm test`
3. Build: `npm run build`
4. Try CLI: `node dist/cli.cjs --help`

### How to publish to npm

1. Update `package.json` version.
2. Run `npm test` and `npm run build`.
3. Authenticate: `npm login`.
4. Publish: `npm publish --access public`.

### Demo CLI script

```bash
# Initialize config
hedera-data-publisher init --network testnet --topic 0.0.1234

# Publish a CSV dataset
hedera-data-publisher publish csv ./examples/sample.csv --topic 0.0.1234

# Verify the latest published snapshot
hedera-data-publisher verify --dataset-id <datasetId> --topic 0.0.1234

# List dataset history
hedera-data-publisher history --dataset-id <datasetId> --topic 0.0.1234
```
