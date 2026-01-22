# hedera-data-publisher

## What this project does

hedera-data-publisher is a TypeScript library and CLI that publishes dataset provenance to Hedera Consensus Service (HCS) without putting raw data on-chain. It ingests CSV files or Postgres query results, creates a deterministic snapshot, computes verifiable hashes, and submits compact metadata to an HCS topic.

## Key features

- CSV and SQL ingestion with streaming (no full dataset in memory)
- SHA-256 dataset hash and schema hash for integrity and reproducibility
- Canonical JSON serialization for deterministic message payloads
- Local snapshot storage with a pluggable storage interface (S3 stub)
- Verification via Hedera Mirror Node REST API
- Typed library API and a CLI for quick usage

## How it works

### CSV flow
1. Stream the CSV file and compute a SHA-256 hash of the raw bytes.
2. Infer a schema from the first N rows (default 200).
3. Store a snapshot locally or keep the original file reference.
4. Publish a DATASET_PUBLISHED message to HCS with hashes and metadata.

### SQL flow (Postgres)
1. Stream query results to a CSV snapshot file.
2. Compute the SHA-256 hash while writing the snapshot.
3. Infer schema from Postgres field metadata and sampled rows.
4. Store the snapshot and publish provenance to HCS.

### Verification flow
1. Fetch topic messages from a Hedera Mirror Node.
2. Locate the matching datasetId and version (latest if omitted).
3. Download or read the snapshot referenced by storageRef.
4. Recompute the hash and compare with the on-chain metadata.

## HCS message schema (MVP)

Each publication is a JSON message with a stable key order and versioned schema:

- v: 1
- event: DATASET_PUBLISHED
- datasetId: UUID v4
- version: ISO timestamp
- source: { type: CSV|SQL, name?, queryHash?, db? }
- hash: { algo: SHA-256, value }
- schemaHash: SHA-256 of canonicalized schema JSON
- storageRef: file:// or s3:// (future)
- rows, columns
- publisher: operator account ID
- ts: unix seconds

## Storage

- local (default): writes to .hedera-data-publisher/snapshots/<datasetId>/<version>.csv
- none: uses the original file path as storageRef
- s3: stubbed provider for future implementation

## CLI commands

- init: create or update config (and optionally create a topic)
- publish csv: publish a CSV dataset
- publish sql: publish a dataset from Postgres
- verify: verify a published snapshot
- history: list versions for a dataset

## Library API

- publishCSV(filePath, opts)
- publishSQL(input, opts)
- verifyPublishedSnapshot(input, opts)
- listDatasetHistory(input, opts)

## Security and privacy

- Raw dataset bytes are never posted on-chain.
- Only hashes and metadata are published to Hedera.
- Operator keys should be provided via environment variables.
