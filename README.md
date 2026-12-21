# data-inventory

[![CI](https://github.com/S3Stellar/data-inventory/actions/workflows/ci.yml/badge.svg)](https://github.com/S3Stellar/data-inventory/actions/workflows/ci.yml) ![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)

An event-driven **sensitive-data inventory** built on **NestJS, TypeORM (PostgreSQL) and Kafka**. Point it at content such as a file share, exported files or documents, and it builds a queryable map of **where personal data lives** and how sensitive each item is. Classification is done by [pii-scan](https://github.com/S3Stellar/pii-scan): Luhn, IBAN and Israeli ID check-digit validation, with masking by default.

The interesting part is the plumbing: a **transactional outbox**, **idempotent consumers**, **retries with a dead-letter topic**, **TypeORM migrations** and **end-to-end tests against real PostgreSQL and Kafka**. These patterns keep an at-least-once pipeline correct.

```text
$ npm run scan-dir -- ./examples/sample-share --source demo
submitted 5 files (5 new or changed, 0 unchanged), skipped 0

$ curl -s 'localhost:3000/assets?limit=10'
high    finance/q4-refunds.csv           {"email":2,"credit_card":2}   ["**** **** **** 1111","****-****-****-0004",...]
high    finance/payout-instructions.txt  {"iban":1}                    ["**** **** **** **** **54 32"]
low     hr/new-hires.csv                 {"phone":1,"israeli_id":1}    ["*****6782","***-***-4567"]
low     eng/app.log                      {"ipv4":1}                    ["10.20.30.*"]
none    eng/runbook.md                   {}                            []
```

## Architecture

```mermaid
flowchart LR
  C[Client / scan-dir CLI] -->|POST /assets| API[NestJS API]
  API -->|one transaction| DB[(PostgreSQL<br/>data_assets + outbox_events)]
  R[Outbox relay<br/>FOR UPDATE SKIP LOCKED] -->|poll| DB
  R -->|asset.discovered| K[(Kafka)]
  K --> W[Classifier consumer group]
  W -->|POST /v1/scan| P[pii-scan]
  W -->|one transaction:<br/>ledger + asset + outbox| DB
  R -->|asset.classified / asset.discovered.dlq| K
```

1. **Discover.** `POST /assets` upserts the asset by `(source, uri)` and, *in the same transaction*, writes an `asset.discovered` row to `outbox_events`. Identical content (same SHA-256) is recognised and not re-queued, so re-scanning a share is cheap.
2. **Relay.** A poller claims unpublished outbox rows with `SELECT … FOR UPDATE SKIP LOCKED`, publishes them with an idempotent producer (keyed by asset id, so one asset's events stay ordered on one partition), and marks them published. Any number of replicas can run it.
3. **Classify.** A consumer group reads `asset.discovered`, calls pii-scan and writes the result. The **idempotency-ledger insert** (`INSERT … ON CONFLICT DO NOTHING RETURNING`), **the asset update** and **the `asset.classified` outbox event** all commit in one transaction. A redelivered message either finds its ledger row or loses the insert race, and its side effects are skipped.
4. **Fail safely.** Transient errors are retried with exponential backoff and heartbeats. After `CONSUMER_MAX_ATTEMPTS`, or on a permanent 4xx, the asset is marked `failed` and a dead-letter event is enqueued *in the same transaction*, so one poison message never blocks its partition and the DLQ can't drift from the database.
5. **Query.** `GET /assets` filters by sensitivity, status, source or finding type (a JSONB key lookup), sorted most-sensitive first. `GET /assets/stats` gives the overview. Raw values are never stored, only counts and up to 5 masked samples.

### Guarantees and trade-offs

| Concern | Approach |
|---|---|
| Dual write (DB + Kafka) | Transactional outbox; the relay is at-least-once |
| Duplicate delivery | Idempotency ledger keyed by `(consumer, event-id)` in the business transaction, giving effectively-once side effects |
| Out-of-order or stale events | Events carry the `contentHash`; a consumer ignores events whose hash no longer matches the asset |
| Concurrent submissions | Row lock on the natural key plus `ON CONFLICT DO NOTHING` on first insert |
| Poison messages | Bounded retries, then DLQ (`asset.discovered.dlq`) with error and attempt count |
| Schema changes | TypeORM migrations (`synchronize: false`); a Kubernetes Job runs them before rollout |
| Scale-out | Partitions keyed by asset id. Classifier replicas scale on consumer lag with KEDA (`deploy/k8s`), up to the partition count |

**What I'd change in production:**
- Send object references (an S3 or Graph item id), not content, through Kafka.
- Replace the polling relay with CDC (Debezium) on the outbox table.
- Add a schema registry, and expose the outbox backlog and consumer lag as Prometheus metrics.

## Run it

```bash
docker compose up -d --build            # PostgreSQL, Kafka (KRaft), pii-scan (built from GitHub), inventory
npm ci && npm run build
npm run scan-dir -- ./examples/sample-share --source demo
curl -s 'localhost:3000/assets?sensitivity=high' | jq
curl -s localhost:3000/assets/stats | jq
```

On Windows, set `COMPOSE_BAKE=false` if Compose fails to build the Git URL context. To run the service outside Docker, start only `postgres kafka pii-scan` and use `KAFKA_BROKERS=localhost:29092 npm start`.

### API

| Method | Path | |
|---|---|---|
| POST | `/assets` | `{source, uri, content}` → `202 {id, status, queued}` |
| POST | `/assets/batch` | `{assets: [...]}` (up to 500) |
| GET | `/assets` | `?sensitivity=high&status=&source=&type=credit_card&limit=&offset=` |
| GET | `/assets/stats` | counts by sensitivity, status and finding type |
| GET | `/assets/:id` | one asset with masked samples |
| GET | `/health/live`, `/health/ready` | readiness checks the DB and Kafka and reports the outbox backlog |

The main settings are `DATABASE_URL`, `KAFKA_BROKERS`, `PII_SCAN_URL`, `KAFKA_PARTITIONS`, `CONSUMER_MAX_ATTEMPTS`, `CONSUMER_ENABLED` (run the API and classifier as separate deployments), `MIGRATIONS_RUN` and `MAX_CONTENT_BYTES`. See `src/config/configuration.ts`.

## Tests

```bash
npm test          # unit: sensitivity rules, HTTP client retry/backoff (no Docker)
npm run test:e2e  # Testcontainers: real PostgreSQL 16 + Kafka; full flow, duplicate delivery, DLQ, re-scan
```

CI (GitHub Actions) runs the typecheck, unit tests with coverage and the e2e suite. It then brings up the full Docker Compose stack, scans the sample share and asserts on the resulting inventory.

## Stack

NestJS 11 · TypeORM 0.3 · PostgreSQL 16 (JSONB, partial indexes) · Kafka (kafkajs, idempotent producer, consumer groups) · Jest and Testcontainers · Docker Compose · Kubernetes and KEDA

## License

MIT
