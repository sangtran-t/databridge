# Databridge

**Fintech Audit & Reconciliation Search** — an immutable financial transaction audit trail with multi-condition Elasticsearch search and automatic reconciliation between PostgreSQL and Elasticsearch.

---

## Tech Stack

| Component        | Version                      |
| ---------------- | ---------------------------- |
| Go               | 1.26.4                       |
| PostgreSQL       | 17                           |
| Apache Kafka     | 4.3.1 (KRaft — no ZooKeeper) |
| Debezium Connect | 3.5                          |
| Elasticsearch    | 8.19.17                      |

---

## Architecture

```
┌─ cmd/api  (Gin HTTP server) ──────────────────────────────────┐
│  POST /api/v1/transactions        → Postgres + outbox (1 tx)  │
│  GET  /api/v1/transactions/:id    → Postgres                   │
│  GET  /api/v1/transactions/search → Elasticsearch             │
│  GET  /api/v1/reconciliation/status                           │
│  GET  /api/v1/reconciliation/diffs                            │
│  GET  /health                     → Postgres + ES + slot lag  │
└───────────────────┬───────────────────────────────────────────┘
                    │ pgx pool
                    ▼
┌─ PostgreSQL 17 ──────────────────────────────────────────────┐
│  transactions        (source of truth)                        │
│  outbox              (INSERT-only, CDC source, partitioned)   │
│  indexer_dlq         (failed ES index events)                 │
│  reconciliation_runs (reconciliation history)                 │
└───────────────────┬──────────────────────────────────────────┘
                    │ WAL (pgoutput)
                    ▼
┌─ Debezium 3.5 (Kafka Connect) ───────────────────────────────┐
│  Outbox Event Router → topic: databridge.transaction.events  │
└───────────────────┬──────────────────────────────────────────┘
                    │
          ┌─────────┴──────────┐
          ▼                    ▼
┌── IndexerWorker ───┐  ┌── ReconcilerWorker ─────────────────┐
│  Kafka → ES upsert │  │  5-minute ticker                     │
│  3 retries, DLQ    │  │  Count check + sample diff           │
└────────┬───────────┘  └─────────────────────────────────────┘
         ▼
┌─ Elasticsearch 8.19.17 ──────────────────────────────────────┐
│  Index: transactions  (strict dynamic mapping)                │
└──────────────────────────────────────────────────────────────┘
```

## Quick Start

### Prerequisites

- Docker + Docker Compose
- Go 1.26+
- `jq` (used by setup script)

### 1. Configure environment

```bash
cp .env.example .env
```

### 2. Run full setup

```bash
make setup
```

This script will:

1. Start Postgres, Kafka, Debezium Connect, Elasticsearch, Kibana, and Kafka UI
2. Run database migrations
3. Create the Debezium replication user
4. Create the Elasticsearch index with explicit field mappings
5. Import 100k rows from PaySim CSV (if the file exists)
6. Register the Debezium connector
7. Verify the connector is in RUNNING state

### 3. Start API and Worker

```bash
docker compose up api worker
```

Or run locally (requires infrastructure to be running):

```bash
# Terminal 1
make run-api

# Terminal 2
make run-worker
```

### 4. Live Monitoring & Testing UIs

The system includes pre-configured visual dashboards and interactive clients:

| Service UI     | URL                                        | Description                                                             |
| -------------- | ------------------------------------------ | ----------------------------------------------------------------------- |
| **Swagger UI** | `http://localhost:8080/swagger/index.html` | Interactive API documentation (tests endpoints live)                    |
| **Kafka UI**   | `http://localhost:8085`                    | Monitor Kafka topics, consumer groups, offsets, and Debezium connectors |
| **Kibana**     | `http://localhost:5601`                    | Official Elasticsearch interface to query indices and inspect mappings  |

---

## API Reference

### POST /api/v1/transactions

Create a new transaction (writes atomically to `transactions` + `outbox`).

```bash
curl -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "sender_id":   "C1234567890",
    "receiver_id": "M1234567890",
    "amount":      "9839.64",
    "currency":    "USD",
    "tx_type":     "PAYMENT",
    "metadata": {
      "old_balance_sender": 170136.0,
      "new_balance_sender": 160296.36
    }
  }'
```

**Response 201:**

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "reference_code": "TXN-550e8400",
  "sender_id": "C1234567890",
  ...
}
```

**Response 422:** Validation errors.

---

### GET /api/v1/transactions/:id

Fetch a single transaction from PostgreSQL by UUID.

```bash
curl http://localhost:8080/api/v1/transactions/550e8400-e29b-41d4-a716-446655440000
```

---

### GET /api/v1/transactions/search

Full-text and faceted search against Elasticsearch.

```bash
# Filter by sender + amount range
curl 'http://localhost:8080/api/v1/transactions/search?sender_id=C1234567890&min_amount=1000&max_amount=50000'

# Full-text search across sender_id, receiver_id, reference_code
curl 'http://localhost:8080/api/v1/transactions/search?q=C1234567890'

# Fraud transactions only
curl 'http://localhost:8080/api/v1/transactions/search?is_fraud=true&tx_type=TRANSFER'
```

#### Query Parameters

| Parameter     | Type     | Description                                                    |
| ------------- | -------- | -------------------------------------------------------------- |
| `q`           | string   | Full-text search across sender_id, receiver_id, reference_code |
| `sender_id`   | string   | Exact match on sender                                          |
| `receiver_id` | string   | Exact match on receiver                                        |
| `tx_type`     | string   | `CASH_IN` \| `CASH_OUT` \| `DEBIT` \| `PAYMENT` \| `TRANSFER`  |
| `status`      | string   | `pending` \| `completed` \| `failed` \| `reversed`             |
| `min_amount`  | float    | Minimum transaction amount                                     |
| `max_amount`  | float    | Maximum transaction amount                                     |
| `from`        | ISO 8601 | Start of date range (e.g. `2026-01-01T00:00:00Z`)              |
| `to`          | ISO 8601 | End of date range                                              |
| `is_fraud`    | bool     | Filter by fraud label                                          |
| `page`        | int      | Page number (default: 1)                                       |
| `page_size`   | int      | Results per page (default: 20, max: 100)                       |

**Response 200:**

```json
{
  "total":     6362620,
  "page":      1,
  "page_size": 20,
  "took_ms":   45,
  "results":   [ ... ]
}
```

---

### GET /api/v1/reconciliation/status

Returns the most recent reconciliation run.

```bash
curl http://localhost:8080/api/v1/reconciliation/status
```

**Response 200:**

```json
{
  "last_run_at": "2026-07-01T10:00:00Z",
  "postgres_count": 6362620,
  "es_count": 6362615,
  "diff": 5,
  "status": "drift_detected",
  "next_run_in_secs": 180
}
```

---

### GET /api/v1/reconciliation/diffs

Returns sample diffs from the most recent `drift_detected` run.

```bash
curl 'http://localhost:8080/api/v1/reconciliation/diffs?limit=50'
```

**Response 200:**

```json
{
  "diffs": [{ "tx_id": "uuid", "source": "postgres_only" }]
}
```

---

### GET /health

Health check for Postgres, Elasticsearch, and replication slot WAL lag.

```bash
curl http://localhost:8080/health
```

**Response 200 (healthy):**

```json
{
  "status": "ok",
  "checks": {
    "postgres": "ok",
    "elasticsearch": "ok",
    "replication_slot": { "status": "ok", "lag": "0 bytes" }
  }
}
```

**Response 503:** Returned if any critical check fails.

---

## PaySim Dataset & High-Traffic Simulation

Download the PaySim financial dataset from Kaggle: https://www.kaggle.com/datasets/ealaxi/paysim1
Place the CSV file `PS_20174392719_1491204439457_log.csv` (~470 MB, 6.3M rows) in the `data/` directory.

### Running the Importer

You can run the importer using the following `Makefile` targets:

```bash
make import-paysim-small   # Import 10k rows (quick smoke test)
make import-paysim         # Import the full 6.3M rows dataset
```

### High-Traffic Simulation & Stress Testing

The importer streams rows from the CSV, parsing and inserting each transaction along with its transactional outbox event into PostgreSQL. To simulate load and test the pipeline:

1. **Adjust Batch Size:** Modify `--batch-size` (default `500`) to increase database write throughput.
2. **Backlog & Catch-Up Test:**
   - Stop the worker process:
     ```bash
     docker compose stop worker
     ```
   - Run the importer to generate a massive backlog of events in the outbox table and Kafka topic:
     ```bash
     make import-paysim
     ```
   - Check the outbox connector lag and topic size in the **Kafka UI** (`http://localhost:8085`).
   - Start the worker back up:
     ```bash
     docker compose start worker
     ```
   - Monitor the logs (`docker compose logs -f worker`) to see the indexer catch up, process batches, and verify indexing rate limits.

---

## Development

```bash
make build             # Build all binaries (api, worker, importer)
make test              # Run tests with race detector
make lint              # Run golangci-lint
make check             # go build + go vet
make up                # Start all Docker services
make down              # Stop all services and remove volumes
make migrate           # Run database migrations
```

---

## Design Decisions & Idempotency Guarantees

### Transactional Outbox Pattern

To prevent dual-write failure modes, the transaction record and its CDC event are written atomically to PostgreSQL in a single database transaction (`pgx.Tx`). Debezium reads the WAL (Write-Ahead Log) replication stream and forwards the events to Kafka, guaranteeing that every committed transaction is eventually published.

### Idempotency Guarantee

Kafka and Debezium use **at-least-once delivery** semantics, meaning events can be delivered multiple times under network failures or worker restarts. The system ensures idempotency by:

1. **Elasticsearch Document ID:** The Elasticsearch `_id` is set to the transaction's unique UUID (`domain.Transaction.ID`). Re-indexing or replaying the same event updates the existing document instead of creating a duplicate.
2. **Explicit Index Mapping:** Using `"dynamic": "strict"` prevents structural drift.
3. **Manual Offset Committing:** The Kafka consumer commits offsets manually in batches _only_ after the Elasticsearch index operation succeeds or the message is written to the Dead Letter Queue (DLQ), ensuring no messages are lost.

### Dead Letter Queue (DLQ) in PostgreSQL

Unprocessable or permanently failed events (e.g. Elasticsearch timeout after 3 retries) are recorded in the `indexer_dlq` Postgres table. This keeps failed records queryable and manageable through standard SQL tools without adding Kafka-level topic overhead.

### Kafka 4.3.1 (KRaft Mode)

This project uses KRaft mode exclusively, aligning with Kafka 4.x which removes Zookeeper support entirely. All controller and broker configurations run under a single container configuration.
