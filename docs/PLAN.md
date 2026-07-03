# Fintech Audit & Reconciliation Search — Master Plan

This master plan document defines the architecture, directory structure, configurations, and core designs of the `databridge` project.

---

## 1. Overview

**Project Name**: `databridge`

**System Context**: A financial transaction processing system requiring:

1. **Immutable Audit Trail:** All transaction details are persisted with no update or delete capabilities.
2. **High-Performance Faceted Search:** Compliance and support operators must be able to search transactions in under 200 milliseconds by sender, receiver, amount range, transaction type, date range, or free-text metadata.
3. **Automated Reconciliation:** A background process detects eventual consistency drift between PostgreSQL (source of truth) and Elasticsearch (search index).

**Dataset**: The PaySim mobile money dataset (available publicly on Kaggle), which contains ~6.3 million transaction rows (~470MB CSV).

- Dataset URL: https://www.kaggle.com/datasets/ealaxi/paysim1
- CSV Filename: `PS_20174392719_1491204439457_log.csv`

The PaySim CSV headers are mapped directly to fields in our domain model:

| PaySim Column  | Databridge Field              | Description / Notes                             |
| -------------- | ----------------------------- | ----------------------------------------------- |
| step           | metadata.step                 | Hour offset inside the simulation               |
| type           | tx_type                       | CASH_IN / CASH_OUT / DEBIT / PAYMENT / TRANSFER |
| amount         | amount                        | Transaction amount                              |
| nameOrig       | sender_id                     | Source account ID                               |
| nameDest       | receiver_id                   | Destination account ID                          |
| oldbalanceOrg  | metadata.old_balance_sender   | Source balance before transaction               |
| newbalanceOrig | metadata.new_balance_sender   | Source balance after transaction                |
| oldbalanceDest | metadata.old_balance_receiver | Destination balance before transaction          |
| newbalanceDest | metadata.new_balance_receiver | Destination balance after transaction           |
| isFraud        | metadata.is_fraud             | Fraud flag (useful for testing search filters)  |
| isFlaggedFraud | metadata.is_flagged           | Internal warning flag                           |

**Go Importer**: Reads the CSV row-by-row via stream, inserting each record atomically (transaction + outbox event) to PostgreSQL in a single database transaction. Data must run through this pipeline rather than being written to Elasticsearch directly, ensuring the CDC pipeline is fully tested.

---

## 2. Tech Stack

| Component        | Image / Package                                         | Version                          |
| ---------------- | ------------------------------------------------------- | -------------------------------- |
| Go               | `golang:1.26.4-alpine`                                  | **1.26.4**                       |
| PostgreSQL       | `postgres:17-alpine`                                    | 17                               |
| Apache Kafka     | `apache/kafka:4.3.1`                                    | **4.3.1** (KRaft - No ZooKeeper) |
| Debezium Connect | `quay.io/debezium/connect:3.5`                          | **3.5**                          |
| Elasticsearch    | `docker.elastic.co/elasticsearch/elasticsearch:8.19.17` | **8.19.17**                      |
| Kibana           | `docker.elastic.co/kibana/kibana:8.19.17`               | **8.19.17**                      |
| Kafka UI         | `provectuslabs/kafka-ui:v0.7.2`                         | v0.7.2                           |
| Gin              | `github.com/gin-gonic/gin`                              | v1.12.0                          |
| ES Go Client     | `github.com/elastic/go-elasticsearch/v8`                | v8.19.6                          |
| Kafka Go Client  | `github.com/twmb/franz-go`                              | v1.21.5                          |
| DB Driver        | `github.com/jackc/pgx/v5`                               | v5.10.0                          |
| Migrations       | `github.com/golang-migrate/migrate/v4`                  | v4.19.1                          |

### Package Selection Rationales

- **`pgx/v5` over `lib/pq`**: `pgx` is the modern, native Go PostgreSQL driver that supports connection pooling natively. `lib/pq` is in maintenance mode.
- **`franz-go` over `sarama`**: `franz-go` offers significantly better performance, cleaner APIs, active maintenance, and full support for the Kafka 4.x protocol.
- **Elasticsearch 8.19.17 over 9.x**: The Go client library v8 is more mature and stable than v9 (v9 introduces a new typed API with limited production usage). The 8.x line remains supported under maintenance terms until 2027.
- **Kafka 4.3.1**: The latest stable version. **ZooKeeper is completely removed from Kafka 4.0+**, making KRaft the only execution mode.

---

## 3. Architecture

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

---

## 4. Directory Structure

```
databridge/
├── cmd/
│   ├── api/main.go          # HTTP server entrypoint
│   ├── worker/main.go       # Indexer + Reconciler entrypoint
│   └── importer/main.go     # PaySim CSV importer
├── internal/
│   ├── config/              # Environment config loader
│   ├── domain/              # Transaction, TxType, ESDocument, ...
│   ├── postgres/            # pgx pool + embedded migrations
│   │   └── migrations/      # golang-migrate SQL scripts
│   ├── repository/          # Transaction + Outbox repositories
│   ├── outbox/              # Transactional outbox writer
│   ├── elasticsearch/       # ES client + index operations
│   ├── search/              # Elasticsearch query builder
│   ├── kafka/               # franz-go consumer + event types
│   ├── indexer/             # Kafka → ES worker + DLQ
│   ├── reconciler/          # Count check + diff worker
│   └── handler/             # Gin HTTP handlers
├── infra/
│   ├── debezium/connector.json
│   └── elasticsearch/mapping.json
├── scripts/
│   └── setup.sh             # One-shot full environment setup
├── docker-compose.yml       # Root infrastructure orchestration
├── Makefile
├── .env.example
└── README.md
```

---

## 5. PostgreSQL Schema

### 5.1 transactions

```sql
CREATE TYPE tx_type AS ENUM (
    'CASH_IN',
    'CASH_OUT',
    'DEBIT',
    'PAYMENT',
    'TRANSFER'
);

CREATE TYPE tx_status AS ENUM (
    'pending',
    'completed',
    'failed',
    'reversed'
);

CREATE TABLE transactions (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    reference_code TEXT        NOT NULL UNIQUE,
    sender_id      TEXT        NOT NULL,
    receiver_id    TEXT        NOT NULL,
    amount         NUMERIC(20, 4) NOT NULL CHECK (amount >= 0),
    currency       CHAR(3)     NOT NULL DEFAULT 'USD',
    tx_type        tx_type     NOT NULL,
    status         tx_status   NOT NULL DEFAULT 'completed',
    metadata       JSONB       NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_tx_sender     ON transactions (sender_id,   created_at DESC);
CREATE INDEX idx_tx_receiver   ON transactions (receiver_id, created_at DESC);
CREATE INDEX idx_tx_status     ON transactions (status,      created_at DESC);
CREATE INDEX idx_tx_type       ON transactions (tx_type,     created_at DESC);
CREATE INDEX idx_tx_created    ON transactions (created_at DESC);
CREATE INDEX idx_tx_ref        ON transactions (reference_code);
```

### 5.2 outbox

```sql
CREATE TABLE outbox (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type TEXT        NOT NULL,       -- always 'transaction'
    aggregate_id   UUID        NOT NULL,       -- matches transactions.id
    event_type     TEXT        NOT NULL,       -- 'TransactionCreated'
    payload        JSONB       NOT NULL,       -- full transaction snapshot JSON
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
) PARTITION BY RANGE (created_at);

CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;

-- Dedicated publication for logical replication of outbox events only
CREATE PUBLICATION databridge_outbox_pub FOR TABLE ONLY outbox;
```

### 5.3 indexer_dlq

```sql
CREATE TABLE indexer_dlq (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    kafka_topic   TEXT        NOT NULL,
    kafka_offset  BIGINT      NOT NULL,
    payload       JSONB       NOT NULL,
    error_message TEXT        NOT NULL,
    retry_count   INT         NOT NULL DEFAULT 0,
    resolved      BOOL        NOT NULL DEFAULT false,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_dlq_unresolved ON indexer_dlq (created_at DESC) WHERE resolved = false;
```

### 5.4 reconciliation_runs

```sql
CREATE TABLE reconciliation_runs (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,
    postgres_count   BIGINT      NOT NULL DEFAULT 0,
    es_count         BIGINT      NOT NULL DEFAULT 0,
    diff_count       INT         NOT NULL DEFAULT 0,
    status           TEXT        NOT NULL DEFAULT 'running', -- running | in_sync | drift_detected | error
    sample_diffs     JSONB,
    error_message    TEXT
);
```

---

## 6. Elasticsearch Index Mapping

```json
{
  "settings": {
    "number_of_shards": 1,
    "number_of_replicas": 0
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "id": { "type": "keyword" },
      "reference_code": { "type": "keyword" },
      "sender_id": { "type": "keyword" },
      "receiver_id": { "type": "keyword" },
      "amount": { "type": "double" },
      "currency": { "type": "keyword" },
      "tx_type": { "type": "keyword" },
      "status": { "type": "keyword" },
      "metadata": {
        "type": "object",
        "properties": {
          "step": { "type": "integer" },
          "old_balance_sender": { "type": "double" },
          "new_balance_sender": { "type": "double" },
          "old_balance_receiver": { "type": "double" },
          "new_balance_receiver": { "type": "double" },
          "is_fraud": { "type": "boolean" },
          "is_flagged": { "type": "boolean" }
        }
      },
      "created_at": { "type": "date" },
      "updated_at": { "type": "date" },
      "indexed_at": { "type": "date" }
    }
  }
}
```

_Note: `"dynamic": "strict"` prevents structural drift by rejecting fields not declared in the schema mapping._

---

## 7. Debezium Connector Config

```json
{
  "name": "databridge-outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "plugin.name": "pgoutput",
    "database.hostname": "${DB_HOST}",
    "database.port": "5432",
    "database.user": "${DEBEZIUM_USER}",
    "database.password": "${DEBEZIUM_PASSWORD}",
    "database.dbname": "databridge",
    "topic.prefix": "databridge",
    "publication.name": "databridge_outbox_pub",
    "slot.name": "databridge_outbox_slot",
    "table.include.list": "public.outbox",
    "transforms": "outbox,unwrap",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.route.by.field": "aggregate_type",
    "transforms.outbox.table.field.event.key": "aggregate_id",
    "transforms.outbox.table.field.event.payload": "payload",
    "transforms.outbox.expand.json.payload": "true",
    "transforms.outbox.route.topic.replacement": "databridge.${routedByValue}.events",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,ts_ms",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",
    "heartbeat.interval.ms": "10000",
    "slot.max.retries": "5",
    "slot.retry.delay.ms": "10000",
    "snapshot.mode": "initial"
  }
}
```

---

## 8. Docker Compose Orchestration

The `docker-compose.yml` file is situated in the project root to configure local development infrastructure (Postgres, Kafka under KRaft mode, Kafka Connect, Elasticsearch, Kibana, Kafka UI, and application API/Worker services).

---

## 9. API Endpoints

### 9.1 Transaction Management

- **POST** `/api/v1/transactions`
  Atomic insert into transactions and outbox table in one SQL transaction.
- **GET** `/api/v1/transactions/:id`
  Fetch direct from Postgres source of truth.

### 9.2 Search

- **GET** `/api/v1/transactions/search`
  Faceted full-text search against Elasticsearch indexes.

### 9.3 Reconciliation

- **GET** `/api/v1/reconciliation/status`
  Latest run statistics indicating data drift.
- **GET** `/api/v1/reconciliation/diffs`
  Retreive detailed discrepancies.

### 9.4 Health

- **GET** `/health`
  Health check reporting connection state of Postgres, Elasticsearch, and replication slot WAL lag.

---

## 10. Indexer Worker Design

The indexer consumer flow runs inside the worker process:

1. Connects to Kafka topic `databridge.transaction.events` via `franz-go`.
2. Polls messages:
   ```go
   for {
       fetches := w.consumer.PollFetches(ctx)
       if ctx.Err() != nil {
           w.consumer.Close()
           return nil
       }
       // Process fetches...
   }
   ```
3. Parses JSON and validates structure, parsing values with `strconv.ParseFloat`.
4. Indices document in Elasticsearch mapping `_id` to transaction UUID (guaranteeing idempotency).
5. Commits offset manually after index success or successful Dead Letter Queue (DLQ) write.

---

## 11. Reconciliation Worker Design

Executes periodically on a 5-minute ticker:

1. Performs count check: comparing `SELECT COUNT(*)` from PostgreSQL against total hits from Elasticsearch index.
2. If count matches, records run state as `in_sync`.
3. If counts differ, fetches the 1000 latest transaction IDs from Postgres.
4. Executes `_mget` query in Elasticsearch for the IDs.
5. Identifies missing records and writes drift results to `reconciliation_runs`.

---

## 12. Importer Design

The PaySim importer parses the Kaggle dataset in streams. It processes the CSV in batches of `500` transactions. For each transaction, it writes both the transaction state and the corresponding CDC outbox row in a single Postgres transaction block, ensuring eventual indexing via Debezium.

---

## 13. Makefile Commands

- `make setup`: Execute full infrastructure setup and indices configuration.
- `make build`: Compile API, worker, and importer Go binaries.
- `make up` / `make down`: Control local orchestration.
- `make swagger`: Regenerate general Swagger schemas.
