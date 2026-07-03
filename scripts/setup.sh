#!/usr/bin/env bash
# scripts/setup.sh — run once to set up the full project environment
set -euo pipefail

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${PROJECT_ROOT}"

# 1. Start infrastructure (api and worker are built and started separately)
log "Starting infrastructure services..."
docker compose up -d postgres kafka kafka-connect elasticsearch kibana kafka-ui

# 2. Wait for Postgres
log "Waiting for Postgres..."
until docker compose exec postgres \
    pg_isready -U databridge -d databridge > /dev/null 2>&1; do
    sleep 2
done
log "Postgres is ready."

# 3. Run database migrations via the API binary
log "Running migrations..."
DB_DSN=postgres://databridge:databridge_secret@localhost:5432/databridge?sslmode=disable \
    go run cmd/api/main.go --migrate-only

# 4. Create the Debezium replication user
log "Creating Debezium replication user..."
docker compose exec postgres psql -U databridge -d databridge -c "
  DO \$\$
  BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'debezium') THEN
      CREATE ROLE debezium WITH REPLICATION LOGIN PASSWORD 'debezium_secret';
    END IF;
  END
  \$\$;
  GRANT SELECT ON outbox TO debezium;
"

# 5. Wait for Elasticsearch
log "Waiting for Elasticsearch..."
until curl -sf 'http://localhost:9200/_cluster/health?wait_for_status=yellow' > /dev/null; do
    sleep 3
done
log "Elasticsearch is ready."

# 6. Create the Elasticsearch index with explicit mapping.
# IMPORTANT: The index must be created BEFORE any data is indexed so that
# all field types (e.g. 'amount' as double) are set correctly from the start.
log "Creating Elasticsearch index..."
curl -sf -X DELETE "http://localhost:9200/transactions" > /dev/null 2>&1 || true
curl -sf -X PUT "http://localhost:9200/transactions" \
    -H "Content-Type: application/json" \
    -d @infra/elasticsearch/mapping.json | jq .

# 7. Import PaySim data (100k rows for quick local testing)
if [[ -f "data/PS_20174392719_1491204439457_log.csv" ]]; then
    log "Importing PaySim data (100k rows)..."
    DB_DSN=postgres://databridge:databridge_secret@localhost:5432/databridge?sslmode=disable \
        go run cmd/importer/main.go \
            --file data/PS_20174392719_1491204439457_log.csv \
            --limit 100000 \
            --batch-size 500
else
    log "WARNING: PaySim CSV not found at data/PS_20174392719_1491204439457_log.csv"
    log "         Skipping import. Download from https://www.kaggle.com/datasets/ealaxi/paysim1"
    log "         Then run: make import-paysim"
fi

# 8. Wait for Kafka Connect
log "Waiting for Kafka Connect..."
until curl -sf http://localhost:8083/connectors > /dev/null; do
    sleep 3
done
log "Kafka Connect is ready."

# 9. Register the Debezium connector
log "Registering Debezium connector..."
curl -sf -X POST http://localhost:8083/connectors \
    -H "Content-Type: application/json" \
    -d @infra/debezium/connector.json | jq .

# 10. Verify the connector is running
log "Verifying connector status..."
sleep 5
STATUS=$(curl -sf http://localhost:8083/connectors/databridge-outbox-connector/status | jq -r '.connector.state')
if [[ "${STATUS}" != "RUNNING" ]]; then
    echo "ERROR: Connector status is '${STATUS}', expected RUNNING"
    curl -sf http://localhost:8083/connectors/databridge-outbox-connector/status | jq .
    exit 1
fi
log "Connector is RUNNING."

# 11. Check replication slot lag
log "Checking replication slot..."
docker compose exec postgres psql -U databridge -d databridge -c "
  SELECT slot_name, active,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag
  FROM pg_replication_slots
  WHERE slot_name = 'databridge_outbox_slot';
"

log "Setup complete!"
log "Run: docker compose up api worker"
