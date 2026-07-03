-- 000002_outbox.up.sql

-- IMPORTANT: Do NOT use REPLICA IDENTITY FULL for INSERT-only tables.
-- The DEFAULT identity (primary key) is sufficient for Debezium.
-- FULL would bloat WAL unnecessarily.

CREATE TABLE outbox (
    id             UUID        DEFAULT gen_random_uuid(),
    aggregate_type TEXT        NOT NULL,       -- always 'transaction'
    aggregate_id   UUID        NOT NULL,       -- = transactions.id
    event_type     TEXT        NOT NULL,       -- 'TransactionCreated'
    payload        JSONB       NOT NULL,       -- full snapshot of the transaction
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

-- Create a default partition to receive data before daily partitions are set up.
-- In production, create daily partitions and DROP old ones instead of DELETE.
CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;

-- Publication scoped to the outbox table only — do not expose the entire DB to Debezium.
CREATE PUBLICATION databridge_outbox_pub FOR TABLE ONLY outbox;
