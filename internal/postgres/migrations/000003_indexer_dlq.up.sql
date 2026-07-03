-- 000003_indexer_dlq.up.sql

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
