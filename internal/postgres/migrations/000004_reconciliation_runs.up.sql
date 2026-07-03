-- 000004_reconciliation_runs.up.sql

CREATE TABLE reconciliation_runs (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,
    postgres_count   BIGINT      NOT NULL DEFAULT 0,
    es_count         BIGINT      NOT NULL DEFAULT 0,
    diff_count       INT         NOT NULL DEFAULT 0,
    status           TEXT        NOT NULL DEFAULT 'running',
    -- 'running' | 'in_sync' | 'drift_detected' | 'error'
    sample_diffs     JSONB,
    error_message    TEXT
);
