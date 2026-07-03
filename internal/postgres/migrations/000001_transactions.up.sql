-- 000001_transactions.up.sql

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
    id             UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
    reference_code TEXT           NOT NULL UNIQUE,
    sender_id      TEXT           NOT NULL,
    receiver_id    TEXT           NOT NULL,
    amount         NUMERIC(20, 4) NOT NULL CHECK (amount >= 0),
    currency       CHAR(3)        NOT NULL DEFAULT 'USD',
    tx_type        tx_type        NOT NULL,
    status         tx_status      NOT NULL DEFAULT 'completed',
    metadata       JSONB          NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX idx_tx_sender   ON transactions (sender_id,   created_at DESC);
CREATE INDEX idx_tx_receiver ON transactions (receiver_id, created_at DESC);
CREATE INDEX idx_tx_status   ON transactions (status,      created_at DESC);
CREATE INDEX idx_tx_type     ON transactions (tx_type,     created_at DESC);
CREATE INDEX idx_tx_created  ON transactions (created_at DESC);
CREATE INDEX idx_tx_ref      ON transactions (reference_code);
