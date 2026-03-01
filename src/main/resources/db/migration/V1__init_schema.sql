CREATE TABLE activation_order (
    id UUID PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL,
    msisdn VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE outbox_event (
    id UUID PRIMARY KEY,
    aggregate_type VARCHAR(128) NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(128) NOT NULL,
    payload_json TEXT NOT NULL,
    status VARCHAR(32) NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    sent_at TIMESTAMPTZ NULL
);

CREATE TABLE idempotency_key (
    key VARCHAR(128) PRIMARY KEY,
    activation_order_id UUID NULL REFERENCES activation_order(id),
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_outbox_event_dispatch
    ON outbox_event (status, next_attempt_at, created_at);

CREATE INDEX idx_outbox_event_aggregate
    ON outbox_event (aggregate_type, aggregate_id);
