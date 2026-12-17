-- Idempotent DDL, applied by `python -m hub.db migrate`.

-- Raw inbound record as received (audit / replay): webhooks, and items read by the pollers.
-- Written in the same transaction as the outbox row.
CREATE TABLE IF NOT EXISTS inbound_webhooks (
    event_id        uuid PRIMARY KEY,
    source          text        NOT NULL,
    idempotency_key text        NOT NULL,
    headers         jsonb       NOT NULL,
    body            jsonb       NOT NULL,
    received_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source, idempotency_key)
);

-- Transactional outbox: normalized events waiting to be published to Kafka.
CREATE TABLE IF NOT EXISTS outbox (
    event_id        uuid PRIMARY KEY,
    source          text        NOT NULL,
    idempotency_key text        NOT NULL,
    kafka_key       text        NOT NULL,
    payload         jsonb       NOT NULL,          -- the event envelope
    trace_headers   jsonb       NOT NULL DEFAULT '{}'::jsonb,  -- W3C traceparent/tracestate
    created_at      timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz,
    publish_attempts integer    NOT NULL DEFAULT 0,
    UNIQUE (source, idempotency_key)
);

CREATE INDEX IF NOT EXISTS outbox_unpublished_idx
    ON outbox (created_at) WHERE published_at IS NULL;

-- Idempotent receiver (inbox): one row per (consumer, event) that was applied.
CREATE TABLE IF NOT EXISTS processed_events (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- Projection kept by the entity-sync consumer: latest known state per entity.
CREATE TABLE IF NOT EXISTS entity_state (
    source           text        NOT NULL,
    subject          text        NOT NULL,
    last_event_id    uuid        NOT NULL,
    last_type        text        NOT NULL,
    last_occurred_at timestamptz NOT NULL,
    data             jsonb       NOT NULL,
    applied_events   integer     NOT NULL DEFAULT 1,  -- proves exactly-once application
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, subject)
);

-- Poller cursors. Advanced in the same transaction as the outbox rows of the page that was read, so a crash
-- re-reads the page (duplicates are dropped by the unique keys) and never skips one.
CREATE TABLE IF NOT EXISTS poller_checkpoints (
    name       text        PRIMARY KEY,
    cursor     jsonb       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
