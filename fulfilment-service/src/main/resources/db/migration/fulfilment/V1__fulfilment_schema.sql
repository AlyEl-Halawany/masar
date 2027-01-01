-- Stock the fulfilment service is allowed to promise.
CREATE TABLE inventory (
    sku        VARCHAR(64) PRIMARY KEY,
    available  INTEGER     NOT NULL CHECK (available >= 0)
);

-- Idempotency ledger: one row per event this service has acted on.
CREATE TABLE processed_events (
    event_id      VARCHAR(64) PRIMARY KEY,
    processed_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE fulfilments (
    order_id      UUID           PRIMARY KEY,
    event_id      VARCHAR(64)    NOT NULL,
    customer_id   UUID           NOT NULL,
    total_amount  NUMERIC(12, 2) NOT NULL,
    status        VARCHAR(32)    NOT NULL,
    fulfilled_at  TIMESTAMPTZ    NOT NULL
);

CREATE INDEX idx_fulfilments_fulfilled_at ON fulfilments (fulfilled_at DESC);

-- Records the consumer gave up on, so they can be inspected and replayed from the API.
CREATE TABLE dead_letters (
    id              BIGSERIAL     PRIMARY KEY,
    original_topic  VARCHAR(128)  NOT NULL,
    partition_no    INTEGER       NOT NULL,
    record_offset   BIGINT        NOT NULL,
    message_key     VARCHAR(128),
    payload         TEXT          NOT NULL,
    error           TEXT,
    failed_at       TIMESTAMPTZ   NOT NULL,
    replayed_at     TIMESTAMPTZ
);

CREATE INDEX idx_dead_letters_failed_at ON dead_letters (failed_at DESC);
