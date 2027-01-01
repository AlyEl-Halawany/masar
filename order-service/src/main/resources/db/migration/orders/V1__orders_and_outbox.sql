CREATE TABLE orders (
    id            UUID           PRIMARY KEY,
    customer_id   UUID           NOT NULL,
    status        VARCHAR(32)    NOT NULL,
    total_amount  NUMERIC(12, 2) NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL
);

CREATE TABLE order_lines (
    id          BIGSERIAL      PRIMARY KEY,
    order_id    UUID           NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    sku         VARCHAR(64)    NOT NULL,
    quantity    INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0)
);

CREATE INDEX idx_order_lines_order_id ON order_lines (order_id);
CREATE INDEX idx_orders_created_at ON orders (created_at DESC);

-- The transactional outbox. Rows are inserted in the same transaction as the order they describe
-- and removed from the "pending" set only once the broker has acknowledged them.
CREATE TABLE outbox (
    id             BIGSERIAL     PRIMARY KEY,
    aggregate_type VARCHAR(64)   NOT NULL,
    aggregate_id   VARCHAR(64)   NOT NULL,
    event_type     VARCHAR(64)   NOT NULL,
    topic          VARCHAR(128)  NOT NULL,
    payload        TEXT          NOT NULL,
    created_at     TIMESTAMPTZ   NOT NULL,
    published_at   TIMESTAMPTZ,
    attempts       INTEGER       NOT NULL DEFAULT 0,
    last_error     VARCHAR(1024)
);

-- Partial index: the publisher only ever scans unpublished rows, and there are few of those.
CREATE INDEX idx_outbox_pending ON outbox (id) WHERE published_at IS NULL;
