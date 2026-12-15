-- Shared by every service (each in its own database): transactional outbox + idempotent inbox.

CREATE TABLE IF NOT EXISTS outbox (
    seq          BIGINT AUTO_INCREMENT PRIMARY KEY,   -- send order
    id           CHAR(36)     NOT NULL UNIQUE,        -- message id, consumers dedupe on it
    topic        VARCHAR(100) NOT NULL,
    msg_key      VARCHAR(100) NOT NULL,               -- orderId: same partition for the whole saga
    type         VARCHAR(100) NOT NULL,
    payload      JSON         NOT NULL,
    traceparent  VARCHAR(100) NULL,                   -- W3C trace context, so the trace survives the async hop
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    published_at DATETIME(3)  NULL,
    KEY outbox_unpublished (published_at, seq)
);

CREATE TABLE IF NOT EXISTS inbox (
    consumer     VARCHAR(100) NOT NULL,
    message_id   CHAR(36)     NOT NULL,
    processed_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (consumer, message_id)
);
