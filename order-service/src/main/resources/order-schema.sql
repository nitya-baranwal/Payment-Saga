CREATE TABLE IF NOT EXISTS orders (
    id           CHAR(36)     PRIMARY KEY,
    customer_id  VARCHAR(64)  NOT NULL,
    items        JSON         NOT NULL,
    amount_cents BIGINT       NOT NULL,
    status       VARCHAR(20)  NOT NULL,           -- see OrderStatus
    reason       VARCHAR(100),                    -- why it was cancelled
    deadline_at  DATETIME(3),                     -- the current step must be answered by then
    created_at   DATETIME(3)  NOT NULL,
    updated_at   DATETIME(3)  NOT NULL,
    KEY orders_deadline (status, deadline_at),
    KEY orders_created (created_at)
);

-- Saga history, for humans (the UI timeline) and debugging.
CREATE TABLE IF NOT EXISTS order_steps (
    id       BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id CHAR(36)     NOT NULL,
    at       DATETIME(3)  NOT NULL,
    step     VARCHAR(32)  NOT NULL,
    detail   VARCHAR(300),
    KEY steps_order (order_id)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idem_key     VARCHAR(100) PRIMARY KEY,
    request_hash CHAR(64)     NOT NULL,
    order_id     CHAR(36)     NOT NULL,
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);

-- Price snapshot owned by order-service (inventory owns stock, not prices).
CREATE TABLE IF NOT EXISTS prices (
    sku         VARCHAR(64) PRIMARY KEY,
    price_cents INT NOT NULL
);
