CREATE TABLE IF NOT EXISTS products (
    sku       VARCHAR(64)  PRIMARY KEY,
    name      VARCHAR(200) NOT NULL,
    total     INT NOT NULL,
    available INT NOT NULL,          -- can still be reserved
    allocated INT NOT NULL DEFAULT 0, -- held or sold by orders. Invariant: available + allocated = total
    CHECK (available >= 0),
    CHECK (allocated >= 0)
);

-- One row per order: what this service decided. Makes duplicate / late commands answerable.
CREATE TABLE IF NOT EXISTS reservations (
    order_id   CHAR(36)    PRIMARY KEY,
    items      JSON        NOT NULL,
    status     VARCHAR(16) NOT NULL,   -- RESERVED | REJECTED | RELEASED
    reason     VARCHAR(200),
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
);
