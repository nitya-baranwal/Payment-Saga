-- One row per order: what payment-service decided. order_id is the business idempotency key.
CREATE TABLE IF NOT EXISTS payments (
    order_id     CHAR(36)     PRIMARY KEY,
    payment_id   CHAR(36)     NOT NULL UNIQUE,   -- idempotency key at the bank (derived from order_id)
    customer_id  VARCHAR(64)  NOT NULL,
    amount_cents BIGINT       NOT NULL,
    status       VARCHAR(16)  NOT NULL,          -- AUTHORIZED | DECLINED | REFUNDED | VOIDED
    reason       VARCHAR(100),
    bank_ref     VARCHAR(64),
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY payments_created (created_at)
);

-- Double-entry ledger: append-only. A journal's postings sum to zero.
CREATE TABLE IF NOT EXISTS ledger_journals (
    id         CHAR(36)    PRIMARY KEY,
    order_id   CHAR(36)    NOT NULL,
    kind       VARCHAR(16) NOT NULL,             -- CHARGE | REFUND
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY one_per_kind (order_id, kind)      -- an order is charged at most once and refunded at most once
);

CREATE TABLE IF NOT EXISTS ledger_postings (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    journal_id   CHAR(36)    NOT NULL,
    account      VARCHAR(64) NOT NULL,
    amount_cents BIGINT      NOT NULL,            -- debit > 0, credit < 0
    KEY postings_journal (journal_id),
    KEY postings_account (account)
);
