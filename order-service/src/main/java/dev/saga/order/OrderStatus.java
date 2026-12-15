package dev.saga.order;

/**
 * Saga states. Happy path: STOCK_PENDING -> PAYMENT_PENDING -> CONFIRMED.
 * Compensation runs backwards through the steps that already succeeded:
 * <pre>
 *   stock rejected                  STOCK_PENDING   -> CANCELLED
 *   payment declined                PAYMENT_PENDING -> RELEASING_STOCK -> CANCELLED
 *   stock step timed out            STOCK_PENDING   -> RELEASING_STOCK -> CANCELLED
 *   payment step timed out          PAYMENT_PENDING -> REFUNDING -> RELEASING_STOCK -> CANCELLED
 *   customer cancels after confirm  CONFIRMED       -> REFUNDING -> RELEASING_STOCK -> CANCELLED
 * </pre>
 */
public enum OrderStatus {
    STOCK_PENDING, PAYMENT_PENDING, CONFIRMED, REFUNDING, RELEASING_STOCK, CANCELLED;

    public boolean terminal() {
        return this == CONFIRMED || this == CANCELLED;
    }
}
