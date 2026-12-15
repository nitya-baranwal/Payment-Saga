package dev.saga.common.contracts;

import java.util.List;
import java.util.UUID;

/**
 * Every command and event exchanged by the services. Commands are imperative ("ReserveStock") and have exactly one
 * handler; events are past tense ("StockReserved") and say what happened. The Kafka "type" header carries the
 * simple class name, the value is the record as JSON.
 */
public final class Messages {
    private Messages() {}

    public record Item(String sku, int qty) {}

    // ---- inventory -------------------------------------------------------------------------------
    public record ReserveStock(UUID orderId, List<Item> items) {}
    public record ReleaseStock(UUID orderId, String reason) {}
    public record StockReserved(UUID orderId) {}
    public record StockRejected(UUID orderId, String reason) {}
    public record StockReleased(UUID orderId) {}

    // ---- payment ---------------------------------------------------------------------------------
    public record AuthorizePayment(UUID orderId, String customerId, long amountCents) {}
    public record RefundPayment(UUID orderId, String reason) {}
    public record PaymentAuthorized(UUID orderId, UUID paymentId, String bankRef) {}
    public record PaymentDeclined(UUID orderId, String reason) {}
    public record PaymentRefunded(UUID orderId, long amountCents) {}
    /** payment-service to itself: "we don't know if the bank charged; make sure it didn't". Retried until done. */
    public record VoidAtBank(UUID orderId, UUID paymentId) {}

    // ---- order (for anyone else who cares: email, analytics, shipping) ---------------------------
    public record OrderConfirmed(UUID orderId, String customerId, long amountCents) {}
    public record OrderCancelled(UUID orderId, String reason) {}
}
