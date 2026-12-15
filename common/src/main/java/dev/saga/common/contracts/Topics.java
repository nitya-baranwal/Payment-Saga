package dev.saga.common.contracts;

/**
 * Kafka topics. Every message is keyed by orderId, so all messages of one saga land on the same partition and are
 * processed in order (Authorize before Refund, Reserve before Release).
 */
public final class Topics {
    public static final String INVENTORY_COMMANDS = "inventory.commands";
    public static final String INVENTORY_EVENTS = "inventory.events";
    public static final String PAYMENT_COMMANDS = "payment.commands";
    public static final String PAYMENT_EVENTS = "payment.events";
    public static final String ORDER_EVENTS = "order.events";
    /** payment-service's own retry-until-done queue: kept off payment.commands so it never blocks authorizations. */
    public static final String PAYMENT_VOIDS = "payment.voids";

    /** Kafka headers on every record. */
    public static final String HEADER_MESSAGE_ID = "messageId";
    public static final String HEADER_TYPE = "type";

    private Topics() {}
}
