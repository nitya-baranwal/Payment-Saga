package dev.saga.order;

import dev.saga.common.contracts.Messages.*;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.OutboxWriter;
import dev.saga.order.OrderRepository.Order;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The orchestrator: one explicit state machine per order (see {@link OrderStatus}). Every reaction is
 * "compare-and-set the state, record the step, write the next command to the outbox", in the caller's transaction.
 * A reply that does not match the current state (late, duplicate, or after a timeout) is recorded and ignored.
 */
@Component
public class SagaOrchestrator {
    private final OrderRepository orders;
    private final OutboxWriter outbox;
    private final Clock clock;
    private final Duration stockTimeout, paymentTimeout;
    // Private + read through methods: this bean is a CGLIB proxy (@Transactional), and a field read on the proxy
    // sees the proxy's own, never-initialised copy (null). Method calls are forwarded to the real object.
    private final AtomicLong ignored = new AtomicLong(), timeouts = new AtomicLong();

    public long ignoredCount() { return ignored.get(); }

    public long timeoutCount() { return timeouts.get(); }

    public SagaOrchestrator(OrderRepository orders, OutboxWriter outbox, Clock clock,
                            @Value("${saga.timeouts.stock:PT10S}") Duration stockTimeout,
                            @Value("${saga.timeouts.payment:PT15S}") Duration paymentTimeout) {
        this.orders = orders;
        this.outbox = outbox;
        this.clock = clock;
        this.stockTimeout = stockTimeout;
        this.paymentTimeout = paymentTimeout;
    }

    Instant stockDeadline(Instant now) {
        return now.plus(stockTimeout);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void on(Object event) {
        Instant now = clock.instant();
        switch (event) {
            case StockReserved e -> {
                Order o = order(e.orderId());
                if (move(e.orderId(), OrderStatus.STOCK_PENDING, OrderStatus.PAYMENT_PENDING, null, now, now.plus(paymentTimeout), "stock reserved")) {
                    send(Topics.PAYMENT_COMMANDS, e.orderId(), new AuthorizePayment(e.orderId(), o.customerId(), o.amountCents()), now);
                } else stale(e, now);
            }
            case StockRejected e -> {
                if (move(e.orderId(), OrderStatus.STOCK_PENDING, OrderStatus.CANCELLED, e.reason(), now, null, "stock rejected: " + e.reason())) {
                    send(Topics.ORDER_EVENTS, e.orderId(), new OrderCancelled(e.orderId(), e.reason()), now);
                } else stale(e, now);
            }
            case PaymentAuthorized e -> {
                Order o = order(e.orderId());
                if (move(e.orderId(), OrderStatus.PAYMENT_PENDING, OrderStatus.CONFIRMED, null, now, null, "payment authorized " + e.bankRef())) {
                    send(Topics.ORDER_EVENTS, e.orderId(), new OrderConfirmed(e.orderId(), o.customerId(), o.amountCents()), now);
                } else stale(e, now);
            }
            case PaymentDeclined e -> {
                // compensate the step that succeeded: give the stock back
                if (move(e.orderId(), OrderStatus.PAYMENT_PENDING, OrderStatus.RELEASING_STOCK, e.reason(), now, null, "payment declined: " + e.reason())) {
                    send(Topics.INVENTORY_COMMANDS, e.orderId(), new ReleaseStock(e.orderId(), e.reason()), now);
                } else stale(e, now);
            }
            case PaymentRefunded e -> {
                if (move(e.orderId(), OrderStatus.REFUNDING, OrderStatus.RELEASING_STOCK, null, now, null, "refunded " + e.amountCents() + " cents")) {
                    send(Topics.INVENTORY_COMMANDS, e.orderId(), new ReleaseStock(e.orderId(), "REFUNDED"), now);
                } else stale(e, now);
            }
            case StockReleased e -> {
                Order o = order(e.orderId());
                if (move(e.orderId(), OrderStatus.RELEASING_STOCK, OrderStatus.CANCELLED, null, now, null, "stock released")) {
                    send(Topics.ORDER_EVENTS, e.orderId(), new OrderCancelled(e.orderId(), o.reason()), now);
                } else stale(e, now);
            }
            default -> throw new IllegalArgumentException("orchestrator cannot handle " + event.getClass().getSimpleName());
        }
    }

    /**
     * A step got no answer in time. We cannot know whether the command was (or will be) executed, so compensate
     * EVERYTHING that might have happened. That is safe because every compensation is idempotent and handles
     * "nothing to undo" (release/refund of an unknown order leaves a tombstone).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean timeout(UUID id, OrderStatus status) {
        Instant now = clock.instant();
        boolean moved = switch (status) {
            case STOCK_PENDING -> move(id, status, OrderStatus.RELEASING_STOCK, "TIMEOUT_STOCK", now, null, "stock step timed out")
                    && send(Topics.INVENTORY_COMMANDS, id, new ReleaseStock(id, "TIMEOUT_STOCK"), now);
            case PAYMENT_PENDING -> move(id, status, OrderStatus.REFUNDING, "TIMEOUT_PAYMENT", now, null, "payment step timed out")
                    && send(Topics.PAYMENT_COMMANDS, id, new RefundPayment(id, "TIMEOUT_PAYMENT"), now);
            default -> false;
        };
        if (moved) timeouts.incrementAndGet();
        return moved;
    }

    /** Customer cancels a confirmed order: refund, then put the stock back. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean cancel(UUID id) {
        Instant now = clock.instant();
        return move(id, OrderStatus.CONFIRMED, OrderStatus.REFUNDING, "CUSTOMER_CANCELLED", now, null, "customer cancelled")
                && send(Topics.PAYMENT_COMMANDS, id, new RefundPayment(id, "CUSTOMER_CANCELLED"), now);
    }

    private boolean move(UUID id, OrderStatus from, OrderStatus to, String reason, Instant now, Instant deadline, String step) {
        if (!orders.transition(id, from, to, reason, now, deadline)) return false;
        orders.step(id, to.name(), step, now);
        return true;
    }

    private boolean send(String topic, UUID orderId, Object message, Instant now) {
        outbox.append(topic, orderId, message);
        orders.step(orderId, "SENT", message.getClass().getSimpleName() + " -> " + topic, now);
        return true;
    }

    private void stale(Object event, Instant now) {
        ignored.incrementAndGet();
        UUID id = orderIdOf(event);
        orders.find(id).ifPresent(o -> orders.step(id, "IGNORED",
                event.getClass().getSimpleName() + " arrived in state " + o.status(), now));
    }

    private Order order(UUID id) {
        return orders.find(id).orElseThrow(() -> new IllegalStateException("unknown order " + id));
    }

    private static UUID orderIdOf(Object e) {
        return switch (e) {
            case StockReserved x -> x.orderId();
            case StockRejected x -> x.orderId();
            case StockReleased x -> x.orderId();
            case PaymentAuthorized x -> x.orderId();
            case PaymentDeclined x -> x.orderId();
            case PaymentRefunded x -> x.orderId();
            default -> throw new IllegalArgumentException(e.toString());
        };
    }
}
