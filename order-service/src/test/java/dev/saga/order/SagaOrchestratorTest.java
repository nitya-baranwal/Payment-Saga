package dev.saga.order;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import dev.saga.common.contracts.Messages.*;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.OutboxWriter;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The state machine, one transition at a time: which state follows, which command is sent, what is ignored. */
class SagaOrchestratorTest {
    static final Instant NOW = Instant.parse("2026-12-05T10:00:00Z");
    final UUID id = UUID.randomUUID();
    OrderRepository orders;
    OutboxWriter outbox;
    SagaOrchestrator saga;

    @BeforeEach
    void setUp() {
        orders = mock(OrderRepository.class);
        outbox = mock(OutboxWriter.class);
        saga = new SagaOrchestrator(orders, outbox, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofSeconds(10), Duration.ofSeconds(15));
        when(orders.find(id)).thenReturn(Optional.of(new OrderRepository.Order(id, "priya", "[]", 49_999,
                OrderStatus.PAYMENT_PENDING, "INSUFFICIENT_FUNDS", NOW, NOW)));
    }

    void allow(OrderStatus from, OrderStatus to) {
        when(orders.transition(eq(id), eq(from), eq(to), any(), any(), any())).thenReturn(true);
    }

    @Test
    void stockReservedMovesToPaymentAndAsksForPayment() {
        allow(OrderStatus.STOCK_PENDING, OrderStatus.PAYMENT_PENDING);
        saga.on(new StockReserved(id));
        verify(orders).transition(id, OrderStatus.STOCK_PENDING, OrderStatus.PAYMENT_PENDING, null, NOW, NOW.plusSeconds(15));
        verify(outbox).append(Topics.PAYMENT_COMMANDS, id, new AuthorizePayment(id, "priya", 49_999));
    }

    @Test
    void stockRejectedCancelsWithNothingToUndo() {
        allow(OrderStatus.STOCK_PENDING, OrderStatus.CANCELLED);
        saga.on(new StockRejected(id, "OUT_OF_STOCK PS5"));
        verify(outbox).append(Topics.ORDER_EVENTS, id, new OrderCancelled(id, "OUT_OF_STOCK PS5"));
        verify(outbox, never()).append(eq(Topics.INVENTORY_COMMANDS), any(), any());
    }

    @Test
    void paymentAuthorizedConfirms() {
        allow(OrderStatus.PAYMENT_PENDING, OrderStatus.CONFIRMED);
        saga.on(new PaymentAuthorized(id, UUID.randomUUID(), "bank-1"));
        verify(outbox).append(Topics.ORDER_EVENTS, id, new OrderConfirmed(id, "priya", 49_999));
    }

    @Test
    void paymentDeclinedCompensatesTheStock() {
        allow(OrderStatus.PAYMENT_PENDING, OrderStatus.RELEASING_STOCK);
        saga.on(new PaymentDeclined(id, "INSUFFICIENT_FUNDS"));
        verify(outbox).append(Topics.INVENTORY_COMMANDS, id, new ReleaseStock(id, "INSUFFICIENT_FUNDS"));
    }

    @Test
    void stockReleasedFinishesTheCancellationKeepingTheReason() {
        allow(OrderStatus.RELEASING_STOCK, OrderStatus.CANCELLED);
        saga.on(new StockReleased(id));
        verify(outbox).append(Topics.ORDER_EVENTS, id, new OrderCancelled(id, "INSUFFICIENT_FUNDS"));
    }

    @Test
    void refundThenReleasesStock() {
        allow(OrderStatus.REFUNDING, OrderStatus.RELEASING_STOCK);
        saga.on(new PaymentRefunded(id, 49_999));
        verify(outbox).append(Topics.INVENTORY_COMMANDS, id, new ReleaseStock(id, "REFUNDED"));
    }

    @Test
    void aReplyThatDoesNotMatchTheStateIsIgnoredAndRecorded() {
        // compare-and-set fails (all transitions return false by default): e.g. a late PaymentAuthorized after a timeout
        saga.on(new PaymentAuthorized(id, UUID.randomUUID(), "bank-late"));
        verifyNoInteractions(outbox);
        verify(orders).step(eq(id), eq("IGNORED"), contains("PaymentAuthorized arrived in state"), eq(NOW));
        assertEquals(1, saga.ignoredCount());
    }

    @Test
    void stockTimeoutReleasesWhateverMayHaveBeenReserved() {
        allow(OrderStatus.STOCK_PENDING, OrderStatus.RELEASING_STOCK);
        assertTrue(saga.timeout(id, OrderStatus.STOCK_PENDING));
        verify(outbox).append(Topics.INVENTORY_COMMANDS, id, new ReleaseStock(id, "TIMEOUT_STOCK"));
    }

    @Test
    void paymentTimeoutRefundsWhateverMayHaveBeenCharged() {
        allow(OrderStatus.PAYMENT_PENDING, OrderStatus.REFUNDING);
        assertTrue(saga.timeout(id, OrderStatus.PAYMENT_PENDING));
        verify(outbox).append(Topics.PAYMENT_COMMANDS, id, new RefundPayment(id, "TIMEOUT_PAYMENT"));
    }

    @Test
    void timeoutLosesTheRaceToARealReply() {
        // the reply moved the order first: the sweeper's compare-and-set fails and nothing is sent
        assertFalse(saga.timeout(id, OrderStatus.PAYMENT_PENDING));
        verifyNoInteractions(outbox);
        assertEquals(0, saga.timeoutCount());
    }

    @Test
    void onlyAConfirmedOrderCanBeCancelledAndThatStartsARefund() {
        assertFalse(saga.cancel(id));
        allow(OrderStatus.CONFIRMED, OrderStatus.REFUNDING);
        assertTrue(saga.cancel(id));
        verify(outbox).append(Topics.PAYMENT_COMMANDS, id, new RefundPayment(id, "CUSTOMER_CANCELLED"));
    }
}
