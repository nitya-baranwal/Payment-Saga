package dev.saga.payment;

import dev.saga.common.contracts.Messages.*;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.Inbox;
import dev.saga.common.messaging.OutboxWriter;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Authorize and refund. The bank call is made OUTSIDE the database transaction (a slow bank must not hold a DB
 * connection), then the result, the ledger journal, the inbox row and the reply are committed together.
 *
 * <ul>
 *   <li><b>Authorize fails fast.</b> Bank unavailable (after retries) or circuit open -> PaymentDeclined with
 *       reason PSP_UNAVAILABLE / CIRCUIT_OPEN, and the saga compensates. The customer can simply try again.</li>
 *   <li><b>Refund never gives up.</b> Money we owe back must be returned: if the bank is unavailable the handler
 *       throws and Kafka retries the same message with backoff until it works.</li>
 *   <li>The paymentId is derived from the orderId, so every retry, redelivery or duplicate reaches the bank with
 *       the same idempotency key.</li>
 * </ul>
 */
@Service
public class PaymentService {
    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    static final String CONSUMER = "payment-service";

    private final JdbcTemplate jdbc;
    private final TransactionOperations tx;
    private final Inbox inbox;
    private final OutboxWriter outbox;
    private final Ledger ledger;
    private final BankClient bank;
    final AtomicLong handled = new AtomicLong(), duplicates = new AtomicLong(), declinedUnavailable = new AtomicLong(),
            declinedCircuitOpen = new AtomicLong(), voidedLate = new AtomicLong(), voids = new AtomicLong();

    public PaymentService(JdbcTemplate jdbc, TransactionOperations tx, Inbox inbox, OutboxWriter outbox, Ledger ledger,
                          BankClient bank) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.inbox = inbox;
        this.outbox = outbox;
        this.ledger = ledger;
        this.bank = bank;
    }

    static UUID paymentIdFor(UUID orderId) {
        return UUID.nameUUIDFromBytes(("payment:" + orderId).getBytes(StandardCharsets.UTF_8));
    }

    record Existing(String status, long amount, String reason, String paymentId, String bankRef) {}

    public void authorize(String messageId, AuthorizePayment cmd) {
        if (alreadyHandled(messageId)) return; // cheap pre-check: don't call the bank for a known duplicate
        Existing before = find(cmd.orderId());
        UUID paymentId = paymentIdFor(cmd.orderId());

        BankClient.BankResult result = null;
        String failure = null;
        if (before == null) {
            try {
                result = bank.authorize(paymentId.toString(), cmd.customerId(), cmd.amountCents());
            } catch (CallNotPermittedException e) {
                failure = "CIRCUIT_OPEN";
                declinedCircuitOpen.incrementAndGet();
            } catch (BankClient.BankUnavailable e) {
                failure = "PSP_UNAVAILABLE";
                declinedUnavailable.incrementAndGet();
            }
        }
        BankClient.BankResult r = result;
        String f = failure;
        boolean[] voidAtBank = {false};
        tx.executeWithoutResult(s -> {
            if (!inbox.firstTime(CONSUMER, messageId)) {
                duplicates.incrementAndGet();
                return;
            }
            handled.incrementAndGet();
            if (before != null) { // a different message for an order we already decided: same answer again
                replyFor(cmd.orderId(), before);
                return;
            }
            String status = r != null && r.approved() ? "AUTHORIZED" : "DECLINED";
            String reason = r == null ? f : r.reason();
            try {
                jdbc.update("""
                        INSERT INTO payments(order_id, payment_id, customer_id, amount_cents, status, reason, bank_ref)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""", cmd.orderId().toString(), paymentId.toString(), cmd.customerId(),
                        cmd.amountCents(), status, reason, r == null ? null : r.bankRef());
            } catch (DuplicateKeyException e) {
                // The order was voided (refund/timeout) while we were at the bank. Our decision loses.
                voidedLate.incrementAndGet();
                voidAtBank[0] = r != null && r.approved();
                outbox.append(Topics.PAYMENT_EVENTS, cmd.orderId(), new PaymentDeclined(cmd.orderId(), "VOIDED"));
                return;
            }
            if ("AUTHORIZED".equals(status)) {
                ledger.charge(cmd.orderId(), cmd.amountCents());
                outbox.append(Topics.PAYMENT_EVENTS, cmd.orderId(),
                        new PaymentAuthorized(cmd.orderId(), paymentId, r.bankRef()));
            } else {
                outbox.append(Topics.PAYMENT_EVENTS, cmd.orderId(), new PaymentDeclined(cmd.orderId(), reason));
                if (r == null) {
                    // Outcome UNKNOWN (timeouts / lost replies / circuit opened mid-retry): the bank may have
                    // charged. Queue a void to ourselves, committed with this decision, retried until it succeeds
                    // (own topic: a long bank outage must not block other orders' authorizations behind it).
                    outbox.append(Topics.PAYMENT_VOIDS, cmd.orderId(), new VoidAtBank(cmd.orderId(), paymentId));
                }
            }
        });
        if (voidAtBank[0]) {
            try {
                bank.refund(paymentId.toString());
            } catch (RuntimeException e) {
                log.error("Order {} was voided but the bank refund failed; needs reconciliation", cmd.orderId(), e);
            }
        }
    }

    public void refund(String messageId, RefundPayment cmd) {
        if (alreadyHandled(messageId)) return;
        Existing before = find(cmd.orderId());
        UUID paymentId = paymentIdFor(cmd.orderId());
        if (before != null && "AUTHORIZED".equals(before.status())) {
            bank.refund(paymentId.toString()); // throws BankUnavailable -> Kafka retries this message, never gives up
        }
        tx.executeWithoutResult(s -> {
            if (!inbox.firstTime(CONSUMER, messageId)) {
                duplicates.incrementAndGet();
                return;
            }
            handled.incrementAndGet();
            Existing p = find(cmd.orderId());
            if (p == null) {
                // Refund before any authorize (saga timed out early): tombstone, so a late authorize is refused.
                jdbc.update("""
                        INSERT INTO payments(order_id, payment_id, customer_id, amount_cents, status, reason)
                        VALUES (?, ?, '-', 0, 'VOIDED', ?)""", cmd.orderId().toString(), paymentId.toString(), cmd.reason());
                outbox.append(Topics.PAYMENT_EVENTS, cmd.orderId(), new PaymentRefunded(cmd.orderId(), 0));
                return;
            }
            if ("AUTHORIZED".equals(p.status())) {
                jdbc.update("UPDATE payments SET status = 'REFUNDED', reason = ?, updated_at = CURRENT_TIMESTAMP(3) "
                        + "WHERE order_id = ? AND status = 'AUTHORIZED'", cmd.reason(), cmd.orderId().toString());
                ledger.refund(cmd.orderId(), p.amount());
                outbox.append(Topics.PAYMENT_EVENTS, cmd.orderId(), new PaymentRefunded(cmd.orderId(), p.amount()));
                return;
            }
            // DECLINED / VOIDED / REFUNDED: nothing to give back, but the saga still needs its answer.
            outbox.append(Topics.PAYMENT_EVENTS, cmd.orderId(),
                    new PaymentRefunded(cmd.orderId(), "REFUNDED".equals(p.status()) ? p.amount() : 0));
        });
    }

    /** Make sure the bank holds no charge for a payment we declined. Throws while the bank is down -> Kafka retries. */
    public void voidAtBank(String messageId, VoidAtBank cmd) {
        if (alreadyHandled(messageId)) return;
        bank.refund(cmd.paymentId().toString());
        tx.executeWithoutResult(s -> {
            if (inbox.firstTime(CONSUMER, messageId)) {
                handled.incrementAndGet();
                voids.incrementAndGet();
            } else {
                duplicates.incrementAndGet();
            }
        });
    }

    private void replyFor(UUID orderId, Existing p) {
        Object reply = "AUTHORIZED".equals(p.status())
                ? new PaymentAuthorized(orderId, UUID.fromString(p.paymentId()), p.bankRef())
                : new PaymentDeclined(orderId, "VOIDED".equals(p.status()) ? "VOIDED" : p.reason());
        outbox.append(Topics.PAYMENT_EVENTS, orderId, reply);
    }

    private boolean alreadyHandled(String messageId) {
        boolean seen = !jdbc.queryForList("SELECT 1 FROM inbox WHERE consumer = ? AND message_id = ?", Integer.class,
                CONSUMER, messageId).isEmpty();
        if (seen) duplicates.incrementAndGet();
        return seen;
    }

    private Existing find(UUID orderId) {
        List<Existing> l = jdbc.query("SELECT status, amount_cents, reason, payment_id, bank_ref FROM payments WHERE order_id = ?",
                (rs, i) -> new Existing(rs.getString(1), rs.getLong(2), rs.getString(3), rs.getString(4), rs.getString(5)),
                orderId.toString());
        return l.isEmpty() ? null : l.get(0);
    }

    public Map<String, Long> counters() {
        return Map.of("handled", handled.get(), "duplicatesSkipped", duplicates.get(),
                "declinedBankUnavailable", declinedUnavailable.get(), "declinedCircuitOpen", declinedCircuitOpen.get(),
                "voidedWhileAtBank", voidedLate.get(), "voidsAtBank", voids.get());
    }
}
