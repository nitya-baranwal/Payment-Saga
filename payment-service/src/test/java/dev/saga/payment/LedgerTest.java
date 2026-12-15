package dev.saga.payment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;

class LedgerTest {
    @SuppressWarnings("unchecked")
    List<Object[]> postingsOf(Runnable action, JdbcTemplate jdbc) {
        action.run();
        ArgumentCaptor<List<Object[]>> rows = ArgumentCaptor.forClass(List.class);
        verify(jdbc).batchUpdate(startsWith("INSERT INTO ledger_postings"), rows.capture());
        return rows.getValue();
    }

    static long sum(List<Object[]> rows) {
        return rows.stream().mapToLong(r -> (Long) r[2]).sum();
    }

    @Test
    void chargeIsBalancedAndSplitsTheFee() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        List<Object[]> rows = postingsOf(() -> new Ledger(jdbc).charge(UUID.randomUUID(), 100_000), jdbc);
        assertEquals(0, sum(rows), "debits = credits");
        assertEquals(3, rows.size());
        assertEquals(97_100L, rows.get(0)[2]);   // bank_clearing
        assertEquals(2_900L, rows.get(1)[2]);    // processing_fees 2.9 %
        assertEquals(-100_000L, rows.get(2)[2]); // merchant_revenue
    }

    @Test
    void refundIsANewBalancedReversingJournal() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        List<Object[]> rows = postingsOf(() -> new Ledger(jdbc).refund(UUID.randomUUID(), 100_000), jdbc);
        assertEquals(0, sum(rows));
        verify(jdbc).update(startsWith("INSERT INTO ledger_journals"), any(), any(), eq("REFUND"));
        verify(jdbc, never()).update(startsWith("UPDATE"), any(Object[].class)); // append-only: nothing is updated
    }

    @Test
    void feeRoundsToTheNearestCent() {
        assertEquals(29, Ledger.fee(1_000));
        assertEquals(1, Ledger.fee(30));      // 0.87 -> 1
        assertEquals(0, Ledger.fee(10));      // 0.29 -> 0
    }

    @Test
    void paymentIdIsStablePerOrderSoBankRetriesAreIdempotent() {
        UUID order = UUID.randomUUID();
        assertEquals(PaymentService.paymentIdFor(order), PaymentService.paymentIdFor(order));
        assertNotEquals(PaymentService.paymentIdFor(order), PaymentService.paymentIdFor(UUID.randomUUID()));
    }
}
