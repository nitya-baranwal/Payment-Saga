package dev.saga.payment;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Double-entry ledger. Money is never "updated": every movement is a journal whose postings sum to zero
 * (debits positive, credits negative), and a refund is a NEW reversing journal. Balances are derived by summing.
 *
 * <pre>
 *   CHARGE  1,000.00   Dr bank_clearing     971.00   (the bank owes us this)
 *                      Dr processing_fees    29.00   (2.9 %; kept by the bank)
 *                      Cr merchant_revenue -1,000.00
 *   REFUND  1,000.00   Dr merchant_revenue  1,000.00
 *                      Cr bank_clearing    -1,000.00  (fees are not returned, as with real processors)
 * </pre>
 * A UNIQUE (order_id, kind) key means an order can be charged at most once and refunded at most once, whatever
 * the messaging layer does.
 */
@Component
public class Ledger {
    public static final String BANK_CLEARING = "bank_clearing";
    public static final String FEES = "processing_fees";
    public static final String REVENUE = "merchant_revenue";

    private final JdbcTemplate jdbc;

    public Ledger(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public record Posting(String account, long amountCents) {}

    static long fee(long amountCents) {
        return Math.round(amountCents * 0.029);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void charge(UUID orderId, long amount) {
        long fee = fee(amount);
        post(orderId, "CHARGE", List.of(new Posting(BANK_CLEARING, amount - fee), new Posting(FEES, fee),
                new Posting(REVENUE, -amount)));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void refund(UUID orderId, long amount) {
        post(orderId, "REFUND", List.of(new Posting(REVENUE, amount), new Posting(BANK_CLEARING, -amount)));
    }

    private void post(UUID orderId, String kind, List<Posting> postings) {
        long sum = postings.stream().mapToLong(Posting::amountCents).sum();
        if (sum != 0) throw new IllegalStateException("unbalanced journal " + kind + " for " + orderId + ": " + sum);
        String journal = UUID.randomUUID().toString();
        jdbc.update("INSERT INTO ledger_journals(id, order_id, kind) VALUES (?, ?, ?)", journal, orderId.toString(), kind);
        jdbc.batchUpdate("INSERT INTO ledger_postings(journal_id, account, amount_cents) VALUES (?, ?, ?)",
                postings.stream().map(p -> new Object[]{journal, p.account(), p.amountCents()}).toList());
    }

    public List<Map<String, Object>> balances() {
        return jdbc.queryForList("SELECT account, SUM(amount_cents) AS balance_cents, COUNT(*) AS postings "
                + "FROM ledger_postings GROUP BY account ORDER BY account");
    }
}
