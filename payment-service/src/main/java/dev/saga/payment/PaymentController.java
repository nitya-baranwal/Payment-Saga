package dev.saga.payment;

import dev.saga.common.messaging.OutboxRelay;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
public class PaymentController {
    private final JdbcTemplate jdbc;
    private final Ledger ledger;
    private final PaymentService payments;
    private final CircuitBreakerRegistry breakers;
    private final OutboxRelay relay;

    public PaymentController(JdbcTemplate jdbc, Ledger ledger, PaymentService payments, CircuitBreakerRegistry breakers,
                             OutboxRelay relay) {
        this.jdbc = jdbc;
        this.ledger = ledger;
        this.payments = payments;
        this.breakers = breakers;
        this.relay = relay;
    }

    @GetMapping("/payments/{orderId}")
    public ResponseEntity<Map<String, Object>> payment(@PathVariable String orderId) {
        List<Map<String, Object>> r = jdbc.queryForList("SELECT * FROM payments WHERE order_id = ?", orderId);
        return r.isEmpty() ? ResponseEntity.notFound().build() : ResponseEntity.ok(r.get(0));
    }

    @GetMapping("/payments")
    public List<Map<String, Object>> recent(@RequestParam(defaultValue = "50") int limit) {
        return jdbc.queryForList("SELECT * FROM payments ORDER BY created_at DESC LIMIT ?", Math.min(Math.max(limit, 1), 500));
    }

    @GetMapping("/ledger/balances")
    public List<Map<String, Object>> balances() {
        return ledger.balances();
    }

    /** The accounting invariants. All of them must hold at all times. */
    @GetMapping("/ledger/check")
    public Map<String, Object> check() {
        Map<String, Object> m = new LinkedHashMap<>(jdbc.queryForMap("""
                SELECT (SELECT COALESCE(SUM(amount_cents), 0) FROM ledger_postings) AS sum_of_all_postings,
                       (SELECT COUNT(*) FROM (SELECT journal_id FROM ledger_postings GROUP BY journal_id
                                              HAVING SUM(amount_cents) <> 0) j) AS unbalanced_journals,
                       (SELECT -COALESCE(SUM(amount_cents), 0) FROM ledger_postings WHERE account = 'merchant_revenue') AS revenue_cents,
                       (SELECT COALESCE(SUM(amount_cents), 0) FROM payments WHERE status = 'AUTHORIZED') AS authorized_cents,
                       (SELECT COUNT(*) FROM payments WHERE status = 'AUTHORIZED') AS authorized,
                       (SELECT COUNT(*) FROM payments WHERE status = 'REFUNDED') AS refunded,
                       (SELECT COUNT(*) FROM payments WHERE status = 'DECLINED') AS declined,
                       (SELECT COUNT(*) FROM payments WHERE status = 'VOIDED') AS voided,
                       (SELECT COUNT(*) FROM (SELECT order_id FROM ledger_journals GROUP BY order_id, kind HAVING COUNT(*) > 1) d) AS double_postings"""));
        long sum = ((Number) m.get("sum_of_all_postings")).longValue();
        boolean ok = sum == 0 && ((Number) m.get("unbalanced_journals")).longValue() == 0
                && ((Number) m.get("double_postings")).longValue() == 0
                && ((Number) m.get("revenue_cents")).longValue() == ((Number) m.get("authorized_cents")).longValue();
        m.put("ok", ok);
        return m;
    }

    @GetMapping("/payments/stats")
    public Map<String, Object> stats() {
        CircuitBreaker cb = breakers.circuitBreaker("bank");
        CircuitBreaker.Metrics x = cb.getMetrics();
        Map<String, Object> m = new LinkedHashMap<>(payments.counters());
        m.put("circuit", Map.of("state", cb.getState().name(), "failureRate", x.getFailureRate(),
                "bufferedCalls", x.getNumberOfBufferedCalls(), "failedCalls", x.getNumberOfFailedCalls(),
                "notPermittedCalls", x.getNumberOfNotPermittedCalls()));
        m.put("outboxSent", relay.sent());
        return m;
    }
}
