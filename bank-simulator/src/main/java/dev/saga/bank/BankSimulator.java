package dev.saga.bank;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * Stand-in for an external card processor (think Stripe / Adyen). Behaves like a good one in one way: calls are
 * idempotent per paymentId, so a retry never charges twice. And can be told to behave badly:
 * <ul>
 *   <li>{@code failureRate}: answer 503 before doing anything</li>
 *   <li>{@code lostReplyRate}: do the work, then answer 503 anyway (the caller cannot know it succeeded)</li>
 *   <li>{@code latencyMs}: be slow</li>
 * </ul>
 * Declines: customer ids starting with "broke" and amounts over 1,000,000 cents.
 */
@SpringBootApplication
@RestController
@RequestMapping("/api/bank")
public class BankSimulator {
    public static void main(String[] args) {
        builder().run(args);
    }

    /** Each service has its own config name, so all four can run in one JVM (e2e-tests). */
    public static org.springframework.boot.builder.SpringApplicationBuilder builder() {
        return new org.springframework.boot.builder.SpringApplicationBuilder(BankSimulator.class)
                .properties("spring.config.name=bank-simulator");
    }

    public record AuthorizeRequest(String paymentId, String customerId, long amountCents) {}
    public record Result(String paymentId, String status, String reason, String bankRef, long amountCents) {}
    public record Chaos(double failureRate, double lostReplyRate, long latencyMs) {}

    private final Map<String, Result> payments = new ConcurrentHashMap<>();
    private volatile Chaos chaos = new Chaos(0, 0, 0);
    private final AtomicLong calls = new AtomicLong(), duplicates = new AtomicLong(), injectedFailures = new AtomicLong(),
            lostReplies = new AtomicLong(), refunds = new AtomicLong();

    @PostMapping("/authorize")
    public ResponseEntity<Result> authorize(@RequestBody AuthorizeRequest req) throws InterruptedException {
        calls.incrementAndGet();
        Chaos c = chaos;
        if (c.latencyMs() > 0) Thread.sleep(c.latencyMs());
        if (ThreadLocalRandom.current().nextDouble() < c.failureRate()) {
            injectedFailures.incrementAndGet();
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }
        boolean[] fresh = {false};
        Result r = payments.computeIfAbsent(req.paymentId(), id -> {
            fresh[0] = true;
            boolean decline = req.customerId().startsWith("broke") || req.amountCents() > 1_000_000;
            return decline ? new Result(id, "DECLINED", "INSUFFICIENT_FUNDS", null, req.amountCents())
                    : new Result(id, "APPROVED", null, "bank-" + Long.toHexString(ThreadLocalRandom.current().nextLong()), req.amountCents());
        });
        if (!fresh[0]) duplicates.incrementAndGet();
        if (ThreadLocalRandom.current().nextDouble() < c.lostReplyRate()) {
            lostReplies.incrementAndGet(); // the charge happened, but the caller sees a failure
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }
        return ResponseEntity.ok(r);
    }

    @PostMapping("/refund/{paymentId}")
    public ResponseEntity<Result> refund(@PathVariable String paymentId) throws InterruptedException {
        calls.incrementAndGet();
        Chaos c = chaos;
        if (c.latencyMs() > 0) Thread.sleep(c.latencyMs());
        if (ThreadLocalRandom.current().nextDouble() < c.failureRate()) {
            injectedFailures.incrementAndGet();
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }
        boolean[] refundedNow = {false};
        // Unknown paymentId: leave a VOIDED tombstone, so an authorize that arrives later is declined, not charged.
        Result r = payments.compute(paymentId, (id, p) -> {
            if (p == null) return new Result(id, "VOIDED", "VOIDED_BEFORE_AUTHORIZE", null, 0);
            if ("APPROVED".equals(p.status())) {
                refundedNow[0] = true;
                return new Result(id, "REFUNDED", null, p.bankRef(), p.amountCents());
            }
            return p;
        });
        if (refundedNow[0]) refunds.incrementAndGet();
        return ResponseEntity.ok(r);
    }

    @GetMapping("/chaos")
    public Chaos chaos() {
        return chaos;
    }

    @PutMapping("/chaos")
    public Chaos setChaos(@RequestBody Chaos c) {
        chaos = new Chaos(clamp(c.failureRate()), clamp(c.lostReplyRate()), Math.max(0, Math.min(c.latencyMs(), 30_000)));
        return chaos;
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        long approved = payments.values().stream().filter(p -> "APPROVED".equals(p.status())).count();
        long approvedCents = payments.values().stream().filter(p -> "APPROVED".equals(p.status())).mapToLong(Result::amountCents).sum();
        return Map.of("calls", calls.get(), "uniquePayments", payments.size(), "duplicateCalls", duplicates.get(),
                "injectedFailures", injectedFailures.get(), "lostReplies", lostReplies.get(), "refunds", refunds.get(),
                "approvedNotRefunded", approved, "approvedNotRefundedCents", approvedCents, "chaos", chaos);
    }

    private static double clamp(double d) {
        return Math.max(0, Math.min(1, d));
    }

    @org.springframework.context.annotation.Bean
    org.springframework.web.servlet.config.annotation.WebMvcConfigurer cors() {
        return new org.springframework.web.servlet.config.annotation.WebMvcConfigurer() {
            @Override
            public void addCorsMappings(org.springframework.web.servlet.config.annotation.CorsRegistry r) {
                r.addMapping("/api/**").allowedOriginPatterns("http://localhost:*", "http://127.0.0.1:*").allowedMethods("GET", "POST", "PUT");
            }
        };
    }
}
