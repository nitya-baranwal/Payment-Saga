package dev.saga.payment;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

/**
 * HTTP client for the external bank, wrapped in Resilience4j (config: application.yml, instance "bank"):
 * <ul>
 *   <li><b>timeouts</b>: 500 ms connect, 1 s read. A slow bank must not hold our threads.</li>
 *   <li><b>retry</b>: 3 attempts, 100 ms then 200 ms backoff, only on {@link BankUnavailable}. Safe ONLY because
 *       the bank is idempotent per paymentId: a retry after a lost reply returns the first answer.</li>
 *   <li><b>circuit breaker</b>: when 50 % of the last 100 calls failed, stop calling for 5 s
 *       (CallNotPermittedException, answered in microseconds) and then let 3 trial calls through.</li>
 * </ul>
 * A decline is a normal answer, not an exception, so it never trips the breaker.
 */
@Component
public class BankClient {
    public record BankResult(boolean approved, String reason, String bankRef) {}

    /** The bank did not answer usefully (timeout, connection refused, 5xx). Outcome unknown. */
    public static class BankUnavailable extends RuntimeException {
        public BankUnavailable(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final RestClient http;

    /** {@code builder} is Boot's auto-configured one (not {@code RestClient.builder()}): it carries the observation
     *  registry, so every bank call gets a client span in the order's trace and sends a traceparent header. */
    public BankClient(RestClient.Builder builder, @Value("${bank.url:http://localhost:8084}") String url,
                      @Value("${bank.read-timeout:PT1S}") Duration readTimeout) {
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build());
        f.setReadTimeout(readTimeout);
        this.http = builder.baseUrl(url).requestFactory(f).build();
    }

    @Retry(name = "bank")
    @CircuitBreaker(name = "bank")
    public BankResult authorize(String paymentId, String customerId, long amountCents) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> r = http.post().uri("/api/bank/authorize")
                    .body(Map.of("paymentId", paymentId, "customerId", customerId, "amountCents", amountCents))
                    .retrieve().body(Map.class);
            if (r == null) throw new BankUnavailable("empty reply", null);
            boolean ok = "APPROVED".equals(r.get("status"));
            return new BankResult(ok, ok ? null : String.valueOf(r.get("reason")), (String) r.get("bankRef"));
        } catch (RestClientException e) {
            throw new BankUnavailable("authorize " + paymentId + ": " + e.getMessage(), e);
        }
    }

    @Retry(name = "bank")
    @CircuitBreaker(name = "bank")
    public void refund(String paymentId) {
        try {
            http.post().uri("/api/bank/refund/{id}", paymentId).retrieve().toBodilessEntity();
        } catch (RestClientException e) {
            throw new BankUnavailable("refund " + paymentId + ": " + e.getMessage(), e);
        }
    }
}
