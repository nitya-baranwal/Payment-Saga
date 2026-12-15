package dev.saga.order;

import dev.saga.common.contracts.Messages.Item;
import dev.saga.common.messaging.OutboxRelay;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.net.URI;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
public class OrderController {
    private final OrderService service;
    private final OrderRepository orders;
    private final JdbcTemplate jdbc;
    private final SagaOrchestrator saga;
    private final ReplyListener replies;
    private final OutboxRelay relay;

    public OrderController(OrderService service, OrderRepository orders, JdbcTemplate jdbc, SagaOrchestrator saga,
                           ReplyListener replies, OutboxRelay relay) {
        this.service = service;
        this.orders = orders;
        this.jdbc = jdbc;
        this.saga = saga;
        this.replies = replies;
        this.relay = relay;
    }

    public record LineItem(@NotBlank @Pattern(regexp = "[A-Z0-9_-]{1,64}") String sku, @Min(1) @Max(5) int qty) {}

    public record CreateOrder(@NotBlank @Pattern(regexp = "[A-Za-z0-9_-]{1,64}") String customerId,
                              @NotEmpty @Size(max = 10) List<@Valid LineItem> items) {}

    /** 202 Accepted: the saga runs asynchronously; poll GET /api/orders/{id}. */
    @PostMapping
    public ResponseEntity<Map<String, Object>> create(
            @RequestHeader("Idempotency-Key") @NotBlank @Size(max = 100) String key, @Valid @RequestBody CreateOrder body) {
        OrderService.Created c = service.create(key, body.customerId(),
                body.items().stream().map(i -> new Item(i.sku(), i.qty())).toList());
        return ResponseEntity.status(c.replayed() ? HttpStatus.OK : HttpStatus.ACCEPTED)
                .location(URI.create("/api/orders/" + c.orderId()))
                .header("Idempotent-Replayed", String.valueOf(c.replayed()))
                .body(view(c.orderId()));
    }

    @GetMapping("/{id}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable UUID id) {
        return orders.find(id).isPresent() ? ResponseEntity.ok(view(id)) : ResponseEntity.notFound().build();
    }

    @GetMapping
    public List<Map<String, Object>> recent(@RequestParam(defaultValue = "30") int limit) {
        return jdbc.queryForList("""
                SELECT id, customer_id, items, amount_cents, status, reason, created_at, updated_at,
                       TIMESTAMPDIFF(MICROSECOND, created_at, updated_at) / 1000 AS took_ms
                FROM orders ORDER BY created_at DESC LIMIT ?""", Math.min(Math.max(limit, 1), 500));
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<Map<String, Object>> cancel(@PathVariable UUID id) {
        if (orders.find(id).isEmpty()) return ResponseEntity.notFound().build();
        if (!service.cancel(id)) {
            ProblemDetail p = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "only a CONFIRMED order can be cancelled");
            return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("title", "NotCancellable", "detail", p.getDetail()));
        }
        return ResponseEntity.accepted().body(view(id));
    }

    /** Saga outcomes and latency (created -> terminal), for the UI and the load test. */
    @GetMapping("/stats")
    public Map<String, Object> stats(@RequestParam(required = false) java.time.Instant since) {
        java.sql.Timestamp from = java.sql.Timestamp.from(since == null ? java.time.Instant.EPOCH : since);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("byStatus", jdbc.queryForList("SELECT status, COUNT(*) AS n FROM orders WHERE created_at >= ? GROUP BY status", from));
        m.put("cancelReasons", jdbc.queryForList("SELECT reason, COUNT(*) AS n FROM orders WHERE status = 'CANCELLED' "
                + "AND created_at >= ? GROUP BY reason ORDER BY n DESC", from));
        java.sql.Timestamp last = jdbc.queryForObject("SELECT MAX(updated_at) FROM orders WHERE created_at >= ? "
                + "AND status IN ('CONFIRMED', 'CANCELLED')", java.sql.Timestamp.class, from);
        m.put("lastFinishedAt", last == null ? null : last.toInstant()); // ISO-8601
        List<Double> took = jdbc.queryForList("""
                SELECT TIMESTAMPDIFF(MICROSECOND, created_at, updated_at) / 1000.0 FROM orders
                WHERE status IN ('CONFIRMED', 'CANCELLED') AND created_at >= ? ORDER BY created_at DESC LIMIT 50000""",
                Double.class, from);
        Collections.sort(took);
        if (!took.isEmpty()) {
            m.put("sagaMs", Map.of("n", took.size(), "p50", pct(took, .50), "p95", pct(took, .95), "p99", pct(took, .99),
                    "max", took.get(took.size() - 1)));
        }
        m.put("repliesHandled", replies.handled.get());
        m.put("duplicatesSkipped", replies.duplicates.get());
        m.put("staleRepliesIgnored", saga.ignoredCount());
        m.put("timeouts", saga.timeoutCount());
        m.put("outboxSent", relay.sent());
        return m;
    }

    private static double pct(List<Double> sorted, double p) {
        return sorted.get(Math.min(sorted.size() - 1, (int) (sorted.size() * p)));
    }

    private Map<String, Object> view(UUID id) {
        OrderRepository.Order o = orders.find(id).orElseThrow();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", o.id());
        m.put("customerId", o.customerId());
        m.put("items", o.items());
        m.put("amountCents", o.amountCents());
        m.put("status", o.status());
        m.put("reason", o.reason());
        m.put("createdAt", o.createdAt());
        m.put("updatedAt", o.updatedAt());
        m.put("steps", orders.steps(id));
        return m;
    }

    @ExceptionHandler(OrderService.IdempotencyKeyReused.class)
    ProblemDetail reused(OrderService.IdempotencyKeyReused e) {
        ProblemDetail p = ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_ENTITY, e.getMessage());
        p.setTitle("IdempotencyKeyReused");
        return p;
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail bad(IllegalArgumentException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(org.springframework.web.bind.MissingRequestHeaderException.class)
    ProblemDetail noKey(Exception e) {
        ProblemDetail p = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Idempotency-Key header is required");
        p.setTitle("MissingIdempotencyKey");
        return p;
    }
}
