package dev.saga.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Messages.Item;
import dev.saga.common.contracts.Messages.ReserveStock;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.OutboxWriter;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Creating an order = one transaction { idempotency key + order row + first saga step + ReserveStock in the outbox }.
 *
 * <p><b>Idempotency-Key</b> (like Stripe): the client sends a unique key per logical purchase. A retry with the same
 * key and the same body returns the original order instead of creating a second one. Same key with a different
 * body is a client bug: 422. Two concurrent requests with the same key: the second INSERT waits on the first's
 * row lock, then hits the duplicate and returns the first's order.
 */
@Service
public class OrderService {
    private final JdbcTemplate jdbc;
    private final TransactionOperations tx;
    private final OrderRepository orders;
    private final OutboxWriter outbox;
    private final SagaOrchestrator saga;
    private final ObjectMapper json;
    private final Clock clock;

    public OrderService(JdbcTemplate jdbc, TransactionOperations tx, OrderRepository orders, OutboxWriter outbox,
                        SagaOrchestrator saga, ObjectMapper json, Clock clock) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.orders = orders;
        this.outbox = outbox;
        this.saga = saga;
        this.json = json;
        this.clock = clock;
    }

    public record Created(UUID orderId, boolean replayed) {}

    public static class IdempotencyKeyReused extends RuntimeException {
        IdempotencyKeyReused(String key) {
            super("Idempotency-Key " + key + " was already used with a different request body");
        }
    }

    public Created create(String idempotencyKey, String customerId, List<Item> items) {
        Map<String, Integer> prices = prices();
        long amount = 0;
        for (Item i : items) {
            Integer p = prices.get(i.sku());
            if (p == null) throw new IllegalArgumentException("unknown sku " + i.sku());
            amount += (long) p * i.qty();
        }
        String hash = hash(customerId, items);
        UUID id = UUID.randomUUID();
        long total = amount;
        try {
            tx.executeWithoutResult(s -> {
                jdbc.update("INSERT INTO idempotency_keys(idem_key, request_hash, order_id) VALUES (?, ?, ?)",
                        idempotencyKey, hash, id.toString());
                Instant now = clock.instant();
                orders.insert(id, customerId, write(items), total, now, saga.stockDeadline(now));
                orders.step(id, "STOCK_PENDING", "order created, " + total + " cents", now);
                outbox.append(Topics.INVENTORY_COMMANDS, id, new ReserveStock(id, items));
                orders.step(id, "SENT", "ReserveStock -> " + Topics.INVENTORY_COMMANDS, now);
            });
            return new Created(id, false);
        } catch (DuplicateKeyException e) {
            Map<String, Object> prior = jdbc.queryForMap("SELECT request_hash, order_id FROM idempotency_keys WHERE idem_key = ?",
                    idempotencyKey);
            if (!hash.equals(prior.get("request_hash"))) throw new IdempotencyKeyReused(idempotencyKey);
            return new Created(UUID.fromString((String) prior.get("order_id")), true);
        }
    }

    public boolean cancel(UUID id) {
        return Boolean.TRUE.equals(tx.execute(s -> saga.cancel(id)));
    }

    Map<String, Integer> prices() {
        return jdbc.query("SELECT sku, price_cents FROM prices", rs -> {
            Map<String, Integer> m = new java.util.HashMap<>();
            while (rs.next()) m.put(rs.getString(1), rs.getInt(2));
            return m;
        });
    }

    /** Canonical form: same customer + same items (in any order) = same hash. */
    static String hash(String customerId, List<Item> items) {
        String canonical = customerId + "|" + items.stream().map(i -> i.sku() + "x" + i.qty()).sorted()
                .collect(Collectors.joining(","));
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private String write(Object o) {
        try {
            return json.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
