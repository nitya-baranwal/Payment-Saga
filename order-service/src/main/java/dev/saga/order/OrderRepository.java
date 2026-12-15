package dev.saga.order;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class OrderRepository {
    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public record Order(UUID id, String customerId, String items, long amountCents, OrderStatus status, String reason,
                        Instant createdAt, Instant updatedAt) {}

    public void insert(UUID id, String customerId, String itemsJson, long amount, Instant now, Instant deadline) {
        jdbc.update("""
                INSERT INTO orders(id, customer_id, items, amount_cents, status, deadline_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'STOCK_PENDING', ?, ?, ?)""", id.toString(), customerId, itemsJson, amount,
                ts(deadline), ts(now), ts(now));
    }

    /**
     * Compare-and-set transition: only succeeds if the order is still in {@code from}. Kafka redeliveries, late
     * replies and the timeout sweeper can all race for the same order; exactly one of them wins each step.
     */
    public boolean transition(UUID id, OrderStatus from, OrderStatus to, String reason, Instant now, Instant deadline) {
        return jdbc.update("""
                UPDATE orders SET status = ?, reason = COALESCE(?, reason), deadline_at = ?, updated_at = ?
                WHERE id = ? AND status = ?""", to.name(), reason, deadline == null ? null : ts(deadline), ts(now),
                id.toString(), from.name()) == 1;
    }

    public void step(UUID id, String step, String detail, Instant at) {
        jdbc.update("INSERT INTO order_steps(order_id, at, step, detail) VALUES (?, ?, ?, ?)", id.toString(), ts(at), step, detail);
    }

    public Optional<Order> find(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id = ?", (rs, i) -> new Order(UUID.fromString(rs.getString("id")),
                rs.getString("customer_id"), rs.getString("items"), rs.getLong("amount_cents"),
                OrderStatus.valueOf(rs.getString("status")), rs.getString("reason"),
                rs.getTimestamp("created_at").toInstant(), rs.getTimestamp("updated_at").toInstant()), id.toString())
                .stream().findFirst();
    }

    public List<Map<String, Object>> steps(UUID id) {
        return jdbc.queryForList("SELECT at, step, detail FROM order_steps WHERE order_id = ? ORDER BY id", id.toString());
    }

    public record Due(UUID id, OrderStatus status) {}

    public List<Due> overdue(Instant now, int limit) {
        return jdbc.query("""
                SELECT id, status FROM orders WHERE deadline_at <= ? AND status IN ('STOCK_PENDING', 'PAYMENT_PENDING')
                ORDER BY deadline_at LIMIT ?""", (rs, i) -> new Due(UUID.fromString(rs.getString(1)),
                OrderStatus.valueOf(rs.getString(2))), ts(now), limit);
    }

    private static Timestamp ts(Instant i) {
        return Timestamp.from(i);
    }
}
