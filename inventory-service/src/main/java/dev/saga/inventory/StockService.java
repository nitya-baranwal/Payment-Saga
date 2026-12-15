package dev.saga.inventory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Messages.*;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.OutboxWriter;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Stock per SKU: total = available + allocated (allocated = held or sold by orders). Every handler runs inside the
 * caller's transaction together with the inbox row and the outbox reply.
 *
 * <p>Idempotency without the inbox too: a reservation row per orderId remembers what happened, so a repeated
 * command gets the same answer, and a Release that arrives for an unknown order leaves a RELEASED tombstone so a
 * late Reserve for that order is refused instead of locking stock forever.
 */
@Service
public class StockService {
    private final JdbcTemplate jdbc;
    private final OutboxWriter outbox;
    private final ObjectMapper json;

    public StockService(JdbcTemplate jdbc, OutboxWriter outbox, ObjectMapper json) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.json = json;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void reserve(ReserveStock cmd) {
        String status = currentStatus(cmd.orderId());
        if (status != null) { // duplicate command or reserve-after-release: answer from what we already decided
            reply(cmd.orderId(), "RESERVED".equals(status) ? new StockReserved(cmd.orderId())
                    : new StockRejected(cmd.orderId(), "RELEASED".equals(status) ? "ALREADY_RELEASED" : "REJECTED_BEFORE"));
            return;
        }
        // Merge duplicate SKUs and lock rows in a fixed (sorted) order: two orders can never deadlock each other.
        Map<String, Integer> want = new TreeMap<>();
        for (Item i : cmd.items()) {
            if (i.qty() < 1) {
                reject(cmd, "BAD_QUANTITY");
                return;
            }
            want.merge(i.sku(), i.qty(), Integer::sum);
        }
        Map<String, Integer> have = new TreeMap<>();
        for (String sku : want.keySet()) {
            jdbc.query("SELECT available FROM products WHERE sku = ? FOR UPDATE",
                    rs -> { have.put(sku, rs.getInt(1)); }, sku);
        }
        for (var e : want.entrySet()) {
            Integer available = have.get(e.getKey());
            if (available == null) { reject(cmd, "UNKNOWN_SKU " + e.getKey()); return; }
            if (available < e.getValue()) { reject(cmd, "OUT_OF_STOCK " + e.getKey()); return; }
        }
        for (var e : want.entrySet()) {
            jdbc.update("UPDATE products SET available = available - ?, allocated = allocated + ? WHERE sku = ?",
                    e.getValue(), e.getValue(), e.getKey());
        }
        jdbc.update("INSERT INTO reservations(order_id, items, status) VALUES (?, ?, 'RESERVED')",
                cmd.orderId().toString(), write(want));
        reply(cmd.orderId(), new StockReserved(cmd.orderId()));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void release(ReleaseStock cmd) {
        String status = currentStatus(cmd.orderId());
        if (status == null) {
            // Release before (or instead of) reserve, e.g. the saga timed out: leave a tombstone.
            jdbc.update("INSERT INTO reservations(order_id, items, status) VALUES (?, '{}', 'RELEASED')", cmd.orderId().toString());
        } else if ("RESERVED".equals(status)) {
            Map<String, Integer> items = read(jdbc.queryForObject(
                    "SELECT items FROM reservations WHERE order_id = ?", String.class, cmd.orderId().toString()));
            for (var e : items.entrySet()) { // TreeMap: sorted, same lock order as reserve
                jdbc.update("UPDATE products SET available = available + ?, allocated = allocated - ? WHERE sku = ?",
                        e.getValue(), e.getValue(), e.getKey());
            }
            jdbc.update("UPDATE reservations SET status = 'RELEASED', updated_at = CURRENT_TIMESTAMP(3) WHERE order_id = ?",
                    cmd.orderId().toString());
        }
        reply(cmd.orderId(), new StockReleased(cmd.orderId())); // already released or rejected: same answer
    }

    private void reject(ReserveStock cmd, String reason) {
        jdbc.update("INSERT INTO reservations(order_id, items, status, reason) VALUES (?, '{}', 'REJECTED', ?)",
                cmd.orderId().toString(), reason);
        reply(cmd.orderId(), new StockRejected(cmd.orderId(), reason));
    }

    private String currentStatus(UUID orderId) {
        List<String> s = jdbc.queryForList("SELECT status FROM reservations WHERE order_id = ? FOR UPDATE",
                String.class, orderId.toString());
        return s.isEmpty() ? null : s.get(0);
    }

    private void reply(UUID orderId, Object event) {
        outbox.append(Topics.INVENTORY_EVENTS, orderId, event);
    }

    private String write(Map<String, Integer> m) {
        try {
            return json.writeValueAsString(m);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private Map<String, Integer> read(String s) {
        try {
            return new TreeMap<>(json.readValue(s, new TypeReference<Map<String, Integer>>() {}));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
