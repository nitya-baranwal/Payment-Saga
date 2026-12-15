package dev.saga.inventory;

import dev.saga.common.messaging.OutboxRelay;
import jakarta.validation.constraints.Min;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/inventory")
public class InventoryController {
    private final JdbcTemplate jdbc;
    private final InventoryCommandListener listener;
    private final OutboxRelay relay;

    public InventoryController(JdbcTemplate jdbc, InventoryCommandListener listener, OutboxRelay relay) {
        this.jdbc = jdbc;
        this.listener = listener;
        this.relay = relay;
    }

    @GetMapping
    public List<Map<String, Object>> products() {
        return jdbc.queryForList("SELECT sku, name, total, available, allocated FROM products ORDER BY sku");
    }

    public record SetTotal(@Min(0) int total) {}

    /** Restock: total changes, allocated stays, available = total - allocated. */
    @PutMapping("/{sku}")
    public ResponseEntity<Map<String, Object>> setTotal(@PathVariable String sku, @RequestBody SetTotal body) {
        int n = jdbc.update("UPDATE products SET total = ?, available = ? - allocated WHERE sku = ? AND ? >= allocated",
                body.total(), body.total(), sku, body.total());
        if (n == 0) return ResponseEntity.unprocessableEntity().body(Map.of("error", "unknown sku or total below allocated"));
        return ResponseEntity.ok(jdbc.queryForMap("SELECT sku, name, total, available, allocated FROM products WHERE sku = ?", sku));
    }

    /** Invariants an operator (or the load test) can check at any time. */
    @GetMapping("/check")
    public Map<String, Object> check() {
        Map<String, Object> m = jdbc.queryForMap("""
                SELECT (SELECT COUNT(*) FROM products WHERE available + allocated <> total OR available < 0) AS broken_products,
                       (SELECT COALESCE(SUM(allocated), 0) FROM products) AS allocated_units,
                       (SELECT COUNT(*) FROM reservations WHERE status = 'RESERVED') AS live_reservations,
                       (SELECT COUNT(*) FROM reservations WHERE status = 'REJECTED') AS rejected,
                       (SELECT COUNT(*) FROM reservations WHERE status = 'RELEASED') AS released""");
        m.put("handled", listener.handled.get());
        m.put("duplicatesSkipped", listener.duplicates.get());
        m.put("outboxSent", relay.sent());
        return m;
    }
}
