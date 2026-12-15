package dev.saga.order;

import static org.junit.jupiter.api.Assertions.*;

import dev.saga.common.contracts.Messages.Item;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Idempotency-Key reuse is detected by comparing a canonical hash of the request. */
class RequestHashTest {
    @Test
    void itemOrderDoesNotMatter() {
        assertEquals(OrderService.hash("priya", List.of(new Item("PS5", 1), new Item("XBOX", 2))),
                OrderService.hash("priya", List.of(new Item("XBOX", 2), new Item("PS5", 1))));
    }

    @Test
    void anyRealDifferenceChangesTheHash() {
        String base = OrderService.hash("priya", List.of(new Item("PS5", 1)));
        assertNotEquals(base, OrderService.hash("priya", List.of(new Item("PS5", 2))));
        assertNotEquals(base, OrderService.hash("bob", List.of(new Item("PS5", 1))));
        assertNotEquals(base, OrderService.hash("priya", List.of(new Item("XBOX", 1))));
    }
}
