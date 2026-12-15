package dev.saga.common.messaging;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Messages.StockReserved;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/** Anything unreadable becomes a PoisonMessage (-> dead-letter topic), never a retry loop. */
class IncomingTest {
    ConsumerRecord<String, String> record(String id, String type, String body) {
        ConsumerRecord<String, String> r = new ConsumerRecord<>("inventory.events", 0, 7, "k", body);
        if (id != null) r.headers().add("messageId", id.getBytes(StandardCharsets.UTF_8));
        if (type != null) r.headers().add("type", type.getBytes(StandardCharsets.UTF_8));
        return r;
    }

    @Test
    void readsAWellFormedRecord() {
        UUID order = UUID.randomUUID();
        Incoming in = Incoming.of(record("m1", "StockReserved", "{\"orderId\":\"" + order + "\"}"));
        assertEquals("m1", in.messageId());
        assertEquals(order, in.as(new ObjectMapper(), StockReserved.class).orderId());
    }

    @Test
    void missingHeadersOrBodyArePoison() {
        assertThrows(PoisonMessage.class, () -> Incoming.of(record(null, "StockReserved", "{}")));
        assertThrows(PoisonMessage.class, () -> Incoming.of(record("m1", null, "{}")));
        assertThrows(PoisonMessage.class, () -> Incoming.of(record("m1", "StockReserved", null)));
    }

    @Test
    void badJsonIsPoison() {
        Incoming in = Incoming.of(record("m1", "StockReserved", "not json"));
        assertThrows(PoisonMessage.class, () -> in.as(new ObjectMapper(), StockReserved.class));
    }
}
