package dev.saga.common.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Topics;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/** A received Kafka record: its message id, type and JSON body. Bad records become {@link PoisonMessage}. */
public record Incoming(String messageId, String type, String key, String payload, String topic, int partition,
                       long offset) {

    public static Incoming of(ConsumerRecord<String, String> r) {
        String id = header(r, Topics.HEADER_MESSAGE_ID), type = header(r, Topics.HEADER_TYPE);
        if (id == null || type == null || r.value() == null) {
            throw new PoisonMessage("missing messageId/type header or body at " + r.topic() + "-" + r.partition() + "@" + r.offset());
        }
        return new Incoming(id, type, r.key(), r.value(), r.topic(), r.partition(), r.offset());
    }

    public <T> T as(ObjectMapper json, Class<T> type) {
        try {
            return json.readValue(payload, type);
        } catch (Exception e) {
            throw new PoisonMessage("cannot read " + this.type + " as " + type.getSimpleName() + ": " + e.getMessage());
        }
    }

    private static String header(ConsumerRecord<String, String> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
