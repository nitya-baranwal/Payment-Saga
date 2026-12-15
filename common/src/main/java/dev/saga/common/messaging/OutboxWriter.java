package dev.saga.common.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional outbox: a message is written to the service's own database in the SAME transaction as the state
 * change it describes, so "state changed" and "message will be sent" are one atomic fact. {@link OutboxRelay}
 * sends it to Kafka afterwards. The current trace context is saved with it, so the trace continues across the
 * asynchronous hop.
 */
@Component
public class OutboxWriter {
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final ObjectProvider<Tracer> tracer;

    public OutboxWriter(JdbcTemplate jdbc, ObjectMapper json, ObjectProvider<Tracer> tracer) {
        this.jdbc = jdbc;
        this.json = json;
        this.tracer = tracer;
    }

    /** MANDATORY: throws if called outside a transaction, which would break the atomicity guarantee. */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID append(String topic, UUID key, Object message) {
        UUID id = UUID.randomUUID();
        try {
            jdbc.update("INSERT INTO outbox(id, topic, msg_key, type, payload, traceparent) VALUES (?, ?, ?, ?, ?, ?)",
                    id.toString(), topic, key.toString(), message.getClass().getSimpleName(),
                    json.writeValueAsString(message), traceparent());
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialise " + message, e);
        }
        return id;
    }

    /** W3C traceparent of the current span, e.g. 00-{traceId}-{spanId}-01, or null outside a trace. */
    private String traceparent() {
        Tracer t = tracer.getIfAvailable();
        Span span = t == null ? null : t.currentSpan();
        if (span == null) return null;
        return "00-" + span.context().traceId() + "-" + span.context().spanId() + "-01";
    }
}
