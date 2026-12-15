package dev.saga.common.messaging;

import dev.saga.common.contracts.Topics;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Sends committed outbox rows to Kafka, oldest first. At-least-once:
 *
 * <pre>
 *   BEGIN
 *     GET_LOCK('outbox-relay')          one active relay per service even with several replicas (keeps order)
 *     SELECT … WHERE published_at IS NULL ORDER BY seq LIMIT n FOR UPDATE SKIP LOCKED
 *     send all to Kafka, wait for every ack (idempotent producer, acks=all)
 *     UPDATE outbox SET published_at = now
 *   COMMIT
 * </pre>
 *
 * A crash after the acks and before COMMIT re-sends the batch; consumers drop the repeats through {@link Inbox}.
 */
@Component
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final JdbcTemplate jdbc;
    private final TransactionOperations tx;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectProvider<Tracer> tracer;
    private final int batch;
    private final String lockName;
    private final AtomicLong sent = new AtomicLong(), failures = new AtomicLong();

    public OutboxRelay(JdbcTemplate jdbc, TransactionOperations tx, KafkaTemplate<String, String> kafka,
                       ObjectProvider<Tracer> tracer, @Value("${saga.outbox.batch-size:200}") int batch,
                       @Value("${spring.application.name}") String app) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.tracer = tracer;
        this.batch = batch;
        this.lockName = "outbox-relay-" + app;
    }

    record Row(long seq, String id, String topic, String key, String type, String payload, String traceparent) {}

    @Scheduled(fixedDelayString = "${saga.outbox.interval:PT0.05S}")
    public void tick() {
        try {
            while (publishBatch() == batch) {
                // keep draining while there is a full batch
            }
        } catch (RuntimeException e) {
            failures.incrementAndGet();
            log.warn("Outbox relay failed, rows stay unpublished and are retried: {}", e.toString());
        }
    }

    public int publishBatch() {
        Integer n = tx.execute(s -> {
            Integer locked = jdbc.queryForObject("SELECT GET_LOCK(?, 0)", Integer.class, lockName);
            if (locked == null || locked != 1) return 0;
            try {
                List<Row> rows = jdbc.query("""
                        SELECT seq, id, topic, msg_key, type, payload, traceparent FROM outbox
                        WHERE published_at IS NULL ORDER BY seq LIMIT ? FOR UPDATE SKIP LOCKED""",
                        (rs, i) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4),
                                rs.getString(5), rs.getString(6), rs.getString(7)), batch);
                if (rows.isEmpty()) return 0;
                List<CompletableFuture<?>> acks = new ArrayList<>(rows.size());
                for (Row r : rows) acks.add(send(r));
                CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
                jdbc.batchUpdate("UPDATE outbox SET published_at = CURRENT_TIMESTAMP(3) WHERE seq = ?",
                        rows.stream().map(r -> new Object[]{r.seq()}).toList());
                return rows.size();
            } catch (Exception e) {
                throw new IllegalStateException("publish failed: " + e.getMessage(), e);
            } finally {
                jdbc.queryForObject("SELECT RELEASE_LOCK(?)", Integer.class, lockName);
            }
        });
        int count = n == null ? 0 : n;
        sent.addAndGet(count);
        return count;
    }

    /** Sends one row; if it carries a trace context, the producer span becomes part of that trace. */
    private CompletableFuture<?> send(Row r) {
        ProducerRecord<String, String> rec = new ProducerRecord<>(r.topic(), r.key(), r.payload());
        rec.headers().add(Topics.HEADER_MESSAGE_ID, r.id().getBytes(StandardCharsets.UTF_8));
        rec.headers().add(Topics.HEADER_TYPE, r.type().getBytes(StandardCharsets.UTF_8));
        Tracer t = tracer.getIfAvailable();
        String[] tp = r.traceparent() == null ? null : r.traceparent().split("-");
        if (t == null || tp == null || tp.length < 4) return kafka.send(rec);
        TraceContext parent = t.traceContextBuilder().traceId(tp[1]).spanId(tp[2]).sampled(true).build();
        Span span = t.spanBuilder().setParent(parent).name("outbox relay " + r.type()).start();
        try (Tracer.SpanInScope ignored = t.withSpan(span)) {
            return kafka.send(rec);
        } finally {
            span.end();
        }
    }

    public long sent() { return sent.get(); }
    public long failures() { return failures.get(); }
}
