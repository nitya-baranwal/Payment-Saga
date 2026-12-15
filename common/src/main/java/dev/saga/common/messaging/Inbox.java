package dev.saga.common.messaging;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer. Kafka delivers at least once (a crash between processing and committing the offset
 * redelivers), and the outbox relay can send a message twice. Recording the message id in the SAME transaction
 * as the handler's state change makes the effect happen exactly once.
 */
@Component
public class Inbox {
    private final JdbcTemplate jdbc;

    public Inbox(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** True the first time this consumer sees messageId; false for a repeat (the caller must then do nothing). */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstTime(String consumer, String messageId) {
        return jdbc.update("INSERT IGNORE INTO inbox(consumer, message_id) VALUES (?, ?)", consumer, messageId) == 1;
    }
}
