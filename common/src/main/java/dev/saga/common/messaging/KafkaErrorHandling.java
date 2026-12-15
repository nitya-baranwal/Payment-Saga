package dev.saga.common.messaging;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Two kinds of failure, two answers:
 * <ul>
 *   <li><b>Transient</b> (database down, deadlock, timeout): retry the SAME record in place with exponential backoff
 *       (200 ms .. 5 s), forever. The partition waits, so per-order message order is never broken.</li>
 *   <li><b>Poison</b> ({@link PoisonMessage}: unreadable): no retry. Published to {@code <topic>.DLT} with the error
 *       in headers, and the partition moves on.</li>
 * </ul>
 */
@Configuration
public class KafkaErrorHandling {

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        DeadLetterPublishingRecoverer dlt = new DeadLetterPublishingRecoverer(template,
                (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", -1));
        ExponentialBackOff backOff = new ExponentialBackOff(200, 2.0);
        backOff.setMaxInterval(5_000);          // and no max elapsed time: retry until the dependency is back
        DefaultErrorHandler handler = new DefaultErrorHandler(dlt, backOff);
        handler.addNotRetryableExceptions(PoisonMessage.class);
        return handler;
    }
}
