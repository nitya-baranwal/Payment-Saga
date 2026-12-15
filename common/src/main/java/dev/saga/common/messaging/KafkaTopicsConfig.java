package dev.saga.common.messaging;

import dev.saga.common.contracts.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/** Declares every topic (idempotent: KafkaAdmin creates missing ones at startup). Keyed by orderId. */
@Configuration
public class KafkaTopicsConfig {
    @Bean
    KafkaAdmin.NewTopics sagaTopics(@Value("${saga.kafka.partitions:6}") int partitions,
                                    @Value("${saga.kafka.replicas:1}") short replicas) {
        String[] names = {Topics.INVENTORY_COMMANDS, Topics.INVENTORY_EVENTS, Topics.PAYMENT_COMMANDS,
                Topics.PAYMENT_EVENTS, Topics.ORDER_EVENTS, Topics.PAYMENT_VOIDS};
        NewTopic[] all = new NewTopic[names.length * 2];
        for (int i = 0; i < names.length; i++) {
            all[2 * i] = TopicBuilder.name(names[i]).partitions(partitions).replicas(replicas).build();
            all[2 * i + 1] = TopicBuilder.name(names[i] + ".DLT").partitions(1).replicas(replicas).build();
        }
        return new KafkaAdmin.NewTopics(all);
    }
}
