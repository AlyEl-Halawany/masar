package io.masar.order.config;

import io.masar.contracts.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the topics the order service writes to.
 *
 * <p>Declaring them from the application keeps a fresh environment working without a manual
 * {@code kafka-topics.sh} step. In a managed cluster the same names would be provisioned by
 * infrastructure instead, and this configuration would simply find them already present.</p>
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public NewTopic ordersPlacedTopic() {
        return TopicBuilder.name(Topics.ORDERS_PLACED)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
