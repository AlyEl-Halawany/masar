package io.masar.fulfilment.config;

import io.masar.contracts.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicsConfig {

    @Bean
    public NewTopic ordersPlacedTopic() {
        return TopicBuilder.name(Topics.ORDERS_PLACED).partitions(3).replicas(1).build();
    }

    /** The dead letter topic keeps the same partition count so a failed record stays on its partition. */
    @Bean
    public NewTopic ordersPlacedDeadLetterTopic() {
        return TopicBuilder.name(Topics.ORDERS_PLACED_DLT).partitions(3).replicas(1).build();
    }
}
