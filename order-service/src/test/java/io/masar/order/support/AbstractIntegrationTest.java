package io.masar.order.support;

import io.masar.contracts.Topics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Base class for tests that need the real infrastructure: PostgreSQL for the schema the production
 * code validates against, and a real Kafka broker for the outbox.
 *
 * <p>The outbox publisher is parked far in the future by default so a test only publishes when it
 * asks to. Tests that need the publisher drive it directly.</p>
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.admin.fail-fast=false",
        "masar.outbox.poll-interval=1h",
        "masar.outbox.initial-delay=1h"
})
@EmbeddedKafka(partitions = 3, topics = {Topics.ORDERS_PLACED, Topics.ORDERS_PLACED_DLT})
public abstract class AbstractIntegrationTest {

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        String url = EmbeddedPostgresSupport.freshDatabaseUrl("masar_orders_test");
        registry.add("spring.datasource.url", () -> url);
        registry.add("spring.datasource.username", () -> "postgres");
        registry.add("spring.datasource.password", () -> "");
    }
}
