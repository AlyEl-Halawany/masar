package io.masar.fulfilment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Fulfilment service: the read side of the platform.
 *
 * <p>It consumes {@code OrderPlaced} events, reserves stock for each line and records the
 * fulfilment. Every handler is idempotent on the event id, because the producer guarantees
 * at-least-once delivery and the broker guarantees nothing at all about duplicates.</p>
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class FulfilmentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(FulfilmentServiceApplication.class, args);
    }
}
