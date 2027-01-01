package io.masar.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Order service: the write side of the platform.
 *
 * <p>It accepts orders over HTTP, stores them, and records the corresponding integration event in
 * the same database transaction. A background publisher moves those events to Kafka, so the HTTP
 * request never waits for the broker and no committed order can exist without its event.</p>
 */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
