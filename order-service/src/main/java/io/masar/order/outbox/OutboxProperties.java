package io.masar.order.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Tuning for the outbox publisher.
 *
 * @param pollInterval how long the publisher waits between passes
 * @param batchSize    maximum number of entries locked per pass
 * @param sendTimeout  how long to wait for the broker to acknowledge a single send
 */
@ConfigurationProperties(prefix = "masar.outbox")
public record OutboxProperties(Duration pollInterval, Integer batchSize, Duration sendTimeout) {

    public OutboxProperties {
        pollInterval = pollInterval == null ? Duration.ofMillis(500) : pollInterval;
        batchSize = batchSize == null || batchSize <= 0 ? 100 : batchSize;
        sendTimeout = sendTimeout == null ? Duration.ofSeconds(10) : sendTimeout;
    }
}
