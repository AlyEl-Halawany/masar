package io.masar.order.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.masar.order.domain.Order;
import io.masar.order.domain.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Moves committed outbox entries onto Kafka.
 *
 * <p>Each pass locks a batch of unpublished rows, sends them one at a time and marks the ones the
 * broker acknowledged. A failed send leaves its row unpublished, so the next pass tries again. That
 * makes delivery at-least-once: a crash between the broker's acknowledgement and the commit of
 * {@code published_at} republishes an event, which is why every consumer has to deduplicate on
 * {@code eventId}.</p>
 *
 * <p>The publisher stops at the first failure rather than skipping past it. Skipping would let a
 * later event for the same order overtake the one that failed, and out-of-order events are far more
 * expensive to handle than a short delay.</p>
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxProperties properties;
    private final Counter published;
    private final Counter failed;

    public OutboxPublisher(OutboxRepository outboxRepository, OrderRepository orderRepository,
                           KafkaTemplate<String, String> kafkaTemplate, OutboxProperties properties,
                           MeterRegistry meterRegistry) {
        this.outboxRepository = outboxRepository;
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.published = Counter.builder("masar.outbox.published")
                .description("Outbox entries acknowledged by the broker")
                .register(meterRegistry);
        this.failed = Counter.builder("masar.outbox.publish.failures")
                .description("Outbox publish attempts that failed and will be retried")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${masar.outbox.poll-interval:500ms}",
            initialDelayString = "${masar.outbox.initial-delay:2000ms}")
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEntry> batch = outboxRepository.lockUnpublished(properties.batchSize());
        if (batch.isEmpty()) {
            return;
        }
        log.debug("publishing {} outbox entries", batch.size());
        for (OutboxEntry entry : batch) {
            if (!publish(entry)) {
                break;
            }
        }
    }

    private boolean publish(OutboxEntry entry) {
        try {
            kafkaTemplate.send(entry.getTopic(), entry.getAggregateId(), entry.getPayload())
                    .get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            entry.markPublished(Instant.now());
            markOrderPlaced(entry);
            published.increment();
            log.info("published outbox entry {} to {} (aggregate {})", entry.getId(), entry.getTopic(),
                    entry.getAggregateId());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            entry.recordFailure("interrupted while publishing");
            failed.increment();
            return false;
        } catch (Exception e) {
            Throwable cause = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
            entry.recordFailure(cause.getClass().getSimpleName() + ": " + cause.getMessage());
            failed.increment();
            log.warn("outbox entry {} could not be published, it stays queued for the next pass: {}",
                    entry.getId(), cause.toString());
            return false;
        }
    }

    private void markOrderPlaced(OutboxEntry entry) {
        if (!OutboxEntry.AGGREGATE_ORDER.equals(entry.getAggregateType())) {
            return;
        }
        orderRepository.findById(UUID.fromString(entry.getAggregateId())).ifPresent(Order::markPlaced);
    }
}
