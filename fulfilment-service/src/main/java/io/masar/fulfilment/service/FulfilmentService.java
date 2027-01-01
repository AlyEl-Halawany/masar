package io.masar.fulfilment.service;

import io.masar.contracts.OrderLine;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.fulfilment.domain.Fulfilment;
import io.masar.fulfilment.domain.FulfilmentRepository;
import io.masar.fulfilment.domain.InventoryRepository;
import io.masar.fulfilment.domain.ProcessedEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

/**
 * Applies an {@link OrderPlacedEvent} exactly once.
 *
 * <p>Kafka gives at-least-once delivery, so this method has to assume it will see the same event
 * twice. It claims the event id first, inside the same transaction that reserves stock and writes
 * the fulfilment; a duplicate claim inserts nothing, and the handler returns without touching
 * inventory.</p>
 */
@Service
public class FulfilmentService {

    private static final Logger log = LoggerFactory.getLogger(FulfilmentService.class);

    private final ProcessedEventRepository processedEvents;
    private final InventoryRepository inventory;
    private final FulfilmentRepository fulfilments;
    private final Clock clock;
    private final Counter fulfilled;
    private final Counter duplicates;

    public FulfilmentService(ProcessedEventRepository processedEvents, InventoryRepository inventory,
                             FulfilmentRepository fulfilments, Clock clock, MeterRegistry meterRegistry) {
        this.processedEvents = processedEvents;
        this.inventory = inventory;
        this.fulfilments = fulfilments;
        this.clock = clock;
        this.fulfilled = Counter.builder("masar.fulfilment.processed")
                .description("Orders fulfilled by this service")
                .register(meterRegistry);
        this.duplicates = Counter.builder("masar.fulfilment.duplicates")
                .description("Redelivered events skipped because they had already been processed")
                .register(meterRegistry);
    }

    @Transactional
    public void handle(OrderPlacedEvent event) {
        if (processedEvents.claim(event.eventId(), Instant.now(clock)) == 0) {
            duplicates.increment();
            log.info("event {} for order {} was already processed, skipping it",
                    event.eventId(), event.orderId());
            return;
        }

        for (OrderLine line : event.lines()) {
            if (inventory.reserve(line.sku(), line.quantity()) == 0) {
                throw new InsufficientStockException(line.sku(), line.quantity());
            }
        }

        fulfilments.save(new Fulfilment(UUID.fromString(event.orderId()), event.eventId(),
                UUID.fromString(event.customerId()), event.totalAmount(), Instant.now(clock)));
        fulfilled.increment();
        log.info("order {} fulfilled, {} line(s), total {}", event.orderId(), event.lines().size(),
                event.totalAmount());
    }
}
