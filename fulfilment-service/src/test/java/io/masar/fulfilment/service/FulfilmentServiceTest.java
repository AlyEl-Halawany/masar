package io.masar.fulfilment.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.masar.contracts.OrderLine;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.fulfilment.domain.Fulfilment;
import io.masar.fulfilment.domain.FulfilmentRepository;
import io.masar.fulfilment.domain.InventoryRepository;
import io.masar.fulfilment.domain.ProcessedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FulfilmentServiceTest {

    private static final Instant NOW = Instant.parse("2027-01-02T09:45:00Z");

    private final ProcessedEventRepository processedEvents = mock(ProcessedEventRepository.class);
    private final InventoryRepository inventory = mock(InventoryRepository.class);
    private final FulfilmentRepository fulfilments = mock(FulfilmentRepository.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    private final FulfilmentService service = new FulfilmentService(processedEvents, inventory, fulfilments,
            Clock.fixed(NOW, ZoneOffset.UTC), meters);

    private OrderPlacedEvent event;

    @BeforeEach
    void setUp() {
        event = new OrderPlacedEvent("event-1", UUID.randomUUID().toString(), UUID.randomUUID().toString(),
                List.of(new OrderLine("SKU-KEYBOARD", 2, new BigDecimal("49.90"))),
                new BigDecimal("99.80"), NOW);
    }

    @Test
    void reservesStockAndRecordsTheFulfilment() {
        when(processedEvents.claim(eq("event-1"), eq(NOW))).thenReturn(1);
        when(inventory.reserve("SKU-KEYBOARD", 2)).thenReturn(1);

        service.handle(event);

        ArgumentCaptor<Fulfilment> saved = ArgumentCaptor.forClass(Fulfilment.class);
        verify(fulfilments).save(saved.capture());
        assertThat(saved.getValue().getOrderId().toString()).isEqualTo(event.orderId());
        assertThat(saved.getValue().getEventId()).isEqualTo("event-1");
        assertThat(saved.getValue().getFulfilledAt()).isEqualTo(NOW);
        assertThat(meters.counter("masar.fulfilment.processed").count()).isEqualTo(1.0);
    }

    @Test
    void ignoresAnEventThatWasAlreadyClaimed() {
        when(processedEvents.claim(anyString(), any(Instant.class))).thenReturn(0);

        service.handle(event);

        verify(inventory, never()).reserve(anyString(), anyInt());
        verify(fulfilments, never()).save(any(Fulfilment.class));
        assertThat(meters.counter("masar.fulfilment.duplicates").count()).isEqualTo(1.0);
    }

    @Test
    void failsWhenStockIsNotAvailable() {
        when(processedEvents.claim(anyString(), any(Instant.class))).thenReturn(1);
        when(inventory.reserve("SKU-KEYBOARD", 2)).thenReturn(0);

        assertThatThrownBy(() -> service.handle(event))
                .isInstanceOf(InsufficientStockException.class)
                .hasMessageContaining("SKU-KEYBOARD");

        verify(fulfilments, never()).save(any(Fulfilment.class));
    }
}
