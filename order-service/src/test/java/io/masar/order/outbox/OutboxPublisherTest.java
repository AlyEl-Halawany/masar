package io.masar.order.outbox;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.masar.contracts.Topics;
import io.masar.order.domain.Order;
import io.masar.order.domain.OrderRepository;
import io.masar.order.domain.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPublisherTest {

    private static final String ORDER_ID = "0f2f9e0c-5c0a-4d61-9d5b-9a7c0e2b1f34";

    private final OutboxRepository outboxRepository = mock(OutboxRepository.class);
    private final OrderRepository orderRepository = mock(OrderRepository.class);
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    private final OutboxPublisher publisher = new OutboxPublisher(outboxRepository, orderRepository,
            kafkaTemplate, new OutboxProperties(Duration.ofMillis(100), 10, Duration.ofSeconds(1)), meters);

    private OutboxEntry entry;

    @BeforeEach
    void setUp() {
        entry = new OutboxEntry("Order", ORDER_ID, "OrderPlaced", Topics.ORDERS_PLACED,
                "{\"orderId\":\"" + ORDER_ID + "\"}", Instant.now());
        when(outboxRepository.lockUnpublished(10)).thenReturn(List.of(entry));
    }

    @Test
    void marksTheEntryAndTheOrderOnceTheBrokerAcknowledges() {
        when(kafkaTemplate.send(eq(Topics.ORDERS_PLACED), eq(ORDER_ID), anyString()))
                .thenReturn(CompletableFuture.<SendResult<String, String>>completedFuture(null));
        Order order = new Order(UUID.fromString(ORDER_ID), UUID.randomUUID(), Instant.now());
        when(orderRepository.findById(UUID.fromString(ORDER_ID))).thenReturn(Optional.of(order));

        publisher.publishPendingEvents();

        assertThat(entry.getPublishedAt()).isNotNull();
        assertThat(entry.getAttempts()).isZero();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PLACED);
        assertThat(meters.counter("masar.outbox.published").count()).isEqualTo(1.0);
    }

    @Test
    void keepsTheEntryQueuedWhenTheBrokerRejectsTheSend() {
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new TimeoutException("broker unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(failed);

        publisher.publishPendingEvents();

        assertThat(entry.getPublishedAt()).isNull();
        assertThat(entry.getAttempts()).isEqualTo(1);
        assertThat(entry.getLastError()).contains("broker unavailable");
        assertThat(meters.counter("masar.outbox.publish.failures").count()).isEqualTo(1.0);
    }

    @Test
    void stopsTheBatchAtTheFirstFailureSoLaterEventsCannotOvertake() {
        OutboxEntry second = new OutboxEntry("Order", UUID.randomUUID().toString(), "OrderPlaced",
                Topics.ORDERS_PLACED, "{}", Instant.now());
        when(outboxRepository.lockUnpublished(10)).thenReturn(List.of(entry, second));
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new TimeoutException("broker unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(failed);

        publisher.publishPendingEvents();

        verify(kafkaTemplate, times(1)).send(anyString(), anyString(), anyString());
        assertThat(second.getPublishedAt()).isNull();
        assertThat(second.getAttempts()).isZero();
    }

    @Test
    void doesNothingWhenTheOutboxIsEmpty() {
        when(outboxRepository.lockUnpublished(10)).thenReturn(List.of());

        publisher.publishPendingEvents();

        verify(kafkaTemplate, times(0)).send(anyString(), anyString(), anyString());
    }
}
