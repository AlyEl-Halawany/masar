package io.masar.order.service;

import io.masar.contracts.OrderLine;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.contracts.Topics;
import io.masar.order.api.dto.CreateOrderRequest;
import io.masar.order.api.dto.OrderLineRequest;
import io.masar.order.api.dto.OrderResponse;
import io.masar.order.domain.Order;
import io.masar.order.domain.OrderRepository;
import io.masar.order.outbox.OutboxWriter;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderServiceTest {

    private static final Instant NOW = Instant.parse("2027-01-02T09:30:00Z");
    private static final UUID CUSTOMER = UUID.fromString("6f1c8b90-1c9f-4b8a-9f9a-8f3f4f3a1d21");

    private final OrderRepository orderRepository = mock(OrderRepository.class);
    private final OutboxWriter outboxWriter = mock(OutboxWriter.class);
    private final OrderService orderService = new OrderService(orderRepository, outboxWriter,
            Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void storesTheOrderAndItsEventInTheSameUnitOfWork() {
        OrderResponse response = orderService.placeOrder(new CreateOrderRequest(CUSTOMER, List.of(
                new OrderLineRequest("SKU-KEYBOARD", 2, new BigDecimal("49.90")),
                new OrderLineRequest("SKU-MOUSE", 1, new BigDecimal("19.50")))));

        verify(orderRepository).save(any(Order.class));

        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(outboxWriter).append(eq("Order"), eq(response.id().toString()), eq("OrderPlaced"),
                eq(Topics.ORDERS_PLACED), payload.capture(), eq(NOW));

        OrderPlacedEvent event = (OrderPlacedEvent) payload.getValue();
        assertThat(event.orderId()).isEqualTo(response.id().toString());
        assertThat(event.customerId()).isEqualTo(CUSTOMER.toString());
        assertThat(event.occurredAt()).isEqualTo(NOW);
        assertThat(event.totalAmount()).isEqualByComparingTo("119.30");
        assertThat(event.lines()).extracting(OrderLine::sku).containsExactly("SKU-KEYBOARD", "SKU-MOUSE");
        assertThat(event.lines()).extracting(OrderLine::quantity).containsExactly(2, 1);
    }

    @Test
    void newOrdersStartPendingUntilTheBrokerAcknowledgesThem() {
        OrderResponse response = orderService.placeOrder(new CreateOrderRequest(CUSTOMER,
                List.of(new OrderLineRequest("SKU-DOCK", 1, new BigDecimal("129.00")))));

        assertThat(response.status()).isEqualTo("PENDING");
        assertThat(response.totalAmount()).isEqualByComparingTo("129.00");
    }

    @Test
    void reportsMissingOrdersAsNotFound() {
        UUID missing = UUID.randomUUID();
        when(orderRepository.findWithLinesById(missing)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orderService.getOrder(missing))
                .isInstanceOf(OrderNotFoundException.class)
                .hasMessageContaining(missing.toString());
    }
}
