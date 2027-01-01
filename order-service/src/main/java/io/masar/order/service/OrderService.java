package io.masar.order.service;

import io.masar.contracts.OrderLine;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.contracts.Topics;
import io.masar.order.api.dto.CreateOrderRequest;
import io.masar.order.api.dto.OrderLineRequest;
import io.masar.order.api.dto.OrderResponse;
import io.masar.order.domain.Order;
import io.masar.order.domain.OrderRepository;
import io.masar.order.outbox.OutboxEntry;
import io.masar.order.outbox.OutboxWriter;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Application service for placing and reading orders. */
@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxWriter outboxWriter;
    private final Clock clock;

    public OrderService(OrderRepository orderRepository, OutboxWriter outboxWriter, Clock clock) {
        this.orderRepository = orderRepository;
        this.outboxWriter = outboxWriter;
        this.clock = clock;
    }

    /**
     * Stores a new order and records its {@link OrderPlacedEvent} in the outbox.
     *
     * <p>Both writes happen in one transaction, which is the whole point of the pattern: the event
     * exists if and only if the order exists.</p>
     */
    @Transactional
    public OrderResponse placeOrder(CreateOrderRequest request) {
        Instant now = Instant.now(clock);
        UUID orderId = UUID.randomUUID();

        Order order = new Order(orderId, request.customerId(), now);
        for (OrderLineRequest line : request.lines()) {
            order.addLine(line.sku(), line.quantity(), line.unitPrice());
        }
        order.recalculateTotal();
        orderRepository.save(order);

        OrderPlacedEvent event = new OrderPlacedEvent(
                UUID.randomUUID().toString(),
                orderId.toString(),
                request.customerId().toString(),
                order.getLines().stream()
                        .map(line -> new OrderLine(line.getSku(), line.getQuantity(), line.getUnitPrice()))
                        .toList(),
                order.getTotalAmount(),
                now);
        outboxWriter.append(OutboxEntry.AGGREGATE_ORDER, orderId.toString(), "OrderPlaced",
                Topics.ORDERS_PLACED, event, now);

        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        return orderRepository.findWithLinesById(orderId)
                .map(OrderResponse::from)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> recentOrders(int limit) {
        return orderRepository.findRecent(PageRequest.of(0, limit)).stream()
                .map(OrderResponse::from)
                .toList();
    }
}
