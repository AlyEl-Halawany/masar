package io.masar.contracts;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Published once an order has been committed to the order service's database.
 *
 * <p>The event carries everything the fulfilment service needs to act on its own: the order
 * identity, the customer, the lines to reserve and the total that was agreed. A consumer that has
 * to call back into the order service to find out what happened cannot be replayed from the log,
 * and the whole point of keeping the event in the outbox is that it can be.</p>
 *
 * @param eventId     unique identity of this event, used by consumers to deduplicate redeliveries
 * @param orderId     identity of the order the event describes
 * @param customerId  identity of the customer who placed the order
 * @param lines       items to reserve, in the order the customer submitted them
 * @param totalAmount sum of the line totals, in the order currency
 * @param occurredAt  instant at which the order was accepted
 */
public record OrderPlacedEvent(
        String eventId,
        String orderId,
        String customerId,
        List<OrderLine> lines,
        BigDecimal totalAmount,
        Instant occurredAt) {

    public OrderPlacedEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(orderId, "orderId must not be null");
        Objects.requireNonNull(customerId, "customerId must not be null");
        Objects.requireNonNull(lines, "lines must not be null");
        Objects.requireNonNull(totalAmount, "totalAmount must not be null");
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        if (lines.isEmpty()) {
            throw new IllegalArgumentException("an order must contain at least one line");
        }
        lines = List.copyOf(lines);
    }
}
