package io.masar.fulfilment.api.dto;

import io.masar.fulfilment.domain.Fulfilment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record FulfilmentResponse(UUID orderId, String eventId, UUID customerId, BigDecimal totalAmount,
                                 String status, Instant fulfilledAt) {

    public static FulfilmentResponse from(Fulfilment fulfilment) {
        return new FulfilmentResponse(fulfilment.getOrderId(), fulfilment.getEventId(), fulfilment.getCustomerId(),
                fulfilment.getTotalAmount(), fulfilment.getStatus().name(), fulfilment.getFulfilledAt());
    }
}
