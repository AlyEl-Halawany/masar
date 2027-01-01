package io.masar.fulfilment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** The outcome of fulfilling one order. One row per order, keyed by the order id. */
@Entity
@Table(name = "fulfilments")
public class Fulfilment {

    @Id
    @Column(name = "order_id", nullable = false, updatable = false)
    private UUID orderId;

    @Column(name = "event_id", nullable = false, updatable = false, length = 64)
    private String eventId;

    @Column(name = "customer_id", nullable = false, updatable = false)
    private UUID customerId;

    @Column(name = "total_amount", nullable = false, precision = 12, scale = 2)
    private BigDecimal totalAmount;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private FulfilmentStatus status;

    @Column(name = "fulfilled_at", nullable = false)
    private Instant fulfilledAt;

    protected Fulfilment() {
        // for JPA
    }

    public Fulfilment(UUID orderId, String eventId, UUID customerId, BigDecimal totalAmount, Instant fulfilledAt) {
        this.orderId = orderId;
        this.eventId = eventId;
        this.customerId = customerId;
        this.totalAmount = totalAmount;
        this.status = FulfilmentStatus.FULFILLED;
        this.fulfilledAt = fulfilledAt;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public String getEventId() {
        return eventId;
    }

    public UUID getCustomerId() {
        return customerId;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public FulfilmentStatus getStatus() {
        return status;
    }

    public Instant getFulfilledAt() {
        return fulfilledAt;
    }
}
