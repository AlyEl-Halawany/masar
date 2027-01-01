package io.masar.order.domain;

/** Lifecycle of an order inside the order service. */
public enum OrderStatus {

    /**
     * The order is committed to the database and its event is waiting in the outbox. The broker has
     * not acknowledged it yet, so a consumer may not have seen it.
     */
    PENDING,

    /** The event has been acknowledged by the broker and is available to consumers. */
    PLACED
}
