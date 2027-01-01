package io.masar.contracts;

/**
 * Kafka topic names used by the platform.
 *
 * <p>Topic names are part of the contract between services, so they live next to the event
 * payloads rather than in either service's configuration. A service that renames a topic
 * silently breaks every consumer of it, so the constant is the single place to change it.</p>
 */
public final class Topics {

    /** Orders that have been durably recorded by the order service. */
    public static final String ORDERS_PLACED = "orders.placed";

    /** Records that the fulfilment service could not process, kept for inspection and replay. */
    public static final String ORDERS_PLACED_DLT = "orders.placed.DLT";

    private Topics() {
    }
}
