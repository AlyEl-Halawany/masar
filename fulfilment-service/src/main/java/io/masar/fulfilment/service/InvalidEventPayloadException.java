package io.masar.fulfilment.service;

/** Raised when a record on the order topic is not a well formed {@code OrderPlaced} event. */
public class InvalidEventPayloadException extends RuntimeException {

    public InvalidEventPayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}
