package io.masar.fulfilment.service;

import java.util.UUID;

public class FulfilmentNotFoundException extends RuntimeException {

    public FulfilmentNotFoundException(UUID orderId) {
        super("order " + orderId + " has not been fulfilled");
    }
}
