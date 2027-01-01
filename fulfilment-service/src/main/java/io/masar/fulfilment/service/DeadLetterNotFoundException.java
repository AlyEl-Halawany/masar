package io.masar.fulfilment.service;

public class DeadLetterNotFoundException extends RuntimeException {

    public DeadLetterNotFoundException(long id) {
        super("dead letter " + id + " does not exist");
    }
}
