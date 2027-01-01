package io.masar.fulfilment.service;

public class DeadLetterAlreadyReplayedException extends RuntimeException {

    public DeadLetterAlreadyReplayedException(long id) {
        super("dead letter " + id + " has already been replayed");
    }
}
