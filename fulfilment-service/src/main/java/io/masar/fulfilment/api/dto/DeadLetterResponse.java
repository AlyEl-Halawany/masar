package io.masar.fulfilment.api.dto;

import io.masar.fulfilment.domain.DeadLetter;

import java.time.Instant;

public record DeadLetterResponse(Long id, String originalTopic, int partition, long offset, String messageKey,
                                 String payload, String error, Instant failedAt, Instant replayedAt) {

    public static DeadLetterResponse from(DeadLetter deadLetter) {
        return new DeadLetterResponse(deadLetter.getId(), deadLetter.getOriginalTopic(), deadLetter.getPartition(),
                deadLetter.getOffset(), deadLetter.getMessageKey(), deadLetter.getPayload(), deadLetter.getError(),
                deadLetter.getFailedAt(), deadLetter.getReplayedAt());
    }
}
