package io.masar.fulfilment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * A record the consumer could not process, kept so it can be inspected and replayed.
 *
 * <p>Kafka's dead letter topic preserves the record, but reading it needs a Kafka client. Storing
 * the record as well means an operator can see what failed and why from the service's own API.</p>
 */
@Entity
@Table(name = "dead_letters")
public class DeadLetter {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "original_topic", nullable = false, length = 128)
    private String originalTopic;

    @Column(name = "partition_no", nullable = false)
    private int partition;

    @Column(name = "record_offset", nullable = false)
    private long offset;

    @Column(name = "message_key", length = 128)
    private String messageKey;

    @Column(name = "payload", nullable = false, columnDefinition = "text")
    private String payload;

    @Column(name = "error", columnDefinition = "text")
    private String error;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    @Column(name = "replayed_at")
    private Instant replayedAt;

    protected DeadLetter() {
        // for JPA
    }

    public DeadLetter(String originalTopic, int partition, long offset, String messageKey, String payload,
                      String error, Instant failedAt) {
        this.originalTopic = originalTopic;
        this.partition = partition;
        this.offset = offset;
        this.messageKey = messageKey;
        this.payload = payload;
        this.error = error;
        this.failedAt = failedAt;
    }

    public void markReplayed(Instant replayedAt) {
        this.replayedAt = replayedAt;
    }

    public Long getId() {
        return id;
    }

    public String getOriginalTopic() {
        return originalTopic;
    }

    public int getPartition() {
        return partition;
    }

    public long getOffset() {
        return offset;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public String getPayload() {
        return payload;
    }

    public String getError() {
        return error;
    }

    public Instant getFailedAt() {
        return failedAt;
    }

    public Instant getReplayedAt() {
        return replayedAt;
    }
}
