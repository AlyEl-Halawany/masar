package io.masar.order.api;

import io.masar.order.outbox.OutboxEntry;
import io.masar.order.outbox.OutboxRepository;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;

/** Read-only view of the outbox, for the operations page and for anything watching the backlog. */
@RestController
@RequestMapping("/api/outbox")
public class OutboxController {

    private final OutboxRepository outboxRepository;

    public OutboxController(OutboxRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    @GetMapping("/stats")
    public OutboxStats stats() {
        List<Object[]> rows = outboxRepository.backlog();
        Object[] row = rows.isEmpty() ? new Object[] {0L, 0L, null} : rows.get(0);
        long pending = asLong(row[0]);
        long published = asLong(row[1]);
        Instant oldestPendingAt = asInstant(row[2]);
        Long oldestPendingAgeSeconds = oldestPendingAt == null
                ? null
                : Math.max(0, Duration.between(oldestPendingAt, Instant.now()).toSeconds());
        return new OutboxStats(pending, published, oldestPendingAt, oldestPendingAgeSeconds);
    }

    @GetMapping
    public List<OutboxEntryView> pending(@RequestParam(defaultValue = "20") @Min(1) @Max(100) int limit) {
        return outboxRepository.findPending(limit).stream().map(OutboxEntryView::from).toList();
    }

    private static long asLong(Object value) {
        return value instanceof Number number ? number.longValue() : 0L;
    }

    private static Instant asInstant(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Instant instant) {
            return instant;
        }
        if (value instanceof OffsetDateTime offsetDateTime) {
            return offsetDateTime.toInstant();
        }
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant();
        }
        throw new IllegalStateException("unexpected timestamp type: " + value.getClass());
    }

    /** Backlog numbers: how many events wait, how many have gone, and how long the oldest has waited. */
    public record OutboxStats(long pending, long published, Instant oldestPendingAt, Long oldestPendingAgeSeconds) {
    }

    public record OutboxEntryView(Long id, String aggregateType, String aggregateId, String eventType, String topic,
                                  Instant createdAt, int attempts, String lastError) {

        static OutboxEntryView from(OutboxEntry entry) {
            return new OutboxEntryView(entry.getId(), entry.getAggregateType(), entry.getAggregateId(),
                    entry.getEventType(), entry.getTopic(), entry.getCreatedAt(), entry.getAttempts(),
                    entry.getLastError());
        }
    }
}
