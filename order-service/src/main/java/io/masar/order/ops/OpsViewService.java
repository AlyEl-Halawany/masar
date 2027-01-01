package io.masar.order.ops;

import io.masar.order.domain.Order;
import io.masar.order.domain.OrderRepository;
import io.masar.order.outbox.OutboxEntry;
import io.masar.order.outbox.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.RestClientException;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Assembles the operations page from the order service's own tables and the fulfilment service. */
@Service
public class OpsViewService {

    private static final Logger log = LoggerFactory.getLogger(OpsViewService.class);
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss 'UTC'").withZone(ZoneOffset.UTC);
    private static final int PAGE_SIZE = 15;

    private final OrderRepository orders;
    private final OutboxRepository outbox;
    private final FulfilmentClient fulfilment;

    public OpsViewService(OrderRepository orders, OutboxRepository outbox, FulfilmentClient fulfilment) {
        this.orders = orders;
        this.outbox = outbox;
        this.fulfilment = fulfilment;
    }

    @Transactional(readOnly = true)
    public OpsView build() {
        Instant now = Instant.now();
        List<Order> recent = orders.findRecent(PageRequest.of(0, PAGE_SIZE));
        Map<String, Instant> published = publishedAt(recent);

        List<OpsView.OrderRow> orderRows = recent.stream().map(order -> {
            Instant placedAt = published.get(order.getId().toString());
            return new OpsView.OrderRow(
                    order.getId().toString(),
                    shortId(order.getId().toString()),
                    order.getStatus().name(),
                    formatAmount(order.getTotalAmount()),
                    TIME.format(order.getCreatedAt()),
                    transition(order.getCreatedAt(), placedAt, now));
        }).toList();

        return new OpsView(
                TIME.format(now),
                orderRows,
                outboxSummary(now),
                pendingEvents(),
                deadLetters());
    }

    public void replay(long deadLetterId) {
        fulfilment.replay(deadLetterId);
    }

    private Map<String, Instant> publishedAt(List<Order> recent) {
        if (recent.isEmpty()) {
            return Map.of();
        }
        List<String> ids = recent.stream().map(order -> order.getId().toString()).toList();
        Map<String, Instant> published = new HashMap<>();
        for (Object[] row : outbox.publishedAtByAggregateIds(ids)) {
            Instant instant = asInstant(row[1]);
            if (instant != null) {
                published.put((String) row[0], instant);
            }
        }
        return published;
    }

    private OpsView.OutboxSummary outboxSummary(Instant now) {
        List<Object[]> rows = outbox.backlog();
        Object[] row = rows.isEmpty() ? new Object[] {0L, 0L, null} : rows.get(0);
        long pending = row[0] instanceof Number number ? number.longValue() : 0L;
        long published = row[1] instanceof Number number ? number.longValue() : 0L;
        Instant oldest = asInstant(row[2]);
        return new OpsView.OutboxSummary(pending, published,
                oldest == null ? "none waiting" : age(Duration.between(oldest, now)));
    }

    private List<OpsView.OutboxRow> pendingEvents() {
        return outbox.findPending(10).stream()
                .map((OutboxEntry entry) -> new OpsView.OutboxRow(
                        String.valueOf(entry.getId()),
                        entry.getEventType(),
                        shortId(entry.getAggregateId()),
                        TIME.format(entry.getCreatedAt()),
                        entry.getAttempts(),
                        entry.getLastError() == null ? "" : entry.getLastError()))
                .toList();
    }

    private OpsView.DeadLetterPanel deadLetters() {
        try {
            List<OpsView.DeadLetterRow> rows = fulfilment.deadLetters(10).stream()
                    .map(letter -> new OpsView.DeadLetterRow(
                            letter.id(),
                            letter.messageKey() == null ? "" : shortId(letter.messageKey()),
                            letter.error() == null ? "" : letter.error(),
                            letter.failedAt() == null ? "" : TIME.format(letter.failedAt()),
                            letter.replayedAt() == null ? "" : TIME.format(letter.replayedAt()),
                            letter.payload() == null ? "" : letter.payload()))
                    .toList();
            return new OpsView.DeadLetterPanel(true, fulfilment.baseUrl(), "", rows);
        } catch (RestClientException e) {
            log.warn("fulfilment service at {} could not be read: {}", fulfilment.baseUrl(), e.getMessage());
            return new OpsView.DeadLetterPanel(false, fulfilment.baseUrl(),
                    "the fulfilment service did not answer, so dead letters cannot be shown", List.of());
        }
    }

    private static String transition(Instant createdAt, Instant placedAt, Instant now) {
        if (placedAt == null) {
            return "PENDING since " + TIME.format(createdAt) + ", waiting for the broker for "
                    + age(Duration.between(createdAt, now));
        }
        return "PENDING -> PLACED at " + TIME.format(placedAt) + " ("
                + age(Duration.between(createdAt, placedAt)) + " after the order was taken)";
    }

    private static String age(Duration duration) {
        long seconds = Math.max(0, duration.toSeconds());
        if (seconds < 60) {
            return seconds + "s";
        }
        long minutes = seconds / 60;
        if (minutes < 60) {
            return minutes + "m " + (seconds % 60) + "s";
        }
        return (minutes / 60) + "h " + (minutes % 60) + "m";
    }

    private static String formatAmount(BigDecimal amount) {
        return amount == null ? "" : amount.setScale(2, java.math.RoundingMode.UNNECESSARY).toPlainString();
    }

    private static String shortId(String id) {
        return id != null && id.length() > 8 ? id.substring(0, 8) : id;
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
}
