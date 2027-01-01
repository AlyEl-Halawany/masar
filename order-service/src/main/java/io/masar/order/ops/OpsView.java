package io.masar.order.ops;

import java.util.List;

/**
 * Everything the operations page renders, already formatted.
 *
 * <p>Formatting happens here rather than in the template so the page has no date helpers and the
 * view model can be asserted directly in tests.</p>
 */
public record OpsView(String generatedAt,
                      List<OrderRow> orders,
                      OutboxSummary outbox,
                      List<OutboxRow> pendingEvents,
                      DeadLetterPanel deadLetters) {

    /**
     * @param transition plain description of how the order got to its current state, derived from
     *                   the order row and the outbox row that published its event
     */
    public record OrderRow(String id, String shortId, String status, String totalAmount, String createdAt,
                           String transition) {
    }

    public record OutboxSummary(long pending, long published, String oldestPendingAge) {
    }

    public record OutboxRow(String id, String eventType, String aggregateId, String createdAt, int attempts,
                            String lastError) {
    }

    /**
     * @param available false when the fulfilment service could not be reached, in which case
     *                  {@code error} explains why and {@code items} is empty on purpose
     */
    public record DeadLetterPanel(boolean available, String baseUrl, String error, List<DeadLetterRow> items) {
    }

    public record DeadLetterRow(long id, String messageKey, String reason, String failedAt, String replayedAt,
                                String payload) {
    }
}
