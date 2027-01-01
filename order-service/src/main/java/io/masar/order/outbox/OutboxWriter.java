package io.masar.order.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Appends an integration event to the outbox.
 *
 * <p>Call this from inside the transaction that makes the business change. It deliberately does not
 * talk to Kafka: publishing here would either make the HTTP request depend on the broker, or leave
 * a committed order with no event if the broker were unavailable.</p>
 */
@Component
public class OutboxWriter {

    private final OutboxRepository repository;
    private final ObjectMapper objectMapper;

    public OutboxWriter(OutboxRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    public OutboxEntry append(String aggregateType, String aggregateId, String eventType, String topic,
                              Object payload, Instant createdAt) {
        String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("event payload could not be serialised: " + eventType, e);
        }
        return repository.save(new OutboxEntry(aggregateType, aggregateId, eventType, topic, json, createdAt));
    }
}
