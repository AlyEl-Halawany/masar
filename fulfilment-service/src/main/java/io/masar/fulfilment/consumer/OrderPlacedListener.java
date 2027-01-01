package io.masar.fulfilment.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.contracts.Topics;
import io.masar.fulfilment.service.FulfilmentService;
import io.masar.fulfilment.service.InvalidEventPayloadException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads {@code orders.placed} and hands each event to the fulfilment service.
 *
 * <p>The record is read as a string and parsed here rather than being deserialised by the consumer
 * framework. That keeps the wire format visible in one place, and it turns a malformed payload into
 * an ordinary exception the error handler can park on the dead letter topic instead of a
 * deserialisation failure that bypasses the application entirely.</p>
 */
@Component
public class OrderPlacedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderPlacedListener.class);

    private final ObjectMapper objectMapper;
    private final FulfilmentService fulfilmentService;

    public OrderPlacedListener(ObjectMapper objectMapper, FulfilmentService fulfilmentService) {
        this.objectMapper = objectMapper;
        this.fulfilmentService = fulfilmentService;
    }

    @KafkaListener(topics = Topics.ORDERS_PLACED, groupId = "${spring.kafka.consumer.group-id}")
    public void onOrderPlaced(ConsumerRecord<String, String> record) {
        log.debug("received record at partition {} offset {}", record.partition(), record.offset());
        OrderPlacedEvent event;
        try {
            event = objectMapper.readValue(record.value(), OrderPlacedEvent.class);
        } catch (JsonProcessingException e) {
            throw new InvalidEventPayloadException("record at partition " + record.partition()
                    + " offset " + record.offset() + " is not a valid OrderPlaced event", e);
        }
        fulfilmentService.handle(event);
    }
}
