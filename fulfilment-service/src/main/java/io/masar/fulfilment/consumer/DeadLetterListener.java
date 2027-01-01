package io.masar.fulfilment.consumer;

import io.masar.contracts.Topics;
import io.masar.fulfilment.service.DeadLetterService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Copies records from the dead letter topic into the service's own store so they can be inspected
 * and replayed through the API.
 */
@Component
public class DeadLetterListener {

    private final DeadLetterService deadLetterService;

    public DeadLetterListener(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @KafkaListener(topics = Topics.ORDERS_PLACED_DLT, groupId = "${spring.kafka.consumer.group-id}-dead-letters",
            containerFactory = "deadLetterContainerFactory")
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        deadLetterService.record(record);
    }
}
