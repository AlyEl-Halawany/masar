package io.masar.order.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.contracts.Topics;
import io.masar.order.api.dto.CreateOrderRequest;
import io.masar.order.api.dto.OrderLineRequest;
import io.masar.order.api.dto.OrderResponse;
import io.masar.order.domain.OrderRepository;
import io.masar.order.domain.OrderStatus;
import io.masar.order.service.OrderService;
import io.masar.order.support.AbstractIntegrationTest;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class OutboxPipelineIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void publishesACommittedOrderToKafkaAndFlipsItsStatus() throws Exception {
        OrderResponse created = orderService.placeOrder(new CreateOrderRequest(UUID.randomUUID(),
                List.of(new OrderLineRequest("SKU-MONITOR", 2, new BigDecimal("189.00")))));

        assertThat(orderRepository.findById(created.id()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.PENDING);

        outboxPublisher.publishPendingEvents();

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("outbox-pipeline", "false", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps)
                .createConsumer()) {
            embeddedKafka.consumeFromAnEmbeddedTopic(consumer, Topics.ORDERS_PLACED);
            ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer,
                    Topics.ORDERS_PLACED, Duration.ofSeconds(30));

            assertThat(record.key()).isEqualTo(created.id().toString());
            OrderPlacedEvent event = objectMapper.readValue(record.value(), OrderPlacedEvent.class);
            assertThat(event.orderId()).isEqualTo(created.id().toString());
            assertThat(event.totalAmount()).isEqualByComparingTo("378.00");
            assertThat(event.lines()).hasSize(1);
        }

        await().atMost(Duration.ofSeconds(10))
                .until(() -> orderRepository.findById(created.id()).orElseThrow().getStatus() == OrderStatus.PLACED);
        assertThat(outboxRepository.countUnpublished()).isZero();
    }
}
