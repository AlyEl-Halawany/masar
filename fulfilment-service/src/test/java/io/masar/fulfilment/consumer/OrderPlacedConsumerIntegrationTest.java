package io.masar.fulfilment.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.contracts.OrderLine;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.contracts.Topics;
import io.masar.fulfilment.domain.DeadLetter;
import io.masar.fulfilment.domain.DeadLetterRepository;
import io.masar.fulfilment.domain.Fulfilment;
import io.masar.fulfilment.domain.FulfilmentRepository;
import io.masar.fulfilment.domain.InventoryItem;
import io.masar.fulfilment.domain.InventoryRepository;
import io.masar.fulfilment.support.AbstractIntegrationTest;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class OrderPlacedConsumerIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private FulfilmentRepository fulfilments;

    @Autowired
    private InventoryRepository inventory;

    @Autowired
    private DeadLetterRepository deadLetters;

    @Autowired
    private MeterRegistry meterRegistry;

    @Test
    void fulfilsAnOrderOnceEvenWhenTheEventArrivesTwice() throws Exception {
        int stockBefore = available("SKU-KEYBOARD");
        String orderId = UUID.randomUUID().toString();
        OrderPlacedEvent event = event(orderId, new OrderLine("SKU-KEYBOARD", 2, new BigDecimal("49.90")));
        String payload = objectMapper.writeValueAsString(event);

        send(payload, orderId);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Fulfilment fulfilment = fulfilments.findById(UUID.fromString(orderId)).orElseThrow();
            assertThat(fulfilment.getStatus().name()).isEqualTo("FULFILLED");
            assertThat(fulfilment.getTotalAmount()).isEqualByComparingTo("99.80");
        });
        assertThat(available("SKU-KEYBOARD")).isEqualTo(stockBefore - 2);

        send(payload, orderId);

        await().atMost(Duration.ofSeconds(30))
                .until(() -> meterRegistry.counter("masar.fulfilment.duplicates").count() >= 1.0);
        assertThat(available("SKU-KEYBOARD")).isEqualTo(stockBefore - 2);
    }

    @Test
    void parksAnUnreadableRecordInTheDeadLetterStore() {
        send("{\"this is not\": an event", "poison-" + UUID.randomUUID());

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            List<DeadLetter> stored = deadLetters.findAll();
            assertThat(stored).anySatisfy(deadLetter -> {
                assertThat(deadLetter.getPayload()).isEqualTo("{\"this is not\": an event");
                assertThat(deadLetter.getOriginalTopic()).isEqualTo(Topics.ORDERS_PLACED);
                assertThat(deadLetter.getError()).contains("InvalidEventPayloadException");
            });
        });
    }

    @Test
    void rollsBackEarlierReservationsWhenALineCannotBeFulfilled() throws Exception {
        int mouseBefore = available("SKU-MOUSE");
        String orderId = UUID.randomUUID().toString();
        OrderPlacedEvent event = event(orderId,
                new OrderLine("SKU-MOUSE", 1, new BigDecimal("19.50")),
                new OrderLine("SKU-MONITOR", 10_000, new BigDecimal("189.00")));

        send(objectMapper.writeValueAsString(event), orderId);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(deadLetters.findAll())
                .anySatisfy(deadLetter -> assertThat(deadLetter.getError()).contains("InsufficientStockException")));
        assertThat(available("SKU-MOUSE")).isEqualTo(mouseBefore);
        assertThat(fulfilments.findById(UUID.fromString(orderId))).isEmpty();
    }

    private OrderPlacedEvent event(String orderId, OrderLine... lines) {
        BigDecimal total = java.util.Arrays.stream(lines)
                .map(OrderLine::lineTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        return new OrderPlacedEvent(UUID.randomUUID().toString(), orderId, UUID.randomUUID().toString(),
                List.of(lines), total, Instant.now());
    }

    private int available(String sku) {
        return inventory.findById(sku).map(InventoryItem::getAvailable).orElseThrow();
    }

    private void send(String payload, String key) {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafka);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (Producer<String, String> producer = new DefaultKafkaProducerFactory<String, String>(producerProps)
                .createProducer()) {
            producer.send(new ProducerRecord<>(Topics.ORDERS_PLACED, key, payload));
            producer.flush();
        }
    }
}
