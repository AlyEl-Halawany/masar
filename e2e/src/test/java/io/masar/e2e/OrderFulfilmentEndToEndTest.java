package io.masar.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.contracts.OrderLine;
import io.masar.contracts.OrderPlacedEvent;
import io.masar.contracts.Topics;
import io.masar.fulfilment.FulfilmentServiceApplication;
import io.masar.order.OrderServiceApplication;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Boots both services as separate applications against one real Kafka broker and one real
 * PostgreSQL server, then drives the platform the way a client would: over HTTP.
 *
 * <p>This is the only place where the two services meet, so it is the test that proves the contract
 * between them: an order posted to the order service ends up fulfilled in the fulfilment service,
 * a redelivered event is handled once, and a record that cannot be processed is parked rather than
 * lost.</p>
 */
class OrderFulfilmentEndToEndTest {

    private static final Logger log = LoggerFactory.getLogger(OrderFulfilmentEndToEndTest.class);
    private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static EmbeddedKafkaKraftBroker kafka;
    private static ConfigurableApplicationContext orderService;
    private static ConfigurableApplicationContext fulfilmentService;
    private static String orderServiceUrl;
    private static String fulfilmentServiceUrl;
    private static String bootstrapServers;

    @BeforeAll
    static void startPlatform() {
        kafka = new EmbeddedKafkaKraftBroker(1, 3, Topics.ORDERS_PLACED, Topics.ORDERS_PLACED_DLT);
        kafka.kafkaPorts(0);
        kafka.afterPropertiesSet();
        bootstrapServers = kafka.getBrokersAsString();

        // Both services keep their configuration in an application.yml of the same name, and this
        // test has both jars on one classpath. Naming a configuration that does not exist makes the
        // test configure each service explicitly rather than depending on which file wins.
        orderService = new SpringApplicationBuilder(OrderServiceApplication.class).run(
                "--spring.config.name=masar-e2e",
                "--spring.application.name=order-service",
                "--server.port=0",
                "--spring.datasource.url=" + EmbeddedPostgresSupport.freshDatabaseUrl("masar_e2e_orders"),
                "--spring.datasource.username=postgres",
                "--spring.datasource.password=",
                "--spring.jpa.hibernate.ddl-auto=validate",
                "--spring.flyway.locations=classpath:db/migration/orders",
                "--spring.kafka.bootstrap-servers=" + bootstrapServers,
                "--spring.kafka.admin.fail-fast=false",
                "--spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer",
                "--spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer",
                "--spring.kafka.producer.acks=all",
                "--spring.kafka.producer.properties.enable.idempotence=true",
                "--masar.outbox.poll-interval=200ms",
                "--masar.outbox.initial-delay=200ms",
                "--spring.jmx.enabled=false",
                "--logging.level.root=INFO");
        orderServiceUrl = "http://localhost:" + port(orderService);

        fulfilmentService = new SpringApplicationBuilder(FulfilmentServiceApplication.class).run(
                "--spring.config.name=masar-e2e",
                "--spring.application.name=fulfilment-service",
                "--server.port=0",
                "--spring.datasource.url=" + EmbeddedPostgresSupport.freshDatabaseUrl("masar_e2e_fulfilment"),
                "--spring.datasource.username=postgres",
                "--spring.datasource.password=",
                "--spring.jpa.hibernate.ddl-auto=validate",
                "--spring.flyway.locations=classpath:db/migration/fulfilment",
                "--spring.kafka.bootstrap-servers=" + bootstrapServers,
                "--spring.kafka.admin.fail-fast=false",
                "--spring.kafka.consumer.group-id=fulfilment-service",
                "--spring.kafka.consumer.auto-offset-reset=earliest",
                "--spring.kafka.consumer.enable-auto-commit=false",
                "--spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer",
                "--spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer",
                "--spring.kafka.listener.ack-mode=record",
                "--spring.kafka.listener.concurrency=3",
                "--spring.jmx.enabled=false",
                "--logging.level.root=INFO");
        fulfilmentServiceUrl = "http://localhost:" + port(fulfilmentService);
    }

    @AfterAll
    static void stopPlatform() {
        if (orderService != null) {
            orderService.close();
        }
        if (fulfilmentService != null) {
            fulfilmentService.close();
        }
        if (kafka != null) {
            kafka.destroy();
        }
    }

    @Test
    void anOrderPostedOverHttpIsFulfilledByTheOtherService() throws Exception {
        int stockBefore = stock("SKU-HEADSET");

        String body = """
                {"customerId": "%s", "lines": [{"sku": "SKU-HEADSET", "quantity": 3, "unitPrice": 89.00}]}
                """.formatted(UUID.randomUUID());
        HttpResponse<String> created = post(orderServiceUrl + "/api/orders", body);
        log.info("POST /api/orders -> {} {}", created.statusCode(), created.body());
        assertThat(created.statusCode()).isEqualTo(201);

        JsonNode order = JSON.readTree(created.body());
        String orderId = order.get("id").asText();
        assertThat(order.get("status").asText()).isEqualTo("PENDING");

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            HttpResponse<String> current = get(orderServiceUrl + "/api/orders/" + orderId);
            log.info("GET /api/orders/{} -> {} {}", orderId, current.statusCode(), current.body());
            assertThat(JSON.readTree(current.body()).get("status").asText()).isEqualTo("PLACED");
        });

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            HttpResponse<String> fulfilment = get(fulfilmentServiceUrl + "/api/fulfilments/" + orderId);
            assertThat(fulfilment.statusCode()).isEqualTo(200);
            log.info("GET /api/fulfilments/{} -> {} {}", orderId, fulfilment.statusCode(), fulfilment.body());
            JsonNode node = JSON.readTree(fulfilment.body());
            assertThat(node.get("status").asText()).isEqualTo("FULFILLED");
            assertThat(node.get("totalAmount").decimalValue()).isEqualByComparingTo("267.00");
        });

        assertThat(stock("SKU-HEADSET")).isEqualTo(stockBefore - 3);
    }

    @Test
    void aRedeliveredEventIsAppliedOnlyOnce() throws Exception {
        int stockBefore = stock("SKU-DOCK");
        String orderId = UUID.randomUUID().toString();
        OrderPlacedEvent event = new OrderPlacedEvent(UUID.randomUUID().toString(), orderId,
                UUID.randomUUID().toString(),
                List.of(new OrderLine("SKU-DOCK", 2, new BigDecimal("129.00"))),
                new BigDecimal("258.00"), Instant.now());
        String payload = JSON.writeValueAsString(event);

        publish(payload, orderId);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(get(fulfilmentServiceUrl + "/api/fulfilments/" + orderId).statusCode()).isEqualTo(200));
        assertThat(stock("SKU-DOCK")).isEqualTo(stockBefore - 2);

        publish(payload, orderId);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(deadLetters()).isNotNull());
        Thread.sleep(2_000);
        assertThat(stock("SKU-DOCK")).isEqualTo(stockBefore - 2);
    }

    @Test
    void anUnprocessableRecordIsParkedWithItsReason() throws Exception {
        publish("{\"not\": \"an order\"}", "poison-" + UUID.randomUUID());

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            JsonNode letters = deadLetters();
            assertThat(letters).anySatisfy(letter -> {
                assertThat(letter.get("originalTopic").asText()).isEqualTo(Topics.ORDERS_PLACED);
                assertThat(letter.get("error").asText()).contains("InvalidEventPayloadException");
            });
        });
    }

    private static JsonNode deadLetters() throws Exception {
        return JSON.readTree(get(fulfilmentServiceUrl + "/api/dead-letters").body());
    }

    private static int stock(String sku) throws Exception {
        JsonNode inventory = JSON.readTree(get(fulfilmentServiceUrl + "/api/inventory").body());
        for (JsonNode item : inventory) {
            if (sku.equals(item.get("sku").asText())) {
                return item.get("available").asInt();
            }
        }
        throw new IllegalStateException("unknown sku " + sku);
    }

    private static void publish(String payload, String key) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            producer.send(new ProducerRecord<>(Topics.ORDERS_PLACED, key, payload));
            producer.flush();
        }
    }

    private static HttpResponse<String> post(String url, String body) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static int port(ConfigurableApplicationContext context) {
        return ((ServletWebServerApplicationContext) context).getWebServer().getPort();
    }
}
