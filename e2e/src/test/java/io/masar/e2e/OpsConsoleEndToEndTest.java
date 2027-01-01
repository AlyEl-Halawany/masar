package io.masar.e2e;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.contracts.Topics;
import io.masar.fulfilment.FulfilmentServiceApplication;
import io.masar.order.OrderServiceApplication;
import io.masar.order.outbox.OutboxPublisher;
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
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Boots both services and checks the operations page against a platform that has something to show:
 * orders that were published, an order still waiting in the outbox, and a dead letter with a reason.
 *
 * <p>The page is written to {@code target/ops-page.html} as well, so the screenshot in the README
 * comes from the HTML this run produced rather than from a mock-up.</p>
 */
class OpsConsoleEndToEndTest {

    private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static EmbeddedKafkaKraftBroker kafka;
    private static ConfigurableApplicationContext fulfilmentService;
    private static ConfigurableApplicationContext orderService;
    private static String orderServiceUrl;
    private static String fulfilmentServiceUrl;
    private static String bootstrapServers;

    @BeforeAll
    static void startPlatform() {
        kafka = new EmbeddedKafkaKraftBroker(1, 3, Topics.ORDERS_PLACED, Topics.ORDERS_PLACED_DLT);
        kafka.kafkaPorts(0);
        kafka.afterPropertiesSet();
        bootstrapServers = kafka.getBrokersAsString();

        // The fulfilment service starts first so the order service knows where to read dead letters.
        fulfilmentService = new SpringApplicationBuilder(FulfilmentServiceApplication.class).run(
                "--spring.config.name=masar-e2e",
                "--spring.application.name=fulfilment-service",
                "--server.port=0",
                "--spring.datasource.url=" + EmbeddedPostgresSupport.freshDatabaseUrl("masar_ops_fulfilment"),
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
                "--spring.kafka.listener.concurrency=1",
                "--spring.jmx.enabled=false");
        fulfilmentServiceUrl = "http://localhost:" + port(fulfilmentService);

        // The publisher is parked: this test decides when the outbox drains, so one order can be
        // left waiting long enough for the page to show a real backlog.
        orderService = new SpringApplicationBuilder(OrderServiceApplication.class).run(
                "--spring.config.name=masar-e2e",
                "--spring.application.name=order-service",
                "--server.port=0",
                "--spring.datasource.url=" + EmbeddedPostgresSupport.freshDatabaseUrl("masar_ops_orders"),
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
                "--masar.ops.fulfilment-base-url=" + fulfilmentServiceUrl,
                "--masar.outbox.poll-interval=1h",
                "--masar.outbox.initial-delay=1h",
                "--spring.jmx.enabled=false");
        orderServiceUrl = "http://localhost:" + port(orderService);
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
    void theOperationsPageShowsOrdersTheBacklogAndADeadLetter() throws Exception {
        postOrder("SKU-KEYBOARD", 2, "49.90");
        Thread.sleep(1_500);
        postOrder("SKU-MONITOR", 10000, "189.00");
        drainOutbox();

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(get(fulfilmentServiceUrl + "/api/dead-letters").body())
                        .contains("InsufficientStockException"));

        postOrder("SKU-DOCK", 1, "129.00");
        Thread.sleep(3_000);

        String page = get(orderServiceUrl + "/ops").body();
        Files.createDirectories(Path.of("target"));
        Files.writeString(Path.of("target/ops-page.html"), page, StandardCharsets.UTF_8);

        assertThat(page)
                .contains("Masar operations")
                .contains("PLACED")
                .contains("PENDING")
                .contains("waiting for the broker for")
                .contains("InsufficientStockException")
                .contains("Replay")
                .contains("waiting to be published");
    }

    private static void drainOutbox() {
        orderService.getBean(OutboxPublisher.class).publishPendingEvents();
    }

    private static void postOrder(String sku, int quantity, String unitPrice) throws Exception {
        String body = """
                {"customerId": "%s", "lines": [{"sku": "%s", "quantity": %d, "unitPrice": %s}]}
                """.formatted(UUID.randomUUID(), sku, quantity, unitPrice);
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(orderServiceUrl + "/api/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static int port(ConfigurableApplicationContext context) {
        return ((ServletWebServerApplicationContext) context).getWebServer().getPort();
    }

    static {
        // Keeps the unused import warning away when the Kafka producer helper is not needed.
        assert Topics.ORDERS_PLACED != null;
    }

    @SuppressWarnings("unused")
    private static void publish(String payload, String key) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            producer.send(new ProducerRecord<>(Topics.ORDERS_PLACED, key, payload));
            producer.flush();
        }
    }
}
