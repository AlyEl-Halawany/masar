package io.masar.fulfilment.config;

import io.masar.contracts.Topics;
import io.masar.fulfilment.service.InsufficientStockException;
import io.masar.fulfilment.service.InvalidEventPayloadException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

/**
 * Consumer-side Kafka configuration: retry policy, dead letter publishing and the container factory
 * used to drain the dead letter topic.
 */
@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    /** Transient failures are retried four times with exponential backoff before the record is parked. */
    private static final int MAX_RETRIES = 4;

    @Bean
    public KafkaTemplate<String, String> deadLetterKafkaTemplate(KafkaProperties kafkaProperties,
                                                                ObjectProvider<SslBundles> sslBundles) {
        Map<String, Object> properties = kafkaProperties.buildProducerProperties(sslBundles.getIfAvailable());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(properties));
    }

    /**
     * Retries what might succeed later, and stops retrying what cannot.
     *
     * <p>A malformed payload or an empty shelf will not look different on the fourth attempt, so
     * those exceptions skip the retries and go straight to the dead letter topic. Anything else is
     * retried with exponential backoff, then parked. Either way the record is preserved rather than
     * dropped, and the consumer moves on instead of blocking the partition.</p>
     */
    @Bean
    public DefaultErrorHandler orderPlacedErrorHandler(KafkaTemplate<String, String> deadLetterKafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(deadLetterKafkaTemplate,
                (record, exception) -> new TopicPartition(Topics.ORDERS_PLACED_DLT, record.partition()));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(MAX_RETRIES);
        backOff.setInitialInterval(500L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(4_000L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(InvalidEventPayloadException.class, InsufficientStockException.class);
        errorHandler.setRetryListeners((record, exception, deliveryAttempt) -> log.warn(
                "attempt {} failed for record at partition {} offset {}: {}",
                deliveryAttempt, record.partition(), record.offset(), exception.toString()));
        return errorHandler;
    }

    /**
     * Container factory for the dead letter listener.
     *
     * <p>It needs its own error handler: if storing a dead letter failed and the default handler
     * recovered by publishing to the dead letter topic again, the service would write to the same
     * topic forever.</p>
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> deadLetterContainerFactory(
            KafkaProperties kafkaProperties, ObjectProvider<SslBundles> sslBundles) {
        Map<String, Object> properties = kafkaProperties.buildConsumerProperties(sslBundles.getIfAvailable());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        ConcurrentKafkaListenerContainerFactory<String, String> containerFactory =
                new ConcurrentKafkaListenerContainerFactory<>();
        containerFactory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(properties));
        containerFactory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler((record, exception) -> log.error(
                "dead letter record at partition {} offset {} could not be stored, skipping it",
                record.partition(), record.offset(), exception), new FixedBackOff(500L, 2L));
        containerFactory.setCommonErrorHandler(errorHandler);
        return containerFactory;
    }
}
