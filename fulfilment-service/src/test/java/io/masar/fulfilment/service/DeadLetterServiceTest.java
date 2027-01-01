package io.masar.fulfilment.service;

import io.masar.fulfilment.domain.DeadLetter;
import io.masar.fulfilment.domain.DeadLetterRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DeadLetterServiceTest {

    private static final Instant NOW = Instant.parse("2027-01-02T10:00:00Z");

    private final DeadLetterRepository repository = mock(DeadLetterRepository.class);
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final DeadLetterService service = new DeadLetterService(repository, kafkaTemplate,
            Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void storesTheFailedRecordWithItsOriginalCoordinates() {
        when(repository.save(any(DeadLetter.class))).thenAnswer(invocation -> invocation.getArgument(0));

        service.record(record("order-42", "{\"broken\":true}"));

        ArgumentCaptor<DeadLetter> saved = ArgumentCaptor.forClass(DeadLetter.class);
        verify(repository).save(saved.capture());
        DeadLetter deadLetter = saved.getValue();
        assertThat(deadLetter.getOriginalTopic()).isEqualTo("orders.placed");
        assertThat(deadLetter.getPartition()).isEqualTo(2);
        assertThat(deadLetter.getOffset()).isEqualTo(77L);
        assertThat(deadLetter.getMessageKey()).isEqualTo("order-42");
        assertThat(deadLetter.getPayload()).isEqualTo("{\"broken\":true}");
        assertThat(deadLetter.getError()).contains("InvalidEventPayloadException").contains("not valid");
        assertThat(deadLetter.getFailedAt()).isEqualTo(NOW);
    }

    @Test
    void replaysADeadLetterToItsOriginalTopic() {
        DeadLetter deadLetter = new DeadLetter("orders.placed", 0, 1L, "order-42", "{}", "boom", NOW);
        when(repository.findById(9L)).thenReturn(Optional.of(deadLetter));

        service.replay(9L);

        verify(kafkaTemplate).send("orders.placed", "order-42", "{}");
        assertThat(deadLetter.getReplayedAt()).isEqualTo(NOW);
    }

    @Test
    void refusesToReplayTheSameRecordTwice() {
        DeadLetter deadLetter = new DeadLetter("orders.placed", 0, 1L, "order-42", "{}", "boom", NOW);
        deadLetter.markReplayed(NOW);
        when(repository.findById(9L)).thenReturn(Optional.of(deadLetter));

        assertThatThrownBy(() -> service.replay(9L)).isInstanceOf(DeadLetterAlreadyReplayedException.class);
    }

    private static ConsumerRecord<String, String> record(String key, String value) {
        RecordHeaders headers = new RecordHeaders();
        headers.add("kafka_dlt-original-topic", "orders.placed".getBytes(StandardCharsets.UTF_8));
        headers.add("kafka_dlt-exception-fqcn",
                "io.masar.fulfilment.service.InvalidEventPayloadException".getBytes(StandardCharsets.UTF_8));
        headers.add("kafka_dlt-exception-message", "not valid".getBytes(StandardCharsets.UTF_8));
        return new ConsumerRecord<>("orders.placed.DLT", 2, 77L, 0L, TimestampType.CREATE_TIME, 0, 0, key, value,
                headers, Optional.empty());
    }
}
