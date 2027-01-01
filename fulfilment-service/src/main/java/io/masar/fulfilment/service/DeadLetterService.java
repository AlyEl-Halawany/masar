package io.masar.fulfilment.service;

import io.masar.fulfilment.domain.DeadLetter;
import io.masar.fulfilment.domain.DeadLetterRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Records failed records and puts them back on the original topic when an operator asks. */
@Service
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    static final String ORIGINAL_TOPIC_HEADER = "kafka_dlt-original-topic";
    static final String EXCEPTION_MESSAGE_HEADER = "kafka_dlt-exception-message";
    static final String EXCEPTION_CLASS_HEADER = "kafka_dlt-exception-fqcn";
    static final String EXCEPTION_STACKTRACE_HEADER = "kafka_dlt-exception-stacktrace";

    private static final String APPLICATION_PACKAGE = "io.masar.";

    private final DeadLetterRepository repository;
    private final KafkaTemplate<String, String> deadLetterKafkaTemplate;
    private final Clock clock;

    public DeadLetterService(DeadLetterRepository repository, KafkaTemplate<String, String> deadLetterKafkaTemplate,
                             Clock clock) {
        this.repository = repository;
        this.deadLetterKafkaTemplate = deadLetterKafkaTemplate;
        this.clock = clock;
    }

    @Transactional
    public void record(ConsumerRecord<String, String> record) {
        String originalTopic = header(record, ORIGINAL_TOPIC_HEADER).orElse("unknown");
        String error = describeFailure(record);
        DeadLetter deadLetter = repository.save(new DeadLetter(originalTopic, record.partition(), record.offset(),
                record.key(), record.value(), error, Instant.now(clock)));
        log.warn("record at partition {} offset {} parked as dead letter {}: {}",
                record.partition(), record.offset(), deadLetter.getId(), error);
    }

    @Transactional(readOnly = true)
    public List<DeadLetter> recent(int limit) {
        return repository.findAllByOrderByFailedAtDesc(PageRequest.of(0, limit));
    }

    @Transactional(readOnly = true)
    public DeadLetter get(long id) {
        return repository.findById(id).orElseThrow(() -> new DeadLetterNotFoundException(id));
    }

    /**
     * Republishes a dead letter to the topic it came from.
     *
     * <p>Replay is manual on purpose. Some failures clear themselves (stock arrives, a dependency
     * recovers); others need a code change first. Automating replay would turn a poison message into
     * an endless loop, so an operator decides when it is worth another attempt.</p>
     */
    @Transactional
    public DeadLetter replay(long id) {
        DeadLetter deadLetter = repository.findById(id).orElseThrow(() -> new DeadLetterNotFoundException(id));
        if (deadLetter.getReplayedAt() != null) {
            throw new DeadLetterAlreadyReplayedException(id);
        }
        deadLetterKafkaTemplate.send(deadLetter.getOriginalTopic(), deadLetter.getMessageKey(), deadLetter.getPayload());
        deadLetter.markReplayed(Instant.now(clock));
        log.info("dead letter {} replayed to {}", id, deadLetter.getOriginalTopic());
        return deadLetter;
    }

    /**
     * Summarises why the record was rejected.
     *
     * <p>The recoverer records the exception it was handed, which is the listener wrapper rather
     * than the business exception underneath it. The stack trace header is where the actual cause
     * lives, so the deepest {@code Caused by} line is what an operator wants to read.</p>
     */
    private static String describeFailure(ConsumerRecord<?, ?> record) {
        Optional<String> stackTrace = header(record, EXCEPTION_STACKTRACE_HEADER);
        if (stackTrace.isPresent()) {
            String deepest = null;
            String deepestApplicationCause = null;
            for (String line : stackTrace.get().split("\\R")) {
                if (line.startsWith("Caused by: ")) {
                    String cause = line.substring("Caused by: ".length());
                    deepest = cause;
                    if (cause.startsWith(APPLICATION_PACKAGE)) {
                        deepestApplicationCause = cause;
                    }
                }
            }
            if (deepestApplicationCause != null) {
                return deepestApplicationCause;
            }
            if (deepest != null) {
                return deepest;
            }
        }
        String type = header(record, EXCEPTION_CLASS_HEADER).orElse("unknown error");
        String message = header(record, EXCEPTION_MESSAGE_HEADER).orElse("");
        return message.isBlank() ? type : type + ": " + message;
    }

    private static Optional<String> header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? Optional.empty() : Optional.of(new String(header.value(), StandardCharsets.UTF_8));
    }
}
