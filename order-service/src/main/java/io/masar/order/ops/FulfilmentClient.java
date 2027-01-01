package io.masar.order.ops;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;

/**
 * Reads dead letters from the fulfilment service.
 *
 * <p>The operations page is served by the order service, but dead letters belong to the fulfilment
 * service. Rather than duplicating its tables, this client asks the service that owns them. When it
 * cannot be reached the page says so instead of showing an empty list, because "no dead letters" and
 * "cannot see the dead letters" are very different things to whoever is on call.</p>
 */
@Component
public class FulfilmentClient {

    private static final Logger log = LoggerFactory.getLogger(FulfilmentClient.class);

    private final RestClient client;
    private final String baseUrl;

    public FulfilmentClient(RestClient.Builder builder,
                            @Value("${masar.ops.fulfilment-base-url:http://localhost:8081}") String baseUrl) {
        this.baseUrl = baseUrl;
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build());
        requestFactory.setReadTimeout(Duration.ofSeconds(3));
        this.client = builder.baseUrl(baseUrl).requestFactory(requestFactory).build();
    }

    public String baseUrl() {
        return baseUrl;
    }

    /** @throws RestClientException when the fulfilment service cannot be reached or answers badly */
    public List<DeadLetterView> deadLetters(int limit) {
        List<DeadLetterView> letters = client.get()
                .uri("/api/dead-letters?limit={limit}", limit)
                .retrieve()
                .body(new ParameterizedTypeReference<List<DeadLetterView>>() {
                });
        return letters == null ? List.of() : letters;
    }

    /** @throws RestClientException when the fulfilment service cannot be reached or refuses the replay */
    public void replay(long id) {
        client.post().uri("/api/dead-letters/{id}/replay", id).retrieve().toBodilessEntity();
        log.info("asked the fulfilment service to replay dead letter {}", id);
    }

    /** A dead letter as the fulfilment service reports it. */
    public record DeadLetterView(Long id, String originalTopic, int partition, long offset, String messageKey,
                                 String payload, String error, java.time.Instant failedAt,
                                 java.time.Instant replayedAt) {
    }

    public static boolean isUnreachable(RuntimeException e) {
        return e instanceof RestClientException;
    }
}
