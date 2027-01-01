package io.masar.fulfilment.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {

    /**
     * Claims an event id.
     *
     * <p>{@code ON CONFLICT DO NOTHING} makes the claim atomic: two consumer threads, or two
     * instances during a rebalance, cannot both win. The return value is the number of rows
     * inserted, so {@code 0} means somebody else already handled this event.</p>
     */
    @Modifying
    @Query(value = """
            INSERT INTO processed_events (event_id, processed_at)
            VALUES (:eventId, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int claim(@Param("eventId") String eventId, @Param("processedAt") Instant processedAt);
}
