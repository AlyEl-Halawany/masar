package io.masar.order.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEntry, Long> {

    /**
     * Locks a batch of unpublished entries for this publisher only.
     *
     * <p>{@code SKIP LOCKED} is what makes the publisher safe to run on several instances: each
     * instance walks away with a different set of rows instead of queueing behind the others, and
     * no two instances ever publish the same row. Ordering by {@code id} keeps a single aggregate's
     * events in the order they were written.</p>
     */
    @Query(value = """
            SELECT * FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEntry> lockUnpublished(@Param("batchSize") int batchSize);

    @Query("select count(e) from OutboxEntry e where e.publishedAt is null")
    long countUnpublished();
}
