package io.masar.order.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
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

    /**
     * Backlog numbers for the operations page: how much is waiting, how much has gone out, and how
     * old the oldest waiting row is. One query, because the page is read while the publisher runs.
     */
    @Query(value = """
            SELECT count(*) FILTER (WHERE published_at IS NULL)                AS pending,
                   count(*) FILTER (WHERE published_at IS NOT NULL)            AS published,
                   min(created_at) FILTER (WHERE published_at IS NULL)         AS oldest_pending_at
            FROM outbox
            """, nativeQuery = true)
    List<Object[]> backlog();

    @Query(value = "SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT :limit", nativeQuery = true)
    List<OutboxEntry> findPending(@Param("limit") int limit);

    /** Publication time per aggregate, used to show when an order actually reached the broker. */
    @Query("""
            select e.aggregateId, max(e.publishedAt)
            from OutboxEntry e
            where e.aggregateId in :aggregateIds and e.publishedAt is not null
            group by e.aggregateId
            """)
    List<Object[]> publishedAtByAggregateIds(@Param("aggregateIds") Collection<String> aggregateIds);
}
