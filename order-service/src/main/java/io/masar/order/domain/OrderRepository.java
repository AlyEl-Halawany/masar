package io.masar.order.domain;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface OrderRepository extends JpaRepository<Order, UUID> {

    @EntityGraph(attributePaths = "lines")
    @Query("select o from Order o where o.id = :id")
    Optional<Order> findWithLinesById(UUID id);

    @EntityGraph(attributePaths = "lines")
    @Query("select o from Order o order by o.createdAt desc")
    List<Order> findRecent(Pageable pageable);
}
