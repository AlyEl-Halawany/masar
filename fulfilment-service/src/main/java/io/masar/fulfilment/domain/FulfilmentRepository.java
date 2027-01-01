package io.masar.fulfilment.domain;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface FulfilmentRepository extends JpaRepository<Fulfilment, UUID> {

    List<Fulfilment> findAllByOrderByFulfilledAtDesc(Pageable pageable);
}
