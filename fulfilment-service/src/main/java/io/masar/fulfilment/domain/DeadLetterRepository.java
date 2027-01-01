package io.masar.fulfilment.domain;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface DeadLetterRepository extends JpaRepository<DeadLetter, Long> {

    List<DeadLetter> findAllByOrderByFailedAtDesc(Pageable pageable);
}
