package io.masar.fulfilment.api;

import io.masar.fulfilment.api.dto.DeadLetterResponse;
import io.masar.fulfilment.service.DeadLetterService;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Operational surface for records the consumer could not process. */
@RestController
@RequestMapping("/api/dead-letters")
public class DeadLetterController {

    private final DeadLetterService deadLetterService;

    public DeadLetterController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @GetMapping
    public List<DeadLetterResponse> recent(@RequestParam(defaultValue = "20") @Min(1) @Max(100) int limit) {
        return deadLetterService.recent(limit).stream().map(DeadLetterResponse::from).toList();
    }

    @GetMapping("/{id}")
    public DeadLetterResponse get(@PathVariable long id) {
        return DeadLetterResponse.from(deadLetterService.get(id));
    }

    @PostMapping("/{id}/replay")
    public DeadLetterResponse replay(@PathVariable long id) {
        return DeadLetterResponse.from(deadLetterService.replay(id));
    }
}
