package io.masar.fulfilment.api;

import io.masar.fulfilment.api.dto.FulfilmentResponse;
import io.masar.fulfilment.api.dto.InventoryResponse;
import io.masar.fulfilment.domain.FulfilmentRepository;
import io.masar.fulfilment.domain.InventoryRepository;
import io.masar.fulfilment.service.FulfilmentNotFoundException;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.data.domain.PageRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api")
public class FulfilmentController {

    private final FulfilmentRepository fulfilments;
    private final InventoryRepository inventory;

    public FulfilmentController(FulfilmentRepository fulfilments, InventoryRepository inventory) {
        this.fulfilments = fulfilments;
        this.inventory = inventory;
    }

    @GetMapping("/fulfilments/{orderId}")
    public FulfilmentResponse get(@PathVariable UUID orderId) {
        return fulfilments.findById(orderId)
                .map(FulfilmentResponse::from)
                .orElseThrow(() -> new FulfilmentNotFoundException(orderId));
    }

    @GetMapping("/fulfilments")
    public List<FulfilmentResponse> recent(@RequestParam(defaultValue = "20") @Min(1) @Max(100) int limit) {
        return fulfilments.findAllByOrderByFulfilledAtDesc(PageRequest.of(0, limit)).stream()
                .map(FulfilmentResponse::from)
                .toList();
    }

    @GetMapping("/inventory")
    public List<InventoryResponse> inventory() {
        return inventory.findAllByOrderBySkuAsc().stream()
                .map(InventoryResponse::from)
                .toList();
    }
}
