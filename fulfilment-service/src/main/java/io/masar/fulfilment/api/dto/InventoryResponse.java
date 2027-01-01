package io.masar.fulfilment.api.dto;

import io.masar.fulfilment.domain.InventoryItem;

public record InventoryResponse(String sku, int available) {

    public static InventoryResponse from(InventoryItem item) {
        return new InventoryResponse(item.getSku(), item.getAvailable());
    }
}
