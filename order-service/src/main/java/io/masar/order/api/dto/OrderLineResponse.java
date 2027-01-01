package io.masar.order.api.dto;

import io.masar.order.domain.OrderLineItem;

import java.math.BigDecimal;

public record OrderLineResponse(String sku, int quantity, BigDecimal unitPrice, BigDecimal lineTotal) {

    static OrderLineResponse from(OrderLineItem line) {
        return new OrderLineResponse(line.getSku(), line.getQuantity(), line.getUnitPrice(), line.lineTotal());
    }
}
