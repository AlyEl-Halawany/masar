package io.masar.contracts;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * One requested item within an {@link OrderPlacedEvent}.
 *
 * @param sku       stock keeping unit identifying the product
 * @param quantity  number of units requested, always positive
 * @param unitPrice price of a single unit at the time the order was placed
 */
public record OrderLine(String sku, int quantity, BigDecimal unitPrice) {

    public OrderLine {
        Objects.requireNonNull(sku, "sku must not be null");
        Objects.requireNonNull(unitPrice, "unitPrice must not be null");
        if (sku.isBlank()) {
            throw new IllegalArgumentException("sku must not be blank");
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive");
        }
        if (unitPrice.signum() < 0) {
            throw new IllegalArgumentException("unitPrice must not be negative");
        }
    }

    /** Total price of this line: unit price multiplied by quantity. */
    public BigDecimal lineTotal() {
        return unitPrice.multiply(BigDecimal.valueOf(quantity));
    }
}
