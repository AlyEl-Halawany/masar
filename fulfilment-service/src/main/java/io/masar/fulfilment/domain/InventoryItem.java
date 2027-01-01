package io.masar.fulfilment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Available stock for one SKU. */
@Entity
@Table(name = "inventory")
public class InventoryItem {

    @Id
    @Column(name = "sku", nullable = false, length = 64)
    private String sku;

    @Column(name = "available", nullable = false)
    private int available;

    protected InventoryItem() {
        // for JPA
    }

    public String getSku() {
        return sku;
    }

    public int getAvailable() {
        return available;
    }
}
