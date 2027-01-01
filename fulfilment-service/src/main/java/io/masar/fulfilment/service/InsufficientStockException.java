package io.masar.fulfilment.service;

/** Raised when an order asks for more units than are available. Retrying will not help. */
public class InsufficientStockException extends RuntimeException {

    public InsufficientStockException(String sku, int requested) {
        super("not enough stock for sku " + sku + " (requested " + requested + ")");
    }
}
