package io.masar.fulfilment.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface InventoryRepository extends JpaRepository<InventoryItem, String> {

    /**
     * Reserves stock in a single statement.
     *
     * <p>The guard lives in the {@code WHERE} clause, so the check and the decrement are one atomic
     * operation: two consumers racing for the last unit cannot both succeed, and no row lock is held
     * while the application decides whether there is enough stock.</p>
     *
     * @return 1 when the stock was reserved, 0 when it was not available
     */
    @Modifying
    @Query(value = """
            UPDATE inventory
            SET available = available - :quantity
            WHERE sku = :sku AND available >= :quantity
            """, nativeQuery = true)
    int reserve(@Param("sku") String sku, @Param("quantity") int quantity);

    List<InventoryItem> findAllByOrderBySkuAsc();
}
