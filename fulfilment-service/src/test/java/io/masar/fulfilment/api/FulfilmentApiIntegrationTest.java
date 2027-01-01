package io.masar.fulfilment.api;

import io.masar.fulfilment.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
class FulfilmentApiIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void reportsAnOrderThatHasNotBeenFulfilled() throws Exception {
        mockMvc.perform(get("/api/fulfilments/{orderId}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    @Test
    void servesTheStockSnapshot() throws Exception {
        mockMvc.perform(get("/api/inventory"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(5))
                .andExpect(jsonPath("$[0].sku").value("SKU-DOCK"))
                .andExpect(jsonPath("$[0].available").value(25));
    }

    @Test
    void startsWithNoDeadLetters() throws Exception {
        mockMvc.perform(get("/api/dead-letters"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void returnsNotFoundForAnUnknownDeadLetter() throws Exception {
        mockMvc.perform(get("/api/dead-letters/{id}", 999999))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("dead_letter_not_found"));
    }
}
