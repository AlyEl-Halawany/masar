package io.masar.order.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.order.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
class OrderApiIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void acceptsAValidOrderAndServesItBack() throws Exception {
        String body = """
                {"customerId": "%s", "lines": [
                  {"sku": "SKU-KEYBOARD", "quantity": 2, "unitPrice": 49.90},
                  {"sku": "SKU-MOUSE", "quantity": 1, "unitPrice": 19.50}
                ]}
                """.formatted(UUID.randomUUID());

        String created = mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.totalAmount").value(119.30))
                .andExpect(jsonPath("$.lines.length()").value(2))
                .andReturn().getResponse().getContentAsString();

        String orderId = objectMapper.readTree(created).get("id").asText();

        mockMvc.perform(get("/api/orders/{id}", orderId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(orderId))
                .andExpect(jsonPath("$.lines[0].sku").value("SKU-KEYBOARD"))
                .andExpect(jsonPath("$.lines[0].lineTotal").value(99.80));

        JsonNode list = objectMapper.readTree(mockMvc.perform(get("/api/orders").param("limit", "5"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString());
        assertThat(list.isArray()).isTrue();
        assertThat(list.size()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void rejectsAnOrderWithoutLines() throws Exception {
        String body = """
                {"customerId": "%s", "lines": []}
                """.formatted(UUID.randomUUID());

        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("invalid_request"));
    }

    @Test
    void rejectsZeroQuantities() throws Exception {
        String body = """
                {"customerId": "%s", "lines": [{"sku": "SKU-DOCK", "quantity": 0, "unitPrice": 10.00}]}
                """.formatted(UUID.randomUUID());

        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("invalid_request"));
    }

    @Test
    void returnsNotFoundForAnUnknownOrder() throws Exception {
        mockMvc.perform(get("/api/orders/{id}", UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("order_not_found"));
    }

    @Test
    void returnsBadRequestForMalformedJson() throws Exception {
        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content("{\"customerId\":"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("malformed_body"));
    }
}
