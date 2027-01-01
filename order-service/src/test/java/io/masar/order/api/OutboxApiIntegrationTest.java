package io.masar.order.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.masar.order.api.dto.CreateOrderRequest;
import io.masar.order.api.dto.OrderLineRequest;
import io.masar.order.api.dto.OrderResponse;
import io.masar.order.outbox.OutboxPublisher;
import io.masar.order.service.OrderService;
import io.masar.order.support.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
class OutboxApiIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void reportsWhatIsWaitingAndWhatHasGoneOut() throws Exception {
        JsonNode before = stats();

        orderService.placeOrder(new CreateOrderRequest(UUID.randomUUID(),
                List.of(new OrderLineRequest("SKU-MOUSE", 1, new BigDecimal("19.50")))));
        outboxPublisher.publishPendingEvents();

        OrderResponse pending = orderService.placeOrder(new CreateOrderRequest(UUID.randomUUID(),
                List.of(new OrderLineRequest("SKU-DOCK", 1, new BigDecimal("129.00")))));

        JsonNode after = stats();
        // Publishing drains every waiting row, so exactly the order placed afterwards is left pending.
        assertThat(after.get("pending").asLong()).isEqualTo(1L);
        assertThat(after.get("published").asLong()).isGreaterThanOrEqualTo(before.get("published").asLong() + 1);
        assertThat(after.get("oldestPendingAt").isNull()).isFalse();
        assertThat(after.get("oldestPendingAgeSeconds").isNumber()).isTrue();

        mockMvc.perform(get("/api/outbox"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].eventType").value("OrderPlaced"))
                .andExpect(jsonPath("$[0].aggregateId").value(pending.id().toString()))
                .andExpect(jsonPath("$[0].topic").value("orders.placed"))
                .andExpect(jsonPath("$[0].attempts").value(0));
    }

    private JsonNode stats() throws Exception {
        String body = mockMvc.perform(get("/api/outbox/stats"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body);
    }

    @Test
    void capsThePendingListAtTheRequestedLimit() throws Exception {
        for (int i = 0; i < 3; i++) {
            orderService.placeOrder(new CreateOrderRequest(UUID.randomUUID(),
                    List.of(new OrderLineRequest("SKU-HEADSET", 1, new BigDecimal("89.00")))));
        }

        mockMvc.perform(get("/api/outbox").param("limit", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));
    }
}
